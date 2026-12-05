"""Quorum-aware storage client for Sentinel API nodes (P15/P16/P17).

Reads and writes across N storage nodes with configurable W (write quorum)
and R (read quorum) obtained from the controller. Supports:
- Read repair for stale copies (P16)
- Partition awareness by side/zone (P17)
- STRONG (CP) vs RELAXED (AP) consistency modes with hinted handoff (P17)
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any

import httpx
from prometheus_client import Counter, REGISTRY

# ---------------------------------------------------------------------------
# Sentinel common – version vectors
# ---------------------------------------------------------------------------
_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

# In container, sentinel_common is copied alongside this module
_container_dir = str(Path(__file__).resolve().parent)
if _container_dir not in sys.path:
    sys.path.insert(0, _container_dir)

from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402
from sentinel_common.versions import compare, merge  # noqa: E402

logger = logging.getLogger("quorum")


def _get_or_create_counter(name: str, documentation: str) -> Counter:
    """Return existing Prometheus counter if already registered, else create one."""
    existing = REGISTRY._names_to_collectors.get(name)
    if existing is not None:
        return existing  # type: ignore[return-value]
    return Counter(name, documentation)


READ_REPAIRS_TOTAL: Counter = _get_or_create_counter(
    "sentinel_read_repairs_total",
    "Total number of stale storage copies repaired during quorum reads",
)

# ---------------------------------------------------------------------------
# Configuration polling
# ---------------------------------------------------------------------------

_DEFAULT_STORAGE_NODES = "storage-1,storage-2,storage-3"
_DEFAULT_CONTROLLER = "controller:9000"

# Runtime quorum config (updated by background poller)
_quorum_config: dict[str, Any] = {
    "n": 3,
    "w": 2,
    "r": 2,
    "mode": "strong",
}

# Runtime partition state (P17)
_partition_state: dict[str, Any] = {
    "active": False,
    "groups": [],
}

# In-memory hinted handoff storage for RELAXED mode (P17)
_hinted_handoff: dict[str, dict[str, Any]] = {}


def get_quorum_config() -> dict[str, Any]:
    return dict(_quorum_config)


def get_partition_state() -> dict[str, Any]:
    return dict(_partition_state)


def set_partition_state(active: bool, groups: list[list[str]]) -> None:
    _partition_state["active"] = active
    _partition_state["groups"] = [list(g) for g in groups]


def get_hinted_handoff() -> dict[str, dict[str, Any]]:
    return dict(_hinted_handoff)


def clear_hinted_handoff() -> None:
    _hinted_handoff.clear()


def get_side_for_zone(zone: str | None = None, node_name: str | None = None) -> int:
    """Assign API node to partition side: group 0 for zone-a/b, group 1 for zone-c."""
    z = (zone or os.environ.get("ZONE", "")).lower()
    if z == "zone-c":
        return 1
    if z in ("zone-a", "zone-b"):
        return 0
    name = (node_name or os.environ.get("NODE_NAME", "")).lower()
    if name == "api-3":
        return 1
    return 0


async def poll_config_loop() -> None:
    """Background task: poll controller for storage config every second."""
    controller = os.environ.get("CONTROLLER_URL", f"http://{_DEFAULT_CONTROLLER}")
    url = f"{controller}/api/config/storage"
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            try:
                resp = await client.get(
                    url,
                    headers=get_service_auth_headers(os.environ.get("NODE_NAME", "api")),
                )
                if resp.status_code == 200:
                    data = resp.json()
                    for key in ("n", "w", "r", "mode"):
                        if key in data:
                            _quorum_config[key] = data[key]
            except Exception as exc:
                logger.debug("Config poll failed: %s", exc)
            await asyncio.sleep(1.0)


async def poll_partition_loop() -> None:
    """Background task: poll controller for network partition state every second (P17)."""
    controller = os.environ.get("CONTROLLER_URL", f"http://{_DEFAULT_CONTROLLER}")
    url = f"{controller}/api/partition"
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            try:
                resp = await client.get(
                    url,
                    headers=get_service_auth_headers(os.environ.get("NODE_NAME", "api")),
                )
                if resp.status_code == 200:
                    data = resp.json()
                    was_active = _partition_state.get("active", False)
                    _partition_state["active"] = bool(data.get("active", False))
                    _partition_state["groups"] = [list(g) for g in data.get("groups", [])]
                    # If partition just healed and we have buffered hinted handoffs, flush
                    if was_active and not _partition_state["active"] and _hinted_handoff:
                        asyncio.create_task(flush_hinted_handoff())
            except Exception as exc:
                logger.debug("Partition poll failed: %s", exc)
            await asyncio.sleep(1.0)


async def flush_hinted_handoff(client: StorageClient | None = None) -> int:
    """Deliver buffered hinted handoff writes to previously unreachable storage nodes."""
    if not _hinted_handoff:
        return 0
    own_client = client is None
    sc = client or StorageClient()
    flushed = 0
    try:
        http_client = await sc._get_client()
        for key, item in list(_hinted_handoff.items()):
            missed = item.get("missed", [])
            for host in missed:
                try:
                    res = await sc._write_one(
                        host, key, item["value"], item["version"], item["ts"], http_client
                    )
                    if res is not None:
                        flushed += 1
                except Exception as exc:
                    logger.debug("Hinted handoff delivery failed for %s to %s: %s", key, host, exc)
            _hinted_handoff.pop(key, None)
    finally:
        if own_client:
            await sc.close()
    return flushed


# ---------------------------------------------------------------------------
# StorageClient
# ---------------------------------------------------------------------------

class StorageClient:
    """Async quorum client talking to N storage nodes via httpx."""

    def __init__(
        self,
        hosts: list[str] | None = None,
        node_name: str | None = None,
        zone: str | None = None,
        side: int | None = None,
        allowed_hosts: list[str] | None = None,
    ) -> None:
        raw = os.environ.get("STORAGE_NODES", _DEFAULT_STORAGE_NODES)
        self.hosts: list[str] = hosts or [h.strip() for h in raw.split(",") if h.strip()]
        self.node_name: str = node_name or os.environ.get("NODE_NAME", "api-1")
        self.zone: str = zone or os.environ.get("ZONE", "zone-a")
        self.side: int = side if side is not None else get_side_for_zone(self.zone, self.node_name)
        self._allowed_hosts: list[str] | None = allowed_hosts
        self._client: httpx.AsyncClient | None = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._key_locks: dict[str, asyncio.Lock] = {}
        self._dns_cache: dict[str, tuple[str | None, float]] = {}
        self._dns_inflight: dict[str, asyncio.Task[str | None]] = {}

    @property
    def effective_hosts(self) -> list[str]:
        """Return the subset of storage hosts reachable by this coordinator."""
        if self._allowed_hosts is not None:
            return [h for h in self.hosts if h in self._allowed_hosts]

        if _partition_state.get("active") and _partition_state.get("groups"):
            groups = _partition_state["groups"]
            if self.side < len(groups):
                my_group = groups[self.side]
                return [h for h in self.hosts if h in my_group]
            return []

        return self.hosts

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(1.0, connect=0.3),
                limits=httpx.Limits(max_connections=300, max_keepalive_connections=100),
            )
        return self._client

    async def close(self) -> None:
        for task in list(self._bg_tasks):
            task.cancel()
        self._bg_tasks.clear()
        if self._client and not self._client.is_closed:
            await self._client.aclose()

    # -- helpers --

    @property
    def W(self) -> int:
        return _quorum_config["w"]

    @property
    def R(self) -> int:
        return _quorum_config["r"]

    # -- internal read from one node --

    def _node_url(self, host: str, path: str) -> str:
        if ":" in host:
            return f"http://{host}{path}"
        return f"http://{host}:7000{path}"

    @staticmethod
    def _split_host_port(host: str) -> tuple[str, int]:
        if ":" in host:
            h, p = host.rsplit(":", 1)
            return h, int(p)
        return host, 7000

    async def _resolve_node_url(self, host: str, path: str, client: Any) -> str | None:
        """Resolve Docker DNS hostnames with short coalesced caching to avoid NXDOMAIN thread stalls."""
        if (
            type(client) is not httpx.AsyncClient
            or type(getattr(client, "_transport", None)) is not httpx.AsyncHTTPTransport
        ):
            return self._node_url(host, path)

        hostname, port = self._split_host_port(host)
        if hostname in ("localhost", "127.0.0.1"):
            return f"http://{hostname}:{port}{path}"
        try:
            ipaddress.ip_address(hostname)
            return f"http://{hostname}:{port}{path}"
        except ValueError:
            pass

        now = time.monotonic()
        cached = self._dns_cache.get(hostname)
        if cached is not None and now < cached[1]:
            return f"http://{cached[0]}:{port}{path}" if cached[0] else None

        task = self._dns_inflight.get(hostname)
        if task is None or task.done():
            async def _lookup() -> str | None:
                try:
                    infos = await asyncio.wait_for(
                        asyncio.to_thread(
                            socket.getaddrinfo,
                            hostname,
                            port,
                            socket.AF_INET,
                            socket.SOCK_STREAM,
                        ),
                        timeout=0.35,
                    )
                    ip = str(infos[0][4][0]) if infos else None
                except Exception:
                    ip = None
                ttl = 2.0 if ip else 1.5
                self._dns_cache[hostname] = (ip, time.monotonic() + ttl)
                return ip

            task = asyncio.create_task(_lookup())
            self._dns_inflight[hostname] = task
            task.add_done_callback(lambda _t, h=hostname: self._dns_inflight.pop(h, None))

        resolved_ip = await asyncio.shield(task)
        return f"http://{resolved_ip}:{port}{path}" if resolved_ip else None

    def _invalidate_dns(self, host: str) -> None:
        hostname, _ = self._split_host_port(host)
        self._dns_cache.pop(hostname, None)

    async def _read_one(
        self, host: str, key: str, client: httpx.AsyncClient,
    ) -> dict[str, Any] | None:
        """GET /store/{key} from a single storage node.

        Returns record dict, {'_node': host, '_not_found': True} on 404, or None on error.
        """
        url = await self._resolve_node_url(host, f"/store/{key}", client)
        if url is None:
            return None
        try:
            resp = await client.get(url, headers={"X-Node": self.node_name})
            if resp.status_code == 200:
                data = resp.json()
                data["_node"] = host
                return data
            if resp.status_code == 404:
                return {"_node": host, "_not_found": True}
            return None
        except Exception:
            self._invalidate_dns(host)
            return None

    # -- internal write to one node --

    async def _write_one(
        self,
        host: str,
        key: str,
        value: str,
        version: dict[str, int],
        ts: float,
        client: httpx.AsyncClient,
    ) -> dict[str, Any] | None:
        """PUT /store/{key} on a single storage node."""
        url = await self._resolve_node_url(host, f"/store/{key}", client)
        if url is None:
            return None
        body = {"value": value, "version": version, "ts": ts}
        try:
            resp = await client.put(url, json=body, headers={"X-Node": self.node_name})
            if resp.status_code == 200:
                data = resp.json()
                data["_node"] = host
                return data
            return None
        except Exception:
            self._invalidate_dns(host)
            return None

    # -- pick newest record from a list of responses --

    @staticmethod
    def _pick_newest(records: list[dict[str, Any]]) -> dict[str, Any]:
        """Given a list of storage records, return the one with the newest version."""
        best = records[0]
        for rec in records[1:]:
            rel = compare(rec["version"], best["version"])
            if rel == "after":
                best = rec
            elif rel == "concurrent":
                # tie-break by timestamp
                if rec.get("ts", 0) > best.get("ts", 0):
                    best = rec
        return best

    @staticmethod
    def _is_older(rec: dict[str, Any], newest: dict[str, Any]) -> bool:
        """Return True if rec is strictly older than newest (or missing)."""
        if rec.get("_not_found"):
            return True
        rel = compare(newest["version"], rec["version"])
        if rel == "after":
            return True
        if rel == "concurrent" and newest.get("ts", 0) > rec.get("ts", 0):
            return True
        return False

    async def _repair_one(
        self,
        host: str,
        key: str,
        newest: dict[str, Any],
        client: httpx.AsyncClient,
    ) -> None:
        """Background PUT of the newest record to a stale node."""
        try:
            res = await self._write_one(
                host,
                key,
                newest["value"],
                newest["version"],
                newest["ts"],
                client,
            )
            if res is not None:
                READ_REPAIRS_TOTAL.inc()
        except Exception as exc:
            logger.debug("Read repair failed for %s on %s: %s", key, host, exc)

    def _schedule_read_repairs(
        self,
        key: str,
        newest: dict[str, Any],
        results: list[dict[str, Any]],
        missing_nodes: list[str],
        client: httpx.AsyncClient,
    ) -> None:
        """Trigger background PUTs for any node that returned an older version or 404."""
        stale_hosts = [
            res["_node"] for res in results if self._is_older(res, newest)
        ] + missing_nodes
        for host in stale_hosts:
            task = asyncio.create_task(self._repair_one(host, key, newest, client))
            self._bg_tasks.add(task)
            task.add_done_callback(self._bg_tasks.discard)

    # -------------------------------------------------------------------
    # Public API
    # -------------------------------------------------------------------

    async def get(self, key: str) -> dict[str, Any]:
        """Read from reachable storage nodes, wait for R answers, pick newest.

        In STRONG mode (CP): raises QuorumNotMet (quorum_unavailable) if < R respond.
        In RELAXED mode (AP): returns best record with stale=True if < R respond.
        """
        client = await self._get_client()
        target_hosts = self.effective_hosts
        tasks = [
            asyncio.create_task(self._read_one(host, key, client))
            for host in target_hosts
        ]

        results: list[dict[str, Any]] = []
        nodes_answered: list[str] = []
        missing_nodes: list[str] = []
        r_needed = self.R
        mode = str(_quorum_config.get("mode", "strong")).lower()

        # Gather all with timeout
        if tasks:
            done, _ = await asyncio.wait(tasks, timeout=1.0)
            for fut in done:
                res = fut.result()
                if res is None:
                    continue
                if res.get("_not_found"):
                    missing_nodes.append(res["_node"])
                else:
                    results.append(res)
                    nodes_answered.append(res["_node"])

            for t in tasks:
                if not t.done():
                    t.cancel()

        quorum_met = len(results) >= r_needed

        if not results:
            all_missing = len(missing_nodes) >= r_needed and r_needed > 0
            raise QuorumNotMet(
                f"Key '{key}' not found on storage nodes"
                if all_missing
                else f"quorum_unavailable: No storage nodes responded for key '{key}'",
                nodes_answered=[],
                quorum_needed=r_needed,
                not_found=all_missing,
            )

        if not quorum_met:
            if mode == "relaxed" and len(results) > 0:
                newest = self._pick_newest(results)
                return {
                    "key": key,
                    "value": newest.get("value"),
                    "version": newest.get("version"),
                    "ts": newest.get("ts"),
                    "acks": len(nodes_answered),
                    "nodes_answered": nodes_answered,
                    "quorum_met": False,
                    "stale": True,
                    "served_by": self.node_name,
                }
            raise QuorumNotMet(
                f"quorum_unavailable: Read quorum not met: got {len(results)}/{r_needed} responses for key '{key}'",
                nodes_answered=nodes_answered,
                quorum_needed=r_needed,
            )

        newest = self._pick_newest(results)
        self._schedule_read_repairs(key, newest, results, missing_nodes, client)

        return {
            "key": key,
            "value": newest.get("value"),
            "version": newest.get("version"),
            "ts": newest.get("ts"),
            "acks": len(nodes_answered),
            "nodes_answered": nodes_answered,
            "quorum_met": True,
            "stale": False,
            "served_by": self.node_name,
        }

    async def put(self, key: str, value: str) -> dict[str, Any]:
        """Write with quorum across reachable storage nodes.

        In STRONG mode (CP): raises QuorumNotMet (quorum_unavailable) if < W acks.
        In RELAXED mode (AP): accepts write on reachable nodes, buffers hinted handoff.
        """
        client = await self._get_client()
        target_hosts = self.effective_hosts

        # Step 1: Read latest version from reachable nodes
        read_tasks = [
            asyncio.create_task(self._read_one(host, key, client))
            for host in target_hosts
        ]
        if read_tasks:
            done, _ = await asyncio.wait(read_tasks, timeout=1.0)
            for t in read_tasks:
                if not t.done():
                    t.cancel()
            existing = [fut.result() for fut in done if fut.result() and not fut.result().get("_not_found")]
        else:
            existing = []

        # Merge all version vectors from existing records
        if existing:
            merged_version = existing[0].get("version", {})
            for rec in existing[1:]:
                merged_version = merge(merged_version, rec.get("version", {}))
        else:
            merged_version = {}

        # Step 2: Increment this API node's counter
        merged_version[self.node_name] = merged_version.get(self.node_name, 0) + 1
        ts = time.time()

        # Step 3: Write to reachable nodes in parallel
        write_tasks = [
            asyncio.create_task(
                self._write_one(host, key, value, merged_version, ts, client)
            )
            for host in target_hosts
        ]
        acks: list[str] = []
        effective_version = dict(merged_version)
        if write_tasks:
            done, _ = await asyncio.wait(write_tasks, timeout=1.0)
            for t in write_tasks:
                if not t.done():
                    t.cancel()
            for fut in done:
                res = fut.result()
                if res is not None and res.get("applied", False):
                    acks.append(res["_node"])
                    rec_ver = (res.get("record") or {}).get("version")
                    if isinstance(rec_ver, dict):
                        effective_version = merge(effective_version, rec_ver)

        w_needed = self.W
        quorum_met = len(acks) >= w_needed
        mode = str(_quorum_config.get("mode", "strong")).lower()

        if not quorum_met:
            if mode == "relaxed" and len(acks) > 0:
                missed = [h for h in self.hosts if h not in acks]
                _hinted_handoff[key] = {
                    "key": key,
                    "value": value,
                    "version": effective_version,
                    "ts": ts,
                    "missed": missed,
                }
                return {
                    "key": key,
                    "value": value,
                    "version": effective_version,
                    "ts": ts,
                    "acks": len(acks),
                    "nodes_answered": acks,
                    "quorum_met": False,
                    "stale": True,
                    "hinted_handoff": len(missed),
                    "served_by": self.node_name,
                }
            raise QuorumNotMet(
                f"quorum_unavailable: Write quorum not met: got {len(acks)}/{w_needed} acks for key '{key}'",
                nodes_answered=acks,
                quorum_needed=w_needed,
            )

        return {
            "key": key,
            "value": value,
            "version": effective_version,
            "ts": ts,
            "acks": len(acks),
            "nodes_answered": acks,
            "quorum_met": True,
            "stale": False,
            "served_by": self.node_name,
        }

    async def _list_one_host(
        self,
        host: str,
        prefix: str,
        client: httpx.AsyncClient,
        *,
        include_values: bool = True,
        page_size: int = 1000,
    ) -> list[dict[str, Any]] | None:
        """Fetch all keys matching prefix from a single storage node."""
        entries: list[dict[str, Any]] = []
        after_key: str | None = None
        url = await self._resolve_node_url(host, "/store", client)
        if url is None:
            return None
        try:
            while True:
                params: dict[str, Any] = {"prefix": prefix, "limit": page_size}
                if include_values:
                    params["include_values"] = "true"
                if after_key is not None:
                    params["after_key"] = after_key
                resp = await client.get(
                    url,
                    params=params,
                    headers={"X-Node": self.node_name},
                )
                if resp.status_code != 200:
                    return None
                batch = resp.json().get("keys", [])
                if not batch:
                    break
                entries.extend(batch)
                if len(batch) < page_size:
                    break
                after_key = str(batch[-1]["key"])
            return entries
        except Exception:
            self._invalidate_dns(host)
            return None

    async def list_prefix(
        self,
        prefix: str,
        *,
        include_values: bool = True,
    ) -> dict[str, Any]:
        """List all keys matching prefix by merging listings from at least R nodes."""
        client = await self._get_client()
        target_hosts = self.effective_hosts
        tasks = [
            asyncio.create_task(
                self._list_one_host(host, prefix, client, include_values=include_values)
            )
            for host in target_hosts
        ]

        nodes_answered: list[str] = []
        by_key: dict[str, list[dict[str, Any]]] = {}
        r_needed = self.R
        mode = str(_quorum_config.get("mode", "strong")).lower()

        if tasks:
            done, _ = await asyncio.wait(tasks, timeout=2.5)
            task_to_host = dict(zip(tasks, target_hosts))
            for t in tasks:
                if not t.done():
                    t.cancel()
            for fut in done:
                host = task_to_host[fut]
                try:
                    batch = fut.result()
                except Exception:
                    batch = None
                if batch is None:
                    continue
                nodes_answered.append(host)
                for item in batch:
                    k = item.get("key")
                    if k:
                        rec = dict(item)
                        rec.setdefault("version", {})
                        by_key.setdefault(str(k), []).append(rec)

        quorum_met = len(nodes_answered) >= r_needed
        if not nodes_answered or (not quorum_met and mode != "relaxed"):
            raise QuorumNotMet(
                f"quorum_unavailable: Prefix list quorum not met: got {len(nodes_answered)}/{r_needed} responses for '{prefix}'",
                nodes_answered=nodes_answered,
                quorum_needed=r_needed,
            )

        merged_items: list[dict[str, Any]] = []
        for k in sorted(by_key.keys()):
            newest = dict(self._pick_newest(by_key[k]))
            newest.pop("_node", None)
            merged_items.append(newest)

        return {
            "prefix": prefix,
            "keys": merged_items,
            "count": len(merged_items),
            "acks": len(nodes_answered),
            "nodes_answered": nodes_answered,
            "quorum_met": quorum_met,
            "stale": not quorum_met,
            "served_by": self.node_name,
        }

    async def put_if_absent(self, key: str, value: str) -> dict[str, Any]:
        """Idempotent quorum write: returns duplicate=True without overwriting if key exists."""
        lock = self._key_locks.setdefault(key, asyncio.Lock())
        async with lock:
            client = await self._get_client()
            target_hosts = self.effective_hosts
            r_needed = self.R
            w_needed = self.W
            mode = str(_quorum_config.get("mode", "strong")).lower()

            read_tasks = [
                asyncio.create_task(self._read_one(host, key, client))
                for host in target_hosts
            ]
            existing: list[dict[str, Any]] = []
            missing: list[str] = []
            if read_tasks:
                done, _ = await asyncio.wait(read_tasks, timeout=1.0)
                for t in read_tasks:
                    if not t.done():
                        t.cancel()
                for fut in done:
                    res = fut.result()
                    if res is None:
                        continue
                    if res.get("_not_found"):
                        missing.append(res["_node"])
                    else:
                        existing.append(res)

            total_responses = len(existing) + len(missing)
            if total_responses == 0 or (mode != "relaxed" and total_responses < r_needed):
                answered = [r["_node"] for r in existing] + missing
                raise QuorumNotMet(
                    f"quorum_unavailable: Quorum not met checking key '{key}': {total_responses}/{r_needed}",
                    nodes_answered=answered,
                    quorum_needed=r_needed,
                )

            if existing:
                newest = self._pick_newest(existing)
                acks = [r["_node"] for r in existing]
                if len(acks) < w_needed and missing:
                    rep_tasks = [
                        asyncio.create_task(
                            self._write_one(
                                host,
                                key,
                                newest.get("value", value),
                                newest.get("version", {self.node_name: 1}),
                                float(newest.get("ts", time.time())),
                                client,
                            )
                        )
                        for host in missing
                    ]
                    done, _ = await asyncio.wait(rep_tasks, timeout=1.0)
                    for t in rep_tasks:
                        if not t.done():
                            t.cancel()
                    for fut in done:
                        res = fut.result()
                        if res is not None and res["_node"] not in acks:
                            acks.append(res["_node"])

                quorum_met = len(acks) >= w_needed
                if not quorum_met and mode != "relaxed":
                    raise QuorumNotMet(
                        f"quorum_unavailable: Write quorum not met for existing key '{key}': {len(acks)}/{w_needed}",
                        nodes_answered=acks,
                        quorum_needed=w_needed,
                    )
                return {
                    "key": key,
                    "value": newest.get("value"),
                    "version": newest.get("version"),
                    "ts": newest.get("ts"),
                    "acks": len(acks),
                    "nodes_answered": acks,
                    "quorum_met": quorum_met,
                    "duplicate": True,
                    "stale": not quorum_met,
                    "served_by": self.node_name,
                }

            version = {self.node_name: 1}
            ts = time.time()
            write_tasks = [
                asyncio.create_task(self._write_one(host, key, value, version, ts, client))
                for host in target_hosts
            ]
            acks = []
            effective_version = dict(version)
            if write_tasks:
                done, _ = await asyncio.wait(write_tasks, timeout=1.0)
                for t in write_tasks:
                    if not t.done():
                        t.cancel()
                for fut in done:
                    res = fut.result()
                    if res is not None and res.get("applied", False):
                        acks.append(res["_node"])
                        rec_ver = (res.get("record") or {}).get("version")
                        if isinstance(rec_ver, dict):
                            effective_version = merge(effective_version, rec_ver)

            quorum_met = len(acks) >= w_needed
            if not quorum_met:
                if mode == "relaxed" and len(acks) > 0:
                    missed = [h for h in self.hosts if h not in acks]
                    _hinted_handoff[key] = {
                        "key": key,
                        "value": value,
                        "version": effective_version,
                        "ts": ts,
                        "missed": missed,
                    }
                    return {
                        "key": key,
                        "value": value,
                        "version": effective_version,
                        "ts": ts,
                        "acks": len(acks),
                        "nodes_answered": acks,
                        "quorum_met": False,
                        "duplicate": False,
                        "stale": True,
                        "hinted_handoff": len(missed),
                        "served_by": self.node_name,
                    }
                raise QuorumNotMet(
                    f"quorum_unavailable: Write quorum not met: got {len(acks)}/{w_needed} acks for key '{key}'",
                    nodes_answered=acks,
                    quorum_needed=w_needed,
                )

            return {
                "key": key,
                "value": value,
                "version": effective_version,
                "ts": ts,
                "acks": len(acks),
                "nodes_answered": acks,
                "quorum_met": True,
                "duplicate": False,
                "stale": False,
                "served_by": self.node_name,
            }


class QuorumNotMet(Exception):
    """Raised when a quorum operation fails to get enough responses."""

    def __init__(
        self,
        message: str,
        nodes_answered: list[str] | None = None,
        quorum_needed: int = 0,
        not_found: bool = False,
    ) -> None:
        super().__init__(message)
        self.nodes_answered = nodes_answered or []
        self.quorum_needed = quorum_needed
        self.not_found = not_found
