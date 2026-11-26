"""Quorum-aware storage client for Sentinel API nodes (P15).

Reads and writes across N storage nodes with configurable W (write quorum)
and R (read quorum) obtained from the controller.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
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


def get_quorum_config() -> dict[str, Any]:
    return dict(_quorum_config)


async def poll_config_loop() -> None:
    """Background task: poll controller for storage config every 2 seconds."""
    controller = os.environ.get("CONTROLLER_URL", f"http://{_DEFAULT_CONTROLLER}")
    url = f"{controller}/api/config/storage"
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            try:
                resp = await client.get(url)
                if resp.status_code == 200:
                    data = resp.json()
                    for key in ("n", "w", "r", "mode"):
                        if key in data:
                            _quorum_config[key] = data[key]
            except Exception as exc:
                logger.debug("Config poll failed: %s", exc)
            await asyncio.sleep(2.0)


# ---------------------------------------------------------------------------
# StorageClient
# ---------------------------------------------------------------------------

class StorageClient:
    """Async quorum client talking to N storage nodes via httpx."""

    def __init__(
        self,
        hosts: list[str] | None = None,
        node_name: str | None = None,
    ) -> None:
        raw = os.environ.get("STORAGE_NODES", _DEFAULT_STORAGE_NODES)
        self.hosts: list[str] = hosts or [h.strip() for h in raw.split(",") if h.strip()]
        self.node_name: str = node_name or os.environ.get("NODE_NAME", "api-1")
        self._client: httpx.AsyncClient | None = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(1.0, connect=0.3)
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

    async def _read_one(
        self, host: str, key: str, client: httpx.AsyncClient,
    ) -> dict[str, Any] | None:
        """GET /store/{key} from a single storage node.

        Returns record dict, {'_node': host, '_not_found': True} on 404, or None on error.
        """
        url = self._node_url(host, f"/store/{key}")
        try:
            resp = await client.get(url)
            if resp.status_code == 200:
                data = resp.json()
                data["_node"] = host
                return data
            if resp.status_code == 404:
                return {"_node": host, "_not_found": True}
            return None
        except Exception:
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
        url = self._node_url(host, f"/store/{key}")
        body = {"value": value, "version": version, "ts": ts}
        try:
            resp = await client.put(url, json=body)
            if resp.status_code == 200:
                data = resp.json()
                data["_node"] = host
                return data
            return None
        except Exception:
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
        """Read from all N in parallel, wait for R answers, pick newest.

        Triggers background read repair for any node that answered with an
        older version (or 404).

        Returns dict with: value, version, ts, nodes_answered, quorum_met, served_by.
        Raises QuorumNotMet if fewer than R nodes respond.
        """
        client = await self._get_client()
        tasks = [
            asyncio.create_task(self._read_one(host, key, client))
            for host in self.hosts
        ]

        results: list[dict[str, Any]] = []
        nodes_answered: list[str] = []
        missing_nodes: list[str] = []
        r_needed = self.R

        # Gather all with timeout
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

        # Cancel remaining tasks
        for t in tasks:
            if not t.done():
                t.cancel()

        quorum_met = len(results) >= r_needed

        if not results:
            raise QuorumNotMet(
                f"No storage nodes responded for key '{key}'",
                nodes_answered=[],
                quorum_needed=r_needed,
            )

        if not quorum_met:
            raise QuorumNotMet(
                f"Read quorum not met: got {len(results)}/{r_needed} responses for key '{key}'",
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
            "served_by": self.node_name,
        }

    async def put(self, key: str, value: str) -> dict[str, Any]:
        """Write with quorum.

        1. Read latest version from all nodes.
        2. Increment this node's counter in the version vector.
        3. Write to all N in parallel (1s timeout).
        4. Succeed when W acknowledge.

        Returns dict with: key, value, version, acks, nodes_answered, quorum_met, served_by.
        Raises QuorumNotMet if fewer than W nodes acknowledge.
        """
        client = await self._get_client()

        # Step 1: Read latest version from all nodes
        read_tasks = [
            asyncio.create_task(self._read_one(host, key, client))
            for host in self.hosts
        ]
        done, _ = await asyncio.wait(read_tasks, timeout=1.0)
        for t in read_tasks:
            if not t.done():
                t.cancel()

        existing: list[dict[str, Any]] = []
        for fut in done:
            res = fut.result()
            if res is not None and not res.get("_not_found"):
                existing.append(res)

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

        # Step 3: Write to all N in parallel
        write_tasks = [
            asyncio.create_task(
                self._write_one(host, key, value, merged_version, ts, client)
            )
            for host in self.hosts
        ]
        done, _ = await asyncio.wait(write_tasks, timeout=1.0)
        for t in write_tasks:
            if not t.done():
                t.cancel()

        acks: list[str] = []
        for fut in done:
            res = fut.result()
            if res is not None and res.get("applied", False):
                acks.append(res["_node"])

        w_needed = self.W
        quorum_met = len(acks) >= w_needed

        if not quorum_met:
            raise QuorumNotMet(
                f"Write quorum not met: got {len(acks)}/{w_needed} acks for key '{key}'",
                nodes_answered=acks,
                quorum_needed=w_needed,
            )

        return {
            "key": key,
            "value": value,
            "version": merged_version,
            "ts": ts,
            "acks": len(acks),
            "nodes_answered": acks,
            "quorum_met": True,
            "served_by": self.node_name,
        }


class QuorumNotMet(Exception):
    """Raised when a quorum operation fails to get enough responses."""

    def __init__(
        self,
        message: str,
        nodes_answered: list[str] | None = None,
        quorum_needed: int = 0,
    ) -> None:
        super().__init__(message)
        self.nodes_answered = nodes_answered or []
        self.quorum_needed = quorum_needed
