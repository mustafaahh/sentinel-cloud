"""Anti-entropy background synchronization for Sentinel Storage Node (P16/P17).

Periodically picks one peer storage node, pulls its paged key/version list,
and pulls newer keys from the peer or pushes newer local keys to the peer.
Detects concurrent write conflicts after network partitions and emits conflict events.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import sys
from pathlib import Path
from typing import Any, Callable

import httpx

# In dev: services/common is 3 levels up from app/sync.py (services/storage/app)
# In container: PYTHONPATH=/app/services/common handles discovery
_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402
from sentinel_common.versions import compare  # noqa: E402

try:
    from app.store import db_get, db_list, db_put
except ImportError:
    import importlib.util as _ilu

    _store_mod = sys.modules.get("storage_store")
    if _store_mod is None:
        _store_path = str(Path(__file__).resolve().parent / "store.py")
        _spec = _ilu.spec_from_file_location("storage_store", _store_path)
        assert _spec is not None and _spec.loader is not None
        _store_mod = _ilu.module_from_spec(_spec)
        sys.modules["storage_store"] = _store_mod
        _spec.loader.exec_module(_store_mod)
    db_get = _store_mod.db_get
    db_list = _store_mod.db_list
    db_put = _store_mod.db_put

logger = logging.getLogger("storage.sync")

_DEFAULT_STORAGE_NODES = "storage-1,storage-2,storage-3"
_DEFAULT_STORAGE_PORT = 7000
_DEFAULT_SYNC_INTERVAL_S = 10.0

# Module-level counters exposed via GET /admin/stats
_sync_stats: dict[str, int] = {
    "syncs": 0,
    "keys_pulled": 0,
    "keys_pushed": 0,
}

# Blocked peers due to network partitions (P17)
_blocked_peers: set[str] = set()

# Conflict callbacks (useful for unit tests)
_conflict_callbacks: list[Callable[[dict[str, Any]], None]] = []


def set_blocked_peers(peers: set[str] | list[str]) -> None:
    """Set the collection of peer node names to skip during partition."""
    global _blocked_peers
    _blocked_peers = set(peers)


def get_blocked_peers() -> set[str]:
    return set(_blocked_peers)


def add_conflict_callback(cb: Callable[[dict[str, Any]], None]) -> None:
    _conflict_callbacks.append(cb)


def clear_conflict_callbacks() -> None:
    _conflict_callbacks.clear()


def get_sync_stats() -> dict[str, int]:
    """Return a copy of the anti-entropy sync counters."""
    return dict(_sync_stats)


def reset_sync_stats() -> None:
    """Reset anti-entropy counters (useful for unit tests)."""
    _sync_stats["syncs"] = 0
    _sync_stats["keys_pulled"] = 0
    _sync_stats["keys_pushed"] = 0


def _resolve_peers(node_name: str, raw_nodes: str | None = None) -> list[str]:
    """Return peer hostnames excluding this node."""
    raw = raw_nodes if raw_nodes is not None else os.environ.get("STORAGE_NODES", _DEFAULT_STORAGE_NODES)
    peers: list[str] = []
    for entry in raw.split(","):
        host = entry.strip()
        if not host:
            continue
        base_name = host.split(":", 1)[0]
        if host == node_name or base_name == node_name:
            continue
        peers.append(host)
    return peers


def _compare_entries(local_entry: dict[str, Any] | None, peer_entry: dict[str, Any] | None) -> str:
    """Determine sync direction for a key: 'pull', 'push', or 'equal'."""
    if local_entry is None and peer_entry is None:
        return "equal"
    if local_entry is None:
        return "pull"
    if peer_entry is None:
        return "push"

    rel = compare(peer_entry["version"], local_entry["version"])
    if rel == "after":
        return "pull"
    if rel == "before":
        return "push"
    if rel == "concurrent":
        peer_ts = float(peer_entry.get("ts", 0.0))
        local_ts = float(local_entry.get("ts", 0.0))
        if peer_ts > local_ts:
            return "pull"
        if local_ts > peer_ts:
            return "push"
    return "equal"


class AntiEntropySyncer:
    """Background anti-entropy client comparing key versions against peer nodes."""

    def __init__(
        self,
        node_name: str | None = None,
        peers: list[str] | None = None,
        db_path: str | None = None,
        page_size: int = 100,
        interval_s: float | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.node_name: str = node_name or os.environ.get("NODE_NAME", "storage-1")
        self.peers: list[str] = peers if peers is not None else _resolve_peers(self.node_name)
        self.db_path: str | None = db_path
        self.page_size: int = page_size
        self.interval_s: float = (
            interval_s
            if interval_s is not None
            else float(os.environ.get("SYNC_INTERVAL_S", str(_DEFAULT_SYNC_INTERVAL_S)))
        )
        self._transport = transport
        self._storage_port = int(os.environ.get("STORAGE_PORT", str(_DEFAULT_STORAGE_PORT)))
        self._peer_idx = random.randrange(len(self.peers)) if self.peers else 0

    def _node_url(self, host: str, path: str) -> str:
        if host.startswith("http://") or host.startswith("https://"):
            return f"{host.rstrip('/')}{path}"
        if ":" in host:
            return f"http://{host}{path}"
        return f"http://{host}:{self._storage_port}{path}"

    def _make_client(self) -> httpx.AsyncClient:
        kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(2.0, connect=0.5),
            "headers": {"X-Node": self.node_name},
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    def _list_local_keys(self) -> list[dict[str, Any]]:
        """Read all local keys and versions using paged db_list queries."""
        entries: list[dict[str, Any]] = []
        after_key: str | None = None
        while True:
            batch = db_list(after_key=after_key, limit=self.page_size, db_path=self.db_path)
            if not batch:
                break
            entries.extend(batch)
            if len(batch) < self.page_size:
                break
            after_key = batch[-1]["key"]
        return entries

    async def _fetch_peer_keys(
        self, peer: str, client: httpx.AsyncClient,
    ) -> list[dict[str, Any]] | None:
        """Pull a peer's full key/version list via paged GET /store requests."""
        entries: list[dict[str, Any]] = []
        after_key: str | None = None
        while True:
            params: dict[str, Any] = {"limit": self.page_size}
            if after_key is not None:
                params["after_key"] = after_key
            try:
                resp = await client.get(self._node_url(peer, "/store"), params=params)
                if resp.status_code != 200:
                    return None
                batch = resp.json().get("keys", [])
            except Exception as exc:
                logger.debug("Failed to list keys from %s: %s", peer, exc)
                return None

            if not batch:
                break
            entries.extend(batch)
            if len(batch) < self.page_size:
                break
            after_key = batch[-1]["key"]
        return entries

    async def _pull_key(self, peer: str, key: str, client: httpx.AsyncClient) -> bool:
        """Fetch a full record from peer and apply it locally."""
        try:
            resp = await client.get(self._node_url(peer, f"/store/{key}"))
            if resp.status_code != 200:
                return False
            rec = resp.json()
            applied, _ = db_put(
                key,
                rec["value"],
                rec["version"],
                rec["ts"],
                db_path=self.db_path,
            )
            return applied
        except Exception as exc:
            logger.debug("Failed to pull key %s from %s: %s", key, peer, exc)
            return False

    async def _push_key(self, peer: str, key: str, client: httpx.AsyncClient) -> bool:
        """Read local record and PUT it to the peer."""
        rec = db_get(key, db_path=self.db_path)
        if rec is None:
            return False
        body = {"value": rec["value"], "version": rec["version"], "ts": rec["ts"]}
        try:
            resp = await client.put(self._node_url(peer, f"/store/{key}"), json=body)
            if resp.status_code != 200:
                return False
            return bool(resp.json().get("applied", False))
        except Exception as exc:
            logger.debug("Failed to push key %s to %s: %s", key, peer, exc)
            return False

    async def _publish_conflict_event(
        self, key: str, val1: str, val2: str, client: httpx.AsyncClient,
    ) -> None:
        """Publish a conflict event when two partitioned sides wrote the same key."""
        evt_data = {
            "key": key,
            "values": [val1, val2],
            "both_values": [val1, val2],
            "local_value": val1,
            "peer_value": val2,
        }
        for cb in list(_conflict_callbacks):
            try:
                cb(evt_data)
            except Exception:
                pass

        controller = os.environ.get("CONTROLLER_URL", "http://controller:9000")
        url = f"{controller}/api/events"
        payload = {
            "type": "conflict",
            "severity": "warning",
            "node": self.node_name,
            "message": f"Conflict detected on key '{key}': resolved by higher timestamp",
            "data": evt_data,
        }
        try:
            await client.post(
                url,
                json=payload,
                headers=get_service_auth_headers(self.node_name),
                timeout=2.0,
            )
        except Exception as exc:
            logger.debug("Failed to post conflict event to controller: %s", exc)

    async def sync_with_peer(
        self, peer: str, client: httpx.AsyncClient | None = None,
    ) -> dict[str, int]:
        """Synchronize local store with a single peer node."""
        if peer in _blocked_peers:
            return {"synced": 0, "pulled": 0, "pushed": 0}

        own_client = client is None
        http_client = self._make_client() if own_client else client
        try:
            peer_entries = await self._fetch_peer_keys(peer, http_client)
            if peer_entries is None:
                return {"synced": 0, "pulled": 0, "pushed": 0}

            local_entries = self._list_local_keys()
            peer_map = {e["key"]: e for e in peer_entries}
            local_map = {e["key"]: e for e in local_entries}

            pulled = 0
            pushed = 0
            for key in sorted(set(peer_map.keys()) | set(local_map.keys())):
                p_entry = peer_map.get(key)
                l_entry = local_map.get(key)
                action = _compare_entries(l_entry, p_entry)
                is_conflict = (
                    l_entry is not None
                    and p_entry is not None
                    and compare(p_entry["version"], l_entry["version"]) == "concurrent"
                )

                if action == "pull":
                    local_val = (db_get(key, db_path=self.db_path) or {}).get("value", "")
                    if await self._pull_key(peer, key, http_client):
                        pulled += 1
                        if is_conflict:
                            peer_val = (db_get(key, db_path=self.db_path) or {}).get("value", "")
                            await self._publish_conflict_event(key, local_val, peer_val, http_client)
                elif action == "push":
                    local_val = (db_get(key, db_path=self.db_path) or {}).get("value", "")
                    if await self._push_key(peer, key, http_client):
                        pushed += 1
                        if is_conflict:
                            try:
                                peer_rec = await http_client.get(self._node_url(peer, f"/store/{key}"))
                                peer_val = peer_rec.json().get("value", "") if peer_rec.status_code == 200 else ""
                            except Exception:
                                peer_val = ""
                            await self._publish_conflict_event(key, local_val, peer_val, http_client)

            _sync_stats["syncs"] += 1
            _sync_stats["keys_pulled"] += pulled
            _sync_stats["keys_pushed"] += pushed
            return {"synced": 1, "pulled": pulled, "pushed": pushed}
        finally:
            if own_client:
                await http_client.aclose()

    def _pick_peer(self) -> str | None:
        available = [p for p in self.peers if p not in _blocked_peers]
        if not available:
            return None
        peer = available[self._peer_idx % len(available)]
        self._peer_idx = (self._peer_idx + 1) % len(available)
        return peer

    async def sync_once(self, client: httpx.AsyncClient | None = None) -> dict[str, int]:
        """Pick one peer and run one anti-entropy sync pass."""
        peer = self._pick_peer()
        if peer is None:
            return {"synced": 0, "pulled": 0, "pushed": 0}
        return await self.sync_with_peer(peer, client=client)

    async def run(self) -> None:
        """Background loop: sync with one peer every interval_s seconds."""
        await asyncio.sleep(min(2.0, self.interval_s))
        async with self._make_client() as client:
            while True:
                try:
                    await self.sync_once(client=client)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("Anti-entropy round error: %s", exc)
                await asyncio.sleep(self.interval_s)


async def sync_loop(
    node_name: str | None = None,
    peers: list[str] | None = None,
    interval_s: float | None = None,
) -> None:
    """Convenience entry point for FastAPI lifespan."""
    syncer = AntiEntropySyncer(node_name=node_name, peers=peers, interval_s=interval_s)
    await syncer.run()
