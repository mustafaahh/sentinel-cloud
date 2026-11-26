"""Unit tests for anti-entropy synchronization (P16).

Uses a temporary SQLite DB for the local storage node and in-memory fake peers
backed by httpx.MockTransport to test paged key listing, pull, push,
concurrent version conflict resolution, and stats counters.
"""

from __future__ import annotations

import importlib.util as _ilu
import json
import os
import sys
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

# ---------------------------------------------------------------------------
# Path setup (load storage modules directly to avoid 'app' collision with controller)
# ---------------------------------------------------------------------------
_root = Path(__file__).resolve().parent.parent.parent
_common = str(_root / "services" / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)


def _load_module(name: str, path: Path):
    if name in sys.modules:
        return sys.modules[name]
    spec = _ilu.spec_from_file_location(name, str(path))
    assert spec is not None and spec.loader is not None
    mod = _ilu.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_storage_app = _root / "services" / "storage" / "app"
store = _load_module("storage_store", _storage_app / "store.py")
sync_mod = _load_module("storage_sync", _storage_app / "sync.py")

AntiEntropySyncer = sync_mod.AntiEntropySyncer
_resolve_peers = sync_mod._resolve_peers
get_sync_stats = sync_mod.get_sync_stats
reset_sync_stats = sync_mod.reset_sync_stats
from sentinel_common.versions import compare, merge  # noqa: E402


# ---------------------------------------------------------------------------
# Fake peer storage node + httpx.MockTransport
# ---------------------------------------------------------------------------

class FakePeerNode:
    """In-memory peer storage node implementing /store, /store/{key} GET & PUT."""

    def __init__(self, name: str, alive: bool = True) -> None:
        self.name = name
        self.alive = alive
        self.data: dict[str, dict[str, Any]] = {}
        self.list_calls: list[tuple[str | None, int]] = []

    def seed(self, key: str, value: str, version: dict[str, int], ts: float) -> None:
        self.data[key] = {
            "key": key,
            "value": value,
            "version": dict(version),
            "ts": ts,
            "deleted": False,
        }

    def list_keys(self, after_key: str | None, limit: int) -> list[dict[str, Any]]:
        self.list_calls.append((after_key, limit))
        keys = sorted(self.data.keys())
        if after_key:
            keys = [k for k in keys if k > after_key]
        keys = keys[:limit]
        return [
            {"key": k, "version": dict(self.data[k]["version"]), "ts": self.data[k]["ts"]}
            for k in keys
        ]

    def put(self, key: str, value: str, version: dict[str, int], ts: float) -> dict[str, Any]:
        existing = self.data.get(key)
        if existing is None:
            self.seed(key, value, version, ts)
            return {"applied": True, "record": dict(self.data[key])}

        rel = compare(version, existing["version"])
        applied = rel == "after" or (rel == "concurrent" and ts > existing["ts"])
        if applied:
            merged = merge(version, existing["version"])
            self.seed(key, value, merged, ts)
        return {"applied": applied, "record": dict(self.data[key])}


def make_mock_transport(peers: dict[str, FakePeerNode]) -> httpx.MockTransport:
    """Route httpx requests to FakePeerNode instances by hostname."""

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        node = peers.get(host)
        if node is None or not node.alive:
            raise httpx.ConnectError(f"Connection refused: {host}", request=request)

        path = request.url.path
        if path == "/store" and request.method == "GET":
            qs = parse_qs(urlparse(str(request.url)).query)
            after_key = qs.get("after_key", [None])[0]
            limit = int(qs.get("limit", ["100"])[0])
            return httpx.Response(200, json={"keys": node.list_keys(after_key, limit)})

        if path.startswith("/store/") and request.method == "GET":
            key = path[len("/store/"):]
            rec = node.data.get(key)
            if rec is None:
                return httpx.Response(404, json={"detail": "Not found"})
            return httpx.Response(200, json=rec)

        if path.startswith("/store/") and request.method == "PUT":
            key = path[len("/store/"):]
            body = json.loads(request.content.decode())
            res = node.put(key, body["value"], body["version"], body["ts"])
            return httpx.Response(200, json=res)

        return httpx.Response(404, json={"detail": "Unknown route"})

    return httpx.MockTransport(handler)


@pytest.fixture
def local_db(tmp_path):
    db = str(tmp_path / "local.db")
    store._stats["writes"] = 0
    store._stats["ignored_writes"] = 0
    reset_sync_stats()
    store.init_db(db)
    yield db


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_resolve_peers_excludes_self():
    peers = _resolve_peers("storage-2", "storage-1,storage-2,storage-3")
    assert peers == ["storage-1", "storage-3"]


@pytest.mark.asyncio
async def test_sync_pulls_missing_and_newer_keys(local_db):
    peer = FakePeerNode("storage-2")
    peer.seed("k_missing", "from_peer", {"api-1": 1}, 100.0)
    peer.seed("k_newer", "new_val", {"api-1": 3}, 300.0)

    store.db_put("k_newer", "old_val", {"api-1": 1}, 100.0, db_path=local_db)

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        transport=transport,
    )

    res = await syncer.sync_with_peer("storage-2")
    assert res == {"synced": 1, "pulled": 2, "pushed": 0}

    assert store.db_get("k_missing", local_db)["value"] == "from_peer"
    assert store.db_get("k_newer", local_db)["value"] == "new_val"
    assert store.db_get("k_newer", local_db)["version"] == {"api-1": 3}

    stats = get_sync_stats()
    assert stats == {"syncs": 1, "keys_pulled": 2, "keys_pushed": 0}


@pytest.mark.asyncio
async def test_sync_pushes_local_only_and_newer_keys(local_db):
    peer = FakePeerNode("storage-2")
    peer.seed("k_stale", "old_peer", {"api-1": 1}, 100.0)

    store.db_put("k_local_only", "only_here", {"api-1": 1}, 150.0, db_path=local_db)
    store.db_put("k_stale", "fresh_local", {"api-1": 2}, 200.0, db_path=local_db)

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        transport=transport,
    )

    res = await syncer.sync_with_peer("storage-2")
    assert res == {"synced": 1, "pulled": 0, "pushed": 2}

    assert peer.data["k_local_only"]["value"] == "only_here"
    assert peer.data["k_stale"]["value"] == "fresh_local"
    assert peer.data["k_stale"]["version"] == {"api-1": 2}

    stats = get_sync_stats()
    assert stats == {"syncs": 1, "keys_pulled": 0, "keys_pushed": 2}


@pytest.mark.asyncio
async def test_sync_concurrent_versions_resolve_by_ts_and_merge(local_db):
    peer = FakePeerNode("storage-2")
    # Peer has newer ts on k_pull, older ts on k_push
    peer.seed("k_pull", "peer_wins", {"api-2": 1}, 500.0)
    peer.seed("k_push", "peer_loses", {"api-2": 1}, 100.0)

    store.db_put("k_pull", "local_loses", {"api-1": 1}, 200.0, db_path=local_db)
    store.db_put("k_push", "local_wins", {"api-1": 1}, 400.0, db_path=local_db)

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        transport=transport,
    )

    res = await syncer.sync_with_peer("storage-2")
    assert res == {"synced": 1, "pulled": 1, "pushed": 1}

    rec_pull = store.db_get("k_pull", local_db)
    assert rec_pull["value"] == "peer_wins"
    assert rec_pull["version"] == {"api-1": 1, "api-2": 1}

    rec_push = peer.data["k_push"]
    assert rec_push["value"] == "local_wins"
    assert rec_push["version"] == {"api-1": 1, "api-2": 1}


@pytest.mark.asyncio
async def test_sync_paged_key_listing(local_db):
    """Verify syncer pages through /store using after_key and limit."""
    peer = FakePeerNode("storage-2")
    for i in range(1, 6):
        peer.seed(f"key_{i:02d}", f"val_{i}", {"api-1": 1}, float(i))

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        page_size=2,
        transport=transport,
    )

    res = await syncer.sync_with_peer("storage-2")
    assert res == {"synced": 1, "pulled": 5, "pushed": 0}
    assert store.db_key_count(local_db) == 5
    # With 5 keys and page_size=2, should make 3 /store calls: (None,2), ('key_02',2), ('key_04',2)
    assert len(peer.list_calls) == 3
    assert peer.list_calls == [(None, 2), ("key_02", 2), ("key_04", 2)]


@pytest.mark.asyncio
async def test_sync_equal_versions_no_transfers(local_db):
    peer = FakePeerNode("storage-2")
    peer.seed("k1", "same", {"api-1": 1}, 100.0)
    store.db_put("k1", "same", {"api-1": 1}, 100.0, db_path=local_db)

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        transport=transport,
    )

    res = await syncer.sync_with_peer("storage-2")
    assert res == {"synced": 1, "pulled": 0, "pushed": 0}
    assert get_sync_stats() == {"syncs": 1, "keys_pulled": 0, "keys_pushed": 0}


@pytest.mark.asyncio
async def test_sync_unreachable_peer_handled_gracefully(local_db):
    peer = FakePeerNode("storage-2", alive=False)
    store.db_put("k1", "v1", {"api-1": 1}, 100.0, db_path=local_db)

    transport = make_mock_transport({"storage-2": peer})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2"],
        db_path=local_db,
        transport=transport,
    )

    res = await syncer.sync_once()
    assert res == {"synced": 0, "pulled": 0, "pushed": 0}
    assert get_sync_stats() == {"syncs": 0, "keys_pulled": 0, "keys_pushed": 0}


@pytest.mark.asyncio
async def test_sync_once_rotates_peers(local_db):
    p2 = FakePeerNode("storage-2")
    p3 = FakePeerNode("storage-3")
    p2.seed("k_from_2", "v2", {"api-1": 1}, 10.0)
    p3.seed("k_from_3", "v3", {"api-1": 1}, 20.0)

    transport = make_mock_transport({"storage-2": p2, "storage-3": p3})
    syncer = AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-2", "storage-3"],
        db_path=local_db,
        transport=transport,
    )

    await syncer.sync_once()
    await syncer.sync_once()

    assert store.db_get("k_from_2", local_db)["value"] == "v2"
    assert store.db_get("k_from_3", local_db)["value"] == "v3"
    # Second peer sync also propagates the key pulled in the first sync
    assert get_sync_stats() == {"syncs": 2, "keys_pulled": 2, "keys_pushed": 1}
