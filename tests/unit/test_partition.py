"""Unit tests for CAP theorem partition and consistency modes (P17).

Tests:
- Controller partition state (get_blocked_for, set_partition, clear_partition)
- API side assignment by zone (zone-a/b -> 0, zone-c -> 1)
- STRONG (CP) mode: isolated side returns 503 (quorum_unavailable)
- RELAXED (AP) mode: isolated side accepts writes, buffers hinted handoff, reads return stale=true
- Hinted handoff flush on partition heal
- Anti-entropy conflict event emission when concurrent versions collide
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from typing import Any

import pytest

_root = Path(__file__).resolve().parent.parent.parent
for _p in [
    str(_root / "services" / "controller"),
    str(_root / "services" / "api" / "app"),
    str(_root / "services" / "storage"),
    str(_root / "services" / "common"),
]:
    if _p not in sys.path:
        sys.path.insert(0, _p)

from partition_state import clear_partition, get_blocked_for, get_partition, set_partition
from quorum import (
    QuorumNotMet,
    StorageClient,
    _hinted_handoff,
    _partition_state,
    _quorum_config,
    clear_hinted_handoff,
    flush_hinted_handoff,
    get_side_for_zone,
    set_partition_state,
)
from sentinel_common.versions import compare, merge


# ---------------------------------------------------------------------------
# Fake storage node for quorum client tests
# ---------------------------------------------------------------------------

class FakeStorageNode:
    def __init__(self, name: str, alive: bool = True):
        self.name = name
        self.alive = alive
        self.data: dict[str, dict[str, Any]] = {}

    def get(self, key: str) -> dict[str, Any] | None:
        if not self.alive:
            return None
        return self.data.get(key)

    def put(self, key: str, value: str, version: dict[str, int], ts: float) -> dict[str, Any] | None:
        if not self.alive:
            return None
        existing = self.data.get(key)
        if existing is None:
            self.data[key] = {
                "key": key,
                "value": value,
                "version": dict(version),
                "ts": ts,
                "deleted": False,
            }
            return {"applied": True, "record": dict(self.data[key])}
        else:
            rel = compare(version, existing["version"])
            applied = rel == "after" or (rel == "concurrent" and ts > existing["ts"])
            if applied:
                merged = merge(version, existing["version"])
                self.data[key] = {
                    "key": key,
                    "value": value,
                    "version": merged,
                    "ts": ts,
                    "deleted": False,
                }
            return {"applied": applied, "record": dict(self.data[key])}


def make_client_with_fakes(
    nodes: list[FakeStorageNode],
    node_name: str = "api-1",
    zone: str = "zone-a",
) -> StorageClient:
    hosts = [n.name for n in nodes]
    client = StorageClient(hosts=hosts, node_name=node_name, zone=zone)
    node_map = {n.name: n for n in nodes}

    async def fake_read_one(host, key, http_client):
        node = node_map.get(host)
        if node is None or not node.alive:
            return None
        rec = node.get(key)
        if rec is None:
            return {"_node": host, "_not_found": True}
        result = dict(rec)
        result["_node"] = host
        return result

    async def fake_write_one(host, key, value, version, ts, http_client):
        node = node_map.get(host)
        if node is None or not node.alive:
            return None
        result = node.put(key, value, version, ts)
        if result is None:
            return None
        result["_node"] = host
        return result

    client._read_one = fake_read_one
    client._write_one = fake_write_one
    from unittest.mock import AsyncMock
    client._get_client = AsyncMock(return_value=AsyncMock())
    return client


@pytest.fixture(autouse=True)
def reset_state():
    _quorum_config["n"] = 3
    _quorum_config["w"] = 2
    _quorum_config["r"] = 2
    _quorum_config["mode"] = "strong"
    clear_partition()
    set_partition_state(False, [])
    clear_hinted_handoff()
    yield
    clear_partition()
    set_partition_state(False, [])
    clear_hinted_handoff()


# ---------------------------------------------------------------------------
# Partition state unit tests
# ---------------------------------------------------------------------------

def test_partition_state_set_and_clear():
    assert get_partition()["active"] is False

    groups = [["storage-1", "storage-2"], ["storage-3"]]
    st = set_partition(groups, duration_s=15)
    assert st["active"] is True
    assert st["groups"] == groups
    assert st["duration_s"] == 15.0

    cleared = clear_partition()
    assert cleared["active"] is False
    assert cleared["groups"] == []


def test_get_blocked_for_storage_nodes():
    groups = [["storage-1", "storage-2"], ["storage-3"]]
    set_partition(groups)

    # storage-1 and storage-2 can reach each other, storage-3 is blocked
    assert get_blocked_for("storage-1") == ["storage-3"]
    assert get_blocked_for("storage-2") == ["storage-3"]

    # storage-3 cannot reach storage-1 or storage-2
    assert get_blocked_for("storage-3") == ["storage-1", "storage-2"]

    # When partition is cleared, no nodes are blocked
    clear_partition()
    assert get_blocked_for("storage-1") == []
    assert get_blocked_for("storage-3") == []


def test_side_assignment_by_zone():
    assert get_side_for_zone("zone-a") == 0
    assert get_side_for_zone("zone-b") == 0
    assert get_side_for_zone("zone-c") == 1
    assert get_side_for_zone(node_name="api-3") == 1
    assert get_side_for_zone(node_name="api-1") == 0


# ---------------------------------------------------------------------------
# Quorum client partition behavior (STRONG vs RELAXED)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_strong_mode_isolated_side_returns_503():
    """In STRONG mode (CP), the isolated side (storage-3 only) cannot meet quorum (W=2, R=2)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    groups = [["storage-1", "storage-2"], ["storage-3"]]
    set_partition_state(True, groups)

    # Coordinator on majority side (zone-a -> side 0 -> storage-1, storage-2)
    client_maj = make_client_with_fakes(nodes, node_name="api-1", zone="zone-a")
    put_res = await client_maj.put("k1", "maj_value")
    assert put_res["quorum_met"] is True
    assert put_res["acks"] == 2
    assert set(put_res["nodes_answered"]) == {"storage-1", "storage-2"}

    get_res = await client_maj.get("k1")
    assert get_res["quorum_met"] is True
    assert get_res["value"] == "maj_value"

    # Coordinator on isolated side (zone-c -> side 1 -> storage-3 only)
    client_iso = make_client_with_fakes(nodes, node_name="api-3", zone="zone-c")

    with pytest.raises(QuorumNotMet) as exc_put:
        await client_iso.put("k2", "iso_value")
    assert "quorum_unavailable" in str(exc_put.value)
    assert exc_put.value.quorum_needed == 2

    with pytest.raises(QuorumNotMet) as exc_get:
        await client_iso.get("k1")
    assert "quorum_unavailable" in str(exc_get.value)
    assert exc_get.value.quorum_needed == 2


@pytest.mark.asyncio
async def test_relaxed_mode_both_sides_accept_writes_and_read_stale():
    """In RELAXED mode (AP), isolated side accepts writes, buffers hinted handoff, and serves stale reads."""
    _quorum_config["mode"] = "relaxed"
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    groups = [["storage-1", "storage-2"], ["storage-3"]]
    set_partition_state(True, groups)

    # Majority side writes
    client_maj = make_client_with_fakes(nodes, node_name="api-1", zone="zone-a")
    res_maj = await client_maj.put("k_shared", "val_maj")
    assert res_maj["quorum_met"] is True

    # Isolated side writes (only storage-3 reachable, but accepted with stale=True)
    client_iso = make_client_with_fakes(nodes, node_name="api-3", zone="zone-c")
    res_iso = await client_iso.put("k_shared", "val_iso")
    assert res_iso["quorum_met"] is False
    assert res_iso["stale"] is True
    assert res_iso["acks"] == 1
    assert "k_shared" in _hinted_handoff

    # Isolated side reads key (only 1 node answered -> returns stale=True)
    get_iso = await client_iso.get("k_shared")
    assert get_iso["value"] == "val_iso"
    assert get_iso["stale"] is True
    assert get_iso["quorum_met"] is False


@pytest.mark.asyncio
async def test_hinted_handoff_flush_on_heal():
    """When partition heals, buffered hinted handoff writes are delivered to previously missed nodes."""
    _quorum_config["mode"] = "relaxed"
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    groups = [["storage-1", "storage-2"], ["storage-3"]]
    set_partition_state(True, groups)

    # Write from isolated side (storage-3 only)
    client_iso = make_client_with_fakes(nodes, node_name="api-3", zone="zone-c")
    await client_iso.put("k_hint", "val_hint")
    assert "k_hint" in _hinted_handoff
    assert "storage-1" not in nodes[0].data
    assert "storage-2" not in nodes[1].data

    # Heal partition
    set_partition_state(False, [])

    # Flush hinted handoff
    flushed = await flush_hinted_handoff(client_iso)
    assert flushed >= 2
    assert nodes[0].data.get("k_hint", {}).get("value") == "val_hint"
    assert nodes[1].data.get("k_hint", {}).get("value") == "val_hint"
    assert len(_hinted_handoff) == 0


@pytest.mark.asyncio
async def test_anti_entropy_emits_conflict_event_on_concurrent_write(tmp_path):
    """When two sides write the same key while partitioned, anti-entropy picks higher ts and emits conflict event."""
    import importlib.util as _ilu
    _storage_app = _root / "services" / "storage" / "app"

    def _load(name: str, p: Path):
        spec = _ilu.spec_from_file_location(name, str(p))
        mod = _ilu.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        return mod

    st_store = _load("storage_store_part", _storage_app / "store.py")
    st_sync = _load("storage_sync_part", _storage_app / "sync.py")

    db = str(tmp_path / "part_test.db")
    st_store.init_db(db)

    # Local has write with version {api-1: 1} and ts=100.0
    st_store.db_put("conflict_key", "local_val", {"api-1": 1}, 100.0, db_path=db)

    # Peer has concurrent write with version {api-3: 1} and ts=200.0 (peer wins)
    class FakePeer:
        name = "storage-3"
        data = {
            "conflict_key": {
                "key": "conflict_key",
                "value": "peer_val_wins",
                "version": {"api-3": 1},
                "ts": 200.0,
                "deleted": False,
            }
        }

    import httpx
    def handler(request: httpx.Request):
        p = request.url.path
        if p == "/store":
            return httpx.Response(200, json={"keys": [{"key": "conflict_key", "version": {"api-3": 1}, "ts": 200.0}]})
        if p == "/store/conflict_key":
            return httpx.Response(200, json=FakePeer.data["conflict_key"])
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    syncer = st_sync.AntiEntropySyncer(
        node_name="storage-1",
        peers=["storage-3"],
        db_path=db,
        transport=transport,
    )

    conflict_events = []
    st_sync.add_conflict_callback(lambda data: conflict_events.append(data))

    res = await syncer.sync_with_peer("storage-3")
    assert res["pulled"] == 1

    # Winner record is in local DB with merged version
    rec = st_store.db_get("conflict_key", db)
    assert rec["value"] == "peer_val_wins"
    assert rec["version"] == {"api-1": 1, "api-3": 1}

    # Conflict event was captured
    assert len(conflict_events) == 1
    assert conflict_events[0]["key"] == "conflict_key"
    assert "local_val" in conflict_events[0]["both_values"]
    assert "peer_val_wins" in conflict_events[0]["both_values"]
