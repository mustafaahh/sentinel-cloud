"""Unit tests for quorum reads and writes (P15).

Uses fake storage nodes implemented as in-memory dicts to test:
- Successful quorum read/write with all nodes up
- One node down still works (W=2, R=2 out of 3)
- Two nodes down returns 503 (quorum not met)
- Newest version wins on read
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

# ---------------------------------------------------------------------------
# Path setup – import the quorum module from services/api/app
# ---------------------------------------------------------------------------
_root = Path(__file__).resolve().parent.parent.parent
_api_app = _root / "services" / "api" / "app"
_common = _root / "services" / "common"

for p in [str(_api_app), str(_common)]:
    if p not in sys.path:
        sys.path.insert(0, p)

from quorum import (  # noqa: E402
    READ_REPAIRS_TOTAL,
    QuorumNotMet,
    StorageClient,
    _quorum_config,
    get_quorum_config,
)
from sentinel_common.versions import compare, merge  # noqa: E402


# ---------------------------------------------------------------------------
# Fake storage node
# ---------------------------------------------------------------------------

class FakeStorageNode:
    """In-memory storage node that mimics the real storage API."""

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
            # First write
            self.data[key] = {
                "key": key,
                "value": value,
                "version": version,
                "ts": ts,
                "deleted": False,
            }
            return {"applied": True, "record": self.data[key]}
        else:
            rel = compare(version, existing["version"])
            applied = False
            if rel == "after":
                applied = True
            elif rel == "concurrent" and ts > existing["ts"]:
                applied = True

            if applied:
                merged = merge(version, existing["version"])
                self.data[key] = {
                    "key": key,
                    "value": value,
                    "version": merged,
                    "ts": ts,
                    "deleted": False,
                }
            return {"applied": applied, "record": self.data[key]}


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------

def make_client_with_fakes(
    nodes: list[FakeStorageNode],
    node_name: str = "api-test",
) -> StorageClient:
    """Create a StorageClient with mocked _read_one and _write_one using fake nodes."""
    hosts = [n.name for n in nodes]
    client = StorageClient(hosts=hosts, node_name=node_name)
    node_map = {n.name: n for n in nodes}

    original_read = client._read_one
    original_write = client._write_one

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
    # Mock the HTTP client getter
    client._get_client = AsyncMock(return_value=AsyncMock())

    return client


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def reset_quorum_config():
    """Reset quorum config to defaults before each test."""
    _quorum_config["n"] = 3
    _quorum_config["w"] = 2
    _quorum_config["r"] = 2
    _quorum_config["mode"] = "strong"
    yield


@pytest.mark.asyncio
async def test_put_success_all_nodes_up():
    """Write succeeds when all 3 nodes respond (W=2 needed)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    result = await client.put("key1", "value1")

    assert result["quorum_met"] is True
    assert result["acks"] >= 2
    assert result["key"] == "key1"
    assert result["value"] == "value1"
    assert result["served_by"] == "api-test"
    assert "api-test" in result["version"]
    assert result["version"]["api-test"] == 1

    # All nodes should have the data
    for node in nodes:
        assert "key1" in node.data
        assert node.data["key1"]["value"] == "value1"


@pytest.mark.asyncio
async def test_get_success_all_nodes_up():
    """Read succeeds when all 3 nodes respond (R=2 needed)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    # Write first
    await client.put("key1", "hello")

    # Read
    result = await client.get("key1")

    assert result["quorum_met"] is True
    assert result["value"] == "hello"
    assert result["key"] == "key1"
    assert len(result["nodes_answered"]) >= 2
    assert result["served_by"] == "api-test"


@pytest.mark.asyncio
async def test_put_one_node_down():
    """Write succeeds with one node down (W=2, 2 of 3 respond)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    nodes[2].alive = False  # storage-3 is down
    client = make_client_with_fakes(nodes)

    result = await client.put("key1", "value1")

    assert result["quorum_met"] is True
    assert result["acks"] >= 2


@pytest.mark.asyncio
async def test_get_one_node_down():
    """Read succeeds with one node down (R=2, 2 of 3 respond)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    # Write to all first
    await client.put("key1", "value1")

    # Bring one node down
    nodes[2].alive = False
    result = await client.get("key1")

    assert result["quorum_met"] is True
    assert result["value"] == "value1"
    assert len(result["nodes_answered"]) >= 2


@pytest.mark.asyncio
async def test_put_two_nodes_down_returns_error():
    """Write fails with two nodes down (only 1 of 3 respond, W=2)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    nodes[1].alive = False
    nodes[2].alive = False
    client = make_client_with_fakes(nodes)

    with pytest.raises(QuorumNotMet) as exc_info:
        await client.put("key1", "value1")
    assert exc_info.value.quorum_needed == 2
    assert len(exc_info.value.nodes_answered) < 2


@pytest.mark.asyncio
async def test_get_two_nodes_down_returns_error():
    """Read fails with two nodes down (only 1 of 3 respond, R=2)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    # Write first with all up
    await client.put("key1", "value1")

    # Bring two nodes down
    nodes[1].alive = False
    nodes[2].alive = False

    with pytest.raises(QuorumNotMet) as exc_info:
        await client.get("key1")
    assert exc_info.value.quorum_needed == 2


@pytest.mark.asyncio
async def test_get_key_not_found():
    """Read for non-existent key raises QuorumNotMet (no data from any node)."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    # All nodes are up but key doesn't exist — they return None
    with pytest.raises(QuorumNotMet):
        await client.get("nonexistent")


@pytest.mark.asyncio
async def test_newest_version_wins():
    """When nodes have different versions, the newest is returned."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]

    # Manually seed different versions on different nodes
    old_version = {"api-test": 1}
    new_version = {"api-test": 2}

    nodes[0].data["key1"] = {
        "key": "key1",
        "value": "old_value",
        "version": old_version,
        "ts": 1000.0,
        "deleted": False,
    }
    nodes[1].data["key1"] = {
        "key": "key1",
        "value": "new_value",
        "version": new_version,
        "ts": 2000.0,
        "deleted": False,
    }
    nodes[2].data["key1"] = {
        "key": "key1",
        "value": "old_value",
        "version": old_version,
        "ts": 1000.0,
        "deleted": False,
    }

    client = make_client_with_fakes(nodes)
    result = await client.get("key1")

    assert result["value"] == "new_value"
    assert result["version"] == new_version
    assert result["quorum_met"] is True


@pytest.mark.asyncio
async def test_concurrent_versions_higher_ts_wins():
    """With concurrent versions, the one with higher timestamp wins."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]

    # Concurrent versions: different nodes have incremented their own counters
    version_a = {"api-1": 1}
    version_b = {"api-2": 1}

    nodes[0].data["key1"] = {
        "key": "key1",
        "value": "value_a",
        "version": version_a,
        "ts": 1000.0,
        "deleted": False,
    }
    nodes[1].data["key1"] = {
        "key": "key1",
        "value": "value_b",
        "version": version_b,
        "ts": 2000.0,  # Higher timestamp
        "deleted": False,
    }
    nodes[2].data["key1"] = {
        "key": "key1",
        "value": "value_a",
        "version": version_a,
        "ts": 1000.0,
        "deleted": False,
    }

    client = make_client_with_fakes(nodes)
    result = await client.get("key1")

    # value_b has higher ts, so it should win
    assert result["value"] == "value_b"
    assert result["quorum_met"] is True


@pytest.mark.asyncio
async def test_put_increments_version():
    """Successive puts increment the version vector."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    r1 = await client.put("key1", "v1")
    assert r1["version"]["api-test"] == 1

    r2 = await client.put("key1", "v2")
    assert r2["version"]["api-test"] == 2

    r3 = await client.put("key1", "v3")
    assert r3["version"]["api-test"] == 3


@pytest.mark.asyncio
async def test_all_nodes_down_read():
    """Read fails when all nodes are down."""
    nodes = [FakeStorageNode(f"storage-{i}", alive=False) for i in range(1, 4)]
    client = make_client_with_fakes(nodes)

    with pytest.raises(QuorumNotMet) as exc_info:
        await client.get("key1")
    assert exc_info.value.nodes_answered == []


@pytest.mark.asyncio
async def test_quorum_config():
    """get_quorum_config returns the current quorum settings."""
    cfg = get_quorum_config()
    assert cfg["n"] == 3
    assert cfg["w"] == 2
    assert cfg["r"] == 2
    assert cfg["mode"] == "strong"


@pytest.mark.asyncio
async def test_pick_newest_static():
    """StorageClient._pick_newest correctly selects the most recent record."""
    records = [
        {"value": "old", "version": {"a": 1}, "ts": 100.0},
        {"value": "new", "version": {"a": 2}, "ts": 200.0},
        {"value": "mid", "version": {"a": 1, "b": 1}, "ts": 150.0},
    ]
    best = StorageClient._pick_newest(records)
    assert best["value"] == "new"


# ---------------------------------------------------------------------------
# Read repair tests (P16)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_read_repair_updates_older_versions():
    """get() triggers background PUTs to nodes with older versions and increments counter."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    old_ver = {"api-1": 1}
    new_ver = {"api-1": 2}

    nodes[0].data["k1"] = {"key": "k1", "value": "old", "version": dict(old_ver), "ts": 100.0, "deleted": False}
    nodes[1].data["k1"] = {"key": "k1", "value": "new", "version": dict(new_ver), "ts": 200.0, "deleted": False}
    nodes[2].data["k1"] = {"key": "k1", "value": "old", "version": dict(old_ver), "ts": 100.0, "deleted": False}

    before_count = READ_REPAIRS_TOTAL._value.get()
    client = make_client_with_fakes(nodes)
    res = await client.get("k1")

    assert res["value"] == "new"
    # Let background repair tasks execute
    await asyncio.sleep(0.05)

    assert nodes[0].data["k1"]["value"] == "new"
    assert nodes[0].data["k1"]["version"] == new_ver
    assert nodes[2].data["k1"]["value"] == "new"
    assert nodes[2].data["k1"]["version"] == new_ver
    assert READ_REPAIRS_TOTAL._value.get() == before_count + 2


@pytest.mark.asyncio
async def test_read_repair_updates_concurrent_older_ts():
    """Concurrent copy with older ts gets repaired to winning record."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    ver_a = {"api-1": 1}
    ver_b = {"api-2": 1}

    nodes[0].data["k1"] = {"key": "k1", "value": "val_a", "version": dict(ver_a), "ts": 100.0, "deleted": False}
    nodes[1].data["k1"] = {"key": "k1", "value": "val_b", "version": dict(ver_b), "ts": 200.0, "deleted": False}
    nodes[2].data["k1"] = {"key": "k1", "value": "val_b", "version": dict(ver_b), "ts": 200.0, "deleted": False}

    before_count = READ_REPAIRS_TOTAL._value.get()
    client = make_client_with_fakes(nodes)
    res = await client.get("k1")
    assert res["value"] == "val_b"

    await asyncio.sleep(0.05)

    assert nodes[0].data["k1"]["value"] == "val_b"
    assert nodes[0].data["k1"]["version"] == {"api-1": 1, "api-2": 1}
    assert READ_REPAIRS_TOTAL._value.get() == before_count + 1


@pytest.mark.asyncio
async def test_read_repair_updates_missing_404_node():
    """Node that is alive but missing the key (404) receives background repair PUT."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    ver = {"api-1": 1}

    nodes[0].data["k1"] = {"key": "k1", "value": "v1", "version": dict(ver), "ts": 100.0, "deleted": False}
    nodes[1].data["k1"] = {"key": "k1", "value": "v1", "version": dict(ver), "ts": 100.0, "deleted": False}
    # nodes[2] does not have k1 at all

    before_count = READ_REPAIRS_TOTAL._value.get()
    client = make_client_with_fakes(nodes)
    res = await client.get("k1")
    assert res["value"] == "v1"

    await asyncio.sleep(0.05)

    assert "k1" in nodes[2].data
    assert nodes[2].data["k1"]["value"] == "v1"
    assert nodes[2].data["k1"]["version"] == ver
    assert READ_REPAIRS_TOTAL._value.get() == before_count + 1


@pytest.mark.asyncio
async def test_read_repair_no_op_when_all_up_to_date():
    """When all nodes have the newest version, no repairs are sent."""
    nodes = [FakeStorageNode(f"storage-{i}") for i in range(1, 4)]
    client = make_client_with_fakes(nodes)
    await client.put("k1", "v1")

    write_calls = 0
    orig_write = client._write_one

    async def counting_write(*args, **kwargs):
        nonlocal write_calls
        write_calls += 1
        return await orig_write(*args, **kwargs)

    client._write_one = counting_write

    before_count = READ_REPAIRS_TOTAL._value.get()
    await client.get("k1")
    await asyncio.sleep(0.05)

    assert write_calls == 0
    assert READ_REPAIRS_TOTAL._value.get() == before_count
