"""Unit tests for consistency checker and storage lab (P18).

Tests:
- Operation recording and reset
- Stale read detection (strictly older version or missing value)
- Non-stale reads (same or newer version)
- Lost write detection (acknowledged put missing on all storage nodes)
- Overwritten writes are not lost (storage node has newer version)
- Conflict detection (concurrent version vectors)
- Storage lab helpers (overview and key comparison)
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict

import pytest

_root = Path(__file__).resolve().parent.parent.parent
for _p in [
    str(_root / "services" / "controller"),
    str(_root / "services" / "storage"),
    str(_root / "services" / "common"),
]:
    if _p not in sys.path:
        sys.path.insert(0, _p)

from checker import ConsistencyChecker
from storage_lab import fetch_storage_key, fetch_storage_overview


@pytest.fixture
def clean_checker():
    return ConsistencyChecker()


def test_record_op_and_reset(clean_checker):
    c = clean_checker
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 10.0, 11.0, "api-1")
    c.record_sync("get", "k1", "v1", {"api-1": 1}, True, 12.0, 13.0, "api-1")
    c.record_sync("get", "k1", None, None, False, 14.0, 15.0, "api-2")

    report = c.analyze()
    assert report["total_ops"] == 3
    assert report["puts"] == 1
    assert report["gets"] == 2
    assert report["failed_ops"] == 1
    assert report["stale_reads"] == 0

    # Reset
    import asyncio
    asyncio.run(c.reset())
    report_after = c.analyze()
    assert report_after["total_ops"] == 0


def test_stale_read_detection_older_version(clean_checker):
    c = clean_checker
    # Put 1 finishes at t=10.0
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 8.0, 10.0, "api-1")
    # Put 2 finishes at t=20.0
    c.record_sync("put", "k1", "v2", {"api-1": 2}, True, 15.0, 20.0, "api-1")

    # Get started at t=25.0 (> 20.0), but returned v1 (older version!)
    c.record_sync("get", "k1", "v1", {"api-1": 1}, True, 25.0, 26.0, "api-3")

    report = c.analyze()
    assert report["stale_reads"] == 1
    assert len(report["stale_read_details"]) == 1
    detail = report["stale_read_details"][0]
    assert detail["key"] == "k1"
    assert detail["get_value"] == "v1"
    assert detail["put_value"] == "v2"
    assert any("Stale read" in p for p in report["problems"])


def test_non_stale_read_latest_version(clean_checker):
    c = clean_checker
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 5.0, 10.0, "api-1")
    c.record_sync("put", "k1", "v2", {"api-1": 2}, True, 12.0, 20.0, "api-1")

    # Get started at t=22.0, correctly returned v2
    c.record_sync("get", "k1", "v2", {"api-1": 2}, True, 22.0, 23.0, "api-2")

    report = c.analyze()
    assert report["stale_reads"] == 0
    assert report["lost_writes"] == 0
    assert len(report["problems"]) == 0


def test_lost_write_detection(clean_checker):
    c = clean_checker
    # Put acknowledged for k_lost
    c.record_sync("put", "k_lost", "val_lost", {"api-1": 3}, True, 10.0, 11.0, "api-1")

    # Storage nodes final state: storage-1,2,3 only have older or empty records
    storage_records = {
        "storage-1": {"k_lost": {"value": "val_old", "version": {"api-1": 1}}},
        "storage-2": {"k_lost": {"value": "val_old", "version": {"api-1": 1}}},
        "storage-3": {},
    }

    report = c.analyze(storage_records)
    assert report["lost_writes"] == 1
    assert len(report["lost_write_details"]) == 1
    assert report["lost_write_details"][0]["key"] == "k_lost"
    assert any("Lost write" in p for p in report["problems"])


def test_overwritten_write_is_not_lost(clean_checker):
    c = clean_checker
    # Put 1 acknowledged with version 1
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 5.0, 8.0, "api-1")
    # Put 2 acknowledged with version 2
    c.record_sync("put", "k1", "v2", {"api-1": 2}, True, 10.0, 12.0, "api-1")

    # Storage nodes have version 2 (newer than Put 1, equal to Put 2)
    storage_records = {
        "storage-1": {"k1": {"value": "v2", "version": {"api-1": 2}}},
        "storage-2": {"k1": {"value": "v2", "version": {"api-1": 2}}},
        "storage-3": {"k1": {"value": "v1", "version": {"api-1": 1}}},
    }

    report = c.analyze(storage_records)
    assert report["lost_writes"] == 0


def test_concurrent_conflict_counted(clean_checker):
    c = clean_checker
    # Two concurrent writes
    c.record_sync("put", "k_conf", "vA", {"api-1": 1}, True, 10.0, 12.0, "api-1")
    c.record_sync("put", "k_conf", "vB", {"api-2": 1}, True, 10.0, 12.0, "api-2")
    c.record_conflict_sync({"key": "k_conf", "values": ["vA", "vB"]})

    report = c.analyze()
    assert report["conflicts"] >= 2
    assert report["total_ops"] == 2
    assert report["failed_ops"] == 0


def test_overlapping_concurrent_puts_not_stale(clean_checker):
    c = clean_checker
    # Two overlapping PUTs in Strong mode where p1 finished slightly after p2,
    # and p2 won on storage (with version {api-2: 1} concurrent with {api-1: 1})
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 10.0, 10.8, "api-1")
    c.record_sync("put", "k1", "v2", {"api-2": 1}, True, 10.2, 10.6, "api-2")

    # Subsequent GET returns v2 (overlapping winner) -> should NOT be flagged stale
    c.record_sync("get", "k1", "v2", {"api-2": 1}, True, 11.0, 11.1, "api-1")

    report = c.analyze()
    assert report["stale_reads"] == 0


def test_non_overlapping_concurrent_put_is_stale(clean_checker):
    c = clean_checker
    # Side 0 writes v1 [10.0, 10.1], then later Side 1 writes v2 [10.4, 10.5] (partitioned)
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 10.0, 10.1, "api-1")
    c.record_sync("put", "k1", "v2", {"api-3": 1}, True, 10.4, 10.5, "api-3")

    # Side 0 reads k1 at 11.0 and gets old v1 from before v2 even started -> STALE!
    c.record_sync("get", "k1", "v1", {"api-1": 1}, True, 11.0, 11.1, "api-1")

    report = c.analyze()
    assert report["stale_reads"] == 1


@pytest.mark.asyncio
async def test_storage_lab_helpers_with_mock():
    import httpx
    from unittest.mock import patch

    def handler(request: httpx.Request):
        p = request.url.path
        if "/health" in p:
            return httpx.Response(200, json={"status": "healthy", "node": "storage-1"})
        if "/admin/stats" in p:
            return httpx.Response(200, json={"key_count": 5, "writes": 10})
        if "/store/mykey" in p:
            return httpx.Response(200, json={"key": "mykey", "value": "val123", "version": {"api-1": 1}, "ts": 100.0})
        return httpx.Response(404)

    mock_transport = httpx.MockTransport(handler)
    orig_async_client = httpx.AsyncClient

    with patch("httpx.AsyncClient", lambda **kw: orig_async_client(transport=mock_transport, **kw)):
        overview = await fetch_storage_overview(["storage-1"])
        assert "storage-1" in overview["nodes"]
        assert overview["nodes"]["storage-1"]["state"] == "healthy"
        assert overview["nodes"]["storage-1"]["key_count"] == 5

        key_info = await fetch_storage_key("mykey", ["storage-1", "storage-2"])
        assert key_info["key"] == "mykey"
        assert key_info["nodes"]["storage-1"]["exists"] is True
        assert key_info["nodes"]["storage-1"]["value"] == "val123"
        assert key_info["in_sync"] is True


def test_cached_reads_analyzed_separately(clean_checker):
    c = clean_checker
    c.record_sync("put", "k1", "v1", {"api-1": 1}, True, 1.0, 2.0, "api-1")
    c.record_sync("put", "k1", "v2", {"api-1": 2}, True, 3.0, 4.0, "api-1")
    # Fresh uncached storage read
    c.record_sync("get", "k1", "v2", {"api-1": 2}, True, 5.0, 6.0, "api-2", cached=False)
    # Stale cached read (e.g. TTL served v1)
    c.record_sync("get", "k1", "v1", {"api-1": 1}, True, 5.0, 5.1, "api-3", cached=True)

    report = c.analyze()
    assert report["uncached_gets"] == 1
    assert report["cached_gets"] == 1
    assert report["stale_reads"] == 0
    assert report["uncached_stale_reads"] == 0
    assert report["cached_stale_reads"] == 1
    assert report["total_stale_reads"] == 1
    assert report["cached_stale_read_details"][0]["cached"] is True
