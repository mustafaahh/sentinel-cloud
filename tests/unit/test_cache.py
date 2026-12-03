"""Unit tests for Redis cache-aside layer, stampede lock, bypass, and stats (P25)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

_root = Path(__file__).resolve().parent.parent.parent
for _p in [
    str(_root / "services" / "api" / "app"),
    str(_root / "services" / "common"),
]:
    if _p not in sys.path:
        sys.path.insert(0, _p)

from cache import (  # noqa: E402
    CACHE_BYPASS_TOTAL,
    CACHE_HITS_TOTAL,
    CACHE_MISSES_TOTAL,
    REDIS_BYPASS_KEY,
    REDIS_HITS_KEY,
    REDIS_MISSES_KEY,
    CacheClient,
)
from quorum import StorageClient, _quorum_config  # noqa: E402
from sentinel_common.config import get_cache_config  # noqa: E402


def _load_controller_module(name: str, rel_path: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, str(_root / rel_path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_cache_stats_mod = _load_controller_module("ctrl_cache_stats_test", "services/controller/cache_stats.py")
_checker_mod = _load_controller_module("ctrl_checker_test", "services/controller/checker.py")
aggregate_cache_stats = _cache_stats_mod.aggregate_cache_stats
ConsistencyChecker = _checker_mod.ConsistencyChecker


class FakeAsyncRedis:
    """In-memory async Redis fake with TTL, SET NX, counters, and fault injection."""

    def __init__(self, delay_s: float = 0.0, fail: bool = False) -> None:
        self._data: dict[str, tuple[Any, float | None]] = {}
        self.delay_s = delay_s
        self.fail = fail
        self.calls: list[str] = []

    async def _maybe_fault(self, op: str) -> None:
        self.calls.append(op)
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        if self.fail:
            raise ConnectionError("Simulated Redis outage")

    def _prune(self, key: str) -> None:
        item = self._data.get(key)
        if item is not None and item[1] is not None and time.monotonic() >= item[1]:
            self._data.pop(key, None)

    async def get(self, key: str) -> Any:
        await self._maybe_fault(f"GET {key}")
        self._prune(key)
        item = self._data.get(key)
        return None if item is None else item[0]

    async def set(
        self,
        key: str,
        value: Any,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        await self._maybe_fault(f"SET {key}")
        self._prune(key)
        if nx and key in self._data:
            return False
        exp: float | None = None
        if px is not None:
            exp = time.monotonic() + (px / 1000.0)
        elif ex is not None:
            exp = time.monotonic() + float(ex)
        self._data[key] = (value, exp)
        return True

    async def delete(self, *keys: str) -> int:
        await self._maybe_fault(f"DEL {','.join(keys)}")
        removed = 0
        for k in keys:
            if k in self._data:
                self._data.pop(k, None)
                removed += 1
        return removed

    async def incr(self, key: str) -> int:
        return await self.incrby(key, 1)

    async def incrby(self, key: str, amount: int) -> int:
        await self._maybe_fault(f"INCRBY {key} {amount}")
        self._prune(key)
        cur = int(self._data.get(key, (0, None))[0] or 0)
        nxt = cur + amount
        exp = self._data.get(key, (0, None))[1]
        self._data[key] = (str(nxt), exp)
        return nxt

    async def mget(self, *keys: str) -> list[Any]:
        await self._maybe_fault(f"MGET {','.join(keys)}")
        out = []
        for k in keys:
            self._prune(k)
            item = self._data.get(k)
            out.append(None if item is None else item[0])
        return out


def test_config_yaml_has_cache_defaults():
    cfg = get_cache_config(_root / "config.yaml")
    assert cfg["enabled"] is True
    assert cfg["ttl_s"] == 10.0


@pytest.mark.asyncio
async def test_cache_miss_hit_and_ttl_expiry():
    fake = FakeAsyncRedis()
    cache = CacheClient(redis_client=fake, node_name="api-1", enabled=True, ttl_s=0.15)
    fetches = 0

    async def fetch():
        nonlocal fetches
        fetches += 1
        return {"key": "k1", "value": f"v{fetches}", "version": {"api-1": fetches}, "quorum_met": True}

    hits_before = CACHE_HITS_TOTAL._value.get()
    misses_before = CACHE_MISSES_TOTAL._value.get()

    res1, st1 = await cache.get_or_fetch("k1", fetch)
    assert st1 == "MISS"
    assert res1["value"] == "v1"
    assert res1["cached"] is False
    assert fetches == 1

    res2, st2 = await cache.get_or_fetch("k1", fetch)
    assert st2 == "HIT"
    assert res2["value"] == "v1"
    assert res2["cached"] is True
    assert fetches == 1

    assert await fake.get(REDIS_HITS_KEY) == "1"
    assert await fake.get(REDIS_MISSES_KEY) == "1"
    assert CACHE_HITS_TOTAL._value.get() == hits_before + 1
    assert CACHE_MISSES_TOTAL._value.get() == misses_before + 1

    await asyncio.sleep(0.2)
    res3, st3 = await cache.get_or_fetch("k1", fetch)
    assert st3 == "MISS"
    assert res3["value"] == "v2"
    assert fetches == 2


@pytest.mark.asyncio
async def test_stampede_protection_coalesces_concurrent_misses():
    fake = FakeAsyncRedis()
    cache = CacheClient(
        redis_client=fake,
        node_name="api-1",
        enabled=True,
        ttl_s=10,
        lock_ttl_s=2,
        wait_timeout_s=1.0,
        wait_interval_s=0.01,
    )
    fetches = 0

    async def slow_storage():
        nonlocal fetches
        fetches += 1
        await asyncio.sleep(0.08)
        return {"key": "hot", "value": "val", "version": {"api-1": 1}, "quorum_met": True}

    results = await asyncio.gather(*(cache.get_or_fetch("hot", slow_storage) for _ in range(12)))
    statuses = [st for _, st in results]

    assert fetches == 1
    assert statuses.count("MISS") == 1
    assert statuses.count("HIT") == 11
    assert all(r["value"] == "val" for r, _ in results)


@pytest.mark.asyncio
async def test_stampede_waiter_falls_back_to_storage_on_timeout():
    fake = FakeAsyncRedis()
    await fake.set("lock:kv:stuck", "other-holder", nx=True, ex=2)
    cache = CacheClient(
        redis_client=fake,
        node_name="api-1",
        enabled=True,
        ttl_s=10,
        wait_timeout_s=0.08,
        wait_interval_s=0.02,
    )
    fetches = 0

    async def fetch():
        nonlocal fetches
        fetches += 1
        return {"key": "stuck", "value": "fallback", "version": {"api-1": 1}, "quorum_met": True}

    res, status = await cache.get_or_fetch("stuck", fetch)
    assert status == "MISS"
    assert res["value"] == "fallback"
    assert fetches == 1


@pytest.mark.asyncio
async def test_redis_down_and_slow_bypass_without_errors():
    fake = FakeAsyncRedis(fail=True)
    cache = CacheClient(redis_client=fake, node_name="api-1", enabled=True, ttl_s=10, timeout_s=0.05)
    bypass_before = CACHE_BYPASS_TOTAL._value.get()

    async def fetch():
        return {"key": "k_down", "value": "from_storage", "version": {"api-1": 1}, "quorum_met": True}

    res1, st1 = await cache.get_or_fetch("k_down", fetch)
    assert st1 == "BYPASS"
    assert res1["value"] == "from_storage"
    assert res1["cached"] is False
    assert await cache.invalidate("k_down") is False

    fake.fail = False
    fake.delay_s = 0.12
    res2, st2 = await cache.get_or_fetch("k_down", fetch)
    assert st2 == "BYPASS"
    assert res2["value"] == "from_storage"
    assert cache.bypass == 2
    assert CACHE_BYPASS_TOTAL._value.get() == bypass_before + 2

    fake.delay_s = 0.0
    res3, st3 = await cache.get_or_fetch("k_down", fetch)
    assert st3 == "MISS"
    assert await fake.get(REDIS_BYPASS_KEY) == "2"


@pytest.mark.asyncio
async def test_disabled_cache_skips_redis():
    fake = FakeAsyncRedis()
    cache = CacheClient(redis_client=fake, node_name="api-1", enabled=False, ttl_s=10)

    async def fetch():
        return {"key": "k1", "value": "direct", "version": {"api-1": 1}, "quorum_met": True}

    res, st = await cache.get_or_fetch("k1", fetch)
    assert st == "DISABLED"
    assert res["value"] == "direct"
    assert res["cached"] is False
    assert fake.calls == []
    assert cache.bypass == 0


@pytest.mark.asyncio
async def test_storage_put_invalidation_and_checker_cached_tracking():
    fake_redis = FakeAsyncRedis()
    stores: dict[str, dict[str, dict[str, Any]]] = {
        "storage-1": {},
        "storage-2": {},
        "storage-3": {},
    }
    read_calls = 0

    def storage_handler(request: httpx.Request) -> httpx.Response:
        nonlocal read_calls
        host = request.url.host
        key = request.url.path.split("/store/")[-1]
        if request.method == "PUT":
            body = json.loads(request.content.decode("utf-8"))
            rec = {"key": key, "value": body["value"], "version": body["version"], "ts": body["ts"], "deleted": False}
            stores[host][key] = rec
            return httpx.Response(200, json={"applied": True, "record": rec})
        if request.method == "GET":
            read_calls += 1
            rec = stores[host].get(key)
            if rec is None:
                return httpx.Response(404)
            return httpx.Response(200, json=rec)
        return httpx.Response(404)

    _quorum_config.update({"n": 3, "w": 2, "r": 2, "mode": "strong"})
    sc = StorageClient(hosts=["storage-1", "storage-2", "storage-3"], node_name="api-1", zone="zone-a")
    sc._client = httpx.AsyncClient(transport=httpx.MockTransport(storage_handler))
    cache = CacheClient(redis_client=fake_redis, node_name="api-1", enabled=True, ttl_s=10)
    checker = ConsistencyChecker()

    try:
        p1 = await sc.put("alpha", "one")
        await cache.invalidate("alpha")
        await checker.record("put", "alpha", "one", p1["version"], True, 1.0, 1.1, "api-1", cached=False)

        read_calls_before_get = read_calls
        r1, st1 = await cache.get_or_fetch("alpha", lambda: sc.get("alpha"))
        assert st1 == "MISS"
        assert r1["value"] == "one"
        assert read_calls > read_calls_before_get
        await checker.record("get", "alpha", r1["value"], r1["version"], True, 2.0, 2.1, "api-1", cached=(st1 == "HIT"))

        read_calls_before_hit = read_calls
        r2, st2 = await cache.get_or_fetch("alpha", lambda: sc.get("alpha"))
        assert st2 == "HIT"
        assert r2["value"] == "one"
        assert r2["cached"] is True
        assert read_calls == read_calls_before_hit
        await checker.record("get", "alpha", r2["value"], r2["version"], True, 3.0, 3.01, "api-1", cached=(st2 == "HIT"))

        p2 = await sc.put("alpha", "two")
        await cache.invalidate("alpha")
        await checker.record("put", "alpha", "two", p2["version"], True, 4.0, 4.1, "api-1", cached=False)

        r3, st3 = await cache.get_or_fetch("alpha", lambda: sc.get("alpha"))
        assert st3 == "MISS"
        assert r3["value"] == "two"
        await checker.record("get", "alpha", r3["value"], r3["version"], True, 5.0, 5.1, "api-1", cached=(st3 == "HIT"))

        stats = await cache.stats()
        assert stats["hits"] == 1
        assert stats["misses"] == 2
        assert stats["hit_ratio"] == round(1 / 3, 4)

        report = checker.analyze()
        assert report["uncached_gets"] == 2
        assert report["cached_gets"] == 1
        assert report["stale_reads"] == 0
        assert report["cached_stale_reads"] == 0
    finally:
        await sc.close()


@pytest.mark.asyncio
async def test_controller_aggregate_cache_stats():
    fake_redis = FakeAsyncRedis()
    await fake_redis.incrby(REDIS_HITS_KEY, 95)
    await fake_redis.incrby(REDIS_MISSES_KEY, 5)

    per_node = {
        "api-1": {"node": "api-1", "hits": 32, "misses": 2, "bypass": 0},
        "api-2": {"node": "api-2", "hits": 31, "misses": 2, "bypass": 0},
        "api-3": {"node": "api-3", "hits": 32, "misses": 1, "bypass": 0},
    }

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=per_node[req.url.host])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        agg = await aggregate_cache_stats(
            api_nodes=["api-1", "api-2", "api-3"],
            cache_config={"enabled": True, "ttl_s": 10},
            redis_client=fake_redis,
            http_client=http_client,
        )

    assert agg["hits"] == 95
    assert agg["misses"] == 5
    assert agg["bypass"] == 0
    assert agg["hit_ratio"] == 0.95
    assert agg["hit_ratio_pct"] == 95.0
    assert agg["redis_up"] is True
    assert agg["redis_counters"] == {"hits": 95, "misses": 5, "bypass": 0}
