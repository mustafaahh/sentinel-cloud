"""Redis cache-aside layer with stampede protection and 50 ms fail-open bypass (P25)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Awaitable, Callable
import uuid

import httpx
from prometheus_client import Counter, REGISTRY
import redis.asyncio as aioredis

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)
_container_dir = str(Path(__file__).resolve().parent)
if _container_dir not in sys.path:
    sys.path.insert(0, _container_dir)

from sentinel_common.config import get_cache_config  # noqa: E402
from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402

logger = logging.getLogger("cache")

REDIS_HITS_KEY = "cache:hits"
REDIS_MISSES_KEY = "cache:misses"
REDIS_BYPASS_KEY = "cache:bypass"

_REDIS_ERR = object()
_DEFAULT_CONTROLLER = "controller:9000"


def _get_or_create_counter(name: str, documentation: str) -> Counter:
    existing = REGISTRY._names_to_collectors.get(name)
    if existing is not None:
        return existing  # type: ignore[return-value]
    return Counter(name, documentation)


CACHE_HITS_TOTAL: Counter = _get_or_create_counter(
    "sentinel_cache_hits_total",
    "Total number of KV cache hits served from Redis",
)
CACHE_MISSES_TOTAL: Counter = _get_or_create_counter(
    "sentinel_cache_misses_total",
    "Total number of KV cache misses fetched from storage",
)
CACHE_BYPASS_TOTAL: Counter = _get_or_create_counter(
    "sentinel_cache_bypass_total",
    "Total number of KV cache bypasses due to Redis unavailability or timeout",
)


def _load_initial_cache_config() -> dict[str, Any]:
    cfg: dict[str, Any] = {"enabled": True, "ttl_s": 10.0}
    try:
        cfg.update(get_cache_config())
    except Exception as exc:
        logger.debug("Using default cache config (%s)", exc)
    env_enabled = os.environ.get("CACHE_ENABLED")
    if env_enabled is not None:
        cfg["enabled"] = env_enabled.strip().lower() in ("1", "true", "yes", "on")
    env_ttl = os.environ.get("CACHE_TTL_S")
    if env_ttl is not None:
        try:
            cfg["ttl_s"] = float(env_ttl)
        except ValueError:
            pass
    return cfg


_cache_config: dict[str, Any] = _load_initial_cache_config()


def get_cache_config_state() -> dict[str, Any]:
    return dict(_cache_config)


def set_cache_config_state(
    enabled: bool | None = None,
    ttl_s: float | None = None,
) -> dict[str, Any]:
    if enabled is not None:
        _cache_config["enabled"] = bool(enabled)
    if ttl_s is not None:
        _cache_config["ttl_s"] = float(ttl_s)
    return dict(_cache_config)


async def poll_cache_config_loop() -> None:
    """Poll controller for runtime cache configuration overrides every second."""
    controller = os.environ.get("CONTROLLER_URL", f"http://{_DEFAULT_CONTROLLER}").rstrip("/")
    url = f"{controller}/api/config/cache"
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            try:
                resp = await client.get(
                    url,
                    headers=get_service_auth_headers(os.environ.get("NODE_NAME", "api")),
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get("overridden"):
                        set_cache_config_state(
                            enabled=data.get("enabled"),
                            ttl_s=data.get("ttl_s"),
                        )
            except Exception as exc:
                logger.debug("Cache config poll failed: %s", exc)
            await asyncio.sleep(1.0)


class CacheClient:
    """Async Redis cache-aside client with stampede lock and 50 ms fail-open bypass."""

    def __init__(
        self,
        redis_client: Any | None = None,
        host: str | None = None,
        port: int | None = None,
        node_name: str | None = None,
        enabled: bool | None = None,
        ttl_s: float | None = None,
        timeout_s: float | None = None,
        lock_ttl_s: int = 2,
        wait_timeout_s: float = 1.0,
        wait_interval_s: float = 0.02,
    ) -> None:
        self._redis: Any | None = redis_client
        self._owns_redis = redis_client is None
        self.host = host or os.environ.get("REDIS_HOST", "redis")
        self.port = port if port is not None else int(os.environ.get("REDIS_PORT", "6379"))
        self.node_name = node_name or os.environ.get("NODE_NAME", "api-1")
        self._enabled_override = enabled
        self._ttl_override = ttl_s
        self.timeout_s = (
            timeout_s
            if timeout_s is not None
            else float(os.environ.get("CACHE_TIMEOUT_MS", "50")) / 1000.0
        )
        self.lock_ttl_s = lock_ttl_s
        self.wait_timeout_s = wait_timeout_s
        self.wait_interval_s = wait_interval_s

        self.hits: int = 0
        self.misses: int = 0
        self.bypass: int = 0
        self.redis_up: bool = True
        self._unsynced_bypass: int = 0

    @property
    def is_enabled(self) -> bool:
        if self._enabled_override is not None:
            return bool(self._enabled_override)
        return bool(_cache_config.get("enabled", True))

    @property
    def ttl_s(self) -> float:
        if self._ttl_override is not None:
            return float(self._ttl_override)
        return float(_cache_config.get("ttl_s", 10.0))

    @staticmethod
    def _kv_key(key: str) -> str:
        return f"kv:{key}"

    @staticmethod
    def _lock_key(key: str) -> str:
        return f"lock:kv:{key}"

    def _get_redis(self) -> Any:
        if self._redis is None:
            self._redis = aioredis.Redis(
                host=self.host,
                port=self.port,
                decode_responses=True,
                socket_connect_timeout=self.timeout_s,
                socket_timeout=self.timeout_s,
            )
        return self._redis

    async def warmup(self) -> bool:
        """Best-effort startup ping to pre-warm DNS and the Redis connection pool."""
        if not self.is_enabled:
            return False
        r = self._get_redis()
        for attempt in range(2):
            try:
                await asyncio.wait_for(r.ping(), timeout=max(0.25, self.timeout_s))
                self.redis_up = True
                return True
            except Exception as exc:
                logger.debug("Redis warmup attempt %d failed: %s", attempt + 1, exc)
        return False

    async def close(self) -> None:
        if self._redis is not None and self._owns_redis:
            try:
                if hasattr(self._redis, "aclose"):
                    await self._redis.aclose()
                else:
                    await self._redis.close()
            except Exception:
                pass
            self._redis = None

    async def _run_redis(self, coro: Awaitable[Any]) -> Any:
        try:
            res = await asyncio.wait_for(coro, timeout=self.timeout_s)
            self.redis_up = True
            return res
        except Exception as exc:
            self.redis_up = False
            logger.debug("Redis op failed/timed out (>%.0fms): %s", self.timeout_s * 1000, exc)
            return _REDIS_ERR

    async def _flush_unsynced_bypass(self) -> None:
        if self._unsynced_bypass <= 0:
            return
        pending = self._unsynced_bypass
        r = self._get_redis()
        if hasattr(r, "incrby"):
            res = await self._run_redis(r.incrby(REDIS_BYPASS_KEY, pending))
        else:
            res = None
            for _ in range(pending):
                res = await self._run_redis(r.incr(REDIS_BYPASS_KEY))
                if res is _REDIS_ERR:
                    break
        if res is not _REDIS_ERR:
            self._unsynced_bypass = max(0, self._unsynced_bypass - pending)

    async def _incr_counter(self, redis_key: str, metric: Counter) -> None:
        metric.inc()
        await self._run_redis(self._get_redis().incr(redis_key))
        await self._flush_unsynced_bypass()

    async def _hit_result(self, raw: str) -> tuple[dict[str, Any], str]:
        self.hits += 1
        await self._incr_counter(REDIS_HITS_KEY, CACHE_HITS_TOTAL)
        payload = dict(json.loads(raw))
        payload["served_by"] = self.node_name
        payload["cached"] = True
        return payload, "HIT"

    async def _bypass_fetch(
        self, fetcher: Callable[[], Awaitable[dict[str, Any]]]
    ) -> tuple[dict[str, Any], str]:
        self.bypass += 1
        self._unsynced_bypass += 1
        CACHE_BYPASS_TOTAL.inc()
        result = await fetcher()
        result["cached"] = False
        return result, "BYPASS"

    async def _miss_fetch(
        self,
        key: str,
        fetcher: Callable[[], Awaitable[dict[str, Any]]],
        *,
        ttl_s: float | None = None,
        full_payload: bool = False,
    ) -> tuple[dict[str, Any], str]:
        result = await fetcher()
        if result.get("quorum_met", True):
            await self._store_value(key, result, ttl_s=ttl_s, full_payload=full_payload)
        self.misses += 1
        await self._incr_counter(REDIS_MISSES_KEY, CACHE_MISSES_TOTAL)
        result["cached"] = False
        return result, "MISS"

    async def _store_value(
        self,
        key: str,
        result: dict[str, Any],
        *,
        ttl_s: float | None = None,
        full_payload: bool = False,
    ) -> None:
        ttl = self.ttl_s if ttl_s is None else float(ttl_s)
        if ttl <= 0:
            return
        if full_payload:
            payload = json.dumps(result)
        else:
            payload = json.dumps({
                "key": result.get("key", key),
                "value": result.get("value"),
                "version": result.get("version"),
                "ts": result.get("ts"),
                "acks": result.get("acks"),
                "nodes_answered": result.get("nodes_answered"),
                "quorum_met": result.get("quorum_met", True),
                "stale": result.get("stale", False),
            })
        r = self._get_redis()
        if float(ttl).is_integer() and ttl >= 1:
            await self._run_redis(r.set(self._kv_key(key), payload, ex=int(ttl)))
        else:
            await self._run_redis(r.set(self._kv_key(key), payload, px=max(1, int(ttl * 1000))))

    async def _release_lock(self, lock_key: str, token: str) -> None:
        r = self._get_redis()
        if await self._run_redis(r.get(lock_key)) == token:
            await self._run_redis(r.delete(lock_key))

    async def get_or_fetch(
        self,
        key: str,
        fetcher: Callable[[], Awaitable[dict[str, Any]]],
        *,
        ttl_s: float | None = None,
        full_payload: bool = False,
    ) -> tuple[dict[str, Any], str]:
        """Return (result, X-Cache status) using cache-aside with stampede lock."""
        if not self.is_enabled:
            result = await fetcher()
            result["cached"] = False
            return result, "DISABLED"

        r = self._get_redis()
        kv_key = self._kv_key(key)
        raw = await self._run_redis(r.get(kv_key))
        if raw is _REDIS_ERR:
            return await self._bypass_fetch(fetcher)
        if raw is not None:
            return await self._hit_result(raw)

        # Cache miss: acquire short SET NX lock (2s) to coalesce concurrent misses
        lock_key = self._lock_key(key)
        token = uuid.uuid4().hex
        acquired = await self._run_redis(
            r.set(lock_key, token, nx=True, ex=self.lock_ttl_s)
        )
        if acquired is _REDIS_ERR:
            return await self._bypass_fetch(fetcher)

        if acquired:
            try:
                raw_again = await self._run_redis(r.get(kv_key))
                if raw_again not in (None, _REDIS_ERR):
                    return await self._hit_result(raw_again)
                return await self._miss_fetch(
                    key, fetcher, ttl_s=ttl_s, full_payload=full_payload
                )
            finally:
                await self._release_lock(lock_key, token)

        # Another worker holds the lock: wait up to 1s for cache population
        deadline = time.monotonic() + self.wait_timeout_s
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(self.wait_interval_s, remaining))
            waited_raw = await self._run_redis(r.get(kv_key))
            if waited_raw is _REDIS_ERR:
                return await self._bypass_fetch(fetcher)
            if waited_raw is not None:
                return await self._hit_result(waited_raw)

        final_raw = await self._run_redis(r.get(kv_key))
        if final_raw not in (None, _REDIS_ERR):
            return await self._hit_result(final_raw)
        return await self._miss_fetch(
            key, fetcher, ttl_s=ttl_s, full_payload=full_payload
        )

    async def invalidate(self, key: str) -> bool:
        """Delete cached key on PUT /kv/{key}; fail-open if Redis is down or slow."""
        if not self.is_enabled:
            return False
        res = await self._run_redis(self._get_redis().delete(self._kv_key(key)))
        return res is not _REDIS_ERR

    async def stats(self) -> dict[str, Any]:
        """Return per-node cache counters and hit ratio."""
        denom = self.hits + self.misses
        hit_ratio = round(self.hits / denom, 4) if denom > 0 else 0.0
        return {
            "node": self.node_name,
            "enabled": self.is_enabled,
            "ttl_s": self.ttl_s,
            "hits": self.hits,
            "misses": self.misses,
            "bypass": self.bypass,
            "hit_ratio": hit_ratio,
            "hit_ratio_pct": round(hit_ratio * 100.0, 2),
            "redis_up": self.redis_up,
        }
