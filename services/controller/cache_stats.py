"""Cache stats aggregation and runtime config helpers for Sentinel Controller (P25)."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional

import httpx
import redis.asyncio as aioredis

_common = str(Path(__file__).resolve().parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_cache_config  # noqa: E402

logger = logging.getLogger("cache_stats")

REDIS_HITS_KEY = "cache:hits"
REDIS_MISSES_KEY = "cache:misses"
REDIS_BYPASS_KEY = "cache:bypass"


def load_initial_cache_config() -> Dict[str, Any]:
    """Load cache defaults from config.yaml."""
    cfg: Dict[str, Any] = {"enabled": True, "ttl_s": 10.0, "overridden": False}
    try:
        loaded = get_cache_config()
        cfg["enabled"] = bool(loaded["enabled"])
        cfg["ttl_s"] = float(loaded["ttl_s"])
    except Exception as exc:
        logger.debug("Using default cache config (%s)", exc)
    return cfg


def _node_stats_url(host: str) -> str:
    if host.startswith("http://") or host.startswith("https://"):
        return f"{host.rstrip('/')}/cache/stats"
    if ":" in host:
        return f"http://{host}/cache/stats"
    return f"http://{host}:8000/cache/stats"


async def fetch_redis_counters(
    redis_client: Optional[Any] = None,
    host: Optional[str] = None,
    port: Optional[int] = None,
    timeout_s: float = 0.15,
) -> tuple[Dict[str, int], bool]:
    """Read cache hit/miss/bypass counters from Redis if reachable."""
    owns = redis_client is None
    client = redis_client
    if client is None:
        client = aioredis.Redis(
            host=host or os.environ.get("REDIS_HOST", "redis"),
            port=port if port is not None else int(os.environ.get("REDIS_PORT", "6379")),
            decode_responses=True,
            socket_connect_timeout=timeout_s,
            socket_timeout=timeout_s,
        )
    try:
        if hasattr(client, "mget"):
            vals = await asyncio.wait_for(
                client.mget(REDIS_HITS_KEY, REDIS_MISSES_KEY, REDIS_BYPASS_KEY),
                timeout=timeout_s,
            )
        else:
            vals = await asyncio.wait_for(
                asyncio.gather(
                    client.get(REDIS_HITS_KEY),
                    client.get(REDIS_MISSES_KEY),
                    client.get(REDIS_BYPASS_KEY),
                ),
                timeout=timeout_s,
            )
        counters = {
            "hits": int(vals[0] or 0),
            "misses": int(vals[1] or 0),
            "bypass": int(vals[2] or 0),
        }
        return counters, True
    except Exception:
        return {"hits": 0, "misses": 0, "bypass": 0}, False
    finally:
        if owns and client is not None:
            try:
                if hasattr(client, "aclose"):
                    await client.aclose()
                else:
                    await client.close()
            except Exception:
                pass


async def aggregate_cache_stats(
    api_nodes: List[str],
    cache_config: Dict[str, Any],
    redis_client: Optional[Any] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> Dict[str, Any]:
    """Aggregate /cache/stats across API nodes and read Redis counters."""
    target_apis = api_nodes or ["api-1", "api-2", "api-3"]
    owns_http = http_client is None
    client = http_client or httpx.AsyncClient(timeout=httpx.Timeout(1.0, connect=0.4))

    async def _fetch_one(node: str) -> tuple[str, Optional[Dict[str, Any]]]:
        try:
            resp = await client.get(_node_stats_url(node))
            if resp.status_code == 200:
                return node, resp.json()
        except Exception:
            pass
        return node, None

    try:
        node_results, (redis_counters, redis_up) = await asyncio.gather(
            asyncio.gather(*(_fetch_one(n) for n in target_apis)),
            fetch_redis_counters(redis_client=redis_client),
        )
    finally:
        if owns_http:
            await client.aclose()

    per_node: Dict[str, Any] = {}
    hits = 0
    misses = 0
    bypass = 0
    for node, data in node_results:
        if data is not None:
            per_node[node] = data
            hits += int(data.get("hits", 0))
            misses += int(data.get("misses", 0))
            bypass += int(data.get("bypass", 0))

    if not per_node and redis_up:
        hits = redis_counters["hits"]
        misses = redis_counters["misses"]
        bypass = redis_counters["bypass"]

    denom = hits + misses
    hit_ratio = round(hits / denom, 4) if denom > 0 else 0.0
    return {
        "enabled": bool(cache_config.get("enabled", True)),
        "ttl_s": float(cache_config.get("ttl_s", 10.0)),
        "hits": hits,
        "misses": misses,
        "bypass": bypass,
        "total_reads": hits + misses + bypass,
        "hit_ratio": hit_ratio,
        "hit_ratio_pct": round(hit_ratio * 100.0, 2),
        "redis_up": redis_up,
        "redis_counters": redis_counters,
        "nodes": per_node,
    }
