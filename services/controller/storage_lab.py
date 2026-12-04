"""Storage lab helper functions for Sentinel Cloud Controller (P18).

Provides:
- GET /api/storage/overview (per node: state, key count, stats)
- GET /api/storage/key/{key} (the value and version on each node side by side)
- POST /api/storage/test-write {key, value}
- fetch_all_storage_records for lost-write analysis in checker
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import httpx

logger = logging.getLogger("storage_lab")

_DEFAULT_STORAGE_NODES = ["storage-1", "storage-2", "storage-3"]
_DEFAULT_STORAGE_PORT = 7000
_UNSET = object()


def get_storage_nodes() -> List[str]:
    raw = os.environ.get("STORAGE_NODES", "")
    if raw.strip():
        return [h.strip() for h in raw.split(",") if h.strip()]
    return list(_DEFAULT_STORAGE_NODES)


def _node_url(host: str, path: str) -> str:
    if host.startswith("http://") or host.startswith("https://"):
        return f"{host.rstrip('/')}{path}"
    if ":" in host:
        return f"http://{host}{path}"
    port = int(os.environ.get("STORAGE_PORT", str(_DEFAULT_STORAGE_PORT)))
    return f"http://{host}:{port}{path}"


async def fetch_storage_overview(nodes: Optional[List[str]] = None) -> Dict[str, Any]:
    """Query state, key count, and stats for each storage node."""
    target_nodes = nodes or get_storage_nodes()

    async def _one(node: str, client: httpx.AsyncClient) -> Dict[str, Any]:
        node_info: Dict[str, Any] = {
            "node": node,
            "state": "unknown",
            "key_count": 0,
            "stats": {},
        }
        try:
            health_resp, stats_resp = await asyncio.gather(
                client.get(_node_url(node, "/health")),
                client.get(_node_url(node, "/admin/stats")),
            )
            if health_resp.status_code == 200:
                node_info["state"] = health_resp.json().get("status", "healthy")
            else:
                node_info["state"] = f"http_{health_resp.status_code}"

            if stats_resp.status_code == 200:
                st = stats_resp.json()
                node_info["key_count"] = st.get("key_count", 0)
                node_info["stats"] = st
        except Exception as exc:
            node_info["state"] = "offline"
            node_info["error"] = str(exc)
        return node_info

    async with httpx.AsyncClient(timeout=httpx.Timeout(2.0, connect=0.5)) as client:
        infos = await asyncio.gather(*(_one(n, client) for n in target_nodes))

    return {"nodes": {info["node"]: info for info in infos}}


async def fetch_storage_key(key: str, nodes: Optional[List[str]] = None) -> Dict[str, Any]:
    """Retrieve the value and version for a key on each storage node side by side."""
    target_nodes = nodes or get_storage_nodes()
    encoded_key = quote(key, safe="")

    async def _one(node: str, client: httpx.AsyncClient) -> tuple[str, Dict[str, Any]]:
        try:
            resp = await client.get(_node_url(node, f"/store/{encoded_key}"))
            if resp.status_code == 200:
                rec = resp.json()
                return node, {
                    "exists": True,
                    "value": rec.get("value"),
                    "version": rec.get("version"),
                    "ts": rec.get("ts"),
                    "deleted": rec.get("deleted", False),
                }
            if resp.status_code == 404:
                return node, {
                    "exists": False,
                    "value": None,
                    "version": None,
                    "ts": None,
                }
            return node, {
                "exists": False,
                "status": resp.status_code,
                "error": resp.text,
            }
        except Exception as exc:
            return node, {
                "exists": False,
                "error": str(exc),
            }

    async with httpx.AsyncClient(timeout=httpx.Timeout(2.0, connect=0.5)) as client:
        pairs = await asyncio.gather(*(_one(n, client) for n in target_nodes))
    node_data: Dict[str, Any] = dict(pairs)

    # Check if all nodes have the same value and version
    in_sync = True
    first_val: Any = _UNSET
    first_ver: Any = _UNSET
    for n in target_nodes:
        info = node_data.get(n, {})
        if not info.get("exists"):
            in_sync = False
            break
        if first_val is _UNSET:
            first_val = info.get("value")
            first_ver = info.get("version")
        else:
            if info.get("value") != first_val or info.get("version") != first_ver:
                in_sync = False
                break

    return {
        "key": key,
        "nodes": node_data,
        "in_sync": in_sync,
    }


async def fetch_all_storage_records(nodes: Optional[List[str]] = None) -> Dict[str, Dict[str, Any]]:
    """Retrieve all records from each storage node for lost-write analysis."""
    target_nodes = nodes or get_storage_nodes()

    async def _one_node(node: str, client: httpx.AsyncClient) -> tuple[str, Dict[str, Any]]:
        recs: Dict[str, Any] = {}
        try:
            after_key = None
            while True:
                params: Dict[str, Any] = {"limit": 100}
                if after_key is not None:
                    params["after_key"] = after_key
                resp = await client.get(_node_url(node, "/store"), params=params)
                if resp.status_code != 200:
                    break
                keys_list = resp.json().get("keys", [])
                if not keys_list:
                    break

                async def _fetch_val(item: Dict[str, Any]) -> None:
                    k = item["key"]
                    k_encoded = quote(k, safe="")
                    r_resp = await client.get(_node_url(node, f"/store/{k_encoded}"))
                    if r_resp.status_code == 200:
                        recs[k] = r_resp.json()
                    else:
                        recs[k] = item

                await asyncio.gather(*(_fetch_val(item) for item in keys_list))
                if len(keys_list) < 100:
                    break
                after_key = keys_list[-1]["key"]
        except Exception as exc:
            logger.debug("Failed to fetch all records from %s: %s", node, exc)
        return node, recs

    async with httpx.AsyncClient(timeout=httpx.Timeout(3.0, connect=0.5)) as client:
        pairs = await asyncio.gather(*(_one_node(n, client) for n in target_nodes))
    return dict(pairs)


async def execute_test_write(
    key: str,
    value: str,
    candidate_api_nodes: Optional[List[str]] = None,
    tenant: str = "gold",
) -> Dict[str, Any]:
    """Execute a test write by calling an API node's /kv/{key} endpoint."""
    from pathlib import Path
    import sys

    for p in (
        str(Path(__file__).resolve().parent.parent / "common"),
        str(Path(__file__).resolve().parent.parent.parent / "services" / "common"),
    ):
        if os.path.isdir(p) and p not in sys.path:
            sys.path.insert(0, p)

    headers: Dict[str, str] = {}
    try:
        from sentinel_common.config import get_tenant_api_keys
        keys = get_tenant_api_keys()
        api_key = keys.get(tenant) or next(iter(keys.values()), "")
        if api_key:
            headers["X-API-Key"] = api_key
    except Exception:
        headers["X-API-Key"] = "sentinel-gold-key"

    target_apis = candidate_api_nodes or ["api-1", "api-2", "api-3"]
    encoded_key = quote(key, safe="")

    async with httpx.AsyncClient(timeout=3.0) as client:
        # Try candidate API nodes
        for api_host in target_apis:
            base_url = (
                api_host
                if api_host.startswith("http://")
                else f"http://{api_host}:8000"
            )
            try:
                resp = await client.put(
                    f"{base_url}/kv/{encoded_key}",
                    json={"value": value},
                    headers=headers,
                )
                if resp.status_code in (200, 503):
                    return {"status_code": resp.status_code, "data": resp.json()}
                return {"status_code": resp.status_code, "error": resp.text}
            except Exception:
                continue

        # Fallback to gateway if local
        for gw in ["http://sentinel-gateway:8080", "http://localhost:8080"]:
            try:
                resp = await client.put(
                    f"{gw}/kv/{encoded_key}",
                    json={"value": value},
                    headers=headers,
                )
                return {"status_code": resp.status_code, "data": resp.json()}
            except Exception:
                continue

    return {"status_code": 503, "error": "No available API node to perform test write"}
