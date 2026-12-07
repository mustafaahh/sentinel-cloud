"""Control-plane cluster overview aggregation for Sentinel Cloud Dashboard (P34)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

ROLES_ORDER = ("api", "storage", "chunk", "worker", "app")


def _parse_iso_ts(raw: Any) -> float:
    if isinstance(raw, (int, float)):
        return float(raw)
    if not isinstance(raw, str) or not raw.strip():
        return 0.0
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def compute_open_incidents(
    events: List[Dict[str, Any]],
    *,
    nodes: Optional[Dict[str, Any]] = None,
    partition_active: bool = False,
    sla_status: str = "ok",
    now: Optional[float] = None,
    acknowledged_ids: Optional[set[str]] = None,
) -> List[Dict[str, Any]]:
    """Derive unresolved warning and critical incidents from the event stream."""
    ref_now = float(now if now is not None else datetime.now(timezone.utc).timestamp())
    node_map = nodes or {}
    open_map: Dict[str, Dict[str, Any]] = {}

    for evt in events:
        etype = str(evt.get("type") or "").strip()
        sev = str(evt.get("severity") or "info").lower()
        node = evt.get("node")
        data = evt.get("data") if isinstance(evt.get("data"), dict) else {}

        if etype == "demo_reset":
            open_map.clear()
            continue

        if etype in ("node_suspect", "node_failed") and node:
            open_map[f"node:{node}"] = dict(evt)
            continue
        if etype in ("node_replaced", "node_recovered") and node:
            open_map.pop(f"node:{node}", None)
            continue
        if etype == "app_replica_failed" and node:
            open_map[f"app_replica:{node}"] = dict(evt)
            continue
        if etype == "app_healed" and node:
            open_map.pop(f"app_replica:{node}", None)
            continue
        if etype == "sla_violation":
            slo = str(data.get("slo") or evt.get("slo") or "overall")
            open_map[f"sla:{slo}"] = dict(evt)
            continue
        if etype == "sla_recovered":
            slo = str(data.get("slo") or evt.get("slo") or "overall")
            open_map.pop(f"sla:{slo}", None)
            continue
        if etype == "partition_started":
            open_map["partition:storage"] = dict(evt)
            continue
        if etype == "partition_healed":
            open_map.pop("partition:storage", None)
            continue
        if etype == "chaos_started":
            action = str(data.get("action") or evt.get("action") or "chaos")
            open_map[f"chaos:{action}:{node or ''}"] = dict(evt)
            continue
        if etype == "chaos_ended":
            action = str(data.get("action") or evt.get("action") or "")
            if action == "recover_all" or not action:
                for k in [k for k in open_map if k.startswith("chaos:")]:
                    open_map.pop(k, None)
            else:
                for k in [k for k in open_map if k.startswith(f"chaos:{action}:")]:
                    open_map.pop(k, None)
            continue
        if etype in ("chunk_under_replicated", "chunk_corrupt"):
            cid = str(data.get("chunk_id") or node or evt.get("id") or "")
            open_map[f"chunk:{cid}"] = dict(evt)
            continue
        if etype == "chunk_repaired":
            cid = str(data.get("chunk_id") or node or "")
            open_map.pop(f"chunk:{cid}", None)
            continue
        if etype == "quorum_at_risk":
            open_map["storage:quorum_at_risk"] = dict(evt)
            continue

        if sev not in ("warning", "critical"):
            continue

        if etype == "attack_blocked":
            atk = str(data.get("type") or "unknown")
            evt_ts = _parse_iso_ts(evt.get("ts") or evt.get("time"))
            if evt_ts <= 0 or (ref_now - evt_ts) <= 300.0:
                existing = open_map.get(f"attack:{atk}")
                count = int(existing.get("count", 1)) + 1 if existing else 1
                item = dict(evt)
                item["count"] = count
                open_map[f"attack:{atk}"] = item
            continue

        evt_id = str(evt.get("id") or f"{etype}:{len(open_map)}")
        open_map[f"evt:{evt_id}"] = dict(evt)

    # Reconcile stateful conditions against live cluster state
    for key in list(open_map.keys()):
        if key.startswith("node:"):
            n_name = key.split(":", 1)[1]
            n_obj = node_map.get(n_name)
            if n_obj is not None and getattr(n_obj, "state", "") == "healthy":
                open_map.pop(key, None)
        elif key.startswith("app_replica:"):
            n_name = key.split(":", 1)[1]
            n_obj = node_map.get(n_name)
            if n_obj is not None and getattr(n_obj, "state", "") == "healthy":
                open_map.pop(key, None)
        elif key == "partition:storage" and not partition_active:
            open_map.pop(key, None)
        elif key.startswith("sla:") and sla_status == "ok":
            open_map.pop(key, None)
        elif key == "storage:quorum_at_risk":
            healthy_storage = sum(
                1
                for n in node_map.values()
                if getattr(n, "role", "") == "storage" and getattr(n, "state", "") == "healthy"
            )
            if healthy_storage >= 2:
                open_map.pop(key, None)

    ack_set = acknowledged_ids or set()
    incidents = [
        evt
        for evt in open_map.values()
        if str(evt.get("id") or "") not in ack_set
    ]
    incidents.sort(key=lambda e: str(e.get("ts") or e.get("time") or ""), reverse=True)
    return incidents


async def _default_fetch_batch_jobs(batch_url: Optional[str] = None) -> Dict[str, Any]:
    base = (batch_url or os.getenv("BATCH_MASTER_URL", "http://batch-master:7300")).rstrip("/")
    async with httpx.AsyncClient(timeout=httpx.Timeout(0.8, connect=0.4)) as client:
        resp = await client.get(f"{base}/jobs")
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, dict) else {"jobs": []}


def _summarize_nodes(node_map: Dict[str, Any]) -> tuple[Dict[str, Dict[str, int]], List[Dict[str, Any]]]:
    by_role: Dict[str, Dict[str, int]] = {
        role: {"total": 0, "healthy": 0, "suspect": 0, "failed": 0, "starting": 0, "other": 0}
        for role in ROLES_ORDER
    }
    zone_buckets: Dict[str, Dict[str, Any]] = {}

    for n in node_map.values():
        role = str(getattr(n, "role", "api") or "api")
        state = str(getattr(n, "state", "starting") or "starting")
        zone = str(getattr(n, "zone", "zone-a") or "zone-a")
        lat = float(getattr(n, "last_latency_ms", 0.0) or 0.0)

        role_rec = by_role.setdefault(
            role, {"total": 0, "healthy": 0, "suspect": 0, "failed": 0, "starting": 0, "other": 0}
        )
        role_rec["total"] += 1
        if state in ("healthy", "suspect", "failed", "starting"):
            role_rec[state] += 1
        else:
            role_rec["other"] += 1

        z_rec = zone_buckets.setdefault(
            zone, {"zone": zone, "total": 0, "healthy": 0, "suspect": 0, "failed": 0, "lats": []}
        )
        z_rec["total"] += 1
        if state == "healthy":
            z_rec["healthy"] += 1
        elif state == "suspect":
            z_rec["suspect"] += 1
        elif state == "failed":
            z_rec["failed"] += 1
        if lat > 0:
            z_rec["lats"].append(lat)

    zones: List[Dict[str, Any]] = []
    for z_name in sorted(zone_buckets.keys()):
        z = zone_buckets[z_name]
        lats = z["lats"]
        avg_lat = round(sum(lats) / len(lats), 2) if lats else 0.0
        status = "degraded" if (z["failed"] > 0 or z["suspect"] > 0) else ("operational" if z["total"] > 0 else "empty")
        zones.append({
            "zone": z_name,
            "total": z["total"],
            "healthy": z["healthy"],
            "suspect": z["suspect"],
            "failed": z["failed"],
            "avg_latency_ms": avg_lat,
            "status": status,
        })
    return by_role, zones


def _compute_health_bars(
    *,
    by_role: Dict[str, Dict[str, int]],
    metrics: Dict[str, Any],
    p95_target_ms: float,
    fs_cluster: Optional[Dict[str, Any]],
    storage_overview: Optional[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    api_info = by_role.get("api", {})
    api_healthy = int(api_info.get("healthy", 0))
    api_total = int(api_info.get("total", 0))
    cpu_pct = round(max(0.0, min(100.0, float(metrics.get("cpu_percent", 0.0) or 0.0))), 1)
    cpu_status = "bad" if cpu_pct >= 90 else ("warn" if cpu_pct >= 75 else "ok")

    # Storage use from FS chunk servers + KV storage nodes
    used_bytes = 0
    fs_alive = 0
    fs_total = 0
    under_rep = 0
    if isinstance(fs_cluster, dict):
        srvs = fs_cluster.get("servers") or []
        fs_total = len(srvs)
        for s in srvs:
            used_bytes += int(s.get("used_bytes", s.get("used", 0)) or 0)
            if s.get("state") == "alive":
                fs_alive += 1
        under_rep = int(fs_cluster.get("under_replicated_count", 0) or 0)

    kv_keys = 0
    if isinstance(storage_overview, dict):
        for info in (storage_overview.get("nodes") or {}).values():
            kv_keys = max(kv_keys, int(info.get("key_count", 0) or 0))

    st_info = by_role.get("storage", {})
    st_healthy = int(st_info.get("healthy", 0))
    st_total = int(st_info.get("total", 0))
    soft_quota_bytes = 512 * 1024 * 1024
    storage_pct = round(min(100.0, (used_bytes / soft_quota_bytes) * 100.0), 1) if used_bytes > 0 else 0.0
    used_mb = round(used_bytes / (1024 * 1024), 1)
    storage_status = (
        "bad" if (st_total > 0 and st_healthy < 2) or under_rep > 0
        else ("warn" if storage_pct >= 80 or (fs_total > 0 and fs_alive < fs_total) else "ok")
    )

    p95_ms = round(float(metrics.get("p95_ms", metrics.get("p95", 0.0)) or 0.0), 1)
    target_ms = max(1.0, float(p95_target_ms or 250.0))
    lat_pct = round(min(100.0, (p95_ms / target_ms) * 100.0), 1)
    lat_status = "bad" if p95_ms > target_ms else ("warn" if p95_ms > target_ms * 0.8 else "ok")

    rps = round(float(metrics.get("rps", 0.0) or 0.0), 1)
    err_rate = float(metrics.get("error_rate", 0.0) or 0.0)
    gw_cap = max(100.0, max(1, api_healthy) * 100.0)
    gw_pct = round(min(100.0, (rps / gw_cap) * 100.0), 1)
    gw_status = "bad" if err_rate >= 0.05 else ("warn" if gw_pct >= 80 or err_rate > 0.01 else "ok")

    return [
        {
            "id": "compute_cpu",
            "label": "Compute CPU",
            "percent": cpu_pct,
            "value_label": f"{cpu_pct:.0f}%",
            "meta": f"{api_healthy}/{api_total} API nodes healthy",
            "status": cpu_status,
        },
        {
            "id": "storage_use",
            "label": "Storage use",
            "percent": storage_pct,
            "value_label": f"{storage_pct:.0f}%",
            "meta": f"{used_mb:.1f} MB FS · {kv_keys} KV keys · {st_healthy}/{st_total} storage",
            "status": storage_status,
        },
        {
            "id": "network_latency",
            "label": "Network latency",
            "percent": lat_pct,
            "value_label": f"{p95_ms:.0f} ms",
            "meta": f"p95 vs {target_ms:.0f} ms SLA target",
            "status": lat_status,
        },
        {
            "id": "gateway_load",
            "label": "Gateway load",
            "percent": gw_pct,
            "value_label": f"{rps:.0f} rps",
            "meta": f"{err_rate * 100:.2f}% error rate",
            "status": gw_status,
        },
    ]


async def build_overview(
    *,
    nodes: Dict[str, Any],
    metrics_collector: Any,
    sla_engine: Any,
    event_bus: Any,
    hosting_manager: Any,
    chaos_engine: Any,
    partition_getter: Callable[[], Dict[str, Any]],
    fs_cluster_fetcher: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None,
    storage_overview_fetcher: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None,
    batch_jobs_fetcher: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None,
    cache_node: Optional[Dict[str, Any]] = None,
    acknowledged_ids: Optional[set[str]] = None,
) -> Dict[str, Any]:
    """Assemble live cluster overview payload for GET /api/overview."""
    node_snapshot = dict(nodes)
    by_role, zones = _summarize_nodes(node_snapshot)
    total_nodes = len(node_snapshot)
    healthy_nodes = sum(1 for n in node_snapshot.values() if getattr(n, "state", "") == "healthy")

    metrics = metrics_collector.get_summary() if metrics_collector else {}
    sla = sla_engine.get_status() if sla_engine else {}
    slos = sla.get("slos") if isinstance(sla, dict) else {}
    avail_entry = slos.get("availability", {}) if isinstance(slos, dict) else {}
    p95_entry = slos.get("p95", {}) if isinstance(slos, dict) else {}

    availability_pct = float(avail_entry.get("current", 100.0))
    sla_status = str(sla.get("status", "ok")) if isinstance(sla, dict) else "ok"
    p95_target_ms = float(p95_entry.get("target", 250.0))

    apps = hosting_manager.list_apps() if hosting_manager else []
    apps_healthy = sum(1 for a in apps if int(a.get("healthy_replicas", 0) or 0) > 0)

    async def _safe(coro: Awaitable[Any]) -> Any:
        try:
            return await asyncio.wait_for(coro, timeout=0.9)
        except Exception:
            return None

    fs_res, st_res, batch_res = await asyncio.gather(
        _safe(fs_cluster_fetcher()) if fs_cluster_fetcher else asyncio.sleep(0, result=None),
        _safe(storage_overview_fetcher()) if storage_overview_fetcher else asyncio.sleep(0, result=None),
        _safe(batch_jobs_fetcher()) if batch_jobs_fetcher else _safe(_default_fetch_batch_jobs()),
    )

    jobs_list = (batch_res or {}).get("jobs", []) if isinstance(batch_res, dict) else []
    batch_running = sum(1 for j in jobs_list if str(j.get("state", "")).lower() in ("running", "map", "reduce", "shuffle"))
    batch_queued = sum(1 for j in jobs_list if str(j.get("state", "")).lower() in ("queued", "pending"))

    part_state = partition_getter() if partition_getter else {}
    all_events = event_bus.store.get_all() if event_bus and hasattr(event_bus, "store") else []
    open_incidents = compute_open_incidents(
        all_events,
        nodes=node_snapshot,
        partition_active=bool(part_state.get("active")),
        sla_status=sla_status,
        acknowledged_ids=acknowledged_ids,
    )
    crit_count = sum(1 for i in open_incidents if str(i.get("severity", "")).lower() == "critical")
    warn_count = sum(1 for i in open_incidents if str(i.get("severity", "")).lower() == "warning")

    active_faults = chaos_engine.get_active() if chaos_engine else []
    health_bars = _compute_health_bars(
        by_role=by_role,
        metrics=metrics,
        p95_target_ms=p95_target_ms,
        fs_cluster=fs_res if isinstance(fs_res, dict) else None,
        storage_overview=st_res if isinstance(st_res, dict) else None,
    )

    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "total_nodes": total_nodes,
        "healthy_nodes": healthy_nodes,
        "nodes_by_role": by_role,
        "availability_pct": round(availability_pct, 4),
        "sla_status": sla_status,
        "p50_ms": float(metrics.get("p50_ms", metrics.get("p50", 0.0)) or 0.0),
        "p95_ms": float(metrics.get("p95_ms", metrics.get("p95", 0.0)) or 0.0),
        "p99_ms": float(metrics.get("p99_ms", metrics.get("p99", 0.0)) or 0.0),
        "rps": float(metrics.get("rps", 0.0) or 0.0),
        "error_rate": float(metrics.get("error_rate", 0.0) or 0.0),
        "cpu_percent": float(metrics.get("cpu_percent", 0.0) or 0.0),
        "workloads": {
            "active": len(apps) + batch_running,
            "apps_count": len(apps),
            "apps_healthy": apps_healthy,
            "batch_running": batch_running,
            "batch_queued": batch_queued,
            "batch_total": len(jobs_list),
            "batch_reachable": isinstance(batch_res, dict),
            "apps": apps,
            "batch_jobs": jobs_list[:10],
        },
        "open_incidents": open_incidents,
        "open_incidents_count": len(open_incidents),
        "critical_incidents_count": crit_count,
        "warning_incidents_count": warn_count,
        "health_bars": health_bars,
        "zones": zones,
        "cache_node": cache_node,
        "active_faults": active_faults,
        "active_faults_count": len(active_faults),
    }
