"""Serialization and Gantt timeline builders for Batch Master (P23/P24)."""

from __future__ import annotations

from typing import Any

from .models import iso_ts, output_part_name


def serialize_task(t: dict[str, Any]) -> dict[str, Any]:
    """Serialize a map or reduce task record for API responses."""
    return {
        "task_id": t["task_id"],
        "job_id": t["job_id"],
        "task_type": t["task_type"],
        "phase": t["task_type"],
        "chunk_id": t.get("chunk_id"),
        "chunk_index": t.get("chunk_index"),
        "partition": t.get("partition"),
        "output_file": t.get("output_file"),
        "state": t["state"],
        "worker": t["worker"],
        "worker_zone": t["worker_zone"],
        "retries": t.get("retries", 0),
        "active_attempts": len(t.get("active_attempts", {})),
        "start": iso_ts(t["start_ts"]),
        "end": iso_ts(t["end_ts"]),
        "start_ts": t["start_ts"],
        "end_ts": t["end_ts"],
        "shuffle_start": iso_ts(t.get("shuffle_start_ts")),
        "shuffle_end": iso_ts(t.get("shuffle_end_ts")),
        "reduce_start": iso_ts(t.get("reduce_start_ts")),
        "reduce_end": iso_ts(t.get("reduce_end_ts")),
        "locality": t["locality_hit"],
        "locality_hit": t["locality_hit"],
        "replica_zones": list(t.get("replica_zones", [])),
        "outputs": t["outputs"],
        "error": t["error"],
    }


def serialize_job(
    job: dict[str, Any],
    map_tasks: list[dict[str, Any]],
    reduce_tasks: list[dict[str, Any]],
    include_tasks: bool = False,
) -> dict[str, Any]:
    """Serialize a job summary, optionally including serialized map and reduce tasks."""
    m_completed = sum(1 for t in map_tasks if t["state"] == "completed")
    m_running = sum(1 for t in map_tasks if t["state"] == "running")
    m_pending = sum(1 for t in map_tasks if t["state"] == "pending")
    m_failed = sum(1 for t in map_tasks if t["state"] == "failed")

    r_completed = sum(1 for t in reduce_tasks if t["state"] == "completed")
    r_running = sum(1 for t in reduce_tasks if t["state"] == "running")
    r_pending = sum(1 for t in reduce_tasks if t["state"] == "pending")
    r_failed = sum(1 for t in reduce_tasks if t["state"] == "failed")

    assigned = [t for t in map_tasks if t["locality_hit"] is not None]
    hits = sum(1 for t in assigned if t["locality_hit"] is True)
    misses = sum(1 for t in assigned if t["locality_hit"] is False)
    hit_pct = round(100.0 * hits / len(assigned), 1) if assigned else 0.0

    parts = [output_part_name(job["job_id"], p) for p in range(job["reducers"])]

    summary: dict[str, Any] = {
        "job_id": job["job_id"],
        "type": job["type"],
        "input": job["input"],
        "reducers": job["reducers"],
        "state": job["state"],
        "map_total": len(map_tasks),
        "map_completed": m_completed,
        "map_running": m_running,
        "map_pending": m_pending,
        "map_failed": m_failed,
        "reduce_total": len(reduce_tasks),
        "reduce_completed": r_completed,
        "reduce_running": r_running,
        "reduce_pending": r_pending,
        "reduce_failed": r_failed,
        "parts": parts,
        "locality_hits": hits,
        "locality_misses": misses,
        "locality_hit_pct": hit_pct,
        "created_at": iso_ts(job["created_at"]),
        "started_at": iso_ts(job["started_at"]),
        "finished_at": iso_ts(job["finished_at"]),
    }
    if include_tasks:
        summary["tasks"] = [serialize_task(t) for t in map_tasks]
        summary["reduce_tasks"] = [serialize_task(t) for t in reduce_tasks]
    return summary


def build_timeline(
    job: dict[str, Any],
    map_tasks: list[dict[str, Any]],
    reduce_tasks: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build Gantt timeline entries across map, shuffle, and reduce phases."""
    items: list[dict[str, Any]] = []
    for t in map_tasks:
        s_ts, e_ts = t["start_ts"], t["end_ts"]
        dur = round(e_ts - s_ts, 4) if (s_ts is not None and e_ts is not None) else None
        items.append(
            {
                "task_id": t["task_id"],
                "worker": t["worker"],
                "phase": "map",
                "state": t["state"],
                "start": iso_ts(s_ts),
                "end": iso_ts(e_ts),
                "start_ts": s_ts,
                "end_ts": e_ts,
                "duration_s": dur,
                "locality_hit": t["locality_hit"],
                "retries": t.get("retries", 0),
            }
        )

    for t in reduce_tasks:
        s_ts, e_ts = t["start_ts"], t["end_ts"]
        sh_s = t.get("shuffle_start_ts") if t.get("shuffle_start_ts") is not None else s_ts
        sh_e = t.get("shuffle_end_ts") if t.get("shuffle_end_ts") is not None else sh_s
        rd_s = t.get("reduce_start_ts") if t.get("reduce_start_ts") is not None else sh_e
        rd_e = t.get("reduce_end_ts") if t.get("reduce_end_ts") is not None else e_ts
        for phase, ps, pe in (("shuffle", sh_s, sh_e), ("reduce", rd_s, rd_e)):
            dur = round(pe - ps, 4) if (ps is not None and pe is not None) else None
            items.append(
                {
                    "task_id": t["task_id"],
                    "worker": t["worker"],
                    "phase": phase,
                    "state": t["state"],
                    "start": iso_ts(ps),
                    "end": iso_ts(pe),
                    "start_ts": ps,
                    "end_ts": pe,
                    "duration_s": dur,
                    "retries": t.get("retries", 0),
                }
            )

    phase_order = {"map": 0, "shuffle": 1, "reduce": 2}
    items.sort(
        key=lambda x: (
            x["start_ts"] if x["start_ts"] is not None else float("inf"),
            phase_order.get(x["phase"], 9),
            x["task_id"],
        )
    )
    return {
        "job_id": job["job_id"],
        "type": job["type"],
        "state": job["state"],
        "started_at": iso_ts(job["started_at"]),
        "finished_at": iso_ts(job["finished_at"]),
        "timeline": items,
        "count": len(items),
    }


def serialize_workers(workers: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Serialize worker health and task counters sorted by worker name."""
    items = [
        {
            "worker": w["worker"],
            "zone": w["zone"],
            "state": w["state"],
            "last_seen": iso_ts(w["last_seen"]),
            "running_tasks": w["running_tasks"],
            "tasks_completed": w["tasks_completed"],
            "tasks_failed": w["tasks_failed"],
        }
        for w in sorted(workers.values(), key=lambda x: x["worker"])
    ]
    alive = sum(1 for w in items if w["state"] == "alive")
    return {"workers": items, "alive_count": alive, "dead_count": len(items) - alive}

