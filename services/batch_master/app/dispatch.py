"""Task dispatch, locality selection, and job state transitions for Batch Master (P23/P24)."""

from __future__ import annotations

from typing import Any, Callable

from .models import build_map_sources, new_reduce_task
from .serializers import serialize_job
from .speculation import pick_speculative_task

EmitFn = Callable[[str, str, str, str | None, dict[str, Any] | None], None]


def touch_worker(
    workers: dict[str, dict[str, Any]], worker: str, zone: str | None, now: float
) -> str | None:
    """Update worker heartbeat timestamp and return resolved zone name if known."""
    w_info = workers.get(worker)
    resolved = (zone or (w_info["zone"] if w_info else None) or "").strip() or None
    if w_info is None:
        workers[worker] = {
            "worker": worker,
            "zone": resolved or "unknown",
            "state": "alive",
            "last_seen": now,
            "running_tasks": 0,
            "tasks_completed": 0,
            "tasks_failed": 0,
        }
    else:
        w_info["last_seen"] = now
        w_info["state"] = "alive"
        if zone and zone.strip():
            w_info["zone"] = zone.strip()
            resolved = w_info["zone"]
    return resolved


def assign_attempt(
    task: dict[str, Any],
    jobs: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    worker: str,
    zone: str | None,
    locality_hit: bool | None,
    is_speculative: bool,
    now: float,
    emit: EmitFn,
) -> dict[str, Any]:
    """Record an active task attempt and build the task payload sent to the worker."""
    task["attempt_seq"] += 1
    attempt_id = f"{task['task_id']}#{task['attempt_seq']}"
    task["active_attempts"][attempt_id] = {
        "attempt_id": attempt_id,
        "worker": worker,
        "worker_zone": zone,
        "start_ts": now,
        "locality_hit": locality_hit,
        "is_speculative": is_speculative,
    }
    if not is_speculative:
        task["state"] = "running"
        task["worker"] = worker
        task["worker_zone"] = zone
        task["start_ts"] = now
        task["locality_hit"] = locality_hit
    else:
        task["speculative_needed"] = False

    job = jobs[task["job_id"]]
    if job["state"] == "pending":
        job["state"] = "running"
        job["started_at"] = now

    evt_type = "task_speculative_started" if is_speculative else "task_started"
    emit(
        evt_type,
        f"Assigned {task['task_id']} ({task['task_type']}) to {worker}",
        "info",
        worker,
        {
            "job_id": job["job_id"],
            "task_id": task["task_id"],
            "phase": task["task_type"],
            "attempt_id": attempt_id,
            "locality_hit": locality_hit,
        },
    )
    if task["task_type"] == "reduce":
        map_tasks = [tasks[tid] for tid in job["task_ids"]]
        return {
            "task_id": task["task_id"],
            "attempt_id": attempt_id,
            "job_id": task["job_id"],
            "type": task["type"],
            "task_type": "reduce",
            "partition": task["partition"],
            "reducers": task["reducers"],
            "output_file": task["output_file"],
            "map_sources": build_map_sources(map_tasks, int(task["partition"])),
            "is_speculative": is_speculative,
        }
    return {
        "task_id": task["task_id"],
        "attempt_id": attempt_id,
        "job_id": task["job_id"],
        "type": task["type"],
        "task_type": "map",
        "input": task["input"],
        "chunk_id": task["chunk_id"],
        "chunk_index": task["chunk_index"],
        "size_bytes": task["size_bytes"],
        "sha256": task["sha256"],
        "locations": list(task["locations"]),
        "replica_zones": list(task["replica_zones"]),
        "reducers": task["reducers"],
        "locality_hit": locality_hit,
        "is_speculative": is_speculative,
    }


def select_next_task(
    jobs: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    worker_name: str,
    resolved_zone: str | None,
) -> tuple[dict[str, Any], bool | None, bool] | None:
    """Pick next (task, locality_hit, is_speculative) across locality, map, reduce, speculation."""
    active_jobs = [
        j for j in jobs.values() if j["state"] not in ("completed", "failed", "verifying")
    ]

    if resolved_zone:
        for job in active_jobs:
            for tid in job["task_ids"]:
                t = tasks[tid]
                if t["state"] == "pending" and resolved_zone in t["replica_zones"]:
                    return t, True, False

    for job in active_jobs:
        for tid in job["task_ids"]:
            t = tasks[tid]
            if t["state"] == "pending":
                return t, False, False

    for job in active_jobs:
        if not job["reduce_task_ids"]:
            continue
        if any(tasks[tid]["state"] != "completed" for tid in job["task_ids"]):
            continue
        for tid in job["reduce_task_ids"]:
            t = tasks[tid]
            if t["state"] == "pending":
                return t, None, False

    for job in active_jobs:
        candidates = [tasks[tid] for tid in job["task_ids"]]
        if all(t["state"] == "completed" for t in candidates):
            candidates = [tasks[tid] for tid in job["reduce_task_ids"]]
        spec = pick_speculative_task(candidates, worker_name)
        if spec is not None:
            loc = (
                resolved_zone in spec["replica_zones"]
                if (spec["task_type"] == "map" and resolved_zone)
                else None
            )
            return spec, loc, True

    return None


def resolve_attempt_id(
    task: dict[str, Any], attempt_id: str | None, worker: str | None
) -> str | None:
    """Match an explicit ``attempt_id`` or ``worker`` against ``task['active_attempts']``."""
    if attempt_id is not None:
        return attempt_id if attempt_id in task["active_attempts"] else None
    if worker is not None:
        for aid, att in task["active_attempts"].items():
            if att["worker"] == worker:
                return aid
        return None
    return next(iter(task["active_attempts"]), None)


def emit_job_completed(
    job: dict[str, Any], tasks: dict[str, dict[str, Any]], now: float, emit: EmitFn
) -> None:
    map_tasks = [tasks[tid] for tid in job["task_ids"]]
    red_tasks = [tasks[tid] for tid in job["reduce_task_ids"]]
    summary = serialize_job(job, map_tasks, red_tasks, include_tasks=False)
    dur = round(now - float(job["started_at"] or job["created_at"]), 3)
    emit(
        "job_completed",
        f"Job {job['job_id']} ({job['type']}) completed in {dur}s (locality={summary['locality_hit_pct']}%)",
        "info",
        None,
        {
            "job_id": job["job_id"],
            "job_type": job["type"],
            "locality_hit_pct": summary["locality_hit_pct"],
            "duration_s": dur,
        },
    )


def advance_job_state(
    job: dict[str, Any],
    tasks: dict[str, dict[str, Any]],
    enable_reduce: bool,
    require_part_verification: bool,
    now: float,
    emit: EmitFn,
) -> None:
    """Transition job through map -> reduce -> verifying -> completed."""
    if job["state"] == "failed":
        return
    map_tasks = [tasks[tid] for tid in job["task_ids"]]
    if not all(t["state"] == "completed" for t in map_tasks):
        return

    if enable_reduce and not job["reduce_task_ids"]:
        for part in range(job["reducers"]):
            rt = new_reduce_task(job["job_id"], job["type"], part, job["reducers"])
            tasks[rt["task_id"]] = rt
            job["reduce_task_ids"].append(rt["task_id"])
        job["state"] = "reducing"
        emit(
            "job_reduce_started",
            f"Job {job['job_id']} created {job['reducers']} reduce tasks",
            "info",
            None,
            {"job_id": job["job_id"], "reducers": job["reducers"]},
        )
        return

    if not enable_reduce:
        job["state"] = "completed"
        job["finished_at"] = now
        emit_job_completed(job, tasks, now, emit)
        return

    red_tasks = [tasks[tid] for tid in job["reduce_task_ids"]]
    if all(t["state"] == "completed" for t in red_tasks):
        if require_part_verification:
            job["state"] = "verifying"
        else:
            job["state"] = "completed"
            job["finished_at"] = now
            emit_job_completed(job, tasks, now, emit)
    else:
        job["state"] = "reducing"
