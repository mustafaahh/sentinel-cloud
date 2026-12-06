"""Job creation, task completion, and FS part-verification helpers for Batch Master (P23/P24)."""

from __future__ import annotations

from typing import Any, Callable

from .dispatch import advance_job_state, emit_job_completed, resolve_attempt_id
from .faults import requeue_or_fail_task
from .models import (
    SUPPORTED_JOB_TYPES,
    new_map_task,
    new_reduce_task,
    output_part_name,
)
from .serializers import serialize_task

EmitFn = Callable[[str, str, str, str | None, dict[str, Any] | None], None]


def create_job_records(
    job_id: str,
    job_type: str,
    input_name: str,
    reducers: int,
    file_meta: dict[str, Any],
    server_zones: dict[str, str] | None,
    enable_reduce: bool,
    tasks: dict[str, dict[str, Any]],
    jobs: dict[str, dict[str, Any]],
    now: float,
    emit: EmitFn,
) -> dict[str, Any]:
    """Validate inputs, build map/reduce task records, and register a new job."""
    jtype = job_type.strip().lower()
    if jtype not in SUPPORTED_JOB_TYPES:
        raise ValueError(
            f"Unsupported job type '{job_type}' (supported: {sorted(SUPPORTED_JOB_TYPES)})"
        )
    if reducers < 1:
        raise ValueError("reducers must be >= 1")
    clean_input = input_name.strip().strip("/")
    if not clean_input:
        raise ValueError("input must not be empty")

    zones_map = server_zones or {}
    chunks = sorted(file_meta.get("chunks", []), key=lambda c: int(c.get("index", 0)))

    map_ids: list[str] = []
    for idx, ch in enumerate(chunks):
        t = new_map_task(job_id, jtype, clean_input, reducers, idx, ch, zones_map)
        tasks[t["task_id"]] = t
        map_ids.append(t["task_id"])

    reduce_ids: list[str] = []
    if not map_ids and enable_reduce:
        for part in range(int(reducers)):
            rt = new_reduce_task(job_id, jtype, part, int(reducers))
            tasks[rt["task_id"]] = rt
            reduce_ids.append(rt["task_id"])
        state = "reducing"
    elif not map_ids:
        state = "completed"
    else:
        state = "pending"

    job = {
        "job_id": job_id,
        "type": jtype,
        "input": clean_input,
        "reducers": int(reducers),
        "state": state,
        "created_at": now,
        "started_at": now if state != "pending" else None,
        "finished_at": now if state == "completed" else None,
        "task_ids": map_ids,
        "reduce_task_ids": reduce_ids,
    }
    jobs[job_id] = job
    emit(
        "job_started",
        f"Started {jtype} job {job_id} on '{clean_input}' ({len(map_ids)} map tasks, {reducers} reducers)",
        "info",
        None,
        {
            "job_id": job_id,
            "job_type": jtype,
            "input": clean_input,
            "map_total": len(map_ids),
            "reducers": int(reducers),
        },
    )
    return job


def apply_task_completion(
    task: dict[str, Any],
    outputs: list[dict[str, Any]] | dict[str, Any] | None,
    attempt_id: str | None,
    worker: str | None,
    shuffle_start_ts: float | None,
    shuffle_end_ts: float | None,
    reduce_start_ts: float | None,
    reduce_end_ts: float | None,
    workers: dict[str, dict[str, Any]],
    cancel_queue: dict[str, list[str]],
    jobs: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    enable_reduce: bool,
    require_part_verification: bool,
    now: float,
    emit: EmitFn,
) -> dict[str, Any]:
    """Commit the winning attempt, cancel speculative duplicates, and advance job state."""
    if task["state"] == "completed":
        return {"accepted": False, "status": "cancelled", **serialize_task(task)}

    winner_id = resolve_attempt_id(task, attempt_id, worker)
    if task["active_attempts"] and winner_id is None:
        return {"accepted": False, "status": "cancelled", **serialize_task(task)}

    winner_att = task["active_attempts"].get(winner_id) if winner_id else None
    for oid, oatt in list(task["active_attempts"].items()):
        if oid != winner_id:
            cancel_queue.setdefault(oatt["worker"], []).append(oid)
            emit(
                "task_cancelled",
                f"Cancelled duplicate attempt {oid} on {oatt['worker']}",
                "info",
                oatt["worker"],
                {"job_id": task["job_id"], "task_id": task["task_id"], "attempt_id": oid},
            )
    task["active_attempts"].clear()
    task["speculative_needed"] = False

    if winner_att is not None:
        task["worker"] = winner_att["worker"]
        task["worker_zone"] = winner_att["worker_zone"]
        task["start_ts"] = winner_att["start_ts"]
        task["locality_hit"] = winner_att["locality_hit"]
    task["state"] = "completed"
    task["end_ts"] = now
    task["outputs"] = outputs if outputs is not None else []
    if task["task_type"] == "reduce":
        task["shuffle_start_ts"] = shuffle_start_ts
        task["shuffle_end_ts"] = shuffle_end_ts
        task["reduce_start_ts"] = reduce_start_ts
        task["reduce_end_ts"] = reduce_end_ts

    if task["worker"] and task["worker"] in workers:
        workers[task["worker"]]["tasks_completed"] += 1

    emit(
        "task_completed",
        f"Task {task['task_id']} ({task['task_type']}) completed on {task['worker']}",
        "info",
        task["worker"],
        {"job_id": task["job_id"], "task_id": task["task_id"], "phase": task["task_type"]},
    )
    advance_job_state(
        jobs[task["job_id"]],
        tasks,
        enable_reduce,
        require_part_verification,
        now,
        emit,
    )
    return {"accepted": True, **serialize_task(task)}


def apply_part_confirmation(
    job: dict[str, Any],
    missing_parts: list[int],
    tasks: dict[str, dict[str, Any]],
    jobs: dict[str, dict[str, Any]],
    max_retries: int,
    now: float,
    emit: EmitFn,
) -> None:
    """Complete ``job`` when all FS parts exist, otherwise requeue missing reduce tasks."""
    if not missing_parts:
        if job["state"] != "completed":
            job["state"] = "completed"
            job["finished_at"] = now
            emit_job_completed(job, tasks, now, emit)
        return

    for p in missing_parts:
        rt = tasks.get(f"{job['job_id']}_reduce_{p}")
        if rt is not None and rt["state"] != "failed":
            requeue_or_fail_task(
                rt,
                jobs,
                max_retries,
                f"Missing FS output {output_part_name(job['job_id'], p)}",
                now,
                emit,
            )
    if job["state"] != "failed":
        job["state"] = "reducing"


def cancel_job_records(
    job: dict[str, Any],
    tasks: dict[str, dict[str, Any]],
    cancel_queue: dict[str, list[str]],
    now: float,
    emit: EmitFn,
) -> dict[str, Any]:
    """Cancel any non-completed job and enqueue active attempts for worker cancellation."""
    if job["state"] in ("completed", "failed", "cancelled"):
        return job
    for tid in list(job.get("task_ids", [])) + list(job.get("reduce_task_ids", [])):
        t = tasks.get(tid)
        if t is None or t["state"] == "completed":
            continue
        for oid, oatt in list(t.get("active_attempts", {}).items()):
            cancel_queue.setdefault(oatt["worker"], []).append(oid)
        t.get("active_attempts", {}).clear()
        if t["state"] in ("pending", "running"):
            t["state"] = "failed"
            t["end_ts"] = now
            t["error"] = "cancelled by operator"
    job["state"] = "cancelled"
    job["finished_at"] = now
    emit(
        "job_cancelled",
        f"Cancelled {job['type']} job {job['job_id']}",
        "warning",
        None,
        {"job_id": job["job_id"], "job_type": job["type"]},
    )
    return job
