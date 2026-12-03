"""Worker timeout, retry cap, and missing-output recovery helpers for Batch Master (P24)."""

from __future__ import annotations

from typing import Any, Callable

from .models import make_event
from .speculation import promote_remaining_attempt, refresh_speculative_flags

EmitFn = Callable[[str, str, str, str | None, dict[str, Any] | None], None]


def requeue_or_fail_task(
    task: dict[str, Any],
    jobs: dict[str, dict[str, Any]],
    max_retries: int,
    reason: str,
    now: float,
    emit: EmitFn,
) -> None:
    """Reset ``task`` to pending up to ``max_retries``, or permanently fail the task and job."""
    job = jobs[task["job_id"]]
    if task["retries"] < max_retries:
        task["retries"] += 1
        task["state"] = "pending"
        task["worker"] = None
        task["worker_zone"] = None
        task["start_ts"] = None
        task["end_ts"] = None
        task["locality_hit"] = None
        task["outputs"] = None
        task["error"] = reason
        task["speculative_needed"] = False
        task["active_attempts"].clear()
        if task["task_type"] == "reduce":
            for k in ("shuffle_start_ts", "shuffle_end_ts", "reduce_start_ts", "reduce_end_ts"):
                task[k] = None
        emit(
            "task_retried",
            f"Requeued {task['task_id']} (retry {task['retries']}/{max_retries}): {reason}",
            "warning",
            None,
            {"job_id": job["job_id"], "task_id": task["task_id"], "retries": task["retries"]},
        )
        return

    task["state"] = "failed"
    task["end_ts"] = now
    task["error"] = reason
    task["active_attempts"].clear()
    task["speculative_needed"] = False
    job["state"] = "failed"
    job["finished_at"] = now
    emit(
        "task_failed",
        f"Task {task['task_id']} failed permanently: {reason}",
        "critical",
        task["worker"],
        {"job_id": job["job_id"], "task_id": task["task_id"], "error": reason},
    )
    emit(
        "job_failed",
        f"Job {job['job_id']} failed due to {task['task_id']}: {reason}",
        "critical",
        None,
        {"job_id": job["job_id"], "task_id": task["task_id"], "reason": reason},
    )


def mark_worker_dead(
    worker_name: str,
    workers: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    jobs: dict[str, dict[str, Any]],
    max_retries: int,
    reason: str,
    now: float,
    emit: EmitFn,
) -> None:
    """Mark ``worker_name`` dead and requeue any running attempts exclusively owned by it."""
    w = workers.get(worker_name)
    newly_dead = w is not None and w["state"] != "dead"
    if w is not None:
        w["state"] = "dead"
        w["running_tasks"] = 0

    requeued: list[str] = []
    for t in tasks.values():
        if t["state"] != "running":
            continue
        dead_att_ids = [
            aid for aid, att in t["active_attempts"].items() if att["worker"] == worker_name
        ]
        if not dead_att_ids:
            continue
        for aid in dead_att_ids:
            t["active_attempts"].pop(aid, None)
        if promote_remaining_attempt(t) is not None:
            continue
        requeued.append(t["task_id"])
        requeue_or_fail_task(t, jobs, max_retries, reason, now, emit)

    if newly_dead:
        emit(
            "worker_dead",
            f"Worker {worker_name} marked dead ({reason}); requeued {len(requeued)} tasks",
            "warning",
            worker_name,
            {"worker": worker_name, "requeued_tasks": requeued},
        )


def handle_missing_map_outputs(
    reduce_task: dict[str, Any],
    error: str,
    missing_map_tasks: list[str],
    unreachable_workers: list[str],
    workers: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    jobs: dict[str, dict[str, Any]],
    max_retries: int,
    now: float,
    emit: EmitFn,
) -> None:
    """Recompute unreachable completed map tasks and reset ``reduce_task`` back to pending."""
    unreach = set(unreachable_workers)
    for uw in unreach:
        if uw in workers:
            mark_worker_dead(
                uw, workers, tasks, jobs, max_retries, "unreachable during shuffle", now, emit
            )

    for mtid in missing_map_tasks:
        mt = tasks.get(mtid)
        if mt is None or mt["state"] != "completed":
            continue
        if not unreach or mt["worker"] in unreach:
            requeue_or_fail_task(
                mt, jobs, max_retries, f"Map output unreachable on {mt['worker']}", now, emit
            )

    job = jobs[reduce_task["job_id"]]
    if job["state"] != "failed" and promote_remaining_attempt(reduce_task) is None:
        reduce_task["state"] = "pending"
        reduce_task["worker"] = None
        reduce_task["worker_zone"] = None
        reduce_task["start_ts"] = None
        reduce_task["end_ts"] = None
        reduce_task["speculative_needed"] = False
        for k in ("shuffle_start_ts", "shuffle_end_ts", "reduce_start_ts", "reduce_end_ts"):
            reduce_task[k] = None
        reduce_task["error"] = error
        job["state"] = "running"


def append_event(
    pending_events: list[dict[str, Any]],
    event_type: str,
    message: str,
    severity: str = "info",
    node: str | None = None,
    data: dict[str, Any] | None = None,
) -> None:
    pending_events.append(make_event(event_type, message, severity, node, data))


def sweep_tracker_state(
    workers: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
    jobs: dict[str, dict[str, Any]],
    heartbeat_timeout_s: float,
    max_retries: int,
    speculative_factor: float,
    speculative_min_finished: int,
    now: float,
    emit: EmitFn,
) -> None:
    """Expire dead workers by heartbeat timeout and flag stragglers for speculation."""
    cutoff = now - heartbeat_timeout_s
    for w in list(workers.values()):
        if w["last_seen"] <= cutoff:
            mark_worker_dead(
                w["worker"], workers, tasks, jobs, max_retries, "heartbeat timeout", now, emit
            )

    for job in jobs.values():
        if job["state"] not in ("running", "reducing"):
            continue
        for phase_ids in (job["task_ids"], job["reduce_task_ids"]):
            refresh_speculative_flags(
                [tasks[tid] for tid in phase_ids],
                now=now,
                factor=speculative_factor,
                min_finished=speculative_min_finished,
            )
