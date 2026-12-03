"""Speculative execution and task-attempt helpers for Batch Master (P24)."""

from __future__ import annotations

from typing import Any


def compute_median(values: list[float]) -> float:
    """Return the exact median of a non-empty list of floats."""
    if not values:
        raise ValueError("values must not be empty")
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    if n % 2 == 1:
        return float(ordered[mid])
    return 0.5 * (ordered[mid - 1] + ordered[mid])


def refresh_speculative_flags(
    phase_tasks: list[dict[str, Any]],
    now: float,
    factor: float = 2.5,
    min_finished: int = 2,
) -> list[str]:
    """Flag running tasks exceeding ``factor * median(finished_durations)`` for speculation."""
    durations = [
        float(t["end_ts"] - t["start_ts"])
        for t in phase_tasks
        if t["state"] == "completed"
        and t.get("start_ts") is not None
        and t.get("end_ts") is not None
    ]
    if len(durations) < min_finished:
        return []

    median_dur = compute_median(durations)
    threshold = factor * median_dur
    flagged: list[str] = []

    for t in phase_tasks:
        if t["state"] != "running":
            continue
        active = t.get("active_attempts", {})
        if len(active) != 1 or t.get("speculative_needed"):
            continue
        att = next(iter(active.values()))
        elapsed = now - float(att["start_ts"])
        if elapsed > threshold:
            t["speculative_needed"] = True
            flagged.append(t["task_id"])
    return flagged


def pick_speculative_task(
    tasks: list[dict[str, Any]],
    worker_name: str,
) -> dict[str, Any] | None:
    """Return first task needing speculative execution not already running on ``worker_name``."""
    for t in tasks:
        if t["state"] != "running" or not t.get("speculative_needed"):
            continue
        active_workers = {a["worker"] for a in t.get("active_attempts", {}).values()}
        if worker_name not in active_workers:
            return t
    return None


def promote_remaining_attempt(task: dict[str, Any]) -> dict[str, Any] | None:
    """Update task's primary display fields to a surviving active attempt, if any."""
    active = task.get("active_attempts", {})
    if not active:
        return None
    rem = next(iter(active.values()))
    task["worker"] = rem["worker"]
    task["worker_zone"] = rem["worker_zone"]
    task["start_ts"] = rem["start_ts"]
    task["locality_hit"] = rem["locality_hit"]
    return rem
