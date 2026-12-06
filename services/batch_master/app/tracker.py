"""Job, task, worker, locality, fault-handling, and speculative tracker (P23/P24)."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable

from .dispatch import assign_attempt, resolve_attempt_id, select_next_task, touch_worker
from .faults import (
    append_event,
    handle_missing_map_outputs,
    requeue_or_fail_task,
    sweep_tracker_state,
)
from .job_ops import apply_part_confirmation, apply_task_completion, cancel_job_records, create_job_records
from .models import JobNotFoundError, TaskNotFoundError, iso_ts
from .serializers import build_timeline, serialize_job, serialize_task, serialize_workers
from .speculation import promote_remaining_attempt


class BatchTracker:
    """Thread-safe tracker for MapReduce jobs, tasks, retries, and speculation."""

    def __init__(
        self,
        heartbeat_timeout_s: float = 6.0,
        max_retries: int = 3,
        speculative_factor: float = 2.5,
        speculative_min_finished: int = 2,
        enable_reduce: bool = True,
        require_part_verification: bool = False,
        time_fn: Callable[[], float] = time.time,
        initial_job_seq: int = 0,
    ) -> None:
        self.heartbeat_timeout_s = heartbeat_timeout_s
        self.max_retries = max_retries
        self.speculative_factor = speculative_factor
        self.speculative_min_finished = speculative_min_finished
        self.enable_reduce = enable_reduce
        self.require_part_verification = require_part_verification
        self._time_fn = time_fn
        self._lock = threading.RLock()
        self._job_seq = initial_job_seq
        self._jobs: dict[str, dict[str, Any]] = {}
        self._tasks: dict[str, dict[str, Any]] = {}
        self._workers: dict[str, dict[str, Any]] = {}
        self._worker_cancel_queue: dict[str, list[str]] = {}
        self._pending_events: list[dict[str, Any]] = []

    def _emit(
        self,
        event_type: str,
        message: str,
        severity: str = "info",
        node: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> None:
        append_event(self._pending_events, event_type, message, severity, node, data)

    def drain_events(self) -> list[dict[str, Any]]:
        with self._lock:
            evts = list(self._pending_events)
            self._pending_events.clear()
            return evts

    def _sweep_locked(self, now: float) -> None:
        sweep_tracker_state(
            workers=self._workers,
            tasks=self._tasks,
            jobs=self._jobs,
            heartbeat_timeout_s=self.heartbeat_timeout_s,
            max_retries=self.max_retries,
            speculative_factor=self.speculative_factor,
            speculative_min_finished=self.speculative_min_finished,
            now=now,
            emit=self._emit,
        )

    def sweep(self) -> list[dict[str, Any]]:
        """Check worker heartbeat timeouts and speculative thresholds."""
        with self._lock:
            self._sweep_locked(self._time_fn())
            evts = list(self._pending_events)
            self._pending_events.clear()
            return evts

    def record_heartbeat(
        self, worker: str, zone: str, running_tasks: int = 0
    ) -> dict[str, Any]:
        name, zn = worker.strip(), zone.strip()
        if not name or not zn:
            raise ValueError("worker and zone must be non-empty")
        with self._lock:
            now = self._time_fn()
            entry = self._workers.get(name)
            if entry is None:
                entry = {
                    "worker": name,
                    "zone": zn,
                    "state": "alive",
                    "last_seen": now,
                    "running_tasks": int(running_tasks),
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                }
                self._workers[name] = entry
            else:
                entry["zone"] = zn
                entry["state"] = "alive"
                entry["last_seen"] = now
                entry["running_tasks"] = int(running_tasks)
            cancels = self._worker_cancel_queue.pop(name, [])
            return {**entry, "last_seen_iso": iso_ts(entry["last_seen"]), "cancel_tasks": cancels}

    def create_job(
        self,
        job_type: str,
        input_name: str,
        reducers: int,
        file_meta: dict[str, Any],
        server_zones: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._job_seq += 1
            job = create_job_records(
                job_id=f"job-{self._job_seq}",
                job_type=job_type,
                input_name=input_name,
                reducers=reducers,
                file_meta=file_meta,
                server_zones=server_zones,
                enable_reduce=self.enable_reduce,
                tasks=self._tasks,
                jobs=self._jobs,
                now=self._time_fn(),
                emit=self._emit,
            )
            return self._serialize_job_locked(job, include_tasks=True)

    def pull_next_task(self, worker: str, zone: str | None = None) -> dict[str, Any] | None:
        """Assign next pending map/reduce task (locality-aware) or speculative duplicate."""
        w_name = worker.strip()
        if not w_name:
            raise ValueError("worker must not be empty")
        with self._lock:
            now = self._time_fn()
            self._sweep_locked(now)
            resolved_zone = touch_worker(self._workers, w_name, zone, now)
            picked = select_next_task(self._jobs, self._tasks, w_name, resolved_zone)
            if picked is None:
                return None
            task, loc, is_spec = picked
            return assign_attempt(
                task, self._jobs, self._tasks, w_name, resolved_zone, loc, is_spec, now, self._emit
            )

    def complete_task(
        self,
        task_id: str,
        outputs: list[dict[str, Any]] | dict[str, Any] | None = None,
        attempt_id: str | None = None,
        worker: str | None = None,
        shuffle_start_ts: float | None = None,
        shuffle_end_ts: float | None = None,
        reduce_start_ts: float | None = None,
        reduce_end_ts: float | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise TaskNotFoundError(f"Task '{task_id}' not found")
            return apply_task_completion(
                task=task,
                outputs=outputs,
                attempt_id=attempt_id,
                worker=worker,
                shuffle_start_ts=shuffle_start_ts,
                shuffle_end_ts=shuffle_end_ts,
                reduce_start_ts=reduce_start_ts,
                reduce_end_ts=reduce_end_ts,
                workers=self._workers,
                cancel_queue=self._worker_cancel_queue,
                jobs=self._jobs,
                tasks=self._tasks,
                enable_reduce=self.enable_reduce,
                require_part_verification=self.require_part_verification,
                now=self._time_fn(),
                emit=self._emit,
            )

    def confirm_job_parts(self, job_id: str, missing_parts: list[int]) -> dict[str, Any]:
        """Finalize job only when all output parts exist in FS; else retry missing reduces."""
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found")
            apply_part_confirmation(
                job=job,
                missing_parts=missing_parts,
                tasks=self._tasks,
                jobs=self._jobs,
                max_retries=self.max_retries,
                now=self._time_fn(),
                emit=self._emit,
            )
            return self._serialize_job_locked(job, include_tasks=True)

    def fail_task(
        self,
        task_id: str,
        error: str = "task failed",
        attempt_id: str | None = None,
        worker: str | None = None,
        missing_map_tasks: list[str] | None = None,
        unreachable_workers: list[str] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise TaskNotFoundError(f"Task '{task_id}' not found")
            if task["state"] == "completed":
                return {"accepted": False, "status": "cancelled", **serialize_task(task)}

            now = self._time_fn()
            att_key = resolve_attempt_id(task, attempt_id, worker)
            if task["active_attempts"] and att_key is None:
                return {"accepted": False, "status": "cancelled", **serialize_task(task)}
            att = task["active_attempts"].pop(att_key, None) if att_key else None
            rep_worker = worker or (att["worker"] if att else task["worker"])
            if rep_worker and rep_worker in self._workers:
                self._workers[rep_worker]["tasks_failed"] += 1

            if missing_map_tasks:
                handle_missing_map_outputs(
                    task,
                    error,
                    missing_map_tasks,
                    list(unreachable_workers or []),
                    self._workers,
                    self._tasks,
                    self._jobs,
                    self.max_retries,
                    now,
                    self._emit,
                )
                return serialize_task(task)

            if promote_remaining_attempt(task) is None:
                requeue_or_fail_task(task, self._jobs, self.max_retries, error, now, self._emit)
            return serialize_task(task)

    def is_attempt_active(self, task_id: str, attempt_id: str | None = None) -> bool:
        with self._lock:
            t = self._tasks.get(task_id)
            if t is None or t["state"] != "running":
                return False
            if attempt_id is not None:
                return attempt_id in t["active_attempts"]
            return bool(t["active_attempts"])

    def _serialize_job_locked(
        self, job: dict[str, Any], include_tasks: bool = False
    ) -> dict[str, Any]:
        return serialize_job(
            job,
            [self._tasks[tid] for tid in job["task_ids"]],
            [self._tasks[tid] for tid in job["reduce_task_ids"]],
            include_tasks=include_tasks,
        )

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._serialize_job_locked(j) for j in self._jobs.values()]

    def get_job(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found")
            return self._serialize_job_locked(job, include_tasks=True)

    def get_timeline(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found")
            return build_timeline(
                job,
                [self._tasks[tid] for tid in job["task_ids"]],
                [self._tasks[tid] for tid in job["reduce_task_ids"]],
            )

    def get_workers(self) -> dict[str, Any]:
        with self._lock:
            self._sweep_locked(self._time_fn())
            return serialize_workers(self._workers)

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found")
            cancel_job_records(job, self._tasks, self._worker_cancel_queue, self._time_fn(), self._emit)
            return self._serialize_job_locked(job, include_tasks=True)
