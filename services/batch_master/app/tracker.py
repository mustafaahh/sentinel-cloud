"""Job, task, worker, and locality-aware scheduler tracker for Batch Master (P23)."""

from __future__ import annotations

from datetime import datetime, timezone
import threading
import time
from typing import Any, Callable


SUPPORTED_JOB_TYPES = {"wordcount"}


class JobNotFoundError(Exception):
    """Raised when a job ID does not exist."""


class TaskNotFoundError(Exception):
    """Raised when a task ID does not exist."""


class InputFileNotFoundError(Exception):
    """Raised when the requested input file does not exist in FS Master."""


def _iso_ts(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


class BatchTracker:
    """Thread-safe in-memory tracker for MapReduce jobs, tasks, and workers."""

    def __init__(
        self,
        heartbeat_timeout_s: float = 6.0,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        self.heartbeat_timeout_s = heartbeat_timeout_s
        self._time_fn = time_fn
        self._lock = threading.RLock()
        self._job_seq = 0
        self._jobs: dict[str, dict[str, Any]] = {}
        self._tasks: dict[str, dict[str, Any]] = {}
        self._workers: dict[str, dict[str, Any]] = {}

    def _refresh_workers_locked(self, now: float) -> None:
        cutoff = now - self.heartbeat_timeout_s
        for w in self._workers.values():
            if w["last_seen"] <= cutoff:
                w["state"] = "dead"

    def record_heartbeat(
        self,
        worker: str,
        zone: str,
        running_tasks: int = 0,
    ) -> dict[str, Any]:
        name = worker.strip()
        zn = zone.strip()
        if not name or not zn:
            raise ValueError("worker and zone must be non-empty")
        with self._lock:
            now = self._time_fn()
            existing = self._workers.get(name)
            if existing is None:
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
                existing["zone"] = zn
                existing["state"] = "alive"
                existing["last_seen"] = now
                existing["running_tasks"] = int(running_tasks)
                entry = existing
            return {**entry, "last_seen_iso": _iso_ts(entry["last_seen"])}

    def create_job(
        self,
        job_type: str,
        input_name: str,
        reducers: int,
        file_meta: dict[str, Any],
        server_zones: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        jtype = job_type.strip().lower()
        if jtype not in SUPPORTED_JOB_TYPES:
            raise ValueError(f"Unsupported job type '{job_type}' (supported: {sorted(SUPPORTED_JOB_TYPES)})")
        if reducers < 1:
            raise ValueError("reducers must be >= 1")
        clean_input = input_name.strip().strip("/")
        if not clean_input:
            raise ValueError("input must not be empty")

        zones_map = server_zones or {}
        chunks = sorted(file_meta.get("chunks", []), key=lambda c: int(c.get("index", 0)))

        with self._lock:
            now = self._time_fn()
            self._job_seq += 1
            job_id = f"job-{self._job_seq}"

            task_ids: list[str] = []
            for idx, ch in enumerate(chunks):
                cid = str(ch["chunk_id"])
                locs = [str(s) for s in ch.get("locations", [])]
                rep_zones = sorted(
                    {
                        str(z)
                        for z in (
                            ch.get("replica_zones")
                            or [zones_map[s] for s in locs if s in zones_map]
                        )
                    }
                )
                task_id = f"{job_id}_map_{idx}"
                task = {
                    "task_id": task_id,
                    "job_id": job_id,
                    "type": jtype,
                    "task_type": "map",
                    "input": clean_input,
                    "chunk_id": cid,
                    "chunk_index": int(ch.get("index", idx)),
                    "size_bytes": int(ch.get("size_bytes", 0)),
                    "sha256": ch.get("sha256"),
                    "locations": locs,
                    "replica_zones": rep_zones,
                    "reducers": int(reducers),
                    "state": "pending",
                    "worker": None,
                    "worker_zone": None,
                    "start_ts": None,
                    "end_ts": None,
                    "locality_hit": None,
                    "outputs": None,
                    "error": None,
                }
                self._tasks[task_id] = task
                task_ids.append(task_id)

            initial_state = "completed" if not task_ids else "pending"
            job = {
                "job_id": job_id,
                "type": jtype,
                "input": clean_input,
                "reducers": int(reducers),
                "state": initial_state,
                "created_at": now,
                "started_at": now if not task_ids else None,
                "finished_at": now if not task_ids else None,
                "task_ids": task_ids,
            }
            self._jobs[job_id] = job
            return self._serialize_job_locked(job, include_tasks=True)

    def pull_next_task(
        self, worker: str, zone: str | None = None
    ) -> dict[str, Any] | None:
        """Assign the next pending map task, preferring one with a replica in worker's zone."""
        w_name = worker.strip()
        if not w_name:
            raise ValueError("worker must not be empty")

        with self._lock:
            now = self._time_fn()
            w_info = self._workers.get(w_name)
            resolved_zone = (zone or (w_info["zone"] if w_info else None) or "").strip() or None

            if w_info is None:
                self._workers[w_name] = {
                    "worker": w_name,
                    "zone": resolved_zone or "unknown",
                    "state": "alive",
                    "last_seen": now,
                    "running_tasks": 0,
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                }
                w_info = self._workers[w_name]
            else:
                w_info["last_seen"] = now
                w_info["state"] = "alive"
                if zone and zone.strip():
                    w_info["zone"] = zone.strip()
                    resolved_zone = w_info["zone"]

            chosen_task: dict[str, Any] | None = None
            locality_hit = False

            # First pass: look for a pending task with a replica in the worker's zone
            if resolved_zone:
                for job in self._jobs.values():
                    if job["state"] in ("completed", "failed"):
                        continue
                    for tid in job["task_ids"]:
                        t = self._tasks[tid]
                        if t["state"] == "pending" and resolved_zone in t["replica_zones"]:
                            chosen_task = t
                            locality_hit = True
                            break
                    if chosen_task is not None:
                        break

            # Fallback pass: take first pending task regardless of zone
            if chosen_task is None:
                for job in self._jobs.values():
                    if job["state"] in ("completed", "failed"):
                        continue
                    for tid in job["task_ids"]:
                        t = self._tasks[tid]
                        if t["state"] == "pending":
                            chosen_task = t
                            locality_hit = False
                            break
                    if chosen_task is not None:
                        break

            if chosen_task is None:
                return None

            chosen_task["state"] = "running"
            chosen_task["worker"] = w_name
            chosen_task["worker_zone"] = resolved_zone
            chosen_task["start_ts"] = now
            chosen_task["locality_hit"] = locality_hit

            job = self._jobs[chosen_task["job_id"]]
            if job["state"] == "pending":
                job["state"] = "running"
                job["started_at"] = now

            return {
                "task_id": chosen_task["task_id"],
                "job_id": chosen_task["job_id"],
                "type": chosen_task["type"],
                "task_type": chosen_task["task_type"],
                "input": chosen_task["input"],
                "chunk_id": chosen_task["chunk_id"],
                "chunk_index": chosen_task["chunk_index"],
                "size_bytes": chosen_task["size_bytes"],
                "sha256": chosen_task["sha256"],
                "locations": list(chosen_task["locations"]),
                "replica_zones": list(chosen_task["replica_zones"]),
                "reducers": chosen_task["reducers"],
                "locality_hit": locality_hit,
            }

    def complete_task(
        self, task_id: str, outputs: list[dict[str, Any]] | dict[str, Any] | None = None
    ) -> dict[str, Any]:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise TaskNotFoundError(f"Task '{task_id}' not found")

            now = self._time_fn()
            task["state"] = "completed"
            task["end_ts"] = now
            task["outputs"] = outputs if outputs is not None else []

            if task["worker"] and task["worker"] in self._workers:
                self._workers[task["worker"]]["tasks_completed"] += 1

            job = self._jobs[task["job_id"]]
            all_tasks = [self._tasks[tid] for tid in job["task_ids"]]
            if all(t["state"] == "completed" for t in all_tasks):
                job["state"] = "completed"
                job["finished_at"] = now

            return self._serialize_task(task)

    def fail_task(self, task_id: str, error: str = "task failed") -> dict[str, Any]:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise TaskNotFoundError(f"Task '{task_id}' not found")

            now = self._time_fn()
            task["state"] = "failed"
            task["end_ts"] = now
            task["error"] = error

            if task["worker"] and task["worker"] in self._workers:
                self._workers[task["worker"]]["tasks_failed"] += 1

            job = self._jobs[task["job_id"]]
            job["state"] = "failed"
            job["finished_at"] = now
            return self._serialize_task(task)

    @staticmethod
    def _serialize_task(t: dict[str, Any]) -> dict[str, Any]:
        return {
            "task_id": t["task_id"],
            "job_id": t["job_id"],
            "chunk_id": t["chunk_id"],
            "chunk_index": t["chunk_index"],
            "state": t["state"],
            "worker": t["worker"],
            "worker_zone": t["worker_zone"],
            "start": _iso_ts(t["start_ts"]),
            "end": _iso_ts(t["end_ts"]),
            "start_ts": t["start_ts"],
            "end_ts": t["end_ts"],
            "locality": t["locality_hit"],
            "locality_hit": t["locality_hit"],
            "replica_zones": list(t["replica_zones"]),
            "outputs": t["outputs"],
            "error": t["error"],
        }

    def _serialize_job_locked(
        self, job: dict[str, Any], include_tasks: bool = False
    ) -> dict[str, Any]:
        tasks = [self._tasks[tid] for tid in job["task_ids"]]
        completed = sum(1 for t in tasks if t["state"] == "completed")
        running = sum(1 for t in tasks if t["state"] == "running")
        pending = sum(1 for t in tasks if t["state"] == "pending")
        failed = sum(1 for t in tasks if t["state"] == "failed")
        assigned = [t for t in tasks if t["locality_hit"] is not None]
        hits = sum(1 for t in assigned if t["locality_hit"] is True)
        misses = sum(1 for t in assigned if t["locality_hit"] is False)
        hit_pct = round(100.0 * hits / len(assigned), 1) if assigned else 0.0

        summary: dict[str, Any] = {
            "job_id": job["job_id"],
            "type": job["type"],
            "input": job["input"],
            "reducers": job["reducers"],
            "state": job["state"],
            "map_total": len(tasks),
            "map_completed": completed,
            "map_running": running,
            "map_pending": pending,
            "map_failed": failed,
            "locality_hits": hits,
            "locality_misses": misses,
            "locality_hit_pct": hit_pct,
            "created_at": _iso_ts(job["created_at"]),
            "started_at": _iso_ts(job["started_at"]),
            "finished_at": _iso_ts(job["finished_at"]),
        }
        if include_tasks:
            summary["tasks"] = [self._serialize_task(t) for t in tasks]
        return summary

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                self._serialize_job_locked(j, include_tasks=False)
                for j in self._jobs.values()
            ]

    def get_job(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found")
            return self._serialize_job_locked(job, include_tasks=True)

    def get_workers(self) -> dict[str, Any]:
        with self._lock:
            now = self._time_fn()
            self._refresh_workers_locked(now)
            workers = [
                {
                    "worker": w["worker"],
                    "zone": w["zone"],
                    "state": w["state"],
                    "last_seen": _iso_ts(w["last_seen"]),
                    "running_tasks": w["running_tasks"],
                    "tasks_completed": w["tasks_completed"],
                    "tasks_failed": w["tasks_failed"],
                }
                for w in sorted(self._workers.values(), key=lambda x: x["worker"])
            ]
            alive_count = sum(1 for w in workers if w["state"] == "alive")
            return {
                "workers": workers,
                "alive_count": alive_count,
                "dead_count": len(workers) - alive_count,
            }
