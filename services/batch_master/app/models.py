"""Shared models, exceptions, and task constructors for Sentinel Batch Master (P23/P24)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.batch_jobs import (  # noqa: E402, F401
    SUPPORTED_JOB_TYPES,
    output_part_name,
)


class JobNotFoundError(Exception):
    """Raised when a job ID does not exist."""


class TaskNotFoundError(Exception):
    """Raised when a task ID does not exist."""


class InputFileNotFoundError(Exception):
    """Raised when the requested input file does not exist in FS Master."""


def iso_ts(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def make_event(
    event_type: str,
    message: str,
    severity: str = "info",
    node: str | None = None,
    data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "type": event_type,
        "severity": severity,
        "node": node,
        "message": message,
        "data": data or {},
    }


def new_map_task(
    job_id: str,
    job_type: str,
    input_name: str,
    reducers: int,
    idx: int,
    ch: dict[str, Any],
    zones_map: dict[str, str],
) -> dict[str, Any]:
    locs = [str(s) for s in ch.get("locations", [])]
    rep_zones = sorted(
        {
            str(z)
            for z in (
                ch.get("replica_zones") or [zones_map[s] for s in locs if s in zones_map]
            )
        }
    )
    return {
        "task_id": f"{job_id}_map_{idx}",
        "job_id": job_id,
        "type": job_type,
        "task_type": "map",
        "input": input_name,
        "chunk_id": str(ch["chunk_id"]),
        "chunk_index": int(ch.get("index", idx)),
        "size_bytes": int(ch.get("size_bytes", 0)),
        "sha256": ch.get("sha256"),
        "locations": locs,
        "replica_zones": rep_zones,
        "reducers": int(reducers),
        "partition": None,
        "output_file": None,
        "state": "pending",
        "retries": 0,
        "attempt_seq": 0,
        "active_attempts": {},
        "speculative_needed": False,
        "worker": None,
        "worker_zone": None,
        "start_ts": None,
        "end_ts": None,
        "locality_hit": None,
        "outputs": None,
        "error": None,
    }


def new_reduce_task(
    job_id: str, job_type: str, partition: int, reducers: int
) -> dict[str, Any]:
    return {
        "task_id": f"{job_id}_reduce_{partition}",
        "job_id": job_id,
        "type": job_type,
        "task_type": "reduce",
        "partition": int(partition),
        "reducers": int(reducers),
        "output_file": output_part_name(job_id, partition),
        "replica_zones": [],
        "state": "pending",
        "retries": 0,
        "attempt_seq": 0,
        "active_attempts": {},
        "speculative_needed": False,
        "worker": None,
        "worker_zone": None,
        "start_ts": None,
        "end_ts": None,
        "shuffle_start_ts": None,
        "shuffle_end_ts": None,
        "reduce_start_ts": None,
        "reduce_end_ts": None,
        "locality_hit": None,
        "outputs": None,
        "error": None,
    }


def build_map_sources(
    map_tasks: list[dict[str, Any]], partition: int
) -> list[dict[str, Any]]:
    """Collect partition ``partition`` URLs and global line offsets from completed map tasks."""
    sources: list[dict[str, Any]] = []
    line_offset = 0
    for mt in sorted(map_tasks, key=lambda t: int(t.get("chunk_index", 0))):
        outs = mt.get("outputs") or []
        part_ref = next((o for o in outs if int(o.get("partition", -1)) == partition), None)
        nl_count = int(part_ref.get("newline_count", 0)) if part_ref else 0
        if part_ref is not None:
            sources.append(
                {
                    "map_task_id": mt["task_id"],
                    "chunk_index": mt["chunk_index"],
                    "worker": part_ref.get("worker") or mt["worker"],
                    "url": part_ref["url"],
                    "line_offset": line_offset,
                }
            )
        line_offset += nl_count
    return sources
