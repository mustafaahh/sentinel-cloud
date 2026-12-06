"""Recurring job schedule persistence for Scheduler Lab (P37)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import threading
from typing import Any, Optional
import uuid

VALID_DAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
VALID_SLOTS = ("00:00", "04:00", "08:00", "12:00", "16:00", "20:00")

_DEFAULT_SEED_JOBS = [
    {"id": "sched-seed-1", "name": "nightly-fs-scrub", "cpu": 1.5, "day": "MON", "slot": "00:00"},
    {"id": "sched-seed-2", "name": "kv-compaction-audit", "cpu": 2.0, "day": "TUE", "slot": "08:00"},
    {"id": "sched-seed-3", "name": "metrics-rollup", "cpu": 1.0, "day": "THU", "slot": "12:00"},
    {"id": "sched-seed-4", "name": "sla-snapshot", "cpu": 2.5, "day": "SAT", "slot": "20:00"},
]


def _normalize_day(raw: Any) -> str:
    val = str(raw or "").strip().upper()
    alias = {
        "MONDAY": "MON", "TUESDAY": "TUE", "WEDNESDAY": "WED",
        "THURSDAY": "THU", "FRIDAY": "FRI", "SATURDAY": "SAT", "SUNDAY": "SUN",
        "0": "MON", "1": "TUE", "2": "WED", "3": "THU", "4": "FRI", "5": "SAT", "6": "SUN",
    }
    norm = alias.get(val, val)
    if norm not in VALID_DAYS:
        raise ValueError(f"Invalid day '{raw}'; expected one of {VALID_DAYS}")
    return norm


def _normalize_slot(raw: Any) -> str:
    val = str(raw or "").strip()
    if len(val) == 4 and val[1] == ":":
        val = f"0{val}"
    if val not in VALID_SLOTS:
        raise ValueError(f"Invalid slot '{raw}'; expected one of {VALID_SLOTS}")
    return val


class ScheduledJobStore:
    """Thread-safe JSON-backed store for recurring weekly scheduled jobs."""

    def __init__(self, store_path: Optional[str | Path] = None) -> None:
        env_path = os.environ.get("SCHEDULE_STORE_PATH", "/data/scheduled_jobs.json")
        self.path = Path(store_path or env_path)
        self._lock = threading.Lock()
        self._jobs: list[dict[str, Any]] = []
        self._loaded = False

    def _ensure_loaded_locked(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        if self.path.is_file():
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(raw, list):
                    self._jobs = [dict(x) for x in raw if isinstance(x, dict)]
                    return
            except Exception:
                pass
        now_iso = datetime.now(timezone.utc).isoformat()
        self._jobs = [{**item, "created_at": now_iso} for item in _DEFAULT_SEED_JOBS]
        self._save_locked()

    def _save_locked(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._jobs, indent=2), encoding="utf-8")
            tmp.replace(self.path)
        except Exception:
            pass

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            self._ensure_loaded_locked()
            return [dict(j) for j in self._jobs]

    def add_job(self, name: str, cpu: float, day: Any, slot: Any) -> dict[str, Any]:
        clean_name = str(name or "").strip()
        if not clean_name or len(clean_name) > 64:
            raise ValueError("name must be between 1 and 64 characters")
        cpu_val = round(float(cpu), 2)
        if cpu_val <= 0 or cpu_val > 64.0:
            raise ValueError("cpu must be > 0 and <= 64")
        norm_day = _normalize_day(day)
        norm_slot = _normalize_slot(slot)

        entry = {
            "id": f"sched-{uuid.uuid4().hex[:8]}",
            "name": clean_name,
            "cpu": cpu_val,
            "day": norm_day,
            "slot": norm_slot,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        with self._lock:
            self._ensure_loaded_locked()
            self._jobs.append(entry)
            self._save_locked()
        return dict(entry)

    def delete_job(self, job_id: str) -> bool:
        with self._lock:
            self._ensure_loaded_locked()
            before = len(self._jobs)
            self._jobs = [j for j in self._jobs if j.get("id") != job_id]
            if len(self._jobs) != before:
                self._save_locked()
                return True
            return False
