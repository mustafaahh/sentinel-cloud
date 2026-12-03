"""JSON-lines audit logger for non-GET controller requests (P28)."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import threading
from typing import Any, Optional

logger = logging.getLogger("controller.audit")


def resolve_audit_log_path(log_path: Optional[str] = None) -> Path:
    """Resolve /data/audit.log with local ./data/controller fallback outside Docker."""
    raw = log_path or os.getenv("AUDIT_LOG_PATH", "/data/audit.log")
    p = Path(raw)
    if p.parent.exists():
        return p
    if raw == "/data/audit.log" and Path("./data/controller").exists():
        return Path("./data/controller/audit.log")
    return p


class AuditLogger:
    """Thread-safe append-only JSONL audit log for control-plane mutations."""

    def __init__(self, log_path: Optional[str | Path] = None) -> None:
        self._explicit_path = Path(log_path) if log_path is not None else None
        self._lock = threading.Lock()

    @property
    def log_path(self) -> Path:
        if self._explicit_path is not None:
            return self._explicit_path
        return resolve_audit_log_path()

    def record(
        self,
        *,
        user: str,
        role: str,
        ip: str,
        method: str,
        path: str,
        status: int,
        ts: Optional[str] = None,
    ) -> dict[str, Any]:
        """Append one audit JSON line and return the entry dictionary."""
        entry = {
            "time": ts or datetime.now(timezone.utc).isoformat(),
            "user": user or "anonymous",
            "role": role or "anonymous",
            "ip": ip or "unknown",
            "method": method.upper(),
            "path": path,
            "status": int(status),
        }
        line = json.dumps(entry) + "\n"
        target = self.log_path
        with self._lock:
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                with open(target, "a", encoding="utf-8") as fh:
                    fh.write(line)
                    fh.flush()
            except Exception as exc:
                logger.warning("Could not write audit log %s: %s", target, exc)
        return entry

    def read(self, limit: int = 100) -> list[dict[str, Any]]:
        """Return up to the most recent ``limit`` audit entries (newest first)."""
        if limit <= 0:
            return []
        target = self.log_path
        with self._lock:
            if not target.is_file():
                return []
            tail: deque[str] = deque(maxlen=limit)
            try:
                with open(target, "r", encoding="utf-8") as fh:
                    for raw_line in fh:
                        if raw_line.strip():
                            tail.append(raw_line)
            except Exception as exc:
                logger.warning("Could not read audit log %s: %s", target, exc)
                return []

        entries: list[dict[str, Any]] = []
        for raw_line in reversed(tail):
            try:
                parsed = json.loads(raw_line)
                if isinstance(parsed, dict):
                    entries.append(parsed)
            except json.JSONDecodeError:
                continue
        return entries


audit_logger = AuditLogger()
