"""Controller security manager: login lockout and attack event summary (P29)."""

from __future__ import annotations

from collections import deque
import threading
import time
from typing import Any, Callable, Optional

KNOWN_ATTACK_TYPES = ("flood", "bruteforce", "oversize", "injection", "cross_tenant")


class LoginLockoutManager:
    """Tracks failed login attempts per (username, ip) and enforces 60s lockouts."""

    def __init__(
        self,
        max_failures: int = 5,
        lockout_seconds: float = 60.0,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        self.max_failures = max(1, int(max_failures))
        self.lockout_seconds = max(1.0, float(lockout_seconds))
        self._time_fn = time_fn
        self._failures: dict[tuple[str, str], int] = {}
        self._lockouts: dict[tuple[str, str], dict[str, Any]] = {}
        self._total_failed_logins: int = 0
        self._recent_failures: deque[dict[str, Any]] = deque(maxlen=50)
        self._lock = threading.Lock()

    def _prune_locked(self, key: tuple[str, str], now: float) -> None:
        entry = self._lockouts.get(key)
        if entry is not None and now >= float(entry["locked_until"]):
            self._lockouts.pop(key, None)

    def is_locked(self, username: str, ip: str) -> tuple[bool, float]:
        """Return (is_locked, remaining_seconds) for (username, ip)."""
        key = (username, ip)
        with self._lock:
            now = self._time_fn()
            self._prune_locked(key, now)
            entry = self._lockouts.get(key)
            if entry is None:
                return False, 0.0
            remaining = max(0.0, float(entry["locked_until"]) - now)
            return True, round(remaining, 2)

    def record_failure(
        self, username: str, ip: str, *, enforce_lockout: bool = True
    ) -> tuple[bool, int, float]:
        """Record a failed login; return (locked_now, attempts, remaining_seconds)."""
        key = (username, ip)
        with self._lock:
            now = self._time_fn()
            self._total_failed_logins += 1
            self._recent_failures.append({
                "username": username,
                "ip": ip,
                "ts": now,
            })
            if not enforce_lockout:
                return False, 0, 0.0
            self._prune_locked(key, now)
            entry = self._lockouts.get(key)
            if entry is not None:
                remaining = max(0.0, float(entry["locked_until"]) - now)
                return True, int(entry["failed_attempts"]), round(remaining, 2)

            attempts = self._failures.get(key, 0) + 1
            if attempts >= self.max_failures:
                locked_until = now + self.lockout_seconds
                self._lockouts[key] = {
                    "username": username,
                    "ip": ip,
                    "locked_until": locked_until,
                    "failed_attempts": attempts,
                }
                self._failures.pop(key, None)
                return True, attempts, round(self.lockout_seconds, 2)

            self._failures[key] = attempts
            return False, attempts, 0.0

    def get_failed_login_stats(self) -> dict[str, Any]:
        """Return total failed login counter and recent failure count."""
        with self._lock:
            now = self._time_fn()
            recent_1h = sum(1 for f in self._recent_failures if (now - float(f["ts"])) <= 3600.0)
            return {
                "total_failed_logins": self._total_failed_logins,
                "failed_logins_1h": recent_1h,
                "pending_failure_buckets": len(self._failures),
            }

    def record_success(self, username: str, ip: str) -> None:
        """Clear failed login tracking after successful authentication."""
        key = (username, ip)
        with self._lock:
            self._failures.pop(key, None)
            self._lockouts.pop(key, None)

    def get_active_lockouts(self) -> list[dict[str, Any]]:
        """Return currently active lockouts with remaining seconds."""
        with self._lock:
            now = self._time_fn()
            for key in list(self._lockouts.keys()):
                self._prune_locked(key, now)
            result: list[dict[str, Any]] = []
            for entry in self._lockouts.values():
                remaining = max(0.0, float(entry["locked_until"]) - now)
                result.append({
                    "username": entry["username"],
                    "ip": entry["ip"],
                    "locked_until": round(float(entry["locked_until"]), 3),
                    "remaining_s": round(remaining, 2),
                    "failed_attempts": int(entry["failed_attempts"]),
                })
            return result


class SecurityTracker:
    """Aggregates attack_blocked counts by type and retains the last 20 blocked events."""

    def __init__(self, max_events: int = 20) -> None:
        self._counts: dict[str, int] = {t: 0 for t in KNOWN_ATTACK_TYPES}
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._lock = threading.Lock()

    def record_block(self, event: dict[str, Any]) -> None:
        """Count an attack_blocked event and append it to the ring buffer."""
        data = event.get("data") or {}
        attack_type = str(data.get("type") or "unknown").strip().lower() or "unknown"
        with self._lock:
            self._counts[attack_type] = self._counts.get(attack_type, 0) + 1
            self._events.append(dict(event))

    def get_summary(
        self, lockouts: Optional[list[dict[str, Any]]] = None
    ) -> dict[str, Any]:
        """Return blocked counts by type, last 20 blocked events, and active lockouts."""
        with self._lock:
            counts = dict(self._counts)
            recent = list(reversed(self._events))
        active_lockouts = list(lockouts or [])
        return {
            "total_blocked": sum(counts.values()),
            "counts_by_type": counts,
            "last_blocked_events": recent,
            "lockouts": active_lockouts,
            "active_lockouts_count": len(active_lockouts),
        }
