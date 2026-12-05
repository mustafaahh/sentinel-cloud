"""Attack Arena state, per-player fairness, scoring, and leaderboard (P33)."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any, Awaitable, Callable, Optional
import uuid

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.ratelimit import TokenBucket  # noqa: E402

try:
    from arena_canary import ArenaCanary  # noqa: E402
except ImportError:
    from app.arena_canary import ArenaCanary  # type: ignore[no-redef]  # noqa: E402

ARENA_ATTACK_TYPES = ("flood", "bruteforce", "oversize", "injection")
FAIRNESS_LIMIT_PER_S = 50.0
_HANDLE_RE = re.compile(r"^[a-zA-Z0-9 _.-]{1,32}$")


class ArenaError(Exception):
    """Domain error with HTTP status code for Attack Arena operations."""

    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = int(status_code)
        self.detail = str(detail)
        super().__init__(self.detail)


@dataclass
class ArenaPlayer:
    player_id: str
    handle: str
    joined_at: float
    bucket: TokenBucket
    attempts: int = 0
    blocked: int = 0
    impact: int = 0
    pressure_seconds: float = 0.0
    fairness_rejected: int = 0
    last_attack_at: Optional[float] = None

    @property
    def score(self) -> int:
        bonus_secs = int(self.pressure_seconds + 1e-9)
        return int(self.blocked) + (bonus_secs * 10)

    def to_dict(self) -> dict[str, Any]:
        return {
            "player_id": self.player_id,
            "handle": self.handle,
            "score": self.score,
            "attempts": self.attempts,
            "blocked": self.blocked,
            "impact": self.impact,
            "pressure_seconds": round(self.pressure_seconds, 2),
            "fairness_rejected": self.fairness_rejected,
            "joined_at": round(self.joined_at, 3),
        }


class ArenaManager:
    """Manages Attack Arena players, fairness, canary SLA impact, and leaderboard."""

    def __init__(
        self,
        *,
        fairness_limit_per_s: float = FAIRNESS_LIMIT_PER_S,
        active_attack_window_s: float = 3.0,
        p95_target_ms: Optional[float] = None,
        canary_url: Optional[str] = None,
        canary_interval_s: float = 0.5,
        canary_window_s: float = 10.0,
        config_path: Optional[str | Path] = None,
        probe_fn: Optional[Callable[[], Awaitable[tuple[bool, float]]]] = None,
        leaderboard_publisher: Optional[Callable[[dict[str, Any]], None]] = None,
        clock: Callable[[], float] = time.monotonic,
        time_fn: Callable[[], float] = time.time,
        ws_min_interval_s: float = 0.0,
    ) -> None:
        self.fairness_limit_per_s = max(1.0, float(fairness_limit_per_s))
        self.active_attack_window_s = max(0.5, float(active_attack_window_s))
        self._clock = clock
        self._time_fn = time_fn
        self._leaderboard_publisher = leaderboard_publisher
        self.ws_min_interval_s = max(0.0, float(ws_min_interval_s))

        self.canary = ArenaCanary(
            canary_url=canary_url,
            interval_s=canary_interval_s,
            window_s=canary_window_s,
            p95_target_ms=p95_target_ms,
            config_path=config_path,
            probe_fn=probe_fn,
        )
        self._lock = threading.Lock()
        self._players: dict[str, ArenaPlayer] = {}
        self._total_attempts: int = 0
        self._total_blocked: int = 0
        self._by_type: dict[str, dict[str, int]] = {
            t: {"attempts": 0, "blocked": 0} for t in ARENA_ATTACK_TYPES
        }
        self._p95_above_target: bool = False
        self._last_pushed_top: list[dict[str, Any]] = []
        self._last_push_ts: float = 0.0
        self._dirty_ws: bool = False

    @staticmethod
    def _clean_handle(raw_handle: Any) -> str:
        handle = " ".join(str(raw_handle or "").split()).strip()
        if not handle or not _HANDLE_RE.fullmatch(handle):
            raise ArenaError(
                400,
                "Handle must be 1-32 alphanumeric, space, '_', '-', or '.' characters",
            )
        return handle

    def _site_status_locked(self) -> str:
        snap = self.canary.snapshot()
        avail = snap.get("recent_availability_pct", snap["availability_pct"])
        if snap["real_user_p95_ms"] > snap["p95_target_ms"] or avail < 99.0:
            return "under pressure"
        return "holding"

    def _top_players_locked(self, limit: int = 10) -> list[dict[str, Any]]:
        ordered = sorted(
            self._players.values(),
            key=lambda p: (-p.score, -p.blocked, -p.impact, p.joined_at, p.handle.lower()),
        )
        top: list[dict[str, Any]] = []
        for idx, player in enumerate(ordered[: max(1, min(limit, 50))], start=1):
            item = player.to_dict()
            item["rank"] = idx
            top.append(item)
        return top

    def _collect_ws_payload_locked(self, *, force: bool = False) -> Optional[dict[str, Any]]:
        if self._leaderboard_publisher is None:
            return None
        top10 = self._top_players_locked(10)
        if top10 == self._last_pushed_top and not (force and self._dirty_ws):
            return None
        now = self._clock()
        prev_order = [p["player_id"] for p in self._last_pushed_top]
        curr_order = [p["player_id"] for p in top10]
        order_changed = prev_order != curr_order
        if not force and not order_changed and (now - self._last_push_ts) < self.ws_min_interval_s:
            self._dirty_ws = True
            return None
        self._last_pushed_top = [dict(item) for item in top10]
        self._last_push_ts = now
        self._dirty_ws = False
        return {
            "leaderboard": top10,
            "total_players": len(self._players),
            "site_status": self._site_status_locked(),
        }

    def _publish_if_needed(self, payload: Optional[dict[str, Any]]) -> None:
        if payload is not None and self._leaderboard_publisher is not None:
            self._leaderboard_publisher(payload)

    def join(self, handle: str, *, now: Optional[float] = None) -> dict[str, Any]:
        """Register a new player in memory and return their player_id."""
        clean = self._clean_handle(handle)
        ts_now = float(now if now is not None else self._time_fn())
        player_id = f"plr_{uuid.uuid4().hex[:12]}"
        player = ArenaPlayer(
            player_id=player_id,
            handle=clean,
            joined_at=ts_now,
            bucket=TokenBucket(
                rate_per_s=self.fairness_limit_per_s,
                capacity=self.fairness_limit_per_s,
                clock=self._clock,
            ),
        )
        with self._lock:
            self._players[player_id] = player
            ws_payload = self._collect_ws_payload_locked(force=True)
            result = player.to_dict()
        self._publish_if_needed(ws_payload)
        return result

    def get_player(self, player_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            p = self._players.get(player_id)
            return p.to_dict() if p is not None else None

    def record_attempt(
        self,
        player_id: Optional[str],
        attack_type: str,
        *,
        blocked: bool,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Count an attack attempt for a player while enforcing the 50/s fairness limit."""
        atk = str(attack_type or "").strip().lower()
        if atk not in ARENA_ATTACK_TYPES:
            raise ArenaError(400, f"Unsupported arena attack type '{attack_type}'")

        ts_now = float(now if now is not None else self._time_fn())
        pid = (player_id or "").strip()

        with self._lock:
            player = self._players.get(pid) if pid else None
            if player is not None and not player.bucket.allow():
                player.fairness_rejected += 1
                return {
                    "recorded": False,
                    "fairness_limited": True,
                    "player_id": pid,
                    "player": player.to_dict(),
                }

            self._total_attempts += 1
            type_stats = self._by_type[atk]
            type_stats["attempts"] += 1
            if blocked:
                self._total_blocked += 1
                type_stats["blocked"] += 1

            ws_payload = None
            p_dict = None
            if player is not None:
                player.attempts += 1
                if blocked:
                    player.blocked += 1
                player.last_attack_at = ts_now
                p_dict = player.to_dict()
                ws_payload = self._collect_ws_payload_locked()

        self._publish_if_needed(ws_payload)
        return {
            "recorded": True,
            "fairness_limited": False,
            "known_player": player is not None,
            "player_id": pid or None,
            "player": p_dict,
        }

    def process_canary_sample(
        self,
        ok: bool,
        latency_ms: float,
        *,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Update canary p95/availability and credit impact + bonus points on active attackers."""
        ts_now = float(now if now is not None else self._time_fn())
        with self._lock:
            active_players = [
                p
                for p in self._players.values()
                if p.last_attack_at is not None and (ts_now - p.last_attack_at) <= self.active_attack_window_s
            ]
            metrics = self.canary.record_sample(
                ok,
                latency_ms,
                now=ts_now,
                during_attack=bool(active_players),
            )
            curr_above = bool(metrics["p95_above_target"])
            rising_edge = (not self._p95_above_target) and curr_above
            self._p95_above_target = curr_above

            if curr_above and active_players:
                for player in active_players:
                    if rising_edge:
                        player.impact += 1
                    player.pressure_seconds += float(metrics["dt_s"])

            ws_payload = self._collect_ws_payload_locked(force=curr_above or self._dirty_ws)
            status = self._build_status_locked(ts_now)

        self._publish_if_needed(ws_payload)
        return status

    async def canary_tick(self, *, now: Optional[float] = None) -> dict[str, Any]:
        """Send one real-user canary probe and apply its latency/availability outcome."""
        ok, latency_ms = await self.canary.probe()
        return self.process_canary_sample(ok, latency_ms, now=now)

    def _build_status_locked(self, now: float) -> dict[str, Any]:
        snap = self.canary.snapshot()
        blocked_pct = round((self._total_blocked / self._total_attempts) * 100.0, 2) if self._total_attempts > 0 else 0.0
        active_count = sum(
            1
            for p in self._players.values()
            if p.last_attack_at is not None and (now - p.last_attack_at) <= self.active_attack_window_s
        )
        return {
            "site_status": self._site_status_locked(),
            "total_attempts": self._total_attempts,
            "total_blocked": self._total_blocked,
            "blocked_pct": blocked_pct,
            **snap,
            "active_players": active_count,
            "total_players": len(self._players),
            "fairness_limit_per_s": self.fairness_limit_per_s,
            "by_type": {k: dict(v) for k, v in self._by_type.items()},
        }

    def get_leaderboard(self, limit: int = 10) -> dict[str, Any]:
        """Return top players (default 10) ordered by score descending."""
        with self._lock:
            return {
                "leaderboard": self._top_players_locked(limit),
                "total_players": len(self._players),
                "site_status": self._site_status_locked(),
            }

    def get_status(
        self,
        *,
        player_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Return blocked percentage, real-user p95, availability during attacks, and site status."""
        ts_now = float(now if now is not None else self._time_fn())
        with self._lock:
            status = self._build_status_locked(ts_now)
            if player_id is not None:
                pid = player_id.strip()
                p = self._players.get(pid) if pid else None
                status["player"] = p.to_dict() if p is not None else None
            return status

    def reset(self) -> dict[str, Any]:
        """Clear all players, attack stats, and canary history."""
        with self._lock:
            self._players.clear()
            self._total_attempts = 0
            self._total_blocked = 0
            for stats in self._by_type.values():
                stats["attempts"] = 0
                stats["blocked"] = 0
            self._p95_above_target = False
            self._dirty_ws = True
            self.canary.reset()
            ws_payload = self._collect_ws_payload_locked(force=True)
        self._publish_if_needed(ws_payload)
        return {"status": "reset"}

    async def close(self) -> None:
        await self.canary.close()
