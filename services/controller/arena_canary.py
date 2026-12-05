"""Background canary probe and rolling real-user p95 tracker for Attack Arena (P33)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import math
import os
from pathlib import Path
import sys
import time
from typing import Any, Awaitable, Callable, Optional

import httpx

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_sla_config  # noqa: E402


@dataclass
class CanarySample:
    ts: float
    ok: bool
    latency_ms: float
    during_attack: bool


def compute_p95(latencies: list[float]) -> float:
    """Compute nearest-rank 95th percentile latency in milliseconds."""
    if not latencies:
        return 0.0
    ordered = sorted(float(v) for v in latencies)
    idx = max(0, min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1))
    return round(ordered[idx], 2)


def load_p95_target_ms(config_path: Optional[str | Path] = None) -> float:
    """Read SLA p95_ms target from config.yaml (default 250.0)."""
    try:
        return max(1.0, float(get_sla_config(config_path).get("p95_ms", 250.0)))
    except Exception:
        return 250.0


class ArenaCanary:
    """Sends a normal probe every 500ms and tracks rolling real-user p95 & availability."""

    def __init__(
        self,
        *,
        canary_url: Optional[str] = None,
        interval_s: float = 0.5,
        window_s: float = 10.0,
        p95_target_ms: Optional[float] = None,
        config_path: Optional[str | Path] = None,
        probe_fn: Optional[Callable[[], Awaitable[tuple[bool, float]]]] = None,
    ) -> None:
        default_gw = os.environ.get("GATEWAY_URL", "http://sentinel-gateway:8080").rstrip("/")
        self.canary_url = (canary_url or os.environ.get("ARENA_CANARY_URL") or f"{default_gw}/whoami").strip()
        self.interval_s = max(0.05, float(interval_s))
        self.window_s = max(1.0, float(window_s))
        self.p95_target_ms = (
            float(p95_target_ms)
            if p95_target_ms is not None
            else load_p95_target_ms(config_path)
        )
        self._probe_fn = probe_fn
        self._client: Optional[httpx.AsyncClient] = None
        self._samples: deque[CanarySample] = deque(maxlen=240)
        self._attack_total: int = 0
        self._attack_ok: int = 0
        self._last_ts: Optional[float] = None
        self._last_latency_ms: float = 0.0
        self._last_p95_ms: float = 0.0
        self._last_availability_pct: float = 100.0
        self._last_recent_availability_pct: float = 100.0

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(2.0, connect=0.5))
        return self._client

    async def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()

    async def probe(self) -> tuple[bool, float]:
        """Run one normal canary request and return (ok, latency_ms)."""
        if self._probe_fn is not None:
            return await self._probe_fn()
        client = await self._get_client()
        t0 = time.perf_counter()
        try:
            resp = await client.get(self.canary_url)
            lat_ms = (time.perf_counter() - t0) * 1000.0
            ok = 200 <= resp.status_code < 400
            return ok, round(lat_ms, 2)
        except Exception:
            lat_ms = (time.perf_counter() - t0) * 1000.0
            return False, round(lat_ms, 2)

    def reset(self) -> None:
        self._samples.clear()
        self._attack_total = 0
        self._attack_ok = 0
        self._last_ts = None
        self._last_latency_ms = 0.0
        self._last_p95_ms = 0.0
        self._last_availability_pct = 100.0
        self._last_recent_availability_pct = 100.0

    def record_sample(
        self,
        ok: bool,
        latency_ms: float,
        *,
        now: float,
        during_attack: bool,
    ) -> dict[str, Any]:
        """Record a canary probe sample and recompute real-user p95 & availability."""
        prev_ts = self._last_ts
        dt_s = self.interval_s if prev_ts is None else min(max(0.0, now - prev_ts), self.interval_s * 2.0)
        self._last_ts = now
        self._last_latency_ms = round(max(0.0, float(latency_ms)), 2)

        sample = CanarySample(
            ts=now,
            ok=bool(ok),
            latency_ms=self._last_latency_ms,
            during_attack=bool(during_attack),
        )
        self._samples.append(sample)
        if during_attack:
            self._attack_total += 1
            if ok:
                self._attack_ok += 1

        cutoff = now - self.window_s
        window_samples = [s for s in self._samples if s.ts >= cutoff]
        if not window_samples:
            window_samples = [sample]

        self._last_p95_ms = compute_p95([s.latency_ms for s in window_samples])
        ok_count = sum(1 for s in window_samples if s.ok)
        self._last_recent_availability_pct = round((ok_count / len(window_samples)) * 100.0, 2)
        if self._attack_total > 0:
            self._last_availability_pct = round((self._attack_ok / self._attack_total) * 100.0, 2)
        else:
            self._last_availability_pct = self._last_recent_availability_pct

        return {
            "dt_s": dt_s,
            "p95_ms": self._last_p95_ms,
            "availability_pct": self._last_availability_pct,
            "recent_availability_pct": self._last_recent_availability_pct,
            "p95_above_target": self._last_p95_ms > self.p95_target_ms,
        }

    def snapshot(self) -> dict[str, Any]:
        return {
            "real_user_p95_ms": self._last_p95_ms,
            "p95_target_ms": self.p95_target_ms,
            "availability_pct": self._last_availability_pct,
            "recent_availability_pct": self._last_recent_availability_pct,
            "canary_samples": len(self._samples),
            "canary_during_attack_samples": self._attack_total,
            "canary_last_latency_ms": self._last_latency_ms,
        }
