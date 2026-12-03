"""SLA / SLO monitoring engine, error budget, burn rate, and violation tracking (P26)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from pathlib import Path
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)
_ctrl = str(Path(__file__).resolve().parent.parent)
if _ctrl not in sys.path:
    sys.path.insert(0, _ctrl)

from sentinel_common.config import get_sla_config  # noqa: E402

try:
    from app.sla_math import build_slo_entry, latency_window_stats, point_counts  # noqa: E402
    from app.sla_report import (  # noqa: E402
        build_incidents,
        build_report,
        detect_cause_mttd,
        render_report_markdown,
    )
except ImportError:
    from sla_math import build_slo_entry, latency_window_stats, point_counts  # type: ignore[no-redef]  # noqa: E402
    from sla_report import (  # type: ignore[no-redef]  # noqa: E402
        build_incidents,
        build_report,
        detect_cause_mttd,
        render_report_markdown,
    )

logger = logging.getLogger("sla_engine")


@dataclass
class SLAConfig:
    availability: float = 99.9
    p95_ms: float = 250.0
    p99_ms: float = 500.0
    window_s: int = 600
    penalty_per_violation_minute: float = 10.0


def load_sla_config(config_path: Optional[str | Path] = None) -> SLAConfig:
    """Load SLA targets, rolling window, and penalty rate from config.yaml."""
    try:
        raw = get_sla_config(config_path)
        return SLAConfig(
            availability=float(raw["availability"]),
            p95_ms=float(raw["p95_ms"]),
            p99_ms=float(raw["p99_ms"]),
            window_s=int(raw["window_s"]),
            penalty_per_violation_minute=float(raw["penalty_per_violation_minute"]),
        )
    except Exception as exc:
        logger.debug("Using default SLA config (%s)", exc)
        return SLAConfig()


class SLAEngine:
    """Evaluates rolling-window SLOs, error budgets, burn rates, events, and reports."""

    def __init__(
        self,
        metrics_collector: Any,
        event_bus: Any = None,
        event_adder: Optional[Callable[..., Dict[str, Any]]] = None,
        event_getter: Optional[Callable[[], List[Dict[str, Any]]]] = None,
        config: Optional[SLAConfig] = None,
    ) -> None:
        self.metrics_collector = metrics_collector
        self.event_bus = event_bus
        self.event_adder = event_adder
        self.event_getter = event_getter
        self.config = config or load_sla_config()

        self._slo_status: Dict[str, str] = {"availability": "ok", "p95": "ok", "p99": "ok"}
        self._slo_violated_since: Dict[str, Optional[float]] = {k: None for k in self._slo_status}
        self._slo_violation_s: Dict[str, float] = {k: 0.0 for k in self._slo_status}
        self._overall_violated_since: Optional[float] = None
        self._overall_violation_s: float = 0.0
        self._last_snapshot: Optional[Dict[str, Any]] = None

    def _get_events(self) -> List[Dict[str, Any]]:
        if self.event_getter is not None:
            return list(self.event_getter())
        if self.event_bus is not None and hasattr(self.event_bus, "store"):
            return list(self.event_bus.store.get_all())
        return []

    def _publish_event(self, event_type: str, severity: str, message: str, **data: Any) -> None:
        if self.event_adder is not None:
            self.event_adder(event_type=event_type, node=None, message=message, severity=severity, **data)
            return
        if self.event_bus is not None:
            now_iso = datetime.now(timezone.utc).isoformat()
            self.event_bus.publish({
                "id": f"evt_sla_{int(time.time() * 1000)}",
                "ts": now_iso,
                "time": now_iso,
                "type": event_type,
                "severity": severity,
                "node": None,
                "message": message,
                "data": dict(data),
                **data,
            })

    def _slice_metrics(self, seconds: float, now: float) -> Tuple[List[Dict[str, Any]], Dict[float, float]]:
        buf = getattr(self.metrics_collector, "history_buffer", [])
        cutoff = now - max(1.0, float(seconds))
        pts = [dict(p) for p in buf if cutoff < p.get("timestamp", 0.0) <= now + 0.01]
        buckets: Dict[float, float] = {}
        if hasattr(self.metrics_collector, "get_window_buckets"):
            buckets = self.metrics_collector.get_window_buckets(seconds, now=now)
        return pts, buckets

    def _record_transition(self, slo: str, entry: Dict[str, Any], now: float) -> None:
        prev, curr = self._slo_status[slo], entry["status"]
        if prev != "violated" and curr == "violated":
            self._slo_violated_since[slo] = now
            self._publish_event(
                "sla_violation",
                "critical",
                f"SLA violated for {slo}: {entry['current']}{entry['unit']} (target {entry['target']}{entry['unit']})",
                slo=slo,
                current=entry["current"],
                target=entry["target"],
                budget_remaining_pct=entry["budget_remaining_pct"],
                burn_rate=entry["burn_rate"],
                mttd_s=detect_cause_mttd(self._get_events(), now),
                evaluated_at=now,
            )
        elif prev == "violated" and curr != "violated":
            start = self._slo_violated_since[slo]
            dur = max(0.0, now - start) if start is not None else 0.0
            self._slo_violation_s[slo] += dur
            self._slo_violated_since[slo] = None
            self._publish_event(
                "sla_recovered",
                "info",
                f"SLA recovered for {slo}: {entry['current']}{entry['unit']} (status: {curr})",
                slo=slo,
                current=entry["current"],
                target=entry["target"],
                status=curr,
                duration_s=round(dur, 2),
                evaluated_at=now,
            )
        self._slo_status[slo] = curr
        active = max(0.0, now - self._slo_violated_since[slo]) if self._slo_violated_since[slo] is not None else 0.0
        entry["violation_minutes"] = round((self._slo_violation_s[slo] + active) / 60.0, 4)

    def evaluate(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Evaluate all SLOs over the rolling window and publish transition events."""
        ref = time.time() if now is None else float(now)
        cfg = self.config
        win_pts, win_buckets = self._slice_metrics(cfg.window_s, ref)
        rec_pts, rec_buckets = self._slice_metrics(min(60.0, float(cfg.window_s)), ref)

        total_req = sum(point_counts(p)[0] for p in win_pts)
        total_err = sum(point_counts(p)[1] for p in win_pts)
        rec_req = sum(point_counts(p)[0] for p in rec_pts)
        rec_err = sum(point_counts(p)[1] for p in rec_pts)

        avail_pct = round(((total_req - total_err) / total_req) * 100.0, 4) if total_req > 0 else 100.0
        avail_bad_frac = max(0.0, 1.0 - (cfg.availability / 100.0))
        p95_ms, p95_bad = latency_window_stats(win_pts, win_buckets, "p95", cfg.p95_ms, 0.95, 0.05)
        _, rec_p95_bad = latency_window_stats(rec_pts, rec_buckets, "p95", cfg.p95_ms, 0.95, 0.05)
        p99_ms, p99_bad = latency_window_stats(win_pts, win_buckets, "p99", cfg.p99_ms, 0.99, 0.01)
        _, rec_p99_bad = latency_window_stats(rec_pts, rec_buckets, "p99", cfg.p99_ms, 0.99, 0.01)

        slos = {
            "availability": build_slo_entry(
                avail_pct, cfg.availability, "%", total_req, total_err,
                rec_req, rec_err, avail_bad_frac, avail_pct < (cfg.availability - 1e-9),
            ),
            "p95": build_slo_entry(
                p95_ms, cfg.p95_ms, "ms", total_req, p95_bad,
                rec_req, rec_p95_bad, 0.05, p95_ms > (cfg.p95_ms + 1e-9),
            ),
            "p99": build_slo_entry(
                p99_ms, cfg.p99_ms, "ms", total_req, p99_bad,
                rec_req, rec_p99_bad, 0.01, p99_ms > (cfg.p99_ms + 1e-9),
            ),
        }
        for name, entry in slos.items():
            self._record_transition(name, entry, ref)

        statuses = [s["status"] for s in slos.values()]
        overall = "violated" if "violated" in statuses else ("warning" if "warning" in statuses else "ok")
        if overall == "violated" and self._overall_violated_since is None:
            self._overall_violated_since = ref
        elif overall != "violated" and self._overall_violated_since is not None:
            self._overall_violation_s += max(0.0, ref - self._overall_violated_since)
            self._overall_violated_since = None

        active_s = max(0.0, ref - self._overall_violated_since) if self._overall_violated_since is not None else 0.0
        total_viol_s = self._overall_violation_s + active_s
        self._last_snapshot = {
            "status": overall,
            "window_s": cfg.window_s,
            "total_requests": round(total_req, 2),
            "total_failures": round(total_err, 2),
            "violation_minutes": round(total_viol_s / 60.0, 4),
            "penalty": round((total_viol_s / 60.0) * cfg.penalty_per_violation_minute, 2),
            "penalty_per_violation_minute": cfg.penalty_per_violation_minute,
            "slos": slos,
            "updated_at": datetime.fromtimestamp(ref, tz=timezone.utc).isoformat(),
        }
        return self._last_snapshot

    def get_status(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Return current evaluated SLA snapshot."""
        return self.evaluate(now=now)

    def build_incidents(self, now: Optional[float] = None) -> Tuple[List[Dict[str, Any]], float, float]:
        """Return (incidents, avg_mttd_s, avg_mttr_s) derived from events."""
        ref = time.time() if now is None else float(now)
        return build_incidents(self._get_events(), ref)

    def get_report(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Generate structured JSON SLA report."""
        ref = time.time() if now is None else float(now)
        snap = self.evaluate(now=ref)
        return build_report(snap, self._get_events(), ref)

    def get_report_markdown(self, now: Optional[float] = None) -> str:
        """Render the SLA report in Markdown format."""
        return render_report_markdown(self.get_report(now=now))
