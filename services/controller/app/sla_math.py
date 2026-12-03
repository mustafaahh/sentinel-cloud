"""Pure rolling-window SLO math, latency thresholds, error budget, and burn rate (P26)."""

from __future__ import annotations

from pathlib import Path
import sys
from typing import Any, Dict, List, Tuple

_ctrl = str(Path(__file__).resolve().parent.parent)
if _ctrl not in sys.path:
    sys.path.insert(0, _ctrl)

try:
    from metrics_collector import compute_percentile  # noqa: E402
except ImportError:
    from app.metrics_collector import compute_percentile  # type: ignore[no-redef]  # noqa: E402


def point_counts(pt: Dict[str, Any]) -> Tuple[float, float]:
    """Return (requests, errors) from a metrics history sample."""
    if "requests" in pt:
        req = max(0.0, float(pt["requests"]))
        err = max(0.0, float(pt.get("errors", req * float(pt.get("error_rate", 0.0)))))
        return req, min(req, err)
    dt = max(0.0, float(pt.get("elapsed_s", 1.0)))
    req = max(0.0, float(pt.get("rps", 0.0)) * dt)
    err = req * min(1.0, max(0.0, float(pt.get("error_rate", 0.0))))
    return req, err


def count_within_threshold(buckets: Dict[float, float], total: float, threshold_s: float) -> float:
    """Estimate request count with latency <= threshold_s from cumulative buckets."""
    if total <= 0 or not buckets:
        return total
    if threshold_s in buckets:
        return min(total, max(0.0, float(buckets[threshold_s])))
    prev_le, prev_count = 0.0, 0.0
    for le in sorted(buckets.keys()):
        curr_count = float(buckets[le])
        if le >= threshold_s:
            if le == float("inf") or le <= prev_le:
                return min(total, max(0.0, prev_count))
            frac = (threshold_s - prev_le) / (le - prev_le)
            return min(total, max(0.0, prev_count + frac * (curr_count - prev_count)))
        prev_le, prev_count = le, curr_count
    return min(total, max(0.0, prev_count))


def latency_window_stats(
    points: List[Dict[str, Any]],
    buckets: Dict[float, float],
    key: str,
    target_ms: float,
    quantile: float,
    bad_frac: float,
) -> Tuple[float, float]:
    """Compute rolling window percentile (ms) and slow request count (> target_ms)."""
    if buckets:
        b_total = float(buckets.get(float("inf"), max(buckets.values(), default=0.0)))
        if b_total > 0:
            current_ms = round(compute_percentile(buckets, b_total, quantile) * 1000.0, 2)
            within = count_within_threshold(buckets, b_total, target_ms / 1000.0)
            return current_ms, max(0.0, b_total - within)
    weighted_sum, weight_total, bad_total = 0.0, 0.0, 0.0
    raw_vals: List[float] = []
    for pt in points:
        req, _ = point_counts(pt)
        val = float(pt.get(f"{key}_ms", pt.get(key, 0.0)))
        raw_vals.append(val)
        if req > 0:
            weighted_sum += val * req
            weight_total += req
            if val > target_ms:
                bad_total += req * min(1.0, bad_frac * (val / max(1e-6, target_ms)))
    if weight_total > 0:
        return round(weighted_sum / weight_total, 2), bad_total
    return (round(sum(raw_vals) / len(raw_vals), 2) if raw_vals else 0.0), 0.0


def build_slo_entry(
    current: float,
    target: float,
    unit: str,
    total_req: float,
    consumed: float,
    recent_req: float,
    recent_bad: float,
    allowed_bad_frac: float,
    violated: bool,
) -> Dict[str, Any]:
    """Build normalized SLO status dictionary with error budget and burn rate."""
    allowed = allowed_bad_frac * total_req
    if allowed <= 0:
        rem_pct = 100.0 if consumed <= 0 else 0.0
    else:
        rem_pct = round(max(0.0, min(100.0, ((allowed - consumed) / allowed) * 100.0)), 2)
    used_pct = round(max(0.0, min(100.0, 100.0 - rem_pct)), 2)
    recent_rate = (recent_bad / recent_req) if recent_req > 0 else 0.0
    if allowed_bad_frac <= 0:
        burn_rate = 0.0 if recent_rate <= 0 else 999.0
    else:
        burn_rate = round(recent_rate / allowed_bad_frac, 4)

    if total_req > 0 and violated:
        status = "violated"
    elif burn_rate > 2.0 or rem_pct < 25.0:
        status = "warning"
    else:
        status = "ok"

    return {
        "current": current,
        "target": target,
        "unit": unit,
        "budget_remaining_pct": rem_pct,
        "budget_used_pct": used_pct,
        "allowed_failures": round(allowed, 2),
        "consumed_failures": round(consumed, 2),
        "burn_rate": burn_rate,
        "status": status,
        "violation_minutes": 0.0,
    }
