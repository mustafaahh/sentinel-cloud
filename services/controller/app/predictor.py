"""Predictive autoscaling load forecaster for Sentinel Cloud (P13).

Tracks the last 60 seconds of RPS and CPU utilization.
Computes exponential moving average (EMA) and linear slope over the last 10 seconds.
Forecasts load horizon_s seconds ahead to predict future CPU and scale before spikes land.
"""

from collections import deque
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import math
import time
from typing import Any, Deque, Dict, List, Optional, Tuple


@dataclass
class MetricPoint:
    timestamp: float
    time_iso: str
    rps: float
    cpu: float
    ema_rps: float = 0.0
    slope_rps: float = 0.0
    forecast_rps: float = 0.0
    predicted_cpu: float = 0.0
    lower_rps: float = 0.0
    upper_rps: float = 0.0
    lower_cpu: float = 0.0
    upper_cpu: float = 0.0


class LoadPredictor:
    """Maintains 60-second history of RPS & CPU to forecast load horizon_s seconds ahead."""

    def __init__(
        self,
        horizon_s: int = 15,
        slope_window_s: int = 10,
        history_maxlen: int = 60,
        ema_alpha: float = 0.2,
    ):
        self.horizon_s = int(horizon_s)
        self.slope_window_s = int(slope_window_s)
        self.history_maxlen = int(history_maxlen)
        self.ema_alpha = float(ema_alpha)
        self.history: Deque[MetricPoint] = deque(maxlen=self.history_maxlen)
        self._current_ema_rps: Optional[float] = None
        self._current_ema_cpu: Optional[float] = None

    def reset(self) -> None:
        """Clears all historical points and EMA state."""
        self.history.clear()
        self._current_ema_rps = None
        self._current_ema_cpu = None

    def compute_ema(self, values: List[float], alpha: Optional[float] = None) -> float:
        """Calculates exponential moving average over a sequence of values."""
        if not values:
            return 0.0
        a = self.ema_alpha if alpha is None else float(alpha)
        ema = float(values[0])
        for val in values[1:]:
            ema = a * float(val) + (1.0 - a) * ema
        return round(ema, 2)

    def compute_slope(self, points: List[Tuple[float, float]]) -> float:
        """Calculates least squares linear slope (dy/dt) over points."""
        n = len(points)
        if n < 2:
            return 0.0

        t_vals = [p[0] for p in points]
        y_vals = [p[1] for p in points]

        # Use relative time to avoid floating point precision issues with epoch timestamps
        t0 = t_vals[0]
        rel_t = [t - t0 for t in t_vals]

        mean_t = sum(rel_t) / n
        mean_y = sum(y_vals) / n

        denom = sum((t - mean_t) ** 2 for t in rel_t)
        if denom <= 1e-9:
            return 0.0

        numer = sum((rel_t[i] - mean_t) * (y_vals[i] - mean_y) for i in range(n))
        return numer / denom

    def add_sample(
        self,
        rps: float,
        cpu: float,
        timestamp: Optional[float] = None,
        horizon_s: Optional[int] = None,
    ) -> MetricPoint:
        """Records a 1-second sample and computes the forecast."""
        now = time.time() if timestamp is None else float(timestamp)
        rps = max(0.0, float(rps))
        cpu = max(0.0, float(cpu))
        hz = self.horizon_s if horizon_s is None else int(horizon_s)

        # Update running EMA
        if self._current_ema_rps is None:
            self._current_ema_rps = rps
            self._current_ema_cpu = cpu
        else:
            self._current_ema_rps = self.ema_alpha * rps + (1.0 - self.ema_alpha) * self._current_ema_rps
            self._current_ema_cpu = self.ema_alpha * cpu + (1.0 - self.ema_alpha) * self._current_ema_cpu

        ema_rps = round(self._current_ema_rps, 2)

        # Collect points from the last slope_window_s
        recent_points = [(p.timestamp, p.rps) for p in self.history if (now - p.timestamp) <= self.slope_window_s]
        recent_points.append((now, rps))

        slope = self.compute_slope(recent_points)
        slope_round = round(slope, 3)

        # Forecast RPS horizon_s seconds ahead
        forecast_rps = max(0.0, round(rps + slope * hz, 2))

        # Predicted CPU = current CPU * (forecast_rps / current_rps)
        if rps > 0.05:
            pred_cpu = cpu * (forecast_rps / rps)
        elif forecast_rps > 0.05 and rps <= 0.05:
            # If load jumps from zero, estimate from slope
            recent_cpu = [(p.timestamp, p.cpu) for p in self.history if (now - p.timestamp) <= self.slope_window_s]
            recent_cpu.append((now, cpu))
            slope_c = self.compute_slope(recent_cpu)
            pred_cpu = max(cpu, cpu + slope_c * hz)
        else:
            pred_cpu = cpu

        predicted_cpu = max(0.0, round(pred_cpu, 2))

        # Confidence bounds (lower/upper) from recent RPS/CPU dispersion & slope horizon
        recent_rps_vals = [p.rps for p in list(self.history)[-10:]] + [rps]
        rps_mean = sum(recent_rps_vals) / len(recent_rps_vals)
        rps_std = math.sqrt(sum((v - rps_mean) ** 2 for v in recent_rps_vals) / len(recent_rps_vals))
        rps_margin = max(2.0 if forecast_rps > 0 or rps > 0 else 0.0, rps_std * 1.5 + abs(slope) * hz * 0.15)
        lower_rps = max(0.0, round(forecast_rps - rps_margin, 2))
        upper_rps = round(forecast_rps + rps_margin, 2)

        recent_cpu_vals = [p.cpu for p in list(self.history)[-10:]] + [cpu]
        cpu_mean = sum(recent_cpu_vals) / len(recent_cpu_vals)
        cpu_std = math.sqrt(sum((v - cpu_mean) ** 2 for v in recent_cpu_vals) / len(recent_cpu_vals))
        cpu_margin = max(2.5 if predicted_cpu > 0 or cpu > 0 else 0.0, cpu_std * 1.5 + abs(predicted_cpu - cpu) * 0.25)
        lower_cpu = max(0.0, round(predicted_cpu - cpu_margin, 2))
        upper_cpu = round(predicted_cpu + cpu_margin, 2)

        point = MetricPoint(
            timestamp=round(now, 2),
            time_iso=datetime.now(timezone.utc).isoformat(),
            rps=round(rps, 2),
            cpu=round(cpu, 2),
            ema_rps=ema_rps,
            slope_rps=slope_round,
            forecast_rps=forecast_rps,
            predicted_cpu=predicted_cpu,
            lower_rps=lower_rps,
            upper_rps=upper_rps,
            lower_cpu=lower_cpu,
            upper_cpu=upper_cpu,
        )
        self.history.append(point)
        return point

    def forecast(self, horizon_s: Optional[int] = None) -> Dict[str, Any]:
        """Returns the latest forecast metrics."""
        hz = self.horizon_s if horizon_s is None else int(horizon_s)
        if not self.history:
            return {
                "current_rps": 0.0,
                "current_cpu": 0.0,
                "forecast_rps": 0.0,
                "predicted_cpu": 0.0,
                "lower_rps": 0.0,
                "upper_rps": 0.0,
                "lower_cpu": 0.0,
                "upper_cpu": 0.0,
                "slope_rps": 0.0,
                "ema_rps": 0.0,
                "horizon_s": hz,
            }

        latest = self.history[-1]
        return {
            "current_rps": latest.rps,
            "current_cpu": latest.cpu,
            "forecast_rps": latest.forecast_rps,
            "predicted_cpu": latest.predicted_cpu,
            "lower_rps": latest.lower_rps,
            "upper_rps": latest.upper_rps,
            "lower_cpu": latest.lower_cpu,
            "upper_cpu": latest.upper_cpu,
            "slope_rps": latest.slope_rps,
            "ema_rps": latest.ema_rps,
            "horizon_s": hz,
            "timestamp": latest.timestamp,
        }

    def get_history(self, limit: int = 60) -> List[Dict[str, Any]]:
        """Returns the history of actual and forecast values as dicts."""
        items = list(self.history)[-limit:]
        res = []
        for pt in items:
            d = asdict(pt)
            d["actual_rps"] = pt.rps
            d["actual_cpu"] = pt.cpu
            d["lower"] = pt.lower_cpu
            d["upper"] = pt.upper_cpu
            d["slope"] = pt.slope_rps
            d["horizon_s"] = self.horizon_s
            res.append(d)
        return res


# Default singleton instance
predictor = LoadPredictor()
