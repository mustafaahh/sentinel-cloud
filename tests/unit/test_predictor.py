"""Unit tests for Sentinel Cloud Load Predictor (P13).

Verifies:
- Rising load gives a forecast above the current value.
- Flat load gives approximately the same value as current load.
- Falling load gives a forecast below the current value.
- Division by zero safety when RPS is 0.
- History buffer maintains last 60 seconds.
- Predictive autoscaler scales up early when predicted CPU > scale_up_cpu.
"""

from pathlib import Path
import sys
import pytest

# Ensure services/controller is in sys.path
controller_dir = str(Path(__file__).resolve().parent.parent.parent / "services" / "controller")
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from app.predictor import LoadPredictor
from app.autoscaler import Autoscaler, AutoscalerConfig


def test_rising_load_forecast_above_current():
    predictor = LoadPredictor(horizon_s=15, slope_window_s=10)

    # Feed rising load over 15 seconds: RPS goes 10, 20, 30 ...
    t = 1000.0
    for i in range(15):
        rps = 10.0 + i * 5.0  # +5 rps each second
        cpu = 20.0 + i * 2.0  # +2% cpu each second
        predictor.add_sample(rps=rps, cpu=cpu, timestamp=t + i)

    fc = predictor.forecast()
    current_rps = fc["current_rps"]
    forecast_rps = fc["forecast_rps"]
    current_cpu = fc["current_cpu"]
    predicted_cpu = fc["predicted_cpu"]

    assert forecast_rps > current_rps, (
        f"Rising load forecast ({forecast_rps}) should be above current ({current_rps})"
    )
    assert predicted_cpu > current_cpu, (
        f"Rising load predicted CPU ({predicted_cpu}) should be above current CPU ({current_cpu})"
    )
    assert fc["slope_rps"] > 0, "Rising load slope must be positive"


def test_flat_load_forecast_about_same():
    predictor = LoadPredictor(horizon_s=15, slope_window_s=10)

    # Feed steady load of 50 RPS and 35% CPU for 15 seconds
    t = 1000.0
    for i in range(15):
        predictor.add_sample(rps=50.0, cpu=35.0, timestamp=t + i)

    fc = predictor.forecast()
    current_rps = fc["current_rps"]
    forecast_rps = fc["forecast_rps"]
    current_cpu = fc["current_cpu"]
    predicted_cpu = fc["predicted_cpu"]

    # Flat load slope should be approximately zero
    assert abs(fc["slope_rps"]) < 0.05
    assert abs(forecast_rps - current_rps) < 0.5, (
        f"Flat load forecast ({forecast_rps}) should be about same as current ({current_rps})"
    )
    assert abs(predicted_cpu - current_cpu) < 0.5, (
        f"Flat load predicted CPU ({predicted_cpu}) should be about same as current ({current_cpu})"
    )


def test_falling_load_forecast_below_current():
    predictor = LoadPredictor(horizon_s=15, slope_window_s=10)

    # Feed falling load: 100, 95, 90, ...
    t = 1000.0
    for i in range(15):
        rps = 100.0 - i * 5.0
        cpu = 60.0 - i * 2.0
        predictor.add_sample(rps=rps, cpu=cpu, timestamp=t + i)

    fc = predictor.forecast()
    assert fc["forecast_rps"] < fc["current_rps"]
    assert fc["slope_rps"] < 0


def test_division_by_zero_safety():
    predictor = LoadPredictor(horizon_s=15)

    # Zero RPS and Zero CPU
    t = 1000.0
    for i in range(5):
        pt = predictor.add_sample(rps=0.0, cpu=0.0, timestamp=t + i)
        assert pt.predicted_cpu == 0.0
        assert pt.forecast_rps == 0.0

    # Sudden jump from 0
    pt2 = predictor.add_sample(rps=0.0, cpu=10.0, timestamp=t + 6)
    assert pt2.predicted_cpu >= 0.0


def test_history_buffer_maxlen():
    predictor = LoadPredictor(history_maxlen=60)
    t = 1000.0
    for i in range(80):
        predictor.add_sample(rps=float(i), cpu=20.0, timestamp=t + i)

    history = predictor.get_history()
    assert len(history) == 60
    # First item in history should be sample 20
    assert history[0]["rps"] == 20.0
    assert history[-1]["rps"] == 79.0


def test_ema_smoothing():
    predictor = LoadPredictor()
    values = [10.0, 10.0, 50.0]
    ema = predictor.compute_ema(values, alpha=0.2)
    # EMA = 0.2*50 + 0.8*10 = 10 + 8 = 18.0
    assert abs(ema - 18.0) < 0.1


def test_predictive_mode_scales_up_before_current_cpu_spikes():
    pred = LoadPredictor(horizon_s=15, slope_window_s=10)
    cfg = AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        mode="predictive",
        up_window_s=5,
        cooldown_s=10,
        min_replicas=3,
        max_replicas=8,
        desired_replicas=3,
    )
    scaler = Autoscaler(config=cfg, predictor=pred)

    t = 1000.0
    decision = None
    # Simulate a load ramp from 20 RPS to 100 RPS over 5 seconds.
    # Current CPU is only 30% -> 45% (well below 75% scale_up_cpu threshold!)
    for i in range(5):
        current_rps = 20.0 + i * 20.0  # 20, 40, 60, 80, 100
        current_cpu = 30.0 + i * 4.0   # 30%, 34%, 38%, 42%, 46% (BELOW 75%)
        decision = scaler.eval_step(avg_cpu=current_cpu, now=t + i, current_rps=current_rps)

    # In predictive mode, the forecast 15s ahead predicts CPU will exceed 75%
    # and triggers scale_up EVEN THOUGH current CPU (46%) is well below 75%!
    assert decision is not None
    assert decision["action"] == "scale_up", f"Expected scale_up, got: {decision}"
    assert decision["target"] > 3
    assert "Predicted CPU" in decision["reason"]


def test_predictive_mode_scale_down_same_as_reactive():
    pred = LoadPredictor(horizon_s=15)
    cfg = AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        down_window_s=5,
        mode="predictive",
        cooldown_s=10,
        min_replicas=3,
        max_replicas=8,
        desired_replicas=5,
    )
    scaler = Autoscaler(config=cfg, predictor=pred)

    t = 1000.0
    # Feed low CPU (< 35%) for down_window_s (5 ticks)
    for i in range(5):
        decision = scaler.eval_step(avg_cpu=20.0, now=t + i, current_rps=10.0)

    assert decision["action"] == "scale_down"
    assert decision["target"] == 4
