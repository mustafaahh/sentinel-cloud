"""Unit tests for Autoscaler (P11).

Tests scaling up, scaling down, gentle scale-down, min/max limits,
cooldown periods, and recovery locking with fake metrics.
"""

import asyncio
from pathlib import Path
import pytest
import sys
import time
from typing import Any, Dict, List

# Ensure services/controller is in sys.path
repo_root = Path(__file__).resolve().parents[2]
controller_dir = str(repo_root / "services" / "controller")
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from app.autoscaler import Autoscaler, AutoscalerConfig


class FakeEventBus:
    def __init__(self):
        self.events: List[Dict[str, Any]] = []

    def publish(self, event: Dict[str, Any]):
        self.events.append(event)


def test_scale_up_basic():
    """Average CPU > 75% for 5s adds 1 node."""
    bus = FakeEventBus()
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        up_window_s=5,
        down_window_s=30,
        cooldown_s=20,
        min_replicas=2,
        max_replicas=8,
        desired_replicas=3,
    )
    scaled_up_targets = []

    async def fake_scale_up(target):
        scaled_up_targets.append(target)

    scaler = Autoscaler(
        config=config,
        event_bus=bus,
        scale_up_handler=fake_scale_up,
    )

    t = 1000.0
    # 4 ticks at 80% CPU -> should not trigger yet
    for _ in range(4):
        res = scaler.eval_step(avg_cpu=80.0, now=t)
        assert res["action"] == "none"
        assert res["up_count"] > 0
        t += 1.0

    # 5th tick at 80% CPU -> triggers scale up by 1 (3 -> 4)
    res = scaler.eval_step(avg_cpu=80.0, now=t)
    assert res["action"] == "scale_up"
    assert res["target"] == 4
    assert res["delta"] == 1


def test_scale_up_above_90_adds_2_nodes():
    """Average CPU >= 90% for 5s adds 2 nodes."""
    bus = FakeEventBus()
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        up_window_s=5,
        down_window_s=30,
        cooldown_s=20,
        min_replicas=2,
        max_replicas=8,
        desired_replicas=3,
    )
    scaled_up_targets = []

    async def fake_scale_up(target):
        scaled_up_targets.append(target)

    scaler = Autoscaler(
        config=config,
        event_bus=bus,
        scale_up_handler=fake_scale_up,
    )

    t = 1000.0
    for _ in range(4):
        res = scaler.eval_step(avg_cpu=95.0, now=t)
        assert res["action"] == "none"
        t += 1.0

    # 5th tick at 95% CPU -> triggers scale up by 2 (3 -> 5)
    res = scaler.eval_step(avg_cpu=95.0, now=t)
    assert res["action"] == "scale_up"
    assert res["target"] == 5
    assert res["delta"] == 2


def test_scale_down_basic():
    """Average CPU < 35% for 30s removes 1 node."""
    bus = FakeEventBus()
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        up_window_s=5,
        down_window_s=30,
        cooldown_s=20,
        min_replicas=2,
        max_replicas=8,
        desired_replicas=5,
    )
    scaler = Autoscaler(config=config, event_bus=bus)

    t = 1000.0
    for _ in range(29):
        res = scaler.eval_step(avg_cpu=20.0, now=t)
        assert res["action"] == "none"
        t += 1.0

    # 30th tick at 20% CPU -> triggers scale down by 1 (5 -> 4)
    res = scaler.eval_step(avg_cpu=20.0, now=t)
    assert res["action"] == "scale_down"
    assert res["target"] == 4
    assert res["delta"] == -1


def test_respects_cluster_max():
    """Autoscaler clamps to max_replicas."""
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        up_window_s=2,
        min_replicas=2,
        max_replicas=5,
        desired_replicas=4,
    )
    scaler = Autoscaler(config=config)

    t = 1000.0
    scaler.eval_step(avg_cpu=95.0, now=t)
    # 4 + 2 = 6, but max is 5 -> target clamped to 5
    res = scaler.eval_step(avg_cpu=95.0, now=t + 1.0)
    assert res["action"] == "scale_up"
    assert res["target"] == 5

    # If already at max, action is none
    scaler.desired_replicas = 5
    scaler.eval_step(avg_cpu=95.0, now=t + 50.0)
    res2 = scaler.eval_step(avg_cpu=95.0, now=t + 51.0)
    assert res2["action"] == "none"
    assert res2["reason"] == "already_at_max"


def test_respects_cluster_min():
    """Autoscaler does not scale below min_replicas."""
    config = AutoscalerConfig(
        scale_down_cpu=35.0,
        down_window_s=2,
        min_replicas=2,
        max_replicas=8,
        desired_replicas=2,
    )
    scaler = Autoscaler(config=config)

    t = 1000.0
    scaler.eval_step(avg_cpu=10.0, now=t)
    res = scaler.eval_step(avg_cpu=10.0, now=t + 1.0)
    assert res["action"] == "none"
    assert res["reason"] == "already_at_min"


def test_respects_cooldown():
    """Autoscaler ignores triggers during cooldown_s."""
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        up_window_s=2,
        cooldown_s=20,
        desired_replicas=3,
        max_replicas=8,
    )
    scaler = Autoscaler(config=config)
    scaler.last_action_time = 1000.0

    # At t=1010 (10s elapsed, 10s cooldown remaining), metrics stay high
    scaler.eval_step(avg_cpu=85.0, now=1010.0)
    res = scaler.eval_step(avg_cpu=85.0, now=1011.0)
    assert res["action"] == "none"
    assert res["reason"] == "cooldown"
    assert res["remaining_s"] > 0

    # At t=1021 (cooldown expired), window starts counting
    res1 = scaler.eval_step(avg_cpu=85.0, now=1021.0)
    assert res1["action"] == "none"
    res2 = scaler.eval_step(avg_cpu=85.0, now=1022.0)
    assert res2["action"] == "scale_up"
    assert res2["target"] == 4


def test_do_nothing_while_recovery_in_progress():
    """Autoscaler does nothing if is_recovering returns True."""
    recovering = True
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        up_window_s=1,
    )
    scaler = Autoscaler(
        config=config,
        is_recovering=lambda: recovering,
    )

    res = scaler.eval_step(avg_cpu=99.0, now=1000.0)
    assert res["action"] == "none"
    assert res["reason"] == "recovery_in_progress"

    recovering = False
    res2 = scaler.eval_step(avg_cpu=99.0, now=1001.0)
    assert res2["action"] == "scale_up"


def test_window_resets_on_metric_dip():
    """If CPU dips below scale_up_cpu, up_counter resets to 0."""
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        up_window_s=3,
    )
    scaler = Autoscaler(config=config)

    scaler.eval_step(avg_cpu=80.0, now=1000.0)
    scaler.eval_step(avg_cpu=80.0, now=1001.0)
    assert scaler.up_counter == 2

    # Metric dips
    scaler.eval_step(avg_cpu=70.0, now=1002.0)
    assert scaler.up_counter == 0

    # Another high tick starts counter from 1
    scaler.eval_step(avg_cpu=80.0, now=1003.0)
    assert scaler.up_counter == 1


def test_config_update_and_validation():
    """Tests runtime config updating and validation rules."""
    config = AutoscalerConfig()
    scaler = Autoscaler(config=config)

    # Valid update
    scaler.update_config({
        "scale_up_cpu": 80.0,
        "scale_down_cpu": 40.0,
        "up_window_s": 10,
        "mode": "predictive",
        "min": 2,
        "max": 6,
    })
    assert scaler.config.scale_up_cpu == 80.0
    assert scaler.config.scale_down_cpu == 40.0
    assert scaler.config.up_window_s == 10
    assert scaler.config.mode == "predictive"
    assert scaler.config.min_replicas == 2
    assert scaler.config.max_replicas == 6

    # Invalid mode
    with pytest.raises(ValueError):
        scaler.update_config({"mode": "invalid_mode"})

    # Invalid thresholds: scale_up <= scale_down
    with pytest.raises(ValueError):
        scaler.update_config({"scale_up_cpu": 30.0, "scale_down_cpu": 40.0})

    # Invalid windows
    with pytest.raises(ValueError):
        scaler.update_config({"up_window_s": 0})

    # Invalid min/max
    with pytest.raises(ValueError):
        scaler.update_config({"min_replicas": 5, "max_replicas": 3})


def test_async_tick_execution_and_events():
    """Tests the full tick() method with event emission and handler invocation."""
    bus = FakeEventBus()
    config = AutoscalerConfig(
        scale_up_cpu=75.0,
        up_window_s=1,
        desired_replicas=3,
    )
    scaled = []

    async def mock_handler(target):
        scaled.append(target)

    scaler = Autoscaler(
        config=config,
        metrics_getter=lambda: {"cpu_percent": 88.0},
        event_bus=bus,
        scale_up_handler=mock_handler,
    )

    # Run tick
    res = asyncio.run(scaler.tick(now=1000.0))
    assert res["action"] == "scale_up"
    assert res["before"] == 3
    assert res["after"] == 4
    assert scaled == [4]
    assert scaler.desired_replicas == 4

    # Verify event format in bus
    assert len(bus.events) == 1
    evt = bus.events[0]
    assert evt["type"] == "scale_up"
    assert evt["severity"] == "info"
    assert evt["data"]["before"] == 3
    assert evt["data"]["after"] == 4
    assert evt["data"]["avg_cpu"] == 88.0
    assert "reason" in evt["data"]
