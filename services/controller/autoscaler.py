"""Autoscaler for Sentinel Cloud API servers (P11).

Evaluates average CPU utilization across healthy API nodes,
automatically adds and removes nodes based on configured thresholds and windows,
performs gentle scale-down (draining -> unregister upstream -> wait -> remove),
and respects cooldown, min/max cluster limits, and ongoing node recoveries.
"""

import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import logging
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

try:
    from app.scheduler.placement import choose_zone
except ImportError:
    try:
        from scheduler.placement import choose_zone
    except ImportError:
        from .app.scheduler.placement import choose_zone

try:
    from app.predictor import LoadPredictor, predictor as default_predictor
except ImportError:
    try:
        from predictor import LoadPredictor, predictor as default_predictor
    except ImportError:
        from .app.predictor import LoadPredictor, predictor as default_predictor
import uuid

logger = logging.getLogger("autoscaler")


@dataclass
class AutoscalerConfig:
    scale_up_cpu: float = 75.0
    scale_down_cpu: float = 35.0
    up_window_s: int = 5
    down_window_s: int = 30
    cooldown_s: int = 20
    mode: str = "reactive"
    min_replicas: int = 3
    max_replicas: int = 8
    desired_replicas: int = 3
    placement: str = "spread"
    max_nodes_per_zone: int = 4
    horizon_s: int = 15
    slope_window_s: int = 10

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def update(self, data: Dict[str, Any]) -> None:
        scale_up = data.get("scale_up_cpu", self.scale_up_cpu)
        scale_down = data.get("scale_down_cpu", self.scale_down_cpu)
        up_w = data.get("up_window_s", self.up_window_s)
        down_w = data.get("down_window_s", self.down_window_s)
        cool = data.get("cooldown_s", self.cooldown_s)
        mode = data.get("mode", self.mode)
        min_r = data.get("min_replicas", data.get("min", self.min_replicas))
        max_r = data.get("max_replicas", data.get("max", self.max_replicas))
        placement = data.get("placement", self.placement)
        max_nz = data.get("max_nodes_per_zone", self.max_nodes_per_zone)
        horizon = data.get("horizon_s", self.horizon_s)
        slope_w = data.get("slope_window_s", self.slope_window_s)

        try:
            scale_up = float(scale_up)
            scale_down = float(scale_down)
            up_w = int(up_w)
            down_w = int(down_w)
            cool = int(cool)
            min_r = int(min_r)
            max_r = int(max_r)
        except (ValueError, TypeError) as err:
            raise ValueError(f"Invalid numeric value in autoscale config: {err}")

        if str(mode) not in ("reactive", "predictive"):
            raise ValueError("mode must be 'reactive' or 'predictive'")
        if scale_down < 0 or scale_up <= scale_down:
            raise ValueError("scale_up_cpu must be greater than scale_down_cpu and >= 0")
        if up_w <= 0 or down_w <= 0:
            raise ValueError("up_window_s and down_window_s must be > 0")
        if cool < 0:
            raise ValueError("cooldown_s must be >= 0")
        if min_r < 1 or max_r < min_r:
            raise ValueError("min_replicas must be >= 1 and max_replicas >= min_replicas")

        self.scale_up_cpu = scale_up
        self.scale_down_cpu = scale_down
        self.up_window_s = up_w
        self.down_window_s = down_w
        self.cooldown_s = cool
        self.mode = str(mode)
        self.min_replicas = min_r
        self.max_replicas = max_r
        if str(placement).lower() in ("binpack", "bin_pack", "bin-pack", "bin_packing"):
            self.placement = "binpack"
        else:
            self.placement = "spread"
        try:
            self.max_nodes_per_zone = int(max_nz)
        except (ValueError, TypeError):
            pass
        try:
            self.horizon_s = int(horizon)
        except (ValueError, TypeError):
            pass
        try:
            self.slope_window_s = int(slope_w)
        except (ValueError, TypeError):
            pass

        if "desired_replicas" in data:
            des = int(data["desired_replicas"])
            if des < self.min_replicas or des > self.max_replicas:
                raise ValueError("desired_replicas must be between min_replicas and max_replicas")
            self.desired_replicas = des


class Autoscaler:
    """Manages reactive / predictive autoscaling of API nodes."""

    def __init__(
        self,
        config: Optional[AutoscalerConfig] = None,
        metrics_getter: Optional[Callable[[], Any]] = None,
        node_getter: Optional[Callable[[], Dict[str, Any]]] = None,
        event_bus: Optional[Any] = None,
        scale_up_handler: Optional[Callable[[int], Awaitable[None]]] = None,
        scale_down_handler: Optional[Callable[[int], Awaitable[None]]] = None,
        is_recovering: Optional[Callable[[], bool]] = None,
        predictor: Optional[Any] = None,
    ):
        self.config = config or AutoscalerConfig()
        self.metrics_getter = metrics_getter
        self.node_getter = node_getter
        self.event_bus = event_bus
        self.scale_up_handler = scale_up_handler
        self.scale_down_handler = scale_down_handler
        self.is_recovering = is_recovering
        self.predictor = predictor or default_predictor

        self.desired_replicas: int = self.config.desired_replicas
        self.last_action_time: float = 0.0
        self.up_counter: int = 0
        self.down_counter: int = 0
        self.window_cpus: list[float] = []
        self.is_scaling: bool = False
        self._lock = asyncio.Lock()

    def choose_zone_for_scale_up(self, nodes: Any, node_cpus: Optional[Dict[str, float]] = None) -> str:
        """Chooses zone for new nodes using configured placement strategy."""
        return choose_zone(
            strategy=self.config.placement,
            nodes=nodes,
            max_nodes_per_zone=self.config.max_nodes_per_zone,
            node_cpus=node_cpus,
        )

    def get_avg_cpu(self) -> float:
        """Retrieves the current average CPU of healthy API nodes."""
        cpu, _ = self.get_metrics_sample()
        return cpu

    def get_metrics_sample(self) -> Tuple[float, float]:
        """Retrieves current average CPU and current RPS of healthy API nodes."""
        if not self.metrics_getter:
            return 0.0, 0.0
        try:
            res = self.metrics_getter()
            if isinstance(res, (int, float)):
                return float(res), 0.0
            elif isinstance(res, dict):
                cpu = float(res.get("cpu_percent", res.get("cpu", 0.0)))
                rps = float(res.get("rps", 0.0))
                return cpu, rps
            return 0.0, 0.0
        except Exception as e:
            logger.debug("Failed to get metrics: %s", e)
            return 0.0, 0.0

    def update_config(self, data: Dict[str, Any]) -> None:
        """Updates configuration and synchronizes desired_replicas."""
        self.config.update(data)
        if hasattr(self, "predictor") and self.predictor is not None:
            self.predictor.horizon_s = self.config.horizon_s
            self.predictor.slope_window_s = self.config.slope_window_s
            if data.get("reset"):
                self.predictor.reset()
        if "desired_replicas" in data:
            self.desired_replicas = self.config.desired_replicas
        else:
            self.desired_replicas = max(
                self.config.min_replicas,
                min(self.config.max_replicas, self.desired_replicas),
            )
            self.config.desired_replicas = self.desired_replicas

        if data.get("reset") or "mode" in data:
            self.up_counter = 0
            self.down_counter = 0
            self.last_action_time = 0.0
            self.window_cpus.clear()

    def eval_step(
        self,
        avg_cpu: float,
        now: float,
        current_rps: float = 0.0,
    ) -> Dict[str, Any]:
        """Evaluates thresholds against CPU metric and elapsed time.

        Returns a decision dictionary.
        """
        # Always update predictor history first so samples are never missed
        pred_point = None
        if hasattr(self, "predictor") and self.predictor is not None:
            pred_point = self.predictor.add_sample(
                rps=current_rps,
                cpu=avg_cpu,
                timestamp=now,
                horizon_s=self.config.horizon_s,
            )

        # 1. Do nothing while recovery is in progress
        if self.is_recovering and self.is_recovering():
            return {"action": "none", "reason": "recovery_in_progress"}

        # 2. Do nothing while an action is currently scaling
        if self.is_scaling:
            return {"action": "none", "reason": "scaling_in_progress"}

        # 3. Check cooldown
        if (now - self.last_action_time) < self.config.cooldown_s:
            self.up_counter = 0
            self.down_counter = 0
            return {
                "action": "none",
                "reason": "cooldown",
                "remaining_s": round(self.config.cooldown_s - (now - self.last_action_time), 2),
            }

        # 4. Check mode
        if self.config.mode == "predictive":
            pred_cpu = pred_point.predicted_cpu if pred_point else avg_cpu
            fc_rps = pred_point.forecast_rps if pred_point else current_rps

            # Scale up when predicted CPU is above scale_up_cpu, even if current CPU is not
            if pred_cpu > self.config.scale_up_cpu:
                is_above_90 = (avg_cpu >= 90.0)
                delta = 2 if is_above_90 else 1
                target = min(self.config.max_replicas, self.desired_replicas + delta)
                self.up_counter = 0
                self.down_counter = 0
                self.window_cpus.clear()
                if target > self.desired_replicas:
                    return {
                        "action": "scale_up",
                        "target": target,
                        "delta": delta,
                        "avg_cpu": avg_cpu,
                        "predicted_cpu": pred_cpu,
                        "forecast_rps": fc_rps,
                        "reason": f"Predicted CPU {pred_cpu}% > {self.config.scale_up_cpu}% (forecast RPS {fc_rps}, current {avg_cpu}%)",
                    }
                else:
                    return {"action": "none", "reason": "already_at_max"}

            # Scale-down rules stay the same as reactive
            if avg_cpu < self.config.scale_down_cpu:
                self.down_counter += 1
                self.up_counter = 0
                if self.down_counter >= self.config.down_window_s:
                    target = max(self.config.min_replicas, self.desired_replicas - 1)
                    self.up_counter = 0
                    self.down_counter = 0
                    if target < self.desired_replicas:
                        return {
                            "action": "scale_down",
                            "target": target,
                            "delta": -1,
                            "avg_cpu": avg_cpu,
                            "reason": f"Average CPU {avg_cpu}% < {self.config.scale_down_cpu}% for {self.config.down_window_s}s",
                        }
                    else:
                        return {"action": "none", "reason": "already_at_min"}
            else:
                self.down_counter = 0
                self.up_counter = 0

            return {
                "action": "none",
                "reason": "monitoring_predictive",
                "predicted_cpu": pred_cpu,
                "forecast_rps": fc_rps,
                "avg_cpu": avg_cpu,
            }

        # 5. Reactive mode: Evaluate CPU against thresholds
        if avg_cpu > self.config.scale_up_cpu:
            self.up_counter += 1
            self.down_counter = 0
            self.window_cpus.append(avg_cpu)
        elif avg_cpu < self.config.scale_down_cpu:
            self.down_counter += 1
            self.up_counter = 0
            self.window_cpus.clear()
        else:
            self.up_counter = 0
            self.down_counter = 0
            self.window_cpus.clear()

        # 6. Check scale UP
        if self.up_counter >= self.config.up_window_s:
            is_above_90 = (avg_cpu >= 90.0) or (len(self.window_cpus) > 0 and max(self.window_cpus) >= 90.0)
            delta = 2 if is_above_90 else 1
            target = min(self.config.max_replicas, self.desired_replicas + delta)
            self.up_counter = 0
            self.down_counter = 0
            self.window_cpus.clear()
            if target > self.desired_replicas:
                return {
                    "action": "scale_up",
                    "target": target,
                    "delta": delta,
                    "avg_cpu": avg_cpu,
                    "reason": f"Average CPU {avg_cpu}% > {self.config.scale_up_cpu}% for {self.config.up_window_s}s",
                }
            else:
                return {"action": "none", "reason": "already_at_max"}

        # 7. Check scale DOWN
        if self.down_counter >= self.config.down_window_s:
            target = max(self.config.min_replicas, self.desired_replicas - 1)
            self.up_counter = 0
            self.down_counter = 0
            if target < self.desired_replicas:
                return {
                    "action": "scale_down",
                    "target": target,
                    "delta": -1,
                    "avg_cpu": avg_cpu,
                    "reason": f"Average CPU {avg_cpu}% < {self.config.scale_down_cpu}% for {self.config.down_window_s}s",
                }
            else:
                return {"action": "none", "reason": "already_at_min"}

        return {
            "action": "none",
            "reason": "monitoring",
            "up_count": self.up_counter,
            "down_count": self.down_counter,
            "avg_cpu": avg_cpu,
        }

    async def tick(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Runs a 1-second evaluation tick."""
        async with self._lock:
            if now is None:
                import time
                now = time.time()

            avg_cpu, current_rps = self.get_metrics_sample()
            decision = self.eval_step(avg_cpu, now, current_rps=current_rps)
            action = decision.get("action")

            if action == "scale_up":
                return await self._execute_scale_up(
                    target=decision["target"],
                    avg_cpu=avg_cpu,
                    now=now,
                    reason=decision["reason"],
                )
            elif action == "scale_down":
                return await self._execute_scale_down(
                    target=decision["target"],
                    avg_cpu=avg_cpu,
                    now=now,
                    reason=decision["reason"],
                )

            return decision

    async def _execute_scale_up(
        self,
        target: int,
        avg_cpu: float,
        now: float,
        reason: str,
    ) -> Dict[str, Any]:
        before = self.desired_replicas
        after = target
        self.desired_replicas = after
        self.config.desired_replicas = after
        self.last_action_time = now
        self.is_scaling = True

        self._emit_event(
            event_type="scale_up",
            message=f"Scaled up from {before} to {after} nodes (avg CPU {avg_cpu}%)",
            reason=reason,
            before=before,
            after=after,
            avg_cpu=avg_cpu,
        )

        try:
            if self.scale_up_handler:
                await self.scale_up_handler(after)
        finally:
            self.is_scaling = False

        return {
            "action": "scale_up",
            "before": before,
            "after": after,
            "avg_cpu": avg_cpu,
            "reason": reason,
        }

    async def _execute_scale_down(
        self,
        target: int,
        avg_cpu: float,
        now: float,
        reason: str,
    ) -> Dict[str, Any]:
        before = self.desired_replicas
        after = target
        self.desired_replicas = after
        self.config.desired_replicas = after
        self.last_action_time = now
        self.is_scaling = True

        self._emit_event(
            event_type="scale_down",
            message=f"Scaled down from {before} to {after} nodes (avg CPU {avg_cpu}%)",
            reason=reason,
            before=before,
            after=after,
            avg_cpu=avg_cpu,
        )

        try:
            if self.scale_down_handler:
                await self.scale_down_handler(after)
        finally:
            self.is_scaling = False

        return {
            "action": "scale_down",
            "before": before,
            "after": after,
            "avg_cpu": avg_cpu,
            "reason": reason,
        }

    def _emit_event(
        self,
        event_type: str,
        message: str,
        reason: str,
        before: int,
        after: int,
        avg_cpu: float,
    ) -> None:
        data = {
            "reason": reason,
            "before": before,
            "after": after,
            "avg_cpu": avg_cpu,
        }
        if self.event_bus:
            event = {
                "id": f"evt_{uuid.uuid4().hex[:12]}",
                "ts": datetime.now(timezone.utc).isoformat(),
                "time": datetime.now(timezone.utc).isoformat(),
                "type": event_type,
                "severity": "info",
                "node": None,
                "message": message,
                "data": data,
                **data,
            }
            try:
                self.event_bus.publish(event)
            except Exception as e:
                logger.error("Failed to publish event to event_bus: %s", e)
        logger.info("EVENT [%s] (info) %s: %s", event_type, data, message)
