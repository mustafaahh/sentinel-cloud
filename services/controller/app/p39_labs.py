"""Re-export p39_labs module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from p39_labs import (  # noqa: E402, F401
    AutoscaleRampRunner,
    get_public_lan_address,
    simulate_arena_scenario,
    simulate_autoscale_capacity,
)

__all__ = [
    "AutoscaleRampRunner",
    "get_public_lan_address",
    "simulate_arena_scenario",
    "simulate_autoscale_capacity",
]
