"""Re-export arena_canary module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from arena_canary import (  # noqa: E402, F401
    ArenaCanary,
    CanarySample,
    compute_p95,
    load_p95_target_ms,
)

__all__ = [
    "ArenaCanary",
    "CanarySample",
    "compute_p95",
    "load_p95_target_ms",
]
