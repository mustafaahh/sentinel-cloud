"""Re-export Autoscaler and AutoscalerConfig from autoscaler."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from autoscaler import (
    Autoscaler,
    AutoscalerConfig,
)

__all__ = [
    "Autoscaler",
    "AutoscalerConfig",
]
