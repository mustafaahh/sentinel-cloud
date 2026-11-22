"""Re-export predictor module for controller."""

import sys
from pathlib import Path

app_dir = Path(__file__).resolve().parent / "app"
if str(app_dir) not in sys.path:
    sys.path.insert(0, str(app_dir))

from app.predictor import LoadPredictor, MetricPoint, predictor

__all__ = [
    "LoadPredictor",
    "MetricPoint",
    "predictor",
]
