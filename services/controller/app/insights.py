"""Re-export insights module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from insights import (  # noqa: E402, F401
    AnomalyManager,
    MetricsPersistence,
    build_public_status,
    detect_anomalies,
    load_experiment_results,
    parse_timestamp,
)

__all__ = [
    "AnomalyManager",
    "MetricsPersistence",
    "build_public_status",
    "detect_anomalies",
    "load_experiment_results",
    "parse_timestamp",
]
