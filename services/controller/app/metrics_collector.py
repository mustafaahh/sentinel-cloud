"""Re-export MetricsCollector and math functions from metrics_collector."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from metrics_collector import (
    MetricsCollector,
    NodeMetricsSample,
    compute_cpu_percent,
    compute_error_rate,
    compute_percentile,
    compute_rate,
    parse_prometheus_text,
)

__all__ = [
    "MetricsCollector",
    "NodeMetricsSample",
    "compute_cpu_percent",
    "compute_error_rate",
    "compute_percentile",
    "compute_rate",
    "parse_prometheus_text",
]
