"""Re-export scheduler algorithms."""

import sys
from pathlib import Path

app_dir = Path(__file__).resolve().parent.parent / "app"
if str(app_dir) not in sys.path:
    sys.path.insert(0, str(app_dir))

from app.scheduler.algorithms import (
    fifo,
    fair_share,
    bin_packing,
    SAMPLE_JOBS,
    SAMPLE_MACHINES,
    ScheduledJob,
    SimulationResult,
    calculate_metrics,
)

__all__ = [
    "fifo",
    "fair_share",
    "bin_packing",
    "SAMPLE_JOBS",
    "SAMPLE_MACHINES",
    "ScheduledJob",
    "SimulationResult",
    "calculate_metrics",
]
