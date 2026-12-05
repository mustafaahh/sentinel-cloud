"""Re-export overview module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from overview import build_overview, compute_open_incidents  # noqa: E402, F401

__all__ = ["build_overview", "compute_open_incidents"]
