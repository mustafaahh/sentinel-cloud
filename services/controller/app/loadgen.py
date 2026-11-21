"""Re-export LoadGenerator and run_loadgen from loadgen."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from loadgen import LoadGenerator, run_loadgen

__all__ = ["LoadGenerator", "run_loadgen"]
