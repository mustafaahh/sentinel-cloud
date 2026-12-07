"""Re-export demo_reset module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from demo_reset import execute_demo_reset  # noqa: E402, F401

__all__ = ["execute_demo_reset"]
