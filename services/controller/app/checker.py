"""Re-export checker from checker module."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from checker import ConsistencyChecker, checker  # noqa: E402

__all__ = ["ConsistencyChecker", "checker"]
