"""Re-export vote_integrity module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from vote_integrity import (  # noqa: E402, F401
    VoteIntegrityError,
    VoteIntegrityTracker,
    VoteIntent,
)

__all__ = ["VoteIntegrityError", "VoteIntegrityTracker", "VoteIntent"]
