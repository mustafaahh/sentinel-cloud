"""Re-export vote_lab module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from vote_lab import VoteLabManager, default_gateway_url  # noqa: E402, F401

__all__ = ["VoteLabManager", "default_gateway_url"]
