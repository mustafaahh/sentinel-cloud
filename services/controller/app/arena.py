"""Re-export arena module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from arena import (  # noqa: E402, F401
    ARENA_ATTACK_TYPES,
    FAIRNESS_LIMIT_PER_S,
    ArenaError,
    ArenaManager,
    ArenaPlayer,
)

__all__ = [
    "ARENA_ATTACK_TYPES",
    "FAIRNESS_LIMIT_PER_S",
    "ArenaError",
    "ArenaManager",
    "ArenaPlayer",
]
