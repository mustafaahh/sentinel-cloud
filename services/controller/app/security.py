"""Re-export controller security module."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from security import (  # noqa: E402, F401
    KNOWN_ATTACK_TYPES,
    LoginLockoutManager,
    SecurityTracker,
)

__all__ = ["KNOWN_ATTACK_TYPES", "LoginLockoutManager", "SecurityTracker"]
