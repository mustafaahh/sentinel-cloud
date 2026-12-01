"""Re-export StorageRecoveryManager from storage_recovery module."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir in sys.path:
    sys.path.remove(controller_dir)
sys.path.insert(0, controller_dir)

from storage_recovery import StorageRecoveryManager  # noqa: E402

__all__ = ["StorageRecoveryManager"]
