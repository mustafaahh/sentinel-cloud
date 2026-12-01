"""Re-export storage_lab from storage_lab module."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from storage_lab import (  # noqa: E402
    execute_test_write,
    fetch_all_storage_records,
    fetch_storage_key,
    fetch_storage_overview,
    get_storage_nodes,
)

__all__ = [
    "execute_test_write",
    "fetch_all_storage_records",
    "fetch_storage_key",
    "fetch_storage_overview",
    "get_storage_nodes",
]
