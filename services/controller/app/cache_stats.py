"""Re-export cache_stats helpers."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from cache_stats import (  # noqa: F401
    aggregate_cache_stats,
    fetch_redis_counters,
    load_initial_cache_config,
)

__all__ = [
    "aggregate_cache_stats",
    "fetch_redis_counters",
    "load_initial_cache_config",
]
