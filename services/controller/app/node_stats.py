"""Re-export node_stats module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from node_stats import (  # noqa: E402, F401
    clear_stats_cache,
    collect_docker_stats_once,
    get_cache_node,
    get_node_resource_stats,
    parse_docker_stats,
)

__all__ = [
    "clear_stats_cache",
    "collect_docker_stats_once",
    "get_cache_node",
    "get_node_resource_stats",
    "parse_docker_stats",
]
