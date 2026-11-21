"""Re-export scheduler placement modules."""

import sys
from pathlib import Path

app_dir = Path(__file__).resolve().parent.parent / "app"
if str(app_dir) not in sys.path:
    sys.path.insert(0, str(app_dir))

from app.scheduler.placement import (
    choose_zone,
    get_placement_strategy,
    set_placement_strategy,
    get_max_nodes_per_zone,
    set_max_nodes_per_zone,
    load_config,
)

__all__ = [
    "choose_zone",
    "get_placement_strategy",
    "set_placement_strategy",
    "get_max_nodes_per_zone",
    "set_max_nodes_per_zone",
    "load_config",
]
