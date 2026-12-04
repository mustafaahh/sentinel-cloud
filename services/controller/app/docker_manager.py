"""Re-export docker_manager from docker_manager module."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir in sys.path:
    sys.path.remove(controller_dir)
sys.path.insert(0, controller_dir)

from docker_manager import (  # noqa: E402
    get_api_limits,
    remove_container,
    resolve_api_image,
    set_docker_client,
    start_api,
    start_chunk,
    start_oom_demo,
    start_storage,
)

__all__ = [
    "get_api_limits",
    "remove_container",
    "resolve_api_image",
    "set_docker_client",
    "start_api",
    "start_chunk",
    "start_oom_demo",
    "start_storage",
]
