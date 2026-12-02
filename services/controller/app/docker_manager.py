"""Re-export docker_manager from docker_manager module."""

import sys
from pathlib import Path

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir in sys.path:
    sys.path.remove(controller_dir)
sys.path.insert(0, controller_dir)

from docker_manager import set_docker_client, start_chunk, start_storage  # noqa: E402

__all__ = ["set_docker_client", "start_chunk", "start_storage"]
