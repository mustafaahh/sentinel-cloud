"""Re-export hosting module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from hosting import HostedApp, HostingManager  # noqa: E402, F401
from hosting_utils import HostingError, parse_deploy_payload  # noqa: E402, F401

__all__ = ["HostedApp", "HostingError", "HostingManager", "parse_deploy_payload"]
