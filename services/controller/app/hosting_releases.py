"""Re-export hosting_releases module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from hosting_releases import (  # noqa: E402, F401
    evaluate_apps_autoscale,
    rollback_hosted_app,
    scale_hosted_app_and_record,
    set_hosted_app_autoscale,
)

__all__ = [
    "evaluate_apps_autoscale",
    "rollback_hosted_app",
    "scale_hosted_app_and_record",
    "set_hosted_app_autoscale",
]
