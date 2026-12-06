"""Re-export batch_proxy module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from batch_proxy import (  # noqa: E402, F401
    cancel_batch_job,
    create_batch_job,
    fetch_batch_job,
    fetch_batch_jobs,
    fetch_batch_result,
    fetch_batch_timeline,
    fetch_batch_workers,
    get_batch_master_url,
    retry_batch_job,
)

__all__ = [
    "cancel_batch_job",
    "create_batch_job",
    "fetch_batch_job",
    "fetch_batch_jobs",
    "fetch_batch_result",
    "fetch_batch_timeline",
    "fetch_batch_workers",
    "get_batch_master_url",
    "retry_batch_job",
]
