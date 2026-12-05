"""Re-export fs_proxy module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from fs_proxy import (  # noqa: E402, F401
    delete_fs_file,
    download_fs_file,
    fetch_fs_cluster,
    fetch_fs_file_detail,
    fetch_fs_files,
    get_fs_master_url,
    parse_multipart_upload,
    upload_fs_file,
)

__all__ = [
    "delete_fs_file",
    "download_fs_file",
    "fetch_fs_cluster",
    "fetch_fs_file_detail",
    "fetch_fs_files",
    "get_fs_master_url",
    "parse_multipart_upload",
    "upload_fs_file",
]
