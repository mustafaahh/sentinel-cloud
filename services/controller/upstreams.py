"""
Sentinel Cloud - Upstreams Configuration Writer.

Safely and atomically writes gateway upstreams.conf.
"""

import os
import tempfile
from pathlib import Path


def format_upstream_entry(server: str) -> str:
    """Formats a single server entry for nginx upstream."""
    server_addr = server if ":" in server else f"{server}:8000"
    return f"server {server_addr} max_fails=1 fail_timeout=2s;\n"


def write_upstreams_conf(conf_path: str, servers: list[str]) -> bool:
    """
    Atomically writes servers to upstreams.conf.

    Rules:
    - Never write an empty upstream list.
    - Write to a temp file, then rename/replace.
    """
    if not servers:
        raise ValueError("Cannot write empty upstream list")

    target = Path(conf_path).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)

    content = "".join(format_upstream_entry(s) for s in servers)

    # Create temporary file in the same directory to allow atomic replace
    temp_file = tempfile.NamedTemporaryFile(
        mode="w",
        dir=str(target.parent),
        prefix=f"{target.name}.tmp.",
        delete=False,
    )
    temp_path = Path(temp_file.name)
    try:
        temp_file.write(content)
        temp_file.flush()
        os.fsync(temp_file.fileno())
        temp_file.close()

        # Atomic replace
        os.replace(temp_path, target)
        return True
    except Exception:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass
        raise
