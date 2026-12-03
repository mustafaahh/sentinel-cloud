"""Re-export audit module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from audit import AuditLogger, audit_logger, resolve_audit_log_path  # noqa: E402, F401

__all__ = ["AuditLogger", "audit_logger", "resolve_audit_log_path"]
