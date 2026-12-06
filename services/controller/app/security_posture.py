"""Re-export security_posture module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from security_posture import (  # noqa: E402, F401
    RuntimeSecurityConfig,
    build_security_posture,
    build_tenants_overview,
    simulate_security_attack,
)

__all__ = [
    "RuntimeSecurityConfig",
    "build_security_posture",
    "build_tenants_overview",
    "simulate_security_attack",
]
