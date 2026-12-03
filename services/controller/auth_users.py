"""User store, PBKDF2 password hashing, and security config loader for Controller (P28)."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import logging
import os
from pathlib import Path
import secrets
import sys
from typing import Optional

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_security_config  # noqa: E402

logger = logging.getLogger("controller.auth")

PBKDF2_ALGO = "sha256"
PBKDF2_ITERATIONS = 200_000
_DUMMY_PBKDF2_SALT = b"sentinel-cloud-dummy-salt"


@dataclass(frozen=True)
class SecurityConfig:
    enabled: bool = True
    token_minutes: int = 60


@dataclass(frozen=True)
class UserRecord:
    username: str
    role: str
    password_hash: str


def hash_password(
    password: str,
    iterations: int = PBKDF2_ITERATIONS,
    salt: Optional[bytes] = None,
) -> str:
    """Hash a password with standard-library hashlib.pbkdf2_hmac."""
    raw_salt = salt if salt is not None else secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac(PBKDF2_ALGO, password.encode("utf-8"), raw_salt, iterations)
    return f"pbkdf2_{PBKDF2_ALGO}${iterations}${raw_salt.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a plaintext password against a stored pbkdf2_sha256 hash."""
    parts = stored_hash.strip().split("$")
    if len(parts) != 4:
        return False
    scheme, iter_raw, salt_hex, expected_hex = parts
    if scheme != f"pbkdf2_{PBKDF2_ALGO}":
        return False
    try:
        iterations = int(iter_raw)
        salt_bytes = bytes.fromhex(salt_hex)
        expected_bytes = bytes.fromhex(expected_hex)
    except ValueError:
        return False
    if iterations <= 0:
        return False
    derived = hashlib.pbkdf2_hmac(PBKDF2_ALGO, password.encode("utf-8"), salt_bytes, iterations)
    return hmac.compare_digest(derived, expected_bytes)


def load_security_config(config_path: Optional[str | Path] = None) -> SecurityConfig:
    """Load security.enabled and security.token_minutes from config.yaml."""
    try:
        raw = get_security_config(config_path)
        return SecurityConfig(
            enabled=bool(raw.get("enabled", True)),
            token_minutes=max(1, int(raw.get("token_minutes", 60))),
        )
    except Exception as exc:
        logger.debug("Using default security config (%s)", exc)
        return SecurityConfig()


def _strip_quotes(val: str) -> str:
    s = val.strip()
    if (s.startswith('"') and s.endswith('"')) or (s.startswith("'") and s.endswith("'")):
        return s[1:-1]
    return s


def resolve_users_path(users_path: Optional[str | Path] = None) -> Path:
    """Locate config/users.yaml from explicit arg, env vars, cwd, /app, or repo root."""
    if users_path is not None:
        return Path(users_path)
    candidates = (
        lambda: os.environ.get("USERS_FILE"),
        lambda: os.environ.get("SENTINEL_USERS_PATH"),
        lambda: str(Path.cwd() / "config" / "users.yaml"),
        lambda: "/app/config/users.yaml",
        lambda: (
            str(Path(__file__).resolve().parents[2] / "config" / "users.yaml")
            if len(Path(__file__).resolve().parents) > 2
            else None
        ),
    )
    for cand_fn in candidates:
        raw = cand_fn()
        if raw:
            p = Path(raw)
            if p.is_file():
                return p
    raise FileNotFoundError("Could not locate config/users.yaml")


def load_users(users_path: Optional[str | Path] = None) -> dict[str, UserRecord]:
    """Parse config/users.yaml into a mapping of username -> UserRecord."""
    path = resolve_users_path(users_path)
    text = path.read_text(encoding="utf-8")
    users: dict[str, UserRecord] = {}
    in_users = False
    current_name: Optional[str] = None
    fields: dict[str, str] = {}

    def _flush() -> None:
        if current_name and "role" in fields and "password_hash" in fields:
            users[current_name] = UserRecord(
                username=current_name,
                role=fields["role"].lower(),
                password_hash=fields["password_hash"],
            )

    for raw_line in text.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        stripped = raw_line.strip()
        if indent == 0:
            _flush()
            fields = {}
            current_name = None
            in_users = stripped == "users:"
            continue
        if not in_users:
            continue
        if indent <= 2 and stripped.endswith(":") and not stripped.startswith("- "):
            _flush()
            fields = {}
            current_name = _strip_quotes(stripped[:-1])
        elif stripped.startswith("- "):
            _flush()
            fields = {}
            current_name = None
            rest = stripped[2:].strip()
            if ":" in rest:
                k, v = rest.split(":", 1)
                if k.strip() == "username":
                    current_name = _strip_quotes(v)
                else:
                    fields[k.strip()] = _strip_quotes(v)
        elif ":" in stripped:
            k, v = stripped.split(":", 1)
            key = k.strip()
            val = _strip_quotes(v)
            if key == "username" and current_name is None:
                current_name = val
            else:
                fields[key] = val

    _flush()
    return users


def authenticate_user(
    username: str,
    password: str,
    users_path: Optional[str | Path] = None,
) -> Optional[UserRecord]:
    """Verify username and password against config/users.yaml."""
    users = load_users(users_path)
    record = users.get(username)
    if record is None:
        # Constant-ish work on missing username
        hashlib.pbkdf2_hmac(PBKDF2_ALGO, password.encode("utf-8"), _DUMMY_PBKDF2_SALT, 1000)
        return None
    if not verify_password(password, record.password_hash):
        return None
    return record
