"""Authentication and RBAC role dependencies for Controller (P28)."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Optional

import jwt

try:
    from fastapi import Depends, HTTPException, Request, WebSocket, status
except ImportError:
    class HTTPException(Exception):  # type: ignore[no-redef]
        def __init__(
            self,
            status_code: int,
            detail: Any = None,
            headers: Optional[dict[str, str]] = None,
        ) -> None:
            self.status_code = status_code
            self.detail = detail
            self.headers = headers or {}
            super().__init__(f"HTTP {status_code}: {detail}")

    def Depends(dependency: Any = None) -> Any:  # type: ignore[no-redef]
        return dependency

    class Request:  # type: ignore[no-redef]
        def __init__(self, headers: Optional[dict[str, str]] = None) -> None:
            self.headers = {k.lower(): v for k, v in (headers or {}).items()}
            self.state = type("State", (), {})()

    class WebSocket:  # type: ignore[no-redef]
        def __init__(self, headers: Optional[dict[str, str]] = None) -> None:
            self.headers = {k.lower(): v for k, v in (headers or {}).items()}

    class status:  # type: ignore[no-redef]
        HTTP_401_UNAUTHORIZED = 401
        HTTP_403_FORBIDDEN = 403

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

try:
    import auth_users as _auth_users  # noqa: E402, F401
except ImportError:
    _ctrl_dir = str(Path(__file__).resolve().parent)
    if _ctrl_dir not in sys.path:
        sys.path.insert(0, _ctrl_dir)

from auth_users import (  # noqa: E402, F401
    PBKDF2_ALGO,
    PBKDF2_ITERATIONS,
    SecurityConfig,
    UserRecord,
    authenticate_user,
    hash_password,
    load_security_config,
    load_users,
    resolve_users_path,
    verify_password,
)
from sentinel_common.service_auth import DEFAULT_DEV_JWT_SECRET  # noqa: E402

logger = logging.getLogger("controller.auth")

ROLE_LEVELS: dict[str, int] = {
    "viewer": 1,
    "operator": 2,
    "admin": 3,
}

_warned_secrets: set[str] = set()
_session_lock = threading.Lock()
_active_sessions: dict[str, dict[str, Any]] = {}
_token_min_iat: int = 0
_token_generation: int = 1


def record_active_session(username: str, role: str, exp: int, iat: int) -> None:
    """Track non-expired authenticated sessions by username+role."""
    key = f"{username}:{role}"
    with _session_lock:
        _active_sessions[key] = {
            "username": username,
            "role": role,
            "exp": int(exp),
            "iat": int(iat),
            "last_seen": int(time.time()),
        }


def get_active_sessions_summary() -> dict[str, Any]:
    """Return active non-expired sessions and admin session count."""
    now = int(time.time())
    with _session_lock:
        valid: list[dict[str, Any]] = []
        for k in list(_active_sessions.keys()):
            sess = _active_sessions[k]
            if int(sess.get("exp", 0)) <= now or int(sess.get("iat", 0)) < _token_min_iat:
                _active_sessions.pop(k, None)
            else:
                valid.append(dict(sess))
        admin_count = sum(1 for s in valid if s.get("role") == "admin")
        return {
            "total_active_sessions": len(valid),
            "active_admin_sessions": admin_count,
            "sessions": valid,
            "token_generation": _token_generation,
        }


def get_token_generation() -> tuple[int, int]:
    """Return current (token_generation, token_min_iat)."""
    with _session_lock:
        return (_token_generation, _token_min_iat)


def reset_token_generation(generation: int = 1, min_iat: int = 0) -> None:
    """Reset token generation and min iat (intended for unit tests)."""
    global _token_min_iat, _token_generation
    with _session_lock:
        _token_generation = int(generation)
        _token_min_iat = int(min_iat)


def rotate_token_generation() -> int:
    """Invalidate previously issued interactive tokens and bump token generation."""
    global _token_min_iat, _token_generation
    with _session_lock:
        _token_min_iat = int(time.time())
        _token_generation += 1
        _active_sessions.clear()
        return _token_generation


@dataclass(frozen=True)
class AuthUser:
    username: str
    role: str


def get_jwt_secret(warn: bool = True) -> str:
    """Return JWT secret from JWT_SECRET env var, warning on dev default fallback."""
    env_secret = os.environ.get("JWT_SECRET", "").strip()
    if not env_secret:
        if warn and "unset" not in _warned_secrets:
            _warned_secrets.add("unset")
            msg = "WARNING: JWT_SECRET not set; using insecure development default secret."
            logger.warning(msg)
            print(msg, file=sys.stderr, flush=True)
        return DEFAULT_DEV_JWT_SECRET
    if env_secret == DEFAULT_DEV_JWT_SECRET:
        if warn and "default" not in _warned_secrets:
            _warned_secrets.add("default")
            msg = "WARNING: JWT_SECRET is set to the development default; change it for production."
            logger.warning(msg)
            print(msg, file=sys.stderr, flush=True)
    return env_secret


def create_access_token(
    username: str,
    role: str,
    *,
    secret: Optional[str] = None,
    expires_minutes: Optional[int] = None,
) -> str:
    """Create a signed HS256 JWT containing username and role."""
    resolved_secret = secret or get_jwt_secret()
    ttl_minutes = expires_minutes if expires_minutes is not None else load_security_config().token_minutes
    now = int(time.time())
    payload = {
        "sub": username,
        "username": username,
        "role": role,
        "gen": _token_generation,
        "iat": now,
        "exp": now + max(1, int(ttl_minutes)) * 60,
    }
    token = jwt.encode(payload, resolved_secret, algorithm="HS256")
    return token if isinstance(token, str) else token.decode("utf-8")


def decode_access_token(token: str, *, secret: Optional[str] = None) -> AuthUser:
    """Decode and validate a signed HS256 JWT, returning AuthUser."""
    resolved_secret = secret or get_jwt_secret()
    try:
        claims = jwt.decode(token, resolved_secret, algorithms=["HS256"])
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token has expired",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    username = claims.get("username") or claims.get("sub")
    role = str(claims.get("role", "")).lower()
    if not username or role not in ROLE_LEVELS:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token claims",
            headers={"WWW-Authenticate": "Bearer"},
        )
    is_service_token = str(username).startswith("service:")
    if not is_service_token:
        iat = int(claims.get("iat", 0) or 0)
        exp = int(claims.get("exp", 0) or 0)
        gen = int(claims.get("gen", 1) or 1)
        if gen < _token_generation or (_token_min_iat > 0 and iat < _token_min_iat):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Session token rotated; please sign in again",
                headers={"WWW-Authenticate": "Bearer"},
            )
        record_active_session(str(username), role, exp, iat)
    return AuthUser(username=str(username), role=role)


def _extract_bearer_token(request: Request) -> Optional[str]:
    auth_header = request.headers.get("authorization", "")
    if not auth_header:
        return None
    parts = auth_header.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    return parts[1].strip() or None


def get_current_user(request: Request) -> AuthUser:
    """FastAPI dependency that resolves and validates the caller's JWT."""
    cfg = load_security_config()
    token = _extract_bearer_token(request)
    if not cfg.enabled:
        if token:
            try:
                user = decode_access_token(token)
                request.state.auth_user = user.username
                request.state.auth_role = user.role
                return user
            except HTTPException:
                pass
        request.state.auth_user = "anonymous"
        request.state.auth_role = "admin"
        return AuthUser(username="anonymous", role="admin")

    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    user = decode_access_token(token)
    request.state.auth_user = user.username
    request.state.auth_role = user.role
    return user


def require_role(min_role: str) -> Callable[[AuthUser], AuthUser]:
    """Return a FastAPI dependency enforcing minimum role level."""
    required_level = ROLE_LEVELS[min_role]

    def _dependency(user: AuthUser = Depends(get_current_user)) -> AuthUser:
        if ROLE_LEVELS.get(user.role, 0) < required_level:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Insufficient permissions: requires '{min_role}' role",
            )
        return user

    return _dependency


require_viewer = require_role("viewer")
require_operator = require_role("operator")
require_admin = require_role("admin")


def login_user(
    username: str,
    password: str,
    *,
    users_path: Optional[str | Path] = None,
    config_path: Optional[str | Path] = None,
    secret: Optional[str] = None,
) -> dict[str, Any]:
    """Authenticate credentials and return JWT response payload or raise 401."""
    user = authenticate_user(username, password, users_path=users_path)
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    sec_cfg = load_security_config(config_path)
    token = create_access_token(
        user.username,
        user.role,
        secret=secret,
        expires_minutes=sec_cfg.token_minutes,
    )
    now_ts = int(time.time())
    record_active_session(user.username, user.role, now_ts + sec_cfg.token_minutes * 60, now_ts)
    return {
        "access_token": token,
        "token": token,
        "token_type": "bearer",
        "username": user.username,
        "role": user.role,
        "expires_in": sec_cfg.token_minutes * 60,
    }


def authorize_headers(
    headers: Optional[dict[str, str]],
    min_role: str = "viewer",
    *,
    secret: Optional[str] = None,
) -> AuthUser:
    """Validate Authorization Bearer headers and enforce minimum role (401/403)."""
    norm = {k.lower(): v for k, v in (headers or {}).items()}
    auth_header = norm.get("authorization", "")
    parts = auth_header.split(None, 1) if auth_header else []
    token = parts[1].strip() if len(parts) == 2 and parts[0].lower() == "bearer" else ""
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    user = decode_access_token(token, secret=secret)
    if ROLE_LEVELS.get(user.role, 0) < ROLE_LEVELS[min_role]:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Insufficient permissions: requires '{min_role}' role",
        )
    return user


def authenticate_websocket(websocket: WebSocket, token: Optional[str]) -> Optional[AuthUser]:
    """Validate ?token= (or Bearer header) for WebSocket /ws connections."""
    cfg = load_security_config()
    if not cfg.enabled:
        return AuthUser(username="anonymous", role="admin")

    raw_token = (token or "").strip()
    if not raw_token:
        auth_header = websocket.headers.get("authorization", "")
        parts = auth_header.split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            raw_token = parts[1].strip()
    if not raw_token:
        return None
    try:
        return decode_access_token(raw_token)
    except HTTPException:
        return None
