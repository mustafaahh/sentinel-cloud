"""Re-export auth module for controller."""

from pathlib import Path
import sys

controller_dir = str(Path(__file__).resolve().parent.parent)
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from auth import (  # noqa: E402, F401
    AuthUser,
    HTTPException,
    ROLE_LEVELS,
    SecurityConfig,
    UserRecord,
    authenticate_user,
    authenticate_websocket,
    authorize_headers,
    create_access_token,
    decode_access_token,
    get_active_sessions_summary,
    get_current_user,
    get_jwt_secret,
    get_token_generation,
    hash_password,
    load_security_config,
    load_users,
    login_user,
    record_active_session,
    require_admin,
    require_operator,
    require_role,
    require_viewer,
    reset_token_generation,
    resolve_users_path,
    rotate_token_generation,
    verify_password,
)

__all__ = [
    "AuthUser",
    "HTTPException",
    "ROLE_LEVELS",
    "SecurityConfig",
    "UserRecord",
    "authenticate_user",
    "authenticate_websocket",
    "authorize_headers",
    "create_access_token",
    "decode_access_token",
    "get_active_sessions_summary",
    "get_current_user",
    "get_jwt_secret",
    "get_token_generation",
    "hash_password",
    "load_security_config",
    "load_users",
    "login_user",
    "record_active_session",
    "require_admin",
    "require_operator",
    "require_role",
    "require_viewer",
    "reset_token_generation",
    "resolve_users_path",
    "rotate_token_generation",
    "verify_password",
]
