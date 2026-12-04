"""Authentication helper for Sentinel Cloud tools and integration tests (P28)."""

from __future__ import annotations

import json
import os
from typing import Optional
import urllib.error
import urllib.request

DEFAULT_CONTROLLER_URL = "http://localhost:9000"

DEMO_CREDENTIALS: dict[str, tuple[str, str]] = {
    "viewer": ("viewer", "viewer123"),
    "operator": ("operator", "operator123"),
    "admin": ("admin", "admin123"),
}


def get_token(
    controller_url: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    *,
    role: Optional[str] = None,
    timeout: float = 5.0,
) -> str:
    """Log in to POST /api/auth/login and return a JWT bearer token."""
    base_url = (controller_url or os.environ.get("CONTROLLER_URL") or DEFAULT_CONTROLLER_URL).rstrip("/")

    env_user = os.environ.get("SENTINEL_USER") or os.environ.get("SENTINEL_USERNAME")
    env_pass = os.environ.get("SENTINEL_PASS") or os.environ.get("SENTINEL_PASSWORD")

    if username is not None and password is not None:
        resolved_user, resolved_pass = username, password
    elif username is not None:
        default_pw = DEMO_CREDENTIALS.get(username, ("", ""))[1]
        resolved_user = username
        resolved_pass = password or env_pass or default_pw
    elif env_user and env_pass:
        resolved_user, resolved_pass = env_user, env_pass
    else:
        target_role = (role or "admin").lower()
        resolved_user, resolved_pass = DEMO_CREDENTIALS.get(
            target_role, DEMO_CREDENTIALS["admin"]
        )

    payload = json.dumps({"username": resolved_user, "password": resolved_pass}).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/api/auth/login",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Login failed ({exc.code}) for '{resolved_user}': {body}") from exc

    token = data.get("access_token") or data.get("token")
    if not token:
        raise RuntimeError(f"Login response missing token: {data}")
    return str(token)


def get_auth_headers(
    controller_url: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    *,
    role: Optional[str] = None,
    timeout: float = 5.0,
) -> dict[str, str]:
    """Return Authorization Bearer header after logging in via get_token()."""
    token = get_token(
        controller_url=controller_url,
        username=username,
        password=password,
        role=role,
        timeout=timeout,
    )
    return {"Authorization": f"Bearer {token}"}


def get_api_key(tenant: str = "gold") -> str:
    """Return configured X-API-Key for a tenant from config.yaml."""
    from pathlib import Path
    import sys

    common_dir = str(Path(__file__).resolve().parent.parent / "services" / "common")
    if common_dir not in sys.path:
        sys.path.insert(0, common_dir)
    from sentinel_common.config import get_tenant_api_keys

    keys = get_tenant_api_keys()
    key = keys.get(tenant) or os.environ.get("SENTINEL_API_KEY", "").strip()
    if not key:
        raise RuntimeError(f"No API key configured for tenant '{tenant}'")
    return key


def get_api_key_headers(tenant: str = "gold") -> dict[str, str]:
    """Return X-API-Key header for the given tenant."""
    return {"X-API-Key": get_api_key(tenant)}
