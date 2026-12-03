"""Lightweight stdlib HS256 JWT helper for internal service-to-controller requests (P28)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
from typing import Any

DEFAULT_DEV_JWT_SECRET = "sentinel-dev-jwt-secret-change-in-production"

_cached_tokens: dict[tuple[str, str, str], tuple[str, float]] = {}


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def get_jwt_secret() -> str:
    """Return JWT secret from JWT_SECRET env var or development fallback."""
    secret = os.environ.get("JWT_SECRET", "").strip()
    return secret or DEFAULT_DEV_JWT_SECRET


def create_hs256_token(payload: dict[str, Any], secret: str) -> str:
    """Create a standard HS256 JWT using Python standard library primitives."""
    header = {"alg": "HS256", "typ": "JWT"}
    header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def get_service_auth_headers(
    service_name: str = "internal",
    role: str = "operator",
    ttl_s: int = 300,
) -> dict[str, str]:
    """Return Authorization Bearer header for internal services calling the controller."""
    secret = get_jwt_secret()
    now = time.time()
    cache_key = (service_name, role, secret)
    cached = _cached_tokens.get(cache_key)
    if cached is not None and cached[1] - 30.0 > now:
        return {"Authorization": f"Bearer {cached[0]}"}

    iat = int(now)
    exp = iat + max(60, int(ttl_s))
    username = service_name if service_name.startswith("service:") else f"service:{service_name}"
    token = create_hs256_token(
        {
            "sub": username,
            "username": username,
            "role": role,
            "iat": iat,
            "exp": exp,
        },
        secret,
    )
    _cached_tokens[cache_key] = (token, float(exp))
    return {"Authorization": f"Bearer {token}"}
