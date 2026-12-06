"""API tenant authentication, token-bucket rate limiting, and input validation (P29)."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any, Callable, Optional

import httpx

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.config import (  # noqa: E402
    get_api_key_map,
    get_security_config,
    get_tenants_config,
)
from sentinel_common.ratelimit import TokenBucket  # noqa: E402, F401
from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402

KEY_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
MAX_VALUE_BYTES = 4096
MAX_RAW_BODY_BYTES = 8192
ALLOWED_CONTENT_TYPES = frozenset({"application/json"})


class TenantRateLimiter:
    """Per-tenant token bucket registry configured from config.yaml."""

    def __init__(
        self,
        rates_per_tenant: Optional[dict[str, float]] = None,
        config_path: Optional[str | Path] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = clock
        self._config_path = config_path
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()
        if rates_per_tenant is not None:
            self._rates = {str(k): max(0.1, float(v)) for k, v in rates_per_tenant.items()}
        else:
            sec = get_security_config(config_path)
            self._rates = {
                str(k): max(0.1, float(v))
                for k, v in (sec.get("rate_limit_per_s") or {}).items()
            }

    def get_rate(self, tenant: str) -> float:
        return float(self._rates.get(tenant, 10.0))

    def update_rates(self, rates: dict[str, Any]) -> None:
        with self._lock:
            for k, v in rates.items():
                try:
                    rate = max(0.1, float(v))
                except (TypeError, ValueError):
                    continue
                if self._rates.get(str(k)) != rate:
                    self._rates[str(k)] = rate
                    self._buckets.pop(str(k), None)

    def allow(self, tenant: str) -> bool:
        with self._lock:
            bucket = self._buckets.get(tenant)
            if bucket is None:
                bucket = TokenBucket(rate_per_s=self.get_rate(tenant), clock=self._clock)
                self._buckets[tenant] = bucket
        return bucket.allow()


_runtime_security: dict[str, Any] = {
    "rate_limiting_enabled": True,
    "input_validation_enabled": True,
    "isolated_tenants": set(),
}


def get_runtime_security_state() -> dict[str, Any]:
    return dict(_runtime_security)


async def poll_security_config_loop(limiter: TenantRateLimiter) -> None:
    """Poll controller for runtime security defence switches and rate limits every 2s."""
    controller = os.environ.get("CONTROLLER_URL", "http://controller:9000").rstrip("/")
    url = f"{controller}/api/config/security"
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            try:
                resp = await client.get(
                    url,
                    headers=get_service_auth_headers(os.environ.get("NODE_NAME", "api")),
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict):
                        if "rate_limiting_enabled" in data:
                            _runtime_security["rate_limiting_enabled"] = bool(data["rate_limiting_enabled"])
                        if "input_validation_enabled" in data:
                            _runtime_security["input_validation_enabled"] = bool(data["input_validation_enabled"])
                        if isinstance(data.get("isolated_tenants"), list):
                            _runtime_security["isolated_tenants"] = {
                                str(t).strip().lower() for t in data["isolated_tenants"]
                            }
                        if isinstance(data.get("rate_limit_per_s"), dict):
                            limiter.update_rates(data["rate_limit_per_s"])
            except Exception:
                pass
            await asyncio.sleep(2.0)


class TenantAuthManager:
    """Resolve X-API-Key header to a configured tenant tier."""

    def __init__(
        self,
        api_key_map: Optional[dict[str, str]] = None,
        tenants: Optional[set[str]] = None,
        config_path: Optional[str | Path] = None,
    ) -> None:
        if api_key_map is not None:
            self._api_key_map = dict(api_key_map)
            self._tenants = set(tenants or api_key_map.values())
        else:
            self._api_key_map = get_api_key_map(config_path)
            self._tenants = set(get_tenants_config(config_path).keys())

    @property
    def known_tenants(self) -> set[str]:
        return set(self._tenants)

    def authenticate(self, api_key: Optional[str]) -> Optional[str]:
        """Return tenant name for a valid X-API-Key, or None if invalid/missing."""
        raw = (api_key or "").strip()
        if not raw:
            return None
        return self._api_key_map.get(raw)


def validate_kv_key(
    key: str,
    caller_tenant: Optional[str] = None,
    known_tenants: Optional[set[str]] = None,
) -> tuple[bool, str, str]:
    """Validate KV key format and detect cross-tenant prefix or injection attempts.

    Returns ``(is_valid, error_detail, attack_type)``.
    """
    if not key:
        return False, "Key must not be empty", "injection"

    if ":" in key:
        prefix = key.split(":", 1)[0].strip()
        if known_tenants and prefix in known_tenants and prefix != caller_tenant:
            return False, f"Cross-tenant access to '{prefix}:' namespace is forbidden", "cross_tenant"
        return False, "Cross-tenant or namespaced key syntax ':' is forbidden", "cross_tenant"

    if key in (".", "..") or ".." in key:
        return False, "Path traversal sequences are not allowed in keys", "injection"

    if not KEY_PATTERN.fullmatch(key):
        return False, "Key must match ^[a-zA-Z0-9_.-]{1,64}$", "injection"

    return True, "", ""


def validate_content_type(content_type: Optional[str]) -> bool:
    """Return True iff Content-Type header represents application/json."""
    if not content_type:
        return False
    media_type = content_type.split(";", 1)[0].strip().lower()
    return media_type in ALLOWED_CONTENT_TYPES


def validate_value_size(value: str, max_bytes: int = MAX_VALUE_BYTES) -> bool:
    """Return True if UTF-8 encoded value fits within ``max_bytes`` (default 4 KB)."""
    return len(value.encode("utf-8")) <= max_bytes


def scope_key(tenant: str, key: str) -> str:
    """Namespace KV storage/cache key with ``<tenant>:`` prefix."""
    return f"{tenant}:{key}"


def parse_kv_put_payload(
    raw_body: bytes,
    content_type: Optional[str],
    max_value_bytes: int = MAX_VALUE_BYTES,
) -> tuple[bool, str, int, str, str]:
    """Validate PUT /kv/{key} headers and JSON payload.

    Returns ``(ok, value, http_status, error_detail, attack_type)``.
    """
    import json

    if not validate_content_type(content_type):
        return (
            False,
            "",
            415,
            f"Unexpected Content-Type '{content_type or ''}'; expected application/json",
            "injection",
        )

    if len(raw_body) > MAX_RAW_BODY_BYTES:
        return False, "", 413, "Request payload exceeds 4 KB value size limit", "oversize"

    try:
        parsed: Any = json.loads(raw_body.decode("utf-8"))
    except Exception:
        return False, "", 400, "Malformed JSON payload", "injection"

    if not isinstance(parsed, dict) or "value" not in parsed:
        return False, "", 400, "JSON body must be an object with a 'value' field", "injection"

    raw_val = parsed["value"]
    if not isinstance(raw_val, (str, int, float, bool)):
        return False, "", 400, "Field 'value' must be a scalar string", "injection"

    value = raw_val if isinstance(raw_val, str) else str(raw_val)
    if not validate_value_size(value, max_bytes=max_value_bytes):
        return (
            False,
            "",
            413,
            f"Value size {len(value.encode('utf-8'))} bytes exceeds {max_value_bytes} byte limit",
            "oversize",
        )

    return True, value, 200, "", ""
