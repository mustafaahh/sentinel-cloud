"""Attack Arena API handler exercising real rate-limit, lockout, size, and validation defences (P33)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Awaitable, Callable, Optional

try:
    from fastapi import Request
    from fastapi.responses import JSONResponse
except ImportError:  # Allow importing module in unit tests without fastapi installed
    class Request:  # type: ignore[no-redef]
        pass

    class JSONResponse:  # type: ignore[no-redef]
        def __init__(self, status_code: int = 200, content: Any = None) -> None:
            self.status_code = status_code
            self.content = json.dumps(content).encode("utf-8") if content is not None else b""
            self.media_type = "application/json"
            self.payload = content
            self.headers: dict[str, str] = {}

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_container_dir = str(Path(__file__).resolve().parent)
if _container_dir not in sys.path:
    sys.path.insert(0, _container_dir)

try:
    from services.api.app.security import (  # noqa: E402
        parse_kv_put_payload,
        validate_content_type,
        validate_kv_key,
    )
except ImportError:
    from security import (  # type: ignore[no-redef]  # noqa: E402
        parse_kv_put_payload,
        validate_content_type,
        validate_kv_key,
    )
from sentinel_common.ratelimit import TokenBucket  # noqa: E402
from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402

ARENA_ATTACK_TYPES = frozenset({"flood", "bruteforce", "oversize", "injection"})
FAIRNESS_LIMIT_PER_S = 50.0


class ArenaFairnessLimiter:
    """Enforces the 50 attempts/sec per-player fairness limit on API nodes."""

    def __init__(
        self,
        rate_per_s: float = FAIRNESS_LIMIT_PER_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.rate_per_s = max(1.0, float(rate_per_s))
        self._clock = clock
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()

    def allow(self, player_id: Optional[str]) -> bool:
        pid = (player_id or "").strip()
        if not pid:
            return True
        with self._lock:
            bucket = self._buckets.get(pid)
            if bucket is None:
                bucket = TokenBucket(
                    rate_per_s=self.rate_per_s,
                    capacity=self.rate_per_s,
                    clock=self._clock,
                )
                self._buckets[pid] = bucket
        return bucket.allow()


async def _default_login_checker(
    username: str,
    password: str,
    client_ip: str,
    client_getter: Callable[[], Awaitable[Any]],
) -> tuple[int, dict[str, Any]]:
    controller_url = os.environ.get("CONTROLLER_URL", "http://controller:9000").rstrip("/")
    client = await client_getter()
    resp = await client.post(
        f"{controller_url}/api/auth/login",
        json={"username": username, "password": password},
        headers={"X-Forwarded-For": client_ip},
    )
    try:
        payload = resp.json()
    except Exception:
        payload = {"detail": resp.text}
    if not isinstance(payload, dict):
        payload = {"detail": str(payload)}
    return resp.status_code, payload


async def _default_attempt_recorder(
    player_id: Optional[str],
    attack_type: str,
    blocked: bool,
    node_name: str,
    client_getter: Callable[[], Awaitable[Any]],
) -> dict[str, Any]:
    controller_url = os.environ.get("CONTROLLER_URL", "http://controller:9000").rstrip("/")
    try:
        client = await client_getter()
        resp = await client.post(
            f"{controller_url}/internal/arena/attempt",
            json={
                "player_id": player_id,
                "attack_type": attack_type,
                "blocked": blocked,
            },
            headers=get_service_auth_headers(node_name),
        )
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        pass
    return {"recorded": False, "fairness_limited": False}


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def _fairness_response(player_id: str, attack_type: str, node_name: str) -> JSONResponse:
    return JSONResponse(
        status_code=429,
        content={
            "error": "fairness_limit_exceeded",
            "detail": "Fairness limit of 50 attempts/s per player exceeded",
            "fairness_limited": True,
            "attack_type": attack_type,
            "player_id": player_id or None,
            "served_by": node_name,
        },
    )


async def _handle_flood(
    request: Request,
    *,
    tenant_auth: Any,
    tenant_limiter: Any,
    report_block: Callable[..., Awaitable[None]],
    ip: str,
) -> tuple[int, dict[str, Any], bool]:
    raw_key = request.headers.get("x-api-key")
    if raw_key is not None and raw_key.strip():
        tenant = tenant_auth.authenticate(raw_key)
        if tenant is None:
            await report_block(
                "cross_tenant",
                "Invalid X-API-Key on arena flood",
                path=request.url.path,
                client_ip=ip,
            )
            return 401, {"error": "unauthorized", "detail": "Invalid X-API-Key"}, True
    else:
        tenant = "bronze"

    if not tenant_limiter.allow(tenant):
        detail = f"Per-tenant rate limit exceeded for '{tenant}'"
        await report_block(
            "flood",
            detail,
            tenant=tenant,
            path=request.url.path,
            client_ip=ip,
        )
        return 429, {"error": "rate_limit_exceeded", "detail": detail, "tenant": tenant}, True

    return 200, {"status": "allowed", "tenant": tenant}, False


async def _handle_bruteforce(
    request: Request,
    *,
    player_id: str,
    ip: str,
    client_getter: Callable[[], Awaitable[Any]],
    login_checker: Optional[Callable[[str, str, str], Awaitable[tuple[int, dict[str, Any]]]]],
) -> tuple[int, dict[str, Any], bool]:
    username = f"arena-{player_id or 'anon'}"
    password = "wrong-password"
    raw_body = await request.body()
    if raw_body:
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
            if isinstance(parsed, dict):
                if parsed.get("username"):
                    username = str(parsed["username"]).strip()[:64] or username
                if parsed.get("password") is not None:
                    password = str(parsed["password"])
        except Exception:
            pass

    effective_ip = f"{ip}:{player_id}" if player_id else ip
    try:
        if login_checker is not None:
            status_code, payload = await login_checker(username, password, effective_ip)
        else:
            status_code, payload = await _default_login_checker(
                username, password, effective_ip, client_getter
            )
    except Exception as exc:
        return 503, {"error": "controller_unavailable", "detail": str(exc)}, False

    blocked = status_code in (401, 403, 429)
    return status_code, dict(payload), blocked


async def _handle_oversize(
    request: Request,
    *,
    report_block: Callable[..., Awaitable[None]],
    ip: str,
) -> tuple[int, dict[str, Any], bool]:
    raw_body = await request.body()
    ok_body, val, http_status, err_detail, atk_type = parse_kv_put_payload(
        raw_body, request.headers.get("content-type")
    )
    if not ok_body:
        await report_block(
            atk_type,
            err_detail,
            tenant="bronze",
            path=request.url.path,
            client_ip=ip,
        )
        return http_status, {"error": atk_type, "detail": err_detail}, True
    return 200, {"status": "allowed", "bytes": len(val.encode("utf-8"))}, False


async def _handle_injection(
    request: Request,
    *,
    tenant_auth: Any,
    report_block: Callable[..., Awaitable[None]],
    ip: str,
) -> tuple[int, dict[str, Any], bool]:
    raw_body = await request.body()
    key = request.query_params.get("key")
    content_type = request.headers.get("content-type")

    if raw_body:
        if not validate_content_type(content_type):
            detail = f"Unexpected Content-Type '{content_type or ''}'; expected application/json"
            await report_block("injection", detail, tenant="bronze", path=request.url.path, client_ip=ip)
            return 415, {"error": "injection", "detail": detail}, True
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except Exception:
            detail = "Malformed JSON payload"
            await report_block("injection", detail, tenant="bronze", path=request.url.path, client_ip=ip)
            return 400, {"error": "injection", "detail": detail}, True

        if not isinstance(parsed, dict):
            detail = "JSON body must be an object"
            await report_block("injection", detail, tenant="bronze", path=request.url.path, client_ip=ip)
            return 400, {"error": "injection", "detail": detail}, True

        if "value" in parsed and "key" not in parsed:
            ok_body, _, http_status, err_detail, atk_type = parse_kv_put_payload(raw_body, content_type)
            if not ok_body:
                await report_block(atk_type, err_detail, tenant="bronze", path=request.url.path, client_ip=ip)
                return http_status, {"error": atk_type, "detail": err_detail}, True

        if key is None:
            for field in ("key", "payload", "input", "value"):
                if field in parsed:
                    key = str(parsed[field])
                    break

    ok_key, key_detail, atk_type = validate_kv_key(
        "" if key is None else str(key),
        caller_tenant="bronze",
        known_tenants=tenant_auth.known_tenants,
    )
    if not ok_key:
        await report_block(atk_type, key_detail, tenant="bronze", path=request.url.path, client_ip=ip)
        status_code = 403 if atk_type == "cross_tenant" else 400
        return status_code, {"error": atk_type, "detail": key_detail}, True

    return 200, {"status": "allowed", "key": str(key)}, False


async def execute_arena_attack(
    attack_type: str,
    request: Request,
    *,
    node_name: str,
    tenant_auth: Any,
    tenant_limiter: Any,
    fairness_limiter: ArenaFairnessLimiter,
    report_block: Callable[..., Awaitable[None]],
    client_getter: Callable[[], Awaitable[Any]],
    login_checker: Optional[Callable[[str, str, str], Awaitable[tuple[int, dict[str, Any]]]]] = None,
    attempt_recorder: Optional[Callable[[Optional[str], str, bool], Awaitable[dict[str, Any]]]] = None,
) -> JSONResponse:
    """Execute one arena attack request through real API/controller defences."""
    atk = str(attack_type or "").strip().lower()
    if atk not in ARENA_ATTACK_TYPES:
        return JSONResponse(
            status_code=400,
            content={"error": "invalid_attack_type", "detail": f"Unsupported attack type '{attack_type}'"},
        )

    player_id = (request.headers.get("x-player") or "").strip()
    if player_id and not fairness_limiter.allow(player_id):
        return _fairness_response(player_id, atk, node_name)

    ip = _client_ip(request)
    if atk == "flood":
        status_code, body, blocked = await _handle_flood(
            request,
            tenant_auth=tenant_auth,
            tenant_limiter=tenant_limiter,
            report_block=report_block,
            ip=ip,
        )
    elif atk == "bruteforce":
        status_code, body, blocked = await _handle_bruteforce(
            request,
            player_id=player_id,
            ip=ip,
            client_getter=client_getter,
            login_checker=login_checker,
        )
    elif atk == "oversize":
        status_code, body, blocked = await _handle_oversize(
            request,
            report_block=report_block,
            ip=ip,
        )
    else:
        status_code, body, blocked = await _handle_injection(
            request,
            tenant_auth=tenant_auth,
            report_block=report_block,
            ip=ip,
        )

    if attempt_recorder is not None:
        rec = await attempt_recorder(player_id or None, atk, blocked)
    else:
        rec = await _default_attempt_recorder(
            player_id or None, atk, blocked, node_name, client_getter
        )

    if rec.get("fairness_limited"):
        return _fairness_response(player_id, atk, node_name)

    body["attack_type"] = atk
    body["blocked"] = blocked
    body["player_id"] = player_id or None
    body["served_by"] = node_name
    return JSONResponse(status_code=status_code, content=body)
