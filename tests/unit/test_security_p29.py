"""Unit tests for P29 security controls: tenant API keys, rate limits, validation, lockout, and summary."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (
    str(_root),
    str(_root / "services" / "common"),
    str(_root / "services" / "api" / "app"),
    str(_root / "services" / "controller"),
):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from sentinel_common.config import (  # noqa: E402
    get_api_key_map,
    get_cluster_config,
    get_security_config,
    get_tenants_config,
)
from services.api.app.security import (  # noqa: E402
    MAX_VALUE_BYTES,
    TenantAuthManager,
    TenantRateLimiter,
    parse_kv_put_payload,
    scope_key,
    validate_kv_key,
)
from services.controller.security import (  # noqa: E402
    LoginLockoutManager,
    SecurityTracker,
)


def test_config_yaml_tenants_security_and_cluster():
    cfg_path = _root / "config.yaml"
    cluster = get_cluster_config(cfg_path)
    assert cluster["api_cpu"] == 0.5
    assert cluster["api_mem_mb"] == 256

    tenants = get_tenants_config(cfg_path)
    assert set(tenants.keys()) == {"gold", "silver", "bronze"}
    assert tenants["gold"]["api_key"]
    assert tenants["silver"]["api_key"]
    assert tenants["bronze"]["api_key"]
    assert len({v["api_key"] for v in tenants.values()}) == 3

    key_map = get_api_key_map(cfg_path)
    assert key_map[tenants["gold"]["api_key"]] == "gold"

    sec = get_security_config(cfg_path)
    assert sec["enabled"] is True
    assert sec["rate_limit_per_s"]["gold"] > sec["rate_limit_per_s"]["silver"] > sec["rate_limit_per_s"]["bronze"]


def test_tenant_auth_and_key_prefix_isolation():
    mgr = TenantAuthManager(config_path=_root / "config.yaml")
    keys = {mgr.authenticate(info["api_key"]): info["api_key"] for info in get_tenants_config(_root / "config.yaml").values()}
    assert set(keys.keys()) == {"gold", "silver", "bronze"}
    assert mgr.authenticate(None) is None
    assert mgr.authenticate("") is None
    assert mgr.authenticate("wrong-key") is None

    assert scope_key("gold", "orders") == "gold:orders"
    assert scope_key("bronze", "orders") == "bronze:orders"
    assert scope_key("gold", "orders") != scope_key("bronze", "orders")


def test_per_tenant_token_bucket_rate_limiter():
    now = 100.0
    limiter = TenantRateLimiter(
        rates_per_tenant={"gold": 10.0, "bronze": 2.0},
        clock=lambda: now,
    )

    # Bronze starts with 2 tokens
    assert limiter.allow("bronze") is True
    assert limiter.allow("bronze") is True
    assert limiter.allow("bronze") is False

    # Gold has independent bucket with 10 tokens
    for _ in range(10):
        assert limiter.allow("gold") is True
    assert limiter.allow("gold") is False

    # After 0.5s, bronze refills 1 token (2/s * 0.5s = 1)
    now += 0.5
    assert limiter.allow("bronze") is True
    assert limiter.allow("bronze") is False


def test_kv_key_validation_and_payload_checks():
    known = {"gold", "silver", "bronze"}

    for valid in ("k1", "User_Profile-1.2", "a" * 64):
        ok, detail, atk = validate_kv_key(valid, caller_tenant="gold", known_tenants=known)
        assert ok is True and detail == "" and atk == ""

    for bad in ("", "a" * 65, "bad;drop", "a/b", "..", "foo..bar", "has space", "<script>"):
        ok, _, atk = validate_kv_key(bad, caller_tenant="gold", known_tenants=known)
        assert ok is False
        assert atk == "injection"

    ok_ct, _, atk_ct = validate_kv_key("gold:secret", caller_tenant="bronze", known_tenants=known)
    assert ok_ct is False
    assert atk_ct == "cross_tenant"

    # Content-Type & value size
    ok_put, val, status, _, _ = parse_kv_put_payload(b'{"value":"hello"}', "application/json; charset=utf-8")
    assert ok_put is True and val == "hello" and status == 200

    ok_bad_ct, _, status_ct, _, atk_bad_ct = parse_kv_put_payload(b'{"value":"hello"}', "text/plain")
    assert ok_bad_ct is False and status_ct == 415 and atk_bad_ct == "injection"

    ok_exact, _, status_exact, _, _ = parse_kv_put_payload(
        b'{"value":"' + (b"a" * MAX_VALUE_BYTES) + b'"}', "application/json"
    )
    assert ok_exact is True and status_exact == 200

    ok_over, _, status_over, _, atk_over = parse_kv_put_payload(
        b'{"value":"' + (b"a" * (MAX_VALUE_BYTES + 1)) + b'"}', "application/json"
    )
    assert ok_over is False and status_over == 413 and atk_over == "oversize"


def test_login_lockout_5_failures_60s_and_security_tracker():
    now = 1000.0
    mgr = LoginLockoutManager(max_failures=5, lockout_seconds=60.0, time_fn=lambda: now)

    for attempt in range(1, 5):
        locked, count, rem = mgr.record_failure("viewer", "10.0.0.1")
        assert locked is False
        assert count == attempt
        assert rem == 0.0
        assert mgr.is_locked("viewer", "10.0.0.1") == (False, 0.0)

    # 5th failure locks (viewer, 10.0.0.1) for 60s, while other IP or user stays unaffected
    locked, count, rem = mgr.record_failure("viewer", "10.0.0.1")
    assert locked is True
    assert count == 5
    assert rem == 60.0
    assert mgr.is_locked("viewer", "10.0.0.1")[0] is True
    assert mgr.is_locked("viewer", "10.0.0.2")[0] is False
    assert mgr.is_locked("operator", "10.0.0.1")[0] is False
    assert len(mgr.get_active_lockouts()) == 1

    # Expires after 60s
    now += 60.1
    assert mgr.is_locked("viewer", "10.0.0.1") == (False, 0.0)
    assert mgr.get_active_lockouts() == []

    # SecurityTracker counts by type & caps last 20 events
    tracker = SecurityTracker(max_events=20)
    for idx in range(25):
        t = ("flood", "bruteforce", "oversize", "injection", "cross_tenant")[idx % 5]
        tracker.record_block({"id": f"evt_{idx}", "type": "attack_blocked", "data": {"type": t}})

    summary = tracker.get_summary(lockouts=[])
    assert summary["total_blocked"] == 25
    assert summary["counts_by_type"] == {
        "flood": 5,
        "bruteforce": 5,
        "oversize": 5,
        "injection": 5,
        "cross_tenant": 5,
    }
    assert len(summary["last_blocked_events"]) == 20
    assert summary["last_blocked_events"][0]["id"] == "evt_24"


def _ensure_api_importable(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Import api.main, providing minimal fastapi/pydantic stubs if absent on host."""
    import importlib
    import importlib.util
    import json
    import types

    if importlib.util.find_spec("fastapi") is not None:
        return importlib.import_module("api.main")

    fastapi_mod = types.ModuleType("fastapi")
    responses_mod = types.ModuleType("fastapi.responses")
    pydantic_mod = types.ModuleType("pydantic")

    class _Response:
        def __init__(self, status_code: int = 200, content: Any = b"", media_type: str = "") -> None:
            self.status_code = status_code
            self.content = content
            self.media_type = media_type
            self.headers: dict[str, str] = {}

    class _JSONResponse(_Response):
        def __init__(self, status_code: int = 200, content: Any = None) -> None:
            super().__init__(
                status_code=status_code,
                content=json.dumps(content).encode("utf-8"),
                media_type="application/json",
            )
            self.payload = content

    class _Request:
        pass

    class _FastAPI:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def middleware(self, *_args: Any, **_kwargs: Any):
            return lambda fn: fn

        def get(self, *_args: Any, **_kwargs: Any):
            return lambda fn: fn

        def put(self, *_args: Any, **_kwargs: Any):
            return lambda fn: fn

        def post(self, *_args: Any, **_kwargs: Any):
            return lambda fn: fn

    class _BaseModel:
        pass

    fastapi_mod.FastAPI = _FastAPI  # type: ignore[attr-defined]
    fastapi_mod.Request = _Request  # type: ignore[attr-defined]
    fastapi_mod.Response = _Response  # type: ignore[attr-defined]
    responses_mod.JSONResponse = _JSONResponse  # type: ignore[attr-defined]
    pydantic_mod.BaseModel = _BaseModel  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "fastapi", fastapi_mod)
    monkeypatch.setitem(sys.modules, "fastapi.responses", responses_mod)
    monkeypatch.setitem(sys.modules, "pydantic", pydantic_mod)

    sys.modules.pop("api.main", None)
    return importlib.import_module("api.main")


class _StubRequest:
    """Minimal ASGI-like Request object for calling api.main KV handlers directly."""

    def __init__(
        self,
        path: str,
        headers: dict[str, str] | None = None,
        raw_body: bytes = b"",
    ) -> None:
        self.url = type("URL", (), {"path": path})()
        self.headers = {k.lower(): v for k, v in (headers or {}).items()}
        self.client = type("Client", (), {"host": "127.0.0.1"})()
        self._raw_body = raw_body

    async def body(self) -> bytes:
        return self._raw_body


class _StubResponse:
    def __init__(self) -> None:
        self.headers: dict[str, str] = {}


@pytest.mark.asyncio
async def test_api_kv_endpoints_security_and_tenant_isolation(monkeypatch):
    import json

    api_main = _ensure_api_importable(monkeypatch)
    QuorumNotMet = api_main.QuorumNotMet

    store: dict[str, dict[str, Any]] = {}
    blocked_calls: list[dict[str, Any]] = []

    async def fake_put(scoped_key: str, val: str):
        rec = {
            "key": scoped_key,
            "value": val,
            "version": {"api-test": 1},
            "ts": 1.0,
            "acks": 2,
            "nodes_answered": ["storage-1", "storage-2"],
            "quorum_met": True,
            "stale": False,
            "served_by": "api-test",
        }
        store[scoped_key] = rec
        return dict(rec)

    async def fake_get(scoped_key: str):
        if scoped_key not in store:
            raise QuorumNotMet("not found", nodes_answered=[], quorum_needed=2, not_found=True)
        return dict(store[scoped_key])

    async def fake_get_or_fetch(scoped_key: str, fetcher):
        return await fetcher(), "MISS"

    async def fake_invalidate(scoped_key: str):
        return True

    async def fake_report_block(attack_type: str, detail: str, **kwargs):
        blocked_calls.append({"attack_type": attack_type, "detail": detail, **kwargs})

    now = 1000.0
    monkeypatch.setattr(api_main.storage_client, "put", fake_put)
    monkeypatch.setattr(api_main.storage_client, "get", fake_get)
    monkeypatch.setattr(api_main.cache_client, "get_or_fetch", fake_get_or_fetch)
    monkeypatch.setattr(api_main.cache_client, "invalidate", fake_invalidate)
    monkeypatch.setattr(api_main, "_report_attack_blocked", fake_report_block)
    monkeypatch.setattr(api_main, "_report_checker_op", lambda **kw: None)
    monkeypatch.setattr(
        api_main,
        "tenant_limiter",
        TenantRateLimiter(rates_per_tenant={"gold": 50.0, "bronze": 2.0}, clock=lambda: now),
    )

    tenants = get_tenants_config(_root / "config.yaml")
    gold_hdr = {"X-API-Key": tenants["gold"]["api_key"]}
    bronze_hdr = {"X-API-Key": tenants["bronze"]["api_key"]}

    async def _get(key: str, headers: dict[str, str] | None = None) -> tuple[int, Any]:
        res = await api_main.kv_get(key, _StubRequest(f"/kv/{key}", headers=headers), _StubResponse())
        if isinstance(res, dict):
            return 200, res
        return res.status_code, res

    async def _put(
        key: str,
        *,
        json_body: dict[str, Any] | None = None,
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, Any]:
        hdrs = dict(headers or {})
        if json_body is not None:
            raw = json.dumps(json_body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        else:
            raw = content or b""
        res = await api_main.kv_put(key, _StubRequest(f"/kv/{key}", headers=hdrs, raw_body=raw))
        if isinstance(res, dict):
            return 200, res
        return res.status_code, res

    # 1. Missing/invalid API key -> 401 + cross_tenant event
    assert (await _get("secret"))[0] == 401
    assert (await _get("secret", headers={"X-API-Key": "bad-key"}))[0] == 401

    # 2. Gold writes key; bronze cannot read it (gets 404 due to <tenant>: prefix)
    put_status, put_data = await _put("secret", json_body={"value": "gold-secret"}, headers=gold_hdr)
    assert put_status == 200
    assert put_data["tenant"] == "gold"
    assert "gold:secret" in store
    assert (await _get("secret", headers=bronze_hdr))[0] == 404

    # 3. Cross-tenant explicit prefix and header spoofing -> 403
    assert (await _get("gold:secret", headers=bronze_hdr))[0] == 403
    assert (await _get("secret", headers={**gold_hdr, "X-Tenant": "bronze"}))[0] == 403

    # 4. Injection & oversize & bad content type
    assert (await _get("bad;sql", headers=gold_hdr))[0] == 400
    assert (
        await _put("k1", content=b"plain", headers={**gold_hdr, "Content-Type": "text/plain"})
    )[0] == 415
    assert (await _put("k1", json_body={"value": "x" * 5000}, headers=gold_hdr))[0] == 413

    # 5. Per-tenant rate limit on bronze (burst 2)
    now += 1.0  # refill bronze bucket to capacity 2
    assert (await _put("bk", json_body={"value": "1"}, headers=bronze_hdr))[0] == 200
    assert (await _get("bk", headers=bronze_hdr))[0] == 200
    assert (await _get("bk", headers=bronze_hdr))[0] == 429

    recorded_types = {c["attack_type"] for c in blocked_calls}
    assert {"cross_tenant", "injection", "oversize", "flood"}.issubset(recorded_types)
