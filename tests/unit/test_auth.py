"""Unit tests for control-plane authentication, RBAC roles, JWT expiration, and audit log (P28)."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import jwt
import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (str(_root / "services" / "controller"), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import audit as audit_mod  # noqa: E402
import auth as auth_mod  # noqa: E402
from sentinel_common.config import get_security_config  # noqa: E402
from sentinel_common.service_auth import (  # noqa: E402
    DEFAULT_DEV_JWT_SECRET,
    get_service_auth_headers,
)


def _bearer_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_pbkdf2_users_yaml_and_wrong_password_gives_401(monkeypatch):
    monkeypatch.setenv("JWT_SECRET", "unit-test-secret-0123456789abcdef")

    users = auth_mod.load_users()
    assert set(users.keys()) == {"viewer", "operator", "admin"}
    assert users["viewer"].role == "viewer"
    assert users["operator"].role == "operator"
    assert users["admin"].role == "admin"
    for rec in users.values():
        assert rec.password_hash.startswith("pbkdf2_sha256$")

    assert auth_mod.verify_password("viewer123", users["viewer"].password_hash) is True
    assert auth_mod.verify_password("wrongpass", users["viewer"].password_hash) is False

    # Wrong password -> 401
    with pytest.raises(auth_mod.HTTPException) as exc_bad_pw:
        auth_mod.login_user("viewer", "wrong-password")
    assert exc_bad_pw.value.status_code == 401

    # Unknown user -> 401
    with pytest.raises(auth_mod.HTTPException) as exc_no_user:
        auth_mod.login_user("unknown", "viewer123")
    assert exc_no_user.value.status_code == 401

    # Valid login returns JWT containing username and role
    res = auth_mod.login_user("operator", "operator123")
    assert res["username"] == "operator"
    assert res["role"] == "operator"
    assert res["token_type"] == "bearer"
    decoded = auth_mod.decode_access_token(res["access_token"])
    assert decoded == auth_mod.AuthUser(username="operator", role="operator")


def test_viewer_kill_gives_403_and_operator_can(monkeypatch):
    monkeypatch.setenv("JWT_SECRET", "unit-test-secret-0123456789abcdef")

    viewer_token = auth_mod.login_user("viewer", "viewer123")["access_token"]
    operator_token = auth_mod.login_user("operator", "operator123")["access_token"]
    admin_token = auth_mod.login_user("admin", "admin123")["access_token"]

    # Missing token -> 401
    with pytest.raises(auth_mod.HTTPException) as exc_missing:
        auth_mod.authorize_headers({}, min_role="viewer")
    assert exc_missing.value.status_code == 401

    # Viewer can access viewer GET dependencies
    v_user = auth_mod.authorize_headers(_bearer_headers(viewer_token), min_role="viewer")
    assert v_user.role == "viewer"

    # Viewer pressing kill / chaos (operator actions) -> 403
    req_viewer = auth_mod.Request(headers=_bearer_headers(viewer_token))
    resolved_viewer = auth_mod.get_current_user(req_viewer)
    assert req_viewer.state.auth_user == "viewer"
    assert req_viewer.state.auth_role == "viewer"
    with pytest.raises(auth_mod.HTTPException) as exc_viewer_kill:
        auth_mod.require_operator(resolved_viewer)
    assert exc_viewer_kill.value.status_code == 403

    with pytest.raises(auth_mod.HTTPException) as exc_viewer_hdr:
        auth_mod.authorize_headers(_bearer_headers(viewer_token), min_role="operator")
    assert exc_viewer_hdr.value.status_code == 403

    # Operator can use kill / chaos actions, but gets 403 on admin actions
    req_operator = auth_mod.Request(headers=_bearer_headers(operator_token))
    resolved_operator = auth_mod.get_current_user(req_operator)
    assert auth_mod.require_operator(resolved_operator).username == "operator"
    assert auth_mod.authorize_headers(_bearer_headers(operator_token), min_role="operator").role == "operator"

    with pytest.raises(auth_mod.HTTPException) as exc_op_admin:
        auth_mod.require_admin(resolved_operator)
    assert exc_op_admin.value.status_code == 403

    # Admin can access admin endpoints (config, apps, audit)
    req_admin = auth_mod.Request(headers=_bearer_headers(admin_token))
    resolved_admin = auth_mod.get_current_user(req_admin)
    assert auth_mod.require_admin(resolved_admin).username == "admin"


def test_expired_token_fails(monkeypatch):
    secret = "unit-test-secret-0123456789abcdef"
    monkeypatch.setenv("JWT_SECRET", secret)

    now = int(time.time())
    expired_token = jwt.encode(
        {
            "sub": "operator",
            "username": "operator",
            "role": "operator",
            "iat": now - 120,
            "exp": now - 10,
        },
        secret,
        algorithm="HS256",
    )

    with pytest.raises(auth_mod.HTTPException) as exc_exp:
        auth_mod.decode_access_token(expired_token)
    assert exc_exp.value.status_code == 401
    assert "expired" in str(exc_exp.value.detail).lower()

    req = auth_mod.Request(headers=_bearer_headers(expired_token))
    with pytest.raises(auth_mod.HTTPException) as exc_req:
        auth_mod.get_current_user(req)
    assert exc_req.value.status_code == 401

    ws = auth_mod.WebSocket()
    assert auth_mod.authenticate_websocket(ws, expired_token) is None
    assert auth_mod.authenticate_websocket(ws, None) is None

    valid_token = auth_mod.create_access_token("viewer", "viewer")
    assert auth_mod.authenticate_websocket(ws, valid_token) == auth_mod.AuthUser("viewer", "viewer")


def test_security_config_jwt_warning_and_service_auth(monkeypatch, capsys):
    sec = get_security_config()
    assert sec["enabled"] is True
    assert sec["token_minutes"] == 60

    monkeypatch.delenv("JWT_SECRET", raising=False)
    auth_mod._warned_secrets.clear()
    secret = auth_mod.get_jwt_secret(warn=True)
    assert secret == DEFAULT_DEV_JWT_SECRET
    err = capsys.readouterr().err
    assert "WARNING" in err and "JWT_SECRET" in err

    # Stdlib HS256 service token is accepted by controller decoder
    svc_headers = get_service_auth_headers("api-1")
    user = auth_mod.authorize_headers(svc_headers, min_role="operator")
    assert user.username == "service:api-1"
    assert user.role == "operator"


def test_audit_logger_jsonl_and_limit(tmp_path: Path):
    log_file = tmp_path / "audit.log"
    al = audit_mod.AuditLogger(log_path=log_file)

    assert al.read(limit=10) == []

    al.record(user="viewer", role="viewer", ip="127.0.0.1", method="POST", path="/api/chaos/delay", status=403)
    al.record(user="operator", role="operator", ip="127.0.0.1", method="POST", path="/api/nodes/api-1/kill", status=200)
    al.record(user="admin", role="admin", ip="10.0.0.5", method="POST", path="/api/config/cache", status=200)

    raw_lines = log_file.read_text(encoding="utf-8").splitlines()
    assert len(raw_lines) == 3
    for line in raw_lines:
        parsed = json.loads(line)
        assert set(parsed.keys()) == {"time", "user", "role", "ip", "method", "path", "status"}

    latest = al.read(limit=2)
    assert len(latest) == 2
    assert latest[0]["user"] == "admin"
    assert latest[0]["path"] == "/api/config/cache"
    assert latest[1]["user"] == "operator"
    assert latest[1]["status"] == 200
