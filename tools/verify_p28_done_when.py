"""Live DONE WHEN verification for P28 (control-plane auth, RBAC, WS token, audit log, and tools).

Verifies against the running controller on http://localhost:9000:
1. Public endpoints (/health, /api/auth/login) stay open without a token.
2. Protected endpoints return 401 without a token and 401 on wrong password / expired token.
3. Viewer can use GET endpoints, gets 403 on POST /api/chaos/*, /kill, /api/config/*, GET /api/audit.
4. Operator can use POST /api/chaos/* and GET endpoints, gets 403 on POST /api/config/* and GET /api/audit.
5. Admin can update config (POST /api/config/*) and read GET /api/audit?limit=...
6. WebSocket /ws rejects missing/bad tokens and accepts ?token=<jwt>.
7. Audit log records every non-GET request with (time, user, role, ip, method, path, status) showing who did what.
8. Earlier tools work after logging in via tools/auth.py.
"""

from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.parse

import httpx
import jwt

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_token  # noqa: E402

CTRL_URL = os.environ.get("CONTROLLER_URL", "http://localhost:9000").rstrip("/")


def _ws_handshake(ws_url: str) -> tuple[str, dict | None]:
    parsed = urllib.parse.urlparse(ws_url)
    host = parsed.hostname or "localhost"
    port = parsed.port or 9000
    path = parsed.path or "/ws"
    if parsed.query:
        path += "?" + parsed.query

    sock = socket.create_connection((host, port), timeout=5.0)
    try:
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        sock.sendall(req.encode("ascii"))
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = sock.recv(1024)
            if not chunk:
                break
            resp += chunk
        status_line = resp.split(b"\r\n", 1)[0].decode("utf-8", errors="ignore")
        if "101" not in status_line:
            return status_line, None

        header_end = resp.find(b"\r\n\r\n") + 4
        buf = bytearray(resp[header_end:])

        def _read_exact(n: int) -> bytes:
            while len(buf) < n:
                chunk = sock.recv(4096)
                if not chunk:
                    raise EOFError("ws closed")
                buf.extend(chunk)
            out = bytes(buf[:n])
            del buf[:n]
            return out

        b1, b2 = _read_exact(2)
        plen = b2 & 0x7F
        if plen == 126:
            plen = int.from_bytes(_read_exact(2), "big")
        elif plen == 127:
            plen = int.from_bytes(_read_exact(8), "big")
        if b2 & 0x80:
            _ = _read_exact(4)
        payload = _read_exact(plen)
        return status_line, json.loads(payload.decode("utf-8"))
    finally:
        sock.close()


def main() -> int:
    with httpx.Client(base_url=CTRL_URL, timeout=10.0) as client:
        # 1. Public /health stays open; protected endpoints reject missing token
        r_health = client.get("/health")
        assert r_health.status_code == 200 and r_health.json()["status"] == "ok", r_health.text
        assert client.get("/api/nodes").status_code == 401
        assert client.post("/api/chaos/recover_all").status_code == 401

        # 2. Wrong password -> 401
        r_bad = client.post("/api/auth/login", json={"username": "viewer", "password": "wrong"})
        assert r_bad.status_code == 401, r_bad.text

        # 3. Log in as viewer, operator, admin via tools.auth.get_token()
        viewer_tok = get_token(CTRL_URL, "viewer", "viewer123")
        operator_tok = get_token(CTRL_URL, "operator", "operator123")
        admin_tok = get_token(CTRL_URL, "admin", "admin123")

        viewer_hdr = {"Authorization": f"Bearer {viewer_tok}"}
        operator_hdr = {"Authorization": f"Bearer {operator_tok}"}
        admin_hdr = {"Authorization": f"Bearer {admin_tok}"}

        # 4. Expired token fails with 401
        secret = os.environ.get("JWT_SECRET", "").strip() or "sentinel-dev-jwt-secret-change-in-production"
        now = int(time.time())
        expired_tok = jwt.encode(
            {"sub": "operator", "username": "operator", "role": "operator", "iat": now - 120, "exp": now - 10},
            secret,
            algorithm="HS256",
        )
        r_exp = client.get("/api/nodes", headers={"Authorization": f"Bearer {expired_tok}"})
        assert r_exp.status_code == 401, r_exp.text

        # 5. Viewer can GET, gets 403 on chaos / kill / config / audit
        assert client.get("/api/nodes", headers=viewer_hdr).status_code == 200
        assert client.get("/api/sla", headers=viewer_hdr).status_code == 200
        r_v_chaos = client.post("/api/chaos/delay", json={"node": "api-1", "delay_ms": 50, "duration_s": 1}, headers=viewer_hdr)
        assert r_v_chaos.status_code == 403, f"Expected 403 for viewer chaos, got {r_v_chaos.status_code}"
        r_v_kill = client.post("/api/nodes/api-1/kill", headers=viewer_hdr)
        assert r_v_kill.status_code == 403, f"Expected 403 for viewer kill, got {r_v_kill.status_code}"
        assert client.post("/api/config/cache", json={"enabled": True}, headers=viewer_hdr).status_code == 403
        assert client.get("/api/audit", headers=viewer_hdr).status_code == 403

        # 6. Operator can use chaos, gets 403 on config & audit
        r_op_chaos = client.post(
            "/api/chaos/delay",
            json={"node": "api-1", "delay_ms": 50, "duration_s": 1},
            headers=operator_hdr,
        )
        assert r_op_chaos.status_code == 200, r_op_chaos.text
        assert client.post("/api/chaos/recover_all", headers=operator_hdr).status_code == 200
        assert client.post("/api/config/cache", json={"enabled": True}, headers=operator_hdr).status_code == 403
        assert client.get("/api/audit", headers=operator_hdr).status_code == 403

        # 7. Admin can update config and read audit log
        r_cfg = client.post("/api/config/cache", json={"enabled": True, "ttl_s": 10}, headers=admin_hdr)
        assert r_cfg.status_code == 200, r_cfg.text

        # 8. WebSocket /ws requires ?token=
        ws_base = CTRL_URL.replace("http://", "ws://").replace("https://", "wss://")
        st_no_tok, _ = _ws_handshake(f"{ws_base}/ws")
        assert "101" not in st_no_tok, f"Expected WS rejection without token, got {st_no_tok}"
        st_bad_tok, _ = _ws_handshake(f"{ws_base}/ws?token=bad.jwt.token")
        assert "101" not in st_bad_tok, f"Expected WS rejection with bad token, got {st_bad_tok}"
        st_ok, snap = _ws_handshake(f"{ws_base}/ws?token={viewer_tok}")
        assert "101" in st_ok and snap and snap.get("type") == "snapshot", f"WS failed: {st_ok} {snap}"
        print(f"WebSocket /ws verified (rejected unauth, accepted ?token= with {len(snap['payload']['nodes'])} nodes).")

        # 9. Audit log shows who did what
        r_audit = client.get("/api/audit?limit=50", headers=admin_hdr)
        assert r_audit.status_code == 200, r_audit.text
        entries = r_audit.json()
        assert len(entries) >= 5
        for e in entries[:5]:
            assert {"time", "user", "role", "ip", "method", "path", "status"}.issubset(e.keys())

        assert any(
            e["user"] == "viewer" and e["role"] == "viewer" and e["path"] == "/api/chaos/delay" and e["status"] == 403
            for e in entries
        ), f"Missing viewer 403 audit entry: {entries[:10]}"
        assert any(
            e["user"] == "operator" and e["role"] == "operator" and e["path"] == "/api/chaos/delay" and e["status"] == 200
            for e in entries
        ), f"Missing operator 200 audit entry: {entries[:10]}"
        assert any(
            e["user"] == "admin" and e["role"] == "admin" and e["path"] == "/api/config/cache" and e["status"] == 200
            for e in entries
        ), f"Missing admin 200 audit entry: {entries[:10]}"
        print("Audit log verified: records viewer 403, operator 200, admin 200.")

    # 10. Verify earlier tools run with login
    for tool_cmd in (
        [sys.executable, str(Path(_repo_root) / "tools" / "verify_p26_done_when.py")],
        [sys.executable, str(Path(_repo_root) / "tools" / "verify_p25_done_when.py")],
    ):
        print(f"Running earlier tool: {' '.join(tool_cmd)}")
        proc = subprocess.run(tool_cmd, capture_output=True, text=True, timeout=120)
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr, file=sys.stderr)
            raise AssertionError(f"Tool failed: {tool_cmd}")
        print(f"Tool passed: {Path(tool_cmd[-1]).name}")

    print("ALL P28 DONE WHEN CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
