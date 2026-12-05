"""Unit tests for P33 Attack Arena: players, defences, fairness, canary p95, scoring, WS push."""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import threading
import types
from typing import Any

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

from services.api.app.arena_attack import (  # noqa: E402
    ArenaFairnessLimiter,
    execute_arena_attack,
)
from services.api.app.security import TenantAuthManager, TenantRateLimiter  # noqa: E402
from services.controller.app.arena import ArenaError, ArenaManager  # noqa: E402
from services.controller.app.arena_canary import ArenaCanary, compute_p95  # noqa: E402
from services.controller.event_bus import EventBus  # noqa: E402
from services.controller.security import LoginLockoutManager  # noqa: E402


class _StubRequest:
    def __init__(
        self,
        path: str,
        headers: dict[str, str] | None = None,
        raw_body: bytes = b"",
        query_params: dict[str, str] | None = None,
    ) -> None:
        self.url = type("URL", (), {"path": path})()
        self.headers = {k.lower(): v for k, v in (headers or {}).items()}
        self.client = type("Client", (), {"host": "10.0.0.5"})()
        self.query_params = dict(query_params or {})
        self._raw_body = raw_body

    async def body(self) -> bytes:
        return self._raw_body


def _decode_json_resp(resp: Any) -> dict[str, Any]:
    raw = resp.content if hasattr(resp, "content") else resp.body
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    return json.loads(raw)


def test_arena_join_leaderboard_top10_and_ws_push():
    pushes: list[dict[str, Any]] = []
    clock_now = 100.0
    mgr = ArenaManager(
        p95_target_ms=250.0,
        leaderboard_publisher=lambda payload: pushes.append(payload),
        clock=lambda: clock_now,
        time_fn=lambda: clock_now,
    )

    with pytest.raises(ArenaError):
        mgr.join("   ")
    with pytest.raises(ArenaError):
        mgr.join("bad<script>")

    players = [mgr.join(f"player-{i:02d}", now=clock_now + i) for i in range(12)]
    assert len(players) == 12
    assert len({p["player_id"] for p in players}) == 12

    for idx, p in enumerate(players):
        for _ in range(idx + 1):
            mgr.record_attempt(p["player_id"], "injection", blocked=True, now=clock_now)

    lb = mgr.get_leaderboard()
    assert lb["total_players"] == 12
    assert len(lb["leaderboard"]) == 10
    assert lb["leaderboard"][0]["handle"] == "player-11"
    assert lb["leaderboard"][0]["score"] == 12
    assert lb["leaderboard"][0]["rank"] == 1
    assert lb["leaderboard"][-1]["handle"] == "player-02"
    assert lb["site_status"] == "holding"
    assert len(pushes) >= 2
    assert len(pushes[-1]["leaderboard"]) == 10


def test_arena_fairness_limit_50_per_second():
    mono = 500.0
    mgr = ArenaManager(
        fairness_limit_per_s=50.0,
        clock=lambda: mono,
        time_fn=lambda: mono,
    )
    api_limiter = ArenaFairnessLimiter(rate_per_s=50.0, clock=lambda: mono)
    p = mgr.join("speedy")
    pid = p["player_id"]

    for _ in range(50):
        res = mgr.record_attempt(pid, "flood", blocked=True, now=mono)
        assert res["recorded"] is True
        assert res["fairness_limited"] is False
        assert api_limiter.allow(pid) is True

    over = mgr.record_attempt(pid, "flood", blocked=True, now=mono)
    assert over["recorded"] is False
    assert over["fairness_limited"] is True
    assert over["player"]["attempts"] == 50
    assert over["player"]["fairness_rejected"] == 1
    assert api_limiter.allow(pid) is False

    mono += 0.25  # 50 * 0.25 = 12.5 refilled tokens -> 12 allowed
    for _ in range(12):
        assert mgr.record_attempt(pid, "flood", blocked=True, now=mono)["recorded"] is True
        assert api_limiter.allow(pid) is True
    assert mgr.record_attempt(pid, "flood", blocked=True, now=mono)["fairness_limited"] is True


def test_canary_p95_scoring_impact_and_site_status_recovery():
    now = 1000.0
    mgr = ArenaManager(
        p95_target_ms=250.0,
        active_attack_window_s=3.0,
        canary_interval_s=0.5,
        canary_window_s=10.0,
        clock=lambda: now,
        time_fn=lambda: now,
    )
    p1 = mgr.join("alpha", now=now)
    p2 = mgr.join("idle", now=now)
    pid1, pid2 = p1["player_id"], p2["player_id"]

    # Baseline healthy canary sample
    st = mgr.process_canary_sample(True, 18.0, now=now)
    assert st["site_status"] == "holding"
    assert st["real_user_p95_ms"] == 18.0

    # Alpha attacks & gets 2 blocked attempts; idle does not attack
    mgr.record_attempt(pid1, "oversize", blocked=True, now=now)
    mgr.record_attempt(pid1, "oversize", blocked=True, now=now)

    # Spike canary above 250ms target for 2 ticks (1.0s) -> 1 rising-edge impact + 10 bonus pts
    now += 0.5
    st = mgr.process_canary_sample(True, 400.0, now=now)
    assert st["site_status"] == "under pressure"
    now += 0.5
    st = mgr.process_canary_sample(False, 450.0, now=now)
    assert st["site_status"] == "under pressure"
    assert st["availability_pct"] == 50.0  # 1 of 2 during-attack probes succeeded

    alpha = mgr.get_player(pid1)
    idle = mgr.get_player(pid2)
    assert alpha is not None and idle is not None
    assert alpha["blocked"] == 2
    assert alpha["impact"] == 1
    assert alpha["pressure_seconds"] == 1.0
    assert alpha["score"] == 12  # 2 blocked + 10 * 1s pressure
    assert idle["impact"] == 0 and idle["score"] == 0

    # Stop attacking and feed healthy samples past the 10s rolling window -> holding again
    now += 12.0
    for _ in range(5):
        now += 0.5
        st = mgr.process_canary_sample(True, 15.0, now=now)
    assert st["site_status"] == "holding"
    assert st["real_user_p95_ms"] == 15.0
    assert st["availability_pct"] == 50.0  # preserves recorded availability during attacks

    assert compute_p95([10.0, 20.0, 300.0]) == 300.0
    canary = ArenaCanary(p95_target_ms=250.0)
    assert canary.p95_target_ms == 250.0


@pytest.mark.asyncio
async def test_canary_tick_with_probe_fn():
    calls = 0

    async def fake_probe() -> tuple[bool, float]:
        nonlocal calls
        calls += 1
        return True, 22.5

    mgr = ArenaManager(p95_target_ms=250.0, probe_fn=fake_probe)
    status = await mgr.canary_tick(now=100.0)
    await mgr.close()
    assert calls == 1
    assert status["real_user_p95_ms"] == 22.5
    assert status["site_status"] == "holding"


@pytest.mark.asyncio
async def test_execute_arena_attack_all_types_and_defences():
    mono = 200.0
    mgr = ArenaManager(p95_target_ms=250.0, clock=lambda: mono, time_fn=lambda: mono)
    player = mgr.join("tester", now=mono)
    pid = player["player_id"]

    tenant_auth = TenantAuthManager(config_path=_root / "config.yaml")
    tenant_limiter = TenantRateLimiter(rates_per_tenant={"bronze": 2.0}, clock=lambda: mono)
    fairness_limiter = ArenaFairnessLimiter(rate_per_s=50.0, clock=lambda: mono)
    lockout_mgr = LoginLockoutManager(max_failures=5, lockout_seconds=60.0, time_fn=lambda: mono)
    reported_blocks: list[str] = []

    async def fake_report(attack_type: str, detail: str, **kwargs: Any) -> None:
        reported_blocks.append(attack_type)

    async def fake_login(username: str, password: str, client_ip: str) -> tuple[int, dict[str, Any]]:
        locked, rem = lockout_mgr.is_locked(username, client_ip)
        if locked:
            return 429, {"error": "bruteforce_locked", "remaining_s": rem}
        if password == "secret-ok":
            lockout_mgr.record_success(username, client_ip)
            return 200, {"status": "ok"}
        locked_now, _, rem_now = lockout_mgr.record_failure(username, client_ip)
        return 401, {"detail": "Invalid credentials", "locked": locked_now, "remaining_s": rem_now}

    async def fake_recorder(player_id: str | None, atk: str, blocked: bool) -> dict[str, Any]:
        return mgr.record_attempt(player_id, atk, blocked=blocked, now=mono)

    async def _call(atk: str, *, body: bytes = b"", headers: dict[str, str] | None = None, qp: dict[str, str] | None = None):
        hdrs = {"X-Player": pid, **(headers or {})}
        return await execute_arena_attack(
            atk,
            _StubRequest(f"/arena/attack/{atk}", headers=hdrs, raw_body=body, query_params=qp),
            node_name="api-test",
            tenant_auth=tenant_auth,
            tenant_limiter=tenant_limiter,
            fairness_limiter=fairness_limiter,
            report_block=fake_report,
            client_getter=lambda: None,  # type: ignore[arg-type, return-value]
            login_checker=fake_login,
            attempt_recorder=fake_recorder,
        )

    # 1. Flood: 2 allowed for bronze burst, 3rd blocked with 429
    assert (await _call("flood")).status_code == 200
    assert (await _call("flood")).status_code == 200
    r_flood = await _call("flood")
    assert r_flood.status_code == 429 and _decode_json_resp(r_flood)["blocked"] is True

    # 2. Bruteforce: 5 failures (401) -> 6th locked (429)
    for _ in range(5):
        r_bf = await _call("bruteforce", body=b'{"username":"victim","password":"bad"}', headers={"Content-Type": "application/json"})
        assert r_bf.status_code == 401
    r_locked = await _call("bruteforce", body=b'{"username":"victim","password":"bad"}', headers={"Content-Type": "application/json"})
    assert r_locked.status_code == 429 and _decode_json_resp(r_locked)["blocked"] is True

    # 3. Oversize: > 4KB blocked with 413, small JSON allowed with 200
    r_over = await _call("oversize", body=json.dumps({"value": "A" * 5000}).encode(), headers={"Content-Type": "application/json"})
    assert r_over.status_code == 413 and _decode_json_resp(r_over)["blocked"] is True
    assert (await _call("oversize", body=b'{"value":"ok"}', headers={"Content-Type": "application/json"})).status_code == 200

    # 4. Injection: bad key / cross-tenant / bad content-type blocked, valid key allowed
    assert (await _call("injection", body=b'{"key":"bad;DROP"}', headers={"Content-Type": "application/json"})).status_code == 400
    assert (await _call("injection", body=b'{"key":"gold:secret"}', headers={"Content-Type": "application/json"})).status_code == 403
    assert (await _call("injection", body=b"plain", headers={"Content-Type": "text/plain"})).status_code == 415
    assert (await _call("injection", qp={"key": "safe_key_1"})).status_code == 200

    # 5. Unknown attack type -> 400
    assert (await _call("unknown")).status_code == 400

    status = mgr.get_status(player_id=pid, now=mono)
    assert status["total_attempts"] == 15
    assert status["total_blocked"] == 11
    assert status["player"]["blocked"] == 11
    assert {"flood", "oversize", "injection", "cross_tenant"}.issubset(set(reported_blocks))

    mgr.reset()
    reset_status = mgr.get_status(player_id=pid, now=mono)
    assert reset_status["total_players"] == 0
    assert reset_status["total_attempts"] == 0
    assert reset_status["player"] is None


@pytest.mark.asyncio
async def test_api_main_arena_route_and_event_bus_cross_thread_ws_push(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # Verify EventBus wakes up asyncio WebSocket subscriber from a worker thread
    bus = EventBus(log_path=str(tmp_path / "events.log"))
    q = bus.subscribe()
    t = threading.Thread(
        target=lambda: bus.publish_message("arena_leaderboard", {"leaderboard": [{"rank": 1, "handle": "p1"}]})
    )
    t.start()
    t.join()
    msg = await asyncio.wait_for(q.get(), timeout=0.5)
    assert msg["type"] == "arena_leaderboard"
    assert msg["payload"]["leaderboard"][0]["handle"] == "p1"
    bus.unsubscribe(q)

    # Verify api/main.py imports cleanly without polluting global Prometheus registry
    if "api.main" in sys.modules:
        api_main = sys.modules["api.main"]
        resp = await api_main.arena_attack("invalid_type", _StubRequest("/arena/attack/invalid_type"))
        assert resp.status_code == 400
    else:
        import prometheus_client as real_prom

        prom_stub = types.ModuleType("prometheus_client")
        reg = real_prom.CollectorRegistry()
        prom_stub.Counter = lambda *a, **kw: real_prom.Counter(*a, **{**kw, "registry": reg})  # type: ignore[attr-defined]
        prom_stub.Histogram = lambda *a, **kw: real_prom.Histogram(*a, **{**kw, "registry": reg})  # type: ignore[attr-defined]
        prom_stub.Gauge = lambda *a, **kw: real_prom.Gauge(*a, **{**kw, "registry": reg})  # type: ignore[attr-defined]
        prom_stub.REGISTRY = reg  # type: ignore[attr-defined]
        prom_stub.generate_latest = lambda: real_prom.generate_latest(reg)  # type: ignore[attr-defined]
        prom_stub.CONTENT_TYPE_LATEST = real_prom.CONTENT_TYPE_LATEST  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "prometheus_client", prom_stub)
        try:
            if importlib.util.find_spec("fastapi") is None:
                from tests.unit.test_security_p29 import _ensure_api_importable
                api_main = _ensure_api_importable(monkeypatch)
            else:
                api_main = importlib.import_module("api.main")
            resp = await api_main.arena_attack("invalid_type", _StubRequest("/arena/attack/invalid_type"))
            assert resp.status_code == 400
        finally:
            sys.modules.pop("api.main", None)


def test_arena_site_and_nginx_routes():
    site_dir = _root / "services" / "sites" / "arena"
    html = (site_dir / "index.html").read_text(encoding="utf-8")
    css = (site_dir / "style.css").read_text(encoding="utf-8")
    js = (site_dir / "app.js").read_text(encoding="utf-8")
    assert "style.css" in html and "app.js" in html
    assert len(css.strip()) > 50
    for expected in ("/api/arena/join", "/api/arena/leaderboard", "/api/arena/status", "/arena/attack/", "X-Player", "pointerdown"):
        assert expected in js

    nginx_conf = (_root / "gateway" / "nginx.conf").read_text(encoding="utf-8")
    assert "location /api/arena/" in nginx_conf
    assert "location /arena/" in nginx_conf
    assert "X-Player" in nginx_conf
