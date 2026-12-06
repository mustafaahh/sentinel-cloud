"""Unit tests for P37 & P38 backend extensions (Batch cancel, Schedule, Security posture, Anomalies, Replay, Experiments, Public Status)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sys
import time

import pytest

_root = Path(__file__).resolve().parents[2]
_prev_sys_path = list(sys.path)
for _p in (
    str(_root),
    str(_root / "services" / "common"),
    str(_root / "services" / "controller"),
):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from services.batch_master.app.tracker import BatchTracker  # noqa: E402
from services.controller.app import auth as auth_mod  # noqa: E402
from services.controller.app.insights import (  # noqa: E402
    AnomalyManager,
    MetricsPersistence,
    build_public_status,
    load_experiment_results,
    parse_timestamp,
)
from services.controller.app.scheduler_store import ScheduledJobStore  # noqa: E402
from services.controller.security import LoginLockoutManager, SecurityTracker  # noqa: E402
from services.controller.app.security_posture import (  # noqa: E402
    RuntimeSecurityConfig,
    build_security_posture,
    build_tenants_overview,
)
from services.controller.event_bus import make_event  # noqa: E402

# Avoid shadowing top-level modules (e.g. api/app/security.py) in other test files.
_ctrl_dir_str = str(_root / "services" / "controller")
sys.path[:] = [p for p in _prev_sys_path]
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))
if str(_root / "services" / "common") not in sys.path:
    sys.path.insert(0, str(_root / "services" / "common"))


@dataclass
class _StubNode:
    name: str
    role: str
    zone: str
    state: str = "healthy"
    last_latency_ms: float = 8.0


def test_batch_tracker_cancel_job():
    tr = BatchTracker(enable_reduce=True)
    tr.record_heartbeat("worker-1", "zone-a", 0)
    file_meta = {
        "name": "sample.txt",
        "chunks": [{"chunk_id": "c1", "index": 0, "size_bytes": 100, "locations": ["chunk-1"]}],
    }
    job = tr.create_job("wordcount", "sample.txt", 1, file_meta, {"chunk-1": "zone-a"})
    task = tr.pull_next_task("worker-1", "zone-a")
    assert task is not None

    cancelled = tr.cancel_job(job["job_id"])
    assert cancelled["state"] == "cancelled"
    hb = tr.record_heartbeat("worker-1", "zone-a", 0)
    assert task["attempt_id"] in hb["cancel_tasks"]


def test_scheduled_job_store_persistence_and_validation(tmp_path):
    store_file = tmp_path / "scheduled_jobs.json"
    store = ScheduledJobStore(store_path=store_file)
    initial = store.list_jobs()
    assert len(initial) >= 4

    added = store.add_job("nightly-rollup", 2.0, "wed", "8:00")
    assert added["day"] == "WED"
    assert added["slot"] == "08:00"

    reloaded = ScheduledJobStore(store_path=store_file)
    assert any(j["id"] == added["id"] for j in reloaded.list_jobs())
    assert reloaded.delete_job(added["id"]) is True

    with pytest.raises(ValueError):
        store.add_job("bad", 1.0, "FUNDAY", "08:00")


def test_security_posture_tenants_and_token_rotation():
    lockout = LoginLockoutManager(max_failures=3, lockout_seconds=30.0)
    lockout.record_failure("alice", "10.0.0.1")
    lockout.record_failure("alice", "10.0.0.1")
    locked, attempts, _ = lockout.record_failure("alice", "10.0.0.1")
    assert locked is True
    assert attempts == 3

    tracker = SecurityTracker()
    evt = make_event(
        "attack_blocked",
        "warning",
        "Blocked flood",
        node="sentinel-gateway",
        data={"type": "flood", "tenant": "gold"},
    )
    tracker.record_block(evt)

    cfg = RuntimeSecurityConfig()
    cfg.apply_lockdown(True)
    assert cfg.snapshot()["lockdown_active"] is True
    cfg.toggle_tenant_isolation("bronze", isolate=True)
    assert "bronze" in cfg.snapshot()["isolated_tenants"]

    posture = build_security_posture(
        security_summary=tracker.get_summary(lockout.get_active_lockouts()),
        failed_login_stats=lockout.get_failed_login_stats(),
        session_summary={
            "active_admin_sessions": 1,
            "total_active_sessions": 2,
            "sessions": [],
            "token_generation": 1,
        },
        runtime_config=cfg.snapshot(),
        events=[evt],
    )
    assert posture["failed_logins"] == 3
    assert posture["active_lockouts_count"] == 1
    assert posture["blocked_requests_by_type"]["flood"] == 1
    assert posture["active_admin_sessions"] == 1
    assert "mfa" not in str(posture).lower()
    assert len(posture["last_20_findings"]) == 1

    tenants = build_tenants_overview(
        security_summary=tracker.get_summary([]),
        sla_snapshot={"status": "ok", "slos": {"availability": {"current": 99.98}}},
        runtime_config=cfg.snapshot(),
    )
    bronze = next(t for t in tenants["tenants"] if t["id"] == "bronze")
    assert bronze["isolated"] is True
    assert bronze["status"] == "isolated"

    prev_gen, prev_min_iat = auth_mod.get_token_generation()
    try:
        old_tok = auth_mod.create_access_token("admin", "admin")
        svc_tok = auth_mod.create_access_token("service:api-1", "operator")
        assert auth_mod.decode_access_token(old_tok).username == "admin"
        assert auth_mod.decode_access_token(svc_tok).username == "service:api-1"
        gen = auth_mod.rotate_token_generation()
        assert gen >= prev_gen + 1
        with pytest.raises(auth_mod.HTTPException) as exc:
            auth_mod.decode_access_token(old_tok)
        assert exc.value.status_code == 401
        # Internal service tokens remain valid and are excluded from interactive sessions
        assert auth_mod.decode_access_token(svc_tok).username == "service:api-1"
        new_tok = auth_mod.create_access_token("admin", "admin")
        assert auth_mod.decode_access_token(new_tok).username == "admin"
        sess_summary = auth_mod.get_active_sessions_summary()
        assert sess_summary["active_admin_sessions"] == 1
        assert sess_summary["total_active_sessions"] == 1
    finally:
        auth_mod.reset_token_generation(prev_gen, prev_min_iat)


def test_zscore_anomalies_and_metrics_persistence(tmp_path):
    now = 1_700_000_000.0
    points = [
        {
            "timestamp": now + i * 2,
            "time": f"t{i}",
            "rps": 20.0 + (i % 2),
            "p95_ms": 15.0 + (i % 3),
            "p99_ms": 25.0,
            "error_rate": 0.0,
            "cpu_percent": 18.0,
        }
        for i in range(15)
    ]
    points.append(
        {
            "timestamp": now + 32,
            "time": "t_spike",
            "rps": 220.0,
            "p95_ms": 480.0,
            "p99_ms": 900.0,
            "error_rate": 0.12,
            "cpu_percent": 94.0,
        }
    )

    mgr = AnomalyManager()
    anomalies = mgr.evaluate(points)
    assert len(anomalies) >= 3
    first_id = anomalies[0]["id"]
    assert mgr.set_status(first_id, "acknowledged")["status"] == "acknowledged"
    assert mgr.set_status(first_id, "dismissed")["status"] == "dismissed"

    mp = MetricsPersistence(log_path=tmp_path / "metrics.jsonl")
    nodes = {"api-1": _StubNode("api-1", "api", "zone-a", "healthy")}
    assert mp.maybe_persist(points[0], nodes, open_incidents_count=0) is True
    assert mp.maybe_persist({"timestamp": points[0]["timestamp"] + 1.0, "rps": 21.0}, nodes) is False
    assert mp.maybe_persist(points[-1], nodes, open_incidents_count=1) is True

    replay = mp.read_range(now - 5, now + 40)
    assert len(replay) == 2
    assert replay[1]["nodes"]["api-1"] == "healthy"
    assert parse_timestamp("2026-12-06T00:00:00Z") is not None


def test_experiments_csv_and_public_status():
    res = load_experiment_results()
    assert res["count"] >= 1
    assert any(f["name"] == "scaling_compare.csv" for f in res["files"])

    pub = build_public_status(
        overview={
            "ts": "2026-12-06T00:00:00Z",
            "total_nodes": 3,
            "healthy_nodes": 3,
            "nodes_by_role": {"api": {"healthy": 3, "total": 3}},
            "availability_pct": 99.99,
            "sla_status": "ok",
            "p95_ms": 12.0,
            "p99_ms": 20.0,
            "rps": 10.0,
            "workloads": {"apps_healthy": 0, "apps_count": 0},
            "zones": [{"zone": "zone-a", "status": "operational", "healthy": 3, "total": 3, "avg_latency_ms": 8.0}],
            "open_incidents": [],
            "critical_incidents_count": 0,
        },
        sla_snapshot={"status": "ok"},
        history=[{"time": "t0", "rps": 10.0, "p95_ms": 12.0}],
    )
    assert pub["status"] == "operational"
    assert pub["uptime_pct"] == 99.99
    assert len(pub["sparkline"]) == 1
