"""Unit tests for SLA / SLO engine, error budgets, burn rates, events, and reports (P26)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any, Dict, List

import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (str(_root / "services" / "controller"), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from app.metrics_collector import MetricsCollector  # noqa: E402
from app.sla_engine import SLAConfig, SLAEngine  # noqa: E402
from event_bus import EventBus, make_event  # noqa: E402
from sentinel_common.config import get_sla_config  # noqa: E402


@dataclass
class _DummyNode:
    name: str
    role: str = "api"
    state: str = "healthy"


def _make_engine(tmp_path: Path, config: SLAConfig | None = None) -> tuple[MetricsCollector, EventBus, SLAEngine]:
    bus = EventBus(log_path=str(tmp_path / "events.log"))
    collector = MetricsCollector(node_getter=lambda: {}, buffer_size=900)
    cfg = config or SLAConfig(
        availability=99.9,
        p95_ms=250.0,
        p99_ms=500.0,
        window_s=600,
        penalty_per_violation_minute=10.0,
    )
    engine = SLAEngine(
        metrics_collector=collector,
        event_bus=bus,
        config=cfg,
    )
    return collector, bus, engine


def _push_bucket_point(
    collector: MetricsCollector,
    ts: float,
    req: float,
    err: float,
    fast_le_25ms: float,
    le_250ms: float,
    le_500ms: float,
) -> None:
    collector.history_buffer.append({
        "timestamp": ts,
        "rps": req,
        "error_rate": err / req if req > 0 else 0.0,
        "requests": req,
        "errors": err,
        "elapsed_s": 1.0,
        "p95_ms": 20.0,
        "p99_ms": 40.0,
    })
    collector._bucket_history.append((
        ts,
        {
            0.025: fast_le_25ms,
            0.25: le_250ms,
            0.5: le_500ms,
            float("inf"): req,
        },
    ))


def test_config_yaml_has_sla_settings() -> None:
    cfg = get_sla_config(_root / "config.yaml")
    assert cfg["availability"] == 99.9
    assert cfg["p95_ms"] == 250.0
    assert cfg["p99_ms"] == 500.0
    assert cfg["window_s"] == 600
    assert cfg["penalty_per_violation_minute"] == 10.0


def test_sla_perfect_traffic(tmp_path: Path) -> None:
    collector, bus, engine = _make_engine(tmp_path)
    t0 = 10_000.0
    for i in range(60):
        _push_bucket_point(collector, t0 + i, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
        snap = engine.evaluate(now=t0 + i)

    assert snap["status"] == "ok"
    assert snap["total_requests"] == 6000.0
    assert snap["total_failures"] == 0.0
    assert snap["violation_minutes"] == 0.0
    assert snap["penalty"] == 0.0

    avail = snap["slos"]["availability"]
    assert avail["current"] == 100.0
    assert avail["target"] == 99.9
    assert avail["budget_remaining_pct"] == 100.0
    assert avail["burn_rate"] == 0.0
    assert avail["status"] == "ok"

    assert snap["slos"]["p95"]["status"] == "ok"
    assert snap["slos"]["p95"]["current"] <= 25.0
    assert snap["slos"]["p99"]["status"] == "ok"
    assert bus.store.get_all() == []


def test_sla_borderline_burn_rate_and_low_budget_warnings(tmp_path: Path) -> None:
    # Case A: burn rate > 2 in last 60s while 600s rolling availability stays >= 99.9%
    collector_a, bus_a, engine_a = _make_engine(tmp_path)
    t0 = 20_000.0
    for i in range(540):
        _push_bucket_point(collector_a, t0 + i, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
    for i in range(540, 600):
        # 0.3% error rate in last 60s => burn_rate = 0.003 / 0.001 = 3.0; total errors = 18/60000 => 99.97%
        _push_bucket_point(collector_a, t0 + i, req=100.0, err=0.3, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
    snap_a = engine_a.evaluate(now=t0 + 599)

    avail_a = snap_a["slos"]["availability"]
    assert avail_a["current"] == 99.97
    assert avail_a["burn_rate"] == 3.0
    assert avail_a["budget_remaining_pct"] == 70.0
    assert avail_a["status"] == "warning"
    assert snap_a["status"] == "warning"
    assert bus_a.store.get_all() == []

    # Case B: remaining error budget < 25% while burn rate <= 2 and availability >= 99.9%
    collector_b, bus_b, engine_b = _make_engine(tmp_path)
    for i in range(600):
        # 0.08% error rate across full window => 99.92% avail, 20% budget left, burn_rate = 0.8
        _push_bucket_point(collector_b, t0 + i, req=100.0, err=0.08, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
    snap_b = engine_b.evaluate(now=t0 + 599)

    avail_b = snap_b["slos"]["availability"]
    assert avail_b["current"] == 99.92
    assert avail_b["burn_rate"] == 0.8
    assert avail_b["budget_remaining_pct"] == 20.0
    assert avail_b["status"] == "warning"
    assert bus_b.store.get_all() == []


def test_sla_violated_recovery_and_penalty_tracking(tmp_path: Path) -> None:
    collector, bus, engine = _make_engine(tmp_path)
    t0 = 30_000.0

    # 10s healthy traffic
    for i in range(10):
        _push_bucket_point(collector, t0 + i, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
        engine.evaluate(now=t0 + i)

    # Chaos drop 30% starts at t0 + 10
    bus.publish(make_event(
        "chaos_started",
        "info",
        "Chaos drop (30%, 20s) started",
        data={"action": "drop", "pct": 30, "fault_id": "chaos_drop1", "evaluated_at": t0 + 10.0},
    ))

    # 30s at 30% failure rate -> 31s total violated span when evaluated from t0+11 to t0+41
    for i in range(10, 41):
        _push_bucket_point(collector, t0 + i, req=100.0, err=30.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
        snap = engine.evaluate(now=t0 + i)

    avail = snap["slos"]["availability"]
    assert avail["status"] == "violated"
    assert avail["budget_remaining_pct"] == 0.0
    assert avail["burn_rate"] > 100.0
    assert snap["status"] == "violated"
    assert snap["violation_minutes"] == pytest.approx(0.5, abs=0.02)
    assert snap["penalty"] == pytest.approx(5.0, abs=0.2)

    events = bus.store.get_all()
    viol_events = [e for e in events if e["type"] == "sla_violation"]
    assert len(viol_events) == 1
    assert viol_events[0]["severity"] == "critical"
    assert viol_events[0]["data"]["slo"] == "availability"

    # Advance 600s of healthy traffic so the 30s failure burst ages out of the 600s window
    for i in range(41, 650):
        _push_bucket_point(collector, t0 + i, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
        snap_rec = engine.evaluate(now=t0 + i)

    assert snap_rec["status"] == "ok"
    assert snap_rec["slos"]["availability"]["status"] == "ok"
    rec_events = [e for e in bus.store.get_all() if e["type"] == "sla_recovered"]
    assert len(rec_events) == 1
    assert rec_events[0]["severity"] == "info"
    assert snap_rec["penalty"] > 0.0

    # Penalty stops increasing after recovery
    penalty_at_recovery = snap_rec["penalty"]
    _push_bucket_point(collector, t0 + 650, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
    snap_later = engine.evaluate(now=t0 + 650)
    assert snap_later["penalty"] == penalty_at_recovery


def test_sla_latency_p95_p99_with_prometheus_scrape(tmp_path: Path) -> None:
    nodes = {"api-1": _DummyNode(name="api-1")}
    state = {"req": 0.0, "err": 0.0, "b025": 0.0, "b250": 0.0, "b500": 0.0, "b1000": 0.0}

    async def fake_scrape(_node: str) -> str:
        return (
            f'http_requests_total{{status="200"}} {state["req"] - state["err"]}\n'
            f'http_requests_total{{status="503"}} {state["err"]}\n'
            f'http_request_duration_seconds_bucket{{le="0.025"}} {state["b025"]}\n'
            f'http_request_duration_seconds_bucket{{le="0.25"}} {state["b250"]}\n'
            f'http_request_duration_seconds_bucket{{le="0.5"}} {state["b500"]}\n'
            f'http_request_duration_seconds_bucket{{le="1.0"}} {state["b1000"]}\n'
            f'http_request_duration_seconds_bucket{{le="+Inf"}} {state["req"]}\n'
        )

    import asyncio

    async def _run() -> None:
        collector = MetricsCollector(node_getter=lambda: nodes, http_getter=fake_scrape, buffer_size=60)
        bus = EventBus(log_path=str(tmp_path / "events.log"))
        engine = SLAEngine(metrics_collector=collector, event_bus=bus, config=SLAConfig())

        await collector.scrape_tick()  # baseline
        # Inject slow tick: 100 requests all between 0.5s and 1.0s => p95 & p99 > 500ms
        state["req"] += 100.0
        state["b1000"] += 100.0
        await collector.scrape_tick()

        snap = engine.evaluate()
        assert snap["slos"]["p95"]["status"] == "violated"
        assert snap["slos"]["p99"]["status"] == "violated"
        assert snap["slos"]["p95"]["current"] > 250.0
        assert snap["slos"]["p99"]["current"] > 500.0
        assert snap["slos"]["p95"]["budget_remaining_pct"] == 0.0
        types = [e["data"]["slo"] for e in bus.store.get_all() if e["type"] == "sla_violation"]
        assert "p95" in types and "p99" in types

    asyncio.run(_run())


def test_sla_report_incidents_mttd_mttr_and_markdown(tmp_path: Path) -> None:
    collector, bus, engine = _make_engine(tmp_path)
    t0 = 40_000.0
    iso0 = datetime.fromtimestamp(t0, tz=timezone.utc).isoformat()
    iso2 = datetime.fromtimestamp(t0 + 2, tz=timezone.utc).isoformat()
    iso22 = datetime.fromtimestamp(t0 + 22, tz=timezone.utc).isoformat()

    bus.publish({
        "id": "e1", "ts": iso0, "type": "chaos_started", "severity": "info", "node": None,
        "message": "drop started", "data": {"action": "drop", "fault_id": "f1", "evaluated_at": t0},
    })
    bus.publish({
        "id": "e2", "ts": iso2, "type": "sla_violation", "severity": "critical", "node": None,
        "message": "availability violated", "data": {"slo": "availability", "evaluated_at": t0 + 2.0},
    })
    bus.publish({
        "id": "e3", "ts": iso22, "type": "sla_recovered", "severity": "info", "node": None,
        "message": "availability recovered", "data": {"slo": "availability", "evaluated_at": t0 + 22.0},
    })
    bus.publish({
        "id": "e4", "ts": iso0, "type": "node_suspect", "severity": "warning", "node": "api-2",
        "message": "suspect", "data": {"evaluated_at": t0 + 100.0},
    })
    bus.publish({
        "id": "e5", "ts": iso2, "type": "node_failed", "severity": "critical", "node": "api-2",
        "message": "failed", "data": {"evaluated_at": t0 + 103.0},
    })
    bus.publish({
        "id": "e6", "ts": iso22, "type": "node_replaced", "severity": "info", "node": "api-2",
        "message": "replaced", "data": {"mttd_s": 3.0, "mttr_s": 8.0, "evaluated_at": t0 + 111.0},
    })

    _push_bucket_point(collector, t0 + 120.0, req=100.0, err=0.0, fast_le_25ms=100.0, le_250ms=100.0, le_500ms=100.0)
    report = engine.get_report(now=t0 + 120.0)

    assert report["uptime_pct"] == 100.0
    assert report["incidents_count"] == 2
    assert report["avg_mttd_s"] == pytest.approx(2.5, abs=0.01)  # avg(2.0, 3.0)
    assert report["avg_mttr_s"] == pytest.approx(14.0, abs=0.01)  # avg(20.0, 8.0)
    assert report["budget_used"]["availability"] == 0.0

    md = engine.get_report_markdown(now=t0 + 120.0)
    assert "# Sentinel Cloud SLA Report" in md
    assert "SLO Breakdown" in md
    assert "Incidents (2)" in md
    assert "sla_violation" in md
    assert "node_failed" in md


def test_sla_payload_shapes_and_non_bucket_latency_fallback(tmp_path: Path) -> None:
    collector, bus, engine = _make_engine(tmp_path)
    t0 = 50_000.0
    # Synthetic points without bucket history (fallback path)
    for i in range(10):
        collector.history_buffer.append({
            "timestamp": t0 + i,
            "rps": 50.0,
            "error_rate": 0.0,
            "requests": 50.0,
            "errors": 0.0,
            "elapsed_s": 1.0,
            "p95_ms": 320.0,  # exceeds 250ms target
            "p99_ms": 420.0,  # within 500ms target
        })

    data = engine.get_status(now=t0 + 9)
    assert data["status"] == "violated"
    assert data["slos"]["p95"]["status"] == "violated"
    assert data["slos"]["p99"]["status"] == "ok"
    for slo_name in ("availability", "p95", "p99"):
        entry = data["slos"][slo_name]
        for key in ("current", "target", "budget_remaining_pct", "burn_rate", "status"):
            assert key in entry

    rep = engine.get_report(now=t0 + 9)
    for key in ("uptime", "incidents", "avg_mttd_s", "avg_mttr_s", "budget_used", "penalty"):
        assert key in rep
    assert rep["incidents_count"] == 1
    assert rep["incidents"][0]["slo"] == "p95"

    md = engine.get_report_markdown(now=t0 + 9)
    assert "# Sentinel Cloud SLA Report" in md
    assert "p95" in md
