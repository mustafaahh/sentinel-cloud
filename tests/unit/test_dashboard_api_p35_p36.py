"""Unit tests for P35 & P36 controller extensions."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sys
from typing import Any

import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (
    str(_root),
    str(_root / "services" / "common"),
    str(_root / "services" / "controller"),
):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from services.controller.app.chaos_engine import ChaosEngine, SUPPORTED_ACTIONS  # noqa: E402
from services.controller.app.fs_proxy import fetch_fs_file_detail, delete_fs_file  # noqa: E402
from services.controller.app.node_stats import parse_docker_stats  # noqa: E402
from services.controller.app.overview import build_overview, compute_open_incidents  # noqa: E402
from services.controller.app.storage_lab import _resolve_tenant_and_key  # noqa: E402
from services.controller.event_bus import EventBus, EventStore, make_event  # noqa: E402


@dataclass
class _StubNode:
    name: str
    role: str
    zone: str
    state: str = "healthy"
    last_latency_ms: float = 9.0


def test_parse_docker_stats_computes_cpu_and_memory():
    raw = {
        "cpu_stats": {
            "cpu_usage": {"total_usage": 300_000_000, "percpu_usage": [150_000_000, 150_000_000]},
            "system_cpu_usage": 2_000_000_000,
            "online_cpus": 2,
        },
        "precpu_stats": {
            "cpu_usage": {"total_usage": 100_000_000},
            "system_cpu_usage": 1_000_000_000,
        },
        "memory_stats": {
            "usage": 64 * 1024 * 1024,
            "limit": 256 * 1024 * 1024,
            "stats": {"inactive_file": 16 * 1024 * 1024},
        },
    }
    parsed = parse_docker_stats(raw)
    assert parsed["cpu_percent"] == 40.0
    assert parsed["memory_mb"] == 48.0
    assert parsed["memory_limit_mb"] == 256.0
    assert parsed["memory_pct"] == 18.8


def test_compute_open_incidents_excludes_acknowledged():
    nodes = {"api-1": _StubNode("api-1", "api", "zone-a", "failed")}
    e1 = make_event("node_failed", "critical", "api-1 failed", node="api-1")
    e2 = make_event("oom_killed", "critical", "noisy-1 OOM", node="noisy-1")

    all_open = compute_open_incidents([e1, e2], nodes=nodes)
    assert len(all_open) == 2

    filtered = compute_open_incidents([e1, e2], nodes=nodes, acknowledged_ids={e1["id"]})
    assert [e["id"] for e in filtered] == [e2["id"]]


@pytest.mark.asyncio
async def test_attack_wave_chaos_action(tmp_path):
    assert "attack_wave" in SUPPORTED_ACTIONS
    bus = EventBus(log_path=str(tmp_path / "events.log"))
    nodes = {"api-1": _StubNode("api-1", "api", "zone-a", "healthy")}
    seen_counts: list[int] = []

    async def fake_wave(count: int) -> dict[str, Any]:
        seen_counts.append(count)
        return {"total": count, "blocked": count - 1}

    engine = ChaosEngine(
        node_getter=lambda: nodes,
        event_bus=bus,
        attack_wave_runner=fake_wave,
    )
    res = await engine.apply("attack_wave", {"count": 12})
    assert res["status"] == "applied"
    assert res["action"] == "attack_wave"
    assert res["blocked"] == 11
    assert seen_counts == [12]
    assert len(engine.get_active()) == 1
    await engine.apply("recover_all", {})
    assert len(engine.get_active()) == 0


@pytest.mark.asyncio
async def test_build_overview_includes_cache_node():
    nodes = {"api-1": _StubNode("api-1", "api", "zone-a", "healthy")}
    bus = EventBus()

    class _MC:
        def get_summary(self):
            return {"rps": 10.0, "error_rate": 0.0, "p50_ms": 5.0, "p95_ms": 12.0, "p99_ms": 20.0, "cpu_percent": 15.0}

    class _SLA:
        def get_status(self):
            return {"status": "ok", "slos": {"availability": {"current": 100.0}, "p95": {"target": 250.0}}}

    class _Host:
        def list_apps(self):
            return []

    class _Chaos:
        def get_active(self):
            return []

    cache_node = {"name": "redis", "role": "cache", "zone": "zone-a", "state": "healthy", "memory_mb": 6.4}
    ov = await build_overview(
        nodes=nodes,
        metrics_collector=_MC(),
        sla_engine=_SLA(),
        event_bus=bus,
        hosting_manager=_Host(),
        chaos_engine=_Chaos(),
        partition_getter=lambda: {"active": False},
        cache_node=cache_node,
    )
    assert ov["cache_node"]["name"] == "redis"
    assert ov["cache_node"]["role"] == "cache"


def test_storage_lab_tenant_prefix_normalization():
    t1, k1, h1 = _resolve_tenant_and_key("demo")
    assert t1 == "gold"
    assert k1 == "demo"
    assert "X-API-Key" in h1

    t2, k2, h2 = _resolve_tenant_and_key("gold:demo")
    assert t2 == "gold"
    assert k2 == "demo"
    assert h2 == h1

    assert callable(fetch_fs_file_detail)
    assert callable(delete_fs_file)
