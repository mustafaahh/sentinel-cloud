"""Unit tests for P34 controller /api/overview and /api/assistant/explain."""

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

from services.controller.app.assistant import ASSISTANT_TOPICS, explain_topic  # noqa: E402
from services.controller.app.overview import build_overview, compute_open_incidents  # noqa: E402
from services.controller.event_bus import EventStore, make_event  # noqa: E402


@dataclass
class _StubNode:
    name: str
    role: str
    zone: str
    state: str = "healthy"
    last_latency_ms: float = 12.0


class _StubMetricsCollector:
    def get_summary(self) -> dict[str, Any]:
        return {
            "rps": 42.5,
            "error_rate": 0.01,
            "p50_ms": 14.0,
            "p95_ms": 48.0,
            "p99_ms": 95.0,
            "cpu_percent": 31.5,
            "healthy_nodes": 3,
        }

    def get_history(self, seconds: int = 60) -> list[dict[str, Any]]:
        return [
            {"rps": 20.0, "p95_ms": 22.0, "cpu_percent": 18.0},
            {"rps": 42.5, "p95_ms": 48.0, "cpu_percent": 31.5},
        ]


class _StubSLA:
    def get_status(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "slos": {
                "availability": {"current": 99.95, "target": 99.9},
                "p95": {"current": 48.0, "target": 250.0},
            },
        }


class _StubHosting:
    def list_apps(self) -> list[dict[str, Any]]:
        return [{"name": "hello", "healthy_replicas": 3, "replicas": 3}]


class _StubChaos:
    def __init__(self, faults: list[dict[str, Any]]) -> None:
        self._faults = faults

    def get_active(self) -> list[dict[str, Any]]:
        return list(self._faults)


class _StubBus:
    def __init__(self, events: list[dict[str, Any]]) -> None:
        self.store = EventStore()
        for e in events:
            self.store.add(e)


def test_compute_open_incidents_pairs_and_resolutions():
    nodes = {
        "api-1": _StubNode("api-1", "api", "zone-a", "healthy"),
        "api-2": _StubNode("api-2", "api", "zone-b", "failed"),
        "storage-1": _StubNode("storage-1", "storage", "zone-a", "healthy"),
        "storage-2": _StubNode("storage-2", "storage", "zone-b", "healthy"),
    }
    events = [
        make_event("node_failed", "critical", "api-1 failed", node="api-1"),
        make_event("node_replaced", "info", "api-1 replaced", node="api-1"),
        make_event("node_failed", "critical", "api-2 failed", node="api-2"),
        make_event("sla_violation", "critical", "p95 high", data={"slo": "p95"}),
        make_event("sla_recovered", "info", "p95 ok", data={"slo": "p95"}),
        make_event("oom_killed", "critical", "noisy-1 OOM killed", node="noisy-1"),
    ]
    open_inc = compute_open_incidents(events, nodes=nodes, partition_active=False, sla_status="ok")
    types = {e["type"] for e in open_inc}
    assert types == {"node_failed", "oom_killed"}
    assert len(open_inc) == 2


@pytest.mark.asyncio
async def test_build_overview_and_assistant_explain_all_topics():
    nodes = {
        "api-1": _StubNode("api-1", "api", "zone-a", "healthy", 10.0),
        "api-2": _StubNode("api-2", "api", "zone-b", "healthy", 14.0),
        "api-3": _StubNode("api-3", "api", "zone-c", "suspect", 180.0),
        "storage-1": _StubNode("storage-1", "storage", "zone-a", "healthy", 6.0),
        "storage-2": _StubNode("storage-2", "storage", "zone-b", "healthy", 7.0),
        "storage-3": _StubNode("storage-3", "storage", "zone-c", "healthy", 8.0),
    }
    e1 = make_event("chaos_started", "warning", "Injected delay on api-3", node="api-3", data={"action": "delay"})
    e2 = make_event("node_suspect", "warning", "api-3 is suspect", node="api-3")
    bus = _StubBus([e1, e2])
    mc = _StubMetricsCollector()
    sla = _StubSLA()
    hosting = _StubHosting()
    chaos = _StubChaos([{"action": "delay", "node": "api-3", "remaining_s": 18}])

    async def fake_fs():
        return {
            "servers": [
                {"server": "chunk-1", "state": "alive", "used_bytes": 10 * 1024 * 1024},
            ],
            "under_replicated_count": 0,
        }

    async def fake_st():
        return {"nodes": {"storage-1": {"key_count": 120}}}

    async def fake_batch():
        return {"jobs": [{"id": "j1", "state": "running"}, {"id": "j2", "state": "completed"}]}

    overview = await build_overview(
        nodes=nodes,
        metrics_collector=mc,
        sla_engine=sla,
        event_bus=bus,
        hosting_manager=hosting,
        chaos_engine=chaos,
        partition_getter=lambda: {"active": False},
        fs_cluster_fetcher=fake_fs,
        storage_overview_fetcher=fake_st,
        batch_jobs_fetcher=fake_batch,
    )

    assert overview["total_nodes"] == 6
    assert overview["healthy_nodes"] == 5
    assert overview["nodes_by_role"]["api"]["total"] == 3
    assert overview["nodes_by_role"]["api"]["suspect"] == 1
    assert overview["availability_pct"] == 99.95
    assert overview["workloads"]["apps_count"] == 1
    assert overview["workloads"]["batch_running"] == 1
    assert overview["workloads"]["active"] == 2
    assert overview["open_incidents_count"] == 2
    assert [b["id"] for b in overview["health_bars"]] == [
        "compute_cpu",
        "storage_use",
        "network_latency",
        "gateway_load",
    ]
    assert len(overview["zones"]) == 3
    zone_c = [z for z in overview["zones"] if z["zone"] == "zone-c"][0]
    assert zone_c["status"] == "degraded"

    for topic in ASSISTANT_TOPICS:
        res = explain_topic(
            topic,
            overview=overview,
            events=bus.store.get_all(),
            history=mc.get_history(60),
            partition_state={"active": False},
        )
        assert res["topic"] == topic
        assert isinstance(res["text"], str) and len(res["text"]) > 20
        assert isinstance(res["provenance"], list) and len(res["provenance"]) > 0
        assert len(res["metric_names"]) >= 3
        assert e1["id"] in res["event_ids"] or e2["id"] in res["event_ids"]
        if topic == "recovery":
            assert res["approval"] is not None
            assert res["approval"]["endpoint"] == "/api/chaos/recover_all"
            assert res["approval"]["target"]
            assert res["approval"]["scope"]
            assert res["approval"]["rollback_note"]
        else:
            assert res["approval"] is None
