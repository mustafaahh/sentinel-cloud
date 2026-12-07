"""Unit tests for full Demo Reset (POST /api/reset) controller workflow."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import re
import sys
from typing import Any, Optional

import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (str(_root / "services" / "controller"), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import auth as auth_mod  # noqa: E402
from arena import ArenaManager  # noqa: E402
from autoscaler import Autoscaler, AutoscalerConfig  # noqa: E402
from chaos_engine import ChaosEngine  # noqa: E402
from checker import ConsistencyChecker  # noqa: E402
from demo_reset import execute_demo_reset  # noqa: E402
from event_bus import EventBus, make_event  # noqa: E402
from overview import compute_open_incidents  # noqa: E402
import partition_state  # noqa: E402
from vote_integrity import VoteIntegrityTracker  # noqa: E402
from vote_lab import VoteLabManager  # noqa: E402


@dataclass
class _StubNode:
    name: str
    zone: str
    state: str = "healthy"
    role: str = "api"
    last_latency_ms: float = 2.0
    consecutive_failures: int = 0
    first_failure_time: Optional[float] = None
    kill_time: Optional[float] = None
    failed_time: Optional[float] = None
    app_name: Optional[str] = None


class _FakeContainer:
    def __init__(self, name: str, status: str = "running", labels: Optional[dict[str, str]] = None) -> None:
        self.name = name
        self.status = status
        self.labels = dict(labels or {})
        self.started_count = 0
        self.removed = False

    def start(self) -> None:
        self.status = "running"
        self.started_count += 1

    def stop(self, timeout: int = 1) -> None:
        self.status = "exited"

    def remove(self, force: bool = True) -> None:
        self.removed = True


class _FakeContainersMgr:
    def __init__(self, items: list[_FakeContainer]) -> None:
        self.map: dict[str, _FakeContainer] = {c.name: c for c in items}

    def list(self, all: bool = True, filters: Optional[dict[str, str]] = None) -> list[_FakeContainer]:
        vals = list(self.map.values())
        if filters and "label" in filters:
            lbl = filters["label"]
            if "=" in lbl:
                k, v = lbl.split("=", 1)
                vals = [c for c in vals if c.labels.get(k) == v]
        return vals

    def get(self, name: str) -> _FakeContainer:
        if name not in self.map:
            raise KeyError(name)
        return self.map[name]


class _FakeDocker:
    def __init__(self, items: list[_FakeContainer]) -> None:
        self.containers = _FakeContainersMgr(items)


class _StubRampRunner:
    def __init__(self) -> None:
        self.stopped = False

    async def stop(self) -> None:
        self.stopped = True


def _build_harness(tmp_path: Path, containers: list[_FakeContainer]):
    fake_docker = _FakeDocker(containers)
    bus = EventBus(log_path=str(tmp_path / "events.log"))
    nodes: dict[str, _StubNode] = {}
    for c in containers:
        if c.labels.get("sentinel.managed") == "true":
            nodes[c.name] = _StubNode(
                name=c.name,
                zone=c.labels.get("sentinel.zone", "zone-a"),
                state="healthy" if c.status == "running" else "failed",
                role=c.labels.get("sentinel.role", "api"),
                consecutive_failures=0 if c.status == "running" else 3,
            )

    api_http_calls: list[tuple[str, dict[str, Any]]] = []
    storage_part_calls: list[tuple[str, dict[str, Any]]] = []

    async def _http_post(node: str, payload: dict[str, Any]) -> None:
        api_http_calls.append((node, payload))

    async def _storage_post(node: str, payload: dict[str, Any]) -> None:
        storage_part_calls.append((node, payload))

    async def _partition_notifier(groups: list, duration_s: float) -> None:
        if not groups:
            partition_state.clear_partition()
            for s in ("storage-1", "storage-2", "storage-3"):
                await _storage_post(s, {"blocked": []})
        else:
            partition_state.set_partition(groups, duration_s)
            for s in ("storage-1", "storage-2", "storage-3"):
                await _storage_post(s, {"blocked": partition_state.get_blocked_for(s, groups)})

    chaos = ChaosEngine(
        node_getter=lambda: nodes,
        event_bus=bus,
        docker_client=fake_docker,
        http_poster=_http_post,
        storage_poster=_storage_post,
        partition_notifier=_partition_notifier,
    )
    autoscaler = Autoscaler(
        config=AutoscalerConfig(min_replicas=2, max_replicas=8, desired_replicas=5),
        node_getter=lambda: nodes,
        event_bus=bus,
    )
    checker = ConsistencyChecker()
    vote_tracker = VoteIntegrityTracker(
        config_path=_root / "config.yaml",
        log_path=tmp_path / "votes.jsonl",
        persist=False,
    )
    vote_lab = VoteLabManager(
        vote_tracker=vote_tracker,
        storage_overview_fetcher=lambda: asyncio.sleep(0, result={"nodes": {}}),
        partition_getter=lambda: partition_state.get_partition(),
        storage_config_getter=lambda: {"n": 3, "w": 2, "r": 2, "mode": "strong"},
        node_getter=lambda: nodes,
    )
    arena = ArenaManager(p95_target_ms=250.0)
    ramp = _StubRampRunner()
    acked: set[str] = {"old_ack"}
    upstreams_synced: list[list[str]] = []

    def _add_event(**kw: Any) -> dict[str, Any]:
        evt = make_event(
            event_type=kw["event_type"],
            severity=kw.get("severity", "info"),
            message=kw.get("message", ""),
            node=kw.get("node"),
            data=kw.get("data"),
        )
        bus.publish(evt)
        return evt

    def _start_api(name: str, zone: str, docker_client: Any = None, **_kw: Any) -> dict[str, Any]:
        c = _FakeContainer(name, "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": zone})
        fake_docker.containers.map[name] = c
        return {"name": name, "zone": zone}

    def _start_storage(name: str, zone: str, docker_client: Any = None, **_kw: Any) -> dict[str, Any]:
        c = _FakeContainer(name, "running", {"sentinel.managed": "true", "sentinel.role": "storage", "sentinel.zone": zone})
        fake_docker.containers.map[name] = c
        return {"name": name, "zone": zone}

    def _start_chunk(name: str, zone: str, docker_client: Any = None, **_kw: Any) -> dict[str, Any]:
        c = _FakeContainer(name, "running", {"sentinel.managed": "true", "sentinel.role": "chunk", "sentinel.zone": zone})
        fake_docker.containers.map[name] = c
        return {"name": name, "zone": zone}

    def _remove_container(name: str, docker_client: Any = None) -> bool:
        c = fake_docker.containers.map.pop(name, None)
        if c:
            c.remove()
            return True
        return False

    def _sync_upstreams() -> None:
        upstreams_synced.append(
            sorted(n.name for n in nodes.values() if n.role == "api" and n.state == "healthy")
        )

    async def _health_ok(name: str, role: str) -> tuple[bool, bool, float]:
        return True, True, 1.5

    return {
        "docker": fake_docker,
        "bus": bus,
        "nodes": nodes,
        "chaos": chaos,
        "autoscaler": autoscaler,
        "checker": checker,
        "vote_tracker": vote_tracker,
        "vote_lab": vote_lab,
        "arena": arena,
        "ramp": ramp,
        "acked": acked,
        "upstreams_synced": upstreams_synced,
        "storage_part_calls": storage_part_calls,
        "api_http_calls": api_http_calls,
        "add_event": _add_event,
        "start_api": _start_api,
        "start_storage": _start_storage,
        "start_chunk": _start_chunk,
        "remove_container": _remove_container,
        "sync_upstreams": _sync_upstreams,
        "health_ok": _health_ok,
    }


def test_execute_demo_reset_scales_down_and_restores_all_state(tmp_path: Path):
    containers = [
        _FakeContainer("api-1", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-a"}),
        _FakeContainer("api-2", "exited", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-b"}),
        _FakeContainer("api-3", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-c"}),
        _FakeContainer("api-4", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-a"}),
        _FakeContainer("api-5", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-b"}),
        _FakeContainer("storage-1", "running", {"sentinel.managed": "true", "sentinel.role": "storage", "sentinel.zone": "zone-a"}),
        _FakeContainer("storage-3", "running", {"sentinel.managed": "true", "sentinel.role": "storage", "sentinel.zone": "zone-c"}),
        _FakeContainer("chunk-1", "exited", {"sentinel.managed": "true", "sentinel.role": "chunk", "sentinel.zone": "zone-a"}),
        _FakeContainer("redis", "exited", {}),
        _FakeContainer("noisy-1", "running", {"sentinel.managed": "false", "sentinel.role": "noisy"}),
    ]
    h = _build_harness(tmp_path, containers)

    async def _run() -> dict[str, Any]:
        # Inject active chaos, partition, stale checker ops, votes, arena player, and critical historical incident
        await h["chaos"].apply("delay", {"delay_ms": 200, "duration_s": 30})
        await h["chaos"].apply("partition_storage", {"groups": [["storage-1", "storage-2"], ["storage-3"]], "duration_s": 30})
        assert len(h["chaos"].get_active()) == 1
        assert partition_state.get_partition()["active"] is True

        await h["checker"].record("PUT", "k1", "v1", {"n1": 1}, True, 1.0, 1.1, "api-1")
        await h["vote_tracker"].record_intent("demo", "v-1")
        await h["vote_tracker"].record_duplicate("demo", "v-1")
        h["vote_lab"]._bots_cast = 42
        h["vote_lab"]._last_poll_data["demo"] = {"total": 10}

        plr = h["arena"].join("redteam")
        h["arena"].record_attempt(plr["player_id"], "flood", blocked=True)
        assert h["arena"].get_status()["total_players"] == 1

        h["add_event"](event_type="oom_killed", node="oom-demo", message="OOM killed", severity="critical")
        assert len(compute_open_incidents(h["bus"].store.get_all(), nodes=h["nodes"])) >= 1

        return await execute_demo_reset(
            chaos_engine=h["chaos"],
            autoscaler=h["autoscaler"],
            checker=h["checker"],
            vote_tracker=h["vote_tracker"],
            arena_manager=h["arena"],
            vote_lab=h["vote_lab"],
            ramp_runner=h["ramp"],
            nodes=h["nodes"],
            node_factory=_StubNode,
            notify_node_changed=lambda _n: None,
            add_event=h["add_event"],
            event_bus=h["bus"],
            acknowledged_incidents=h["acked"],
            docker_client=h["docker"],
            start_api_fn=h["start_api"],
            start_storage_fn=h["start_storage"],
            start_chunk_fn=h["start_chunk"],
            remove_container_fn=h["remove_container"],
            sync_upstreams_fn=h["sync_upstreams"],
            health_checker=h["health_ok"],
            default_replicas=3,
            health_wait_timeout_s=0.1,
            health_poll_interval_s=0.01,
        )

    res = asyncio.run(_run())
    assert res["status"] == "ok"
    assert res["desired_replicas"] == 3
    assert res["api_replicas"] == 3
    assert res["healthy_api_replicas"] == 3

    # Chaos & partitions cleared
    assert h["chaos"].get_active() == []
    assert partition_state.get_partition()["active"] is False
    assert h["storage_part_calls"][-1][1] == {"blocked": []}

    # API scaled back to api-1, api-2, api-3 and transient noisy-1 removed
    api_names = sorted(n.name for n in h["nodes"].values() if n.role == "api")
    assert api_names == ["api-1", "api-2", "api-3"]
    assert "api-4" not in h["docker"].containers.map
    assert "api-5" not in h["docker"].containers.map
    assert "noisy-1" not in h["docker"].containers.map
    assert h["autoscaler"].desired_replicas == 3
    assert h["upstreams_synced"][-1] == ["api-1", "api-2", "api-3"]

    # Stopped and missing containers restarted/recreated & marked healthy
    assert "api-2" in res["restarted"]
    assert "chunk-1" in res["restarted"]
    assert "redis" in res["restarted"]
    assert "storage-2" in res["restarted"]
    assert h["docker"].containers.map["redis"].status == "running"
    assert h["nodes"]["api-2"].state == "healthy"
    assert h["nodes"]["storage-2"].state == "healthy"
    assert h["nodes"]["chunk-1"].state == "healthy"

    # Checker, votes, arena, ramp, and acked incidents cleared
    assert len(h["checker"]._records) == 0
    assert h["vote_tracker"]._intents == {}
    assert h["vote_tracker"]._duplicates_rejected == {}
    assert h["vote_lab"]._bots_cast == 0
    assert h["vote_lab"]._last_poll_data == {}
    assert h["arena"].get_status()["total_players"] == 0
    assert h["arena"].get_status()["total_attempts"] == 0
    assert h["ramp"].stopped is True
    assert h["acked"] == set()

    # demo_reset event published and clears prior historical open incidents
    events = h["bus"].store.get_all()
    assert events[-1]["type"] == "demo_reset"
    assert compute_open_incidents(events, nodes=h["nodes"]) == []


def test_execute_demo_reset_recreates_missing_api_replicas(tmp_path: Path):
    containers = [
        _FakeContainer("api-1", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-a"}),
        _FakeContainer("api-3", "running", {"sentinel.managed": "true", "sentinel.role": "api", "sentinel.zone": "zone-c"}),
    ]
    h = _build_harness(tmp_path, containers)

    res = asyncio.run(
        execute_demo_reset(
            chaos_engine=h["chaos"],
            autoscaler=h["autoscaler"],
            checker=h["checker"],
            vote_tracker=h["vote_tracker"],
            arena_manager=h["arena"],
            vote_lab=h["vote_lab"],
            ramp_runner=h["ramp"],
            nodes=h["nodes"],
            node_factory=_StubNode,
            notify_node_changed=lambda _n: None,
            add_event=h["add_event"],
            event_bus=h["bus"],
            acknowledged_incidents=h["acked"],
            docker_client=h["docker"],
            start_api_fn=h["start_api"],
            start_storage_fn=h["start_storage"],
            start_chunk_fn=h["start_chunk"],
            remove_container_fn=h["remove_container"],
            sync_upstreams_fn=h["sync_upstreams"],
            health_checker=h["health_ok"],
            default_replicas=3,
            health_wait_timeout_s=0.1,
            health_poll_interval_s=0.01,
        )
    )
    assert res["api_replicas"] == 3
    assert res["healthy_api_replicas"] == 3
    assert "api-2" in res["restarted"]
    assert sorted(n.name for n in h["nodes"].values() if n.role == "api") == ["api-1", "api-2", "api-3"]


def test_post_api_reset_is_wired_admin_only(monkeypatch, tmp_path: Path):
    # Verify controller route declaration uses require_admin
    main_src = (_root / "services" / "controller" / "main.py").read_text(encoding="utf-8")
    m = re.search(
        r'@app\.post\("/api/reset"\)\s+async def post_full_reset\([^)]*require_admin',
        main_src,
        re.MULTILINE,
    )
    assert m is not None, "POST /api/reset must require admin role"

    # Verify require_admin enforces admin-only access
    monkeypatch.setenv("JWT_SECRET", "unit-test-secret-0123456789abcdef")
    monkeypatch.setenv("AUDIT_LOG_PATH", str(tmp_path / "audit.log"))
    viewer_tok = auth_mod.login_user("viewer", "viewer123")["access_token"]
    op_tok = auth_mod.login_user("operator", "operator123")["access_token"]
    admin_tok = auth_mod.login_user("admin", "admin123")["access_token"]

    def _req(tok: Optional[str]):
        hdrs = {"authorization": f"Bearer {tok}"} if tok else {}
        return type("Req", (), {"headers": hdrs, "state": type("State", (), {})()})()

    with pytest.raises(auth_mod.HTTPException) as exc_anon:
        auth_mod.get_current_user(_req(None))
    assert exc_anon.value.status_code == 401

    viewer_user = auth_mod.get_current_user(_req(viewer_tok))
    op_user = auth_mod.get_current_user(_req(op_tok))
    admin_user = auth_mod.get_current_user(_req(admin_tok))

    with pytest.raises(auth_mod.HTTPException) as exc_v:
        auth_mod.require_admin(viewer_user)
    assert exc_v.value.status_code == 403

    with pytest.raises(auth_mod.HTTPException) as exc_o:
        auth_mod.require_admin(op_user)
    assert exc_o.value.status_code == 403

    assert auth_mod.require_admin(admin_user).role == "admin"

    # Also verify real FastAPI POST /api/reset HTTP status codes via TestClient when fastapi is installed
    try:
        from fastapi.testclient import TestClient  # type: ignore
        import main as controller_main
    except ImportError:
        return

    called = {"count": 0}

    async def _stub_reset() -> dict[str, Any]:
        called["count"] += 1
        return {"status": "ok", "desired_replicas": 3, "api_replicas": 3}

    monkeypatch.setattr(controller_main, "_run_full_demo_reset", _stub_reset)
    client = TestClient(controller_main.app, raise_server_exceptions=False)

    assert client.post("/api/reset").status_code == 401
    assert client.post("/api/reset", headers={"Authorization": f"Bearer {viewer_tok}"}).status_code == 403
    assert client.post("/api/reset", headers={"Authorization": f"Bearer {op_tok}"}).status_code == 403

    resp = client.post("/api/reset", headers={"Authorization": f"Bearer {admin_tok}"})
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"
    assert called["count"] == 1
