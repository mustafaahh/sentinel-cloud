"""Unit tests for P39 backend extensions (Deploy samples/rollback/autoscale, Vote lab, Arena sim, Scaling forecast/sim, LAN address)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from pathlib import Path
import sys
from typing import Any, Dict, Optional
import zipfile
import io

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

from services.controller.app.predictor import LoadPredictor  # noqa: E402
from services.controller.app.p39_labs import (  # noqa: E402
    get_public_lan_address,
    simulate_autoscale_capacity,
)
from services.controller.app.vote_lab import VoteLabManager  # noqa: E402
from services.controller.app.arena import ArenaManager  # noqa: E402
from services.controller.app.autoscaler import Autoscaler, AutoscalerConfig  # noqa: E402
from services.controller.hosting import HostingManager  # noqa: E402
from services.controller.hosting_utils import list_sample_sites, zip_sample_site  # noqa: E402
from services.controller.vote_integrity import VoteIntegrityTracker  # noqa: E402

sys.path[:] = _prev_sys_path
for _p in (str(_root), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)


@dataclass
class _StubNode:
    name: str
    zone: str
    state: str = "healthy"
    role: str = "app"
    last_latency_ms: float = 2.0
    consecutive_failures: int = 0
    first_failure_time: Optional[float] = None
    kill_time: Optional[float] = None
    failed_time: Optional[float] = None
    app_name: Optional[str] = None


class _FakeContainer:
    def __init__(self, name: str, labels: Dict[str, str], kwargs: Dict[str, Any]) -> None:
        self.name = name
        self.labels = dict(labels)
        self.status = "running"
        self.attrs = {"NetworkSettings": {"Networks": {"sentinel-net": {}}}}

    def stop(self, timeout=1):
        self.status = "exited"

    def remove(self, force=True):
        self.status = "removed"


class _FakeDocker:
    def __init__(self) -> None:
        self.containers_map: dict[str, _FakeContainer] = {}
        self.built_images: list[str] = []

        class _Gw:
            attrs = {"NetworkSettings": {"Networks": {"sentinel-net": {}}}}

            @staticmethod
            def exec_run(cmd: str):
                class _R:
                    exit_code = 0
                    output = b"ok"
                return _R()

        self.containers_map["sentinel-gateway"] = _Gw()  # type: ignore[assignment]

    @property
    def images(self):
        parent = self

        class _Img:
            def build(self, **kwargs):
                parent.built_images.append(kwargs["tag"])
                return object(), [{"stream": "ok"}]

            def get(self, name: str):
                return object()

            def remove(self, image: str, force: bool = True):
                pass

        return _Img()

    @property
    def containers(self):
        parent = self

        class _Ctr:
            def get(self, name: str):
                if name in parent.containers_map:
                    return parent.containers_map[name]
                raise KeyError(name)

            def list(self, all: bool = True, filters=None):
                res = [c for n, c in parent.containers_map.items() if n != "sentinel-gateway"]
                if filters and "label" in filters:
                    lbl = filters["label"]
                    if "=" in lbl:
                        k, v = lbl.split("=", 1)
                        res = [c for c in res if c.labels.get(k) == v]
                return res

            def run(self, **kwargs):
                c = _FakeContainer(kwargs["name"], kwargs.get("labels", {}), kwargs)
                parent.containers_map[kwargs["name"]] = c
                return c

        return _Ctr()


def test_predictor_forecast_confidence_bounds():
    pred = LoadPredictor(horizon_s=15, slope_window_s=10)
    t = 1000.0
    for i in range(15):
        pred.add_sample(rps=20.0 + i * 6.0, cpu=25.0 + i * 2.5, timestamp=t + i)
    fc = pred.forecast()
    assert fc["lower_rps"] <= fc["forecast_rps"] <= fc["upper_rps"]
    assert 0.0 <= fc["lower_cpu"] <= fc["predicted_cpu"] <= fc["upper_cpu"]
    hist = pred.get_history(limit=10)
    assert len(hist) == 10
    assert "lower" in hist[-1] and "upper" in hist[-1]
    assert hist[-1]["lower"] <= hist[-1]["predicted_cpu"] <= hist[-1]["upper"]


def test_sample_sites_release_history_autoscale_and_rollback(tmp_path: Path):
    samples = list_sample_sites()
    names = [s["name"] for s in samples]
    assert {"hello", "portfolio", "countdown", "vote", "arena"}.issubset(set(names))

    zbytes = zip_sample_site("hello")
    with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
        assert "index.html" in zf.namelist()
        assert "style.css" in zf.namelist()

    nodes: dict[str, _StubNode] = {}
    events: list[dict[str, Any]] = []
    fake_docker = _FakeDocker()

    async def _ok_health(_name: str) -> tuple[bool, bool, float]:
        return True, True, 1.2

    mgr = HostingManager(
        node_getter=lambda: nodes,
        node_factory=_StubNode,
        node_notifier=lambda _n: None,
        event_adder=lambda **kw: events.append(kw),
        docker_client_getter=lambda: fake_docker,
        health_checker=_ok_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )

    async def _run():
        deployed = await mgr.deploy_app(name="hello-demo", replicas=2, sample="hello", autoscale=True)
        assert deployed["sample"] == "hello"
        assert deployed["autoscale"] is True
        assert deployed["version"] == 1
        assert deployed["replicas"] == 2

        scaled = await mgr.scale_app("hello-demo", 4)
        assert scaled["desired_replicas"] == 4
        assert scaled["version"] == 2

        toggled = await mgr.set_autoscale("hello-demo", False)
        assert toggled["autoscale"] is False

        releases = mgr.list_releases("hello-demo")
        assert len(releases) >= 3
        assert releases[0]["action"] == "autoscale"

        rolled = await mgr.rollback_app("hello-demo", version=1)
        assert rolled["desired_replicas"] == 2
        assert rolled["rolled_back_to_version"] == 1
        assert rolled["version"] == 3
        assert any(e["event_type"] == "app_rolled_back" for e in events)

        # Zip upload (non-sample) should retain snapshot across autoscale toggle and allow rollback
        z_custom = io.BytesIO()
        with zipfile.ZipFile(z_custom, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("index.html", "<h1>Custom Zip v1</h1>")
        await mgr.deploy_app(name="zip-site", replicas=2, zip_bytes=z_custom.getvalue(), autoscale=False)
        await mgr.set_autoscale("zip-site", True)
        await mgr.scale_app("zip-site", 4)
        rolled_zip = await mgr.rollback_app("zip-site", version=1)
        assert rolled_zip["desired_replicas"] == 2
        assert rolled_zip["rolled_back_to_version"] == 1

    asyncio.run(_run())


def test_lan_address_and_capacity_simulator(monkeypatch):
    monkeypatch.setenv("PUBLIC_LAN_HOST", "192.168.10.45")
    lan = get_public_lan_address(host_header="localhost:9000")
    assert lan["ip"] == "192.168.10.45"
    assert lan["vote_url"] == "http://192.168.10.45:8080/apps/vote/"
    assert lan["arena_url"] == "http://192.168.10.45:8080/apps/arena/"
    assert lan["source"] == "env"

    monkeypatch.delenv("PUBLIC_LAN_HOST", raising=False)
    lan_hdr = get_public_lan_address(forwarded_host="10.0.5.12:3000")
    assert lan_hdr["ip"] == "10.0.5.12"
    assert lan_hdr["source"] == "header"

    pred = LoadPredictor()
    for i in range(6):
        pred.add_sample(rps=40.0 + i * 10.0, cpu=55.0 + i * 4.0, timestamp=1000.0 + i)
    scaler = Autoscaler(config=AutoscalerConfig(mode="reactive", desired_replicas=3), predictor=pred)

    class _StubMc:
        @staticmethod
        def get_summary():
            return {"cpu_percent": 75.0, "rps": 90.0}

    sim_low = simulate_autoscale_capacity(scaler, _StubMc(), {"additional_vcpu": 0, "additional_memory_gb": 0, "cost_tolerance_pct": 15})
    sim_high = simulate_autoscale_capacity(scaler, _StubMc(), {"additional_vcpu": 32, "additional_memory_gb": 128, "cost_tolerance_pct": 30})
    assert sim_high["projected_peak_cpu_pct"] < sim_low["projected_peak_cpu_pct"]
    assert sim_high["headroom_pct"] > sim_low["headroom_pct"]
    assert len(sim_high["recommendations"]) == 3


def test_vote_lab_results_and_p39_router(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("JWT_SECRET", "p39-unit-test-secret-0123456789abc")

    tracker = VoteIntegrityTracker(config_path=_root / "config.yaml", persist=False)
    nodes = {
        "storage-1": _StubNode("storage-1", "zone-a", "healthy", "storage", 4.1),
        "storage-2": _StubNode("storage-2", "zone-b", "healthy", "storage", 4.4),
        "storage-3": _StubNode("storage-3", "zone-c", "healthy", "storage", 4.8),
    }

    async def _fake_storage_ov():
        return {
            "nodes": {
                "storage-1": {"state": "healthy", "key_count": 12, "stats": {"writes": 24}},
                "storage-2": {"state": "healthy", "key_count": 12, "stats": {"writes": 24}},
                "storage-3": {"state": "healthy", "key_count": 12, "stats": {"writes": 24}},
            }
        }

    lab = VoteLabManager(
        vote_tracker=tracker,
        storage_overview_fetcher=_fake_storage_ov,
        partition_getter=lambda: {"active": True, "groups": [["storage-1"], ["storage-2"], ["storage-3"]]},
        storage_config_getter=lambda: {"n": 3, "w": 2, "r": 2, "mode": "strong"},
        node_getter=lambda: nodes,
        gateway_url_getter=lambda: "http://127.0.0.1:59999",
    )
    res = asyncio.run(lab.get_results("demo"))
    assert len(res["replicas"]) == 3
    assert res["replicas"][0]["reachable"] is True
    assert res["replicas"][1]["state"] == "isolated"
    assert res["replicas"][2]["state"] == "isolated"

    try:
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
    except ImportError:
        return

    if str(_root / "services" / "controller") not in sys.path:
        sys.path.insert(0, str(_root / "services" / "controller"))
    from services.controller import auth as auth_mod
    from services.controller.p39_routes import create_p39_router
    from services.controller.p39_labs import AutoscaleRampRunner

    class _StubHosting:
        def list_releases(self, name=None):
            return [{"id": "rel_1", "app_name": name or "hello", "version": 1, "action": "deploy"}]

        async def set_autoscale(self, name, enabled):
            return {"name": name, "autoscale": enabled}

        async def rollback_app(self, name, release_id=None, version=None):
            return {"name": name, "version": 2, "rolled_back_to_version": version or 1}

    class _StubChaos:
        async def apply(self, action, body):
            return {"status": "applied", "action": action, **body}

    arena = ArenaManager(p95_target_ms=250.0)
    pred = LoadPredictor()
    pred.add_sample(rps=30.0, cpu=40.0, timestamp=1000.0)
    scaler = Autoscaler(config=AutoscalerConfig(), predictor=pred)

    class _StubMc:
        @staticmethod
        def get_summary():
            return {"cpu_percent": 40.0, "rps": 30.0}

    app = FastAPI()
    app.include_router(
        create_p39_router(
            hosting_manager=_StubHosting(),
            vote_lab=lab,
            chaos_engine=_StubChaos(),
            arena_manager=arena,
            autoscaler=scaler,
            metrics_collector=_StubMc(),
            ramp_runner=AutoscaleRampRunner(event_adder=lambda **kw: kw),
        )
    )
    client = TestClient(app)
    viewer_hdr = {"Authorization": f"Bearer {auth_mod.login_user('viewer', 'viewer123')['access_token']}"}
    op_hdr = {"Authorization": f"Bearer {auth_mod.login_user('operator', 'operator123')['access_token']}"}

    assert client.get("/api/public/lan-address").status_code == 200
    assert client.get("/api/apps/samples").status_code == 401
    assert client.get("/api/apps/samples", headers=viewer_hdr).status_code == 200
    assert client.get("/api/apps/releases", headers=viewer_hdr).status_code == 200
    assert client.post("/api/apps/hello/autoscale", json={"autoscale": True}, headers=viewer_hdr).status_code == 403
    assert client.post("/api/apps/hello/autoscale", json={"autoscale": True}, headers=op_hdr).json()["autoscale"] is True
    assert client.post("/api/apps/hello/rollback", json={"version": 1}, headers=op_hdr).json()["rolled_back_to_version"] == 1
    assert client.post("/api/vote/break-storage", json={"duration_s": 15}, headers=op_hdr).json()["action"] == "partition_storage"
    assert client.post("/api/vote/restore", headers=op_hdr).json()["action"] == "heal_partition"
    assert client.post("/api/autoscale/simulate", json={"additional_vcpu": 16}, headers=op_hdr).status_code == 200
