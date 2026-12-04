"""Unit tests for P30 resource isolation, noisy_neighbor, oom_demo, and Docker OOM watcher."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import sys
from typing import Any, Dict, List

_root = Path(__file__).resolve().parents[2]
_ctrl_dir = str(_root / "services" / "controller")
if _ctrl_dir not in sys.path:
    sys.path.insert(0, _ctrl_dir)

import docker_manager  # noqa: E402
from app.chaos_engine import ChaosEngine, SUPPORTED_ACTIONS  # noqa: E402
from event_bus import EventBus  # noqa: E402
from oom_watcher import DockerOOMWatcher  # noqa: E402


@dataclass
class _DummyNode:
    name: str
    role: str = "api"
    zone: str = "zone-a"
    state: str = "healthy"


class _FakeContainer:
    def __init__(self, name: str, cid: str = "abc123456789", oom_killed: bool = False):
        self.name = name
        self.id = cid
        self.attrs = {"State": {"OOMKilled": oom_killed}}
        self.stopped = False
        self.removed = False

    def reload(self) -> None:
        pass

    def stop(self, timeout: int = 1) -> None:
        self.stopped = True

    def remove(self, force: bool = True) -> None:
        self.removed = True


class _FakeDockerClient:
    def __init__(self) -> None:
        self.run_calls: List[Dict[str, Any]] = []
        self.containers_map: Dict[str, _FakeContainer] = {}
        self.connected: List[tuple[str, str]] = []

    @property
    def containers(self):
        parent = self

        class _Mgr:
            def list(self, all: bool = True, filters=None):
                return []

            def get(self, name_or_id: str):
                if name_or_id in parent.containers_map:
                    return parent.containers_map[name_or_id]
                raise KeyError(name_or_id)

            def run(self, **kwargs):
                parent.run_calls.append(kwargs)
                c = _FakeContainer(kwargs["name"], cid=f"id_{kwargs['name']}")
                parent.containers_map[kwargs["name"]] = c
                parent.containers_map[c.id] = c
                return c

        return _Mgr()

    @property
    def networks(self):
        parent = self

        class _NetMgr:
            def get(self, net_name: str):
                class _Net:
                    def connect(self, container_name: str):
                        parent.connected.append((net_name, container_name))

                return _Net()

        return _NetMgr()

    @property
    def images(self):
        class _ImgMgr:
            def get(self, name: str):
                raise KeyError(name)

        return _ImgMgr()


def test_start_api_applies_and_omits_limits_from_config():
    nano_cpus, mem_limit, api_cpu, api_mem_mb = docker_manager.get_api_limits(_root / "config.yaml")
    assert api_cpu == 0.5
    assert api_mem_mb == 256
    assert nano_cpus == 500_000_000
    assert mem_limit == "256m"

    fake = _FakeDockerClient()
    res_limited = docker_manager.start_api(
        "api-4",
        "zone-a",
        docker_client=fake,
        limited=True,
        config_path=_root / "config.yaml",
    )
    assert res_limited["nano_cpus"] == 500_000_000
    assert res_limited["mem_limit"] == "256m"
    assert fake.run_calls[-1]["nano_cpus"] == 500_000_000
    assert fake.run_calls[-1]["mem_limit"] == "256m"

    res_unlimited = docker_manager.start_api(
        "noisy-1",
        "zone-a",
        docker_client=fake,
        limited=False,
        cpu_burn=True,
        cpu_burn_workers=4,
        managed=False,
        role="noisy",
        connect_data_network=False,
        config_path=_root / "config.yaml",
    )
    assert res_unlimited["nano_cpus"] is None
    assert res_unlimited["mem_limit"] is None
    last_call = fake.run_calls[-1]
    assert "nano_cpus" not in last_call
    assert "mem_limit" not in last_call
    assert last_call["environment"]["CPU_BURN"] == "true"
    assert last_call["environment"]["CPU_BURN_WORKERS"] == "4"
    assert last_call["labels"]["sentinel.managed"] == "false"


def test_chaos_noisy_neighbor_lifecycle_and_oom_demo(tmp_path):
    assert "noisy_neighbor" in SUPPORTED_ACTIONS
    assert "oom_demo" in SUPPORTED_ACTIONS

    async def _run():
        bus = EventBus(log_path=str(tmp_path / "events.log"))
        nodes = {"api-1": _DummyNode(name="api-1")}
        fake_docker = _FakeDockerClient()
        engine = ChaosEngine(
            node_getter=lambda: nodes,
            event_bus=bus,
            docker_client=fake_docker,
        )

        # 1. Unlimited noisy neighbor starts and auto-removes after duration_s
        res_unlim = await engine.apply("noisy_neighbor", {"limited": False, "duration_s": 0.12})
        assert res_unlim["status"] == "applied"
        assert res_unlim["node"] == "noisy-1"
        assert res_unlim["zone"] == "zone-a"
        assert res_unlim["limited"] is False
        assert "nano_cpus" not in fake_docker.run_calls[-1]
        assert "noisy-1" in fake_docker.containers_map

        await asyncio.sleep(0.25)
        assert fake_docker.containers_map["noisy-1"].removed is True
        assert len(engine.get_active()) == 0

        # 2. Limited noisy neighbor gets api limits and is cleaned up by recover_all
        res_lim = await engine.apply("noisy_neighbor", {"limited": True, "duration_s": 5.0})
        assert res_lim["limited"] is True
        assert res_lim["nano_cpus"] == 500_000_000
        assert res_lim["mem_limit"] == "256m"
        assert fake_docker.run_calls[-1]["nano_cpus"] == 500_000_000
        assert fake_docker.run_calls[-1]["mem_limit"] == "256m"

        await engine.apply("recover_all")
        assert fake_docker.containers_map["noisy-1"].removed is True

        # 3. oom_demo starts memory-allocating container with swap=mem_limit
        res_oom = await engine.apply("oom_demo", {"mem_limit_mb": 32})
        assert res_oom["status"] == "applied"
        assert res_oom["action"] == "oom_demo"
        assert res_oom["mem_limit"] == "32m"
        assert fake_docker.run_calls[-1]["memswap_limit"] == "32m"

    asyncio.run(_run())


def test_docker_oom_watcher_emits_and_deduplicates():
    fake_docker = _FakeDockerClient()
    fake_docker.containers_map["cid_die_oom"] = _FakeContainer("worker-oom", cid="cid_die_oom", oom_killed=True)
    fake_docker.containers_map["cid_normal"] = _FakeContainer("normal-stop", cid="cid_normal", oom_killed=False)

    emitted: list[tuple[str, dict[str, Any]]] = []
    watcher = DockerOOMWatcher(
        docker_client=fake_docker,
        on_oom_killed=lambda name, data: emitted.append((name, data)),
    )

    events = [
        # Direct Docker 'oom' followed by 'die' for same container -> emit once
        {
            "Type": "container",
            "Action": "oom",
            "Actor": {"ID": "cid_1", "Attributes": {"name": "oom-demo", "image": "sentinel-cloud-api:latest"}},
        },
        {
            "Type": "container",
            "Action": "die",
            "Actor": {"ID": "cid_1", "Attributes": {"name": "oom-demo", "exitCode": "137"}},
        },
        # Die with exitCode=137 & State.OOMKilled=True without prior oom event -> emit
        {
            "Type": "container",
            "Action": "die",
            "Actor": {"ID": "cid_die_oom", "Attributes": {"name": "worker-oom", "exitCode": "137"}},
        },
        # Normal container stop exitCode=0 -> do not emit
        {
            "Type": "container",
            "Action": "die",
            "Actor": {"ID": "cid_normal", "Attributes": {"name": "normal-stop", "exitCode": "0"}},
        },
    ]

    watcher.watch_stream(events)
    assert len(emitted) == 2
    assert emitted[0][0] == "oom-demo"
    assert emitted[0][1]["oom_killed"] is True
    assert emitted[1][0] == "worker-oom"
