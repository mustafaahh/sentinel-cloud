"""Unit tests with fakes for storage failure detection and recovery (P19)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest

_root = Path(__file__).resolve().parent.parent.parent
_ctrl_dir = str(_root / "services" / "controller")
if _ctrl_dir in sys.path:
    sys.path.remove(_ctrl_dir)
sys.path.insert(0, _ctrl_dir)

from detector import evaluate_step  # noqa: E402
from docker_manager import start_storage  # noqa: E402
from storage_recovery import StorageRecoveryManager  # noqa: E402


@dataclass
class FakeNode:
    name: str
    zone: str
    state: str = "healthy"
    role: str = "storage"
    last_latency_ms: float = 0.0
    consecutive_failures: int = 0
    first_failure_time: Optional[float] = None
    kill_time: Optional[float] = None
    failed_time: Optional[float] = None


class FakeVolume:
    def __init__(self, name: str) -> None:
        self.name = name


class FakeContainer:
    def __init__(
        self,
        name: str,
        volume_name: str = "",
        image: str = "sentinel-cloud-storage:latest",
        labels: Optional[Dict[str, str]] = None,
    ) -> None:
        self.name = name
        self.labels = labels or {"com.docker.compose.project": "sentinel-cloud"}
        self.attrs = {
            "Mounts": (
                [{"Type": "volume", "Name": volume_name, "Destination": "/data"}]
                if volume_name
                else []
            ),
            "Config": {
                "Image": image,
                "Env": ["STORAGE_NODES=storage-1,storage-2,storage-3"],
            },
        }
        self.stopped = False
        self.removed = False

    def stop(self, timeout: int = 2) -> None:
        self.stopped = True

    def remove(self, force: bool = True) -> None:
        self.removed = True


class FakeDockerClient:
    def __init__(
        self,
        existing: Optional[Dict[str, FakeContainer]] = None,
        volumes: Optional[List[str]] = None,
    ) -> None:
        self._existing = existing or {}
        self._volumes = [FakeVolume(v) for v in (volumes or [])]
        self.run_calls: List[Dict[str, Any]] = []
        self.containers = self._ContainerManager(self)
        self.volumes = self._VolumeManager(self)

    class _ContainerManager:
        def __init__(self, parent: "FakeDockerClient") -> None:
            self._parent = parent

        def get(self, name: str) -> FakeContainer:
            if name in self._parent._existing:
                return self._parent._existing[name]
            raise KeyError(f"Not found: {name}")

        def run(self, **kwargs: Any) -> FakeContainer:
            self._parent.run_calls.append(kwargs)
            vol = next(iter((kwargs.get("volumes") or {}).keys()), "")
            c = FakeContainer(kwargs["name"], volume_name=vol, image=kwargs["image"])
            self._parent._existing[kwargs["name"]] = c
            return c

    class _VolumeManager:
        def __init__(self, parent: "FakeDockerClient") -> None:
            self._parent = parent

        def list(self) -> List[FakeVolume]:
            return list(self._parent._volumes)


def test_docker_manager_start_storage_preserves_name_and_volume():
    old_c = FakeContainer("storage-2", volume_name="sentinel-cloud_storage-2-data")
    fake_docker = FakeDockerClient(
        existing={"storage-2": old_c},
        volumes=["sentinel-cloud_storage-2-data"],
    )

    info = start_storage("storage-2", "zone-b", docker_client=fake_docker)

    assert old_c.stopped is True
    assert old_c.removed is True
    assert info["name"] == "storage-2"
    assert info["zone"] == "zone-b"
    assert info["volume"] == "sentinel-cloud_storage-2-data"

    assert len(fake_docker.run_calls) == 1
    call = fake_docker.run_calls[0]
    assert call["name"] == "storage-2"
    assert call["hostname"] == "storage-2"
    assert call["network"] == "sentinel_data"
    assert call["volumes"] == {"sentinel-cloud_storage-2-data": {"bind": "/data", "mode": "rw"}}
    assert call["labels"]["sentinel.role"] == "storage"
    assert call["labels"]["sentinel.zone"] == "zone-b"
    assert call["environment"]["NODE_NAME"] == "storage-2"
    assert call["environment"]["ZONE"] == "zone-b"


def test_docker_manager_start_storage_absent_container_reuses_named_volume():
    fake_docker = FakeDockerClient(
        existing={},
        volumes=["sentinel-cloud_storage-3-data"],
    )

    info = start_storage("storage-3", "zone-c", docker_client=fake_docker)

    assert info["volume"] == "sentinel-cloud_storage-3-data"
    call = fake_docker.run_calls[0]
    assert call["name"] == "storage-3"
    assert call["volumes"] == {"sentinel-cloud_storage-3-data": {"bind": "/data", "mode": "rw"}}


def test_storage_failure_detector_and_port_7000_check():
    state, fails = "healthy", 0
    state, fails = evaluate_step(state, fails, success=False)
    assert state == "healthy" and fails == 1
    state, fails = evaluate_step(state, fails, success=False)
    assert state == "suspect" and fails == 2
    state, fails = evaluate_step(state, fails, success=False)
    assert state == "failed" and fails == 3

    from detector import check_node_health

    seen_urls: List[str] = []

    class FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"status":"healthy","node":"storage-1"}'

    def fake_urlopen(req, timeout=0.8):
        seen_urls.append(req.full_url)
        return FakeResp()

    with patch("urllib.request.urlopen", side_effect=fake_urlopen):
        ok, ready, _ = check_node_health("storage-1", role="storage")
        assert ok is True
        assert ready is True
        assert seen_urls[0] == "http://storage-1:7000/health"


def test_storage_recovery_waits_for_sync_and_publishes_mttr():
    async def _run():
        nodes = {
            "storage-1": FakeNode("storage-1", "zone-a", state="healthy"),
            "storage-2": FakeNode("storage-2", "zone-b", state="failed", kill_time=time.time() - 3.0),
            "storage-3": FakeNode("storage-3", "zone-c", state="healthy"),
        }
        events: List[Dict[str, Any]] = []
        started: List[tuple[str, str]] = []
        stats_polls = {"n": 0}
        keys_polls = {"n": 0}
        observed_states_during_sync: List[str] = []

        async def fake_health(name: str):
            return True, True, 2.5

        async def fake_stats(name: str):
            if name == "storage-2":
                stats_polls["n"] += 1
                observed_states_during_sync.append(nodes["storage-2"].state)
                if stats_polls["n"] < 2:
                    return {"node": name, "key_count": 1}
            return {"node": name, "key_count": 2}

        async def fake_keys(name: str):
            if name == "storage-2":
                keys_polls["n"] += 1
                observed_states_during_sync.append(nodes["storage-2"].state)
                if keys_polls["n"] < 2:
                    return {
                        "k1": {"version": {"api-1": 1}},
                        "k2": {"version": {"api-2": 1}},
                    }
            return {
                "k1": {"version": {"api-1": 2}},
                "k2": {"version": {"api-2": 1}},
            }

        mgr = StorageRecoveryManager(
            node_getter=lambda: nodes,
            event_adder=lambda **kw: events.append(kw),
            node_notifier=lambda n: None,
            start_storage_fn=lambda n, z: started.append((n, z)),
            health_checker=fake_health,
            stats_fetcher=fake_stats,
            keys_fetcher=fake_keys,
            health_timeout_s=1.0,
            sync_timeout_s=2.0,
            poll_interval_s=0.01,
        )

        ok = await mgr.recover("storage-2")
        assert ok is True
        assert started == [("storage-2", "zone-b")]
        assert all(s == "replacing" for s in observed_states_during_sync)
        assert nodes["storage-2"].state == "healthy"

        replaced = [e for e in events if e.get("event_type") == "node_replaced"]
        assert len(replaced) == 1
        assert replaced[0]["node"] == "storage-2"
        assert "mttr_s" in replaced[0] and replaced[0]["mttr_s"] >= 3.0

    asyncio.run(_run())


def test_storage_recovery_stays_failed_if_sync_never_matches():
    async def _run():
        nodes = {
            "storage-1": FakeNode("storage-1", "zone-a", state="healthy"),
            "storage-2": FakeNode("storage-2", "zone-b", state="failed"),
            "storage-3": FakeNode("storage-3", "zone-c", state="healthy"),
        }
        events: List[Dict[str, Any]] = []

        async def fake_health(name: str):
            return True, True, 1.0

        async def fake_stats(name: str):
            return {"node": name, "key_count": 1 if name == "storage-2" else 2}

        async def fake_keys(name: str):
            return {"k1": {"version": {"api-1": 1}}}

        mgr = StorageRecoveryManager(
            node_getter=lambda: nodes,
            event_adder=lambda **kw: events.append(kw),
            node_notifier=lambda n: None,
            start_storage_fn=lambda n, z: None,
            health_checker=fake_health,
            stats_fetcher=fake_stats,
            keys_fetcher=fake_keys,
            health_timeout_s=0.2,
            sync_timeout_s=0.08,
            poll_interval_s=0.01,
        )

        ok = await mgr.recover("storage-2")
        assert ok is False
        assert nodes["storage-2"].state != "healthy"
        assert not any(e.get("event_type") == "node_replaced" for e in events)

    asyncio.run(_run())


def test_two_storage_down_emits_quorum_at_risk_and_starts_at_most_one():
    async def _run():
        nodes = {
            "storage-1": FakeNode("storage-1", "zone-a", state="healthy"),
            "storage-2": FakeNode("storage-2", "zone-b", state="failed"),
            "storage-3": FakeNode("storage-3", "zone-c", state="failed"),
        }
        events: List[Dict[str, Any]] = []
        started: List[str] = []

        async def fake_health(name: str):
            await asyncio.sleep(0.05)
            return True, True, 1.0

        async def fake_stats(name: str):
            return {"node": name, "key_count": 1}

        async def fake_keys(name: str):
            return {"k1": {"version": {"api-1": 1}}}

        mgr = StorageRecoveryManager(
            node_getter=lambda: nodes,
            event_adder=lambda **kw: events.append(kw),
            node_notifier=lambda n: None,
            start_storage_fn=lambda n, z: started.append(n),
            health_checker=fake_health,
            stats_fetcher=fake_stats,
            keys_fetcher=fake_keys,
            health_timeout_s=0.5,
            sync_timeout_s=0.5,
            poll_interval_s=0.01,
        )

        res1, res2 = await asyncio.gather(
            mgr.recover("storage-2"),
            mgr.recover("storage-3"),
        )

        assert (res1, res2) == (True, False)
        assert len(started) == 1
        assert started[0] == "storage-2"

        risk_events = [
            e for e in events
            if e.get("severity") == "critical" and "quorum at risk" in e.get("message", "").lower()
        ]
        assert len(risk_events) >= 1

    asyncio.run(_run())


def test_second_storage_blocked_while_first_is_replacing():
    async def _run():
        nodes = {
            "storage-1": FakeNode("storage-1", "zone-a", state="healthy"),
            "storage-2": FakeNode("storage-2", "zone-b", state="replacing"),
            "storage-3": FakeNode("storage-3", "zone-c", state="failed"),
        }
        events: List[Dict[str, Any]] = []
        started: List[str] = []

        mgr = StorageRecoveryManager(
            node_getter=lambda: nodes,
            event_adder=lambda **kw: events.append(kw),
            node_notifier=lambda n: None,
            start_storage_fn=lambda n, z: started.append(n),
            health_checker=lambda n: asyncio.sleep(0, result=(True, True, 1.0)),
            poll_interval_s=0.01,
        )

        ok = await mgr.recover("storage-3")
        assert ok is False
        assert started == []
        assert any(
            e.get("severity") == "critical" and "quorum at risk" in e.get("message", "").lower()
            for e in events
        )

    asyncio.run(_run())
