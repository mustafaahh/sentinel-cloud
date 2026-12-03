import asyncio
from dataclasses import dataclass
from pathlib import Path
import pytest
import sys
from typing import Any, Dict, List, Optional

# Ensure services/controller is in sys.path
repo_root = Path(__file__).resolve().parents[2]
controller_dir = str(repo_root / "services" / "controller")
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from app.chaos_engine import ChaosEngine, HTTPException, SUPPORTED_ACTIONS, UNSUPPORTED_ACTIONS
from event_bus import EventBus


@dataclass
class DummyNode:
    name: str
    role: str = "api"
    zone: str = "zone-a"
    state: str = "healthy"


class FakeDockerContainer:
    def __init__(self, name: str):
        self.name = name
        self.stopped = False

    def stop(self):
        self.stopped = True

    def start(self):
        self.stopped = False


class FakeDockerClient:
    def __init__(self, containers: List[str]):
        self._containers = {c: FakeDockerContainer(c) for c in containers}

    @property
    def containers(self):
        class _ContainerManager:
            def __init__(self, c_map):
                self._map = c_map

            def get(self, name):
                if name in self._map:
                    return self._map[name]
                raise KeyError(f"Container {name} not found")

        return _ContainerManager(self._containers)


class FakeHTTPClient:
    def __init__(self):
        self.calls: List[Dict[str, Any]] = []

    async def post(self, node: str, payload: Dict[str, Any]):
        self.calls.append({"node": node, "payload": payload})


def make_test_setup(tmp_path):
    log_file = tmp_path / "events.log"
    bus = EventBus(log_path=str(log_file))
    nodes = {
        "api-1": DummyNode(name="api-1", zone="zone-a", state="healthy"),
        "api-2": DummyNode(name="api-2", zone="zone-b", state="healthy"),
        "api-3": DummyNode(name="api-3", zone="zone-c", state="healthy"),
    }
    docker_fake = FakeDockerClient(["api-1", "api-2", "api-3"])
    http_fake = FakeHTTPClient()
    engine = ChaosEngine(
        node_getter=lambda: nodes,
        event_bus=bus,
        docker_client=docker_fake,
        http_poster=http_fake.post,
    )
    return engine, bus, http_fake, docker_fake, nodes


def test_delay_timed_revert(tmp_path):
    async def _run():
        engine, bus, http_fake, _, _ = make_test_setup(tmp_path)

        res = await engine.apply("delay", {"node": "api-1", "delay_ms": 200, "duration_s": 0.1})
        assert res["status"] == "applied"
        assert res["action"] == "delay"
        assert "api-1" in res["target_nodes"]

        # Verify call to API node
        assert len(http_fake.calls) == 1
        assert http_fake.calls[0] == {"node": "api-1", "payload": {"delay_ms": 200}}

        # Active faults should have 1 item
        active = engine.get_active()
        assert len(active) == 1
        assert active[0]["action"] == "delay"
        assert active[0]["seconds_remaining"] >= 0.0

        # Wait for timed revert (0.1s + buffer)
        await asyncio.sleep(0.25)

        # Active faults should be cleared
        assert len(engine.get_active()) == 0

        # Revert call must have been sent
        assert len(http_fake.calls) == 2
        assert http_fake.calls[1] == {"node": "api-1", "payload": {"delay_ms": 0}}

        # Check events logged in bus
        events = bus.store.get_all()
        event_types = [e["type"] for e in events]
        assert "chaos_started" in event_types
        assert "chaos_ended" in event_types

    asyncio.run(_run())


def test_delay_all_nodes(tmp_path):
    async def _run():
        engine, bus, http_fake, _, _ = make_test_setup(tmp_path)

        res = await engine.apply("delay", {"delay_ms": 300, "duration_s": 0.1})
        assert res["status"] == "applied"
        assert len(res["target_nodes"]) == 3

        # All 3 nodes must have received the delay
        target_called = {c["node"] for c in http_fake.calls}
        assert target_called == {"api-1", "api-2", "api-3"}

        await asyncio.sleep(0.25)
        assert len(engine.get_active()) == 0

    asyncio.run(_run())


def test_drop_and_cpu_stress(tmp_path):
    async def _run():
        engine, bus, http_fake, _, _ = make_test_setup(tmp_path)

        # Test drop
        res_drop = await engine.apply("drop", {"node": "api-2", "pct": 40, "duration_s": 0.1})
        assert res_drop["status"] == "applied"
        assert http_fake.calls[-1] == {"node": "api-2", "payload": {"drop_pct": 40.0}}

        # Test cpu_stress
        res_cpu = await engine.apply("cpu_stress", {"node": "api-3", "duration_s": 0.1})
        assert res_cpu["status"] == "applied"
        assert http_fake.calls[-1] == {"node": "api-3", "payload": {"cpu_burn": True}}

        assert len(engine.get_active()) == 2

        # Wait for both to revert
        await asyncio.sleep(0.25)
        assert len(engine.get_active()) == 0

    asyncio.run(_run())


def test_recover_all(tmp_path):
    async def _run():
        engine, bus, http_fake, _, _ = make_test_setup(tmp_path)

        # Start a delay fault with long duration
        await engine.apply("delay", {"node": "api-1", "delay_ms": 500, "duration_s": 10.0})
        await engine.apply("drop", {"node": "api-2", "pct": 50, "duration_s": 10.0})
        assert len(engine.get_active()) == 2

        http_fake.calls.clear()

        # Apply recover_all
        rec = await engine.apply("recover_all")
        assert rec["status"] == "ok"
        assert rec["cleared_faults"] == 2
        assert len(engine.get_active()) == 0

        # Ensure all nodes received reset payload
        reset_nodes = {c["node"] for c in http_fake.calls if c["payload"] == {"delay_ms": 0, "drop_pct": 0.0, "cpu_burn": False}}
        assert reset_nodes == {"api-1", "api-2", "api-3"}

    asyncio.run(_run())


def test_kill_api(tmp_path):
    async def _run():
        engine, bus, _, docker_fake, nodes = make_test_setup(tmp_path)

        # Specific node kill
        res1 = await engine.apply("kill_api", {"node": "api-1"})
        assert res1["status"] == "applied"
        assert res1["node"] == "api-1"
        assert docker_fake.containers.get("api-1").stopped is True

        # Simulate failure detector updating the state of api-1
        nodes["api-1"].state = "failed"

        # Random node kill
        res2 = await engine.apply("kill_api", {})
        assert res2["status"] == "applied"
        assert res2["node"] in ("api-2", "api-3")
        assert docker_fake.containers.get(res2["node"]).stopped is True

    asyncio.run(_run())


def test_kill_chunk_and_corrupt_chunk(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))
        nodes = {
            "api-1": DummyNode(name="api-1", role="api", zone="zone-a", state="healthy"),
            "chunk-1": DummyNode(name="chunk-1", role="chunk", zone="zone-a", state="healthy"),
            "chunk-2": DummyNode(name="chunk-2", role="chunk", zone="zone-b", state="healthy"),
            "chunk-3": DummyNode(name="chunk-3", role="chunk", zone="zone-c", state="healthy"),
        }
        docker_fake = FakeDockerClient(["api-1", "chunk-1", "chunk-2", "chunk-3"])
        corrupted: list[tuple[str, str]] = []

        async def fake_corrupt(node: str, chunk_id: str):
            corrupted.append((node, chunk_id))

        async def fake_cluster():
            return {
                "chunks": {
                    "big.bin_chunk_0": {
                        "actual_servers": ["chunk-1", "chunk-2", "chunk-3"],
                        "locations": ["chunk-1", "chunk-2", "chunk-3"],
                    }
                }
            }

        engine = ChaosEngine(
            node_getter=lambda: nodes,
            event_bus=bus,
            docker_client=docker_fake,
            chunk_corruptor=fake_corrupt,
            fs_cluster_fetcher=fake_cluster,
        )

        # kill_chunk explicit and random
        res1 = await engine.apply("kill_chunk", {"node": "chunk-1"})
        assert res1 == {"status": "applied", "action": "kill_chunk", "node": "chunk-1"}
        assert docker_fake.containers.get("chunk-1").stopped is True
        nodes["chunk-1"].state = "failed"

        res2 = await engine.apply("kill_chunk", {})
        assert res2["status"] == "applied"
        assert res2["node"] in ("chunk-2", "chunk-3")

        # corrupt_chunk with omitted chunk_id resolves from cluster
        c1 = await engine.apply("corrupt_chunk", {"node": "chunk-2"})
        assert c1 == {
            "status": "applied",
            "action": "corrupt_chunk",
            "node": "chunk-2",
            "chunk_id": "big.bin_chunk_0",
        }
        assert corrupted == [("chunk-2", "big.bin_chunk_0")]

        # corrupt_chunk with explicit chunk_id
        c2 = await engine.apply(
            "corrupt_chunk", {"node": "chunk-3", "chunk_id": "explicit_chunk_9"}
        )
        assert c2["chunk_id"] == "explicit_chunk_9"
        assert corrupted[-1] == ("chunk-3", "explicit_chunk_9")

        # Unknown chunk node -> 422
        with pytest.raises(HTTPException) as exc:
            await engine.apply("kill_chunk", {"node": "api-1"})
        assert exc.value.status_code == 422

    asyncio.run(_run())


def test_kill_storage(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))
        nodes = {
            "api-1": DummyNode(name="api-1", role="api", zone="zone-a", state="healthy"),
            "storage-1": DummyNode(name="storage-1", role="storage", zone="zone-a", state="healthy"),
            "storage-2": DummyNode(name="storage-2", role="storage", zone="zone-b", state="healthy"),
            "storage-3": DummyNode(name="storage-3", role="storage", zone="zone-c", state="healthy"),
        }
        docker_fake = FakeDockerClient(["api-1", "storage-1", "storage-2", "storage-3"])
        engine = ChaosEngine(
            node_getter=lambda: nodes,
            event_bus=bus,
            docker_client=docker_fake,
        )

        # Specific storage node kill
        res1 = await engine.apply("kill_storage", {"node": "storage-2"})
        assert res1["status"] == "applied"
        assert res1["action"] == "kill_storage"
        assert res1["node"] == "storage-2"
        assert docker_fake.containers.get("storage-2").stopped is True
        nodes["storage-2"].state = "failed"

        # Random healthy storage node kill (must pick from storage-1 or storage-3, never api-1)
        res2 = await engine.apply("kill_storage", {})
        assert res2["status"] == "applied"
        assert res2["node"] in ("storage-1", "storage-3")
        assert docker_fake.containers.get(res2["node"]).stopped is True

        # Unknown storage node -> 422
        with pytest.raises(HTTPException) as exc:
            await engine.apply("kill_storage", {"node": "api-1"})
        assert exc.value.status_code == 422

        # No healthy storage nodes -> 422
        nodes["storage-1"].state = "failed"
        nodes["storage-3"].state = "failed"
        with pytest.raises(HTTPException) as exc2:
            await engine.apply("kill_storage", {})
        assert exc2.value.status_code == 422

    asyncio.run(_run())


def test_kill_worker(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))
        nodes = {
            "api-1": DummyNode(name="api-1", role="api", zone="zone-a", state="healthy"),
            "worker-1": DummyNode(name="worker-1", role="worker", zone="zone-a", state="healthy"),
            "worker-2": DummyNode(name="worker-2", role="worker", zone="zone-b", state="healthy"),
        }
        docker_fake = FakeDockerClient(["api-1", "worker-1", "worker-2"])
        engine = ChaosEngine(
            node_getter=lambda: nodes,
            event_bus=bus,
            docker_client=docker_fake,
        )

        res1 = await engine.apply("kill_worker", {"node": "worker-2"})
        assert res1 == {"status": "applied", "action": "kill_worker", "node": "worker-2"}
        assert docker_fake.containers.get("worker-2").stopped is True
        nodes["worker-2"].state = "failed"

        res2 = await engine.apply("kill_worker", {})
        assert res2["status"] == "applied"
        assert res2["action"] == "kill_worker"
        assert res2["node"] == "worker-1"
        assert docker_fake.containers.get("worker-1").stopped is True

        with pytest.raises(HTTPException) as exc:
            await engine.apply("kill_worker", {"node": "api-1"})
        assert exc.value.status_code == 422

        nodes["worker-1"].state = "failed"
        with pytest.raises(HTTPException) as exc2:
            await engine.apply("kill_worker", {})
        assert exc2.value.status_code == 422

    asyncio.run(_run())


def test_kill_cache_timed_and_recover_all(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))
        nodes = {"api-1": DummyNode(name="api-1", zone="zone-a", state="healthy")}
        docker_fake = FakeDockerClient(["api-1", "redis"])
        http_fake = FakeHTTPClient()
        engine = ChaosEngine(
            node_getter=lambda: nodes,
            event_bus=bus,
            docker_client=docker_fake,
            http_poster=http_fake.post,
        )

        res = await engine.apply("kill_cache", {"duration_s": 0.15})
        assert res["status"] == "applied"
        assert res["action"] == "kill_cache"
        assert res["node"] == "redis"
        assert docker_fake.containers.get("redis").stopped is True
        assert any(f["action"] == "kill_cache" for f in engine.get_active())

        await asyncio.sleep(0.25)
        assert docker_fake.containers.get("redis").stopped is False
        assert len(engine.get_active()) == 0

        # Also verify recover_all restores redis early
        await engine.apply("kill_cache", {"duration_s": 10})
        assert docker_fake.containers.get("redis").stopped is True
        await engine.apply("recover_all", {})
        assert docker_fake.containers.get("redis").stopped is False

    asyncio.run(_run())


def test_partition_storage_and_heal_actions(tmp_path):
    async def _run():
        storage_calls = []

        async def fake_storage_post(node: str, payload: dict):
            storage_calls.append({"node": node, "payload": payload})

        engine, bus, _, _, _ = make_test_setup(tmp_path)
        engine.storage_poster = fake_storage_post

        # Apply partition
        res = await engine.apply("partition_storage", {
            "groups": [["storage-1", "storage-2"], ["storage-3"]],
            "duration_s": 0.5,
        })
        assert res["status"] == "applied"
        assert res["groups"] == [["storage-1", "storage-2"], ["storage-3"]]
        assert len(storage_calls) >= 3

        # Heal partition
        heal_res = await engine.apply("heal_partition")
        assert heal_res["status"] == "healed"

    asyncio.run(_run())


def test_spike_action(tmp_path):
    async def _run():
        engine, bus, _, _, _ = make_test_setup(tmp_path)
        spike_called = []

        async def fake_runner(url, path, rps, duration_s):
            spike_called.append({"url": url, "path": path, "rps": rps, "duration_s": duration_s})
            await asyncio.sleep(0.05)
            return {"sent": 10, "ok": 10, "failed": 0, "p95": 5.0}

        engine.loadgen_runner = fake_runner

        res = await engine.apply("spike", {"rps": 50, "duration_s": 0.05, "path": "/whoami"})
        assert res["status"] == "applied"
        assert res["action"] == "spike"

        active = engine.get_active()
        assert len(active) == 1
        assert active[0]["action"] == "spike"

        await asyncio.sleep(0.1)
        assert len(engine.get_active()) == 0
        assert len(spike_called) == 1
        assert spike_called[0]["rps"] == 50

    asyncio.run(_run())


def test_404_unknown_action(tmp_path):
    async def _run():
        engine, _, _, _, _ = make_test_setup(tmp_path)

        with pytest.raises(HTTPException) as exc:
            await engine.apply("non_existent_chaos_action")
        assert exc.value.status_code == 404

    asyncio.run(_run())


def test_422_bad_values(tmp_path):
    async def _run():
        engine, _, _, _, _ = make_test_setup(tmp_path)

        # Negative duration
        with pytest.raises(HTTPException) as exc:
            await engine.apply("delay", {"delay_ms": 100, "duration_s": -5})
        assert exc.value.status_code == 422

        # Negative delay_ms
        with pytest.raises(HTTPException) as exc:
            await engine.apply("delay", {"delay_ms": -10, "duration_s": 5})
        assert exc.value.status_code == 422

        # pct > 100
        with pytest.raises(HTTPException) as exc:
            await engine.apply("drop", {"pct": 150, "duration_s": 5})
        assert exc.value.status_code == 422

        # pct < 0
        with pytest.raises(HTTPException) as exc:
            await engine.apply("drop", {"pct": -1, "duration_s": 5})
        assert exc.value.status_code == 422

        # invalid node
        with pytest.raises(HTTPException) as exc:
            await engine.apply("delay", {"node": "unknown-node", "delay_ms": 100, "duration_s": 5})
        assert exc.value.status_code == 422

    asyncio.run(_run())
