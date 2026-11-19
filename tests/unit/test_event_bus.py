import asyncio
import json
from pathlib import Path
import pytest
import sys

# Ensure services/controller is in sys.path
repo_root = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(repo_root / "services" / "controller"))

from event_bus import EventBus, EventStore, make_event


def test_publish_and_subscribe(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))

        q = bus.subscribe()
        event = make_event("node_suspect", "warning", "Node api-1 is suspect", node="api-1")
        bus.publish(event)

        msg = await asyncio.wait_for(q.get(), timeout=1.0)
        assert msg["type"] == "event"
        assert msg["payload"]["type"] == "node_suspect"
        assert msg["payload"]["node"] == "api-1"
        assert msg["payload"]["severity"] == "warning"

        # Verify event stored in EventStore
        assert bus.store.count() == 1
        assert bus.store.get_last(10)[0]["id"] == event["id"]

        # Verify log file appended as JSON line
        assert log_file.exists()
        lines = log_file.read_text().strip().splitlines()
        assert len(lines) == 1
        logged_event = json.loads(lines[0])
        assert logged_event["id"] == event["id"]

    asyncio.run(_run())


def test_two_subscribers_both_receive(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))

        q1 = bus.subscribe()
        q2 = bus.subscribe()

        event = make_event("node_failed", "critical", "Node api-2 failed", node="api-2")
        bus.publish(event)

        msg1 = await asyncio.wait_for(q1.get(), timeout=1.0)
        msg2 = await asyncio.wait_for(q2.get(), timeout=1.0)

        assert msg1["type"] == "event"
        assert msg2["type"] == "event"
        assert msg1["payload"]["id"] == event["id"]
        assert msg2["payload"]["id"] == event["id"]

    asyncio.run(_run())


def test_limit_of_1000(tmp_path):
    log_file = tmp_path / "events.log"
    bus = EventBus(log_path=str(log_file), max_store=1000)

    # Publish 1050 events
    for i in range(1050):
        evt = make_event("scale_up", "info", f"Scale event {i}")
        bus.publish(evt)

    # Limit of 1000 must be enforced in memory
    assert bus.store.count() == 1000

    last_events = bus.store.get_last(5)
    # The last event must be event 1049
    assert last_events[-1]["message"] == "Scale event 1049"
    # First retained event in store must be event 50 (0..49 evicted)
    first_retained = bus.store.get_all()[0]
    assert first_retained["message"] == "Scale event 50"


def test_publish_node_and_unsubscribe(tmp_path):
    async def _run():
        log_file = tmp_path / "events.log"
        bus = EventBus(log_path=str(log_file))

        q = bus.subscribe()
        node_info = {"name": "api-1", "state": "healthy", "zone": "zone-a"}
        bus.publish_node(node_info)

        msg = await asyncio.wait_for(q.get(), timeout=1.0)
        assert msg["type"] == "node"
        assert msg["payload"] == node_info

        # Test unsubscribe
        bus.unsubscribe(q)
        bus.publish_node({"name": "api-2", "state": "failed"})

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(q.get(), timeout=0.2)

    asyncio.run(_run())
