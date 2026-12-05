import asyncio
from collections import deque
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional
import uuid

logger = logging.getLogger("event_bus")


class EventStore:
    """In-memory event store with a fixed capacity (default 1000)."""

    def __init__(self, maxlen: int = 1000):
        self.maxlen = maxlen
        self._events: deque[Dict[str, Any]] = deque(maxlen=maxlen)

    def add(self, event: Dict[str, Any]) -> None:
        self._events.append(event)

    def get_last(self, limit: int = 50) -> List[Dict[str, Any]]:
        events_list = list(self._events)
        return events_list[-limit:]

    def get_all(self) -> List[Dict[str, Any]]:
        return list(self._events)

    def count(self) -> int:
        return len(self._events)

    def clear(self) -> None:
        self._events.clear()


def make_event(
    event_type: str,
    severity: str,
    message: str,
    node: Optional[str] = None,
    data: Optional[Dict[str, Any]] = None,
    **kwargs: Any,
) -> Dict[str, Any]:
    """Creates a standardized Sentinel Event dictionary."""
    utc_now = datetime.now(timezone.utc).isoformat()
    evt_data = dict(data or {})
    evt_data.update(kwargs)
    reserved = {"id", "ts", "time", "type", "severity", "node", "message", "data"}
    extra_top = {k: v for k, v in kwargs.items() if k not in reserved}
    event = {
        "id": f"evt_{uuid.uuid4().hex[:12]}",
        "ts": utc_now,
        "time": utc_now,  # backward compatibility with earlier demo scripts
        "type": event_type,
        "severity": severity,
        "node": node,
        "message": message,
        "data": evt_data,
        **extra_top,
    }
    return event


class EventBus:
    """
    In-process publish/subscribe bus using asyncio queues.
    - publish(event) stores event in EventStore (last 1000 in memory)
    - appends it as one JSON line to /data/events.log
    - streams to all active subscriber queues
    - publish_node(node) streams node updates to subscribers
    """

    def __init__(self, log_path: Optional[str] = None, max_store: int = 1000):
        self.log_path = log_path or os.getenv("EVENTS_LOG_PATH", "/data/events.log")
        # Fall back to ./data/controller/events.log if /data cannot be used
        if not os.path.isabs(self.log_path) or not os.path.exists(os.path.dirname(self.log_path)):
            if not os.path.exists("/data") and os.path.exists("./data/controller"):
                self.log_path = "./data/controller/events.log"

        self.store = EventStore(maxlen=max_store)
        self._subscribers: set[asyncio.Queue] = set()
        self._subscriber_loops: dict[asyncio.Queue, asyncio.AbstractEventLoop] = {}

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self._subscribers.add(q)
        try:
            self._subscriber_loops[q] = asyncio.get_running_loop()
        except RuntimeError:
            pass
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)
        self._subscriber_loops.pop(q, None)

    def _append_to_file(self, event: Dict[str, Any]) -> None:
        try:
            p = Path(self.log_path).resolve()
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "a", encoding="utf-8") as f:
                f.write(json.dumps(event) + "\n")
                f.flush()
        except Exception as e:
            logger.warning("Could not append event to log file %s: %s", self.log_path, e)

    def _broadcast(self, msg: Dict[str, Any]) -> None:
        try:
            current_loop: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
        except RuntimeError:
            current_loop = None
        for q in list(self._subscribers):
            target_loop = self._subscriber_loops.get(q)
            try:
                if target_loop is not None and target_loop is not current_loop and not target_loop.is_closed():
                    target_loop.call_soon_threadsafe(q.put_nowait, msg)
                else:
                    q.put_nowait(msg)
            except Exception:
                pass

    def publish(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Stores event in memory, appends to log file, and broadcasts to subscribers."""
        self.store.add(event)
        self._append_to_file(event)
        self._broadcast({"type": "event", "payload": event})
        return event

    def publish_node(self, node_info: Dict[str, Any]) -> None:
        """Broadcasts node state change to all active subscribers."""
        self._broadcast({"type": "node", "payload": node_info})

    def publish_message(self, msg_type: str, payload: Any) -> None:
        """Broadcasts a typed control-plane payload (e.g. arena_leaderboard) to subscribers."""
        self._broadcast({"type": msg_type, "payload": payload})


# Global singleton event bus instance
event_bus = EventBus()
