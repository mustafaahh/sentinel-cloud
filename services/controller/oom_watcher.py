"""Docker event listener for OOM-killed containers (P30)."""

from __future__ import annotations

import asyncio
from collections import deque
import logging
import threading
import time
from typing import Any, Callable, Iterable, Optional

logger = logging.getLogger("oom_watcher")


class DockerOOMWatcher:
    """Watches Docker container events and publishes ``oom_killed`` on OOM kills."""

    def __init__(
        self,
        docker_client: Optional[Any],
        on_oom_killed: Callable[[str, dict[str, Any]], Any],
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ) -> None:
        self.docker_client = docker_client
        self.on_oom_killed = on_oom_killed
        self.loop = loop
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._seen_oom_ids: deque[str] = deque(maxlen=256)

    def _emit(self, container_name: str, payload: dict[str, Any]) -> None:
        if self.loop is not None and self.loop.is_running():
            self.loop.call_soon_threadsafe(self.on_oom_killed, container_name, payload)
        else:
            self.on_oom_killed(container_name, payload)

    def _is_oom_die(self, event: dict[str, Any], container_id: str) -> bool:
        attrs = (event.get("Actor") or {}).get("Attributes") or {}
        if str(attrs.get("oomkilled", "")).lower() == "true":
            return True
        if str(attrs.get("exitCode", "")) != "137" or not self.docker_client or not container_id:
            return False
        try:
            container = self.docker_client.containers.get(container_id)
            if hasattr(container, "reload"):
                container.reload()
            state = (getattr(container, "attrs", None) or {}).get("State") or {}
            return bool(state.get("OOMKilled", False))
        except Exception:
            return False

    def process_event(self, event: dict[str, Any]) -> bool:
        """Process a single decoded Docker event; return True if ``oom_killed`` emitted."""
        if event.get("Type") != "container":
            return False

        action = str(event.get("Action") or event.get("status") or "").lower()
        actor = event.get("Actor") or {}
        cid = str(actor.get("ID") or event.get("id") or "")
        attrs = actor.get("Attributes") or {}
        name = str(attrs.get("name") or cid[:12] or "unknown")

        is_oom = False
        if action == "oom":
            is_oom = True
        elif action == "die":
            if cid and cid in self._seen_oom_ids:
                return False
            is_oom = self._is_oom_die(event, cid)

        if not is_oom:
            return False

        if cid:
            if cid in self._seen_oom_ids:
                return False
            self._seen_oom_ids.append(cid)

        payload = {
            "container": name,
            "container_id": cid[:12] if cid else "",
            "image": attrs.get("image", ""),
            "action": action,
            "oom_killed": True,
        }
        self._emit(name, payload)
        return True

    def watch_stream(self, stream: Iterable[dict[str, Any]]) -> None:
        """Consume an event stream until stop is requested or stream ends."""
        for event in stream:
            if self._stop_event.is_set():
                break
            if isinstance(event, dict):
                try:
                    self.process_event(event)
                except Exception as exc:
                    logger.debug("Error processing Docker event: %s", exc)

    def _run_loop(self) -> None:
        if not self.docker_client:
            return
        since = int(time.time())
        while not self._stop_event.is_set():
            try:
                stream = self.docker_client.events(
                    decode=True,
                    since=since,
                    filters={"type": "container"},
                )
                self.watch_stream(stream)
            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.warning("Docker OOM watcher stream error: %s", exc)
                    self._stop_event.wait(1.0)
            since = int(time.time())

    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        if loop is not None:
            self.loop = loop
        if not self.docker_client:
            logger.info("Docker client unavailable; OOM watcher not started")
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="docker-oom-watcher", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=1.5)
        self._thread = None
