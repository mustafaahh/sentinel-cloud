"""Chunk server delayed recovery manager for Sentinel Cloud Controller (P22).

Waits ``restart_delay_s`` (default 10s) after a chunk server is marked failed,
then restarts the container with its exact name and named ``/data`` volume.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import time
from typing import Any, Awaitable, Callable, Dict, Optional

logger = logging.getLogger("chunk_recovery")


class ChunkRecoveryManager:
    """Coordinates delayed restart of dead chunk servers preserving name and volume."""

    def __init__(
        self,
        node_getter: Callable[[], Dict[str, Any]],
        event_adder: Callable[..., Any],
        node_notifier: Callable[[Any], None],
        start_chunk_fn: Callable[[str, str], Any],
        health_checker: Callable[[str], Awaitable[tuple[bool, bool, float]]],
        restart_delay_s: Optional[float] = None,
        health_timeout_s: float = 20.0,
        poll_interval_s: float = 0.5,
    ) -> None:
        self.node_getter = node_getter
        self.event_adder = event_adder
        self.node_notifier = node_notifier
        self.start_chunk_fn = start_chunk_fn
        self.health_checker = health_checker
        self.restart_delay_s = (
            restart_delay_s
            if restart_delay_s is not None
            else float(os.getenv("CHUNK_RESTART_DELAY_S", "10.0"))
        )
        self.health_timeout_s = health_timeout_s
        self.poll_interval_s = poll_interval_s
        self._recovering: set[str] = set()

    def is_recovering(self, name: Optional[str] = None) -> bool:
        if name is not None:
            return name in self._recovering
        return bool(self._recovering)

    async def recover(self, failed_node_name: str) -> bool:
        """Wait restart_delay_s, then restart failed chunk server with same name and volume."""
        if failed_node_name in self._recovering:
            return False

        nodes = self.node_getter()
        node = nodes.get(failed_node_name)
        if node is None or getattr(node, "role", "") != "chunk":
            return False

        self._recovering.add(failed_node_name)
        try:
            if self.restart_delay_s > 0:
                await asyncio.sleep(self.restart_delay_s)

            node = self.node_getter().get(failed_node_name)
            if node is None or getattr(node, "state", "") != "failed":
                return False

            node.state = "replacing"
            self.node_notifier(node)
            t_start = time.time()

            res = self.start_chunk_fn(failed_node_name, node.zone)
            if inspect.isawaitable(res):
                await res

            deadline = time.time() + self.health_timeout_s
            healthy = False
            while time.time() < deadline:
                ok, ready, lat = await self.health_checker(failed_node_name)
                if ok and ready:
                    node.last_latency_ms = round(lat, 2)
                    healthy = True
                    break
                await asyncio.sleep(self.poll_interval_s)

            if not healthy:
                node.state = "failed"
                self.node_notifier(node)
                logger.error("Chunk node %s failed to pass /health after restart", failed_node_name)
                return False

            node.state = "healthy"
            node.consecutive_failures = 0
            node.first_failure_time = None
            self.node_notifier(node)

            mttr_s = round(
                time.time() - (getattr(node, "failed_time", None) or t_start),
                2,
            )
            self.event_adder(
                event_type="node_replaced",
                node=failed_node_name,
                message=f"Chunk node {failed_node_name} restarted with volume in {node.zone}",
                severity="info",
                role="chunk",
                zone=node.zone,
                mttr_s=mttr_s,
            )
            return True
        except Exception as exc:
            logger.error("Chunk recovery failed for %s: %s", failed_node_name, exc)
            node = self.node_getter().get(failed_node_name)
            if node is not None:
                node.state = "failed"
                self.node_notifier(node)
            return False
        finally:
            self._recovering.discard(failed_node_name)
