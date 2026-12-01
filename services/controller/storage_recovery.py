"""Storage node recovery manager for Sentinel Cloud Controller (P19).

Handles safe, single-node-at-a-time recovery for failed storage nodes:
- Emits critical 'quorum at risk' event when 2 or more storage nodes are down
- Restarts a single failed storage node via docker_manager.start_storage
- Waits for /health (port 7000) and full key_count + version sync with peers
- Marks the node healthy and emits node_replaced with mttr_s
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

try:
    from storage_lab import _node_url
except ImportError:
    from app.storage_lab import _node_url  # type: ignore[no-redef]

logger = logging.getLogger("storage_recovery")


async def _default_fetch_stats(node: str) -> Optional[Dict[str, Any]]:
    """Fetch GET /admin/stats from a storage node."""
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            resp = await client.get(_node_url(node, "/admin/stats"))
            if resp.status_code == 200:
                return resp.json()
    except Exception as exc:
        logger.debug("Failed to fetch stats from %s: %s", node, exc)
    return None


async def _default_fetch_keys(node: str) -> Optional[Dict[str, Dict[str, Any]]]:
    """Fetch paged GET /store key/version entries from a storage node."""
    entries: Dict[str, Dict[str, Any]] = {}
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            after_key: Optional[str] = None
            while True:
                params: Dict[str, Any] = {"limit": 100}
                if after_key is not None:
                    params["after_key"] = after_key
                resp = await client.get(_node_url(node, "/store"), params=params)
                if resp.status_code != 200:
                    return None
                batch = resp.json().get("keys", [])
                if not batch:
                    break
                for item in batch:
                    entries[item["key"]] = {
                        "version": item.get("version"),
                        "ts": item.get("ts"),
                    }
                if len(batch) < 100:
                    break
                after_key = batch[-1]["key"]
        return entries
    except Exception as exc:
        logger.debug("Failed to fetch key list from %s: %s", node, exc)
        return None


class StorageRecoveryManager:
    """Coordinates safe one-at-a-time recovery and sync verification for storage."""

    def __init__(
        self,
        node_getter: Callable[[], Dict[str, Any]],
        event_adder: Callable[..., Any],
        node_notifier: Callable[[Any], None],
        start_storage_fn: Callable[[str, str], Any],
        health_checker: Callable[[str], Awaitable[tuple[bool, bool, float]]],
        stats_fetcher: Optional[Callable[[str], Awaitable[Optional[Dict[str, Any]]]]] = None,
        keys_fetcher: Optional[Callable[[str], Awaitable[Optional[Dict[str, Dict[str, Any]]]]]] = None,
        partition_syncer: Optional[Callable[[str], Awaitable[None]]] = None,
        health_timeout_s: float = 20.0,
        sync_timeout_s: float = 45.0,
        poll_interval_s: float = 0.5,
    ) -> None:
        self.node_getter = node_getter
        self.event_adder = event_adder
        self.node_notifier = node_notifier
        self.start_storage_fn = start_storage_fn
        self.health_checker = health_checker
        self.stats_fetcher = stats_fetcher or _default_fetch_stats
        self.keys_fetcher = keys_fetcher or _default_fetch_keys
        self.partition_syncer = partition_syncer
        self.health_timeout_s = health_timeout_s
        self.sync_timeout_s = sync_timeout_s
        self.poll_interval_s = poll_interval_s
        self._lock = asyncio.Lock()
        self._last_risk_set: frozenset[str] = frozenset()

    def _storage_nodes(self) -> List[Any]:
        return [
            n
            for n in self.node_getter().values()
            if getattr(n, "role", "api") == "storage"
        ]

    def is_recovering(self) -> bool:
        if self._lock.locked():
            return True
        return any(
            getattr(n, "state", "") == "replacing" for n in self._storage_nodes()
        )

    def check_quorum_risk(
        self, down_nodes: List[Any], trigger_node: Optional[str] = None
    ) -> bool:
        """Emit a critical 'quorum at risk' event if 2+ storage nodes are down."""
        if len(down_nodes) < 2:
            self._last_risk_set = frozenset()
            return False

        risk_set = frozenset(n.name for n in down_nodes)
        if risk_set != self._last_risk_set:
            self._last_risk_set = risk_set
            names_str = ", ".join(sorted(risk_set))
            self.event_adder(
                event_type="quorum_at_risk",
                node=trigger_node,
                message=f"quorum at risk: {len(down_nodes)} storage nodes down ({names_str})",
                severity="critical",
                down_nodes=sorted(risk_set),
            )
        return True

    async def is_synced_with_peers(self, node_name: str, peers: List[str]) -> bool:
        """Verify target node matches peer key_count (via /admin/stats) and versions (/store)."""
        if not peers:
            return True

        targets = [node_name] + peers
        stats_results = await asyncio.gather(
            *(self.stats_fetcher(n) for n in targets), return_exceptions=True
        )
        target_stats = stats_results[0]
        if isinstance(target_stats, Exception) or target_stats is None:
            return False

        target_count = target_stats.get("key_count")
        if target_count is None:
            return False

        reachable_peers: List[str] = []
        for peer_name, p_stats in zip(peers, stats_results[1:]):
            if isinstance(p_stats, Exception) or p_stats is None:
                continue
            if p_stats.get("key_count") != target_count:
                return False
            reachable_peers.append(peer_name)

        if not reachable_peers:
            return False

        key_targets = [node_name] + reachable_peers
        key_results = await asyncio.gather(
            *(self.keys_fetcher(n) for n in key_targets), return_exceptions=True
        )
        target_keys = key_results[0]
        if isinstance(target_keys, Exception) or target_keys is None:
            return False

        target_versions = {k: v.get("version") for k, v in target_keys.items()}
        for p_keys in key_results[1:]:
            if isinstance(p_keys, Exception) or p_keys is None:
                return False
            peer_versions = {k: v.get("version") for k, v in p_keys.items()}
            if target_versions != peer_versions:
                return False

        return True

    async def _call_start_storage(self, name: str, zone: str) -> Any:
        res = self.start_storage_fn(name, zone)
        if inspect.isawaitable(res):
            return await res
        return res

    async def recover(self, node_name: str) -> bool:
        """Recover a single failed storage node while preserving its named volume."""
        storage_nodes = self._storage_nodes()
        target = next((n for n in storage_nodes if n.name == node_name), None)
        if target is None or getattr(target, "state", "") != "failed":
            return False

        down_nodes = [
            n for n in storage_nodes if getattr(n, "state", "") in ("failed", "replacing")
        ]
        self.check_quorum_risk(down_nodes, trigger_node=node_name)

        if self._lock.locked() or any(
            getattr(n, "state", "") == "replacing" for n in storage_nodes
        ):
            logger.warning(
                "Storage recovery already active; skipping simultaneous start for %s",
                node_name,
            )
            return False

        async with self._lock:
            storage_nodes = self._storage_nodes()
            target = next((n for n in storage_nodes if n.name == node_name), None)
            if target is None or getattr(target, "state", "") != "failed":
                return False
            if any(
                getattr(n, "state", "") == "replacing" and n.name != node_name
                for n in storage_nodes
            ):
                return False

            t_fail = (
                getattr(target, "kill_time", None)
                or getattr(target, "first_failure_time", None)
                or time.time()
            )
            t_detect = getattr(target, "failed_time", None) or time.time()
            detect_s = max(0.0, round(t_detect - t_fail, 2))
            zone = getattr(target, "zone", "zone-a")

            logger.info(
                "Initiating storage recovery for %s (zone=%s, detect_s=%.2f)",
                node_name,
                zone,
                detect_s,
            )
            target.state = "replacing"
            self.node_notifier(target)

            try:
                await self._call_start_storage(node_name, zone)
            except Exception as exc:
                logger.error("Failed to restart storage node %s: %s", node_name, exc)
                target.state = "failed"
                self.node_notifier(target)
                return False

            if self.partition_syncer is not None:
                try:
                    await self.partition_syncer(node_name)
                except Exception as exc:
                    logger.debug("Partition sync failed for %s: %s", node_name, exc)

            # Wait for /health on port 7000
            healthy_up = False
            last_lat = 0.0
            health_deadline = time.time() + self.health_timeout_s
            while time.time() < health_deadline:
                success, ready, lat = await self.health_checker(node_name)
                if success and ready:
                    healthy_up = True
                    last_lat = lat
                    break
                await asyncio.sleep(self.poll_interval_s)

            if not healthy_up:
                logger.error(
                    "Restarted storage node %s failed /health within %.1fs",
                    node_name,
                    self.health_timeout_s,
                )
                target.state = "failed"
                self.node_notifier(target)
                return False

            # Wait for key count and versions to match healthy peers
            synced = False
            sync_deadline = time.time() + self.sync_timeout_s
            while time.time() < sync_deadline:
                peers = [
                    n.name
                    for n in self._storage_nodes()
                    if n.name != node_name and getattr(n, "state", "") == "healthy"
                ]
                if await self.is_synced_with_peers(node_name, peers):
                    synced = True
                    break
                await asyncio.sleep(self.poll_interval_s)

            if not synced:
                logger.error(
                    "Restarted storage node %s did not sync with peers within %.1fs",
                    node_name,
                    self.sync_timeout_s,
                )
                target.state = "failed"
                self.node_notifier(target)
                return False

            target.state = "healthy"
            target.consecutive_failures = 0
            target.last_latency_ms = round(last_lat, 2)
            target.kill_time = None
            target.first_failure_time = None
            target.failed_time = None
            self.node_notifier(target)

            remaining_down = [
                n
                for n in self._storage_nodes()
                if getattr(n, "state", "") in ("failed", "replacing")
            ]
            if len(remaining_down) < 2:
                self._last_risk_set = frozenset()

            recover_s = max(0.0, round(time.time() - t_fail, 2))
            self.event_adder(
                event_type="node_replaced",
                node=node_name,
                message=f"Storage node {node_name} recovered and synced with peers",
                severity="info",
                detect_s=detect_s,
                recover_s=recover_s,
                mttd_s=detect_s,
                mttr_s=recover_s,
                role="storage",
            )
            logger.info("Storage node %s recovered and synced (mttr_s=%.2f)", node_name, recover_s)
            return True
