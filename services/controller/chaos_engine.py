"""Chaos Engine for Sentinel Cloud (P09).

Controls fault injection, timed self-clearing faults, and fault recovery.
"""

import asyncio
from datetime import datetime, timezone
import logging
import random
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional
import uuid

try:
    from fastapi import HTTPException
except ImportError:
    class HTTPException(Exception):  # type: ignore[no-redef]
        def __init__(self, status_code: int, detail: Any = None):
            self.status_code = status_code
            self.detail = detail
            super().__init__(f"HTTP {status_code}: {detail}")

logger = logging.getLogger("chaos_engine")

UNSUPPORTED_ACTIONS: set[str] = set()

SUPPORTED_ACTIONS = {
    "kill_api",
    "kill_storage",
    "kill_chunk",
    "kill_worker",
    "kill_cache",
    "corrupt_chunk",
    "delay",
    "drop",
    "cpu_stress",
    "spike",
    "attack_wave",
    "noisy_neighbor",
    "oom_demo",
    "recover_all",
    "partition_storage",
    "heal_partition",
}


class ChaosEngine:
    """Manages active chaos faults, timed recovery, and node state adjustments."""

    def __init__(
        self,
        node_getter: Callable[[], Dict[str, Any]],
        event_bus: Any,
        docker_client: Optional[Any] = None,
        http_poster: Optional[Callable[[str, Dict[str, Any]], Awaitable[None]]] = None,
        loadgen_runner: Optional[Callable[..., Awaitable[Dict[str, Any]]]] = None,
        storage_poster: Optional[Callable[[str, Dict[str, Any]], Awaitable[None]]] = None,
        partition_notifier: Optional[Callable[[list, float], Awaitable[None]]] = None,
        fs_master_url: Optional[str] = None,
        chunk_corruptor: Optional[Callable[[str, str], Awaitable[None]]] = None,
        fs_cluster_fetcher: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None,
        cache_container: Optional[str] = None,
        cache_stopper: Optional[Callable[[str], Awaitable[None]]] = None,
        cache_starter: Optional[Callable[[str], Awaitable[None]]] = None,
        noisy_starter: Optional[Callable[..., Awaitable[Dict[str, Any]]]] = None,
        noisy_stopper: Optional[Callable[[str], Awaitable[Any]]] = None,
        oom_starter: Optional[Callable[..., Awaitable[Dict[str, Any]]]] = None,
        attack_wave_runner: Optional[Callable[[int], Awaitable[Dict[str, Any]]]] = None,
    ):
        import os

        self.node_getter = node_getter
        self.event_bus = event_bus
        self.docker_client = docker_client
        self.http_poster = http_poster or self._default_http_post
        self.loadgen_runner = loadgen_runner
        self.storage_poster = storage_poster or self._default_storage_post
        self.partition_notifier = partition_notifier
        self.fs_master_url = (
            fs_master_url or os.environ.get("FS_MASTER_URL", "http://fs-master:7100")
        ).rstrip("/")
        self.chunk_corruptor = chunk_corruptor
        self.fs_cluster_fetcher = fs_cluster_fetcher or self._default_fetch_fs_cluster
        self.cache_container = cache_container or os.environ.get("CACHE_CONTAINER", "redis")
        self.cache_stopper = cache_stopper
        self.cache_starter = cache_starter
        self.noisy_starter = noisy_starter
        self.noisy_stopper = noisy_stopper
        self.oom_starter = oom_starter
        self.attack_wave_runner = attack_wave_runner
        self._active_faults: Dict[str, Dict[str, Any]] = {}
        self._tasks: Dict[str, asyncio.Task] = {}
        self._partition_timer_task: Optional[asyncio.Task] = None

    async def _default_http_post(self, node: str, payload: Dict[str, Any]) -> None:
        url = f"http://{node}:8000/chaos"
        try:
            import httpx
            async with httpx.AsyncClient(timeout=2.0) as client:
                await client.post(url, json=payload)
        except Exception as e:
            logger.warning("Failed to dispatch chaos config to %s: %s", node, e)

    async def _default_storage_post(self, node: str, payload: Dict[str, Any]) -> None:
        url = f"http://{node}:7000/admin/partition"
        try:
            import httpx
            async with httpx.AsyncClient(timeout=2.0) as client:
                await client.post(url, json=payload)
        except Exception as e:
            logger.warning("Failed to dispatch partition config to storage %s: %s", node, e)

    async def _default_fetch_fs_cluster(self) -> Dict[str, Any]:
        import httpx
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.get(f"{self.fs_master_url}/cluster")
            resp.raise_for_status()
            return resp.json()

    def _get_nodes_by_role(self, role: str) -> Dict[str, Any]:
        """Returns all registered nodes matching ``role``."""
        all_nodes = self.node_getter()
        return {
            name: node
            for name, node in all_nodes.items()
            if getattr(node, "role", "api") == role
        }

    def get_api_nodes(self) -> Dict[str, Any]:
        """Returns all registered nodes with role 'api'."""
        return self._get_nodes_by_role("api")

    def get_storage_nodes(self) -> Dict[str, Any]:
        """Returns all registered nodes with role 'storage'."""
        return self._get_nodes_by_role("storage")

    def get_active(self) -> List[Dict[str, Any]]:
        """Lists active faults with seconds remaining."""
        now = time.time()
        active = []
        for f in list(self._active_faults.values()):
            remaining = max(0.0, round(f["end_time"] - now, 2))
            active.append({
                "id": f["id"],
                "action": f["action"],
                "node": f.get("node"),
                "target_nodes": f.get("target_nodes", []),
                "params": f.get("params", {}),
                "duration_s": f.get("duration_s", 0),
                "seconds_remaining": remaining,
            })
        return active

    async def apply(self, action: str, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        body = body or {}

        # 1. Actions returning HTTP 501
        if action in UNSUPPORTED_ACTIONS:
            raise HTTPException(status_code=501, detail="not built yet")

        # 2. Reject unknown actions with 404
        if action not in SUPPORTED_ACTIONS:
            raise HTTPException(status_code=404, detail=f"Unknown chaos action: {action}")

        # 3. Parameter validation (422)
        duration_s = body.get("duration_s")
        if duration_s is not None:
            try:
                duration_s = float(duration_s)
                if duration_s < 0:
                    raise HTTPException(status_code=422, detail="duration_s cannot be negative")
            except (ValueError, TypeError):
                raise HTTPException(status_code=422, detail="Invalid duration_s")

        if action == "kill_api":
            return await self._kill_node_by_role(body.get("node"), "api", "API", "kill_api")
        elif action == "kill_storage":
            return await self._kill_node_by_role(body.get("node"), "storage", "storage", "kill_storage")
        elif action == "kill_chunk":
            return await self._kill_node_by_role(body.get("node"), "chunk", "chunk", "kill_chunk")
        elif action == "kill_worker":
            return await self._kill_node_by_role(body.get("node"), "worker", "worker", "kill_worker")
        elif action == "kill_cache":
            return await self._apply_kill_cache(duration_s)
        elif action == "corrupt_chunk":
            return await self._apply_corrupt_chunk(body)
        elif action == "recover_all":
            return await self._apply_recover_all()
        elif action == "spike":
            return await self._apply_spike(body)
        elif action == "attack_wave":
            return await self._apply_attack_wave(body)
        elif action == "delay":
            return await self._apply_delay(body, duration_s)
        elif action == "drop":
            return await self._apply_drop(body, duration_s)
        elif action == "cpu_stress":
            return await self._apply_cpu_stress(body, duration_s)
        elif action == "noisy_neighbor":
            return await self._apply_noisy_neighbor(body, duration_s)
        elif action == "oom_demo":
            return await self._apply_oom_demo(body)
        elif action == "partition_storage":
            return await self._apply_partition_storage(body)
        elif action == "heal_partition":
            return await self._apply_heal_partition()

        raise HTTPException(status_code=404, detail=f"Unhandled action {action}")

    async def _kill_node_by_role(
        self, target_node: Optional[str], role: str, label: str, action: str
    ) -> Dict[str, Any]:
        role_nodes = self._get_nodes_by_role(role)
        if not target_node:
            healthy = [n for n, s in role_nodes.items() if getattr(s, "state", "") == "healthy"]
            if not healthy:
                raise HTTPException(status_code=422, detail=f"No healthy {label} nodes available to kill")
            target_node = random.choice(healthy)
        elif target_node not in role_nodes:
            raise HTTPException(status_code=422, detail=f"{label} node {target_node} not found")

        if self.docker_client:
            try:
                container = await asyncio.to_thread(self.docker_client.containers.get, target_node)
                await asyncio.to_thread(container.stop)
            except Exception as e:
                logger.error("Failed to stop container %s: %s", target_node, e)
                raise HTTPException(status_code=500, detail=str(e))

        node_obj = role_nodes.get(target_node)
        if node_obj is not None and hasattr(node_obj, "kill_time"):
            node_obj.kill_time = time.time()

        self._emit_event(
            "chaos_started",
            f"Killed {label} node {target_node}",
            node=target_node,
            data={"action": action, "node": target_node},
        )
        return {"status": "applied", "action": action, "node": target_node}

    async def _apply_corrupt_chunk(self, body: Dict[str, Any]) -> Dict[str, Any]:
        chunk_nodes = self._get_nodes_by_role("chunk")
        target_node = body.get("node")
        chunk_id = body.get("chunk_id")

        if target_node:
            if target_node not in chunk_nodes:
                raise HTTPException(status_code=422, detail=f"chunk node {target_node} not found")
        else:
            healthy = [n for n, s in chunk_nodes.items() if getattr(s, "state", "") == "healthy"]
            if not healthy:
                raise HTTPException(status_code=422, detail="No healthy chunk nodes available to corrupt")
            target_node = random.choice(healthy)

        if not chunk_id:
            try:
                cluster = await self.fs_cluster_fetcher()
            except Exception as exc:
                raise HTTPException(status_code=502, detail=f"Failed to query fs-master: {exc}") from exc

            chunks_map = cluster.get("chunks") or {}
            candidates = [
                cid
                for cid, info in chunks_map.items()
                if target_node in (info.get("actual_servers") or info.get("locations") or [])
            ]
            if not candidates and not body.get("node"):
                healthy_set = {
                    n for n, s in chunk_nodes.items() if getattr(s, "state", "") == "healthy"
                }
                for cid, info in chunks_map.items():
                    holders = [
                        s for s in (info.get("actual_servers") or []) if s in healthy_set
                    ]
                    if holders:
                        target_node = holders[0]
                        candidates = [cid]
                        break
            if not candidates:
                raise HTTPException(
                    status_code=422,
                    detail=f"No chunks found on {target_node} to corrupt",
                )
            chunk_id = candidates[0]

        if self.chunk_corruptor is not None:
            await self.chunk_corruptor(target_node, chunk_id)
        elif self.docker_client:
            try:
                container = await asyncio.to_thread(self.docker_client.containers.get, target_node)
                cmd = [
                    "python",
                    "-c",
                    (
                        "from pathlib import Path; import sys; "
                        "p=Path('/data/chunks')/sys.argv[1]; "
                        "b=bytearray(p.read_bytes()); "
                        "b[0]^=0xFF; "
                        "p.write_bytes(bytes(b))"
                    ),
                    str(chunk_id),
                ]
                res = await asyncio.to_thread(container.exec_run, cmd)
                exit_code = getattr(res, "exit_code", 0)
                if exit_code != 0:
                    out = getattr(res, "output", b"")
                    raise RuntimeError(f"exec_run failed (exit={exit_code}): {out}")
            except HTTPException:
                raise
            except Exception as exc:
                logger.error("Failed to corrupt chunk %s on %s: %s", chunk_id, target_node, exc)
                raise HTTPException(status_code=500, detail=str(exc)) from exc

        self._emit_event(
            "chaos_started",
            f"Corrupted chunk {chunk_id} on {target_node}",
            node=target_node,
            data={"action": "corrupt_chunk", "node": target_node, "chunk_id": chunk_id},
        )
        return {
            "status": "applied",
            "action": "corrupt_chunk",
            "node": target_node,
            "chunk_id": chunk_id,
        }

    async def _apply_spike(self, body: Dict[str, Any]) -> Dict[str, Any]:
        rps = body.get("rps", 100)
        duration_s = body.get("duration_s", 10)
        path = body.get("path", "/whoami")
        try:
            rps = float(rps)
            duration_s = float(duration_s)
        except (ValueError, TypeError):
            raise HTTPException(status_code=422, detail="Invalid rps or duration_s")

        if rps <= 0:
            raise HTTPException(status_code=422, detail="rps must be positive")
        if duration_s <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        fault = {
            "id": fault_id,
            "action": "spike",
            "node": None,
            "target_nodes": [],
            "params": {"rps": rps, "duration_s": duration_s, "path": path},
            "duration_s": duration_s,
            "start_time": now,
            "end_time": now + duration_s,
        }
        self._active_faults[fault_id] = fault

        self._emit_event(
            "chaos_started",
            f"Chaos traffic spike ({rps} rps, {duration_s}s) started against gateway",
            node=None,
            data={"action": "spike", "rps": rps, "duration_s": duration_s, "path": path, "fault_id": fault_id},
        )

        task = asyncio.create_task(
            self._run_spike_task(fault_id, rps, duration_s, path)
        )
        self._tasks[fault_id] = task

        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "spike",
            "params": {"rps": rps, "duration_s": duration_s, "path": path},
            "duration_s": duration_s,
        }

    async def _run_spike_task(self, fault_id: str, rps: float, duration_s: float, path: str):
        import os
        gateway_url = os.getenv("GATEWAY_URL", "http://sentinel-gateway:8080")
        try:
            if self.loadgen_runner:
                await self.loadgen_runner(url=gateway_url, path=path, rps=rps, duration_s=duration_s)
            else:
                from loadgen import run_loadgen
                await run_loadgen(url=gateway_url, path=path, rps=rps, duration_s=duration_s, print_results=False)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error("Spike background task failed: %s", e)
        finally:
            self._active_faults.pop(fault_id, None)
            self._tasks.pop(fault_id, None)
            self._emit_event(
                "chaos_ended",
                f"Chaos traffic spike ({rps} rps, {duration_s}s) ended",
                node=None,
                data={"action": "spike", "rps": rps, "duration_s": duration_s, "path": path, "fault_id": fault_id},
            )

    async def _default_run_attack_wave(self, count: int) -> Dict[str, Any]:
        import os
        import httpx

        gateway_url = os.getenv("GATEWAY_URL", "http://sentinel-gateway:8080").rstrip("/")
        blocked = 0
        total = 0
        async with httpx.AsyncClient(timeout=2.0) as client:
            for idx in range(count):
                mode = idx % 4
                total += 1
                try:
                    if mode == 0:
                        resp = await client.post(
                            f"{gateway_url}/arena/attack/flood",
                            headers={"X-Player": "chaos-wave"},
                        )
                    elif mode == 1:
                        resp = await client.post(
                            f"{gateway_url}/arena/attack/injection",
                            json={"key": "../etc/passwd", "value": "x"},
                            headers={"X-API-Key": "sentinel-gold-key", "X-Player": "chaos-wave"},
                        )
                    elif mode == 2:
                        resp = await client.post(
                            f"{gateway_url}/arena/attack/oversize",
                            json={"value": "A" * 5120},
                            headers={"X-API-Key": "sentinel-gold-key", "X-Player": "chaos-wave"},
                        )
                    else:
                        resp = await client.post(
                            f"{gateway_url}/arena/attack/bruteforce",
                            json={"username": "admin", "password": f"bad_{idx}"},
                            headers={"X-Player": "chaos-wave"},
                        )
                    if resp.status_code >= 400:
                        blocked += 1
                except Exception:
                    pass
        return {"total": total, "blocked": blocked}

    async def _apply_attack_wave(self, body: Dict[str, Any]) -> Dict[str, Any]:
        try:
            count = int(body.get("count", 16))
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail="Invalid attack_wave count") from exc
        if count <= 0:
            raise HTTPException(status_code=422, detail="count must be positive")
        count = min(count, 60)

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        duration_s = 5.0
        self._active_faults[fault_id] = {
            "id": fault_id,
            "action": "attack_wave",
            "node": "sentinel-gateway",
            "target_nodes": ["sentinel-gateway"],
            "params": {"count": count},
            "duration_s": duration_s,
            "start_time": now,
            "end_time": now + duration_s,
        }
        self._emit_event(
            "chaos_started",
            f"Attack wave launched ({count} multi-vector probes against gateway)",
            node="sentinel-gateway",
            data={"action": "attack_wave", "count": count, "fault_id": fault_id},
        )
        runner = self.attack_wave_runner or self._default_run_attack_wave
        res = await runner(count)

        async def _finish_wave() -> None:
            try:
                await asyncio.sleep(duration_s)
                self._active_faults.pop(fault_id, None)
                self._tasks.pop(fault_id, None)
                self._emit_event(
                    "chaos_ended",
                    f"Attack wave completed ({res.get('blocked', 0)}/{res.get('total', count)} blocked)",
                    node="sentinel-gateway",
                    data={"action": "attack_wave", "reason": "completed", "fault_id": fault_id, **res},
                )
            except asyncio.CancelledError:
                pass

        self._tasks[fault_id] = asyncio.create_task(_finish_wave())
        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "attack_wave",
            "count": count,
            **res,
        }

    async def _apply_delay(self, body: Dict[str, Any], duration_s: Optional[float]) -> Dict[str, Any]:
        delay_ms = body.get("delay_ms")
        if delay_ms is None or delay_ms < 0:
            raise HTTPException(status_code=422, detail="delay_ms must be non-negative")
        if duration_s is None or duration_s <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        target_node = body.get("node")
        api_nodes = self.get_api_nodes()
        if target_node:
            if target_node not in api_nodes:
                raise HTTPException(status_code=422, detail=f"Node {target_node} not found")
            target_nodes = [target_node]
        else:
            target_nodes = [n for n, s in api_nodes.items() if getattr(s, "state", "") == "healthy"]

        for node in target_nodes:
            await self.http_poster(node, {"delay_ms": delay_ms})

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        fault = {
            "id": fault_id,
            "action": "delay",
            "node": target_node,
            "target_nodes": target_nodes,
            "params": {"delay_ms": delay_ms},
            "duration_s": duration_s,
            "start_time": now,
            "end_time": now + duration_s,
        }
        self._active_faults[fault_id] = fault

        self._emit_event(
            "chaos_started",
            f"Chaos delay ({delay_ms}ms, {duration_s}s) started on {target_node or 'all API nodes'}",
            node=target_node,
            data={"action": "delay", "delay_ms": delay_ms, "duration_s": duration_s, "fault_id": fault_id},
        )

        task = asyncio.create_task(
            self._timer_revert(fault_id, duration_s, target_nodes, {"delay_ms": 0}, "delay", target_node)
        )
        self._tasks[fault_id] = task

        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "delay",
            "target_nodes": target_nodes,
            "duration_s": duration_s,
        }

    async def _apply_drop(self, body: Dict[str, Any], duration_s: Optional[float]) -> Dict[str, Any]:
        pct = body.get("pct")
        if pct is None or pct < 0 or pct > 100:
            raise HTTPException(status_code=422, detail="pct must be between 0 and 100")
        if duration_s is None or duration_s <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        target_node = body.get("node")
        api_nodes = self.get_api_nodes()
        if target_node:
            if target_node not in api_nodes:
                raise HTTPException(status_code=422, detail=f"Node {target_node} not found")
            target_nodes = [target_node]
        else:
            target_nodes = [n for n, s in api_nodes.items() if getattr(s, "state", "") == "healthy"]

        for node in target_nodes:
            await self.http_poster(node, {"drop_pct": float(pct)})

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        fault = {
            "id": fault_id,
            "action": "drop",
            "node": target_node,
            "target_nodes": target_nodes,
            "params": {"pct": pct},
            "duration_s": duration_s,
            "start_time": now,
            "end_time": now + duration_s,
        }
        self._active_faults[fault_id] = fault

        self._emit_event(
            "chaos_started",
            f"Chaos drop ({pct}%, {duration_s}s) started on {target_node or 'all API nodes'}",
            node=target_node,
            data={"action": "drop", "pct": pct, "duration_s": duration_s, "fault_id": fault_id},
        )

        task = asyncio.create_task(
            self._timer_revert(fault_id, duration_s, target_nodes, {"drop_pct": 0.0}, "drop", target_node)
        )
        self._tasks[fault_id] = task

        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "drop",
            "target_nodes": target_nodes,
            "duration_s": duration_s,
        }

    async def _apply_cpu_stress(self, body: Dict[str, Any], duration_s: Optional[float]) -> Dict[str, Any]:
        if duration_s is None or duration_s <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        target_node = body.get("node")
        api_nodes = self.get_api_nodes()
        if target_node:
            if target_node not in api_nodes:
                raise HTTPException(status_code=422, detail=f"Node {target_node} not found")
            target_nodes = [target_node]
        else:
            healthy = [n for n, s in api_nodes.items() if getattr(s, "state", "") == "healthy"]
            target_nodes = [random.choice(healthy)] if healthy else []

        for node in target_nodes:
            await self.http_poster(node, {"cpu_burn": True})

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        fault = {
            "id": fault_id,
            "action": "cpu_stress",
            "node": target_node,
            "target_nodes": target_nodes,
            "params": {"cpu_burn": True},
            "duration_s": duration_s,
            "start_time": now,
            "end_time": now + duration_s,
        }
        self._active_faults[fault_id] = fault

        self._emit_event(
            "chaos_started",
            f"Chaos cpu_stress ({duration_s}s) started on {target_node or target_nodes}",
            node=target_node,
            data={"action": "cpu_stress", "duration_s": duration_s, "fault_id": fault_id},
        )

        task = asyncio.create_task(
            self._timer_revert(fault_id, duration_s, target_nodes, {"cpu_burn": False}, "cpu_stress", target_node)
        )
        self._tasks[fault_id] = task

        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "cpu_stress",
            "target_nodes": target_nodes,
            "duration_s": duration_s,
        }

    async def _timer_revert(
        self,
        fault_id: str,
        duration_s: float,
        target_nodes: List[str],
        revert_payload: Dict[str, Any],
        action: str,
        node: Optional[str],
    ) -> None:
        try:
            await asyncio.sleep(duration_s)
            for target in target_nodes:
                await self.http_poster(target, revert_payload)
            self._active_faults.pop(fault_id, None)
            self._tasks.pop(fault_id, None)

            self._emit_event(
                "chaos_ended",
                f"Chaos fault {action} expired on {node or 'all API nodes'}",
                node=node,
                data={"action": action, "node": node, "reason": "expired", "fault_id": fault_id},
            )
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error("Error in chaos timer revert for %s: %s", fault_id, e)

    async def _apply_partition_state(self, groups: List[List[str]], duration_s: float) -> None:
        """Apply partition state module and notify each storage node of its blocked peers."""
        try:
            try:
                from partition_state import set_partition, get_blocked_for
            except ImportError:
                from app.partition_state import set_partition, get_blocked_for

            set_partition(groups, duration_s)
            all_nodes = [n for g in groups for n in g]
            for node in all_nodes:
                blocked = get_blocked_for(node)
                await self.storage_poster(node, {"blocked": blocked})
        except Exception as e:
            logger.warning("Failed to apply partition state: %s", e)

    async def _apply_partition_storage(self, body: Dict[str, Any]) -> Dict[str, Any]:
        """Inject a network partition between storage node groups."""
        groups = body.get("groups")
        if not groups or not isinstance(groups, list):
            raise HTTPException(status_code=422, detail="'groups' must be a non-empty list of lists")
        for g in groups:
            if not isinstance(g, list):
                raise HTTPException(status_code=422, detail="Each group must be a list of node name strings")

        duration_s = float(body.get("duration_s", 30))

        if self.partition_notifier is not None:
            await self.partition_notifier(groups, duration_s)
        else:
            await self._apply_partition_state(groups, duration_s)

        self._emit_event(
            "partition_started",
            f"Network partition started: groups={groups}, duration={duration_s}s",
            node=None,
            data={"groups": groups, "duration_s": duration_s},
        )

        # Cancel any existing partition timer
        if self._partition_timer_task and not self._partition_timer_task.done():
            self._partition_timer_task.cancel()

        async def _auto_heal() -> None:
            try:
                await asyncio.sleep(duration_s)
                await self._apply_heal_partition()
            except asyncio.CancelledError:
                pass

        self._partition_timer_task = asyncio.create_task(_auto_heal())

        return {"status": "applied", "groups": groups, "duration_s": duration_s}

    async def _apply_heal_partition(self) -> Dict[str, Any]:
        """Remove any active network partition."""
        if self._partition_timer_task and not self._partition_timer_task.done():
            self._partition_timer_task.cancel()
        self._partition_timer_task = None

        if self.partition_notifier is not None:
            await self.partition_notifier([], 0)
        else:
            try:
                try:
                    from partition_state import clear_partition
                except ImportError:
                    from app.partition_state import clear_partition
                clear_partition()
                for node in ["storage-1", "storage-2", "storage-3"]:
                    try:
                        await self.storage_poster(node, {"blocked": []})
                    except Exception:
                        pass
            except Exception as e:
                logger.warning("Failed to clear partition state: %s", e)

        self._emit_event(
            "partition_healed",
            "Network partition healed",
            node=None,
            data={},
        )
        return {"status": "healed"}

    async def _stop_cache_container(self) -> None:
        if self.cache_stopper is not None:
            await self.cache_stopper(self.cache_container)
            return
        if self.docker_client:
            try:
                container = await asyncio.to_thread(self.docker_client.containers.get, self.cache_container)
                await asyncio.to_thread(container.stop)
            except Exception as exc:
                logger.error("Failed to stop cache container %s: %s", self.cache_container, exc)
                raise HTTPException(status_code=500, detail=str(exc)) from exc

    async def _start_cache_container(self) -> None:
        if self.cache_starter is not None:
            await self.cache_starter(self.cache_container)
            return
        if self.docker_client:
            try:
                container = await asyncio.to_thread(self.docker_client.containers.get, self.cache_container)
                await asyncio.to_thread(container.start)
            except Exception as exc:
                logger.warning("Failed to restart cache container %s: %s", self.cache_container, exc)

    async def _timer_restart_cache(self, fault_id: str, duration_s: float) -> None:
        try:
            await asyncio.sleep(duration_s)
            await self._start_cache_container()
            self._active_faults.pop(fault_id, None)
            self._tasks.pop(fault_id, None)
            self._emit_event(
                "chaos_ended",
                f"Chaos fault kill_cache expired; restarted {self.cache_container}",
                node=self.cache_container,
                data={"action": "kill_cache", "node": self.cache_container, "reason": "expired", "fault_id": fault_id},
            )
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Error in kill_cache timer revert for %s: %s", fault_id, exc)

    async def _apply_kill_cache(self, duration_s: Optional[float]) -> Dict[str, Any]:
        resolved_dur = 10.0 if duration_s is None else float(duration_s)
        if resolved_dur <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        await self._stop_cache_container()
        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        self._active_faults[fault_id] = {
            "id": fault_id,
            "action": "kill_cache",
            "node": self.cache_container,
            "target_nodes": [self.cache_container],
            "params": {"duration_s": resolved_dur},
            "duration_s": resolved_dur,
            "start_time": now,
            "end_time": now + resolved_dur,
        }
        self._emit_event(
            "chaos_started",
            f"Killed cache container {self.cache_container} for {resolved_dur}s",
            node=self.cache_container,
            data={"action": "kill_cache", "node": self.cache_container, "duration_s": resolved_dur, "fault_id": fault_id},
        )
        self._tasks[fault_id] = asyncio.create_task(
            self._timer_restart_cache(fault_id, resolved_dur)
        )
        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "kill_cache",
            "node": self.cache_container,
            "duration_s": resolved_dur,
        }

    async def _stop_noisy_container(self, name: str = "noisy-1") -> None:
        if self.noisy_stopper is not None:
            await self.noisy_stopper(name)
            return
        if self.docker_client:
            try:
                from docker_manager import remove_container
            except ImportError:
                from app.docker_manager import remove_container
            await asyncio.to_thread(remove_container, name, self.docker_client)

    async def _timer_remove_noisy(self, fault_id: str, duration_s: float, name: str, limited: bool) -> None:
        try:
            await asyncio.sleep(duration_s)
            await self._stop_noisy_container(name)
            self._active_faults.pop(fault_id, None)
            self._tasks.pop(fault_id, None)
            self._emit_event(
                "chaos_ended",
                f"Noisy neighbor {name} (limited={limited}) removed after {duration_s}s",
                node=name,
                data={
                    "action": "noisy_neighbor",
                    "node": name,
                    "limited": limited,
                    "reason": "expired",
                    "fault_id": fault_id,
                },
            )
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Error removing noisy neighbor %s: %s", name, exc)

    async def _apply_noisy_neighbor(
        self, body: Dict[str, Any], duration_s: Optional[float]
    ) -> Dict[str, Any]:
        raw_limited = body.get("limited", False)
        if isinstance(raw_limited, str):
            limited = raw_limited.strip().lower() in ("1", "true", "yes", "on")
        else:
            limited = bool(raw_limited)
        resolved_dur = 15.0 if duration_s is None else float(duration_s)
        if resolved_dur <= 0:
            raise HTTPException(status_code=422, detail="duration_s must be positive")

        container_name = "noisy-1"
        zone = "zone-a"
        if self.noisy_starter is not None:
            launch_info = await self.noisy_starter(
                name=container_name, zone=zone, limited=limited, cpu_burn=True
            )
        elif self.docker_client:
            try:
                from docker_manager import start_api
            except ImportError:
                from app.docker_manager import start_api
            try:
                launch_info = await asyncio.to_thread(
                    start_api,
                    container_name,
                    zone,
                    docker_client=self.docker_client,
                    limited=limited,
                    cpu_burn=True,
                    cpu_burn_workers=4,
                    managed=False,
                    role="noisy",
                    connect_data_network=False,
                )
            except Exception as exc:
                logger.error("Failed to start noisy_neighbor container: %s", exc)
                raise HTTPException(status_code=500, detail=str(exc)) from exc
        else:
            launch_info = {
                "name": container_name,
                "zone": zone,
                "limited": limited,
                "nano_cpus": None,
                "mem_limit": None,
            }

        fault_id = f"chaos_{uuid.uuid4().hex[:8]}"
        now = time.time()
        self._active_faults[fault_id] = {
            "id": fault_id,
            "action": "noisy_neighbor",
            "node": container_name,
            "target_nodes": [container_name],
            "params": {"limited": limited, "duration_s": resolved_dur},
            "duration_s": resolved_dur,
            "start_time": now,
            "end_time": now + resolved_dur,
        }
        self._emit_event(
            "chaos_started",
            f"Started noisy neighbor {container_name} in {zone} (limited={limited}) for {resolved_dur}s",
            node=container_name,
            data={
                "action": "noisy_neighbor",
                "node": container_name,
                "zone": zone,
                "limited": limited,
                "duration_s": resolved_dur,
                "fault_id": fault_id,
            },
        )
        self._tasks[fault_id] = asyncio.create_task(
            self._timer_remove_noisy(fault_id, resolved_dur, container_name, limited)
        )
        return {
            "status": "applied",
            "fault_id": fault_id,
            "action": "noisy_neighbor",
            "node": container_name,
            "zone": zone,
            "limited": limited,
            "duration_s": resolved_dur,
            "nano_cpus": launch_info.get("nano_cpus"),
            "mem_limit": launch_info.get("mem_limit"),
        }

    async def _cleanup_oom_container(self, name: str, delay_s: float = 10.0) -> None:
        try:
            await asyncio.sleep(delay_s)
            if self.docker_client:
                try:
                    from docker_manager import remove_container
                except ImportError:
                    from app.docker_manager import remove_container
                await asyncio.to_thread(remove_container, name, self.docker_client)
        except asyncio.CancelledError:
            pass
        except Exception:
            pass

    async def _apply_oom_demo(self, body: Dict[str, Any]) -> Dict[str, Any]:
        try:
            mem_limit_mb = int(body.get("mem_limit_mb", 32))
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail="Invalid mem_limit_mb") from exc
        if mem_limit_mb <= 0:
            raise HTTPException(status_code=422, detail="mem_limit_mb must be positive")

        container_name = str(body.get("name") or "oom-demo")
        if self.oom_starter is not None:
            info = await self.oom_starter(name=container_name, mem_limit_mb=mem_limit_mb)
        elif self.docker_client:
            try:
                from docker_manager import start_oom_demo
            except ImportError:
                from app.docker_manager import start_oom_demo
            try:
                info = await asyncio.to_thread(
                    start_oom_demo,
                    name=container_name,
                    mem_limit_mb=mem_limit_mb,
                    docker_client=self.docker_client,
                )
            except Exception as exc:
                logger.error("Failed to start oom_demo container: %s", exc)
                raise HTTPException(status_code=500, detail=str(exc)) from exc
        else:
            info = {"name": container_name, "mem_limit": f"{mem_limit_mb}m", "container_id": ""}

        self._emit_event(
            "chaos_started",
            f"Started OOM demo container {container_name} (mem_limit={mem_limit_mb}m)",
            node=container_name,
            data={"action": "oom_demo", "container": container_name, "mem_limit_mb": mem_limit_mb},
        )
        asyncio.create_task(self._cleanup_oom_container(container_name, delay_s=10.0))
        return {
            "status": "applied",
            "action": "oom_demo",
            "container": container_name,
            "mem_limit": info.get("mem_limit", f"{mem_limit_mb}m"),
            "container_id": info.get("container_id", ""),
        }

    async def _apply_recover_all(self) -> Dict[str, Any]:
        for task in self._tasks.values():
            task.cancel()
        self._tasks.clear()

        had_kill_cache = any(
            f.get("action") == "kill_cache" for f in self._active_faults.values()
        )
        had_noisy = any(
            f.get("action") == "noisy_neighbor" for f in self._active_faults.values()
        )
        cleared_count = len(self._active_faults)
        for fault_id, fault in list(self._active_faults.items()):
            action = fault.get("action", "unknown")
            node = fault.get("node")
            self._emit_event(
                "chaos_ended",
                f"Chaos fault {action} cancelled by recover_all",
                node=node,
                data={"action": action, "node": node, "reason": "recovered", "fault_id": fault_id},
            )
        self._active_faults.clear()

        if had_kill_cache:
            await self._start_cache_container()
        if had_noisy:
            await self._stop_noisy_container("noisy-1")

        api_nodes = self.get_api_nodes()
        reset_payload = {"delay_ms": 0, "drop_pct": 0.0, "cpu_burn": False}
        for node in api_nodes.keys():
            await self.http_poster(node, reset_payload)

        # Also heal any active partition
        await self._apply_heal_partition()

        self._emit_event(
            "chaos_ended",
            "All chaos faults cleared by recover_all",
            node=None,
            data={"action": "recover_all", "reason": "recovered"},
        )
        return {"status": "ok", "message": "all faults recovered", "cleared_faults": cleared_count}

    def _emit_event(
        self,
        event_type: str,
        message: str,
        node: Optional[str] = None,
        data: Optional[Dict[str, Any]] = None,
    ) -> None:
        if hasattr(self.event_bus, "publish"):
            evt = {
                "id": f"evt_{uuid.uuid4().hex[:12]}",
                "ts": datetime.now(timezone.utc).isoformat(),
                "time": datetime.now(timezone.utc).isoformat(),
                "type": event_type,
                "severity": "info",
                "node": node,
                "message": message,
                "data": data or {},
            }
            self.event_bus.publish(evt)
