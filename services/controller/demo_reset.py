"""Full cluster demo reset helper for Sentinel Controller."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
import logging
import re
from typing import Any, Awaitable, Callable, Optional

try:
    from sentinel_common.config import get_cluster_config
except ImportError:
    get_cluster_config = None  # type: ignore[assignment]

logger = logging.getLogger("controller.demo_reset")

_BASE_INFRA_CONTAINERS = frozenset({
    "redis",
    "fs-master",
    "batch-master",
    "sentinel-gateway",
    "dashboard",
})
_TRANSIENT_CHAOS_CONTAINERS = ("noisy-1", "oom-demo")
_ZONES = ("zone-a", "zone-b", "zone-c")


def _api_sort_key(name: str) -> tuple[int, int, str]:
    m = re.match(r"^api-(\d+)$", name)
    return (0, int(m.group(1)), name) if m else (1, 0, name)


def _get_default_api_replicas(config_path: Optional[str] = None) -> int:
    if get_cluster_config is not None:
        try:
            return max(1, int(get_cluster_config(config_path).get("api_replicas", 3)))
        except Exception:
            pass
    return 3


def _clear_node_failures(node: Any, state: Optional[str] = None, lat: Optional[float] = None) -> None:
    if state is not None:
        node.state = state
    node.consecutive_failures = 0
    node.first_failure_time = None
    node.kill_time = None
    node.failed_time = None
    if lat is not None:
        node.last_latency_ms = round(lat, 2)


async def _ensure_tier_containers(
    *,
    docker_client: Any,
    existing_names: set[str],
    nodes: dict[str, Any],
    node_factory: Callable[..., Any],
    notify_node_changed: Callable[[Any], None],
    role: str,
    prefix: str,
    expected_count: int,
    starter_fn: Optional[Callable[..., Any]],
    restarted: list[str],
) -> None:
    if starter_fn is None:
        return
    has_tier = any(
        n.startswith(prefix) for n in existing_names
    ) or any(
        getattr(n, "role", "") == role for n in nodes.values()
    )
    if not has_tier:
        return
    for idx in range(1, expected_count + 1):
        cname = f"{prefix}{idx}"
        if cname in existing_names:
            continue
        existing_node = nodes.get(cname)
        zone = getattr(existing_node, "zone", _ZONES[(idx - 1) % len(_ZONES)])
        try:
            await asyncio.to_thread(starter_fn, cname, zone, docker_client=docker_client)
            existing_names.add(cname)
            restarted.append(cname)
            if cname not in nodes:
                nodes[cname] = node_factory(name=cname, zone=zone, state="starting", role=role)
            else:
                _clear_node_failures(nodes[cname], state="starting")
            notify_node_changed(nodes[cname])
        except Exception as exc:
            logger.warning("Demo reset failed to recreate %s container %s: %s", role, cname, exc)


async def _reconcile_api_replicas(
    *,
    docker_client: Any,
    existing_api_names: list[str],
    default_replicas: int,
    nodes: dict[str, Any],
    node_factory: Callable[..., Any],
    notify_node_changed: Callable[[Any], None],
    event_bus: Any,
    start_api_fn: Optional[Callable[..., Any]],
    remove_container_fn: Optional[Callable[..., Any]],
    network_name: str,
    restarted: list[str],
    removed: list[str],
) -> None:
    ordered = sorted(set(existing_api_names), key=_api_sort_key)
    if len(ordered) > default_replicas:
        for extra in ordered[default_replicas:]:
            if docker_client is not None and remove_container_fn is not None:
                try:
                    await asyncio.to_thread(remove_container_fn, extra, docker_client=docker_client)
                except Exception as exc:
                    logger.warning("Demo reset failed removing extra API container %s: %s", extra, exc)
            removed_node = nodes.pop(extra, None)
            zone = getattr(removed_node, "zone", "zone-a") if removed_node is not None else "zone-a"
            if event_bus is not None and hasattr(event_bus, "publish_node"):
                event_bus.publish_node({"name": extra, "state": "removed", "role": "api", "zone": zone})
            removed.append(extra)
    elif len(ordered) < default_replicas and docker_client is not None and start_api_fn is not None:
        used = set(ordered)
        next_idx = 1
        while len(used) < default_replicas:
            while f"api-{next_idx}" in used:
                next_idx += 1
            cname = f"api-{next_idx}"
            zone = _ZONES[(next_idx - 1) % len(_ZONES)]
            try:
                await asyncio.to_thread(
                    start_api_fn,
                    cname,
                    zone,
                    docker_client=docker_client,
                    edge_network=network_name,
                    limited=True,
                )
                used.add(cname)
                restarted.append(cname)
                nodes[cname] = node_factory(name=cname, zone=zone, state="starting", role="api")
                notify_node_changed(nodes[cname])
            except Exception as exc:
                logger.warning("Demo reset failed starting API node %s: %s", cname, exc)
                break


async def execute_demo_reset(
    *,
    chaos_engine: Any,
    autoscaler: Any,
    checker: Any,
    vote_tracker: Any,
    arena_manager: Any,
    vote_lab: Any,
    ramp_runner: Any,
    nodes: dict[str, Any],
    node_factory: Callable[..., Any],
    notify_node_changed: Callable[[Any], None],
    add_event: Callable[..., Any],
    event_bus: Any,
    acknowledged_incidents: set[str],
    docker_client: Any = None,
    start_api_fn: Optional[Callable[..., Any]] = None,
    start_storage_fn: Optional[Callable[..., Any]] = None,
    start_chunk_fn: Optional[Callable[..., Any]] = None,
    remove_container_fn: Optional[Callable[..., Any]] = None,
    sync_upstreams_fn: Optional[Callable[[], Any]] = None,
    health_checker: Optional[Callable[[str, str], Awaitable[tuple[bool, bool, float]]]] = None,
    replacement_lock: Optional[asyncio.Lock] = None,
    default_replicas: Optional[int] = None,
    network_name: str = "sentinel-net",
    health_wait_timeout_s: float = 10.0,
    health_poll_interval_s: float = 0.25,
) -> dict[str, Any]:
    """Restore cluster faults, partitions, API replicas, containers, labs, and incidents to baseline."""
    target_replicas = max(1, int(default_replicas if default_replicas is not None else _get_default_api_replicas()))
    auto_lock = getattr(autoscaler, "_lock", None)
    rep_ctx = replacement_lock if replacement_lock is not None else nullcontext()
    auto_ctx = auto_lock if auto_lock is not None else nullcontext()

    restarted: list[str] = []
    removed: list[str] = []

    async with auto_ctx:
        async with rep_ctx:
            await chaos_engine.apply("recover_all", {})
            if docker_client is not None and remove_container_fn is not None:
                for transient in _TRANSIENT_CHAOS_CONTAINERS:
                    try:
                        await asyncio.to_thread(remove_container_fn, transient, docker_client=docker_client)
                    except Exception:
                        pass

            await vote_lab.stop_all()
            if hasattr(vote_lab, "reset_state"):
                vote_lab.reset_state()
            await ramp_runner.stop()
            await checker.reset()
            await vote_tracker.reset()
            arena_manager.reset()

            if autoscaler is not None:
                cur_min = int(getattr(autoscaler.config, "min_replicas", target_replicas))
                cur_max = int(getattr(autoscaler.config, "max_replicas", target_replicas))
                autoscaler.update_config({
                    "min_replicas": min(cur_min, target_replicas),
                    "max_replicas": max(cur_max, target_replicas),
                    "desired_replicas": target_replicas,
                    "reset": True,
                })

            for missing_key in [k for k in list(nodes.keys()) if k.startswith("missing-")]:
                nodes.pop(missing_key, None)

            docker_names: set[str] = set()
            docker_api_names: list[str] = []
            if docker_client is not None:
                try:
                    containers = await asyncio.to_thread(docker_client.containers.list, all=True)
                    for c in containers:
                        cname = str(getattr(c, "name", "") or "")
                        if not cname or cname in _TRANSIENT_CHAOS_CONTAINERS:
                            continue
                        labels = getattr(c, "labels", None) or {}
                        is_managed = labels.get("sentinel.managed") == "true"
                        docker_names.add(cname)
                        if is_managed and labels.get("sentinel.role", "api") == "api":
                            docker_api_names.append(cname)
                        if (is_managed or cname in _BASE_INFRA_CONTAINERS) and getattr(c, "status", "") != "running":
                            try:
                                await asyncio.to_thread(c.start)
                                restarted.append(cname)
                            except Exception as exc:
                                logger.warning("Demo reset failed starting %s: %s", cname, exc)
                        if is_managed:
                            role = str(labels.get("sentinel.role", "api"))
                            zone = str(labels.get("sentinel.zone", "zone-a"))
                            app_name = labels.get("sentinel.app")
                            if cname not in nodes:
                                nodes[cname] = node_factory(
                                    name=cname,
                                    zone=zone,
                                    state="starting",
                                    role=role,
                                    app_name=app_name,
                                )
                                notify_node_changed(nodes[cname])
                            else:
                                nodes[cname].role = role
                                nodes[cname].zone = zone
                                nodes[cname].app_name = app_name
                                if cname in restarted or nodes[cname].state != "healthy":
                                    _clear_node_failures(nodes[cname], state="starting")
                                    notify_node_changed(nodes[cname])
                except Exception as exc:
                    logger.warning("Demo reset container sweep failed: %s", exc)

                await _ensure_tier_containers(
                    docker_client=docker_client,
                    existing_names=docker_names,
                    nodes=nodes,
                    node_factory=node_factory,
                    notify_node_changed=notify_node_changed,
                    role="storage",
                    prefix="storage-",
                    expected_count=3,
                    starter_fn=start_storage_fn,
                    restarted=restarted,
                )
                await _ensure_tier_containers(
                    docker_client=docker_client,
                    existing_names=docker_names,
                    nodes=nodes,
                    node_factory=node_factory,
                    notify_node_changed=notify_node_changed,
                    role="chunk",
                    prefix="chunk-",
                    expected_count=6,
                    starter_fn=start_chunk_fn,
                    restarted=restarted,
                )

            api_pool = docker_api_names if docker_client is not None else [
                n.name for n in nodes.values() if getattr(n, "role", "api") == "api"
            ]
            await _reconcile_api_replicas(
                docker_client=docker_client,
                existing_api_names=api_pool,
                default_replicas=target_replicas,
                nodes=nodes,
                node_factory=node_factory,
                notify_node_changed=notify_node_changed,
                event_bus=event_bus,
                start_api_fn=start_api_fn,
                remove_container_fn=remove_container_fn,
                network_name=network_name,
                restarted=restarted,
                removed=removed,
            )

            if health_checker is not None:
                pending = [
                    n
                    for n in nodes.values()
                    if getattr(n, "role", "api") in ("api", "storage", "chunk", "worker", "app")
                    and (getattr(n, "state", "") != "healthy" or n.name in restarted)
                ]
                deadline = asyncio.get_running_loop().time() + max(0.0, float(health_wait_timeout_s))
                while pending:
                    checks = await asyncio.gather(
                        *(health_checker(n.name, getattr(n, "role", "api")) for n in pending),
                        return_exceptions=True,
                    )
                    still_pending: list[Any] = []
                    for node_obj, res in zip(pending, checks):
                        if not isinstance(res, Exception):
                            ok, ready, lat = res
                            if ok and ready:
                                _clear_node_failures(node_obj, state="healthy", lat=lat)
                                notify_node_changed(node_obj)
                                continue
                        still_pending.append(node_obj)
                    pending = still_pending
                    if not pending or asyncio.get_running_loop().time() >= deadline:
                        break
                    await asyncio.sleep(max(0.02, float(health_poll_interval_s)))

            if sync_upstreams_fn is not None:
                try:
                    sync_upstreams_fn()
                except Exception as exc:
                    logger.warning("Demo reset upstream sync failed: %s", exc)

            acknowledged_incidents.clear()
            api_nodes = [n for n in nodes.values() if getattr(n, "role", "api") == "api"]
            healthy_api = sum(1 for n in api_nodes if getattr(n, "state", "") == "healthy")
            evt = add_event(
                event_type="demo_reset",
                node="controller",
                message="Cluster faults, partitions, API replicas, containers, and labs reset to baseline",
                severity="info",
                data={
                    "desired_replicas": target_replicas,
                    "api_replicas": len(api_nodes),
                    "healthy_api_replicas": healthy_api,
                    "restarted": restarted,
                    "removed": removed,
                },
            )
            return {
                "status": "ok",
                "desired_replicas": target_replicas,
                "api_replicas": len(api_nodes),
                "healthy_api_replicas": healthy_api,
                "restarted": restarted,
                "removed": removed,
                "event": evt,
            }
