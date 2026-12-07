import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

import docker
import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from autoscaler import Autoscaler, AutoscalerConfig
from chaos_engine import ChaosEngine
from detector import check_node_health, evaluate_step, failure_detector
from event_bus import event_bus, make_event
from metrics_collector import MetricsCollector
from upstreams import write_upstreams_conf

try:
    from audit import audit_logger
    from auth import (
        AuthUser,
        authenticate_websocket,
        get_current_user,
        get_jwt_secret,
        login_user,
        require_admin,
        require_operator,
        require_viewer,
    )
    from cache_stats import aggregate_cache_stats, load_initial_cache_config
    from checker import checker
    from chunk_recovery import ChunkRecoveryManager
    from demo_reset import execute_demo_reset
    from docker_manager import remove_container, set_docker_client, start_api, start_chunk, start_storage
    from fs_proxy import (
        delete_fs_file,
        download_fs_file,
        fetch_fs_cluster,
        fetch_fs_file_detail,
        fetch_fs_files,
        parse_multipart_upload,
        upload_fs_file,
    )
    from hosting import HostingManager
    from hosting_utils import HostingError, parse_deploy_payload
    from node_stats import collect_docker_stats_once, get_cache_node, get_node_resource_stats
    from oom_watcher import DockerOOMWatcher
    from security import LoginLockoutManager, SecurityTracker
    from sla_engine import SLAEngine, load_sla_config
    from storage_lab import (
        execute_test_read,
        execute_test_write,
        fetch_all_storage_records,
        fetch_storage_key,
        fetch_storage_keys,
        fetch_storage_overview,
    )
    from storage_recovery import StorageRecoveryManager
    from vote_integrity import VoteIntegrityError, VoteIntegrityTracker
    from arena import ARENA_ATTACK_TYPES, ArenaError, ArenaManager
    from assistant import ASSISTANT_TOPICS, explain_topic
    from insights import AnomalyManager, MetricsPersistence
    from overview import build_overview, compute_open_incidents
    from p37_p38_routes import create_p37_p38_router
    from p39_labs import AutoscaleRampRunner
    from p39_routes import create_p39_router
    from scheduler_store import ScheduledJobStore
    from security_posture import RuntimeSecurityConfig
    from vote_lab import VoteLabManager
except ImportError:
    from app.audit import audit_logger  # type: ignore[no-redef]
    from app.auth import (  # type: ignore[no-redef]
        AuthUser,
        authenticate_websocket,
        get_current_user,
        get_jwt_secret,
        login_user,
        require_admin,
        require_operator,
        require_viewer,
    )
    from app.cache_stats import aggregate_cache_stats, load_initial_cache_config  # type: ignore[no-redef]
    from app.checker import checker  # type: ignore[no-redef]
    from app.chunk_recovery import ChunkRecoveryManager  # type: ignore[no-redef]
    from app.demo_reset import execute_demo_reset  # type: ignore[no-redef]
    from app.docker_manager import remove_container, set_docker_client, start_api, start_chunk, start_storage  # type: ignore[no-redef]
    from app.fs_proxy import (  # type: ignore[no-redef]
        delete_fs_file,
        download_fs_file,
        fetch_fs_cluster,
        fetch_fs_file_detail,
        fetch_fs_files,
        parse_multipart_upload,
        upload_fs_file,
    )
    from app.hosting import HostingError, HostingManager, parse_deploy_payload  # type: ignore[no-redef]
    from app.node_stats import collect_docker_stats_once, get_cache_node, get_node_resource_stats  # type: ignore[no-redef]
    from app.oom_watcher import DockerOOMWatcher  # type: ignore[no-redef]
    from app.security import LoginLockoutManager, SecurityTracker  # type: ignore[no-redef]
    from app.sla_engine import SLAEngine, load_sla_config  # type: ignore[no-redef]
    from app.storage_lab import (  # type: ignore[no-redef]
        execute_test_read,
        execute_test_write,
        fetch_all_storage_records,
        fetch_storage_key,
        fetch_storage_keys,
        fetch_storage_overview,
    )
    from app.storage_recovery import StorageRecoveryManager  # type: ignore[no-redef]
    from app.vote_integrity import VoteIntegrityError, VoteIntegrityTracker  # type: ignore[no-redef]
    from app.arena import ARENA_ATTACK_TYPES, ArenaError, ArenaManager  # type: ignore[no-redef]
    from app.assistant import ASSISTANT_TOPICS, explain_topic  # type: ignore[no-redef]
    from app.insights import AnomalyManager, MetricsPersistence  # type: ignore[no-redef]
    from app.overview import build_overview, compute_open_incidents  # type: ignore[no-redef]
    from app.p37_p38_routes import create_p37_p38_router  # type: ignore[no-redef]
    from app.p39_labs import AutoscaleRampRunner  # type: ignore[no-redef]
    from app.p39_routes import create_p39_router  # type: ignore[no-redef]
    from app.scheduler_store import ScheduledJobStore  # type: ignore[no-redef]
    from app.security_posture import RuntimeSecurityConfig  # type: ignore[no-redef]
    from app.vote_lab import VoteLabManager  # type: ignore[no-redef]

try:
    from app.scheduler.placement import (
        choose_zone,
        get_placement_strategy,
        set_placement_strategy,
        get_max_nodes_per_zone,
        set_max_nodes_per_zone,
    )
    from app.scheduler.algorithms import (
        fifo,
        fair_share,
        bin_packing,
        SAMPLE_JOBS,
        SAMPLE_MACHINES,
    )
except ImportError:
    from scheduler.placement import (
        choose_zone,
        get_placement_strategy,
        set_placement_strategy,
        get_max_nodes_per_zone,
        set_max_nodes_per_zone,
    )
    from scheduler.algorithms import (
        fifo,
        fair_share,
        bin_packing,
        SAMPLE_JOBS,
        SAMPLE_MACHINES,
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("controller")

UPSTREAMS_PATH = os.getenv("UPSTREAMS_PATH", "/gateway/generated/upstreams.conf")
if not os.path.exists(UPSTREAMS_PATH) and os.path.exists("./gateway/generated/upstreams.conf"):
    UPSTREAMS_PATH = "./gateway/generated/upstreams.conf"

GATEWAY_CONTAINER = os.getenv("GATEWAY_CONTAINER", "sentinel-gateway")
NETWORK_NAME = os.getenv("NETWORK_NAME", "sentinel-net")
MANAGED_LABEL = "sentinel.managed=true"

# Docker client initialization
try:
    docker_client = docker.from_env()
except Exception as err:
    logger.error("Could not connect to Docker: %s", err)
    docker_client = None

set_docker_client(docker_client)


@dataclass
class NodeState:
    name: str
    zone: str
    state: str  # "starting", "healthy", "suspect", "failed"
    role: str = "api"
    last_latency_ms: float = 0.0
    consecutive_failures: int = 0
    first_failure_time: Optional[float] = None
    kill_time: Optional[float] = None
    failed_time: Optional[float] = None
    app_name: Optional[str] = None


nodes: dict[str, NodeState] = {}
replacement_lock = asyncio.Lock()
max_known_node_index = 3
login_lockout = LoginLockoutManager(max_failures=5, lockout_seconds=60.0)
security_tracker = SecurityTracker(max_events=20)
runtime_security = RuntimeSecurityConfig()
schedule_store = ScheduledJobStore()
anomaly_manager = AnomalyManager()
metrics_persistence = MetricsPersistence()
vote_tracker = VoteIntegrityTracker()
_acknowledged_incidents: set[str] = set()


def _handle_oom_killed(container_name: str, payload: dict[str, Any]) -> None:
    add_event(
        event_type="oom_killed",
        node=container_name,
        message=f"Container {container_name} was OOM killed",
        severity="critical",
        data=payload,
    )


oom_watcher = DockerOOMWatcher(docker_client=docker_client, on_oom_killed=_handle_oom_killed)

chaos_engine = ChaosEngine(
    node_getter=lambda: nodes,
    event_bus=event_bus,
    docker_client=docker_client,
    storage_poster=lambda node, payload: asyncio.create_task(
        _send_storage_partition(node, payload)
    ),
    partition_notifier=lambda groups, duration_s: _apply_partition_to_nodes(
        groups, duration_s
    ),
)

_sla_config = load_sla_config()
metrics_collector = MetricsCollector(
    node_getter=lambda: nodes,
    buffer_size=max(600, int(_sla_config.window_s) + 60),
)
sla_engine = SLAEngine(
    metrics_collector=metrics_collector,
    event_adder=lambda **kw: add_event(**kw),
    event_getter=lambda: event_bus.store.get_all(),
    config=_sla_config,
)
arena_manager = ArenaManager(
    p95_target_ms=_sla_config.p95_ms,
    leaderboard_publisher=lambda payload: event_bus.publish_message("arena_leaderboard", payload),
    ws_min_interval_s=0.1,
)


async def _check_storage_health_async(name: str) -> tuple[bool, bool, float]:
    return await asyncio.to_thread(check_node_health, name, "storage")


async def _sync_partition_for_storage(node_name: str) -> None:
    part = get_partition()
    if part.get("active") and part.get("groups"):
        blocked = _ps_get_blocked_for(node_name, part["groups"])
        await _send_storage_partition(node_name, {"blocked": blocked})


storage_recovery = StorageRecoveryManager(
    node_getter=lambda: nodes,
    event_adder=lambda **kw: add_event(**kw),
    node_notifier=lambda n: notify_node_changed(n),
    start_storage_fn=lambda name, zone: asyncio.to_thread(start_storage, name, zone),
    health_checker=_check_storage_health_async,
    partition_syncer=_sync_partition_for_storage,
)


async def replace_storage_node(failed_node_name: str) -> bool:
    """Recover a single failed storage node while preserving its named volume."""
    return await storage_recovery.recover(failed_node_name)


async def _check_chunk_health_async(name: str) -> tuple[bool, bool, float]:
    return await asyncio.to_thread(check_node_health, name, "chunk")


chunk_recovery = ChunkRecoveryManager(
    node_getter=lambda: nodes,
    event_adder=lambda **kw: add_event(**kw),
    node_notifier=lambda n: notify_node_changed(n),
    start_chunk_fn=lambda name, zone: asyncio.to_thread(start_chunk, name, zone),
    health_checker=_check_chunk_health_async,
)


async def replace_chunk_node(failed_node_name: str) -> bool:
    """Wait 10s then restart a dead chunk server with its exact name and volume."""
    return await chunk_recovery.recover(failed_node_name)


def node_to_dict(n: NodeState) -> dict:
    payload: dict[str, Any] = {
        "name": n.name,
        "role": n.role,
        "zone": n.zone,
        "state": n.state,
        "last_latency_ms": n.last_latency_ms,
        "consecutive_failures": n.consecutive_failures,
    }
    if n.app_name is not None:
        payload["app"] = n.app_name
    stats = get_node_resource_stats(n.name)
    if stats:
        payload.update(stats)
    return payload


def notify_node_changed(n: NodeState) -> None:
    event_bus.publish_node(node_to_dict(n))


async def _check_app_health_async(name: str) -> tuple[bool, bool, float]:
    node = nodes.get(name)
    app_name = node.app_name if node is not None else None
    port = hosting_manager.get_app_port(app_name) if app_name else 80
    return await _bounded_health_check(name, "app", port=port if port != 80 else None)


_health_executor = ThreadPoolExecutor(max_workers=32, thread_name_prefix="health")


async def _bounded_health_check(name: str, role: str, port: Optional[int] = None) -> tuple[bool, bool, float]:
    """Run check_node_health with a hard timeout so Docker DNS NXDOMAIN cannot stall the loop."""
    loop = asyncio.get_running_loop()
    try:
        args: tuple[Any, ...] = (
            (check_node_health, name, role, port) if port is not None else (check_node_health, name, role)
        )
        return await asyncio.wait_for(
            loop.run_in_executor(_health_executor, *args),
            timeout=1.2,
        )
    except asyncio.TimeoutError:
        return False, False, 1200.0


hosting_manager = HostingManager(
    node_getter=lambda: nodes,
    node_factory=NodeState,
    node_notifier=notify_node_changed,
    event_adder=lambda **kw: add_event(**kw),
    docker_client_getter=lambda: docker_client,
    health_checker=_check_app_health_async,
    apps_conf_dir=Path(UPSTREAMS_PATH).parent / "apps",
    edge_network_override=os.getenv("EDGE_NETWORK_NAME") or None,
    gateway_container=GATEWAY_CONTAINER,
)


def add_event(
    event_type: str,
    node: Optional[str],
    message: str,
    severity: Optional[str] = None,
    data: Optional[Dict[str, Any]] = None,
    **kwargs,
) -> dict:
    if not severity:
        if "failed" in event_type:
            severity = "critical"
        elif "suspect" in event_type:
            severity = "warning"
        else:
            severity = "info"

    merged_data = dict(data or {})
    merged_data.update(kwargs)
    reserved = {"id", "ts", "time", "type", "severity", "node", "message", "data"}
    extra_kwargs = {k: v for k, v in kwargs.items() if k not in reserved}

    event = make_event(
        event_type=event_type,
        severity=severity,
        message=message,
        node=node,
        data=merged_data,
        **extra_kwargs,
    )
    event_bus.publish(event)
    logger.info("EVENT [%s] (%s) %s: %s", event_type, severity, node, message)
    if event_type == "attack_blocked":
        security_tracker.record_block(event)
    if event_type == "conflict":
        try:
            checker.record_conflict_sync(
                {
                    "key": str(merged_data.get("key", "")),
                    "node": node or "storage",
                    "values": merged_data.get("values"),
                    "ts": time.time(),
                }
            )
        except Exception:
            pass
    return event


def reload_nginx():
    if not docker_client:
        logger.warning("Docker client not available, skipping nginx reload")
        return
    try:
        gw = docker_client.containers.get(GATEWAY_CONTAINER)
        res = gw.exec_run("nginx -s reload")
        logger.info("Nginx reload executed: exit_code=%s", res.exit_code)
    except Exception as e:
        logger.error("Failed to reload nginx: %s", e)


def get_api_image_name() -> str:
    if docker_client:
        try:
            managed = docker_client.containers.list(all=True, filters={"label": "sentinel.role=api"})
            for c in managed:
                if c.image.tags:
                    return c.image.tags[0]
                if c.image.id:
                    return c.image.id
        except Exception as e:
            logger.warning("Failed to determine api image from containers: %s", e)
    return "sentinel-cloud-api:latest"


def get_next_free_node_name() -> str:
    global max_known_node_index
    indices = [max_known_node_index]
    for name in nodes.keys():
        m = re.match(r"^api-(\d+)$", name)
        if m:
            indices.append(int(m.group(1)))
    if docker_client:
        try:
            for c in docker_client.containers.list(all=True):
                m = re.match(r"^api-(\d+)$", c.name)
                if m:
                    indices.append(int(m.group(1)))
        except Exception:
            pass

    next_idx = max(indices) + 1
    max_known_node_index = next_idx
    return f"api-{next_idx}"


def sync_upstreams():
    """Syncs current healthy API nodes to upstreams.conf."""
    healthy_servers = [n.name for n in nodes.values() if n.role == "api" and n.state == "healthy"]
    if not healthy_servers:
        healthy_servers = [n.name for n in nodes.values() if n.role == "api" and n.state != "failed"]
    if healthy_servers:
        try:
            write_upstreams_conf(UPSTREAMS_PATH, healthy_servers)
            reload_nginx()
        except Exception as e:
            logger.error("Error writing upstreams config: %s", e)


def _fetch_managed_container_records() -> list[tuple[str, str, dict[str, Any]]]:
    """Fetch managed container (name, status, labels) in one Docker API call when possible."""
    if not docker_client:
        return []
    api_client = getattr(docker_client, "api", None)
    if api_client is not None and hasattr(api_client, "containers"):
        raw = api_client.containers(all=True, filters={"label": MANAGED_LABEL})
        out: list[tuple[str, str, dict[str, Any]]] = []
        for item in raw:
            names = item.get("Names") or []
            if not names:
                continue
            cname = str(names[0]).lstrip("/")
            status = str(item.get("State", "")).lower()
            labels = dict(item.get("Labels") or {})
            out.append((cname, status, labels))
        return out
    containers = docker_client.containers.list(all=True, filters={"label": MANAGED_LABEL})
    return [
        (c.name, str(getattr(c, "status", "")).lower(), dict(getattr(c, "labels", None) or {}))
        for c in containers
    ]


def _apply_discovered_nodes(records: list[tuple[str, str, dict[str, Any]]]) -> None:
    current_names = set()
    for name, status, labels in records:
        current_names.add(name)
        zone = labels.get("sentinel.zone", "zone-a")
        role = labels.get("sentinel.role", "api")
        app_name = labels.get("sentinel.app")
        if name not in nodes:
            node = NodeState(
                name=name,
                zone=zone,
                state="starting" if status == "running" else "failed",
                role=role,
                app_name=app_name,
            )
            nodes[name] = node
            notify_node_changed(node)
        else:
            if nodes[name].role != role:
                nodes[name].role = role
            if nodes[name].app_name != app_name:
                nodes[name].app_name = app_name

    # Prune dead nodes no longer in Docker (keep nodes currently replacing)
    dead_keys = [
        k
        for k in list(nodes.keys())
        if k not in current_names
        and not k.startswith("missing-")
        and nodes[k].state != "replacing"
    ]
    for k in dead_keys:
        del nodes[k]
    if dead_keys:
        remaining_healthy = [
            n.name for n in nodes.values() if n.role == "api" and n.state == "healthy"
        ]
        if remaining_healthy:
            try:
                write_upstreams_conf(UPSTREAMS_PATH, remaining_healthy)
                reload_nginx()
            except Exception as e:
                logger.error("Error updating upstreams after pruning dead nodes: %s", e)


def discover_managed_nodes():
    """Discovers nodes by label sentinel.managed=true, never hard-coded."""
    if not docker_client:
        return
    try:
        _apply_discovered_nodes(_fetch_managed_container_records())
    except Exception as e:
        logger.error("Error discovering managed nodes: %s", e)


async def replace_node(failed_node_name: str):
    """
    Executes self-healing recovery for a failed node:
    (a) rewrite upstreams.conf without it, reload nginx
    (b) remove dead container
    (c) start replacement container
    (d) wait until healthy
    (e) add to upstreams.conf, reload nginx
    """
    async with replacement_lock:
        failed_node = nodes.get(failed_node_name)
        if not failed_node:
            logger.warning("Node %s not in nodes map, skipping replacement", failed_node_name)
            return

        # Choose zone based on active placement strategy (spread / binpack)
        active_nodes = {
            k: v for k, v in nodes.items()
            if v.role == "api" and k != failed_node_name and v.state not in ("failed", "draining", "stopped", "removed")
        }
        zone = choose_zone(get_placement_strategy(), active_nodes, max_nodes_per_zone=get_max_nodes_per_zone())
        t_fail = failed_node.kill_time or failed_node.first_failure_time or time.time()
        t_detect = failed_node.failed_time or time.time()
        detect_s = max(0.0, round(t_detect - t_fail, 2))

        logger.info("Initiating recovery for %s (zone=%s, detect_s=%.2f)", failed_node_name, zone, detect_s)

        # (a) rewrite gateway/generated/upstreams.conf without it, then reload Nginx
        remaining_healthy = [n.name for n in nodes.values() if n.role == "api" and n.name != failed_node_name and n.state == "healthy"]
        if remaining_healthy:
            try:
                write_upstreams_conf(UPSTREAMS_PATH, remaining_healthy)
                reload_nginx()
            except Exception as e:
                logger.error("Failed to rewrite upstreams in step (a): %s", e)
        else:
            logger.warning("Cannot write empty upstream list in step (a); keeping existing upstreams")

        # (b) remove the dead container
        if docker_client:
            try:
                c = docker_client.containers.get(failed_node_name)
                c.remove(force=True)
                logger.info("Removed dead container %s", failed_node_name)
            except Exception as e:
                logger.warning("Error removing container %s: %s", failed_node_name, e)

        # (c) start replacement container
        new_name = get_next_free_node_name()
        image_name = get_api_image_name()
        logger.info("Starting replacement container %s from image %s in zone %s", new_name, image_name, zone)

        if docker_client:
            try:
                await asyncio.to_thread(
                    start_api,
                    new_name,
                    zone,
                    docker_client=docker_client,
                    edge_network=NETWORK_NAME,
                    image=image_name,
                    limited=True,
                )
            except Exception as e:
                logger.error("Failed to run replacement container %s: %s", new_name, e)
                return

        # Register new node as starting and remove failed node from active map
        nodes.pop(failed_node_name, None)
        new_node = NodeState(name=new_name, zone=zone, state="starting")
        nodes[new_name] = new_node
        notify_node_changed(new_node)

        # (d) wait until it is healthy
        logger.info("Waiting for replacement %s to become healthy...", new_name)
        healthy = False
        wait_deadline = time.time() + 15.0
        while time.time() < wait_deadline:
            success, ready, lat = await asyncio.to_thread(check_node_health, new_name)
            if success and ready:
                new_node.state = "healthy"
                new_node.last_latency_ms = round(lat, 2)
                new_node.consecutive_failures = 0
                healthy = True
                notify_node_changed(new_node)
                break
            await asyncio.sleep(0.3)

        if not healthy:
            logger.error("Replacement node %s failed to become healthy within deadline", new_name)
            return

        logger.info("Replacement node %s is healthy!", new_name)

        # (e) add it to upstreams.conf and reload Nginx again
        all_healthy = [n.name for n in nodes.values() if n.role == "api" and n.state == "healthy"]
        try:
            write_upstreams_conf(UPSTREAMS_PATH, all_healthy)
            reload_nginx()
        except Exception as e:
            logger.error("Failed to update upstreams in step (e): %s", e)

        t_recover = time.time()
        recover_s = max(0.0, round(t_recover - t_fail, 2))

        add_event(
            event_type="node_replaced",
            node=failed_node_name,
            message=f"Node {failed_node_name} replaced by {new_name}",
            severity="info",
            detect_s=detect_s,
            recover_s=recover_s,
            mttd_s=detect_s,
            mttr_s=recover_s,
        )

        if failed_node_name in nodes:
            del nodes[failed_node_name]


def is_recovery_in_progress() -> bool:
    if replacement_lock.locked() or storage_recovery.is_recovering():
        return True
    return any(
        n.role in ("api", "storage") and n.state in ("failed", "replacing")
        for n in nodes.values()
    )


async def handle_scale_up(target_count: int):
    """Adds nodes until healthy + starting count reaches target_count."""
    while True:
        candidate_count = len([n for n in nodes.values() if n.role == "api" and n.state in ("healthy", "starting")])
        if candidate_count >= target_count:
            break

        active_nodes = {k: v for k, v in nodes.items() if v.role == "api" and v.state in ("healthy", "starting")}
        chosen_zone = choose_zone(get_placement_strategy(), active_nodes, max_nodes_per_zone=get_max_nodes_per_zone())

        new_name = get_next_free_node_name()
        image_name = get_api_image_name()
        logger.info("Autoscaler adding node %s in zone %s (image %s)", new_name, chosen_zone, image_name)

        if docker_client:
            try:
                await asyncio.to_thread(
                    start_api,
                    new_name,
                    chosen_zone,
                    docker_client=docker_client,
                    edge_network=NETWORK_NAME,
                    image=image_name,
                    limited=True,
                )
            except Exception as e:
                logger.error("Failed to run autoscaled container %s: %s", new_name, e)
                break

        new_node = NodeState(name=new_name, zone=chosen_zone, state="starting")
        nodes[new_name] = new_node
        notify_node_changed(new_node)

        # Wait until healthy
        healthy = False
        wait_deadline = time.time() + 15.0
        while time.time() < wait_deadline:
            success, ready, lat = await asyncio.to_thread(check_node_health, new_name)
            if success and ready:
                new_node.state = "healthy"
                new_node.last_latency_ms = round(lat, 2)
                new_node.consecutive_failures = 0
                healthy = True
                notify_node_changed(new_node)
                break
            await asyncio.sleep(0.3)

        if healthy:
            all_healthy = [n.name for n in nodes.values() if n.role == "api" and n.state == "healthy"]
            try:
                write_upstreams_conf(UPSTREAMS_PATH, all_healthy)
                reload_nginx()
            except Exception as e:
                logger.error("Failed to update upstreams for new node %s: %s", new_name, e)
        else:
            logger.error("New node %s failed health check within deadline", new_name)
            break


async def handle_scale_down(target_count: int):
    """Gently scales down nodes until healthy count reaches target_count."""
    while True:
        candidate_nodes = [n for n in nodes.values() if n.role == "api" and n.state == "healthy"]
        if len(candidate_nodes) <= target_count:
            break

        def node_sort_key(n: NodeState):
            m = re.match(r"^api-(\d+)$", n.name)
            return int(m.group(1)) if m else 0

        sorted_candidates = sorted(candidate_nodes, key=node_sort_key, reverse=True)
        node_to_remove = sorted_candidates[0]
        node_name = node_to_remove.name

        logger.info("Autoscaler gently draining and removing node %s", node_name)

        # 1. Mark node draining
        node_to_remove.state = "draining"
        notify_node_changed(node_to_remove)

        # 2. Remove it from gateway upstreams and reload Nginx
        remaining_healthy = [n.name for n in nodes.values() if n.role == "api" and n.state == "healthy"]
        try:
            write_upstreams_conf(UPSTREAMS_PATH, remaining_healthy)
            reload_nginx()
        except Exception as e:
            logger.error("Failed to rewrite upstreams for draining node %s: %s", node_name, e)

        # 3. Wait 3 seconds
        await asyncio.sleep(3.0)

        # 4. Stop and remove container
        if docker_client:
            try:
                c = docker_client.containers.get(node_name)
                c.stop(timeout=2)
                c.remove(force=True)
                logger.info("Stopped and removed container %s", node_name)
            except Exception as e:
                logger.warning("Error stopping/removing container %s: %s", node_name, e)

        # 5. Remove from nodes map
        if node_name in nodes:
            del nodes[node_name]
            event_bus.publish_node({"name": node_name, "state": "removed", "role": "api", "zone": node_to_remove.zone})


autoscaler = Autoscaler(
    config=AutoscalerConfig(
        scale_up_cpu=75.0,
        scale_down_cpu=35.0,
        up_window_s=5,
        down_window_s=30,
        cooldown_s=20,
        mode="reactive",
        min_replicas=3,
        max_replicas=8,
        desired_replicas=3,
    ),
    metrics_getter=lambda: metrics_collector.get_summary(),
    node_getter=lambda: nodes,
    event_bus=event_bus,
    scale_up_handler=handle_scale_up,
    scale_down_handler=handle_scale_down,
    is_recovering=is_recovery_in_progress,
)


async def health_monitor_loop():
    """Health monitor: every second check GET /health (port 8000 for API, 7000 for storage)."""
    while True:
        try:
            if docker_client:
                records = await asyncio.to_thread(_fetch_managed_container_records)
                _apply_discovered_nodes(records)
            current_nodes = [
                n for n in list(nodes.values())
                if n.state != "replacing"
                and not (n.role == "app" and n.state == "starting" and hosting_manager.is_app_locked(n.app_name))
            ]
            results = await asyncio.gather(
                *(
                    _bounded_health_check(
                        n.name,
                        n.role,
                        port=(
                            p
                            if n.role == "app" and (p := hosting_manager.get_app_port(n.app_name)) != 80
                            else None
                        ),
                    )
                    for n in current_nodes
                ),
                return_exceptions=True,
            )

            newly_failed: list[NodeState] = []
            for node, res in zip(current_nodes, results):
                if isinstance(res, Exception):
                    success, ready, lat = False, False, 0.0
                else:
                    success, ready, lat = res
                node.last_latency_ms = round(lat, 2)

                prev_state = node.state
                new_state, new_fails = evaluate_step(
                    node.state,
                    node.consecutive_failures,
                    success=success,
                    ready=ready,
                )
                node.state = new_state
                node.consecutive_failures = new_fails

                if not success and node.first_failure_time is None:
                    node.first_failure_time = time.time()
                elif success:
                    node.first_failure_time = None

                # Detect state transitions
                if prev_state != new_state:
                    notify_node_changed(node)

                    if prev_state != "suspect" and new_state == "suspect":
                        add_event(
                            event_type="node_suspect",
                            node=node.name,
                            message=f"Node {node.name} is suspect after {new_fails} missed checks",
                            severity="warning",
                        )
                    elif prev_state != "failed" and new_state == "failed":
                        node.failed_time = time.time()
                        add_event(
                            event_type="node_failed",
                            node=node.name,
                            message=f"Node {node.name} failed after {new_fails} missed checks",
                            severity="critical",
                        )
                        newly_failed.append(node)
                    elif prev_state == "suspect" and new_state == "healthy":
                        add_event(
                            event_type="node_healthy",
                            node=node.name,
                            message=f"Node {node.name} returned to healthy",
                            severity="info",
                        )

            for node in newly_failed:
                if node.role == "storage":
                    asyncio.create_task(replace_storage_node(node.name))
                elif node.role == "chunk":
                    asyncio.create_task(replace_chunk_node(node.name))
                elif node.role == "api":
                    asyncio.create_task(replace_node(node.name))
                elif node.role == "app":
                    add_event(
                        event_type="app_replica_failed",
                        node=node.name,
                        message=f"App replica {node.name} ({node.app_name or 'app'}) failed after {node.consecutive_failures} missed checks",
                        severity="critical",
                        data={"app": node.app_name, "replica": node.name, "zone": node.zone},
                    )
                    asyncio.create_task(hosting_manager.recover_failed_replica(node.name))
        except Exception as e:
            logger.error("Error in health monitor loop: %s", e)

        await asyncio.sleep(1.0)


async def cluster_size_check_loop():
    """Every 2 seconds, check if fewer than desired are healthy, starting, or suspect, and start replacement."""
    while True:
        await asyncio.sleep(2.0)
        try:
            failed_storage = [
                n.name for n in list(nodes.values())
                if n.role == "storage" and n.state == "failed"
            ]
            if failed_storage and not storage_recovery.is_recovering():
                asyncio.create_task(replace_storage_node(failed_storage[0]))

            for chunk_node in list(nodes.values()):
                if (
                    chunk_node.role == "chunk"
                    and chunk_node.state == "failed"
                    and not chunk_recovery.is_recovering(chunk_node.name)
                ):
                    asyncio.create_task(replace_chunk_node(chunk_node.name))

            await hosting_manager.reconcile_apps()
            await hosting_manager.evaluate_autoscale(get_node_resource_stats)

            if replacement_lock.locked() or autoscaler.is_scaling:
                continue

            failed_candidates = [
                n.name for n in list(nodes.values())
                if n.role == "api" and n.state == "failed"
            ]
            if failed_candidates:
                asyncio.create_task(replace_node(failed_candidates[0]))
                continue

            # Nodes that are active or in the failure detection pipeline (exclude draining)
            candidate_nodes = [
                n for n in list(nodes.values())
                if n.role == "api" and n.state in ("healthy", "starting", "suspect")
            ]
            desired = autoscaler.desired_replicas
            if len(candidate_nodes) < desired:
                missing_zone = choose_zone(get_placement_strategy(), candidate_nodes, max_nodes_per_zone=get_max_nodes_per_zone())

                logger.info("Cluster has only %d nodes in pipeline (desired %d). Spawning replacement for zone %s", len(candidate_nodes), desired, missing_zone)
                dummy_name = f"missing-{missing_zone}"
                dummy_node = NodeState(name=dummy_name, zone=missing_zone, state="failed")
                nodes[dummy_name] = dummy_node
                notify_node_changed(dummy_node)
                asyncio.create_task(replace_node(dummy_name))
        except Exception as e:
            logger.error("Error in cluster size check loop: %s", e)


async def metrics_collector_loop():
    logger.info("Metrics collector loop started")
    while True:
        try:
            pt = await metrics_collector.scrape_tick()
            sla_snap = sla_engine.evaluate()
            open_inc = compute_open_incidents(
                event_bus.store.get_all(),
                nodes=nodes,
                partition_active=bool(get_partition().get("active")),
                sla_status=str(sla_snap.get("status", "ok")),
                acknowledged_ids=_acknowledged_incidents,
            )
            metrics_persistence.maybe_persist(pt, nodes, open_incidents_count=len(open_inc))
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Error in metrics collector loop: %s", e)
        await asyncio.sleep(1.0)


async def autoscaler_loop():
    logger.info("Autoscaler loop started")
    while True:
        try:
            await autoscaler.tick()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Error in autoscaler loop: %s", e)
        await asyncio.sleep(1.0)


async def arena_canary_loop():
    logger.info("Attack Arena canary loop started (500ms interval)")
    while True:
        try:
            await arena_manager.canary_tick()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.debug("Arena canary tick error: %s", e)
        await asyncio.sleep(arena_manager.canary.interval_s)


async def node_stats_loop():
    logger.info("Docker node stats loop started (5s interval)")
    while True:
        try:
            await collect_docker_stats_once(docker_client)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.debug("Node stats collection error: %s", e)
        await asyncio.sleep(5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Controller starting up...")
    get_jwt_secret(warn=True)
    discover_managed_nodes()
    sync_upstreams()
    hosting_manager.startup_sync()

    oom_watcher.start(asyncio.get_running_loop())
    task_monitor = asyncio.create_task(health_monitor_loop())
    task_size = asyncio.create_task(cluster_size_check_loop())
    task_metrics = asyncio.create_task(metrics_collector_loop())
    task_autoscale = asyncio.create_task(autoscaler_loop())
    task_canary = asyncio.create_task(arena_canary_loop())
    task_stats = asyncio.create_task(node_stats_loop())
    yield
    oom_watcher.stop()
    task_monitor.cancel()
    task_size.cancel()
    task_metrics.cancel()
    task_autoscale.cancel()
    task_canary.cancel()
    task_stats.cancel()
    await vote_lab.stop_all()
    await ramp_runner.stop()
    await arena_manager.close()


app = FastAPI(title="Sentinel Controller", lifespan=lifespan)


@app.middleware("http")
async def audit_middleware(request: Request, call_next):
    if request.method.upper() == "GET" or request.url.path.startswith("/internal/"):
        return await call_next(request)
    request.state.auth_user = "anonymous"
    request.state.auth_role = "anonymous"
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        forwarded = request.headers.get("x-forwarded-for", "")
        client_ip = (
            forwarded.split(",")[0].strip()
            if forwarded
            else (request.client.host if request.client else "unknown")
        )
        audit_logger.record(
            user=getattr(request.state, "auth_user", "anonymous"),
            role=getattr(request.state, "auth_role", "anonymous"),
            ip=client_ip,
            method=request.method.upper(),
            path=request.url.path,
            status=status_code,
        )


# Allow CORS from dashboard and hosted vote pages
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:8080"],
    allow_origin_regex=r"^https?://([a-z0-9-]+\.)?localhost(:\d+)?$",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {"status": "ok"}


class LoginRequest(BaseModel):
    username: str
    password: str


def _get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


@app.post("/api/auth/login")
def post_auth_login(body: LoginRequest, request: Request):
    client_ip = _get_client_ip(request)
    locked, remaining_s = (
        login_lockout.is_locked(body.username, client_ip)
        if runtime_security.login_lockout_enabled
        else (False, 0.0)
    )
    if locked:
        request.state.auth_user = body.username
        request.state.auth_role = "anonymous"
        add_event(
            event_type="attack_blocked",
            node="controller",
            message=f"Blocked login for locked user '{body.username}' from {client_ip}",
            severity="warning",
            data={
                "type": "bruteforce",
                "source": "controller",
                "username": body.username,
                "ip": client_ip,
                "locked": True,
                "remaining_s": remaining_s,
            },
        )
        retry_after = str(max(1, int(remaining_s) + 1))
        return JSONResponse(
            status_code=429,
            content={
                "detail": f"Too many failed logins. Locked for {retry_after}s.",
                "error": "bruteforce_locked",
                "remaining_s": remaining_s,
            },
            headers={"Retry-After": retry_after},
        )

    try:
        result = login_user(body.username, body.password)
    except HTTPException as exc:
        locked_now, attempts, rem = login_lockout.record_failure(
            body.username,
            client_ip,
            enforce_lockout=runtime_security.login_lockout_enabled,
        )
        request.state.auth_user = body.username
        request.state.auth_role = "anonymous"
        add_event(
            event_type="attack_blocked",
            node="controller",
            message=(
                f"Login failed ({attempts}/5) for '{body.username}' from {client_ip}; locked for 60s"
                if locked_now
                else f"Login failed ({attempts}/5) for '{body.username}' from {client_ip}"
            ),
            severity="critical" if locked_now else "warning",
            data={
                "type": "bruteforce",
                "source": "controller",
                "username": body.username,
                "ip": client_ip,
                "attempts": attempts,
                "locked": locked_now,
                "remaining_s": rem,
            },
        )
        raise exc

    login_lockout.record_success(body.username, client_ip)
    request.state.auth_user = result["username"]
    request.state.auth_role = result["role"]
    return result


@app.get("/api/security/summary")
def get_security_summary(_user: AuthUser = Depends(require_viewer)):
    return security_tracker.get_summary(login_lockout.get_active_lockouts())


@app.api_route(
    "/internal/security/gateway-block",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
)
def post_gateway_block(
    request: Request,
    type: str = Query(default="flood"),
    status: int = Query(default=429),
):
    attack_type = type.strip().lower()
    if attack_type not in ("flood", "oversize"):
        attack_type = "flood"
    http_status = 413 if (attack_type == "oversize" or status == 413) else 429
    client_ip = _get_client_ip(request)
    orig_uri = request.headers.get("x-original-uri", "/")
    add_event(
        event_type="attack_blocked",
        node="sentinel-gateway",
        message=f"Gateway blocked {attack_type} request ({http_status}) from {client_ip} on {orig_uri}",
        severity="warning",
        data={
            "type": attack_type,
            "source": "gateway",
            "ip": client_ip,
            "path": orig_uri,
            "status": http_status,
        },
    )
    if orig_uri.startswith("/arena/attack/"):
        player_id = request.headers.get("x-player", "").strip()
        raw_atk = orig_uri[len("/arena/attack/"):].split("?", 1)[0].strip("/").lower()
        arena_type = raw_atk if raw_atk in ARENA_ATTACK_TYPES else attack_type
        if arena_type in ARENA_ATTACK_TYPES:
            res = arena_manager.record_attempt(player_id, arena_type, blocked=True)
            if res.get("fairness_limited"):
                return JSONResponse(
                    status_code=429,
                    content={
                        "error": "fairness_limit_exceeded",
                        "detail": "Arena fairness limit of 50 attempts/sec per player exceeded",
                        "fairness_limited": True,
                    },
                )
    detail = (
        "Gateway client_max_body_size 64k exceeded"
        if http_status == 413
        else "Gateway rate or connection limit exceeded"
    )
    return JSONResponse(
        status_code=http_status,
        content={"error": attack_type, "detail": detail},
    )


@app.get("/api/audit")
def get_audit_log(
    limit: int = Query(default=100, ge=1, le=10000),
    _user: AuthUser = Depends(require_admin),
):
    return audit_logger.read(limit=limit)


@app.get("/api/nodes")
@app.get("/nodes")
def get_nodes(_user: AuthUser = Depends(require_viewer)):
    return [node_to_dict(n) for n in nodes.values()]


@app.get("/api/nodes/{name}")
@app.get("/nodes/{name}")
def get_node(name: str, _user: AuthUser = Depends(require_viewer)):
    node = nodes.get(name)
    if not node:
        raise HTTPException(status_code=404, detail=f"Node {name} not found")
    return node_to_dict(node)


@app.get("/api/events")
@app.get("/events")
def get_events(
    limit: int = Query(default=100, ge=1, le=1000),
    _user: AuthUser = Depends(require_viewer),
):
    return event_bus.store.get_last(limit)[::-1]


class EventCreate(BaseModel):
    type: str
    message: str
    severity: Optional[str] = "info"
    node: Optional[str] = None
    data: Optional[Dict[str, Any]] = None


@app.post("/api/events")
@app.post("/events")
@app.post("/api/events/ingest")
@app.post("/events/ingest")
def post_event(evt: EventCreate, _user: AuthUser = Depends(require_operator)):
    event = add_event(
        event_type=evt.type,
        node=evt.node,
        message=evt.message,
        severity=evt.severity,
        data=evt.data,
    )
    return event


class AcknowledgeBody(BaseModel):
    event_id: Optional[str] = None
    all: bool = False


@app.post("/api/events/acknowledge")
def post_acknowledge_incidents(
    body: AcknowledgeBody,
    _user: AuthUser = Depends(require_operator),
):
    if body.all:
        part_state = get_partition()
        sla_status = str(sla_engine.get_status().get("status", "ok"))
        open_inc = compute_open_incidents(
            event_bus.store.get_all(),
            nodes=nodes,
            partition_active=bool(part_state.get("active")),
            sla_status=sla_status,
            acknowledged_ids=_acknowledged_incidents,
        )
        added = []
        for inc in open_inc:
            eid = str(inc.get("id") or "")
            if eid:
                _acknowledged_incidents.add(eid)
                added.append(eid)
        return {"status": "acknowledged", "acknowledged_ids": added, "count": len(added)}

    eid = (body.event_id or "").strip()
    if not eid:
        raise HTTPException(status_code=422, detail="event_id or all=true is required")
    _acknowledged_incidents.add(eid)
    return {"status": "acknowledged", "acknowledged_ids": [eid], "count": 1}


def _proxy_auth(request: Request) -> AuthUser:
    user = get_current_user(request)
    if request.method.upper() == "GET":
        return require_viewer(user)
    return require_operator(user)


@app.api_route("/api/proxy/{target}/{subpath:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy_to_node(
    target: str,
    subpath: str,
    request: Request,
    _user: AuthUser = Depends(_proxy_auth),
):
    """Convenience forwarder for tools/tests talking to internal containers."""
    import httpx as _httpx
    from fastapi import Response as _Response
    port = 7000 if target.startswith("storage") else 8000
    url = f"http://{target}:{port}/{subpath}"
    headers = {k: v for k, v in request.headers.items() if k.lower() not in ("host", "content-length", "authorization")}
    body = await request.body()
    params = dict(request.query_params)
    try:
        async with _httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.request(request.method, url, headers=headers, content=body, params=params)
            return _Response(
                content=resp.content,
                status_code=resp.status_code,
                media_type=resp.headers.get("content-type"),
            )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Proxy error connecting to {target}: {e}")


@app.post("/api/nodes/{name}/kill")
@app.post("/nodes/{name}/kill")
def kill_node(name: str, _user: AuthUser = Depends(require_operator)):
    if not docker_client:
        raise HTTPException(status_code=500, detail="Docker client unavailable")
    try:
        c = docker_client.containers.get(name)
        c.stop()
        if name in nodes:
            nodes[name].kill_time = time.time()
            notify_node_changed(nodes[name])
        logger.info("Node %s stopped via kill endpoint", name)
        return {"status": "killed", "node": name}
    except docker.errors.NotFound:
        raise HTTPException(status_code=404, detail=f"Node {name} not found")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/chaos/{action}")
@app.post("/chaos/{action}")
async def post_chaos(action: str, request: Request, _user: AuthUser = Depends(require_operator)):
    body = {}
    try:
        raw = await request.body()
        if raw:
            body = json.loads(raw)
    except Exception:
        body = {}
    return await chaos_engine.apply(action, body)


@app.get("/api/chaos/active")
@app.get("/chaos/active")
def get_chaos_active(_user: AuthUser = Depends(require_viewer)):
    return chaos_engine.get_active()


async def _reset_health_check(name: str, role: str) -> tuple[bool, bool, float]:
    if role == "app":
        return await _check_app_health_async(name)
    return await _bounded_health_check(name, role)


async def _run_full_demo_reset() -> dict[str, Any]:
    return await execute_demo_reset(
        chaos_engine=chaos_engine,
        autoscaler=autoscaler,
        checker=checker,
        vote_tracker=vote_tracker,
        arena_manager=arena_manager,
        vote_lab=vote_lab,
        ramp_runner=ramp_runner,
        nodes=nodes,
        node_factory=NodeState,
        notify_node_changed=notify_node_changed,
        add_event=add_event,
        event_bus=event_bus,
        acknowledged_incidents=_acknowledged_incidents,
        docker_client=docker_client,
        start_api_fn=start_api,
        start_storage_fn=start_storage,
        start_chunk_fn=start_chunk,
        remove_container_fn=remove_container,
        sync_upstreams_fn=sync_upstreams,
        health_checker=_reset_health_check,
        replacement_lock=replacement_lock,
        network_name=NETWORK_NAME,
    )


@app.post("/api/reset")
async def post_full_reset(_user: AuthUser = Depends(require_admin)):
    """Restore full cluster state to baseline (admin only)."""
    return await _run_full_demo_reset()


@app.post("/api/demo/reset")
async def post_demo_reset(_user: AuthUser = Depends(require_operator)):
    """Restore cluster faults, replicas, and labs to baseline (operator or admin)."""
    return await _run_full_demo_reset()


@app.get("/api/metrics/summary")
@app.get("/metrics/summary")
def get_metrics_summary(_user: AuthUser = Depends(require_viewer)):
    return metrics_collector.get_summary()


@app.get("/api/metrics/history")
@app.get("/metrics/history")
def get_metrics_history(
    seconds: int = Query(default=120, ge=1, le=600),
    _user: AuthUser = Depends(require_viewer),
):
    return metrics_collector.get_history(seconds=seconds)


class AutoscaleConfigBody(BaseModel):
    scale_up_cpu: Optional[float] = None
    scale_down_cpu: Optional[float] = None
    up_window_s: Optional[int] = None
    down_window_s: Optional[int] = None
    cooldown_s: Optional[int] = None
    mode: Optional[str] = None
    min_replicas: Optional[int] = None
    max_replicas: Optional[int] = None
    min: Optional[int] = None
    max: Optional[int] = None
    desired_replicas: Optional[int] = None
    placement: Optional[str] = None
    max_nodes_per_zone: Optional[int] = None
    horizon_s: Optional[int] = None
    slope_window_s: Optional[int] = None
    reset: Optional[bool] = None


@app.get("/api/config/autoscale")
@app.get("/config/autoscale")
def get_autoscale_config(_user: AuthUser = Depends(require_viewer)):
    healthy_count = len([n for n in nodes.values() if n.role == "api" and n.state == "healthy"])
    return {
        **autoscaler.config.to_dict(),
        "desired_replicas": autoscaler.desired_replicas,
        "current_replicas": healthy_count,
    }


@app.post("/api/config/autoscale")
@app.post("/config/autoscale")
def update_autoscale_config(
    body: AutoscaleConfigBody,
    _user: AuthUser = Depends(require_admin),
):
    try:
        data = body.model_dump(exclude_unset=True)
        if "min" in data and "min_replicas" not in data:
            data["min_replicas"] = data.pop("min")
        if "max" in data and "max_replicas" not in data:
            data["max_replicas"] = data.pop("max")
        if "placement" in data:
            set_placement_strategy(data["placement"])
        if "max_nodes_per_zone" in data:
            set_max_nodes_per_zone(data["max_nodes_per_zone"])

        autoscaler.update_config(data)
        healthy_count = len([n for n in nodes.values() if n.role == "api" and n.state == "healthy"])
        return {
            "status": "updated",
            **autoscaler.config.to_dict(),
            "placement": get_placement_strategy(),
            "max_nodes_per_zone": get_max_nodes_per_zone(),
            "desired_replicas": autoscaler.desired_replicas,
            "current_replicas": healthy_count,
        }
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))


@app.get("/api/autoscale/forecast")
@app.get("/autoscale/forecast")
def get_autoscale_forecast(_user: AuthUser = Depends(require_viewer)):
    """Returns the last 60 seconds of actual and forecast values."""
    return autoscaler.predictor.get_history(limit=60)


class PlacementConfigRequest(BaseModel):
    strategy: Optional[str] = None
    placement: Optional[str] = None
    max_nodes_per_zone: Optional[int] = None


@app.get("/api/config/placement")
@app.get("/config/placement")
def get_placement_config(_user: AuthUser = Depends(require_viewer)):
    return {
        "placement": get_placement_strategy(),
        "strategy": get_placement_strategy(),
        "max_nodes_per_zone": get_max_nodes_per_zone(),
    }


@app.post("/api/config/placement")
@app.post("/config/placement")
def update_placement_config(
    req: PlacementConfigRequest,
    _user: AuthUser = Depends(require_admin),
):
    strat = req.strategy or req.placement
    if strat:
        set_placement_strategy(strat)
        autoscaler.config.placement = get_placement_strategy()
    if req.max_nodes_per_zone is not None:
        set_max_nodes_per_zone(req.max_nodes_per_zone)
        autoscaler.config.max_nodes_per_zone = get_max_nodes_per_zone()
    return {
        "status": "ok",
        "placement": get_placement_strategy(),
        "strategy": get_placement_strategy(),
        "max_nodes_per_zone": get_max_nodes_per_zone(),
    }


# ---------------------------------------------------------------------------
# Storage quorum config (P15)
# ---------------------------------------------------------------------------

# Loaded from config.yaml defaults; mutable via POST
_storage_config: dict[str, Any] = {"n": 3, "w": 2, "r": 2, "mode": "strong"}

# ---------------------------------------------------------------------------
# Partition state (P17)
# ---------------------------------------------------------------------------
try:
    from partition_state import (  # noqa: E402
        get_partition,
        set_partition as _ps_set_partition,
        clear_partition as _ps_clear_partition,
        get_blocked_for as _ps_get_blocked_for,
    )
except ImportError:
    from app.partition_state import (  # type: ignore[no-redef]
        get_partition,
        set_partition as _ps_set_partition,
        clear_partition as _ps_clear_partition,
        get_blocked_for as _ps_get_blocked_for,
    )


async def _send_storage_partition(node: str, payload: dict) -> None:
    """POST partition config to a storage node's /admin/partition endpoint."""
    import httpx as _httpx
    url = f"http://{node}:7000/admin/partition"
    try:
        async with _httpx.AsyncClient(timeout=2.0) as client:
            await client.post(url, json=payload)
    except Exception as e:
        logger.warning("Failed to send partition config to storage %s: %s", node, e)


async def _apply_partition_to_nodes(groups: list, duration_s: float) -> None:
    """Update partition state and notify all storage nodes of their blocked peers."""
    if not groups:
        _ps_clear_partition()
        for node in ("storage-1", "storage-2", "storage-3"):
            await _send_storage_partition(node, {"blocked": []})
        return
    _ps_set_partition(groups, float(duration_s))
    all_nodes = list({n for g in groups for n in g} | {"storage-1", "storage-2", "storage-3"})
    for node in all_nodes:
        blocked = _ps_get_blocked_for(node, groups)
        await _send_storage_partition(node, {"blocked": blocked})


@app.get("/api/partition")
@app.get("/partition")
def get_partition_state(_user: AuthUser = Depends(require_viewer)):
    return get_partition()


# Try to load storage section from config.yaml (simple regex, no pyyaml needed)
try:
    _cfg_path = Path(__file__).parent / "config.yaml"
    if _cfg_path.exists():
        _cfg_text = _cfg_path.read_text()
        # Only parse keys under "storage:" section
        _in_storage = False
        for _line in _cfg_text.splitlines():
            if _line.strip() == "storage:":
                _in_storage = True
                continue
            if _in_storage:
                if _line and not _line[0].isspace():
                    break  # left the storage section
                _m = re.match(r"^\s+(n|w|r):\s+(\d+)", _line)
                if _m:
                    _storage_config[_m.group(1)] = int(_m.group(2))
                _m = re.match(r"^\s+mode:\s+(\w+)", _line)
                if _m:
                    _storage_config["mode"] = _m.group(1)
except Exception:
    pass


class StorageConfigBody(BaseModel):
    n: Optional[int] = None
    w: Optional[int] = None
    r: Optional[int] = None
    mode: Optional[str] = None


@app.get("/api/config/storage")
@app.get("/config/storage")
def get_storage_config(_user: AuthUser = Depends(require_viewer)):
    return dict(_storage_config)


@app.post("/api/config/storage")
@app.post("/config/storage")
def update_storage_config(
    body: StorageConfigBody,
    _user: AuthUser = Depends(require_admin),
):
    data = body.model_dump(exclude_unset=True)
    for key in ("n", "w", "r", "mode"):
        if key in data:
            _storage_config[key] = data[key]
    return {"status": "updated", **_storage_config}


# ---------------------------------------------------------------------------
# Redis Cache Config & Stats (P25)
# ---------------------------------------------------------------------------
_cache_config: dict[str, Any] = load_initial_cache_config()


class CacheConfigBody(BaseModel):
    enabled: Optional[bool] = None
    ttl_s: Optional[float] = None


@app.get("/api/config/cache")
@app.get("/config/cache")
def get_cache_config_endpoint(_user: AuthUser = Depends(require_viewer)):
    return dict(_cache_config)


@app.post("/api/config/cache")
@app.post("/config/cache")
def update_cache_config_endpoint(
    body: CacheConfigBody,
    _user: AuthUser = Depends(require_admin),
):
    data = body.model_dump(exclude_unset=True)
    if "enabled" in data and data["enabled"] is not None:
        _cache_config["enabled"] = bool(data["enabled"])
    if "ttl_s" in data and data["ttl_s"] is not None:
        _cache_config["ttl_s"] = float(data["ttl_s"])
    _cache_config["overridden"] = True
    return {"status": "updated", **_cache_config}


@app.get("/api/cache/stats")
@app.get("/cache/stats")
async def get_controller_cache_stats(_user: AuthUser = Depends(require_viewer)):
    api_names = [
        n.name
        for n in nodes.values()
        if n.role == "api" and n.state in ("healthy", "starting", "suspect")
    ]
    return await aggregate_cache_stats(api_names, _cache_config)


# ---------------------------------------------------------------------------
# SLA / SLO Engine & Reporting (P26)
# ---------------------------------------------------------------------------
@app.get("/api/sla")
@app.get("/sla")
def get_sla_status(_user: AuthUser = Depends(require_viewer)):
    return sla_engine.get_status()


@app.get("/api/sla/report")
@app.get("/sla/report")
def get_sla_report(_user: AuthUser = Depends(require_viewer)):
    return sla_engine.get_report()


@app.get("/api/sla/report.md")
@app.get("/sla/report.md")
def get_sla_report_md(_user: AuthUser = Depends(require_viewer)):
    return Response(
        content=sla_engine.get_report_markdown(),
        media_type="text/markdown; charset=utf-8",
    )


class SimulateRequest(BaseModel):
    algorithm: str
    jobs: Optional[Any] = None
    machines: Optional[Any] = None


@app.get("/api/scheduler/sample")
@app.get("/scheduler/sample")
def get_scheduler_sample(_user: AuthUser = Depends(require_viewer)):
    """Returns a readymade workload of 20 jobs from 3 tenants."""
    return {
        "jobs": SAMPLE_JOBS,
        "machines": SAMPLE_MACHINES,
    }


@app.post("/api/scheduler/simulate")
@app.post("/scheduler/simulate")
def post_scheduler_simulate(
    req: SimulateRequest,
    _user: AuthUser = Depends(require_operator),
):
    """Simulates job scheduling using the specified algorithm (fifo, fair_share, bin_packing)."""
    algo_name = req.algorithm.lower().replace("-", "_").strip()
    algo_map = {
        "fifo": fifo,
        "fair_share": fair_share,
        "fairshare": fair_share,
        "bin_packing": bin_packing,
        "binpacking": bin_packing,
        "binpack": bin_packing,
        "bin_pack": bin_packing,
    }
    if algo_name not in algo_map:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown algorithm '{req.algorithm}'. Supported: fifo, fair_share, bin_packing",
        )

    jobs = req.jobs
    machines = req.machines

    if jobs is None:
        jobs = SAMPLE_JOBS
    elif isinstance(jobs, dict) and "jobs" in jobs:
        if not machines and "machines" in jobs:
            machines = jobs["machines"]
        jobs = jobs["jobs"]

    if machines is None:
        machines = SAMPLE_MACHINES
    elif isinstance(machines, dict) and "machines" in machines:
        machines = machines["machines"]

    func = algo_map[algo_name]
    result = func(jobs, machines)
    return result


# ---------------------------------------------------------------------------
# Consistency Checker & Storage Lab (P18)
# ---------------------------------------------------------------------------
class CheckerRecordBody(BaseModel):
    op: str
    key: str
    value: Optional[str] = None
    version: Optional[Dict[str, int]] = None
    ok: bool = True
    ts_start: float
    ts_end: float
    node: str = "api-1"
    cached: bool = False


@app.post("/api/checker/record")
@app.post("/checker/record")
async def post_checker_record(
    body: CheckerRecordBody,
    _user: AuthUser = Depends(require_operator),
):
    await checker.record(
        op=body.op,
        key=body.key,
        value=body.value,
        version=body.version,
        ok=body.ok,
        ts_start=body.ts_start,
        ts_end=body.ts_end,
        node=body.node,
        cached=body.cached,
    )
    return {"status": "recorded"}


@app.get("/api/checker/report")
@app.get("/checker/report")
async def get_checker_report(_user: AuthUser = Depends(require_viewer)):
    storage_records = await fetch_all_storage_records()
    return checker.analyze(storage_records)


@app.post("/api/checker/reset")
@app.post("/checker/reset")
async def post_checker_reset(_user: AuthUser = Depends(require_operator)):
    return await checker.reset()


@app.get("/api/storage/overview")
@app.get("/storage/overview")
async def get_storage_overview(_user: AuthUser = Depends(require_viewer)):
    return await fetch_storage_overview()


@app.get("/api/storage/key/{key}")
@app.get("/storage/key/{key}")
async def get_storage_key_details(
    key: str,
    _user: AuthUser = Depends(require_viewer),
):
    return await fetch_storage_key(key)


class StorageTestWriteBody(BaseModel):
    key: str
    value: str


@app.post("/api/storage/test-write")
@app.post("/storage/test-write")
async def post_storage_test_write(
    body: StorageTestWriteBody,
    _user: AuthUser = Depends(require_operator),
):
    api_names = [
        n.name for n in nodes.values() if n.name.startswith("api-") and n.state == "healthy"
    ] or ["api-1", "api-2", "api-3"]
    result = await execute_test_write(body.key, body.value, api_names)
    status_code = int(result.get("status_code", 503))
    content = result.get("data") if "data" in result else {"error": result.get("error", "write_failed")}
    return JSONResponse(status_code=status_code, content=content)


@app.get("/api/storage/test-read")
@app.get("/storage/test-read")
async def get_storage_test_read(
    key: str = Query(..., min_length=1),
    _user: AuthUser = Depends(require_viewer),
):
    api_names = [
        n.name for n in nodes.values() if n.name.startswith("api-") and n.state == "healthy"
    ] or ["api-1", "api-2", "api-3"]
    result = await execute_test_read(key, api_names)
    status_code = int(result.get("status_code", 503))
    content = result.get("data") if "data" in result else {"error": result.get("error", "read_failed")}
    return JSONResponse(status_code=status_code, content=content)


@app.get("/api/storage/keys")
@app.get("/storage/keys")
async def get_storage_keys(_user: AuthUser = Depends(require_viewer)):
    return await fetch_storage_keys()


# ---------------------------------------------------------------------------
# Sentinel FS Proxy Endpoints (P22)
# ---------------------------------------------------------------------------
@app.get("/api/fs/cluster")
async def get_fs_cluster(_user: AuthUser = Depends(require_viewer)):
    try:
        return await fetch_fs_cluster()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc


@app.get("/api/fs/files")
async def get_fs_files(_user: AuthUser = Depends(require_viewer)):
    try:
        return await fetch_fs_files()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc


@app.get("/api/fs/files/{name:path}")
async def get_fs_file_detail(name: str, _user: AuthUser = Depends(require_viewer)):
    try:
        return await fetch_fs_file_detail(name)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404:
            raise HTTPException(status_code=404, detail=f"File '{name}' not found") from exc
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc


@app.delete("/api/fs/files/{name:path}")
async def delete_fs_file_endpoint(name: str, _user: AuthUser = Depends(require_operator)):
    try:
        return await delete_fs_file(name)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404:
            raise HTTPException(status_code=404, detail=f"File '{name}' not found") from exc
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc


@app.post("/api/fs/restart-servers")
async def post_fs_restart_servers(_user: AuthUser = Depends(require_operator)):
    restarted: list[str] = []
    if docker_client:
        chunk_nodes = [n for n in nodes.values() if n.role == "chunk"]
        for n in chunk_nodes:
            try:
                c = await asyncio.to_thread(docker_client.containers.get, n.name)
                if getattr(c, "status", "") != "running":
                    await asyncio.to_thread(c.start)
                    restarted.append(n.name)
            except Exception:
                try:
                    await asyncio.to_thread(start_chunk, n.name, n.zone, docker_client=docker_client)
                    restarted.append(n.name)
                except Exception as exc:
                    logger.warning("Failed to restart chunk server %s: %s", n.name, exc)
        # Also check any stopped chunk containers directly in Docker
        try:
            all_containers = await asyncio.to_thread(
                docker_client.containers.list,
                all=True,
                filters={"label": "sentinel.role=chunk"},
            )
            for c in all_containers:
                cname = str(getattr(c, "name", "") or "")
                if getattr(c, "status", "") != "running" and cname not in restarted:
                    await asyncio.to_thread(c.start)
                    restarted.append(cname)
        except Exception:
            pass
    for cname in restarted:
        if cname in nodes:
            nodes[cname].state = "starting"
            nodes[cname].consecutive_failures = 0
            notify_node_changed(nodes[cname])
    add_event(
        event_type="chunk_servers_restarted",
        node="fs-master",
        message=f"Chunk server restart triggered ({len(restarted)} restarted)",
        severity="info",
        data={"restarted": restarted},
    )
    return {"status": "ok", "restarted": restarted}


@app.post("/api/fs/upload")
async def post_fs_upload(
    request: Request,
    name: Optional[str] = Query(default=None),
    _user: AuthUser = Depends(require_operator),
):
    content_type = request.headers.get("content-type", "")
    raw_body = await request.body()
    try:
        remote_name, file_bytes = parse_multipart_upload(
            content_type, raw_body, fallback_name=name
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    try:
        return await upload_fs_file(remote_name, file_bytes)
    except Exception as exc:
        msg = str(exc)
        if "(409)" in msg:
            raise HTTPException(status_code=409, detail=msg) from exc
        if "(503)" in msg:
            raise HTTPException(status_code=503, detail=msg) from exc
        raise HTTPException(status_code=502, detail=msg) from exc


@app.get("/api/fs/download/{name:path}")
async def get_fs_download(name: str, _user: AuthUser = Depends(require_viewer)):
    try:
        data, sha256 = await download_fs_file(name)
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "X-Sha256": sha256,
                "Content-Disposition": f'attachment; filename="{Path(name).name}"',
            },
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# P39 Showpiece Labs & One-Click Hosting Extensions
# ---------------------------------------------------------------------------
vote_lab = VoteLabManager(
    vote_tracker=vote_tracker,
    storage_overview_fetcher=fetch_storage_overview,
    partition_getter=lambda: get_partition(),
    storage_config_getter=lambda: dict(_storage_config),
    node_getter=lambda: nodes,
)
ramp_runner = AutoscaleRampRunner(event_adder=lambda **kw: add_event(**kw))

app.include_router(
    create_p39_router(
        hosting_manager=hosting_manager,
        vote_lab=vote_lab,
        chaos_engine=chaos_engine,
        arena_manager=arena_manager,
        autoscaler=autoscaler,
        metrics_collector=metrics_collector,
        ramp_runner=ramp_runner,
    )
)


# ---------------------------------------------------------------------------
# One-Click Website Hosting Endpoints (P31)
# ---------------------------------------------------------------------------
class AppScaleBody(BaseModel):
    replicas: int


def _parse_bool_flag(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in ("1", "true", "yes", "on")
    return bool(val)


@app.post("/api/apps")
async def post_deploy_app(
    request: Request,
    _user: AuthUser = Depends(require_operator),
):
    """Deploy a static/auto-detect project zip, sample site, or allowlisted container image."""
    content_type = request.headers.get("content-type", "")
    raw_body = await request.body()
    try:
        payload = parse_deploy_payload(content_type, raw_body, request.query_params)
        return await hosting_manager.deploy_app(
            name=payload.get("name"),
            replicas=payload.get("replicas"),
            zip_bytes=payload.get("zip_bytes"),
            image=payload.get("image"),
            sample=payload.get("sample"),
            autoscale=_parse_bool_flag(payload.get("autoscale")),
            deploy_type=payload.get("type"),
        )
    except HostingError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.get("/api/apps")
def get_apps(_user: AuthUser = Depends(require_viewer)):
    return hosting_manager.list_apps()


@app.get("/api/apps/{name}")
def get_app_details(name: str, _user: AuthUser = Depends(require_viewer)):
    try:
        return hosting_manager.get_app(name)
    except HostingError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.delete("/api/apps/{name}")
async def delete_app_endpoint(name: str, _user: AuthUser = Depends(require_operator)):
    try:
        return await hosting_manager.delete_app(name)
    except HostingError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.post("/api/apps/{name}/kill-replica")
async def post_kill_app_replica(
    name: str,
    request: Request,
    _user: AuthUser = Depends(require_operator),
):
    replica: Optional[str] = None
    try:
        raw = await request.body()
        if raw.strip():
            data = json.loads(raw)
            if isinstance(data, dict) and data.get("replica"):
                replica = str(data["replica"])
    except Exception:
        pass
    try:
        return await hosting_manager.kill_replica(name, replica=replica)
    except HostingError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.post("/api/apps/{name}/scale")
async def post_scale_app(
    name: str,
    body: AppScaleBody,
    _user: AuthUser = Depends(require_operator),
):
    try:
        return await hosting_manager.scale_app(name, body.replicas)
    except HostingError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


# ---------------------------------------------------------------------------
# Zero-Loss Voting Integrity Endpoints (P32)
# ---------------------------------------------------------------------------
class VoteIntentBody(BaseModel):
    poll: str
    vote_id: str
    retry_window_s: Optional[float] = None


class VoteFinishedBody(BaseModel):
    poll: str
    vote_id: Optional[str] = None


@app.post("/api/vote/intent")
async def post_vote_intent(body: VoteIntentBody):
    """Public endpoint called by voting clients before casting /vote."""
    try:
        return await vote_tracker.record_intent(
            body.poll, body.vote_id, retry_window_s=body.retry_window_s
        )
    except VoteIntegrityError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.post("/api/vote/duplicate")
async def post_vote_duplicate(
    body: VoteIntentBody,
    _user: AuthUser = Depends(require_operator),
):
    """Internal endpoint called by API nodes when a duplicate vote_id is rejected."""
    try:
        return await vote_tracker.record_duplicate(body.poll, body.vote_id)
    except VoteIntegrityError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.post("/api/vote/finished")
async def post_vote_finished(body: VoteFinishedBody):
    """Public endpoint called when a client exhausts retries for a vote."""
    try:
        return await vote_tracker.mark_finished(body.poll, vote_id=body.vote_id)
    except VoteIntegrityError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.post("/api/vote/reset")
async def post_vote_reset(
    poll: Optional[str] = Query(default=None),
    _user: AuthUser = Depends(require_operator),
):
    return await vote_tracker.reset(poll=poll)


@app.get("/api/vote/integrity")
async def get_vote_integrity(
    poll: str = Query(default="demo"),
    settled: bool = Query(default=False),
    _user: AuthUser = Depends(require_viewer),
):
    """Return intended, stored, lost, duplicates_rejected, and pending counts."""
    try:
        return await vote_tracker.get_integrity(poll, settled=settled)
    except VoteIntegrityError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


# ---------------------------------------------------------------------------
# Attack Arena Endpoints (P33)
# ---------------------------------------------------------------------------
class ArenaJoinBody(BaseModel):
    handle: str


class ArenaAttemptBody(BaseModel):
    player_id: Optional[str] = None
    attack_type: str
    blocked: bool = True


@app.post("/api/arena/join")
def post_arena_join(body: ArenaJoinBody):
    """Public endpoint to join the Attack Arena with a handle and get a player_id."""
    try:
        return arena_manager.join(body.handle)
    except ArenaError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.get("/api/arena/leaderboard")
def get_arena_leaderboard(limit: int = Query(default=10, ge=1, le=50)):
    """Return top Attack Arena players ordered by score."""
    return arena_manager.get_leaderboard(limit=limit)


@app.get("/api/arena/status")
def get_arena_status(player_id: Optional[str] = Query(default=None)):
    """Return Attack Arena blocked percentage, real-user p95, availability, and site status."""
    return arena_manager.get_status(player_id=player_id)


@app.post("/api/arena/reset")
def post_arena_reset(_user: AuthUser = Depends(require_operator)):
    """Reset Attack Arena players and metrics."""
    return arena_manager.reset()


@app.post("/internal/arena/attempt")
def post_internal_arena_attempt(
    body: ArenaAttemptBody,
    _user: AuthUser = Depends(require_operator),
):
    """Internal endpoint called by API nodes to record arena attack attempts with fairness limit."""
    try:
        return arena_manager.record_attempt(
            body.player_id,
            body.attack_type,
            blocked=body.blocked,
        )
    except ArenaError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


# ---------------------------------------------------------------------------
# Dashboard Overview & Rule-Based Assistant Endpoints (P34)
# ---------------------------------------------------------------------------
async def _build_live_overview() -> Dict[str, Any]:
    return await build_overview(
        nodes=nodes,
        metrics_collector=metrics_collector,
        sla_engine=sla_engine,
        event_bus=event_bus,
        hosting_manager=hosting_manager,
        chaos_engine=chaos_engine,
        partition_getter=get_partition,
        fs_cluster_fetcher=fetch_fs_cluster,
        storage_overview_fetcher=fetch_storage_overview,
        cache_node=get_cache_node(),
        acknowledged_ids=_acknowledged_incidents,
    )


@app.get("/api/overview")
async def get_cluster_overview(_user: AuthUser = Depends(require_viewer)):
    """Return managed nodes by role, availability, workloads, open incidents, health bars, and zones."""
    return await _build_live_overview()


@app.get("/api/assistant/explain")
async def get_assistant_explain(
    topic: str = Query(default="status"),
    question: Optional[str] = Query(default=None),
    _user: AuthUser = Depends(require_viewer),
):
    """Rule-based command companion returning explanation, provenance, and optional recovery approval."""
    clean_topic = topic.strip().lower()
    if clean_topic not in ASSISTANT_TOPICS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported topic '{topic}'. Expected one of: {', '.join(ASSISTANT_TOPICS)}",
        )
    overview_data = await _build_live_overview()
    return explain_topic(
        clean_topic,
        overview=overview_data,
        events=event_bus.store.get_all(),
        history=metrics_collector.get_history(seconds=60),
        partition_state=get_partition(),
        question=question,
    )


@app.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    token: Optional[str] = Query(default=None),
):
    user = authenticate_websocket(websocket, token)
    if user is None:
        await websocket.close(code=1008)
        return
    await websocket.accept()
    q = event_bus.subscribe()
    try:
        # Initial snapshot
        snapshot = {
            "type": "snapshot",
            "payload": {
                "nodes": [node_to_dict(n) for n in list(nodes.values())],
                "events": event_bus.store.get_last(50),
            },
        }
        await websocket.send_json(snapshot)

        # Stream events and nodes, ping every 15s
        while True:
            try:
                msg = await asyncio.wait_for(q.get(), timeout=15.0)
                await websocket.send_json(msg)
            except asyncio.TimeoutError:
                await websocket.send_json({"type": "ping"})
    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected")
    except Exception as e:
        logger.debug("WebSocket connection ended: %s", e)
    finally:
        event_bus.unsubscribe(q)


app.include_router(
    create_p37_p38_router(
        schedule_store=schedule_store,
        runtime_security=runtime_security,
        security_tracker=security_tracker,
        login_lockout=login_lockout,
        anomaly_manager=anomaly_manager,
        metrics_persistence=metrics_persistence,
        metrics_collector=metrics_collector,
        sla_engine=sla_engine,
        event_bus=event_bus,
        add_event_fn=add_event,
        overview_builder=_build_live_overview,
    )
)
