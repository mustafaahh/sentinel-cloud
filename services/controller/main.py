import asyncio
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
from typing import Optional

import docker
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from chaos_engine import ChaosEngine
from detector import evaluate_step, failure_detector
from event_bus import event_bus, make_event
from metrics_collector import MetricsCollector
from upstreams import write_upstreams_conf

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


nodes: dict[str, NodeState] = {}
replacement_lock = asyncio.Lock()
max_known_node_index = 3

chaos_engine = ChaosEngine(
    node_getter=lambda: nodes,
    event_bus=event_bus,
    docker_client=docker_client,
)

metrics_collector = MetricsCollector(
    node_getter=lambda: nodes,
)


def node_to_dict(n: NodeState) -> dict:
    return {
        "name": n.name,
        "role": n.role,
        "zone": n.zone,
        "state": n.state,
        "last_latency_ms": n.last_latency_ms,
        "consecutive_failures": n.consecutive_failures,
    }


def notify_node_changed(n: NodeState) -> None:
    event_bus.publish_node(node_to_dict(n))


def add_event(
    event_type: str,
    node: Optional[str],
    message: str,
    severity: Optional[str] = None,
    **kwargs,
) -> dict:
    if not severity:
        if "failed" in event_type:
            severity = "critical"
        elif "suspect" in event_type:
            severity = "warning"
        else:
            severity = "info"

    event = make_event(
        event_type=event_type,
        severity=severity,
        message=message,
        node=node,
        data=kwargs,
        **kwargs,
    )
    event_bus.publish(event)
    logger.info("EVENT [%s] (%s) %s: %s", event_type, severity, node, message)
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
    """Syncs current healthy nodes to upstreams.conf."""
    healthy_servers = [n.name for n in nodes.values() if n.state == "healthy"]
    if not healthy_servers:
        healthy_servers = [n.name for n in nodes.values() if n.state != "failed"]
    if healthy_servers:
        try:
            write_upstreams_conf(UPSTREAMS_PATH, healthy_servers)
            reload_nginx()
        except Exception as e:
            logger.error("Error writing upstreams config: %s", e)


def check_node_health(name: str) -> tuple[bool, bool, float]:
    """
    Checks health of a single node via GET http://<name>:8000/health (timeout 0.8s).
    Returns (success, ready, latency_ms).
    """
    url = f"http://{name}:8000/health"
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Sentinel-Controller"})
        with urllib.request.urlopen(req, timeout=0.8) as resp:
            latency = (time.time() - t0) * 1000.0
            if resp.status == 200:
                data = json.loads(resp.read().decode())
                ready = bool(data.get("ready", True))
                return True, ready, latency
            return False, False, latency
    except Exception:
        latency = (time.time() - t0) * 1000.0
        return False, False, latency


def discover_managed_nodes():
    """Discovers nodes by label sentinel.managed=true, never hard-coded."""
    if not docker_client:
        return
    try:
        managed_containers = docker_client.containers.list(all=True, filters={"label": MANAGED_LABEL})
        current_names = set()
        for c in managed_containers:
            name = c.name
            current_names.add(name)
            zone = c.labels.get("sentinel.zone", "zone-a")
            if name not in nodes:
                node = NodeState(
                    name=name,
                    zone=zone,
                    state="starting" if c.status == "running" else "failed",
                )
                nodes[name] = node
                notify_node_changed(node)

        # Prune dead nodes no longer in Docker
        dead_keys = [k for k in list(nodes.keys()) if k not in current_names and not k.startswith("missing-")]
        for k in dead_keys:
            del nodes[k]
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

        zone = failed_node.zone
        t_fail = failed_node.kill_time or failed_node.first_failure_time or time.time()
        t_detect = failed_node.failed_time or time.time()
        detect_s = max(0.0, round(t_detect - t_fail, 2))

        logger.info("Initiating recovery for %s (zone=%s, detect_s=%.2f)", failed_node_name, zone, detect_s)

        # (a) rewrite gateway/generated/upstreams.conf without it, then reload Nginx
        remaining_healthy = [n.name for n in nodes.values() if n.name != failed_node_name and n.state == "healthy"]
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
                docker_client.containers.run(
                    image=image_name,
                    name=new_name,
                    hostname=new_name,
                    detach=True,
                    network=NETWORK_NAME,
                    mem_limit="128m",
                    environment={"NODE_NAME": new_name, "ZONE": zone},
                    labels={
                        "sentinel.managed": "true",
                        "sentinel.role": "api",
                        "sentinel.zone": zone,
                    },
                )
            except Exception as e:
                logger.error("Failed to run replacement container %s: %s", new_name, e)
                return

        # Register new node as starting and remove failed node from active map
        del nodes[failed_node_name]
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
        all_healthy = [n.name for n in nodes.values() if n.state == "healthy"]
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


async def health_monitor_loop():
    """Health monitor: every second call GET http://<node>:8000/health with timeout 0.8s."""
    while True:
        try:
            discover_managed_nodes()
            current_nodes = list(nodes.values())
            for node in current_nodes:
                success, ready, lat = await asyncio.to_thread(check_node_health, node.name)
                node.last_latency_ms = round(lat, 2)

                prev_state = node.state
                new_state, new_fails = evaluate_step(
                    node.state,
                    node.consecutive_failures,
                    success=success,
                    ready=ready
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
                        asyncio.create_task(replace_node(node.name))
                    elif prev_state == "suspect" and new_state == "healthy":
                        add_event(
                            event_type="node_healthy",
                            node=node.name,
                            message=f"Node {node.name} returned to healthy",
                            severity="info",
                        )
        except Exception as e:
            logger.error("Error in health monitor loop: %s", e)

        await asyncio.sleep(1.0)


async def cluster_size_check_loop():
    """Every 2 seconds, check if fewer than 3 are healthy, starting, or suspect, and start replacement."""
    while True:
        await asyncio.sleep(2.0)
        try:
            if replacement_lock.locked():
                continue

            failed_candidates = [n.name for n in list(nodes.values()) if n.state == "failed"]
            if failed_candidates:
                asyncio.create_task(replace_node(failed_candidates[0]))
                continue

            # Nodes that are active or in the failure detection pipeline
            candidate_nodes = [n for n in list(nodes.values()) if n.state in ("healthy", "starting", "suspect")]
            if len(candidate_nodes) < 3:
                active_zones = {n.zone for n in candidate_nodes}
                all_zones = ["zone-a", "zone-b", "zone-c"]
                missing_zone = "zone-a"
                for z in all_zones:
                    if z not in active_zones:
                        missing_zone = z
                        break

                logger.info("Cluster has only %d nodes in pipeline. Spawning replacement for zone %s", len(candidate_nodes), missing_zone)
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
            await metrics_collector.scrape_tick()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Error in metrics collector loop: %s", e)
        await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Controller starting up...")
    discover_managed_nodes()
    sync_upstreams()

    task_monitor = asyncio.create_task(health_monitor_loop())
    task_size = asyncio.create_task(cluster_size_check_loop())
    task_metrics = asyncio.create_task(metrics_collector_loop())
    yield
    task_monitor.cancel()
    task_size.cancel()
    task_metrics.cancel()


app = FastAPI(title="Sentinel Controller", lifespan=lifespan)

# Allow CORS from http://localhost:3000
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/nodes")
@app.get("/nodes")
def get_nodes():
    return [node_to_dict(n) for n in nodes.values()]


@app.get("/api/nodes/{name}")
@app.get("/nodes/{name}")
def get_node(name: str):
    node = nodes.get(name)
    if not node:
        raise HTTPException(status_code=404, detail=f"Node {name} not found")
    return node_to_dict(node)


@app.get("/api/events")
@app.get("/events")
def get_events(limit: int = Query(default=100, ge=1, le=1000)):
    return event_bus.store.get_last(limit)[::-1]


@app.post("/api/nodes/{name}/kill")
@app.post("/nodes/{name}/kill")
def kill_node(name: str):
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
async def post_chaos(action: str, request: Request):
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
def get_chaos_active():
    return chaos_engine.get_active()


@app.get("/api/metrics/summary")
@app.get("/metrics/summary")
def get_metrics_summary():
    return metrics_collector.get_summary()


@app.get("/api/metrics/history")
@app.get("/metrics/history")
def get_metrics_history(seconds: int = Query(default=120, ge=1, le=600)):
    return metrics_collector.get_history(seconds=seconds)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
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
