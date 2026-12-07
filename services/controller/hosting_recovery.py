"""Lifecycle operations, self-healing recovery, and reconciliation for hosted apps (P31)."""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from typing import Any, Optional

from hosting_detect import FULLSTACK_STACKS
from hosting_docker import reload_gateway_nginx, remove_app_image, remove_container_safe, stop_container_safe
from hosting_nginx import get_apps_conf_dir, remove_app_nginx_conf
from hosting_store import load_apps_store, parse_replica_count, replica_sort_key, save_apps_store, serialize_app
from hosting_utils import HostingError

logger = logging.getLogger("controller.hosting_recovery")


def _mark_replica_healthy(manager: Any, replica_name: str) -> Any:
    """Transition a newly verified app replica to healthy and notify subscribers."""
    node = manager.node_getter().get(replica_name)
    if node is not None:
        node.state = "healthy"
        node.consecutive_failures = 0
        node.first_failure_time = None
        manager.node_notifier(node)
    return node


def startup_sync_apps(manager: Any) -> None:
    """Load saved apps, scan existing app containers, and refresh Nginx configs."""
    manager._apps = load_apps_store(manager.apps_store_path)
    manager._app_ports = {name: int(getattr(app, "port", 80) or 80) for name, app in manager._apps.items()}
    client = manager.docker_client_getter()
    if client is not None:
        try:
            for c in client.containers.list(all=True, filters={"label": "sentinel.role=app"}):
                app_name = (getattr(c, "labels", None) or {}).get("sentinel.app")
                if app_name and app_name in manager._apps:
                    m = re.match(rf"^app-{re.escape(app_name)}-(\d+)$", c.name)
                    if m:
                        manager._apps[app_name].next_index = max(
                            manager._apps[app_name].next_index, int(m.group(1)) + 1
                        )
        except Exception as exc:
            logger.warning("Startup app container scan failed: %s", exc)

    conf_dir = get_apps_conf_dir(manager.apps_conf_dir)
    removed_orphans = False
    if conf_dir.is_dir():
        for ext in ("*.conf", "*.loc"):
            for path in conf_dir.glob(ext):
                if path.stem not in manager._apps:
                    try:
                        path.unlink()
                        removed_orphans = True
                    except OSError:
                        pass

    synced = False
    for name in list(manager._apps.keys()):
        if manager._app_nodes(name, active_only=True):
            manager._sync_app_nginx(name)
            synced = True
    if removed_orphans and not synced and client is not None:
        reload_gateway_nginx(client, manager.gateway_container)
    save_apps_store(manager.apps_store_path, manager._apps)


async def delete_hosted_app(manager: Any, name: str) -> dict[str, Any]:
    """Delete an app: remove Nginx routing, containers, node records, and built image."""
    async with manager._get_lock(name):
        app = manager._apps.pop(name, None)
        manager._app_ports.pop(name, None)
        if app is None:
            raise HostingError(404, f"App '{name}' not found")
        manager._save()
        remove_app_nginx_conf(name, apps_dir=manager.apps_conf_dir)
        client = manager.docker_client_getter()
        if client is not None:
            await asyncio.to_thread(reload_gateway_nginx, client, manager.gateway_container)

        removed: list[str] = []
        nodes_map = manager.node_getter()
        for n in manager._app_nodes(name):
            removed.append(n.name)
            if client is not None:
                await asyncio.to_thread(remove_container_safe, client, n.name)
            nodes_map.pop(n.name, None)
            manager.node_notifier(
                manager.node_factory(name=n.name, zone=n.zone, state="removed", role="app", app_name=name)
            )
        if client is not None:
            try:
                labeled = await asyncio.to_thread(
                    client.containers.list, all=True, filters={"label": f"sentinel.app={name}"}
                )
                for c in labeled:
                    if c.name not in removed:
                        removed.append(c.name)
                    await asyncio.to_thread(remove_container_safe, client, c.name)
            except Exception:
                pass
            if app.source == "zip":
                await asyncio.to_thread(remove_app_image, client, app.image)
        return {"status": "deleted", "name": name, "removed_containers": removed}


async def kill_hosted_replica(manager: Any, name: str, replica: Optional[str] = None) -> dict[str, Any]:
    """Stop one active replica container so the failure detector & recovery heal it."""
    if name not in manager._apps:
        raise HostingError(404, f"App '{name}' not found")
    candidates = manager._app_nodes(name, active_only=True)
    if replica:
        match = [n for n in candidates if n.name == replica]
        if not match:
            raise HostingError(404, f"Replica '{replica}' not found for app '{name}'")
        target = match[0]
    else:
        pool = [n for n in candidates if n.state == "healthy"] or candidates
        if not pool:
            raise HostingError(422, f"No running replicas available for app '{name}'")
        target = random.choice(pool)
    client = manager.docker_client_getter()
    if client is None:
        raise HostingError(500, "Docker client unavailable")
    try:
        await asyncio.to_thread(stop_container_safe, client, target.name)
    except Exception as exc:
        raise HostingError(500, f"Failed to stop replica '{target.name}': {exc}") from exc
    target.kill_time = time.time()
    manager.node_notifier(target)
    return {"status": "killed", "app": name, "replica": target.name}


async def scale_hosted_app(manager: Any, name: str, replicas: int) -> dict[str, Any]:
    """Scale an app up or down to the target replica count and update Nginx."""
    cfg = manager._cfg()
    target = parse_replica_count(replicas, cfg["default_replicas"], cfg["max_replicas"])
    async with manager._get_lock(name):
        app = manager._apps.get(name)
        if app is None:
            raise HostingError(404, f"App '{name}' not found")
        if getattr(app, "stack", "static") in FULLSTACK_STACKS and target != 1:
            raise HostingError(400, "Full-stack apps are limited to 1 replica")
        app.desired_replicas = target
        manager._save()
        active = manager._app_nodes(name, active_only=True)
        client = manager.docker_client_getter()
        if len(active) < target:
            new_names = [await manager._spawn_replica(app) for _ in range(target - len(active))]
            manager._save()
            health_results = await asyncio.gather(
                *(manager._wait_replica_healthy(c, mark_healthy=False) for c in new_names)
            )
            ready_names = [cname for cname, ok in zip(new_names, health_results) if ok]
            for cname, ok in zip(new_names, health_results):
                if not ok:
                    if client is not None:
                        await asyncio.to_thread(remove_container_safe, client, cname)
                    manager.node_getter().pop(cname, None)
            await asyncio.to_thread(manager._sync_app_nginx, name, ready_names)
            for cname in ready_names:
                _mark_replica_healthy(manager, cname)
        elif len(active) > target:
            to_remove = sorted(active, key=replica_sort_key, reverse=True)[: len(active) - target]
            for n in to_remove:
                n.state = "draining"
                manager.node_notifier(n)
            await asyncio.to_thread(manager._sync_app_nginx, name)
            for n in to_remove:
                if client is not None:
                    await asyncio.to_thread(remove_container_safe, client, n.name)
                manager.node_getter().pop(n.name, None)
                manager.node_notifier(
                    manager.node_factory(name=n.name, zone=n.zone, state="removed", role="app", app_name=name)
                )
        return serialize_app(app, manager._app_nodes(name))


async def recover_failed_app_replica(manager: Any, failed_node_name: str) -> bool:
    """Remove a failed app replica, launch a spread replacement, and reload Nginx."""
    nodes_map = manager.node_getter()
    failed_node = nodes_map.get(failed_node_name)
    if failed_node is None or getattr(failed_node, "role", "") != "app":
        return False
    app_name = getattr(failed_node, "app_name", None)
    if not app_name:
        return False

    async with manager._get_lock(app_name):
        app = manager._apps.get(app_name)
        failed_node = nodes_map.get(failed_node_name)
        client = manager.docker_client_getter()
        if app is None:
            if client is not None:
                await asyncio.to_thread(remove_container_safe, client, failed_node_name)
            nodes_map.pop(failed_node_name, None)
            return False
        if failed_node is None or failed_node.state != "failed":
            return False

        t_fail = getattr(failed_node, "failed_time", None) or getattr(failed_node, "kill_time", None) or time.time()
        failed_node.state = "replacing"
        manager.node_notifier(failed_node)
        if client is not None:
            await asyncio.to_thread(remove_container_safe, client, failed_node_name)
        nodes_map.pop(failed_node_name, None)
        await asyncio.to_thread(manager._sync_app_nginx, app_name)

        if len(manager._app_nodes(app_name, active_only=True)) >= app.desired_replicas:
            return True

        new_name = await manager._spawn_replica(app)
        manager._save()
        ok = await manager._wait_replica_healthy(new_name, mark_healthy=False)
        if not ok:
            if client is not None:
                await asyncio.to_thread(remove_container_safe, client, new_name)
            nodes_map.pop(new_name, None)
            await asyncio.to_thread(manager._sync_app_nginx, app_name)
            return False

        await asyncio.to_thread(manager._sync_app_nginx, app_name, [new_name])
        new_node = nodes_map.get(new_name)
        mttr_s = round(max(0.0, time.time() - t_fail), 2)
        zone = getattr(new_node, "zone", "zone-a")
        manager.event_adder(
            event_type="app_healed",
            node=new_name,
            message=f"App {app_name} healed: {failed_node_name} replaced by {new_name} in {zone}",
            severity="info",
            data={"app": app_name, "failed_replica": failed_node_name, "new_replica": new_name, "zone": zone, "mttr_s": mttr_s},
        )
        _mark_replica_healthy(manager, new_name)
        return True


async def reconcile_hosted_apps(manager: Any) -> None:
    """Ensure every deployed app maintains its desired replica count."""
    for name, app in list(manager._apps.items()):
        lock = manager._get_lock(name)
        if lock.locked():
            continue
        for n in manager._app_nodes(name):
            if n.state == "failed":
                asyncio.create_task(manager.recover_failed_replica(n.name))
        active = manager._app_nodes(name, active_only=True)
        has_pending_failure = any(n.state in ("failed", "replacing") for n in manager._app_nodes(name))
        if len(active) < app.desired_replicas and not has_pending_failure:
            async with lock:
                active = manager._app_nodes(name, active_only=True)
                client = manager.docker_client_getter()
                while len(active) < app.desired_replicas:
                    manager.event_adder(
                        event_type="app_replica_failed",
                        node=name,
                        message=f"App {name} below desired replicas ({len(active)}/{app.desired_replicas})",
                        severity="critical",
                        data={"app": name, "active": len(active), "desired": app.desired_replicas},
                    )
                    new_name = await manager._spawn_replica(app)
                    manager._save()
                    if not await manager._wait_replica_healthy(new_name, mark_healthy=False):
                        if client is not None:
                            await asyncio.to_thread(remove_container_safe, client, new_name)
                        manager.node_getter().pop(new_name, None)
                        await asyncio.to_thread(manager._sync_app_nginx, name)
                        break
                    await asyncio.to_thread(manager._sync_app_nginx, name, [new_name])
                    new_node = manager.node_getter().get(new_name)
                    zone = getattr(new_node, "zone", "zone-a")
                    manager.event_adder(
                        event_type="app_healed",
                        node=new_name,
                        message=f"App {name} healed with replacement replica {new_name} in {zone}",
                        severity="info",
                        data={"app": name, "new_replica": new_name, "zone": zone},
                    )
                    _mark_replica_healthy(manager, new_name)
                    active = manager._app_nodes(name, active_only=True)
