"""One-click static & container website hosting manager for Sentinel Controller (P31)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Awaitable, Callable, Dict, Optional

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_hosting_config  # noqa: E402

try:
    from app.scheduler.placement import choose_zone
except ImportError:
    from scheduler.placement import choose_zone

from hosting_docker import (
    build_app_image,
    ensure_image_available,
    reload_gateway_nginx,
    remove_app_image,
    remove_container_safe,
    resolve_edge_network,
    start_app_replica,
)
from hosting_nginx import remove_app_nginx_conf, wait_for_gateway_route, write_app_nginx_conf
from hosting_recovery import (
    delete_hosted_app,
    kill_hosted_replica,
    reconcile_hosted_apps,
    recover_failed_app_replica,
    scale_hosted_app,
    startup_sync_apps,
)
from hosting_store import (
    HostedApp,
    parse_replica_count,
    replica_sort_key,
    resolve_apps_store_path,
    save_apps_store,
    serialize_app,
)
from hosting_utils import (
    HostingError,
    build_nginx_context_tar,
    validate_and_extract_static_zip,
    validate_app_name,
)

logger = logging.getLogger("controller.hosting")


class HostingManager:
    """Manages hosted web apps, zone-spread replicas, Nginx routing, and self-healing."""

    def __init__(
        self,
        *,
        node_getter: Callable[[], Dict[str, Any]],
        node_factory: Callable[..., Any],
        node_notifier: Callable[[Any], None],
        event_adder: Callable[..., Any],
        docker_client_getter: Callable[[], Any],
        health_checker: Callable[[str], Awaitable[tuple[bool, bool, float]]],
        apps_store_path: Optional[str | Path] = None,
        apps_conf_dir: Optional[str | Path] = None,
        config_path: Optional[str | Path] = None,
        edge_network_override: Optional[str] = None,
        gateway_container: str = "sentinel-gateway",
        gateway_probe: Optional[Callable[[str], Awaitable[bool]]] = None,
        health_timeout_s: float = 15.0,
    ) -> None:
        self.node_getter = node_getter
        self.node_factory = node_factory
        self.node_notifier = node_notifier
        self.event_adder = event_adder
        self.docker_client_getter = docker_client_getter
        self.health_checker = health_checker
        self.apps_store_path = resolve_apps_store_path(apps_store_path)
        self.apps_conf_dir = apps_conf_dir
        self.config_path = config_path
        self.edge_network_override = edge_network_override
        self.gateway_container = gateway_container
        self.gateway_probe = gateway_probe
        self.health_timeout_s = health_timeout_s
        self._apps: dict[str, HostedApp] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def _get_lock(self, name: str) -> asyncio.Lock:
        return self._locks.setdefault(name, asyncio.Lock())

    def is_app_locked(self, app_name: Optional[str]) -> bool:
        """Return True while a lifecycle operation holds the lock for app_name."""
        if not app_name:
            return False
        lock = self._locks.get(app_name)
        return lock.locked() if lock is not None else False

    def _cfg(self) -> dict[str, Any]:
        return get_hosting_config(self.config_path)

    def _save(self) -> None:
        save_apps_store(self.apps_store_path, self._apps)

    def _app_nodes(self, name: str, *, active_only: bool = False) -> list[Any]:
        out = [
            n
            for n in list(self.node_getter().values())
            if getattr(n, "role", "") == "app"
            and (getattr(n, "app_name", None) == name or n.name.startswith(f"app-{name}-"))
            and (not active_only or n.state in ("healthy", "starting", "suspect"))
        ]
        return sorted(out, key=replica_sort_key)

    def list_apps(self) -> list[dict[str, Any]]:
        return [serialize_app(app, self._app_nodes(app.name)) for app in self._apps.values()]

    def get_app(self, name: str) -> dict[str, Any]:
        app = self._apps.get(name)
        if app is None:
            raise HostingError(404, f"App '{name}' not found")
        return serialize_app(app, self._app_nodes(app.name))

    def _sync_app_nginx(self, name: str, include_nodes: Optional[list[str]] = None) -> bool:
        nodes = self._app_nodes(name)
        include_set = set(include_nodes or [])
        healthy = [n.name for n in nodes if n.state == "healthy" or n.name in include_set]
        candidates = healthy or [n.name for n in nodes if n.state in ("starting", "suspect")]
        if not candidates:
            remove_app_nginx_conf(name, apps_dir=self.apps_conf_dir)
        else:
            write_app_nginx_conf(name, candidates, apps_dir=self.apps_conf_dir)
        return reload_gateway_nginx(self.docker_client_getter(), self.gateway_container)

    async def _wait_for_gateway_route(self, name: str) -> None:
        await wait_for_gateway_route(
            name,
            self.gateway_container,
            self.docker_client_getter(),
            gateway_probe=self.gateway_probe,
        )

    async def _wait_replica_healthy(self, replica_name: str, *, mark_healthy: bool = True) -> bool:
        deadline = time.time() + self.health_timeout_s
        while time.time() < deadline:
            ok, ready, lat = await self.health_checker(replica_name)
            node = self.node_getter().get(replica_name)
            if node is None:
                return False
            if ok and ready:
                node.last_latency_ms = round(lat, 2)
                if mark_healthy:
                    node.state = "healthy"
                    node.consecutive_failures = 0
                    node.first_failure_time = None
                    self.node_notifier(node)
                return True
            await asyncio.sleep(0.25)
        return False

    async def _spawn_replica(self, app: HostedApp) -> str:
        client = self.docker_client_getter()
        if client is None:
            raise HostingError(500, "Docker client unavailable")
        cfg = self._cfg()
        active = self._app_nodes(app.name, active_only=True)
        chosen_zone = choose_zone("spread", active, max_nodes_per_zone=max(6, cfg["max_replicas"]))
        idx = app.next_index
        app.next_index += 1
        cname = f"app-{app.name}-{idx}"
        edge_net = resolve_edge_network(client, self.edge_network_override, self.gateway_container)
        await asyncio.to_thread(
            start_app_replica,
            client,
            container_name=cname,
            app_name=app.name,
            zone=chosen_zone,
            image=app.image,
            edge_network=edge_net,
            cpu_limit=cfg["app_cpu"],
            mem_limit_mb=cfg["app_mem_mb"],
        )
        node = self.node_factory(name=cname, zone=chosen_zone, state="starting", role="app", app_name=app.name)
        self.node_getter()[cname] = node
        self.node_notifier(node)
        return cname

    def startup_sync(self) -> None:
        startup_sync_apps(self)

    async def _prepare_image(
        self, clean_name: str, zip_bytes: Optional[bytes], image: Optional[str], cfg: dict[str, Any], client: Any
    ) -> tuple[str, str]:
        if image is not None and not isinstance(image, str):
            raise HostingError(400, "image must be a string")
        clean_image = (image or "").strip() or None
        has_zip = zip_bytes is not None
        if has_zip == bool(clean_image):
            raise HostingError(400, "Provide exactly one source: static zip upload or allowlisted image")
        if has_zip:
            assert zip_bytes is not None
            files = validate_and_extract_static_zip(zip_bytes, max_zip_mb=cfg["max_zip_mb"])
            tar_buf = build_nginx_context_tar(files)
            tag = f"sentinel-app-{clean_name}"
            try:
                await asyncio.to_thread(build_app_image, client, tag, tar_buf)
            except RuntimeError as exc:
                raise HostingError(500, str(exc)) from exc
            return "zip", tag
        assert clean_image is not None
        if clean_image not in cfg["allowed_images"]:
            raise HostingError(400, f"Image '{clean_image}' is not allowed. Allowed: {', '.join(cfg['allowed_images'])}")
        try:
            await asyncio.to_thread(ensure_image_available, client, clean_image)
        except RuntimeError as exc:
            raise HostingError(500, str(exc)) from exc
        return "image", clean_image

    async def deploy_app(
        self, *, name: Optional[str], replicas: Any = None, zip_bytes: Optional[bytes] = None, image: Optional[str] = None
    ) -> dict[str, Any]:
        clean_name = validate_app_name(name)
        cfg = self._cfg()
        if clean_name in self._apps:
            raise HostingError(409, f"App '{clean_name}' already exists")
        if len(self._apps) >= cfg["max_apps"]:
            raise HostingError(400, f"Maximum of {cfg['max_apps']} hosted apps reached")
        target_replicas = parse_replica_count(replicas, cfg["default_replicas"], cfg["max_replicas"])
        client = self.docker_client_getter()
        if client is None:
            raise HostingError(500, "Docker client unavailable")

        source, resolved_image = await self._prepare_image(clean_name, zip_bytes, image, cfg, client)
        app = HostedApp(clean_name, target_replicas, source, resolved_image, datetime.now(timezone.utc).isoformat(), 1)
        created_names: list[str] = []
        async with self._get_lock(clean_name):
            if clean_name in self._apps:
                raise HostingError(409, f"App '{clean_name}' already exists")
            if len(self._apps) >= cfg["max_apps"]:
                raise HostingError(400, f"Maximum of {cfg['max_apps']} hosted apps reached")
            try:
                for _ in range(target_replicas):
                    created_names.append(await self._spawn_replica(app))
                if not all(await asyncio.gather(*(self._wait_replica_healthy(c) for c in created_names))):
                    raise HostingError(500, f"App '{clean_name}' replicas failed health checks")
                self._apps[clean_name] = app
                self._save()
                await asyncio.to_thread(self._sync_app_nginx, clean_name)
                await self._wait_for_gateway_route(clean_name)
            except Exception:
                self._apps.pop(clean_name, None)
                remove_app_nginx_conf(clean_name, apps_dir=self.apps_conf_dir)
                for cname in created_names:
                    await asyncio.to_thread(remove_container_safe, client, cname)
                    self.node_getter().pop(cname, None)
                if source == "zip":
                    await asyncio.to_thread(remove_app_image, client, resolved_image)
                raise

        payload = serialize_app(app, self._app_nodes(clean_name))
        self.event_adder(
            event_type="app_deployed",
            node=clean_name,
            message=f"App {clean_name} deployed with {target_replicas} replicas ({source})",
            severity="info",
            data={"app": clean_name, "replicas": target_replicas, "source": source, "image": resolved_image, "url": payload["url"]},
        )
        return payload

    async def delete_app(self, name: str) -> dict[str, Any]:
        return await delete_hosted_app(self, name)

    async def kill_replica(self, name: str, replica: Optional[str] = None) -> dict[str, Any]:
        return await kill_hosted_replica(self, name, replica=replica)

    async def scale_app(self, name: str, replicas: int) -> dict[str, Any]:
        return await scale_hosted_app(self, name, replicas)

    async def recover_failed_replica(self, failed_node_name: str) -> bool:
        return await recover_failed_app_replica(self, failed_node_name)

    async def reconcile_apps(self) -> None:
        await reconcile_hosted_apps(self)
