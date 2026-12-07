"""Release rollback, autoscale toggle, and CPU autoscaling for hosted apps (P39)."""

from __future__ import annotations

from datetime import datetime, timezone
import asyncio
import time
from typing import Any, Callable, Optional

from hosting_detect import FULLSTACK_STACKS, normalize_deploy_type
from hosting_docker import remove_app_image, remove_container_safe
from hosting_nginx import remove_app_nginx_conf
from hosting_recovery import _mark_replica_healthy, scale_hosted_app
from hosting_store import HostedApp, parse_replica_count, save_apps_store, serialize_app
from hosting_utils import HostingError, validate_app_name, zip_sample_site


async def deploy_hosted_app(
    manager: Any,
    *,
    name: Optional[str],
    replicas: Any = None,
    zip_bytes: Optional[bytes] = None,
    image: Optional[str] = None,
    sample: Optional[str] = None,
    autoscale: bool = False,
    deploy_type: Optional[str] = None,
) -> dict[str, Any]:
    """Validate source, build/pull image, start replicas, configure Nginx, and record release v1."""
    clean_name = validate_app_name(name)
    clean_type = normalize_deploy_type(deploy_type)
    cfg = manager._cfg()
    if clean_name in manager._apps:
        raise HostingError(409, f"App '{clean_name}' already exists")
    if len(manager._apps) >= cfg["max_apps"]:
        raise HostingError(400, f"Maximum of {cfg['max_apps']} hosted apps reached")
    if clean_type == "static":
        parsed_replicas = parse_replica_count(replicas, cfg["default_replicas"], cfg["max_replicas"])
    else:
        parsed_replicas = cfg["default_replicas"]
    client = manager.docker_client_getter()
    if client is None:
        raise HostingError(500, "Docker client unavailable")

    clean_sample: Optional[str] = None
    if sample is not None and str(sample).strip():
        if clean_type == "auto_detect":
            raise HostingError(400, "type='auto_detect' requires a project zip upload")
        if zip_bytes is not None or (image and str(image).strip()):
            raise HostingError(400, "Provide exactly one source: sample site, zip upload, or image")
        clean_sample = str(sample).strip().lower()
        zip_bytes = zip_sample_site(clean_sample)

    if clean_type == "auto_detect" and (zip_bytes is None or (image and str(image).strip())):
        raise HostingError(400, "type='auto_detect' requires a project zip upload")

    source, resolved_image, stack, port = await manager._prepare_image(
        clean_name, zip_bytes, image, cfg, client, deploy_type=clean_type
    )
    is_fullstack = stack in FULLSTACK_STACKS
    if is_fullstack:
        target_replicas = int(cfg.get("fullstack_replicas", 1))
        effective_autoscale = False
        mem_limit_mb = int(cfg.get("fullstack_mem_mb", 512))
        cpu_limit = float(cfg.get("fullstack_cpu", 0.5))
    else:
        target_replicas = (
            parse_replica_count(replicas, cfg["default_replicas"], cfg["max_replicas"])
            if clean_type == "auto_detect"
            else parsed_replicas
        )
        effective_autoscale = bool(autoscale)
        mem_limit_mb = int(cfg["app_mem_mb"])
        cpu_limit = float(cfg["app_cpu"])

    app = HostedApp(
        clean_name, target_replicas, source, resolved_image,
        datetime.now(timezone.utc).isoformat(), 1, effective_autoscale, 1, clean_sample,
        stack=stack, port=port, mem_limit_mb=mem_limit_mb, cpu_limit=cpu_limit, deploy_type=clean_type,
    )
    created_names: list[str] = []
    async with manager._get_lock(clean_name):
        if clean_name in manager._apps:
            raise HostingError(409, f"App '{clean_name}' already exists")
        if len(manager._apps) >= cfg["max_apps"]:
            raise HostingError(400, f"Maximum of {cfg['max_apps']} hosted apps reached")
        manager._app_ports[clean_name] = port
        try:
            for _ in range(target_replicas):
                created_names.append(await manager._spawn_replica(app))
            if not all(await asyncio.gather(*(manager._wait_replica_healthy(c) for c in created_names))):
                raise HostingError(500, f"App '{clean_name}' replicas failed health checks")
            manager._apps[clean_name] = app
            manager._save()
            await asyncio.to_thread(manager._sync_app_nginx, clean_name)
            await manager._wait_for_gateway_route(clean_name)
        except Exception:
            manager._apps.pop(clean_name, None)
            manager._app_ports.pop(clean_name, None)
            remove_app_nginx_conf(clean_name, apps_dir=manager.apps_conf_dir)
            for cname in created_names:
                await asyncio.to_thread(remove_container_safe, client, cname)
                manager.node_getter().pop(cname, None)
            if source == "zip":
                await asyncio.to_thread(remove_app_image, client, resolved_image)
            raise

    payload = serialize_app(app, manager._app_nodes(clean_name))
    source_label = clean_sample or (f"{clean_type}:{stack}" if clean_type == "auto_detect" else source)
    manager.release_store.record_release(
        app_name=clean_name, version=app.version, action="deploy",
        source="sample" if clean_sample else source, image=resolved_image,
        replicas=target_replicas, sample=clean_sample, zip_bytes=zip_bytes,
        note=f"Initial deploy ({source_label})",
        stack=stack, port=port, deploy_type=clean_type,
    )
    manager.event_adder(
        event_type="app_deployed",
        node=clean_name,
        message=f"App {clean_name} deployed with {target_replicas} replica(s) ({source_label})",
        severity="info",
        data={
            "app": clean_name, "replicas": target_replicas, "source": source,
            "stack": stack, "port": port, "mem_limit_mb": mem_limit_mb,
            "cpu_limit": cpu_limit, "sample": clean_sample,
            "image": resolved_image, "url": payload["url"],
        },
    )
    return payload


async def scale_hosted_app_and_record(manager: Any, name: str, replicas: int) -> dict[str, Any]:
    """Scale hosted app replicas and record a versioned release entry."""
    prev_rep = manager._apps[name].desired_replicas if name in manager._apps else None
    res = await scale_hosted_app(manager, name, replicas)
    app = manager._apps.get(name)
    if app is not None and prev_rep != app.desired_replicas:
        app.version += 1
        manager._save()
        last_snap = manager.release_store.get_rollback_target(name, version=app.version - 1)
        manager.release_store.record_release(
            app_name=name,
            version=app.version,
            action="scale",
            source="sample" if app.sample else app.source,
            image=app.image,
            replicas=app.desired_replicas,
            sample=app.sample,
            snapshot_path=last_snap.snapshot_path if last_snap else None,
            note=f"Scaled {prev_rep} -> {app.desired_replicas} replicas",
            stack=getattr(app, "stack", "static"),
            port=getattr(app, "port", 80),
            deploy_type=getattr(app, "deploy_type", "static"),
        )
        res["version"] = app.version
    return res


async def set_hosted_app_autoscale(manager: Any, name: str, enabled: bool) -> dict[str, Any]:
    """Toggle per-app autoscaling and persist the updated HostedApp record."""
    async with manager._get_lock(name):
        app = manager._apps.get(name)
        if app is None:
            raise HostingError(404, f"App '{name}' not found")
        if enabled and getattr(app, "stack", "static") in FULLSTACK_STACKS:
            raise HostingError(400, "Full-stack apps are limited to 1 replica and cannot autoscale")
        app.autoscale = bool(enabled)
        manager._save()
        last_snap = manager.release_store.get_rollback_target(app.name, version=app.version)
        manager.release_store.record_release(
            app_name=app.name,
            version=app.version,
            action="autoscale",
            source="sample" if app.sample else app.source,
            image=app.image,
            replicas=app.desired_replicas,
            sample=app.sample,
            snapshot_path=last_snap.snapshot_path if last_snap else None,
            note=f"Autoscale {'enabled' if app.autoscale else 'disabled'}",
            stack=getattr(app, "stack", "static"),
            port=getattr(app, "port", 80),
            deploy_type=getattr(app, "deploy_type", "static"),
        )
        manager.event_adder(
            event_type="app_autoscale_updated",
            node=name,
            message=f"App {name} autoscale {'enabled' if app.autoscale else 'disabled'}",
            severity="info",
            data={"app": name, "autoscale": app.autoscale},
        )
        return serialize_app(app, manager._app_nodes(name))


async def rollback_hosted_app(
    manager: Any,
    name: str,
    *,
    release_id: Optional[str] = None,
    version: Optional[int] = None,
) -> dict[str, Any]:
    """Roll back a hosted app to a previous release snapshot & replica count."""
    async with manager._get_lock(name):
        app = manager._apps.get(name)
        if app is None:
            raise HostingError(404, f"App '{name}' not found")
        target = manager.release_store.get_rollback_target(
            name,
            release_id=release_id,
            version=version,
            current_version=app.version,
        )
        if target is None:
            raise HostingError(400, f"No previous release available to roll back for '{name}'")

        client = manager.docker_client_getter()
        if client is None:
            raise HostingError(500, "Docker client unavailable")
        cfg = manager._cfg()

        snap_bytes = manager.release_store.load_snapshot(target.snapshot_path)
        if snap_bytes is None and target.sample:
            snap_bytes = zip_sample_site(target.sample)

        target_type = getattr(target, "deploy_type", "static")
        if snap_bytes is not None:
            source, resolved_image, stack, port = await manager._prepare_image(
                name, snap_bytes, None, cfg, client, deploy_type=target_type
            )
        else:
            source, resolved_image, stack, port = await manager._prepare_image(
                name, None, target.image, cfg, client, deploy_type="static"
            )

        old_nodes = manager._app_nodes(name, active_only=True)
        prev_state = (
            app.version, app.source, app.image, app.sample, app.desired_replicas,
            app.stack, app.port, app.mem_limit_mb, app.cpu_limit, app.deploy_type,
        )
        is_fullstack = stack in FULLSTACK_STACKS
        app.version += 1
        app.source = source
        app.image = resolved_image
        app.sample = target.sample
        app.stack = stack
        app.port = port
        app.deploy_type = target_type if snap_bytes is not None else "static"
        if is_fullstack:
            app.desired_replicas = int(cfg.get("fullstack_replicas", 1))
            app.autoscale = False
            app.mem_limit_mb = int(cfg.get("fullstack_mem_mb", 512))
            app.cpu_limit = float(cfg.get("fullstack_cpu", 0.5))
        else:
            app.desired_replicas = max(1, min(int(cfg["max_replicas"]), int(target.replicas)))
            app.mem_limit_mb = int(cfg["app_mem_mb"])
            app.cpu_limit = float(cfg["app_cpu"])
        manager._app_ports[name] = port

        created = [await manager._spawn_replica(app) for _ in range(app.desired_replicas)]
        results = await asyncio.gather(*(manager._wait_replica_healthy(c, mark_healthy=False) for c in created))
        if not all(results):
            (
                app.version, app.source, app.image, app.sample, app.desired_replicas,
                app.stack, app.port, app.mem_limit_mb, app.cpu_limit, app.deploy_type,
            ) = prev_state
            manager._app_ports[name] = app.port
            for c in created:
                await asyncio.to_thread(remove_container_safe, client, c)
                manager.node_getter().pop(c, None)
            raise HostingError(500, f"Rollback failed health check for '{name}'")

        await asyncio.to_thread(manager._sync_app_nginx, name, created)
        for c in created:
            _mark_replica_healthy(manager, c)
        for old in old_nodes:
            await asyncio.to_thread(remove_container_safe, client, old.name)
            manager.node_getter().pop(old.name, None)
            manager.node_notifier(
                manager.node_factory(name=old.name, zone=old.zone, state="removed", role="app", app_name=name)
            )
        await asyncio.to_thread(manager._sync_app_nginx, name)
        save_apps_store(manager.apps_store_path, manager._apps)

        manager.release_store.record_release(
            app_name=app.name,
            version=app.version,
            action="rollback",
            source="sample" if app.sample else app.source,
            image=app.image,
            replicas=app.desired_replicas,
            sample=app.sample,
            zip_bytes=None if target.snapshot_path else snap_bytes,
            snapshot_path=target.snapshot_path,
            note=f"Rolled back to v{target.version}",
            stack=app.stack,
            port=app.port,
            deploy_type=app.deploy_type,
        )
        manager.event_adder(
            event_type="app_rolled_back",
            node=name,
            message=f"App {name} rolled back to v{target.version} (now v{app.version}, {app.desired_replicas} replicas)",
            severity="info",
            data={"app": name, "target_version": target.version, "version": app.version, "replicas": app.desired_replicas},
        )
        payload = serialize_app(app, manager._app_nodes(name))
        payload["rolled_back_to_version"] = target.version
        return payload


async def evaluate_apps_autoscale(
    manager: Any,
    stats_getter: Callable[[str], Optional[dict[str, Any]]],
    *,
    last_scaled: dict[str, float],
    cooldown_s: float = 20.0,
) -> None:
    """Scale hosted apps with autoscale=True when average container CPU crosses thresholds."""
    now = time.time()
    cfg = manager._cfg()
    max_rep = int(cfg.get("max_replicas", 6))
    for name, app in list(manager._apps.items()):
        if not getattr(app, "autoscale", False) or getattr(app, "stack", "static") in FULLSTACK_STACKS or manager.is_app_locked(name):
            continue
        if (now - last_scaled.get(name, 0.0)) < cooldown_s:
            continue
        healthy = [n for n in manager._app_nodes(name) if n.state == "healthy"]
        if not healthy:
            continue
        cpus = [
            float(st["cpu_percent"])
            for n in healthy
            for st in [stats_getter(n.name)]
            if st and st.get("cpu_percent") is not None
        ]
        if not cpus:
            continue
        avg_cpu = sum(cpus) / len(cpus)
        if avg_cpu > 70.0 and app.desired_replicas < max_rep:
            last_scaled[name] = now
            await manager.scale_app(name, app.desired_replicas + 1)
        elif avg_cpu < 20.0 and app.desired_replicas > 1 and len(healthy) > 1:
            last_scaled[name] = now
            await manager.scale_app(name, app.desired_replicas - 1)
