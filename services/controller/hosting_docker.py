"""Docker SDK helpers for hosted static/container apps (P31)."""

from __future__ import annotations

import io
import logging
import os
from typing import Any, Optional

logger = logging.getLogger("controller.hosting_docker")

_DEFAULT_EDGE_NETWORK = "sentinel-net"


def resolve_edge_network(
    docker_client: Any,
    explicit_network: Optional[str] = None,
    gateway_container: str = "sentinel-gateway",
) -> str:
    """Resolve the Docker network shared with sentinel-gateway."""
    if explicit_network:
        return explicit_network
    for env_key in ("EDGE_NETWORK_NAME", "NETWORK_NAME"):
        val = os.getenv(env_key, "").strip()
        if val:
            return val
    if docker_client is not None:
        try:
            gw = docker_client.containers.get(gateway_container)
            nets = list(((getattr(gw, "attrs", None) or {}).get("NetworkSettings") or {}).get("Networks", {}).keys())
            if "sentinel_edge" in nets:
                return "sentinel_edge"
            if "sentinel-net" in nets:
                return "sentinel-net"
            if nets:
                return str(nets[0])
        except Exception:
            pass
    return _DEFAULT_EDGE_NETWORK


def build_app_image(docker_client: Any, image_tag: str, tar_stream: io.BytesIO) -> str:
    """Build a Docker image from an in-memory tar build context."""
    try:
        _, logs = docker_client.images.build(
            fileobj=tar_stream,
            custom_context=True,
            tag=image_tag,
            rm=True,
            forcerm=True,
            pull=False,
        )
        for entry in logs or []:
            if isinstance(entry, dict) and entry.get("error"):
                raise RuntimeError(str(entry["error"]))
        return image_tag
    except Exception as exc:
        logger.error("Failed to build app image %s: %s", image_tag, exc)
        raise RuntimeError(f"Docker image build failed for '{image_tag}': {exc}") from exc


def ensure_image_available(docker_client: Any, image_name: str) -> None:
    """Ensure an allowlisted image exists locally, pulling only if absent."""
    try:
        docker_client.images.get(image_name)
        return
    except Exception:
        pass
    try:
        docker_client.images.pull(image_name)
    except Exception as exc:
        raise RuntimeError(f"Failed to pull image '{image_name}': {exc}") from exc


def remove_container_safe(docker_client: Any, container_name: str) -> bool:
    """Stop and remove a container by name if it exists."""
    if docker_client is None:
        return False
    try:
        container = docker_client.containers.get(container_name)
    except Exception:
        return False
    try:
        container.stop(timeout=1)
    except Exception:
        pass
    try:
        container.remove(force=True)
        return True
    except Exception as exc:
        logger.warning("Failed to remove container %s: %s", container_name, exc)
        return False


def stop_container_safe(docker_client: Any, container_name: str) -> bool:
    """Stop a container by name without removing it (used for failure-detector simulation)."""
    if docker_client is None:
        return False
    container = docker_client.containers.get(container_name)
    container.stop(timeout=1)
    return True


def remove_app_image(docker_client: Any, image_tag: str) -> None:
    """Remove a custom-built app image if present."""
    if docker_client is None or not image_tag:
        return
    try:
        docker_client.images.remove(image=image_tag, force=True)
    except Exception as exc:
        logger.debug("Could not remove image %s: %s", image_tag, exc)


def start_app_replica(
    docker_client: Any,
    *,
    container_name: str,
    app_name: str,
    zone: str,
    image: str,
    edge_network: str,
    cpu_limit: float = 0.25,
    mem_limit_mb: int = 64,
    app_port: int = 80,
) -> dict[str, Any]:
    """Start one isolated hosted-app container on the edge network."""
    if docker_client is None:
        raise RuntimeError("Docker client unavailable")

    remove_container_safe(docker_client, container_name)

    nano_cpus = max(50_000_000, int(round(float(cpu_limit) * 1_000_000_000)))
    mem_limit = f"{max(32, int(mem_limit_mb))}m"
    resolved_port = int(app_port or 80)

    docker_client.containers.run(
        image=image,
        name=container_name,
        hostname=container_name,
        detach=True,
        network=edge_network,
        nano_cpus=nano_cpus,
        mem_limit=mem_limit,
        privileged=False,
        labels={
            "sentinel.managed": "true",
            "sentinel.role": "app",
            "sentinel.app": app_name,
            "sentinel.zone": zone,
            "sentinel.app_port": str(resolved_port),
        },
    )

    return {
        "name": container_name,
        "app": app_name,
        "zone": zone,
        "image": image,
        "network": edge_network,
        "nano_cpus": nano_cpus,
        "mem_limit": mem_limit,
        "port": resolved_port,
    }


def reload_gateway_nginx(
    docker_client: Any,
    gateway_container: str = "sentinel-gateway",
) -> bool:
    """Validate and reload Nginx inside the gateway container."""
    if docker_client is None:
        logger.warning("Docker client unavailable; skipping nginx reload")
        return False
    try:
        gw = docker_client.containers.get(gateway_container)
        test_res = gw.exec_run("nginx -t")
        if getattr(test_res, "exit_code", 1) != 0:
            out = getattr(test_res, "output", b"")
            msg = out.decode("utf-8", errors="replace") if isinstance(out, (bytes, bytearray)) else str(out)
            logger.error("nginx -t failed: %s", msg)
            return False
        reload_res = gw.exec_run("nginx -s reload")
        exit_code = getattr(reload_res, "exit_code", 1)
        logger.info("Nginx reload executed: exit_code=%s", exit_code)
        return exit_code == 0
    except Exception as exc:
        logger.error("Failed to reload nginx: %s", exc)
        return False
