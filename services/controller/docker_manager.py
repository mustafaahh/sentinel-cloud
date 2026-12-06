"""Docker lifecycle helpers for Sentinel Cloud Controller (P19).

Provides ``start_storage(name, zone)`` to restart a storage node container
with the exact same name and named Docker volume so its data survives.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
import re
import sys
from typing import Any, Optional

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_cluster_config  # noqa: E402

logger = logging.getLogger("docker_manager")

_DEFAULT_API_IMAGE = "sentinel-cloud-api:latest"
_DEFAULT_EDGE_NETWORK = "sentinel-net"
_DEFAULT_STORAGE_IMAGE = "sentinel-cloud-storage:latest"
_DEFAULT_CHUNK_IMAGE = "sentinel-cloud-fs-chunk:latest"
_DEFAULT_DATA_NETWORK = "sentinel_data"
_DEFAULT_STORAGE_NODES = "storage-1,storage-2,storage-3"
_DEFAULT_FS_MASTER_URL = "http://fs-master:7100"
_DEFAULT_DATA_DIR = "/data"
_DEFAULT_PROJECT = "sentinel-cloud"

_default_client: Optional[Any] = None


def set_docker_client(client: Optional[Any]) -> None:
    """Register the module-level Docker client used when none is passed explicitly."""
    global _default_client
    _default_client = client


def _resolve_project_name(client: Any, container: Optional[Any] = None) -> str:
    """Determine Compose project prefix for named storage volumes."""
    env_proj = os.environ.get("COMPOSE_PROJECT_NAME", "").strip()
    if env_proj:
        return env_proj
    if container is not None:
        labels = getattr(container, "labels", None) or {}
        if labels.get("com.docker.compose.project"):
            return str(labels["com.docker.compose.project"])
    try:
        ctrl = client.containers.get(os.environ.get("CONTROLLER_CONTAINER", "controller"))
        ctrl_labels = getattr(ctrl, "labels", None) or {}
        if ctrl_labels.get("com.docker.compose.project"):
            return str(ctrl_labels["com.docker.compose.project"])
    except Exception:
        pass
    return _DEFAULT_PROJECT


def _extract_container_metadata(
    container: Any, data_dir: str
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Return (volume_name, image_name, storage_nodes_env) from an existing container."""
    vol_name: Optional[str] = None
    image_name: Optional[str] = None
    storage_nodes: Optional[str] = None

    attrs = getattr(container, "attrs", None) or {}
    mounts = attrs.get("Mounts") or []
    for mount in mounts:
        if mount.get("Destination") == data_dir and mount.get("Type") == "volume":
            if mount.get("Name"):
                vol_name = str(mount["Name"])
                break

    config = attrs.get("Config") or {}
    if config.get("Image"):
        image_name = str(config["Image"])
    else:
        img = getattr(container, "image", None)
        tags = getattr(img, "tags", None) if img else None
        if tags:
            image_name = str(tags[0])

    for entry in config.get("Env") or []:
        if isinstance(entry, str) and entry.startswith("STORAGE_NODES="):
            storage_nodes = entry.split("=", 1)[1]
            break

    return vol_name, image_name, storage_nodes


def _resolve_volume_name(
    client: Any, name: str, project: str, explicit_volume: Optional[str] = None
) -> str:
    """Find existing Docker volume for ``name`` or compute its deterministic name."""
    if explicit_volume:
        return explicit_volume

    preferred = f"{project}_{name}-data"
    bare = f"{name}-data"
    try:
        volumes = client.volumes.list()
        vol_names = [getattr(v, "name", "") for v in volumes]
        if preferred in vol_names:
            return preferred
        for vn in vol_names:
            if vn.endswith(f"_{bare}") or vn == bare:
                return vn
    except Exception:
        pass

    return preferred if project else bare


def start_storage(
    name: str,
    zone: str,
    docker_client: Optional[Any] = None,
    data_network: Optional[str] = None,
    image: Optional[str] = None,
    storage_nodes: Optional[str] = None,
    volume_name: Optional[str] = None,
) -> dict[str, str]:
    """Restart storage container ``name`` with the same name and named volume.

    Extracts the existing ``/data`` volume from any prior container before
    removing it so persisted SQLite state survives container recreation.
    """
    client = docker_client if docker_client is not None else _default_client
    if client is None:
        raise RuntimeError("Docker client unavailable")

    data_dir = os.environ.get("STORAGE_DATA_DIR", _DEFAULT_DATA_DIR)
    existing_container: Optional[Any] = None
    extracted_vol: Optional[str] = None
    extracted_img: Optional[str] = None
    extracted_nodes: Optional[str] = None

    try:
        existing_container = client.containers.get(name)
        extracted_vol, extracted_img, extracted_nodes = _extract_container_metadata(
            existing_container, data_dir
        )
    except Exception:
        existing_container = None

    project = _resolve_project_name(client, existing_container)
    resolved_vol = _resolve_volume_name(
        client, name, project, explicit_volume=volume_name or extracted_vol
    )
    resolved_img = image or extracted_img or os.environ.get("STORAGE_IMAGE", _DEFAULT_STORAGE_IMAGE)
    resolved_net = data_network or os.environ.get("DATA_NETWORK_NAME", _DEFAULT_DATA_NETWORK)
    resolved_nodes = storage_nodes or extracted_nodes or os.environ.get(
        "STORAGE_NODES", _DEFAULT_STORAGE_NODES
    )

    if existing_container is not None:
        try:
            existing_container.stop(timeout=2)
        except Exception:
            pass
        try:
            existing_container.remove(force=True)
        except Exception as exc:
            logger.warning("Error removing old storage container %s: %s", name, exc)

    logger.info(
        "Starting storage container %s (zone=%s, volume=%s, image=%s, network=%s)",
        name,
        zone,
        resolved_vol,
        resolved_img,
        resolved_net,
    )

    storage_env = {
        "NODE_NAME": name,
        "ZONE": zone,
        "DATA_DIR": data_dir,
        "STORAGE_NODES": resolved_nodes,
    }
    if os.environ.get("JWT_SECRET", "").strip():
        storage_env["JWT_SECRET"] = os.environ["JWT_SECRET"].strip()

    client.containers.run(
        image=resolved_img,
        name=name,
        hostname=name,
        detach=True,
        network=resolved_net,
        mem_limit="128m",
        environment=storage_env,
        labels={
            "sentinel.managed": "true",
            "sentinel.role": "storage",
            "sentinel.zone": zone,
            "com.docker.compose.project": project,
            "com.docker.compose.service": name,
        },
        volumes={resolved_vol: {"bind": data_dir, "mode": "rw"}},
    )

    return {
        "name": name,
        "zone": zone,
        "volume": resolved_vol,
        "network": resolved_net,
        "image": resolved_img,
    }


def _extract_chunk_metadata(
    container: Any, data_dir: str
) -> tuple[Optional[str], Optional[str], Optional[str], Optional[int]]:
    """Return (volume_name, image_name, fs_master_url, host_port) from an existing chunk container."""
    vol_name, image_name, _ = _extract_container_metadata(container, data_dir)
    fs_master_url: Optional[str] = None
    host_port: Optional[int] = None

    attrs = getattr(container, "attrs", None) or {}
    config = attrs.get("Config") or {}
    for entry in config.get("Env") or []:
        if isinstance(entry, str) and entry.startswith("FS_MASTER_URL="):
            fs_master_url = entry.split("=", 1)[1]
            break

    bindings = (attrs.get("HostConfig") or {}).get("PortBindings") or {}
    for b in bindings.get("7200/tcp") or []:
        hp = b.get("HostPort")
        if hp and str(hp).isdigit():
            host_port = int(hp)
            break

    return vol_name, image_name, fs_master_url, host_port


def start_chunk(
    name: str,
    zone: str,
    docker_client: Optional[Any] = None,
    data_network: Optional[str] = None,
    image: Optional[str] = None,
    fs_master_url: Optional[str] = None,
    volume_name: Optional[str] = None,
    host_port: Optional[int] = None,
) -> dict[str, Any]:
    """Restart chunk container ``name`` with the same name, port binding, and named volume."""
    client = docker_client if docker_client is not None else _default_client
    if client is None:
        raise RuntimeError("Docker client unavailable")

    data_dir = os.environ.get("CHUNK_DATA_DIR", _DEFAULT_DATA_DIR)
    existing_container: Optional[Any] = None
    extracted_vol: Optional[str] = None
    extracted_img: Optional[str] = None
    extracted_master: Optional[str] = None
    extracted_port: Optional[int] = None

    try:
        existing_container = client.containers.get(name)
        extracted_vol, extracted_img, extracted_master, extracted_port = _extract_chunk_metadata(
            existing_container, data_dir
        )
    except Exception:
        existing_container = None

    project = _resolve_project_name(client, existing_container)
    resolved_vol = _resolve_volume_name(
        client, name, project, explicit_volume=volume_name or extracted_vol
    )
    resolved_img = image or extracted_img or os.environ.get("CHUNK_IMAGE", _DEFAULT_CHUNK_IMAGE)
    resolved_net = data_network or os.environ.get("DATA_NETWORK_NAME", _DEFAULT_DATA_NETWORK)
    resolved_master = fs_master_url or extracted_master or os.environ.get(
        "FS_MASTER_URL", _DEFAULT_FS_MASTER_URL
    )
    resolved_port = host_port or extracted_port
    if resolved_port is None:
        m = re.match(r"^chunk-(\d+)$", name)
        if m:
            resolved_port = 7200 + int(m.group(1))

    if existing_container is not None:
        try:
            existing_container.stop(timeout=2)
        except Exception:
            pass
        try:
            existing_container.remove(force=True)
        except Exception as exc:
            logger.warning("Error removing old chunk container %s: %s", name, exc)

    logger.info(
        "Starting chunk container %s (zone=%s, volume=%s, port=%s, image=%s)",
        name,
        zone,
        resolved_vol,
        resolved_port,
        resolved_img,
    )

    run_kwargs: dict[str, Any] = {
        "image": resolved_img,
        "name": name,
        "hostname": name,
        "detach": True,
        "network": resolved_net,
        "mem_limit": "128m",
        "environment": {
            "NODE_NAME": name,
            "ZONE": zone,
            "DATA_DIR": data_dir,
            "FS_MASTER_URL": resolved_master,
        },
        "labels": {
            "sentinel.managed": "true",
            "sentinel.role": "chunk",
            "sentinel.zone": zone,
            "com.docker.compose.project": project,
            "com.docker.compose.service": name,
        },
        "volumes": {resolved_vol: {"bind": data_dir, "mode": "rw"}},
    }
    if resolved_port is not None:
        run_kwargs["ports"] = {"7200/tcp": resolved_port}

    client.containers.run(**run_kwargs)

    return {
        "name": name,
        "zone": zone,
        "volume": resolved_vol,
        "network": resolved_net,
        "image": resolved_img,
        "host_port": resolved_port,
    }


def get_api_limits(config_path: Optional[str | Path] = None) -> tuple[int, str, float, int]:
    """Return (nano_cpus, mem_limit_str, api_cpu, api_mem_mb) from cluster config."""
    try:
        cfg = get_cluster_config(config_path)
        api_cpu = float(cfg.get("api_cpu", 0.5))
        api_mem_mb = int(cfg.get("api_mem_mb", 256))
    except Exception:
        api_cpu = 0.5
        api_mem_mb = 256
    nano_cpus = max(100_000_000, int(round(api_cpu * 1_000_000_000)))
    mem_limit = f"{max(32, api_mem_mb)}m"
    return nano_cpus, mem_limit, api_cpu, api_mem_mb


def resolve_api_image(
    client: Any,
    explicit_image: Optional[str] = None,
) -> str:
    """Resolve API Docker image from explicit arg, env, running API nodes, or default."""
    if explicit_image:
        return explicit_image
    env_img = os.environ.get("API_IMAGE", "").strip()
    if env_img:
        return env_img
    if client is not None:
        try:
            managed = client.containers.list(all=True, filters={"label": "sentinel.role=api"})
            for c in managed:
                tags = getattr(getattr(c, "image", None), "tags", None) or []
                if tags:
                    return str(tags[0])
                img_id = getattr(getattr(c, "image", None), "id", None)
                if img_id:
                    return str(img_id)
        except Exception:
            pass
        try:
            client.images.get("sentinel-api:latest")
            return "sentinel-api:latest"
        except Exception:
            pass
    return _DEFAULT_API_IMAGE


def remove_container(name: str, docker_client: Optional[Any] = None) -> bool:
    """Stop and remove a container by name if it exists."""
    client = docker_client if docker_client is not None else _default_client
    if client is None:
        return False
    try:
        container = client.containers.get(name)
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
        logger.warning("Failed to remove container %s: %s", name, exc)
        return False


def start_api(
    name: str,
    zone: str,
    docker_client: Optional[Any] = None,
    edge_network: Optional[str] = None,
    data_network: Optional[str] = None,
    image: Optional[str] = None,
    limited: bool = True,
    cpu_burn: bool = False,
    cpu_burn_workers: int = 1,
    managed: bool = True,
    role: str = "api",
    connect_data_network: bool = True,
    config_path: Optional[str | Path] = None,
) -> dict[str, Any]:
    """Start an API (or noisy-neighbor) container applying cluster resource limits."""
    client = docker_client if docker_client is not None else _default_client
    if client is None:
        raise RuntimeError("Docker client unavailable")

    remove_container(name, docker_client=client)

    resolved_img = resolve_api_image(client, explicit_image=image)
    resolved_net = edge_network or os.environ.get("NETWORK_NAME", _DEFAULT_EDGE_NETWORK)
    resolved_data_net = data_network or os.environ.get("DATA_NETWORK_NAME", _DEFAULT_DATA_NETWORK)

    env: dict[str, str] = {
        "NODE_NAME": name,
        "ZONE": zone,
        "STORAGE_NODES": os.environ.get("STORAGE_NODES", _DEFAULT_STORAGE_NODES),
        "CONTROLLER_URL": os.environ.get("CONTROLLER_URL", "http://controller:9000"),
        "REDIS_HOST": os.environ.get("REDIS_HOST", "redis"),
        "REDIS_PORT": os.environ.get("REDIS_PORT", "6379"),
    }
    jwt_secret = os.environ.get("JWT_SECRET", "").strip()
    if jwt_secret:
        env["JWT_SECRET"] = jwt_secret
    if cpu_burn:
        env["CPU_BURN"] = "true"
        if cpu_burn_workers > 1:
            env["CPU_BURN_WORKERS"] = str(int(cpu_burn_workers))

    run_kwargs: dict[str, Any] = {
        "image": resolved_img,
        "name": name,
        "hostname": name,
        "detach": True,
        "network": resolved_net,
        "environment": env,
        "labels": {
            "sentinel.managed": "true" if managed else "false",
            "sentinel.role": role,
            "sentinel.zone": zone,
        },
    }

    nano_cpus: Optional[int] = None
    mem_limit: Optional[str] = None
    if limited:
        nano_cpus, mem_limit, _, _ = get_api_limits(config_path)
        run_kwargs["nano_cpus"] = nano_cpus
        run_kwargs["mem_limit"] = mem_limit

    client.containers.run(**run_kwargs)

    if connect_data_network and resolved_data_net:
        try:
            dnet = client.networks.get(resolved_data_net)
            dnet.connect(name)
        except Exception as exc:
            logger.warning("Failed to connect %s to data network %s: %s", name, resolved_data_net, exc)

    return {
        "name": name,
        "zone": zone,
        "image": resolved_img,
        "network": resolved_net,
        "limited": bool(limited),
        "nano_cpus": nano_cpus,
        "mem_limit": mem_limit,
    }


def start_oom_demo(
    name: str = "oom-demo",
    mem_limit_mb: int = 32,
    docker_client: Optional[Any] = None,
    image: Optional[str] = None,
) -> dict[str, Any]:
    """Start a short-lived container that allocates memory until OOM-killed."""
    client = docker_client if docker_client is not None else _default_client
    if client is None:
        raise RuntimeError("Docker client unavailable")

    remove_container(name, docker_client=client)
    resolved_img = resolve_api_image(client, explicit_image=image)
    limit_str = f"{max(8, int(mem_limit_mb))}m"
    script = (
        "buf = []\n"
        "while True:\n"
        "    b = bytearray(4 * 1024 * 1024)\n"
        "    b[::4096] = b'x' * (len(b) // 4096)\n"
        "    buf.append(b)\n"
    )
    container = client.containers.run(
        image=resolved_img,
        name=name,
        command=["python", "-c", script],
        detach=True,
        mem_limit=limit_str,
        memswap_limit=limit_str,
        labels={
            "sentinel.managed": "false",
            "sentinel.role": "oom-demo",
            "sentinel.zone": "zone-a",
        },
    )
    return {
        "name": name,
        "container_id": getattr(container, "id", ""),
        "image": resolved_img,
        "mem_limit": limit_str,
    }
