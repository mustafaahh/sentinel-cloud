"""Docker lifecycle helpers for Sentinel Cloud Controller (P19).

Provides ``start_storage(name, zone)`` to restart a storage node container
with the exact same name and named Docker volume so its data survives.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Optional

logger = logging.getLogger("docker_manager")

_DEFAULT_STORAGE_IMAGE = "sentinel-cloud-storage:latest"
_DEFAULT_DATA_NETWORK = "sentinel_data"
_DEFAULT_STORAGE_NODES = "storage-1,storage-2,storage-3"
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

    client.containers.run(
        image=resolved_img,
        name=name,
        hostname=name,
        detach=True,
        network=resolved_net,
        mem_limit="128m",
        environment={
            "NODE_NAME": name,
            "ZONE": zone,
            "DATA_DIR": data_dir,
            "STORAGE_NODES": resolved_nodes,
        },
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
