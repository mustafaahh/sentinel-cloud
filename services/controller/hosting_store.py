"""Hosted app state model, JSON persistence, and serialization helpers (P31)."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import logging
import os
from pathlib import Path
import re
from typing import Any, Optional

from hosting_utils import HostingError

logger = logging.getLogger("controller.hosting_store")


@dataclass
class HostedApp:
    name: str
    desired_replicas: int
    source: str  # "zip" or "image"
    image: str
    created_at: str
    next_index: int = 1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def resolve_apps_store_path(explicit: Optional[str | Path] = None) -> Path:
    """Resolve /data/apps.json with ./data/controller/apps.json fallback outside Docker."""
    if explicit is not None:
        return Path(explicit)
    env_p = os.getenv("HOSTING_APPS_PATH", "").strip()
    if env_p:
        return Path(env_p)
    if os.path.isdir("/data"):
        return Path("/data/apps.json")
    return Path("./data/controller/apps.json")


def load_apps_store(path: Path) -> dict[str, HostedApp]:
    """Load persisted HostedApp records from JSON file."""
    apps: dict[str, HostedApp] = {}
    if not path.is_file():
        return apps
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            for name, item in raw.items():
                if isinstance(item, dict):
                    apps[name] = HostedApp(
                        name=str(item["name"]),
                        desired_replicas=int(item["desired_replicas"]),
                        source=str(item["source"]),
                        image=str(item["image"]),
                        created_at=str(item.get("created_at", "")),
                        next_index=int(item.get("next_index", 1)),
                    )
    except Exception as exc:
        logger.warning("Failed to load apps store %s: %s", path, exc)
    return apps


def save_apps_store(path: Path, apps: dict[str, HostedApp]) -> None:
    """Persist HostedApp records to JSON file."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {name: app.to_dict() for name, app in apps.items()}
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning("Failed to persist apps store %s: %s", path, exc)


def parse_replica_count(replicas: Any, default_replicas: int, max_replicas: int) -> int:
    """Validate and coerce requested replica count."""
    if replicas is None or replicas == "":
        return int(default_replicas)
    if isinstance(replicas, bool):
        raise HostingError(400, "replicas must be an integer")
    try:
        target = int(replicas)
    except (TypeError, ValueError) as exc:
        raise HostingError(400, "replicas must be an integer") from exc
    if target < 1 or target > max_replicas:
        raise HostingError(400, f"replicas must be between 1 and {max_replicas}")
    return target


def replica_sort_key(node: Any) -> tuple[int, str]:
    """Sort key extracting numeric replica index so app-name-10 > app-name-2."""
    name = getattr(node, "name", "")
    m = re.search(r"-(\d+)$", name)
    return (int(m.group(1)) if m else 0, name)


def build_public_links(name: str) -> dict[str, Any]:
    """Return host-based and path-based public URLs for an app."""
    host = os.getenv("GATEWAY_PUBLIC_HOST", "localhost").strip() or "localhost"
    port = os.getenv("GATEWAY_PUBLIC_PORT", "8080").strip() or "8080"
    host_url = f"http://{name}.{host}:{port}"
    path_url = f"http://{host}:{port}/apps/{name}/"
    return {
        "url": path_url,
        "host_url": host_url,
        "path_url": path_url,
        "links": {"host": host_url, "path": path_url},
        "urls": [host_url, path_url],
    }


def serialize_app(app: HostedApp, replicas: list[Any]) -> dict[str, Any]:
    """Build API representation for a hosted app and its replicas."""
    healthy_count = sum(1 for n in replicas if n.state == "healthy")
    return {
        "name": app.name,
        "replicas": len(replicas),
        "desired_replicas": app.desired_replicas,
        "healthy_replicas": healthy_count,
        "source": app.source,
        "image": app.image,
        "created_at": app.created_at,
        **build_public_links(app.name),
        "containers": [
            {
                "name": n.name,
                "zone": n.zone,
                "state": n.state,
                "last_latency_ms": n.last_latency_ms,
            }
            for n in replicas
        ],
    }
