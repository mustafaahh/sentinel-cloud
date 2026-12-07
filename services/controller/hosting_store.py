"""Hosted app state model, JSON persistence, and serialization helpers (P31)."""

from __future__ import annotations

from datetime import datetime, timezone
from dataclasses import asdict, dataclass
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any, Optional
import uuid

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
    autoscale: bool = False
    version: int = 1
    sample: Optional[str] = None
    stack: str = "static"  # "static", "python", "node", or "image"
    port: int = 80
    mem_limit_mb: Optional[int] = None
    cpu_limit: Optional[float] = None
    deploy_type: str = "static"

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
                        autoscale=bool(item.get("autoscale", False)),
                        version=int(item.get("version", 1)),
                        sample=item.get("sample"),
                        stack=str(item.get("stack", "image" if item.get("source") == "image" else "static")),
                        port=int(item.get("port", 80)),
                        mem_limit_mb=int(item["mem_limit_mb"]) if item.get("mem_limit_mb") is not None else None,
                        cpu_limit=float(item["cpu_limit"]) if item.get("cpu_limit") is not None else None,
                        deploy_type=str(item.get("deploy_type", "static")),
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
        "stack": app.stack,
        "port": int(app.port or 80),
        "deploy_type": app.deploy_type,
        "mem_limit_mb": int(app.mem_limit_mb) if app.mem_limit_mb is not None else None,
        "cpu_limit": float(app.cpu_limit) if app.cpu_limit is not None else None,
        "image": app.image,
        "created_at": app.created_at,
        "autoscale": bool(app.autoscale),
        "version": int(app.version),
        "sample": app.sample,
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


@dataclass
class ReleaseRecord:
    id: str
    app_name: str
    version: int
    action: str
    source: str
    image: str
    replicas: int
    status: str
    timestamp: str
    ts_epoch: float
    sample: Optional[str] = None
    snapshot_path: Optional[str] = None
    note: str = ""
    stack: str = "static"
    port: int = 80
    deploy_type: str = "static"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class HostingReleaseStore:
    """Persists hosted app release history and zip snapshots for rollback."""

    def __init__(self, apps_store_path: Path, max_records: int = 100) -> None:
        self.releases_path = apps_store_path.parent / "app_releases.json"
        self.snapshots_dir = apps_store_path.parent / "app_snapshots"
        self.max_records = max_records
        self._records: list[ReleaseRecord] = []
        self._load()

    def _load(self) -> None:
        if not self.releases_path.is_file():
            return
        try:
            raw = json.loads(self.releases_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                self._records = [
                    ReleaseRecord(
                        id=str(item.get("id") or f"rel-{idx}"),
                        app_name=str(item["app_name"]),
                        version=int(item.get("version", 1)),
                        action=str(item.get("action", "deploy")),
                        source=str(item.get("source", "image")),
                        image=str(item.get("image", "")),
                        replicas=int(item.get("replicas", 1)),
                        status=str(item.get("status", "success")),
                        timestamp=str(item.get("timestamp", "")),
                        ts_epoch=float(item.get("ts_epoch", 0.0)),
                        sample=item.get("sample"),
                        snapshot_path=item.get("snapshot_path"),
                        note=str(item.get("note", "")),
                        stack=str(item.get("stack", "static")),
                        port=int(item.get("port", 80)),
                        deploy_type=str(item.get("deploy_type", "static")),
                    )
                    for idx, item in enumerate(raw)
                    if isinstance(item, dict) and item.get("app_name")
                ]
        except Exception as exc:
            logger.warning("Failed to load release store %s: %s", self.releases_path, exc)

    def _save(self) -> None:
        try:
            self.releases_path.parent.mkdir(parents=True, exist_ok=True)
            payload = [r.to_dict() for r in self._records[-self.max_records :]]
            self.releases_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.warning("Failed to save release store %s: %s", self.releases_path, exc)

    def record_release(
        self,
        *,
        app_name: str,
        version: int,
        action: str,
        source: str,
        image: str,
        replicas: int,
        sample: Optional[str] = None,
        status: str = "success",
        note: str = "",
        zip_bytes: Optional[bytes] = None,
        snapshot_path: Optional[str] = None,
        stack: str = "static",
        port: int = 80,
        deploy_type: str = "static",
    ) -> ReleaseRecord:
        resolved_snapshot = snapshot_path
        if zip_bytes is not None:
            try:
                self.snapshots_dir.mkdir(parents=True, exist_ok=True)
                snap_file = self.snapshots_dir / f"{app_name}-v{version}-{uuid.uuid4().hex[:6]}.zip"
                snap_file.write_bytes(zip_bytes)
                resolved_snapshot = str(snap_file)
            except Exception as exc:
                logger.warning("Failed to write snapshot for %s v%s: %s", app_name, version, exc)
        rec = ReleaseRecord(
            id=f"rel_{uuid.uuid4().hex[:8]}",
            app_name=app_name,
            version=int(version),
            action=action,
            source=source,
            image=image,
            replicas=int(replicas),
            status=status,
            timestamp=datetime.now(timezone.utc).isoformat(),
            ts_epoch=round(time.time(), 3),
            sample=sample,
            snapshot_path=resolved_snapshot,
            note=note,
            stack=stack,
            port=int(port or 80),
            deploy_type=deploy_type,
        )
        self._records.append(rec)
        if len(self._records) > self.max_records:
            self._records = self._records[-self.max_records :]
        self._save()
        return rec

    def list_releases(self, app_name: Optional[str] = None, limit: int = 40) -> list[dict[str, Any]]:
        items = [r for r in self._records if r.app_name == app_name] if app_name else self._records
        return [r.to_dict() for r in reversed(items[-limit:])]

    def get_rollback_target(
        self,
        app_name: str,
        *,
        release_id: Optional[str] = None,
        version: Optional[int] = None,
        current_version: Optional[int] = None,
    ) -> Optional[ReleaseRecord]:
        app_records = [r for r in self._records if r.app_name == app_name and r.status == "success"]
        if release_id:
            return next((r for r in reversed(app_records) if r.id == release_id), None)
        if version is not None:
            matching = [r for r in reversed(app_records) if r.version == int(version)]
            if not matching:
                return None
            with_snap = next((r for r in matching if r.snapshot_path or r.sample), None)
            return with_snap or matching[0]
        if len(app_records) < 2:
            return None
        if current_version is not None:
            prior = [r for r in app_records if r.version < int(current_version)]
            if prior:
                return prior[-1]
        return app_records[-2]

    @staticmethod
    def load_snapshot(snapshot_path: Optional[str]) -> Optional[bytes]:
        if not snapshot_path:
            return None
        p = Path(snapshot_path)
        return p.read_bytes() if p.is_file() else None
