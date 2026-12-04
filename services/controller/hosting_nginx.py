"""Atomic Nginx per-app upstream/server/location writer for Sentinel Gateway (P31)."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import tempfile
from typing import Awaitable, Callable, Optional


def get_apps_conf_dir(explicit_dir: Optional[str | Path] = None) -> Path:
    """Resolve gateway generated apps config directory."""
    if explicit_dir is not None:
        return Path(explicit_dir)
    env_dir = os.getenv("APPS_CONF_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    upstreams_path = os.getenv("UPSTREAMS_PATH", "/gateway/generated/upstreams.conf")
    if not os.path.exists(os.path.dirname(upstreams_path)) and os.path.exists("./gateway/generated"):
        return Path("./gateway/generated/apps")
    return Path(upstreams_path).parent / "apps"


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=str(target.parent),
        prefix=f"{target.name}.tmp.",
        delete=False,
    )
    tmp_path = Path(tmp.name)
    try:
        tmp.write(content)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp.close()
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def write_app_nginx_conf(
    name: str,
    containers: list[str],
    apps_dir: Optional[str | Path] = None,
    port: int = 80,
) -> tuple[Path, Path]:
    """Write <name>.conf (upstream + host block) and <name>.loc (/apps/<name>/ route)."""
    if not containers:
        raise ValueError(f"Cannot write empty upstream list for app '{name}'")
    safe_name = name.replace("-", "_")
    upstream_id = f"app_{safe_name}"
    target_dir = get_apps_conf_dir(apps_dir)

    upstream_lines = "".join(
        f"    server {c}:{port} max_fails=1 fail_timeout=2s;\n" for c in containers
    )
    proxy_headers = (
        "        proxy_next_upstream error timeout http_502 http_503;\n"
        "        proxy_connect_timeout 1s;\n"
        "        proxy_read_timeout 5s;\n"
        "        proxy_http_version 1.1;\n"
        "        proxy_set_header Connection \"\";\n"
        "        proxy_set_header Host $host;\n"
        "        proxy_set_header X-Real-IP $remote_addr;\n"
        "        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;\n"
        "        proxy_set_header X-Forwarded-Proto $scheme;\n"
    )

    conf_content = (
        f"upstream {upstream_id} {{\n"
        f"{upstream_lines}"
        f"}}\n\n"
        f"server {{\n"
        f"    listen 80;\n"
        f"    listen 8080;\n"
        f"    server_name {name}.localhost;\n\n"
        f"    location / {{\n"
        f"        proxy_pass http://{upstream_id};\n"
        f"{proxy_headers}"
        f"    }}\n"
        f"}}\n"
    )
    loc_content = (
        f"location = /apps/{name} {{\n"
        f"    absolute_redirect off;\n"
        f"    return 301 /apps/{name}/;\n"
        f"}}\n\n"
        f"location /apps/{name}/ {{\n"
        f"    proxy_pass http://{upstream_id}/;\n"
        f"{proxy_headers}"
        f"}}\n"
    )

    conf_path = target_dir / f"{name}.conf"
    loc_path = target_dir / f"{name}.loc"
    _atomic_write_text(conf_path, conf_content)
    _atomic_write_text(loc_path, loc_content)
    return conf_path, loc_path


def remove_app_nginx_conf(name: str, apps_dir: Optional[str | Path] = None) -> None:
    """Remove generated Nginx .conf and .loc files for an app if present."""
    target_dir = get_apps_conf_dir(apps_dir)
    for ext in (".conf", ".loc"):
        p = target_dir / f"{name}{ext}"
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass


async def wait_for_gateway_route(
    name: str,
    gateway_container: str,
    docker_client: object,
    gateway_probe: Optional[Callable[[str], Awaitable[bool]]] = None,
) -> None:
    """Poll gateway /apps/<name>/ until Nginx finishes loading the new route."""
    if gateway_probe is not None:
        for _ in range(20):
            if await gateway_probe(name):
                return
            await asyncio.sleep(0.08)
        return
    if docker_client is None or not hasattr(docker_client, "api"):
        return
    try:
        import httpx

        url = f"http://{gateway_container}:8080/apps/{name}/"
        async with httpx.AsyncClient(timeout=1.0) as http_client:
            for _ in range(20):
                try:
                    resp = await http_client.get(url)
                    if resp.status_code != 404 and resp.status_code < 500:
                        return
                except Exception:
                    pass
                await asyncio.sleep(0.08)
    except Exception:
        await asyncio.sleep(0.15)
