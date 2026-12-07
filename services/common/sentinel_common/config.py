"""Shared YAML configuration reader for Sentinel Cloud (zero external YAML deps).

Parses config.yaml (sections, scalars, lists) using standard library only so
services never hardcode settings and never require extra dependencies.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

_DEFAULT_CONFIG_CANDIDATES = (
    lambda: os.environ.get("CONFIG_PATH"),
    lambda: os.environ.get("SENTINEL_CONFIG"),
    lambda: str(Path.cwd() / "config.yaml"),
    lambda: "/app/config.yaml",
    lambda: str(Path(__file__).resolve().parents[3] / "config.yaml"),
)


def _parse_scalar(raw: str) -> Any:
    """Convert a YAML scalar literal into int, float, bool, or str."""
    val = raw.strip()
    if not val:
        return ""
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    low = val.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "~"):
        return None
    try:
        return int(val)
    except ValueError:
        pass
    try:
        return float(val)
    except ValueError:
        pass
    return val


def _strip_comment(line: str) -> str:
    """Strip inline YAML comments outside single/double quotes."""
    in_quote: str | None = None
    for idx, ch in enumerate(line):
        if ch in ("'", '"'):
            if in_quote is None:
                in_quote = ch
            elif in_quote == ch:
                in_quote = None
        elif ch == "#" and in_quote is None:
            return line[:idx]
    return line


def parse_simple_yaml(text: str) -> dict[str, Any]:
    """Parse Sentinel Cloud's config.yaml (nested dicts/lists) into Python objects."""
    parsed_lines: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        cleaned = _strip_comment(raw_line)
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        parsed_lines.append((indent, cleaned.strip()))

    root: dict[str, Any] = {}
    stack: list[tuple[int, Any]] = [(-1, root)]

    for idx, (indent, content) in enumerate(parsed_lines):
        while len(stack) > 1 and indent <= stack[-1][0]:
            stack.pop()
        parent = stack[-1][1]

        if content == "-" or content.startswith("- "):
            item_raw = "" if content == "-" else content[2:].strip()
            if isinstance(parent, list):
                if item_raw == "":
                    nxt_is_list = (
                        idx + 1 < len(parsed_lines)
                        and parsed_lines[idx + 1][0] > indent
                        and (parsed_lines[idx + 1][1] == "-" or parsed_lines[idx + 1][1].startswith("- "))
                    )
                    child: Any = [] if nxt_is_list else {}
                    parent.append(child)
                    stack.append((indent, child))
                else:
                    parent.append(_parse_scalar(item_raw))
            continue

        if ":" not in content or not isinstance(parent, dict):
            continue

        key, rest = content.split(":", 1)
        key = key.strip()
        rest = rest.strip()
        if rest == "":
            has_child = idx + 1 < len(parsed_lines) and parsed_lines[idx + 1][0] > indent
            if has_child and (
                parsed_lines[idx + 1][1] == "-" or parsed_lines[idx + 1][1].startswith("- ")
            ):
                child_container: Any = []
            else:
                child_container = {}
            parent[key] = child_container
            stack.append((indent, child_container))
        else:
            parent[key] = _parse_scalar(rest)

    return root


def resolve_config_path(config_path: str | Path | None = None) -> Path:
    """Locate config.yaml from explicit path, env var, cwd, /app, or repo root."""
    if config_path is not None:
        return Path(config_path)
    for candidate_fn in _DEFAULT_CONFIG_CANDIDATES:
        cand = candidate_fn()
        if cand:
            p = Path(cand)
            if p.is_file():
                return p
    raise FileNotFoundError("Could not locate config.yaml")


def load_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load and parse config.yaml."""
    path = resolve_config_path(config_path)
    return parse_simple_yaml(path.read_text(encoding="utf-8"))


def get_fs_config(config_path: str | Path | None = None) -> dict[str, int]:
    """Return fs settings (chunk_size_kb, replication) from config.yaml."""
    cfg = load_config(config_path)
    fs = cfg.get("fs")
    if not isinstance(fs, dict):
        raise KeyError("Missing 'fs' section in config.yaml")
    return {
        "chunk_size_kb": int(fs["chunk_size_kb"]),
        "replication": int(fs["replication"]),
    }


def get_cache_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Return cache settings (enabled, ttl_s) from config.yaml."""
    cfg = load_config(config_path)
    cache = cfg.get("cache")
    if not isinstance(cache, dict):
        raise KeyError("Missing 'cache' section in config.yaml")
    return {
        "enabled": bool(cache["enabled"]),
        "ttl_s": float(cache["ttl_s"]),
    }


def get_sla_config(config_path: str | Path | None = None) -> dict[str, float]:
    """Return SLA targets, rolling window, and penalty rate from config.yaml."""
    cfg = load_config(config_path)
    sla = cfg.get("sla")
    if not isinstance(sla, dict):
        raise KeyError("Missing 'sla' section in config.yaml")
    return {
        "availability": float(sla["availability"]),
        "p95_ms": float(sla["p95_ms"]),
        "p99_ms": float(sla["p99_ms"]),
        "window_s": int(sla.get("window_s", 600)),
        "penalty_per_violation_minute": float(sla.get("penalty_per_violation_minute", 10)),
    }


def get_cluster_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Return cluster settings including api_cpu and api_mem_mb from config.yaml."""
    cfg = load_config(config_path)
    cluster = cfg.get("cluster")
    if not isinstance(cluster, dict):
        cluster = {}
    return {
        "api_replicas": int(cluster.get("api_replicas", 3)),
        "min": int(cluster.get("min", 2)),
        "max": int(cluster.get("max", 8)),
        "placement": str(cluster.get("placement", "spread")),
        "max_nodes_per_zone": int(cluster.get("max_nodes_per_zone", 4)),
        "api_cpu": float(cluster.get("api_cpu", 0.5)),
        "api_mem_mb": int(cluster.get("api_mem_mb", 256)),
    }


def get_tenants_config(config_path: str | Path | None = None) -> dict[str, dict[str, Any]]:
    """Return mapping of tenant_name -> {api_key, rate_limit_per_s} from config.yaml."""
    cfg = load_config(config_path)
    raw_tenants = cfg.get("tenants")
    sec = get_security_config(config_path)
    rate_map = sec.get("rate_limit_per_s") or {}

    tenants: dict[str, dict[str, Any]] = {}
    if isinstance(raw_tenants, dict):
        for name, details in raw_tenants.items():
            t_name = str(name).strip()
            if isinstance(details, dict):
                api_key = str(details.get("api_key", "")).strip()
            else:
                api_key = str(details).strip()
            tenants[t_name] = {
                "api_key": api_key,
                "rate_limit_per_s": float(rate_map.get(t_name, 10.0)),
            }
    elif isinstance(raw_tenants, list):
        for name in raw_tenants:
            t_name = str(name).strip()
            tenants[t_name] = {
                "api_key": f"sentinel-{t_name}-key",
                "rate_limit_per_s": float(rate_map.get(t_name, 10.0)),
            }
    return tenants


def get_tenant_api_keys(config_path: str | Path | None = None) -> dict[str, str]:
    """Return mapping of tenant_name -> api_key."""
    return {
        tenant: info["api_key"]
        for tenant, info in get_tenants_config(config_path).items()
        if info.get("api_key")
    }


def get_api_key_map(config_path: str | Path | None = None) -> dict[str, str]:
    """Return mapping of api_key -> tenant_name."""
    return {
        info["api_key"]: tenant
        for tenant, info in get_tenants_config(config_path).items()
        if info.get("api_key")
    }


def get_security_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Return security settings (enabled, token_minutes, rate_limit_per_s) from config.yaml."""
    cfg = load_config(config_path)
    security = cfg.get("security")
    default_rates: dict[str, float] = {"gold": 50.0, "silver": 20.0, "bronze": 5.0}
    if not isinstance(security, dict):
        return {
            "enabled": True,
            "token_minutes": 60,
            "rate_limit_per_s": default_rates,
        }

    raw_rates = security.get("rate_limit_per_s")
    rates: dict[str, float] = dict(default_rates)
    if isinstance(raw_rates, dict):
        for tenant, val in raw_rates.items():
            try:
                rates[str(tenant).strip()] = max(0.1, float(val))
            except (TypeError, ValueError):
                pass
    elif isinstance(raw_rates, (int, float)):
        scalar = max(0.1, float(raw_rates))
        rates = {t: scalar for t in rates}

    return {
        "enabled": bool(security.get("enabled", True)),
        "token_minutes": int(security.get("token_minutes", 60)),
        "rate_limit_per_s": rates,
    }


def get_hosting_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Return app hosting limits and allowed images from config.yaml."""
    default_allowed = ["nginx:alpine", "httpd:alpine"]
    try:
        cfg = load_config(config_path)
    except FileNotFoundError:
        cfg = {}
    hosting = cfg.get("hosting") if isinstance(cfg, dict) else None
    if not isinstance(hosting, dict):
        hosting = {}

    raw_images = hosting.get("allowed_images")
    if isinstance(raw_images, list):
        allowed_images = [str(img).strip() for img in raw_images if str(img).strip()]
    else:
        allowed_images = list(default_allowed)

    return {
        "max_apps": max(1, int(hosting.get("max_apps", 5))),
        "default_replicas": max(1, int(hosting.get("default_replicas", 3))),
        "max_replicas": max(1, int(hosting.get("max_replicas", 6))),
        "max_zip_mb": max(1, int(hosting.get("max_zip_mb", 10))),
        "app_cpu": max(0.05, float(hosting.get("app_cpu", 0.25))),
        "app_mem_mb": max(32, int(hosting.get("app_mem_mb", 64))),
        "fullstack_cpu": max(0.05, float(hosting.get("fullstack_cpu", 0.5))),
        "fullstack_mem_mb": max(64, int(hosting.get("fullstack_mem_mb", 512))),
        "fullstack_replicas": max(1, int(hosting.get("fullstack_replicas", 1))),
        "allowed_images": allowed_images,
    }


def get_polls_config(config_path: str | Path | None = None) -> dict[str, dict[str, Any]]:
    """Return configured polls mapping poll_id -> {question, options} from config.yaml."""
    default_polls: dict[str, dict[str, Any]] = {
        "demo": {
            "question": "Which Sentinel Cloud capability would you stress-test live?",
            "options": [
                "Self-Healing",
                "Quorum Storage",
                "Predictive Scaling",
                "Chaos Defense",
            ],
        }
    }
    try:
        cfg = load_config(config_path)
    except FileNotFoundError:
        return default_polls

    raw_polls = cfg.get("polls") if isinstance(cfg, dict) else None
    if not isinstance(raw_polls, dict) or not raw_polls:
        return default_polls

    polls: dict[str, dict[str, Any]] = {}
    for poll_id, raw_val in raw_polls.items():
        pid = str(poll_id).strip()
        if not pid:
            continue
        if isinstance(raw_val, dict):
            question = str(raw_val.get("question") or f"Poll: {pid}").strip()
            raw_opts = raw_val.get("options")
        elif isinstance(raw_val, list):
            question = f"Poll: {pid}"
            raw_opts = raw_val
        else:
            continue

        if not isinstance(raw_opts, list):
            continue
        options = [str(opt).strip() for opt in raw_opts if str(opt).strip()]
        if options:
            polls[pid] = {"question": question, "options": options}

    return polls or default_polls
