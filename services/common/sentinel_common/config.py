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


def parse_simple_yaml(text: str) -> dict[str, Any]:
    """Parse Sentinel Cloud's 2-level config.yaml into nested Python dicts/lists."""
    result: dict[str, Any] = {}
    current_section: str | None = None

    for raw_line in text.splitlines():
        if "#" in raw_line:
            # Strip inline comments only outside quotes (config.yaml has plain values)
            stripped_hash = raw_line.split("#", 1)[0]
        else:
            stripped_hash = raw_line

        if not stripped_hash.strip():
            continue

        indent = len(stripped_hash) - len(stripped_hash.lstrip(" "))
        content = stripped_hash.strip()

        if indent == 0:
            if ":" not in content:
                continue
            key, rest = content.split(":", 1)
            key = key.strip()
            rest = rest.strip()
            if rest == "":
                current_section = key
                if key not in result:
                    result[key] = {}
            else:
                current_section = None
                result[key] = _parse_scalar(rest)
        elif current_section is not None:
            if content.startswith("- "):
                item = _parse_scalar(content[2:])
                if not isinstance(result.get(current_section), list):
                    result[current_section] = []
                result[current_section].append(item)
            elif ":" in content:
                key, rest = content.split(":", 1)
                if not isinstance(result.get(current_section), dict):
                    result[current_section] = {}
                result[current_section][key.strip()] = _parse_scalar(rest)

    return result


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


def get_security_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Return control-plane security settings (enabled, token_minutes) from config.yaml."""
    cfg = load_config(config_path)
    security = cfg.get("security")
    if not isinstance(security, dict):
        return {"enabled": True, "token_minutes": 60}
    return {
        "enabled": bool(security.get("enabled", True)),
        "token_minutes": int(security.get("token_minutes", 60)),
    }
