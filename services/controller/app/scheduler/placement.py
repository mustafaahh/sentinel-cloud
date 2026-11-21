"""Placement strategies for Sentinel Cloud (P12).

Selects target availability zones for API nodes using either:
- 'spread': places on the zone with fewest nodes, tie broken by lowest average CPU.
- 'binpack': fills the most loaded zone that still has capacity (< max_nodes_per_zone).
"""

from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

DEFAULT_ZONES = ("zone-a", "zone-b", "zone-c")
DEFAULT_MAX_NODES_PER_ZONE = 4
DEFAULT_STRATEGY = "spread"

_runtime_strategy: Optional[str] = None
_runtime_max_nodes: Optional[int] = None


def _parse_yaml_simple(text: str) -> Dict[str, Any]:
    """Simple standard-library YAML parser for Sentinel Cloud config."""
    result: Dict[str, Any] = {}
    current_section: Optional[str] = None

    for line in text.splitlines():
        line = line.rstrip()
        if not line or line.strip().startswith("#"):
            continue

        if not line.startswith(" ") and ":" in line:
            parts = line.split(":", 1)
            key = parts[0].strip()
            val = parts[1].strip()
            if not val:
                current_section = key
                result[current_section] = {}
            else:
                current_section = None
                result[key] = _parse_val(val)
        elif line.startswith("  ") and current_section is not None:
            subline = line.strip()
            if subline.startswith("- "):
                if not isinstance(result[current_section], list):
                    result[current_section] = []
                result[current_section].append(_parse_val(subline[2:].strip()))
            elif ":" in subline:
                parts = subline.split(":", 1)
                k = parts[0].strip()
                v = parts[1].strip()
                if isinstance(result[current_section], dict):
                    result[current_section][k] = _parse_val(v)

    return result


def _parse_val(v: str) -> Any:
    if v.lower() == "true":
        return True
    if v.lower() == "false":
        return False
    try:
        return int(v)
    except ValueError:
        pass
    try:
        return float(v)
    except ValueError:
        pass
    return v.strip("'\"")


def load_config() -> Dict[str, Any]:
    """Finds and parses config.yaml from search locations."""
    candidates = [
        Path("config.yaml"),
        Path(__file__).resolve().parent / "config.yaml",
        Path(__file__).resolve().parent.parent / "config.yaml",
        Path(__file__).resolve().parent.parent.parent / "config.yaml",
        Path(__file__).resolve().parent.parent.parent.parent / "config.yaml",
        Path("/app/config.yaml"),
    ]
    for p in candidates:
        if p.is_file():
            try:
                try:
                    import yaml
                    with open(p, "r", encoding="utf-8") as f:
                        return yaml.safe_load(f) or {}
                except ImportError:
                    with open(p, "r", encoding="utf-8") as f:
                        return _parse_yaml_simple(f.read())
            except Exception:
                pass
    return {}


def get_placement_strategy() -> str:
    """Returns current active placement strategy ('spread' or 'binpack')."""
    global _runtime_strategy
    if _runtime_strategy:
        return _runtime_strategy
    cfg = load_config()
    strategy = cfg.get("cluster", {}).get("placement", DEFAULT_STRATEGY)
    return str(strategy).lower().strip()


def set_placement_strategy(strategy: str) -> None:
    """Sets active placement strategy at runtime."""
    global _runtime_strategy
    normalized = strategy.lower().strip()
    if normalized in ("binpack", "bin_pack", "bin-pack", "bin_packing"):
        _runtime_strategy = "binpack"
    elif normalized in ("spread", "round_robin"):
        _runtime_strategy = "spread"
    else:
        raise ValueError(f"Unknown placement strategy: {strategy}")


def get_max_nodes_per_zone() -> int:
    """Returns max nodes allowed per zone."""
    global _runtime_max_nodes
    if _runtime_max_nodes is not None:
        return _runtime_max_nodes
    cfg = load_config()
    val = cfg.get("cluster", {}).get("max_nodes_per_zone", DEFAULT_MAX_NODES_PER_ZONE)
    try:
        return int(val)
    except (ValueError, TypeError):
        return DEFAULT_MAX_NODES_PER_ZONE


def set_max_nodes_per_zone(limit: int) -> None:
    """Sets max nodes per zone at runtime."""
    global _runtime_max_nodes
    _runtime_max_nodes = int(limit)


def choose_zone(
    strategy: Optional[str] = None,
    nodes: Any = None,
    zones: Optional[Sequence[str]] = None,
    max_nodes_per_zone: Optional[int] = None,
    node_cpus: Optional[Dict[str, float]] = None,
) -> str:
    """Chooses the target zone for a new node.

    Args:
        strategy: 'spread' or 'binpack' (defaults to configured placement strategy)
        nodes: Dict or List of node objects/dicts (skips failed, draining, stopped)
        zones: List of zone names (default: zone-a, zone-b, zone-c)
        max_nodes_per_zone: Capacity per zone (default from config, or 4)
        node_cpus: Optional map of node_name -> cpu_percent for tie-breaking

    Returns:
        Chosen zone name (e.g. 'zone-a', 'zone-b', or 'zone-c')
    """
    if not strategy:
        strat = get_placement_strategy()
    else:
        strat = strategy.lower().strip()

    if zones is None:
        all_zones = list(DEFAULT_ZONES)
    else:
        all_zones = list(zones)

    if not all_zones:
        return "zone-a"

    if max_nodes_per_zone is None:
        cap = get_max_nodes_per_zone()
    else:
        cap = int(max_nodes_per_zone)

    # Normalize node collection
    if nodes is None:
        node_list: List[Any] = []
    elif isinstance(nodes, dict):
        node_list = list(nodes.values())
    else:
        node_list = list(nodes)

    # Filter active nodes and gather metrics per zone
    active_by_zone: Dict[str, List[Any]] = {z: [] for z in all_zones}
    for n in node_list:
        if isinstance(n, dict):
            z = n.get("zone")
            st = str(n.get("state", "healthy")).lower()
            name = str(n.get("name", ""))
            cpu = n.get("cpu", n.get("cpu_percent"))
        else:
            z = getattr(n, "zone", None)
            st = str(getattr(n, "state", "healthy")).lower()
            name = str(getattr(n, "name", ""))
            cpu = getattr(n, "cpu", getattr(n, "cpu_percent", None))

        if not z or z not in active_by_zone:
            continue

        # Exclude nodes that are failed, draining, or stopped
        if st in ("failed", "draining", "stopped", "removed", "dead"):
            continue

        if cpu is None and node_cpus:
            cpu = node_cpus.get(name, 0.0)
        cpu_val = float(cpu) if cpu is not None else 0.0

        active_by_zone[z].append((name, cpu_val))

    # Calculate count and average CPU for each zone
    zone_stats: Dict[str, Dict[str, float]] = {}
    for z in all_zones:
        items = active_by_zone[z]
        count = len(items)
        avg_cpu = sum(item[1] for item in items) / count if count > 0 else 0.0
        zone_stats[z] = {"count": count, "avg_cpu": round(avg_cpu, 2)}

    # Determine candidate zones with capacity
    candidates_with_cap = [z for z in all_zones if zone_stats[z]["count"] < cap]
    if not candidates_with_cap:
        # All zones reached capacity, fall back to all zones
        candidates_with_cap = list(all_zones)

    is_binpack = strat in ("binpack", "bin_pack", "bin-pack", "bin_packing")

    if is_binpack:
        # Binpack: fill the most loaded zone that still has capacity
        # Primary key: count descending (most loaded)
        # Secondary key: avg_cpu descending (most utilized), then zone name
        sorted_candidates = sorted(
            candidates_with_cap,
            key=lambda z: (-zone_stats[z]["count"], -zone_stats[z]["avg_cpu"], z),
        )
        return sorted_candidates[0]
    else:
        # Spread: fewest nodes in a zone, tie broken by lowest CPU
        # Primary key: count ascending (fewest nodes)
        # Secondary key: avg_cpu ascending (lowest CPU), then zone name
        sorted_candidates = sorted(
            candidates_with_cap,
            key=lambda z: (zone_stats[z]["count"], zone_stats[z]["avg_cpu"], z),
        )
        return sorted_candidates[0]
