"""Partition state manager for Sentinel Cloud Controller (P17).

Maintains runtime partition state (active, groups) and calculates
blocked peers for storage nodes.
"""

from __future__ import annotations

import time
from typing import Any

_partition: dict[str, Any] = {
    "active": False,
    "groups": [],
    "duration_s": 0.0,
    "started_at": None,
}


def get_partition() -> dict[str, Any]:
    """Return a dictionary describing current partition state."""
    return {
        "active": bool(_partition["active"]),
        "groups": [list(g) for g in _partition["groups"]],
        "duration_s": float(_partition.get("duration_s", 0.0)),
        "started_at": _partition.get("started_at"),
    }


def set_partition(groups: list[list[str]], duration_s: float = 0.0) -> dict[str, Any]:
    """Activate a network partition with the specified node groups."""
    _partition["active"] = True
    _partition["groups"] = [list(g) for g in groups]
    _partition["duration_s"] = float(duration_s)
    _partition["started_at"] = time.time()
    return get_partition()


def clear_partition() -> dict[str, Any]:
    """Clear the active partition state (healed)."""
    _partition["active"] = False
    _partition["groups"] = []
    _partition["duration_s"] = 0.0
    _partition["started_at"] = None
    return get_partition()


def get_blocked_for(node_name: str, groups: list[list[str]] | None = None) -> list[str]:
    """Given a storage node name, return all storage nodes NOT in its group."""
    target_groups = groups if groups is not None else _partition["groups"]
    if not target_groups:
        return []

    # Find which group the node belongs to
    my_group: list[str] | None = None
    all_nodes: set[str] = set()
    for grp in target_groups:
        for n in grp:
            all_nodes.add(n)
            if n == node_name:
                my_group = grp

    if my_group is None:
        return []

    # Blocked nodes are all other nodes across all groups
    return sorted(list(all_nodes - set(my_group)))
