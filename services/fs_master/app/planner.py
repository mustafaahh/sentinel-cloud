"""Chunk planning and zone-aware placement for Sentinel FS Master (P20)."""

from __future__ import annotations

import math
from typing import Any


def make_chunk_id(file_name: str, index: int) -> str:
    """Build a filesystem- and URL-safe chunk identifier from file name and index."""
    safe_name = file_name.strip("/").replace("/", "__")
    return f"{safe_name}_chunk_{index}"


def choose_chunk_locations(
    alive_servers: list[dict[str, Any]],
    virtual_used: dict[str, int],
    replication: int,
) -> list[str]:
    """Select up to ``replication`` chunk servers across distinct zones first, least used first."""
    if not alive_servers or replication <= 0:
        return []

    target_count = min(replication, len(alive_servers))
    by_zone: dict[str, list[dict[str, Any]]] = {}
    for srv in alive_servers:
        by_zone.setdefault(str(srv["zone"]), []).append(srv)

    # Pick the least-used server in each zone, then order zones by that candidate's load
    zone_best: list[dict[str, Any]] = []
    for candidates in by_zone.values():
        best = min(candidates, key=lambda s: (virtual_used.get(s["server"], 0), s["server"]))
        zone_best.append(best)
    zone_best.sort(key=lambda s: (virtual_used.get(s["server"], 0), s["server"]))

    chosen: list[str] = [s["server"] for s in zone_best[:target_count]]
    chosen_set = set(chosen)

    # Fallback if fewer than `replication` distinct zones have alive servers
    if len(chosen) < target_count:
        remaining = [s for s in alive_servers if s["server"] not in chosen_set]
        remaining.sort(key=lambda s: (virtual_used.get(s["server"], 0), s["server"]))
        for srv in remaining[: target_count - len(chosen)]:
            chosen.append(srv["server"])

    return chosen


def plan_file_chunks(
    file_name: str,
    size_bytes: int,
    chunk_size_bytes: int,
    replication: int,
    alive_servers: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Split ``size_bytes`` into fixed-size chunks and choose replica locations for each."""
    if size_bytes == 0:
        return []

    num_chunks = math.ceil(size_bytes / chunk_size_bytes)
    virtual_used: dict[str, int] = {
        str(s["server"]): int(s.get("used_bytes", 0)) for s in alive_servers
    }

    chunks: list[dict[str, Any]] = []
    for idx in range(num_chunks):
        c_size = (
            chunk_size_bytes
            if idx < num_chunks - 1
            else size_bytes - idx * chunk_size_bytes
        )
        locations = choose_chunk_locations(alive_servers, virtual_used, replication)
        for srv in locations:
            virtual_used[srv] = virtual_used.get(srv, 0) + c_size

        chunks.append(
            {
                "chunk_id": make_chunk_id(file_name, idx),
                "chunk_index": idx,
                "size_bytes": c_size,
                "sha256": None,
                "locations": locations,
            }
        )
    return chunks
