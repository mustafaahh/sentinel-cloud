"""Chunk server heartbeat tracking and cluster health reporting for FS Master (P20)."""

from __future__ import annotations

import json
import sqlite3
from typing import Any


def refresh_servers_locked(
    conn: sqlite3.Connection, now: float, heartbeat_timeout_s: float
) -> int:
    """Mark servers with stale heartbeats as dead."""
    cutoff = now - heartbeat_timeout_s
    cur = conn.execute(
        "UPDATE servers SET state = 'dead' WHERE state != 'dead' AND last_seen <= ?",
        (cutoff,),
    )
    return cur.rowcount


def record_heartbeat_locked(
    conn: sqlite3.Connection,
    server: str,
    zone: str,
    used_bytes: int,
    chunk_ids: list[str],
    now: float,
    corrupt_ids: list[str] | None = None,
) -> dict[str, Any]:
    """Upsert chunk server liveness, disk usage, and reported chunk inventory."""
    srv = server.strip()
    zn = zone.strip()
    if not srv or not zn:
        raise ValueError("server and zone must be non-empty")
    if used_bytes < 0:
        raise ValueError("used_bytes must be non-negative")

    corrupt_set = {str(c) for c in (corrupt_ids or []) if str(c).strip()}
    unique_chunks = sorted({str(c) for c in chunk_ids} - corrupt_set)
    conn.execute(
        """
        INSERT INTO servers (server, zone, used_bytes, chunk_ids, last_seen, state)
        VALUES (?, ?, ?, ?, ?, 'alive')
        ON CONFLICT(server) DO UPDATE SET
            zone = excluded.zone,
            used_bytes = excluded.used_bytes,
            chunk_ids = excluded.chunk_ids,
            last_seen = excluded.last_seen,
            state = 'alive'
        """,
        (srv, zn, int(used_bytes), json.dumps(unique_chunks), now),
    )
    conn.commit()
    return {
        "status": "ok",
        "server": srv,
        "zone": zn,
        "state": "alive",
        "used_bytes": int(used_bytes),
        "chunk_count": len(unique_chunks),
        "corrupt_ids": sorted(corrupt_set),
        "last_seen": now,
    }


def build_cluster_status_locked(
    conn: sqlite3.Connection,
    now: float,
    heartbeat_timeout_s: float,
    replication: int,
    chunk_size_kb: int,
) -> dict[str, Any]:
    """Refresh server states and compute per-server and per-chunk replica status."""
    if refresh_servers_locked(conn, now, heartbeat_timeout_s):
        conn.commit()

    srv_rows = conn.execute("SELECT * FROM servers ORDER BY server ASC").fetchall()
    servers: list[dict[str, Any]] = []
    alive_holders: dict[str, list[str]] = {}
    alive_set: set[str] = set()

    for r in srv_rows:
        cids = json.loads(r["chunk_ids"])
        state = r["state"]
        if state == "alive":
            alive_set.add(r["server"])
            for cid in cids:
                alive_holders.setdefault(cid, []).append(r["server"])
        servers.append(
            {
                "server": r["server"],
                "zone": r["zone"],
                "state": state,
                "used_bytes": r["used_bytes"],
                "used": r["used_bytes"],
                "chunk_count": len(cids),
                "last_seen": r["last_seen"],
            }
        )

    chunk_rows = conn.execute(
        "SELECT chunk_id, file_name, locations FROM chunks ORDER BY file_name, chunk_index"
    ).fetchall()
    chunks_detail: dict[str, dict[str, Any]] = {}
    replica_counts: dict[str, int] = {}
    under_replicated: list[str] = []

    for r in chunk_rows:
        cid = r["chunk_id"]
        planned = json.loads(r["locations"])
        actual_servers = sorted(alive_holders.get(cid, []))
        actual_count = len(actual_servers)
        chunks_detail[cid] = {
            "file_name": r["file_name"],
            "planned_replicas": len(planned),
            "alive_planned_replicas": sum(1 for loc in planned if loc in alive_set),
            "actual_replicas": actual_count,
            "locations": planned,
            "actual_servers": actual_servers,
        }
        replica_counts[cid] = actual_count
        if actual_count < replication:
            under_replicated.append(cid)

    alive_count = len(alive_set)
    return {
        "servers": servers,
        "alive_count": alive_count,
        "dead_count": len(servers) - alive_count,
        "replication": replication,
        "chunk_size_kb": chunk_size_kb,
        "chunks": chunks_detail,
        "chunk_replica_counts": replica_counts,
        "under_replicated_count": len(under_replicated),
        "under_replicated_chunks": under_replicated,
    }
