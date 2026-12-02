"""Metadata store for Sentinel FS Master backed by SQLite and JSONL op log (P20)."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.config import get_fs_config  # noqa: E402

from .cluster import (
    build_cluster_status_locked,
    record_heartbeat_locked,
    refresh_servers_locked,
)
from .oplog import append_oplog, apply_op, init_and_replay
from .planner import plan_file_chunks


class FileAlreadyExistsError(Exception):
    """Raised when creating a file whose name already exists."""


class FileNotFoundInStoreError(Exception):
    """Raised when accessing or mutating a missing file."""


class NoChunkServersError(Exception):
    """Raised when no alive chunk servers are available for placement."""


def get_data_dir() -> str:
    return os.environ.get("DATA_DIR", "/data")


def _validate_file_name(name: str) -> str:
    cleaned = name.strip().strip("/")
    if not cleaned:
        raise ValueError("File name must not be empty")
    if any(part in ("", ".", "..") for part in cleaned.split("/")):
        raise ValueError(f"Invalid file name: '{name}'")
    return cleaned


class FSMasterStore:
    """Thread-safe metadata store backed by SQLite and an append-only JSONL op log."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        config_path: str | Path | None = None,
        heartbeat_timeout_s: float | None = None,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        fs_cfg = get_fs_config(config_path)
        self.chunk_size_kb: int = fs_cfg["chunk_size_kb"]
        self.replication: int = fs_cfg["replication"]
        self.chunk_size_bytes: int = self.chunk_size_kb * 1024
        self.heartbeat_timeout_s: float = (
            heartbeat_timeout_s
            if heartbeat_timeout_s is not None
            else float(os.environ.get("FS_HEARTBEAT_TIMEOUT_S", "6.0"))
        )
        base_dir = Path(data_dir) if data_dir is not None else Path(get_data_dir())
        self.db_path: Path = base_dir / "fs_master.db"
        self.oplog_path: Path = base_dir / "fs_oplog.jsonl"
        self._time_fn = time_fn
        self._lock = threading.RLock()
        self.replayed_ops: int = self.replay_from_log()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def replay_from_log(self) -> int:
        """Create schema if needed and rebuild state from the append-only op log."""
        with self._lock:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = self._connect()
            try:
                return init_and_replay(conn, self.oplog_path)
            finally:
                conn.close()

    def refresh_server_states(self) -> int:
        """Mark servers without a heartbeat for >= heartbeat_timeout_s as dead."""
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                changed = refresh_servers_locked(conn, now, self.heartbeat_timeout_s)
                if changed:
                    conn.commit()
                return changed
            finally:
                conn.close()

    @staticmethod
    def _serialize_chunk(row: sqlite3.Row) -> dict[str, Any]:
        cid = row["chunk_id"]
        sz = row["size_bytes"]
        return {
            "chunk_id": cid,
            "id": cid,
            "index": row["chunk_index"],
            "size_bytes": sz,
            "size": sz,
            "sha256": row["sha256"],
            "locations": json.loads(row["locations"]),
        }

    @staticmethod
    def _serialize_file(
        row: sqlite3.Row, chunks: list[dict[str, Any]] | None = None
    ) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": row["name"],
            "size_bytes": row["size_bytes"],
            "chunk_size_bytes": row["chunk_size_bytes"],
            "chunk_count": row["chunk_count"],
            "status": row["status"],
            "created_at": row["created_at"],
            "committed_at": row["committed_at"],
        }
        if chunks is not None:
            data["chunks"] = chunks
        return data

    def _fetch_file_locked(self, conn: sqlite3.Connection, name: str) -> dict[str, Any]:
        f_row = conn.execute("SELECT * FROM files WHERE name = ?", (name,)).fetchone()
        if f_row is None:
            raise FileNotFoundInStoreError(f"File '{name}' not found")
        c_rows = conn.execute(
            "SELECT * FROM chunks WHERE file_name = ? ORDER BY chunk_index ASC",
            (name,),
        ).fetchall()
        return self._serialize_file(f_row, [self._serialize_chunk(r) for r in c_rows])

    def create_file(self, name: str, size_bytes: int) -> dict[str, Any]:
        """Plan chunks across distinct zones (least used first) and persist atomically."""
        clean_name = _validate_file_name(name)
        if size_bytes < 0:
            raise ValueError("size_bytes must be non-negative")

        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                refresh_servers_locked(conn, now, self.heartbeat_timeout_s)
                if conn.execute("SELECT 1 FROM files WHERE name = ?", (clean_name,)).fetchone():
                    raise FileAlreadyExistsError(f"File '{clean_name}' already exists")

                alive_rows = conn.execute(
                    "SELECT server, zone, used_bytes FROM servers WHERE state = 'alive' ORDER BY server"
                ).fetchall()
                alive_servers = [dict(r) for r in alive_rows]
                if not alive_servers and size_bytes > 0:
                    raise NoChunkServersError("No alive chunk servers available")

                planned_chunks = plan_file_chunks(
                    file_name=clean_name,
                    size_bytes=size_bytes,
                    chunk_size_bytes=self.chunk_size_bytes,
                    replication=self.replication,
                    alive_servers=alive_servers,
                )
                op = {
                    "op": "create_file",
                    "ts": now,
                    "file": {
                        "name": clean_name,
                        "size_bytes": size_bytes,
                        "chunk_size_bytes": self.chunk_size_bytes,
                        "chunk_count": len(planned_chunks),
                        "status": "pending",
                        "created_at": now,
                        "committed_at": None,
                    },
                    "chunks": planned_chunks,
                }
                append_oplog(self.oplog_path, op)
                apply_op(conn, op)
                conn.commit()
                return self._fetch_file_locked(conn, clean_name)
            finally:
                conn.close()

    def commit_file(self, name: str, checksums: dict[str, str] | list[str]) -> dict[str, Any]:
        """Record chunk SHA-256 checksums and mark file complete."""
        clean_name = _validate_file_name(name)
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                existing = self._fetch_file_locked(conn, clean_name)
                chunks = existing["chunks"]
                by_id = {c["chunk_id"]: c for c in chunks}
                by_idx = {str(c["index"]): c["chunk_id"] for c in chunks}

                resolved: dict[str, str] = {}
                if isinstance(checksums, list):
                    if len(checksums) != len(chunks):
                        raise ValueError(f"Expected {len(chunks)} checksums, got {len(checksums)}")
                    for idx, sha in enumerate(checksums):
                        resolved[chunks[idx]["chunk_id"]] = str(sha)
                elif isinstance(checksums, dict):
                    for key, sha in checksums.items():
                        k_str = str(key)
                        if k_str in by_id:
                            resolved[k_str] = str(sha)
                        elif k_str in by_idx:
                            resolved[by_idx[k_str]] = str(sha)
                        else:
                            raise ValueError(f"Unknown chunk key '{key}' for file '{clean_name}'")

                op = {
                    "op": "commit_file",
                    "ts": now,
                    "name": clean_name,
                    "checksums": resolved,
                    "committed_at": now,
                }
                append_oplog(self.oplog_path, op)
                apply_op(conn, op)
                conn.commit()
                return self._fetch_file_locked(conn, clean_name)
            finally:
                conn.close()

    def list_files(self) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM files ORDER BY created_at ASC, name ASC"
                ).fetchall()
                return [self._serialize_file(r) for r in rows]
            finally:
                conn.close()

    def get_file(self, name: str) -> dict[str, Any]:
        clean_name = _validate_file_name(name)
        with self._lock:
            conn = self._connect()
            try:
                return self._fetch_file_locked(conn, clean_name)
            finally:
                conn.close()

    def delete_file(self, name: str) -> dict[str, Any]:
        clean_name = _validate_file_name(name)
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                self._fetch_file_locked(conn, clean_name)
                op = {"op": "delete_file", "ts": now, "name": clean_name}
                append_oplog(self.oplog_path, op)
                apply_op(conn, op)
                conn.commit()
                return {"status": "deleted", "name": clean_name}
            finally:
                conn.close()

    def record_heartbeat(
        self,
        server: str,
        zone: str,
        used_bytes: int,
        chunk_ids: list[str],
        corrupt_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                return record_heartbeat_locked(
                    conn, server, zone, used_bytes, chunk_ids, now, corrupt_ids=corrupt_ids
                )
            finally:
                conn.close()

    def record_replicated_chunk(
        self, chunk_id: str, target_server: str, size_bytes: int
    ) -> list[str]:
        """Record a newly replicated chunk on ``target_server`` and update chunk locations."""
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                srv_row = conn.execute(
                    "SELECT chunk_ids, used_bytes FROM servers WHERE server = ?",
                    (target_server,),
                ).fetchone()
                if srv_row is not None:
                    cids = set(json.loads(srv_row["chunk_ids"]))
                    new_used = int(srv_row["used_bytes"])
                    if chunk_id not in cids:
                        cids.add(chunk_id)
                        new_used += int(size_bytes)
                    conn.execute(
                        "UPDATE servers SET chunk_ids = ?, used_bytes = ? WHERE server = ?",
                        (json.dumps(sorted(cids)), new_used, target_server),
                    )

                alive_rows = conn.execute(
                    "SELECT server, chunk_ids FROM servers WHERE state = 'alive'"
                ).fetchall()
                alive_holders = {
                    r["server"]
                    for r in alive_rows
                    if chunk_id in json.loads(r["chunk_ids"])
                }
                alive_holders.add(target_server)

                c_row = conn.execute(
                    "SELECT locations FROM chunks WHERE chunk_id = ?", (chunk_id,)
                ).fetchone()
                if c_row is None:
                    conn.commit()
                    return sorted(alive_holders)

                old_locs = json.loads(c_row["locations"])
                updated_locs = [loc for loc in old_locs if loc in alive_holders]
                for holder in sorted(alive_holders):
                    if holder not in updated_locs:
                        updated_locs.append(holder)

                op = {
                    "op": "update_chunk_locations",
                    "ts": now,
                    "chunk_id": chunk_id,
                    "locations": updated_locs,
                }
                append_oplog(self.oplog_path, op)
                apply_op(conn, op)
                conn.commit()
                return updated_locs
            finally:
                conn.close()

    def get_cluster_status(self) -> dict[str, Any]:
        with self._lock:
            now = self._time_fn()
            conn = self._connect()
            try:
                return build_cluster_status_locked(
                    conn,
                    now=now,
                    heartbeat_timeout_s=self.heartbeat_timeout_s,
                    replication=self.replication,
                    chunk_size_kb=self.chunk_size_kb,
                )
            finally:
                conn.close()
