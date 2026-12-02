"""SQLite schema and append-only JSONL operation log replay for FS Master (P20)."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from pathlib import Path
from typing import Any

logger = logging.getLogger("fs_master.oplog")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS files (
    name TEXT PRIMARY KEY,
    size_bytes INTEGER NOT NULL,
    chunk_size_bytes INTEGER NOT NULL,
    chunk_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    committed_at REAL
);
CREATE TABLE IF NOT EXISTS chunks (
    chunk_id TEXT PRIMARY KEY,
    file_name TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL,
    sha256 TEXT,
    locations TEXT NOT NULL,
    FOREIGN KEY (file_name) REFERENCES files(name) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS servers (
    server TEXT PRIMARY KEY,
    zone TEXT NOT NULL,
    used_bytes INTEGER NOT NULL DEFAULT 0,
    chunk_ids TEXT NOT NULL DEFAULT '[]',
    last_seen REAL NOT NULL,
    state TEXT NOT NULL DEFAULT 'alive'
);
"""


def append_oplog(oplog_path: Path, op: dict[str, Any]) -> None:
    """Append a single JSON operation line and flush/fsync it to disk."""
    oplog_path.parent.mkdir(parents=True, exist_ok=True)
    with open(oplog_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(op, separators=(",", ":")) + "\n")
        f.flush()
        os.fsync(f.fileno())


def apply_op(conn: sqlite3.Connection, op: dict[str, Any]) -> None:
    """Apply one operation record idempotently to SQLite."""
    kind = op.get("op")
    if kind == "create_file":
        f_info = op["file"]
        conn.execute(
            """
            INSERT OR REPLACE INTO files
                (name, size_bytes, chunk_size_bytes, chunk_count, status, created_at, committed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                f_info["name"],
                int(f_info["size_bytes"]),
                int(f_info["chunk_size_bytes"]),
                int(f_info["chunk_count"]),
                f_info.get("status", "pending"),
                float(f_info["created_at"]),
                f_info.get("committed_at"),
            ),
        )
        conn.execute("DELETE FROM chunks WHERE file_name = ?", (f_info["name"],))
        for ch in op.get("chunks", []):
            conn.execute(
                """
                INSERT INTO chunks
                    (chunk_id, file_name, chunk_index, size_bytes, sha256, locations)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    ch["chunk_id"],
                    f_info["name"],
                    int(ch["chunk_index"]),
                    int(ch["size_bytes"]),
                    ch.get("sha256"),
                    json.dumps(ch["locations"]),
                ),
            )
    elif kind == "commit_file":
        name = op["name"]
        conn.execute(
            "UPDATE files SET status = 'complete', committed_at = ? WHERE name = ?",
            (float(op["committed_at"]), name),
        )
        for chunk_id, sha in (op.get("checksums") or {}).items():
            conn.execute(
                "UPDATE chunks SET sha256 = ? WHERE chunk_id = ? AND file_name = ?",
                (sha, chunk_id, name),
            )
    elif kind == "delete_file":
        conn.execute("DELETE FROM chunks WHERE file_name = ?", (op["name"],))
        conn.execute("DELETE FROM files WHERE name = ?", (op["name"],))
    elif kind == "update_chunk_locations":
        conn.execute(
            "UPDATE chunks SET locations = ? WHERE chunk_id = ?",
            (json.dumps(op["locations"]), op["chunk_id"]),
        )


def init_and_replay(conn: sqlite3.Connection, oplog_path: Path) -> int:
    """Initialize SQLite schema and rebuild file/chunk metadata from the JSONL op log."""
    conn.executescript(SCHEMA_SQL)
    replayed = 0
    if oplog_path.exists():
        conn.execute("DELETE FROM chunks")
        conn.execute("DELETE FROM files")
        with open(oplog_path, "r", encoding="utf-8") as f:
            for line_no, raw in enumerate(f, start=1):
                line = raw.strip()
                if not line:
                    continue
                try:
                    op = json.loads(line)
                except json.JSONDecodeError as exc:
                    logger.warning("Skipping corrupt oplog line %d: %s", line_no, exc)
                    continue
                apply_op(conn, op)
                replayed += 1
    conn.commit()
    return replayed
