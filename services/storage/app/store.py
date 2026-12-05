"""Core storage logic for Sentinel Storage Node (P14).

Pure Python – no FastAPI dependency. Importable in unit tests without
requiring fastapi to be installed on the host.
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Sentinel common – version vectors
# ---------------------------------------------------------------------------
import sys

# In dev: services/common is 3 levels up from app/store.py (services/storage/app)
# In container: PYTHONPATH=/app/services/common handles discovery
_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.versions import compare, merge  # noqa: E402

# ---------------------------------------------------------------------------
# In-memory stats counters (module-level so tests can inspect them)
# ---------------------------------------------------------------------------
_stats: dict[str, int] = {"writes": 0, "ignored_writes": 0}


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def get_db_path() -> str:
    data_dir = os.environ.get("DATA_DIR", "/data")
    return os.path.join(data_dir, "store.db")


def get_conn(db_path: str | None = None) -> sqlite3.Connection:
    """Return a SQLite connection with Row factory."""
    path = db_path or get_db_path()
    conn = sqlite3.connect(path, timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db(db_path: str | None = None) -> None:
    """Create the kv table if it doesn't exist."""
    path = db_path or get_db_path()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = get_conn(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS kv (
            key     TEXT PRIMARY KEY,
            value   TEXT,
            version TEXT NOT NULL,   -- JSON-encoded version vector
            ts      REAL NOT NULL,
            deleted INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()
    conn.close()


def row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "key": row["key"],
        "value": row["value"],
        "version": json.loads(row["version"]),
        "ts": row["ts"],
        "deleted": bool(row["deleted"]),
    }


# ---------------------------------------------------------------------------
# Business logic
# ---------------------------------------------------------------------------

def db_put(
    key: str,
    value: str,
    incoming_version: dict[str, int],
    incoming_ts: float,
    db_path: str | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Write key with version vector logic.

    Returns (applied, record_dict).

    Accept when:
    - No existing record (first write).
    - Incoming version is *after* (strictly dominates) stored.
    - Incoming is *concurrent* AND has a newer ts.
    Reject otherwise.
    """
    conn = get_conn(db_path)
    try:
        row = conn.execute("SELECT * FROM kv WHERE key=?", (key,)).fetchone()

        if row is None:
            conn.execute(
                "INSERT INTO kv (key, value, version, ts, deleted) VALUES (?,?,?,?,0)",
                (key, value, json.dumps(incoming_version), incoming_ts),
            )
            conn.commit()
            applied = True
        else:
            stored_version: dict[str, int] = json.loads(row["version"])
            rel = compare(incoming_version, stored_version)

            if rel == "after":
                applied = True
            elif rel == "concurrent" and incoming_ts > row["ts"]:
                applied = True
            else:
                applied = False

            if applied:
                merged = merge(incoming_version, stored_version)
                conn.execute(
                    "UPDATE kv SET value=?, version=?, ts=?, deleted=0 WHERE key=?",
                    (value, json.dumps(merged), incoming_ts, key),
                )
                conn.commit()

        current = conn.execute("SELECT * FROM kv WHERE key=?", (key,)).fetchone()
    finally:
        conn.close()

    if applied:
        _stats["writes"] += 1
    else:
        _stats["ignored_writes"] += 1

    return applied, row_to_dict(current)


def db_get(key: str, db_path: str | None = None) -> dict[str, Any] | None:
    """Return record dict or None if not found / deleted."""
    conn = get_conn(db_path)
    try:
        row = conn.execute("SELECT * FROM kv WHERE key=? AND deleted=0", (key,)).fetchone()
    finally:
        conn.close()
    return row_to_dict(row) if row else None


def db_list(
    after_key: str | None = None,
    limit: int = 100,
    db_path: str | None = None,
    prefix: str | None = None,
    include_values: bool = False,
) -> list[dict[str, Any]]:
    clauses: list[str] = ["deleted=0"]
    params: list[Any] = []
    if prefix:
        last_ord = ord(prefix[-1])
        if last_ord < 0x10FFFF:
            upper = prefix[:-1] + chr(last_ord + 1)
            clauses.append("key >= ? AND key < ?")
            params.extend([prefix, upper])
        else:
            clauses.append("substr(key, 1, ?) = ?")
            params.extend([len(prefix), prefix])
    if after_key:
        clauses.append("key > ?")
        params.append(after_key)

    cols = "key, value, version, ts" if include_values else "key, version, ts"
    sql = f"SELECT {cols} FROM kv WHERE {' AND '.join(clauses)} ORDER BY key LIMIT ?"
    params.append(limit)

    conn = get_conn(db_path)
    try:
        rows = conn.execute(sql, tuple(params)).fetchall()
    finally:
        conn.close()

    out: list[dict[str, Any]] = []
    for r in rows:
        item: dict[str, Any] = {
            "key": r["key"],
            "version": json.loads(r["version"]),
            "ts": r["ts"],
        }
        if include_values:
            item["value"] = r["value"]
        out.append(item)
    return out


def db_key_count(db_path: str | None = None) -> int:
    conn = get_conn(db_path)
    try:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM kv WHERE deleted=0").fetchone()
        return row["cnt"] if row else 0
    finally:
        conn.close()
