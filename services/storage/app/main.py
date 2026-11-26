"""Sentinel Storage Node – FastAPI entry point (P14).

SQLite-backed versioned key-value store. Wraps the pure-Python store module.
Environment variables: NODE_NAME, DATA_DIR.
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from app.store import (
    _stats,
    db_get,
    db_key_count,
    db_list,
    db_put,
    init_db,
)
from app.sync import _sync_stats, sync_loop

NODE_NAME: str = os.environ.get("NODE_NAME", "storage-1")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    sync_task = asyncio.create_task(sync_loop(node_name=NODE_NAME))
    yield
    sync_task.cancel()
    try:
        await sync_task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Sentinel Storage Node", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------

class PutRequest(BaseModel):
    value: str
    version: dict[str, int]
    ts: float


class PutResponse(BaseModel):
    applied: bool
    record: dict[str, Any]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "healthy", "node": NODE_NAME}


@app.get("/admin/stats")
async def admin_stats():
    return {
        "node": NODE_NAME,
        "key_count": db_key_count(),
        "writes": _stats["writes"],
        "ignored_writes": _stats["ignored_writes"],
        "syncs": _sync_stats["syncs"],
        "keys_pulled": _sync_stats["keys_pulled"],
        "keys_pushed": _sync_stats["keys_pushed"],
    }


@app.get("/store")
async def list_keys(
    after_key: str | None = Query(default=None, alias="after_key"),
    limit: int = Query(default=100, ge=1, le=1000),
):
    return {"keys": db_list(after_key=after_key, limit=limit)}


@app.get("/store/{key}")
async def get_key(key: str):
    record = db_get(key)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Key '{key}' not found")
    return record


@app.put("/store/{key}", response_model=PutResponse)
async def put_key(key: str, body: PutRequest):
    applied, record = db_put(key, body.value, body.version, body.ts)
    return PutResponse(applied=applied, record=record)
