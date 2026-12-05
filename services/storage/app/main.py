"""Sentinel Storage Node – FastAPI entry point (P14/P16/P17).

SQLite-backed versioned key-value store. Wraps the pure-Python store module.
Environment variables: NODE_NAME, DATA_DIR.
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.store import (
    _stats,
    db_get,
    db_key_count,
    db_list,
    db_put,
    init_db,
)
from app.sync import _sync_stats, set_blocked_peers, sync_loop

NODE_NAME: str = os.environ.get("NODE_NAME", "storage-1")

_blocked_nodes: set[str] = set()


def get_blocked_nodes() -> set[str]:
    return set(_blocked_nodes)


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
# Partition middleware: refuse requests from blocked peers with HTTP 503
# ---------------------------------------------------------------------------

@app.middleware("http")
async def partition_filter_middleware(request: Request, call_next):
    # Only filter store endpoints
    if request.url.path.startswith("/store"):
        caller = request.headers.get("X-Node") or request.headers.get("X-From-Node")
        if caller and caller in _blocked_nodes:
            return JSONResponse(
                status_code=503,
                content={"error": f"Node {NODE_NAME} partitioned from {caller}"},
            )
    return await call_next(request)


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


class PartitionRequest(BaseModel):
    blocked: list[str] = []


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


@app.post("/admin/partition")
async def set_partition_config(body: PartitionRequest):
    global _blocked_nodes
    _blocked_nodes = set(body.blocked)
    set_blocked_peers(_blocked_nodes)
    return {"node": NODE_NAME, "blocked": list(_blocked_nodes)}


@app.get("/admin/partition")
async def get_partition_config():
    return {"node": NODE_NAME, "blocked": list(_blocked_nodes)}


@app.get("/store")
async def list_keys(
    prefix: str | None = Query(default=None, alias="prefix"),
    after_key: str | None = Query(default=None, alias="after_key"),
    limit: int = Query(default=100, ge=1, le=1000),
    include_values: bool = Query(default=False, alias="include_values"),
):
    return {
        "keys": db_list(
            after_key=after_key,
            limit=limit,
            prefix=prefix,
            include_values=include_values,
        )
    }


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
