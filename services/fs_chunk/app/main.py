"""Sentinel FS Chunk Server – FastAPI service on port 7200 (P21)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel

from .chunk_store import (
    ChecksumMismatchError,
    ChunkDiskStore,
    ChunkNotFoundError,
    PipelineReplicationError,
    replicate_chunk,
    store_and_forward,
)


class _JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage(),
            }
        )


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonLogFormatter())
    root = logging.getLogger("fs_chunk")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


_configure_logging()
logger = logging.getLogger("fs_chunk.main")


class ReplicateRequest(BaseModel):
    to: str


async def send_heartbeat_once(
    store: ChunkDiskStore,
    client: httpx.AsyncClient,
    master_url: str,
    node_name: str,
    zone: str,
) -> bool:
    """Send a single heartbeat with current chunk inventory and any corrupt IDs to fs-master."""
    inv = store.inventory()
    corrupt_ids = store.peek_corrupt_ids()
    payload = {
        "server": node_name,
        "zone": zone,
        "used_bytes": inv["used_bytes"],
        "chunk_ids": inv["chunk_ids"],
        "corrupt_ids": corrupt_ids,
    }
    try:
        resp = await client.post(f"{master_url.rstrip('/')}/heartbeat", json=payload)
        if resp.status_code == 200:
            if corrupt_ids:
                store.ack_corrupt_ids(corrupt_ids)
            return True
        return False
    except Exception as exc:
        logger.debug("Heartbeat to %s failed: %s", master_url, exc)
        return False


def create_app(
    store: ChunkDiskStore | None = None,
    node_name: str | None = None,
    zone: str | None = None,
    master_url: str | None = None,
    heartbeat_interval_s: float | None = None,
    scrub_interval_s: float | None = None,
    forward_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Create the FS Chunk Server FastAPI app."""
    resolved_node = node_name or os.environ.get("NODE_NAME", "chunk-1")
    resolved_zone = zone or os.environ.get("ZONE", "zone-a")
    resolved_master = master_url or os.environ.get("FS_MASTER_URL", "http://fs-master:7100")
    resolved_port = int(os.environ.get("CHUNK_PORT", "7200"))
    hb_interval = (
        heartbeat_interval_s
        if heartbeat_interval_s is not None
        else float(os.environ.get("HEARTBEAT_INTERVAL_S", "2.0"))
    )
    scrub_interval = (
        scrub_interval_s
        if scrub_interval_s is not None
        else float(os.environ.get("SCRUB_INTERVAL_S", "30.0"))
    )

    async def _heartbeat_loop(active_store: ChunkDiskStore, hb_client: httpx.AsyncClient) -> None:
        while True:
            await send_heartbeat_once(
                active_store, hb_client, resolved_master, resolved_node, resolved_zone
            )
            await asyncio.sleep(hb_interval)

    async def _scrubber_loop(active_store: ChunkDiskStore) -> None:
        while True:
            await asyncio.sleep(scrub_interval)
            try:
                corrupt = await asyncio.to_thread(active_store.scrub)
                if corrupt:
                    logger.warning(
                        "Scrubber on %s detected corrupt chunks: %s",
                        resolved_node,
                        corrupt,
                    )
            except Exception as exc:
                logger.warning("Scrubber error on %s: %s", resolved_node, exc)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_store = store or ChunkDiskStore()
        client_kwargs: dict[str, Any] = {"timeout": httpx.Timeout(10.0, connect=2.0)}
        if forward_transport is not None:
            client_kwargs["transport"] = forward_transport
        fwd_client = httpx.AsyncClient(**client_kwargs)
        hb_client = httpx.AsyncClient(timeout=httpx.Timeout(2.0, connect=1.0))

        app_instance.state.store = active_store
        app_instance.state.fwd_client = fwd_client
        logger.info("FS Chunk Server started (node=%s, zone=%s)", resolved_node, resolved_zone)
        hb_task = asyncio.create_task(_heartbeat_loop(active_store, hb_client))
        scrub_task = asyncio.create_task(_scrubber_loop(active_store))
        yield
        hb_task.cancel()
        scrub_task.cancel()
        for t in (hb_task, scrub_task):
            try:
                await t
            except asyncio.CancelledError:
                pass
        await fwd_client.aclose()
        await hb_client.aclose()

    application = FastAPI(title="Sentinel FS Chunk Server", lifespan=lifespan)

    def _get_store() -> ChunkDiskStore:
        st = getattr(application.state, "store", None)
        if st is None:
            st = store or ChunkDiskStore()
            application.state.store = st
        return st

    @application.get("/health")
    async def health() -> dict[str, Any]:
        inv = _get_store().inventory()
        return {
            "status": "healthy",
            "service": "fs-chunk",
            "node": resolved_node,
            "zone": resolved_zone,
            "chunk_count": inv["chunk_count"],
            "used_bytes": inv["used_bytes"],
        }

    @application.put("/chunk/{chunk_id}")
    async def put_chunk(
        chunk_id: str,
        request: Request,
        x_sha256: str | None = Header(default=None, alias="X-Sha256"),
        x_forward_to: str | None = Header(default=None, alias="X-Forward-To"),
    ) -> dict[str, Any]:
        data = await request.body()
        fwd_client = getattr(application.state, "fwd_client", None)
        try:
            res = await store_and_forward(
                store=_get_store(),
                chunk_id=chunk_id,
                data=data,
                expected_sha256=x_sha256,
                forward_to=x_forward_to,
                node_name=resolved_node,
                default_port=resolved_port,
                client=fwd_client,
            )
            logger.info("Stored chunk %s (%d bytes)", chunk_id, len(data))
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ChecksumMismatchError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except PipelineReplicationError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @application.get("/chunk/{chunk_id}")
    async def get_chunk(chunk_id: str) -> Response:
        try:
            data, sha = _get_store().get_chunk(chunk_id)
            return Response(
                content=data,
                media_type="application/octet-stream",
                headers={"X-Sha256": sha, "X-Node": resolved_node},
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ChunkNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.delete("/chunk/{chunk_id}")
    async def delete_chunk(chunk_id: str) -> dict[str, Any]:
        try:
            _get_store().delete_chunk(chunk_id)
            logger.info("Deleted chunk %s", chunk_id)
            return {"status": "deleted", "chunk_id": chunk_id, "node": resolved_node}
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ChunkNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/chunk/{chunk_id}/replicate")
    async def post_replicate_chunk(chunk_id: str, body: ReplicateRequest) -> dict[str, Any]:
        fwd_client = getattr(application.state, "fwd_client", None)
        try:
            res = await replicate_chunk(
                store=_get_store(),
                chunk_id=chunk_id,
                target=body.to,
                node_name=resolved_node,
                default_port=resolved_port,
                client=fwd_client,
            )
            logger.info("Replicated chunk %s to %s", chunk_id, body.to)
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ChunkNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PipelineReplicationError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    return application


app = create_app()
