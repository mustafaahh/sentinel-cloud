"""Sentinel Batch Worker – FastAPI service and map/reduce loop on port 7310 (P23/P24)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path
import sys
from typing import Any

from fastapi import FastAPI, HTTPException
import httpx

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.fsclient import FSClient  # noqa: E402

from .mapper import IntermediateStore
from .runner import configure_logging, logger, poll_and_run_once, send_worker_heartbeat_once

configure_logging()


def create_app(
    inter_store: IntermediateStore | None = None,
    node_name: str | None = None,
    zone: str | None = None,
    batch_master_url: str | None = None,
    fs_master_url: str | None = None,
    heartbeat_interval_s: float | None = None,
    poll_interval_s: float | None = None,
    fs_transport: httpx.BaseTransport | None = None,
    master_transport: httpx.AsyncBaseTransport | None = None,
    inter_transport: httpx.BaseTransport | None = None,
) -> FastAPI:
    """Create the Batch Worker FastAPI application."""
    resolved_node = node_name or os.environ.get("NODE_NAME", "worker-1")
    resolved_zone = zone or os.environ.get("ZONE", "zone-a")
    resolved_batch = (
        batch_master_url or os.environ.get("BATCH_MASTER_URL", "http://batch-master:7300")
    ).rstrip("/")
    resolved_fs = (
        fs_master_url or os.environ.get("FS_MASTER_URL", "http://fs-master:7100")
    ).rstrip("/")
    resolved_port = int(os.environ.get("WORKER_PORT", "7310"))
    hb_interval = (
        heartbeat_interval_s
        if heartbeat_interval_s is not None
        else float(os.environ.get("HEARTBEAT_INTERVAL_S", "2.0"))
    )
    task_poll_interval = (
        poll_interval_s
        if poll_interval_s is not None
        else float(os.environ.get("POLL_INTERVAL_S", "0.1"))
    )
    counters = {"running_tasks": 0, "completed_tasks": 0}
    cancelled_attempts: set[str] = set()
    zone_cache: dict[str, Any] = {}

    async def _heartbeat_loop(hb_client: httpx.AsyncClient) -> None:
        while True:
            await send_worker_heartbeat_once(
                hb_client,
                resolved_batch,
                resolved_node,
                resolved_zone,
                running_tasks=counters["running_tasks"],
                cancelled_attempts=cancelled_attempts,
            )
            await asyncio.sleep(hb_interval)

    async def _work_loop(
        active_store: IntermediateStore,
        master_client: httpx.AsyncClient,
        fs_client: FSClient,
        inter_client: httpx.Client,
    ) -> None:
        await asyncio.sleep(0.1)
        while True:
            ran = await poll_and_run_once(
                master_client=master_client,
                master_url=resolved_batch,
                fs_client=fs_client,
                inter_store=active_store,
                node_name=resolved_node,
                zone=resolved_zone,
                worker_port=resolved_port,
                fs_master_url=resolved_fs,
                state_counters=counters,
                cancelled_attempts=cancelled_attempts,
                inter_transport=inter_transport,
                master_transport=master_transport,
                zone_cache=zone_cache,
                inter_client=inter_client,
            )
            if not ran:
                await asyncio.sleep(task_poll_interval)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_store = inter_store or IntermediateStore()
        client_kwargs: dict[str, Any] = {"timeout": httpx.Timeout(10.0, connect=2.0)}
        if master_transport is not None:
            client_kwargs["transport"] = master_transport
        master_client = httpx.AsyncClient(**client_kwargs)
        hb_client = httpx.AsyncClient(**client_kwargs)
        fs_client = FSClient(master_url=resolved_fs, transport=fs_transport)
        inter_kwargs: dict[str, Any] = {"timeout": httpx.Timeout(10.0, connect=2.0)}
        if inter_transport is not None:
            inter_kwargs["transport"] = inter_transport
        inter_client = httpx.Client(**inter_kwargs)

        app_instance.state.inter_store = active_store
        logger.info("Batch Worker started (node=%s, zone=%s)", resolved_node, resolved_zone)
        hb_task = asyncio.create_task(_heartbeat_loop(hb_client))
        work_task = asyncio.create_task(
            _work_loop(active_store, master_client, fs_client, inter_client)
        )
        yield
        hb_task.cancel()
        work_task.cancel()
        for t in (hb_task, work_task):
            try:
                await t
            except asyncio.CancelledError:
                pass
        inter_client.close()
        fs_client.close()
        await master_client.aclose()
        await hb_client.aclose()

    application = FastAPI(title="Sentinel Batch Worker", lifespan=lifespan)

    def _get_store() -> IntermediateStore:
        st = getattr(application.state, "inter_store", None)
        if st is None:
            st = inter_store or IntermediateStore()
            application.state.inter_store = st
        return st

    @application.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "healthy",
            "service": "batch-worker",
            "node": resolved_node,
            "zone": resolved_zone,
            "running_tasks": counters["running_tasks"],
            "completed_tasks": counters["completed_tasks"],
        }

    @application.get("/inter/{job_id}/{task_id}/{part}")
    async def get_intermediate(job_id: str, task_id: str, part: int) -> dict[str, Any]:
        try:
            return _get_store().read_partition(job_id, task_id, part)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return application


app = create_app()
