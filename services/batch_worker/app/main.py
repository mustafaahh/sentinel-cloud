"""Sentinel Batch Worker – FastAPI service and map loop on port 7310 (P23)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
import httpx

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.fsclient import FSClient  # noqa: E402

from .mapper import IntermediateStore, execute_map_task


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
    root = logging.getLogger("batch_worker")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


_configure_logging()
logger = logging.getLogger("batch_worker.main")


async def send_worker_heartbeat_once(
    client: httpx.AsyncClient,
    master_url: str,
    node_name: str,
    zone: str,
    running_tasks: int = 0,
) -> bool:
    """Send a single heartbeat from batch-worker to batch-master."""
    payload = {
        "worker": node_name,
        "zone": zone,
        "running_tasks": running_tasks,
    }
    try:
        resp = await client.post(f"{master_url.rstrip('/')}/heartbeat", json=payload)
        return resp.status_code == 200
    except Exception as exc:
        logger.debug("Worker heartbeat to %s failed: %s", master_url, exc)
        return False


async def _fetch_zone_servers(
    client: httpx.AsyncClient,
    fs_master_url: str,
    zone: str,
) -> set[str]:
    try:
        resp = await client.get(f"{fs_master_url.rstrip('/')}/cluster")
        if resp.status_code == 200:
            return {
                s["server"]
                for s in resp.json().get("servers", [])
                if s.get("zone") == zone and s.get("state") == "alive"
            }
    except Exception:
        pass
    return set()


async def poll_and_run_once(
    master_client: httpx.AsyncClient,
    master_url: str,
    fs_client: FSClient,
    inter_store: IntermediateStore,
    node_name: str,
    zone: str,
    worker_port: int,
    fs_master_url: str,
    state_counters: dict[str, int] | None = None,
) -> bool:
    """Pull one task from batch-master, run map, and report done/failed. Returns True if a task ran."""
    base = master_url.rstrip("/")
    try:
        resp = await master_client.get(
            f"{base}/tasks/next", params={"worker": node_name, "zone": zone}
        )
        if resp.status_code != 200:
            return False
        task = resp.json().get("task")
    except Exception as exc:
        logger.debug("Failed to poll %s/tasks/next: %s", base, exc)
        return False

    if not task:
        return False

    task_id = task["task_id"]
    if state_counters is not None:
        state_counters["running_tasks"] = 1
    try:
        pref_servers = await _fetch_zone_servers(master_client, fs_master_url, zone)
        outputs = await asyncio.to_thread(
            execute_map_task,
            task,
            fs_client,
            inter_store,
            node_name,
            worker_port,
            pref_servers or None,
        )
        await master_client.post(
            f"{base}/tasks/{task_id}/done", json={"outputs": outputs}
        )
        if state_counters is not None:
            state_counters["completed_tasks"] += 1
        logger.info(
            "Completed %s (chunk=%s, locality_hit=%s)",
            task_id,
            task.get("chunk_id"),
            task.get("locality_hit"),
        )
    except Exception as exc:
        logger.warning("Task %s failed: %s", task_id, exc)
        try:
            await master_client.post(
                f"{base}/tasks/{task_id}/failed", json={"error": str(exc)}
            )
        except Exception:
            pass
    finally:
        if state_counters is not None:
            state_counters["running_tasks"] = 0
    return True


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
        else float(os.environ.get("POLL_INTERVAL_S", "0.5"))
    )
    counters = {"running_tasks": 0, "completed_tasks": 0}

    async def _heartbeat_loop(hb_client: httpx.AsyncClient) -> None:
        while True:
            await send_worker_heartbeat_once(
                hb_client,
                resolved_batch,
                resolved_node,
                resolved_zone,
                running_tasks=counters["running_tasks"],
            )
            await asyncio.sleep(hb_interval)

    async def _work_loop(
        active_store: IntermediateStore,
        master_client: httpx.AsyncClient,
        fs_client: FSClient,
    ) -> None:
        # Let initial heartbeat register before polling
        await asyncio.sleep(0.2)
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

        app_instance.state.inter_store = active_store
        logger.info("Batch Worker started (node=%s, zone=%s)", resolved_node, resolved_zone)
        hb_task = asyncio.create_task(_heartbeat_loop(hb_client))
        work_task = asyncio.create_task(_work_loop(active_store, master_client, fs_client))
        yield
        hb_task.cancel()
        work_task.cancel()
        for t in (hb_task, work_task):
            try:
                await t
            except asyncio.CancelledError:
                pass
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
