"""Sentinel Batch Master – FastAPI service on port 7300 (P23)."""

from __future__ import annotations

from contextlib import asynccontextmanager
import json
import logging
import os
from typing import Any
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Query
import httpx
from pydantic import BaseModel, Field

from .tracker import (
    BatchTracker,
    InputFileNotFoundError,
    JobNotFoundError,
    TaskNotFoundError,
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
    root = logging.getLogger("batch_master")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


_configure_logging()
logger = logging.getLogger("batch_master.main")


class CreateJobRequest(BaseModel):
    type: str = "wordcount"
    input: str
    reducers: int = Field(default=2, ge=1)


class TaskDoneRequest(BaseModel):
    outputs: list[dict[str, Any]] | dict[str, Any] = Field(default_factory=list)


class TaskFailedRequest(BaseModel):
    error: str = "task failed"


class WorkerHeartbeatRequest(BaseModel):
    worker: str
    zone: str
    running_tasks: int = Field(default=0, ge=0)


def create_app(
    tracker: BatchTracker | None = None,
    fs_master_url: str | None = None,
    fs_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Create the Batch Master FastAPI application."""
    resolved_fs = (
        fs_master_url or os.environ.get("FS_MASTER_URL", "http://fs-master:7100")
    ).rstrip("/")

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_tracker = tracker or BatchTracker()
        client_kwargs: dict[str, Any] = {"timeout": httpx.Timeout(10.0, connect=2.0)}
        if fs_transport is not None:
            client_kwargs["transport"] = fs_transport
        fs_client = httpx.AsyncClient(**client_kwargs)

        app_instance.state.tracker = active_tracker
        app_instance.state.fs_client = fs_client
        logger.info("Batch Master started (fs_master=%s)", resolved_fs)
        yield
        await fs_client.aclose()

    application = FastAPI(title="Sentinel Batch Master", lifespan=lifespan)

    def _get_tracker() -> BatchTracker:
        tr = getattr(application.state, "tracker", None)
        if tr is None:
            tr = tracker or BatchTracker()
            application.state.tracker = tr
        return tr

    async def _fetch_fs_input(input_name: str) -> tuple[dict[str, Any], dict[str, str]]:
        encoded = quote(input_name.strip("/"), safe="/")
        own_client = getattr(application.state, "fs_client", None) is None
        client_kwargs: dict[str, Any] = {"timeout": httpx.Timeout(10.0, connect=2.0)}
        if fs_transport is not None:
            client_kwargs["transport"] = fs_transport
        client = getattr(application.state, "fs_client", None) or httpx.AsyncClient(**client_kwargs)
        try:
            file_resp = await client.get(f"{resolved_fs}/files/{encoded}")
            if file_resp.status_code == 404:
                raise InputFileNotFoundError(f"Input file '{input_name}' not found in fs-master")
            if file_resp.status_code != 200:
                raise RuntimeError(
                    f"fs-master /files/{encoded} returned {file_resp.status_code}: {file_resp.text}"
                )
            file_meta = file_resp.json()

            server_zones: dict[str, str] = {}
            try:
                cl_resp = await client.get(f"{resolved_fs}/cluster")
                if cl_resp.status_code == 200:
                    for srv in cl_resp.json().get("servers", []):
                        server_zones[srv["server"]] = srv["zone"]
            except Exception as exc:
                logger.warning("Failed to fetch fs-master /cluster zones: %s", exc)

            return file_meta, server_zones
        finally:
            if own_client:
                await client.aclose()

    @application.get("/health")
    async def health() -> dict[str, Any]:
        tr = _get_tracker()
        jobs = tr.list_jobs()
        workers = tr.get_workers()
        return {
            "status": "healthy",
            "service": "batch-master",
            "jobs_count": len(jobs),
            "alive_workers": workers["alive_count"],
            "dead_workers": workers["dead_count"],
        }

    @application.post("/jobs")
    async def create_job(body: CreateJobRequest) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            file_meta, server_zones = await _fetch_fs_input(body.input)
            job = tr.create_job(
                job_type=body.type,
                input_name=body.input,
                reducers=body.reducers,
                file_meta=file_meta,
                server_zones=server_zones,
            )
            logger.info(
                "Created job %s (type=%s, input=%s, map_tasks=%d, reducers=%d)",
                job["job_id"],
                job["type"],
                job["input"],
                job["map_total"],
                job["reducers"],
            )
            return job
        except InputFileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc

    @application.get("/jobs")
    async def list_jobs() -> dict[str, Any]:
        jobs = _get_tracker().list_jobs()
        return {"jobs": jobs, "count": len(jobs)}

    @application.get("/jobs/{job_id}")
    async def get_job(job_id: str) -> dict[str, Any]:
        try:
            return _get_tracker().get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.get("/tasks/next")
    async def next_task(
        worker: str = Query(...),
        zone: str | None = Query(default=None),
    ) -> dict[str, Any]:
        try:
            task = _get_tracker().pull_next_task(worker=worker, zone=zone)
            return {"task": task}
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.post("/tasks/{task_id}/done")
    async def task_done(task_id: str, body: TaskDoneRequest) -> dict[str, Any]:
        try:
            res = _get_tracker().complete_task(task_id, outputs=body.outputs)
            logger.info("Task %s completed by %s", task_id, res.get("worker"))
            return res
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/tasks/{task_id}/failed")
    async def task_failed(task_id: str, body: TaskFailedRequest) -> dict[str, Any]:
        try:
            res = _get_tracker().fail_task(task_id, error=body.error)
            logger.warning("Task %s failed on %s: %s", task_id, res.get("worker"), body.error)
            return res
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/heartbeat")
    async def heartbeat(body: WorkerHeartbeatRequest) -> dict[str, Any]:
        try:
            return _get_tracker().record_heartbeat(
                worker=body.worker,
                zone=body.zone,
                running_tasks=body.running_tasks,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.get("/workers")
    async def list_workers() -> dict[str, Any]:
        return _get_tracker().get_workers()

    return application


app = create_app()
