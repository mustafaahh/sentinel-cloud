"""Sentinel Batch Master – FastAPI service on port 7300 (P23/P24)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any

from fastapi import FastAPI, HTTPException, Query
import httpx

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.batch_jobs import merge_and_top_rows  # noqa: E402

from .master_io import (
    CreateJobRequest,
    TaskDoneRequest,
    TaskFailedRequest,
    WorkerHeartbeatRequest,
    configure_logging,
    default_tracker,
    download_fs_bytes,
    enqueue_or_post_events,
    fetch_fs_input,
    make_async_client,
    run_event_worker,
    seed_job_seq,
    verify_fs_parts,
)
from .models import InputFileNotFoundError, JobNotFoundError, TaskNotFoundError
from .tracker import BatchTracker

configure_logging()
logger = logging.getLogger("batch_master.main")


def create_app(
    tracker: BatchTracker | None = None,
    fs_master_url: str | None = None,
    controller_url: str | None = None,
    fs_transport: httpx.AsyncBaseTransport | None = None,
    ctrl_transport: httpx.AsyncBaseTransport | None = None,
    verify_parts_with_fs: bool = True,
    sweep_interval_s: float = 1.0,
) -> FastAPI:
    """Create the Batch Master FastAPI application."""
    resolved_fs = (
        fs_master_url or os.environ.get("FS_MASTER_URL", "http://fs-master:7100")
    ).rstrip("/")
    resolved_ctrl = (
        controller_url
        if controller_url is not None
        else os.environ.get("CONTROLLER_URL", "http://controller:9000")
    ).rstrip("/")

    def _schedule_events(app_instance: FastAPI, tr: BatchTracker) -> None:
        enqueue_or_post_events(app_instance.state, tr, resolved_ctrl, logger)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_tracker = tracker or default_tracker(verify_parts_with_fs)
        fs_client = make_async_client(fs_transport, timeout_s=10.0, connect_s=2.0)
        ctrl_client = make_async_client(ctrl_transport, timeout_s=3.0, connect_s=1.0)
        evt_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        app_instance.state.tracker = active_tracker
        app_instance.state.fs_client = fs_client
        app_instance.state.ctrl_client = ctrl_client
        app_instance.state.event_queue = evt_queue
        if tracker is None:
            await seed_job_seq(fs_client, resolved_fs, active_tracker)

        async def _sweep_loop() -> None:
            while True:
                await asyncio.sleep(sweep_interval_s)
                for evt in active_tracker.sweep():
                    evt_queue.put_nowait(evt)

        event_task = asyncio.create_task(
            run_event_worker(evt_queue, ctrl_client, resolved_ctrl, logger)
        )
        sweep_task = asyncio.create_task(_sweep_loop())
        logger.info("Batch Master started (fs_master=%s)", resolved_fs)
        yield
        for bg in (sweep_task, event_task):
            bg.cancel()
            try:
                await bg
            except asyncio.CancelledError:
                pass
        await fs_client.aclose()
        await ctrl_client.aclose()

    application = FastAPI(title="Sentinel Batch Master", lifespan=lifespan)

    def _get_tracker() -> BatchTracker:
        tr = getattr(application.state, "tracker", None)
        if tr is None:
            tr = tracker or default_tracker(verify_parts_with_fs)
            application.state.tracker = tr
        return tr

    def _get_fs_client() -> tuple[httpx.AsyncClient, bool]:
        existing = getattr(application.state, "fs_client", None)
        if existing is not None:
            return existing, False
        return make_async_client(fs_transport, timeout_s=10.0, connect_s=2.0), True

    @application.get("/health")
    async def health() -> dict[str, Any]:
        tr = _get_tracker()
        workers = tr.get_workers()
        return {
            "status": "healthy",
            "service": "batch-master",
            "jobs_count": len(tr.list_jobs()),
            "alive_workers": workers["alive_count"],
            "dead_workers": workers["dead_count"],
        }

    @application.post("/jobs")
    async def create_job(body: CreateJobRequest) -> dict[str, Any]:
        tr = _get_tracker()
        client, own = _get_fs_client()
        try:
            file_meta, server_zones = await fetch_fs_input(client, resolved_fs, body.input, logger)
            job = tr.create_job(body.type, body.input, body.reducers, file_meta, server_zones)
            _schedule_events(application, tr)
            return job
        except InputFileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc
        finally:
            if own:
                await client.aclose()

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

    @application.get("/jobs/{job_id}/timeline")
    async def get_job_timeline(job_id: str) -> dict[str, Any]:
        try:
            return _get_tracker().get_timeline(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/jobs/{job_id}/cancel")
    async def cancel_job_endpoint(job_id: str) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            res = tr.cancel_job(job_id)
            _schedule_events(application, tr)
            return res
        except JobNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/jobs/{job_id}/retry")
    async def retry_job_endpoint(job_id: str) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            prev = tr.get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        client, own = _get_fs_client()
        try:
            file_meta, server_zones = await fetch_fs_input(client, resolved_fs, prev["input"], logger)
            job = tr.create_job(prev["type"], prev["input"], int(prev["reducers"]), file_meta, server_zones)
            _schedule_events(application, tr)
            return job
        except InputFileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"FS Master error: {exc}") from exc
        finally:
            if own:
                await client.aclose()

    @application.get("/jobs/{job_id}/result")
    async def get_job_result(job_id: str) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            job = tr.get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if job["state"] != "completed":
            raise HTTPException(
                status_code=409,
                detail=f"Job '{job_id}' is '{job['state']}', result not ready",
            )
        client, own = _get_fs_client()
        part_results: list[dict[str, Any]] = []
        try:
            for pname in job["parts"]:
                raw = await download_fs_bytes(client, resolved_fs, pname)
                part_results.append(json.loads(raw.decode("utf-8")).get("results", {}))
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Failed reading result parts: {exc}") from exc
        finally:
            if own:
                await client.aclose()

        rows, total_keys = merge_and_top_rows(job["type"], part_results, limit=50)
        return {
            "job_id": job_id,
            "type": job["type"],
            "state": job["state"],
            "parts": job["parts"],
            "total_keys": total_keys,
            "rows": rows,
            "top_50": {r["key"]: r["value"] for r in rows},
        }

    @application.get("/tasks/next")
    async def next_task(
        worker: str = Query(...), zone: str | None = Query(default=None)
    ) -> dict[str, Any]:
        try:
            tr = _get_tracker()
            task = tr.pull_next_task(worker=worker, zone=zone)
            _schedule_events(application, tr)
            return {"task": task}
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.get("/tasks/{task_id}/status")
    async def task_status(
        task_id: str, attempt_id: str | None = Query(default=None)
    ) -> dict[str, Any]:
        return {
            "task_id": task_id,
            "active": _get_tracker().is_attempt_active(task_id, attempt_id),
        }

    @application.post("/tasks/{task_id}/done")
    async def task_done(task_id: str, body: TaskDoneRequest) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            res = tr.complete_task(
                task_id,
                outputs=body.outputs,
                attempt_id=body.attempt_id,
                worker=body.worker,
                shuffle_start_ts=body.shuffle_start_ts,
                shuffle_end_ts=body.shuffle_end_ts,
                reduce_start_ts=body.reduce_start_ts,
                reduce_end_ts=body.reduce_end_ts,
            )
            if verify_parts_with_fs and res.get("accepted"):
                job = tr.get_job(res["job_id"])
                if job["state"] == "verifying":
                    client, own = _get_fs_client()
                    try:
                        missing = await verify_fs_parts(
                            client, resolved_fs, job["job_id"], job["reducers"]
                        )
                    finally:
                        if own:
                            await client.aclose()
                    tr.confirm_job_parts(job["job_id"], missing)
            _schedule_events(application, tr)
            return res
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/tasks/{task_id}/failed")
    async def task_failed(task_id: str, body: TaskFailedRequest) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            res = tr.fail_task(
                task_id,
                error=body.error,
                attempt_id=body.attempt_id,
                worker=body.worker,
                missing_map_tasks=body.missing_map_tasks,
                unreachable_workers=body.unreachable_workers,
            )
            _schedule_events(application, tr)
            return res
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/heartbeat")
    async def heartbeat(body: WorkerHeartbeatRequest) -> dict[str, Any]:
        tr = _get_tracker()
        try:
            res = tr.record_heartbeat(body.worker, body.zone, body.running_tasks)
            _schedule_events(application, tr)
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.get("/workers")
    async def list_workers() -> dict[str, Any]:
        tr = _get_tracker()
        res = tr.get_workers()
        _schedule_events(application, tr)
        return res

    return application


app = create_app()
