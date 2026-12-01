"""Sentinel FS Master – FastAPI service on port 7100 (P20)."""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .store import (
    FSMasterStore,
    FileAlreadyExistsError,
    FileNotFoundInStoreError,
    NoChunkServersError,
)


class _JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        return json.dumps(payload)


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonLogFormatter())
    root = logging.getLogger("fs_master")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


_configure_logging()
logger = logging.getLogger("fs_master.main")


class CreateFileRequest(BaseModel):
    name: str
    size_bytes: int = Field(ge=0)


class CommitFileRequest(BaseModel):
    checksums: dict[str, str] | list[str] = Field(default_factory=dict)


class HeartbeatRequest(BaseModel):
    server: str
    zone: str
    used_bytes: int = Field(default=0, ge=0)
    chunk_ids: list[str] = Field(default_factory=list)


def create_app(store: FSMasterStore | None = None) -> FastAPI:
    """Create the FS Master FastAPI application with optional injected store."""

    async def _liveness_sweep_loop(active_store: FSMasterStore) -> None:
        while True:
            try:
                active_store.refresh_server_states()
            except Exception as exc:
                logger.warning("Server liveness sweep failed: %s", exc)
            await asyncio.sleep(1.0)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        active_store = store or FSMasterStore()
        app_instance.state.store = active_store
        logger.info("FS Master initialized (replayed_ops=%d)", active_store.replayed_ops)
        sweep_task = asyncio.create_task(_liveness_sweep_loop(active_store))
        yield
        sweep_task.cancel()
        try:
            await sweep_task
        except asyncio.CancelledError:
            pass

    application = FastAPI(title="Sentinel FS Master", lifespan=lifespan)

    def _get_store() -> FSMasterStore:
        st = getattr(application.state, "store", None)
        if st is None:
            st = store or FSMasterStore()
            application.state.store = st
        return st

    @application.get("/health")
    async def health() -> dict[str, Any]:
        st = _get_store()
        cluster = st.get_cluster_status()
        files = st.list_files()
        return {
            "status": "healthy",
            "service": "fs-master",
            "files_count": len(files),
            "alive_servers": cluster["alive_count"],
            "dead_servers": cluster["dead_count"],
            "replayed_ops": st.replayed_ops,
        }

    @application.post("/files")
    async def create_file(body: CreateFileRequest) -> dict[str, Any]:
        st = _get_store()
        try:
            res = st.create_file(body.name, body.size_bytes)
            logger.info("Planned file %s (%d bytes, %d chunks)", res["name"], res["size_bytes"], res["chunk_count"])
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except FileAlreadyExistsError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except NoChunkServersError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @application.post("/files/{name:path}/commit")
    async def commit_file(name: str, body: CommitFileRequest) -> dict[str, Any]:
        st = _get_store()
        try:
            res = st.commit_file(name, body.checksums)
            logger.info("Committed file %s", res["name"])
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except FileNotFoundInStoreError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.get("/files")
    async def list_files() -> dict[str, Any]:
        files = _get_store().list_files()
        return {"files": files, "count": len(files)}

    @application.get("/files/{name:path}")
    async def get_file(name: str) -> dict[str, Any]:
        try:
            return _get_store().get_file(name)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except FileNotFoundInStoreError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.delete("/files/{name:path}")
    async def delete_file(name: str) -> dict[str, Any]:
        try:
            res = _get_store().delete_file(name)
            logger.info("Deleted file %s", res["name"])
            return res
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except FileNotFoundInStoreError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @application.post("/heartbeat")
    async def heartbeat(body: HeartbeatRequest) -> dict[str, Any]:
        try:
            return _get_store().record_heartbeat(
                body.server, body.zone, body.used_bytes, body.chunk_ids
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.get("/cluster")
    async def cluster() -> dict[str, Any]:
        return _get_store().get_cluster_status()

    return application


app = create_app()
