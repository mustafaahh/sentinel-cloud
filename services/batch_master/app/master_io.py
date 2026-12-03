"""Request schemas, JSON logging, and Sentinel FS / Controller IO for Batch Master (P23/P24)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
from typing import Any
from urllib.parse import quote, urlparse

import httpx
from pydantic import BaseModel, Field

from .models import InputFileNotFoundError, output_part_name
from .tracker import BatchTracker
from sentinel_common.service_auth import get_service_auth_headers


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


def configure_logging() -> None:
    """Configure one-line JSON logging for Batch Master."""
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonLogFormatter())
    root = logging.getLogger("batch_master")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


class CreateJobRequest(BaseModel):
    type: str = "wordcount"
    input: str
    reducers: int = Field(default=2, ge=1)


class TaskDoneRequest(BaseModel):
    outputs: list[dict[str, Any]] | dict[str, Any] = Field(default_factory=list)
    worker: str | None = None
    attempt_id: str | None = None
    shuffle_start_ts: float | None = None
    shuffle_end_ts: float | None = None
    reduce_start_ts: float | None = None
    reduce_end_ts: float | None = None


class TaskFailedRequest(BaseModel):
    error: str = "task failed"
    worker: str | None = None
    attempt_id: str | None = None
    missing_map_tasks: list[str] = Field(default_factory=list)
    unreachable_workers: list[str] = Field(default_factory=list)


class WorkerHeartbeatRequest(BaseModel):
    worker: str
    zone: str
    running_tasks: int = Field(default=0, ge=0)


def chunk_base_url(
    fs_master_url: str, server: str, chunk_port: int | None = None
) -> str:
    """Resolve a chunk server base URL from server name and FS Master URL."""
    port = chunk_port if chunk_port is not None else int(os.environ.get("CHUNK_PORT", "7200"))
    if server.startswith("http://") or server.startswith("https://"):
        return server.rstrip("/")
    if ":" in server:
        return f"http://{server}"
    host = (urlparse(fs_master_url).hostname or "").lower()
    if host in ("localhost", "127.0.0.1"):
        m = re.match(r"^chunk-(\d+)$", server)
        if m:
            return f"http://127.0.0.1:{port + int(m.group(1))}"
    return f"http://{server}:{port}"


async def download_fs_bytes(
    client: httpx.AsyncClient, fs_master_url: str, name: str
) -> bytes:
    """Download and verify all chunks of ``name`` from Sentinel FS."""
    encoded = quote(name.strip("/"), safe="/")
    meta_resp = await client.get(f"{fs_master_url}/files/{encoded}")
    if meta_resp.status_code != 200:
        raise FileNotFoundError(f"FS file '{name}' returned {meta_resp.status_code}")
    chunks = sorted(meta_resp.json().get("chunks", []), key=lambda c: c["index"])
    parts: list[bytes] = []
    for ch in chunks:
        cid = ch["chunk_id"]
        exp_sha = (ch.get("sha256") or "").lower()
        exp_size = int(ch["size_bytes"])
        fetched: bytes | None = None
        for srv in ch.get("locations", []):
            url = f"{chunk_base_url(fs_master_url, srv)}/chunk/{quote(cid, safe='')}"
            try:
                resp = await client.get(url)
                if resp.status_code != 200 or len(resp.content) != exp_size:
                    continue
                if exp_sha and hashlib.sha256(resp.content).hexdigest() != exp_sha:
                    continue
                fetched = resp.content
                break
            except Exception:
                continue
        if fetched is None:
            raise RuntimeError(f"Failed to download verified chunk '{cid}' for '{name}'")
        parts.append(fetched)
    return b"".join(parts)


async def fetch_fs_input(
    client: httpx.AsyncClient, fs_master_url: str, input_name: str, logger: logging.Logger
) -> tuple[dict[str, Any], dict[str, str]]:
    """Fetch input file metadata and chunk-server zone map from FS Master."""
    encoded = quote(input_name.strip("/"), safe="/")
    file_resp = await client.get(f"{fs_master_url}/files/{encoded}")
    if file_resp.status_code == 404:
        raise InputFileNotFoundError(f"Input file '{input_name}' not found in fs-master")
    if file_resp.status_code != 200:
        raise RuntimeError(f"fs-master returned {file_resp.status_code}: {file_resp.text}")
    server_zones: dict[str, str] = {}
    try:
        cl_resp = await client.get(f"{fs_master_url}/cluster")
        if cl_resp.status_code == 200:
            for srv in cl_resp.json().get("servers", []):
                server_zones[srv["server"]] = srv["zone"]
    except Exception as exc:
        logger.warning("Failed to fetch fs-master /cluster zones: %s", exc)
    return file_resp.json(), server_zones


async def verify_fs_parts(
    client: httpx.AsyncClient, fs_master_url: str, job_id: str, reducers: int
) -> list[int]:
    """Return list of missing/incomplete partition indices for ``job_id``."""
    missing: list[int] = []
    for p in range(reducers):
        pname = output_part_name(job_id, p)
        try:
            resp = await client.get(f"{fs_master_url}/files/{quote(pname, safe='/')}")
            if resp.status_code != 200 or resp.json().get("status") != "complete":
                missing.append(p)
        except Exception:
            missing.append(p)
    return missing


async def seed_job_seq(
    fs_client: httpx.AsyncClient, fs_master_url: str, tr: BatchTracker
) -> None:
    """Advance job sequence past any existing ``job-<n>-part-*`` files in FS Master."""
    try:
        resp = await fs_client.get(f"{fs_master_url}/files")
        if resp.status_code == 200:
            max_id = 0
            for f in resp.json().get("files", []):
                m = re.match(r"^job-(\d+)-part-\d+$", str(f.get("name", "")))
                if m:
                    max_id = max(max_id, int(m.group(1)))
            if max_id > 0:
                with tr._lock:
                    tr._job_seq = max(tr._job_seq, max_id)
    except Exception:
        pass


def default_tracker(verify_parts_with_fs: bool) -> BatchTracker:
    """Create a BatchTracker configured from environment variables."""
    return BatchTracker(
        heartbeat_timeout_s=float(os.environ.get("BATCH_HEARTBEAT_TIMEOUT_S", "6.0")),
        max_retries=int(os.environ.get("BATCH_MAX_RETRIES", "3")),
        speculative_factor=float(os.environ.get("BATCH_SPECULATIVE_FACTOR", "2.5")),
        require_part_verification=verify_parts_with_fs,
    )


def make_async_client(
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_s: float = 10.0,
    connect_s: float = 2.0,
) -> httpx.AsyncClient:
    """Create an httpx.AsyncClient with optional test transport."""
    kwargs: dict[str, Any] = {"timeout": httpx.Timeout(timeout_s, connect=connect_s)}
    if transport is not None:
        kwargs["transport"] = transport
    return httpx.AsyncClient(**kwargs)


async def post_events(
    ctrl_client: httpx.AsyncClient,
    controller_url: str,
    events: list[dict[str, Any]],
    logger: logging.Logger,
) -> None:
    """Forward batch task and job events to controller ``/api/events/ingest``."""
    if not controller_url or not events:
        return
    for evt in events:
        try:
            await ctrl_client.post(
                f"{controller_url}/api/events/ingest",
                json=evt,
                headers=get_service_auth_headers("batch-master"),
            )
        except Exception as exc:
            logger.debug("Event ingest failed: %s", exc)


async def run_event_worker(
    evt_queue: asyncio.Queue[dict[str, Any]],
    ctrl_client: httpx.AsyncClient,
    controller_url: str,
    logger: logging.Logger,
) -> None:
    """Sequentially drain queued batch events over a single keep-alive HTTP client."""
    while True:
        evt = await evt_queue.get()
        batch = [evt]
        while not evt_queue.empty():
            batch.append(evt_queue.get_nowait())
        await post_events(ctrl_client, controller_url, batch, logger)


def enqueue_or_post_events(
    app_state: Any,
    tr: BatchTracker,
    ctrl_url: str,
    logger: logging.Logger,
) -> None:
    """Queue drained tracker events for background ingest, or post directly if no queue."""
    evts = tr.drain_events()
    if not evts:
        return
    evt_queue = getattr(app_state, "event_queue", None)
    if evt_queue is not None:
        for evt in evts:
            evt_queue.put_nowait(evt)
        return
    ctrl_client = getattr(app_state, "ctrl_client", None)
    if ctrl_client is not None:
        asyncio.create_task(post_events(ctrl_client, ctrl_url, evts, logger))
