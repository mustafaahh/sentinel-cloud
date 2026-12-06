"""Batch Master proxy helpers for Sentinel Cloud Controller (P37)."""

from __future__ import annotations

import os
from typing import Any, Optional
from urllib.parse import quote

import httpx


def get_batch_master_url() -> str:
    return os.getenv("BATCH_MASTER_URL", "http://batch-master:7300").rstrip("/")


async def _batch_request(
    method: str,
    path: str,
    *,
    json_body: Optional[dict[str, Any]] = None,
    master_url: Optional[str] = None,
    timeout: float = 6.0,
) -> dict[str, Any]:
    base = (master_url or get_batch_master_url()).rstrip("/")
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.request(method, f"{base}{path}", json=json_body)
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, dict) else {"data": data}


async def fetch_batch_jobs(master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request("GET", "/jobs", master_url=master_url)


async def fetch_batch_job(job_id: str, master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request("GET", f"/jobs/{quote(job_id, safe='')}", master_url=master_url)


async def create_batch_job(
    job_type: str,
    input_name: str,
    reducers: int = 2,
    master_url: Optional[str] = None,
) -> dict[str, Any]:
    return await _batch_request(
        "POST",
        "/jobs",
        json_body={"type": job_type, "input": input_name, "reducers": int(reducers)},
        master_url=master_url,
    )


async def fetch_batch_timeline(job_id: str, master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request(
        "GET", f"/jobs/{quote(job_id, safe='')}/timeline", master_url=master_url
    )


async def fetch_batch_result(job_id: str, master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request(
        "GET", f"/jobs/{quote(job_id, safe='')}/result", master_url=master_url, timeout=10.0
    )


async def cancel_batch_job(job_id: str, master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request(
        "POST", f"/jobs/{quote(job_id, safe='')}/cancel", master_url=master_url
    )


async def retry_batch_job(job_id: str, master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request(
        "POST", f"/jobs/{quote(job_id, safe='')}/retry", master_url=master_url
    )


async def fetch_batch_workers(master_url: Optional[str] = None) -> dict[str, Any]:
    return await _batch_request("GET", "/workers", master_url=master_url)
