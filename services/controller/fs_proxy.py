"""FS Master proxy helpers and pure-stdlib multipart parser for Controller (P22)."""

from __future__ import annotations

import asyncio
from email.parser import BytesParser
from email.policy import default as email_default_policy
import hashlib
import os
import sys
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote

import httpx

_common = str(Path(__file__).resolve().parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

try:
    from sentinel_common.fsclient import FSClient
except ImportError:  # pragma: no cover - fallback when sentinel_common is copied to /app
    _local_common = str(Path(__file__).resolve().parent)
    if _local_common not in sys.path:
        sys.path.insert(0, _local_common)
    from sentinel_common.fsclient import FSClient  # type: ignore[no-redef]


def get_fs_master_url() -> str:
    return os.getenv("FS_MASTER_URL", "http://fs-master:7100").rstrip("/")


def parse_multipart_upload(
    content_type: str,
    raw_body: bytes,
    fallback_name: Optional[str] = None,
) -> tuple[str, bytes]:
    """Extract (remote_name, file_bytes) from multipart/form-data or raw body."""
    if "multipart/form-data" not in (content_type or "").lower():
        if not fallback_name:
            raise ValueError("Missing file name for non-multipart upload")
        return fallback_name.strip("/"), raw_body

    header_bytes = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("utf-8")
    msg = BytesParser(policy=email_default_policy).parsebytes(header_bytes + raw_body)
    if not msg.is_multipart():
        raise ValueError("Invalid multipart/form-data payload")

    file_bytes: Optional[bytes] = None
    filename: Optional[str] = None
    explicit_name: Optional[str] = fallback_name

    for part in msg.iter_parts():
        disp_name = part.get_param("name", header="content-disposition")
        part_filename = part.get_filename()
        payload = part.get_payload(decode=True)
        if payload is None:
            raw_payload = part.get_payload()
            payload = raw_payload.encode("utf-8") if isinstance(raw_payload, str) else b""

        if disp_name == "name" and not part_filename:
            candidate = payload.decode("utf-8", errors="replace").strip()
            if candidate:
                explicit_name = candidate
        elif disp_name == "file" or (part_filename and file_bytes is None):
            file_bytes = payload
            filename = part_filename

    if file_bytes is None:
        raise ValueError("Missing multipart 'file' field")

    resolved_name = (explicit_name or filename or "").strip().strip("/")
    if not resolved_name:
        raise ValueError("Missing filename in multipart upload")
    return resolved_name, file_bytes


async def fetch_fs_cluster(master_url: Optional[str] = None) -> dict[str, Any]:
    url = (master_url or get_fs_master_url()).rstrip("/")
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{url}/cluster")
        resp.raise_for_status()
        return resp.json()


async def fetch_fs_files(master_url: Optional[str] = None) -> dict[str, Any]:
    url = (master_url or get_fs_master_url()).rstrip("/")
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{url}/files")
        resp.raise_for_status()
        return resp.json()


async def fetch_fs_file_detail(name: str, master_url: Optional[str] = None) -> dict[str, Any]:
    url = (master_url or get_fs_master_url()).rstrip("/")
    clean = quote(name.strip("/"), safe="/")
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{url}/files/{clean}")
        resp.raise_for_status()
        return resp.json()


async def delete_fs_file(name: str, master_url: Optional[str] = None) -> dict[str, Any]:
    url = (master_url or get_fs_master_url()).rstrip("/")
    clean = quote(name.strip("/"), safe="/")
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.delete(f"{url}/files/{clean}")
        resp.raise_for_status()
        return resp.json()


async def upload_fs_file(
    name: str,
    data: bytes,
    master_url: Optional[str] = None,
) -> dict[str, Any]:
    client = FSClient(master_url=master_url or get_fs_master_url())
    return await asyncio.to_thread(client.upload, name, data)


async def download_fs_file(
    name: str,
    master_url: Optional[str] = None,
) -> tuple[bytes, str]:
    client = FSClient(master_url=master_url or get_fs_master_url())
    data = await asyncio.to_thread(client.download, name)
    return data, hashlib.sha256(data).hexdigest()
