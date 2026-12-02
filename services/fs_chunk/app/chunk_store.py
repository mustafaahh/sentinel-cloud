"""Disk chunk store and pipeline replication helper for Sentinel FS Chunk Server (P21)."""

from __future__ import annotations

import hashlib
import os
import threading
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx


class ChecksumMismatchError(Exception):
    """Raised when uploaded chunk bytes do not match X-Sha256."""


class ChunkNotFoundError(Exception):
    """Raised when a requested chunk does not exist on disk."""


class PipelineReplicationError(Exception):
    """Raised when forwarding a chunk to downstream replicas fails."""


def validate_chunk_id(chunk_id: str) -> str:
    """Validate chunk ID to prevent directory traversal."""
    cid = chunk_id.strip()
    if not cid or cid in (".", "..") or "/" in cid or "\\" in cid or "\x00" in cid:
        raise ValueError(f"Invalid chunk_id: '{chunk_id}'")
    return cid


def parse_forward_header(raw_header: str | None) -> list[str]:
    """Parse comma-separated X-Forward-To targets."""
    if not raw_header:
        return []
    return [part.strip() for part in raw_header.split(",") if part.strip()]


def peer_chunk_url(target: str, chunk_id: str, default_port: int = 7200) -> str:
    """Build target chunk server URL from a node name, host:port, or base URL."""
    encoded = quote(chunk_id, safe="")
    if target.startswith("http://") or target.startswith("https://"):
        return f"{target.rstrip('/')}/chunk/{encoded}"
    if ":" in target:
        return f"http://{target}/chunk/{encoded}"
    return f"http://{target}:{default_port}/chunk/{encoded}"


class ChunkDiskStore:
    """Thread-safe local filesystem chunk store under {DATA_DIR}/chunks."""

    def __init__(self, data_dir: str | Path | None = None) -> None:
        base = Path(data_dir) if data_dir is not None else Path(os.environ.get("DATA_DIR", "/data"))
        self.chunks_dir: Path = base / "chunks"
        self.chunks_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

    def put_chunk(
        self,
        chunk_id: str,
        data: bytes,
        expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Verify SHA-256 (if supplied) and atomically write chunk bytes to disk."""
        cid = validate_chunk_id(chunk_id)
        actual_sha = hashlib.sha256(data).hexdigest()
        if expected_sha256 is not None and expected_sha256.strip().lower() != actual_sha:
            raise ChecksumMismatchError(
                f"Checksum mismatch for '{cid}': expected {expected_sha256.strip().lower()}, got {actual_sha}"
            )

        with self._lock:
            self.chunks_dir.mkdir(parents=True, exist_ok=True)
            target = self.chunks_dir / cid
            tmp = self.chunks_dir / f".{cid}.{uuid.uuid4().hex}.tmp"
            try:
                with open(tmp, "wb") as f:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, target)
            except Exception:
                if tmp.exists():
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                raise

        return {"chunk_id": cid, "size_bytes": len(data), "sha256": actual_sha}

    def get_chunk(self, chunk_id: str) -> tuple[bytes, str]:
        """Read raw chunk bytes and compute SHA-256."""
        cid = validate_chunk_id(chunk_id)
        path = self.chunks_dir / cid
        if not path.is_file():
            raise ChunkNotFoundError(f"Chunk '{cid}' not found")
        data = path.read_bytes()
        return data, hashlib.sha256(data).hexdigest()

    def delete_chunk(self, chunk_id: str) -> bool:
        """Delete a chunk file from disk."""
        cid = validate_chunk_id(chunk_id)
        with self._lock:
            path = self.chunks_dir / cid
            if not path.is_file():
                raise ChunkNotFoundError(f"Chunk '{cid}' not found")
            path.unlink()
            return True

    def inventory(self) -> dict[str, Any]:
        """Return sorted chunk IDs, chunk count, and total used bytes on disk."""
        with self._lock:
            self.chunks_dir.mkdir(parents=True, exist_ok=True)
            chunk_ids: list[str] = []
            used_bytes = 0
            for entry in self.chunks_dir.iterdir():
                if not entry.is_file() or entry.name.endswith(".tmp"):
                    continue
                chunk_ids.append(entry.name)
                used_bytes += entry.stat().st_size
            chunk_ids.sort()
            return {
                "chunk_ids": chunk_ids,
                "chunk_count": len(chunk_ids),
                "used_bytes": used_bytes,
            }


async def store_and_forward(
    store: ChunkDiskStore,
    chunk_id: str,
    data: bytes,
    expected_sha256: str | None = None,
    forward_to: str | None = None,
    node_name: str = "chunk-1",
    default_port: int = 7200,
    client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Store chunk locally and forward down the X-Forward-To pipeline before returning."""
    meta = store.put_chunk(chunk_id, data, expected_sha256=expected_sha256)
    targets = parse_forward_header(forward_to)
    replicated_to: list[str] = [node_name]

    if targets:
        next_target = targets[0]
        next_rest = ",".join(targets[1:])
        next_url = peer_chunk_url(next_target, chunk_id, default_port=default_port)
        headers = {"X-Sha256": meta["sha256"]}
        if next_rest:
            headers["X-Forward-To"] = next_rest

        own_client = client is None
        http_client = client or httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=2.0))
        try:
            resp = await http_client.put(next_url, content=data, headers=headers)
        except Exception as exc:
            raise PipelineReplicationError(
                f"Pipeline forward to '{next_target}' failed: {exc}"
            ) from exc
        finally:
            if own_client:
                await http_client.aclose()

        if resp.status_code != 200:
            raise PipelineReplicationError(
                f"Pipeline forward to '{next_target}' returned HTTP {resp.status_code}: {resp.text}"
            )
        try:
            downstream_list = resp.json().get("replicated_to")
            if isinstance(downstream_list, list):
                replicated_to.extend(str(s) for s in downstream_list)
            else:
                replicated_to.append(next_target)
        except Exception:
            replicated_to.append(next_target)

    return {
        "status": "stored",
        **meta,
        "node": node_name,
        "replicated_to": replicated_to,
    }
