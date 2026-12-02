"""Client library for Sentinel FS (P21).

Provides FSClient plus module-level ``upload(name, data)`` and
``download(name)`` helpers talking to fs-master and fs-chunk servers.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from typing import Any
from urllib.parse import quote, urlparse

import httpx

_DEFAULT_MASTER_URL = "http://localhost:7100"
_DEFAULT_CHUNK_PORT = 7200


def _load_env_server_urls() -> dict[str, str]:
    raw = os.environ.get("CHUNK_SERVER_URLS", "").strip()
    if not raw:
        return {}
    if raw.startswith("{"):
        parsed = json.loads(raw)
        return {str(k): str(v).rstrip("/") for k, v in parsed.items()}
    mapping: dict[str, str] = {}
    for pair in raw.split(","):
        if "=" in pair:
            k, v = pair.split("=", 1)
            mapping[k.strip()] = v.strip().rstrip("/")
    return mapping


class FSClient:
    """Synchronous client for uploading, downloading, listing, and deleting files."""

    def __init__(
        self,
        master_url: str | None = None,
        chunk_port: int | None = None,
        server_urls: dict[str, str] | None = None,
        timeout_s: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.master_url: str = (
            master_url or os.environ.get("FS_MASTER_URL") or _DEFAULT_MASTER_URL
        ).rstrip("/")
        self.chunk_port: int = (
            chunk_port
            if chunk_port is not None
            else int(os.environ.get("CHUNK_PORT", str(_DEFAULT_CHUNK_PORT)))
        )
        self.server_urls: dict[str, str] = (
            {k: v.rstrip("/") for k, v in server_urls.items()}
            if server_urls is not None
            else _load_env_server_urls()
        )
        self.timeout_s = timeout_s
        self._transport = transport
        master_host = (urlparse(self.master_url).hostname or "").lower()
        self._local_host_mode = master_host in ("localhost", "127.0.0.1")

    def _make_client(self) -> httpx.Client:
        kwargs: dict[str, Any] = {"timeout": httpx.Timeout(self.timeout_s, connect=2.0)}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.Client(**kwargs)

    def _chunk_base_url(self, server: str) -> str:
        if server in self.server_urls:
            return self.server_urls[server]
        if server.startswith("http://") or server.startswith("https://"):
            return server.rstrip("/")
        if ":" in server:
            return f"http://{server}"
        if self._local_host_mode:
            m = re.match(r"^chunk-(\d+)$", server)
            if m:
                return f"http://127.0.0.1:{self.chunk_port + int(m.group(1))}"
        return f"http://{server}:{self.chunk_port}"

    def _forward_target(self, server: str) -> str:
        if server in self.server_urls:
            return self.server_urls[server]
        return server

    def upload(self, name: str, data: bytes) -> dict[str, Any]:
        """Ask fs-master for a chunk plan, push pipeline-replicated chunks, and commit."""
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("data must be bytes")
        raw = bytes(data)
        encoded_name = quote(name.strip("/"), safe="/")

        with self._make_client() as client:
            plan_resp = client.post(
                f"{self.master_url}/files",
                json={"name": name, "size_bytes": len(raw)},
            )
            if plan_resp.status_code != 200:
                raise RuntimeError(
                    f"Master failed to plan '{name}' ({plan_resp.status_code}): {plan_resp.text}"
                )
            meta = plan_resp.json()
            chunks = sorted(meta.get("chunks", []), key=lambda c: c["index"])

            checksums: dict[str, str] = {}
            offset = 0
            try:
                for ch in chunks:
                    c_size = int(ch["size_bytes"])
                    chunk_bytes = raw[offset : offset + c_size]
                    offset += c_size
                    if len(chunk_bytes) != c_size:
                        raise RuntimeError(
                            f"Chunk size mismatch for {ch['chunk_id']}: expected {c_size}, got {len(chunk_bytes)}"
                        )

                    sha256 = hashlib.sha256(chunk_bytes).hexdigest()
                    checksums[ch["chunk_id"]] = sha256
                    locs = ch["locations"]
                    if not locs:
                        raise RuntimeError(f"No locations assigned for chunk {ch['chunk_id']}")

                    first_url = (
                        f"{self._chunk_base_url(locs[0])}/chunk/{quote(ch['chunk_id'], safe='')}"
                    )
                    headers = {"X-Sha256": sha256}
                    if len(locs) > 1:
                        headers["X-Forward-To"] = ",".join(
                            self._forward_target(srv) for srv in locs[1:]
                        )

                    put_resp = client.put(first_url, content=chunk_bytes, headers=headers)
                    if put_resp.status_code != 200:
                        raise RuntimeError(
                            f"Upload of chunk {ch['chunk_id']} to {locs[0]} failed "
                            f"({put_resp.status_code}): {put_resp.text}"
                        )
            except Exception:
                # Roll back pending metadata entry so retries do not hit 409 Conflict
                try:
                    client.delete(f"{self.master_url}/files/{encoded_name}")
                except Exception:
                    pass
                raise

            commit_resp = client.post(
                f"{self.master_url}/files/{encoded_name}/commit",
                json={"checksums": checksums},
            )
            if commit_resp.status_code != 200:
                raise RuntimeError(
                    f"Commit failed for '{name}' ({commit_resp.status_code}): {commit_resp.text}"
                )
            return commit_resp.json()

    def download_chunk(
        self,
        chunk_id: str,
        locations: list[str],
        expected_sha256: str | None = None,
        expected_size: int | None = None,
        preferred_zone_servers: set[str] | None = None,
    ) -> bytes:
        """Read and verify a single chunk from any live replica, trying preferred servers first."""
        ordered_locs = list(locations)
        if preferred_zone_servers:
            ordered_locs.sort(key=lambda s: (0 if s in preferred_zone_servers else 1))

        expected_sha = (expected_sha256 or "").lower()
        errors: list[str] = []
        with self._make_client() as client:
            for srv in ordered_locs:
                url = f"{self._chunk_base_url(srv)}/chunk/{quote(chunk_id, safe='')}"
                try:
                    resp = client.get(url)
                    if resp.status_code != 200:
                        errors.append(f"{srv}:HTTP_{resp.status_code}")
                        continue
                    chunk_bytes = resp.content
                    if expected_size is not None and len(chunk_bytes) != expected_size:
                        errors.append(f"{srv}:size_mismatch")
                        continue
                    if expected_sha:
                        actual_sha = hashlib.sha256(chunk_bytes).hexdigest()
                        if actual_sha != expected_sha:
                            errors.append(f"{srv}:checksum_mismatch")
                            continue
                    return chunk_bytes
                except Exception as exc:
                    errors.append(f"{srv}:{exc}")
                    continue

        raise RuntimeError(
            f"Failed to download verified chunk '{chunk_id}' from replicas {ordered_locs}: {errors}"
        )

    def download(self, name: str) -> bytes:
        """Fetch chunk locations from master and read/verify each chunk from any live replica."""
        encoded_name = quote(name.strip("/"), safe="/")
        with self._make_client() as client:
            meta_resp = client.get(f"{self.master_url}/files/{encoded_name}")
            if meta_resp.status_code != 200:
                raise FileNotFoundError(
                    f"File '{name}' lookup failed ({meta_resp.status_code}): {meta_resp.text}"
                )
            meta = meta_resp.json()
            chunks = sorted(meta.get("chunks", []), key=lambda c: c["index"])

        parts: list[bytes] = []
        for ch in chunks:
            parts.append(
                self.download_chunk(
                    chunk_id=ch["chunk_id"],
                    locations=ch.get("locations", []),
                    expected_sha256=ch.get("sha256"),
                    expected_size=int(ch["size_bytes"]),
                )
            )
        return b"".join(parts)

    def list_files(self) -> list[dict[str, Any]]:
        with self._make_client() as client:
            resp = client.get(f"{self.master_url}/files")
            resp.raise_for_status()
            return resp.json().get("files", [])

    def get_file(self, name: str) -> dict[str, Any]:
        encoded_name = quote(name.strip("/"), safe="/")
        with self._make_client() as client:
            resp = client.get(f"{self.master_url}/files/{encoded_name}")
            resp.raise_for_status()
            return resp.json()

    def delete_file(self, name: str, delete_chunks: bool = True) -> dict[str, Any]:
        encoded_name = quote(name.strip("/"), safe="/")
        with self._make_client() as client:
            if delete_chunks:
                try:
                    info = client.get(f"{self.master_url}/files/{encoded_name}")
                    if info.status_code == 200:
                        for ch in info.json().get("chunks", []):
                            cid = quote(ch["chunk_id"], safe="")
                            for srv in ch.get("locations", []):
                                try:
                                    client.delete(f"{self._chunk_base_url(srv)}/chunk/{cid}")
                                except Exception:
                                    pass
                except Exception:
                    pass
            resp = client.delete(f"{self.master_url}/files/{encoded_name}")
            resp.raise_for_status()
            return resp.json()

    def cluster(self) -> dict[str, Any]:
        with self._make_client() as client:
            resp = client.get(f"{self.master_url}/cluster")
            resp.raise_for_status()
            return resp.json()


def upload(
    name: str,
    data: bytes,
    master_url: str | None = None,
    server_urls: dict[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Convenience helper: upload bytes under ``name`` via FSClient."""
    return FSClient(
        master_url=master_url,
        server_urls=server_urls,
        transport=transport,
    ).upload(name, data)


def download(
    name: str,
    master_url: str | None = None,
    server_urls: dict[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
) -> bytes:
    """Convenience helper: download and verify ``name`` via FSClient."""
    return FSClient(
        master_url=master_url,
        server_urls=server_urls,
        transport=transport,
    ).download(name)
