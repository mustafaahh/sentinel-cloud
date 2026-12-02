"""Unit tests for Sentinel FS Chunk Server, pipeline replication, FSClient, and CLI (P21).

Runs pure-Python (without requiring FastAPI on the host) by routing HTTP calls
via httpx transports directly to FSMasterStore, ChunkDiskStore, and store_and_forward.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util as _ilu
import json
import sys
import types
from pathlib import Path
from urllib.parse import unquote

import httpx
import pytest

_root = Path(__file__).resolve().parent.parent.parent
_common = str(_root / "services" / "common")
_tools = str(_root / "tools")
for p in (_common, _tools):
    if p not in sys.path:
        sys.path.insert(0, p)

from sentinel_common.fsclient import FSClient, download, upload  # noqa: E402


def _load_service_pkg(pkg_name: str, app_dir: Path, modules: list[str]) -> dict[str, types.ModuleType]:
    if pkg_name not in sys.modules:
        pkg = types.ModuleType(pkg_name)
        pkg.__path__ = [str(app_dir)]
        sys.modules[pkg_name] = pkg
    loaded: dict[str, types.ModuleType] = {}
    for sub in modules:
        full = f"{pkg_name}.{sub}"
        if full in sys.modules:
            loaded[sub] = sys.modules[full]
            continue
        spec = _ilu.spec_from_file_location(full, str(app_dir / f"{sub}.py"))
        assert spec is not None and spec.loader is not None
        mod = _ilu.module_from_spec(spec)
        mod.__package__ = pkg_name
        sys.modules[full] = mod
        spec.loader.exec_module(mod)
        loaded[sub] = mod
    return loaded


_master_mods = _load_service_pkg(
    "fs_master_app",
    _root / "services" / "fs_master" / "app",
    ["planner", "oplog", "cluster", "store"],
)
_chunk_mods = _load_service_pkg(
    "fs_chunk_app",
    _root / "services" / "fs_chunk" / "app",
    ["chunk_store"],
)

FSMasterStore = _master_mods["store"].FSMasterStore
FileAlreadyExistsError = _master_mods["store"].FileAlreadyExistsError
FileNotFoundInStoreError = _master_mods["store"].FileNotFoundInStoreError
NoChunkServersError = _master_mods["store"].NoChunkServersError

ChunkDiskStore = _chunk_mods["chunk_store"].ChunkDiskStore
ChecksumMismatchError = _chunk_mods["chunk_store"].ChecksumMismatchError
ChunkNotFoundError = _chunk_mods["chunk_store"].ChunkNotFoundError
PipelineReplicationError = _chunk_mods["chunk_store"].PipelineReplicationError
store_and_forward = _chunk_mods["chunk_store"].store_and_forward


class _InMemoryFSCluster:
    """Routes sync and async httpx calls across FSMasterStore and 6 ChunkDiskStores."""

    def __init__(self, tmp_path: Path) -> None:
        self.master_store = FSMasterStore(
            data_dir=tmp_path / "master", config_path=_root / "config.yaml"
        )
        self.zones = {
            "chunk-1": "zone-a",
            "chunk-2": "zone-b",
            "chunk-3": "zone-c",
            "chunk-4": "zone-a",
            "chunk-5": "zone-b",
            "chunk-6": "zone-c",
        }
        self.chunk_stores: dict[str, ChunkDiskStore] = {}
        for srv, zone in self.zones.items():
            self.chunk_stores[srv] = ChunkDiskStore(data_dir=tmp_path / srv)
            self.master_store.record_heartbeat(srv, zone, used_bytes=0, chunk_ids=[])
        self.down_hosts: set[str] = set()

    def async_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_async)

    def sync_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_sync)

    async def _handle_async(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        if host in self.down_hosts:
            raise httpx.ConnectError(f"Simulated dead host: {host}", request=request)
        if host == "fs-master":
            return self._dispatch_master(request)
        if host in self.chunk_stores:
            return await self._dispatch_chunk_async(host, request)
        raise httpx.ConnectError(f"Unknown host: {host}", request=request)

    def _handle_sync(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        if host in self.down_hosts:
            raise httpx.ConnectError(f"Simulated dead host: {host}", request=request)
        if host == "fs-master":
            return self._dispatch_master(request)
        if host in self.chunk_stores:
            if request.method == "PUT":
                return asyncio.run(self._dispatch_chunk_async(host, request))
            return self._dispatch_chunk_sync(host, request)
        raise httpx.ConnectError(f"Unknown host: {host}", request=request)

    def _dispatch_master(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method
        try:
            if method == "GET" and path == "/files":
                files = self.master_store.list_files()
                return httpx.Response(200, json={"files": files, "count": len(files)}, request=request)
            if method == "POST" and path == "/files":
                body = json.loads(request.content.decode("utf-8"))
                res = self.master_store.create_file(body["name"], body["size_bytes"])
                return httpx.Response(200, json=res, request=request)
            if method == "POST" and path.startswith("/files/") and path.endswith("/commit"):
                name = unquote(path[len("/files/") : -len("/commit")])
                body = json.loads(request.content.decode("utf-8"))
                res = self.master_store.commit_file(name, body.get("checksums", {}))
                return httpx.Response(200, json=res, request=request)
            if method == "GET" and path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                return httpx.Response(200, json=self.master_store.get_file(name), request=request)
            if method == "DELETE" and path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                return httpx.Response(200, json=self.master_store.delete_file(name), request=request)
            if method == "POST" and path == "/heartbeat":
                body = json.loads(request.content.decode("utf-8"))
                res = self.master_store.record_heartbeat(
                    body["server"], body["zone"], body.get("used_bytes", 0), body.get("chunk_ids", [])
                )
                return httpx.Response(200, json=res, request=request)
            if method == "GET" and path == "/cluster":
                return httpx.Response(200, json=self.master_store.get_cluster_status(), request=request)
            return httpx.Response(404, json={"detail": "Not found"}, request=request)
        except ValueError as exc:
            return httpx.Response(422, json={"detail": str(exc)}, request=request)
        except FileAlreadyExistsError as exc:
            return httpx.Response(409, json={"detail": str(exc)}, request=request)
        except FileNotFoundInStoreError as exc:
            return httpx.Response(404, json={"detail": str(exc)}, request=request)
        except NoChunkServersError as exc:
            return httpx.Response(503, json={"detail": str(exc)}, request=request)

    def _dispatch_chunk_sync(self, host: str, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        store = self.chunk_stores[host]
        if not path.startswith("/chunk/"):
            return httpx.Response(404, json={"detail": "Not found"}, request=request)
        chunk_id = unquote(path[len("/chunk/") :])
        try:
            if request.method == "GET":
                data, sha = store.get_chunk(chunk_id)
                return httpx.Response(
                    200,
                    content=data,
                    headers={"X-Sha256": sha, "X-Node": host},
                    request=request,
                )
            if request.method == "DELETE":
                store.delete_chunk(chunk_id)
                return httpx.Response(200, json={"status": "deleted", "chunk_id": chunk_id}, request=request)
        except ValueError as exc:
            return httpx.Response(422, json={"detail": str(exc)}, request=request)
        except ChunkNotFoundError as exc:
            return httpx.Response(404, json={"detail": str(exc)}, request=request)
        return httpx.Response(405, request=request)

    async def _dispatch_chunk_async(self, host: str, request: httpx.Request) -> httpx.Response:
        if request.method != "PUT":
            return self._dispatch_chunk_sync(host, request)
        path = request.url.path
        chunk_id = unquote(path[len("/chunk/") :])
        store = self.chunk_stores[host]
        try:
            async with httpx.AsyncClient(transport=self.async_transport()) as fwd_client:
                res = await store_and_forward(
                    store=store,
                    chunk_id=chunk_id,
                    data=request.content,
                    expected_sha256=request.headers.get("X-Sha256"),
                    forward_to=request.headers.get("X-Forward-To"),
                    node_name=host,
                    client=fwd_client,
                )
            return httpx.Response(200, json=res, request=request)
        except ValueError as exc:
            return httpx.Response(422, json={"detail": str(exc)}, request=request)
        except ChecksumMismatchError as exc:
            return httpx.Response(400, json={"detail": str(exc)}, request=request)
        except PipelineReplicationError as exc:
            return httpx.Response(502, json={"detail": str(exc)}, request=request)


def test_chunk_disk_store_put_get_delete_and_checksum(tmp_path):
    store = ChunkDiskStore(data_dir=tmp_path)
    payload = b"hello sentinel chunk data" * 100
    sha = hashlib.sha256(payload).hexdigest()

    # Reject mismatch before storing
    with pytest.raises(ChecksumMismatchError):
        store.put_chunk("c0", payload, expected_sha256="0" * 64)
    assert store.inventory()["chunk_count"] == 0

    # Store with matching checksum
    meta = store.put_chunk("c0", payload, expected_sha256=sha)
    assert meta["size_bytes"] == len(payload)
    assert meta["sha256"] == sha
    assert (tmp_path / "chunks" / "c0").is_file()

    # Inventory & get
    inv = store.inventory()
    assert inv == {"chunk_ids": ["c0"], "chunk_count": 1, "used_bytes": len(payload)}
    got_bytes, got_sha = store.get_chunk("c0")
    assert got_bytes == payload
    assert got_sha == sha

    # Delete & missing check
    assert store.delete_chunk("c0") is True
    with pytest.raises(ChunkNotFoundError):
        store.get_chunk("c0")
    with pytest.raises(ValueError):
        store.put_chunk("../escape", payload)


def test_pipeline_replication_and_failure_propagation(tmp_path):
    cluster = _InMemoryFSCluster(tmp_path)
    payload = b"pipeline-replication-bytes-" * 500
    sha = hashlib.sha256(payload).hexdigest()

    async def _run():
        async with httpx.AsyncClient(transport=cluster.async_transport()) as client:
            # Mismatched X-Sha256 rejected
            with pytest.raises(ChecksumMismatchError):
                await store_and_forward(
                    store=cluster.chunk_stores["chunk-1"],
                    chunk_id="pipe_bad",
                    data=payload,
                    expected_sha256="0" * 64,
                    node_name="chunk-1",
                    client=client,
                )

            # Pipeline replication across chunk-1 -> chunk-2 -> chunk-3
            res = await store_and_forward(
                store=cluster.chunk_stores["chunk-1"],
                chunk_id="pipe_0",
                data=payload,
                expected_sha256=sha,
                forward_to="chunk-2,chunk-3",
                node_name="chunk-1",
                client=client,
            )
            assert res["replicated_to"] == ["chunk-1", "chunk-2", "chunk-3"]

            for srv in ("chunk-1", "chunk-2", "chunk-3"):
                got, got_sha = cluster.chunk_stores[srv].get_chunk("pipe_0")
                assert got == payload
                assert got_sha == sha

            # Downstream failure aborts acknowledgment with PipelineReplicationError
            cluster.down_hosts.add("chunk-3")
            with pytest.raises(PipelineReplicationError):
                await store_and_forward(
                    store=cluster.chunk_stores["chunk-1"],
                    chunk_id="pipe_fail",
                    data=payload,
                    expected_sha256=sha,
                    forward_to="chunk-2,chunk-3",
                    node_name="chunk-1",
                    client=client,
                )
            cluster.down_hosts.remove("chunk-3")

    asyncio.run(_run())


def test_fsclient_upload_download_5mb_and_resilience(tmp_path):
    cluster = _InMemoryFSCluster(tmp_path)
    sync_transport = cluster.sync_transport()

    # Deterministic 5 MB payload
    five_mb = 5 * 1024 * 1024
    raw = (b"SentinelFS-Block-0123456789ABCDEF" * (five_mb // 32 + 1))[:five_mb]
    expected_sha = hashlib.sha256(raw).hexdigest()

    meta = upload("big5m.bin", raw, master_url="http://fs-master:7100", transport=sync_transport)
    assert meta["status"] == "complete"
    assert meta["chunk_count"] == 20

    # Every chunk was replicated to 3 distinct zones
    for ch in meta["chunks"]:
        assert len(ch["locations"]) == 3
        zones = {cluster.zones[srv] for srv in ch["locations"]}
        assert len(zones) == 3
        for srv in ch["locations"]:
            assert (cluster.chunk_stores[srv].chunks_dir / ch["chunk_id"]).is_file()

    # Normal download matches SHA-256
    downloaded = download("big5m.bin", master_url="http://fs-master:7100", transport=sync_transport)
    assert hashlib.sha256(downloaded).hexdigest() == expected_sha

    # Stop chunk-1 (dead server) -> download still succeeds from other replicas
    cluster.down_hosts.add("chunk-1")
    downloaded_after_stop = download(
        "big5m.bin", master_url="http://fs-master:7100", transport=sync_transport
    )
    assert hashlib.sha256(downloaded_after_stop).hexdigest() == expected_sha
    cluster.down_hosts.remove("chunk-1")

    # Corrupt a chunk on its first replica -> download detects mismatch and falls back
    first_chunk = meta["chunks"][0]
    first_loc = first_chunk["locations"][0]
    corrupt_path = cluster.chunk_stores[first_loc].chunks_dir / first_chunk["chunk_id"]
    corrupt_path.write_bytes(b"X" * len(corrupt_path.read_bytes()))

    downloaded_after_corrupt = download(
        "big5m.bin", master_url="http://fs-master:7100", transport=sync_transport
    )
    assert hashlib.sha256(downloaded_after_corrupt).hexdigest() == expected_sha

    # List and delete clean up chunks and metadata
    client = FSClient(master_url="http://fs-master:7100", transport=sync_transport)
    assert len(client.list_files()) == 1
    del_res = client.delete_file("big5m.bin")
    assert del_res["status"] == "deleted"
    assert client.list_files() == []
    for srv in first_chunk["locations"]:
        assert not (cluster.chunk_stores[srv].chunks_dir / first_chunk["chunk_id"]).exists()


def test_fs_cli_commands(tmp_path, monkeypatch, capsys):
    import fs_cli

    cluster = _InMemoryFSCluster(tmp_path)
    test_client = FSClient(master_url="http://fs-master:7100", transport=cluster.sync_transport())
    monkeypatch.setattr(fs_cli, "FSClient", lambda master_url=None: test_client)

    src = tmp_path / "sample.txt"
    payload = b"CLI upload/download test data " * 200
    src.write_bytes(payload)
    out = tmp_path / "out.txt"

    assert fs_cli.main(["upload", str(src), "--name", "docs/sample.txt"]) == 0
    assert fs_cli.main(["ls"]) == 0
    assert fs_cli.main(["cluster"]) == 0
    assert fs_cli.main(["download", "docs/sample.txt", str(out)]) == 0
    assert out.read_bytes() == payload
    assert fs_cli.main(["rm", "docs/sample.txt"]) == 0
    captured = capsys.readouterr().out
    assert "docs/sample.txt" in captured
    assert "alive=6" in captured
