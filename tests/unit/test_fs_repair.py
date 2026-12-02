"""Unit tests for Sentinel FS self-repair, scrubber, chunk recovery, and proxy helpers (P22)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import importlib.util as _ilu
import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote

import httpx
import pytest

_root = Path(__file__).resolve().parent.parent.parent
_common = str(_root / "services" / "common")
_controller = str(_root / "services" / "controller")
for p in (_common, _controller):
    if p not in sys.path:
        sys.path.insert(0, p)

from chunk_recovery import ChunkRecoveryManager  # noqa: E402
from docker_manager import start_chunk  # noqa: E402
from fs_proxy import parse_multipart_upload  # noqa: E402
from sentinel_common.fsclient import FSClient  # noqa: E402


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
    ["planner", "oplog", "cluster", "store", "repair"],
)
_chunk_mods = _load_service_pkg(
    "fs_chunk_app",
    _root / "services" / "fs_chunk" / "app",
    ["chunk_store"],
)

FSMasterStore = _master_mods["store"].FSMasterStore
ChunkRepairManager = _master_mods["repair"].ChunkRepairManager
ChunkDiskStore = _chunk_mods["chunk_store"].ChunkDiskStore
replicate_chunk = _chunk_mods["chunk_store"].replicate_chunk
store_and_forward = _chunk_mods["chunk_store"].store_and_forward


class FakeClock:
    def __init__(self, now: float = 5000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class _RepairTestHarness:
    """In-memory cluster connecting FSMasterStore, ChunkDiskStores, and controller event ingest."""

    def __init__(self, tmp_path: Path) -> None:
        self.clock = FakeClock()
        self.master = FSMasterStore(
            data_dir=tmp_path / "master",
            config_path=_root / "config.yaml",
            time_fn=self.clock,
        )
        self.zones = {
            "chunk-1": "zone-a",
            "chunk-2": "zone-b",
            "chunk-3": "zone-c",
            "chunk-4": "zone-a",
            "chunk-5": "zone-b",
            "chunk-6": "zone-c",
        }
        self.chunks: dict[str, ChunkDiskStore] = {}
        for srv, zone in self.zones.items():
            self.chunks[srv] = ChunkDiskStore(data_dir=tmp_path / srv)
            self.master.record_heartbeat(srv, zone, used_bytes=0, chunk_ids=[])

        self.down_hosts: set[str] = set()
        self.ingested_events: list[dict] = []
        self.active_replications = 0
        self.max_seen_replications = 0

    def sync_heartbeats(self, skip: set[str] | None = None) -> None:
        skip_set = skip or self.down_hosts
        for srv, zone in self.zones.items():
            if srv in skip_set:
                continue
            st = self.chunks[srv]
            inv = st.inventory()
            corrupt = st.peek_corrupt_ids()
            self.master.record_heartbeat(
                srv, zone, inv["used_bytes"], inv["chunk_ids"], corrupt_ids=corrupt
            )
            if corrupt:
                st.ack_corrupt_ids(corrupt)

    def async_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_async)

    def sync_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_sync)

    async def _handle_async(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path
        if host == "controller" and path == "/api/events/ingest":
            self.ingested_events.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"status": "ok"}, request=request)
        if host in self.down_hosts:
            raise httpx.ConnectError(f"Host {host} is down", request=request)
        if host not in self.chunks:
            raise httpx.ConnectError(f"Unknown host {host}", request=request)

        st = self.chunks[host]
        if request.method == "POST" and path.startswith("/chunk/") and path.endswith("/replicate"):
            cid = unquote(path[len("/chunk/") : -len("/replicate")])
            body = json.loads(request.content.decode("utf-8"))
            self.active_replications += 1
            self.max_seen_replications = max(
                self.max_seen_replications, self.active_replications
            )
            try:
                await asyncio.sleep(0.01)
                async with httpx.AsyncClient(transport=self.async_transport()) as client:
                    res = await replicate_chunk(
                        store=st,
                        chunk_id=cid,
                        target=body["to"],
                        node_name=host,
                        client=client,
                    )
                return httpx.Response(200, json=res, request=request)
            finally:
                self.active_replications -= 1

        if request.method == "PUT" and path.startswith("/chunk/"):
            cid = unquote(path[len("/chunk/") :])
            async with httpx.AsyncClient(transport=self.async_transport()) as client:
                res = await store_and_forward(
                    store=st,
                    chunk_id=cid,
                    data=request.content,
                    expected_sha256=request.headers.get("X-Sha256"),
                    forward_to=request.headers.get("X-Forward-To"),
                    node_name=host,
                    client=client,
                )
            return httpx.Response(200, json=res, request=request)

        return httpx.Response(404, request=request)

    def _handle_sync(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path
        if host in self.down_hosts:
            raise httpx.ConnectError(f"Host {host} is down", request=request)
        if host == "fs-master":
            if request.method == "POST" and path == "/files":
                body = json.loads(request.content.decode("utf-8"))
                return httpx.Response(
                    200, json=self.master.create_file(body["name"], body["size_bytes"]), request=request
                )
            if request.method == "POST" and path.endswith("/commit"):
                name = unquote(path[len("/files/") : -len("/commit")])
                body = json.loads(request.content.decode("utf-8"))
                return httpx.Response(
                    200, json=self.master.commit_file(name, body["checksums"]), request=request
                )
            if request.method == "GET" and path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                return httpx.Response(200, json=self.master.get_file(name), request=request)
            if request.method == "GET" and path == "/cluster":
                return httpx.Response(200, json=self.master.get_cluster_status(), request=request)
        if host in self.chunks:
            st = self.chunks[host]
            cid = unquote(path[len("/chunk/") :])
            if request.method == "PUT":
                return asyncio.run(self._handle_async(request))
            if request.method == "GET":
                data, sha = st.get_chunk(cid)
                return httpx.Response(200, content=data, headers={"X-Sha256": sha}, request=request)
        return httpx.Response(404, request=request)


def test_repair_loop_dead_server_zone_placement_concurrency_and_events(tmp_path):
    h = _RepairTestHarness(tmp_path)
    client = FSClient(master_url="http://fs-master:7100", transport=h.sync_transport())

    # 1.5 MB -> 6 chunks across 3 zones
    payload = (b"SelfRepairTestBlock-0123456789AB" * 50_000)[: 1536 * 1024]
    expected_sha = hashlib.sha256(payload).hexdigest()
    meta = client.upload("repair.bin", payload)
    assert meta["chunk_count"] == 6
    h.sync_heartbeats()

    cluster_ok = h.master.get_cluster_status()
    assert cluster_ok["under_replicated_count"] == 0

    # Simulate chunk-1 dying: advance 6.2s without heartbeat from chunk-1
    h.down_hosts.add("chunk-1")
    h.clock.advance(6.2)
    h.sync_heartbeats(skip={"chunk-1"})

    cluster_degraded = h.master.get_cluster_status()
    assert cluster_degraded["alive_count"] == 5
    assert cluster_degraded["under_replicated_count"] > 0
    affected_cids = list(cluster_degraded["under_replicated_chunks"])

    async def _run_repair():
        async with httpx.AsyncClient(transport=h.async_transport()) as async_client:
            mgr = ChunkRepairManager(
                store=h.master,
                controller_url="http://controller:9000",
                max_concurrent=2,
                client=async_client,
            )
            return await mgr.step()

    res = asyncio.run(_run_repair())
    assert res["repaired"] == len(affected_cids)
    assert h.max_seen_replications <= 2

    # Every affected chunk was repaired into zone-a (chunk-4)
    for cid in affected_cids:
        assert (h.chunks["chunk-4"].chunks_dir / cid).is_file()

    h.sync_heartbeats(skip={"chunk-1"})
    cluster_repaired = h.master.get_cluster_status()
    assert cluster_repaired["under_replicated_count"] == 0
    assert cluster_repaired["under_replicated_chunks"] == []

    # Verify events sent to controller ingest
    types_seen = [e["type"] for e in h.ingested_events]
    assert "chunk_under_replicated" in types_seen
    assert "chunk_repaired" in types_seen
    assert any(
        e["type"] == "chunk_under_replicated" and e["severity"] == "warning"
        for e in h.ingested_events
    )
    assert any(
        e["type"] == "chunk_repaired" and e["severity"] == "info"
        for e in h.ingested_events
    )

    # Verify oplog replay preserves updated chunk locations
    h.master.db_path.unlink()
    replayed = FSMasterStore(
        data_dir=tmp_path / "master", config_path=_root / "config.yaml", time_fn=h.clock
    )
    replayed_meta = replayed.get_file("repair.bin")
    for ch in replayed_meta["chunks"]:
        if ch["chunk_id"] in affected_cids:
            assert "chunk-4" in ch["locations"]

    # Download still matches exact SHA-256
    downloaded = client.download("repair.bin")
    assert hashlib.sha256(downloaded).hexdigest() == expected_sha


def test_scrubber_detects_corruption_heartbeat_drops_and_repair_recovers(tmp_path):
    h = _RepairTestHarness(tmp_path)
    client = FSClient(master_url="http://fs-master:7100", transport=h.sync_transport())

    payload = b"ScrubberVerifyBytes-" * 1000
    expected_sha = hashlib.sha256(payload).hexdigest()
    meta = client.upload("scrub.bin", payload)
    h.sync_heartbeats()

    cid = meta["chunks"][0]["chunk_id"]
    victim = meta["chunks"][0]["locations"][0]

    # Silently corrupt the chunk file on disk without touching its checksum sidecar
    corrupt_file = h.chunks[victim].chunks_dir / cid
    raw_bytes = bytearray(corrupt_file.read_bytes())
    raw_bytes[0] ^= 0xFF
    corrupt_file.write_bytes(bytes(raw_bytes))

    # Scrubber detects mismatch, removes corrupt file, and queues corrupt_ids for heartbeat
    detected = h.chunks[victim].scrub()
    assert detected == [cid]
    assert not corrupt_file.exists()
    assert h.chunks[victim].peek_corrupt_ids() == [cid]

    # Next heartbeat reports corrupt_ids -> master drops replica -> under_replicated_count == 1
    h.sync_heartbeats()
    assert h.chunks[victim].peek_corrupt_ids() == []
    degraded = h.master.get_cluster_status()
    assert degraded["under_replicated_count"] == 1
    assert degraded["under_replicated_chunks"] == [cid]

    # Repair loop re-copies chunk back to 3 replicas across 3 zones
    async def _run_repair():
        async with httpx.AsyncClient(transport=h.async_transport()) as async_client:
            mgr = ChunkRepairManager(
                store=h.master,
                controller_url="http://controller:9000",
                max_concurrent=2,
                client=async_client,
            )
            return await mgr.step()

    res = asyncio.run(_run_repair())
    assert res["repaired"] == 1
    h.sync_heartbeats()
    assert h.master.get_cluster_status()["under_replicated_count"] == 0
    assert hashlib.sha256(client.download("scrub.bin")).hexdigest() == expected_sha


def test_controller_chunk_delayed_recovery_and_docker_start_chunk():
    @dataclass
    class _Node:
        name: str
        zone: str
        state: str
        role: str = "chunk"
        last_latency_ms: float = 0.0
        consecutive_failures: int = 0
        first_failure_time: float | None = None
        failed_time: float | None = 1000.0

    nodes = {"chunk-1": _Node(name="chunk-1", zone="zone-a", state="failed")}
    events: list[dict] = []
    started: list[tuple[str, str]] = []
    checks = {"count": 0}

    async def fake_start(name: str, zone: str):
        started.append((name, zone))

    async def fake_health(_name: str):
        checks["count"] += 1
        return (True, True, 2.5)

    mgr = ChunkRecoveryManager(
        node_getter=lambda: nodes,
        event_adder=lambda **kw: events.append(kw),
        node_notifier=lambda _n: None,
        start_chunk_fn=fake_start,
        health_checker=fake_health,
        restart_delay_s=0.05,
        health_timeout_s=2.0,
        poll_interval_s=0.01,
    )

    ok = asyncio.run(mgr.recover("chunk-1"))
    assert ok is True
    assert started == [("chunk-1", "zone-a")]
    assert nodes["chunk-1"].state == "healthy"
    assert any(e["event_type"] == "node_replaced" and e["role"] == "chunk" for e in events)

    # Verify docker_manager.start_chunk preserves volume, port binding, and role label
    fake_existing = SimpleNamespace(
        attrs={
            "Mounts": [
                {"Destination": "/data", "Type": "volume", "Name": "sentinel-cloud_chunk-1-data"}
            ],
            "Config": {
                "Image": "sentinel-cloud-fs-chunk:latest",
                "Env": ["FS_MASTER_URL=http://fs-master:7100"],
            },
            "HostConfig": {"PortBindings": {"7200/tcp": [{"HostPort": "7201"}]}},
        },
        labels={"com.docker.compose.project": "sentinel-cloud"},
        stop=lambda timeout=2: None,
        remove=lambda force=True: None,
    )
    run_calls: list[dict] = []
    fake_docker = SimpleNamespace(
        containers=SimpleNamespace(
            get=lambda _name: fake_existing,
            run=lambda **kw: run_calls.append(kw),
        ),
        volumes=SimpleNamespace(list=lambda: []),
    )
    info = start_chunk("chunk-1", "zone-a", docker_client=fake_docker)
    assert info["volume"] == "sentinel-cloud_chunk-1-data"
    assert info["host_port"] == 7201
    assert run_calls[0]["labels"]["sentinel.role"] == "chunk"
    assert run_calls[0]["ports"] == {"7200/tcp": 7201}
    assert run_calls[0]["volumes"] == {"sentinel-cloud_chunk-1-data": {"bind": "/data", "mode": "rw"}}


def test_parse_multipart_upload():
    payload = b"\x00\x01\x02\r\n\n\rbinary-content\xff\xfe"
    req = httpx.Request(
        "POST",
        "http://controller:9000/api/fs/upload",
        files={"file": ("hello.bin", payload, "application/octet-stream")},
        data={"name": "custom/hello.bin"},
    )
    req.read()
    name, data = parse_multipart_upload(req.headers["content-type"], req.content)
    assert name == "custom/hello.bin"
    assert data == payload
