"""Unit tests for Batch Master job tracker, locality scheduling, Batch Worker mapper, and make_text (P23)."""

from __future__ import annotations

import asyncio
from collections import Counter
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

import make_text  # noqa: E402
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
    ["planner", "oplog", "cluster", "store"],
)
_chunk_mods = _load_service_pkg(
    "fs_chunk_app",
    _root / "services" / "fs_chunk" / "app",
    ["chunk_store"],
)
_bm_mods = _load_service_pkg(
    "batch_master_app",
    _root / "services" / "batch_master" / "app",
    ["models", "serializers", "speculation", "faults", "dispatch", "job_ops", "tracker"],
)
_bw_mods = _load_service_pkg(
    "batch_worker_app",
    _root / "services" / "batch_worker" / "app",
    ["mapper"],
)

FSMasterStore = _master_mods["store"].FSMasterStore
ChunkDiskStore = _chunk_mods["chunk_store"].ChunkDiskStore
store_and_forward = _chunk_mods["chunk_store"].store_and_forward

BatchTracker = _bm_mods["tracker"].BatchTracker
JobNotFoundError = _bm_mods["models"].JobNotFoundError
TaskNotFoundError = _bm_mods["models"].TaskNotFoundError

IntermediateStore = _bw_mods["mapper"].IntermediateStore
execute_map_task = _bw_mods["mapper"].execute_map_task
partition_for_word = _bw_mods["mapper"].partition_for_word
wordcount_map = _bw_mods["mapper"].wordcount_map


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class _FakeFSCluster:
    """In-memory FS Master + 6 ChunkDiskStores for Batch unit tests."""

    def __init__(self, tmp_path: Path) -> None:
        self.master = FSMasterStore(
            data_dir=tmp_path / "fs_master", config_path=_root / "config.yaml"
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

    def async_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_async)

    def sync_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_sync)

    async def _handle_async(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path
        if host in self.chunks and request.method == "PUT" and path.startswith("/chunk/"):
            cid = unquote(path[len("/chunk/") :])
            async with httpx.AsyncClient(transport=self.async_transport()) as client:
                res = await store_and_forward(
                    store=self.chunks[host],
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
        if host in self.chunks:
            cid = unquote(path[len("/chunk/") :])
            if request.method == "PUT":
                return asyncio.run(self._handle_async(request))
            if request.method == "GET":
                data, sha = self.chunks[host].get_chunk(cid)
                return httpx.Response(200, content=data, headers={"X-Sha256": sha}, request=request)
        return httpx.Response(404, request=request)


def test_batch_tracker_locality_preference_and_lifecycle():
    clock = FakeClock()
    tracker = BatchTracker(heartbeat_timeout_s=6.0, enable_reduce=False, time_fn=clock)

    tracker.record_heartbeat("worker-1", "zone-a")
    tracker.record_heartbeat("worker-2", "zone-b")

    file_meta = {
        "name": "doc.txt",
        "chunks": [
            {"chunk_id": "doc_c0", "index": 0, "size_bytes": 100, "locations": ["chunk-2"]},
            {"chunk_id": "doc_c1", "index": 1, "size_bytes": 100, "locations": ["chunk-1"]},
            {"chunk_id": "doc_c2", "index": 2, "size_bytes": 100, "locations": ["chunk-3"]},
        ],
    }
    server_zones = {"chunk-1": "zone-a", "chunk-2": "zone-b", "chunk-3": "zone-c"}
    job = tracker.create_job("wordcount", "doc.txt", reducers=2, file_meta=file_meta, server_zones=server_zones)
    assert job["map_total"] == 3
    assert job["state"] == "pending"

    # worker-1 (zone-a) should skip doc_c0 (zone-b) and pull doc_c1 (zone-a) with locality_hit=True!
    t1 = tracker.pull_next_task("worker-1")
    assert t1 is not None
    assert t1["chunk_id"] == "doc_c1"
    assert t1["locality_hit"] is True

    # worker-1 pulling again falls back to doc_c0 (zone-b) with locality_hit=False
    t2 = tracker.pull_next_task("worker-1")
    assert t2 is not None
    assert t2["chunk_id"] == "doc_c0"
    assert t2["locality_hit"] is False

    # worker-2 (zone-b) pulls remaining doc_c2 (zone-c) -> locality_hit=False
    t3 = tracker.pull_next_task("worker-2")
    assert t3 is not None
    assert t3["chunk_id"] == "doc_c2"
    assert t3["locality_hit"] is False

    # No more tasks
    assert tracker.pull_next_task("worker-1") is None

    # Complete all 3 tasks
    tracker.complete_task(t1["task_id"], outputs=[{"partition": 0}])
    tracker.complete_task(t2["task_id"], outputs=[{"partition": 0}])
    tracker.complete_task(t3["task_id"], outputs=[{"partition": 0}])

    detail = tracker.get_job(job["job_id"])
    assert detail["state"] == "completed"
    assert detail["map_completed"] == 3
    assert detail["locality_hits"] == 1
    assert detail["locality_misses"] == 2
    assert detail["locality_hit_pct"] == 33.3
    assert all(t["start"] is not None and t["end"] is not None for t in detail["tasks"])

    # Worker dead detection after 6s
    clock.advance(6.1)
    tracker.record_heartbeat("worker-1", "zone-a")
    w_state = tracker.get_workers()
    by_name = {w["worker"]: w for w in w_state["workers"]}
    assert by_name["worker-1"]["state"] == "alive"
    assert by_name["worker-2"]["state"] == "dead"


def test_batch_tracker_failed_task_and_errors():
    tracker = BatchTracker(max_retries=0)
    with pytest.raises(ValueError):
        tracker.create_job("sort", "a.txt", 2, {"chunks": []})
    with pytest.raises(JobNotFoundError):
        tracker.get_job("job-999")
    with pytest.raises(TaskNotFoundError):
        tracker.complete_task("missing-task")

    job = tracker.create_job(
        "wordcount",
        "bad.txt",
        reducers=2,
        file_meta={"chunks": [{"chunk_id": "bad_0", "index": 0, "size_bytes": 10, "locations": ["chunk-1"]}]},
        server_zones={"chunk-1": "zone-a"},
    )
    t = tracker.pull_next_task("worker-1", zone="zone-a")
    assert t is not None
    tracker.fail_task(t["task_id"], error="checksum mismatch")
    detail = tracker.get_job(job["job_id"])
    assert detail["state"] == "failed"
    assert detail["map_failed"] == 1
    assert detail["tasks"][0]["error"] == "checksum mismatch"


def test_wordcount_mapper_and_end_to_end_make_text_with_fake_fs(tmp_path):
    # Deterministic wordcount & partitioning
    counts = wordcount_map("Hello world! hello SENTINEL cloud, world.")
    assert counts == {"hello": 2, "world": 2, "sentinel": 1, "cloud": 1}
    assert partition_for_word("sentinel", 2) == partition_for_word("sentinel", 2)

    # Generate 1 MB (4 chunks of 256 KB) aligned text with known word counts
    sample_path = tmp_path / "sample_1mb.txt"
    gen_meta = make_text.generate_text_file(sample_path, size_mb=1.0, seed=7, chunk_kb=256)
    assert gen_meta["size_bytes"] == 1024 * 1024
    raw = sample_path.read_bytes()

    fs = _FakeFSCluster(tmp_path)
    fs_client = FSClient(master_url="http://fs-master:7100", transport=fs.sync_transport())
    file_meta = fs_client.upload("sample_1mb.txt", raw)
    assert file_meta["chunk_count"] == 4

    tracker = BatchTracker(enable_reduce=False)
    job = tracker.create_job(
        "wordcount",
        "sample_1mb.txt",
        reducers=2,
        file_meta=file_meta,
        server_zones=fs.zones,
    )

    worker_zones = {
        "worker-1": "zone-a",
        "worker-2": "zone-b",
        "worker-3": "zone-c",
        "worker-4": "zone-a",
    }
    inter_stores = {
        w: IntermediateStore(data_dir=tmp_path / w) for w in worker_zones
    }
    for w, z in worker_zones.items():
        tracker.record_heartbeat(w, z)

    # Round-robin workers pulling and executing all map tasks
    worker_names = list(worker_zones.keys())
    idx = 0
    while True:
        w = worker_names[idx % len(worker_names)]
        idx += 1
        task = tracker.pull_next_task(w)
        if task is None:
            break
        pref = {s for s, z in fs.zones.items() if z == worker_zones[w]}
        outputs = execute_map_task(
            task=task,
            fs_client=fs_client,
            inter_store=inter_stores[w],
            node_name=w,
            worker_port=7310,
            preferred_zone_servers=pref,
        )
        tracker.complete_task(task["task_id"], outputs=outputs)

    detail = tracker.get_job(job["job_id"])
    assert detail["state"] == "completed"
    assert detail["map_completed"] == 4
    assert detail["locality_hit_pct"] == 100.0

    # Aggregate intermediate partitions across all workers and verify exact word counts!
    aggregated: Counter[str] = Counter()
    for t in detail["tasks"]:
        w = t["worker"]
        for out in t["outputs"]:
            part_data = inter_stores[w].read_partition(
                detail["job_id"], t["task_id"], out["partition"]
            )
            for word, cnt in part_data["counts"].items():
                assert partition_for_word(word, 2) == out["partition"]
                aggregated[word] += cnt

    assert dict(sorted(aggregated.items())) == gen_meta["counts"]
    assert sum(aggregated.values()) == gen_meta["total_words"]
