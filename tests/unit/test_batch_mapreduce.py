"""Unit tests for P24 MapReduce: Reduce phase, invertedindex, loganalysis, fault handling, speculation, and timeline."""

from __future__ import annotations

import asyncio
from collections import Counter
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

import make_log  # noqa: E402
import make_text  # noqa: E402
from sentinel_common.batch_jobs import merge_and_top_rows, output_part_name  # noqa: E402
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
    ["mapper", "runner"],
)

FSMasterStore = _master_mods["store"].FSMasterStore
ChunkDiskStore = _chunk_mods["chunk_store"].ChunkDiskStore
store_and_forward = _chunk_mods["chunk_store"].store_and_forward

BatchTracker = _bm_mods["tracker"].BatchTracker

IntermediateStore = _bw_mods["mapper"].IntermediateStore
MissingMapOutputsError = _bw_mods["mapper"].MissingMapOutputsError
execute_map_task = _bw_mods["mapper"].execute_map_task
execute_reduce_task = _bw_mods["mapper"].execute_reduce_task
poll_and_run_once = _bw_mods["runner"].poll_and_run_once
send_worker_heartbeat_once = _bw_mods["runner"].send_worker_heartbeat_once


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class _FakeClusterEnv:
    """In-memory Sentinel FS + Worker intermediate HTTP transport."""

    def __init__(self, tmp_path: Path, worker_zones: dict[str, str]) -> None:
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
        self.worker_zones = worker_zones
        self.inter_stores = {
            w: IntermediateStore(data_dir=tmp_path / w) for w in worker_zones
        }
        self.dead_workers: set[str] = set()

    def fs_sync_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_fs_sync)

    def inter_transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle_inter)

    async def _handle_fs_async(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path
        if host == "fs-master" and request.method == "GET":
            if path == "/files":
                return httpx.Response(200, json=self.master.list_files(), request=request)
            if path == "/cluster":
                return httpx.Response(200, json=self.master.get_cluster(), request=request)
            if path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                try:
                    return httpx.Response(200, json=self.master.get_file(name), request=request)
                except FileNotFoundError:
                    return httpx.Response(404, json={"detail": "not found"}, request=request)
        if host in self.chunks and request.method == "GET" and path.startswith("/chunk/"):
            cid = unquote(path[len("/chunk/") :])
            data, sha = self.chunks[host].get_chunk(cid)
            return httpx.Response(200, content=data, headers={"X-Sha256": sha}, request=request)
        if host in self.chunks and request.method == "PUT" and path.startswith("/chunk/"):
            cid = unquote(path[len("/chunk/") :])
            async with httpx.AsyncClient(transport=httpx.MockTransport(self._handle_fs_async)) as c:
                res = await store_and_forward(
                    store=self.chunks[host],
                    chunk_id=cid,
                    data=request.content,
                    expected_sha256=request.headers.get("X-Sha256"),
                    forward_to=request.headers.get("X-Forward-To"),
                    node_name=host,
                    client=c,
                )
            return httpx.Response(200, json=res, request=request)
        return httpx.Response(404, request=request)

    def _handle_fs_sync(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path
        if host == "fs-master":
            if request.method == "POST" and path == "/files":
                body = json.loads(request.content.decode("utf-8"))
                try:
                    return httpx.Response(
                        200,
                        json=self.master.create_file(body["name"], body["size_bytes"]),
                        request=request,
                    )
                except Exception as exc:
                    return httpx.Response(409, json={"detail": str(exc)}, request=request)
            if request.method == "POST" and path.endswith("/commit"):
                name = unquote(path[len("/files/") : -len("/commit")])
                body = json.loads(request.content.decode("utf-8"))
                return httpx.Response(
                    200, json=self.master.commit_file(name, body["checksums"]), request=request
                )
            if request.method == "GET" and path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                return httpx.Response(200, json=self.master.get_file(name), request=request)
            if request.method == "DELETE" and path.startswith("/files/"):
                name = unquote(path[len("/files/") :])
                return httpx.Response(200, json=self.master.delete_file(name), request=request)
        if host in self.chunks:
            cid = unquote(path[len("/chunk/") :])
            if request.method == "PUT":
                return asyncio.run(self._handle_fs_async(request))
            if request.method == "GET":
                data, sha = self.chunks[host].get_chunk(cid)
                return httpx.Response(200, content=data, headers={"X-Sha256": sha}, request=request)
            if request.method == "DELETE":
                self.chunks[host].delete_chunk(cid)
                return httpx.Response(200, json={"status": "deleted"}, request=request)
        return httpx.Response(404, request=request)

    def _handle_inter(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        if host in self.dead_workers:
            raise httpx.ConnectError(f"Worker {host} is unreachable", request=request)
        parts = request.url.path.strip("/").split("/")
        if len(parts) == 4 and parts[0] == "inter" and host in self.inter_stores:
            _, job_id, task_id, part_str = parts
            try:
                data = self.inter_stores[host].read_partition(job_id, task_id, int(part_str))
                return httpx.Response(200, json=data, request=request)
            except FileNotFoundError:
                return httpx.Response(404, request=request)
        return httpx.Response(404, request=request)


def _run_job_to_completion(
    tracker: BatchTracker,
    env: _FakeClusterEnv,
    fs_client: FSClient,
    clock: FakeClock,
    job_id: str,
    kill_after_maps: str | None = None,
) -> dict:
    workers = list(env.worker_zones.keys())
    idx = 0
    killed = False
    for _ in range(200):
        detail = tracker.get_job(job_id)
        if detail["state"] in ("completed", "failed"):
            return detail

        alive_workers = [w for w in workers if w not in env.dead_workers]
        assert alive_workers, "No alive workers left"
        w = alive_workers[idx % len(alive_workers)]
        idx += 1

        clock.advance(0.1)
        tracker.record_heartbeat(w, env.worker_zones[w])
        task = tracker.pull_next_task(w, env.worker_zones[w])
        if task is None:
            clock.advance(1.0)
            tracker.sweep()
            continue

        if task["task_type"] == "map":
            pref = {s for s, z in env.zones.items() if z == env.worker_zones[w]}
            outs = execute_map_task(
                task, fs_client, env.inter_stores[w], w, preferred_zone_servers=pref
            )
            clock.advance(0.2)
            tracker.complete_task(
                task["task_id"], outputs=outs, attempt_id=task["attempt_id"], worker=w
            )
            if (
                kill_after_maps
                and not killed
                and tracker.get_job(job_id)["map_completed"] >= 2
            ):
                env.dead_workers.add(kill_after_maps)
                killed = True
        else:
            try:
                res = execute_reduce_task(
                    task,
                    fs_client,
                    node_name=w,
                    inter_transport=env.inter_transport(),
                    time_fn=clock,
                )
                clock.advance(0.15)
                tracker.complete_task(
                    task["task_id"],
                    outputs=res["outputs"],
                    attempt_id=task["attempt_id"],
                    worker=w,
                    shuffle_start_ts=res["shuffle_start_ts"],
                    shuffle_end_ts=res["shuffle_end_ts"],
                    reduce_start_ts=res["reduce_start_ts"],
                    reduce_end_ts=res["reduce_end_ts"],
                )
            except MissingMapOutputsError as exc:
                tracker.fail_task(
                    task["task_id"],
                    error=str(exc),
                    attempt_id=task["attempt_id"],
                    worker=w,
                    missing_map_tasks=exc.missing_map_tasks,
                    unreachable_workers=exc.unreachable_workers,
                )

    raise AssertionError(f"Job {job_id} did not finish in 200 iterations")


def test_wordcount_full_mapreduce_with_worker_death_and_recompute(tmp_path):
    worker_zones = {
        "worker-1": "zone-a",
        "worker-2": "zone-b",
        "worker-3": "zone-c",
        "worker-4": "zone-a",
    }
    env = _FakeClusterEnv(tmp_path, worker_zones)
    fs_client = FSClient(master_url="http://fs-master:7100", transport=env.fs_sync_transport())
    clock = FakeClock()
    tracker = BatchTracker(heartbeat_timeout_s=6.0, max_retries=3, time_fn=clock)

    sample_path = tmp_path / "wc_1mb.txt"
    gen_meta = make_text.generate_text_file(sample_path, size_mb=1.0, seed=11, chunk_kb=256)
    file_meta = fs_client.upload("wc_1mb.txt", sample_path.read_bytes())

    job = tracker.create_job("wordcount", "wc_1mb.txt", reducers=2, file_meta=file_meta, server_zones=env.zones)
    # Kill worker-2 after 2+ maps finish so its completed map outputs must be recomputed!
    detail = _run_job_to_completion(
        tracker, env, fs_client, clock, job["job_id"], kill_after_maps="worker-2"
    )
    assert detail["state"] == "completed"
    assert detail["reduce_completed"] == 2

    # Verify job-<id>-part-<n> files exist in Sentinel FS and match known counts exactly
    part_results = []
    for p in range(2):
        pname = output_part_name(job["job_id"], p)
        doc = json.loads(fs_client.download(pname).decode("utf-8"))
        part_results.append(doc["results"])

    rows, total_keys = merge_and_top_rows("wordcount", part_results, limit=50)
    assert total_keys == gen_meta["unique_words"]
    assert len(rows) == min(50, total_keys)

    merged_all: dict[str, int] = {}
    for pr in part_results:
        merged_all.update(pr)
    assert dict(sorted(merged_all.items())) == gen_meta["counts"]

    # Verify timeline includes map, shuffle, and reduce phases
    timeline = tracker.get_timeline(job["job_id"])
    phases = {item["phase"] for item in timeline["timeline"]}
    assert phases == {"map", "shuffle", "reduce"}
    assert all(
        item["worker"] and item["start"] and item["end"]
        for item in timeline["timeline"]
    )

    # Verify events emitted
    evt_types = {e["type"] for e in tracker.drain_events()}
    assert {"job_started", "task_started", "task_completed", "job_reduce_started", "job_completed", "worker_dead", "task_retried"}.issubset(evt_types)


def test_invertedindex_and_loganalysis_end_to_end(tmp_path):
    worker_zones = {"worker-1": "zone-a", "worker-2": "zone-b"}
    env = _FakeClusterEnv(tmp_path, worker_zones)
    fs_client = FSClient(master_url="http://fs-master:7100", transport=env.fs_sync_transport())
    clock = FakeClock()
    tracker = BatchTracker(time_fn=clock)

    # 1. Multi-chunk invertedindex (~300 KB so > 1 chunk of 256 KB)
    lines: list[str] = []
    expected_index: dict[str, list[int]] = {}
    vocab = ["alpha", "bravo", "sentinel", "quorum", "nebula"]
    for i in range(1, 14001):
        w1 = vocab[i % len(vocab)]
        w2 = "beacon" if i % 100 == 0 else "cloud"
        line = f"{w1} {w2} padding_word_to_span_multiple_chunks_line_{i:05d}"
        lines.append(line)
        for token in (w1, w2, f"padding", "word", "to", "span", "multiple", "chunks", "line", f"{i:05d}"):
            pass
        for token in (w1, w2):
            expected_index.setdefault(token, []).append(i)
    text_bytes = ("\n".join(lines) + "\n").encode("utf-8")
    assert len(text_bytes) > 256 * 1024
    inv_meta = fs_client.upload("inv.txt", text_bytes)
    assert inv_meta["chunk_count"] >= 2

    inv_job = tracker.create_job("invertedindex", "inv.txt", reducers=2, file_meta=inv_meta, server_zones=env.zones)
    inv_done = _run_job_to_completion(tracker, env, fs_client, clock, inv_job["job_id"])
    assert inv_done["state"] == "completed"

    inv_parts = [
        json.loads(fs_client.download(output_part_name(inv_job["job_id"], p)).decode("utf-8"))["results"]
        for p in range(2)
    ]
    merged_inv: dict[str, list[int]] = {}
    for pr in inv_parts:
        merged_inv.update(pr)
    for w, expected_lines in expected_index.items():
        assert merged_inv[w] == expected_lines

    # 2. Multi-chunk loganalysis via tools/make_log.py
    log_path = tmp_path / "access.log"
    log_gen = make_log.generate_log_file(log_path, size_mb=0.6, seed=9, chunk_kb=256)
    log_meta = fs_client.upload("access.log", log_path.read_bytes())
    assert log_meta["chunk_count"] >= 2

    log_job = tracker.create_job("loganalysis", "access.log", reducers=2, file_meta=log_meta, server_zones=env.zones)
    log_done = _run_job_to_completion(tracker, env, fs_client, clock, log_job["job_id"])
    assert log_done["state"] == "completed"

    log_parts = [
        json.loads(fs_client.download(output_part_name(log_job["job_id"], p)).decode("utf-8"))["results"]
        for p in range(2)
    ]
    rows, total_statuses = merge_and_top_rows("loganalysis", log_parts, limit=50)
    assert total_statuses == log_gen["unique_statuses"]
    merged_status = {r["key"]: r["value"] for r in rows}
    assert dict(sorted(merged_status.items())) == log_gen["counts"]


def test_fault_timeout_and_max_three_retries():
    clock = FakeClock()
    tracker = BatchTracker(heartbeat_timeout_s=6.0, max_retries=3, enable_reduce=False, time_fn=clock)
    file_meta = {
        "chunks": [{"chunk_id": "c0", "index": 0, "size_bytes": 100, "locations": ["chunk-1"]}]
    }
    job = tracker.create_job("wordcount", "f.txt", 1, file_meta, {"chunk-1": "zone-a"})

    # 1st attempt times out after 6s -> retry 1
    tracker.record_heartbeat("worker-1", "zone-a")
    t1 = tracker.pull_next_task("worker-1", "zone-a")
    assert t1 is not None
    clock.advance(6.1)
    tracker.sweep()
    assert tracker.get_job(job["job_id"])["tasks"][0]["state"] == "pending"
    assert tracker.get_job(job["job_id"])["tasks"][0]["retries"] == 1

    # Retries 2 and 3 via explicit fail_task
    for expected_retry in (2, 3):
        t = tracker.pull_next_task("worker-2", "zone-b")
        assert t is not None
        tracker.fail_task(t["task_id"], error="boom", attempt_id=t["attempt_id"], worker="worker-2")
        task_state = tracker.get_job(job["job_id"])["tasks"][0]
        assert task_state["state"] == "pending"
        assert task_state["retries"] == expected_retry

    # 4th failure exceeds max_retries=3 -> task and job permanently fail
    t_final = tracker.pull_next_task("worker-2", "zone-b")
    assert t_final is not None
    tracker.fail_task(t_final["task_id"], error="fatal", attempt_id=t_final["attempt_id"], worker="worker-2")
    detail = tracker.get_job(job["job_id"])
    assert detail["state"] == "failed"
    assert detail["map_failed"] == 1
    assert "job_failed" in {e["type"] for e in tracker.drain_events()}


def test_speculative_execution_first_wins_and_other_cancelled():
    clock = FakeClock()
    tracker = BatchTracker(
        heartbeat_timeout_s=30.0,
        speculative_factor=2.5,
        speculative_min_finished=2,
        enable_reduce=False,
        time_fn=clock,
    )
    chunks = [
        {"chunk_id": f"c{i}", "index": i, "size_bytes": 100, "locations": ["chunk-1"]}
        for i in range(3)
    ]
    job = tracker.create_job("wordcount", "spec.txt", 1, {"chunks": chunks}, {"chunk-1": "zone-a"})

    # Finish 2 fast tasks in 1.0s each (median = 1.0s -> threshold = 2.5s)
    t0 = tracker.pull_next_task("worker-1", "zone-a")
    t1 = tracker.pull_next_task("worker-2", "zone-b")
    t2 = tracker.pull_next_task("worker-3", "zone-c")  # slow straggler on worker-3
    assert t0 and t1 and t2

    clock.advance(1.0)
    tracker.complete_task(t0["task_id"], outputs=[{"partition": 0, "w": "w1"}], attempt_id=t0["attempt_id"], worker="worker-1")
    tracker.complete_task(t1["task_id"], outputs=[{"partition": 0, "w": "w2"}], attempt_id=t1["attempt_id"], worker="worker-2")

    # Advance 1.6s -> t2 elapsed = 2.6s > 2.5 * 1.0s
    clock.advance(1.6)
    tracker.sweep()

    # worker-3 already owns t2 -> cannot get duplicate of its own task
    assert tracker.pull_next_task("worker-3", "zone-c") is None

    # worker-1 gets speculative duplicate!
    spec = tracker.pull_next_task("worker-1", "zone-a")
    assert spec is not None
    assert spec["task_id"] == t2["task_id"]
    assert spec["is_speculative"] is True
    assert spec["attempt_id"] != t2["attempt_id"]

    # Speculative duplicate finishes FIRST -> wins!
    clock.advance(0.2)
    win = tracker.complete_task(
        spec["task_id"],
        outputs=[{"partition": 0, "winner": "worker-1"}],
        attempt_id=spec["attempt_id"],
        worker="worker-1",
    )
    assert win["accepted"] is True
    assert win["worker"] == "worker-1"

    # worker-3 receives cancellation in next heartbeat, and late /done is rejected
    hb3 = tracker.record_heartbeat("worker-3", "zone-c")
    assert t2["attempt_id"] in hb3["cancel_tasks"]
    late = tracker.complete_task(
        t2["task_id"],
        outputs=[{"partition": 0, "winner": "worker-3"}],
        attempt_id=t2["attempt_id"],
        worker="worker-3",
    )
    assert late["accepted"] is False
    assert late["status"] == "cancelled"

    detail = tracker.get_job(job["job_id"])
    assert detail["state"] == "completed"
    t2_detail = [t for t in detail["tasks"] if t["task_id"] == t2["task_id"]][0]
    assert t2_detail["worker"] == "worker-1"
    assert t2_detail["outputs"] == [{"partition": 0, "winner": "worker-1"}]


def test_confirm_job_parts_requires_all_parts():
    clock = FakeClock()
    tracker = BatchTracker(require_part_verification=True, max_retries=3, time_fn=clock)
    job = tracker.create_job(
        "wordcount",
        "p.txt",
        reducers=2,
        file_meta={"chunks": [{"chunk_id": "c0", "index": 0, "size_bytes": 10, "locations": ["chunk-1"]}]},
        server_zones={"chunk-1": "zone-a"},
    )
    mt = tracker.pull_next_task("worker-1", "zone-a")
    tracker.complete_task(mt["task_id"], outputs=[{"partition": 0, "url": "u0"}, {"partition": 1, "url": "u1"}], attempt_id=mt["attempt_id"], worker="worker-1")

    r0 = tracker.pull_next_task("worker-1", "zone-a")
    r1 = tracker.pull_next_task("worker-2", "zone-b")
    tracker.complete_task(r0["task_id"], outputs=[{"part_file": "job-1-part-0"}], attempt_id=r0["attempt_id"], worker="worker-1")
    tracker.complete_task(r1["task_id"], outputs=[{"part_file": "job-1-part-1"}], attempt_id=r1["attempt_id"], worker="worker-2")
    assert tracker.get_job(job["job_id"])["state"] == "verifying"

    # Part 1 missing -> requeues reduce 1
    state_after_miss = tracker.confirm_job_parts(job["job_id"], missing_parts=[1])
    assert state_after_miss["state"] == "reducing"
    r1_retry = tracker.pull_next_task("worker-2", "zone-b")
    assert r1_retry is not None and r1_retry["partition"] == 1
    tracker.complete_task(r1_retry["task_id"], outputs=[{"part_file": "job-1-part-1"}], attempt_id=r1_retry["attempt_id"], worker="worker-2")
    final_state = tracker.confirm_job_parts(job["job_id"], missing_parts=[])
    assert final_state["state"] == "completed"


def test_worker_runner_map_reduce_and_cancel_via_mock_master(tmp_path):
    worker_zones = {"worker-1": "zone-a", "worker-2": "zone-b"}
    env = _FakeClusterEnv(tmp_path, worker_zones)
    fs_client = FSClient(master_url="http://fs-master:7100", transport=env.fs_sync_transport())

    text_lines = [f"alpha {'beta' if i % 2 == 0 else 'gamma'} word_{i}" for i in range(60)]
    file_meta = fs_client.upload("small.txt", ("\n".join(text_lines) + "\n").encode("utf-8"))

    tracker = BatchTracker(require_part_verification=True)
    job = tracker.create_job("wordcount", "small.txt", reducers=2, file_meta=file_meta, server_zones=env.zones)
    job_id = job["job_id"]

    def _handle_master(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/tasks/next":
            w = request.url.params["worker"]
            z = request.url.params.get("zone")
            return httpx.Response(200, json={"task": tracker.pull_next_task(w, z)}, request=request)
        if request.method == "GET" and path == "/cluster":
            return httpx.Response(200, json=env.master.get_cluster(), request=request)
        if request.method == "POST" and path == "/heartbeat":
            body = json.loads(request.content.decode("utf-8"))
            res = tracker.record_heartbeat(body["worker"], body["zone"], body.get("running_tasks", 0))
            return httpx.Response(200, json=res, request=request)
        if request.method == "POST" and path.endswith("/done"):
            tid = path.split("/")[2]
            body = json.loads(request.content.decode("utf-8"))
            res = tracker.complete_task(
                tid,
                outputs=body.get("outputs"),
                attempt_id=body.get("attempt_id"),
                worker=body.get("worker"),
                shuffle_start_ts=body.get("shuffle_start_ts"),
                shuffle_end_ts=body.get("shuffle_end_ts"),
                reduce_start_ts=body.get("reduce_start_ts"),
                reduce_end_ts=body.get("reduce_end_ts"),
            )
            if tracker.get_job(job_id)["state"] == "verifying":
                tracker.confirm_job_parts(job_id, [])
            return httpx.Response(200, json=res, request=request)
        if request.method == "POST" and path.endswith("/failed"):
            tid = path.split("/")[2]
            body = json.loads(request.content.decode("utf-8"))
            res = tracker.fail_task(
                tid,
                error=body.get("error", "failed"),
                attempt_id=body.get("attempt_id"),
                worker=body.get("worker"),
                missing_map_tasks=body.get("missing_map_tasks"),
                unreachable_workers=body.get("unreachable_workers"),
            )
            return httpx.Response(200, json=res, request=request)
        return httpx.Response(404, request=request)

    transport = httpx.MockTransport(_handle_master)

    async def _run():
        counters = {"running_tasks": 0, "completed_tasks": 0}
        cancelled: set[str] = set()
        async with httpx.AsyncClient(transport=transport, base_url="http://batch-master:7300") as client:
            for step in range(16):
                w = "worker-1" if step % 2 == 0 else "worker-2"
                await send_worker_heartbeat_once(
                    client, "http://batch-master:7300", w, worker_zones[w], cancelled_attempts=cancelled
                )
                ran = await poll_and_run_once(
                    master_client=client,
                    master_url="http://batch-master:7300",
                    fs_client=fs_client,
                    inter_store=env.inter_stores[w],
                    node_name=w,
                    zone=worker_zones[w],
                    worker_port=7310,
                    fs_master_url="http://batch-master:7300",
                    state_counters=counters,
                    cancelled_attempts=cancelled,
                    inter_transport=env.inter_transport(),
                    master_transport=transport,
                )
                if not ran:
                    break
        return counters

    counters = asyncio.run(_run())
    assert counters["completed_tasks"] == 3
    detail = tracker.get_job(job_id)
    assert detail["state"] == "completed"

    part_results = [
        json.loads(fs_client.download(output_part_name(job_id, p)).decode("utf-8"))["results"]
        for p in range(2)
    ]
    rows, total_keys = merge_and_top_rows("wordcount", part_results, limit=50)
    top = {r["key"]: r["value"] for r in rows}
    assert total_keys == 64
    assert top["alpha"] == 60
    assert top["beta"] == 30
    assert top["gamma"] == 30
    assert top["word"] == 60

    # Verify heartbeat cancel propagation
    tracker._worker_cancel_queue["worker-1"] = ["job-1_map_0#99"]

    async def _hb_cancel():
        cancelled: set[str] = set()
        async with httpx.AsyncClient(transport=transport, base_url="http://batch-master:7300") as client:
            ok = await send_worker_heartbeat_once(
                client, "http://batch-master:7300", "worker-1", "zone-a", cancelled_attempts=cancelled
            )
            assert ok is True
        return cancelled

    assert "job-1_map_0#99" in asyncio.run(_hb_cancel())
