"""Live DONE WHEN verification for P24 (MapReduce + Worker Failure + Scaling)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "services" / "common"))
sys.path.insert(0, str(ROOT / "tools"))

import make_log  # noqa: E402
import make_text  # noqa: E402
from sentinel_common.batch_jobs import output_part_name  # noqa: E402
from sentinel_common.fsclient import FSClient  # noqa: E402
from tools.auth import get_auth_headers  # noqa: E402

BATCH_URL = "http://localhost:7300"
FS_URL = "http://localhost:7100"
CTRL_URL = "http://localhost:9000"


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def _wait_workers(client: httpx.Client, expected_alive: int, timeout_s: float = 25.0) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        w = client.get(f"{BATCH_URL}/workers").json()
        if w["alive_count"] == expected_alive:
            return
        time.sleep(0.5)
    raise AssertionError(f"Timed out waiting for alive_count={expected_alive}: {w}")


def _wait_controller_workers_healthy(
    client: httpx.Client,
    ctrl_headers: dict[str, str],
    timeout_s: float = 25.0,
) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        nodes = client.get(f"{CTRL_URL}/api/nodes", headers=ctrl_headers).json()
        workers = [n for n in nodes if n.get("role") == "worker"]
        if len(workers) == 4 and all(n.get("state") == "healthy" for n in workers):
            return
        time.sleep(0.5)
    raise AssertionError("Timed out waiting for 4 healthy workers in controller")


def _submit_and_wait(
    client: httpx.Client,
    job_type: str,
    input_name: str,
    reducers: int = 2,
    kill_mid_node: str | None = None,
    ctrl_headers: dict[str, str] | None = None,
    timeout_s: float = 120.0,
) -> tuple[dict, float]:
    t0 = time.time()
    resp = client.post(
        f"{BATCH_URL}/jobs",
        json={"type": job_type, "input": input_name, "reducers": reducers},
    )
    assert resp.status_code == 200, resp.text
    job_id = resp.json()["job_id"]
    killed = False

    while time.time() - t0 < timeout_s:
        detail = client.get(f"{BATCH_URL}/jobs/{job_id}").json()
        if kill_mid_node and not killed and detail["map_completed"] >= max(2, detail["map_total"] // 3):
            kr = client.post(
                f"{CTRL_URL}/api/chaos/kill_worker",
                json={"node": kill_mid_node},
                headers=ctrl_headers or {},
            )
            assert kr.status_code == 200, kr.text
            killed = True
            print(f"  Triggered chaos kill_worker on {kill_mid_node} at map_completed={detail['map_completed']}/{detail['map_total']}")
        if detail["state"] == "completed":
            return detail, round(time.time() - t0, 3)
        if detail["state"] == "failed":
            raise AssertionError(f"Job {job_id} failed: {detail}")
        time.sleep(0.05)
    raise AssertionError(f"Job {job_id} timed out after {timeout_s}s")


def _verify_wordcount_parts(
    client: httpx.Client, fs: FSClient, job_id: str, reducers: int, expected_counts: dict[str, int]
) -> None:
    res = client.get(f"{BATCH_URL}/jobs/{job_id}/result")
    assert res.status_code == 200, res.text
    res_json = res.json()
    assert len(res_json["rows"]) == min(50, len(expected_counts))

    merged: dict[str, int] = {}
    for p in range(reducers):
        pname = output_part_name(job_id, p)
        doc = json.loads(fs.download(pname).decode("utf-8"))
        for k, v in doc["results"].items():
            merged[k] = merged.get(k, 0) + int(v)
    assert dict(sorted(merged.items())) == expected_counts, "Wordcount mismatch!"


def main() -> None:
    ctrl_headers = get_auth_headers(CTRL_URL, role="operator")
    fs = FSClient(master_url=FS_URL, timeout_s=30.0)
    with tempfile.TemporaryDirectory() as tmpdir, httpx.Client(timeout=30.0) as client:
        tmp = Path(tmpdir)
        wc_path = tmp / "sample_20mb.txt"
        wc_meta = make_text.generate_text_file(wc_path, size_mb=20.0, seed=42, chunk_kb=256)
        wc_remote = f"p24_wc_{int(time.time())}.txt"
        fs.upload(wc_remote, wc_path.read_bytes())
        time.sleep(2.0)

        created_parts: list[str] = []
        try:
            _wait_workers(client, 4)
            _wait_controller_workers_healthy(client, ctrl_headers)

            # 1. 1-worker run
            _docker("stop", "worker-2", "worker-3", "worker-4")
            _wait_workers(client, 1)
            j1, t1 = _submit_and_wait(client, "wordcount", wc_remote, reducers=2)
            _verify_wordcount_parts(client, fs, j1["job_id"], 2, wc_meta["counts"])
            created_parts.extend(j1["parts"])
            print(f"1 worker : {t1:.3f}s")

            # 2. 2-worker run
            _docker("start", "worker-2")
            _wait_workers(client, 2)
            j2, t2 = _submit_and_wait(client, "wordcount", wc_remote, reducers=2)
            _verify_wordcount_parts(client, fs, j2["job_id"], 2, wc_meta["counts"])
            created_parts.extend(j2["parts"])
            print(f"2 workers: {t2:.3f}s")

            # 3. 4-worker run + exact count & timeline verification
            _docker("start", "worker-3", "worker-4")
            _wait_workers(client, 4)
            _wait_controller_workers_healthy(client, ctrl_headers)
            j4, t4 = _submit_and_wait(client, "wordcount", wc_remote, reducers=2)
            _verify_wordcount_parts(client, fs, j4["job_id"], 2, wc_meta["counts"])
            created_parts.extend(j4["parts"])
            tl = client.get(f"{BATCH_URL}/jobs/{j4['job_id']}/timeline").json()
            assert {"map", "shuffle", "reduce"} == {x["phase"] for x in tl["timeline"]}
            print(f"4 workers: {t4:.3f}s (locality={j4['locality_hit_pct']}%, tasks={j4['map_total']}+{j4['reduce_total']})")

            print(f"Scaling times -> 1 worker: {t1:.3f}s, 2 workers: {t2:.3f}s, 4 workers: {t4:.3f}s")
            assert t1 > t2 > t4, f"Expected decreasing times (1w > 2w > 4w), got {t1}, {t2}, {t4}"

            # 4. Kill worker-2 in the middle of the 20 MB wordcount job
            jk, tk = _submit_and_wait(
                client,
                "wordcount",
                wc_remote,
                reducers=2,
                kill_mid_node="worker-2",
                ctrl_headers=ctrl_headers,
            )
            _verify_wordcount_parts(client, fs, jk["job_id"], 2, wc_meta["counts"])
            created_parts.extend(jk["parts"])
            print(f"Mid-job kill_worker survived in {tk:.3f}s with exact 20 MB counts!")

            _docker("start", "worker-2")
            _wait_workers(client, 4)
            _wait_controller_workers_healthy(client, ctrl_headers)

            # 5. Live invertedindex (3 chunks) and loganalysis (3 chunks via make_log.py)
            inv_lines = [f"alpha {'sentinel' if i % 10 == 0 else 'cloud'} linepad_{i:05d}_long_token_padding_xyz" for i in range(1, 16001)]
            inv_remote = f"p24_inv_{int(time.time())}.txt"
            fs.upload(inv_remote, ("\n".join(inv_lines) + "\n").encode("utf-8"))
            try:
                j_inv, _ = _submit_and_wait(client, "invertedindex", inv_remote, reducers=2)
                created_parts.extend(j_inv["parts"])
                inv_res = client.get(f"{BATCH_URL}/jobs/{j_inv['job_id']}/result").json()
                assert inv_res["top_50"]["sentinel"] == list(range(10, 16001, 10))
                print(f"Live invertedindex verified ({j_inv['map_total']} chunks, {inv_res['total_keys']} keys)")
            finally:
                fs.delete_file(inv_remote)

            log_path = tmp / "access.log"
            log_meta = make_log.generate_log_file(log_path, size_mb=0.75, seed=7, chunk_kb=256)
            log_remote = f"p24_log_{int(time.time())}.log"
            fs.upload(log_remote, log_path.read_bytes())
            try:
                j_log, _ = _submit_and_wait(client, "loganalysis", log_remote, reducers=2)
                created_parts.extend(j_log["parts"])
                log_res = client.get(f"{BATCH_URL}/jobs/{j_log['job_id']}/result").json()
                assert dict(sorted(log_res["top_50"].items())) == log_meta["counts"]
                print(f"Live loganalysis verified ({j_log['map_total']} chunks, {log_meta['total_requests']} requests)")
            finally:
                fs.delete_file(log_remote)

            # Verify controller ingested batch job/task events
            evts = client.get(f"{CTRL_URL}/events?limit=500", headers=ctrl_headers).json()
            evt_types = {e["type"] for e in evts}
            assert {"job_started", "task_started", "task_completed", "job_reduce_started", "job_completed", "worker_dead", "task_retried"}.issubset(evt_types), evt_types
            print("Controller events verified:", sorted(evt_types & {"job_started", "task_started", "task_completed", "job_reduce_started", "job_completed", "worker_dead", "task_retried", "chaos_started"}))
        finally:
            try:
                fs.delete_file(wc_remote)
            except Exception:
                pass
            for p in created_parts:
                try:
                    fs.delete_file(p)
                except Exception:
                    pass


if __name__ == "__main__":
    main()
