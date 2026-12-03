#!/usr/bin/env python3
"""Sentinel Cloud - Scaling Comparison Tool (P13).

Compares reactive vs predictive autoscaling under a traffic ramp (20 to 400 RPS over 30s):
1. For reactive mode:
   - Reset cluster to 3 replicas
   - Run 30s load ramp from 20 to 400 RPS
   - Record p95 latency, RPS, and replica count every second
2. For predictive mode:
   - Reset cluster to 3 replicas
   - Run 30s load ramp from 20 to 400 RPS
   - Record p95 latency, RPS, and replica count every second
3. Writes experiments/results/scaling_compare.csv
   Columns: mode, second, rps, replicas, p95_ms
4. Verifies DONE WHEN condition: predictive peak p95 < reactive peak p95
"""

import argparse
import asyncio
import csv
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Dict, List, Tuple
import urllib.request

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.auth import get_auth_headers  # noqa: E402

GATEWAY_URL = "http://127.0.0.1:8080"
CONTROLLER_URL = "http://127.0.0.1:9000"
RESULTS_FILE = REPO_ROOT / "experiments" / "results" / "scaling_compare.csv"


def reset_cluster_to_3_replicas(
    mode: str,
    horizon_s: int = 15,
    slope_window_s: int = 10,
    auth_headers: Dict[str, str] | None = None,
) -> None:
    """Resets the cluster to exactly 3 replicas (api-1, api-2, api-3) and sets autoscale mode."""
    print(f"\n[Reset] Resetting cluster to 3 replicas for mode='{mode}'...")
    headers = dict(auth_headers or get_auth_headers(CONTROLLER_URL, role="admin"))

    # 1. Stop and remove extra containers (api-N where N > 3)
    try:
        res = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            check=True,
        )
        containers = [c.strip() for c in res.stdout.splitlines() if c.strip()]
        for name in containers:
            m = re.match(r"^api-(\d+)$", name)
            if m:
                idx = int(m.group(1))
                if idx > 3:
                    print(f"  Removing extra container {name}...")
                    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
                else:
                    # Ensure base container is started
                    subprocess.run(["docker", "start", name], capture_output=True)
    except Exception as e:
        print(f"  Warning during docker cleanup: {e}")

    # 2. Update autoscale configuration on controller
    cfg_payload = {
        "mode": mode,
        "desired_replicas": 3,
        "reset": True,
        "scale_up_cpu": 75.0,
        "scale_down_cpu": 35.0,
        "up_window_s": 5,
        "down_window_s": 30,
        "horizon_s": horizon_s,
        "slope_window_s": slope_window_s,
    }
    req = urllib.request.Request(
        f"{CONTROLLER_URL}/api/config/autoscale",
        data=json.dumps(cfg_payload).encode(),
        headers={"Content-Type": "application/json", **headers},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode())
            print(f"  Autoscale config set: mode={data.get('mode')}, desired={data.get('desired_replicas')}")
    except Exception as e:
        print(f"  Warning setting autoscale config: {e}")

    # 3. Wait until controller confirms exactly 3 healthy nodes
    t_deadline = time.time() + 20.0
    while time.time() < t_deadline:
        try:
            nodes_req = urllib.request.Request(f"{CONTROLLER_URL}/api/nodes", headers=headers)
            with urllib.request.urlopen(nodes_req, timeout=3) as resp:
                nodes = json.loads(resp.read().decode())
                healthy = [n for n in nodes if n.get("state") == "healthy"]
                if len(healthy) == 3:
                    print(f"  Confirmed 3 healthy nodes: {[n['name'] for n in healthy]}")
                    break
        except Exception:
            pass
        time.sleep(1.0)

    # 4. Give the cluster 3 seconds to stabilize metrics
    print("  Stabilizing cluster metrics for 3 seconds...")
    time.sleep(3.0)


async def run_ramp_test(
    mode: str,
    target_url: str = f"{GATEWAY_URL}/whoami",
    controller_url: str = CONTROLLER_URL,
    start_rps: float = 20.0,
    end_rps: float = 400.0,
    duration_s: float = 30.0,
    concurrency_limit: int = 90,
    auth_headers: Dict[str, str] | None = None,
) -> List[Dict[str, Any]]:
    """Runs a 30s load ramp from start_rps to end_rps, sampling p95 and replicas every second."""
    print(f"\n[Test] Running 30s load ramp ({start_rps} -> {end_rps} RPS) for mode='{mode}'...")
    ctrl_headers = dict(auth_headers or get_auth_headers(controller_url, role="admin"))

    def expected_requests(elapsed: float) -> float:
        progress = min(1.0, max(0.0, elapsed / duration_s))
        return start_rps * elapsed + 0.5 * (end_rps - start_rps) * (elapsed ** 2) / duration_s

    # Completed requests list: (finish_perf_counter, latency_ms)
    completed_records: List[Tuple[float, float]] = []
    worker_count = concurrency_limit
    limits = httpx.Limits(max_connections=worker_count + 50, max_keepalive_connections=worker_count + 50)
    queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    stop_event = asyncio.Event()

    async with httpx.AsyncClient(limits=limits, timeout=10.0) as client:
        async def worker():
            while not stop_event.is_set():
                try:
                    await asyncio.wait_for(queue.get(), timeout=0.05)
                except asyncio.TimeoutError:
                    continue
                except asyncio.CancelledError:
                    break

                t0 = time.perf_counter()
                try:
                    await client.get(target_url)
                    t1 = time.perf_counter()
                    completed_records.append((t1, (t1 - t0) * 1000.0))
                except Exception:
                    t1 = time.perf_counter()
                    completed_records.append((t1, (t1 - t0) * 1000.0))
                finally:
                    queue.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(worker_count)]

        test_start = time.perf_counter()
        sent_count = 0
        second_results: List[Dict[str, Any]] = []

        # Second-by-second sampling coroutine
        async def monitor():
            for sec in range(1, int(duration_s) + 1):
                target_sec_time = test_start + sec
                now = time.perf_counter()
                sleep_time = target_sec_time - now
                if sleep_time > 0:
                    await asyncio.sleep(sleep_time)

                t_end_window = target_sec_time
                t_start_window = target_sec_time - 1.0

                # Query healthy replicas count from controller
                replicas = 3
                try:
                    resp = await client.get(f"{controller_url}/api/nodes", headers=ctrl_headers, timeout=1.5)
                    if resp.status_code == 200:
                        nodes = resp.json()
                        replicas = len([n for n in nodes if n.get("state") == "healthy"])
                except Exception:
                    pass

                # Filter requests completed in this second
                lats = [lat for t_finish, lat in completed_records if t_start_window <= t_finish < t_end_window]
                req_count = len(lats)
                actual_rps = round(req_count / 1.0, 1)

                p95_ms = 0.0
                if lats:
                    sorted_lats = sorted(lats)
                    idx = max(0, int(math.ceil(0.95 * len(sorted_lats))) - 1)
                    p95_ms = round(sorted_lats[idx], 2)
                elif second_results:
                    p95_ms = second_results[-1]["p95_ms"]

                point = {
                    "mode": mode,
                    "second": sec,
                    "rps": actual_rps,
                    "replicas": replicas,
                    "p95_ms": p95_ms,
                }
                second_results.append(point)
                print(
                    f"  [{mode:10s}] Sec {sec:2d}/{int(duration_s)} | "
                    f"RPS: {actual_rps:5.1f} | Replicas: {replicas:2d} | p95: {p95_ms:7.2f} ms",
                    flush=True,
                )

        monitor_task = asyncio.create_task(monitor())

        # Main dispatcher loop
        while True:
            now = time.perf_counter()
            elapsed = now - test_start
            if elapsed >= duration_s:
                break

            expected = expected_requests(elapsed)
            if sent_count < expected:
                sent_count += 1
                try:
                    queue.put_nowait(1)
                except asyncio.QueueFull:
                    await queue.put(1)
            else:
                progress = min(1.0, max(0.0, elapsed / duration_s))
                current_rps = start_rps + progress * (end_rps - start_rps)
                sleep_s = max(0.0005, min(0.004, 1.0 / (current_rps * 2.0)))
                await asyncio.sleep(sleep_s)

        await monitor_task

        # Drain remaining work
        try:
            await asyncio.wait_for(queue.join(), timeout=1.5)
        except asyncio.TimeoutError:
            pass

        stop_event.set()
        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    return second_results


def write_csv(data: List[Dict[str, Any]], filepath: Path) -> None:
    """Writes the collected scaling comparison records to CSV."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["mode", "second", "rps", "replicas", "p95_ms"]
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in data:
            writer.writerow(row)
    print(f"\n[Output] Wrote {len(data)} rows to {filepath}")


async def async_main():
    parser = argparse.ArgumentParser(description="Sentinel Cloud Autoscaling Comparison Lab (P13)")
    parser.add_argument("--horizon", type=int, default=15, help="Autoscale horizon_s for predictive mode (default: 15)")
    parser.add_argument("--slope-window", type=int, default=10, help="Autoscale slope window in seconds (default: 10)")
    parser.add_argument("--duration", type=float, default=30.0, help="Ramp duration in seconds (default: 30)")
    parser.add_argument("--start-rps", type=float, default=20.0, help="Initial RPS (default: 20)")
    parser.add_argument("--end-rps", type=float, default=400.0, help="Final target RPS (default: 400)")
    args = parser.parse_args()

    all_results: List[Dict[str, Any]] = []
    auth_headers = get_auth_headers(CONTROLLER_URL, role="admin")

    # 1. Reactive Mode
    reset_cluster_to_3_replicas(mode="reactive", horizon_s=args.horizon, slope_window_s=args.slope_window, auth_headers=auth_headers)
    reactive_results = await run_ramp_test(
        mode="reactive",
        start_rps=args.start_rps,
        end_rps=args.end_rps,
        duration_s=args.duration,
        concurrency_limit=90,
        auth_headers=auth_headers,
    )
    all_results.extend(reactive_results)

    # Cool down pause
    print("\nPausing 5 seconds before predictive run...")
    time.sleep(5.0)

    # 2. Predictive Mode
    reset_cluster_to_3_replicas(mode="predictive", horizon_s=args.horizon, slope_window_s=args.slope_window, auth_headers=auth_headers)
    predictive_results = await run_ramp_test(
        mode="predictive",
        start_rps=args.start_rps,
        end_rps=args.end_rps,
        duration_s=args.duration,
        concurrency_limit=90,
        auth_headers=auth_headers,
    )
    all_results.extend(predictive_results)

    # 3. Write CSV
    write_csv(all_results, RESULTS_FILE)

    # 4. Summary & Verification
    reactive_peak_p95 = max((r["p95_ms"] for r in reactive_results), default=0.0)
    predictive_peak_p95 = max((r["p95_ms"] for r in predictive_results), default=0.0)
    reactive_max_replicas = max((r["replicas"] for r in reactive_results), default=3)
    predictive_max_replicas = max((r["replicas"] for r in predictive_results), default=3)

    print("\n" + "=" * 65)
    print("              SCALING COMPARISON EXPERIMENT SUMMARY              ")
    print("=" * 65)
    print(f"  Mode        | Peak p95 (ms) | Max Replicas | 30s Final Replicas")
    print(f"  ------------+---------------+--------------+-------------------")
    print(f"  reactive    | {reactive_peak_p95:10.2f} ms | {reactive_max_replicas:12d} | {reactive_results[-1]['replicas']:18d}")
    print(f"  predictive  | {predictive_peak_p95:10.2f} ms | {predictive_max_replicas:12d} | {predictive_results[-1]['replicas']:18d}")
    print("=" * 65)

    if predictive_peak_p95 < reactive_peak_p95:
        improvement = ((reactive_peak_p95 - predictive_peak_p95) / max(1e-6, reactive_peak_p95)) * 100.0
        print(f"\n[DONE WHEN PASS] Predictive peak p95 ({predictive_peak_p95:.2f} ms) < Reactive peak p95 ({reactive_peak_p95:.2f} ms)")
        print(f"Improvement: {improvement:.1f}% reduction in peak p95 latency under traffic ramp!")
    else:
        print(f"\n[DONE WHEN FAIL] Predictive peak p95 ({predictive_peak_p95:.2f} ms) >= Reactive ({reactive_peak_p95:.2f} ms)")
        print("Tune horizon_s or slope_window_s as required by task instructions.")
        sys.exit(1)


def main():
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
