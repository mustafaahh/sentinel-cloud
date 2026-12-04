"""Consistency test tool for Sentinel Cloud (P18).

4 parallel workers do random puts and gets for 60 seconds while triggering
a network partition and a storage node kill, then prints the consistency report.

DONE WHEN:
- Strong mode with R+W above N gives zero stale reads and zero lost writes in the 60s test.
- Relaxed mode during a partition shows a nonzero number of stale reads.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import random
import subprocess
import sys
import time
from typing import Any, Dict, List

import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_api_key_headers, get_auth_headers  # noqa: E402


def _run_docker_cmd(cmd: List[str]) -> bool:
    try:
        res = subprocess.run(["docker"] + cmd, capture_output=True, text=True, timeout=10)
        return res.returncode == 0
    except Exception as exc:
        print(f"  [Docker] Warning running docker {cmd}: {exc}")
        return False


class ConsistencyTestRunner:
    def __init__(
        self,
        gateway_url: str = "http://localhost:8080",
        controller_url: str = "http://localhost:9000",
        mode: str = "strong",
        duration_s: float = 60.0,
        num_workers: int = 4,
        key_count: int = 10,
    ) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.controller_url = controller_url.rstrip("/")
        self.mode = mode.lower()
        self.duration_s = duration_s
        self.num_workers = num_workers
        self.keys = [f"consist_key_{i}" for i in range(key_count)]
        self.stop_event = asyncio.Event()
        self.op_stats = {"puts": 0, "gets": 0, "put_errors": 0, "get_errors": 0}

    async def _setup_config(self, client: httpx.AsyncClient) -> None:
        print(f"\n--- Setting up storage mode: {self.mode.upper()} ---")
        cfg = {"n": 3, "w": 2, "r": 2, "mode": self.mode}
        resp = await client.post(f"{self.controller_url}/api/config/storage", json=cfg)
        print(f"  Config response: {resp.status_code} {resp.text}")

        # Ensure partition is healed before starting
        await client.post(f"{self.controller_url}/api/chaos/heal_partition")
        # Ensure all storage nodes running
        _run_docker_cmd(["start", "storage-1"])
        _run_docker_cmd(["start", "storage-2"])
        _run_docker_cmd(["start", "storage-3"])

        # Wait for all storage nodes to be healthy and API nodes to poll config
        for _ in range(15):
            try:
                ov = await client.get(f"{self.controller_url}/api/storage/overview")
                if ov.status_code == 200:
                    nodes = ov.json().get("nodes", {})
                    if all(nodes.get(n, {}).get("state") == "healthy" for n in ("storage-1", "storage-2", "storage-3")):
                        break
            except Exception:
                pass
            await asyncio.sleep(0.5)
        await asyncio.sleep(2.0)

        # Reset checker right before workers begin
        reset_resp = await client.post(f"{self.controller_url}/api/checker/reset")
        print(f"  Checker reset: {reset_resp.status_code} {reset_resp.text}")

    async def _worker(self, worker_id: int) -> None:
        api_headers = get_api_key_headers("gold")
        async with httpx.AsyncClient(timeout=4.0, headers=api_headers) as client:
            while not self.stop_event.is_set():
                key = random.choice(self.keys)
                op = "put" if random.random() < 0.5 else "get"
                ts = time.time()

                if op == "put":
                    val = f"v_{worker_id}_{int(ts * 1000) % 100000}_{random.randint(100, 999)}"
                    try:
                        resp = await client.put(f"{self.gateway_url}/kv/{key}", json={"value": val})
                        if resp.status_code == 200:
                            self.op_stats["puts"] += 1
                        else:
                            self.op_stats["put_errors"] += 1
                    except Exception:
                        self.op_stats["put_errors"] += 1
                else:
                    try:
                        resp = await client.get(f"{self.gateway_url}/kv/{key}")
                        if resp.status_code == 200:
                            self.op_stats["gets"] += 1
                        else:
                            self.op_stats["get_errors"] += 1
                    except Exception:
                        self.op_stats["get_errors"] += 1

                await asyncio.sleep(random.uniform(0.02, 0.06))

    async def _fault_schedule(self, client: httpx.AsyncClient) -> None:
        """Inject faults: network partition and storage node stop."""
        t_start = time.time()
        partition_triggered = False
        kill_triggered = False
        restart_triggered = False
        heal_triggered = False

        part_pct = 0.20 if self.mode == "relaxed" else 0.25
        kill_pct = 0.50 if self.mode == "relaxed" else 0.40
        start_pct = 0.65 if self.mode == "relaxed" else 0.60
        heal_pct = 0.80 if self.mode == "relaxed" else 0.75

        while not self.stop_event.is_set():
            elapsed = time.time() - t_start

            # 1. Trigger partition storage-1,2 | storage-3
            if elapsed >= (self.duration_s * part_pct) and not partition_triggered:
                partition_triggered = True
                print(f"\n  [{elapsed:.1f}s] >>> Triggering network partition: [storage-1, storage-2] | [storage-3]")
                try:
                    p_resp = await client.post(
                        f"{self.controller_url}/api/chaos/partition_storage",
                        json={
                            "groups": [["storage-1", "storage-2"], ["storage-3"]],
                            "duration_s": max(30.0, self.duration_s * 0.7),
                        },
                    )
                    print(f"  Partition applied: {p_resp.status_code} {p_resp.text}")
                except Exception as exc:
                    print(f"  Failed to apply partition: {exc}")

            # 2. Kill storage-3
            if elapsed >= (self.duration_s * kill_pct) and not kill_triggered:
                kill_triggered = True
                print(f"\n  [{elapsed:.1f}s] >>> Stopping container storage-3")
                await asyncio.to_thread(_run_docker_cmd, ["stop", "storage-3"])

            # 3. Restart storage-3
            if elapsed >= (self.duration_s * start_pct) and not restart_triggered:
                restart_triggered = True
                print(f"\n  [{elapsed:.1f}s] >>> Starting container storage-3 back up")
                await asyncio.to_thread(_run_docker_cmd, ["start", "storage-3"])

            # 4. Heal partition
            if elapsed >= (self.duration_s * heal_pct) and not heal_triggered:
                heal_triggered = True
                print(f"\n  [{elapsed:.1f}s] >>> Healing network partition")
                try:
                    h_resp = await client.post(f"{self.controller_url}/api/chaos/heal_partition")
                    print(f"  Heal response: {h_resp.status_code} {h_resp.text}")
                except Exception as exc:
                    print(f"  Failed to heal partition: {exc}")

            if elapsed >= self.duration_s:
                break

            await asyncio.sleep(0.5)

    async def run(self) -> Dict[str, Any]:
        auth_headers = get_auth_headers(self.controller_url, role="admin")
        async with httpx.AsyncClient(timeout=10.0, headers=auth_headers) as client:
            await self._setup_config(client)

            print(
                f"\n=== Starting Consistency Test: {self.mode.upper()} mode, "
                f"{self.num_workers} workers, {self.duration_s}s ==="
            )

            # Start workers
            worker_tasks = [
                asyncio.create_task(self._worker(i)) for i in range(self.num_workers)
            ]
            # Run fault schedule concurrently
            await self._fault_schedule(client)

            # Stop workers
            self.stop_event.set()
            await asyncio.gather(*worker_tasks, return_exceptions=True)

            print("\nWorkers stopped. Waiting 4s for final replication / anti-entropy...")
            await asyncio.sleep(4.0)

            # Fetch report
            print("\nFetching consistency report from controller...")
            rep_resp = await client.get(f"{self.controller_url}/api/checker/report")
            report = rep_resp.json() if rep_resp.status_code == 200 else {"error": rep_resp.text}

            self._print_report(report)
            return report

    def _print_report(self, report: Dict[str, Any]) -> None:
        print("\n==================================================")
        print(f"       CONSISTENCY REPORT ({self.mode.upper()} MODE)      ")
        print("==================================================")
        print(f"Client Stats    : Puts={self.op_stats['puts']} (err={self.op_stats['put_errors']}), "
              f"Gets={self.op_stats['gets']} (err={self.op_stats['get_errors']})")
        print(f"Total Ops Logged: {report.get('total_ops', 0)}")
        print(f"PUT Operations  : {report.get('puts', 0)}")
        print(f"GET Operations  : {report.get('gets', 0)}")
        print(f"Failed Ops      : {report.get('failed_ops', 0)}")
        print(f"Conflicts       : {report.get('conflicts', 0)}")
        print(f"Stale Reads     : {report.get('stale_reads', 0)}")
        print(f"Lost Writes     : {report.get('lost_writes', 0)}")

        problems = report.get("problems", [])
        if problems:
            print(f"\nProblems Encountered ({len(problems)}):")
            for p in problems[:10]:
                print(f"  - {p}")
            if len(problems) > 10:
                print(f"  ... and {len(problems) - 10} more")
        else:
            print("\nProblems Encountered: None! Perfect consistency achieved.")
        print("==================================================\n")


async def run_test(mode: str, duration: float, workers: int, gateway: str, controller: str) -> bool:
    runner = ConsistencyTestRunner(
        gateway_url=gateway,
        controller_url=controller,
        mode=mode,
        duration_s=duration,
        num_workers=workers,
    )
    report = await runner.run()

    stale_reads = report.get("stale_reads", 0)
    lost_writes = report.get("lost_writes", 0)

    if mode == "strong":
        passed = stale_reads == 0 and lost_writes == 0
        if passed:
            print("[PASS] Strong Mode PASSED: 0 stale reads, 0 lost writes.")
        else:
            print(f"[FAIL] Strong Mode FAILED: {stale_reads} stale reads, {lost_writes} lost writes.")
        return passed
    elif mode == "relaxed":
        passed = stale_reads > 0
        if passed:
            print(f"[PASS] Relaxed Mode PASSED: {stale_reads} stale reads detected during partition (as expected for AP).")
        else:
            print("[FAIL] Relaxed Mode FAILED: Expected >0 stale reads during partition, got 0.")
        # Restore strong mode default
        try:
            auth_headers = get_auth_headers(controller, role="admin")
            async with httpx.AsyncClient(timeout=5.0, headers=auth_headers) as client:
                await client.post(f"{controller.rstrip('/')}/api/config/storage", json={"mode": "strong"})
        except Exception:
            pass
        return passed
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Sentinel Cloud consistency test (P18).")
    parser.add_argument("--mode", choices=["strong", "relaxed", "both"], default="both",
                        help="Consistency mode to test (default: both)")
    parser.add_argument("--duration", type=float, default=60.0,
                        help="Duration in seconds for strong mode test (default: 60.0)")
    parser.add_argument("--relaxed-duration", type=float, default=30.0,
                        help="Duration in seconds for relaxed mode test (default: 30.0)")
    parser.add_argument("--workers", type=int, default=4, help="Number of parallel workers (default: 4)")
    parser.add_argument("--gateway", default="http://localhost:8080", help="Gateway URL")
    parser.add_argument("--controller", default="http://localhost:9000", help="Controller URL")
    args = parser.parse_args()

    success = True
    if args.mode in ("strong", "both"):
        ok = asyncio.run(run_test("strong", args.duration, args.workers, args.gateway, args.controller))
        if not ok:
            success = False

    if args.mode in ("relaxed", "both"):
        ok = asyncio.run(run_test("relaxed", args.relaxed_duration, args.workers, args.gateway, args.controller))
        if not ok:
            success = False

    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
