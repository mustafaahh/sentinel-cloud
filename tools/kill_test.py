#!/usr/bin/env python3
"""
Sentinel Cloud - Self-Healing Proof Tool (Milestone 1).

Sends 10 requests per second to http://localhost:8080/api/whoami for 40 seconds.
At second 10, executes 'docker stop api-2'.
Tracks failures, response distribution, and recovery time until 3 healthy nodes return.
Exits 0 if failures < 2% and recovery < 15 seconds; exits 1 otherwise.
"""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.request

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_auth_headers  # noqa: E402

GATEWAY_URL = "http://localhost:8080/api/whoami"
CONTROLLER_URL = "http://localhost:9000"
CONTROLLER_NODES_URL = f"{CONTROLLER_URL}/nodes"
TOTAL_SECONDS = 40
KILL_AT_SECOND = 10
TARGET_CONTAINER = "api-2"
REQ_PER_SECOND = 10


def send_single_request() -> tuple[bool, str]:
    """Sends a single request to the gateway /api/whoami endpoint. Returns (success, node_name)."""
    try:
        req = urllib.request.Request(GATEWAY_URL, headers={"User-Agent": "Sentinel-KillTest"})
        with urllib.request.urlopen(req, timeout=2.0) as resp:
            if resp.status == 200:
                node = resp.headers.get("X-Node")
                if not node:
                    data = json.loads(resp.read().decode())
                    node = data.get("node", "unknown")
                return True, node
            return False, "http_error"
    except Exception:
        return False, "conn_error"


def check_healthy_node_count(auth_headers: dict[str, str] | None = None) -> int:
    """Queries controller for number of healthy nodes."""
    try:
        headers = {"User-Agent": "Sentinel-KillTest"}
        if auth_headers:
            headers.update(auth_headers)
        req = urllib.request.Request(CONTROLLER_NODES_URL, headers=headers)
        with urllib.request.urlopen(req, timeout=1.0) as resp:
            if resp.status == 200:
                nodes_data = json.loads(resp.read().decode())
                return sum(1 for n in nodes_data if n.get("state") == "healthy")
    except Exception:
        pass
    return 0


def main():
    auth_headers = get_auth_headers(CONTROLLER_URL, role="viewer")
    print(f"Starting kill test: {TOTAL_SECONDS} seconds, {REQ_PER_SECOND} req/s to {GATEWAY_URL}")
    print(f"Container '{TARGET_CONTAINER}' will be stopped at second {KILL_AT_SECOND}...\n")

    total_requests = 0
    total_failures = 0
    kill_time = None
    recovery_time_s = None

    for sec in range(1, TOTAL_SECONDS + 1):
        sec_start = time.time()

        # At second 10, stop the container
        if sec == KILL_AT_SECOND:
            print(f"\n>>> [Second {sec}] Stopping container {TARGET_CONTAINER}... <<<")
            kill_start = time.time()
            try:
                subprocess.run(["docker", "stop", TARGET_CONTAINER], check=True, capture_output=True, text=True)
                kill_time = kill_start
                print(f">>> Container {TARGET_CONTAINER} stopped successfully <<<\n")
            except Exception as e:
                print(f"Error stopping container {TARGET_CONTAINER}: {e}", file=sys.stderr)
                kill_time = kill_start

        # Fire 10 requests concurrently across the 1-second window
        with ThreadPoolExecutor(max_workers=REQ_PER_SECOND) as executor:
            futures = [executor.submit(send_single_request) for _ in range(REQ_PER_SECOND)]
            results = [f.result() for f in futures]

        sec_failures = sum(1 for success, _ in results if not success)
        sec_nodes = Counter(node for success, node in results if success)

        total_requests += REQ_PER_SECOND
        total_failures += sec_failures

        # Check for cluster recovery if target was killed
        if kill_time is not None and recovery_time_s is None:
            healthy_count = check_healthy_node_count(auth_headers)
            if healthy_count >= 3:
                recovery_time_s = time.time() - kill_time
                print(f"*** Cluster recovered: 3 healthy servers back in {recovery_time_s:.2f}s! ***")

        print(
            f"[Second {sec:2d}/{TOTAL_SECONDS}] "
            f"Requests: {REQ_PER_SECOND}, "
            f"Failures: {sec_failures}, "
            f"Nodes answered: {dict(sec_nodes)}"
        )

        elapsed = time.time() - sec_start
        if elapsed < 1.0:
            time.sleep(1.0 - elapsed)

    # Calculate final metrics
    failure_pct = (total_failures / total_requests) * 100.0 if total_requests > 0 else 0.0

    print("\n" + "=" * 60)
    print("KILL TEST SUMMARY")
    print("=" * 60)
    print(f"Total Requests:     {total_requests}")
    print(f"Total Failures:     {total_failures}")
    print(f"Failure Percentage: {failure_pct:.2f}% (Threshold: < 2.0%)")
    if recovery_time_s is not None:
        print(f"Recovery Time:      {recovery_time_s:.2f} seconds (Threshold: < 15.0s)")
    else:
        print("Recovery Time:      FAILED TO RECOVER TO 3 HEALTHY NODES")
    print("=" * 60)

    # Verification: failures < 2% and recovery < 15 seconds
    passed = failure_pct < 2.0 and recovery_time_s is not None and recovery_time_s < 15.0
    if passed:
        print("RESULT: SUCCESS - Self-healing verification passed!\n")
        sys.exit(0)
    else:
        print("RESULT: FAILURE - Criteria not met!\n", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
