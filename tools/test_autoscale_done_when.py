"""Verification script for P11 DONE WHEN condition:
Chaos spike at 300 rps for 40 seconds increases replicas from 3 up to 5 or more,
and about a minute after the spike ends it returns to 3. All events appear in /api/events.
"""

import json
from pathlib import Path
import sys
import time
import urllib.request

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_auth_headers  # noqa: E402

CONTROLLER_URL = "http://localhost:9000"
_AUTH_HEADERS: dict[str, str] = {}


def get_json(path):
    url = f"{CONTROLLER_URL}{path}"
    req = urllib.request.Request(url, headers=dict(_AUTH_HEADERS))
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode())


def post_json(path, payload):
    url = f"{CONTROLLER_URL}{path}"
    data = json.dumps(payload).encode()
    headers = {"Content-Type": "application/json", **_AUTH_HEADERS}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode())


def main():
    _AUTH_HEADERS.update(get_auth_headers(CONTROLLER_URL, role="operator"))
    print("=== Step 1: Checking Initial State ===")
    nodes = get_json("/api/nodes")
    healthy = [n for n in nodes if n["state"] == "healthy"]
    print(f"Initial healthy nodes: {len(healthy)} -> {[n['name'] for n in healthy]}")
    assert len(healthy) == 3, f"Expected 3 healthy nodes initially, got {len(healthy)}"

    config = get_json("/api/config/autoscale")
    print(f"Current autoscale config: {config}")

    print("\n=== Step 2: Triggering Chaos Spike (300 RPS for 40 seconds) ===")
    spike_res = post_json("/api/chaos/spike", {"rps": 300, "duration_s": 40})
    print("Spike response:", spike_res)

    print("\n=== Step 3: Monitoring Cluster Under Traffic Spike (40s) ===")
    max_replicas_observed = 3
    t_start = time.time()
    while time.time() - t_start < 45:
        time.sleep(2)
        elapsed = round(time.time() - t_start, 1)
        summary = get_json("/api/metrics/summary")
        nodes = get_json("/api/nodes")
        healthy = [n for n in nodes if n["state"] == "healthy"]
        current_count = len(healthy)
        if current_count > max_replicas_observed:
            max_replicas_observed = current_count
        print(
            f"[t={elapsed}s] RPS: {summary.get('rps')}, CPU: {summary.get('cpu_percent')}%, "
            f"Healthy: {current_count} ({[n['name'] for n in healthy]})",
            flush=True,
        )
        if max_replicas_observed >= 5 and elapsed >= 38:
            break

    print(f"\nPeak replicas observed during spike: {max_replicas_observed}")
    assert max_replicas_observed >= 5, f"Expected replicas to reach 5 or more, got {max_replicas_observed}"

    print("\n=== Step 4: Monitoring Cluster Scale-Down (~60-90s after spike ends) ===")
    t_spike_end = time.time()
    settled_at_3 = False
    while time.time() - t_spike_end < 130:
        time.sleep(3)
        elapsed_since_end = round(time.time() - t_spike_end, 1)
        summary = get_json("/api/metrics/summary")
        nodes = get_json("/api/nodes")
        healthy = [n for n in nodes if n["state"] == "healthy"]
        current_count = len(healthy)
        print(
            f"[+ {elapsed_since_end}s after spike] RPS: {summary.get('rps')}, CPU: {summary.get('cpu_percent')}%, "
            f"Healthy: {current_count} ({[n['name'] for n in healthy]})",
            flush=True,
        )
        if current_count == 3:
            settled_at_3 = True
            print(f"Cluster returned to 3 healthy nodes at +{elapsed_since_end}s after spike ended!", flush=True)
            break

    assert settled_at_3, "Cluster did not return to 3 healthy nodes within window"

    print("\n=== Step 5: Verifying Events in /api/events ===")
    events = get_json("/api/events?limit=20")
    scale_up_events = [e for e in events if e.get("type") == "scale_up"]
    scale_down_events = [e for e in events if e.get("type") == "scale_down"]

    print(f"Found {len(scale_up_events)} scale_up event(s):")
    for e in scale_up_events:
        print("  -", e.get("message"), e.get("data"))

    print(f"Found {len(scale_down_events)} scale_down event(s):")
    for e in scale_down_events:
        print("  -", e.get("message"), e.get("data"))

    assert len(scale_up_events) >= 1, "Expected at least 1 scale_up event"
    assert len(scale_down_events) >= 1, "Expected at least 1 scale_down event"
    for e in scale_up_events + scale_down_events:
        data = e.get("data", {})
        assert "reason" in data
        assert "before" in data
        assert "after" in data
        assert "avg_cpu" in data

    print("\n>>> ALL CHECKS PASSED SUCCESSFULLY! <<<")


if __name__ == "__main__":
    main()
