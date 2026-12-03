"""Verification script for P12 DONE WHEN conditions:
1. Simulating the sample workload with each algorithm returns three different metric sets.
2. Killing an API node replaces it in the zone chosen by the strategy (tested with spread and binpack).
"""

import json
import sys
import time
import urllib.request
from pathlib import Path

# Ensure services/controller/app and repo root are on sys.path
repo_root = Path(__file__).resolve().parent.parent
controller_dir = repo_root / "services" / "controller"
app_dir = controller_dir / "app"
for d in (str(repo_root), str(controller_dir), str(app_dir)):
    if d not in sys.path:
        sys.path.insert(0, d)

from app.scheduler.placement import choose_zone
from tools.auth import get_auth_headers

CONTROLLER_URL = "http://localhost:9000"
_AUTH_HEADERS: dict[str, str] = {}


def get_json(path: str):
    url = f"{CONTROLLER_URL}{path}"
    req = urllib.request.Request(url, headers=dict(_AUTH_HEADERS))
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode())


def post_json(path: str, payload: dict):
    url = f"{CONTROLLER_URL}{path}"
    data = json.dumps(payload).encode()
    headers = {"Content-Type": "application/json", **_AUTH_HEADERS}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode())


def wait_for_cluster_stable(timeout: float = 30.0):
    start = time.time()
    while time.time() - start < timeout:
        nodes = get_json("/api/nodes")
        if all(n["state"] == "healthy" for n in nodes) and len(nodes) >= 3:
            return nodes
        time.sleep(1.0)
    return get_json("/api/nodes")


def run_part_1_sample_workload_simulation():
    print("\n--- Part 1: Simulating sample workload with each algorithm ---")
    sample = get_json("/api/scheduler/sample")
    print(f"Sample workload loaded: {len(sample['jobs'])} jobs, {len(sample['machines'])} machines")

    results = {}
    for algo in ("fifo", "fair_share", "bin_packing"):
        res = post_json("/api/scheduler/simulate", {"algorithm": algo})
        results[algo] = res["metrics"]
        print(f"Algorithm '{algo}' metrics: {res['metrics']}")

    m_fifo = results["fifo"]
    m_fair = results["fair_share"]
    m_bin = results["bin_packing"]

    assert m_fifo != m_fair, f"FIFO and FairShare returned identical metrics: {m_fifo}"
    assert m_fifo != m_bin, f"FIFO and BinPacking returned identical metrics: {m_fifo}"
    assert m_fair != m_bin, f"FairShare and BinPacking returned identical metrics: {m_fair}"
    print("Part 1 PASSED: Three completely different metric sets received!")


def run_part_2_kill_api_node_placement():
    print("\n--- Part 2: Killing an API node replaces it in zone chosen by strategy ---")

    # Step A: Test with 'spread' strategy
    post_json("/api/config/placement", {"strategy": "spread"})
    cfg = get_json("/api/config/placement")
    print(f"Current placement config: {cfg}")
    assert cfg["placement"] == "spread"

    initial_nodes = wait_for_cluster_stable()
    target_node = initial_nodes[0]
    target_name = target_node["name"]

    remaining_nodes = [n for n in initial_nodes if n["name"] != target_name and n["state"] == "healthy"]
    expected_zone = choose_zone("spread", remaining_nodes)
    print(f"Killing node '{target_name}' (was in zone '{target_node['zone']}'). Under 'spread', expected replacement zone: '{expected_zone}'")

    # Kill target node
    post_json(f"/api/nodes/{target_name}/kill", {})

    # Wait for replacement node to appear
    t_start = time.time()
    replacement_found = None
    while time.time() - t_start < 25:
        time.sleep(1.0)
        current_nodes = get_json("/api/nodes")
        new_nodes = [n for n in current_nodes if n["name"] != target_name and n["name"] not in [x["name"] for x in remaining_nodes]]
        if new_nodes:
            replacement_found = new_nodes[0]
            if replacement_found["state"] == "healthy":
                break

    assert replacement_found is not None, "Replacement node did not spawn within timeout!"
    print(f"Replacement node spawned: '{replacement_found['name']}' in zone '{replacement_found['zone']}' (state: {replacement_found['state']})")
    assert replacement_found["zone"] == expected_zone, (
        f"Expected replacement in zone '{expected_zone}', but got '{replacement_found['zone']}'"
    )
    print(f"Spread replacement test PASSED! Replacement spawned in '{expected_zone}' as expected.")

    # Wait for cluster to stabilize
    wait_for_cluster_stable()

    # Step B: Test with 'binpack' strategy
    post_json("/api/config/placement", {"strategy": "binpack"})
    cfg = get_json("/api/config/placement")
    assert cfg["placement"] == "binpack"
    print(f"\nSwitched placement strategy to: {cfg['placement']}")

    current_nodes = wait_for_cluster_stable()
    # Find a node in a less-loaded zone to kill
    target_node = current_nodes[0]
    target_name = target_node["name"]

    remaining_nodes = [n for n in current_nodes if n["name"] != target_name and n["state"] == "healthy"]
    expected_binpack_zone = choose_zone("binpack", remaining_nodes)
    print(f"Killing node '{target_name}'. Under 'binpack', expected replacement zone: '{expected_binpack_zone}'")

    post_json(f"/api/nodes/{target_name}/kill", {})

    t_start = time.time()
    replacement_binpack = None
    while time.time() - t_start < 25:
        time.sleep(1.0)
        curr = get_json("/api/nodes")
        new_nodes = [n for n in curr if n["name"] != target_name and n["name"] not in [x["name"] for x in remaining_nodes]]
        if new_nodes:
            replacement_binpack = new_nodes[0]
            if replacement_binpack["state"] == "healthy":
                break

    assert replacement_binpack is not None, "Binpack replacement node did not spawn within timeout!"
    print(f"Replacement node spawned: '{replacement_binpack['name']}' in zone '{replacement_binpack['zone']}'")
    assert replacement_binpack["zone"] == expected_binpack_zone, (
        f"Expected replacement in '{expected_binpack_zone}', got '{replacement_binpack['zone']}'"
    )
    print(f"Binpack replacement test PASSED! Replacement spawned in '{expected_binpack_zone}' as expected.")

    # Restore spread
    post_json("/api/config/placement", {"strategy": "spread"})
    print("\nRestored placement strategy to 'spread'.")


def main():
    _AUTH_HEADERS.update(get_auth_headers(CONTROLLER_URL, role="admin"))
    print("=== RUNNING P12 DONE WHEN VERIFICATION ===")
    run_part_1_sample_workload_simulation()
    run_part_2_kill_api_node_placement()
    print("\n==============================================")
    print("ALL P12 DONE WHEN CONDITIONS PASSED!")
    print("==============================================")


if __name__ == "__main__":
    main()
