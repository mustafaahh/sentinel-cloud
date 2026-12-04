"""DONE WHEN test for P15 – Quorum reads and writes.

Steps:
1. Write and read 50 keys through the gateway -> must succeed.
2. Stop storage-3 (docker stop storage-3).
3. Write and read keys through the gateway -> must still succeed (W=2, R=2 met with 2 nodes).
4. Stop storage-2 (docker stop storage-2).
5. Write and read keys through the gateway -> must return 503 (quorum not met with 1 node).
6. Restart stopped storage nodes to restore cluster state.
"""

from pathlib import Path
import subprocess
import sys
import time
import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_api_key_headers  # noqa: E402

GATEWAY_URL = "http://localhost:8080"


def run_cmd(cmd: list[str]) -> str:
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def main():
    print("=== Step 1: Write and read 50 keys through gateway ===")
    client = httpx.Client(base_url=GATEWAY_URL, timeout=15.0, headers=get_api_key_headers("gold"))

    for i in range(1, 51):
        key = f"perf_key_{i}"
        val = f"value_{i}_{time.time()}"
        r = client.put(f"/kv/{key}", json={"value": val})
        assert r.status_code == 200, f"PUT {key} failed: {r.status_code} {r.text}"
        data = r.json()
        assert data["quorum_met"] is True
        assert data["acks"] >= 2

        r2 = client.get(f"/kv/{key}")
        assert r2.status_code == 200, f"GET {key} failed: {r2.status_code} {r2.text}"
        data2 = r2.json()
        assert data2["quorum_met"] is True
        assert data2["value"] == val
        assert len(data2["nodes_answered"]) >= 2

    print("Step 1 PASSED: 50 keys written and read successfully through gateway.")

    print("\n=== Step 2: Stop storage-3 ===")
    out = run_cmd(["docker", "stop", "storage-3"])
    print(f"Stopped: {out}")
    time.sleep(1.0)

    print("\n=== Step 3: Write and read with 1 storage node down (storage-3) ===")
    for i in range(1, 11):
        key = f"resilience_key_{i}"
        val = f"val_resilience_{i}"
        r = client.put(f"/kv/{key}", json={"value": val})
        assert r.status_code == 200, f"PUT {key} with 1 down failed: {r.status_code} {r.text}"
        data = r.json()
        assert data["quorum_met"] is True
        assert data["acks"] == 2, f"Expected 2 acks, got {data['acks']}"

        r2 = client.get(f"/kv/{key}")
        assert r2.status_code == 200, f"GET {key} with 1 down failed: {r2.status_code} {r2.text}"
        data2 = r2.json()
        assert data2["quorum_met"] is True
        assert data2["value"] == val
        assert len(data2["nodes_answered"]) == 2

    print("Step 3 PASSED: Writes and reads succeed with 1 storage node down.")

    print("\n=== Step 4: Stop storage-2 (2 storage nodes down) ===")
    out = run_cmd(["docker", "stop", "storage-2"])
    print(f"Stopped: {out}")
    time.sleep(1.0)

    print("\n=== Step 5: Write and read with 2 storage nodes down -> expect 503 ===")
    r_put = client.put("/kv/fail_key", json={"value": "should_fail"})
    print(f"PUT /kv/fail_key status: {r_put.status_code}, response: {r_put.text}")
    assert r_put.status_code == 503, f"Expected 503 on PUT, got {r_put.status_code}"
    put_data = r_put.json()
    assert put_data["quorum_met"] is False
    assert put_data["quorum_needed"] == 2

    r_get = client.get("/kv/perf_key_1")
    print(f"GET /kv/perf_key_1 status: {r_get.status_code}, response: {r_get.text}")
    assert r_get.status_code == 503, f"Expected 503 on GET, got {r_get.status_code}"
    get_data = r_get.json()
    assert get_data["quorum_met"] is False
    assert get_data["quorum_needed"] == 2

    print("Step 5 PASSED: Both PUT and GET returned 503 with clear quorum reason.")

    print("\n=== Restoring stopped storage nodes ===")
    run_cmd(["docker", "start", "storage-2"])
    run_cmd(["docker", "start", "storage-3"])
    print("Storage nodes restarted.")
    time.sleep(2.0)

    # Verify cluster recovered
    r_recovered = client.get("/kv/perf_key_1")
    assert r_recovered.status_code == 200, f"Recovery GET failed: {r_recovered.status_code}"
    print(f"Cluster recovered, GET /kv/perf_key_1 returned 200 OK.")

    print("\nALL DONE WHEN CHECKS PASSED!")


if __name__ == "__main__":
    main()
