"""DONE WHEN test for P16 - Self-repair (Read Repair + Anti-Entropy).

Steps:
1. Stop storage-3 (docker stop storage-3).
2. Write 20 keys via the gateway (PUT /kv/p16_key_01..20).
3. Start storage-3 (docker start storage-3).
4. Wait up to 15s (polling) for anti-entropy to synchronize all 20 keys.
5. Run tools/storage_check.py --prefix p16_key_ --min-keys 20 and verify exit 0.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

import httpx

_root = Path(__file__).resolve().parent.parent
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))
sys.path.insert(0, str(_root / "tools"))

from tools.auth import get_api_key_headers  # noqa: E402
from storage_check import fetch_via_docker, print_report  # noqa: E402

GATEWAY_URL = "http://localhost:8080"
NODES = ["storage-1", "storage-2", "storage-3"]
PREFIX = "p16_key_"
KEY_COUNT = 20


def run_cmd(cmd: list[str]) -> str:
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def main() -> int:
    print("=== Step 1: Stop storage-3 ===")
    out = run_cmd(["docker", "stop", "storage-3"])
    print(f"Stopped: {out}")
    time.sleep(1.0)

    print(f"\n=== Step 2: Write {KEY_COUNT} keys through gateway ===")
    ts_tag = int(time.time())
    with httpx.Client(base_url=GATEWAY_URL, timeout=15.0, headers=get_api_key_headers("gold")) as client:
        for i in range(1, KEY_COUNT + 1):
            key = f"{PREFIX}{i:02d}"
            val = f"val_{i:02d}_{ts_tag}"
            resp = client.put(f"/kv/{key}", json={"value": val})
            assert resp.status_code == 200, f"PUT {key} failed: {resp.status_code} {resp.text}"
            data = resp.json()
            assert data["quorum_met"] is True
            assert data["acks"] == 2, f"Expected 2 acks with storage-3 stopped, got {data['acks']}"
    print(f"Successfully wrote {KEY_COUNT} keys while storage-3 was stopped.")

    print("\n=== Step 3: Start storage-3 ===")
    out = run_cmd(["docker", "start", "storage-3"])
    print(f"Started: {out}")

    print("\n=== Step 4: Wait up to 15s for all 3 nodes to converge ===")
    deadline = time.time() + 15.0
    converged = False
    elapsed = 0.0
    start_t = time.time()

    while time.time() <= deadline:
        data = fetch_via_docker(NODES, PREFIX)
        all_up = all(data.get(n, {}).get("ok") for n in NODES)
        if all_up:
            all_keys = {k for n in NODES for k in data[n]["records"].keys()}
            if len(all_keys) >= KEY_COUNT:
                matched = 0
                for k in all_keys:
                    recs = [data[n]["records"].get(k) for n in NODES]
                    if all(r is not None for r in recs):
                        first = recs[0]
                        if all(r["value"] == first["value"] and r["version"] == first["version"] for r in recs[1:]):
                            matched += 1
                if matched == len(all_keys):
                    elapsed = time.time() - start_t
                    converged = True
                    break
        time.sleep(1.0)

    print(f"\n=== Step 5: Storage check report (elapsed={elapsed:.2f}s) ===")
    proc = subprocess.run(
        [sys.executable, str(_root / "tools" / "storage_check.py"), "--prefix", PREFIX, "--min-keys", str(KEY_COUNT)],
        text=True,
    )

    if not converged or proc.returncode != 0:
        print("\nFAILED: Nodes did not converge within 15s.")
        return 1

    print(f"\nPASSED: All 3 nodes hold identical values and versions for all {KEY_COUNT} keys in {elapsed:.2f}s!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
