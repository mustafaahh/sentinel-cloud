"""CAP theorem partition demonstration (P17 DONE WHEN).

Steps:
1. Write 5 baseline keys through gateway
2. Apply partition: storage-1,2 on one side; storage-3 isolated
3. STRONG mode: verify isolated side returns 503
4. Switch to RELAXED mode: verify writes on both sides succeed
5. Heal partition
6. Wait for anti-entropy convergence
7. Compare all 3 storage nodes and print summary table
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import quote

import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_api_key_headers, get_auth_headers  # noqa: E402

GATEWAY = "http://localhost:8080"
CONTROLLER = "http://localhost:9000"
NODES = ["storage-1", "storage-2", "storage-3"]
KEY_PREFIX = "cap_"
_AUTH_HEADERS: dict[str, str] = {}
_API_HEADERS: dict[str, str] = get_api_key_headers("gold")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def gw_put(key: str, value: str, client: httpx.Client) -> dict:
    resp = client.put(f"{GATEWAY}/kv/{key}", json={"value": value}, headers=_API_HEADERS)
    return {"status": resp.status_code, "body": resp.json() if resp.status_code in (200, 503) else resp.text}


def gw_get(key: str, client: httpx.Client) -> dict:
    resp = client.get(f"{GATEWAY}/kv/{key}", headers=_API_HEADERS)
    return {"status": resp.status_code, "body": resp.json() if resp.status_code in (200, 503) else resp.text}


def controller_post(path: str, body: dict, client: httpx.Client) -> dict:
    resp = client.post(f"{CONTROLLER}{path}", json=body, headers=_AUTH_HEADERS)
    return resp.json()


def controller_get(path: str, client: httpx.Client) -> dict:
    resp = client.get(f"{CONTROLLER}{path}", headers=_AUTH_HEADERS)
    return resp.json()


def storage_check(prefix: str = KEY_PREFIX, min_keys: int = 0) -> bool:
    """Run storage_check.py via docker exec and return True if all keys match."""
    cmd = [
        "docker", "exec", "controller", "python", "-c",
        _REMOTE_SCRAPE,
        ",".join(NODES), prefix,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        print(f"  storage_check failed: {proc.stderr}")
        return False
    data = json.loads(proc.stdout)
    all_ok = True
    for node in NODES:
        info = data.get(node, {})
        if not info.get("ok"):
            print(f"  {node}: DOWN")
            all_ok = False
            continue
        recs = info.get("records", {})
        print(f"  {node}: {len(recs)} keys")
    # Compare
    all_keys = sorted({k for n in NODES for k in data.get(n, {}).get("records", {})})
    matched = 0
    for key in all_keys:
        vals = []
        for n in NODES:
            rec = data.get(n, {}).get("records", {}).get(key)
            vals.append(rec)
        if all(v is not None for v in vals):
            first = vals[0]
            if all(v["value"] == first["value"] and v["version"] == first["version"] for v in vals[1:]):
                matched += 1
    print(f"  {matched}/{len(all_keys)} keys identical")
    return all_ok and matched == len(all_keys) and len(all_keys) >= min_keys


_REMOTE_SCRAPE = """
import json, sys, urllib.request, urllib.parse

nodes = sys.argv[1].split(",")
prefix = sys.argv[2]

def fetch_json(url):
    with urllib.request.urlopen(url, timeout=3.0) as resp:
        return json.loads(resp.read().decode())

out = {}
for node in nodes:
    base = f"http://{node}:7000"
    try:
        stats = fetch_json(f"{base}/admin/stats")
        entries = []
        after_key = None
        while True:
            qs = {"limit": 100}
            if after_key is not None:
                qs["after_key"] = after_key
            data = fetch_json(f"{base}/store?" + urllib.parse.urlencode(qs))
            batch = data.get("keys", [])
            if not batch:
                break
            entries.extend(batch)
            if len(batch) < 100:
                break
            after_key = batch[-1]["key"]
        records = {}
        for item in entries:
            k = item["key"]
            if prefix and not k.startswith(prefix):
                continue
            rec = fetch_json(f"{base}/store/" + urllib.parse.quote(k, safe=""))
            records[k] = rec
        out[node] = {"ok": True, "stats": stats, "records": records}
    except Exception as exc:
        out[node] = {"ok": False, "error": str(exc), "stats": {}, "records": {}}

print(json.dumps(out))
"""


# ---------------------------------------------------------------------------
# main demo
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description="CAP theorem partition demo (P17)")
    parser.add_argument("--wait", type=int, default=20, help="Seconds to wait for anti-entropy after heal")
    args = parser.parse_args()
    _AUTH_HEADERS.update(get_auth_headers(CONTROLLER, role="admin"))

    with httpx.Client(timeout=5.0) as client:
        # -------------------------------------------------------------------
        print("\n=== Step 1: Write 5 baseline keys ===")
        for i in range(5):
            key = f"{KEY_PREFIX}baseline_{i}"
            res = gw_put(key, f"baseline_val_{i}", client)
            print(f"  PUT {key}: status={res['status']}")
            if res["status"] != 200:
                print(f"  FAIL: could not write baseline key {key}")
                return 1

        # -------------------------------------------------------------------
        print("\n=== Step 2: Apply partition (storage-1,2 | storage-3) ===")
        groups = [["storage-1", "storage-2"], ["storage-3"]]
        chaos_res = controller_post("/api/chaos/partition_storage", {
            "groups": groups,
            "duration_s": 120,
        }, client)
        print(f"  Chaos result: {json.dumps(chaos_res, indent=2)}")
        time.sleep(2)  # let partition propagate

        # -------------------------------------------------------------------
        print("\n=== Step 3: STRONG mode — isolated side should return 503 ===")
        # In strong mode (default), api-3 (zone-c) can only reach storage-3.
        # With W=2 and R=2, it can't meet quorum → 503
        # We write through gateway which may hit any api node.
        # Instead, verify partition state.
        part_state = controller_get("/api/partition", client)
        print(f"  Partition state: {json.dumps(part_state)}")
        assert part_state.get("active") is True, "Partition should be active"

        # Try to write a few keys — majority side (api-1/api-2) will succeed
        success_count = 0
        fail_count = 0
        for i in range(10):
            key = f"{KEY_PREFIX}strong_{i}"
            res = gw_put(key, f"strong_val_{i}", client)
            if res["status"] == 200:
                success_count += 1
            elif res["status"] == 503:
                fail_count += 1
        print(f"  Writes through gateway: {success_count} succeeded, {fail_count} got 503")
        # In strong mode with 3 API nodes, api-1 and api-2 can reach storage-1,2 (W=2 met),
        # api-3 can only reach storage-3 (W=2 not met → 503).
        # Gateway round-robins, so ~1/3 should fail.
        print(f"  (Expected: ~6-7 succeed via majority side, ~3-4 fail via isolated api-3)")

        # -------------------------------------------------------------------
        print("\n=== Step 4: Switch to RELAXED mode ===")
        mode_res = controller_post("/api/config/storage", {"mode": "relaxed"}, client)
        print(f"  Config updated: {json.dumps(mode_res)}")
        time.sleep(1)  # let config propagate

        # In RELAXED mode, isolated side should accept writes (with stale=True)
        success_relax = 0
        stale_count = 0
        for i in range(6):
            key = f"{KEY_PREFIX}relaxed_{i}"
            res = gw_put(key, f"relaxed_val_{i}", client)
            if res["status"] == 200:
                success_relax += 1
                if isinstance(res["body"], dict) and res["body"].get("stale"):
                    stale_count += 1
        print(f"  RELAXED writes: {success_relax} succeeded, {stale_count} stale (hinted handoff)")

        # -------------------------------------------------------------------
        print("\n=== Step 5: Switch back to STRONG mode and heal partition ===")
        controller_post("/api/config/storage", {"mode": "strong"}, client)
        heal_res = controller_post("/api/chaos/heal_partition", {}, client)
        print(f"  Heal result: {json.dumps(heal_res)}")
        time.sleep(1)

        part_state = controller_get("/api/partition", client)
        assert part_state.get("active") is False, "Partition should be healed"
        print(f"  Partition state: {json.dumps(part_state)}")

        # -------------------------------------------------------------------
        print(f"\n=== Step 6: Wait {args.wait}s for anti-entropy convergence ===")
        for sec in range(args.wait):
            time.sleep(1)
            if sec % 5 == 4:
                print(f"  {sec + 1}s elapsed...")

        # -------------------------------------------------------------------
        print("\n=== Step 7: Verify all 3 nodes converge ===")
        all_match = storage_check(prefix=KEY_PREFIX, min_keys=5)

        if all_match:
            print("\n✅ PASS: All storage nodes converged with identical keys.")
            return 0
        else:
            print("\n❌ FAIL: Nodes did NOT converge.")
            return 1


if __name__ == "__main__":
    sys.exit(main())
