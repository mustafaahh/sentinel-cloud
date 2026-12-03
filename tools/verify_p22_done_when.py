import hashlib
from pathlib import Path
import sys
import time
import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_auth_headers  # noqa: E402

BASE = "http://localhost:9000"


def wait_for(desc, fn, timeout_s=45.0, interval_s=1.0):
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        val = fn()
        if val:
            return val, round(time.time() - t0, 2)
        time.sleep(interval_s)
    raise AssertionError(f"Timed out waiting for {desc} after {timeout_s}s")


def main():
    auth_headers = get_auth_headers(BASE, role="operator")
    with httpx.Client(timeout=30.0, headers=auth_headers) as client:
        # 0. Wait for all 6 chunk servers alive
        cl, _ = wait_for(
            "6 alive chunk servers",
            lambda: (r := client.get(f"{BASE}/api/fs/cluster").json())
            if client.get(f"{BASE}/api/fs/cluster").json().get("alive_count") == 6
            else None,
            timeout_s=20.0,
        )
        print("Initial cluster:", cl["alive_count"], "alive, under_replicated_count=", cl["under_replicated_count"])

        # 1. Upload 5 MB via multipart POST /api/fs/upload
        five_mb = 5 * 1024 * 1024
        raw = (b"SentinelCloud-P22-Repair-Verify-" * (five_mb // 32 + 1))[:five_mb]
        expected_sha = hashlib.sha256(raw).hexdigest()

        up = client.post(
            f"{BASE}/api/fs/upload",
            files={"file": ("donewhen_p22.bin", raw, "application/octet-stream")},
        )
        assert up.status_code == 200, up.text
        up_json = up.json()
        assert up_json["chunk_count"] == 20
        print("Uploaded:", up_json["name"], "chunks=", up_json["chunk_count"], "sha256=", expected_sha)

        # Verify GET /api/fs/files and GET /api/fs/download/{name}
        files_resp = client.get(f"{BASE}/api/fs/files").json()
        assert any(f["name"] == "donewhen_p22.bin" for f in files_resp["files"])
        dl0 = client.get(f"{BASE}/api/fs/download/donewhen_p22.bin")
        assert dl0.status_code == 200
        assert hashlib.sha256(dl0.content).hexdigest() == expected_sha
        time.sleep(2.5)

        # 2. kill_chunk on chunk-1
        k_resp = client.post(f"{BASE}/api/chaos/kill_chunk", json={"node": "chunk-1"})
        assert k_resp.status_code == 200, k_resp.text
        print("Chaos kill_chunk:", k_resp.json())

        # Observe under_replicated_count > 0 then back to 0 within ~20s
        saw_under, t_under = wait_for(
            "under_replicated_count > 0 after kill_chunk",
            lambda: r if (r := client.get(f"{BASE}/api/fs/cluster").json())["under_replicated_count"] > 0 else None,
            timeout_s=12.0,
            interval_s=0.5,
        )
        print(f"Detected under_replicated_count={saw_under['under_replicated_count']} at t={t_under}s")

        t_kill = time.time()
        repaired_cl, t_rep = wait_for(
            "under_replicated_count == 0 after kill_chunk",
            lambda: r if (r := client.get(f"{BASE}/api/fs/cluster").json())["under_replicated_count"] == 0 else None,
            timeout_s=22.0,
            interval_s=0.5,
        )
        print(f"Repaired back to under_replicated_count=0 in {t_rep}s (total since kill ~{t_under + t_rep:.2f}s)")

        # Download during/after kill matches sha256
        dl1 = client.get(f"{BASE}/api/fs/download/donewhen_p22.bin")
        assert dl1.status_code == 200
        assert hashlib.sha256(dl1.content).hexdigest() == expected_sha

        # Wait for controller to restart chunk-1 after 10s
        revived_cl, t_rev = wait_for(
            "chunk-1 restarted and alive=6",
            lambda: r if (r := client.get(f"{BASE}/api/fs/cluster").json())["alive_count"] == 6 else None,
            timeout_s=40.0,
            interval_s=1.0,
        )
        print(f"chunk-1 restarted and alive=6 in +{t_rev}s")

        # 3. corrupt_chunk on chunk-5 (pick a chunk with exactly 3 replicas so corruption triggers repair)
        cl_before_corrupt = client.get(f"{BASE}/api/fs/cluster").json()
        target_node = "chunk-5"
        target_cid = next(
            cid
            for cid, info in cl_before_corrupt["chunks"].items()
            if target_node in info["actual_servers"] and info["actual_replicas"] == 3
        )
        seen_ids = {e["id"] for e in client.get(f"{BASE}/api/events?limit=200").json()}

        c_resp = client.post(
            f"{BASE}/api/chaos/corrupt_chunk",
            json={"node": target_node, "chunk_id": target_cid},
        )
        assert c_resp.status_code == 200, c_resp.text
        c_info = c_resp.json()
        print("Chaos corrupt_chunk:", c_info)

        # Download still matches sha256 immediately
        dl2 = client.get(f"{BASE}/api/fs/download/donewhen_p22.bin")
        assert dl2.status_code == 200
        assert hashlib.sha256(dl2.content).hexdigest() == expected_sha

        # Wait for 30s scrubber + heartbeat + 3s repair loop to emit NEW chunk_repaired event
        cid = c_info["chunk_id"]

        def _corrupt_repaired_after():
            evts = client.get(f"{BASE}/api/events?limit=200").json()
            for e in evts:
                if e["id"] in seen_ids:
                    continue
                if e.get("type") == "chunk_repaired" and (e.get("data") or {}).get("chunk_id") == cid:
                    return e
            return None

        rep_evt, t_scrub = wait_for(
            f"scrubber detection and repair of {cid}",
            _corrupt_repaired_after,
            timeout_s=45.0,
            interval_s=1.0,
        )
        print(f"Corrupt chunk {cid} scrubbed & repaired in {t_scrub}s:", rep_evt["message"])

        final_cl = client.get(f"{BASE}/api/fs/cluster").json()
        assert final_cl["under_replicated_count"] == 0
        dl3 = client.get(f"{BASE}/api/fs/download/donewhen_p22.bin")
        assert dl3.status_code == 200
        assert hashlib.sha256(dl3.content).hexdigest() == expected_sha
        print("DONE WHEN VERIFIED SUCCESSFULLY! Final sha256 matches:", expected_sha)


if __name__ == "__main__":
    main()
