"""Live DONE WHEN verification for P25 (Redis cache-aside, stampede, bypass, stats)."""

from __future__ import annotations

from pathlib import Path
import statistics
import sys
import time
import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_api_key_headers, get_auth_headers  # noqa: E402

GATEWAY_URL = "http://localhost:8080"
CTRL_URL = "http://localhost:9000"
_API_HEADERS = get_api_key_headers("gold")


def _wait_healthy(client: httpx.Client, ctrl_headers: dict[str, str]) -> None:
    deadline = time.time() + 30.0
    while time.time() < deadline:
        try:
            r = client.get(f"{CTRL_URL}/api/nodes", headers=ctrl_headers)
            if r.status_code == 200:
                apis = [n for n in r.json() if n.get("role") == "api"]
                if len(apis) >= 3 and all(n.get("state") == "healthy" for n in apis):
                    return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError("Timed out waiting for 3 healthy API nodes")


def _bench_reads(client: httpx.Client, key: str, count: int) -> tuple[list[float], list[str]]:
    latencies_ms: list[float] = []
    headers: list[str] = []
    for _ in range(count):
        t0 = time.perf_counter()
        resp = client.get(f"{GATEWAY_URL}/kv/{key}")
        dt_ms = (time.perf_counter() - t0) * 1000.0
        assert resp.status_code == 200, f"Unexpected status {resp.status_code}: {resp.text}"
        latencies_ms.append(dt_ms)
        headers.append(resp.headers.get("X-Cache", ""))
    return latencies_ms, headers


def main() -> None:
    ctrl_headers = get_auth_headers(CTRL_URL, role="admin")
    with httpx.Client(timeout=10.0, headers=_API_HEADERS) as client:
        _wait_healthy(client, ctrl_headers)
        client.post(f"{CTRL_URL}/api/checker/reset", headers=ctrl_headers)

        ts = int(time.time())
        key_disabled = f"p25_nocache_{ts}"
        key_cached = f"p25_hot_{ts}"

        assert client.put(f"{GATEWAY_URL}/kv/{key_disabled}", json={"value": "val_a"}).status_code == 200
        assert client.put(f"{GATEWAY_URL}/kv/{key_cached}", json={"value": "val_b"}).status_code == 200

        # 1. Baseline with cache.enabled = false
        r_cfg_off = client.post(f"{CTRL_URL}/api/config/cache", json={"enabled": False}, headers=ctrl_headers)
        assert r_cfg_off.status_code == 200, r_cfg_off.text
        time.sleep(1.5)

        lats_off, hdrs_off = _bench_reads(client, key_disabled, 100)
        avg_off = statistics.mean(lats_off)
        p50_off = statistics.median(lats_off)
        assert all(h == "DISABLED" for h in hdrs_off), set(hdrs_off)
        print(f"Cache DISABLED (100 reads): mean={avg_off:.2f}ms, p50={p50_off:.2f}ms, total={sum(lats_off):.1f}ms")

        # 2. Enabled with ttl_s = 10 -> 100 reads of same key
        r_cfg_on = client.post(f"{CTRL_URL}/api/config/cache", json={"enabled": True, "ttl_s": 10}, headers=ctrl_headers)
        assert r_cfg_on.status_code == 200, r_cfg_on.text
        time.sleep(1.5)

        stats_before = client.get(f"{CTRL_URL}/api/cache/stats", headers=ctrl_headers).json()
        lats_on, hdrs_on = _bench_reads(client, key_cached, 100)
        stats_after = client.get(f"{CTRL_URL}/api/cache/stats", headers=ctrl_headers).json()

        avg_on = statistics.mean(lats_on)
        p50_on = statistics.median(lats_on)
        delta_hits = stats_after["hits"] - stats_before["hits"]
        delta_misses = stats_after["misses"] - stats_before["misses"]
        delta_ratio = delta_hits / max(1, delta_hits + delta_misses)

        print(
            f"Cache ENABLED  (100 reads): mean={avg_on:.2f}ms, p50={p50_on:.2f}ms, total={sum(lats_on):.1f}ms | "
            f"hits={delta_hits}, misses={delta_misses}, hit_ratio={delta_ratio:.2%}"
        )
        assert hdrs_on[0] == "MISS", f"Expected first read MISS, got {hdrs_on[0]}"
        assert hdrs_on.count("HIT") >= 95, f"Expected >= 95 HITs, got {hdrs_on.count('HIT')}"
        assert delta_ratio > 0.90, f"Expected hit ratio > 90%, got {delta_ratio:.2%}"
        assert avg_on < avg_off, f"Expected lower latency when cached ({avg_on:.2f}ms vs {avg_off:.2f}ms)"

        # Verify checker recorded cached=true separately
        report = client.get(f"{CTRL_URL}/api/checker/report", headers=ctrl_headers).json()
        print(f"Checker report: uncached_gets={report['uncached_gets']}, cached_gets={report['cached_gets']}, stale_reads={report['stale_reads']}")
        assert report["cached_gets"] >= 95
        assert report["stale_reads"] == 0

        # 3. PUT invalidation
        assert client.put(f"{GATEWAY_URL}/kv/{key_cached}", json={"value": "val_b_updated"}).status_code == 200
        r_after_put = client.get(f"{GATEWAY_URL}/kv/{key_cached}")
        assert r_after_put.status_code == 200
        assert r_after_put.headers.get("X-Cache") == "MISS", r_after_put.headers
        assert r_after_put.json()["value"] == "val_b_updated"
        print("PUT invalidation verified (X-Cache: MISS, fresh value).")

        # 4. Kill Redis via chaos kill_cache -> zero errors & bypass counted
        before_bypass = client.get(f"{CTRL_URL}/api/cache/stats", headers=ctrl_headers).json()["bypass"]
        r_kill = client.post(f"{CTRL_URL}/api/chaos/kill_cache", json={"duration_s": 4}, headers=ctrl_headers)
        assert r_kill.status_code == 200, r_kill.text
        time.sleep(0.5)

        lats_bypass, hdrs_bypass = _bench_reads(client, key_cached, 10)
        assert all(h == "BYPASS" for h in hdrs_bypass), set(hdrs_bypass)
        assert client.put(f"{GATEWAY_URL}/kv/{key_cached}", json={"value": "val_while_down"}).status_code == 200
        after_bypass = client.get(f"{CTRL_URL}/api/cache/stats", headers=ctrl_headers).json()["bypass"]
        print(f"Redis down: 10 GETs + 1 PUT succeeded with 0 errors (bypass delta={after_bypass - before_bypass}, avg={statistics.mean(lats_bypass):.2f}ms)")
        assert after_bypass - before_bypass >= 10

        # Wait for kill_cache auto-restart and verify cache works again
        deadline = time.time() + 10.0
        r_rec1 = None
        while time.time() < deadline:
            time.sleep(0.5)
            r_try = client.get(f"{GATEWAY_URL}/kv/{key_cached}")
            assert r_try.status_code == 200, f"GET during recovery failed: {r_try.status_code}"
            if r_try.headers.get("X-Cache") != "BYPASS":
                r_rec1 = r_try
                break
        assert r_rec1 is not None, "Redis did not recover from kill_cache within 10s"
        assert r_rec1.headers.get("X-Cache") == "MISS", f"Expected MISS after Redis restart, got {r_rec1.headers.get('X-Cache')}"
        assert r_rec1.json()["value"] == "val_while_down"
        r_rec2 = client.get(f"{GATEWAY_URL}/kv/{key_cached}")
        assert r_rec2.status_code == 200
        assert r_rec2.headers.get("X-Cache") == "HIT", f"Expected HIT on second read after recovery, got {r_rec2.headers.get('X-Cache')}"
        assert r_rec2.json()["value"] == "val_while_down"
        print("Redis recovered after kill_cache expiry: MISS -> HIT verified!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
