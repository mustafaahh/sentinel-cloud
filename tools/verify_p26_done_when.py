"""Live DONE WHEN verification for P26 (SLA Engine, error budget, burn rate, events, and report)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import time
import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_auth_headers  # noqa: E402

GATEWAY_URL = "http://localhost:8080"
CTRL_URL = "http://localhost:9000"


async def _wait_healthy(client: httpx.AsyncClient, ctrl_headers: dict[str, str]) -> None:
    deadline = time.time() + 45.0
    while time.time() < deadline:
        try:
            r = await client.get(f"{CTRL_URL}/api/nodes", headers=ctrl_headers)
            if r.status_code == 200:
                apis = [n for n in r.json() if n.get("role") == "api"]
                if len(apis) >= 3 and all(n.get("state") == "healthy" for n in apis):
                    return
        except Exception:
            pass
        await asyncio.sleep(0.5)
    raise AssertionError("Timed out waiting for controller and 3 healthy API nodes")


async def _send_traffic(client: httpx.AsyncClient, duration_s: float, rps: int = 50) -> int:
    """Send HTTP traffic through the gateway for duration_s seconds."""
    sent = 0
    interval = 1.0 / max(1, rps)
    end = time.time() + duration_s
    sem = asyncio.Semaphore(20)

    async def _one() -> None:
        nonlocal sent
        async with sem:
            try:
                await client.get(f"{GATEWAY_URL}/whoami")
            except Exception:
                pass
            sent += 1

    tasks: list[asyncio.Task[None]] = []
    while time.time() < end:
        tasks.append(asyncio.create_task(_one()))
        await asyncio.sleep(interval)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    return sent


async def main() -> None:
    ctrl_headers = get_auth_headers(CTRL_URL, role="operator")
    async with httpx.AsyncClient(timeout=15.0) as client:
        await _wait_healthy(client, ctrl_headers)
        await client.post(f"{CTRL_URL}/api/chaos/recover_all", headers=ctrl_headers)

        # 1. Healthy baseline traffic -> SLA status must be ok
        sent_ok = await _send_traffic(client, duration_s=5.0, rps=50)
        await asyncio.sleep(1.5)
        r_sla_ok = await client.get(f"{CTRL_URL}/api/sla", headers=ctrl_headers)
        assert r_sla_ok.status_code == 200, r_sla_ok.text
        sla_ok = r_sla_ok.json()
        print(
            f"Baseline ({sent_ok} reqs): status={sla_ok['status']} | "
            f"avail={sla_ok['slos']['availability']['current']}% "
            f"(budget={sla_ok['slos']['availability']['budget_remaining_pct']}%, "
            f"burn={sla_ok['slos']['availability']['burn_rate']}x)"
        )
        assert sla_ok["status"] == "ok", f"Expected ok status, got {sla_ok}"
        assert sla_ok["slos"]["availability"]["status"] == "ok"

        # 2. Apply chaos drop 30% for 20s and keep sending traffic
        r_chaos = await client.post(
            f"{CTRL_URL}/api/chaos/drop",
            json={"pct": 30, "duration_s": 20},
            headers=ctrl_headers,
        )
        assert r_chaos.status_code == 200, r_chaos.text
        sent_drop = await _send_traffic(client, duration_s=10.0, rps=50)
        await asyncio.sleep(2.0)

        r_sla_bad = await client.get(f"{CTRL_URL}/api/sla", headers=ctrl_headers)
        assert r_sla_bad.status_code == 200, r_sla_bad.text
        sla_bad = r_sla_bad.json()
        avail_bad = sla_bad["slos"]["availability"]
        print(
            f"During drop 30% ({sent_drop} reqs): status={sla_bad['status']} | "
            f"avail={avail_bad['current']}% (status={avail_bad['status']}, "
            f"budget={avail_bad['budget_remaining_pct']}%, burn={avail_bad['burn_rate']}x, "
            f"viol_min={sla_bad['violation_minutes']}, penalty=${sla_bad['penalty']})"
        )
        assert avail_bad["status"] == "violated", f"Expected availability violated, got {avail_bad}"
        assert avail_bad["budget_remaining_pct"] == 0.0, f"Expected budget burned, got {avail_bad}"
        assert avail_bad["burn_rate"] > 1.0, f"Expected burn_rate > 1, got {avail_bad}"
        assert sla_bad["violation_minutes"] > 0.0
        assert sla_bad["penalty"] > 0.0

        # 3. Verify sla_violation event published
        r_evts = await client.get(f"{CTRL_URL}/api/events?limit=50", headers=ctrl_headers)
        assert r_evts.status_code == 200
        viol_evts = [e for e in r_evts.json() if e.get("type") == "sla_violation"]
        assert viol_evts, "Expected sla_violation event in /api/events"
        print(f"Published sla_violation event: {viol_evts[0]['message']}")

        # 4. Verify JSON and Markdown SLA reports list the incident
        r_rep = await client.get(f"{CTRL_URL}/api/sla/report", headers=ctrl_headers)
        assert r_rep.status_code == 200, r_rep.text
        rep = r_rep.json()
        sla_incidents = [i for i in rep["incidents"] if i.get("type") == "sla_violation"]
        assert sla_incidents, f"Expected sla_violation incident in report: {rep}"
        assert rep["budget_used_pct"] == 100.0
        assert rep["penalty"] > 0.0
        print(
            f"SLA Report: uptime={rep['uptime_pct']}%, incidents={rep['incidents_count']}, "
            f"avg_mttd={rep['avg_mttd_s']}s, avg_mttr={rep['avg_mttr_s']}s, "
            f"budget_used={rep['budget_used_pct']}%, penalty=${rep['penalty']}"
        )

        r_md = await client.get(f"{CTRL_URL}/api/sla/report.md", headers=ctrl_headers)
        assert r_md.status_code == 200, r_md.text
        assert "text/markdown" in r_md.headers.get("content-type", "")
        assert "# Sentinel Cloud SLA Report" in r_md.text
        assert "sla_violation" in r_md.text
        print("Markdown report (/api/sla/report.md) verified.")

        # 5. Wait for 20s drop chaos to revert cleanly
        deadline = time.time() + 15.0
        while time.time() < deadline:
            r_act = await client.get(f"{CTRL_URL}/api/chaos/active", headers=ctrl_headers)
            if r_act.status_code == 200 and not r_act.json():
                break
            await asyncio.sleep(0.5)
        await client.post(f"{CTRL_URL}/api/chaos/recover_all", headers=ctrl_headers)
        print("Chaos reverted cleanly.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAILED: {exc!r}", file=sys.stderr)
        sys.exit(1)
