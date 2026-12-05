#!/usr/bin/env python3
"""Live DONE WHEN verification for P32 zero-loss quorum voting."""

from __future__ import annotations

import asyncio
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
import zipfile

import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_auth_headers  # noqa: E402
from tools.vote_bots import run_vote_bots  # noqa: E402

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080").rstrip("/")
CTRL_URL = os.environ.get("CONTROLLER_URL", "http://localhost:9000").rstrip("/")


def _docker_cmd(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=20)


def _running_containers() -> set[str]:
    res = _docker_cmd("ps", "--format", "{{.Names}}")
    return set(res.stdout.splitlines()) if res.returncode == 0 else set()


def _zip_vote_site() -> bytes:
    vote_dir = Path(_repo_root) / "services" / "sites" / "vote"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(vote_dir.rglob("*")):
            if file_path.is_file():
                zf.write(file_path, arcname=file_path.relative_to(vote_dir).as_posix())
    return buf.getvalue()


async def _wait_cluster_healthy(client: httpx.AsyncClient, headers: dict[str, str], timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        running = _running_containers()
        for name in ("storage-2", "storage-3"):
            if name not in running:
                _docker_cmd("start", name)
        try:
            r = await client.get(f"{CTRL_URL}/api/nodes", headers=headers)
            if r.status_code == 200:
                nodes = r.json()
                apis = [n for n in nodes if n.get("role") == "api"]
                stores = {n["name"]: n.get("state") for n in nodes if n.get("role") == "storage"}
                if (
                    len(apis) >= 3
                    and all(n.get("state") == "healthy" for n in apis)
                    and all(stores.get(s) == "healthy" for s in ("storage-1", "storage-2", "storage-3"))
                ):
                    return
        except Exception:
            pass
        await asyncio.sleep(0.5)
    raise AssertionError("Timed out waiting for API and storage nodes to become healthy")


async def _verify_api_and_vote_site(client: httpx.AsyncClient, op_headers: dict[str, str], view_headers: dict[str, str]) -> None:
    # 1. Smoke-check intent, idempotent /vote, duplicate rejection, and 1s /poll/{poll}/results cache
    vid = f"smoke-{uuid.uuid4().hex[:8]}"
    r_int = await client.post(f"{GATEWAY_URL}/api/vote/intent", json={"poll": "demo", "vote_id": vid})
    assert r_int.status_code == 200, r_int.text

    vote_body = {"poll": "demo", "option": "Quorum Storage", "voter": "verify-smoke", "vote_id": vid}
    r_v1 = await client.post(f"{GATEWAY_URL}/vote", json=vote_body)
    assert r_v1.status_code == 200, r_v1.text
    assert r_v1.json()["duplicate"] is False

    r_v2 = await client.post(f"{GATEWAY_URL}/vote", json=vote_body)
    assert r_v2.status_code == 200, r_v2.text
    assert r_v2.json()["duplicate"] is True

    await asyncio.sleep(1.1)
    r_res1 = await client.get(f"{GATEWAY_URL}/poll/demo/results")
    assert r_res1.status_code == 200, r_res1.text
    assert r_res1.headers.get("X-Cache") in ("MISS", "HIT")
    r_res2 = await client.get(f"{GATEWAY_URL}/poll/demo/results")
    assert r_res2.status_code == 200, r_res2.text
    assert r_res2.headers.get("X-Cache") == "HIT"

    r_chk = await client.get(f"{CTRL_URL}/api/vote/integrity", params={"poll": "demo"}, headers=view_headers)
    assert r_chk.status_code == 200, r_chk.text
    chk = r_chk.json()
    assert chk["duplicates_rejected"] >= 1, chk
    assert chk["lost"] == 0 and chk["stored"] == chk["intended"], chk

    # 2. Verify services/sites/vote/ deploys via P31 hosting and serves HTML/CSS/JS + CORS
    await client.delete(f"{CTRL_URL}/api/apps/vote", headers=op_headers)
    try:
        r_dep = await client.post(
            f"{CTRL_URL}/api/apps",
            data={"name": "vote", "replicas": "2"},
            files={"file": ("vote.zip", _zip_vote_site(), "application/zip")},
            headers=op_headers,
        )
        assert r_dep.status_code == 200, r_dep.text
        r_page = await client.get(f"{GATEWAY_URL}/apps/vote/")
        assert r_page.status_code == 200 and "app.js" in r_page.text
        r_host = await client.get(f"{GATEWAY_URL}/", headers={"Host": "vote.localhost"})
        assert r_host.status_code == 200 and "ZERO-LOSS VOTE" in r_host.text
        r_cors = await client.options(
            f"{GATEWAY_URL}/vote",
            headers={"Origin": "http://vote.localhost:8080", "Access-Control-Request-Method": "POST"},
        )
        assert r_cors.status_code == 200
        assert r_cors.headers.get("access-control-allow-origin") == "http://vote.localhost:8080"
    finally:
        await client.delete(f"{CTRL_URL}/api/apps/vote", headers=op_headers)


async def main() -> int:
    op_headers = get_auth_headers(CTRL_URL, role="operator")
    view_headers = get_auth_headers(CTRL_URL, role="viewer")

    async with httpx.AsyncClient(timeout=30.0) as client:
        await _wait_cluster_healthy(client, view_headers)
        await _verify_api_and_vote_site(client, op_headers, view_headers)
        print("Smoke & vote site checks PASSED.")

        # 3. DONE WHEN: 500 bot votes while killing storage-2 then storage-3 for 15 seconds
        bot_task = asyncio.create_task(
            run_vote_bots(
                bots=200,
                votes=500,
                poll="demo",
                gateway_url=GATEWAY_URL,
                controller_url=CTRL_URL,
                max_retry_s=120.0,
                stagger_ms=2500.0,
            )
        )

        await asyncio.sleep(0.4)
        print("Stopping storage-2...")
        await asyncio.to_thread(_docker_cmd, "stop", "-t", "1", "storage-2")
        await asyncio.sleep(0.8)
        print("Stopping storage-3 (quorum lost for 15s)...")
        await asyncio.to_thread(_docker_cmd, "stop", "-t", "1", "storage-3")

        outage_end = time.monotonic() + 15.0
        mid_report = None
        while time.monotonic() < outage_end:
            running = await asyncio.to_thread(_running_containers)
            for sname in ("storage-2", "storage-3"):
                if sname in running:
                    await asyncio.to_thread(_docker_cmd, "stop", "-t", "1", sname)
            if mid_report is None and time.monotonic() > outage_end - 8.0:
                r_mid = await client.get(
                    f"{CTRL_URL}/api/vote/integrity", params={"poll": "demo"}, headers=view_headers
                )
                if r_mid.status_code == 200:
                    mid_report = r_mid.json()
                    print("Mid-outage integrity:", json.dumps(mid_report))
            await asyncio.sleep(0.4)

        print("15s outage complete; restarting storage-2 and storage-3...")
        await asyncio.to_thread(_docker_cmd, "start", "storage-2")
        await asyncio.to_thread(_docker_cmd, "start", "storage-3")

        summary = await bot_task
        await _wait_cluster_healthy(client, view_headers, timeout_s=60.0)
        await asyncio.sleep(1.2)

        r_final_int = await client.get(
            f"{CTRL_URL}/api/vote/integrity", params={"poll": "demo"}, headers=view_headers
        )
        r_final_int.raise_for_status()
        final_int = r_final_int.json()

        r_final_res = await client.get(f"{GATEWAY_URL}/poll/demo/results")
        r_final_res.raise_for_status()
        final_res = r_final_res.json()

        print("Bot summary:", json.dumps(summary, indent=2))
        print("Final integrity:", json.dumps(final_int, indent=2))
        print("Final poll results:", json.dumps(final_res, indent=2))

        assert summary["stats"]["failed"] == 0, summary
        assert summary["stats"]["http_503"] > 0, "Expected 503 retries during quorum outage"
        assert summary["stats"]["retries"] > 0, "Expected backoff retries during quorum outage"
        assert final_int["lost"] == 0, final_int
        assert final_int["pending"] == 0, final_int
        assert final_int["stored"] == final_int["intended"], final_int
        assert final_res["total"] == final_int["stored"], (final_res, final_int)

    print("P32 DONE WHEN PASSED: 0 lost votes, stored == intended!")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
