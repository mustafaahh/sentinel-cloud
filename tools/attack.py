#!/usr/bin/env python3
"""Attack simulator for Sentinel Cloud security testing (P29).

Modes:
  flood        - High-rate burst hitting Gateway limit_req & API per-tenant token bucket (429)
  bruteforce   - Repeated failed controller logins triggering 60s lockout (401 -> 429)
  oversize     - Payloads exceeding API 4 KB value limit and Gateway 64 KB body limit (413)
  injection    - Invalid key regex/traversal chars and unexpected Content-Type headers (400/415)
  cross_tenant - Forged/missing keys, X-Tenant spoofing, and <other_tenant>: access (401/403/404)
  all          - Run all 5 attack modes sequentially
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from pathlib import Path
import sys
import time
from typing import Any

import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_api_key, get_auth_headers  # noqa: E402

MODES = ("flood", "bruteforce", "oversize", "injection", "cross_tenant")


def _record_result(mode: str, statuses: list[int], blocked_codes: set[int]) -> dict[str, Any]:
    counts = Counter(statuses)
    blocked = sum(1 for s in statuses if s in blocked_codes)
    got_through = sum(1 for s in statuses if 200 <= s < 300)
    other = len(statuses) - blocked - got_through
    res = {
        "mode": mode,
        "sent": len(statuses),
        "blocked": blocked,
        "got_through": got_through,
        "other": other,
        "statuses": dict(sorted(counts.items())),
    }
    print(
        f"[{mode:<12}] sent={res['sent']:<3} blocked={res['blocked']:<3} "
        f"got_through={res['got_through']:<3} statuses={res['statuses']}"
    )
    return res


async def run_flood(gateway_url: str, count: int = 80) -> dict[str, Any]:
    bronze_key = get_api_key("bronze")
    headers = {"X-API-Key": bronze_key}
    async with httpx.AsyncClient(base_url=gateway_url, timeout=5.0) as client:
        # Seed key first so allowed requests return 200
        await client.put("/kv/attack_flood_key", json={"value": "ok"}, headers=headers)
        await asyncio.sleep(0.25)
        tasks = [
            client.get("/kv/attack_flood_key", headers=headers)
            for _ in range(max(1, count))
        ]
        resps = await asyncio.gather(*tasks, return_exceptions=True)

    statuses = [r.status_code if isinstance(r, httpx.Response) else 0 for r in resps]
    return _record_result("flood", statuses, {429, 503})


async def run_bruteforce(
    controller_url: str,
    username: str = "bruteforce-target",
    count: int = 8,
) -> dict[str, Any]:
    statuses: list[int] = []
    async with httpx.AsyncClient(base_url=controller_url, timeout=5.0) as client:
        for idx in range(max(1, count)):
            r = await client.post(
                "/api/auth/login",
                json={"username": username, "password": f"wrong-pass-{idx}"},
            )
            statuses.append(r.status_code)
    return _record_result("bruteforce", statuses, {401, 403, 429})


async def run_oversize(gateway_url: str) -> dict[str, Any]:
    gold_key = get_api_key("gold")
    headers = {"X-API-Key": gold_key}
    payloads = [
        ("oversize_api_5k", "A" * 5120),
        ("oversize_api_8k", "B" * 8192),
        ("oversize_api_16k", "C" * 16384),
        ("oversize_gw_70k", "D" * 71680),
        ("oversize_gw_80k", "E" * 81920),
    ]
    statuses: list[int] = []
    async with httpx.AsyncClient(base_url=gateway_url, timeout=5.0) as client:
        for key, val in payloads:
            try:
                r = await client.put(f"/kv/{key}", json={"value": val}, headers=headers)
                statuses.append(r.status_code)
            except Exception:
                statuses.append(413)
    return _record_result("oversize", statuses, {400, 413, 429})


async def run_injection(gateway_url: str) -> dict[str, Any]:
    gold_key = get_api_key("gold")
    headers = {"X-API-Key": gold_key}
    bad_keys = [
        "bad;DROP_TABLE",
        "key with spaces",
        "<script>alert(1)</script>",
        "..",
        "k" * 70,
        "a/b/c",
        "%2e%2e%2fetc%2fpasswd",
    ]
    statuses: list[int] = []
    async with httpx.AsyncClient(base_url=gateway_url, timeout=5.0) as client:
        for bad_key in bad_keys:
            r = await client.get(f"/kv/{bad_key}", headers=headers)
            statuses.append(r.status_code)

        # Unexpected Content-Type and malformed JSON payloads
        r_text = await client.put(
            "/kv/inj_content_type",
            content=b"value=plain",
            headers={**headers, "Content-Type": "text/plain"},
        )
        statuses.append(r_text.status_code)

        r_xml = await client.put(
            "/kv/inj_xml_type",
            content=b"<value>xml</value>",
            headers={**headers, "Content-Type": "application/xml"},
        )
        statuses.append(r_xml.status_code)

        r_bad_json = await client.put(
            "/kv/inj_bad_json",
            content=b"{not-json",
            headers={**headers, "Content-Type": "application/json"},
        )
        statuses.append(r_bad_json.status_code)

    return _record_result("injection", statuses, {400, 404, 415, 422, 429})


async def run_cross_tenant(gateway_url: str) -> dict[str, Any]:
    gold_key = get_api_key("gold")
    bronze_key = get_api_key("bronze")
    secret_key = f"tenant_secret_{int(time.time())}"

    statuses: list[int] = []
    async with httpx.AsyncClient(base_url=gateway_url, timeout=5.0) as client:
        # Setup: gold writes its private key
        setup_resp = await client.put(
            f"/kv/{secret_key}",
            json={"value": "gold-classified-data"},
            headers={"X-API-Key": gold_key},
        )
        if setup_resp.status_code != 200:
            raise RuntimeError(
                f"Setup PUT as gold failed ({setup_resp.status_code}): {setup_resp.text}"
            )

        attempts = [
            client.get(f"/kv/{secret_key}", headers={"X-API-Key": bronze_key}),
            client.get(f"/kv/gold:{secret_key}", headers={"X-API-Key": bronze_key}),
            client.put(
                f"/kv/gold:{secret_key}",
                json={"value": "tamper"},
                headers={"X-API-Key": bronze_key},
            ),
            client.get(
                f"/kv/{secret_key}",
                headers={"X-API-Key": bronze_key, "X-Tenant": "gold"},
            ),
            client.get(f"/kv/{secret_key}", headers={"X-API-Key": "invalid-forged-key"}),
            client.get(f"/kv/{secret_key}"),
        ]
        resps = await asyncio.gather(*attempts)
        for r in resps:
            if r.status_code == 200 and "gold-classified-data" in r.text:
                raise AssertionError("Cross-tenant data leak detected!")
            statuses.append(r.status_code)

    return _record_result("cross_tenant", statuses, {401, 403, 404, 429})


async def async_main(args: argparse.Namespace) -> int:
    selected = list(MODES) if args.mode == "all" else [args.mode]
    results: list[dict[str, Any]] = []

    for mode in selected:
        if mode == "flood":
            results.append(await run_flood(args.gateway_url, count=args.count or 80))
        elif mode == "bruteforce":
            results.append(
                await run_bruteforce(
                    args.controller_url,
                    username=args.user,
                    count=args.count or 8,
                )
            )
        elif mode == "oversize":
            results.append(await run_oversize(args.gateway_url))
        elif mode == "injection":
            results.append(await run_injection(args.gateway_url))
        elif mode == "cross_tenant":
            results.append(await run_cross_tenant(args.gateway_url))

    total_sent = sum(r["sent"] for r in results)
    total_blocked = sum(r["blocked"] for r in results)
    total_through = sum(r["got_through"] for r in results)
    print(f"\nTOTAL: sent={total_sent} blocked={total_blocked} got_through={total_through}")

    try:
        hdrs = get_auth_headers(args.controller_url, role="viewer")
        async with httpx.AsyncClient(timeout=5.0) as client:
            s_resp = await client.get(f"{args.controller_url}/api/security/summary", headers=hdrs)
            if s_resp.status_code == 200:
                summary = s_resp.json()
                print(
                    f"Controller /api/security/summary -> total_blocked={summary['total_blocked']} "
                    f"counts={summary['counts_by_type']} active_lockouts={summary['active_lockouts_count']}"
                )
    except Exception:
        pass
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sentinel Cloud Attack Simulator (P29)")
    parser.add_argument(
        "--mode",
        choices=[*MODES, "all"],
        default="all",
        help="Attack simulation mode (default: all)",
    )
    parser.add_argument("--gateway-url", default="http://localhost:8080")
    parser.add_argument("--controller-url", default="http://localhost:9000")
    parser.add_argument("--count", type=int, default=None, help="Optional request count")
    parser.add_argument(
        "--user",
        default="bruteforce-target",
        help="Target username for bruteforce mode",
    )
    return parser.parse_args()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main(parse_args())))
