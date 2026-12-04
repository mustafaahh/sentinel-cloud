#!/usr/bin/env python3
"""Noisy-neighbor resource isolation comparison demo (P30).

Runs LoadGenerator in three phases:
  1. Baseline (no noisy neighbor)
  2. Unlimited noisy neighbor (noisy-1 without CPU/memory limits)
  3. Limited noisy neighbor (noisy-1 capped to cluster.api_cpu / cluster.api_mem_mb)

Records p95 latency in each phase and prints a comparison table.
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
import sys
from typing import Any

import httpx

_repo_root = Path(__file__).resolve().parent.parent
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))
_controller_dir = str(_repo_root / "services" / "controller")
if _controller_dir not in sys.path:
    sys.path.insert(0, _controller_dir)

from loadgen import LoadGenerator  # noqa: E402
from tools.auth import get_auth_headers  # noqa: E402


async def _run_phase(
    label: str,
    gateway_url: str,
    path: str,
    rps: float,
    duration_s: float,
) -> dict[str, Any]:
    gen = LoadGenerator(
        url=gateway_url,
        path=path,
        rps=rps,
        duration_s=duration_s,
    )
    res = await gen.run()
    res["phase"] = label
    return res


def _print_table(rows: list[dict[str, Any]]) -> None:
    print("\n" + "=" * 78)
    print("               NOISY NEIGHBOR RESOURCE ISOLATION COMPARISON               ")
    print("=" * 78)
    print(f"{'Phase':<32} {'OK/Sent':<10} {'p50 ms':>9} {'p95 ms':>9} {'p99 ms':>9} {'avg ms':>9}")
    print("-" * 78)
    for r in rows:
        ok_sent = f"{r['ok']}/{r['sent']}"
        print(
            f"{r['phase']:<32} {ok_sent:<10} "
            f"{r['p50']:>9.2f} {r['p95']:>9.2f} {r['p99']:>9.2f} {r['avg_ms']:>9.2f}"
        )
    print("=" * 78)


async def async_main(args: argparse.Namespace) -> int:
    hdrs = get_auth_headers(args.controller_url, role="operator")
    results: list[dict[str, Any]] = []

    async with httpx.AsyncClient(base_url=args.controller_url, timeout=15.0, headers=hdrs) as ctrl:
        await ctrl.post("/api/chaos/recover_all")
        await asyncio.sleep(1.0)

        print("Phase 1/3: Baseline (no noisy neighbor)...")
        results.append(
            await _run_phase("1. Baseline", args.gateway_url, args.path, args.rps, args.duration)
        )

        print("Phase 2/3: Unlimited noisy neighbor...")
        r_unlim = await ctrl.post(
            "/api/chaos/noisy_neighbor",
            json={"limited": False, "duration_s": args.duration + 4.0},
        )
        r_unlim.raise_for_status()
        await asyncio.sleep(2.0)
        results.append(
            await _run_phase(
                "2. Noisy Neighbor (unlimited)",
                args.gateway_url,
                args.path,
                args.rps,
                args.duration,
            )
        )
        await ctrl.post("/api/chaos/recover_all")
        await asyncio.sleep(1.5)

        print("Phase 3/3: Limited noisy neighbor...")
        r_lim = await ctrl.post(
            "/api/chaos/noisy_neighbor",
            json={"limited": True, "duration_s": args.duration + 4.0},
        )
        r_lim.raise_for_status()
        await asyncio.sleep(2.0)
        results.append(
            await _run_phase(
                "3. Noisy Neighbor (limited)",
                args.gateway_url,
                args.path,
                args.rps,
                args.duration,
            )
        )
        await ctrl.post("/api/chaos/recover_all")

    _print_table(results)
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sentinel Cloud Noisy Neighbor Demo (P30)")
    parser.add_argument("--gateway-url", default="http://localhost:8080")
    parser.add_argument("--controller-url", default="http://localhost:9000")
    parser.add_argument("--path", default="/work?ms=40")
    parser.add_argument("--rps", type=float, default=15.0)
    parser.add_argument("--duration", type=float, default=8.0)
    return parser.parse_args()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(async_main(parse_args())))
