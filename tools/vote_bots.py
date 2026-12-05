#!/usr/bin/env python3
"""Parallel voting load & chaos resilience bot runner for Sentinel Cloud (P32)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import random
import sys
import time
from typing import Any
import uuid

import httpx

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

_common_dir = str(Path(__file__).resolve().parent.parent / "services" / "common")
if _common_dir not in sys.path:
    sys.path.insert(0, _common_dir)

from sentinel_common.config import get_polls_config  # noqa: E402
from tools.auth import get_auth_headers  # noqa: E402


async def _post_with_retry(
    client: httpx.AsyncClient,
    url: str,
    payload: dict[str, Any],
    deadline: float,
    stats: dict[str, int],
) -> tuple[bool, dict[str, Any]]:
    """POST JSON with exponential backoff on network errors or 5xx up to deadline."""
    backoff_s = 0.2
    while True:
        try:
            resp = await client.post(url, json=payload)
            if resp.status_code == 200:
                return True, resp.json()
            if resp.status_code == 503:
                stats["http_503"] += 1
            if resp.status_code < 500 and resp.status_code not in (408, 429):
                return False, {"status_code": resp.status_code, "text": resp.text}
        except httpx.RequestError as exc:
            stats["network_errors"] += 1
            last_err = str(exc)
        else:
            last_err = f"HTTP {resp.status_code}"

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, {"error": last_err}

        stats["retries"] += 1
        wait_s = min(remaining, backoff_s + random.uniform(0.0, 0.1))
        await asyncio.sleep(wait_s)
        backoff_s = min(5.0, backoff_s * 2.0)


async def run_vote_bots(
    *,
    bots: int = 200,
    votes: int | None = None,
    poll: str = "demo",
    gateway_url: str = "http://localhost:8080",
    controller_url: str = "http://localhost:9000",
    max_retry_s: float = 120.0,
    stagger_ms: float = 0.0,
) -> dict[str, Any]:
    """Run ``bots`` parallel workers casting ``votes`` unique votes with retry."""
    total_votes = votes if votes is not None else bots
    concurrency = max(1, bots)
    gw = gateway_url.rstrip("/")
    ctrl = controller_url.rstrip("/")

    polls = get_polls_config()
    if poll not in polls:
        raise ValueError(f"Unknown poll '{poll}' in config.yaml")
    options = list(polls[poll]["options"])

    run_id = uuid.uuid4().hex[:8]
    queue: asyncio.Queue[int] = asyncio.Queue()
    for idx in range(total_votes):
        queue.put_nowait(idx)

    stats: dict[str, int] = {
        "saved": 0,
        "duplicates": 0,
        "failed": 0,
        "retries": 0,
        "http_503": 0,
        "network_errors": 0,
    }
    stats_lock = asyncio.Lock()

    limits = httpx.Limits(
        max_connections=max(concurrency + 32, 256),
        max_keepalive_connections=max(concurrency + 32, 256),
    )
    timeout = httpx.Timeout(10.0, connect=2.0)

    async def _worker(worker_id: int, client: httpx.AsyncClient) -> None:
        while True:
            try:
                idx = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                if stagger_ms > 0:
                    await asyncio.sleep(random.uniform(0.0, stagger_ms / 1000.0))

                vote_id = f"bot-{run_id}-{idx:05d}"
                option = options[idx % len(options)] if stagger_ms == 0 else random.choice(options)
                deadline = time.monotonic() + max_retry_s

                ok_intent, _ = await _post_with_retry(
                    client,
                    f"{ctrl}/api/vote/intent",
                    {"poll": poll, "vote_id": vote_id, "retry_window_s": max_retry_s},
                    deadline,
                    stats,
                )
                if not ok_intent:
                    async with stats_lock:
                        stats["failed"] += 1
                    continue

                ok_vote, data = await _post_with_retry(
                    client,
                    f"{gw}/vote",
                    {
                        "poll": poll,
                        "option": option,
                        "voter": f"bot-{worker_id:03d}",
                        "vote_id": vote_id,
                    },
                    deadline,
                    stats,
                )
                if not ok_vote:
                    try:
                        await client.post(
                            f"{ctrl}/api/vote/finished",
                            json={"poll": poll, "vote_id": vote_id},
                        )
                    except Exception:
                        pass
                    async with stats_lock:
                        stats["failed"] += 1
                else:
                    async with stats_lock:
                        stats["saved"] += 1
                        if data.get("duplicate"):
                            stats["duplicates"] += 1
            finally:
                queue.task_done()

    t0 = time.monotonic()
    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        workers = [asyncio.create_task(_worker(i, client)) for i in range(min(concurrency, max(1, total_votes)))]
        await asyncio.gather(*workers)

        auth_headers = get_auth_headers(ctrl, role="viewer")
        r_int = await client.get(f"{ctrl}/api/vote/integrity", params={"poll": poll}, headers=auth_headers)
        r_int.raise_for_status()
        integrity = r_int.json()

        results: dict[str, Any] = {}
        try:
            r_res = await client.get(f"{gw}/poll/{poll}/results")
            if r_res.status_code == 200:
                results = r_res.json()
        except Exception:
            pass

    elapsed_s = round(time.monotonic() - t0, 2)
    return {
        "poll": poll,
        "bots": concurrency,
        "votes_requested": total_votes,
        "elapsed_s": elapsed_s,
        "stats": stats,
        "integrity": integrity,
        "results": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Parallel voting bots with zero-loss retry (P32)")
    parser.add_argument("--bots", "-b", type=int, default=200, help="Parallel bot concurrency (default: 200)")
    parser.add_argument("--votes", "-n", type=int, default=None, help="Total unique votes to cast (default: --bots)")
    parser.add_argument("--poll", default="demo", help="Poll name from config.yaml (default: demo)")
    parser.add_argument("--gateway-url", default=os.environ.get("GATEWAY_URL", "http://localhost:8080"))
    parser.add_argument("--controller-url", default=os.environ.get("CONTROLLER_URL", "http://localhost:9000"))
    parser.add_argument("--max-retry-s", type=float, default=120.0, help="Max retry duration per vote in seconds")
    parser.add_argument("--stagger-ms", type=float, default=0.0, help="Optional per-vote random jitter up to N ms")
    args = parser.parse_args()

    summary = asyncio.run(
        run_vote_bots(
            bots=args.bots,
            votes=args.votes,
            poll=args.poll,
            gateway_url=args.gateway_url,
            controller_url=args.controller_url,
            max_retry_s=args.max_retry_s,
            stagger_ms=args.stagger_ms,
        )
    )
    print(json.dumps(summary, indent=2))
    integrity = summary["integrity"]
    ok = (
        summary["stats"]["failed"] == 0
        and integrity.get("lost") == 0
        and integrity.get("stored") == integrity.get("intended")
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
