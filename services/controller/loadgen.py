"""Async load generator for Sentinel Cloud (P10).

Provides high-performance load generation with target RPS, duration,
linear ramp-up/down, and percentile latency calculation.
"""

import asyncio
import math
import sys
import time
from typing import Any, Dict, List, Optional


class LoadGenerator:
    """Asynchronous HTTP load generator."""

    def __init__(
        self,
        url: str = "http://localhost:8080",
        path: str = "/whoami",
        rps: float = 100.0,
        duration_s: float = 15.0,
        ramp_to: Optional[float] = None,
        concurrency_limit: int = 300,
        timeout_s: float = 5.0,
    ):
        self.base_url = url.rstrip("/")
        self.path = "/" + path.lstrip("/")
        self.target_url = f"{self.base_url}{self.path}"
        self.rps = float(rps)
        self.duration_s = float(duration_s)
        self.ramp_to = float(ramp_to) if ramp_to is not None else None
        self.concurrency_limit = concurrency_limit
        self.timeout_s = timeout_s

        self.sent_count = 0
        self.ok_count = 0
        self.failed_count = 0
        self.latencies: List[float] = []

    def _get_target_rps_at(self, elapsed: float) -> float:
        if self.ramp_to is None or self.duration_s <= 0:
            return max(0.1, self.rps)
        progress = min(1.0, max(0.0, elapsed / self.duration_s))
        return max(0.1, self.rps + progress * (self.ramp_to - self.rps))

    def _expected_requests_by(self, elapsed: float) -> float:
        if self.ramp_to is None or self.duration_s <= 0:
            return self.rps * elapsed
        progress = min(1.0, max(0.0, elapsed / self.duration_s))
        return self.rps * elapsed + 0.5 * (self.ramp_to - self.rps) * (elapsed ** 2) / self.duration_s

    async def run(self) -> Dict[str, Any]:
        """Executes the load generation run and returns the result dictionary."""
        import httpx

        max_rps = max(self.rps, self.ramp_to or self.rps)
        worker_count = min(self.concurrency_limit, max(30, int(max_rps)))

        limits = httpx.Limits(
            max_connections=worker_count + 20,
            max_keepalive_connections=worker_count + 20,
        )
        queue: asyncio.Queue = asyncio.Queue(maxsize=max(500, int(max_rps * 2)))
        stop_event = asyncio.Event()

        start_time = time.perf_counter()

        async with httpx.AsyncClient(limits=limits, timeout=self.timeout_s) as client:
            async def worker():
                while not stop_event.is_set():
                    try:
                        await asyncio.wait_for(queue.get(), timeout=0.05)
                    except asyncio.TimeoutError:
                        continue
                    except asyncio.CancelledError:
                        break

                    t0 = time.perf_counter()
                    try:
                        resp = await client.get(self.target_url)
                        lat_ms = (time.perf_counter() - t0) * 1000.0
                        self.latencies.append(lat_ms)
                        if 200 <= resp.status_code < 400:
                            self.ok_count += 1
                        else:
                            self.failed_count += 1
                    except Exception:
                        self.failed_count += 1
                    finally:
                        queue.task_done()

            workers = [asyncio.create_task(worker()) for _ in range(worker_count)]

            while True:
                now = time.perf_counter()
                elapsed = now - start_time
                if elapsed >= self.duration_s:
                    break

                expected = self._expected_requests_by(elapsed)
                if self.sent_count < expected:
                    self.sent_count += 1
                    try:
                        queue.put_nowait(1)
                    except asyncio.QueueFull:
                        await queue.put(1)
                else:
                    current_rps = self._get_target_rps_at(elapsed)
                    sleep_s = max(0.0005, min(0.005, 1.0 / (current_rps * 2.0)))
                    await asyncio.sleep(sleep_s)

            try:
                await asyncio.wait_for(queue.join(), timeout=2.0)
            except asyncio.TimeoutError:
                pass

            stop_event.set()
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

        return self.get_results()

    def get_results(self) -> Dict[str, Any]:
        """Calculates summary statistics from collected metrics."""
        sorted_lats = sorted(self.latencies)
        n = len(sorted_lats)

        def pct(p: float) -> float:
            if n == 0:
                return 0.0
            idx = int(math.ceil(p * n)) - 1
            idx = max(0, min(n - 1, idx))
            return round(sorted_lats[idx], 2)

        p50 = pct(0.50)
        p95 = pct(0.95)
        p99 = pct(0.99)
        min_lat = round(sorted_lats[0], 2) if n > 0 else 0.0
        max_lat = round(sorted_lats[-1], 2) if n > 0 else 0.0
        avg_lat = round(sum(sorted_lats) / n, 2) if n > 0 else 0.0

        return {
            "target_url": self.target_url,
            "duration_s": self.duration_s,
            "target_rps": self.rps,
            "ramp_to": self.ramp_to,
            "sent": self.sent_count,
            "ok": self.ok_count,
            "failed": self.failed_count,
            "min_ms": min_lat,
            "avg_ms": avg_lat,
            "p50": p50,
            "p95": p95,
            "p99": p99,
            "max_ms": max_lat,
        }

    def print_table(self, res: Optional[Dict[str, Any]] = None) -> None:
        """Prints a clean ASCII result table."""
        res = res or self.get_results()
        err_pct = round((res["failed"] / max(1, res["sent"])) * 100.0, 2)
        print("=" * 60)
        print("                   LOAD GENERATOR RESULTS                   ")
        print("=" * 60)
        print(f" Target URL   : {res['target_url']}")
        print(f" Duration     : {res['duration_s']}s")
        print(f" Target RPS   : {res['target_rps']}" + (f" -> {res['ramp_to']}" if res.get("ramp_to") else ""))
        print("-" * 60)
        print(f" Sent         : {res['sent']}")
        print(f" OK           : {res['ok']}")
        print(f" Failed       : {res['failed']}")
        print(f" Error Rate   : {err_pct}%")
        print(" Latency (ms) :")
        print(f"   min        : {res['min_ms']} ms")
        print(f"   avg        : {res['avg_ms']} ms")
        print(f"   p50        : {res['p50']} ms")
        print(f"   p95        : {res['p95']} ms")
        print(f"   p99        : {res['p99']} ms")
        print(f"   max        : {res['max_ms']} ms")
        print("=" * 60, flush=True)


async def run_loadgen(
    url: str = "http://localhost:8080",
    path: str = "/whoami",
    rps: float = 100.0,
    duration_s: float = 15.0,
    ramp_to: Optional[float] = None,
    print_results: bool = False,
) -> Dict[str, Any]:
    """Runs load generator asynchronously and optionally prints table."""
    gen = LoadGenerator(
        url=url,
        path=path,
        rps=rps,
        duration_s=duration_s,
        ramp_to=ramp_to,
    )
    res = await gen.run()
    if print_results:
        gen.print_table(res)
    return res
