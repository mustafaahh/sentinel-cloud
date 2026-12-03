"""Metrics Collector for Sentinel Cloud (P10).

Scrapes Prometheus /metrics from healthy API nodes every second, computes
RPS, error rate, p50/p95/p99 latency, and average CPU utilization,
and maintains a 10-minute ring buffer.
"""

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import math
import re
import time
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Tuple

logger = logging.getLogger("metrics_collector")


def compute_rate(delta_count: float, delta_time: float) -> float:
    """Calculates rate per second from delta count and elapsed time."""
    if delta_time <= 0 or delta_count <= 0:
        return 0.0
    return round(delta_count / delta_time, 2)


def compute_error_rate(delta_errors: float, delta_requests: float) -> float:
    """Calculates error rate fraction (0.0 to 1.0)."""
    if delta_requests <= 0 or delta_errors <= 0:
        return 0.0
    return round(min(1.0, max(0.0, delta_errors / delta_requests)), 4)


def compute_percentile(
    buckets: Dict[float, float],
    total_count: float,
    percentile: float,
) -> float:
    """Computes quantile (0.0 to 1.0) using Prometheus linear interpolation."""
    if total_count <= 0 or not buckets:
        return 0.0

    percentile = max(0.0, min(1.0, float(percentile)))
    rank = percentile * total_count

    sorted_keys = sorted(buckets.keys())
    prev_le = 0.0
    prev_count = 0.0

    for le in sorted_keys:
        curr_count = buckets[le]
        if curr_count >= rank:
            bucket_count = curr_count - prev_count
            if math.isinf(le):
                return prev_le
            if bucket_count <= 0:
                return le
            fraction = (rank - prev_count) / bucket_count
            estimated = prev_le + fraction * (le - prev_le)
            return max(0.0, estimated)
        prev_le = le
        prev_count = curr_count

    return prev_le


def compute_cpu_percent(
    delta_cpu_seconds: float,
    delta_time: float,
    num_nodes: int = 1,
) -> float:
    """Computes average CPU percent across healthy nodes."""
    if delta_time <= 0 or num_nodes <= 0 or delta_cpu_seconds <= 0:
        return 0.0
    pct = (delta_cpu_seconds / (delta_time * num_nodes)) * 100.0
    return round(max(0.0, min(100.0, pct)), 2)


@dataclass
class NodeMetricsSample:
    node: str
    timestamp: float
    requests_total: float = 0.0
    errors_total: float = 0.0
    buckets: Dict[float, float] = field(default_factory=dict)
    cpu_seconds_total: float = 0.0
    cpu_percent: Optional[float] = None


def parse_prometheus_text(text: str, node: str = "") -> NodeMetricsSample:
    """Parses Prometheus text into NodeMetricsSample."""
    sample = NodeMetricsSample(node=node, timestamp=time.time())
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue

        m = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([^\s]+)", line)
        if not m:
            continue
        metric_name, raw_labels, val_str = m.groups()
        try:
            val = float(val_str)
        except ValueError:
            continue

        labels: Dict[str, str] = {}
        if raw_labels:
            for pair in re.finditer(r'([a-zA-Z_0-9]+)="([^"]*)"', raw_labels):
                labels[pair.group(1)] = pair.group(2)

        if metric_name == "http_requests_total":
            sample.requests_total += val
            status = labels.get("status", "200")
            try:
                if int(status) >= 500:
                    sample.errors_total += val
            except ValueError:
                pass
        elif metric_name == "http_request_duration_seconds_bucket":
            le_str = labels.get("le")
            if le_str:
                le_val = float("inf") if le_str in ("+Inf", "inf") else float(le_str)
                sample.buckets[le_val] = val
        elif metric_name == "node_cpu_percent":
            sample.cpu_percent = val
        elif metric_name == "process_cpu_seconds_total":
            sample.cpu_seconds_total = val

    return sample


class MetricsCollector:
    """Collects and aggregates metrics from API nodes."""

    def __init__(
        self,
        node_getter: Callable[[], Dict[str, Any]],
        http_getter: Optional[Callable[[str], Awaitable[str]]] = None,
        buffer_size: int = 600,
    ):
        self.node_getter = node_getter
        self.http_getter = http_getter or self._default_http_get
        self.history_buffer: Deque[Dict[str, Any]] = deque(maxlen=buffer_size)
        self._bucket_history: Deque[Tuple[float, Dict[float, float]]] = deque(maxlen=buffer_size)
        self._last_samples: Dict[str, NodeMetricsSample] = {}
        self._lock = asyncio.Lock()

    async def _default_http_get(self, node_name: str) -> str:
        url = f"http://{node_name}:8000/metrics"
        try:
            import httpx
            async with httpx.AsyncClient(timeout=1.5) as client:
                resp = await client.get(url)
                return resp.text
        except Exception as e:
            logger.debug("Failed to scrape %s: %s", node_name, e)
            return ""

    async def scrape_tick(self) -> Dict[str, Any]:
        """Runs a 1-second scrape cycle across all healthy API nodes."""
        async with self._lock:
            all_nodes = self.node_getter()
            healthy_nodes = [
                name
                for name, n in all_nodes.items()
                if getattr(n, "role", "api") == "api" and getattr(n, "state", "") == "healthy"
            ]

            now = time.time()
            if not healthy_nodes:
                point = self._make_empty_point(now, 0)
                self.history_buffer.append(point)
                self._bucket_history.append((now, {}))
                return point

            scrape_tasks = [self.http_getter(name) for name in healthy_nodes]
            raw_results = await asyncio.gather(*scrape_tasks, return_exceptions=True)

            delta_req = 0.0
            delta_err = 0.0
            delta_buckets: Dict[float, float] = {}
            delta_cpu_sec = 0.0
            direct_cpu_list: List[float] = []
            valid_dt_list: List[float] = []

            for name, res in zip(healthy_nodes, raw_results):
                if isinstance(res, Exception) or not res:
                    continue

                curr = parse_prometheus_text(res, node=name)
                if name in self._last_samples:
                    prev = self._last_samples[name]
                    dt = max(0.001, curr.timestamp - prev.timestamp)
                    valid_dt_list.append(dt)

                    d_r = max(0.0, curr.requests_total - prev.requests_total)
                    d_e = max(0.0, curr.errors_total - prev.errors_total)
                    d_c = max(0.0, curr.cpu_seconds_total - prev.cpu_seconds_total)

                    delta_req += d_r
                    delta_err += d_e
                    delta_cpu_sec += d_c

                    for le, count in curr.buckets.items():
                        prev_c = prev.buckets.get(le, 0.0)
                        diff = max(0.0, count - prev_c)
                        delta_buckets[le] = delta_buckets.get(le, 0.0) + diff

                if curr.cpu_percent is not None:
                    direct_cpu_list.append(curr.cpu_percent)

                self._last_samples[name] = curr

            # Clean up retired nodes
            for name in list(self._last_samples.keys()):
                if name not in healthy_nodes:
                    self._last_samples.pop(name, None)

            elapsed = sum(valid_dt_list) / len(valid_dt_list) if valid_dt_list else 1.0
            rps = compute_rate(delta_req, elapsed)
            err_rate = compute_error_rate(delta_err, delta_req)

            # Compute percentiles from aggregated delta buckets
            p50_s = compute_percentile(delta_buckets, delta_req, 0.50)
            p95_s = compute_percentile(delta_buckets, delta_req, 0.95)
            p99_s = compute_percentile(delta_buckets, delta_req, 0.99)

            p50_ms = round(p50_s * 1000.0, 2)
            p95_ms = round(p95_s * 1000.0, 2)
            p99_ms = round(p99_s * 1000.0, 2)

            if direct_cpu_list:
                avg_cpu = round(sum(direct_cpu_list) / len(direct_cpu_list), 2)
            else:
                avg_cpu = compute_cpu_percent(delta_cpu_sec, elapsed, len(healthy_nodes))

            point = {
                "timestamp": round(now, 3),
                "time": datetime.now(timezone.utc).isoformat(),
                "rps": rps,
                "error_rate": err_rate,
                "requests": round(delta_req, 2),
                "errors": round(delta_err, 2),
                "elapsed_s": round(elapsed, 4),
                "p50": p50_ms,
                "p95": p95_ms,
                "p99": p99_ms,
                "p50_ms": p50_ms,
                "p95_ms": p95_ms,
                "p99_ms": p99_ms,
                "p50_s": round(p50_s, 4),
                "p95_s": round(p95_s, 4),
                "p99_s": round(p99_s, 4),
                "cpu_percent": avg_cpu,
                "healthy_nodes": len(healthy_nodes),
            }
            self.history_buffer.append(point)
            self._bucket_history.append((now, dict(delta_buckets)))
            return point

    def _make_empty_point(self, ts: float, healthy_count: int) -> Dict[str, Any]:
        return {
            "timestamp": round(ts, 3),
            "time": datetime.now(timezone.utc).isoformat(),
            "rps": 0.0,
            "error_rate": 0.0,
            "requests": 0.0,
            "errors": 0.0,
            "elapsed_s": 1.0,
            "p50": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "p50_s": 0.0,
            "p95_s": 0.0,
            "p99_s": 0.0,
            "cpu_percent": 0.0,
            "healthy_nodes": healthy_count,
        }

    def get_summary(self) -> Dict[str, Any]:
        """Returns the latest metric summary."""
        if self.history_buffer:
            return dict(self.history_buffer[-1])
        healthy_count = len([
            n for n in self.node_getter().values()
            if getattr(n, "role", "api") == "api" and getattr(n, "state", "") == "healthy"
        ])
        return self._make_empty_point(time.time(), healthy_count)

    def get_history(self, seconds: int = 120, now: Optional[float] = None) -> List[Dict[str, Any]]:
        """Returns metric history points for the given past duration in seconds."""
        ref = time.time() if now is None else float(now)
        cutoff = ref - max(1.0, float(seconds))
        upper = ref + 0.01
        return [
            dict(p)
            for p in self.history_buffer
            if cutoff <= p.get("timestamp", 0.0) <= upper
        ]

    def get_window_buckets(
        self, seconds: float, now: Optional[float] = None
    ) -> Dict[float, float]:
        """Aggregate latency histogram bucket deltas over the past `seconds`."""
        ref = time.time() if now is None else float(now)
        cutoff = ref - max(1.0, float(seconds))
        upper = ref + 0.01
        agg: Dict[float, float] = {}
        for ts, buckets in self._bucket_history:
            if cutoff < ts <= upper:
                for le, count in buckets.items():
                    agg[le] = agg.get(le, 0.0) + count
        return agg
