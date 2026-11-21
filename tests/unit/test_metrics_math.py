"""Unit tests for metrics math, parsing, and ring buffer (P10)."""

import asyncio
from dataclasses import dataclass
import math
from pathlib import Path
import pytest
import sys
import time
from typing import Any, Dict

# Ensure services/controller is in sys.path
repo_root = Path(__file__).resolve().parents[2]
controller_dir = str(repo_root / "services" / "controller")
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from app.metrics_collector import (
    MetricsCollector,
    compute_cpu_percent,
    compute_error_rate,
    compute_percentile,
    compute_rate,
    parse_prometheus_text,
)


@dataclass
class DummyNode:
    name: str
    role: str = "api"
    zone: str = "zone-a"
    state: str = "healthy"


def test_compute_rate():
    # Normal calculations
    assert compute_rate(100.0, 1.0) == 100.0
    assert compute_rate(150.0, 1.5) == 100.0
    assert compute_rate(25.0, 0.5) == 50.0

    # Zero count or time
    assert compute_rate(0.0, 1.0) == 0.0
    assert compute_rate(100.0, 0.0) == 0.0
    assert compute_rate(100.0, -1.0) == 0.0
    assert compute_rate(-10.0, 1.0) == 0.0


def test_compute_error_rate():
    # Normal calculations
    assert compute_error_rate(0.0, 100.0) == 0.0
    assert compute_error_rate(5.0, 100.0) == 0.05
    assert compute_error_rate(50.0, 100.0) == 0.5
    assert compute_error_rate(100.0, 100.0) == 1.0

    # Clamping and edge cases
    assert compute_error_rate(150.0, 100.0) == 1.0
    assert compute_error_rate(0.0, 0.0) == 0.0
    assert compute_error_rate(10.0, 0.0) == 0.0
    assert compute_error_rate(-5.0, 100.0) == 0.0


def test_compute_percentile_empty_and_zero():
    assert compute_percentile({}, 0, 0.50) == 0.0
    assert compute_percentile({0.01: 10}, 0, 0.50) == 0.0
    assert compute_percentile({}, 100, 0.95) == 0.0


def test_compute_percentile_interpolation():
    # 100 requests total:
    # 50 in [0.0, 0.01]
    # 40 in (0.01, 0.05] (count = 90)
    # 10 in (0.05, 0.10] (count = 100)
    buckets = {
        0.01: 50.0,
        0.05: 90.0,
        0.10: 100.0,
        float("inf"): 100.0,
    }
    total = 100.0

    # p50 (rank 50): exactly at the boundary of bucket 0.01 -> 0.01
    p50 = compute_percentile(buckets, total, 0.50)
    assert math.isclose(p50, 0.01, abs_tol=1e-4)

    # p95 (rank 95): midway in bucket 0.10 (from 90 to 100, lower=0.05, upper=0.10)
    # fraction = (95 - 90) / 10 = 0.5 -> 0.05 + 0.5 * 0.05 = 0.075
    p95 = compute_percentile(buckets, total, 0.95)
    assert math.isclose(p95, 0.075, abs_tol=1e-4)

    # p99 (rank 99): 90% into bucket 0.10
    # fraction = (99 - 90) / 10 = 0.9 -> 0.05 + 0.9 * 0.05 = 0.095
    p99 = compute_percentile(buckets, total, 0.99)
    assert math.isclose(p99, 0.095, abs_tol=1e-4)


def test_compute_percentile_infinite_bucket():
    # All 10 requests are above 1.0 second (+Inf)
    buckets = {
        0.5: 0.0,
        1.0: 0.0,
        float("inf"): 10.0,
    }
    total = 10.0
    res = compute_percentile(buckets, total, 0.95)
    # Should fall back to largest finite upper bound
    assert res == 1.0


def test_compute_cpu_percent():
    # 1 node, 1.0s cpu in 1.0s time -> 100%
    assert compute_cpu_percent(1.0, 1.0, 1) == 100.0
    # 2 nodes, 1.0s cpu in 1.0s time -> 50%
    assert compute_cpu_percent(1.0, 1.0, 2) == 50.0
    # 1 node, 0.35s cpu in 1.0s time -> 35%
    assert compute_cpu_percent(0.35, 1.0, 1) == 35.0
    # Edge cases
    assert compute_cpu_percent(0.0, 1.0, 1) == 0.0
    assert compute_cpu_percent(1.0, 0.0, 1) == 0.0
    assert compute_cpu_percent(1.0, 1.0, 0) == 0.0


def test_parse_prometheus_text():
    sample_text = (
        "# HELP http_requests_total Total HTTP requests\n"
        "# TYPE http_requests_total counter\n"
        'http_requests_total{status="200"} 90.0\n'
        'http_requests_total{status="503"} 10.0\n'
        "# HELP http_request_duration_seconds HTTP latency\n"
        "# TYPE http_request_duration_seconds histogram\n"
        'http_request_duration_seconds_bucket{le="0.01"} 40.0\n'
        'http_request_duration_seconds_bucket{le="0.05"} 85.0\n'
        'http_request_duration_seconds_bucket{le="+Inf"} 100.0\n'
        "# HELP node_cpu_percent CPU percentage\n"
        "# TYPE node_cpu_percent gauge\n"
        "node_cpu_percent 14.5\n"
        "# HELP process_cpu_seconds_total Process CPU seconds\n"
        "# TYPE process_cpu_seconds_total counter\n"
        "process_cpu_seconds_total 12.34\n"
    )
    s = parse_prometheus_text(sample_text, node="api-test")
    assert s.node == "api-test"
    assert s.requests_total == 100.0
    assert s.errors_total == 10.0
    assert s.cpu_percent == 14.5
    assert s.cpu_seconds_total == 12.34
    assert s.buckets[0.01] == 40.0
    assert s.buckets[0.05] == 85.0
    assert s.buckets[float("inf")] == 100.0


def test_metrics_collector_scrape_and_history():
    nodes = {
        "api-1": DummyNode(name="api-1", state="healthy"),
        "api-2": DummyNode(name="api-2", state="healthy"),
    }

    mock_node_data = {
        "api-1": {
            "requests": 100.0,
            "errors": 0.0,
            "b01": 50.0,
            "b05": 90.0,
            "inf": 100.0,
            "cpu": 10.0,
        },
        "api-2": {
            "requests": 100.0,
            "errors": 0.0,
            "b01": 50.0,
            "b05": 90.0,
            "inf": 100.0,
            "cpu": 15.0,
        },
    }

    async def fake_http_get(node_name: str) -> str:
        d = mock_node_data[node_name]
        return (
            f'http_requests_total{{status="200"}} {d["requests"] - d["errors"]}\n'
            f'http_requests_total{{status="500"}} {d["errors"]}\n'
            f'http_request_duration_seconds_bucket{{le="0.01"}} {d["b01"]}\n'
            f'http_request_duration_seconds_bucket{{le="0.05"}} {d["b05"]}\n'
            f'http_request_duration_seconds_bucket{{le="+Inf"}} {d["inf"]}\n'
            f'node_cpu_percent {d["cpu"]}\n'
        )

    collector = MetricsCollector(
        node_getter=lambda: nodes,
        http_getter=fake_http_get,
        buffer_size=10,
    )

    async def _run():
        # First tick: establish baseline
        p1 = await collector.scrape_tick()
        assert p1["rps"] == 0.0
        assert p1["healthy_nodes"] == 2

        # Simulate 1 second passing with 50 new requests per node (100 total)
        await asyncio.sleep(0.05)
        mock_node_data["api-1"]["requests"] += 50.0
        mock_node_data["api-1"]["b01"] += 30.0
        mock_node_data["api-1"]["b05"] += 45.0
        mock_node_data["api-1"]["inf"] += 50.0

        mock_node_data["api-2"]["requests"] += 50.0
        mock_node_data["api-2"]["errors"] += 5.0  # 5 errors
        mock_node_data["api-2"]["b01"] += 30.0
        mock_node_data["api-2"]["b05"] += 45.0
        mock_node_data["api-2"]["inf"] += 50.0

        p2 = await collector.scrape_tick()
        assert p2["rps"] > 0
        assert p2["error_rate"] == 0.05  # 5 errors out of 100 requests
        assert p2["healthy_nodes"] == 2
        assert p2["cpu_percent"] == 12.5  # average of 10 and 15
        assert p2["p95_ms"] > 0

        # Summary check
        summary = collector.get_summary()
        assert summary["rps"] == p2["rps"]
        assert summary["error_rate"] == 0.05
        assert "p95" in summary

        # History check
        hist = collector.get_history(seconds=120)
        assert len(hist) == 2
        assert hist[-1]["rps"] == p2["rps"]

    asyncio.run(_run())
