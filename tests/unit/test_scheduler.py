"""Unit tests for Sentinel Cloud Scheduler (P12).

Verifies:
- All three algorithms (fifo, fair_share, bin_packing) finish all jobs.
- Machine capacity (CPU and MEM) is never exceeded at any point in time.
- Simulating the sample workload with each algorithm returns three different metric sets.
- choose_zone placement with spread and binpack strategies, CPU tie-breaking, and capacity limits.
- Scheduler endpoints when running against the controller.
"""

import json
from pathlib import Path
import sys
from typing import Any, Dict, List
import urllib.error
import urllib.request

import pytest

# Ensure repo root, services/controller, and services/controller/app are on sys.path
repo_root = Path(__file__).resolve().parent.parent.parent
controller_dir = repo_root / "services" / "controller"
app_dir = controller_dir / "app"
for d in (str(repo_root), str(controller_dir), str(app_dir)):
    if d not in sys.path:
        sys.path.insert(0, d)

from app.scheduler.placement import (
    choose_zone,
    get_placement_strategy,
    set_placement_strategy,
    get_max_nodes_per_zone,
    set_max_nodes_per_zone,
)
from app.scheduler.algorithms import (
    fifo,
    fair_share,
    bin_packing,
    SAMPLE_JOBS,
    SAMPLE_MACHINES,
    ScheduledJob,
    SimulationResult,
    calculate_metrics,
)


def _verify_schedule_validity(schedule, jobs, machines):
    """Asserts that all jobs are scheduled, timings are consistent, and capacities are never exceeded."""
    assert len(schedule) == len(jobs), f"Expected {len(jobs)} scheduled jobs, got {len(schedule)}"
    job_map = {str(j["id"]): j for j in jobs}
    mach_map = {str(m["name"]): m for m in machines}

    for item in schedule:
        j_id = str(item["job"])
        assert j_id in job_map, f"Unknown job {j_id} in schedule"
        assert str(item["machine"]) in mach_map, f"Unknown machine {item['machine']}"
        j = job_map[j_id]
        assert item["start"] >= float(j.get("submitted_at", 0.0)) - 1e-4, "Job started before submitted_at"
        expected_end = round(item["start"] + float(j["duration_s"]), 2)
        assert abs(item["end"] - expected_end) <= 0.01, f"Expected end {expected_end}, got {item['end']}"

    # Verify no machine capacity is exceeded at any point in time
    time_points = set()
    for item in schedule:
        time_points.add(item["start"])
        time_points.add(item["end"])

    for t in sorted(time_points):
        for m_name, m in mach_map.items():
            active_at_t = [
                it for it in schedule
                if it["machine"] == m_name and it["start"] <= t < it["end"]
            ]
            cpu_at_t = sum(float(job_map[str(it["job"])]["cpu"]) for it in active_at_t)
            mem_at_t = sum(float(job_map[str(it["job"])]["mem"]) for it in active_at_t)
            assert cpu_at_t <= float(m["cpu"]) + 1e-4, (
                f"Machine {m_name} CPU exceeded at t={t}: {cpu_at_t} > {m['cpu']}"
            )
            assert mem_at_t <= float(m["mem"]) + 1e-4, (
                f"Machine {m_name} MEM exceeded at t={t}: {mem_at_t} > {m['mem']}"
            )


# ============================================================================
# 1. Placement Tests
# ============================================================================

def test_choose_zone_spread_fewest_nodes():
    nodes = [
        {"name": "n1", "zone": "zone-a", "state": "healthy"},
        {"name": "n2", "zone": "zone-b", "state": "healthy"},
        {"name": "n3", "zone": "zone-a", "state": "healthy"},
    ]
    # zone-a: 2, zone-b: 1, zone-c: 0 -> spread chooses zone-c
    assert choose_zone("spread", nodes) == "zone-c"


def test_choose_zone_spread_tie_break_lowest_cpu():
    nodes = [
        {"name": "n1", "zone": "zone-a", "state": "healthy", "cpu": 80.0},
        {"name": "n2", "zone": "zone-b", "state": "healthy", "cpu": 25.0},
        {"name": "n3", "zone": "zone-c", "state": "healthy", "cpu": 50.0},
    ]
    # Each zone has 1 node; lowest CPU is zone-b (25%)
    assert choose_zone("spread", nodes) == "zone-b"


def test_choose_zone_binpack_fill_most_loaded():
    nodes = [
        {"name": "n1", "zone": "zone-a", "state": "healthy"},
        {"name": "n2", "zone": "zone-a", "state": "healthy"},
        {"name": "n3", "zone": "zone-b", "state": "healthy"},
    ]
    # zone-a: 2, zone-b: 1, zone-c: 0 -> binpack fills zone-a (most loaded with capacity)
    assert choose_zone("binpack", nodes, max_nodes_per_zone=4) == "zone-a"


def test_choose_zone_binpack_respects_max_nodes():
    nodes = [
        {"name": "n1", "zone": "zone-a", "state": "healthy"},
        {"name": "n2", "zone": "zone-a", "state": "healthy"},
        {"name": "n3", "zone": "zone-a", "state": "healthy"},
        {"name": "n4", "zone": "zone-a", "state": "healthy"},  # zone-a is full (4)
        {"name": "n5", "zone": "zone-b", "state": "healthy"},
    ]
    # zone-a has reached capacity 4; zone-b has 1 (< 4), zone-c has 0 (< 4)
    # Binpack chooses zone-b (most loaded with remaining capacity)
    assert choose_zone("binpack", nodes, max_nodes_per_zone=4) == "zone-b"


def test_choose_zone_ignores_failed_nodes():
    nodes = [
        {"name": "n1", "zone": "zone-a", "state": "healthy"},
        {"name": "n2", "zone": "zone-b", "state": "failed"},   # dead
        {"name": "n3", "zone": "zone-c", "state": "healthy"},
    ]
    # zone-b has 0 active nodes -> spread chooses zone-b
    assert choose_zone("spread", nodes) == "zone-b"
    # zone-a has 1, zone-c has 1, zone-b has 0 -> binpack chooses zone-a (or zone-c)
    assert choose_zone("binpack", nodes) in ("zone-a", "zone-c")


def test_placement_runtime_get_set():
    original = get_placement_strategy()
    try:
        set_placement_strategy("binpack")
        assert get_placement_strategy() == "binpack"
        set_placement_strategy("spread")
        assert get_placement_strategy() == "spread"
    finally:
        set_placement_strategy(original)


# ============================================================================
# 2. Algorithm Simulation Tests
# ============================================================================

def test_all_algorithms_finish_all_jobs_and_respect_capacity():
    r_fifo = fifo(SAMPLE_JOBS, SAMPLE_MACHINES)
    r_fair = fair_share(SAMPLE_JOBS, SAMPLE_MACHINES)
    r_bin = bin_packing(SAMPLE_JOBS, SAMPLE_MACHINES)

    _verify_schedule_validity(r_fifo.schedule, SAMPLE_JOBS, SAMPLE_MACHINES)
    _verify_schedule_validity(r_fair.schedule, SAMPLE_JOBS, SAMPLE_MACHINES)
    _verify_schedule_validity(r_bin.schedule, SAMPLE_JOBS, SAMPLE_MACHINES)


def test_sample_workload_gives_three_different_metric_sets():
    r_fifo = fifo(SAMPLE_JOBS, SAMPLE_MACHINES)
    r_fair = fair_share(SAMPLE_JOBS, SAMPLE_MACHINES)
    r_bin = bin_packing(SAMPLE_JOBS, SAMPLE_MACHINES)

    m_fifo = r_fifo.metrics
    m_fair = r_fair.metrics
    m_bin = r_bin.metrics

    # Verify all metrics exist and are positive numbers
    for m in (m_fifo, m_fair, m_bin):
        assert m["makespan"] > 0
        assert m["average_wait"] >= 0
        assert 0 < m["utilisation_pct"] <= 100

    # Assert that all three algorithms yield distinct metric sets
    assert m_fifo != m_fair, f"FIFO and FairShare produced identical metrics: {m_fifo}"
    assert m_fifo != m_bin, f"FIFO and BinPacking produced identical metrics: {m_fifo}"
    assert m_fair != m_bin, f"FairShare and BinPacking produced identical metrics: {m_fair}"


def test_simulation_result_unpacking_and_types():
    schedule, metrics = fifo(SAMPLE_JOBS, SAMPLE_MACHINES)
    assert isinstance(schedule, list)
    assert isinstance(metrics, dict)
    assert "makespan" in metrics

    first_item = schedule[0]
    job, mach, start, end = first_item
    assert job == first_item.job == first_item["job"]
    assert mach == first_item.machine == first_item["machine"]
    assert start == first_item.start == first_item["start"]
    assert end == first_item.end == first_item["end"]


def test_empty_workload_handling():
    res = fifo([], SAMPLE_MACHINES)
    assert res.makespan == 0.0
    assert res.average_wait == 0.0
    assert res.utilisation_pct == 0.0
    assert len(res.schedule) == 0


# ============================================================================
# 3. Controller Endpoints Integration (when controller is live)
# ============================================================================

def _is_controller_running(url: str = "http://localhost:9000/health") -> bool:
    try:
        with urllib.request.urlopen(url, timeout=1.0) as resp:
            return resp.status == 200
    except Exception:
        return False


@pytest.mark.skipif(not _is_controller_running(), reason="Controller not running on localhost:9000")
def test_live_scheduler_sample_endpoint():
    from tools.auth import get_auth_headers

    headers = get_auth_headers("http://localhost:9000", role="viewer")
    req = urllib.request.Request("http://localhost:9000/api/scheduler/sample", headers=headers)
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status == 200
        data = json.loads(resp.read().decode())
        assert "jobs" in data
        assert len(data["jobs"]) == 20
        tenants = {j["tenant"] for j in data["jobs"]}
        assert len(tenants) == 3


@pytest.mark.skipif(not _is_controller_running(), reason="Controller not running on localhost:9000")
def test_live_scheduler_simulate_endpoint():
    from tools.auth import get_auth_headers

    headers = {"Content-Type": "application/json", **get_auth_headers("http://localhost:9000", role="operator")}
    metric_sets = []
    for algo in ("fifo", "fair_share", "bin_packing"):
        payload = json.dumps({"algorithm": algo}).encode()
        req = urllib.request.Request(
            "http://localhost:9000/api/scheduler/simulate",
            data=payload,
            headers=headers,
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            assert resp.status == 200
            data = json.loads(resp.read().decode())
            assert "schedule" in data and "metrics" in data
            assert len(data["schedule"]) == 20
            metric_sets.append(data["metrics"])

    assert metric_sets[0] != metric_sets[1]
    assert metric_sets[0] != metric_sets[2]
    assert metric_sets[1] != metric_sets[2]
