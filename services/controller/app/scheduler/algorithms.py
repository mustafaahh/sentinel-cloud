"""Scheduler simulation algorithms for Sentinel Cloud (P12).

Pure functions: fifo, fair_share, bin_packing.
Simulates job placement on multi-resource machines over time and computes:
- makespan: total time to complete all jobs
- average_wait: mean waiting time from submitted_at to start
- utilisation_pct: average cluster resource utilization over the makespan
"""

from typing import Any, Dict, List, Optional, Tuple

SAMPLE_MACHINES: List[Dict[str, Any]] = [
    {"name": "node-1", "cpu": 4.0, "mem": 8.0},
    {"name": "node-2", "cpu": 4.0, "mem": 8.0},
    {"name": "node-3", "cpu": 4.0, "mem": 8.0},
]

SAMPLE_JOBS: List[Dict[str, Any]] = [
    {"id": "job-1", "tenant": "gold", "cpu": 2.0, "mem": 4.0, "duration_s": 10.0, "submitted_at": 0.0},
    {"id": "job-2", "tenant": "gold", "cpu": 2.0, "mem": 4.0, "duration_s": 15.0, "submitted_at": 0.0},
    {"id": "job-3", "tenant": "gold", "cpu": 3.0, "mem": 6.0, "duration_s": 20.0, "submitted_at": 0.0},
    {"id": "job-4", "tenant": "gold", "cpu": 1.0, "mem": 2.0, "duration_s": 5.0, "submitted_at": 1.0},
    {"id": "job-5", "tenant": "gold", "cpu": 2.0, "mem": 4.0, "duration_s": 12.0, "submitted_at": 2.0},
    {"id": "job-6", "tenant": "gold", "cpu": 1.0, "mem": 2.0, "duration_s": 8.0, "submitted_at": 2.0},
    {"id": "job-7", "tenant": "gold", "cpu": 2.0, "mem": 4.0, "duration_s": 10.0, "submitted_at": 5.0},
    {"id": "job-8", "tenant": "gold", "cpu": 1.0, "mem": 2.0, "duration_s": 6.0, "submitted_at": 6.0},

    {"id": "job-9", "tenant": "silver", "cpu": 2.0, "mem": 4.0, "duration_s": 8.0, "submitted_at": 1.0},
    {"id": "job-10", "tenant": "silver", "cpu": 1.0, "mem": 2.0, "duration_s": 14.0, "submitted_at": 2.0},
    {"id": "job-11", "tenant": "silver", "cpu": 3.0, "mem": 4.0, "duration_s": 10.0, "submitted_at": 3.0},
    {"id": "job-12", "tenant": "silver", "cpu": 1.0, "mem": 2.0, "duration_s": 7.0, "submitted_at": 4.0},
    {"id": "job-13", "tenant": "silver", "cpu": 2.0, "mem": 4.0, "duration_s": 12.0, "submitted_at": 5.0},
    {"id": "job-14", "tenant": "silver", "cpu": 1.0, "mem": 2.0, "duration_s": 6.0, "submitted_at": 7.0},
    {"id": "job-15", "tenant": "silver", "cpu": 2.0, "mem": 3.0, "duration_s": 9.0, "submitted_at": 8.0},

    {"id": "job-16", "tenant": "bronze", "cpu": 1.0, "mem": 2.0, "duration_s": 5.0, "submitted_at": 1.0},
    {"id": "job-17", "tenant": "bronze", "cpu": 2.0, "mem": 4.0, "duration_s": 16.0, "submitted_at": 3.0},
    {"id": "job-18", "tenant": "bronze", "cpu": 1.0, "mem": 2.0, "duration_s": 8.0, "submitted_at": 4.0},
    {"id": "job-19", "tenant": "bronze", "cpu": 3.0, "mem": 6.0, "duration_s": 11.0, "submitted_at": 6.0},
    {"id": "job-20", "tenant": "bronze", "cpu": 1.0, "mem": 2.0, "duration_s": 4.0, "submitted_at": 8.0},
]


class ScheduledJob(dict):
    """Dictionary representing a scheduled job, unpackable as (job, machine, start, end)."""

    def __init__(self, job: str, machine: str, start: float, end: float):
        super().__init__(job=job, machine=machine, start=round(start, 2), end=round(end, 2))
        self.job = job
        self.machine = machine
        self.start = round(start, 2)
        self.end = round(end, 2)

    def __iter__(self):
        yield self["job"]
        yield self["machine"]
        yield self["start"]
        yield self["end"]


class SimulationResult(dict):
    """Result dictionary with schedule and metrics, unpackable as (schedule, metrics)."""

    def __init__(self, schedule: List[ScheduledJob], metrics: Dict[str, float]):
        super().__init__(
            schedule=schedule,
            metrics=metrics,
            makespan=metrics["makespan"],
            average_wait=metrics["average_wait"],
            utilisation_pct=metrics["utilisation_pct"],
        )
        self.schedule = schedule
        self.metrics = metrics
        self.makespan = metrics["makespan"]
        self.average_wait = metrics["average_wait"]
        self.utilisation_pct = metrics["utilisation_pct"]

    def __iter__(self):
        yield self["schedule"]
        yield self["metrics"]


def calculate_metrics(
    schedule: List[ScheduledJob],
    jobs: List[Dict[str, Any]],
    machines: List[Dict[str, Any]],
) -> Dict[str, float]:
    """Calculates makespan, average_wait, and utilisation_pct."""
    if not schedule or not jobs:
        return {"makespan": 0.0, "average_wait": 0.0, "utilisation_pct": 0.0}

    job_submits = {str(j["id"]): float(j.get("submitted_at", 0.0)) for j in jobs}
    job_durations = {str(j["id"]): float(j.get("duration_s", 0.0)) for j in jobs}
    job_cpus = {str(j["id"]): float(j.get("cpu", 0.0)) for j in jobs}
    job_mems = {str(j["id"]): float(j.get("mem", 0.0)) for j in jobs}

    min_submit = min(job_submits.values())
    max_end = max(item["end"] for item in schedule)
    makespan = round(max(0.0, max_end - min_submit), 2)

    total_wait = sum(item["start"] - job_submits[item["job"]] for item in schedule)
    average_wait = round(total_wait / len(jobs), 2)

    total_cpu_cap = sum(float(m["cpu"]) for m in machines) * makespan
    total_mem_cap = sum(float(m["mem"]) for m in machines) * makespan

    total_cpu_used = sum(job_cpus[item["job"]] * job_durations[item["job"]] for item in schedule)
    total_mem_used = sum(job_mems[item["job"]] * job_durations[item["job"]] for item in schedule)

    cpu_util = (total_cpu_used / total_cpu_cap * 100.0) if total_cpu_cap > 0 else 0.0
    mem_util = (total_mem_used / total_mem_cap * 100.0) if total_mem_cap > 0 else 0.0
    utilisation_pct = round((cpu_util + mem_util) / 2.0, 2)

    return {
        "makespan": makespan,
        "average_wait": average_wait,
        "utilisation_pct": utilisation_pct,
    }


def _run_engine(
    jobs: List[Dict[str, Any]],
    machines: List[Dict[str, Any]],
    policy: str,
) -> SimulationResult:
    """Core simulation engine executing discrete event scheduling."""
    pending = [dict(j) for j in jobs]
    machs = [dict(m) for m in machines]

    running: Dict[str, List[Dict[str, Any]]] = {str(m["name"]): [] for m in machs}
    schedule: List[ScheduledJob] = []

    current_time = min((float(j.get("submitted_at", 0.0)) for j in pending), default=0.0)

    while pending or any(running.values()):
        # Release tasks finished at or before current_time
        for m_name in running:
            running[m_name] = [r for r in running[m_name] if r["end"] > current_time]

        ready_jobs = [j for j in pending if float(j.get("submitted_at", 0.0)) <= current_time]

        if ready_jobs:
            if policy == "fifo":
                ready_jobs.sort(key=lambda j: float(j.get("submitted_at", 0.0)))
                for job in list(ready_jobs):
                    j_cpu = float(job["cpu"])
                    j_mem = float(job["mem"])
                    for m in machs:
                        used_cpu = sum(r["cpu"] for r in running[m["name"]])
                        used_mem = sum(r["mem"] for r in running[m["name"]])
                        if (used_cpu + j_cpu <= float(m["cpu"])) and (used_mem + j_mem <= float(m["mem"])):
                            start = current_time
                            end = start + float(job["duration_s"])
                            running[m["name"]].append({"end": end, "cpu": j_cpu, "mem": j_mem, "job_id": job["id"]})
                            schedule.append(ScheduledJob(str(job["id"]), str(m["name"]), start, end))
                            pending.remove(job)
                            ready_jobs.remove(job)
                            break

            elif policy == "fair_share":
                tenant_usage: Dict[str, float] = {}
                for m_name, tasks in running.items():
                    for t in tasks:
                        job_t = next((str(j.get("tenant", "")) for j in jobs if str(j["id"]) == t["job_id"]), "")
                        tenant_usage[job_t] = tenant_usage.get(job_t, 0.0) + t["cpu"] + t["mem"]

                ready_jobs.sort(key=lambda j: (tenant_usage.get(str(j.get("tenant", "")), 0.0), float(j.get("submitted_at", 0.0))))

                for job in list(ready_jobs):
                    j_cpu = float(job["cpu"])
                    j_mem = float(job["mem"])
                    eligible = []
                    for m in machs:
                        used_cpu = sum(r["cpu"] for r in running[m["name"]])
                        used_mem = sum(r["mem"] for r in running[m["name"]])
                        if (used_cpu + j_cpu <= float(m["cpu"])) and (used_mem + j_mem <= float(m["mem"])):
                            eligible.append((used_cpu + used_mem, m))

                    if eligible:
                        eligible.sort(key=lambda x: x[0])
                        chosen_m = eligible[0][1]
                        start = current_time
                        end = start + float(job["duration_s"])
                        running[chosen_m["name"]].append({"end": end, "cpu": j_cpu, "mem": j_mem, "job_id": job["id"]})
                        schedule.append(ScheduledJob(str(job["id"]), str(chosen_m["name"]), start, end))
                        pending.remove(job)
                        ready_jobs.remove(job)
                        t_name = str(job.get("tenant", ""))
                        tenant_usage[t_name] = tenant_usage.get(t_name, 0.0) + j_cpu + j_mem

            elif policy == "bin_packing":
                ready_jobs.sort(key=lambda j: (float(j["cpu"]) + float(j["mem"]), float(j["duration_s"])), reverse=True)

                for job in list(ready_jobs):
                    j_cpu = float(job["cpu"])
                    j_mem = float(job["mem"])
                    eligible = []
                    for m in machs:
                        used_cpu = sum(r["cpu"] for r in running[m["name"]])
                        used_mem = sum(r["mem"] for r in running[m["name"]])
                        if (used_cpu + j_cpu <= float(m["cpu"])) and (used_mem + j_mem <= float(m["mem"])):
                            rem = (float(m["cpu"]) - (used_cpu + j_cpu)) + (float(m["mem"]) - (used_mem + j_mem))
                            eligible.append((rem, m))

                    if eligible:
                        eligible.sort(key=lambda x: x[0])
                        chosen_m = eligible[0][1]
                        start = current_time
                        end = start + float(job["duration_s"])
                        running[chosen_m["name"]].append({"end": end, "cpu": j_cpu, "mem": j_mem, "job_id": job["id"]})
                        schedule.append(ScheduledJob(str(job["id"]), str(chosen_m["name"]), start, end))
                        pending.remove(job)
                        ready_jobs.remove(job)

        next_times: List[float] = []
        for tasks in running.values():
            for t in tasks:
                if t["end"] > current_time:
                    next_times.append(t["end"])
        for p in pending:
            p_sub = float(p.get("submitted_at", 0.0))
            if p_sub > current_time:
                next_times.append(p_sub)

        if not next_times:
            break
        current_time = min(next_times)

    metrics = calculate_metrics(schedule, jobs, machs)
    return SimulationResult(schedule, metrics)


def fifo(jobs: List[Dict[str, Any]], machines: List[Dict[str, Any]]) -> SimulationResult:
    """FIFO scheduling: jobs scheduled in arrival order on first available machine."""
    return _run_engine(jobs, machines, "fifo")


def fair_share(jobs: List[Dict[str, Any]], machines: List[Dict[str, Any]]) -> SimulationResult:
    """Fair Share scheduling: balances resources across tenants and spreads load."""
    return _run_engine(jobs, machines, "fair_share")


def bin_packing(jobs: List[Dict[str, Any]], machines: List[Dict[str, Any]]) -> SimulationResult:
    """Bin Packing scheduling: packs larger jobs tightly onto most loaded machines."""
    return _run_engine(jobs, machines, "bin_packing")
