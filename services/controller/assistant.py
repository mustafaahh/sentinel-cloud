"""Rule-based AI command companion explanation engine for Sentinel Cloud (P34)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

ASSISTANT_TOPICS = ("status", "changes", "next", "recovery")


def _prov_metric(name: str, value: Any) -> Dict[str, Any]:
    return {"kind": "metric", "name": name, "value": value}


def _prov_event(evt: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "kind": "event",
        "id": str(evt.get("id") or ""),
        "type": str(evt.get("type") or ""),
        "severity": str(evt.get("severity") or "info"),
        "node": evt.get("node"),
        "ts": evt.get("ts") or evt.get("time"),
    }


def _explain_status(
    overview: Dict[str, Any],
    events: List[Dict[str, Any]],
) -> Dict[str, Any]:
    total = int(overview.get("total_nodes", 0))
    healthy = int(overview.get("healthy_nodes", 0))
    avail = float(overview.get("availability_pct", 100.0))
    p95 = float(overview.get("p95_ms", 0.0))
    cpu = float(overview.get("cpu_percent", 0.0))
    rps = float(overview.get("rps", 0.0))
    incidents = overview.get("open_incidents") or []
    faults = overview.get("active_faults") or []
    workloads = overview.get("workloads") or {}

    unhealthy = max(0, total - healthy)
    if unhealthy == 0 and not incidents and not faults:
        lead = f"All {healthy}/{total} managed nodes are healthy and no incidents or chaos faults are active."
    else:
        lead = (
            f"{healthy}/{total} managed nodes are healthy ({unhealthy} degraded), "
            f"with {len(incidents)} open incident(s) and {len(faults)} active chaos fault(s)."
        )

    text = (
        f"{lead} Rolling availability is {avail:.2f}% (SLA: {overview.get('sla_status', 'ok')}), "
        f"throughput is {rps:.1f} rps at {p95:.1f} ms p95 latency and {cpu:.1f}% average API CPU. "
        f"Active workloads: {workloads.get('apps_count', 0)} hosted app(s) and "
        f"{workloads.get('batch_running', 0)} running batch job(s)."
    )

    ref_events = (incidents[:4] if incidents else list(reversed(events[-3:])))
    event_ids = [str(e.get("id")) for e in ref_events if e.get("id")]
    metrics = ["healthy_nodes", "total_nodes", "availability_pct", "rps", "p95_ms", "cpu_percent"]
    provenance = [_prov_metric(m, overview.get(m)) for m in metrics] + [
        _prov_event(e) for e in ref_events if e.get("id")
    ]
    return {
        "topic": "status",
        "title": "Cluster Status Summary",
        "text": text,
        "event_ids": event_ids,
        "metric_names": metrics,
        "provenance": provenance,
        "approval": None,
    }


def _explain_changes(
    overview: Dict[str, Any],
    events: List[Dict[str, Any]],
    history: List[Dict[str, Any]],
) -> Dict[str, Any]:
    recent = list(reversed(events[-6:]))
    event_ids = [str(e.get("id")) for e in recent if e.get("id")]

    if recent:
        highlights = "; ".join(
            f"{e.get('type')} ({e.get('node') or 'cluster'}): {e.get('message')}"
            for e in recent[:3]
        )
        evt_text = f"Latest {len(recent)} recorded event(s): {highlights}."
    else:
        evt_text = "No recent control-plane events have been recorded yet."

    metrics = ["rps", "p95_ms", "cpu_percent", "error_rate"]
    if len(history) >= 2:
        first, last = history[0], history[-1]
        d_rps = round(float(last.get("rps", 0.0)) - float(first.get("rps", 0.0)), 1)
        d_p95 = round(float(last.get("p95_ms", 0.0)) - float(first.get("p95_ms", 0.0)), 1)
        d_cpu = round(float(last.get("cpu_percent", 0.0)) - float(first.get("cpu_percent", 0.0)), 1)
        trend_text = (
            f" Over the recent window, RPS shifted by {d_rps:+.1f}, p95 latency by {d_p95:+.1f} ms, "
            f"and API CPU by {d_cpu:+.1f}%."
        )
    else:
        trend_text = " Metric history is still accumulating."

    provenance = [_prov_metric(m, overview.get(m)) for m in metrics] + [
        _prov_event(e) for e in recent if e.get("id")
    ]
    return {
        "topic": "changes",
        "title": "Recent Platform Changes",
        "text": evt_text + trend_text,
        "event_ids": event_ids,
        "metric_names": metrics,
        "provenance": provenance,
        "approval": None,
    }


def _explain_next(
    overview: Dict[str, Any],
    events: List[Dict[str, Any]],
    partition_state: Dict[str, Any],
) -> Dict[str, Any]:
    faults = overview.get("active_faults") or []
    incidents = overview.get("open_incidents") or []
    total = int(overview.get("total_nodes", 0))
    healthy = int(overview.get("healthy_nodes", 0))
    cpu = float(overview.get("cpu_percent", 0.0))
    p95 = float(overview.get("p95_ms", 0.0))
    sla_status = str(overview.get("sla_status", "ok"))

    recommendations: List[str] = []
    if faults:
        names = ", ".join(str(f.get("action", "fault")) for f in faults)
        recommendations.append(
            f"Active chaos fault(s) detected ({names}). Inspect impact or switch to the Recovery topic to approve recover_all."
        )
    if partition_state.get("active"):
        recommendations.append(
            "A storage network partition is active. Verify consistency mode in Storage Lab or run heal_partition / recover_all."
        )
    if healthy < total:
        recommendations.append(
            f"{total - healthy} node(s) are not healthy; monitor controller self-healing replacement events."
        )
    if sla_status != "ok" or p95 > 250.0:
        recommendations.append(
            f"Latency or SLA is elevated (SLA={sla_status}, p95={p95:.1f} ms). Review recent incidents and API replica headroom."
        )
    if cpu > 75.0:
        recommendations.append(
            f"Average API CPU is {cpu:.1f}% (>75%). Check Autoscaler status and predictive scaling forecast."
        )
    if not recommendations:
        recommendations.append(
            "Platform health is nominal across all zones. You can inspect workload capacity or test resilience via Attack Arena or Chaos controls."
        )

    ref_events = incidents[:4] if incidents else list(reversed(events[-3:]))
    event_ids = [str(e.get("id")) for e in ref_events if e.get("id")]
    metrics = ["cpu_percent", "p95_ms", "availability_pct", "healthy_nodes", "open_incidents_count"]
    provenance = [_prov_metric(m, overview.get(m)) for m in metrics] + [
        _prov_event(e) for e in ref_events if e.get("id")
    ]
    return {
        "topic": "next",
        "title": "Recommended Next Actions",
        "text": " ".join(recommendations),
        "event_ids": event_ids,
        "metric_names": metrics,
        "provenance": provenance,
        "approval": None,
    }


def _explain_recovery(
    overview: Dict[str, Any],
    events: List[Dict[str, Any]],
    partition_state: Dict[str, Any],
) -> Dict[str, Any]:
    faults = overview.get("active_faults") or []
    incidents = overview.get("open_incidents") or []
    fault_names = [str(f.get("action", "fault")) for f in faults]
    has_part = bool(partition_state.get("active"))

    if faults or has_part:
        target = ", ".join(fault_names) if fault_names else "active storage partition"
        scope = (
            f"Clears {len(faults)} active chaos fault(s) ({target}), resets API delay/drop/CPU stress, "
            "stops traffic spike and noisy-neighbor loads, and heals any active storage partition."
        )
        text = (
            f"Recovery is ready for operator approval. Running recover_all will remediate: {target}. "
            "Approve below to restore baseline routing and emit chaos_ended."
        )
    else:
        target = "All API nodes, storage partitions, and active chaos timers"
        scope = (
            "Ensures zero injected API delay/drop/CPU stress, clears any lingering load spikes or noisy-neighbor containers, "
            "and restores normal storage peer connectivity."
        )
        text = (
            "No active chaos faults are currently registered, though an operator or admin can still run a "
            "non-destructive recover_all sweep if degraded telemetry persists."
        )

    ref_events = incidents[:4] if incidents else list(reversed(events[-3:]))
    event_ids = [str(e.get("id")) for e in ref_events if e.get("id")]
    metrics = ["active_faults_count", "error_rate", "p95_ms", "availability_pct"]
    provenance = [_prov_metric(m, overview.get(m)) for m in metrics] + [
        _prov_event(e) for e in ref_events if e.get("id")
    ]
    return {
        "topic": "recovery",
        "title": "Recovery Plan & Approval",
        "text": text,
        "event_ids": event_ids,
        "metric_names": metrics,
        "provenance": provenance,
        "approval": {
            "action": "recover_all",
            "method": "POST",
            "endpoint": "/api/chaos/recover_all",
            "target": target,
            "scope": scope,
            "rollback_note": "Non-destructive: clears injected faults without restarting healthy containers. Faults can be re-triggered anytime.",
            "active_faults_count": len(faults),
            "requires_role": ["operator", "admin"],
        },
    }


def explain_topic(
    topic: str,
    *,
    overview: Dict[str, Any],
    events: List[Dict[str, Any]],
    history: List[Dict[str, Any]],
    partition_state: Optional[Dict[str, Any]] = None,
    question: Optional[str] = None,
) -> Dict[str, Any]:
    """Produce deterministic, rule-based explanation with provenance and optional recovery approval."""
    clean_topic = str(topic or "status").strip().lower()
    if clean_topic not in ASSISTANT_TOPICS:
        raise ValueError(f"Unsupported assistant topic '{topic}'. Expected one of: {', '.join(ASSISTANT_TOPICS)}")

    part = partition_state or {}
    if clean_topic == "status":
        res = _explain_status(overview, events)
    elif clean_topic == "changes":
        res = _explain_changes(overview, events, history)
    elif clean_topic == "next":
        res = _explain_next(overview, events, part)
    else:
        res = _explain_recovery(overview, events, part)

    res["generated_at"] = datetime.now(timezone.utc).isoformat()
    if question:
        res["question"] = str(question).strip()[:200]
    return res
