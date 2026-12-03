"""SLA incident extraction and JSON / Markdown report builders (P26)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

CAUSE_ACTIONS = {"drop", "delay", "cpu_stress", "kill_api", "partition_storage"}


def event_epoch(evt: Dict[str, Any]) -> float:
    """Return numeric epoch timestamp for an event, preferring simulated evaluated_at."""
    data = evt.get("data") or {}
    if isinstance(data.get("evaluated_at"), (int, float)):
        return float(data["evaluated_at"])
    ts_str = evt.get("ts") or evt.get("time")
    if isinstance(ts_str, str):
        try:
            return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()
        except ValueError:
            pass
    return 0.0


def detect_cause_mttd(events: List[Dict[str, Any]], now: float) -> Optional[float]:
    """Return seconds elapsed since the most recent active chaos/failure trigger."""
    ended_ids = {
        (e.get("data") or {}).get("fault_id")
        for e in events
        if e.get("type") == "chaos_ended" and (now - event_epoch(e)) > 5.0
    }
    candidates: List[float] = []
    for evt in events:
        t_evt = event_epoch(evt)
        if not (now - 120.0 <= t_evt <= now):
            continue
        etype = evt.get("type")
        data = evt.get("data") or {}
        if etype == "chaos_started" and data.get("action") in CAUSE_ACTIONS and data.get("fault_id") not in ended_ids:
            candidates.append(t_evt)
        elif etype in ("node_suspect", "node_failed"):
            candidates.append(t_evt)
    return round(max(0.0, now - max(candidates)), 2) if candidates else None


def build_incidents(
    events: List[Dict[str, Any]], now: float
) -> Tuple[List[Dict[str, Any]], float, float]:
    """Extract SLA and node-failure incidents from event history and compute MTTD/MTTR."""
    ordered = sorted(events, key=event_epoch)
    incidents: List[Dict[str, Any]] = []
    open_sla: Dict[str, Tuple[Dict[str, Any], float]] = {}
    open_node: Dict[str, Tuple[Dict[str, Any], float]] = {}
    last_suspect: Dict[str, float] = {}

    for idx, evt in enumerate(ordered):
        etype = evt.get("type")
        t_evt = event_epoch(evt)
        data = evt.get("data") or {}
        if etype == "sla_violation":
            slo = str(data.get("slo") or "availability")
            if slo not in open_sla:
                mttd = data.get("mttd_s")
                if mttd is None:
                    mttd = detect_cause_mttd(ordered[:idx], t_evt)
                inc = {
                    "id": evt.get("id"),
                    "type": "sla_violation",
                    "slo": slo,
                    "node": evt.get("node"),
                    "severity": evt.get("severity", "critical"),
                    "started_at": evt.get("ts"),
                    "ended_at": None,
                    "status": "ongoing",
                    "duration_s": 0.0,
                    "mttd_s": mttd,
                    "mttr_s": None,
                    "message": evt.get("message", ""),
                }
                incidents.append(inc)
                open_sla[slo] = (inc, t_evt)
        elif etype == "sla_recovered":
            slo = str(data.get("slo") or "availability")
            if slo in open_sla:
                inc, t_start = open_sla.pop(slo)
                dur = round(max(0.0, t_evt - t_start), 2)
                inc.update({"ended_at": evt.get("ts"), "status": "resolved", "duration_s": dur, "mttr_s": dur})
        elif etype == "node_suspect" and evt.get("node"):
            last_suspect[str(evt["node"])] = t_evt
        elif etype == "node_failed" and evt.get("node"):
            node = str(evt["node"])
            if node not in open_node:
                t_sus = last_suspect.get(node)
                mttd = round(max(0.0, t_evt - t_sus), 2) if t_sus is not None else None
                inc = {
                    "id": evt.get("id"),
                    "type": "node_failed",
                    "slo": None,
                    "node": node,
                    "severity": evt.get("severity", "critical"),
                    "started_at": evt.get("ts"),
                    "ended_at": None,
                    "status": "ongoing",
                    "duration_s": 0.0,
                    "mttd_s": mttd,
                    "mttr_s": None,
                    "message": evt.get("message", ""),
                }
                incidents.append(inc)
                open_node[node] = (inc, t_evt)
        elif etype in ("node_replaced", "node_healthy") and evt.get("node"):
            node = str(evt["node"])
            if node in open_node:
                inc, t_start = open_node.pop(node)
                raw_mttr = data.get("mttr_s")
                dur = round(float(raw_mttr), 2) if raw_mttr is not None else round(max(0.0, t_evt - t_start), 2)
                inc.update({"ended_at": evt.get("ts"), "status": "resolved", "duration_s": dur, "mttr_s": dur})
                if data.get("mttd_s") is not None:
                    inc["mttd_s"] = round(float(data["mttd_s"]), 2)

    for inc, t_start in list(open_sla.values()) + list(open_node.values()):
        inc["duration_s"] = round(max(0.0, now - t_start), 2)

    mttds = [float(i["mttd_s"]) for i in incidents if i.get("mttd_s") is not None]
    mttrs = [float(i["mttr_s"]) for i in incidents if i.get("mttr_s") is not None]
    return (
        incidents,
        round(sum(mttds) / len(mttds), 2) if mttds else 0.0,
        round(sum(mttrs) / len(mttrs), 2) if mttrs else 0.0,
    )


def build_report(snap: Dict[str, Any], events: List[Dict[str, Any]], now: float) -> Dict[str, Any]:
    """Assemble structured JSON SLA report from evaluated snapshot and event history."""
    incidents, avg_mttd, avg_mttr = build_incidents(events, now)
    slos = snap["slos"]
    uptime = slos["availability"]["current"]
    return {
        "generated_at": snap["updated_at"],
        "status": snap["status"],
        "window_s": snap["window_s"],
        "uptime": uptime,
        "uptime_pct": uptime,
        "total_requests": snap["total_requests"],
        "total_failures": snap["total_failures"],
        "budget_used_pct": slos["availability"]["budget_used_pct"],
        "budget_used": {k: v["budget_used_pct"] for k, v in slos.items()},
        "violation_minutes": snap["violation_minutes"],
        "penalty": snap["penalty"],
        "penalty_per_violation_minute": snap["penalty_per_violation_minute"],
        "incidents_count": len(incidents),
        "incidents": incidents,
        "avg_mttd_s": avg_mttd,
        "avg_mttr_s": avg_mttr,
        "slos": slos,
    }


def render_report_markdown(report: Dict[str, Any]) -> str:
    """Render structured SLA report dict into Markdown for GET /api/sla/report.md."""
    lines = [
        "# Sentinel Cloud SLA Report",
        "",
        f"- **Generated:** {report['generated_at']}",
        f"- **Overall Status:** {report['status'].upper()}",
        f"- **Rolling Window:** {report['window_s']}s",
        f"- **Uptime:** {report['uptime_pct']}% ({report['total_failures']} failures / {report['total_requests']} requests)",
        f"- **Budget Used (Availability):** {report['budget_used_pct']}%",
        f"- **Violation Minutes:** {report['violation_minutes']}",
        f"- **Simulated Penalty:** ${report['penalty']:.2f} (${report['penalty_per_violation_minute']}/min)",
        f"- **Average MTTD / MTTR:** {report['avg_mttd_s']}s / {report['avg_mttr_s']}s",
        "",
        "## SLO Breakdown",
        "",
        "| SLO | Current | Target | Budget Remaining | Budget Used | Burn Rate | Status |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for name, s in report["slos"].items():
        lines.append(
            f"| {name} | {s['current']}{s['unit']} | {s['target']}{s['unit']} | "
            f"{s['budget_remaining_pct']}% | {s['budget_used_pct']}% | {s['burn_rate']}x | {s['status']} |"
        )
    lines.extend(["", f"## Incidents ({report['incidents_count']})", ""])
    if not report["incidents"]:
        lines.append("No incidents recorded.")
    else:
        lines.extend([
            "| Type | Target | Status | Duration (s) | MTTD (s) | MTTR (s) | Message |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ])
        for inc in report["incidents"]:
            target = inc.get("slo") or inc.get("node") or "-"
            mttd = inc.get("mttd_s") if inc.get("mttd_s") is not None else "-"
            mttr = inc.get("mttr_s") if inc.get("mttr_s") is not None else "-"
            lines.append(
                f"| {inc['type']} | {target} | {inc['status']} | {inc['duration_s']} | "
                f"{mttd} | {mttr} | {inc.get('message', '')} |"
            )
    return "\n".join(lines) + "\n"
