"""Z-score anomaly detection, 2s metrics persistence, incident replay, experiments, and public status (P38)."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import threading
import time
from typing import Any, Optional

ANOMALY_METRICS = (
    ("rps", "Gateway RPS", "rps", 2.0),
    ("p95_ms", "p95 Latency", "ms", 5.0),
    ("p99_ms", "p99 Latency", "ms", 10.0),
    ("error_rate", "Error Rate", "ratio", 0.005),
    ("cpu_percent", "API CPU", "%", 2.0),
)


def parse_timestamp(raw: Any) -> Optional[float]:
    """Parse numeric epoch or ISO-8601 timestamp string into epoch float."""
    if raw is None or raw == "":
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    s = str(raw).strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def detect_anomalies(
    points: list[dict[str, Any]],
    *,
    z_threshold: float = 2.5,
    min_samples: int = 8,
) -> list[dict[str, Any]]:
    """Detect z-score anomalies across recent metric series."""
    if len(points) < min_samples:
        return []

    ordered = sorted(points, key=lambda p: float(p.get("timestamp", 0.0) or 0.0))
    baseline = ordered[:-3] if len(ordered) > 10 else ordered[:-1]
    recent = ordered[-3:] if len(ordered) > 10 else [ordered[-1]]
    if len(baseline) < 5:
        return []

    detected: list[dict[str, Any]] = []
    for key, label, unit, min_delta in ANOMALY_METRICS:
        base_vals = [float(p.get(key, 0.0) or 0.0) for p in baseline]
        mean = sum(base_vals) / len(base_vals)
        var = sum((v - mean) ** 2 for v in base_vals) / max(1, len(base_vals))
        std = math.sqrt(var)

        peak_pt = max(recent, key=lambda p: abs(float(p.get(key, 0.0) or 0.0) - mean))
        val = float(peak_pt.get(key, 0.0) or 0.0)
        delta = val - mean
        if abs(delta) < min_delta:
            continue
        effective_std = max(std, min_delta * 0.25)
        z = delta / effective_std
        if abs(z) < z_threshold:
            continue

        ts = float(peak_pt.get("timestamp", time.time()) or time.time())
        bucket = int(ts // 30) * 30
        anom_id = f"anom-{key}-{bucket}"
        change_pct = round((delta / mean) * 100.0, 1) if abs(mean) > 1e-6 else round(delta * 100.0, 1)
        confidence = round(min(99.9, 55.0 + abs(z) * 12.0), 1)
        severity = "critical" if abs(z) >= 4.0 else "warning"
        detected.append({
            "id": anom_id,
            "metric": key,
            "label": label,
            "unit": unit,
            "value": round(val, 3),
            "baseline_mean": round(mean, 3),
            "baseline_std": round(std, 3),
            "z_score": round(z, 2),
            "change_pct": change_pct,
            "confidence": confidence,
            "severity": severity,
            "source": "metrics_collector",
            "status": "open",
            "detected_at": peak_pt.get("time") or datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(),
            "timestamp": ts,
            "message": f"{label} deviated {z:+.2f}σ ({val:.2f}{unit} vs baseline {mean:.2f}{unit})",
        })
    return detected


class AnomalyManager:
    """Tracks z-score anomalies and operator acknowledge/dismiss states."""

    def __init__(self, max_items: int = 100) -> None:
        self._lock = threading.Lock()
        self._items: dict[str, dict[str, Any]] = {}
        self._max_items = max_items

    def evaluate(self, points: list[dict[str, Any]]) -> list[dict[str, Any]]:
        fresh = detect_anomalies(points)
        with self._lock:
            for item in fresh:
                aid = item["id"]
                existing = self._items.get(aid)
                if existing is not None:
                    item["status"] = existing["status"]
                self._items[aid] = item
            if len(self._items) > self._max_items:
                ordered = sorted(self._items.values(), key=lambda x: float(x.get("timestamp", 0.0)))
                for old in ordered[: len(self._items) - self._max_items]:
                    self._items.pop(old["id"], None)
            result = sorted(
                self._items.values(),
                key=lambda x: float(x.get("timestamp", 0.0)),
                reverse=True,
            )
            return [dict(x) for x in result]

    def set_status(self, anomaly_id: str, status: str) -> Optional[dict[str, Any]]:
        with self._lock:
            item = self._items.get(anomaly_id)
            if item is None:
                return None
            item["status"] = status
            return dict(item)


class MetricsPersistence:
    """Appends controller metrics snapshots every 2s to /data/metrics.jsonl for replay."""

    def __init__(self, log_path: Optional[str | Path] = None) -> None:
        env_path = os.environ.get("METRICS_LOG_PATH", "/data/metrics.jsonl")
        self.path = Path(log_path or env_path)
        self._lock = threading.Lock()
        self._last_write_ts = 0.0

    def maybe_persist(
        self,
        point: dict[str, Any],
        nodes: dict[str, Any],
        open_incidents_count: int = 0,
        min_interval_s: float = 2.0,
    ) -> bool:
        ts = float(point.get("timestamp") or time.time())
        with self._lock:
            if (ts - self._last_write_ts) < (min_interval_s - 0.05):
                return False
            self._last_write_ts = ts
            record = {
                "ts": point.get("time") or datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(),
                "timestamp": round(ts, 3),
                "rps": float(point.get("rps", 0.0) or 0.0),
                "error_rate": float(point.get("error_rate", 0.0) or 0.0),
                "p50_ms": float(point.get("p50_ms", point.get("p50", 0.0)) or 0.0),
                "p95_ms": float(point.get("p95_ms", point.get("p95", 0.0)) or 0.0),
                "p99_ms": float(point.get("p99_ms", point.get("p99", 0.0)) or 0.0),
                "cpu_percent": float(point.get("cpu_percent", 0.0) or 0.0),
                "healthy_nodes": int(point.get("healthy_nodes", 0) or 0),
                "open_incidents_count": int(open_incidents_count),
                "nodes": {
                    name: str(getattr(n, "state", "unknown"))
                    for name, n in sorted(nodes.items())
                },
            }
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with self.path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(record, separators=(",", ":")) + "\n")
                return True
            except Exception:
                return False

    def read_range(self, from_ts: float, to_ts: float, max_points: int = 2000) -> list[dict[str, Any]]:
        if not self.path.is_file():
            return []
        rows: list[dict[str, Any]] = []
        with self._lock:
            try:
                with self.path.open("r", encoding="utf-8") as fh:
                    for line in fh:
                        raw = line.strip()
                        if not raw:
                            continue
                        try:
                            item = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        ts = float(item.get("timestamp", 0.0) or 0.0)
                        if from_ts <= ts <= to_ts:
                            rows.append(item)
            except Exception:
                return []
        if len(rows) > max_points:
            step = max(1, len(rows) // max_points)
            rows = rows[::step]
        return rows


def load_experiment_results(results_dir: Optional[str | Path] = None) -> dict[str, Any]:
    """Read CSV files from experiments/results for Insights charts."""
    resolved_here = Path(__file__).resolve()
    candidates: list[Optional[Path]] = [
        Path(results_dir) if results_dir else None,
        Path(os.environ.get("EXPERIMENTS_RESULTS_DIR", "")) if os.environ.get("EXPERIMENTS_RESULTS_DIR") else None,
        Path("/app/experiments/results"),
    ]
    if len(resolved_here.parents) > 2:
        candidates.append(resolved_here.parents[2] / "experiments" / "results")
    if len(resolved_here.parents) > 1:
        candidates.append(resolved_here.parents[1] / "experiments" / "results")
    target_dir = next((p for p in candidates if p is not None and p.is_dir()), None)
    if target_dir is None:
        return {"files": [], "count": 0}

    files_out: list[dict[str, Any]] = []
    for csv_path in sorted(target_dir.glob("*.csv")):
        try:
            with csv_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                columns = list(reader.fieldnames or [])
                rows = [dict(r) for r in reader]
        except Exception:
            continue

        summary: dict[str, Any] = {}
        if "mode" in columns and "p95_ms" in columns:
            by_mode: dict[str, list[float]] = {}
            for r in rows:
                m = str(r.get("mode") or "")
                try:
                    by_mode.setdefault(m, []).append(float(r.get("p95_ms", 0) or 0))
                except ValueError:
                    pass
            summary = {
                m: {
                    "samples": len(vals),
                    "peak_p95_ms": round(max(vals), 2) if vals else 0.0,
                    "avg_p95_ms": round(sum(vals) / len(vals), 2) if vals else 0.0,
                }
                for m, vals in by_mode.items()
            }

        files_out.append({
            "name": csv_path.name,
            "columns": columns,
            "row_count": len(rows),
            "rows": rows[:400],
            "summary": summary,
        })
    return {"files": files_out, "count": len(files_out)}


def build_public_status(
    *,
    overview: dict[str, Any],
    sla_snapshot: dict[str, Any],
    history: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble sanitized public-safe status payload for GET /api/public/status."""
    by_role = overview.get("nodes_by_role") or {}
    workloads = overview.get("workloads") or {}
    cache_node = overview.get("cache_node") or {}
    total_nodes = int(overview.get("total_nodes", 0) or 0)
    healthy_nodes = int(overview.get("healthy_nodes", 0) or 0)
    sla_status = str(sla_snapshot.get("status", overview.get("sla_status", "ok"))).lower()
    crit_count = int(overview.get("critical_incidents_count", 0) or 0)

    overall = (
        "major_outage" if (total_nodes > 0 and healthy_nodes == 0)
        else ("degraded" if crit_count > 0 or sla_status == "violated" or healthy_nodes < total_nodes else "operational")
    )

    def _comp(label: str, healthy: int, total: int) -> dict[str, Any]:
        st = "outage" if (total > 0 and healthy == 0) else ("degraded" if healthy < total else "operational")
        return {"name": label, "healthy": healthy, "total": total, "status": st}

    api_r = by_role.get("api", {})
    st_r = by_role.get("storage", {})
    ch_r = by_role.get("chunk", {})
    wk_r = by_role.get("worker", {})
    cache_ok = 1 if cache_node.get("state") == "healthy" else 0
    cache_tot = 1 if cache_node else 0

    components = [
        _comp("API Service Cluster", int(api_r.get("healthy", 0)), int(api_r.get("total", 0))),
        _comp("Replicated KV Storage", int(st_r.get("healthy", 0)), int(st_r.get("total", 0))),
        _comp("Sentinel File System", int(ch_r.get("healthy", 0)), int(ch_r.get("total", 0))),
        _comp("Batch Compute Workers", int(wk_r.get("healthy", 0)), int(wk_r.get("total", 0))),
        _comp("Hosted Applications", int(workloads.get("apps_healthy", 0)), int(workloads.get("apps_count", 0))),
    ]
    if cache_tot:
        components.append(_comp("Redis Cache Tier", cache_ok, cache_tot))

    zones = [
        {
            "zone": z.get("zone"),
            "status": z.get("status"),
            "healthy": z.get("healthy"),
            "total": z.get("total"),
            "avg_latency_ms": z.get("avg_latency_ms"),
        }
        for z in (overview.get("zones") or [])
    ]

    incidents = [
        {
            "id": inc.get("id"),
            "type": inc.get("type"),
            "severity": inc.get("severity"),
            "message": inc.get("message"),
            "ts": inc.get("ts") or inc.get("time"),
        }
        for inc in (overview.get("open_incidents") or [])[:10]
    ]

    sparkline = [
        {
            "time": p.get("time"),
            "rps": float(p.get("rps", 0.0) or 0.0),
            "p95_ms": float(p.get("p95_ms", p.get("p95", 0.0)) or 0.0),
        }
        for p in history[-30:]
    ]

    return {
        "status": overall,
        "updated_at": overview.get("ts") or datetime.now(timezone.utc).isoformat(),
        "uptime_pct": float(overview.get("availability_pct", 100.0)),
        "sla_status": sla_status,
        "p95_ms": float(overview.get("p95_ms", 0.0)),
        "p99_ms": float(overview.get("p99_ms", 0.0)),
        "rps": float(overview.get("rps", 0.0)),
        "total_nodes": total_nodes,
        "healthy_nodes": healthy_nodes,
        "components": components,
        "zones": zones,
        "active_incidents": incidents,
        "sparkline": sparkline,
    }
