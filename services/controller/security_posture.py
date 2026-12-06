"""Security posture aggregation, runtime defence switches, and controlled attack simulator (P38)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Optional

import httpx

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_security_config, get_tenants_config  # noqa: E402


class RuntimeSecurityConfig:
    """Thread-safe runtime security defence toggles, tenant rate limits, and isolation."""

    def __init__(self, config_path: Optional[str | Path] = None) -> None:
        self._lock = threading.Lock()
        try:
            sec = get_security_config(config_path)
            base_rates = dict(sec.get("rate_limit_per_s") or {"gold": 50.0, "silver": 20.0, "bronze": 5.0})
            jwt_enabled = bool(sec.get("enabled", True))
        except Exception:
            base_rates = {"gold": 50.0, "silver": 20.0, "bronze": 5.0}
            jwt_enabled = True

        self._default_rates = dict(base_rates)
        self.jwt_auth_enabled = jwt_enabled
        self.login_lockout_enabled = True
        self.rate_limiting_enabled = True
        self.input_validation_enabled = True
        self.rate_limit_per_s = dict(base_rates)
        self.isolated_tenants: set[str] = set()
        self.lockdown_active = False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "defences": {
                    "jwt_auth": self.jwt_auth_enabled,
                    "login_lockout": self.login_lockout_enabled,
                    "rate_limiting": self.rate_limiting_enabled,
                    "input_validation": self.input_validation_enabled,
                },
                "login_lockout_enabled": self.login_lockout_enabled,
                "rate_limiting_enabled": self.rate_limiting_enabled,
                "input_validation_enabled": self.input_validation_enabled,
                "rate_limit_per_s": dict(self.rate_limit_per_s),
                "isolated_tenants": sorted(self.isolated_tenants),
                "lockdown_active": self.lockdown_active,
            }

    def update(self, data: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            if "login_lockout" in data and data["login_lockout"] is not None:
                self.login_lockout_enabled = bool(data["login_lockout"])
            if "login_lockout_enabled" in data and data["login_lockout_enabled"] is not None:
                self.login_lockout_enabled = bool(data["login_lockout_enabled"])
            if "rate_limiting" in data and data["rate_limiting"] is not None:
                self.rate_limiting_enabled = bool(data["rate_limiting"])
            if "rate_limiting_enabled" in data and data["rate_limiting_enabled"] is not None:
                self.rate_limiting_enabled = bool(data["rate_limiting_enabled"])
            if "input_validation" in data and data["input_validation"] is not None:
                self.input_validation_enabled = bool(data["input_validation"])
            if "input_validation_enabled" in data and data["input_validation_enabled"] is not None:
                self.input_validation_enabled = bool(data["input_validation_enabled"])
            if isinstance(data.get("rate_limit_per_s"), dict):
                for k, v in data["rate_limit_per_s"].items():
                    try:
                        self.rate_limit_per_s[str(k)] = max(0.1, float(v))
                    except (TypeError, ValueError):
                        pass
            if isinstance(data.get("isolated_tenants"), list):
                self.isolated_tenants = {str(t).strip() for t in data["isolated_tenants"] if str(t).strip()}
        return self.snapshot()

    def apply_lockdown(self, active: bool = True) -> dict[str, Any]:
        with self._lock:
            self.lockdown_active = active
            if active:
                self.rate_limit_per_s = {
                    t: max(1.0, round(val * 0.25, 1))
                    for t, val in self._default_rates.items()
                }
            else:
                self.rate_limit_per_s = dict(self._default_rates)
        return self.snapshot()

    def toggle_tenant_isolation(self, tenant: str, isolate: Optional[bool] = None) -> dict[str, Any]:
        t = tenant.strip().lower()
        with self._lock:
            should_isolate = (t not in self.isolated_tenants) if isolate is None else bool(isolate)
            if should_isolate:
                self.isolated_tenants.add(t)
            else:
                self.isolated_tenants.discard(t)
        return self.snapshot()


def _parse_iso(ts: Any) -> float:
    if isinstance(ts, (int, float)):
        return float(ts)
    if not isinstance(ts, str) or not ts.strip():
        return 0.0
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def build_security_posture(
    *,
    security_summary: dict[str, Any],
    failed_login_stats: dict[str, Any],
    session_summary: dict[str, Any],
    runtime_config: dict[str, Any],
    events: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble GET /api/security/posture without inventing MFA or fake stats."""
    lockouts = list(security_summary.get("lockouts") or [])
    counts_by_type = dict(security_summary.get("counts_by_type") or {})
    total_blocked = int(security_summary.get("total_blocked", 0))
    failed_logins = int(failed_login_stats.get("total_failed_logins", 0))
    active_admin_sessions = int(session_summary.get("active_admin_sessions", 0))
    total_active_sessions = int(session_summary.get("total_active_sessions", 0))
    defences = dict(runtime_config.get("defences") or {})

    # Derive last 20 real findings from blocked attack events & security/critical events
    findings: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for evt in reversed(events):
        etype = str(evt.get("type") or "")
        sev = str(evt.get("severity") or "info").lower()
        if etype in ("attack_blocked", "oom_killed", "sla_violation") or (
            sev in ("warning", "critical") and etype.startswith(("security", "auth", "lockout"))
        ):
            eid = str(evt.get("id") or f"find-{len(findings)}")
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
            data = evt.get("data") if isinstance(evt.get("data"), dict) else {}
            findings.append({
                "id": eid,
                "title": etype.replace("_", " ").title(),
                "attack_type": data.get("type") or etype,
                "severity": sev,
                "source": data.get("source") or evt.get("node") or "controller",
                "status": "blocked" if etype == "attack_blocked" else "open",
                "ts": evt.get("ts") or evt.get("time") or "",
                "message": evt.get("message") or "",
                "data": data,
            })
            if len(findings) >= 20:
                break

    # Signals over the last hour from real events
    now = time.time()
    signals_1h = sum(
        1
        for evt in events
        if evt.get("type") == "attack_blocked" and (now - _parse_iso(evt.get("ts") or evt.get("time"))) <= 3600.0
    )

    # Honest posture score based strictly on real defence state and active lockouts
    disabled_defences = sum(1 for v in defences.values() if not bool(v))
    score = 100 - (disabled_defences * 15) - min(20, len(lockouts) * 4)
    score = max(0, min(100, score))
    threat_level = (
        "ELEVATED" if score < 70 or len(lockouts) > 0
        else ("GUARDED" if total_blocked > 0 or failed_logins > 0 else "NOMINAL")
    )

    return {
        "score": score,
        "threat_level": threat_level,
        "signals_per_hour": signals_1h,
        "failed_logins": failed_logins,
        "failed_logins_1h": int(failed_login_stats.get("failed_logins_1h", 0)),
        "lockouts": lockouts,
        "active_lockouts_count": len(lockouts),
        "blocked_requests_by_type": counts_by_type,
        "total_blocked": total_blocked,
        "active_admin_sessions": active_admin_sessions,
        "total_active_sessions": total_active_sessions,
        "sessions": session_summary.get("sessions", []),
        "token_generation": session_summary.get("token_generation", 1),
        "defences": defences,
        "rate_limit_per_s": runtime_config.get("rate_limit_per_s", {}),
        "isolated_tenants": runtime_config.get("isolated_tenants", []),
        "lockdown_active": bool(runtime_config.get("lockdown_active", False)),
        "last_20_findings": findings,
    }


def build_tenants_overview(
    *,
    security_summary: dict[str, Any],
    sla_snapshot: dict[str, Any],
    runtime_config: dict[str, Any],
) -> dict[str, Any]:
    """Assemble configured tenant tiers with live rate limits and block telemetry."""
    cfg_tenants = get_tenants_config()
    rates = runtime_config.get("rate_limit_per_s") or {}
    isolated = set(runtime_config.get("isolated_tenants") or [])
    events = list(security_summary.get("last_blocked_events") or [])
    sla_status = str(sla_snapshot.get("status", "ok")).lower()
    avail = float((sla_snapshot.get("slos") or {}).get("availability", {}).get("current", 100.0))

    plan_meta = {
        "gold": ("Gold Tier", "ENTERPRISE", "SN-G001"),
        "silver": ("Silver Tier", "BUSINESS", "SN-S002"),
        "bronze": ("Bronze Tier", "STARTER", "SN-B003"),
    }
    tenants = []
    for t_key, info in cfg_tenants.items():
        name, plan, tid = plan_meta.get(t_key, (t_key.title(), "STANDARD", f"SN-{t_key[:3].upper()}"))
        rate = float(rates.get(t_key, info.get("rate_limit_per_s", 10.0)))
        blocked_for_tenant = sum(
            1 for e in events if str((e.get("data") or {}).get("tenant") or "") == t_key
        )
        is_isolated = t_key in isolated
        status = "isolated" if is_isolated else ("at_risk" if sla_status != "ok" or blocked_for_tenant > 3 else "healthy")
        tenants.append({
            "id": t_key,
            "tenant_code": tid,
            "name": name,
            "plan": plan,
            "rate_limit_per_s": rate,
            "isolated": is_isolated,
            "blocked_events": blocked_for_tenant,
            "sla_pct": avail,
            "status": status,
        })
    return {
        "tenants": tenants,
        "load_shedding": {
            "active": False,
            "implemented": False,
            "note": "Per-tenant load shedding was skipped in P27; gateway & tenant rate limiting are active.",
        },
    }


async def simulate_security_attack(attack_type: str, count: int = 8) -> dict[str, Any]:
    """Run controlled probes against gateway/controller defences for the Security Lab."""
    kind = attack_type.strip().lower()
    if kind not in ("flood", "bruteforce", "oversize", "injection", "cross_tenant"):
        raise ValueError(f"Unsupported attack_type '{attack_type}'")
    count = max(1, min(60, int(count)))

    gw_url = os.getenv("GATEWAY_URL", "http://sentinel-gateway:8080").rstrip("/")
    ctrl_url = os.getenv("CONTROLLER_SELF_URL", "http://127.0.0.1:9000").rstrip("/")

    async def _send_one(client: httpx.AsyncClient, idx: int) -> int:
        try:
            if kind == "flood":
                r = await client.post(
                    f"{gw_url}/arena/attack/flood",
                    headers={"X-Player": "sec-sim"},
                )
            elif kind == "oversize":
                r = await client.post(
                    f"{gw_url}/arena/attack/oversize",
                    json={"value": "X" * 5120},
                    headers={"X-API-Key": "sentinel-gold-key", "X-Player": "sec-sim"},
                )
            elif kind == "injection":
                r = await client.post(
                    f"{gw_url}/arena/attack/injection",
                    json={"key": "../etc/passwd", "value": "x"},
                    headers={"X-API-Key": "sentinel-gold-key", "X-Player": "sec-sim"},
                )
            elif kind == "cross_tenant":
                r = await client.put(
                    f"{gw_url}/kv/silver:cross_probe_{idx}",
                    json={"value": "probe"},
                    headers={"X-API-Key": "sentinel-gold-key"},
                )
            else:  # bruteforce
                r = await client.post(
                    f"{ctrl_url}/api/auth/login",
                    json={"username": "sec_sim_probe", "password": f"wrong_{idx}"},
                )
            return int(r.status_code)
        except Exception:
            return 0

    async with httpx.AsyncClient(timeout=2.0) as client:
        if kind == "flood":
            statuses = list(await asyncio.gather(*(_send_one(client, i) for i in range(count))))
        else:
            statuses = []
            for idx in range(count):
                statuses.append(await _send_one(client, idx))

    blocked = sum(1 for code in statuses if code >= 400)
    status_codes: dict[str, int] = {}
    for code in statuses:
        k = str(code)
        status_codes[k] = status_codes.get(k, 0) + 1
    rate_limited = status_codes.get("429", 0)
    gateway_reachable = any(code > 0 for code in statuses)

    return {
        "attack_type": kind,
        "attempts": count,
        "requests_sent": count,
        "blocked": blocked,
        "rate_limited": rate_limited,
        "statuses": statuses,
        "status_codes": status_codes,
        "gateway_reachable": gateway_reachable,
        "note": (
            f"Dispatched {count} {kind} probes ({blocked} blocked, {rate_limited} HTTP 429)."
            if gateway_reachable
            else "Gateway/target unreachable from controller during probe."
        ),
    }
