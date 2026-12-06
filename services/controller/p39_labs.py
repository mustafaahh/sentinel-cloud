"""Backend helpers for P39 LAN discovery, Attack Arena simulation, and Predictive Scaling."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import ipaddress
import os
import socket
import time
from typing import Any, Callable, Optional

import httpx

from vote_lab import default_gateway_url

_IGNORED_HOSTS = {"localhost", "127.0.0.1", "0.0.0.0", "::1", "controller", "dashboard", "sentinel-gateway"}


def _is_usable_lan_ip(candidate: str) -> bool:
    clean = candidate.strip().split("%")[0]
    try:
        ip_obj = ipaddress.ip_address(clean)
        if ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_multicast or ip_obj.is_unspecified:
            return False
        return ip_obj.version == 4
    except ValueError:
        return False


def _is_docker_bridge_ip(ip_str: str) -> bool:
    try:
        return ipaddress.ip_address(ip_str) in ipaddress.ip_network("172.16.0.0/12")
    except ValueError:
        return False


def get_public_lan_address(
    *,
    host_header: Optional[str] = None,
    forwarded_host: Optional[str] = None,
    gateway_port: int = 8080,
) -> dict[str, Any]:
    """Resolve best reachable LAN IP/hostname for QR codes without returning Docker bridge IPs when avoidable."""
    env_host = (os.getenv("PUBLIC_LAN_HOST") or os.getenv("HOST_LAN_IP") or "").strip()
    source = "fallback"
    resolved_ip = "localhost"

    if env_host and env_host.lower() not in _IGNORED_HOSTS:
        resolved_ip, source = env_host, "env"
    else:
        hdr = (forwarded_host or host_header or "").split(",")[0].strip()
        hdr_host = hdr.split(":")[0].strip() if hdr and not hdr.startswith("[") else hdr
        if hdr_host and hdr_host.lower() not in _IGNORED_HOSTS and not _is_docker_bridge_ip(hdr_host):
            resolved_ip, source = hdr_host, "header"
        else:
            candidates: list[str] = []
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    sock.settimeout(0.2)
                    sock.connect(("8.8.8.8", 80))
                    ip_sock = sock.getsockname()[0]
                    if _is_usable_lan_ip(ip_sock):
                        candidates.append(ip_sock)
            except OSError:
                pass
            try:
                for info in socket.getaddrinfo(socket.gethostname(), None, family=socket.AF_INET):
                    cand = str(info[4][0])
                    if _is_usable_lan_ip(cand) and cand not in candidates:
                        candidates.append(cand)
            except OSError:
                pass
            non_docker = [c for c in candidates if not _is_docker_bridge_ip(c)]
            if non_docker:
                resolved_ip, source = non_docker[0], "socket"
            elif candidates:
                resolved_ip, source = candidates[0], "socket_bridge"

    port = int(os.getenv("GATEWAY_PUBLIC_PORT", str(gateway_port)) or gateway_port)
    dash_port = int(os.getenv("DASHBOARD_PUBLIC_PORT", "3000") or 3000)
    base = f"http://{resolved_ip}:{port}"
    return {
        "ip": resolved_ip,
        "gateway_port": port,
        "gateway_url": base,
        "vote_url": f"{base}/apps/vote/",
        "arena_url": f"{base}/apps/arena/",
        "status_url": f"http://{resolved_ip}:{dash_port}/status",
        "source": source,
    }


async def simulate_arena_scenario(
    arena_manager: Any,
    *,
    scenario: str = "all",
    count: int = 12,
    handle: Optional[str] = None,
    gateway_url: Optional[str] = None,
) -> dict[str, Any]:
    """Run live scenario probes against Gateway /arena/attack/{type} for the Attack Arena UI."""
    clean_sc = scenario.strip().lower()
    if clean_sc not in ("flood", "bruteforce", "oversize", "injection", "all"):
        raise ValueError(f"Unsupported arena scenario '{scenario}'")
    safe_count = max(1, min(40, int(count)))
    target_handle = (handle or f"range-{clean_sc}").strip()[:32]
    top = arena_manager.get_leaderboard(limit=50).get("leaderboard") or []
    existing = next((p for p in top if p.get("handle") == target_handle), None)
    player = existing or arena_manager.join(target_handle)
    pid = str(player["player_id"])
    gw = (gateway_url or default_gateway_url()).rstrip("/")
    types = ("flood", "bruteforce", "oversize", "injection") if clean_sc == "all" else (clean_sc,)

    blocked, allowed = 0, 0
    logs: list[str] = []
    async with httpx.AsyncClient(timeout=httpx.Timeout(2.5, connect=0.8)) as client:
        for idx in range(safe_count):
            atk = types[idx % len(types)]
            headers = {"X-Player": pid}
            try:
                if atk == "flood":
                    r = await client.post(f"{gw}/arena/attack/flood", headers=headers)
                elif atk == "bruteforce":
                    r = await client.post(
                        f"{gw}/arena/attack/bruteforce",
                        json={"username": f"range-{pid[-4:]}", "password": f"bad-{idx}"},
                        headers=headers,
                    )
                elif atk == "oversize":
                    r = await client.post(
                        f"{gw}/arena/attack/oversize",
                        json={"value": "A" * 5120},
                        headers={**headers, "X-API-Key": "sentinel-gold-key"},
                    )
                else:
                    r = await client.post(
                        f"{gw}/arena/attack/injection",
                        json={"key": "../etc/passwd", "value": "probe"},
                        headers={**headers, "X-API-Key": "sentinel-gold-key"},
                    )
                code, is_blk = r.status_code, r.status_code >= 400
            except Exception as exc:
                logs.append(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {atk} error: {exc}")
                continue
            blocked += 1 if is_blk else 0
            allowed += 0 if is_blk else 1
            if idx < 6 or idx == safe_count - 1:
                verdict = "BLOCKED" if is_blk else "ALLOWED"
                logs.append(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {atk} -> HTTP {code} ({verdict})")

    return {
        "scenario": clean_sc,
        "count": safe_count,
        "blocked": blocked,
        "allowed": allowed,
        "player": arena_manager.get_player(pid) or player,
        "status": arena_manager.get_status(player_id=pid),
        "leaderboard": arena_manager.get_leaderboard(limit=10),
        "logs": logs,
    }


def simulate_autoscale_capacity(autoscaler: Any, metrics_collector: Any, payload: dict[str, Any]) -> dict[str, Any]:
    """Compute capacity what-if projection from live autoscaler/predictor telemetry."""
    add_vcpu = max(0.0, min(128.0, float(payload.get("additional_vcpu", 16) or 0)))
    add_mem_gb = max(0.0, min(512.0, float(payload.get("additional_memory_gb", 64) or 0)))
    cost_tol = max(0.0, min(100.0, float(payload.get("cost_tolerance_pct", 15) or 0)))

    fc = autoscaler.predictor.forecast()
    summary = metrics_collector.get_summary()
    cfg = autoscaler.config.to_dict()
    desired = max(1, int(getattr(autoscaler, "desired_replicas", cfg.get("desired_replicas", 3))))
    baseline_cpu = max(float(fc.get("predicted_cpu") or 0.0), float(summary.get("cpu_percent") or 0.0), 42.0)
    capacity_factor = 1.0 + (add_vcpu / max(8.0, desired * 4.0)) * 0.65 + (add_mem_gb / max(16.0, desired * 16.0)) * 0.15
    projected_peak_cpu = round(max(12.0, min(100.0, baseline_cpu / capacity_factor)), 1)
    headroom_pct = round(max(0.0, 100.0 - projected_peak_cpu), 1)
    cost_delta = round(add_vcpu * 0.65 + add_mem_gb * 0.05, 1)
    within_tol = cost_delta <= cost_tol
    rec_replicas = min(int(cfg.get("max_replicas", 8)), max(int(cfg.get("min_replicas", 2)), desired + round(add_vcpu / 16)))
    rec_mode = "predictive" if float(fc.get("slope_rps") or 0.0) > 1.0 or projected_peak_cpu >= float(cfg.get("scale_up_cpu", 75.0)) else cfg.get("mode", "reactive")
    return {
        "additional_vcpu": add_vcpu,
        "additional_memory_gb": add_mem_gb,
        "cost_tolerance_pct": cost_tol,
        "baseline_cpu_pct": round(baseline_cpu, 1),
        "projected_peak_cpu_pct": projected_peak_cpu,
        "headroom_pct": headroom_pct,
        "estimated_cost_delta_pct": cost_delta,
        "within_cost_tolerance": within_tol,
        "recommended_replicas": rec_replicas,
        "recommended_mode": rec_mode,
        "recommendations": [
            {"pool": "API Compute Pool", "action": f"Scale to {rec_replicas} replicas (+{int(add_vcpu)} vCPU)", "priority": "High priority" if baseline_cpu > 70 else "Optimal"},
            {"pool": "Autoscaler Policy", "action": f"Run {rec_mode} mode (horizon {cfg.get('horizon_s', 15)}s)", "priority": "Recommended"},
            {"pool": "Budget Guardrail", "action": f"Est. +{cost_delta}% vs {cost_tol}% tolerance", "priority": "Within budget" if within_tol else "Over tolerance"},
        ],
    }


class AutoscaleRampRunner:
    """Runs a controlled rising RPS ramp against Gateway for live Predictive Scaling comparison."""

    def __init__(self, event_adder: Callable[..., Any], gateway_url_getter: Callable[[], str] = default_gateway_url) -> None:
        self.event_adder = event_adder
        self.gateway_url_getter = gateway_url_getter
        self._task: Optional[asyncio.Task[Any]] = None
        self.running = False
        self.started_at = 0.0
        self.duration_s = 0.0
        self.current_target_rps = 0.0

    async def start_ramp(self, *, duration_s: float = 20.0, start_rps: float = 20.0, peak_rps: float = 220.0) -> dict[str, Any]:
        await self.stop()
        dur = max(5.0, min(60.0, float(duration_s)))
        lo = max(5.0, float(start_rps))
        hi = max(lo, min(400.0, float(peak_rps)))
        self.running, self.started_at, self.duration_s, self.current_target_rps = True, time.time(), dur, lo
        self.event_adder(
            event_type="chaos_started",
            node="sentinel-gateway",
            message=f"Autoscale load ramp started ({int(lo)} -> {int(hi)} RPS over {int(dur)}s)",
            severity="info",
            data={"action": "ramp", "start_rps": lo, "peak_rps": hi, "duration_s": dur},
        )

        async def _loop() -> None:
            gw = self.gateway_url_getter()
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(1.5, connect=0.5)) as client:
                    steps = int(dur)
                    for sec in range(steps):
                        target_rps = lo + (hi - lo) * (sec / max(1, steps - 1))
                        self.current_target_rps = round(target_rps, 1)
                        batch = max(1, min(60, int(round(target_rps / 4))))
                        t0 = time.monotonic()
                        await asyncio.gather(*(client.get(f"{gw}/work?ms=35") for _ in range(batch)), return_exceptions=True)
                        await asyncio.sleep(max(0.05, 1.0 - (time.monotonic() - t0)))
            except asyncio.CancelledError:
                pass
            finally:
                self.running = False
                self.current_target_rps = 0.0
                self.event_adder(
                    event_type="chaos_ended",
                    node="sentinel-gateway",
                    message=f"Autoscale load ramp finished ({int(lo)} -> {int(hi)} RPS)",
                    severity="info",
                    data={"action": "ramp", "duration_s": dur},
                )

        self._task = asyncio.create_task(_loop())
        return {"status": "started", "duration_s": dur, "start_rps": lo, "peak_rps": hi}

    async def stop(self) -> None:
        self.running = False
        self.current_target_rps = 0.0
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except Exception:
                pass
        self._task = None
