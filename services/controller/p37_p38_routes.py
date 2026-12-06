"""Controller API routes for P37 (Batch, Scheduler, Tenants) and P38 (Security Posture, Insights, Public Status)."""

from __future__ import annotations

import time
from typing import Any, Awaitable, Callable, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
import httpx
from pydantic import BaseModel

try:
    from auth import (
        AuthUser,
        create_access_token,
        get_active_sessions_summary,
        require_admin,
        require_operator,
        require_viewer,
        rotate_token_generation,
    )
    from batch_proxy import (
        cancel_batch_job,
        create_batch_job,
        fetch_batch_job,
        fetch_batch_jobs,
        fetch_batch_result,
        fetch_batch_timeline,
        fetch_batch_workers,
        retry_batch_job,
    )
    from insights import build_public_status, load_experiment_results, parse_timestamp
    from security_posture import (
        build_security_posture,
        build_tenants_overview,
        simulate_security_attack,
    )
except ImportError:
    from app.auth import (  # type: ignore[no-redef]
        AuthUser,
        create_access_token,
        get_active_sessions_summary,
        require_admin,
        require_operator,
        require_viewer,
        rotate_token_generation,
    )
    from app.batch_proxy import (  # type: ignore[no-redef]
        cancel_batch_job,
        create_batch_job,
        fetch_batch_job,
        fetch_batch_jobs,
        fetch_batch_result,
        fetch_batch_timeline,
        fetch_batch_workers,
        retry_batch_job,
    )
    from app.insights import (  # type: ignore[no-redef]
        build_public_status,
        load_experiment_results,
        parse_timestamp,
    )
    from app.security_posture import (  # type: ignore[no-redef]
        build_security_posture,
        build_tenants_overview,
        simulate_security_attack,
    )


class BatchJobCreateBody(BaseModel):
    type: str
    input: str
    reducers: int = 2


class ScheduleJobCreateBody(BaseModel):
    name: str
    cpu: float = 1.0
    day: str
    slot: str


class SecurityConfigBody(BaseModel):
    login_lockout: Optional[bool] = None
    login_lockout_enabled: Optional[bool] = None
    rate_limiting: Optional[bool] = None
    rate_limiting_enabled: Optional[bool] = None
    input_validation: Optional[bool] = None
    input_validation_enabled: Optional[bool] = None
    rate_limit_per_s: Optional[dict[str, float]] = None
    isolated_tenants: Optional[list[str]] = None


class PlaybookActionBody(BaseModel):
    tenant: Optional[str] = None
    isolate: Optional[bool] = None
    active: Optional[bool] = None


class SimulateAttackBody(BaseModel):
    attack_type: str
    count: int = 8


def _handle_batch_err(exc: Exception) -> HTTPException:
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        try:
            detail = exc.response.json().get("detail", exc.response.text)
        except Exception:
            detail = exc.response.text
        return HTTPException(status_code=code, detail=detail)
    return HTTPException(status_code=502, detail=f"Batch Master error: {exc}")


def create_p37_p38_router(
    *,
    schedule_store: Any,
    runtime_security: Any,
    security_tracker: Any,
    login_lockout: Any,
    anomaly_manager: Any,
    metrics_persistence: Any,
    metrics_collector: Any,
    sla_engine: Any,
    event_bus: Any,
    add_event_fn: Callable[..., dict[str, Any]],
    overview_builder: Callable[[], Awaitable[dict[str, Any]]],
) -> APIRouter:
    router = APIRouter()

    # --- Batch Jobs (P37) ---
    @router.get("/api/jobs")
    async def get_jobs(_user: AuthUser = Depends(require_viewer)):
        try:
            return await fetch_batch_jobs()
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.post("/api/jobs")
    async def post_job(body: BatchJobCreateBody, _user: AuthUser = Depends(require_operator)):
        try:
            return await create_batch_job(body.type, body.input, body.reducers)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.get("/api/workers")
    async def get_workers(_user: AuthUser = Depends(require_viewer)):
        try:
            return await fetch_batch_workers()
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.get("/api/jobs/{job_id}")
    async def get_job_detail(job_id: str, _user: AuthUser = Depends(require_viewer)):
        try:
            return await fetch_batch_job(job_id)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.get("/api/jobs/{job_id}/timeline")
    @router.get("/jobs/{job_id}/timeline")
    async def get_job_timeline(job_id: str, _user: AuthUser = Depends(require_viewer)):
        try:
            return await fetch_batch_timeline(job_id)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.get("/api/jobs/{job_id}/result")
    async def get_job_result(job_id: str, _user: AuthUser = Depends(require_viewer)):
        try:
            return await fetch_batch_result(job_id)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.post("/api/jobs/{job_id}/cancel")
    async def post_job_cancel(job_id: str, _user: AuthUser = Depends(require_operator)):
        try:
            return await cancel_batch_job(job_id)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    @router.post("/api/jobs/{job_id}/retry")
    async def post_job_retry(job_id: str, _user: AuthUser = Depends(require_operator)):
        try:
            return await retry_batch_job(job_id)
        except Exception as exc:
            raise _handle_batch_err(exc) from exc

    # --- Scheduler Recurring Jobs (P37) ---
    @router.get("/api/schedule/jobs")
    def get_scheduled_jobs(_user: AuthUser = Depends(require_viewer)):
        jobs = schedule_store.list_jobs()
        return {"jobs": jobs, "count": len(jobs)}

    @router.post("/api/schedule/jobs")
    def post_scheduled_job(body: ScheduleJobCreateBody, _user: AuthUser = Depends(require_operator)):
        try:
            job = schedule_store.add_job(body.name, body.cpu, body.day, body.slot)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        add_event_fn(
            event_type="schedule_job_added",
            node="controller",
            message=f"Scheduled recurring job '{job['name']}' ({job['cpu']} CPU) on {job['day']} {job['slot']} UTC",
            severity="info",
            data=job,
        )
        return job

    @router.delete("/api/schedule/jobs/{job_id}")
    def delete_scheduled_job(job_id: str, _user: AuthUser = Depends(require_operator)):
        if not schedule_store.delete_job(job_id):
            raise HTTPException(status_code=404, detail=f"Scheduled job '{job_id}' not found")
        return {"status": "deleted", "id": job_id}

    # --- Tenants (P37) ---
    @router.get("/api/tenants")
    def get_tenants(_user: AuthUser = Depends(require_viewer)):
        return build_tenants_overview(
            security_summary=security_tracker.get_summary(login_lockout.get_active_lockouts()),
            sla_snapshot=sla_engine.get_status(),
            runtime_config=runtime_security.snapshot(),
        )

    # --- Security Posture, Config & Playbooks (P38) ---
    @router.get("/api/security/posture")
    def get_security_posture(_user: AuthUser = Depends(require_viewer)):
        return build_security_posture(
            security_summary=security_tracker.get_summary(login_lockout.get_active_lockouts()),
            failed_login_stats=login_lockout.get_failed_login_stats(),
            session_summary=get_active_sessions_summary(),
            runtime_config=runtime_security.snapshot(),
            events=event_bus.store.get_all(),
        )

    @router.get("/api/config/security")
    def get_security_cfg(_user: AuthUser = Depends(require_viewer)):
        return runtime_security.snapshot()

    @router.post("/api/config/security")
    def post_security_cfg(body: SecurityConfigBody, user: AuthUser = Depends(require_admin)):
        snap = runtime_security.update(body.model_dump(exclude_unset=True))
        add_event_fn(
            event_type="security_config_updated",
            node="controller",
            message=f"Security defence configuration updated by {user.username}",
            severity="info",
            data=snap["defences"],
        )
        return snap

    @router.post("/api/security/playbooks/{action}")
    def post_security_playbook(
        action: str,
        body: Optional[PlaybookActionBody] = None,
        user: AuthUser = Depends(require_admin),
    ):
        act = action.strip().lower()
        payload = body or PlaybookActionBody()
        if act in ("lockdown_rate_limits", "lock_down_rate_limits"):
            active = True if payload.active is None else bool(payload.active)
            snap = runtime_security.apply_lockdown(active=active)
            add_event_fn(
                event_type="security_playbook",
                node="controller",
                message=f"Playbook lockdown_rate_limits ({'enabled' if active else 'restored'}) executed by {user.username}",
                severity="warning" if active else "info",
                data={"playbook": "lockdown_rate_limits", "active": active},
            )
            return {"status": "applied", "playbook": "lockdown_rate_limits", **snap}
        if act == "restore_rate_limits":
            snap = runtime_security.apply_lockdown(active=False)
            return {"status": "applied", "playbook": "restore_rate_limits", **snap}
        if act == "rotate_tokens":
            gen = rotate_token_generation()
            fresh_token = create_access_token(user.username, user.role)
            add_event_fn(
                event_type="security_playbook",
                node="controller",
                message=f"Signing generation rotated to v{gen} by {user.username}",
                severity="warning",
                data={"playbook": "rotate_tokens", "generation": gen},
            )
            return {
                "status": "applied",
                "playbook": "rotate_tokens",
                "token_generation": gen,
                "access_token": fresh_token,
                "token": fresh_token,
            }
        if act == "isolate_tenant":
            tenant = (payload.tenant or "bronze").strip().lower()
            snap = runtime_security.toggle_tenant_isolation(tenant, isolate=payload.isolate)
            isolated_now = tenant in snap.get("isolated_tenants", [])
            add_event_fn(
                event_type="security_playbook",
                node="controller",
                message=f"Tenant '{tenant}' {'isolated' if isolated_now else 'un-isolated'} by {user.username}",
                severity="warning" if isolated_now else "info",
                data={"playbook": "isolate_tenant", "tenant": tenant, "isolated": isolated_now},
            )
            return {"status": "applied", "playbook": "isolate_tenant", "tenant": tenant, "isolated": isolated_now, **snap}
        raise HTTPException(status_code=404, detail=f"Unknown security playbook '{action}'")

    @router.post("/api/security/simulate-attack")
    async def post_simulate_attack(body: SimulateAttackBody, _user: AuthUser = Depends(require_operator)):
        try:
            return await simulate_security_attack(body.attack_type, body.count)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    # --- Insights, Anomalies, Replay, Experiments & Public Status (P38) ---
    @router.get("/api/anomalies")
    def get_anomalies(_user: AuthUser = Depends(require_viewer)):
        items = anomaly_manager.evaluate(list(metrics_collector.history_buffer))
        return {"anomalies": items, "count": len(items)}

    @router.post("/api/anomalies/{anomaly_id}/ack")
    def post_ack_anomaly(anomaly_id: str, _user: AuthUser = Depends(require_operator)):
        updated = anomaly_manager.set_status(anomaly_id, "acknowledged")
        if updated is None:
            raise HTTPException(status_code=404, detail=f"Anomaly '{anomaly_id}' not found")
        return updated

    @router.post("/api/anomalies/{anomaly_id}/dismiss")
    def post_dismiss_anomaly(anomaly_id: str, _user: AuthUser = Depends(require_operator)):
        updated = anomaly_manager.set_status(anomaly_id, "dismissed")
        if updated is None:
            raise HTTPException(status_code=404, detail=f"Anomaly '{anomaly_id}' not found")
        return updated

    @router.get("/api/replay")
    def get_replay(
        from_raw: Optional[str] = Query(default=None, alias="from"),
        to_raw: Optional[str] = Query(default=None, alias="to"),
        _user: AuthUser = Depends(require_viewer),
    ):
        now = time.time()
        to_ts = parse_timestamp(to_raw) or now
        from_ts = parse_timestamp(from_raw) or (to_ts - 900.0)
        if from_ts > to_ts:
            from_ts, to_ts = to_ts, from_ts

        samples = metrics_persistence.read_range(from_ts, to_ts)
        if not samples:
            samples = [
                dict(p)
                for p in metrics_collector.history_buffer
                if from_ts <= float(p.get("timestamp", 0.0) or 0.0) <= to_ts
            ]

        events = [
            evt
            for evt in event_bus.store.get_all()
            if (parse_timestamp(evt.get("ts") or evt.get("time")) or 0.0) >= from_ts
            and (parse_timestamp(evt.get("ts") or evt.get("time")) or 0.0) <= to_ts
        ]
        incidents, _, _ = sla_engine.build_incidents(now=now)
        return {
            "from_ts": from_ts,
            "to_ts": to_ts,
            "count": len(samples),
            "samples": samples,
            "events": events[-100:],
            "incidents": incidents,
        }

    @router.get("/api/experiments/results")
    def get_experiments_results(_user: AuthUser = Depends(require_viewer)):
        return load_experiment_results()

    @router.get("/api/public/status")
    async def get_public_status():
        ov = await overview_builder()
        sla = sla_engine.get_status()
        history = metrics_collector.get_history(seconds=120)
        return build_public_status(overview=ov, sla_snapshot=sla, history=history)

    return router
