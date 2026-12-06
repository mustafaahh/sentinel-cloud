"""Controller API routes for P39 (Deploy releases/samples/rollback, Vote lab, Arena sim, Scaling sim/ramp, LAN address)."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

try:
    from auth import AuthUser, require_operator, require_viewer
    from hosting_utils import HostingError, list_sample_sites
    from p39_labs import (
        get_public_lan_address,
        simulate_arena_scenario,
        simulate_autoscale_capacity,
    )
except ImportError:
    from app.auth import AuthUser, require_operator, require_viewer  # type: ignore[no-redef]
    from hosting_utils import HostingError, list_sample_sites  # type: ignore[no-redef]
    from app.p39_labs import (  # type: ignore[no-redef]
        get_public_lan_address,
        simulate_arena_scenario,
        simulate_autoscale_capacity,
    )


class AppAutoscaleBody(BaseModel):
    autoscale: bool


class AppRollbackBody(BaseModel):
    release_id: Optional[str] = None
    version: Optional[int] = None


class VoteBatchBody(BaseModel):
    poll: str = "demo"
    count: int = 50
    retry_window_s: float = 120.0


class VoteBotsBody(BaseModel):
    poll: str = "demo"
    enabled: bool = True
    rate_per_s: float = 4.0


class VoteBreakBody(BaseModel):
    duration_s: float = 15.0


class ArenaSimulateBody(BaseModel):
    scenario: str = "all"
    count: int = 12
    handle: Optional[str] = None


class AutoscaleSimulateBody(BaseModel):
    additional_vcpu: float = 16.0
    additional_memory_gb: float = 64.0
    cost_tolerance_pct: float = 15.0


class AutoscaleRampBody(BaseModel):
    duration_s: float = 20.0
    start_rps: float = 20.0
    peak_rps: float = 220.0


def create_p39_router(
    *,
    hosting_manager: Any,
    vote_lab: Any,
    chaos_engine: Any,
    arena_manager: Any,
    autoscaler: Any,
    metrics_collector: Any,
    ramp_runner: Any,
) -> APIRouter:
    router = APIRouter()

    # --- Public LAN address for QR codes ---
    @router.get("/api/public/lan-address")
    def get_lan_address(request: Request):
        return get_public_lan_address(
            host_header=request.headers.get("host"),
            forwarded_host=request.headers.get("x-forwarded-host"),
        )

    # --- One-Click Deploy extensions (must register before /api/apps/{name}) ---
    @router.get("/api/apps/samples")
    def get_app_samples(_user: AuthUser = Depends(require_viewer)):
        return {"samples": list_sample_sites()}

    @router.get("/api/apps/releases")
    def get_app_releases(
        name: Optional[str] = Query(default=None),
        _user: AuthUser = Depends(require_viewer),
    ):
        items = hosting_manager.list_releases(name)
        return {"releases": items, "count": len(items)}

    @router.post("/api/apps/{name}/autoscale")
    async def post_app_autoscale(
        name: str,
        body: AppAutoscaleBody,
        _user: AuthUser = Depends(require_operator),
    ):
        try:
            return await hosting_manager.set_autoscale(name, body.autoscale)
        except HostingError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    @router.post("/api/apps/{name}/rollback")
    async def post_app_rollback(
        name: str,
        body: Optional[AppRollbackBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        payload = body or AppRollbackBody()
        try:
            return await hosting_manager.rollback_app(
                name, release_id=payload.release_id, version=payload.version
            )
        except HostingError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    # --- Live Vote & Consensus Lab ---
    @router.get("/api/vote/results")
    async def get_vote_results(
        poll: str = Query(default="demo"),
        _user: AuthUser = Depends(require_viewer),
    ):
        return await vote_lab.get_results(poll=poll)

    @router.post("/api/vote/cast-batch")
    async def post_vote_cast_batch(
        body: Optional[VoteBatchBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        payload = body or VoteBatchBody()
        try:
            return await vote_lab.cast_batch(
                poll=payload.poll, count=payload.count, retry_window_s=payload.retry_window_s
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @router.post("/api/vote/bots")
    async def post_vote_bots(
        body: VoteBotsBody,
        _user: AuthUser = Depends(require_operator),
    ):
        return await vote_lab.set_bots(
            enabled=body.enabled, poll=body.poll, rate_per_s=body.rate_per_s
        )

    @router.post("/api/vote/break-storage")
    async def post_vote_break_storage(
        body: Optional[VoteBreakBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        dur = max(5.0, min(60.0, float((body or VoteBreakBody()).duration_s)))
        return await chaos_engine.apply(
            "partition_storage",
            {"groups": [["storage-1"], ["storage-2"], ["storage-3"]], "duration_s": dur},
        )

    @router.post("/api/vote/restore")
    async def post_vote_restore(_user: AuthUser = Depends(require_operator)):
        return await chaos_engine.apply("heal_partition", {})

    # --- Attack Arena Simulation ---
    @router.post("/api/arena/simulate")
    async def post_arena_simulate(
        body: Optional[ArenaSimulateBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        payload = body or ArenaSimulateBody()
        try:
            return await simulate_arena_scenario(
                arena_manager,
                scenario=payload.scenario,
                count=payload.count,
                handle=payload.handle,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    # --- Predictive Scaling Simulation & Ramp ---
    @router.post("/api/autoscale/simulate")
    def post_autoscale_simulate(
        body: Optional[AutoscaleSimulateBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        payload = (body or AutoscaleSimulateBody()).model_dump()
        return simulate_autoscale_capacity(autoscaler, metrics_collector, payload)

    @router.post("/api/autoscale/ramp")
    async def post_autoscale_ramp(
        body: Optional[AutoscaleRampBody] = None,
        _user: AuthUser = Depends(require_operator),
    ):
        payload = body or AutoscaleRampBody()
        return await ramp_runner.start_ramp(
            duration_s=payload.duration_s,
            start_rps=payload.start_rps,
            peak_rps=payload.peak_rps,
        )

    return router
