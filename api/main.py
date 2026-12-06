import asyncio
import json
import os
import random
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, Request, Response
try:
    from fastapi.middleware.cors import CORSMiddleware
except ImportError:  # Allow lightweight FastAPI unit-test stubs without middleware package
    CORSMiddleware = None  # type: ignore[assignment]
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from prometheus_client import (
    Counter,
    Histogram,
    Gauge,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

# Allow importing quorum, cache, security modules (in container: ./; locally: services/api/app)
sys.path.insert(0, os.path.dirname(__file__))
_local_quorum = os.path.join(os.path.dirname(__file__), "..", "services", "api", "app")
if os.path.exists(_local_quorum):
    sys.path.insert(0, os.path.abspath(_local_quorum))
from quorum import (  # noqa: E402
    QuorumNotMet,
    StorageClient,
    get_quorum_config,
    poll_config_loop,
    poll_partition_loop,
)
from cache import CacheClient, poll_cache_config_loop  # noqa: E402
from security import (  # noqa: E402
    TenantAuthManager,
    TenantRateLimiter,
    get_runtime_security_state,
    parse_kv_put_payload,
    poll_security_config_loop,
    scope_key,
    validate_kv_key,
)
from voting import (  # noqa: E402
    VoteValidationError,
    compute_poll_results,
    report_vote_duplicate,
    submit_vote,
)
from arena_attack import ArenaFairnessLimiter, execute_arena_attack  # noqa: E402
from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402

NODE_NAME = os.getenv("NODE_NAME", "api-unknown")
ZONE = os.getenv("ZONE", "zone-unknown")
START_TIME = time.time()

# Global chaos state
chaos_state = {
    "delay_ms": 0,
    "drop_pct": 0.0,
    "cpu_burn": False,
}

_cpu_burn_stop_event = threading.Event()
_cpu_burn_thread: Optional[threading.Thread] = None
_cpu_burn_procs: list[subprocess.Popen] = []


def _cpu_burner():
    while not _cpu_burn_stop_event.is_set():
        _ = [i * i for i in range(1000)]


def set_cpu_burn(enabled: bool):
    global _cpu_burn_thread
    chaos_state["cpu_burn"] = enabled
    if enabled:
        if _cpu_burn_thread is None or not _cpu_burn_thread.is_alive():
            _cpu_burn_stop_event.clear()
            _cpu_burn_thread = threading.Thread(target=_cpu_burner, daemon=True)
            _cpu_burn_thread.start()
        try:
            extra_workers = max(0, int(os.getenv("CPU_BURN_WORKERS", "1")) - 1)
        except ValueError:
            extra_workers = 0
        while len(_cpu_burn_procs) < extra_workers:
            proc = subprocess.Popen(
                [sys.executable, "-c", "while True:\n _ = [i * i for i in range(1000)]"]
            )
            _cpu_burn_procs.append(proc)
    else:
        _cpu_burn_stop_event.set()
        _cpu_burn_thread = None
        for proc in list(_cpu_burn_procs):
            try:
                proc.terminate()
                proc.wait(timeout=1.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        _cpu_burn_procs.clear()


# Prometheus Metrics
REQUEST_COUNT = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["status"],
)
REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 10.0],
)
NODE_CPU_PERCENT = Gauge(
    "node_cpu_percent",
    "Current CPU utilization percent of this API node",
)

_last_cpu_time = time.process_time()
_last_wall_time = time.time()
_last_req_count = 0
_handled_requests_count = 0


def get_current_cpu_percent() -> float:
    global _last_cpu_time, _last_wall_time, _last_req_count, _handled_requests_count
    now_cpu = time.process_time()
    now_wall = time.time()
    dt = max(1e-6, now_wall - _last_wall_time)
    dcpu = max(0.0, now_cpu - _last_cpu_time)
    _last_cpu_time = now_cpu
    _last_wall_time = now_wall
    proc_pct = (dcpu / dt) * 100.0

    d_reqs = max(0, _handled_requests_count - _last_req_count)
    _last_req_count = _handled_requests_count
    rps = d_reqs / dt
    sim_pct = rps * 1.9
    pct = min(100.0, max(proc_pct, sim_pct))
    return round(pct, 2)


class ChaosConfig(BaseModel):
    delay_ms: Optional[int] = None
    drop_pct: Optional[float] = None
    cpu_burn: Optional[bool] = None


class KvPutBody(BaseModel):
    value: str


class VoteRequestBody(BaseModel):
    poll: str
    option: str
    voter: Optional[str] = "anonymous"
    vote_id: str


# Quorum storage client, Redis cache client, and security helpers (singletons)
storage_client = StorageClient(node_name=NODE_NAME, zone=ZONE)
cache_client = CacheClient(node_name=NODE_NAME)
tenant_auth = TenantAuthManager()
tenant_limiter = TenantRateLimiter()
arena_fairness_limiter = ArenaFairnessLimiter()
_checker_client = None
_bg_checker_tasks: set[asyncio.Task] = set()


async def _get_checker_client():
    global _checker_client
    import httpx as _httpx
    if _checker_client is None or _checker_client.is_closed:
        _checker_client = _httpx.AsyncClient(timeout=1.0)
    return _checker_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    if os.getenv("CPU_BURN", "").strip().lower() in ("1", "true", "yes", "on"):
        set_cpu_burn(True)
    await cache_client.warmup()
    # Start background config, cache config, and partition pollers
    poller_task = asyncio.create_task(poll_config_loop())
    cache_poller_task = asyncio.create_task(poll_cache_config_loop())
    partition_task = asyncio.create_task(poll_partition_loop())
    sec_poller_task = asyncio.create_task(poll_security_config_loop(tenant_limiter))
    yield
    set_cpu_burn(False)
    poller_task.cancel()
    cache_poller_task.cancel()
    partition_task.cancel()
    sec_poller_task.cancel()
    for t in list(_bg_checker_tasks):
        t.cancel()
    _bg_checker_tasks.clear()
    if _checker_client is not None and not _checker_client.is_closed:
        await _checker_client.aclose()
    await cache_client.close()
    await storage_client.close()


app = FastAPI(title="Sentinel Cloud API", lifespan=lifespan)
if CORSMiddleware is not None and hasattr(app, "add_middleware"):
    app.add_middleware(
        CORSMiddleware,
        allow_origin_regex=r"^https?://([a-z0-9-]+\.)?localhost(:\d+)?$",
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )


@app.middleware("http")
async def chaos_and_header_middleware(request: Request, call_next):
    global _handled_requests_count
    start_time = time.perf_counter()
    path = request.url.path.rstrip("/")
    if not path:
        path = "/"

    if path != "/metrics":
        _handled_requests_count += 1

    # Never delay or drop /health, /chaos, /metrics
    if path not in ("/health", "/chaos", "/metrics"):
        # Check drop_pct
        drop_pct = chaos_state.get("drop_pct", 0.0)
        if drop_pct > 0 and random.uniform(0, 100) < drop_pct:
            resp = Response(status_code=503, content="Service Unavailable (Chaos)")
            resp.headers["X-Node"] = NODE_NAME
            duration = time.perf_counter() - start_time
            REQUEST_COUNT.labels(status="503").inc()
            REQUEST_DURATION.observe(duration)
            return resp

        # Check delay_ms
        delay_ms = chaos_state.get("delay_ms", 0)
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

    try:
        response = await call_next(request)
    except Exception:
        duration = time.perf_counter() - start_time
        if path != "/metrics":
            REQUEST_COUNT.labels(status="500").inc()
            REQUEST_DURATION.observe(duration)
        raise

    duration = time.perf_counter() - start_time
    response.headers["X-Node"] = NODE_NAME
    if path != "/metrics":
        REQUEST_COUNT.labels(status=str(response.status_code)).inc()
        REQUEST_DURATION.observe(duration)

    return response


@app.get("/health")
@app.get("/health/")
async def health():
    uptime = time.time() - START_TIME
    is_ready = uptime >= 2.0
    return {
        "status": "ok",
        "node": NODE_NAME,
        "ready": is_ready,
        "uptime_s": round(uptime, 2),
    }


@app.get("/whoami")
@app.get("/whoami/")
async def whoami():
    return {
        "node": NODE_NAME,
        "zone": ZONE,
        "time": time.time(),
    }


@app.get("/work")
@app.get("/work/")
def work(ms: int = 100):
    deadline = time.perf_counter() + (ms / 1000.0)
    while time.perf_counter() < deadline:
        _ = 12345 * 54321
    return {"status": "ok", "ms": ms, "node": NODE_NAME}


@app.get("/metrics")
@app.get("/metrics/")
def metrics():
    NODE_CPU_PERCENT.set(get_current_cpu_percent())
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/chaos")
@app.get("/chaos/")
def get_chaos():
    return dict(chaos_state)


@app.post("/chaos")
@app.post("/chaos/")
def set_chaos(config: ChaosConfig):
    if config.delay_ms is not None:
        chaos_state["delay_ms"] = config.delay_ms
    if config.drop_pct is not None:
        chaos_state["drop_pct"] = config.drop_pct
    if config.cpu_burn is not None:
        set_cpu_burn(config.cpu_burn)
    return dict(chaos_state)


# ---------------------------------------------------------------------------
# KV endpoints – quorum reads and writes (P15)
# ---------------------------------------------------------------------------

def _report_checker_op(
    op: str,
    key: str,
    value: Optional[str],
    version: Optional[dict[str, int]],
    ok: bool,
    ts_start: float,
    ts_end: float,
    node: str,
    cached: bool = False,
) -> None:
    """Fire-and-forget report to controller checker endpoint."""
    async def _send() -> None:
        controller_url = os.environ.get("CONTROLLER_URL", "http://controller:9000")
        try:
            client = await _get_checker_client()
            await client.post(
                f"{controller_url}/api/checker/record",
                json={
                    "op": op,
                    "key": key,
                    "value": value,
                    "version": version,
                    "ok": ok,
                    "ts_start": ts_start,
                    "ts_end": ts_end,
                    "node": node,
                    "cached": bool(cached),
                },
                headers=get_service_auth_headers(NODE_NAME),
            )
        except Exception:
            pass

    try:
        task = asyncio.create_task(_send())
        _bg_checker_tasks.add(task)
        task.add_done_callback(_bg_checker_tasks.discard)
    except Exception:
        pass


async def _report_attack_blocked(
    attack_type: str,
    detail: str,
    *,
    tenant: Optional[str] = None,
    path: Optional[str] = None,
    client_ip: Optional[str] = None,
) -> None:
    """Report a blocked/rejected API request to controller as an attack_blocked event."""
    controller_url = os.environ.get("CONTROLLER_URL", "http://controller:9000").rstrip("/")
    try:
        client = await _get_checker_client()
        await asyncio.wait_for(
            client.post(
                f"{controller_url}/api/events/ingest",
                json={
                    "type": "attack_blocked",
                    "severity": "warning",
                    "node": NODE_NAME,
                    "message": f"Blocked {attack_type} request on {NODE_NAME}: {detail}",
                    "data": {
                        "type": attack_type,
                        "source": "api",
                        "tenant": tenant,
                        "path": path,
                        "ip": client_ip,
                        "detail": detail,
                    },
                },
                headers=get_service_auth_headers(NODE_NAME),
            ),
            timeout=0.5,
        )
    except Exception:
        pass


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


async def _authorize_kv_request(request: Request, key: str) -> tuple[Optional[str], Optional[JSONResponse]]:
    """Authenticate X-API-Key, enforce per-tenant rate limit, and validate KV key."""
    ip = _client_ip(request)
    tenant = tenant_auth.authenticate(request.headers.get("x-api-key"))
    if tenant is None:
        await _report_attack_blocked(
            "cross_tenant",
            "Missing or invalid X-API-Key",
            path=request.url.path,
            client_ip=ip,
        )
        return None, JSONResponse(
            status_code=401,
            content={"error": "unauthorized", "detail": "Invalid or missing X-API-Key"},
        )

    hdr_tenant = request.headers.get("x-tenant", "").strip()
    if hdr_tenant and hdr_tenant != tenant:
        await _report_attack_blocked(
            "cross_tenant",
            f"X-Tenant '{hdr_tenant}' does not match tenant '{tenant}'",
            tenant=tenant,
            path=request.url.path,
            client_ip=ip,
        )
        return None, JSONResponse(
            status_code=403,
            content={
                "error": "cross_tenant_forbidden",
                "detail": "X-Tenant header does not match X-API-Key tenant",
            },
        )

    rt_sec = get_runtime_security_state()
    if tenant in rt_sec.get("isolated_tenants", set()):
        await _report_attack_blocked(
            "cross_tenant",
            f"Tenant '{tenant}' is currently isolated by security policy",
            tenant=tenant,
            path=request.url.path,
            client_ip=ip,
        )
        return None, JSONResponse(
            status_code=403,
            content={"error": "tenant_isolated", "detail": f"Tenant '{tenant}' is isolated"},
        )

    if rt_sec.get("rate_limiting_enabled", True) and not tenant_limiter.allow(tenant):
        await _report_attack_blocked(
            "flood",
            f"Per-tenant rate limit exceeded for '{tenant}'",
            tenant=tenant,
            path=request.url.path,
            client_ip=ip,
        )
        return None, JSONResponse(
            status_code=429,
            content={
                "error": "rate_limit_exceeded",
                "detail": f"Rate limit exceeded for tenant '{tenant}'",
            },
        )

    if rt_sec.get("input_validation_enabled", True):
        ok_key, key_detail, attack_type = validate_kv_key(
            key,
            caller_tenant=tenant,
            known_tenants=tenant_auth.known_tenants,
        )
        if not ok_key:
            await _report_attack_blocked(
                attack_type,
                key_detail,
                tenant=tenant,
                path=request.url.path,
                client_ip=ip,
            )
            return None, JSONResponse(
                status_code=403 if attack_type == "cross_tenant" else 400,
                content={"error": attack_type, "detail": key_detail},
            )

    return tenant, None


@app.put("/kv/{key:path}")
async def kv_put(key: str, request: Request):
    tenant, err_resp = await _authorize_kv_request(request, key)
    if err_resp is not None or tenant is None:
        return err_resp

    raw_body = await request.body()
    ok_body, val, http_status, err_detail, attack_type = parse_kv_put_payload(
        raw_body, request.headers.get("content-type")
    )
    if not ok_body:
        await _report_attack_blocked(
            attack_type,
            err_detail,
            tenant=tenant,
            path=request.url.path,
            client_ip=_client_ip(request),
        )
        return JSONResponse(
            status_code=http_status,
            content={"error": attack_type, "detail": err_detail},
        )

    scoped_key = scope_key(tenant, key)
    ts_start = time.time()
    try:
        result = await storage_client.put(scoped_key, val)
        await cache_client.invalidate(scoped_key)
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=scoped_key,
            value=val,
            version=result.get("version"),
            ok=True,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
            cached=False,
        )
        resp_payload = dict(result)
        resp_payload["key"] = key
        resp_payload["tenant"] = tenant
        return resp_payload
    except QuorumNotMet as exc:
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=scoped_key,
            value=val,
            version=None,
            ok=False,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
        )
        return Response(
            status_code=503,
            content=json.dumps({
                "error": "quorum_unavailable",
                "detail": str(exc),
                "acks": len(exc.nodes_answered),
                "nodes_answered": exc.nodes_answered,
                "quorum_needed": exc.quorum_needed,
                "quorum_met": False,
                "served_by": NODE_NAME,
            }),
            media_type="application/json",
        )
    except Exception:
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=scoped_key,
            value=val,
            version=None,
            ok=False,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
        )
        raise


@app.get("/kv/{key:path}")
async def kv_get(key: str, request: Request, response: Response):
    tenant, err_resp = await _authorize_kv_request(request, key)
    if err_resp is not None or tenant is None:
        return err_resp

    scoped_key = scope_key(tenant, key)
    ts_start = time.time()
    try:
        result, cache_status = await cache_client.get_or_fetch(
            scoped_key, lambda: storage_client.get(scoped_key)
        )
        response.headers["X-Cache"] = cache_status
        ts_end = time.time()
        _report_checker_op(
            op="get",
            key=scoped_key,
            value=result.get("value"),
            version=result.get("version"),
            ok=True,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
            cached=(cache_status == "HIT"),
        )
        resp_payload = dict(result)
        resp_payload["key"] = key
        resp_payload["tenant"] = tenant
        return resp_payload
    except QuorumNotMet as exc:
        ts_end = time.time()
        if getattr(exc, "not_found", False):
            return JSONResponse(
                status_code=404,
                content={
                    "error": "not_found",
                    "detail": f"Key '{key}' not found for tenant '{tenant}'",
                    "key": key,
                    "tenant": tenant,
                    "served_by": NODE_NAME,
                },
            )
        _report_checker_op(
            op="get",
            key=scoped_key,
            value=None,
            version=None,
            ok=False,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
        )
        return Response(
            status_code=503,
            content=json.dumps({
                "error": "quorum_unavailable",
                "detail": str(exc),
                "acks": len(exc.nodes_answered),
                "nodes_answered": exc.nodes_answered,
                "quorum_needed": exc.quorum_needed,
                "quorum_met": False,
                "served_by": NODE_NAME,
            }),
            media_type="application/json",
        )
    except Exception:
        ts_end = time.time()
        _report_checker_op(
            op="get",
            key=scoped_key,
            value=None,
            version=None,
            ok=False,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
        )
        raise


@app.get("/cache/stats")
@app.get("/cache/stats/")
async def get_cache_stats():
    return await cache_client.stats()


# ---------------------------------------------------------------------------
# Zero-Loss Quorum Voting Endpoints (P32)
# ---------------------------------------------------------------------------

@app.post("/vote")
@app.post("/vote/")
async def post_vote(body: VoteRequestBody):
    try:
        result = await submit_vote(
            poll=body.poll,
            option=body.option,
            voter=body.voter,
            vote_id=body.vote_id,
            storage_client=storage_client,
            node_name=NODE_NAME,
        )
        if result.get("duplicate"):
            report_vote_duplicate(
                result["poll"],
                result["vote_id"],
                node_name=NODE_NAME,
                client_getter=_get_checker_client,
                bg_tasks=_bg_checker_tasks,
            )
        return result
    except VoteValidationError as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.error, "detail": exc.detail},
        )
    except QuorumNotMet as exc:
        return Response(
            status_code=503,
            content=json.dumps({
                "error": "quorum_unavailable",
                "detail": str(exc),
                "acks": len(exc.nodes_answered),
                "nodes_answered": exc.nodes_answered,
                "quorum_needed": exc.quorum_needed,
                "quorum_met": False,
                "served_by": NODE_NAME,
            }),
            media_type="application/json",
        )


@app.get("/poll/{poll}/results")
@app.get("/poll/{poll}/results/")
async def get_poll_results(poll: str, response: Response):
    try:
        result, cache_status = await compute_poll_results(
            poll,
            storage_client=storage_client,
            cache_client=cache_client,
            node_name=NODE_NAME,
            cache_ttl_s=1.0,
        )
        response.headers["X-Cache"] = cache_status
        return result
    except VoteValidationError as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.error, "detail": exc.detail},
        )
    except QuorumNotMet as exc:
        return Response(
            status_code=503,
            content=json.dumps({
                "error": "quorum_unavailable",
                "detail": str(exc),
                "acks": len(exc.nodes_answered),
                "nodes_answered": exc.nodes_answered,
                "quorum_needed": exc.quorum_needed,
                "quorum_met": False,
                "served_by": NODE_NAME,
            }),
            media_type="application/json",
        )


# ---------------------------------------------------------------------------
# Attack Arena Endpoints (P33)
# ---------------------------------------------------------------------------

@app.get("/arena/attack/{attack_type}")
@app.get("/arena/attack/{attack_type}/")
@app.post("/arena/attack/{attack_type}")
@app.post("/arena/attack/{attack_type}/")
async def arena_attack(attack_type: str, request: Request):
    return await execute_arena_attack(
        attack_type,
        request,
        node_name=NODE_NAME,
        tenant_auth=tenant_auth,
        tenant_limiter=tenant_limiter,
        fairness_limiter=arena_fairness_limiter,
        report_block=_report_attack_blocked,
        client_getter=_get_checker_client,
    )
