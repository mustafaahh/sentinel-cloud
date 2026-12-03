import asyncio
import json
import os
import random
import sys
import threading
import time
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel
from prometheus_client import (
    Counter,
    Histogram,
    Gauge,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

# Allow importing quorum module (in container: ./quorum.py; locally: services/api/app/quorum.py)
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
    else:
        _cpu_burn_stop_event.set()
        _cpu_burn_thread = None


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


# Quorum storage client & Redis cache client (singletons)
storage_client = StorageClient(node_name=NODE_NAME, zone=ZONE)
cache_client = CacheClient(node_name=NODE_NAME)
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
    # Start background config, cache config, and partition pollers
    poller_task = asyncio.create_task(poll_config_loop())
    cache_poller_task = asyncio.create_task(poll_cache_config_loop())
    partition_task = asyncio.create_task(poll_partition_loop())
    yield
    poller_task.cancel()
    cache_poller_task.cancel()
    partition_task.cancel()
    for t in list(_bg_checker_tasks):
        t.cancel()
    _bg_checker_tasks.clear()
    if _checker_client is not None and not _checker_client.is_closed:
        await _checker_client.aclose()
    await cache_client.close()
    await storage_client.close()


app = FastAPI(title="Sentinel Cloud API", lifespan=lifespan)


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


@app.put("/kv/{key}")
async def kv_put(key: str, request: Request):
    ts_start = time.time()
    val = ""
    try:
        body = await request.json()
        if isinstance(body, dict):
            val = str(body.get("value", ""))
        else:
            val = str(body)
    except Exception:
        raw_body = await request.body()
        val = raw_body.decode(errors="replace")

    try:
        result = await storage_client.put(key, val)
        await cache_client.invalidate(key)
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=key,
            value=val,
            version=result.get("version"),
            ok=True,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
            cached=False,
        )
        return result
    except QuorumNotMet as exc:
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=key,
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
    except Exception as exc:
        ts_end = time.time()
        _report_checker_op(
            op="put",
            key=key,
            value=val,
            version=None,
            ok=False,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
        )
        raise


@app.get("/kv/{key}")
async def kv_get(key: str, response: Response):
    ts_start = time.time()
    try:
        result, cache_status = await cache_client.get_or_fetch(
            key, lambda: storage_client.get(key)
        )
        response.headers["X-Cache"] = cache_status
        ts_end = time.time()
        _report_checker_op(
            op="get",
            key=key,
            value=result.get("value"),
            version=result.get("version"),
            ok=True,
            ts_start=ts_start,
            ts_end=ts_end,
            node=NODE_NAME,
            cached=(cache_status == "HIT"),
        )
        return result
    except QuorumNotMet as exc:
        ts_end = time.time()
        _report_checker_op(
            op="get",
            key=key,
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
    except Exception as exc:
        ts_end = time.time()
        _report_checker_op(
            op="get",
            key=key,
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
