import asyncio
import os
import random
import threading
import time
from typing import Optional
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel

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


class ChaosConfig(BaseModel):
    delay_ms: Optional[int] = None
    drop_pct: Optional[float] = None
    cpu_burn: Optional[bool] = None


app = FastAPI(title="Sentinel Cloud API")


@app.middleware("http")
async def chaos_and_header_middleware(request: Request, call_next):
    path = request.url.path.rstrip("/")
    # Never delay or drop /health or /chaos
    if path not in ("/health", "/chaos"):
        # Check drop_pct
        drop_pct = chaos_state.get("drop_pct", 0.0)
        if drop_pct > 0 and random.uniform(0, 100) < drop_pct:
            resp = Response(status_code=503, content="Service Unavailable (Chaos)")
            resp.headers["X-Node"] = NODE_NAME
            return resp

        # Check delay_ms
        delay_ms = chaos_state.get("delay_ms", 0)
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

    response = await call_next(request)
    response.headers["X-Node"] = NODE_NAME
    return response


@app.get("/health")
@app.get("/health/")
def health():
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
def whoami():
    return {
        "node": NODE_NAME,
        "zone": ZONE,
        "time": time.time(),
    }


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
