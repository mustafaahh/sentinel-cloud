import os
import time
from fastapi import FastAPI, Request
from starlette.middleware.base import BaseHTTPMiddleware

NODE_NAME = os.getenv("NODE_NAME", "api-unknown")
ZONE = os.getenv("ZONE", "zone-unknown")
START_TIME = time.time()

app = FastAPI(title="Sentinel Cloud API")


@app.middleware("http")
async def add_x_node_header(request: Request, call_next):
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
    }


@app.get("/whoami")
@app.get("/whoami/")
def whoami():
    return {
        "node": NODE_NAME,
        "zone": ZONE,
    }
