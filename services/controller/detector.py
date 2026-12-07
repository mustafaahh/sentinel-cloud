"""
Sentinel Cloud - Failure Detector State Machine.

Pure functions for node health evaluation and state transitions.
States:
- 'starting': Initial state when a container is launched. Transitions to 'healthy' when ready is True.
- 'healthy': Fully operational. Transitions to 'suspect' after 2 consecutive missed checks.
- 'suspect': Under observation. One successful check returns it to 'healthy'. Transitions to 'failed' after 3 consecutive missed checks.
- 'failed': Terminal failed state triggering replacement.
"""

import json
import os
import time
from typing import Optional
import urllib.error
import urllib.request


def check_node_health(name: str, role: str = "api", port: Optional[int] = None) -> tuple[bool, bool, float]:
    """Check health of a node (8000 api, 7000 storage, 7200 chunk, 7310 worker, 80/8000/3000 app)."""
    if role == "app":
        resolved_port = int(port) if port is not None else int(os.getenv("APP_PORT", "80"))
        url = f"http://{name}:{resolved_port}/"
        t0 = time.time()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Sentinel-Controller"})
            with urllib.request.urlopen(req, timeout=0.8) as resp:
                latency = (time.time() - t0) * 1000.0
                if 200 <= resp.status < 400:
                    return True, True, latency
                return False, False, latency
        except urllib.error.HTTPError as err:
            latency = (time.time() - t0) * 1000.0
            if resolved_port != 80 and err.code < 500:
                return True, True, latency
            return False, False, latency
        except Exception:
            latency = (time.time() - t0) * 1000.0
            return False, False, latency

    if role == "storage":
        port = int(os.getenv("STORAGE_PORT", "7000"))
    elif role == "chunk":
        port = int(os.getenv("CHUNK_PORT", "7200"))
    elif role == "worker":
        port = int(os.getenv("WORKER_PORT", "7310"))
    else:
        port = int(os.getenv("API_PORT", "8000"))
    url = f"http://{name}:{port}/health"
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Sentinel-Controller"})
        with urllib.request.urlopen(req, timeout=0.8) as resp:
            latency = (time.time() - t0) * 1000.0
            if resp.status == 200:
                data = json.loads(resp.read().decode())
                ready = bool(data.get("ready", True))
                return True, ready, latency
            return False, False, latency
    except Exception:
        latency = (time.time() - t0) * 1000.0
        return False, False, latency


def failure_detector(current_state: str, consecutive_failures: int, ready: bool = False) -> str:
    """
    Pure failure detector transition function based on current state, consecutive failures, and readiness.

    Rules:
    - starting becomes healthy when ready is true
    - healthy becomes suspect after 2 missed checks in a row
    - suspect becomes failed after 3
    - one success returns suspect to healthy
    - one missed check must never mark a node failed
    """
    if current_state == "starting":
        if ready and consecutive_failures == 0:
            return "healthy"
        return "starting"

    if current_state == "healthy":
        if consecutive_failures >= 2:
            return "suspect"
        return "healthy"

    if current_state == "suspect":
        if consecutive_failures == 0:
            return "healthy"
        if consecutive_failures >= 3:
            return "failed"
        return "suspect"

    if current_state == "failed":
        if consecutive_failures == 0 and ready:
            return "healthy"
        return "failed"

    return current_state


def evaluate_step(current_state: str, consecutive_failures: int, success: bool, ready: bool = False) -> tuple[str, int]:
    """
    Evaluates a single check step, updating consecutive failures and returning (next_state, new_consecutive_failures).
    """
    if success:
        new_failures = 0
        if current_state == "starting":
            next_state = "healthy" if ready else "starting"
        elif current_state in ("healthy", "suspect"):
            next_state = "healthy"
        elif current_state == "failed":
            next_state = "healthy" if ready else "failed"
        else:
            next_state = current_state
        return next_state, new_failures
    else:
        new_failures = consecutive_failures + 1
        if current_state == "healthy":
            next_state = "suspect" if new_failures >= 2 else "healthy"
        elif current_state == "suspect":
            next_state = "failed" if new_failures >= 3 else "suspect"
        else:
            next_state = current_state
        return next_state, new_failures
