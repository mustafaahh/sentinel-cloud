"""Worker polling, heartbeats, cancellation checks, and logging for Batch Worker (P23/P24)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable

import httpx

from sentinel_common.fsclient import FSClient

from .mapper import (
    CancelledTaskError,
    IntermediateStore,
    MissingMapOutputsError,
    execute_map_task,
    execute_reduce_task,
)


class _JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage(),
            }
        )


def configure_logging() -> None:
    """Configure one-line JSON logging for Batch Worker."""
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonLogFormatter())
    root = logging.getLogger("batch_worker")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    root.propagate = False


logger = logging.getLogger("batch_worker.main")


async def send_worker_heartbeat_once(
    client: httpx.AsyncClient,
    master_url: str,
    node_name: str,
    zone: str,
    running_tasks: int = 0,
    cancelled_attempts: set[str] | None = None,
) -> bool:
    """Send a single heartbeat from batch-worker to batch-master."""
    payload = {"worker": node_name, "zone": zone, "running_tasks": running_tasks}
    try:
        resp = await client.post(f"{master_url.rstrip('/')}/heartbeat", json=payload)
        if resp.status_code == 200 and cancelled_attempts is not None:
            for cid in resp.json().get("cancel_tasks", []):
                cancelled_attempts.add(str(cid))
        return resp.status_code == 200
    except Exception as exc:
        logger.debug("Worker heartbeat to %s failed: %s", master_url, exc)
        return False


async def _fetch_zone_servers(
    client: httpx.AsyncClient,
    fs_master_url: str,
    zone: str,
    zone_cache: dict[str, Any] | None = None,
    ttl_s: float = 15.0,
) -> set[str]:
    now = time.monotonic()
    if zone_cache is not None:
        cached = zone_cache.get(zone)
        if cached is not None and (now - cached[0]) < ttl_s:
            return cached[1]
    try:
        resp = await client.get(f"{fs_master_url.rstrip('/')}/cluster")
        if resp.status_code == 200:
            servers = {
                s["server"]
                for s in resp.json().get("servers", [])
                if s.get("zone") == zone and s.get("state") == "alive"
            }
            if zone_cache is not None:
                zone_cache[zone] = (now, servers)
            return servers
    except Exception:
        pass
    return set()


def _make_cancel_checker(
    master_url: str,
    task_id: str,
    attempt_id: str | None,
    cancelled_attempts: set[str],
    master_transport: httpx.AsyncBaseTransport | None,
    min_poll_interval_s: float = 0.5,
) -> Callable[[], bool]:
    """Check local cancel set immediately and poll master /status at most every 0.5s."""
    last_checked = [time.monotonic()]

    def _is_cancelled() -> bool:
        if attempt_id and attempt_id in cancelled_attempts:
            return True
        if master_transport is not None:
            return False
        now = time.monotonic()
        if (now - last_checked[0]) < min_poll_interval_s:
            return False
        last_checked[0] = now
        try:
            params = {"attempt_id": attempt_id} if attempt_id else {}
            with httpx.Client(timeout=httpx.Timeout(2.0, connect=1.0)) as c:
                resp = c.get(f"{master_url}/tasks/{task_id}/status", params=params)
                if resp.status_code == 200 and resp.json().get("active") is False:
                    if attempt_id:
                        cancelled_attempts.add(attempt_id)
                    return True
        except Exception:
            pass
        return False

    return _is_cancelled


async def poll_and_run_once(
    master_client: httpx.AsyncClient,
    master_url: str,
    fs_client: FSClient,
    inter_store: IntermediateStore,
    node_name: str,
    zone: str,
    worker_port: int,
    fs_master_url: str,
    state_counters: dict[str, int] | None = None,
    cancelled_attempts: set[str] | None = None,
    inter_transport: httpx.BaseTransport | None = None,
    master_transport: httpx.AsyncBaseTransport | None = None,
    zone_cache: dict[str, Any] | None = None,
    inter_client: httpx.Client | None = None,
) -> bool:
    """Pull one map or reduce task from batch-master, run it, and report outcome."""
    base = master_url.rstrip("/")
    try:
        resp = await master_client.get(
            f"{base}/tasks/next", params={"worker": node_name, "zone": zone}
        )
        if resp.status_code != 200:
            return False
        task = resp.json().get("task")
    except Exception as exc:
        logger.debug("Failed to poll %s/tasks/next: %s", base, exc)
        return False

    if not task:
        return False

    task_id = str(task["task_id"])
    attempt_id = task.get("attempt_id")
    task_type = str(task.get("task_type", "map")).lower()
    cancel_set = cancelled_attempts if cancelled_attempts is not None else set()

    if state_counters is not None:
        state_counters["running_tasks"] = 1
    try:
        if task_type == "reduce":
            cancel_fn = _make_cancel_checker(
                base, task_id, attempt_id, cancel_set, master_transport
            )
            red_res = await asyncio.to_thread(
                execute_reduce_task,
                task,
                fs_client,
                node_name,
                inter_transport,
                None,
                cancel_fn,
                time.time,
                inter_client,
            )
            done_payload: dict[str, Any] = {
                "outputs": red_res["outputs"],
                "worker": node_name,
                "attempt_id": attempt_id,
                "shuffle_start_ts": red_res["shuffle_start_ts"],
                "shuffle_end_ts": red_res["shuffle_end_ts"],
                "reduce_start_ts": red_res["reduce_start_ts"],
                "reduce_end_ts": red_res["reduce_end_ts"],
            }
        else:
            pref_servers = await _fetch_zone_servers(
                master_client, fs_master_url, zone, zone_cache=zone_cache
            )
            outputs = await asyncio.to_thread(
                execute_map_task,
                task,
                fs_client,
                inter_store,
                node_name,
                worker_port,
                pref_servers or None,
            )
            done_payload = {
                "outputs": outputs,
                "worker": node_name,
                "attempt_id": attempt_id,
            }

        if attempt_id and attempt_id in cancel_set:
            logger.info("Skipping /done for cancelled attempt %s", attempt_id)
            return True

        done_resp = await master_client.post(f"{base}/tasks/{task_id}/done", json=done_payload)
        accepted = True
        if done_resp.status_code == 200:
            accepted = bool(done_resp.json().get("accepted", True))
        if state_counters is not None and accepted:
            state_counters["completed_tasks"] += 1
        logger.info("Completed %s (type=%s, attempt=%s)", task_id, task_type, attempt_id)
    except CancelledTaskError as exc:
        logger.info("Cancelled %s (%s): %s", task_id, attempt_id, exc)
    except MissingMapOutputsError as exc:
        logger.warning("Task %s missing map outputs: %s", task_id, exc)
        try:
            await master_client.post(
                f"{base}/tasks/{task_id}/failed",
                json={
                    "error": str(exc),
                    "worker": node_name,
                    "attempt_id": attempt_id,
                    "missing_map_tasks": exc.missing_map_tasks,
                    "unreachable_workers": exc.unreachable_workers,
                },
            )
        except Exception:
            pass
    except Exception as exc:
        logger.warning("Task %s failed: %s", task_id, exc)
        try:
            await master_client.post(
                f"{base}/tasks/{task_id}/failed",
                json={"error": str(exc), "worker": node_name, "attempt_id": attempt_id},
            )
        except Exception:
            pass
    finally:
        if state_counters is not None:
            state_counters["running_tasks"] = 0
    return True
