"""Live Vote lab runner (batch voting, continuous bots, consensus replica inspection) (P39)."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import random
import sys
import time
from typing import Any, Awaitable, Callable, Optional
import uuid

import httpx

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_polls_config  # noqa: E402


def default_gateway_url() -> str:
    env_url = os.getenv("GATEWAY_URL", "").strip()
    if env_url:
        return env_url.rstrip("/")
    return "http://sentinel-gateway:8080" if os.path.isdir("/data") else "http://localhost:8080"


class VoteLabManager:
    """Drives live vote batches, continuous vote bots, and consensus state inspection."""

    def __init__(
        self,
        *,
        vote_tracker: Any,
        storage_overview_fetcher: Callable[[], Awaitable[dict[str, Any]]],
        partition_getter: Callable[[], dict[str, Any]],
        storage_config_getter: Callable[[], dict[str, Any]],
        node_getter: Callable[[], dict[str, Any]],
        gateway_url_getter: Callable[[], str] = default_gateway_url,
    ) -> None:
        self.vote_tracker = vote_tracker
        self.storage_overview_fetcher = storage_overview_fetcher
        self.partition_getter = partition_getter
        self.storage_config_getter = storage_config_getter
        self.node_getter = node_getter
        self.gateway_url_getter = gateway_url_getter
        self._bots_enabled = False
        self._bots_poll = "demo"
        self._bots_cast = 0
        self._bots_task: Optional[asyncio.Task[Any]] = None
        self._batch_tasks: set[asyncio.Task[Any]] = set()
        self._last_poll_data: dict[str, dict[str, Any]] = {}

    def _build_replicas(self, storage_ov: dict[str, Any], partition: dict[str, Any]) -> list[dict[str, Any]]:
        labels = [("storage-1", "Replica A"), ("storage-2", "Replica B"), ("storage-3", "Replica C")]
        part_active = bool(partition.get("active"))
        groups = partition.get("groups") or []
        side0_reachable = set(groups[0]) if part_active and groups else {"storage-1", "storage-2", "storage-3"}
        nodes_map = self.node_getter()
        ov_nodes = storage_ov.get("nodes") or {}
        out: list[dict[str, Any]] = []
        for sname, label in labels:
            node_obj = nodes_map.get(sname)
            ov_entry = ov_nodes.get(sname) or {}
            raw_state = str(ov_entry.get("state") or getattr(node_obj, "state", "healthy"))
            reachable = (not part_active) or (sname in side0_reachable)
            healthy_node = raw_state == "healthy" and reachable
            status = "isolated" if (raw_state == "healthy" and not reachable) else raw_state
            out.append({
                "node": sname,
                "label": label,
                "zone": getattr(node_obj, "zone", "zone-a"),
                "state": status,
                "reachable": healthy_node,
                "latency_ms": round(float(getattr(node_obj, "last_latency_ms", 0.0) or 0.0), 2),
                "key_count": int(ov_entry.get("key_count", 0) or 0),
                "writes": int((ov_entry.get("stats") or {}).get("writes", 0) or 0),
            })
        return out

    async def get_results(self, poll: str = "demo") -> dict[str, Any]:
        """Fetch poll counts, storage quorum config, partition state, and A/B/C replica health."""
        polls = get_polls_config()
        poll_cfg = polls.get(poll) or {
            "question": "Which cloud capability matters most?",
            "options": ["Self-healing", "Zero-loss storage", "Auto-scaling", "DDoS defence"],
        }
        gw = self.gateway_url_getter()
        poll_data: dict[str, Any] = {
            "poll": poll,
            "question": poll_cfg["question"],
            "options": list(poll_cfg["options"]),
            "counts": {o: 0 for o in poll_cfg["options"]},
            "total": 0,
            "acks": 0,
            "nodes_answered": [],
            "quorum_met": False,
            "stale": False,
            "served_by": "unavailable",
        }
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(2.5, connect=0.8)) as client:
                resp = await client.get(f"{gw}/poll/{poll}/results")
                if resp.status_code == 200:
                    poll_data = resp.json()
                    self._last_poll_data[poll] = dict(poll_data)
                elif poll in self._last_poll_data:
                    cached_poll = dict(self._last_poll_data[poll])
                    cached_poll["quorum_met"] = False
                    cached_poll["stale"] = True
                    poll_data = cached_poll
        except Exception:
            if poll in self._last_poll_data:
                cached_poll = dict(self._last_poll_data[poll])
                cached_poll["quorum_met"] = False
                cached_poll["stale"] = True
                poll_data = cached_poll
        storage_ov, partition = await asyncio.gather(
            self.storage_overview_fetcher(),
            asyncio.to_thread(self.partition_getter),
        )
        storage_cfg = self.storage_config_getter()
        replicas = self._build_replicas(storage_ov, partition)
        if not poll_data.get("nodes_answered"):
            poll_data["acks"] = sum(1 for r in replicas if r["reachable"])
        return {
            **poll_data,
            "bots_enabled": self._bots_enabled,
            "bots_cast": self._bots_cast,
            "active_batches": len(self._batch_tasks),
            "storage_config": storage_cfg,
            "partition": partition,
            "replicas": replicas,
        }

    async def _submit_single_vote(
        self, client: httpx.AsyncClient, gw: str, poll: str, option: str, voter: str, vote_id: str, retry_window_s: float
    ) -> None:
        deadline = time.monotonic() + retry_window_s
        backoff_s = 0.25
        try:
            while time.monotonic() < deadline:
                try:
                    resp = await client.post(
                        f"{gw}/vote",
                        json={"poll": poll, "option": option, "voter": voter, "vote_id": vote_id},
                    )
                    if resp.status_code == 200:
                        return
                    if resp.status_code < 500 and resp.status_code not in (408, 429):
                        return
                except Exception:
                    pass
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                await asyncio.sleep(min(rem, backoff_s + random.uniform(0.0, 0.1)))
                backoff_s = min(4.0, backoff_s * 1.8)
        finally:
            try:
                await self.vote_tracker.mark_finished(poll, vote_id=vote_id)
            except Exception:
                pass

    async def cast_batch(self, poll: str = "demo", count: int = 50, retry_window_s: float = 120.0) -> dict[str, Any]:
        """Record intents and cast a parallel batch of votes with automatic retry."""
        polls = get_polls_config()
        if poll not in polls:
            raise ValueError(f"Unknown poll '{poll}'")
        options = list(polls[poll]["options"])
        safe_count = max(1, min(200, int(count)))
        batch_id = uuid.uuid4().hex[:6]
        vote_ids = [f"lab-{batch_id}-{i:03d}" for i in range(safe_count)]
        for vid in vote_ids:
            await self.vote_tracker.record_intent(poll, vid, retry_window_s=retry_window_s)

        async def _runner() -> None:
            gw = self.gateway_url_getter()
            sem = asyncio.Semaphore(20)
            async with httpx.AsyncClient(timeout=httpx.Timeout(4.0, connect=1.0)) as client:
                async def _one(idx: int, vid: str) -> None:
                    async with sem:
                        await self._submit_single_vote(
                            client, gw, poll, options[idx % len(options)], f"lab-bot-{idx % 12}", vid, retry_window_s
                        )
                await asyncio.gather(*(_one(i, vid) for i, vid in enumerate(vote_ids)))

        task = asyncio.create_task(_runner())
        self._batch_tasks.add(task)
        task.add_done_callback(self._batch_tasks.discard)
        return {"status": "started", "poll": poll, "count": safe_count, "batch_id": batch_id}

    async def set_bots(self, enabled: bool, poll: str = "demo", rate_per_s: float = 4.0) -> dict[str, Any]:
        """Toggle continuous background vote traffic with retry-until-stored."""
        self._bots_enabled = bool(enabled)
        self._bots_poll = poll
        if self._bots_task and not self._bots_task.done():
            self._bots_task.cancel()
            self._bots_task = None
        if not self._bots_enabled:
            return {"bots_enabled": False, "bots_cast": self._bots_cast, "poll": poll}

        polls = get_polls_config()
        options = list((polls.get(poll) or {}).get("options") or ["Self-healing"])
        interval_s = max(0.15, 1.0 / max(0.5, float(rate_per_s)))

        async def _bot_loop() -> None:
            gw = self.gateway_url_getter()
            async with httpx.AsyncClient(timeout=httpx.Timeout(3.5, connect=0.8)) as client:
                while self._bots_enabled:
                    vid = f"bot-{uuid.uuid4().hex[:10]}"
                    opt = random.choice(options)
                    try:
                        await self.vote_tracker.record_intent(poll, vid, retry_window_s=90.0)
                        self._bots_cast += 1
                        t = asyncio.create_task(
                            self._submit_single_vote(client, gw, poll, opt, f"auto-{vid[:6]}", vid, 90.0)
                        )
                        self._batch_tasks.add(t)
                        t.add_done_callback(self._batch_tasks.discard)
                    except Exception:
                        pass
                    await asyncio.sleep(interval_s)

        self._bots_task = asyncio.create_task(_bot_loop())
        return {"bots_enabled": True, "bots_cast": self._bots_cast, "poll": poll}

    def reset_state(self) -> None:
        """Reset Vote Lab cached poll results and bot vote counter."""
        self._bots_cast = 0
        self._last_poll_data.clear()

    async def stop_all(self) -> None:
        """Stop continuous bots and cancel active batch retry tasks."""
        self._bots_enabled = False
        if self._bots_task and not self._bots_task.done():
            self._bots_task.cancel()
        self._bots_task = None
        for t in list(self._batch_tasks):
            if not t.done():
                t.cancel()
        self._batch_tasks.clear()
