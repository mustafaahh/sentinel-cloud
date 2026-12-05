"""Vote intent & zero-loss integrity tracker for Sentinel Controller (P32)."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Awaitable, Callable, Optional

import httpx

_common = str(Path(__file__).resolve().parent.parent / "common")
if os.path.isdir(_common) and _common not in sys.path:
    sys.path.insert(0, _common)
_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if os.path.isdir(_root_common) and _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.config import get_polls_config  # noqa: E402
from vote_store import (  # noqa: E402
    VoteIntent,
    append_vote_log,
    load_vote_log,
    resolve_vote_log_path,
)

try:
    from storage_lab import _node_url, get_storage_nodes
except ImportError:
    from app.storage_lab import _node_url, get_storage_nodes  # type: ignore[no-redef]

logger = logging.getLogger("controller.vote_integrity")

POLL_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
VOTE_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,128}$")


class VoteIntegrityError(Exception):
    """Domain error with HTTP status code for vote integrity operations."""

    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = int(status_code)
        self.detail = str(detail)
        super().__init__(self.detail)


class VoteIntegrityTracker:
    """Tracks intended votes and reconciles them against storage nodes."""

    def __init__(
        self,
        *,
        config_path: Optional[str | Path] = None,
        storage_nodes: Optional[list[str]] = None,
        stored_ids_fetcher: Optional[Callable[[str], Awaitable[tuple[set[str], int]]]] = None,
        default_retry_window_s: float = 120.0,
        log_path: Optional[str | Path] = None,
        persist: bool = True,
    ) -> None:
        self.config_path = config_path
        self.storage_nodes = storage_nodes
        self.stored_ids_fetcher = stored_ids_fetcher
        self.default_retry_window_s = float(default_retry_window_s)
        self.persist = persist
        self.log_path = resolve_vote_log_path(log_path) if persist else None
        self._intents: dict[str, dict[str, VoteIntent]] = {}
        self._duplicates_rejected: dict[str, int] = {}
        self._lock = asyncio.Lock()
        if self.persist:
            load_vote_log(self.log_path, self._intents, self._duplicates_rejected, self.default_retry_window_s)

    def _append_log(self, entry: dict[str, Any]) -> None:
        if self.persist:
            append_vote_log(self.log_path, entry)

    def _validate_poll(self, poll: Optional[str]) -> str:
        clean = str(poll or "").strip()
        if not POLL_ID_PATTERN.fullmatch(clean):
            raise VoteIntegrityError(400, "Invalid poll identifier")
        polls = get_polls_config(self.config_path)
        if clean not in polls:
            raise VoteIntegrityError(404, f"Poll '{clean}' not found")
        return clean

    @staticmethod
    def _validate_vote_id(vote_id: Optional[str]) -> str:
        clean = str(vote_id or "").strip()
        if not VOTE_ID_PATTERN.fullmatch(clean):
            raise VoteIntegrityError(400, "Invalid vote_id: must match ^[a-zA-Z0-9_.-]{1,128}$")
        return clean

    async def record_intent(
        self,
        poll: str,
        vote_id: str,
        *,
        retry_window_s: Optional[float] = None,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Record an intended vote before submission to /vote."""
        clean_poll = self._validate_poll(poll)
        clean_vid = self._validate_vote_id(vote_id)
        ts_now = float(now if now is not None else time.time())
        window = max(1.0, float(retry_window_s if retry_window_s is not None else self.default_retry_window_s))

        async with self._lock:
            poll_intents = self._intents.setdefault(clean_poll, {})
            if clean_vid not in poll_intents:
                poll_intents[clean_vid] = VoteIntent(
                    poll=clean_poll,
                    vote_id=clean_vid,
                    created_at=ts_now,
                    retry_window_s=window,
                )
                self._append_log({
                    "op": "intent",
                    "poll": clean_poll,
                    "vote_id": clean_vid,
                    "created_at": ts_now,
                    "retry_window_s": window,
                })
            intended_count = len(poll_intents)

        return {
            "status": "recorded",
            "poll": clean_poll,
            "vote_id": clean_vid,
            "intended": intended_count,
        }

    async def record_duplicate(self, poll: str, vote_id: str) -> dict[str, Any]:
        """Increment duplicate-rejected counter for a poll."""
        clean_poll = self._validate_poll(poll)
        clean_vid = self._validate_vote_id(vote_id)
        async with self._lock:
            self._duplicates_rejected[clean_poll] = self._duplicates_rejected.get(clean_poll, 0) + 1
            dups = self._duplicates_rejected[clean_poll]
            self._append_log({"op": "dup", "poll": clean_poll, "vote_id": clean_vid})
        return {"status": "recorded", "poll": clean_poll, "duplicates_rejected": dups}

    async def mark_finished(
        self, poll: str, vote_id: Optional[str] = None
    ) -> dict[str, Any]:
        """Mark retries finished for one vote_id or all intents on a poll."""
        clean_poll = self._validate_poll(poll)
        async with self._lock:
            poll_intents = self._intents.get(clean_poll, {})
            if vote_id is not None:
                clean_vid = self._validate_vote_id(vote_id)
                if clean_vid in poll_intents:
                    poll_intents[clean_vid].retries_finished = True
                self._append_log({"op": "finish", "poll": clean_poll, "vote_id": clean_vid})
            else:
                for intent in poll_intents.values():
                    intent.retries_finished = True
                self._append_log({"op": "finish", "poll": clean_poll, "vote_id": None})
        return {"status": "finished", "poll": clean_poll, "vote_id": vote_id}

    async def reset(self, poll: Optional[str] = None) -> dict[str, Any]:
        """Clear recorded vote intents and duplicate counts."""
        async with self._lock:
            if poll:
                clean_poll = str(poll).strip()
                self._intents.pop(clean_poll, None)
                self._duplicates_rejected.pop(clean_poll, None)
                self._append_log({"op": "reset", "poll": clean_poll})
            else:
                self._intents.clear()
                self._duplicates_rejected.clear()
                self._append_log({"op": "reset", "poll": None})
        return {"status": "reset", "poll": poll}

    async def _fetch_stored_vote_ids(self, poll: str) -> tuple[set[str], int]:
        """Query storage nodes via GET /store?prefix=vote:<poll>: and return union of vote_ids."""
        if self.stored_ids_fetcher is not None:
            return await self.stored_ids_fetcher(poll)

        target_nodes = list(self.storage_nodes or get_storage_nodes())
        prefix = f"vote:{poll}:"

        async def _one_node(node: str, client: httpx.AsyncClient) -> set[str] | None:
            found: set[str] = set()
            after_key: Optional[str] = None
            try:
                while True:
                    params: dict[str, Any] = {"prefix": prefix, "limit": 1000}
                    if after_key is not None:
                        params["after_key"] = after_key
                    resp = await client.get(_node_url(node, "/store"), params=params)
                    if resp.status_code != 200:
                        return None
                    batch = resp.json().get("keys", [])
                    if not batch:
                        break
                    for item in batch:
                        key = str(item.get("key", ""))
                        if key.startswith(prefix):
                            found.add(key[len(prefix):])
                    if len(batch) < 1000:
                        break
                    after_key = str(batch[-1]["key"])
                return found
            except Exception as exc:
                logger.debug("Vote integrity query failed for %s: %s", node, exc)
                return None

        async with httpx.AsyncClient(timeout=httpx.Timeout(2.5, connect=0.5)) as client:
            results = await asyncio.gather(*(_one_node(n, client) for n in target_nodes))

        stored_ids: set[str] = set()
        answered = 0
        for res in results:
            if res is not None:
                answered += 1
                stored_ids.update(res)
        return stored_ids, answered

    async def get_integrity(
        self,
        poll: str,
        *,
        settled: bool = False,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Compute intended, stored, lost, duplicates_rejected, and pending counts."""
        clean_poll = self._validate_poll(poll)
        async with self._lock:
            intents_snapshot = dict(self._intents.get(clean_poll, {}))
            dups = self._duplicates_rejected.get(clean_poll, 0)

        stored_ids, answered = await self._fetch_stored_vote_ids(clean_poll)
        ts_now = float(now if now is not None else time.time())

        pending = 0
        lost = 0
        for vid, intent in intents_snapshot.items():
            if vid not in stored_ids:
                if settled or intent.retries_finished or (ts_now - intent.created_at) >= intent.retry_window_s:
                    lost += 1
                else:
                    pending += 1

        return {
            "poll": clean_poll,
            "intended": len(intents_snapshot),
            "stored": len(stored_ids),
            "lost": lost,
            "duplicates_rejected": dups,
            "pending": pending,
            "storage_nodes_answered": answered,
        }
