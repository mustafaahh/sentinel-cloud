"""Zero-loss quorum voting logic and cached poll aggregation for API nodes (P32)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Optional

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

_container_dir = str(Path(__file__).resolve().parent)
if _container_dir not in sys.path:
    sys.path.insert(0, _container_dir)

from sentinel_common.config import get_polls_config  # noqa: E402
from sentinel_common.service_auth import get_service_auth_headers  # noqa: E402

POLL_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
VOTE_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,128}$")

_POLLS_CACHE: tuple[dict[str, dict[str, Any]], float] | None = None


def _get_cached_polls(config_path: str | Path | None = None) -> dict[str, dict[str, Any]]:
    global _POLLS_CACHE
    if config_path is not None:
        return get_polls_config(config_path)
    now = time.monotonic()
    if _POLLS_CACHE is not None and now < _POLLS_CACHE[1]:
        return _POLLS_CACHE[0]
    polls = get_polls_config(None)
    _POLLS_CACHE = (polls, now + 2.0)
    return polls


class VoteValidationError(Exception):
    """Raised when a vote or poll request has invalid inputs or unknown poll."""

    def __init__(self, status_code: int, error: str, detail: str) -> None:
        self.status_code = int(status_code)
        self.error = str(error)
        self.detail = str(detail)
        super().__init__(self.detail)


def get_poll_definition(
    poll: str, config_path: str | Path | None = None
) -> dict[str, Any]:
    """Look up a poll definition from config.yaml or raise 400/404."""
    clean_poll = str(poll or "").strip()
    if not POLL_ID_PATTERN.fullmatch(clean_poll):
        raise VoteValidationError(400, "invalid_poll", "Invalid poll identifier")
    polls = _get_cached_polls(config_path)
    poll_cfg = polls.get(clean_poll)
    if poll_cfg is None:
        raise VoteValidationError(404, "poll_not_found", f"Poll '{clean_poll}' not found")
    return poll_cfg


def validate_vote_payload(
    poll: Any,
    option: Any,
    voter: Any,
    vote_id: Any,
    config_path: str | Path | None = None,
) -> tuple[str, str, str, str, dict[str, Any]]:
    """Validate POST /vote inputs against configured poll options."""
    if not isinstance(poll, str) or not poll.strip():
        raise VoteValidationError(400, "invalid_poll", "Field 'poll' must be a non-empty string")
    clean_poll = poll.strip()
    poll_cfg = get_poll_definition(clean_poll, config_path=config_path)

    if not isinstance(option, str) or not option.strip():
        raise VoteValidationError(400, "invalid_option", "Field 'option' must be a non-empty string")
    clean_option = option.strip()
    if clean_option not in poll_cfg["options"]:
        raise VoteValidationError(
            400,
            "invalid_option",
            f"Option '{clean_option}' is not valid for poll '{clean_poll}'",
        )

    if not isinstance(vote_id, str) or not VOTE_ID_PATTERN.fullmatch(vote_id.strip()):
        raise VoteValidationError(
            400,
            "invalid_vote_id",
            "Field 'vote_id' must match ^[a-zA-Z0-9_.-]{1,128}$",
        )
    clean_vote_id = vote_id.strip()

    clean_voter = "anonymous"
    if isinstance(voter, str) and voter.strip():
        clean_voter = voter.strip()[:64]

    return clean_poll, clean_option, clean_voter, clean_vote_id, poll_cfg


def extract_vote_option(raw_value: Any) -> str:
    """Extract option string from JSON-encoded vote record or plain text."""
    if not isinstance(raw_value, str):
        return ""
    stripped = raw_value.strip()
    if stripped.startswith("{"):
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict) and parsed.get("option"):
                return str(parsed["option"]).strip()
        except Exception:
            pass
    return stripped


async def submit_vote(
    *,
    poll: Any,
    option: Any,
    voter: Any,
    vote_id: Any,
    storage_client: Any,
    node_name: str,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Store a vote idempotently under vote:<poll>:<vote_id> via quorum."""
    clean_poll, clean_option, clean_voter, clean_vote_id, _ = validate_vote_payload(
        poll, option, voter, vote_id, config_path=config_path
    )
    key = f"vote:{clean_poll}:{clean_vote_id}"
    payload_str = json.dumps({
        "poll": clean_poll,
        "option": clean_option,
        "voter": clean_voter,
        "vote_id": clean_vote_id,
        "ts": round(time.time(), 3),
    })

    result = await storage_client.put_if_absent(key, payload_str)
    is_dup = bool(result.get("duplicate", False))
    return {
        "status": "duplicate" if is_dup else "saved",
        "duplicate": is_dup,
        "poll": clean_poll,
        "option": clean_option,
        "voter": clean_voter,
        "vote_id": clean_vote_id,
        "key": key,
        "acks": result.get("acks", 0),
        "nodes_answered": result.get("nodes_answered", []),
        "quorum_met": bool(result.get("quorum_met", False)),
        "served_by": node_name,
    }


async def compute_poll_results(
    poll: str,
    *,
    storage_client: Any,
    cache_client: Any,
    node_name: str,
    config_path: str | Path | None = None,
    cache_ttl_s: float = 1.0,
) -> tuple[dict[str, Any], str]:
    """Compute option counts for a poll using list_prefix, cached for 1 second."""
    clean_poll = str(poll or "").strip()
    poll_cfg = get_poll_definition(clean_poll, config_path=config_path)

    async def _fetch_uncached() -> dict[str, Any]:
        prefix = f"vote:{clean_poll}:"
        listing = await storage_client.list_prefix(prefix, include_values=True)
        counts: dict[str, int] = {opt: 0 for opt in poll_cfg["options"]}
        keys = listing.get("keys", [])

        missing_val_keys = [item["key"] for item in keys if "value" not in item]
        fetched_values: dict[str, str] = {}
        if missing_val_keys:
            recs = await asyncio.gather(
                *(storage_client.get(k) for k in missing_val_keys),
                return_exceptions=True,
            )
            for k, rec in zip(missing_val_keys, recs):
                if isinstance(rec, dict) and rec.get("value") is not None:
                    fetched_values[k] = str(rec["value"])

        for item in keys:
            raw_val = item.get("value") if "value" in item else fetched_values.get(item["key"], "")
            opt = extract_vote_option(raw_val)
            if opt in counts:
                counts[opt] += 1

        total = sum(counts.values())
        return {
            "poll": clean_poll,
            "question": poll_cfg["question"],
            "options": list(poll_cfg["options"]),
            "counts": counts,
            "total": total,
            "acks": listing.get("acks", 0),
            "nodes_answered": listing.get("nodes_answered", []),
            "quorum_met": bool(listing.get("quorum_met", False)),
            "stale": bool(listing.get("stale", False)),
            "served_by": node_name,
        }

    return await cache_client.get_or_fetch(
        f"poll:results:{clean_poll}",
        _fetch_uncached,
        ttl_s=cache_ttl_s,
        full_payload=True,
    )


def report_vote_duplicate(
    poll: str,
    vote_id: str,
    *,
    node_name: str,
    client_getter: Any,
    bg_tasks: set[asyncio.Task[Any]],
) -> None:
    """Fire-and-forget duplicate vote notification to controller integrity tracker."""
    async def _send() -> None:
        controller_url = os.environ.get("CONTROLLER_URL", "http://controller:9000").rstrip("/")
        try:
            client = await client_getter()
            await client.post(
                f"{controller_url}/api/vote/duplicate",
                json={"poll": poll, "vote_id": vote_id},
                headers=get_service_auth_headers(node_name),
            )
        except Exception:
            pass

    try:
        task = asyncio.create_task(_send())
        bg_tasks.add(task)
        task.add_done_callback(bg_tasks.discard)
    except Exception:
        pass
