"""JSONL persistence helpers for VoteIntegrityTracker (P32)."""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("controller.vote_store")


@dataclass
class VoteIntent:
    poll: str
    vote_id: str
    created_at: float
    retry_window_s: float = 120.0
    retries_finished: bool = False


def resolve_vote_log_path(explicit: Optional[str | Path] = None) -> Path:
    """Resolve /data/vote_intents.jsonl with local ./data/controller fallback."""
    if explicit is not None:
        return Path(explicit)
    env_p = os.getenv("VOTE_INTENTS_PATH", "").strip()
    if env_p:
        return Path(env_p)
    if os.path.isdir("/data"):
        return Path("/data/vote_intents.jsonl")
    return Path("./data/controller/vote_intents.jsonl")


def append_vote_log(log_path: Optional[Path], entry: dict[str, Any]) -> None:
    """Append one JSONL event to the vote intent log."""
    if log_path is None:
        return
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")
            fh.flush()
    except Exception as exc:
        logger.warning("Could not write vote intent log %s: %s", log_path, exc)


def apply_vote_log_event(
    ev: dict[str, Any],
    intents: dict[str, dict[str, VoteIntent]],
    duplicates: dict[str, int],
    default_retry_window_s: float,
) -> None:
    """Replay one JSONL vote event into in-memory intent/duplicate maps."""
    op = ev.get("op")
    poll = ev.get("poll")
    if op == "intent" and poll and ev.get("vote_id"):
        vid = str(ev["vote_id"])
        p_map = intents.setdefault(str(poll), {})
        if vid not in p_map:
            p_map[vid] = VoteIntent(
                poll=str(poll),
                vote_id=vid,
                created_at=float(ev.get("created_at", 0.0)),
                retry_window_s=float(ev.get("retry_window_s", default_retry_window_s)),
            )
    elif op == "dup" and poll:
        duplicates[str(poll)] = duplicates.get(str(poll), 0) + 1
    elif op == "finish" and poll:
        p_map = intents.get(str(poll), {})
        vid = ev.get("vote_id")
        if vid and str(vid) in p_map:
            p_map[str(vid)].retries_finished = True
        elif vid is None:
            for item in p_map.values():
                item.retries_finished = True
    elif op == "reset":
        if poll:
            intents.pop(str(poll), None)
            duplicates.pop(str(poll), None)
        else:
            intents.clear()
            duplicates.clear()


def load_vote_log(
    log_path: Optional[Path],
    intents: dict[str, dict[str, VoteIntent]],
    duplicates: dict[str, int],
    default_retry_window_s: float,
) -> None:
    """Replay persisted vote intent events from JSONL on startup."""
    if log_path is None or not log_path.is_file():
        return
    try:
        with open(log_path, "r", encoding="utf-8") as fh:
            for raw in fh:
                line = raw.strip()
                if line:
                    apply_vote_log_event(json.loads(line), intents, duplicates, default_retry_window_s)
    except Exception as exc:
        logger.warning("Failed to load vote intent log %s: %s", log_path, exc)
