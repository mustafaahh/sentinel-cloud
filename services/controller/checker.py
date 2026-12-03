"""Consistency checker and analysis for Sentinel Cloud (P18).

Tracks all /kv read and write operations, analyzes linearizability / stale reads
and lost writes across storage nodes, and provides report and reset endpoints.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

# Sentinel common - version vectors
_common = str(Path(__file__).resolve().parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

_root_common = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if _root_common not in sys.path:
    sys.path.insert(0, _root_common)

from sentinel_common.versions import compare  # noqa: E402

logger = logging.getLogger("checker")


class ConsistencyChecker:
    """In-memory record store and analysis engine for consistency validation."""

    def __init__(self, max_records: int = 100000) -> None:
        self.max_records = max_records
        self._records: List[Dict[str, Any]] = []
        self._conflicts: List[Dict[str, Any]] = []
        self._lock = asyncio.Lock()

    def record_sync(
        self,
        op: str,
        key: str,
        value: Optional[str],
        version: Optional[Dict[str, int]],
        ok: bool,
        ts_start: float,
        ts_end: float,
        node: str,
        cached: bool = False,
    ) -> None:
        """Synchronously record an operation."""
        rec = {
            "op": op,
            "key": key,
            "value": value,
            "version": version,
            "ok": bool(ok),
            "ts_start": float(ts_start),
            "ts_end": float(ts_end),
            "node": node,
            "cached": bool(cached),
        }
        self._records.append(rec)
        if len(self._records) > self.max_records:
            self._records.pop(0)

    async def record(
        self,
        op: str,
        key: str,
        value: Optional[str],
        version: Optional[Dict[str, int]],
        ok: bool,
        ts_start: float,
        ts_end: float,
        node: str,
        cached: bool = False,
    ) -> None:
        """Record an operation asynchronously with lock."""
        async with self._lock:
            self.record_sync(op, key, value, version, ok, ts_start, ts_end, node, cached=cached)

    def record_conflict_sync(self, conflict_data: Dict[str, Any]) -> None:
        """Synchronously record a conflict event detected by anti-entropy or quorum."""
        self._conflicts.append(conflict_data)

    async def record_conflict(self, conflict_data: Dict[str, Any]) -> None:
        """Record a conflict event detected by anti-entropy or quorum."""
        async with self._lock:
            self.record_conflict_sync(conflict_data)

    async def reset(self) -> Dict[str, str]:
        """Clear all records and detected conflicts."""
        async with self._lock:
            self._records.clear()
            self._conflicts.clear()
        return {"status": "reset"}

    @staticmethod
    def _find_stale_reads(
        gets: List[Dict[str, Any]],
        puts_by_key: Dict[str, List[Dict[str, Any]]],
        all_puts_by_key: Dict[str, List[Dict[str, Any]]],
    ) -> tuple[List[Dict[str, Any]], List[str]]:
        stale_reads: List[Dict[str, Any]] = []
        problems: List[str] = []
        for g in gets:
            k = g["key"]
            g_start = g["ts_start"]
            g_end = g.get("ts_end", g_start)
            prior_puts = [p for p in puts_by_key.get(k, []) if p["ts_end"] <= g_start]
            if not prior_puts:
                continue

            latest_put = max(prior_puts, key=lambda p: (p["ts_end"], p.get("ts_start", 0)))
            g_val = g.get("value")
            p_val = latest_put.get("value")
            g_ver = g.get("version")
            p_ver = latest_put.get("version")

            is_stale = False
            reason = ""
            ref_put = latest_put

            if g_val is None or (g_val == "" and p_val):
                is_stale = True
                reason = f"GET returned missing/empty value, expected '{p_val}'"
            elif g_ver and p_ver:
                before_put = next(
                    (
                        p
                        for p in reversed(prior_puts)
                        if p.get("version") and compare(g_ver, p["version"]) == "before"
                    ),
                    None,
                )
                if before_put is not None:
                    is_stale = True
                    ref_put = before_put
                    reason = (
                        f"GET version {g_ver} is strictly before prior PUT version "
                        f"{before_put['version']}"
                    )
                else:
                    rel = compare(g_ver, p_ver)
                    if rel == "concurrent" and g_val != p_val:
                        matching_puts = [
                            p
                            for p in all_puts_by_key.get(k, [])
                            if p.get("value") == g_val and p.get("ts_start", 0) <= g_end
                        ]
                        overlapped = any(
                            mp.get("ts_end", 0) > latest_put.get("ts_start", 0)
                            for mp in matching_puts
                        )
                        if not overlapped:
                            is_stale = True
                            reason = (
                                f"GET returned concurrent stale value '{g_val}' "
                                f"from before latest PUT '{p_val}'"
                            )
                    elif rel == "equal" and g_val != p_val:
                        is_stale = True
                        reason = f"GET value '{g_val}' component mismatch with PUT value '{p_val}'"
            else:
                if g_val != p_val:
                    is_stale = True
                    reason = f"GET value '{g_val}' != latest acknowledged PUT value '{p_val}'"

            if is_stale:
                stale_reads.append({
                    "key": k,
                    "cached": bool(g.get("cached", False)),
                    "get_node": g.get("node"),
                    "get_value": g_val,
                    "get_version": g_ver,
                    "get_ts_start": g_start,
                    "get_ts_end": g_end,
                    "put_node": ref_put.get("node"),
                    "put_value": ref_put.get("value"),
                    "put_version": ref_put.get("version"),
                    "put_ts_start": ref_put.get("ts_start"),
                    "put_ts_end": ref_put.get("ts_end"),
                    "reason": reason,
                })
                problems.append(
                    f"Stale read on key '{k}': {reason} (GET started at {g_start:.3f}, PUT ended at {ref_put['ts_end']:.3f})"
                )
        return stale_reads, problems

    def analyze(
        self, storage_records: Optional[Dict[str, Dict[str, Any]]] = None
    ) -> Dict[str, Any]:
        """Analyze recorded operations for stale reads and lost writes.

        Cached reads (``cached=True``) are analyzed separately from direct
        storage reads so cache staleness does not mask storage quorum guarantees.
        """
        records_copy = list(self._records)
        conflicts_copy = list(self._conflicts)

        acked_puts: List[Dict[str, Any]] = []
        uncached_gets: List[Dict[str, Any]] = []
        cached_gets: List[Dict[str, Any]] = []
        failed_ops = 0

        for r in records_copy:
            if not r.get("ok"):
                failed_ops += 1
            if r["op"] == "put" and r.get("ok"):
                acked_puts.append(r)
            elif r["op"] == "get" and r.get("ok"):
                if r.get("cached", False):
                    cached_gets.append(r)
                else:
                    uncached_gets.append(r)

        puts_by_key: Dict[str, List[Dict[str, Any]]] = {}
        all_puts_by_key: Dict[str, List[Dict[str, Any]]] = {}
        for r in records_copy:
            if r["op"] == "put":
                all_puts_by_key.setdefault(r["key"], []).append(r)
                if r.get("ok"):
                    puts_by_key.setdefault(r["key"], []).append(r)

        # 1. Stale read analysis (storage reads vs cached reads separately)
        stale_reads, problems = self._find_stale_reads(
            uncached_gets, puts_by_key, all_puts_by_key
        )
        cached_stale_reads, _ = self._find_stale_reads(
            cached_gets, puts_by_key, all_puts_by_key
        )

        # 2. Lost write analysis
        lost_writes: List[Dict[str, Any]] = []
        if storage_records is not None:
            # storage_records: {node_name: {key: record_dict}}
            for p in acked_puts:
                k = p["key"]
                p_val = p.get("value")
                p_ver = p.get("version")

                found_any = False
                for node_name, node_recs in storage_records.items():
                    if k in node_recs:
                        stored = node_recs[k]
                        stored_val = stored.get("value")
                        stored_ver = stored.get("version")
                        if stored_val == p_val:
                            found_any = True
                            break
                        if p_ver and stored_ver:
                            rel = compare(stored_ver, p_ver)
                            if rel in ("after", "equal"):
                                found_any = True
                                break

                if not found_any:
                    lost_info = {
                        "key": k,
                        "put_node": p.get("node"),
                        "put_value": p_val,
                        "put_version": p_ver,
                        "put_ts_end": p.get("ts_end"),
                    }
                    lost_writes.append(lost_info)
                    problems.append(
                        f"Lost write on key '{k}': acknowledged PUT with value '{p_val}' (version {p_ver}) exists on no storage node at the end"
                    )

        # 3. Conflict detection
        conflicts_count = len(conflicts_copy)
        # Also check for concurrent versions recorded among puts
        seen_keys: Dict[str, List[Dict[str, Any]]] = {}
        for p in acked_puts:
            seen_keys.setdefault(p["key"], []).append(p)
        for k, p_list in seen_keys.items():
            for i in range(len(p_list)):
                for j in range(i + 1, len(p_list)):
                    v1 = p_list[i].get("version")
                    v2 = p_list[j].get("version")
                    if v1 and v2 and compare(v1, v2) == "concurrent":
                        conflicts_count += 1

        total_puts = len([r for r in records_copy if r["op"] == "put"])
        total_gets = len([r for r in records_copy if r["op"] == "get"])

        return {
            "total_ops": len(records_copy),
            "puts": total_puts,
            "gets": total_gets,
            "uncached_gets": len(uncached_gets),
            "cached_gets": len(cached_gets),
            "failed_ops": failed_ops,
            "stale_reads": len(stale_reads),
            "uncached_stale_reads": len(stale_reads),
            "cached_stale_reads": len(cached_stale_reads),
            "total_stale_reads": len(stale_reads) + len(cached_stale_reads),
            "lost_writes": len(lost_writes),
            "conflicts": conflicts_count,
            "stale_read_details": stale_reads,
            "cached_stale_read_details": cached_stale_reads,
            "lost_write_details": lost_writes,
            "problems": problems,
        }


# Global singleton instance
checker = ConsistencyChecker()
