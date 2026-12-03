"""Shared MapReduce job functions, partitioning, and result merging (P23/P24)."""

from __future__ import annotations

from collections import Counter, defaultdict
import re
from typing import Any
import zlib

SUPPORTED_JOB_TYPES = {"wordcount", "invertedindex", "loganalysis"}

_WORD_RE = re.compile(r"[a-z0-9]+")
_ASCII_WORD_TRANS = str.maketrans(
    {
        chr(i): (
            chr(i).lower()
            if (48 <= i <= 57 or 65 <= i <= 90 or 97 <= i <= 122)
            else " "
        )
        for i in range(128)
    }
)
_LOG_STATUS_RE = re.compile(r'"[A-Z]+\s+\S+\s+HTTP/[0-9.]+"\s+(\d{3})\b')
_LOG_FALLBACK_RE = re.compile(r"\b([1-5]\d{2})\b")


def output_part_name(job_id: str, partition: int) -> str:
    """Return Sentinel FS filename ``job-<id>-part-<n>`` without double 'job-' prefix."""
    prefix = job_id if job_id.startswith("job-") else f"job-{job_id}"
    return f"{prefix}-part-{partition}"


def partition_for_key(key: str, reducers: int) -> int:
    """Deterministic cross-process hash(key) mod R."""
    if reducers < 1:
        raise ValueError("reducers must be >= 1")
    return zlib.crc32(key.encode("utf-8")) % reducers


def split_into_partitions(
    mapping: dict[str, Any], reducers: int
) -> list[dict[str, Any]]:
    """Split key->value map outputs into ``reducers`` partition dicts."""
    buckets: list[dict[str, Any]] = [{} for _ in range(reducers)]
    for key, val in mapping.items():
        part = partition_for_key(str(key), reducers)
        buckets[part][key] = val
    return buckets


def wordcount_map(text: str) -> dict[str, int]:
    """Lowercase and count words in ``text``."""
    if text.isascii():
        return dict(Counter(text.translate(_ASCII_WORD_TRANS).split()))
    return dict(Counter(_WORD_RE.findall(text.lower())))


def invertedindex_map(text: str) -> tuple[dict[str, list[int]], int]:
    """Map each lowercase word to sorted 1-based relative line numbers within ``text``."""
    postings: dict[str, list[int]] = defaultdict(list)
    seen_on_line: dict[str, int] = {}
    is_ascii = text.isascii()
    for line_no, line in enumerate(text.splitlines(), start=1):
        words = (
            line.translate(_ASCII_WORD_TRANS).split()
            if is_ascii
            else _WORD_RE.findall(line.lower())
        )
        for word in words:
            if seen_on_line.get(word) != line_no:
                postings[word].append(line_no)
                seen_on_line[word] = line_no
    return dict(postings), text.count("\n")


def loganalysis_map(text: str) -> dict[str, int]:
    """Count HTTP status codes across access log lines in ``text``."""
    counts: Counter[str] = Counter()
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        match = _LOG_STATUS_RE.search(line)
        if match is None:
            match = _LOG_FALLBACK_RE.search(line)
        if match is not None:
            counts[match.group(1)] += 1
    return dict(counts)


def map_chunk_for_job(
    job_type: str, text: str, reducers: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Run the job's map function on ``text`` and split into ``reducers`` partitions."""
    jtype = job_type.strip().lower()
    if jtype not in SUPPORTED_JOB_TYPES:
        raise ValueError(f"Unsupported map task type '{job_type}'")

    meta: dict[str, Any] = {}
    if jtype == "wordcount":
        mapped: dict[str, Any] = wordcount_map(text)
    elif jtype == "loganalysis":
        mapped = loganalysis_map(text)
    else:
        mapped, newline_count = invertedindex_map(text)
        meta["newline_count"] = newline_count

    return split_into_partitions(mapped, reducers), meta


def reduce_partition_items(
    job_type: str,
    partition_payloads: list[tuple[dict[str, Any], int]],
) -> dict[str, Any]:
    """Merge map partition payloads for a single partition."""
    jtype = job_type.strip().lower()
    if jtype not in SUPPORTED_JOB_TYPES:
        raise ValueError(f"Unsupported reduce task type '{job_type}'")

    if jtype in ("wordcount", "loganalysis"):
        merged_counts: dict[str, int] = {}
        for counts, _offset in partition_payloads:
            for key, cnt in counts.items():
                merged_counts[key] = merged_counts.get(key, 0) + int(cnt)
        return dict(sorted(merged_counts.items(), key=lambda kv: (-kv[1], kv[0])))

    merged_lines: dict[str, set[int]] = defaultdict(set)
    for postings, line_offset in partition_payloads:
        offset = int(line_offset)
        for word, rel_lines in postings.items():
            merged_lines[word].update(int(ln) + offset for ln in rel_lines)
    return {
        word: sorted(lines)
        for word, lines in sorted(
            merged_lines.items(), key=lambda kv: (-len(kv[1]), kv[0])
        )
    }


def merge_and_top_rows(
    job_type: str, part_results: list[dict[str, Any]], limit: int = 50
) -> tuple[list[dict[str, Any]], int]:
    """Merge all reduced partition dicts and return the top ``limit`` rows."""
    merged = reduce_partition_items(
        job_type, [(part, 0) for part in part_results]
    )
    items = list(merged.items())
    rows = [{"key": k, "value": v} for k, v in items[:limit]]
    return rows, len(items)
