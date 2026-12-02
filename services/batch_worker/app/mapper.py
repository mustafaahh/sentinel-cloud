"""Wordcount mapper, deterministic hash partitioning, and intermediate disk store (P23)."""

from __future__ import annotations

from collections import Counter
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
import uuid
import zlib

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.fsclient import FSClient  # noqa: E402

_WORD_RE = re.compile(r"[a-z0-9]+")


def _validate_segment(value: str, label: str = "segment") -> str:
    cleaned = value.strip()
    if not cleaned or cleaned in (".", "..") or "/" in cleaned or "\\" in cleaned or "\x00" in cleaned:
        raise ValueError(f"Invalid {label}: '{value}'")
    return cleaned


def wordcount_map(text: str) -> dict[str, int]:
    """Lowercase and count words in ``text``."""
    return dict(Counter(_WORD_RE.findall(text.lower())))


def partition_for_word(word: str, reducers: int) -> int:
    """Deterministic cross-process hash(word) mod R."""
    if reducers < 1:
        raise ValueError("reducers must be >= 1")
    return zlib.crc32(word.encode("utf-8")) % reducers


def split_into_partitions(counts: dict[str, int], reducers: int) -> list[dict[str, int]]:
    """Split word counts into ``reducers`` partition dicts."""
    buckets: list[dict[str, int]] = [{} for _ in range(reducers)]
    for word, cnt in counts.items():
        part = partition_for_word(word, reducers)
        buckets[part][word] = buckets[part].get(word, 0) + int(cnt)
    return buckets


class IntermediateStore:
    """Stores and serves partitioned map outputs under {DATA_DIR}/inter/{job}/{task}."""

    def __init__(self, data_dir: str | Path | None = None) -> None:
        base = Path(data_dir) if data_dir is not None else Path(os.environ.get("DATA_DIR", "/data"))
        self.inter_dir: Path = base / "inter"
        self.inter_dir.mkdir(parents=True, exist_ok=True)

    def _part_path(self, job_id: str, task_id: str, part: int) -> Path:
        j = _validate_segment(job_id, "job_id")
        t = _validate_segment(task_id, "task_id")
        if part < 0:
            raise ValueError(f"Invalid partition index: {part}")
        return self.inter_dir / j / t / f"part_{part}.json"

    def write_partitions(
        self, job_id: str, task_id: str, buckets: list[dict[str, int]]
    ) -> list[Path]:
        written: list[Path] = []
        for idx, counts in enumerate(buckets):
            target = self._part_path(job_id, task_id, idx)
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.parent / f".part_{idx}.{uuid.uuid4().hex}.tmp"
            payload = {
                "job_id": job_id,
                "task_id": task_id,
                "partition": idx,
                "counts": counts,
            }
            try:
                tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
                os.replace(tmp, target)
            except Exception:
                tmp.unlink(missing_ok=True)
                raise
            written.append(target)
        return written

    def read_partition(self, job_id: str, task_id: str, part: int) -> dict[str, Any]:
        path = self._part_path(job_id, task_id, part)
        if not path.is_file():
            raise FileNotFoundError(
                f"Intermediate partition not found: {job_id}/{task_id}/{part}"
            )
        return json.loads(path.read_text(encoding="utf-8"))


def execute_map_task(
    task: dict[str, Any],
    fs_client: FSClient,
    inter_store: IntermediateStore,
    node_name: str,
    worker_port: int = 7310,
    preferred_zone_servers: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Download chunk via fsclient, run map function, write R partitions, return output refs."""
    job_type = str(task.get("type", "wordcount")).lower()
    if job_type != "wordcount":
        raise ValueError(f"Unsupported map task type '{job_type}'")

    raw_bytes = fs_client.download_chunk(
        chunk_id=str(task["chunk_id"]),
        locations=list(task.get("locations", [])),
        expected_sha256=task.get("sha256"),
        expected_size=int(task["size_bytes"]) if task.get("size_bytes") is not None else None,
        preferred_zone_servers=preferred_zone_servers,
    )
    text = raw_bytes.decode("utf-8", errors="replace")
    counts = wordcount_map(text)
    reducers = int(task.get("reducers", 2))
    buckets = split_into_partitions(counts, reducers)
    inter_store.write_partitions(str(task["job_id"]), str(task["task_id"]), buckets)

    return [
        {
            "partition": idx,
            "url": f"http://{node_name}:{worker_port}/inter/{task['job_id']}/{task['task_id']}/{idx}",
            "worker": node_name,
            "unique_words": len(b),
            "total_words": sum(b.values()),
        }
        for idx, b in enumerate(buckets)
    ]
