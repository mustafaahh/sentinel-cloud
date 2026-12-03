"""Map/Reduce task execution and intermediate disk store for Batch Worker (P23/P24)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable
import uuid

import httpx

_common = str(Path(__file__).resolve().parent.parent.parent / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.fsclient import FSClient  # noqa: E402
from sentinel_common.batch_jobs import (  # noqa: E402, F401
    map_chunk_for_job,
    output_part_name,
    partition_for_key as partition_for_word,
    reduce_partition_items,
    split_into_partitions,
    wordcount_map,
)


class MissingMapOutputsError(Exception):
    """Raised by a reducer when one or more map workers' intermediate outputs cannot be fetched."""

    def __init__(
        self,
        missing_map_tasks: list[str],
        unreachable_workers: list[str],
        errors: list[str],
    ) -> None:
        self.missing_map_tasks = missing_map_tasks
        self.unreachable_workers = unreachable_workers
        self.errors = errors
        super().__init__(
            f"Missing intermediate outputs for map tasks {missing_map_tasks}: {errors[:3]}"
        )


class CancelledTaskError(Exception):
    """Raised when a speculative attempt was cancelled before committing its result."""


def _validate_segment(value: str, label: str = "segment") -> str:
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned in (".", "..")
        or "/" in cleaned
        or "\\" in cleaned
        or "\x00" in cleaned
    ):
        raise ValueError(f"Invalid {label}: '{value}'")
    return cleaned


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
        self, job_id: str, task_id: str, buckets: list[dict[str, Any]]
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
    raw_bytes = fs_client.download_chunk(
        chunk_id=str(task["chunk_id"]),
        locations=list(task.get("locations", [])),
        expected_sha256=task.get("sha256"),
        expected_size=int(task["size_bytes"]) if task.get("size_bytes") is not None else None,
        preferred_zone_servers=preferred_zone_servers,
    )
    text = raw_bytes.decode("utf-8", errors="replace")
    reducers = int(task.get("reducers", 2))
    buckets, map_meta = map_chunk_for_job(job_type, text, reducers)
    inter_store.write_partitions(str(task["job_id"]), str(task["task_id"]), buckets)

    outputs: list[dict[str, Any]] = []
    for idx, bucket in enumerate(buckets):
        entry: dict[str, Any] = {
            "partition": idx,
            "url": f"http://{node_name}:{worker_port}/inter/{task['job_id']}/{task['task_id']}/{idx}",
            "worker": node_name,
            "unique_keys": len(bucket),
            "unique_words": len(bucket),
            "total_words": sum(len(v) if isinstance(v, list) else int(v) for v in bucket.values()),
        }
        if "newline_count" in map_meta:
            entry["newline_count"] = map_meta["newline_count"]
        outputs.append(entry)
    return outputs


def _rewrite_or_upload_part(
    fs_client: FSClient,
    part_name: str,
    raw_bytes: bytes,
    is_cancelled: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    if is_cancelled is not None and is_cancelled():
        raise CancelledTaskError(f"Task cancelled before uploading '{part_name}'")
    try:
        return fs_client.upload(part_name, raw_bytes)
    except RuntimeError as exc:
        if "(409)" not in str(exc):
            raise
        if is_cancelled is not None and is_cancelled():
            raise CancelledTaskError(f"Task cancelled on conflict for '{part_name}'") from exc
        fs_client.delete_file(part_name)
        return fs_client.upload(part_name, raw_bytes)


def execute_reduce_task(
    task: dict[str, Any],
    fs_client: FSClient,
    node_name: str,
    inter_transport: httpx.BaseTransport | None = None,
    worker_urls: dict[str, str] | None = None,
    is_cancelled: Callable[[], bool] | None = None,
    time_fn: Callable[[], float] = time.time,
    inter_client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Fetch partition from every map worker, reduce, write job-<id>-part-<n> to Sentinel FS."""
    job_id = str(task["job_id"])
    job_type = str(task.get("type", "wordcount")).lower()
    partition = int(task["partition"])
    map_sources: list[dict[str, Any]] = list(task.get("map_sources", []))

    shuffle_start = time_fn()
    fetched_payloads: list[tuple[dict[str, Any], int]] = []
    missing_map_tasks: list[str] = []
    unreachable_workers: list[str] = []
    errors: list[str] = []

    def _fetch_one(client: httpx.Client, src: dict[str, Any]) -> tuple[str, str, tuple[dict[str, Any], int] | None, str | None]:
        if is_cancelled is not None and is_cancelled():
            raise CancelledTaskError("Task cancelled during shuffle")
        map_task_id = str(src["map_task_id"])
        src_worker = str(src.get("worker", ""))
        url = str(src["url"])
        if worker_urls and src_worker in worker_urls:
            url = f"{worker_urls[src_worker].rstrip('/')}/inter/{job_id}/{map_task_id}/{partition}"
        try:
            resp = client.get(url)
            if resp.status_code != 200:
                return map_task_id, src_worker, None, f"{map_task_id}@{src_worker}:HTTP_{resp.status_code}"
            data = resp.json()
            return map_task_id, src_worker, (data.get("counts", {}), int(src.get("line_offset", 0))), None
        except Exception as exc:
            return map_task_id, src_worker, None, f"{map_task_id}@{src_worker}:{exc}"

    if inter_transport is None and len(map_sources) > 1:
        local = threading.local()
        pool_clients: list[httpx.Client] = []
        pool_lock = threading.Lock()

        def _thread_fetch(src: dict[str, Any]):
            cli = getattr(local, "client", None)
            if cli is None:
                cli = httpx.Client(timeout=httpx.Timeout(10.0, connect=2.0))
                local.client = cli
                with pool_lock:
                    pool_clients.append(cli)
            return _fetch_one(cli, src)

        try:
            with ThreadPoolExecutor(max_workers=min(4, len(map_sources))) as pool:
                results = list(pool.map(_thread_fetch, map_sources))
        finally:
            for cli in pool_clients:
                cli.close()
    else:
        own_client = inter_client is None
        client = (
            httpx.Client(
                timeout=httpx.Timeout(10.0, connect=2.0),
                **({"transport": inter_transport} if inter_transport is not None else {}),
            )
            if own_client
            else inter_client
        )
        try:
            results = [_fetch_one(client, src) for src in map_sources]
        finally:
            if own_client:
                client.close()

    for map_task_id, src_worker, item, err in results:
        if item is not None:
            fetched_payloads.append(item)
        else:
            missing_map_tasks.append(map_task_id)
            if src_worker and src_worker not in unreachable_workers:
                unreachable_workers.append(src_worker)
            if err:
                errors.append(err)

    shuffle_end = time_fn()
    if missing_map_tasks:
        raise MissingMapOutputsError(
            missing_map_tasks=missing_map_tasks,
            unreachable_workers=unreachable_workers,
            errors=errors,
        )

    reduce_start = time_fn()
    merged = reduce_partition_items(job_type, fetched_payloads)
    part_name = output_part_name(job_id, partition)
    doc = {
        "job_id": job_id,
        "type": job_type,
        "partition": partition,
        "worker": node_name,
        "results": merged,
    }
    raw_bytes = json.dumps(doc, separators=(",", ":")).encode("utf-8")
    fs_meta = _rewrite_or_upload_part(
        fs_client, part_name, raw_bytes, is_cancelled=is_cancelled
    )
    reduce_end = time_fn()

    return {
        "outputs": [
            {
                "partition": partition,
                "part_file": part_name,
                "worker": node_name,
                "unique_keys": len(merged),
                "size_bytes": fs_meta.get("size_bytes", len(raw_bytes)),
            }
        ],
        "shuffle_start_ts": shuffle_start,
        "shuffle_end_ts": shuffle_end,
        "reduce_start_ts": reduce_start,
        "reduce_end_ts": reduce_end,
    }
