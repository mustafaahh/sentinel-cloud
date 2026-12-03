"""Generate a deterministic HTTP access log with known status code counts (P24).

Aligns complete log lines to 256 KiB chunk boundaries so no request line is
split across chunks, allowing chunked MapReduce loganalysis counts to match the
companion ``.counts.json`` file exactly.
"""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import sys

_METHODS = ["GET", "GET", "GET", "POST", "PUT", "DELETE"]
_PATHS = [
    "/whoami",
    "/work?ms=5",
    "/kv/alpha",
    "/kv/votes",
    "/api/items",
    "/api/orders",
    "/health",
    "/static/app.js",
]
_STATUS_WEIGHTS: list[tuple[int, int]] = [
    (200, 62),
    (201, 10),
    (204, 4),
    (301, 3),
    (400, 5),
    (401, 3),
    (403, 2),
    (404, 6),
    (429, 2),
    (500, 2),
    (502, 1),
    (503, 2),
]
_STATUS_POOL: list[int] = [code for code, w in _STATUS_WEIGHTS for _ in range(w)]


def generate_log_file(
    output_path: str | Path,
    size_mb: float | None = None,
    lines: int = 20000,
    seed: int = 42,
    chunk_kb: int = 256,
) -> dict:
    """Create a chunk-aligned HTTP access log and companion ``.counts.json``."""
    chunk_bytes = chunk_kb * 1024
    rng = random.Random(seed)
    counts: Counter[str] = Counter()
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    target_bytes = int(round(size_mb * 1024 * 1024)) if size_mb is not None else None
    buf = bytearray()
    line_num = 0

    while True:
        if target_bytes is not None and len(buf) >= target_bytes:
            break
        if target_bytes is None and line_num >= lines:
            break

        ip = f"10.0.{rng.randint(0, 7)}.{rng.randint(1, 254)}"
        method = rng.choice(_METHODS)
        path = rng.choice(_PATHS)
        status = rng.choice(_STATUS_POOL)
        body_bytes = rng.randint(64, 4096) if status < 400 else rng.randint(32, 512)
        sec = line_num % 60
        minute = (line_num // 60) % 60
        hour = (line_num // 3600) % 24
        entry = (
            f'{ip} - - [03/Dec/2026:{hour:02d}:{minute:02d}:{sec:02d} +0000] '
            f'"{method} {path} HTTP/1.1" {status} {body_bytes} "-" "sentinel-loadgen/1.0"\n'
        ).encode("ascii")

        pos_in_chunk = len(buf) % chunk_bytes
        remaining_in_chunk = chunk_bytes - pos_in_chunk

        if target_bytes is not None:
            remaining_total = target_bytes - len(buf)
            if len(entry) > remaining_total:
                buf.extend(b" " * max(0, remaining_total - 1) + (b"\n" if remaining_total >= 1 else b""))
                break
        if len(entry) > remaining_in_chunk:
            pad = remaining_in_chunk if target_bytes is None else min(remaining_in_chunk, target_bytes - len(buf))
            if pad > 1:
                buf.extend(b" " * (pad - 1) + b"\n")
            elif pad == 1:
                buf.extend(b"\n")
            continue

        buf.extend(entry)
        counts[str(status)] += 1
        line_num += 1

    raw = bytes(buf[:target_bytes]) if target_bytes is not None else bytes(buf)
    out.write_bytes(raw)
    sha256 = hashlib.sha256(raw).hexdigest()
    total_requests = sum(counts.values())

    meta = {
        "path": str(out),
        "size_bytes": len(raw),
        "sha256": sha256,
        "seed": seed,
        "chunk_kb": chunk_kb,
        "total_requests": total_requests,
        "unique_statuses": len(counts),
        "counts": dict(sorted(counts.items())),
    }
    counts_path = out.with_suffix(out.suffix + ".counts.json")
    counts_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate HTTP access log with known status counts")
    parser.add_argument("output", nargs="?", default="data/access.log", help="Output log file path")
    parser.add_argument("--size-mb", type=float, default=None, help="Target size in MiB (overrides --lines)")
    parser.add_argument("--lines", type=int, default=20000, help="Number of log lines (default: 20000)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    parser.add_argument("--chunk-kb", type=int, default=256, help="Chunk boundary alignment in KiB (default: 256)")
    args = parser.parse_args(argv)

    meta = generate_log_file(
        output_path=args.output,
        size_mb=args.size_mb,
        lines=args.lines,
        seed=args.seed,
        chunk_kb=args.chunk_kb,
    )
    print(
        f"Generated {meta['path']} ({meta['size_bytes']} bytes, "
        f"total_requests={meta['total_requests']}, unique_statuses={meta['unique_statuses']}, "
        f"sha256={meta['sha256']})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
