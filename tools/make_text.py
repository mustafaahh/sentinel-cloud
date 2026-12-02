"""Generate a deterministic 20 MB random-word text file with known word counts (P23).

Pads whitespace at 256 KB chunk boundaries so no word is ever split across
chunks, allowing per-chunk MapReduce wordcounts to match the full-file counts
exactly.
"""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import sys

_WORDS = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    "india", "juliet", "kilo", "lima", "mike", "november", "oscar", "papa",
    "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey", "xray",
    "yankee", "zulu", "sentinel", "cloud", "chunk", "replica", "master", "worker",
    "zone", "quorum", "leader", "follower", "stream", "batch", "mapper", "reducer",
    "shuffle", "partition", "storage", "gateway", "metric", "latency", "uptime",
    "cluster", "beacon", "archive", "packet", "socket", "buffer", "kernel", "thread",
    "vector", "commit", "replay", "scrub", "repair", "health", "signal", "beacon",
]
_WORDS = sorted(set(_WORDS))


def generate_text_file(
    output_path: str | Path,
    size_mb: float = 20.0,
    seed: int = 42,
    chunk_kb: int = 256,
) -> dict:
    """Create a text file of ``size_mb`` MB and a companion ``.counts.json`` file."""
    target_bytes = int(round(size_mb * 1024 * 1024))
    chunk_bytes = chunk_kb * 1024
    rng = random.Random(seed)
    counts: Counter[str] = Counter()

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    buf = bytearray()
    words_in_line = 0
    while len(buf) < target_bytes:
        word = rng.choice(_WORDS)
        sep = "\n" if words_in_line >= 12 else " "
        token = (word + sep).encode("ascii")

        pos_in_chunk = len(buf) % chunk_bytes
        remaining_in_chunk = chunk_bytes - pos_in_chunk
        remaining_total = target_bytes - len(buf)

        if len(token) > remaining_total:
            buf.extend(b" " * remaining_total)
            break
        if len(token) > remaining_in_chunk:
            # Pad to chunk boundary so no word straddles two chunks
            pad = min(remaining_in_chunk, remaining_total)
            if pad > 1:
                buf.extend(b" " * (pad - 1) + b"\n")
            else:
                buf.extend(b"\n" * pad)
            words_in_line = 0
            continue

        buf.extend(token)
        counts[word] += 1
        words_in_line = 0 if sep == "\n" else words_in_line + 1

    raw = bytes(buf[:target_bytes])
    out.write_bytes(raw)
    sha256 = hashlib.sha256(raw).hexdigest()
    total_words = sum(counts.values())

    meta = {
        "path": str(out),
        "size_bytes": len(raw),
        "sha256": sha256,
        "seed": seed,
        "chunk_kb": chunk_kb,
        "total_words": total_words,
        "unique_words": len(counts),
        "counts": dict(sorted(counts.items())),
    }
    counts_path = out.with_suffix(out.suffix + ".counts.json")
    counts_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate random-word text file with known word counts")
    parser.add_argument("output", nargs="?", default="data/sample_20mb.txt", help="Output text file path")
    parser.add_argument("--size-mb", type=float, default=20.0, help="Target size in MiB (default: 20)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    parser.add_argument("--chunk-kb", type=int, default=256, help="Chunk boundary alignment in KiB (default: 256)")
    args = parser.parse_args(argv)

    meta = generate_text_file(
        output_path=args.output,
        size_mb=args.size_mb,
        seed=args.seed,
        chunk_kb=args.chunk_kb,
    )
    print(
        f"Generated {meta['path']} ({meta['size_bytes']} bytes, "
        f"total_words={meta['total_words']}, unique_words={meta['unique_words']}, "
        f"sha256={meta['sha256']})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
