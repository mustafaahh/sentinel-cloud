"""Compare key values and versions across all 3 storage nodes (P16).

Queries each storage node (via docker exec inside a container on sentinel_data,
or directly via HTTP with --direct), prints a stats summary and a key-by-key
comparison table, and exits 0 only if all nodes match on every inspected key.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from typing import Any


_REMOTE_SCRAPE_SCRIPT = """
import json, sys, urllib.request, urllib.parse

nodes = sys.argv[1].split(",")
prefix = sys.argv[2]

def fetch_json(url):
    with urllib.request.urlopen(url, timeout=3.0) as resp:
        return json.loads(resp.read().decode())

out = {}
for node in nodes:
    base = f"http://{node}:7000" if ":" not in node else f"http://{node}"
    try:
        stats = fetch_json(f"{base}/admin/stats")
        entries = []
        after_key = None
        while True:
            qs = {"limit": 100}
            if after_key is not None:
                qs["after_key"] = after_key
            data = fetch_json(f"{base}/store?" + urllib.parse.urlencode(qs))
            batch = data.get("keys", [])
            if not batch:
                break
            entries.extend(batch)
            if len(batch) < 100:
                break
            after_key = batch[-1]["key"]

        records = {}
        for item in entries:
            k = item["key"]
            if prefix and not k.startswith(prefix):
                continue
            rec = fetch_json(f"{base}/store/" + urllib.parse.quote(k, safe=""))
            records[k] = rec
        out[node] = {"ok": True, "stats": stats, "records": records}
    except Exception as exc:
        out[node] = {"ok": False, "error": str(exc), "stats": {}, "records": {}}

print(json.dumps(out))
"""


def fetch_via_docker(
    nodes: list[str], prefix: str, container: str = "controller",
) -> dict[str, Any]:
    """Run scrape script inside a container attached to sentinel_data."""
    cmd = [
        "docker",
        "exec",
        container,
        "python",
        "-c",
        _REMOTE_SCRAPE_SCRIPT,
        ",".join(nodes),
        prefix,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return json.loads(proc.stdout)


def fetch_direct(nodes: list[str], prefix: str) -> dict[str, Any]:
    """Query storage nodes directly via httpx (when run inside sentinel_data)."""
    import httpx
    from urllib.parse import quote

    out: dict[str, Any] = {}
    with httpx.Client(timeout=3.0) as client:
        for node in nodes:
            base = f"http://{node}:7000" if ":" not in node else f"http://{node}"
            try:
                stats = client.get(f"{base}/admin/stats").json()
                entries: list[dict[str, Any]] = []
                after_key: str | None = None
                while True:
                    params: dict[str, Any] = {"limit": 100}
                    if after_key is not None:
                        params["after_key"] = after_key
                    batch = client.get(f"{base}/store", params=params).json().get("keys", [])
                    if not batch:
                        break
                    entries.extend(batch)
                    if len(batch) < 100:
                        break
                    after_key = batch[-1]["key"]

                records: dict[str, Any] = {}
                for item in entries:
                    k = item["key"]
                    if prefix and not k.startswith(prefix):
                        continue
                    rec = client.get(f"{base}/store/{quote(k, safe='')}").json()
                    records[k] = rec
                out[node] = {"ok": True, "stats": stats, "records": records}
            except Exception as exc:
                out[node] = {"ok": False, "error": str(exc), "stats": {}, "records": {}}
    return out


def _fmt_ver(version: dict[str, int]) -> str:
    items = [f"{k}:{v}" for k, v in sorted(version.items())]
    return "{" + ",".join(items) + "}"


def _fmt_cell(rec: dict[str, Any] | None) -> str:
    if rec is None:
        return "<MISSING>"
    val = str(rec.get("value", ""))
    if len(val) > 14:
        val = val[:11] + "..."
    ver = _fmt_ver(rec.get("version", {}))
    return f"{val} {ver}"


def print_report(data: dict[str, Any], nodes: list[str]) -> tuple[bool, int, int]:
    """Print node stats + comparison table. Returns (all_match, total_keys, matched_keys)."""
    print("\n=== Storage Node Stats ===")
    print(f"{'Node':<12} {'Status':<8} {'Keys':>6} {'Writes':>7} {'Syncs':>6} {'Pulled':>7} {'Pushed':>7}")
    print("-" * 60)
    all_up = True
    for node in nodes:
        info = data.get(node, {})
        if not info.get("ok"):
            all_up = False
            print(f"{node:<12} {'DOWN':<8} {'-':>6} {'-':>7} {'-':>6} {'-':>7} {'-':>7}")
            continue
        st = info.get("stats", {})
        print(
            f"{node:<12} {'UP':<8} "
            f"{st.get('key_count', 0):>6} "
            f"{st.get('writes', 0):>7} "
            f"{st.get('syncs', 0):>6} "
            f"{st.get('keys_pulled', 0):>7} "
            f"{st.get('keys_pushed', 0):>7}"
        )

    all_keys = sorted(
        {k for node in nodes for k in data.get(node, {}).get("records", {}).keys()}
    )

    print("\n=== Key Comparison Table ===")
    col_w = 26
    header = f"{'Key':<20} " + " ".join(f"{n:<{col_w}}" for n in nodes) + " Status"
    print(header)
    print("-" * len(header))

    matched = 0
    for key in all_keys:
        recs = [data.get(n, {}).get("records", {}).get(key) for n in nodes]
        cells = [_fmt_cell(r) for r in recs]

        if all(r is not None for r in recs):
            first = recs[0]
            same = all(
                r["value"] == first["value"] and r["version"] == first["version"]
                for r in recs[1:]
            )
        else:
            same = False

        status = "MATCH" if same else "MISMATCH"
        if same:
            matched += 1

        row = f"{key:<20} " + " ".join(f"{c:<{col_w}}" for c in cells) + f" {status}"
        print(row)

    print(f"\nSummary: {matched}/{len(all_keys)} keys identical across {len(nodes)} nodes.")
    return (all_up and matched == len(all_keys)), len(all_keys), matched


def main() -> int:
    parser = argparse.ArgumentParser(description="Compare keys and versions across storage nodes.")
    parser.add_argument("--nodes", default="storage-1,storage-2,storage-3", help="Comma-separated storage nodes")
    parser.add_argument("--prefix", default="", help="Only inspect keys starting with prefix")
    parser.add_argument("--container", default="controller", help="Container used for docker exec scrape")
    parser.add_argument("--direct", action="store_true", help="Query storage nodes directly over HTTP")
    parser.add_argument("--min-keys", type=int, default=0, help="Require at least N keys to pass")
    args = parser.parse_args()

    nodes = [n.strip() for n in args.nodes.split(",") if n.strip()]
    data = fetch_direct(nodes, args.prefix) if args.direct else fetch_via_docker(nodes, args.prefix, args.container)
    all_match, total_keys, _ = print_report(data, nodes)

    if not all_match or total_keys < args.min_keys:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
