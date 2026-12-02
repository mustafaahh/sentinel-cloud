"""CLI tool for Sentinel FS (P21).

Usage:
  python tools/fs_cli.py upload <local_file> [--name <remote_name>]
  python tools/fs_cli.py download <remote_name> [<local_output>]
  python tools/fs_cli.py ls
  python tools/fs_cli.py rm <remote_name>
  python tools/fs_cli.py cluster
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
from pathlib import Path

_root = Path(__file__).resolve().parent.parent
_common = str(_root / "services" / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.fsclient import FSClient  # noqa: E402


def _cmd_upload(client: FSClient, args: argparse.Namespace) -> int:
    src = Path(args.path)
    if not src.is_file():
        print(f"Error: file not found: {src}", file=sys.stderr)
        return 1
    data = src.read_bytes()
    remote_name = args.name or src.name
    sha256 = hashlib.sha256(data).hexdigest()
    meta = client.upload(remote_name, data)
    print(
        f"Uploaded '{meta['name']}' ({meta['size_bytes']} bytes, "
        f"{meta['chunk_count']} chunks, status={meta['status']}, sha256={sha256})"
    )
    return 0


def _cmd_download(client: FSClient, args: argparse.Namespace) -> int:
    data = client.download(args.name)
    dest = Path(args.output) if args.output else Path(Path(args.name).name)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)
    sha256 = hashlib.sha256(data).hexdigest()
    print(f"Downloaded '{args.name}' -> '{dest}' ({len(data)} bytes, sha256={sha256})")
    return 0


def _cmd_ls(client: FSClient, _args: argparse.Namespace) -> int:
    files = client.list_files()
    if not files:
        print("No files stored.")
        return 0
    print(f"{'Name':<28} {'Size (B)':>12} {'Chunks':>8} {'Status':<10}")
    print("-" * 62)
    for f in files:
        print(
            f"{f['name']:<28} {f['size_bytes']:>12} {f['chunk_count']:>8} {f['status']:<10}"
        )
    return 0


def _cmd_rm(client: FSClient, args: argparse.Namespace) -> int:
    res = client.delete_file(args.name)
    print(f"Removed '{res['name']}' (status={res['status']})")
    return 0


def _cmd_cluster(client: FSClient, _args: argparse.Namespace) -> int:
    cl = client.cluster()
    print(
        f"Cluster: alive={cl['alive_count']}, dead={cl['dead_count']}, "
        f"replication={cl['replication']}, chunk_size_kb={cl['chunk_size_kb']}"
    )
    print(f"{'Server':<12} {'Zone':<10} {'State':<8} {'Used (B)':>12} {'Chunks':>8}")
    print("-" * 54)
    for srv in cl.get("servers", []):
        print(
            f"{srv['server']:<12} {srv['zone']:<10} {srv['state']:<8} "
            f"{srv['used_bytes']:>12} {srv['chunk_count']:>8}"
        )
    under = cl.get("under_replicated_chunks", [])
    print(f"Total tracked chunks: {len(cl.get('chunk_replica_counts', {}))}, under-replicated: {len(under)}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Sentinel FS CLI (P21)")
    parser.add_argument(
        "--master",
        default=os.environ.get("FS_MASTER_URL", "http://localhost:7100"),
        help="FS Master URL (default: http://localhost:7100)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_up = sub.add_parser("upload", help="Upload a local file to Sentinel FS")
    p_up.add_argument("path", help="Local file path")
    p_up.add_argument("--name", default=None, help="Remote file name (defaults to basename)")

    p_dl = sub.add_parser("download", help="Download a file from Sentinel FS")
    p_dl.add_argument("name", help="Remote file name")
    p_dl.add_argument("output", nargs="?", default=None, help="Local output file path")

    sub.add_parser("ls", help="List files in Sentinel FS")

    p_rm = sub.add_parser("rm", help="Delete a file from Sentinel FS")
    p_rm.add_argument("name", help="Remote file name")

    sub.add_parser("cluster", help="Show chunk servers and replica status")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    client = FSClient(master_url=args.master)
    handlers = {
        "upload": _cmd_upload,
        "download": _cmd_download,
        "ls": _cmd_ls,
        "rm": _cmd_rm,
        "cluster": _cmd_cluster,
    }
    try:
        return handlers[args.command](client, args)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
