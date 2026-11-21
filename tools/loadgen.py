#!/usr/bin/env python3
"""Sentinel Cloud Load Generator CLI (P10).

Usage:
  python tools/loadgen.py --rps 100 --duration 15
  python tools/loadgen.py --url http://localhost:8080 --path /whoami --rps 100 --duration 15 --ramp-to 200
"""

import argparse
import asyncio
from pathlib import Path
import sys

# Ensure services/controller is in sys.path
repo_root = Path(__file__).resolve().parent.parent
controller_dir = str(repo_root / "services" / "controller")
if controller_dir not in sys.path:
    sys.path.insert(0, controller_dir)

from loadgen import LoadGenerator


def parse_args():
    parser = argparse.ArgumentParser(description="Sentinel Cloud Load Generator")
    parser.add_argument(
        "--url",
        type=str,
        default="http://localhost:8080",
        help="Base URL of target service (default: http://localhost:8080)",
    )
    parser.add_argument(
        "--path",
        type=str,
        default="/whoami",
        help="Target request path (default: /whoami)",
    )
    parser.add_argument(
        "--rps",
        type=float,
        default=100.0,
        help="Target requests per second (default: 100)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=15.0,
        help="Test duration in seconds (default: 15)",
    )
    parser.add_argument(
        "--ramp-to",
        type=float,
        default=None,
        help="Optional linear ramp target RPS by end of duration",
    )
    return parser.parse_args()


async def main():
    args = parse_args()
    gen = LoadGenerator(
        url=args.url,
        path=args.path,
        rps=args.rps,
        duration_s=args.duration,
        ramp_to=args.ramp_to,
    )
    res = await gen.run()
    gen.print_table(res)


if __name__ == "__main__":
    asyncio.run(main())
