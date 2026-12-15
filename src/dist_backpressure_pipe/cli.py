"""CLI for dist-backpressure-pipe."""

from __future__ import annotations

import argparse
import asyncio
import json

from . import __version__
from .core import BackpressurePipe


def build_parser():
    p = argparse.ArgumentParser(
        prog="dist-backpressure-pipe",
        description="Demo bounded async pipeline with backpressure policies.",
    )
    p.add_argument("--items", type=int, default=20)
    p.add_argument("--maxsize", type=int, default=5)
    p.add_argument(
        "--policy", choices=["block", "drop_newest", "drop_oldest"], default="drop_newest"
    )
    p.add_argument("--slow-consumer-ms", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)

    async def produce():
        for i in range(args.items):
            yield i

    async def consume(_item):
        await asyncio.sleep(args.slow_consumer_ms / 1000)

    pipe = BackpressurePipe(maxsize=args.maxsize, policy=args.policy)
    stats = asyncio.run(pipe.run(produce(), consume))
    print(json.dumps(stats, indent=2) if args.json else stats)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
