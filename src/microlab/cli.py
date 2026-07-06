"""Command-line entry points: one subcommand per pipeline stage."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from pathlib import Path

from microlab.collect import RawCollector


async def _collect(symbol: str, out: Path) -> None:
    task = asyncio.create_task(RawCollector(symbol, out).run())
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(prog="microlab")
    sub = parser.add_subparsers(dest="command", required=True)

    p_collect = sub.add_parser("collect", help="capture raw depth + trade streams")
    p_collect.add_argument("symbol", help="e.g. BTCUSDT")
    p_collect.add_argument("--out", type=Path, default=Path("data/raw"))

    p_parse = sub.add_parser("parse", help="raw captures -> book/trade parquet")
    p_parse.add_argument("--raw", type=Path, default=Path("data/raw"))
    p_parse.add_argument("--out", type=Path, default=Path("data/parsed"))
    p_parse.add_argument("--levels", type=int, default=10)

    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    if args.command == "collect":
        asyncio.run(_collect(args.symbol, args.out))
    elif args.command == "parse":
        from microlab.parse import run_parse

        run_parse(args.raw, args.out, levels=args.levels)


if __name__ == "__main__":
    main()
