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

    p_feat = sub.add_parser("features", help="parsed tables -> 1s research bars")
    p_feat.add_argument("--parsed", type=Path, default=Path("data/parsed"))
    p_feat.add_argument("--out", type=Path, default=Path("data/features"))

    p_ic = sub.add_parser("ic", help="signal IC table + decay plot")
    p_ic.add_argument("--features", type=Path, default=Path("data/features"))
    p_ic.add_argument("--out", type=Path, default=Path("reports"))
    p_ic.add_argument("--horizons", default="1,2,5,10,30,60")

    p_bf = sub.add_parser("backfill", help="download Binance historical daily dumps")
    p_bf.add_argument("symbol", help="e.g. BTCUSDT")
    p_bf.add_argument("--start", required=True, help="YYYY-MM-DD")
    p_bf.add_argument("--end", help="YYYY-MM-DD (default: start)")
    p_bf.add_argument("--datasets", default="trades")
    p_bf.add_argument("--out", type=Path, default=Path("data/backfill"))

    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    if args.command == "collect":
        asyncio.run(_collect(args.symbol, args.out))
    elif args.command == "parse":
        from microlab.parse import run_parse

        run_parse(args.raw, args.out, levels=args.levels)
    elif args.command == "features":
        from microlab.features import run_features

        run_features(args.parsed, args.out)
    elif args.command == "ic":
        import polars as pl

        from microlab.research import run_ic

        horizons = tuple(int(h) for h in args.horizons.split(","))
        table = run_ic(args.features, args.out, horizons=horizons)
        with pl.Config(tbl_rows=-1):
            print(table)
    elif args.command == "backfill":
        from datetime import date

        from microlab.backfill import run_backfill

        start = date.fromisoformat(args.start)
        end = date.fromisoformat(args.end) if args.end else start
        run_backfill(
            args.symbol, start, end,
            datasets=tuple(args.datasets.split(",")), out_dir=args.out,
        )


if __name__ == "__main__":
    main()
