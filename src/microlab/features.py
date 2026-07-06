"""Feature stage: parsed book/trade tables -> 1-second research bars.

Order flow imbalance follows Cont, Kukanov & Stoikov (2014) at the best
level: quantity added at or behind an improving/holding price counts as
buying (selling) pressure, quantity that vanishes with a retreating price
counts against it. OFI is summed within each bar; book state columns take
the last value in the bar; trade flow is signed by aggressor.

Bars are keyed by epoch second (``sec``). Seconds with no book update are
absent, not null-filled — downstream forward returns must join on ``sec``
rather than shift rows.
"""

from __future__ import annotations

import logging
from pathlib import Path

import polars as pl

log = logging.getLogger(__name__)


def with_ofi(book: pl.DataFrame) -> pl.DataFrame:
    b, pb = pl.col("bid_px_1"), pl.col("bid_px_1").shift(1)
    bq, pbq = pl.col("bid_qty_1"), pl.col("bid_qty_1").shift(1)
    a, pa = pl.col("ask_px_1"), pl.col("ask_px_1").shift(1)
    aq, paq = pl.col("ask_qty_1"), pl.col("ask_qty_1").shift(1)
    ofi = (
        (b >= pb).cast(pl.Float64) * bq
        - (b <= pb).cast(pl.Float64) * pbq
        - (a <= pa).cast(pl.Float64) * aq
        + (a >= pa).cast(pl.Float64) * paq
    )
    return book.with_columns(ofi.alias("ofi"))


def build_bars(book: pl.DataFrame, trades: pl.DataFrame) -> pl.DataFrame:
    book_bars = (
        with_ofi(book)
        .with_columns((pl.col("rx") // 1000).alias("sec"))
        .group_by("sec")
        .agg(
            pl.col("mid").last(),
            pl.col("microprice").last(),
            pl.col("spread").last(),
            pl.col("imbalance_1").mean(),
            pl.col("imbalance_5").mean(),
            pl.col("ofi").sum(),
            pl.len().alias("n_updates"),
        )
        .sort("sec")
    )
    trade_bars = (
        trades.with_columns((pl.col("rx") // 1000).alias("sec"))
        .group_by("sec")
        .agg(
            (pl.col("qty") * pl.col("aggressor")).sum().alias("trade_flow"),
            pl.col("qty").sum().alias("volume"),
            pl.len().alias("n_trades"),
        )
    )
    return book_bars.join(trade_bars, on="sec", how="left").with_columns(
        pl.col("trade_flow").fill_null(0.0),
        pl.col("volume").fill_null(0.0),
        pl.col("n_trades").fill_null(0),
        (pl.col("microprice") - pl.col("mid")).alias("micro_dev"),
    )


def run_features(parsed_dir: Path, out_dir: Path) -> None:
    """Build bars for every parsed hour whose output is missing or stale."""
    out_dir.mkdir(parents=True, exist_ok=True)
    book_dir = parsed_dir / "book"
    trade_dir = parsed_dir / "trades"

    for book_path in sorted(book_dir.glob("*.parquet")):
        out_path = out_dir / book_path.name
        if out_path.exists() and out_path.stat().st_mtime > book_path.stat().st_mtime:
            continue
        book = pl.read_parquet(book_path)
        trade_path = trade_dir / book_path.name
        trades = pl.read_parquet(trade_path) if trade_path.exists() else _empty_trades()
        bars = build_bars(book, trades)
        bars.write_parquet(out_path)
        log.info("%s: %d bars", book_path.name, len(bars))


def _empty_trades() -> pl.DataFrame:
    return pl.DataFrame(
        schema={"rx": pl.Int64, "qty": pl.Float64, "aggressor": pl.Int8}
    )
