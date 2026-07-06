"""Backfill stage: Binance historical daily dumps -> normalized Parquet.

data.binance.vision publishes free daily zips per symbol. For USD-M futures
the useful ones are ``trades`` (per-fill) and ``bookDepth`` (aggregate
depth/notional at +-1..5% bands, ~25s cadence). No L1/bookTicker history is
published, so event-level book research relies on our own capture; backfill
covers trade-based work (impact fits, long-history flow studies).

Downloads are verified against the published sha256 checksum. Normalized
trades use the same schema the replayer emits, with ``rx`` set to the
exchange timestamp — no local receive time exists for historical data.
"""

from __future__ import annotations

import hashlib
import io
import logging
import urllib.error
import urllib.request
import zipfile
from datetime import date, timedelta
from pathlib import Path

import polars as pl

log = logging.getLogger(__name__)

BASE_URL = "https://data.binance.vision/data/futures/um/daily"
DATASETS = ("trades", "bookDepth")


class ChecksumError(Exception):
    """Downloaded archive does not match its published sha256."""


def _url(dataset: str, symbol: str, day: date) -> str:
    return f"{BASE_URL}/{dataset}/{symbol}/{symbol}-{dataset}-{day.isoformat()}.zip"


def _fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as resp:
        return resp.read()


def _fetch_verified(url: str) -> bytes:
    blob = _fetch(url)
    expected = _fetch(url + ".CHECKSUM").decode().split()[0]
    actual = hashlib.sha256(blob).hexdigest()
    if actual != expected:
        raise ChecksumError(f"{url}: sha256 {actual} != published {expected}")
    return blob


def _read_zipped_csv(blob: bytes, **kwargs) -> pl.DataFrame:
    with zipfile.ZipFile(io.BytesIO(blob)) as zf:
        name = zf.namelist()[0]
        return pl.read_csv(zf.read(name), **kwargs)


def normalize_trades(raw: pl.DataFrame) -> pl.DataFrame:
    return raw.select(
        pl.col("time").alias("rx"),
        pl.col("time").alias("trade_time"),
        pl.col("id").alias("trade_id"),
        pl.col("price").cast(pl.Float64),
        pl.col("qty").cast(pl.Float64),
        # buyer was maker -> the aggressor sold
        pl.when(pl.col("is_buyer_maker")).then(-1).otherwise(1).cast(pl.Int8).alias("aggressor"),
    )


def normalize_book_depth(raw: pl.DataFrame) -> pl.DataFrame:
    return raw.select(
        pl.col("timestamp")
        .str.to_datetime("%Y-%m-%d %H:%M:%S", time_zone="UTC")
        .dt.epoch("ms")
        .alias("ts"),
        pl.col("percentage").cast(pl.Float64),
        pl.col("depth").cast(pl.Float64),
        pl.col("notional").cast(pl.Float64),
    )


_NORMALIZERS = {"trades": normalize_trades, "bookDepth": normalize_book_depth}


def run_backfill(
    symbol: str,
    start: date,
    end: date,
    datasets: tuple[str, ...] = ("trades",),
    out_dir: Path = Path("data/backfill"),
) -> None:
    symbol = symbol.upper()
    for dataset in datasets:
        if dataset not in _NORMALIZERS:
            raise ValueError(f"unknown dataset {dataset!r}; choose from {DATASETS}")

    day = start
    while day <= end:
        for dataset in datasets:
            dest_dir = out_dir / dataset
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest = dest_dir / f"{symbol}-{day.isoformat()}.parquet"
            if dest.exists():
                continue
            url = _url(dataset, symbol, day)
            try:
                blob = _fetch_verified(url)
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    log.warning("not published (yet?): %s", url)
                    continue
                raise
            df = _NORMALIZERS[dataset](_read_zipped_csv(blob))
            df.write_parquet(dest)
            log.info("%s %s %s: %d rows", symbol, dataset, day, len(df))
        day += timedelta(days=1)
