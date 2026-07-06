"""Parse stage: raw capture files -> per-hour book/trade Parquet tables.

Incremental: an hour is reprocessed only when its raw file is newer than its
output, so completed hours are skipped and the still-growing current hour is
refreshed on each run. Stale files are assumed to be a contiguous tail of the
archive (only the newest raw file ever grows). When resuming mid-archive, the
file just before the first stale hour is replayed without emitting, so the
book is already synced when emission starts.
"""

from __future__ import annotations

import logging
from pathlib import Path

from microlab.collect import iter_raw
from microlab.replay import Replayer, ReplayStats

log = logging.getLogger(__name__)


def run_parse(raw_dir: Path, out_dir: Path, levels: int = 10) -> ReplayStats:
    book_dir = out_dir / "book"
    trade_dir = out_dir / "trades"
    book_dir.mkdir(parents=True, exist_ok=True)
    trade_dir.mkdir(parents=True, exist_ok=True)

    raw_files = sorted(raw_dir.glob("*.jsonl.gz"))
    todo = [p for p in raw_files if _stale(book_dir / f"{_stem(p)}.parquet", p)]

    total = ReplayStats()
    if not todo:
        log.info("nothing to parse")
        return total

    symbol = _stem(todo[0]).rsplit("_", 2)[0]
    replayer = Replayer(symbol, levels=levels)

    first_idx = raw_files.index(todo[0])
    if first_idx > 0:
        warmup = raw_files[first_idx - 1]
        log.info("warm-up replay: %s", warmup.name)
        replayer.process(iter_raw(warmup), emit=False)

    for path in todo:
        book_df, trade_df, stats = replayer.process(iter_raw(path))
        book_df.write_parquet(book_dir / f"{_stem(path)}.parquet")
        trade_df.write_parquet(trade_dir / f"{_stem(path)}.parquet")
        total.merge(stats)
        log.info(
            "%s: %d book rows, %d trades, %d gaps",
            path.name,
            len(book_df),
            len(trade_df),
            stats.gaps,
        )

    log.info(
        "done: applied=%d stale=%d gaps=%d skipped_unsynced=%d trades=%d snapshots=%d",
        total.applied,
        total.stale,
        total.gaps,
        total.skipped_unsynced,
        total.trades,
        total.snapshots,
    )
    return total


def _stale(out: Path, raw: Path) -> bool:
    return not out.exists() or out.stat().st_mtime <= raw.stat().st_mtime


def _stem(path: Path) -> str:
    return path.name.removesuffix(".jsonl.gz")
