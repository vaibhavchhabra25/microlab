"""Offline replay of raw captures into book-state and trade Parquet tables.

Buffering is still required offline: a snapshot's ``lastUpdateId`` reflects
when the REST response was *fetched*, but deltas received meanwhile are
written to the file *before* the snapshot line — so the delta that straddles
the snapshot may precede it in the file. While unsynced, deltas are buffered;
when a snapshot arrives, the buffer is drained through the sync protocol
(stale deltas drop, the straddling one seeds continuity). A sequence gap
(e.g. across a collector restart) invalidates the book until the next
recorded snapshot, and the unsynced stretch is counted, not emitted.

Outputs per capture hour:
  book:   one row per applied depth delta — top-N levels plus derived
          features (mid, spread, microprice, imbalance).
  trades: one row per fill, with aggressor sign (+1 buy, -1 sell).
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass

import polars as pl

from microlab.book import BookDesyncError, OrderBook

log = logging.getLogger(__name__)

IMBALANCE_LEVELS = (1, 5, 10)


@dataclass
class ReplayStats:
    snapshots: int = 0
    applied: int = 0
    stale: int = 0
    gaps: int = 0
    skipped_unsynced: int = 0
    trades: int = 0

    def merge(self, other: ReplayStats) -> None:
        for name in vars(self):
            setattr(self, name, getattr(self, name) + getattr(other, name))


class Replayer:
    """Stateful replayer; feed it record iterables in chronological order."""

    # deltas kept while unsynced, awaiting a snapshot to drain them against;
    # covers ~35 min at the 100ms stream cadence, >> the snapshot interval
    PENDING_MAX = 20_000

    def __init__(self, symbol: str, levels: int = 10) -> None:
        self.book = OrderBook(symbol.upper())
        self.levels = levels
        self._synced = False
        self._pending: deque[tuple[int, dict]] = deque()

    def process(
        self, records, emit: bool = True
    ) -> tuple[pl.DataFrame, pl.DataFrame, ReplayStats]:
        stats = ReplayStats()
        book_rows: list[dict] = []
        trade_rows: list[dict] = []

        for rec in records:
            msg = rec["msg"]
            if "snapshot" in rec:
                self._on_snapshot(msg, stats, book_rows if emit else None)
            elif msg.get("stream", "").endswith("@depth@100ms"):
                self._on_depth(rec["rx"], msg["data"], stats, book_rows if emit else None)
            elif msg.get("stream", "").endswith("@trade"):
                d = msg["data"]
                trade_rows.append(
                    {
                        "rx": rec["rx"],
                        "trade_time": d["T"],
                        "trade_id": d["t"],
                        "price": float(d["p"]),
                        "qty": float(d["q"]),
                        # m=True: buyer was maker, so the aggressor sold
                        "aggressor": -1 if d["m"] else 1,
                    }
                )
                stats.trades += 1

        return (
            pl.DataFrame(book_rows, schema=self._book_schema()),
            pl.DataFrame(trade_rows, schema=TRADE_SCHEMA),
            stats,
        )

    def _on_snapshot(self, msg: dict, stats: ReplayStats, out: list[dict] | None) -> None:
        self.book.apply_snapshot(msg["lastUpdateId"], msg["bids"], msg["asks"])
        self._synced = True
        stats.snapshots += 1
        pending, self._pending = self._pending, deque()
        while pending:
            rx, d = pending.popleft()
            if not self._apply(rx, d, stats, out):
                # discontinuity inside the buffered stretch; the failing delta
                # and the rest may still straddle a later snapshot
                self._buffer(rx, d, stats)
                for item in pending:
                    self._buffer(*item, stats)
                break

    def _on_depth(
        self, rx: int, d: dict, stats: ReplayStats, out: list[dict] | None
    ) -> None:
        if not self._synced or not self._apply(rx, d, stats, out):
            self._buffer(rx, d, stats)

    def _apply(
        self, rx: int, d: dict, stats: ReplayStats, out: list[dict] | None
    ) -> bool:
        """Apply one delta to a synced book. Returns False on desync."""
        try:
            applied = self.book.apply_delta(d["U"], d["u"], d["pu"], d["b"], d["a"])
        except BookDesyncError:
            stats.gaps += 1
            self._synced = False
            return False
        if applied:
            stats.applied += 1
            if out is not None:
                out.append(self._book_row(rx, d))
        else:
            stats.stale += 1
        return True

    def _buffer(self, rx: int, d: dict, stats: ReplayStats) -> None:
        if len(self._pending) >= self.PENDING_MAX:
            self._pending.popleft()
            stats.skipped_unsynced += 1
        self._pending.append((rx, d))

    def _book_row(self, rx: int, d: dict) -> dict:
        book = self.book
        row = {
            "rx": rx,
            "event_time": d["E"],
            "update_id": d["u"],
            "mid": book.mid,
            "spread": book.spread,
            "microprice": book.microprice(),
        }
        for n in IMBALANCE_LEVELS:
            row[f"imbalance_{n}"] = book.imbalance(n)
        for side in ("bid", "ask"):
            depth = book.depth(side, self.levels)
            for i in range(self.levels):
                px, qty = depth[i] if i < len(depth) else (None, None)
                row[f"{side}_px_{i + 1}"] = px
                row[f"{side}_qty_{i + 1}"] = qty
        return row

    def _book_schema(self) -> dict:
        schema = {
            "rx": pl.Int64,
            "event_time": pl.Int64,
            "update_id": pl.Int64,
            "mid": pl.Float64,
            "spread": pl.Float64,
            "microprice": pl.Float64,
        }
        for n in IMBALANCE_LEVELS:
            schema[f"imbalance_{n}"] = pl.Float64
        for side in ("bid", "ask"):
            for i in range(self.levels):
                schema[f"{side}_px_{i + 1}"] = pl.Float64
                schema[f"{side}_qty_{i + 1}"] = pl.Float64
        return schema


TRADE_SCHEMA = {
    "rx": pl.Int64,
    "trade_time": pl.Int64,
    "trade_id": pl.Int64,
    "price": pl.Float64,
    "qty": pl.Float64,
    "aggressor": pl.Int8,
}
