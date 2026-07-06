"""Limit order book maintained from Binance USD-M futures depth diff events.

Sync protocol (per Binance futures docs):
  1. Buffer diff events from the ``<symbol>@depth`` websocket stream.
  2. Fetch a REST snapshot; let L = its ``lastUpdateId``.
  3. Drop buffered events with ``u`` < L.
  4. The first applied event must satisfy ``U`` <= L <= ``u``.
  5. Every subsequent event must have ``pu`` equal to the previous event's ``u``;
     otherwise the local book has diverged and must be rebuilt from a new snapshot.
"""

from __future__ import annotations

from collections.abc import Iterable

from sortedcontainers import SortedDict

PriceQty = tuple[float, float]


class BookDesyncError(Exception):
    """Sequence continuity broken; caller must rebuild from a fresh snapshot."""


class OrderBook:
    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self.bids: SortedDict = SortedDict()  # price -> qty
        self.asks: SortedDict = SortedDict()
        self.last_update_id: int | None = None
        self._synced = False

    # -- construction ------------------------------------------------------

    def apply_snapshot(
        self,
        last_update_id: int,
        bids: Iterable[Iterable[str | float]],
        asks: Iterable[Iterable[str | float]],
    ) -> None:
        self.bids.clear()
        self.asks.clear()
        for price, qty in bids:
            self.bids[float(price)] = float(qty)
        for price, qty in asks:
            self.asks[float(price)] = float(qty)
        self.last_update_id = last_update_id
        self._synced = False

    def apply_delta(
        self,
        first_id: int,
        final_id: int,
        prev_final_id: int,
        bids: Iterable[Iterable[str | float]],
        asks: Iterable[Iterable[str | float]],
    ) -> bool:
        """Apply one diff event. Returns False if the event is stale (pre-snapshot).

        Raises BookDesyncError on any sequence gap.
        """
        if self.last_update_id is None:
            raise BookDesyncError("snapshot required before deltas")
        if final_id < self.last_update_id:
            return False
        if not self._synced:
            if not (first_id <= self.last_update_id <= final_id):
                raise BookDesyncError(
                    f"first event [{first_id}, {final_id}] does not straddle "
                    f"snapshot id {self.last_update_id}"
                )
            self._synced = True
        elif prev_final_id != self.last_update_id:
            raise BookDesyncError(
                f"gap: event pu={prev_final_id} != local u={self.last_update_id}"
            )

        for price, qty in bids:
            self._set(self.bids, price, qty)
        for price, qty in asks:
            self._set(self.asks, price, qty)
        self.last_update_id = final_id
        return True

    @staticmethod
    def _set(side: SortedDict, price: str | float, qty: str | float) -> None:
        price, qty = float(price), float(qty)
        if qty == 0.0:
            side.pop(price, None)
        else:
            side[price] = qty

    # -- state -------------------------------------------------------------

    @property
    def best_bid(self) -> PriceQty | None:
        return self.bids.peekitem(-1) if self.bids else None

    @property
    def best_ask(self) -> PriceQty | None:
        return self.asks.peekitem(0) if self.asks else None

    @property
    def mid(self) -> float | None:
        if not (self.bids and self.asks):
            return None
        return (self.best_bid[0] + self.best_ask[0]) / 2.0

    @property
    def spread(self) -> float | None:
        if not (self.bids and self.asks):
            return None
        return self.best_ask[0] - self.best_bid[0]

    def microprice(self) -> float | None:
        """Queue-imbalance-weighted mid: leans toward the thinner side's price."""
        if not (self.bids and self.asks):
            return None
        bid_p, bid_q = self.best_bid
        ask_p, ask_q = self.best_ask
        return (bid_q * ask_p + ask_q * bid_p) / (bid_q + ask_q)

    def imbalance(self, levels: int = 5) -> float | None:
        """(bid_vol - ask_vol) / (bid_vol + ask_vol) over the top ``levels``."""
        if not (self.bids and self.asks):
            return None
        bid_vol = sum(q for _, q in self.depth("bid", levels))
        ask_vol = sum(q for _, q in self.depth("ask", levels))
        total = bid_vol + ask_vol
        return (bid_vol - ask_vol) / total if total else None

    def depth(self, side: str, levels: int) -> list[PriceQty]:
        """Top ``levels`` of one side, best price first."""
        if side == "bid":
            items = reversed(self.bids.items()[-levels:])
        elif side == "ask":
            items = self.asks.items()[:levels]
        else:
            raise ValueError(f"side must be 'bid' or 'ask', got {side!r}")
        return list(items)
