import math

import polars as pl
import pytest

from microlab.features import build_bars, with_ofi
from microlab.research import ic_table, spearman_ic, with_forward_returns


def book_frame(rows):
    return pl.DataFrame(
        rows,
        schema={
            "rx": pl.Int64,
            "mid": pl.Float64,
            "microprice": pl.Float64,
            "spread": pl.Float64,
            "imbalance_1": pl.Float64,
            "imbalance_5": pl.Float64,
            "bid_px_1": pl.Float64,
            "bid_qty_1": pl.Float64,
            "ask_px_1": pl.Float64,
            "ask_qty_1": pl.Float64,
        },
    )


def book_row(rx, bid_px, bid_qty, ask_px, ask_qty):
    mid = (bid_px + ask_px) / 2
    return {
        "rx": rx,
        "mid": mid,
        "microprice": mid,
        "spread": ask_px - bid_px,
        "imbalance_1": 0.0,
        "imbalance_5": 0.0,
        "bid_px_1": bid_px,
        "bid_qty_1": bid_qty,
        "ask_px_1": ask_px,
        "ask_qty_1": ask_qty,
    }


class TestOFI:
    def test_qty_change_at_same_prices(self):
        # bid qty 5 -> 7 (+2 buying pressure), ask unchanged (net 0)
        df = with_ofi(
            book_frame(
                [
                    book_row(0, 100.0, 5.0, 100.5, 3.0),
                    book_row(1, 100.0, 7.0, 100.5, 3.0),
                ]
            )
        )
        assert df["ofi"][1] == pytest.approx(2.0)

    def test_both_sides_shift_up(self):
        # bid improves to 100.1@4 (+4), ask retreats from 100.5@3 (+3)
        df = with_ofi(
            book_frame(
                [
                    book_row(0, 100.0, 5.0, 100.5, 3.0),
                    book_row(1, 100.1, 4.0, 100.6, 2.0),
                ]
            )
        )
        assert df["ofi"][1] == pytest.approx(7.0)

    def test_first_row_is_null(self):
        df = with_ofi(book_frame([book_row(0, 100.0, 5.0, 100.5, 3.0)]))
        assert df["ofi"][0] is None


class TestBars:
    def test_aggregation_and_trade_join(self):
        book = book_frame(
            [
                book_row(1000, 100.0, 5.0, 100.5, 3.0),
                book_row(1500, 100.0, 7.0, 100.5, 3.0),  # same sec, ofi +2
                book_row(2100, 100.1, 7.0, 100.6, 3.0),  # next sec
            ]
        )
        trades = pl.DataFrame(
            {"rx": [1200, 1300], "qty": [0.5, 0.2], "aggressor": [1, -1]},
            schema={"rx": pl.Int64, "qty": pl.Float64, "aggressor": pl.Int8},
        )
        bars = build_bars(book, trades).sort("sec")
        assert bars["sec"].to_list() == [1, 2]
        first = bars.row(0, named=True)
        assert first["n_updates"] == 2
        assert first["ofi"] == pytest.approx(2.0)
        assert first["trade_flow"] == pytest.approx(0.3)
        assert first["volume"] == pytest.approx(0.7)
        # sec 2 has no trades: filled with zeros, not nulls
        second = bars.row(1, named=True)
        assert second["trade_flow"] == 0.0 and second["n_trades"] == 0


class TestIC:
    def bars_with_signal(self, n=200):
        # signal at t deterministically drives the return t -> t+1
        sig = [math.sin(t * 0.7) for t in range(n)]
        mid = [100.0]
        for t in range(n - 1):
            mid.append(mid[-1] * math.exp(sig[t] * 1e-4))
        return pl.DataFrame({"sec": range(n), "mid": mid, "sig": sig})

    def test_perfect_signal_has_ic_one(self):
        bars = with_forward_returns(self.bars_with_signal(), (1,))
        ic, n = spearman_ic(bars, "sig", "ret_1")
        assert n == 199  # last sec has no forward mid
        assert ic == pytest.approx(1.0)

    def test_forward_return_respects_sec_gaps(self):
        bars = pl.DataFrame({"sec": [0, 1, 3], "mid": [100.0, 101.0, 102.0]})
        out = with_forward_returns(bars, (1,))
        # sec 1 has no sec-2 bar: forward return must be null, not sec-3's mid
        assert out["ret_1"][1] is None
        assert out["ret_1"][0] == pytest.approx(math.log(101.0 / 100.0))

    def test_ic_table_shape(self):
        table = ic_table(self.bars_with_signal(), signals=("sig",), horizons=(1, 5))
        assert table.columns == ["signal", "horizon_s", "ic", "n", "null_2se"]
        assert len(table) == 2
        assert table.filter(pl.col("horizon_s") == 1)["ic"][0] == pytest.approx(1.0)
