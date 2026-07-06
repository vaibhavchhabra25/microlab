import pytest

from microlab.book import BookDesyncError, OrderBook


def make_book() -> OrderBook:
    book = OrderBook("BTCUSDT")
    book.apply_snapshot(
        last_update_id=100,
        bids=[["100.0", "2.0"], ["99.5", "5.0"], ["99.0", "1.0"]],
        asks=[["100.5", "3.0"], ["101.0", "4.0"], ["101.5", "2.0"]],
    )
    return book


class TestSyncProtocol:
    def test_delta_before_snapshot_raises(self):
        book = OrderBook("BTCUSDT")
        with pytest.raises(BookDesyncError):
            book.apply_delta(1, 2, 0, [], [])

    def test_stale_event_dropped(self):
        book = make_book()
        assert book.apply_delta(90, 99, 89, [["100.0", "9.0"]], []) is False
        assert book.bids[100.0] == 2.0  # unchanged

    def test_first_event_must_straddle_snapshot(self):
        book = make_book()
        # U=105 > L=100: events 101-104 were missed
        with pytest.raises(BookDesyncError):
            book.apply_delta(105, 110, 104, [], [])

    def test_first_event_straddling_applies(self):
        book = make_book()
        assert book.apply_delta(98, 102, 97, [["100.0", "7.0"]], []) is True
        assert book.bids[100.0] == 7.0
        assert book.last_update_id == 102

    def test_continuity_via_pu(self):
        book = make_book()
        book.apply_delta(98, 102, 97, [], [])
        assert book.apply_delta(103, 108, 102, [["99.5", "6.0"]], []) is True
        assert book.bids[99.5] == 6.0

    def test_gap_in_pu_raises(self):
        book = make_book()
        book.apply_delta(98, 102, 97, [], [])
        with pytest.raises(BookDesyncError):
            book.apply_delta(110, 115, 109, [], [])  # pu 109 != local 102


class TestBookState:
    def test_zero_qty_removes_level(self):
        book = make_book()
        book.apply_delta(98, 102, 97, [["100.0", "0"]], [["100.5", "0"]])
        assert 100.0 not in book.bids
        assert 100.5 not in book.asks
        assert book.best_bid == (99.5, 5.0)
        assert book.best_ask == (101.0, 4.0)

    def test_removing_missing_level_is_noop(self):
        book = make_book()
        book.apply_delta(98, 102, 97, [["50.0", "0"]], [])
        assert len(book.bids) == 3

    def test_best_and_mid(self):
        book = make_book()
        assert book.best_bid == (100.0, 2.0)
        assert book.best_ask == (100.5, 3.0)
        assert book.mid == pytest.approx(100.25)
        assert book.spread == pytest.approx(0.5)

    def test_microprice_leans_toward_thin_side(self):
        book = make_book()
        # bid qty 2 < ask qty 3: more sell pressure resting, microprice below mid
        micro = book.microprice()
        assert micro == pytest.approx((2.0 * 100.5 + 3.0 * 100.0) / 5.0)
        assert micro < book.mid

    def test_imbalance(self):
        book = make_book()
        # top-2: bids 2+5=7, asks 3+4=7 -> balanced
        assert book.imbalance(levels=2) == pytest.approx(0.0)
        # top-1: (2-3)/(2+3)
        assert book.imbalance(levels=1) == pytest.approx(-0.2)

    def test_depth_ordering(self):
        book = make_book()
        assert book.depth("bid", 2) == [(100.0, 2.0), (99.5, 5.0)]
        assert book.depth("ask", 2) == [(100.5, 3.0), (101.0, 4.0)]

    def test_empty_book_returns_none(self):
        book = OrderBook("BTCUSDT")
        assert book.best_bid is None
        assert book.mid is None
        assert book.microprice() is None
        assert book.imbalance() is None
