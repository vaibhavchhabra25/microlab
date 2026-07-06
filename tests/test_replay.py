import pytest

from microlab.replay import Replayer


def snapshot(last_id=100, bid="100.0", ask="100.5"):
    return {
        "rx": 1000,
        "snapshot": "btcusdt",
        "msg": {
            "lastUpdateId": last_id,
            "bids": [[bid, "2.0"], ["99.5", "5.0"]],
            "asks": [[ask, "3.0"], ["101.0", "4.0"]],
        },
    }


def depth(first, final, prev, bids=(), asks=(), rx=2000):
    return {
        "rx": rx,
        "msg": {
            "stream": "btcusdt@depth@100ms",
            "data": {"E": rx, "U": first, "u": final, "pu": prev, "b": list(bids), "a": list(asks)},
        },
    }


def trade(price="100.2", qty="0.5", maker=False, rx=2000, tid=1):
    return {
        "rx": rx,
        "msg": {
            "stream": "btcusdt@trade",
            "data": {"E": rx, "T": rx, "t": tid, "p": price, "q": qty, "m": maker},
        },
    }


class TestReplay:
    def test_basic_replay_emits_book_rows(self):
        records = [
            snapshot(),
            depth(98, 102, 97, bids=[["100.0", "7.0"]]),
            depth(103, 108, 102, asks=[["100.5", "1.0"]]),
        ]
        book_df, _, stats = Replayer("btcusdt").process(records)
        assert stats.applied == 2 and stats.gaps == 0
        assert len(book_df) == 2
        last = book_df.row(-1, named=True)
        assert last["mid"] == pytest.approx(100.25)
        assert last["bid_qty_1"] == 7.0
        assert last["ask_qty_1"] == 1.0

    def test_stale_deltas_before_first_snapshot_dropped(self):
        records = [depth(1, 5, 0), snapshot(), depth(98, 102, 97)]
        book_df, _, stats = Replayer("btcusdt").process(records)
        assert stats.stale == 1
        assert stats.applied == 1
        assert len(book_df) == 1

    def test_stale_delta_after_snapshot_dropped(self):
        records = [snapshot(last_id=100), depth(90, 95, 89), depth(98, 102, 97)]
        _, _, stats = Replayer("btcusdt").process(records)
        assert stats.stale == 1 and stats.applied == 1

    def test_straddling_delta_before_snapshot_line(self):
        # The REST snapshot is fetched before nearby deltas arrive but written
        # after them, so the straddling delta precedes the snapshot in the file.
        records = [
            depth(98, 102, 97),  # buffered; straddles the snapshot below
            depth(103, 108, 102),  # buffered
            snapshot(last_id=100),
            depth(109, 112, 108),
        ]
        book_df, _, stats = Replayer("btcusdt").process(records)
        assert stats.applied == 3
        assert stats.gaps == 0
        assert stats.skipped_unsynced == 0
        assert len(book_df) == 3

    def test_gap_recovers_at_next_snapshot(self):
        records = [
            snapshot(last_id=100),
            depth(98, 102, 97),
            depth(110, 115, 109),  # pu 109 != 102: gap, buffered
            depth(116, 120, 115),  # buffered
            snapshot(last_id=118),  # drain: 110-115 stale, 116-120 straddles
            depth(121, 125, 120),  # continues normally
        ]
        book_df, _, stats = Replayer("btcusdt").process(records)
        assert stats.gaps == 1
        assert stats.stale == 1
        assert stats.applied == 3
        assert len(book_df) == 3

    def test_trades_emitted_with_aggressor_sign(self):
        records = [trade(maker=False, tid=1), trade(maker=True, tid=2)]
        _, trade_df, stats = Replayer("btcusdt").process(records)
        assert stats.trades == 2
        assert trade_df["aggressor"].to_list() == [1, -1]

    def test_emit_false_updates_state_without_rows(self):
        replayer = Replayer("btcusdt")
        book_df, _, stats = replayer.process([snapshot(), depth(98, 102, 97)], emit=False)
        assert stats.applied == 1
        assert len(book_df) == 0
        # state carried: next batch continues from u=102 without a snapshot
        book_df, _, stats = replayer.process([depth(103, 108, 102)])
        assert stats.applied == 1
        assert len(book_df) == 1
