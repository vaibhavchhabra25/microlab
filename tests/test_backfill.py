import hashlib
import io
import zipfile
from datetime import date

import polars as pl
import pytest

from microlab.backfill import (
    ChecksumError,
    _read_zipped_csv,
    _url,
    normalize_book_depth,
    normalize_trades,
)
from microlab.replay import TRADE_SCHEMA


def test_url_layout():
    assert _url("trades", "BTCUSDT", date(2026, 7, 5)) == (
        "https://data.binance.vision/data/futures/um/daily/trades/BTCUSDT/"
        "BTCUSDT-trades-2026-07-05.zip"
    )


def test_normalize_trades_matches_replayer_schema():
    raw = pl.DataFrame(
        {
            "id": [1, 2],
            "price": [63114.9, 63114.8],
            "qty": [0.001, 0.03],
            "quote_qty": [63.1, 1893.4],
            "time": [1783209600140, 1783209600879],
            "is_buyer_maker": [True, False],
        }
    )
    out = normalize_trades(raw)
    assert out.schema == pl.Schema(TRADE_SCHEMA)
    assert out["aggressor"].to_list() == [-1, 1]
    assert out["rx"].to_list() == out["trade_time"].to_list()


def test_normalize_book_depth_parses_timestamps():
    raw = pl.DataFrame(
        {
            "timestamp": ["2026-07-05 00:00:04"],
            "percentage": [-5.0],
            "depth": [8445.555],
            "notional": [5.2e8],
        }
    )
    out = normalize_book_depth(raw)
    assert out["ts"][0] == 1783209604000
    assert out["percentage"][0] == -5.0


def test_read_zipped_csv():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("x.csv", "a,b\n1,2\n")
    df = _read_zipped_csv(buf.getvalue())
    assert df.to_dicts() == [{"a": 1, "b": 2}]


def test_checksum_mismatch_raises(monkeypatch):
    import microlab.backfill as bf

    blob = b"data"
    wrong = hashlib.sha256(b"other").hexdigest()
    monkeypatch.setattr(
        bf, "_fetch", lambda url: blob if not url.endswith(".CHECKSUM") else f"{wrong}  f.zip".encode()
    )
    with pytest.raises(ChecksumError):
        bf._fetch_verified("https://example.com/f.zip")
