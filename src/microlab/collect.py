"""Lossless raw capture of Binance futures depth diffs + trades.

Design: the collector is deliberately dumb. It writes every websocket message
verbatim (plus a local receive timestamp) to hourly-rotated ``.jsonl.gz`` files,
and interleaves periodic REST depth snapshots so any file can seed an offline
book reconstruction. All parsing and book-building happens offline in the
replayer — a bug there never costs captured data.

Line format: ``{"rx": <epoch_ms>, "msg": <verbatim payload>}``. Snapshot lines
use ``{"rx": ..., "snapshot": <symbol>, "msg": <REST response>}``.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
import websockets

log = logging.getLogger(__name__)

WS_BASE = "wss://fstream.binance.com/stream"
SNAPSHOT_URL = "https://fapi.binance.com/fapi/v1/depth"
SNAPSHOT_DEPTH = 1000
SNAPSHOT_INTERVAL_S = 5 * 60  # bounds worst-case resync loss after a desync
RECONNECT_BACKOFF_S = 5


class RawCollector:
    def __init__(self, symbol: str, out_dir: Path) -> None:
        self.symbol = symbol.lower()
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self._fh: gzip.GzipFile | None = None
        self._fh_hour: str | None = None
        self._n_written = 0

    async def run(self) -> None:
        try:
            while True:
                try:
                    await self._session()
                except (
                    websockets.ConnectionClosed,
                    aiohttp.ClientError,
                    asyncio.TimeoutError,
                    OSError,
                ) as exc:
                    log.warning(
                        "session dropped (%s); reconnecting in %ss", exc, RECONNECT_BACKOFF_S
                    )
                    await asyncio.sleep(RECONNECT_BACKOFF_S)
        finally:
            if self._fh is not None:
                self._fh.close()
                log.info("closed capture file (%d lines)", self._n_written)

    async def _session(self) -> None:
        streams = f"{self.symbol}@depth@100ms/{self.symbol}@trade"
        url = f"{WS_BASE}?streams={streams}"
        async with websockets.connect(url, ping_interval=15, ping_timeout=30) as ws:
            log.info("connected: %s", streams)
            snapshot_task = asyncio.create_task(self._snapshot_loop())
            try:
                async for raw in ws:
                    if isinstance(raw, bytes):
                        raw = raw.decode()
                    self._write(f'{{"rx":{time.time_ns() // 1_000_000},"msg":{raw}}}')
            finally:
                snapshot_task.cancel()

    async def _snapshot_loop(self) -> None:
        # First snapshot fires after the stream is open, so buffered diffs
        # always straddle it — required by the book sync protocol.
        async with aiohttp.ClientSession() as http:
            while True:
                try:
                    async with http.get(
                        SNAPSHOT_URL,
                        params={"symbol": self.symbol.upper(), "limit": SNAPSHOT_DEPTH},
                        timeout=aiohttp.ClientTimeout(total=10),
                    ) as resp:
                        resp.raise_for_status()
                        body = await resp.text()
                    ms = time.time_ns() // 1_000_000
                    self._write(f'{{"rx":{ms},"snapshot":"{self.symbol}","msg":{body}}}')
                    log.info("snapshot written")
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    log.warning("snapshot failed (%s); retrying in 10s", exc)
                    await asyncio.sleep(10)
                    continue
                await asyncio.sleep(SNAPSHOT_INTERVAL_S)

    def _write(self, line: str) -> None:
        hour = datetime.now(timezone.utc).strftime("%Y%m%d_%H")
        if hour != self._fh_hour:
            if self._fh is not None:
                self._fh.close()
                log.info("rotated file (%d lines)", self._n_written)
            path = self.out_dir / f"{self.symbol}_{hour}.jsonl.gz"
            self._fh = gzip.open(path, "at")
            self._fh_hour = hour
            self._n_written = 0
        self._fh.write(line + "\n")
        self._n_written += 1


def iter_raw(path: Path):
    """Yield parsed records from a capture file.

    Tolerates a truncated tail (collector killed mid-write): reading stops at
    the last complete record with a warning instead of raising.
    """
    with gzip.open(path, "rt") as fh:
        try:
            for line in fh:
                yield json.loads(line)
        except (EOFError, json.JSONDecodeError):
            log.warning("truncated tail in %s; stopped at last complete record", path)
