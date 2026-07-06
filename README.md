# microlab

Market microstructure research on crypto limit order books: full-depth book
reconstruction from raw exchange data, short-horizon signal research, price
impact estimation, and optimal execution backtesting.

## Goals

| # | Goal | Done when |
|---|------|-----------|
| G1 | Data integrity | 24h+ continuous capture with zero unrecovered sequence gaps; unit tests cover the Binance book-sync protocol |
| G2 | Signal research | OFI + microprice signals evaluated via information coefficient at 1s–60s horizons, with decay curves |
| G3 | Impact model | Temporary/permanent impact parameters (Kyle's lambda, square-root law) with bootstrap confidence intervals |
| G4 | Execution | Almgren-Chriss trajectories beat TWAP/immediate benchmarks on fee-adjusted implementation shortfall |
| G5 | Reproducibility | One command per stage: collect → parse → features → impact → backtest |

Non-goals: live trading, HFT-grade latency engineering, multi-exchange support.

## Design

Capture is dumb and lossless: the collector writes raw websocket messages
(depth diffs + trades) verbatim with local receive timestamps to
hourly-rotated `.jsonl.gz` files, interleaved with periodic REST depth
snapshots. All book reconstruction happens offline in a replayer, so improved
logic can always be re-run over old captures.

## Setup

```sh
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

## Usage

```sh
# stage 1: capture raw depth + trade streams (Ctrl-C to stop)
microlab collect BTCUSDT --out data/raw

# stage 2: replay raw captures into per-hour book/trade parquet tables
# (incremental: skips already-parsed hours and the still-growing current hour)
microlab parse --raw data/raw --out data/parsed
```

Further stages (features, impact, backtest) are added as the project
progresses.

## Pipeline

1. **Ingestion** — websocket capture of Binance USD-M futures `@depth@100ms`
   diffs and `@aggTrade`, plus periodic REST snapshots.
2. **Book reconstruction** — offline replay into a full-depth `OrderBook`
   (`src/microlab/book.py`), validated against Binance's sequence protocol.
3. **Analytics** — order flow imbalance, microprice, spread/depth dynamics,
   book heatmaps.
4. **Impact model** — Kyle's lambda and square-root law fits from captured
   trades against book depth.
5. **Execution** — Almgren-Chriss optimal trajectories backtested with
   queue-aware fill simulation; implementation shortfall vs TWAP/VWAP.
