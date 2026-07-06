# microlab — project documentation

## What this is

microlab is an end-to-end market microstructure research project: it captures
raw limit order book (LOB) data from a live exchange, reconstructs the full
book, extracts short-horizon predictive signals, estimates how trading moves
prices, and uses that impact model to backtest optimal execution strategies.

The point is to cover the *entire* quant research workflow — data engineering,
market mechanics, signal research, econometric estimation, and strategy
evaluation — with the rigor each stage deserves, rather than backtesting a
strategy on someone else's clean data. Crypto (Binance USD-M futures) is the
venue because it is the only market where full-depth, event-level order book
data is free: the same methods apply to equities or futures, but the data
there costs thousands of dollars.

## Background concepts

- **Limit order book (LOB)** — the exchange's ledger of resting buy (bid) and
  sell (ask) orders at each price. Its shape and dynamics are the raw
  material of short-horizon price formation.
- **Diff-depth sync protocol** — Binance streams book *changes*, not states.
  A REST snapshot seeds the book; each delta carries sequence numbers
  (`U`/`u`/`pu`) that must chain without gaps, otherwise the local book has
  silently diverged and must be rebuilt.
- **Order flow imbalance (OFI)** — Cont, Kukanov & Stoikov (2014): net
  buying vs selling pressure implied by best-level quote changes. A classic
  short-horizon return predictor.
- **Microprice** — queue-imbalance-weighted mid price; leans toward the
  thinner side and is a better estimate of the "true" price than the mid.
- **Information coefficient (IC)** — rank correlation between a signal now
  and the return realized over the next h seconds; plotted against h it gives
  the signal's decay curve.
- **Price impact** — trading moves prices: Kyle's lambda (linear price
  response to signed flow) and the empirical square-root law (cost grows
  with the square root of order size) quantify this.
- **Optimal execution** — Almgren & Chriss (2001): given impact costs and
  risk aversion, the optimal schedule for working a large order over time,
  evaluated by implementation shortfall against benchmarks like TWAP.

## Goals

| # | Goal | Done when |
|---|------|-----------|
| G1 | Data integrity | 24h+ continuous capture with zero unrecovered sequence gaps; unit tests cover the Binance book-sync protocol |
| G2 | Signal research | OFI + microprice signals evaluated via IC at 1s–60s horizons, with decay curves |
| G3 | Impact model | Temporary/permanent impact parameters (Kyle's lambda, square-root law) with bootstrap confidence intervals |
| G4 | Execution | Almgren-Chriss trajectories beat TWAP/immediate benchmarks on fee-adjusted implementation shortfall |
| G5 | Reproducibility | One command per stage: collect → parse → features → impact → backtest |

Non-goals: live trading, HFT-grade latency engineering, multi-exchange
support.

## Design principles

1. **Capture is dumb and lossless.** The collector writes raw websocket
   messages verbatim (plus local receive timestamps) with periodic REST
   snapshots interleaved. All interpretation happens offline in a replayer,
   so a bug in downstream logic never costs captured data, and improved
   logic can be re-run over old captures.
2. **Every stage is incremental and idempotent.** Stages communicate through
   per-hour Parquet files and reprocess only what changed (mtime-based), so
   the whole pipeline can be re-run cheaply as data accumulates.
3. **Two complementary data sources.** Binance publishes no historical
   L1/bookTicker data for futures, so event-level book research is only
   possible from our own capture; the `backfill` stage downloads official
   daily trade dumps (checksum-verified) for months of per-fill history to
   power impact estimation. The collector is the data moat; backfill is the
   long-history workhorse.
4. **Honest statistics.** IC observations are sampled non-overlapping per
   horizon so N is not inflated by autocorrelated windows; impact parameters
   will carry bootstrap confidence intervals, not just point estimates.

## Pipeline and status

### Phase 1 — Capture & book engine (done)

`microlab collect` records depth diffs + per-fill trades to hourly-rotated
`.jsonl.gz` with 5-minute snapshots; survives disconnects and SIGTERM, and
the reader tolerates truncated tails from crashes. `OrderBook` implements
the full futures sync protocol (straddle check, `pu` continuity, desync
detection) plus microprice, imbalance, and depth queries.

Field notes: the `@aggTrade` stream silently delivers nothing on
`fstream.binance.com`, so the collector uses `@trade` (per-fill — better for
impact work anyway).

### Phase 2 — Offline replay & parse (done)

`microlab parse` replays raw captures into per-hour Parquet: a `book` table
(one row per applied delta, top-10 levels + derived features) and a `trades`
table (per fill, aggressor-signed). Sequence gaps invalidate the book until
the next snapshot and are counted, not silently absorbed.

Field notes: offline replay still needs delta buffering — the REST snapshot
is *fetched* before nearby deltas arrive but *written* after them, so the
delta that straddles the snapshot precedes it in the file. The first
implementation dropped those deltas and the book silently stayed dead for
minutes; a regression test now pins this scenario.

### Phase 3 — Features & signal research (done)

`microlab features` builds 1-second bars: OFI (summed within bar),
microprice deviation, queue imbalance at 1/5 levels, aggressor-signed trade
flow. `microlab ic` computes Spearman ICs against forward mid returns at
1–60s horizons (forward mids joined on the second key, robust to gaps) and
writes `reports/ic_table.csv` + `reports/ic_decay.png`.

First results (25 minutes of capture, 2026-07-07): microprice deviation
IC ≈ 0.32 at 1s decaying into the null band by ~10s; OFI and imbalance
≈ 0.15–0.23 at short horizons — the textbook shape. Horizons ≥ 10s are noise
at this sample size; to be re-run on 24h+ of capture. Note that IC measures
predictability, not tradability: these signals are far below the fee+spread
hurdle, which is exactly why the project frames them as inputs to execution
rather than as an alpha strategy.

### Backfill — historical trade data (done)

`microlab backfill` downloads Binance's official daily dumps
(`data.binance.vision`), verifies published sha256 checksums, and normalizes
into the same Parquet schemas the replayer emits. Currently loaded: 7 days
of BTCUSDT (2026-06-29 → 2026-07-05), 27M trades spanning a 3x daily-volume
range, plus `bookDepth` liquidity bands (±1–5% depth, ~25s cadence).

### Phase 4 — Price impact model (next)

Estimate from backfill trades + own-capture quotes:

- **Kyle's lambda**: regress short-window price changes on signed order flow
  (per 1s/10s bins); stability across days and volume regimes.
- **Square-root law**: aggregate signed flow into metaorder proxies and fit
  cost ∝ σ · √(Q/V); compare against the linear model.
- **Temporary vs permanent decomposition**: response of mid to a trade at
  increasing lags (propagator-style decay curve).
- Bootstrap (block) confidence intervals on all parameters; out-of-sample
  day-by-day validation.

### Phase 5 — Optimal execution backtest (after 4)

- Almgren-Chriss optimal trajectories parameterized by the Phase 4 impact
  estimates and realized volatility.
- Queue-aware fill simulation against the reconstructed book (limit orders
  earn the spread but wait in queue; market orders pay impact).
- Implementation shortfall distributions vs TWAP and immediate execution,
  fee-adjusted (maker/taker), across order sizes — the capacity curve.

### Data plan

Live capture is paused (2026-07-07) and resumes after ~2 days; the G1 goal
needs one clean 24h+ continuous run, possibly on an always-on VPS. All
Phase 4 estimation can proceed on backfill data meanwhile.

## Repository layout

```
src/microlab/
  collect.py    # phase 1: raw websocket capture
  book.py       # phase 1: order book + sync protocol
  replay.py     # phase 2: capture -> book states/trades
  parse.py      # phase 2: incremental parquet stage
  features.py   # phase 3: 1s research bars
  research.py   # phase 3: IC tables + decay plots
  backfill.py   # historical daily dumps
  cli.py        # one subcommand per stage
tests/          # protocol edge cases, feature math, IC framework
data/           # gitignored: raw/, parsed/, features/, backfill/
reports/        # gitignored: generated tables and figures
```
