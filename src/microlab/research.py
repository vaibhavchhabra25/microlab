"""IC stage: signal information coefficients against forward mid returns.

For each signal and horizon h, the Spearman rank correlation between the
signal at second t and the log mid return t -> t+h. Forward mids are joined
on the ``sec`` key (bars can have gaps), and observations are sampled
non-overlapping (every h-th second) so N is not inflated by overlapping,
autocorrelated return windows.
"""

from __future__ import annotations

import logging
import math
from pathlib import Path

import polars as pl

log = logging.getLogger(__name__)

DEFAULT_SIGNALS = ("ofi", "micro_dev", "imbalance_1", "imbalance_5", "trade_flow")
DEFAULT_HORIZONS = (1, 2, 5, 10, 30, 60)


def load_bars(features_dir: Path) -> pl.DataFrame:
    files = sorted(features_dir.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no feature bars in {features_dir}")
    return (
        pl.concat([pl.read_parquet(f) for f in files])
        .sort("sec")
        .unique(subset="sec", keep="last", maintain_order=True)
    )


def with_forward_returns(bars: pl.DataFrame, horizons: tuple[int, ...]) -> pl.DataFrame:
    for h in horizons:
        fwd = bars.select(
            (pl.col("sec") - h).alias("sec"), pl.col("mid").alias(f"_mid_fwd_{h}")
        )
        bars = bars.join(fwd, on="sec", how="left").with_columns(
            (pl.col(f"_mid_fwd_{h}") / pl.col("mid")).log().alias(f"ret_{h}")
        ).drop(f"_mid_fwd_{h}")
    return bars


def spearman_ic(df: pl.DataFrame, signal: str, ret: str) -> tuple[float | None, int]:
    sub = df.select(signal, ret).drop_nulls().drop_nans()
    n = len(sub)
    if n < 3:
        return None, n
    ic = sub.select(
        pl.corr(pl.col(signal).rank(), pl.col(ret).rank())
    ).item()
    return ic, n


def ic_table(
    bars: pl.DataFrame,
    signals: tuple[str, ...] = DEFAULT_SIGNALS,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
) -> pl.DataFrame:
    bars = with_forward_returns(bars, horizons)
    rows = []
    for h in horizons:
        sample = bars.filter(pl.col("sec") % h == 0) if h > 1 else bars
        for sig in signals:
            ic, n = spearman_ic(sample, sig, f"ret_{h}")
            rows.append(
                {
                    "signal": sig,
                    "horizon_s": h,
                    "ic": ic,
                    "n": n,
                    # asymptotic 2-sigma band under the null, valid because
                    # observations are non-overlapping
                    "null_2se": 2.0 / math.sqrt(n) if n >= 3 else None,
                }
            )
    return pl.DataFrame(rows)


def run_ic(
    features_dir: Path,
    out_dir: Path,
    signals: tuple[str, ...] = DEFAULT_SIGNALS,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
) -> pl.DataFrame:
    out_dir.mkdir(parents=True, exist_ok=True)
    bars = load_bars(features_dir)
    log.info("loaded %d bars spanning %.1f hours", len(bars), len(bars) / 3600)

    table = ic_table(bars, signals, horizons)
    table.write_csv(out_dir / "ic_table.csv")
    _plot_decay(table, out_dir / "ic_decay.png")
    return table


def _plot_decay(table: pl.DataFrame, path: Path) -> None:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        log.warning("matplotlib not installed; skipping decay plot")
        return

    fig, ax = plt.subplots(figsize=(8, 5))
    for sig in table["signal"].unique(maintain_order=True):
        sub = table.filter(pl.col("signal") == sig).sort("horizon_s")
        ax.plot(sub["horizon_s"], sub["ic"], marker="o", label=sig)
    null = table.group_by("horizon_s").agg(pl.col("null_2se").max()).sort("horizon_s")
    ax.fill_between(
        null["horizon_s"], -null["null_2se"], null["null_2se"],
        alpha=0.15, color="gray", label="null ±2se",
    )
    ax.axhline(0, color="black", lw=0.5)
    ax.set_xscale("log")
    ax.set_xlabel("horizon (s)")
    ax.set_ylabel("Spearman IC")
    ax.set_title("Signal IC decay vs forward mid return")
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    log.info("wrote %s", path)
