"""E003 — holdout evaluation of insider_net_z_lag2 (rules: scripts/eval/HOLDOUT.md).

    python3 -m scripts.eval.experiments.e003_holdout --run 1 --confirm-holdout

Each run is ONE evaluation. Dates are frozen in RUNS so the runs cannot overlap
or drift. The script refuses to start without --confirm-holdout, before the
run's last close is final, or when the run already has a summary on disk. Log
every run in HOLDOUT.md, pass or fail.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv

load_dotenv(override=True)

from scripts.db.connection import close_pool, get_pool  # noqa: E402
from scripts.eval import analyze, data  # noqa: E402
from scripts.eval.run import _utc  # noqa: E402

OUT = Path("exports/eval/E003_holdout")
BASE = "rf_insider_net_z"
FEATURE = "rf_insider_net_z_lag2"
LAG = 2
DECISIVE_H = 3
HORIZONS = [2, 3, 5]  # 2 and 5 are reported, never decisive
MIN_IC = 0.02
MIN_T = 2.0

#: segments: inclusive signal-date ranges. lead_in: earlier live days that may
#: feed the lag but are never signal days. closes_end is exclusive.
RUNS = {
    1: {
        "segments": [("2026-07-22", "2026-08-09"), ("2026-10-03", "2026-12-02")],
        "lead_in": 0,
        "closes_end": "2026-12-03",
        "gaps": [("2026-06-23", "2026-07-22"), ("2026-08-10", "2026-10-03")],
    },
    2: {
        "segments": [("2026-12-04", "2027-02-02")],
        "lead_in": LAG,
        "closes_end": "2027-02-09",
        "gaps": [],
    },
}


def select_segments(s: pd.DataFrame, segments, lead_in: int = 0) -> pd.DataFrame:
    """Signal rows inside the segments, with the lag computed within each one."""
    parts = []
    for lo, hi in segments:
        lo, hi = pd.Timestamp(lo), pd.Timestamp(hi)
        first = lo - pd.Timedelta(days=lead_in)
        seg = s[(s["date"] >= first) & (s["date"] <= hi)].copy()
        analyze.add_lagged_feature(seg, BASE, LAG)
        parts.append(seg[seg["date"] >= lo])
    return pd.concat(parts, ignore_index=True)


def drop_delisted(s: pd.DataFrame, delisted: dict) -> pd.DataFrame:
    """Drop rows after a ticker's last trading day (the panel would score them as 0%)."""
    last = pd.to_datetime(s["ticker"].map(delisted))
    return s[~(s["date"] > last)].copy()


def daily_ics(panel: pd.DataFrame, h: int) -> pd.Series:
    """Daily cross-sectional Spearman IC, as analyze.ic_table, but unrounded."""
    sub = panel[[FEATURE, f"fwdN_{h}", "date"]].dropna()
    out = {
        d: g[FEATURE].rank().corr(g[f"fwdN_{h}"].rank())
        for d, g in sub.groupby("date")
        if g[FEATURE].nunique() > 3
    }
    return pd.Series(out, dtype=float).dropna().sort_index()


def newey_west_t(x: pd.Series, lags: int = 5) -> float:
    """t-stat of the mean, allowing for autocorrelation from overlapping returns."""
    e = (x - x.mean()).to_numpy()
    n = len(e)
    var = e @ e / n
    for k in range(1, min(lags, n - 1) + 1):
        var += 2 * (1 - k / (lags + 1)) * (e[k:] @ e[:-k]) / n
    return float(x.mean() / np.sqrt(var / n)) if var > 0 else float("nan")


def evaluate(s: pd.DataFrame, closes: pd.DataFrame, run: dict) -> dict:
    sel = select_segments(s, run["segments"], run["lead_in"])
    gaps = [(pd.Timestamp(a), pd.Timestamp(b)) for a, b in run["gaps"]]
    panel = analyze.build_panel(sel, closes, gaps=gaps, horizons=HORIZONS)
    cells = {}
    for h in HORIZONS:
        ic = daily_ics(panel, h)
        wk = ic[ic.index.dayofweek < 5]
        cells[h] = {
            "mean_IC": float(ic.mean()),
            "t": float(ic.mean() / (ic.std(ddof=1) / np.sqrt(len(ic)))),
            "n_days": len(ic),
            "n_weekdays": len(wk),
            "diag_weekday_IC": float(wk.mean()),
            "diag_weekday_newey_west_t": newey_west_t(wk),
        }
    d = cells[DECISIVE_H]
    return {
        "verdict": "PASS" if d["mean_IC"] >= MIN_IC and d["t"] >= MIN_T else "FAIL",
        "decisive_horizon": DECISIVE_H,
        "cells": cells,
    }


async def _run(n: int) -> int:
    run = RUNS[n]
    summary = OUT / f"run{n}_summary.json"
    if summary.exists():
        raise SystemExit(f"run {n} was already evaluated: {summary}")
    if datetime.now(timezone.utc) < _utc(run["closes_end"]):
        raise SystemExit(f"run {n} is not due: needs closes before {run['closes_end']}")
    start = _utc(run["segments"][0][0]) - pd.Timedelta(days=run["lead_in"] + 1)
    end = _utc(run["closes_end"])
    sent = await data.load_sentiment_panel(start, end, granularity="daily")
    closes = await data.load_close_panel(start, end)
    pool = await get_pool()
    rows = await pool.fetch(
        "SELECT ticker, delisted_at::date AS d FROM ticker_universe WHERE delisted_at IS NOT NULL"
    )
    s = drop_delisted(analyze.prepare_daily(sent), {r["ticker"]: r["d"] for r in rows})
    result = {"run": n, "config": run, **evaluate(s, closes, run)}
    OUT.mkdir(parents=True, exist_ok=True)
    summary.write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    print(f"\nLog this run in scripts/eval/HOLDOUT.md: {result['verdict']}")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run", type=int, choices=sorted(RUNS), required=True)
    p.add_argument("--confirm-holdout", action="store_true")
    args = p.parse_args(argv)
    if not args.confirm_holdout:
        raise SystemExit("this spends a holdout evaluation; pass --confirm-holdout")

    async def _main():
        try:
            return await _run(args.run)
        finally:
            await close_pool()

    return asyncio.run(_main())


if __name__ == "__main__":
    sys.exit(main())
