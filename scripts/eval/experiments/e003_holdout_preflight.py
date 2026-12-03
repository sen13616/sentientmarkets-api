"""E003 holdout preflight — data quality ONLY. Loads no prices/returns, computes no IC.

    python3 -m scripts.eval.experiments.e003_holdout_preflight

Reproduces the 2026-12-01 preflight table in scripts/eval/HOLDOUT.md (END is
fixed for that reason). Read-only.
"""

import asyncio
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import pandas as pd
from dotenv import load_dotenv

load_dotenv(override=True)

from pipeline.features.positioning import (  # noqa: E402
    _INSIDER_LOOKBACK_DAYS,
    insider_net_z_from_daily,
)
from scripts.db.connection import close_pool, get_pool  # noqa: E402
from scripts.eval import analyze, data  # noqa: E402

START = datetime(2026, 7, 3, tzinfo=timezone.utc)
END = datetime(2026, 12, 2, tzinfo=timezone.utc)
LIVE_FROM = pd.Timestamp("2026-07-22")
GAP = (pd.Timestamp("2026-08-10"), pd.Timestamp("2026-10-03"))


def segment(d):
    if d < LIVE_FROM:
        return "A_backfilled_07-03..07-21"
    if d < GAP[0]:
        return "B_live_07-22..08-09"
    if d < GAP[1]:
        return "X_gap(should be empty)"
    return "C_live_10-03..now"


async def main():
    sent = await data.load_sentiment_panel(START, END, granularity="daily")  # served only
    s = analyze.prepare_daily(sent)
    s["seg"] = s["date"].map(segment)
    out = {}

    # 1. coverage (weekdays only; insider is a daily-cadence feature)
    wk = s[s["date"].dt.dayofweek < 5]
    cov = (
        wk.groupby(["seg", "date"])
        .agg(
            tickers=("ticker", "nunique"),
            insider=("rf_insider_net_z", lambda x: int(x.notna().sum())),
        )
        .reset_index()
    )
    out["coverage"] = {
        seg: {
            "weekdays": int(len(g)),
            "weekdays_with_insider": int((g.insider > 0).sum()),
            "median_tickers_per_day": float(g.tickers.median()),
            "median_insider_tickers_per_day": float(g.insider.median()),
            "min_insider_tickers_per_day": int(g.insider.min()),
        }
        for seg, g in cov.groupby("seg")
    }
    thin = cov[cov.insider < 100][["date", "seg", "tickers", "insider"]]
    out["thin_days(<100 insider tickers)"] = [
        f"{r.date.date()} {r.seg} insider={r.insider}/{r.tickers}" for r in thin.itertuples()
    ]

    # 2. zero-fill + delisted
    out["rows_insider_exactly_zero"] = int((s["rf_insider_net_z"] == 0.0).sum())
    pool = await get_pool()
    async with pool.acquire() as conn:
        dl = await conn.fetch(
            "SELECT ticker, delisted_at FROM ticker_universe WHERE delisted_at IS NOT NULL"
        )
        delisted = {r["ticker"]: pd.Timestamp(r["delisted_at"]).tz_localize(None) for r in dl}
        after = s[s["ticker"].map(lambda t: t in delisted)]
        after = after[after.apply(lambda r: r["date"] > delisted[r["ticker"]].normalize(), axis=1)]
        out["delisted_rows_after_delisting"] = int(len(after))
        out["delisted_rows_after_delisting_with_insider"] = int(
            after["rf_insider_net_z"].notna().sum()
        )

        # 3. as-known recompute: only raw rows with timestamp<=T AND created_at<=T
        rows = await conn.fetch(
            """SELECT ticker, timestamp, created_at, value FROM raw_signals
                WHERE signal_type='insider_net_shares' AND timestamp >= $1""",
            START - timedelta(days=_INSIDER_LOOKBACK_DAYS + 5),
        )
    raw = defaultdict(list)
    for r in rows:
        raw[r["ticker"]].append((r["timestamp"], r["created_at"], float(r["value"])))

    def recompute(ticker, T, as_known):
        since = T - timedelta(days=_INSIDER_LOOKBACK_DAYS)
        daily = defaultdict(float)
        for ts, ca, v in raw.get(ticker, []):
            if ts < since or ts > T:
                continue
            if as_known and ca > T:
                continue
            daily[ts.date()] += v
        return insider_net_z_from_daily(dict(daily), T.date())

    def same(a, b):
        if a is None or pd.isna(a):
            return b is None or pd.isna(b)
        return b is not None and not pd.isna(b) and abs(a - b) < 1e-3

    pit = {}
    for seg, g in s.groupby("seg"):
        n = known_ok = asof_ok = 0
        diffs = []
        for r in g.itertuples():
            T = r.ts.to_pydatetime()
            stored = r.rf_insider_net_z
            k = recompute(r.ticker, T, as_known=True)
            a = recompute(r.ticker, T, as_known=False)
            n += 1
            known_ok += same(stored, k)
            asof_ok += same(stored, a)
            if not same(stored, k) and not pd.isna(stored):
                diffs.append(abs(stored - (k if k is not None else 0.0)))
        pit[seg] = {
            "ticker_days": n,
            "match_as_known(created_at<=T)": round(known_ok / n, 4) if n else None,
            "match_timestamp_only(ts<=T)": round(asof_ok / n, 4) if n else None,
            "median_abs_diff_when_mismatch_vs_as_known": round(float(pd.Series(diffs).median()), 3)
            if diffs
            else None,
        }
    out["point_in_time"] = pit
    print(json.dumps(out, indent=2, default=str))
    await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
