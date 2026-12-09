"""E007 — short_vol_z re-examination on its development window (§E007, EXPERIMENTS.md).

    python3 -m scripts.eval.experiments.e007_short_vol

Runs exactly what §E007 pre-registers (commit d34dbb9) with Amendment 1, in order:

  1. Preflight BEFORE any IC: per-day coverage per segment, as-known
     point-in-time spot-recomputation of stored values (Amendment 1; 5 seeded
     samples per segment; hard-fails on a mismatch), exact-zero check, delisted rows removed, FINRA ingestion
     delay diagnostic.
  2. Primary cells: rf_short_vol_z level x h {1,2,3,5}, market-neutral, plus the
     3-sub-period sign check. Weekday-only Newey-West t reported as a diagnostic.
  3. Exploratory (cannot promote): drf_short_vol_z_1, raw-target ICs.
  4. Sign-aligned (negated) quintile L/S at holds {1,3,5}, gross and net of 15 bps.
  5. Daily lead-lag curve and past/future |mass| (mirror flag if past > 50%).
  6. Verdict per criteria (a) and (b); the decisive cell if both pass.

Development window only: served rows, signal dates 2026-07-03 -> 08-09 and
2026-10-03 -> 12-01, closes through 2026-12-08. Never reads data after
2026-12-08 (the forward holdout). Artifacts to exports/eval/E007/.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

load_dotenv(override=False)

from db.connection import close_pool, get_pool  # noqa: E402
from scripts.eval import analyze, data  # noqa: E402
from scripts.eval.experiments.e003_holdout import drop_delisted, newey_west_t  # noqa: E402
from scripts.eval.run import _utc  # noqa: E402

OUT = Path("exports/eval/E007")
FEATURE = "rf_short_vol_z"
SIGN = -1
HORIZONS = [1, 2, 3, 5]
HOLDS = [1, 3, 5]
COST_BPS = 15.0
MIN_IC, MIN_T, MIN_T_NET = 0.02, 2.5, 1.5

SEGMENTS = [("2026-07-03", "2026-08-09"), ("2026-10-03", "2026-12-01")]
CLOSES_END = "2026-12-09"  # exclusive: closes through 2026-12-08
LAST_ALLOWED = pd.Timestamp("2026-12-08")  # holdout signal dates start 2026-12-09
GAPS = analyze.DEFAULT_GAPS + [(pd.Timestamp("2026-08-10"), pd.Timestamp("2026-10-03"))]


def in_segments(s: pd.DataFrame) -> pd.DataFrame:
    mask = pd.Series(False, index=s.index)
    for lo, hi in SEGMENTS:
        mask |= (s["date"] >= pd.Timestamp(lo)) & (s["date"] <= pd.Timestamp(hi))
    return s[mask].copy()


def segment_of(d: pd.Timestamp) -> int:
    for i, (lo, hi) in enumerate(SEGMENTS, 1):
        if pd.Timestamp(lo) <= d <= pd.Timestamp(hi):
            return i
    return 0


async def pit_spot_check(s: pd.DataFrame, per_segment: int = 5) -> list[dict]:
    """Recompute stored values from the FINRA rows that existed at the tick.

    As-known test (§E007 Amendment 1): a row counts only if it was stamped AND
    inserted at or before the tick. Samples are seeded-random over all dates.
    """
    from pipeline.features.positioning import WINDOW, short_vol_z_from_series

    picks = []
    for seg in (1, 2):
        sub = s[(s["segment"] == seg)].dropna(subset=[FEATURE])
        picks.append(sub.sample(n=min(per_segment, len(sub)), random_state=7))
    sample = pd.concat(picks, ignore_index=True)
    out = []
    pool = await get_pool()
    async with pool.acquire() as conn:
        for _, r in sample.iterrows():
            rows = await conn.fetch(
                """SELECT value FROM raw_signals
                    WHERE ticker = $1 AND signal_type = 'short_volume_ratio_otc'
                      AND timestamp <= $2 AND created_at <= $2 ORDER BY timestamp""",
                r["ticker"],
                r["ts"],
            )
            series = [float(x["value"]) for x in rows][-(WINDOW + 1) :]
            rec = short_vol_z_from_series(series)
            out.append(
                {
                    "segment": int(r["segment"]),
                    "ticker": r["ticker"],
                    "tick": str(r["ts"]),
                    "stored": float(r[FEATURE]),
                    "recomputed": rec,
                    "match": rec is not None and abs(rec - float(r[FEATURE])) < 1e-6,
                }
            )
    return out


async def finra_delay() -> dict:
    """Diagnostic: hours between a FINRA row's stamped timestamp and its insertion."""
    pool = await get_pool()
    r = await pool.fetchrow(
        """SELECT count(*) AS n,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY h) AS p50_h,
                  percentile_cont(0.9) WITHIN GROUP (ORDER BY h) AS p90_h,
                  count(*) FILTER (WHERE h > 24) AS n_over_24h
             FROM (SELECT EXTRACT(EPOCH FROM (created_at - timestamp)) / 3600.0 AS h
                     FROM raw_signals
                    WHERE signal_type = 'short_volume_ratio_otc'
                      AND timestamp >= '2026-07-03' AND timestamp < '2026-12-09') x"""
    )
    return {k: (round(float(v), 2) if v is not None else None) for k, v in dict(r).items()}


def daily_ic(panel: pd.DataFrame, h: int) -> pd.Series:
    sub = panel[[FEATURE, f"fwdN_{h}", "date"]].dropna()
    ics = {
        d: g[FEATURE].rank().corr(g[f"fwdN_{h}"].rank())
        for d, g in sub.groupby("date")
        if g[FEATURE].nunique() > 3
    }
    return pd.Series(ics, dtype=float).dropna().sort_index()


def subperiod_ics(panel: pd.DataFrame, h: int) -> list[dict]:
    """IC per third of the development window's signal dates (as E003)."""
    dates = sorted(panel["date"].unique())
    thirds = [dates[i * len(dates) // 3 : (i + 1) * len(dates) // 3] for i in range(3)]
    out = []
    for i, chunk in enumerate(thirds, 1):
        ic = analyze.ic_table(
            panel[panel["date"].isin(chunk)], feats=[FEATURE], horizons=[h], min_rows=60, min_days=3
        )
        cell = ic[ic.target == "mktneutral"] if not ic.empty else ic
        out.append(
            {
                "horizon_d": h,
                "subperiod": i,
                "dates": [str(pd.Timestamp(chunk[0]).date()), str(pd.Timestamp(chunk[-1]).date())],
                "mean_IC": None if cell.empty else float(cell.iloc[0]["mean_IC"]),
                "n_days": 0 if cell.empty else int(cell.iloc[0]["n_days"]),
            }
        )
    return out


async def _run() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    start, end = _utc(SEGMENTS[0][0]), _utc(CLOSES_END)
    sent = await data.load_sentiment_panel(start, end, granularity="daily")
    closes = await data.load_close_panel(start, end)
    if pd.Timestamp(closes.index.max()).tz_localize(None).normalize() > LAST_ALLOWED:
        raise SystemExit("closes extend into the forward holdout; refusing to continue")
    pool = await get_pool()
    dl = await pool.fetch(
        "SELECT ticker, delisted_at::date AS d FROM ticker_universe WHERE delisted_at IS NOT NULL"
    )
    s = drop_delisted(analyze.prepare_daily(sent), {r["ticker"]: r["d"] for r in dl})
    s = in_segments(s)
    s["segment"] = s["date"].map(segment_of)
    assert s["date"].max() <= LAST_ALLOWED

    # ── 1. PREFLIGHT (before any IC) ────────────────────────────────────────
    cov = (
        s.groupby(["segment", "date"])
        .agg(tickers=("ticker", "nunique"), svz=(FEATURE, lambda x: int(x.notna().sum())))
        .reset_index()
    )
    cov.to_csv(OUT / "preflight_coverage.csv", index=False)
    coverage = {
        f"segment_{seg}": {
            "days": int(len(g)),
            "days_with_feature": int((g.svz > 0).sum()),
            "median_tickers_with_feature": float(g.loc[g.svz > 0, "svz"].median()),
            "min_tickers_with_feature_on_weekdays": int(
                g.loc[pd.to_datetime(g.date).dt.dayofweek < 5, "svz"].min()
            ),
        }
        for seg, g in cov.groupby("segment")
    }
    print("coverage:", json.dumps(coverage))
    pit = await pit_spot_check(s)
    (OUT / "pit_spotcheck.json").write_text(json.dumps(pit, indent=2, default=str))
    per_seg = {seg: sum(1 for r in pit if r["segment"] == seg) for seg in (1, 2)}
    if not all(r["match"] for r in pit) or min(per_seg.values()) < 2:
        print("PIT SPOT-CHECK FAILED — aborting before any IC", file=sys.stderr)
        for r in pit:
            print(" ", r, file=sys.stderr)
        return 1
    print(f"PIT spot-check: {len(pit)}/{len(pit)} exact ({per_seg})")
    zeros = int((s[FEATURE] == 0.0).sum())
    delay = await finra_delay()
    print(f"exact zeros: {zeros}; FINRA insertion delay: {delay}")

    # ── 2. Primary cells ───────────────────────────────────────────────────
    s[f"{FEATURE}_neg"] = -s[FEATURE]
    panel = analyze.build_panel(s, closes, gaps=GAPS, horizons=HORIZONS)
    panel.to_csv(OUT / "panel.csv", index=False)
    ic = analyze.ic_table(panel, feats=[FEATURE], horizons=HORIZONS)
    ic.to_csv(OUT / "ic_primary.csv", index=False)
    prim = ic[ic.target == "mktneutral"].set_index("horizon_d")
    subs = [row for h in HORIZONS for row in subperiod_ics(panel, h)]
    diag = {}
    for h in HORIZONS:
        d = daily_ic(panel, h)
        wk = d[d.index.dayofweek < 5]
        diag[h] = {
            "weekday_IC": round(float(wk.mean()), 4),
            "weekday_newey_west_t": round(newey_west_t(wk), 2),
            "n_weekdays": len(wk),
        }

    # ── 3. Exploratory ─────────────────────────────────────────────────────
    expl = analyze.ic_table(panel, feats=["drf_short_vol_z_1"], horizons=HORIZONS)
    expl.to_csv(OUT / "ic_exploratory.csv", index=False)
    # Amendment 1: same-day feature (before 11-01) vs one-day-stale (from 11-01)
    regime = {}
    for name, part in (
        ("before_2026-11-01", panel[panel["date"] < pd.Timestamp("2026-11-01")]),
        ("from_2026-11-01", panel[panel["date"] >= pd.Timestamp("2026-11-01")]),
    ):
        t = analyze.ic_table(part, feats=[FEATURE], horizons=HORIZONS, min_rows=60, min_days=3)
        t = t[t.target == "mktneutral"] if not t.empty else t
        regime[name] = t[["horizon_d", "mean_IC", "IC_t", "n_days"]].to_dict("records")

    # ── 4. Sign-aligned quintile L/S ───────────────────────────────────────
    ls = [
        r
        for h in HOLDS
        if (r := analyze.quintile_ls(panel, f"{FEATURE}_neg", h, neutral=True, cost_bps=COST_BPS))
    ]
    pd.DataFrame(ls).to_csv(OUT / "quintile_ls.csv", index=False)

    # ── 5. Lead-lag ────────────────────────────────────────────────────────
    ll = analyze.lead_lag(s, closes, FEATURE, gaps=GAPS)
    ll.to_csv(OUT / "leadlag.csv", index=False)
    past = float(ll[ll.lag_k < 0]["corr"].abs().sum())
    future = float(ll[ll.lag_k > 0]["corr"].abs().sum())
    mirror = past / (past + future) > 0.5 if past + future > 0 else None

    # ── 6. Verdict per (a) and (b) ─────────────────────────────────────────
    cells = {}
    for h in HORIZONS:
        if h not in prim.index:
            continue
        m, t = float(prim.loc[h, "mean_IC"]), float(prim.loc[h, "IC_t"])
        signs = [x["mean_IC"] for x in subs if x["horizon_d"] == h]
        cells[h] = {
            "mean_IC": m,
            "t": t,
            "n_days": int(prim.loc[h, "n_days"]),
            "subperiod_ICs": signs,
            "a_pass": m * SIGN >= MIN_IC
            and t * SIGN >= MIN_T
            and all(v is not None and v * SIGN > 0 for v in signs),
        }
    b_pass = {
        int(r["horizon_d"]): r["mean_LS_net_per_period"] > 0 and r["t_net"] >= MIN_T_NET for r in ls
    }
    a_cells = [h for h, c in cells.items() if c["a_pass"]]
    decisive = [h for h in a_cells if b_pass.get(h)]
    if not a_cells:
        verdict = "REJECTED: fails (a)"
    elif not any(b_pass.values()):
        verdict = "REJECTED: fails (b)"
    elif not decisive:
        verdict = "REJECTED: no cell passes (a) at a horizon whose hold passes (b)"
    else:
        best = max(decisive, key=lambda h: abs(cells[h]["t"]))
        verdict = f"WON DEVELOPMENT: decisive cell h={best} (book the forward holdout)"

    summary = {
        "segments": SEGMENTS,
        "closes_end_exclusive": CLOSES_END,
        "preregistration": "d34dbb9 + Amendment 1",
        "coverage": coverage,
        "pit_spotcheck": pit,
        "exact_zeros": zeros,
        "finra_insertion_delay_h": delay,
        "cells": cells,
        "weekday_newey_west_diagnostic": diag,
        "exploratory_ic": expl.to_dict("records"),
        "exploratory_regime_split": regime,
        "quintile_ls": ls,
        "b_pass_by_hold": b_pass,
        "leadlag": {
            "curve": {int(r.lag_k): float(r.corr) for r in ll.itertuples()},
            "abs_mass_past": round(past, 4),
            "abs_mass_future": round(future, 4),
            "mirror_flag": mirror,
        },
        "verdict": verdict,
    }
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))

    print("\n=== PRIMARY CELLS (mktneutral) ===")
    for h, c in cells.items():
        subtxt = ", ".join("NA" if v is None else f"{v:+.4f}" for v in c["subperiod_ICs"])
        print(
            f"h={h}: IC {c['mean_IC']:+.4f} t {c['t']:+.2f} n_days {c['n_days']}  "
            f"subperiods [{subtxt}]  (a) {'PASS' if c['a_pass'] else 'fail'}  "
            f"| weekday NW t {diag[h]['weekday_newey_west_t']:+.2f}"
        )
    print("\n=== SIGN-ALIGNED QUINTILE L/S (negated feature) ===")
    for r in ls:
        print(
            f"hold {r['horizon_d']}: gross {r['mean_LS_per_period']:+.5f} t {r['t']:+.2f} | "
            f"net {r['mean_LS_net_per_period']:+.5f} t_net {r['t_net']:+.2f} | "
            f"turnover {r['avg_leg_turnover']:.2f}  (b) {'PASS' if b_pass[int(r['horizon_d'])] else 'fail'}"
        )
    print(f"\nlead-lag |mass| past {past:.4f} / future {future:.4f}  mirror flag: {mirror}")
    if not expl.empty:
        print("\nexploratory (mktneutral):")
        print(
            expl[expl.target == "mktneutral"][
                ["feature", "horizon_d", "mean_IC", "IC_t", "n_days"]
            ].to_string(index=False)
        )
    print("\nexploratory regime split (mktneutral):")
    for name, recs in regime.items():
        print(
            f"  {name}: "
            + "; ".join(
                f"h{r['horizon_d']} {r['mean_IC']:+.4f} (t {r['IC_t']:+.2f}, n {r['n_days']})"
                for r in recs
            )
        )
    print(f"\nVERDICT: {verdict}")
    return 0


def main() -> int:
    async def _main():
        try:
            return await _run()
        finally:
            await close_pool()

    return asyncio.run(_main())


if __name__ == "__main__":
    sys.exit(main())
