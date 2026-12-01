"""Release-gate CLI for the eval harness.

    python3 -m scripts.eval.run [--window research|holdout|all] \
        [--start 2026-04-24] [--end 2026-06-23] \
        --out exports/eval [--baseline scripts/eval/baselines/BASELINE_2026-07-21.json] \
        [--intraday] [--gap 2026-06-23:2026-07-03]

Reads sentiment_history + raw_signals closes from the DB, runs the daily
analysis (and optionally intraday), writes scorecard.json / scorecard.md /
CSVs to --out, and — when --baseline is given — exits non-zero if any
scorecard metric regressed beyond tolerance (see scorecard.DEFAULT_RULES).

Holdout discipline (scripts/eval/HOLDOUT.md)
--------------------------------------------
--window research (DEFAULT) : research window only — candidate development/ranking
--window holdout            : frozen holdout — only for confirming a candidate that
                              already won on research; log every run in HOLDOUT.md
--window all                : full history (requires explicit --start/--end) —
                              reproduction / diagnostics only, never candidate ranking

--start/--end default to the selected window's bounds; explicit dates outside
the window are rejected.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

# stale DATABASE_URL may be exported in the shell — .env must win in scripts
load_dotenv(override=True)

from scripts.db.connection import close_pool  # noqa: E402
from scripts.eval import analyze, data, intraday, scorecard

# ---------------------------------------------------------------------------
# Holdout split — FROZEN 2026-07-22 (scripts/eval/HOLDOUT.md). Do not move.
# The 2026-06-23..07-03 ingestion outage is the boundary between the windows.
# ---------------------------------------------------------------------------
RESEARCH_START = "2026-04-24"
RESEARCH_END = "2026-06-23"  # exclusive → research window is through 06-22
HOLDOUT_START = "2026-07-03"  # holdout runs to the present, open-ended


def resolve_window(
    window: str,
    start: str | None,
    end: str | None,
    today: datetime | None = None,
) -> tuple[str, str]:
    """Resolve --window/--start/--end into concrete (start, end) date strings.

    research/holdout: missing --start/--end default to the window bounds;
    explicit dates must lie within the window (SystemExit otherwise).
    all: both --start and --end are required and pass through unchecked.
    """
    if window == "all":
        if not start or not end:
            raise SystemExit("--window all requires explicit --start and --end")
        return start, end

    if window == "research":
        lo, hi = RESEARCH_START, RESEARCH_END
    else:  # holdout — open-ended: include everything through today
        today = today or datetime.now(timezone.utc)
        lo = HOLDOUT_START
        hi = (today + timedelta(days=1)).strftime("%Y-%m-%d")

    start = start or lo
    end = end or hi
    if start < lo or end > hi:
        raise SystemExit(
            f"--start/--end [{start}..{end}) outside the {window} window "
            f"[{lo}..{hi}) — see scripts/eval/HOLDOUT.md"
        )
    return start, end


def _parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--window",
        choices=["research", "holdout", "all"],
        default="research",
        help="evaluation window (default: research; see HOLDOUT.md)",
    )
    p.add_argument("--start", help="window start, YYYY-MM-DD (UTC); defaults to the --window bound")
    p.add_argument(
        "--end", help="window end (exclusive), YYYY-MM-DD (UTC); defaults to the --window bound"
    )
    p.add_argument("--out", default="exports/eval", help="output directory")
    p.add_argument("--baseline", help="baseline scorecard JSON to gate against")
    p.add_argument(
        "--intraday", action="store_true", help="also run the intraday lead-lag (heavier query)"
    )
    p.add_argument(
        "--prices",
        choices=["snapshots", "yfinance"],
        default="snapshots",
        help="intraday price source (default: price_snapshots)",
    )
    p.add_argument(
        "--cost-bps",
        type=float,
        default=15.0,
        help="round-trip transaction cost (bps) charged on quintile "
        "L/S leg turnover; 0 disables the overlay (default: 15)",
    )
    p.add_argument(
        "--include-replay",
        action="store_true",
        help="include rows recomputed offline (replay_run IS NOT NULL); "
        "default excludes them — the gate scores served values",
    )
    p.add_argument(
        "--no-research-features",
        action="store_true",
        help="skip auto-registered research features (rf_*/drf_*). Use for gate "
        "runs that span the holdout, so candidate features are not evaluated "
        "on it as a side effect (HOLDOUT.md)",
    )
    p.add_argument(
        "--gap",
        action="append",
        default=None,
        metavar="START:END",
        help="data-gap window to excise (repeatable); default: 2026-06-23:2026-07-03",
    )
    return p.parse_args(argv)


def _parse_gaps(raw: list[str] | None) -> analyze.GapList:
    if not raw:
        return analyze.DEFAULT_GAPS
    gaps = []
    for item in raw:
        a, b = item.split(":")
        gaps.append((pd.Timestamp(a), pd.Timestamp(b)))
    return gaps


def _utc(day: str) -> datetime:
    return datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)


async def _run(args) -> int:
    gaps = _parse_gaps(args.gap)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    args.start, args.end = resolve_window(args.window, args.start, args.end)
    start, end = _utc(args.start), _utc(args.end)

    if args.window == "holdout":
        print(
            "*** HOLDOUT EVALUATION ***\n"
            "This window is for confirming a candidate that already won on the\n"
            "research window. Log this run in scripts/eval/HOLDOUT.md (date,\n"
            "candidate, commit, result) — every holdout peek counts.\n",
            file=sys.stderr,
        )

    print(
        f"loading sentiment (daily) + closes for {args.start}..{args.end} "
        f"(window={args.window}) ..."
    )
    sent = await data.load_sentiment_panel(
        start, end, granularity="daily", include_replay=args.include_replay
    )
    closes = await data.load_close_panel(start, end)
    latency = await data.load_article_latency(start, end)
    if sent.empty or closes.empty:
        print("no data in window — aborting", file=sys.stderr)
        return 2

    if args.no_research_features and "research_features" in sent.columns:
        sent = sent.drop(columns=["research_features"])
        print("research features skipped (--no-research-features)")

    s = analyze.prepare_daily(sent)
    print(
        f"sentiment: {s['ticker'].nunique()} tickers, {len(s)} ticker-days; "
        f"prices: {closes.shape[1]} tickers, {closes.shape[0]} trading days"
    )

    panel = analyze.build_panel(s, closes, gaps=gaps)
    panel.to_csv(out / "panel.csv", index=False)

    # Auto-registered research features (Track B5): every key found in
    # sentiment_history.research_features shows up here with no per-feature
    # plumbing — levels (rf_*) and 1d changes (drf_*_1) enter the IC table,
    # the quintile L/S grid, and the lead-lag diagnostics automatically.
    rf_cols = analyze.research_feature_cols(s)
    if rf_cols:
        print(f"research features auto-registered: {', '.join(rf_cols)}")

    ic = analyze.ic_table(panel, feats=analyze.DEFAULT_FEATURES + rf_cols)
    ic.to_csv(out / "ic_table.csv", index=False)

    ls_rows = []
    for feat in [
        "score_raw",
        "xs_pct",
        "exo",
        "exo_pct",
        "dscore_raw_1",
        "dscore_raw_3",
        "dexo_1",
        "dexo_3",
        "dexo_5",
        "narrative",
        "influencer",
        "macro",
    ] + rf_cols:
        for h in [1, 2, 3, 5]:
            r = analyze.quintile_ls(panel, feat, h, neutral=True, cost_bps=args.cost_bps)
            if r:
                ls_rows.append(r)
    pd.DataFrame(ls_rows).to_csv(out / "quintile_ls.csv", index=False)

    ll_raw = analyze.lead_lag(s, closes, "dscore_raw_1", gaps=gaps)
    ll_raw.to_csv(out / "leadlag_raw.csv", index=False)
    ll_exo = analyze.lead_lag(s, closes, "dexo_1", gaps=gaps)
    ll_exo.to_csv(out / "leadlag_exo.csv", index=False)

    leadlag_research: dict = {}
    for col in [c for c in rf_cols if c.startswith("drf_")]:
        ll = analyze.lead_lag(s, closes, col, gaps=gaps)
        if not ll.empty:
            ll.to_csv(out / f"leadlag_{col}.csv", index=False)
            leadlag_research[col] = scorecard._leadlag_summary(ll)

    card = scorecard.build_scorecard(
        s,
        ic,
        ll_raw,
        ll_exo,
        meta={
            "start": args.start,
            "end": args.end,
            "window": args.window,
            "gaps": [f"{g0.date()}:{g1.date()}" for g0, g1 in gaps],
            "generated_at": datetime.now(timezone.utc).isoformat(),
        },
        latency=latency,
        ls=ls_rows,
    )
    if leadlag_research:
        card["leadlag_research"] = leadlag_research

    if args.intraday:
        print("loading raw sentiment ticks + intraday prices ...")
        raw = await data.load_sentiment_panel(
            start, end, granularity="raw", include_replay=args.include_replay
        )
        st = intraday.prepare_raw_sentiment(raw)
        if args.prices == "yfinance":
            prices = intraday.fetch_yf_intraday(sorted(st["ticker"].unique()))
        else:
            snaps = await data.load_price_snapshots(start, end)
            prices = intraday.snapshot_bars(snaps)
        if prices.empty:
            print("no intraday prices — skipping intraday section", file=sys.stderr)
        else:
            long = intraday.build_long(prices, st, gaps=gaps)
            card["leadlag_intraday"] = {}
            for sig in ["dscore_raw", "dnarrative", "dmarket", "dexo"]:
                ll = intraday.leadlag(long, sig)
                ll.to_csv(out / f"intraday_leadlag_{sig}.csv", index=False)
                card["leadlag_intraday"][sig] = scorecard._leadlag_summary(
                    ll, offset_col="lag_bars"
                )
            ov = intraday.overnight(st, closes, gaps=gaps)
            ov.to_csv(out / "overnight.csv", index=False)
            card["overnight"] = (
                {}
                if ov.empty
                else {
                    r["signal"]: {"corr_nextday": r["corr_nextday"], "n": r["n"]}
                    for _, r in ov.iterrows()
                }
            )

    scorecard.save(card, str(out / "scorecard.json"), str(out / "scorecard.md"))
    print(f"\nscorecard written to {out}/scorecard.{{json,md}}")
    print(scorecard.render_markdown(card))

    if args.baseline:
        baseline = scorecard.load(args.baseline)
        regressions = scorecard.diff(baseline, card)
        if regressions:
            print("\n*** GATE FAILED — regressions vs baseline: ***", file=sys.stderr)
            for r in regressions:
                print(f"  - {r}", file=sys.stderr)
            return 1
        print(f"\ngate PASSED vs {args.baseline}")
    return 0


def main(argv=None) -> int:
    args = _parse_args(argv)
    try:
        return asyncio.run(_main_async(args))
    except KeyboardInterrupt:
        return 130


async def _main_async(args) -> int:
    try:
        return await _run(args)
    finally:
        await close_pool()


if __name__ == "__main__":
    sys.exit(main())
