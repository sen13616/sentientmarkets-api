"""E003 holdout script on synthetic data only: no DB, no real holdout values."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from scripts.eval import analyze
from scripts.eval.experiments import e003_holdout as H


def _make(effect: float, seed: int = 0, n: int = 80):
    rng = np.random.default_rng(seed)
    tickers = [f"T{i:03d}" for i in range(n)]
    dates = pd.date_range("2026-07-15", "2026-12-02")
    feat = pd.DataFrame(rng.normal(size=(len(dates), n)), index=dates, columns=tickers)
    trad = dates[dates.dayofweek < 5]
    ret = pd.DataFrame(rng.normal(0, 0.01, (len(trad), n)), index=trad, columns=tickers)
    for i, d in enumerate(trad[:-2]):
        # lagged feature on day d drives the return realized after entry at t1
        ret.iloc[i + 2] += effect * feat.loc[d - pd.Timedelta(days=2)] if i >= 2 else 0
    closes = 100 * np.exp(ret.cumsum())
    s = feat.stack().rename(H.BASE).reset_index()
    s.columns = ["date", "ticker", H.BASE]
    return s.sort_values(["ticker", "date"]).reset_index(drop=True), closes


def test_detects_planted_signal_and_rejects_wrong_sign():
    assert H.evaluate(*_make(0.01), H.RUNS[1])["verdict"] == "PASS"
    assert H.evaluate(*_make(-0.01), H.RUNS[1])["verdict"] == "FAIL"


def test_noise_rarely_passes():
    passes = sum(H.evaluate(*_make(0.0, seed), H.RUNS[1])["verdict"] == "PASS" for seed in range(8))
    assert passes <= 2


def test_only_live_segments_and_no_lag_across_cut():
    s, _ = _make(0.0)
    sel = H.select_segments(s, H.RUNS[1]["segments"])
    for lo, hi in [("2026-07-22", "2026-08-09"), ("2026-10-03", "2026-12-02")]:
        seg = sel[(sel.date >= lo) & (sel.date <= hi)]
        assert seg[seg.date < pd.Timestamp(lo) + pd.Timedelta(days=2)][H.FEATURE].isna().all()
        assert seg[seg.date >= pd.Timestamp(lo) + pd.Timedelta(days=2)][H.FEATURE].notna().all()
    assert sel.date.min() == pd.Timestamp("2026-07-22")
    assert not sel.date.between("2026-08-10", "2026-10-02").any()


def test_lead_in_feeds_lag_but_is_not_a_signal_day():
    s, _ = _make(0.0)
    sel = H.select_segments(s, [("2026-11-04", "2026-11-20")], lead_in=2)
    assert sel.date.min() == pd.Timestamp("2026-11-04")
    assert sel[H.FEATURE].notna().all()


def test_runs_do_not_overlap():
    assert H.RUNS[2]["segments"][0][0] > H.RUNS[1]["closes_end"]


def test_ic_matches_harness():
    s, closes = _make(0.002)
    panel = analyze.build_panel(
        H.select_segments(s, H.RUNS[1]["segments"]), closes, gaps=[], horizons=[3]
    )
    ic = analyze.ic_table(panel, feats=[H.FEATURE], horizons=[3])
    want = ic[ic.target == "mktneutral"].iloc[0]
    got = H.daily_ics(panel, 3)
    assert round(got.mean(), 4) == want.mean_IC
    assert len(got) == want.n_days


def test_delisted_rows_dropped_because_panel_scores_missing_prices_as_zero():
    s, closes = _make(0.0)
    closes.loc["2026-10-15":, "T000"] = np.nan
    sel = H.select_segments(s, H.RUNS[1]["segments"])
    panel = analyze.build_panel(sel, closes, gaps=[], horizons=[3])
    late = panel[(panel.ticker == "T000") & (panel.date == "2026-11-04")]
    assert late.fwd_3.iloc[0] == 0.0  # documents the harness behaviour
    kept = H.drop_delisted(s, {"T000": pd.Timestamp("2026-10-14").date()})
    assert kept[kept.ticker == "T000"].date.max() == pd.Timestamp("2026-10-14")
    assert len(kept[kept.ticker == "T001"]) == len(s[s.ticker == "T001"])


def test_requires_confirmation():
    with pytest.raises(SystemExit, match="confirm-holdout"):
        H.main(["--run", "1"])
