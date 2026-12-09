# Holdout Split — frozen 2026-07-22

## The split

| Window | Dates (UTC) | Notes |
|---|---|---|
| **Research** | **2026-04-24 → 2026-06-22** (inclusive; `--end 2026-06-23` exclusive) | All candidate development, ranking, and iteration happens here, and only here |
| *(excised)* | 2026-06-23 → 2026-07-03 | Ingestion outage — no usable data; natural boundary between the windows (`DEFAULT_GAPS` in `scripts/eval/analyze.py`) |
| **Holdout** | **2026-07-03 → present**, plus everything that accumulates going forward | Never used for development. Evaluated only to confirm an already-won candidate |

## The rule

> **Candidates are developed and ranked on the research window only. The holdout is
> evaluated only when a candidate has already won on the research window, and every
> holdout evaluation is logged here with a date and result.**

Rationale: the backtest study (July 2026, summarized in `docs/history/nowcasting-refactor-2026-07.md`) covers ~3 months of a single
market regime. Iterating candidate configurations against the full history guarantees
overfitting — with enough tries, something will look predictive by chance. The holdout
exists to answer one question per candidate, once: *does the research-window win
generalize?* Each additional peek at the holdout burns some of its statistical value, so
peeks are rationed and recorded.

## Enforcement

`scripts/eval/run.py` takes `--window research|holdout|all` with **`research` as the
default**. Explicit `--start/--end` outside the selected window are rejected. Running
`--window holdout` prints a reminder to log the evaluation below. `--window all` exists
for reproducing the original full-history study and for non-candidate diagnostics only.

The frozen dates live in `scripts/eval/run.py` (`RESEARCH_START`, `RESEARCH_END`,
`HOLDOUT_START`). Do not move them. If a new outage ever splits the holdout itself, add a
gap via `--gap`, do not redraw the windows.

## Booked confirmations (won-research, awaiting the ≥40-trading-day mark)

Earliest evaluation date: **~2026-08-28** (40 trading days after 2026-07-03).
One evaluation each, then a row in the log below — win or lose.

| Booked | Candidate (experiment ID) | Cells to confirm | Pass threshold |
|---|---|---|---|
| 2026-07-22 | `insider_net_z_lag2` (E003) | IC × h∈{2,3,5}, market-neutral, levels — **narrowed 2026-12-01 to h=3 only, see amendment below** | \|IC\| ≥ 0.02, \|t\| ≥ 2.0, positive sign (per §E003 pre-registration) |
| ~~2026-12-09~~ | ~~`short_vol_z` (E007)~~ **Not booked: E007 failed (a) and (b) on 2026-12-09; holdout not used** | the decisive cell fixed in the E007 row, market-neutral | IC ≤ −0.02 and t ≤ −2.0, negative sign (per §E007) |

### E003 pre-run amendment (fixed 2026-12-01, BEFORE the holdout evaluation; owner-approved)

The booking above listed h∈{2,3,5}, while §E003(c) says "confirming (a)'s winning cell". Before
the run, both ambiguities are resolved. Thresholds are unchanged.

1. **Decisive cell: `insider_net_z_lag2` × h=3, market-neutral.** It is the only cell that passed
   both (a) research IC and (b) cost survival. Pass = IC ≥ +0.02 AND t ≥ 2.0 (positive sign). h=2
   and h=5 are reported alongside but cannot change the verdict.
2. **Evaluated days: live-computed values only.** Holdout = 2026-07-22 → 2026-08-09 and
   2026-10-03 → 2026-12-02, served rows only (`replay_run IS NULL`), via
   `--gap 2026-06-23:2026-07-22 --gap 2026-08-10:2026-10-03` (the documented `--gap` mechanism; the
   window itself is not redrawn).
   - Excluded: **2026-07-03 → 07-21**. These values were written by the 2026-07-22 backfill, which
     keyed insider filings by transactionDate using rows already in the DB on 07-22. 18% of those
     ticker-days differ from an as-known recompute (`created_at ≤ tick`): look-ahead from filings
     that arrived 1–3 weeks late, beyond what the 2-day lag corrects.
   - Excluded: **2026-08-10 → 10-02**. No served rows (offline replays only).
   - The 2-day lag stays as pre-registered. On live data it is extra conservatism, not a correction.
   - **Segment edges.** `--gap` only drops forward windows that overlap a gap; it does not remove
     signal rows or stop the lag reaching across a cut. The run must therefore keep only signal dates
     inside the two live segments and compute the lag **within** each segment (first 2 rows per ticker
     = NaN), so no backfilled or pre-cut value enters.
   - `add_lagged_feature` shifts by **rows**, and the daily panel has weekend rows, so "lag 2" is 2
     calendar days, as in the research run. Kept unchanged for comparability.

**Disclosure: what had been seen when these choices were made.** The 2026-12-01 gate re-baseline ran
on a window that includes the holdout and reported ICs for the incumbent layers. The influencer layer
uses `insider_net_shares` as an input, so its ICs (market-neutral; full history h3 -0.0115 / h5 -0.0320;
10-06 -> 12-01 h3 -0.0346 / h5 -0.0398) are related to this candidate. No IC of `insider_net_z` or its
lagged variant was computed on the holdout, but the h=3 and live-days choices were proposed after those
numbers were seen and so are not fully blind. The stated reasons rest on research-window results (h=3)
and on the data-quality preflight (live days). Read the verdict with that in mind.

**Holdout preflight (2026-12-01; insider feature values only, no prices or returns loaded):**

| Segment | Weekdays | Median insider tickers/day (min) | Matches as-known recompute |
|---|---|---|---|
| 07-03 → 07-21 (backfilled; excluded) | 13 | 281 (0 on 07-21) | 82.2% |
| 07-22 → 08-09 (live) | 13 | 237 (178) | 100% |
| 10-03 → 12-01 (live) | 42 | 335 (219) | 100% |

No zero-filled values (0 rows exactly 0.0). 968 delisted-name rows fall after the last trading day
(5 with insider values). *Corrected 2026-12-03:* `build_panel` scores missing prices as a 0% return
rather than dropping them, so the holdout script removes these rows itself. *Corrected 2026-12-03:*
after the lag warm-up and the 3-day return window, Run 1 has **46 trading signal days** (the earlier
"about 54" ignored both), above the 40-day minimum.

### E003 two-run protocol (fixed 2026-12-03, BEFORE Run 1; owner-approved)

This replaces "one evaluation each" for E003 only. Script: `scripts/eval/experiments/e003_holdout.py`
(dates frozen in `RUNS`).

| Run | Signal dates | Closes through | When |
|---|---|---|---|
| 1 | 2026-07-22 → 08-09 and 2026-10-03 → 12-02 (last one with a complete h=3 return: 2026-11-26) | 2026-12-02 | December 2026 |
| 2 | 2026-12-04 → 2027-02-02 (40 trading days) | 2027-02-08 | 2027-02-09, only if Run 1 passes |

- Same decisive test in both: `insider_net_z_lag2`, h=3, market-neutral, IC ≥ +0.02 and t ≥ 2.0 (unrounded).
- **Confirmed only if BOTH runs pass.** Run 1 fail = rejected and Run 2 is not run. Run 1 pass, Run 2
  fail = not confirmed. Nothing reaches live scoring before Run 2 passes.
- No signal date or return is shared. Run 2 may use the feature values of 12-02 and 12-03 for its lag only.
- Until Run 2, no `insider_net_z` result may be computed on data after 2026-12-03 (gate runs:
  `--no-research-features`).
- **Known weakness of the t-statistic:** the harness counts weekend rows as days (Run 1: 65 days, 46 of
  them trading days) and 3-day returns overlap, so t is overstated, as it was on the research window. The
  decisive test keeps the pre-registered method. A weekday-only Newey-West t (5 lags) is reported
  alongside as a diagnostic and cannot change the verdict.

### E007 forward holdout (fixed 2026-12-09, BEFORE any E007 evaluation; owner decision 2026-12-08)

**Outcome 2026-12-09: not used.** E007 was rejected on its development window, so the dates below return
to the general pool and the `short_volume_job` freeze is lifted.


E007 re-examines `short_vol_z`, whose research-window sample (~23 trading days of FINRA data) can never
grow. The rules for `short_vol_z` and its diff only:

- **Development data:** served rows, signal dates 2026-07-03 → 08-09 and 2026-10-03 → 12-01. These dates
  are holdout for every other candidate and stay so. For `short_vol_z` they are spent.
- **Holdout:** signal dates **2026-12-09 → 2027-02-05** (40 NYSE trading days, none seen at
  pre-registration), evaluated once on or after **2027-02-17**. Closes through 2027-02-16 (2027-02-15 is a market holiday).
- Until then, no `short_vol_z` statistic may be computed on data after 2026-12-08, including the gate
  (`--no-research-features`).
- One evaluation, logged below win or lose. If E007 fails (a) or (b), the holdout is not used and these
  dates return to the general pool.
- *Added 2026-12-09 (owner-approved, §E007 Amendment 1):* `short_volume_job` runs before FINRA publishes
  while US clocks are on EST, so the stored feature is one day stale throughout the holdout. The job is
  left unchanged until the holdout ends so the feature definition does not change mid-test.

## Holdout evaluation log

Every `--window holdout` run against a candidate gets one row — no exceptions, including
failures and "just checking" runs.

| Date | Candidate (experiment ID) | Commit | Research-window result | Holdout result | Verdict |
|---|---|---|---|---|---|
| 2026-12-03 | `insider_net_z_lag2` (E003), Run 1 | 6ff5047 | h3 IC +0.0529, t 4.24; net L/S t 1.84 | **Decisive h3: IC -0.0192, t -1.14** (65 days, 47 weekdays). Not decisive: h2 -0.0010 (t -0.07), h5 -0.0324 (t -1.70). Diagnostic weekday Newey-West t: h2 -0.44, h3 -0.46, h5 -0.81 | **FAIL: rejected** (wrong sign at every horizon). Run 2 cancelled per the two-run protocol |
