# Changelog

## Phase 8 — Reliability, data repair and research tooling (October–December 2026)

### 2026-12-06 — Job timeouts, latency figures, deploy watch paths
- `pipeline/scheduler.py`: the influencer job timeout goes from 7200 s to 10800 s. Its runtime is
  66–71 min (measured 12-03 → 12-06), so the old ceiling left only ~1.7× headroom. 10800 s is still
  well inside the 6-hour cycle. Every runtime comment in `JOB_TIMEOUTS_S` now matches measured
  values; the scoring tick comment said ~10–12 min, but it takes 17–37 s.
- METHODOLOGY §16.4: the ingestion-latency figures now use E002's steady-state values (~4.1 h Alpha
  Vantage / ~2.4 h Finnhub) in place of the outage-inflated ~8.4 h / ~2.7 h.
- `.railway/railway.ts`: `build.watchPatterns` lists the paths the live service runs (`main.py`,
  `api/`, `pipeline/`, `db/`, requirements, Python pin, IaC). A push that touches only docs,
  research or offline tools no longer redeploys production, and so no longer cancels a running
  scheduler job.

### 2026-12-06 — Database and Redis URLs switched to Railway reference variables
- Production `DATABASE_URL` is now `${{Postgres.DATABASE_URL}}` and `REDIS_URL` is
  `${{Redis.REDIS_URL}}`. Both were literal strings, and `DATABASE_URL` went through Postgres's public
  TCP proxy. Database traffic now uses the private network, and forked or new environments get their
  own database and Redis instead of production's. Same database, user and credentials; redeployed at
  05:30 UTC between scheduler runs.
- Running offline tools from a laptop: the service's `DATABASE_URL` now resolves to a private host.
  Use the Postgres service's public URL instead:
  `railway run --service Postgres -- sh -c 'DATABASE_URL="$DATABASE_PUBLIC_URL" python …'`.

### 2026-12-05 — Railway builder: Nixpacks → Railpack
- `.railway/railway.ts` builder set to `railpack`; new `.python-version` pins Python 3.12 (Railpack
  defaults to 3.13, which `numpy==1.26.0` has no wheels for). Same start command and health check.
- Tested first in a forked environment (copy-on-write DB/Redis, provider keys disabled): Railpack build
  with Python 3.12.15, identical package versions, FinBERT inference correct, peak 1.2 GB for model
  load. Production switched on a Saturday outside market hours; the last Nixpacks deployment was kept
  for rollback.
- Note for future forks: production's `DATABASE_URL` and `REDIS_URL` are literal strings, so a forked
  environment connects to the production database unless they are repointed to
  `${{Postgres.DATABASE_URL}}` / `${{Redis.REDIS_URL}}` before it deploys. *Fixed 2026-12-06 (above).*

### 2026-12-03 — E003 holdout: `insider_net_z_lag2` rejected
- Run 1 of the two-run protocol failed the decisive h=3 cell (IC −0.0192, t −1.14; wrong sign at every
  horizon). Run 2 cancelled. Logged in `docs/research/HOLDOUT.md`; E003 closed in `docs/research/EXPERIMENTS.md`.

### 2026-12-01 — Release-gate re-baseline
- New gate baseline `scripts/eval/baselines/BASELINE_2026-12-01.json` (full history, served rows,
  gaps 06-23→07-03 and 08-10→10-03 excised) plus post-fix reference `POSTFIX_2026-12-01.json`
  (10-06 → 12-01). Gate passed vs the 2026-07-22 baseline. Summary in `scripts/eval/EXPERIMENTS.md`.
- `scripts/eval/run.py --no-research-features`: skips auto-registered `rf_*`/`drf_*` features so a
  full-history gate run cannot evaluate candidate features on the holdout.

### 2026-12-01 — Railway config migrated to Infrastructure as Code
- `railway.toml` (Config as Code, deprecated by Railway from 2026-12-01) replaced by
  `.railway/railway.ts`. Settings unchanged: nixpacks builder, uvicorn start command, `/health` health
  check (120 s). Applied to production with `railway config apply`; variables stay unmanaged by IaC.
- **Due 2026-12-15:** move the builder from nixpacks (deprecated) to Railpack — test in a separate
  Railway environment first (PyTorch/FinBERT build, Python version, memory), then switch production
  outside market hours with the previous deployment ready to roll back. *Done 2026-12-05 (above).*

### 2026-10-09 — Public pipeline-health endpoint
- **Breaking change to `GET /health/pipeline`:** the response is now
  `{status, checked_at, market_open, jobs, latest_tick, reasons}` with `status` `ok` (HTTP 200),
  `degraded` or `down` (both HTTP 503). The old `checks` / `ok` / `"stale"` fields are gone. It now covers
  every scheduled job (scoring tick, narrative, market, market EOD, short volume, influencer, macro daily,
  macro intraday) against the NYSE calendar (holidays, early closes), the latest tick's coverage and
  narrative share, and reports per-ticker success counts. Reads Redis only; cached 60 s; 30 req/min per IP.
- Job run records: `pipeline:last_run:{job}` is now written only after a run **succeeds** (failed FRED/VIX
  fetches, 0-ticker short-volume runs, FinBERT failures, all-ticker fetch failures and 0-ticker scoring
  ticks used to record success too — `/v1/status` timestamps change accordingly). New keys:
  `pipeline:last_start:{job}`, `pipeline:last_run_counts:{job}`, `pipeline:last_tick` (per-tick summary).
- New `pipeline/market_calendar.py` (NYSE holidays + early closes 2025–2027); the short-volume backfill uses it.

### 2026-10-06 — Diagnostics fixes (from the 2026-07-24 review)
- **Security:** the demo-key per-IP cap keys off the proxy-appended `X-Forwarded-For` hop (the leftmost hop
  was client-controlled); `*.up.railway.app` removed from the default CORS/mint allowlist (shared domain);
  the Redis-down auth fallback uses a read-only key lookup (no per-request DB write).
- **Scoring:** DST-aware 9:30–16:00 ET session for market hours, staleness and the `market_hours` field
  (the fixed UTC window was an hour off during EDT); intraday ingestion and 15-minute scoring fills start at
  13:00 UTC; a missing layer is no longer also penalized as stale; parametric fallback for short-volume ratio.
  Served scores change slightly (METHODOLOGY.md §16.5); measured in the ~2026-10-19 re-baseline.
- Dead Polygon fallback removed from `pipeline/sources/market.py`; `tzdata` added for slim containers.

### 2026-10-06 — Repository cleanup and strategy-testing toolkit
`pyproject.toml` with ruff + pytest config; codebase linted and formatted (formatting-only commit listed in
`.git-blame-ignore-revs`); runtime vs dev requirements split; finished one-off migration scripts moved to
`scripts/tools/oneoff/`; README rewritten as a front page, docs consolidated under `docs/`; CI (lint, tests,
secret scan), `CONTRIBUTING.md`, `SECURITY.md`. New `research/` package: point-in-time Parquet snapshots, a
`Strategy` interface and a no-look-ahead daily backtester (cross-checked against the eval harness).

### 2026-10-03 → 10-06 — Universe update, June gap fill, scheduling and tagging
- **Universe** (migration 015): 28 symbols retired with their last trading day and successor (acquisitions,
  take-privates, mergers, ticker changes; PARA's symbol was reused by an unrelated company and its rows from
  2026-08-07 removed), all 503 current S&P 500 members present (112 added, warm-started), 83 still-trading
  former names kept, `in_sp500` flag, 13 GICS sectors re-synced. Active universe: 586. API returns
  `status: "delisted"` for retired symbols.
- **June gap** (2026-06-23 → 07-03) filled offline as run `june-gap-2026-06` (hourly, 478 tickers).
- `narrative_job` anchored to :05/:35 (deploys no longer reset its interval).
- Migration 016: `raw_articles.ingest_run` tags backfilled articles; eval latency counts live ingestion only.

### 2026-10-03 — Market history fix
`get_close_history` / `get_volume_history` picked arbitrary same-day intraday rows (timestamp ties), so
intraday `return_1d` was noise and `volume_ratio` ~2× inflated. Fixed to the latest-written row per prior
session; the 25-day derived history was rebuilt so z-scores are consistent from the fix. Served market-layer
values before this date used the contaminated history (METHODOLOGY.md §16.5).

### 2026-10-02 — Hang protection and outage repair
- Production outage diagnosed: the news job hung from 2026-08-10 and scoring from 2026-09-17 (a dead DB
  connection inside a job with `max_instances=1` blocked every later run).
- Fix: per-query DB `command_timeout`, per-ticker scoring timeout, job-level timeouts, and
  `/health/pipeline` (503 when scoring or news is stale).
- Repair (migration 014, `replay_run`): news backfilled for 08-07 → 10-02; the 1.1M news-less rows of
  08-10 → 09-17 rebuilt with the narrative layer; the empty 09-17 → 10-02 gap scored "as of" each hour.
  Alpha Vantage `Note`/`Information` responses now log a warning instead of failing silently.

## Phase 7 — Nowcasting-first + the research program

### 2026-07-22 — Research program day one (E000–E004) + options collection

Frozen holdout split (research window 2026-04-24→06-22; post-outage holdout confirmation-only; enforced via `scripts/eval/run.py --window`) and the pre-registered experiment ledger (`scripts/eval/EXPERIMENTS.md`). Experiments run: **E000** research-window baseline (lead-lag peak at offset 0 — mirror, not headlight); **E001** dexo rejected ("drift or noise" — zero intraday footprint, cost overlay eats the spread; harness gained a turnover-based transaction-cost overlay on quintile L/S); **E002** latency audit (both prior numbers wrong — survivorship artifact vs outage inflation; operative steady state AV 4.1h / FH 2.4h all-articles, 96/122 min fresh-news; heavy latency builds deferred); **E003** positioning features (`short_vol_z` rejected on thin sample; `insider_net_z_lag2` **won-research** — IC +0.053–0.057, t ≥ 4.2, net-of-cost L/S t 1.84 — holdout confirmation booked ~2026-08-28); **E004** EMA half-life via the new replay scorer (`scripts/eval/replay.py`, identity-validated to rounding precision) — **shipped: served `score` now smooths at a 2-hour half-life** (was 4h; `EMA_HALF_LIFE_HOURS=2`, live-verified implied α, release gate re-baselined). Infrastructure: migration 012 (`sentiment_history.research_features` JSONB), flag-gated positioning features + point-in-time backfill (31,686 rows), harness auto-registration of research-feature keys, retention protection for research raw material (research signal types never purged; articles 365d with text compaction at 30d), and the **options collection job** (`options_job`, weekdays 21:20 UTC — daily yfinance chain snapshots: `pcr_volume`, `pcr_oi`, `atm_iv_30d`, `iv_skew_25d`; research-only, unbackfillable, guards tuned against after-hours placeholder surfaces). Docs refreshed end-to-end (METHODOLOGY.md, DATA_DICTIONARY, REPRODUCIBILITY, README).

### 2026-07-21 — Nowcasting refactor (commits 21e459c…0ec151b)

Response to the July 2026 external backtest study, which found the scores coincident-to-lagging with no predictive lead. All additive — the headline score byte-identical: eval harness ported from the study as a release gate (`scripts/eval/`, committed baseline), per-consumer API keys (migration 009), cross-sectional calibration fields (`score_raw_z`/percentiles, migration 010's `score_exo`), information-time stamping, and flag-gated `narrative_surprise` (migration 011). Full mapping in [`docs/history/nowcasting-refactor-2026-07.md`](docs/history/nowcasting-refactor-2026-07.md).

## Phase 6

### Sprint P6.2 — Tiered raw_signals retention (2026-07-20)

raw_signals (1,306 MB, 9.47M rows post-P6.1; 56% derived signals rewritten every 15 min, 72% of rows in the 30–90d band) moved from blanket 90-day retention to tiers matched to actual read depth: OHLCV 365d (unchanged); **derived intraday 45d** (`rsi_14`, `return_1d/5d/20d`, `volume_ratio`, `order_flow_imbalance`, `buy_pressure`, `sell_pressure`, `bid_ask_spread_bps` — deepest read is the RollingZScorer `window=500` ≈ 20 trading days, 2× margin); **quote telemetry 14d** (`bid`, `ask`, `bid_ask_spread` — proven write-only, no DB reader exists); everything else 90d (unchanged). New list constants `DERIVED_INTRADAY_SIGNAL_TYPES` / `QUOTE_SIGNAL_TYPES` in `scripts/db/queries/raw_signals.py`; `retention_job` now runs four tiered `purge_signals_before` calls with the catch-all's exclude list widened accordingly. `market_job` also **stops writing** the three raw quote types (market.py — only `bid_ask_spread_bps` is persisted), cutting ~15% of daily row volume at the source. Backlog drained by one-off `scripts/tools/oneoff/tiered_retention_backfill.py` — all affected rows archived to `exports/raw_signals_tiered_20260720.csv.gz` before deletion (the 30–90d band includes the paper's backtest window May 21–Jun 23; order-flow/pressure/spread inputs there are not recomputable), delete gated on exact count match. Expected: ~4.5–5M rows removed, table → ~550–650 MB after `VACUUM FULL`, DB → ~2.6 GB.

### Sprint P6.1 — Storage reclaim + compact driver encoding (2026-07-20)

Two-part storage overhaul of the production database (5,475 MB → ~3.0 GB expected). **Part A — reclaim:** deleted 3,452,964 historical natural-key duplicate rows from `raw_signals` (27% of the table — pre-guard insider/yfinance/ETF re-inserts; every row archived to `exports/raw_signals_dupes_20260720.csv.gz` first via new `scripts/tools/oneoff/dedupe_raw_signals.py`); dropped three never-read indexes (`raw_signals_pkey`, `price_snapshots_pkey`, `idx_price_snapshots_ticker_ts` — ~450 MB; `id` columns retained, nothing queries by them); `VACUUM FULL` on both big tables; `price_snapshots` writes are now market-hours-only (`is_market_hours` guard in `pg_writer.persist_scored_state` — off-hours rows were 98% exact repeats of the prior close). TOAST compression on `sentiment_history` was investigated and proven impossible: rows (~1.2 KB) never reach PostgreSQL's compile-time ~2 KB toast trigger, which `toast_tuple_target` cannot lower. **Part B — compact driver encoding:** `sentiment_history.top_drivers` (981 of every 1,203-byte row; ~5 driver objects with repeated JSON keys) is now re-encoded for rows older than 30 days to fixed-order arrays `[signal, direction, magnitude, confidence, source_layer]` — `description` dropped after archiving originals to `exports/top_drivers_verbose_20260720.csv.gz` (descriptions embed raw signal values stored nowhere else, so the archive is the permanent record). New `pipeline/scoring/driver_codec.py` (compact/expand/is_compact), `compact_drivers_before()` in `scripts/db/queries/sentiment_history.py` (id-cursor batched, idempotent via `jsonb_typeof` guard), a fourth `retention_job` phase (`DRIVER_COMPACT_DAYS = 30`, daily 03:30 UTC), one-off `scripts/tools/oneoff/compact_drivers_backfill.py`, and export normalization in `db_exports` (compact rows re-expand with `description: null`). API responses are unaffected — endpoints only serve the latest tick, which stays verbose. No `sentiment_history`/`price_snapshots` rows are ever deleted; scores are never modified.

## Phase 5

### Phase 5 — GitHub cleanup + Sprint C retraction (2026-05-16)

Reviewer-facing documentation and repository hygiene pass ahead of the SSRN submission. Group A retracted Sprint C (SEC EDGAR 8-K narrative source) — the draft on local-only branch `worktree-sprint-c-edgar-8k` was never merged to main, and the `sec_edgar` source-weight entry that the now-retired Form 4 path had also written has been removed from `_SOURCE_WEIGHTS`; tests updated to assert absence; 8-K filings moved to Future Additions. README rewritten end-to-end (1308 → 392 lines) with paper reference, current four-channel weights, per-channel deployed state, audit links, and unit-test quick-start. Group B added `.env.example`, `docs/DATA_DICTIONARY.md`, and `docs/REPRODUCIBILITY.md`; consolidated the per-signal weight formula into a single docstring section in `normalize.py`; strengthened paper citations on `_MACRO_SIGNAL_WEIGHTS` (subindices.py) and the T10Y2Y-TED-substitute decision (fred.py). Group C deleted 18 merged local branches and 8 merged remote branches; tagged `v3.0-phase3-influencer` (`abb6008`) and `v4.0-phase4-macro` (`ba580fc`); updated this CHANGELOG. 558/558 unit tests pass.

## Phase 4

### Sprint P4.4 — Paper-direct macro aggregator (2026-05-15)

Dedicated `compute_macro_sub_index` in `pipeline/scoring/subindices.py` replaces the generic `compute_sub_index` for the macro layer. Implements the per-signal weight table from paper §Macroeconomic Signals (`vix=1.0, sector_etf_return_20d=1.5, treasury_yield_10y=1.0, treasury_yield_2y=0.75, ted_spread=1.0`) with proportional re-normalization for missing signals. **No volume shrinkage** — paper rationale: macro signals are market-wide state variables available at every scoring tick, so the epistemic-caution motivation for shrinkage in event-driven layers does not apply. Audit D refreshed and clean.

### Sprint P4.3 — FRED Treasury / yield-curve signals (2026-05-15)

Three new macro signal types from FRED (St. Louis Fed): `treasury_yield_10y` (`DGS10`), `treasury_yield_2y` (`DGS2`), and `ted_spread` (`T10Y2Y` — 10y−2y yield-curve slope, used as the substitute for the discontinued LIBOR-based TED spread). All three stored under `ticker='_MACRO_'` matching the VIX convention, sign-inverted (rising yields = bearish for equities). Hourly cadence via new `fred_job`. Rolling z-score with `window=90` per signal; parametric cold-start fallbacks for the first ~90 trading days. Paper text reconciliation of the TED-substitute is queued for the next paper-edit cycle. New env var: `FRED_API_KEY`.

### Sprint P4.2 — Per-ticker macro via GICS sector routing (2026-05-15)

The macro layer was previously global (one sub-index applied to every ticker). P4.2 makes it per-ticker by routing each ticker to its sector ETF (XLK / XLV / XLE / …) via `pipeline.sources.macro.SECTOR_ETFS` keyed on `ticker_universe.sector` (Option C from the sprint plan). The macro aggregator now reads `sector_etf_return_20d` from the row stored under the ticker's sector ETF symbol. Shrinkage denominator temporarily set to 2 for macro pending the P4.4 paper-direct aggregator that drops shrinkage entirely.

### Sprint P4.1 — GICS sector column on ticker_universe (2026-05-15)

Schema migration 008 adds `ticker_universe.sector VARCHAR(50)` (idempotent via `IF NOT EXISTS`). Seeded via `tools/seed_sectors.py` from `tools/sector_map.py` (502 S&P 500 tickers, 2026-05-15 point-in-time snapshot). 19 renamed / acquired / delisted tickers have their sector backfilled from a hand-curated `_FALLBACK_SECTORS` table in `tools/oneoff/generate_sector_map.py`. API schemas (`api/response/schemas.py`), the `/v1/tickers` route, and test fixtures updated to surface the new column.

## Phase 3

### Sprint P3.4 — Remove EDGAR Form 4 primary path (2026-05-14)

Paper-vs-code reconciliation on insider data source. Paper's Data Collection table names Finnhub as the insider provider; the EDGAR Form 4 primary path in `pipeline/sources/influencer.py` produced 0 rows in production (SGML wrapper breaks `xml.etree.ElementTree.fromstring`); all 254 096 insider rows came from the Finnhub fallback. Deleted ~152 lines: `_load_cik_map`, `_get_cik`, `_fetch_form4_transactions`, EDGAR URL constants, `_EDGAR_HEADERS`, `_cik_cache`, `_cik_lock`, the `xml.etree.ElementTree` import. Promoted `_insider_finnhub` to the only insider path. Deleted the `("influencer", "sec_edgar")` half-life override; 168h insider half-life now applied via the signal-channel-keyed `_INFLUENCER_SIGNAL_HALF_LIFE_H["insider_net_shares"]` (P3.1 I4). Retained `_SOURCE_WEIGHTS["sec_edgar"] = 1.0` and the `EDGAR_SEM` / `EDGAR_DELAY` rate-limit primitives pending Sprint C resolution; the weight entry was finally retracted in Phase 5 after Sprint C was confirmed unmerged.

### Sprint P3.3 — Earnings-estimate revisions signal (2026-05-14)

Fourth influencer signal added per paper §Influencer Based Signals. yfinance fetcher writes `analyst_eps_estimate_mean`; normalizer derives `earnings_estimate_revision` as the period-over-period relative delta; `RollingZScorer(window=90)` is the primary path with `_score_earnings_revision_delta(delta) = clamp(50 + 50·tanh(delta/0.05), 0, 100)` as the parametric cold-start. The cold-start formula is not specified in paper Appendix 1.4 — flagged for paper update during the Phase-5 reconciliation cycle.

### FinBERT memory fix (2026-05-13)

Out-of-memory crash on the production scoring tick traced to per-batch padding inflating peak transient activations. Fix in `pipeline/nlp/finbert.py`: process articles in fixed-size chunks (`batch_size=32`); padding is now per-chunk via `tokenizer(..., padding=True)` so a single long article only pads its own 32-row chunk rather than the entire input. Switched from `torch.no_grad()` to `torch.inference_mode()` (also disables view tracking; ~10–15% faster). Per-tick article limit lowered to 500 to give headroom. No methodology change.

### Sprint P3.2 — analyst_target_price via yfinance + z-score (2026-05-13)

`analyst_target_price` (mean analyst 12-month target) re-enabled via yfinance after the Finnhub free-tier 403 made it unreachable. Normalizer computes `(target − current_price) / current_price` upside and z-scores per-ticker via `RollingZScorer(window=90, fill_threshold=0.5)`. Influencer signal-channel weight 0.85 (from P3.1).

### Sprint P3.1 — Influencer signal-channel weights + half-lives (2026-05-13)

Per paper §Event-Level Weighting, the influencer channel keys weights by signal channel (insider / analyst-consensus / target-price / earnings-revisions), not by data provider. Adds `_INFLUENCER_SIGNAL_WEIGHT` and `_INFLUENCER_SIGNAL_HALF_LIFE_H` override tables in `pipeline/features/normalize.py`. New values: `insider_net_shares` w=1.00/hl=168h, `analyst_buy_pct` w=0.85/hl=72h, `analyst_target_price` w=0.85/hl=72h, `earnings_estimate_revision` w=0.80/hl=72h. `w_author` and `w_conf` scaffolds at 1.00 (paper: role-based hierarchy deferred to Future Additions; non-textual signals do not use confidence weighting).

## Phase 2

### Sprint Logging — Severity re-leveling + noise suppression (2026-05-12)

Sprint Logging: severity re-leveling, httpx noise suppression, silent exception logging, LOG_LEVEL env var support. ~26 statements across 7 files. Cuts production log volume ~60% during normal operation.

### Sprint A — FinBERT integration + w_conf + source weight reconciliation (2026-05-11)

Sprint A: All narrative articles now scored by ProsusAI/finbert (paper Stage 3). AV's provider_sentiment retired from scoring path. Finnhub articles now contribute to narrative sub-index (~18k/week unlocked). Weight formula updated to paper spec: w_i = w_src * w_rel * w_conf * e^(-lambda * dt). Source weights reconciled: AV 0.70→0.75, Finnhub 0.80→0.65. Language detection (langdetect) at ingestion filters non-English articles. Schema migration 007 adds finbert_pos/neg/neu + language columns.

### Sprint D — Relevance threshold tightening (2026-05-11)

Sprint D: Narrative relevance threshold tightened from 0.10 to 0.60 per paper Stage 2. Articles without explicit relevance_score now excluded rather than defaulted. ~16% reduction in AV article volume per coverage analysis 2026-05-11.

### Sprint C — SEC EDGAR 8-K narrative source (drafted, NOT merged)

Drafted on local-only branch `worktree-sprint-c-edgar-8k` (commit `891b3c0`, 2026-05-12) but never merged to main. Phase 5 investigation confirmed the branch is dormant; 8-K filings moved to Future Additions and the branch deleted. Listed here for historical traceability — anyone reading older sprint plans or the masterchecklist will see references to Sprint C and should understand they refer to retracted work.

## Phase 1

### Sprint 7 — Phase 1 methodology compliance gate (2026-05-10)
### Sprint 6 — Semantic deduplication wired into narrative path (2026-05-10)
### Sprint 5a — EMA smoothing on composite score (2026-05-09)
### Sprint 4 — Z-score normalization + per-source half-lives (2026-05-08)
### Sprint 3 — Global scoring tick (2026-05-07)
### Sprint 2 — Volume ratio in market sub-index (2026-05-07)
### Sprint 1 — Math correctness fixes (2026-05-07)
