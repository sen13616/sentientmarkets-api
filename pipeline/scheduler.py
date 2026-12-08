"""
pipeline/scheduler.py

APScheduler configuration for the background pipeline (System A).

Architecture (Sprint 3: global scoring tick)
---------------------------------------------
Ingestion jobs fetch data from external APIs and write to the database.
They do NOT score.  A dedicated ``scoring_tick_job`` runs every 15 minutes
during market hours and every 30 minutes outside them, recomputing all four
layers for every ticker from current DB state.  All times UTC; the hour-13-20
windows cover the session in both DST regimes (EDT 13:30-20:00, EST
14:30-21:00).

Ingestion jobs:

    market_job         — weekdays, hours 13-20, every 15 minutes (data only)
    market_eod_job     — weekdays 21:15 (data only, captures closing prices)
    narrative_job      — :05/:35 every hour, 24/7 (data only)
    influencer_job     — 00:20/06:20/12:20/18:20 (data only, ~70 min)
    macro_daily_job    — daily 02:00 (FRED Treasury signals, data only)
    macro_intraday_job — weekdays hourly 13:00-20:00 (VIX + sector ETFs, data only)
    short_volume_job   — weekdays 21:30 (FINRA REGSHO, data only)
    options_job        — weekdays 21:20 (research-only option snapshots)

Scoring job:

    scoring_tick_job — :00/:30 always, plus :15/:45 weekdays 13-20

Housekeeping: retention_job (03:30), demo_key_cleanup_job (hourly at :50).

Run records (Redis, read by /v1/status and /health/pipeline):
``pipeline:last_start:{job}`` when a run starts; ``pipeline:last_run:{job}``
(+ ``pipeline:last_run_counts:{job}`` for per-ticker jobs) only after a run
SUCCEEDS; ``pipeline:last_tick`` summary at the end of every scoring tick.

Usage
-----
    from pipeline.scheduler import scheduler
    scheduler.start()   # call from FastAPI lifespan
    scheduler.shutdown()
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone

import httpx
import yfinance as yf
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.combining import OrTrigger
from apscheduler.triggers.cron import CronTrigger
from tqdm import tqdm as _tqdm
from tqdm.asyncio import tqdm as _atqdm

from db.queries.api_keys import delete_expired_demo_keys
from db.queries.price_snapshots import estimate_row_count as estimate_price_snapshot_rows
from db.queries.raw_articles import (
    purge_articles_before,
    strip_article_text_before,
)
from db.queries.raw_signals import (
    DERIVED_INTRADAY_SIGNAL_TYPES,
    OHLCV_SIGNAL_TYPES,
    QUOTE_SIGNAL_TYPES,
    RESEARCH_RETAIN_SIGNAL_TYPES,
    purge_signals_before,
)
from db.queries.sentiment_history import compact_drivers_before, get_baseline_scores
from db.queries.universe import get_active_tickers, get_ticker_sector_map
from db.redis import get_redis
from pipeline.features.normalize import log_scoring_telemetry, reset_scoring_telemetry
from pipeline.nlp.dedup import cluster_articles
from pipeline.orchestrator import ScoreResult, _score_and_write
from pipeline.rate_limits import job_counters
from pipeline.scoring.market_overview import (
    OVERVIEW_KEY,
    PERCENTILE_KEY,
    XS_KEY,
    build_overview,
    compute_cross_sectional,
    compute_percentiles,
)
from pipeline.sources.fred import fetch_fred_signals
from pipeline.sources.influencer import fetch_influencer_signals
from pipeline.sources.macro import fetch_macro_signals
from pipeline.sources.market import fetch_market_signals, to_yahoo_symbol
from pipeline.sources.narrative import fetch_narrative_signals
from pipeline.sources.options import ingest_options
from pipeline.sources.short_volume import ingest_short_volume

_log = logging.getLogger(__name__)

_RUN_KEY_TTL = 7 * 24 * 3600  # 7 days

# tqdm bar format used for both fetch and score phases
_BAR_FMT = "{desc}: {bar:20} {n}/{total} [{elapsed}<{remaining}, {rate_fmt}]{postfix}"


async def _get_cluster_telemetry(since_hours: float = 48.0) -> dict:
    """
    Query the DB for cluster source breakdown and compute telemetry summary.

    Returns dict with keys: cross_source_clusters, same_source_clusters,
    largest_cluster_size.  Called after the clustering phase completes.
    """
    from db.queries.raw_articles import get_cluster_source_breakdown

    cross_source = 0
    same_source = 0
    largest = 0

    try:
        clusters = await get_cluster_source_breakdown(since_hours)
        for c in clusters:
            sources = c.get("sources") or []
            count = c.get("article_count") or 0
            if len(sources) > 1:
                cross_source += 1
            else:
                same_source += 1
            if count > largest:
                largest = count
    except Exception as exc:
        _log.warning("_get_cluster_telemetry failed: %s", exc)

    return {
        "cross_source_clusters": cross_source,
        "same_source_clusters": same_source,
        "largest_cluster_size": largest,
    }


async def _record_run(
    job_id: str,
    *,
    tickers_ok: int | None = None,
    tickers_total: int | None = None,
) -> None:
    """Record a SUCCESSFUL run (/v1/status, /health/pipeline).

    Call only after the job's work succeeded: a hung or failed run must not
    advance ``pipeline:last_run:{job}`` — a frozen timestamp is how
    /health/pipeline detects it. Per-ticker fetch jobs also store their
    success/total counts under ``pipeline:last_run_counts:{job}``.
    """
    try:
        now = datetime.now(timezone.utc).isoformat()
        pipe = get_redis().pipeline(transaction=True)
        pipe.set(f"pipeline:last_run:{job_id}", now, ex=_RUN_KEY_TTL)
        if tickers_ok is not None and tickers_total is not None:
            pipe.set(
                f"pipeline:last_run_counts:{job_id}",
                json.dumps({"tickers_ok": tickers_ok, "tickers_total": tickers_total}),
                ex=_RUN_KEY_TTL,
            )
        await pipe.execute()
    except Exception as exc:
        _log.warning("_record_run failed for %s: %s", job_id, exc)


async def _record_start(job_id: str) -> None:
    """Record that a run started (``pipeline:last_start:{job}``). Best-effort."""
    try:
        now = datetime.now(timezone.utc).isoformat()
        await get_redis().set(f"pipeline:last_start:{job_id}", now, ex=_RUN_KEY_TTL)
    except Exception as exc:
        _log.debug("_record_start failed for %s: %s", job_id, exc)


#: Per-tick summary read by /health/pipeline (written at the end of _score_all).
TICK_SUMMARY_KEY = "pipeline:last_tick"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _fetch_all_tickers(
    fetcher,
    tickers: list[str],
    client: httpx.AsyncClient,
    job_name: str = "",
) -> tuple[int, int]:
    """
    Fetch signals for all tickers in parallel, throttled by per-source semaphores.

    A tqdm progress bar (written to stderr) shows live completion count, elapsed
    time, ETA, and rate-limit / network-error skip counts from job_counters.

    Returns (tickers_ok, tickers_total), where ok = the fetcher did not raise.
    """
    ok = 0
    desc = f"[{job_name}] fetch" if job_name else "fetch"
    pbar = _atqdm(
        total=len(tickers),
        desc=desc,
        unit="tkr",
        file=sys.stderr,
        dynamic_ncols=True,
        bar_format=_BAR_FMT,
    )

    async def _tracked(ticker: str) -> None:
        nonlocal ok
        try:
            await fetcher(ticker, client)
            ok += 1
        except Exception as exc:
            _log.warning("fetch error for %s: %s", ticker, exc)
        finally:
            pbar.update(1)
            pbar.set_postfix_str(
                f"✗ rl={job_counters.rate_limit_skips} net={job_counters.net_error_skips}",
                refresh=False,
            )

    await asyncio.gather(*[_tracked(t) for t in tickers])
    pbar.close()
    return ok, len(tickers)


_SCORE_SEM = asyncio.Semaphore(10)  # bound concurrent DB connections (asyncpg default pool=10)

# Upper bound on scoring one ticker (normal: ~10-15s under 10-way concurrency).
# A ticker that exceeds it is logged and skipped so the tick still completes —
# on 2026-09-17 three hung tickers kept the tick open forever.
SCORE_TICKER_TIMEOUT_S = 120


async def _score_all(
    tickers: list[str],
    job_name: str,
    sector_map: dict[str, str] | None = None,
) -> tuple[int, int]:
    """
    Score all tickers concurrently, bounded by _SCORE_SEM to stay within
    the asyncpg connection pool limit.

    All four layers are recomputed from current DB state for every ticker.

    Parameters
    ----------
    sector_map : dict[str, str] | None
        Sprint P4.2 — preloaded ``{ticker: GICS sector}`` map. The macro
        layer routes per-ticker via the sector. ``None`` is allowed
        (each ticker is scored without sector context, producing a
        VIX-only macro sub-index — degraded behaviour but won't crash).

    Returns (fetched_count, total_layers_populated).
    """
    desc = f"[{job_name}] score" if job_name else "score"
    fetched = 0
    total_layers = 0

    # 1-day-change baselines (24-48h-old smoothed scores), one query for the
    # whole universe. A missing entry leaves that ticker's change fields null
    # (new ticker or data gap) — the change is never computed across a gap.
    try:
        baselines = await get_baseline_scores()
    except Exception as exc:
        _log.warning(
            "%s: get_baseline_scores failed: %s — 1d changes null this tick", job_name, exc
        )
        baselines = {}

    results: dict[str, ScoreResult] = {}

    pbar = _tqdm(
        total=len(tickers),
        desc=desc,
        unit="tkr",
        file=sys.stderr,
        dynamic_ncols=True,
        bar_format=_BAR_FMT,
    )

    async def _bounded(ticker: str) -> None:
        nonlocal fetched, total_layers
        sector = (sector_map or {}).get(ticker)
        async with _SCORE_SEM:
            try:
                result = await asyncio.wait_for(
                    _score_and_write(ticker, sector, baselines.get(ticker.upper())),
                    timeout=SCORE_TICKER_TIMEOUT_S,
                )
                fetched += 1
                total_layers += result.n_populated
                results[ticker.upper()] = result
            except TimeoutError:
                _log.error(
                    "%s: scoring timed out for %s after %ds — skipped this tick",
                    job_name,
                    ticker,
                    SCORE_TICKER_TIMEOUT_S,
                )
            except Exception as exc:
                _log.warning("%s: scoring failed for %s: %s", job_name, ticker, exc, exc_info=True)
            finally:
                pbar.update(1)
                avg = total_layers / fetched if fetched else 0
                pbar.set_postfix_str(f"✓ {fetched} avg={avg:.1f}/4", refresh=True)

    await asyncio.gather(*[_bounded(t) for t in tickers])
    pbar.close()

    await _publish_universe_stats(results, sector_map or {})
    await _publish_tick_summary(results, n_active=len(tickers))

    return fetched, total_layers


async def _publish_tick_summary(results: dict[str, ScoreResult], n_active: int) -> None:
    """
    Write the end-of-tick health summary (TICK_SUMMARY_KEY) for
    /health/pipeline: tick time, tickers scored, active-universe size, and
    how many scored tickers had no narrative sub-index. Written even when
    nothing scored, so a bad tick is visible. Best-effort.
    """
    summary = {
        "at": datetime.now(timezone.utc).isoformat(),
        "tickers_scored": len(results),
        "active_universe": n_active,
        "missing_narrative": sum(1 for r in results.values() if not r.narrative_present),
    }
    try:
        await get_redis().set(TICK_SUMMARY_KEY, json.dumps(summary), ex=_RUN_KEY_TTL)
    except Exception as exc:
        _log.warning("_publish_tick_summary: Redis write failed: %s", exc)


async def _publish_universe_stats(
    results: dict[str, ScoreResult],
    sector_map: dict[str, str],
) -> None:
    """
    End-of-tick universe pass: percentiles + market-overview blob, computed
    from the in-memory results of the scoring pass and cached in Redis for
    the API (pro sentiment ``universe_percentile``; ``/v1/market/overview``).

    Only tickers scored THIS tick are included, so a ticker absent from the
    latest tick has no percentile (API returns null). Best-effort: a Redis
    failure logs a warning and never fails the scoring job.
    """
    if not results:
        return
    now = datetime.now(timezone.utc)
    scores = {t: r.smoothed_score for t, r in results.items()}
    changes = {t: r.score_change_1d for t, r in results.items()}
    change_pcts = {t: r.score_change_1d_pct for t, r in results.items()}
    raw_scores = {t: r.raw_score for t, r in results.items() if r.raw_score is not None}
    exo_scores = {t: r.exo_score for t, r in results.items() if r.exo_score is not None}

    pct_map = compute_percentiles(scores)
    xs_map = compute_cross_sectional(raw_scores, sector_map, exo_scores)
    overview = build_overview(scores, changes, change_pcts, sector_map, now)

    try:
        client = get_redis()
        pipe = client.pipeline(transaction=True)
        pipe.delete(PERCENTILE_KEY)
        if pct_map:
            pipe.hset(PERCENTILE_KEY, mapping=pct_map)
        pipe.delete(XS_KEY)
        if xs_map:
            pipe.hset(XS_KEY, mapping={t: json.dumps(v) for t, v in xs_map.items()})
        pipe.set(OVERVIEW_KEY, json.dumps(overview))
        await pipe.execute()
        _log.info(
            "universe stats published: %d percentiles, overview avg=%s",
            len(pct_map),
            overview.get("average_score"),
        )
    except Exception as exc:
        _log.warning("_publish_universe_stats: Redis write failed: %s", exc)


# ---------------------------------------------------------------------------
# yfinance batch OHLCV download
# ---------------------------------------------------------------------------


async def _yf_batch_download(tickers: list[str]) -> dict[str, dict]:
    """
    Download OHLCV data for all tickers in a single yfinance batch call.

    Runs in a thread executor since yfinance is synchronous.

    Returns
    -------
    dict mapping ticker → {open, high, low, close, volume, timestamp, source}.
    Tickers that fail parsing are silently omitted (logged at WARNING).
    """
    loop = asyncio.get_running_loop()

    # Yahoo uses dashed class-share symbols (BRK-B); the universe uses dots
    # (BRK.B). Download under Yahoo symbols, key results by universe symbol.
    yahoo_symbols = [to_yahoo_symbol(t) for t in tickers]

    def _download():
        return yf.download(
            tickers=yahoo_symbols,
            period="5d",
            interval="1d",
            group_by="ticker",
            auto_adjust=True,
            threads=True,
            progress=False,
        )

    try:
        raw = await loop.run_in_executor(None, _download)
    except Exception as exc:
        _log.warning("yfinance batch download failed: %s", exc)
        return {}

    if raw.empty:
        _log.warning("yfinance batch download returned empty DataFrame")
        return {}

    result: dict[str, dict] = {}
    for ticker in tickers:
        try:
            if len(tickers) == 1:
                df = raw
            else:
                df = raw[to_yahoo_symbol(ticker)]

            if df.empty:
                continue

            valid = df.dropna(subset=["Close"])
            if valid.empty:
                continue

            last = valid.iloc[-1]
            ts = last.name.to_pydatetime()
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)

            result[ticker] = {
                "open": float(last["Open"]),
                "high": float(last["High"]),
                "low": float(last["Low"]),
                "close": float(last["Close"]),
                "volume": float(last["Volume"]),
                "timestamp": ts,
                "source": "yfinance",
            }
        except Exception as exc:
            _log.warning("yfinance parse error for %s: %s", ticker, exc)

    _log.info("yfinance batch: %d/%d tickers parsed", len(result), len(tickers))
    return result


# ---------------------------------------------------------------------------
# Job functions
# ---------------------------------------------------------------------------


async def market_job() -> None:
    """
    Market layer job — weekdays 14:30–21:00 UTC, every 15 minutes.

    Data-only: batch-downloads OHLCV for all tickers via yfinance in one
    call, then fetches RSI and derived signals per-ticker in parallel.
    Scoring is handled by the global scoring_tick_job.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("market_job: starting")
    tickers = await get_active_tickers()
    n = len(tickers)
    _log.info("market_job: %d tickers", n)

    # Batch-download OHLCV for all tickers in one yfinance call
    ohlcv_batch = await _yf_batch_download(tickers)

    async def _market_fetcher(ticker: str, client: httpx.AsyncClient) -> None:
        await fetch_market_signals(ticker, client, ohlcv_batch=ohlcv_batch)

    async with httpx.AsyncClient(timeout=30) as client:
        n_ok, _ = await _fetch_all_tickers(_market_fetcher, tickers, client, job_name="MARKET")

    if n_ok:
        await _record_run("market", tickers_ok=n_ok, tickers_total=n)
    else:
        _log.error("market_job: every ticker fetch failed — not recorded as a success")

    elapsed = time.monotonic() - t_start
    _log.info(
        "market_job complete: %d tickers fetched in %.1fs, %d rate-limit skips, %d net-error skips",
        n,
        elapsed,
        job_counters.rate_limit_skips,
        job_counters.net_error_skips,
    )


async def market_eod_job() -> None:
    """
    End-of-day market job — weekdays at 21:15 UTC (15 min after close).

    Data-only: captures definitive closing prices for all tickers.  The
    next scoring_tick_job (~21:30 UTC) picks these up and produces the EOD
    scored state so Redis holds a valid market sub-index before the
    overnight / weekend period begins.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("market_eod_job: starting")
    tickers = await get_active_tickers()
    n = len(tickers)
    _log.info("market_eod_job: %d tickers", n)

    ohlcv_batch = await _yf_batch_download(tickers)

    async def _market_fetcher(ticker: str, client: httpx.AsyncClient) -> None:
        await fetch_market_signals(ticker, client, ohlcv_batch=ohlcv_batch)

    async with httpx.AsyncClient(timeout=30) as client:
        n_ok, _ = await _fetch_all_tickers(_market_fetcher, tickers, client, job_name="MARKET_EOD")

    if n_ok:
        await _record_run("market_eod", tickers_ok=n_ok, tickers_total=n)
    else:
        _log.error("market_eod_job: every ticker fetch failed — not recorded as a success")

    elapsed = time.monotonic() - t_start
    _log.info(
        "market_eod_job complete: %d tickers fetched in %.1fs, %d rate-limit skips, %d net-error skips",
        n,
        elapsed,
        job_counters.rate_limit_skips,
        job_counters.net_error_skips,
    )


async def narrative_job() -> None:
    """
    Narrative layer job — every 30 minutes.

    Three phases:
      1. Fetch: ingests news articles from AV + Finnhub for all tickers (data-only).
      2. Cluster: runs semantic dedup (Stage 2) on unclustered articles per ticker.
      3. FinBERT: scores unscored English articles with ProsusAI/finbert (Sprint A).

    Scoring is handled by the global scoring_tick_job.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("narrative_job: starting")
    tickers = await get_active_tickers()
    n = len(tickers)

    # ── Phase 1: Fetch articles ────────────────────────────────────────────
    async with httpx.AsyncClient(timeout=30) as client:
        n_ok, _ = await _fetch_all_tickers(
            fetch_narrative_signals, tickers, client, job_name="NARRATIVE"
        )

    fetch_elapsed = time.monotonic() - t_start

    # ── Phase 2: Semantic clustering (Sprint 6, G-C6) ─────────────────────
    from db.queries.raw_articles import count_unclustered_articles

    t_cluster_start = time.monotonic()
    total_clusters = 0
    tickers_with_articles = 0

    try:
        total_articles = await count_unclustered_articles(since_hours=48.0)
    except Exception as exc:
        _log.warning("narrative_job: count_unclustered_articles failed: %s", exc)
        total_articles = 0

    for ticker in tickers:
        try:
            n_clusters = await cluster_articles(ticker)
            total_clusters += n_clusters
            if n_clusters > 0:
                tickers_with_articles += 1
        except Exception as exc:
            _log.warning("narrative_job: cluster_articles(%s) failed: %s", ticker, exc)

    cluster_elapsed = time.monotonic() - t_cluster_start

    # ── Telemetry ──────────────────────────────────────────────────────────
    telemetry = await _get_cluster_telemetry(since_hours=48.0)
    _log.info(
        "narrative_job dedup: total_articles_processed=%d total_clusters_formed=%d "
        "cross_source_clusters=%d same_source_clusters=%d largest_cluster_size=%d "
        "tickers_processed=%d elapsed_seconds=%.1f",
        total_articles,
        total_clusters,
        telemetry["cross_source_clusters"],
        telemetry["same_source_clusters"],
        telemetry["largest_cluster_size"],
        tickers_with_articles,
        cluster_elapsed,
    )

    # ── Phase 3: FinBERT scoring (Sprint A) ───────────────────────────────
    from db.queries.raw_articles import get_unscored_articles, update_finbert_scores
    from pipeline.nlp.finbert import score_batch as finbert_score_batch

    t_finbert_start = time.monotonic()
    n_scored = 0
    finbert_failed = False

    try:
        unscored = await get_unscored_articles(since_hours=48.0, language="en", limit=500)
        if unscored:
            texts = [(a["title"] or "") + " " + (a["summary"] or "") for a in unscored]
            # Sync torch inference (up to 500 articles) — run off the event
            # loop so the in-process FastAPI keeps serving requests.
            scores = await asyncio.to_thread(finbert_score_batch, texts)
            rows = [
                (a["id"], s["finbert_score"], s["finbert_pos"], s["finbert_neg"], s["finbert_neu"])
                for a, s in zip(unscored, scores)
            ]
            await update_finbert_scores(rows)
            n_scored = len(rows)
    except Exception as exc:
        _log.warning("narrative_job: FinBERT scoring failed: %s", exc, exc_info=True)
        finbert_failed = True

    finbert_elapsed = time.monotonic() - t_finbert_start
    _log.info(
        "narrative_job finbert: scored=%d elapsed_seconds=%.1f",
        n_scored,
        finbert_elapsed,
    )

    if n_ok and not finbert_failed:
        await _record_run("narrative", tickers_ok=n_ok, tickers_total=n)
    else:
        _log.error(
            "narrative_job: not recorded as a success (fetch ok %d/%d, finbert_failed=%s)",
            n_ok,
            n,
            finbert_failed,
        )

    elapsed = time.monotonic() - t_start
    _log.info(
        "narrative_job complete in %.1fs: %d tickers fetched in %.1fs, %d rate-limit skips, "
        "%d net-error skips, %d clusters in %.1fs, %d finbert-scored in %.1fs",
        elapsed,
        n,
        fetch_elapsed,
        job_counters.rate_limit_skips,
        job_counters.net_error_skips,
        total_clusters,
        cluster_elapsed,
        n_scored,
        finbert_elapsed,
    )


async def influencer_job() -> None:
    """
    Influencer layer job — every 6 hours.

    Data-only: fetches SEC insider filings and analyst signals for all
    tickers and writes to DB.  Scoring is handled by the global
    scoring_tick_job.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("influencer_job: starting")
    tickers = await get_active_tickers()
    n = len(tickers)

    async with httpx.AsyncClient(timeout=30) as client:
        n_ok, _ = await _fetch_all_tickers(
            fetch_influencer_signals, tickers, client, job_name="INFLUENCER"
        )

    if n_ok:
        await _record_run("influencer", tickers_ok=n_ok, tickers_total=n)
    else:
        _log.error("influencer_job: every ticker fetch failed — not recorded as a success")

    elapsed = time.monotonic() - t_start
    _log.info(
        "influencer_job complete: %d tickers fetched in %.1fs, %d rate-limit skips, %d net-error skips",
        n,
        elapsed,
        job_counters.rate_limit_skips,
        job_counters.net_error_skips,
    )


async def macro_daily_job() -> None:
    """
    Macro daily job — runs once per day at 02:00 UTC. Sprint P4.3.

    Fetches the three FRED Treasury / yield-curve signals (10y, 2y, TED
    substitute) and writes them under `_MACRO_`. VIX and sector ETF data
    are now fetched on an intraday cadence by ``macro_intraday_job``.

    Data-only: scoring is handled by the global ``scoring_tick_job``.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("macro_daily_job: starting")

    n_rows = 0
    async with httpx.AsyncClient(timeout=30) as client:
        try:
            n_rows = await fetch_fred_signals(client)
        except Exception as exc:
            _log.warning("macro_daily_job: FRED fetch failed: %s", exc, exc_info=True)
        else:
            await _record_run("macro_daily")

    elapsed = time.monotonic() - t_start
    _log.info("macro_daily_job complete: %d FRED rows in %.1fs", n_rows, elapsed)


async def macro_intraday_job() -> None:
    """
    Macro intraday job — hourly weekdays 14:00–20:00 UTC. Sprint P4.3.

    Fetches VIX + the 11 sector ETF closes / 20-day returns on every
    trading-hour tick, matching the paper's hourly-during-market-hours
    cadence for these market-state signals.

    Data-only: scoring is handled by the global ``scoring_tick_job``.
    """
    job_counters.reset()
    t_start = time.monotonic()
    _log.info("macro_intraday_job: starting")

    async with httpx.AsyncClient(timeout=30) as client:
        try:
            await fetch_macro_signals(client)
        except Exception as exc:
            _log.warning("macro_intraday_job: macro fetch failed: %s", exc, exc_info=True)
        else:
            await _record_run("macro_intraday")

    elapsed = time.monotonic() - t_start
    _log.info("macro_intraday_job complete in %.1fs", elapsed)


async def short_volume_job() -> None:
    """
    Short volume job — weekdays at 21:30 UTC (30 min after market close).

    Fetches the latest FINRA REGSHO daily short volume file, filters to the
    active ticker universe, and writes three signals per ticker:
    short_volume_otc, short_volume_total_otc, short_volume_ratio_otc.

    This is a data-ingestion-only job — the signal types are not yet
    registered in the scoring pipeline.
    """
    t_start = time.monotonic()
    _log.info("short_volume_job: starting")

    try:
        async with httpx.AsyncClient(timeout=30) as client:
            n_tickers = await ingest_short_volume(client)
    except Exception as exc:
        _log.warning("short_volume_job: failed: %s", exc, exc_info=True)
        n_tickers = 0

    if n_tickers:
        try:
            n_total = len(await get_active_tickers())
        except Exception as exc:
            _log.warning("short_volume_job: universe size lookup failed: %s", exc)
            n_total = None
        await _record_run("short_volume", tickers_ok=n_tickers, tickers_total=n_total)
    else:
        _log.error("short_volume_job: 0 tickers ingested — not recorded as a success")

    elapsed = time.monotonic() - t_start
    _log.info("short_volume_job complete: %d tickers in %.1fs", n_tickers, elapsed)


async def options_job() -> None:
    """Options snapshot job — weekdays at 21:20 UTC (staggered after the
    21:15 market EOD batch so the two jobs don't hammer yfinance together).

    Research-data-only: one options-flow snapshot per ticker per trading day
    (pcr_volume / pcr_oi / atm_iv_30d / iv_skew_25d from the nearest-30d
    expiry chain). Nothing reads these yet — evaluation is a future
    registered experiment. Per-ticker failures skip; the sweep never aborts.
    """
    t_start = time.monotonic()
    _log.info("options_job: starting")
    tickers = await get_active_tickers()

    succeeded, attempted = await ingest_options(tickers)

    await _record_run("options")
    elapsed = time.monotonic() - t_start
    coverage = succeeded / attempted if attempted else 0.0
    if coverage < 0.5:
        _log.warning(
            "options_job LOW COVERAGE: %d/%d tickers (%.0f%%) in %.1fs — "
            "wrote what it got; investigate yfinance availability",
            succeeded,
            attempted,
            100 * coverage,
            elapsed,
        )
    else:
        _log.info(
            "options_job complete: %d/%d tickers (%.0f%%) in %.1fs",
            succeeded,
            attempted,
            100 * coverage,
            elapsed,
        )


async def scoring_tick_job() -> None:
    """
    Global scoring tick — every 15 minutes during market hours
    (weekdays 14:30-21:00 UTC), every 30 minutes outside market hours.

    Recomputes all four layers (market, narrative, influencer, macro) for
    every active ticker from current DB state.  This is the ONLY job that
    calls _score_all(); ingestion jobs are data-only.
    """
    t_start = time.monotonic()
    _log.info("scoring_tick_job: starting")
    reset_scoring_telemetry()
    tickers = await get_active_tickers()
    n = len(tickers)

    # Sprint P4.2: preload the ticker→GICS-sector map once per tick so the
    # per-ticker macro routing in _score_macro doesn't fire 502 DB queries.
    try:
        sector_map = await get_ticker_sector_map()
        _log.info(
            "scoring_tick_job: loaded sector map for %d/%d tickers",
            len(sector_map),
            n,
        )
    except Exception as exc:
        _log.warning(
            "scoring_tick_job: get_ticker_sector_map failed: %s — falling back to VIX-only macro",
            exc,
        )
        sector_map = {}

    fetched, total_layers = await _score_all(tickers, "SCORING_TICK", sector_map=sector_map)
    log_scoring_telemetry()
    if fetched:
        await _record_run("scoring_tick")
    else:
        _log.error("scoring_tick_job: 0/%d tickers scored — not recorded as a success", n)

    elapsed = time.monotonic() - t_start
    avg = total_layers / fetched if fetched else 0
    _log.info(
        "scoring_tick_job complete: %d/%d scored, avg %.1f/4 layers in %.1fs",
        fetched,
        n,
        avg,
        elapsed,
    )
    if elapsed > 300:
        _log.warning("scoring_tick_job exceeded 5-minute threshold: %.1fs elapsed", elapsed)


OHLCV_RETENTION_DAYS = 365
SIGNAL_RETENTION_DAYS = 90
DERIVED_RETENTION_DAYS = 45
QUOTE_RETENTION_DAYS = 14
ARTICLE_RETENTION_DAYS = 365
ARTICLE_TEXT_COMPACT_DAYS = 30
DRIVER_COMPACT_DAYS = 30


async def retention_job() -> None:
    """Daily retention job — runs at 03:30 UTC.

    Tiered raw_signals deletes, plus articles:
      - OHLCV rows older than 365 days (50-day close lookback, 7x margin)
      - derived intraday rows older than 45 days (z-score window is 500
        observations ~ 20 trading days; 2x margin)
      - quote telemetry (bid/ask/bid_ask_spread) older than 14 days
        (write-only; no longer written since 2026-07-20)
      - everything else older than 90 days, EXCEPT the research-retained
        types (FINRA short volume + insider transactions,
        RESEARCH_RETAIN_SIGNAL_TYPES) which are never purged (2026-07-22 —
        candidate leading-signal inputs; purging capped the feature-backfill
        window)
      - raw_articles older than 365 days (was 30 — raised 2026-07-22 for the
        research program)

    Plus two in-place rewrites:
      - articles older than 30 days have title/summary/source_url blanked
        (tone scores, relevance, source, timestamps, cluster id, content
        hash all kept — the fields research needs)
      - sentiment_history `top_drivers` older than 30 days are re-encoded to
        the compact array format (description dropped — originals archived
        offline; see pipeline/scoring/driver_codec.py).

    Deliberately does NOT delete rows from `sentiment_history` or
    `price_snapshots`: both are the research paper's raw material (score
    time series and the tick-aligned closes for sentiment-vs-price
    analysis) and grow unboundedly by design. Revisit after the paper is
    published.
    """
    t_start = time.monotonic()
    now = datetime.now(timezone.utc)
    ohlcv_cutoff = now - timedelta(days=OHLCV_RETENTION_DAYS)
    signal_cutoff = now - timedelta(days=SIGNAL_RETENTION_DAYS)
    derived_cutoff = now - timedelta(days=DERIVED_RETENTION_DAYS)
    quote_cutoff = now - timedelta(days=QUOTE_RETENTION_DAYS)
    article_cutoff = now - timedelta(days=ARTICLE_RETENTION_DAYS)
    article_text_cutoff = now - timedelta(days=ARTICLE_TEXT_COMPACT_DAYS)
    compact_cutoff = now - timedelta(days=DRIVER_COMPACT_DAYS)

    _log.info("retention_job: starting")

    n_ohlcv = n_derived = n_quotes = n_signals = n_articles = n_compacted = 0
    n_text_stripped = 0
    try:
        n_ohlcv = await purge_signals_before(ohlcv_cutoff, OHLCV_SIGNAL_TYPES)
    except Exception as exc:
        _log.warning("retention_job: OHLCV purge failed: %s", exc, exc_info=True)

    try:
        n_derived = await purge_signals_before(
            derived_cutoff,
            DERIVED_INTRADAY_SIGNAL_TYPES,
        )
    except Exception as exc:
        _log.warning("retention_job: derived-intraday purge failed: %s", exc, exc_info=True)

    try:
        n_quotes = await purge_signals_before(quote_cutoff, QUOTE_SIGNAL_TYPES)
    except Exception as exc:
        _log.warning("retention_job: quote purge failed: %s", exc, exc_info=True)

    try:
        n_signals = await purge_signals_before(
            signal_cutoff,
            OHLCV_SIGNAL_TYPES
            + DERIVED_INTRADAY_SIGNAL_TYPES
            + QUOTE_SIGNAL_TYPES
            + RESEARCH_RETAIN_SIGNAL_TYPES,
            exclude=True,
        )
    except Exception as exc:
        _log.warning("retention_job: catch-all purge failed: %s", exc, exc_info=True)

    try:
        n_articles = await purge_articles_before(article_cutoff)
    except Exception as exc:
        _log.warning("retention_job: articles purge failed: %s", exc, exc_info=True)

    try:
        n_text_stripped = await strip_article_text_before(article_text_cutoff)
    except Exception as exc:
        _log.warning("retention_job: article text strip failed: %s", exc, exc_info=True)

    try:
        n_compacted = await compact_drivers_before(compact_cutoff)
    except Exception as exc:
        _log.warning("retention_job: driver compaction failed: %s", exc, exc_info=True)

    # price_snapshots is intentionally never purged (write-only research data
    # for the paper). Log its estimated size each run so the deliberate
    # unbounded growth stays observable — nothing is deleted here.
    ps_rows = 0
    try:
        ps_rows = await estimate_price_snapshot_rows()
    except Exception as exc:
        _log.debug("retention_job: price_snapshots size probe failed: %s", exc)

    await _record_run("retention")

    elapsed = time.monotonic() - t_start
    _log.info(
        "retention_job complete: ohlcv=%d (>%dd), derived=%d (>%dd), "
        "quotes=%d (>%dd), other_signals=%d (>%dd), articles=%d (>%dd), "
        "article_text_stripped=%d (>%dd), drivers_compacted=%d (>%dd); "
        "price_snapshots≈%d rows (retained) in %.1fs",
        n_ohlcv,
        OHLCV_RETENTION_DAYS,
        n_derived,
        DERIVED_RETENTION_DAYS,
        n_quotes,
        QUOTE_RETENTION_DAYS,
        n_signals,
        SIGNAL_RETENTION_DAYS,
        n_articles,
        ARTICLE_RETENTION_DAYS,
        n_text_stripped,
        ARTICLE_TEXT_COMPACT_DAYS,
        n_compacted,
        DRIVER_COMPACT_DAYS,
        ps_rows,
        elapsed,
    )


async def demo_key_cleanup_job() -> None:
    """Hourly: prune expired demo keys (the website's API-access page spec §4.4).

    Never touches standard keys — the DELETE requires key_type='demo',
    and standard keys have expires_at NULL. This pruning is what keeps
    api_keys bounded on the storage-constrained Postgres.
    """
    t_start = time.monotonic()
    n = 0
    try:
        n = await delete_expired_demo_keys()
    except Exception as exc:
        _log.warning("demo_key_cleanup_job failed: %s", exc, exc_info=True)
    await _record_run("demo_key_cleanup")
    _log.info(
        "demo_key_cleanup_job complete: %d expired demo keys deleted in %.1fs",
        n,
        time.monotonic() - t_start,
    )


# ---------------------------------------------------------------------------
# Job-level timeouts
# ---------------------------------------------------------------------------

# Hard ceiling per job run (seconds). With max_instances=1, a run that never
# returns blocks every later run of that job — narrative hung from 2026-08-10
# and market/scoring_tick from 2026-09-17 with no error logged. Each ceiling
# sits well above the job's normal runtime (noted alongside) and below the
# point where a stuck run would cost more than a cycle or two.
JOB_TIMEOUTS_S: dict[str, int] = {
    # Runtimes measured from production logs, 2026-12-03 to 12-06.
    "market": 600,  # 14-48 s, every 15 min
    "market_eod": 900,  # ~18 s
    "narrative": 3000,  # 22-26 min (Finnhub Sem(1) fetch ~21 min + dedup + FinBERT)
    "influencer": 10800,  # 66-71 min, every 6 h
    "macro_daily": 900,  # ~11 s
    "macro_intraday": 900,  # 16-41 s
    "short_volume": 1200,  # 5-12 s
    "options": 1800,  # ~44 s
    "scoring_tick": 1500,  # 17-37 s; per-ticker timeout bounds it too
    "retention": 3600,  # 88-95 s
    "demo_key_cleanup": 300,
}


def _with_timeout(job_id: str, fn):
    """Wrap a job coroutine so a run is cancelled after JOB_TIMEOUTS_S[job_id]."""
    timeout = JOB_TIMEOUTS_S[job_id]

    @functools.wraps(fn)
    async def _run() -> None:
        await _record_start(job_id)
        try:
            await asyncio.wait_for(fn(), timeout=timeout)
        except TimeoutError:
            _log.error(
                "%s job exceeded %ds timeout — cancelled so the next run can start",
                job_id,
                timeout,
            )

    return _run


# ---------------------------------------------------------------------------
# Scheduler instance
# ---------------------------------------------------------------------------

scheduler = AsyncIOScheduler(timezone="UTC")

scheduler.add_job(
    _with_timeout("market", market_job),
    # hour 13-20 covers both DST regimes: the EDT session opens at 13:30 UTC
    # (9:30 ET) and the EST session at 14:30 UTC. The EST close (21:00 UTC) is
    # captured by the ongoing runs + the 21:15 EOD job.
    trigger=CronTrigger(day_of_week="mon-fri", hour="13-20", minute="*/15"),
    id="market",
    name="Market data (15 min, DST-aware 13:30–21:00 UTC session)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=60,
)

scheduler.add_job(
    _with_timeout("market_eod", market_eod_job),
    trigger=CronTrigger(day_of_week="mon-fri", hour=21, minute=15),
    id="market_eod",
    name="Market EOD snapshot (21:15 UTC weekdays)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=300,
)

scheduler.add_job(
    _with_timeout("narrative", narrative_job),
    # Wall-clock anchored (like influencer/demo_key_cleanup): an
    # IntervalTrigger restarts its 30-min countdown on every deploy, and a
    # ~20-min run kept getting killed by back-to-back deploys (2026-10-03,
    # /health/pipeline went stale). :05/:35 lets a run finish just before the
    # :30/:00 scoring ticks.
    trigger=CronTrigger(minute="5,35"),
    id="narrative",
    name="Narrative sentiment (30 min at :05/:35)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=120,
)

scheduler.add_job(
    _with_timeout("influencer", influencer_job),
    trigger=CronTrigger(hour="0,6,12,18", minute=20),
    id="influencer",
    name="Influencer activity (every 6 h at :20)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=300,
)

scheduler.add_job(
    _with_timeout("macro_daily", macro_daily_job),
    trigger=CronTrigger(hour=2, minute=0),
    id="macro_daily",
    name="Macro daily (FRED Treasury, 02:00 UTC)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=600,
)

scheduler.add_job(
    _with_timeout("macro_intraday", macro_intraday_job),
    # hour 13-20: cover the EDT session open (13:30 UTC) as well as EST.
    trigger=CronTrigger(day_of_week="mon-fri", hour="13-20", minute=0),
    id="macro_intraday",
    name="Macro intraday (VIX + ETFs, hourly weekdays 13:00–20:00 UTC)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=300,
)

scheduler.add_job(
    _with_timeout("short_volume", short_volume_job),
    trigger=CronTrigger(day_of_week="mon-fri", hour=21, minute=30),
    id="short_volume",
    name="FINRA short volume (21:30 UTC weekdays)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=600,
)

scheduler.add_job(
    _with_timeout("options", options_job),
    trigger=CronTrigger(day_of_week="mon-fri", hour=21, minute=20),
    id="options",
    name="Options snapshots (21:20 UTC weekdays, research-only)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=600,
)

scheduler.add_job(
    _with_timeout("scoring_tick", scoring_tick_job),
    trigger=OrTrigger(
        [
            # Base cadence: every 30 minutes around the clock (:00 and :30).
            CronTrigger(minute="0,30"),
            # Market-hours fills: add :15 and :45 marks weekdays 13:00–20:45 UTC so
            # the effective cadence is 15 min throughout the session in BOTH DST
            # regimes (EDT session 13:30–20:00, EST session 14:30–21:00 UTC).
            CronTrigger(day_of_week="mon-fri", hour="13-20", minute="15,45"),
        ]
    ),
    id="scoring_tick",
    name="Global scoring tick (15 min market hours, 30 min off-hours)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=120,
)

scheduler.add_job(
    _with_timeout("retention", retention_job),
    trigger=CronTrigger(hour=3, minute=30),
    id="retention",
    name="Data retention (daily 03:30 UTC)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=600,
)

scheduler.add_job(
    _with_timeout("demo_key_cleanup", demo_key_cleanup_job),
    # CronTrigger, not IntervalTrigger: low-frequency jobs must be
    # wall-clock anchored (see tests/test_scheduler_triggers.py). :50
    # avoids every existing job slot.
    trigger=CronTrigger(minute=50),
    id="demo_key_cleanup",
    name="Demo key cleanup (hourly at :50)",
    max_instances=1,
    coalesce=True,
    misfire_grace_time=600,
)
