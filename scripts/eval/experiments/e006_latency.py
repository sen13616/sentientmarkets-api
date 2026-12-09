"""E006 — latency re-audit (measurement only; see §E006 of docs/research/EXPERIMENTS.md).

    python3 -m scripts.eval.experiments.e006_latency

Publication→ingestion latency (created_at − published_at) on raw_articles, per
source, with E002's definitions: live rows only (ingest_run IS NULL), created_at
in [2026-10-06, 2026-12-09), outage-recovery cohort excluded (published_at <
2026-10-03), fresh-at-fetch = latency <= 6 h. Read-only. Prints the operative
numbers, applies the pre-registered decision rule, and writes
exports/eval/E006/summary.json.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(override=False)

from db.connection import close_pool, get_pool  # noqa: E402

OUT = Path("exports/eval/E006")
WINDOW = ("2026-10-06", "2026-12-09")  # created_at, [start, end)
OUTAGE_CUTOFF = "2026-10-03"  # published_at before this = outage-recovery cohort
FRESH_MIN = 360.0  # 6 h
E002 = {"alpha_vantage": {"all": 243.6, "fresh": 96.1}, "finnhub": {"all": 141.0}}

# One CTE, reused by every query: the pre-registered population.
BASE = """
WITH a AS (
    SELECT source,
           date_trunc('month', created_at)::date AS month,
           EXTRACT(EPOCH FROM (created_at - published_at)) / 60.0 AS lat_min
      FROM raw_articles
     WHERE ingest_run IS NULL
       AND created_at >= $1::text::timestamptz AND created_at < $2::text::timestamptz
       AND published_at >= $3::text::timestamptz
)
"""

STATS = """
       count(*)                                                        AS n,
       count(*) FILTER (WHERE lat_min < 0)                              AS n_negative,
       count(*) FILTER (WHERE lat_min <= $4::float8)                            AS n_fresh,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY lat_min)             AS p50_all,
       percentile_cont(0.9) WITHIN GROUP (ORDER BY lat_min)             AS p90_all,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY lat_min)
           FILTER (WHERE lat_min <= $4::float8)                                 AS p50_fresh,
       percentile_cont(0.9) WITHIN GROUP (ORDER BY lat_min)
           FILTER (WHERE lat_min <= $4::float8)                                 AS p90_fresh
"""


def decide(fh_all: float, av_fresh: float) -> str:
    """The §E006 decision rule, on minutes."""
    hi, lo = 240.0, 120.0
    if fh_all > hi or av_fresh > hi:
        return "RECOMMEND heavy latency builds (owner go-decision required)"
    if fh_all <= lo and av_fresh <= lo:
        return "DROP the fast-poll build; keep cheap fixes only"
    return "MIDDLE BAND: defer heavy builds; close the item with no scheduled re-audit"


def _row(r) -> dict:
    d = dict(r)
    for k, v in d.items():
        if isinstance(v, float):
            d[k] = round(v, 1)
    if d.get("n"):
        d["old_at_fetch_share"] = round(1 - d["n_fresh"] / d["n"], 4)
    return d


async def _run() -> int:
    args = (WINDOW[0], WINDOW[1], OUTAGE_CUTOFF, FRESH_MIN)
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute("SET statement_timeout = '300s'")
        by_source = [
            _row(r)
            for r in await conn.fetch(
                BASE + f"SELECT source, {STATS} FROM a GROUP BY source ORDER BY source", *args
            )
        ]
        by_month = [
            _row(r)
            for r in await conn.fetch(
                BASE + f"SELECT source, month, {STATS} FROM a GROUP BY source, month "
                "ORDER BY source, month",
                *args,
            )
        ]
        excluded = await conn.fetchval(
            """SELECT count(*) FROM raw_articles
                WHERE ingest_run IS NULL
                  AND created_at >= $1::text::timestamptz AND created_at < $2::text::timestamptz
                  AND published_at < $3::text::timestamptz""",
            WINDOW[0],
            WINDOW[1],
            OUTAGE_CUTOFF,
        )

    src = {r["source"]: r for r in by_source}
    fh, av = src.get("finnhub"), src.get("alpha_vantage")
    if not fh or not av or fh["p50_all"] is None or av["p50_fresh"] is None:
        print("missing a source or an operative number; no verdict", file=sys.stderr)
        return 1
    verdict = decide(fh["p50_all"], av["p50_fresh"])
    summary = {
        "window_created_at": WINDOW,
        "outage_cohort_excluded_rows": excluded,
        "operative": {
            "finnhub_all_p50_min": fh["p50_all"],
            "alpha_vantage_fresh_p50_min": av["p50_fresh"],
        },
        "verdict": verdict,
        "by_source": by_source,
        "by_month": by_month,
        "e002_reference_min": E002,
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))

    print(f"window created_at {WINDOW[0]} -> {WINDOW[1]} (outage cohort excluded: {excluded})")
    for r in by_source:
        print(
            f"  {r['source']:14} n={r['n']:>7}  p50 all {r['p50_all']:>7.1f} min  "
            f"p90 all {r['p90_all']:>7.1f}  p50 fresh {r['p50_fresh']:>6.1f}  "
            f"old-at-fetch {r['old_at_fetch_share']:.1%}  negative {r['n_negative']}"
        )
    print("by month (p50 all / p50 fresh, min):")
    for r in by_month:
        print(
            f"  {r['source']:14} {r['month']}  {r['p50_all']:>7.1f} / {r['p50_fresh']:>6.1f}  n={r['n']}"
        )
    print(
        f"\nOPERATIVE: Finnhub all-articles p50 = {fh['p50_all']:.1f} min "
        f"({fh['p50_all'] / 60:.2f} h); AV fresh-at-fetch p50 = {av['p50_fresh']:.1f} min "
        f"({av['p50_fresh'] / 60:.2f} h)"
    )
    print(f"VERDICT: {verdict}")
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
