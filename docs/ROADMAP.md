# Roadmap

The single list of open work. Details live in the linked documents; this file says what is
open, why, and where to look. Update it in the same commit that opens or closes an item.

Last reviewed: 2026-12-09

## Ops

| Item | Due | Notes |
|---|---|---|
| Alpha Vantage news volume drop | now | Since 2026-12-01 AV inserts ~800 live articles/day (was ~3,000–4,000) covering ~350 tickers (was ~500); Finnhub unchanged; narrative logs show 0 rate-limit / 0 net-error skips, so the cause is silent. Found in E006 |
| Move `short_volume_job` to a DST-safe time | after 2027-02-17 (E007 holdout ends) | Fixed 21:30 UTC runs before FINRA publishes on EST (since 2026-11-01), so it falls back to the previous day's file: `short_vol_z` is a day stale. Research-only. Do not change before the E007 holdout ends. Also check `market_eod` (21:15) and `options` (21:20) for the same exposure |
| Watch the macro layer | next re-baseline | 2026-12-01 re-baseline: macro mean swung 57.5 → 43.8 after the October fixes. Likely regime, but confirm (`docs/research/EXPERIMENTS.md`, release-gate re-baselines) |

## Research

Each item needs its own pre-registration in `docs/research/EXPERIMENTS.md` before any run.

| Item | Earliest | Notes |
|---|---|---|
| `short_vol_z` re-examination (E007) | pre-registered 2026-12-09; forward holdout evaluated ≥ 2027-02-17 | Develops on 07-03 → 12-01 served rows; holdout 2026-12-09 → 2027-02-05 (HOLDOUT.md) |
| Adaptive EMA (E005) | when picked up | Dominated the 2h EMA on paper in E004's exploratory arm |
| Rank/winsorized `insider_net_z` | decide | Base feature failed the holdout (2026-12-03). Decide whether the heavy-tail fix is still worth an ID |
| Options-flow evaluation | ready to pre-register | `options_job` has collected daily chain snapshots since 2026-07-22 |

## Docs

| Item | Notes |
|---|---|
| Paper text: EDGAR 8-K source removed | Noted in `docs/REPRODUCIBILITY.md`; reconcile in the next paper-edit cycle |
| `scripts/tools/db_viewer.py` short-volume threshold | TODO in code: confirm the threshold |

## Parked (Future Additions)

SEC EDGAR 8-K narrative source · ApeWisdom retail sentiment · role-based author weighting
(`w_author`, scaffold in `pipeline/features/normalize.py`).

## Done recently

- 2026-12-09 — E006 latency re-audit: middle band (Finnhub 2.24 h, AV fresh 1.42 h); heavy latency builds deferred, item closed
- 2026-12-06 — Influencer timeout raised to 3 h; METHODOLOGY §16.4 latency figures corrected; deploy watch paths (docs-only pushes no longer redeploy)
- 2026-12-06 — `DATABASE_URL` / `REDIS_URL` switched to Railway reference variables (private network; forks no longer reach the production DB)
- 2026-12-05 — Railway builder moved from Nixpacks to Railpack (Python pinned to 3.12)
- 2026-12-03 — E003 holdout Run 1: `insider_net_z_lag2` failed (h3 IC −0.0192, t −1.14); rejected
- 2026-12-01 — Release-gate re-baseline passed; Railway config moved to IaC
