# Roadmap

The single list of open work. Details live in the linked documents; this file says what is
open, why, and where to look. Update it in the same commit that opens or closes an item.

Last reviewed: 2026-12-05

## Ops

| Item | Due | Notes |
|---|---|---|
| Point `DATABASE_URL` / `REDIS_URL` at Railway reference variables | — | Production uses literal strings (Postgres via the public TCP proxy). Forks and new environments inherit them and connect to the production DB. Switching to `${{Postgres.DATABASE_URL}}` / `${{Redis.REDIS_URL}}` also moves DB traffic onto the private network |
| Watch the macro layer | next re-baseline | 2026-12-01 re-baseline: macro mean swung 57.5 → 43.8 after the October fixes. Likely regime, but confirm (`docs/research/EXPERIMENTS.md`, release-gate re-baselines) |

## Research

Each item needs its own pre-registration in `docs/research/EXPERIMENTS.md` before any run.

| Item | Earliest | Notes |
|---|---|---|
| Latency re-audit (E002 follow-up) | overdue (was ~late Aug 2026) | E002 verdict was "middle band, defer heavy builds, re-audit after ≥30 clean days" |
| `short_vol_z` re-examination | overdue (was ~Oct 2026) | Rejected on 28 days of FINRA history; right sign at every horizon. New experiment ID |
| Adaptive EMA (E005) | when picked up | Dominated the 2h EMA on paper in E004's exploratory arm |
| Rank/winsorized `insider_net_z` | decide | Base feature failed the holdout (2026-12-03). Decide whether the heavy-tail fix is still worth an ID |
| Options-flow evaluation | ready to pre-register | `options_job` has collected daily chain snapshots since 2026-07-22 |

## Docs

| Item | Notes |
|---|---|
| METHODOLOGY §16.4 latency figures | Still quotes 8.4 h (AV) / 2.7 h (Finnhub); E002 showed both are wrong (steady state ~4.1 h / ~2.4 h) |
| Paper text: EDGAR 8-K source removed | Noted in `docs/REPRODUCIBILITY.md`; reconcile in the next paper-edit cycle |
| `scripts/tools/db_viewer.py` short-volume threshold | TODO in code: confirm the threshold |

## Parked (Future Additions)

SEC EDGAR 8-K narrative source · ApeWisdom retail sentiment · role-based author weighting
(`w_author`, scaffold in `pipeline/features/normalize.py`).

## Done recently

- 2026-12-05 — Railway builder moved from Nixpacks to Railpack (Python pinned to 3.12)
- 2026-12-03 — E003 holdout Run 1: `insider_net_z_lag2` failed (h3 IC −0.0192, t −1.14); rejected
- 2026-12-01 — Release-gate re-baseline passed; Railway config moved to IaC
