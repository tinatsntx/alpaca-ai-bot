# PHASE 5 — Strategy research lane V2

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout. The honesty rules bind
hardest here: nothing in this phase is an edge claim, and `NO_EDGE_CLAIM` must survive verbatim.

## Objective

Stand up a second, preregistered, research-only strategy candidate lane so the project can begin
accumulating comparable evidence for a successor strategy — without touching the frozen V1
strategy, the session engine's selection, or any authority boundary. The deliverable is a
registered candidate + preregistration + a walk-forward research harness proven on synthetic
fixtures, with data prerequisites documented honestly.

## Context

- `alpaca_bot/strategy.py` is FROZEN_V1 (read-only): `OpeningRangeConfig.__post_init__`
  (`:298-322`) structurally rejects any parameter deviation. A different strategy REQUIRES a new
  registered strategy ID and module. Study `OpeningRangeMomentumStrategy` (`:421-586`, `:588`)
  and the registered price-only control parent `PriceOnlyOpeningRangeStrategy` (`:796`) for the
  interface contract (bar/quote inputs, immutable anchor, explicit failure reasons, NO_TRADE
  fallback).
- Preregistration requirements: `docs/ADVANCEMENT_CRITERIA.md` (`strategy-edge-gates-v1` —
  Gate 0/1/2: ≥60 OOS sessions across ≥3 walk-forward folds, ≥120 symbol/session denominators,
  ≥30 closed trades per cost scenario, positive expectancy under base/stressed/severe costs,
  bootstrap lower bounds > 0, PF ≥1.20/1.10/1.00, concentration limits). Also
  `docs/RESEARCH_PROTOCOL.md` and `docs/STRATEGY_SPECIFICATION.md` (frozen; the pattern to
  imitate for a V2 spec, not a file to edit).
- Research machinery (existing, reuse — do not fork): `alpaca_bot/strategy_edge.py` (pure edge
  schemas/metrics/preregistration verification), `alpaca_bot/strategy_evaluation.py`
  (broker-free comparable research arms), `alpaca_bot/evaluation_bundle.py` /
  `evaluation_runner.py` (multi-baseline, base/stressed/severe costs, fixed-seed trials),
  `alpaca_bot/research.py` / `automated_research.py` (append-every-trial-before-results ledger
  discipline), `alpaca_bot/learning.py` (leakage-safe labeling).
- Authority boundaries: the session engine (`production_session_engine.py`, pinned) selects only
  the frozen V1 via `FrozenV1CandidateAuthority` (`alpaca_bot/autonomous_canary.py:265-462`,
  which requires the exact `OpeningRangeMomentumStrategy` class). Nothing you build may be
  selectable by the session engine or receive any order authority.
- Repo-wide invariant: `NO_EDGE_CLAIM` (`alpaca_bot/automated_research.py:97` and ~15 assertion
  sites). Your new lane must assert it too.

## Tasks (in order)

1. **Choose and specify the V2 candidate.** A single, deterministic, causally-computable
   variant hypothesis — recommended: an opening-range breakout with volatility-scaled stops
   (ATR-based stop/target distances instead of V1's fixed 40/80 bps) on the same frozen
   universe, because it shares V1's causal feature set (comparable) while testing a distinct
   hypothesis (volatility-adaptive exits). If you select differently, justify in the prereg.
   All parameters FIXED before any evaluation — no tunable grid beyond what the prereg declares.
2. **Preregistration doc** `docs/preregistrations/STRATEGY_V2_PREREG_2026-07-27.md` (new dir):
   hypothesis, exact frozen parameters, universe, cost scenarios (reuse V1's severe-cost
   assumptions: 5 bps/side slippage, 0.30 bps round-trip fees, 0.60 modeled fill fraction),
   evaluation plan mapped clause-by-clause to `docs/ADVANCEMENT_CRITERIA.md` gates, data
   prerequisites (how many real captured sessions are needed before any OOS claim), and the
   statement that no result exists yet. Content-addressed: include the doc's own SHA-256
   registration in the trial ledger on first research run.
3. **`alpaca_bot/strategy_v2_candidate.py`** (new): implements the candidate against the same
   interface contract as V1 (same input records, immutable anchor discipline, explicit failure
   reasons, at most one candidate per symbol/session, NO_TRADE fallback). Module-level
   constants: `STRATEGY_ID = "ORB_ATR_EXIT_V2_CANDIDATE"` (or matching your choice),
   `EXECUTION_AUTHORITY = "RESEARCH_ONLY_NO_ORDER_AUTHORITY"`, `EDGE_CLAIM = "NO_EDGE_CLAIM"`.
   It must be structurally non-selectable: never registered with `FrozenV1CandidateAuthority`,
   never importable by the session engine path (verify no pinned/session module imports it).
4. **Walk-forward research harness integration**: wire the candidate as a research arm through
   the existing `strategy_evaluation.py` / `evaluation_runner.py` machinery (a new arm
   alongside the existing control parents — additive registration only). Purged chronological
   walk-forward folds per the prereg; every trial appended to the ledger BEFORE results; all
   three declared cost scenarios evaluated; results land in the standard evaluation-bundle
   format.
5. **Static protection**: if `alpaca_bot/static_guard.py`'s pattern supports it cleanly, add a
   guard that any module named `*_candidate.py` must declare
   `EXECUTION_AUTHORITY = "RESEARCH_ONLY_NO_ORDER_AUTHORITY"` and must not be imported by
   executor/session modules. If not cleanly supportable, add an equivalent unit test instead.
6. **Tests** (`tests/test_strategy_v2_candidate.py` + harness test): candidate determinism
   (same synthetic session → same decision, twice); anchor immutability; explicit NO_TRADE on
   missing/stale/late data; one-candidate-per-symbol/session; the harness runs a full synthetic
   walk-forward producing a ledger + bundle whose every result is labeled synthetic; and a
   structural test asserting the candidate module is absent from the import graph of
   `autonomous_session.py` / `autonomous_canary.py` / the pinned session modules.
7. **Honesty audit**: grep your own diff for edge-implying language ("profitable", "edge",
   "alpha", "outperforms") — results language must be conditional and synthetic-labeled.
   `NO_EDGE_CLAIM` unchanged everywhere.

## Phase do-not-touch additions

- `alpaca_bot/strategy.py`, `docs/STRATEGY_SPECIFICATION.md`, `docs/ADVANCEMENT_CRITERIA.md`
  (may only be made stricter — and you are not doing that either), `autonomous_canary.py`'s
  authority class, all pinned files.
- No new dependencies (ATR etc. must be stdlib/pure-Python causal computation, mirroring the
  existing causal-feature code style in the research modules).

## Verification gates

All universal gates + coverage gate, plus the new tests individually, plus the structural
non-selectability test, plus:

```powershell
python -m alpaca_bot.static_guard
```

still passes with any new guard active.

## Definition of done

Registered V2 candidate module + prereg doc + walk-forward harness arm, all synthetic-proven,
structurally unable to trade, with data prerequisites for real research spelled out as operator
follow-ups.

## Out of scope

Any real-data research run; any promotion/eligibility claim; touching V1 or its authority; meta
/adaptive layer changes.

## Report

`docs/codex/reports/PHASE_5_REPORT.md` per MASTER_BRIEF §8, including the chosen hypothesis
rationale and the exact data prerequisites before first real research.
