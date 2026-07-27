# Strategy V2 preregistration — ORB ATR exit candidate

Registration date: 2026-07-27  
Strategy ID: `ORB_ATR_EXIT_V2_CANDIDATE`  
Evaluation arm: `ORB_ATR_EXIT_V2_RESEARCH_ARM`  
Execution authority: `RESEARCH_ONLY_NO_ORDER_AUTHORITY`  
Edge status: `NO_EDGE_CLAIM`  
Evidence status: `NO_RESULT_EXISTS_YET`

## Registration statement

This document freezes one deterministic research hypothesis before evaluation. The candidate is
not eligible for runtime selection, paper orders, promotion, or live-money execution. Synthetic
fixtures may establish mechanics only. They cannot establish provider validity, paper readiness,
or any economic result.

The first research run must calculate the SHA-256 of the exact bytes of this document and append
that hash, the exact strategy-config hash, immutable fixture hashes, fold windows, and declared
cost scenarios to the append-only trial ledger before any replay or metric is computed. Changing
this document or any parameter below creates a separately registered candidate and cannot reuse
this registration.

## Fixed hypothesis and single change

Conditional hypothesis: retaining the frozen V1 causal opening-range entry while replacing its
fixed 40/80 bps exit distances with fixed 1.0/2.0 ATR distances may warrant real out-of-sample
study after all quantity, integrity, cost, uncertainty, and concentration requirements are met.

The only changed economic dimension is `exit_distance_policy`. Entry selection, causal timing,
universe, quote gates, context gates, notional, maximum hold, and one-opportunity rule remain
identical to the frozen V1 research contract. This is a distinct strategy ID and module; it does
not alter or replace V1.

## Exact frozen parameters

| Parameter | Frozen value |
|---|---:|
| Universe | `SPY`, `QQQ`, `IWM`, `DIA` |
| Historical/replay feed | IEX only |
| Direction | long only |
| Session | official regular session only |
| Opening range | 30 contiguous one-minute intervals from official open |
| Breakout buffer | 2 bps above opening-range high |
| Signal anchor | first fully closed post-range bar passing every price/context gate |
| Signal eligibility | half-open five-minute interval `[anchor close, expiry)` |
| Relative-volume gate | at least 1.25; causal rolling-five implementation |
| Regime gate | `RISK_ON`; five-bar lookback; 5 bps trend threshold |
| Quote maximum age | 5 seconds |
| Maximum spread | 20 bps |
| ATR definition | arithmetic mean of 14 true ranges |
| ATR lineage | anchor bar plus the preceding 14 contiguous closed one-minute bars |
| True range | `max(high-low, abs(high-prior_close), abs(low-prior_close))` |
| Stop distance | 1.0 ATR below the decision quote ask |
| Target distance | 2.0 ATR above the decision quote ask |
| Maximum hold | 60 minutes, capped at official close |
| Reference notional | $100 |
| Candidate limit | at most one per symbol/session |
| Missing/invalid input | explicit `NO_TRADE` |

The anchor is immutable. Later bars cannot replace it, refresh its entry features or ATR, or
restart expiry. A later causally available decision-grade quote may complete the same opportunity
before exact expiry. Missing ATR history, a nonpositive computed stop, stale or wide quotes,
late delivery, gaps, mixed feeds, or unavailable context all produce explicit `NO_TRADE`.

No parameter grid is declared for this candidate. Diagnostic `-10%` and `+10%` sensitivity runs
required by `strategy-edge-gates-v1` may assess robustness only; they cannot select a replacement
center value or acquire execution authority.

## Cost scenarios

The qualifying evaluation uses the registered `research_conservative_equity_v1` observed
adverse-side spread model. The three required economic scenarios are:

| Scenario | Slippage per side | Round-trip fees | Modeled fill fraction | Latency |
|---|---:|---:|---:|---:|
| base | 1 bps | 0.15 bps | 0.95 | 1 event / 250 ms floor |
| stressed | 3 bps | 0.20 bps | 0.80 | 2 events / 1000 ms floor |
| severe | 5 bps | 0.30 bps | 0.60 | 3 events / 2500 ms floor |

The standard evaluation bundle also retains the preregistered optimistic diagnostic cell. An
optimistic-only favorable value cannot satisfy any V2 advancement clause. Fill, reject,
cancellation, spread, fee, latency, and partial-fill assumptions cannot be relaxed after result
access.

## Chronological evaluation plan

1. Freeze and content-address the source-availability inventory before outcome inspection.
2. Sort unique official sessions chronologically without inspecting returns.
3. Assign the first 60% to development, the next 20% to validation, and seal the final 20% as the
   untouched chronological test block.
4. Within validation, use at least three disjoint chronological anchored-expanding walk-forward
   OOS folds. Apply a 30-minute purge and 30-minute embargo at every boundary. OOS session reuse
   is forbidden.
5. Preserve every symbol/session denominator, including `NO_TRADE`, ineligible, closure, and typed
   data-failure rows.
6. Evaluate the V2 arm beside `NO_TRADE`, `BUY_HOLD_SESSION`,
   `PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1`, `CONTEXT_GATED_ORB_FROZEN_V1`,
   `SIMPLE_RANGE_MEAN_REVERSION`, and the complete frozen random-seed distribution.
7. Evaluate base, stressed, and severe costs using the standard evaluation-bundle schemas.
8. Use day-block bootstrap uncertainty with the frozen seed policy and retain fold, symbol, month,
   weekday, and preregistered regime slices.
9. Keep the final untouched block outside walk-forward folds and unavailable to candidate changes.

## Advancement-criteria mapping

All clauses in `docs/ADVANCEMENT_CRITERIA.md` remain conjunctive; missing evidence is
`INSUFFICIENT_EVIDENCE`, not a favorable result.

### Gate 0 — framework admission

- The exact strategy ID, implementation/config hashes, this preregistration hash, feature
  lineage, source journal, cost policy, split manifest, random seeds, baselines, and metric
  formulas must be content-addressed before qualifying outcome access.
- Historical replay and any future read-only shadow implementation must reproduce exact
  strategy/config/opportunity identity. The V2 candidate remains absent from executor and
  session-engine import graphs.
- Every input must have point-in-time lineage or an explicit `NO_TRADE` rule.
- Broker clients, order intents, client order IDs, submissions, cancellations, replacements,
  and position mutations must all remain zero.

### Gate 1 — historical out-of-sample validation

- Clauses 1-6: at least 60 unique OOS official sessions across at least three folds, at least 20
  untouched sessions, at least 120 symbol/session denominators across at least three universe
  symbols, at least 30 closed counterfactual trades in each required cost scenario, complete
  denominator retention, and zero causal/lineage/feed/duplicate/paper-label violations.
- Clauses 7-13: strictly positive base/stressed/severe net expectancy; stressed day-block and
  paired-parent lower bounds above zero after the declared adjustment; required random and
  deterministic baseline comparisons; profit factor at least 1.20/1.10/>1.00 for
  base/stressed/severe; and both drawdown constraints.
- Clauses 14-20: interval-reported win and false-positive rates; the exact session/symbol
  concentration limits; positive value after removing the best session; required slice reporting;
  positive fixed latency sensitivities; the complete preregistered diagnostic sensitivity set;
  and zero post-hoc changes.

### Gates 2-4

No Gate 2-4 claim can exist unless Gate 1 remains machine-verified against its original immutable
artifacts. Any future Gate 2 work is read-only shadow evidence with zero order authority. This V2
registration does not authorize Gate 3 paper-canary eligibility, activation, or any Gate 4
paper-canary interpretation.

## Real-data prerequisites

Before the first real OOS result can be interpreted, the operator must provide:

- a content-addressed source-availability inventory and capture manifest for at least 80 unique
  official sessions after purge/embargo (at least 60 walk-forward OOS plus at least 20 untouched);
- at least 120 complete OOS symbol/session denominator cells across at least three of the four
  frozen symbols;
- enough immutable mature market outcomes to retain at least 30 closed counterfactual V2 trades
  under each of base, stressed, and severe costs;
- complete IEX-only raw-adjustment bar and full-session quote lineage, corporate-action and
  point-in-time universe evidence, official-calendar/early-close facts, and zero unresolved gaps,
  mixed feeds, duplicates, or corrections;
- a preregistration-bound population manifest, chronological split manifest, sealed-test access
  record, lifetime trial ledger, criteria hash, cost-policy hash, evaluator implementation hash,
  and exact candidate config hash.

Historical reconstruction must remain labeled `HISTORICAL_RECONSTRUCTION_ONLY`; it cannot be
relabeled as observed availability. Paper fills cannot be used as strategy labels.

## Current result and authority

No synthetic or real evaluation result exists at registration time. Current status is
`NO_RESULT_EXISTS_YET`, `NO_EDGE_CLAIM`, and `RESEARCH_ONLY_NO_ORDER_AUTHORITY`. The fail-closed
fallback is `NO_TRADE`.
