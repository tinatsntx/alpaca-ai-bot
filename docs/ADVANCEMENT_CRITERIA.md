# Predeclared strategy advancement criteria

Criteria ID: `strategy-edge-gates-v1`  
Declaration status: `HUMAN_PRE_REGISTERED`  
Deterministic execution policy: `ORB_30M_EXPIRY_5M_V1` (registered, not active)  
Adaptive-model authority: `SHADOW_ONLY`  
Fixed machine-gate progression: `ENABLED`  
One-time credential/bootstrap enablement: `REQUIRED`  
Live-money execution: `FORBIDDEN`

These criteria are `HUMAN_PRE_REGISTERED`; they must be content-hashed and referenced by the capture/split manifest before any qualifying outcome is inspected. Fixed machine gates may advance status automatically when every immutable clause passes. After registration, a threshold may be made stricter but not weaker for the same candidate/dataset. Any other change creates `strategy-edge-gates-v2`, invalidates advancement under V1, and requires a separately registered trial plus a new untouched test block.

No gate is satisfied by the historical Grok/NVDA trade, the successful broker-plumbing run, paper P&L, synthetic fixtures, or win rate alone. Missing evidence is failure to advance, not evidence of failure or success of the economic hypothesis.

## Gate 0 — specification and framework admission

Historical research cannot begin until every item passes:

- **Completed for the research specification:** human preregistration freezes a 30-minute official-session opening range and five-minute half-open signal interval. The final content-addressed manifest must bind the exact conforming strategy/config implementation before qualifying evidence.
- Historical, replay, live-shadow, and intended future paper strategy paths use the same strategy ID/version/config and feature implementation. `PRICE_ONLY_ORB` remains a separately identified baseline.
- Model ID and strategy ID are separate and truthful; the context-gated candidate cannot be labeled `PRICE_ONLY_CONTROL_V1`.
- Every required input in `STRATEGY_SPECIFICATION.md` has a point-in-time source or an explicit fail-closed `NO_TRADE` rule.
- All five baselines are implemented and deterministic.
- All four fixed execution scenarios and an effective-dated fee policy are frozen.
- The complete symbol/session capture manifest, chronological splits, random seed set, sensitivity grid, metric formulas, and this criteria hash are published before outcomes.
- The evaluation schema validator and required tests pass.
- The validated broker executor baseline remains untouched unless a separately reproducible infrastructure defect exists.
- During replay/shadow, adaptive-model authority is `SHADOW_ONLY`, broker writes are disabled, and live-money execution remains impossible. The registered deterministic policy is not active merely because Gate 0 passes.

Current result: `FAIL / NOT READY`. This is a pre-research integration failure, not a strategy-performance result.

## Primary statistical unit and analysis

- Primary independent unit: official session date (day block).
- Secondary unit: one symbol/session opportunity; at most one primary opportunity per strategy/symbol/session.
- Primary outcome: all-opportunity stressed net P&L divided by the fixed `$100` reference notional, including valid `NO_TRADE`, rejected, partial, and unfilled outcomes under their predeclared treatment.
- Primary comparison: paired day-level context-gated candidate minus `PRICE_ONLY_ORB` parent under stressed costs.
- Uncertainty: 10,000 day-block bootstrap resamples with one frozen seed set; report two-sided 95% intervals and the one-sided 95% lower bound used below.
- Multiple testing: Holm adjustment across the candidate's required baseline comparisons. Sensitivity perturbations are diagnostic and cannot be selected as a new candidate.

## Gate 1 — historical out-of-sample validation

Every clause is conjunctive.

### Evidence quantity and integrity

1. At least 60 unique OOS official sessions across at least three chronological anchored walk-forward folds after purge/embargo.
2. At least 20 unique sessions in the final untouched chronological test block.
3. At least 120 OOS symbol/session denominator opportunities spanning at least three of `SPY`, `QQQ`, `IWM`, and `DIA`.
4. At least 30 closed counterfactual candidate trades in each required cost scenario (`base`, `stressed`, `severe`).
5. Every preregistered denominator cell is present as candidate, `NO_TRADE`, point-in-time ineligible, official closure, or typed data failure. No unexplained exclusion is allowed.
6. Zero causal-timestamp, lineage, mixed-feed, duplicate-decision, unversioned-correction, paper-label, or sealed-test-access violations.

### Economic result

7. Net expectancy is strictly positive in `base`, `stressed`, and `severe` scenarios. Optimistic-only positivity fails.
8. The one-sided 95% day-block bootstrap lower bound for stressed all-opportunity expectancy is greater than zero after the declared multiple-testing adjustment.
9. The one-sided 95% lower bound for paired stressed daily incremental P&L versus `PRICE_ONLY_ORB` is greater than zero.
10. Candidate stressed performance exceeds the 95th percentile of the full 1,000-seed `RANDOM_MATCHED_HOLD` distribution. No seed may be selected or discarded.
11. Candidate is not dominated by `BUY_HOLD_SESSION` or `SIMPLE_RANGE_MEAN_REVERSION`: neither baseline may have both higher stressed net return and lower stressed maximum drawdown. `NO_TRADE` is beaten by clauses 7-8.
12. Profit factor is at least `1.20` in base, at least `1.10` in stressed, and strictly greater than `1.00` in severe. With no losing trades, profit factor is undefined and this clause fails for insufficient loss-side evidence.
13. Stressed maximum drawdown is no more than `5.0%` of one fixed-notional capital unit and no more than `1.25x` the parent drawdown. If parent drawdown is zero, candidate drawdown must also be zero or the paired utility review fails.

### Robustness and concentration

14. Win rate is reported with an interval but has no independent pass threshold.
15. False-positive rate is the fraction of scorable candidate signals with nonpositive stressed net return. Its upper 95% day-block bound must remain below the break-even loss rate implied by the observed average stressed win and loss; if that break-even rate is undefined, the gate fails.
16. No single session contributes more than `20%` of total positive stressed P&L; the top five sessions contribute no more than `60%`; no single symbol contributes more than `60%`. Net stressed P&L remains positive after removing the best session.
17. Results are reported by fold, symbol, month, day of week, and preregistered volatility/trend regime. Any slice with at least 15 candidate trades must have profit factor at least `0.80`; at least two independent regime slices must have positive stressed expectancy. Empty/small slices are reported, not treated as passes.
18. Latency sensitivity remains net-positive at the fixed two-event stressed and three-event severe delays. Fill/reject/partial assumptions are not relaxed to achieve this.
19. Parameter sensitivity changes one economic parameter at a time by `-10%` and `+10%` (time/bar parameters round outward to a whole minute; categorical regimes are not expanded). At least `80%` of valid perturbations and the median perturbation have positive stressed expectancy. These runs cannot replace the frozen center values.
20. Candidate has no post-hoc exclusion, parameter, feature, threshold, cost, holding-period, universe, or baseline change after validation/test access.

Historical pass status is `HISTORICAL_OOS_GATE_PASSED_MACHINE_VERIFIED`. It may advance the registered experiment into Gate 2 automatically, but it cannot activate paper execution and never authorizes live money.

## Gate 2 — live shadow validation

Gate 1 must remain valid under its original immutable artifacts. The fixed policy may start the qualifying shadow evidence clock after Gate 0 and Gate 1 are machine-verified. Read-only, nonqualifying shadow mechanics may run earlier when clearly labeled.

Every clause is conjunctive:

1. At least 20 consecutive planned regular sessions and at least 100 terminal eligible opportunity decisions, whichever takes longer. A provider outage breaks the clean-session streak but remains recorded.
2. At least three allowlisted symbols are represented unless a separately preregistered trial narrows the claim to one symbol; a one-symbol run cannot establish a general strategy-edge claim.
3. Every planned symbol/session has an immutable denominator row and every decision has exact source hashes, information cutoff, signal/confidence status, reason codes, risk decision, intended order, and later matured conservative outcome.
4. The bar/quote ingress observes the entire selected decision window and appends bars that close after startup. Zero unresolved gaps, out-of-order events, ambiguous corrections, or duplicate terminal opportunities are allowed.
5. Replaying each immutable observed journal with the same code/config produces exactly the same opportunity ID, candidate or `NO_TRADE`, reason codes, approved size, intended order, and exact-decimal economics. Required parity: `100%`.
6. At least `99.5%` of quote evaluations are within the five-second age limit, and `100%` of emitted candidates use a within-limit quote. Observed decision-processing latency p95 is at most `2 seconds` and p99 at most `5 seconds`.
7. At least `99%` of planned decision-window minutes are captured or explicitly marked unavailable. Silent missing intervals are zero.
8. Context-gated candidate shadow expectancy remains positive under base, stressed, and severe scoring; stressed paired daily incremental expectancy versus `PRICE_ONLY_ORB` remains positive. Historical thresholds are not recalibrated using shadow results.
9. No adequately populated live slice (at least 15 candidates) has profit factor below `0.80`; concentration limits from Gate 1 remain satisfied on combined shadow evidence where defined.
10. Three deliberate process interruption/restart drills recover without losing or duplicating an event, opportunity, outcome, or run manifest. Hash and exactly-once checks all pass.
11. Provider writes, broker/executor constructions, client order IDs, broker order IDs, dispatch proofs, and submitted orders are all exactly zero. `adaptive_model_authority` is exactly `SHADOW_ONLY` in every run, and deterministic execution policy activation is absent.
12. Zero credential disclosures, endpoint violations, schema/lineage violations, safety exceptions, or high-severity unresolved research defects.

Shadow pass status is `LIVE_SHADOW_GATE_PASSED_MACHINE_VERIFIED`. It may advance automatically to canary-eligibility evaluation, but it cannot prove that a canary or scheduler is active and cannot bypass one-time credential/bootstrap enablement or paper-only safety gates.

## Gate 3 — admission to strategy-driven paper canary

The following allow the registered product policy to mark a bounded paper canary eligible; they do not authorize live money:

1. Gates 0-2 are machine-verified and still valid with exact artifact hashes.
2. The immutable registered policy identifies the candidate artifact, one symbol, scheduled window, and paper profile without post-result selection.
3. `PAPER_EXECUTION_INFRASTRUCTURE: OPERATIONAL` remains true via the immutable validated executor baseline or a separately revalidated release if that baseline changed.
4. Exact Alpaca endpoint remains fixed paper-only; live route is absent/forbidden.
5. Dedicated enrolled paper account is active, flat, has no open orders or unresolved intents, and passes fresh preflight/reconciliation.
6. Paper canary limits are fixed by the V8 risk manifest: 0.10% effective-equity risk per trade, 2% per-position and total-gross caps, 0.10% total/cluster open-risk caps, a 0.25% hard daily-loss threshold, one position, 1.0x leverage maximum, long-only fractional ETF, regular hours, and no overnight. The `$25` maximum applies only to the separate broker-plumbing lifecycle.
7. The strategy, model, cost/decision journal, and intended-order path are pinned; paper fills remain operational diagnostics and are never alpha labels.
8. Owner-scoped exit, restart, and reconciliation tests pass; account-wide cancel/liquidation remains forbidden.
9. Any activation occurs off-hours under the required lease and records the one-time product bootstrap/credential enablement plus the exact machine-gate proof.

Any failure blocks deterministic-policy activation and keeps the adaptive model `SHADOW_ONLY`; opportunity-level failures remain explicit `NO_TRADE` decisions. Passing produces only `PAPER_CANARY_ELIGIBLE`. Canary and scheduler status remain `NOT_ACTIVE_NOT_EVIDENCED` until separate operational evidence proves activation.

## Gate 4 — paper-canary completion before bounded paper consideration

For completeness, later machine-gate consideration of a bounded paper policy requires:

- at least 10 clean, completed canary sessions;
- zero endpoint, ownership, duplicate, risk-limit, unresolved intent, reconciliation, restart, or cleanup violations;
- 100% owner-scoped exits and terminal local/broker agreement;
- Gates 1 and 2 still valid without changed thresholds;
- shadow-versus-paper execution divergence reported for spread, slippage, latency, partial fill, reject/cancel, and fractional quantity;
- paper P&L treated as diagnostic, never used to rescue failed edge evidence;
- the original one-time product bootstrap authority remains valid and its credential scope is unchanged.

Maximum bounded profile remains `$100`, one position, and three round trips/day. No evidence in this project authorizes live-money routing.

## Immediate fail/rollback conditions

At every stage, any of these makes the current result `BLOCKED`, prevents machine-gate advancement, and requires fail-closed opportunity decisions:

- non-paper endpoint or account uncertainty;
- strategy/model/config/hash mismatch;
- causal, lineage, universe, feed, or schema ambiguity;
- duplicate opportunity/order or unexplained position/order;
- stale/missing required input used as valid;
- risk-limit or ownership violation;
- criterion weakened after results;
- a gate transition outside the registered machine policy or missing one-time bootstrap enablement;
- credential exposure;
- live-money-capable path becomes reachable.

## Current result

`STRATEGY SPECIFICATION: FROZEN_V1`; `RESEARCH STATUS: PRE_REGISTERED_EXPERIMENT`; Gate 0 remains `FAIL / NOT READY` for remaining framework requirements.

No criterion has been evaluated against qualifying market evidence. The 30-minute official-session opening range, one-minute fully closed first anchor, five-minute `[created, expires)` interval, and no-replacement rule are frozen. The shadow path now has truthful candidate identity, rolling closed-bar ingestion, restart-safe event and decision journals, explicit `NO_TRADE` records, and a conservative journal-bound scorer. Gate 0 still fails until exact implementation parity is verified and the required baseline generators, complete planned-session denominator, full outcome/evaluation ledger, and effective-dated fee policy exist. This gate status does not prevent network-free deterministic replay or read-only shadow mechanics validation; it prevents treating results as qualifying edge evidence.
