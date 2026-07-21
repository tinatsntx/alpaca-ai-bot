# Prioritized strategy-research implementation plan

Plan status: `BLOCKED_BEFORE_OUTCOME_RESEARCH`  
Executor policy: preserve the validated executor; no executor refactor is in scope  
Deterministic execution policy: `ORB_30M_EXPIRY_5M_V1` (registered, not active)  
Adaptive-model authority: `SHADOW_ONLY`  
Live-money execution: `FORBIDDEN`

The strategy/research plane may consume sanitized market data and create counterfactual intents. It must not import or construct the broker mutation transport, execution adapter, durable execution outbox, or paper arm authority. A future connection to paper requires the one-time credential/bootstrap enablement and every fixed machine gate for the exact immutable strategy artifact; no recurring human gate is required by the registered policy. Strategy underperformance is never an executor defect.

## Boundary to preserve

```text
read-only market data
        |
        v
research event journal -> causal features -> strategy/baselines
        |                                      |
        |                                      v
        +--------------------------> shadow risk decision
                                               |
                                               v
                                  counterfactual intended order
                                               |
                                               v
                                  conservative outcome scorer

No broker, executor, order transport, outbox, or provider write exists above.
```

The validated `AlpacaPaperExecutionAdapter` remains behind risk, ownership, reconciliation, database, fixed machine gates, and one-time bootstrap enablement. It is not a dependency of historical replay or live shadow. If a research test detects poor fills or negative expectancy, fix the strategy/cost model or reject the hypothesis; do not alter the executor.

## P0 — preserve and pin the validated infrastructure baseline

Owner: release/baseline lead. Dependency for later paper only, not for offline research.

- Record the exact source snapshot, immutable release identifier, validation run `pval_20260721T135314Z_09802ddd8d06`, reports, configuration schema, test result, and artifact hashes.
- Confirm `.env`, `x application.txt`, credentials, and private values are neither modified nor hashed into public reports.
- Add a source ownership map: executor boundary versus research boundary.
- Enforce a review rule that research changes cannot touch executor/broker/reconciliation/storage dispatch code without a reproducible infrastructure defect and separate approval.

Exit: the baseline manifest verifies independently, the sealed core executor diff is empty, and any shared bridge diff is restricted to shadow-only composition and independently reviewed.

## P1 — implement and verify the frozen strategy contract

Blocking priority: highest for qualifying edge evidence. Product-policy specification registration is complete; implementation parity remains.

1. **Completed:** `HUMAN_PRE_REGISTERED` defines the opening range as the first 30 minutes of the official regular session and the signal validity interval as five market/event minutes, `[created, expires)`.
2. Implement unambiguous opening-range and signal-expiry fields; remove the former minutes-before-close interpretation from this strategy path.
3. Preserve the frozen halt-state rule, exact derived regime vocabulary, and fee-unknown behavior.
4. Give the context-gated candidate, price-only parent, sentiment overlay, and meta model separate IDs and hashes.
5. Align historical capture, fixture loader, replay, live shadow, run manifest, docs, and tests to the chosen semantics.
6. Content-hash `STRATEGY_SPECIFICATION.md`, conforming source/tests, `LEAKAGE_TIMESTAMP_AUDIT.md`, the split/capture plan, cost policy, and `ADVANCEMENT_CRITERIA.md`; bind them in the immutable product-policy manifest.

Exit: one unambiguous strategy config produces the same candidate/`NO_TRADE` across replay and shadow for an identical event journal.

## P2 — implement the complete evaluation ledger

Scope: new research-only persistence and validation modules based on `EVALUATION_DATASET_SCHEMA.md`.

- Add canonical immutable run manifest, market-event, session-denominator, opportunity-decision, counterfactual-order, outcome, baseline, and summary records.
- Use write-to-temporary, fsync/atomic publish, content hashes, and immutable conflict rejection.
- Persist every planned symbol/session, including `NO_TRADE`, provider failure, official closure, and point-in-time ineligibility.
- Separate observed-live, historical-reconstruction, and synthetic-mechanics classifications.
- Store exact information cutoff, source IDs/hashes, signal/confidence status, all reason codes, and the intended order without broker identities.
- Make `latest_status.json` a nonauthoritative pointer to immutable run artifacts.
- Add an idempotent outcome finalizer that requires a later immutable market-data witness.

Exit: a schema validator rejects missing denominators, future information, duplicate rows, paper-fill labels, mutable conflicts, and any broker/submission field in shadow evidence.

## P3 — repair read-only live-shadow observation mechanics

Scope: `live_shadow`, read-only market-data ingestion, research CLI, and research tests only.

- Replace startup-only bar backfill with bounded rolling retrieval or streaming that appends every newly closed bar through the selected decision window.
- Preserve exact provider/event/receive/ingest/available timestamps and deterministic deduplication.
- Schedule the run before the entry window without looking at price action.
- Record each quote evaluation and one terminal opportunity per symbol/session.
- Use the same context-gated candidate and config hash as historical replay; keep price-only as a parallel baseline, not a substituted strategy.
- Persist the deterministic confidence status (`UNSCORED_RULE_BASED`) with a null numeric value and typed `NO_TRADE` reasons.
- Add restart checkpoints that recover from the last complete event and cannot duplicate an opportunity.
- Finalize hypothetical outcomes later using conservative execution assumptions and immutable market-data witnesses.
- Keep adaptive-model authority `SHADOW_ONLY`, deterministic-policy activation absent, imports/objects for broker mutation absent, provider writes zero, and submissions zero.

Exit: an observed journal replays byte-for-byte to identical decisions/economics; three interruption drills preserve exactly-once results.

## P4 — implement honest baselines and execution economics

- Preserve current `NoTradeStrategy` and `PriceOnlyOpeningRangeStrategy` as separately identified controls.
- Add session buy-and-hold, 1,000-seed matched-random holding periods, and the fixed simple range mean-reversion rule from the strategy spec.
- Apply identical universe, denominator, market hours, notional, feed, timestamp, and cost policies.
- Extend cost records to itemize entry/exit spread, slippage, event/time latency, fill probability, partial fills, rejects, cancels, fractional rounding, and effective-dated fees.
- Collect exit quotes through the maximum outcome horizon or apply the preregistered conservative missing-spread penalty; never default an unknown exit spread to zero.
- Keep stop-first same-bar ordering and paper fills excluded from alpha labels.

Exit: each denominator row has candidate and baseline outcomes for optimistic/base/stressed/severe or a typed not-applicable reason.

## P5 — implement metrics and immutable gate evaluation

- Derive all metrics from source rows, never from an editable summary.
- Count unique day blocks, symbol/session opportunities, candidates, trades, `NO_TRADE`, partials, rejects, cancels, and unfilled orders.
- Calculate gross/net all-opportunity expectancy, drawdown, win rate, break-even-aware false-positive rate, profit factor, turnover/exposure, and return concentration.
- Produce paired daily comparisons with every baseline and the 1,000-seed random distribution.
- Run fixed latency and one-at-a-time parameter sensitivity without selecting a perturbation.
- Report chronological fold, symbol, time, and volatility/trend regime slices.
- Use the frozen day-block bootstrap, Holm adjustment, and exact thresholds in `ADVANCEMENT_CRITERIA.md`.
- Emit pass/fail/unknown for every clause. A missing value cannot default to pass.

Exit: deterministic reruns produce identical metric and gate hashes; deliberate weak/fragile/concentrated fixtures fail the correct gates.

## P6 — construct the point-in-time historical dataset

This starts only after P1-P5 and immutable product-policy registration.

1. Inventory data availability without inspecting returns.
2. Publish the complete official-session/symbol request manifest and chronological split boundaries.
3. Capture all requested cells, including failures; attach calendar, point-in-time universe/asset eligibility, halt/condition, corporate-action, provider, feed, and availability-assumption lineage.
4. Preserve raw bars and bounded quotes through outcome horizons; never mix adjusted bars with raw quotes.
5. Validate every artifact before labels, then finalize labels only after the frozen as-of cutoff.
6. Run the candidate and all controls once under the registered trial, retaining failures.
7. Do not access or summarize the untouched final block until development/validation choices are frozen.

Exit: either Gate 1 passes its fixed machine criteria and advances to the next registered research state, or result is `NO_EDGE`/`RESEARCH_BLOCKED`; thresholds remain unchanged.

## P7 — conduct live shadow validation

The qualifying shadow evidence clock starts only after Gate 1 machine verification. Read-only mechanics validation may run earlier when labeled nonqualifying.

- Run the frozen candidate and every baseline for at least 20 consecutive clean planned sessions and 100 eligible terminal decisions, whichever takes longer.
- Monitor immutable denominator completeness, freshness, latency, gaps/corrections, restarts, replay parity, outcomes, cost sensitivity, and strategy drift.
- Keep adaptive-model authority `SHADOW_ONLY`; never place a paper or live order during shadow.
- Interrupt/restart at least three scheduled runs to validate recovery.
- Score outcomes after maturity; do not change strategy or gates based on interim results.

Exit: Gate 2 machine pass advances to canary-eligibility evaluation, or the deterministic policy remains inactive with an honest failure/blocker report.

## P8 — optional product-policy-gated paper canary

Not active or evidenced by this plan. If Gates 1-2 pass, the one-time credential/bootstrap enablement exists, and every paper admission gate passes, the fixed policy may mark the frozen artifact eligible for the V8 `PAPER_CANARY` path. The validated executor is reused behind percentage-risk, ownership, and reconciliation controls. Fresh preflight, dedicated account, owner scope, 0.10% effective-equity risk per trade, 2% position/gross caps, 0.10% total/cluster open-risk caps, 0.25% hard daily loss, one position, regular hours, and restart/reconciliation remain mandatory. Paper results are operational diagnostics only. Do not report a canary or scheduler active until operational evidence proves it. The separate `$25` maximum remains broker-plumbing-test-only.

## Required tests

All tests are network-free unless explicitly labeled provider-read-only. They must not construct a real order-capable transport.

| Test family | Required cases |
| --- | --- |
| Deterministic replay | Same journal/config/seed gives identical IDs, reasons, orders, outcomes, metrics, and hashes; availability permutation or hash change rejects |
| `NO_TRADE` | No breakout, blocked regime, low volume, wide/stale quote, unknown asset/halt, outside chosen window, expired signal, closed market, missing exit window |
| Duplicate suppression | Exact event retry suppressed; semantic duplicate with new provider ID deduplicated; conflicting duplicate/correction fails; restart cannot emit second opportunity |
| Stale signals | Anchor expires at frozen limit; later fresh features cannot revive it; quote age boundary tested exactly |
| Missing data | Opening bar gap, unavailable feature, missing quote, provider outage, missing fee schedule, incomplete outcome; all stay in denominator with typed status |
| Restart recovery | Interrupt before/after event, decision, intended order, and outcome publish; resume exactly once; partial artifact never active |
| Live-money prohibition | Shadow/research dependency graph lacks executor/broker mutation; endpoint/transport/order/client-order fields forbidden; provider writes/orders always zero |
| Strategy parity | Identical event journal yields identical context-gated candidate in historical replay and shadow; price-only control remains separately labeled |
| Cutoff | Normal and early-close sessions prove the chosen unambiguous semantics; old competing interpretation has a regression rejection test |
| Baselines | Fixed buy/hold, mean-reversion, and all random seeds deterministic and use identical denominators/costs; best-seed selection impossible |
| Leakage | Future bar/feature/quote, revised record without version, paper-fill feature/label, post-outcome split change, and anchor-feature drift all reject |
| Outcomes/costs | Later-event fill, partial/reject/unfilled/cancel, stop-first ambiguous bar, fractional rounding, exit spread age, fee itemization |
| Gates | Boundary values for every threshold; missing/undefined metrics fail; criteria hash mismatch rejects; only registered fixed machine transitions are accepted |

After research-only implementation changes, run the repository's required full unit suite, legacy tests, static guard, deterministic fixture replay, compilation, and dependency checks. Provider-read-only shadow tests are separate, credential-gated, sanitized, and never counted as unit-test proof.

## Prioritized deliverables and dependencies

| Order | Deliverable | Depends on | Blocks |
| ---: | --- | --- | --- |
| 1 | Product-policy-frozen strategy/cutoff/criteria hashes | Baseline report | All research |
| 2 | Evaluation ledger and validator | 1 | Shadow/history scoring |
| 3 | Rolling read-only shadow and restart journal | 1-2 | Live shadow clock |
| 4 | Required baselines and complete cost/fee model | 1-2 | Gate metrics |
| 5 | Metrics, sensitivity, and gate evaluator | 2-4 | OOS review |
| 6 | Point-in-time capture manifest/dataset | 1-5 | Historical Gate 1 |
| 7 | Scheduled live shadow collection | Gate 1 machine verification | Shadow Gate 2 |
| 8 | Paper canary eligibility | Gate 2 plus one-time bootstrap enablement | Strategy paper only |

## Current final status

`STRATEGY SPECIFICATION: FROZEN_V1`; implementation and research-evidence gates remain open.

P0 baseline preservation is complete. The research-only portions of P2, P3, and P5 now include a restart-safe event checkpoint, immutable per-decision journal, rolling closed-bar ingestion, explicit `NO_TRADE` evidence, counterfactual orders, a conservative journal-bound outcome scorer, exact-decimal evaluation schemas, and a partial aggregate evaluator. These are network-free mechanics proofs, not provider or strategy-edge evidence.

Product-policy registration is complete for the 30-minute official-session opening range, fully closed one-minute immutable first anchor, and five-minute half-open signal interval. Qualifying outcome research remains blocked until strategy/replay/shadow identity parity, the complete denominator/outcome ledger, required deterministic baseline generators, point-in-time data policy, fee policy, and gate evaluator are completed and tested. Network-free deterministic replay and read-only shadow mechanics validation may proceed. The deterministic policy is registered but not active; no canary or scheduler is evidenced; the adaptive model remains `SHADOW_ONLY`; live money is forbidden.
