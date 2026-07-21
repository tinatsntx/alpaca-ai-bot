# Leakage, timestamp, and dataset-integrity audit

Audit status: `PRE_RESEARCH_BLOCKERS_FOUND`  
Scope: strategy, historical capture, replay/research, meta-dataset/trainer, and live shadow  
Excluded from modification: validated broker executor and credentials

This is a static audit of the current research plane. It does not infer strategy quality from the Grok-era paper trade, the July 2026 NVDA history, the provider lifecycle validation, or synthetic fixtures. Those records are valuable operational and regression evidence but are not independent alpha validation.

## Point-in-time contract

An input is eligible only if its complete normalized record was available at or before the decision. Storage and analysis use four distinct instants:

1. exchange/event time;
2. provider/client receive time;
3. local ingestion/normalization time;
4. first usable `available_at` time.

`available_at` must be no earlier than every source record used by a feature. A closed bar is not available before its end. A label is not available until its fixed horizon and a later immutable market event make it final. Retrieval performed after a historical session cannot recover original delivery time and must remain classified as reconstruction.

## Input availability audit

| Input | Current representation | Earliest defensible availability | Audit result |
| --- | --- | --- | --- |
| Official exchange session | `OfficialSessionCalendar` with source/version/checksum | Actual provider response receipt for live; versioned calendar snapshot time for history | Structurally represented; historical point-in-time calendar revisions still need evidence |
| One-minute bars, live shadow | Bounded historical REST retrieval at startup and rolling retrieval during polling | REST receive time, not original bar delivery | Causal for later decisions and restart-checkpointed, but not proof of original live arrival or stream continuity |
| One-minute bars, historical capture | Full-session raw bars reconstructed to `end + 250 ms` | Assumed value only | Truthfully classified `HISTORICAL_RECONSTRUCTION_ONLY`; latency sensitivity is mandatory |
| Quotes, live shadow | Latest-quote REST event | `max(local receive, provider event time)` | Good bounded clock-skew treatment; polling does not prove stream continuity |
| Quotes, historical capture | First quote in each fixed five-second bucket, reconstructed to `event + 100 ms` | Assumed value only | Causal selection but not observed availability; downsampling may alter spreads/fillability |
| Relative volume | Current closed-bar volume / mean prior five | Availability of newest of six source bars | Shared derivation is causal and refuses insufficient history |
| Regime | Six-bar close-to-close move, `+/-5 bps` threshold | Availability of newest source bar | Causal; derivation emits `risk_on`, `risk_off`, or `range_bound`, never configured `trending` |
| Entry quote | Causal event for the immutable first breakout bar | Quote availability at or after `signal_created_at` and strictly before fixed expiry | V1 requires independent quote availability and forbids retrospective quote selection |
| Symbol eligibility | Current asset/preflight metadata | Snapshot receive time | No historical point-in-time asset/universe record in captured fixtures |
| Halt/LULD state | Not represented in strategy event schema | Condition-message availability | Missing required input; current fresh-quote proxy is not equivalent |
| Sentiment | Strict research-decision schema with observed/available/expiry/source hash | Classifier result availability after post retrieval | Causal contract exists; no qualifying historical paired dataset; excluded from initial strategy |
| Meta features | Five exact numerics plus regime group | Maximum availability of source events | Timestamp checks exist; signal-feature identity has a semantic issue described below |
| Outcome label | Later immutable replay market data | Fixed horizon plus first maturity witness | Paper fills prohibited; good source separation |
| Execution costs | Fixed scenario chosen before metrics | Run-manifest creation | Current scenarios model spread, slippage, event latency and partial/non-fill; explicit fee schedule is absent |
| Account/risk state in shadow | `ReplayRiskSnapshot` synthetic fixed values | Constructed at run start | Useful path-parity mechanics, not observed account or strategy evidence |

## Findings

### LTA-001 — Resolved normatively; implementation parity pending: opening-range semantics had conflicted

The pre-freeze repository used `30` for two different concepts: a minutes-before-close strategy cutoff and a minutes-after-open capture boundary. That made the same configuration text describe different opportunity populations.

Product bootstrap policy registration on `2026-07-21T17:35:19.018904Z` resolved the normative meaning. Strategy Specification V1 uses the first 30 minutes after the official regular-session open to construct the opening range from bars whose intervals start in `[open, open + 30 minutes)`. Candidate evaluation starts only with fully closed one-minute bars beginning at or after range completion. The fixed signal interval is five market/event minutes, `[signal_created_at, signal_expires_at)`.

Residual control: historical capture, fixture loading, replay, shadow, strategy, tests, and manifests must demonstrate those exact boundaries and reject the former competing interpretation. Existing mixed-semantics performance evidence remains excluded; policy registration does not retroactively validate it.

### LTA-002 — Critical: proposed strategy and offline evaluator are not the same rule

Credentialed live shadow constructs `OpeningRangeMomentumStrategy`, which requires relative-volume and regime gates (`alpaca_bot/cli.py:1375-1380,1466-1478`). `OfflineResearchEngine` replaces each fixture strategy with `PriceOnlyOpeningRangeStrategy` (`alpaca_bot/research.py:1174-1185`), and the meta-dataset does the same (`alpaca_bot/meta_dataset.py:291-303`).

Impact: current offline evidence can assess the deterministic price-only parent but cannot validate the context-gated hypothesis that shadow executes.

Required disposition: retain price-only as a baseline, add a separately identified context-gated candidate path, and require exact replay/shadow strategy/config hashes. Do not reinterpret price-only results as context-gated evidence.

### LTA-003 — Resolved mechanically: live-shadow model identity had contradicted its strategy

The live-shadow and deterministic replay compositions now record the frozen context-gated candidate as `CONTEXT_GATED_ORB_FROZEN_V1` in their event context and `StrategyContext` (`alpaca_bot/cli.py`). They no longer label that candidate `PRICE_ONLY_CONTROL_V1`.

Residual control: strategy identity, model identity, overlay identity, and exact configuration require the content-addressed product-policy manifest and parity with every qualifying evaluator. This repair prevents a known false label; it does not by itself validate the candidate or the provider path.

### LTA-004 — Resolved mechanically, not live-validated: bar set had been frozen at startup

`BoundedRestShadowSource.collect` now performs bounded retrieval of newly closed bars during quote polling, appends them in availability order, and uses the durable event checkpoint for deterministic deduplication (`alpaca_bot/live_shadow.py`). Network-free contract tests cover rolling ingestion and restart behavior.

Residual control: the mechanism has not yet completed an observed provider session. Shadow collection must still be scheduled before the entry window, never selected after favorable price movement, and the qualifying shadow clock cannot start before Gate 0 is frozen.

### LTA-005 — Partially resolved: per-decision evidence now exists, but the full evaluation ledger does not

The research-only shadow path now atomically persists a cumulative canonical event checkpoint and a canonical decision journal. Each evaluated quote records the exact hashed input references, signal or `NO_TRADE`, unscored confidence status, reason codes, risk result, and a counterfactual intended order without a durable broker client-order ID. Restart tests prove deterministic recovery, and the conservative scorer binds a later outcome to the ordered event journal and market-session witness (`alpaca_bot/shadow_evidence.py`).

Remaining gap: this is not yet the complete immutable dataset specified in `EVALUATION_DATASET_SCHEMA.md`. The full run manifest, planned symbol/session denominator, baseline ledger, finalized outcome set, aggregate gate record, three observed-session restart drills, and provider-availability evidence remain absent. `latest_status.json` remains a nonauthoritative view.

### LTA-006 — High: historical availability is modeled, not observed

Historical capture correctly labels fixed `+250 ms` bar and `+100 ms` quote availability assumptions and never substitutes later retrieval time (`alpaca_bot/historical_capture.py:49-76,321-370,811-827`).

Impact: a result may depend on latency assumptions or on the first quote chosen in each five-second bucket. It is not evidence of what a live process actually saw.

Required disposition: retain the reconstruction label; run latency and quote-selection sensitivity; require separate live shadow evidence before paper. Do not mix reconstruction and observed-availability rows without an explicit classification column.

### LTA-007 — High: exit quote/spread coverage is incomplete

Historical quotes stop at open plus 30 minutes plus five seconds, while the strategy may hold for 60 minutes. Research uses later bars for stop/target/time outcomes and the latest causal quote spread proxy; when no spread is available it records a zero-spread proxy before scenario slippage (`alpaca_bot/research.py:726-746`).

Impact: exit spread and displayed liquidity can be optimistic or stale, especially for time exits after the quote window.

Required disposition: collect bounded quotes through every candidate's maximum outcome horizon or use a predeclared conservative missing-spread penalty that is never zero. Store the exact exit-price source and age.

### LTA-008 — High: point-in-time universe, asset state, and corporate actions are absent

The fixed ETF allowlist limits symbol mining, and bars are raw, but historical fixtures do not carry the asset eligibility snapshot, universe membership decision, halt state, or corporate-action records known at the time.

Impact: current membership can leak into history; splits/distributions or eligibility changes can distort raw bars; manually omitting affected sessions creates survivorship/selection bias.

Required disposition: freeze the requested calendar and universe before capture, include every requested symbol/session, attach point-in-time eligibility and corporate-action lineage, and fail or explicitly exclude by preregistered reason. Never silently drop a delisted, halted, missing, or nonfractionable row.

### LTA-009 — Medium: meta-feature signal identity can drift from the anchor

The candidate correctly fixes the first breakout bar. In `_feature_snapshot`, causal bars are selected through decision time and `signals[-1]` is used to calculate breakout distance (`alpaca_bot/meta_dataset.py:190-240`). If another bar closes between anchor and decision, this can describe the later bar rather than the immutable anchor.

Impact: this is not future leakage because the bar is available, but the feature no longer describes the preregistered signal and can vary with quote delay.

Required disposition: bind breakout distance to the candidate's exact anchor event ID and preserve its source hash.

### LTA-010 — Medium: regime vocabulary contains an unreachable state

Default allowed regimes include `trending` and `risk_on`, while shared derivation returns only `risk_on`, `risk_off`, or `range_bound` (`alpaca_bot/strategy.py:109-113`; `alpaca_bot/live_shadow.py:148-158`).

Impact: configuration implies a degree of freedom that the current feature cannot exercise, making parameter lineage ambiguous.

Required disposition: freeze the actual allowed derived state for the candidate and keep any future regime taxonomy as a new feature/strategy version.

### LTA-011 — Medium: fees are not explicit

The four replay scenarios model spread, slippage, event latency, fill probability, partial fills, and partial size (`alpaca_bot/replay.py:79-128`) but have no commission, exchange/venue, regulatory, borrow, or other fee fields.

Impact: net expectancy can be overstated. Even when an account advertises zero commission, applicable fees are time/account/product dependent.

Required disposition: attach a verified `fee_schedule_id`, effective interval, and per-entry/exit fee calculation. A literal zero requires documentary support for that exact context; unknown fees use a preregistered conservative penalty or fail scoring.

### LTA-012 — Medium: required comparison baselines are incomplete

`NO_TRADE` and price-only opening-range momentum exist. Buy-and-hold, matched random entries, and a simple mean-reversion baseline are not implemented.

Impact: a positive standalone result could be ordinary market drift, timing luck, or no better than a simpler rule.

Required disposition: implement the exact baselines in `STRATEGY_SPECIFICATION.md` before unsealing OOS results.

## Look-ahead controls already present

- Bars must be closed and contiguous; duplicate IDs, overlaps, feed mismatch, and gaps reject rather than repair.
- Strategy signal and decision cannot share an event or instant.
- The first breakout bar is immutable; later bars cannot manufacture a better candidate.
- Feature objects carry observed, available, version, and source-event IDs.
- Replay uses availability order, injected clocks, and seeded randomness.
- Entry execution has at least one later event of latency.
- Same-bar stop and target ambiguity is scored stop-first.
- Labels use later immutable market data and explicitly forbid paper fills.
- Meta observations require `features_available <= decision < outcome_matures <= finalized` and train-only normalization.
- Trials are appended before metrics, failed trials remain counted, and artifacts are immutable JSON.

These controls prove mechanics only until the blockers above are resolved and qualifying data exist.

## Survivorship and selection policy

Before any outcome-bearing download, publish a capture request manifest containing every official session date and every symbol to be requested. The denominator is the Cartesian set of those sessions and symbols, subject only to the preregistered point-in-time eligibility rule. Each cell must end in one of:

- complete eligible opportunity row;
- complete `NO_TRADE` row;
- provider/data failure row;
- point-in-time ineligible row with evidence hash;
- official closure row.

Manual omission, retry only on favorable days, exclusion for no breakout, and deletion of failed captures are forbidden. Provider outages and unavailable inputs count in operational availability and must not improve strategy metrics by disappearing.

## Research, validation, and untouched out-of-sample separation

Exact calendar dates cannot be selected until a source-availability inventory is made without inspecting returns. The split algorithm is frozen now:

1. Sort unique official sessions chronologically.
2. Reserve the first 60% for development/training only.
3. Reserve the next 20% for validation, including the bounded four-trial meta grid and calibration.
4. Seal the final 20% as untouched test. No parameter, feature, exclusion, cost, baseline, or threshold changes may follow access.
5. Apply a 30-minute purge and 30-minute embargo at each boundary. For anchored walk-forward folds, no session is counted twice in the reported OOS total.
6. Historical advancement requires at least 60 unique OOS sessions across at least three chronological folds and an untouched final block of at least 20 sessions, after purge/embargo.

The capture manifest must record period boundaries and a hash before labels are scored. If too few sessions remain, status is `RESEARCH_BLOCKED`; boundaries are not moved opportunistically.

## Revised-data and correction policy

- Raw bars are retained; no silently adjusted price history may be mixed with raw quotes.
- Every provider record and selected record has a content hash.
- A correction or corporate action creates a new dataset version with lineage to the prior version; it never mutates a sealed dataset.
- Evaluation must state which version was primary and run correction sensitivity where revisions affect an opportunity.
- Historical calendar and universe snapshots are versioned. A later-known closure/eligibility fact cannot be retroactively treated as if known at decision time without explicit correction lineage.

## Evidence exclusions

| Evidence | Preserved use | Prohibited use |
| --- | --- | --- |
| User-confirmed Grok-era/NVDA paper trade | Historical operational baseline and regression target | Independent strategy validation, OOS return, parameter selection |
| `pval_20260721T135314Z_09802ddd8d06` | Submit/ack/fill/cancel/exit/restart plumbing proof | Alpha label, expectancy, strategy profitability |
| Synthetic replay fixture | Determinism, causality, cost-model and failure-path tests | Provider entitlement, live availability, edge claim |
| Current paper account P&L | Operational diagnostic only | Training label or promotion metric |
| Later historical download | Immutable market reconstruction | Claim of observed real-time delivery |

## Audit disposition

Current specification status is `FROZEN_V1`, research status is `PRE_REGISTERED_EXPERIMENT`, and edge status is `NO_EDGE_CLAIM`; the prior ambiguity is resolved by `HUMAN_PRE_REGISTERED`. The shadow model-label defect, rolling bar ingress, restart checkpoint, per-decision journal, and conservative journal-bound scorer are implemented and contract-tested. This audit still requires exact replay/shadow V1 parity, complete denominator and outcome ledgers, point-in-time eligibility, effective-dated fee policy, required baseline generators, and observed provider validation before any strategy-edge claim. Fixed machine gates may update registered status without recurring approvals, but no historical result is made admissible merely by registration. The deterministic policy is not yet activated, adaptive-model authority is `SHADOW_ONLY`, and live money is structurally forbidden.
