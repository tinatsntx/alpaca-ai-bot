# Evaluation dataset schema

Target schema family: `strategy-evaluation-v1`  
Serialization: canonical UTF-8 JSON/JSONL with exact decimal strings and RFC-3339 UTC timestamps  
Mutation policy: append-only, content-addressed, no executable serialization  
Authority: research and shadow only; no broker mutation dependency

The current `meta-dataset-v1` is a narrow trainer input with five numeric features. It is not a complete evaluation ledger. This schema defines the immutable evidence needed to score every opportunity, including `NO_TRADE`, every required baseline, exact decision-time information, counterfactual orders, later outcomes, costs, and operational failures.

## Artifact set

Each run publishes a directory manifest only after all constituent hashes verify:

```text
run_manifest.json
market_events.jsonl
session_denominators.jsonl
opportunity_decisions.jsonl
counterfactual_orders.jsonl
outcomes.jsonl
baseline_scores.jsonl
run_summary.json
artifact_manifest.json
```

`latest_status.json` may point to an immutable manifest but is not evidence by itself. Reusing a run ID with different bytes is an error. Partial files remain unpublished and cannot be scored.

## Common encoding rules

- No binary floats. Prices, sizes, returns, P&L, bps, probabilities, and fees are canonical decimal strings.
- Every timestamp includes an offset and is normalized to UTC.
- Missing values are `null` plus a typed reason code; absence is never encoded as zero.
- All IDs are stable and deterministic from their declared identity material.
- Every row includes `schema_version`, `run_id`, `session_id`, `created_at_utc`, and `row_sha256`.
- Raw social text, provider payloads, secrets, account IDs, and model reasoning are forbidden. Store sanitized typed fields and source hashes.
- `data_classification` is one of `OBSERVED_LIVE`, `HISTORICAL_RECONSTRUCTION_ONLY`, or `SYNTHETIC_MECHANICS_ONLY`; classes cannot be silently pooled.

## `run_manifest.json`

Required fields:

| Field | Meaning |
| --- | --- |
| `schema_version` | `strategy-evaluation-run-v1` |
| `run_id`, `cycle_id` | Stable research identity |
| `run_kind` | `historical_replay`, `live_shadow`, or `outcome_finalization` |
| `started_at_utc`, `ended_at_utc`, `as_of_utc` | Run boundaries and evidence cutoff |
| `code_snapshot_sha256`, `dependency_lock_sha256` | Exact research code and dependencies |
| `executor_baseline_id` | Validated executor release/tag reference; no executor source is copied into research |
| `strategy_id`, `strategy_version`, `strategy_config_sha256` | Exact candidate rule |
| `model_id`, `model_artifact_sha256`, `overlay_policy_id` | Separate model/overlay identity; `NO_MODEL` is explicit |
| `universe_snapshot_id`, `universe_snapshot_sha256` | Point-in-time universe evidence |
| `calendar_snapshot_id`, `calendar_sha256` | Official session evidence |
| `feed`, `provider`, `entitlement_evidence_sha256` | Exact market-data path |
| `availability_classification`, `availability_assumption_version` | Observed versus reconstruction |
| `cost_policy_id`, `cost_policy_sha256`, `fee_schedule_id` | Frozen execution assumptions |
| `period_role` | `development`, `validation`, or `sealed_test` |
| `split_manifest_sha256`, `trial_registry_sha256` | Predeclared split/trial lineage |
| `clock_source`, `rng_seed_set_sha256` | Determinism lineage |
| `active_order_authority` | Must be `NO_TRADE` for this framework |
| `broker_or_executor_present` | Must be `false` in shadow/research |
| `provider_writes`, `orders_submitted` | Must both be `0` |
| `human_gate_state` | Explicit approval state; never inferred |
| `limitations`, `exclusions` | Frozen typed lists |

## `market_events.jsonl`

This is the exact sanitized information stream available to the decision engine. Each row mirrors a canonical `EventEnvelope` and adds source-record lineage:

```json
{
  "schema_version": "strategy-market-event-v1",
  "run_id": "...",
  "session_id": "...",
  "event_id": "...",
  "event_type": "bar|quote|asset_status|halt_status|calendar|feature|heartbeat",
  "symbol": "SPY",
  "feed": "iex",
  "exchange_timestamp_utc": "...",
  "provider_received_at_utc": "...",
  "ingested_at_utc": "...",
  "available_at_utc": "...",
  "sequence": 1,
  "deduplication_key": "...",
  "payload_sha256": "...",
  "source_record_sha256": "...",
  "correction_of_event_id": null,
  "data_classification": "OBSERVED_LIVE",
  "retention_class": "SANITIZED_MARKET_DATA",
  "created_at_utc": "...",
  "row_sha256": "..."
}
```

The sanitized bar/quote numeric payload may be stored in a separately hashed `payload` object. Feature rows must include `feature_id`, name, version, exact value, source event IDs/hashes, observed time, and available time. Conflicting duplicates or corrections require a new dataset version.

## `session_denominators.jsonl`

One row is required for every preregistered symbol/session cell, including official closures and failures. This prevents trade-day selection.

Required fields:

- `denominator_id = hash(split_manifest, session_date, symbol)`;
- official session open/close/early-close and calendar hash;
- symbol and point-in-time eligibility flags/evidence hash;
- capture requested/start/end/completion timestamps;
- expected and observed bar/quote counts;
- gap, duplicate, correction, halt, and provider-outage counts;
- `opportunity_status`: `ELIGIBLE_EVALUATED`, `NO_TRADE_COMPLETE`, `POINT_IN_TIME_INELIGIBLE`, `OFFICIAL_CLOSURE`, `DATA_FAILED`, or `OUTCOME_PENDING`;
- terminal reason codes;
- link to zero or one primary opportunity ID per strategy;
- all baseline eligibility statuses;
- `included_in_primary_analysis` and the preregistered inclusion/exclusion code.

`DATA_FAILED` and provider outages remain in operational-availability denominators even when no return can be scored.

## `opportunity_decisions.jsonl`

One terminal row per strategy/symbol/session. Repeated quote evaluations may be retained as child evaluation events, but exactly one primary row must resolve to candidate or `NO_TRADE`.

Required identity and timing:

- `opportunity_id`, `decision_id`, `parent_strategy_id`;
- `strategy_id`, `strategy_version`, config hash;
- separate `model_id`, model hash, and overlay policy ID;
- symbol, session, side (`BUY` or null), purpose (`ENTRY` or null);
- anchor event ID/hash and anchor observed/available times;
- decision event ID/hash and `decided_at_utc`;
- `information_cutoff_at_utc` equal to the last permissible source availability;
- ordered source event IDs and source record hashes;
- exact immutable `feature_snapshot_sha256`.

Required exact information snapshot:

- opening high/low/midpoint and breakout threshold;
- anchor open/high/low/close/volume;
- quote event time, available time, bid, ask, sizes, midpoint, spread bps, age ms;
- relative volume value/version/lookback/source IDs;
- regime value/version/lookback/threshold/source IDs;
- session open/close/cutoff and signal expiry;
- asset eligibility and halt status;
- data-gap, duplicate, correction, and feed-health state;
- observed processing latency and scheduled decision latency;
- every input's availability time.

Required decision fields:

- `decision`: `CANDIDATE`, `NO_TRADE`, or `FAILED_DATA`;
- `reason_codes` and `no_trade_reason_codes`;
- `confidence_status`: `UNSCORED_RULE_BASED`, `CALIBRATED`, or `UNAVAILABLE`;
- `confidence_value` nullable; numeric only with calibration artifact/hash;
- overlay action/factor/reason, preserving both proposed and applied action;
- typed risk decision, all risk reason codes, requested/approved notional and quantity;
- exact proposed stop, target, and scheduled exit;
- `duplicate_suppressed_count` and restart-generation identity;
- `paper_fill_used_as_alpha_label=false`.

## `counterfactual_orders.jsonl`

This row records what the system would intend without submitting anything:

- `counterfactual_order_id`, opportunity/candidate/decision IDs;
- order side, type, time in force, symbol;
- requested and risk-approved notional/quantity;
- fractional quantity step and rounded quantity;
- reference bid/ask/midpoint;
- intended creation/arrival/cancel/expiry timestamps per cost scenario;
- scenario name and version;
- modeled status: `WOULD_SUBMIT`, `RISK_REJECTED`, `REJECTED`, `UNFILLED`, `PARTIALLY_FILLED`, `FILLED`, or `CANCELED`;
- fill probability draw ID, not the secret RNG state;
- filled quantity and modeled fill price;
- spread, slippage, fee, latency, and partial-fill components separately;
- `broker_order_id=null`, `client_order_id=null`, `transport_present=false`, `submitted=false`.

An assertion failure occurs if a shadow row contains a broker identity, dispatch proof, provider write, or submitted status.

## `outcomes.jsonl`

Outcomes are finalized only after the horizon matures. Required fields:

- opportunity/candidate/counterfactual order IDs;
- `label_spec_version` and cost scenario;
- `outcome_matures_at_utc`, `outcome_finalized_at_utc`, maturity witness ID/hash;
- entry status, modeled entry time/price/quantity/notional;
- first stop/target/time/session trigger and trigger event/hash;
- adverse same-bar ordering flag;
- modeled exit arrival, raw price, bid/spread source and age, fill price and quantity;
- explicit entry and exit spread cost, slippage, fee, latency, and non-fill components;
- gross/net return and P&L;
- maximum adverse/favorable excursion where causal resolution permits it;
- holding seconds, turnover, exposure-hours;
- reject/cancel/partial/unfilled status;
- correction status and superseding dataset version, if any;
- `outcome_source=immutable_market_data_mature_outcome`;
- `paper_fill_used_as_label=false`.

No row is silently dropped because it lacks a fill. Unfilled/rejected rows contribute to fillability and opportunity-level expectancy according to the predeclared scoring rule.

## `baseline_scores.jsonl`

For each denominator row and each of the five baselines, store:

- baseline ID/version/config hash;
- opportunity/entry eligibility and reason codes;
- matched candidate/holding-period identity where applicable;
- deterministic random seed ID for `RANDOM_MATCHED_HOLD`;
- counterfactual order/outcome IDs for all four cost scenarios;
- gross/net return, P&L, drawdown contribution, turnover and exposure;
- completeness and missing-data reason.

Random results are summarized across all 1,000 frozen seeds. Individual seeds remain retained; the best seed cannot be selected as the baseline.

## `run_summary.json`

The summary is derived, never authoritative over its source rows. It reports for candidate and every baseline:

- unique official sessions, unique day blocks, symbols and independent opportunities;
- candidate, trade, filled, partial, rejected, canceled, unfilled, and `NO_TRADE` counts;
- gross and net opportunity-level expectancy with day-block confidence intervals;
- closed-trade expectancy as a secondary metric;
- maximum drawdown and time under water;
- win rate and break-even-aware false-positive rate;
- profit factor (undefined, not infinity, when no losses exist);
- turnover, exposure, fill/reject/non-fill rates;
- return concentration by top session, top five sessions, symbol, and regime;
- latency and parameter sensitivity matrices;
- performance by chronological fold, symbol, month, day-of-week, volatility/trend regime, and data classification;
- candidate-minus-baseline paired daily differences and intervals;
- fee/cost components;
- provider availability, freshness, gap, duplicate, correction, and restart metrics;
- deterministic replay parity and all advancement gates;
- trial count and multiple-testing adjustment;
- explicit unavailable metrics and reason codes.

Gross/net expectancy uses all eligible opportunity rows, assigning zero return to a valid `NO_TRADE` and applying the declared treatment for rejection/non-fill. It must not be calculated only over winners, fills, or traded days.

## Independence and concentration

Because multiple ETF opportunities on one date share market shocks, the primary resampling unit is the official session date, not the trade. Report both raw opportunity count and unique day-block count. Same-symbol overlapping candidates are forbidden by this strategy. Cross-symbol simultaneous exposure is scored counterfactually but cannot be treated as four independent observations.

Return concentration fields:

- `largest_positive_session_fraction`;
- `top_five_positive_sessions_fraction`;
- `largest_symbol_positive_fraction`;
- `largest_regime_positive_fraction`;
- net result with the best session removed;
- net result with the best five sessions removed.

Undefined denominators remain null with a reason.

## Restart and exactly-once rules

- Persist the event and opportunity evaluation key before deriving a terminal decision.
- Restart reloads the published/partial journal, verifies hashes, and resumes from the last complete event.
- The identity `(strategy_version, session_id, symbol)` has exactly one primary terminal opportunity.
- Reprocessing identical bytes returns the identical row/hash.
- A different source record or correction creates a new dataset version; it cannot overwrite or double-count the old version.
- Outcome finalization is idempotent and cannot mature from wall time alone; it needs a hashed market-data witness.

## Compatibility with current artifacts

`meta-dataset-v1` may be derived only from conforming candidate/outcome rows and preserves its existing five features: breakout distance, minutes from open, opening-range width, relative volume, and spread. It remains a model-training view, not the primary performance dataset. Historical capture manifests, research reports, and live-shadow aggregate status become referenced source artifacts; they do not substitute for the decision ledger.

## Validation rules

Before a dataset is scoreable:

1. Every manifest and row hash verifies.
2. All preregistered symbol/session denominator cells exist.
3. Event availability is nondecreasing and sources are causal.
4. No mixed feed, duplicate identity, unresolved gap, or unversioned correction exists.
5. Every candidate and feature resolves to exact source IDs/hashes.
6. Every outcome follows its decision and maturity horizon.
7. Every required baseline has a row or explicit not-applicable reason.
8. Paper fills are absent from features and labels.
9. Shadow artifacts report `NO_TRADE` authority, zero provider writes, zero submissions, and no broker/executor dependency.
10. Period roles and criteria hashes predate outcome scoring.

Failure of any rule yields `RESEARCH_BLOCKED`; the validator cannot repair or silently exclude rows.
