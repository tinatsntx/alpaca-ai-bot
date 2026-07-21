# Strategy specification: opening-range momentum with causal context gates

Document status: `FROZEN_V1`  
Registration origin: `HUMAN_PRE_REGISTERED`  
Registration recorded at: `2026-07-21T17:35:19.018904Z`  
Strategy ID: `ORB_30M_EXPIRY_5M_V1`  
Research status: `PRE_REGISTERED_EXPERIMENT`  
Edge status: `NO_EDGE_CLAIM`  
Strategy version in code: `FROZEN_V1`  
Deterministic execution policy: `ORB_30M_EXPIRY_5M_V1` (registered, not activated)  
Adaptive-model authority: `SHADOW_ONLY` until qualified  
Broker writes during replay/shadow: `DISABLED`  
Live-money execution: `FORBIDDEN`

This document freezes the economic hypothesis and the intended decision rules under `HUMAN_PRE_REGISTERED` before a new qualifying performance result is viewed. It does not activate a canary or scheduler, authorize an immediate paper order, or establish an edge. Fixed machine gates may advance registered research states without recurring human approvals, but execution still requires the one-time credential/bootstrap enablement and every applicable immutable gate. Any parameter change creates a new strategy version and a separately registered trial in the lifetime-global experiment ledger; it cannot overwrite this version after outcomes are viewed. Failed and abandoned trials remain in that append-only ledger.

## Hypothesis

For liquid, unleveraged US equity ETFs, the first upside break above the first 30 regular-session minutes may have positive intraday expectancy when all of the following are known at decision time: the breakout is confirmed by a fully closed one-minute bar, a causal quote is fresh and tight, the breakout bar's volume is elevated relative to its prior five bars, and the five-bar close-to-close move ending at that bar is positive. The candidate is long-only, fixed-risk, intraday, and must remain profitable after conservative spread, slippage, latency, non-fill, partial-fill, rejection, and fee assumptions.

The proposed strategy is the context-gated rule above. `PriceOnlyOpeningRangeStrategy` is its simpler deterministic momentum parent and must be evaluated separately. Sentiment and the bounded meta-labeler are overlays, not part of this initial hypothesis. They may only preserve, veto, or reduce an already existing candidate and cannot originate or enlarge one.

Current lineage is only partially repaired. Credentialed live shadow and deterministic replay construct the context-gated strategy and label its model context `CONTEXT_GATED_ORB_FROZEN_V1`; the prior `PRICE_ONLY_CONTROL_V1` mislabel is fixed. The older aggregate offline research engine still substitutes the price-only parent, however, so its output is not evidence for the context-gated candidate. The candidate, price-only strategy, and optional model/overlay must retain distinct IDs, and every qualifying evaluator must prove exact manifest parity.

## Tradable research universe

- Research allowlist: `SPY`, `QQQ`, `IWM`, `DIA`.
- Each historical session must carry point-in-time evidence that the symbol was active, a US equity ETF, unleveraged, tradable, and fractionable at the decision timestamp.
- Each live-shadow run observes exactly one allowlisted symbol. Multi-symbol conclusions require separately journaled symbol/session opportunities and day-blocked analysis because the ETFs are correlated.
- Strategy-driven paper, if later approved, begins with one explicitly selected symbol and one position maximum.
- Options, crypto, shorts, leverage, inverse/leveraged ETFs, individual stocks, extended hours, and overnight positions are outside this specification.

Current code enforces the four-symbol research ceiling in `alpaca_bot/strategy.py:39,103-130` and the paper universe in `alpaca_bot/config.py:23,262-275`. The allowlist does not prove historical eligibility; that evidence is still required per session.

## Required inputs and point-in-time sources

| Input | Source | Timestamp used by the decision | Required behavior |
| --- | --- | --- | --- |
| Official session, open, close, early-close flag | Versioned Alpaca official calendar response | Local `available_at_utc` of the calendar record; session instants stored in UTC | Missing or ambiguous calendar produces `NO_TRADE` |
| Symbol eligibility | Point-in-time asset/universe snapshot from the approved read-only provider | Snapshot `available_at_utc`, no later than decision | Inactive, non-ETF, leveraged, nontradable, nonfractionable, unknown, or stale produces `NO_TRADE` |
| One-minute regular-session OHLCV bars | Exact declared Alpaca feed (`iex` for historical capture; `iex` or explicitly entitled `sip` for live shadow) | The later of provider delivery and local ingestion; bar is usable only after its end and availability | Mixed feeds, missing minutes, corrections without a new dataset version, overlap, or gaps fail the session |
| Bid, ask, and displayed sizes | Same exact feed as bars | Quote `available_at_utc`; exchange event time remains separate | Crossed/invalid quote, age over 5 seconds, spread over 20 bps, or feed mismatch produces `NO_TRADE` |
| Relative volume | Deterministic calculation from the newest closed one-minute bar and the preceding five closed bars | Availability of the newest source bar | No substitution when six causal bars are unavailable; value must be at least `1.25` |
| Short-term regime | Deterministic five-bar close-to-close move | Availability of the newest of six source bars | `risk_on` means move at least `+5 bps`; other derived states produce `NO_TRADE` for this version |
| Halt/LULD or equivalent tradeability state | Versioned provider/exchange condition record | Record availability at or before decision | Unknown or halted produces `NO_TRADE`; this input is not yet present in the current research event schema |
| Cost policy | Immutable run manifest | Available before any trial metric is calculated | Optimistic, base, stressed, and severe assumptions must all be scored |
| Optional sentiment/meta decision | Immutable, strict-schema research record | Its own availability, no later than candidate decision; expiry not passed | Absent means price-only control; it cannot create, reverse, or enlarge the candidate |

Historical retrieval time must never be presented as historical availability. The current capture explicitly reconstructs bars at bar end plus 250 ms and quotes at exchange time plus 100 ms under `historical-reconstruction-fixed-latency-v2`; these are assumptions to stress, not observations.

## Timestamp semantics

All stored instants are UTC. America/New_York is used only to render the official exchange session.

- `exchange_timestamp`: provider-reported market time.
- `provider_received_at`: the first provider/client receive instant when actually observed.
- `ingested_at`: local normalization instant.
- `available_at`: the first instant the complete normalized record could have been used. It must be no earlier than all source availability instants.
- `observed_at_utc` on a candidate: the end of the immutable first breakout-confirming bar.
- `available_at_utc` on a candidate: the later decision quote's availability time.
- `decided_at_utc`: identical to the decision event availability in deterministic replay/shadow.
- `outcome_matures_at_utc`: the fixed stop/target/time/session horizon, never an execution fill time.
- `outcome_finalized_at_utc`: the first later instant at which immutable market data make the outcome score complete.
- `opening_range_start`: the official regular-session open from the versioned exchange calendar.
- `opening_range_end`: exactly `opening_range_start + 30 minutes` in market/event time.
- `signal_created_at`: the causal close timestamp of the immutable first qualifying breakout bar.
- `signal_expires_at`: exactly `signal_created_at + 5 minutes` in market/event time.

A bar can be used only when `bar.end_at <= decision_event.available_at`. An incomplete bar is never usable. No quote, bar, sentiment result, feature, or model result may be used before its own availability timestamp. A later event cannot replace the first breakout anchor with a more favorable bar.

## Entry rule

For each symbol/session, use the official regular-session calendar in `America/New_York`; never infer the session boundary from local machine time. Store the resulting instants in UTC.

1. Set `opening_range_start = official_regular_session_open` and `opening_range_end = official_regular_session_open + 30 minutes`.
2. Build the range from complete one-minute source bars whose event intervals begin at or after `opening_range_start` and before `opening_range_end`. Thus the final range bar begins one minute before `opening_range_end` and may contribute only after it closes exactly at range completion.
3. Require the opening-range source bars to be contiguous and available. Set `opening_high` to their maximum high and `opening_low` to their minimum low.
4. Set the long breakout threshold to `opening_high * (1 + 2/10000)`.
5. A candidate can be created only after range completion. The first fully closed one-minute bar whose interval begins at or after `opening_range_end`, whose close exceeds the threshold, whose relative volume is at least `1.25`, and whose frozen derived regime is `risk_on` becomes the immutable anchor. The relative-volume and regime features are frozen to source bars ending no later than the anchor; every source record must actually be available by the later candidate decision timestamp. Modeled or observed delivery after the bar close delays decision eligibility but does not move `signal_created_at` or extend expiry.
6. Set `signal_created_at` to that qualifying bar's causal close timestamp and `signal_expires_at = signal_created_at + 5 minutes`. Its valid interval is exactly `[signal_created_at, signal_expires_at)`. The five minutes use market/event timestamps, never process runtime or wall-clock delay.
7. The decision-grade quote may be the first causal quote available at or after `signal_created_at`, including at the same timestamp only when independent availability ordering proves that the completed anchor and all frozen features were already usable. Ambiguous equality fails closed. The quote must match the symbol/feed, be valid, be no more than 5 seconds old, and have spread no greater than 20 bps. An entry may be created only when every required input is available and `signal_created_at <= decision_timestamp < signal_expires_at`, before the official session close.
8. If all input, liquidity, model, session, and risk requirements become satisfied during the valid interval, the first such decision emits one long counterfactual intended order. Otherwise, at expiry, record one terminal `NO_TRADE` with the accumulated typed reasons.

There is at most one candidate and one terminal opportunity per symbol/session. The first qualifying bar permanently owns the identity and expiry. A later bar may not replace it, improve its reference price retrospectively, refresh its volume or regime features, restart the clock, erase a failed liquidity/spread observation, or create a second opportunity. Later causal quotes may satisfy the original candidate's quote, spread, and freshness requirements before expiry; every earlier failure remains in the immutable journal.

The earlier repository conflict is resolved normatively by the human-preregistered specification: `30 minutes` means the opening-range duration after official open, not an entry cutoff measured before close. Any code path retaining another meaning is nonconformant and its performance output is inadmissible until corrected and replay-tested. This is a research-plane requirement, not an executor change.

## Intended entry economics and sizing

- Side: buy only.
- Order type for counterfactual scoring: marketable market order.
- Gross reference entry: the first eligible later quote's ask.
- Base research notional: `$100` per opportunity.
- Fractional quantity: `approved_notional / conservative_entry_fill_price`, rounded down to the configured `0.000001` share step.
- A symbol must be fractionable; otherwise `NO_TRADE`.
- Strategy code proposes the base notional only. The independent risk layer may reduce or reject it but may never increase it.
- Maximum concurrent positions: one.
- Maximum gross notional for this research version: `$100`.
- Maximum leverage: `1.0`; cash, not margin buying power, is the limiting resource.

If admitted to the initial deterministic paper canary after one-time bootstrap and every machine gate, sizing uses the separately content-addressed V8 policy: 0.10% effective-equity risk per trade, 2% per-position and total-gross caps, 0.10% total/cluster open-risk caps, a 0.25% hard daily-loss gate, and one position. No research result may weaken these limits. The maximum `$25` command remains separate and test-only for broker-plumbing validation.

## Exit rule

Exit thresholds are frozen from the conservative modeled entry reference:

- stop loss: entry reference minus `40 bps`;
- take profit: entry reference plus `80 bps`;
- time exit: 60 minutes after the decision;
- session exit: official close;
- effective scheduled exit: the earlier of the time exit and official close.

The first observed stop, target, time, or session trigger controls. If one bar contains both stop and target, score the stop first. A counterfactual exit uses a later event, the bid side, and the same declared latency/slippage/fee scenario. Partial entry fills exit only the filled fraction. An unfilled or rejected entry never creates exposure. No position may remain overnight.

## Confidence and model behavior

The deterministic strategy has no calibrated probability. Its confidence field is therefore null with the literal status `UNSCORED_RULE_BASED`, never an invented numeric score. The binary result is `ELIGIBLE_CANDIDATE` or `NO_TRADE` with reason codes.

A later meta-labeler may emit a calibrated probability only after its own frozen historical and shadow gates pass. Its allowed actions remain `ACCEPT`, `VETO`, `REDUCE` to `0.25`, `0.50`, or `0.75`, and `ABSTAIN`. It cannot increase size above `1.0`. Until then, the applied action is `ABSTAIN` at factor `1`, and all model probabilities are research-only.

## `NO_TRADE`, stale, missing, and duplicate behavior

Every symbol/session receives exactly one terminal opportunity decision, including sessions with no candidate. The reason-code vocabulary must include the current strategy outcomes plus the new expiry/data controls:

- `baseline_no_trade`
- `symbol_outside_research_universe`
- `outside_official_entry_window`
- `missing_closed_bars`
- `opening_range_incomplete`
- `opening_range_gap`
- `no_post_range_closed_bar`
- `no_breakout`
- `awaiting_later_event`
- `signal_expired`
- `decision_event_quote_mismatch`
- `quote_stale`
- `spread_too_wide`
- `missing_context_feature`
- `relative_volume_too_low`
- `regime_blocked`
- `asset_eligibility_unknown`
- `halt_status_unknown_or_halted`
- `data_gap`
- `duplicate_or_correction_ambiguous`
- `no_exit_window`
- `risk_rejected:<typed_reason>`

Exact duplicate event IDs fail the run; they are not counted twice. Semantically identical provider records with different IDs must be collapsed by a versioned deduplication key before strategy evaluation. Conflicting duplicates, out-of-order availability, sequence gaps, mixed feeds, or corrections without explicit version lineage fail the affected session. The stable candidate identity is derived from run, strategy/version, symbol, side, and the first anchor event; later quotes cannot create multiple candidates. A restart must recover the same opportunity/candidate identity and cannot emit another decision.

## Market-hours and overnight policy

- Official regular session only, including versioned early closes.
- No premarket or after-hours inputs may trigger an opportunity.
- No candidate before `opening_range_end`; no entry before `signal_created_at`, at or after `signal_expires_at`, or at or after official close.
- All counterfactual exposure closes by the official session close.
- Provider outage, closed market, stale data, or incomplete session is a recorded `NO_TRADE`/failed-data opportunity, not an exclusion from the denominator.

## Frozen parameters; no optimization authorized

| Parameter | Frozen V1 value | Current implementation status |
| --- | ---: | --- |
| Bar interval | 1 minute | Policy-frozen; every qualifying bar must be fully closed |
| Opening range | 30 minutes from official regular-session open | Policy-frozen; implementation parity must be demonstrated |
| Opening-range inclusion | Source-bar interval start in `[official open, official open + 30 minutes)` | Policy-frozen |
| Breakout buffer | 2 bps | Implemented |
| First eligible signal bar | First fully closed qualifying 1-minute bar beginning at or after range end | Policy-frozen; boundary parity must be demonstrated |
| Signal-to-decision expiry | 5 market/event minutes; interval `[created, expires)` | Policy-frozen; exact expiry is ineligible |
| Candidate count | Maximum 1 per symbol/session | Policy-frozen; replacement and clock restart forbidden |
| Quote maximum age | 5 seconds | Implemented |
| Feature maximum age at decision | 5 minutes | Implemented; feature must also be frozen to the exact anchor's causal bar prefix |
| Maximum spread | 20 bps | Implemented; fixed risk layer is looser at 25 bps, so strategy's 20 applies |
| Relative-volume lookback | prior 5 plus current bar | Implemented in shared feature function |
| Minimum relative volume | 1.25 | Implemented |
| Regime lookback | 5 close-to-close intervals from 6 bars | Implemented |
| Risk-on threshold | +5 bps | Implemented |
| Allowed derived regime | `risk_on` | Code also lists `trending`, but the shared derivation never emits it |
| Stop | 40 bps | Implemented |
| Target | 80 bps | Implemented |
| Maximum holding period | 60 minutes | Implemented |
| Base notional | $100 | Implemented for research reference |
| Quantity step | 0.000001 share | Fixed risk default |
| Maximum positions / gross | 1 / $100 | Fixed bounded profile |
| Historical feed | IEX | Implemented |
| Historical bar adjustment | raw | Implemented |
| Historical availability assumptions | bar +250 ms; quote +100 ms | Implemented, reconstructed only |
| Historical quote sampling | first quote per fixed 5-second bucket | Implemented |

No value in this table may be selected based on untouched test or shadow outcomes. The sensitivity grid in `ADVANCEMENT_CRITERIA.md` diagnoses fragility only; it cannot select a replacement value. Any comparison involving another opening range (including 5, 15, or another 30-minute interpretation), another expiry, filter, or threshold is a separate preregistered trial in the lifetime-global experiment ledger. Its failed or abandoned result may not be deleted.

## Required baselines

1. `NO_TRADE`: zero exposure, turnover, and return.
2. `BUY_HOLD_SESSION`: buy `$100` at the first decision-grade quote after official open and sell at the final decision-grade quote before official close, with the same costs. Report only where the feed covers both endpoints.
3. `RANDOM_MATCHED_HOLD`: deterministic preregistered random entry times drawn before outcomes from eligible times, matched by symbol/session, notional, holding-period distribution, session constraints, and execution scenario. Use 1,000 frozen seeds and never pick the best seed.
4. `PRICE_ONLY_ORB`: the same 30-minute opening range, first anchor, later quote, exits, and costs without relative-volume or regime gates. This is the simple momentum parent and is currently implemented as `PriceOnlyOpeningRangeStrategy`, subject to proving V1 parameter parity.
5. `SIMPLE_RANGE_MEAN_REVERSION`: research-only long baseline. After the 30-minute range, in a point-in-time `range_bound` regime, anchor the first closed bar at least 5 bps below its preceding five-bar mean. At a later fresh/tight quote, buy only if the frozen mean is above ask; stop 40 bps below ask, target the frozen mean, and exit after 60 minutes or at close. One opportunity per symbol/session. This baseline is not implemented and cannot be promoted as part of this hypothesis.

Every baseline uses the same session population, feed, timestamp rules, opportunity denominator, notional, fees, and optimistic/base/stressed/severe execution scenarios. A strategy is not credited for avoiding sessions that a baseline was forced to include; `NO_TRADE` decisions remain explicit rows.

## Current disposition

The research strategy specification is `FROZEN_V1` and the experiment is `PRE_REGISTERED_EXPERIMENT` under `HUMAN_PRE_REGISTERED`. The 30-minute official-session range, fully closed one-minute anchor, five-minute half-open validity interval, and no-replacement rule are no longer tunable within V1. Deterministic replay and read-only shadow validation are authorized after the implementation demonstrates exact V1 parity and required boundary tests.

Registration does not claim an edge and does not activate any Alpaca paper order, canary, or scheduler. Missing halt input, offline evaluator parity, full evaluation ledger, and absent baseline generators remain framework or evidence limitations; they do not reopen the frozen choices. The deterministic policy is registered; the adaptive model remains `SHADOW_ONLY`; strategy-edge claim is `NONE`; broker writes remain disabled in replay/shadow; live-money execution remains structurally `FORBIDDEN`. Fixed machine gates may progress automatically when their immutable evidence passes, while any broker-capable use still requires the one-time credential/bootstrap enablement and its existing paper-only controls. The separate owner-scoped maximum-$25 broker-plumbing lifecycle remains independent and may run only under its explicit paper-validation command and safety gates.
