# Preregistered research protocol

## Question and initial scope

Can a single deterministic opening-range momentum rule on liquid unleveraged ETFs produce stable positive incremental utility after realistic costs, and can a bounded sentiment meta-label improve it without originating trades?

Research universe: `SPY`, `QQQ`, `IWM`, `DIA`. Initial paper symbol: one symbol, `SPY`, after current asset/fractionability verification. No symbol mining, leveraged products, shorts, extended hours, or additional strategy family is authorized.

## Strategy preregistration

The opening range uses the first configured regular-session minutes and only closed bars. A long candidate requires all of:

- an official regular session and a completed opening range;
- a later closed bar above the range high plus the declared buffer;
- buffer incorporating tick/spread and volatility units;
- known-at-decision relative volume above its fixed threshold;
- allowed volatility/regime state;
- fresh quote, bounded spread, no halt, no sequence gap/correction conflict;
- decision time before the fixed entry cutoff;
- no existing/pending same-symbol exposure;
- declared stop, profit, and time/session exits.

The first closed post-range bar above the threshold anchors the one preregistered opportunity for that symbol/session. Later bars cannot replace it with a more favorable candidate after subsequent prices are known. A later quote may supply the first decision-grade spread/features for that same anchor. The event that completes a feature cannot also fill the resulting signal; earliest modeled fill is a later event. Missing inputs produce no candidate.

## Controls

Every evaluation includes:

1. `NO_TRADE`;
2. session benchmark;
3. deterministic price-only parent;
4. frozen champion;
5. exactly one bounded candidate/change.

The sentiment comparison is incremental: identical price candidate/risk/cost stream with and without the sentiment adjustment. Sentiment may only veto, reduce participation to an allowlisted fraction, or abstain. Provider outage is an abstention/gap, not a favorable exclusion.

## Point-in-time data and labels

Every canonical `EventEnvelope` records exchange/provider-received/ingested/available timestamps; provider and feed; optional sequence/deduplication/symbol fields; payload checksum; run/session IDs; code version; config and risk-policy hashes; optional strategy/model/prompt identifiers; and retention/redaction class. Live paths allow only `iex` or explicitly entitled real-time `sip`; `delayed_sip` and silent fallback are rejected. Historical `capture-history` is narrower and accepts only `iex`.

The separate `RunManifest` carries the fuller per-run strategy/model/prompt and scheduler lineage and is unit-tested for canonical hashing and redaction. The current read-only shadow records scoped run/config/risk/strategy/model identifiers on its event context, but it does not yet attach the full `RunManifest` to every event. The test-only execution-plumbing runner is not an autonomous strategy runner and does not change that research limitation. This document therefore does not claim a per-event full-manifest hash.

Universe membership, session calendar/early closes, asset attributes, and corporate actions are point-in-time inputs. Corrections create a new dataset version. Labels mature strictly after their horizon using immutable market data. All eligible, rejected, vetoed, reduced, abstained, and counterfactual decisions are retained. Executed-only sampling and paper-fill alpha labels are forbidden.

The implemented credential-gated manual `capture-history` v3 command and library build one-session replay fixtures from the official calendar and bounded Alpaca history. Capture is IEX-only; SIP is deliberately excluded because raw quote volume can exceed the fixed source bound. One-minute bars cover the completed session using `adjustment=raw`, matching raw quotes. Five-second quote buckets cover the full official session. Feature events invoke the exact `live_shadow.derive_causal_features` rolling-five function over each causal closed-bar prefix and carry complete source event IDs and record hashes; no separate synthetic formula exists. A later download cannot recover original delivery time, so capture schema `alpaca-historical-capture-v3` records `historical-reconstruction-fixed-latency-v3`. Every artifact remains `HISTORICAL_RECONSTRUCTION_ONLY`; it is not live observation and still needs point-in-time universe/corporate-action evidence and robustness analysis before promotion.

Installed Nightly uses a separate adjacent scalable transport. The complete 2026-07-20 fixed-universe backfill verifies SPY, QQQ, IWM, and DIA. DIA supplies provider-backed normalization evidence with 283 observed and 107 imputed bars, maximum run 6, and 27.43% imputation inside the 120-total/10-consecutive/30% transport bounds. Every derived interval is marked imputed, delayed until absence confirmation, and excluded from required candidate dependencies and outcome marks; it cannot turn unavailable market evidence into a favorable research row. The resulting exact dataset retained all four no-candidate sessions and zero observations, so no model mutation, evaluation, promotion, or edge claim followed.

A July 21 SPY response included a minute bar beginning exactly at official close. Provider recapture now verifies the adjacent transport's half-open boundary: 390 bars were accepted from 391 provider-response bars and the exact `2026-07-21T20:00:00Z` close-start interval was excluded and receipted. Fixture SHA-256 `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and manifest SHA-256 `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c` bind 1,606,132 raw quotes, 4,680 selected quotes, 5,843 replay events, zero provider writes, and zero orders. The immediately prior attempt failed safe because a frozen capture implementation file changed while its long read was running; discarding it preserved integrity and does not indicate a provider/data defect.

Chronological splits use purge and embargo around label horizons. A sealed audit set is accessed only by the bounded evaluator and records access.

## Cost and execution scenarios

Evaluate optimistic, base, stressed, and severe scenarios with explicit spread, adverse slippage, latency, partial/non-fill, rejects, timeout/cancel races, stale gaps, halts, and early close behavior. Report turnover, capacity proxy, exposure, drawdown, tail loss, fill ratio, reject/ambiguity rate, reconciliation errors, and operational availability alongside strategy metrics.

The implemented offline `research` command applies these declared scenarios to one or more immutable replay fixtures through the production strategy/risk/intent path. It appends the trial before calculating results, derives stop/target/time exits from later market observations, uses a conservative stop-first rule for ambiguous same-bar exits, and writes a content-addressed report. Fixture-backed weekly execution wraps the same evaluator in a leased idempotent slot. This validates research mechanics only; a small synthetic fixture, a completed command, or a favorable scenario is not sufficient edge evidence.

The implemented meta-dataset builder converts strictly chronological immutable sessions into canonical observations only after the deterministic outcome horizon has matured. Its five fixed numeric features are available at decision time; the label and return come from later immutable market data under the base execution scenario; lineage is hashed; and any duplicate, order violation, feature leak, or immature outcome rejects the dataset. Complete zero-candidate sessions are counted without emitting rows, while multi-candidate sessions are rejected, so the dataset cannot silently select only trade days. Fixture-backed nightly execution wraps this builder in a leased idempotent slot and never mutates a model.

The implemented bounded logistic meta-labeler accepts only strict pre-decision features and mature immutable-market outcomes. It uses purged chronological splits, training-only normalization, a fixed seed and four-trial grid, and immutable JSON artifacts. It can only output `ACCEPT`, `VETO`, an allowlisted `REDUCE`, or `ABSTAIN`; it cannot originate a trade or increase participation. Observation-backed weekly execution runs exactly those four trials, either alone or alongside the one fixture research trial, but leaves the resulting artifact in the research plane with no automatic registration or promotion. No qualifying historical dataset has been used to support promotion.

## Multiple testing and evidence gates

- Fixed seed and immutable dataset snapshot per experiment.
- Trial is appended before metrics are calculated; failures count.
- One change from parent per candidate.
- Bounded parameter grid, candidate count, model family, and provider budget.
- Chronological folds, bootstrap/stability intervals, regime/symbol/time slices, cost stress, and a multiple-testing/CSCV diagnostic.
- Minimum 60 out-of-sample sessions before promotion evidence.
- Positive stressed incremental utility is required; a favorable optimistic result is insufficient.

No threshold, cost assumption, test, or gate may be weakened after seeing results. If the evidence does not support an edge, the result is `PLATFORM_VALIDATED_NO_EDGE` and champion remains `NO_TRADE`.
