# Dynamic Watchlist Evaluation Dataset Schema V10

Status: preregistered, shadow-only, no edge claim.

## Immutable input tables

### `provider_scan_audit`

One content-addressed record per attempted provider scan. This is the authoritative full `ACTIVE_US_EQUITY_ASSETS` denominator, including symbols rejected before a causal watchlist observation can be constructed. It binds the session and 09:25 cutoff, sanitized entitlement, capture architecture/classification, GET request and payload hashes, every seed symbol, scanner-level rejection reasons, observation count, runtime receipt status, and paired watchlist hash when one exists. A strict latest pointer is hash-verified. A current `BLOCKED` provider audit supersedes an older frozen watchlist in the dashboard. Contract-only injected callbacks attest only scanner-owned counters; their external side effects are explicitly not attested.

### `eligible_universe_snapshot`

One row per symbol for which the provider composer could construct a causal watchlist observation. Primary key: `(selection_policy_id, session_date, symbol)`. It is a hash-paired subset of `provider_scan_audit`, never the full provider denominator by itself. Required lineage includes UTC observation/availability timestamps, source/feed identity, entitlement hash, asset/security-master evidence, IPO age, corporate-action state, halt/LULD/security status and freshness, prior official close, quote/trade reference provenance, median regular share/dollar volume, all premarket measurements, ATR20 lineage, every catalyst record ID/hash/timestamp, and every rejection reason. Same-cutoff RVOL20 stores the current numerator cutoff/source hashes, the full backward official-session eligibility walk, and exactly the immediately previous 20 symbol-bound eligible volume rows containing official session date/hash, exact 09:25 New York cutoff, feed, historical eligibility and availability, cumulative shares, and source hashes. A canonical lineage hash binds the current numerator and both historical sets. Validation recomputes the newest eligible set from the walk, so omission of a newer eligible session in favor of an older one rejects. Missing coverage and split-basis changes reject rather than silently substituting incomparable volume. Rejected and lower-ranked observation rows are permanent members of this subset, while earlier scanner rejections remain in `provider_scan_audit`.

### `watchlist_snapshot`

Primary key: content SHA-256. Binds the universe snapshot hash, official calendar name/version/source/calendar hash/session hash/early-close state, 04:00/09:25 New York window rendered as UTC, feed/entitlement, selection manifest hash, raw lexicographic rank components, complete rank, selected flag, top-five membership, source revision, and zero execution-authority receipt. An immutable per-session pointer prevents replacement by a second run. It contains no post-cutoff news, price, official opening auction, return, or fill outcome.

### `shadow_decision`

Primary key: `decision_id`, with `(watchlist_sha256, symbol, session_date)` retained as the indexed scope so multiple timestamped decisions cannot overwrite one another. Required fields include exact event IDs/source hashes available at decision time, actual evaluation timestamp, fully closed bar timestamp, fixed opening-range bounds, immutable first-candidate identity, signal creation/expiry, quote/spread/freshness, rolling-five breakout volume, regime, security-status state, confidence status, action (`COUNTERFACTUAL_LONG` or `NO_TRADE`), reason codes, normalized counterfactual order, fixed parent stop/target/hold, and zero broker/intents/submission counters. `evaluate_and_publish_dynamic_shadow` evaluates and atomically publishes the immutable content-addressed decision; identical retries are idempotent and conflicting bytes for the same identity are rejected. When a selected symbol has no decision-grade quote, the record retains every causal bar input, records `missing_decision_grade_quote`, and persists `NO_TRADE` with no intended order.

### `watchlist_outcome`

Stored separately after maturity. Binds the watchlist and decision hashes. It may add actual official opening gap, conservative counterfactual fill/partial-fill/non-fill, halt/gap-through-stop outcomes, exit path, fees/cost scenario, gross/net P&L proxy, return, adverse/favorable excursion, latency, and data-quality completeness. Outcome records may never rewrite a universe or watchlist snapshot.

## Evaluation rows and baselines

Every chronological evaluation session contains:

- `NO_TRADE`;
- `ETF_ORB_30M_CONTROL`;
- `DYNAMIC_WATCHLIST_ORB30_PRICE_ONLY`;
- `DYNAMIC_WATCHLIST_ORB30_CATALYST_REQUIRED`;
- applicable session buy-and-hold benchmarks;
- matched random eligible-symbol/holding-period baselines.

Each is evaluated under the frozen optimistic, base, stressed, and severe cost scenarios. Required aggregate fields are independent opportunity count, trade/NO_TRADE/rejection counts, gross/net expectancy, maximum drawdown, win rate, profit factor, return concentration, false-positive rate, latency sensitivity, parameter sensitivity, regime results, symbol/sector/catalyst concentration, effective sample size, lifetime experiment count, and multiple-testing-aware statistics when computable.

## Integrity rules

- Store UTC; render sessions in `America/New_York` from the official calendar.
- Require event time and actual/modeled availability time; never backdate a late REST response.
- Treat direct sequential on-demand REST as cutoff-incomplete; provider-backed shadow validation requires prestaged, cutoff-complete capture evidence.
- Label injected deterministic adapters `CONTRACT_ONLY_INJECTED`; they prove mechanics only and cannot qualify for promotion.
- Reject mixed IEX/SIP evidence and label IEX-only datasets promotion-ineligible.
- Keep research, validation, and untouched out-of-sample periods disjoint and immutable.
- Preserve failed/abandoned trials and all candidate denominators.
- Paper fills are operational evidence, never alpha labels.
- Missing halt/LULD, corporate-action, asset, catalyst, quote, or volume lineage yields explicit `NO_TRADE`/`NO_WATCHLIST`, not imputation.
- No automatic promotion or live-money route exists.
