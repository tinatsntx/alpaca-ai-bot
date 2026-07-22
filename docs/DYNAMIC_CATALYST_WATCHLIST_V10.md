# Dynamic Liquid-Catalyst Watchlist V10

Status: `PRE_REGISTERED_SHADOW_ONLY`

This document freezes the first experiment that changes daily symbol selection while retaining the economic entry parent `ORB_30M_EXPIRY_5M_V1`. It does not alter the validated ETF executor, ETF universe, paper risk policy, or production stream.

## Identity and authority

- Strategy: `LIQUID_CATALYST_GAPUP_ORB30_LONG_V1`
- Selection policy: `PREMARKET_LIQUID_CATALYST_WATCHLIST_V1`
- Entry parent: `ORB_30M_EXPIRY_5M_V1`
- Authority: `SHADOW_ONLY`
- Individual-stock paper orders: `DISABLED`
- Shorting and gap-down reversal: `DISABLED`
- Edge claim: `NONE`
- Live money: `STRUCTURALLY_FORBIDDEN`

The four-ETF control (`SPY`, `QQQ`, `IWM`, `DIA`) and all current fixed-fractional paper risk controls are unchanged.

## Point-in-time clock

All durable instants are UTC. Session rendering uses `America/New_York` and an injected, hash-bound Alpaca XNYS calendar snapshot; caller-supplied clock-shaped open/close values are not calendar authority. The observation window is 04:00 through the 09:25 New York cutoff. One immutable per-session freeze claim becomes valid at 09:25 and expires at the exact official regular-session close. A distinct second snapshot for that session is rejected before any competing watchlist or universe artifact is written. Provider events and local availability must both be no later than cutoff; receiving an older provider event after cutoff does not make it causally available.

The premarket reference order is frozen as:

1. midpoint of the latest valid, noncrossed quote whose event is at most five seconds old at cutoff and whose local availability is no later than cutoff;
2. otherwise the last eligible trade at most 60 seconds old, retained for description only when a decision-grade cutoff quote is unavailable;
3. otherwise `NO_WATCHLIST` for that symbol.

The last-trade fallback cannot bypass the independent valid-quote and 20-basis-point spread gate.

## Base-universe gates

Every seed symbol remains in the denominator. Eligibility requires a complete point-in-time record proving exchange-listed established US common stock, approved NMS primary exchange, active, tradable, fractionable, non-OTC, non-ETF/ETN/CEF/preferred/warrant/right/unit, non-leveraged/non-inverse, IPO age at least 60 calendar days, no reverse split in 60 calendar days, and no unresolved corporate action. Security status must be known, normal, and no more than one minute old. Unknown, stale, halted, LULD-constrained, or disconnected status fails closed.

Minimum price is `$10`; trailing 20-session regular median dollar volume is `$100,000,000`; trailing median share volume is `1,000,000`; cutoff spread is at most `20 bps`.

## Gap, volume, volatility, and catalyst gates

- Long gap: `+2.00%` through `+15.00%`, using split-consistent prior official close and the frozen premarket reference.
- Premarket shares: at least `100,000`.
- Premarket dollar volume: at least `$5,000,000`, with complete price/volume lineage.
- Same-time RVOL20: current cumulative 04:00–09:25 volume divided by the median cumulative 04:00–09:25 volume over exactly the immediately previous 20 eligible official sessions. The immutable evidence contains both the full backward official-session eligibility walk and the exact 20 selected volume rows. Every row binds symbol, official session date/hash, exact 09:25 New York cutoff, feed, availability, historical eligibility, cumulative volume, and provider source hashes; a canonical lineage hash binds the current numerator and both historical sets. The current numerator must itself be observed and available no earlier than its exact cutoff. Missing, skipped, duplicated, cross-symbol, mixed-feed, late, hash-mismatched, or older-session-substitution lineage rejects.
- ATR20: arithmetic mean of 20 split-consistent regular-session true ranges divided by the split-consistent prior official close, multiplied by 100; minimum `1.5%`.
- The existing `rolling_relative_volume_v1` remains the distinct post-open breakout-bar feature.
- Materiality is ordinal and frozen to `HIGH=3`, `MEDIUM=2`, `LOW=1`; classifier confidence is separate and has no rank authority.

Catalysts use the exact strict V10 schema. Tier 1 primary sources outrank Tier 2 professional news. Tier 3 social/X data may only warn or reduce confidence; it cannot create eligibility or improve rank. A qualifying positive category is required. Negative, dilutive, rumor-only, social-only, stale, conflicting, unexplained, or macro-only catalysts block the long strategy.

Duplicate updates preserve the original first-availability instant. The latest causally available version supersedes an earlier version; a negative or dilutive correction therefore cannot be hidden by the original positive article. Conflicting latest versions fail closed. A version first available or updated after cutoff cannot enter the snapshot.

## Deterministic rank and Phase A economics

After hard gates, rank lexicographically by source tier ascending, materiality descending, premarket dollar volume descending, same-time RVOL descending, gap descending, spread ascending, and symbol ascending. Select at most five; retain every lower-ranked eligible and rejected symbol.

Phase A remains long-only regular-session ORB30: exactly 30 official-session one-minute bars, first fully closed qualifying post-range bar, five-minute half-open signal expiry, one immutable candidate per symbol/session, no replacement, current quote/spread/freshness checks, existing stop/target/maximum hold, and no overnight position. ORB5 and ORB15 are not part of this trial.

No dynamic-stock size, intent, client order ID, order, cancellation, replacement, or position mutation can be produced by this lane. A future paper canary requires a new signed promotion receipt and a separately registered individual-stock risk policy no greater than the existing `PAPER_CANARY` stage.

## Entitlement and provider truth

The sanitized 2026-07-22 read-only probe establishes IEX real-time coverage and Alpaca Basic behavior. The documented Basic websocket limit is 30. News and screener GET access are available. SIP current/latest is unavailable while SIP data older than 15 minutes is available. Therefore all initial output is labeled `IEX_ONLY` and is ineligible for promotion.

The implemented provider composer is fixed-origin and GET-only. It reads the complete active-US-equity asset response as the audit denominator, then uses raw `1Min` bars for premarket share-volume comparisons and split-adjusted `1Day` bars for regular-session liquidity, prior close, and ATR features. A request whose provider `end` is inclusive ends one microsecond before 09:25 so a bar beginning at the cutoff cannot enter the premarket window. Every symbol's RVOL denominator is its immediately previous 20 causally proven eligible official sessions from the bounded calendar lookback. The persisted eligibility walk proves which intervening sessions were eligible or excluded, so an older eligible session cannot replace a newer one without invalidating the artifact. Fewer than 20 eligible sessions, contradictory IPO-age evidence, missing historical eligibility, or a split in the comparison window rejects the symbol. Raw premarket volumes are never compared across a known split basis change.

The provider-scan audit retains every active-asset seed and every scanner rejection. It is the authoritative full denominator and is paired to the narrower immutable watchlist by session, runtime status, and watchlist artifact hash. The dashboard uses that pair and lets a current blocked scan supersede a stale frozen watchlist.

The direct sequential REST command is deliberately blocked before provider fetch because an on-demand sequence cannot prove that every full-market input was complete and locally available at the exact 09:25 cutoff. Provider-backed operation requires a separately implemented prestaged prefetch plus cutoff-complete capture or stream receipt. Injected deterministic adapters prove composition mechanics only; they are labeled `CONTRACT_ONLY_INJECTED`, cannot self-attest observed evidence, and cannot qualify for promotion. No provider-backed daily watchlist has been frozen in this implementation run.

Alpaca News/Benzinga records are Tier 2 only. A classifier may not relabel them Tier 1. No trusted Tier 1 primary-source ingestion or trusted point-in-time security-master/status resolver is installed yet, so missing evidence fails closed.

Most-actives may only seed candidates after its SIP/time semantics are verified. The market-movers endpoint is never authoritative for a current premarket ranking.

## Known blockers and evaluation

Authoritative initial halt/LULD state, disconnect/resume continuity, full point-in-time security master, Tier 1 catalyst ingestion, and independently corroborated corporate-action availability are not yet provider-validated. Typed unknown-state gates are implemented and contract-tested, then fail closed; individual-stock promotion remains blocked. The live causal cutoff-capture architecture is also not implemented, so scanner composition is ready for further shadow infrastructure work but not active provider-backed shadow validation.

Future outcome scoring is separate from the frozen 09:25 snapshot and compares `NO_TRADE`, `ETF_ORB_30M_CONTROL`, price-only dynamic watchlist, catalyst-required dynamic watchlist, session buy-and-hold, and matched random eligible-symbol baselines under optimistic, base, stressed, and severe costs. Paper fills are operational evidence only. No parameter may be changed after results without a new lifetime-global ledger trial.
