# Basic/IEX Cohort Cutoff Capture V1

Status: `FROZEN_ENGINEERING_CAPTURE_V1`  
Trial: `BASIC_IEX_ESTABLISHED_30_CUTOFF_CAPTURE_V1`  
Registration origin: `HUMAN_DIRECTED_BROADENING_WITH_ENGINEERING_FIXED_COHORT`

## Purpose and boundary

This is a non-performance engineering capture and coverage trial. It was added
in response to the human direction to broaden the scanner beyond a few ETFs.
The exact cohort was fixed by engineering before this trial produced a result;
the human did not enumerate the symbols, and this trial is therefore not
classified as `HUMAN_PRE_REGISTERED`.

“Basic/IEX” describes a Basic-compatible fixed IEX path. The implementation
does not probe account-plan entitlement, so artifacts label plan identity
`BASIC_COMPATIBLE_IEX_UNVERIFIED_PLAN`; they prove the selected IEX feed and
subscription coverage, not the account’s billing tier.

It does not replace, complete, validate, or amend the full-market Dynamic
Catalyst Watchlist V10 trial. It cannot establish an edge, satisfy V10
promotion evidence, create an order, size a position, or reach a broker. The
validated ETF production lane is unchanged.

## Frozen cohort

The denominator is exactly these 30 established U.S. common stocks, in this
order:

`AAPL, ABBV, AMD, AMZN, AVGO, BAC, CAT, COST, CRM, CSCO, CVX, DIS, GOOGL, HD, IBM, JNJ, JPM, KO, LLY, MA, META, MSFT, NFLX, NVDA, ORCL, PEP, PG, TSLA, UNH, WMT`

This is a fixed coverage cohort, not a point-in-time full-market asset
denominator and not a performance-selected universe. ETFs are absent.

## Frozen timestamps and provider path

- Session boundaries come from the Alpaca paper calendar and are interpreted
  in `America/New_York`.
- The premarket observation interval starts at 04:00 ET.
- One fixed-origin websocket connects to
  `wss://stream.data.alpaca.markets/v2/iex`.
- Ambient and system proxy discovery is explicitly disabled for the
  authenticated websocket; credentials travel only to the fixed TLS origin.
- The requested channels are `trades`, `quotes`, `statuses`, and `lulds`.
  `corrections` and `cancelErrors`, which Alpaca acknowledges with trade
  subscriptions, must also cover the exact cohort.
- After authentication and complete subscription acknowledgement, the next
  safe minute boundary plus one minute is the immutable REST/stream handoff.
- GET-only IEX minute bars backfill `[04:00 ET, handoff)`. The socket provides
  event and local-availability evidence through the exact 09:25 ET cutoff.
- The freeze claim is exactly 09:25 ET. A capture cannot freeze before it and a
  new entry-like artifact cannot be created after a fixed session capture
  already exists.
- A dead-owner freeze lock may be recovered only when the exact session has no
  capture artifact and no frozen claim. Ambiguous or live-owner locks fail
  closed.

The capture records both provider event time and local availability time.
Unknown post-auth event types, incomplete acknowledgement, disconnect or
reconnect, clock regression, event-bound exhaustion, incomplete or late
backfill, handoff gaps, post-cutoff inputs, missing quotes, and quotes older
than five seconds at cutoff fail the entire cohort to `NO_WATCHLIST`.

## Frozen preliminary filters and ordering

The capture computes a preliminary engineering shortlist only after the whole
cohort passes capture completeness:

- reference price: latest valid non-crossed IEX quote midpoint;
- quote maximum age at cutoff: 5 seconds;
- maximum spread: 20 bps;
- minimum price: $10;
- gap interval: 2% through 15%, inclusive;
- minimum premarket shares: 100,000;
- minimum premarket dollar volume: $5,000,000;
- maximum shortlist size: 5;
- ordering: premarket dollar volume descending, gap descending, spread
  ascending, symbol ascending.

The price comparison is explicitly the previous IEX daily-bar close, not the
official consolidated close. Premarket volume combines IEX provider minute
bars and raw IEX streamed trades and is preliminary only. Duplicate provider
trade identities are deduplicated and recorded; conflicting identities,
corrections/cancels, or halt/pause status prevent preliminary eligibility.
The feed does not provide a sequence-continuity proof.

Security-master eligibility, point-in-time corporate actions, catalysts,
same-time RVOL, ATR, full-market denominator coverage, and V10 promotion gates
are not evaluated. Accordingly:

- `capture_shortlist_is_full_v10_watchlist = false`
- `v10_watchlist_status = NO_WATCHLIST`
- `full_market_v10_trial_status = BLOCKED_SEPARATE_TRIAL`
- `full_v10_comparable = false`

## Authority

- `ADAPTIVE CHAMPION: NO_TRADE`
- `STRATEGY EDGE: NO_EDGE_CLAIM`
- `AUTHORITY: SHADOW_ONLY`
- `INDIVIDUAL STOCK PAPER ORDERS: DISABLED`
- `BROKER CLIENTS: 0`
- `ORDER INTENTS: 0`
- `CLIENT ORDER IDS: 0`
- `SUBMISSIONS/CANCELLATIONS/REPLACEMENTS: 0`
- `POSITION MUTATIONS: 0`
- `LIVE-MONEY EXECUTION: STRUCTURALLY FORBIDDEN`

The capture reads credentials only from the explicitly selected private local
environment file. Ambient credential variables are not merged. Credential
values, `.env`, `x application.txt`, and raw provider payloads are excluded
from manifests and capture artifacts.

## Result and promotion semantics

The trial registration is appended to the lifetime-global experiment ledger
before its first provider-backed result as `NOT_EVALUATED`. Daily outcomes,
including `NO_WATCHLIST`, are retained separately as immutable,
content-addressed runtime capture artifacts; runtime code cannot modify the
tracked registration ledger. Results may describe engineering coverage and
causal capture reliability only. They cannot validate V10 performance, promote
a strategy, or authorize paper or live orders.

The 2026-07-23 cutoff had already passed when this implementation was
completed, so no same-day provider-backed success is claimed. The next
official session must produce the first operational result through the
automatic premarket task.
