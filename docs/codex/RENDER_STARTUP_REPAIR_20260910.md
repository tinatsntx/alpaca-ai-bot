# R57 startup repair work order — 2026-09-10

Status: IMPLEMENTING. No production acceptance is claimed.

## Authorization and isolation

The owner requested "implement the plan" after reviewing the startup repair plan
and Claude's review. This is the separately approved Render startup repair, not
the Astra migration. Work in the clean isolated checkout at
`C:/Temp/aab4-r57-startup-20260910`, based on published/deployed R56
`5f4870bf467b81e7d666ddb4cc19589a09893da1`. Preserve the canonical checkout's
uncommitted Astra changes, its credentials/runtime, and the separate Site.
The historical lane-only restrictions are superseded only for the source-bound
repair, read-only five-session diagnostic, verification and release described here.
All AGENTS.md paper-only, immutable evidence, frozen strategy, executor ownership,
no raw provider export and fail-closed requirements remain binding.

## Bounded behavior changes

- Before the first eligible closed bar, report waiting without creating an empty
  v3 evidence head. An empty result after that boundary is retryable only within
  the existing unconfirmed-absence interval. Preserve two-second arrival grace,
  60-second absence confirmation, fixed gap bounds and immutable candidate expiry.
  Established evidence must never shrink, reset, or lose its verified predecessor.
- A validated same-symbol/feed/interval OHLCV revision creates a durable,
  session-lineage-bound symbol quarantine. Preserve the original bar, both record
  hashes and origins, changed field names and first detection time. Never retain
  raw rejected responses. Numeric Decimal representation differences are duplicates.
- Quarantine survives restart and concurrency, commits before the typed outcome,
  blocks affected entries, and permits verified unaffected symbols to continue.
  Corruption, scope mismatch, missing state and CAS failures remain terminal.
  Post-lock revision never switches candidate: block entries and preserve the
  existing owner-scoped recovery path when execution/exposure may exist.
- Use the next buffer schema and explicitly update receipt verification for it;
  historical v2 evidence remains verifiable but is not a current writable buffer.
  Old code must reject a new-schema buffer. No in-place production migration,
  deletion, alternate-path reset, or recreation of a blocked opportunity.
- Preserve the terminal market-data error through cleanup. Record only bounded
  sanitized diagnostics, separately from timestamp diagnostics; retain existing
  receipt kinds and strict bar-batch/delta schemas and Site wire interfaces.

## Measurement and verification

Compare the last five retained completed official sessions against bounded,
single-session/symbol, fixed-origin IEX raw-bar GETs using only the existing
credential in process memory. No broker/account/order/model requests. Report
overlap, missing coverage and affected symbol-sessions, not a statistical forecast
or reconstructed revision-arrival time. Record available scanner timing and
hybrid health transitions; do not infer a chronic stream failure from bootstrap.

Test empty/wait/retry/confirmed gap and shrink cases, each OHLCV field, Decimal
duplicates, original integrity, changed scope, concurrent first incidents,
crash/restart, quarantine isolation, all-symbol no-trade, post-lock recovery,
rollback rejection, historical receipts, cleanup diagnostics and Site validation.
Run required full unit/offline/coverage, replay, static guard, compile, dependency,
lock/preflight, pinned Ruff/Pyright and source-seal closure/tamper checks. Never
reduce a gate or coverage floor. Record actual outcomes in the append-only report.

## Release and acceptance

Create additive runtime R57 and dynamic r17 with builders/tests, complete source
closure and final release manifest; preserve R56/r16 and all predecessors. R57 is
reserved for this repair. Re-ground the deferred Astra work to the next successor
(expected R58/r18) only in its later separately validated release.

Publish one locally verified commit directly to main using the approved workflow,
preserving hooks. Wait for exact-SHA CI before any deployment; do not cancel it
with another push. Deploy only the existing worker, preserving auto-deploy off,
plan/disk/instance count and schedules. Require a verified idle window and no
existing buffer for the next session that will run the new schema. Leave historical
buffers intact. A same-day R56 rollback after a v3 buffer exists is intentionally
fail-closed; no manual state reset or ignored quarantine is permitted.

Verify normal official-session progress, fresh independent executor/paper-authority
evidence and durable per-symbol decisions. Hosting health does not prove trading;
a valid signal remains required. Production acceptance is PARTIAL until an actual
eligible session verifies the repair. No forced orders, paid model calls, credential
changes, live authority or unrelated scanner/strategy changes are authorized.
