# Startup-only market-data recovery — September 14, 2026

Status: PRE-SEAL REPORT — local correction implemented; release checks pending.

## Scope and identities

Owner requested "fix it" at 2026-09-14T14:24:55Z. Candidate checkout is
`C:/Temp/aab4-market-recovery-20260914`, based on immutable committed startup
repair `b315d56e70967f375a1b417e2ffe2c1426c12224` (R57/r17).
Production remains `5f4870bf467b81e7d666ddb4cc19589a09893da1` (R56).
The canonical migration checkout, its R58/R59 commits and dirty Phase 16 work,
and the companion Site were not edited. No future provider/model migration is
included in this candidate.

The owner explicitly approved the separate startup-only release at
2026-09-14T14:42:58Z. R61-over-R57 preparation is authorized, with full local
gates, direct-main publication, exact-SHA CI and the unchanged worker cutover
conditions. This report is frozen into the source seal before final gate runs;
subsequent content-addressed release receipts record their actual results.

## Current production diagnosis

Disk/startup recovery succeeded, but the September 14 trading session subsequently
failed closed. At 14:26:32 UTC the hash-verified current receipt was revision 11,
`BLOCKED_SAFE`, `ProductionSessionMarketDataError`, with boundary
`BEFORE_STACK_FACTORY_INVOCATION`, stack construction `NOT_STARTED`, and zero
broker mutations. One historical candidate lock was no longer selected, and
three symbols remained. The earlier 14:23 SQL observation recorded no executor
lease, no current-run intents or nonbusted fills, and no unresolved intents.
Those are local ledger observations, not independent broker-position proof.

A bounded read-only health watcher observed the natural watchdog retry; it did
not trigger one. Hash-verified health at 14:30:30.101655 UTC recorded
`REST_BAR_FALLBACK_PERSIST_FAILED` and
`REST_BAR_PERSIST_SESSIONMARKETCONFLICT`. At 14:30:30.190854 UTC cleanup replaced
that evidence with `COORDINATOR_CLOSED` and null error code. Thus the caught path
is REST persistence/reading of the durable buffer. The exception message and
inner cause chain are not persisted by R56; do not claim which specific conflict
condition fired, or assume all current failures are provider revisions.

The current writable buffer is `iex-session-event-buffer-v2`. All 209 stored bars
passed record and semantic hash verification: SPY 60, QQQ 60, IWM 60, DIA 29.
No provider comparison was made. Valid stored hashes do not prove complete
coverage, bar immutability at the provider, or absence of another conflict.
No raw market records, broker IDs, credentials or private database files were
exported. Diagnostics used standard-library read-only SQL and bounded regular
file reads; no application constructors, broker/provider calls, or application
record mutations were performed. SQLite read-only WAL bookkeeping is not claimed
to be physically zero-write.

## Implementation

Selected only four startup-related source/test diffs already present in the
canonical pending corrections. These files were byte-identical between R57 and
canonical HEAD before those working-tree diffs; no learning/Astra dependencies
were selected.

- `alpaca_bot/session_market_stream.py`: validate every bounded quarantine row
  on fence/CAS reads, preserving valid symbol-only isolation. Added SQLite
  `typeof(evidence_json)` to all three aggregate queries and require TEXT before
  hex decoding. This closes a newly found regression where aggregation erased
  TEXT/BLOB distinction, allowing same-byte/hash BLOB corruption to pass.
- `alpaca_bot/production_session_market_data.py`: retain still-applicable
  quarantine diagnosis through healthy-symbol reads and cleanup.
- `tests/test_startup_revision_evidence.py`: complete peer-inventory corruption
  checks plus same-byte BLOB regressions for same-symbol, peer, reopen, ingest,
  planning and CAS paths.
- `tests/test_startup_revision_health.py`: preserve durable quarantine health
  across unaffected-symbol reads and close.

This corrects the known review blocker in the undeployed startup repair. It does
not establish that the observed September 14 conflict is an OHLCV revision or
that this candidate will repair every possible persistence conflict.

## Actual verification

Using installed Python 3.12.10; no packages were installed:

- Before the TEXT/BLOB fix: two new regression tests produced four expected
  assertion failures. Afterward: 12 evidence/health/buffer-budget tests passed
  in 1.569 seconds, with the two-statement/VM limits unchanged.
- Remaining startup/recovery/polling/stream/coordinator batch: 64 tests passed
  in 6.101 seconds. Total targeted tests: 76 passed.
- Pinned Ruff 0.15.22 across configured `alpaca_bot tests tools`: passed.
- Pinned Pyright 1.1.411: 0 errors, 0 warnings.
- Dependency check: no broken requirements.
- Static paper-only guard: `STATIC_GUARD_PASSED`.
- Deterministic fixture replay: `PASSED`, determinism verified, network calls 0;
  result SHA `171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03`.
  Its synthetic execution is not a production order or readiness claim.
- `git diff --check`: passed.
- Full-session evidence/performance checks: all 3 passed in 91.501 seconds,
  including the full four-symbol session, linear source operations, and unchanged
  SQL/VM/evidence-size bounds. Combined targeted total: 79 tests passed.
- Independent read-only review found no actionable defects in those four files
  or the R61 runtime loader; 15 overlapping focused tests passed independently.
- The new dynamic companion routing tests passed (2), and all 16 historical
  r17 terminal-verifier tests remained passing. These are synthetic mechanics,
  not evidence that a live trading session completed.
- Pinned whole-scope Ruff/Pyright passed again after the release-verifier edits.
- Full final sealed-tree release suite, exact-SHA CI and production acceptance:
  NOT_RUN. No earlier gate receipt certifies this changed candidate.

## Remaining release boundaries

R57 intentionally refuses an existing R56 writable buffer. Today's verified v2
buffer may not be deleted, reset, migrated in place, or moved to an alternate
path to manufacture eligibility. The approved startup cutover requires an idle
window and an absent next-session buffer; it cannot simply convert today's run.

The approved additive runtime source seal is R61 over exact immutable R57,
preserving the separate unpublished history. Runtime/current pointers and release
contracts admit R61 while historical loaders retain explicit exclusions. No
nonconsecutive-lineage exemption or weakened verifier is authorized. The
existing immutable-predecessor DAG verifier supports this exact topology.

The Windows source-release inventory requires an exact R61 member, changing
`autonomy_service.py`. Independent inspection confirmed that terminal dynamic
r17 strictly verifies this file before the later runtime compatibility bridge.
Consequently a necessary r21-over-r17 source companion seals only these service
bytes, with original authority, risk and capture parameters unchanged. R61 binds
the companion artifact, external pins, builders, tests, work order and this
report. Original R57/r17 and canonical r18/r19/dirty-r20 remain unchanged.

At this report's pre-seal checkpoint, final r21/R61 artifacts, release manifest,
full final-tree gates, publication and deployment remain pending. Subsequent
release receipts, not this pre-seal document, must establish their outcomes.

Full gates and exact-SHA CI remain mandatory before any deployment. The old R57
gate receipt is not acceptance for this candidate: its 12/13 passing checks were
recorded before commit, with preflight failing on then-untracked R57/r17 artifacts.
The subsequent commit message claiming all gates pass is not substituted for a
fresh final-tree receipt. Preserve the original worker settings and current 5 GB
disk; no further hosting upgrade is requested.

## Attestation

No gate, cost, test, or limit was weakened. No edge claim is made. Frozen strategy
and risk policy are untouched. Two source-bound market-data modules were changed
only in this unsealed isolated candidate; they are not described as untouched or
production-ready. No broker call, provider call, paid call, credential change,
production state change, seal rewrite, commit, push or deployment was performed.
