# Phase 9 report — session resilience

Status: PARTIAL

All three Phase 9 defects are implemented and the requested tests are authored. The
remaining work is orchestrator-owned verification with the pinned Python environment
and index registration of the two ignored amendment artifacts. This clone has no
Python, as stated in the work order, and the managed sandbox denied creation of
`.git/index.lock` when the required `git add -f` was attempted.

## Task 1 — symbol-scoped exhaustion and continued scanning

- Replaced `candidate_relock_used` with the existing durable ordered
  `locked_symbols` history as the per-symbol exhaustion ledger. An active lock is the
  final history element; after release all history elements are exhausted. The frozen
  universe minus the full lock history is the remaining universe.
- Enforced one immutable lock per symbol and at most four locks per official session.
  Every successor lock requires durable predecessor-release evidence. A released
  symbol cannot be selected again.
- All locked-candidate expiry paths, including `signal_expired`, stale/missing
  decision data, a risk read that consumes the causal window, and persistent
  classified infrastructure failure, now release only the active symbol. Scanning
  continues over untried symbols.
- The exact durable continuation reason is
  `SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES`. The only ordinary no-entry session
  terminals introduced by this repair are `ALL_SYMBOLS_EXHAUSTED_NO_TRADE` and
  `NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF`; existing genuine safety and owner-recovery
  terminals remain intact.
- The candidate-lock/release evidence records lock ordinal, exhausted/remaining
  symbols, and the immutable predecessor hashes. Price, quote, and strategy gates do
  not receive infrastructure-retry authority.
- Preregistration, strategy parameters, quote/spread bounds, risk limits, one-entry
  session authority, owner-scoped cancellation/exit, and paper-only routing were not
  changed.

## Task 2 — classified bounded infrastructure retry

- Split the former broad candidate-entry exception block into four fixed steps:
  `STACK_FACTORY`, `DECISION_FENCE`, `RISK_SNAPSHOT`, and `SIZING`.
- Evidence and receipts record only a sanitized exception class and the fixed failing
  step. Exception message text, provider bodies, payloads, and secrets are never
  persisted by the new path. Non-transient programming and integrity faults reach the
  fail-closed lifecycle boundary with their class and step visible.
- Retry policy: at most three total attempts for the failed step, with 0.25-second and
  0.5-second backoffs. Each attempt reuses the original immutable candidate, proof,
  admitting decision quote, and quote timestamp. A retry is scheduled only if both
  the signal-expiry boundary and the unchanged quote-age bound remain satisfiable at
  the projected retry time.
- Recoverable classes are bounded transport/timeout/OS/SQLite operational failures,
  a transport-caused production-risk error, and explicitly allowlisted transient
  broker read/HTTP status failures. Malformed broker responses, authentication
  failures, safety/integrity errors, and arbitrary `BrokerError` messages are not
  classified transient.
- A persistent classified failure releases that symbol through Task 1 and leaves the
  controller out of `NO_NEW_ENTRIES`. Writer fences acquired before failure are
  closed before release.

## Task 3 — truthful operator display and failure memory

- The read-only dashboard verifies content-addressed session receipts and projects
  the exact states:
  - `SCANNING — <symbol> opportunity expired, N symbols remaining`
  - `SESSION COMPLETE — all symbols exhausted`
  - `SESSION COMPLETE — entry cutoff reached`
  - `BLOCKED — infrastructure retry in progress`
- Equal-timestamp receipts use semantic terminal/continuation/retry ordering so an
  earlier retry receipt cannot overwrite a same-timestamp continuation receipt.
- The compact status monitor uses green scanning, amber bounded retry, and the two
  truthful terminal labels instead of reporting a symbol expiry as a completed day.
- Added the verified 2026-08-06 signed-IWM-candidate loss and the symbol-terminalization
  and silent-exception defects to the brain failure ledger. These entries explicitly
  classify the incident as runtime-mechanics evidence, not strategy performance or
  edge evidence.

## Tests authored but not run

- Four durable symbol lock/release cycles, exhaustion projections, and same-session
  no-relock enforcement.
- IWM expiry followed by a qualifying SPY trade; two expiries followed by a QQQ trade;
  all-four exhaustion; entry-cutoff terminalization; and price/gate expiry with no
  infrastructure retry.
- Transient stack construction failing twice and succeeding on attempt three while
  preserving the candidate; persistent failure exhausting only SPY after three
  attempts without a controller trip.
- Sanitized class/step evidence in retry, release, and receipt artifacts, with secret
  message text absent.
- Exact status-monitor/dashboard labels, verified receipt loading, equal-timestamp
  state ordering, and tampered receipt rejection.
- Brain failure-ledger counts/source lineage, r14 chain integrity/tamper rejection,
  and the resealed V10 dashboard-successor pins.

Synthetic fixtures and fake transports prove mechanics only. They do not establish
strategy edge, provider validation, entitlement, live-session evidence, or paper
readiness.

## Amendment revision prepared

Prepared additive paper-only revision **r14**:

- Manifest:
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json`
- Immutable predecessor: r13 byte SHA-256
  `c721c0bc45bff7073661279f49c5f48a60feb9c574827b339b414ea0fe80493a`,
  canonical content SHA-256
  `37156bd08dd341127402747fbdb547fa6f73c76024c800081ce6500475fcd542`.
- r14 canonical content SHA-256:
  `24cffcf31211b636455921d501a790de2925d1dfcce8f67969fc74bee846df28`.
- r14 observed byte length/SHA-256: `5851` /
  `99d6edbd486e933efa9bfd61c24d6222af2bdd8845be4643aed896e5d19b415c`.
- Bound final sources: `alpaca_bot/autonomous_session.py` `199146` /
  `08500263fcfbe7cfb221915f077746596d843339ee81183961bb3dcb7089d04a`;
  `tests/test_autonomous_session.py` `92925` /
  `9d9246a88a42218fdec696240ad888cb247f2fb642c181652204b572c8fcd1dc`;
  `alpaca_bot/autonomy_runtime.py` `368890` /
  `1c4ddcae2f0fe0164559e84983e5987216c21d5c1ea57fa8bf93cf1d16d9189d`;
  Phase 8 framework successor `alpaca_bot/brain.py` `32135` /
  `b01727e75a3957ea121b5f1938e30d7eb6b671e48dcfe3a1213714a76fd4c5c3`.

Because `dashboard.py` and `live_dashboard.py` are in the V10 dynamic-watchlist
successor, that successor was also resealed and content-address renamed:

- New path:
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json`
- Byte length/SHA-256: `5916` /
  `7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2`.
- Canonical content SHA-256:
  `a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97`.
- `adaptive_governance.py`, `autonomy_service.py`, `pyproject.toml`, and
  `requirements-ci.lock` remain byte-identical to their retained successor rows.

## Touched paths

- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/brain.py`
- `alpaca_bot/dashboard.py`
- `alpaca_bot/live_dashboard.py`
- `alpaca_bot/status_monitor.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-a4b5e7b5541cb7d490e4c7e36d5aa9337bdcd7594c5090a283c00904d66e3eaf.json`
  (deleted successor)
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json`
  (replacement successor)
- `docs/BRAIN_WIKI.md`
- `docs/codex/reports/PHASE_9_REPORT.md`
- `tests/test_autonomous_session.py`
- `tests/test_autonomous_session_lineage.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_autonomy_service.py`
- `tests/test_brain.py`
- `tests/test_dashboard.py`
- `tests/test_dynamic_watchlist_manifest.py`
- `tests/test_production_session_engine.py`
- `tests/test_repository_preflight.py`
- `tests/test_status_monitor.py`
- `tools/repository_preflight.py`

## Actual verification in this clone

- No Python command was run or claimed passed; this sandbox has no Python by explicit
  work-order design.
- Local Node canonical-JSON recomputation matched both r14 and the V10 successor's
  claimed content SHA-256.
- Local PowerShell byte-length/SHA-256 checks matched every r14 replacement/framework
  row and every V10 successor row.
- V10 successor filename SHA-256 matched its actual bytes.
- `git diff --check` and the final LF scan are recorded after the report is appended.
- Required `git add -f` was attempted. It failed with
  `Unable to create '.git/index.lock': Permission denied`; therefore the two new
  ignored amendment artifacts are not yet tracked and the old V10 successor deletion
  is not staged.
- No fetch, pull, push, commit, network call, broker call, task installation, or live
  checkout operation was performed.

## Deviations

There is no functional deviation from the Phase 9 work order. Python verification was
intentionally deferred exactly as directed. Artifact index registration is incomplete
only because this managed sandbox grants read-only access to `.git`; the source and
sealed artifact bytes are ready for the orchestrator.

## Exact orchestrator commands

Run from the isolated repository root using the pinned venv, with no fetch or push:

```powershell
git add -f -- artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-a4b5e7b5541cb7d490e4c7e36d5aa9337bdcd7594c5090a283c00904d66e3eaf.json
git ls-files --error-unmatch artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json
git ls-files --error-unmatch artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json
$env:AAB4_CI_OFFLINE = "true"
.\.venv\Scripts\python.exe -m unittest tests.test_autonomous_session tests.test_autonomous_session_lineage tests.test_production_session_engine tests.test_status_monitor tests.test_dashboard tests.test_live_dashboard tests.test_brain tests.test_autonomy_runtime tests.test_dynamic_watchlist_manifest tests.test_autonomy_service tests.test_repository_preflight -v
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m unittest test_connection.py test_x_sentiment.py -v
.\.venv\Scripts\python.exe -m alpaca_bot.static_guard
.\.venv\Scripts\python.exe -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
.\.venv\Scripts\python.exe -m compileall -q alpaca_bot tests
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe tools\repository_preflight.py --root . --json
.\.venv\Scripts\python.exe tools\check_lock_consistency.py --root .
.\.venv\Scripts\python.exe -m ruff check alpaca_bot tests tools
.\.venv\Scripts\python.exe -m pyright
.\.venv\Scripts\python.exe tools\offline_test_runner.py
.\.venv\Scripts\python.exe tools\coverage_gate.py
git diff --check
git status --short
```

Any correction to `alpaca_bot/autonomous_session.py`,
`tests/test_autonomous_session.py`, `alpaca_bot/autonomy_runtime.py`, or
`alpaca_bot/brain.py` requires updating the r14 row and resealing r14. Any correction
to `alpaca_bot/dashboard.py`, `alpaca_bot/live_dashboard.py`,
`alpaca_bot/adaptive_governance.py`, or `alpaca_bot/autonomy_service.py` requires
resealing and content-address renaming the V10 successor and updating all four pins.

## Findings and operator follow-up

1. The orchestrator must force-add both new ignored artifacts and stage the old V10
   successor deletion before verification. This is the smallest action that resolves
   the `.git/index.lock` blocker.
2. Run every command above before committing. Re-seal the appropriate chain after any
   post-sealing source edit.
3. The 2026-08-06 zero-trade outcome must remain excluded from strategy-performance
   evidence: the signed candidate proved admission mechanics, while runtime defects
   prevented the intended execution path.
4. No paper-readiness or edge conclusion should be drawn from the authored synthetic
   and fake-transport tests.

## Safety attestation

PAPER-ONLY SAFETY LOCK remains enabled. LIVE ORDER ROUTING remains forbidden. The
fixed Alpaca paper endpoint and fixed literal `paper=True` invariant were not changed.
No broker client is constructed at import time, and no new component receives durable
intent submission authority. `NO_TRADE` remains the fail-closed fallback. Strategy,
causal timing, quote/spread gates, preregistration, risk, ownership, cost, and
owner-scoped cleanup limits remain unchanged. No secret, raw social text, provider
payload, full account ID, unrestricted model reasoning, credential value, or runtime
GitHub authority was added. No source self-modification, pull, push, merge, auto-merge,
account-wide cancellation/liquidation, live-money route, or runtime Git operation was
introduced. The r14 and V10 successor changes are additive human-authorized source
bindings; immutable predecessor artifacts were not altered.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen
files are untouched.

---

# 2026-08-07 market-data incident repair follow-up

## Status

- Incident implementation: **COMPLETE**.
- Regression coverage and source-binding amendment: **COMPLETE**.
- Release verification: **PARTIAL — 12 of 13 gates passed; the sole failure exactly
  matches an earlier receipt at the `origin/main` HEAD, but a clean-baseline coverage
  run was not independently repeated in this task**.
- Deployment/publication: **NOT PERFORMED IN THIS ISOLATED CLONE**.
- Running Windows tasks, runtime state, broker state, `.env`, and credential files:
  **UNTOUCHED**.

This follow-up repairs the two causal market-data boundaries behind the 2026-08-07
`MarketDataAdapterError` and `TimestampIntegrityError` session failures. It does not
claim that the running desktop bot has received the repair; integration and activation
remain orchestrator work.

## Root causes and bounded corrections

### Inclusive historical-bar end admitted the forming minute

Both REST fallback and stream repair supplied the current observation time as the
historical-bars `end`. The provider treats that boundary as inclusive and minute-bar
timestamps identify the interval start, so a request during the `14:05` minute could
include the still-forming `14:05` bar. The adapter correctly rejected that event as an
unclosed bar, but the resulting hard `MarketDataAdapterError` stopped the session before
stack construction.

`alpaca_bot/market_data_adapter.py` now caps only historical **bar** requests to the
last interval that was fully closed before the genuine pre-request clock sample:

```text
effective_end = min(caller_end, floor(pre_request_utc_to_minute) - 1 microsecond)
```

If no interval is closed, it returns a complete empty batch without making a transport
call. Historical quote bounds and genuinely historical bar bounds are unchanged. The
existing hard rejection for a provider response that violates the capped request is
unchanged.

### Stream repair reread used a stale pre-fetch observation time

After an incremental REST repair completed, `StreamFirstSessionDataSource.closed_bars`
reread the repaired buffer using the original pre-fetch `as_of`. A bar that became
causally available during the fetch could therefore be correctly admitted by the
repair and then incorrectly rejected during the reread as future data.

`alpaca_bot/session_market_stream.py` now carries the genuine repair-completion
observation time into the reread and evaluates the buffer at
`max(original_as_of, repair.completed_at_utc)`. It does not fabricate time from event
metadata: if the post-fetch clock regresses behind the batch start, requested boundary,
or accepted event availability, the batch is persisted as `FAILED` and a typed
`SessionMarketStreamError` is raised. Malformed ordering, future availability, and
`TimestampIntegrityError` remain hard fail-closed conditions.

## Source-binding amendment r15

The shared adapter and binding loader are pinned runtime sources, so this repair adds
the immutable successor:

- manifest:
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260807_r15.json`
- approval origin: `HUMAN_AUTHORIZED_MARKET_DATA_INCIDENT_REPAIR`
- approval timestamp: `2026-08-07T22:57:30Z`
- content SHA-256:
  `198b34e5fa57e7b29e368513ceb215e8e3970fa0581c8c9e5d6dafd8b3b98567`
- byte SHA-256:
  `3603b8bc901fb9529f59faeb00ef37e0c2d75cd346bafaeb49fd51b7f8bd5de9`
- immutable r14 predecessor byte SHA-256:
  `281a57670e40e365a3a43718f6f9689228c5a0276e33c2d2c102b67b52296c11`
- immutable r14 predecessor content SHA-256:
  `e7d4b0a9d181869b62eef1ec3462870eb8c0d55e1b6c8d6f3f2ea370993401aa`

Effective source identities recorded by r15:

- `alpaca_bot/market_data_adapter.py`: 46,474 bytes,
  `4808eb92c397361bc590b51d28d0c68ee6a1f79c9c14c59876b849d791a9036d`
- `alpaca_bot/autonomy_runtime.py`: 386,290 bytes,
  `1ebdf7ff894281cb53c529d4979a693d059f1bfe83eb3c05c2c41983dfeba716`
- companion `alpaca_bot/session_market_stream.py`: 66,037 bytes,
  `aa9af2563f261d82d11f1e1f69fc238509eb270ea7566a09daab57fa9d4ff370`

The r15 loader verifies the immutable r14 predecessor, exact replacement and companion
rows, prior and effective identities, regular-file/no-symlink constraints, paper-only
authority, private-material exclusions, and the full predecessor chain. Tests cover a
valid load, missing/resealed/tampered manifests, broken ancestry, replacement drift,
and companion drift. The committed r14 artifact was not edited.

## Touched paths

- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/market_data_adapter.py`
- `alpaca_bot/session_market_stream.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260807_r15.json`
- `tests/test_autonomy_runtime.py`
- `tests/test_market_data_adapter.py`
- `tests/test_market_data_live_contract.py`
- `tests/test_production_session_engine.py`
- `tests/test_repository_preflight.py`
- `tests/test_session_market_stream.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_9_REPORT.md`

No strategy, candidate-expiry, universe, sizing, risk, ownership, order-execution,
broker-construction, dashboard, credential, or Windows-task source was changed.

## Regression evidence

The final focused offline suite passed **157 tests**. Coverage includes:

- provider-inclusive current-minute responses never reaching strategy evaluation;
- exact minute and official-close request boundaries;
- no transport read when no interval is closed;
- historical quote and past-range behavior remaining unchanged;
- provider violation of the capped request remaining a hard adapter error;
- post-fetch buffer reread using a genuine completion observation;
- true clock regression, malformed availability ordering, and far-future availability
  remaining fail-closed;
- full network-free composition through
  `AlpacaMarketDataRest -> StreamFirstSessionDataSource -> ProductionCausalSessionEngine`;
- all four frozen symbols reaching `SCANNING` with 32 causally closed bars each;
- zero stack construction, broker mutation, intent submission, or order submission in
  the composition regression;
- r15 predecessor, tamper, and source-drift enforcement.

## Full verification output

The final offline release receipt is:

- path: `runtime/verification/verify-release-20260807T231302Z-88da7df3ee75.json`
- content SHA-256:
  `88da7df3ee75dae8cb0bd65e4d4ad2f91589fb3055ab038aa7134254e0be8def`
- result: **12 PASSED / 1 FAILED**

Passed gates:

- unittest discovery: 1,495 tests, 7 skipped;
- legacy connection/sentiment: 2 tests;
- static guard;
- deterministic replay;
- compileall;
- `pip check`;
- repository preflight, with `secret_values_included=false`;
- lock consistency;
- Ruff;
- Pyright: 0 errors, 0 warnings;
- offline test runner: 1,497 tests, 7 skipped;
- `git diff --check`.

The only failure was the coverage gate after all 1,497 coverage-run tests passed:

```text
COV003 module regression: alpaca_bot/autonomous_session.py 76.92% -> 75.35%
COV003 module regression: alpaca_bot/dashboard.py 93.80% -> 92.63%
```

The earlier receipt
`runtime/verification/verify-release-20260807T161415Z-a215f90f747d.json`, recorded at
the `origin/main` HEAD `8681461e480e4e31603964e3d776c8dbafd8c72b`, failed on the exact
same two modules and exact same percentages. Its receipt records
`worktree_clean=false`, so it is evidence of prior occurrence rather than conclusive
proof from a clean baseline. Neither failing module is changed in this follow-up, and
the prior handoff identified this coverage failure as expected, but this report does
not overstate attribution. The release status remains PARTIAL rather than being
represented as fully green.

## Verification deviations

- This clone does not contain `.venv/Scripts/python.exe`. Verification used the
  available Python 3.12.10 runtime with the required Ruff 0.15.22 and Pyright 1.1.411.
- The required `codex-baseline` tag is absent, so the named baseline-tag diff command
  could not run. Exact touched paths and amendment identities were inspected directly.
- Git hooks are not globally configured in this isolated clone. The commit must invoke
  the repository hook explicitly with `git -c core.hooksPath=.githooks commit`; no
  hook bypass is permitted.
- No network-dependent test, live provider request, paper order, or Windows-task action
  was used to validate the repair.

## Safety attestation for this follow-up

PAPER-ONLY SAFETY LOCK remains enabled. LIVE ORDER ROUTING remains forbidden. The
literal paper-client requirement, long-only boundary, owned-intent-only mutation rules,
`NO_TRADE` fallback, strategy specification, universe, signal expiry, sizing, exposure,
and risk thresholds were not changed. No credential or private value was read, copied,
logged, or modified. No broker client, order intent, client order ID, submission,
cancellation, replacement, or position mutation was created by this work.

The repair narrows provider requests to fully closed bar intervals and makes clock
regression fail closed. It does not weaken timestamp integrity, admit partial bars,
retry authentication/schema/integrity errors as transient, grant promotion authority,
or alter strategy-edge evidence. No edge claim is made. The running bot remains
unchanged until a separately controlled integration and restart occurs.

---

# 2026-08-12 runtime and operator-surface repair

## Status

**COMPLETE IN THE ISOLATED CLONE; LOCALLY COMMITTED; NOT DEPLOYED.** The verified source set was committed as `02b8730ad75114dde9dcda0852f16ee023d50601`. The running live checkout, Windows tasks, dashboard process, broker state, `.env`, and credentials remain untouched.

## Decimal scale-only stream/REST conflict repair

Alpaca stream and REST transports can represent the same exact decimal market value at different scales, such as `340`, `340.0`, and `340.00`. The persistent IEX buffer previously treated that representation-only difference as a semantic conflict when the stored semantic hash differed.

The buffer now performs a second exact semantic comparison for a colliding bar identity. Decimal numeric equality is accepted only when symbol, interval timestamps, OHLCV values, and IEX feed are otherwise identical. The first-observed provider record, event ID, representation, and content hash remain unchanged; the later copy is counted only as a duplicate. Any actual timestamp, symbol, feed, or OHLCV-value difference remains a hard `SessionMarketConflict`, and non-IEX data remains rejected.

## Private ACL verifier performance with preserved semantics

The Windows private-state verifier now enumerates the recursive runtime tree with direct .NET `DirectoryInfo`/`FileInfo` objects, a stack, a case-insensitive path set, and a typed target list. It reads only Access and Owner ACL sections through direct `GetAccessControl` calls, avoiding the slower `Get-ChildItem`, `Get-Acl`, and `Test-Path` cmdlet pipeline.

The security contract is unchanged: every descendant is examined; reparse points fail closed; all fixed base targets must retain protected ACLs; owners must be in the exact allowed SID set; every allowed SID must have FullControl; and denied, missing, insufficient, or unexpected identities invalidate the proof. Missing paths, traversal errors, malformed ACLs, or verifier/query failure remain fail closed. Windows regression coverage proves nested descendants are checked and that descendant ACL drift is rejected.

## Dashboard containment

The Brain dashboard projection is contained beneath the configured Brain root before any machine-memory record is loaded. Root, record-directory, JSON-record, wiki-directory, and fixed wiki-page paths are checked with `lstat`, link-component rejection, expected file type, and resolved common-path containment. Any symlink, junction, escape, unreadable object, or wrong type produces `INVALID_FAIL_CLOSED`; missing state produces `NOT_INITIALIZED`. The dashboard remains loopback-only and read-only, with no broker, order, Git, source-write, or draft-application route.

## Source-binding lineage

The additive Runtime V9 **r17** amendment is:

- path: `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json`;
- byte length/SHA-256: `6485` / `79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a`;
- canonical content SHA-256: `2fbf7249750e8a69df966be7af0e96950d9ac1a548f55144fc88ada6fb8be982`;
- immutable predecessor: r16, byte SHA-256 `e9bc0e191a68e3e2557941f305a04244ffe7098ed698a84feb5feec4697f6680`, canonical content SHA-256 `c22f516070420d9b20714607e468cae58c025b8e40ffbed5e3103a49d6af323a`.

r17 seals only the terminal historical-catch-up and decimal-scale transport repairs plus their bound companions. It declares no strategy, risk, universe, broker-construction, order-submission, holdout, promotion, or authority change.

The additive dynamic-capture **r6** successor is:

- path: `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c.json`;
- byte length/SHA-256: `4026` / `769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c`;
- canonical content SHA-256: `0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0`;
- immutable predecessor: the sealed dynamic r5 successor with byte SHA-256 `7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2` and canonical content SHA-256 `a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97`.

Dynamic r6 binds the safe Brain projection and ACL-verifier implementation only. The 30-stock IEX cohort stays shadow-only; capture parameters, cohort symbols, feed, percentage-risk policy, strategy parameters, and execution authority are unchanged.

## Verification

The authoritative clean release receipt is `runtime/verification/verify-release-20260812T161043Z-aca5c8e7e101.json`, content SHA-256 `aca5c8e7e1013cd3392c526dbbd194a8a91f807ffd9c4ea41a2a1625a35dfc5c`. Result: **13 PASSED / 0 FAILED** in 2,020.235 seconds.

- Unit discovery: 1,555 tests ran, with 7 skipped; the suite passed.
- Legacy connection/sentiment safety tests, static guard, deterministic replay, compileall, `pip check`, repository preflight, lock consistency, Ruff, Pyright, offline runner, coverage gate, and `git diff --check`: passed.
- The receipt records zero broker clients, zero orders submitted, no network authority, and no Git mutations.

The repository-required `.venv` was absent, so verification used the exact globally installed pinned Python 3.12.10, Ruff 0.15.22, and Pyright 1.1.411. This is a documented environment deviation, not a tool-version relaxation.

## Safety attestation and deployment caveat

PAPER-ONLY SAFETY LOCK remains enabled. LIVE-MONEY EXECUTION remains structurally forbidden. The literal paper-client requirement, long-only boundary, owned-intent-only mutation rules, `NO_TRADE` fallback, frozen strategy, risk limits, data-homogeneity rules, ten-session evidence minimum, weekly-only holdout access, and zero promotion authority for research outputs are unchanged.

No live checkout synchronization, task installation/start, dashboard restart, Claude invocation, broker construction, provider call, credential access, order intent, client order ID, submission, cancellation, replacement, or position mutation occurred. The live runtime cannot be described as repaired until a separate controlled deployment and post-deployment observation are completed.

---

# 2026-08-13 evidence-first 10x roadmap implementation

## Status

**IMPLEMENTED AND SEALED IN THE ISOLATED CLONE; NOT DEPLOYED; SHADOW TASK NOT
INSTALLED.** This change defines 10x as trustworthy evidence capacity and adds
the brokerless `EOD_LIQUID_CATALYST_SWING_V1` research evaluator. It does not
claim returns or force trades.

The separate research task is structurally gated by five consecutive real ETF
sessions and a controlled restart drill. Every session must carry immutable
source hashes for its receipt, denominator decisions, deterministic replay, and
reconciliation. Those live milestones do not yet exist, so installation and
activation remain blocked by design.

## Delivered scope

- sanitized, fail-closed timestamp-stage diagnostics without provider messages;
- separate content-addressed causal-IEX, delayed-SIP, paper-operations, and
  lifetime-global-trial ledgers;
- DSR `>= 0.95`, PBO `<= 0.20`, and lineage-bound feature-ablation gates;
- exact frozen EOD stock universe, liquidity, trend, volatility, catalyst,
  ranking, counterfactual-entry, exit, control, and evidence-capacity rules;
- content-addressed input and result publishing with trial registration before
  outcome parsing;
- a dedicated research-only Windows task installer that cannot modify or start
  the existing six trading tasks and refuses installation without the ETF
  stability proof;
- fail-closed advancement, shadow, future paper-canary, and SIP-exam thresholds;
- an operator guide at `docs/EVIDENCE_FIRST_10X_ROADMAP.md`.

The deterministic evaluator consumes pre-staged GET-only bundles. The full
automatic provider producer remains an explicit prerequisite because the
existing V10 provider scanner is premarket/IEX oriented and does not establish
the required point-in-time common-stock security master, 201-session delayed
SIP history, professionally classified news, and SEC corroboration. Unknown or
ambiguous facts reject; no keyword or asset-name inference was substituted.

## Source binding

The additive Runtime V9 **r18** amendment is
`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r18.json`.
It preserves immutable r17 and seals the exact timestamp, ledger, statistics,
EOD evaluator, advancement, task, and frozen-hypothesis bytes authorized by the
human evidence-first roadmap.

- byte length: `9328`;
- byte SHA-256: `42afeb3f65fc0af505e147403d84a5564c88901575fc6978ebaa14a4e9a2cdf7`;
- canonical content SHA-256:
  `0654331ada6097837a5b3e0335c895534de23a2283cf01a646393f5822ed1c86`;
- immutable predecessor: r17, byte SHA-256
  `79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a`
  and canonical content SHA-256
  `2fbf7249750e8a69df966be7af0e96950d9ac1a548f55144fc88ada6fb8be982`.

The frozen hypothesis canonical SHA-256 is
`99ee491250f580273875448a665273b4d17b820c57b9c80820770e75356cd572`.
Implementation and coverage evidence are the four direct-main commits
`df9905e`, `0bbf54d`, `8f11c32`, and `695dec2`; the final report is committed
separately without changing implementation or sealed artifact bytes.

## Authority and cost boundaries

The existing ETF universe, strategy, risk ceilings, paper endpoint, long-only
rules, ownership constraints, and `NO_TRADE` fallback remain intact. Scheduled
evolution automatic promotion is disabled. The Brain receives no source, Git,
broker, order, live-money, or automatic replacement authority.

No Algo Trader Plus subscription was purchased. The free Basic plan is used for
real-time IEX and delayed historical SIP only. Any future one-month SIP
graduation exam remains a manual owner purchase after paper-canary eligibility.

## Verification and deployment

The authoritative clean release receipt is
`runtime/verification/verify-release-20260813T191241Z-590fa88e97e9.json`,
content SHA-256
`590fa88e97e96a568ec885fc735f874a4f3f74ef43752b8a3758800c911dff84`.
It is bound to implementation HEAD
`695dec2754fc91cde1915ffdf17c3672c4153a0b` and records **13 PASSED / 0
FAILED** in 2,415.235 seconds:

- unit discovery: 1,612 tests passed, 7 skipped;
- offline runner: 1,614 tests passed, 7 skipped;
- coverage runner: 1,614 tests passed, 7 skipped;
- legacy safety, static guard, deterministic replay, compileall, dependency,
  repository preflight, lock consistency, Ruff, Pyright, and whitespace gates
  all passed;
- authority receipt: zero broker clients, zero orders, no network authority,
  and no Git mutations.

Earlier coverage-only receipts failed the existing module ratchet after their
entire test suites passed. No threshold or source gate was changed. Narrow
regressions exercised the newly uncovered fail-closed and registered recovery
branches, after which the coverage-only receipt
`verify-release-20260813T185226Z-8f4136b2ef4b.json` and the final combined
receipt both passed.

The repository-required `.venv` is absent in this isolated clone. Until it is
provisioned, checks use the installed pinned Python 3.12.10, Ruff 0.15.22, and
Pyright 1.1.411 and this is reported as an environment deviation.

No live checkout sync, runtime write, task registration/start, provider request,
credential access, broker construction, order mutation, or subscription action
occurred during implementation.

## Final safety attestation

No gate, cost, test, or limit was weakened. No edge claim is made. Existing
frozen strategy, risk, universe, paper endpoint, and live-money prohibition are
unchanged. The additive r18 successor truthfully seals every authorized bound
source change and preserves immutable r17 ancestry. The research task remains
uninstalled because the five real ETF sessions, controlled restart drill, and
governed provider input producer are not yet proven.

---

# 2026-08-13/14 Nightly bounded-recovery release

## Status and incident record

**COMPLETE FOR CODE AND RELEASE VERIFICATION; NOT DEPLOYED.** No live checkout
sync, task installation, dashboard restart, or manual Nightly retry has occurred.
The next observation is the controlled, normally scheduled Nightly run; do not
manually rerun it today.

At 18:00:01 Central time on 2026-08-13, the exact `Nightly` task began. An
incomplete four-symbol capture took the report-only path and its optional ladder
evidence collector recursively scanned the growing runtime tree without a bound.
It read more than 100,000 JSON evidence records and grew to approximately 17 GB
private memory. Containment stopped that exact Nightly task and then terminated
only its two identity-validated descendant Python processes. Memory recovered;
Watchdog and BrainOperator were left untouched. No runtime evidence was deleted,
edited, or backdated. The scheduler's legacy `running` row is therefore treated
as stale operational evidence, not as an active research lease.

## Delivered recovery

- session and receipt evidence enumeration now stream deterministically with a
  20,000-entry discovery limit, 10,000 artifact limit, 1 MiB per-file limit,
  and 64 MiB aggregate limit;
- links, reparse points, containment escapes, malformed receipts, and unreadable
  evidence fail closed; there is no genesis fork or evidence rewrite;
- the monitor uses a WAL-safe temporary SQLite snapshot and never mutates live
  SQLite sidecars; it reports the exact Nightly timeline/outcome and preserves
  truthful day-lane state;
- only the explicit verified Nightly success outcomes can project green.
  Unknown, blocked, or missing completed outcomes project red; known incomplete
  outcomes project amber rather than pretending the night work completed;
- additive Runtime V9 r19 then r20 source-binding successors seal this bounded
  recovery without broker, order, risk, strategy, or universe authority changes.

The implementation commits are `baf384d`, `9b98fad`, `9dd6e20`, and the
test-only canonical-Windows-path correction `2b1c8ec`. The r20 artifact is
`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20.json`:

- byte SHA-256: `4e99437a67d03bf576e0d397626f361903131cba6dac2a5dd4be33d064751800`;
- canonical content SHA-256:
  `5fa44a4b4e8e6f1afa4b4b53e9edbc28592e3216bc776cd6c851c0bc94ebef23`.

## Release evidence and boundaries

The authoritative clean receipt is
`runtime/verification/verify-release-20260814T031809Z-d2e3a0dd09b9.json`,
canonical content SHA-256
`d2e3a0dd09b9ac22950e89adba6d841914feb72785755ce83b16d91add15b11d`. It is
bound to clean implementation/test HEAD
`2b1c8ec9c27f18fd18ffaa05b425374f84514a43` and records **13/13 PASSED** in
1,961.969 seconds. It includes 1,668 discovery tests (10 skipped; test runtime
467.287 seconds; receipt check duration 469.609 seconds), 1,670 offline-runner
tests (10 skipped; 424.375/425.828 seconds), and 1,670 coverage-gate tests (10
skipped; 1,050.627/1,057.797 seconds), plus the static, replay, dependency,
preflight, lock, Ruff, Pyright, and whitespace gates.

Receipt `verify-release-20260814T013744Z-a6ad9b383a29` is superseded. Its
coverage failure `COV003` was resolved only by test additions (+17 statements,
82.65% coverage); no threshold, source gate, or production safety rule changed.
The prior clean local receipt
`verify-release-20260814T022039Z-bdc7aee22146` is also superseded by the final
test-only canonical-path correction; r20 and production source bytes are
unchanged. GitHub Actions run `31765224275` on `158f5ca` failed only four test
mocks because the hosted runner exposed the equivalent temporary path through
the `RUNNER~1`/`runneradmin` alias. The replacement run is pending recheck; this
is not deployment evidence.
The required `.venv` was absent, so the receipt uses system Python 3.12.10 with
the verified pinned Ruff 0.15.22 and Pyright 1.1.411. This is an environment
deviation, not a relaxation.

Paper-only and live-money-locked boundaries remain in force: zero broker clients,
zero submitted orders, no new provider or broker-network authority, no risk
expansion, and no strategy or universe expansion. A runtime tree beyond 10,000 evidence artifacts now safely
returns `INSUFFICIENT_EVIDENCE`; future ladder learning needs an indexed,
lineage-complete evidence view. Central-time host scheduling remains an explicit
assumption. A controlled scheduled Nightly observation is still required before
any live synchronization or task installation.
