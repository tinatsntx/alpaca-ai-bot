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
