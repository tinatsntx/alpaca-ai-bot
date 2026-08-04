# Phase 7 report — Trading recovery, registered V1R2, and swing research

Status: PARTIAL

Task A (registered V1R2 day strategy and R5 binding): COMPLETE.

Exact verified-flat dispatch recovery: COMPLETE.

Task B (swing lane): PARTIAL. The broker-writing swing lane remains
`DISABLED_RESEARCH_ONLY` because the current immutable authority does not permit overnight
strategy execution or contain a preregistered overnight-gap model. A GET-only swing shadow
command was delivered instead.

Task C (gap-tolerant live IEX scanning): PARTIAL. The implementation, R6 source binding, and
all available offline non-coverage regression gates are complete. The isolated clone has no
provisioned `.venv`, and its system interpreter lacks the locked `coverage` package, so the
mandatory measured coverage gate remains pending integration. Open-session provider soak
evidence also remains pending and is not claimed.

## Task-by-task

1. Completed the narrow recovery for the captured 2026-07-28 flat-but-frozen lifecycle.
   The cleanup path accepts only one FILLED BUY entry, one zero-submit REJECTED expired exit,
   and one FILLED SELL replacement exit for the same run, symbol, and quantity. Both fills must
   have a submission attempt and broker identity. Fresh reconciliation, exact account binding,
   zero broker positions, zero broker open orders, terminal intents, zero local ownership,
   database integrity, exact controller reason, and a reason-and-timestamp CAS are required.
   This branch constructs only the GET-only preflight client; the mutation-capable broker
   factory is not called.
2. Preregistered `REGISTERED_V1R2` as a successor trial for the exact IEX universe
   `SPY, QQQ, IWM, DIA`. V1R2 changes only two day-entry gates: relative volume `1.25` to
   `1.10`, and eligible regimes from `RISK_ON` to `RISK_ON + RANGE_BOUND`. The 30-minute
   opening range, one-minute closed bars, five-minute half-open expiry, one immutable candidate,
   spread/freshness limits, 40 bps stop, 80 bps target, 60-minute hold, and long-only paper
   authority remain fixed.
3. Appended lifetime experiment-ledger record `strategy_experiment_record_000005`.
   Observations from 2026-07-27 through 2026-07-28 are explicitly calibration evidence and not
   independent validation. Production startup verifies the complete ledger hash chain and the
   exact V1R2 registration record before constructing the session engine.
4. Added `0.995` execution-drift headroom to all six exposure capacities: position, gross,
   leverage, cluster notional, total open risk, and cluster open risk. V8 percentage limits and
   the V8 policy hash are unchanged.
5. Persisted strategy version, specification hash, and manifest hash on each session.
   New sessions bind V1R2; legacy V1 and future V1R2 restarts reconstruct the exact owning
   strategy lineage. Decision evidence and terminal receipts report that per-run lineage.
6. Added `swing-shadow`, a fixed-origin IEX daily-bar GET-only counterfactual command.
   It excludes the current New York session, constructs no trading client, executor, intent,
   client order ID, or order plan, and reports zero submissions, cancellations, replacements,
   and position mutations.
7. Added exact reviewed-artifact allowlist entries for the content-addressed V1R2 manifest and
   R5 amendment. Repository preflight scans both files and reports no secret findings.
8. Corrected a wall-clock-dependent evidence test by pinning its temporary report mtime to its
   injected UTC test clock.
9. Extended the historical `alpaca_omitted_bar_causal_normalization_v2` contract into the
   production IEX bar coordination layer. A confirmed omission becomes a provenance-marked
   prior-close OHLC/zero-volume continuity record only after 60 seconds and only within the
   inherited limits: opening minute present, no more than 120 total, 10 consecutive, or 30%
   imputed minutes.
10. Kept every trade decision observed-data-only. Imputed minutes cannot enter the opening
    range, anchor a candidate, enter relative-volume/regime/ATR feature windows, or supply an
    executable or outcome mark. A dependency window touching an imputed minute produces an
    explicit `NO_TRADE` for that candidate bar.
11. Added feed identity, observed/imputed/normalized counts, maximum consecutive imputation,
    imputed fraction, and exact imputed event IDs to each per-symbol session `bar_batch`
    receipt. SIP gaps fail closed without imputation.
12. Sealed the bound strategy/runtime changes in additive R6. Strategy parameters, sizing,
    risk policy, symbol universe, and execution authority did not change.

## Files added or modified

- `.gitignore`
- `alpaca_bot/autonomous_canary.py`
- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/bar_gap_policy.py`
- `alpaca_bot/cli.py`
- `alpaca_bot/percent_equity_risk.py`
- `alpaca_bot/live_bar_gap_normalization.py`
- `alpaca_bot/production_session_engine.py`
- `alpaca_bot/production_session_market_data.py`
- `alpaca_bot/scalable_historical_capture.py`
- `alpaca_bot/strategy.py`
- `alpaca_bot/strategy_v2_candidate.py`
- `alpaca_bot/swing_shadow.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260729_r6.json`
- `artifacts/research/strategy_experiment_ledger.jsonl`
- `artifacts/research/strategy_specification_v1r2_manifest-a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef.json`
- `docs/codex/reports/PHASE_7_REPORT.md`
- `tests/test_advancement_evidence.py`
- `tests/test_autonomy_ladder_manifest.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_dynamic_watchlist.py`
- `tests/test_percent_equity_risk.py`
- `tests/test_live_bar_gap_normalization.py`
- `tests/test_production_session_engine.py`
- `tests/test_production_session_market_data.py`
- `tests/test_repository_preflight.py`
- `tests/test_strategy_v1r2.py`
- `tests/test_strategy_v1r2_manifest.py`
- `tests/test_swing_shadow.py`
- `tools/repository_preflight.py`

## Immutable evidence

- V1R2 specification SHA-256:
  `a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef`
- V1R2 manifest byte SHA-256:
  `ef91e39b7511dd959672386919ed2fbc1195bad5b3ec885be9ac5c1593e6be7e`
- Lifetime-ledger V1R2 record SHA-256:
  `4f91d70a04fbf5a40b9f07cf4ca597410dc310a3b4fd1ae6b418a4b1098d80d7`
- R5 content SHA-256:
  `1b90fce58d1a617c55910e423ea5f3ef05f6a11de7f0f153aba8b16f535502d6`
- R5 byte SHA-256:
  `6444aa0a3ebc2708b978ba9e1f4c129cc5c11311b5e04a584adb19b1ab3d6abd`
- R6 content SHA-256:
  `a6aa117ddc3cd20a7bb5b3fceeec4b4a4356f63bc3294c8ab20c94e3ed4c3665`
- R6 byte SHA-256:
  `5acaff978ac93d6c0d2632ca6a8b5b6eb48881adc2207ac4e68f89b7e50404a2`
- Preserved paper execution validation:
  `pval_20260723T142728Z_60efb81ca65e`

The R6 chain head is self-authenticated by canonical content plus effective source hashes.
Its external immutable trust anchor is the final reviewed Git commit and release tag recorded
after publication; runtime code deliberately has no Git authority.

R6 inherits that trust model and binds the effective strategy, runtime loader, session engine,
and market-data coordinator bytes. It also records that IEX-plus-imputation evidence is not
transferable: SIP never activates imputation, and a fresh SIP paper soak is mandatory before
any live-money stage advancement.

## Verification

Focused V1R2, session-lineage, manifest, recovery, R5, and swing suites:

```text
106 focused tests passed in the independent audit.
69 combined strategy, manifest, session, exact-recovery, and R5 tests passed.
11 repository-preflight tests passed.
```

Static, deterministic, type, lint, dependency, lock, and repository checks:

```text
STATIC_GUARD_PASSED
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
All checks passed!
0 errors, 0 warnings, 0 informations
No broken requirements found.
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
"findings": []
"secret_values_included": false
"status": "PASSED"
```

Complete offline verification:

```text
python -m unittest discover -s tests -v
Ran 1249 tests in 435.162s
OK (skipped=7)

tools/coverage_gate.py
Ran 1251 tests in 977.617s
OK (skipped=7)
COV000 coverage gate passed: overall 80.55%
```

The coverage gate invokes the repository's offline runner under coverage, so its 1,251-test
result includes the full discovery suite plus the two legacy root tests. No coverage baseline
was changed.

### Task C verification — 2026-07-29

Focused normalization, strategy, ATR, coordinator, session-engine, historical-capture,
repository-preflight, and R6 lineage tests:

```text
Ran 124 tests in 9.582s
OK

Ran 34 tests in 0.883s
OK
```

Complete offline network-denied runner after correcting the stale R5-only downstream lineage
assertion:

```text
Ran 1263 tests in 424.399s
OK (skipped=7)
```

The offline runner used an in-process import-only placeholder for `coverage.Coverage` because
the isolated clone has no `.venv` and the available system Python reports
`No module named coverage`. The two `test_coverage_gate` policy tests passed under that
placeholder, but no measured coverage data was collected and `tools/coverage_gate.py` was not
claimed as passed. No dependency was installed and no package or interpreter was borrowed from
the live checkout.

All other universal gates:

```text
STATIC_GUARD_PASSED
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
No broken requirements found.
"findings": []
"secret_values_included": false
"status": "PASSED"
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
All checks passed!
0 errors, 0 warnings, 0 informations
R6_BINDING_VERIFIED 385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac
```

## Deviations and findings

1. The Phase 7 plan proposed an order-capable overnight swing lane. That was not implemented
   because it conflicts with the current frozen paper authority and lacks preregistered
   overnight-gap execution assumptions. `swing-shadow` provides evidence without silently
   expanding broker authority.
2. The WIP branch was not merged wholesale. It predates the two executor-recovery commits and
   would have regressed them. Required pieces were reapplied over `main`.
3. The executor adapter itself was not rebuilt or materially refactored. The new recovery
   composition is a narrowly proven GET-only finalization path in front of the preserved
   executor.
4. R5 cannot independently pin its own bytes while also binding the runtime file that contains
   its loader. The final commit/tag and the hashes above are therefore the external trust root.
5. No live runtime evidence or paper order was generated from this isolated implementation
   clone. Synthetic and contract tests prove mechanics only and make no edge claim.
6. Task C does not broaden the production universe, relax an entry threshold, or create a
   signal from derived data. It removes only the whole-session penalty for bounded IEX
   omissions; a fresh open-session soak is still required before calling provider behavior
   proven.
7. The master brief's pinned-file diff gate is nonempty because Phase 7 explicitly authorizes
   additive R5/R6 amendments to the bound strategy/runtime files. Those effective bytes are
   content-addressed by R6; the frozen parent manifests themselves were not modified.
8. The mandatory coverage measurement could not run in this isolated clone because its
   provisioned `.venv` is absent and the system interpreter lacks `coverage`. Per the offline
   dependency rule, no installation was attempted. Integration must rerun the unmodified
   coverage gate in the locked CI environment.

## Operator follow-ups

1. Fast-forward the live checkout to the published commit only when no scheduled process is
   using it, then let a fresh watchdog invocation finalize the already-flat frozen lifecycle.
   Verify the dashboard and local read-only status afterward. Do not manually submit an order
   for this recovery.
2. Retain V1R2 as `NO_EDGE_CLAIM` until independent chronological replay and live shadow
   evidence satisfy the frozen advancement criteria.
3. If overnight swing paper execution is still desired, preregister a separate authority
   amendment and conservative gap-risk/cost model before adding broker wiring.
4. Accumulate an open-session IEX soak with the new per-symbol counts. Before any future
   live-money stage advancement, move market-data entitlement to SIP and complete a fresh
   paper soak with zero imputation; do not reuse IEX-era performance evidence as proof.

## Safety attestation

Paper-only routing is preserved. No live mode or live endpoint was added. No credential or
private value was copied into, written into, logged by, or exposed in this change or its
validation. At runtime, the GET-only swing-shadow command uses the existing credential loader
solely for fixed-origin market-data reads and never constructs a trading client. No account-wide
cancel or liquidation was added. No gate, cost, test, or limit was weakened beyond the two
explicitly registered V1R2 admission changes and the conservative `0.995` sizing headroom. No
edge claim is made. The immutable V1, V8, V9, R1-R5, and Autonomy Ladder artifacts remain
untouched.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are
untouched.

## 2026-08-03 — Causal post-fetch market-data timestamp repair (r9)

### Status

**COMPLETE IN ISOLATED LOCAL MAIN — NOT YET INTEGRATED OR ACTIVATED**

Base revision: `7a97df9` (`codex(phase-7): schedule brokerless evolution campaigns`).

The live incident was reproduced from read-only evidence in the operational checkout. Every
watchdog tick stopped before stack construction with `DataIntegrityError` at
`BEFORE_STACK_FACTORY_INVOCATION`; broker construction and mutation counts remained zero. The
engine captured its decision time before issuing the bounded REST reads, while the REST adapter
correctly stamped each bar at response receipt a few milliseconds later. The normalizer then
compared those post-fetch availability stamps to the stale pre-request timestamp and rejected
valid bars as future data. The worker consequently never reached strategy scanning.

The repair computes a causal observation time after each fetch and uses it for bar normalization,
universe evaluation, candidate locking, and evidence. It does not backdate availability and does
not admit an event before its availability stamp. The frozen 30-minute opening range, five-minute
expiry, one-candidate-per-symbol/session rule, candidate replacement prohibition, V1R2 thresholds,
risk policy, and executor are unchanged. Expired candidates are not backfilled.

### Source-binding decision

The additive r9 amendment is:

- path: `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260803_r9.json`
- canonical content SHA-256: `2b14fb55be6d98bbe9d6ea1e41faad779b7cc13a9011a53b83e3a75ec8242634`
- manifest byte SHA-256: `c0cf3519cb267665559ce6dac3e4962e394fab5de583cb7c25d19c70b01a0a4d`
- approval origin: `HUMAN_AUTHORIZED_CAUSAL_POST_FETCH_TIMESTAMP_REPAIR`
- execution authority expanded: `false`
- live money execution: `STRUCTURALLY_FORBIDDEN`

R9 truthfully binds the effective bytes for `autonomous_session.py`, `autonomy_runtime.py`,
`production_session_market_data.py`, and the previously source-bound
`tests/test_autonomous_session.py`. Its predecessor is immutable r8; the full r1-r9 predecessor,
successor, content-address, effective-byte, and resealed-tamper chain is checked at runtime.

### Touched paths

- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/production_session_market_data.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260803_r9.json`
- `tests/test_autonomous_session.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_production_session_market_data.py`
- `tests/test_repository_preflight.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### Verification

Focused market-data, session, source-binding, and repository-preflight suite:

```text
$env:AAB4_CI_OFFLINE='true'; python -m unittest tests.test_production_session_market_data tests.test_autonomous_session tests.test_autonomy_runtime tests.test_repository_preflight
Ran 123 tests in 10.792s
OK
```

Complete offline suite:

```text
$env:AAB4_CI_OFFLINE='true'; python tools\offline_test_runner.py
Ran 1351 tests in 539.091s
OK (skipped=7)
```

Coverage regression gate (fresh complete instrumented run after the first wrapper attempt reached
its 904-second tool timeout without returning a test result):

```text
$env:AAB4_CI_OFFLINE='true'; python tools\coverage_gate.py
Ran 1351 tests in 1234.872s
OK (skipped=7)
COV000 coverage gate passed: overall 80.80%
```

Remaining universal gates:

```text
python -m alpaca_bot.static_guard
STATIC_GUARD_PASSED

python -m ruff check alpaca_bot tests tools
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations

python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"

python -m compileall -q alpaca_bot tests
PASSED (no output)

python tools\repository_preflight.py --root . --json
"findings": []
"secret_values_included": false
"status": "PASSED"

python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT

python -m pip check
No broken requirements found.
```

The delayed-response regression advances a fake clock by 250 milliseconds between request and
REST response, stamps bars at response receipt, and proves the bars normalize and the strategy
scan executes at the causal post-fetch time. The universe regression asserts one SPY signal, four
immutable scan-evidence hashes, zero broker constructions, and zero broker orders.

### Deviations and integration follow-up

The operational checkout and its runtime evidence were inspected read-only to diagnose the
active incident; they were not modified. This isolated implementation was not pushed, copied into
the operational checkout, or activated because integration remains reserved for the orchestrator
under `MASTER_BRIEF.md`. After integration, one fresh paper-only watchdog tick must prove that the
session worker reaches normal strategy evaluation without `DataIntegrityError`; no expired signal
may be backfilled. No Alpaca paper lifecycle is required merely to prove this pre-broker data-path
repair.

### Safety attestation

The repair creates no broker client during scanning and submitted, canceled, replaced, or mutated
zero orders or positions during verification. Paper-only routing, long-only behavior, owned-intent
mutation boundaries, regular-hours constraints, candidate expiry, duplicate suppression, and all
risk limits remain unchanged. No live mode, live endpoint, endpoint override, account-wide cancel,
account-wide liquidation, new broker construction site, strategy parameter, or promotion authority
was added. `.env`, `x application.txt`, credential values, and private runtime content were neither
copied nor included in the patch. `ADAPTIVE CHAMPION: NO_TRADE`, `STRATEGY EDGE: NO_EDGE_CLAIM`,
and `LIVE-MONEY EXECUTION: FORBIDDEN` remain in force.

## Task D — scheduled off-hours evolution

Status: **COMPLETE** in the isolated clone. Task D was implemented after the separately
committed Task B baseline `f131087` and remains unpushed for orchestrator integration.

### Root decisions

1. Scheduled evolution reuses the existing autonomy-owned nightly/weekly research-worker
   subprocess lane. The sidecar starts only after the existing nightly or weekly workflow body
   completes, with hard wall-clock limits of 300 seconds nightly and 1,200 seconds weekly.
   Evolution failure is converted to a sanitized durable `SKIPPED_SAFE` receipt and cannot
   change the research worker's successful result.
2. Scheduled campaigns accept only verified, content-addressed REAL historical fixtures.
   Missing, insufficient, invalid, or in-session inputs fail closed to a skip receipt; there is
   no demo or synthetic fallback in scheduled operation.
3. Nightly campaigns use train/validation only and structurally never call the holdout
   evaluator. Weekly campaigns reserve access in a SQLite append-only hash-chain before
   holdout evaluation. A reservation consumes that ISO week's single access even if the
   process or evaluation later fails, preventing retry-based holdout mining.
4. Campaign generations and outcomes are stored in the existing append-only evolution
   archive. A verified, bounded latest receipt exposes only read-only campaign status and up
   to three candidate identities on the detailed monitor.
5. Winners have `winner_promotion_authority: NONE`, `automatic_promotion: false`, and
   `adaptive_authority: SHADOW_ONLY`. Advancement remains exclusively behind the existing
   preregistration, source-binding amendment, and canary process.
6. Task D did not modify `alpaca_bot/autonomy_service.py`. Its exact source-bound bytes remain
   intact; the existing service already reaches `research_worker.py` through the registered
   nightly/weekly invoker. No r9 amendment was needed, and r8 remains the immutable chain head.

### Touched paths

- `alpaca_bot/evolution/scheduled.py`
- `alpaca_bot/research_worker.py`
- `alpaca_bot/status_monitor.py`
- `tests/test_scheduled_evolution.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### Verification

Focused scheduled-evolution, research-worker, monitor, and service integration:

```text
Ran 39 tests in 57.668s
OK
```

Complete offline functional suite:

```text
$env:AAB4_CI_OFFLINE='true'; python -m unittest discover -s tests -q
Ran 1346 tests in 493.472s
OK (skipped=7)
```

Repository offline runner:

```text
$env:AAB4_CI_OFFLINE='true'; python tools\offline_test_runner.py
Ran 1348 tests in 489.683s
OK (skipped=7)
```

Coverage gate:

```text
python tools\coverage_gate.py
Ran 1348 tests in 923.987s
OK (skipped=7)
COV000 coverage gate passed: overall 80.83%
```

Universal gates:

```text
python -m alpaca_bot.static_guard
STATIC_GUARD_PASSED

python -m ruff check alpaca_bot tests tools
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations

python -m compileall -q alpaca_bot tests
PASSED (no output)

python tools\repository_preflight.py --root . --json
"candidate_files_scanned": 358
"findings": []
"secret_values_included": false
"status": "PASSED"

python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT

python -m pip check
No broken requirements found.

python -m unittest test_connection.py test_x_sentiment.py -v
Ran 2 tests in 0.000s
OK
```

Deterministic replay:

```text
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
```

R8 lineage, resealed-tamper rejection, and exact dynamic-capture source binding:

```text
Ran 3 tests in 0.679s
OK
```

### Deviations and integration note

The phase document preferred reusing `autonomy_service` mechanics, which this implementation
does, but a direct edit to the service would have changed indirectly source-bound bytes.
Instead, Task D composes after the existing nightly/weekly research body inside the worker
that the service already invokes. This preserves the source binding and the required
after-capture ordering. The outer research coordinator may itself return its pre-existing
durable due/skip receipt before launching a worker when its own prerequisites are absent;
when a worker is launched, scheduled evolution independently records its own durable skip for
missing or invalid REAL fixtures.

### Task D safety attestation

Scheduled evolution is offline and brokerless: it imports no Alpaca client or network module,
constructs zero broker clients, submits zero orders, performs zero live-money actions, and has
no execution or promotion authority. Campaigns are prohibited during regular trading hours.
Nightly holdout access is forbidden; weekly access is limited to one pre-recorded reservation
per ISO week in a verified append-only ledger. Failures are sanitized, durable where storage
is available, and nonblocking to trading lanes. No secret or private provider value is
logged. Paper-only, long-only, owned-intent-only mutation, `NO_TRADE`, and
`STRUCTURALLY_FORBIDDEN` live-money boundaries remain unchanged.

## Task B — registered swing paper-execution wiring

Status: COMPLETE

Baseline: local `main` and `origin/main` were both
`5ab5db0d041dbf1144e9935ba72d0ee7bb640bb3` before Task B work began.
No live checkout or private runtime tree was read. No push was performed.

### Root decisions

1. `swing-run` is composed only in the existing SG022-approved `cli.py` root. It obtains
   official Alpaca calendar/clock truth, fixed IEX daily bars and a current quote, then passes
   an armed paper broker factory into a broker-construction-free coordinator. The coordinator
   creates no broker for `STAND_ASIDE` / `HOLD` decisions.
2. Swing entries and exits use the existing `OrderExecutor`: long BUY entries use
   `approve_and_persist` plus `submit_intent`; risk-reducing SELL exits use
   `close_owned_quantity`. Orders are market `DAY`, regular-hours only. Run IDs are stable
   `swing_`-prefixed identities. There is no GTC or extended-hours path.
3. `RiskProfileName.SWING` is the only legacy profile permitted to hold overnight. Its
   absolute legacy envelope is subordinate to the registered `SwingRiskPolicy`: 0.40% risk
   per trade, 5% per-position notional, 15% swing gross, 1.20% swing open risk, and three
   concurrent positions. Entries are long-only and use only 90% of available cash, preserving
   the structural account-wide leverage ceiling of 1.0.
4. The shared ledger is the ownership authority. Broker positions are reconciled against the
   aggregate owned-fill ledger. A single read-only ownership projection subtracts proven
   `swing_` quantities from day preflight flatness, day `startup_flat`, and day marked
   exposure. Unknown, short, duplicate, missing-mark, or broker/ledger-mismatched quantities
   fail closed.
5. The existing `session` phase invokes the fixed `swing-run` subprocess immediately before
   composing the long-lived day worker. This ordering lets the bounded swing invocation
   acquire and release the existing single-writer lease before the day worker begins. A swing
   subprocess failure is isolated from day-lane startup; the day preflight still independently
   rejects unresolved broker or ledger state.
6. Swing receipts live under `session_evidence/swing_execution` for operator inspection but
   are excluded from day-strategy ladder counts. They contain no credentials and grant no
   adaptive or live-money authority.
7. Source-binding amendment r8 truthfully activates only registered paper swing authority and
   binds the effective bytes of every previously bound file changed by Task B. Immutable V1,
   V9, and r1-r7 artifacts remain unchanged.

### Content-addressed amendment

- Manifest:
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r8.json`
- Schema: `strategy-v1-runtime-v9-source-amendment-v8`
- Approval origin: `HUMAN_AUTHORIZED_SWING_EXECUTION_PAPER_ONLY`
- Manifest byte SHA-256:
  `fbcb62b6aef1a44aa1b02aa81a938f3e6e34b3721133d6f080b8ed07a2f5efcc`
- Canonical content SHA-256:
  `eb7e4fbbc758ba8cd75e066ed66af6c209e6e320b411ddc6af2a7e8b28a86e36`
- Authority: `REGISTERED_PAPER_ONLY`
- Adaptive champion: `NO_TRADE`
- Strategy edge: `NO_EDGE_CLAIM`
- Live-money execution: `STRUCTURALLY_FORBIDDEN`

The r5, r6, r7, and r8 predecessor/successor continuity, current-byte binding, resealed-tamper,
and bound-source drift tests all pass.

### Touched paths

- `alpaca_bot/swing_execution.py`
- `alpaca_bot/swing_ownership.py`
- `alpaca_bot/cli.py`
- `alpaca_bot/config.py`
- `alpaca_bot/domain.py`
- `alpaca_bot/safety.py`
- `alpaca_bot/broker.py`
- `alpaca_bot/reconciliation.py`
- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/production_risk.py`
- `alpaca_bot/percent_equity_risk.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/ladder_evidence.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r8.json`
- `tests/test_swing_execution.py`
- `tests/test_swing_shadow.py`
- `tests/test_percent_equity_risk.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_core_domain_config.py`
- `tests/test_repository_preflight.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### Verification

```text
$env:AAB4_CI_OFFLINE='true'; python -m unittest discover -s tests -q
Ran 1334 tests in 455.667s
OK (skipped=7)

$env:AAB4_CI_OFFLINE='true'; python tools\offline_test_runner.py
Ran 1336 tests in 550.127s
OK (skipped=7)

python tools\coverage_gate.py
Ran 1336 tests in 1209.454s
OK (skipped=7)
COV000 coverage gate passed: overall 80.80%

python -m unittest test_connection.py test_x_sentiment.py -v
Ran 2 tests in 0.000s
OK

python -m alpaca_bot.static_guard
STATIC_GUARD_PASSED

python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"

python -m compileall -q alpaca_bot tests
PASSED (no output)

python -m pip check
No broken requirements found.

python tools\repository_preflight.py --root . --json
"findings": []
"secret_values_included": false
"status": "PASSED"

python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT

python -m ruff check alpaca_bot tests tools
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations
```

The network-free swing contract persisted a filled overnight `swing_` entry in the shared
ledger and a matching broker SPY position. It proved all three required coexistence results:
the day preflight/startup projection was flat after excluding the swing quantity, day marked
gross and position count were zero after subtracting swing ownership, and the swing sleeve
retained its own marked exposure. Separate contract tests proved market `DAY` submission
through the real executor, fixed run-ID prefix, broker-free `STAND_ASIDE`, the sole overnight
profile invariant, and live-host rejection.

### Deviations and integration follow-up

1. The section-2 text suggested launching the swing subprocess after the long-lived day worker.
   That ordering cannot execute in the same synchronous session phase. Task B runs the bounded
   subprocess immediately before worker composition, under the same scheduler phase and before
   the day worker acquires the writer lease.
2. The credentialed paper preflight and an actual RTH swing lifecycle were not run in this
   isolated, network-free clone. After orchestrator integration, the existing production
   process may exercise `swing-run` during RTH under its normal `.env` and paper-only gates.
3. The master pinned-file diff gate remains nonempty because prior Phase 7 amendments already
   changed pinned files and Task B expressly authorizes r8. R8 validates the exact effective
   bytes; the immutable parent manifests and r1-r7 remain unchanged.

### Task B safety attestation

Paper endpoint only. Long-only. Regular-hours market `DAY` orders only. No live mode, endpoint
override, resting GTC order, short sale, account-wide cancel, account-wide liquidation, new
broker construction root, or unowned mutation was added. Existing order ownership, durable
intent, arm-token, dedicated-account, lease, reconciliation, and executor checks remain in
front of every submission. Ambiguous cross-lane ownership fails closed. No credential or
private value was read, copied, hashed, written, logged, or exposed. `ADAPTIVE CHAMPION:
NO_TRADE`, `STRATEGY EDGE: NO_EDGE_CLAIM`, and `LIVE-MONEY EXECUTION:
STRUCTURALLY_FORBIDDEN` remain unchanged.

## Section 6 recovery deadlock repair — 2026-07-30

Status: IMPLEMENTATION COMPLETE; LIVE ACCEPTANCE AND MEASURED COVERAGE PENDING.

### Actual root cause

The failure was reproduced from the registered live-state shape with a synthetic GET-only
account and exact-run ledger:

```text
TrustedRuntimeError
cleanup-only composition requires durable owned exposure
create_armed_called False
```

`compose_production_canary_stack` computed `flat_cleanup_base == True` for a non-empty,
fully-terminal exact-run ledger with zero broker orders, zero broker positions, zero local
ownership, current account binding, and passing integrity. It then computed
`verified_flat_cleanup == False` solely because the store was UNFROZEN. With no durable owned
exposure remaining, the next precondition raised
`cleanup-only composition requires durable owned exposure` before a stack reference was
returned. Commit `c90a075` correctly authorized the broker factory for a terminal-flat ledger,
but this earlier pinned-runtime precondition prevented the code from reaching that factory.
The fresh preflight receipt was likewise downstream-irrelevant. Neither prior ruled-out cause
was reverted.

### Repair

1. An unfrozen terminal-flat exact-run lifecycle is now an allowed
   `verified_flat_cleanup` basis alongside the existing transient restart freeze and the
   narrowly-proven dispatch-risk incident freeze.
2. That verified-flat path is not re-frozen during composition.
3. It composes `EndpointGuardedBroker` around the existing Alpaca paper GET-only preflight
   client. `create_armed_paper_broker` is not called.
4. Finalization repeats fresh reconciliation and exact account, terminal-ledger, integrity,
   zero-position, zero-order, and zero-owned-position proofs. It releases the writer lease and
   transitions the controller to `SAFE_DISABLED_STATE`. An already-unfrozen store requires no
   unfreeze mutation; allowed frozen variants retain the existing exact freeze-state CAS.
5. `session_engine_failure` evidence now records the message only for the exact
   `alpaca_bot.autonomy_runtime.TrustedRuntimeError` type and only when the message is in the
   reviewed stack-precondition literal allowlist. Arbitrary exceptions, provider text, and
   unreviewed messages remain excluded.
6. The regression proves the unfrozen terminal-flat composition and finalization are GET-only,
   the armed broker factory and every broker mutation remain unused, the frozen variants still
   pass, and the subsequent control-plane path can return to read-only preflight and the normal
   session lane.

### R7 immutable source binding

- Manifest:
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r7.json`
- Approval origin: `HUMAN_AUTHORIZED_RECOVERY_DEADLOCK_REPAIR`
- R7 content SHA-256:
  `2f6d20c2e8dd00718a1cff3da4f26eb42f31ed03310bbadce8e3f42b668fd81b`
- R7 byte SHA-256:
  `15139699ff2255a8197458b91485c890d2b6ee31132aec4f142c32984027be16`
- Effective `alpaca_bot/autonomous_session.py`:
  157508 bytes,
  `0c95dbf16f734bcba4deb8544ec74f93a3bc1dd60b42b6e0e271a095090a5742`
- Effective `alpaca_bot/autonomy_runtime.py`:
  252424 bytes,
  `21d8f65a5b77345e2254a041324fe52977918a6e09bd464ec7b0252fd7b87bf9`

R7 declares no strategy, risk-policy, sizing, market-data, universe, swing-authority, or
execution-authority expansion. It preserves `NO_TRADE`, `NO_EDGE_CLAIM`, and
`STRUCTURALLY_FORBIDDEN` live-money authority.

### Touched paths

- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r7.json`
- `tests/test_autonomy_runtime.py`
- `tests/test_production_session_engine.py`
- `tests/test_repository_preflight.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### Verification

Focused recovery, session, source-binding, and preflight regressions:

```text
python -m unittest tests.test_autonomy_runtime tests.test_autonomous_session
  tests.test_production_session_engine tests.test_repository_preflight -v
Ran 124 tests in 12.289s
OK
```

Exact offline runner without the unavailable dependency:

```text
$env:AAB4_CI_OFFLINE='true'; python tools\offline_test_runner.py
Ran 1267 tests in 395.939s
FAILED (errors=1, skipped=7)
ERROR: tests.test_coverage_gate
ModuleNotFoundError: No module named 'coverage'
```

Complete non-coverage execution with an in-process import-only `coverage.Coverage` placeholder:

```text
Ran 1268 tests in 373.038s
OK (skipped=7)
```

The placeholder did not collect coverage, implement coverage behavior, alter repository files,
or make a coverage claim. It only allowed the two coverage-policy unit tests, which exercise
baseline parsing and regression rules, to import. The isolated clone still has no `.venv`, and
no package was installed or borrowed.

Remaining universal gates:

```text
python -m unittest test_connection.py test_x_sentiment.py -v
Ran 2 tests in 0.000s
OK

python -m alpaca_bot.static_guard
STATIC_GUARD_PASSED

python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"

python -m compileall -q alpaca_bot tests
PASSED (no output)

python -m pip check
No broken requirements found.

python tools\repository_preflight.py --root . --json
"findings": []
"secret_values_included": false
"status": "PASSED"

python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT

python -m ruff check alpaca_bot tests tools
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations

python tools\coverage_gate.py
ModuleNotFoundError: No module named 'coverage'
```

The R5, R6, and R7 content-address, predecessor, successor, resealed-tamper, effective-byte,
and runtime-binding tests passed. The master pinned-file diff gate remains intentionally
nonempty because Phase 7 expressly authorizes additive source-binding amendments; R7 binds the
new effective bytes while the immutable V1/V9 parents and R1-R6 amendment files remain
unchanged.

### Deviations and operator follow-ups

1. The live checkout and `runtime/` were not read. The master brief explicitly forbids access
   from this isolated lane, so the synthetic regression proves mechanics but not the live RTH
   acceptance.
2. After orchestrator integration, run one fresh watchdog tick during RTH from the exact
   terminal-flat/unfrozen state. Confirm the controller reaches `SAFE_DISABLED_STATE`, the
   session row becomes terminal, the lease is released, and all broker mutation counts remain
   zero. Then verify the following session completes preflight and enters the normal session
   lane.
3. Rerun the unchanged full offline runner and `tools/coverage_gate.py` in the locked
   integration environment containing the provisioned dependency set.
4. Task B was not continued. Section 6 remained the sole priority through implementation,
   binding, and verification.

### Section 6 safety attestation

Paper-only routing remains fixed. No live mode, live endpoint, endpoint override, account-wide
cancel, account-wide liquidation, or new broker construction site was added. The terminal-flat
path constructs only a GET-only paper client and makes zero submissions, cancellations,
replacements, or position mutations. Empty, nonterminal, nonflat, unowned, mismatched-account,
integrity-failed, and unreviewed-freeze states remain fail-closed. No credential or private
value was read, copied, hashed, written, logged, or exposed. No gate, cost, test, or limit was
weakened. No edge claim is made. The immutable V1/V9 parent artifacts, R1-R6 amendments,
validated executor, and commit `c90a075` behavior remain preserved.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are
untouched.

## 2026-08-04 — Task E quote-completability and bounded re-lock (r10)

### Status

**PARTIAL — IMPLEMENTATION AND R10 SOURCE BINDING COMPLETE; REQUIRED PYTHON
VERIFICATION AND LOCAL COMMIT BLOCKED BY THE ISOLATED CLONE ENVIRONMENT.**

Base revision: `cbef195a576c8445691daa853400ef66e6554724`. No fetch, push, live-checkout
access, runtime-state access, credential read, broker construction, or broker mutation was
performed.

### Implementation

1. Production candidate locking now requires a causally observed IEX quote whose event age is
   within the registered five-second `max_quote_age`, whose spread is within the registered
   20-bps `max_spread_bps`, and whose event/availability/lock clocks remain inside the original
   anchor's half-open five-minute window. Missing, stale, wide, pre-anchor, or late quotes cannot
   win the lock race. The admitting quote event ID, clocks, measured age, measured spread, and
   registered limits are recorded in `candidate_causal_lock` evidence.
2. The session database now durably retains the ordered locked-symbol history, whether its sole
   re-lock allowance was consumed, and the latest lock/release evidence hashes. A first expiry
   caused strictly by missing or stale decision data may clear the active lock once. The next
   scan excludes every previously locked symbol. The release requires an untouched
   `CANDIDATE_LOCKED` record with no risk decision, candidate proof, approved quantity, or prior
   re-lock.
3. The re-lock path is capped structurally at two distinct symbols. A second expiry is terminal,
   and all signal-, price/timing-, spread-, feature-, or other gate-based expiries remain
   terminal on the first occurrence. The Strategy V1/V1R2 anchor selector is unchanged, so each
   symbol still exposes only its first immutable qualifying anchor.
4. Evidence links first `candidate_causal_lock` -> `candidate_data_expiry_release` ->
   `candidate_relock_scan` -> second `candidate_causal_lock`. Terminal receipts expose the
   ordered symbols and both evidence hashes.
5. Added regressions for a stale-quote IWM losing to SPY, one data-starved IWM release followed
   by an executable SPY successor, terminal price/timing expiry, terminal second data expiry,
   and the complete evidence/receipt chain.
6. Added additive source-binding amendment r10. It declares no strategy-parameter, risk-policy,
   sizing, market-normalization, timestamp, universe, execution-authority, or live-money
   expansion.

### Touched paths

- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/production_session_engine.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r10.json`
- `tests/test_autonomy_runtime.py`
- `tests/test_production_session_engine.py`
- `tests/test_repository_preflight.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### R10 content address

```text
manifest_id: strategy-v1-runtime-v9-source-amendment-20260804-r10
canonical content SHA-256: 502f4183961bd39706722ebefcc1e636b916a3d034f09fcc0d615bcea6984cf1
manifest byte SHA-256: 8a0d1a3096100db40bda91d1cb955736fe67e2e7cf6925c27b0205e883a9a78e
predecessor: strategy-v1-runtime-v9-source-amendment-20260803-r9
approval origin: HUMAN_AUTHORIZED_QUOTE_COMPLETABILITY_AND_BOUNDED_RELOCK
live-money execution: STRUCTURALLY_FORBIDDEN
```

### Verification actually completed

R10 canonical-content, effective-byte, and JSON-integrity check using the available local Node
runtime:

```text
R10_CONTENT_SHA256=502f4183961bd39706722ebefcc1e636b916a3d034f09fcc0d615bcea6984cf1
R10_MANIFEST_BYTE_SHA256=8a0d1a3096100db40bda91d1cb955736fe67e2e7cf6925c27b0205e883a9a78e
```

Patch whitespace check:

```text
git diff --check
PASSED (no output)
```

### Verification blocker

The master brief requires `.venv\Scripts\python.exe`, but that file is absent in this clone.
The managed shell also exposes no executable Python or pinned checker:

```text
NO_VENV
py      NOT_FOUND
python  NOT_FOUND
python3 NOT_FOUND
ruff    NOT_FOUND
pyright NOT_FOUND
```

The host installation exists at
`C:\Users\mstin\AppData\Local\Programs\Python\Python312\python.exe`, but the managed sandbox
rejects executing or copying it with `Access is denied`. No package was installed and no
interpreter or dependency was borrowed from the live checkout. Consequently none of the
following are claimed as run or passed: the focused Task E regressions, full offline suite,
static guard, pinned ruff, pinned pyright, deterministic replay, compileall, pip check,
repository preflight, lock consistency, coverage gate, or Python amendment-chain tests.

### Deviations and smallest unblocker

No local commit was created because the operator explicitly required every verification gate to
pass before committing. The smallest unblocker is to provision this isolated clone's expected
`.venv` from the already locked offline dependency set, or otherwise make the provisioned Python
3.12 interpreter executable inside the managed workspace. Then run every required gate, append
the verbatim results here, and create the requested `codex(phase-7)` local-main commit without
pushing.

### Task E safety attestation

Paper-only routing remains fixed and live order routing remains forbidden. No live endpoint,
endpoint override, shorting, account-wide cancel/liquidation, new broker construction site,
unowned mutation, credential logging, strategy threshold change, risk-policy change, or
execution-authority expansion was added. `NO_TRADE` remains fail closed. No edge claim is made.
Immutable parent manifests and prior amendments r1-r9 are untouched; the explicitly authorized
bound-source changes are content-addressed by additive r10.

## 2026-08-04 — Task D nightly capture and evolution recovery (r11)

### Status

**PARTIAL — IMPLEMENTATION, TEST AUTHORING, AND R11 SOURCE BINDING COMPLETE;
REQUIRED PYTHON VERIFICATION AND INDEX REGISTRATION ARE BLOCKED BY THE MANAGED
SANDBOX.**

Base revision: `c0a9bb415145c8998270e5f9eabcaa7c07248aec`. The requested fetch,
checkout, and hard reset could not write `.git/FETCH_HEAD`; the existing checkout was already
on `main` at the expected `c0a9bb4` commit. No push or commit was performed. No live runtime,
credential, broker, or provider state was read.

### Capture defect identified and repaired

The coordinator used the nominal schedule as both fixture discovery cutoffs and deliberately
started at `reference_date - 1` (`alpaca_bot/automated_research.py` at base lines 2181-2189 and
2244-2245). A successful capture is published after that nominal instant, so the immediate
verification pass could not see the file it had just created. The capture CLI independently
rejected every same-New-York-date request before consulting the official calendar
(`alpaca_bot/scalable_historical_capture.py` at base line 1125), even after the official close.
Together these rules forced the 23:00Z lane one session behind and produced a deterministic
receipt/verification mismatch for newly published symbol captures.

The coordinator now discovers and re-verifies at injected actual cutoffs, permits the scheduled
New York date as the first candidate, and binds the nightly dataset to the post-capture cutoff.
The capture CLI permits same-day work only through a GET-only official-calendar adapter that
proves the official close is not later than the injected capture time. Future dates, incomplete
sessions, incomplete pagination, sparse-minute normalization overflow, close-boundary
inconsistency, implementation drift, and provider/deadline failures still reject without
widening any normalization bound.

Capture evidence now records reviewed per-symbol reason-code literals, missing symbols, and a
separate verification result for every attempted target symbol. The outer 15-minute subprocess
deadline also becomes `CAPTURE_DEADLINE_EXHAUSTED` rather than losing the entire nightly
receipt. Provider messages and payloads are not persisted.

### Library-only evolution recovery

When nightly preparation reports an incomplete or uncaptured latest session with valid capture
evidence, the research lane invokes the existing bounded brokerless evolution sidecar against
the accumulated verified fixture library. The selector excludes incomplete date blocks and
chooses the largest deterministic cohort with one homogeneous capture-contract fingerprint.
The durable receipt records `ACCUMULATED_VERIFIED_LIBRARY_ONLY`, the capture evidence hash,
the missing symbols, and the complete-session/fixture counts. An empty or insufficient library
skips cleanly. Nightly holdout evaluation remains forbidden, weekly behavior is unchanged,
adaptive authority remains `SHADOW_ONLY`, and all sidecar failures are reduced to safe receipts
without propagating into trading authority.

### Touched paths

- `alpaca_bot/automated_research.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/evolution/real_data.py`
- `alpaca_bot/evolution/scheduled.py`
- `alpaca_bot/research_worker.py`
- `alpaca_bot/scalable_historical_capture.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json`
- `tests/test_automated_research.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_repository_preflight.py`
- `tests/test_scalable_historical_capture.py`
- `tests/test_scheduled_evolution.py`
- `tools/repository_preflight.py`
- `docs/codex/reports/PHASE_7_REPORT.md`

### R11 content address

```text
manifest_id: strategy-v1-runtime-v9-source-amendment-20260804-r11
canonical content SHA-256: 31a9be90e2580a77248c742fa9e7b989497b4855b6858782b1dd73d574da442d
manifest byte SHA-256: aed8d4a912bcbf1254a3a1dcd257436dc083874d578e3c861e490210d4f4f6c5
predecessor: strategy-v1-runtime-v9-source-amendment-20260804-r10
approval origin: HUMAN_AUTHORIZED_NIGHTLY_CAPTURE_AND_EVOLUTION_RECOVERY
live-money execution: STRUCTURALLY_FORBIDDEN
```

The effective `alpaca_bot/autonomy_runtime.py` binding is 309605 bytes with SHA-256
`6cf98b6da91839be22912e3b22d80f47d2e8920d5a976f62f08796adcef9bcb2`.

### Verification actually completed

- `git diff --check` — passed with no output.
- Node canonical-JSON recomputation — claimed and observed r11 content hashes both
  `31a9be90e2580a77248c742fa9e7b989497b4855b6858782b1dd73d574da442d`.
- PowerShell byte checks — r11 byte hash and effective runtime length/hash match the amendment.
- Python, ruff, and pyright discovery — all unavailable in the managed shell.

`git add -f` was attempted for r11 as explicitly required, but the sandbox denied creation of
`.git/index.lock`. `git status --ignored` therefore still reports the r11 file as ignored. The
orchestrator must force-add it and verify it is tracked before committing.

### Exact orchestrator verification and registration commands

```powershell
git add -f -- artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json
git ls-files --error-unmatch artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json
git status --short -- artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json
python -m unittest tests.test_scalable_historical_capture tests.test_automated_research tests.test_scheduled_evolution tests.test_autonomy_runtime tests.test_repository_preflight -v
python -m unittest discover -s tests -v
python -m unittest test_connection.py test_x_sentiment.py -v
python -m alpaca_bot.static_guard
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
python -m compileall -q alpaca_bot tests
python -m pip check
python tools\repository_preflight.py --root . --json
python tools\check_lock_consistency.py --root .
python -m ruff check alpaca_bot tests tools
python -m pyright
$env:AAB4_CI_OFFLINE = "true"; python tools\offline_test_runner.py
python tools\coverage_gate.py
git diff --check
git status --short
```

Do not commit unless all commands pass and the first `git status` entry for r11 is `A`, not
`!!` or absent.

### Deviations and operator follow-up

The requested repository synchronization and force-add were not possible because `.git` is
read-only in this managed workspace. The required Python tests and checkers were not run because
there is no Python interpreter. The orchestrator must run the commands above with the pinned
environment, resolve any failures without weakening capture/evolution contracts, append the
verbatim results, and commit without pushing.

### Task D safety attestation

Paper-only routing remains fixed and live order routing remains forbidden. Historical capture
is GET-only, IEX-only, bounded, content-addressed, and classified
`HISTORICAL_RECONSTRUCTION_ONLY`; reconstructed availability was not relabeled. No
normalization bound, cost, strategy gate, risk limit, weekly holdout rule, or broker authority
was widened. No broker client is constructed by capture verification or evolution. No secret,
provider payload, raw social text, full account ID, or unrestricted reasoning was logged. Empty,
partial, heterogeneous, stale, invalid, and failed evidence remains fail-closed. Adaptive output
remains `SHADOW_ONLY`, deterministic execution authority is unchanged, `NO_TRADE` remains the
fallback, and no edge claim is made.
