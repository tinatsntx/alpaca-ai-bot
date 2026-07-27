# Phase 5 report — Strategy research lane V2

Status: COMPLETE

## Task-by-task completion

### 1. Candidate choice and specification

Implemented the fixed `ORB_ATR_EXIT_V2_CANDIDATE` hypothesis in
`alpaca_bot/strategy_v2_candidate.py`. It retains the frozen V1 causal entry contract and changes
only exit distance: a causal 14-bar true-range average fixes the stop at 1.0 ATR below the
decision ask and the target at 2.0 ATR above it.

Rationale: this isolates one volatility-adaptation hypothesis while retaining the same universe,
entry timing, anchor discipline, context gates, quote gates, maximum hold, and denominator
contract needed for comparable research. The candidate declares
`RESEARCH_ONLY_NO_ORDER_AUTHORITY` and `NO_EDGE_CLAIM`.

### 2. Preregistration

Added `docs/preregistrations/STRATEGY_V2_PREREG_2026-07-27.md`.

- Exact document SHA-256:
  `c438ccc24cac9ef143fa8e5c6a7d38c9c788e7c225399864467c493d2f3f9fb9`
- Freezes every entry and exit parameter, the three required economic cost scenarios, the
  anchored walk-forward policy, baselines, criteria mapping, authority, and fail-closed rules.
- Requires the exact document hash to enter the append-only trial ledger before replay or metric
  computation.
- States that no result exists yet and that synthetic evidence proves mechanics only.

### 3. Candidate implementation

Added `alpaca_bot/strategy_v2_candidate.py`.

- Uses the same immutable input records and causal entry contract as V1 without changing
  `alpaca_bot/strategy.py`.
- Computes ATR only from the 15-bar closed prefix ending at the immutable first qualifying
  anchor.
- Preserves at most one stable candidate per symbol/session.
- Returns explicit `NO_TRADE` for missing, stale, late, nonpositive-stop, or otherwise invalid
  evidence.
- Has no provider, broker, executor, scheduler, storage, or session-engine import.

### 4. Existing-harness integration

Modified:

- `alpaca_bot/strategy_evaluation.py`
- `alpaca_bot/evaluation_bundle.py`
- `alpaca_bot/evaluation_runner.py`

The candidate is registered additively as `ORB_ATR_EXIT_V2_RESEARCH_ARM`. The standard evaluation
bundle now retains all four existing cost-policy cells for the V2 arm, including the required
base, stressed, and severe cells. V2 config identity is normalized across the allowed
single-symbol historical transport projection and bound into the dataset hash. The offline
evaluation runner includes both V2 source modules in its implementation hash.

Added `alpaca_bot/strategy_v2_research.py`, which:

- validates at least three chronological, disjoint, anchored-expanding folds;
- enforces the registered 30-minute purge and embargo and forbids OOS fixture reuse;
- appends the preregistration/config/fold trial record before any replay or metrics;
- evaluates base, stressed, and severe V2 mechanics;
- produces the standard evaluation bundle; and
- labels the report, every fold/scenario result, the ledger result, and bundle limitation as
  `SYNTHETIC_MECHANICS_ONLY`.

### 5. Static protection

The requested `static_guard.py` edit was not retained because the existing dynamic-watchlist
manifest content-hash-binds that source file. The equivalent test path permitted by the phase
brief was implemented instead:

- AST-verifies the candidate's literal `EXECUTION_AUTHORITY` declaration.
- AST-verifies the candidate imports no broker/execution/session authority.
- AST-verifies the candidate is absent from `autonomous_session.py`, `autonomous_canary.py`,
  `autonomy_runtime.py`, `production_session_engine.py`,
  `production_session_market_data.py`, and `execution.py`.
- Runtime authority remains structurally protected because
  `FrozenV1CandidateAuthority` requires the exact V1 class, while V2 is a distinct subclass and
  is never imported by that path.

The manifest-bound `alpaca_bot/static_guard.py` was restored byte-for-byte to SHA-256
`a2f84809833ca12348b27c7243444eb0d784f848c9e0227006c0592822138acb`.

### 6. Tests

Added:

- `tests/test_strategy_v2_candidate.py`
- `tests/test_strategy_v2_research.py`

Modified `tests/test_evaluation_bundle.py` to require the additive V2 arm and its complete cost
matrix. Tests cover deterministic decisions, immutable anchors/ATR, missing/stale/late
`NO_TRADE`, at-most-one candidate, fixed parameter/authority identity, authority-free imports,
protected import graphs, registration-before-results, three-fold walk-forward mechanics,
synthetic labeling, standard bundle production, and zero broker/order activity fields.

### 7. Honesty audit

The Phase 5 source/test/preregistration language scan found no use of `profitable`,
`outperforms`, or `alpha`. The only `edge` occurrences are the required `NO_EDGE_CLAIM` status
and the frozen criteria ID `strategy-edge-gates-v1`. No result language asserts an economic
finding.

## Verification

All commands used `.venv\Scripts\python.exe` and ran offline from the lane clone.

### `python -m unittest tests.test_strategy_v2_candidate -v`

```text
test_replay_emits_at_most_one_candidate_for_the_symbol_session ... ok
test_same_synthetic_session_is_deterministic ... ok

----------------------------------------------------------------------
Ran 7 tests in 0.194s

OK
```

### `python -m unittest tests.test_strategy_v2_research -v`

```text
test_full_synthetic_walk_forward_registers_before_standard_bundle ... ok

----------------------------------------------------------------------
Ran 1 test in 13.946s

OK
```

### Structural non-selectability test

```text
test_candidate_is_absent_from_executor_and_session_import_graph ... ok
test_candidate_source_declares_no_order_authority_and_imports_no_authority ... ok
```

### Focused integration suite

Command:
`python -m unittest tests.test_strategy_v2_candidate tests.test_strategy_v2_research
tests.test_evaluation_bundle tests.test_evaluation_runner tests.test_static_guard -v`

```text
----------------------------------------------------------------------
Ran 69 tests in 148.613s

OK
```

### `python -m unittest discover -s tests -v`

```text
test_status_is_read_only_and_uninstaller_targets_only_exact_task_set ... ok
test_status_reports_sanitized_exact_contract_checks ... ok
test_watchdog_dashboard_is_loopback_only_and_hidden ... ok

----------------------------------------------------------------------
Ran 1095 tests in 333.119s

OK (skipped=7)
```

### `python -m unittest test_connection.py test_x_sentiment.py -v`

```text
test_legacy_account_helper_is_disabled ... ok
test_returns_shadow_unavailable_without_network ... ok

----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK
```

### `python -m alpaca_bot.static_guard`

```text
STATIC_GUARD_PASSED
```

### `python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism`

```text
"determinism_verified": true
"network_calls": 0
"order_sequence_sha256": "1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2"
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
```

### `python -m compileall -q alpaca_bot tests`

```text
Exit code: 0
```

### `python -m pip check`

```text
No broken requirements found.
```

### `python tools\repository_preflight.py --root . --json`

```text
"candidate_files_scanned": 264
"findings": []
"offline": true
"schema_version": 1
"scope": "WORKTREE_AND_TRACKED_SET"
"secret_values_included": false
"status": "PASSED"
```

The preflight also reported the universal replay output
`runtime/replay/latest.json` as an excluded private path.

### `python tools\check_lock_consistency.py --root .`

```text
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### `python -m ruff check alpaca_bot tests tools`

```text
All checks passed!
```

### `python -m pyright`

```text
0 errors, 0 warnings, 0 informations
```

### `$env:AAB4_CI_OFFLINE = "true"; python tools\offline_test_runner.py`

```text
{"authority":"SHADOW_ONLY","base_universe_count":30,"broker_clients_created":0,
"credentials_in_output":false,"individual_stock_paper_authority":"DISABLED",
"live_money":"STRUCTURALLY_FORBIDDEN","orders_submitted":0,"status":"NO_WATCHLIST"}
----------------------------------------------------------------------
Ran 1097 tests in 298.687s

OK (skipped=7)
```

### Coverage gate

```text
tools/coverage_gate.py: absent in Lane C; skipped per MASTER_BRIEF section 5.
```

### Pinned-file diff gate

Command:

```powershell
git diff --name-only codex-baseline..HEAD |
  Select-String -Pattern "alpaca_bot/(autonomy_runtime|market_data_adapter|production_session_engine|production_session_market_data|strategy|autonomy_ladder)\.py$"
```

```text
No output.
```

The additional frozen-document/artifact/root-shim diff gate also produced no output.

### `git status --porcelain`

```text
No output after the final commit.
```

## Deviations

The phase requested a `static_guard.py` rule if its pattern supported the change cleanly, with an
equivalent unit test otherwise. A first implementation exposed the existing content-addressed
source binding. It was reverted in the next commit without changing the binding manifest, and
the permitted equivalent AST/structural tests were retained. No frozen manifest was changed.

The standard bundle retains its fourth optimistic diagnostic cost cell because the existing
registered protocol requires all four cells. V2 qualification still depends only on the
preregistered base, stressed, and severe cells; optimistic-only values cannot qualify.

## Findings deliberately not fixed

- The existing `HistoricalGateEvaluation` remains the frozen V1
  `strategy-edge-gates-v1` evaluator and continues to score the V1 context arm. The V2 arm is
  present and comparable in every standard bundle but does not replace or relabel that V1 gate.
  A future qualifying V2 gate artifact must be separately registered before real result access.
- Synthetic fixture replay uses the existing pure offline risk/intent mechanics internally, but
  the published V2 bundle and report retain zero broker clients, zero order submissions, and no
  runtime selection authority. This is mechanics evidence only.

## Exact real-data prerequisites

Before a first real OOS interpretation, the operator must supply:

1. At least 80 unique official sessions after purge/embargo: at least 60 walk-forward OOS sessions
   across at least three folds and at least 20 final untouched sessions.
2. At least 120 complete OOS symbol/session denominator cells across at least three of `SPY`,
   `QQQ`, `IWM`, and `DIA`.
3. At least 30 closed counterfactual V2 trades in each of base, stressed, and severe costs.
4. Content-addressed IEX-only, raw-adjustment, full-session bar/quote evidence with complete
   source-event and source-record hashes, official calendar/early-close facts, point-in-time
   universe/corporate-action evidence, and zero unresolved gap/feed/duplicate/correction issues.
5. Preregistration-bound population and split manifests, sealed-test access record, lifetime trial
   ledger, criteria and cost-policy hashes, evaluator implementation hash, and exact V2 config
   hash.

Historical reconstruction must remain `HISTORICAL_RECONSTRUCTION_ONLY`; paper fills cannot become
strategy labels. Missing prerequisites remain `INSUFFICIENT_EVIDENCE` and `NO_TRADE`.

## Operator follow-ups

- Capture and register the real historical population only through the existing bounded,
  GET-only, IEX-only offline research workflow.
- Before any real-result access, register a V2-specific qualifying gate artifact that references
  this preregistration hash without modifying the frozen V1 gate.
- Do not import or select V2 from any runtime session/executor path.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
