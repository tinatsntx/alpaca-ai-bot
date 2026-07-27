# Phase 1 report — toolchain, CI truth, doc integrity

Status: PARTIAL

## Completed tasks

1. Added explicit Ruff configuration in `pyproject.toml`: `target-version = "py312"`
   and the default `E4`, `E7`, `E9`, `F` families plus clean additive `PLE`.
2. Replaced CI's drifted explicit Pyright file arguments with bare `python -m pyright`.
   The Pyright include list now has the current-list/CI union plus clean ratchet modules;
   it documents the direct-check-before-inclusion procedure.
3. Added the exact installed `coverage==7.15.2` CI-only lock pin, the lock-consistency
   allowlist entry, `tools/coverage_gate.py`, and `tests/test_coverage_gate.py`.
4. Added coverage-gate CI placement after the offline suite and pre-commit parity for Ruff,
   Pyright, and compileall. Enabled both Dependabot update queues.
5. Corrected the requested current-state descriptions in `README.md`,
   `docs/IMPLEMENTATION_STATUS.md`, `docs/TEN_X_UPGRADE_REPORT.md`, and the factual tooling
   sentence in `AGENTS.md`.

Files added or modified: `.githooks/pre-commit`, `.github/dependabot.yml`,
`.github/workflows/ci.yml`, `.gitignore`, `AGENTS.md`, `README.md`,
`docs/IMPLEMENTATION_STATUS.md`, `docs/TEN_X_UPGRADE_REPORT.md`, `pyproject.toml`,
`requirements-ci.lock`, `tests/test_coverage_gate.py`, `tests/test_lock_consistency.py`,
`tests/test_repository_preflight.py`, `tools/check_lock_consistency.py`, and
`tools/coverage_gate.py`.

## Pyright scope

Before:

```text
alpaca_bot/percent_equity_risk.py
alpaca_bot/production_risk.py
alpaca_bot/static_guard.py
alpaca_bot/dynamic_market_data_adapter.py
alpaca_bot/dynamic_cohort_capture.py
alpaca_bot/dynamic_watchlist.py
alpaca_bot/dynamic_watchlist_runtime.py
alpaca_bot/dynamic_watchlist_shadow.py
alpaca_bot/dynamic_provider_scanner.py
tools/check_lock_consistency.py
tools/offline_test_runner.py
tools/repository_preflight.py
```

After (the first nine entries above are retained):

```text
alpaca_bot/production_session_engine.py
alpaca_bot/autonomy.py
alpaca_bot/autonomy_service.py
alpaca_bot/evaluation_bundle.py
alpaca_bot/path_identity.py
alpaca_bot/status_monitor.py
```

The CI-only pinned `production_session_engine.py` direct Pyright check was clean, so it was
added without touching the pinned file. The five net-new ratchet modules were directly clean.
Direct checks that failed were deliberately not added: `adaptive_governance.py`,
`autonomous_canary.py`, `autonomous_session.py`, `broker.py`, `cli.py`, `config.py`,
`dashboard.py`, `data.py`, `execution.py`, `historical_capture.py`, `live_dashboard.py`,
`live_shadow.py`, `model_registry.py`, `paper_execution_validation.py`, `paper_streams.py`,
`replay.py`, `research.py`, `safety.py`, `sentiment.py`, `session_market_stream.py`,
`shadow_evidence.py`, `storage.py`, and `strategy_edge.py`.

## Ruff decisions

| Family | Decision | Evidence |
| --- | --- | --- |
| `PLE` | enabled | direct check clean |
| `ISC` | not enabled | two violations were mechanically fixed, but the family was not retained beyond the requested bounded configuration |
| `B` | dropped | substantially more than ten violations across safety-sensitive/frozen scope |
| `UP` | dropped | 258 violations, far beyond the bounded safe-fix budget |

## Verification

Commands below used `.venv\Scripts\python.exe` and no network.

```text
python -m unittest tests.test_coverage_gate tests.test_lock_consistency tests.test_repository_preflight -v
Ran 17 tests in 0.359s
OK

python -m ruff check alpaca_bot tests tools
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations

python tools/check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT

sh .githooks/pre-commit (exercised by the commit)
PASSED
PASSED
All checks passed!
0 errors, 0 warnings, 0 informations
```

The remaining universal commands were not re-run in this partial lane checkpoint; the starting
baseline recorded them green before Phase 1. The pinned-file diff gate remained empty for this
phase because no `alpaca_bot/` source file was modified.

## Deviation and findings

`tools/coverage_gate.py --update-baseline` ran the full offline suite under coverage but did not
produce `artifacts/coverage_baseline.json`; its initial diagnostic output was not retained.
Per operator direction, the long command was not retried. Therefore the baseline file, the
baseline comparison pass, and the Phase 1 coverage-gate completion condition remain incomplete.

Wheel hashes remain deferred because regenerating them requires network access. The `B` and `UP`
families remain deferred for the bounded reasons above.

## Operator / integration follow-up

Run `python tools\coverage_gate.py --update-baseline` with captured stdout/stderr, inspect any
failure, commit the resulting `artifacts/coverage_baseline.json`, then run
`python tools\coverage_gate.py` against that committed baseline. The integrated owner should
also run the full universal suite after Phase 2 merges.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
