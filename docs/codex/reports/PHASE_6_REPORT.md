# Phase 6 report — Ops, observability, and program closeout

Status: PARTIAL

## Task-by-task

1. Added `alpaca_bot/advancement_evidence.py`, a read-only local projection for the latest
   verified ladder receipt (decision, age, hash prefix), clock-skew observation age and
   last-ten breach count, and verified soak-report date. Missing evidence stays
   `UNKNOWN`/`NOT_RUN`; invalid receipts/reports stay `UNKNOWN`.
2. Wired that projection through `alpaca_bot/live_dashboard.py`, so the status monitor's linked
   detailed loopback view and the live dashboard refresh it with local runtime artifacts.
   `CompactStatus`, lamp semantics, the hard-fail list, and reconciliation rendering were not
   changed.
3. Added the dashboard `Advancement evidence` panel and its exact empty state, “No ladder
   evaluation has been recorded.” Redaction remains the existing dashboard recursive redaction.
4. Appended runbook sections 11-14 for ladder receipts, soak/clock/path evidence, coverage
   baseline discipline, and fixture manifests. Updated the architecture authority table and
   README cookbook. Verified the Phase 4 pointers in `docs/KNOWN_LIMITATIONS.md:46-47` remain
   accurate and did not edit that file.
5. Appended the external-agent handoff section to `AGENTS.md`; no prior contract text changed.
6. Added `tests/test_advancement_evidence.py` for read-only verified projections, explicit empty
   states, invalid soak rejection, dashboard rendering, and status-monitor detailed output.

Files added or modified: `AGENTS.md`, `README.md`, `alpaca_bot/advancement_evidence.py`,
`alpaca_bot/dashboard.py`, `alpaca_bot/live_dashboard.py`, `docs/CURRENT_ARCHITECTURE.md`,
`docs/OPERATIONS_RUNBOOK.md`, and `tests/test_advancement_evidence.py`.

## Verification

All commands used `.venv\Scripts\python.exe` offline.

Focused Phase 6/UI regression suite:

```text
Ran 49 tests in 3.741s

OK
```

Legacy roots:

```text
Ran 2 tests in 0.000s

OK
```

Static guard and deterministic replay:

```text
STATIC_GUARD_PASSED
"determinism_verified": true,
"network_calls": 0,
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03",
"status": "PASSED"
```

Compile, dependency, repository, lock, Ruff, and Pyright checks:

```text
No broken requirements found.
"findings": [],
"offline": true,
"status": "PASSED"
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
All checks passed!
0 errors, 0 warnings, 0 informations
```

Full discovery was run once and completed with the immutable-source binding failures below:

```text
FAIL: test_every_exact_binding_matches_current_bytes (path='AGENTS.md')
FAIL: test_every_bound_source_and_document_matches (path='alpaca_bot/dashboard.py')
FAIL: test_every_bound_source_and_document_matches (path='alpaca_bot/live_dashboard.py')
FAIL: test_additive_capture_manifest_is_content_addressed_and_bound (path='pyproject.toml')
FAIL: test_additive_capture_manifest_is_content_addressed_and_bound (path='requirements-ci.lock')
Ran 1145 tests in 483.937s
FAILED (failures=6, errors=11, skipped=7)
```

The full-suite error cluster also includes the cross-phase `alpaca_bot/cli.py` binding:

```text
ERROR: test_sealed_v1_and_v9_sources_still_match_their_manifests
TrustedRuntimeError: source-binding amendment effective file integrity did not verify
```

`tools/coverage_gate.py` exists but did not complete within the 120-second bounded command
window. Its required baseline `artifacts/coverage_baseline.json` is absent, as recorded by
Phase 1; no baseline was fabricated or updated.

Pinned-file diff gate: no output. The remaining universal offline runner was not repeated after
the full suite because it contains the same discovery/source-binding graph; its result is not
claimed.

## Deviations and findings

The Phase 6 required edits are individually content-hash-bound by pre-existing immutable
source-binding tests: `AGENTS.md` by `test_autonomy_ladder_manifest`, and
`alpaca_bot/dashboard.py` plus `alpaca_bot/live_dashboard.py` by
`test_dynamic_watchlist_manifest`. The full suite also found pre-existing binding mismatches for
`pyproject.toml` and `requirements-ci.lock`, plus the Phase 3/4 `alpaca_bot/cli.py` change in
the Strategy V1/V9 source-binding chain. Updating the corresponding `artifacts/` manifests or
source-binding amendments is forbidden by the master brief and was not attempted. The complete
cross-phase map is in `docs/codex/reports/SOURCE_BINDING_BLOCKER.md`.

## Operator follow-ups

1. Authorize the source-binding mini-phase described in
   `docs/codex/reports/SOURCE_BINDING_BLOCKER.md`, including the CLI chain, the three Phase 6
   files, and the Phase 1 configuration/lock bindings. Then rerun full discovery, the offline
   runner, and the coverage gate.
2. Complete the deferred Phase 1 coverage baseline with captured output; Phase 1 and Phase 2
   remain `PARTIAL` until that work is closed.
3. After merge in the live tree, perform the first reviewed `ladder-evaluate` dry run, publish a
   soak report and clock-skew status from retained real evidence, run the runtime path audit in
   report-only mode, and replace `KNOWN_LIMITATIONS.md` placeholders only with real artifact
   pointers.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
