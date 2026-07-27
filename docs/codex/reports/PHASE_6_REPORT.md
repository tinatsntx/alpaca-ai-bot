# Phase 6 report — Ops, observability, and program closeout

Status: COMPLETE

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

Those failures were the pre-amendment checkpoint. The human-authorized source-binding mini-phase
subsequently added three additive successors and the minimum Strategy V1/V9 loader support:

- `strategy_v1_runtime_v9_source_amendment_20260727_r4.json`;
- `basic_iex_cohort_cutoff_capture_v1_source_amendment_20260727_r2-1efb8db7...json`; and
- `autonomy_ladder_v1_source_amendment-1d153149...json`.

No predecessor artifact was rewritten. Combined binding tests passed 126 tests. Final discovery
passed 1,158 tests with 7 skips; the independent offline runner passed 1,160 tests with 7 skips.
The coverage baseline and comparison gate passed at 80.37% overall.

## Deviations and findings

The Phase 6 required edits were content-hash-bound by pre-existing immutable manifests. The
operator authorized the exact amendment mini-phase, and the successor artifacts now verify the
final bytes without rewriting their predecessors. The retained percentage-risk audit remains an
honest historical snapshot and does not claim to attest current `adaptive_governance.py` bytes.

## Operator follow-ups

1. After merge in the live tree, perform the first reviewed `ladder-evaluate` dry run, publish a
   soak report and clock-skew status from retained real evidence, run the runtime path audit in
   report-only mode, and replace `KNOWN_LIMITATIONS.md` placeholders only with real artifact
   pointers.

No gate, cost, test, or limit was weakened. No edge claim is made. Frozen strategy, ladder,
market-data, and session-engine sources are untouched; the only pinned-source change is the
explicitly authorized amendment loader.
