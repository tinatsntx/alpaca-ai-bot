# Phase 11 report — r22 learning-cohort minimum

Status: COMPLETE

The operator-chosen 3-of-4 research capture cohort is sealed as r22.
`FIXED_RESEARCH_UNIVERSE` and `MAX_TOTAL_IMPUTED_BARS` are unchanged. r17's
artifact is byte-identical on disk. The chain probe
`load_frozen_strategy_manifest_binding(repository_root=Path('.'))` does not
raise.

## Task 1 — admit a 3-of-4 session block

- Added `MINIMUM_RESEARCH_COHORT_SYMBOLS = 3` beside `FIXED_RESEARCH_UNIVERSE`.
- `complete_session_fixture_inventory` now admits a duplicate-free session
  block drawn from the fixed universe once at least three cohort symbols are
  present. A two-symbol block and any outsider symbol are still rejected.
- `_acquire_latest_prior_session` treats a session as complete when
  `len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols) >= 3`.
- Capture evidence now records `cohort_minimum_symbols` and
  `captured_symbol_count` next to `missing_symbols` / `target_complete`.
- Paths: `alpaca_bot/automated_research.py`, `tests/test_automated_research.py`.

## Task 2 — author r22 without rewriting r17

- Preferred option (A): new head
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json`.
- r22 companion `alpaca_bot/automated_research.py` has `prior_*` equal to r17's
  effective row (`129709` /
  `8485e2487b7ad33d64caf943835bc2b2c90d354017521bc64213371dda973167`) and
  binds the post-fix bytes (`130615` /
  `6016fc44ccf7315f1781ba7b4a4597676239cc9ceb9a1dfbcfd668549d54bf7b`).
- r22 replacement rebinds `alpaca_bot/autonomy_runtime.py` from the frozen r21
  effective row. r21 artifact bytes are pinned and were not rewritten.
- r19/r20 now thread unmatched successor companions, so the r22 research row
  reaches r17 instead of being dropped at the empty per-revision
  `observed_companions` maps. r17's existing successor-companion check then
  applies the new effective bytes.
- Current r21 head loader is now `_load_r21_source_binding_amendment` and
  accepts successor replacements, companions, new-source rows, and
  verification companions. `_load_source_binding_amendment` is the r22 head.
- New builder: `tools/build_runtime_source_successor_r22.py`.
- Allowlisted the r22 artifact in `tools/repository_preflight.py` the same way
  r21 is allowlisted, so `git add -f` is not rejected as a tracked private path.
- Paths: `alpaca_bot/autonomy_runtime.py`,
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json`,
  `tools/build_runtime_source_successor_r22.py`,
  `tools/repository_preflight.py`,
  `tests/test_build_runtime_source_successor_r22.py`,
  `tests/test_autonomy_runtime.py`,
  `tests/test_repository_preflight.py`.

## Verification

Redirected full discovery and recorded the real exit code. Piping to `tail`
was not used.

```text
# AAB4_CI_OFFLINE=true python -m unittest discover -s tests -v
# UNITTEST_EXIT=0
Ran 1856 tests in 573.597s
OK
```

```text
# python -m unittest test_connection.py test_x_sentiment.py -v
Ran 2 tests in 0.000s
OK
CONNECTION_EXIT=0
```

```text
# python -m alpaca_bot.static_guard
STATIC_GUARD_PASSED
STATIC_GUARD_EXIT=0
```

```text
# python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
"determinism_verified": true
"network_calls": 0
"status": "PASSED"
REPLAY_EXIT=0
```

```text
# python -m compileall -q alpaca_bot tests
COMPILEALL_EXIT=0
# python -m pip check
No broken requirements found.
PIP_CHECK_EXIT=0
```

```text
# python -m ruff check alpaca_bot tests tools
All checks passed!
RUFF_EXIT=0
```

```text
# python -m pyright
0 errors, 0 warnings, 0 informations
PYRIGHT_EXIT=0
```

```text
# python tools\repository_preflight.py --root . --json
"status": "PASSED"
PREFLIGHT_EXIT=0
# python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
LOCK_EXIT=0
```

```text
# python tools\verify_release.py
[1/13] PASSED unittest-discover (565.2s)
[2/13] PASSED unittest-connection-sentiment (0.1s)
[3/13] PASSED static-guard (1.3s)
[4/13] PASSED replay-determinism (0.4s)
[5/13] PASSED compileall (0.1s)
[6/13] PASSED pip-check (0.4s)
[7/13] PASSED repository-preflight (15.3s)
[8/13] PASSED lock-consistency (0.1s)
[9/13] PASSED ruff (0.1s)
[10/13] PASSED pyright (4.2s)
[11/13] PASSED offline-test-runner (523.5s)
[12/13] PASSED coverage-gate (1010.0s)
[13/13] PASSED git-diff-check (0.0s)
VERIFY_RELEASE_PASSED checks=13/13
VERIFY_RELEASE_EXIT=0
```

```text
# load_frozen_strategy_manifest_binding(repository_root=Path('.'))
CHAIN_PROBE_PASSED
```

r17 artifact sha256 remains
`79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a`.

## Deviations

- Companion threading in r19/r20 was required so option (A) could reach r17
  without rewriting r17–r20 artifacts. Historical revision files were not
  edited.
- Brain failure-ledger seeds are hash-pinned at eight lessons. A new DIA
  lesson was not injected into sealed `brain.py`; it is an operator
  follow-up for the next authorized brain successor.
- The next live nightly has not yet run. This report does not claim the
  evolution library is populated.

## Findings

- Catchup still requires a four-symbol newest session before it will fill a
  one-hole older date. That is unchanged and correct: 3-of-4 unblocks the
  library, it does not invent DIA bars.
- `tools/build_runtime_source_successor.py` remains the r21 builder with
  stale `PAPER_R1_*` pins relative to the 7,680-byte authority artifact. It
  was not reused.

## Operator follow-ups

- Confirm the next `runtime/autonomy/logs/nightly-*.log` no longer reports
  `FOUR_SYMBOL_CAPTURE_INCOMPLETE`, and that `runtime/evolution/latest.json`
  shows a non-zero `library_fixture_count` with a status other than
  `SKIPPED_SAFE`.
- Record the DIA IEX-sparsity lesson in the brain failure ledger on the next
  authorized brain successor: one sparse cohort symbol stranded the entire
  learning loop while the other three symbols captured cleanly.
- Force-add is required for the new r22 artifact (`artifacts/**` is
  gitignored).

## Closing attestation

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned
and frozen files are untouched.
