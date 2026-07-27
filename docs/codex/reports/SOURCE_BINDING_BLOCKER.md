# Source-binding amendment resolution

Status: RESOLVED

## Result

The operator authorized the narrow source-binding mini-phase. Three additive successor
amendments now bind the final CLI/toolchain/dashboard/operating-contract bytes, and the minimum
`alpaca_bot/autonomy_runtime.py` loader change verifies the Strategy V1/V9 successor chain.
No existing manifest, baseline, amendment, or frozen policy was modified.

Resolution evidence:

```text
combined binding tests: Ran 126 tests in 8.899s, OK
full discovery: Ran 1158 tests in 449.902s, OK (skipped=7)
offline runner: Ran 1160 tests in 450.494s, OK (skipped=7)
coverage update: Ran 1160 tests in 1042.673s, OK (skipped=7)
coverage gate: Ran 1160 tests in 1295.929s, OK (skipped=7)
COV000 coverage gate passed: overall 80.37%
```

## Exact affected bindings

| Changed path | Existing binding | Observed effect |
| --- | --- | --- |
| `alpaca_bot/cli.py` | Strategy V1 source bindings and the V9 r2 source-binding amendment | `load_frozen_strategy_manifest_binding()` rejects the effective file hash. |
| `pyproject.toml` | Basic IEX cohort capture implementation bindings; historical paper baseline | Dynamic-watchlist manifest test rejects the current hash. |
| `requirements-ci.lock` | Basic IEX cohort capture implementation bindings | Dynamic-watchlist manifest test rejects the current hash. |
| `alpaca_bot/dashboard.py` | Dynamic-watchlist V10 and basic IEX cohort capture bindings | Dynamic-watchlist manifest test rejects the current hash. |
| `alpaca_bot/live_dashboard.py` | Dynamic-watchlist V10 and basic IEX cohort capture bindings | Dynamic-watchlist manifest test rejects the current hash. |
| `AGENTS.md` | Autonomy Ladder V1 immutable bindings; historical paper baseline | Autonomy-ladder manifest test rejects the current hash. |
| `alpaca_bot/adaptive_governance.py` | Percentage-risk audit evidence | The retained audit points at predecessor bytes; operator review must decide the successor evidence treatment. |
| `.gitignore` | Historical paper baseline | The retained historical baseline remains immutable and visibly differs from the current tree. |

The CLI binding is especially consequential: the frozen loader verifies the r2 effective
`alpaca_bot/cli.py` bytes before it reaches the later r3 amendment. A successor runtime
source-binding amendment therefore requires an operator-approved change to the pinned
`alpaca_bot/autonomy_runtime.py` loader. The master brief explicitly reserves that action for a
human-reviewed mini-phase.

## Reproduced gate output

Targeted immutable-binding suite:

```text
FAIL: test_additive_capture_manifest_is_content_addressed_and_bound
  (path='pyproject.toml')
FAIL: test_additive_capture_manifest_is_content_addressed_and_bound
  (path='requirements-ci.lock')
FAIL: test_every_bound_source_and_document_matches
  (path='alpaca_bot/dashboard.py')
FAIL: test_every_bound_source_and_document_matches
  (path='alpaca_bot/live_dashboard.py')
ERROR: test_sealed_v1_and_v9_sources_still_match_their_manifests
  TrustedRuntimeError: source-binding amendment effective file integrity did not verify
FAIL: test_every_exact_binding_matches_current_bytes
  (path='AGENTS.md')
Ran 22 tests in 0.100s
FAILED (failures=5, errors=1)
```

Full discovery:

```text
Ran 1145 tests in 483.937s
FAILED (failures=6, errors=11, skipped=7)
```

Independent gates on the integrated tree:

```text
STATIC_GUARD_PASSED
determinism_verified: true
network_calls: 0
compileall: passed
No broken requirements found.
repository preflight: PASSED
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
All checks passed!
0 errors, 0 warnings, 0 informations
legacy safety tests: Ran 2 tests, OK
pinned-file diff gate: no output
```

## Authorized resolution executed

1. Added content-addressed successors for the Strategy V1/V9 chain, the
   dynamic-watchlist/basic-IEX chain, and the Autonomy Ladder V1 document binding.
2. Applied only the minimal pinned loader change needed to recognize the new chained amendment.
   Strategy logic, ladder policy, risk thresholds, execution limits, and paper-only routing must
   remain byte-for-byte unchanged; verification confirms they do.
3. Retained the percentage-risk audit unchanged as a historical snapshot. Current-source
   attestation for `adaptive_governance.py` is explicitly not claimed.
4. Reran full discovery, the offline runner, coverage generation, and the coverage comparison
   gate on the final tree.

No gate, cost, test, or limit was weakened. No edge claim is made. The only pinned-source
change is the authorized amendment loader.
