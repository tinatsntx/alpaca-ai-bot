# Source-binding amendment blocker

Status: BLOCKED

## Result

The six-phase implementation is integrated in the isolated `main` clone, but it cannot be
published while the required discovery and offline gates are red. The failures are caused by
pre-existing immutable source bindings, not by a failing focused behavior test. No existing
manifest, baseline, amendment, frozen policy, or pinned runtime file was modified.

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

## Smallest operator-authorized unblock

1. Authorize a source-binding mini-phase that creates additive, content-addressed successor
   amendments for the Strategy V1/V9 chain, the dynamic-watchlist/basic-IEX chain, and the
   Autonomy Ladder V1 document binding.
2. Permit only the minimal pinned loader change needed to recognize the new chained amendment.
   Strategy logic, ladder policy, risk thresholds, execution limits, and paper-only routing must
   remain byte-for-byte unchanged.
3. Review whether the percentage-risk audit needs a successor attestation for
   `adaptive_governance.py`; do not rewrite the retained audit.
4. Rerun full discovery, the offline runner, and the coverage gate. Generate
   `artifacts/coverage_baseline.json` only from that green tree.
5. Publish directly to `origin/main` only after all required gates pass.

Without that explicit authority, the alternative is a reduced program that removes the
content-bound Phase 1, Phase 3/4 CLI, and Phase 6 presentation edits. That would not implement
the requested program.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
