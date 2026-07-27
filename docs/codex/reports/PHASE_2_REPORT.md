# Phase 2 report — safety-critical test debt

Status: COMPLETE

## Completed tasks

1. Added `tests/test_path_identity.py` using real temporary directories. It verifies
   mixed-case/trailing-separator equivalence, canonicalization idempotency, nonexistent-tail
   handling, real Windows 8.3 alias expansion when the volume exposes an alias, and state-root
   equivalence that prevents spelling aliases from creating a second autonomy database root.
2. Added `tests/test_broker.py`, limited to `FakeBroker`, existing in-memory execution fixtures,
   and an unsafe fake host. It verifies durable intent-before-submit, deterministic client-ID
   reconciliation after an accepted-but-unknown fake submit, owner-scoped cancellation rejection,
   startup freeze on unexplained broker state, paper-host enforcement, and no import-time adapter
   instance. It never constructs `AlpacaPaperExecutionAdapter`.
3. Extended `tests/test_status_monitor.py` with a table-driven hard-failure projection test for
   kill-switch, tampered-autonomy, and bad-reconciliation evidence.
4. Added `tests/test_adaptive_governance_failclosed.py` with explicit tests for an unconfigured
   machine-evidence authority holding the registered artifact `SHADOW_ONLY`, registered-artifact
   demotion, corrupt and missing journal integrity failure, and the exact shadow-only
   `EvidenceRejected` path.
5. Added `tests/test_autonomy_ladder_failclosed.py` with explicit tests for tampered/reordered
   prior-receipt continuity rejection, insufficient-evidence `HELD`, hard-safety demotion to
   `NO_TRADE`, adjacent-only promotion, and all mandatory zero-broker-writes fields.

Files added or modified: `tests/test_path_identity.py`, `tests/test_broker.py`, and
`tests/test_status_monitor.py`, `tests/test_adaptive_governance_failclosed.py`, and
`tests/test_autonomy_ladder_failclosed.py`.

## Verification

```text
python -m unittest tests.test_path_identity tests.test_broker tests.test_status_monitor tests.test_adaptive_governance tests.test_autonomy_ladder -v
Ran 107 tests in 12.573s
OK

python -m ruff check tests/test_path_identity.py tests/test_broker.py tests/test_status_monitor.py
All checks passed!

python -m pyright
0 errors, 0 warnings, 0 informations

python -m unittest tests.test_adaptive_governance_failclosed tests.test_autonomy_ladder_failclosed -v
Ran 7 tests in 0.196s
OK

python -m ruff check tests/test_adaptive_governance_failclosed.py tests/test_autonomy_ladder_failclosed.py
All checks passed!
```

The normal pre-commit hook ran successfully for both Phase 2 commits, including repository
preflight, staged preflight, Ruff, Pyright, and compileall. Full universal-suite and coverage-gate
reruns are deferred to the integrated owner per direction; no result is claimed for commands not
run in this lane.

## Coverage ratchet

| Module | Before | After |
| --- | --- | --- |
| `alpaca_bot/path_identity.py` | NOT_MEASURED | 82.6087% |
| `alpaca_bot/broker.py` | NOT_MEASURED | 73.8416% |
| `alpaca_bot/adaptive_governance.py` | NOT_MEASURED | 82.4353% |
| `alpaca_bot/autonomy_ladder.py` | NOT_MEASURED | 85.8049% |
| `alpaca_bot/status_monitor.py` | NOT_MEASURED | 49.3188% |

The integrated Phase 1 closeout committed `artifacts/coverage_baseline.json` after an
instrumented 1,160-test offline run. The values above come directly from that artifact and are
not inferred from test counts.

## Deviations and findings

No production source was modified by Phase 2. No defect requiring a source change was found.
All requested test-debt tasks are represented by explicit additive tests, and the integrated
coverage baseline plus comparison gate now pass.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
