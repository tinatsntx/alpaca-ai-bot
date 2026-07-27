# Phase 3 report

Status: PARTIAL

## Task-by-task

1. Fail-closed ladder assembler: implemented
   `alpaca_bot/ladder_evidence.py`. It strictly verifies content-addressed
   `autonomous_paper_session_evidence_v1` bytes, derives paper counts only from
   terminal artifacts, names every unavailable field, and seals a
   non-promotion-capable `LadderEvidence`.
2. CLI: added `ladder-evaluate --evidence-root <path>
   [--receipts-root <path>] [--evaluated-at <UTC>] [--dry-run]` in
   `alpaca_bot/cli.py`. The injected UTC clock is part of the deterministic
   input. Non-dry runs publish immutable content-addressed receipt envelopes.
3. Nightly report-only hook: added to
   `alpaca_bot/automated_research.py` after verified nightly work and on the
   `FOUR_SYMBOL_CAPTURE_INCOMPLETE` early-stop path. Hook failure is swallowed
   locally and cannot replace a nightly verdict or reason code.
4. Machine-evidence authority: implemented
   `ContentAddressedMachineEvidenceAuthority` in
   `alpaca_bot/adaptive_governance.py`. It requires an exact content-addressed
   acknowledgment, reopens and hashes all source/gate artifacts, rejects
   missing, ambiguous, duplicate, stale, or altered evidence, and emits a real
   machine attestation. Its phase-3 advancement flag is fixed false, producing
   `AUTOMATIC_ADVANCEMENT_HELD_SHADOW_ONLY`.
5. Fixtures and tests: added four labeled synthetic trees under
   `tests/fixtures/ladder_evidence/` and
   `tests/test_ladder_evidence.py`. Coverage includes exact counts, missing
   artifacts, tampering, empty input, deterministic hashes, chained receipts,
   prior-receipt tampering, CLI dry-run, nightly verdict isolation, default
   unconfigured governance, configured verification with advancement held, and
   tampered-governance evidence.
6. Documentation: added `docs/LADDER_EVIDENCE_WIRING.md` with the field mapping,
   insufficiency contract, receipt schema, deterministic clock procedure,
   operator commands, acknowledgment contract, and synthetic-evidence warning.

Files added:

- `alpaca_bot/ladder_evidence.py`
- `docs/LADDER_EVIDENCE_WIRING.md`
- `tests/test_ladder_evidence.py`
- `tests/fixtures/ladder_evidence/complete_clean/*`
- `tests/fixtures/ladder_evidence/missing_artifact/*`
- `tests/fixtures/ladder_evidence/tampered_sha256/*`
- `tests/fixtures/ladder_evidence/empty/*`
- `docs/codex/reports/PHASE_3_REPORT.md`

Files modified:

- `alpaca_bot/adaptive_governance.py`
- `alpaca_bot/automated_research.py`
- `alpaca_bot/cli.py`

## Verification

### Focused phase tests

Command:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_ladder_evidence -v
```

Tail:

```text
test_tampered_lineage_is_rejected ... ok
test_unconfigured_remains_shadow_only_with_exact_failure ... ok
test_valid_configured_evidence_is_verified_but_advancement_is_held ... ok

----------------------------------------------------------------------
Ran 9 tests in 0.405s

OK
```

Affected nightly/CLI regressions:

```text
test_nightly_captures_all_four_symbols_and_records_failure ... ok
test_nightly_verifies_an_empty_no_candidate_dataset ... ok
test_nightly_and_weekly_jobs_are_idempotent_no_mutation ... ok

----------------------------------------------------------------------
Ran 3 tests in 1.897s

OK
```

Legacy root tests:

```text
test_legacy_account_helper_is_disabled ... ok
test_returns_shadow_unavailable_without_network ... ok

----------------------------------------------------------------------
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

Compile, dependency, and lock checks:

```text
python -m compileall -q alpaca_bot tests
(no output; exit 0)
python -m pip check
No broken requirements found.
python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

Repository preflight tail:

```text
"findings": [],
"offline": true,
"secret_values_included": false,
"status": "PASSED"
```

Ruff and configured Pyright:

```text
All checks passed!
0 errors, 0 warnings, 0 informations
```

Phase CLI gate:

```text
"runtime_activation_authorized": false,
"runtime_posture": "NO_TRADE",
"to_stage": "NO_TRADE"
}
}
exit_code=0
```

Pinned-file diff gate: no output.

`tools/coverage_gate.py`: skipped because it is absent in this lane, as allowed
by the master brief.

The full discovered suite and `tools/offline_test_runner.py` are not claimed in
this lane report. A combined multi-module discovery attempt exceeded the
bounded command window without returning a test failure. The orchestrator is
running the final integrated universal gates.

## Deviations

- The orchestrator-created lane branch is `codex/10x-improvement`, not local
  `main`. No branch was created or switched because the master brief also
  forbids branch switching.
- The exact replay gate briefly wrote its normal ignored
  `runtime/replay/latest.json`; that generated file and the resulting empty
  directories were removed immediately. No runtime state remains in this
  clone.
- Real production composition of the machine-evidence authority remains
  blocked by the pinned-file rule. The smallest required wiring is an explicit
  acknowledged `evidence_authority=` injection at
  `alpaca_bot/autonomy_runtime.py:2125-2128`. That file was not edited.

## Findings

- Current durable session artifacts can prove exact paper terminal counts but
  cannot prove historical, shadow, operational-health, daily-loss,
  stage-activation, count-lineage, or reconciliation fields. The correct first
  result is therefore `INSUFFICIENT_EVIDENCE` / `NO_TRADE`.
- A synthetic clean session tree proves mechanics only. It cannot make a ladder
  gate pass and does not establish strategy edge or paper readiness.
- The existing frozen runtime already accepts an injected adaptive-governance
  object, but its default construction point intentionally supplies no
  machine-evidence authority.

## Operator follow-ups

First real dry run after merge:

```powershell
$evaluationUtc = "YYYY-MM-DDTHH:MM:SSZ"
.\.venv\Scripts\python.exe -m alpaca_bot.cli ladder-evaluate `
  --evidence-root C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\session_evidence `
  --receipts-root C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\ladder_receipts `
  --evaluated-at $evaluationUtc `
  --dry-run
```

After review, repeat the exact command and timestamp without `--dry-run` to
append the identical evaluation receipt.

The operator must decide whether to authorize a source-binding amendment for
the single pinned runtime injection described above. No acknowledgment or
runtime configuration was fabricated here.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
