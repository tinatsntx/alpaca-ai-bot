# Phase 4 report

Status: COMPLETE

## Task-by-task

1. Content-addressed fixture input manifest (#6): implemented
   `alpaca_bot/fixture_manifest.py` and `tools/build_fixture_manifest.py`.
   `fixture_input_manifest_v1` binds every exact path, size, and SHA-256.
   The complete manifest and all entries verify before any fixture is returned
   to a parser; one mismatch rejects the whole input. `research`,
   `build-meta-dataset`, `nightly`, and `weekly` accept mutually exclusive
   `--fixture` / `--fixture-manifest` transport. Existing bounded argv remains
   unchanged; automated transport publishes a content-addressed manifest when
   fixture count, full command count, or full command character bounds require
   it. Tests cross the prior 240-fixture limit and prove downstream dataset
   identity is unchanged.
2. Weekly evaluation-artifact cycle (#7): added
   `tests/test_weekly_artifact_cycle.py`. Exact fixture inputs publish an
   evaluation artifact, `load_latest_evaluation` independently reopens and
   verifies its bytes, and an identical rerun reuses the retained artifact
   while a patched recomputation path is forbidden. The test completed in
   125.715 seconds with `FAIL_TO_ADVANCE`; evaluation math and semantics were
   untouched.
3. Time-sync monitor (#1): added
   `alpaca_bot/clock_skew_monitor.py`. It reads captured JSON evidence only,
   computes maximum and p95 absolute skew plus last-ten breaches against the
   unchanged five-second bound, and publishes content-addressed status JSON.
   Absent, unreadable, malformed, or over-bound evidence remains explicit.
   `alpaca_bot/status_monitor.py` now includes the detail projection, with
   `UNKNOWN` rather than a healthy claim when evidence is unavailable.
4. Soak recorders (#3/#4): added `tools/soak_report.py`. It opens the scheduler
   database read-only/query-only, records worker lease starts/heartbeats/
   expiries, classifies watchdog stand-down and recovery decisions, verifies
   content-addressed terminal session receipts, and verifies hybrid-health
   observations, readiness/fallback windows, and any recorded reconnect repair
   counters. It always emits `EVIDENCE_PENDING_OPERATOR_RUN` and leaves both
   backlog items unsatisfied. Only the required pointer sentence was appended
   to items #3 and #4 in `docs/KNOWN_LIMITATIONS.md`.
5. Runtime path-alias audit: added `tools/runtime_path_audit.py`. Default mode
   is report-only and detects nested duplicate state directories, sibling
   `core.db` / `core.sqlite3` stores, and 8.3/canonical spelling divergence
   with exact paths and file/tree SHA-256s. Manual repair requires the literal
   backup acknowledgment, revalidates bytes immediately before action, moves
   rather than deletes, quarantines under a timestamped runtime subdirectory,
   and requires an exact `--keep` choice for differing copies.
6. Documentation: added `docs/BACKLOG_EVIDENCE_TOOLS.md` with the exact manifest
   schema, fail-closed behavior, safety boundaries, and operator commands.

Files added:

- `alpaca_bot/clock_skew_monitor.py`
- `alpaca_bot/fixture_manifest.py`
- `docs/BACKLOG_EVIDENCE_TOOLS.md`
- `tests/test_clock_skew_monitor.py`
- `tests/test_fixture_manifest.py`
- `tests/test_runtime_path_audit.py`
- `tests/test_soak_report.py`
- `tests/test_weekly_artifact_cycle.py`
- `tools/build_fixture_manifest.py`
- `tools/runtime_path_audit.py`
- `tools/soak_report.py`
- `docs/codex/reports/PHASE_4_REPORT.md`

Files modified:

- `alpaca_bot/automated_research.py`
- `alpaca_bot/cli.py`
- `alpaca_bot/status_monitor.py`
- `docs/KNOWN_LIMITATIONS.md`

## Verification

### Required Phase 4 tests

Command:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_fixture_manifest tests.test_weekly_artifact_cycle tests.test_soak_report tests.test_runtime_path_audit tests.test_clock_skew_monitor -v
```

Tail:

```text
test_statistics_use_fixed_bound_and_last_ten_observations ... ok
test_status_detail_surfaces_explicit_unknown ... ok
test_timestamp_pairs_can_prove_within_bound ... ok

----------------------------------------------------------------------
Ran 19 tests in 125.715s

OK
```

### Legacy roots

```text
test_legacy_account_helper_is_disabled ... ok
test_returns_shadow_unavailable_without_network ... ok

----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK
```

### Static guard and deterministic replay

```text
STATIC_GUARD_PASSED
"determinism_verified": true,
"network_calls": 0,
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03",
"status": "PASSED"
```

### Compile, dependency, and lock checks

```text
python -m compileall -q alpaca_bot tests
(no output; exit 0)
python -m pip check
No broken requirements found.
python tools\check_lock_consistency.py --root .
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### Ruff and configured Pyright

```text
All checks passed!
0 errors, 0 warnings, 0 informations
```

### Repository preflight

```text
"findings": [],
"offline": true,
"secret_values_included": false,
"status": "PASSED"
```

All new tool help commands completed successfully:

```powershell
.\.venv\Scripts\python.exe tools\build_fixture_manifest.py --help
.\.venv\Scripts\python.exe -m alpaca_bot.clock_skew_monitor --help
.\.venv\Scripts\python.exe tools\soak_report.py --help
.\.venv\Scripts\python.exe tools\runtime_path_audit.py --help
```

Pinned-file diff gate: no output.

`tools/coverage_gate.py`: skipped because it is absent in this lane, as allowed
by the master brief.

The full discovered suite and `tools/offline_test_runner.py` are not claimed
in this lane report. The orchestrator owns the final integrated universal
gates. All Phase 4 tests and directly affected regressions completed locally.

## Deviations

- The orchestrator-created lane branch is `codex/10x-improvement`, not local
  `main`. No branch was created or switched because branch switching is also
  forbidden.
- The deterministic replay gate wrote its normal ignored
  `runtime/replay/latest.json`; the generated file was removed immediately.
  No runtime evidence was created or used.
- The first bounded weekly-cycle attempt exceeded 120 seconds. No logic was
  changed. A longer isolated run completed in 126.224 seconds, and the final
  combined run completed the same test successfully.

## Findings

- `latest_health.json` is a point-in-time pointer. A copied runtime containing
  only that file yields one honest readiness/fallback observation, not a
  fabricated interval. Longer soak windows require retained health snapshots
  or other captured observations in the operator-supplied tree.
- Scheduler SQLite retains the current fenced lease and job journal, not a
  fabricated lease history. The recorder exposes exact available starts,
  heartbeat/renewal evidence, and expiry timestamps, with missing historical
  events left absent.
- A path repair against differing copies is intentionally impossible without
  an exact operator `--keep` selection. Alias-spelling findings themselves are
  report-only because two spellings can identify the same filesystem object.
- Synthetic fixtures prove transport, verification, and quarantine mechanics
  only. They do not prove provider runtime behavior, paper readiness, soak
  completion, strategy edge, or backlog satisfaction.

## Operator follow-ups

Run the following only after merge, from
`C:\Users\mstin\code\alpaca_ai_bot`, using the real runtime or a verified
manual copy as noted.

Build an exact manifest from the retained fixture directory:

```powershell
.\.venv\Scripts\python.exe tools\build_fixture_manifest.py `
  --fixture-root C:\Users\mstin\code\alpaca_ai_bot\runtime\research\fixtures `
  --output C:\Users\mstin\code\alpaca_ai_bot\runtime\research\fixture-input-manifests\operator.json
```

Publish clock-skew status from already-captured evidence:

```powershell
.\.venv\Scripts\python.exe -m alpaca_bot.clock_skew_monitor `
  --state-root C:\Users\mstin\code\alpaca_ai_bot\runtime `
  --output-root C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\clock-skew-status
```

Assemble the soak report without closing either backlog item:

```powershell
.\.venv\Scripts\python.exe tools\soak_report.py `
  --state-root C:\Users\mstin\code\alpaca_ai_bot\runtime `
  --output C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\soak-evidence.json
```

Run the path audit in report-only mode:

```powershell
.\.venv\Scripts\python.exe tools\runtime_path_audit.py `
  --state-root C:\Users\mstin\code\alpaca_ai_bot\runtime
```

Do not repair the active runtime in place. First make and verify a manual
backup/copy, stop all writers under the operator's existing procedure, then
run against that verified copy:

```powershell
.\.venv\Scripts\python.exe tools\runtime_path_audit.py `
  --state-root C:\path\to\verified-runtime-copy `
  --repair `
  --acknowledge-manual-backup-taken
```

For each differing pair, repeat `--keep` with the exact chosen reported path.
Review quarantine and the emitted report before any separate cleanup decision.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are untouched.
