# PHASE 2 — Test debt on safety-critical modules

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout.

## Objective

Close the worst test-coverage gaps on safety-critical modules. This phase adds test files and
fixtures almost exclusively — production-source diffs should be near zero.

## Context

- Test conventions: pure `unittest.TestCase` (NO pytest), `tempfile.TemporaryDirectory()` in
  `setUp` + `self.addCleanup(...)`, injected clocks/RNGs, synthetic in-test data. Follow the
  style of `tests/test_core_execution_reconciliation.py` and `tests/test_autonomy_runtime.py`.
- `alpaca_bot/path_identity.py` (~120 lines) — **zero tests import it.** It normalizes Windows
  path spelling (8.3 short-name aliases). Known live symptoms of path-alias bugs: a nested
  `runtime/autonomy/autonomy/` directory and a duplicate `core.db` alongside `core.sqlite3`
  exist in the live runtime tree.
- `alpaca_bot/broker.py` (~1,392 lines) — no dedicated test file; exercised only indirectly.
  Contains `AlpacaPaperExecutionAdapter` (literal `paper=True`), `EndpointGuardedBroker`,
  `FakeBroker`, `create_armed_paper_broker`.
- Thinly covered (one test file each): `alpaca_bot/adaptive_governance.py` (1,834 lines),
  `alpaca_bot/autonomy_ladder.py` (4,215 lines — FROZEN, tests only, zero source edits),
  `alpaca_bot/status_monitor.py`.
- Phase 1 installed `tools/coverage_gate.py` + `artifacts/coverage_baseline.json`.

## Tasks (in order)

1. **`tests/test_path_identity.py`** (new). Cover: canonical spelling of mixed-case paths;
   8.3 short-name alias detection/resolution; trailing-separator and case-only differences;
   idempotency (canonicalizing twice = once); behavior on nonexistent paths; and regression
   cases modeled on the live symptoms — two spellings of the same state root must resolve
   identically so a state directory is never created twice (`autonomy/autonomy/`, `core.db` vs
   `core.sqlite3`). Use real temp directories, never the live tree.
2. **`tests/test_broker.py`** (new). Via `FakeBroker`/fake transports ONLY (AGENTS rule 2 — never
   construct the real order-capable HTTP transport): intent persisted + deterministic client
   order ID before any submit; post-submit timeout → `submit_unknown` and reconcile-by-client-ID
   before retry; endpoint guard rejects any non-paper host; owner-scoped cancel refuses unowned
   quantities; freeze on unexplained broker state; no broker client construction at import time
   (import the module, assert no network object exists).
3. **`adaptive_governance.py` fail-closed top-ups** (extend its existing test file or add
   `tests/test_adaptive_governance_failclosed.py`): promotion attempt with
   `machine_evidence_authority=NOT_CONFIGURED_FAIL_CLOSED` is rejected; `automatic_advancement`
   stays `HELD_SHADOW_ONLY`; demotion still works for registered artifacts; corrupted/missing
   journal entries → integrity failure, never silent success; `EvidenceRejected("adaptive
   artifact remains SHADOW_ONLY")` path.
4. **`autonomy_ladder.py` evaluator top-ups** (tests only — the module is frozen): receipt-chain
   continuity rejects a tampered/reordered prior receipt; insufficient evidence → HELD, never
   PROMOTED; a hard-safety violation demotes to `NO_TRADE`; promotion is at most one adjacent
   stage; the mandatory zero-broker-writes fields are enforced.
5. **`status_monitor.py` top-ups**: the RED "STOPPED SAFELY" projection when no worker is active;
   GREEN `SESSION_WORKER_HEALTHY`/`RUNNING_AWAITING_CANDIDATE` projections; hard-fail statuses
   (kill switch, tampered status, bad reconciliation) can never render GREEN.
6. **Ratchet coverage**: `python tools/coverage_gate.py --update-baseline`; commit the improved
   `artifacts/coverage_baseline.json`. Record before/after per-module numbers for the five
   modules above in the report.

## Bug-handling rule

If a new test exposes a real defect: for governance/authority/risk/ladder code, do NOT change the
source — mark the test with a clear `# FINDING:` comment, keep it passing against current
behavior (assert the current behavior with the finding documented), and record it under
"Findings" in the report for the operator. Only trivial, non-governance defects (e.g. a pure
string/format bug) may be fixed, each in its own commit with a regression test.

## Phase do-not-touch additions

- Zero edits to `alpaca_bot/` source files except under the bug-handling rule above.
- Do not modify existing test assertions — only add.

## Verification gates

All universal gates (MASTER_BRIEF §5) + `python tools\coverage_gate.py` green against the
ratcheted baseline. `git diff --name-only main...HEAD` for this phase's commits must be confined
to `tests/`, `artifacts/coverage_baseline.json`, and `docs/codex/reports/`.

## Definition of done

Five modules measurably better covered (numbers in report); new test files follow repo
conventions; baseline ratcheted; zero (or documented-trivial-only) source changes.

## Out of scope

Refactoring source to be "more testable"; splitting modules; performance work; anything in
Phases 3-6.

## Report

`docs/codex/reports/PHASE_2_REPORT.md` per MASTER_BRIEF §8, with the before/after coverage table
and any Findings.
