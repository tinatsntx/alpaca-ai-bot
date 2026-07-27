# PHASE 4 — Known-limitations backlog burn-down

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout.

## Objective

Implement the tooling for the top items of the repo's own prioritized backlog
(`docs/KNOWN_LIMITATIONS.md:44-54`): items #1 (time-sync monitoring), #3/#4 (soak evidence),
#6 (content-addressed fixture manifest), #7 (weekly evaluation-artifact cycle), plus the
path-alias runtime audit. Real `runtime/` state is absent from this clone BY DESIGN — every
deliverable is therefore a fixture-tested tool the operator runs against real state post-merge.
Backlog items are NEVER marked satisfied here; only their tooling becomes available.

## Context

- **#6 fixture transport limit**: research/nightly commands accept fixtures as bounded argv
  lists — capped at 240 fixtures / 24,000 argv chars (`docs/KNOWN_LIMITATIONS.md:21`,
  `docs/WINDOWS_AUTONOMY.md:230`). The Windows transport will overflow as history accumulates.
  Fixture loading goes through `alpaca_bot/fixture_io.py` (strict bounded loader); the CLI
  wiring is in unpinned `alpaca_bot/cli.py`; capture inventory logic lives in unpinned
  `alpaca_bot/automated_research.py`.
- **#7 weekly evaluation artifact**: the Weekly lane must publish and independently re-verify
  its first runtime evaluation artifact and confirm same-input cache reuse. The machinery exists
  (`alpaca_bot/evaluation_bundle.py`, `alpaca_bot/evaluation_runner.py`, weekly path in
  `automated_research.py`) but has never completed the cycle on runtime inputs.
- **#1 time sync**: the provider clock-skew bound is 5s
  (`alpaca_bot/market_data_adapter.py:46`, `MAX_PROVIDER_CLOCK_SKEW` — pinned file, read-only).
  Skew observations already land in captured evidence; there is no monitoring that trends or
  alerts on them. `alpaca_bot/status_monitor.py` and `alpaca_bot/dashboard.py` are unpinned.
- **#3/#4 soak evidence**: the July-24→27 sessions produced real worker/watchdog/stream health
  artifacts in the live runtime (heartbeats, watchdog receipts, `latest_health.json`,
  session receipts), but nothing assembles them into reviewable soak evidence, so
  `docs/KNOWN_LIMITATIONS.md` items #3/#4 stay open despite the runtime having done the work.
- **Path-alias residue**: the live runtime tree contains a nested `runtime/autonomy/autonomy/`
  directory and `core.db` alongside `core.sqlite3` — artifacts of historical Windows path-alias
  bugs (`alpaca_bot/path_identity.py` addresses the cause; the residue remains).
- Tool conventions: see `tools/repository_preflight.py` (rule IDs, no secret values, `--json`),
  `tools/offline_test_runner.py`; each tool has a matching `tests/test_<tool>.py`.

## Tasks (in order)

1. **Content-addressed fixture input manifest (#6).**
   - Define a manifest JSON schema: `schema_version`, `manifest_sha256` (of canonical content),
     entries of `{path, sha256, size_bytes}`; document it in the module docstring and
     `docs/KNOWN_LIMITATIONS.md`-adjacent notes (do not edit the frozen policy docs).
   - New CLI option `--fixture-manifest <file>` wherever `--fixture`-list argv transport exists
     (nightly/research/build-meta-dataset paths in `cli.py`/`automated_research.py`). Loading
     verifies every entry's SHA-256 and size BEFORE any fixture is parsed; any mismatch rejects
     the whole manifest (fail-closed, no partial loads).
   - The argv path remains fully supported and byte-identical in behavior (the frozen replay
     check must pass unchanged). Manifest and argv are mutually exclusive per invocation.
   - New `tools/build_fixture_manifest.py` to generate a manifest from a directory of fixtures.
   - Tests: manifest of >240 entries loads correctly (prove the argv cap is transcended);
     tampered entry rejects; equivalence — same fixtures via argv and via manifest produce
     identical downstream dataset IDs.
2. **Weekly evaluation-artifact cycle proof (#7).** Fixture-driven end-to-end test (new
   `tests/test_weekly_artifact_cycle.py` or extension of the existing weekly tests): from exact
   frozen fixture inputs, the weekly path publishes an evaluation artifact → a second,
   independent verification pass re-verifies it from bytes → a re-run with identical inputs
   reuses the cache (no recompute; assert via the existing receipts/status fields). Fix nothing
   in evaluation logic; if the cycle cannot complete on fixtures, that is a Finding, not a patch.
3. **Time-sync monitor (#1).** New `alpaca_bot/clock_skew_monitor.py` (pure, offline): reads
   already-captured skew observations from evidence/state artifacts, computes trend statistics
   (max, p95, last-N breaches of the 5s bound), and emits a small content-addressed status JSON.
   Surface it in `status_monitor.py`'s detail output as an explicit field with `UNKNOWN` when no
   observations exist. Fail-closed: unreadable/absent inputs → `UNKNOWN`, never a green claim.
   The 5s bound itself is untouchable (pinned file).
4. **Soak evidence recorders (#3/#4).** New `tools/soak_report.py`: given `--state-root` (real
   runtime post-merge; fixtures in tests), assemble a structured soak-evidence JSON covering
   backlog items #3 and #4: worker lease starts/renewals/expiries, watchdog stand-down vs
   recovery decisions, session receipts and their terminal statuses, hybrid stream health
   (`latest_health.json` fields: stream readiness windows, REST-fallback intervals, reconnect
   repairs). Output includes explicit `EVIDENCE_PENDING_OPERATOR_RUN` provenance and never
   claims a backlog item satisfied. Update `docs/KNOWN_LIMITATIONS.md` items #3/#4 ONLY by
   appending a pointer sentence ("recorder available: tools/soak_report.py; evidence pending
   operator run") — do not reword or close any item.
5. **Runtime path-alias audit.** New `tools/runtime_path_audit.py`: given `--state-root`,
   detect (a) nested duplicate state directories (e.g. `autonomy/autonomy/`), (b) sibling
   duplicate stores (`core.db` vs `core.sqlite3`), (c) 8.3-alias spelling divergences via
   `alpaca_bot/path_identity.py`. Default is REPORT-ONLY with exact paths and content SHA-256s
   of both duplicates. `--repair` requires an additional literal acknowledgment flag
   `--acknowledge-manual-backup-taken`, moves (never deletes) the loser into a timestamped
   `quarantine/` subdirectory, and refuses to run if the two copies differ in content unless a
   `--keep <path>` choice is explicit. Never automatic, never invoked by any scheduled phase.
   Tests against synthetic temp-dir state trees for every branch.

## Phase do-not-touch additions

- Pinned files (`market_data_adapter.py` etc.) — the 5s bound and capture logic stay untouched.
- No edits to evaluation/dataset math; no reordering of nightly/weekly logic beyond adding the
  manifest option; frozen replay fixture and its behavior untouched.
- `docs/KNOWN_LIMITATIONS.md`: append-only pointer sentences as scoped in task 4.

## Verification gates

All universal gates + `python tools\coverage_gate.py`, plus each new tool's `--help` runs clean
and its test file passes individually:

```powershell
python -m unittest tests.test_fixture_manifest tests.test_weekly_artifact_cycle tests.test_soak_report tests.test_runtime_path_audit tests.test_clock_skew_monitor -v
```

(Adjust names to what you create; list them in the report.)

## Definition of done

Manifest transport implemented + equivalence-proven; weekly artifact cycle fixture-proven (or a
precise Finding); skew monitor surfacing UNKNOWN-honest status; soak recorder and path audit
tools tested; KNOWN_LIMITATIONS pointer sentences appended; operator follow-ups documented.

## Out of scope

Running anything against real runtime state; closing/marking backlog items; capture schema
changes; items #2, #5, #8-#11 of the backlog (operator-side or data-accumulation items).

## Report

`docs/codex/reports/PHASE_4_REPORT.md` per MASTER_BRIEF §8, with an explicit "operator run
sequence" for each tool (exact commands against the live state root).
