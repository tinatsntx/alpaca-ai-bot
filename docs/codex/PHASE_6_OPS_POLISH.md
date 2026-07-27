# PHASE 6 — Ops, observability, and program closeout

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout.

## Objective

Surface everything the program built to the operator (status monitor, dashboard, runbook),
finish the documentation sweep, formalize the external-agent handoff pattern, and write the
program summary.

## Context

- `alpaca_bot/status_monitor.py` (unpinned): `project_compact_status()` at `:185`,
  `CompactStatus` at `:137`, hard-fail list at `:226-245`. The compact window shows
  Activity/Market data/Trade status/Last reconciliation/Last verified rows.
- `alpaca_bot/dashboard.py` + `live_dashboard.py` (unpinned): loopback-only read-only HTML/JSON,
  `build_operator_view` at `dashboard.py:1108`, redaction at `:55`.
- New artifacts from earlier phases: ladder evaluation receipts (Phase 3), coverage baseline
  (Phase 1), clock-skew status JSON, soak reports, path-audit reports (Phase 4), V2 research
  ledger entries (Phase 5).
- `docs/OPERATIONS_RUNBOOK.md` — 10 numbered operational sections; `docs/CURRENT_ARCHITECTURE.md`
  — per-module authority table; `AGENTS.md` — the agent contract (you may APPEND a new section;
  never alter existing rules).

## Tasks (in order)

1. **Status monitor surfacing** (fail-closed rendering rules: absent artifact → explicit
   `UNKNOWN`/`NOT_RUN`, never green, never hidden):
   - Latest ladder-evaluation receipt: decision (HELD/INSUFFICIENT_EVIDENCE/...), age, and
     receipt hash prefix in the detailed view.
   - Clock-skew status: last observation age + breach count, `UNKNOWN` when absent.
   - Soak-evidence freshness: date of last soak report, `NOT_RUN` when absent.
   - None of these may alter the GREEN/AMBER/RED lamp semantics or the hard-fail list — they are
     informational rows in the detail view only.
2. **Dashboard section**: an "Advancement evidence" section in the operator view rendering the
   same three artifact families (with redaction rules matching `dashboard.py:55`). Explicit
   empty-state text: "No ladder evaluation has been recorded."
3. **Runbook updates** (`docs/OPERATIONS_RUNBOOK.md`, append new numbered sections; do not
   renumber or edit existing ones): operator procedures for `ladder-evaluate` (first real run +
   routine), `tools/soak_report.py`, `tools/runtime_path_audit.py` (including the backup
   acknowledgment), `tools/coverage_gate.py --update-baseline` discipline, and the fixture
   manifest workflow (`tools/build_fixture_manifest.py` + `--fixture-manifest`).
4. **Doc sweep**: `docs/CURRENT_ARCHITECTURE.md` — add the new modules to the authority table
   (all `NO order authority`); `docs/KNOWN_LIMITATIONS.md` — verify the Phase 4 pointer
   sentences are present and accurate; `README.md` — add the new offline commands to the command
   cookbook sections with the standard safety-caveat style.
5. **External-agent handoff pattern**: append a short section to `AGENTS.md` ("External agent
   task handoff") documenting the `docs/codex/` pattern: master brief + phase files + reports,
   the clone-not-live-tree rule, the BLOCKED protocol, and that phase reports are the required
   return format. Keep it under ~15 lines; alter nothing above it.
6. **`docs/codex/reports/PROGRAM_SUMMARY.md`**: for each phase 1-6 — status, key deliverables
   (paths), gate results one-line summary, findings, and the consolidated operator follow-up
   list (the post-merge run sequence: merge window, live-tree checks, first `ladder-evaluate`,
   `soak_report`, `runtime_path_audit`, KNOWN_LIMITATIONS updates with real artifact pointers).

## Phase do-not-touch additions

- Lamp semantics, hard-fail list, and reconciliation rendering in `status_monitor.py`.
- Existing AGENTS.md rules and runbook sections (append-only).
- No new network surface on the dashboard (loopback-only stays).

## Verification gates

All universal gates + coverage gate. Status-monitor and dashboard tests extended for every new
field including the UNKNOWN/NOT_RUN empty states.

## Definition of done

Operator can see advancement evidence (or its honest absence) in the monitor and dashboard;
runbook covers every new tool; docs coherent; handoff pattern recorded; program summary written.

## Report

`docs/codex/reports/PHASE_6_REPORT.md` per MASTER_BRIEF §8, plus the PROGRAM_SUMMARY.md.
