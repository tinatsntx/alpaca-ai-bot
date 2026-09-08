# Phase 13 — Stock-bot reliability and bounded scanner deployment

Owner authorized implementation on 2026-09-08. This work order records the
approved Phase 13 scope and supersedes historical work-order restrictions only
where the owner expressly authorized the changes and publication below.

## Workspace and authority

Work now continues in the isolated
`2026-09-08/alpaca-specialist-review/repository-phase13-r52` clone, based on
published R51 `9aa4ba2487cba7c44f4637f240eeda930ef70838`. The initial R49
implementation and unpublished candidate remain preserved in the sibling
`repository` clone. Canonical published R50/R51 artifacts take precedence;
Phase 13 retains the rejected local runtime R52/dynamic r12 and tested
R53/dynamic r13 and R54/dynamic r14 candidate artifacts and will add runtime R55
and dynamic-capture r15 without modifying predecessors. R53 cleared the numerical
coverage floors but failed historical/current source-verification tests. R54's
full unit run caught one malformed historical preflight assertion introduced
when r14 was added; R55 restores that assertion and adds the necessary successor
bindings. R55 must pass the complete corrected suite before publication. The report records
why the extra additive successors were needed. Publication and deployment are coordinated with the existing
R51 baseline release task to preserve its exact-SHA CI and rollout. The live Windows
checkout and all scheduled tasks, including BrainOperator and
MacroCalendarShadow, remain unchanged. Runtime GitHub authority remains NONE.
The owner requested multiple scoped agents with models appropriate to their
tasks. Integration and release remain controlled by the primary agent.

Retain every AGENTS.md paper-only, executor, ownership, immutable-evidence,
strategy, cost, risk, and fail-closed requirement. This release adds no options,
full-market scanning, individual-stock execution, subscription changes,
infrastructure upgrades, or scouting/protection/audit model requests.

## Authorized source work

1. Add meaningful statement-level tests for uncovered R48/R49 runtime and
   verification behavior. Preserve the committed coverage baseline: runtime
   module minimum 70.1248 percent and overall minimum 80.3685 percent.
2. Inspect sanitized watchdog receipts and the deployed relay/Site contract.
   Correct only defects reproduced offline. Preserve non-zero watchdog exits,
   authentication, sequence history, and fail-closed recovery.
3. Factor credential-independent cohort orchestration and add a fixed Render
   wrapper validating the existing host and rotating-secret projection contract.
   Pass only required credentials in memory. Preserve file-based symlink
   rejection and canonical `/var/lib/aab4/private` protections. No ambient
   fallback, generic endpoint, bypass flag, or credential serialization.
4. Add allowlisted capture-stage failure codes and versioned immutable attempt
   receipts. Distinguish unattempted, running, successful, empty, failed, reused
   failure, and verified non-session skip. Calendar failures remain failures;
   failed claimed dates cannot be silently retried. Prior artifacts remain exact.
5. Integrate the frozen IEX 30-stock collector into the existing Render
   PhaseArbiter and process supervision, using the direct backfill pattern.
   Schedule 08:00 Chicago with five minutes start grace, official-calendar
   validation, priority for trading/recovery, fresh reconciled flat evidence,
   no pending cleanup, and receipt-validated five-session ETF stability.
   Preserve the 09:25 New York cutoff. Begin forced group cleanup by 09:27
   New York and prove every descendant gone before releasing the lane. Normal
   scanner failure is nonfatal; unproven cleanup remains a safety blocker.
6. Reuse existing cohort/dashboard projections and accepted remote fields.
   Contract-test the Site status shape before any extension. Test v2 lost and
   duplicate acknowledgements, restart, expiry, malformed 400, authenticated
   410, and sequence continuity. Arbitrary 400 never clears pending state.
7. Inventory local/cloud model activity truthfully; unknown stays unknown.
   Keep weekly research capacity-blocked on the existing 2 GiB worker.

Authorized paths include the collector, fixed Render wrapper, worker, necessary
admission/receipt and observability modules, demonstrated relay corrections,
focused tests, this work order/report, and necessary source-binding builders,
loader pins and additive runtime/dynamic-capture successors. No unrelated
strategy/economics/authority changes or predecessor artifact edits are authorized.

## Verification and release

Run focused checks after material edits, then all AGENTS.md requirements,
dependency/lock consistency, preflight, pinned Ruff/Pyright, offline coverage,
source verification, and Linux/Render contracts. Include adversarial links,
sanitized stage failures, holidays/DST/grace/duplicate failures, hung calls and
descendants, absolute cleanup, no stream overlap, immutable evidence, zero
scanner broker mutations, and relay schema/sequence regression cases.

Batch final source and tests into the next unused runtime and dynamic-capture
successors, preserving every predecessor. Validate locally, push directly to
main (no PR), and wait for that exact SHA's complete CI before another push or
deployment. Failure blocks deployment; sealed byte changes require a validated
new successor.

Deployment is authorized only to the confirmed existing Render worker and cloud
operator in workspace `tea-d38pdt8dl3ps73a67r40`. Preserve plans, disk, instance
count, and disabled automatic deployment. Use existing safe shutdown,
reconciliation and rollback procedures.

## Operational acceptance and report

First establish the existing ETF stability proof. Then require five consecutive
official scanner sessions with verified terminal receipts, at least one actual
provider-backed capture (empty shortlist acceptable), proven termination before
trading, uncompromised protection/recovery, current dashboard delivery, truthful
nightly outputs, and weekly capacity blocks. Offline fixtures prove mechanics
only. Report operational verification PARTIAL until these criteria are met,
naming the precise failed stage and smallest unresolved prerequisite.

Append evidence to `docs/codex/reports/PHASE_13_REPORT.md`: touched paths,
actual checks, exact SHA/CI/deployment, session evidence, deviations, blockers,
operator follow-ups, and truthful attestation that gates, costs, limits,
authority, and immutable predecessor artifacts were preserved.
