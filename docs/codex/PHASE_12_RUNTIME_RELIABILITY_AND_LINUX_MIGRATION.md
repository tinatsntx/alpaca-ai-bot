# Phase 12 — Runtime reliability and Linux service migration

Operator-authorized 2026-08-24 after the paper session stopped at 16:04Z.
Read `AGENTS.md`, `docs/codex/MASTER_BRIEF.md`, Phase 9, Phase 10, and their
reports before editing. Work only in the isolated clone. The live Windows
checkout and broker/runtime state are off limits during development.

## Verified incident

- The Windows task contract remained valid.
- A five-minute Watchdog invocation recursively checked roughly 231,750 runtime
  filesystem entries and exceeded the verifier's bounded scan. The controller
  moved from `DETERMINISTIC_CANARY_READY` to `NO_NEW_ENTRIES` with
  `WINDOWS_RUNTIME_PRIVATE_ACL_UNVERIFIED`, and the session terminated as
  `SESSION_CONTROLLER_AUTHORITY_REVOKED` almost four hours before its entry
  cutoff.
- The same ACL verifier subsequently alternated between success, query-limit,
  and timeout outcomes. Runtime evidence growth makes recurrence inevitable.
- The session log independently recorded a Windows socket timeout followed by
  repeated Alpaca stream `connection limit exceeded` failures.
- The compact monitor displayed the later recovery reason
  `WINDOWS_RUNTIME_FAULT_CLEARED` as the earlier session failure.
- Historical August candidates were rejected before dispatch as `quote_stale`;
  current source must be proved against that regression before any new change is
  made.

Safety worked: there were zero broker mutations at detection. Availability did
not. This phase must preserve fail-closed order behavior while removing the
self-inflicted availability failures.

## Task A — bounded hot-path integrity verification

Replace the live-session recursive ACL check of every cold evidence file with a
bounded proof of the actual execution trust boundary:

1. Verify the scheduled-task contract, private root/ancestor handles, critical
   mutable control databases, credential file, and current hot-session paths.
2. Retain handle-based final-path identity, reparse-point rejection, owner/DACL
   allowlisting, protected-root requirements, and fail-closed mismatch handling.
3. Prove cold immutable evidence by content addressing at consumption. A timeout
   or capacity failure in optional cold-evidence auditing must never be
   reinterpreted as a valid ACL proof.
4. Keep confirmed ACL mismatch/tampering terminal and fail closed. A verifier
   availability failure may suspend new entries, but must not destroy the
   current session record or fabricate recovery.
5. Add an exploit-to-boundary regression: a reparse swap, permissive critical
   file ACL, wrong owner, or escaped final path still blocks before any broker
   client/order side effect.

Raising the 250,000-entry limit or timeout is not an acceptable fix.

## Task B — bounded evidence storage

Stop writing cumulative full-session bar snapshots on every evaluation poll.
Persist each unique closed bar once in the existing bounded session buffer and
write compact decision/evaluation evidence that references content hashes and
source event IDs. Preserve causal lineage, UTC timestamps, deterministic replay,
and existing terminal/candidate evidence. No existing runtime evidence is
deleted or rewritten by source code or tests.

## Task C — stream ownership and reconnect safety

Enforce exactly one owned stream adapter per session generation. Before a
reconnect, close and join the previous adapter within a bounded deadline. Use
finite exponential backoff and classify connection-limit exhaustion without a
restart storm. REST repair remains GET-only and cannot create order authority.
Tests must reproduce a socket failure followed by a connection-limit response
and prove one owner, bounded attempts, proper cleanup, and zero order side
effects.

## Task D — dispatch quote regression proof

Reproduce the Aug. 17/19/21 `quote_stale` sequence against current source.

- If current dispatch-time quote refresh, clock observation, drift, spread, and
  notional gates already close the defect, add/strengthen the exact regression
  and make no speculative source change.
- Otherwise fix the narrow shared boundary without widening the five-second
  quote age, spread, drift, or risk limits.
- Preserve the decision quote as causal evidence and record a separate fresh
  dispatch quote.

## Task E — truthful operator status

Render the terminal session receipt reason and the later Watchdog recovery as
separate facts. `Fresh` Watchdog evidence must not imply an active worker,
current market stream, broker flatness, or restored session entry authority.

## Task F — Linux `systemd` migration

Add a credential-free, repository-native Linux deployment package:

- a long-running watchdog/control service plus explicit premarket, session,
  session-end, nightly, and weekly services/timers;
- fixed absolute repository/state roots supplied at installation, with no live
  endpoint option and no generic broker endpoint override;
- dedicated unprivileged service user, `UMask=0077`, `NoNewPrivileges=true`,
  bounded restart policy, persistent state outside the source checkout, and
  log redaction consistent with current policy;
- an idempotent preflight/install verifier and an uninstall/rollback runbook;
- a dry-run migration command that inventories required files by hash but never
  copies `.env`, credentials, runtime state, or enables services without an
  explicit operator invocation on the destination host.

WSL2 and Docker Desktop are not migration targets. No cloud provider or paid
resource may be created without a separately identified destination.

## Task G — owner-authorized Render background-worker destination

The owner subsequently selected the existing Render workspace as the Linux
destination and explicitly authorized setup of a paid paper-only background
worker. Package one Docker worker with one persistent disk, manual deploys,
an external secret file, an immutable source/dependency closure, a separate
five-minute watchdog lane, and the unchanged Chicago phase schedule. A fresh
disk must remain bootstrap-blocked until an explicit owner command. The Render
worker must not receive entry authority until the Windows executor is stopped,
the paper account is reconciled, and the two hosts cannot overlap.

## Source binding

Operator authorization includes the minimum additive successor amendments
needed to bind final Phase 12 production bytes. Existing baseline/amendment
artifacts are immutable. Generate successor artifacts with repository tooling
after all source edits are final, add ignored artifacts explicitly, and verify
predecessor, content, ambiguity, missing-file, and tamper rejection.

## Verification

Run focused Task A-F tests, the original incident reproducers, one legitimate
control for every changed boundary, every `AGENTS.md` required check, repository
preflight, lock consistency, Ruff, Pyright, offline runner, coverage gate, and
release verifier. Review the final diff for live-routing or authority expansion.

Write `docs/codex/reports/PHASE_12_REPORT.md` with exact evidence and the closing
attestation:

"No gate, cost, test, or limit was weakened. No edge claim is made. Existing
baseline and amendment artifacts are untouched; only additive successors were
created."
