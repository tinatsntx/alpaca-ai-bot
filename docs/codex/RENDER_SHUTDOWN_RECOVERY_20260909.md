# Scoped Render shutdown recovery correction — 2026-09-09

Status: IMPLEMENTING; production remains stopped safely until actual proof.

## Owner request and scope

The owner explicitly requested "fix it" after the September 9 stopped-session
diagnosis. This work continues the authorized Render reliability repair and
exact-SHA direct-main release workflow. It supersedes historical lane-only
restrictions only for the scoped changes below. All AGENTS.md paper-only,
executor ownership, risk, immutable evidence and fail-closed rules remain.

Use the canonical `alpaca_ai_bot_migration_fix` checkout, fast-forwarded cleanly
from R51 to published/deployed R55
`959eba62f713ee475a901b80185fef225c752f46`. Leave the Phase 13 checkout and its
uncommitted deployment-report addition unchanged. Do not touch the Windows live
checkout or scheduled tasks. Runtime GitHub authority remains NONE.

## Proven defect and bounded remedy

Read-only, query-only SSH diagnostics on the existing Render worker established:

- The current shutdown fence was recorded at 2026-09-09T15:25:00.303697+00:00
  by the isolated launcher during the session.
- The unique September 9 session is BLOCKED_SAFE with exact terminal reason
  `SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED__RenderPhaseInterrupted`.
  Its hash-verified receipt and failure artifact report
  `BEFORE_STACK_FACTORY_INVOCATION`, `NOT_STARTED`, no acquired broker reference,
  zero broker mutations, no candidate locks, and no selected/risk fields.
- Core SQLite integrity passed; freeze reason and order-writer lease are absent;
  the current run and entire local ledger contain zero intents and zero owned
  fills. These local facts are not broker-flatness proof.
- The watchdog stops before reading credentials. The session selector accepts
  only controller revocation, although the existing runtime receipt verifier
  already supports the exact pre-stack Render interruption variant.
- The durable recovery-proof validator likewise accepts only the older reason.
- The status producer puts `shutdown_reconciliation_required` inside the strict
  nine-field Render installation proof, causing a false host-contract failure.

Permit only the two exact recognized no-exposure session variants through the
selector. Revalidate their immutable receipt/failure identity and unchanged
candidate/risk/ownership requirements at durable resolution. Require the existing
fresh GET-only broker observation and unchanged controller/fence/ledger before
recovery. Never accept a generic exception, a market-data error, a started broker
stack, candidate/risk evidence, pending owner recovery or broker mutation as this
special case. Do not clear the private fence or rewrite a session manually.

Separate only the known transient shutdown flag from the installation projection;
unknown extra fields and malformed host evidence must still fail closed. Preserve
the genuine controller shutdown reason and disabled paper authority.

## Release and verification

Authorized edits: the affected session selector, durable shutdown verifier,
status projection, focused regression tests, this work order/report and necessary
additive runtime R56/dynamic r16 builders, pins and inventory wiring. Preserve all
predecessor artifacts; never overwrite a sealed candidate. Source-binding loader
edits are limited to authenticating this release, not changing trading authority.

Reproduce the real persisted terminal-state mismatch; test both exact variants,
malformed/changed receipts, unsafe stack boundaries, mutations, candidate fields,
nonflat observations and unchanged shutdown authority. Run focused tests before
sealing; then complete required unit/offline/coverage, static paper-only guard,
replay, compile, lock/dependency consistency, preflight, pinned lint/types and
exact-SHA CI including Linux and Render contracts. Do not lower existing floors.

Publish directly to main only after local gates. Deploy only the validated exact
SHA to existing Render services in workspace `tea-d38pdt8dl3ps73a67r40`, preserving
plans, disk, instances, schedules and disabled auto-deploy. No Site deployment is
needed unless a separately reproduced Site defect requires it. No model calls,
manual orders, account-wide cleanup, state resets or credential changes.

After deployment, verify signed relay freshness, actual recovery receipt,
controller state, worker lease, current reconciliation, paper authority and order
evidence separately. Hosting health and process exit zero never prove trading.
The immutable frozen strategy opportunity must not be recreated to force a trade.
Report operational PARTIAL if recovery or current-session evidence is absent.

## Initial diagnostic evidence

Shutdown receipt SHA-256:
`a71a01820210ea6edbd409f3518a0e00cb4195ee9bf300e1ac57399c6f6a4b3f`.
September 9 session receipt SHA-256:
`8261519ef20be7ec79922fa15d74d8a68638f4a1af2a0ab02b3429f2bc77b506`.
Only sanitized predicates, counts and artifact hashes were exported. No account
IDs, broker IDs, credentials or raw provider/exception payloads were exported.

At 2026-09-09T17:08:48.526300+00:00 an additional fixed-origin GET-only snapshot
confirmed the broker account matches the one dedicated local binding, is ACTIVE,
is not trading-blocked or account-blocked, and has zero positions and zero open
orders. The diagnostic changed no broker/local state and granted no authority.
The runtime must obtain its own fresh observation after repair; this diagnostic
is not injected as recovery evidence.

The old pre-stack unit fixture mismatched its persisted controller-revocation
terminal reason with a pre-stack interruption receipt, hiding the selector bug.
The fixture now persists the actual receipt reason, and the runtime validator
also requires exact receipt-to-record terminal reason equality. A dedicated
regression rejects the historical mismatched pairing before any observer call.
