# Kimi K3 handoff follow-up — 2026-08-05

## Status

`COMPLETE_WITH_PREEXISTING_COVERAGE_EXCEPTION`

The V11 handoff was audited against the repository authority contract. The
draft queue and immutable approval-job receipts remain available on the
loopback `/approvals` page, but the installed watchdog-managed dashboard now
passes `allow_controls=False`. Runtime source and Git authority therefore
remain `NONE`; a reviewed draft may be applied only by an explicit operator-run
terminal invocation of `tools/apply_draft.py`.

No strategy, risk, universe, market-data, scheduler, executor, broker, or order
behavior changed.

## Root decisions

1. The V11 browser backend could spawn the applier and thereby edit source,
   commit, and push from a runtime process. That conflicts with `AGENTS.md`
   authority rule 11. The standing repository contract wins: the live
   dashboard displays the queue but cannot submit an approval job.
2. The V11 dashboard coverage regression was restored with focused renderer
   edge-state and malformed-body tests. Targeted dashboard coverage is now 94%,
   above the frozen 93.80% floor.
3. A Windows socket race in the foreign-Host test was replaced by a
   deterministic request-handler contract. The replacement passed 20
   consecutive isolated runs.
4. The source-binding successor was advanced from r3 to r4 without changing
   strategy, risk, capture parameters, data feed, order authority, or
   live-money authority.

## Source binding

- Manifest:
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r4-e8912e89ad9f9687d5b6dc4d68cdc2cbf44de76b8dcbe619d0d9b8a6ec569ef5.json`
- Manifest byte SHA-256:
  `e8912e89ad9f9687d5b6dc4d68cdc2cbf44de76b8dcbe619d0d9b8a6ec569ef5`
- Content SHA-256:
  `a17f29324e9b3adeea33f2a6c9a12d8b41d3107697f7ec5c91cc35b07b4e6fa0`
- Approval origin: `HUMAN_AUTHORIZED_RUNTIME_GIT_BOUNDARY_RESTORATION`

## Verification evidence

Full final-tree battery receipt
`runtime/verification/verify-release-20260805T183436Z-4da685148914.json`
passed 11 of 13 gates. Repository preflight, static guard, replay determinism,
compileall, pip consistency, lock consistency, Ruff, Pyright, the complete
offline suite, and `git diff --check` passed. Ordinary discovery encountered
the now-removed Windows socket race; coverage reported the pre-existing
`alpaca_bot/autonomous_session.py` floor only.

Affected-check receipt
`runtime/verification/verify-release-20260805T190523Z-d049455e2949.json`
then passed ordinary discovery: 1,453 tests, 7 skipped. Its instrumented suite
passed 1,455 tests, 7 skipped, and the coverage gate reported only:

`COV003 module regression: alpaca_bot/autonomous_session.py 76.92% -> 75.23%`

That session-engine regression predates this follow-up and was not rebaselined.
No dashboard coverage regression remains.

The first GitHub Actions run on commit `cab2964` exposed four Windows-runner
test assumptions that were not portable to the runner's 8.3 temporary-path
alias and official-session fixture boundary. The production code behaved
fail-closed; follow-up tests compare directory identity rather than spelling
and keep the scheduler test scoped to non-contention/idempotency. No runtime
authority or trading behavior changed in that CI-only correction.

The corrective GitHub run then passed the complete offline suite and reached
the inherited `autonomous_session.py` coverage floor. Additional deterministic
tests exercise the durable candidate-lock lineage, impossible-state rejection,
data-expiry release, duplicate-lock suppression, and sole successor re-lock.
The frozen coverage baseline is retained; it is not weakened or rebaselined.

## Touched paths

- `README.md`
- `alpaca_bot/autonomy_service.py`
- `alpaca_bot/dashboard.py`
- `alpaca_bot/live_dashboard.py`
- r3 successor removed; r4 successor added under `artifacts/research/`
- `docs/BRAIN_OPERATOR_RUNBOOK.md`
- `docs/CURRENT_ARCHITECTURE.md`
- `docs/OPERATIONS_RUNBOOK.md`
- `docs/codex/reports/KIMI_K3_FOLLOWUP_20260805.md`
- `pyproject.toml`
- `requirements-ci.lock`
- focused tests for dashboard approvals, live dashboard, successor binding,
  autonomy integrity, repository preflight, and manifest integrity
- `tools/repository_preflight.py`

## Safety attestation

- PAPER-ONLY SAFETY LOCK: ENABLED
- ADAPTIVE CHAMPION: NO_TRADE
- STRATEGY EDGE: NO_EDGE_CLAIM
- LIVE-MONEY EXECUTION: STRUCTURALLY FORBIDDEN
- RUNTIME GITHUB AUTHORITY: NONE
- BROKER CLIENTS CONSTRUCTED: 0
- ORDER INTENTS / CLIENT ORDER IDS / SUBMISSIONS / CANCELLATIONS / REPLACEMENTS:
  0
- CREDENTIAL OR PRIVATE-MATERIAL EXPOSURE: NONE

## Dashboard single-instance recovery follow-up

Status: CODE COMPLETE; ONE-TIME ELEVATED LISTENER CLEANUP REQUIRED.

The live `/approvals` 404 was not a missing route in current source. Inspection
found 21 detached session-0 Python processes simultaneously listening on
`127.0.0.1:8765`. Most had loaded dashboard code from before the approvals
route existed. The newest listener had loaded current code and emitted
`SERVING_LIVE_DRAFT_QUEUE_READ_ONLY`, but Windows distributed connections
among the stale co-bound listeners. `Get-NetTCPConnection` exposed only a
rotating subset, so the first operator cleanup did not remove every listener.

The accumulation had two code causes:

1. `ThreadingHTTPServer.allow_reuse_address` permitted multiple Windows
   processes to share the dashboard port.
2. The watchdog treated an expensive `GET /` response as health. A timeout
   launched another detached process, while any old dashboard returning 200
   permanently masked the missing current capability.

Corrections:

- the dashboard now applies Windows `SO_EXCLUSIVEADDRUSE` before bind and
  disables address/port reuse;
- `/api/health` is constant-time and declares the exact protocol,
  approvals-route presence, read-only posture, and disabled controls without
  loading the multi-megabyte runtime snapshot;
- the watchdog validates that exact health contract;
- an unhealthy occupied port now fails closed instead of launching a
  duplicate;
- a fresh launch is polled for the trusted contract for at most 15 seconds;
- the live approvals queue remains display-only and runtime Git authority
  remains `NONE`.

Regression evidence includes a real Windows same-port exclusivity test, a
health test proving the runtime snapshot loader is not called, startup-marker
coverage, watchdog contract coverage, and the complete successor-integrity
suite.

Source binding advanced from r4 to r5:

- manifest:
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-a4b5e7b5541cb7d490e4c7e36d5aa9337bdcd7594c5090a283c00904d66e3eaf.json`
- manifest byte SHA-256:
  `a4b5e7b5541cb7d490e4c7e36d5aa9337bdcd7594c5090a283c00904d66e3eaf`
- content SHA-256:
  `d51f1696c5d9b4ecf557a15639d5f13a7c5460aa3a41a01983c3db2073ccbfe1`
- approval origin: `HUMAN_AUTHORIZED_DASHBOARD_SINGLE_INSTANCE_RECOVERY`

Verification:

- focused dashboard, manifest, preflight, watchdog, and successor tests:
  72 passed, 1 skipped before the static-guard correction;
- corrected affected suite: 87 passed;
- static guard: passed;
- Ruff: passed;
- Pyright: 0 errors, 0 warnings;
- deterministic replay, compileall, pip consistency, and lock consistency:
  passed;
- coverage receipt:
  `runtime/verification/verify-release-20260806T014300Z-faa7c3f3814a.json`;
- coverage gate: passed, 1,459 tests, 7 skipped;
- repository preflight: passed after the ignored r5 artifact was explicitly
  force-staged into the exact commit candidate.

The one-time cleanup is deliberately not automated against unproven process
identities. An elevated operator must stop every Python listener enumerated by
`netstat -ano -p tcp` for `127.0.0.1:8765`, then start Watchdog once. After
that cleanup the exclusive bind prevents recurrence.

Safety attestation remains unchanged: paper-only lock enabled; no live-money
path; no broker client, order intent, client order ID, submission,
cancellation, replacement, or position mutation; no credential access or
exposure; no runtime Git/source authority; no strategy, risk, universe, feed,
or execution-authority change.
