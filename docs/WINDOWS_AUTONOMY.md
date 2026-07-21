# Windows paper-autonomy task set

This repository contains a generated Windows automation layer with a broker-neutral status/control path and a separately gated production phase runner.
It is deliberately **not installed by repository code or tests**. The current
local status remains `NOT_INSTALLED / BOOTSTRAP_REQUIRED` until the operator
performs the one-time installation and paper-only acknowledgement.

The control service is:

```powershell
python -m alpaca_bot.autonomy_service --state-root runtime status
```

The `status` path reads no credential values and constructs no broker or
executor. The service persists hash-chained autonomy state, accepts only
content-addressed machine evidence, and shares the existing `executor` and
`research` scheduler lanes. An execution phase may lazily compose the existing
paper-only executor only after installation, exact bootstrap acknowledgement,
fresh preflight, lease, immutable Strategy V1 proof, ownership, and
reconciliation gates pass. Current status remains zero-client/zero-order because
the task set is not installed and bootstrap is absent. A fresh heartbeat is
also required before sanitized status can report an active scheduler or paper
order authority. Concretely, the current control-plane state is
`BOOTSTRAP_REQUIRED`, paper-order authority is
`DISABLED_AUTOMATION_NOT_HEALTHY`, and the authorized execution profile is
`NO_ORDER_AUTHORITY`. Its autonomy-local `paper_execution_path` remains
`AWAITING_MACHINE_EVIDENCE`; that field describes evidence ingested by this new
control plane and does not erase the separately preserved provider validation
run `pval_20260721T135314Z_09802ddd8d06`.

## Generated tasks

| Task | Purpose | Local trigger |
| --- | --- | --- |
| `Premarket` | startup, integrity check, bootstrap-to-preflight handoff | daily 07:45 |
| `Session` | regular-session evidence and executor handoff | daily 08:31 |
| `SessionEnd` | owner-scoped close/report evidence handoff | daily 15:05 |
| `Nightly` | existing idempotent label-finalization job | daily 18:00 |
| `Weekly` | existing bounded challenger job | Sunday 18:30 |
| `Watchdog` | five-minute heartbeat, restart coverage, loopback dashboard | startup and every five minutes |

Task triggers use local Windows time only to wake the process. They do not
define market boundaries. Any execution-capable transition must still contain
official-calendar and event-time evidence from the application.

When installed, every task runs as the current user with `S4U`, `RunLevel Limited`,
`MultipleInstances IgnoreNew`, bounded restart attempts, and a persistent
Task Scheduler registration. The application retains its independent durable
single-writer/executor lease. Logs rotate under `runtime/autonomy/logs`, state
and the existing `.env` receive a current-user-only Windows ACL, and the health
dashboard binds only to `127.0.0.1:8765`.

## One-time installation boundary

After genuine credential rotation and placement of paper-only credentials in
the private local `.env`, inspect and explicitly run:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\install_windows_tasks.ps1
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\windows_task_status.ps1
```

The installer is idempotent and records a content-addressed installation
receipt only after all six exact tasks are visible with the expected
least-privilege principal. It does not create the user's bootstrap
acknowledgement.

The separate one-time acknowledgement command exists only for an operator who
has completed those prerequisites:

```powershell
python -m alpaca_bot.autonomy_service --state-root runtime acknowledge-bootstrap `
  --acknowledgement ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS `
  --credential-rotation-confirmed --private-credentials-present
```

No generated script invokes that command. Missing installation evidence, a
wrong acknowledgement, a tampered receipt, a stale heartbeat, invalid machine
evidence, or a lost scheduler lease remains fail closed.

The credential-rotation attestation is a separate prerequisite and does not
constitute this exact autonomous-paper acknowledgement.

## Evidence handoff and recovery

Trusted application components may place one exact, content-addressed evidence
envelope at `runtime/autonomy/inbox/<phase>.json`. The phase runner validates
the policy hash, Strategy V1 identifier, source and fixed next state, reason
code, boolean facts, and content hash before a transition. A successful input
is archived by hash. Safety-trip evidence immediately enters
`NO_NEW_ENTRIES`; recovery evidence can advance only one step through the fixed
owner-scoped reconciliation sequence.

Task installation is infrastructure evidence, not proof of full autonomy. The
system must not be described as fully autonomous until installed runtime
evidence proves startup, reconciliation, deterministic evaluation, paper buy,
management, owned sell/close, recovery, learning, and next-session resumption.

The maximum `$25` envelope is reserved for the isolated broker-plumbing
lifecycle. Ordinary Strategy V1 orders use the human-preregistered V8
fixed-fractional stop-risk policy against account equity, initially at
`PAPER_CANARY`. The policy is frozen, but it cannot activate a task or order
without the exact one-time bootstrap and every fresh machine gate.

Runtime GitHub authority is `NONE`. Tasks and application processes cannot
push, pull, merge, auto-merge, modify source, or write GitHub state. The private
development repository and credential-free offline CI are separate from the
runtime authority plane.

The exact task set can be inspected or removed without deleting credentials or
durable evidence:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\windows_task_status.ps1
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\uninstall_windows_tasks.ps1
```
