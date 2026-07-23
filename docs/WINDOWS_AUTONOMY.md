# Windows paper-autonomy task set

This host has the generated Windows paper-autonomy layer installed and
bootstrapped. All six tasks under `\AlpacaAdaptivePaperV4\` are enabled and
were independently observed in Task Scheduler's normal `Ready` state. The
content-addressed installation/ACL receipt is:

```text
7156d281a96bf0b88fff0eadacbabc493c3df1abf26b446b148fa0ef5eea00b7
```

The exact paper-only bootstrap acknowledgement was recorded at
`2026-07-21T23:37:22.447707Z`. The installed watchdog has since produced a
fresh closed-market heartbeat, kept the controller at `READ_ONLY_PREFLIGHT`,
and persisted `OFFICIAL_SESSION_CLOSED`. The Session worker is inactive, the
authorized execution profile is `NO_ORDER_AUTHORITY`, paper-order authority is
disabled, and the latest watchdog receipt submitted zero orders. This is
installed control-plane proof, not a completed open-session autonomous soak.

The broker-neutral status command is:

```powershell
python -m alpaca_bot.autonomy_service --state-root runtime status
```

The status path prints no credential values and constructs no executor. The
service persists hash-chained autonomy state, accepts only content-addressed
machine evidence, and shares the existing fenced `executor` and `research`
scheduler lanes. An execution phase may lazily compose the validated
paper-only adapter only after fresh official-session, data, reconciliation,
risk, ownership, and lease gates pass. Installation and bootstrap do not grant
standing order authority.

The autonomy-local `paper_execution_path` remains
`AWAITING_MACHINE_EVIDENCE`. That field describes evidence ingested by this
new control plane and does not erase the separately preserved broker-plumbing
validation `pval_20260721T135314Z_09802ddd8d06`.

## Installed tasks

| Task | Purpose | Local trigger |
| --- | --- | --- |
| `Premarket` | startup, integrity check, and fixed preflight-state progression | daily 07:45 |
| `Session` | fixed preparatory phases followed by one continuously supervised fenced session worker | daily 08:31 |
| `SessionEnd` | owner-scoped close/report evidence handoff | daily 15:05 |
| `Nightly` | strict fixture discovery or adjacent 30-minute-chunked GET-only acquisition, then idempotent label finalization | daily 18:00 |
| `Weekly` | exact-dataset research, bounded meta workflow, and verified content-addressed evaluation | Sunday 18:30 |
| `Watchdog` | five-minute health/recovery, durable due work, and loopback dashboard availability | startup and every five minutes |

Task triggers use local Windows time only to wake a process. They do not define
market boundaries. Every market-sensitive or execution-capable transition
must still bind the official exchange calendar, America/New_York session
semantics, and causal event timestamps.

Each installed task runs as the current user with `S4U`, `RunLevel Limited`,
`MultipleInstances IgnoreNew`, three restart attempts at 60-second intervals,
and an eight-hour execution limit. The application retains a separate durable
single-writer/executor lease. Logs rotate under `runtime/autonomy/logs`; state
and the existing `.env` have the exact current-user, SYSTEM, and built-in
Administrators Windows ACL. ACL verification inspects metadata only and never
prints or reads credential values. Reparse points inside private runtime state
are rejected. The installation receipt also records `paper_only=true` and
`live_endpoint_absent=true`.

## Installation and bootstrap boundary

The current installation can be re-inspected without changing it:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\windows_task_status.ps1
python -m alpaca_bot.autonomy_service --state-root runtime status
```

For a genuinely new or repaired installation, the idempotent installer is:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\install_windows_tasks.ps1
```

It records a receipt only after an independent query proves the six-task folder
contains no extra task, every task is enabled under the exact current-user
least-privilege principal, every task has one exact action and registered
trigger contract, and all restart, overlap, working-directory, battery, wake,
and private-ACL settings match.

The one-time acknowledgement is deliberately separate. It is already present
for this installed runtime and should not be repeated merely to make a failed
session pass. The command below is retained only as the explicit contract for
a new installation whose operator has genuinely completed credential rotation
and paper-only credential placement:

```powershell
python -m alpaca_bot.autonomy_service --state-root runtime acknowledge-bootstrap `
  --acknowledgement ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS `
  --credential-rotation-confirmed --private-credentials-present
```

No generated script invokes that command. A wrong acknowledgement, tampered
receipt, stale heartbeat, invalid machine evidence, missing fresh risk
decision, or lost scheduler lease remains fail closed. The credential-rotation
attestation is a separate prerequisite and the software cannot independently
prove provider-side revocation.

## Continuous worker and watchdog recovery

During an eligible official session, one `Session` invocation may progress the
fixed preparatory states and then remain alive as the primary session loop. It
holds a renewable 45-second fenced executor-worker lease and refreshes its
heartbeat while evaluating causal Strategy V1 inputs. A worker is considered
unhealthy after the fixed 60-second bound.

The five-minute `Watchdog` task is not the normal trading loop. While the
Session worker is healthy it stands down from worker replacement. If the
worker is absent or stale and all recovery prerequisites remain valid, the
watchdog can claim the stable due-work identity and start the fixed recovery
worker. Duplicate invocations coalesce through durable job identity, atomic
claim, fencing, and `IgnoreNew`; they do not create a second executor.

The currently available evidence was produced while the official session was
closed, so no active worker lease was expected. A future open-session soak must
still prove worker startup and renewal, healthy-watchdog stand-down, honest
`NO_TRADE` or a naturally gated owner-scoped lifecycle, session close, bounded
worker-loss recovery, and next-session resumption. A fresh worker heartbeat is
not a substitute for durable submit/fill/exit/reconciliation evidence.

## Read-only dashboard and automatic research

The watchdog health-checks `127.0.0.1:8765` and hidden-starts the loopback-only
`alpaca_bot.live_dashboard` process when it is absent. Each HTTP request reloads
sanitized runtime artifacts instead of serving a startup-only snapshot. Local
inspection returned HTTP 200. The dashboard has no controls, broker client,
executor composition, or order-entry path.

### Compact desktop status monitor

Install the small, read-only Windows monitor with:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\install_status_monitor_shortcuts.ps1
```

This creates `Alpaca Bot Status` on the desktop and a second shortcut in the
current user's Startup folder. The Startup copy opens minimized after Windows
login; the desktop copy opens or restores the visible window. Closing the
window minimizes it, while `Exit monitor` closes only the monitor and never
stops the bot.

The monitor reads verified local runtime evidence directly and hosts its
detailed view on an ephemeral loopback-only port. It has no broker client,
strategy control, order route, or live-money authority. Its lamp semantics are:

- green: the active worker and fresh stream are healthy, or the control plane
  is safely ready outside official market hours;
- amber: the active worker is using the verified IEX REST fallback or a local
  status refresh is being retried;
- red: safety, task, reconciliation, session binding, or current activity
  evidence is missing, invalid, or stale.

Zero orders is not a failure. While the deterministic strategy has no
qualifying candidate, the monitor explicitly shows `No qualifying setup yet`.
Historical broker-plumbing validation counts are never labeled as today's
strategy orders.

Nightly strictly discovers canonical content-addressed IEX fixture/manifest
pairs. When evidence is missing, its fixed internal `capture-history` workflow
dispatches the adjacent `alpaca_bot.scalable_historical_capture` module; it does
not invoke or alter the immutable manual CLI command. The adjacent module keeps
the v3 fixture/availability/feature semantics, retrieves quotes in contiguous
30-minute GET-only chunks, and applies one shared 15-minute (`900`-second)
deadline per symbol across calendar, bars, and all quote chunks. Its extended
manifest records implementation hashes, raw provider pages/count and ordered
record-hash digest, and exact per-chunk bounds/count/digest receipts while
excluding raw provider payloads. Nightly rejects tampering, links, duplicate or
mixed inputs, a non-frozen strategy, incomplete pagination or chunk coverage,
and inconsistent raw/receipt lineage.

Weekly binds the exact latest dataset bytes, hash, schema, cutoff, and fixture
lineage before invoking the existing research/meta workflows. After those
succeed, it publishes and re-verifies an exact evaluation input manifest and an
immutable content-addressed evaluation bundle; a retry with identical verified
inputs reuses the retained artifact. Dataset, cycle, trial, and evaluation
identities derive from exact content; missing or insufficient evidence stays
durable and due. These paths construct no executor, order intent, client order
ID, or broker mutation and cannot automatically promote a model.

The completed 2026-07-20 backfill verifies content-addressed IEX fixtures for
SPY, QQQ, IWM, and DIA. SPY has 390 contiguous observed bars; QQQ and IWM use
the adjacent scalable format; DIA has 283 observed plus 107 causally imputed
bars, a maximum imputed run of 6, and 27.43% imputation. DIA remains inside the
fixed 120-total, 10-consecutive, and 30% bounds. The latest exact capture
receipt and fixture manifests report `target_complete=true`,
`capture_failure=false`, and zero provider writes, broker clients, order
intents, client order IDs, cancellations, submissions, or position mutations.

The resulting Nightly dataset is valid but empty. It records zero observations,
four no-candidate sessions, zero provider calls during finalization, zero
orders, and no paper fills as labels. It caused no model mutation, evaluation,
promotion, or edge claim; an empty exact dataset is not converted into a
synthetic candidate.

Alpaca may omit a minute bar when no eligible OHLCV exists. The adjacent
transport permits a prior-close/zero-volume continuity record only after a
60-second absence-confirmation delay and only within the fixed limits above;
an absent opening bar fails closed. Replay/evaluation suppresses bar-dependent
candidates and outcome marks touched by imputation. DIA now provides provider
proof of this normalization path, but still no strategy-edge evidence.

A separate July 21 SPY response included one extra bar starting exactly at the
official close. The revised half-open behavior is now provider-revalidated:
391 provider-response bars yielded 390 accepted session bars, and the exact
`2026-07-21T20:00:00Z` close-start bar was excluded and retained in a hashed
boundary receipt. Replay fixture SHA-256
`97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and
manifest SHA-256
`bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c`
bind 1,606,132 raw quotes, 4,680 selected quotes, and 5,843 events, with zero
provider writes and zero orders. The immediately prior failed-safe attempt was
correctly discarded because a frozen capture implementation file changed while
its long read was running; this was not a provider/data defect.

Autonomy-owned Nightly/Weekly work now holds only the outer service's durable
research-lane lease and invokes adjacent unscheduled `alpaca_bot.research_worker`
for the broker-free body. This removes the prior nested-scheduler
self-contention without changing manual `alpaca_bot.cli nightly|weekly`
scheduling. Fresh unseeded slot `2026-07-22T03:59:46Z` completed with exactly
one outer scheduler row, finalized the four-fixture empty dataset, and reached
`MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` with zero Nightly broker clients
and zero orders. The result proves this scheduler defect is fixed; full autonomy
remains `NOT_PROVEN`.
Their current Windows command transport is bounded to 240 fixtures and 24,000
argument characters; larger histories require a future content-addressed
input-manifest interface.

## Integrated components awaiting provider runtime proof

The production Session factory now composes the persistent IEX buffer,
stream-first session-data facade, and bounded supervisor through
`ProductionSessionMarketDataCoordinator`. The production stream is deliberately
BAR-only for SPY, QQQ, IWM, and DIA; official calendar and decision quotes stay
on fixed-origin REST. Bars retain REST authority before the startup anchor, or
when stream evidence is unready, stale, degraded, or terminal, with bounded
bootstrap/reconnect repair. This is offline-tested production wiring, but an
installed open-session stream/reconnect soak and runtime health artifact remain
pending.

The deterministic evaluation bundle and broker-free content-addressed runner
are implemented, offline-tested, and wired into Weekly. They include the exact
frozen context arm, `NO_TRADE`, buy-and-hold, price-only, 1,000 matched-hold
random seeds, and mean-reversion comparisons plus fixed cost, latency,
parameter, regime, concentration, and descriptive Gate 0/1 outputs. Weekly
verifies the input and output lineage and reuses an identical retained artifact.
No installed Weekly provider run or runtime evaluation result exists yet, and
the runner has no broker, order, promotion, or strategy-edge authority.

## Evidence authority and recovery boundary

The service accepts phase evidence only from its fixed, allowlisted internal
workflow producer. Each result binds the policy hash, Strategy V1 identifier,
source and fixed next state, reason code, machine facts, and a content-addressed
receipt before a transition. Caller-supplied transition, safety, and recovery
files are rejected. A trusted safety result immediately enters
`NO_NEW_ENTRIES`; trusted recovery can advance only one step through the fixed
owner-scoped reconciliation sequence.

Task installation is infrastructure evidence, not proof of full autonomy. The
system must not be described as fully autonomous until installed runtime
evidence proves startup, reconciliation, deterministic evaluation, any paper
buy/management/owned close that naturally qualifies, worker recovery,
read-only learning, session close, and next-session resumption. It is valid for
a session to finish `NO_TRADE`; no trade may be forced merely to prove runtime
plumbing.

The maximum `$25` envelope remains reserved for the isolated explicitly signed
broker-plumbing lifecycle. Ordinary Strategy V1 orders use the
human-preregistered V8 fixed-fractional stop-risk policy against account equity,
initially at `PAPER_CANARY`. The policy is frozen, but it cannot activate an
order without every fresh machine gate.

Adaptive-model authority remains `SHADOW_ONLY`. Adaptive champion remains
`NO_TRADE`. Strategy edge remains `NO_EDGE_CLAIM`. Live-money execution remains
`STRUCTURALLY_FORBIDDEN`.

Runtime GitHub authority is `NONE`. Tasks and application processes cannot
push, pull, merge, auto-merge, modify source, or write GitHub state. Development
source on `main` and credential-free offline CI are separate from the runtime
authority plane.

The exact task set can be inspected or removed without deleting credentials or
durable evidence:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\windows_task_status.ps1
powershell -NoProfile -ExecutionPolicy RemoteSigned -File ops\autonomy\uninstall_windows_tasks.ps1
```

Removal first advances the control plane to its fail-closed removal state, then
disables and unregisters only the six named tasks. `NOT_INSTALLED` evidence is
written only after an independent query proves that the task folder is empty;
a partial or access-denied removal retains fail-closed evidence and reports the
residual task instead of claiming success.
