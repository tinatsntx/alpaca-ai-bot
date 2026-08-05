# Operations runbook

All commands assume PowerShell in the repository root with Python 3.12. The platform is permanently paper-only. Broker plumbing is validated for bounded run `pval_20260721T135314Z_09802ddd8d06`; the strategy champion remains `NO_TRADE`, strategy edge is not validated, and live-money execution is forbidden.

## 1. One-time local setup

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --requirement requirements.lock
if (-not (Test-Path -LiteralPath .env)) { Copy-Item .env.example .env }
```

Revoke and replace every Alpaca, OpenAI, and X credential identified by the audit and review provider audit history before populating `.env`. Set `AAB4_CREDENTIALS_ROTATED=true` only after that external work is complete. False or absent blocks every credentialed command before client construction.

The enrolled account ID is not read from `.env`; it is learned once from the exact paper endpoint and stored in the ignored, private runtime database.

`AAB4_PAPER_RISK_CAPITAL_CEILING` is optional. If blank, the percentage-risk engine uses the full start-of-day paper equity. If set before first use, it is account-bound as the maximum simulated capital base and can subsequently stay unchanged or decrease only; removing or increasing it fails closed. It never grants order authority, and it is unrelated to the isolated maximum-$25 broker-plumbing command.

## 2. Offline verification

```powershell
python -m alpaca_bot.cli status
python -m unittest discover -s tests -v
python -m unittest test_connection.py test_x_sentiment.py -v
python -m alpaca_bot.static_guard
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
python -m alpaca_bot.cli shadow --fixture tests\fixtures\replay_session.json
python -m alpaca_bot.cli research --fixture tests\fixtures\replay_session.json --cycle-id cycle_example --trial-id trial_example --test-start 2026-07-01T00:00:00Z --test-end 2026-08-01T00:00:00Z
python -m alpaca_bot.cli build-meta-dataset --fixture <immutable-session-1.json> --fixture <immutable-session-2.json> --dataset-id dataset_example --as-of <UTC-evidence-cutoff>
python -m alpaca_bot.cli train-meta --observations runtime\meta-training\datasets\dataset_example.jsonl --cycle-id cycle_meta_example --feature breakout_distance_bps --feature minutes_from_open --feature opening_range_width_bps --feature relative_volume --feature spread_bps --as-of <UTC-evidence-cutoff>
```

The discovered suite uses network-free fakes and pure request builders; it does not construct the real order-capable HTTP transport. The static guard rejects live hosts, endpoint overrides, broad cleanup, mutable execution switches, runtime dependency acquisition, removed PDT fields, unsafe deserialization, layer violations, and mutation transport calls outside the CLI composition root.

Fixture shadow is an offline replay counterfactual. It deliberately does not claim `live_data_shadow`.

The `research` example records one preregistered trial and evaluates the immutable fixture under all declared cost/fill scenarios. Repeat `--fixture` for additional sessions. Use `--sentiment-decisions <strict-causal-overlay.json>` only with content-addressed, availability-timestamped decisions; otherwise the price-only control runs alone. The command makes no provider call, never uses paper fills as alpha labels, persists a trial ledger plus immutable/latest reports under `runtime/research/`, and never promotes. A completed one-session mechanics run will still report insufficient edge evidence.

`build-meta-dataset` requires unique immutable fixtures in strict chronological order. It uses the production price-only/base-cost path, freezes the five listed predecision features, and finalizes each label only when a later immutable market event proves the deterministic exit horizon mature by `--as-of`. A complete zero-candidate session is counted and emits no row; a session with more than one candidate is rejected, preventing trade-day-only selection. One immature fixture, duplicate, order violation, or causal/lineage mismatch rejects the whole dataset. The command writes canonical JSONL plus a latest summary under `runtime/meta-training/`; an existing dataset ID can only be reused for byte-identical content. It makes no provider call and never reads paper fills.

`train-meta` requires strict JSONL observations whose features were available before the decision and whose outcomes matured and were finalized by `--as-of`. Repeat `--feature` for the exact preregistered feature schema, as shown. It runs a fixed bounded logistic grid, persists every attempt plus immutable artifact/report files under `runtime/meta-training/`, and exposes the latest evidence on the dashboard. Minimum row/class/split gates remain explicit, and an evidence-ineligible model cannot become an active overlay. Its authority is `RESEARCH_OVERLAY_ONLY`; it submits zero orders and never registers or promotes automatically.

## 3. Read-only account enrollment

Only after provider-side rotation, and only if the account is truthfully dedicated to this bot:

```powershell
python -m alpaca_bot.cli enroll-paper-account --read-only --dedicated
```

This command validates the fixed paper origin before its sole provider query, writes the full account ID only to `runtime/core.sqlite3`, applies a private file ACL, prints only a suffix/hash, submits nothing, and requires a fresh process. Re-enrolling the same account increments the binding version and may update the dedicated assertion; a different account is rejected.

## 4. Read-only shadow and paper-preflight boundary

Capture one already completed official session into immutable research evidence:

```powershell
python -m alpaca_bot.cli capture-history --date YYYY-MM-DD --symbol SPY --feed iex --scenario base --seed 17 --deadline-seconds 300 --env-file .env
```

The rotation gate runs before lazy adapter construction. This immutable manual legacy command accepts only `--feed iex`; SIP is deliberately unavailable because raw quote volume can exceed the bounded source envelope. It uses fixed-origin GET-only calendar, historical-bar, and historical-quote adapters. Raw one-minute bars and deterministic five-second quote buckets cover the full completed official session so a first qualifying breakout later in the day is not silently excluded; the fixed quote-record cap remains enforced. It rejects a current/future/incomplete session, incomplete bounded pagination, gapped/non-one-minute bars, feed/symbol mismatches, lineage loss, and conflicting existing output. It writes a content-addressed replay fixture and sidecar manifest under `runtime/research/fixtures/` plus a latest summary under `runtime/research/latest_capture.json`. Provider writes, orders, and automatic promotion remain zero.

Historical provider delivery timestamps cannot be recovered by a later download. Capture schema `alpaca-historical-capture-v3` therefore records availability assumption `historical-reconstruction-fixed-latency-v3`, raw bar adjustment, full-session five-second quote selection, the fixed record cap, and `HISTORICAL_RECONSTRUCTION_ONLY`. The shared causal rolling-five feature contract compares the target bar with the prior five closed bars and derives regime from the same closed prefix. Each feature records all source event IDs and corresponding source-record hashes. Verify these assumptions plus IEX entitlement and point-in-time universe/corporate actions before using captured sessions beyond exploratory/offline mechanics. No provider capture is claimed unless a content-addressed runtime capture artifact is actually present.

Installed Nightly uses a separate adjacent scalable transport. It keeps the legacy command unchanged, retrieves full-session IEX quotes in contiguous 30-minute GET-only chunks, and applies one shared 900-second deadline per symbol. The completed July 20 backfill verifies all four exact fixtures and records `target_complete=true`. SPY retains 390 contiguous observed bars; QQQ and IWM use scalable normalization; DIA has 283 observed plus 107 imputed bars, maximum run 6, and 27.43% imputation.

The adjacent transport handles a provider-omitted minute only under the `alpaca_omitted_bar_causal_normalization_v2` contract. It requires an observed opening bar, allows at most 120 total, 10 consecutive, and 30% imputed intervals, derives OHLC from the prior causal close with volume zero, delays availability until bar end plus 60 seconds, and records origin, ancestry, and provider-versus-normalized hashes. Replay and evaluation issue `NO_TRADE` when an imputed bar touches a required candidate dependency and never use an imputed bar as an executable or outcome mark. DIA now provider-validates this transport boundary within every frozen limit. Preserve the earlier failed receipts and the final success; do not overwrite historical capture evidence when retrying.

The exact July 20 dataset is valid but empty: zero observations and four no-candidate sessions. That is a successful denominator-preserving result, not a reason to invent a row or force evaluation. It caused no model mutation, promotion, evaluation, or order and supports no edge claim.

For July 21, the observed SPY provider response included one extra bar beginning exactly at official close. The revised half-open behavior is provider-revalidated by replay fixture SHA-256 `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and manifest SHA-256 `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c`: 390 bars were accepted from 391 provider-response bars, the single `2026-07-21T20:00:00Z` close-start bar was excluded and receipted, and 1,606,132 raw quotes yielded 4,680 selected quotes and 5,843 replay events. Provider writes and orders were zero. Preserve the immediately prior failed-safe artifact: it was correctly discarded because a frozen capture implementation file changed during its long provider read, not because of a provider/data defect.

Observe the current official session counterfactually:

```powershell
python -m alpaca_bot.cli shadow --symbol SPY --feed iex --duration-seconds 900 --max-polls 300 --poll-seconds 1 --max-events 25000
```

This command remains blocked before client construction unless the local rotation acknowledgement is true and rotated Alpaca credentials are present. It requests the fixed-origin official calendar first. If the date is closed or current time is outside the official regular session, it records a bounded inactive terminal result and makes no market-data request. During the session it uses fixed-origin GET-only bar/quote adapters, explicit `iex` or entitled `sip`, causal features, and the production strategy/risk/intent path against a fixed counterfactual account snapshot. It has no broker/executor dependency, retains `NO_TRADE` authority, submits zero orders, performs zero provider writes, and persists a sanitized result under `runtime/live-shadow/latest_status.json` for the dashboard.

The adapter and composition contracts have network-free test proof. Alpaca enrollment/preflight and the validation-only lifecycle now have regular-session provider proof, including current IEX REST/stream freshness. The standalone shadow command itself has not completed a full regular-hours provider run. Its first such run must verify calendar/session identity, selected feed entitlement, quote freshness/latency, capture bounds, terminal reason, invariant checks, and zero-write/zero-order fields. Do not reinterpret a completed shadow or the plumbing lifecycle as strategy edge.

Paper preflight is separate:

```powershell
python -m alpaca_bot.cli paper-preflight --profile smoke --symbol SPY --stream-ttl-seconds 5
python -m alpaca_bot.cli paper-preflight --profile canary --symbol SPY --stream-ttl-seconds 5
```

With rotated credentials and an enrolled account, preflight reads sanitized paper truth for account identity/status/cash, broker clock, official calendar, all four allowlisted ETF assets, fresh IEX REST data, IEX WebSocket, paper `trade_updates`, open orders, positions, local unresolved intents, SQLite integrity, freeze state, writer-lease availability, and startup REST reconciliation. It submits nothing. Every gate must pass during the regular session before it records the five-minute validation receipt.

The smoke profile belongs only to the isolated broker-plumbing procedure.  The
autonomous phase runner always uses the canary profile.  Canary additionally
requires the dedicated account assertion, content-verified frozen Strategy V1
manifest and hashes, exact V8 `PAPER_CANARY` policy hash, current reconciled
risk-budget snapshot, valid unchanged-or-decreased optional capital ceiling,
and offline derivation that the live Alpaca host is unreachable.  The report
publishes sanitized hashes and state labels, not the full account ID or account
balances.  An invalid optional capital ceiling blocks before broker-client
construction.

Read-only shadow evidence is persisted independently and does not flip any paper gate. A preflight receipt also is not order authority; it is one input to the separately signed validation command.

## 5. Paper lifecycle boundary

The legacy generic strategy entry points remain safe zero-submit blockers:

```powershell
python -m alpaca_bot.cli paper-smoke --symbol SPY --ttl-seconds 300
python -m alpaca_bot.cli paper-canary --symbol SPY --ttl-seconds 900
python -m alpaca_bot.cli paper-bounded --symbol SPY --ttl-seconds 1800
```

The separate autonomy service, production phase runner, Strategy V1 proof authority, session engine, and exact-owner recovery are implemented and network-free tested in front of the validated executor. The six generated tasks are installed and bootstrapped on this host, but installation proves scheduling only: no complete open-session autonomous lifecycle has yet been observed. Every paper action still requires the fixed paper endpoint, deterministic Strategy V1 authority, fresh data, percentage-risk approval, lease, ownership, and reconciliation gates. Do not infer an order, an edge, or full-autonomy proof from code presence, task installation, credential-rotation attestation, or the historical validation run.

After bootstrap, autonomy does **not** rerun the broker-plumbing lifecycle.  A
fresh GET-only canary preflight is paired with the argument-free local verifier:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-verify-preserved-validation
```

The verifier is pinned in code to
`pval_20260721T135314Z_09802ddd8d06` and exact tracked artifact hashes.  It
cross-checks those immutable reports against the three terminal private-ledger
intents, hashed broker identities, dedicated account fingerprint, flat owned
quantity, clear reconciliation state, and database integrity.  It creates zero
broker clients, submits zero orders, and cannot accept a caller-supplied report,
path, or run ID.  It is not current broker proof by itself; the production phase
runner trusts it only in the same workflow as the fresh canary preflight.

The execution-plumbing test remains a separate, explicitly confirmed mutation path:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-validate-execution --symbol SPY --max-notional 10 --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_PATH_VALIDATION_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id <run-id-from-prior-command> --env-file .env
```

Run those as separate processes immediately after a passing smoke preflight. The first command acquires the writer lease and internal short-lived arm, uses deterministic owned intents, confirms lifecycle states through both stream and REST, and performs exact-owner recovery only. It deliberately returns `NOT_YET_REVALIDATED` even when flat. The second command is read-only, requires a different process ID, and may mark the path validated only after terminal intent states, zero open orders, zero positions, zero unresolved intent, matching account identity, and database integrity all pass. No arm/signing secret is printed or accepted as a CLI argument. Read `PAPER_EXECUTION_VALIDATION.md` before use.

This procedure is provider-validated for run `pval_20260721T135314Z_09802ddd8d06`: the owned nonmarketable probe canceled, the `$10` SPY entry filled, the exact owned exit filled, and a different process reconciled the run against a flat account with zero open orders and zero unresolved intents. No unowned object was modified.

The explicit mutation and restart commands remain manual, separately confirmed
tools.  They are absent from the autonomous production workflow allowlist and
must not be rerun merely to activate the already preserved provider baseline.

### Exceptional owner-recovery continuation

If and only if a validation run fails safe after a fill and leaves one durably recorded, uniquely attributable owned position, use the incident-only continuation below:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-validate-recover-owned --run-id <failed-validation-run-id> --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_OWNER_RECOVERY_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id <failed-validation-run-id> --env-file .env
```

Do not run this proactively and do not use it for a manual/unowned position. The command independently requires the enrolled dedicated account, exact failed validation markers, matching local fill-ledger and broker quantity, no order/ownership conflict, unchanged broker truth, fresh regular-session quote, bounded exposure, and the exact confirmation. It cannot create a probe or entry and may submit only the exact owned exit. Any mismatch freezes again without account-wide cancellation or liquidation.

The validated run required this path after the original process stopped with `OwnershipViolation` before creating its exit intent. Recovery exited exactly `0.013410331` SPY and the subsequent restart proof passed. Earlier provider testing also found the Windows clock about two seconds behind Alpaca. The integration now permits at most five seconds of provider-ahead skew, preserves raw event timestamps, and rejects larger divergence. Restore reliable host time synchronization rather than widening that bound.

The legacy absolute V4 profiles remain compatibility and lifecycle-test controls only. The signed broker-plumbing lifecycle has a hard maximum `$25` notional and is isolated from Strategy V1. Ordinary strategy sizing uses the frozen V8 fixed-fractional stop-risk policy: initial `PAPER_CANARY` risks 0.10% of effective equity per trade, caps a position and total gross at 2%, caps total and cluster open risk at 0.10%, stops new entries at a 0.25% hard daily-loss threshold, and allows one position. Buying power is only a final availability cap with a 10% reserve. There is no margin fallback, shorting, extended-hours entry, overnight holding, or automatic scale-up; `PAPER_STANDARD` requires every preregistered machine gate.

## 6. Dashboard

```powershell
python -m alpaca_bot.cli dashboard --host 127.0.0.1 --port 8765
```

The CLI serves a sanitized, loopback-only, read-only operator view. It combines the safety lock and completion state, champion/challengers and failed gates, historical-capture classification/counts/hash, latest price-only/sentiment research metrics and cost scenarios, meta-dataset mature-observation/no-candidate counts, meta-training gates and sealed-test-versus-baseline metrics, replay/shadow decision funnel, feed/session/freshness fields when supplied by shadow evidence, scheduler jobs, reconciliation state, and the framework-draft queue. Unknown or absent evidence remains `UNKNOWN`/`NOT_RUN`. No order entry or CLI-enabled kill endpoint exists, and the dashboard is not a paper executor.

V11 implements an `/approvals` surface for `framework-change-draft-v1` records. The form requires the exact typed word `apply`, a per-process CSRF token, and a loopback Host; approval state and immutable receipts live under `runtime/brain/approvals/`, and the backend delegates to the same scratch-battery and post-battery applier pipeline as `tools/apply_draft.py`. Do not enable that browser submission backend in the installed runtime while section 9 remains in force: a runtime process may not write source or Git state. Review drafts on the page, then use the explicit operator-run terminal applier only after inspecting the complete diff and test transcript. The queue and receipts grant no broker or order authority.

## 7. Nightly and weekly scheduler mechanics

Supply the intended UTC schedule slot, and reuse the exact value on retries:

```powershell
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant> --fixture <immutable-session-1.json> --fixture <immutable-session-2.json> --dataset-id dataset_nightly_example
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --fixture tests\fixtures\replay_session.json --cycle-id cycle_weekly_example --trial-id trial_weekly_example --test-start 2026-07-01T00:00:00Z --test-end 2026-08-01T00:00:00Z
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --observations runtime\meta-training\datasets\dataset_nightly_example.jsonl --meta-cycle-id cycle_weekly_meta
```

The lease/fencing/idempotency engine is implemented and tested. The explicit CLI `nightly` command without fixtures returns a no-mature-label/no-mutation record; with chronological fixtures it finalizes one immutable dataset and returns `MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION`. Manual `alpaca_bot.cli nightly|weekly` scheduling remains unchanged and retains its standalone scheduler. The installed autonomy invoker additionally prepares missing inputs through the adjacent bounded GET-only transport described above and finalizes only after all fixed-universe evidence verifies. For autonomy-owned jobs, the outer service holds the sole durable research-lane lease and adjacent unscheduled `alpaca_bot.research_worker` executes only the broker-free body; this prevents the former nested scheduler from contending with its own outer lease.

Fresh unseeded slot `2026-07-22T03:59:46Z` completed with exactly one outer `scheduler_jobs` row. It finalized the verified four-fixture empty dataset and then reached the expected fail-closed `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` boundary, with zero broker clients and zero orders in the Nightly receipt. This revalidates scheduler plumbing only. Full autonomy remains `NOT_PROVEN`, adaptive champion remains `NO_TRADE`, strategy edge remains `NO_EDGE_CLAIM`, and live-money execution remains forbidden.

Weekly supports three bounded shapes:

1. `--fixture` plus explicit test bounds runs one preregistered multi-scenario research trial.
2. `--observations` runs exactly the fixed four logistic meta trials and writes a research-only candidate/report. Builder-produced datasets use the five fixed features by default; repeat `--feature` only for another separately preregistered compatible schema.
3. Supplying both groups runs the one research trial and four meta trials in the same slot and returns `WEEKLY_RESEARCH_AND_META_COMPLETED_NO_AUTOMATIC_PROMOTION`.

With neither input, weekly returns a no-dataset/no-trial record. The three explicit Weekly shapes persist every attempt and make zero provider calls; the installed Nightly preparer may make bounded GET-only market-data reads. Both submit zero orders and cannot register, stage, or promote a challenger. Reuse the exact `--as-of` value for retries so the stored result is returned instead of rebuilding a dataset or adding duplicate trials.

### Optional Windows Task Scheduler templates

The six-task autonomy set is installed and bootstrapped on this host; its content-addressed receipt and current fail-closed authority are documented in `WINDOWS_AUTONOMY.md`. The older `ops/run_nightly.ps1` and `ops/run_weekly.ps1` templates remain broker-neutral research helpers. Any scheduled data-backed invocation must use reviewed immutable evidence, explicit windows, a limited-privilege account, and the original stable slot for retries.

Never create an ad-hoc or unbounded credentialed executor schedule. Only the reviewed generated autonomy task set may invoke the gated phase runner after its one-time installation/acknowledgement boundary; the executor's independent lease, fixed paper endpoint, immutable strategy proof, ownership, and reconciliation gates remain mandatory.

## 8. Registry, promotion, and rollback

```powershell
python -m alpaca_bot.cli registry
python -m alpaca_bot.cli rollback --reason operator_request
```

Rollback immediately selects `NO_TRADE` under the exclusive, expiring promotion lease; it does not wait for off-hours. Activation and rollback couple pointer and audit changes through a recoverable durable transaction. If startup reports a malformed final lifecycle-journal record, keep the system stopped at `NO_TRADE` and repair only that proven torn tail from the durable pending transaction; do not delete or rewrite earlier audit history. Any later restoration requires separately fresh evidence.

Forward lifecycle transitions require an already registered immutable artifact and a receipt accepted by the configured trusted evidence authority:

```powershell
python -m alpaca_bot.cli promote --artifact-id <registered-id> --to shadow --evidence-receipt <verified-receipt.json>
```

Paper activation also requires `--activation-receipt <verified-snapshot.json>`. Earlier lifecycle events do not move the active paper pointer. No qualified challenger or qualifying activation evidence currently exists, adaptive-model authority remains `SHADOW_ONLY`, and the command fails closed today.

## 9. Source-control boundary

Runtime GitHub authority is `NONE`. No trading, research, scheduler, dashboard, or autonomy process may push, pull, merge, auto-merge, edit source, or write GitHub state. Development uses a separate private Git remote and an offline GitHub Actions workflow. Before every push, verify the tracked set excludes `.env`, `x application.txt`, `runtime/`, `logs/`, databases, keys, and credential material. CI carries no trading credentials, cannot construct credentialed broker clients, and cannot invoke paper or live trading commands.

## 10. Incident response

1. Stop the active process; no second writer may start while its lease is valid.
2. Preserve `submit_unknown`, freeze, and reconciliation evidence.
3. Query only by deterministic owned client ID after safe connectivity returns.
4. Never issue account-wide cancel or liquidation. Resolve manual/unrelated state separately.
5. Rotate credentials immediately if a value appears in console output, browser data, an artifact, or an unauthorized ACL.
6. If a failed validation run owns a proven residual position, prefer normal in-process cleanup. Use `paper-validate-recover-owned` only under the exact conditions in section 5 and follow it with fresh-process restart reconciliation.
7. Check host time synchronization after any future/stale timestamp anomaly; never widen the bounded skew envelope as a shortcut.
8. Rerun the narrow regression, full offline suite, static guard, replay, and the affected read-only integration before considering re-enablement.

The correct response to stale data, a halt, account mismatch, ownership conflict, provider redirect, registry tamper, impossible transition, or uncertain submit is a typed safe stop, never a bypass.

## 11. Ladder-evaluation receipts

After the merge window, make the first real evaluation a dry run against the retained local
session evidence, with a deliberate UTC instant. Review every missing-field reason and keep an
`INSUFFICIENT_EVIDENCE` / `NO_TRADE` result as-is; it is not permission to relax a gate.

```powershell
.\.venv\Scripts\python.exe -m alpaca_bot.cli ladder-evaluate --evidence-root runtime\autonomy\session_evidence --receipts-root runtime\autonomy\ladder_receipts --evaluated-at <UTC> --dry-run
```

For the routine append, repeat the reviewed command without `--dry-run` and retain the immutable
receipt. The dashboard's Advancement evidence card shows only the verified decision, age, and
hash prefix; the status monitor's linked detailed view shows the same read-only projection. It
does not alter runtime health or authorization.

## 12. Soak, clock-skew, and path evidence

During an eligible open session, assemble the evidence-only soak report, then inspect it before
claiming either backlog item is satisfied. It records no provider proof or strategy result by
itself. Publish clock-skew status only from already-captured local evidence; do not widen its
five-second bound. Run the path audit report-only first.

```powershell
.\.venv\Scripts\python.exe tools\soak_report.py --state-root runtime --output runtime\autonomy\soak-evidence.json
.\.venv\Scripts\python.exe -m alpaca_bot.clock_skew_monitor --state-root runtime --output-root runtime\autonomy\clock-skew-status
.\.venv\Scripts\python.exe tools\runtime_path_audit.py --state-root runtime
```

Repair is exceptional: stop writers under the existing procedure, make and verify a manual copy,
then run only against that copy with `--repair --acknowledge-manual-backup-taken`. For different
copies, provide the exact reviewed `--keep` path. Never repair the active runtime in place.

## 13. Coverage-baseline discipline

`tools\coverage_gate.py --update-baseline` is an intentional, reviewed baseline update, not a
routine green-making command. Run the full offline suite first, capture its output, inspect all
module changes, and commit the content-addressed baseline only when it reflects deliberate new
coverage. A failed or absent baseline remains a documented follow-up; do not lower a threshold.

## 14. Fixture manifests

For fixture populations that exceed bounded argv transport, build and retain the exact manifest,
then pass it with `--fixture-manifest` to the supported offline research, dataset, nightly, or
weekly command. The manifest binds paths, sizes, and SHA-256s; a changed entry rejects the whole
input rather than truncating it.

```powershell
.\.venv\Scripts\python.exe tools\build_fixture_manifest.py --fixture-root runtime\research\fixtures --output runtime\research\fixture-input-manifests\operator.json
.\.venv\Scripts\python.exe -m alpaca_bot.cli nightly --as-of <UTC> --fixture-manifest runtime\research\fixture-input-manifests\operator.json --dataset-id <id>
```
