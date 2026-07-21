# Alpaca Adaptive Paper Bot V4

This directory now contains a deterministic, bounded **paper-only** safety and research kernel. It has no live-trading mode and makes no profitability claim.

Current execution label: **`PAPER_EXECUTION_PATH_VALIDATED`**; **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**. Provider run `pval_20260721T135314Z_09802ddd8d06` proved the fixed paper path through owned submit, acknowledge, probe cancel, bounded entry fill, exact-owner exit, and fresh-process restart reconciliation. That validation snapshot ended flat with zero open orders, zero unresolved intents, and zero unowned modifications; it is not a current broker query. That is broker-plumbing proof, not strategy proof. Deterministic policy `ORB_30M_EXPIRY_5M_V1` is frozen and preregistered. Adaptive-model authority remains `SHADOW_ONLY`, the registry champion remains `NO_TRADE`, and no edge is claimed. Autonomous paper order authority is disabled until the separate exact one-time bootstrap receipt, installed-task evidence, and all machine gates exist. **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**; **POST-REBUILD PAPER EXECUTION: VALIDATED**; **STRATEGY EDGE: NO_EDGE_CLAIM**; **LIVE-MONEY EXECUTION: STRUCTURALLY_FORBIDDEN.** Sanitized evidence is in `artifacts/audits/historical_paper_execution_baseline.md` and `artifacts/audits/post_rebuild_paper_lifecycle.*`.

## Non-negotiable safety boundary

- The only permitted trading origin is the exact Alpaca paper endpoint.
- There is no live mode, generic broker URL, endpoint override, or account-wide cancel/liquidate operation.
- The public Alpaca client is read-only. Mutation transport is private, capability-gated, and accepts only a one-time durable executor dispatch proof.
- Only persisted, approved, bot-owned intents may reach that transport. Ambiguous submissions reconcile by deterministic client ID before retry.
- Paper profiles are long-only, cash-bounded, regular-hours-only, single-symbol runs on one of `SPY`, `QQQ`, `IWM`, or `DIA`.
- Sentiment is hostile input. In the current `SHADOW_ONLY` policy it records an `ABSTAIN`/factor-1 counterfactual only; it cannot alter or originate a candidate. A future promoted policy could only veto or reduce.
- Models cannot modify source, prompts, dependencies, strategy families, risk limits, endpoints, or deployment policy. `NO_TRADE` remains the fail-closed fallback; deterministic Strategy V1 and adaptive-model authority are reported separately.

## What is validated now

```text
immutable fixture events -> deterministic ORB strategy
                         -> production FixedRiskEngine
                         -> production intent builder
                         -> deterministic simulated execution

one or more immutable sessions -> optimistic/base/stressed/severe research
                               -> append-only trial + hashed report
mature causal observations -> fixed-grid bounded logistic overlay + report

official Alpaca calendar + GET-only bars/quotes
                         -> bounded counterfactual live shadow
                         -> sanitized market/research dashboard state

durable store -> intent/outbox/state machine/ownership ledger
              -> fake broker fault injection and reconciliation tests

fresh paper preflight -> owned probe submit/cancel -> bounded entry fill
                      -> exact-owner exit -> fresh-process reconciliation

immutable JSON artifacts + registered trusted evidence
              -> leased lifecycle gates -> future-run pointer or NO_TRADE
```

The offline replay and research engine use the production strategy, risk evaluator, and intent builder. The read-only Alpaca adapters and bounded live-shadow engine share that price/risk path and have network-free contract tests. The fixed `AlpacaPaperExecutionAdapter`, bounded paper trade-update/IEX observers, startup reconciliation, signed validation authority, owner-scoped submit/cancel/entry/exit lifecycle, TTL checks, and restart reporting are contract-tested and now have one bounded provider lifecycle proof. Regular-session preflight passed; the probe canceled, the `$10` SPY entry filled, the exact owned quantity exited, and a different process reconciled terminal local state against a flat paper account. This does not prove a standalone full-session shadow run, unattended reliability, or strategy edge.

The v3 `capture-history` command and `HistoricalFixtureCapture` library compose GET-only Alpaca calendar/data adapters for one completed official session and one allowlisted symbol. Historical capture is deliberately **IEX-only**: SIP is not advertised because its raw quote volume can exceed the bounded capture envelope. Full-session one-minute bars use `adjustment=raw` to match raw quotes; five-second quote buckets cover the full official regular session so a first qualifying post-range bar later in the day is not silently lost. Features use the shared causal rolling-five implementation over closed-bar prefixes and retain every source event ID and source-record hash. Capture schema `alpaca-historical-capture-v3` and availability assumption `historical-reconstruction-fixed-latency-v3` are recorded in the content-addressed fixture/manifest pair. Because a later download does not reveal the original real-time delivery moment, the manifest remains `HISTORICAL_RECONSTRUCTION_ONLY`. The path is offline contract-tested but has not been run against Alpaca; its output is not live, paper, fill, or promotion proof by itself.

## Setup

PowerShell, from the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --requirement requirements.lock
if (-not (Test-Path -LiteralPath .env)) { Copy-Item .env.example .env }
```

Do not copy old credential values. For the current operator, provider-side rotation is **`USER_CONFIRMED`** and the credential-rotation attestation was explicitly authorized; the software cannot independently prove provider-side revocation. That attestation is not the separate autonomous-paper acknowledgement `ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS`, which is currently absent. New installations must keep `AAB4_CREDENTIALS_ROTATED=false` until rotation is genuinely complete.

## Offline commands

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
python -m alpaca_bot.cli dashboard --host 127.0.0.1 --port 8765
```

Fixture shadow is an offline counterfactual and reports `historical_replay`; it is not presented as live-data shadow. `research` preregisters one bounded trial, appends the attempt before its result, evaluates every declared execution-cost scenario using later immutable market observations, and writes content-addressed reports under the ignored runtime state. Repeat `--fixture` to supply multiple sessions. An optional `--sentiment-decisions` file must use the strict causal overlay schema; omitting it runs the price-only control. Paper fills are never alpha labels.

`build-meta-dataset` converts strictly chronological immutable sessions into trainer-compatible canonical JSONL. It reuses the price-only strategy and base cost path, freezes five point-in-time numeric features, rejects duplicate/out-of-order sessions or outcomes that have not matured by `--as-of`, records market-data lineage, and never reads broker fills. Complete zero-candidate sessions are retained in the dataset summary as `no_candidate_session_count` without inventing a training row; more than one candidate in a session is rejected. This prevents selecting only trade days. The output is immutable: a different dataset cannot overwrite the same `--dataset-id`.

`train-meta` consumes that strict causal JSONL (or another observation file with a preregistered schema), applies purged chronological splits and train-only normalization, evaluates the fixed four-trial logistic grid, and writes an immutable `ACCEPT`/`VETO`/`REDUCE`/`ABSTAIN` research overlay plus report. Repeat `--feature` for every feature in the preregistered schema. Minimum row/class/split gates remain explicit; insufficient evidence cannot become an active overlay. The command has no network or broker authority. Any automatic lifecycle progression is a separate durable governance operation that requires independently verified, content-addressed machine evidence.

The dashboard is a loopback-only, read-only operator view. It renders the safety state, champion/challengers and failed gates, historical-capture classification/counts/hash, latest research metrics and cost scenarios, price-only versus sentiment evidence, meta-dataset maturity/no-candidate counts, meta-training gates/test-versus-baseline metrics, replay/decision funnel, feed/session/freshness state when available, scheduler history, and reconciliation status. Missing evidence is shown as `UNKNOWN` or `NOT_RUN`; the dashboard is not a live executor console and has no order-entry action.

The broker-neutral research scheduler mechanics can also be exercised safely:

```powershell
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant> --fixture <immutable-session-1.json> --fixture <immutable-session-2.json> --dataset-id dataset_nightly_example
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --fixture tests\fixtures\replay_session.json --cycle-id cycle_weekly_example --trial-id trial_weekly_example --test-start 2026-07-01T00:00:00Z --test-end 2026-08-01T00:00:00Z
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --observations runtime\meta-training\datasets\dataset_nightly_example.jsonl --meta-cycle-id cycle_weekly_meta
```

Retries must reuse the same `--as-of` value. Nightly without fixtures records a no-mature-label result; nightly with strictly chronological fixtures finalizes one immutable meta-training dataset in the leased job slot. Weekly can run the one-trial multi-scenario research evaluation from `--fixture`, train exactly the fixed four bounded meta trials from `--observations`, or do both in the same idempotent slot. Builder-produced observations use the fixed five-feature schema by default; repeat `--feature` only for a separately preregistered compatible schema. Weekly creates research evidence/candidate artifacts and makes zero provider calls. A separate fixed-gate governance controller may advance or demote immutable artifacts automatically only when all trusted evidence gates pass; it cannot grant itself missing evidence or broker authority. With neither fixtures nor observations the job records a no-dataset/no-trial result. Reusing the same schedule slot returns the stored result rather than rebuilding data or duplicating trials.

## Registry operations

```powershell
python -m alpaca_bot.cli registry
python -m alpaca_bot.cli rollback --reason operator_request
```

`registry` reads the ignored runtime registry pointer; the baseline and current pointer are `NO_TRADE`, while adaptive-model execution authority is separately `SHADOW_ONLY`. Forward promotion is fail-closed unless a challenger is already registered and every trusted, content-addressed evidence gate passes. The low-level transition command is:

```powershell
python -m alpaca_bot.cli promote --artifact-id <registered-id> --to shadow --evidence-receipt <verified-receipt.json>
```

Paper activation additionally requires `--activation-receipt <verified-snapshot.json>`. This repository currently has no qualified challenger or qualifying activation evidence, so no forward promotion is available.

## Credentialed commands and provider boundaries

After genuine provider-side rotation, a completed historical session can be captured as immutable research input without constructing a broker or executor:

```powershell
python -m alpaca_bot.cli capture-history --date YYYY-MM-DD --symbol SPY --feed iex --scenario base --seed 17 --deadline-seconds 300 --env-file .env
```

The command is rotation-gated before lazy adapter construction and accepts only `--feed iex`. It uses official-calendar and historical bar/quote GETs only, requires complete raw one-minute bars for the session, and deterministically bounds full-session quotes with five-second buckets and a fixed cap. The shared causal feature function and full source lineage make the captured replay path match live-shadow feature semantics. It writes a content-addressed fixture/manifest pair under `runtime/research/fixtures/` plus `runtime/research/latest_capture.json`. Provider writes and orders are zero. The first fully closed post-range bar that passes the fixed breakout, rolling-volume, and regime gates anchors the sole preregistered opportunity for that symbol/session; later bars cannot substitute a more favorable setup, refresh its frozen inputs, or restart its five-minute expiry, although a later causal quote may satisfy decision-grade spread/freshness before exact expiry.

The bounded read-only Alpaca shadow can observe one allowlisted ETF without constructing a broker or executor:

```powershell
python -m alpaca_bot.cli shadow --symbol SPY --feed iex --duration-seconds 900 --max-polls 300 --poll-seconds 1 --max-events 25000
```

The command loads the official Alpaca calendar first. Outside the regular session it stops without requesting market data; during the session it uses only fixed-origin GET adapters for bars/quotes, derives causal features, and creates broker-neutral counterfactual order plans. It persists sanitized terminal/freshness evidence for the dashboard. Shadow constructs zero broker clients, order intents, client order IDs, submissions, cancellations, replacements, or position mutations; an entitled `sip` feed must be selected explicitly. Regular-session validation proved current IEX REST/stream freshness in the plumbing context, but a complete standalone provider shadow session is still separate evidence.

A truthful dedicated-account assertion may then perform the one allowed enrollment query:

```powershell
python -m alpaca_bot.cli --state-root runtime enroll-paper-account --read-only --dedicated --env-file .env
```

The full account ID is stored only in the ignored, ACL-hardened runtime database; output contains only a suffix and hash. Restart afterward. Read-only preflight is then:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-preflight --profile smoke --symbol SPY --stream-ttl-seconds 5 --env-file .env
```

Preflight reads the exact account, broker clock, official calendar, all four ETF assets, IEX REST quote, IEX WebSocket, paper `trade_updates` WebSocket, open orders, positions, local database integrity, writer lease availability, and REST reconciliation state. A passing result creates a short-lived sanitized receipt but no order authority. The separate execution-plumbing-only lifecycle is:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-validate-execution --symbol SPY --max-notional 10 --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_PATH_VALIDATION_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id <run-id-from-prior-command> --env-file .env
```

The first command requires the fresh preflight receipt, creates its lease and arm internally, persists every deterministic owned intent before mutation, observes each lifecycle through both `trade_updates` and REST, and permits only exact-owner cleanup. It returns flat but keeps the status unvalidated until the second command runs in a new process and proves terminal local state plus a flat paper account. No arm or signing secret is printed or accepted from the command line.

The provider-backed lifecycle is now validated for run `pval_20260721T135314Z_09802ddd8d06`. It exposed two fail-closed integration defects rather than hiding them: roughly two seconds of provider-ahead clock skew initially caused false future/stale rejection, and the successful entry process later stopped with `OwnershipViolation` before creating its exit. The time checks now permit only a bounded five-second provider-ahead skew. The exact durable SPY quantity was then closed through the incident-only recovery command, and restart reconciliation proved the account flat.

The recovery command is not a second way to initiate a lifecycle. It is accepted only for an already failed validation run with one uniquely attributable, unchanged owned position and exact confirmation; it may submit only that owned exit:

```powershell
python -m alpaca_bot.cli --state-root runtime paper-validate-recover-owned --run-id <failed-validation-run-id> --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_OWNER_RECOVERY_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id <failed-validation-run-id> --env-file .env
```

It cannot adopt manual positions, create an entry, or cancel/liquidate account-wide. See the controlled procedure before using it.

The legacy generic strategy commands remain explicit zero-submit blockers:

```powershell
python -m alpaca_bot.cli paper-smoke --symbol SPY --ttl-seconds 300
python -m alpaca_bot.cli paper-canary --symbol SPY --ttl-seconds 900
python -m alpaca_bot.cli paper-bounded --symbol SPY --ttl-seconds 1800
```

The separate production autonomy phase runner, frozen-candidate proof authority, deterministic session engine, and exact-owner recovery path are implemented and network-free tested in front of the validated executor. They are not currently active: the generated Windows task set is not installed, the exact one-time autonomous-paper acknowledgement is absent, and no installed-runtime lifecycle evidence exists. The existing local pre-V8 autonomy state now fails closed as `BLOCKED_SAFELY` because it is not bound to the new V8 policy; paper-order authority remains disabled and no autonomous strategy order is evidenced. These autonomy-local readiness fields do not replace the separate historical broker-plumbing result `PAPER_EXECUTION_PATH_VALIDATED`. See [the Windows autonomy boundary](docs/WINDOWS_AUTONOMY.md).

The maximum `$25` notional is isolated to the explicitly signed broker-plumbing lifecycle command; it is not Strategy V1 sizing. The human-preregistered V8 policy uses fixed-fractional stop risk against account equity. Its initial `PAPER_CANARY` stage is 0.10% risk per trade, 2% per-position and total-gross caps, 0.10% total/cluster open-risk caps, a 0.25% hard daily-loss gate, and one position. `PAPER_STANDARD` remains a later machine-gated stage. The exact policy is frozen, but runtime paper authority remains disabled until the one-time bootstrap, installed-task, fresh risk-snapshot, reconciliation, and all other fixed gates pass.

See [the controlled validation procedure](docs/PAPER_EXECUTION_VALIDATION.md), [the operations runbook](docs/OPERATIONS_RUNBOOK.md), and [known limitations](docs/KNOWN_LIMITATIONS.md).

`PAPER_EXECUTION_PATH_VALIDATED` and `STRATEGY_EDGE_VALIDATED` are independent gates. Once the static, rotation, account, read-only provider, integration, and paper-only preflight gates pass, a tiny owner-scoped lifecycle may revalidate submit/acknowledge/fill-or-cancel/exit/restart/reconciliation without waiting for the chronological research minimum. That plumbing proof does not promote a strategy: deterministic policy remains `ORB_30M_EXPIRY_5M_V1`, adaptive-model authority remains `SHADOW_ONLY`, the registry champion remains `NO_TRADE`, and edge status remains `NO_EDGE_CLAIM`.

## Source-control authority

Runtime GitHub authority is **`NONE`**. Trading, research, scheduler, dashboard, and runtime processes cannot push, pull, merge, auto-merge, modify source, or write GitHub state. `.gitignore` excludes credentials, private application text, keys, logs, runtime state, and databases. Development source control is a separate private GitHub repository with an offline, credential-free CI definition on the V8 feature branch; the running bot receives no GitHub token or source-update authority.

## Evidence

- Baseline hashes: `artifacts/baseline/source_inventory.json`
- Input-manifest verification: `artifacts/audits/input_manifest_verification.json`
- Sealed pre-change security scan: `artifacts/audits/prechange_security_scan.json`
- Final offline verification: `artifacts/audits/offline_verification.json`
- Historical paper execution baseline: `artifacts/audits/historical_paper_execution_baseline.md`
- Post-rebuild paper lifecycle status: `artifacts/audits/post_rebuild_paper_lifecycle.md`
- Trial registry: `artifacts/experiments/initial_registry.json`
- Price-only versus sentiment result: `artifacts/experiments/price_vs_sentiment.json`
- Baseline champion: `artifacts/models/champion.json`
- Validated provider lifecycle: `artifacts/audits/post_rebuild_paper_lifecycle.md` and `.json`
- Reconciliation status: `artifacts/reconciliation/offline_status.json`
- Detailed audit, architecture, research, and operations records: `docs/`

Command-produced evidence is kept outside the static baseline under the ignored state root: `runtime/research/`, `runtime/meta-training/`, `runtime/replay/`, `runtime/live-shadow/`, and `runtime/scheduler.sqlite3`. These files report what actually ran; absent files remain `NOT_RUN` on the dashboard.

Historical local logs are private migration evidence and are excluded from training. Paper fills are never alpha-training labels.
