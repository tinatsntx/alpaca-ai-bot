# Alpaca Adaptive Paper Bot V4

This directory now contains a deterministic, bounded **paper-only** safety and research kernel. It has no live-trading mode and makes no profitability claim.

Current execution label: **`DETERMINISTIC_CANARY_READY`**; **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**. Provider run `pval_20260721T135314Z_09802ddd8d06` proved the fixed paper path through owned submit, acknowledge, probe cancel, bounded entry fill, exact-owner exit, and fresh-process restart reconciliation. That validation snapshot ended flat with zero open orders, zero unresolved intents, and zero unowned modifications; it is not a current broker query. That is broker-plumbing proof, not strategy proof. The six Windows tasks are installed and enabled, the exact paper-only bootstrap is acknowledged, and the active session-worker lifecycle was observed from 2026-07-24 through 2026-07-27, including completed autonomous sessions. Deterministic policy `ORB_30M_EXPIRY_5M_V1` is frozen and preregistered. Adaptive-model authority remains `SHADOW_ONLY`, the adaptive champion remains `NO_TRADE`, and no edge is claimed. **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**; **POST-REBUILD PAPER EXECUTION: VALIDATED**; **OPEN-SESSION AUTONOMOUS SOAK: OBSERVED WITH NO EDGE CLAIM**; **STRATEGY EDGE: NO_EDGE_CLAIM**; **LIVE-MONEY EXECUTION: STRUCTURALLY_FORBIDDEN.** Sanitized evidence is in `artifacts/audits/historical_paper_execution_baseline.md`, `artifacts/audits/post_rebuild_paper_lifecycle.*`, and `runtime/autonomy/V9_RUNTIME_ACTIVATION_REPORT.md`.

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

installed Session task -> typed preflight/validation transitions
                       -> one continuously supervised session worker
installed Watchdog task -> health check/recovery + live loopback dashboard

verified IEX fixture/manifest pairs -> automatic nightly label dataset
                                    -> automatic weekly research/meta inputs
immutable replay journals -> descriptive evaluation bundle + NO_EDGE_CLAIM
```

The offline replay and research engine use the production strategy, risk evaluator, and intent builder. The read-only Alpaca adapters and bounded live-shadow engine share that price/risk path and have network-free contract tests. The fixed `AlpacaPaperExecutionAdapter`, bounded paper trade-update/IEX observers, startup reconciliation, signed validation authority, owner-scoped submit/cancel/entry/exit lifecycle, TTL checks, and restart reporting are contract-tested and now have one bounded provider lifecycle proof. Regular-session preflight passed; the probe canceled, the `$10` SPY entry filled, the exact owned quantity exited, and a different process reconciled terminal local state against a flat paper account. The installed runtime adds a continuous fenced Session worker, bounded watchdog takeover, a continuously refreshed loopback dashboard, a production-wired BAR-only hybrid IEX/REST session-data coordinator, automatic read-only research input preparation, and cached content-addressed Weekly evaluation publication. Those additions are code- and offline-test-proven; the current installed evidence is closed-market only and does not yet prove a full open-session unattended soak, a provider-backed hybrid stream/reconnect cycle, natural strategy entry/exit, next-session resumption, or strategy edge.

The manual v3 `python -m alpaca_bot.cli capture-history` command and `HistoricalFixtureCapture` library remain the immutable legacy capture path for one completed official session and one allowlisted symbol. They compose GET-only Alpaca calendar/data adapters and deliberately accept only IEX: SIP is not advertised because its raw quote volume can exceed the legacy bounded capture envelope. Full-session one-minute bars use `adjustment=raw` to match raw quotes; five-second quote buckets cover the full official regular session so a first qualifying post-range bar later in the day is not silently lost. Features use the shared causal rolling-five implementation over closed-bar prefixes and retain every selected source event ID and source-record hash. Capture schema `alpaca-historical-capture-v3` and availability assumption `historical-reconstruction-fixed-latency-v3` are recorded in the content-addressed fixture/manifest pair. Because a later download does not reveal the original real-time delivery moment, the manifest remains `HISTORICAL_RECONSTRUCTION_ONLY`.

The installed Nightly acquisition path is an adjacent scalable transport, not a modification of that legacy command or its v3 fixture semantics. Its fixed internal workflow name remains `capture-history`, but the autonomy invoker dispatches `alpaca_bot.scalable_historical_capture`: bars and final replay construction still delegate to the frozen v3 implementation, while full-session IEX quotes are fetched in contiguous 30-minute GET-only chunks and reduced incrementally to the same five-second selection. One shared 15-minute (`900`-second) deadline applies per symbol across calendar, bars, and every quote chunk; it is not a separate deadline for each chunk. The extended manifest records the capture implementation hashes, raw provider page/count totals and raw record-hash-sequence digest, plus a hashed list of exact per-chunk bounds, pages, provider/accepted/duplicate/excluded/selected counts, and accepted-record digests. It does not retain or expose raw provider payloads, and it does not describe the five-second selected stream as the complete raw stream.

The completed 2026-07-20 backfill now verifies one content-addressed IEX fixture for every fixed-universe symbol. SPY preserves the contiguous v3 bar path with 390 observed provider bars. QQQ and IWM use the adjacent scalable format with 385 observed plus 5 imputed bars and 389 observed plus 1 imputed bar, respectively. DIA provides the broad provider-backed normalization case: 283 observed plus 107 causally imputed bars, with a maximum consecutive run of 6 and an imputed fraction of 27.43%. All four normalize to the 390 official regular-session minutes. The completed capture receipt and fixture manifests report `target_complete=true`, `capture_failure=false`, and zero provider writes, broker clients, order intents, client order IDs, cancellations, submissions, or position mutations.

The adjacent transport's bounded causal normalization contract fails closed when the opening minute is absent or when absences exceed 120 total, 10 consecutive, or 30% of the official session. Every allowed interval records a prior-close OHLC/zero-volume continuity bar only after a fixed 60-second absence-confirmation delay, with observed-versus-imputed origin, immediate and root ancestry, per-interval hashes, and provider-versus-normalized hash sequences. A derived record is never evidence that no market trade occurred. Features whose source window touches an imputed bar are omitted; replay/evaluation records explicit `NO_TRADE` when an imputed bar touches a required candidate dependency, and no imputed bar may supply an executable or outcome mark. The July 20 DIA fixture demonstrates this provider path within all frozen bounds. None of this is strategy-edge evidence.

A separate July 21 SPY provider response included an extra minute bar whose interval began exactly at the official close. That is an observed response-boundary behavior, not another strategy interval. Provider recapture now verifies the revised half-open behavior: 391 provider-response bars produced 390 accepted session bars, with the single `2026-07-21T20:00:00Z` close-start bar excluded and preserved in a hashed boundary receipt. The content-addressed replay fixture is SHA-256 `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7`; its manifest is SHA-256 `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c`. The accepted evidence contains 1,606,132 raw quotes, 4,680 selected quotes, and 5,843 replay events, with zero provider writes and zero orders. The immediately preceding attempt correctly failed safe and was discarded because a frozen capture implementation file changed while its long provider read was in progress; that integrity failure was not a provider or data defect.

## Setup

PowerShell, from the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --requirement requirements.lock
if (-not (Test-Path -LiteralPath .env)) { Copy-Item .env.example .env }
```

Do not copy old credential values. For the current operator, provider-side rotation is **`USER_CONFIRMED`** and the credential-rotation attestation was explicitly authorized; the software cannot independently prove provider-side revocation. The separate autonomous-paper acknowledgement `ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS` has now been recorded once for this installed paper-only runtime. It does not bypass fresh session, data, reconciliation, lease, ownership, or percentage-risk gates. New installations must keep `AAB4_CREDENTIALS_ROTATED=false` until rotation is genuinely complete and must perform their own explicit one-time acknowledgement.

## Offline commands

```powershell
python -m alpaca_bot.cli status
python -m unittest discover -s tests -v
python -m unittest test_connection.py test_x_sentiment.py -v
python -m alpaca_bot.static_guard
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
python -m alpaca_bot.cli shadow --fixture tests\fixtures\replay_session.json
python -m alpaca_bot.evolution demo --archive runtime\evolution --population 24 --survivors 6 --generations 10 --worlds 12 --workers 4 --seed 20260730
python -m alpaca_bot.evolution demo --archive runtime\evolution --fixture-root runtime\research\fixtures --as-of 2026-07-30T12:00:00Z --population 24 --survivors 6 --generations 10 --worlds 12 --workers 4 --seed 20260730
python -m alpaca_bot.cli research --fixture tests\fixtures\replay_session.json --cycle-id cycle_example --trial-id trial_example --test-start 2026-07-01T00:00:00Z --test-end 2026-08-01T00:00:00Z
python -m alpaca_bot.cli build-meta-dataset --fixture <immutable-session-1.json> --fixture <immutable-session-2.json> --dataset-id dataset_example --as-of <UTC-evidence-cutoff>
python -m alpaca_bot.cli train-meta --observations runtime\meta-training\datasets\dataset_example.jsonl --cycle-id cycle_meta_example --feature breakout_distance_bps --feature minutes_from_open --feature opening_range_width_bps --feature relative_volume --feature spread_bps --as-of <UTC-evidence-cutoff>
python -m alpaca_bot.cli dashboard --host 127.0.0.1 --port 8765
python -m alpaca_bot.cli ladder-evaluate --evidence-root runtime\autonomy\session_evidence --receipts-root runtime\autonomy\ladder_receipts --evaluated-at <UTC> --dry-run
python tools\build_fixture_manifest.py --fixture-root runtime\research\fixtures --output runtime\research\fixture-input-manifests\operator.json
python tools\coverage_gate.py
python tools\soak_report.py --state-root runtime --output runtime\autonomy\soak-evidence.json
python tools\runtime_path_audit.py --state-root runtime
python tools\backfill_history.py --state-root runtime --start-date 2026-03-02 --end-date 2026-08-19 --dry-run
```

Fixture shadow is an offline counterfactual and reports `historical_replay`; it is not presented as live-data shadow. `research` preregisters one bounded trial, appends the attempt before its result, evaluates every declared execution-cost scenario using later immutable market observations, and writes content-addressed reports under the ignored runtime state. Repeat `--fixture` to supply multiple sessions. An optional `--sentiment-decisions` file must use the strict causal overlay schema; omitting it runs the price-only control. Paper fills are never alpha labels.

`alpaca_bot.evolution` is this same bot's offline strategy-evolution lane, not
a second bot. It uses a deterministic multi-generation market-world arena to
cross and mutate only bounded declarative genomes. The default source is
built-in synthetic
TRAIN+VALIDATION mechanics data. `--fixture-root` selects verified historical
IEX reconstruction and requires an explicit timezone-aware `--as-of` evidence
cutoff. Historical holdout sessions stay sealed: the campaign receives no
holdout episodes or bars and reports only the immutable holdout commitment.

`--worlds`, `--workers`, `--generations`, `--population`, and `--survivors` are
bounded. Worker count changes scheduling only and cannot change campaign
identity. Each generation, world set, arena result, lineage record, structured
failure memory, and complete campaign is content-addressed and archived under
the selected `--archive` directory; use the ignored `runtime\evolution` path for
ordinary local runs. Reported fitness is after modeled trading costs and before
tax. Synthetic and reconstructed data prove mechanics only: descendants remain
`SHADOW_ONLY`, make no edge claim, submit no orders, receive no automatic
promotion, never open a broker or network client, and cannot modify source or
GitHub at runtime.

`build-meta-dataset` converts strictly chronological immutable sessions into trainer-compatible canonical JSONL. It reuses the price-only strategy and base cost path, freezes five point-in-time numeric features, rejects duplicate/out-of-order sessions or outcomes that have not matured by `--as-of`, records market-data lineage, and never reads broker fills. Complete zero-candidate sessions are retained in the dataset summary as `no_candidate_session_count` without inventing a training row; more than one candidate in a session is rejected. This prevents selecting only trade days. The output is immutable: a different dataset cannot overwrite the same `--dataset-id`.

`train-meta` consumes that strict causal JSONL (or another observation file with a preregistered schema), applies purged chronological splits and train-only normalization, evaluates the fixed four-trial logistic grid, and writes an immutable `ACCEPT`/`VETO`/`REDUCE`/`ABSTAIN` research overlay plus report. Repeat `--feature` for every feature in the preregistered schema. Minimum row/class/split gates remain explicit; insufficient evidence cannot become an active overlay. The command has no network or broker authority. Any automatic lifecycle progression is a separate durable governance operation that requires independently verified, content-addressed machine evidence.

The dashboard is a loopback-only operator view. The installed watchdog health-checks `127.0.0.1:8765` and starts the hidden `alpaca_bot.live_dashboard` process when it is absent. Each request rebuilds its view from sanitized local runtime artifacts; it does not retain a startup-only snapshot. It renders the safety state, champion/challengers and failed gates, historical-capture classification/counts/hash, latest research metrics and cost scenarios, meta-dataset/meta-training state, replay/decision funnel, feed/session/freshness state when available, scheduler history, and reconciliation status. Missing evidence is shown as `UNKNOWN` or `NOT_RUN`.

The V11 `/approvals` page also renders queued `framework-change-draft-v1` records and prior approval receipts from `runtime/brain/approvals/`. Its browser submission path requires an exact loopback Host and Origin, a per-process CSRF token, and the exact typed word `approve`. On Render, the worker dashboard remains permanently read-only. Its primary owner-only ChatGPT Site receives a fixed-origin, one-way sanitized status/draft relay; the SSH-forwarded local companion remains a diagnostic fallback. Both revalidate content-addressed drafts and can record immutable owner consent, but neither executes draft content, modifies source, writes Git state, pushes, deploys, or activates trading. Applying an approved finding remains a separate reviewed Codex release step. The dashboard is not an executor console and exposes no broker client, order entry, cancellation, liquidation, or kill control; see `docs/RENDER_OPERATOR_DASHBOARD.md`.

The ladder, manifest, coverage, soak, and path-audit commands above are evidence and hygiene
tools, not authorization. First ladder use is a reviewed dry run; only a separately reviewed
repeat without `--dry-run` persists its immutable receipt. Soak and clock-skew evidence must come
from a real retained runtime tree, and fixture manifests reject any altered input. The dashboard's
Advancement evidence section reports verified receipt summaries, clock-skew observation age and
breaches, and soak-report freshness without changing the GREEN/AMBER/RED lamp.

`tools\backfill_history.py` is an operator-run batch driver for the existing frozen capture
transport: it reads the official calendar once, skips every `(date, symbol)` pair that already
verifies, and delegates each remaining capture to `alpaca_bot.scalable_historical_capture`
(IEX-only, GET-only, `base`/`17`/`900`, rotation-gated) oldest-first with a pacing pause and an
append-only receipt JSONL under `runtime/research/backfill/`. It constructs no broker client,
submits no order, and never modifies or deletes existing fixtures; a failed fixture-tree
verification, an unusable child report, or exhaustion of the fixed fixture-directory entry bound
(1,024 files, about 511 symbol-sessions ever) stops it fail-closed. Review the `--dry-run` plan
first; captured history is reconstruction evidence only and never an edge, autonomy, or
promotion claim. Filling toward the entry bound eventually makes Nightly capture fail safe on
the same fixed bound; relieving that bound is a separate reviewed operator decision.

The broker-neutral research scheduler mechanics can also be exercised safely:

```powershell
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli nightly --as-of <stable-scheduled-UTC-instant> --fixture <immutable-session-1.json> --fixture <immutable-session-2.json> --dataset-id dataset_nightly_example
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant>
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --fixture tests\fixtures\replay_session.json --cycle-id cycle_weekly_example --trial-id trial_weekly_example --test-start 2026-07-01T00:00:00Z --test-end 2026-08-01T00:00:00Z
python -m alpaca_bot.cli weekly --as-of <stable-scheduled-UTC-instant> --observations runtime\meta-training\datasets\dataset_nightly_example.jsonl --meta-cycle-id cycle_weekly_meta
```

Retries must reuse the same `--as-of` value. Manual CLI use retains the explicit arguments above and its standalone scheduler. The installed autonomy path now prepares those arguments automatically: Nightly strictly discovers canonical content-addressed IEX fixture/manifest pairs, rejects links/tampering/duplicates/mixed Strategy V1 inputs, and, when evidence is missing, uses the adjacent 30-minute-chunked GET-only transport described above for each of the four fixed symbols. It then passes the exact verified chronological set to the existing label finalizer with a content-derived dataset ID. Weekly requires that latest dataset's exact bytes, hash, feature schema, cutoff, and fixture lineage before passing the same fixture population into the existing research and bounded meta workflows with content-derived cycle/trial IDs. Capture results are sanitized per symbol; missing or insufficient evidence stays durable and due. Automatic preparation has no broker/executor/order construction and cannot promote a model. The July 20 backfill now reports all four fixtures verified and `target_complete=true`. Its exact Nightly dataset is valid but intentionally empty: `observation_count=0`, `no_candidate_session_count=4`, and `DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES`. No candidate or training row was invented.

Autonomy-owned Nightly and Weekly work no longer nests a second scheduler inside the outer service lease. `AutonomyService` owns the durable research-lane slot and retry identity, then invokes the adjacent unscheduled `alpaca_bot.research_worker` for the broker-free job body. A fresh unseeded slot at `2026-07-22T03:59:46Z` completed with exactly one outer `scheduler_jobs` row, finalized the four-fixture empty dataset, and reached the expected fail-closed `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` boundary. Its Nightly receipt records zero broker clients and zero orders. This proves the former self-contention defect is fixed, not that full autonomy or strategy edge is proven: full autonomy remains `NOT_PROVEN`, `NO_TRADE` remains champion, `NO_EDGE_CLAIM` remains in force, and live-money execution remains forbidden.

The `evaluation_bundle` library and broker-free content-addressed `evaluation_runner` are implemented and offline-tested. They compare the exact frozen context strategy with `NO_TRADE`, session buy-and-hold, the price-only parent, 1,000 matched-hold random seeds, and simple mean reversion across fixed cost scenarios, and report latency/parameter sensitivity plus descriptive Gate 0/1 clauses. Weekly now publishes and re-verifies the exact evaluation input manifest, invokes the runner after its research/meta evidence passes, persists an immutable bundle plus integrity-checked latest pointer, and reuses the retained artifact when the same input-manifest hash and fixture lineage recur. Evaluation has zero provider, broker, executor, order, promotion, or live-money authority. The empty July 20 dataset caused no model mutation, evaluation, promotion, or order and supports no edge claim; the correct result remains `NO_TRADE` / `NO_EDGE_CLAIM`.

The current narrow trainer view is [`meta-dataset-v2`](docs/META_DATASET_SCHEMA_V2.md). The content-addressed Strategy V1 manifest keeps its original evaluation-schema document byte-frozen; V2 is an adjacent implementation addendum that adds exact context-arm/anchor parity and forbids imputed continuity bars from producing candidates, executions, outcomes, or labels.

The production Session factory now composes `ProductionSessionMarketDataCoordinator` around the fixed-origin REST source. Its stream is deliberately BAR-only on IEX for the frozen SPY/QQQ/IWM/DIA universe; official calendar and decision-grade quotes remain REST-only. Before the startup anchor exists, or whenever the stream is unready, stale, degraded, or terminal, bars retain fixed-origin REST authority with bounded bootstrap/reconnect repair. The coordinator publishes an atomic integrity-hashed local health pointer and is closed before its shared risk store. This production composition is offline-tested, but no installed open-session hybrid/reconnect soak or runtime market-health artifact has yet been observed.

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

This explicit command is the preserved legacy interface; its shown `300`-second manual deadline is not the installed Nightly transport's fixed 15-minute per-symbol deadline. The command is rotation-gated before lazy adapter construction and accepts only `--feed iex`. It uses official-calendar and historical bar/quote GETs only, requires complete raw one-minute bars for the session, and deterministically bounds full-session quotes with five-second buckets and a fixed cap. The shared causal feature function and selected-event lineage make the captured replay path match live-shadow feature semantics. It writes a content-addressed fixture/manifest pair under `runtime/research/fixtures/` plus `runtime/research/latest_capture.json`. Provider writes and orders are zero. The first fully closed post-range bar that passes the fixed breakout, rolling-volume, and regime gates anchors the sole preregistered opportunity for that symbol/session; later bars cannot substitute a more favorable setup, refresh its frozen inputs, or restart its five-minute expiry, although a later causal quote may satisfy decision-grade spread/freshness before exact expiry.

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

The separate production autonomy phase runner, frozen-candidate proof authority, deterministic session engine, and exact-owner recovery path are implemented and network-free tested in front of the validated executor. All six Windows tasks are installed and enabled, their content-addressed task/ACL receipt verifies, and the exact one-time paper-only bootstrap is complete. The installed watchdog advanced the controller to `READ_ONLY_PREFLIGHT`, persisted `OFFICIAL_SESSION_CLOSED`, refreshed its heartbeat, and submitted zero orders. In an eligible session, one Session invocation can advance the preparatory states and continue as a long-running fenced worker; a 45-second renewable lease and 60-second health bound allow the watchdog to recover a lost worker instead of acting as the primary five-minute trading loop. No open-session worker lease, natural autonomous entry/exit, or next-session resumption has yet been observed, so full autonomy remains `NOT_PROVEN` and paper-order authority is currently disabled. These autonomy-local readiness fields do not replace the separate historical broker-plumbing result `PAPER_EXECUTION_PATH_VALIDATED`. See [the Windows autonomy boundary](docs/WINDOWS_AUTONOMY.md) and [the 10x upgrade report](docs/TEN_X_UPGRADE_REPORT.md).

The maximum `$25` notional is isolated to the explicitly signed broker-plumbing lifecycle command; it is not Strategy V1 sizing. The human-preregistered V8 policy uses fixed-fractional stop risk against account equity. Its initial `PAPER_CANARY` stage is 0.10% risk per trade, 2% per-position and total-gross caps, 0.10% total/cluster open-risk caps, a 0.25% hard daily-loss gate, and one position. `PAPER_STANDARD` remains a later machine-gated stage. Installation and bootstrap are complete, but runtime paper authority remains disabled until a fresh eligible-session preflight, current causal risk snapshot and percentage-risk decision, reconciliation, worker lease, and every other fixed gate pass.

See [the controlled validation procedure](docs/PAPER_EXECUTION_VALIDATION.md), [the operations runbook](docs/OPERATIONS_RUNBOOK.md), and [known limitations](docs/KNOWN_LIMITATIONS.md).

`PAPER_EXECUTION_PATH_VALIDATED` and `STRATEGY_EDGE_VALIDATED` are independent gates. Once the static, rotation, account, read-only provider, integration, and paper-only preflight gates pass, a tiny owner-scoped lifecycle may revalidate submit/acknowledge/fill-or-cancel/exit/restart/reconciliation without waiting for the chronological research minimum. That plumbing proof does not promote a strategy: deterministic policy remains `ORB_30M_EXPIRY_5M_V1`, adaptive-model authority remains `SHADOW_ONLY`, the adaptive champion remains `NO_TRADE`, and edge status remains `NO_EDGE_CLAIM`.

## Source-control authority

Runtime GitHub authority is **`NONE`**. Trading, research, scheduler, dashboard, and runtime processes cannot push, pull, merge, auto-merge, modify source, or write GitHub state. `.gitignore` excludes credentials, private application text, keys, logs, runtime state, and databases. Development source control is a separate private GitHub repository with credential-free offline CI on `main`; the running bot receives no GitHub token or source-update authority.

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
