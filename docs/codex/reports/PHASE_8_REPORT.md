# Phase 8 report

## 2026-08-04 — Stage 1 Tasks F and I

### Status

**PARTIAL — TASK F/TASK I IMPLEMENTATION, TEST AUTHORING, AND R12 SOURCE BINDING ARE PREPARED; REQUIRED PYTHON VERIFICATION AND INDEX REGISTRATION OF TWO IGNORED ARTIFACTS ARE BLOCKED IN THIS MANAGED SANDBOX.**

Tasks G and H were not started. Stage 1 publishes current arena genomes as inert immutable strategy data only; its interpreter and paper-order authority are explicitly absent so the later grammar and external research-operator work retain their own sealed boundaries.

### Implemented

1. Added a hash-pinned adaptive machine gate-policy artifact and a production loader that verifies its exact bytes, canonical content, authority block, evidence contract, and fixed values.
2. Added a sealed machine evidence authority that independently re-verifies canonical source reports, one append-only weekly holdout-access ledger event, exact policy metrics, all mandatory gate reports, evidence maturity, timestamps, artifact lineage, and content hashes.
3. Added a strict content-addressed promotion inbox. Unsafe, malformed, noncanonical, stale, or tampered proposals never reach governance. Learning phases consume valid proposals idempotently with no human step.
4. Wired completed weekly arena winners into immutable `STRATEGY_DATA` publication and automatic `LIVE_SHADOW` registration. Stage 1 declares no interpreter and does not enable a model overlay or paper-order path.
5. Extended the existing hash-journaled lifecycle to support strategy-data registration, automatic paper-canary registration when every fixed and sealed gate passes, exclusive capacity of one governed paper challenger, health/staleness demotion, and exact evidence hashes in every transition receipt.
6. Added the brain machine truth, deterministic generated wiki, 15-entry failure ledger, 8-entry lesson index, and 2-entry initial strategy-performance memory. Session-end, campaign-end, and governance-transition hooks append allowlisted mechanical evidence without copying hostile/provider text.
7. Added a read-only `/brain` page to the detailed local dashboard. Generated Markdown is rendered as escaped text; integrity failure is explicit and carries no authority.
8. Added end-to-end tests for zero-human promotion, every single mandatory-gate failure, decay demotion, proposal tamper rejection, exclusive challenger capacity, brain seeding/idempotency/tamper handling/hooks, dashboard escaping, weekly shadow registration, r12 lineage, and reviewed-artifact preflight coverage.

### Sealed gate values

| Gate | Value | One-line rationale |
|---|---:|---|
| Net holdout score | at least 25 bps after declared costs | Requires a positive post-cost buffer and rejects zero-margin evidence. |
| Holdout sample | at least 60 independent sessions | Retains the existing out-of-sample floor with weekly-only ledgered access. |
| Live-shadow soak | at least 20 official sessions | Requires a multi-week observed soak before paper registration. |
| Live-shadow decisions | at least 100 matched decisions | Prevents quiet sessions from qualifying by elapsed time alone. |
| Shadow/realized divergence | at most 500 bps | Bounds mismatch while tolerating limited timing and availability differences. |
| Maximum drawdown | at most 500 bps | Rejects unstable challengers before paper registration. |
| Turnover | at most 1,500 bps per session | Allows a bounded round trip while rejecting cost-dominating churn. |
| Evidence maturity | at least 28 calendar days | Prevents promotion from a short favorable cluster. |

Policy path: `artifacts/baselines/adaptive_machine_gate_policy_v1.json`

- canonical content SHA-256: `0981ed9609f405c9d34b796147f92f2546102c2339706fb4fed2ac0286338c48`
- file byte SHA-256: `ac746cec2c779bde7a0042efb3a0eee43f214668b3327ca34dc44d9244e8b42c`

### Brain seed

- failure-ledger records: 15
- lesson records: 8
- strategy-performance records: 2
- total initial content-addressed records: 25

The seed binds the exact Phase 7 specification/report paths and their SHA-256 values. It includes the exit-wedge chain, zero-headroom sizing, three recovery deadlocks, measured IEX bar gaps, quote-completability starvation, capture/evidence failures, and the twice-recurring ignored-amendment-artifact trap. Unknown performance and edge remain explicit.

### R12 source-binding amendment

Prepared additive amendment revision: **r12**

- manifest: `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json`
- predecessor: tracked r11, byte SHA-256 `aed8d4a912bcbf1254a3a1dcd257436dc083874d578e3c861e490210d4f4f6c5`
- canonical content SHA-256: `ef0b7e2193b6566fa438f9d19d0ab779f08a518a27889315e851e4df46a74014`
- manifest byte SHA-256: `eac49fe390f01334709089f112e7e67afd28334d2346b48a8157d64d7572e994`
- bound effective runtime length: `330001` bytes
- bound effective runtime SHA-256: `49c137dbb3d30d70050517c9891b4d908f47eb192e721633dd7fc011798a0ee7`

R12 declares no execution-authority, production-universe, or live-money expansion. It binds the policy artifact, exact bytes of the adaptive-governance, promotion, brain, and scheduled-evolution framework files, one governed paper-challenger maximum, Stage 1's absent strategy interpreter, and the brain contracts.

### Touched paths

- `alpaca_bot/adaptive_governance.py`
- `alpaca_bot/adaptive_promotion.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/brain.py`
- `alpaca_bot/dashboard.py`
- `alpaca_bot/evolution/scheduled.py`
- `alpaca_bot/status_monitor.py`
- `artifacts/baselines/adaptive_machine_gate_policy_v1.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json`
- `docs/ADAPTIVE_MACHINE_PROMOTION.md`
- `docs/BRAIN_WIKI.md`
- `docs/codex/reports/PHASE_8_REPORT.md`
- `tests/test_autonomy_runtime.py`
- `tests/test_brain.py`
- `tests/test_dashboard.py`
- `tests/test_phase8_machine_promotion.py`
- `tests/test_repository_preflight.py`
- `tests/test_scheduled_evolution.py`
- `tools/repository_preflight.py`

### Actual verification in this clone

- `git diff --check` — passed with no output.
- Local Node canonical-JSON recomputation — policy and r12 claimed hashes equal observed hashes.
- Local byte checks — policy, r12, and bound `alpaca_bot/autonomy_runtime.py` length/SHA-256 equal their declared values.
- Tracked predecessor check — r11 is present in `git ls-files`.
- Python, ruff, and pyright discovery — unavailable; only Node is present in this sandbox.
- No Python tests, static guard, replay, compileall, dependency check, repository preflight, lock check, offline runner, or coverage gate were run or claimed passed.
- No fetch, push, commit, dependency installation, broker construction, network call, or runtime-data mutation was performed.

### Deviation and smallest unblocker

Both new `artifacts/` files are currently ignored. The required `git add -f` attempt failed because the managed sandbox denied creation of `.git/index.lock`. This is the sole index-registration blocker; the orchestrator must force-add both paths and confirm each is tracked before verification/commit.

### Exact orchestrator commands

Run from the repository root with the pinned virtual environment activated:

```powershell
git add -f -- artifacts/baselines/adaptive_machine_gate_policy_v1.json artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json
git ls-files --error-unmatch artifacts/baselines/adaptive_machine_gate_policy_v1.json
git ls-files --error-unmatch artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json
git status --short -- artifacts/baselines/adaptive_machine_gate_policy_v1.json artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json
python -m unittest tests.test_phase8_machine_promotion tests.test_brain tests.test_adaptive_governance tests.test_scheduled_evolution tests.test_autonomy_runtime tests.test_dashboard tests.test_repository_preflight -v
python -m unittest discover -s tests -v
python -m unittest test_connection.py test_x_sentiment.py -v
python -m alpaca_bot.static_guard
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
python -m compileall -q alpaca_bot tests
python -m pip check
python tools\repository_preflight.py --root . --json
python tools\check_lock_consistency.py --root .
python -m ruff check alpaca_bot tests tools
python -m pyright
$env:AAB4_CI_OFFLINE = "true"; python tools\offline_test_runner.py
python tools\coverage_gate.py
git diff --check
git status --short
```

Do not commit unless every verification command passes and both new artifact paths appear as `A` in `git status`, never `!!` or absent.

### Findings and operator follow-up

1. Synthetic fixtures in the new tests prove control-plane mechanics only. They are not provider validation, paper readiness, or evidence of strategy edge.
2. Stage 1 paper-canary state for `STRATEGY_DATA` is registration only. Tasks G and H must retain their specified interpreter/external-operator trust split and may not treat this registration as direct order authority.
3. The orchestrator must inspect any pinned ruff/pyright/test findings, correct them without weakening a gate, reseal r12 if `alpaca_bot/autonomy_runtime.py` changes, then rerun the entire command list.

### Safety attestation

PAPER-ONLY SAFETY LOCK remains enabled. Live order routing remains forbidden. The fixed Alpaca paper endpoint and fixed `paper=True` invariant were not changed. No broker client is constructed by the new policy, promotion, brain, scheduled-evolution, status, dashboard, or test paths. Strategy data has no Stage 1 interpreter or paper-order authority. `NO_TRADE` remains fail closed; long-only and ownership boundaries are unchanged. Holdout access remains weekly-only and append-only ledgered. No secret, raw social text, provider payload, full account ID, unrestricted reasoning, credential value, or runtime GitHub authority was added. No source self-modification, pull, push, merge, auto-merge, or live-money path was introduced. No gate, cost, test, or limit was weakened, and no edge claim is made.

## 2026-08-04 — Stage 2 Tasks G and H

### Status

**PARTIAL — TASK G/TASK H IMPLEMENTATION, COMPLETE TEST AUTHORING, DOCUMENTATION, AND R13 SOURCE BINDING ARE PREPARED; PYTHON VERIFICATION WAS NOT RUN BECAUSE THIS MANAGED SANDBOX HAS NO PYTHON.**

No fetch, push, commit, broker construction, network call, runtime campaign, runtime operator sync, or framework-draft application was performed. The working tree is intentionally left for orchestrator verification and commit.

### Task G — strategy-as-data grammar

1. Added immutable `strategy-grammar-v1` JSON artifacts with a semantic `grammar-<hash>` identity, canonical-content integrity, and a separate whole-file content address for proposal-inbox storage.
2. Added a bounded grammar over the arena's causal OHLCV feature set:
   - numeric nodes: `BAR_VALUE`, `OPENING_RANGE_HIGH`, `OPENING_RANGE_LOW`, `ROLLING_MEAN`, `ROLLING_HIGH`, `ROLLING_LOW`, `BPS_OFFSET`, `RATIO_BPS`, and `CONSTANT`;
   - boolean nodes: `COMPARE`, `ALL`, `ANY`, and `NOT`;
   - `CONDITION_ON_CLOSED_BAR` entry, `FIXED_TARGET_MAX_HOLD` exit, `FIXED_BPS` stop, and `RISK_FRACTION_WITH_LEVERAGE_CAP` sizing templates.
3. Kept symbols, sides, order types, destinations, files, commands, URLs, prompts, providers, and broker operations out of the grammar schema. Grammar artifacts are long-only, fail closed to `NO_TRADE`, and have `ARENA_ENTRY_ONLY`, no paper-order, no runtime-source, and no live-money authority.
4. Added `sealed-grammar-interpreter-v1`. All controls live in interpreter source, never artifacts: 65,536 artifact bytes, depth 8, 64 nodes, complexity 512, 60-bar indicator windows, 60-bar feature lag, and 100,000 evaluation steps per episode, plus the existing arena stop/target/hold/cooldown/risk/leverage bounds.
5. The interpreter reads only the closed decision bar or earlier bars. It reuses the existing evaluator's execution-price adversity, complete cost schedule, stop/target ordering, sizing, equity, and drawdown mechanics. A parameter-genome translator provides exact breakout timing parity on the same fixture.
6. Upgraded arena/campaign schemas to V2 and made parameter and grammar genomes compete in the same worlds. Campaigns can mutate grammar fields and compose `ALL`/`ANY` conditions; every child recompiles under sealed caps before evaluation. Mixed-family crossover is forbidden, while existing parameter crossover remains unchanged.
7. Extended archive and once-weekly holdout finalization to exact grammar winners. Stage 1's strategy-data publisher and promotion inbox now verify grammar payloads and their sealed interpreter, allowing Task F gates to register a grammar winner through the same control-plane path. The adaptive paper overlay remains disabled and no executor receives grammar data.

### Task H — external AI research operator

1. Added `brain-operator-sync` to the existing CLI. With no input files it returns a read-only path/length/SHA-256 inventory of the fixed evidence corpus. With explicit input paths it validates and stores data into fixed destinations; it never invokes an agent, model, shell, Git, provider, broker, or network.
2. Added `runtime/brain/proposal_inbox/<file-sha256>.json`. The next valid campaign re-verifies canonical bytes, filename hash, artifact integrity, exact schema, authority, and every interpreter cap. Each actual proposal byte hash is claimed once, with content-addressed acceptance or rejection receipts under `runtime/brain/proposal_receipts/`. Acceptance grants only next-campaign seed status.
3. Added `runtime/brain/attribution_reports/<sha256>.json`. Reports require session/campaign identity, exact source-evidence hashes, bounded structured observations, one-line sanitized prose, and a no-authority block. Campaign search priors consume only allowlisted factor/direction/weight fields and can only reweight sealed grammar mutation operators; prose is never interpreted.
4. Added `runtime/brain/drafts/<sha256>.json`. The exact contract requires `summary`, inert `diff`, `tests_run_transcript`, `amendment_prep`, and an authority block that fixes `auto_apply=false`, `auto_merge=false`, Git/runtime-source/paper-order authority to none, and activation to `EXPLICIT_HUMAN_ACTION_ONLY`.
5. Added the external nightly-agent runbook. The tests prove a stored draft's diff does not modify the named source file, and the implementation has no patch, branch, merge, push, source-write, test-execution, or activation code path.

### Tests authored but not run

- Grammar artifact round-trip, canonical content address, interpreter depth/node/complexity/window/risk caps, and sealed evaluation-cost budget.
- Causal-timing and full split-metric parity between the registered arena breakout parameter genome and its grammar form on the same fixture, plus a future-bar mutation that cannot change the current decision.
- Grammar-only campaign mutation/composition under a bounded search prior.
- Valid proposal sync, durable next-campaign arena seed intake, and actual campaign population inclusion.
- Tampered proposal rejection with a content-addressed durable receipt.
- Attribution archive intake and bounded search-prior derivation.
- Complete draft contract and proof that nothing auto-applies.
- Read-only evidence-manifest behavior and CLI entry-point exposure.
- Grammar-winner passage through the same Task F machine-gate/paper-registration control plane.
- R13 content, LF predecessor, framework binding, successor lineage, tamper, and sealed-interpreter drift checks.

Synthetic fixtures in these tests prove mechanics only. They do not establish strategy edge, provider validation, entitlement, live-session evidence, or paper readiness.

### R13 source-binding amendment

Prepared additive amendment revision: **r13**

- manifest: `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json`
- predecessor: tracked r12, LF-normalized length `5727`, byte SHA-256 `76d72a0944d43c2277cbbc6d15eb208dad47f03293d3ff85fb8f8bd70350bbfc`
- predecessor canonical content SHA-256: `b9450d571aee0b0f9e737f231e3f67f90a912ab739cb0961f6c6a95f6b20c767`
- r13 canonical content SHA-256: `25f66c4f6cb99176afebd1f3c015f8de12a359b43d5987e35521977a2f25c0b7`
- r13 manifest byte length/SHA-256: `9803` / `1f414453f6c31687fb0d3e6e67ed3cdf39da53bb5fddd0836971dc57c9e4a78b`
- bound `alpaca_bot/cli.py` effective length/SHA-256: `204067` / `c5a10fc3b9eebf6b88164c37c8933f2739eaaa6c70b29cd9865fca97165bcfec`
- bound `alpaca_bot/autonomy_runtime.py` effective length/SHA-256: `351316` / `9768b315cf3c80a4b1ff3d58ffb1c4e85929a8a7cbcf977589eee074ea1ef72e`
- sealed Stage 2 framework files: 12, all observed at their declared LF byte length and SHA-256

R13 declares no deterministic-strategy parameter change, risk-policy change, production-universe change, execution-authority expansion, paper-order authority, or live-money authority. It preserves Task F's fixed machine gates, one governed paper challenger, automatic demotion, and weekly-only append-only-ledger holdout discipline.

### Touched paths

- `alpaca_bot/adaptive_promotion.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/brain_operator.py`
- `alpaca_bot/cli.py`
- `alpaca_bot/evolution/__init__.py`
- `alpaca_bot/evolution/archive.py`
- `alpaca_bot/evolution/arena.py`
- `alpaca_bot/evolution/campaign.py`
- `alpaca_bot/evolution/evaluator.py`
- `alpaca_bot/evolution/grammar.py`
- `alpaca_bot/evolution/grammar_interpreter.py`
- `alpaca_bot/evolution/holdout.py`
- `alpaca_bot/evolution/scheduled.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json`
- `docs/ADAPTIVE_MACHINE_PROMOTION.md`
- `docs/BRAIN_OPERATOR_RUNBOOK.md`
- `docs/BRAIN_WIKI.md`
- `docs/STRATEGY_GRAMMAR.md`
- `docs/codex/reports/PHASE_8_REPORT.md`
- `tests/test_autonomy_runtime.py`
- `tests/test_brain_operator.py`
- `tests/test_phase8_machine_promotion.py`
- `tests/test_repository_preflight.py`
- `tests/test_strategy_grammar.py`
- `tools/repository_preflight.py`

The V10 dynamic-watchlist successor files `alpaca_bot/dashboard.py`, `alpaca_bot/adaptive_governance.py`, and `alpaca_bot/autonomy_service.py` were not touched, so no V10 successor rename or pin update was required.

### Actual verification in this clone

- `git diff --check` — passed with no output, including after the final test/report edits.
- LF scan over every changed/untracked text file — no carriage-return bytes found.
- Local PowerShell SHA-256 checks — all 12 Stage 2 framework files and both r13 replacement rows equal their declared length/hash.
- Local Node canonical-JSON recomputation — r13 claimed content hash equals observed content hash.
- R13 raw byte check — length `9803`, SHA-256 `1f414453f6c31687fb0d3e6e67ed3cdf39da53bb5fddd0836971dc57c9e4a78b`, LF-only.
- Required `git add -f` was attempted and failed because the managed sandbox denied creation of `.git/index.lock`; `git ls-files --error-unmatch` confirmed r13 is not yet tracked, and `git check-ignore -v` confirmed the repository's `artifacts/**` rule is the reason it remains hidden from ordinary status.
- No Python test, static guard, replay, compileall, dependency check, repository preflight, lock check, ruff, pyright, offline runner, or coverage gate was run or claimed passed.

### Exact orchestrator commands

Run from the repository root with the pinned Python 3.12 environment activated:

```powershell
git add -f -- artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json
git ls-files --error-unmatch artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json
git status --short -- artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json
python -m unittest tests.test_strategy_grammar tests.test_brain_operator tests.test_phase8_machine_promotion tests.test_evolution_arena tests.test_evolution_campaign tests.test_evolution_evaluator tests.test_evolution_holdout tests.test_scheduled_evolution tests.test_autonomy_runtime tests.test_cli tests.test_repository_preflight -v
python -m unittest discover -s tests -v
python -m unittest test_connection.py test_x_sentiment.py -v
python -m alpaca_bot.static_guard
python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism
python -m compileall -q alpaca_bot tests
python -m pip check
python tools\repository_preflight.py --root . --json
python tools\check_lock_consistency.py --root .
python -m ruff check alpaca_bot tests tools
python -m pyright
$env:AAB4_CI_OFFLINE = "true"; python tools\offline_test_runner.py
python tools\coverage_gate.py
git diff --check
git diff --name-only 6f6cb7d -- | Select-String -Pattern "alpaca_bot/(market_data_adapter|production_session_engine|production_session_market_data|strategy|autonomy_ladder)\.py$"
git status --short
```

The pinned-file diff command must produce no output. Do not commit unless every verification command passes and the r13 artifact appears as tracked/staged rather than ignored.

### Findings and operator follow-up

1. The orchestrator must run every command above. Any source correction to a Stage 2 framework file requires updating its r13 binding; any edit to `alpaca_bot/cli.py` or `alpaca_bot/autonomy_runtime.py` additionally requires updating its r13 replacement row and re-sealing canonical integrity.
2. The smallest index unblocker is for the orchestrator to run the listed `git add -f` command in a checkout where `.git/index.lock` is writable, then confirm the artifact is tracked before any verification or commit.
3. The external operator scheduler remains an operator-owned deployment action. This run authored the entry point and runbook but did not install or enable any scheduled task.
4. Grammar paper-canary status remains lifecycle registration/control-plane state. The sealed interpreter is arena/holdout-only and the adaptive paper overlay remains disabled; no grammar path submits an order.

### Safety attestation

PAPER-ONLY SAFETY LOCK remains enabled. Live order routing remains forbidden. The fixed Alpaca paper endpoint and fixed `paper=True` invariant were not changed. No broker client is constructed by the grammar, interpreter, operator, campaign, archive, promotion, CLI, or test paths. `NO_TRADE` remains fail closed; long-only, ownership, costs, limits, and weekly-only ledgered holdout boundaries are unchanged. Operator prose is inert; proposals receive arena-entry-only authority; drafts require explicit human application. No secret, raw social text, provider payload, full account ID, unrestricted reasoning, credential value, or runtime GitHub authority was added. No source self-modification, pull, push, merge, auto-merge, framework auto-activation, or live-money path was introduced. No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files outside the authorized additive r13 successor are untouched.

## 2026-08-11 — Overnight-learning pipeline repair

### Status

**COMPLETE — LOCALLY COMMITTED, NOT DEPLOYED.** The bounded repair was committed as `47fa93778b920f51a4b1252ce36a233826a04ce3`; no live checkout, scheduled task, dashboard process, Claude session, broker, or credential action was invoked by this work.

### Proven failure chain

The empty Approvals screen was not evidence that the learning process had produced no useful work. The pipeline had several independent failures:

1. The scheduled BrainOperator wrapper could start from the scheduler's default working directory rather than the repository. Its `python -m alpaca_bot.cli` invocation then failed import resolution before it could inventory evidence or sync a draft.
2. The previous evidence inventory attempted to traverse a raw corpus of more than 101,000 files, exceeding its 10,000-file bound. It failed closed before producing a usable research bundle.
3. BrainOperator's draft writer and the approvals reader enforced incompatible draft schemas. A valid-looking stored document therefore could not become a visible, integrity-checked approval item.
4. The status monitor opened an ephemeral random-port detail view without the dashboard backend. That view could show `not found` or an unavailable approvals backend even when the canonical loopback dashboard was the correct surface.
5. Scheduled evolution correctly found too few complete, provenance-compatible verified fixture date blocks for its existing minimum cohort. This is a research-data insufficiency, not proof of a trading edge or a reason to lower the gate.

### Repair set

The implemented repair set is deliberately operational and data-bound rather than an authority expansion:

1. Anchor the scheduled wrapper at the repository root, propagate every process failure, and emit only sanitized diagnostics.
2. Generate a bounded, hash-verified evidence manifest from allowlisted compact sources. Exclude raw high-volume market payloads and cap source selection, per-file size, total files, and total bytes before any model-facing sandbox copy.
3. Run the external operator only against a fresh isolated evidence sandbox. It receives no repository directory, shell, Git, broker, runtime-write, or network-fetch authority; trusted code alone invokes the existing sync CLI after re-verifying outputs.
4. Make the approval queue consume the same sealed `framework-change-draft-v1` contract that the trusted BrainOperator sync validates. Legacy or tampered drafts are rejected explicitly rather than silently disappearing.
5. Open the canonical loopback dashboard from the monitor so `/approvals` is served by the actual dashboard process, not a temporary random-port server.
6. Add bounded, GET-only verified-fixture recovery for missing historical symbol/session pairs where the existing evidence contract can be satisfied. It preserves per-symbol provenance and treats an incomplete or incompatible result as unavailable; it does not synthesize prices, rewrite prior fixtures, or alter campaign thresholds.

### Unchanged research and execution boundaries

- The minimum remains **10 complete, provenance-compatible session-date blocks**. Incomplete, mixed-contract, synthetic, or otherwise unverified fixture data does not count.
- Nightly campaigns remain train/validation only. Weekly holdout access remains the sole holdout path, at most once per campaign, with every access append-only ledgered.
- Evolution winners retain zero promotion and execution authority. Grammar proposals remain arena-entry-only; attribution prose remains inert; framework drafts require a separate explicit human application path.
- `NO_TRADE` remains fail closed. The fixed paper endpoint, `paper=True`, long-only restriction, ownership rules, risk limits, and existing strategy specification remain unchanged.
- `LIVE-MONEY EXECUTION: FORBIDDEN` remains true. This repair constructs no broker client, submits no order, and adds no account, credential, scheduler, Git, or runtime-source authority.

### Source-binding lineage

This repair is sealed by the additive **r16 source-binding amendment** at `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260811_r16.json`, whose immutable predecessor is verified r15. The r16 manifest is 8,337 bytes with byte SHA-256 `e9bc0e191a68e3e2557941f305a04244ffe7098ed698a84feb5feec4697f6680` and canonical-content SHA-256 `c22f516070420d9b20714607e468cae58c025b8e40ffbed5e3103a49d6af323a`. It binds the final runtime/companion source set, preserves predecessor identities, and passed lineage, binding, tamper, and drift coverage without replacing or broadening earlier authority declarations.

### Verification completed

The authoritative clean release receipt is `runtime/verification/verify-release-20260811T170950Z-476c4a92975d.json` with content SHA-256 `476c4a92975d5f8f93a4af0dc8e1af672d3e543effc8bbaa184f654b14f227a0`. It completed **13/13 checks passed** in 2,385.297 seconds:

- `unittest discover`: passed — 1,528 tests, 7 skipped (519.516 seconds).
- Legacy connection/sentiment safety tests, static guard, replay determinism, compileall, dependency check, repository preflight, lock consistency, Ruff, Pyright, and `git diff --check`: all passed.
- Offline runner: passed — 1,530 tests, 7 skipped (581.641 seconds).
- Coverage gate: passed — 1,530 tests, 7 skipped (1,276.047 seconds).
- Targeted BrainOperator, approval queue, status-monitor, fixture-recovery, runtime-binding, amendment-chain, tamper/drift, and pipeline-regression coverage was included in the clean suites; the release receipt records zero broker clients, zero submitted orders, no network authority, no Git mutations, and refuse-on-different-content receipt semantics.

The first release attempt reached 12/13 because a leftover ignored generated `.coverage` file contaminated the worktree. It is superseded: the generated file was moved outside the repository and the clean rerun above passed every gate. The repository-required `.venv` was absent, so the verification used the exact globally installed pinned tools: Python 3.12.10, Ruff 0.15.22, and Pyright 1.1.411. This is a documented environment deviation, not a dependency or tool-version substitution.

### Operational caveat

This work is confined to the isolated repository checkout. It does **not** deploy or invoke the live checkout, Windows scheduled tasks, dashboard process, broker, or any Alpaca account. After a validated r16 is integrated through the authorized release process, the operator must perform a separate local deployment/restart and verify the next scheduled BrainOperator and evolution receipts. A successful repair enables bounded evidence collection and visible, human-gated drafts; it does not itself establish a strategy edge or promise a trade.

### Safety attestation

The repair preserves the paper-only boundary and all existing fail-closed gates. It introduces neither autonomous source modification nor autonomous strategy promotion, and it does not weaken fixture provenance, the ten-session cohort, weekly holdout discipline, cost/risk controls, ownership controls, or live-money prohibition. No credentials, provider payloads, account identifiers, or secrets are recorded here.

## 2026-08-12 — Overnight-recovery follow-up

### Status

**COMPLETE IN THE ISOLATED CLONE; LOCALLY COMMITTED; NOT DEPLOYED.** The verified implementation was committed as `02b8730ad75114dde9dcda0852f16ee023d50601`. No live checkout, Windows scheduled task, dashboard process, Claude session, broker, account, or credential action was invoked.

### Brain dashboard

The canonical loopback detailed dashboard now projects the verified machine-memory snapshot: status, failure count, strategy-performance count, lesson count, and generated wiki Markdown. The route remains read-only and constructs no model, broker, executor, or source-writing authority.

Before loading the snapshot, the projection verifies that the Brain root, its fixed record directories, their JSON descendants, the wiki directory, and the fixed wiki pages are the expected regular file-system types, contain no link component, and resolve within the Brain root. A missing Brain is reported truthfully as `NOT_INITIALIZED`; any malformed, linked, escaped, or unreadable structure becomes `INVALID_FAIL_CLOSED` with no record contents trusted.

### Dedicated scheduled recovery after interruption

Added an idempotent, dedicated installer and sanitized read-only status query for `\AlpacaBrainOperator\BrainOperator`. The exact task runs the research-only wrapper from the repository working directory at 7:30 PM local time under the current interactive user with limited privileges. `StartWhenAvailable` makes a missed run eligible after the next interactive logon, while `WakeToRun`, network availability, ignore-overlap, three one-minute restart attempts, and an eight-hour execution limit keep the behavior explicit and bounded.

This is scheduled research recovery, not a trading or broker task. The installer re-queries and verifies its principal, action, working directory, trigger, and settings after registration. The task was **not installed or started** in this isolated-clone work.

### Terminal historical-capture exclusions

Historical catch-up now records bounded canonical append-only terminal exclusions keyed by exact session date, missing symbol, and capture-contract identity. Only deterministic normalization or data-quality failures are terminal: close-boundary, fixture-size, quote-completeness, and normalization-bound failures. Future catch-up runs skip that exact terminal target and may select the next compatible three-of-four date.

Provider, deadline, and pagination failures remain transient and retryable. Each run remains limited to one provider call. A terminally excluded or otherwise partial date remains excluded from complete evidence; the exclusion record itself is not a fixture, score, opportunity, or edge observation.

### Evolution gate remains unchanged

Evolution still requires at least **10 complete, verified, provenance-compatible session dates**, each containing the exact four-symbol fixed universe. Partial dates, terminal exclusions, mixed contracts, incompatible fingerprints, and synthetic data do not count. Chronological train/validation separation, weekly-only ledgered holdout access, promotion gates, `NO_EDGE_CLAIM`, and zero execution authority for arena winners are unchanged.

### Verification

The authoritative clean release receipt is `runtime/verification/verify-release-20260812T161043Z-aca5c8e7e101.json`, content SHA-256 `aca5c8e7e1013cd3392c526dbbd194a8a91f807ffd9c4ea41a2a1625a35dfc5c`. All **13/13** release checks passed. Unit discovery ran 1,555 tests with 7 skipped; static guard, deterministic replay, compileall, dependency and lock checks, repository preflight, Ruff, Pyright, the offline runner, coverage gate, and `git diff --check` also passed.

The required `.venv` was absent. Verification therefore used the exact globally installed pinned Python 3.12.10, Ruff 0.15.22, and Pyright 1.1.411; this environment deviation did not substitute different tool versions.

### Safety attestation

PAPER-ONLY SAFETY LOCK remains enabled. The fixed paper endpoint, literal `paper=True`, long-only rule, owned-intent-only mutations, risk limits, `NO_TRADE` fallback, weekly holdout boundary, and live-money prohibition are unchanged. The work created zero broker clients and submitted zero orders, and it adds no source auto-apply, Git, promotion, or live-money authority. Deployment and the first real scheduled-run observation remain separate operator actions.
