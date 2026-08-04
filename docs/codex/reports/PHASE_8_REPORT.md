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
