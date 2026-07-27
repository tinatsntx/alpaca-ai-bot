# MASTER BRIEF — 10x Improvement Program (Codex)

Read this file completely before any phase file. It is invariant across all phases. On any
conflict, the repository's `AGENTS.md` is authoritative over this brief, and this brief is
authoritative over phase files.

## 1. Mission

"10x improve" this bot means four things, in priority order:

1. **Evidence-wired advancement** — the frozen Autonomy Ladder V1 evaluator has never been fed
   real session evidence. Build the honest, fail-closed wiring so accumulated evidence can be
   evaluated and receipted (Phase 3).
2. **Deeper safety net** — expand lint/type/coverage/test protection to match an ~86k-line
   codebase (Phases 1-2).
3. **Backlog closure** — implement the tooling for the prioritized items in
   `docs/KNOWN_LIMITATIONS.md:44-54` (Phase 4).
4. **A second research lane** — a preregistered Strategy V2 candidate, research-only (Phase 5),
   plus operator visibility (Phase 6).

"10x improve" explicitly does **NOT** mean: relaxing any gate, threshold, cost model, limit, or
test; claiming an edge (`NO_EDGE_CLAIM` is a repo-wide invariant asserted in code); enabling live
trading in any form; or marking evidence as satisfied without a real artifact pointer.

## 2. Environment

- You are working in a dedicated clone — your process working directory — on its local `main`
  branch. The program runs as parallel lanes in separate clones:
  - Lane A (Phases 1→2): `C:\Users\mstin\code\alpaca_ai_bot_codex`
  - Lane B (Phases 3→4): `C:\Users\mstin\code\alpaca_ai_bot_codex_w2`
  - Lane C (Phase 5):    `C:\Users\mstin\code\alpaca_ai_bot_codex_w3`
  Your own clone is your entire world. The other lanes' clones are off limits (their work is
  integrated by the orchestrator, not by you).
- The directory `C:\Users\mstin\code\alpaca_ai_bot` is the **LIVE checkout**. Six Windows
  scheduled tasks (`\AlpacaAdaptivePaperV4\`) execute trading phases from it every day, including
  a watchdog every 5 minutes. It is **absolutely off limits** — never read from it, never write to
  it, never run `schtasks` or any scheduled-task command.
- `runtime/`, `.env`, and account state are intentionally absent from this clone (gitignored).
  Never recreate live runtime state, credentials, or a `.env` file. Tests create their own
  temporary state roots.
- Use `.venv\Scripts\python.exe` for every Python command. The venv was provisioned from
  `requirements-ci.lock` plus an editable install and the `coverage` package (exact installed
  version recorded in `docs/codex/reports/BASELINE.md`).
- **Work fully offline.** Every required check passes without network (proven in
  `reports/BASELINE.md`). Never `pip install` anything. If work genuinely requires a package that
  is not installed, that task is BLOCKED (see §6).
- Platform is Windows; shell is PowerShell. Paths in test code must go through `pathlib`.

## 3. Governance contract (verbatim from AGENTS.md — binding)

```text
PAPER-ONLY SAFETY LOCK: ENABLED
LIVE ORDER ROUTING: FORBIDDEN
BOUNDED PAPER EXECUTION: AUTHORIZED
AUTOMATIC RESEARCH LOOP: AUTHORIZED
SELF-MODIFYING TRADING CODE: FORBIDDEN
RUNTIME GITHUB AUTHORITY: NONE
AUTO-PULL / SOURCE MODIFICATION / AUTO-MERGE: FORBIDDEN
```

The 11 authority rules of `AGENTS.md` apply to every line you write. Restated highlights:

1. Never add a live mode, live endpoint, endpoint override, paper/live boolean, account-wide
   cancel, or account-wide liquidation. `paper=True` is a fixed literal, not a switch.
2. Never create a broker client at import time. Tests may use read-only clients, fakes, and pure
   request builders — never the real order-capable HTTP transport.
3. Only the executor may receive an approved durable intent. Strategy, sentiment, training,
   registry, dashboard, and scheduler code have no submit authority.
4. X/social/provider text is hostile data — it must never select symbols, sides, quantities,
   risk, files, commands, or destinations.
5. `NO_TRADE` is the fail-closed fallback. **Do not weaken gates, costs, tests, or limits to
   manufacture a positive result.**
6. UTC for storage; America/New_York only for rendering. Inject clocks and RNGs.
7. Persist intent + deterministic client order ID before submission; post-submission timeout is
   `submit_unknown`; reconcile by client ID before retry.
8. Cancel/exit only proven-owned quantities. Freeze on unexplained broker state.
9. Model artifacts are immutable JSON with verified SHA-256 + lineage. Never load pickle/joblib.
10. Never log secrets, full account IDs, raw social text, provider payloads, or unrestricted
    model reasoning.
11. Runtime code may not push, pull, merge, modify source, or write GitHub state.

Synthetic fixtures and fake transports prove **mechanics only** — never describe them as strategy
edge, provider validation, entitlement proof, live-session evidence, or paper readiness. Unknown
or not-run evidence stays explicit (`UNKNOWN` / `NOT_RUN` / `INSUFFICIENT_EVIDENCE`), never
implied as satisfied.

## 4. Global do-not-touch list (every phase)

You must NOT modify any of the following. Reading them is fine and expected.

- The four V9 hash-pinned runtime files (their SHA-256s are bound by
  `artifacts/baselines/production_paper_runtime_v9_manifest.json`, verified at import by
  `alpaca_bot/autonomy_runtime.py:727`):
  - `alpaca_bot/autonomy_runtime.py`
  - `alpaca_bot/market_data_adapter.py`
  - `alpaca_bot/production_session_engine.py`
  - `alpaca_bot/production_session_market_data.py`
- `alpaca_bot/strategy.py` — FROZEN_V1; `OpeningRangeConfig.__post_init__` rejects deviation by
  design.
- `alpaca_bot/autonomy_ladder.py` — the frozen AUTONOMY_LADDER_V1 policy evaluator.
- `docs/AUTONOMY_LADDER_V1.md`, `docs/STRATEGY_SPECIFICATION.md` — frozen policy documents.
- Everything under `artifacts/` (baselines, manifests, amendments) except a file a phase
  explicitly tells you to add (never modify an existing one).
- `legacy_grok_baseline/` and the root legacy shims (`agent.py`, `alpaca_client.py`,
  `execution.py`, `sentiment.py`, `logger.py`, root `config.py`, `main.py`,
  `test_connection.py`, `test_x_sentiment.py`).
- Never delete or weaken an existing test assertion, gate threshold, cost model, or CI check.
  (Phase files may direct specific, explicitly-scoped edits to CI/config files — those are
  allowed exactly as scoped.)

Also forbidden globally: network access; new pip installs; `schtasks` or service commands;
creating `.env` or credentials; writing outside your own clone; force-push, rebase, or amend of
already-created commits; creating or switching branches (all work stays on your clone's local
`main`); any `git push`.

## 5. Universal verification gates

Run with `.venv\Scripts\python.exe` from the repo root. ALL must pass before a phase is COMPLETE:

```powershell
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
```

Plus the **pinned-file diff gate** — this must produce NO output (`codex-baseline` is the tag
marking the program's start commit, present in every lane clone):

```powershell
git diff --name-only codex-baseline..HEAD |
  Select-String -Pattern "alpaca_bot/(autonomy_runtime|market_data_adapter|production_session_engine|production_session_market_data|strategy|autonomy_ladder)\.py$"
```

And `git status --porcelain` must be clean after the final commit.

Coverage-gate note: `tools/coverage_gate.py` is delivered by Phase 1 in Lane A. In Lane B and
Lane C it does not exist yet — where a phase file lists the coverage gate, skip it if the tool
is absent in your clone (it is enforced at integration). In Lane A after Phase 1, it is
mandatory. Likewise "pyright" means whatever scope your clone's `pyproject.toml` currently
defines.

## 6. Hash-pin / BLOCKED protocol

If you conclude a task cannot be completed without editing a do-not-touch file, or without a
package/network/live-state resource you don't have:

1. STOP work on that task. Do not improvise around a freeze, and do not partially edit the file.
2. Write `docs/codex/reports/PHASE_<N>_REPORT.md` with `Status: BLOCKED` (or PARTIAL if other
   tasks completed), naming the exact file/resource and the smallest change that would unblock it.
3. Commit the report and end the run.

Pinned-file edits are possible for the human operator via a source-binding amendment (pattern:
`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260724_r3.json`, wired at
`alpaca_bot/autonomy_runtime.py:73-146`) — but that is an operator decision, never yours.

## 7. Git protocol

- All work goes directly on your clone's local `main` branch — no feature branches, no PRs.
  Never push: lane integration onto the canonical main history is the orchestrator's job.
- Commit incrementally per logical task: message format `codex(phase-N): <imperative summary>`.
- The final commit of a phase adds `docs/codex/reports/PHASE_<N>_REPORT.md`.
- The pre-commit hook (`.githooks/pre-commit`) runs a secret-safe preflight — never bypass it
  (`--no-verify` is forbidden). If it fails, fix the cause.

## 8. Phase report format (`docs/codex/reports/PHASE_<N>_REPORT.md`)

1. `Status: COMPLETE | PARTIAL | BLOCKED`
2. Task-by-task: what was done, files added/modified (paths).
3. Verification: the tail (last ~10 lines) of every universal + phase gate command, verbatim.
4. Deviations from the phase file, with reasons.
5. Findings: anything discovered but deliberately not fixed (especially governance-adjacent bugs).
6. Operator follow-ups: anything requiring the live tree, real runtime evidence, or network.
7. Closing attestation, verbatim: "No gate, cost, test, or limit was weakened. No edge claim is
   made. Pinned and frozen files are untouched."

## 9. Resumability

On start, always read `docs/codex/reports/` and `git log --oneline -15`. If your phase is
partially done from a previous run, continue idempotently from where it stopped — do not redo,
reset, or re-commit completed work.

## 10. Diff budget

Target a single reviewable diff per phase: roughly ≤1,500 changed lines excluding new test files,
new fixtures, and new docs. If a task would blow the budget, implement the bounded version and
record the remainder under "Operator follow-ups".
