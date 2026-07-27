# LAUNCH RUNBOOK — operating the Codex 10x program (for the human operator)

This file is for YOU (the operator), not for Codex.

## Layout

- Live checkout (scheduled tasks run here — Codex never touches it):
  `C:\Users\mstin\code\alpaca_ai_bot`
- Codex workspace (full clone, branch `codex/10x-improvement`):
  `C:\Users\mstin\code\alpaca_ai_bot_codex`
- Instruction packet: `docs/codex/MASTER_BRIEF.md` + `PHASE_1..6_*.md`
- Results: `docs/codex/reports/PHASE_N_REPORT.md` (+ `PHASE_N_LAST_MESSAGE.md`) per phase,
  committed on the branch.

## Monitor a running phase

```powershell
git -C C:\Users\mstin\code\alpaca_ai_bot_codex log --oneline -10        # commits appearing
Get-ChildItem C:\Users\mstin\code\alpaca_ai_bot_codex\docs\codex\reports # reports appearing
```

Or open the Codex session in your normal Codex UI (`codex resume --last` from the clone dir to
attach interactively).

## Review a finished phase

1. Read `docs/codex/reports/PHASE_N_REPORT.md` — check Status, gate output tails, Findings, and
   the closing attestation.
2. Review the diff:
   ```powershell
   git -C C:\Users\mstin\code\alpaca_ai_bot_codex diff main...codex/10x-improvement   # whole program
   git -C C:\Users\mstin\code\alpaca_ai_bot_codex diff codex-phase-<N-1>-accepted..HEAD # this phase
   ```
3. Confirm the pinned-file gate yourself:
   ```powershell
   git -C C:\Users\mstin\code\alpaca_ai_bot_codex diff --name-only main...HEAD |
     Select-String "autonomy_runtime|market_data_adapter|production_session_engine|production_session_market_data|strategy\.py|autonomy_ladder"
   ```
   (Must print nothing.)
4. Accept: `git -C C:\Users\mstin\code\alpaca_ai_bot_codex tag codex-phase-N-accepted`

## Launch the next phase

```powershell
codex exec -C C:\Users\mstin\code\alpaca_ai_bot_codex -s workspace-write `
  -o C:\Users\mstin\code\alpaca_ai_bot_codex\docs\codex\reports\PHASE_<N>_LAST_MESSAGE.md `
  "Read docs/codex/MASTER_BRIEF.md completely, then docs/codex/PHASE_<N>_<NAME>.md completely, then execute that phase exactly as specified. Use .venv\Scripts\python.exe for all Python commands. Do not access the network. Commit incrementally as instructed and finish by writing and committing docs/codex/reports/PHASE_<N>_REPORT.md."
```

If a run dies mid-phase: `codex exec resume --last` from the clone, or simply relaunch the same
command — phases are written to be resumable/idempotent (MASTER_BRIEF §9).

If a report says `BLOCKED`: read the named blocker. Pinned-file blockers are an operator
decision (source-binding amendment per `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_*.json`
pattern) — never ask Codex to work around a freeze.

## Merge protocol (protects the live bot)

Merge window: **after ~18:35** (Nightly 18:00 and Weekly 18:30 have finished) and **well before
07:45** Premarket. Steps:

```powershell
# 1. (Optional, extra safety) pause the watchdog for the minutes of the merge:
schtasks /Change /TN "\AlpacaAdaptivePaperV4\Watchdog" /Disable

# 2. Fetch and review in the live repo:
git -C C:\Users\mstin\code\alpaca_ai_bot fetch C:\Users\mstin\code\alpaca_ai_bot_codex codex/10x-improvement:codex/10x-improvement
git -C C:\Users\mstin\code\alpaca_ai_bot log --oneline main..codex/10x-improvement
git -C C:\Users\mstin\code\alpaca_ai_bot merge codex/10x-improvement   # from main

# 3. If requirements-ci.lock changed (Phase 1 adds coverage), update the live venv:
C:\Users\mstin\code\alpaca_ai_bot\.venv\Scripts\python.exe -m pip install --disable-pip-version-check -r C:\Users\mstin\code\alpaca_ai_bot\requirements-ci.lock
C:\Users\mstin\code\alpaca_ai_bot\.venv\Scripts\python.exe -m pip check

# 4. Full required checks IN THE LIVE TREE (AGENTS.md list + preflight/ruff/pyright/offline runner).

# 5. Re-enable the watchdog:
schtasks /Change /TN "\AlpacaAdaptivePaperV4\Watchdog" /Enable
```

## Post-merge operator runs (these create the first REAL evidence)

After the Phase 3 and Phase 4 merges, from the live tree:

1. First-ever real ladder evaluation (exact command in `PHASE_3_REPORT.md`):
   `python -m alpaca_bot.cli ladder-evaluate --evidence-root runtime\autonomy\session_evidence ...`
2. `python tools\soak_report.py --state-root runtime` → review, then update
   `docs/KNOWN_LIMITATIONS.md` items #3/#4 with the real artifact pointers.
3. `python tools\runtime_path_audit.py --state-root runtime` (report-only first; take a backup
   before any `--repair`).
4. Also address the untracked stale doc `runtime/autonomy/V9_RUNTIME_ACTIVATION_REPORT.md`
   (records the pre-July-24 state; Codex cannot reach it because runtime/ is not in the clone).

## Safety notes

- The clone has no `.env`, no credentials, no runtime state — Codex cannot trade, spend, or
  touch live anything. Its sandbox (`workspace-write`) also denies network.
- If the sandbox had to be bypassed at launch (`--dangerously-bypass-approvals-and-sandbox` —
  see the session notes in BASELINE.md if so), clone isolation is the containment: review diffs
  more carefully.
- Plaintext X API credentials sit at the LIVE repo root in `x application.txt` (untracked/
  ignored, so not in the clone). Per `docs/OPERATIONS_RUNBOOK.md:14` rotation obligations,
  consider moving/rotating them — flagged here because this program audit noticed it.
