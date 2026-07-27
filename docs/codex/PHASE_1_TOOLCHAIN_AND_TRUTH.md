# PHASE 1 — Toolchain, CI truth, doc integrity

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout.

## Objective

Raise the repository's safety net (lint, types, coverage) and correct documentation that no
longer tells the truth — before any structural work in later phases. Small, reviewable diff.

## Context

- `pyproject.toml:24-40` — `[tool.pyright]` with `typeCheckingMode = "basic"` and a 12-entry
  `include` list.
- `.github/workflows/ci.yml:50-59` — the "Type checks" step passes an explicit 7-file list that
  has **drifted** from pyproject: CI checks `alpaca_bot/production_session_engine.py` (a pinned
  file, absent from pyproject's include) and omits the six `dynamic_*` modules pyproject includes.
- There is **no** `[tool.ruff]` section anywhere → ruff runs default rules only (E4/E7/E9/F).
- No coverage tooling exists. The `coverage` package is pre-installed in `.venv` (version in
  `docs/codex/reports/BASELINE.md`); it is NOT yet in any lockfile.
- `tools/check_lock_consistency.py:14-16` hard-codes the allowlist of CI-only packages permitted
  in `requirements-ci.lock` beyond `requirements.lock`.
- `.githooks/pre-commit` runs only `tools/repository_preflight.py` (twice) + whitespace check —
  no ruff/pyright locally, so first lint feedback today is CI.
- `.github/dependabot.yml:7,17` — `open-pull-requests-limit: 0` disables all update PRs.
- Stale docs (they describe the pre-July-24 `READ_ONLY_PREFLIGHT` / inactive-worker state; the
  runtime reached `DETERMINISTIC_CANARY_READY` with an active session worker and completed
  autonomous sessions since): `README.md:5` status banner, `docs/IMPLEMENTATION_STATUS.md`,
  `docs/TEN_X_UPGRADE_REPORT.md`.
- `AGENTS.md:42` states "No lint tool or type checker is installed by the exact dependency set"
  — false since `requirements-ci.lock` pinned `ruff==0.15.22` and `pyright==1.1.411`, both run
  in CI.

## Tasks (in order)

1. **Ruff configuration.** Add `[tool.ruff]` / `[tool.ruff.lint]` to `pyproject.toml`:
   `target-version = "py312"`; explicitly select the current default families (`E4`, `E7`, `E9`,
   `F`) so the config is self-documenting, then add curated additive families — candidates: `B`
   (bugbear), `UP` (pyupgrade), `ISC` (implicit str concat), `PLE` (pylint errors). For each
   candidate family: run `python -m ruff check alpaca_bot tests tools --select <FAM>` first. If
   it passes clean, keep it. If violations are few (≤10) and mechanically safe to fix in
   NON-pinned/NON-frozen files, fix them in a dedicated commit and keep the family. Otherwise
   drop the family and note it in the report. Do NOT enable `ruff format` or any formatter check
   (no mass reformatting).
2. **Pyright single source of truth.** Change the CI "Type checks" step to bare
   `python -m pyright` so `pyproject.toml`'s include list governs. Reconcile the include list to
   the union of both current lists — with one exception: add `alpaca_bot/production_session_engine.py`
   to the pyproject include ONLY if `python -m pyright alpaca_bot/production_session_engine.py`
   is already clean (type-checking a pinned file is read-only and fine; if it has errors you must
   NOT edit it — omit it and record that in a comment above the include list and in the report).
3. **Pyright ratchet (+~5 modules).** Run pyright per-module across currently-unchecked
   `alpaca_bot/` modules (skip the four pinned files); add roughly the 5 cleanest to the include
   list. Type-error fixes are allowed only in non-pinned/non-frozen files, capped at ~200 changed
   lines total; prefer adding only already-clean modules. Add a short comment block above the
   include list documenting the ratchet procedure for future contributors.
4. **Coverage gate.**
   - Add the pre-installed `coverage` version as an exact pin to `requirements-ci.lock`, and add
     `"coverage"` to the CI-only allowlist in `tools/check_lock_consistency.py` (with a one-line
     comment). `python tools/check_lock_consistency.py --root .` must stay green.
   - New `tools/coverage_gate.py` (offline, stdlib + coverage only): runs the offline suite under
     coverage (reuse `tools/offline_test_runner.py` — e.g. `coverage run tools/offline_test_runner.py`
     with `AAB4_CI_OFFLINE=true`), computes per-module line coverage for `alpaca_bot/*`, compares
     against committed `artifacts/coverage_baseline.json`, and fails if any module regresses more
     than 1 percentage point or overall coverage regresses at all. `--update-baseline` rewrites
     the baseline. Follow the report style of the existing tools (rule-ID-like short codes, no
     noisy dumps). Unit-test it like `tests/test_repository_preflight.py` tests its tool.
   - Generate and commit the initial `artifacts/coverage_baseline.json`. Check whether
     `.gitignore`'s artifacts allowlist (deny-all-then-allow pattern around `.gitignore:72-96`)
     needs a new allow entry for it — if so, add the narrowest possible entry.
   - Add a CI step "Coverage gate" after the offline tests step running
     `python tools/coverage_gate.py`.
5. **Pre-commit parity.** Extend `.githooks/pre-commit` (POSIX sh — keep its interpreter
   resolution pattern) to also run: `ruff check alpaca_bot tests tools`, `pyright` (pyproject
   scope), and `python -m compileall -q alpaca_bot tests tools`. No unittest in the hook (too
   slow). Preserve existing behavior and exit-code discipline.
6. **Dependabot.** Change both `open-pull-requests-limit` values from `0` to `5`.
7. **Doc truth pass** (state descriptions only — no normative/policy edits):
   - `README.md:5`: update the status banner to reflect `DETERMINISTIC_CANARY_READY`, active
     session-worker lifecycle observed 2026-07-24 through 2026-07-27, while keeping
     `NO_EDGE_CLAIM`, `SHADOW_ONLY`, `LIVE-MONEY: STRUCTURALLY_FORBIDDEN` exactly as strong.
   - `docs/IMPLEMENTATION_STATUS.md`: update the current-state rows; do not touch gate
     definitions.
   - `docs/TEN_X_UPGRADE_REPORT.md`: add a clearly dated addendum section at the top ("Status
     addendum 2026-07-27") correcting the stale state claims; leave the original text intact.
   - `AGENTS.md:42`: correct ONLY the factual sentence — the exact dependency set now pins and
     CI runs `ruff==0.15.22` and `pyright==1.1.411`; keep the "do not claim a type-check result
     unless a pinned checker is added and run" obligation, updated to reflect that it now IS
     pinned and run in CI and the pre-commit hook.
8. **Deferred, record in report:** wheel hashes for lockfiles (requires network regeneration);
   any ruff families dropped in task 1; modules that failed the pyright ratchet.

## Phase do-not-touch additions

- No edits to any file under `alpaca_bot/` except type-error fixes within the task-3 cap.
- Do not rename, split, or reformat modules.

## Verification gates

All universal gates from MASTER_BRIEF §5, where "pyright" now means bare `python -m pyright`,
plus:

```powershell
python tools\coverage_gate.py          # passes against the committed baseline
python -m ruff check alpaca_bot tests tools   # with the new config
```

Run the new pre-commit hook path once manually (`sh .githooks/pre-commit` from Git Bash, or let a
real commit exercise it) and capture its output.

## Definition of done

Ruff config explicit and green; pyright driven solely by pyproject with ≥5 net-new modules
checked; coverage gate implemented, unit-tested, baselined, in CI; pre-commit runs
lint+types+compile; dependabot enabled; the four stale docs corrected; report committed.

## Out of scope

Test-writing beyond the coverage-gate tool's own tests (Phase 2); any evidence/ladder work
(Phase 3); mypy; formatter adoption; splitting large modules.

## Report

`docs/codex/reports/PHASE_1_REPORT.md` per MASTER_BRIEF §8. Include the exact before/after
pyright include lists and the per-family ruff decisions.
