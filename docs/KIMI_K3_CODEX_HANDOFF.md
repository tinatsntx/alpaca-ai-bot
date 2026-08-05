# Codex handoff — V11 dashboard approvals amendment (Kimi K3, 2026-08-05)

**Status: PARTIAL — feature complete and fully tested in the working tree;
battery + draft packaging + application remain. The working tree holds the
entire amendment UNCOMMITTED. Do not run `git reset --hard` or `git
checkout --` on any path until the diff is captured (step 1 below).**

Read first: `docs/KIMI_K3_SESSION_RECORD_20260805.md` (full context),
`AGENTS.md`, the Phase 8 report, and `docs/BRAIN_OPERATOR_RUNBOOK.md`.

## 1. What this amendment is

Operator-approved feature: pending framework drafts visible in the detailed
dashboard (`http://127.0.0.1:8765/approvals`) and approvable there with a
typed `apply` confirmation, running the identical pipeline as
`tools/apply_draft.py` (scratch battery → typed gate → live apply → post
battery → commit+push → immutable receipts). Because `dashboard.py` and
`live_dashboard.py` are hash-bound by the dynamic-cohort successor, the
feature ships with the **r3 successor amendment** (schema v3, id
`...-20260805-r3`, approval origin
`HUMAN_AUTHORIZED_DASHBOARD_APPROVALS_AMENDMENT`).

## 2. Working-tree state (exact)

Modified:

- `alpaca_bot/dashboard.py` — approvals routes/pages; nav links on main +
  Brain pages.
- `alpaca_bot/live_dashboard.py` — `allow_controls=True`,
  `DraftApprovalBackend` wiring, new startup status line.
- `alpaca_bot/autonomy_service.py` — loader constants only: successor
  prefix `..._20260805_r3-`, schema `...-v3`, manifest id
  `...amendment-20260805-r3`, approval origin
  `HUMAN_AUTHORIZED_DASHBOARD_APPROVALS_AMENDMENT`.
- `pyproject.toml` — pyright ratchet: + `alpaca_bot/draft_radar.py`,
  `alpaca_bot/draft_approvals.py`, `tools/apply_draft.py`,
  `tools/verify_release.py`, `tools/build_cohort_successor.py`.
- `requirements-ci.lock` — one comment line (successor requires the file
  to change; comments are normalized away by `check_lock_consistency`).
- `tools/apply_draft.py` — shared-core refactor +
  `--non-interactive-confirm`.
- `tools/repository_preflight.py` — artifact list: r3 successor filename.

Staged deletion: `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260727_r2-48e1dc36dd66a415f68caaf7123a4301114b297e46311054c16678ba43ef7ef8.json`

Staged addition (force-added): `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r3-549542e42174bab79feefbed1c54349968440b0c52bf02e095921e481c2a309d.json`
(content_sha256 `515e66d5a46d5288faf25683f355f2cfcc140efd03ea1052354f4577364f8c3e`)

New untracked: `alpaca_bot/draft_approvals.py`,
`tools/build_cohort_successor.py`, `tests/test_draft_approvals.py`,
`tests/test_dashboard_approvals.py`, `tests/test_build_cohort_successor.py`.

## 3. Verification already done (evidence)

- `python -m unittest discover -s tests` → **1450 tests, OK (7 skipped)**,
  run with every change in place.
- `ruff check alpaca_bot tests tools` → clean. `pyright` → **0 errors**
  with the expanded ratchet scope.
- `_verify_dynamic_cohort_capture_runtime_integrity(Path('.'))` → passes
  with the r3 successor (run again as a smoke check any time).
- Targeted suites green: dashboard, live_dashboard, apply_draft,
  draft_radar, draft_approvals, dashboard_approvals, build_cohort_successor,
  dynamic_watchlist_manifest, autonomy_service, repository_preflight,
  dynamic_cohort_capture, dynamic_watchlist_runtime, cli.

## 4. Remaining steps (in order)

1. **Snapshot the diff before anything else** (the tree is the only copy):
   `git add -A` then `git diff --cached HEAD > %TEMP%\v11.diff` and keep a
   copy outside the repo.
2. LF-only scan of every changed/new text file (r13 lesson):
   `(Get-Content <file> -Raw) -match "`r"`.
3. Docs sync (include in the same diff): README + `docs/CURRENT_ARCHITECTURE.md`
   + `docs/BRAIN_OPERATOR_RUNBOOK.md` still describe the dashboard as
   read-only with no controls. Update the dashboard paragraphs to the new
   posture: loopback approvals page, typed-confirm only, same applier
   pipeline, audit receipts under `runtime/brain/approvals/`.
4. Full battery: `python tools\verify_release.py`. Expected 12/13: the
   only tolerated failure is the **pre-existing** coverage-gate COV003
   (`autonomous_session.py` 76.92→75.23, baseline predates Phase 7; see
   session record §2). Any other failure must stop the line.
5. Package as a framework draft (dogfood the applier):
   - Build the draft JSON per `framework-change-draft-v1` (see
     `alpaca_bot/draft_approvals.py::_validate_draft_document` for the
     exact contract): `draft_id` (e.g. `dashboard-approvals-v11-r3`),
     one-line `summary`, `diff` = the cached diff from step 1,
     `tests_run_transcript` from the battery receipt (command, exit_code,
     output hash per check), `amendment_prep` = {proposed_revision:
     `basic-iex-cohort-cutoff-capture-source-amendment-20260805-r3`,
     predecessor_manifest_byte_sha256: `48e1dc36…`, candidate_manifest_byte_sha256:
     `549542e4…`}, and the **exact** authority block (all-false/
     NONE/STRUCTURALLY_FORBIDDEN/`EXPLICIT_HUMAN_ACTION_ONLY`).
   - Write it to `runtime/brain/drafts/<sha256-of-file-bytes>.json`.
   - Restore the tree to pristine: `git reset --hard HEAD` and delete the
     untracked new files (they live in the diff). Verify
     `git apply --check %TEMP%\v11.diff` succeeds on the pristine tree.
6. Operator applies: `python tools\apply_draft.py --draft <id>` (or the new
   dashboard page after restart). The applier runs both batteries, commits,
   pushes, and writes receipts.
7. After application: restart the live dashboard process (the running one
   holds pre-amendment code; the watchdog manages it — verify it comes up
   serving `/approvals`), then smoke the page and one refusal path (bad
   word → `error=confirm`).

## 5. Landmines (all learned today)

- Every successor must change **all five** bound files; the verifier
  rejects `prior == effective` per row and requires the exact 5-path set.
- Successors **replace** the head over the r1 amendment; `immutable_predecessor`
  stays pinned to the r1 amendment; priors copy from the previous
  successor's rows.
- Manifest content hash = canonical JSON **without** trailing newline;
  file bytes keep the newline.
- Loader manifest-id literal is split across two lines; constant edits
  must target the contiguous fragment (`tools/build_cohort_successor.py`
  handles all of this — prefer it over hand edits).
- `tools/apply_draft.py` refuses a dirty tree; packaging order in step 5
  exists for this reason.
- Artifacts under `artifacts/` are gitignored: force-add, and confirm with
  `git ls-files --error-unmatch` (the week's recurring trap).
- `runtime/brain/drafts/` survives `git reset --hard` (ignored state).
- The sealed six-task set must stay exactly six under
  `\AlpacaAdaptivePaperV4\`; BrainOperator lives at `\AlpacaBrainOperator\`
  now — do not move it back without a seven-task contract reseal.
- Coverage-gate's COV003 is pre-existing; do not "fix" it by rebaselining
  inside this amendment. The applier's batteries skip coverage-gate by
  design.

## 6. Safety attestation context

PAPER-ONLY SAFETY LOCK enabled throughout. No live endpoint, no broker
client constructed by any new code, no order authority added; the
dashboard has no order-entry route (approval jobs only run the applier).
`NO_TRADE` remains champion; `NO_EDGE_CLAIM` in force; runtime GitHub
authority unchanged (commit+push happen only after the human's typed
`apply`, identical to the terminal flow). No gate, cost, test, or limit
was weakened; the pyright ratchet was *expanded*. The one deliberate
posture change: the operator's loopback dashboard now serves draft
approval controls (`allow_controls=True`, CSRF + Host-checked,
typed-confirm), replacing its read-only stance for that surface only.
