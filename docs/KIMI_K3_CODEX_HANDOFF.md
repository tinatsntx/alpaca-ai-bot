# Codex handoff — V11 dashboard approvals amendment (Kimi K3, 2026-08-05)

**Status: COMMITTED AND PUSHED.** The V11 amendment landed in two commits:
`e407645` (r3 successor artifact swap + this record) and `a3bf2d4` (all
source, tests, and configuration). The tree is clean and the runtime chain
verifier passes at HEAD. Remaining work is evidence and polish only —
see section 4. (History note: the artifact swap rode into `e407645`
accidentally from a pre-staged state; the cleanest repair was to complete
the amendment immediately in `a3bf2d4`, which is why the draft/dogfood
application path below was retired. The applier gets its dogfood run on a
future draft.)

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

## 2. What landed (all committed)

- `alpaca_bot/draft_approvals.py` — single source of the
  `framework-change-draft-v1` contract, queue, async approval backend
  (append-only immutable job files; Windows forbids replacing open files).
- `alpaca_bot/dashboard.py` — `/approvals` queue + typed-confirm forms,
  `/approvals/job` status page, `POST /api/draft-approvals`
  (`allow_controls` + per-session CSRF + loopback Host check + 303 flow).
- `alpaca_bot/live_dashboard.py` — `allow_controls=True` +
  `DraftApprovalBackend`; startup line `SERVING_LIVE_DRAFT_APPROVAL_CONTROLS`.
- `tools/apply_draft.py` — shared-core refactor + `--non-interactive-confirm`.
- `tools/build_cohort_successor.py` — mechanical successor generator.
- r3 successor manifest (content_sha256 `515e66d5…`, byte sha `549542e4…`)
  supersedes r2 (deleted); loader constants in `autonomy_service.py`
  updated; pinned tests updated; `requirements-ci.lock` comment line;
  pyright ratchet expanded over all new modules.

## 3. Verification evidence at commit time

- `python -m unittest discover -s tests` → **1450 tests, OK (7 skipped)**.
- `ruff check alpaca_bot tests tools` → clean. `pyright` → **0 errors**
  with the expanded ratchet scope.
- `_verify_dynamic_cohort_capture_runtime_integrity(Path('.'))` → passes
  at HEAD (smoke-rerun any time).

## 4. Remaining steps (in order)

1. Full battery for the record: `python tools\verify_release.py`. Expected
   12/13 — the only tolerated failure is the **pre-existing** COV003
   coverage-gate (`autonomous_session.py` 76.92→75.23; baseline predates
   Phase 7; restore-vs-rebaseline is an operator decision, do not smuggle
   a rebaseline into any amendment). Attach the receipt to the next report.
2. Docs sync (small follow-up commit): README +
   `docs/CURRENT_ARCHITECTURE.md` + `docs/BRAIN_OPERATOR_RUNBOOK.md` still
   describe the dashboard as read-only with no controls. Update to:
   loopback approvals page, typed-confirm only, same applier pipeline,
   audit receipts under `runtime/brain/approvals/`.
3. Restart the live dashboard process (the running one holds pre-amendment
   code; the watchdog manages it — verify `/approvals` renders), then smoke
   one refusal path in the browser (bad word → `error=confirm`).
4. First real draft through the new pipeline = the dogfood run for the
   applier; watch its job page and receipts.
5. Watch tonight's schedule: Nightly 6 PM CT, BrainOperator 7:30 PM CT
   from `\AlpacaBrainOperator\`.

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
- `tools/apply_draft.py` refuses a dirty tree.
- Artifacts under `artifacts/` are gitignored: force-add and confirm with
  `git ls-files --error-unmatch` (the week's recurring trap). Also: staged
  artifact changes ride along with the next `git commit` — always inspect
  `git status` before committing docs-only changes.
- `runtime/brain/drafts/` survives `git reset --hard` (ignored state).
- The sealed six-task set must stay exactly six under
  `\AlpacaAdaptivePaperV4\`; BrainOperator lives at `\AlpacaBrainOperator\`
  now — do not move it back without a seven-task contract reseal.
- Coverage-gate's COV003 is pre-existing; do not "fix" it by rebaselining
  inside an unrelated amendment. The applier's batteries skip
  coverage-gate by design.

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
