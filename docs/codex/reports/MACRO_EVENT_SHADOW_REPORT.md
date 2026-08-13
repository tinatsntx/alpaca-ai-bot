# Macro-event shadow research report — 2026-08-12

Status: **COMPLETE IN THE ISOLATED CLONE; COMMITTED; NOT YET DEPLOYED.**

## Scope and result

This change adds a brokerless, shadow-only macro-event research lane. It does
not alter the frozen trading strategy, session engine, risk policy, order
executor, paper/live lock, symbol universe, or any current trading decision.

The lane ingests exact fixed-origin official schedules only:

- BLS release-calendar ICS when the host can retrieve it;
- the exact SHA-256-pinned 2026 White House OMB Principal Federal Economic
  Indicators PDF as the labor-schedule fallback;
- BEA's official release-date JSON for GDP and Personal Income and Outlays;
- the Federal Reserve's official FOMC meeting calendar for policy statements.

Yahoo Finance, Forex Factory, Bloomberg, and Yahoo News remain context-only
and are explicitly not ingested into machine decision evidence. The official
sources are normalized into immutable content-addressed calendar snapshots.
Raw provider payloads are staged outside the repository/runtime, parsed under
fixed size and path constraints, then removed.

The lane simultaneously records counterfactual symmetric windows of 5, 15,
30, and 60 minutes around each event. No window is selected. The applied
action is always `ABSTAIN`, execution authority is `NONE`, and order/broker
counts are fixed at zero. Missing, stale, future, tampered, malformed, linked,
or incomplete evidence produces an explicit fail-closed research result.

Actual `candidate_causal_lock` evidence may be joined only to a calendar
snapshot observed no later than that candidate decision. A future calendar
revision cannot be backfilled into an earlier decision. The join produces
content-addressed shadow assessments, never an order veto or order approval.
Candidate outcome remains `NOT_YET_BOUND`; no edge claim is made.

## Automation boundary

The dedicated task is `\AlpacaResearch\MacroCalendarShadow`. It is separate
from the six `\AlpacaAdaptivePaperV4\` trading tasks and does not call
`autonomy_service`. The limited interactive task runs at 07:15 and 16:15
America/Chicago, uses `StartWhenAvailable`, `WakeToRun`, network availability,
`IgnoreNew`, bounded retries, and a ten-minute limit. The morning run captures
causal pre-session calendar evidence; the after-close run evaluates any
recorded candidates without changing trading behavior. Installation does not
start the task and does not touch trading-task definitions or receipts.

## Touched paths

- `alpaca_bot/macro_events.py`
- `ops/research/run_macro_calendar_shadow.ps1`
- `ops/research/install_macro_calendar_task.ps1`
- `ops/research/macro_calendar_task_status.ps1`
- `tests/test_macro_events.py`
- `tests/test_macro_calendar_windows_task.py`
- `docs/codex/reports/MACRO_EVENT_SHADOW_REPORT.md`

No pinned or frozen source file is modified, so no source-binding successor is
required. The Python module remains network-free; fixed official HTTP GETs are
performed only by the dedicated PowerShell research wrapper.

## Verification

Implementation commit: `53a164886365bcebe52813875c668dbe1129eea9`.

The clean authoritative release receipt is
`runtime/verification/verify-release-20260813T002201Z-83212f637c6d.json`,
content SHA-256
`83212f637c6d5fdd0c51a488ed326ba9d5c380ba1d8938d4cde0f1611c60463c`.
Result: **13 PASSED / 0 FAILED**. Unit discovery ran 1,580 tests in
420.178 seconds with 7 skipped; the offline runner and coverage gate also
passed. Legacy connection/sentiment safety tests, static guard, deterministic
replay, compileall, `pip check`, repository preflight, lock consistency, Ruff,
Pyright, and `git diff --check` passed. The receipt records a clean worktree at
the exact implementation commit.

Focused checks also passed for parser behavior, exact official-source
normalization, causal snapshot selection, content-addressed publishing,
tamper/link failures, zero order authority, Task Scheduler contract, and the
protected source-binding suites. A one-time isolated compatibility smoke
retrieved the three usable official sources and normalized 33 events with all
sources verified; BLS was not needed because the hash-pinned OMB fallback
verified. Temporary public-source smoke files were removed afterward.

Environment deviation: this isolated clone has no `.venv`; verification uses
the globally installed Python 3.12.10 and the repository-pinned Ruff 0.15.22
and Pyright 1.1.411. This is not a dependency or tool-version relaxation.

## Findings and follow-up

The bot has not previously used these calendars in its trading decisions. This
change deliberately does not claim that avoiding any tested window improves
returns. It needs accumulated real candidate/outcome evidence before a later,
separately reviewed recommendation can name a window or propose a trading veto.

After a validated direct-main publication, the dedicated research task may be
installed in the live checkout and its sanitized status read back. That action
does not authorize an immediate forced run, a trade, or any strategy change.

## Safety attestation

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and
frozen files are untouched. PAPER-ONLY SAFETY LOCK remains enabled; live-money
execution remains structurally forbidden. No broker client, order intent,
client order ID, submission, cancellation, replacement, position mutation,
credential read, provider payload persistence, or runtime Git/source mutation
is introduced by this work.
