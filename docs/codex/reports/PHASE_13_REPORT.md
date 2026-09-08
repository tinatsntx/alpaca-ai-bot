# Phase 13 report — Stock-bot reliability and bounded scanner deployment

## 2026-09-08 — Work accepted; implementation started

Status: IN PROGRESS. Operational acceptance: NOT RUN.

Starting isolated source revision:
`b8e74a3864079ef24445c35fcbce1d6345444c05` (R49). The live Windows checkout
and scheduled tasks are outside the implementation workspace and unchanged.
The owner explicitly authorized this Phase 13 implementation, direct-main
publication after local validation, and deployment only after exact-SHA green
CI. The owner also requested scoped agents with appropriate model assignments.

Assigned work: GPT-6 Astra handles the collector credential/receipt boundary and
the serialized scanner worker independently. GPT-5.6 Sol handles runtime
coverage tests and relay contracts. The primary agent owns integration,
operational diagnosis, source successors and release verification.

Known release gates: committed module/overall coverage ratchets, all repository
checks, complete exact-SHA CI, confirmed Render contracts, existing ETF stability
proof, then five consecutive official scanner sessions. No synthetic result is
provider or strategy evidence. No test, deployment, or operational pass is
claimed by this initial entry.

Initial touched paths: the Phase 13 work order and this append-only report.
Verification so far: clean isolated HEAD and GitHub main both R49; repository
AGENTS/master and Phase 12 work order/report read; available Python tool versions
inventoried. Exact dependency environment validation remains pending.

Initial safety attestation: no broker client, broker mutation, source publication,
deployment, runtime/task change, or model-provider request has been made for this
implementation. Gates, costs, risk limits, paper-only authority, strategy
economics, and predecessor artifacts are unchanged at this entry.

## 2026-09-08 — Focused implementation and compatibility evidence

Status: IN PROGRESS. No publication or deployment yet. A private isolated
`.venv` now contains every exact `requirements-ci.lock` pin, including
websockets 16.1.1, Ruff 0.15.22 and Pyright 1.1.411. Editable installation
points only at this isolated clone. Dependency check and lock consistency pass.
The global Python environment and live checkout were not modified.

Focused checks (not final-tree release evidence): collector + existing collector
and Render deployment tests passed 133 tests with one existing Windows link
capability skip; collector pinned lint/type checks passed. Relay contracts plus
existing relay tests passed 69 tests. Five new source-loader coverage tests
passed; their focused execution covers 918 of the then-current 5,607 runtime
statements. This is scoped measurement, not the required overall coverage gate.
Runtime R50 and dynamic r11 builders/loaders are prepared; no final successor
has yet been generated. All 98 tracked predecessor artifact blobs were compared
with the starting Git revision and were unchanged at that check.

The published private Site version 12 reports source
`173e488e126360b33d782f08eada65d6eb8412be`; the clean existing Site checkout
matches it. Site logs show `aab4-sites-relay/1` POST requests returning HTTP 400.
The inspected Site still has a v1 compatibility path. Neither a disabled v1
protocol nor the future v2 pending envelope is established as the deployed v1
failure cause. No credential change, sequence reset, or speculative v1 producer
fix was made.

A separate v2 receiver defect was reproduced against that exact Site source:
the current-observation freshness check ran before signature verification,
stored acknowledgement lookup, and expired-unaccepted handling. An accepted
status retried after 16 minutes returned 400 instead of its retained 201
acknowledgement; an unaccepted expired status returned 400 instead of 410.
In an isolated sibling Site checkout, the narrow correction moves only current
freshness evaluation after authentication, stored acknowledgement, and expiry.
Four real-handler contract regressions now pass, the complete Site suite passes
153 tests, lint passes, and its deployment build passes. No Site payload schema,
access policy, database schema, authentication, or sequence history was changed.
The Site correction remains unpublished pending coordinated release gates.

Automatic approval review blocked the pinned read-only SSH dashboard tunnel
with the generic reason `blocked by policy`. No tunnel was created. Available
Render logs show watchdog exit 3/restarts but omit the retained child receipt;
the exact watchdog cause remains NOT VERIFIED. No watchdog behavior was changed
to suppress this evidence. Fresh retained watchdog/shutdown/reconciliation
receipts remain an operational prerequisite.

Read-only local task inventory: BrainOperator remains Ready, last recorded run
2026-09-07 19:59:12 Chicago, result 1; MacroCalendarShadow remains Ready, last run
2026-09-08 07:15:01 Chicago, result 1. These scheduler results do not establish
model request counts, tokens, or cost. Local model usage remains UNKNOWN.
Cloud operator logs for the sampled 07:30, 07:40 and 07:50 UTC runs show exit 2;
those exits alone also do not establish model usage. Cloud cost remains UNKNOWN
without authenticated provider-attempt evidence. No application model requests
were added or run by this work; Codex implementation-agent usage is distinct.
Weekly research still requires 4 GiB while the existing worker remains 2 GiB.

Independent review identified two additional pre-release corrections: the
legacy stability-summary consumer does not itself resolve the five underlying
official-session receipts, and unproven scanner process cleanup must survive a
worker restart. Scanner-specific receipt verification and durable cleanup
blocking are in progress. They must pass before source freeze.

Safety attestation for this entry: paper-only authority, frozen strategy
economics, costs, limits, ownership rules and fail-closed trading behavior are
unchanged. Provider fixtures prove mechanics only. No edge, provider-backed
capture, ETF stability, operational readiness, green CI, or deployment claim is
made. The live checkout, scheduled tasks, Render resources, and predecessor
artifacts remain unchanged.

## 2026-09-08 — Independent review complete; release freeze preparation

Status: IMPLEMENTED, RELEASE VERIFICATION PENDING. Operational acceptance:
PARTIAL / NOT YET DEPLOYED. No source publication or deployment has occurred.

Final focused implementation checks: 138 collector/boundary tests passed with
one existing Windows symlink capability skip; 101 scanner/worker tests passed;
105 relay/dashboard/cohort tests passed with one expected Windows skip;
21 scanner stability tests passed, independently repeated against the same
implementation. Five actual POSIX cleanup tests passed under WSL Ubuntu Python
3.12.3, including a SIGTERM-resistant leader and descendant requiring the real
20-second grace period before SIGKILL, descendant cleanup after normal leader
exit, durable process identity/restart evidence, and blocked overlap when group
absence cannot be proved. Windows intentionally skips these POSIX tests; the
mandatory Linux CI job now executes them. Seven focused Windows release-manifest
builder/consumer tests passed. Pinned Ruff and configured Pyright passed; the
new scanner modules are included in the maintained Pyright scope. Static guard
and whitespace checks passed. These are focused results, not a full release pass.

Independent review found and corrected two restart defects before sealing:
child-written admission failure diagnostics could substitute for supervisor
cleanup proof, and a proven-cleaned interrupted capture could remain RUNNING.
Recovery now follows authenticated group lifecycle history, preserves an
unproven cleanup blocker across restart, and terminalizes an actual interrupted
capture only after proving absence while preserving original source revision
and prior immutable outcomes. A late same-day worker startup produces exactly
one START_GRACE_EXPIRED receipt without launching a child; no prior-day replay
or weekend attempt is inferred.

The scanner-specific stability verifier resolves native terminal receipts and
SQL anchors, complete retained market lineage, earlier same-run incident
receipts, native operation/audit history, and an actual linked no-exposure
Render restart/reconciliation chain. Replay uses the terminal receipt's exact
existing strategy configuration, including REGISTERED_V1R2 where recorded;
no strategy gate is changed. Positive fixture tests use actual replay, state
machine, fake executor, native receipt and CoreStore producers. They prove
mechanics only and cannot activate the real scanner.

Historical flat reconciliation is explicitly TERMINAL_ADJACENT, at or before
the terminal receipt within five minutes; it is not represented as an
official-close observation. The separate fresh GET-only morning proof governs
current lane admission. Ordinary NO_TRADE receipts alone do not establish the
historical reconciliation requirement. Missing native audit evidence remains
SCANNER_STABILITY_HISTORICAL_FLAT_RECONCILIATION_MISSING; it cannot be repaired
by backdating a later observation or supplying a summary boolean. The exact
input reconstruction and custody workflow is documented in
`docs/codex/PHASE_13_SCANNER_STABILITY_INPUTS.md`. This release adds no separate
post-close broker observer or scheduler. Actual qualifying retained inputs and
the controlled restart evidence have not been verified on Render.

The Site's actual sensitivity validator rejected the initially proposed
`credential_values_included` projection key even when false. The local receipt
still validates that field, but the remote projection omits it. An exact
synthetic payload generated through collector receipt -> dashboard -> relay
now passes the unchanged Site handler, sensitivity filter, and status contract.
Unknown remote fields remain rejected. The complete Site suite now passes
155 tests; lint passes, and the previously verified build uses the unchanged
production route correction. The synthetic cross-repository fixture hash is
240d73bd5c6f094d71a30a3c04efce5209536df5563c5b7f8d4512c619ee7dbe.

Necessary source-loader work retains R24 in the Windows release-source manifest
and requires the new R50 head as well. Both Python and PowerShell consumers
verify the exact roles and identities. This changes source verification only;
no Windows task was installed, enabled, disabled, or modified. Independent
review verified the R49/R10 predecessor integrity and matching runtime/builder
closure inventories before the final successors were generated.

Safety attestation: no live authority, broker mutation authority, strategy
economics, risk/cost threshold, subscription, resource plan, instance count,
disk, credential value, or application model request was added. Prior artifacts
remain untouched. Full unchanged coverage gates, exact-SHA CI, source seals,
deployment verification, real ETF stability, and five official scanner sessions
remain explicit release/operational gates, not inferred successes.

## 2026-09-08 — Published R51 integration and successor namespace correction

Status: IMPLEMENTED, RELEASE VERIFICATION PENDING. Operational acceptance: PARTIAL.

The separately authorized baseline task published R51 at
`9aa4ba2487cba7c44f4637f240eeda930ef70838` while Phase 13 implementation was
underway. Its exact-SHA CI run 34254876386 remains in progress at this entry.
No Phase 13 push will cancel that CI or overlap its baseline Render rollout.
The baseline task retains deployment ownership until coordination completes.

Phase 13 now continues in the isolated sibling `repository-phase13-r52`, based
on that exact published revision. The functional collector, worker, stability,
projection and regression changes were carried forward. Published runtime
R50/R51 artifacts, loaders and historical coverage improvements are retained.
The old unpublished Phase 13 R50 candidate has a conflicting filename but
separate bytes; it remains untouched in the old isolated clone and is not used
as the canonical predecessor. The unique Phase 13 dynamic r11 predecessor is
preserved. Runtime R52 and dynamic r12 are reserved for the final integrated
candidate. No new artifact has yet been generated in this checkout.

The initial unpublished candidate exposed a Git newline mismatch in three new
files before publication. Their current source uses LF as required by the
repository attributes. Final seals must match both worktree and staged Git
bytes. A builder check will reject CRLF in declared LF source classes. Prior
sealed bytes remain preserved rather than rewritten.

A separate exact virtual environment was provisioned from the unchanged lock;
imports resolve to this new isolated checkout. Ruff 0.15.22, Pyright 1.1.411,
websockets 16.1.1 and coverage 7.15.2 are installed. Actual checks:
`python -m pip check`: `No broken requirements found.`
`python tools/check_lock_consistency.py --root .`:
`FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT`.

The baseline task reports 2,774 tests and unchanged gate measurements of
73.5336 percent runtime and 80.7952 percent overall. Those results are baseline
context only, not verification of the Phase 13 tree. Full final-tree checks,
source verification, publication, CI and operational evidence remain pending.

Safety attestation: no gate, cost, test, limit, strategy economic rule, ownership
rule, paper-only authority or predecessor artifact was weakened or rewritten.
No broker mutation, runtime task change, source push, deployment, signing-key
change or application model request was performed by this integration step.

## 2026-09-08 — R52 candidate source-chain blocker retained

Status: RELEASE BLOCKED; functional implementation and focused checks continue.
Operational acceptance remains PARTIAL. No Phase 13 publication or deployment.

Generated immutable candidate artifacts:
* Runtime R52: 535 bound paths, 99,094 bytes;
  byte SHA-256 `7864a6ae15c96ada17699a73bad3a6b9fa4515a3b00b0b0bd45a58777d77f7d6`;
  content SHA-256 `7282c0075d0909d8131f355b0d6b964820518655ee1f8397196754e6a69a937c`.
* Dynamic r12: 3,726 bytes;
  byte SHA-256 `6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21`;
  content SHA-256 `1f1c98e19c6c8cd8d0764a2151ad9bcefba6bd35ad6be5ff5777c6752cb8d1a1`.

The independent final runtime and Linux source checks passed for R52; all 535
bound worktree files matched staged Git blobs. All 100 published predecessor
artifacts and 14 frozen/dependency/resource contract files remain unchanged
under their declared checkout newline policy. Both worktree and staged
preflight passed with zero findings. Full configured pinned Ruff and Pyright
passed: `All checks passed!` and `0 errors, 0 warnings, 0 informations`.

Actual end-to-end dynamic integrity verification rejected the current collector:
r12 amended only the service, while the final missing-claim guard changed the
collector after r11 had been sealed. The effective collector binding therefore
remained stale. This is a demonstrated source-chain release defect, not a
provider limitation. Generated r12/R52 are preserved exactly. Additive dynamic
r13 and runtime R53 will cover the final bytes; the complete dynamic verifier
must pass before generating the final runtime successor. No test assertion or
hash comparison is being relaxed to accept the stale candidate.

The last functional correction distinguishes nonpersisted host diagnostics from
actual capture attempts. Fallback diagnostics have explicit allowlisted failure
codes. Neither the worker nor collector finalizer creates a capture outcome
without an existing claim/artifact; the schedule still retains a terminal failed
attempt and does not retry that date. Retained completed evidence is unchanged.
The narrow collector/projection suite passed 77 tests with one existing skip;
the worker suite passed 103 tests. Pinned scoped lint/type checks passed.

The receiver-only Site candidate is committed locally at
`dcda4739653bfa7df0b2d8117a35a4b00281927b`, preserving additive predecessors.
An exact-file Git attributes rule preserves the synthetic exported fixture's
original bytes across checkout platforms; the committed blob is 7,435 bytes
and has SHA-256 `240d73bd5c6f094d71a30a3c04efce5209536df5563c5b7f8d4512c619ee7dbe`.
The production receiver correction is unchanged from its independent review.
All 155 Site tests, fresh lint and production build passed. The separate baseline
release task owns the coordinated receiver-first publication, then green-CI
R51 Render rollout. No Site source push or deployment occurred in this task.

Safety attestation: existing strategy economics, gates, costs, risk limits,
executor/ownership rules, paper-only authority, application model behavior,
resource plans, local tasks, and immutable predecessor artifacts are preserved.
The final release remains blocked on source-chain correction and full checks;
operational provider/session evidence remains unverified.

## 2026-09-08 — R53/r13 source freeze and complete-chain verification

Status: SOURCE VERIFIED, FULL RELEASE CHECKS RUNNING. Operational acceptance: PARTIAL.
No Phase 13 bot commit, push or deployment at this entry.

Final additive artifacts:
* Dynamic r13: 4,107 bytes;
  byte SHA-256 `f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08`;
  content SHA-256 `0bfb46861f3f5be694f5a043e526ff2c27e139bb5ba142c5ff68052c4bc4de6a`.
* Runtime R53: 542 paths, 100,409 bytes;
  byte SHA-256 `ec627974e4e4571510c733df89057ee28794f061c725e1b6a24b2180e905ffff`;
  content SHA-256 `859981209fc093e5a7a034591e3abc63cae63c019112a950b6f43945f0192217`.
* Current Windows source manifest: 163 files;
  byte SHA-256 `47acd75dc7269bc3ae897918864466aa488e2162a23675fbc9c79a109f728873`;
  aggregate SHA-256 `6d500cb665af460dbb1e068cca8afeacec1fc4e2ffdd6cee064e7870a37a5a44`.

Before the canonical runtime artifact was written, an actual temporary public
source tree passed unpatched runtime, complete dynamic r1-through-r13, and
Linux inventory verification. The canonical artifact then matched that preview
byte for byte. All 542 bound files match staged Git blobs. The 100 published
artifacts and the three additional candidate predecessors remain unchanged.
The failed initial long-path preview and successful short-path preview are
local verification material, excluded from publication.

Actual focused command:
`python -m unittest tests.test_dynamic_capture_r13.CurrentDynamicChainTests tests.test_build_runtime_source_successor_r53 -v`

```text
Ran 9 tests in 4.800s
OK
```

The actual-current-chain regression verifies the complete source composition,
then requires rejection after an unamended collector byte change. Historical
R50/R51/R52 coverage and current R53 positive/negative coverage passed 11 tests.
The source-builder/loader/legacy group passed 69 tests before sealing, with
only the two then-absent current-artifact checks skipped; the canonical checks
above ran without skips after sealing.

Actual Linux command from WSL Ubuntu:
`python3 -m unittest tests.test_phase13_linux_cleanup -v`

```text
Ran 5 tests in 24.618s
OK
PHASE13_LINUX_EXIT=0
```

This uses real process groups, a real TERM-resistant leader and descendant,
real escalation grace, orphan cleanup, durable restart identity and blocked
second launch. It is local Linux mechanics evidence; the mandatory hosted
Render image/systemd contracts must still pass at the exact publication SHA.

Worktree and staged repository preflight both returned PASSED with no findings.
Ignored runtime preview files were correctly excluded from the publication set.
The full offline suite is now running under unchanged coverage-gate functions,
with retained `.coverage` and statement JSON evidence. No percentage result or
full-suite pass is claimed until that run completes.

Coordinated release update: the separate baseline task reports verified source
publication of the exact reviewed Site `dcda4739653bfa7df0b2d8117a35a4b00281927b`.
The Site remained deployed at version 12 at that report; its receiver rollout
and exact R51 Render rollout remain owned by that task and gated on R51 CI.
The Site source repository is separate and did not cancel bot CI. This Phase 13
checkout and its final source candidate remain frozen and unpublished.

Deviation from the historical 1,500-line phase guideline: the approved receipt
formats, complete native ETF stability verification, durable process-group
recovery and additive source-chain loaders require a larger production-source
change. The additional tests and source-binding tools verify those requested
boundaries; no unrelated strategy, model or infrastructure scope was added.

Safety attestation: no gate, cost, test or limit was weakened. No edge claim is
made. Frozen strategy and economic policy files are unchanged. Only expressly
authorized source-binding loader amendments changed pinned runtime integration;
all immutable predecessor artifacts remain exact. Paper-only, executor-only,
ownership, private-material and runtime-no-GitHub-authority controls remain.

## 2026-09-08 — Final R53 fast-check command receipts
Status: 10 fast checks PASSED; complete coverage/unit/offline runs remain pending.
Receipt content SHA-256: `36f813f3c79f21dea1e70b1f69d24d91b5a51c01a60fd5bddcada998179cbeac`.

### unittest-connection-sentiment
Exit: 0. Duration: 0.61 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m unittest test_connection.py test_x_sentiment.py -v
```

Verbatim output tail:

```text
test_r48_bound_file_helper_stays_on_the_historical_r48_loader (test_connection.SourceBindingCompatibilityTests.test_r48_bound_file_helper_stays_on_the_historical_r48_loader)
The R53 head must not redirect an explicit R48 compatibility read. ... ok
test_r50_bound_file_helper_stays_on_the_historical_r50_loader (test_connection.SourceBindingCompatibilityTests.test_r50_bound_file_helper_stays_on_the_historical_r50_loader)
The R53 head must not redirect an explicit R50 compatibility read. ... ok
test_returns_shadow_unavailable_without_network (test_x_sentiment.LegacySentimentSafetyTest.test_returns_shadow_unavailable_without_network) ... ok

----------------------------------------------------------------------
Ran 12 tests in 0.122s

OK
```

### static-guard
Exit: 0. Duration: 2.14 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.static_guard
```

Verbatim output tail:

```text
STATIC_GUARD_PASSED
```

### replay-determinism
Exit: 0. Duration: 0.578 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.cli replay --fixture tests/fixtures/replay_session.json --verify-determinism
```

Verbatim output tail:

```text
  "order_sequence_sha256": "1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2",
  "result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03",
  "risk_decision_count": 1,
  "run_label": "historical_replay",
  "runtime_report": "C:\\Users\\mstin\\Documents\\Codex\\2026-09-08\\alpaca-specialist-review\\repository-phase13-r52\\runtime\\replay\\latest.json",
  "scenario": "base",
  "schema_version": 1,
  "seed": 17,
  "status": "PASSED"
}
```

### compileall
Exit: 0. Duration: 0.219 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m compileall -q alpaca_bot tests
```

No command output.

### pip-check
Exit: 0. Duration: 0.672 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pip check
```

Verbatim output tail:

```text
No broken requirements found.
```

### repository-preflight
Exit: 0. Duration: 4.0 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/repository_preflight.py --root . --json
```

Verbatim output tail:

```text
    "runtime/phase13-r53-public-preview-20260908T174647Z/artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json",
    "runtime/phase13-r53-public-preview-20260908T174647Z/artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json",
    "runtime/phase13-r53-public-preview-20260908T174647Z/artifacts/research/autonomy_ladder_v1_manifest-5b0ca59eb7d29de12c96ee0f3551f79ddff9bd126fe9a47c47d6ab235cf82f06.json",
    "runtime/replay/latest.json"
  ],
  "schema_version": 1,
  "scope": "WORKTREE_AND_TRACKED_SET",
  "secret_values_included": false,
  "status": "PASSED"
}
```

### lock-consistency
Exit: 0. Duration: 0.125 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/check_lock_consistency.py --root .
```

Verbatim output tail:

```text
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### ruff
Exit: 0. Duration: 0.156 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m ruff check alpaca_bot tests tools
```

Verbatim output tail:

```text
All checks passed!
```

### pyright
Exit: 0. Duration: 7.219 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pyright
```

Verbatim output tail:

```text
0 errors, 0 warnings, 0 informations
```

### git-diff-check
Exit: 0. Duration: 0.062 seconds.

```text
git diff --check
```

No command output.

These checks do not establish provider-backed capture, ETF stability, or
scanner operational acceptance. No authority, economic gate, cost, limit,
resource or immutable predecessor was changed while running them.

## 2026-09-08 18:32 UTC — Complete R53 evidence retained; R54 correction started

Status: RELEASE BLOCKED BY TEST FAILURES. Operational acceptance: PARTIAL.
No Phase 13 bot commit, push or deployment has occurred.

The complete unchanged offline runner finished under coverage. Actual command
was the external retained-evidence wrapper around
`tools.coverage_gate.run_offline_suite`, `collect_snapshot` and `regressions`.
It invokes the repository's exact offline runner with non-loopback network
denied; no coverage baseline update was requested or performed.

Verbatim result tail:

```text
Ran 2956 tests in 2517.993s

FAILED (failures=13, errors=3, skipped=23)
{"overall": 80.8117, "autonomy_runtime": 72.5773, "failures": [], "offline_suite_error": "COV005 offline suite failed; baseline was not evaluated"}
PHASE13_COVERAGE_EXIT=1
```

Retained local evidence:
`runtime/phase13-release-coverage/20260908T174920Z/.coverage`,
`statements.json`, and `gate-result.json`; full external log
`../phase13-full-coverage-r53.log`. The committed baseline byte SHA-256 is
`a3645688897b3061d7dda24512394cc3032d50f9f2fd6a14a677d3e36ae6dbf3`.
The numerical snapshot clears the exact runtime 70.1248 percent and overall
80.3685 percent floors, with no module regression, but is not a passing release
gate because the test suite failed.

Complete traceback inventory is confined to three test modules:
* `tests/test_autonomy_runtime_historical_r44_r49.py` still assigns R51 the
  current loader, which now requires R53. Its positive tests and guard-specific
  negative subtests therefore fail before the intended checks.
* `tests/test_dynamic_watchlist_manifest.py` has a collector historical/current
  source-binding assertion to investigate against the additive chain.
* `tests/test_phase12_autonomy_runtime_r13_r18_coverage.py` has three revision-14
  subtest failures at the integrity guard, preceding the intended replacement
  assertions. The exact cause is under focused investigation.

The full measured checkout stayed unchanged until the run exited. Reviewed
R54/r14 proposals were then applied to 22 explicitly enumerated paths after
matching every base and proposed SHA-256. The historical R51/R52/R53 verifiers
remain addressable; the new current verifier is R54. The Windows, Linux and
preflight contracts include explicit r14 inventory regressions. Neither new
canonical successor has been generated yet. Remaining failures will be
reproduced and corrected before sealing; no assertion or source check is being
relaxed to obtain a pass.

Independent cross-reviews found no additional concrete collector/admission/
cleanup defect. They checked fixed secret projection and transport boundaries,
immutable attempt outcomes, five-session native evidence, GET-only flat proof,
and absolute group cleanup. These were source reviews only, not provider or
operational evidence. Read-only preservation checks verified 100 published
artifacts, all five local candidate artifacts and 14 frozen/release-contract
files unchanged, including R53/r13.

Coordinated baseline update: R51 CI 34254876386 passed all three jobs for exact
`9aa4ba2487cba7c44f4637f240eeda930ef70838`. The baseline owner reports Site
version 13 deployed from `dcda4739653bfa7df0b2d8117a35a4b00281927b`, deployment
`appgdep_6aa052d1fcf4819180ccf9ae700fdfd7`, unchanged environment revision 7.
It also reports exact R51 worker deployment `dep-dag562p594qs73ft8rn0` and cron
deployment `dep-dag56bf40ujc73ebph30` live. These are the separate baseline
rollout, not a Phase 13 deployment. Actual v2 relay delivery still returns
`400 invalid_content_contract`; that task owns sanitized diagnosis, with no
credential changes, sequence resets or authentication relaxation. Phase 13
publication remains coordinated and held pending that handoff.

Safety attestation: no gate, cost, test or limit was weakened. No edge claim is
made. Frozen strategy economics and ownership/executor authority remain exact;
source-binding loaders alone receive the expressly authorized additive changes.
No immutable predecessor was rewritten. Local tasks and infrastructure plans
remain unchanged; local/cloud application model costs remain UNKNOWN. No new
application model requests or scanner broker mutation authority were added.

## 2026-09-08 18:40 UTC — Corrected R54 candidate sealed; complete checks running

Status: SOURCE AND FOCUSED REGRESSIONS VERIFIED; FULL RELEASE CHECKS RUNNING.
Operational acceptance remains PARTIAL. No Phase 13 bot publication or deployment.

All R53 failures have a demonstrated correction. The historical-current test
now uses explicit R51/R52/R53 loaders and current R54, preserving its negative
assertions and adding the direct R53 predecessor tamper case. The dynamic
watchlist test now authenticates the full current dynamic chain and follows
the original prior-to-effective replacement continuity beyond r10 through the
new successors; it still rejects a mismatched terminal collector hash.

The R13-through-R18 failure exposed an integration encoding error in exactly
four R14 verifier literals. Published R51 contains a single U+2014 em dash;
the integrated candidate contained U+00E2/U+20AC/U+201D, the Windows-1252
decoding of the UTF-8 bytes. Those four literals were restored exactly to
published R51. An exhaustive non-ASCII comparison found only those four lines
and confirmed no other encoding differences or replacement markers. The
immutable R14 artifact and existing tests were not changed. All six real
historical-loader tests then passed in 0.092 seconds, reaching their intended
positive, broken-edge and resealed-row guards.

Final additive artifacts for this candidate:
* Dynamic r14: 3,701 bytes; byte SHA-256
  `bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3`;
  content SHA-256
  `66a3ebbcd440d34ec99f84ff8ba8874326fbf2b0c304dd6d3ac74daf2c34ddde`.
  It changes only the service verifier binding; collector/dashboard effective
  bindings remain at their authenticated predecessors.
* Runtime R54: 549 paths, 101,759 bytes; byte SHA-256
  `ce86d12fa60d03d7bd7036e7fe2fce108faa208d271d365fb1b18837f64533cd`;
  content SHA-256
  `2f0b28195da80924f739db0e1afdf3ddd2899626a190d54876334d9f8d68e41c`.
* Windows release manifest: 166 files; byte SHA-256
  `c23119fd222f34210c9c692646548d6b78e4813709d625ac0bd34b5c4bbe1555`;
  aggregate SHA-256
  `5711ced653e51e02fddc9c64b96bf7e35f3957933ad2ac46523d2800dd4fc413`.

Before writing canonical R54, an actual temporary public tree passed unpatched
runtime, complete dynamic chain, 586-file Linux inventory and Windows manifest
verification. The verifier subprocess imported that temporary tree, respecting
the service verifier's fixed repository root. An initial preview helper call
incorrectly imported the canonical tree while R54 was absent; this local helper
was corrected without changing production source or generating canonical R54.
The successful preview receipt is `../phase13-r54-preview-receipt.json`.

The failed groups plus successor/Windows regressions ran against the exact
prospective tree and finished:

```text
Ran 110 tests in 149.879s

OK
```

The canonical R54 artifact and Windows manifest match that preview exactly.
All 549 bound paths match staged Git blobs. Actual canonical command:
`python -m unittest tests.test_dynamic_capture_r14.CurrentDynamicChainTests tests.test_build_runtime_source_successor_r54 -v`

```text
Ran 10 tests in 5.566s

OK
```

Full required unit discovery, explicit offline runner and unchanged coverage
are now queued sequentially, stopping on the first failure and checking sealed
source hashes after each command. Evidence directory:
`../phase13-r54-final-suites/20260908T184008Z/`.
No full-suite pass is claimed at this entry.

The baseline release owner reports Site version 14 from exact
`73c0a2f2a89423a59b4a99aa9bcbda4b615ccd5d`, deployment
`appgdep_6aa05615c9d881919ead8ff7af48d3e9`, succeeded with unchanged environment
revision 7. The correction accepts exact known disabled producer states while
rejecting unknown/new enabled labels; 158 Site tests, lint and build passed.
Actual R51 relay delivery reached CONNECTED at 18:39:17 UTC. A separate
session exit-code-3 failure then stopped the worker at 18:39:41 UTC; its
sanitized diagnosis remains with that task. Dashboard delivery is verified,
but trading recovery must not be inferred from that result.

Safety attestation: no gate, cost, test or limit was weakened. No edge claim is
made. Frozen strategy/economic files, exact paper-only authority, ownership
proof and executor exclusivity remain unchanged. Prior artifacts, including
rejected local candidates, remain immutable. No new application model calls,
scanner broker mutations, task changes, plan changes or subscription increases
were introduced. Operational evidence and model cost unknowns remain explicit.

## 2026-09-08 — Final R54 fast-check command receipts

Status: 10/10 required fast checks PASSED. Full suites remain running.
Receipt: `runtime/phase13-release-checks/r54-fast/verify-release-20260908T184030Z-49d86e903fd4.json`.
Receipt content SHA-256: `49d86e903fd4ec3336f306bc77cc438661f6de00a94e2ddf0083b1068e06a6fa`.
Pinned Ruff 0.15.22 and Pyright 1.1.411 ran in their configured scope.

### unittest-connection-sentiment

Exit: 0. Duration: 0.812 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m unittest test_connection.py test_x_sentiment.py -v
```

Verbatim output tail:

```text
test_r48_bound_file_helper_stays_on_the_historical_r48_loader (test_connection.SourceBindingCompatibilityTests.test_r48_bound_file_helper_stays_on_the_historical_r48_loader)
The R54 head must not redirect an explicit R48 compatibility read. ... ok
test_r50_bound_file_helper_stays_on_the_historical_r50_loader (test_connection.SourceBindingCompatibilityTests.test_r50_bound_file_helper_stays_on_the_historical_r50_loader)
The R54 head must not redirect an explicit R50 compatibility read. ... ok
test_returns_shadow_unavailable_without_network (test_x_sentiment.LegacySentimentSafetyTest.test_returns_shadow_unavailable_without_network) ... ok

----------------------------------------------------------------------
Ran 12 tests in 0.203s

OK
```

### static-guard

Exit: 0. Duration: 5.578 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.static_guard
```

Verbatim output tail:

```text
STATIC_GUARD_PASSED
```

### replay-determinism

Exit: 0. Duration: 1.422 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.cli replay --fixture tests/fixtures/replay_session.json --verify-determinism
```

Verbatim output tail:

```text
  "order_sequence_sha256": "1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2",
  "result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03",
  "risk_decision_count": 1,
  "run_label": "historical_replay",
  "runtime_report": "C:\\Users\\mstin\\Documents\\Codex\\2026-09-08\\alpaca-specialist-review\\repository-phase13-r52\\runtime\\replay\\latest.json",
  "scenario": "base",
  "schema_version": 1,
  "seed": 17,
  "status": "PASSED"
}
```

### compileall

Exit: 0. Duration: 0.734 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m compileall -q alpaca_bot tests
```

No command output.

### pip-check

Exit: 0. Duration: 4.094 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pip check
```

Verbatim output tail:

```text
No broken requirements found.
```

### repository-preflight

Exit: 0. Duration: 9.875 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/repository_preflight.py --root . --json
```

Verbatim output tail:

```text
    "runtime/phase13-release-coverage/20260908T174920Z/.coverage",
    "runtime/phase13-release-coverage/20260908T174920Z/gate-result.json",
    "runtime/phase13-release-coverage/20260908T174920Z/statements.json",
    "runtime/replay/latest.json"
  ],
  "schema_version": 1,
  "scope": "WORKTREE_AND_TRACKED_SET",
  "secret_values_included": false,
  "status": "PASSED"
}
```

### lock-consistency

Exit: 0. Duration: 0.281 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/check_lock_consistency.py --root .
```

Verbatim output tail:

```text
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### ruff

Exit: 0. Duration: 0.422 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m ruff check alpaca_bot tests tools
```

Verbatim output tail:

```text
All checks passed!
```

### pyright

Exit: 0. Duration: 13.11 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pyright
```

Verbatim output tail:

```text
0 errors, 0 warnings, 0 informations
```

### git-diff-check

Exit: 0. Duration: 0.093 seconds.

```text
git diff --check
```

No command output.

These checks establish offline release mechanics only. Actual ETF stability,
scanner sessions and runtime recovery remain operational prerequisites.

## 2026-09-08 — Frozen R54 release review and deployment prerequisites

The independent collector review found no concrete unfulfilled implementation
requirement in the sealed R54/r14 candidate. It checked the allowlisted failure
codes, immutable attempt/outcome/reuse receipts, rotating-secret identity and
in-memory credential boundary, unchanged Windows link rejection, verified
holiday handling, and fixed GET-only/IEX provider access. This was a read-only
source and test review; it ran no tests or provider calls. Synthetic controls
establish mechanics only. The required full suites remain running on frozen
bytes as of this entry.

The baseline release owner released the main publication hold after exact R51
CI run `34254876386` succeeded and both existing Render services reached
`9aa4ba2487cba7c44f4637f240eeda930ef70838`. Phase 13 has not been committed,
pushed, or deployed. Its own local and exact-SHA CI gates still apply, and the
exact proposed deployment SHA will be coordinated before rollout.

Site version 14's accepted disabled-authority enum correction and current signed
delivery do not prove worker recovery. The worker still returned exit code 3
for session/watchdog phases and restarted. Its exact internal failure origin
remains unknown: the service catch emits its result to child stdout, while the
worker intentionally discards child streams, and the catch does not retain a
dedicated failure receipt. A failure during final status refresh can occur
after phase actions. Therefore no zero-broker-activity or zero-model-cost
inference is justified by exit code 3 or stale status.

A bounded diagnostic receipt design was assessed but was not implemented.
No fatal-exit policy, cleanup, authority, or authentication was changed in
response to the unknown failure. Any later diagnostic source change requires
an additive successor and renewed validation; R54 bytes remain frozen.

Deployment and rollback continue to require the existing interruption,
process-group cleanup, owned-only recovery, and fresh reconciliation contracts.
A missing shutdown receipt is not a clean-stop proof. The private evidence
needed to establish current exposure and the failure origin is not available
through the sanitized Render logs. Automatic approval review rejected the
read-only SSH dashboard tunnel; no tunnel ran and no alternate route was used
to bypass that rejection. Preserve the disk, leases, prior outcomes, and
reconciliation history. Operational verification remains PARTIAL.

The final read-only relay review maps the requested scenarios to these tests:

| Scenario | Test method |
| --- | --- |
| Accepted delivery with lost response, restart, exact resend, duplicate acknowledgement, next sequence | `test_lost_ack_restart_duplicate_and_next_insert_preserve_chain` |
| Arbitrary and malformed 400 preserve pending state | `test_malformed_and_arbitrary_400_never_clear_pending` |
| Exact expired-unaccepted 410 clears only pending, preserving sequence history | `test_exact_authenticated_410_discards_only_unaccepted_sequence` and existing `test_expired_unaccepted_410_clears_pending_and_advances_sequence` |
| Malformed or unrecognized 410 preserves pending state | `test_malformed_or_unrecognized_410_preserves_pending` |
| Expired accepted-but-unacknowledged envelope retains exact canonical body | Existing `test_expired_pending_canonical_exact_request_retries_exact_body` |
| Existing cohort projection and accepted Site shape | `test_status_projection_stays_within_site_v12_and_reuses_cohort_lane`, plus the separately retained Site validator fixture tests |

The first five new methods are in `tests/test_phase13_relay_contracts.py`;
the existing methods are in `tests/test_sites_relay.py`. These tests use fake
transports and retained canonical envelopes. The current full-suite outcome
will be recorded separately. The test name "authenticated 410" refers to an
authenticated request over the trusted TLS origin and the exact recognized
response shape; the 410 response itself has no response HMAC.

The baseline owner observed signed-v2 CONNECTED delivery repeatedly between
18:39 and 18:43 UTC after Site version 14 deployed. CONNECTED proves successful
authenticated delivery only. It does not prove worker health, recovery, absence
of earlier actions, scanner process cleanup, or operational acceptance.

## 2026-09-08 - Frozen R54 staged path inventory

Recorded at `2026-09-08T18:58:30.741569+00:00`. The staged change contains 63 paths:

- `.github/workflows/ci.yml`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/autonomy_service.py`
- `alpaca_bot/dynamic_capture_r11_pins.py`
- `alpaca_bot/dynamic_capture_r12_pins.py`
- `alpaca_bot/dynamic_capture_r13_pins.py`
- `alpaca_bot/dynamic_capture_r14_pins.py`
- `alpaca_bot/dynamic_cohort_capture.py`
- `alpaca_bot/linux_host_contract.py`
- `alpaca_bot/live_dashboard.py`
- `alpaca_bot/render_cohort_capture.py`
- `alpaca_bot/render_scanner_admission.py`
- `alpaca_bot/render_scanner_state.py`
- `alpaca_bot/render_worker.py`
- `alpaca_bot/scanner_stability.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json`
- `docs/codex/PHASE_13_SCANNER_STABILITY_INPUTS.md`
- `docs/codex/PHASE_13_STOCK_BOT_RELIABILITY_AND_SCANNER.md`
- `docs/codex/reports/PHASE_13_REPORT.md`
- `ops/autonomy/install_windows_tasks.ps1`
- `ops/autonomy/windows-release-source-manifest.json`
- `pyproject.toml`
- `test_connection.py`
- `tests/test_autonomy_runtime_coverage_r36_a.py`
- `tests/test_autonomy_runtime_historical_r44_r49.py`
- `tests/test_autonomy_service.py`
- `tests/test_build_runtime_source_successor_r52.py`
- `tests/test_build_runtime_source_successor_r53.py`
- `tests/test_build_runtime_source_successor_r54.py`
- `tests/test_build_windows_release_source_manifest.py`
- `tests/test_dynamic_capture_r11.py`
- `tests/test_dynamic_capture_r12.py`
- `tests/test_dynamic_capture_r13.py`
- `tests/test_dynamic_capture_r14.py`
- `tests/test_dynamic_watchlist_manifest.py`
- `tests/test_linux_systemd_migration.py`
- `tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py`
- `tests/test_phase13_cohort_projection.py`
- `tests/test_phase13_collector.py`
- `tests/test_phase13_linux_cleanup.py`
- `tests/test_phase13_relay_contracts.py`
- `tests/test_phase13_render_scanner.py`
- `tests/test_phase13_runtime_coverage_source_bindings.py`
- `tests/test_phase13_scanner_stability.py`
- `tests/test_repository_preflight.py`
- `tests/test_windows_autonomy_contract.py`
- `tools/build_dynamic_capture_source_successor_r11.py`
- `tools/build_dynamic_capture_source_successor_r12.py`
- `tools/build_dynamic_capture_source_successor_r13.py`
- `tools/build_dynamic_capture_source_successor_r14.py`
- `tools/build_runtime_source_successor_r52.py`
- `tools/build_runtime_source_successor_r53.py`
- `tools/build_runtime_source_successor_r54.py`
- `tools/build_windows_release_source_manifest.py`
- `tools/render_scanner_admission.py`
- `tools/render_scanner_capture.py`
- `tools/repository_preflight.py`

Final predecessor verification retained 100 published artifacts, five local candidate predecessors, and 14 frozen/release contract files unchanged. The 549 R54 bound paths match staged Git blobs exactly. There are no unstaged changes. No Phase 13 commit, push, CI run, or deployment exists at this checkpoint. Full local validation is still running.

The existing baseline release heartbeat has been asked to return control to this Phase 13 task when its full-suite receipt becomes terminal. No duplicate automation was created. It must not duplicate tests, mutate Phase 13 source, publish, or deploy on this task's behalf. The candidate remains frozen until the exact retained result is reviewed.

## 2026-09-08 - R54 full-run failure and scoped R55 correction

Status: R54 local release validation FAILED. Nothing was published or deployed.
The retained receipt for run `20260908T184008Z` has byte SHA-256
`50c9e9ae03e2a449ea259e1cceee5343f2eb2f50a92f7805d5662ce908dc1272`.
It records unit-discovery exit 1 after 2150.219 seconds, no source drift,
and the unchanged R54 artifact byte SHA-256
`ce86d12fa60d03d7bd7036e7fe2fce108faa208d271d365fb1b18837f64533cd`.

The actual final suite summary was:

```text
Ran 2973 tests in 2146.666s
FAILED (failures=1, skipped=23)
```

The sole final failure was
`RepositoryPreflightTests.test_r10_release_closure_is_exactly_allowlisted`.
During r14 test integration, two references to `DYNAMIC_CAPTURE_R14_ARTIFACT_PATH`
were accidentally inserted into the historical r10 test. One inserted a later
path into the historical set; the other shifted `assertIn`'s intended collection
into its optional message argument. This was an implementation/test-edit error,
not evidence of a production runtime fault. The correction removes both
insertions and restores the original historical r10 assertion. The separate
r14 assertion remains. The entire preflight module then passed 46 tests in
14.946 seconds before r15 inventory additions.

The explicit offline runner and coverage commands did not start because the
orchestrator correctly stopped at the failed first gate. No R54 statement-level
coverage result exists; R53 numerical results must not be attributed to R54.
Nested synthetic failed-command output within unit tests is not an additional
release failure.

R54/r14 artifacts remain immutable. The next candidate is R55/r15, limited to
the restored preflight test, necessary runtime/dynamic/Windows/Linux successor
bindings, and their current-versus-historical tests. A read-only AST review
found no second malformed assertion of this kind. Historical R54 verifier
mechanics using rebuilt current bytes are explicitly labeled synthetic; they
do not prove the old runtime source snapshot. Historical artifact identity/DAG
and row-contract tests, and unpatched current-byte checks, remain separate.

Before creating canonical successors, both prospective artifacts were built
in a temporary public Git checkout. Runtime, dynamic capture, Linux input
inventory, and Windows manifest checks accepted the same exact prospective
bytes without replacing verification functions. The current preview is
`C:\Users\mstin\AppData\Local\Temp\p55-wrb86m9d`, with 556 runtime bound paths,
593 Linux inventory paths, and 169 Windows manifest entries. The entire
preflight module and affected service, dynamic, runtime, Linux, and Windows
test modules are now running there. Canonical R55/r15 artifacts are not yet
created at this entry.

A first prospective preview used a timestamp 21 seconds ahead of the observed
clock. It was superseded before canonical sealing or regression testing. Its
files remain retained separately; the accepted preview uses the observed UTC
timestamp `2026-09-08T19:35:57Z`. No existing artifact was overwritten.

Safety attestation: this correction changes no strategy economics, gate,
coverage baseline, risk limit, executor ownership rule, provider endpoint,
paper-only authority, model request, or infrastructure plan. The live Windows
checkout and scheduled tasks remain untouched. Actual model usage and prior
actions remain unknown where receipts are absent. Production exit code 3 and
the five-session operational prerequisites remain unresolved and PARTIAL.

## 2026-09-08 - Expanded preseal preview caught stale fixture setup

The prospective R55 preview completed 400 tests in 391.463 seconds with three
failures, two errors, and two skips. Its sealed preview bytes did not drift.
The original log is retained as
`phase13-r55-preview-fixture-failed-regressions.log` in the parent evidence
directory, byte SHA-256
`0f38f7e0a877752d7ffb3bad0735e71f9770586b2e443e5b406fd27c5db6885b`.
Its original receipt and preview receipt are retained alongside that log with
the `phase13-r55-preview-fixture-failed-` prefix. Their recorded original log
path identifies the file before this retention rename; their bytes are intact.

Three service tests used `build_dynamic_capture_integrity_fixture`, whose
explicit successor-copy list ended at r14. A narrow reproduction confirmed
`dynamic cohort capture requires exactly one content-addressed r15 source
successor` before the positive or intended source-tamper check could run.
The test-only repair includes the exact r15 glob in the fixture and adds
positive assertions for its pinned r14 predecessor. Existing exact-one and
source-tamper rejection assertions are retained.

Two Phase 13 coverage tests still treated R54 as current while calling the new
current R55 loader. Their old predecessor mock caused `r54 predecessor bytes
changed`. The correction retains explicit historical R54 cases and adds
current R55 cases with the proper predecessor fixture and expected reason.
These failures were detected before canonical R55/r15 creation; no production
source behavior or predecessor artifact needed to change for either fixture
repair.

The two skips were the existing removed-descendant-enumeration ACL case and
unavailable local `systemd-analyze`. Linux systemd execution remains a mandatory
CI contract. The unpatched prospective source checks had passed; the affected
modules will be rerun in a fresh prospective tree after these test-only repairs,
then the complete required suite will run on the canonical sealed candidate.

## 2026-09-08 - Canonical R55/r15 sealed and full validation running

Recorded at `2026-09-08T19:50:17.122174+00:00`.

The corrected actual preview passed 235 tests in 156.545 seconds with one existing removed-descendant-enumeration ACL skip. The full affected service, preflight, r15, dynamic watchlist, R55 builder, Windows builder, and Phase 13 runtime coverage modules passed. The retained log SHA-256 is `41d4174a20f736ff343c1602dba0c5e6a1c932c83d502d32c45dd04fba568628`. The other affected modules had passed in the preceding expanded preview; complete release validation follows on canonical bytes.

Canonical creation verified every input against the tested preview and produced exactly matching artifacts. Runtime, dynamic-chain, Linux inventory and Windows manifest verification were unpatched. Canonical focused verification then passed all 67 tests in 40.946 seconds, with no skips: current r15 chain, R55 builder, entire preflight module, and Windows manifest builder.

| Artifact | Byte SHA-256 | Content SHA-256 / aggregate | Bytes / inventory |
| --- | --- | --- | --- |
| Runtime R55 | `7da0d908c9205da29b5ba0b3fa03261da94b41daaf24194e5c008bd4ddcc94dc` | `c2a8c5625818007ee5f0dae8b2f12b3f0d7c007eac6482f083a9532c6a46f1f7` | 103089 bytes; 556 bound paths |
| Dynamic r15 | `fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf` | `3dc91ab839463b50c80dab5455042a6aea45bdd8d9ed71f9ae8f66a121dc3d87` | 3702 bytes |
| Windows release manifest | `583faad49cee6029a651d115ea278581e993c5d7beec0bdd6361ff95379cf732` | `840f2a018395db0d10513add580a33a6569a4640959b9989460115c0ed24cc92` | 169 entries |

Linux inventory: 593 paths. All 556 bound paths match staged Git blobs. The path-set SHA-256 is `3b9ec1be1a92a1a8a2f76f2756db30d3e616b687837beb898df86789445b3950`. All 100 published artifacts, seven local candidate predecessors, and 14 frozen/release contracts remain unchanged. The former generated R54 Windows manifest is retained outside the source tree as `phase13-r54-windows-manifest-preserved.json`.

Required full validation started as run `20260908T194906Z`, session `36450`: exact unit discovery, explicit offline runner, and retained statement coverage execute sequentially and stop on failure. Evidence is under `phase13-r55-final-suites/20260908T194906Z/` in the parent directory. The orchestrator checks sealed source after each command. Do not alter source or start duplicate full suites while it runs. Full-suite status is RUNNING, not PASSED.

The existing release heartbeat was asked to dispatch one terminal-result hand-back for this new run, preserving the completed R54 hand-back history. No duplicate automation was created. No Phase 13 commit, push, CI run, or deployment exists. Publication remains gated by all local checks; deployment additionally requires exact-SHA CI and the existing safe interruption/reconciliation procedures. Production exit code 3 remains undiagnosed; no diagnostic implementation or zero-activity inference is claimed. Operational acceptance remains PARTIAL.

Current staged inventory (70 paths):

- `.github/workflows/ci.yml`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/autonomy_service.py`
- `alpaca_bot/dynamic_capture_r11_pins.py`
- `alpaca_bot/dynamic_capture_r12_pins.py`
- `alpaca_bot/dynamic_capture_r13_pins.py`
- `alpaca_bot/dynamic_capture_r14_pins.py`
- `alpaca_bot/dynamic_capture_r15_pins.py`
- `alpaca_bot/dynamic_cohort_capture.py`
- `alpaca_bot/linux_host_contract.py`
- `alpaca_bot/live_dashboard.py`
- `alpaca_bot/render_cohort_capture.py`
- `alpaca_bot/render_scanner_admission.py`
- `alpaca_bot/render_scanner_state.py`
- `alpaca_bot/render_worker.py`
- `alpaca_bot/scanner_stability.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf.json`
- `docs/codex/PHASE_13_SCANNER_STABILITY_INPUTS.md`
- `docs/codex/PHASE_13_STOCK_BOT_RELIABILITY_AND_SCANNER.md`
- `docs/codex/reports/PHASE_13_REPORT.md`
- `ops/autonomy/install_windows_tasks.ps1`
- `ops/autonomy/windows-release-source-manifest.json`
- `pyproject.toml`
- `test_connection.py`
- `tests/test_autonomy_runtime_coverage_r36_a.py`
- `tests/test_autonomy_runtime_historical_r44_r49.py`
- `tests/test_autonomy_service.py`
- `tests/test_build_runtime_source_successor_r52.py`
- `tests/test_build_runtime_source_successor_r53.py`
- `tests/test_build_runtime_source_successor_r54.py`
- `tests/test_build_runtime_source_successor_r55.py`
- `tests/test_build_windows_release_source_manifest.py`
- `tests/test_dynamic_capture_r11.py`
- `tests/test_dynamic_capture_r12.py`
- `tests/test_dynamic_capture_r13.py`
- `tests/test_dynamic_capture_r14.py`
- `tests/test_dynamic_capture_r15.py`
- `tests/test_dynamic_watchlist_manifest.py`
- `tests/test_linux_systemd_migration.py`
- `tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py`
- `tests/test_phase13_cohort_projection.py`
- `tests/test_phase13_collector.py`
- `tests/test_phase13_linux_cleanup.py`
- `tests/test_phase13_relay_contracts.py`
- `tests/test_phase13_render_scanner.py`
- `tests/test_phase13_runtime_coverage_source_bindings.py`
- `tests/test_phase13_scanner_stability.py`
- `tests/test_repository_preflight.py`
- `tests/test_windows_autonomy_contract.py`
- `tools/build_dynamic_capture_source_successor_r11.py`
- `tools/build_dynamic_capture_source_successor_r12.py`
- `tools/build_dynamic_capture_source_successor_r13.py`
- `tools/build_dynamic_capture_source_successor_r14.py`
- `tools/build_dynamic_capture_source_successor_r15.py`
- `tools/build_runtime_source_successor_r52.py`
- `tools/build_runtime_source_successor_r53.py`
- `tools/build_runtime_source_successor_r54.py`
- `tools/build_runtime_source_successor_r55.py`
- `tools/build_windows_release_source_manifest.py`
- `tools/render_scanner_admission.py`
- `tools/render_scanner_capture.py`
- `tools/repository_preflight.py`

Safety attestation: frozen strategy economics, coverage baseline and floors, risk/protection/ownership gates, costs/limits, paper-only and executor-only authority, immutable predecessor artifacts, and existing infrastructure remain unchanged. No live Windows tasks were changed. No new application model requests were added; actual local/cloud usage remains unknown where evidence is missing. Weekly research remains capacity-blocked on the existing 2 GiB worker. Real ETF stability and scanner-session evidence remain required.

## 2026-09-08 - Final R55 fast-check command receipts

Status: 10/10 required fast checks PASSED. Full suites remain running.
Receipt: `runtime/phase13-release-checks/r55-fast/verify-release-20260908T194906Z-1da4200a0844.json`.
Receipt content SHA-256: `1da4200a0844f783f7056bdb091a066b95291a0a6d36d9c19ccc0d2f4ec2af4b`.
Pinned Ruff 0.15.22 and Pyright 1.1.411 ran in their configured scope.

### unittest-connection-sentiment

Exit: 0. Duration: 0.829 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m unittest test_connection.py test_x_sentiment.py -v
```

Verbatim output tail:

```text
test_r48_bound_file_helper_stays_on_the_historical_r48_loader (test_connection.SourceBindingCompatibilityTests.test_r48_bound_file_helper_stays_on_the_historical_r48_loader)
The R55 head must not redirect an explicit R48 compatibility read. ... ok
test_r50_bound_file_helper_stays_on_the_historical_r50_loader (test_connection.SourceBindingCompatibilityTests.test_r50_bound_file_helper_stays_on_the_historical_r50_loader)
The R55 head must not redirect an explicit R50 compatibility read. ... ok
test_returns_shadow_unavailable_without_network (test_x_sentiment.LegacySentimentSafetyTest.test_returns_shadow_unavailable_without_network) ... ok

----------------------------------------------------------------------
Ran 12 tests in 0.126s

OK
```

### static-guard

Exit: 0. Duration: 2.5 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.static_guard
```

Verbatim output tail:

```text
STATIC_GUARD_PASSED
```

### replay-determinism

Exit: 0. Duration: 0.859 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m alpaca_bot.cli replay --fixture tests/fixtures/replay_session.json --verify-determinism
```

Verbatim output tail:

```text
  "order_sequence_sha256": "1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2",
  "result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03",
  "risk_decision_count": 1,
  "run_label": "historical_replay",
  "runtime_report": "C:\\Users\\mstin\\Documents\\Codex\\2026-09-08\\alpaca-specialist-review\\repository-phase13-r52\\runtime\\replay\\latest.json",
  "scenario": "base",
  "schema_version": 1,
  "seed": 17,
  "status": "PASSED"
}
```

### compileall

Exit: 0. Duration: 0.422 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m compileall -q alpaca_bot tests
```

No command output.

### pip-check

Exit: 0. Duration: 2.25 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pip check
```

Verbatim output tail:

```text
No broken requirements found.
```

### repository-preflight

Exit: 0. Duration: 5.734 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/repository_preflight.py --root . --json
```

Verbatim output tail:

```text
    "runtime/phase13-release-coverage/20260908T174920Z/.coverage",
    "runtime/phase13-release-coverage/20260908T174920Z/gate-result.json",
    "runtime/phase13-release-coverage/20260908T174920Z/statements.json",
    "runtime/replay/latest.json"
  ],
  "schema_version": 1,
  "scope": "WORKTREE_AND_TRACKED_SET",
  "secret_values_included": false,
  "status": "PASSED"
}
```

### lock-consistency

Exit: 0. Duration: 0.219 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/check_lock_consistency.py --root .
```

Verbatim output tail:

```text
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### ruff

Exit: 0. Duration: 0.234 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m ruff check alpaca_bot tests tools
```

Verbatim output tail:

```text
All checks passed!
```

### pyright

Exit: 0. Duration: 11.078 seconds.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe -m pyright
```

Verbatim output tail:

```text
0 errors, 0 warnings, 0 informations
```

### git-diff-check

Exit: 0. Duration: 0.079 seconds.

```text
git diff --check
```

No command output.

These checks establish offline release mechanics only. Actual ETF stability, scanner sessions and runtime recovery remain operational prerequisites.

## 2026-09-08 19:53 UTC - R55 validation continuation and bounded source reviews

Status: PARTIAL. Full required R55 suites remain active in the single retained
run `phase13-r55-final-suites/20260908T194906Z`; unit discovery is still running,
and no terminal suite receipt exists yet. The explicit offline runner and
coverage gate will start only after their preceding check passes. No duplicate
suite, Phase 13 commit, push, or deployment was initiated during this review.

The existing release heartbeat now records this exact R55 run as PENDING and
will deliver one terminal-result follow-up after verifying this task is idle.
The previous R54 hand-back remains SENT. No additional automation was created.
The complete 10/10 fast-check receipt and command tails are recorded above.

Two scoped agents completed read-only final reviews of the frozen candidate.
The collector review confirmed rotating-secret and descriptor revalidation,
two in-memory credentials, allowlisted diagnostics, immutable claimed failures,
and calendar-validated holiday skips. The scanner review confirmed the five-minute
start grace, trading/recovery priority, shared arbiter, fresh GET-only flat
admission, receipt-based stability gate, and group cleanup beginning at 09:26:59
New York with TERM/KILL escalation. Both found no new high-confidence publication
blocker in their reviewed scope. They performed no edits, tests, provider calls,
or deployment actions; these reviews do not replace the running release gates.

At 19:53 UTC all 556 bound paths still exactly matched staged Git blobs, with
path-set SHA-256 `3b9ec1be1a92a1a8a2f76f2756db30d3e616b687837beb898df86789445b3950`.
There were no unstaged changes before this append-only report update.

The deployed session/watchdog exit-3 cause remains UNKNOWN. Safe exception-stage
diagnostics were assessed but are not implemented in R55; no claim is made that
this candidate repairs that production failure. Automatic approval review blocked
the read-only SSH dashboard tunnel, limiting private runtime diagnostics; the
blocked action was not retried or bypassed. Actual ETF stability, five official
scanner sessions, provider-backed capture, shutdown/reconciliation evidence,
nightly outcomes, and current operational health remain unverified prerequisites.

No gate, cost, test, limit, frozen strategy economics, ownership rule, or paper-only
authority was weakened. All predecessor artifacts remain immutable. Local tasks
remain unchanged, and unknown broker/model activity and costs remain UNKNOWN.

## 2026-09-08 20:38 UTC - new runtime observation and validation monitor limitation

Status: PARTIAL. The original R55 unit-discovery process is still running; the
30-session integrity regression is active, with no failures observed in the log
so far. Process inspection confirms the original test process remains alive.
Neither an absent receipt nor this intermediate progress is a passing gate.
No tests were restarted, overlapped, or interrupted, and sealed source is unchanged.

The existing baseline task's latest turns failed with an account usage-limit
error. Its previously configured heartbeat remains the only follow-up, but
automatic resumption cannot currently be relied on. This task continues the
checks directly. No reset credit was consumed, model setting changed, or new
automation created.

Read-only Render API observations confirm the worker remains the existing
single-instance `1c-2g` background worker with automatic deployment disabled,
running R51 `9aa4ba2487cba7c44f4637f240eeda930ef70838`, deployment
`dep-dag562p594qs73ft8rn0`. In the complete filtered phase-completion log window
19:55-20:21 UTC, watchdog failed with exit 3 at 19:55:55.126143505Z, then completed
with exit 0 at 20:01:31.729351703Z. Session-end completed with exit 0 at
20:05:15.268603825Z; later watchdog completions through 20:35:15.691757152Z also
returned 0. Relay CONNECTED was observed through 20:35:47.772794942Z. These are
new post-market observations, not a diagnosis of the earlier failure and not
proof of flatness, lease cleanup, or recovery.

A fresh authenticated browser read of the private owner-only dashboard verified
a snapshot received at 20:37:52 UTC (displayed 3:37:52 PM Chicago). It reports
STOPPED SAFELY, RED connection state, inactive session worker,
`DISABLED_FULL_AUTONOMY_NOT_PROVEN`, session phase NOT_RUN, orders not reported,
and last flat proof at `2026-07-21T14:06:52.925965+00:00`, explicitly not
reverified. Current delivery is therefore verified separately from runtime
readiness. No dashboard control or provider action was invoked.

The same UI labels its September 3 cloud AI output historical, not current:
model `gpt-5.6-terra`, duration 7 seconds, 16,657 tokens, provider output rejected,
zero outputs. Monetary cost remains UNKNOWN; those tokens are not today's usage
and are not evidence of a current nightly run. Today's scheduler is outside its
Chicago night window, research outcome is not reported, and local activity/cost
remain UNKNOWN with the requested local tasks unchanged.

No Phase 13 commit, push, or deployment has occurred. Fresh reconciliation,
retained failure-stage diagnosis, five ETF stability sessions, and the subsequent
five scanner sessions remain operational prerequisites. All safety and immutable
predecessor constraints stated above remain in force.

## 2026-09-08 20:42 UTC - existing monitor recovered

A fresh read-only account check reported usage available and no limit reached.
The existing baseline task was resumed with a coordination-only message and
completed successfully, confirming that its original 15-minute heartbeat remains
ACTIVE, this exact R55 run remains PENDING, and its single terminal-result
hand-back will occur only after validation finishes and this task is idle.
This supersedes the earlier monitor-availability limitation. No reset credit,
purchase, model-setting change, extra automation, or duplicate test was used.

The original R55 unit-discovery process remains active in the weekly artifact
regression; no terminal receipt exists and no failures have been observed.
The full release and operational gates remain pending as recorded above.

## 2026-09-08 21:24 UTC - unit discovery passed; offline abort retained and diagnosed

Status: PARTIAL. Original R55 run `20260908T194906Z` completed FAILED with no
source drift. Its immutable retained receipt SHA-256 is
`34a8c91eadb65376d02ef6adcd64c219d26cb4c215b0356b036ec1185e71a567`.
The original orchestration session 36450 is complete, exit 1. Coverage did not
run in that attempt. Earlier RUNNING statements are superseded by this result.

Unit discovery command was `.venv/Scripts/python.exe -m unittest discover -s tests -v`.
It passed 3,002 tests, 23 skips, in 3,199.414 seconds (orchestrator duration
3,205.547 seconds). The retained log SHA-256 is
`adbca08d4b08698ad79422a778608072d3345c0e588824d232d2d5f355ef401f`.
Verbatim result tail:

```text
----------------------------------------------------------------------
Ran 3002 tests in 3199.414s

OK (skipped=23)
```

The following explicit offline command, with `AAB4_CI_OFFLINE=true`, was
`.venv/Scripts/python.exe tools/offline_test_runner.py`. It ran 3,014 tests,
23 skips, with one error in 1,547.601 seconds (orchestrator duration 1,550.922
seconds). Sole error: `ApprovalsRouteTests.test_explicit_kill_switch_does_not_enable_draft_application`,
`tests/test_dashboard_approvals.py:233`, while reading a local loopback POST
response. Verbatim relevant exception and result:

```text
ConnectionAbortedError: [WinError 10053] An established connection was aborted by the software in your host machine

----------------------------------------------------------------------
Ran 3014 tests in 1547.601s

FAILED (errors=1, skipped=23)
```

The synthetic `VERIFY_RELEASE_FAILED` text elsewhere in this log is an expected
fixture result and is not another suite failure. The failure above remains
preserved and is not reclassified as a passing run.

Bounded reproduction under the exact `deny_non_loopback_network` guard used no
source patch: exact test 1/1 passed (0.891 seconds), complete approvals module
28/28 passed (13.656 seconds), and 30 repetitions of the exact test passed
(15.531 seconds), with zero skips and zero source drift. Receipt:
`../phase13-r55-loopback-diagnosis/20260908T212210Z/receipt.json`, SHA-256
`4e6c03869829dd06262f7a3530ca4c82efe7508d77bf3225d7be8dc1e7cb2b02`.
The diagnostic script exists outside the shipped repository and invokes the
unchanged tests and actual offline guard; it does not substitute mock assertions.

Independent read-only review found a preexisting handler timing gap:
`dashboard.py:2567-2570` returns the read-only 403 before consuming the POST body;
the bounded body read at 2584-2594 occurs only on later paths. Closing that HTTP/1.0
connection while incoming body bytes remain is a plausible source of a Windows
abort. The existing content-type rejection regression consumes its bounded body
and repeats that path 50 times, but does not cover the earlier return. Causal
attribution of this single abort remains unproven because it did not reproduce.
Neither the dashboard handler nor this test changed in R55. No security setting,
socket timeout, test assertion, or application behavior was changed to force a pass.

One fresh explicit offline-and-coverage attempt began at 21:23:42 UTC in
session 39945, using identical R55/r15 and Windows manifest bytes. Its retained
receipt is `../phase13-r55-resumed-suites/20260908T212342Z/receipt.json`, currently
RUNNING. It explicitly carries the original passing unit-discovery evidence as
`CARRIED_FORWARD_UNCHANGED_SOURCE_NOT_RERUN`, linked to the original receipt and
log hashes. Only the failed offline command and not-yet-run coverage command
execute anew, sequentially and stopping on any failure or source drift. There
is no automatic retry loop and no duplicate full unit run.

The existing monitor was asked to preserve the original hand-back as SENT and
track this new run separately, without creating another automation. No Phase 13
commit, push, CI run, or deployment has occurred. This test abort does not diagnose
the earlier production exit 3. Safety gates, coverage baseline, immutable seals,
local tasks, broker authority and operational PARTIAL remain unchanged.

At 21:25 UTC the existing baseline task confirmed its same heartbeat now tracks
resumed run `20260908T212342Z` as PENDING while retaining both original R55 and
R54 hand-backs as SENT. The new receipt remains RUNNING. All 556 R55 bound paths
still exactly match staged Git blobs. No new automation or sealed-source change
was required.

## R55 local release gates passed - 2026-09-08 22:36 UTC

Status: PARTIAL overall. Local release validation: PASSED. Exact-commit CI, deployment and operational acceptance remain pending.

The resumed unchanged-source validation finished at 2026-09-08T22:25:14.698460+00:00. Terminal receipt SHA-256: `730de2fd7710346eb9567b813593727f6450b08a744fd71e293b41586eddfbe9`. All recorded source-drift lists are empty. The prior failed attempt remains immutable and linked; its single unreproduced loopback abort was neither hidden nor converted into a pass.

The passing 3,002-test unit-discovery result (23 skips) is carried from the original R55 run, explicitly not rerun. Fresh explicit offline verification and fresh coverage each passed 3,014 tests (23 skips). These are separate complete executions on identical sealed bytes. Existing platform skips remain explicit; the mandatory Linux/Render CI jobs still have to pass for the published commit.

Coverage: **74.1462%** for `autonomy_runtime.py` (minimum **70.1248%**) and **80.9761%** overall (minimum **80.3685%**). The committed baseline remains byte SHA-256 `a3645688897b3061d7dda24512394cc3032d50f9f2fd6a14a677d3e36ae6dbf3`. `failures=[]` and `offline_suite_error=null`. The retained coverage wrapper calls the repository's unchanged `run_offline_suite`, `collect_snapshot` and `regressions`; it preserves statement-level JSON and the coverage database instead of deleting them.

Coverage evidence hashes:

- `runtime/phase13-release-coverage/20260908T214918Z/.coverage`: `fec20d5aef002241a7d47bebbdc2de55953cbf4c844892bbce1f343ccf98a96f`

- `runtime/phase13-release-coverage/20260908T214918Z/statements.json`: `4c38a517a0b3c31bd3431b43bb79c40983b6253239ced2c96b161751cd780452`

- `runtime/phase13-release-coverage/20260908T214918Z/gate-result.json`: `f30db53184d8ba34a3210875a55bcc4d1422c947a9d58710cfe913a893e09d13`


### offline-runner

Exit 0; receipt duration 1536.047 seconds; log SHA-256 `4b6f99f8031adc9ff54cff8a71351e1d5bca48a17d89eea2fd23822160b9bcb5`.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe tools/offline_test_runner.py
```

Verbatim retained output tail:

```text
[1/2] PASSED compileall (0.0s)
[2/2] RUN pip-check
[2/2] PASSED pip-check (0.0s)
..VERIFY_RELEASE_ERROR root does not look like the repository checkout; refusing to run
...........................................
----------------------------------------------------------------------
Ran 3014 tests in 1533.506s

OK (skipped=23)
VERIFY_RELEASE_PASSED checks=2/2 receipt=C:\Users\mstin\AppData\Local\Temp\tmpweqbrmbk\out\verify-release-20260805T013000Z-666adb251901.json content_sha256=666adb25190181f6ca79bfb275f7a9098a0a53962f4eaa0b05bb0381ad605e18
```


### offline-coverage

Exit 0; receipt duration 2156.125 seconds; log SHA-256 `c2febd7ea69d4f5e015504504170c143bb854181e1e54349f759acb033e9c8f5`.

```text
C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\repository-phase13-r52\.venv\Scripts\python.exe C:\Users\mstin\Documents\Codex\2026-09-08\alpaca-specialist-review\run-phase13-coverage.py
```

Verbatim retained output tail:

```text
[2/2] RUN pip-check
[2/2] PASSED pip-check (0.0s)
..VERIFY_RELEASE_ERROR root does not look like the repository checkout; refusing to run
...........................................
----------------------------------------------------------------------
Ran 3014 tests in 2145.476s

OK (skipped=23)
VERIFY_RELEASE_PASSED checks=2/2 receipt=C:\Users\mstin\AppData\Local\Temp\tmpnbehbgnt\out\verify-release-20260805T013000Z-666adb251901.json content_sha256=666adb25190181f6ca79bfb275f7a9098a0a53962f4eaa0b05bb0381ad605e18
{"overall": 80.9761, "autonomy_runtime": 74.1462, "failures": [], "offline_suite_error": null}
```


Final publication checks verified all 556 bound paths against staged Git blobs, 100 unchanged published artifacts, seven unchanged candidate predecessors, and 14 unchanged frozen/release contract files. Pinned Ruff 0.15.22 and Pyright 1.1.411 are installed both in the isolated environment and the Python launcher used by the mandatory hook. The 10 passing fast checks and source/Linux regression evidence remain recorded above. Remote main still equals the expected R51 parent `9aa4ba2487cba7c44f4637f240eeda930ef70838`; its CI is complete, so no prior run will be cancelled by this authorized publication.


### Final staged scope before publication


- `.github/workflows/ci.yml`

- `alpaca_bot/autonomy_runtime.py`

- `alpaca_bot/autonomy_service.py`

- `alpaca_bot/dynamic_capture_r11_pins.py`

- `alpaca_bot/dynamic_capture_r12_pins.py`

- `alpaca_bot/dynamic_capture_r13_pins.py`

- `alpaca_bot/dynamic_capture_r14_pins.py`

- `alpaca_bot/dynamic_capture_r15_pins.py`

- `alpaca_bot/dynamic_cohort_capture.py`

- `alpaca_bot/linux_host_contract.py`

- `alpaca_bot/live_dashboard.py`

- `alpaca_bot/render_cohort_capture.py`

- `alpaca_bot/render_scanner_admission.py`

- `alpaca_bot/render_scanner_state.py`

- `alpaca_bot/render_worker.py`

- `alpaca_bot/scanner_stability.py`

- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json`

- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json`

- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json`

- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json`

- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e.json`

- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21.json`

- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08.json`

- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json`

- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf.json`

- `docs/codex/PHASE_13_SCANNER_STABILITY_INPUTS.md`

- `docs/codex/PHASE_13_STOCK_BOT_RELIABILITY_AND_SCANNER.md`

- `docs/codex/reports/PHASE_13_REPORT.md`

- `ops/autonomy/install_windows_tasks.ps1`

- `ops/autonomy/windows-release-source-manifest.json`

- `pyproject.toml`

- `test_connection.py`

- `tests/test_autonomy_runtime_coverage_r36_a.py`

- `tests/test_autonomy_runtime_historical_r44_r49.py`

- `tests/test_autonomy_service.py`

- `tests/test_build_runtime_source_successor_r52.py`

- `tests/test_build_runtime_source_successor_r53.py`

- `tests/test_build_runtime_source_successor_r54.py`

- `tests/test_build_runtime_source_successor_r55.py`

- `tests/test_build_windows_release_source_manifest.py`

- `tests/test_dynamic_capture_r11.py`

- `tests/test_dynamic_capture_r12.py`

- `tests/test_dynamic_capture_r13.py`

- `tests/test_dynamic_capture_r14.py`

- `tests/test_dynamic_capture_r15.py`

- `tests/test_dynamic_watchlist_manifest.py`

- `tests/test_linux_systemd_migration.py`

- `tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py`

- `tests/test_phase13_cohort_projection.py`

- `tests/test_phase13_collector.py`

- `tests/test_phase13_linux_cleanup.py`

- `tests/test_phase13_relay_contracts.py`

- `tests/test_phase13_render_scanner.py`

- `tests/test_phase13_runtime_coverage_source_bindings.py`

- `tests/test_phase13_scanner_stability.py`

- `tests/test_repository_preflight.py`

- `tests/test_windows_autonomy_contract.py`

- `tools/build_dynamic_capture_source_successor_r11.py`

- `tools/build_dynamic_capture_source_successor_r12.py`

- `tools/build_dynamic_capture_source_successor_r13.py`

- `tools/build_dynamic_capture_source_successor_r14.py`

- `tools/build_dynamic_capture_source_successor_r15.py`

- `tools/build_runtime_source_successor_r52.py`

- `tools/build_runtime_source_successor_r53.py`

- `tools/build_runtime_source_successor_r54.py`

- `tools/build_runtime_source_successor_r55.py`

- `tools/build_windows_release_source_manifest.py`

- `tools/render_scanner_admission.py`

- `tools/render_scanner_capture.py`

- `tools/repository_preflight.py`


There are 70 staged paths. The next step is the configured pre-commit hook and direct publication to main, followed by completion of CI on that exact SHA before any further push or deployment. No Phase 13 deployment SHA exists yet.


Operational verification remains PARTIAL. The earlier production exit-3 cause and fresh reconciliation remain unproved; post-market zero exits and current signed dashboard delivery do not resolve those prerequisites. The strict five-session ETF gate and subsequent five scanner sessions, including a provider-backed capture, remain unsatisfied. Weekly research remains capacity-blocked on the existing 2 GiB worker; no plans, disk, instance counts, local tasks, credentials, subscription limits or model-request authority changed.


Safety attestation: No gate, cost, test, or limit was weakened. No edge claim is made. Frozen strategy economics, risk controls, executor-only and paper-only authority, ownership rules and all predecessor artifact bytes are preserved. Authorized pinned-source changes are bound by the additive runtime and dynamic successors; pinned files are not falsely described as untouched. Unknown local/cloud activity and costs remain UNKNOWN where no actual receipt exists. No scanner broker mutation authority or runtime GitHub/source-modification authority was added.
