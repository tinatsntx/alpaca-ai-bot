# Phase 12 report — runtime reliability and Linux service migration

Status: **IMPLEMENTED AND LOCALLY VERIFIED IN THE ISOLATED CLONE; MANDATORY
WINDOWS/UBUNTU CI AND DESTINATION-HOST ACTIVATION REMAIN OPEN.**

Phase 12 repairs the 2026-08-24 paper-session availability failure without
adding live-money authority, changing the frozen strategy, widening quote or
risk limits, deleting evidence, or claiming trading edge. No live checkout,
Windows task, private runtime, credential, broker, order, paid resource, or
Linux destination was changed during implementation or local verification.

## Verified incident and root cause

- The paper Session worker started at approximately 13:31Z and remained active
  until the Watchdog revoked entry authority at 16:04:27Z. The Session worker
  persisted `SESSION_CONTROLLER_AUTHORITY_REVOKED` at 16:04:33Z and exited
  safely with zero broker mutations before detection.
- The initiating Watchdog proof failed as
  `WINDOWS_RUNTIME_PRIVATE_ACL_UNVERIFIED`. The old verifier recursively walked
  roughly 231,750 runtime entries every five minutes. The growing cold-evidence
  tree brought the 150-second internal deadline, 180-second outer timeout, and
  250,000-entry ceiling into normal operation; later invocations alternated
  between success, query-limit failure, and timeout.
- This was a self-inflicted integrity-verifier availability failure, not market
  close and not proof of filesystem tampering. Raising the timeout or entry
  ceiling was deliberately rejected.
- The Session log separately recorded a Windows socket timeout followed by
  repeated Alpaca stream `connection limit exceeded` responses. That was a
  confirmed degradation, but it was not represented as the proven initiating
  cause of the authority revocation.
- The compact monitor incorrectly presented the Watchdog's later
  `WINDOWS_RUNTIME_FAULT_CLEARED` recovery observation as the earlier Session
  failure. A fresh Watchdog receipt also risked implying an active worker or
  current broker-flat proof when neither was established.
- Historical August candidate evidence included dispatch rejection as
  `quote_stale`. The current-source regression proved the narrow dispatch quote
  boundary without widening the five-second age limit or any spread, drift,
  sizing, exposure, or risk threshold.

Safety containment worked during the incident: entry authority failed closed,
the executor did not submit an order, and recovery did not fabricate a trade.
Phase 12 addresses the availability and observability defects while preserving
that containment.

## Task A — bounded hot-path integrity verification

- Replaced the recursive cold-evidence ACL walk on scheduled hot paths with a
  bounded proof of the actual authority boundary: exact scheduled-task
  contract, protected application/runtime ancestors, current control stores,
  credential identity, active session paths, and fixed launch inputs.
- Preserved handle-based final-path validation, containment, reparse rejection,
  single-link requirements where applicable, owner/DACL allowlists, protected
  inheritance, and lease-held identities through child-process completion.
- Separated confirmed mismatch from verifier availability failure. Confirmed
  tamper remains terminal and fail closed; unavailable ACL proof suspends new
  entries without destroying or rewriting the Session record.
- Removed the repository `.venv` from runtime authority. The Windows runtime is
  built from a sealed offline CPython 3.12 image and exact dependency inventory.
  The protected bootstrap leases all 5,925 dependency files through child exit
  and validates the exact nine-entry BootstrapV1 root.
- Added a pre-Python Windows Stage-0 boundary. It accepts only an exact local
  DOS-drive-rooted target, verifies independently supplied hashes, clears
  injection-sensitive environment values, and fails before target execution in
  ConstrainedLanguage. It does not bypass WDAC/AppLocker; FullLanguage remains
  an explicit deployment prerequisite.
- Added exploit regressions for permissive/wrong-owner ACLs, reparse or escaped
  paths, post-proof replacement, stale bootstrap content, poisoned dependency
  records, and held-file replacement. Each failure occurs before repository
  Python or broker/order side effects.

## Task B — bounded evidence storage and consumption

- Replaced cumulative per-poll full-session bar snapshots with
  `compact_iex_bar_delta_v3`. Each unique closed bar is stored once in normalized
  SQLite source rows; heads bind revision, predecessor, count, lineage,
  observed/imputed summaries, and the durable observed-row cursor.
- Added transactional `BEGIN IMMEDIATE` compare-and-swap for genesis and
  successor heads, bounded replacement handling, exact revision lineage, and
  deterministic terminal head references. Legacy v2 tables and APIs remain
  available; no prior evidence is deleted or rewritten.
- Added a durable eligible-tail summary bound to the exact predecessor head and
  requested window. An unchanged poll now performs a bounded primary-key lookup
  instead of `MAX(rowid)` over the bar table. The real SQLite VM-step proof is
  constant: 84 steps at 10, 100, and 390 bars. The committed gate is at most 256
  steps with at most 64 steps of spread.
- The real-store full-session regression executes 18,720 plans for four symbols
  across 390 minutes and 12 polls, with exactly 1,560 CAS/source deltas, four
  final heads, and a bounded SQL trace. Repeat polls perform zero evidence work.
- The promotion consumer validates content-addressed v3 lineage and exact
  terminal heads, fails closed for incomplete or mixed-version evidence, and
  keeps whole-set behavior: one invalid Session yields no promoted receipts.
- Closed the SQLite path-swap TOCTOU. The consumer reads the database through a
  no-follow descriptor, verifies file identity before and after the bounded
  read, deserializes those bytes into an in-memory read-only SQLite connection,
  and revalidates base and sidecar identities even on failure. Swap/open attack,
  legitimate database, and missing-deserialize controls are committed.
- Verification remains bounded and concurrent with four workers. Unexpected
  worker errors and deadline exhaustion fail closed with an empty result rather
  than exposing partial evidence.

## Task C — stream ownership and reconnect safety

- Enforced one owned stream adapter per Session generation with an explicit
  lease. Stale callbacks cannot publish into a successor generation.
- Before reconnect, the supervisor closes and joins the prior adapter within a
  bounded deadline. Shutdown order respects downstream dependencies and does
  not leave a second stream owner alive.
- Reconnect uses finite exponential backoff. Socket failure followed by
  connection-limit exhaustion is classified and bounded rather than creating a
  restart storm.
- REST repair remains GET-only and never creates entry, executor, broker-write,
  or order authority. Focused regressions prove cleanup, one owner, bounded
  attempts, callback isolation, and zero order side effects.

## Task D — dispatch quote regression proof

- Reproduced the Aug. 17/19/21 stale-quote sequence against current dispatch
  composition.
- Confirmed that the admitting decision quote remains causal evidence while a
  separately observed dispatch quote is subject to the unchanged clock, age,
  drift, spread, and notional gates.
- No speculative production change was made to `execution.py`; the five-second
  quote-age ceiling, spread/drift bounds, position sizing, exposure, strategy,
  risk policy, universe, and one-entry authority are unchanged.

## Task E — truthful operator status

- The terminal Session receipt and later Watchdog/controller recovery are now
  rendered as separate facts. `SESSION_CONTROLLER_AUTHORITY_REVOKED` remains the
  Session failure even if a later GET-only recovery observation reports
  `WINDOWS_RUNTIME_FAULT_CLEARED`.
- `Fresh` describes only the age of the Watchdog receipt/heartbeat. It does not
  claim that the Session worker is active, a market stream is current, broker
  flatness was reverified, or entry authority was restored for a terminal day.
- The dashboard and compact monitor retain sanitized, read-only status. Linux
  installation, host-contract, platform, and receipt fields fail closed when
  incomplete or mixed with a Windows proof.
- A scanning status cannot render green until the current decision-data
  validation has completed. Focused monitor regressions cover the scanning,
  missing-decision-data, and validated-decision-data transitions.

## Task F — Linux `systemd` migration package

- Added repository-native premarket, Session, Session-end, Nightly, Weekly, and
  Watchdog service/timer templates with fixed absolute repository/state roots.
  Units require a dedicated unprivileged service user, `UMask=0077`,
  `NoNewPrivileges=true`, bounded restart behavior, and persistent state outside
  the checkout.
- Added an isolated Python launcher and phase entrypoint that reject ambient
  import paths and startup hooks. No generic broker endpoint override or live
  endpoint option is provided.
- Added a root-only runtime sealer and a static pre-Python C gate. The gate
  validates ordered receipts, exact metadata, link/containment policy, source
  and runtime manifests, native ELF dependencies/RPATH closure, and the
  seal-bound marker before unprivileged Python starts.
- Added idempotent plan/install/verify/uninstall operations and a dry-run
  migration inventory. The dry run hashes required public files and excludes
  `.env`, credentials, runtime state, logs, and private evidence. Installation
  does not enable or start services by default.
- Both Linux inventory consumers now use one fail-closed source-closure loader.
  It authenticates the canonical r24 identity, authority, complete row topology,
  stable release inputs, current bound bytes, and the post-r24 Windows release
  manifest union; additions, omissions, links, private paths, and caller drift
  are rejected. The loader deliberately does not embed r24's final content hash
  in an r24-bound source file, which would create an unsatisfiable self-hash
  cycle. The final r24 artifact is instead bound by the subsequently generated,
  self-excluding release manifest and its out-of-band trust input.
- Added mandatory Ubuntu CI steps for exact static compilation, root-owned
  image sealing, tamper regressions, installed-unit verification, and a safe
  systemd import fixture. Local Windows/WSL inspection is not represented as a
  substitute for that CI gate.

## Windows release-source and additive source binding

- Existing r23 and all earlier baseline/amendment artifacts remain immutable.
  The fixed r23 predecessor is
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260819_r23.json`,
  byte SHA-256
  `495aac7c8a0f967ace2b0334504b010db91b098546495cc77dac21b26c9cf9c6`,
  canonical content SHA-256
  `8138c238ac274fba9a8ae550d5ce49b1d5c70ffb66953a1a5aa43d952db88fb4`.
- Additive r24 is
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json`
  with schema `strategy-v1-runtime-v9-source-amendment-v24`. It contains 382
  exact public rows covering production source, immutable dependency artifacts,
  Windows/Linux operations, tests, builders, Phase 12 documentation including
  this report, and CI. It excludes itself and the subsequently built release
  manifest, and recursively verifies the immutable predecessor artifact DAG.
- The official LF-normalized Windows CPython inventory is
  `ops/autonomy/windows-cp312-offline-runtime-manifest.json`, length 3,322,161
  bytes, SHA-256
  `0af8c14dc96c99b430e69a99a095ae159a44dc846b424eb005918896bab1d9ce`.
  LF normalization follows the repository's existing `.gitattributes`, so
  clean-checkout bytes equal the reviewed and staged bytes.
- The Windows manifest is
  `ops/autonomy/windows-release-source-manifest.json`, schema version 1 and
  manifest type `AAB4_WINDOWS_RELEASE_SOURCE_V1`, with 139 rows. It directly
  binds the protected bootstrap, eight wrappers, the Python application import
  closure, public research bindings, and the exact r24 artifact. r24
  transitively binds the broader operations/documentation/tests/CI closure.
  The manifest excludes itself.
- The release manifest accepts only the one exact r24 baseline identity as the
  baseline `research_binding`; an arbitrary or resealed baseline cannot be
  relabeled into that role. Every row carries exact size and SHA-256.
- Final r24 and release-manifest byte/content/aggregate hashes are intentionally
  not embedded here. This report must be frozen before r24 can hash it, and r24
  must be frozen before the self-excluding release manifest can hash r24. Those
  final values are derived afterward and belong in the release handoff and
  verification receipt. Stage-0 receives the final release-manifest SHA-256 as
  an independently authenticated out-of-band trust input.
- The immutable dynamic-capture r5/r6/r7 chain remains byte-for-byte unchanged.
  Additive r8 immutably binds the four reviewed drifts in
  `alpaca_bot/autonomy_service.py`, `alpaca_bot/dashboard.py`, `pyproject.toml`,
  and `ops/autonomy/run_dynamic_cohort_capture.ps1`. Its exact artifact is
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r8-387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f.json`,
  4,838 bytes, byte SHA-256
  `387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f`,
  canonical content SHA-256
  `4eacaa9d92d5185754c621a801ce4288de03080ac6a88701a26e17e1ee2dacbd`.
  Externally bound row pins prevent coordinated source/artifact resealing.
- Additive r9 supersedes only r8's now-stale `alpaca_bot/autonomy_service.py`
  row after the r8 external-pin module was added to the Windows private-ACL
  boundary. It does not rewrite r8 or change strategy, risk, capture parameters,
  or authority. Its exact artifact is
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json`,
  3,655 bytes, byte SHA-256
  `06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92`,
  canonical content SHA-256
  `bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5`.
  The separately r24-bound `dynamic_capture_r9_pins.py` fixes the exact artifact,
  immutable r8 predecessor, and one replacement row without creating a
  service/artifact self-hash cycle.
- Additive r10 preserves the immutable r8/r9 chain and supersedes exactly two
  effective rows after the dashboard HTTP repair: `alpaca_bot/dashboard.py`
  uses the r8-effective row as its predecessor, while
  `alpaca_bot/autonomy_service.py` uses the r9-effective row. Its exact artifact
  is
  `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260825_r10-6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad.json`,
  4,057 bytes, byte SHA-256
  `6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad`,
  canonical content SHA-256
  `647bea3457c1e907c43a2e355064f6481f6baec9ede968a2b4279801b32990ed`.
  The separately r24-bound `dynamic_capture_r10_pins.py` fixes the exact r9
  predecessor, artifact, and both replacement rows without a source/artifact
  self-hash cycle. Missing, ambiguous, tampered, wrong-predecessor, row/pin,
  current-source, ACL, and coordinated-reseal cases fail closed before the
  phase runner. No authority, risk, capture, strategy, or universe value
  changed.

## Touched paths

Production/runtime:

- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/autonomy_service.py`
- `alpaca_bot/dashboard.py`
- `alpaca_bot/dynamic_capture_r8_pins.py`
- `alpaca_bot/dynamic_capture_r9_pins.py`
- `alpaca_bot/dynamic_capture_r10_pins.py`
- `alpaca_bot/evolution/real_data.py`
- `alpaca_bot/linux_host_contract.py`
- `alpaca_bot/market_data_adapter.py`
- `alpaca_bot/production_session_engine.py`
- `alpaca_bot/production_session_market_data.py`
- `alpaca_bot/session_evidence_integrity.py`
- `alpaca_bot/session_market_stream.py`
- `alpaca_bot/session_stream_supervisor.py`
- `alpaca_bot/status_monitor.py`

Windows operations and release records:

- `ops/autonomy/Invoke-AutonomyPhase.ps1`
- `ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1`
- `ops/autonomy/install_windows_tasks.ps1`
- `ops/autonomy/new_windows_stage0_command.ps1`
- `ops/autonomy/prepare_windows_cp312_offline_image.ps1`
- `ops/autonomy/promote_windows_cp312_offline_image.ps1`
- `ops/autonomy/run_dynamic_cohort_capture.ps1`
- `ops/autonomy/run_watchdog.ps1`
- `ops/autonomy/uninstall_windows_tasks.ps1`
- `ops/autonomy/windows_task_status.ps1`
- `ops/autonomy/windows-cp312-offline-runtime-manifest.json`
- `ops/autonomy/windows-release-source-manifest.json`

Linux operations:

- `ops/linux_systemd/README.md`
- `ops/linux_systemd/__init__.py`
- `ops/linux_systemd/isolated_launcher.py`
- `ops/linux_systemd/isolated_phase.py`
- `ops/linux_systemd/linux_systemd.py`
- `ops/linux_systemd/run_phase.py`
- `ops/linux_systemd/runtime_seal.py`
- `ops/linux_systemd/templates/aab4-bootstrap.service.in`
- `ops/linux_systemd/templates/aab4-phase.service.in`
- `ops/linux_systemd/templates/aab4-phase.timer.in`
- `ops/linux_systemd/templates/aab4-runtime-gate.c.in`
- `ops/linux_systemd/templates/aab4-seal-runtime.sh.in`
- `ops/linux_systemd/templates/aab4-watchdog.service.in`

Documentation, workflow, builders, and preflight:

- `.github/workflows/ci.yml`
- `docs/LINUX_SYSTEMD_MIGRATION.md`
- `docs/WINDOWS_STAGE0_BOOTSTRAP.md`
- `docs/codex/PHASE_12_RUNTIME_RELIABILITY_AND_LINUX_MIGRATION.md`
- `docs/codex/reports/PHASE_12_REPORT.md`
- `tools/build_runtime_source_successor_r24.py`
- `tools/build_dynamic_capture_source_successor_r8.py`
- `tools/build_dynamic_capture_source_successor_r9.py`
- `tools/build_dynamic_capture_source_successor_r10.py`
- `tools/build_windows_release_source_manifest.py`
- `tools/repository_preflight.py`
- `tools/verify_release.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r8-387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json`
- `artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260825_r10-6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad.json`

Tests:

- `tests/test_aug14_autonomy_coverage.py`
- `tests/test_autonomous_canary.py`
- `tests/test_autonomous_session.py`
- `tests/test_autonomy.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_autonomy_service.py`
- `tests/test_build_runtime_source_successor_r24.py`
- `tests/test_build_runtime_source_successor.py`
- `tests/test_build_dynamic_capture_source_successor_r8.py`
- `tests/test_build_dynamic_capture_source_successor_r9.py`
- `tests/test_build_dynamic_capture_source_successor_r10.py`
- `tests/test_build_windows_release_source_manifest.py`
- `tests/test_core_execution_reconciliation.py`
- `tests/test_dashboard.py`
- `tests/test_dashboard_approvals.py`
- `tests/test_dynamic_cohort_capture.py`
- `tests/test_dynamic_watchlist_manifest.py`
- `tests/test_linux_systemd_migration.py`
- `tests/test_paper_streams.py`
- `tests/test_phase12_autonomy_runtime_coverage.py`
- `tests/test_phase12_autonomy_runtime_r1_r6_coverage.py`
- `tests/test_phase12_autonomy_runtime_r7_r12_coverage.py`
- `tests/test_phase12_autonomy_runtime_r13_r18_coverage.py`
- `tests/test_phase12_autonomy_runtime_r19_r23_coverage.py`
- `tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py`
- `tests/test_phase12_autonomy_service_r10_coverage.py`
- `tests/test_phase12_new_module_coverage.py`
- `tests/test_phase12_service_ui_coverage.py`
- `tests/test_phase12_session_stream_coverage.py`
- `tests/test_production_session_engine.py`
- `tests/test_production_session_engine_coverage.py`
- `tests/test_production_session_market_data.py`
- `tests/test_repository_preflight.py`
- `tests/test_session_evidence_integrity.py`
- `tests/test_session_market_stream.py`
- `tests/test_session_stream_supervisor.py`
- `tests/test_status_monitor.py`
- `tests/test_stock_stream_adapter.py`
- `tests/test_windows_autonomy_contract.py`
- `tests/test_windows_stage0_bootstrap.py`
- `tests/test_verify_release.py`

## Local verification evidence

- Task A Windows contract: 20 passed. Stage-0 contract: seven tests passed in a
  FullLanguage host; the managed local run passed available checks with three
  explicit language-policy capability skips. Combined Windows/Linux boundary:
  44 passed with four explicit capability skips.
- Task B consumer non-30-session suite: 31 passed with two capability skips.
  Store/coordinator suite: 38 passed. Full production engine: 31 passed with one
  capability skip. The real SQLite 18,720-plan regression and the 84/84/84
  VM-step regression passed.
- Tasks C/D focused stream and quote tests: 118 passed. The dispatch regression
  did not require a quote-age, risk, strategy, or execution-boundary widening.
- Historical fixture loading recognizes the exact Phase 12 implementation
  contract only as an isolated singleton cohort. The existing two-member
  completed-session compatibility family is unchanged, unknown identities
  still fail closed, and the focused real-data evolution module passed 16/16.
- Task E monitor/dashboard integration: 92 passed with one expected Windows
  symlink capability skip.
- Task F Linux migration suite: 17 passed with one local `systemd-analyze`
  capability skip. WSL `systemd-analyze verify` accepted the unit syntax; the
  Ubuntu runtime inventory and ELF-closure probes completed locally. Exact GCC,
  root-seal, tamper, and service-start execution remain assigned to mandatory
  Ubuntu CI.
- Final source-binding suite: r24 builder plus success/tamper/missing/
  ambiguity/predecessor checks passed 8/8. Release-manifest builder and exact
  r24 role checks passed. Arbitrary-baseline relabeling is rejected.
- The full autonomy-runtime module passed 134/134 after its immutable r14-r23
  ancestry assertions were preserved while final current-source comparisons
  were projected through the additive r24 closure. A fixed-CLI negative control
  now explicitly proves that r24 bound-file drift is rejected before either
  paper-preflight or swing-run can create a subprocess. No production verifier,
  command, authority, risk, or strategy behavior was weakened.
- Dynamic-capture r8 builder checks passed 4/4. The complete focused
  predecessor/successor integrity suite passed 37/37, including valid,
  missing/ambiguous, byte tamper, prior/row substitution, external-pin
  mismatch, coordinated reseal, and effective-source drift controls. The full
  autonomy-service suite passed 85 tests with one intentional removed-recursive-
  scan skip.
- Dynamic-capture r9 builder checks passed 4/4. The r9 runtime controls cover a
  valid terminal chain plus missing, ambiguous, byte-tampered, predecessor,
  row, external-pin, source-drift, and coordinated-reseal failures while
  retaining the immutable r5-r8 ancestry controls. The final Windows
  private-ACL boundary includes both r8 and r9 external-pin modules. The r9
  positive control reached the trusted phase, while missing, mismatched, and
  unverifiable proofs denied authority before the phase runner.
- Dynamic-capture r10 builder checks passed 4/4. Exact-chain and adversarial
  service controls passed 11/11, covering valid r8-to-r9-to-r10 continuity,
  missing/ambiguous/tampered artifacts, predecessor and row substitution,
  external-pin mismatch, source drift, coordinated reseal, and the pre-phase
  ACL gate. The terminal effective map preserves every unchanged row and
  verifies the final service and dashboard bytes.
- The preliminary, non-authoritative full verifier receipt
  `verify-release-20260825T001925Z-b436095c7272.json` exposed two integration
  issues rather than establishing a release pass. Unit discovery reached its
  former 1,800-second limit at 1,800.016 seconds. The offline runner completed
  2,078 tests in 2,119.179 seconds, and coverage completed the same 2,078-test
  set in 2,999.889 seconds; both then reported 51 failures and two errors from
  a legacy dynamic-watchlist manifest test that incorrectly treated r7 as the
  terminal source head at the time. A later discovery attempt collected 2,087
  tests and isolated all 46 failures and three errors to the service byte drift
  after r8 ACL hardening; additive r9 repairs that exact one-file terminal
  binding. A new full-suite receipt remains pending and is not claimed here.
- That legacy verifier now preserves exact r5/r6/r7 ancestry and projects final
  bytes through the externally pinned r8 successor and then through r9 only for
  the service row. Its direct module includes explicit r8 and r9 lineage-
  discontinuity negative controls. Release verifier tool version 2 uses
  deterministic per-check budgets:
  3,600 seconds for discovery, 2,700 seconds for the offline runner, and 3,600
  seconds for coverage. The latter budgets retain approximately 27% and 20%
  margin over the measured completions; no blanket timeout override is used.
  Every non-passing check now emits the same bounded 2,000-character tail
  retained in its receipt immediately, with JSON-mode diagnostics isolated on
  stderr and capture hashes unchanged. The focused verifier module passes
  16/16.
- A later full verifier reached 12 of 13 checks. Unit discovery passed 2,105
  tests, the offline gate passed, and coverage executed 2,107 tests; the only
  failing check was the unchanged coverage ratchet after Phase 12 source
  growth. No threshold or baseline was lowered. Five deterministic,
  artifact-authenticated loader suites now exercise the immutable r1-r23
  chain plus current r24/dependency and frozen-strategy failure boundaries.
  Their exact combined coverage and the authoritative final 13-check receipt
  remain gates and are not claimed by this frozen report.
- The post-coverage full gate then exposed a Windows HTTP teardown defect in
  the opt-in dashboard approval handler: it returned `415` before consuming a
  complete, bounded non-form body, so Windows could reset the loopback
  connection before the client observed the rejection. The handler now uses a
  finite-deadline exact read after the existing 16 KiB length bound, rejects
  incomplete bodies, and compares the normalized media-type token exactly.
  The original JSON rejection passed 1,000 consecutive loopback requests; the
  near-prefix bypass is rejected before the backend, parameterized mixed-case
  form submissions remain accepted, and the 70-test dashboard family passed
  with one expected symlink capability skip. The full coverage and release
  gates still remain unclaimed by this frozen report.
- A subsequent final-tree coverage attempt ran 2,219 tests successfully and
  evaluated every module. Its only remaining failures were the unchanged
  per-module ratchets for `autonomy_service.py` and
  `production_session_engine.py`; the overall suite itself passed. No baseline
  or threshold was changed. Eight deterministic r10/service coverage tests add
  57 executed service statements and measure 86.1095% in the focused union
  against the 80.89% ratchet. The engine coverage union now executes all
  262/262 statements, including the sanitized strategy timestamp-integrity
  failure path. Repository-wide coverage remains a final gate and is not
  claimed by this frozen report.
- Repository preflight tests passed 15/15. Worktree and staged-index preflight
  both report `PASSED` after exact tracking of the offline manifest, r24, and
  release manifest. Worktree and index bytes are equal for all three.
- Pinned Pyright 1.1.411 reports 0 errors, 0 warnings, 0 informations. Ruff
  0.15.22, `compileall`, PowerShell parsing, and `git diff --check` pass.

All listed counts are local evidence from this isolated clone or the explicitly
identified local FullLanguage/WSL capability checks. They are not a claim that
GitHub-hosted Windows or Ubuntu jobs have completed.

## Safety invariants

- Paper endpoint only; live-money execution remains structurally locked.
- No broker client or order mutation was created during implementation or
  verification.
- Frozen strategy, symbol universe, one-entry authority, long-only behavior,
  owned-intent-only mutation, `NO_TRADE` fallback, risk policy, sizing,
  exposure, quote age, spread, and drift limits are unchanged.
- REST fallback and recovery remain GET-only and cannot infer position/order
  ownership or create executor authority.
- Evidence is additive and content addressed. Existing runtime evidence and
  historical baseline/amendment artifacts are not rewritten or deleted.
- Private credentials, `.env`, runtime state, raw provider payloads, and private
  evidence are excluded from the release-source and migration inventories.
- Research remains shadow-only. No promotion, live routing, automatic risk
  expansion, or edge claim is introduced. The separately authorized Render
  worker is an availability migration only.

## Deviations and remaining gates

- Windows deployment requires a genuine FullLanguage Windows PowerShell host
  allowed by WDAC/AppLocker. ConstrainedLanguage fails before decode, hash,
  compilation, staging, or target execution; no policy bypass is implemented.
- Mandatory GitHub Windows CI has not been claimed complete. It must run the
  FullLanguage Stage-0 contract, Windows launcher/import-boundary checks,
  dependency/offline-image tests, and normal repository gates from the final
  source bytes.
- Mandatory GitHub Ubuntu CI has not been claimed complete. It must compile the
  exact static gate with warnings as errors, run the root sealer and tamper
  regressions, verify installed units, and start the safe systemd import
  fixture from the final source bytes.
- The repository offline runner, coverage gate, lock consistency, and complete
  release verifier remain release-receipt gates. The preliminary failed receipt
  is not release evidence; the parent integration run must rerun the final
  source bytes with the fixed per-check budgets after this report is frozen.
  No threshold or gate may be skipped or weakened.
- The owner subsequently selected the existing Render workspace and authorized
  a paid background-worker destination. The repository now contains one
  worker-only Blueprint, pinned Docker base, hash-locked Linux wheels, runtime
  dependency inventory, external secret-file contract, one persistent disk,
  non-root process, singleton lock, independent watchdog lane, and the unchanged
  Chicago schedule. Render's Blueprint validation API accepts the definition.
- Render owner bootstrap remains a distinct one-shot command. It must not run
  until the actual Render host/disk/secret probe passes, the Windows executor
  is stopped and disabled, and broker truth proves no owned open order,
  position, or submit-unknown state. A fresh/restored disk cannot infer this
  approval, and no order is required to prove availability.

## Closing attestation

No gate, cost, test, or limit was weakened. No edge claim is made. Existing
baseline and amendment artifacts are untouched; only additive successors were
created.
