# Phase 7 report — Trading recovery, registered V1R2, and swing research

Status: PARTIAL

Task A (registered V1R2 day strategy and R5 binding): COMPLETE.

Exact verified-flat dispatch recovery: COMPLETE.

Task B (swing lane): PARTIAL. The broker-writing swing lane remains
`DISABLED_RESEARCH_ONLY` because the current immutable authority does not permit overnight
strategy execution or contain a preregistered overnight-gap model. A GET-only swing shadow
command was delivered instead.

Task C (gap-tolerant live IEX scanning): PARTIAL. The implementation, R6 source binding, and
all available offline non-coverage regression gates are complete. The isolated clone has no
provisioned `.venv`, and its system interpreter lacks the locked `coverage` package, so the
mandatory measured coverage gate remains pending integration. Open-session provider soak
evidence also remains pending and is not claimed.

## Task-by-task

1. Completed the narrow recovery for the captured 2026-07-28 flat-but-frozen lifecycle.
   The cleanup path accepts only one FILLED BUY entry, one zero-submit REJECTED expired exit,
   and one FILLED SELL replacement exit for the same run, symbol, and quantity. Both fills must
   have a submission attempt and broker identity. Fresh reconciliation, exact account binding,
   zero broker positions, zero broker open orders, terminal intents, zero local ownership,
   database integrity, exact controller reason, and a reason-and-timestamp CAS are required.
   This branch constructs only the GET-only preflight client; the mutation-capable broker
   factory is not called.
2. Preregistered `REGISTERED_V1R2` as a successor trial for the exact IEX universe
   `SPY, QQQ, IWM, DIA`. V1R2 changes only two day-entry gates: relative volume `1.25` to
   `1.10`, and eligible regimes from `RISK_ON` to `RISK_ON + RANGE_BOUND`. The 30-minute
   opening range, one-minute closed bars, five-minute half-open expiry, one immutable candidate,
   spread/freshness limits, 40 bps stop, 80 bps target, 60-minute hold, and long-only paper
   authority remain fixed.
3. Appended lifetime experiment-ledger record `strategy_experiment_record_000005`.
   Observations from 2026-07-27 through 2026-07-28 are explicitly calibration evidence and not
   independent validation. Production startup verifies the complete ledger hash chain and the
   exact V1R2 registration record before constructing the session engine.
4. Added `0.995` execution-drift headroom to all six exposure capacities: position, gross,
   leverage, cluster notional, total open risk, and cluster open risk. V8 percentage limits and
   the V8 policy hash are unchanged.
5. Persisted strategy version, specification hash, and manifest hash on each session.
   New sessions bind V1R2; legacy V1 and future V1R2 restarts reconstruct the exact owning
   strategy lineage. Decision evidence and terminal receipts report that per-run lineage.
6. Added `swing-shadow`, a fixed-origin IEX daily-bar GET-only counterfactual command.
   It excludes the current New York session, constructs no trading client, executor, intent,
   client order ID, or order plan, and reports zero submissions, cancellations, replacements,
   and position mutations.
7. Added exact reviewed-artifact allowlist entries for the content-addressed V1R2 manifest and
   R5 amendment. Repository preflight scans both files and reports no secret findings.
8. Corrected a wall-clock-dependent evidence test by pinning its temporary report mtime to its
   injected UTC test clock.
9. Extended the historical `alpaca_omitted_bar_causal_normalization_v2` contract into the
   production IEX bar coordination layer. A confirmed omission becomes a provenance-marked
   prior-close OHLC/zero-volume continuity record only after 60 seconds and only within the
   inherited limits: opening minute present, no more than 120 total, 10 consecutive, or 30%
   imputed minutes.
10. Kept every trade decision observed-data-only. Imputed minutes cannot enter the opening
    range, anchor a candidate, enter relative-volume/regime/ATR feature windows, or supply an
    executable or outcome mark. A dependency window touching an imputed minute produces an
    explicit `NO_TRADE` for that candidate bar.
11. Added feed identity, observed/imputed/normalized counts, maximum consecutive imputation,
    imputed fraction, and exact imputed event IDs to each per-symbol session `bar_batch`
    receipt. SIP gaps fail closed without imputation.
12. Sealed the bound strategy/runtime changes in additive R6. Strategy parameters, sizing,
    risk policy, symbol universe, and execution authority did not change.

## Files added or modified

- `.gitignore`
- `alpaca_bot/autonomous_canary.py`
- `alpaca_bot/autonomous_session.py`
- `alpaca_bot/autonomy_runtime.py`
- `alpaca_bot/bar_gap_policy.py`
- `alpaca_bot/cli.py`
- `alpaca_bot/percent_equity_risk.py`
- `alpaca_bot/live_bar_gap_normalization.py`
- `alpaca_bot/production_session_engine.py`
- `alpaca_bot/production_session_market_data.py`
- `alpaca_bot/scalable_historical_capture.py`
- `alpaca_bot/strategy.py`
- `alpaca_bot/strategy_v2_candidate.py`
- `alpaca_bot/swing_shadow.py`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json`
- `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260729_r6.json`
- `artifacts/research/strategy_experiment_ledger.jsonl`
- `artifacts/research/strategy_specification_v1r2_manifest-a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef.json`
- `docs/codex/reports/PHASE_7_REPORT.md`
- `tests/test_advancement_evidence.py`
- `tests/test_autonomy_ladder_manifest.py`
- `tests/test_autonomy_runtime.py`
- `tests/test_dynamic_watchlist.py`
- `tests/test_percent_equity_risk.py`
- `tests/test_live_bar_gap_normalization.py`
- `tests/test_production_session_engine.py`
- `tests/test_production_session_market_data.py`
- `tests/test_repository_preflight.py`
- `tests/test_strategy_v1r2.py`
- `tests/test_strategy_v1r2_manifest.py`
- `tests/test_swing_shadow.py`
- `tools/repository_preflight.py`

## Immutable evidence

- V1R2 specification SHA-256:
  `a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef`
- V1R2 manifest byte SHA-256:
  `ef91e39b7511dd959672386919ed2fbc1195bad5b3ec885be9ac5c1593e6be7e`
- Lifetime-ledger V1R2 record SHA-256:
  `4f91d70a04fbf5a40b9f07cf4ca597410dc310a3b4fd1ae6b418a4b1098d80d7`
- R5 content SHA-256:
  `1b90fce58d1a617c55910e423ea5f3ef05f6a11de7f0f153aba8b16f535502d6`
- R5 byte SHA-256:
  `6444aa0a3ebc2708b978ba9e1f4c129cc5c11311b5e04a584adb19b1ab3d6abd`
- R6 content SHA-256:
  `a6aa117ddc3cd20a7bb5b3fceeec4b4a4356f63bc3294c8ab20c94e3ed4c3665`
- R6 byte SHA-256:
  `5acaff978ac93d6c0d2632ca6a8b5b6eb48881adc2207ac4e68f89b7e50404a2`
- Preserved paper execution validation:
  `pval_20260723T142728Z_60efb81ca65e`

The R6 chain head is self-authenticated by canonical content plus effective source hashes.
Its external immutable trust anchor is the final reviewed Git commit and release tag recorded
after publication; runtime code deliberately has no Git authority.

R6 inherits that trust model and binds the effective strategy, runtime loader, session engine,
and market-data coordinator bytes. It also records that IEX-plus-imputation evidence is not
transferable: SIP never activates imputation, and a fresh SIP paper soak is mandatory before
any live-money stage advancement.

## Verification

Focused V1R2, session-lineage, manifest, recovery, R5, and swing suites:

```text
106 focused tests passed in the independent audit.
69 combined strategy, manifest, session, exact-recovery, and R5 tests passed.
11 repository-preflight tests passed.
```

Static, deterministic, type, lint, dependency, lock, and repository checks:

```text
STATIC_GUARD_PASSED
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
All checks passed!
0 errors, 0 warnings, 0 informations
No broken requirements found.
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
"findings": []
"secret_values_included": false
"status": "PASSED"
```

Complete offline verification:

```text
python -m unittest discover -s tests -v
Ran 1249 tests in 435.162s
OK (skipped=7)

tools/coverage_gate.py
Ran 1251 tests in 977.617s
OK (skipped=7)
COV000 coverage gate passed: overall 80.55%
```

The coverage gate invokes the repository's offline runner under coverage, so its 1,251-test
result includes the full discovery suite plus the two legacy root tests. No coverage baseline
was changed.

### Task C verification — 2026-07-29

Focused normalization, strategy, ATR, coordinator, session-engine, historical-capture,
repository-preflight, and R6 lineage tests:

```text
Ran 124 tests in 9.582s
OK

Ran 34 tests in 0.883s
OK
```

Complete offline network-denied runner after correcting the stale R5-only downstream lineage
assertion:

```text
Ran 1263 tests in 424.399s
OK (skipped=7)
```

The offline runner used an in-process import-only placeholder for `coverage.Coverage` because
the isolated clone has no `.venv` and the available system Python reports
`No module named coverage`. The two `test_coverage_gate` policy tests passed under that
placeholder, but no measured coverage data was collected and `tools/coverage_gate.py` was not
claimed as passed. No dependency was installed and no package or interpreter was borrowed from
the live checkout.

All other universal gates:

```text
STATIC_GUARD_PASSED
"determinism_verified": true
"network_calls": 0
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
No broken requirements found.
"findings": []
"secret_values_included": false
"status": "PASSED"
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
All checks passed!
0 errors, 0 warnings, 0 informations
R6_BINDING_VERIFIED 385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac
```

## Deviations and findings

1. The Phase 7 plan proposed an order-capable overnight swing lane. That was not implemented
   because it conflicts with the current frozen paper authority and lacks preregistered
   overnight-gap execution assumptions. `swing-shadow` provides evidence without silently
   expanding broker authority.
2. The WIP branch was not merged wholesale. It predates the two executor-recovery commits and
   would have regressed them. Required pieces were reapplied over `main`.
3. The executor adapter itself was not rebuilt or materially refactored. The new recovery
   composition is a narrowly proven GET-only finalization path in front of the preserved
   executor.
4. R5 cannot independently pin its own bytes while also binding the runtime file that contains
   its loader. The final commit/tag and the hashes above are therefore the external trust root.
5. No live runtime evidence or paper order was generated from this isolated implementation
   clone. Synthetic and contract tests prove mechanics only and make no edge claim.
6. Task C does not broaden the production universe, relax an entry threshold, or create a
   signal from derived data. It removes only the whole-session penalty for bounded IEX
   omissions; a fresh open-session soak is still required before calling provider behavior
   proven.
7. The master brief's pinned-file diff gate is nonempty because Phase 7 explicitly authorizes
   additive R5/R6 amendments to the bound strategy/runtime files. Those effective bytes are
   content-addressed by R6; the frozen parent manifests themselves were not modified.
8. The mandatory coverage measurement could not run in this isolated clone because its
   provisioned `.venv` is absent and the system interpreter lacks `coverage`. Per the offline
   dependency rule, no installation was attempted. Integration must rerun the unmodified
   coverage gate in the locked CI environment.

## Operator follow-ups

1. Fast-forward the live checkout to the published commit only when no scheduled process is
   using it, then let a fresh watchdog invocation finalize the already-flat frozen lifecycle.
   Verify the dashboard and local read-only status afterward. Do not manually submit an order
   for this recovery.
2. Retain V1R2 as `NO_EDGE_CLAIM` until independent chronological replay and live shadow
   evidence satisfy the frozen advancement criteria.
3. If overnight swing paper execution is still desired, preregister a separate authority
   amendment and conservative gap-risk/cost model before adding broker wiring.
4. Accumulate an open-session IEX soak with the new per-symbol counts. Before any future
   live-money stage advancement, move market-data entitlement to SIP and complete a fresh
   paper soak with zero imputation; do not reuse IEX-era performance evidence as proof.

## Safety attestation

Paper-only routing is preserved. No live mode or live endpoint was added. No credential or
private value was copied into, written into, logged by, or exposed in this change or its
validation. At runtime, the GET-only swing-shadow command uses the existing credential loader
solely for fixed-origin market-data reads and never constructs a trading client. No account-wide
cancel or liquidation was added. No gate, cost, test, or limit was weakened beyond the two
explicitly registered V1R2 admission changes and the conservative `0.995` sizing headroom. No
edge claim is made. The immutable V1, V8, V9, R1-R5, and Autonomy Ladder artifacts remain
untouched.

No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and frozen files are
untouched.
