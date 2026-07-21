# Percentage-of-equity risk audit (V8 pre-implementation snapshot)

## Audit identity and scope

- Observed at: `2026-07-21T18:30:12.8145838Z`
- V8 amendment SHA-256: `8251023f55b236659aa9503d4ad315e2567e33b7e93005f4bb426947f255c183`
- Baseline source inventory SHA-256: `4fa42146ff8f0b7c4467a8c3b8b71b0d08982d00028ef87da5e19ae6d79dc5a9`
- Baseline execution validation preserved: `pval_20260721T135314Z_09802ddd8d06`
- Scope: repository source and sanitized static artifacts only.
- Provider calls: `0`
- Broker clients constructed: `0`
- Credential files read or modified: `0`
- Order or position mutations: `0`

Line references below apply to the exact file hashes recorded in the companion JSON audit. The repository had no Git object store at this snapshot, so this is a content-hash and line-number audit, not a Git-diff claim.

## Executive finding

**V8 percentage-equity production sizing was not wired at the audit snapshot.** The active deterministic candidate path still emitted a fixed `$100` base notional, and the existing `FixedRiskEngine` bounded it with absolute profile caps plus a cash fraction. The autonomous canary path additionally enforced `$25` absolute order/gross limits. A broker-neutral `percent_equity_risk.py` module existed, but no production module imported it; it still reported that exact V8 values were unavailable and did not implement several newly supplied V8 requirements.

The maximum-`$25` broker-plumbing lifecycle is a separate signed test-only path and must remain isolated. Its continued existence is correct. The `$25` autonomous strategy canary is not that lifecycle and is superseded by V8 percentage sizing for ordinary strategy orders.

## Pre-change evidence: recovered Grok-era path

The recovered source is non-executable `*.py.txt` archive material, not current production authority. It nevertheless proves the pre-rebuild sizing behavior:

- `legacy_grok_baseline/source/config.py.txt:14-18` set a 12% per-name portfolio cap, 8% daily-loss gate, model confidence threshold, and `$25` minimum notional.
- `legacy_grok_baseline/source/execution.py.txt:57-67` accepted model-provided target quantity and confidence.
- `legacy_grok_baseline/source/execution.py.txt:96-116` rejected below a model-confidence threshold and read portfolio value, cash, and buying power.
- `legacy_grok_baseline/source/execution.py.txt:149-175` sized from the requested share count, a per-symbol portfolio-value cap, buying power, and cash. It had no stop-distance loss budget, pending-order risk, aggregate open-stop risk, or cluster heat.

Classification: the archived path was **target-share-led, confidence-gated, and buying-power/cash-constrained**. It is preserved for provenance only and must not be reactivated.

The current top-level compatibility interfaces do not retain that authority: `agent.py:12-21` always returns `hold`, and `execution.py:8-28` always rejects or skips execution.

## Current rebuilt production-path findings

### 1. Static notional remains the candidate size source

- `alpaca_bot/strategy.py:231-235` defines the frozen stop/target and a fixed `base_notional = Decimal("100")`.
- `alpaca_bot/strategy.py:298-313` makes that `$100` base notional part of the frozen V1 parameter set.
- `alpaca_bot/strategy.py:755-784` chooses the stop before emitting the candidate, but emits the fixed base notional rather than deriving quantity from the stop distance and equity.

The stop-ordering prerequisite is present, but stop distance is not currently used for entry sizing.

### 2. The wired risk engine is absolute-notional and cash-fraction based

- `alpaca_bot/config.py:70-84` defines `RiskProfile` with absolute order, gross, and daily-loss fields.
- `alpaca_bot/config.py:150-176` registers `$25` smoke, `$25` canary, and legacy `$100` bounded profiles.
- `alpaca_bot/config.py:187-202` defines a default one-percent-of-cash order fraction.
- `alpaca_bot/safety.py:670-724` converts candidate notional or quantity to requested notional, then caps it by absolute order notional, remaining absolute gross notional, and a cash fraction.
- `alpaca_bot/safety.py:744-762` may reduce the fixed request to that allowed notional or quantity.
- `alpaca_bot/autonomous_session.py:1518-1555` calls the executor's existing `FixedRiskEngine` and then the autonomous canary; it does not call the percentage module.

No account-equity denominator, stop-risk budget, execution buffer, liquidity cap, cluster-notional cap, pending-entry reservation, or aggregate open-stop-risk cap participates in this wired decision.

### 3. The autonomous strategy canary is still fixed at `$25`

- `alpaca_bot/autonomy.py:34-59` labels the `$25` profile as initial canary policy and sets absolute order/gross/daily-loss limits.
- `alpaca_bot/autonomous_canary.py:73-77` defines the `$25` order/gross constants and `$5` daily loss.
- `alpaca_bot/autonomous_canary.py:627-659` blocks a persisted strategy intent above `$25` before submission.
- `alpaca_bot/autonomous_canary.py:1399-1418` checks only absolute gross, position count, round trips, daily loss, and requested notional.
- `alpaca_bot/autonomous_canary.py:1612-1629` requires the executor to match the exact fixed canary profile.
- `alpaca_bot/autonomous_session.py:1920-1931` reports initial max-`$25` sizing and a separate percentage policy as pending or not authorized for that path.

This is an ordinary strategy path, not the plumbing-only lifecycle. V8 supersedes its fixed-dollar entry sizing.

### 4. Account state is insufficient for V8

- `alpaca_bot/domain.py:643-666` models only account ID, status, buying power, cash, and observation time.
- `alpaca_bot/broker.py:510-520` reads only `status`, `buying_power`, and `cash` from the account response.
- `alpaca_bot/autonomous_session.py:1575-1643` passes buying power and cash into the legacy `RiskContext`, but has no current equity, last equity/start equity, block flags, paper capital ceiling, high-water mark, drawdown, or risk stage.

Missing production facts include `equity`, `last_equity`, `trading_blocked`, optional `account_blocked`, session start equity, current equity, total account gross exposure, owned/pending stop risk, realized and unrealized session P&L, execution reserve, high-water equity, and drawdown. V8 must fail closed until those facts are fresh and reconciled.

### 5. Portfolio heat and pending risk are not reconstructed

- `alpaca_bot/storage.py:1825-1934` derives positions, cost notional, realized daily loss, and round trips only from owned fills. It does not reserve pending entry notional/risk or derive protective-stop risk and cluster heat.
- `alpaca_bot/execution.py:1219-1267` refreshes account, clock, asset, orders, and positions before a write and validates snapshot freshness.
- `alpaca_bot/execution.py:1305-1317` applies only the cash-fraction entry cap.
- `alpaca_bot/execution.py:1318-1353` detects unexplained orders and position mismatches, but does not calculate post-trade symbol, cluster, total gross, or total open-risk utilization.

Ownership and freshness controls are valuable and must be preserved in front of the new risk calculation. They do not substitute for V8 reservations and portfolio heat.

### 6. Buying power and confidence findings

- No current rebuilt production sizing expression uses Alpaca buying power as a budget. `RiskContext.buying_power` is carried at `alpaca_bot/safety.py:439-441`, but the wired cap at `alpaca_bot/safety.py:713-724` deliberately uses cash. This avoids buying-power-only sizing, but the V8-required final `available_buying_power * 0.90` availability cap is also absent.
- No current rebuilt production entry is sized upward from AI confidence. The adaptive envelope at `alpaca_bot/adaptive_governance.py:1758-1785` allows only fixed participation factors from zero through one, and `alpaca_bot/adaptive_governance.py:1811-1833` blocks paper use unless separately governed and prevents an increase over the deterministic size. At the snapshot, adaptive authority remained shadow-only.
- The same adaptive envelope still accepted only a fixed notional at or below `$25` (`alpaca_bot/adaptive_governance.py:1715-1747`), so it also requires integration after the percentage engine establishes the base risk size.

### 7. Existing percentage module is not production-wired

Observed `alpaca_bot/percent_equity_risk.py` SHA-256: `44056cdefaf715e32c44b94e061f904fba45f6366f11074bdb4c38f4c742a7bc`.

- `alpaca_bot/percent_equity_risk.py:1-11` describes a pure broker-neutral calculator.
- `alpaca_bot/percent_equity_risk.py:23-27` reports exact values as not provided and order authority disabled.
- `alpaca_bot/percent_equity_risk.py:159-179` has a partial portfolio snapshot.
- `alpaca_bot/percent_equity_risk.py:261-289` returns a pending fail-closed policy status.
- `alpaca_bot/percent_equity_risk.py:292-395` performs a stop-distance calculation, but uses start equity alone, omits the V8 execution buffer, buying-power reserve cap, liquidity cap, paper capital ceiling, stage/drawdown logic, total and cluster notional detail, and soft/hard daily-loss separation.
- Repository-wide symbol search found imports only in `tests/test_percent_equity_risk.py`; no production module imported `percent_equity_risk`, `PercentEquityRiskPolicy`, or `size_percent_equity_entry`.

Therefore the module was a useful partial implementation but **not wired, not complete against the supplied amendment, and not authorized for orders** at this snapshot.

## `$25` broker lifecycle isolation

The following path is intentionally retained and is not production strategy sizing:

- `alpaca_bot/paper_execution_validation.py:63-71` uses the explicit confirmation `PAPER_EXECUTION_PATH_VALIDATION_ONLY`, model ID `PAPER_EXECUTION_TEST_ONLY`, strategy ID `paper_execution_validation`, and hard maximum `$25`.
- `alpaca_bot/paper_execution_validation.py:160-201` enforces the `$25` limit inside a signed, expiring validation authority that cannot be generated by strategy output.
- `alpaca_bot/paper_execution_validation.py:393-402` documents the three fixed plumbing roles and states that no adaptive signal is generated.
- `alpaca_bot/paper_execution_validation.py:638-665` requires the signed validation authority before its bounded fillable entry.
- `alpaca_bot/cli.py:4000-4029` exposes the distinct `paper-validate-execution` command with a validation-only confirmation.

Truth: `broker_lifecycle_validation_cap = $25 TEST-ONLY`. This command may continue to prove submit, acknowledge, cancel, fill, exit, restart, and reconciliation. It must not be imported as the sizing policy for Strategy V1.

## Deprecated PDT/DTBP field audit

Production decision-logic references found: **zero** for:

- `pattern_day_trader`
- `daytrade_count`
- `last_daytrade_count`
- `daytrading_buying_power`
- `last_daytrading_buying_power`
- `pdt_check`
- `dtbp_check`

The only production-source occurrences were deny-list literals in `alpaca_bot/static_guard.py:37-42`; they do not read or influence an account decision. That deny list covered `daytrade_count`, `pattern_day_trader`, `daytrading_buying_power`, and `dtbp`, but did not yet enumerate the exact identifiers `last_daytrade_count`, `last_daytrading_buying_power`, `pdt_check`, and `dtbp_check`. The guard is therefore directionally correct but incomplete against V8's explicit list.

## V8 target policy registered by the amendment

For `DAY_ORB_V1` standard paper policy:

- `risk_per_trade_pct = 0.0025`
- `max_position_notional_pct = 0.05`
- `max_total_gross_exposure_pct = 0.10`
- `max_total_open_risk_pct = 0.0050`
- `soft_daily_loss_pct = 0.0075`
- `hard_daily_loss_pct = 0.0100`
- `max_concurrent_positions = 2`
- `buying_power_reserve_factor = 0.90`
- `leverage_cap = 1.0`

Initial autonomous `PAPER_CANARY` overlays tighter limits:

- `risk_per_trade_pct = 0.0010`
- `max_position_notional_pct = 0.02`
- `max_total_gross_exposure_pct = 0.02`
- `max_total_open_risk_pct = 0.0010`
- `hard_daily_loss_pct = 0.0025`
- `max_concurrent_positions = 1`

The canary amendment does not state a separate softer daily-loss percentage. It must not be invented; a policy implementation must explicitly document whether the standard soft threshold is retained as an additional tighter/looser gate or whether canary has no distinct soft threshold before the hard threshold.

`SWING_V1.execution_authority` must be `DISABLED_RESEARCH_ONLY`; no swing execution profile, gap-risk model, or qualified swing strategy was found.

## Completion truth at this audit snapshot

```text
broker_lifecycle_validation_cap: $25 TEST-ONLY
production_position_sizing_method: LEGACY_FIXED_NOTIONAL_WITH_CASH_FRACTION; V8 NOT WIRED
risk_denominator: NONE IN WIRED STRATEGY PATH; TARGET ACCOUNT_EQUITY NOT BUYING_POWER
risk_per_trade_pct: NOT ACTIVE; TARGET PAPER_CANARY 0.0010, DAY_ORB_V1 STANDARD 0.0025
max_position_notional_pct: NOT ACTIVE; TARGET PAPER_CANARY 0.02, DAY_ORB_V1 STANDARD 0.05
max_total_gross_exposure_pct: NOT ACTIVE; TARGET PAPER_CANARY 0.02, DAY_ORB_V1 STANDARD 0.10
max_total_open_risk_pct: NOT ACTIVE; TARGET PAPER_CANARY 0.0010, DAY_ORB_V1 STANDARD 0.0050
soft_daily_loss_pct: NOT ACTIVE; DAY_ORB_V1 STANDARD TARGET 0.0075; PAPER_CANARY DISTINCT VALUE UNSPECIFIED
hard_daily_loss_pct: NOT ACTIVE; TARGET PAPER_CANARY 0.0025, DAY_ORB_V1 STANDARD 0.0100
active_risk_stage: NONE; AUTONOMY BOOTSTRAP_REQUIRED
swing_execution_authority: NO EXECUTION PATH FOUND; TARGET DISABLED_RESEARCH_ONLY
live_money_authority: STRUCTURALLY_FORBIDDEN
edge_claim: NO_EDGE_CLAIM
```

Audit disposition: **IMPLEMENTATION REQUIRED; DO NOT CLAIM FIXED_FRACTIONAL_STOP_RISK IS WIRED.**

---

# V8 post-implementation verification

## Verification identity

- Verified at: `2026-07-21T20:35:06.5888081Z`
- Frozen Strategy Specification V1 SHA-256: `3bb250009cd971149645c003b7f699e8f14c1a2562c7dbfc04d39603427adb6b`
- Validation mode: offline and network-free
- Provider calls: `0`
- Broker clients constructed against a provider: `0`
- Broker submissions, cancellations, replacements, and position mutations: `0`
- Complete offline suite: `559 passed`
- Deterministic replay: `PASSED`, `network_calls = 0`

The pre-implementation findings above remain an immutable record of the state that was audited before V8 was wired. They are superseded for current source truth by this section; they were not rewritten retrospectively.

## Implemented production path

- `alpaca_bot/percent_equity_risk.py:86-277` registers exact, content-addressed `PAPER_CANARY` and `PAPER_STANDARD` policies. Canary has no invented soft limit; Standard uses the registered `0.0075` soft limit.
- `alpaca_bot/percent_equity_risk.py:279-579` defines the immutable equity-denominated risk snapshot and causal stop-distance request. Risk equity is the minimum of current equity, start equity, and the optional decrease-only paper ceiling; buying power is a final `0.90` availability constraint.
- `alpaca_bot/percent_equity_risk.py:755-1047` applies drawdown, reconciled post-state hard stops, soft/hard daily-loss, trade-risk, symbol-notional, total-gross, cluster, open-risk, execution-reserve, leverage, buying-power, and liquidity caps without upward rounding.
- `alpaca_bot/production_risk.py:162-888` persists content-addressed high-water, stage, paper-capital-ceiling, promotion, and drawdown-recovery governance. Promotion is evidence-gated and generation-bound; after a 3% drawdown, pre-drawdown receipts cannot immediately re-promote Standard after the five clean-session recovery at Canary. A 5% drawdown remains research-only.
- `alpaca_bot/production_risk.py:889-1604` reconstructs broker and local truth, including pending entries, partial fills, actual fill-to-stop risk, current broker market values, signed realized/unrealized session P&L, and execution reserve. Filled plus remaining authority cannot exceed the originally approved stop-risk budget, including adverse fills. Missing, unowned, over-authority, or inconsistent state fails closed.
- `alpaca_bot/autonomous_session.py:2037-2600` holds the existing sole-writer lease continuously across the decision snapshot, sizing, durable intent, and dispatch. The executor retains its final fresh broker-state reconciliation for out-of-band changes.
- `alpaca_bot/autonomous_session.py:1581-1795` resolves a prior owner-scoped recovery before a new session may scan. Startup drawdown is evaluated even when no strategy candidate exists, and verified-flat recovery uses GET-only reconciliation before entering the safe-disabled state. Although Standard registers an upper limit of two concurrent positions, frozen Strategy V1 is currently stricter: only one durable opportunity is accepted for the session and no position may carry overnight.
- `alpaca_bot/paper_execution_validation.py:63-67` retains the separate, explicit maximum-`$25` broker-plumbing authority. It is not imported as Strategy V1 sizing.

## Verification results

- Offline unit/integration suite: `559/559 passed`.
- Lint: `ruff 0.15.22`, passed.
- Targeted static typing: `pyright 1.1.411`, zero errors/warnings.
- Compile checks: passed.
- Static production-authority/live-host guard: `STATIC_GUARD_PASSED`.
- Dependency lock consistency and installed dependency check: passed.
- Secret-safe repository preflight: `PASSED`, `179` candidate files scanned, `0` findings; private local paths were excluded without printing values.
- Deterministic replay fixture SHA-256: `588d3abce4f1bd522618c168efecf67ec43344fbdc2b8cdd2e0e4096125bd06e`.
- Replay journal SHA-256: `2299b6381eae1d1e65093eaadf3d907a7075b0aa8bb6f237e380509d9d0b8b98`.
- Replay order-sequence SHA-256: `1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2`.
- Replay result SHA-256: `171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03`.

## Current completion truth

```text
broker_lifecycle_validation_cap: $25 TEST-ONLY
production_position_sizing_method: FIXED_FRACTIONAL_STOP_RISK
risk_denominator: ACCOUNT_EQUITY, NOT BUYING_POWER
risk_per_trade_pct: PAPER_CANARY 0.0010; PAPER_STANDARD 0.0025
max_position_notional_pct: PAPER_CANARY 0.02; PAPER_STANDARD 0.05
max_total_gross_exposure_pct: PAPER_CANARY 0.02; PAPER_STANDARD 0.10
max_total_open_risk_pct: PAPER_CANARY 0.0010; PAPER_STANDARD 0.0050
soft_daily_loss_pct: PAPER_CANARY NONE; PAPER_STANDARD 0.0075
hard_daily_loss_pct: PAPER_CANARY 0.0025; PAPER_STANDARD 0.0100
active_risk_stage: INITIAL POLICY PAPER_CANARY; RUNTIME NOT ACTIVE / BOOTSTRAP REQUIRED
swing_execution_authority: DISABLED_RESEARCH_ONLY
paper_order_authority: ENABLED ONLY AFTER EXISTING PAPER VALIDATION AND ONE-TIME BOOTSTRAP GATES
live_money_authority: STRUCTURALLY_FORBIDDEN
edge_claim: NO_EDGE_CLAIM
```

Post-implementation disposition: **V8 FIXED-FRACTIONAL EQUITY RISK IS WIRED AND OFFLINE-VERIFIED; CURRENT AUTONOMOUS RUNTIME REMAINS INACTIVE AND NO NEW BROKER LIFECYCLE WAS RUN.**
