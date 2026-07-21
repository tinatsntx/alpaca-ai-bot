# Paper run report

Completion label: **`PAPER_EXECUTION_PATH_VALIDATED`**

Required evidence labels:

- **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**
- **POST_REBUILD PAPER EXECUTION: VALIDATED**
- **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**
- **DETERMINISTIC EXECUTION POLICY: ORB_30M_EXPIRY_5M_V1**
- **ADAPTIVE MODEL AUTHORITY: SHADOW_ONLY**
- **REGISTRY CHAMPION: NO_TRADE**
- **STRATEGY EDGE: NO_EDGE_CLAIM**
- **LIVE-MONEY EXECUTION: FORBIDDEN**

| Field | Result |
| --- | --- |
| Validated run | `pval_20260721T135314Z_09802ddd8d06` |
| Endpoint | Exact Alpaca paper endpoint |
| Symbol / maximum notional | `SPY` / `$10.00` |
| Owned intents | 3 terminal intents |
| Orders submitted / canceled / replaced | 3 / 1 / 0 |
| Filled entry / exit | `$10.00` market buy / exact `0.013410331` market sell |
| Nonmarketable probe | Owned limit buy submitted, acknowledged, and canceled |
| Final broker state | Flat; 0 open orders |
| Final local state | 0 unresolved intents; owned quantity 0 |
| Unowned objects modified | 0 |
| Restart reconciliation | Passed in a different application process |

## Provider lifecycle evidence

After the operator liquidated the preserved historical NVDA position, the dedicated paper account passed the regular-session read-only preflight, including fixed-host account/asset/clock/calendar queries, fresh IEX REST and stream evidence, the paper `trade_updates` stream, local integrity, and flat/no-open-order reconciliation.

The validated run then persisted deterministic owner-tagged intents before each broker mutation. Alpaca acknowledged and canceled the nonmarketable probe, filled the bounded SPY entry, filled the exact-quantity owned exit, and ended flat. A fresh application process reconciled all three intents as terminal against REST broker truth and proved zero positions, zero open orders, zero unresolved intents, matching account identity, and database integrity. Sanitized broker identities, event IDs, process IDs, and timestamps are in `artifacts/audits/post_rebuild_paper_lifecycle.*`.

## Fail-closed defects and exact-owner recovery

Provider validation exposed a local/provider clock-skew defect: Alpaca timestamps were about two seconds ahead of the Windows host clock. The original checks could misclassify a fresh quote or broker clock as future/stale, and one attempt stopped before any broker submission. The integration now accepts only a bounded five-second provider-ahead skew, continues rejecting larger skew, preserves the provider event timestamp, and samples the validation quote after the bounded stream probes. Correct host time synchronization is still operationally preferable.

During the validated run, the probe completed and the entry filled, but the original process then failed closed with `OwnershipViolation` before creating its exit intent. It froze new work and left the exact filled quantity durably attributable to the run. The exceptional `paper-validate-recover-owned` command re-proved the dedicated account, unchanged broker/local ownership, exact run and symbol, no conflicting orders, fresh market data, and the exact recovery confirmation before submitting only the owned exit quantity. It modified no unowned object. This was an incident-recovery continuation of the same run, not a new strategy decision or a broad liquidation.

The historical July 20 execution remains a separate user-confirmed, locally corroborated baseline in `artifacts/audits/historical_paper_execution_baseline.md`. It was not deleted or reclassified by the V4 lifecycle.

## Research and model result

This run validates broker plumbing only: submit, acknowledge, cancel, fill, exact-owner exit, restart, and reconciliation. It is not profitability evidence and its fills are excluded from alpha training. No candidate has passed the separate chronological research and shadow gates, so `STRATEGY_EDGE_VALIDATED` remains false, adaptive-model authority remains `SHADOW_ONLY`, and the registry champion remains `NO_TRADE`.
