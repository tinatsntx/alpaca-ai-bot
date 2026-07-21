# Post-rebuild Alpaca paper lifecycle

## Final evidence labels

- **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**
- **POST_REBUILD PAPER EXECUTION: VALIDATED**
- **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**
- **ADAPTIVE CHAMPION: NO_TRADE**
- **STRATEGY EDGE: NO_EDGE_CLAIM**
- **LIVE-MONEY EXECUTION: FORBIDDEN**

The signed, owner-scoped paper lifecycle completed on the exact paper host and a new application process then reconciled the durable ledger against broker REST truth. The account was flat with no open orders, no unresolved intent, and no unowned modification.

## Precursor and recovery history

The final validation includes the failed-safe steps that preceded it:

1. Run `pval_20260721T134509Z_bed6a3e935a2` was blocked by a stale pre-submit snapshot before any broker submission. Its one local intent had zero submission attempts and no broker identity; two broker lookups confirmed absence before the intent was terminalized as rejected with zero broker mutations.
2. Run `pval_20260721T135314Z_09802ddd8d06` canceled its nonmarketable probe and filled its `$10.00` SPY entry, then hit an `OwnershipViolation` before an exit intent was persisted. The failure was recorded at `2026-07-21T13:53:32.236033Z`; exact-owner cleanup was not yet flat, and no unowned object was modified.
3. The dedicated recovery command later submitted only the exact owned SPY quantity, `0.013410331`, and that exit filled. The account became flat with no open orders, pending a distinct-process restart reconciliation.
4. The first restart record at `2026-07-21T14:04:45.976607Z` proved flat broker and ledger state but left the exact `paper_validation_failed_safe` freeze active, so that record is retained as superseded incomplete evidence.
5. The final distinct-process restart at `2026-07-21T14:06:52.925965Z` repeated the flat reconciliation, atomically cleared only that exact validation freeze, and recorded no current freeze reason.

Provider event timestamps and local completion timestamps retain their recorded source clocks, so durable lifecycle sequence—not lexical ordering across those clock sources—defines the order above.

## Sanitized identity

- Run: `pval_20260721T135314Z_09802ddd8d06`
- Paper host: `https://paper-api.alpaca.markets`
- Account suffix: `2045`
- Account hash: `48b7bd65f85e`
- Symbol: `SPY`
- Maximum notional: `$10.00`
- Completed UTC: `2026-07-21T14:06:52.925965Z`
- Prior freeze: `paper_validation_failed_safe`
- Current freeze: `none`

## Sanitized commands

```text
python -m alpaca_bot.cli --state-root runtime paper-validate-recover-owned --run-id pval_20260721T135314Z_09802ddd8d06 --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_OWNER_RECOVERY_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id pval_20260721T135314Z_09802ddd8d06 --env-file .env
```

## Terminal intent states

- `fillable_entry`: `filled`
- `nonmarketable_probe`: `canceled`
- `owned_exit`: `filled`

The machine-readable report contains the sanitized stream event identities, local transition timeline, broker-identity hashes, REST reconciliation result, and restart process evidence. This validates broker plumbing only; it does not promote the adaptive champion or establish strategy edge.
