# Controlled Alpaca paper execution validation

The post-rebuild paper execution path is provider-validated for broker plumbing. Legacy generic strategy commands remain safe blockers; the separate autonomous phase/session path is implemented and its exact one-time acknowledgement plus installed-task evidence now exist, while every runtime machine gate remains mandatory. The validation-only path is composed from the fixed paper adapter, bounded trade-update/IEX observers, startup reconciliation, signed short-lived authority, deterministic owned intents, exact-owner cancel/exit behavior, and fresh-process restart reporting. This proof does not validate strategy edge or unattended operation.

## Machine-readable preflight requirements

- Explicit mode is one of `alpaca_paper_smoke`, `alpaca_paper_canary`, `alpaca_paper_bounded`.
- Exact trading host equals `https://paper-api.alpaca.markets` at settings, adapter, and outbound transport layers.
- No URL override or generic broker destination exists.
- `AAB4_CREDENTIALS_ROTATED=true` is a truthful credential-rotation attestation. It is separate from the autonomous-paper acknowledgement and grants no order authority by itself.
- Credential categories are present but values are never printed.
- Full expected paper account ID matches broker truth.
- Dedicated account, account response, zero unexplained orders/positions, local integrity, and startup reconciliation all pass.
- The executor lease, exact validation profile, and fresh bounded authority match the run.
- Official calendar and broker clock agree that regular hours are open for the order type.
- Asset is active, tradable, unleveraged US equity/ETF, allowlisted, and fractionability matches `qty`/`notional` use.
- Data feed is explicitly `iex` or entitled real-time `sip`; delayed SIP/silent fallback is absent.
- Quote freshness, provider-skew, spread/volatility/gap/halt/correction gates pass.
- Daily submissions, completed round trips, simulated loss stop, gross exposure, same-symbol pending exposure, and exit-pending gates pass.
- Kill switch is clear and shutdown/cleanup deadline is recorded.

Every preflight failure emits a typed reason code and grants zero submission authority.

The autonomous production runner uses `--profile canary`, not the lighter
broker-plumbing smoke profile.  That profile additionally requires a dedicated
binding, the content-verified frozen Strategy V1 manifest, the exact V8
`PAPER_CANARY` policy hash, a current reconciled risk-budget snapshot, a valid
optional decrease-only capital-ceiling binding, and locally derived proof that
the live Alpaca host is rejected.  Its output contains hashes and states, not
account values or a full account identifier.

## Fixed maximum profiles

| Profile | Order notional | Gross exposure | Positions | Submissions/day | Round trips/day | Daily simulated-loss stop |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Offline / connectivity | $0 | $0 | 0 | 0 | 0 | $0 |
| Smoke | $25 | $25 | 1 | 4 | 1 | $5 |
| Canary | $25 | $25 | 1 | 4 | 1 | $5 |
| Legacy V4 bounded profile | $100 | $100 | 1 | 12 | 3 | $10 |

The maximum `$25` notional is test-only for this signed broker-plumbing lifecycle. The legacy absolute profiles are not ordinary strategy sizing. Strategy V1 uses the separately frozen V8 fixed-fractional stop-risk policy with account equity as its denominator and buying power only as a final 90% availability cap. The two authority paths remain isolated.

## Normal lifecycle procedure

1. Run read-only enrollment in a fresh process if no expected account ID exists; store it only in ignored local state and print only a hash/suffix.
2. Restart and run paper preflight during the regular session. Save only sanitized results.
3. Run `paper-validate-execution` with the exact test-only confirmation. It acquires the executor lease and creates a bounded internal authority; neither capability is accepted as a raw CLI argument or printed.
4. Persist every owner-tagged intent and deterministic client ID before transport.
5. Submit one clearly nonmarketable day-limit probe within the smoke cap; observe and cancel only that order.
6. Reconcile local/broker order, fill, position, and ownership state and exercise duplicate-client-ID handling without creating a second order.
7. Submit a tiny supported fractional/notional entry only while all current data/session/asset/risk checks pass.
8. Exit only the quantity attributed to the same run; stop new candidates at TTL and preserve evidence if flattening is impossible.
9. Terminate the mutation process, then run the restart command in a different process to prove terminal local state, flat broker state, and database integrity.

The normal commands are:

```text
python -m alpaca_bot.cli --state-root runtime enroll-paper-account --read-only --dedicated --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-preflight --profile smoke --symbol SPY --stream-ttl-seconds 5 --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-execution --symbol SPY --max-notional 10 --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_PATH_VALIDATION_ONLY --env-file .env
python -m alpaca_bot.cli --state-root runtime paper-validate-restart --run-id <run-id-from-prior-command> --env-file .env
```

Each command runs as a separate process. A preflight receipt is not reusable general order authority. No arm or signing secret is printed or accepted from the command line.

## Preserved validation in the autonomous control plane

Production autonomy does not repeat the maximum-$25 lifecycle above.  After a
fresh canary read-only preflight proves current dedicated-account broker and
local reconciliation, the phase runner invokes the argument-free local command:

```text
python -m alpaca_bot.cli --state-root runtime paper-verify-preserved-validation
```

That command accepts no evidence path or run identifier.  Code pins run
`pval_20260721T135314Z_09802ddd8d06` and the SHA-256 of four tracked immutable
validation artifacts, verifies their cross-document terminal facts, and then
matches the three exact terminal intents, hashed broker identities, flat owned
quantity, validation audit, account fingerprint, database integrity, and clear
freeze state in the private local ledger.  It constructs zero broker clients
and performs zero broker mutations.  Its local result is trusted for an
autonomy transition only when immediately paired by the fixed phase runner with
the fresh GET-only canary preflight.  Missing, modified, or mismatched evidence
blocks safely.

The explicit `paper-validate-execution`, owner-recovery, and restart commands
remain available only for deliberately authorized broker-plumbing validation
or incident recovery.  They are not in the production autonomy workflow
allowlist and are never invoked to activate the preserved baseline.

## Exceptional exact-owner recovery

`paper-validate-recover-owned` is an incident-recovery command, not an alternate entry point. Use it only when a validation run has already failed safe after creating a durable, uniquely attributable owned position and its normal cleanup could not create or complete the exit:

```text
python -m alpaca_bot.cli --state-root runtime paper-validate-recover-owned --run-id <failed-validation-run-id> --ttl-seconds 600 --state-timeout-seconds 10 --confirm PAPER_EXECUTION_OWNER_RECOVERY_ONLY --env-file .env
```

The command refuses recovery unless it can re-prove the enrolled dedicated paper account, exact failed validation audit/run markers, one allowlisted symbol, matching local fill-ledger and broker quantity, no foreign/open-order conflict, unchanged broker truth across the proof window, fresh regular-session data, bounded notional, and the exact literal confirmation. It creates no probe or entry, cannot adopt a manual position, and may submit only the exact owner-scoped exit. Failure freezes again; it never falls back to account-wide cancel/liquidate. After it returns flat, the separate `paper-validate-restart` command is still required.

## Validated result and defects discovered

Run `pval_20260721T135314Z_09802ddd8d06` completed the provider lifecycle on `SPY` with a `$10.00` maximum notional. Its terminal intents were:

- nonmarketable owned probe: `canceled`;
- fillable owned entry: `filled`;
- exact-quantity owned exit: `filled`.

The entry filled `0.013410331` SPY. The original process then failed closed with `OwnershipViolation` before creating the exit intent. The exceptional recovery command re-proved that exact durable ownership and sold exactly `0.013410331`; no unowned object was modified. A fresh application process then passed restart reconciliation with zero positions, zero open orders, zero unresolved intents, matching account identity, and database integrity. The sanitized evidence is in `artifacts/audits/post_rebuild_paper_lifecycle.*`.

Provider testing also exposed about two seconds of local/provider clock skew. An earlier attempt was blocked before any submission because a fresh provider timestamp was treated as future/stale. The corrected integration accepts at most five seconds of provider-ahead skew, rejects anything larger, preserves raw provider timestamps/event identities, refreshes local observation time after quote retrieval, and obtains the validation quote after bounded stream probes. This tolerance is not a substitute for fixing host time synchronization.

## Independent strategy gate

The evidence labels are **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**, **POST_REBUILD PAPER EXECUTION: VALIDATED**, **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**, **DETERMINISTIC EXECUTION POLICY: ORB_30M_EXPIRY_5M_V1**, **ADAPTIVE MODEL AUTHORITY: SHADOW_ONLY**, **REGISTRY CHAMPION: NO_TRADE**, **STRATEGY EDGE: NO_EDGE_CLAIM**, and **LIVE-MONEY EXECUTION: FORBIDDEN**.

`PAPER_EXECUTION_PATH_VALIDATED` and `STRATEGY_EDGE_VALIDATED` are independent gates. The tiny lifecycle proves submit, acknowledge, cancel/fill, exact-owner exit, restart, and reconciliation without waiting for the research-session minimum. It does not promote a model, activate autonomous strategy execution, or supply alpha-training labels. Adaptive-model authority remains `SHADOW_ONLY`, the registry champion remains `NO_TRADE`, and the deterministic frozen policy remains a separate paper-canary policy with no edge claim.
