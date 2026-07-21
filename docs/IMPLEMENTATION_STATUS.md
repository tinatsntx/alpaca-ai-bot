# Implementation status

Last updated: 2026-07-21

Overall execution evidence label: **`PAPER_EXECUTION_PATH_VALIDATED`**  
Strategy evidence label: **`NO_EDGE_CLAIM`**

| Phase | Deliverable | Status | Evidence / remaining boundary |
| --- | --- | --- | --- |
| 0 | Baseline, source hashes, secret/dependency audit, call graph | Complete | `artifacts/baseline/`, `docs/AUDIT_*` |
| 0 | Sealed pre-change security scan | Complete | 4 medium, 2 low; scan ID in audit artifact |
| 1 | Permanent paper safety kernel | Implemented and verified | Exact host/account/profile/lease/arm/reconciliation gates; live-money routing remains forbidden |
| 2 | Typed modular authority boundaries | Implemented and verified | `alpaca_bot/` modules and import/static checks |
| 3 | Immutable events, causal data, deterministic replay, historical capture | Implemented and offline-verified | First-breakout anchor; v3 IEX-only capture with raw full-session bars, full-session five-second quote buckets, shared rolling-five feature derivation/full lineage, and content-addressed evidence; no historical provider capture is claimed without a runtime artifact |
| 4 | Isolated X retrieval, strict classifier contracts, and read-only market shadow | Alpaca market/calendar adapters and bounded zero-submit shadow engine implemented; offline contract-tested | Regular-session validation proved current IEX REST/stream freshness in the plumbing context; a full standalone provider shadow session and X/model runtime remain unverified |
| 5 | One deterministic ORB strategy and controls | Implemented; no edge claimed | Deterministic policy `ORB_30M_EXPIRY_5M_V1`; adaptive authority `SHADOW_ONLY`; registry champion `NO_TRADE` |
| 6-7 | Bounded meta-labeler and research plane | Implemented and offline-verified | Mechanics fixtures are not edge evidence; no qualifying broad historical dataset or promoted candidate exists |
| 8 | Fixed risk, intent/outbox, execution integrity | Provider lifecycle validated | Paper adapter submitted only persisted owned intents; probe cancel, entry fill, exact-owner recovery exit, stream/REST state, and fail-closed behavior observed |
| 9 | Immutable registry, promotion, rollback | Offline lifecycle implemented; registry champion `NO_TRADE` | Adaptive authority remains `SHADOW_ONLY`; no qualifying challenger or activation evidence exists |
| 10 | Idempotent leased research scheduler | Mechanics implemented and offline-verified | Empty-input jobs remain no-mutation |
| 10A | Generated Windows autonomy and production phase/session runner | Implemented and network-free tested; inactive | Six tasks are not installed, the exact one-time autonomous-paper acknowledgement is absent, and no installed-runtime provider lifecycle is evidenced |
| 11 | Loopback operator status server | Implemented and offline-verified | Read-only view; no order entry or paper executor |
| 12 | Unit/property/recovery/security suites | Complete | Full project and legacy-containment suites, static guard, compilation, dependency, and deterministic replay checks pass; see `artifacts/audits/offline_verification.json` |
| 13 | Post-rebuild Alpaca paper lifecycle | `VALIDATED` / infrastructure `OPERATIONAL` | Run `pval_20260721T135314Z_09802ddd8d06`; three terminal owned intents, flat, 0 open orders, 0 unresolved intents, 0 unowned modifications, then fresh-process reconciliation passed |
| 14 | Packaging and operations | Generated and offline-verified | README, AGENTS, pinned lock, runbook, scheduler/dashboard smoke, and recovery procedures exist; Windows installation/runtime activation was not performed |
| 15 | Private GitHub source control and offline CI | Established on V8 feature branch | Private remote and SHA-pinned credential-free workflow exist; runtime GitHub authority remains `NONE` |

## External changes and proof boundaries

- Provider-side rotation is `USER_CONFIRMED`, not independently provable by the software; provider revocation/audit-log review remains an operator responsibility.
- The bounded V4 validation made three paper submissions: an owned nonmarketable probe, a `$10` SPY entry, and the exact owned exit. No live-money request was possible or attempted.
- Validation run `pval_20260721T135314Z_09802ddd8d06` and its fresh-process reconciliation snapshot were flat with zero open orders; this is not a current broker query.
- No X or model-provider request was made.
- No Windows startup service or scheduled task was installed. The Windows host clock was observed about two seconds behind provider time; the integration now handles only bounded provider-ahead skew and still fails closed beyond five seconds.
- The sanitized baseline is published to a private GitHub repository. V8 feature work and offline CI remain development-plane only; runtime push/pull/source modification/merge authority is `NONE`.

## Remaining validation gate

Broker plumbing gate A is complete: **`PAPER_EXECUTION_PATH_VALIDATED`**. Strategy gate B is not complete: **`STRATEGY_EDGE_VALIDATED=false`**. The deterministic policy is frozen as `ORB_30M_EXPIRY_5M_V1`; adaptive-model authority remains `SHADOW_ONLY`; registry champion remains `NO_TRADE`; live-money execution remains forbidden. V8 fixed-fractional stop-risk sizing is frozen for ordinary strategy orders at initial stage `PAPER_CANARY`; the `$25` cap remains isolated to lifecycle testing. Sizing implementation does not itself activate paper authority or establish an edge.
