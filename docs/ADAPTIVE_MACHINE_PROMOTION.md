# Adaptive machine promotion

Phase 8 Stage 1 configures the existing adaptive-governance lifecycle with a sealed machine evidence authority. It is a broker-free control plane: it can register immutable arena strategy data in shadow, register one challenger as a paper canary after every machine gate passes, and demote that registration when health evidence decays. It cannot interpret strategy data, construct an order, submit an order, alter source, or reach live money.

## Sealed policy

The only production policy is `artifacts/baselines/adaptive_machine_gate_policy_v1.json`. The artifact is immutable framework, amendment-tracked by r12, and verified by both byte SHA-256 and canonical-content SHA-256 before use. Runtime values are not configurable.

| Gate | Sealed value | Rationale |
|---|---:|---|
| Minimum net holdout score | 25 bps after declared costs | Requires positive margin rather than accepting a zero-margin result. |
| Minimum holdout sample | 60 independent sessions | Retains the existing out-of-sample floor; access remains weekly and append-only ledgered. |
| Minimum live-shadow soak | 20 official sessions | Requires a multi-week observed soak before paper registration. |
| Minimum live-shadow decisions | 100 matched decisions | Prevents quiet sessions from satisfying the soak by time alone. |
| Maximum shadow/realized divergence | 500 bps | Bounds mismatch while tolerating limited timing and availability differences. |
| Maximum drawdown | 500 bps | Rejects unstable challengers before paper registration. |
| Maximum turnover | 1,500 bps per session | Allows a bounded round trip while rejecting cost-dominating churn. |
| Minimum evidence maturity | 28 calendar days | Prevents qualification from a short favorable cluster. |

Every mandatory gate has a strict, content-addressed JSON report tied to the policy hash, artifact hash, source evidence hashes, observation window, and fixed producer identity. Holdout evidence must carry a content-addressed append-only weekly-access ledger event. Paper fills are forbidden as alpha labels. Missing, stale, malformed, noncanonical, inconsistent, or tampered evidence rejects advancement or demotes to live shadow.

## Lifecycle and capacity

Completed weekly arena campaigns publish a content-addressed `STRATEGY_DATA` artifact and automatically register it in `LIVE_SHADOW`. Parameter genomes retain `NOT_IMPLEMENTED_STAGE_1` interpreter authority. Phase 8 Stage 2 grammar winners declare `SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1`; the interpreter can evaluate causal strategy data in the brokerless arena and weekly holdout path, but has no paper-order authority and does not enable the adaptive paper overlay.

The runtime scans `runtime/evolution/governance/promotion_inbox/` for direct, canonical, content-addressed proposal files. A proposal has no authority by itself. The inbox verifies its strategy artifact and the evidence authority independently re-verifies every source, metric, threshold, timestamp, and hash. Verified advancement moves `LIVE_SHADOW` to `TINY_PAPER_CANARY`; failed advancement stays shadow. Continuous-health failure or staleness demotes paper registration to shadow.

The existing exclusive paper pointer permits at most one adaptive challenger in a paper stage. Deterministic lanes remain separate and unchanged. `STRATEGY_DATA` paper-canary state is registration only in Stage 1: no interpreter exists, `paper_overlay_enabled` remains false, and no executor receives it.

## Receipts and fail-closed behavior

Each evaluation is appended to the hash-chained SQLite governance journal. Promotion and demotion receipts include the proposal hash, policy hash, exact source-report hashes, the exact report hash for each mandatory gate, gate results, prior/resulting stage, outcome, and the governance journal receipt hash. Content-addressed mirror receipts make inbox processing idempotent.

Malformed inbox entries are counted as rejected and remain available for operator inspection. Journal corruption, unsafe paths, policy drift, evidence inconsistency, or an unavailable authority fails closed. None of these paths can create broker or live-money authority.

The external research operator proposal inbox is separate from this promotion inbox. A verified grammar proposal receives only next-campaign seed status. It must win the ordinary arena, pass the ledgered weekly holdout boundary, accumulate independent live-shadow evidence, and satisfy every sealed machine gate before lifecycle registration can advance.
