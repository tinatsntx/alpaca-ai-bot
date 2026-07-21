# Current V4 architecture

## Components

| Boundary | Responsibility | Authority |
| --- | --- | --- |
| `data` / `market_calendar` / `historical_capture` | Canonical events, feed/freshness, official sessions, exact-host read-only Alpaca adapters, and v3 IEX-only content-addressed full-session replay capture with raw-bar/quote and shared-feature parity | Read immutable market inputs only; historical availability assumptions stay explicit |
| `strategy` | One deterministic opening-range momentum strategy and no-trade/price-only controls | May create a candidate; cannot size or submit |
| `sentiment` | Provider-agnostic fixed-query retrieval and strict classification contracts | Current shadow policy records only `ABSTAIN`/factor 1; no broker/risk access |
| `learning` / `research` / `meta_dataset` / `meta_trainer` | Preregistered multi-scenario research, append-before-result trials, causal mature-outcome dataset construction, drift primitives, and a deterministic bounded logistic meta-labeler with chronological splits | Immutable offline evidence only; cannot access broker mutation |
| `autonomy` / `adaptive_governance` | One-time-bootstrap paper state, fixed machine transitions, and evidence-gated adaptive artifact progression/demotion | Broker-neutral control plane; starts fail-closed |
| `autonomy_runtime` / `autonomous_session` / `autonomous_canary` | Gated phase runner, exact Strategy V1 HMAC provenance, deterministic session lifecycle, and restart-safe exact-owner recovery | Lazily composes the existing paper executor only after bootstrap and machine gates; generated tasks are not installed and authority is currently disabled |
| `model_registry` | Hash/schema/lineage verification, trusted-evidence lifecycle gates, and crash-recoverable pointer transactions | Paper activation may select a future-run pointer only with trusted evidence |
| `safety` / `config` | Permanent paper policy, exact account/host/mode/profile/TTL gates | Can only reject or reduce authority |
| `storage` | UTC append journal, durable intents/outbox, leases, ownership | Transactional local truth |
| `execution` | State machine and one authorized intent consumer | Sole component allowed to request paper submission |
| `broker` | Exact-host read-only Alpaca client, private mutation transport, and offline fake | Mutation requires one-time durable executor dispatch proof |
| `reconciliation` | Broker/local truth comparison and freeze recovery | Owner-scoped cancel/exit only |
| `replay` / `live_shadow` | Deterministic event playback plus bounded zero-submit shadow decisions and counterfactual lifecycle/P&L | Shadow builds broker-neutral order plans and creates zero order intents/client IDs/mutations |
| `scheduler` | Leased/fenced idempotent job records | Nightly can finalize fixture data; weekly can evaluate fixtures, train the bounded overlay from observations, or do both; empty jobs remain no-mutation |
| `dashboard` | Sanitized loopback safety, model, historical capture, research/meta-dataset/meta-training, replay/shadow, market-health, scheduler, and reconciliation view | Read-only; no executor or order-entry composition |
| `cli` | Explicit historical capture/replay/research/meta-training/scheduler/dashboard commands, credential-gated read-only shadow/preflight, and a signed execution-plumbing-only paper lifecycle plus second-process reconciliation | No live-order mode; legacy generic paper commands remain blockers, while the separate autonomy service is implemented but inactive pending its one-time bootstrap and installed-task evidence |

## Modes

Only these modes exist:

1. `offline_backtest`
2. `historical_replay`
3. `live_data_shadow`
4. `live_data_dry_run`
5. `alpaca_paper_smoke`
6. `alpaca_paper_canary`
7. `alpaca_paper_bounded`

The first four have zero submission allowance. The final three are legacy V4 compatibility envelopes, not evidence that an autonomous runtime is active. The frozen deterministic policy is `ORB_30M_EXPIRY_5M_V1`; adaptive-model authority is separately `SHADOW_ONLY`, and the registry champion is `NO_TRADE`. Before the exact one-time bootstrap and fixed machine gates, autonomous order authority remains disabled. Ordinary Strategy V1 orders are governed by the human-preregistered V8 `FIXED_FRACTIONAL_STOP_RISK` policy, initially at `PAPER_CANARY`; the maximum `$25` path is isolated to broker lifecycle validation. Core arm, lease, risk, intent, state-machine, stream, reconciliation, recovery, and restart behavior is verified with network-free fakes, and the bounded validation composition has one provider-backed lifecycle plus restart proof.

## Durable state

SQLite stores leases, job runs, intents/outbox state, order transitions, owned fills/quantities, reconciliation events, and minimized audit records. Immutable datasets, trials, models, and run reports use canonical JSON plus SHA-256. Partially written artifacts are never active. Registry pointer/audit changes use a content-hashed durable pending transaction, atomic replacement, and fenced recovery across complete writes. A torn final JSONL lifecycle-record append still fails closed and requires manual journal repair; no paper authority is granted in that state.

## Tested product paths versus provider proof

The tested execution modules enforce configuration, lease, account binding, bounded arm, risk revalidation, write-ahead intent, one-time dispatch proof, unknown-submit reconciliation, ownership, and freeze behavior. Replay, fixture research, dataset construction, and live shadow reuse the production price/risk path. Offline research evaluates declared optimistic/base/stressed/severe execution scenarios, writes immutable reports, and can compare a strictly causal sentiment overlay with the price-only control. The dataset builder turns chronological sessions into canonical trainer observations only after their deterministic horizon matures, with fixed predecision features and market-data lineage. The bounded logistic trainer uses chronological partitions, train-only normalization, and a fixed four-trial search; it emits only `ACCEPT`, `VETO`, `REDUCE`, or `ABSTAIN` decisions and cannot increase participation.

The read-only Alpaca calendar/market-data adapters, bounded REST source, historical fixture capture, and zero-submit live-shadow session are implemented and contract-tested with network-free transports. Historical capture v3 is IEX-only, requests raw full-session one-minute bars, deterministically buckets quotes across the full official session, requires complete bounded pagination, and publishes immutable fixture/manifest pairs. Its feature events come from the shared causal rolling-five derivation and carry full event/hash lineage. It reconstructs historical availability under `historical-reconstruction-fixed-latency-v3` rather than claiming later retrieval time was historical delivery time. The credentialed shadow CLI path is gated on truthful provider-side rotation and writes a sanitized terminal status for the dashboard. None of those research/shadow paths has order authority.

The separate validation-only composition now has provider proof for fixed-host account/asset/clock/calendar queries, regular-session IEX REST/stream freshness, paper trade updates, owned order submit/cancel/fill/exit, and fresh-process reconciliation. Validation snapshot `pval_20260721T135314Z_09802ddd8d06` ended flat with zero open orders and no unowned modification; this is not a current broker query. Provider testing found about two seconds of local/provider clock skew; validation accepts only a five-second provider-ahead envelope and keeps raw timestamps while larger skew fails closed. The primary process also stopped with `OwnershipViolation` after its owned entry fill. Its exceptional recovery process re-proved the exact run/position and created only the matching exit before the read-only restart proof.

## Current external state

Provider-side credential rotation is `USER_CONFIRMED`; that attestation is not the missing exact autonomous-paper acknowledgement. The validated lifecycle and different-process restart snapshot was flat with zero open orders. That run's probe, entry, and exit intents were terminal; owned quantity and unresolved intent were zero. Strategy V1 and V8 risk policy are frozen, but the separate one-time autonomous paper enablement and installed scheduler evidence do not yet exist. Adaptive authority remains `SHADOW_ONLY`, registry champion remains `NO_TRADE`, no edge is claimed, and live-money execution is structurally forbidden. Runtime GitHub authority is `NONE`: automatic pull, source modification, push, merge, and auto-merge are disabled even though development source is maintained in a separate private repository.
