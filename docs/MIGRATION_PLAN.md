# Migration and rollback plan

## Preserved facts

The original bot watched a mixed stock/ETF list, fetched recent market and X data, asked a model to choose buy/sell/hold and quantity, applied loose position/daily-loss checks, submitted market orders, and wrote a broad JSONL record. Its recovered non-executable source is preserved under `legacy_grok_baseline/`; source hashes and sanitized execution evidence are preserved under `artifacts/baseline/` and `artifacts/audits/historical_paper_execution_baseline.*`.

Unsafe behavior is intentionally not preserved: live capability, model-originated orders, implicit network imports, margin fallback, broad journal content, unbounded loops, unversioned package acquisition, and exception-as-flat logic are removed.

## Staged migration

1. **Containment:** do not execute the legacy entry point; restrict local credential/journal ACLs; require rotation.
2. **Characterization:** preserve source hashes and reproduce order dataflow only through network-free fakes.
3. **Compatibility cutover:** leave top-level modules as fail-closed shims and route `main.py` to the V4 CLI.
4. **Offline core:** validate typed records, immutable policy, leases, outbox/state machine, ownership, reconciliation, calendar/data health, deterministic strategy, replay, sentiment isolation, learning, and registry.
5. **Read-only provider evidence:** after credential rotation, preserve the IEX-only manual `capture-history` v3 path and use the adjacent scalable Nightly transport plus separately bounded live-data shadow runs to validate calendar/data contracts, raw-bar/quote parity, shared rolling-five features, feed entitlement, session handling, freshness, and reconstruction assumptions. The complete July 20 four-symbol backfill provider-validates the bounded normalization path through DIA's 283 observed plus 107 imputed bars within the fixed 120/10/30% limits. July 21 SPY provider-revalidates the exact-close exclusion: fixture SHA-256 `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and manifest SHA-256 `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c` preserve 390 accepted bars from 391 provider-response bars, the one excluded close-start bar, 1,606,132 raw quotes, 4,680 selected quotes, 5,843 events, and zero provider writes/orders. The prior mid-read implementation-change attempt was correctly discarded and is not a provider/data defect. Autonomy now retains the sole outer scheduler lease and uses an unscheduled research worker; manual CLI scheduling is unchanged. Historical capture does not advertise SIP; live shadow may validate an explicitly entitled feed separately. Every path retains `NO_TRADE`; provider evidence does not activate paper authority or prove full autonomy.
6. **Paper smoke:** only after the lifecycle/stream integration is composed and contract-tested, under a fresh bounded arm token, dedicated/flat proof, regular hours, fresh quote, and the $25 smoke envelope; use a deliberately non-marketable owner-tagged limit lifecycle.
7. **Canary and bounded:** progress one registry state/profile at a time only after the documented minimum sessions/decisions and zero safety violations.

## Data migration

The original decision journal is not imported as training data: it lacks canonical feed/availability/lineage fields and contains model/social/account material. It remains private audit evidence only. New research starts from immutable V4 capture/replay/dataset manifests, with reconstructed historical availability clearly separated from live observation. Paper fills inform execution-quality analysis, never alpha labels.

## Rollback

The immediate rollback target is always `NO_TRADE`. That demotion is leased, atomic, audited, and affects future intents only; it deliberately does not wait for off-hours or flat-account proof. Restoring any prior artifact is a separate activation requiring fresh authoritative evidence and the off-hours/flat/no-order gates. Open positions remain pinned to the artifact/run that created them. If a V4 operational regression occurs:

1. engage the kill switch and stop new candidates;
2. cancel only owned open orders;
3. exit only proven owned quantities when guarded data/session policy permits;
4. reconcile and preserve a terminal report;
5. atomically select `NO_TRADE` for future runs;
6. release the lease and stop all started processes;
7. fix and rerun narrow, full, static, replay, and affected integration checks.

Do not roll back to the original executable bot. The compatibility shims intentionally refuse its broker and model-order interfaces.
