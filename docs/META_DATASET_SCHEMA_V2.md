# Meta-dataset schema v2

`meta-dataset-v2` is the current narrow training view produced by
`alpaca_bot.meta_dataset`. It is not the complete performance/evaluation ledger.
The immutable Strategy Specification V1 document
`EVALUATION_DATASET_SCHEMA.md` remains byte-frozen as the preregistered record;
its references to `meta-dataset-v1` describe the legacy training view that
existed when that manifest was sealed.

V2 preserves the same five exact-decimal features:

1. breakout distance in basis points;
2. minutes from the official session open;
3. opening-range width in basis points;
4. relative volume; and
5. decision spread in basis points.

V2 additionally requires the exact frozen context-gated Strategy V1 replay
arm, the immutable first qualifying anchor, matching strategy and opportunity
hashes, complete causal feature lineage, and a mature observed-market outcome.
Outcome marks and maturity witnesses must be non-imputed market observations
that were observed and available before the official regular-session close.
A time-exit label must bind the first eligible market mark at or after the
fixed horizon and a later mark satisfying the registered latency floor;
heartbeats and other operational events cannot substitute a stale price.
An imputed continuity bar may not create a candidate, execute an entry, trigger
an exit, supply an outcome mark, witness maturity, or produce a meta label. Any
such dependency fails closed with a typed data-quality reason.

The view remains broker-free and excludes paper fills from alpha labels. It
has no registry, promotion, order, cancellation, replacement, position, or
live-money authority. A valid V2 dataset is research evidence only and does not
establish strategy edge.
