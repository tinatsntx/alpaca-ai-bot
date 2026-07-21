# Target architecture and invariants

V4 implements the smallest local architecture that can preserve causal research and bounded paper execution without cloud infrastructure.

## Data and decision path

```text
Alpaca data / replay fixture
  -> normalize + explicit feed provenance + availability timestamp
  -> official session and data-health gate
  -> closed-bar feature snapshot
  -> deterministic ORB candidate (or no candidate)
  -> optional shadow sentiment classification
  -> ACCEPT / VETO / REDUCE / ABSTAIN
  -> portfolio coordination
  -> immutable fixed-risk evaluation
  -> durable approved intent + deterministic owner client ID
  -> one leased paper executor
  -> broker update/fill/correction state machine
  -> ownership ledger + continuous reconciliation
```

The first closed bar that confirms the post-range breakout anchors at most one preregistered opportunity per symbol/session; later bars cannot replace it. The signal event cannot fill on the same event that completed the feature. Sentiment is usable only after its recorded availability time. Missing, stale, delayed, conflicting, out-of-order, or unexplained state produces no new entry. In the current implementation, sentiment is shadow-only: proposals are retained as counterfactuals and the applied action remains `ABSTAIN` at factor `1`.

## Research path

```text
all eligible/rejected/counterfactual decisions
  + point-in-time market data (never paper-fill outcomes as alpha labels)
  -> horizon maturity check
  -> immutable dataset manifest + purge/embargo split
  -> one bounded change / bounded grid / fixed seed
  -> optimistic/base/stressed/severe evaluation
  -> append trial before metrics are known
  -> immutable JSON candidate + SHA-256
  -> offline -> replay -> shadow -> paper canary -> paper champion
```

Drift may schedule analysis, lengthen shadowing, quarantine a model, or select `NO_TRADE`. Fixed evidence gates may promote or demote only within their predeclared policy; drift cannot promote itself, expand risk, add a strategy, edit source, or write source-control state.

## Enforcement depth

The implemented paper-only core enforces routing at four layers. The autonomous phase/session/canary path is implemented in front of the validated executor but remains inactive until the generated tasks are installed, the exact one-time autonomous-paper acknowledgement exists, and every fixed machine gate passes. The separate signed execution-plumbing validation path remains independently runnable only after rotation, enrollment, and fresh read-only provider proof. The market/calendar shadow path has zero submission authority:

1. Typed configuration has no live or generic broker setting.
2. The central safety guard accepts only an order-capable paper mode and the exact policy host.
3. The adapter is paper-specific and cannot be constructed by ordinary tests/research paths.
4. Static checks reject live hostname literals, generic overrides, mutable legacy switches, account-wide cleanup, dynamic dependency installation, removed PDT fields, and unsafe model deserialization.

The maximum `$25` envelope is test-only for the isolated broker lifecycle, not production strategy sizing. Production paper sizing uses the human-preregistered V8 fixed-fractional stop-risk policy against account equity, initially at `PAPER_CANARY`. This policy registration and implementation do not activate paper authority. Runtime GitHub authority is `NONE`: auto-pull, source modification, push, merge, and auto-merge remain forbidden.

## Degraded modes

- Provider outage: sentiment abstains; price-only/shadow comparison records the gap.
- Missing or stale data: no new candidate and data-health event.
- Severe drift/uncertainty: `NO_TRADE` for future candidates.
- Broker ambiguity: `submit_unknown`, stop retry, reconcile.
- Ownership mismatch: freeze new entries and preserve evidence.
- Unable to exit due to halt/stale data/broker failure: `UNABLE_TO_FLATTEN`, no unrelated cleanup.
- Scheduler overlap: second writer is rejected; monitoring remains read-only.
