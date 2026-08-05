# Strategy-as-data grammar

Phase 8 Stage 2 adds a second genome family to the brokerless evolution arena. Parameter genomes remain supported unchanged. Grammar genomes are immutable JSON data interpreted only by the sealed arena interpreter; they are not Python, prompts, commands, broker requests, or executable source.

## Artifact contract

A `strategy-grammar-v1` document has five exact material fields plus integrity:

- `artifact_kind: STRATEGY_GRAMMAR` and a `grammar-<hash>` identity derived from the semantic grammar.
- `grammar.entry`: `CONDITION_ON_CLOSED_BAR` with a boolean comparison/logic tree over causal OHLCV features.
- `grammar.exit`: the bounded `FIXED_TARGET_MAX_HOLD` template.
- `grammar.stop`: the bounded `FIXED_BPS` template.
- `grammar.sizing`: `RISK_FRACTION_WITH_LEVERAGE_CAP`, bounded by the existing arena risk and leverage envelope.
- `authority`: arena entry only, long-only, `NO_TRADE` fallback, no paper-order/runtime-source/live-money authority.
- `integrity`: SHA-256 over canonical JSON excluding the integrity object. Files in the proposal inbox are separately named by the SHA-256 of their complete canonical LF-terminated bytes.

Numeric nodes are `BAR_VALUE`, `OPENING_RANGE_HIGH`, `OPENING_RANGE_LOW`, `ROLLING_MEAN`, `ROLLING_HIGH`, `ROLLING_LOW`, `BPS_OFFSET`, `RATIO_BPS`, and `CONSTANT`. Boolean nodes are `COMPARE`, `ALL`, `ANY`, and `NOT`. There is no symbol, side, order type, destination, provider, URL, file, command, prompt, or broker field.

## Sealed interpreter

`alpaca_bot/evolution/grammar_interpreter.py` owns every safety and resource limit. Artifacts cannot declare, enlarge, or override them. The v1 interpreter caps artifact bytes, tree depth, node count, structural complexity, indicator windows, feature lag, warmup, stop/target/hold/cooldown values, risk fraction, leverage, and per-episode evaluation steps.

At decision index `i`, the interpreter can read only the already closed bar at `i` and bars at earlier indices. Rolling windows end at or before `i`; opening-range nodes use only the fixed prefix. The evaluator then applies the same adverse execution, declared costs, stop/target ordering, sizing, equity, and drawdown logic used for parameter genomes. Missing data or an exhausted budget fails closed rather than producing a candidate.

## Evolution and promotion

Verified inbox proposals enter exactly one next campaign as seeds. Campaigns can tune fields or compose new `ALL`/`ANY` filters, but every child is recompiled under the sealed caps before evaluation. Parameter and grammar genomes compete in the same market worlds, receive the same train/validation fitness, and remain subject to the same once-weekly ledgered holdout boundary.

A weekly grammar winner is published as the same `arena-strategy-data-v1` strategy-data envelope used by Stage 1, with interpreter identity `SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1`. Task F machine evidence and lifecycle registration treat it like any other arena winner. The envelope and interpreter still have no order-submission authority, and registration does not enable the adaptive paper overlay.
