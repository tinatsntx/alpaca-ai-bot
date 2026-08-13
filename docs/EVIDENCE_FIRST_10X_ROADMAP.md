# Evidence-First 10x Alpaca Roadmap

## Decision and current status

The program target is **10x trustworthy evidence capacity**, not a promised
return and not a target number of trades. The production ETF lane remains
paper-only. The new `EOD_LIQUID_CATALYST_SWING_V1` lane is implemented as a
brokerless shadow evaluator, but its Windows task is deliberately **not
installed or activated**.

Activation is blocked until a content-addressed proof covers five consecutive
planned SPY/QQQ/IWM/DIA sessions and one controlled restart drill. Each session
proof must bind at least four immutable source hashes covering its receipt,
denominator decisions, replay, and reconciliation. A summary-only claim cannot
unlock the task.

## Implemented contracts

### ETF reliability and causal diagnostics

- Timestamp faults remain fail closed. The session engine records only a
  sanitized stage, timestamp relation, feed, symbol, and evidence hashes; raw
  provider payloads and exception messages are excluded.
- Every planned ETF symbol produces a causal IEX decision-ledger row, including
  valid `NO_TRADE` outcomes.
- Session progress and terminal receipts append a separate paper-operations
  record. Paper results are explicitly not alpha labels.
- The stability publisher cannot create `latest-passed.json` until all five
  sessions, exact four-symbol denominators, fresh evidence, deterministic
  replay, flat reconciliation, zero unresolved intents, and the restart drill
  pass.

### Separate immutable ledgers

The runtime now has four content-addressed evidence namespaces:

1. `causal_iex` — facts available at a real-time decision only;
2. `delayed_sip` — consolidated observations with true retrieval time and no
   retroactive decision authority;
3. `paper_operations` — paper-only operational receipts, never alpha labels;
4. `research_trials` — every hypothesis, feature set, and parameter set before
   outcome access.

Delayed SIP is rejected inside the 15-minute boundary. It may retrospectively
score a causal row only by exact SHA-256 lineage, or support a future-session
research decision whose earliest decision time is later than retrieval.

### Research statistics and promotion gates

- Deflated Sharpe confidence must be at least `0.95`.
- Campaign probability of backtest overfitting must be at most `0.20`.
- Every ablation entry must be completed, carry positive baseline and ablated
  observation counts, and bind a result SHA-256.
- Missing or failing DSR, PBO, or ablation evidence blocks promotion.
- Scheduled evolution cannot promote automatically. Brain-generated
  challengers retain no source, Git, broker, order, or replacement authority.

### `EOD_LIQUID_CATALYST_SWING_V1`

The frozen hypothesis is sealed in
`artifacts/research/eod_liquid_catalyst_swing_v1_hypothesis_20260813.json`.
The evaluator implements:

- the exact common-stock universe and exclusion rules;
- price, SMA200, ATR20, return, close-location, RVOL20, dollar-volume, and
  share-volume filters;
- professional Alpaca-news evidence with correction/adverse-catalyst rejection
  and SEC timestamp corroboration for filing-based claims;
- deterministic ranking and a five-candidate maximum;
- price-only, matched-random, sector-hold, and `NO_TRADE` controls;
- next-session fresh-IEX counterfactual entry at or after 09:35 ET with a
  20-basis-point spread maximum;
- one-ATR stop, two-ATR target, and three-official-session time exit;
- a 40-row evidence-capacity marker that counts accepted, rejected, and
  no-trade denominator rows rather than signals.

The runner requires an exact content-addressed input bundle and matching
pointer hash. It registers the frozen hypothesis and exact input lineage before
parsing any outcome observation. It imports no broker or execution client and
writes zero orders.

## Data-acquisition boundary

The evaluator is ready for deterministic, pre-staged input bundles. The
provider acquisition layer is intentionally not declared production-ready:

- the existing V10 scanner is a premarket IEX scanner, not a 201-session
  after-close SIP producer;
- Alpaca assets alone do not establish a point-in-time common-stock security
  master or complete symbol-change/corporate-action basis;
- professional-news classification and SEC corroboration need a separately
  governed, timestamped resolver; keyword inference is not accepted;
- unknown security type, unresolved corporate action, ambiguous catalyst,
  malformed data, pagination failure, or mixed feed must reject rather than be
  guessed.

Until that producer is implemented and sealed, the task runner safely returns
`EOD_INPUT_NOT_PRESTAGED`. No manual input should be represented as an automatic
provider capture.

## Scheduling and activation

The dedicated task contract is `\AlpacaResearch\EodLiquidCatalystSwingShadow`.
It does not touch the six trading tasks. Local wakeups cover normal and early
closes, but the signed exchange calendar and close-plus-20-minute rule are the
sole due authority. The installer verifies the five-session proof before
registration and does not start the task.

Do not install it until the real ETF stability artifact exists. At that time,
after deployment and a fresh proof-only check, the owner may run:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File `
  ops\research\install_eod_catalyst_shadow_task.ps1 `
  -RepositoryRoot 'C:\Users\mstin\code\alpaca_ai_bot'
```

The read-only status command is:

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File `
  ops\research\eod_catalyst_shadow_task_status.ps1
```

Any integrity, timestamp, lineage, or source-binding failure requires disabling
or removing this research task only. Do not alter the existing six-task trading
contract.

## Advancement sequence

1. Prove five consecutive clean ETF sessions and one restart drill.
2. Finish and seal the GET-only EOD input producer.
3. Install only the separate shadow task.
4. Accumulate at least 60 chronological OOS sessions across three folds, 20
   untouched final sessions, 500 denominator rows, and 50 closed primary-arm
   counterfactual trades; pass expectancy, bootstrap, concentration,
   sensitivity, DSR, PBO, ablation, and leakage gates.
5. Accumulate 40 clean live-shadow sessions, 200 terminal decisions, 100%
   deterministic replay, and three restart drills with zero broker/order
   authority.
6. Only a later immutable registration may grant the bounded paper canary. It
   remains long-only, one position, one top-ranked entry, three-session maximum
   hold, `0.10%` risk maximum, `2%` gross exposure maximum, paper endpoint only,
   and no day-lane overlap or automatic risk increase.
7. Only after paper-canary eligibility may the owner approve one paid month of
   simultaneous IEX/SIP observation. No purchase has been made or automated.

## Market-data and paper limitations

Alpaca Basic remains sufficient for this phase: it provides real-time IEX, and
historical SIP is available when the query end is at least 15 minutes old. Algo
Trader Plus remains an owner-approved later graduation exam, not a current
dependency. Alpaca paper fills remain operational evidence only because the
simulation does not fully model market impact, latency slippage, queue position,
or available liquidity.

Authoritative references:

- <https://docs.alpaca.markets/us/docs/about-market-data-api>
- <https://docs.alpaca.markets/us/docs/market-data-faq>
- <https://docs.alpaca.markets/us/v1.4.2/docs/paper-trading>

Macro exclusion windows of 5, 15, 30, and 60 minutes remain shadow comparisons.
BLS, BEA, and Federal Reserve releases are authoritative; Yahoo, ForexFactory,
Bloomberg, and Yahoo News remain context-only.

## Explicit non-claims

- No return, trade-frequency, or alpha claim is made.
- No subscription was purchased.
- No task was installed or started.
- No broker client, order intent, submission, cancellation, replacement, or
  position mutation is available to the new lane.
- No live-money route or automatic risk increase was added.
