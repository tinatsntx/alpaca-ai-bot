# Historical Alpaca paper execution baseline

Updated from sanitized local evidence, read-only Alpaca paper-account evidence, and the completed owner-scoped paper validation on 2026-07-21. Credential values, the full account identifier, and full broker order identifiers are excluded.

## Required evidence labels

- **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**
- **POST_REBUILD PAPER EXECUTION: VALIDATED**
- **ADAPTIVE CHAMPION: NO_TRADE**
- **LIVE_MONEY EXECUTION: FORBIDDEN**

The first label is corroborated by an unchanged local decision journal, the original Grok terminal transcript, the immediate Alpaca SDK order response, and a read-only lookup of the exact legacy paper order. That lookup directly confirmed the 30-share NVDA fill. The user later reported liquidating that position, and the current paper account is flat; the exact close order identity, timestamp, quantity, and price were not correlated to local evidence. The separate post-rebuild validation is documented under run `pval_20260721T135314Z_09802ddd8d06`.

## Startup and execution path

The user instructed Grok to run the bot once. Grok launched one bounded cycle from `C:\Users\mstin\code\alpaca_ai_bot` using the functional equivalent of:

```text
python -c "from main import run_agent_cycle; run_agent_cycle()"
```

The command loaded existing environment variables without printing them. The successful terminal record began at 2026-07-20 09:32:38 America/Chicago and printed `Mode: PAPER`, `Execution: ON`, and `Market open: True`.

The recovered pre-rebuild path is:

1. `main.py:39-104` read the Alpaca account, positions, five-day bars, and X sentiment.
2. `main.py:88-101` called `agent.get_trading_decision()` and forwarded its result to `execution.execute_decision()`.
3. `agent.py:69-149` made an OpenAI-compatible model call and parsed an order-shaped buy/sell/hold response. The exact resolved provider/model for the successful response was not durably recorded.
4. `execution.py:72-189` normalized the decision and applied confidence, watchlist, market-open, daily-loss, cash, position, and sizing checks.
5. `execution.py:191-246` called `alpaca_client.place_market_order()` and captured the immediate order ID/status.
6. `alpaca_client.py:17-26` constructed `TradingClient(..., paper=True)` and the stock-data client at import time.
7. `alpaca_client.py:72-85` built a `MarketOrderRequest` with share quantity and `TimeInForce.DAY`, then called `TradingClient.submit_order()`.
8. `logger.py:10-47` wrote the decision and immediate execution response to `logs/decisions.jsonl`.

The full-loop entry point also existed at `main.py:107-123`, sleeping for the configured 30-minute interval, but the evidenced successful execution used the explicit one-cycle command rather than proving that the infinite loop remained running.

## SDK and endpoint determination

- SDK: `alpaca-py 0.43.5`, recorded in a trade-time dependency check about one minute before submission and in `artifacts/baseline/environment.json`.
- Original selector: `config.py:4` set `PAPER_TRADING = True`; `alpaca_client.py:17-21` passed it to `TradingClient` as `paper=True`.
- SDK mapping: installed 0.43.5 maps `paper=True` to `https://paper-api.alpaca.markets`.
- Transcript: the successful cycle explicitly printed `Mode: PAPER` and the journal stored `paper: true`.
- No evidence from this execution shows the live Alpaca hostname being selected or contacted.

## Sanitized order and lifecycle evidence

| Field | Evidence |
| --- | --- |
| Symbol | `NVDA` |
| Side | Buy |
| Order type | Market |
| Time in force | Day |
| Quantity | 30 shares |
| Notional | No notional field; terminal estimate was about `$6,171.60` at `~$205.72` |
| Cycle start | `2026-07-20 09:32:38` America/Chicago |
| Journal record | `2026-07-20T09:32:50.140555` local, timezone-naive |
| Broker submitted | `2026-07-20T14:32:51.02943482Z` |
| Broker filled | `2026-07-20T14:32:52.001520098Z` |
| Immediate broker state | `OrderStatus.PENDING_NEW` in the legacy journal |
| Current exact-order state | `FILLED`, confirmed read-only |
| Average fill price | `$205.75` |
| Broker identity | UUID suffix `2329`; SHA-256 `92d4b57ceff299be83d9f0867dfafad890f63e3a6864b29b58e7745bdcae6166` |
| `client_order_id` | Exact broker record: `503ec260-c7df-45f5-9c91-e5a8633e3639`; it was absent from the legacy request and local journal, so it is not evidence of a locally controlled ownership namespace |
| Later position state | User reported liquidating NVDA; the current paper account is flat, but the exact close record is unknown |

Lifecycle interpretation:

- **Submitted:** locally and terminal evidenced.
- **Acknowledged/pending new:** directly evidenced by the immediate Alpaca SDK response.
- **Filled:** directly confirmed by the read-only exact-order lookup, including quantity 30, average fill price `$205.75`, and the broker submission/fill timestamps above.
- **Canceled:** no cancellation is present on the exact broker order.
- **Replaced:** no replacement is present on the exact broker order.
- **Closed/exited:** the user later confirmed manual liquidation and current broker truth is flat. No exact close order identity, timestamp, quantity, or price was correlated, so the report does not attribute that exit to the legacy bot.

The run was operator-authorized, while symbol, side, quantity, risk sizing, and submission were automatic within the model-to-risk-to-broker cycle. The recovered legacy evidence contains no automatic exit. The later liquidation was operator-directed according to the user.

## Local-to-broker correspondence

- `logs/decisions.jsonl` contains exactly one record. Its current SHA-256, `74954e5f5c907ab306a97ba9dcdcb910b248e1c28df262440a9d9926c87b66ae`, matches the sealed pre-change journal digest.
- The journal correlates the model decision, paper flag, symbol/side/quantity, sanitized broker identity, and immediate `PENDING_NEW` response.
- The Grok terminal transcript independently records the same submission and immediate state.
- A separate follow-up terminal record queried Alpaca account/position truth after two seconds and observed exactly 30 NVDA shares, corroborating a fill.
- The 2026-07-20 read-only exact-order lookup confirms status `FILLED`, quantity 30, average fill `$205.75`, precise submission and fill timestamps, no cancellation, and no replacement. The user later reported liquidating NVDA, and current broker truth is flat; the exact close record remains uncorrelated.
- The legacy implementation had no durable intent database, ownership namespace, trade-update journal, reconciliation ledger, or exit record. Those controls belong to the rebuilt architecture and must remain in front of the recovered SDK execution behavior.

## Verification boundary and current state

- After the user completed credential rotation and explicitly authorized the acknowledgment, `AAB4_CREDENTIALS_ROTATED=true` is present exactly once. Existing credential values were unchanged and were not displayed.
- Dedicated paper-account enrollment succeeded read-only at `2026-07-20T23:36:01Z` against the fixed paper host. The sanitized account identity is suffix `2045`, hash `48b7bd65f85e`.
- Enrollment and the initial legacy-order inspection were read-only. The later post-rebuild validation intentionally submitted only its own namespaced SPY paper orders, exited exactly its owned quantity, modified no unowned object, and ended flat after fresh-process reconciliation.
- Post-rebuild validation run `pval_20260721T135314Z_09802ddd8d06` proved a nonmarketable probe cancel, a bounded `$10.00` fillable entry, an exact owned exit, REST reconciliation, and restart reconciliation on the fixed paper host.

## Gaps and limits

1. The exact broker record has a `client_order_id`, but it was absent from the legacy request and journal; no deterministic local bot ownership namespace was used historically.
2. No exact historical sell/close broker record has been correlated. The later operator-directed liquidation and current flat account establish outcome, not close identity, timestamp, quantity, or price.
3. The rebuilt runtime did not adopt or modify the legacy NVDA position. Its validation used only new, deterministic, owner-scoped SPY intents.
4. The successful decision's resolved model/provider identifier was not durably recorded.
5. Historical execution proves broker plumbing worked then. The separate post-rebuild lifecycle now validates the paper adapter and reconciliation plumbing, but neither lifecycle establishes adaptive strategy edge or authorizes live-money execution.
