# Audit evidence and baseline call graph

## Reproducible baseline

`artifacts/baseline/source_inventory.json` records the pre-change SHA-256 of every source file and of the private journal without copying journal contents. `artifacts/baseline/environment.json` records the interpreter and installed dependency versions. The directory was not a Git repository, so there is no trustworthy prior commit history or diff base.

The historical journal is retained locally as private evidence. It is excluded from training and future publication.

## What the original bot did

The original process ran an unbounded loop every configured interval:

```text
main.py __main__
  -> run_agent_cycle()
     -> alpaca_client.get_account()/get_positions()/get_bars()
     -> sentiment.get_x_sentiment()
        -> local/env token lookup
        -> optional dynamic xurl invocation
        -> X recent-search HTTP request
     -> agent.get_trading_decision()
        -> external chat-completion model
        -> permissive JSON parse
     -> execution.execute_decision()
        -> market-open/position/price/account checks
        -> alpaca_client.place_market_order()
           -> TradingClient.submit_order()
     -> logger.log_decision()
```

This was a model-originated market-order bot, not a deterministic adaptive strategy. A configuration boolean made the SDK live-capable; an execution boolean defaulted on; the SDK clients were constructed at import time. There was no order ownership, write-ahead intent, deterministic client ID, durable state machine, lease, reconciliation, bounded run TTL, feed provenance, immutable dataset, replay parity, learner, registry, or dashboard.

## Original file/line evidence

- Live-capable mode selector: `config.py:4-5`, `alpaca_client.py:12-21`, `main.py:43-44,109-110`.
- Import-time credential/client construction: `alpaca_client.py:14-25`.
- Broker submit sink: `alpaca_client.py:74-85`.
- Model order schema and authority: `agent.py:36-67,77-88,91-142`.
- Hostile X text collection and samples: `sentiment.py:160-184,223-255,264-297`.
- Model response to execution dataflow: `main.py:88-106`.
- Margin buying-power fallback: `execution.py:113-116,161-175`.
- Position read fail-open: `alpaca_client.py:39-46`.
- Submission exception collapsed to generic failure: `execution.py:217-240`.
- Broad local journal: `logger.py:18-30`.
- Import-time live connection test: `test_connection.py:1-21`.
- Unbounded scheduler loop: `main.py:117-123`.

Line numbers refer to the hashed pre-change snapshot, not the remediated compatibility shims.

## Safe characterization

The old entry point was not executed with credentials **during the V4 audit**. Before that audit, the user authorized a one-cycle historical run that submitted and filled an Alpaca paper order; the unchanged local journal and recovered Grok terminal evidence are documented in `artifacts/audits/historical_paper_execution_baseline.md`. The audit's network-free harnesses replaced provider and SDK boundaries and reproduced:

- paper/live SDK host selection from the mutable switch;
- zero-cash approval using positive margin buying power;
- hostile X text reaching the model prompt and an order-shaped response reaching the submit boundary;
- acceptance of non-finite numeric values;
- duplicate submission after an ambiguous response;
- schema/ACL exposure without reading values into artifacts.

The V4 compatibility tests now prove that importing the old connection and sentiment test modules makes no request and that legacy broker helpers fail closed.

## Implemented module authority graph

```text
fixture / read-only Alpaca source -> immutable envelope -> causal features -> deterministic strategy candidate
                                                       -> shadow sentiment counterfactual
candidate + applied ABSTAIN/factor 1 + account snapshot -> fixed risk decision
approved risk decision -> durable intent/outbox -> single executor -> private paper adapter
                                                  |                |
                                                  +-> state machine +-> exact host only
future broker truth -> reconciler -> ownership ledger/freeze/owner-only cleanup

immutable fixtures -> preregistered multi-scenario research -> append-only trial + hashed report
chronological immutable sessions -> mature causal JSONL dataset -> fixed-grid bounded logistic trainer -> immutable JSON model
immutable evidence + future trusted authority -> lifecycle gates -> future-run pointer
```

The offline research workflow, v2 IEX-only content-addressed historical capture, mature-outcome dataset builder, bounded trainer, idempotent nightly/weekly compositions, read-only calendar/market-data adapters, zero-submit shadow session, and expanded dashboard are tested with immutable fixtures or network-free transports. Historical capture uses raw bars, bounded decision-window quotes, and the exact shared live-shadow rolling-five features with full lineage; it explicitly marks reconstructed availability and is not live evidence. The fixed paper adapter, bounded trade-update/IEX observers, startup reconciliation, signed validation authority, owner-scoped lifecycle/TTL behavior, exceptional exact-owner recovery, and restart reporting are implemented and contract-tested.

Provider evidence now extends through run `pval_20260721T135314Z_09802ddd8d06`: regular-session preflight, owned nonmarketable probe submit/cancel, `$10` SPY entry fill, exact `0.013410331` owned exit, stream/REST order observation, and reconciliation in a different process. The final account was flat with zero open orders, zero unresolved intents, and zero unowned modifications. The run first exposed bounded provider/local clock skew and later failed closed with `OwnershipViolation` before its exit intent; the exact-run recovery command re-proved ownership and submitted only the required exit. Sanitized identities and timelines are preserved in `artifacts/audits/post_rebuild_paper_lifecycle.*`.

Training cannot import the broker adapter. Sentiment cannot import broker, risk, or execution. Execution cannot train or write research artifacts. The dashboard has no order-entry route. Synthetic mechanics and the bounded paper lifecycle are not strategy-edge evidence: `NO_TRADE` remains champion, `STRATEGY_EDGE_VALIDATED` remains false, and live-money execution remains forbidden.
