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

The offline research workflow, v3 IEX-only content-addressed legacy historical capture, adjacent scalable Nightly transport, mature-outcome dataset builder, bounded trainer, idempotent nightly/weekly compositions, read-only calendar/market-data adapters, zero-submit shadow session, and expanded dashboard are tested with immutable fixtures or network-free transports. Historical capture uses raw full-session bars and quotes plus the exact shared live-shadow rolling-five features with full lineage; it explicitly marks reconstructed availability and is not live evidence. The adjacent normalization contract marks provider-omitted intervals imputed, delays availability, preserves ancestry, suppresses affected candidate dependencies, and forbids imputed outcome marks. The fixed paper adapter, bounded trade-update/IEX observers, startup reconciliation, signed validation authority, owner-scoped lifecycle/TTL behavior, exceptional exact-owner recovery, and restart reporting are implemented and contract-tested.

Provider research evidence now covers a complete four-symbol 2026-07-20 backfill. The content-addressed SPY, QQQ, IWM, and DIA fixture bytes match their recorded hashes; the capture receipt reports `target_complete=true` and zero broker/order mutations. SPY retains 390 contiguous observed bars. QQQ and IWM use the scalable format. DIA verifies provider-backed normalization with 283 observed bars, 107 imputed bars, maximum run 6, and 27.43% imputation inside the fixed 120/10/30% limits. The exact dataset is valid but empty (`observation_count=0`, `no_candidate_session_count=4`), so it caused no model mutation, evaluation, promotion, order, or edge claim.

Sanitized content identities are SPY `d8e556958e4ccc326528ea89a253bd5928294151ee1c587da09ea7e4911584be`, QQQ `aacc5789e7109488291a59149e84016d474926ed23e8c5e753bdb16e64dea05b`, IWM `3aa0fc365a913c8b26592526f3415f6840491f20a12ccc90957e81deb8ecd575`, and DIA `0577bb75e5aa78275c3ac865f8366a65235fa998ccb2f20510231bfb3a0132ab`. Completed capture receipt `d48bb6746acb1dee4715e26f47c9e79c09d25b48bdca5422ff9c6a93e37ce93f` verifies the exact set. The empty dataset bytes match SHA-256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.

The July 21 SPY boundary is now provider-revalidated under the revised capture behavior. The provider response contained 391 bars; 390 were accepted for the half-open official session and the one interval starting exactly at `2026-07-21T20:00:00Z` was excluded and retained in a hashed close-boundary receipt. Fixture SHA-256 `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and manifest SHA-256 `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c` bind 1,606,132 raw quotes, 4,680 selected quotes, and 5,843 replay events. The capture recorded zero provider writes and zero orders. The immediately preceding failed-safe attempt was correctly discarded because a frozen capture implementation file changed while the long provider read was running; that was an integrity-preservation event, not a provider/data defect.

The former nested scheduler self-contention is also runtime-revalidated. Autonomy now holds the sole outer research-lane lease and delegates only the unscheduled broker-free body to `alpaca_bot.research_worker`; the manual CLI retains its independent scheduler behavior. Fresh unseeded slot `2026-07-22T03:59:46Z` completed with exactly one outer scheduler row, produced the four-fixture empty dataset, and reached the expected `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` fail-closed boundary. The Nightly receipt contains zero broker clients and zero orders. This is scheduler-plumbing evidence only: full autonomy remains `NOT_PROVEN`, adaptive champion remains `NO_TRADE`, strategy edge remains `NO_EDGE_CLAIM`, and live-money execution remains forbidden.

Provider evidence now extends through run `pval_20260721T135314Z_09802ddd8d06`: regular-session preflight, owned nonmarketable probe submit/cancel, `$10` SPY entry fill, exact `0.013410331` owned exit, stream/REST order observation, and reconciliation in a different process. The final account was flat with zero open orders, zero unresolved intents, and zero unowned modifications. The run first exposed bounded provider/local clock skew and later failed closed with `OwnershipViolation` before its exit intent; the exact-run recovery command re-proved ownership and submitted only the required exit. Sanitized identities and timelines are preserved in `artifacts/audits/post_rebuild_paper_lifecycle.*`.

Training cannot import the broker adapter. Sentiment cannot import broker, risk, or execution. Execution cannot train or write research artifacts. The dashboard has no order-entry route. Synthetic mechanics and the bounded paper lifecycle are not strategy-edge evidence: `NO_TRADE` remains champion, `STRATEGY_EDGE_VALIDATED` remains false, and live-money execution remains forbidden.
