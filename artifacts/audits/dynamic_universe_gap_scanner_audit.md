# Dynamic Universe and Premarket Gap Scanner Audit

Audit timestamp: 2026-07-22T18:14:48.7268715Z (documented before V10 implementation)

Source baseline: commit `6e07c3ef0e6d8c9fac47fa6f34a7b0e76c7afe44`, tree `7d49cbba5938ec9df53fdadb8e4a47a5d7852974`, on `main`.

## Findings

1. **The paper executor and frozen research lane are deliberately limited to four ETFs.** `alpaca_bot/config.py:24`, `alpaca_bot/strategy.py:39`, `alpaca_bot/autonomous_session.py:96`, and `alpaca_bot/automated_research.py:82` each bind the applicable lane to `SPY`, `QQQ`, `IWM`, and `DIA`. `alpaca_bot/production_session_market_data.py:500-544` additionally rejects a production stream whose membership differs from that frozen universe. V10 must not relax any of those checks.
2. **No dynamic individual-stock universe exists.** `alpaca_bot/market_data_adapter.py:200-204` rejects symbols outside the frozen research universe, while the existing stream constructors are similarly bounded. A dynamic scanner therefore needs an independent broker-neutral symbol boundary and must not broaden the executor adapter.
3. **`Premarket` currently means startup and read-only execution preflight.** The task is declared at `alpaca_bot/autonomy_service.py:52-73`, installed at local 07:45 by `ops/autonomy/install_windows_tasks.ps1:161-167`, and dispatched through the trusted paper preflight at `alpaca_bot/autonomy_runtime.py:2652-2775`. It does not calculate gaps, ingest news, or rank stocks.
4. **Premarket-triggered strategy opportunities are forbidden in the frozen lane.** `docs/STRATEGY_SPECIFICATION.md:64-79` derives the opening range from the official regular-session open; `docs/STRATEGY_SPECIFICATION.md:153-154` forbids premarket/after-hours opportunity triggers. The implementation enforces regular-session bars and starts signal bars only after the 30-minute range at `alpaca_bot/strategy.py:463-528`.
5. **The current volume feature is not premarket RVOL.** `alpaca_bot/strategy.py:109-176` calculates the target one-minute bar volume divided by the mean of the previous five closed one-minute bars (`rolling_relative_volume_v1`). It is breakout context and must remain distinct from V10 same-cutoff, 20-session cumulative premarket RVOL.
6. **Current production data is fixed-origin IEX.** `alpaca_bot/paper_streams.py:1-5,40-41` and `alpaca_bot/production_session_market_data.py:56-57` identify IEX. `alpaca_bot/data.py:60-82` permits explicit IEX or SIP identities and rejects delayed SIP for decisions. Existing production composition subscribes the frozen universe to IEX at `alpaca_bot/autonomy_runtime.py:2540-2564`. No code may combine IEX and SIP observations.
7. **News/catalyst selection is absent; X/social authority is already restricted.** There is no point-in-time catalyst record or source-tier hierarchy. `alpaca_bot/sentiment.py:1-12` makes social text tool-free and unable to originate a trade, and `alpaca_bot/sentiment.py:926-948` keeps it shadow/veto/reduction-only without promotion evidence. V10 must preserve that boundary.
8. **Individual-stock metadata, halt/LULD, and corporate-action availability are incomplete.** The market-data adapter exposes bars, quotes, and calendar only (`alpaca_bot/market_data_adapter.py:1-12,72-78`). Dataset code can represent point-in-time corporate actions, but no daily universe scanner binds provider availability, IPO age, reverse-split recency, or security status. There is no current status-stream subscription for halt/LULD decisions. Unknown evidence must fail closed.

## Exact-four-symbol assumption inventory

The fixed ETF lane is referenced by the following production modules and must remain unchanged: `adaptive_governance.py`, `automated_research.py`, `autonomous_session.py`, `autonomy_runtime.py`, `autonomy.py`, `broker.py`, `cli.py`, `config.py`, `evaluation_bundle.py`, `historical_capture.py`, `market_data_adapter.py`, `paper_streams.py`, `percent_equity_risk.py`, `production_session_engine.py`, `production_session_market_data.py`, `scalable_historical_capture.py`, `session_market_stream.py`, and `strategy.py`.

The affected fixed-universe tests are `test_automated_research.py`, `test_autonomous_session.py`, `test_autonomy_runtime.py`, `test_core_domain_config.py`, `test_evaluation_bundle.py`, `test_meta_dataset.py`, `test_production_session_engine.py`, `test_production_session_market_data.py`, `test_research_engine.py`, and `test_stock_stream_adapter.py`. They are regression controls, not candidates for conversion to a dynamic universe.

Existing dashboard projections are generic single-symbol/operator views rather than a dynamic scanner (`alpaca_bot/dashboard.py:496,909,1208-1245` at the audited baseline). SQLite order and fill tables store a symbol but are execution-owned rather than scanner datasets (`alpaca_bot/storage.py:260-280,303-329`). They are not fixed-width collections, but they only receive the frozen execution lane today. V10 requires a separate read-only dashboard projection and separate content-addressed provider-audit, watchlist, and shadow-decision artifacts; it must not insert scanner rows into order-intent or broker-state tables.

The only checked-in market replay fixture at the audited baseline is `tests/fixtures/replay_session.json`, whose configured and event symbol is `SPY` (`:20,47-583`). No dynamic-universe, premarket-gap, catalyst, or individual-stock shadow fixture existed. The fixed session stream rejects symbols outside its configured frozen research universe (`alpaca_bot/session_market_stream.py:198,332-335,420-422`); no dynamic post-freeze subscription collection existed to expand.

## Required V10 boundary

The safe insertion is a new research/shadow package with pure point-in-time records, deterministic filters/ranking, a maximum-five immutable snapshot, and an optional read-only provider adapter. Its outputs may feed shadow ORB evaluation only. It must import no broker, execution, safety, order-intent, or position-mutation layer. The existing executor, fixed ETF subscriptions, risk authority, and paper scheduler remain unchanged.

The frozen Strategy V1 manifest byte-binds `strategy.py`, `fixture_io.py`, `replay.py`, `live_shadow.py`, `shadow_evidence.py`, `market_calendar.py`, `cli.py`, `strategy_edge.py`, `historical_capture.py`, `percent_equity_risk.py`, `production_risk.py`, and `autonomous_session.py`. The V9 runtime manifest additionally binds `autonomy_runtime.py`, `market_data_adapter.py`, `production_session_engine.py`, and `production_session_market_data.py`. V10 must add new modules rather than edit those sealed paths.

## Data entitlement conclusion at audit time

The installed production path explicitly selects real-time IEX. Alpaca Basic semantics are therefore assumed until a sanitized provider probe proves otherwise: `market_data_plan=BASIC_OR_UNCONFIRMED`, `real_time_equity_feed=IEX`, `websocket_symbol_limit=30`, and `promotion_eligibility=INELIGIBLE_DATA_COVERAGE`. Screener, news, and consolidated historical access require separate read-only probes; absence of proof is recorded as `UNVERIFIED`, never inferred as entitlement.

No credentials, private file contents, account identifiers, raw provider payloads, or secret-derived hashes were read or included for this audit.
