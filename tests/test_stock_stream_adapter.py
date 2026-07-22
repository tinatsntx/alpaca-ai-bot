from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from alpaca_bot.data import Feed, MarketQuote
from alpaca_bot.market_data_adapter import AlpacaStockStream


UTC = timezone.utc
EVENT_AT = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)


class _StoppedSdkStream:
    def __init__(self) -> None:
        self.stop_calls = 0
        self.stop_ws_calls = 0
        self._loop = None

    def stop(self) -> None:
        self.stop_calls += 1

    async def stop_ws(self) -> None:
        self.stop_ws_calls += 1


class AlpacaStockStreamContractTests(unittest.TestCase):
    def test_bar_only_configuration_needs_no_quote_callback(self) -> None:
        async def on_bar(_bar) -> None:
            return None

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            on_bar=on_bar,
            on_quote=None,
            subscribe_quotes=False,
        )

        self.assertIn("credentials='[REDACTED]'", repr(adapter))

    def test_quote_identity_includes_full_quote_values_at_same_timestamp(self) -> None:
        observed: list[MarketQuote] = []

        async def on_bar(_bar) -> None:
            return None

        async def on_quote(quote: MarketQuote) -> None:
            observed.append(quote)

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY",),
            on_bar=on_bar,
            on_quote=on_quote,
            clock=lambda: EVENT_AT + timedelta(seconds=1),
        )
        for index in range(1_000):
            asyncio.run(
                adapter._quote(
                    SimpleNamespace(
                        timestamp=EVENT_AT,
                        symbol="SPY",
                        bid_price="100",
                        ask_price="100.1",
                        bid_size=str(index),
                        ask_size=str(index + 1),
                    )
                )
            )

        self.assertEqual(1_000, len({quote.event_id for quote in observed}))

    def test_external_stop_uses_sdk_synchronous_loop_marshalling(self) -> None:
        async def on_bar(_bar) -> None:
            return None

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY",),
            on_bar=on_bar,
            on_quote=None,
            subscribe_quotes=False,
        )
        sdk_stream = _StoppedSdkStream()
        adapter._stream = sdk_stream

        adapter.stop()

        self.assertEqual(1, sdk_stream.stop_calls)
        self.assertEqual(0, sdk_stream.stop_ws_calls)


if __name__ == "__main__":
    unittest.main()
