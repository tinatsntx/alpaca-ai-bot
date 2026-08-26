from __future__ import annotations

import asyncio
import threading
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from alpaca.data.models import Bar as AlpacaBar
from alpaca.data.models import Quote as AlpacaQuote

from alpaca_bot.data import Feed, MarketBar, MarketQuote
from alpaca_bot.market_data_adapter import AlpacaStockStream, MarketDataAdapterError


UTC = timezone.utc
EVENT_AT = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)


class _StoppedSdkStream:
    def __init__(self) -> None:
        self.stop_calls = 0
        self.stop_ws_calls = 0
        self._loop = _RunningLoop()

    def stop(self) -> None:
        self.stop_calls += 1

    async def stop_ws(self) -> None:
        self.stop_ws_calls += 1


class _RunningLoop:
    def is_running(self) -> bool:
        return True


class _RaceSdkStream:
    def __init__(self) -> None:
        self._loop = None
        self.stop_event = threading.Event()
        self.run_entered = threading.Event()
        self.run_calls = 0
        self.stop_calls = 0
        self.bar_subscriptions: list[tuple[object, tuple[str, ...]]] = []
        self.quote_subscriptions: list[tuple[object, tuple[str, ...]]] = []

    def subscribe_bars(self, callback, *symbols: str) -> None:
        self.bar_subscriptions.append((callback, symbols))

    def subscribe_quotes(self, callback, *symbols: str) -> None:
        self.quote_subscriptions.append((callback, symbols))

    def run(self) -> None:
        self.run_calls += 1
        self._loop = _RunningLoop()
        self.run_entered.set()
        self.stop_event.wait(2)

    def stop(self) -> None:
        self.stop_calls += 1
        self.stop_event.set()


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

    def test_typed_sdk_float_bar_converts_to_decimal_at_exact_close(self) -> None:
        observed: list[MarketBar] = []

        async def on_bar(bar: MarketBar) -> None:
            observed.append(bar)

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY",),
            on_bar=on_bar,
            on_quote=None,
            subscribe_quotes=False,
            clock=lambda: EVENT_AT + timedelta(minutes=1),
        )
        sdk_bar = AlpacaBar(
            "SPY",
            {
                "t": EVENT_AT,
                "o": 100.25,
                "h": 100.5,
                "l": 100.0,
                "c": 100.4,
                "v": 1234.0,
                "n": 10.0,
                "vw": 100.3,
            },
        )

        asyncio.run(adapter._bar(sdk_bar))

        self.assertEqual(1, len(observed))
        self.assertEqual(Decimal("100.25"), observed[0].open)
        self.assertEqual(Decimal("100.5"), observed[0].high)
        self.assertEqual(Decimal("100.0"), observed[0].low)
        self.assertEqual(Decimal("100.4"), observed[0].close)
        self.assertEqual(Decimal("1234.0"), observed[0].volume)
        self.assertIsInstance(observed[0].open, Decimal)

    def test_unclosed_typed_sdk_bar_is_discarded_until_exact_close(self) -> None:
        observed: list[MarketBar] = []
        received_at = [EVENT_AT + timedelta(minutes=1, microseconds=-1)]

        async def on_bar(bar: MarketBar) -> None:
            observed.append(bar)

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY",),
            on_bar=on_bar,
            on_quote=None,
            subscribe_quotes=False,
            clock=lambda: received_at[0],
        )
        sdk_bar = AlpacaBar(
            "SPY",
            {
                "t": EVENT_AT,
                "o": 100.25,
                "h": 100.5,
                "l": 100.0,
                "c": 100.4,
                "v": 1234.0,
                "n": 10.0,
                "vw": 100.3,
            },
        )

        asyncio.run(adapter._bar(sdk_bar))
        self.assertEqual([], observed)

        received_at[0] = EVENT_AT + timedelta(minutes=1)
        asyncio.run(adapter._bar(sdk_bar))
        self.assertEqual(1, len(observed))

    def test_typed_sdk_float_quote_converts_to_decimal(self) -> None:
        observed: list[MarketQuote] = []

        async def on_bar(_bar: MarketBar) -> None:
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
        sdk_quote = AlpacaQuote(
            "SPY",
            {
                "t": EVENT_AT,
                "bp": 100.25,
                "bs": 10.0,
                "ap": 100.3,
                "as": 12.0,
            },
        )

        asyncio.run(adapter._quote(sdk_quote))

        self.assertEqual(1, len(observed))
        self.assertEqual(Decimal("100.25"), observed[0].bid)
        self.assertEqual(Decimal("100.3"), observed[0].ask)
        self.assertEqual(Decimal("10.0"), observed[0].bid_size)
        self.assertEqual(Decimal("12.0"), observed[0].ask_size)
        self.assertIsInstance(observed[0].bid, Decimal)

    def test_sdk_boundary_still_rejects_nonfinite_and_boolean_values(self) -> None:
        async def on_bar(_bar: MarketBar) -> None:
            return None

        adapter = AlpacaStockStream(
            api_key="fake-key",
            secret_key="fake-secret",
            feed=Feed.IEX,
            symbols=("SPY",),
            on_bar=on_bar,
            on_quote=None,
            subscribe_quotes=False,
            clock=lambda: EVENT_AT + timedelta(minutes=1),
        )
        common = {
            "timestamp": EVENT_AT,
            "symbol": "SPY",
            "high": 100.5,
            "low": 100.0,
            "close": 100.4,
            "volume": 1234.0,
        }
        for invalid in (float("nan"), float("inf"), True):
            with self.subTest(invalid=invalid):
                with self.assertRaises(MarketDataAdapterError):
                    asyncio.run(
                        adapter._bar(SimpleNamespace(open=invalid, **common))
                    )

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
        adapter._run_started.set()

        adapter.stop()

        self.assertTrue(adapter._stop_dispatched.wait(1))
        self.assertEqual(1, sdk_stream.stop_calls)
        self.assertEqual(0, sdk_stream.stop_ws_calls)
        adapter._run_finished.set()

    def test_stop_before_run_is_latched_without_constructing_sdk_stream(self) -> None:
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

        with patch("alpaca.data.live.StockDataStream") as sdk_constructor:
            adapter.stop()
            adapter.run()

        sdk_constructor.assert_not_called()
        adapter.join(0)
        self.assertFalse(adapter.is_alive())

    def test_stop_between_run_start_and_sdk_assignment_is_not_lost(self) -> None:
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
        sdk_stream = _RaceSdkStream()
        constructor_entered = threading.Event()
        allow_assignment = threading.Event()

        def construct(*_args, **_kwargs):
            constructor_entered.set()
            allow_assignment.wait(2)
            return sdk_stream

        with patch("alpaca.data.live.StockDataStream", side_effect=construct):
            runner = threading.Thread(target=adapter.run)
            runner.start()
            self.assertTrue(constructor_entered.wait(1))
            self.assertTrue(adapter.is_alive())

            adapter.stop()
            adapter.join(0.01)
            self.assertTrue(adapter.is_alive())
            allow_assignment.set()
            adapter.join(1)
            runner.join(1)

        self.assertFalse(runner.is_alive())
        self.assertFalse(adapter.is_alive())
        self.assertFalse(sdk_stream.run_entered.is_set())
        self.assertEqual(0, sdk_stream.run_calls)
        self.assertEqual(0, sdk_stream.stop_calls)
        self.assertEqual([], sdk_stream.bar_subscriptions)
        self.assertEqual([], sdk_stream.quote_subscriptions)

    def test_join_rejects_unbounded_or_malformed_timeout(self) -> None:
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

        for invalid in (True, -1, 61, float("inf"), "1"):
            with self.subTest(invalid=invalid):
                with self.assertRaises((TypeError, ValueError)):
                    adapter.join(invalid)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
