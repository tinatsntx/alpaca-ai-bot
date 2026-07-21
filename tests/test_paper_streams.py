from __future__ import annotations

import asyncio
import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal

from alpaca_bot.domain import OrderState
from alpaca_bot.paper_streams import (
    IEX_MARKET_DATA_ENDPOINT,
    PAPER_TRADE_UPDATES_ENDPOINT,
    AlpacaIexStreamHealthProbe,
    AlpacaPaperTradeUpdatesObserver,
    PaperStreamConfigurationError,
    map_trade_update,
    sanitize_stream_error,
)


UTC = timezone.utc
NOW = datetime(2026, 7, 20, 15, 0, tzinfo=UTC)
API_KEY = "paper-key-that-must-not-escape"
SECRET_KEY = "paper-secret-that-must-not-escape"


def _order(event: str) -> dict[str, object]:
    filled = {
        "partial_fill": "0.25",
        "fill": "1",
    }.get(event, "0")
    average = "500.25" if event in {"partial_fill", "fill"} else None
    return {
        "event": event,
        "execution_id": "executed-on-provider" if event in {"partial_fill", "fill"} else None,
        "timestamp": NOW,
        "order": {
            "id": f"broker-{event}",
            "client_order_id": "AAB4:owned-test-order",
            "symbol": "SPY",
            "side": "buy",
            "status": event,
            "updated_at": NOW,
            "qty": "1",
            "notional": None,
            "filled_qty": filled,
            "filled_avg_price": average,
        },
    }


class _FakeTradeStream:
    def __init__(
        self,
        *,
        endpoint: str = PAPER_TRADE_UPDATES_ENDPOINT,
        updates: tuple[object, ...] = (),
        disconnects: int = 0,
        connect_hangs: bool = False,
        connect_error: BaseException | None = None,
    ) -> None:
        self._endpoint = endpoint
        self.updates = updates
        self.disconnects = disconnects
        self.connect_hangs = connect_hangs
        self.connect_error = connect_error
        self.consume_calls = 0
        self.close_calls = 0
        self.handler = None

    def subscribe_trade_updates(self, handler) -> None:
        self.handler = handler

    async def _start_ws(self) -> None:
        if self.connect_hangs:
            await asyncio.sleep(3600)
        if self.connect_error is not None:
            raise self.connect_error

    async def _consume(self) -> None:
        self.consume_calls += 1
        if self.consume_calls <= self.disconnects:
            raise ConnectionError("simulated disconnect")
        if self.handler is None:
            raise AssertionError("missing handler")
        for update in self.updates:
            await self.handler(update)
        await asyncio.sleep(3600)

    async def close(self) -> None:
        self.close_calls += 1


class _FakeIexStream:
    def __init__(
        self,
        *,
        endpoint: str = IEX_MARKET_DATA_ENDPOINT,
        disconnects: int = 0,
        emit_quote: bool = True,
    ) -> None:
        self._endpoint = endpoint
        self.disconnects = disconnects
        self.emit_quote = emit_quote
        self.consume_calls = 0
        self.close_calls = 0
        self.handler = None
        self.symbols = ()

    def subscribe_quotes(self, handler, *symbols: str) -> None:
        self.handler = handler
        self.symbols = symbols

    async def _start_ws(self) -> None:
        return None

    async def _send_subscribe_msg(self) -> None:
        return None

    async def _consume(self) -> None:
        self.consume_calls += 1
        if self.consume_calls <= self.disconnects:
            raise ConnectionError("simulated market disconnect")
        if self.emit_quote:
            if self.handler is None:
                raise AssertionError("missing handler")
            await self.handler({"symbol": "SPY", "timestamp": NOW})
        await asyncio.sleep(3600)

    async def close(self) -> None:
        self.close_calls += 1


class TradeUpdateMappingTests(unittest.TestCase):
    def test_required_lifecycle_events_map_to_domain_states(self) -> None:
        expected = {
            "accepted": OrderState.ACCEPTED,
            "partial_fill": OrderState.PARTIALLY_FILLED,
            "fill": OrderState.FILLED,
            "canceled": OrderState.CANCELED,
            "replaced": OrderState.REPLACED,
            "rejected": OrderState.REJECTED,
            "expired": OrderState.EXPIRED,
        }
        for event, state in expected.items():
            with self.subTest(event=event):
                update = map_trade_update(_order(event), received_at_utc=NOW)
                self.assertEqual(event, update.event)
                self.assertEqual(state, update.broker_order.state)
                self.assertTrue(update.owned)
                self.assertEqual(Decimal("1"), update.broker_order.quantity)
                self.assertEqual(
                    Decimal("0.25") if event == "partial_fill" else (
                        Decimal("1") if event == "fill" else Decimal("0")
                    ),
                    update.broker_order.filled_quantity,
                )
                self.assertNotIn(API_KEY, repr(update.to_dict()))
                self.assertNotIn(SECRET_KEY, repr(update.to_dict()))

    def test_execution_identity_is_hashed_before_persistence(self) -> None:
        update = map_trade_update(_order("fill"), received_at_utc=NOW)
        self.assertTrue(update.execution_id.startswith("execution_"))
        self.assertNotIn("executed-on-provider", repr(update.to_dict()))


class PaperTradeStreamObserverTests(unittest.TestCase):
    def test_factory_is_lazy_and_receives_only_fixed_paper_arguments(self) -> None:
        calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
        fake = _FakeTradeStream(updates=(_order("accepted"),))

        def factory(*args, **kwargs):
            calls.append((args, kwargs))
            return fake

        observer = AlpacaPaperTradeUpdatesObserver(
            API_KEY, SECRET_KEY, stream_factory=factory, clock=lambda: NOW
        )
        self.assertEqual([], calls)
        result = observer.observe(ttl_seconds=0.01)
        self.assertEqual(1, len(calls))
        self.assertEqual((API_KEY, SECRET_KEY), calls[0][0])
        self.assertEqual(
            {"paper": True, "raw_data": False},
            calls[0][1],
        )
        self.assertTrue(result.healthy)
        self.assertEqual("ttl_complete", result.terminal_reason)
        self.assertEqual(1, len(result.events))

    def test_disconnect_reconnect_and_updates_are_accounted(self) -> None:
        fake = _FakeTradeStream(
            updates=(_order("partial_fill"), _order("fill")), disconnects=1
        )
        result = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        ).observe(ttl_seconds=0.02, max_reconnects=1)
        self.assertTrue(result.healthy)
        self.assertEqual(2, result.connection_attempts)
        self.assertEqual(2, result.successful_connections)
        self.assertEqual(1, result.reconnects)
        self.assertEqual(
            (OrderState.PARTIALLY_FILLED, OrderState.FILLED),
            tuple(item.broker_order.state for item in result.events),
        )
        self.assertEqual("STREAM_CONNECTIONERROR", result.errors[0].code)
        self.assertEqual((False, True), tuple(item.reconnect for item in result.connections))

    def test_async_lifecycle_hooks_receive_non_secret_records_immediately(self) -> None:
        connected = []
        delivered = []
        stop = threading.Event()
        fake = _FakeTradeStream(updates=(_order("accepted"),))

        async def on_connected(connection) -> None:
            connected.append(connection)

        async def on_event(update) -> None:
            delivered.append(update)
            stop.set()

        result = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
            on_connected=on_connected,
            on_event=on_event,
            stop_requested=stop,
        ).observe(ttl_seconds=1)
        self.assertTrue(result.healthy)
        self.assertFalse(result.timed_out)
        self.assertEqual("stop_requested", result.terminal_reason)
        self.assertEqual(result.connections, tuple(connected))
        self.assertEqual(result.events, tuple(delivered))
        self.assertIs(result.events[0], delivered[0])
        hook_records = repr(connected[0].to_dict()) + repr(delivered[0].to_dict())
        self.assertNotIn(API_KEY, hook_records)
        self.assertNotIn(SECRET_KEY, hook_records)

    def test_connected_and_event_hook_failures_are_sanitized_and_fail_closed(self) -> None:
        def failing_hook(_value) -> None:
            raise RuntimeError(f"api_key={API_KEY} secret={SECRET_KEY}")

        cases = (
            {"on_connected": failing_hook},
            {"on_event": failing_hook},
        )
        for hooks in cases:
            with self.subTest(hook=next(iter(hooks))):
                result = AlpacaPaperTradeUpdatesObserver(
                    API_KEY,
                    SECRET_KEY,
                    stream_factory=lambda *args, **kwargs: _FakeTradeStream(
                        updates=(_order("accepted"),)
                    ),
                    clock=lambda: NOW,
                    **hooks,
                ).observe(ttl_seconds=0.05)
                self.assertFalse(result.healthy)
                self.assertFalse(result.timed_out)
                self.assertEqual("hook_failed", result.terminal_reason)
                self.assertEqual("STREAM_PAPERSTREAMHOOKERROR", result.errors[-1].code)
                self.assertFalse(result.errors[-1].recoverable)
                serialized = repr(result.errors[-1].to_dict())
                self.assertNotIn(API_KEY, serialized)
                self.assertNotIn(SECRET_KEY, serialized)

    def test_stop_predicate_failure_is_sanitized_and_fails_closed(self) -> None:
        def broken_stop() -> bool:
            raise RuntimeError(f"token={SECRET_KEY}")

        result = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: _FakeTradeStream(),
            clock=lambda: NOW,
            stop_requested=broken_stop,
        ).observe(ttl_seconds=0.05)
        self.assertFalse(result.healthy)
        self.assertEqual("hook_failed", result.terminal_reason)
        self.assertFalse(result.errors[-1].recoverable)
        self.assertNotIn(SECRET_KEY, repr(result.errors[-1].to_dict()))

    def test_connection_timeout_is_bounded_and_unhealthy(self) -> None:
        fake = _FakeTradeStream(connect_hangs=True)
        result = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        ).observe(ttl_seconds=0.01)
        self.assertFalse(result.healthy)
        self.assertTrue(result.timed_out)
        self.assertEqual("connection_timeout", result.terminal_reason)
        self.assertEqual(1, result.connection_attempts)

    def test_live_trade_endpoint_is_rejected_before_subscription(self) -> None:
        fake = _FakeTradeStream(endpoint="wss://api.alpaca.markets/stream")
        observer = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        )
        with self.assertRaisesRegex(PaperStreamConfigurationError, "rejected"):
            observer.observe(ttl_seconds=0.01)
        self.assertIsNone(fake.handler)

    def test_credentials_are_redacted_from_repr_and_stream_errors(self) -> None:
        failure = RuntimeError(
            f"api_key={API_KEY} secret={SECRET_KEY} token=abcdefghijklmnopqrstuvwx"
        )
        record = sanitize_stream_error(
            failure, secrets=(API_KEY, SECRET_KEY), occurred_at_utc=NOW
        )
        observer = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: _FakeTradeStream(
                connect_error=failure
            ),
            clock=lambda: NOW,
        )
        result = observer.observe(ttl_seconds=0.02, max_reconnects=0)
        combined = repr(observer) + repr(record.to_dict()) + repr(result.errors)
        self.assertNotIn(API_KEY, combined)
        self.assertNotIn(SECRET_KEY, combined)
        self.assertNotIn("abcdefghijklmnopqrstuvwx", combined)
        self.assertIn("[REDACTED]", combined)

    def test_observer_exposes_no_mutation_authority(self) -> None:
        observer = AlpacaPaperTradeUpdatesObserver(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: _FakeTradeStream(),
        )
        for method in ("submit_order", "cancel_order", "replace_order", "close_position"):
            self.assertFalse(hasattr(observer, method))


class IexStreamHealthProbeTests(unittest.TestCase):
    def test_fixed_iex_arguments_and_quote_prove_health(self) -> None:
        captured: dict[str, object] = {}
        fake = _FakeIexStream()

        def factory(*args, **kwargs):
            captured.update(kwargs)
            return fake

        probe = AlpacaIexStreamHealthProbe(
            API_KEY,
            SECRET_KEY,
            symbols=("SPY",),
            stream_factory=factory,
            clock=lambda: NOW,
        )
        result = probe.probe(ttl_seconds=0.02)
        self.assertEqual(
            {"feed": "iex", "raw_data": False}, captured
        )
        self.assertTrue(result.healthy)
        self.assertFalse(result.timed_out)
        self.assertEqual("iex_quote_observed", result.terminal_reason)
        self.assertEqual("iex", result.feed)
        self.assertEqual(("SPY",), fake.symbols)
        self.assertEqual(1, len(result.heartbeats))

    def test_market_disconnect_reconnect_is_accounted(self) -> None:
        fake = _FakeIexStream(disconnects=1)
        result = AlpacaIexStreamHealthProbe(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        ).probe(ttl_seconds=0.03, max_reconnects=1)
        self.assertTrue(result.healthy)
        self.assertEqual(2, result.connection_attempts)
        self.assertEqual(2, result.successful_connections)
        self.assertEqual(1, result.reconnects)
        self.assertEqual(1, len(result.errors))

    def test_connected_stream_without_quote_times_out(self) -> None:
        fake = _FakeIexStream(emit_quote=False)
        result = AlpacaIexStreamHealthProbe(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        ).probe(ttl_seconds=0.01)
        self.assertFalse(result.healthy)
        self.assertTrue(result.timed_out)
        self.assertEqual("quote_timeout", result.terminal_reason)

    def test_non_iex_feed_endpoint_is_rejected(self) -> None:
        fake = _FakeIexStream(
            endpoint="wss://stream.data.alpaca.markets/v2/sip"
        )
        probe = AlpacaIexStreamHealthProbe(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: fake,
            clock=lambda: NOW,
        )
        with self.assertRaisesRegex(PaperStreamConfigurationError, "rejected"):
            probe.probe(ttl_seconds=0.01)
        self.assertIsNone(fake.handler)

    def test_probe_repr_and_health_records_do_not_expose_credentials(self) -> None:
        probe = AlpacaIexStreamHealthProbe(
            API_KEY,
            SECRET_KEY,
            stream_factory=lambda *args, **kwargs: _FakeIexStream(),
            clock=lambda: NOW,
        )
        result = probe.probe(ttl_seconds=0.02)
        combined = repr(probe) + repr(result)
        self.assertNotIn(API_KEY, combined)
        self.assertNotIn(SECRET_KEY, combined)


if __name__ == "__main__":
    unittest.main()
