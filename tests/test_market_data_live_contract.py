from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

from alpaca_bot.market_data_adapter import (
    AlpacaEventContext,
    AlpacaMarketDataRest,
    AlpacaOfficialCalendarRest,
    JsonReadResponse,
    build_calendar_request,
    build_historical_bars_request,
    build_historical_quotes_request,
    build_latest_quote_request,
)
from alpaca_bot.live_shadow import BoundedRestShadowSource
from alpaca_bot.market_calendar import session_from_eastern


UTC = timezone.utc
HASH_A = "a" * 64
HASH_B = "b" * 64


class _FakeReadTransport:
    def __init__(self, payloads: list[object]) -> None:
        self.payloads = list(payloads)
        self.requests = []

    def get_json(self, request, *, timeout_seconds):
        self.requests.append((request, timeout_seconds))
        if not self.payloads:
            raise AssertionError("unexpected read")
        return JsonReadResponse(
            self.payloads.pop(0), request.url, f"req-{len(self.requests)}"
        )


class _InclusiveCurrentMinuteBarTransport:
    """Model the provider's inclusive bar endpoint without using a network."""

    def __init__(self, *, current_minute_start: datetime) -> None:
        self.current_minute_start = current_minute_start
        self.requests = []

    def get_json(self, request, *, timeout_seconds):
        del timeout_seconds
        self.requests.append(request)
        query = parse_qs(urlsplit(request.url).query)
        requested_end = datetime.fromisoformat(query["end"][0].replace("Z", "+00:00"))
        closed_start = self.current_minute_start - timedelta(minutes=1)
        bars = [
            {
                "t": closed_start.isoformat().replace("+00:00", "Z"),
                "o": "100",
                "h": "101",
                "l": "99",
                "c": "100.5",
                "v": "1000",
            }
        ]
        # The Alpaca endpoint's end bound is inclusive.  A request through the
        # current minute exposes its still-forming bar; a strictly earlier end
        # returns closed history only.
        if requested_end >= self.current_minute_start:
            bars.append(
                {
                    "t": self.current_minute_start.isoformat().replace(
                        "+00:00", "Z"
                    ),
                    "o": "100.5",
                    "h": "101.5",
                    "l": "100",
                    "c": "101",
                    "v": "500",
                }
            )
        return JsonReadResponse(
            {"symbol": "SPY", "bars": bars, "next_page_token": None},
            request.url,
            f"req-{len(self.requests)}",
        )


def _context() -> AlpacaEventContext:
    return AlpacaEventContext(
        "run_live_contract",
        "session_live_contract",
        "v4-test",
        HASH_A,
        HASH_B,
        "opening_range_momentum",
        "PRICE_ONLY_CONTROL_V1",
    )


class AlpacaReadContractTests(unittest.TestCase):
    def test_pure_builders_emit_only_documented_fixed_get_resources(self) -> None:
        start = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
        end = datetime(2026, 7, 20, 14, 0, tzinfo=UTC)
        requests = (
            build_latest_quote_request("SPY", "iex"),
            build_historical_bars_request(
                "SPY", "iex", start_at_utc=start, end_at_utc=end, limit=1000
            ),
            build_historical_quotes_request(
                "SPY", "iex", start_at_utc=start, end_at_utc=end, limit=1000
            ),
            build_calendar_request(date(2026, 7, 20), date(2026, 7, 20)),
        )
        self.assertEqual(
            [
                "/v2/stocks/SPY/quotes/latest",
                "/v2/stocks/SPY/bars",
                "/v2/stocks/SPY/quotes",
                "/v2/calendar",
            ],
            [urlsplit(request.url).path for request in requests],
        )
        self.assertEqual("iex", parse_qs(urlsplit(requests[0].url).query)["feed"][0])
        self.assertEqual(
            "raw", parse_qs(urlsplit(requests[1].url).query)["adjustment"][0]
        )
        self.assertEqual(
            "TRADING", parse_qs(urlsplit(requests[3].url).query)["date_type"][0]
        )

    def test_historical_bar_batch_excludes_the_inclusive_forming_minute(self) -> None:
        """A current-time scan must request only intervals already closed."""

        now = datetime(2026, 7, 20, 14, 0, 15, tzinfo=UTC)
        transport = _InclusiveCurrentMinuteBarTransport(
            current_minute_start=now.replace(second=0, microsecond=0)
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=now - timedelta(minutes=2),
            end_at_utc=now,
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertTrue(batch.complete)
        self.assertEqual(1, len(batch.events))
        self.assertEqual(
            now.replace(second=0, microsecond=0) - timedelta(minutes=1),
            batch.events[0].exchange_timestamp,
        )
        self.assertEqual(1, len(transport.requests))
        query = parse_qs(urlsplit(transport.requests[0].url).query)
        self.assertEqual(
            now.replace(second=0, microsecond=0) - timedelta(microseconds=1),
            datetime.fromisoformat(query["end"][0].replace("Z", "+00:00")),
        )

    def test_historical_bar_batch_returns_empty_when_no_closed_interval_exists(
        self,
    ) -> None:
        now = datetime(2026, 7, 20, 14, 0, 15, tzinfo=UTC)
        transport = _InclusiveCurrentMinuteBarTransport(
            current_minute_start=now.replace(second=0, microsecond=0)
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=now.replace(second=0, microsecond=0),
            end_at_utc=now,
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertTrue(batch.complete)
        self.assertEqual((), batch.events)
        self.assertEqual([], transport.requests)

    def test_historical_bar_batch_caps_exact_minute_boundary(self) -> None:
        now = datetime(2026, 7, 20, 14, 5, tzinfo=UTC)
        transport = _InclusiveCurrentMinuteBarTransport(
            current_minute_start=now
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=now - timedelta(minutes=2),
            end_at_utc=now,
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertEqual(1, len(batch.events))
        query = parse_qs(urlsplit(transport.requests[0].url).query)
        self.assertEqual(
            now - timedelta(microseconds=1),
            datetime.fromisoformat(query["end"][0].replace("Z", "+00:00")),
        )

    def test_historical_bar_batch_caps_exact_official_session_close(self) -> None:
        official_regular_close = datetime(2026, 7, 20, 20, 0, tzinfo=UTC)
        transport = _InclusiveCurrentMinuteBarTransport(
            current_minute_start=official_regular_close
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: official_regular_close,
        )

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=official_regular_close - timedelta(minutes=2),
            end_at_utc=official_regular_close,
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertEqual(1, len(batch.events))
        self.assertEqual(
            official_regular_close - timedelta(minutes=1),
            batch.events[0].exchange_timestamp,
        )
        query = parse_qs(urlsplit(transport.requests[0].url).query)
        self.assertEqual(
            official_regular_close - timedelta(microseconds=1),
            datetime.fromisoformat(query["end"][0].replace("Z", "+00:00")),
        )

    def test_canonical_historical_pages_bind_symbol_feed_and_page_token(self) -> None:
        first = {
            "symbol": "SPY",
            "bars": [
                {
                    "t": "2026-07-20T13:30:00Z",
                    "o": "100",
                    "h": "101",
                    "l": "99",
                    "c": "100.5",
                    "v": "1000",
                }
            ],
            "next_page_token": "page-two",
        }
        second = {
            "symbol": "SPY",
            "bars": [
                {
                    "t": "2026-07-20T13:31:00Z",
                    "o": "100.5",
                    "h": "101",
                    "l": "100",
                    "c": "100.75",
                    "v": "900",
                }
            ],
            "next_page_token": None,
        }
        transport = _FakeReadTransport([first, second])
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
        )
        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
            end_at_utc=datetime(2026, 7, 20, 13, 59, tzinfo=UTC),
            context=_context(),
            page_size=1,
            max_pages=2,
        )
        self.assertTrue(batch.complete)
        self.assertEqual(2, batch.pages_read)
        self.assertEqual((0, 1), tuple(event.sequence for event in batch.events))
        self.assertTrue(all(event.provider == "alpaca_market_data" for event in batch.events))
        self.assertTrue(all(event.feed.value == "iex" for event in batch.events))
        second_query = parse_qs(urlsplit(transport.requests[1][0].url).query)
        self.assertEqual("page-two", second_query["page_token"][0])

    def test_canonical_historical_null_collection_is_an_empty_batch(self) -> None:
        transport = _FakeReadTransport(
            [{"symbol": "SPY", "bars": None, "next_page_token": None}]
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
        )

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 59, tzinfo=UTC),
            end_at_utc=datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertTrue(batch.complete)
        self.assertEqual(1, batch.pages_read)
        self.assertEqual((), batch.events)

    def test_canonical_historical_null_quotes_are_an_empty_batch(self) -> None:
        transport = _FakeReadTransport(
            [{"symbol": "SPY", "quotes": None, "next_page_token": None}]
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
        )

        batch = adapter.historical_quote_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 59, tzinfo=UTC),
            end_at_utc=datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
            context=_context(),
            page_size=10,
            max_pages=1,
        )

        self.assertTrue(batch.complete)
        self.assertEqual(1, batch.pages_read)
        self.assertEqual((), batch.events)

    def test_canonical_historical_schema_and_symbol_mismatches_fail_closed(self) -> None:
        cases = (
            ({"symbol": "SPY", "next_page_token": None}, "schema"),
            (
                {"symbol": "SPY", "bars": {}, "next_page_token": None},
                "schema",
            ),
            (
                {"symbol": "QQQ", "bars": [], "next_page_token": None},
                "symbol",
            ),
        )
        for payload, expected in cases:
            with self.subTest(payload=payload):
                adapter = AlpacaMarketDataRest(
                    transport=_FakeReadTransport([payload]),
                    clock=lambda: datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
                )
                with self.assertRaisesRegex(RuntimeError, expected):
                    adapter.historical_bar_batch(
                        "SPY",
                        feed="iex",
                        start_at_utc=datetime(2026, 7, 20, 13, 59, tzinfo=UTC),
                        end_at_utc=datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
                        context=_context(),
                        page_size=10,
                        max_pages=1,
                    )

    def test_canonical_latest_quote_requires_top_level_symbol_binding(self) -> None:
        transport = _FakeReadTransport(
            [
                {
                    "symbol": "QQQ",
                    "quote": {
                        "t": "2026-07-20T13:46:00Z",
                        "bp": "100",
                        "ap": "100.01",
                        "bs": "2",
                        "as": "3",
                    },
                }
            ]
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 20, 13, 46, 1, tzinfo=UTC),
        )
        with self.assertRaisesRegex(RuntimeError, "symbol"):
            adapter.latest_quote_event("SPY", feed="iex", context=_context())

    def test_canonical_latest_quote_keeps_bounded_skew_causal(self) -> None:
        received_at = datetime(2026, 7, 20, 13, 46, 1, tzinfo=UTC)
        event_at = datetime(2026, 7, 20, 13, 46, 5, tzinfo=UTC)
        transport = _FakeReadTransport(
            [
                {
                    "symbol": "SPY",
                    "quote": {
                        "t": event_at.isoformat().replace("+00:00", "Z"),
                        "bp": "100",
                        "ap": "100.01",
                        "bs": "2",
                        "as": "3",
                    },
                }
            ]
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: received_at,
        )

        event = adapter.latest_quote_event(
            "SPY",
            feed="iex",
            context=_context(),
        )

        self.assertEqual(event_at, event.exchange_timestamp)
        self.assertEqual(event_at, event.provider_received_at)
        self.assertEqual(event_at, event.available_at)
        self.assertEqual(event_at, event.payload["event_at"])

    def test_distinct_nanosecond_quotes_can_share_python_microsecond(self) -> None:
        transport = _FakeReadTransport(
            [
                {
                    "symbol": "SPY",
                    "quotes": [
                        {
                            "t": "2026-07-20T13:30:00.123456700Z",
                            "bp": "100.00",
                            "ap": "100.01",
                            "bs": "2",
                            "as": "3",
                        },
                        {
                            "t": "2026-07-20T13:30:00.123456800Z",
                            "bp": "100.01",
                            "ap": "100.02",
                            "bs": "4",
                            "as": "5",
                        },
                    ],
                    "next_page_token": None,
                }
            ]
        )
        adapter = AlpacaMarketDataRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 20, 14, 0, tzinfo=UTC),
        )
        batch = adapter.historical_quote_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
            end_at_utc=datetime(2026, 7, 20, 13, 31, tzinfo=UTC),
            context=_context(),
        )
        self.assertTrue(batch.complete)
        self.assertEqual(2, len(batch.events))
        self.assertEqual(
            batch.events[0].exchange_timestamp,
            batch.events[1].exchange_timestamp,
        )
        self.assertNotEqual(batch.events[0].event_id, batch.events[1].event_id)

    def test_official_calendar_preserves_early_close_and_known_closure(self) -> None:
        transport = _FakeReadTransport(
            [[{"date": "2026-07-03", "open": "09:30", "close": "13:00"}]]
        )
        adapter = AlpacaOfficialCalendarRest(
            transport=transport,
            clock=lambda: datetime(2026, 7, 1, 12, 0, tzinfo=UTC),
        )
        calendar = adapter.calendar(date(2026, 7, 3), date(2026, 7, 4))
        session = calendar.require_session(date(2026, 7, 3))
        self.assertTrue(session.is_early_close)
        self.assertEqual(17, session.close_utc.hour)
        self.assertIsNone(calendar.session_on(date(2026, 7, 4)))
        request = transport.requests[0][0]
        self.assertEqual("https://paper-api.alpaca.markets", request.origin)

    def test_bounded_rest_source_backfills_then_deduplicates_quote_polls(self) -> None:
        bar_payload = {
            "symbol": "SPY",
            "bars": [
                {
                    "t": "2026-07-20T13:30:00Z",
                    "o": "100",
                    "h": "100.2",
                    "l": "99.8",
                    "c": "100.1",
                    "v": "1000",
                }
            ],
            "next_page_token": None,
        }
        quote_payload = {
            "symbol": "SPY",
            "quote": {
                "t": "2026-07-20T13:31:59.900000Z",
                "bp": "100.10",
                "ap": "100.11",
                "bs": "10",
                "as": "11",
            },
        }
        transport = _FakeReadTransport([bar_payload, quote_payload, quote_payload])
        now = [datetime(2026, 7, 20, 13, 32, tzinfo=UTC)]

        def sleep(seconds: float) -> None:
            from datetime import timedelta

            now[0] += timedelta(seconds=seconds)

        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now[0])
        source = BoundedRestShadowSource(
            adapter,
            max_polls=2,
            clock=lambda: now[0],
            sleeper=sleep,
        )
        session = session_from_eastern(
            date(2026, 7, 20),
            calendar_version="source-test",
            source="source-test",
        )
        capture = source.collect(
            session=session,
            context=_context(),
            symbol="SPY",
            feed="iex",
            deadline_at_utc=datetime(2026, 7, 20, 13, 32, 10, tzinfo=UTC),
            max_events=10,
        )
        self.assertEqual(("bar", "quote"), tuple(event.event_type for event in capture.events))
        self.assertEqual(2, capture.polls)
        self.assertEqual(1, capture.duplicate_quotes_suppressed)
        self.assertEqual("poll_limit_reached", capture.terminal_reason)


if __name__ == "__main__":
    unittest.main()
