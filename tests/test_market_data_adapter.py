from __future__ import annotations

import json
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

from alpaca_bot.data import FeedIntegrityError
from alpaca_bot.market_data_adapter import (
    AlpacaEventContext,
    AlpacaMarketDataRest,
    JsonReadResponse,
    MarketDataAdapterError,
    MarketDataUnavailableError,
)


UTC = timezone.utc


class _Response:
    def __init__(self, payload: object, url: str = "https://data.alpaca.markets/v2/stocks/SPY/quotes/latest") -> None:
        self._raw = json.dumps(payload).encode("utf-8")
        self._url = url

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def geturl(self) -> str:
        return self._url

    def read(self, amount: int) -> bytes:
        return self._raw[:amount]


class _Opener:
    def __init__(self, response: _Response) -> None:
        self.response = response
        self.requests = []

    def open(self, request, timeout):
        self.requests.append((request, timeout))
        return self.response


class _FailingOpener:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    def open(self, request, timeout):
        del request, timeout
        raise self.error


class _HistoricalTransport:
    def __init__(self, payload: object) -> None:
        self.payload = payload
        self.requests = []

    def get_json(self, request, *, timeout_seconds):
        self.requests.append((request, timeout_seconds))
        return JsonReadResponse(self.payload, request.url, "req-historical")


def _context() -> AlpacaEventContext:
    return AlpacaEventContext(
        run_id="run_market_data_adapter",
        session_id="session_market_data_adapter",
        code_version="test",
        config_hash="a" * 64,
        risk_policy_hash="b" * 64,
        strategy_id="opening_range_momentum",
        model_id="PRICE_ONLY_CONTROL_V1",
    )


class MarketDataAdapterTests(unittest.TestCase):
    def _adapter(
        self,
        payload: object,
        *,
        url: str | None = None,
        received_at: datetime | None = None,
    ):
        response = _Response(payload, url or "https://data.alpaca.markets/v2/stocks/SPY/quotes/latest")
        opener = _Opener(response)
        with patch("urllib.request.build_opener", return_value=opener):
            adapter = AlpacaMarketDataRest(
                api_key="test-key",
                secret_key="test-secret",
                clock=lambda: received_at
                or datetime(2026, 7, 20, 13, 46, 1, tzinfo=UTC),
            )
        return adapter, opener

    def test_latest_quote_is_typed_and_fixed_origin(self) -> None:
        adapter, opener = self._adapter(
            {"quote": {"t": "2026-07-20T13:46:00.9Z", "bp": "100", "ap": "100.1", "bs": "2", "as": "3"}}
        )
        quote = adapter.latest_quote("SPY", feed="iex")
        self.assertEqual("SPY", quote.symbol)
        self.assertEqual("iex", quote.feed.value)
        self.assertEqual(1, len(opener.requests))
        request = opener.requests[0][0]
        self.assertTrue(request.full_url.startswith("https://data.alpaca.markets/v2/stocks/"))

    def test_latest_quote_allows_only_bounded_provider_clock_skew(self) -> None:
        received_at = datetime(2026, 7, 20, 13, 46, 1, tzinfo=UTC)
        event_at = received_at + timedelta(seconds=5)
        payload = {
            "quote": {
                "t": event_at.isoformat().replace("+00:00", "Z"),
                "bp": "100",
                "ap": "100.1",
                "bs": "2",
                "as": "3",
            }
        }
        skewed_adapter, _ = self._adapter(payload, received_at=received_at)
        aligned_adapter, _ = self._adapter(payload, received_at=event_at)

        skewed_quote = skewed_adapter.latest_quote("SPY", feed="iex")
        aligned_quote = aligned_adapter.latest_quote("SPY", feed="iex")

        self.assertEqual(event_at, skewed_quote.event_at)
        self.assertEqual(event_at, skewed_quote.available_at)
        self.assertEqual(aligned_quote.event_id, skewed_quote.event_id)

        beyond_bound = dict(payload)
        beyond_bound["quote"] = dict(payload["quote"])
        beyond_bound["quote"]["t"] = (
            event_at + timedelta(microseconds=1)
        ).isoformat().replace("+00:00", "Z")
        rejected_adapter, _ = self._adapter(
            beyond_bound,
            received_at=received_at,
        )
        with self.assertRaisesRegex(
            MarketDataAdapterError, "quote timestamp is in the future"
        ):
            rejected_adapter.latest_quote("SPY", feed="iex")

    def test_unknown_symbol_and_delayed_feed_fail_before_request(self) -> None:
        adapter, opener = self._adapter({"quote": {}})
        with self.assertRaises(MarketDataAdapterError):
            adapter.latest_quote("AAPL", feed="iex")
        with self.assertRaises(FeedIntegrityError):
            adapter.latest_quote("SPY", feed="delayed_sip")
        self.assertEqual([], opener.requests)

    def test_redirected_response_is_rejected(self) -> None:
        adapter, _ = self._adapter(
            {"quote": {}}, url="https://example.invalid/redirected"
        )
        with self.assertRaises(MarketDataAdapterError):
            adapter.latest_quote("SPY", feed="iex")

    def test_repr_redacts_credentials(self) -> None:
        adapter, _ = self._adapter({"quote": {}})
        rendered = repr(adapter)
        self.assertNotIn("test-key", rendered)
        self.assertNotIn("test-secret", rendered)

    def test_retryable_http_and_network_failures_have_precise_type(self) -> None:
        url = "https://data.alpaca.markets/v2/stocks/SPY/quotes/latest?feed=iex"
        failures = (
            urllib.error.HTTPError(url, 429, "rate limited", None, None),
            urllib.error.HTTPError(url, 503, "unavailable", None, None),
            urllib.error.URLError("temporary DNS failure"),
            TimeoutError("timed out"),
            ConnectionError("connection reset"),
        )
        for failure in failures:
            with self.subTest(failure=type(failure).__name__):
                opener = _FailingOpener(failure)
                with patch("urllib.request.build_opener", return_value=opener):
                    adapter = AlpacaMarketDataRest(
                        api_key="test-key",
                        secret_key="test-secret",
                    )

                with self.assertRaises(MarketDataUnavailableError):
                    adapter.latest_quote("SPY", feed="iex")

    def test_auth_http_failure_is_hard_not_retryable(self) -> None:
        url = "https://data.alpaca.markets/v2/stocks/SPY/quotes/latest?feed=iex"
        opener = _FailingOpener(
            urllib.error.HTTPError(url, 403, "forbidden", None, None)
        )
        with patch("urllib.request.build_opener", return_value=opener):
            adapter = AlpacaMarketDataRest(
                api_key="test-key",
                secret_key="test-secret",
            )

        with self.assertRaises(MarketDataAdapterError) as raised:
            adapter.latest_quote("SPY", feed="iex")

        self.assertNotIsInstance(raised.exception, MarketDataUnavailableError)

    def test_expired_read_deadline_is_precisely_unavailable(self) -> None:
        now = datetime(2026, 7, 20, 13, 46, 1, tzinfo=UTC)
        adapter, opener = self._adapter({}, received_at=now)

        with self.assertRaises(MarketDataUnavailableError):
            adapter.latest_quote(
                "SPY",
                feed="iex",
                deadline_at_utc=now,
            )

        self.assertEqual([], opener.requests)

    def test_historical_bar_request_caps_end_before_current_interval(self) -> None:
        now = datetime(2026, 7, 20, 14, 5, 1, tzinfo=UTC)
        transport = _HistoricalTransport(
            {
                "symbol": "SPY",
                "bars": [
                    {
                        "t": "2026-07-20T14:04:00Z",
                        "o": "100",
                        "h": "101",
                        "l": "99",
                        "c": "100.5",
                        "v": "1000",
                    }
                ],
                "next_page_token": None,
            }
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
            end_at_utc=now,
            context=_context(),
        )

        self.assertEqual(1, len(batch.events))
        query = parse_qs(urlsplit(transport.requests[0][0].url).query)
        self.assertEqual("2026-07-20T14:04:59.999999Z", query["end"][0])

    def test_historical_bar_request_before_first_close_uses_no_network(self) -> None:
        now = datetime(2026, 7, 20, 13, 30, 30, tzinfo=UTC)
        transport = _HistoricalTransport({})
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        batch = adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
            end_at_utc=now,
            context=_context(),
        )

        self.assertTrue(batch.complete)
        self.assertEqual(0, batch.pages_read)
        self.assertEqual((), batch.events)
        self.assertEqual([], transport.requests)

    def test_historical_bar_request_preserves_past_end(self) -> None:
        now = datetime(2026, 7, 20, 14, 5, 1, tzinfo=UTC)
        transport = _HistoricalTransport(
            {"symbol": "SPY", "bars": [], "next_page_token": None}
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)
        requested_end = datetime(2026, 7, 20, 14, 3, tzinfo=UTC)

        adapter.historical_bar_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
            end_at_utc=requested_end,
            context=_context(),
        )

        query = parse_qs(urlsplit(transport.requests[0][0].url).query)
        self.assertEqual("2026-07-20T14:03:00Z", query["end"][0])

    def test_historical_quote_request_preserves_current_end(self) -> None:
        now = datetime(2026, 7, 20, 14, 5, 1, tzinfo=UTC)
        transport = _HistoricalTransport(
            {"symbol": "SPY", "quotes": [], "next_page_token": None}
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        adapter.historical_quote_batch(
            "SPY",
            feed="iex",
            start_at_utc=datetime(2026, 7, 20, 14, 5, tzinfo=UTC),
            end_at_utc=now,
            context=_context(),
        )

        query = parse_qs(urlsplit(transport.requests[0][0].url).query)
        self.assertEqual("2026-07-20T14:05:01Z", query["end"][0])

    def test_historical_bar_response_still_rejects_unclosed_bar(self) -> None:
        now = datetime(2026, 7, 20, 14, 5, 1, tzinfo=UTC)
        transport = _HistoricalTransport(
            {
                "symbol": "SPY",
                "bars": [
                    {
                        "t": "2026-07-20T14:05:00Z",
                        "o": "100",
                        "h": "101",
                        "l": "99",
                        "c": "100.5",
                        "v": "1000",
                    }
                ],
                "next_page_token": None,
            }
        )
        adapter = AlpacaMarketDataRest(transport=transport, clock=lambda: now)

        with self.assertRaisesRegex(MarketDataAdapterError, "unclosed bar"):
            adapter.historical_bar_batch(
                "SPY",
                feed="iex",
                start_at_utc=datetime(2026, 7, 20, 13, 30, tzinfo=UTC),
                end_at_utc=now,
                context=_context(),
            )


if __name__ == "__main__":
    unittest.main()
