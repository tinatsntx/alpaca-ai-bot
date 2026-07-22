from __future__ import annotations

import ast
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from typing import cast
import unittest
import urllib.parse
import urllib.request
from unittest.mock import patch

from alpaca_bot.data import Feed, FeedIntegrityError
from alpaca_bot.domain import canonical_json
from alpaca_bot.dynamic_market_data_adapter import (
    AlpacaDynamicMarketDataRest,
    DATA_ORIGIN,
    DynamicEndpoint,
    DynamicJsonResponse,
    DynamicMarketDataAdapterError,
    DynamicMarketDataBoundExceeded,
    DynamicReadRequest,
    EntitlementAccess,
    MarketDataPlan,
    PAPER_ORIGIN,
    ReadAuthority,
    SanitizedEntitlementProbe,
    bind_active_assets,
    bind_corporate_actions,
    bind_most_actives_candidate_seed,
    bind_news,
    bind_official_calendar,
    bind_stock_bars,
    bind_stock_snapshots,
    build_active_us_equity_assets_request,
    build_corporate_actions_request,
    build_most_actives_candidate_seed_request,
    build_news_request,
    build_official_calendar_request,
    build_stock_bars_request,
    build_stock_daily_bars_request,
    build_stock_snapshots_request,
)
from alpaca_bot.market_calendar import MarketClosed


UTC = timezone.utc
ROOT = Path(__file__).resolve().parents[1]
START = datetime(2026, 7, 22, 8, 0, tzinfo=UTC)
END = datetime(2026, 7, 22, 13, 25, tzinfo=UTC)


def _query(request) -> dict[str, str]:
    return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(request.url).query))


def _json_response(request, payload: object) -> DynamicJsonResponse:
    return DynamicJsonResponse(payload, request.url, "req_bind_1")


def _bar(timestamp: str) -> dict[str, object]:
    return {
        "t": timestamp,
        "o": "100.00",
        "h": "102.00",
        "l": "99.50",
        "c": "101.25",
        "v": "12345",
        "n": 321,
        "vw": "100.75",
    }


class _Response:
    def __init__(
        self,
        payload: object = None,
        *,
        raw: bytes | None = None,
        url: str,
        request_id: str | None = "req_test_1",
    ) -> None:
        self._raw = json.dumps(payload).encode("utf-8") if raw is None else raw
        self._url = url
        self.headers = {} if request_id is None else {"X-Request-ID": request_id}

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
        self.requests: list[tuple[urllib.request.Request, float]] = []

    def open(self, request: urllib.request.Request, timeout: float):
        self.requests.append((request, timeout))
        return self.response


class _InjectedTransport:
    def __init__(self, response: DynamicJsonResponse) -> None:
        self.response = response
        self.calls = []

    def get_json(self, request, *, timeout_seconds):
        self.calls.append((request, timeout_seconds))
        return self.response


class DynamicMarketDataRequestTests(unittest.TestCase):
    def test_official_calendar_is_fixed_to_paper_get_and_bounded(self) -> None:
        request = build_official_calendar_request(
            start_date=date(2026, 7, 1),
            end_date=date(2026, 7, 31),
        )
        self.assertEqual("GET", request.method)
        self.assertEqual(PAPER_ORIGIN, request.origin)
        self.assertEqual("/v2/calendar", urllib.parse.urlsplit(request.url).path)
        self.assertEqual(
            {"start": "2026-07-01", "end": "2026-07-31", "date_type": "TRADING"},
            _query(request),
        )
        self.assertEqual(ReadAuthority.OFFICIAL_SESSION_INPUT, request.authority)
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_official_calendar_request(
                start_date=date(2026, 1, 1),
                end_date=date(2026, 7, 22),
            )

    def test_active_assets_is_fixed_to_paper_get_and_us_equities(self) -> None:
        request = build_active_us_equity_assets_request()
        self.assertEqual("GET", request.method)
        self.assertEqual(PAPER_ORIGIN, request.origin)
        self.assertEqual("/v2/assets", urllib.parse.urlsplit(request.url).path)
        self.assertEqual(
            {"status": "active", "asset_class": "us_equity"},
            _query(request),
        )
        self.assertEqual(ReadAuthority.ELIGIBLE_UNIVERSE_INPUT, request.authority)
        self.assertIsNone(request.feed)

    def test_news_accepts_dynamic_equities_and_retains_causal_bounds(self) -> None:
        request = build_news_request(
            symbols=("aapl", "BRK.B"),
            start_utc=START,
            end_utc=END,
            page_token="page-token",
        )
        query = _query(request)
        self.assertEqual(DATA_ORIGIN, request.origin)
        self.assertEqual(("AAPL", "BRK.B"), request.symbols)
        self.assertEqual("AAPL,BRK.B", query["symbols"])
        self.assertEqual("asc", query["sort"])
        self.assertEqual("false", query["include_content"])
        self.assertEqual("page-token", query["page_token"])
        self.assertIsNone(request.feed)

    def test_dynamic_symbols_are_strict_unique_and_bounded(self) -> None:
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "invalid"):
            build_stock_snapshots_request(symbols=("AAPL,MSFT",), feed="iex")
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            build_stock_snapshots_request(symbols=("aapl", "AAPL"), feed="iex")
        with self.assertRaises(TypeError):
            build_stock_snapshots_request(symbols="AAPL", feed="iex")
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_stock_snapshots_request(
                symbols=tuple(f"A{index}" for index in range(101)),
                feed="iex",
            )

    def test_news_time_window_and_page_token_are_bounded(self) -> None:
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_news_request(
                symbols=("AAPL",),
                start_utc=END,
                end_utc=START,
            )
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_news_request(
                symbols=("AAPL",),
                start_utc=START,
                end_utc=END,
                page_token="x" * 4097,
            )

    def test_corporate_actions_uses_current_data_endpoint_and_delay_label(self) -> None:
        request = build_corporate_actions_request(
            symbols=("AAPL", "MSFT"),
            start_date=date(2026, 5, 1),
            end_date=date(2026, 7, 22),
            action_types=("reverse_split", "name_change"),
        )
        query = _query(request)
        self.assertEqual(DATA_ORIGIN, request.origin)
        self.assertEqual("/v1/corporate-actions", urllib.parse.urlsplit(request.url).path)
        self.assertEqual("us", query["region"])
        self.assertEqual("reverse_split,name_change", query["types"])
        self.assertEqual(
            ReadAuthority.CORPORATE_ACTION_INPUT_DELAY_POSSIBLE,
            request.authority,
        )
        self.assertIsNone(request.feed)

    def test_corporate_action_types_and_dates_fail_closed(self) -> None:
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "types"):
            build_corporate_actions_request(
                symbols=("AAPL",),
                start_date=date(2026, 7, 1),
                end_date=date(2026, 7, 22),
                action_types=("made_up_action",),
            )
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_corporate_actions_request(
                symbols=("AAPL",),
                start_date=date(2026, 7, 22),
                end_date=date(2026, 7, 1),
            )

    def test_most_actives_is_sip_seed_only_and_never_gap_authority(self) -> None:
        request = build_most_actives_candidate_seed_request(top=25)
        self.assertEqual(Feed.SIP, request.feed)
        self.assertEqual(
            ReadAuthority.CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE,
            request.authority,
        )
        self.assertEqual(
            "/v1beta1/screener/stocks/most-actives",
            urllib.parse.urlsplit(request.url).path,
        )
        self.assertEqual({"by": "volume", "top": "25"}, _query(request))
        self.assertNotIn("gap", cast(DynamicEndpoint, request.endpoint).value)
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            build_most_actives_candidate_seed_request(top=101)

    def test_most_actives_response_binds_to_non_authoritative_seed(self) -> None:
        request = build_most_actives_candidate_seed_request(top=2)
        response = DynamicJsonResponse(
            {"most_actives": [{"symbol": "AAPL"}, {"symbol": "MSFT"}]},
            request.url,
            "req_seed",
        )
        seed = bind_most_actives_candidate_seed(
            request=request,
            response=response,
            observed_at_utc=END,
        )
        self.assertEqual(("AAPL", "MSFT"), seed.symbols)
        self.assertEqual("sip", seed.to_dict()["feed"])
        self.assertEqual(
            "CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE",
            seed.to_dict()["authority"],
        )
        self.assertEqual(request.request_sha256, seed.source_request_sha256)

    def test_most_actives_payload_cannot_exceed_or_duplicate_seed_bound(self) -> None:
        request = build_most_actives_candidate_seed_request(top=1)
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            bind_most_actives_candidate_seed(
                request=request,
                response=DynamicJsonResponse(
                    {"most_actives": [{"symbol": "AAPL"}, {"symbol": "MSFT"}]},
                    request.url,
                ),
                observed_at_utc=END,
            )
        request = build_most_actives_candidate_seed_request(top=2)
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "symbol"):
            bind_most_actives_candidate_seed(
                request=request,
                response=DynamicJsonResponse(
                    {"most_actives": [{"symbol": "AAPL"}, {"symbol": "aapl"}]},
                    request.url,
                ),
                observed_at_utc=END,
            )

    def test_snapshots_require_an_exact_decision_grade_feed(self) -> None:
        iex = build_stock_snapshots_request(symbols=("AAPL",), feed="iex")
        sip = build_stock_snapshots_request(symbols=("AAPL",), feed="sip")
        self.assertEqual(Feed.IEX, iex.feed)
        self.assertEqual("iex", _query(iex)["feed"])
        self.assertEqual(Feed.SIP, sip.feed)
        self.assertEqual("sip", _query(sip)["feed"])
        with self.assertRaises(FeedIntegrityError):
            build_stock_snapshots_request(symbols=("AAPL",), feed="delayed_sip")

    def test_bars_are_fixed_to_one_minute_raw_ascending_and_feed_labeled(self) -> None:
        request = build_stock_bars_request(
            symbols=("AAPL", "NVDA"),
            feed="iex",
            start_utc=START,
            end_utc=END,
            limit=5000,
            page_token="next/page==",
        )
        query = _query(request)
        self.assertEqual("1Min", query["timeframe"])
        self.assertEqual("raw", query["adjustment"])
        self.assertEqual("asc", query["sort"])
        self.assertEqual("iex", query["feed"])
        self.assertEqual("next/page==", query["page_token"])
        self.assertEqual(Feed.IEX, request.feed)

    def test_daily_bars_are_explicitly_one_day_split_adjusted(self) -> None:
        request = build_stock_daily_bars_request(
            symbols=("AAPL",),
            feed="sip",
            start_utc=START - timedelta(days=30),
            end_utc=END,
        )
        query = _query(request)
        self.assertEqual(DynamicEndpoint.STOCK_DAILY_BARS, request.endpoint)
        self.assertEqual("1Day", query["timeframe"])
        self.assertEqual("split", query["adjustment"])
        self.assertEqual("asc", query["sort"])
        self.assertEqual("sip", query["feed"])

    def test_request_repr_and_sanitized_view_omit_query_tokens(self) -> None:
        request = build_news_request(
            symbols=("AAPL",),
            start_utc=START,
            end_utc=END,
            page_token="provider-cursor-not-for-logs",
        )
        rendered = repr(request)
        self.assertNotIn("provider-cursor-not-for-logs", rendered)
        self.assertNotIn("provider-cursor-not-for-logs", json.dumps(request.to_sanitized_dict()))
        self.assertRegex(request.request_sha256, r"^[0-9a-f]{64}$")

    def test_direct_request_construction_cannot_bypass_query_bounds(self) -> None:
        with self.assertRaises(DynamicMarketDataBoundExceeded):
            DynamicReadRequest(
                endpoint=DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED,
                origin=DATA_ORIGIN,
                path_and_query=(
                    "/v1beta1/screener/stocks/most-actives?by=volume&top=1000000"
                ),
                authority=ReadAuthority.CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE,
                feed="sip",
            )


class ProviderBindingTests(unittest.TestCase):
    @staticmethod
    def _snapshot_payload(*, quote_timestamp: str = "2026-07-22T13:24:59Z"):
        return {
            "AAPL": {
                "latestTrade": {
                    "t": "2026-07-22T13:24:58Z",
                    "p": "101.25",
                    "s": "10",
                    "x": "V",
                    "c": ["@"],
                    "z": "C",
                },
                "latestQuote": {
                    "t": quote_timestamp,
                    "bp": "101.20",
                    "ap": "101.30",
                    "bs": "2",
                    "as": "3",
                    "bx": "V",
                    "ax": "V",
                    "c": ["R"],
                    "z": "C",
                },
                "minuteBar": _bar("2026-07-22T13:24:00Z"),
                "dailyBar": _bar("2026-07-22T04:00:00Z"),
                "prevDailyBar": _bar("2026-07-21T04:00:00Z"),
            }
        }

    def test_calendar_binds_official_sessions_and_explicit_closures(self) -> None:
        request = build_official_calendar_request(
            start_date=date(2026, 7, 4),
            end_date=date(2026, 7, 6),
        )
        bound = bind_official_calendar(
            request=request,
            response=_json_response(
                request,
                [{"date": "2026-07-06", "open": "09:30", "close": "16:00"}],
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        self.assertEqual(1, len(bound.sessions))
        session = bound.calendar.require_session(date(2026, 7, 6))
        self.assertEqual(datetime(2026, 7, 6, 13, 30, tzinfo=UTC), session.open_utc)
        with self.assertRaises(MarketClosed):
            bound.calendar.require_session(date(2026, 7, 5))
        self.assertRegex(bound.calendar_sha256, r"^[0-9a-f]{64}$")
        self.assertEqual(END, bound.evidence.received_at_utc)
        self.assertEqual(request.request_sha256, bound.evidence.request_sha256)
        self.assertRegex(bound.evidence.payload_sha256, r"^[0-9a-f]{64}$")

    def test_calendar_rejects_duplicate_and_out_of_request_sessions(self) -> None:
        request = build_official_calendar_request(
            start_date=date(2026, 7, 6),
            end_date=date(2026, 7, 7),
        )
        duplicate = [
            {"date": "2026-07-06", "open": "09:30", "close": "16:00"},
            {"date": "2026-07-06", "open": "09:30", "close": "16:00"},
        ]
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            bind_official_calendar(
                request=request,
                response=_json_response(request, duplicate),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "outside"):
            bind_official_calendar(
                request=request,
                response=_json_response(
                    request,
                    [{"date": "2026-07-08", "open": "09:30", "close": "16:00"}],
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_active_assets_bind_to_sorted_typed_read_only_records(self) -> None:
        request = build_active_us_equity_assets_request()
        bound = bind_active_assets(
            request=request,
            response=_json_response(
                request,
                [
                    {
                        "id": "asset-msft",
                        "class": "us_equity",
                        "exchange": "NASDAQ",
                        "symbol": "MSFT",
                        "name": "Microsoft Corp.",
                        "status": "active",
                        "tradable": True,
                        "fractionable": True,
                        "attributes": ["fractional_eh_enabled"],
                    },
                    {
                        "id": "asset-aapl",
                        "class": "us_equity",
                        "exchange": "NASDAQ",
                        "symbol": "AAPL",
                        "name": "Apple Inc.",
                        "status": "active",
                        "tradable": True,
                        "fractionable": True,
                    },
                ],
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        self.assertEqual(("AAPL", "MSFT"), tuple(row.symbol for row in bound.records))
        self.assertTrue(bound.records[0].tradable)
        self.assertRegex(bound.records[0].record_sha256, r"^[0-9a-f]{64}$")
        with self.assertRaises(AttributeError):
            bound.records[0].symbol = "NVDA"  # type: ignore[misc]

    def test_active_assets_normalize_only_the_exact_amex_exchange_alias(self) -> None:
        request = build_active_us_equity_assets_request()
        payload = []
        for symbol, exchange in (
            ("AAA", "AMEX"),
            ("BBB", "NYSE"),
            ("CCC", "ARCA"),
        ):
            payload.append(
                {
                    "id": f"asset-{symbol}",
                    "class": "us_equity",
                    "exchange": exchange,
                    "symbol": symbol,
                    "name": symbol,
                    "status": "active",
                    "tradable": True,
                    "fractionable": True,
                }
            )
        response = _json_response(request, payload)
        bound = bind_active_assets(
            request=request,
            response=response,
            received_at_utc=END,
            cutoff_utc=END,
        )

        self.assertEqual(
            ("NYSE_AMERICAN", "NYSE", "ARCA"),
            tuple(item.exchange for item in bound.records),
        )
        self.assertEqual(
            hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest(),
            bound.evidence.payload_sha256,
        )

    def test_active_assets_reject_duplicates_and_wrong_scope(self) -> None:
        request = build_active_us_equity_assets_request()
        asset = {
            "id": "asset-aapl",
            "class": "us_equity",
            "exchange": "NASDAQ",
            "symbol": "AAPL",
            "name": "Apple Inc.",
            "status": "active",
            "tradable": True,
            "fractionable": True,
        }
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            bind_active_assets(
                request=request,
                response=_json_response(request, [asset, asset]),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "escaped"):
            bind_active_assets(
                request=request,
                response=_json_response(request, [{**asset, "class": "crypto"}]),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_snapshots_bind_exact_feed_and_causal_timestamps(self) -> None:
        request = build_stock_snapshots_request(symbols=("AAPL",), feed="iex")
        bound = bind_stock_snapshots(
            request=request,
            response=_json_response(request, self._snapshot_payload()),
            received_at_utc=END,
            cutoff_utc=END,
        )
        snapshot = bound.records[0]
        latest_trade = snapshot.latest_trade
        latest_quote = snapshot.latest_quote
        minute_bar = snapshot.minute_bar
        daily_bar = snapshot.daily_bar
        previous_daily_bar = snapshot.previous_daily_bar
        assert latest_trade is not None
        assert latest_quote is not None
        assert minute_bar is not None
        assert daily_bar is not None
        assert previous_daily_bar is not None
        self.assertEqual(Feed.IEX, snapshot.feed)
        self.assertEqual("101.25", str(latest_trade.price))
        self.assertEqual("101.20", str(latest_quote.bid_price))
        self.assertEqual(END, minute_bar.closed_at_utc)
        self.assertIsNone(daily_bar.closed_at_utc)
        self.assertEqual("1Day", previous_daily_bar.timeframe)
        self.assertEqual(END, snapshot.evidence.available_at_utc)

    def test_snapshots_reject_extra_missing_and_post_cutoff_data(self) -> None:
        request = build_stock_snapshots_request(symbols=("AAPL",), feed="iex")
        payload = self._snapshot_payload()
        payload["MSFT"] = payload["AAPL"]
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "out-of-request"):
            bind_stock_snapshots(
                request=request,
                response=_json_response(request, payload),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "omitted"):
            bind_stock_snapshots(
                request=request,
                response=_json_response(request, {}),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "unavailable"):
            bind_stock_snapshots(
                request=request,
                response=_json_response(
                    request,
                    self._snapshot_payload(quote_timestamp="2026-07-22T13:25:01Z"),
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_raw_and_daily_bars_preserve_timeframe_adjustment_identity(self) -> None:
        raw_request = build_stock_bars_request(
            symbols=("AAPL",),
            feed="iex",
            start_utc=START,
            end_utc=END,
        )
        raw = bind_stock_bars(
            request=raw_request,
            response=_json_response(
                raw_request,
                {
                    "bars": {"AAPL": [_bar("2026-07-22T13:24:00Z")]},
                    "next_page_token": None,
                },
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        self.assertEqual("1Min", raw.records[0].timeframe)
        self.assertEqual("raw", raw.records[0].adjustment)
        self.assertEqual(END, raw.records[0].closed_at_utc)
        self.assertTrue(raw.complete)

        daily_request = build_stock_daily_bars_request(
            symbols=("AAPL",),
            feed="sip",
            start_utc=START - timedelta(days=30),
            end_utc=END,
        )
        daily = bind_stock_bars(
            request=daily_request,
            response=_json_response(
                daily_request,
                {
                    "bars": {"AAPL": [_bar("2026-07-21T04:00:00Z")]},
                    "next_page_token": "next-daily-page",
                },
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        self.assertEqual("1Day", daily.records[0].timeframe)
        self.assertEqual("split", daily.records[0].adjustment)
        self.assertIsNone(daily.records[0].closed_at_utc)
        self.assertEqual(Feed.SIP, daily.records[0].feed)
        self.assertEqual("split", _query(daily_request)["adjustment"])
        self.assertEqual("next-daily-page", daily.next_page_token)

    def test_bars_reject_duplicate_out_of_request_and_unclosed_rows(self) -> None:
        request = build_stock_bars_request(
            symbols=("AAPL",),
            feed="iex",
            start_utc=START,
            end_utc=END,
        )
        duplicate = {
            "bars": {
                "AAPL": [
                    _bar("2026-07-22T13:23:00Z"),
                    _bar("2026-07-22T13:23:00Z"),
                ]
            },
            "next_page_token": None,
        }
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            bind_stock_bars(
                request=request,
                response=_json_response(request, duplicate),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "out-of-request"):
            bind_stock_bars(
                request=request,
                response=_json_response(
                    request,
                    {
                        "bars": {"MSFT": [_bar("2026-07-22T13:23:00Z")]},
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(
            DynamicMarketDataAdapterError,
            "future|unavailable|exact close",
        ):
            bind_stock_bars(
                request=request,
                response=_json_response(
                    request,
                    {
                        "bars": {"AAPL": [_bar("2026-07-22T13:25:00Z")]},
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_one_minute_bar_requires_receipt_at_or_after_exact_close(self) -> None:
        request = build_stock_bars_request(
            symbols=("AAPL",),
            feed="iex",
            start_utc=START,
            end_utc=END,
        )
        response = _json_response(
            request,
            {
                "bars": {"AAPL": [_bar("2026-07-22T13:24:00Z")]},
                "next_page_token": None,
            },
        )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "exact close"):
            bind_stock_bars(
                request=request,
                response=response,
                received_at_utc=END - timedelta(microseconds=1),
                cutoff_utc=END,
            )
        accepted = bind_stock_bars(
            request=request,
            response=response,
            received_at_utc=END,
            cutoff_utc=END,
        )
        self.assertEqual(END, accepted.records[0].closed_at_utc)

    def test_news_binds_requested_symbols_and_redacts_text_from_repr(self) -> None:
        request = build_news_request(
            symbols=("AAPL",),
            start_utc=START,
            end_utc=END,
        )
        bound = bind_news(
            request=request,
            response=_json_response(
                request,
                {
                    "news": [
                        {
                            "id": 123,
                            "headline": "Apple launches a product",
                            "summary": "A causal summary.",
                            "author": "Reporter",
                            "source": "wire",
                            "created_at": "2026-07-22T13:20:00Z",
                            "updated_at": "2026-07-22T13:21:00Z",
                            "symbols": ["AAPL", "MSFT"],
                            "url": "https://example.test/private-path",
                        }
                    ],
                    "next_page_token": None,
                },
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        article = bound.records[0]
        self.assertEqual(("AAPL",), article.requested_symbols)
        self.assertEqual(("AAPL", "MSFT"), article.provider_symbols)
        self.assertNotIn(article.headline, repr(article))
        self.assertNotIn("private-path", repr(article))
        assert article.url_sha256 is not None
        self.assertRegex(article.url_sha256, r"^[0-9a-f]{64}$")

    def test_news_rejects_duplicate_out_of_request_and_post_cutoff_rows(self) -> None:
        request = build_news_request(
            symbols=("AAPL",),
            start_utc=START,
            end_utc=END,
        )

        def article(article_id: int, **updates: object) -> dict[str, object]:
            value: dict[str, object] = {
                "id": article_id,
                "headline": "Headline",
                "summary": "Summary",
                "author": "Reporter",
                "source": "wire",
                "created_at": "2026-07-22T13:20:00Z",
                "updated_at": "2026-07-22T13:21:00Z",
                "symbols": ["AAPL"],
            }
            value.update(updates)
            return value

        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            bind_news(
                request=request,
                response=_json_response(
                    request,
                    {"news": [article(1), article(1)], "next_page_token": None},
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "requested symbols"):
            bind_news(
                request=request,
                response=_json_response(
                    request,
                    {
                        "news": [article(2, symbols=["MSFT"])],
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "interval"):
            bind_news(
                request=request,
                response=_json_response(
                    request,
                    {
                        "news": [
                            article(
                                3,
                                created_at="2026-07-22T07:59:59Z",
                                updated_at="2026-07-22T08:00:00Z",
                            )
                        ],
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "unavailable"):
            bind_news(
                request=request,
                response=_json_response(
                    request,
                    {
                        "news": [
                            article(4, updated_at="2026-07-22T13:25:01Z")
                        ],
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_corporate_actions_bind_types_symbols_dates_and_lineage(self) -> None:
        request = build_corporate_actions_request(
            symbols=("AAPL",),
            start_date=date(2026, 7, 1),
            end_date=date(2026, 7, 22),
            action_types=("reverse_split",),
        )
        bound = bind_corporate_actions(
            request=request,
            response=_json_response(
                request,
                {
                    "corporate_actions": {
                        "reverse_splits": [
                            {
                                "id": "ca-1",
                                "initiating_symbol": "AAPL",
                                "process_date": "2026-07-20",
                                "ex_date": "2026-07-21",
                                "old_rate": "10",
                                "new_rate": "1",
                            }
                        ]
                    },
                    "next_page_token": None,
                },
            ),
            received_at_utc=END,
            cutoff_utc=END,
        )
        action = bound.records[0]
        self.assertEqual("reverse_split", action.action_type)
        self.assertEqual(("AAPL",), action.requested_symbols)
        self.assertIn(("process_date", date(2026, 7, 20)), action.event_dates)
        self.assertRegex(action.source_record_sha256, r"^[0-9a-f]{64}$")

    def test_corporate_actions_reject_duplicates_and_out_of_request_records(self) -> None:
        request = build_corporate_actions_request(
            symbols=("AAPL",),
            start_date=date(2026, 7, 1),
            end_date=date(2026, 7, 22),
            action_types=("reverse_split",),
        )
        action = {
            "id": "ca-1",
            "initiating_symbol": "AAPL",
            "process_date": "2026-07-20",
        }
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "duplicate"):
            bind_corporate_actions(
                request=request,
                response=_json_response(
                    request,
                    {
                        "corporate_actions": {"reverse_splits": [action, action]},
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "requested symbols"):
            bind_corporate_actions(
                request=request,
                response=_json_response(
                    request,
                    {
                        "corporate_actions": {
                            "reverse_splits": [
                                {**action, "id": "ca-2", "initiating_symbol": "MSFT"}
                            ]
                        },
                        "next_page_token": None,
                    },
                ),
                received_at_utc=END,
                cutoff_utc=END,
            )

    def test_every_binder_rejects_a_response_received_after_cutoff(self) -> None:
        request = build_active_us_equity_assets_request()
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "after cutoff"):
            bind_active_assets(
                request=request,
                response=_json_response(request, []),
                received_at_utc=END + timedelta(microseconds=1),
                cutoff_utc=END,
            )


class DynamicMarketDataTransportTests(unittest.TestCase):
    def _adapter(self, response: _Response):
        opener = _Opener(response)
        with patch("urllib.request.build_opener", return_value=opener) as build_opener:
            adapter = AlpacaDynamicMarketDataRest(
                api_key="test-dynamic-key",
                secret_key="test-dynamic-secret",
            )
        return adapter, opener, build_opener

    def test_default_transport_is_get_only_proxy_free_and_redacted(self) -> None:
        request = build_active_us_equity_assets_request()
        adapter, opener, build_opener = self._adapter(
            _Response([], url=request.url)
        )
        response = adapter.fetch(request)
        outgoing, timeout = opener.requests[0]
        self.assertEqual("GET", outgoing.get_method())
        self.assertIsNone(outgoing.data)
        self.assertEqual(10.0, timeout)
        handlers = build_opener.call_args.args
        self.assertEqual({}, handlers[0].proxies)
        self.assertEqual("_NoRedirect", type(handlers[1]).__name__)
        self.assertNotIn("test-dynamic-key", repr(adapter))
        self.assertNotIn("test-dynamic-secret", repr(adapter))
        self.assertNotIn("test-dynamic-key", repr(response))
        self.assertNotIn("test-dynamic-secret", repr(response))

    def test_response_repr_omits_provider_cursor_query(self) -> None:
        response = DynamicJsonResponse(
            {},
            f"{DATA_ORIGIN}/v1beta1/news?page_token=provider-cursor",
        )
        self.assertNotIn("provider-cursor", repr(response))

    def test_changed_response_url_is_rejected_even_with_injected_transport(self) -> None:
        request = build_active_us_equity_assets_request()
        transport = _InjectedTransport(
            DynamicJsonResponse([], "https://example.invalid/redirected")
        )
        adapter = AlpacaDynamicMarketDataRest(transport=transport)
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "URL changed"):
            adapter.fetch(request)

    def test_malformed_request_id_and_duplicate_json_are_rejected(self) -> None:
        request = build_active_us_equity_assets_request()
        transport = _InjectedTransport(DynamicJsonResponse([], request.url, "bad request id"))
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "Request-ID"):
            AlpacaDynamicMarketDataRest(transport=transport).fetch(request)

        adapter, _, _ = self._adapter(
            _Response(raw=b'{"same":1,"same":2}', url=request.url)
        )
        with self.assertRaisesRegex(DynamicMarketDataAdapterError, "invalid JSON"):
            adapter.fetch(request)


class EntitlementRepresentationTests(unittest.TestCase):
    def _probe(self, feed: str) -> SanitizedEntitlementProbe:
        return SanitizedEntitlementProbe(
            market_data_plan=(
                MarketDataPlan.BASIC
                if feed == "iex"
                else MarketDataPlan.ALGO_TRADER_PLUS
            ),
            real_time_equity_feed=feed,
            websocket_symbol_limit=30 if feed == "iex" else 1000,
            screener_access=EntitlementAccess.UNKNOWN,
            news_access=EntitlementAccess.VERIFIED_AVAILABLE,
            historical_limitations=(
                "LATEST_15_MINUTES_UNAVAILABLE" if feed == "iex" else "NONE",
            ),
            observed_at_utc=END,
            evidence_sha256s=(hashlib.sha256(b"sanitized-evidence").hexdigest(),),
        )

    def test_iex_probe_is_always_ineligible_for_promotion(self) -> None:
        document = self._probe("iex").to_sanitized_dict()
        self.assertEqual("IEX_ONLY", document["scanner_data_status"])
        self.assertEqual("INELIGIBLE_DATA_COVERAGE", document["promotion_eligibility"])
        self.assertEqual("IEX", document["real_time_equity_feed"])

    def test_sip_probe_clears_only_the_data_coverage_gate(self) -> None:
        document = self._probe("sip").to_sanitized_dict()
        self.assertEqual("SIP", document["scanner_data_status"])
        self.assertEqual(
            "DATA_COVERAGE_ELIGIBLE_OTHER_GATES_REQUIRED",
            document["promotion_eligibility"],
        )

    def test_probe_rejects_unbounded_or_secret_shaped_classifications(self) -> None:
        with self.assertRaises(ValueError):
            SanitizedEntitlementProbe(
                market_data_plan="my-secret-plan-value",
                real_time_equity_feed="iex",
                websocket_symbol_limit=30,
                screener_access=EntitlementAccess.UNKNOWN,
                news_access=EntitlementAccess.UNKNOWN,
                historical_limitations=("UNKNOWN",),
                observed_at_utc=END,
            )
        with self.assertRaises(ValueError):
            SanitizedEntitlementProbe(
                market_data_plan=MarketDataPlan.UNKNOWN,
                real_time_equity_feed="iex",
                websocket_symbol_limit=True,
                screener_access=EntitlementAccess.UNKNOWN,
                news_access=EntitlementAccess.UNKNOWN,
                historical_limitations=("UNKNOWN",),
                observed_at_utc=END,
            )


class DynamicMarketDataBoundaryTests(unittest.TestCase):
    def test_module_has_no_broker_execution_storage_or_safety_import(self) -> None:
        path = ROOT / "alpaca_bot" / "dynamic_market_data_adapter.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        roots = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                roots.add(node.module.rsplit(".", 1)[-1])
            elif isinstance(node, ast.Import):
                roots.update(alias.name.rsplit(".", 1)[-1] for alias in node.names)
        self.assertTrue({"broker", "execution", "storage", "safety"}.isdisjoint(roots))

    def test_public_surface_has_no_movers_or_mutation_operation(self) -> None:
        import alpaca_bot.dynamic_market_data_adapter as module

        self.assertFalse(hasattr(module, "build_market_movers_request"))
        self.assertFalse(hasattr(AlpacaDynamicMarketDataRest, "submit_order"))
        self.assertFalse(hasattr(AlpacaDynamicMarketDataRest, "cancel_order"))
        self.assertEqual(
            {
                DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR,
                DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS,
                DynamicEndpoint.STOCK_NEWS,
                DynamicEndpoint.CORPORATE_ACTIONS,
                DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED,
                DynamicEndpoint.STOCK_SNAPSHOTS,
                DynamicEndpoint.STOCK_BARS,
                DynamicEndpoint.STOCK_DAILY_BARS,
            },
            set(DynamicEndpoint),
        )


if __name__ == "__main__":
    unittest.main()
