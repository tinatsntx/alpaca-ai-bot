"""Read-only Alpaca market-data and official-calendar adapters.

The public API exposes only three fixed Alpaca GET resources:

* ``data.alpaca.markets/v2/stocks/{symbol}/bars``
* ``data.alpaca.markets/v2/stocks/{symbol}/quotes`` and ``.../quotes/latest``
* ``paper-api.alpaca.markets/v2/calendar``

Network I/O is injected behind :class:`JsonReadTransport`.  The default
transport is intentionally small, refuses redirects/proxies, parses JSON
numbers as :class:`~decimal.Decimal`, and has no method capable of submitting
or cancelling an order.
"""

from __future__ import annotations

import json
import re
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Awaitable, Callable, Iterable, Mapping, Protocol

from .data import (
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    canonical_sha256,
    require_feed,
    require_utc,
)
from .market_calendar import MarketSession, OfficialSessionCalendar, session_from_eastern
from .strategy import RESEARCH_UNIVERSE


DATA_ORIGIN = "https://data.alpaca.markets"
PAPER_ORIGIN = "https://paper-api.alpaca.markets"
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_PAGE_TOKEN_CHARS = 4096
MAX_PROVIDER_CLOCK_SKEW = timedelta(seconds=5)
UTC = timezone.utc
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429})


class MarketDataAdapterError(RuntimeError):
    """An Alpaca read response could not be safely bound to its request."""


class MarketDataUnavailableError(MarketDataAdapterError):
    """A transient GET transport or deadline failure prevented a safe read."""


class MarketDataBoundExceeded(MarketDataAdapterError):
    """A bounded pagination or deadline limit was reached before completion."""


@dataclass(frozen=True, slots=True)
class ReadRequest:
    """A fully built, fixed-origin GET request without credential material."""

    origin: str
    path_and_query: str
    endpoint: str

    def __post_init__(self) -> None:
        if self.origin not in {DATA_ORIGIN, PAPER_ORIGIN}:
            raise ValueError("unapproved Alpaca read origin")
        if not self.path_and_query.startswith("/") or "#" in self.path_and_query:
            raise ValueError("invalid Alpaca read path")
        if self.endpoint not in {
            "stock_bars",
            "stock_quotes",
            "latest_stock_quote",
            "us_market_calendar",
        }:
            raise ValueError("unapproved Alpaca read endpoint")
        parsed = urllib.parse.urlsplit(self.url)
        if (
            f"{parsed.scheme}://{parsed.netloc}" != self.origin
            or parsed.username
            or parsed.password
        ):
            raise ValueError("Alpaca read request escaped its fixed origin")

    @property
    def url(self) -> str:
        return self.origin + self.path_and_query


@dataclass(frozen=True, slots=True)
class JsonReadResponse:
    payload: object
    final_url: str
    request_id: str | None = None


class JsonReadTransport(Protocol):
    """Injectable, GET-only transport contract used by all adapters here."""

    def get_json(
        self, request: ReadRequest, *, timeout_seconds: float
    ) -> JsonReadResponse: ...


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


class _UrllibJsonReadTransport:
    """The only concrete HTTP transport; construction and calls are explicit."""

    def __init__(self, *, api_key: str, secret_key: str) -> None:
        if not isinstance(api_key, str) or not api_key:
            raise ValueError("Alpaca API key is required")
        if not isinstance(secret_key, str) or not secret_key:
            raise ValueError("Alpaca API secret is required")
        self._api_key = api_key
        self._secret_key = secret_key
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirect(),
            urllib.request.HTTPSHandler(context=ssl.create_default_context()),
        )

    def __repr__(self) -> str:
        return "AlpacaJsonReadTransport(credentials='[REDACTED]')"

    def get_json(
        self, request: ReadRequest, *, timeout_seconds: float
    ) -> JsonReadResponse:
        outgoing = urllib.request.Request(
            request.url,
            method="GET",
            headers={
                "Accept": "application/json",
                "APCA-API-KEY-ID": self._api_key,
                "APCA-API-SECRET-KEY": self._secret_key,
                "User-Agent": "alpaca-adaptive-bot-v4-read-only",
            },
        )
        try:
            with self._opener.open(outgoing, timeout=timeout_seconds) as response:
                final_url = response.geturl()
                raw = response.read(MAX_RESPONSE_BYTES + 1)
                headers = getattr(response, "headers", None)
                request_id = None if headers is None else headers.get("X-Request-ID")
        except urllib.error.HTTPError as exc:
            error_type = (
                MarketDataUnavailableError
                if exc.code in _RETRYABLE_HTTP_STATUSES or 500 <= exc.code <= 599
                else MarketDataAdapterError
            )
            raise error_type(
                f"Alpaca read failed at {request.endpoint} (HTTP {exc.code})"
            ) from None
        except urllib.error.URLError as exc:
            error_type = (
                MarketDataAdapterError
                if isinstance(exc.reason, ssl.SSLCertVerificationError)
                else MarketDataUnavailableError
            )
            raise error_type(
                f"Alpaca read failed at {request.endpoint}"
            ) from None
        except ssl.SSLCertVerificationError:
            raise MarketDataAdapterError(
                f"Alpaca read failed at {request.endpoint}"
            ) from None
        except (TimeoutError, ConnectionError, OSError):
            raise MarketDataUnavailableError(
                f"Alpaca read failed at {request.endpoint}"
            ) from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise MarketDataAdapterError("Alpaca read response exceeded its size bound")
        try:
            payload = json.loads(
                raw.decode("utf-8"), parse_float=Decimal, parse_int=Decimal
            )
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise MarketDataAdapterError("Alpaca read response is invalid JSON") from None
        return JsonReadResponse(payload, final_url, request_id)


@dataclass(frozen=True, slots=True)
class AlpacaEventContext:
    """Lineage attached to canonical live or historical Alpaca events."""

    run_id: str
    session_id: str
    code_version: str
    config_hash: str
    risk_policy_hash: str
    strategy_id: str | None = None
    model_id: str | None = None


@dataclass(frozen=True, slots=True)
class EventBatch:
    """A bounded page walk and whether the provider said it was complete."""

    events: tuple[EventEnvelope, ...]
    pages_read: int
    complete: bool
    next_page_token: str | None
    endpoint: str

    def require_complete(self) -> tuple[EventEnvelope, ...]:
        if not self.complete:
            raise MarketDataBoundExceeded(
                f"{self.endpoint} backfill hit its bound before next_page_token cleared"
            )
        return self.events


def _symbol(value: str) -> str:
    normalized = str(value).strip().upper()
    if normalized not in RESEARCH_UNIVERSE:
        raise MarketDataAdapterError("symbol is outside the V4 research universe")
    return normalized


def _decimal(value: object, name: str, *, nonnegative: bool = False) -> Decimal:
    if isinstance(value, (bool, float)):
        raise MarketDataAdapterError(f"{name} must be an exact decimal")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise MarketDataAdapterError(f"market-data {name} is invalid") from exc
    if not result.is_finite() or (result < 0 if nonnegative else result <= 0):
        raise MarketDataAdapterError(f"market-data {name} is outside its bound")
    return result


def _sdk_decimal(value: object, name: str, *, nonnegative: bool = False) -> Decimal:
    """Normalize alpaca-py's typed numeric fields at the SDK boundary.

    alpaca-py's typed stock stream models expose prices, sizes, and volume as
    ``float`` values even though the rest of this adapter preserves provider
    JSON numbers as :class:`~decimal.Decimal`.  Converting through ``str`` keeps
    the SDK's canonical decimal rendering without relaxing the exact-decimal
    contract used by REST and persisted evidence.
    """

    if isinstance(value, float):
        value = str(value)
    return _decimal(value, name, nonnegative=nonnegative)


def _timestamp(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if not isinstance(value, str) or not value:
        raise MarketDataAdapterError(f"market-data {name} is missing")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise MarketDataAdapterError(f"market-data {name} is invalid") from exc
    return require_utc(parsed, name)


def _bounded_token(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > MAX_PAGE_TOKEN_CHARS:
        raise MarketDataAdapterError("next_page_token is malformed")
    return value


def _rfc3339(value: datetime) -> str:
    return require_utc(value).isoformat().replace("+00:00", "Z")


def _query(values: Mapping[str, object]) -> str:
    return urllib.parse.urlencode(
        {key: str(value) for key, value in values.items() if value is not None}
    )


def build_latest_quote_request(symbol: str, feed: Feed | str) -> ReadRequest:
    selected_symbol = _symbol(symbol)
    selected_feed = require_feed(feed)
    encoded = urllib.parse.quote(selected_symbol, safe="")
    return ReadRequest(
        DATA_ORIGIN,
        f"/v2/stocks/{encoded}/quotes/latest?"
        + _query({"feed": selected_feed.value}),
        "latest_stock_quote",
    )


def build_historical_bars_request(
    symbol: str,
    feed: Feed | str,
    *,
    start_at_utc: datetime,
    end_at_utc: datetime,
    limit: int,
    page_token: str | None = None,
) -> ReadRequest:
    selected_symbol = _symbol(symbol)
    selected_feed = require_feed(feed)
    start = require_utc(start_at_utc, "start_at_utc")
    end = require_utc(end_at_utc, "end_at_utc")
    if end <= start:
        raise ValueError("historical end must follow start")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 10_000:
        raise ValueError("historical limit must be in [1, 10000]")
    token = _bounded_token(page_token)
    encoded = urllib.parse.quote(selected_symbol, safe="")
    return ReadRequest(
        DATA_ORIGIN,
        f"/v2/stocks/{encoded}/bars?"
        + _query(
            {
                "timeframe": "1Min",
                "start": _rfc3339(start),
                "end": _rfc3339(end),
                "limit": limit,
                "feed": selected_feed.value,
                "sort": "asc",
                # Quotes are unadjusted. Raw bars keep both sides of the
                # strategy decision on the same price basis and avoid
                # retroactively applying later corporate actions.
                "adjustment": "raw",
                "page_token": token,
            }
        ),
        "stock_bars",
    )


def build_historical_quotes_request(
    symbol: str,
    feed: Feed | str,
    *,
    start_at_utc: datetime,
    end_at_utc: datetime,
    limit: int,
    page_token: str | None = None,
) -> ReadRequest:
    selected_symbol = _symbol(symbol)
    selected_feed = require_feed(feed)
    start = require_utc(start_at_utc, "start_at_utc")
    end = require_utc(end_at_utc, "end_at_utc")
    if end <= start:
        raise ValueError("historical end must follow start")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 10_000:
        raise ValueError("historical limit must be in [1, 10000]")
    token = _bounded_token(page_token)
    encoded = urllib.parse.quote(selected_symbol, safe="")
    return ReadRequest(
        DATA_ORIGIN,
        f"/v2/stocks/{encoded}/quotes?"
        + _query(
            {
                "start": _rfc3339(start),
                "end": _rfc3339(end),
                "limit": limit,
                "feed": selected_feed.value,
                "sort": "asc",
                "page_token": token,
            }
        ),
        "stock_quotes",
    )


def build_calendar_request(start_date: date, end_date: date) -> ReadRequest:
    if not isinstance(start_date, date) or not isinstance(end_date, date):
        raise TypeError("calendar bounds must be dates")
    if end_date < start_date:
        raise ValueError("calendar end must not precede start")
    return ReadRequest(
        PAPER_ORIGIN,
        "/v2/calendar?"
        + _query(
            {
                "start": start_date.isoformat(),
                "end": end_date.isoformat(),
                "date_type": "TRADING",
            }
        ),
        "us_market_calendar",
    )


class _AlpacaReadBase:
    def __init__(
        self,
        *,
        api_key: str | None,
        secret_key: str | None,
        transport: JsonReadTransport | None,
        timeout_seconds: float,
        clock: Callable[[], datetime] | None,
    ) -> None:
        if isinstance(timeout_seconds, bool) or not 0 < float(timeout_seconds) <= 30:
            raise ValueError("timeout_seconds must be in (0, 30]")
        if transport is None:
            if api_key is None or secret_key is None:
                raise ValueError("credentials are required without an injected transport")
            transport = _UrllibJsonReadTransport(
                api_key=api_key, secret_key=secret_key
            )
        self._transport = transport
        self._timeout = float(timeout_seconds)
        self._clock = clock or (lambda: datetime.now(UTC))

    def _read(
        self,
        request: ReadRequest,
        *,
        deadline_at_utc: datetime | None = None,
        exact_final_url: bool = True,
    ) -> tuple[object, datetime, str | None]:
        timeout = self._timeout
        if deadline_at_utc is not None:
            deadline = require_utc(deadline_at_utc, "deadline_at_utc")
            remaining = (deadline - require_utc(self._clock(), "read start time")).total_seconds()
            if remaining <= 0:
                raise MarketDataUnavailableError(
                    "Alpaca read deadline already expired"
                )
            timeout = min(timeout, remaining)
        response = self._transport.get_json(request, timeout_seconds=timeout)
        parsed_final = urllib.parse.urlsplit(response.final_url)
        if (
            f"{parsed_final.scheme}://{parsed_final.netloc}" != request.origin
            or parsed_final.username
            or parsed_final.password
        ):
            raise MarketDataAdapterError("Alpaca read response origin changed")
        if exact_final_url and response.final_url != request.url:
            raise MarketDataAdapterError("Alpaca read response URL changed")
        if not exact_final_url and parsed_final.path != urllib.parse.urlsplit(request.url).path:
            raise MarketDataAdapterError("Alpaca read response path changed")
        request_id = response.request_id
        if request_id is not None and (
            not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id)
        ):
            raise MarketDataAdapterError("Alpaca X-Request-ID is malformed")
        received = require_utc(self._clock(), "Alpaca response receive time")
        if deadline_at_utc is not None and received > require_utc(deadline_at_utc):
            raise MarketDataUnavailableError(
                "Alpaca read completed after its deadline"
            )
        return response.payload, received, request_id


class AlpacaMarketDataRest(_AlpacaReadBase):
    """Strict single-symbol Alpaca data reads with bounded pagination."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        secret_key: str | None = None,
        transport: JsonReadTransport | None = None,
        timeout_seconds: float = 10.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        super().__init__(
            api_key=api_key,
            secret_key=secret_key,
            transport=transport,
            timeout_seconds=timeout_seconds,
            clock=clock,
        )

    def __repr__(self) -> str:
        return "AlpacaMarketDataRest(origin='https://data.alpaca.markets', credentials='[REDACTED]')"

    @staticmethod
    def _bind_symbol(payload: Mapping[str, object], requested: str, *, strict: bool) -> None:
        bound = payload.get("symbol")
        if bound is None and not strict:
            return
        if not isinstance(bound, str) or bound.strip().upper() != requested:
            raise MarketDataAdapterError("Alpaca response symbol does not match request")

    def _latest_quote(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        strict_symbol: bool,
        deadline_at_utc: datetime | None = None,
    ) -> tuple[MarketQuote, datetime, str | None]:
        selected_feed = require_feed(feed)
        selected_symbol = _symbol(symbol)
        request = build_latest_quote_request(selected_symbol, selected_feed)
        raw, received, request_id = self._read(
            request,
            deadline_at_utc=deadline_at_utc,
            exact_final_url=strict_symbol,
        )
        if not isinstance(raw, dict) or not isinstance(raw.get("quote"), dict):
            raise MarketDataAdapterError("latest-quote response has an invalid schema")
        self._bind_symbol(raw, selected_symbol, strict=strict_symbol)
        quote_payload = raw["quote"]
        assert isinstance(quote_payload, dict)
        event_at = _timestamp(quote_payload.get("t"), "quote timestamp")
        if event_at - received > MAX_PROVIDER_CLOCK_SKEW:
            raise MarketDataAdapterError("quote timestamp is in the future")
        # IEX and the local host can differ by a small amount.  Preserve the
        # provider's exchange timestamp (and therefore the raw event identity),
        # but move causal availability forward so MarketQuote/EventEnvelope
        # never claim that an event was available before it occurred.
        available_at = max(received, event_at)
        values = {
            "symbol": selected_symbol,
            "event_at": event_at,
            "bid": quote_payload.get("bp"),
            "ask": quote_payload.get("ap"),
            "bid_size": quote_payload.get("bs", "0"),
            "ask_size": quote_payload.get("as", "0"),
            "feed": selected_feed.value,
        }
        quote = MarketQuote(
            event_id="quote_" + canonical_sha256(values)[:24],
            symbol=selected_symbol,
            event_at=event_at,
            available_at=available_at,
            bid=_decimal(quote_payload.get("bp"), "bid"),
            ask=_decimal(quote_payload.get("ap"), "ask"),
            bid_size=_decimal(
                quote_payload.get("bs", "0"), "bid_size", nonnegative=True
            ),
            ask_size=_decimal(
                quote_payload.get("as", "0"), "ask_size", nonnegative=True
            ),
            feed=selected_feed,
        )
        return quote, available_at, request_id

    def latest_quote(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        deadline_at_utc: datetime | None = None,
    ) -> MarketQuote:
        # The legacy typed method accepts old fixtures without top-level symbol.
        # Canonical events below require the provider's symbol binding.
        return self._latest_quote(
            symbol,
            feed=feed,
            strict_symbol=False,
            deadline_at_utc=deadline_at_utc,
        )[0]

    def latest_quote_event(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        context: AlpacaEventContext,
        sequence: int | None = None,
        deadline_at_utc: datetime | None = None,
    ) -> EventEnvelope:
        quote, _, request_id = self._latest_quote(
            symbol,
            feed=feed,
            strict_symbol=True,
            deadline_at_utc=deadline_at_utc,
        )
        # _latest_quote has already conservatively normalized bounded local/
        # provider skew.  Use the typed quote's causal availability explicitly
        # so this envelope cannot regress to the earlier raw receive instant.
        available_at = quote.available_at
        payload = {
            "symbol": quote.symbol,
            "event_at": quote.event_at,
            "bid": quote.bid,
            "ask": quote.ask,
            "bid_size": quote.bid_size,
            "ask_size": quote.ask_size,
            "feed": quote.feed.value,
            "source_endpoint": "v2_single_latest_quote",
            "provider_request_id": request_id,
        }
        return EventEnvelope(
            event_id=quote.event_id,
            event_type="quote",
            schema_version="1",
            provider="alpaca_market_data",
            feed=quote.feed,
            exchange_timestamp=quote.event_at,
            provider_received_at=available_at,
            ingested_at=available_at,
            available_at=available_at,
            run_id=context.run_id,
            session_id=context.session_id,
            code_version=context.code_version,
            config_hash=context.config_hash,
            risk_policy_hash=context.risk_policy_hash,
            payload=payload,
            symbol=quote.symbol,
            sequence=sequence,
            deduplication_key=quote.event_id,
            strategy_id=context.strategy_id,
            model_id=context.model_id,
        )

    def historical_bar_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = 1000,
        max_pages: int = 20,
        max_events: int = 20_000,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch:
        return self._historical_batch(
            kind="bar",
            symbol=symbol,
            feed=feed,
            start_at_utc=start_at_utc,
            end_at_utc=end_at_utc,
            context=context,
            page_size=page_size,
            max_pages=max_pages,
            max_events=max_events,
            deadline_at_utc=deadline_at_utc,
        )

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = 1000,
        max_pages: int = 20,
        max_events: int = 20_000,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch:
        return self._historical_batch(
            kind="quote",
            symbol=symbol,
            feed=feed,
            start_at_utc=start_at_utc,
            end_at_utc=end_at_utc,
            context=context,
            page_size=page_size,
            max_pages=max_pages,
            max_events=max_events,
            deadline_at_utc=deadline_at_utc,
        )

    def _historical_batch(
        self,
        *,
        kind: str,
        symbol: str,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int,
        max_pages: int,
        max_events: int,
        deadline_at_utc: datetime | None,
    ) -> EventBatch:
        if kind not in {"bar", "quote"}:
            raise ValueError("unsupported historical event kind")
        selected_symbol = _symbol(symbol)
        selected_feed = require_feed(feed)
        start = require_utc(start_at_utc, "start_at_utc")
        end = require_utc(end_at_utc, "end_at_utc")
        if end <= start:
            raise ValueError("historical end must follow start")
        for name, value, maximum in (
            ("page_size", page_size, 10_000),
            ("max_pages", max_pages, 100),
            ("max_events", max_events, 1_000_000),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be in [1, {maximum}]")
        if kind == "bar":
            # Alpaca's historical ``end`` bound is inclusive while one-minute
            # bar timestamps identify the left edge of their event interval.
            # A request ending inside the current minute can therefore include
            # that still-forming bar.  Bound the request using the pre-read
            # local clock so only intervals already closed can be returned.
            request_started_at = require_utc(
                self._clock(), "historical bar request time"
            )
            current_interval_start = request_started_at.replace(
                second=0, microsecond=0
            )
            latest_closed_instant = current_interval_start - timedelta(
                microseconds=1
            )
            end = min(end, latest_closed_instant)
            if end <= start:
                return EventBatch((), 0, True, None, "stock_bars")
        events: list[EventEnvelope] = []
        page_token: str | None = None
        seen_tokens: set[str] = set()
        seen_event_ids: set[str] = set()
        last_timestamp: datetime | None = None
        pages_read = 0
        while pages_read < max_pages and len(events) < max_events:
            builder = (
                build_historical_bars_request
                if kind == "bar"
                else build_historical_quotes_request
            )
            request = builder(
                selected_symbol,
                selected_feed,
                start_at_utc=start,
                end_at_utc=end,
                limit=min(page_size, max_events - len(events)),
                page_token=page_token,
            )
            raw, received, request_id = self._read(
                request, deadline_at_utc=deadline_at_utc
            )
            collection_key = "bars" if kind == "bar" else "quotes"
            if not isinstance(raw, dict) or collection_key not in raw:
                raise MarketDataAdapterError(
                    f"historical-{collection_key} response has an invalid schema"
                )
            raw_records = raw[collection_key]
            if raw_records is None:
                # Alpaca returns JSON null, rather than an empty array, when a
                # valid bounded interval contains no completed observations.
                records: list[object] = []
            elif isinstance(raw_records, list):
                records = raw_records
            else:
                raise MarketDataAdapterError(
                    f"historical-{collection_key} response has an invalid schema"
                )
            self._bind_symbol(raw, selected_symbol, strict=True)
            for record in records:
                if not isinstance(record, dict):
                    raise MarketDataAdapterError(f"historical {kind} is malformed")
                event, event_timestamp = self._historical_event(
                    kind=kind,
                    symbol=selected_symbol,
                    feed=selected_feed,
                    record=record,
                    received=received,
                    request_id=request_id,
                    context=context,
                    sequence=len(events),
                )
                if not start <= event_timestamp <= end:
                    raise MarketDataAdapterError(
                        f"historical {kind} timestamp is outside the requested interval"
                    )
                # Alpaca quote timestamps have nanosecond precision while
                # Python datetimes retain microseconds. Distinct quotes may
                # therefore collapse to the same datetime. Preserve provider
                # order for equal quote instants; duplicate event IDs remain
                # forbidden. Minute bars must still be strictly increasing.
                out_of_order = (
                    last_timestamp is not None
                    and (
                        event_timestamp < last_timestamp
                        or (kind == "bar" and event_timestamp == last_timestamp)
                    )
                )
                if out_of_order:
                    raise MarketDataAdapterError(
                        f"historical {kind} timestamps are out of order"
                    )
                if event.event_id in seen_event_ids:
                    raise MarketDataAdapterError(f"historical {kind} event is duplicated")
                last_timestamp = event_timestamp
                seen_event_ids.add(event.event_id)
                events.append(event)
                if len(events) >= max_events:
                    break
            pages_read += 1
            next_token = _bounded_token(raw.get("next_page_token"))
            if next_token is None:
                return EventBatch(
                    tuple(events), pages_read, True, None, request.endpoint
                )
            if next_token in seen_tokens or next_token == page_token:
                raise MarketDataAdapterError("pagination token repeated")
            seen_tokens.add(next_token)
            page_token = next_token
        return EventBatch(
            tuple(events), pages_read, False, page_token, request.endpoint
        )

    def _historical_event(
        self,
        *,
        kind: str,
        symbol: str,
        feed: Feed,
        record: Mapping[str, object],
        received: datetime,
        request_id: str | None,
        context: AlpacaEventContext,
        sequence: int,
    ) -> tuple[EventEnvelope, datetime]:
        timestamp = _timestamp(record.get("t"), f"{kind} timestamp")
        if timestamp > received:
            raise MarketDataAdapterError(f"historical {kind} timestamp is in the future")
        if kind == "bar":
            bar_end = timestamp + timedelta(minutes=1)
            if bar_end > received:
                raise MarketDataAdapterError("historical response contains an unclosed bar")
            typed = MarketBar(
                event_id="bar_"
                + canonical_sha256(
                    {"symbol": symbol, "record": record, "feed": feed.value}
                )[:24],
                symbol=symbol,
                start_at=timestamp,
                end_at=bar_end,
                available_at=received,
                open=_decimal(record.get("o"), "open"),
                high=_decimal(record.get("h"), "high"),
                low=_decimal(record.get("l"), "low"),
                close=_decimal(record.get("c"), "close"),
                volume=_decimal(record.get("v", "0"), "volume", nonnegative=True),
                feed=feed,
                sequence=sequence,
            )
            payload = {
                "symbol": symbol,
                "start_at": typed.start_at,
                "end_at": typed.end_at,
                "open": typed.open,
                "high": typed.high,
                "low": typed.low,
                "close": typed.close,
                "volume": typed.volume,
                "feed": feed.value,
                "source_endpoint": "v2_single_historical_bars",
                "provider_request_id": request_id,
            }
            event_id = typed.event_id
        else:
            typed_quote = MarketQuote(
                event_id="quote_"
                + canonical_sha256(
                    {"symbol": symbol, "record": record, "feed": feed.value}
                )[:24],
                symbol=symbol,
                event_at=timestamp,
                available_at=received,
                bid=_decimal(record.get("bp"), "bid"),
                ask=_decimal(record.get("ap"), "ask"),
                bid_size=_decimal(record.get("bs", "0"), "bid_size", nonnegative=True),
                ask_size=_decimal(record.get("as", "0"), "ask_size", nonnegative=True),
                feed=feed,
                sequence=sequence,
            )
            payload = {
                "symbol": symbol,
                "event_at": typed_quote.event_at,
                "bid": typed_quote.bid,
                "ask": typed_quote.ask,
                "bid_size": typed_quote.bid_size,
                "ask_size": typed_quote.ask_size,
                "feed": feed.value,
                "source_endpoint": "v2_single_historical_quotes",
                "provider_request_id": request_id,
            }
            event_id = typed_quote.event_id
        envelope = EventEnvelope(
            event_id=event_id,
            event_type=kind,
            schema_version="1",
            provider="alpaca_market_data",
            feed=feed,
            exchange_timestamp=timestamp,
            provider_received_at=received,
            ingested_at=received,
            available_at=received,
            run_id=context.run_id,
            session_id=context.session_id,
            code_version=context.code_version,
            config_hash=context.config_hash,
            risk_policy_hash=context.risk_policy_hash,
            payload=payload,
            symbol=symbol,
            sequence=sequence,
            deduplication_key=event_id,
            strategy_id=context.strategy_id,
            model_id=context.model_id,
        )
        return envelope, timestamp

    def historical_bars(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        limit: int = 1000,
    ) -> tuple[MarketBar, ...]:
        """Compatibility typed read for one page; canonical APIs are preferred."""

        selected_symbol = _symbol(symbol)
        selected_feed = require_feed(feed)
        request = build_historical_bars_request(
            selected_symbol,
            selected_feed,
            start_at_utc=start_at_utc,
            end_at_utc=end_at_utc,
            limit=limit,
        )
        raw, received, _ = self._read(request)
        if not isinstance(raw, dict) or not isinstance(raw.get("bars"), list):
            raise MarketDataAdapterError("historical-bars response has an invalid schema")
        self._bind_symbol(raw, selected_symbol, strict=True)
        bars: list[MarketBar] = []
        for index, record in enumerate(raw["bars"]):
            if not isinstance(record, dict):
                raise MarketDataAdapterError("historical bar is malformed")
            start = _timestamp(record.get("t"), "bar timestamp")
            end = start + timedelta(minutes=1)
            if end > received:
                raise MarketDataAdapterError("historical response contains an unclosed bar")
            bars.append(
                MarketBar(
                    event_id="bar_"
                    + canonical_sha256(
                        {"symbol": selected_symbol, "record": record, "feed": selected_feed.value}
                    )[:24],
                    symbol=selected_symbol,
                    start_at=start,
                    end_at=end,
                    available_at=received,
                    open=_decimal(record.get("o"), "open"),
                    high=_decimal(record.get("h"), "high"),
                    low=_decimal(record.get("l"), "low"),
                    close=_decimal(record.get("c"), "close"),
                    volume=_decimal(record.get("v", "0"), "volume", nonnegative=True),
                    feed=selected_feed,
                    sequence=index,
                )
            )
        return tuple(bars)


class AlpacaOfficialCalendarRest(_AlpacaReadBase):
    """Bind Alpaca's paper ``/v2/calendar`` response to an immutable calendar."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        secret_key: str | None = None,
        transport: JsonReadTransport | None = None,
        timeout_seconds: float = 10.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        super().__init__(
            api_key=api_key,
            secret_key=secret_key,
            transport=transport,
            timeout_seconds=timeout_seconds,
            clock=clock,
        )

    def __repr__(self) -> str:
        return "AlpacaOfficialCalendarRest(origin='https://paper-api.alpaca.markets', credentials='[REDACTED]')"

    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime | None = None,
    ) -> OfficialSessionCalendar:
        request = build_calendar_request(start_date, end_date)
        raw, received, request_id = self._read(
            request, deadline_at_utc=deadline_at_utc
        )
        if not isinstance(raw, list):
            raise MarketDataAdapterError("calendar response must be a list")
        records: list[tuple[date, time, time]] = []
        seen_dates: set[date] = set()
        for item in raw:
            if not isinstance(item, dict):
                raise MarketDataAdapterError("calendar record is malformed")
            try:
                session_date = date.fromisoformat(str(item["date"]))
                open_time = time.fromisoformat(str(item["open"]))
                close_time = time.fromisoformat(str(item["close"]))
            except (KeyError, TypeError, ValueError):
                raise MarketDataAdapterError("calendar date/open/close is malformed") from None
            if not start_date <= session_date <= end_date:
                raise MarketDataAdapterError("calendar record is outside requested coverage")
            if session_date in seen_dates:
                raise MarketDataAdapterError("calendar contains a duplicate session date")
            if open_time.tzinfo is not None or close_time.tzinfo is not None:
                raise MarketDataAdapterError("calendar times must be Eastern wall time")
            if close_time <= open_time:
                raise MarketDataAdapterError("calendar close must follow open")
            seen_dates.add(session_date)
            records.append((session_date, open_time, close_time))
        version_material = {
            "endpoint": request.endpoint,
            "start": start_date,
            "end": end_date,
            "records": [
                {
                    "date": session_date.isoformat(),
                    "open": open_time.isoformat(),
                    "close": close_time.isoformat(),
                }
                for session_date, open_time, close_time in records
            ],
        }
        version = "alpaca_v2_" + canonical_sha256(version_material)[:20]
        source = "alpaca_paper_v2_calendar"
        sessions: list[MarketSession] = []
        for session_date, open_time, close_time in records:
            sessions.append(
                session_from_eastern(
                    session_date,
                    open_time=open_time,
                    close_time=close_time,
                    calendar_name="XNYS",
                    calendar_version=version,
                    source=source,
                    is_early_close=close_time < time(16, 0),
                )
            )
        coverage: list[date] = []
        cursor = start_date
        while cursor <= end_date:
            coverage.append(cursor)
            cursor += timedelta(days=1)
        return OfficialSessionCalendar(
            sessions,
            covered_dates=coverage,
            calendar_name="XNYS",
            calendar_version=version,
            source=source,
        )


class AlpacaStockStream:
    """Optional SDK stream adapter for typed bars/quotes.

    The bounded REST source in :mod:`alpaca_bot.live_shadow` is the supported
    V4 shadow composition.  This class remains a deliberately explicit SDK
    hook: ``run`` blocks until ``stop`` and therefore must be supervised by a
    caller-owned deadline.  It is not used by ordinary tests or by backfills.
    """

    def __init__(
        self,
        *,
        api_key: str,
        secret_key: str,
        feed: Feed | str,
        symbols: Iterable[str],
        on_bar: Callable[[MarketBar], Awaitable[None]],
        on_quote: Callable[[MarketQuote], Awaitable[None]] | None = None,
        subscribe_bars: bool = True,
        subscribe_quotes: bool = True,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not api_key or not secret_key:
            raise ValueError("stream credentials are required")
        selected = tuple(dict.fromkeys(_symbol(value) for value in symbols))
        if not selected or len(selected) > len(RESEARCH_UNIVERSE):
            raise ValueError("stream symbols must be a bounded V4 universe")
        if not isinstance(subscribe_bars, bool) or not isinstance(
            subscribe_quotes, bool
        ):
            raise TypeError("stream subscription switches must be booleans")
        if not subscribe_bars and not subscribe_quotes:
            raise ValueError("stream must subscribe to bars, quotes, or both")
        if subscribe_quotes and on_quote is None:
            raise ValueError("quote callback is required when quotes are subscribed")
        self._api_key = api_key
        self._secret_key = secret_key
        self.feed = require_feed(feed)
        self.symbols = selected
        self._on_bar = on_bar
        self._on_quote = on_quote
        self._subscribe_bars = subscribe_bars
        self._subscribe_quotes = subscribe_quotes
        self._clock = clock or (lambda: datetime.now(UTC))
        self._stream = None
        self._lifecycle_lock = threading.RLock()
        self._stop_requested = threading.Event()
        self._stop_dispatched = threading.Event()
        self._run_started = threading.Event()
        self._run_finished = threading.Event()
        self._stop_relay: threading.Thread | None = None

    def __repr__(self) -> str:
        return f"AlpacaStockStream(feed={self.feed.value!r}, symbols={self.symbols!r}, credentials='[REDACTED]')"

    async def _bar(self, value: object) -> None:
        start = _timestamp(getattr(value, "timestamp", None), "stream bar timestamp")
        available = require_utc(self._clock(), "stream receive time")
        symbol = _symbol(getattr(value, "symbol", ""))
        if start + timedelta(minutes=1) > available:
            return
        bar = MarketBar(
            event_id="bar_"
            + canonical_sha256(
                {"symbol": symbol, "start": start, "feed": self.feed.value}
            )[:24],
            symbol=symbol,
            start_at=start,
            end_at=start + timedelta(minutes=1),
            available_at=available,
            open=_sdk_decimal(getattr(value, "open", None), "open"),
            high=_sdk_decimal(getattr(value, "high", None), "high"),
            low=_sdk_decimal(getattr(value, "low", None), "low"),
            close=_sdk_decimal(getattr(value, "close", None), "close"),
            volume=_sdk_decimal(
                getattr(value, "volume", "0"), "volume", nonnegative=True
            ),
            feed=self.feed,
        )
        await self._on_bar(bar)

    async def _quote(self, value: object) -> None:
        event_at = _timestamp(getattr(value, "timestamp", None), "stream quote timestamp")
        available = require_utc(self._clock(), "stream receive time")
        symbol = _symbol(getattr(value, "symbol", ""))
        bid = _sdk_decimal(getattr(value, "bid_price", None), "bid")
        ask = _sdk_decimal(getattr(value, "ask_price", None), "ask")
        bid_size = _sdk_decimal(
            getattr(value, "bid_size", "0"), "bid_size", nonnegative=True
        )
        ask_size = _sdk_decimal(
            getattr(value, "ask_size", "0"), "ask_size", nonnegative=True
        )
        quote = MarketQuote(
            event_id="quote_"
            + canonical_sha256(
                {
                    "symbol": symbol,
                    "event_at": event_at,
                    "bid": bid,
                    "ask": ask,
                    "bid_size": bid_size,
                    "ask_size": ask_size,
                    "feed": self.feed.value,
                }
            )[:24],
            symbol=symbol,
            event_at=event_at,
            available_at=available,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            feed=self.feed,
        )
        callback = self._on_quote
        if callback is None:
            raise MarketDataAdapterError("quote arrived without a quote subscription")
        await callback(quote)

    def run(self) -> None:
        from alpaca.data.enums import DataFeed
        from alpaca.data.live import StockDataStream

        with self._lifecycle_lock:
            if self._run_started.is_set():
                raise MarketDataAdapterError(
                    "stock stream adapter is single-use"
                )
            if self._run_finished.is_set() or self._stop_requested.is_set():
                self._run_finished.set()
                return
            self._run_started.set()
        try:
            stream = StockDataStream(
                self._api_key,
                self._secret_key,
                raw_data=False,
                feed=DataFeed(self.feed.value),
            )
            with self._lifecycle_lock:
                self._stream = stream
                if self._stop_requested.is_set():
                    return
            if self._subscribe_bars:
                stream.subscribe_bars(self._bar, *self.symbols)
            if self._subscribe_quotes:
                stream.subscribe_quotes(self._quote, *self.symbols)
            stream.run()
        finally:
            self._run_finished.set()

    def _ensure_stop_relay_locked(self) -> None:
        relay = self._stop_relay
        if relay is not None:
            return

        def relay_stop() -> None:
            while not self._run_finished.is_set():
                with self._lifecycle_lock:
                    stream = self._stream
                    owner_loop = (
                        None if stream is None else getattr(stream, "_loop", None)
                    )
                loop_is_running = (
                    None
                    if owner_loop is None
                    else getattr(owner_loop, "is_running", None)
                )
                if (
                    stream is not None
                    and callable(loop_is_running)
                    and bool(loop_is_running())
                ):
                    try:
                        stream.stop()
                    except Exception:
                        return
                    self._stop_dispatched.set()
                    return
                self._run_finished.wait(0.005)

        relay = threading.Thread(
            target=relay_stop,
            name="alpaca-stock-stream-stop-relay",
            daemon=True,
        )
        self._stop_relay = relay
        relay.start()

    def stop(self) -> None:
        """Latch stop even before the SDK stream/owner loop is assigned."""

        self._stop_requested.set()
        with self._lifecycle_lock:
            if not self._run_started.is_set():
                self._run_finished.set()
                return
            if self._run_finished.is_set():
                return
            self._ensure_stop_relay_locked()

    def join(self, timeout_seconds: float) -> None:
        """Wait at most ``timeout_seconds`` for the blocking SDK run to finish."""

        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0 <= timeout_seconds <= 60
        ):
            raise ValueError("stream join timeout must be in [0, 60] seconds")
        self._run_finished.wait(float(timeout_seconds))

    def is_alive(self) -> bool:
        return self._run_started.is_set() and not self._run_finished.is_set()
