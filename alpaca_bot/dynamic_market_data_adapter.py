"""Fixed-origin, GET-only Alpaca inputs for the V10 dynamic watchlist.

This module is deliberately separate from the sealed ETF market-data adapter.
It can read only a small allowlist of Alpaca data and paper-account resources;
it has no broker, execution, storage, intent, or position dependency.  Request
objects contain no credential material and retain the exact feed label used for
market-data observations.

The Alpaca most-actives resource is represented only as a non-authoritative
candidate seed.  It is not a premarket gap calculation or ranking authority.
"""

from __future__ import annotations

import hashlib
import json
import re
import ssl
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import Iterable, Mapping, Protocol, cast

from .data import Feed, canonical_sha256, require_feed, require_utc
from .domain import require_symbol
from .market_calendar import (
    MarketSession,
    OfficialSessionCalendar,
    session_from_eastern,
)


DATA_ORIGIN = "https://data.alpaca.markets"
PAPER_ORIGIN = "https://paper-api.alpaca.markets"
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_PAGE_TOKEN_CHARS = 4096
MAX_DYNAMIC_SYMBOLS = 100
MAX_NEWS_SYMBOLS = 50
MAX_NEWS_WINDOW = timedelta(days=31)
MAX_MARKET_DATA_WINDOW = timedelta(days=366)
MAX_CORPORATE_ACTION_WINDOW_DAYS = 366
MAX_CALENDAR_WINDOW_DAYS = 62
MAX_ACTIVE_ASSET_RECORDS = 20_000
MAX_PROVIDER_CLOCK_SKEW = timedelta(seconds=5)

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_REASON_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,95}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class DynamicMarketDataAdapterError(RuntimeError):
    """A dynamic-watchlist read could not be constructed or verified."""


class DynamicMarketDataBoundExceeded(DynamicMarketDataAdapterError):
    """A request or response exceeded an explicit read-only bound."""


class DynamicEndpoint(str, Enum):
    OFFICIAL_US_EQUITY_CALENDAR = "official_us_equity_calendar"
    ACTIVE_US_EQUITY_ASSETS = "active_us_equity_assets"
    STOCK_NEWS = "stock_news"
    CORPORATE_ACTIONS = "corporate_actions"
    MOST_ACTIVES_CANDIDATE_SEED = "most_actives_candidate_seed"
    STOCK_SNAPSHOTS = "stock_snapshots"
    STOCK_BARS = "stock_bars"
    STOCK_DAILY_BARS = "stock_daily_bars"


class ReadAuthority(str, Enum):
    OFFICIAL_SESSION_INPUT = "OFFICIAL_SESSION_INPUT"
    ELIGIBLE_UNIVERSE_INPUT = "ELIGIBLE_UNIVERSE_INPUT"
    CATALYST_INPUT = "CATALYST_INPUT"
    CORPORATE_ACTION_INPUT_DELAY_POSSIBLE = (
        "CORPORATE_ACTION_INPUT_DELAY_POSSIBLE"
    )
    CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE = (
        "CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE"
    )
    MARKET_DATA_INPUT = "MARKET_DATA_INPUT"


class MarketDataPlan(str, Enum):
    BASIC = "BASIC"
    ALGO_TRADER_PLUS = "ALGO_TRADER_PLUS"
    OTHER_APPROVED = "OTHER_APPROVED"
    UNKNOWN = "UNKNOWN"


class EntitlementAccess(str, Enum):
    VERIFIED_AVAILABLE = "VERIFIED_AVAILABLE"
    VERIFIED_UNAVAILABLE = "VERIFIED_UNAVAILABLE"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True, slots=True)
class _EndpointRule:
    origin: str
    path: str
    authority: ReadAuthority
    allowed_query_keys: frozenset[str]
    required_query_keys: frozenset[str]
    symbols_required: bool
    feed_required: bool


_ENDPOINT_RULES = {
    DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR: _EndpointRule(
        origin=PAPER_ORIGIN,
        path="/v2/calendar",
        authority=ReadAuthority.OFFICIAL_SESSION_INPUT,
        allowed_query_keys=frozenset({"start", "end", "date_type"}),
        required_query_keys=frozenset({"start", "end", "date_type"}),
        symbols_required=False,
        feed_required=False,
    ),
    DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS: _EndpointRule(
        origin=PAPER_ORIGIN,
        path="/v2/assets",
        authority=ReadAuthority.ELIGIBLE_UNIVERSE_INPUT,
        allowed_query_keys=frozenset({"status", "asset_class"}),
        required_query_keys=frozenset({"status", "asset_class"}),
        symbols_required=False,
        feed_required=False,
    ),
    DynamicEndpoint.STOCK_NEWS: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v1beta1/news",
        authority=ReadAuthority.CATALYST_INPUT,
        allowed_query_keys=frozenset(
            {
                "symbols",
                "start",
                "end",
                "sort",
                "limit",
                "include_content",
                "exclude_contentless",
                "page_token",
            }
        ),
        required_query_keys=frozenset(
            {
                "symbols",
                "start",
                "end",
                "sort",
                "limit",
                "include_content",
                "exclude_contentless",
            }
        ),
        symbols_required=True,
        feed_required=False,
    ),
    DynamicEndpoint.CORPORATE_ACTIONS: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v1/corporate-actions",
        authority=ReadAuthority.CORPORATE_ACTION_INPUT_DELAY_POSSIBLE,
        allowed_query_keys=frozenset(
            {
                "symbols",
                "types",
                "region",
                "start",
                "end",
                "limit",
                "sort",
                "page_token",
            }
        ),
        required_query_keys=frozenset(
            {"symbols", "types", "region", "start", "end", "limit", "sort"}
        ),
        symbols_required=True,
        feed_required=False,
    ),
    DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v1beta1/screener/stocks/most-actives",
        authority=ReadAuthority.CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE,
        allowed_query_keys=frozenset({"by", "top"}),
        required_query_keys=frozenset({"by", "top"}),
        symbols_required=False,
        feed_required=True,
    ),
    DynamicEndpoint.STOCK_SNAPSHOTS: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v2/stocks/snapshots",
        authority=ReadAuthority.MARKET_DATA_INPUT,
        allowed_query_keys=frozenset({"symbols", "feed"}),
        required_query_keys=frozenset({"symbols", "feed"}),
        symbols_required=True,
        feed_required=True,
    ),
    DynamicEndpoint.STOCK_BARS: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v2/stocks/bars",
        authority=ReadAuthority.MARKET_DATA_INPUT,
        allowed_query_keys=frozenset(
            {
                "symbols",
                "timeframe",
                "start",
                "end",
                "limit",
                "adjustment",
                "feed",
                "sort",
                "page_token",
            }
        ),
        required_query_keys=frozenset(
            {
                "symbols",
                "timeframe",
                "start",
                "end",
                "limit",
                "adjustment",
                "feed",
                "sort",
            }
        ),
        symbols_required=True,
        feed_required=True,
    ),
    DynamicEndpoint.STOCK_DAILY_BARS: _EndpointRule(
        origin=DATA_ORIGIN,
        path="/v2/stocks/bars",
        authority=ReadAuthority.MARKET_DATA_INPUT,
        allowed_query_keys=frozenset(
            {
                "symbols",
                "timeframe",
                "start",
                "end",
                "limit",
                "adjustment",
                "feed",
                "sort",
                "page_token",
            }
        ),
        required_query_keys=frozenset(
            {
                "symbols",
                "timeframe",
                "start",
                "end",
                "limit",
                "adjustment",
                "feed",
                "sort",
            }
        ),
        symbols_required=True,
        feed_required=True,
    ),
}


@dataclass(frozen=True, slots=True, repr=False)
class DynamicReadRequest:
    """A credential-free request bound to one exact Alpaca GET resource."""

    endpoint: DynamicEndpoint | str
    origin: str
    path_and_query: str
    authority: ReadAuthority | str
    symbols: tuple[str, ...] = ()
    feed: Feed | str | None = None

    def __post_init__(self) -> None:
        try:
            endpoint = DynamicEndpoint(self.endpoint)
            authority = ReadAuthority(self.authority)
        except ValueError as exc:
            raise ValueError("unapproved dynamic Alpaca read classification") from exc
        rule = _ENDPOINT_RULES[endpoint]
        if self.origin != rule.origin or authority is not rule.authority:
            raise ValueError("dynamic Alpaca request escaped its endpoint policy")
        parsed_relative = urllib.parse.urlsplit(self.path_and_query)
        if (
            not self.path_and_query.startswith("/")
            or parsed_relative.scheme
            or parsed_relative.netloc
            or parsed_relative.fragment
            or parsed_relative.path != rule.path
        ):
            raise ValueError("invalid dynamic Alpaca read path")
        parsed_full = urllib.parse.urlsplit(self.url)
        if (
            f"{parsed_full.scheme}://{parsed_full.netloc}" != rule.origin
            or parsed_full.username
            or parsed_full.password
        ):
            raise ValueError("dynamic Alpaca request escaped its fixed origin")

        try:
            pairs = urllib.parse.parse_qsl(
                parsed_relative.query,
                keep_blank_values=True,
                strict_parsing=True,
            )
        except ValueError as exc:
            raise ValueError("invalid dynamic Alpaca query") from exc
        keys = [key for key, _ in pairs]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate dynamic Alpaca query key")
        query = dict(pairs)
        if not rule.required_query_keys.issubset(query):
            raise ValueError("dynamic Alpaca query is missing a required key")
        if not set(query).issubset(rule.allowed_query_keys):
            raise ValueError("dynamic Alpaca query contains an unapproved key")

        symbols = _validated_symbols(
            self.symbols,
            maximum=(MAX_NEWS_SYMBOLS if endpoint is DynamicEndpoint.STOCK_NEWS else MAX_DYNAMIC_SYMBOLS),
            allow_empty=not rule.symbols_required,
        )
        if rule.symbols_required and query.get("symbols") != ",".join(symbols):
            raise ValueError("dynamic Alpaca symbol lineage does not match its query")
        if not rule.symbols_required and symbols:
            raise ValueError("this dynamic Alpaca endpoint does not accept symbols")

        feed = None if self.feed is None else require_feed(self.feed)
        if rule.feed_required and feed is None:
            raise ValueError("dynamic Alpaca request requires an explicit feed label")
        if not rule.feed_required and feed is not None:
            raise ValueError("this dynamic Alpaca endpoint has no equity feed label")
        if endpoint in {
            DynamicEndpoint.STOCK_SNAPSHOTS,
            DynamicEndpoint.STOCK_BARS,
            DynamicEndpoint.STOCK_DAILY_BARS,
        }:
            if feed is None:
                raise ValueError("dynamic Alpaca market-data request lost its feed")
            if query.get("feed") != feed.value:
                raise ValueError("dynamic Alpaca feed lineage does not match its query")
        if endpoint is DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED and feed is not Feed.SIP:
            raise ValueError("Alpaca most-actives must retain its documented SIP label")

        _validate_fixed_query_values(endpoint, query)
        object.__setattr__(self, "endpoint", endpoint)
        object.__setattr__(self, "authority", authority)
        object.__setattr__(self, "symbols", symbols)
        object.__setattr__(self, "feed", feed)

    @property
    def method(self) -> str:
        return "GET"

    @property
    def url(self) -> str:
        return self.origin + self.path_and_query

    @property
    def request_sha256(self) -> str:
        authority = cast(ReadAuthority, self.authority)
        material = f"GET\n{self.url}\n{authority.value}\n"
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def to_sanitized_dict(self) -> dict[str, object]:
        endpoint = cast(DynamicEndpoint, self.endpoint)
        authority = cast(ReadAuthority, self.authority)
        feed = cast(Feed | None, self.feed)
        return {
            "method": "GET",
            "origin": self.origin,
            "path": urllib.parse.urlsplit(self.path_and_query).path,
            "endpoint": endpoint.value,
            "authority": authority.value,
            "symbols": list(self.symbols),
            "feed": None if feed is None else feed.value,
            "request_sha256": self.request_sha256,
        }

    def __repr__(self) -> str:
        return f"DynamicReadRequest({self.to_sanitized_dict()!r})"


@dataclass(frozen=True, slots=True, repr=False)
class DynamicJsonResponse:
    payload: object
    final_url: str
    request_id: str | None = None
    payload_sha256: str | None = None

    def __post_init__(self) -> None:
        digest = self.payload_sha256
        if digest is None:
            digest = canonical_sha256(self.payload)
        if not isinstance(digest, str) or not _SHA256_RE.fullmatch(digest):
            raise ValueError("payload_sha256 must be lowercase SHA-256")
        object.__setattr__(self, "payload_sha256", digest)

    def __repr__(self) -> str:
        parsed = urllib.parse.urlsplit(self.final_url)
        sanitized_url = urllib.parse.urlunsplit(
            (parsed.scheme, parsed.netloc, parsed.path, "", "")
        )
        return (
            "DynamicJsonResponse("
            f"payload_type={type(self.payload).__name__!r}, "
            f"final_url={sanitized_url!r}, request_id={self.request_id!r}, "
            f"payload_sha256={self.payload_sha256!r})"
        )


class DynamicJsonGetTransport(Protocol):
    """The injectable transport surface has only one GET operation."""

    def get_json(
        self, request: DynamicReadRequest, *, timeout_seconds: float
    ) -> DynamicJsonResponse: ...


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


class _UrllibDynamicJsonGetTransport:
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
        return "AlpacaDynamicJsonGetTransport(credentials='[REDACTED]')"

    def get_json(
        self, request: DynamicReadRequest, *, timeout_seconds: float
    ) -> DynamicJsonResponse:
        endpoint = cast(DynamicEndpoint, request.endpoint)
        outgoing = urllib.request.Request(
            request.url,
            method="GET",
            headers={
                "Accept": "application/json",
                "APCA-API-KEY-ID": self._api_key,
                "APCA-API-SECRET-KEY": self._secret_key,
                "User-Agent": "alpaca-adaptive-bot-v10-dynamic-read-only",
            },
        )
        try:
            with self._opener.open(outgoing, timeout=timeout_seconds) as response:
                final_url = response.geturl()
                raw = response.read(MAX_RESPONSE_BYTES + 1)
                headers = getattr(response, "headers", None)
                request_id = None if headers is None else headers.get("X-Request-ID")
        except urllib.error.HTTPError as exc:
            raise DynamicMarketDataAdapterError(
                f"Alpaca dynamic read failed at {endpoint.value} (HTTP {exc.code})"
            ) from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise DynamicMarketDataAdapterError(
                f"Alpaca dynamic read failed at {endpoint.value}"
            ) from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise DynamicMarketDataBoundExceeded(
                "Alpaca dynamic read response exceeded its size bound"
            )
        try:
            payload = json.loads(
                raw.decode("utf-8"),
                parse_float=Decimal,
                parse_int=Decimal,
                parse_constant=_reject_json_constant,
                object_pairs_hook=_unique_json_object,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            raise DynamicMarketDataAdapterError(
                "Alpaca dynamic read response is invalid JSON"
            ) from None
        return DynamicJsonResponse(
            payload,
            final_url,
            request_id,
            hashlib.sha256(raw).hexdigest(),
        )


class AlpacaDynamicMarketDataRest:
    """Explicit, bounded GET adapter for premarket research inputs."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        secret_key: str | None = None,
        transport: DynamicJsonGetTransport | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0 < float(timeout_seconds) <= 30
        ):
            raise ValueError("timeout_seconds must be in (0, 30]")
        if transport is None:
            if api_key is None or secret_key is None:
                raise ValueError("credentials are required without an injected transport")
            transport = _UrllibDynamicJsonGetTransport(
                api_key=api_key,
                secret_key=secret_key,
            )
        self._transport = transport
        self._timeout_seconds = float(timeout_seconds)

    def __repr__(self) -> str:
        return "AlpacaDynamicMarketDataRest(credentials='[REDACTED]', methods='GET_ONLY')"

    def fetch(self, request: DynamicReadRequest) -> DynamicJsonResponse:
        if not isinstance(request, DynamicReadRequest):
            raise TypeError("request must be a DynamicReadRequest")
        response = self._transport.get_json(
            request,
            timeout_seconds=self._timeout_seconds,
        )
        if not isinstance(response, DynamicJsonResponse):
            raise DynamicMarketDataAdapterError("dynamic transport returned an invalid response")
        if response.final_url != request.url:
            raise DynamicMarketDataAdapterError("Alpaca dynamic read response URL changed")
        if response.request_id is not None and (
            not isinstance(response.request_id, str)
            or not _REQUEST_ID_RE.fullmatch(response.request_id)
        ):
            raise DynamicMarketDataAdapterError("Alpaca X-Request-ID is malformed")
        return response


@dataclass(frozen=True, slots=True, repr=False)
class SanitizedEntitlementProbe:
    """Credential-free, bounded evidence about the observed Alpaca data plan."""

    market_data_plan: MarketDataPlan | str
    real_time_equity_feed: Feed | str
    websocket_symbol_limit: int | None
    screener_access: EntitlementAccess | str
    news_access: EntitlementAccess | str
    historical_limitations: tuple[str, ...]
    observed_at_utc: datetime
    evidence_sha256s: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        try:
            plan = MarketDataPlan(self.market_data_plan)
            screener = EntitlementAccess(self.screener_access)
            news = EntitlementAccess(self.news_access)
        except ValueError as exc:
            raise ValueError("entitlement probe contains an unapproved classification") from exc
        feed = require_feed(self.real_time_equity_feed)
        limit = self.websocket_symbol_limit
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 100_000
        ):
            raise ValueError("websocket_symbol_limit must be a bounded positive integer or null")
        limitations = tuple(self.historical_limitations)
        if not limitations or any(
            not isinstance(item, str) or not _REASON_CODE_RE.fullmatch(item)
            for item in limitations
        ):
            raise ValueError("historical_limitations must contain bounded reason codes")
        if len(limitations) != len(set(limitations)):
            raise ValueError("historical limitation reason codes must be unique")
        if "NONE" in limitations and len(limitations) != 1:
            raise ValueError("NONE cannot be combined with historical limitations")
        evidence = tuple(self.evidence_sha256s)
        if len(evidence) != len(set(evidence)) or any(
            not isinstance(item, str) or not _SHA256_RE.fullmatch(item)
            for item in evidence
        ):
            raise ValueError("evidence_sha256s must be unique lowercase SHA-256 values")
        object.__setattr__(self, "market_data_plan", plan)
        object.__setattr__(self, "real_time_equity_feed", feed)
        object.__setattr__(self, "screener_access", screener)
        object.__setattr__(self, "news_access", news)
        object.__setattr__(self, "historical_limitations", limitations)
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "observed_at_utc"),
        )
        object.__setattr__(self, "evidence_sha256s", evidence)

    @property
    def scanner_data_status(self) -> str:
        return "IEX_ONLY" if self.real_time_equity_feed is Feed.IEX else "SIP"

    @property
    def promotion_eligibility(self) -> str:
        if self.real_time_equity_feed is Feed.IEX:
            return "INELIGIBLE_DATA_COVERAGE"
        return "DATA_COVERAGE_ELIGIBLE_OTHER_GATES_REQUIRED"

    def to_sanitized_dict(self) -> dict[str, object]:
        plan = cast(MarketDataPlan, self.market_data_plan)
        feed = cast(Feed, self.real_time_equity_feed)
        screener = cast(EntitlementAccess, self.screener_access)
        news = cast(EntitlementAccess, self.news_access)
        return {
            "probe_schema": "ALPACA_DATA_ENTITLEMENT_PROBE_V1",
            "market_data_plan": plan.value,
            "real_time_equity_feed": feed.value.upper(),
            "websocket_symbol_limit": self.websocket_symbol_limit,
            "screener_access": screener.value,
            "news_access": news.value,
            "historical_limitations": list(self.historical_limitations),
            "observed_at_utc": self.observed_at_utc.isoformat().replace("+00:00", "Z"),
            "evidence_sha256s": list(self.evidence_sha256s),
            "scanner_data_status": self.scanner_data_status,
            "promotion_eligibility": self.promotion_eligibility,
        }

    def __repr__(self) -> str:
        return f"SanitizedEntitlementProbe({self.to_sanitized_dict()!r})"


@dataclass(frozen=True, slots=True)
class MostActivesCandidateSeed:
    """Symbols only; never an authoritative gap or watchlist ranking."""

    symbols: tuple[str, ...]
    observed_at_utc: datetime
    source_request_sha256: str
    feed: Feed = Feed.SIP
    authority: ReadAuthority = ReadAuthority.CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE

    def __post_init__(self) -> None:
        symbols = _validated_symbols(self.symbols, maximum=100, allow_empty=True)
        if self.feed is not Feed.SIP:
            raise ValueError("most-actives candidate seed must retain its SIP label")
        if self.authority is not ReadAuthority.CANDIDATE_SEED_ONLY_NON_AUTHORITATIVE:
            raise ValueError("most-actives cannot be promoted to ranking authority")
        if not isinstance(self.source_request_sha256, str) or not _SHA256_RE.fullmatch(
            self.source_request_sha256
        ):
            raise ValueError("source_request_sha256 must be lowercase SHA-256")
        object.__setattr__(self, "symbols", symbols)
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "observed_at_utc"),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "symbols": list(self.symbols),
            "observed_at_utc": self.observed_at_utc.isoformat().replace("+00:00", "Z"),
            "source_request_sha256": self.source_request_sha256,
            "feed": self.feed.value,
            "authority": self.authority.value,
        }


@dataclass(frozen=True, slots=True)
class ProviderReadEvidence:
    """Sanitized provenance shared by records from one provider response."""

    endpoint: DynamicEndpoint
    received_at_utc: datetime
    available_at_utc: datetime
    request_sha256: str
    payload_sha256: str
    provider_request_id: str | None = None

    def __post_init__(self) -> None:
        received = require_utc(self.received_at_utc, "received_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if available < received:
            raise ValueError("provider evidence cannot be available before receipt")
        for name in ("request_sha256", "payload_sha256"):
            value = getattr(self, name)
            if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
                raise ValueError(f"{name} must be lowercase SHA-256")
        request_id = self.provider_request_id
        if request_id is not None and (
            not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id)
        ):
            raise ValueError("provider_request_id is malformed")
        object.__setattr__(self, "received_at_utc", received)
        object.__setattr__(self, "available_at_utc", available)

    def to_dict(self) -> dict[str, object]:
        return {
            "endpoint": self.endpoint.value,
            "received_at_utc": _utc_query_text(self.received_at_utc),
            "available_at_utc": _utc_query_text(self.available_at_utc),
            "request_sha256": self.request_sha256,
            "payload_sha256": self.payload_sha256,
            "provider_request_id": self.provider_request_id,
        }


@dataclass(frozen=True, slots=True)
class BoundCalendarSession:
    session: MarketSession
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundOfficialCalendar:
    calendar: OfficialSessionCalendar
    sessions: tuple[BoundCalendarSession, ...]
    evidence: ProviderReadEvidence
    requested_start_date: date
    requested_end_date: date

    @property
    def calendar_sha256(self) -> str:
        return self.calendar.checksum


@dataclass(frozen=True, slots=True)
class BoundActiveAsset:
    symbol: str
    asset_id: str
    asset_class: str
    exchange: str
    name: str
    status: str
    tradable: bool
    fractionable: bool
    attributes: tuple[str, ...]
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundAssetBatch:
    records: tuple[BoundActiveAsset, ...]
    evidence: ProviderReadEvidence


@dataclass(frozen=True, slots=True)
class BoundStockTrade:
    symbol: str
    event_at_utc: datetime
    price: Decimal
    size: Decimal
    exchange: str | None
    conditions: tuple[str, ...]
    tape: str | None
    feed: Feed
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundStockQuote:
    symbol: str
    event_at_utc: datetime
    bid_price: Decimal
    ask_price: Decimal
    bid_size: Decimal
    ask_size: Decimal
    bid_exchange: str | None
    ask_exchange: str | None
    conditions: tuple[str, ...]
    tape: str | None
    feed: Feed
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundStockBar:
    symbol: str
    timeframe: str
    adjustment: str | None
    event_at_utc: datetime
    closed_at_utc: datetime | None
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    volume: Decimal
    trade_count: int | None
    volume_weighted_price: Decimal | None
    feed: Feed
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundStockSnapshot:
    symbol: str
    feed: Feed
    latest_trade: BoundStockTrade | None
    latest_quote: BoundStockQuote | None
    minute_bar: BoundStockBar | None
    daily_bar: BoundStockBar | None
    previous_daily_bar: BoundStockBar | None
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundSnapshotBatch:
    records: tuple[BoundStockSnapshot, ...]
    evidence: ProviderReadEvidence


@dataclass(frozen=True, slots=True)
class BoundBarPage:
    records: tuple[BoundStockBar, ...]
    next_page_token: str | None
    evidence: ProviderReadEvidence

    @property
    def complete(self) -> bool:
        return self.next_page_token is None


@dataclass(frozen=True, slots=True, repr=False)
class BoundNewsArticle:
    article_id: str
    headline: str
    summary: str
    author: str
    source: str
    created_at_utc: datetime
    updated_at_utc: datetime
    provider_symbols: tuple[str, ...]
    requested_symbols: tuple[str, ...]
    headline_sha256: str
    summary_sha256: str
    url_sha256: str | None
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)

    def __repr__(self) -> str:
        return (
            "BoundNewsArticle("
            f"article_id={self.article_id!r}, requested_symbols={self.requested_symbols!r}, "
            f"record_sha256={self.record_sha256!r})"
        )


@dataclass(frozen=True, slots=True)
class BoundNewsPage:
    records: tuple[BoundNewsArticle, ...]
    next_page_token: str | None
    evidence: ProviderReadEvidence

    @property
    def complete(self) -> bool:
        return self.next_page_token is None


@dataclass(frozen=True, slots=True)
class BoundCorporateAction:
    action_id: str
    action_type: str
    requested_symbols: tuple[str, ...]
    related_symbols: tuple[str, ...]
    process_date: date
    event_dates: tuple[tuple[str, date], ...]
    source_record_sha256: str
    evidence: ProviderReadEvidence

    @property
    def record_sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class BoundCorporateActionPage:
    records: tuple[BoundCorporateAction, ...]
    next_page_token: str | None
    evidence: ProviderReadEvidence

    @property
    def complete(self) -> bool:
        return self.next_page_token is None


_CORPORATE_ACTION_TYPES = frozenset(
    {
        "reverse_split",
        "forward_split",
        "unit_split",
        "cash_dividend",
        "stock_dividend",
        "spin_off",
        "cash_merger",
        "stock_merger",
        "stock_and_cash_merger",
        "redemption",
        "name_change",
        "worthless_removal",
        "rights_distribution",
        "partial_call",
        "reorganization",
    }
)
_CORPORATE_ACTION_GROUPS = {
    "reverse_splits": "reverse_split",
    "forward_splits": "forward_split",
    "unit_splits": "unit_split",
    "cash_dividends": "cash_dividend",
    "stock_dividends": "stock_dividend",
    "spin_offs": "spin_off",
    "cash_mergers": "cash_merger",
    "stock_mergers": "stock_merger",
    "stock_and_cash_mergers": "stock_and_cash_merger",
    "redemptions": "redemption",
    "name_changes": "name_change",
    "worthless_removals": "worthless_removal",
    "rights_distributions": "rights_distribution",
    "partial_calls": "partial_call",
    "reorganizations": "reorganization",
}


def build_official_calendar_request(
    *, start_date: date, end_date: date
) -> DynamicReadRequest:
    start = _calendar_date(start_date, "start_date")
    end = _calendar_date(end_date, "end_date")
    if end < start or (end - start).days > MAX_CALENDAR_WINDOW_DAYS:
        raise DynamicMarketDataBoundExceeded("official calendar date window is invalid or unbounded")
    return _make_request(
        DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR,
        (
            ("start", start.isoformat()),
            ("end", end.isoformat()),
            ("date_type", "TRADING"),
        ),
    )


def build_active_us_equity_assets_request() -> DynamicReadRequest:
    return _make_request(
        DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS,
        (("status", "active"), ("asset_class", "us_equity")),
    )


def build_news_request(
    *,
    symbols: Iterable[str],
    start_utc: datetime,
    end_utc: datetime,
    limit: int = 50,
    page_token: str | None = None,
) -> DynamicReadRequest:
    selected = _validated_symbols(symbols, maximum=MAX_NEWS_SYMBOLS)
    start, end = _validated_utc_range(
        start_utc,
        end_utc,
        maximum_span=MAX_NEWS_WINDOW,
    )
    pairs: list[tuple[str, str]] = [
        ("symbols", ",".join(selected)),
        ("start", _utc_query_text(start)),
        ("end", _utc_query_text(end)),
        ("sort", "asc"),
        ("limit", str(_bounded_int(limit, "limit", minimum=1, maximum=50))),
        ("include_content", "false"),
        ("exclude_contentless", "false"),
    ]
    token = _page_token(page_token)
    if token is not None:
        pairs.append(("page_token", token))
    return _make_request(DynamicEndpoint.STOCK_NEWS, pairs, symbols=selected)


def build_corporate_actions_request(
    *,
    symbols: Iterable[str],
    start_date: date,
    end_date: date,
    action_types: Iterable[str] = tuple(sorted(_CORPORATE_ACTION_TYPES)),
    limit: int = 1000,
    page_token: str | None = None,
) -> DynamicReadRequest:
    selected = _validated_symbols(symbols, maximum=MAX_DYNAMIC_SYMBOLS)
    start = _calendar_date(start_date, "start_date")
    end = _calendar_date(end_date, "end_date")
    if end < start or (end - start).days > MAX_CORPORATE_ACTION_WINDOW_DAYS:
        raise DynamicMarketDataBoundExceeded("corporate-action date window is invalid or unbounded")
    selected_types = _corporate_action_types(action_types)
    pairs: list[tuple[str, str]] = [
        ("symbols", ",".join(selected)),
        ("types", ",".join(selected_types)),
        ("region", "us"),
        ("start", start.isoformat()),
        ("end", end.isoformat()),
        ("limit", str(_bounded_int(limit, "limit", minimum=1, maximum=1000))),
        ("sort", "asc"),
    ]
    token = _page_token(page_token)
    if token is not None:
        pairs.append(("page_token", token))
    return _make_request(DynamicEndpoint.CORPORATE_ACTIONS, pairs, symbols=selected)


def build_most_actives_candidate_seed_request(*, top: int = 100) -> DynamicReadRequest:
    return _make_request(
        DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED,
        (
            ("by", "volume"),
            ("top", str(_bounded_int(top, "top", minimum=1, maximum=100))),
        ),
        feed=Feed.SIP,
    )


def build_stock_snapshots_request(
    *, symbols: Iterable[str], feed: Feed | str
) -> DynamicReadRequest:
    selected = _validated_symbols(symbols, maximum=MAX_DYNAMIC_SYMBOLS)
    selected_feed = require_feed(feed)
    return _make_request(
        DynamicEndpoint.STOCK_SNAPSHOTS,
        (("symbols", ",".join(selected)), ("feed", selected_feed.value)),
        symbols=selected,
        feed=selected_feed,
    )


def build_stock_bars_request(
    *,
    symbols: Iterable[str],
    feed: Feed | str,
    start_utc: datetime,
    end_utc: datetime,
    limit: int = 10_000,
    page_token: str | None = None,
) -> DynamicReadRequest:
    selected = _validated_symbols(symbols, maximum=MAX_DYNAMIC_SYMBOLS)
    selected_feed = require_feed(feed)
    start, end = _validated_utc_range(
        start_utc,
        end_utc,
        maximum_span=MAX_MARKET_DATA_WINDOW,
    )
    pairs: list[tuple[str, str]] = [
        ("symbols", ",".join(selected)),
        ("timeframe", "1Min"),
        ("start", _utc_query_text(start)),
        ("end", _utc_query_text(end)),
        ("limit", str(_bounded_int(limit, "limit", minimum=1, maximum=10_000))),
        ("adjustment", "raw"),
        ("feed", selected_feed.value),
        ("sort", "asc"),
    ]
    token = _page_token(page_token)
    if token is not None:
        pairs.append(("page_token", token))
    return _make_request(
        DynamicEndpoint.STOCK_BARS,
        pairs,
        symbols=selected,
        feed=selected_feed,
    )


def build_stock_daily_bars_request(
    *,
    symbols: Iterable[str],
    feed: Feed | str,
    start_utc: datetime,
    end_utc: datetime,
    limit: int = 10_000,
    page_token: str | None = None,
) -> DynamicReadRequest:
    """Build explicit split-adjusted daily history for V10 reference features."""

    selected = _validated_symbols(symbols, maximum=MAX_DYNAMIC_SYMBOLS)
    selected_feed = require_feed(feed)
    start, end = _validated_utc_range(
        start_utc,
        end_utc,
        maximum_span=MAX_MARKET_DATA_WINDOW,
    )
    pairs: list[tuple[str, str]] = [
        ("symbols", ",".join(selected)),
        ("timeframe", "1Day"),
        ("start", _utc_query_text(start)),
        ("end", _utc_query_text(end)),
        ("limit", str(_bounded_int(limit, "limit", minimum=1, maximum=10_000))),
        ("adjustment", "split"),
        ("feed", selected_feed.value),
        ("sort", "asc"),
    ]
    token = _page_token(page_token)
    if token is not None:
        pairs.append(("page_token", token))
    return _make_request(
        DynamicEndpoint.STOCK_DAILY_BARS,
        pairs,
        symbols=selected,
        feed=selected_feed,
    )


def bind_official_calendar(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundOfficialCalendar:
    endpoint = cast(DynamicEndpoint, request.endpoint)
    evidence = _binding_evidence(
        request,
        response,
        DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    if not isinstance(response.payload, list):
        raise DynamicMarketDataAdapterError("official calendar response must be a list")
    query = _request_query(request)
    start = _query_date(query, "start")
    end = _query_date(query, "end")
    if len(response.payload) > (end - start).days + 1:
        raise DynamicMarketDataBoundExceeded("official calendar response exceeded its date bound")
    records: list[tuple[date, time, time]] = []
    seen: set[date] = set()
    for value in response.payload:
        row = _provider_mapping(value, "official calendar row")
        session_date = _provider_date(row.get("date"), "calendar date")
        open_time = _provider_time(row.get("open"), "calendar open")
        close_time = _provider_time(row.get("close"), "calendar close")
        if not start <= session_date <= end:
            raise DynamicMarketDataAdapterError("calendar session is outside its request")
        if session_date in seen:
            raise DynamicMarketDataAdapterError("duplicate official calendar session")
        if close_time <= open_time:
            raise DynamicMarketDataAdapterError("official calendar close must follow open")
        seen.add(session_date)
        records.append((session_date, open_time, close_time))
    records.sort(key=lambda item: item[0])
    version_material = {
        "endpoint": endpoint.value,
        "start": start,
        "end": end,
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
    sessions = tuple(
        session_from_eastern(
            session_date,
            open_time=open_time,
            close_time=close_time,
            calendar_name="XNYS",
            calendar_version=version,
            source=source,
            is_early_close=close_time < time(16, 0),
        )
        for session_date, open_time, close_time in records
    )
    coverage: list[date] = []
    cursor = start
    while cursor <= end:
        coverage.append(cursor)
        cursor += timedelta(days=1)
    calendar = OfficialSessionCalendar(
        sessions,
        covered_dates=coverage,
        calendar_name="XNYS",
        calendar_version=version,
        source=source,
    )
    return BoundOfficialCalendar(
        calendar=calendar,
        sessions=tuple(BoundCalendarSession(item, evidence) for item in sessions),
        evidence=evidence,
        requested_start_date=start,
        requested_end_date=end,
    )


def bind_active_assets(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundAssetBatch:
    evidence = _binding_evidence(
        request,
        response,
        DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    if not isinstance(response.payload, list):
        raise DynamicMarketDataAdapterError("active-assets response must be a list")
    if len(response.payload) > MAX_ACTIVE_ASSET_RECORDS:
        raise DynamicMarketDataBoundExceeded("active-assets response exceeded its record bound")
    records: list[BoundActiveAsset] = []
    seen: set[str] = set()
    for value in response.payload:
        row = _provider_mapping(value, "active asset")
        symbol = _provider_symbol(row.get("symbol"), "asset symbol")
        if symbol in seen:
            raise DynamicMarketDataAdapterError("duplicate active asset symbol")
        asset_class = _provider_text(row.get("class"), "asset class", maximum=32).lower()
        status = _provider_text(row.get("status"), "asset status", maximum=32).lower()
        if asset_class != "us_equity" or status != "active":
            raise DynamicMarketDataAdapterError("asset response escaped active US equities")
        attributes = _provider_string_tuple(
            row.get("attributes", ()),
            "asset attributes",
            maximum_items=32,
            maximum_item_chars=64,
        )
        provider_exchange = _provider_text(
            row.get("exchange"), "asset exchange", maximum=32
        ).upper()
        normalized_exchange = (
            "NYSE_AMERICAN" if provider_exchange == "AMEX" else provider_exchange
        )
        record = BoundActiveAsset(
            symbol=symbol,
            asset_id=_provider_text(row.get("id"), "asset id", maximum=128),
            asset_class=asset_class,
            exchange=normalized_exchange,
            name=_provider_text(row.get("name"), "asset name", maximum=512),
            status=status,
            tradable=_provider_bool(row.get("tradable"), "asset tradable"),
            fractionable=_provider_bool(row.get("fractionable"), "asset fractionable"),
            attributes=attributes,
            evidence=evidence,
        )
        seen.add(symbol)
        records.append(record)
    return BoundAssetBatch(tuple(sorted(records, key=lambda item: item.symbol)), evidence)


def bind_stock_snapshots(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundSnapshotBatch:
    batch_evidence = _binding_evidence(
        request,
        response,
        DynamicEndpoint.STOCK_SNAPSHOTS,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    payload = _provider_mapping(response.payload, "stock snapshots response")
    normalized: dict[str, Mapping[str, object]] = {}
    for raw_symbol, value in payload.items():
        symbol = _provider_symbol(raw_symbol, "snapshot symbol")
        if symbol not in request.symbols:
            raise DynamicMarketDataAdapterError("snapshot response contains an out-of-request symbol")
        if symbol in normalized:
            raise DynamicMarketDataAdapterError("duplicate snapshot symbol")
        normalized[symbol] = _provider_mapping(value, "stock snapshot")
    if set(normalized) != set(request.symbols):
        raise DynamicMarketDataAdapterError("snapshot response omitted a requested symbol")
    if request.feed is None:
        raise DynamicMarketDataAdapterError("snapshot request lost its feed")
    feed = cast(Feed, request.feed)
    cutoff = require_utc(cutoff_utc, "cutoff_utc")
    received = require_utc(received_at_utc, "received_at_utc")
    records: list[BoundStockSnapshot] = []
    for symbol in request.symbols:
        row = normalized[symbol]
        latest_trade = _optional_stock_trade(
            row.get("latestTrade"),
            symbol=symbol,
            feed=feed,
            request=request,
            response=response,
            received=received,
            cutoff=cutoff,
        )
        latest_quote = _optional_stock_quote(
            row.get("latestQuote"),
            symbol=symbol,
            feed=feed,
            request=request,
            response=response,
            received=received,
            cutoff=cutoff,
        )
        minute_bar = _optional_stock_bar(
            row.get("minuteBar"),
            symbol=symbol,
            feed=feed,
            timeframe="1Min",
            request=request,
            response=response,
            received=received,
            cutoff=cutoff,
        )
        daily_bar = _optional_stock_bar(
            row.get("dailyBar"),
            symbol=symbol,
            feed=feed,
            timeframe="1Day",
            request=request,
            response=response,
            received=received,
            cutoff=cutoff,
        )
        previous_daily_bar = _optional_stock_bar(
            row.get("prevDailyBar"),
            symbol=symbol,
            feed=feed,
            timeframe="1Day",
            request=request,
            response=response,
            received=received,
            cutoff=cutoff,
        )
        events = tuple(
            item.evidence.available_at_utc
            for item in (
                latest_trade,
                latest_quote,
                minute_bar,
                daily_bar,
                previous_daily_bar,
            )
            if item is not None
        )
        record_evidence = _binding_evidence(
            request,
            response,
            DynamicEndpoint.STOCK_SNAPSHOTS,
            received_at_utc=received,
            cutoff_utc=cutoff,
            event_at_utc=max(events, default=received),
        )
        records.append(
            BoundStockSnapshot(
                symbol=symbol,
                feed=feed,
                latest_trade=latest_trade,
                latest_quote=latest_quote,
                minute_bar=minute_bar,
                daily_bar=daily_bar,
                previous_daily_bar=previous_daily_bar,
                evidence=record_evidence,
            )
        )
    return BoundSnapshotBatch(tuple(records), batch_evidence)


def bind_stock_bars(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundBarPage:
    endpoint = cast(DynamicEndpoint, request.endpoint)
    if endpoint not in {
        DynamicEndpoint.STOCK_BARS,
        DynamicEndpoint.STOCK_DAILY_BARS,
    }:
        raise DynamicMarketDataAdapterError("stock-bars binder received the wrong endpoint")
    evidence = _binding_evidence(
        request,
        response,
        endpoint,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    payload = _provider_mapping(response.payload, "stock bars response")
    if not set(payload).issubset({"bars", "next_page_token"}) or "bars" not in payload:
        raise DynamicMarketDataAdapterError("stock bars response has an invalid envelope")
    groups = _provider_mapping(payload["bars"], "stock bars")
    query = _request_query(request)
    limit = _query_int(query, "limit", minimum=1, maximum=10_000)
    start, end = _query_utc_range(query, maximum_span=MAX_MARKET_DATA_WINDOW)
    timeframe = query["timeframe"]
    adjustment = query["adjustment"]
    if request.feed is None:
        raise DynamicMarketDataAdapterError("stock-bars request lost its feed")
    feed = cast(Feed, request.feed)
    received = require_utc(received_at_utc, "received_at_utc")
    cutoff = require_utc(cutoff_utc, "cutoff_utc")
    normalized: dict[str, object] = {}
    for raw_symbol, rows in groups.items():
        symbol = _provider_symbol(raw_symbol, "stock-bars symbol")
        if symbol not in request.symbols:
            raise DynamicMarketDataAdapterError("stock bars contain an out-of-request symbol")
        if symbol in normalized:
            raise DynamicMarketDataAdapterError("duplicate stock-bars symbol group")
        normalized[symbol] = rows
    records: list[BoundStockBar] = []
    identities: set[tuple[str, datetime]] = set()
    for symbol in request.symbols:
        raw_rows = normalized.get(symbol, [])
        if not isinstance(raw_rows, list):
            raise DynamicMarketDataAdapterError("stock-bars symbol group must be a list")
        for value in raw_rows:
            record = _bind_stock_bar(
                value,
                symbol=symbol,
                feed=feed,
                timeframe=timeframe,
                adjustment=adjustment,
                request=request,
                response=response,
                received=received,
                cutoff=cutoff,
            )
            if not start <= record.event_at_utc <= end:
                raise DynamicMarketDataAdapterError("stock bar is outside its request interval")
            identity = (symbol, record.event_at_utc)
            if identity in identities:
                raise DynamicMarketDataAdapterError("duplicate stock bar")
            identities.add(identity)
            records.append(record)
    if len(records) > limit:
        raise DynamicMarketDataBoundExceeded("stock bars exceeded the requested page limit")
    token = _provider_next_page_token(payload.get("next_page_token"))
    if token is not None and not records:
        raise DynamicMarketDataAdapterError("empty stock-bars page cannot advance pagination")
    records.sort(key=lambda item: (request.symbols.index(item.symbol), item.event_at_utc))
    return BoundBarPage(tuple(records), token, evidence)


def bind_news(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundNewsPage:
    evidence = _binding_evidence(
        request,
        response,
        DynamicEndpoint.STOCK_NEWS,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    payload = _provider_mapping(response.payload, "news response")
    if not set(payload).issubset({"news", "next_page_token"}) or "news" not in payload:
        raise DynamicMarketDataAdapterError("news response has an invalid envelope")
    rows = payload["news"]
    if not isinstance(rows, list):
        raise DynamicMarketDataAdapterError("news rows must be a list")
    query = _request_query(request)
    limit = _query_int(query, "limit", minimum=1, maximum=50)
    requested_start, requested_end = _query_utc_range(
        query,
        maximum_span=MAX_NEWS_WINDOW,
    )
    if len(rows) > limit:
        raise DynamicMarketDataBoundExceeded("news response exceeded its page limit")
    received = require_utc(received_at_utc, "received_at_utc")
    cutoff = require_utc(cutoff_utc, "cutoff_utc")
    records: list[BoundNewsArticle] = []
    identities: set[str] = set()
    for value in rows:
        row = _provider_mapping(value, "news article")
        article_id = _provider_id(row.get("id"), "news article id")
        if article_id in identities:
            raise DynamicMarketDataAdapterError("duplicate news article")
        provider_symbols = _provider_symbols(
            row.get("symbols"), "news symbols", maximum=MAX_DYNAMIC_SYMBOLS
        )
        requested_symbols = tuple(
            symbol for symbol in request.symbols if symbol in provider_symbols
        )
        if not requested_symbols:
            raise DynamicMarketDataAdapterError("news article is outside its requested symbols")
        created = _provider_timestamp(row.get("created_at"), "news created_at")
        updated = _provider_timestamp(row.get("updated_at"), "news updated_at")
        if not requested_start <= created <= requested_end:
            raise DynamicMarketDataAdapterError(
                "news article is outside its request interval"
            )
        if updated < created:
            raise DynamicMarketDataAdapterError("news update precedes creation")
        record_evidence = _binding_evidence(
            request,
            response,
            DynamicEndpoint.STOCK_NEWS,
            received_at_utc=received,
            cutoff_utc=cutoff,
            event_at_utc=updated,
        )
        headline = _provider_text(row.get("headline"), "news headline", maximum=4096)
        summary = _provider_optional_text(
            row.get("summary"), "news summary", maximum=16_384
        )
        url = _provider_optional_text(row.get("url"), "news URL", maximum=4096)
        records.append(
            BoundNewsArticle(
                article_id=article_id,
                headline=headline,
                summary=summary or "",
                author=_provider_optional_text(
                    row.get("author"), "news author", maximum=512
                )
                or "UNKNOWN",
                source=_provider_text(row.get("source"), "news source", maximum=128),
                created_at_utc=created,
                updated_at_utc=updated,
                provider_symbols=provider_symbols,
                requested_symbols=requested_symbols,
                headline_sha256=hashlib.sha256(headline.encode("utf-8")).hexdigest(),
                summary_sha256=hashlib.sha256((summary or "").encode("utf-8")).hexdigest(),
                url_sha256=(
                    None if url is None else hashlib.sha256(url.encode("utf-8")).hexdigest()
                ),
                evidence=record_evidence,
            )
        )
        identities.add(article_id)
    records.sort(key=lambda item: (item.created_at_utc, item.article_id))
    return BoundNewsPage(
        tuple(records),
        _provider_next_page_token(payload.get("next_page_token")),
        evidence,
    )


def bind_corporate_actions(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received_at_utc: datetime,
    cutoff_utc: datetime,
) -> BoundCorporateActionPage:
    evidence = _binding_evidence(
        request,
        response,
        DynamicEndpoint.CORPORATE_ACTIONS,
        received_at_utc=received_at_utc,
        cutoff_utc=cutoff_utc,
    )
    payload = _provider_mapping(response.payload, "corporate-actions response")
    if not set(payload).issubset({"corporate_actions", "next_page_token"}) or (
        "corporate_actions" not in payload
    ):
        raise DynamicMarketDataAdapterError("corporate-actions response has an invalid envelope")
    groups = _provider_mapping(payload["corporate_actions"], "corporate actions")
    query = _request_query(request)
    requested_types = set(query["types"].split(","))
    requested_start = _query_date(query, "start")
    requested_end = _query_date(query, "end")
    limit = _query_int(query, "limit", minimum=1, maximum=1000)
    records: list[BoundCorporateAction] = []
    identities: set[str] = set()
    for group_name, values in groups.items():
        action_type = _CORPORATE_ACTION_GROUPS.get(group_name)
        if action_type is None or action_type not in requested_types:
            raise DynamicMarketDataAdapterError(
                "corporate-action response contains an out-of-request type"
            )
        if not isinstance(values, list):
            raise DynamicMarketDataAdapterError("corporate-action group must be a list")
        for value in values:
            row = _provider_mapping(value, "corporate action")
            action_id = _provider_id(row.get("id"), "corporate action id")
            if action_id in identities:
                raise DynamicMarketDataAdapterError("duplicate corporate action")
            symbols = _corporate_action_symbols(row)
            requested_symbols = tuple(
                symbol for symbol in request.symbols if symbol in symbols
            )
            if not requested_symbols:
                raise DynamicMarketDataAdapterError(
                    "corporate action is outside its requested symbols"
                )
            process_date = _provider_date(
                row.get("process_date"), "corporate action process_date"
            )
            if not requested_start <= process_date <= requested_end:
                raise DynamicMarketDataAdapterError(
                    "corporate action is outside its request interval"
                )
            event_dates = _corporate_action_dates(row)
            records.append(
                BoundCorporateAction(
                    action_id=action_id,
                    action_type=action_type,
                    requested_symbols=requested_symbols,
                    related_symbols=symbols,
                    process_date=process_date,
                    event_dates=event_dates,
                    source_record_sha256=canonical_sha256(
                        {"group": group_name, "record": row}
                    ),
                    evidence=evidence,
                )
            )
            identities.add(action_id)
    if len(records) > limit:
        raise DynamicMarketDataBoundExceeded(
            "corporate-actions response exceeded its page limit"
        )
    records.sort(key=lambda item: (item.process_date, item.action_type, item.action_id))
    return BoundCorporateActionPage(
        tuple(records),
        _provider_next_page_token(payload.get("next_page_token")),
        evidence,
    )


def bind_most_actives_candidate_seed(
    *,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    observed_at_utc: datetime,
) -> MostActivesCandidateSeed:
    if request.endpoint is not DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED:
        raise DynamicMarketDataAdapterError("candidate seed requires the most-actives endpoint")
    if response.final_url != request.url:
        raise DynamicMarketDataAdapterError("most-actives response URL changed")
    payload = response.payload
    if not isinstance(payload, Mapping):
        raise DynamicMarketDataAdapterError("most-actives response must be an object")
    rows = payload.get("most_actives")
    if not isinstance(rows, list):
        raise DynamicMarketDataAdapterError("most-actives response is missing its rows")
    query = dict(
        urllib.parse.parse_qsl(urllib.parse.urlsplit(request.path_and_query).query)
    )
    maximum = int(query["top"])
    if len(rows) > maximum:
        raise DynamicMarketDataBoundExceeded("most-actives response exceeded requested top bound")
    symbols: list[str] = []
    for row in rows:
        if not isinstance(row, Mapping) or "symbol" not in row:
            raise DynamicMarketDataAdapterError("most-actives row is invalid")
        symbols.append(str(row["symbol"]))
    try:
        return MostActivesCandidateSeed(
            symbols=tuple(symbols),
            observed_at_utc=observed_at_utc,
            source_request_sha256=request.request_sha256,
        )
    except (TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError("most-actives symbols are invalid") from exc


def _binding_evidence(
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    expected_endpoint: DynamicEndpoint,
    *,
    received_at_utc: datetime,
    cutoff_utc: datetime,
    event_at_utc: datetime | None = None,
) -> ProviderReadEvidence:
    actual_endpoint = cast(DynamicEndpoint, request.endpoint)
    if actual_endpoint is not expected_endpoint:
        raise DynamicMarketDataAdapterError(
            f"binder expected {expected_endpoint.value}, not {actual_endpoint.value}"
        )
    if response.final_url != request.url:
        raise DynamicMarketDataAdapterError("provider response URL changed")
    received = require_utc(received_at_utc, "received_at_utc")
    cutoff = require_utc(cutoff_utc, "cutoff_utc")
    if received > cutoff:
        raise DynamicMarketDataAdapterError("provider response arrived after cutoff")
    available = received
    if event_at_utc is not None:
        event = require_utc(event_at_utc, "event_at_utc")
        if event - received > MAX_PROVIDER_CLOCK_SKEW:
            raise DynamicMarketDataAdapterError("provider event timestamp is in the future")
        available = max(received, event)
    if available > cutoff:
        raise DynamicMarketDataAdapterError("provider record was unavailable by cutoff")
    digest = response.payload_sha256
    if digest is None or not _SHA256_RE.fullmatch(digest):
        raise DynamicMarketDataAdapterError("provider payload hash is invalid")
    try:
        return ProviderReadEvidence(
            endpoint=expected_endpoint,
            received_at_utc=received,
            available_at_utc=available,
            request_sha256=request.request_sha256,
            payload_sha256=digest,
            provider_request_id=response.request_id,
        )
    except ValueError as exc:
        raise DynamicMarketDataAdapterError("provider response lineage is invalid") from exc


def _request_query(request: DynamicReadRequest) -> dict[str, str]:
    return dict(
        urllib.parse.parse_qsl(
            urllib.parse.urlsplit(request.path_and_query).query,
            keep_blank_values=True,
            strict_parsing=True,
        )
    )


def _provider_mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise DynamicMarketDataAdapterError(f"{name} must be an object with string keys")
    return cast(Mapping[str, object], value)


def _provider_text(value: object, name: str, *, maximum: int) -> str:
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise DynamicMarketDataAdapterError(f"{name} is missing or unbounded")
    if any(ord(char) < 32 and char not in "\t\n\r" for char in value):
        raise DynamicMarketDataAdapterError(f"{name} contains a control character")
    return value


def _provider_optional_text(value: object, name: str, *, maximum: int) -> str | None:
    if value is None:
        return None
    return _provider_text(value, name, maximum=maximum)


def _provider_id(value: object, name: str) -> str:
    if isinstance(value, bool):
        raise DynamicMarketDataAdapterError(f"{name} is invalid")
    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise DynamicMarketDataAdapterError(f"{name} is invalid")
        rendered = format(value, "f")
    elif isinstance(value, int):
        rendered = str(value)
    elif isinstance(value, str):
        rendered = value
    else:
        raise DynamicMarketDataAdapterError(f"{name} is invalid")
    return _provider_text(rendered, name, maximum=256)


def _provider_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise DynamicMarketDataAdapterError(f"{name} must be boolean")
    return value


def _provider_decimal(
    value: object,
    name: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> Decimal:
    if isinstance(value, (bool, float)) or value is None:
        raise DynamicMarketDataAdapterError(f"{name} must be an exact decimal")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError(f"{name} is invalid") from exc
    if not result.is_finite():
        raise DynamicMarketDataAdapterError(f"{name} must be finite")
    if positive and result <= 0:
        raise DynamicMarketDataAdapterError(f"{name} must be positive")
    if nonnegative and result < 0:
        raise DynamicMarketDataAdapterError(f"{name} must be nonnegative")
    return result


def _provider_optional_decimal(
    value: object, name: str, *, positive: bool = False, nonnegative: bool = False
) -> Decimal | None:
    if value is None:
        return None
    return _provider_decimal(
        value,
        name,
        positive=positive,
        nonnegative=nonnegative,
    )


def _provider_optional_int(value: object, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise DynamicMarketDataAdapterError(f"{name} must be a nonnegative integer")
    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise DynamicMarketDataAdapterError(f"{name} must be a nonnegative integer")
        selected = int(value)
    elif isinstance(value, int):
        selected = value
    else:
        raise DynamicMarketDataAdapterError(f"{name} must be a nonnegative integer")
    if selected < 0:
        raise DynamicMarketDataAdapterError(f"{name} must be a nonnegative integer")
    return selected


def _provider_timestamp(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if not isinstance(value, str) or not value:
        raise DynamicMarketDataAdapterError(f"{name} is missing")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise DynamicMarketDataAdapterError(f"{name} is invalid") from exc
    try:
        return require_utc(parsed, name)
    except ValueError as exc:
        raise DynamicMarketDataAdapterError(f"{name} is not timezone-aware") from exc


def _provider_date(value: object, name: str) -> date:
    if isinstance(value, datetime):
        raise DynamicMarketDataAdapterError(f"{name} must be a calendar date")
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise DynamicMarketDataAdapterError(f"{name} is invalid")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise DynamicMarketDataAdapterError(f"{name} is invalid") from exc
    if parsed.isoformat() != value:
        raise DynamicMarketDataAdapterError(f"{name} is not canonical")
    return parsed


def _provider_time(value: object, name: str) -> time:
    if isinstance(value, time):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = time.fromisoformat(value)
        except ValueError as exc:
            raise DynamicMarketDataAdapterError(f"{name} is invalid") from exc
    else:
        raise DynamicMarketDataAdapterError(f"{name} is invalid")
    if parsed.tzinfo is not None:
        raise DynamicMarketDataAdapterError(f"{name} must be New York wall time")
    return parsed


def _provider_symbol(value: object, name: str) -> str:
    if not isinstance(value, str):
        raise DynamicMarketDataAdapterError(f"{name} must be a symbol")
    try:
        return require_symbol(value)
    except (TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError(f"{name} is invalid") from exc


def _provider_symbols(value: object, name: str, *, maximum: int) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        raise DynamicMarketDataAdapterError(f"{name} must be a list")
    try:
        return _validated_symbols(value, maximum=maximum)
    except (TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError(f"{name} are invalid") from exc


def _provider_string_tuple(
    value: object,
    name: str,
    *,
    maximum_items: int,
    maximum_item_chars: int,
) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or len(value) > maximum_items:
        raise DynamicMarketDataAdapterError(f"{name} is invalid or unbounded")
    selected = tuple(
        _provider_text(item, name, maximum=maximum_item_chars) for item in value
    )
    if len(selected) != len(set(selected)):
        raise DynamicMarketDataAdapterError(f"{name} contains duplicates")
    return selected


def _provider_next_page_token(value: object) -> str | None:
    if value is None:
        return None
    try:
        return _page_token(cast(str, value))
    except (TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError("next_page_token is invalid") from exc


def _optional_stock_trade(
    value: object,
    *,
    symbol: str,
    feed: Feed,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received: datetime,
    cutoff: datetime,
) -> BoundStockTrade | None:
    if value is None:
        return None
    row = _provider_mapping(value, "snapshot latest trade")
    event_at = _provider_timestamp(row.get("t"), "trade timestamp")
    evidence = _binding_evidence(
        request,
        response,
        cast(DynamicEndpoint, request.endpoint),
        received_at_utc=received,
        cutoff_utc=cutoff,
        event_at_utc=event_at,
    )
    return BoundStockTrade(
        symbol=symbol,
        event_at_utc=event_at,
        price=_provider_decimal(row.get("p"), "trade price", positive=True),
        size=_provider_decimal(row.get("s"), "trade size", nonnegative=True),
        exchange=_provider_optional_text(row.get("x"), "trade exchange", maximum=16),
        conditions=_provider_string_tuple(
            row.get("c", ()),
            "trade conditions",
            maximum_items=32,
            maximum_item_chars=16,
        ),
        tape=_provider_optional_text(row.get("z"), "trade tape", maximum=8),
        feed=feed,
        evidence=evidence,
    )


def _optional_stock_quote(
    value: object,
    *,
    symbol: str,
    feed: Feed,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received: datetime,
    cutoff: datetime,
) -> BoundStockQuote | None:
    if value is None:
        return None
    row = _provider_mapping(value, "snapshot latest quote")
    event_at = _provider_timestamp(row.get("t"), "quote timestamp")
    evidence = _binding_evidence(
        request,
        response,
        cast(DynamicEndpoint, request.endpoint),
        received_at_utc=received,
        cutoff_utc=cutoff,
        event_at_utc=event_at,
    )
    return BoundStockQuote(
        symbol=symbol,
        event_at_utc=event_at,
        bid_price=_provider_decimal(row.get("bp"), "quote bid", nonnegative=True),
        ask_price=_provider_decimal(row.get("ap"), "quote ask", nonnegative=True),
        bid_size=_provider_decimal(row.get("bs"), "quote bid size", nonnegative=True),
        ask_size=_provider_decimal(row.get("as"), "quote ask size", nonnegative=True),
        bid_exchange=_provider_optional_text(
            row.get("bx"), "quote bid exchange", maximum=16
        ),
        ask_exchange=_provider_optional_text(
            row.get("ax"), "quote ask exchange", maximum=16
        ),
        conditions=_provider_string_tuple(
            row.get("c", ()),
            "quote conditions",
            maximum_items=32,
            maximum_item_chars=16,
        ),
        tape=_provider_optional_text(row.get("z"), "quote tape", maximum=8),
        feed=feed,
        evidence=evidence,
    )


def _optional_stock_bar(
    value: object,
    *,
    symbol: str,
    feed: Feed,
    timeframe: str,
    adjustment: str | None = None,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received: datetime,
    cutoff: datetime,
) -> BoundStockBar | None:
    if value is None:
        return None
    return _bind_stock_bar(
        value,
        symbol=symbol,
        feed=feed,
        timeframe=timeframe,
        adjustment=adjustment,
        request=request,
        response=response,
        received=received,
        cutoff=cutoff,
    )


def _bind_stock_bar(
    value: object,
    *,
    symbol: str,
    feed: Feed,
    timeframe: str,
    adjustment: str | None,
    request: DynamicReadRequest,
    response: DynamicJsonResponse,
    received: datetime,
    cutoff: datetime,
) -> BoundStockBar:
    row = _provider_mapping(value, "stock bar")
    event_at = _provider_timestamp(row.get("t"), "bar timestamp")
    closed_at = event_at + timedelta(minutes=1) if timeframe == "1Min" else None
    if closed_at is not None and received < closed_at:
        raise DynamicMarketDataAdapterError(
            "one-minute stock bar was received before its exact close"
        )
    causal_event_at = closed_at or event_at
    evidence = _binding_evidence(
        request,
        response,
        cast(DynamicEndpoint, request.endpoint),
        received_at_utc=received,
        cutoff_utc=cutoff,
        event_at_utc=causal_event_at,
    )
    opened = _provider_decimal(row.get("o"), "bar open", positive=True)
    high = _provider_decimal(row.get("h"), "bar high", positive=True)
    low = _provider_decimal(row.get("l"), "bar low", positive=True)
    closed = _provider_decimal(row.get("c"), "bar close", positive=True)
    if low > high or not low <= opened <= high or not low <= closed <= high:
        raise DynamicMarketDataAdapterError("bar OHLC values are inconsistent")
    return BoundStockBar(
        symbol=symbol,
        timeframe=timeframe,
        adjustment=adjustment,
        event_at_utc=event_at,
        closed_at_utc=closed_at,
        open_price=opened,
        high_price=high,
        low_price=low,
        close_price=closed,
        volume=_provider_decimal(row.get("v"), "bar volume", nonnegative=True),
        trade_count=_provider_optional_int(row.get("n"), "bar trade count"),
        volume_weighted_price=_provider_optional_decimal(
            row.get("vw"), "bar volume-weighted price", positive=True
        ),
        feed=feed,
        evidence=evidence,
    )


def _corporate_action_symbols(row: Mapping[str, object]) -> tuple[str, ...]:
    symbols: list[str] = []
    for key, value in row.items():
        if (key == "symbol" or key.endswith("_symbol")) and value is not None:
            symbols.append(_provider_symbol(value, f"corporate action {key}"))
    result = tuple(sorted(set(symbols)))
    if not result:
        raise DynamicMarketDataAdapterError("corporate action has no bound symbol")
    return result


def _corporate_action_dates(
    row: Mapping[str, object],
) -> tuple[tuple[str, date], ...]:
    result: list[tuple[str, date]] = []
    for key, value in row.items():
        if key.endswith("_date") and value is not None:
            result.append((key, _provider_date(value, f"corporate action {key}")))
    result.sort(key=lambda item: item[0])
    if not any(key == "process_date" for key, _ in result):
        raise DynamicMarketDataAdapterError("corporate action process_date is missing")
    return tuple(result)


def _make_request(
    endpoint: DynamicEndpoint,
    query_pairs: Iterable[tuple[str, str]],
    *,
    symbols: tuple[str, ...] = (),
    feed: Feed | None = None,
) -> DynamicReadRequest:
    rule = _ENDPOINT_RULES[endpoint]
    query = urllib.parse.urlencode(tuple(query_pairs), safe=",")
    return DynamicReadRequest(
        endpoint=endpoint,
        origin=rule.origin,
        path_and_query=f"{rule.path}?{query}",
        authority=rule.authority,
        symbols=symbols,
        feed=feed,
    )


def _validated_symbols(
    values: Iterable[str],
    *,
    maximum: int,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError("symbols must be an iterable of complete ticker symbols")
    try:
        raw = tuple(values)
    except TypeError as exc:
        raise TypeError("symbols must be iterable") from exc
    if (not raw and not allow_empty) or len(raw) > maximum:
        raise DynamicMarketDataBoundExceeded(
            f"symbol count must be between {0 if allow_empty else 1} and {maximum}"
        )
    try:
        symbols = tuple(require_symbol(value) for value in raw)
    except (TypeError, ValueError) as exc:
        raise DynamicMarketDataAdapterError("dynamic symbol is invalid") from exc
    if len(symbols) != len(set(symbols)):
        raise DynamicMarketDataAdapterError("duplicate dynamic symbol")
    return symbols


def _validated_utc_range(
    start_utc: datetime,
    end_utc: datetime,
    *,
    maximum_span: timedelta,
) -> tuple[datetime, datetime]:
    start = require_utc(start_utc, "start_utc")
    end = require_utc(end_utc, "end_utc")
    if end < start or end - start > maximum_span:
        raise DynamicMarketDataBoundExceeded("market-data time window is invalid or unbounded")
    return start, end


def _utc_query_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _calendar_date(value: date, name: str) -> date:
    if isinstance(value, datetime) or not isinstance(value, date):
        raise TypeError(f"{name} must be a date")
    return value


def _bounded_int(value: int, name: str, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise DynamicMarketDataBoundExceeded(
            f"{name} must be an integer between {minimum} and {maximum}"
        )
    return value


def _page_token(value: str | None) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not value
        or len(value) > MAX_PAGE_TOKEN_CHARS
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise DynamicMarketDataBoundExceeded("page_token is invalid or unbounded")
    return value


def _corporate_action_types(values: Iterable[str]) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError("action_types must contain complete type names")
    try:
        selected = tuple(str(value).strip().lower() for value in values)
    except TypeError as exc:
        raise TypeError("action_types must be iterable") from exc
    if (
        not selected
        or len(selected) != len(set(selected))
        or not set(selected).issubset(_CORPORATE_ACTION_TYPES)
    ):
        raise DynamicMarketDataAdapterError("corporate-action types are invalid")
    return selected


def _validate_fixed_query_values(
    endpoint: DynamicEndpoint, query: Mapping[str, str]
) -> None:
    if endpoint is DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR:
        if query.get("date_type") != "TRADING":
            raise ValueError("official calendar must use trading dates")
        start = _query_date(query, "start")
        end = _query_date(query, "end")
        if end < start or (end - start).days > MAX_CALENDAR_WINDOW_DAYS:
            raise DynamicMarketDataBoundExceeded(
                "official calendar date window is invalid or unbounded"
            )
    if endpoint is DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS and (
        query.get("status") != "active" or query.get("asset_class") != "us_equity"
    ):
        raise ValueError("asset request must remain active US equity only")
    if endpoint is DynamicEndpoint.STOCK_NEWS and (
        query.get("sort") != "asc"
        or query.get("include_content") != "false"
        or query.get("exclude_contentless") != "false"
    ):
        raise ValueError("news request changed its fixed causal policy")
    if endpoint is DynamicEndpoint.STOCK_NEWS:
        _query_int(query, "limit", minimum=1, maximum=50)
        _query_utc_range(query, maximum_span=MAX_NEWS_WINDOW)
        _page_token(query.get("page_token"))
    if endpoint is DynamicEndpoint.CORPORATE_ACTIONS and (
        query.get("region") != "us" or query.get("sort") != "asc"
    ):
        raise ValueError("corporate-action request changed its fixed policy")
    if endpoint is DynamicEndpoint.CORPORATE_ACTIONS:
        _corporate_action_types(query["types"].split(","))
        start = _query_date(query, "start")
        end = _query_date(query, "end")
        if end < start or (end - start).days > MAX_CORPORATE_ACTION_WINDOW_DAYS:
            raise DynamicMarketDataBoundExceeded(
                "corporate-action date window is invalid or unbounded"
            )
        _query_int(query, "limit", minimum=1, maximum=1000)
        _page_token(query.get("page_token"))
    if endpoint is DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED:
        if query.get("by") != "volume":
            raise ValueError("most-actives seed must remain volume based")
        _query_int(query, "top", minimum=1, maximum=100)
    if endpoint is DynamicEndpoint.STOCK_BARS and (
        query.get("timeframe") != "1Min"
        or query.get("adjustment") != "raw"
        or query.get("sort") != "asc"
    ):
        raise ValueError("stock bars changed their fixed causal policy")
    if endpoint is DynamicEndpoint.STOCK_BARS:
        _query_int(query, "limit", minimum=1, maximum=10_000)
        _query_utc_range(query, maximum_span=MAX_MARKET_DATA_WINDOW)
        _page_token(query.get("page_token"))
    if endpoint is DynamicEndpoint.STOCK_DAILY_BARS and (
        query.get("timeframe") != "1Day"
        or query.get("adjustment") != "split"
        or query.get("sort") != "asc"
    ):
        raise ValueError("daily stock bars changed their split-consistent policy")
    if endpoint is DynamicEndpoint.STOCK_DAILY_BARS:
        _query_int(query, "limit", minimum=1, maximum=10_000)
        _query_utc_range(query, maximum_span=MAX_MARKET_DATA_WINDOW)
        _page_token(query.get("page_token"))


def _query_int(
    query: Mapping[str, str],
    key: str,
    *,
    minimum: int,
    maximum: int,
) -> int:
    value = query.get(key)
    try:
        parsed = int(value) if value is not None else None
    except ValueError as exc:
        raise ValueError(f"dynamic Alpaca {key} is invalid") from exc
    if parsed is None or str(parsed) != value:
        raise ValueError(f"dynamic Alpaca {key} is invalid")
    return _bounded_int(parsed, key, minimum=minimum, maximum=maximum)


def _query_utc_range(
    query: Mapping[str, str], *, maximum_span: timedelta
) -> tuple[datetime, datetime]:
    values: list[datetime] = []
    for key in ("start", "end"):
        value = query.get(key)
        if not isinstance(value, str) or not value.endswith("Z"):
            raise ValueError(f"dynamic Alpaca {key} must be canonical UTC")
        try:
            parsed = datetime.fromisoformat(value[:-1] + "+00:00")
        except ValueError as exc:
            raise ValueError(f"dynamic Alpaca {key} is invalid") from exc
        values.append(parsed)
    return _validated_utc_range(
        values[0],
        values[1],
        maximum_span=maximum_span,
    )


def _query_date(query: Mapping[str, str], key: str) -> date:
    value = query.get(key)
    if not isinstance(value, str):
        raise ValueError(f"dynamic Alpaca {key} is invalid")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"dynamic Alpaca {key} is invalid") from exc
    if parsed.isoformat() != value:
        raise ValueError(f"dynamic Alpaca {key} is invalid")
    return parsed


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON number {value!r} is forbidden")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


__all__ = [
    "AlpacaDynamicMarketDataRest",
    "BoundActiveAsset",
    "BoundAssetBatch",
    "BoundBarPage",
    "BoundCalendarSession",
    "BoundCorporateAction",
    "BoundCorporateActionPage",
    "BoundNewsArticle",
    "BoundNewsPage",
    "BoundOfficialCalendar",
    "BoundSnapshotBatch",
    "BoundStockBar",
    "BoundStockQuote",
    "BoundStockSnapshot",
    "BoundStockTrade",
    "DATA_ORIGIN",
    "DynamicEndpoint",
    "DynamicJsonGetTransport",
    "DynamicJsonResponse",
    "DynamicMarketDataAdapterError",
    "DynamicMarketDataBoundExceeded",
    "DynamicReadRequest",
    "EntitlementAccess",
    "MAX_DYNAMIC_SYMBOLS",
    "MarketDataPlan",
    "MostActivesCandidateSeed",
    "PAPER_ORIGIN",
    "ProviderReadEvidence",
    "ReadAuthority",
    "SanitizedEntitlementProbe",
    "bind_active_assets",
    "bind_corporate_actions",
    "bind_most_actives_candidate_seed",
    "bind_news",
    "bind_official_calendar",
    "bind_stock_bars",
    "bind_stock_snapshots",
    "build_active_us_equity_assets_request",
    "build_corporate_actions_request",
    "build_most_actives_candidate_seed_request",
    "build_news_request",
    "build_official_calendar_request",
    "build_stock_bars_request",
    "build_stock_daily_bars_request",
    "build_stock_snapshots_request",
]
