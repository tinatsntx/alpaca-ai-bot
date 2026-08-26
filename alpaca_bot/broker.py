"""Paper-broker protocol, guarded Alpaca adapter, and deterministic fake.

The order-capable SDK client is created lazily by the armed factory only after
the durable lease, account binding, arm token, and rotation gates pass.  The
adapter has one hard-coded destination: Alpaca paper trading.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib.metadata import PackageNotFoundError, version as package_version
import json
import os
import secrets
import sqlite3
import ssl
from typing import Callable, Mapping, Protocol, runtime_checkable
import urllib.error
import urllib.parse
import urllib.request

from .config import (
    PAPER_SYMBOL_UNIVERSE,
    PAPER_TRADING_HOST,
    ConfigurationError,
    validate_paper_host,
)
from .domain import (
    AccountSnapshot,
    AssetSnapshot,
    BrokerOrder,
    BrokerClock,
    OrderIntent,
    OrderPurpose,
    OrderSide,
    OrderState,
    PositionSnapshot,
    RuntimeMode,
    TERMINAL_ORDER_STATES,
    finite_decimal,
    is_owned_client_order_id,
    require_symbol,
    stable_digest,
    utc_now,
)
from .safety import PaperArmToken, PaperSafetyGuard
from .storage import CoreStore, SQLiteLease, StorageError


class BrokerError(RuntimeError):
    pass


class BrokerSubmissionUnknown(BrokerError):
    """Submission may have reached the broker; reconciliation is mandatory."""


class BrokerOrderNotFound(BrokerError):
    pass


@dataclass(frozen=True, slots=True)
class _PaperMutationRequest:
    """Pure fixed-route request description used by the private transport."""

    method: str
    path: str
    body: dict[str, object] | None
    expect_empty: bool = False


def _serialize_paper_submit_request(intent: OrderIntent) -> _PaperMutationRequest:
    body: dict[str, object] = {
        "symbol": intent.symbol,
        "side": intent.side.value,
        "type": intent.order_type.value,
        "time_in_force": intent.time_in_force.value,
        "client_order_id": intent.client_order_id,
        "extended_hours": False,
    }
    if intent.quantity is not None:
        body["qty"] = format(intent.quantity, "f")
    else:
        body["notional"] = format(intent.notional, "f")
    if intent.limit_price is not None:
        body["limit_price"] = format(intent.limit_price, "f")
    return _PaperMutationRequest("POST", "/v2/orders", body)


def _serialize_paper_cancel_request(broker_order_id: str) -> _PaperMutationRequest:
    if not isinstance(broker_order_id, str) or not broker_order_id.strip():
        raise BrokerError("broker_order_id cannot be blank")
    encoded = urllib.parse.quote(broker_order_id.strip(), safe="")
    return _PaperMutationRequest(
        "DELETE",
        "/v2/orders/" + encoded,
        None,
        expect_empty=True,
    )


def _require_credentials_rotated(confirmation: str) -> None:
    if confirmation != "true":
        raise ConfigurationError(
            "AAB4_CREDENTIALS_ROTATED=true is required before credentialed execution"
        )


_ADAPTER_CONSTRUCTION_TOKEN = object()
ALPACA_PAPER_EXECUTION_SDK_VERSION = "0.43.5"


def _require_credentialed_clients_enabled() -> None:
    """Make credentialed broker construction impossible in offline CI."""

    if os.environ.get("AAB4_CI_OFFLINE") == "true":
        raise ConfigurationError(
            "credentialed Alpaca clients are disabled in offline CI"
        )


def _require_supported_alpaca_sdk() -> None:
    try:
        installed = package_version("alpaca-py")
    except PackageNotFoundError:
        raise ConfigurationError("the pinned Alpaca paper SDK is not installed") from None
    if installed != ALPACA_PAPER_EXECUTION_SDK_VERSION:
        raise ConfigurationError("the installed Alpaca paper SDK version is not approved")


def _sdk_field(value: object, name: str) -> object:
    if isinstance(value, Mapping):
        return value.get(name)
    return getattr(value, name, None)


def _sdk_text(value: object, name: str) -> str:
    raw = _sdk_field(value, name)
    if hasattr(raw, "value"):
        raw = raw.value
    if not isinstance(raw, str) or not raw.strip():
        raise BrokerError(f"paper broker response is missing {name}")
    return raw.strip()


def _sdk_decimal(value: object, name: str, *, zero: bool = False) -> Decimal:
    if isinstance(value, bool):
        raise BrokerError(f"paper broker returned invalid {name}")
    normalized: object = repr(value) if isinstance(value, float) else value
    try:
        return finite_decimal(
            normalized,  # type: ignore[arg-type]
            name,
            nonnegative=zero,
            positive=not zero,
        )
    except (TypeError, ValueError):
        raise BrokerError(f"paper broker returned invalid {name}") from None


def _sdk_timestamp(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise BrokerError("paper broker returned an invalid order timestamp") from None
    else:
        raise BrokerError("paper broker response is missing an order timestamp")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise BrokerError("paper broker returned a timezone-naive order timestamp")
    return parsed.astimezone(timezone.utc)


def _sdk_order_request(intent: OrderIntent) -> object:
    """Build the alpaca-py request proven by the recovered Grok-era path."""

    from alpaca.trading.enums import OrderSide as AlpacaOrderSide
    from alpaca.trading.enums import TimeInForce as AlpacaTimeInForce
    from alpaca.trading.requests import LimitOrderRequest, MarketOrderRequest

    if intent.order_type.value == "limit" and intent.notional is not None:
        raise BrokerError("paper limit orders require an explicit quantity")
    values: dict[str, object] = {
        "symbol": intent.symbol,
        "side": AlpacaOrderSide(intent.side.value),
        "time_in_force": AlpacaTimeInForce(intent.time_in_force.value),
        "client_order_id": intent.client_order_id,
        "extended_hours": False,
    }
    if intent.quantity is not None:
        values["qty"] = float(intent.quantity)
    else:
        values["notional"] = float(intent.notional)
    if intent.order_type.value == "limit":
        values["limit_price"] = float(intent.limit_price)
        request = LimitOrderRequest(**values)
    else:
        request = MarketOrderRequest(**values)
    _require_sdk_request_identity(request, intent)
    return request


def _request_scalar(value: object) -> object:
    return value.value if hasattr(value, "value") else value


def _require_sdk_request_identity(request: object, intent: OrderIntent) -> None:
    to_fields = getattr(request, "to_request_fields", None)
    if not callable(to_fields):
        raise BrokerError("paper SDK request is not serializable")
    fields = to_fields()
    if not isinstance(fields, dict):
        raise BrokerError("paper SDK request serialization is invalid")
    expected = {
        "symbol": intent.symbol,
        "side": intent.side.value,
        "type": intent.order_type.value,
        "time_in_force": intent.time_in_force.value,
        "client_order_id": intent.client_order_id,
        "extended_hours": False,
    }
    for name, value in expected.items():
        if _request_scalar(fields.get(name)) != value:
            raise BrokerError("paper SDK request identity differs from durable intent")
    size_name = "qty" if intent.quantity is not None else "notional"
    durable_size = intent.quantity if intent.quantity is not None else intent.notional
    try:
        request_size = Decimal(str(fields.get(size_name)))
    except Exception:
        raise BrokerError("paper SDK request size is invalid") from None
    if request_size != durable_size:
        raise BrokerError("paper SDK request size differs from durable intent")
    other_size = "notional" if size_name == "qty" else "qty"
    if fields.get(other_size) not in (None, ""):
        raise BrokerError("paper SDK request contains conflicting size fields")
    if intent.limit_price is not None:
        try:
            request_limit = Decimal(str(fields.get("limit_price")))
        except Exception:
            raise BrokerError("paper SDK limit price is invalid") from None
        if request_limit != intent.limit_price:
            raise BrokerError("paper SDK limit price differs from durable intent")


_SDK_ORDER_STATES = {
    "accepted": OrderState.ACCEPTED,
    "pending_new": OrderState.ACCEPTED,
    "accepted_for_bidding": OrderState.ACCEPTED,
    "pending_review": OrderState.ACCEPTED,
    "new": OrderState.NEW,
    "partially_filled": OrderState.PARTIALLY_FILLED,
    "filled": OrderState.FILLED,
    "pending_cancel": OrderState.CANCEL_PENDING,
    "canceled": OrderState.CANCELED,
    "pending_replace": OrderState.REPLACE_PENDING,
    "replaced": OrderState.REPLACED,
    "rejected": OrderState.REJECTED,
    "expired": OrderState.EXPIRED,
    "done_for_day": OrderState.DONE_FOR_DAY,
    "calculated": OrderState.DONE_FOR_DAY,
    "suspended": OrderState.SUSPENDED,
    "stopped": OrderState.SUSPENDED,
    "held": OrderState.SUSPENDED,
}


def _sdk_order_to_broker_order(payload: object) -> BrokerOrder:
    status = _sdk_text(payload, "status").lower()
    if status not in _SDK_ORDER_STATES:
        raise BrokerError("paper broker returned an unsupported order state")
    qty_raw = _sdk_field(payload, "qty")
    notional_raw = _sdk_field(payload, "notional")
    quantity = None
    notional = None
    if notional_raw not in (None, ""):
        notional = _sdk_decimal(notional_raw, "notional")
    elif qty_raw not in (None, ""):
        quantity = _sdk_decimal(qty_raw, "qty")
    updated_raw = (
        _sdk_field(payload, "updated_at")
        or _sdk_field(payload, "submitted_at")
        or _sdk_field(payload, "created_at")
    )
    average_raw = _sdk_field(payload, "filled_avg_price")
    return BrokerOrder(
        client_order_id=_sdk_text(payload, "client_order_id"),
        broker_order_id=str(_sdk_field(payload, "id") or ""),
        symbol=_sdk_text(payload, "symbol"),
        side=OrderSide(_sdk_text(payload, "side").lower()),
        state=_SDK_ORDER_STATES[status],
        updated_at_utc=_sdk_timestamp(updated_raw),
        quantity=quantity,
        notional=notional,
        filled_quantity=_sdk_decimal(
            _sdk_field(payload, "filled_qty") or "0",
            "filled_qty",
            zero=True,
        ),
        average_fill_price=(
            None
            if average_raw in (None, "")
            else _sdk_decimal(average_raw, "filled_avg_price")
        ),
    )


def _sdk_origin(client: object) -> str:
    raw = getattr(client, "_base_url", None)
    raw = raw.value if hasattr(raw, "value") else raw
    if not isinstance(raw, str):
        raise ConfigurationError("paper SDK client did not expose a fixed origin")
    return validate_paper_host(raw.rstrip("/"))


def _require_fixed_paper_sdk(client: object) -> None:
    if _sdk_origin(client) != PAPER_TRADING_HOST:
        raise ConfigurationError("paper SDK client origin is not fixed to paper")
    if getattr(client, "_sandbox", None) is not True:
        raise ConfigurationError("paper SDK client sandbox flag is not enabled")
    if getattr(client, "_retry", None) != 0:
        raise ConfigurationError("paper SDK automatic mutation retries are not disabled")
    if getattr(client, "_retry_codes", None) not in ([], ()):
        raise ConfigurationError("paper SDK mutation retry codes are not disabled")
    session = getattr(client, "_session", None)
    if type(session) is not _FixedPaperSdkSession:
        raise ConfigurationError("paper SDK fixed session is not installed")
    delegate = session._delegate
    if (
        not callable(getattr(delegate, "request", None))
        or getattr(delegate, "trust_env", None) is not False
        or getattr(delegate, "proxies", None) != {}
        or not 0 < session._timeout_seconds <= 30
    ):
        raise ConfigurationError("paper SDK fixed session was modified")


class _FixedPaperSdkSession:
    """Force timeout, no redirects/proxies, and exact origin on SDK calls."""

    def __init__(self, delegate: object, timeout_seconds: float) -> None:
        request = getattr(delegate, "request", None)
        if not callable(request):
            raise ConfigurationError("paper SDK client session is invalid")
        self._delegate = delegate
        self._timeout_seconds = timeout_seconds
        if hasattr(delegate, "trust_env"):
            delegate.trust_env = False
        if hasattr(delegate, "proxies"):
            delegate.proxies = {}

    def request(self, method: str, url: str, **kwargs: object) -> object:
        parsed = urllib.parse.urlsplit(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        if (
            origin != PAPER_TRADING_HOST
            or parsed.username
            or parsed.password
            or not parsed.path.startswith("/v2/")
        ):
            raise BrokerError("paper SDK request escaped the fixed origin")
        kwargs["allow_redirects"] = False
        kwargs["timeout"] = self._timeout_seconds
        kwargs["proxies"] = {}
        return self._delegate.request(method, url, **kwargs)


def _sdk_error_status(exc: BaseException) -> int | None:
    try:
        status = getattr(exc, "status_code", None)
    except Exception:
        return None
    return status if isinstance(status, int) and not isinstance(status, bool) else None


def _raise_sdk_mutation_error(exc: BaseException, action: str) -> None:
    status = _sdk_error_status(exc)
    if status in {404, 409, 422, 429} or (status is not None and status >= 500):
        raise BrokerSubmissionUnknown(
            f"paper broker {action} outcome is unknown"
        ) from None
    if status is not None:
        raise BrokerError(
            f"paper broker rejected {action} (HTTP {status})"
        ) from None
    raise BrokerSubmissionUnknown(f"paper broker {action} outcome is unknown") from None


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


@runtime_checkable
class PaperBroker(Protocol):
    @property
    def trading_host(self) -> str: ...

    def get_account(self) -> AccountSnapshot: ...

    def get_clock(self) -> BrokerClock: ...

    def get_asset(self, symbol: str) -> AssetSnapshot: ...

    def get_order_by_client_order_id(self, client_order_id: str) -> BrokerOrder | None: ...

    def list_open_orders(self) -> tuple[BrokerOrder, ...]: ...

    def list_positions(self) -> tuple[PositionSnapshot, ...]: ...

    def submit_order(
        self, intent: OrderIntent, *, dispatch_proof: str
    ) -> BrokerOrder: ...

    def cancel_order(
        self, client_order_id: str, *, dispatch_proof: str
    ) -> BrokerOrder: ...


class EndpointGuardedBroker:
    """Defense-in-depth wrapper that has no live or arbitrary-host mode."""

    def __init__(self, delegate: PaperBroker) -> None:
        self._delegate = delegate
        self._dispatch_guard: Callable[[str, str, str], bool] | None = None
        self._assert_safe_transport()

    def bind_dispatch_guard(
        self, guard: Callable[[str, str, str], bool]
    ) -> None:
        """Bind the executor's final durable proof consumer exactly once."""

        if self._dispatch_guard is not None:
            raise ConfigurationError("paper broker dispatch guard is already bound")
        self._dispatch_guard = guard

    def require_executor_authority_binding(
        self, *, store: CoreStore, lease: SQLiteLease
    ) -> None:
        """Require the concrete SDK sink to share the executor's exact fence."""

        if type(self._delegate) is AlpacaPaperExecutionAdapter and (
            self._delegate._lease is not lease
            or self._delegate._safety_guard.store is not store
            or lease.store is not store
        ):
            raise ConfigurationError(
                "paper adapter and executor authority binding differs"
            )

    @property
    def trading_host(self) -> str:
        self._assert_safe_transport()
        return PAPER_TRADING_HOST

    def _assert_safe_transport(self) -> None:
        validate_paper_host(self._delegate.trading_host)
        # Supported adapters must expose these controls explicitly if present.
        # Any configured redirect mechanism is rejected rather than inspected
        # or normalized into a supposedly safe value.
        for name in ("url_" + "override", "proxy", "proxies"):
            value = getattr(self._delegate, name, None)
            if value not in (None, "", {}, ()):  # pragma: no branch - tiny fixed set
                raise ConfigurationError(f"broker {name} is forbidden")

    def get_account(self) -> AccountSnapshot:
        self._assert_safe_transport()
        return self._delegate.get_account()

    def get_clock(self) -> BrokerClock:
        self._assert_safe_transport()
        return self._delegate.get_clock()

    def get_asset(self, symbol: str) -> AssetSnapshot:
        self._assert_safe_transport()
        return self._delegate.get_asset(symbol)

    def get_order_by_client_order_id(self, client_order_id: str) -> BrokerOrder | None:
        self._assert_safe_transport()
        return self._delegate.get_order_by_client_order_id(client_order_id)

    def list_open_orders(self) -> tuple[BrokerOrder, ...]:
        self._assert_safe_transport()
        return self._delegate.list_open_orders()

    def list_positions(self) -> tuple[PositionSnapshot, ...]:
        self._assert_safe_transport()
        return self._delegate.list_positions()

    def submit_order(
        self, intent: OrderIntent, *, dispatch_proof: str
    ) -> BrokerOrder:
        self._assert_safe_transport()
        if type(self._delegate) is not AlpacaPaperExecutionAdapter:
            if self._dispatch_guard is None or not self._dispatch_guard(
                dispatch_proof, intent.intent_id, "submit"
            ):
                raise BrokerError("durable executor dispatch proof is invalid or expired")
        return self._delegate.submit_order(intent, dispatch_proof=dispatch_proof)

    def cancel_order(
        self, client_order_id: str, *, dispatch_proof: str
    ) -> BrokerOrder:
        self._assert_safe_transport()
        if type(self._delegate) is not AlpacaPaperExecutionAdapter:
            if self._dispatch_guard is None or not self._dispatch_guard(
                dispatch_proof, client_order_id, "cancel"
            ):
                raise BrokerError("durable executor dispatch proof is invalid or expired")
        return self._delegate.cancel_order(
            client_order_id, dispatch_proof=dispatch_proof
        )

    def rotate_autonomous_session_arm(
        self,
        current_token: PaperArmToken,
        new_token: PaperArmToken,
    ) -> None:
        """Adopt one already-durable same-session capability rotation."""

        self._assert_safe_transport()
        rotate = getattr(self._delegate, "rotate_autonomous_session_arm", None)
        if not callable(rotate):
            raise BrokerError("paper adapter does not support bounded session rotation")
        rotate(current_token, new_token)


class AlpacaPaperPreflightClient:
    """Lazy, fixed-origin, read-only Alpaca paper REST client.

    Construction performs no network I/O.  The transport disables environment
    proxies and redirects, uses the platform TLS verifier, accepts no base URL,
    and never includes response bodies or credential values in exceptions.
    """

    _MAX_RESPONSE_BYTES = 2 * 1024 * 1024

    def __init__(
        self,
        *,
        api_key: str,
        secret_key: str,
        timeout_seconds: float = 10.0,
    ) -> None:
        _require_credentialed_clients_enabled()
        if not isinstance(api_key, str) or not api_key:
            raise ValueError("paper API key is required")
        if not isinstance(secret_key, str) or not secret_key:
            raise ValueError("paper API secret is required")
        if not isinstance(timeout_seconds, (int, float)) or not 0 < timeout_seconds <= 30:
            raise ValueError("timeout_seconds must be in (0, 30]")
        self._api_key = api_key
        self._secret_key = secret_key
        self._timeout_seconds = float(timeout_seconds)
        context = ssl.create_default_context()
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirectHandler(),
            urllib.request.HTTPSHandler(context=context),
        )

    def __repr__(self) -> str:
        return "AlpacaPaperPreflightClient(host='https://paper-api.alpaca.markets', credentials='[REDACTED]')"

    @property
    def trading_host(self) -> str:
        return PAPER_TRADING_HOST

    def get_account(self) -> AccountSnapshot:
        payload = self._read_json("/v2/account")
        if not isinstance(payload, dict):
            raise BrokerError("paper broker returned an invalid account response")
        try:
            return AccountSnapshot(
                account_id=self._required_text(payload, "id"),
                status=self._required_text(payload, "status").upper(),
                equity=self._decimal(payload.get("equity"), "equity", zero=True),
                last_equity=self._decimal(
                    payload.get("last_equity"), "last_equity", zero=True
                ),
                buying_power=self._decimal(
                    payload.get("buying_power"), "buying_power", zero=True
                ),
                cash=self._decimal(payload.get("cash"), "cash", zero=True),
                trading_blocked=self._required_bool(payload, "trading_blocked"),
                account_blocked=self._optional_bool(payload, "account_blocked"),
                observed_at_utc=utc_now(),
            )
        except (TypeError, ValueError):
            raise BrokerError("paper broker returned inconsistent account state") from None

    def get_clock(self) -> BrokerClock:
        payload = self._read_json("/v2/clock")
        if not isinstance(payload, dict) or not isinstance(payload.get("is_open"), bool):
            raise BrokerError("paper broker returned an invalid clock response")
        return BrokerClock(
            timestamp_utc=self._timestamp(payload.get("timestamp")),
            is_open=payload["is_open"],
            next_open_utc=self._timestamp(payload.get("next_open")),
            next_close_utc=self._timestamp(payload.get("next_close")),
        )

    def get_asset(self, symbol: str) -> AssetSnapshot:
        normalized = require_symbol(symbol)
        encoded = urllib.parse.quote(normalized, safe="")
        payload = self._read_json("/v2/assets/" + encoded)
        if not isinstance(payload, dict):
            raise BrokerError("paper broker returned an invalid asset response")
        tradable = payload.get("tradable")
        fractionable = payload.get("fractionable")
        if not isinstance(tradable, bool) or not isinstance(fractionable, bool):
            raise BrokerError("paper broker returned invalid asset capability flags")
        asset_class = payload.get("class") or payload.get("asset_class")
        if not isinstance(asset_class, str) or not asset_class:
            raise BrokerError("paper broker response is missing asset class")
        returned_symbol = self._required_text(payload, "symbol")
        if returned_symbol != normalized:
            raise BrokerError("paper broker asset response does not match the request")
        if asset_class != "us_equity":
            raise BrokerError("paper broker asset class is not permitted")
        return AssetSnapshot(
            symbol=returned_symbol,
            asset_class=asset_class,
            status=self._required_text(payload, "status"),
            tradable=tradable,
            fractionable=fractionable,
            observed_at_utc=utc_now(),
            is_etf=normalized in PAPER_SYMBOL_UNIVERSE,
            is_leveraged=normalized not in PAPER_SYMBOL_UNIVERSE,
        )

    def get_order_by_client_order_id(self, client_order_id: str) -> BrokerOrder | None:
        if not isinstance(client_order_id, str) or not client_order_id:
            raise ValueError("client_order_id cannot be blank")
        encoded = urllib.parse.urlencode({"client_order_id": client_order_id})
        payload = self._read_json(
            "/v2/orders:by_client_order_id?" + encoded,
            allow_not_found=True,
        )
        if payload is None:
            return None
        if not isinstance(payload, dict):
            raise BrokerError("paper broker returned an invalid order response")
        return self._parse_order(payload)

    def list_open_orders(self) -> tuple[BrokerOrder, ...]:
        query = urllib.parse.urlencode(
            {"status": "open", "limit": "500", "direction": "asc"}
        )
        payload = self._read_json("/v2/orders?" + query)
        if not isinstance(payload, list):
            raise BrokerError("paper broker returned an invalid open-order response")
        if any(not isinstance(item, dict) for item in payload):
            raise BrokerError("paper broker returned a malformed open order")
        return tuple(self._parse_order(item) for item in payload)

    def list_positions(self) -> tuple[PositionSnapshot, ...]:
        payload = self._read_json("/v2/positions")
        if not isinstance(payload, list):
            raise BrokerError("paper broker returned an invalid positions response")
        observed = utc_now()
        positions: list[PositionSnapshot] = []
        for item in payload:
            if not isinstance(item, dict):
                raise BrokerError("paper broker returned a malformed position")
            positions.append(
                PositionSnapshot(
                    symbol=self._required_text(item, "symbol"),
                    quantity=self._decimal(item.get("qty"), "qty"),
                    observed_at_utc=observed,
                    market_value=self._decimal(
                        item.get("market_value"), "market_value", zero=True
                    ),
                    unrealized_intraday_pnl=self._signed_decimal(
                        item.get("unrealized_intraday_pl"),
                        "unrealized_intraday_pl",
                    ),
                )
            )
        return tuple(positions)

    def _read_json(
        self,
        path_and_query: str,
        *,
        allow_not_found: bool = False,
    ) -> object | None:
        if not path_and_query.startswith("/v2/"):
            raise BrokerError("paper broker path is outside the fixed API namespace")
        url = PAPER_TRADING_HOST + path_and_query
        parsed = urllib.parse.urlsplit(url)
        if (
            f"{parsed.scheme}://{parsed.netloc}" != PAPER_TRADING_HOST
            or parsed.username
            or parsed.password
        ):
            raise BrokerError("paper broker request escaped the fixed origin")
        request = urllib.request.Request(
            url,
            data=None,
            method="GET",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "APCA-API-KEY-ID": self._api_key,
                "APCA-API-SECRET-KEY": self._secret_key,
                "User-Agent": "alpaca-adaptive-bot-v4",
            },
        )
        try:
            with self._opener.open(request, timeout=self._timeout_seconds) as response:
                final = urllib.parse.urlsplit(response.geturl())
                if f"{final.scheme}://{final.netloc}" != PAPER_TRADING_HOST:
                    raise BrokerError("paper broker response origin changed")
                raw = response.read(self._MAX_RESPONSE_BYTES + 1)
                if len(raw) > self._MAX_RESPONSE_BYTES:
                    raise BrokerError("paper broker response exceeded its size bound")
        except urllib.error.HTTPError as exc:
            # Do not expose response bodies, headers, or credential-bearing
            # request objects.  A mutating 5xx/redirect/429 is uncertain.
            if allow_not_found and exc.code == 404:
                return None
            raise BrokerError(f"paper broker rejected request (HTTP {exc.code})") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise BrokerError("paper broker read failed") from None
        if not raw:
            raise BrokerError("paper broker returned an empty response")
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise BrokerError("paper broker returned invalid JSON") from None

    def _parse_order(self, payload: dict[str, object]) -> BrokerOrder:
        status_raw = self._required_text(payload, "status").lower()
        state_map = {
            "accepted": OrderState.ACCEPTED,
            "pending_new": OrderState.ACCEPTED,
            "accepted_for_bidding": OrderState.ACCEPTED,
            "new": OrderState.NEW,
            "partially_filled": OrderState.PARTIALLY_FILLED,
            "filled": OrderState.FILLED,
            "pending_cancel": OrderState.CANCEL_PENDING,
            "canceled": OrderState.CANCELED,
            "pending_replace": OrderState.REPLACE_PENDING,
            "replaced": OrderState.REPLACED,
            "rejected": OrderState.REJECTED,
            "expired": OrderState.EXPIRED,
            "done_for_day": OrderState.DONE_FOR_DAY,
            "suspended": OrderState.SUSPENDED,
            "stopped": OrderState.SUSPENDED,
        }
        if status_raw not in state_map:
            raise BrokerError("paper broker returned an unsupported order state")
        qty_raw = payload.get("qty")
        notional_raw = payload.get("notional")
        quantity = None
        notional = None
        if notional_raw not in (None, ""):
            notional = self._decimal(notional_raw, "notional")
        elif qty_raw not in (None, ""):
            quantity = self._decimal(qty_raw, "qty")
        updated_raw = (
            payload.get("updated_at")
            or payload.get("submitted_at")
            or payload.get("created_at")
        )
        updated = self._timestamp(updated_raw)
        average_raw = payload.get("filled_avg_price")
        return BrokerOrder(
            client_order_id=self._required_text(payload, "client_order_id"),
            broker_order_id=self._required_text(payload, "id"),
            symbol=self._required_text(payload, "symbol"),
            side=OrderSide(self._required_text(payload, "side").lower()),
            state=state_map[status_raw],
            updated_at_utc=updated,
            quantity=quantity,
            notional=notional,
            filled_quantity=self._decimal(
                payload.get("filled_qty", "0"), "filled_qty", zero=True
            ),
            average_fill_price=(
                None
                if average_raw in (None, "")
                else self._decimal(average_raw, "filled_avg_price")
            ),
        )

    @staticmethod
    def _required_text(payload: dict[str, object], key: str) -> str:
        value = payload.get(key)
        if not isinstance(value, str) or not value.strip():
            raise BrokerError(f"paper broker response is missing {key}")
        return value.strip()

    @staticmethod
    def _required_bool(payload: dict[str, object], key: str) -> bool:
        value = payload.get(key)
        if not isinstance(value, bool):
            raise BrokerError(f"paper broker response is missing valid {key}")
        return value

    @staticmethod
    def _optional_bool(payload: dict[str, object], key: str) -> bool | None:
        if key not in payload or payload[key] is None:
            return None
        value = payload[key]
        if not isinstance(value, bool):
            raise BrokerError(f"paper broker returned invalid {key}")
        return value

    @staticmethod
    def _decimal(value: object, name: str, *, zero: bool = False) -> Decimal:
        try:
            return finite_decimal(
                value, name, nonnegative=zero, positive=not zero  # type: ignore[arg-type]
            )
        except (TypeError, ValueError):
            raise BrokerError(f"paper broker returned invalid {name}") from None

    @staticmethod
    def _signed_decimal(value: object, name: str) -> Decimal:
        try:
            return finite_decimal(value, name)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            raise BrokerError(f"paper broker returned invalid {name}") from None

    @staticmethod
    def _timestamp(value: object) -> datetime:
        if not isinstance(value, str) or not value:
            raise BrokerError("paper broker response is missing an order timestamp")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise BrokerError("paper broker returned an invalid order timestamp") from None
        if parsed.tzinfo is None:
            raise BrokerError("paper broker returned a timezone-naive order timestamp")
        return parsed.astimezone(timezone.utc)


class AlpacaPaperExecutionAdapter(AlpacaPaperPreflightClient):
    """Guarded alpaca-py paper adapter available only through the armed factory.

    The recovered implementation proved the ``TradingClient`` +
    ``MarketOrderRequest`` submission path.  V4 keeps that broker plumbing but
    places its lease, arm, durable intent, ownership, and one-use dispatch proof
    ahead of every SDK mutation.
    """

    def __init__(
        self,
        *,
        api_key: str,
        secret_key: str,
        safety_guard: PaperSafetyGuard,
        lease: SQLiteLease,
        arm_token: PaperArmToken,
        timeout_seconds: float,
        _construction_token: object,
    ) -> None:
        _require_credentialed_clients_enabled()
        if _construction_token is not _ADAPTER_CONSTRUCTION_TOKEN:
            raise ConfigurationError(
                "paper execution adapter must be created by the armed factory"
            )
        super().__init__(
            api_key=api_key,
            secret_key=secret_key,
            timeout_seconds=timeout_seconds,
        )
        # Lazy import keeps ordinary module imports free of any order-capable
        # client construction.  There is deliberately no caller-supplied paper
        # flag or endpoint.  The SDK's override is explicitly disabled.
        _require_supported_alpaca_sdk()
        from alpaca.trading.client import TradingClient

        trading_client = TradingClient(
            api_key,
            secret_key,
            paper=True,
            raw_data=False,
            url_override=None,
        )
        # The SDK otherwise retries HTTP 429 responses.  A mutating request is
        # never retried below this adapter; ambiguous outcomes reconcile by the
        # deterministic client order ID instead.
        trading_client._retry = 0  # type: ignore[attr-defined]
        trading_client._retry_codes = []  # type: ignore[attr-defined]
        trading_client._session = _FixedPaperSdkSession(  # type: ignore[attr-defined]
            trading_client._session,  # type: ignore[attr-defined]
            timeout_seconds,
        )
        _require_fixed_paper_sdk(trading_client)
        self._safety_guard = safety_guard
        self._lease = lease
        self._arm_token = arm_token
        self._trading_client = trading_client

    def __repr__(self) -> str:
        return "AlpacaPaperExecutionAdapter(host='https://paper-api.alpaca.markets', credentials='[REDACTED]')"

    def rotate_autonomous_session_arm(
        self,
        current_token: PaperArmToken,
        new_token: PaperArmToken,
    ) -> None:
        """Adopt a storage-atomic, same-run paper capability rotation."""

        self._lease.require_held()
        if self._safety_guard.store.is_frozen:
            raise BrokerError("paper execution is frozen")
        if not secrets.compare_digest(
            self._arm_token.value, current_token.value
        ):
            raise BrokerError("current paper capability differs from adapter authority")
        config = self._safety_guard.config
        account_id = config.expected_account_id
        now = self._safety_guard.arm_tokens.clock()
        current_record = self._safety_guard.store.get_arm_token_record(
            current_token.value
        )
        if (
            account_id is None
            or current_record is None
            or current_record["revoked_at_utc"] != new_token.issued_at_utc
            or new_token.run_id != current_token.run_id
            or new_token.account_hash != current_token.account_hash
            or new_token.profile is not current_token.profile
            or new_token.expires_at_utc - new_token.issued_at_utc
            > timedelta(minutes=30)
            or not self._safety_guard.arm_tokens.validate(
                new_token,
                run_id=current_token.run_id,
                account_id=account_id,
                profile=config.profile,
                now_utc=now,
            )
        ):
            raise BrokerError("rotated paper capability binding is invalid")
        self._arm_token = new_token

    def get_order_by_client_order_id(self, client_order_id: str) -> BrokerOrder | None:
        if not isinstance(client_order_id, str) or not client_order_id:
            raise ValueError("client_order_id cannot be blank")
        _require_fixed_paper_sdk(self._trading_client)
        try:
            payload = self._trading_client.get_order_by_client_id(client_order_id)
        except Exception as exc:
            if _sdk_error_status(exc) == 404:
                return None
            raise BrokerError("paper broker order lookup failed") from None
        try:
            return _sdk_order_to_broker_order(payload)
        except (BrokerError, TypeError, ValueError):
            raise BrokerError("paper broker returned an invalid order response") from None

    def submit_order(
        self, intent: OrderIntent, *, dispatch_proof: str
    ) -> BrokerOrder:
        _require_fixed_paper_sdk(self._trading_client)
        self._require_submit_authority(intent)
        sdk_request = _sdk_order_request(intent)
        self._consume_dispatch_authority(
            intent_id=intent.intent_id,
            action="submit",
            dispatch_proof=dispatch_proof,
            require_unfrozen_entry=(intent.purpose is OrderPurpose.ENTRY),
        )
        try:
            payload = self._trading_client.submit_order(sdk_request)
        except BrokerError:
            raise
        except Exception as exc:
            _raise_sdk_mutation_error(exc, "submit")
        try:
            broker_order = _sdk_order_to_broker_order(payload)
        except (BrokerError, TypeError, ValueError):
            raise BrokerSubmissionUnknown("paper broker returned an invalid submit response")
        if (
            broker_order.client_order_id != intent.client_order_id
            or broker_order.symbol != intent.symbol
            or broker_order.side is not intent.side
        ):
            raise BrokerSubmissionUnknown("paper broker submit identity is ambiguous")
        return broker_order

    def cancel_order(
        self, client_order_id: str, *, dispatch_proof: str
    ) -> BrokerOrder:
        if not is_owned_client_order_id(client_order_id):
            raise BrokerError("refusing to cancel an order outside the AAB4 namespace")
        _require_fixed_paper_sdk(self._trading_client)
        intent_id = self._require_cancel_authority(client_order_id)
        stored = self._safety_guard.store.get_intent(intent_id)
        if stored is None or stored.broker_order_id is None:
            raise BrokerError("paper cancellation has no durable broker order id")
        current = self.get_order_by_client_order_id(client_order_id)
        if current is None:
            raise BrokerOrderNotFound("owned paper order was not found")
        if (
            current.broker_order_id != stored.broker_order_id
            or current.symbol != stored.intent.symbol
            or current.side is not stored.intent.side
        ):
            raise BrokerError("paper cancellation identity differs from durable intent")
        self._consume_dispatch_authority(
            intent_id=intent_id,
            action="cancel",
            dispatch_proof=dispatch_proof,
            require_unfrozen_entry=False,
        )
        try:
            self._trading_client.cancel_order_by_id(stored.broker_order_id)
        except BrokerError:
            raise
        except Exception as exc:
            _raise_sdk_mutation_error(exc, "cancel")
        return replace(
            current,
            state=OrderState.CANCEL_PENDING,
            updated_at_utc=utc_now(),
        )

    def _require_submit_authority(self, intent: OrderIntent) -> None:
        self._lease.require_held()
        stored = self._safety_guard.store.get_intent(intent.intent_id)
        emergency_cleanup = bool(
            stored is not None
            and stored.intent.purpose is OrderPurpose.EXIT
            and stored.approval_snapshot.get("emergency_cleanup") is True
        )
        if self._safety_guard.store.is_frozen and not emergency_cleanup:
            raise BrokerError("paper execution is frozen")
        config = self._safety_guard.config
        account_id = config.expected_account_id
        now = self._safety_guard.arm_tokens.clock()
        if account_id is None or (
            not emergency_cleanup
            and not self._safety_guard.arm_tokens.validate(
                self._arm_token,
                run_id=intent.run_id,
                account_id=account_id,
                profile=config.profile,
                now_utc=now,
            )
        ):
            raise BrokerError("paper mutation capability is invalid or expired")
        if (
            stored is None
            or stored.intent != intent
            or stored.state is not OrderState.SUBMITTING
            or stored.submission_attempts < 1
        ):
            raise BrokerError("order is outside the durable executor authority")

    def _require_cancel_authority(self, client_order_id: str) -> str:
        self._lease.require_held()
        stored = self._safety_guard.store.get_intent_by_client_order_id(
            client_order_id
        )
        if stored is None or stored.state is not OrderState.CANCEL_PENDING:
            raise BrokerError("cancel is outside the durable executor authority")
        return stored.intent.intent_id

    def _consume_dispatch_authority(
        self,
        *,
        intent_id: str,
        action: str,
        dispatch_proof: str,
        require_unfrozen_entry: bool,
    ) -> None:
        if action not in {"submit", "cancel"}:
            raise BrokerError("paper mutation action is invalid")
        _require_fixed_paper_sdk(self._trading_client)
        try:
            consumed = self._safety_guard.store._consume_dispatch_proof(
                dispatch_proof,
                intent_id=intent_id,
                action=action,
                clock=self._safety_guard.arm_tokens.clock,
                required_lease_name=self._lease.name,
                required_lease_owner_id=self._lease.owner_id,
                required_lease_acquisition_token=(
                    self._lease._authority_acquisition_token()
                ),
                require_unfrozen_entry=require_unfrozen_entry,
            )
        except (StorageError, sqlite3.Error):
            consumed = False
        if not consumed:
            raise BrokerError("durable executor dispatch proof is invalid or expired")

_FROZEN_CLEANUP_STATES = frozenset(
    {
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.REPLACED,
        OrderState.SUSPENDED,
        OrderState.CANCEL_PENDING,
    }
)


def _frozen_durable_cleanup_authority(store: CoreStore) -> bool:
    """A frozen ledger still holding working orders or owned quantity."""

    return store.is_frozen and any(
        stored.state in _FROZEN_CLEANUP_STATES
        or store.owned_quantity(stored.intent.run_id, stored.intent.symbol) > 0
        for stored in store.list_intents()
    )


def _terminal_flat_ledger(store: CoreStore) -> bool:
    """A non-empty ledger, every intent terminal, no owned quantity left.

    An empty ledger stays unauthorized: with nothing ever persisted there is
    no recovery lifecycle to complete.
    """

    intents = tuple(store.list_intents())
    if not intents:
        return False
    return not any(
        stored.state not in TERMINAL_ORDER_STATES
        or store.owned_quantity(stored.intent.run_id, stored.intent.symbol) > 0
        for stored in intents
    )


def _mutation_factory_authorized(
    *, arm_is_valid: bool, store: CoreStore
) -> bool:
    """Admit a current arm, frozen owner cleanup, or terminal-flat recovery.

    The terminal-flat basis exists because owner-scoped recovery completion
    (verified-flat safe-disable) runs through this factory: without it the
    controller deadlocks in OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED once
    the account is already flat, since no arm token is obtainable on the
    recovery path and the cleanup basis requires something left to clean
    (observed frozen 2026-07-28/29 and unfrozen 2026-07-29/30).  It grants
    no mutation capability: every submit, cancel, and emergency-cleanup path
    independently re-validates the arm token or requires a positive proven
    owned quantity, both absent by construction in this state.
    """

    return (
        arm_is_valid
        or _frozen_durable_cleanup_authority(store)
        or _terminal_flat_ledger(store)
    )


def _require_render_broker_boundary(
    *,
    safety_guard: PaperSafetyGuard | None,
    render_recovery_only: bool,
) -> None:
    """Reject Render broker construction before any credentialed client exists."""

    from .render_host_contract import is_render_background_worker

    if not is_render_background_worker():
        return
    from .render_host_contract import RENDER_STATE_ROOT
    from .render_worker import require_bootstrap_approval
    from .render_shutdown import (
        render_shutdown_requested,
        require_render_shutdown_fence,
    )

    if render_shutdown_requested():
        raise ConfigurationError("Render shutdown forbids new broker construction")
    try:
        require_bootstrap_approval()
    except Exception:
        raise ConfigurationError(
            "Render owner bootstrap approval is required for broker mutation"
        ) from None
    try:
        shutdown_fence = require_render_shutdown_fence(RENDER_STATE_ROOT)
    except Exception:
        raise ConfigurationError(
            "Render shutdown reconciliation evidence did not verify"
        ) from None
    if shutdown_fence is not None and not (
        render_recovery_only
        and safety_guard is not None
        and _frozen_durable_cleanup_authority(safety_guard.store)
    ):
        raise ConfigurationError(
            "Render shutdown requires owner-scoped recovery before broker entry"
        )


def create_armed_paper_broker(
    *,
    api_key: str,
    secret_key: str,
    safety_guard: PaperSafetyGuard,
    lease: SQLiteLease,
    arm_token: PaperArmToken,
    credentials_rotated: str,
    timeout_seconds: float = 10.0,
    render_recovery_only: bool = False,
) -> EndpointGuardedBroker:
    """Create the sole credentialed mutation transport after all capabilities pass."""

    _require_render_broker_boundary(
        safety_guard=safety_guard,
        render_recovery_only=render_recovery_only,
    )
    _require_credentialed_clients_enabled()
    _require_credentials_rotated(credentials_rotated)
    if safety_guard.config.mode is not RuntimeMode.PAPER_ARMED:
        raise ConfigurationError("credentialed mutation requires paper_armed mode")
    if lease.store is not safety_guard.store:
        raise ConfigurationError("lease and safety guard must share one durable store")
    lease.require_held()
    account_id = safety_guard.config.expected_account_id
    if account_id is None:
        raise ConfigurationError("credentialed mutation requires an account binding")
    safety_guard.enrollment.require_binding(
        account_id,
        dedicated_required=safety_guard.config.profile.value
        in {"canary", "bounded_champion", "swing"},
    )
    arm_is_valid = safety_guard.arm_tokens.validate(
        arm_token,
        run_id=arm_token.run_id,
        account_id=account_id,
        profile=safety_guard.config.profile,
        now_utc=safety_guard.arm_tokens.clock(),
    )
    if not _mutation_factory_authorized(
        arm_is_valid=arm_is_valid,
        store=safety_guard.store,
    ):
        raise ConfigurationError(
            "a current arm capability or frozen durable cleanup ledger is required"
        )
    delegate = AlpacaPaperExecutionAdapter(
        api_key=api_key,
        secret_key=secret_key,
        safety_guard=safety_guard,
        lease=lease,
        arm_token=arm_token,
        timeout_seconds=timeout_seconds,
        _construction_token=_ADAPTER_CONSTRUCTION_TOKEN,
    )
    return EndpointGuardedBroker(delegate)


class FakeBroker:
    """In-memory, network-free contract fake for execution and recovery tests."""

    def __init__(
        self,
        *,
        account_id: str = "paper-test-account",
        equity: Decimal = Decimal("100000"),
        last_equity: Decimal | None = None,
        buying_power: Decimal = Decimal("100000"),
        cash: Decimal = Decimal("100000"),
        trading_blocked: bool = False,
        account_blocked: bool | None = False,
        clock=utc_now,
    ) -> None:
        if not isinstance(account_id, str) or not account_id:
            raise ValueError("account_id cannot be blank")
        self._account_id = account_id
        self._equity = finite_decimal(equity, "equity", nonnegative=True)
        self._last_equity = finite_decimal(
            equity if last_equity is None else last_equity,
            "last_equity",
            nonnegative=True,
        )
        self._buying_power = finite_decimal(
            buying_power, "buying_power", nonnegative=True
        )
        self._cash = finite_decimal(cash, "cash", nonnegative=True)
        if not isinstance(trading_blocked, bool):
            raise TypeError("trading_blocked must be a boolean")
        if account_blocked is not None and not isinstance(account_blocked, bool):
            raise TypeError("account_blocked must be a boolean when present")
        self.trading_blocked = trading_blocked
        self.account_blocked = account_blocked
        self._clock = clock
        self._orders: dict[str, BrokerOrder] = {}
        self._positions: dict[str, Decimal] = {}
        self._position_marks: dict[str, Decimal] = {}
        self._position_unrealized_intraday_pnl: dict[str, Decimal] = {}
        self._unknown_after_accept_once: set[str] = set()
        self._unknown_before_accept_once: set[str] = set()
        self._unknown_fired: set[str] = set()
        self.lookup_history: list[str] = []
        self.submission_history: list[str] = []
        self.cancel_history: list[str] = []
        self.account_status = "ACTIVE"
        now = self._clock()
        self.clock_is_open = True
        self.clock_next_open = now + timedelta(days=1)
        self.clock_next_close = now + timedelta(hours=6)
        self._assets: dict[str, AssetSnapshot] = {}
        for symbol in ("SPY", "QQQ", "IWM", "DIA"):
            self._assets[symbol] = AssetSnapshot(
                symbol=symbol,
                asset_class="us_equity",
                status="active",
                tradable=True,
                fractionable=True,
                observed_at_utc=now,
                is_etf=True,
                is_leveraged=False,
            )

    @property
    def trading_host(self) -> str:
        return PAPER_TRADING_HOST

    def configure_unknown_once(
        self, client_order_id: str, *, accepted_by_broker: bool
    ) -> None:
        target = (
            self._unknown_after_accept_once
            if accepted_by_broker
            else self._unknown_before_accept_once
        )
        target.add(client_order_id)

    def get_account(self) -> AccountSnapshot:
        return AccountSnapshot(
            account_id=self._account_id,
            status=self.account_status,
            equity=self._equity,
            last_equity=self._last_equity,
            buying_power=self._buying_power,
            cash=self._cash,
            trading_blocked=self.trading_blocked,
            account_blocked=self.account_blocked,
            observed_at_utc=self._clock(),
        )

    def get_clock(self) -> BrokerClock:
        return BrokerClock(
            timestamp_utc=self._clock(),
            is_open=self.clock_is_open,
            next_open_utc=self.clock_next_open,
            next_close_utc=self.clock_next_close,
        )

    def get_asset(self, symbol: str) -> AssetSnapshot:
        normalized = require_symbol(symbol)
        try:
            return self._assets[normalized]
        except KeyError:
            raise BrokerError("asset is not present in the fake paper catalog") from None

    def set_asset(
        self,
        symbol: str,
        *,
        asset_class: str = "us_equity",
        status: str = "active",
        tradable: bool = True,
        fractionable: bool = True,
        is_etf: bool | None = None,
        is_leveraged: bool | None = None,
    ) -> AssetSnapshot:
        asset = AssetSnapshot(
            symbol=symbol,
            asset_class=asset_class,
            status=status,
            tradable=tradable,
            fractionable=fractionable,
            observed_at_utc=self._clock(),
            is_etf=(symbol in PAPER_SYMBOL_UNIVERSE if is_etf is None else is_etf),
            is_leveraged=(
                symbol not in PAPER_SYMBOL_UNIVERSE
                if is_leveraged is None
                else is_leveraged
            ),
        )
        self._assets[asset.symbol] = asset
        return asset

    def get_order_by_client_order_id(self, client_order_id: str) -> BrokerOrder | None:
        self.lookup_history.append(client_order_id)
        return self._orders.get(client_order_id)

    def list_open_orders(self) -> tuple[BrokerOrder, ...]:
        return tuple(
            order
            for order in self._orders.values()
            if order.state not in TERMINAL_ORDER_STATES
        )

    def list_positions(self) -> tuple[PositionSnapshot, ...]:
        now = self._clock()
        return tuple(
            PositionSnapshot(
                symbol,
                quantity,
                now,
                market_value=quantity
                * self._position_marks.get(symbol, Decimal("100")),
                unrealized_intraday_pnl=self._position_unrealized_intraday_pnl.get(
                    symbol, Decimal("0")
                ),
            )
            for symbol, quantity in sorted(self._positions.items())
            if quantity != 0
        )

    def submit_order(
        self, intent: OrderIntent, *, dispatch_proof: str
    ) -> BrokerOrder:
        if not isinstance(dispatch_proof, str) or not dispatch_proof:
            raise BrokerError("durable executor dispatch proof is required")
        client_id = intent.client_order_id
        self.submission_history.append(client_id)
        existing = self._orders.get(client_id)
        if existing is not None:
            return existing
        if (
            client_id in self._unknown_before_accept_once
            and client_id not in self._unknown_fired
        ):
            self._unknown_fired.add(client_id)
            raise BrokerSubmissionUnknown("submission outcome is unknown")
        now = self._clock()
        broker_id = "bo_" + stable_digest(client_id, 24)
        order = BrokerOrder(
            client_order_id=client_id,
            broker_order_id=broker_id,
            symbol=intent.symbol,
            side=intent.side,
            state=OrderState.NEW,
            updated_at_utc=now,
            quantity=intent.quantity,
            notional=intent.notional,
            run_id=intent.run_id,
        )
        self._orders[client_id] = order
        if (
            client_id in self._unknown_after_accept_once
            and client_id not in self._unknown_fired
        ):
            self._unknown_fired.add(client_id)
            raise BrokerSubmissionUnknown("broker accepted but response was lost")
        return order

    def cancel_order(
        self, client_order_id: str, *, dispatch_proof: str
    ) -> BrokerOrder:
        if not isinstance(dispatch_proof, str) or not dispatch_proof:
            raise BrokerError("durable executor dispatch proof is required")
        self.cancel_history.append(client_order_id)
        current = self._orders.get(client_order_id)
        if current is None:
            raise BrokerOrderNotFound("order was not found")
        if current.state in TERMINAL_ORDER_STATES:
            return current
        canceled = replace(
            current,
            state=OrderState.CANCELED,
            updated_at_utc=self._clock(),
        )
        self._orders[client_order_id] = canceled
        return canceled

    def fill_order(
        self,
        client_order_id: str,
        *,
        filled_quantity: Decimal,
        fill_price: Decimal,
        final: bool = True,
    ) -> BrokerOrder:
        current = self._orders.get(client_order_id)
        if current is None:
            raise BrokerOrderNotFound("order was not found")
        quantity = finite_decimal(filled_quantity, "filled_quantity", positive=True)
        price = finite_decimal(fill_price, "fill_price", positive=True)
        if current.quantity is not None and quantity > current.quantity:
            raise BrokerError("fill exceeds the submitted quantity")
        previous = current.filled_quantity
        if quantity < previous:
            raise BrokerError("cumulative fill quantity cannot decrease")
        delta = quantity - previous
        direction = delta if current.side is OrderSide.BUY else -delta
        self._positions[current.symbol] = self._positions.get(
            current.symbol, Decimal("0")
        ) + direction
        self._position_marks[current.symbol] = price
        self._position_unrealized_intraday_pnl.setdefault(current.symbol, Decimal("0"))
        updated = replace(
            current,
            state=OrderState.FILLED if final else OrderState.PARTIALLY_FILLED,
            filled_quantity=quantity,
            average_fill_price=price,
            updated_at_utc=self._clock(),
        )
        self._orders[client_order_id] = updated
        return updated

    def inject_external_order(
        self,
        *,
        client_order_id: str,
        symbol: str,
        side: OrderSide = OrderSide.BUY,
        quantity: Decimal = Decimal("1"),
    ) -> BrokerOrder:
        """Add unowned broker state to exercise startup conflict handling."""

        if client_order_id.startswith("AAB4:"):
            raise ValueError("external order must not use the bot namespace")
        order = BrokerOrder(
            client_order_id=client_order_id,
            broker_order_id="external_" + stable_digest(client_order_id, 16),
            symbol=require_symbol(symbol),
            side=side,
            state=OrderState.NEW,
            updated_at_utc=self._clock(),
            quantity=quantity,
        )
        self._orders[client_order_id] = order
        return order

    def inject_external_position(self, symbol: str, quantity: Decimal) -> None:
        normalized = require_symbol(symbol)
        self._positions[normalized] = finite_decimal(quantity, "quantity")
        self._position_marks.setdefault(normalized, Decimal("100"))
        self._position_unrealized_intraday_pnl.setdefault(normalized, Decimal("0"))
