"""Bounded, read-only Alpaca paper and IEX stream observers.

This module deliberately has no order mutation surface.  It constructs the
Alpaca SDK streams lazily, fixes them to the paper ``trade_updates`` endpoint
and the IEX stock-data feed, and emits only normalized records suitable for a
caller-owned lifecycle journal.

The production adapters are characterized against ``alpaca-py==0.43.5``.  A
small private SDK surface is used to put an absolute TTL around connection and
consumption; the exact version check makes that dependency explicit.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from importlib.metadata import PackageNotFoundError, version
import inspect
import math
import re
from typing import Any

from .config import PAPER_SYMBOL_UNIVERSE
from .domain import (
    BrokerOrder,
    OrderSide,
    OrderState,
    finite_decimal,
    require_symbol,
    require_utc,
    stable_digest,
)


ALPACA_PY_STREAM_VERSION = "0.43.5"
PAPER_TRADE_UPDATES_ENDPOINT = "wss://paper-api.alpaca.markets/stream"
IEX_MARKET_DATA_ENDPOINT = "wss://stream.data.alpaca.markets/v2/iex"
IEX_FEED = "iex"
MAX_STREAM_TTL_SECONDS = 60.0
MAX_STREAM_RECONNECTS = 5


class PaperStreamError(RuntimeError):
    """Base error for the paper-only observation boundary."""


class PaperStreamConfigurationError(PaperStreamError):
    """The stream cannot prove its fixed endpoint or SDK contract."""


class PaperStreamEventError(PaperStreamError):
    """A provider event could not be normalized safely."""


class PaperStreamHookError(PaperStreamError):
    """A dependency-injected lifecycle hook failed closed."""


@dataclass(frozen=True, slots=True)
class SanitizedStreamError:
    code: str
    message: str
    occurred_at_utc: datetime
    recoverable: bool

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "occurred_at_utc",
            require_utc(self.occurred_at_utc, "occurred_at_utc"),
        )
        if not re.fullmatch(r"[A-Z][A-Z0-9_]{2,63}", self.code):
            raise ValueError("stream error code is invalid")
        if not self.message or len(self.message) > 240:
            raise ValueError("stream error message is outside its bound")

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "message": self.message,
            "occurred_at_utc": self.occurred_at_utc,
            "recoverable": self.recoverable,
        }


@dataclass(frozen=True, slots=True)
class PaperTradeUpdate:
    """Normalized ``trade_updates`` event with a BrokerOrder-compatible state."""

    event_id: str
    event: str
    occurred_at_utc: datetime
    received_at_utc: datetime
    broker_order: BrokerOrder
    execution_id: str | None = None

    def __post_init__(self) -> None:
        if not re.fullmatch(r"trade_update_[0-9a-f]{24}", self.event_id):
            raise ValueError("trade update event_id is invalid")
        if self.event not in _TRADE_EVENT_STATES:
            raise ValueError("trade update event is unsupported")
        object.__setattr__(
            self,
            "occurred_at_utc",
            require_utc(self.occurred_at_utc, "occurred_at_utc"),
        )
        object.__setattr__(
            self,
            "received_at_utc",
            require_utc(self.received_at_utc, "received_at_utc"),
        )
        if self.execution_id is not None and not re.fullmatch(
            r"execution_[0-9a-f]{24}", self.execution_id
        ):
            raise ValueError("execution_id is invalid")

    @property
    def owned(self) -> bool:
        return self.broker_order.owned

    def to_dict(self) -> dict[str, object]:
        order = self.broker_order
        return {
            "event_id": self.event_id,
            "event": self.event,
            "occurred_at_utc": self.occurred_at_utc,
            "received_at_utc": self.received_at_utc,
            "execution_id": self.execution_id,
            "owned": self.owned,
            "broker_order": {
                "client_order_id": order.client_order_id,
                "broker_order_id": order.broker_order_id,
                "symbol": order.symbol,
                "side": order.side.value,
                "state": order.state.value,
                "updated_at_utc": order.updated_at_utc,
                "quantity": order.quantity,
                "notional": order.notional,
                "filled_quantity": order.filled_quantity,
                "average_fill_price": order.average_fill_price,
                "run_id": order.run_id,
            },
        }


@dataclass(frozen=True, slots=True)
class IexStreamHeartbeat:
    """Minimal market-data event proving an authenticated IEX subscription."""

    event_id: str
    symbol: str
    exchange_timestamp: datetime
    received_at_utc: datetime

    def __post_init__(self) -> None:
        if not re.fullmatch(r"iex_heartbeat_[0-9a-f]{24}", self.event_id):
            raise ValueError("IEX heartbeat event_id is invalid")
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(
            self,
            "exchange_timestamp",
            require_utc(self.exchange_timestamp, "exchange_timestamp"),
        )
        object.__setattr__(
            self,
            "received_at_utc",
            require_utc(self.received_at_utc, "received_at_utc"),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "symbol": self.symbol,
            "feed": IEX_FEED,
            "exchange_timestamp": self.exchange_timestamp,
            "received_at_utc": self.received_at_utc,
        }


@dataclass(frozen=True, slots=True)
class PaperStreamConnection:
    """Non-secret proof that paper authentication and subscription completed."""

    endpoint: str
    sdk_version: str
    connected_at_utc: datetime
    connection_attempt: int
    reconnect: bool

    def __post_init__(self) -> None:
        if self.endpoint != PAPER_TRADE_UPDATES_ENDPOINT:
            raise ValueError("paper stream connection endpoint is invalid")
        if self.sdk_version != ALPACA_PY_STREAM_VERSION:
            raise ValueError("paper stream connection SDK version is invalid")
        object.__setattr__(
            self,
            "connected_at_utc",
            require_utc(self.connected_at_utc, "connected_at_utc"),
        )
        if (
            isinstance(self.connection_attempt, bool)
            or not isinstance(self.connection_attempt, int)
            or self.connection_attempt < 1
        ):
            raise ValueError("connection_attempt is invalid")

    def to_dict(self) -> dict[str, object]:
        return {
            "endpoint": self.endpoint,
            "sdk_version": self.sdk_version,
            "connected_at_utc": self.connected_at_utc,
            "connection_attempt": self.connection_attempt,
            "reconnect": self.reconnect,
        }


@dataclass(frozen=True, slots=True)
class TradeUpdatesObservation:
    endpoint: str
    sdk_version: str
    started_at_utc: datetime
    ended_at_utc: datetime
    connection_attempts: int
    successful_connections: int
    reconnects: int
    healthy: bool
    timed_out: bool
    terminal_reason: str
    events: tuple[PaperTradeUpdate, ...]
    errors: tuple[SanitizedStreamError, ...]
    connections: tuple[PaperStreamConnection, ...] = ()


@dataclass(frozen=True, slots=True)
class IexStreamHealth:
    endpoint: str
    feed: str
    symbols: tuple[str, ...]
    sdk_version: str
    started_at_utc: datetime
    ended_at_utc: datetime
    connection_attempts: int
    successful_connections: int
    reconnects: int
    healthy: bool
    timed_out: bool
    terminal_reason: str
    heartbeats: tuple[IexStreamHeartbeat, ...]
    errors: tuple[SanitizedStreamError, ...]


_TRADE_EVENT_STATES: dict[str, OrderState] = {
    "accepted": OrderState.ACCEPTED,
    "pending_new": OrderState.ACCEPTED,
    "new": OrderState.NEW,
    "partial_fill": OrderState.PARTIALLY_FILLED,
    "fill": OrderState.FILLED,
    "pending_cancel": OrderState.CANCEL_PENDING,
    "canceled": OrderState.CANCELED,
    "pending_replace": OrderState.REPLACE_PENDING,
    "replaced": OrderState.REPLACED,
    "rejected": OrderState.REJECTED,
    "expired": OrderState.EXPIRED,
    "done_for_day": OrderState.DONE_FOR_DAY,
    "restated": OrderState.RECONCILED,
    "stopped": OrderState.SUSPENDED,
    "suspended": OrderState.SUSPENDED,
}


def _field(value: object, name: str) -> object:
    if isinstance(value, Mapping):
        return value.get(name)
    return getattr(value, name, None)


def _scalar_text(value: object, name: str) -> str:
    raw = _field(value, name)
    if hasattr(raw, "value"):
        raw = raw.value
    if raw is None:
        raise PaperStreamEventError(f"trade update is missing {name}")
    normalized = str(raw).strip()
    if not normalized:
        raise PaperStreamEventError(f"trade update is missing {name}")
    return normalized


def _timestamp(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise PaperStreamEventError(f"{name} is invalid") from None
    else:
        raise PaperStreamEventError(f"{name} is missing")
    try:
        return require_utc(parsed, name)
    except (TypeError, ValueError):
        raise PaperStreamEventError(f"{name} is invalid") from None


def _decimal(value: object, name: str, *, nonnegative: bool = False) -> Decimal:
    if isinstance(value, float):
        value = repr(value)
    try:
        return finite_decimal(
            value,  # type: ignore[arg-type]
            name,
            positive=not nonnegative,
            nonnegative=nonnegative,
        )
    except (TypeError, ValueError):
        raise PaperStreamEventError(f"trade update {name} is invalid") from None


def map_trade_update(
    payload: object,
    *,
    received_at_utc: datetime | None = None,
) -> PaperTradeUpdate:
    """Normalize one alpaca-py TradeUpdate or equivalent mapping."""

    received = require_utc(
        received_at_utc or datetime.now(timezone.utc), "received_at_utc"
    )
    event = _scalar_text(payload, "event").lower()
    if event not in _TRADE_EVENT_STATES:
        raise PaperStreamEventError("trade update event is unsupported")
    order = _field(payload, "order")
    if order is None:
        raise PaperStreamEventError("trade update is missing order")
    occurred = _timestamp(_field(payload, "timestamp"), "trade update timestamp")
    updated_raw = _field(order, "updated_at") or occurred
    qty_raw = _field(order, "qty")
    notional_raw = _field(order, "notional")
    quantity: Decimal | None = None
    notional: Decimal | None = None
    if notional_raw not in (None, ""):
        notional = _decimal(notional_raw, "notional")
    elif qty_raw not in (None, ""):
        quantity = _decimal(qty_raw, "qty")
    else:
        raise PaperStreamEventError("trade update order size is missing")
    average_raw = _field(order, "filled_avg_price")
    broker_order = BrokerOrder(
        client_order_id=_scalar_text(order, "client_order_id"),
        broker_order_id=_scalar_text(order, "id"),
        symbol=_scalar_text(order, "symbol"),
        side=OrderSide(_scalar_text(order, "side").lower()),
        state=_TRADE_EVENT_STATES[event],
        updated_at_utc=_timestamp(updated_raw, "order updated_at"),
        quantity=quantity,
        notional=notional,
        filled_quantity=_decimal(
            _field(order, "filled_qty") or "0", "filled_qty", nonnegative=True
        ),
        average_fill_price=(
            None
            if average_raw in (None, "")
            else _decimal(average_raw, "filled_avg_price")
        ),
    )
    raw_execution_id = _field(payload, "execution_id")
    execution_id = (
        None
        if raw_execution_id in (None, "")
        else "execution_" + stable_digest(str(raw_execution_id), 24)
    )
    event_id = "trade_update_" + stable_digest(
        {
            "event": event,
            "broker_order_id": broker_order.broker_order_id,
            "client_order_id": broker_order.client_order_id,
            "occurred_at_utc": occurred,
            "filled_quantity": broker_order.filled_quantity,
            "execution_id": execution_id,
        },
        24,
    )
    return PaperTradeUpdate(
        event_id=event_id,
        event=event,
        occurred_at_utc=occurred,
        received_at_utc=received,
        broker_order=broker_order,
        execution_id=execution_id,
    )


def map_iex_heartbeat(
    payload: object,
    *,
    received_at_utc: datetime | None = None,
) -> IexStreamHeartbeat:
    received = require_utc(
        received_at_utc or datetime.now(timezone.utc), "received_at_utc"
    )
    symbol = require_symbol(_scalar_text(payload, "symbol"))
    if symbol not in PAPER_SYMBOL_UNIVERSE:
        raise PaperStreamEventError("IEX heartbeat symbol is outside the paper universe")
    exchange_timestamp = _timestamp(
        _field(payload, "timestamp"), "IEX heartbeat timestamp"
    )
    event_id = "iex_heartbeat_" + stable_digest(
        {
            "symbol": symbol,
            "exchange_timestamp": exchange_timestamp,
            "received_at_utc": received,
        },
        24,
    )
    return IexStreamHeartbeat(
        event_id=event_id,
        symbol=symbol,
        exchange_timestamp=exchange_timestamp,
        received_at_utc=received,
    )


_SECRET_ASSIGNMENT = re.compile(
    r"(?i)\b(api[_ -]?key|secret(?:[_ -]?key)?|authorization|token)"
    r"(\s*[:=]\s*)([^\s,;]+)"
)
_LONG_TOKEN = re.compile(r"\b[A-Za-z0-9_\-]{24,}\b")


def sanitize_stream_error(
    error: BaseException,
    *,
    secrets: Sequence[str] = (),
    occurred_at_utc: datetime | None = None,
    recoverable: bool = True,
) -> SanitizedStreamError:
    """Return a bounded error record with credential-like material removed."""

    message = str(error).replace("\r", " ").replace("\n", " ").strip()
    for secret in secrets:
        if secret:
            message = message.replace(secret, "[REDACTED]")
    message = _SECRET_ASSIGNMENT.sub(r"\1\2[REDACTED]", message)
    message = _LONG_TOKEN.sub("[REDACTED]", message)
    message = re.sub(r"\s+", " ", message)[:240]
    if not message:
        message = "stream operation failed"
    error_name = re.sub(r"[^A-Za-z0-9]+", "_", type(error).__name__).strip("_")
    code = ("STREAM_" + (error_name or "ERROR")).upper()[:64]
    return SanitizedStreamError(
        code=code,
        message=message,
        occurred_at_utc=require_utc(
            occurred_at_utc or datetime.now(timezone.utc), "occurred_at_utc"
        ),
        recoverable=recoverable,
    )


def _require_ttl(ttl_seconds: float) -> float:
    if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, (int, float)):
        raise TypeError("ttl_seconds must be numeric")
    value = float(ttl_seconds)
    if not math.isfinite(value) or value <= 0 or value > MAX_STREAM_TTL_SECONDS:
        raise ValueError("ttl_seconds must be positive and no greater than 60")
    return value


def _require_reconnects(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("max_reconnects must be an integer")
    if value < 0 or value > MAX_STREAM_RECONNECTS:
        raise ValueError("max_reconnects is outside its bound")
    return value


def _installed_sdk_version() -> str:
    try:
        installed = version("alpaca-py")
    except PackageNotFoundError:
        raise PaperStreamConfigurationError("alpaca-py is not installed") from None
    if installed != ALPACA_PY_STREAM_VERSION:
        raise PaperStreamConfigurationError(
            "paper streams require the pinned alpaca-py version"
        )
    return installed


def _default_trade_stream_factory(
    api_key: str,
    secret_key: str,
    *,
    paper: bool,
    raw_data: bool,
) -> object:
    _installed_sdk_version()
    if paper is not True or raw_data is not False:
        raise PaperStreamConfigurationError("paper trade stream arguments are invalid")
    from alpaca.trading.stream import TradingStream

    return TradingStream(
        api_key,
        secret_key,
        paper=True,
        raw_data=False,
    )


def _default_iex_stream_factory(
    api_key: str,
    secret_key: str,
    *,
    feed: str,
    raw_data: bool,
) -> object:
    _installed_sdk_version()
    if feed != IEX_FEED or raw_data is not False:
        raise PaperStreamConfigurationError("IEX stream arguments are invalid")
    from alpaca.data.enums import DataFeed
    from alpaca.data.live import StockDataStream

    return StockDataStream(
        api_key,
        secret_key,
        raw_data=False,
        feed=DataFeed.IEX,
    )


def _endpoint(stream: object, expected: str, kind: str) -> str:
    raw = getattr(stream, "_endpoint", None)
    if raw is None:
        raw = getattr(stream, "endpoint", None)
    if hasattr(raw, "value"):
        raw = raw.value
    if raw != expected:
        raise PaperStreamConfigurationError(f"{kind} endpoint was rejected")
    return expected


def _async_method(stream: object, name: str) -> Callable[..., Awaitable[Any]]:
    value = getattr(stream, name, None)
    if not callable(value):
        raise PaperStreamConfigurationError("stream SDK contract is unavailable")
    return value


async def _close(stream: object) -> None:
    close = _async_method(stream, "close")
    await close()


def _run_sync(awaitable_factory: Callable[[], Awaitable[Any]]) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(awaitable_factory())
    raise PaperStreamError("use the async stream API from a running event loop")


async def _invoke_hook(callback: Callable[[Any], object] | None, value: object) -> None:
    if callback is None:
        return
    try:
        result = callback(value)
        if inspect.isawaitable(result):
            await result
    except Exception as exc:
        raise PaperStreamHookError(f"lifecycle callback failed: {exc}") from None


def _stop_is_requested(stop_requested: object | None) -> bool:
    if stop_requested is None:
        return False
    try:
        if callable(stop_requested):
            result = stop_requested()
        else:
            is_set = getattr(stop_requested, "is_set", None)
            if not callable(is_set):
                raise TypeError("stop signal must be a predicate or event")
            result = is_set()
    except Exception as exc:
        raise PaperStreamHookError(f"stop signal failed: {exc}") from None
    if not isinstance(result, bool):
        raise PaperStreamHookError("stop signal must return a boolean")
    return result


async def _wait_for_stop(stop_requested: object, deadline: float) -> bool:
    loop = asyncio.get_running_loop()
    while True:
        if _stop_is_requested(stop_requested):
            return True
        remaining = deadline - loop.time()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(0.025, remaining))


class AlpacaPaperTradeUpdatesObserver:
    """Lazy, bounded observer fixed to Alpaca's paper trade update stream."""

    def __init__(
        self,
        api_key: str,
        secret_key: str,
        *,
        stream_factory: Callable[..., object] | None = None,
        clock: Callable[[], datetime] | None = None,
        on_connected: Callable[[PaperStreamConnection], object] | None = None,
        on_event: Callable[[PaperTradeUpdate], object] | None = None,
        stop_requested: object | None = None,
    ) -> None:
        if not isinstance(api_key, str) or not api_key:
            raise ValueError("stream API key is required")
        if not isinstance(secret_key, str) or not secret_key:
            raise ValueError("stream secret key is required")
        if on_connected is not None and not callable(on_connected):
            raise TypeError("on_connected must be callable")
        if on_event is not None and not callable(on_event):
            raise TypeError("on_event must be callable")
        if (
            stop_requested is not None
            and not callable(stop_requested)
            and not callable(getattr(stop_requested, "is_set", None))
        ):
            raise TypeError("stop_requested must be a predicate or event")
        self._api_key = api_key
        self._secret_key = secret_key
        self._stream_factory = stream_factory or _default_trade_stream_factory
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._on_connected = on_connected
        self._on_event = on_event
        self._stop_requested = stop_requested

    def __repr__(self) -> str:
        return (
            "AlpacaPaperTradeUpdatesObserver("
            "endpoint='wss://paper-api.alpaca.markets/stream', "
            "credentials='[REDACTED]')"
        )

    def observe(
        self,
        *,
        ttl_seconds: float,
        max_reconnects: int = 2,
    ) -> TradeUpdatesObservation:
        return _run_sync(
            lambda: self.observe_async(
                ttl_seconds=ttl_seconds, max_reconnects=max_reconnects
            )
        )

    async def observe_async(
        self,
        *,
        ttl_seconds: float,
        max_reconnects: int = 2,
    ) -> TradeUpdatesObservation:
        ttl = _require_ttl(ttl_seconds)
        reconnect_limit = _require_reconnects(max_reconnects)
        started = require_utc(self._clock(), "clock")
        stream = self._stream_factory(
            self._api_key,
            self._secret_key,
            paper=True,
            raw_data=False,
        )
        endpoint = _endpoint(
            stream, PAPER_TRADE_UPDATES_ENDPOINT, "paper trade_updates"
        )
        subscribe = getattr(stream, "subscribe_trade_updates", None)
        if not callable(subscribe):
            raise PaperStreamConfigurationError("trade update subscription is unavailable")
        events: list[PaperTradeUpdate] = []
        errors: list[SanitizedStreamError] = []
        connections: list[PaperStreamConnection] = []

        async def handler(payload: object) -> None:
            update = map_trade_update(
                payload, received_at_utc=require_utc(self._clock(), "clock")
            )
            events.append(update)
            await _invoke_hook(self._on_event, update)

        subscribe(handler)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + ttl
        attempts = 0
        successful = 0
        timed_out = False
        terminal_reason = "stream_disconnected"
        healthy = False
        while attempts <= reconnect_limit:
            remaining = deadline - loop.time()
            if remaining <= 0:
                timed_out = successful == 0
                terminal_reason = (
                    "connection_timeout" if timed_out else "ttl_complete"
                )
                healthy = successful > 0
                break
            attempts += 1
            try:
                await asyncio.wait_for(
                    _async_method(stream, "_start_ws")(), timeout=remaining
                )
                successful += 1
                connection = PaperStreamConnection(
                    endpoint=endpoint,
                    sdk_version=ALPACA_PY_STREAM_VERSION,
                    connected_at_utc=require_utc(self._clock(), "clock"),
                    connection_attempt=attempts,
                    reconnect=attempts > 1,
                )
                connections.append(connection)
                await _invoke_hook(self._on_connected, connection)
                remaining = deadline - loop.time()
                if remaining <= 0:
                    healthy = True
                    terminal_reason = "ttl_complete"
                    break
                if self._stop_requested is None:
                    await asyncio.wait_for(
                        _async_method(stream, "_consume")(), timeout=remaining
                    )
                    raise ConnectionError(
                        "trade update stream disconnected before TTL completed"
                    )
                if _stop_is_requested(self._stop_requested):
                    healthy = True
                    terminal_reason = "stop_requested"
                    break
                consume_task = asyncio.create_task(
                    _async_method(stream, "_consume")()
                )
                stop_task = asyncio.create_task(
                    _wait_for_stop(self._stop_requested, deadline)
                )
                try:
                    done, _ = await asyncio.wait(
                        {consume_task, stop_task},
                        timeout=max(0.0, deadline - loop.time()),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if stop_task in done and stop_task.result():
                        healthy = True
                        terminal_reason = "stop_requested"
                        break
                    if consume_task in done:
                        consume_error = consume_task.exception()
                        if consume_error is not None:
                            raise consume_error
                        raise ConnectionError(
                            "trade update stream disconnected before TTL completed"
                        )
                    healthy = True
                    terminal_reason = "ttl_complete"
                    break
                finally:
                    for task in (consume_task, stop_task):
                        if not task.done():
                            task.cancel()
                    for task in (consume_task, stop_task):
                        try:
                            await task
                        except (asyncio.CancelledError, Exception):
                            pass
            except TimeoutError:
                if successful > 0:
                    healthy = True
                    terminal_reason = "ttl_complete"
                else:
                    timed_out = True
                    terminal_reason = "connection_timeout"
                break
            except Exception as exc:
                fatal = isinstance(
                    exc,
                    (
                        PaperStreamConfigurationError,
                        PaperStreamEventError,
                        PaperStreamHookError,
                    ),
                )
                errors.append(
                    sanitize_stream_error(
                        exc,
                        secrets=(self._api_key, self._secret_key),
                        occurred_at_utc=require_utc(self._clock(), "clock"),
                        recoverable=not fatal,
                    )
                )
                if isinstance(exc, PaperStreamHookError):
                    terminal_reason = "hook_failed"
                elif fatal:
                    terminal_reason = "invalid_event"
                else:
                    terminal_reason = "stream_disconnected"
                if fatal or attempts > reconnect_limit:
                    break
            finally:
                try:
                    await _close(stream)
                except Exception as exc:
                    errors.append(
                        sanitize_stream_error(
                            exc,
                            secrets=(self._api_key, self._secret_key),
                            occurred_at_utc=require_utc(self._clock(), "clock"),
                        )
                    )
            await asyncio.sleep(0)
        ended = require_utc(self._clock(), "clock")
        return TradeUpdatesObservation(
            endpoint=endpoint,
            sdk_version=ALPACA_PY_STREAM_VERSION,
            started_at_utc=started,
            ended_at_utc=ended,
            connection_attempts=attempts,
            successful_connections=successful,
            reconnects=max(0, attempts - 1),
            healthy=healthy,
            timed_out=timed_out,
            terminal_reason=terminal_reason,
            events=tuple(events),
            errors=tuple(errors),
            connections=tuple(connections),
        )


class AlpacaIexStreamHealthProbe:
    """Lazy IEX quote probe with no order or account mutation capability."""

    def __init__(
        self,
        api_key: str,
        secret_key: str,
        *,
        symbols: Sequence[str] = ("SPY",),
        stream_factory: Callable[..., object] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not isinstance(api_key, str) or not api_key:
            raise ValueError("stream API key is required")
        if not isinstance(secret_key, str) or not secret_key:
            raise ValueError("stream secret key is required")
        selected = tuple(dict.fromkeys(require_symbol(item) for item in symbols))
        if not selected or any(item not in PAPER_SYMBOL_UNIVERSE for item in selected):
            raise ValueError("IEX probe symbols must be in the paper universe")
        self._api_key = api_key
        self._secret_key = secret_key
        self.symbols = selected
        self._stream_factory = stream_factory or _default_iex_stream_factory
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def __repr__(self) -> str:
        return (
            f"AlpacaIexStreamHealthProbe(feed='iex', symbols={self.symbols!r}, "
            "credentials='[REDACTED]')"
        )

    def probe(
        self,
        *,
        ttl_seconds: float,
        max_reconnects: int = 2,
    ) -> IexStreamHealth:
        return _run_sync(
            lambda: self.probe_async(
                ttl_seconds=ttl_seconds, max_reconnects=max_reconnects
            )
        )

    async def probe_async(
        self,
        *,
        ttl_seconds: float,
        max_reconnects: int = 2,
    ) -> IexStreamHealth:
        ttl = _require_ttl(ttl_seconds)
        reconnect_limit = _require_reconnects(max_reconnects)
        started = require_utc(self._clock(), "clock")
        stream = self._stream_factory(
            self._api_key,
            self._secret_key,
            feed=IEX_FEED,
            raw_data=False,
        )
        endpoint = _endpoint(stream, IEX_MARKET_DATA_ENDPOINT, "IEX market-data")
        subscribe = getattr(stream, "subscribe_quotes", None)
        if not callable(subscribe):
            raise PaperStreamConfigurationError("IEX quote subscription is unavailable")
        heartbeats: list[IexStreamHeartbeat] = []
        errors: list[SanitizedStreamError] = []
        heartbeat_ready = asyncio.Event()

        async def handler(payload: object) -> None:
            heartbeats.append(
                map_iex_heartbeat(
                    payload, received_at_utc=require_utc(self._clock(), "clock")
                )
            )
            heartbeat_ready.set()

        subscribe(handler, *self.symbols)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + ttl
        attempts = 0
        successful = 0
        timed_out = False
        terminal_reason = "stream_disconnected"
        healthy = False
        while attempts <= reconnect_limit:
            remaining = deadline - loop.time()
            if remaining <= 0:
                timed_out = True
                terminal_reason = (
                    "quote_timeout" if successful > 0 else "connection_timeout"
                )
                break
            attempts += 1
            consume_task: asyncio.Task[Any] | None = None
            ready_task: asyncio.Task[Any] | None = None
            try:
                await asyncio.wait_for(
                    _async_method(stream, "_start_ws")(), timeout=remaining
                )
                await asyncio.wait_for(
                    _async_method(stream, "_send_subscribe_msg")(),
                    timeout=max(0.001, deadline - loop.time()),
                )
                successful += 1
                consume_task = asyncio.create_task(_async_method(stream, "_consume")())
                ready_task = asyncio.create_task(heartbeat_ready.wait())
                done, _ = await asyncio.wait(
                    {consume_task, ready_task},
                    timeout=max(0.0, deadline - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if ready_task in done and heartbeat_ready.is_set():
                    healthy = True
                    terminal_reason = "iex_quote_observed"
                    break
                if consume_task in done:
                    consume_error = consume_task.exception()
                    if consume_error is not None:
                        raise consume_error
                    raise ConnectionError(
                        "IEX stream disconnected before a quote was observed"
                    )
                timed_out = True
                terminal_reason = "quote_timeout"
                break
            except TimeoutError:
                timed_out = True
                terminal_reason = (
                    "quote_timeout" if successful > 0 else "connection_timeout"
                )
                break
            except Exception as exc:
                fatal = isinstance(exc, (PaperStreamConfigurationError, PaperStreamEventError))
                errors.append(
                    sanitize_stream_error(
                        exc,
                        secrets=(self._api_key, self._secret_key),
                        occurred_at_utc=require_utc(self._clock(), "clock"),
                        recoverable=not fatal,
                    )
                )
                terminal_reason = "invalid_event" if fatal else "stream_disconnected"
                if fatal or attempts > reconnect_limit:
                    break
            finally:
                for task in (consume_task, ready_task):
                    if task is not None and not task.done():
                        task.cancel()
                for task in (consume_task, ready_task):
                    if task is not None:
                        try:
                            await task
                        except (asyncio.CancelledError, Exception):
                            pass
                try:
                    await _close(stream)
                except Exception as exc:
                    errors.append(
                        sanitize_stream_error(
                            exc,
                            secrets=(self._api_key, self._secret_key),
                            occurred_at_utc=require_utc(self._clock(), "clock"),
                        )
                    )
            await asyncio.sleep(0)
        ended = require_utc(self._clock(), "clock")
        return IexStreamHealth(
            endpoint=endpoint,
            feed=IEX_FEED,
            symbols=self.symbols,
            sdk_version=ALPACA_PY_STREAM_VERSION,
            started_at_utc=started,
            ended_at_utc=ended,
            connection_attempts=attempts,
            successful_connections=successful,
            reconnects=max(0, attempts - 1),
            healthy=healthy,
            timed_out=timed_out,
            terminal_reason=terminal_reason,
            heartbeats=tuple(heartbeats),
            errors=tuple(errors),
        )
