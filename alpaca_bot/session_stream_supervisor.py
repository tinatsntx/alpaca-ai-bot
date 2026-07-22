"""Bounded lifecycle supervision for a caller-built market-data stream.

The supervisor owns one background thread and the read-only session-data
lifecycle around it.  A caller supplies the adapter factory, including any
provider configuration.  This module never loads credentials and has no
execution transport.
"""

from __future__ import annotations

import asyncio
import inspect
import re
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from enum import StrEnum
from typing import Protocol, Sequence, cast

from .data import MarketBar, MarketQuote, canonical_sha256, require_utc
from .market_calendar import MarketSession
from .session_market_stream import (
    SessionMarketBufferEvidence,
    StreamFirstSessionDataSource,
)


UTC = timezone.utc
SUPERVISOR_SCHEMA_VERSION = "session-stream-supervisor-v2"
_ERROR_CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")

BarCallback = Callable[[MarketBar], Awaitable[None]]
QuoteCallback = Callable[[MarketQuote], Awaitable[None]]


class SessionStreamSupervisorError(RuntimeError):
    """The bounded stream lifecycle could not preserve its contract."""


class SessionStreamCallbackError(SessionStreamSupervisorError):
    """A stream callback failed before its observation could be accepted."""


class SessionStreamStopTimeout(SessionStreamSupervisorError):
    """The caller-supplied stream did not stop inside the bounded timeout."""


class SessionStreamEnded(SessionStreamSupervisorError):
    """The blocking stream returned without a stop request."""


class SessionStreamStatus(StrEnum):
    CREATED = "CREATED"
    BOOTSTRAPPING = "BOOTSTRAPPING"
    CONNECTING = "CONNECTING"
    REPAIRING = "REPAIRING"
    RUNNING = "RUNNING"
    BACKING_OFF = "BACKING_OFF"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    FAILED = "FAILED"


_TERMINAL = frozenset({SessionStreamStatus.STOPPED, SessionStreamStatus.FAILED})


class BlockingSessionStream(Protocol):
    """Minimal adapter contract; ``stop`` is bounded and idempotent."""

    def run(self) -> None: ...

    def stop(self) -> None | Awaitable[None]: ...


StreamAdapterFactory = Callable[
    [BarCallback, QuoteCallback], BlockingSessionStream
]
BackoffWaiter = Callable[[threading.Event, timedelta], bool]


class _SessionDataFacade(Protocol):
    @property
    def symbols(self) -> tuple[str, ...]: ...

    def bootstrap(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> object: ...

    def backfill_after_reconnect(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> object: ...

    def post_start_catch_up(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> object: ...

    def ingest_stream_bar(self, bar: MarketBar) -> object: ...

    def ingest_stream_quote(self, quote: MarketQuote) -> object: ...

    def note_stream_connection_attempt(self) -> str: ...

    def note_stream_disconnected(self, reason: str = ...) -> str: ...

    def evidence(self) -> SessionMarketBufferEvidence: ...


def _nonnegative_int(value: int, name: str, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if not 0 <= value <= maximum:
        raise ValueError(f"{name} must be in [0, {maximum}]")
    return value


def _positive_duration(
    value: timedelta, name: str, maximum: timedelta
) -> timedelta:
    if not isinstance(value, timedelta):
        raise TypeError(f"{name} must be a timedelta")
    if not timedelta(0) < value <= maximum:
        raise ValueError(f"{name} must be in (0, {maximum}]")
    return value


def _error(stage: str, exc: BaseException) -> str:
    raw = f"{stage}_{type(exc).__name__}".upper()
    normalized = re.sub(r"[^A-Z0-9_]", "_", raw)[:128]
    if not _ERROR_CODE.fullmatch(normalized):
        return "SUPERVISOR_UNKNOWN_FAILURE"
    return normalized


@dataclass(frozen=True, slots=True)
class ReconnectBackoffPolicy:
    """Finite deterministic exponential backoff for one worker thread."""

    max_reconnects: int = 3
    initial_delay: timedelta = timedelta(seconds=1)
    maximum_delay: timedelta = timedelta(seconds=30)
    multiplier: Decimal = Decimal("2")

    def __post_init__(self) -> None:
        _nonnegative_int(self.max_reconnects, "max_reconnects", 10)
        initial = _positive_duration(
            self.initial_delay, "initial_delay", timedelta(minutes=1)
        )
        maximum = _positive_duration(
            self.maximum_delay, "maximum_delay", timedelta(minutes=5)
        )
        if initial > maximum:
            raise ValueError("initial_delay cannot exceed maximum_delay")
        multiplier = self.multiplier
        if not isinstance(multiplier, Decimal):
            try:
                multiplier = Decimal(str(multiplier))
            except (InvalidOperation, TypeError, ValueError) as exc:
                raise TypeError("multiplier must be an exact decimal") from exc
        if not multiplier.is_finite() or not Decimal("1") <= multiplier <= Decimal(
            "10"
        ):
            raise ValueError("multiplier must be in [1, 10]")
        object.__setattr__(self, "multiplier", multiplier)

    def delay_for(self, reconnect_number: int) -> timedelta:
        if (
            isinstance(reconnect_number, bool)
            or not isinstance(reconnect_number, int)
            or reconnect_number < 1
        ):
            raise ValueError("reconnect_number must be a positive integer")
        micros = Decimal(self.initial_delay // timedelta(microseconds=1))
        scaled = micros * (self.multiplier ** (reconnect_number - 1))
        bounded = min(
            scaled,
            Decimal(self.maximum_delay // timedelta(microseconds=1)),
        )
        return timedelta(
            microseconds=int(bounded.to_integral_value(rounding=ROUND_CEILING))
        )


@dataclass(frozen=True, slots=True)
class StreamSymbolFreshnessEvidence:
    """Arrival freshness for one subscribed symbol; never implies authentication."""

    symbol: str
    bar_last_received_at_utc: datetime | None
    quote_last_received_at_utc: datetime | None
    bar_fresh: bool
    quote_fresh: bool

    def __post_init__(self) -> None:
        symbol = str(self.symbol).strip().upper()
        if not re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", symbol):
            raise ValueError("freshness symbol is invalid")
        object.__setattr__(self, "symbol", symbol)
        if not isinstance(self.bar_fresh, bool) or not isinstance(
            self.quote_fresh, bool
        ):
            raise TypeError("freshness flags must be booleans")
        for name in (
            "bar_last_received_at_utc",
            "quote_last_received_at_utc",
        ):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, require_utc(value, name))


@dataclass(frozen=True, slots=True)
class SessionStreamHealthEvidence:
    observed_at_utc: datetime
    status: SessionStreamStatus | str
    ready: bool
    thread_alive: bool
    bootstrap_attempted: bool
    bootstrap_succeeded: bool
    post_start_catch_up_attempted: bool
    post_start_catch_up_succeeded: bool
    stream_attempts: int
    reconnect_attempts: int
    repair_attempts: int
    successful_repairs: int
    disconnect_count: int
    bars_received: int
    quotes_received: int
    callback_failures: int
    started_at_utc: datetime | None
    last_connection_attempt_at_utc: datetime | None
    last_event_at_utc: datetime | None
    next_retry_at_utc: datetime | None
    stopped_at_utc: datetime | None
    last_error_code: str | None
    source_snapshot_sha256: str | None
    source_open_gap_count: int | None
    required_event_kinds: tuple[str, ...]
    symbol_freshness: tuple[StreamSymbolFreshnessEvidence, ...]
    connection_evidence_level: str = "SDK_ATTEMPT_ONLY"
    schema_version: str = SUPERVISOR_SCHEMA_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "health observed_at_utc"),
        )
        object.__setattr__(self, "status", SessionStreamStatus(self.status))
        for name in (
            "stream_attempts",
            "reconnect_attempts",
            "repair_attempts",
            "successful_repairs",
            "disconnect_count",
            "bars_received",
            "quotes_received",
            "callback_failures",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        for name in (
            "started_at_utc",
            "last_connection_attempt_at_utc",
            "last_event_at_utc",
            "next_retry_at_utc",
            "stopped_at_utc",
        ):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, require_utc(value, name))
        if self.last_error_code is not None and not _ERROR_CODE.fullmatch(
            self.last_error_code
        ):
            raise ValueError("last_error_code is invalid")
        if self.source_snapshot_sha256 is not None and not re.fullmatch(
            r"[0-9a-f]{64}", self.source_snapshot_sha256
        ):
            raise ValueError("source_snapshot_sha256 must be lowercase SHA-256")
        if self.source_open_gap_count is not None and (
            isinstance(self.source_open_gap_count, bool)
            or not isinstance(self.source_open_gap_count, int)
            or self.source_open_gap_count < 0
        ):
            raise ValueError("source_open_gap_count must be nonnegative")
        event_kinds = tuple(dict.fromkeys(self.required_event_kinds))
        if not event_kinds or any(item not in {"bar", "quote"} for item in event_kinds):
            raise ValueError("required_event_kinds are invalid")
        object.__setattr__(self, "required_event_kinds", event_kinds)
        freshness = tuple(self.symbol_freshness)
        if not freshness or len({item.symbol for item in freshness}) != len(freshness):
            raise ValueError("symbol_freshness must contain unique symbols")
        object.__setattr__(self, "symbol_freshness", freshness)
        if self.connection_evidence_level != "SDK_ATTEMPT_ONLY":
            raise ValueError("SDK connection evidence must remain attempt-level")
        freshness_ready = all(
            ("bar" not in event_kinds or item.bar_fresh)
            and ("quote" not in event_kinds or item.quote_fresh)
            for item in freshness
        )
        if self.ready and (
            self.status is not SessionStreamStatus.RUNNING
            or not self.thread_alive
            or not self.bootstrap_succeeded
            or not self.post_start_catch_up_succeeded
            or self.source_snapshot_sha256 is None
            or self.source_open_gap_count != 0
            or not freshness_ready
        ):
            raise ValueError("ready health evidence is internally inconsistent")
        if self.post_start_catch_up_succeeded and not self.post_start_catch_up_attempted:
            raise ValueError("post-start catch-up succeeded without an attempt")
        if self.successful_repairs > self.repair_attempts:
            raise ValueError("successful repairs exceed attempted repairs")
        if self.schema_version != SUPERVISOR_SCHEMA_VERSION:
            raise ValueError("health schema version is invalid")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


def _default_waiter(stop_event: threading.Event, delay: timedelta) -> bool:
    return stop_event.wait(delay.total_seconds())


async def _await_stop(value: Awaitable[None]) -> None:
    await value


class SessionStreamSupervisor:
    """Own exactly one bounded worker around a caller-supplied stream factory."""

    def __init__(
        self,
        *,
        source: StreamFirstSessionDataSource | _SessionDataFacade,
        stream_factory: StreamAdapterFactory,
        session: MarketSession,
        run_id: str,
        clock: Callable[[], datetime] | None = None,
        backoff_policy: ReconnectBackoffPolicy | None = None,
        backoff_waiter: BackoffWaiter | None = None,
        rest_deadline_budget: timedelta = timedelta(seconds=20),
        stop_timeout: timedelta = timedelta(seconds=10),
        required_event_kinds: Sequence[str] = ("bar", "quote"),
        bar_freshness_max_age: timedelta = timedelta(seconds=90),
        quote_freshness_max_age: timedelta = timedelta(seconds=10),
    ) -> None:
        normalized_run_id = str(run_id).strip()
        if not normalized_run_id or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", normalized_run_id
        ):
            raise ValueError("run_id is invalid")
        if not callable(stream_factory):
            raise TypeError("stream_factory must be callable")
        self.source = cast(_SessionDataFacade, source)
        self.stream_factory = stream_factory
        self.session = session
        self.run_id = normalized_run_id
        self._clock = clock or (lambda: datetime.now(UTC))
        self.backoff_policy = backoff_policy or ReconnectBackoffPolicy()
        self._backoff_waiter = backoff_waiter or _default_waiter
        self.rest_deadline_budget = _positive_duration(
            rest_deadline_budget,
            "rest_deadline_budget",
            timedelta(seconds=30),
        )
        self.stop_timeout = _positive_duration(
            stop_timeout, "stop_timeout", timedelta(minutes=1)
        )
        event_kinds = tuple(dict.fromkeys(str(item).strip().lower() for item in required_event_kinds))
        if not event_kinds or any(item not in {"bar", "quote"} for item in event_kinds):
            raise ValueError("required_event_kinds must contain bar, quote, or both")
        self.required_event_kinds = event_kinds
        self.bar_freshness_max_age = _positive_duration(
            bar_freshness_max_age,
            "bar_freshness_max_age",
            timedelta(minutes=5),
        )
        self.quote_freshness_max_age = _positive_duration(
            quote_freshness_max_age,
            "quote_freshness_max_age",
            timedelta(minutes=1),
        )
        symbols = tuple(dict.fromkeys(str(item).strip().upper() for item in self.source.symbols))
        if not symbols:
            raise ValueError("stream source must expose at least one symbol")
        self._symbols = symbols

        self._lock = threading.RLock()
        self._stop_requested = threading.Event()
        self._ready = threading.Event()
        self._terminal = threading.Event()
        self._callback_fault = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_adapter: BlockingSessionStream | None = None
        self._status = SessionStreamStatus.CREATED
        self._bootstrap_attempted = False
        self._bootstrap_succeeded = False
        self._post_start_catch_up_attempted = False
        self._post_start_catch_up_succeeded = False
        self._stream_attempts = 0
        self._reconnect_attempts = 0
        self._repair_attempts = 0
        self._successful_repairs = 0
        self._disconnect_count = 0
        self._bars_received = 0
        self._quotes_received = 0
        self._callback_failures = 0
        self._started_at: datetime | None = None
        self._last_connection_attempt_at: datetime | None = None
        self._last_event_at: datetime | None = None
        self._last_bar_at: dict[str, datetime | None] = {
            symbol: None for symbol in self._symbols
        }
        self._last_quote_at: dict[str, datetime | None] = {
            symbol: None for symbol in self._symbols
        }
        self._next_retry_at: datetime | None = None
        self._stopped_at: datetime | None = None
        self._last_error_code: str | None = None

    def _now(self) -> datetime:
        return require_utc(self._clock(), "supervisor clock")

    def _symbol_freshness_locked(
        self, observed_at: datetime
    ) -> tuple[StreamSymbolFreshnessEvidence, ...]:
        def fresh(value: datetime | None, maximum_age: timedelta) -> bool:
            if value is None:
                return False
            age = observed_at - value
            return timedelta(0) <= age <= maximum_age

        return tuple(
            StreamSymbolFreshnessEvidence(
                symbol=symbol,
                bar_last_received_at_utc=self._last_bar_at[symbol],
                quote_last_received_at_utc=self._last_quote_at[symbol],
                bar_fresh=fresh(
                    self._last_bar_at[symbol], self.bar_freshness_max_age
                ),
                quote_fresh=fresh(
                    self._last_quote_at[symbol], self.quote_freshness_max_age
                ),
            )
            for symbol in self._symbols
        )

    def _refresh_ready_locked(self, observed_at: datetime) -> None:
        freshness = self._symbol_freshness_locked(observed_at)
        ready = (
            self._status is SessionStreamStatus.RUNNING
            and not self._stop_requested.is_set()
            and not self._callback_fault.is_set()
            and all(
                ("bar" not in self.required_event_kinds or item.bar_fresh)
                and ("quote" not in self.required_event_kinds or item.quote_fresh)
                for item in freshness
            )
        )
        if ready:
            self._ready.set()
        else:
            self._ready.clear()

    def _set_status(self, status: SessionStreamStatus) -> None:
        with self._lock:
            self._status = status
            if status is not SessionStreamStatus.RUNNING:
                self._ready.clear()
            if status in _TERMINAL:
                self._stopped_at = self._now()
                self._terminal.set()

    def _record_failure(self, stage: str, exc: BaseException) -> None:
        with self._lock:
            self._last_error_code = _error(stage, exc)

    def start(self) -> None:
        """Start the single worker once; readiness is exposed separately."""

        with self._lock:
            if self._thread is not None or self._status is not SessionStreamStatus.CREATED:
                raise SessionStreamSupervisorError(
                    "a session stream supervisor can be started only once"
                )
            self._started_at = self._now()
            thread = threading.Thread(
                target=self._worker,
                name=f"session-stream-{self.run_id[:48]}",
                daemon=True,
            )
            self._thread = thread
            try:
                thread.start()
            except Exception as exc:
                self._record_failure("THREAD_START", exc)
                self._set_status(SessionStreamStatus.FAILED)
                raise SessionStreamSupervisorError(
                    "session stream worker could not start"
                ) from None

    async def on_stream_bar(self, bar: MarketBar) -> None:
        try:
            self.source.ingest_stream_bar(bar)
        except Exception as exc:
            await self._callback_failed("BAR_CALLBACK", exc)
            raise SessionStreamCallbackError("bar callback failed closed") from None
        with self._lock:
            self._bars_received += 1
            observed = self._now()
            self._last_event_at = observed
            self._last_bar_at[bar.symbol] = observed
            self._refresh_ready_locked(observed)

    async def on_stream_quote(self, quote: MarketQuote) -> None:
        try:
            self.source.ingest_stream_quote(quote)
        except Exception as exc:
            await self._callback_failed("QUOTE_CALLBACK", exc)
            raise SessionStreamCallbackError("quote callback failed closed") from None
        with self._lock:
            self._quotes_received += 1
            observed = self._now()
            self._last_event_at = observed
            self._last_quote_at[quote.symbol] = observed
            self._refresh_ready_locked(observed)

    async def _callback_failed(self, stage: str, exc: BaseException) -> None:
        with self._lock:
            self._callback_failures += 1
            self._last_error_code = _error(stage, exc)
            self._callback_fault.set()
            self._ready.clear()
            adapter = self._active_adapter
        if adapter is None:
            return
        try:
            stopped = adapter.stop()
            if inspect.isawaitable(stopped):
                await stopped
        except Exception:
            return

    def _worker(self) -> None:
        try:
            self._set_status(SessionStreamStatus.BOOTSTRAPPING)
            with self._lock:
                self._bootstrap_attempted = True
            try:
                now = self._now()
                self.source.bootstrap(
                    session=self.session,
                    run_id=self.run_id,
                    deadline_at_utc=now + self.rest_deadline_budget,
                )
            except Exception as exc:
                self._record_failure("BOOTSTRAP", exc)
                self._set_status(SessionStreamStatus.FAILED)
                return
            with self._lock:
                self._bootstrap_succeeded = True

            for attempt in range(self.backoff_policy.max_reconnects + 1):
                if self._stop_requested.is_set():
                    self._set_status(SessionStreamStatus.STOPPED)
                    return
                if attempt:
                    with self._lock:
                        self._reconnect_attempts += 1
                    delay = self.backoff_policy.delay_for(attempt)
                    with self._lock:
                        self._next_retry_at = self._now() + delay
                    self._set_status(SessionStreamStatus.BACKING_OFF)
                    if self._backoff_waiter(self._stop_requested, delay):
                        self._set_status(SessionStreamStatus.STOPPED)
                        return
                    with self._lock:
                        self._next_retry_at = None

                self._set_status(SessionStreamStatus.CONNECTING)
                with self._lock:
                    self._stream_attempts += 1
                try:
                    adapter = self.stream_factory(
                        self.on_stream_bar, self.on_stream_quote
                    )
                except Exception as exc:
                    self._record_failure("STREAM_FACTORY", exc)
                    if attempt == self.backoff_policy.max_reconnects:
                        self._set_status(SessionStreamStatus.FAILED)
                        return
                    continue
                with self._lock:
                    self._active_adapter = adapter

                attempted = False
                failure: BaseException | None = None
                stage = "STREAM_RUN"
                try:
                    self.source.note_stream_connection_attempt()
                    attempted = True
                    with self._lock:
                        self._last_connection_attempt_at = self._now()
                    self._set_status(SessionStreamStatus.REPAIRING)
                    if attempt:
                        with self._lock:
                            self._repair_attempts += 1
                        stage = "RECONNECT_REPAIR"
                        now = self._now()
                        self.source.backfill_after_reconnect(
                            session=self.session,
                            run_id=self.run_id,
                            deadline_at_utc=now + self.rest_deadline_budget,
                        )
                        with self._lock:
                            self._successful_repairs += 1
                    else:
                        with self._lock:
                            self._post_start_catch_up_attempted = True
                        stage = "POST_START_CATCH_UP"
                        now = self._now()
                        self.source.post_start_catch_up(
                            session=self.session,
                            run_id=self.run_id,
                            deadline_at_utc=now + self.rest_deadline_budget,
                        )
                        with self._lock:
                            self._post_start_catch_up_succeeded = True
                    if self._stop_requested.is_set():
                        return
                    self._set_status(SessionStreamStatus.RUNNING)
                    if self._stop_requested.is_set():
                        return
                    stage = "STREAM_RUN"
                    adapter.run()
                    if not self._stop_requested.is_set():
                        raise SessionStreamEnded(
                            "blocking stream returned without a stop request"
                        )
                except Exception as exc:
                    failure = exc
                    if self._stop_requested.is_set():
                        stage = "SUPERVISOR_STOP"
                    elif self._callback_fault.is_set():
                        stage = "CALLBACK_FAULT"
                    if (
                        not self._callback_fault.is_set()
                        and not self._stop_requested.is_set()
                    ):
                        self._record_failure(stage, exc)
                finally:
                    self._ready.clear()
                    if attempted:
                        reason = (
                            "supervisor_stop"
                            if self._stop_requested.is_set()
                            else _error(stage, failure or SessionStreamEnded()).lower()
                        )
                        try:
                            self.source.note_stream_disconnected(reason)
                            with self._lock:
                                self._disconnect_count += 1
                        except Exception as exc:
                            failure = exc
                            stage = "DISCONNECT_EVIDENCE"
                            self._record_failure(stage, exc)
                    with self._lock:
                        self._active_adapter = None

                if self._stop_requested.is_set():
                    self._set_status(SessionStreamStatus.STOPPED)
                    return
                if self._callback_fault.is_set() or stage == "DISCONNECT_EVIDENCE":
                    self._set_status(SessionStreamStatus.FAILED)
                    return
                if attempt == self.backoff_policy.max_reconnects:
                    self._set_status(SessionStreamStatus.FAILED)
                    return
        except Exception as exc:
            self._record_failure("WORKER", exc)
            self._set_status(SessionStreamStatus.FAILED)
        finally:
            self._ready.clear()
            if self._status not in _TERMINAL:
                self._set_status(
                    SessionStreamStatus.STOPPED
                    if self._stop_requested.is_set()
                    else SessionStreamStatus.FAILED
                )

    def wait_until_ready(self, timeout_seconds: float) -> bool:
        if isinstance(timeout_seconds, bool) or timeout_seconds < 0:
            raise ValueError("timeout_seconds must be nonnegative")
        deadline = time.monotonic() + timeout_seconds
        while True:
            if self.health().ready:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0 or self._terminal.is_set():
                return False
            self._ready.wait(min(0.05, remaining))

    def wait_until_terminal(self, timeout_seconds: float) -> bool:
        if isinstance(timeout_seconds, bool) or timeout_seconds < 0:
            raise ValueError("timeout_seconds must be nonnegative")
        return self._terminal.wait(timeout_seconds)

    def _begin_stop(self) -> tuple[BlockingSessionStream | None, threading.Thread | None]:
        self._stop_requested.set()
        self._ready.clear()
        with self._lock:
            if self._thread is None and self._status is SessionStreamStatus.CREATED:
                self._set_status(SessionStreamStatus.STOPPED)
            elif self._status not in _TERMINAL:
                self._status = SessionStreamStatus.STOPPING
            return self._active_adapter, self._thread

    @staticmethod
    def _stop_adapter_sync(adapter: BlockingSessionStream) -> None:
        stopped = adapter.stop()
        if inspect.isawaitable(stopped):
            asyncio.run(_await_stop(cast(Awaitable[None], stopped)))

    def stop(self, timeout: timedelta | None = None) -> SessionStreamHealthEvidence:
        """Request stop, release the adapter, and join the sole worker."""

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise SessionStreamSupervisorError(
                "stop cannot run inside an event loop; await astop instead"
            )
        limit = self.stop_timeout if timeout is None else _positive_duration(
            timeout, "stop timeout", timedelta(minutes=1)
        )
        adapter, thread = self._begin_stop()
        deadline = time.monotonic() + limit.total_seconds()
        while (
            thread is not None
            and thread is not threading.current_thread()
            and thread.is_alive()
            and time.monotonic() < deadline
        ):
            with self._lock:
                adapter = self._active_adapter or adapter
            if adapter is not None:
                try:
                    self._stop_adapter_sync(adapter)
                except Exception as exc:
                    self._record_failure("STOP_ADAPTER", exc)
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(min(0.05, remaining))
        if thread is not None and thread.is_alive():
            timeout_error = SessionStreamStopTimeout(
                "stream worker did not stop inside its deadline"
            )
            self._record_failure("STOP_TIMEOUT", timeout_error)
            raise timeout_error
        return self.health()

    async def astop(
        self, timeout: timedelta | None = None
    ) -> SessionStreamHealthEvidence:
        """Asynchronous counterpart for callers that already own an event loop."""

        limit = self.stop_timeout if timeout is None else _positive_duration(
            timeout, "stop timeout", timedelta(minutes=1)
        )
        adapter, thread = self._begin_stop()
        deadline = time.monotonic() + limit.total_seconds()
        while thread is not None and thread.is_alive() and time.monotonic() < deadline:
            with self._lock:
                adapter = self._active_adapter or adapter
            if adapter is not None:
                try:
                    stopped = adapter.stop()
                    if inspect.isawaitable(stopped):
                        await stopped
                except Exception as exc:
                    self._record_failure("STOP_ADAPTER", exc)
            await asyncio.sleep(0.01)
        if thread is not None and thread.is_alive():
            timeout_error = SessionStreamStopTimeout(
                "stream worker did not stop inside its deadline"
            )
            self._record_failure("STOP_TIMEOUT", timeout_error)
            raise timeout_error
        return self.health()

    def health(self) -> SessionStreamHealthEvidence:
        """Return a content-addressed, secret-free readiness snapshot."""

        source_snapshot: str | None = None
        source_gap_count: int | None = None
        source_error: str | None = None
        try:
            source_evidence = self.source.evidence()
            source_snapshot = source_evidence.snapshot_sha256
            source_gap_count = sum(
                gap.event_type in self.required_event_kinds
                for gap in source_evidence.open_gaps
            )
        except Exception as exc:
            source_error = _error("SOURCE_EVIDENCE", exc)
        observed = self._now()
        with self._lock:
            thread = self._thread
            thread_alive = bool(thread and thread.is_alive())
            freshness = self._symbol_freshness_locked(observed)
            self._refresh_ready_locked(observed)
            ready = (
                self._status is SessionStreamStatus.RUNNING
                and self._bootstrap_succeeded
                and self._post_start_catch_up_succeeded
                and thread_alive
                and self._ready.is_set()
                and self._last_event_at is not None
                and not self._callback_fault.is_set()
                and source_snapshot is not None
                and source_gap_count == 0
            )
            return SessionStreamHealthEvidence(
                observed_at_utc=observed,
                status=self._status,
                ready=ready,
                thread_alive=thread_alive,
                bootstrap_attempted=self._bootstrap_attempted,
                bootstrap_succeeded=self._bootstrap_succeeded,
                post_start_catch_up_attempted=self._post_start_catch_up_attempted,
                post_start_catch_up_succeeded=self._post_start_catch_up_succeeded,
                stream_attempts=self._stream_attempts,
                reconnect_attempts=self._reconnect_attempts,
                repair_attempts=self._repair_attempts,
                successful_repairs=self._successful_repairs,
                disconnect_count=self._disconnect_count,
                bars_received=self._bars_received,
                quotes_received=self._quotes_received,
                callback_failures=self._callback_failures,
                started_at_utc=self._started_at,
                last_connection_attempt_at_utc=self._last_connection_attempt_at,
                last_event_at_utc=self._last_event_at,
                next_retry_at_utc=self._next_retry_at,
                stopped_at_utc=self._stopped_at,
                last_error_code=source_error or self._last_error_code,
                source_snapshot_sha256=source_snapshot,
                source_open_gap_count=source_gap_count,
                required_event_kinds=self.required_event_kinds,
                symbol_freshness=freshness,
            )


__all__ = [
    "BackoffWaiter",
    "BarCallback",
    "BlockingSessionStream",
    "QuoteCallback",
    "ReconnectBackoffPolicy",
    "SUPERVISOR_SCHEMA_VERSION",
    "SessionStreamCallbackError",
    "SessionStreamEnded",
    "SessionStreamHealthEvidence",
    "SessionStreamStatus",
    "SessionStreamStopTimeout",
    "SessionStreamSupervisor",
    "SessionStreamSupervisorError",
    "StreamSymbolFreshnessEvidence",
    "StreamAdapterFactory",
]
