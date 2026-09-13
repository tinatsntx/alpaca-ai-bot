"""Scheduled, fail-closed production session loop for the paper canary.

This module is the orchestration boundary between the Windows phase runner,
read-only Alpaca market data, the frozen Strategy V1 candidate authority, and
the existing :class:`~alpaca_bot.autonomous_canary.AutonomousPaperCanary`.
It does not construct an order transport and it never calls a broker mutation
method.  A production composition root injects the already guarded paper-only
canary stack after the one-time bootstrap and lifecycle gates have passed.

The loop deliberately supports both REST catch-up and caller-owned streaming
caches.  The built-in Alpaca data source uses only the existing fixed-origin,
GET-only calendar/market-data adapters and the IEX feed.  Broker state remains
authoritative through the existing reconciler; trade-update stream events are
observed as a low-latency hint and immutable evidence, never as sole truth.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Callable, Mapping, Protocol, Sequence, cast

from .autonomous_canary import (
    AutonomousPaperCanary,
    CanaryResult,
    CanaryStatus,
    FrozenCandidateProof,
    FrozenV1CandidateAuthority,
)
from .autonomy import (
    INITIAL_CANARY_PROFILE_ID,
    LIVE_MONEY_AUTHORITY,
    PAPER_HOST,
    POLICY_HASH,
    STRATEGY_ID,
    AutonomyController,
    AutonomyState,
    active_production_paper_risk_profile,
)
from .broker import BrokerError
from .data import (
    Feed,
    MarketBar,
    MarketQuote,
    StaleDataError,
    canonical_json,
    canonical_sha256,
)
from .domain import (
    AccountSnapshot,
    AssetSnapshot,
    OrderPurpose,
    OrderState,
    RiskProfileName,
    RuntimeMode,
    TERMINAL_ORDER_STATES,
    TradeCandidate,
    require_utc,
)
from .evidence_ledgers import EvidenceLedgerKind, ImmutableEvidenceLedger
from .market_calendar import (
    NEW_YORK,
    CalendarError,
    MarketSession,
    OfficialSessionCalendar,
)
from .market_data_adapter import (
    AlpacaEventContext,
    AlpacaMarketDataRest,
    AlpacaOfficialCalendarRest,
    EventBatch,
    MarketDataAdapterError,
)
from .percent_equity_risk import (
    PercentEquityRiskPolicy,
    PercentEquityRiskDecision,
    PercentEquitySizeRequest,
    RiskBudgetSnapshot,
    RiskEntryAction,
    evaluate_percent_equity_controls,
    paper_canary_policy,
    paper_standard_policy,
    size_percent_equity_entry,
)
from .path_identity import canonical_path, path_has_link_component
from .production_risk import ProductionRiskError
from .safety import PaperArmToken, RiskContext
from .strategy import (
    REGISTERED_V1R2_STRATEGY_VERSION,
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    QualifyingSignalSelection,
    StrategyContext,
    registered_v1r2_config,
)


UTC = timezone.utc
SESSION_ENGINE_VERSION = "AUTONOMOUS_PAPER_SESSION_V1"
SESSION_EVIDENCE_SCHEMA = "autonomous_paper_session_evidence_v1"
FROZEN_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
MAX_SESSION_SYMBOL_LOCKS = len(FROZEN_UNIVERSE)
INFRASTRUCTURE_RETRY_ATTEMPTS = 3
INFRASTRUCTURE_RETRY_BACKOFF_SECONDS = (0.25, 0.5)
INFRASTRUCTURE_RETRY_STEPS = frozenset(
    {"STACK_FACTORY", "DECISION_FENCE", "RISK_SNAPSHOT", "SIZING"}
)
MODEL_ID = "CONTEXT_GATED_ORB_FROZEN_V1"
DEFAULT_POLL_INTERVAL = timedelta(seconds=1)
MAX_POLL_INTERVAL = timedelta(seconds=5)
CALENDAR_LOOKAHEAD_DAYS = 21
SESSION_EXIT_BUFFER = timedelta(minutes=5)
FROZEN_RISK_COST_SCENARIO = "FROZEN_V1_SEVERE"
FROZEN_RISK_SLIPPAGE_BPS_PER_SIDE = Decimal("5")
FROZEN_RISK_FEES_BPS_ROUND_TRIP = Decimal("0.30")
FROZEN_RISK_MODELED_FILL_FRACTION = Decimal("0.60")
FRACTIONAL_QUANTITY_STEP = Decimal("0.000001")
SESSION_RISK_POLICY = paper_canary_policy()
SESSION_RISK_POLICY_SHA256 = SESSION_RISK_POLICY.policy_sha256
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_RENDER_SHUTDOWN_NO_EXPOSURE_TERMINAL_REASONS = frozenset(
    {
        "SESSION_CONTROLLER_AUTHORITY_REVOKED",
        (
            "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED_"
            "_RenderPhaseInterrupted"
        ),
    }
)
_ACTIVE_AUTONOMY_STATES = frozenset(
    {
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
    }
)
_SESSION_CONTROLLER_AUTHORITY_STATES = frozenset(
    {AutonomyState.DETERMINISTIC_CANARY_READY, *_ACTIVE_AUTONOMY_STATES}
)
_WORKING_STATES = frozenset(
    {
        OrderState.SUBMITTING,
        OrderState.SUBMIT_UNKNOWN,
        OrderState.SUBMITTED,
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.CANCEL_PENDING,
        OrderState.REPLACED,
        OrderState.SUSPENDED,
    }
)
_SESSION_STACK_TRUSTED_RUNTIME_MESSAGES = frozenset(
    {
        "deterministic paper canary preparation is not authorized",
        "live-money prohibition is not intact",
        "symbol is outside the frozen ETF universe",
        "a dedicated enrolled paper account is required",
        "read client is not fixed to Alpaca paper",
        "paper account binding is not current",
        "startup reconciliation did not pass",
        "safe-disabled restart cleanup finalization is not authorized",
        "cleanup-only composition requires durable owned exposure",
        "canary profile differs from the immutable autonomy caps",
        "single autonomous executor lease is busy",
    }
)


def _trusted_runtime_session_stack_message(error: BaseException) -> str | None:
    """Return only reviewed code-authored stack-precondition messages."""

    error_type = type(error)
    if (
        error_type.__module__ != "alpaca_bot.autonomy_runtime"
        or error_type.__name__ != "TrustedRuntimeError"
    ):
        return None
    message = str(error)
    return message if message in _SESSION_STACK_TRUSTED_RUNTIME_MESSAGES else None


def _new_session_strategy_config() -> OpeningRangeConfig:
    """Return the exact registered successor used only for new sessions."""

    return registered_v1r2_config(expected_feed=Feed.IEX)


def _prior_session_recovery_strategy_config(
    strategy_version: str = "FROZEN_V1",
) -> OpeningRangeConfig:
    """Reconstruct the exact registered strategy version owned by an older run."""

    if strategy_version == "FROZEN_V1":
        return OpeningRangeConfig(expected_feed=Feed.IEX)
    if strategy_version == REGISTERED_V1R2_STRATEGY_VERSION:
        return registered_v1r2_config(expected_feed=Feed.IEX)
    raise SessionEngineError("prior session strategy version is not registered")


class SessionEngineError(RuntimeError):
    """The production session cannot continue without weakening a fixed gate."""


class SessionStatus(str, Enum):
    NEXT_SESSION_DUE = "NEXT_SESSION_DUE"
    WAITING_FOR_OPEN = "WAITING_FOR_OPEN"
    SCANNING = "SCANNING"
    NO_TRADE = "NO_TRADE"
    ENTRY_SUBMITTED = "ENTRY_SUBMITTED"
    POSITION_MANAGED = "POSITION_MANAGED"
    COMPLETE = "COMPLETE"
    RECOVERY_DUE = "RECOVERY_DUE"
    SAFE_DISABLED = "SAFE_DISABLED"
    BLOCKED_SAFE = "BLOCKED_SAFE"


@dataclass(frozen=True, slots=True)
class TradeUpdateObservation:
    """Sanitized health/evidence returned by an injected paper stream."""

    healthy: bool
    observed_at_utc: datetime
    event_ids: tuple[str, ...] = ()
    client_order_ids: tuple[str, ...] = ()
    connected: bool = False
    reconnects: int = 0
    terminal_reason: str = "not_configured"

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "trade update observation"),
        )
        if any(not isinstance(value, str) or not value for value in self.event_ids):
            raise ValueError("trade-update event IDs must be nonblank")
        if any(
            not isinstance(value, str) or not value for value in self.client_order_ids
        ):
            raise ValueError("trade-update client order IDs must be nonblank")
        if isinstance(self.reconnects, bool) or self.reconnects < 0:
            raise ValueError("trade-update reconnect count is invalid")


class TradeUpdateSource(Protocol):
    def poll(
        self,
        *,
        run_id: str,
        owned_client_order_ids: Sequence[str],
        deadline_at_utc: datetime,
    ) -> TradeUpdateObservation: ...


class BoundedPaperTradeUpdatePoller:
    """Adapt the existing bounded paper observer to a one-tick source.

    The observer authenticates only to Alpaca's fixed paper trade-update
    endpoint.  Each poll is bounded; REST reconciliation still follows every
    observation so a reconnect gap cannot manufacture broker truth.
    """

    def __init__(self, observer: object, *, ttl_seconds: float = 1.0) -> None:
        if isinstance(ttl_seconds, bool) or not 0 < float(ttl_seconds) <= 5:
            raise ValueError("trade-update poll TTL must be in (0, 5]")
        method = getattr(observer, "observe", None)
        if not callable(method):
            raise TypeError("paper trade-update observer is invalid")
        self._observer = observer
        self._ttl = float(ttl_seconds)

    def poll(
        self,
        *,
        run_id: str,
        owned_client_order_ids: Sequence[str],
        deadline_at_utc: datetime,
    ) -> TradeUpdateObservation:
        del run_id, owned_client_order_ids
        deadline = require_utc(deadline_at_utc, "trade update deadline")
        observation = self._observer.observe(
            ttl_seconds=self._ttl,
            max_reconnects=2,
        )
        ended = require_utc(getattr(observation, "ended_at_utc"), "stream end")
        if ended > deadline:
            raise SessionEngineError("trade-update observation exceeded its deadline")
        events = tuple(getattr(observation, "events", ()))
        event_ids = tuple(str(getattr(item, "event_id", "")) for item in events)
        client_order_ids = tuple(
            str(getattr(getattr(item, "broker_order", None), "client_order_id", ""))
            for item in events
        )
        if any(not value for value in event_ids):
            raise SessionEngineError("trade-update stream emitted an invalid event")
        if any(not value for value in client_order_ids):
            raise SessionEngineError("trade-update stream order identity is invalid")
        return TradeUpdateObservation(
            healthy=bool(getattr(observation, "healthy", False)),
            observed_at_utc=ended,
            event_ids=event_ids,
            client_order_ids=client_order_ids,
            connected=int(getattr(observation, "successful_connections", 0)) > 0,
            reconnects=int(getattr(observation, "reconnects", 0)),
            terminal_reason=str(getattr(observation, "terminal_reason", "unknown")),
        )


class SessionDataSource(Protocol):
    """Read-only market source; implementations have no order methods."""

    def calendar(
        self, start_date: date, end_date: date, *, deadline_at_utc: datetime
    ) -> OfficialSessionCalendar: ...

    def closed_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]: ...

    def latest_quote(
        self, symbol: str, *, deadline_at_utc: datetime
    ) -> MarketQuote: ...


def _bar_from_envelope(event: object) -> MarketBar:
    payload = getattr(event, "payload", None)
    if not isinstance(payload, Mapping):
        raise SessionEngineError("bar event payload is invalid")
    return MarketBar(
        event_id=str(getattr(event, "event_id")),
        symbol=str(getattr(event, "symbol")),
        start_at=require_utc(getattr(event, "exchange_timestamp"), "bar start"),
        end_at=require_utc(getattr(event, "exchange_timestamp"), "bar start")
        + timedelta(minutes=1),
        available_at=require_utc(getattr(event, "available_at"), "bar availability"),
        open=Decimal(str(payload["open"])),
        high=Decimal(str(payload["high"])),
        low=Decimal(str(payload["low"])),
        close=Decimal(str(payload["close"])),
        volume=Decimal(str(payload["volume"])),
        feed=Feed(str(payload["feed"])),
        sequence=getattr(event, "sequence", None),
    )


class AlpacaRestSessionDataSource:
    """Fixed-origin official-calendar and bounded IEX REST catch-up source."""

    def __init__(
        self,
        *,
        calendar_rest: AlpacaOfficialCalendarRest,
        market_data_rest: AlpacaMarketDataRest,
        specification_sha256: str,
    ) -> None:
        if not _SHA256.fullmatch(specification_sha256):
            raise ValueError("Strategy Specification hash must be lowercase SHA-256")
        self._calendar = calendar_rest
        self._market = market_data_rest
        self._specification_sha256 = specification_sha256

    def calendar(
        self, start_date: date, end_date: date, *, deadline_at_utc: datetime
    ) -> OfficialSessionCalendar:
        return self._calendar.calendar(
            start_date,
            end_date,
            deadline_at_utc=deadline_at_utc,
        )

    def closed_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        as_of = require_utc(as_of_utc, "bar as_of")
        end = min(as_of, session.close_utc)
        if end <= session.open_utc:
            return ()
        context = AlpacaEventContext(
            run_id=run_id,
            session_id=session.session_date.isoformat(),
            code_version=SESSION_ENGINE_VERSION,
            config_hash=self._specification_sha256,
            risk_policy_hash=POLICY_HASH,
            strategy_id=STRATEGY_ID,
            model_id=MODEL_ID,
        )
        batch: EventBatch = self._market.historical_bar_batch(
            symbol,
            feed=Feed.IEX,
            start_at_utc=session.open_utc,
            end_at_utc=end,
            context=context,
            page_size=500,
            max_pages=2,
            max_events=500,
            deadline_at_utc=min(
                end + timedelta(seconds=20), as_of + timedelta(seconds=20)
            ),
        )
        events = batch.require_complete()
        bars = tuple(_bar_from_envelope(event) for event in events)
        return tuple(bar for bar in bars if bar.end_at <= as_of)

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        return self._market.latest_quote(
            symbol,
            feed=Feed.IEX,
            deadline_at_utc=deadline_at_utc,
        )


class RiskSnapshotSource(Protocol):
    """GET-only causal account/portfolio evidence for V8 sizing."""

    def capture_and_persist_startup(
        self,
        session: MarketSession,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot: ...

    def capture_decision_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        decision_at_utc: datetime,
    ) -> RiskBudgetSnapshot: ...

    def capture_management_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        observed_not_before_utc: datetime,
    ) -> RiskBudgetSnapshot: ...

    def capture_flat_drawdown_recovery_observation(
        self,
    ) -> Mapping[str, object]: ...


@dataclass(frozen=True, slots=True)
class PercentageEntryOutcome:
    """Exact V8 decision evidence returned by the guarded canary bridge."""

    canary_result: CanaryResult
    risk_snapshot: RiskBudgetSnapshot
    size_request: PercentEquitySizeRequest
    risk_decision: PercentEquityRiskDecision
    execution_candidate: TradeCandidate
    source_candidate_sha256: str
    candidate_proof_sha256: str

    def __post_init__(self) -> None:
        for name in ("source_candidate_sha256", "candidate_proof_sha256"):
            if not _SHA256.fullmatch(getattr(self, name)):
                raise ValueError(f"{name} must be lowercase SHA-256")
        if (
            self.risk_decision.policy_sha256 != self.risk_snapshot.policy.policy_sha256
            or self.risk_decision.snapshot_sha256 != self.risk_snapshot.snapshot_sha256
            or self.risk_decision.request_sha256 != self.size_request.request_sha256
        ):
            raise ValueError("percentage-entry outcome risk hashes disagree")
        if not self.risk_decision.approved:
            raise ValueError("canary bridge cannot submit an unapproved V8 decision")
        if (
            self.execution_candidate.base_notional is not None
            or self.execution_candidate.base_quantity
            != self.risk_decision.approved_quantity
        ):
            raise ValueError("execution candidate differs from approved V8 quantity")

    @property
    def decision_sha256(self) -> str:
        return self.risk_decision.decision_sha256


class CanarySessionStack(Protocol):
    """The narrow resource set supplied by the guarded composition root."""

    controller: AutonomyController
    store: object
    lease: object
    arm_token: PaperArmToken
    broker: object
    executor: object
    canary: AutonomousPaperCanary

    def start_percentage_entry(
        self,
        original_candidate: TradeCandidate,
        context: RiskContext,
        proof: FrozenCandidateProof,
        risk_snapshot: RiskBudgetSnapshot,
        size_request: PercentEquitySizeRequest,
        controller_revision: int,
    ) -> PercentageEntryOutcome: ...

    def renew_session_authority(
        self,
        *,
        official_session_open_utc: datetime,
        official_session_close_utc: datetime,
    ) -> bool: ...

    def close(self) -> None: ...


class CanaryStackFactory(Protocol):
    def __call__(
        self,
        *,
        run_id: str,
        symbol: str,
        candidate_authority: FrozenV1CandidateAuthority,
        recovery_required: bool,
    ) -> CanarySessionStack: ...


@dataclass(frozen=True, slots=True)
class SessionRecord:
    session_date: str
    run_id: str
    open_utc: datetime
    close_utc: datetime
    calendar_sha256: str
    state: str
    next_run_at_utc: datetime
    strategy_version: str = "FROZEN_V1"
    strategy_specification_sha256: str | None = None
    strategy_manifest_byte_sha256: str | None = None
    risk_policy_sha256: str = SESSION_RISK_POLICY_SHA256
    active_risk_stage: str = "PAPER_CANARY"
    selected_symbol: str | None = None
    selected_signal_event_id: str | None = None
    selected_signal_created_at_utc: datetime | None = None
    locked_symbols: tuple[str, ...] = ()
    last_candidate_lock_sha256: str | None = None
    last_candidate_release_sha256: str | None = None
    terminal_reason: str | None = None
    receipt_sha256: str | None = None
    risk_snapshot_sha256: str | None = None
    risk_request_sha256: str | None = None
    risk_decision_sha256: str | None = None
    source_candidate_sha256: str | None = None
    candidate_proof_sha256: str | None = None
    approved_quantity: Decimal | None = None
    revision: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "open_utc", require_utc(self.open_utc, "session open"))
        object.__setattr__(
            self, "close_utc", require_utc(self.close_utc, "session close")
        )
        object.__setattr__(
            self,
            "next_run_at_utc",
            require_utc(self.next_run_at_utc, "next session run"),
        )
        if self.selected_signal_created_at_utc is not None:
            object.__setattr__(
                self,
                "selected_signal_created_at_utc",
                require_utc(self.selected_signal_created_at_utc, "selected signal"),
            )
        locked_symbols = tuple(
            str(symbol).strip().upper() for symbol in self.locked_symbols
        )
        object.__setattr__(self, "locked_symbols", locked_symbols)
        if (
            len(locked_symbols) != len(set(locked_symbols))
            or not set(locked_symbols).issubset(FROZEN_UNIVERSE)
            or len(locked_symbols) > MAX_SESSION_SYMBOL_LOCKS
        ):
            raise ValueError("session locked-symbol history is invalid")
        if self.selected_symbol is not None and (
            not locked_symbols or locked_symbols[-1] != self.selected_symbol
        ):
            raise ValueError("selected symbol differs from locked-symbol history")
        if self.last_candidate_release_sha256 is not None and not locked_symbols:
            raise ValueError("candidate release evidence requires a prior lock")
        if not _SHA256.fullmatch(self.calendar_sha256):
            raise ValueError("calendar hash is invalid")
        if self.strategy_version not in {
            "FROZEN_V1",
            REGISTERED_V1R2_STRATEGY_VERSION,
        }:
            raise ValueError("session strategy version is not registered")
        if (self.strategy_specification_sha256 is None) != (
            self.strategy_manifest_byte_sha256 is None
        ):
            raise ValueError("session strategy hashes must be present as a pair")
        for name in (
            "strategy_specification_sha256",
            "strategy_manifest_byte_sha256",
        ):
            value = getattr(self, name)
            if value is not None and not _SHA256.fullmatch(value):
                raise ValueError(f"{name} is invalid")

        registered_risk_policies = {
            item.stage.value: item.policy_sha256
            for item in (paper_canary_policy(), paper_standard_policy())
        }
        if (
            registered_risk_policies.get(self.active_risk_stage)
            != self.risk_policy_sha256
        ):
            raise ValueError("session risk stage and policy hash are not an exact pair")
        for name in (
            "receipt_sha256",
            "risk_snapshot_sha256",
            "risk_request_sha256",
            "risk_decision_sha256",
            "source_candidate_sha256",
            "candidate_proof_sha256",
            "last_candidate_lock_sha256",
            "last_candidate_release_sha256",
        ):
            value = getattr(self, name)
            if value is not None and not _SHA256.fullmatch(value):
                raise ValueError(f"{name} is invalid")
        if self.approved_quantity is not None and (
            not isinstance(self.approved_quantity, Decimal)
            or not self.approved_quantity.is_finite()
            or self.approved_quantity <= 0
        ):
            raise ValueError("approved_quantity must be a positive Decimal")

    @property
    def exhausted_symbols(self) -> tuple[str, ...]:
        """Return durable, symbol-scoped opportunities that may never be re-locked."""

        if self.selected_symbol is None:
            return self.locked_symbols
        return self.locked_symbols[:-1]

    @property
    def remaining_symbols(self) -> tuple[str, ...]:
        """Return the frozen-universe symbols that have not been attempted."""

        unavailable = frozenset(self.locked_symbols)
        return tuple(symbol for symbol in FROZEN_UNIVERSE if symbol not in unavailable)


class SessionStateStore:
    """Durable schedule and bounded immutable per-symbol lock history."""

    def __init__(self, database: Path) -> None:
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS autonomous_sessions_v1 (
                    session_date TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL UNIQUE,
                    open_utc TEXT NOT NULL,
                    close_utc TEXT NOT NULL,
                    calendar_sha256 TEXT NOT NULL,
                    state TEXT NOT NULL,
                    next_run_at_utc TEXT NOT NULL,
                    strategy_version TEXT,
                    strategy_specification_sha256 TEXT,
                    strategy_manifest_byte_sha256 TEXT,
                    risk_policy_sha256 TEXT NOT NULL,
                    active_risk_stage TEXT NOT NULL,
                    selected_symbol TEXT,
                    selected_signal_event_id TEXT,
                    selected_signal_created_at_utc TEXT,
                    locked_symbols_json TEXT NOT NULL DEFAULT '[]',
                    last_candidate_lock_sha256 TEXT,
                    last_candidate_release_sha256 TEXT,
                    terminal_reason TEXT,
                    receipt_sha256 TEXT,
                    risk_snapshot_sha256 TEXT,
                    risk_request_sha256 TEXT,
                    risk_decision_sha256 TEXT,
                    source_candidate_sha256 TEXT,
                    candidate_proof_sha256 TEXT,
                    approved_quantity TEXT,
                    revision INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS autonomous_next_due_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    scheduled_for_utc TEXT NOT NULL,
                    session_date TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                """
            )
            existing = {
                str(row[1])
                for row in connection.execute(
                    "PRAGMA table_info(autonomous_sessions_v1)"
                ).fetchall()
            }
            migrations = {
                "risk_snapshot_sha256": "TEXT",
                "risk_request_sha256": "TEXT",
                "risk_decision_sha256": "TEXT",
                "source_candidate_sha256": "TEXT",
                "candidate_proof_sha256": "TEXT",
                "approved_quantity": "TEXT",
                "strategy_version": "TEXT",
                "strategy_specification_sha256": "TEXT",
                "strategy_manifest_byte_sha256": "TEXT",
                "risk_policy_sha256": "TEXT",
                "active_risk_stage": "TEXT",
                "locked_symbols_json": "TEXT NOT NULL DEFAULT '[]'",
                "last_candidate_lock_sha256": "TEXT",
                "last_candidate_release_sha256": "TEXT",
            }
            for name, declaration in migrations.items():
                if name not in existing:
                    connection.execute(
                        "ALTER TABLE autonomous_sessions_v1 "
                        f"ADD COLUMN {name} {declaration}"
                    )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        return connection

    @contextmanager
    def _connection(self):  # type: ignore[no-untyped-def]
        connection = self._connect()
        try:
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def _record(row: sqlite3.Row) -> SessionRecord:
        def parsed(name: str) -> datetime | None:
            value = row[name]
            return None if value is None else datetime.fromisoformat(str(value))

        selected_symbol = row["selected_symbol"]
        try:
            locked_value = json.loads(str(row["locked_symbols_json"] or "[]"))
        except json.JSONDecodeError as exc:
            raise SessionEngineError(
                "persisted locked-symbol history is invalid"
            ) from exc
        if not isinstance(locked_value, list) or any(
            not isinstance(item, str) for item in locked_value
        ):
            raise SessionEngineError("persisted locked-symbol history is invalid")
        locked_symbols = tuple(locked_value)
        # Additive migration of a session locked by an older runtime preserves
        # its immutable symbol even though the legacy row has no history column.
        if not locked_symbols and selected_symbol is not None:
            locked_symbols = (str(selected_symbol),)
        return SessionRecord(
            session_date=str(row["session_date"]),
            run_id=str(row["run_id"]),
            open_utc=datetime.fromisoformat(str(row["open_utc"])),
            close_utc=datetime.fromisoformat(str(row["close_utc"])),
            calendar_sha256=str(row["calendar_sha256"]),
            state=str(row["state"]),
            next_run_at_utc=datetime.fromisoformat(str(row["next_run_at_utc"])),
            strategy_version=(
                "FROZEN_V1"
                if row["strategy_version"] is None
                else str(row["strategy_version"])
            ),
            strategy_specification_sha256=row["strategy_specification_sha256"],
            strategy_manifest_byte_sha256=row["strategy_manifest_byte_sha256"],
            risk_policy_sha256=(
                SESSION_RISK_POLICY_SHA256
                if row["risk_policy_sha256"] is None
                else str(row["risk_policy_sha256"])
            ),
            active_risk_stage=(
                "PAPER_CANARY"
                if row["active_risk_stage"] is None
                else str(row["active_risk_stage"])
            ),
            selected_symbol=selected_symbol,
            selected_signal_event_id=row["selected_signal_event_id"],
            selected_signal_created_at_utc=parsed("selected_signal_created_at_utc"),
            locked_symbols=locked_symbols,
            last_candidate_lock_sha256=row["last_candidate_lock_sha256"],
            last_candidate_release_sha256=row["last_candidate_release_sha256"],
            terminal_reason=row["terminal_reason"],
            receipt_sha256=row["receipt_sha256"],
            risk_snapshot_sha256=row["risk_snapshot_sha256"],
            risk_request_sha256=row["risk_request_sha256"],
            risk_decision_sha256=row["risk_decision_sha256"],
            source_candidate_sha256=row["source_candidate_sha256"],
            candidate_proof_sha256=row["candidate_proof_sha256"],
            approved_quantity=(
                None
                if row["approved_quantity"] is None
                else Decimal(str(row["approved_quantity"]))
            ),
            revision=int(row["revision"]),
        )

    def get(self, session_date: date | str) -> SessionRecord | None:
        key = (
            session_date.isoformat()
            if isinstance(session_date, date)
            else str(session_date)
        )
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM autonomous_sessions_v1 WHERE session_date=?", (key,)
            ).fetchone()
        return None if row is None else self._record(row)

    def ensure(
        self,
        session: MarketSession,
        calendar_hash: str,
        risk_policy: PercentEquityRiskPolicy | None = None,
        *,
        strategy_version: str = "FROZEN_V1",
        strategy_specification_sha256: str | None = None,
        strategy_manifest_byte_sha256: str | None = None,
    ) -> SessionRecord:
        selected_policy = risk_policy or SESSION_RISK_POLICY
        registered_policy_hashes = {
            item.policy_sha256
            for item in (paper_canary_policy(), paper_standard_policy())
        }
        if selected_policy.policy_sha256 not in registered_policy_hashes:
            raise SessionEngineError("session risk policy is not registered")
        if strategy_version not in {
            "FROZEN_V1",
            REGISTERED_V1R2_STRATEGY_VERSION,
        }:
            raise SessionEngineError("session strategy version is not registered")
        if (strategy_specification_sha256 is None) != (
            strategy_manifest_byte_sha256 is None
        ):
            raise SessionEngineError(
                "session strategy hashes must be present as a pair"
            )
        for value in (
            strategy_specification_sha256,
            strategy_manifest_byte_sha256,
        ):
            if value is not None and not _SHA256.fullmatch(value):
                raise SessionEngineError("session strategy hash is invalid")
        run_id = _run_id(session)
        with self._connection() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO autonomous_sessions_v1
                    (session_date,run_id,open_utc,close_utc,calendar_sha256,state,
                     next_run_at_utc,strategy_version,
                     strategy_specification_sha256,strategy_manifest_byte_sha256,
                     risk_policy_sha256,active_risk_stage,revision)
                VALUES(?,?,?,?,?,'SCHEDULED',?,?,?,?,?,?,0)
                """,
                (
                    session.session_date.isoformat(),
                    run_id,
                    session.open_utc.isoformat(),
                    session.close_utc.isoformat(),
                    calendar_hash,
                    session.open_utc.isoformat(),
                    strategy_version,
                    strategy_specification_sha256,
                    strategy_manifest_byte_sha256,
                    selected_policy.policy_sha256,
                    selected_policy.stage.value,
                ),
            )
            row = connection.execute(
                "SELECT * FROM autonomous_sessions_v1 WHERE session_date=?",
                (session.session_date.isoformat(),),
            ).fetchone()
        assert row is not None
        record = self._record(row)
        if (
            record.run_id != run_id
            or record.open_utc != session.open_utc
            or record.close_utc != session.close_utc
            or record.calendar_sha256 != calendar_hash
        ):
            raise SessionEngineError("persisted session differs from official calendar")
        if record.strategy_specification_sha256 is not None and (
            record.strategy_version != strategy_version
            or record.strategy_specification_sha256 != strategy_specification_sha256
            or record.strategy_manifest_byte_sha256 != strategy_manifest_byte_sha256
        ):
            raise SessionEngineError(
                "persisted session differs from its registered strategy lineage"
            )
        return record

    def demote_unstarted_session_to_canary(
        self,
        record: SessionRecord,
    ) -> SessionRecord:
        """Persist a Standard-to-Canary demotion before any candidate exists."""

        canary = paper_canary_policy()
        standard = paper_standard_policy()
        if (
            record.risk_policy_sha256 == canary.policy_sha256
            and record.active_risk_stage == canary.stage.value
        ):
            return record
        if (
            record.risk_policy_sha256 != standard.policy_sha256
            or record.active_risk_stage != standard.stage.value
            or record.selected_symbol is not None
            or record.risk_decision_sha256 is not None
            or record.approved_quantity is not None
        ):
            raise SessionEngineError(
                "only an unstarted Standard session may demote to Canary"
            )
        with self._connection() as connection:
            changed = connection.execute(
                """
                UPDATE autonomous_sessions_v1 SET
                    risk_policy_sha256=?,active_risk_stage=?,revision=revision+1
                WHERE session_date=? AND revision=? AND selected_symbol IS NULL
                    AND risk_decision_sha256 IS NULL AND approved_quantity IS NULL
                """,
                (
                    canary.policy_sha256,
                    canary.stage.value,
                    record.session_date,
                    record.revision,
                ),
            ).rowcount
        if changed != 1:
            raise SessionEngineError("concurrent session policy demotion rejected")
        updated = self.get(record.session_date)
        assert updated is not None
        return updated

    def lock_candidate(
        self,
        record: SessionRecord,
        *,
        symbol: str,
        signal_event_id: str,
        signal_created_at_utc: datetime,
        now_utc: datetime,
        candidate_lock_sha256: str | None = None,
    ) -> SessionRecord:
        created = require_utc(signal_created_at_utc, "signal created")
        now = require_utc(now_utc, "candidate lock time")
        selected_symbol = str(symbol).strip().upper()
        if selected_symbol not in FROZEN_UNIVERSE:
            raise SessionEngineError("candidate symbol is outside the frozen universe")
        if candidate_lock_sha256 is not None and not _SHA256.fullmatch(
            candidate_lock_sha256
        ):
            raise ValueError("candidate lock evidence hash is invalid")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM autonomous_sessions_v1 WHERE session_date=?",
                (record.session_date,),
            ).fetchone()
            if row is None:
                connection.execute("ROLLBACK")
                raise SessionEngineError("session disappeared before candidate lock")
            current = self._record(row)
            if current.selected_symbol is None:
                if selected_symbol in current.locked_symbols:
                    connection.execute("ROLLBACK")
                    raise SessionEngineError(
                        "a previously locked symbol cannot be selected again"
                    )
                if len(current.locked_symbols) >= MAX_SESSION_SYMBOL_LOCKS:
                    connection.execute("ROLLBACK")
                    raise SessionEngineError(
                        "all frozen-universe symbols are durably exhausted"
                    )
                if (
                    current.locked_symbols
                    and current.last_candidate_release_sha256 is None
                ):
                    connection.execute("ROLLBACK")
                    raise SessionEngineError(
                        "candidate successor-lock lineage is incomplete"
                    )
                locked_symbols = (*current.locked_symbols, selected_symbol)
                connection.execute(
                    """
                    UPDATE autonomous_sessions_v1 SET
                        selected_symbol=?, selected_signal_event_id=?,
                        selected_signal_created_at_utc=?, state='CANDIDATE_LOCKED',
                        next_run_at_utc=?, locked_symbols_json=?,
                        last_candidate_lock_sha256=?, revision=revision+1
                    WHERE session_date=?
                    """,
                    (
                        selected_symbol,
                        signal_event_id,
                        created.isoformat(),
                        now.isoformat(),
                        json.dumps(list(locked_symbols), separators=(",", ":")),
                        candidate_lock_sha256,
                        record.session_date,
                    ),
                )
            elif (
                current.selected_symbol != selected_symbol
                or current.selected_signal_event_id != signal_event_id
                or current.selected_signal_created_at_utc != created
            ):
                connection.execute("ROLLBACK")
                raise SessionEngineError(
                    "later candidate cannot replace the session lock"
                )
            connection.execute("COMMIT")
        locked = self.get(record.session_date)
        assert locked is not None
        return locked

    def release_candidate_for_symbol_expiry(
        self,
        record: SessionRecord,
        *,
        now_utc: datetime,
        release_evidence_sha256: str,
    ) -> SessionRecord | None:
        """Exhaust the active symbol and release only that lock for continued scan."""

        now = require_utc(now_utc, "candidate release time")
        if not _SHA256.fullmatch(release_evidence_sha256):
            raise ValueError("candidate release evidence hash is invalid")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM autonomous_sessions_v1 WHERE session_date=?",
                (record.session_date,),
            ).fetchone()
            if row is None:
                connection.execute("ROLLBACK")
                raise SessionEngineError("session disappeared before candidate release")
            current = self._record(row)
            releasable = (
                current.revision == record.revision
                and current.state == "CANDIDATE_LOCKED"
                and current.selected_symbol is not None
                and current.selected_signal_event_id is not None
                and current.selected_signal_created_at_utc is not None
                and current.locked_symbols[-1] == current.selected_symbol
                and current.last_candidate_lock_sha256 is not None
                and len(current.locked_symbols) <= MAX_SESSION_SYMBOL_LOCKS
                and current.risk_decision_sha256 is None
                and current.risk_request_sha256 is None
                and current.risk_snapshot_sha256 is None
                and current.source_candidate_sha256 is None
                and current.candidate_proof_sha256 is None
                and current.approved_quantity is None
            )
            if not releasable:
                connection.execute("ROLLBACK")
                return None
            changed = connection.execute(
                """
                UPDATE autonomous_sessions_v1 SET
                    selected_symbol=NULL,selected_signal_event_id=NULL,
                    selected_signal_created_at_utc=NULL,state='SCANNING',
                    next_run_at_utc=?,terminal_reason=?,
                    last_candidate_release_sha256=?,revision=revision+1
                WHERE session_date=? AND revision=?
                """,
                (
                    now.isoformat(),
                    "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                    release_evidence_sha256,
                    current.session_date,
                    current.revision,
                ),
            ).rowcount
            if changed != 1:
                connection.execute("ROLLBACK")
                return None
            connection.execute("COMMIT")
        released = self.get(record.session_date)
        assert released is not None
        return released

    def update(
        self,
        record: SessionRecord,
        *,
        state: str,
        next_run_at_utc: datetime,
        terminal_reason: str | None = None,
        receipt_sha256: str | None = None,
    ) -> SessionRecord:
        next_run = require_utc(next_run_at_utc, "next run")
        if receipt_sha256 is not None and not _SHA256.fullmatch(receipt_sha256):
            raise ValueError("receipt hash is invalid")
        with self._connection() as connection:
            changed = connection.execute(
                """
                UPDATE autonomous_sessions_v1 SET state=?,next_run_at_utc=?,
                    terminal_reason=?,receipt_sha256=COALESCE(?,receipt_sha256),
                    revision=revision+1
                WHERE session_date=? AND revision=?
                """,
                (
                    state,
                    next_run.isoformat(),
                    terminal_reason,
                    receipt_sha256,
                    record.session_date,
                    record.revision,
                ),
            ).rowcount
        if changed != 1:
            raise SessionEngineError("concurrent session state update rejected")
        updated = self.get(record.session_date)
        assert updated is not None
        return updated

    def record_percentage_outcome(
        self,
        record: SessionRecord,
        outcome: PercentageEntryOutcome,
    ) -> SessionRecord:
        """Bind one approved V8 sizing decision to the immutable session lock."""

        values = {
            "risk_snapshot_sha256": outcome.risk_snapshot.snapshot_sha256,
            "risk_request_sha256": outcome.size_request.request_sha256,
            "risk_decision_sha256": outcome.decision_sha256,
            "source_candidate_sha256": outcome.source_candidate_sha256,
            "candidate_proof_sha256": outcome.candidate_proof_sha256,
            "approved_quantity": outcome.risk_decision.approved_quantity,
        }
        existing = {
            name: getattr(record, name)
            for name in values
            if getattr(record, name) is not None
        }
        if existing and any(existing[name] != values[name] for name in existing):
            raise SessionEngineError("session percentage-risk outcome cannot change")
        with self._connection() as connection:
            changed = connection.execute(
                """
                UPDATE autonomous_sessions_v1 SET
                    risk_snapshot_sha256=?,risk_request_sha256=?,
                    risk_decision_sha256=?,source_candidate_sha256=?,
                    candidate_proof_sha256=?,approved_quantity=?,
                    revision=revision+1
                WHERE session_date=? AND revision=?
                """,
                (
                    values["risk_snapshot_sha256"],
                    values["risk_request_sha256"],
                    values["risk_decision_sha256"],
                    values["source_candidate_sha256"],
                    values["candidate_proof_sha256"],
                    format(values["approved_quantity"], "f"),
                    record.session_date,
                    record.revision,
                ),
            ).rowcount
        if changed != 1:
            raise SessionEngineError("concurrent percentage-risk outcome rejected")
        updated = self.get(record.session_date)
        assert updated is not None
        return updated

    def persist_next_due(
        self,
        session: MarketSession,
        *,
        reason_code: str,
        now_utc: datetime,
    ) -> None:
        now = require_utc(now_utc, "due time")
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO autonomous_next_due_v1
                    (singleton,scheduled_for_utc,session_date,reason_code,updated_at_utc)
                VALUES(1,?,?,?,?)
                ON CONFLICT(singleton) DO UPDATE SET
                    scheduled_for_utc=excluded.scheduled_for_utc,
                    session_date=excluded.session_date,
                    reason_code=excluded.reason_code,
                    updated_at_utc=excluded.updated_at_utc
                """,
                (
                    session.open_utc.isoformat(),
                    session.session_date.isoformat(),
                    reason_code,
                    now.isoformat(),
                ),
            )

    def next_due(self) -> Mapping[str, str] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM autonomous_next_due_v1 WHERE singleton=1"
            ).fetchone()
        return None if row is None else dict(row)

    def pending_owner_recovery(self) -> SessionRecord | None:
        """Return the oldest lifecycle that may still own broker exposure."""

        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT * FROM autonomous_sessions_v1
                WHERE state IN ('ENTRY_ACTIVE','RECOVERY_DUE')
                ORDER BY session_date, revision
                LIMIT 1
                """
            ).fetchone()
        return None if row is None else self._record(row)

    def require_render_shutdown_no_exposure_record(
        self,
        interrupted_at_utc: datetime,
    ) -> SessionRecord:
        """Return the sole interrupted session that provably reached no decision.

        This is intentionally narrower than owner recovery.  A session that
        selected a symbol, locked a candidate, persisted percentage-risk
        evidence, or entered an exposure-bearing state must use the existing
        exact-owner cleanup path instead.
        """

        interrupted = require_utc(interrupted_at_utc, "Render interruption time")
        with self._connection() as connection:
            connection.execute("BEGIN")
            integrity = connection.execute("PRAGMA quick_check").fetchall()
            rows = connection.execute(
                "SELECT * FROM autonomous_sessions_v1 ORDER BY session_date,revision"
            ).fetchall()
            if len(integrity) != 1 or str(integrity[0][0]).lower() != "ok":
                raise SessionEngineError("session state integrity check failed")
            records = tuple(self._record(row) for row in rows)

        if any(record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"} for record in records):
            raise SessionEngineError("owner-scoped session recovery remains pending")
        matching = tuple(
            record
            for record in records
            if record.open_utc <= interrupted <= record.close_utc
        )
        if len(matching) != 1:
            raise SessionEngineError(
                "Render interruption does not bind one official session"
            )
        record = matching[0]
        absent = (
            record.selected_symbol,
            record.selected_signal_event_id,
            record.selected_signal_created_at_utc,
            record.last_candidate_lock_sha256,
            record.last_candidate_release_sha256,
            record.risk_snapshot_sha256,
            record.risk_request_sha256,
            record.risk_decision_sha256,
            record.source_candidate_sha256,
            record.candidate_proof_sha256,
            record.approved_quantity,
        )
        if (
            record.state != "BLOCKED_SAFE"
            or record.terminal_reason
            not in _RENDER_SHUTDOWN_NO_EXPOSURE_TERMINAL_REASONS
            or record.locked_symbols
            or any(value is not None for value in absent)
            or record.receipt_sha256 is None
            or _SHA256.fullmatch(record.receipt_sha256) is None
        ):
            raise SessionEngineError(
                "Render interrupted session is not a no-exposure lifecycle"
            )
        return record


class ImmutableSessionEvidence:
    """Append-only, content-addressed evidence used by nightly research."""

    def __init__(self, root: Path) -> None:
        selected = canonical_path(root)
        if path_has_link_component(selected):
            raise SessionEngineError(
                "session evidence root contains a link or reparse point"
            )
        selected.mkdir(parents=True, exist_ok=True)
        if path_has_link_component(selected) or not selected.is_dir():
            raise SessionEngineError("session evidence root is unavailable or unsafe")
        self.root = selected
        self._kind_by_sha256: dict[str, str] = {}

    def _safe_directory(self, path: Path, *, parent: Path) -> Path:
        selected = canonical_path(path)
        if selected.parent != parent or path_has_link_component(selected):
            raise SessionEngineError(
                "session evidence directory escaped or contains a link"
            )
        selected.mkdir(exist_ok=True)
        if path_has_link_component(selected) or not selected.is_dir():
            raise SessionEngineError("session evidence directory is unsafe")
        return selected

    @staticmethod
    def _read_regular_file(path: Path) -> bytes:
        flags = os.O_RDONLY | int(getattr(os, "O_NOFOLLOW", 0))
        descriptor = os.open(path, flags)
        try:
            metadata = os.fstat(descriptor)
            if not stat.S_ISREG(metadata.st_mode):
                raise SessionEngineError("session evidence leaf is not a regular file")
            with os.fdopen(descriptor, "rb", closefd=False) as handle:
                return handle.read()
        finally:
            os.close(descriptor)

    def _write_once(self, path: Path, encoded: bytes) -> None:
        if path_has_link_component(path):
            raise SessionEngineError("session evidence path contains a link")
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | int(getattr(os, "O_NOFOLLOW", 0))
        )
        try:
            descriptor = os.open(path, flags, 0o600)
        except FileExistsError:
            if path_has_link_component(path) or self._read_regular_file(path) != encoded:
                raise SessionEngineError("content-addressed evidence was altered") from None
            return
        try:
            with os.fdopen(descriptor, "wb", closefd=False) as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
        finally:
            os.close(descriptor)
        if path_has_link_component(path):
            raise SessionEngineError("session evidence path changed after write")

    def append(self, kind: str, payload: object) -> str:
        if not re.fullmatch(r"[a-z][a-z0-9_]{2,47}", kind):
            raise ValueError("evidence kind is invalid")
        document = {
            "schema_version": SESSION_EVIDENCE_SCHEMA,
            "kind": kind,
            "payload": payload,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }
        encoded = canonical_json(document).encode("utf-8") + b"\n"
        digest = hashlib.sha256(encoded).hexdigest()
        kind_root = self._safe_directory(self.root / kind, parent=self.root)
        directory = self._safe_directory(kind_root / digest[:2], parent=kind_root)
        path = directory / f"{digest}.json"
        if canonical_path(path).parent != directory:
            raise SessionEngineError("session evidence leaf escaped its shard")
        self._write_once(path, encoded)
        self._kind_by_sha256[digest] = kind
        return digest

    def references(self, digests: Sequence[str]) -> tuple[dict[str, str], ...]:
        """Resolve exact kind/digest pairs without recursive evidence traversal."""

        selected = tuple(dict.fromkeys(digests))
        if any(not isinstance(item, str) or _SHA256.fullmatch(item) is None for item in selected):
            raise SessionEngineError("session evidence reference digest is invalid")
        references: list[dict[str, str]] = []
        for digest in selected:
            kind = self._kind_by_sha256.get(digest)
            if kind is None:
                kind = self._recover_kind(digest)
            references.append({"kind": kind, "sha256": digest})
        return tuple(references)

    def read_document(self, kind: str, digest: str) -> Mapping[str, object]:
        """Read one exact content-addressed document without directory discovery."""

        if re.fullmatch(r"[a-z][a-z0-9_]{2,47}", kind) is None:
            raise SessionEngineError("session evidence kind is invalid")
        if _SHA256.fullmatch(digest) is None:
            raise SessionEngineError("session evidence digest is invalid")
        kind_root = canonical_path(self.root / kind)
        shard = canonical_path(kind_root / digest[:2])
        path = canonical_path(shard / f"{digest}.json")
        if (
            kind_root.parent != self.root
            or shard.parent != kind_root
            or path.parent != shard
            or path_has_link_component(path)
        ):
            raise SessionEngineError("session evidence read escaped its exact shard")
        raw = self._read_regular_file(path)
        if len(raw) > 4 * 1024 * 1024 or hashlib.sha256(raw).hexdigest() != digest:
            raise SessionEngineError("session evidence content hash differs")
        try:
            document = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SessionEngineError("session evidence is not strict JSON") from exc
        if (
            not isinstance(document, Mapping)
            or document.get("schema_version") != SESSION_EVIDENCE_SCHEMA
            or document.get("kind") != kind
            or document.get("live_money_authority") != LIVE_MONEY_AUTHORITY
        ):
            raise SessionEngineError("session evidence envelope differs")
        return document

    def _recover_kind(self, digest: str) -> str:
        entries = 0
        match: str | None = None
        with os.scandir(self.root) as children:
            for child in children:
                entries += 1
                if entries > 128:
                    raise SessionEngineError(
                        "session evidence kind recovery exceeds its fixed bound"
                    )
                kind = child.name
                if re.fullmatch(r"[a-z][a-z0-9_]{2,47}", kind) is None:
                    continue
                kind_root = canonical_path(self.root / kind)
                candidate = canonical_path(
                    kind_root / digest[:2] / f"{digest}.json"
                )
                if (
                    kind_root.parent != self.root
                    or path_has_link_component(candidate)
                    or not candidate.is_file()
                ):
                    continue
                raw = self._read_regular_file(candidate)
                if hashlib.sha256(raw).hexdigest() != digest:
                    raise SessionEngineError(
                        "session evidence reference content hash differs"
                    )
                try:
                    document = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise SessionEngineError(
                        "session evidence reference is not strict JSON"
                    ) from exc
                if not isinstance(document, dict) or document.get("kind") != kind:
                    raise SessionEngineError(
                        "session evidence reference kind differs"
                    )
                if match is not None:
                    raise SessionEngineError(
                        "session evidence digest maps to multiple kinds"
                    )
                match = kind
        if match is None:
            raise SessionEngineError("session evidence reference is unavailable")
        self._kind_by_sha256[digest] = match
        return match

    def append_receipt(self, payload: object) -> str:
        digest = self.append("session_receipt", payload)
        inbox = self._safe_directory(
            self.root / "nightly_inbox",
            parent=self.root,
        )
        pointer = inbox / f"{digest}.json"
        body = (
            json.dumps(
                {
                    "schema_version": SESSION_EVIDENCE_SCHEMA,
                    "session_receipt_sha256": digest,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
            + b"\n"
        )
        if canonical_path(pointer).parent != inbox:
            raise SessionEngineError("nightly evidence pointer escaped its inbox")
        self._write_once(pointer, body)
        return digest


@dataclass(frozen=True, slots=True)
class ScheduledSessionResult:
    status: SessionStatus
    reason_codes: tuple[str, ...]
    observed_at_utc: datetime
    run_id: str | None = None
    session_date: str | None = None
    next_run_at_utc: datetime | None = None
    selected_symbol: str | None = None
    broker_mutations: int = 0
    execution_lease_active: bool = False
    full_autonomy_proven: bool = False
    receipt_sha256: str | None = None
    risk_policy_sha256: str = SESSION_RISK_POLICY_SHA256
    active_risk_stage: str = "PAPER_CANARY"
    risk_budget_snapshot_sha256: str | None = None
    percentage_risk_request_sha256: str | None = None
    percentage_risk_decision_sha256: str | None = None
    source_candidate_sha256: str | None = None
    candidate_proof_sha256: str | None = None
    approved_quantity: Decimal | None = None
    percentage_risk_authority: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "result time")
        )
        if self.next_run_at_utc is not None:
            object.__setattr__(
                self,
                "next_run_at_utc",
                require_utc(self.next_run_at_utc, "result next run"),
            )
        if not self.reason_codes:
            raise ValueError("session result requires a reason code")
        if self.full_autonomy_proven and not self.execution_lease_active:
            raise ValueError("active autonomy requires a held executor lease")
        for name in (
            "risk_policy_sha256",
            "risk_budget_snapshot_sha256",
            "percentage_risk_request_sha256",
            "percentage_risk_decision_sha256",
            "source_candidate_sha256",
            "candidate_proof_sha256",
        ):
            value = getattr(self, name)
            if value is not None and not _SHA256.fullmatch(value):
                raise ValueError(f"{name} must be lowercase SHA-256")
        if self.active_risk_stage not in {"PAPER_CANARY", "PAPER_STANDARD"}:
            raise ValueError("active_risk_stage must be an exact registered V8 stage")
        if self.percentage_risk_authority and (
            self.risk_budget_snapshot_sha256 is None
            or self.percentage_risk_request_sha256 is None
            or self.percentage_risk_decision_sha256 is None
            or self.source_candidate_sha256 is None
            or self.candidate_proof_sha256 is None
            or self.approved_quantity is None
        ):
            raise ValueError("percentage risk authority requires complete evidence")
        if self.approved_quantity is not None and (
            not isinstance(self.approved_quantity, Decimal)
            or not self.approved_quantity.is_finite()
            or self.approved_quantity <= 0
        ):
            raise ValueError("approved quantity must be a positive Decimal")

    def to_mapping(self) -> dict[str, object]:
        return {
            "status": self.status.value,
            "reason_codes": list(self.reason_codes),
            "observed_at_utc": self.observed_at_utc.isoformat(),
            "run_id": self.run_id,
            "session_date": self.session_date,
            "next_run_at_utc": (
                None
                if self.next_run_at_utc is None
                else self.next_run_at_utc.isoformat()
            ),
            "selected_symbol": self.selected_symbol,
            "broker_mutations": self.broker_mutations,
            "execution_lease_active": self.execution_lease_active,
            "full_autonomy_proven": self.full_autonomy_proven,
            "receipt_sha256": self.receipt_sha256,
            "risk_budget_snapshot_sha256": self.risk_budget_snapshot_sha256,
            "percentage_risk_request_sha256": (self.percentage_risk_request_sha256),
            "percentage_risk_decision_sha256": (self.percentage_risk_decision_sha256),
            "source_candidate_sha256": self.source_candidate_sha256,
            "candidate_proof_sha256": self.candidate_proof_sha256,
            "approved_quantity": self.approved_quantity,
            "percentage_risk_authority": self.percentage_risk_authority,
            "paper_host": PAPER_HOST,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "strategy_id": STRATEGY_ID,
            "broker_lifecycle_validation_cap": "$25 TEST-ONLY",
            "production_position_sizing_method": "FIXED_FRACTIONAL_STOP_RISK",
            "risk_denominator": "ACCOUNT_EQUITY_NOT_BUYING_POWER",
            "active_risk_stage": self.active_risk_stage,
            "execution_profile": INITIAL_CANARY_PROFILE_ID,
            "risk_policy_sha256": self.risk_policy_sha256,
            "production_paper_risk_profile": active_production_paper_risk_profile(
                active_risk_stage=self.active_risk_stage,
                risk_policy_sha256=self.risk_policy_sha256,
            ),
            "sizing_authority": (
                "CURRENT_SNAPSHOT_AND_PERCENT_DECISION_APPROVED"
                if self.percentage_risk_authority
                else "DISABLED_CURRENT_RISK_EVIDENCE_REQUIRED"
            ),
            "github_runtime_authority": "NONE",
            "automatic_source_mutation": "DISABLED",
        }


def _run_id(session: MarketSession) -> str:
    material = {
        "engine": SESSION_ENGINE_VERSION,
        "strategy": STRATEGY_ID,
        "session": session.checksum,
    }
    return (
        "autocanary_"
        + session.session_date.strftime("%Y%m%d")
        + "_"
        + canonical_sha256(material)[:20]
    )


def _gap_free(bars: Sequence[MarketBar], session: MarketSession) -> bool:
    if not bars:
        return False
    if bars[0].start_at != session.open_utc:
        return False
    return len({bar.event_id for bar in bars}) == len(bars) and all(
        left.end_at == right.start_at for left, right in zip(bars, bars[1:])
    )


def _next_session(
    calendar: OfficialSessionCalendar,
    *,
    local_date: date,
    now_utc: datetime,
    lookahead_days: int,
) -> MarketSession | None:
    now = require_utc(now_utc, "next session clock")
    for offset in range(lookahead_days + 1):
        candidate_date = local_date + timedelta(days=offset)
        candidate = calendar.session_on(candidate_date)
        if candidate is not None and candidate.close_utc > now:
            return candidate
    return None


class ScheduledPaperSessionEngine:
    """Run one official-session deterministic paper canary lifecycle."""

    _quote_completability_lock_in_scan = False

    def __init__(
        self,
        *,
        state_root: Path,
        controller: AutonomyController,
        data_source: SessionDataSource,
        risk_snapshot_source: RiskSnapshotSource,
        stack_factory: CanaryStackFactory,
        trade_updates: TradeUpdateSource,
        specification_sha256: str,
        manifest_byte_sha256: str | None = None,
        recovery_specification_sha256: str | None = None,
        recovery_manifest_byte_sha256: str | None = None,
        risk_policy: PercentEquityRiskPolicy | None = None,
        now: Callable[[], datetime] | None = None,
        sleeper: Callable[[float], None] | None = None,
        poll_interval: timedelta = DEFAULT_POLL_INTERVAL,
    ) -> None:
        if not _SHA256.fullmatch(specification_sha256):
            raise ValueError("Strategy Specification hash must be lowercase SHA-256")
        if manifest_byte_sha256 is not None and not _SHA256.fullmatch(
            manifest_byte_sha256
        ):
            raise ValueError("strategy manifest hash must be lowercase SHA-256")
        if recovery_specification_sha256 is not None and not _SHA256.fullmatch(
            recovery_specification_sha256
        ):
            raise ValueError("recovery specification hash must be lowercase SHA-256")
        if recovery_manifest_byte_sha256 is not None and not _SHA256.fullmatch(
            recovery_manifest_byte_sha256
        ):
            raise ValueError("recovery manifest hash must be lowercase SHA-256")
        if poll_interval <= timedelta(0) or poll_interval > MAX_POLL_INTERVAL:
            raise ValueError("session poll interval must be in (0, 5 seconds]")
        self.state_root = Path(state_root).resolve()
        self.controller = controller
        self.data_source = data_source
        self.risk_snapshot_source = risk_snapshot_source
        self.stack_factory = stack_factory
        self.trade_updates = trade_updates
        self.specification_sha256 = specification_sha256
        self.manifest_byte_sha256 = manifest_byte_sha256
        self.recovery_specification_sha256 = (
            recovery_specification_sha256 or specification_sha256
        )
        self.recovery_manifest_byte_sha256 = (
            recovery_manifest_byte_sha256
            if recovery_manifest_byte_sha256 is not None
            else manifest_byte_sha256
        )
        selected_risk_policy = risk_policy or SESSION_RISK_POLICY
        registered_policy_hashes = {
            paper_canary_policy().policy_sha256,
            paper_standard_policy().policy_sha256,
        }
        if (
            not isinstance(selected_risk_policy, PercentEquityRiskPolicy)
            or selected_risk_policy.policy_sha256 not in registered_policy_hashes
        ):
            raise ValueError("session risk policy is not an exact registered V8 stage")
        self.risk_policy = selected_risk_policy
        self._now = now or (lambda: datetime.now(UTC))
        if sleeper is None:
            import time

            sleeper = time.sleep
        self._sleep = sleeper
        self.poll_interval = poll_interval
        self.sessions = SessionStateStore(
            self.state_root / "autonomy" / "session_engine.sqlite3"
        )
        self.evidence = ImmutableSessionEvidence(
            self.state_root / "autonomy" / "session_evidence"
        )

    def _clock(self) -> datetime:
        return require_utc(self._now(), "session engine clock")

    def _bar_batch_evidence_payload(
        self,
        *,
        run_id: str,
        session: MarketSession,
        symbol: str,
        bars: Sequence[MarketBar],
        observed_at_utc: datetime,
    ) -> dict[str, object]:
        """Return the generic replay payload; production overrides this hook."""

        return {
            "run_id": run_id,
            "session_date": session.session_date.isoformat(),
            "symbol": symbol,
            "observed_at_utc": observed_at_utc,
            "bars": tuple(bars),
        }

    def _append_bar_batch_evidence(
        self,
        *,
        run_id: str,
        session: MarketSession,
        calendar_sha256: str | None,
        symbol: str,
        bars: Sequence[MarketBar],
        observed_at_utc: datetime,
    ) -> str:
        """Append generic replay evidence; production overrides this boundary."""

        del calendar_sha256
        return self.evidence.append(
            "bar_batch",
            self._bar_batch_evidence_payload(
                run_id=run_id,
                session=session,
                symbol=symbol,
                bars=bars,
                observed_at_utc=observed_at_utc,
            ),
        )

    def _terminal_bar_evidence_references(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
    ) -> tuple[tuple[str, ...], tuple[dict[str, object], ...] | None]:
        """Generic engines retain their exact evidence list unchanged."""

        del record, session
        return tuple(dict.fromkeys(evidence_hashes)), None

    def _strategy_lineage(
        self,
        record: SessionRecord,
    ) -> tuple[OpeningRangeConfig, str, str | None]:
        """Resolve and verify the immutable strategy binding owned by a run."""

        if record.strategy_version == REGISTERED_V1R2_STRATEGY_VERSION:
            config = _new_session_strategy_config()
            expected_specification = self.specification_sha256
            expected_manifest = self.manifest_byte_sha256
            if (
                record.strategy_specification_sha256 is None
                or record.strategy_manifest_byte_sha256 is None
            ):
                raise SessionEngineError(
                    "registered V1R2 session lacks durable strategy lineage"
                )
        elif record.strategy_version == "FROZEN_V1":
            config = _prior_session_recovery_strategy_config("FROZEN_V1")
            expected_specification = self.recovery_specification_sha256
            expected_manifest = self.recovery_manifest_byte_sha256
        else:
            raise SessionEngineError("persisted session strategy version is invalid")
        if record.strategy_specification_sha256 is not None and (
            record.strategy_specification_sha256 != expected_specification
            or record.strategy_manifest_byte_sha256 != expected_manifest
        ):
            raise SessionEngineError(
                "persisted session strategy lineage differs from runtime authority"
            )
        return config, expected_specification, expected_manifest

    def _restore_session_risk_policy(
        self, record: SessionRecord
    ) -> PercentEquityRiskPolicy:
        """Restore the exact policy frozen when this durable session began."""

        session_policies = {
            item.policy_sha256: item
            for item in (paper_canary_policy(), paper_standard_policy())
        }
        persisted_policy = session_policies.get(record.risk_policy_sha256)
        if (
            persisted_policy is None
            or persisted_policy.stage.value != record.active_risk_stage
        ):
            raise SessionEngineError("persisted session risk policy is invalid")
        self.risk_policy = persisted_policy
        return persisted_policy

    def _calendar(self, now: datetime) -> OfficialSessionCalendar:
        local_date = now.astimezone(NEW_YORK).date()
        deadline = now + timedelta(seconds=20)
        calendar = self.data_source.calendar(
            local_date,
            local_date + timedelta(days=CALENDAR_LOOKAHEAD_DAYS),
            deadline_at_utc=deadline,
        )
        if calendar.calendar_name != "XNYS" or not calendar.source.startswith("alpaca"):
            raise SessionEngineError("official Alpaca XNYS calendar is required")
        return calendar

    def _next_official_open_after(
        self, session: MarketSession, *, now_utc: datetime, reason_code: str
    ) -> datetime:
        """Resolve and durably schedule the next session without weekday guesses."""

        now = require_utc(now_utc, "next official open clock")
        start = session.session_date + timedelta(days=1)
        calendar = self.data_source.calendar(
            start,
            start + timedelta(days=CALENDAR_LOOKAHEAD_DAYS),
            deadline_at_utc=now + timedelta(seconds=20),
        )
        if calendar.calendar_name != "XNYS" or not calendar.source.startswith("alpaca"):
            raise SessionEngineError(
                "next session requires official Alpaca XNYS calendar"
            )
        for offset in range(CALENDAR_LOOKAHEAD_DAYS + 1):
            next_session = calendar.session_on(start + timedelta(days=offset))
            if next_session is not None:
                self.sessions.persist_next_due(
                    next_session,
                    reason_code=reason_code,
                    now_utc=now,
                )
                return next_session.open_utc
        raise SessionEngineError("no next official session in calendar coverage")

    def _enter_verified_flat_drawdown_recovery(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        reason: str,
    ) -> ScheduledSessionResult:
        """Enter SAFE_DISABLED from a fresh GET-only, verified-flat proof."""

        hashes = list(evidence_hashes)
        try:
            observation = (
                self.risk_snapshot_source.capture_flat_drawdown_recovery_observation()
            )
            counts = tuple(
                observation.get(name)
                for name in ("broker_positions", "open_orders", "unresolved_intents")
            )
            if (
                observation.get("schema_version")
                != "flat_drawdown_recovery_observation_v1"
                or not _SHA256.fullmatch(str(observation.get("state_sha256", "")))
                or observation.get("drawdown_lock_active") is not True
                or observation.get("reconciled_flat") is not True
                or observation.get("executor_lease_active") is not False
                or observation.get("paper_host") != PAPER_HOST
                or observation.get("broker_write_authority") != "NONE"
                or any(
                    isinstance(value, bool) or not isinstance(value, int) or value != 0
                    for value in counts
                )
            ):
                raise SessionEngineError(
                    "flat drawdown recovery observation is invalid"
                )
            hashes.append(
                self.evidence.append(
                    "drawdown_recovery_observation",
                    {
                        "run_id": record.run_id,
                        "session_date": record.session_date,
                        "observation": observation,
                    },
                )
            )
            status = self.controller.status()
            failure_states = {
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                AutonomyState.SAFE_DISABLED_STATE,
            }
            if status.state not in failure_states:
                status = self.controller.trip_safety(
                    reason_code="V8_PERCENTAGE_RISK_DRAWDOWN_LOCK",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            if status.state is AutonomyState.NO_NEW_ENTRIES:
                status = self.controller.transition(
                    AutonomyState.RECONCILE,
                    facts={
                        "new_entries_disabled": True,
                        "reconciliation_started": True,
                    },
                    reason_code="V8_DRAWDOWN_FLAT_RECONCILE",
                )
            if status.state is AutonomyState.RECONCILE:
                status = self.controller.transition(
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    facts={
                        "broker_state_observed": True,
                        "local_state_observed": True,
                        "ownership_classified": True,
                        "account_wide_cleanup_forbidden": True,
                    },
                    reason_code="V8_DRAWDOWN_FLAT_OWNERSHIP_VERIFIED",
                )
            if status.state is AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED:
                status = self.controller.transition(
                    AutonomyState.SAFE_DISABLED_STATE,
                    facts={
                        "owned_orders_terminal_or_absent": True,
                        "owned_positions_flat_or_quarantined": True,
                        "zero_unowned_mutations": True,
                        "executor_lease_released": True,
                    },
                    reason_code="V8_DRAWDOWN_FLAT_SAFE_DISABLED",
                )
            if status.state is not AutonomyState.SAFE_DISABLED_STATE:
                raise SessionEngineError(
                    "drawdown recovery did not reach SAFE_DISABLED"
                )
        except Exception:
            try:
                if self.controller.status().state not in {
                    AutonomyState.NO_NEW_ENTRIES,
                    AutonomyState.RECONCILE,
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    AutonomyState.SAFE_DISABLED_STATE,
                }:
                    self.controller.trip_safety(
                        reason_code="V8_PERCENTAGE_RISK_DRAWDOWN_LOCK",
                        facts={
                            "safety_failure_detected": True,
                            "new_entries_disabled": True,
                        },
                    )
            except Exception:
                pass
            return self._blocked_receipt(
                record,
                session,
                hashes,
                "DRAWDOWN_FLAT_RECOVERY_PROOF_UNAVAILABLE",
            )

        record = self.sessions.update(
            record,
            state="SAFE_DISABLED",
            next_run_at_utc=min(self._clock() + self.poll_interval, session.close_utc),
            terminal_reason=reason,
        )
        return self._receipt_result(
            record,
            session,
            hashes,
            SessionStatus.SAFE_DISABLED,
            (reason, "VERIFIED_FLAT_SAFE_DISABLED"),
            0,
        )

    def run(self, *, max_iterations: int | None = None) -> ScheduledSessionResult:
        """Run until terminal, next-session due, or an injected iteration bound.

        ``max_iterations`` exists only to make watchdog ticks and deterministic
        tests bounded.  A nonterminal bound persists the exact next due time;
        the next scheduled invocation resumes the same candidate/run.
        """

        if max_iterations is not None and (
            isinstance(max_iterations, bool) or max_iterations < 1
        ):
            raise ValueError("max_iterations must be a positive integer")
        now = self._clock()
        try:
            calendar = self._calendar(now)
        except (CalendarError, MarketDataAdapterError, SessionEngineError, ValueError):
            return ScheduledSessionResult(
                SessionStatus.BLOCKED_SAFE,
                ("OFFICIAL_CALENDAR_UNAVAILABLE",),
                now,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        local_date = now.astimezone(NEW_YORK).date()
        next_session = _next_session(
            calendar,
            local_date=local_date,
            now_utc=now,
            lookahead_days=CALENDAR_LOOKAHEAD_DAYS,
        )
        if next_session is None:
            return ScheduledSessionResult(
                SessionStatus.BLOCKED_SAFE,
                ("NO_OFFICIAL_SESSION_IN_COVERAGE",),
                now,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        pending_recovery = self.sessions.pending_owner_recovery()
        if pending_recovery is not None:
            return self._resume_prior_session_recovery(
                record=pending_recovery,
                recovery_session=next_session,
                calendar=calendar,
                now=now,
            )
        if now < next_session.open_utc:
            self.sessions.persist_next_due(
                next_session,
                reason_code="NEXT_OFFICIAL_RTH_OPEN",
                now_utc=now,
            )
            return ScheduledSessionResult(
                SessionStatus.WAITING_FOR_OPEN,
                ("OFFICIAL_SESSION_NOT_OPEN",),
                now,
                run_id=_run_id(next_session),
                session_date=next_session.session_date.isoformat(),
                next_run_at_utc=next_session.open_utc,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        if not next_session.contains(now):
            self.sessions.persist_next_due(
                next_session,
                reason_code="NEXT_OFFICIAL_RTH_OPEN",
                now_utc=now,
            )
            return ScheduledSessionResult(
                SessionStatus.NEXT_SESSION_DUE,
                ("OUTSIDE_OFFICIAL_RTH",),
                now,
                run_id=_run_id(next_session),
                session_date=next_session.session_date.isoformat(),
                next_run_at_utc=next_session.open_utc,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        session = next_session
        record = self.sessions.ensure(
            session,
            calendar.checksum,
            self.risk_policy,
            strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
            strategy_specification_sha256=self.specification_sha256,
            strategy_manifest_byte_sha256=self.manifest_byte_sha256,
        )
        controller_abort = self._external_session_fence_abort(
            record=record,
            session=session,
            evidence_hashes=[],
            stack=None,
            candidate=None,
            quote=None,
            broker_mutations=0,
            owner_recovery_required=record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"},
        )
        if controller_abort is not None:
            return controller_abort
        # The policy is fixed at the session's first durable creation. A later
        # process restart must resume management/recovery under that exact
        # binding even if the lifetime controller has since demoted the next
        # session to PAPER_CANARY.
        self._restore_session_risk_policy(record)
        repaired_terminal = self._repair_misclassified_completed_lifecycle(
            record=record,
            session=session,
        )
        if repaired_terminal is not None:
            return repaired_terminal
        try:
            startup_anchor = self.risk_snapshot_source.capture_and_persist_startup(
                session,
                self.risk_policy,
            )
            if startup_anchor.policy.policy_sha256 != self.risk_policy.policy_sha256:
                if (
                    self.risk_policy.policy_sha256
                    != paper_standard_policy().policy_sha256
                    or startup_anchor.policy.policy_sha256
                    != paper_canary_policy().policy_sha256
                    or startup_anchor.current_drawdown < Decimal("0.03")
                ):
                    raise SessionEngineError(
                        "startup risk anchor changed policy without drawdown demotion"
                    )
                record = self.sessions.demote_unstarted_session_to_canary(record)
                self.risk_policy = paper_canary_policy()
            startup_capture_complete = self._clock()
            if (
                startup_anchor.session_date != session.session_date
                or startup_anchor.policy.policy_sha256 != self.risk_policy.policy_sha256
                or not session.contains(startup_anchor.observed_at_utc)
                or startup_anchor.observed_at_utc > startup_capture_complete
            ):
                raise SessionEngineError("startup risk anchor is not session-bound")
            startup_evidence_sha256 = self.evidence.append(
                "risk_budget_snapshot",
                {
                    "phase": "official_rth_startup",
                    "run_id": record.run_id,
                    "session_date": record.session_date,
                    "risk_snapshot": startup_anchor,
                    "risk_snapshot_sha256": startup_anchor.snapshot_sha256,
                    "risk_policy_sha256": self.risk_policy.policy_sha256,
                },
            )
        except Exception:
            return self._blocked_receipt(
                record,
                session,
                (),
                "STARTUP_RISK_BUDGET_SNAPSHOT_UNAVAILABLE",
            )
        startup_controls = evaluate_percent_equity_controls(startup_anchor)
        if "DRAWDOWN_AT_OR_ABOVE_FIVE_PERCENT" in startup_controls.reason_codes:
            return self._enter_verified_flat_drawdown_recovery(
                record=record,
                session=session,
                evidence_hashes=(startup_evidence_sha256,),
                reason="PERCENTAGE_RISK_FIVE_PERCENT_SAFE_DISABLED",
            )
        if "DRAWDOWN_AT_OR_ABOVE_THREE_PERCENT" in startup_controls.reason_codes:
            return self._enter_verified_flat_drawdown_recovery(
                record=record,
                session=session,
                evidence_hashes=(startup_evidence_sha256,),
                reason="PERCENTAGE_RISK_DRAWDOWN_LOCK",
            )
        strategy_config, specification_sha256, manifest_byte_sha256 = (
            self._strategy_lineage(record)
        )
        strategy = OpeningRangeMomentumStrategy(strategy_config, calendar)
        authority = FrozenV1CandidateAuthority(
            strategy,
            specification_sha256=specification_sha256,
            manifest_byte_sha256=manifest_byte_sha256,
        )
        context = StrategyContext(
            run_id=record.run_id,
            correlation_id="session_" + session.session_date.strftime("%Y%m%d"),
            model_id=MODEL_ID,
        )
        return self._run_open_session(
            session=session,
            calendar=calendar,
            record=record,
            strategy=strategy,
            authority=authority,
            strategy_context=context,
            startup_risk_anchor=startup_anchor,
            startup_evidence_sha256=startup_evidence_sha256,
            max_iterations=max_iterations,
        )

    def _repair_misclassified_completed_lifecycle(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
    ) -> ScheduledSessionResult | None:
        """Correct the narrowly identified filled-flat legacy terminal row.

        An earlier restart sequence could persist ``SAFE_DISABLED`` after an
        exact owner exit, recover the controller, then revisit the expired
        candidate and overwrite the session as ``NO_TRADE``.  Repair only that
        exact classification when fresh GET-only paper truth and the durable
        run ledger prove a filled entry, a filled exit, and account-wide
        flatness.  This path has no execution adapter and creates no broker
        mutation.
        """

        if (
            record.state != "NO_TRADE"
            or record.terminal_reason != "LOCKED_CANDIDATE_EXPIRED_NO_TRADE"
            or record.selected_symbol not in FROZEN_UNIVERSE
            or record.approved_quantity is None
        ):
            return None
        expected_controller_reason = (
            "PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED"
        )
        status_before = self.controller.status()
        if (
            status_before.state is not AutonomyState.DETERMINISTIC_CANARY_READY
            or status_before.last_reason_code != expected_controller_reason
        ):
            return None
        risk_reader = getattr(
            self.risk_snapshot_source,
            "_risk_source",
            self.risk_snapshot_source,
        )
        store = getattr(risk_reader, "store", None)
        read_client = getattr(risk_reader, "read_client", None)
        if (
            store is None
            or read_client is None
            or getattr(read_client, "trading_host", None) != PAPER_HOST
        ):
            return None
        try:
            binding = store.get_account_binding()
            intents = tuple(store.list_intents(run_id=record.run_id))
            account = read_client.get_account()
            open_orders = tuple(read_client.list_open_orders())
            positions = tuple(read_client.list_positions())
            owned_positions = store.owned_positions(record.run_id)
            writer_lease = store.get_lease("order_writer")
            integrity_ok = bool(store.integrity_check())
            store_frozen = bool(store.is_frozen)
        except Exception:
            return None
        matching_entries = tuple(
            item
            for item in intents
            if item.intent.run_id == record.run_id
            and item.intent.symbol == record.selected_symbol
            and item.intent.purpose is OrderPurpose.ENTRY
            and item.intent.quantity == record.approved_quantity
            and item.state is OrderState.FILLED
        )
        matching_exits = tuple(
            item
            for item in intents
            if item.intent.run_id == record.run_id
            and item.intent.symbol == record.selected_symbol
            and item.intent.purpose is OrderPurpose.EXIT
            and item.intent.quantity == record.approved_quantity
            and item.state is OrderState.FILLED
        )
        status_after = self.controller.status()
        verified = bool(
            binding is not None
            and binding.dedicated
            and account.account_id == binding.account_id
            and account.status.upper() == "ACTIVE"
            and status_after.state is AutonomyState.DETERMINISTIC_CANARY_READY
            and status_after.last_reason_code == expected_controller_reason
            and status_after.revision == status_before.revision
            and len(intents) == 2
            and all(
                item.intent.run_id == record.run_id
                and item.intent.symbol == record.selected_symbol
                and item.intent.quantity == record.approved_quantity
                and item.intent.purpose in {OrderPurpose.ENTRY, OrderPurpose.EXIT}
                and item.state in TERMINAL_ORDER_STATES
                for item in intents
            )
            and len(matching_entries) == 1
            and len(matching_exits) == 1
            and not open_orders
            and not positions
            and not owned_positions
            and writer_lease is None
            and integrity_ok
            and not store_frozen
        )
        if not verified:
            return None
        proof_sha256 = self.evidence.append(
            "terminal_classification_correction",
            {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "prior_state": record.state,
                "prior_terminal_reason": record.terminal_reason,
                "corrected_state": "COMPLETE",
                "corrected_terminal_reason": "OWNER_SCOPED_LIFECYCLE_COMPLETE",
                "controller_state": status_after.state.value,
                "controller_reason_code": status_after.last_reason_code,
                "controller_revision": status_after.revision,
                "exact_run_intent_count": len(intents),
                "selected_symbol": record.selected_symbol,
                "approved_quantity": record.approved_quantity,
                "filled_entry_proven": True,
                "filled_exit_proven": True,
                "broker_open_order_count": 0,
                "broker_position_count": 0,
                "local_owned_position_count": 0,
                "writer_lease_active": False,
                "store_frozen": False,
                "paper_host": PAPER_HOST,
                "broker_mutations": 0,
            },
        )
        return self._complete_receipt(
            record,
            session,
            (proof_sha256,),
            CanaryResult(
                CanaryStatus.SAFE_DISABLED,
                ("VERIFIED_FLAT_TERMINAL_CLASSIFICATION_REPAIRED",),
                record.run_id,
                record.selected_symbol,
            ),
            0,
        )

    def _converge_completed_core_cleanup(
        self,
        *,
        record: SessionRecord,
        recovery_session: MarketSession,
        now: datetime,
    ) -> ScheduledSessionResult | None:
        """Persist a core-safe-disabled lifecycle after a narrow crash window.

        ``ProductionCanaryStack.finalize_verified_flat_cleanup`` transitions
        the core controller and clears its transient restart freeze before the
        session engine writes its receipt.  A process loss between those two
        durable operations leaves the session at ``RECOVERY_DUE`` even though
        no cleanup stack may be reconstructed from ``SAFE_DISABLED_STATE``.

        This convergence path has no mutation adapter.  It is admitted only by
        the exact core transition reason plus fresh, GET-only dedicated-paper
        account truth and the exact run's already-terminal ledger.
        """

        expected_reason = "AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED"
        status_before = self.controller.status()
        if (
            status_before.state is not AutonomyState.SAFE_DISABLED_STATE
            or status_before.last_reason_code != expected_reason
        ):
            return None
        # The production causal coordinator implements the risk protocol by
        # delegation.  Its private delegate is the already-injected,
        # GET-only ProductionPaperRiskSnapshotSource; no client is constructed
        # at this session boundary.
        risk_reader = getattr(
            self.risk_snapshot_source,
            "_risk_source",
            self.risk_snapshot_source,
        )
        store = getattr(risk_reader, "store", None)
        read_client = getattr(risk_reader, "read_client", None)
        if (
            store is None
            or read_client is None
            or getattr(read_client, "trading_host", None) != PAPER_HOST
        ):
            return None
        try:
            binding = store.get_account_binding()
            intents = tuple(store.list_intents(run_id=record.run_id))
            account = read_client.get_account()
            open_orders = tuple(read_client.list_open_orders())
            positions = tuple(read_client.list_positions())
            owned_positions = store.owned_positions(record.run_id)
            writer_lease = store.get_lease("order_writer")
            integrity_ok = bool(store.integrity_check())
            store_frozen = bool(store.is_frozen)
        except Exception:
            return None
        status_after = self.controller.status()
        verified = bool(
            binding is not None
            and binding.dedicated
            and account.account_id == binding.account_id
            and account.status.upper() == "ACTIVE"
            and status_after.state is AutonomyState.SAFE_DISABLED_STATE
            and status_after.last_reason_code == expected_reason
            and status_after.revision == status_before.revision
            and intents
            and all(
                getattr(item, "state", None) in TERMINAL_ORDER_STATES
                and getattr(getattr(item, "intent", None), "run_id", None)
                == record.run_id
                for item in intents
            )
            and not open_orders
            and not positions
            and not owned_positions
            and writer_lease is None
            and integrity_ok
            and not store_frozen
        )
        if not verified:
            return None
        proof_sha256 = self.evidence.append(
            "core_cleanup_convergence",
            {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "controller_state": status_after.state.value,
                "controller_reason_code": status_after.last_reason_code,
                "controller_revision": status_after.revision,
                "exact_run_intent_count": len(intents),
                "terminal_intent_count": len(intents),
                "broker_open_order_count": 0,
                "broker_position_count": 0,
                "local_owned_position_count": 0,
                "writer_lease_active": False,
                "store_frozen": False,
                "paper_host": PAPER_HOST,
                "broker_mutations": 0,
            },
        )
        return self._complete_receipt(
            record,
            recovery_session,
            (proof_sha256,),
            CanaryResult(
                CanaryStatus.SAFE_DISABLED,
                ("VERIFIED_FLAT_CORE_FINALIZATION_CONVERGED",),
                record.run_id,
                record.selected_symbol,
            ),
            0,
        )

    def _resume_prior_session_recovery(
        self,
        *,
        record: SessionRecord,
        recovery_session: MarketSession,
        calendar: OfficialSessionCalendar,
        now: datetime,
    ) -> ScheduledSessionResult:
        """Resolve an older run before the scheduler may scan a new session.

        This path is deliberately bounded.  Outside RTH it persists the next
        official recovery trigger without constructing a broker stack.  During
        RTH it composes cleanup-only authority for the exact prior run and
        delegates every mutation to the existing owner-scoped canary recovery.
        """

        # A pending prior run is selected before the current session is
        # created, so restore its frozen policy before *any* due/blocked return
        # or immutable receipt.  Current governance may already have demoted
        # future sessions to Canary; it cannot rewrite the older run as Canary.
        self._restore_session_risk_policy(record)

        converged = self._converge_completed_core_cleanup(
            record=record,
            recovery_session=recovery_session,
            now=now,
        )
        if converged is not None:
            return converged

        if not recovery_session.contains(now):
            self.sessions.persist_next_due(
                recovery_session,
                reason_code="PRIOR_OWNER_RECOVERY_NEXT_RTH",
                now_utc=now,
            )
            record = self.sessions.update(
                record,
                state="RECOVERY_DUE",
                next_run_at_utc=recovery_session.open_utc,
                terminal_reason="PRIOR_SESSION_OWNER_RECOVERY_DUE",
            )
            return ScheduledSessionResult(
                SessionStatus.RECOVERY_DUE,
                ("PRIOR_SESSION_OWNER_RECOVERY_DUE",),
                now,
                record.run_id,
                record.session_date,
                recovery_session.open_utc,
                record.selected_symbol,
                0,
                False,
                False,
                record.receipt_sha256,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        if record.selected_symbol not in FROZEN_UNIVERSE:
            return ScheduledSessionResult(
                SessionStatus.BLOCKED_SAFE,
                ("PRIOR_RECOVERY_SYMBOL_UNAVAILABLE",),
                now,
                record.run_id,
                record.session_date,
                min(now + self.poll_interval, recovery_session.close_utc),
                record.selected_symbol,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )

        strategy_config, specification_sha256, manifest_byte_sha256 = (
            self._strategy_lineage(record)
        )
        strategy = OpeningRangeMomentumStrategy(strategy_config, calendar)
        authority = FrozenV1CandidateAuthority(
            strategy,
            specification_sha256=specification_sha256,
            manifest_byte_sha256=manifest_byte_sha256,
        )
        stack: CanarySessionStack | None = None
        evidence_hashes: list[str] = []
        try:
            stack = self.stack_factory(
                run_id=record.run_id,
                symbol=record.selected_symbol,
                candidate_authority=authority,
                recovery_required=True,
            )
            flat_receipt = self._verified_flat_cleanup_receipt(
                stack=stack,
                record=record,
                session=recovery_session,
                evidence_hashes=evidence_hashes,
                broker_mutations=0,
            )
            if flat_receipt is not None:
                return flat_receipt
            entries = tuple(
                item
                for item in stack.store.list_intents(run_id=record.run_id)
                if item.intent.purpose is OrderPurpose.ENTRY
            )
            candidate = entries[0].candidate if len(entries) == 1 else None
            quote: MarketQuote | None
            try:
                quote = self.data_source.latest_quote(
                    record.selected_symbol,
                    deadline_at_utc=now + timedelta(seconds=5),
                )
                evidence_hashes.append(
                    self.evidence.append(
                        "quote",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "recovery_session_date": (
                                recovery_session.session_date.isoformat()
                            ),
                            "symbol": record.selected_symbol,
                            "quote": quote,
                            "purpose": "prior_session_owner_recovery",
                        },
                    )
                )
            except (MarketDataAdapterError, ValueError):
                quote = None
            try:
                observation = self._observe_trade_updates(stack, record)
                evidence_hashes.append(
                    self.evidence.append(
                        "trade_updates",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "observation": observation,
                            "purpose": "owner_scoped_recovery",
                        },
                    )
                )
            except Exception:
                # The stream is only an observation channel.  Exact REST
                # reconciliation by this run's durable client-order IDs still
                # advances a filled/canceled/rejected recovery lifecycle when
                # the stream is unavailable or reconnecting.
                stack.canary.synchronize_run(record.run_id)
            return self._recover_and_receipt(
                stack=stack,
                record=record,
                session=recovery_session,
                candidate=candidate,
                quote=quote,
                evidence_hashes=evidence_hashes,
                broker_mutations=0,
                reason=record.terminal_reason or "PRIOR_SESSION_OWNER_RECOVERY",
            )
        except Exception as error:
            exception_class = type(error).__name__
            stack_reference_acquired = stack is not None
            exception_message = _trusted_runtime_session_stack_message(error)
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", exception_class):
                exception_class = "Exception"
            try:
                evidence_hashes.append(
                    self.evidence.append(
                        "session_engine_failure",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "failure_boundary": (
                                "PRIOR_RECOVERY_AFTER_STACK_REFERENCE_ACQUIRED"
                                if stack_reference_acquired
                                else "STACK_FACTORY_INVOCATION_BEFORE_REFERENCE"
                            ),
                            "exception_class": exception_class,
                            "exception_message_recorded": (
                                exception_message is not None
                            ),
                            **(
                                {"exception_message": exception_message}
                                if exception_message is not None
                                else {}
                            ),
                            "broker_stack_reference_acquired": (
                                stack_reference_acquired
                            ),
                            "broker_stack_construction_status": (
                                "CONFIRMED"
                                if stack_reference_acquired
                                else "NOT_CONFIRMED"
                            ),
                            "recovery_required": True,
                            "broker_mutations": 0,
                        },
                    )
                )
            except Exception:
                # Failure evidence is best-effort and must never weaken the
                # durable exact-run recovery state.
                pass
            record = self.sessions.update(
                record,
                state="RECOVERY_DUE",
                next_run_at_utc=min(
                    now + self.poll_interval,
                    recovery_session.close_utc,
                ),
                terminal_reason="PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE",
            )
            return self._receipt_result(
                record,
                recovery_session,
                evidence_hashes,
                SessionStatus.RECOVERY_DUE,
                ("PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE",),
                0,
                stack=stack,
            )
        finally:
            if stack is not None:
                stack.close()

    def _run_open_session(
        self,
        *,
        session: MarketSession,
        calendar: OfficialSessionCalendar,
        record: SessionRecord,
        strategy: OpeningRangeMomentumStrategy,
        authority: FrozenV1CandidateAuthority,
        strategy_context: StrategyContext,
        startup_risk_anchor: RiskBudgetSnapshot,
        startup_evidence_sha256: str,
        max_iterations: int | None,
    ) -> ScheduledSessionResult:
        # A completed lifecycle or explicit session NO_TRADE is immutable for
        # that official session.  A watchdog/task replay may observe the same
        # RTH date again, but it must not reconstruct a broker stack or create
        # a second opportunity after the durable terminal receipt exists.
        if record.state in {"COMPLETE", "NO_TRADE"}:
            terminal_status = (
                SessionStatus.COMPLETE
                if record.state == "COMPLETE"
                else SessionStatus.NO_TRADE
            )
            return ScheduledSessionResult(
                status=terminal_status,
                reason_codes=("SESSION_TERMINAL_RECORD_REUSED",),
                observed_at_utc=self._clock(),
                run_id=record.run_id,
                session_date=record.session_date,
                next_run_at_utc=record.next_run_at_utc,
                selected_symbol=record.selected_symbol,
                receipt_sha256=record.receipt_sha256,
                risk_budget_snapshot_sha256=record.risk_snapshot_sha256,
                percentage_risk_request_sha256=record.risk_request_sha256,
                percentage_risk_decision_sha256=record.risk_decision_sha256,
                source_candidate_sha256=record.source_candidate_sha256,
                candidate_proof_sha256=record.candidate_proof_sha256,
                approved_quantity=record.approved_quantity,
                percentage_risk_authority=record.risk_decision_sha256 is not None,
                risk_policy_sha256=self.risk_policy.policy_sha256,
                active_risk_stage=self.risk_policy.stage.value,
            )
        stack: CanarySessionStack | None = None
        stack_factory_invocation_started = False
        broker_recovery_boundary_entered = record.state in {
            "ENTRY_ACTIVE",
            "RECOVERY_DUE",
        }
        candidate: TradeCandidate | None = None
        proof: FrozenCandidateProof | None = None
        failing_step: str | None = None
        evidence_hashes: list[str] = [startup_evidence_sha256]
        broker_mutations = 0
        iterations = 0
        try:
            while True:
                now = self._clock()
                fence_abort = self._external_session_fence_abort(
                    record=record,
                    session=session,
                    evidence_hashes=evidence_hashes,
                    stack=stack,
                    candidate=candidate,
                    quote=None,
                    broker_mutations=broker_mutations,
                    owner_recovery_required=(
                        broker_recovery_boundary_entered
                        or record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"}
                    ),
                )
                if fence_abort is not None:
                    return fence_abort
                if max_iterations is not None and iterations >= max_iterations:
                    next_run = min(now + self.poll_interval, session.close_utc)
                    record = self.sessions.update(
                        record,
                        state=record.state
                        if record.state != "SCHEDULED"
                        else "SCANNING",
                        next_run_at_utc=next_run,
                    )
                    return ScheduledSessionResult(
                        status=SessionStatus.SCANNING,
                        reason_codes=("WATCHDOG_TICK_COMPLETE",),
                        observed_at_utc=now,
                        run_id=record.run_id,
                        session_date=record.session_date,
                        next_run_at_utc=next_run,
                        selected_symbol=record.selected_symbol,
                        broker_mutations=broker_mutations,
                        risk_budget_snapshot_sha256=record.risk_snapshot_sha256,
                        percentage_risk_request_sha256=record.risk_request_sha256,
                        percentage_risk_decision_sha256=record.risk_decision_sha256,
                        source_candidate_sha256=record.source_candidate_sha256,
                        candidate_proof_sha256=record.candidate_proof_sha256,
                        approved_quantity=record.approved_quantity,
                        percentage_risk_authority=(
                            record.risk_decision_sha256 is not None
                        ),
                        risk_policy_sha256=self.risk_policy.policy_sha256,
                        active_risk_stage=self.risk_policy.stage.value,
                    )
                iterations += 1
                failing_step = None
                if now >= session.close_utc:
                    if stack is not None:
                        return self._recover_and_receipt(
                            stack=stack,
                            record=record,
                            session=session,
                            candidate=candidate,
                            quote=None,
                            evidence_hashes=evidence_hashes,
                            broker_mutations=broker_mutations,
                            reason="OFFICIAL_SESSION_CLOSE_REACHED",
                        )
                    return self._terminal_no_trade(
                        record,
                        session,
                        evidence_hashes,
                        "SESSION_CLOSED_WITHOUT_ENTRY",
                    )

                if record.selected_symbol is None:
                    if len(record.exhausted_symbols) >= MAX_SESSION_SYMBOL_LOCKS:
                        return self._terminal_no_trade(
                            record,
                            session,
                            evidence_hashes,
                            "ALL_SYMBOLS_EXHAUSTED_NO_TRADE",
                        )
                    selections, batches = self._scan_universe(
                        session=session,
                        strategy=strategy,
                        run_id=record.run_id,
                        now=now,
                        calendar_sha256=record.calendar_sha256,
                    )
                    evidence_hashes.extend(batches)
                    if all(
                        selections.get(symbol) is not None
                        and selections[symbol].reason_code == "bar_revision_no_trade"
                        for symbol in FROZEN_UNIVERSE
                    ):
                        return self._terminal_no_trade(
                            record, session, evidence_hashes,
                            "ALL_SYMBOLS_QUARANTINED_NO_TRADE",
                        )
                    eligible = tuple(
                        (symbol, selection)
                        for symbol, selection in selections.items()
                        if selection.signal is not None
                        and symbol not in record.locked_symbols
                    )
                    if self._quote_completability_lock_in_scan:
                        refreshed = self.sessions.get(record.session_date)
                        if refreshed is None or refreshed.run_id != record.run_id:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CAUSAL_CANDIDATE_LOCK_SESSION_MISMATCH",
                            )
                        record = refreshed
                        if record.selected_symbol is None:
                            if self._clock() >= (
                                session.close_utc - SESSION_EXIT_BUFFER
                            ):
                                return self._terminal_no_trade(
                                    record,
                                    session,
                                    evidence_hashes,
                                    "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",
                                )
                            self._sleep(self.poll_interval.total_seconds())
                            continue
                    elif eligible:
                        symbol, selected = min(
                            eligible,
                            key=lambda item: (
                                item[1].signal.end_at,  # type: ignore[union-attr]
                                FROZEN_UNIVERSE.index(item[0]),
                            ),
                        )
                        assert selected.signal is not None
                        lock_sha256 = self.evidence.append(
                            "candidate_lock",
                            {
                                "run_id": record.run_id,
                                "session_date": record.session_date,
                                "symbol": symbol,
                                "signal_event_id": selected.signal.event_id,
                                "signal_created_at_utc": selected.signal.end_at,
                                "selection_reason": selected.reason_code,
                                "deterministic_tie_break": list(FROZEN_UNIVERSE),
                            },
                        )
                        evidence_hashes.append(lock_sha256)
                        record = self.sessions.lock_candidate(
                            record,
                            symbol=symbol,
                            signal_event_id=selected.signal.event_id,
                            signal_created_at_utc=selected.signal.end_at,
                            now_utc=max(now, selected.evaluated_at_utc),
                            candidate_lock_sha256=lock_sha256,
                        )
                    elif now >= session.close_utc - SESSION_EXIT_BUFFER:
                        return self._terminal_no_trade(
                            record,
                            session,
                            evidence_hashes,
                            "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",
                        )
                    else:
                        self._sleep(self.poll_interval.total_seconds())
                        continue

                assert record.selected_symbol is not None
                symbol = record.selected_symbol
                bars = self.data_source.closed_bars(
                    symbol,
                    session=session,
                    as_of_utc=now,
                    run_id=record.run_id,
                )
                bars_observed_at = max(now, self._clock())
                evidence_hashes.append(
                    self._append_bar_batch_evidence(
                        run_id=record.run_id,
                        session=session,
                        calendar_sha256=record.calendar_sha256,
                        symbol=symbol,
                        bars=bars,
                        observed_at_utc=bars_observed_at,
                    )
                )
                if not _gap_free(bars, session):
                    return self._blocked_receipt(
                        record,
                        session,
                        evidence_hashes,
                        "MARKET_DATA_GAP_OR_DUPLICATE",
                    )
                try:
                    quote = self.data_source.latest_quote(
                        symbol,
                        deadline_at_utc=now + timedelta(seconds=5),
                    )
                except (
                    MarketDataAdapterError,
                    StaleDataError,
                    ConnectionError,
                    TimeoutError,
                ) as error:
                    missing_observed_at = max(now, self._clock())
                    if record.selected_signal_created_at_utc is not None and (
                        missing_observed_at
                        >= record.selected_signal_created_at_utc
                        + strategy.config.signal_expiry
                    ):
                        cause = (
                            "DECISION_DATA_STALE_AT_EXPIRY"
                            if isinstance(error, StaleDataError)
                            else "DECISION_DATA_MISSING_AT_EXPIRY"
                        )
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=missing_observed_at,
                            cause=cause,
                            broker_mutations=broker_mutations,
                        )
                        if terminal is not None:
                            return terminal
                        if released is not None:
                            record = released
                            continue
                        return self._blocked_receipt(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            reason="CANDIDATE_RELEASE_LINEAGE_INVALID",
                        )
                    self._sleep(self.poll_interval.total_seconds())
                    continue
                except ValueError:
                    return self._blocked_receipt(
                        record,
                        session,
                        evidence_hashes,
                        "DECISION_DATA_INTEGRITY_FAILURE",
                    )
                evidence_hashes.append(
                    self.evidence.append(
                        "quote",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "symbol": symbol,
                            "quote": quote,
                        },
                    )
                )
                decision_at = quote.available_at
                # Once an entry is durable, its original stop/target/time exit
                # remains authoritative.  Re-evaluating Strategy V1 with a later
                # quote would change those fields despite the stable candidate
                # ID, so restart and management always reload the stored entry.
                if stack is None and record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"}:
                    failing_step = "STACK_FACTORY"
                    stack_factory_invocation_started = True
                    stack = self.stack_factory(
                        run_id=record.run_id,
                        symbol=symbol,
                        candidate_authority=authority,
                        recovery_required=True,
                    )
                if stack is not None:
                    durable_entries = tuple(
                        item
                        for item in stack.store.list_intents(run_id=record.run_id)
                        if item.intent.purpose is OrderPurpose.ENTRY
                    )
                    if len(durable_entries) != 1:
                        return self._recover_and_receipt(
                            stack=stack,
                            record=record,
                            session=session,
                            candidate=None,
                            quote=quote,
                            evidence_hashes=evidence_hashes,
                            broker_mutations=broker_mutations,
                            reason="DURABLE_ENTRY_RECOVERY_AMBIGUOUS",
                        )
                    candidate = durable_entries[0].candidate
                    if (
                        candidate.symbol != symbol
                        or candidate.observed_at_utc
                        != record.selected_signal_created_at_utc
                    ):
                        return self._recover_and_receipt(
                            stack=stack,
                            record=record,
                            session=session,
                            candidate=None,
                            quote=quote,
                            evidence_hashes=evidence_hashes,
                            broker_mutations=broker_mutations,
                            reason="DURABLE_ENTRY_DIFFERS_FROM_CANDIDATE_LOCK",
                        )
                    proof = None
                else:
                    evaluation, proof = authority.evaluate_and_issue(
                        context=strategy_context,
                        symbol=symbol,
                        bars=bars,
                        quote=quote,
                        decision_event_id=quote.event_id,
                        decision_event_available_at=decision_at,
                        as_of_utc=max(now, decision_at),
                    )
                    evidence_hashes.append(
                        self.evidence.append(
                            "decision",
                            {
                                "run_id": record.run_id,
                                "session_date": record.session_date,
                                "symbol": symbol,
                                "evaluation": evaluation,
                                "candidate_proof_id": (
                                    None if proof is None else proof.proof_id
                                ),
                                "candidate_proof_sha256": (
                                    None if proof is None else canonical_sha256(proof)
                                ),
                                "specification_sha256": (
                                    authority.specification_sha256
                                ),
                                "manifest_byte_sha256": (
                                    authority.manifest_byte_sha256
                                ),
                            },
                        )
                    )
                    if evaluation.candidate is None or proof is None:
                        expiry = record.selected_signal_created_at_utc
                        if expiry is not None:
                            expiry += strategy.config.signal_expiry
                        if "signal_expired" in evaluation.reason_codes or (
                            expiry is not None and max(now, decision_at) >= expiry
                        ):
                            expiry_observed_at = max(now, decision_at, self._clock())
                            cause = next(
                                iter(evaluation.reason_codes),
                                "LOCKED_CANDIDATE_EXPIRED",
                            )
                            released, terminal = self._expire_symbol_opportunity(
                                record=record,
                                session=session,
                                evidence_hashes=evidence_hashes,
                                observed_at_utc=expiry_observed_at,
                                cause=cause,
                                broker_mutations=broker_mutations,
                            )
                            if terminal is not None:
                                return terminal
                            if released is not None:
                                record = released
                                continue
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        self._sleep(self.poll_interval.total_seconds())
                        continue
                    candidate = evaluation.candidate
                    if (
                        candidate.symbol != symbol
                        or candidate.observed_at_utc
                        != record.selected_signal_created_at_utc
                        or evaluation.signal_event_id != record.selected_signal_event_id
                    ):
                        return self._blocked_receipt(
                            record,
                            session,
                            evidence_hashes,
                            "FROZEN_CANDIDATE_DIFFERS_FROM_LOCK",
                        )

                    # Fence portfolio observation, sizing, durable intent
                    # creation, and dispatch with the executor's existing
                    # sole-writer lease. A second bot process therefore cannot
                    # invalidate V8 heat between snapshot and submit. Classified
                    # infrastructure faults may retry only this exact candidate,
                    # quote, and causal window; no strategy input is refreshed.
                    failing_step = "STACK_FACTORY"
                    stack_factory_invocation_started = True
                    stack_value, record, infrastructure_failure = (
                        self._run_bounded_infrastructure_step(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            step="STACK_FACTORY",
                            operation=lambda: self.stack_factory(
                                run_id=record.run_id,
                                symbol=symbol,
                                candidate_authority=authority,
                                recovery_required=False,
                            ),
                            signal_expires_at_utc=proof.signal_expires_at_utc,
                            quote=quote,
                            max_quote_age=strategy.config.max_quote_age,
                            broker_mutations=broker_mutations,
                        )
                    )
                    if infrastructure_failure is not None:
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=self._clock(),
                            cause="INFRASTRUCTURE_RETRY_EXHAUSTED",
                            broker_mutations=broker_mutations,
                            failing_step="STACK_FACTORY",
                            exception_class=infrastructure_failure,
                        )
                        if terminal is not None:
                            return terminal
                        if released is None:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        record = released
                        candidate = None
                        proof = None
                        continue
                    if stack_value is None:
                        raise SessionEngineError("stack factory returned no stack")
                    stack = cast(CanarySessionStack, stack_value)

                    fence_abort = self._external_session_fence_abort(
                        record=record,
                        session=session,
                        evidence_hashes=evidence_hashes,
                        stack=stack,
                        candidate=candidate,
                        quote=quote,
                        broker_mutations=broker_mutations,
                        owner_recovery_required=False,
                    )
                    if fence_abort is not None:
                        return fence_abort

                    failing_step = "DECISION_FENCE"
                    _fence_value, record, infrastructure_failure = (
                        self._run_bounded_infrastructure_step(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            step="DECISION_FENCE",
                            operation=lambda: self._require_decision_fence(stack),
                            signal_expires_at_utc=proof.signal_expires_at_utc,
                            quote=quote,
                            max_quote_age=strategy.config.max_quote_age,
                            broker_mutations=broker_mutations,
                        )
                    )
                    if infrastructure_failure is not None:
                        stack.close()
                        stack = None
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=self._clock(),
                            cause="INFRASTRUCTURE_RETRY_EXHAUSTED",
                            broker_mutations=broker_mutations,
                            failing_step="DECISION_FENCE",
                            exception_class=infrastructure_failure,
                        )
                        if terminal is not None:
                            return terminal
                        if released is None:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        record = released
                        candidate = None
                        proof = None
                        continue

                    failing_step = "RISK_SNAPSHOT"
                    snapshot_not_before = max(now, quote.available_at)
                    risk_snapshot_value, record, infrastructure_failure = (
                        self._run_bounded_infrastructure_step(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            step="RISK_SNAPSHOT",
                            operation=lambda: (
                                self.risk_snapshot_source.capture_decision_snapshot(
                                    startup_risk_anchor,
                                    symbol,
                                    snapshot_not_before,
                                )
                            ),
                            signal_expires_at_utc=proof.signal_expires_at_utc,
                            quote=quote,
                            max_quote_age=strategy.config.max_quote_age,
                            broker_mutations=broker_mutations,
                        )
                    )
                    if infrastructure_failure is not None:
                        stack.close()
                        stack = None
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=self._clock(),
                            cause="INFRASTRUCTURE_RETRY_EXHAUSTED",
                            broker_mutations=broker_mutations,
                            failing_step="RISK_SNAPSHOT",
                            exception_class=infrastructure_failure,
                        )
                        if terminal is not None:
                            return terminal
                        if released is None:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        record = released
                        candidate = None
                        proof = None
                        continue
                    if risk_snapshot_value is None:
                        raise SessionEngineError(
                            "risk snapshot source returned no snapshot"
                        )
                    risk_snapshot = cast(RiskBudgetSnapshot, risk_snapshot_value)
                    risk_decision_at = max(
                        self._clock(),
                        quote.available_at,
                        risk_snapshot.observed_at_utc,
                    )
                    if (
                        risk_snapshot.session_date != session.session_date
                        or risk_snapshot.policy.policy_sha256
                        != self.risk_policy.policy_sha256
                        or risk_snapshot.start_of_day_equity
                        != startup_risk_anchor.start_of_day_equity
                        or risk_snapshot.account_identity_fingerprint
                        != startup_risk_anchor.account_identity_fingerprint
                    ):
                        raise SessionEngineError(
                            "decision risk snapshot differs from startup anchor"
                        )
                    # The successful read is evidence even when it consumes the
                    # remaining causal window. The symbol, not the day, expires.
                    evidence_hashes.append(
                        self.evidence.append(
                            "risk_budget_snapshot",
                            {
                                "phase": "candidate_decision",
                                "run_id": record.run_id,
                                "session_date": record.session_date,
                                "symbol": symbol,
                                "risk_snapshot": risk_snapshot,
                                "risk_snapshot_sha256": risk_snapshot.snapshot_sha256,
                            },
                        )
                    )
                    if (
                        risk_decision_at >= proof.signal_expires_at_utc
                        or risk_decision_at - quote.event_at
                        >= strategy.config.max_quote_age
                    ):
                        stack.close()
                        stack = None
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=risk_decision_at,
                            cause="PERCENTAGE_RISK_CAPTURE_MISSED_CAUSAL_WINDOW",
                            broker_mutations=broker_mutations,
                        )
                        if terminal is not None:
                            return terminal
                        if released is None:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        record = released
                        candidate = None
                        proof = None
                        continue

                    fence_abort = self._external_session_fence_abort(
                        record=record,
                        session=session,
                        evidence_hashes=evidence_hashes,
                        stack=stack,
                        candidate=candidate,
                        quote=quote,
                        broker_mutations=broker_mutations,
                        owner_recovery_required=False,
                    )
                    if fence_abort is not None:
                        return fence_abort

                    failing_step = "SIZING"
                    sizing_value, record, infrastructure_failure = (
                        self._run_bounded_infrastructure_step(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            step="SIZING",
                            operation=lambda: self._build_percentage_sizing_preview(
                                candidate=candidate,
                                quote=quote,
                                snapshot=risk_snapshot,
                                decision_at_utc=risk_decision_at,
                            ),
                            signal_expires_at_utc=proof.signal_expires_at_utc,
                            quote=quote,
                            max_quote_age=strategy.config.max_quote_age,
                            broker_mutations=broker_mutations,
                        )
                    )
                    if infrastructure_failure is not None:
                        stack.close()
                        stack = None
                        released, terminal = self._expire_symbol_opportunity(
                            record=record,
                            session=session,
                            evidence_hashes=evidence_hashes,
                            observed_at_utc=self._clock(),
                            cause="INFRASTRUCTURE_RETRY_EXHAUSTED",
                            broker_mutations=broker_mutations,
                            failing_step="SIZING",
                            exception_class=infrastructure_failure,
                        )
                        if terminal is not None:
                            return terminal
                        if released is None:
                            return self._blocked_receipt(
                                record,
                                session,
                                evidence_hashes,
                                "CANDIDATE_RELEASE_LINEAGE_INVALID",
                            )
                        record = released
                        candidate = None
                        proof = None
                        continue
                    if sizing_value is None:
                        raise SessionEngineError("sizing step returned no decision")
                    size_request, preview_decision = cast(
                        tuple[PercentEquitySizeRequest, PercentEquityRiskDecision],
                        sizing_value,
                    )
                    failing_step = None
                    evidence_hashes.extend(
                        (
                            self.evidence.append(
                                "percentage_size_request",
                                {
                                    "run_id": record.run_id,
                                    "session_date": record.session_date,
                                    "symbol": symbol,
                                    "cost_scenario": FROZEN_RISK_COST_SCENARIO,
                                    "size_request": size_request,
                                    "request_sha256": size_request.request_sha256,
                                },
                            ),
                            self.evidence.append(
                                "percentage_risk_decision",
                                {
                                    "run_id": record.run_id,
                                    "session_date": record.session_date,
                                    "symbol": symbol,
                                    "risk_decision": preview_decision,
                                    "decision_sha256": (
                                        preview_decision.decision_sha256
                                    ),
                                },
                            ),
                        )
                    )
                    fence_abort = self._external_session_fence_abort(
                        record=record,
                        session=session,
                        evidence_hashes=evidence_hashes,
                        stack=stack,
                        candidate=candidate,
                        quote=quote,
                        broker_mutations=broker_mutations,
                        owner_recovery_required=False,
                    )
                    if fence_abort is not None:
                        return fence_abort
                    if not preview_decision.approved:
                        drawdown_lock_required = (
                            preview_decision.action is RiskEntryAction.BLOCK_NEW_ENTRIES
                            and "DRAWDOWN_AT_OR_ABOVE_THREE_PERCENT"
                            in preview_decision.reason_codes
                        )
                        if drawdown_lock_required or preview_decision.action in {
                            RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT,
                            RiskEntryAction.SAFE_DISABLED_RESEARCH_ONLY,
                        }:
                            recovery_reason = (
                                "PERCENTAGE_RISK_DRAWDOWN_LOCK"
                                if drawdown_lock_required
                                else "PERCENTAGE_RISK_HARD_BLOCK"
                            )
                            try:
                                self.controller.trip_safety(
                                    reason_code=(
                                        "V8_PERCENTAGE_RISK_DRAWDOWN_LOCK"
                                        if drawdown_lock_required
                                        else "V8_PERCENTAGE_RISK_HARD_BLOCK"
                                    ),
                                    facts={
                                        "safety_failure_detected": True,
                                        "new_entries_disabled": True,
                                    },
                                )
                            except Exception:
                                return self._blocked_receipt(
                                    record,
                                    session,
                                    evidence_hashes,
                                    recovery_reason,
                                )
                            # A durable drawdown lock must enter the same exact-owner
                            # failure sequence as every other hard risk stop.  With
                            # no entry yet, recovery performs GET-only reconciliation
                            # and reaches SAFE_DISABLED while flat; with owned state,
                            # it remains constrained to that run's ledger.
                            return self._recover_and_receipt(
                                stack=stack,
                                record=record,
                                session=session,
                                candidate=candidate,
                                quote=quote,
                                evidence_hashes=evidence_hashes,
                                broker_mutations=broker_mutations,
                                reason=recovery_reason,
                            )
                        return self._terminal_no_trade(
                            record,
                            session,
                            evidence_hashes,
                            "PERCENTAGE_RISK_NO_TRADE_" + preview_decision.action.value,
                        )

                    # Re-read the session data fence after quote/risk/sizing work.
                    # A revision discovered during those reads must not enter the
                    # executor; after possible execution, normal owner recovery wins.
                    self._require_symbol_data_integrity(
                        run_id=record.run_id, session=session, symbol=symbol,
                    )
                    # From this point forward the executor may persist an intent or
                    # reach submission before an exception returns control here.
                    # Earlier failures have only a fenced read stack and therefore
                    # do not require owner-recovery authority.
                    broker_recovery_boundary_entered = True
                    record, entry_result, percentage_outcome = self._prepare_or_resume(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        proof=proof,
                        quote=quote,
                        bars=bars,
                        risk_snapshot=risk_snapshot,
                        size_request=size_request,
                        preview_decision=preview_decision,
                    )
                    if percentage_outcome is not None:
                        record = self.sessions.record_percentage_outcome(
                            record,
                            percentage_outcome,
                        )
                        candidate = percentage_outcome.execution_candidate
                    broker_mutations += entry_result.broker_mutations
                    evidence_hashes.append(
                        self.evidence.append(
                            "canary_result",
                            {
                                "run_id": record.run_id,
                                "session_date": record.session_date,
                                "result": entry_result,
                            },
                        )
                    )
                    if entry_result.status in {
                        CanaryStatus.NO_TRADE,
                        CanaryStatus.BLOCKED_SAFE,
                    }:
                        if entry_result.status is CanaryStatus.BLOCKED_SAFE:
                            return self._recover_and_receipt(
                                stack=stack,
                                record=record,
                                session=session,
                                candidate=candidate,
                                quote=quote,
                                evidence_hashes=evidence_hashes,
                                broker_mutations=broker_mutations,
                                reason="ENTRY_BLOCKED_OR_UNCERTAIN",
                            )
                        return self._terminal_no_trade(
                            record,
                            session,
                            evidence_hashes,
                            "FIXED_RISK_OR_ENTRY_GATE_NO_TRADE",
                        )

                    fence_abort = self._external_session_fence_abort(
                        record=record,
                        session=session,
                        evidence_hashes=evidence_hashes,
                        stack=stack,
                        candidate=candidate,
                        quote=quote,
                        broker_mutations=broker_mutations,
                        owner_recovery_required=True,
                    )
                    if fence_abort is not None:
                        return fence_abort

                assert stack is not None
                if not self._renew_if_due(stack, session, now):
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="SESSION_ARM_RENEWAL_FAILED",
                    )
                if not self._heartbeat(stack):
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="EXECUTOR_LEASE_WATCHDOG_LOST",
                    )
                stream = self._observe_trade_updates(stack, record)
                evidence_hashes.append(
                    self.evidence.append(
                        "trade_updates",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "observation": stream,
                        },
                    )
                )
                fence_abort = self._external_session_fence_abort(
                    record=record,
                    session=session,
                    evidence_hashes=evidence_hashes,
                    stack=stack,
                    candidate=candidate,
                    quote=quote,
                    broker_mutations=broker_mutations,
                    owner_recovery_required=True,
                )
                if fence_abort is not None:
                    return fence_abort
                if not stream.healthy or not stream.connected:
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="TRADE_UPDATE_STREAM_UNHEALTHY",
                    )
                try:
                    management_snapshot = (
                        self.risk_snapshot_source.capture_management_snapshot(
                            startup_risk_anchor,
                            candidate.symbol,
                            max(now, quote.available_at),
                        )
                    )
                    if (
                        management_snapshot.session_date != session.session_date
                        or management_snapshot.policy.policy_sha256
                        != self.risk_policy.policy_sha256
                        or management_snapshot.start_of_day_equity
                        != startup_risk_anchor.start_of_day_equity
                        or management_snapshot.account_identity_fingerprint
                        != startup_risk_anchor.account_identity_fingerprint
                        or not management_snapshot.account_reconciled
                        or not management_snapshot.broker_state_consistent
                        or management_snapshot.trading_blocked
                        or management_snapshot.account_blocked
                    ):
                        raise SessionEngineError(
                            "management risk snapshot differs from the session anchor"
                        )
                    controls = evaluate_percent_equity_controls(management_snapshot)
                    evidence_hashes.append(
                        self.evidence.append(
                            "risk_budget_snapshot",
                            {
                                "phase": "position_management",
                                "run_id": record.run_id,
                                "session_date": record.session_date,
                                "symbol": candidate.symbol,
                                "risk_snapshot": management_snapshot,
                                "risk_snapshot_sha256": (
                                    management_snapshot.snapshot_sha256
                                ),
                                "control_action": controls.action.value,
                                "control_reason_codes": controls.reason_codes,
                            },
                        )
                    )
                except Exception:
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="RISK_MANAGEMENT_SNAPSHOT_UNAVAILABLE",
                    )
                if controls.owner_scoped_safe_exit_required:
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason=controls.reason_codes[0],
                    )
                fence_abort = self._external_session_fence_abort(
                    record=record,
                    session=session,
                    evidence_hashes=evidence_hashes,
                    stack=stack,
                    candidate=candidate,
                    quote=quote,
                    broker_mutations=broker_mutations,
                    owner_recovery_required=True,
                )
                if fence_abort is not None:
                    return fence_abort
                managed = stack.canary.manage_position(
                    candidate,
                    self._risk_context(stack, record, session, quote, bars),
                    stack.arm_token,
                    session_close_utc=session.close_utc,
                )
                broker_mutations += managed.broker_mutations
                evidence_hashes.append(
                    self.evidence.append(
                        "canary_result",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "result": managed,
                        },
                    )
                )
                if managed.status is CanaryStatus.BLOCKED_SAFE:
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="POSITION_MANAGEMENT_UNCERTAIN",
                    )
                if managed.status in {
                    CanaryStatus.COMPLETE,
                    CanaryStatus.SAFE_DISABLED,
                }:
                    return self._complete_receipt(
                        record,
                        session,
                        evidence_hashes,
                        managed,
                        broker_mutations,
                    )
                if (
                    now >= session.close_utc - SESSION_EXIT_BUFFER
                    and managed.owned_quantity <= 0
                ):
                    return self._recover_and_receipt(
                        stack=stack,
                        record=record,
                        session=session,
                        candidate=candidate,
                        quote=quote,
                        evidence_hashes=evidence_hashes,
                        broker_mutations=broker_mutations,
                        reason="PRE_CLOSE_WORKING_ENTRY_CANCEL_REQUIRED",
                    )
                self._sleep(self.poll_interval.total_seconds())
        except Exception as error:
            exception_class = self._sanitized_exception_class(error)
            market_diagnostics: dict[str, object] = {}
            # Only these internal, validated types may supply market diagnostics.
            # An arbitrary provider exception with a similarly named method must
            # never be able to add private fields to immutable failure evidence.
            from .production_session_market_data import ProductionSessionMarketDataError
            from .session_market_stream import SessionBarRevision

            if type(error) in (SessionBarRevision, ProductionSessionMarketDataError):
                try:
                    candidate_market_evidence = error.to_market_evidence()
                    if (
                        isinstance(candidate_market_evidence, dict)
                        and candidate_market_evidence.get("exception_message_recorded") is False
                        and candidate_market_evidence.get("raw_provider_payload_recorded") is False
                        and len(canonical_json(candidate_market_evidence)) <= 4096
                    ):
                        market_diagnostics = candidate_market_evidence
                except Exception:
                    pass
            sanitized_timestamp_evidence: dict[str, object] = {}
            to_evidence = getattr(error, "to_evidence", None)
            if callable(to_evidence):
                try:
                    candidate_evidence = to_evidence()
                except Exception:
                    candidate_evidence = None
                if (
                    isinstance(candidate_evidence, dict)
                    and candidate_evidence.get("exception_message_recorded") is False
                    and candidate_evidence.get("raw_provider_payload_recorded") is False
                ):
                    sanitized_timestamp_evidence = candidate_evidence
            failure_step = failing_step or (
                "SESSION_LOOP"
                if stack is not None
                else "BEFORE_STACK_REFERENCE_ACQUIRED"
            )
            try:
                evidence_hashes.append(
                    self.evidence.append(
                        "session_engine_failure",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "failing_step": failure_step,
                            "failure_boundary": (
                                "STACK_FACTORY_INVOCATION_BEFORE_REFERENCE"
                                if stack_factory_invocation_started and stack is None
                                else "SESSION_ENGINE_WITH_STACK_REFERENCE"
                                if stack is not None
                                else "BEFORE_STACK_FACTORY_INVOCATION"
                            ),
                            "exception_class": exception_class,
                            "exception_message_recorded": False,
                            "broker_stack_reference_acquired": stack is not None,
                            "broker_stack_construction_status": (
                                "ACQUIRED"
                                if stack is not None
                                else "NOT_CONFIRMED"
                                if stack_factory_invocation_started
                                else "NOT_STARTED"
                            ),
                            "broker_mutations": broker_mutations,
                            "timestamp_diagnostics_available": bool(
                                sanitized_timestamp_evidence
                            ),
                            "timestamp_diagnostics": sanitized_timestamp_evidence,
                            "market_data_diagnostics": market_diagnostics,
                        },
                    )
                )
            except Exception:
                # Evidence persistence must never turn a fail-closed result
                # into an escaping exception or create broker authority.
                pass
            failure_reason = (
                f"SESSION_ENGINE_EXCEPTION_{failure_step}_{exception_class}"
            )
            if stack is not None and broker_recovery_boundary_entered:
                return self._recover_and_receipt(
                    stack=stack,
                    record=record,
                    session=session,
                    candidate=candidate,
                    quote=None,
                    evidence_hashes=evidence_hashes,
                    broker_mutations=broker_mutations,
                    reason=failure_reason,
                )
            return self._blocked_receipt(
                record,
                session,
                evidence_hashes,
                failure_reason,
            )
        finally:
            if stack is not None:
                stack.close()

    def _lock_quote_completable_candidate(
        self,
        *,
        session: MarketSession,
        strategy: OpeningRangeMomentumStrategy,
        run_id: str,
        selections: dict[str, QualifyingSignalSelection],
    ) -> tuple[str, ...]:
        """Lock the first anchored symbol with a causal decision-grade quote."""

        record = self.sessions.get(session.session_date.isoformat())
        if record is None or record.run_id != run_id:
            raise SessionEngineError(
                "universe selection has no matching durable session"
            )
        if record.selected_symbol is not None:
            return ()
        excluded = frozenset(record.locked_symbols)
        eligible = sorted(
            (
                (symbol, selection)
                for symbol, selection in selections.items()
                if selection.signal is not None and symbol not in excluded
            ),
            key=lambda item: (
                item[1].signal.end_at,  # type: ignore[union-attr]
                FROZEN_UNIVERSE.index(item[0]),
            ),
        )
        hashes: list[str] = []
        if record.exhausted_symbols:
            hashes.append(
                self.evidence.append(
                    "candidate_successor_scan",
                    {
                        "run_id": run_id,
                        "session_date": record.session_date,
                        "release_evidence_sha256": (
                            record.last_candidate_release_sha256
                        ),
                        "previously_locked_symbols": list(record.locked_symbols),
                        "excluded_symbols": list(record.locked_symbols),
                        "eligible_successor_symbols": [
                            symbol for symbol, _selection in eligible
                        ],
                        "maximum_symbol_locks": MAX_SESSION_SYMBOL_LOCKS,
                        "next_lock_ordinal": len(record.locked_symbols) + 1,
                        "exhausted_symbols": list(record.exhausted_symbols),
                        "remaining_symbols": list(record.remaining_symbols),
                    },
                )
            )
        if not eligible:
            return tuple(hashes)
        cutoff = session.close_utc - SESSION_EXIT_BUFFER
        for symbol, selected in eligible:
            assert selected.signal is not None
            quote_requested_at = self._clock()
            signal_expires_at = (
                selected.signal.end_at + strategy.config.signal_expiry
            )
            if quote_requested_at >= signal_expires_at:
                hashes.append(
                    self.evidence.append(
                        "candidate_quote_admission",
                        {
                            "run_id": run_id,
                            "session_date": record.session_date,
                            "symbol": symbol,
                            "signal_event_id": selected.signal.event_id,
                            "signal_created_at_utc": selected.signal.end_at,
                            "signal_expires_at_utc": signal_expires_at,
                            "quote_requested_at_utc": quote_requested_at,
                            "quote_observed_at_utc": quote_requested_at,
                            "quote_request_performed": False,
                            "admitted": False,
                            "reason_code": (
                                "admission_signal_expired_before_quote_request"
                            ),
                            "exception_class": None,
                            "exception_message_recorded": False,
                            "quote_event_id": None,
                            "max_quote_age_seconds": int(
                                strategy.config.max_quote_age.total_seconds()
                            ),
                            "max_spread_bps": strategy.config.max_spread_bps,
                        },
                    )
                )
                continue
            if quote_requested_at >= cutoff:
                hashes.append(
                    self.evidence.append(
                        "candidate_after_entry_cutoff",
                        {
                            "run_id": run_id,
                            "session_date": record.session_date,
                            "symbol": symbol,
                            "decision_at_utc": quote_requested_at,
                            "entry_cutoff_utc": cutoff,
                            "signal_event_id": selected.signal.event_id,
                        },
                    )
                )
                return tuple(hashes)
            quote: MarketQuote | None = None
            rejection_reason: str | None = None
            exception_class: str | None = None
            try:
                quote = self.data_source.latest_quote(
                    symbol,
                    deadline_at_utc=min(
                        quote_requested_at + timedelta(seconds=5),
                        cutoff,
                    ),
                )
            except StaleDataError as error:
                rejection_reason = "admission_quote_stale"
                exception_class = type(error).__name__
            except (MarketDataAdapterError, ConnectionError, TimeoutError) as error:
                rejection_reason = "admission_quote_missing"
                exception_class = type(error).__name__
            quote_observed_at = self._quote_admission_observed_at(
                quote_requested_at=quote_requested_at,
                quote=quote,
            )
            if quote_observed_at < quote_requested_at:
                raise SessionEngineError(
                    "session engine clock regressed during quote admission"
                )
            if quote is not None:
                if quote.symbol != symbol:
                    raise SessionEngineError("admission quote symbol is invalid")
                if quote.feed is not strategy.config.expected_feed:
                    raise SessionEngineError("admission quote feed is invalid")
                if quote.available_at > quote_observed_at:
                    raise SessionEngineError(
                        "admission quote is unavailable at the lock clock"
                    )
                try:
                    quote.require_fresh(
                        quote_observed_at,
                        strategy.config.max_quote_age,
                    )
                except StaleDataError:
                    rejection_reason = "admission_quote_stale"
                if (
                    rejection_reason is None
                    and quote.spread_bps > strategy.config.max_spread_bps
                ):
                    rejection_reason = "admission_quote_spread_too_wide"
                if rejection_reason is None and quote.event_at < selected.signal.end_at:
                    rejection_reason = "admission_quote_precedes_signal"
                if rejection_reason is None and (
                    quote.event_at >= signal_expires_at
                    or quote.available_at >= signal_expires_at
                    or quote_observed_at >= signal_expires_at
                ):
                    rejection_reason = "admission_quote_outside_signal_window"
            if rejection_reason is not None or quote is None:
                hashes.append(
                    self.evidence.append(
                        "candidate_quote_admission",
                        {
                            "run_id": run_id,
                            "session_date": record.session_date,
                            "symbol": symbol,
                            "signal_event_id": selected.signal.event_id,
                            "signal_created_at_utc": selected.signal.end_at,
                            "quote_requested_at_utc": quote_requested_at,
                            "quote_observed_at_utc": quote_observed_at,
                            "admitted": False,
                            "reason_code": rejection_reason,
                            "exception_class": exception_class,
                            "exception_message_recorded": False,
                            "quote_event_id": (
                                None if quote is None else quote.event_id
                            ),
                            "max_quote_age_seconds": int(
                                strategy.config.max_quote_age.total_seconds()
                            ),
                            "max_spread_bps": strategy.config.max_spread_bps,
                        },
                    )
                )
                continue
            market_rejection = self._candidate_market_data_rejection(
                run_id=run_id, session=session, symbol=symbol,
                requested_at=quote_requested_at, decision_at=quote_observed_at,
            )
            if market_rejection is not None:
                selections[symbol], market_hash = market_rejection
                hashes.append(market_hash)
                continue
            quote_age = quote_observed_at - quote.event_at
            quote_age_microseconds = (
                quote_age.days * 86_400_000_000
                + quote_age.seconds * 1_000_000
                + quote_age.microseconds
            )
            lock_ordinal = len(record.locked_symbols) + 1
            lock_sha256 = self.evidence.append(
                "candidate_causal_lock",
                {
                    "run_id": run_id,
                    "session_date": record.session_date,
                    "symbol": symbol,
                    "feed": quote.feed.value,
                    "signal_event_id": selected.signal.event_id,
                    "signal_created_at_utc": selected.signal.end_at,
                    "decision_at_utc": quote_observed_at,
                    "admitting_quote_event_id": quote.event_id,
                    "admitting_quote_event_at_utc": quote.event_at,
                    "admitting_quote_available_at_utc": quote.available_at,
                    "admitting_quote_age_microseconds": quote_age_microseconds,
                    "admitting_quote_spread_bps": quote.spread_bps,
                    "max_quote_age_seconds": int(
                        strategy.config.max_quote_age.total_seconds()
                    ),
                    "max_spread_bps": strategy.config.max_spread_bps,
                    "quote_fresh": True,
                    "spread_within_bound": True,
                    "lock_ordinal": lock_ordinal,
                    "previously_locked_symbols": list(record.locked_symbols),
                    "prior_candidate_release_sha256": (
                        record.last_candidate_release_sha256
                    ),
                    "deterministic_tie_break": list(FROZEN_UNIVERSE),
                },
            )
            hashes.append(lock_sha256)
            self.sessions.lock_candidate(
                record,
                symbol=symbol,
                signal_event_id=selected.signal.event_id,
                signal_created_at_utc=selected.signal.end_at,
                now_utc=quote_observed_at,
                candidate_lock_sha256=lock_sha256,
            )
            return tuple(hashes)
        return tuple(hashes)

    def _require_symbol_data_integrity(
        self, *, run_id: str, session: MarketSession, symbol: str,
    ) -> None:
        """Legacy injected sources have no writable production stream buffer."""

    def _candidate_market_data_rejection(
        self, *, run_id: str, session: MarketSession, symbol: str,
        requested_at: datetime, decision_at: datetime,
    ) -> tuple[QualifyingSignalSelection, str] | None:
        self._require_symbol_data_integrity(run_id=run_id, session=session, symbol=symbol)
        return None

    def _quote_admission_observed_at(
        self,
        *,
        quote_requested_at: datetime,
        quote: MarketQuote | None,
    ) -> datetime:
        """Return the local post-fetch clock for generic injected sources."""

        del quote_requested_at, quote
        return self._clock()

    def _external_session_fence_abort(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: list[str],
        stack: CanarySessionStack | None,
        candidate: TradeCandidate | None,
        quote: MarketQuote | None,
        broker_mutations: int,
        owner_recovery_required: bool,
    ) -> ScheduledSessionResult | None:
        """Stop a stale worker after controller demotion or writer-fence loss.

        The lifetime controller is the external authority fence for the
        long-lived worker.  A watchdog may revoke that authority while this
        process is sleeping or reading market data, so the loop must re-read
        durable state before it can create an intent or mutate owned broker
        state.  Controller demotion remains compatible with the existing
        exact-owner recovery path; a lost writer lease is instead persisted as
        recovery due for a newly fenced worker.
        """

        observed_at = self._clock()
        controller_state = "UNAVAILABLE"
        controller_revision: int | None = None
        controller_reason_code: str | None = None
        controller_exception_class: str | None = None
        controller_authorized = False
        try:
            status = self.controller.status()
            controller_state = status.state.value
            controller_revision = status.revision
            controller_reason_code = status.last_reason_code
            controller_authorized = status.state in _SESSION_CONTROLLER_AUTHORITY_STATES
        except Exception as error:
            controller_exception_class = self._sanitized_exception_class(error)

        lease_held = stack is None
        lease_exception_class: str | None = None
        lease_name: str | None = None
        lease_owner_sha256: str | None = None
        if stack is not None:
            observed_lease_name = getattr(stack.lease, "name", None)
            if isinstance(observed_lease_name, str) and re.fullmatch(
                r"[A-Za-z0-9_.:-]{1,128}", observed_lease_name
            ):
                lease_name = observed_lease_name
            observed_owner_id = getattr(stack.lease, "owner_id", None)
            if isinstance(observed_owner_id, str):
                lease_owner_sha256 = hashlib.sha256(
                    observed_owner_id.encode("utf-8")
                ).hexdigest()
            require_held = getattr(stack.lease, "require_held", None)
            if callable(require_held):
                try:
                    require_held()
                    lease_held = True
                except Exception as error:
                    lease_exception_class = self._sanitized_exception_class(error)
            else:
                lease_exception_class = "SessionEngineError"

        if controller_authorized and lease_held:
            return None

        reason = (
            "SESSION_EXECUTOR_LEASE_LOST"
            if not lease_held
            else "SESSION_CONTROLLER_STATE_UNAVAILABLE"
            if controller_exception_class is not None
            else "SESSION_CONTROLLER_AUTHORITY_REVOKED"
        )
        evidence_kind = (
            "session_execution_fence_loss"
            if not lease_held
            else "session_controller_authority_revoked"
        )
        try:
            evidence_hashes.append(
                self.evidence.append(
                    evidence_kind,
                    {
                        "run_id": record.run_id,
                        "session_date": record.session_date,
                        "selected_symbol": record.selected_symbol,
                        "observed_at_utc": observed_at,
                        "reason_code": reason,
                        "controller_state": controller_state,
                        "controller_revision": controller_revision,
                        "controller_reason_code": controller_reason_code,
                        "controller_exception_class": controller_exception_class,
                        "executor_lease_held": lease_held,
                        "executor_lease_name": lease_name,
                        "executor_lease_owner_sha256": lease_owner_sha256,
                        "lease_exception_class": lease_exception_class,
                        "owner_scoped_recovery_required": owner_recovery_required,
                        "owner_scoped_recovery_preserved": owner_recovery_required,
                        "new_entry_authority": "NONE",
                        "broker_mutations_before_detection": broker_mutations,
                        "exception_message_recorded": False,
                    },
                )
            )
        except Exception:
            # The durable controller/lease observations still revoke authority
            # when evidence storage itself is unavailable.
            pass

        if (
            reason
            in {
                "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                "SESSION_CONTROLLER_STATE_UNAVAILABLE",
            }
            and owner_recovery_required
            and stack is not None
            and lease_held
        ):
            return self._recover_and_receipt(
                stack=stack,
                record=record,
                session=session,
                candidate=candidate,
                quote=quote,
                evidence_hashes=evidence_hashes,
                broker_mutations=broker_mutations,
                reason=reason,
            )
        return self._blocked_receipt(
            record,
            session,
            evidence_hashes,
            reason,
        )

    @staticmethod
    def _sanitized_exception_class(error: BaseException) -> str:
        exception_class = type(error).__name__
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", exception_class):
            return "Exception"
        return exception_class

    @staticmethod
    def _retryable_infrastructure_error(step: str, error: BaseException) -> bool:
        if isinstance(error, ProductionRiskError):
            return (
                step == "RISK_SNAPSHOT"
                and error.__cause__ is not None
                and ScheduledPaperSessionEngine._retryable_infrastructure_error(
                    step, error.__cause__
                )
            )
        if isinstance(error, BrokerError):
            if step not in {"STACK_FACTORY", "RISK_SNAPSHOT"}:
                return False
            sanitized_message = str(error)
            if sanitized_message == "paper broker read failed":
                return True
            match = re.fullmatch(
                r"paper broker rejected request \(HTTP ([0-9]{3})\)",
                sanitized_message,
            )
            if match is None:
                return False
            status = int(match.group(1))
            return status in {408, 425, 429} or status >= 500
        return isinstance(
            error,
            (ConnectionError, TimeoutError, OSError, sqlite3.OperationalError),
        )

    def _record_infrastructure_retry(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: list[str],
        step: str,
        error: BaseException,
        attempt: int,
        retry_scheduled: bool,
        observed_at_utc: datetime,
        broker_mutations: int,
    ) -> tuple[SessionRecord, str]:
        if step not in INFRASTRUCTURE_RETRY_STEPS:
            raise ValueError("infrastructure failure step is invalid")
        exception_class = self._sanitized_exception_class(error)
        retry_sha256 = self.evidence.append(
            "candidate_infrastructure_retry",
            {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "symbol": record.selected_symbol,
                "failing_step": step,
                "exception_class": exception_class,
                "exception_message_recorded": False,
                "attempt": attempt,
                "maximum_attempts": INFRASTRUCTURE_RETRY_ATTEMPTS,
                "retry_scheduled": retry_scheduled,
                "observed_at_utc": observed_at_utc,
                "causal_candidate_refreshed": False,
                "controller_trip_authority": False,
            },
        )
        evidence_hashes.append(retry_sha256)
        self._receipt_result(
            record,
            session,
            evidence_hashes,
            SessionStatus.SCANNING,
            (
                "INFRASTRUCTURE_RETRY_IN_PROGRESS",
                step,
                exception_class,
                f"INFRASTRUCTURE_ATTEMPT_{attempt}_OF_{INFRASTRUCTURE_RETRY_ATTEMPTS}",
            ),
            broker_mutations,
        )
        refreshed = self.sessions.get(record.session_date)
        if refreshed is None or refreshed.run_id != record.run_id:
            raise SessionEngineError("infrastructure retry session disappeared")
        return refreshed, exception_class

    def _run_bounded_infrastructure_step(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: list[str],
        step: str,
        operation: Callable[[], object],
        signal_expires_at_utc: datetime,
        quote: MarketQuote,
        max_quote_age: timedelta,
        broker_mutations: int,
    ) -> tuple[object | None, SessionRecord, str | None]:
        """Retry classified infrastructure failures inside one causal window."""

        expiry = require_utc(signal_expires_at_utc, "candidate retry expiry")
        for attempt in range(1, INFRASTRUCTURE_RETRY_ATTEMPTS + 1):
            try:
                return operation(), record, None
            except (
                BrokerError,
                ProductionRiskError,
                ConnectionError,
                TimeoutError,
                OSError,
                sqlite3.OperationalError,
            ) as error:
                if not self._retryable_infrastructure_error(step, error):
                    raise
                observed_at = self._clock()
                retry_scheduled = False
                if attempt < INFRASTRUCTURE_RETRY_ATTEMPTS:
                    backoff = INFRASTRUCTURE_RETRY_BACKOFF_SECONDS[attempt - 1]
                    projected = observed_at + timedelta(seconds=backoff)
                    retry_scheduled = (
                        observed_at < expiry
                        and observed_at - quote.event_at < max_quote_age
                        and projected < expiry
                        and projected - quote.event_at < max_quote_age
                    )
                record, exception_class = self._record_infrastructure_retry(
                    record=record,
                    session=session,
                    evidence_hashes=evidence_hashes,
                    step=step,
                    error=error,
                    attempt=attempt,
                    retry_scheduled=retry_scheduled,
                    observed_at_utc=observed_at,
                    broker_mutations=broker_mutations,
                )
                if not retry_scheduled:
                    return None, record, exception_class
                self._sleep(INFRASTRUCTURE_RETRY_BACKOFF_SECONDS[attempt - 1])
        raise AssertionError("bounded infrastructure retry loop did not terminate")

    def _expire_symbol_opportunity(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: list[str],
        observed_at_utc: datetime,
        cause: str,
        broker_mutations: int = 0,
        failing_step: str | None = None,
        exception_class: str | None = None,
    ) -> tuple[SessionRecord | None, ScheduledSessionResult | None]:
        """Exhaust only the active symbol, then scan or terminalize full exhaustion."""

        observed_at = require_utc(observed_at_utc, "candidate expiry observation")
        if (
            record.last_candidate_lock_sha256 is None
            or record.selected_symbol is None
            or record.selected_signal_event_id is None
            or record.selected_signal_created_at_utc is None
        ):
            return None, None
        if failing_step is not None and failing_step not in INFRASTRUCTURE_RETRY_STEPS:
            raise ValueError("infrastructure failure step is invalid")
        released_symbol = record.selected_symbol
        evidence_kind = (
            "candidate_data_expiry_release"
            if cause.startswith("DECISION_DATA_")
            else "candidate_opportunity_expiry_release"
        )
        release_sha256 = self.evidence.append(
            evidence_kind,
            {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "released_symbol": released_symbol,
                "released_signal_event_id": record.selected_signal_event_id,
                "released_signal_created_at_utc": (
                    record.selected_signal_created_at_utc
                ),
                "observed_at_utc": observed_at,
                "reason_code": cause,
                "candidate_lock_sha256": record.last_candidate_lock_sha256,
                "previously_locked_symbols": list(record.locked_symbols),
                "excluded_symbols_after_release": list(record.locked_symbols),
                "release_ordinal": len(record.locked_symbols),
                "maximum_symbol_locks": MAX_SESSION_SYMBOL_LOCKS,
                "price_or_gate_retry_authority": "NONE",
                "failing_step": failing_step,
                "exception_class": exception_class,
                "exception_message_recorded": False,
            },
        )
        released = self.sessions.release_candidate_for_symbol_expiry(
            record,
            now_utc=observed_at,
            release_evidence_sha256=release_sha256,
        )
        if released is None:
            return None, None
        evidence_hashes.append(release_sha256)
        if not released.remaining_symbols:
            return released, self._terminal_no_trade(
                released,
                session,
                evidence_hashes,
                "ALL_SYMBOLS_EXHAUSTED_NO_TRADE",
            )
        receipt_reasons = (
            (
                "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                cause,
                f"EXPIRED_SYMBOL_{released_symbol}",
                f"SYMBOLS_REMAINING_{len(released.remaining_symbols)}",
            )
            + ((failing_step,) if failing_step is not None else ())
            + ((exception_class,) if exception_class is not None else ())
        )
        self._receipt_result(
            released,
            session,
            evidence_hashes,
            SessionStatus.SCANNING,
            receipt_reasons,
            broker_mutations,
        )
        refreshed = self.sessions.get(released.session_date)
        if refreshed is None or refreshed.run_id != released.run_id:
            raise SessionEngineError("released candidate session disappeared")
        return refreshed, None

    def _scan_universe(
        self,
        *,
        session: MarketSession,
        strategy: OpeningRangeMomentumStrategy,
        run_id: str,
        now: datetime,
        calendar_sha256: str | None = None,
    ) -> tuple[dict[str, QualifyingSignalSelection], tuple[str, ...]]:
        selections: dict[str, QualifyingSignalSelection] = {}
        hashes: list[str] = []
        for symbol in FROZEN_UNIVERSE:
            bars = self.data_source.closed_bars(
                symbol,
                session=session,
                as_of_utc=now,
                run_id=run_id,
            )
            bars_observed_at = max(now, self._clock())
            hashes.append(
                self._append_bar_batch_evidence(
                    run_id=run_id,
                    session=session,
                    calendar_sha256=calendar_sha256,
                    symbol=symbol,
                    bars=bars,
                    observed_at_utc=bars_observed_at,
                )
            )
            if bars and not _gap_free(bars, session):
                raise SessionEngineError("universe scan contains a bar gap")
            selections[symbol] = strategy.select_qualifying_signal(
                symbol=symbol,
                bars=bars,
                as_of_utc=bars_observed_at,
            )
        return selections, tuple(hashes)

    @staticmethod
    def _build_percentage_size_request(
        candidate: TradeCandidate,
        quote: MarketQuote,
        *,
        decision_at_utc: datetime,
    ) -> PercentEquitySizeRequest:
        """Bind V8 sizing to Strategy V1's severe frozen cost assumptions."""

        if candidate.stop_price is None:
            raise SessionEngineError("frozen Strategy V1 candidate has no stop")
        # The strategy's entry reference and current planned marketable price
        # are the same causal decision ask.  The reserve then adds the full
        # observed spread plus Strategy V1's preregistered severe 5 bps
        # slippage and 0.30 bps round-trip fee assumptions.
        slippage = quote.ask * FROZEN_RISK_SLIPPAGE_BPS_PER_SIDE / Decimal("10000")
        fees = quote.ask * FROZEN_RISK_FEES_BPS_ROUND_TRIP / Decimal("10000")
        return PercentEquitySizeRequest(
            symbol=candidate.symbol,
            planned_limit_price=quote.ask,
            current_ask=quote.ask,
            strategy_entry_reference=quote.ask,
            protective_stop_price=candidate.stop_price,
            spread_and_slippage_buffer_per_share=quote.spread + slippage,
            estimated_fees_per_share=fees,
            liquidity_quantity_cap=(quote.ask_size * FROZEN_RISK_MODELED_FILL_FRACTION),
            decision_at_utc=decision_at_utc,
            quantity_step=FRACTIONAL_QUANTITY_STEP,
            minimum_tradable_quantity=FRACTIONAL_QUANTITY_STEP,
            strategy_stop_frozen=True,
        )

    def _build_percentage_sizing_preview(
        self,
        *,
        candidate: TradeCandidate,
        quote: MarketQuote,
        snapshot: RiskBudgetSnapshot,
        decision_at_utc: datetime,
    ) -> tuple[PercentEquitySizeRequest, PercentEquityRiskDecision]:
        request = self._build_percentage_size_request(
            candidate,
            quote,
            decision_at_utc=decision_at_utc,
        )
        return request, size_percent_equity_entry(snapshot=snapshot, request=request)

    def _prepare_or_resume(
        self,
        *,
        stack: CanarySessionStack,
        record: SessionRecord,
        session: MarketSession,
        candidate: TradeCandidate,
        proof: FrozenCandidateProof,
        quote: MarketQuote,
        bars: Sequence[MarketBar],
        risk_snapshot: RiskBudgetSnapshot,
        size_request: PercentEquitySizeRequest,
        preview_decision: PercentEquityRiskDecision,
    ) -> tuple[SessionRecord, CanaryResult, PercentageEntryOutcome | None]:
        binding = stack.store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise SessionEngineError("dedicated account binding is required")
        reconciled, report = stack.canary.startup_reconcile(
            run_id=record.run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        if not report.ok:
            return record, reconciled, None
        context = self._risk_context(stack, record, session, quote, bars, report=report)
        intents = stack.store.list_intents(run_id=record.run_id)
        existing_entry = next(
            (item for item in intents if item.intent.purpose is OrderPurpose.ENTRY),
            None,
        )
        if existing_entry is not None:
            record = self.sessions.update(
                record,
                state="ENTRY_ACTIVE",
                next_run_at_utc=self._clock(),
            )
            return record, reconciled, None

        status = self.controller.status()
        if status.state is AutonomyState.DETERMINISTIC_CANARY_READY:
            if not preview_decision.approved:
                return (
                    record,
                    CanaryResult(
                        CanaryStatus.NO_TRADE,
                        tuple(preview_decision.reason_codes)
                        or ("PERCENTAGE_RISK_REJECTED",),
                        record.run_id,
                        candidate.symbol,
                    ),
                    None,
                )
            status = self.controller.transition(
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                facts={
                    "official_regular_session_open": True,
                    "data_fresh": True,
                    "state_integrity_verified": True,
                    "reconciliation_clean": True,
                    "executor_lease_held": True,
                    "risk_policy_exact": True,
                    "daily_loss_within_limit": True,
                    "round_trip_limit_available": True,
                    "gross_exposure_within_limit": True,
                },
                reason_code="AUTONOMOUS_SESSION_CANARY_ACTIVE",
            )
        elif status.state not in _ACTIVE_AUTONOMY_STATES:
            return (
                record,
                CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("AUTONOMY_ORDER_AUTHORITY_NOT_READY",),
                    record.run_id,
                    candidate.symbol,
                ),
                None,
            )
        # ``startup_reconcile``, risk-context construction, intent lookup, and
        # controller reads above are all read-only, but a durable revision may
        # become known while they run.  Re-read the exact run/session/symbol
        # fence at the final pre-submit boundary; the earlier outer fence
        # remains necessary for the quote/risk/sizing interval.
        self._require_symbol_data_integrity(
            run_id=record.run_id,
            session=session,
            symbol=candidate.symbol,
        )
        outcome = stack.start_percentage_entry(
            candidate,
            context,
            proof,
            risk_snapshot,
            size_request,
            status.revision,
        )
        if (
            outcome.source_candidate_sha256 != canonical_sha256(candidate)
            or outcome.candidate_proof_sha256 != canonical_sha256(proof)
            or outcome.risk_snapshot.snapshot_sha256 != risk_snapshot.snapshot_sha256
            or outcome.size_request.request_sha256 != size_request.request_sha256
            or outcome.risk_decision.decision_sha256 != preview_decision.decision_sha256
            or outcome.execution_candidate.stable_id != candidate.stable_id
            or outcome.execution_candidate.run_id != candidate.run_id
            or outcome.execution_candidate.symbol != candidate.symbol
            or outcome.execution_candidate.stop_price != candidate.stop_price
            or outcome.execution_candidate.take_profit != candidate.take_profit
            or outcome.execution_candidate.exit_at_utc != candidate.exit_at_utc
        ):
            raise SessionEngineError("canary bridge returned different V8 evidence")
        result = outcome.canary_result
        if result.status not in {CanaryStatus.NO_TRADE, CanaryStatus.BLOCKED_SAFE}:
            record = self.sessions.update(
                record,
                state="ENTRY_ACTIVE",
                next_run_at_utc=self._clock(),
            )
        return record, result, outcome

    def _risk_context(
        self,
        stack: CanarySessionStack,
        record: SessionRecord,
        session: MarketSession,
        quote: MarketQuote,
        bars: Sequence[MarketBar],
        *,
        report: object | None = None,
        kill_switch_active: bool = False,
    ) -> RiskContext:
        now = max(self._clock(), quote.available_at)
        account: AccountSnapshot = stack.broker.get_account()
        asset: AssetSnapshot = stack.broker.get_asset(quote.symbol)
        binding = stack.store.get_account_binding()
        if binding is None or account.account_id != binding.account_id:
            raise SessionEngineError("paper account differs from durable binding")
        if report is None:
            _, report = stack.canary.startup_reconcile(
                run_id=record.run_id,
                expected_account_id=binding.account_id,
                dedicated_account=True,
            )
        report_ok = bool(getattr(report, "ok", False))
        metrics = stack.store.ledger_risk_metrics(
            run_id=record.run_id,
            symbol=quote.symbol,
            now_utc=now,
            observed_future_tolerance=timedelta(seconds=5),
        )
        intents = stack.store.list_intents(run_id=record.run_id)
        pending_exit = any(
            item.intent.purpose is OrderPurpose.EXIT and item.state in _WORKING_STATES
            for item in intents
        )
        from .swing_ownership import (
            SwingOwnershipError,
            non_swing_position_quantities,
        )

        try:
            non_swing_positions = non_swing_position_quantities(
                store=stack.store,
                broker_positions=stack.broker.list_positions(),
            )
        except SwingOwnershipError as exc:
            raise SessionEngineError(
                "swing ownership cannot be excluded from startup state"
            ) from exc
        token_deadline = stack.arm_token.expires_at_utc
        return RiskContext(
            run_id=record.run_id,
            account_id=account.account_id,
            now_utc=now,
            run_deadline_at_utc=token_deadline,
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.CANARY,
            trading_host=PAPER_HOST,
            feed=Feed.IEX.value,
            lease_held=bool(getattr(stack.lease, "acquired", False)),
            market_open=session.contains(now),
            regular_hours=session.contains(now),
            asset_tradable=asset.tradable,
            asset_fractionable=asset.fractionable,
            asset_class=asset.asset_class,
            asset_status=asset.status,
            asset_is_etf=asset.is_etf,
            asset_is_leveraged=asset.is_leveraged,
            quote_bid=quote.bid,
            quote_ask=quote.ask,
            quote_observed_at_utc=quote.event_at,
            reconciliation_ok=report_ok,
            data_gap_free=_gap_free(tuple(bars), session),
            duplicate_free=len({bar.event_id for bar in bars}) == len(bars),
            ownership_conflict_free=report_ok,
            startup_flat=not non_swing_positions,
            no_unexplained_orders=report_ok,
            dedicated_account=binding.dedicated,
            account_status=account.status,
            kill_switch_active=kill_switch_active,
            pending_exit=pending_exit,
            current_gross_notional=Decimal(metrics["current_gross_notional"]),
            current_positions=int(metrics["current_positions"]),
            submissions_today=stack.store.submissions_today(now_utc=now),
            round_trips_today=int(metrics["round_trips_today"]),
            daily_loss=Decimal(metrics["daily_loss"]),
            buying_power=account.buying_power,
            cash_available=account.cash,
            owned_quantity=Decimal(metrics["owned_quantity"]),
            model_hash_approved=True,
            configuration_hash_approved=True,
            configuration_hash=stack.executor.risk_engine.config.configuration_hash,
            allow_size_reduction=True,
        )

    @staticmethod
    def _heartbeat(stack: CanarySessionStack) -> bool:
        method = getattr(stack.lease, "heartbeat", None)
        return bool(callable(method) and method())

    @staticmethod
    def _require_decision_fence(stack: CanarySessionStack) -> None:
        """Require the executor's sole-writer lease before V8 risk capture."""

        method = getattr(stack.lease, "require_held", None)
        if not callable(method):
            raise SessionEngineError("executor lease cannot fence risk capture")
        method()

    @staticmethod
    def _renew_if_due(
        stack: CanarySessionStack, session: MarketSession, now_utc: datetime
    ) -> bool:
        """Rotate only a still-valid session token before its final five minutes.

        An already expired token is intentionally left untouched so the
        existing ledger-bounded emergency cleanup path remains authoritative.
        """

        now = require_utc(now_utc, "session authority renewal clock")
        expires = stack.arm_token.expires_at_utc
        if expires <= now or expires - now > timedelta(minutes=5):
            return True
        renew = getattr(stack, "renew_session_authority", None)
        if not callable(renew):
            return False
        previous = stack.arm_token
        try:
            rotated = renew(
                official_session_open_utc=session.open_utc,
                official_session_close_utc=session.close_utc,
            )
        except Exception:
            return False
        refreshed = stack.arm_token
        if (
            rotated is not True
            or not isinstance(refreshed, PaperArmToken)
            or refreshed.run_id != previous.run_id
            or refreshed.account_hash != previous.account_hash
            or refreshed.profile is not previous.profile
            or refreshed.expires_at_utc <= expires
            or refreshed.expires_at_utc > session.close_utc
        ):
            return False
        return True

    def _observe_trade_updates(
        self, stack: CanarySessionStack, record: SessionRecord
    ) -> TradeUpdateObservation:
        ids = tuple(
            item.intent.client_order_id
            for item in stack.store.list_intents(run_id=record.run_id)
        )
        # Entry preparation includes broker reads, durable persistence, and the
        # submit/acknowledgement round trip.  A loop timestamp sampled before
        # those operations can already be older than the bounded stream window
        # by the time observation begins.  Anchor this process deadline at the
        # observation boundary so a successful submit cannot manufacture an
        # immediate timeout.
        observation_started_at = self._clock()
        observation = self.trade_updates.poll(
            run_id=record.run_id,
            owned_client_order_ids=ids,
            deadline_at_utc=observation_started_at + timedelta(seconds=5),
        )
        if not set(observation.client_order_ids).issubset(set(ids)):
            raise SessionEngineError("trade-update stream observed an unowned order")
        # Stream is an observation channel; exact REST reconciliation remains
        # mandatory before position management.
        stack.canary.synchronize_run(record.run_id)
        return observation

    def _recover_and_receipt(
        self,
        *,
        stack: CanarySessionStack,
        record: SessionRecord,
        session: MarketSession,
        candidate: TradeCandidate | None,
        quote: MarketQuote | None,
        evidence_hashes: Sequence[str],
        broker_mutations: int,
        reason: str,
    ) -> ScheduledSessionResult:
        now = self._clock()
        recovery_evidence = list(evidence_hashes)
        # A restart can observe that an owner-scoped exit filled before the
        # prior process persisted SAFE_DISABLED.  The production stack exposes
        # this hook only when fresh GET-only broker reconciliation, exact-run
        # terminal intents, zero owned quantity, and the exact transient
        # restart-cleanup freeze were all verified at composition.  Finalize
        # that already-flat lifecycle before requesting quote/bar data: market
        # data is irrelevant when there is no remaining broker mutation.
        flat_receipt = self._verified_flat_cleanup_receipt(
            stack=stack,
            record=record,
            session=session,
            evidence_hashes=recovery_evidence,
            broker_mutations=broker_mutations,
        )
        if flat_receipt is not None:
            return flat_receipt
        # An unexpected orchestration exception must still attempt the same
        # owner-scoped recovery path while RTH is open.  Reacquire a causal
        # quote here instead of treating the absence of a caller-supplied
        # quote as a reason to defer all cleanup until the next session.
        if quote is None and session.contains(now) and record.selected_symbol:
            try:
                quote = self.data_source.latest_quote(
                    record.selected_symbol,
                    deadline_at_utc=now + timedelta(seconds=5),
                )
                recovery_evidence.append(
                    self.evidence.append(
                        "quote",
                        {
                            "run_id": record.run_id,
                            "session_date": record.session_date,
                            "symbol": record.selected_symbol,
                            "quote": quote,
                            "purpose": "owner_scoped_recovery",
                        },
                    )
                )
            except (MarketDataAdapterError, ValueError):
                quote = None
        if quote is None or not session.contains(now):
            if session.contains(now):
                next_run = min(now + self.poll_interval, session.close_utc)
            else:
                try:
                    next_run = self._next_official_open_after(
                        session,
                        now_utc=now,
                        reason_code="OWNER_SCOPED_RECOVERY_NEXT_RTH",
                    )
                except (
                    CalendarError,
                    MarketDataAdapterError,
                    SessionEngineError,
                    ValueError,
                ):
                    next_run = now + self.poll_interval
            record = self.sessions.update(
                record,
                state="RECOVERY_DUE",
                next_run_at_utc=next_run,
                terminal_reason=reason,
            )
            return self._receipt_result(
                record,
                session,
                recovery_evidence,
                SessionStatus.RECOVERY_DUE,
                (reason, "FRESH_RTH_RECOVERY_CONTEXT_REQUIRED"),
                broker_mutations,
                stack=stack,
            )
        try:
            bars = self.data_source.closed_bars(
                quote.symbol,
                session=session,
                as_of_utc=now,
                run_id=record.run_id,
            )
            context = self._risk_context(
                stack,
                record,
                session,
                quote,
                bars,
                kill_switch_active=True,
            )
            binding = stack.store.get_account_binding()
            if binding is None:
                raise SessionEngineError("recovery account binding is absent")
            recovered = stack.canary.recover_failure(
                run_id=record.run_id,
                expected_account_id=binding.account_id,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
            broker_mutations += recovered.broker_mutations
        except Exception:
            recovered = CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("EXACT_OWNER_RECOVERY_UNCERTAIN",),
                record.run_id,
                record.selected_symbol,
            )
        state = (
            "SAFE_DISABLED"
            if recovered.status is CanaryStatus.SAFE_DISABLED
            else "RECOVERY_DUE"
        )
        record = self.sessions.update(
            record,
            state=state,
            next_run_at_utc=min(now + self.poll_interval, session.close_utc),
            terminal_reason=reason,
        )
        return self._receipt_result(
            record,
            session,
            (*recovery_evidence, self.evidence.append("canary_result", recovered)),
            (
                SessionStatus.SAFE_DISABLED
                if recovered.status is CanaryStatus.SAFE_DISABLED
                else SessionStatus.RECOVERY_DUE
            ),
            (reason, *recovered.reason_codes),
            broker_mutations,
            stack=stack,
        )

    def _verified_flat_cleanup_receipt(
        self,
        *,
        stack: CanarySessionStack,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        broker_mutations: int,
    ) -> ScheduledSessionResult | None:
        """Finalize an exact restart cleanup that is already broker-flat."""

        flat_finalizer = getattr(stack, "finalize_verified_flat_cleanup", None)
        if not callable(flat_finalizer):
            return None
        finalized = flat_finalizer()
        if (
            not isinstance(finalized, CanaryResult)
            or finalized.status is not CanaryStatus.SAFE_DISABLED
        ):
            return None
        return self._complete_receipt(
            record,
            session,
            (
                *evidence_hashes,
                self.evidence.append("canary_result", finalized),
            ),
            finalized,
            broker_mutations,
        )

    def _terminal_no_trade(
        self,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        reason: str,
    ) -> ScheduledSessionResult:
        now = self._clock()
        if record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"}:
            record = self.sessions.update(
                record,
                state="RECOVERY_DUE",
                next_run_at_utc=min(now + self.poll_interval, session.close_utc),
                terminal_reason=reason,
            )
            return self._receipt_result(
                record,
                session,
                evidence_hashes,
                SessionStatus.RECOVERY_DUE,
                (reason, "DURABLE_OWNER_RECOVERY_RETAINED"),
                0,
            )
        try:
            next_run = self._next_official_open_after(
                session,
                now_utc=now,
                reason_code="NEXT_SESSION_AFTER_NO_TRADE",
            )
        except (CalendarError, MarketDataAdapterError, SessionEngineError, ValueError):
            next_run = session.close_utc
        record = self.sessions.update(
            record,
            state="NO_TRADE",
            next_run_at_utc=next_run,
            terminal_reason=reason,
        )
        return self._receipt_result(
            record,
            session,
            evidence_hashes,
            SessionStatus.NO_TRADE,
            (reason,),
            0,
        )

    def _blocked_receipt(
        self,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        reason: str,
    ) -> ScheduledSessionResult:
        now = self._clock()
        if record.state in {"ENTRY_ACTIVE", "RECOVERY_DUE"}:
            record = self.sessions.update(
                record,
                state="RECOVERY_DUE",
                next_run_at_utc=min(now + self.poll_interval, session.close_utc),
                terminal_reason=reason,
            )
            return self._receipt_result(
                record,
                session,
                evidence_hashes,
                SessionStatus.RECOVERY_DUE,
                (reason, "DURABLE_OWNER_RECOVERY_RETAINED"),
                0,
            )
        record = self.sessions.update(
            record,
            state="BLOCKED_SAFE",
            next_run_at_utc=min(now + self.poll_interval, session.close_utc),
            terminal_reason=reason,
        )
        return self._receipt_result(
            record,
            session,
            evidence_hashes,
            SessionStatus.BLOCKED_SAFE,
            (reason,),
            0,
        )

    def _complete_receipt(
        self,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        result: CanaryResult,
        broker_mutations: int,
    ) -> ScheduledSessionResult:
        now = self._clock()
        try:
            next_run = self._next_official_open_after(
                session,
                now_utc=now,
                reason_code="NEXT_SESSION_AFTER_COMPLETED_LIFECYCLE",
            )
        except (CalendarError, MarketDataAdapterError, SessionEngineError, ValueError):
            next_run = session.close_utc
        record = self.sessions.update(
            record,
            state="COMPLETE",
            next_run_at_utc=next_run,
            terminal_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
        )
        return self._receipt_result(
            record,
            session,
            evidence_hashes,
            SessionStatus.COMPLETE,
            ("OWNER_SCOPED_LIFECYCLE_COMPLETE", *result.reason_codes),
            broker_mutations,
        )

    def _receipt_result(
        self,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
        status: SessionStatus,
        reasons: tuple[str, ...],
        broker_mutations: int,
        *,
        stack: CanarySessionStack | None = None,
    ) -> ScheduledSessionResult:
        now = self._clock()
        unique_evidence_hashes, bar_batch_lineage_heads = (
            self._terminal_bar_evidence_references(
                record=record,
                session=session,
                evidence_hashes=evidence_hashes,
            )
        )
        percentage_authority = all(
            value is not None
            for value in (
                record.risk_snapshot_sha256,
                record.risk_request_sha256,
                record.risk_decision_sha256,
                record.source_candidate_sha256,
                record.candidate_proof_sha256,
                record.approved_quantity,
            )
        )
        strategy_config, specification_sha256, manifest_byte_sha256 = (
            self._strategy_lineage(record)
        )
        receipt = {
            "engine_version": SESSION_ENGINE_VERSION,
            "run_id": record.run_id,
            "session_date": record.session_date,
            "session_checksum": session.checksum,
            "official_context_session_date": session.session_date.isoformat(),
            "official_open_utc": session.open_utc,
            "official_close_utc": session.close_utc,
            "calendar_sha256": record.calendar_sha256,
            "selected_symbol": record.selected_symbol,
            "selected_signal_event_id": record.selected_signal_event_id,
            "locked_symbols": record.locked_symbols,
            "candidate_lock_count": len(record.locked_symbols),
            "exhausted_symbols": record.exhausted_symbols,
            "remaining_symbols": record.remaining_symbols,
            "symbols_remaining": len(record.remaining_symbols),
            "maximum_symbol_locks": MAX_SESSION_SYMBOL_LOCKS,
            "last_candidate_lock_sha256": record.last_candidate_lock_sha256,
            "last_candidate_release_sha256": (record.last_candidate_release_sha256),
            "status": status.value,
            "reason_codes": reasons,
            "broker_mutations": broker_mutations,
            "evidence_sha256s": unique_evidence_hashes,
            "evidence_references": self.evidence.references(
                unique_evidence_hashes
            ),
            "specification_sha256": specification_sha256,
            "manifest_byte_sha256": manifest_byte_sha256,
            "strategy_id": strategy_config.strategy_id,
            "strategy_version": strategy_config.strategy_version,
            "model_id": MODEL_ID,
            "feed": Feed.IEX.value,
            "universe": FROZEN_UNIVERSE,
            "broker_lifecycle_validation_cap": "$25 TEST-ONLY",
            "production_position_sizing_method": "FIXED_FRACTIONAL_STOP_RISK",
            "risk_denominator": "ACCOUNT_EQUITY_NOT_BUYING_POWER",
            "active_risk_stage": self.risk_policy.stage.value,
            "execution_profile": INITIAL_CANARY_PROFILE_ID,
            "risk_policy_sha256": self.risk_policy.policy_sha256,
            "production_paper_risk_profile": active_production_paper_risk_profile(
                active_risk_stage=record.active_risk_stage,
                risk_policy_sha256=record.risk_policy_sha256,
            ),
            "percentage_risk_authority": percentage_authority,
            "risk_budget_snapshot_sha256": record.risk_snapshot_sha256,
            "percentage_risk_request_sha256": record.risk_request_sha256,
            "percentage_risk_decision_sha256": record.risk_decision_sha256,
            "source_candidate_sha256": record.source_candidate_sha256,
            "candidate_proof_sha256": record.candidate_proof_sha256,
            "approved_quantity": record.approved_quantity,
            "buying_power_role": "FINAL_AVAILABILITY_CAP_WITH_0_90_RESERVE_ONLY",
            "github_runtime_authority": "NONE",
            "automatic_git_pull": False,
            "automatic_source_mutation": False,
            "automatic_pr_merge": False,
            "extended_hours": False,
            "shorting": False,
            "leverage": False,
            "options": False,
            "crypto": False,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "recorded_at_utc": now,
        }
        if bar_batch_lineage_heads is not None:
            receipt["bar_batch_lineage_heads"] = bar_batch_lineage_heads
        receipt_hash = self.evidence.append_receipt(receipt)
        ImmutableEvidenceLedger(
            self.state_root, EvidenceLedgerKind.PAPER_OPERATIONS
        ).append(
            record_type="paper_session_receipt",
            recorded_at_utc=now,
            material={
                "paper_only": True,
                "alpha_label": False,
                "operation_class": "SESSION_TERMINAL_OR_PROGRESS_RECEIPT",
                "run_id": record.run_id,
                "session_date": record.session_date,
                "status": status.value,
                "reason_codes": list(dict.fromkeys(reasons)),
                "broker_mutations": broker_mutations,
                "reconciliation_and_owner_scoped_exit_only": True,
                "paper_fills_are_alpha_evidence": False,
                "session_receipt_sha256": receipt_hash,
            },
            lineage_sha256s=(receipt_hash,),
        )
        record = self.sessions.update(
            record,
            state=record.state,
            next_run_at_utc=record.next_run_at_utc,
            terminal_reason=record.terminal_reason,
            receipt_sha256=receipt_hash,
        )
        # Every public run result is returned only after ``finally`` closes the
        # stack.  Report post-return authority, not the pre-close receipt instant.
        lease_active = False
        return ScheduledSessionResult(
            status=status,
            reason_codes=tuple(dict.fromkeys(reasons)),
            observed_at_utc=now,
            run_id=record.run_id,
            session_date=record.session_date,
            next_run_at_utc=record.next_run_at_utc,
            selected_symbol=record.selected_symbol,
            broker_mutations=broker_mutations,
            execution_lease_active=lease_active,
            full_autonomy_proven=lease_active
            and status
            in {
                SessionStatus.ENTRY_SUBMITTED,
                SessionStatus.POSITION_MANAGED,
            },
            receipt_sha256=receipt_hash,
            risk_policy_sha256=self.risk_policy.policy_sha256,
            active_risk_stage=self.risk_policy.stage.value,
            risk_budget_snapshot_sha256=record.risk_snapshot_sha256,
            percentage_risk_request_sha256=record.risk_request_sha256,
            percentage_risk_decision_sha256=record.risk_decision_sha256,
            source_candidate_sha256=record.source_candidate_sha256,
            candidate_proof_sha256=record.candidate_proof_sha256,
            approved_quantity=record.approved_quantity,
            percentage_risk_authority=percentage_authority,
        )


__all__ = [
    "AlpacaRestSessionDataSource",
    "BoundedPaperTradeUpdatePoller",
    "CALENDAR_LOOKAHEAD_DAYS",
    "CanarySessionStack",
    "CanaryStackFactory",
    "FROZEN_UNIVERSE",
    "ImmutableSessionEvidence",
    "MODEL_ID",
    "PercentageEntryOutcome",
    "RiskSnapshotSource",
    "SESSION_RISK_POLICY_SHA256",
    "SESSION_ENGINE_VERSION",
    "ScheduledPaperSessionEngine",
    "ScheduledSessionResult",
    "SessionDataSource",
    "SessionEngineError",
    "SessionRecord",
    "SessionStateStore",
    "SessionStatus",
    "TradeUpdateObservation",
    "TradeUpdateSource",
]
