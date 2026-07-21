"""Offline deterministic replay using the same event and strategy contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import random
from typing import Callable, Iterable, Mapping

from .config import RuntimeConfig

from .data import (
    DataGapError,
    DuplicateEventError,
    EventEnvelope,
    Feed,
    FeedIntegrityError,
    MarketBar,
    MarketQuote,
    OutOfOrderEventError,
    canonical_sha256,
    require_feed,
    require_utc,
    stable_journal_hash,
)
from .domain import (
    OrderIntent,
    OrderPurpose,
    OrderType,
    RiskDecision,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    build_order_intent,
    finite_decimal,
    require_identifier,
    require_symbol,
    stable_digest,
)
from .safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine, RiskContext
from .storage import CoreStore
from .strategy import (
    OpeningRangeMomentumStrategy,
    PointInTimeFeature,
    Regime,
    StrategyContext,
)


class ReplayError(ValueError):
    """Base class for deterministic replay failures."""


class ReplayInvariantError(ReplayError):
    """Raised when replay would violate an execution invariant."""


class ReplayClock:
    """Monotonic injected event clock; it never reads wall time."""

    def __init__(self, initial_utc: datetime) -> None:
        self._now = require_utc(initial_utc, "initial_utc")

    @property
    def now_utc(self) -> datetime:
        return self._now

    def advance_to(self, timestamp: datetime) -> datetime:
        timestamp = require_utc(timestamp, "timestamp")
        if timestamp < self._now:
            raise OutOfOrderEventError("replay clock cannot move backwards")
        self._now = timestamp
        return timestamp


@dataclass(frozen=True, slots=True)
class ExecutionScenario:
    name: str
    latency_events: int
    cross_spread_fraction: Decimal
    slippage_bps: Decimal
    fill_probability: Decimal
    partial_fill_probability: Decimal
    partial_fill_fraction: Decimal

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ReplayError("scenario name cannot be blank")
        if self.latency_events < 1:
            raise ReplayError("execution must have at least one event of latency")
        for name in (
            "cross_spread_fraction",
            "slippage_bps",
            "fill_probability",
            "partial_fill_probability",
            "partial_fill_fraction",
        ):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite():
                raise ReplayError(f"{name} must be a finite Decimal")
        if self.cross_spread_fraction < 0 or self.slippage_bps < 0:
            raise ReplayError("spread crossing and slippage cannot be negative")
        if not Decimal("0") <= self.fill_probability <= Decimal("1"):
            raise ReplayError("fill_probability must be in [0, 1]")
        if not Decimal("0") <= self.partial_fill_probability <= Decimal("1"):
            raise ReplayError("partial_fill_probability must be in [0, 1]")
        if not Decimal("0") < self.partial_fill_fraction < Decimal("1"):
            raise ReplayError("partial_fill_fraction must be in (0, 1)")


OPTIMISTIC = ExecutionScenario(
    "optimistic", 1, Decimal("0.25"), Decimal("0"), Decimal("1"), Decimal("0"), Decimal("0.75")
)
BASE = ExecutionScenario(
    "base", 1, Decimal("0.5"), Decimal("1"), Decimal("0.98"), Decimal("0.05"), Decimal("0.75")
)
STRESSED = ExecutionScenario(
    "stressed", 2, Decimal("0.75"), Decimal("5"), Decimal("0.85"), Decimal("0.25"), Decimal("0.5")
)
SEVERE = ExecutionScenario(
    "severe", 3, Decimal("1"), Decimal("15"), Decimal("0.60"), Decimal("0.50"), Decimal("0.25")
)
SCENARIOS: Mapping[str, ExecutionScenario] = {
    scenario.name: scenario for scenario in (OPTIMISTIC, BASE, STRESSED, SEVERE)
}


@dataclass(frozen=True, slots=True)
class ReplayRiskSnapshot:
    """Deterministic offline authority facts consumed by production risk code.

    The snapshot deliberately contains no broker client, credential, or network
    transport. Replay creates an ephemeral in-memory authority store from these
    facts, then uses ``FixedRiskEngine`` exactly as the paper path does.
    """

    allowlisted_symbol: str = "SPY"
    account_id: str = field(default="offline_replay_account", repr=False)
    profile: RiskProfileName = RiskProfileName.BOUNDED_CHAMPION
    arm_ttl: timedelta = timedelta(minutes=30)
    run_ttl: timedelta = timedelta(minutes=30)
    lease_held: bool = True
    asset_tradable: bool = True
    asset_fractionable: bool = True
    asset_class: str = "us_equity"
    asset_status: str = "active"
    asset_is_etf: bool = True
    asset_is_leveraged: bool = False
    reconciliation_ok: bool = True
    data_gap_free: bool = True
    duplicate_free: bool = True
    ownership_conflict_free: bool = True
    startup_flat: bool = True
    no_unexplained_orders: bool = True
    dedicated_account: bool = True
    account_status: str = "active"
    kill_switch_active: bool = False
    pending_exit: bool = False
    current_gross_notional: Decimal = Decimal("0")
    current_positions: int = 0
    submissions_today: int = 0
    round_trips_today: int = 0
    daily_loss: Decimal = Decimal("0")
    buying_power: Decimal = Decimal("100000")
    cash_available: Decimal = Decimal("100000")
    owned_quantity: Decimal = Decimal("0")
    model_hash_approved: bool = True
    configuration_hash_approved: bool = True
    allow_size_reduction: bool = False
    quantity_step: Decimal = Decimal("0.000001")

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "allowlisted_symbol", require_symbol(self.allowlisted_symbol)
        )
        if not isinstance(self.account_id, str) or not self.account_id.strip():
            raise ReplayError("replay account_id cannot be blank")
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        if self.profile not in {
            RiskProfileName.SMOKE,
            RiskProfileName.CANARY,
            RiskProfileName.BOUNDED_CHAMPION,
        }:
            raise ReplayError("replay risk snapshot requires an order-capable profile")
        if self.arm_ttl <= timedelta(0) or self.run_ttl <= timedelta(0):
            raise ReplayError("replay arm and run TTLs must be positive")
        for name in ("asset_class", "asset_status", "account_status"):
            object.__setattr__(
                self, name, require_identifier(getattr(self, name), name)
            )
        for name in (
            "current_gross_notional",
            "daily_loss",
            "buying_power",
            "cash_available",
            "owned_quantity",
        ):
            object.__setattr__(
                self,
                name,
                finite_decimal(getattr(self, name), name, nonnegative=True),
            )
        object.__setattr__(
            self,
            "quantity_step",
            finite_decimal(self.quantity_step, "quantity_step", positive=True),
        )
        for name in ("current_positions", "submissions_today", "round_trips_today"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ReplayError(f"{name} must be a nonnegative integer")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)

    def runtime_config(self, feed: Feed | str) -> RuntimeConfig:
        return RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=self.profile,
            feed=require_feed(feed).value,
            allowlisted_symbols=(self.allowlisted_symbol,),
            expected_account_id=self.account_id,
            dedicated_account=self.dedicated_account,
            arm_ttl=self.arm_ttl,
        )

    def risk_context(
        self,
        *,
        config: RuntimeConfig,
        run_id: str,
        now_utc: datetime,
        run_deadline_at_utc: datetime,
        quote: MarketQuote,
        market_open: bool,
        regular_hours: bool,
        current_gross_notional: Decimal | None = None,
        current_positions: int | None = None,
        submissions_today: int | None = None,
        duplicate_free: bool | None = None,
    ) -> RiskContext:
        """Materialize the exact production risk input from immutable facts."""

        return RiskContext(
            run_id=run_id,
            account_id=self.account_id,
            now_utc=now_utc,
            run_deadline_at_utc=run_deadline_at_utc,
            mode=RuntimeMode.PAPER_ARMED,
            profile=self.profile,
            trading_host=config.trading_host,
            feed=config.feed,
            lease_held=self.lease_held,
            market_open=market_open,
            regular_hours=regular_hours,
            asset_tradable=self.asset_tradable,
            asset_fractionable=self.asset_fractionable,
            asset_class=self.asset_class,
            asset_status=self.asset_status,
            asset_is_etf=self.asset_is_etf,
            asset_is_leveraged=self.asset_is_leveraged,
            quote_bid=quote.bid,
            quote_ask=quote.ask,
            quote_observed_at_utc=quote.event_at,
            reconciliation_ok=self.reconciliation_ok,
            data_gap_free=self.data_gap_free,
            duplicate_free=(
                self.duplicate_free if duplicate_free is None else duplicate_free
            ),
            ownership_conflict_free=self.ownership_conflict_free,
            startup_flat=self.startup_flat,
            no_unexplained_orders=self.no_unexplained_orders,
            dedicated_account=self.dedicated_account,
            account_status=self.account_status,
            kill_switch_active=self.kill_switch_active,
            pending_exit=self.pending_exit,
            current_gross_notional=(
                self.current_gross_notional
                if current_gross_notional is None
                else current_gross_notional
            ),
            current_positions=(
                self.current_positions if current_positions is None else current_positions
            ),
            submissions_today=(
                self.submissions_today
                if submissions_today is None
                else submissions_today
            ),
            round_trips_today=self.round_trips_today,
            daily_loss=self.daily_loss,
            buying_power=self.buying_power,
            cash_available=self.cash_available,
            owned_quantity=self.owned_quantity,
            model_hash_approved=self.model_hash_approved,
            configuration_hash_approved=self.configuration_hash_approved,
            configuration_hash=config.configuration_hash,
            allow_size_reduction=self.allow_size_reduction,
            quantity_step=self.quantity_step,
        )


class _ReplayRiskAuthority:
    """Ephemeral local authority that feeds production risk evaluation."""

    def __init__(
        self,
        snapshot: ReplayRiskSnapshot,
        *,
        feed: Feed,
        run_id: str,
        issued_at_utc: datetime,
    ) -> None:
        self.snapshot = snapshot
        self.config = snapshot.runtime_config(feed)
        self.store = CoreStore(":memory:")
        self.issued_at_utc = require_utc(issued_at_utc, "issued_at_utc")
        self.token_expires_at_utc = self.issued_at_utc + self.config.arm_ttl
        self.run_deadline_at_utc = self.issued_at_utc + snapshot.run_ttl
        self.current_gross_notional = snapshot.current_gross_notional
        self.current_positions = snapshot.current_positions
        self.submissions_today = snapshot.submissions_today
        self._evaluated_candidates: set[str] = set()

        binding = self.store.enroll_account(
            snapshot.account_id,
            dedicated=snapshot.dedicated_account,
            enrollment_process_nonce="offline_replay_enrollment",
            enrolled_at_utc=self.issued_at_utc,
        )
        self.arm_token = "offline_replay_arm_" + stable_digest(
            {
                "run_id": run_id,
                "account_hash": binding.account_hash,
                "profile": snapshot.profile.value,
                "issued_at_utc": self.issued_at_utc,
                "snapshot_hash": snapshot.checksum,
            },
            64,
        )
        self.store.store_arm_token(
            self.arm_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=snapshot.profile.value,
            issued_at_utc=self.issued_at_utc,
            expires_at_utc=self.token_expires_at_utc,
        )
        enrollment = AccountEnrollmentManager(
            self.store, process_nonce="offline_replay_runtime"
        )
        arm_tokens = ArmTokenService(
            self.store, enrollment, clock=lambda: self.issued_at_utc
        )
        self.engine = FixedRiskEngine(self.config, self.store, arm_tokens, enrollment)

    def close(self) -> None:
        self.store.close()

    def evaluate(
        self,
        candidate: TradeCandidate,
        quote: MarketQuote,
        *,
        now_utc: datetime,
        calendar: object,
    ) -> RiskDecision:
        market_open = False
        regular_hours = False
        deadline = self.run_deadline_at_utc
        try:
            session = calendar.require_open(now_utc)  # type: ignore[attr-defined]
        except (AttributeError, ValueError):
            pass
        else:
            market_open = True
            regular_hours = True
            deadline = min(deadline, session.close_utc)
        duplicate_free = (
            self.snapshot.duplicate_free
            and candidate.stable_id not in self._evaluated_candidates
        )
        context = self.snapshot.risk_context(
            config=self.config,
            run_id=candidate.run_id,
            now_utc=now_utc,
            run_deadline_at_utc=deadline,
            quote=quote,
            market_open=market_open,
            regular_hours=regular_hours,
            current_gross_notional=self.current_gross_notional,
            current_positions=self.current_positions,
            submissions_today=self.submissions_today,
            duplicate_free=duplicate_free,
        )
        decision = self.engine.evaluate(candidate, context, self.arm_token)
        self._evaluated_candidates.add(candidate.stable_id)
        if decision.approved:
            approved_notional = decision.approved_notional
            if approved_notional is None:
                assert decision.approved_quantity is not None
                approved_notional = decision.approved_quantity * quote.ask
            if candidate.purpose is OrderPurpose.ENTRY:
                self.current_gross_notional += approved_notional
            else:
                self.current_gross_notional = max(
                    Decimal("0"), self.current_gross_notional - approved_notional
                )
            self.submissions_today += 1
        return decision


@dataclass(frozen=True, slots=True)
class ReplayExecution:
    intent_id: str
    client_order_id: str
    candidate_id: str
    status: str
    decision_event_id: str
    execution_event_id: str
    executed_at_utc: datetime
    requested_notional: Decimal
    filled_quantity: Decimal
    average_fill_price: Decimal | None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "executed_at_utc", require_utc(self.executed_at_utc, "executed_at_utc")
        )
        if self.status not in {"filled", "partially_filled", "rejected", "unfilled"}:
            raise ReplayError("unknown replay execution status")
        if self.requested_notional <= 0 or self.filled_quantity < 0:
            raise ReplayError("execution amounts are invalid")
        if self.status in {"rejected", "unfilled"}:
            if self.filled_quantity != 0 or self.average_fill_price is not None:
                raise ReplayError("non-fill cannot contain fill economics")
        elif self.average_fill_price is None or self.average_fill_price <= 0:
            raise ReplayError("fill must contain a positive average price")
        if self.decision_event_id == self.execution_event_id:
            raise ReplayInvariantError("same-event decision and execution is forbidden")


@dataclass(frozen=True, slots=True)
class ReplayResult:
    run_id: str
    scenario: str
    seed: int
    journal_hash: str
    risk_snapshot_hash: str
    candidates: tuple[TradeCandidate, ...]
    risk_decisions: tuple[RiskDecision, ...]
    intents: tuple[OrderIntent, ...]
    executions: tuple[ReplayExecution, ...]
    invariant_checks: tuple[str, ...]

    @property
    def order_sequence_hash(self) -> str:
        return canonical_sha256(
            [
                {
                    "intent_id": intent.intent_id,
                    "client_order_id": intent.client_order_id,
                    "candidate_id": intent.candidate_id,
                }
                for intent in self.intents
            ]
        )

    @property
    def result_hash(self) -> str:
        return canonical_sha256(
            {
                "run_id": self.run_id,
                "scenario": self.scenario,
                "seed": self.seed,
                "journal_hash": self.journal_hash,
                "risk_snapshot_hash": self.risk_snapshot_hash,
                "candidates": self.candidates,
                "risk_decisions": self.risk_decisions,
                "intents": self.intents,
                "executions": self.executions,
                "invariant_checks": self.invariant_checks,
                "order_sequence_hash": self.order_sequence_hash,
            }
        )


@dataclass(slots=True)
class _PendingOrder:
    candidate: TradeCandidate
    intent: OrderIntent
    decision_event_id: str
    due_index: int


def _decimal(value: object, name: str) -> Decimal:
    if isinstance(value, bool) or isinstance(value, float):
        raise ReplayError(f"{name} must not be a binary float")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ReplayError(f"{name} is not a decimal") from exc
    if not result.is_finite():
        raise ReplayError(f"{name} must be finite")
    return result


def _datetime(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if not isinstance(value, str):
        raise ReplayError(f"{name} must be a UTC datetime")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except ValueError as exc:
        raise ReplayError(f"{name} must be an ISO-8601 UTC datetime") from exc


def _stream_key(event: EventEnvelope) -> str:
    return ":".join(
        (event.provider, event.feed.value, event.symbol or "_", event.event_type)
    )


def validate_journal(
    events: Iterable[EventEnvelope], expected_feed: Feed | str
) -> tuple[EventEnvelope, ...]:
    """Validate exact input order; replay never repairs or silently sorts it."""

    expected = require_feed(expected_feed)
    ordered = tuple(events)
    seen_ids: set[str] = set()
    last_available: datetime | None = None
    last_sequences: dict[str, int] = {}
    for event in ordered:
        event.verify_checksum()
        if event.feed is not expected:
            raise FeedIntegrityError("journal contains mixed or unexpected feed")
        if event.event_id in seen_ids:
            raise DuplicateEventError(f"duplicate journal event {event.event_id}")
        if last_available is not None and event.available_at < last_available:
            raise OutOfOrderEventError("journal is not ordered by availability")
        key = _stream_key(event)
        if event.sequence is not None:
            prior = last_sequences.get(key)
            if prior is not None:
                if event.sequence <= prior:
                    raise OutOfOrderEventError("journal sequence is duplicate or reversed")
                if event.sequence != prior + 1:
                    raise DataGapError(
                        f"journal gap for {key}: expected {prior + 1}, got {event.sequence}"
                    )
            last_sequences[key] = event.sequence
        seen_ids.add(event.event_id)
        last_available = event.available_at
    return ordered


class ReplayEngine:
    """Single-run deterministic replay engine with injected clock and RNG."""

    def __init__(
        self,
        *,
        strategy: OpeningRangeMomentumStrategy,
        expected_feed: Feed | str,
        scenario: ExecutionScenario,
        clock: ReplayClock,
        rng_factory: Callable[[int], random.Random] = random.Random,
        risk_snapshot: ReplayRiskSnapshot | None = None,
    ) -> None:
        self.strategy = strategy
        self.expected_feed = require_feed(expected_feed)
        self.scenario = scenario
        self.clock = clock
        self.rng_factory = rng_factory
        self.risk_snapshot = risk_snapshot or ReplayRiskSnapshot()

    def _decode_bar(self, event: EventEnvelope) -> MarketBar:
        payload = event.payload
        return MarketBar(
            event_id=event.event_id,
            symbol=event.symbol or str(payload.get("symbol", "")),
            start_at=_datetime(payload["start_at"], "bar.start_at"),
            end_at=_datetime(payload["end_at"], "bar.end_at"),
            available_at=event.available_at,
            open=_decimal(payload["open"], "bar.open"),
            high=_decimal(payload["high"], "bar.high"),
            low=_decimal(payload["low"], "bar.low"),
            close=_decimal(payload["close"], "bar.close"),
            volume=_decimal(payload["volume"], "bar.volume"),
            feed=event.feed,
            sequence=event.sequence,
        )

    def _decode_quote(self, event: EventEnvelope) -> MarketQuote:
        payload = event.payload
        return MarketQuote(
            event_id=event.event_id,
            symbol=event.symbol or str(payload.get("symbol", "")),
            event_at=_datetime(payload.get("event_at", event.exchange_timestamp), "quote.event_at"),
            available_at=event.available_at,
            bid=_decimal(payload["bid"], "quote.bid"),
            ask=_decimal(payload["ask"], "quote.ask"),
            bid_size=_decimal(payload.get("bid_size", "0"), "quote.bid_size"),
            ask_size=_decimal(payload.get("ask_size", "0"), "quote.ask_size"),
            feed=event.feed,
            sequence=event.sequence,
        )

    def _decode_feature(self, event: EventEnvelope) -> PointInTimeFeature:
        name = "relative_volume" if event.event_type == "relative_volume" else "regime"
        value: object = event.payload["value"]
        if name == "relative_volume":
            value = _decimal(value, "relative_volume.value")
        else:
            value = Regime(str(value))
        raw_source_ids = event.payload.get("source_event_ids")
        if raw_source_ids is None:
            source_event_ids = (event.event_id,)
        else:
            if (
                not isinstance(raw_source_ids, (list, tuple))
                or not raw_source_ids
                or any(
                    not isinstance(source_id, str) or not source_id
                    for source_id in raw_source_ids
                )
            ):
                raise ReplayError(f"{name}.source_event_ids is invalid")
            source_event_ids = tuple(raw_source_ids)
            if len(set(source_event_ids)) != len(source_event_ids):
                raise ReplayError(f"{name}.source_event_ids contains duplicates")
        feature_id = event.payload.get("feature_id")
        if feature_id is None:
            feature_id = "feature_" + event.event_id
        if not isinstance(feature_id, str) or not feature_id:
            raise ReplayError(f"{name}.feature_id is invalid")
        return PointInTimeFeature(
            feature_id=feature_id,
            name=name,
            value=value,
            observed_at_utc=_datetime(
                event.payload.get("observed_at", event.exchange_timestamp),
                f"{name}.observed_at",
            ),
            available_at_utc=event.available_at,
            source_event_ids=source_event_ids,
            version=str(event.payload.get("version", "1")),
        )

    def _execute(
        self,
        pending: _PendingOrder,
        event: EventEnvelope,
        quote: MarketQuote | None,
        rng: random.Random,
    ) -> ReplayExecution:
        requested = pending.intent.notional
        if requested is None:
            raise ReplayInvariantError("replay currently requires notional intents")
        quote_is_unusable = (
            quote is None
            or quote.symbol != pending.intent.symbol
            or event.available_at - quote.event_at > self.strategy.config.max_quote_age
        )
        if quote_is_unusable:
            return ReplayExecution(
                pending.intent.intent_id,
                pending.intent.client_order_id,
                pending.intent.candidate_id,
                "unfilled",
                pending.decision_event_id,
                event.event_id,
                event.available_at,
                requested,
                Decimal("0"),
                None,
            )
        if Decimal(str(rng.random())) > self.scenario.fill_probability:
            return ReplayExecution(
                pending.intent.intent_id,
                pending.intent.client_order_id,
                pending.intent.candidate_id,
                "rejected",
                pending.decision_event_id,
                event.event_id,
                event.available_at,
                requested,
                Decimal("0"),
                None,
            )
        adverse_spread = quote.spread * self.scenario.cross_spread_fraction
        slippage = quote.midpoint * self.scenario.slippage_bps / Decimal("10000")
        price = quote.midpoint + adverse_spread + slippage
        partial = (
            Decimal(str(rng.random())) < self.scenario.partial_fill_probability
        )
        fraction = self.scenario.partial_fill_fraction if partial else Decimal("1")
        quantity = (requested * fraction) / price
        return ReplayExecution(
            pending.intent.intent_id,
            pending.intent.client_order_id,
            pending.intent.candidate_id,
            "partially_filled" if partial else "filled",
            pending.decision_event_id,
            event.event_id,
            event.available_at,
            requested,
            quantity,
            price,
        )

    def run(
        self,
        events: Iterable[EventEnvelope],
        *,
        context: StrategyContext,
        seed: int,
    ) -> ReplayResult:
        ordered = validate_journal(events, self.expected_feed)
        if ordered and self.clock.now_utc > ordered[0].available_at:
            raise ReplayError("injected replay clock starts after the journal")
        rng = self.rng_factory(seed)
        bars: dict[str, list[MarketBar]] = {}
        quotes: dict[str, MarketQuote] = {}
        relative_volume: dict[str, PointInTimeFeature] = {}
        regimes: dict[str, PointInTimeFeature] = {}
        candidates: list[TradeCandidate] = []
        risk_decisions: list[RiskDecision] = []
        intents: list[OrderIntent] = []
        executions: list[ReplayExecution] = []
        pending: list[_PendingOrder] = []
        seen_candidates: set[str] = set()
        # Construct the ephemeral offline authority only when the first causal
        # candidate is ready.  Strategy V1 cannot produce a candidate until a
        # 30-minute opening range and the first post-range bar have closed; an
        # authority issued at the first opening bar would therefore expire
        # before it could evaluate the first eligible decision.
        authority: _ReplayRiskAuthority | None = None

        try:
            for index, event in enumerate(ordered):
                self.clock.advance_to(event.available_at)
                symbol = event.symbol or ""
                if event.event_type == "bar":
                    bars.setdefault(symbol, []).append(self._decode_bar(event))
                elif event.event_type == "quote":
                    quotes[symbol] = self._decode_quote(event)
                elif event.event_type in {"relative_volume", "regime"}:
                    feature = self._decode_feature(event)
                    target = relative_volume if event.event_type == "relative_volume" else regimes
                    target[symbol] = feature
                elif event.event_type not in {"heartbeat", "session"}:
                    raise ReplayError(f"unsupported replay event type {event.event_type!r}")

                due, pending = (
                    [item for item in pending if item.due_index <= index],
                    [item for item in pending if item.due_index > index],
                )
                for item in due:
                    executions.append(
                        self._execute(item, event, quotes.get(item.intent.symbol), rng)
                    )

                # Quotes are the executable later event. A signal bar alone can
                # never manufacture an order or a fill.
                if event.event_type != "quote":
                    continue
                evaluation = self.strategy.evaluate(
                    context=context,
                    symbol=symbol,
                    bars=tuple(bars.get(symbol, ())),
                    quote=quotes[symbol],
                    decision_event_id=event.event_id,
                    decision_event_available_at=event.available_at,
                    as_of_utc=self.clock.now_utc,
                )
                candidate = evaluation.candidate
                if candidate is None or candidate.stable_id in seen_candidates:
                    continue
                seen_candidates.add(candidate.stable_id)
                candidates.append(candidate)
                if authority is None:
                    authority = _ReplayRiskAuthority(
                        self.risk_snapshot,
                        feed=self.expected_feed,
                        run_id=context.run_id,
                        issued_at_utc=self.clock.now_utc,
                    )
                decision = authority.evaluate(
                    candidate,
                    quotes[symbol],
                    now_utc=self.clock.now_utc,
                    calendar=self.strategy.calendar,
                )
                risk_decisions.append(decision)
                if not decision.approved:
                    continue
                intent = build_order_intent(
                    candidate,
                    decision,
                    created_at_utc=self.clock.now_utc,
                    order_type=OrderType.MARKET,
                )
                intents.append(intent)
                pending.append(
                    _PendingOrder(
                        candidate=candidate,
                        intent=intent,
                        decision_event_id=event.event_id,
                        due_index=index + self.scenario.latency_events,
                    )
                )
        finally:
            if authority is not None:
                authority.close()

        client_ids = [intent.client_order_id for intent in intents]
        if len(client_ids) != len(set(client_ids)):
            raise ReplayInvariantError("client order IDs are not unique")
        if any(
            execution.executed_at_utc <= candidate.available_at_utc
            for execution in executions
            for candidate in candidates
            if candidate.stable_id == execution.candidate_id
        ):
            raise ReplayInvariantError("execution did not follow candidate availability")
        return ReplayResult(
            run_id=context.run_id,
            scenario=self.scenario.name,
            seed=seed,
            journal_hash=stable_journal_hash(ordered),
            risk_snapshot_hash=self.risk_snapshot.checksum,
            candidates=tuple(candidates),
            risk_decisions=tuple(risk_decisions),
            intents=tuple(intents),
            executions=tuple(executions),
            invariant_checks=(
                "exact_feed",
                "ordered_gap_free_journal",
                "production_fixed_risk_and_intent_builder",
                "offline_authoritative_risk_snapshot",
                "no_same_event_execution",
                "unique_stable_client_ids",
                "injected_clock_and_rng",
            ),
        )
