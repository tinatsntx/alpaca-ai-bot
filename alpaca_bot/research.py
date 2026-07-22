"""Deterministic offline strategy research over immutable replay fixtures.

This module is deliberately separate from broker execution.  It turns strict
historical fixtures into reproducible, content-addressed research evidence by
running the production strategy, fixed-risk engine, and intent builder under
every declared execution-cost scenario.  Later immutable market observations
provide stop/target/time-exit outcomes; broker or paper fills are never labels.
"""

from __future__ import annotations

from dataclasses import dataclass, fields, is_dataclass, replace
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any, Callable, Iterable, Mapping, Sequence

from .data import EventEnvelope, MarketBar, MarketQuote, require_utc
from .domain import TradeCandidate, require_identifier, require_symbol
from .fixture_io import LoadedReplay, load_replay_fixture
from .learning import (
    AppendOnlyTrialRegistry,
    META_REDUCTION_FACTORS,
    MetaAction,
    ResearchPlan,
    TrialSpec,
    TrialStatus,
)
from .replay import ExecutionScenario, ReplayExecution, SCENARIOS
from .strategy_evaluation import (
    CONTEXT_EVALUATION_ARM_ID,
    PRICE_ONLY_EVALUATION_ARM_ID,
    StrategyArmIdentity,
    evaluate_context_arm,
    evaluate_price_only_arm,
    require_arm_identity_parity,
)


UTC = timezone.utc
RESEARCH_SCHEMA_VERSION = "offline-research-v2"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
OBSERVED_BAR_ORIGIN = "OBSERVED_PROVIDER_BAR"
IMPUTED_BAR_ORIGIN = "IMPUTED_NO_PROVIDER_BAR"
IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE = (
    "IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE"
)
IMPUTED_ENTRY_MARK_FORBIDDEN = "IMPUTED_ENTRY_MARK_FORBIDDEN"
IMPUTED_OUTCOME_MARK_FORBIDDEN = "IMPUTED_OUTCOME_MARK_FORBIDDEN"
REGULAR_SESSION_OUTCOME_UNAVAILABLE = "REGULAR_SESSION_OUTCOME_UNAVAILABLE"


class ResearchError(RuntimeError):
    """Base error for offline research orchestration."""


class ResearchCausalityError(ResearchError):
    """Raised when research inputs violate chronological availability."""


class ResearchArtifactError(ResearchError):
    """Raised when a content-addressed report is malformed or altered."""


def _now_utc() -> datetime:
    return datetime.now(tz=UTC)


def _decimal(value: object, name: str) -> Decimal:
    if isinstance(value, (bool, float)):
        raise ResearchError(f"{name} must use an exact decimal value")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ResearchError(f"{name} must be a decimal") from exc
    if not result.is_finite():
        raise ResearchError(f"{name} must be finite")
    return result


def _datetime(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if not isinstance(value, str):
        raise ResearchError(f"{name} must be an ISO-8601 timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except ValueError as exc:
        raise ResearchError(f"{name} must be an ISO-8601 UTC timestamp") from exc


def _plain(value: Any) -> Any:
    """Convert a report value to stable, human-readable strict JSON."""

    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ResearchArtifactError("non-finite Decimal cannot enter a report")
        return format(value, "f")
    if isinstance(value, float):
        raise ResearchArtifactError("binary floats cannot enter a research report")
    if isinstance(value, datetime):
        return require_utc(value).isoformat().replace("+00:00", "Z")
    if isinstance(value, Enum):
        return _plain(value.value)
    if is_dataclass(value):
        return {field.name: _plain(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key in sorted(value):
            if not isinstance(key, str):
                raise ResearchArtifactError("report mapping keys must be strings")
            result[key] = _plain(value[key])
        return result
    if isinstance(value, (tuple, list)):
        return [_plain(item) for item in value]
    raise ResearchArtifactError(f"unsupported report value {type(value).__name__}")


def _canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        _plain(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _content_hash(value: Any) -> str:
    return hashlib.sha256(_canonical_bytes(value)).hexdigest()


@dataclass(frozen=True, slots=True)
class ResearchEvidencePolicy:
    """Predeclared minimum evidence and conservative edge-screening policy."""

    minimum_sessions: int = 60
    minimum_closed_trades_per_scenario: int = 30
    positive_net_scenarios: tuple[str, ...] = ("base", "stressed", "severe")

    def __post_init__(self) -> None:
        if (
            isinstance(self.minimum_sessions, bool)
            or not isinstance(self.minimum_sessions, int)
            or self.minimum_sessions < 1
        ):
            raise ValueError("minimum_sessions must be a positive integer")
        if (
            isinstance(self.minimum_closed_trades_per_scenario, bool)
            or not isinstance(self.minimum_closed_trades_per_scenario, int)
            or self.minimum_closed_trades_per_scenario < 1
        ):
            raise ValueError(
                "minimum_closed_trades_per_scenario must be a positive integer"
            )
        scenarios = tuple(dict.fromkeys(self.positive_net_scenarios))
        if not scenarios or any(name not in SCENARIOS for name in scenarios):
            raise ValueError("positive_net_scenarios must be declared cost scenarios")
        object.__setattr__(self, "positive_net_scenarios", scenarios)


@dataclass(frozen=True, slots=True)
class ResearchSentimentDecision:
    """Causal, bounded overlay for an already-existing price candidate.

    A decision is matched by session and symbol.  ``candidate_id`` may further
    pin it to one immutable candidate.  It can only preserve, reduce, or veto
    participation; it can never create a candidate or increase its size.
    """

    decision_id: str
    session_id: str
    symbol: str
    observed_at_utc: datetime
    available_at_utc: datetime
    action: MetaAction | str
    participation_factor: Decimal = Decimal("1")
    source_record_sha256: str = ""
    candidate_id: str | None = None
    expires_at_utc: datetime | None = None
    source: str = "immutable_sentiment_decision"
    paper_fill_derived: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "decision_id", require_identifier(self.decision_id, "decision_id")
        )
        object.__setattr__(
            self, "session_id", require_identifier(self.session_id, "session_id")
        )
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if observed > available:
            raise ResearchCausalityError("sentiment cannot be available before observation")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        if self.expires_at_utc is not None:
            expires = require_utc(self.expires_at_utc, "expires_at_utc")
            if expires <= available:
                raise ValueError("sentiment expiry must follow availability")
            object.__setattr__(self, "expires_at_utc", expires)
        action = MetaAction(self.action)
        object.__setattr__(self, "action", action)
        factor = _decimal(self.participation_factor, "participation_factor")
        if action is MetaAction.VETO:
            if factor != 0:
                raise ValueError("VETO requires participation factor 0")
        elif action is MetaAction.REDUCE:
            if factor not in META_REDUCTION_FACTORS:
                raise ValueError("REDUCE factor is outside the allowlist")
        elif factor != 1:
            raise ValueError("ACCEPT and ABSTAIN require participation factor 1")
        object.__setattr__(self, "participation_factor", factor)
        if not _SHA256_RE.fullmatch(self.source_record_sha256):
            raise ValueError("source_record_sha256 must be lowercase SHA-256")
        if self.candidate_id is not None:
            object.__setattr__(
                self,
                "candidate_id",
                require_identifier(self.candidate_id, "candidate_id"),
            )
        if self.source != "immutable_sentiment_decision":
            raise ResearchCausalityError("sentiment research requires immutable decisions")
        if self.paper_fill_derived:
            raise ResearchCausalityError("paper fills cannot produce sentiment decisions")


@dataclass(frozen=True, slots=True)
class FixtureEvidence:
    fixture_sha256: str
    session_id: str
    run_id: str
    first_available_at_utc: datetime
    last_available_at_utc: datetime
    event_count: int
    symbol: str


@dataclass(frozen=True, slots=True)
class ResearchTrade:
    session_id: str
    scenario: str
    candidate_id: str
    symbol: str
    candidate_available_at_utc: datetime
    entry_status: str
    entry_executed_at_utc: datetime | None
    entry_reference_price: Decimal | None
    entry_fill_price: Decimal | None
    filled_quantity: Decimal
    entry_notional: Decimal
    exit_reason: str | None
    exit_triggered_at_utc: datetime | None
    exited_at_utc: datetime | None
    raw_exit_price: Decimal | None
    exit_fill_price: Decimal | None
    gross_return_proxy: Decimal | None
    net_return_proxy: Decimal | None
    gross_pnl_proxy: Decimal | None
    net_pnl_proxy: Decimal | None
    hold_seconds: int | None
    turnover_notional_proxy: Decimal
    notional_exposure_hours_proxy: Decimal | None
    adverse_same_bar_ordering_applied: bool
    source_event_hashes: tuple[str, ...]
    outcome_source: str
    paper_fill_used_as_label: bool
    sentiment_coverage: str
    sentiment_action: MetaAction
    sentiment_participation_factor: Decimal
    sentiment_net_pnl_proxy: Decimal | None
    sentiment_incremental_net_pnl_proxy: Decimal | None
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Metrics:
    session_count: int
    candidate_count: int
    intent_count: int
    risk_rejected_count: int
    filled_entry_count: int
    partial_fill_count: int
    rejected_entry_count: int
    unfilled_entry_count: int
    pending_entry_count: int
    closed_trade_count: int
    unclosed_trade_count: int
    win_count: int
    loss_count: int
    win_rate: Decimal | None
    average_trade_net_pnl_proxy: Decimal | None
    average_trade_net_return_proxy: Decimal | None
    closed_trade_gross_pnl_proxy: Decimal
    closed_trade_net_pnl_proxy: Decimal
    gross_pnl_proxy: Decimal | None
    net_pnl_proxy: Decimal | None
    gross_return_proxy: Decimal | None
    net_return_proxy: Decimal | None
    max_drawdown_pnl_proxy: Decimal | None
    turnover_notional_proxy: Decimal
    notional_exposure_hours_proxy: Decimal | None
    fill_rate: Decimal | None
    reject_rate: Decimal | None
    unfilled_rate: Decimal | None
    sentiment_input_count: int
    sentiment_covered_candidate_count: int
    sentiment_missing_candidate_count: int
    sentiment_unused_input_count: int
    sentiment_action_counts: Mapping[str, int]
    sentiment_net_pnl_proxy: Decimal | None
    sentiment_incremental_net_pnl_proxy: Decimal | None
    unavailable_reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SessionScenarioReport:
    evaluation_arm_id: str
    strategy_id: str
    strategy_version: str
    strategy_config_sha256: str
    source_config_sha256: str
    journal_sha256: str
    opportunity_ids: tuple[str, ...]
    opportunity_sha256s: tuple[str, ...]
    opportunity_set_sha256: str
    session_id: str
    fixture_sha256: str
    scenario: str
    metrics: Metrics
    trades: tuple[ResearchTrade, ...]


@dataclass(frozen=True, slots=True)
class ScenarioReport:
    evaluation_arm_id: str
    scenario: str
    aggregate: Metrics
    sessions: tuple[SessionScenarioReport, ...]


@dataclass(frozen=True, slots=True)
class EvidenceAssessment:
    observed_sessions: int
    required_sessions: int
    required_closed_trades_per_scenario: int
    chronological_sessions: bool
    sufficient_evidence: bool
    offline_edge_candidate: bool
    edge_claim: str
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ResearchReport:
    trial_id: str
    cycle_id: str
    created_at_utc: datetime
    status: str
    fixtures: tuple[FixtureEvidence, ...]
    scenarios: tuple[ScenarioReport, ...]
    baseline_scenarios: tuple[ScenarioReport, ...]
    strategy_parity: tuple[StrategyArmIdentity, ...]
    baseline_strategy_parity: tuple[StrategyArmIdentity, ...]
    sentiment_comparison_requested: bool
    sentiment_input_count: int
    evidence: EvidenceAssessment
    paper_fills_used_as_alpha_labels: bool = False
    alpha_label_source: str = "immutable_replay_market_data"
    failure_type: str | None = None
    reason_codes: tuple[str, ...] = ()
    schema_version: str = RESEARCH_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.status not in {"completed", "failed"}:
            raise ValueError("research report status is invalid")
        if self.paper_fills_used_as_alpha_labels:
            raise ResearchCausalityError("paper fills cannot be alpha labels")
        if self.alpha_label_source != "immutable_replay_market_data":
            raise ResearchCausalityError("research label source is not immutable market data")
        if self.status == "completed":
            expected_scenarios = tuple(SCENARIOS)
            if tuple(item.scenario for item in self.scenarios) != expected_scenarios:
                raise ResearchCausalityError("context arm lacks every declared scenario")
            if tuple(item.scenario for item in self.baseline_scenarios) != expected_scenarios:
                raise ResearchCausalityError("price-only arm lacks every declared scenario")
            if any(
                item.evaluation_arm_id != CONTEXT_EVALUATION_ARM_ID
                for item in self.scenarios
            ):
                raise ResearchCausalityError("primary scenarios are not context-gated V1")
            if any(
                item.evaluation_arm_id != PRICE_ONLY_EVALUATION_ARM_ID
                for item in self.baseline_scenarios
            ):
                raise ResearchCausalityError("baseline scenarios are not price-only")
            if len(self.strategy_parity) != len(self.fixtures) or len(
                self.baseline_strategy_parity
            ) != len(self.fixtures):
                raise ResearchCausalityError("strategy parity evidence is incomplete")

    def payload_dict(self) -> dict[str, Any]:
        return _plain(self)

    @property
    def report_sha256(self) -> str:
        return _content_hash(self.payload_dict())

    def to_dict(self) -> dict[str, Any]:
        payload = self.payload_dict()
        return {**payload, "report_sha256": self.report_sha256}


@dataclass(frozen=True, slots=True)
class _Observation:
    index: int
    event_id: str
    event_hash: str
    kind: str
    observed_at_utc: datetime
    available_at_utc: datetime
    mark: Decimal
    low: Decimal
    high: Decimal
    spread_bps: Decimal | None
    bar_start_at_utc: datetime | None
    is_imputed_bar: bool = False


def is_imputed_bar_event(event: EventEnvelope) -> bool:
    """Return whether a replay bar is a continuity record, not a market mark."""

    return (
        event.event_type == "bar"
        and event.payload.get("bar_origin") == IMPUTED_BAR_ORIGIN
    )


def _decode_observation(index: int, event: EventEnvelope) -> _Observation | None:
    payload = event.payload
    if event.event_type == "bar":
        bar_origin = payload.get("bar_origin")
        if bar_origin not in {None, OBSERVED_BAR_ORIGIN, IMPUTED_BAR_ORIGIN}:
            raise ResearchCausalityError("bar origin is not recognized")
        bar = MarketBar(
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
        return _Observation(
            index,
            event.event_id,
            event.checksum,
            "bar",
            bar.end_at,
            bar.available_at,
            bar.close,
            bar.low,
            bar.high,
            None,
            bar.start_at,
            bar_origin == IMPUTED_BAR_ORIGIN,
        )
    if event.event_type == "quote":
        quote = MarketQuote(
            event_id=event.event_id,
            symbol=event.symbol or str(payload.get("symbol", "")),
            event_at=_datetime(
                payload.get("event_at", event.exchange_timestamp), "quote.event_at"
            ),
            available_at=event.available_at,
            bid=_decimal(payload["bid"], "quote.bid"),
            ask=_decimal(payload["ask"], "quote.ask"),
            bid_size=_decimal(payload.get("bid_size", "0"), "quote.bid_size"),
            ask_size=_decimal(payload.get("ask_size", "0"), "quote.ask_size"),
            feed=event.feed,
            sequence=event.sequence,
        )
        return _Observation(
            index,
            event.event_id,
            event.checksum,
            "quote",
            quote.event_at,
            quote.available_at,
            quote.bid,
            quote.bid,
            quote.bid,
            quote.spread_bps,
            None,
        )
    return None


def _observations(loaded: LoadedReplay, symbol: str) -> tuple[_Observation, ...]:
    return tuple(
        observation
        for index, event in enumerate(loaded.events)
        if event.symbol == symbol
        for observation in (_decode_observation(index, event),)
        if observation is not None
    )


def _execution_by_candidate(
    executions: Iterable[ReplayExecution],
) -> Mapping[str, ReplayExecution]:
    result: dict[str, ReplayExecution] = {}
    for execution in executions:
        if execution.candidate_id in result:
            raise ResearchError("multiple entry executions exist for one candidate")
        result[execution.candidate_id] = execution
    return result


def _find_entry_reference(
    observations: Sequence[_Observation], candidate: TradeCandidate
) -> tuple[Decimal | None, Decimal | None, tuple[str, ...]]:
    causal_quotes = [
        item
        for item in observations
        if item.kind == "quote"
        and item.available_at_utc <= candidate.available_at_utc
        and item.observed_at_utc <= candidate.available_at_utc
    ]
    if not causal_quotes:
        return None, None, ()
    quote = causal_quotes[-1]
    midpoint = (quote.low + quote.high) / Decimal("2")
    return midpoint, quote.spread_bps, (quote.event_hash,)


def _sentiment_for_candidate(
    candidate: TradeCandidate,
    session_id: str,
    indexed: Mapping[tuple[str, str], ResearchSentimentDecision],
    *,
    requested: bool,
) -> tuple[str, MetaAction, Decimal, tuple[str, ...], str | None]:
    if not requested:
        return "not_requested", MetaAction.ABSTAIN, Decimal("1"), (), None
    decision = indexed.get((session_id, candidate.symbol))
    if decision is None:
        return (
            "missing",
            MetaAction.ABSTAIN,
            Decimal("1"),
            ("SENTIMENT_MISSING_NEUTRAL",),
            None,
        )
    if decision.candidate_id is not None and decision.candidate_id != candidate.stable_id:
        raise ResearchCausalityError("sentiment candidate identity does not match")
    if decision.available_at_utc > candidate.available_at_utc:
        raise ResearchCausalityError("sentiment was not available at candidate decision time")
    if (
        decision.expires_at_utc is not None
        and candidate.available_at_utc >= decision.expires_at_utc
    ):
        return (
            "expired",
            MetaAction.ABSTAIN,
            Decimal("1"),
            ("SENTIMENT_EXPIRED_NEUTRAL",),
            decision.decision_id,
        )
    return (
        "covered",
        MetaAction(decision.action),
        decision.participation_factor,
        ("SENTIMENT_CAUSAL_OVERLAY",),
        decision.decision_id,
    )


def _empty_trade(
    *,
    session_id: str,
    scenario: str,
    candidate: TradeCandidate,
    entry_status: str,
    sentiment: tuple[str, MetaAction, Decimal, tuple[str, ...], str | None],
    execution: ReplayExecution | None = None,
    entry_reference: Decimal | None = None,
    source_hashes: tuple[str, ...] = (),
) -> ResearchTrade:
    coverage, action, factor, sentiment_reasons, _ = sentiment
    requested_notional = (
        execution.requested_notional
        if execution is not None
        else (candidate.base_notional or Decimal("0"))
    )
    return ResearchTrade(
        session_id=session_id,
        scenario=scenario,
        candidate_id=candidate.stable_id,
        symbol=candidate.symbol,
        candidate_available_at_utc=candidate.available_at_utc,
        entry_status=entry_status,
        entry_executed_at_utc=(
            execution.executed_at_utc if execution is not None else None
        ),
        entry_reference_price=entry_reference,
        entry_fill_price=(
            execution.average_fill_price if execution is not None else None
        ),
        filled_quantity=(
            execution.filled_quantity if execution is not None else Decimal("0")
        ),
        entry_notional=(
            execution.filled_quantity * execution.average_fill_price
            if execution is not None and execution.average_fill_price is not None
            else requested_notional
        ),
        exit_reason=None,
        exit_triggered_at_utc=None,
        exited_at_utc=None,
        raw_exit_price=None,
        exit_fill_price=None,
        gross_return_proxy=None,
        net_return_proxy=None,
        gross_pnl_proxy=None,
        net_pnl_proxy=None,
        hold_seconds=None,
        turnover_notional_proxy=(
            execution.filled_quantity * execution.average_fill_price
            if execution is not None and execution.average_fill_price is not None
            else Decimal("0")
        ),
        notional_exposure_hours_proxy=None,
        adverse_same_bar_ordering_applied=False,
        source_event_hashes=source_hashes,
        outcome_source="immutable_replay_market_data",
        paper_fill_used_as_label=False,
        sentiment_coverage=coverage,
        sentiment_action=action,
        sentiment_participation_factor=factor,
        sentiment_net_pnl_proxy=None,
        sentiment_incremental_net_pnl_proxy=None,
        reason_codes=tuple((*sentiment_reasons, entry_status.upper())),
    )


def _evaluate_trade_lifecycle(
    *,
    loaded: LoadedReplay,
    scenario: ExecutionScenario,
    candidate: TradeCandidate,
    execution: ReplayExecution | None,
    has_intent: bool,
    sentiment: tuple[str, MetaAction, Decimal, tuple[str, ...], str | None],
) -> ResearchTrade:
    try:
        session_date = date.fromisoformat(loaded.events[0].session_id)
    except (IndexError, ValueError) as exc:
        raise ResearchCausalityError(
            "replay session identity is not an official calendar date"
        ) from exc
    session = loaded.engine.strategy.calendar.require_session(session_date)
    observations = _observations(loaded, candidate.symbol)
    entry_reference, entry_spread_bps, reference_hashes = _find_entry_reference(
        observations, candidate
    )
    event_by_id = {event.event_id: event for event in loaded.events}
    if any(
        is_imputed_bar_event(event_by_id[source_id])
        for source_id in candidate.source_event_ids
        if source_id in event_by_id
    ):
        empty = _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status="risk_rejected",
            sentiment=sentiment,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
        return replace(
            empty,
            reason_codes=tuple(
                (*empty.reason_codes, IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE)
            ),
        )
    if execution is None:
        return _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status="pending_entry" if has_intent else "risk_rejected",
            sentiment=sentiment,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
    if execution.status in {"rejected", "unfilled"}:
        return _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status=execution.status,
            sentiment=sentiment,
            execution=execution,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
    if execution.average_fill_price is None or execution.filled_quantity <= 0:
        raise ResearchError("filled replay execution lacks valid economics")
    if (
        candidate.stop_price is None
        or candidate.take_profit is None
        or candidate.exit_at_utc is None
    ):
        return _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status=execution.status,
            sentiment=sentiment,
            execution=execution,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
    exit_at_utc = candidate.exit_at_utc
    if (
        execution.executed_at_utc >= session.close_utc
        or exit_at_utc > session.close_utc
    ):
        empty = _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status=execution.status,
            sentiment=sentiment,
            execution=execution,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
        return replace(
            empty,
            reason_codes=tuple(
                (*empty.reason_codes, REGULAR_SESSION_OUTCOME_UNAVAILABLE)
            ),
        )
    try:
        entry_event_index = next(
            index
            for index, event in enumerate(loaded.events)
            if event.event_id == execution.execution_event_id
        )
    except StopIteration as exc:
        raise ResearchError("entry execution event is absent from fixture") from exc

    if is_imputed_bar_event(loaded.events[entry_event_index]):
        empty = _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status="unfilled",
            sentiment=sentiment,
            entry_reference=entry_reference,
            source_hashes=reference_hashes,
        )
        return replace(
            empty,
            reason_codes=tuple((*empty.reason_codes, IMPUTED_ENTRY_MARK_FORBIDDEN)),
        )

    raw_after_entry = [
        item
        for item in observations
        if item.index > entry_event_index
        and item.observed_at_utc > execution.executed_at_utc
        and item.observed_at_utc < session.close_utc
        and item.available_at_utc < session.close_utc
        and (
            item.kind != "bar"
            or (
                item.bar_start_at_utc is not None
                and item.bar_start_at_utc >= execution.executed_at_utc
            )
        )
    ]
    imputed_outcome_present = any(
        item.is_imputed_bar
        and item.observed_at_utc <= exit_at_utc
        for item in raw_after_entry
    )
    after_entry = [item for item in raw_after_entry if not item.is_imputed_bar]
    outcome_quality_reasons = (
        (IMPUTED_OUTCOME_MARK_FORBIDDEN,) if imputed_outcome_present else ()
    )
    trigger: _Observation | None = None
    trigger_reason: str | None = None
    trigger_price: Decimal | None = None
    adverse_same_bar = False
    last_mature_mark: _Observation | None = None
    for item in after_entry:
        if item.observed_at_utc <= exit_at_utc:
            last_mature_mark = item
            stop_hit = item.low <= candidate.stop_price
            target_hit = item.high >= candidate.take_profit
            if stop_hit and target_hit:
                trigger = item
                trigger_reason = "stop_loss"
                trigger_price = candidate.stop_price
                adverse_same_bar = item.kind == "bar"
                break
            if stop_hit:
                trigger = item
                trigger_reason = "stop_loss"
                trigger_price = candidate.stop_price
                break
            if target_hit:
                trigger = item
                trigger_reason = "take_profit"
                trigger_price = candidate.take_profit
                break
    if trigger is None:
        if last_mature_mark is None:
            empty = _empty_trade(
                session_id=loaded.events[0].session_id,
                scenario=scenario.name,
                candidate=candidate,
                entry_status=execution.status,
                sentiment=sentiment,
                execution=execution,
                entry_reference=entry_reference,
                source_hashes=reference_hashes,
            )
            return ResearchTrade(
                **{
                    **{field.name: getattr(empty, field.name) for field in fields(empty)},
                    "reason_codes": tuple(
                        (
                            *empty.reason_codes,
                            *outcome_quality_reasons,
                            "NO_LATER_MARKET_DATA",
                            REGULAR_SESSION_OUTCOME_UNAVAILABLE,
                        )
                    ),
                }
            )
        maturity_mark = next(
            (
                item
                for item in after_entry
                if item.index >= last_mature_mark.index
                and item.observed_at_utc >= exit_at_utc
                and item.available_at_utc >= exit_at_utc
            ),
            None,
        )
        if maturity_mark is None:
            empty = _empty_trade(
                session_id=loaded.events[0].session_id,
                scenario=scenario.name,
                candidate=candidate,
                entry_status=execution.status,
                sentiment=sentiment,
                execution=execution,
                entry_reference=entry_reference,
                source_hashes=reference_hashes,
            )
            return ResearchTrade(
                **{
                    **{field.name: getattr(empty, field.name) for field in fields(empty)},
                    "reason_codes": tuple(
                        (
                            *empty.reason_codes,
                            *outcome_quality_reasons,
                            "LABEL_HORIZON_NOT_MATURE",
                            REGULAR_SESSION_OUTCOME_UNAVAILABLE,
                        )
                    ),
                }
            )
        trigger = maturity_mark
        trigger_reason = "time_exit"
        trigger_price = maturity_mark.mark

    assert trigger_reason is not None and trigger_price is not None
    due_index = trigger.index + scenario.latency_events
    if due_index >= len(loaded.events):
        empty = _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status=execution.status,
            sentiment=sentiment,
            execution=execution,
            entry_reference=entry_reference,
            source_hashes=tuple((*reference_hashes, trigger.event_hash)),
        )
        return ResearchTrade(
            **{
                **{field.name: getattr(empty, field.name) for field in fields(empty)},
                "exit_reason": trigger_reason,
                "exit_triggered_at_utc": trigger.available_at_utc,
                "adverse_same_bar_ordering_applied": adverse_same_bar,
                "reason_codes": tuple(
                    (*empty.reason_codes, "EXIT_LATENCY_EVENT_NOT_AVAILABLE")
                ),
            }
        )

    due_event = loaded.events[due_index]
    if (
        due_event.available_at >= session.close_utc
        or due_event.exchange_timestamp >= session.close_utc
    ):
        empty = _empty_trade(
            session_id=loaded.events[0].session_id,
            scenario=scenario.name,
            candidate=candidate,
            entry_status=execution.status,
            sentiment=sentiment,
            execution=execution,
            entry_reference=entry_reference,
            source_hashes=tuple((*reference_hashes, trigger.event_hash)),
        )
        return replace(
            empty,
            exit_reason=trigger_reason,
            exit_triggered_at_utc=trigger.available_at_utc,
            adverse_same_bar_ordering_applied=adverse_same_bar,
            reason_codes=tuple(
                (
                    *empty.reason_codes,
                    *outcome_quality_reasons,
                    REGULAR_SESSION_OUTCOME_UNAVAILABLE,
                )
            ),
        )
    if is_imputed_bar_event(due_event):
        outcome_quality_reasons = tuple(
            dict.fromkeys(
                (*outcome_quality_reasons, IMPUTED_OUTCOME_MARK_FORBIDDEN)
            )
        )
    due_observations = [
        item
        for item in after_entry
        if item.index <= due_index and item.observed_at_utc > execution.executed_at_utc
    ]
    if trigger_reason == "time_exit":
        due_mark = next(
            (
                item
                for item in after_entry
                if item.index >= due_index
                and item.observed_at_utc >= exit_at_utc
                and item.available_at_utc >= exit_at_utc
            ),
            None,
        )
        if due_mark is None:
            empty = _empty_trade(
                session_id=loaded.events[0].session_id,
                scenario=scenario.name,
                candidate=candidate,
                entry_status=execution.status,
                sentiment=sentiment,
                execution=execution,
                entry_reference=entry_reference,
                source_hashes=tuple((*reference_hashes, trigger.event_hash)),
            )
            return replace(
                empty,
                exit_reason=trigger_reason,
                exit_triggered_at_utc=trigger.available_at_utc,
                adverse_same_bar_ordering_applied=adverse_same_bar,
                reason_codes=tuple(
                    (
                        *empty.reason_codes,
                        *outcome_quality_reasons,
                        "EXIT_LATENCY_MARK_NOT_AVAILABLE",
                        REGULAR_SESSION_OUTCOME_UNAVAILABLE,
                    )
                ),
            )
        due_index = due_mark.index
        due_event = loaded.events[due_index]
        due_observations = [
            item
            for item in after_entry
            if item.index <= due_index
            and item.observed_at_utc > execution.executed_at_utc
        ]
    else:
        due_mark = due_observations[-1] if due_observations else trigger
    raw_exit = due_mark.mark
    if trigger_reason == "stop_loss":
        raw_exit = min(trigger_price, raw_exit)
    latest_spread = next(
        (
            item.spread_bps
            for item in reversed(due_observations)
            if item.spread_bps is not None
        ),
        entry_spread_bps,
    )
    reasons = [*sentiment[3], *outcome_quality_reasons]
    if latest_spread is None:
        latest_spread = Decimal("0")
        reasons.append("EXIT_SPREAD_UNAVAILABLE_ZERO_PROXY")
    else:
        reasons.append("EXIT_SPREAD_FROM_CAUSAL_QUOTE_PROXY")
    spread_cost = (
        raw_exit
        * latest_spread
        / Decimal("10000")
        * scenario.cross_spread_fraction
    )
    slippage_cost = raw_exit * scenario.slippage_bps / Decimal("10000")
    exit_fill = raw_exit - spread_cost - slippage_cost
    if exit_fill <= 0:
        raise ResearchError("exit cost model produced a nonpositive price")
    if entry_reference is None:
        gross_return = None
        gross_pnl = None
        reasons.append("ENTRY_REFERENCE_PRICE_UNAVAILABLE")
    else:
        gross_return = (raw_exit - entry_reference) / entry_reference
        gross_pnl = execution.filled_quantity * (raw_exit - entry_reference)
    net_return = (exit_fill - execution.average_fill_price) / execution.average_fill_price
    net_pnl = execution.filled_quantity * (
        exit_fill - execution.average_fill_price
    )
    hold_seconds = int(
        (due_event.available_at - execution.executed_at_utc).total_seconds()
    )
    if hold_seconds <= 0:
        raise ResearchCausalityError("exit does not follow replay entry")
    entry_notional = execution.filled_quantity * execution.average_fill_price
    exit_notional = execution.filled_quantity * exit_fill
    coverage, action, factor, _, _ = sentiment
    sentiment_pnl = net_pnl * factor
    hashes = tuple(
        dict.fromkeys(
            (
                *reference_hashes,
                trigger.event_hash,
                due_event.checksum,
                due_mark.event_hash,
            )
        )
    )
    return ResearchTrade(
        session_id=loaded.events[0].session_id,
        scenario=scenario.name,
        candidate_id=candidate.stable_id,
        symbol=candidate.symbol,
        candidate_available_at_utc=candidate.available_at_utc,
        entry_status=execution.status,
        entry_executed_at_utc=execution.executed_at_utc,
        entry_reference_price=entry_reference,
        entry_fill_price=execution.average_fill_price,
        filled_quantity=execution.filled_quantity,
        entry_notional=entry_notional,
        exit_reason=trigger_reason,
        exit_triggered_at_utc=trigger.available_at_utc,
        exited_at_utc=due_event.available_at,
        raw_exit_price=raw_exit,
        exit_fill_price=exit_fill,
        gross_return_proxy=gross_return,
        net_return_proxy=net_return,
        gross_pnl_proxy=gross_pnl,
        net_pnl_proxy=net_pnl,
        hold_seconds=hold_seconds,
        turnover_notional_proxy=entry_notional + exit_notional,
        notional_exposure_hours_proxy=(
            entry_notional * Decimal(hold_seconds) / Decimal("3600")
        ),
        adverse_same_bar_ordering_applied=adverse_same_bar,
        source_event_hashes=hashes,
        outcome_source="immutable_replay_market_data",
        paper_fill_used_as_label=False,
        sentiment_coverage=coverage,
        sentiment_action=action,
        sentiment_participation_factor=factor,
        sentiment_net_pnl_proxy=sentiment_pnl,
        sentiment_incremental_net_pnl_proxy=sentiment_pnl - net_pnl,
        reason_codes=tuple((*reasons, trigger_reason.upper())),
    )


def _ratio(numerator: Decimal, denominator: Decimal | int) -> Decimal | None:
    if denominator == 0:
        return None
    return numerator / Decimal(denominator)


def _aggregate_metrics(
    reports: Sequence[SessionScenarioReport] | Sequence[ResearchTrade],
    *,
    session_count: int,
    intent_count: int | None = None,
    risk_rejected_count: int | None = None,
    sentiment_input_count: int = 0,
    sentiment_unused_input_count: int = 0,
    sentiment_requested: bool,
) -> Metrics:
    if reports and isinstance(reports[0], SessionScenarioReport):
        sessions = reports  # type: ignore[assignment]
        trades = tuple(
            trade
            for session in sessions  # type: ignore[union-attr]
            for trade in session.trades
        )
        intent_count = sum(session.metrics.intent_count for session in sessions)  # type: ignore[union-attr]
        risk_rejected_count = sum(
            session.metrics.risk_rejected_count for session in sessions  # type: ignore[union-attr]
        )
    else:
        trades = tuple(reports)  # type: ignore[arg-type]
    intent_count = 0 if intent_count is None else intent_count
    risk_rejected_count = (
        0 if risk_rejected_count is None else risk_rejected_count
    )
    filled = tuple(
        trade for trade in trades if trade.entry_status in {"filled", "partially_filled"}
    )
    closed = tuple(trade for trade in filled if trade.net_pnl_proxy is not None)
    unclosed = tuple(trade for trade in filled if trade.net_pnl_proxy is None)
    rejected = sum(trade.entry_status == "rejected" for trade in trades)
    unfilled = sum(trade.entry_status == "unfilled" for trade in trades)
    pending = sum(trade.entry_status == "pending_entry" for trade in trades)
    partial = sum(trade.entry_status == "partially_filled" for trade in trades)
    wins = sum(
        trade.net_pnl_proxy is not None and trade.net_pnl_proxy > 0 for trade in closed
    )
    losses = sum(
        trade.net_pnl_proxy is not None and trade.net_pnl_proxy <= 0 for trade in closed
    )
    closed_gross = sum(
        (trade.gross_pnl_proxy or Decimal("0") for trade in closed), Decimal("0")
    )
    closed_net = sum(
        (trade.net_pnl_proxy or Decimal("0") for trade in closed), Decimal("0")
    )
    entry_capital = sum((trade.entry_notional for trade in closed), Decimal("0"))
    returns = tuple(
        trade.net_return_proxy
        for trade in closed
        if trade.net_return_proxy is not None
    )
    cumulative = Decimal("0")
    peak = Decimal("0")
    max_drawdown = Decimal("0")
    for trade in sorted(
        closed,
        key=lambda item: (
            item.exited_at_utc or item.candidate_available_at_utc,
            item.candidate_id,
        ),
    ):
        cumulative += trade.net_pnl_proxy or Decimal("0")
        peak = max(peak, cumulative)
        max_drawdown = max(max_drawdown, peak - cumulative)
    turnover = sum(
        (trade.turnover_notional_proxy for trade in trades), Decimal("0")
    )
    exposure_values = tuple(
        trade.notional_exposure_hours_proxy
        for trade in filled
        if trade.notional_exposure_hours_proxy is not None
    )
    action_counts = {action.value: 0 for action in MetaAction}
    covered = 0
    missing = 0
    for trade in trades:
        if trade.sentiment_coverage == "covered":
            covered += 1
        elif sentiment_requested:
            missing += 1
        if sentiment_requested:
            action_counts[trade.sentiment_action.value] += 1
    sentiment_net_values = tuple(
        trade.sentiment_net_pnl_proxy
        for trade in closed
        if trade.sentiment_net_pnl_proxy is not None
    )
    reasons: list[str] = []
    if not closed:
        reasons.extend(("NO_CLOSED_TRADES", "WIN_RATE_UNAVAILABLE"))
    if unclosed:
        reasons.append("PORTFOLIO_METRICS_INCOMPLETE_UNCLOSED_TRADES")
    if intent_count == 0:
        reasons.append("ENTRY_RATES_UNAVAILABLE_NO_INTENTS")
    if not sentiment_requested:
        reasons.append("SENTIMENT_COMPARISON_NOT_REQUESTED")
    portfolio_complete = bool(closed) and not unclosed
    sentiment_complete = portfolio_complete and sentiment_requested
    return Metrics(
        session_count=session_count,
        candidate_count=len(trades),
        intent_count=intent_count,
        risk_rejected_count=risk_rejected_count,
        filled_entry_count=len(filled),
        partial_fill_count=partial,
        rejected_entry_count=rejected,
        unfilled_entry_count=unfilled,
        pending_entry_count=pending,
        closed_trade_count=len(closed),
        unclosed_trade_count=len(unclosed),
        win_count=wins,
        loss_count=losses,
        win_rate=_ratio(Decimal(wins), len(closed)),
        average_trade_net_pnl_proxy=_ratio(closed_net, len(closed)),
        average_trade_net_return_proxy=(
            _ratio(sum(returns, Decimal("0")), len(returns)) if returns else None
        ),
        closed_trade_gross_pnl_proxy=closed_gross,
        closed_trade_net_pnl_proxy=closed_net,
        gross_pnl_proxy=closed_gross if portfolio_complete else None,
        net_pnl_proxy=closed_net if portfolio_complete else None,
        gross_return_proxy=(
            _ratio(closed_gross, entry_capital) if portfolio_complete else None
        ),
        net_return_proxy=(
            _ratio(closed_net, entry_capital) if portfolio_complete else None
        ),
        max_drawdown_pnl_proxy=max_drawdown if portfolio_complete else None,
        turnover_notional_proxy=turnover,
        notional_exposure_hours_proxy=(
            sum(exposure_values, Decimal("0"))
            if len(exposure_values) == len(filled)
            else None
        ),
        fill_rate=_ratio(Decimal(len(filled)), intent_count),
        reject_rate=_ratio(Decimal(rejected), intent_count),
        unfilled_rate=_ratio(Decimal(unfilled + pending), intent_count),
        sentiment_input_count=sentiment_input_count,
        sentiment_covered_candidate_count=covered,
        sentiment_missing_candidate_count=missing,
        sentiment_unused_input_count=sentiment_unused_input_count,
        sentiment_action_counts=action_counts,
        sentiment_net_pnl_proxy=(
            sum(sentiment_net_values, Decimal("0"))
            if sentiment_complete and len(sentiment_net_values) == len(closed)
            else None
        ),
        sentiment_incremental_net_pnl_proxy=(
            sum(sentiment_net_values, Decimal("0")) - closed_net
            if sentiment_complete and len(sentiment_net_values) == len(closed)
            else None
        ),
        unavailable_reason_codes=tuple(dict.fromkeys(reasons)),
    )


def _fixture_evidence(loaded: LoadedReplay) -> FixtureEvidence:
    if not loaded.events:
        raise ResearchError("research fixture has no events")
    symbols = {event.symbol for event in loaded.events if event.symbol is not None}
    if len(symbols) != 1:
        raise ResearchError("research fixture must have one active symbol")
    return FixtureEvidence(
        fixture_sha256=loaded.fixture_sha256,
        session_id=loaded.events[0].session_id,
        run_id=loaded.context.run_id,
        first_available_at_utc=loaded.events[0].available_at,
        last_available_at_utc=loaded.events[-1].available_at,
        event_count=len(loaded.events),
        symbol=next(iter(symbols)),
    )


def _index_sentiment(
    decisions: Sequence[ResearchSentimentDecision] | None,
) -> tuple[bool, Mapping[tuple[str, str], ResearchSentimentDecision]]:
    if decisions is None:
        return False, {}
    indexed: dict[tuple[str, str], ResearchSentimentDecision] = {}
    ids: set[str] = set()
    for decision in decisions:
        key = (decision.session_id, decision.symbol)
        if decision.decision_id in ids or key in indexed:
            raise ResearchCausalityError("sentiment decisions are duplicated or ambiguous")
        ids.add(decision.decision_id)
        indexed[key] = decision
    return True, indexed


class OfflineResearchEngine:
    """Run a pre-registered price-only trial across immutable sessions."""

    def __init__(
        self,
        *,
        evidence_policy: ResearchEvidencePolicy | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.evidence_policy = evidence_policy or ResearchEvidencePolicy()
        self._now = now or _now_utc

    def _failed_report(
        self,
        *,
        plan: ResearchPlan,
        trial: TrialSpec,
        exc: Exception,
        sentiment_requested: bool,
        sentiment_input_count: int,
    ) -> ResearchReport:
        failure_type = type(exc).__name__
        return ResearchReport(
            trial_id=trial.trial_id,
            cycle_id=plan.cycle_id,
            created_at_utc=require_utc(self._now(), "created_at_utc"),
            status="failed",
            fixtures=(),
            scenarios=(),
            baseline_scenarios=(),
            strategy_parity=(),
            baseline_strategy_parity=(),
            sentiment_comparison_requested=sentiment_requested,
            sentiment_input_count=sentiment_input_count,
            evidence=EvidenceAssessment(
                observed_sessions=0,
                required_sessions=self.evidence_policy.minimum_sessions,
                required_closed_trades_per_scenario=(
                    self.evidence_policy.minimum_closed_trades_per_scenario
                ),
                chronological_sessions=False,
                sufficient_evidence=False,
                offline_edge_candidate=False,
                edge_claim="NO_EDGE_CLAIM",
                reason_codes=("TRIAL_FAILED",),
            ),
            failure_type=failure_type,
            reason_codes=("RESEARCH_EVALUATION_FAILED",),
        )

    def run(
        self,
        *,
        fixture_paths: Sequence[Path],
        plan: ResearchPlan,
        trial: TrialSpec,
        registry: AppendOnlyTrialRegistry,
        sentiment_decisions: Sequence[ResearchSentimentDecision] | None = None,
        output_path: Path | None = None,
        raise_on_failure: bool = False,
    ) -> ResearchReport:
        """Register, evaluate, persist, and account for one bounded trial.

        Registration happens before any fixture is opened or metric is derived.
        Any later failure is appended as an immutable failed result.
        """

        paths = tuple(Path(path) for path in fixture_paths)
        if not paths:
            raise ValueError("at least one replay fixture is required")
        required_scenarios = tuple(SCENARIOS)
        if tuple(plan.cost_scenarios) != required_scenarios:
            raise ValueError(
                "research plan must pre-register optimistic, base, stressed, and severe"
            )
        requested, sentiment_index = _index_sentiment(sentiment_decisions)
        registry.register_before_metrics(plan, trial)
        try:
            loaded_sessions = tuple(load_replay_fixture(path) for path in paths)
            evidence = tuple(_fixture_evidence(item) for item in loaded_sessions)
            if len({item.fixture_sha256 for item in evidence}) != len(evidence):
                raise ResearchCausalityError("duplicate immutable fixtures are forbidden")
            opportunity_keys = tuple(
                (item.session_id, item.symbol) for item in evidence
            )
            chronological = tuple(
                (item.first_available_at_utc, item.symbol) for item in evidence
            )
            if (
                chronological != tuple(sorted(chronological))
                or len(set(opportunity_keys)) != len(opportunity_keys)
            ):
                raise ResearchCausalityError(
                    "fixtures must be unique chronological symbol/session opportunities in input order"
                )
            unique_session_count = len({item.session_id for item in evidence})
            for item in evidence:
                if not (
                    plan.test_window[0]
                    <= item.first_available_at_utc
                    <= item.last_available_at_utc
                    < plan.test_window[1]
                ):
                    raise ResearchCausalityError(
                        "research fixture falls outside the sealed test window"
                    )

            scenario_reports: list[ScenarioReport] = []
            baseline_scenario_reports: list[ScenarioReport] = []
            context_parity_by_fixture: dict[str, StrategyArmIdentity] = {}
            baseline_parity_by_fixture: dict[str, StrategyArmIdentity] = {}
            used_sentiment_ids: set[str] = set()
            for scenario_name, scenario in SCENARIOS.items():
                session_reports: list[SessionScenarioReport] = []
                baseline_session_reports: list[SessionScenarioReport] = []
                for loaded, fixture in zip(loaded_sessions, evidence):
                    context_arm = evaluate_context_arm(loaded, scenario)
                    baseline_arm = evaluate_price_only_arm(loaded, scenario)
                    if (
                        context_arm.identity.journal_sha256
                        != baseline_arm.identity.journal_sha256
                        or context_arm.identity.source_config_sha256
                        != baseline_arm.identity.source_config_sha256
                    ):
                        raise ResearchCausalityError(
                            "context and price-only arms did not use one immutable journal"
                        )
                    prior_context = context_parity_by_fixture.get(fixture.fixture_sha256)
                    prior_baseline = baseline_parity_by_fixture.get(fixture.fixture_sha256)
                    if prior_context is None or prior_baseline is None:
                        context_parity_by_fixture[fixture.fixture_sha256] = (
                            context_arm.identity
                        )
                        baseline_parity_by_fixture[fixture.fixture_sha256] = (
                            baseline_arm.identity
                        )
                    else:
                        require_arm_identity_parity(prior_context, context_arm.identity)
                        require_arm_identity_parity(prior_baseline, baseline_arm.identity)

                    replay = context_arm.result
                    execution_map = _execution_by_candidate(replay.executions)
                    intent_candidates = {intent.candidate_id for intent in replay.intents}
                    trades: list[ResearchTrade] = []
                    for candidate in replay.candidates:
                        sentiment = _sentiment_for_candidate(
                            candidate,
                            fixture.session_id,
                            sentiment_index,
                            requested=requested,
                        )
                        if sentiment[4] is not None:
                            used_sentiment_ids.add(sentiment[4])
                        trades.append(
                            _evaluate_trade_lifecycle(
                                loaded=loaded,
                                scenario=scenario,
                                candidate=candidate,
                                execution=execution_map.get(candidate.stable_id),
                                has_intent=candidate.stable_id in intent_candidates,
                                sentiment=sentiment,
                            )
                        )
                    metrics = _aggregate_metrics(
                        trades,
                        session_count=1,
                        intent_count=len(replay.intents),
                        risk_rejected_count=sum(
                            not decision.approved for decision in replay.risk_decisions
                        ),
                        sentiment_input_count=len(sentiment_index),
                        sentiment_unused_input_count=0,
                        sentiment_requested=requested,
                    )
                    session_reports.append(
                        SessionScenarioReport(
                            evaluation_arm_id=context_arm.identity.evaluation_arm_id,
                            strategy_id=context_arm.identity.strategy_id,
                            strategy_version=context_arm.identity.strategy_version,
                            strategy_config_sha256=(
                                context_arm.identity.strategy_config_sha256
                            ),
                            source_config_sha256=(
                                context_arm.identity.source_config_sha256
                            ),
                            journal_sha256=context_arm.identity.journal_sha256,
                            opportunity_ids=context_arm.identity.opportunity_ids,
                            opportunity_sha256s=(
                                context_arm.identity.opportunity_sha256s
                            ),
                            opportunity_set_sha256=(
                                context_arm.identity.opportunity_set_sha256
                            ),
                            session_id=fixture.session_id,
                            fixture_sha256=fixture.fixture_sha256,
                            scenario=scenario_name,
                            metrics=metrics,
                            trades=tuple(trades),
                        )
                    )

                    baseline_replay = baseline_arm.result
                    baseline_execution_map = _execution_by_candidate(
                        baseline_replay.executions
                    )
                    baseline_intent_candidates = {
                        intent.candidate_id for intent in baseline_replay.intents
                    }
                    baseline_trades = tuple(
                        _evaluate_trade_lifecycle(
                            loaded=loaded,
                            scenario=scenario,
                            candidate=candidate,
                            execution=baseline_execution_map.get(candidate.stable_id),
                            has_intent=(
                                candidate.stable_id in baseline_intent_candidates
                            ),
                            sentiment=(
                                "not_requested",
                                MetaAction.ABSTAIN,
                                Decimal("1"),
                                (),
                                None,
                            ),
                        )
                        for candidate in baseline_replay.candidates
                    )
                    baseline_metrics = _aggregate_metrics(
                        baseline_trades,
                        session_count=1,
                        intent_count=len(baseline_replay.intents),
                        risk_rejected_count=sum(
                            not decision.approved
                            for decision in baseline_replay.risk_decisions
                        ),
                        sentiment_requested=False,
                    )
                    baseline_session_reports.append(
                        SessionScenarioReport(
                            evaluation_arm_id=baseline_arm.identity.evaluation_arm_id,
                            strategy_id=baseline_arm.identity.strategy_id,
                            strategy_version=baseline_arm.identity.strategy_version,
                            strategy_config_sha256=(
                                baseline_arm.identity.strategy_config_sha256
                            ),
                            source_config_sha256=(
                                baseline_arm.identity.source_config_sha256
                            ),
                            journal_sha256=baseline_arm.identity.journal_sha256,
                            opportunity_ids=baseline_arm.identity.opportunity_ids,
                            opportunity_sha256s=(
                                baseline_arm.identity.opportunity_sha256s
                            ),
                            opportunity_set_sha256=(
                                baseline_arm.identity.opportunity_set_sha256
                            ),
                            session_id=fixture.session_id,
                            fixture_sha256=fixture.fixture_sha256,
                            scenario=scenario_name,
                            metrics=baseline_metrics,
                            trades=baseline_trades,
                        )
                    )
                unused = len(sentiment_index) - len(used_sentiment_ids)
                aggregate = _aggregate_metrics(
                    session_reports,
                    session_count=unique_session_count,
                    sentiment_input_count=len(sentiment_index),
                    sentiment_unused_input_count=max(0, unused),
                    sentiment_requested=requested,
                )
                scenario_reports.append(
                    ScenarioReport(
                        CONTEXT_EVALUATION_ARM_ID,
                        scenario_name,
                        aggregate,
                        tuple(session_reports),
                    )
                )
                baseline_aggregate = _aggregate_metrics(
                    baseline_session_reports,
                    session_count=unique_session_count,
                    sentiment_requested=False,
                )
                baseline_scenario_reports.append(
                    ScenarioReport(
                        PRICE_ONLY_EVALUATION_ARM_ID,
                        scenario_name,
                        baseline_aggregate,
                        tuple(baseline_session_reports),
                    )
                )

            scenario_by_name = {item.scenario: item for item in scenario_reports}
            evidence_reasons: list[str] = []
            if unique_session_count < self.evidence_policy.minimum_sessions:
                evidence_reasons.append("MINIMUM_SESSION_EVIDENCE_NOT_MET")
            for name in self.evidence_policy.positive_net_scenarios:
                metrics = scenario_by_name[name].aggregate
                if (
                    metrics.closed_trade_count
                    < self.evidence_policy.minimum_closed_trades_per_scenario
                ):
                    evidence_reasons.append(
                        "MINIMUM_CLOSED_TRADE_EVIDENCE_NOT_MET_" + name.upper()
                    )
            sufficient = not evidence_reasons
            positive = sufficient and all(
                scenario_by_name[name].aggregate.net_pnl_proxy is not None
                and scenario_by_name[name].aggregate.net_pnl_proxy > 0
                for name in self.evidence_policy.positive_net_scenarios
            )
            if sufficient and not positive:
                evidence_reasons.append("NET_EDGE_NOT_POSITIVE_ACROSS_REQUIRED_SCENARIOS")
            assessment = EvidenceAssessment(
                observed_sessions=unique_session_count,
                required_sessions=self.evidence_policy.minimum_sessions,
                required_closed_trades_per_scenario=(
                    self.evidence_policy.minimum_closed_trades_per_scenario
                ),
                chronological_sessions=True,
                sufficient_evidence=sufficient,
                offline_edge_candidate=positive,
                edge_claim=(
                    "OFFLINE_EDGE_CANDIDATE_REQUIRES_INDEPENDENT_REVIEW"
                    if positive
                    else "NO_EDGE_CLAIM"
                ),
                reason_codes=tuple(dict.fromkeys(evidence_reasons)),
            )
            report = ResearchReport(
                trial_id=trial.trial_id,
                cycle_id=plan.cycle_id,
                created_at_utc=require_utc(self._now(), "created_at_utc"),
                status="completed",
                fixtures=evidence,
                scenarios=tuple(scenario_reports),
                baseline_scenarios=tuple(baseline_scenario_reports),
                strategy_parity=tuple(
                    context_parity_by_fixture[item.fixture_sha256]
                    for item in evidence
                ),
                baseline_strategy_parity=tuple(
                    baseline_parity_by_fixture[item.fixture_sha256]
                    for item in evidence
                ),
                sentiment_comparison_requested=requested,
                sentiment_input_count=len(sentiment_index),
                evidence=assessment,
                reason_codes=(
                    "EXACT_CONTEXT_GATED_V1_ARM_EVALUATED",
                    "PRICE_ONLY_BASELINE_EVALUATED_SEPARATELY",
                    "ALL_COST_SCENARIOS_EVALUATED",
                    "STRATEGY_CONFIG_JOURNAL_OPPORTUNITY_PARITY_VERIFIED",
                ),
            )
            if output_path is not None:
                write_research_report(report, output_path)
            registry.record_result(
                trial.trial_id,
                status=TrialStatus.COMPLETED,
                metrics={
                    "report_sha256": report.report_sha256,
                    "session_count": unique_session_count,
                    "symbol_session_opportunity_count": len(evidence),
                    "edge_claim": report.evidence.edge_claim,
                    "base_net_pnl_proxy": (
                        scenario_by_name["base"].aggregate.net_pnl_proxy
                    ),
                    "price_only_base_net_pnl_proxy": next(
                        item.aggregate.net_pnl_proxy
                        for item in baseline_scenario_reports
                        if item.scenario == "base"
                    ),
                    "context_evaluation_arm_id": CONTEXT_EVALUATION_ARM_ID,
                    "price_only_evaluation_arm_id": PRICE_ONLY_EVALUATION_ARM_ID,
                    "paper_fills_used_as_alpha_labels": False,
                },
                reason_codes=report.reason_codes,
            )
            return report
        except Exception as exc:
            report = self._failed_report(
                plan=plan,
                trial=trial,
                exc=exc,
                sentiment_requested=requested,
                sentiment_input_count=len(sentiment_index),
            )
            if output_path is not None:
                write_research_report(report, output_path)
            registry.record_result(
                trial.trial_id,
                status=TrialStatus.FAILED,
                metrics={
                    "report_sha256": report.report_sha256,
                    "failure_type": report.failure_type or "ResearchError",
                    "paper_fills_used_as_alpha_labels": False,
                },
                reason_codes=report.reason_codes,
            )
            if raise_on_failure:
                raise
            return report


def write_research_report(report: ResearchReport, path: Path) -> Path:
    """Atomically write a strict JSON report with its content hash."""

    destination = Path(path).resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and destination.is_symlink():
        raise ResearchArtifactError("report destination cannot be a symlink")
    payload = report.to_dict()
    encoded = (
        json.dumps(
            payload,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    temporary = destination.with_name(
        f".{destination.name}.{os.getpid()}.tmp"
    )
    try:
        descriptor = os.open(
            temporary,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            0o600,
        )
        try:
            os.write(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        os.replace(temporary, destination)
    finally:
        if temporary.exists():
            temporary.unlink()
    return destination


def load_research_report(path: Path) -> Mapping[str, Any]:
    """Load and verify a previously written content-addressed report."""

    source = Path(path).resolve()
    if source.is_symlink() or not source.is_file():
        raise ResearchArtifactError("research report must be a direct regular file")
    try:
        document = json.loads(
            source.read_text(encoding="utf-8"),
            object_pairs_hook=lambda pairs: _unique_report_object(pairs),
            parse_constant=lambda value: (_ for _ in ()).throw(
                ResearchArtifactError(f"non-finite JSON constant {value!r}")
            ),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ResearchArtifactError("research report is not strict UTF-8 JSON") from exc
    if not isinstance(document, dict):
        raise ResearchArtifactError("research report root must be an object")
    report_hash = document.pop("report_sha256", None)
    if not isinstance(report_hash, str) or not _SHA256_RE.fullmatch(report_hash):
        raise ResearchArtifactError("research report hash is missing or malformed")
    if _content_hash(document) != report_hash:
        raise ResearchArtifactError("research report content hash does not match")
    return {**document, "report_sha256": report_hash}


def _unique_report_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ResearchArtifactError(f"duplicate report key {key!r}")
        result[key] = value
    return result


__all__ = [
    "EvidenceAssessment",
    "FixtureEvidence",
    "IMPUTED_BAR_ORIGIN",
    "IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",
    "IMPUTED_ENTRY_MARK_FORBIDDEN",
    "IMPUTED_OUTCOME_MARK_FORBIDDEN",
    "Metrics",
    "OBSERVED_BAR_ORIGIN",
    "OfflineResearchEngine",
    "ResearchArtifactError",
    "ResearchCausalityError",
    "ResearchEvidencePolicy",
    "ResearchError",
    "ResearchReport",
    "ResearchSentimentDecision",
    "ResearchTrade",
    "REGULAR_SESSION_OUTCOME_UNAVAILABLE",
    "ScenarioReport",
    "SessionScenarioReport",
    "is_imputed_bar_event",
    "load_research_report",
    "write_research_report",
]
