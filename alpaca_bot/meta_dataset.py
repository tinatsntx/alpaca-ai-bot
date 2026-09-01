"""Build canonical meta-label training rows from immutable replay sessions.

The dataset builder deliberately reuses the exact frozen context-gated V1
strategy, fixed-risk replay path, and the predeclared ``base`` execution-cost
scenario.  It never reads broker fills.  Each row has one fixed, numeric,
point-in-time feature schema bound to the candidate's immutable anchor:

``breakout_distance_bps``
    Closed signal-bar close above the opening-range high, in basis points.
``minutes_from_open``
    Candidate decision time minus the official session open.
``opening_range_width_bps``
    Opening-range high-low width divided by its midpoint, in basis points.
``relative_volume``
    Latest immutable relative-volume feature available by decision time.
``spread_bps``
    Decision quote bid/ask spread divided by midpoint, in basis points.

Regime remains categorical row metadata.  Outcome labels are finalized only
after the candidate's deterministic exit horizon has passed and a market-data
event at or after that horizon is present.  Earlier stop/target observations do
not make a label mature early.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
import gc
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from typing import Mapping, Sequence

from .data import EventEnvelope, MarketBar, canonical_sha256
from .domain import TradeCandidate, canonical_json, require_utc
from .fixture_io import MAX_FIXTURE_BYTES, LoadedReplay, load_replay_fixture
from .learning import MetaAction
from .meta_trainer import MetaObservation
from .replay import BASE, ReplayExecution
from .research import (
    IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,
    IMPUTED_ENTRY_MARK_FORBIDDEN,
    IMPUTED_OUTCOME_MARK_FORBIDDEN,
    REGULAR_SESSION_OUTCOME_UNAVAILABLE,
    ResearchTrade,
    _evaluate_trade_lifecycle,
    is_imputed_bar_event,
)
from .render_research_capacity import (
    CGROUP_MEMORY_LIMIT_PATHS,
    MIB,
    memory_limit_bytes,
    memory_sufficient,
)
from .strategy import Regime
from .strategy_evaluation import (
    StrategyArmIdentity,
    StrategyParityError,
    candidate_opportunity_sha256,
    evaluate_context_arm,
)


SCHEMA_VERSION = "meta-dataset-v2"
NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING = (
    "NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING"
)
NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING = (
    "NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING"
)
RESOURCE_BOUNDED_FIXTURE_DEFERRED = "RESOURCE_BOUNDED_FIXTURE_DEFERRED"
_SAFE_ALL_REJECTED_NO_CANDIDATE_REASONS = frozenset(
    {
        (IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,),
    }
)
_RENDER_CGROUP_MEMORY_LIMIT_PATHS = CGROUP_MEMORY_LIMIT_PATHS
_RENDER_CGROUP_MEMORY_CURRENT_PATH = Path("/sys/fs/cgroup/memory.current")
FEATURE_SCHEMA: tuple[str, ...] = (
    "breakout_distance_bps",
    "minutes_from_open",
    "opening_range_width_bps",
    "relative_volume",
    "spread_bps",
)
_BPS = Decimal("10000")
_MICROSECONDS_PER_SECOND = Decimal("1000000")
_SECONDS_PER_MINUTE = Decimal("60")
_BINARY_FLAG = getattr(os, "O_BINARY", 0)
_RESOURCE_DEFERRED_EXIT_CODE = 75


class MetaDatasetError(RuntimeError):
    """Base error for rejected meta-label datasets."""


class MetaDatasetCausalityError(MetaDatasetError):
    """Raised when fixture order, feature timing, or lineage is not causal."""


class OutcomeImmatureError(MetaDatasetCausalityError):
    """Raised when an outcome is not final at the requested as-of time."""


class ImmutableDatasetConflict(MetaDatasetError):
    """Raised when an existing output path contains different bytes."""


@dataclass(frozen=True, slots=True)
class MetaDatasetFixtureRejection:
    """Immutable accounting for one fixture forbidden from producing a label."""

    fixture_sha256: str
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class MetaDatasetResult:
    observations: tuple[MetaObservation, ...]
    output_path: Path
    dataset_sha256: str
    fixture_sha256s: tuple[str, ...]
    no_candidate_fixture_sha256s: tuple[str, ...] = ()
    rejected_fixtures: tuple[MetaDatasetFixtureRejection, ...] = ()
    feature_schema: tuple[str, ...] = FEATURE_SCHEMA
    schema_version: str = SCHEMA_VERSION


@dataclass(frozen=True, slots=True)
class _CausalBar:
    event: EventEnvelope
    start_at: datetime
    end_at: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

    def market_bar(self) -> MarketBar:
        return MarketBar(
            event_id=self.event.event_id,
            symbol=self.event.symbol or "",
            start_at=self.start_at,
            end_at=self.end_at,
            available_at=self.event.available_at,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            feed=self.event.feed,
            sequence=self.event.sequence,
        )


@dataclass(frozen=True, slots=True)
class _FeatureSnapshot:
    features: tuple[tuple[str, Decimal], ...]
    regime: str
    available_at_utc: datetime
    source_sha256s: tuple[str, ...]
    anchor_event_id: str
    anchor_event_sha256: str
    strategy_config_sha256: str
    opportunity_sha256: str


class _NonLabelableFixtureError(MetaDatasetCausalityError):
    """Internal signal for fixed evidence-quality rejections."""

    def __init__(
        self,
        reason_codes: tuple[str, ...],
        message: str | None = None,
    ) -> None:
        if not reason_codes:
            raise ValueError("a non-labelable fixture requires a reason code")
        self.reason_codes = reason_codes
        super().__init__(message or reason_codes[0])


class _NonLabelableOutcomeError(
    _NonLabelableFixtureError,
    OutcomeImmatureError,
):
    """Completed-session structural rejection retaining legacy error typing."""


class _ResourceBoundFixtureError(_NonLabelableFixtureError):
    """Evidence exceeded the worker's fixed memory budget."""


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, (bool, float)):
        raise MetaDatasetCausalityError(f"{name} must use exact decimal data")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise MetaDatasetCausalityError(f"{name} must be decimal") from exc
    if not result.is_finite() or (positive and result <= 0):
        qualifier = "finite and positive" if positive else "finite"
        raise MetaDatasetCausalityError(f"{name} must be {qualifier}")
    return result


def _timestamp(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        try:
            return require_utc(value, name)
        except (TypeError, ValueError) as exc:
            raise MetaDatasetCausalityError(str(exc)) from exc
    if not isinstance(value, str):
        raise MetaDatasetCausalityError(f"{name} must be an ISO-8601 timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except (TypeError, ValueError) as exc:
        raise MetaDatasetCausalityError(f"{name} must be an ISO-8601 UTC timestamp") from exc


def _minutes(value: timedelta) -> Decimal:
    seconds = Decimal(value.days * 86400 + value.seconds)
    seconds += Decimal(value.microseconds) / _MICROSECONDS_PER_SECOND
    return seconds / _SECONDS_PER_MINUTE


def _event_by_id(loaded: LoadedReplay) -> Mapping[str, EventEnvelope]:
    result: dict[str, EventEnvelope] = {}
    for event in loaded.events:
        if event.event_id in result:
            raise MetaDatasetCausalityError("fixture contains duplicate event identifiers")
        result[event.event_id] = event
    return result


def _causal_bars(
    loaded: LoadedReplay, candidate: TradeCandidate
) -> tuple[_CausalBar, ...]:
    bars: list[_CausalBar] = []
    for event in loaded.events:
        if (
            event.event_type != "bar"
            or event.symbol != candidate.symbol
            or event.available_at > candidate.available_at_utc
        ):
            continue
        start_at = _timestamp(event.payload.get("start_at"), "bar.start_at")
        end_at = _timestamp(event.payload.get("end_at"), "bar.end_at")
        if not start_at < end_at <= candidate.available_at_utc:
            raise MetaDatasetCausalityError("candidate features include an unclosed bar")
        bars.append(
            _CausalBar(
                event=event,
                start_at=start_at,
                end_at=end_at,
                open=_decimal(event.payload.get("open"), "bar.open", positive=True),
                high=_decimal(event.payload.get("high"), "bar.high", positive=True),
                low=_decimal(event.payload.get("low"), "bar.low", positive=True),
                close=_decimal(event.payload.get("close"), "bar.close", positive=True),
                volume=_decimal(event.payload.get("volume"), "bar.volume"),
            )
        )
    return tuple(bars)


def _latest_causal_event(
    loaded: LoadedReplay,
    candidate: TradeCandidate,
    event_type: str,
    *,
    source_ids_only: bool = False,
) -> EventEnvelope:
    eligible = [
        event
        for event in loaded.events
        if event.event_type == event_type
        and event.symbol == candidate.symbol
        and event.available_at <= candidate.available_at_utc
        and (not source_ids_only or event.event_id in candidate.source_event_ids)
    ]
    if not eligible:
        raise MetaDatasetCausalityError(
            f"candidate lacks a causal {event_type} feature event"
        )
    return eligible[-1]


def _feature_snapshot(
    loaded: LoadedReplay,
    candidate: TradeCandidate,
    arm_identity: StrategyArmIdentity,
) -> _FeatureSnapshot:
    session = loaded.engine.strategy.calendar.require_open(candidate.available_at_utc)
    opening_end = session.open_utc + loaded.engine.strategy.config.opening_range
    bars = _causal_bars(loaded, candidate)
    opening = tuple(
        bar
        for bar in bars
        if bar.start_at >= session.open_utc and bar.end_at <= opening_end
    )
    if (
        not opening
        or opening[0].start_at != session.open_utc
        or opening[-1].end_at != opening_end
        or any(left.end_at != right.start_at for left, right in zip(opening, opening[1:]))
    ):
        raise MetaDatasetCausalityError("opening range is incomplete or gapped")
    selection = loaded.engine.strategy.select_qualifying_signal(
        symbol=candidate.symbol,
        bars=tuple(bar.market_bar() for bar in bars),
        as_of_utc=candidate.available_at_utc,
    )
    signal = selection.signal
    if signal is None:
        raise MetaDatasetCausalityError("candidate lacks its qualifying anchor")
    if (
        signal.event_id not in candidate.source_event_ids
        or signal.end_at != candidate.observed_at_utc
    ):
        raise MetaDatasetCausalityError(
            "candidate does not bind the exact first qualifying anchor"
        )
    frozen_features = {feature.name: feature for feature in selection.frozen_features}
    if set(frozen_features) != {"relative_volume", "regime"}:
        raise MetaDatasetCausalityError("candidate lacks exact frozen context features")
    relative_volume = frozen_features["relative_volume"]
    regime_feature = frozen_features["regime"]
    if not isinstance(relative_volume.value, Decimal):
        raise MetaDatasetCausalityError("relative volume is not an exact decimal")
    try:
        regime = Regime(regime_feature.value).value
    except ValueError as exc:
        raise MetaDatasetCausalityError("regime is not recognized") from exc
    frozen_source_ids = tuple(
        dict.fromkeys(
            source_id
            for feature in selection.frozen_features
            for source_id in feature.source_event_ids
        )
    )
    if any(source_id not in candidate.source_event_ids for source_id in frozen_source_ids):
        raise MetaDatasetCausalityError(
            "frozen feature lineage differs from the candidate"
        )
    opening_high = max(bar.high for bar in opening)
    opening_low = min(bar.low for bar in opening)
    opening_midpoint = (opening_high + opening_low) / Decimal("2")
    if opening_low > opening_high or opening_midpoint <= 0:
        raise MetaDatasetCausalityError("opening range prices are invalid")

    quote = _latest_causal_event(
        loaded, candidate, "quote", source_ids_only=True
    )
    quote_observed_at = _timestamp(
        quote.payload.get("event_at", quote.exchange_timestamp), "quote.event_at"
    )
    if quote_observed_at > candidate.available_at_utc:
        raise MetaDatasetCausalityError("decision quote was not observed by decision time")
    bid = _decimal(quote.payload.get("bid"), "quote.bid", positive=True)
    ask = _decimal(quote.payload.get("ask"), "quote.ask", positive=True)
    if ask < bid:
        raise MetaDatasetCausalityError("decision quote is crossed")
    quote_midpoint = (bid + ask) / Decimal("2")

    features = (
        (
            "breakout_distance_bps",
            (signal.close - opening_high) / opening_high * _BPS,
        ),
        ("minutes_from_open", _minutes(candidate.available_at_utc - session.open_utc)),
        (
            "opening_range_width_bps",
            (opening_high - opening_low) / opening_midpoint * _BPS,
        ),
        ("relative_volume", relative_volume.value),
        ("spread_bps", (ask - bid) / quote_midpoint * _BPS),
    )
    feature_events = tuple(
        dict.fromkeys(
            (
                *(bar.event.event_id for bar in opening),
                signal.event_id,
                quote.event_id,
                *frozen_source_ids,
            )
        )
    )
    event_index = _event_by_id(loaded)
    if any(event_id not in event_index for event_id in feature_events):
        raise MetaDatasetCausalityError("feature lineage references an absent event")
    features_available_at = max(event_index[event_id].available_at for event_id in feature_events)
    if features_available_at > candidate.available_at_utc:
        raise MetaDatasetCausalityError("feature snapshot includes future information")
    feature_hashes = tuple(event_index[event_id].checksum for event_id in feature_events)
    strategy_config_sha256 = canonical_sha256(loaded.engine.strategy.config)
    if strategy_config_sha256 != arm_identity.strategy_config_sha256:
        raise MetaDatasetCausalityError("meta strategy config differs from research parity")
    opportunity_sha256 = candidate_opportunity_sha256(candidate)
    try:
        opportunity_index = arm_identity.opportunity_ids.index(candidate.stable_id)
    except ValueError as exc:
        raise MetaDatasetCausalityError(
            "meta candidate is absent from research opportunity identity"
        ) from exc
    if arm_identity.opportunity_sha256s[opportunity_index] != opportunity_sha256:
        raise MetaDatasetCausalityError("meta opportunity content hash differs")
    anchor_event = event_index[signal.event_id]
    return _FeatureSnapshot(
        features=features,
        regime=regime,
        available_at_utc=features_available_at,
        source_sha256s=feature_hashes,
        anchor_event_id=signal.event_id,
        anchor_event_sha256=anchor_event.checksum,
        strategy_config_sha256=strategy_config_sha256,
        opportunity_sha256=opportunity_sha256,
    )


def _context_base_replay(loaded: LoadedReplay):
    try:
        return evaluate_context_arm(loaded, BASE)
    except StrategyParityError as exc:
        raise MetaDatasetCausalityError(str(exc)) from exc


def _base_trade(
    loaded: LoadedReplay,
    candidate: TradeCandidate,
    executions: Mapping[str, ReplayExecution],
    intent_candidates: frozenset[str],
) -> ResearchTrade:
    trade = _evaluate_trade_lifecycle(
        loaded=loaded,
        scenario=BASE,
        candidate=candidate,
        execution=executions.get(candidate.stable_id),
        has_intent=candidate.stable_id in intent_candidates,
        sentiment=("not_requested", MetaAction.ABSTAIN, Decimal("1"), (), None),
    )
    if trade.paper_fill_used_as_label:
        raise MetaDatasetCausalityError("paper fills cannot produce meta labels")
    if trade.outcome_source != "immutable_replay_market_data":
        raise MetaDatasetCausalityError("meta outcome is not immutable market data")
    return trade


def _observation(loaded: LoadedReplay, as_of: datetime) -> MetaObservation | None:
    if not loaded.events:
        raise MetaDatasetCausalityError("replay fixture contains no events")
    if loaded.events[-1].available_at > as_of:
        raise OutcomeImmatureError("fixture contains market data unavailable at as_of")
    arm = _context_base_replay(loaded)
    replay = arm.result
    if not replay.candidates:
        return None
    if len(replay.candidates) != 1:
        raise MetaDatasetCausalityError(
            "each session may emit at most one context-gated candidate"
        )
    candidate = replay.candidates[0]
    if candidate.exit_at_utc is None:
        raise MetaDatasetCausalityError(
            "context-gated candidate lacks a fixed exit horizon"
        )
    if candidate.exit_at_utc > as_of:
        raise OutcomeImmatureError("candidate outcome horizon has not matured at as_of")

    try:
        session_date = date.fromisoformat(loaded.events[0].session_id)
    except (IndexError, ValueError) as exc:
        raise MetaDatasetCausalityError(
            "fixture session identity is not an official calendar date"
        ) from exc
    session = loaded.engine.strategy.calendar.require_session(session_date)

    executions: dict[str, ReplayExecution] = {}
    for execution in replay.executions:
        if execution.candidate_id in executions:
            raise MetaDatasetCausalityError(
                "candidate has duplicate base execution outcomes"
            )
        executions[execution.candidate_id] = execution
    trade = _base_trade(
        loaded,
        candidate,
        executions,
        frozenset(intent.candidate_id for intent in replay.intents),
    )
    non_labelable_reasons = tuple(
        reason
        for reason in (
            IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,
            IMPUTED_ENTRY_MARK_FORBIDDEN,
            IMPUTED_OUTCOME_MARK_FORBIDDEN,
        )
        if reason in trade.reason_codes
    )
    if non_labelable_reasons:
        raise _NonLabelableFixtureError(non_labelable_reasons)
    if (
        trade.net_return_proxy is None
        or trade.exited_at_utc is None
        or trade.exit_reason is None
    ):
        if REGULAR_SESSION_OUTCOME_UNAVAILABLE in trade.reason_codes:
            if as_of < session.close_utc:
                raise OutcomeImmatureError(
                    "candidate has no mature regular-session outcome evidence at as_of"
                )
            raise _NonLabelableOutcomeError(
                (NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING,),
                "candidate has no regular-session outcome evidence",
            )
        if "LABEL_HORIZON_NOT_MATURE" in trade.reason_codes:
            raise OutcomeImmatureError("candidate label horizon is not mature")
        raise MetaDatasetCausalityError(
            "base execution did not produce a closed market-data outcome"
        )

    maturity_events = []
    for event in loaded.events:
        if (
            event.event_type not in {"bar", "quote"}
            or event.available_at < candidate.exit_at_utc
            or event.available_at >= session.close_utc
            or is_imputed_bar_event(event)
        ):
            continue
        observed_at = _timestamp(
            event.payload.get(
                "end_at" if event.event_type == "bar" else "event_at",
                event.exchange_timestamp,
            ),
            "outcome market timestamp",
        )
        if observed_at < session.close_utc:
            maturity_events.append(event)
    if not maturity_events:
        if as_of < session.close_utc:
            raise OutcomeImmatureError(
                "candidate maturity witness is not available at as_of"
            )
        raise _NonLabelableOutcomeError(
            (NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING,),
            "fixture has no regular-session market-data event at or after the label horizon",
        )
    if trade.exit_reason == "time_exit":
        maturity_witness = next(
            (
                event
                for event in maturity_events
                if event.checksum in trade.source_event_hashes
            ),
            None,
        )
        if maturity_witness is None:
            raise MetaDatasetCausalityError(
                "time-exit economics do not bind the market-data maturity witness"
            )
    else:
        maturity_witness = maturity_events[0]
    finalized_at = max(maturity_witness.available_at, trade.exited_at_utc)
    if finalized_at > as_of:
        raise OutcomeImmatureError("candidate outcome is not finalized at as_of")

    feature_snapshot = _feature_snapshot(loaded, candidate, arm.identity)
    lineage = {
        "schema_version": SCHEMA_VERSION,
        "fixture_sha256": loaded.fixture_sha256,
        "journal_sha256": replay.journal_hash,
        "candidate_id": candidate.stable_id,
        "evaluation_arm_id": arm.identity.evaluation_arm_id,
        "strategy_id": arm.identity.strategy_id,
        "strategy_version": arm.identity.strategy_version,
        "strategy_config_sha256": feature_snapshot.strategy_config_sha256,
        "source_config_sha256": arm.identity.source_config_sha256,
        "opportunity_sha256": feature_snapshot.opportunity_sha256,
        "anchor_event_id": feature_snapshot.anchor_event_id,
        "anchor_event_sha256": feature_snapshot.anchor_event_sha256,
        "scenario": BASE.name,
        "feature_event_sha256s": feature_snapshot.source_sha256s,
        "outcome_event_sha256s": tuple(
            dict.fromkeys((*trade.source_event_hashes, maturity_witness.checksum))
        ),
        "paper_fills_used": False,
    }
    market_data_sha256 = hashlib.sha256(
        canonical_json(lineage).encode("utf-8")
    ).hexdigest()
    observation_id = "obs_" + hashlib.sha256(
        canonical_json(
            {
                "candidate_id": candidate.stable_id,
                "market_data_sha256": market_data_sha256,
                "schema_version": SCHEMA_VERSION,
            }
        ).encode("utf-8")
    ).hexdigest()[:32]
    return MetaObservation(
        observation_id=observation_id,
        candidate_id=candidate.stable_id,
        symbol=candidate.symbol,
        regime=feature_snapshot.regime,
        features_available_at_utc=feature_snapshot.available_at_utc,
        decided_at_utc=candidate.available_at_utc,
        outcome_matures_at_utc=candidate.exit_at_utc,
        outcome_finalized_at_utc=finalized_at,
        features=feature_snapshot.features,
        label=int(trade.net_return_proxy > 0),
        net_return=trade.net_return_proxy,
        feature_source="immutable_market_data_predecision",
        outcome_source="immutable_market_data_mature_outcome",
        market_data_sha256=market_data_sha256,
    )


def _canonical_dataset_bytes(observations: Sequence[MetaObservation]) -> bytes:
    return "".join(
        canonical_json(observation.to_dict()) + "\n" for observation in observations
    ).encode("utf-8")


@dataclass(frozen=True, slots=True)
class _ProcessedFixture:
    fixture_sha256: str
    session_id: str
    symbol: str
    available_at: datetime
    observation: MetaObservation | None
    rejection: _NonLabelableFixtureError | None


def _bound_fixture_address_space(
    working_margin_bytes: int = 128 * 1024 * 1024,
) -> None:
    """Leave a fixed working margin above the current Linux address space."""

    statm = Path("/proc/self/statm")
    if os.name != "posix" or not statm.is_file():
        return
    fields = statm.read_text(encoding="ascii").split()
    if not fields:
        raise MetaDatasetError("fixture memory accounting is unavailable")
    current_bytes = int(fields[0]) * int(getattr(os, "sysconf")("SC_PAGE_SIZE"))
    resource_module = __import__("resource")
    resource_limit = getattr(resource_module, "RLIMIT_AS")
    infinity = getattr(resource_module, "RLIM_INFINITY")
    _, hard_limit = resource_module.getrlimit(resource_limit)
    if working_margin_bytes <= 0:
        raise MetaDatasetError("fixture memory margin must be positive")
    requested = current_bytes + working_margin_bytes
    soft_limit = requested if hard_limit == infinity else min(requested, hard_limit)
    resource_module.setrlimit(resource_limit, (soft_limit, hard_limit))


def _process_fixture(
    path: Path,
    as_of: datetime,
    *,
    memory_bound: bool = False,
) -> _ProcessedFixture:
    loaded = load_replay_fixture(path)
    try:
        return _process_loaded_fixture(loaded, as_of, memory_bound=memory_bound)
    finally:
        del loaded
        gc.collect()


def _process_loaded_fixture(
    loaded: LoadedReplay,
    as_of: datetime,
    *,
    memory_bound: bool,
) -> _ProcessedFixture:
    fixture_hash = loaded.fixture_sha256
    symbol = next(event.symbol for event in loaded.events if event.symbol is not None)
    session_id = loaded.events[0].session_id
    available_at = loaded.events[0].available_at
    observation: MetaObservation | None = None
    rejection: _NonLabelableFixtureError | None = None
    try:
        if memory_bound:
            _bound_fixture_address_space(64 * 1024 * 1024)
        observation = _observation(loaded, as_of)
    except MemoryError:
        rejection = _ResourceBoundFixtureError((RESOURCE_BOUNDED_FIXTURE_DEFERRED,))
    except _NonLabelableFixtureError as exc:
        rejection = exc
    return _ProcessedFixture(
        fixture_sha256=fixture_hash,
        session_id=session_id,
        symbol=symbol,
        available_at=available_at,
        observation=observation,
        rejection=rejection,
    )


def _fixture_result_payload(result: _ProcessedFixture) -> dict[str, object]:
    return {
        "schema_version": "META_DATASET_FIXTURE_RESULT_V1",
        "fixture_sha256": result.fixture_sha256,
        "session_id": result.session_id,
        "symbol": result.symbol,
        "available_at_utc": result.available_at.isoformat(),
        "observation": (
            None if result.observation is None else result.observation.to_dict()
        ),
        "rejection_type": (
            None if result.rejection is None else type(result.rejection).__name__
        ),
        "rejection_reason_codes": (
            [] if result.rejection is None else list(result.rejection.reason_codes)
        ),
    }


def _process_fixture_isolated(path: Path, as_of: datetime) -> _ProcessedFixture:
    completed = subprocess.run(
        (
            sys.executable,
            "-m",
            "alpaca_bot.meta_dataset",
            "--process-fixture",
            str(path.resolve()),
            "--as-of",
            as_of.isoformat(),
        ),
        check=False,
        capture_output=True,
        text=False,
        timeout=180,
    )
    raw = completed.stdout or b""
    if completed.returncode != 0 or not 1 <= len(raw) <= 128 * 1024:
        raise MetaDatasetError("isolated fixture evaluation failed safely")
    return _processed_fixture_from_json(path, raw)


def _render_fixture_memory_thresholds() -> tuple[int, int]:
    cgroup_limit = memory_limit_bytes(paths=_RENDER_CGROUP_MEMORY_LIMIT_PATHS)
    if cgroup_limit is None:
        raise MetaDatasetError("fixture cgroup memory limit is unavailable")
    # Keep 25% of the instance free for the scheduler, ledger, and parent.
    # The child also retains its fixed 128 MiB address-space growth limit, so
    # malformed compact JSON cannot consume the entire cgroup.
    cgroup_memory_ceiling = (cgroup_limit * 3) // 4
    child_resident_ceiling = min(512 * MIB, cgroup_limit // 4)
    return cgroup_memory_ceiling, child_resident_ceiling


def _process_fixture_forked(path: Path, as_of: datetime) -> _ProcessedFixture:
    """Evaluate one fixture in a short-lived Linux child with shared code pages."""

    cgroup_memory_ceiling, child_resident_ceiling = (
        _render_fixture_memory_thresholds()
    )

    read_fd, write_fd = os.pipe()
    pid = getattr(os, "fork")()
    if pid == 0:
        os.close(read_fd)
        exit_code = 1
        try:
            # Bound JSON expansion itself, not merely strategy evaluation.
            # A compact fixture can expand beyond the Render cgroup while it
            # is decoded, before semantic identity is available.
            _bound_fixture_address_space()
            loaded = load_replay_fixture(path)
            identity = _ProcessedFixture(
                fixture_sha256=loaded.fixture_sha256,
                session_id=loaded.events[0].session_id,
                symbol=next(
                    event.symbol for event in loaded.events if event.symbol is not None
                ),
                available_at=loaded.events[0].available_at,
                observation=None,
                rejection=None,
            )
            identity_raw = canonical_json(_fixture_result_payload(identity)).encode("utf-8")
            os.write(write_fd, identity_raw + b"\n")
            # The pre-decode address-space envelope remains in force for the
            # whole child lifecycle.  Do not expand it after JSON decoding.
            result = _process_loaded_fixture(loaded, as_of, memory_bound=False)
            del loaded
            raw = canonical_json(_fixture_result_payload(result)).encode("utf-8")
            if 1 <= len(raw) <= 128 * 1024:
                view = memoryview(raw + b"\n")
                while view:
                    written = os.write(write_fd, view)
                    view = view[written:]
                exit_code = 0
        except MemoryError:
            exit_code = _RESOURCE_DEFERRED_EXIT_CODE
        except BaseException:
            exit_code = 1
        finally:
            os.close(write_fd)
            os._exit(exit_code)

    os.close(write_fd)
    os.set_blocking(read_fd, False)
    chunks: list[bytes] = []
    total = 0
    status: int | None = None
    resource_deferred = False
    memory_current = _RENDER_CGROUP_MEMORY_CURRENT_PATH
    child_statm = Path(f"/proc/{pid}/statm")
    kill_signal = int(getattr(signal, "SIGKILL"))
    wait_nohang = int(getattr(os, "WNOHANG"))
    try:
        while total <= 256 * 1024:
            try:
                chunk = os.read(read_fd, min(64 * 1024, 256 * 1024 + 1 - total))
            except BlockingIOError:
                chunk = None
            if chunk:
                chunks.append(chunk)
                total += len(chunk)
            # waitpid() consumes the child's terminal status exactly once.  A
            # final pipe chunk can arrive in the same iteration as that
            # status, so keep draining the pipe without trying to reap the
            # already-consumed PID again on the next iteration.
            if status is None:
                observed_pid, observed_status = os.waitpid(pid, wait_nohang)
                if observed_pid == pid:
                    status = observed_status
                    if not chunk:
                        break
            cgroup_bytes = (
                int(memory_current.read_text(encoding="ascii"))
                if memory_current.is_file()
                else 0
            )
            child_resident_bytes = 0
            if child_statm.is_file():
                child_fields = child_statm.read_text(encoding="ascii").split()
                if len(child_fields) >= 2:
                    child_resident_bytes = int(child_fields[1]) * int(
                        getattr(os, "sysconf")("SC_PAGE_SIZE")
                    )
            if status is None and (
                cgroup_bytes >= cgroup_memory_ceiling
                or child_resident_bytes >= child_resident_ceiling
            ):
                os.kill(pid, kill_signal)
                _, status = os.waitpid(pid, 0)
                resource_deferred = True
            if status is not None and not chunk:
                break
            time.sleep(0.05)
    finally:
        os.close(read_fd)
        _drop_fixture_file_cache(path)
    raw = b"".join(chunks)
    lines = tuple(line for line in raw.splitlines() if line)
    if resource_deferred:
        if not lines:
            return _resource_deferred_fixture(path, as_of)
        identity = _processed_fixture_from_json(path, lines[0])
        return _ProcessedFixture(
            fixture_sha256=identity.fixture_sha256,
            session_id=identity.session_id,
            symbol=identity.symbol,
            available_at=identity.available_at,
            observation=None,
            rejection=_ResourceBoundFixtureError(
                (RESOURCE_BOUNDED_FIXTURE_DEFERRED,)
            ),
        )
    if (
        status is not None
        and getattr(os, "waitstatus_to_exitcode")(status)
        == _RESOURCE_DEFERRED_EXIT_CODE
    ):
        return _resource_deferred_fixture(path, as_of)
    if status is None or status != 0:
        raise MetaDatasetError("forked fixture evaluation failed safely")
    if len(lines) != 2 or len(lines[1]) > 128 * 1024:
        raise MetaDatasetError("forked fixture result exceeded its bound")
    return _processed_fixture_from_json(path, lines[1])


def _processed_fixture_from_json(path: Path, raw: bytes) -> _ProcessedFixture:
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MetaDatasetError("isolated fixture result is invalid") from exc
    expected_keys = {
        "schema_version",
        "fixture_sha256",
        "session_id",
        "symbol",
        "available_at_utc",
        "observation",
        "rejection_type",
        "rejection_reason_codes",
    }
    if not isinstance(payload, dict) or set(payload) != expected_keys:
        raise MetaDatasetError("isolated fixture result shape differs")
    with path.open("rb") as stream:
        expected_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    if (
        payload["schema_version"] != "META_DATASET_FIXTURE_RESULT_V1"
        or payload["fixture_sha256"] != expected_hash
        or not isinstance(payload["session_id"], str)
        or not payload["session_id"]
        or not isinstance(payload["symbol"], str)
        or not payload["symbol"]
    ):
        raise MetaDatasetError("isolated fixture identity did not verify")
    try:
        available_at = require_utc(
            datetime.fromisoformat(str(payload["available_at_utc"])),
            "available_at_utc",
        )
    except (TypeError, ValueError) as exc:
        raise MetaDatasetError("isolated fixture timestamp is invalid") from exc
    observation_value = payload["observation"]
    observation = (
        None
        if observation_value is None
        else MetaObservation.from_mapping(observation_value)
    )
    reasons_value = payload["rejection_reason_codes"]
    if (
        not isinstance(reasons_value, list)
        or any(not isinstance(reason, str) or not reason for reason in reasons_value)
    ):
        raise MetaDatasetError("isolated fixture rejection reasons are invalid")
    rejection_type = payload["rejection_type"]
    rejection: _NonLabelableFixtureError | None = None
    if rejection_type is not None:
        rejection_classes = {
            "_NonLabelableFixtureError": _NonLabelableFixtureError,
            "_NonLabelableOutcomeError": _NonLabelableOutcomeError,
            "_ResourceBoundFixtureError": _ResourceBoundFixtureError,
        }
        rejection_class = rejection_classes.get(str(rejection_type))
        if rejection_class is None or not reasons_value or observation is not None:
            raise MetaDatasetError("isolated fixture rejection identity is invalid")
        rejection = rejection_class(tuple(reasons_value))
    elif reasons_value:
        raise MetaDatasetError("isolated fixture rejection is incomplete")
    return _ProcessedFixture(
        fixture_sha256=expected_hash,
        session_id=str(payload["session_id"]),
        symbol=str(payload["symbol"]),
        available_at=available_at,
        observation=observation,
        rejection=rejection,
    )


def _resource_deferred_fixture(path: Path, as_of: datetime) -> _ProcessedFixture:
    """Account immutable Render evidence without parsing oversized JSON."""

    candidate = Path(path)
    resolved = candidate.resolve()
    if candidate.is_symlink() or not resolved.is_file():
        raise MetaDatasetError("fixture must be a direct regular file")
    size = resolved.stat().st_size
    if not 1 <= size <= MAX_FIXTURE_BYTES:
        raise MetaDatasetError("fixture size is outside the allowed bound")
    with resolved.open("rb") as stream:
        try:
            fixture_hash = hashlib.file_digest(stream, "sha256").hexdigest()
        finally:
            _advise_drop_file_cache(stream.fileno())
    return _ProcessedFixture(
        fixture_sha256=fixture_hash,
        # Resource-deferred evidence has no parsed semantic identity.  These
        # placeholders are ignored before opportunity/chronology validation.
        session_id="",
        symbol="",
        available_at=as_of,
        observation=None,
        rejection=_ResourceBoundFixtureError(
            (RESOURCE_BOUNDED_FIXTURE_DEFERRED,)
        ),
    )


def _advise_drop_file_cache(descriptor: int) -> None:
    """Release read-only fixture pages from a bounded Linux cgroup."""

    advise = getattr(os, "posix_fadvise", None)
    dont_need = getattr(os, "POSIX_FADV_DONTNEED", None)
    if not callable(advise) or not isinstance(dont_need, int):
        return
    try:
        advise(descriptor, 0, 0, dont_need)
    except OSError:
        # This is a best-effort cache residency hint.  The child RSS/cgroup
        # cutoffs remain the authoritative fail-safe if a kernel declines it.
        pass


def _drop_fixture_file_cache(path: Path) -> None:
    if os.name != "posix":
        return
    descriptor: int | None = None
    try:
        descriptor = os.open(Path(path).resolve(), os.O_RDONLY | _BINARY_FLAG)
        _advise_drop_file_cache(descriptor)
    except OSError:
        pass
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _load_processed_fixture(path: Path, as_of: datetime) -> _ProcessedFixture:
    if not memory_sufficient(
        "nightly", paths=_RENDER_CGROUP_MEMORY_LIMIT_PATHS
    ):
        # Loading a captured session expands compact JSON into several copies
        # of the event graph. Below the kernel-proved nightly capacity, hash and
        # account the fixture as explicitly deferred before parsing; never infer
        # a label from evidence the process could not safely load.
        return _resource_deferred_fixture(path, as_of)
    if os.environ.get("RENDER", "").casefold() == "true":
        if hasattr(os, "fork"):
            return _process_fixture_forked(path, as_of)
        return _process_fixture_isolated(path, as_of)
    return _process_fixture(path, as_of)


def _write_immutable_atomic(path: Path, encoded: bytes) -> Path:
    destination = Path(path).resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        if destination.is_symlink() or not destination.is_file():
            raise ImmutableDatasetConflict(
                "dataset output must be a direct regular file"
            )
        if destination.read_bytes() != encoded:
            raise ImmutableDatasetConflict(
                "immutable dataset output already contains different bytes"
            )
        return destination

    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent
    )
    temporary = Path(temporary_name)
    try:
        try:
            os.write(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            # A fully-fsynced hard link gives the destination atomic visibility
            # without replacing an immutable dataset that won a concurrent race.
            os.link(temporary, destination)
        except FileExistsError:
            if destination.is_symlink() or destination.read_bytes() != encoded:
                raise ImmutableDatasetConflict(
                    "immutable dataset output raced with different bytes"
                )
    finally:
        temporary.unlink(missing_ok=True)
    return destination


def build_meta_dataset(
    fixture_paths: Sequence[Path],
    *,
    as_of_utc: datetime,
    output_path: Path,
) -> MetaDatasetResult:
    """Build and atomically persist chronological mature meta observations.

    Input order is evidence: fixtures must be chronological by official
    session and symbol, with one unique symbol/session opportunity and
    immutable file hash each. Any immature opportunity rejects the whole
    dataset; it is never silently omitted. A fixture carrying a fixed
    non-labelable evidence reason is accounted as rejected only when another
    fixture supplies a valid label. An all-rejected batch fails closed unless
    every fixture has the fixed candidate-dependency no-trade reason. That
    narrow case is a legitimate zero-observation research outcome, not a data
    integrity failure. Render resource deferrals are the other exception: the
    worker writes their complete immutable-hash partition without inventing a
    semantic identity or label so the coordinator can persist an explicit
    resource-inputs-due receipt.
    """

    as_of = require_utc(as_of_utc, "as_of_utc")
    paths = tuple(Path(path) for path in fixture_paths)
    if not paths:
        raise MetaDatasetError("at least one immutable replay fixture is required")
    fixture_hashes_list: list[str] = []
    fixture_hashes_seen: set[str] = set()
    opportunity_keys_seen: set[tuple[str, str]] = set()
    previous_chronological_key: tuple[datetime, str] | None = None
    built: list[tuple[str, MetaObservation | None]] = []
    rejections: list[MetaDatasetFixtureRejection] = []
    first_rejection: _NonLabelableFixtureError | None = None
    # A full captured session can be large. Process fixtures one at a time so
    # the bounded Render worker never retains every replay journal in memory.
    for path in paths:
        processed = _load_processed_fixture(path, as_of)
        fixture_hash = processed.fixture_sha256
        if fixture_hash in fixture_hashes_seen:
            raise MetaDatasetCausalityError(
                "duplicate immutable fixtures are forbidden"
            )
        fixture_hashes_seen.add(fixture_hash)
        fixture_hashes_list.append(fixture_hash)
        if isinstance(processed.rejection, _ResourceBoundFixtureError):
            exc = processed.rejection
            if first_rejection is None:
                first_rejection = exc
            rejections.append(
                MetaDatasetFixtureRejection(
                    fixture_sha256=fixture_hash,
                    reason_codes=exc.reason_codes,
                )
            )
            continue
        symbol = processed.symbol
        opportunity_key = (processed.session_id, symbol)
        if opportunity_key in opportunity_keys_seen:
            raise MetaDatasetCausalityError(
                "duplicate symbol/session opportunities are forbidden"
            )
        opportunity_keys_seen.add(opportunity_key)
        chronological_key = (processed.available_at, symbol)
        if (
            previous_chronological_key is not None
            and chronological_key < previous_chronological_key
        ):
            raise MetaDatasetCausalityError(
                "fixtures must be supplied in chronological symbol/session order"
            )
        previous_chronological_key = chronological_key
        if processed.rejection is not None:
            exc = processed.rejection
            if first_rejection is None:
                first_rejection = exc
            rejections.append(
                MetaDatasetFixtureRejection(
                    fixture_sha256=fixture_hash,
                    reason_codes=exc.reason_codes,
                )
            )
        else:
            built.append((fixture_hash, processed.observation))
    fixture_hashes = tuple(fixture_hashes_list)
    observations = tuple(
        observation for _, observation in built if observation is not None
    )
    all_rejections_resource_deferred = bool(rejections) and all(
        rejection.reason_codes == (RESOURCE_BOUNDED_FIXTURE_DEFERRED,)
        for rejection in rejections
    )
    all_rejections_safe_no_candidate = bool(rejections) and all(
        rejection.reason_codes in _SAFE_ALL_REJECTED_NO_CANDIDATE_REASONS
        for rejection in rejections
    )
    if (
        rejections
        and not observations
        and not all_rejections_resource_deferred
        and not all_rejections_safe_no_candidate
    ):
        if first_rejection is None:
            raise MetaDatasetCausalityError(
                "rejected fixture accounting lacks its fixed reason code"
            )
        raise first_rejection
    no_candidate_hashes = tuple(
        fixture_hash for fixture_hash, observation in built if observation is None
    )
    ordered = tuple(
        sorted(
            observations,
            key=lambda item: (
                item.decided_at_utc,
                item.symbol,
                item.observation_id,
            ),
        )
    )
    observation_ids = tuple(item.observation_id for item in ordered)
    candidate_ids = tuple(item.candidate_id for item in ordered)
    if len(set(observation_ids)) != len(observation_ids):
        raise MetaDatasetCausalityError("duplicate observation identifiers are forbidden")
    if len(set(candidate_ids)) != len(candidate_ids):
        raise MetaDatasetCausalityError("duplicate candidate identifiers are forbidden")

    encoded = _canonical_dataset_bytes(ordered)
    destination = _write_immutable_atomic(Path(output_path), encoded)
    return MetaDatasetResult(
        observations=ordered,
        output_path=destination,
        dataset_sha256=hashlib.sha256(encoded).hexdigest(),
        fixture_sha256s=fixture_hashes,
        no_candidate_fixture_sha256s=no_candidate_hashes,
        rejected_fixtures=tuple(rejections),
    )


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Isolated meta fixture evaluator")
    parser.add_argument("--process-fixture", required=True)
    parser.add_argument("--as-of", required=True)
    try:
        args = parser.parse_args(argv)
        as_of = require_utc(datetime.fromisoformat(args.as_of), "as_of")
        result = _process_fixture(Path(args.process_fixture), as_of)
        print(canonical_json(_fixture_result_payload(result)))
    except Exception as exc:
        print(
            canonical_json(
                {
                    "schema_version": "META_DATASET_FIXTURE_RESULT_ERROR_V1",
                    "status": "FAILED_SAFE",
                    "error_type": type(exc).__name__,
                }
            )
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())


__all__ = [
    "FEATURE_SCHEMA",
    "ImmutableDatasetConflict",
    "MetaDatasetCausalityError",
    "MetaDatasetError",
    "MetaDatasetFixtureRejection",
    "MetaDatasetResult",
    "NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING",
    "NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING",
    "RESOURCE_BOUNDED_FIXTURE_DEFERRED",
    "OutcomeImmatureError",
    "SCHEMA_VERSION",
    "build_meta_dataset",
]
