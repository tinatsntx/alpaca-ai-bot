"""Build canonical meta-label training rows from immutable replay sessions.

The dataset builder deliberately reuses the production price-only opening-range
strategy, fixed-risk replay path, and the predeclared ``base`` execution-cost
scenario.  It never reads broker fills.  Each row has one fixed, numeric,
point-in-time feature schema:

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

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import os
from pathlib import Path
import tempfile
from typing import Mapping, Sequence

from .data import EventEnvelope
from .domain import TradeCandidate, canonical_json, require_utc
from .fixture_io import LoadedReplay, load_replay_fixture
from .learning import MetaAction
from .meta_trainer import MetaObservation
from .replay import BASE, ReplayClock, ReplayEngine, ReplayExecution
from .research import ResearchTrade, _evaluate_trade_lifecycle
from .strategy import PriceOnlyOpeningRangeStrategy, Regime


SCHEMA_VERSION = "meta-dataset-v1"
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


class MetaDatasetError(RuntimeError):
    """Base error for rejected meta-label datasets."""


class MetaDatasetCausalityError(MetaDatasetError):
    """Raised when fixture order, feature timing, or lineage is not causal."""


class OutcomeImmatureError(MetaDatasetCausalityError):
    """Raised when an outcome is not final at the requested as-of time."""


class ImmutableDatasetConflict(MetaDatasetError):
    """Raised when an existing output path contains different bytes."""


@dataclass(frozen=True, slots=True)
class MetaDatasetResult:
    observations: tuple[MetaObservation, ...]
    output_path: Path
    dataset_sha256: str
    fixture_sha256s: tuple[str, ...]
    no_candidate_fixture_sha256s: tuple[str, ...] = ()
    feature_schema: tuple[str, ...] = FEATURE_SCHEMA
    schema_version: str = SCHEMA_VERSION


@dataclass(frozen=True, slots=True)
class _CausalBar:
    event: EventEnvelope
    start_at: datetime
    end_at: datetime
    high: Decimal
    low: Decimal
    close: Decimal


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
                high=_decimal(event.payload.get("high"), "bar.high", positive=True),
                low=_decimal(event.payload.get("low"), "bar.low", positive=True),
                close=_decimal(event.payload.get("close"), "bar.close", positive=True),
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
    loaded: LoadedReplay, candidate: TradeCandidate
) -> tuple[tuple[tuple[str, Decimal], ...], str, datetime, tuple[str, ...]]:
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
    signals = tuple(bar for bar in bars if bar.start_at >= opening_end)
    if not signals:
        raise MetaDatasetCausalityError("candidate lacks a causal closed signal bar")
    signal = signals[-1]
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

    relative_volume = _latest_causal_event(loaded, candidate, "relative_volume")
    relative_observed_at = _timestamp(
        relative_volume.payload.get("observed_at", relative_volume.exchange_timestamp),
        "relative_volume.observed_at",
    )
    if relative_observed_at > candidate.available_at_utc:
        raise MetaDatasetCausalityError(
            "relative volume was not observed by decision time"
        )
    relative_value = _decimal(
        relative_volume.payload.get("value"), "relative_volume.value", positive=True
    )

    regime_event = _latest_causal_event(loaded, candidate, "regime")
    regime_observed_at = _timestamp(
        regime_event.payload.get("observed_at", regime_event.exchange_timestamp),
        "regime.observed_at",
    )
    if regime_observed_at > candidate.available_at_utc:
        raise MetaDatasetCausalityError("regime was not observed by decision time")
    try:
        regime = Regime(str(regime_event.payload.get("value"))).value
    except ValueError as exc:
        raise MetaDatasetCausalityError("regime is not recognized") from exc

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
        ("relative_volume", relative_value),
        ("spread_bps", (ask - bid) / quote_midpoint * _BPS),
    )
    feature_events = tuple(
        dict.fromkeys(
            (
                *(bar.event.event_id for bar in opening),
                signal.event.event_id,
                quote.event_id,
                relative_volume.event_id,
                regime_event.event_id,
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
    return features, regime, features_available_at, feature_hashes


def _price_only_base_replay(loaded: LoadedReplay):
    price_strategy = PriceOnlyOpeningRangeStrategy(
        loaded.engine.strategy.config,
        loaded.engine.strategy.calendar,
    )
    return ReplayEngine(
        strategy=price_strategy,
        expected_feed=loaded.engine.expected_feed,
        scenario=BASE,
        clock=ReplayClock(loaded.events[0].available_at),
        risk_snapshot=loaded.engine.risk_snapshot,
    ).run(loaded.events, context=loaded.context, seed=loaded.seed)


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
    replay = _price_only_base_replay(loaded)
    if not replay.candidates:
        return None
    if len(replay.candidates) != 1:
        raise MetaDatasetCausalityError(
            "each session may emit at most one price-only candidate"
        )
    candidate = replay.candidates[0]
    if candidate.exit_at_utc is None:
        raise MetaDatasetCausalityError("price-only candidate lacks a fixed exit horizon")
    if candidate.exit_at_utc > as_of:
        raise OutcomeImmatureError("candidate outcome horizon has not matured at as_of")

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
    if (
        trade.net_return_proxy is None
        or trade.exited_at_utc is None
        or trade.exit_reason is None
    ):
        if "LABEL_HORIZON_NOT_MATURE" in trade.reason_codes:
            raise OutcomeImmatureError("candidate label horizon is not mature")
        raise MetaDatasetCausalityError(
            "base execution did not produce a closed market-data outcome"
        )

    maturity_events = tuple(
        event
        for event in loaded.events
        if event.event_type in {"bar", "quote"}
        and event.available_at >= candidate.exit_at_utc
    )
    if not maturity_events:
        raise OutcomeImmatureError(
            "fixture has no market-data event at or after the label horizon"
        )
    maturity_witness = maturity_events[0]
    finalized_at = max(maturity_witness.available_at, trade.exited_at_utc)
    if finalized_at > as_of:
        raise OutcomeImmatureError("candidate outcome is not finalized at as_of")

    features, regime, features_available_at, feature_hashes = _feature_snapshot(
        loaded, candidate
    )
    lineage = {
        "schema_version": SCHEMA_VERSION,
        "fixture_sha256": loaded.fixture_sha256,
        "journal_sha256": replay.journal_hash,
        "candidate_id": candidate.stable_id,
        "scenario": BASE.name,
        "feature_event_sha256s": feature_hashes,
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
        regime=regime,
        features_available_at_utc=features_available_at,
        decided_at_utc=candidate.available_at_utc,
        outcome_matures_at_utc=candidate.exit_at_utc,
        outcome_finalized_at_utc=finalized_at,
        features=features,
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

    Input order is evidence: fixtures must be strictly chronological, with one
    unique session and immutable file hash each.  Any immature session rejects
    the whole dataset; it is never silently omitted.
    """

    as_of = require_utc(as_of_utc, "as_of_utc")
    paths = tuple(Path(path) for path in fixture_paths)
    if not paths:
        raise MetaDatasetError("at least one immutable replay fixture is required")
    loaded_sessions = tuple(load_replay_fixture(path) for path in paths)
    fixture_hashes = tuple(item.fixture_sha256 for item in loaded_sessions)
    if len(set(fixture_hashes)) != len(fixture_hashes):
        raise MetaDatasetCausalityError("duplicate immutable fixtures are forbidden")
    session_ids = tuple(item.events[0].session_id for item in loaded_sessions)
    if len(set(session_ids)) != len(session_ids):
        raise MetaDatasetCausalityError("duplicate market sessions are forbidden")
    first_available = tuple(item.events[0].available_at for item in loaded_sessions)
    if first_available != tuple(sorted(first_available)) or any(
        left >= right for left, right in zip(first_available, first_available[1:])
    ):
        raise MetaDatasetCausalityError(
            "fixtures must be supplied in strict chronological order"
        )

    built = tuple(
        (loaded.fixture_sha256, _observation(loaded, as_of))
        for loaded in loaded_sessions
    )
    observations = tuple(
        observation for _, observation in built if observation is not None
    )
    no_candidate_hashes = tuple(
        fixture_hash for fixture_hash, observation in built if observation is None
    )
    ordered = tuple(
        sorted(observations, key=lambda item: (item.decided_at_utc, item.observation_id))
    )
    if observations != ordered:
        raise MetaDatasetCausalityError("observation order differs from fixture order")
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
    )


__all__ = [
    "FEATURE_SCHEMA",
    "ImmutableDatasetConflict",
    "MetaDatasetCausalityError",
    "MetaDatasetError",
    "MetaDatasetResult",
    "OutcomeImmatureError",
    "SCHEMA_VERSION",
    "build_meta_dataset",
]
