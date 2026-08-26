"""Verified historical IEX fixtures adapted into evolution episodes.

This module has no provider, broker, environment, order, promotion, or source
authority.  It consumes only immutable historical fixture/capture-manifest
pairs that the repository's existing offline research verifier has accepted.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
from typing import Collection, Literal, Mapping, Sequence

from ..automated_research import (
    AutomatedResearchError,
    FixtureInventory,
    VerifiedFixture,
    complete_session_fixture_inventory,
    discover_completed_iex_fixtures,
    fixture_inventory_from_verified,
)
from ..data import Feed
from ..fixture_io import LoadedReplay, load_replay_fixture
from ..historical_capture import AVAILABILITY_ASSUMPTION_VERSION
from ..replay import ReplayError
from .domain import (
    Bar,
    Episode,
    EvolutionContractError,
    SplitName,
    content_sha256,
)


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ONE_MINUTE = timedelta(minutes=1)
NUMERIC_CONVERSION_CONTRACT = "decimal_to_ieee754_binary64_nearest_even_v1"
HISTORICAL_SPLIT_POLICY_VERSION = "date_blocks_60_20_20_purge_embargo_v1"
REQUIRED_SYMBOLS = ("DIA", "IWM", "QQQ", "SPY")
MINIMUM_DATE_BLOCK_SYMBOLS = 3
MINIMUM_COMPLETE_DATE_BLOCKS = 10
MINIMUM_TRAIN_DATE_BLOCKS = 5
MINIMUM_VALIDATION_DATE_BLOCKS = 2
MINIMUM_HOLDOUT_DATE_BLOCKS = 1
COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256S = (
    "904e320871b699d4168aa6795439b7df3d3848d0df9d06f0fe522cdd19adc379",
    "a834eadca8c56f5b487530a05097011f2db0460f0013b4dc5200f93aeed0f4fb",
)
_COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256_SET = frozenset(
    COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256S
)
_KNOWN_SINGLETON_IMPLEMENTATION_CONTRACT_SHA256S = (
    # Phase 12 changed only the live stream lifecycle in
    # ``market_data_adapter.py``.  Historical GET capture remains a distinct,
    # explicitly recognized cohort; it is intentionally not merged into the
    # two-member completed-session compatibility family above.
    "f329cb7c139f362e9234816fbbed920e99d774b0962fa8e26c6cfe582e6a9b6d",
    "02162c9140458d2fcc266aa9c59381be7ebd7bc9754f992c70c8f816d694c991",
    "028da6c1d4be228b1320df0448ae65dc65270e1abf77bcd79080b81ccf8c0761",
    "5e600ecd53a1adcd30046f942311dcca3b2fd3261c0e8a8f1a2e0abefe83994f",
    "6e6c660fcb81b48f6854f75171458f409c61178706eb1501aba5fc559bd99ba9",
    "73dcd62a5b8e792c178643563861231545466219000ed1ee7c2300a6862027fa",
    "a6ee84dfb91a18fca88e5be3004ae062a7fa1292c38238fbee0caabb10626a62",
    "bcdcc97c3ca648059f2256fdedf2c119c403e3cb98d9cc47d90296ac182964bd",
)
_KNOWN_SINGLETON_IMPLEMENTATION_CONTRACT_SHA256_SET = frozenset(
    _KNOWN_SINGLETON_IMPLEMENTATION_CONTRACT_SHA256S
)
_IMPLEMENTATION_COMPATIBILITY_REASON = (
    "The two implementations differ only in market_data_adapter.py: "
    "commit 5132cd6 added a current-minute bar clamp that is a provable "
    "no-op for already-completed historical sessions."
)
BarOrigin = Literal[
    "legacy_observed",
    "observed",
    "verified_observed_and_imputed",
]
PartitionRole = Literal["train", "purge", "validation", "embargo", "holdout"]


class HistoricalEvolutionDataError(EvolutionContractError):
    """Historical evolution input failed its immutable offline contract."""


@dataclass(frozen=True, slots=True)
class HistoricalFixtureCatchupTarget:
    """One verified three-of-four gap eligible for bounded GET-only capture."""

    session_date: date
    missing_symbol: str
    capture_contract_identity_sha256: str

    def __post_init__(self) -> None:
        if self.missing_symbol not in REQUIRED_SYMBOLS:
            raise HistoricalEvolutionDataError(
                "historical catch-up symbol is outside the fixed universe"
            )
        if _SHA256.fullmatch(self.capture_contract_identity_sha256) is None:
            raise HistoricalEvolutionDataError(
                "historical catch-up capture-contract identity is invalid"
            )

    @property
    def exclusion_key(self) -> tuple[date, str, str]:
        return (
            self.session_date,
            self.missing_symbol,
            self.capture_contract_identity_sha256,
        )


@dataclass(frozen=True, slots=True)
class HistoricalContractFingerprints:
    capture_contract_sha256: str
    availability_contract_sha256: str
    feature_contract_sha256: str
    calendar_contract_sha256: str
    implementation_contract_sha256: str

    def __post_init__(self) -> None:
        if any(
            _SHA256.fullmatch(value) is None
            for value in (
                self.capture_contract_sha256,
                self.availability_contract_sha256,
                self.feature_contract_sha256,
                self.calendar_contract_sha256,
                self.implementation_contract_sha256,
            )
        ):
            raise HistoricalEvolutionDataError(
                "historical contract fingerprint is invalid"
            )

    def to_payload(self) -> dict[str, object]:
        return {
            "capture_contract_sha256": self.capture_contract_sha256,
            "availability_contract_sha256": (
                self.availability_contract_sha256
            ),
            "feature_contract_sha256": self.feature_contract_sha256,
            "calendar_contract_sha256": self.calendar_contract_sha256,
            "implementation_contract_sha256": (
                self.implementation_contract_sha256
            ),
        }


@dataclass(frozen=True, slots=True)
class HistoricalDateBlock:
    session_date: date
    role: PartitionRole
    symbols: tuple[str, ...]
    fixture_sha256s: tuple[str, ...]
    capture_manifest_sha256s: tuple[str, ...]
    source_bar_record_hashes_sha256s: tuple[str, ...]
    calendar_contract_sha256: str
    capture_implementation_sha256s: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.role not in (
            "train",
            "purge",
            "validation",
            "embargo",
            "holdout",
        ):
            raise HistoricalEvolutionDataError("date-block role is invalid")
        if (
            self.symbols != tuple(sorted(self.symbols))
            or len(self.symbols) < MINIMUM_DATE_BLOCK_SYMBOLS
            or len(self.symbols) > len(REQUIRED_SYMBOLS)
            or len(set(self.symbols)) != len(self.symbols)
            or any(symbol not in REQUIRED_SYMBOLS for symbol in self.symbols)
        ):
            raise HistoricalEvolutionDataError(
                "date block must contain a duplicate-free three-or-four-symbol "
                "subset of the fixed universe"
            )
        if (
            len(self.fixture_sha256s) != len(self.symbols)
            or len(self.capture_manifest_sha256s) != len(self.symbols)
            or len(self.source_bar_record_hashes_sha256s)
            != len(self.symbols)
            or len(self.capture_implementation_sha256s) != len(self.symbols)
            or _SHA256.fullmatch(self.calendar_contract_sha256) is None
            or any(
                _SHA256.fullmatch(value) is None
                for values in (
                    self.fixture_sha256s,
                    self.capture_manifest_sha256s,
                    self.source_bar_record_hashes_sha256s,
                    self.capture_implementation_sha256s,
                )
                for value in values
            )
        ):
            raise HistoricalEvolutionDataError(
                "date-block artifact hashes are incomplete"
            )

    def to_payload(self) -> dict[str, object]:
        return {
            "session_date": self.session_date.isoformat(),
            "role": self.role,
            "symbols": list(self.symbols),
            "fixture_sha256s": list(self.fixture_sha256s),
            "capture_manifest_sha256s": list(
                self.capture_manifest_sha256s
            ),
            "source_bar_record_hashes_sha256s": list(
                self.source_bar_record_hashes_sha256s
            ),
            "calendar_contract_sha256": self.calendar_contract_sha256,
            "capture_implementation_sha256s": list(
                self.capture_implementation_sha256s
            ),
        }


@dataclass(frozen=True, slots=True)
class HistoricalEpisodeSource:
    """Exact immutable lineage for one returned evolution episode."""

    episode_id: str
    split: SplitName
    session_date: date
    symbol: str
    fixture_path: Path
    fixture_sha256: str
    capture_manifest_path: Path
    capture_manifest_sha256: str
    capture_implementation_sha256: str
    source_bar_record_sha256s: tuple[str, ...]
    episode_sha256: str
    first_available_at_utc: datetime
    last_available_at_utc: datetime
    bar_origin: BarOrigin
    sealed: bool

    def __post_init__(self) -> None:
        if self.split not in ("train", "validation", "holdout"):
            raise HistoricalEvolutionDataError("source split is invalid")
        if (
            _SHA256.fullmatch(self.fixture_sha256) is None
            or _SHA256.fullmatch(self.capture_manifest_sha256) is None
            or _SHA256.fullmatch(self.capture_implementation_sha256) is None
            or _SHA256.fullmatch(self.episode_sha256) is None
        ):
            raise HistoricalEvolutionDataError("source artifact hash is invalid")
        if (
            not self.source_bar_record_sha256s
            or any(
                _SHA256.fullmatch(value) is None
                for value in self.source_bar_record_sha256s
            )
            or len(set(self.source_bar_record_sha256s))
            != len(self.source_bar_record_sha256s)
        ):
            raise HistoricalEvolutionDataError(
                "source bar hashes must be nonempty, valid, and unique"
            )
        if self.bar_origin not in (
            "legacy_observed",
            "observed",
            "verified_observed_and_imputed",
        ):
            raise HistoricalEvolutionDataError(
                "historical evolution bar-origin lineage is invalid"
            )
        if type(self.sealed) is not bool or self.sealed != (self.split == "holdout"):
            raise HistoricalEvolutionDataError(
                "only holdout source lineage may be sealed"
            )

    def to_manifest_payload(self) -> dict[str, object]:
        return {
            "episode_id": self.episode_id,
            "split": self.split,
            "session_date": self.session_date.isoformat(),
            "symbol": self.symbol,
            "fixture_sha256": self.fixture_sha256,
            "capture_manifest_sha256": self.capture_manifest_sha256,
            "capture_implementation_sha256": (
                self.capture_implementation_sha256
            ),
            "source_bar_record_sha256s": list(
                self.source_bar_record_sha256s
            ),
            "episode_sha256": self.episode_sha256,
            "first_available_at_utc": self.first_available_at_utc.isoformat().replace(
                "+00:00",
                "Z",
            ),
            "last_available_at_utc": self.last_available_at_utc.isoformat().replace(
                "+00:00",
                "Z",
            ),
            "bar_origin": self.bar_origin,
            "sealed": self.sealed,
        }


@dataclass(frozen=True, slots=True)
class SealedHistoricalHoldout:
    """Hash-only source commitment unavailable to population evaluation.

    ``episode_ids`` and ``episode_sha256s`` are opaque planned identities
    derived from verified fixture/manifest hashes.  Population loading never
    constructs a holdout :class:`Episode` or reads holdout bars through the
    evolution adapter.
    """

    inventory_sha256: str
    split_policy_version: str
    session_dates: tuple[date, ...]
    episode_ids: tuple[str, ...]
    episode_sha256s: tuple[str, ...]
    fixture_sha256s: tuple[str, ...]
    capture_manifest_sha256s: tuple[str, ...]
    capture_implementation_sha256s: tuple[str, ...]
    commitment_sha256: str
    state: str = "SEALED_UNTIL_EXPERIMENT_CLOSE"

    def __post_init__(self) -> None:
        if (
            _SHA256.fullmatch(self.inventory_sha256) is None
            or self.split_policy_version != HISTORICAL_SPLIT_POLICY_VERSION
        ):
            raise HistoricalEvolutionDataError(
                "sealed holdout inventory or split-policy binding is invalid"
            )
        collections: tuple[Sequence[object], ...] = (
            self.episode_ids,
            self.episode_sha256s,
            self.fixture_sha256s,
            self.capture_manifest_sha256s,
            self.capture_implementation_sha256s,
        )
        if (
            not self.session_dates
            or any(not values for values in collections)
            or len(self.episode_ids) != len(self.episode_sha256s)
            or len(self.episode_ids) != len(self.fixture_sha256s)
            or len(self.episode_ids) != len(self.capture_manifest_sha256s)
            or len(self.episode_ids) != len(self.capture_implementation_sha256s)
        ):
            raise HistoricalEvolutionDataError(
                "sealed holdout commitment is incomplete"
            )
        if any(
            _SHA256.fullmatch(value) is None
            for values in (
                self.episode_sha256s,
                self.fixture_sha256s,
                self.capture_manifest_sha256s,
                self.capture_implementation_sha256s,
            )
            for value in values
        ):
            raise HistoricalEvolutionDataError(
                "sealed holdout contains an invalid source hash"
            )
        if self.state != "SEALED_UNTIL_EXPERIMENT_CLOSE":
            raise HistoricalEvolutionDataError("holdout must remain sealed")
        if self.commitment_sha256 != content_sha256(
            self.payload_without_hash()
        ):
            raise HistoricalEvolutionDataError(
                "sealed holdout commitment hash mismatch"
            )

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "state": self.state,
            "inventory_sha256": self.inventory_sha256,
            "split_policy_version": self.split_policy_version,
            "session_dates": [value.isoformat() for value in self.session_dates],
            "episode_ids": list(self.episode_ids),
            "episode_sha256s": list(self.episode_sha256s),
            "fixture_sha256s": list(self.fixture_sha256s),
            "capture_manifest_sha256s": list(
                self.capture_manifest_sha256s
            ),
            "capture_implementation_sha256s": list(
                self.capture_implementation_sha256s
            ),
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["commitment_sha256"] = self.commitment_sha256
        return payload


@dataclass(frozen=True, slots=True)
class HistoricalEpisodeMetadata:
    """Dataset-wide verification and authority metadata."""

    as_of_utc: datetime
    inventory_sha256: str
    strategy_contract_sha256: str
    dataset_manifest_sha256: str
    sealed_holdout_commitment_sha256: str
    split_policy_version: str
    contract_fingerprints: HistoricalContractFingerprints
    date_blocks: tuple[HistoricalDateBlock, ...]
    train_session_dates: tuple[date, ...]
    purge_session_dates: tuple[date, ...]
    validation_session_dates: tuple[date, ...]
    embargo_session_dates: tuple[date, ...]
    holdout_session_dates: tuple[date, ...]
    sources: tuple[HistoricalEpisodeSource, ...]
    numeric_conversion_contract: str = NUMERIC_CONVERSION_CONTRACT
    evidence_classification: str = "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM"
    adaptive_authority: str = "SHADOW_ONLY"
    automatic_promotion: bool = False
    broker_clients_constructed: int = 0
    orders_submitted: int = 0
    runtime_source_authority: str = "NONE"

    def __post_init__(self) -> None:
        if self.as_of_utc.tzinfo is None:
            raise HistoricalEvolutionDataError("as_of_utc must be timezone-aware")
        object.__setattr__(self, "as_of_utc", self.as_of_utc.astimezone(UTC))
        if (
            _SHA256.fullmatch(self.inventory_sha256) is None
            or _SHA256.fullmatch(self.strategy_contract_sha256) is None
            or _SHA256.fullmatch(self.dataset_manifest_sha256) is None
            or _SHA256.fullmatch(self.sealed_holdout_commitment_sha256) is None
        ):
            raise HistoricalEvolutionDataError("dataset lineage hash is invalid")
        partitions = (
            self.train_session_dates,
            self.purge_session_dates,
            self.validation_session_dates,
            self.embargo_session_dates,
            self.holdout_session_dates,
        )
        if any(
            not values
            or values != tuple(sorted(values))
            or len(values) != len(set(values))
            for values in partitions
        ):
            raise HistoricalEvolutionDataError(
                "session partitions must be nonempty, sorted, and unique"
            )
        combined = tuple(value for values in partitions for value in values)
        if len(combined) != len(set(combined)):
            raise HistoricalEvolutionDataError("session partitions overlap")
        if not (
            max(self.train_session_dates) < min(self.purge_session_dates)
            < min(self.validation_session_dates)
            and max(self.validation_session_dates)
            < min(self.embargo_session_dates)
            < min(self.holdout_session_dates)
        ):
            raise HistoricalEvolutionDataError(
                "session partitions are not strictly chronological"
            )
        if (
            self.split_policy_version != HISTORICAL_SPLIT_POLICY_VERSION
            or len(self.purge_session_dates) != 1
            or len(self.embargo_session_dates) != 1
            or len(self.train_session_dates) < MINIMUM_TRAIN_DATE_BLOCKS
            or len(self.validation_session_dates)
            < MINIMUM_VALIDATION_DATE_BLOCKS
            or len(self.holdout_session_dates) < MINIMUM_HOLDOUT_DATE_BLOCKS
        ):
            raise HistoricalEvolutionDataError(
                "registered split, minimum-evidence, purge, or embargo policy failed"
            )
        if (
            tuple(block.session_date for block in self.date_blocks)
            != tuple(sorted(combined))
            or len(self.date_blocks) < MINIMUM_COMPLETE_DATE_BLOCKS
        ):
            raise HistoricalEvolutionDataError(
                "frozen date-block inventory is not canonical and complete"
            )
        if not self.sources:
            raise HistoricalEvolutionDataError("historical sources cannot be empty")
        if self.numeric_conversion_contract != NUMERIC_CONVERSION_CONTRACT:
            raise HistoricalEvolutionDataError(
                "numeric conversion contract is not the frozen binary64 contract"
            )
        if self.evidence_classification != (
            "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM"
        ):
            raise HistoricalEvolutionDataError(
                "historical data cannot claim live observation or strategy edge"
            )
        if (
            self.adaptive_authority != "SHADOW_ONLY"
            or self.automatic_promotion is not False
            or self.broker_clients_constructed != 0
            or self.orders_submitted != 0
            or self.runtime_source_authority != "NONE"
        ):
            raise HistoricalEvolutionDataError(
                "historical data metadata exceeds offline shadow authority"
            )
        if self.dataset_manifest_sha256 != content_sha256(
            self.manifest_payload()
        ):
            raise HistoricalEvolutionDataError(
                "historical dataset manifest hash mismatch"
            )

    def manifest_payload(self) -> dict[str, object]:
        return {
            "schema_version": "historical_evolution_dataset_manifest_v1",
            "as_of_utc": self.as_of_utc.isoformat().replace("+00:00", "Z"),
            "inventory_sha256": self.inventory_sha256,
            "strategy_contract_sha256": self.strategy_contract_sha256,
            "sealed_holdout_commitment_sha256": (
                self.sealed_holdout_commitment_sha256
            ),
            "split_policy_version": self.split_policy_version,
            "split_boundary_contract": {
                "train_end_index": "floor(unique_date_count*60/100)",
                "validation_end_index": "floor(unique_date_count*80/100)",
                "boundary_movement": "FORBIDDEN",
                "purge_date_blocks": 1,
                "embargo_date_blocks": 1,
                "minimum_complete_date_blocks": MINIMUM_COMPLETE_DATE_BLOCKS,
                "minimum_train_date_blocks": MINIMUM_TRAIN_DATE_BLOCKS,
                "minimum_validation_date_blocks": (
                    MINIMUM_VALIDATION_DATE_BLOCKS
                ),
                "minimum_holdout_date_blocks": MINIMUM_HOLDOUT_DATE_BLOCKS,
                "minimum_symbols_per_date_block": MINIMUM_DATE_BLOCK_SYMBOLS,
            },
            "capture_implementation_compatibility": (
                _implementation_compatibility_payload()
            ),
            "contract_fingerprints": self.contract_fingerprints.to_payload(),
            "date_blocks": [block.to_payload() for block in self.date_blocks],
            "train_session_dates": [
                value.isoformat() for value in self.train_session_dates
            ],
            "purge_session_dates": [
                value.isoformat() for value in self.purge_session_dates
            ],
            "validation_session_dates": [
                value.isoformat() for value in self.validation_session_dates
            ],
            "embargo_session_dates": [
                value.isoformat() for value in self.embargo_session_dates
            ],
            "holdout_session_dates": [
                value.isoformat() for value in self.holdout_session_dates
            ],
            "sources": [source.to_manifest_payload() for source in self.sources],
            "numeric_conversion_contract": self.numeric_conversion_contract,
            "evidence_classification": self.evidence_classification,
            "adaptive_authority": self.adaptive_authority,
            "automatic_promotion": self.automatic_promotion,
            "broker_clients_constructed": self.broker_clients_constructed,
            "orders_submitted": self.orders_submitted,
            "runtime_source_authority": self.runtime_source_authority,
        }


@dataclass(frozen=True, slots=True)
class HistoricalEpisodeSet:
    """Evolution episodes plus exact verified source lineage."""

    episodes: tuple[Episode, ...]
    metadata: HistoricalEpisodeMetadata
    sealed_holdout: SealedHistoricalHoldout

    def __post_init__(self) -> None:
        if not self.episodes:
            raise HistoricalEvolutionDataError("historical episode set cannot be empty")
        if any(episode.split == "holdout" for episode in self.episodes):
            raise HistoricalEvolutionDataError(
                "sealed holdout episodes cannot enter population evaluation"
            )
        episode_ids = tuple(item.episode_id for item in self.episodes)
        source_ids = tuple(
            item.episode_id
            for item in self.metadata.sources
            if not item.sealed
        )
        if episode_ids != source_ids or len(set(episode_ids)) != len(episode_ids):
            raise HistoricalEvolutionDataError(
                "episode/source lineage order is inconsistent"
            )
        if (
            any(source.sealed for source in self.metadata.sources)
            or self.metadata.sealed_holdout_commitment_sha256
            != self.sealed_holdout.commitment_sha256
            or self.metadata.inventory_sha256
            != self.sealed_holdout.inventory_sha256
            or self.metadata.holdout_session_dates
            != self.sealed_holdout.session_dates
        ):
            raise HistoricalEvolutionDataError(
                "population dataset exposes holdout lineage or differs from its seal"
            )


def _decimal(value: object, *, field: str, positive: bool = False) -> Decimal:
    if isinstance(value, (bool, float)) or not isinstance(value, (str, int)):
        raise HistoricalEvolutionDataError(
            f"{field} must be an exact decimal string or integer"
        )
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise HistoricalEvolutionDataError(f"{field} is not a decimal") from exc
    if not result.is_finite() or (positive and result <= 0):
        raise HistoricalEvolutionDataError(f"{field} is outside its finite bound")
    return result


def _timestamp(value: object, *, field: str) -> datetime:
    if not isinstance(value, str):
        raise HistoricalEvolutionDataError(f"{field} must be an ISO-8601 string")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        result = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise HistoricalEvolutionDataError(f"{field} is not ISO-8601") from exc
    if result.tzinfo is None:
        raise HistoricalEvolutionDataError(f"{field} must include an offset")
    return result.astimezone(UTC)


def _source_hash(payload: Mapping[str, object], *, field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise HistoricalEvolutionDataError(f"{field} must be a lowercase SHA-256")
    return value


def _binary64(value: Decimal) -> float:
    """Apply the frozen, explicit decimal-to-binary64 conversion contract."""

    return float(value)


def _episode_from_fixture(
    verified: VerifiedFixture,
    *,
    split: SplitName,
) -> tuple[Episode, HistoricalEpisodeSource]:
    loaded: LoadedReplay = load_replay_fixture(verified.path)
    if loaded.fixture_sha256 != verified.fixture_sha256:
        raise HistoricalEvolutionDataError(
            "loaded fixture bytes differ from verified inventory"
        )
    if loaded.engine.expected_feed is not Feed.IEX or any(
        event.feed is not Feed.IEX for event in loaded.events
    ):
        raise HistoricalEvolutionDataError("historical evolution accepts IEX only")
    event_ids = tuple(event.event_id for event in loaded.events)
    if len(event_ids) != len(set(event_ids)):
        raise HistoricalEvolutionDataError("fixture event IDs are duplicated")
    available = tuple(event.available_at for event in loaded.events)
    if available != tuple(sorted(available)):
        raise HistoricalEvolutionDataError(
            "fixture events are not causally chronological"
        )

    try:
        session = loaded.engine.strategy.calendar.require_session(
            verified.session_date
        )
    except Exception as exc:
        raise HistoricalEvolutionDataError(
            "fixture lacks its verified completed official session"
        ) from exc
    if any(
        event.session_id != verified.session_date.isoformat()
        for event in loaded.events
    ):
        raise HistoricalEvolutionDataError(
            "fixture events differ from the verified session date"
        )

    bar_events = tuple(
        event for event in loaded.events if event.event_type == "bar"
    )
    expected_count = int(
        (session.close_utc - session.open_utc).total_seconds()
        // _ONE_MINUTE.total_seconds()
    )
    if len(bar_events) != expected_count:
        raise HistoricalEvolutionDataError(
            "historical bars do not cover the complete official session"
        )

    bars: list[Bar] = []
    source_hashes: list[str] = []
    origins: set[str] = set()
    expected_start = session.open_utc
    prior_available: datetime | None = None
    for index, event in enumerate(bar_events):
        if event.symbol != verified.symbol:
            raise HistoricalEvolutionDataError(
                "historical bar symbol differs from verified inventory"
            )
        payload = event.payload
        start = _timestamp(payload.get("start_at"), field=f"bars[{index}].start_at")
        end = _timestamp(payload.get("end_at"), field=f"bars[{index}].end_at")
        if (
            start != expected_start
            or end - start != _ONE_MINUTE
            or end > session.close_utc
        ):
            raise HistoricalEvolutionDataError(
                "historical bars contain a gap, overlap, or invalid interval"
            )
        if event.available_at < end or (
            prior_available is not None and event.available_at <= prior_available
        ):
            raise HistoricalEvolutionDataError(
                "historical bar availability is noncausal or duplicated"
            )
        if (
            payload.get("availability_assumption_version")
            != AVAILABILITY_ASSUMPTION_VERSION
        ):
            raise HistoricalEvolutionDataError(
                "historical bar availability assumption is not verified"
            )
        raw_origin = payload.get("bar_origin")
        if raw_origin is None:
            event_origin = "legacy_observed"
        elif raw_origin in ("observed", "OBSERVED_PROVIDER_BAR"):
            event_origin = "observed"
        elif raw_origin == "IMPUTED_NO_PROVIDER_BAR":
            event_origin = "imputed"
        else:
            raise HistoricalEvolutionDataError(
                "unknown historical bar origin is forbidden"
            )
        origins.add(event_origin)

        volume_decimal = _decimal(
            payload.get("volume"),
            field=f"bars[{index}].volume",
        )
        if volume_decimal < 0 or volume_decimal != volume_decimal.to_integral_value():
            raise HistoricalEvolutionDataError(
                "historical bar volume must be a non-negative integer"
            )
        source_hashes.append(
            _source_hash(
                payload,
                field="source_record_sha256",
            )
        )
        bars.append(
            Bar(
                observed_at_utc=event.available_at,
                open=_binary64(
                    _decimal(
                        payload.get("open"),
                        field=f"bars[{index}].open",
                        positive=True,
                    )
                ),
                high=_binary64(
                    _decimal(
                        payload.get("high"),
                        field=f"bars[{index}].high",
                        positive=True,
                    )
                ),
                low=_binary64(
                    _decimal(
                        payload.get("low"),
                        field=f"bars[{index}].low",
                        positive=True,
                    )
                ),
                close=_binary64(
                    _decimal(
                        payload.get("close"),
                        field=f"bars[{index}].close",
                        positive=True,
                    )
                ),
                volume=int(volume_decimal),
            )
        )
        expected_start = end
        prior_available = event.available_at

    if expected_start != session.close_utc:
        raise HistoricalEvolutionDataError(
            "historical bars end before the official session close"
        )
    if len(source_hashes) != len(set(source_hashes)):
        raise HistoricalEvolutionDataError(
            "historical source bar hashes are duplicated"
        )
    if origins == {"legacy_observed"}:
        origin: BarOrigin = "legacy_observed"
    elif origins == {"observed"}:
        origin = "observed"
    elif origins == {"observed", "imputed"}:
        origin = "verified_observed_and_imputed"
    else:
        raise HistoricalEvolutionDataError(
            "historical bar origins are mixed, unknown, or imputed-only"
        )
    episode_id = (
        f"hist-{verified.session_date.isoformat()}-"
        f"{verified.symbol.lower()}-{verified.fixture_sha256[:12]}"
    )
    episode = Episode(episode_id=episode_id, split=split, bars=tuple(bars))
    source = HistoricalEpisodeSource(
        episode_id=episode_id,
        split=split,
        session_date=verified.session_date,
        symbol=verified.symbol,
        fixture_path=verified.path,
        fixture_sha256=verified.fixture_sha256,
        capture_manifest_path=verified.manifest_path,
        capture_manifest_sha256=verified.manifest_sha256,
        capture_implementation_sha256=_fixture_contract_details(verified)[1],
        source_bar_record_sha256s=tuple(source_hashes),
        episode_sha256=episode.episode_sha256,
        first_available_at_utc=verified.first_available_at_utc,
        last_available_at_utc=verified.last_available_at_utc,
        bar_origin=origin,
        sealed=split == "holdout",
    )
    return episode, source


def _mapping(value: object, *, field: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise HistoricalEvolutionDataError(f"{field} must be a JSON object")
    return value


def _implementation_compatibility_payload() -> dict[str, object]:
    return {
        "schema_version": "completed_historical_implementation_family_v1",
        "compatible_implementation_contract_sha256s": list(
            COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256S
        ),
        "compatibility_reason": _IMPLEMENTATION_COMPATIBILITY_REASON,
    }


def _fixture_contract_details(
    verified: VerifiedFixture,
) -> tuple[HistoricalContractFingerprints, str]:
    raw = verified.manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != verified.manifest_sha256:
        raise HistoricalEvolutionDataError(
            "capture manifest changed after inventory verification"
        )
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise HistoricalEvolutionDataError(
            "verified capture manifest is no longer strict JSON"
        ) from exc
    root = _mapping(document, field="capture manifest")
    provider = _mapping(root.get("provider"), field="capture provider")
    fixture = _mapping(root.get("fixture"), field="capture fixture")
    availability = _mapping(
        root.get("availability_assumption"),
        field="availability contract",
    )
    feature = _mapping(
        root.get("feature_derivation"),
        field="feature contract",
    )
    calendar = _mapping(root.get("calendar"), field="calendar contract")
    transport = root.get("capture_transport")
    if transport is None:
        implementation = {
            "mode": "legacy_historical_capture",
            "capture_schema_version": root.get("capture_schema_version"),
        }
        exact_implementation_sha256 = content_sha256(implementation)
        implementation_contract_sha256 = exact_implementation_sha256
    else:
        transport_mapping = _mapping(
            transport,
            field="capture implementation",
        )
        exact_implementation_sha256 = transport_mapping.get(
            "implementation_sha256"
        )
        if (
            not isinstance(exact_implementation_sha256, str)
            or _SHA256.fullmatch(exact_implementation_sha256) is None
        ):
            raise HistoricalEvolutionDataError(
                "capture implementation hash is invalid"
            )
        exact_contract_material = {
            "mode": transport_mapping.get("mode"),
        }
        exact_contract_material["implementation_sha256"] = (
            exact_implementation_sha256
        )
        exact_contract_sha256 = content_sha256(exact_contract_material)
        if exact_contract_sha256 in _COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256_SET:
            implementation_contract_sha256 = content_sha256(
                {
                    "mode": transport_mapping.get("mode"),
                    "compatibility": _implementation_compatibility_payload(),
                }
            )
        elif (
            exact_contract_sha256
            in _KNOWN_SINGLETON_IMPLEMENTATION_CONTRACT_SHA256_SET
        ):
            # Known older implementations remain isolated singleton cohorts.
            # They are recognized for deterministic selection, never merged
            # into the explicitly authorized two-member compatibility family.
            implementation_contract_sha256 = exact_contract_sha256
        else:
            raise HistoricalEvolutionDataError(
                "capture implementation contract hash is unknown"
            )
    fingerprints = HistoricalContractFingerprints(
        capture_contract_sha256=content_sha256(
            {
                "schema_version": root.get("schema_version"),
                "capture_schema_version": root.get("capture_schema_version"),
                "artifact_type": root.get("artifact_type"),
                "classification": root.get("classification"),
                "provider_name": provider.get("name"),
                "http_methods": provider.get("http_methods"),
                "bar_adjustment": provider.get("bar_adjustment"),
                "fixture_schema_version": fixture.get("schema_version"),
                "model_id": fixture.get("model_id"),
            }
        ),
        availability_contract_sha256=content_sha256(availability),
        feature_contract_sha256=content_sha256(feature),
        calendar_contract_sha256=content_sha256(
            {
                "calendar_name": calendar.get("calendar_name"),
                "calendar_version": calendar.get("calendar_version"),
                "source": calendar.get("source"),
            }
        ),
        implementation_contract_sha256=implementation_contract_sha256,
    )
    return fingerprints, exact_implementation_sha256


def _contract_fingerprints(
    verified: VerifiedFixture,
) -> HistoricalContractFingerprints:
    return _fixture_contract_details(verified)[0]


def _cohort_contract_key(
    fingerprints: HistoricalContractFingerprints,
) -> tuple[str, str, str, str]:
    """Cross-date identity; calendar exactness is enforced inside each date."""

    return (
        fingerprints.capture_contract_sha256,
        fingerprints.availability_contract_sha256,
        fingerprints.feature_contract_sha256,
        fingerprints.implementation_contract_sha256,
    )


def historical_contract_fingerprint(
    verified: VerifiedFixture,
) -> HistoricalContractFingerprints:
    """Return the exact authoritative contract identity for one fixture.

    The public wrapper intentionally preserves every field used by the
    homogeneous-cohort gate.  Catch-up targeting must never substitute a
    relaxed calendar or implementation identity.
    """

    return _contract_fingerprints(verified)


def historical_catchup_contract_identity(
    fingerprints: HistoricalContractFingerprints,
) -> str:
    """Bind a catch-up decision to every exact capture-contract component."""

    return content_sha256(
        {
            "schema_version": "historical_catchup_capture_contract_v1",
            "contract_fingerprints": fingerprints.to_payload(),
        }
    )


def select_oldest_compatible_three_of_four_gap(
    inventory: FixtureInventory,
    *,
    newest_session_date: date,
    lookback_calendar_days: int,
    terminal_exclusions: Collection[tuple[date, str, str]] = (),
) -> HistoricalFixtureCatchupTarget | None:
    """Select one older one-hole date matching the newest capture contract.

    Selection is deterministic and read-only.  The newest date must already
    contain the exact fixed universe under one authoritative fingerprint.
    Candidate dates must contain exactly three distinct fixed-universe
    symbols under one exact same-date fingerprint and match the newest
    capture, availability, feature, and implementation contracts.  The
    calendar fingerprint is intentionally checked within each session date:
    its provider version may encode that query's date range.  Partial or
    mixed-provenance dates remain excluded from research.
    """

    if (
        isinstance(lookback_calendar_days, bool)
        or not isinstance(lookback_calendar_days, int)
        or lookback_calendar_days < 1
    ):
        raise HistoricalEvolutionDataError(
            "historical catch-up lookback must be a positive integer"
        )
    normalized_exclusions: set[tuple[date, str, str]] = set()
    for value in terminal_exclusions:
        if (
            not isinstance(value, tuple)
            or len(value) != 3
            or not isinstance(value[0], date)
            or value[1] not in REQUIRED_SYMBOLS
            or not isinstance(value[2], str)
            or _SHA256.fullmatch(value[2]) is None
        ):
            raise HistoricalEvolutionDataError(
                "historical catch-up terminal exclusion is invalid"
            )
        normalized_exclusions.add(value)
    by_date: dict[date, list[VerifiedFixture]] = {}
    for fixture in inventory.fixtures:
        by_date.setdefault(fixture.session_date, []).append(fixture)

    newest = by_date.get(newest_session_date, [])
    newest_symbols = tuple(sorted(item.symbol for item in newest))
    if newest_symbols != REQUIRED_SYMBOLS or len(newest) != len(REQUIRED_SYMBOLS):
        return None
    newest_fingerprints = {
        historical_contract_fingerprint(item) for item in newest
    }
    if len(newest_fingerprints) != 1:
        return None
    required_fingerprint = next(iter(newest_fingerprints))
    required_current_contract = (
        required_fingerprint.capture_contract_sha256,
        required_fingerprint.availability_contract_sha256,
        required_fingerprint.feature_contract_sha256,
        required_fingerprint.implementation_contract_sha256,
    )
    oldest_allowed = newest_session_date - timedelta(
        days=lookback_calendar_days
    )
    for candidate_date in sorted(by_date):
        if not (oldest_allowed <= candidate_date < newest_session_date):
            continue
        fixtures = by_date[candidate_date]
        symbols = tuple(sorted(item.symbol for item in fixtures))
        if (
            len(fixtures) != len(REQUIRED_SYMBOLS) - 1
            or len(set(symbols)) != len(symbols)
            or any(symbol not in REQUIRED_SYMBOLS for symbol in symbols)
        ):
            continue
        fingerprints = {
            historical_contract_fingerprint(item) for item in fixtures
        }
        if len(fingerprints) != 1:
            continue
        candidate_fingerprint = next(iter(fingerprints))
        candidate_current_contract = (
            candidate_fingerprint.capture_contract_sha256,
            candidate_fingerprint.availability_contract_sha256,
            candidate_fingerprint.feature_contract_sha256,
            candidate_fingerprint.implementation_contract_sha256,
        )
        if candidate_current_contract != required_current_contract:
            continue
        missing = tuple(
            symbol for symbol in REQUIRED_SYMBOLS if symbol not in symbols
        )
        if len(missing) != 1:
            continue
        contract_identity = historical_catchup_contract_identity(
            candidate_fingerprint
        )
        target = HistoricalFixtureCatchupTarget(
            candidate_date,
            missing[0],
            contract_identity,
        )
        if target.exclusion_key in normalized_exclusions:
            continue
        return target
    return None


def _bar_record_hash_sequence_digest(verified: VerifiedFixture) -> str:
    raw = verified.manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != verified.manifest_sha256:
        raise HistoricalEvolutionDataError(
            "capture manifest changed after inventory verification"
        )
    try:
        root = _mapping(
            json.loads(raw.decode("utf-8")),
            field="capture manifest",
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise HistoricalEvolutionDataError(
            "verified capture manifest is no longer strict JSON"
        ) from exc
    source_events = _mapping(
        root.get("source_events"),
        field="source events",
    )
    bars = _mapping(source_events.get("bars"), field="source bars")
    digest = bars.get("record_hashes_sha256")
    if not isinstance(digest, str) or _SHA256.fullmatch(digest) is None:
        raise HistoricalEvolutionDataError(
            "source bar hash-sequence digest is invalid"
        )
    return digest


def _automatic_split_by_date(
    inventory: FixtureInventory,
) -> tuple[
    tuple[date, ...],
    tuple[date, ...],
    tuple[date, ...],
    tuple[date, ...],
    tuple[date, ...],
    Mapping[date, SplitName],
    Mapping[date, PartitionRole],
    tuple[HistoricalDateBlock, ...],
    HistoricalContractFingerprints,
]:
    by_date: dict[date, list[VerifiedFixture]] = {}
    for fixture in inventory.fixtures:
        by_date.setdefault(fixture.session_date, []).append(fixture)
    session_dates = tuple(sorted(by_date))
    if len(session_dates) < MINIMUM_COMPLETE_DATE_BLOCKS:
        raise HistoricalEvolutionDataError(
            "RESEARCH_BLOCKED: minimum complete date-block evidence is unavailable"
        )
    date_fingerprints: dict[date, HistoricalContractFingerprints] = {}
    fixture_implementations: dict[tuple[date, str], str] = {}
    for session_date, fixtures in by_date.items():
        symbols = tuple(sorted(item.symbol for item in fixtures))
        if (
            len(fixtures) < MINIMUM_DATE_BLOCK_SYMBOLS
            or len(fixtures) > len(REQUIRED_SYMBOLS)
            or len(set(symbols)) != len(symbols)
            or any(symbol not in REQUIRED_SYMBOLS for symbol in symbols)
        ):
            raise HistoricalEvolutionDataError(
                "RESEARCH_BLOCKED: invalid fixed-universe date block "
                f"{session_date.isoformat()}"
            )
        fingerprints: set[HistoricalContractFingerprints] = set()
        for fixture in fixtures:
            fingerprints_for_fixture, exact_implementation = (
                _fixture_contract_details(fixture)
            )
            fingerprints.add(fingerprints_for_fixture)
            fixture_implementations[fixture.key] = exact_implementation
        if len(fingerprints) != 1:
            raise HistoricalEvolutionDataError(
                "RESEARCH_BLOCKED: same-date historical capture contracts "
                f"are not exact for {session_date.isoformat()}"
            )
        date_fingerprints[session_date] = next(iter(fingerprints))

    cohort_keys = {
        _cohort_contract_key(fingerprints)
        for fingerprints in date_fingerprints.values()
    }
    if len(cohort_keys) != 1:
        raise HistoricalEvolutionDataError(
            "RESEARCH_BLOCKED: historical capture contracts are not compatible"
        )
    first_fingerprints = date_fingerprints[session_dates[0]]
    cohort_fingerprints = HistoricalContractFingerprints(
        capture_contract_sha256=first_fingerprints.capture_contract_sha256,
        availability_contract_sha256=(
            first_fingerprints.availability_contract_sha256
        ),
        feature_contract_sha256=first_fingerprints.feature_contract_sha256,
        calendar_contract_sha256=content_sha256(
            {
                "schema_version": "calendar_exact_within_date_cohort_v1",
                "calendar_contracts_by_session_date": [
                    {
                        "session_date": session_date.isoformat(),
                        "calendar_contract_sha256": date_fingerprints[
                            session_date
                        ].calendar_contract_sha256,
                    }
                    for session_date in session_dates
                ],
            }
        ),
        implementation_contract_sha256=(
            first_fingerprints.implementation_contract_sha256
        ),
    )

    train_end = len(session_dates) * 60 // 100
    validation_end = len(session_dates) * 80 // 100
    raw_train = session_dates[:train_end]
    raw_validation = session_dates[train_end:validation_end]
    raw_holdout = session_dates[validation_end:]
    if not raw_train or not raw_validation or not raw_holdout:
        raise HistoricalEvolutionDataError(
            "RESEARCH_BLOCKED: fixed floor boundaries produced an empty partition"
        )
    train = raw_train[:-1]
    purge = raw_train[-1:]
    validation = raw_validation
    embargo = raw_holdout[:1]
    holdout = raw_holdout[1:]
    if (
        len(train) < MINIMUM_TRAIN_DATE_BLOCKS
        or len(validation) < MINIMUM_VALIDATION_DATE_BLOCKS
        or len(holdout) < MINIMUM_HOLDOUT_DATE_BLOCKS
        or len(purge) != 1
        or len(embargo) != 1
    ):
        raise HistoricalEvolutionDataError(
            "RESEARCH_BLOCKED: fixed split, purge, embargo, or minimum evidence failed"
        )

    assignments: dict[date, SplitName] = {}
    assignments.update((value, "train") for value in train)
    assignments.update((value, "validation") for value in validation)
    assignments.update((value, "holdout") for value in holdout)
    roles: dict[date, PartitionRole] = dict(assignments)
    roles.update((value, "purge") for value in purge)
    roles.update((value, "embargo") for value in embargo)
    date_blocks: list[HistoricalDateBlock] = []
    for session_date in session_dates:
        fixtures = sorted(by_date[session_date], key=lambda item: item.symbol)
        date_blocks.append(
            HistoricalDateBlock(
                session_date=session_date,
                role=roles[session_date],
                symbols=tuple(item.symbol for item in fixtures),
                fixture_sha256s=tuple(
                    item.fixture_sha256 for item in fixtures
                ),
                capture_manifest_sha256s=tuple(
                    item.manifest_sha256 for item in fixtures
                ),
                source_bar_record_hashes_sha256s=tuple(
                    _bar_record_hash_sequence_digest(item)
                    for item in fixtures
                ),
                calendar_contract_sha256=date_fingerprints[
                    session_date
                ].calendar_contract_sha256,
                capture_implementation_sha256s=tuple(
                    fixture_implementations[item.key] for item in fixtures
                ),
            )
        )
    return (
        train,
        purge,
        validation,
        embargo,
        holdout,
        assignments,
        roles,
        tuple(date_blocks),
        cohort_fingerprints,
    )


def select_compatible_complete_fixture_library(
    inventory: FixtureInventory,
) -> FixtureInventory:
    """Select the largest deterministic homogeneous complete-date cohort."""

    if not inventory.fixtures:
        return fixture_inventory_from_verified(())
    complete = complete_session_fixture_inventory(
        inventory,
        through_session_date=max(item.session_date for item in inventory.fixtures),
    )
    by_date: dict[date, list[VerifiedFixture]] = {}
    for fixture in complete.fixtures:
        by_date.setdefault(fixture.session_date, []).append(fixture)
    by_contract: dict[tuple[str, str, str, str], list[VerifiedFixture]] = {}
    contract_dates: dict[tuple[str, str, str, str], set[date]] = {}
    for session_date, fixtures in by_date.items():
        fingerprints = {_contract_fingerprints(item) for item in fixtures}
        if len(fingerprints) != 1:
            continue
        contract_key = _cohort_contract_key(next(iter(fingerprints)))
        by_contract.setdefault(contract_key, []).extend(fixtures)
        contract_dates.setdefault(contract_key, set()).add(session_date)
    if not by_contract:
        return fixture_inventory_from_verified(())
    selected = max(
        by_contract,
        key=lambda contract_key: (
            len(contract_dates[contract_key]),
            max(contract_dates[contract_key]),
            content_sha256({"cohort_contract_key": contract_key}),
        ),
    )
    return fixture_inventory_from_verified(tuple(by_contract[selected]))


def _sealed_holdout_from_inventory(
    inventory: FixtureInventory,
    holdout_dates: tuple[date, ...],
) -> SealedHistoricalHoldout:
    """Commit to holdout sources without constructing Episodes or Bars."""

    if (
        not holdout_dates
        or holdout_dates != tuple(sorted(set(holdout_dates)))
    ):
        raise HistoricalEvolutionDataError(
            "sealed holdout dates must be nonempty, sorted, and unique"
        )
    holdout_date_set = set(holdout_dates)
    verified = tuple(
        sorted(
            (
                item
                for item in inventory.fixtures
                if item.session_date in holdout_date_set
            ),
            key=lambda item: (
                item.session_date,
                item.symbol,
                item.fixture_sha256,
                item.manifest_sha256,
            ),
        )
    )
    by_date: dict[date, list[VerifiedFixture]] = {}
    for item in verified:
        by_date.setdefault(item.session_date, []).append(item)
    if tuple(sorted(by_date)) != holdout_dates:
        raise HistoricalEvolutionDataError(
            "sealed holdout date-block source set is incomplete"
        )
    for session_date in holdout_dates:
        items = by_date[session_date]
        symbols = tuple(item.symbol for item in items)
        if (
            symbols != tuple(sorted(symbols))
            or len(items) < MINIMUM_DATE_BLOCK_SYMBOLS
            or len(items) > len(REQUIRED_SYMBOLS)
            or len(set(symbols)) != len(symbols)
            or any(symbol not in REQUIRED_SYMBOLS for symbol in symbols)
        ):
            raise HistoricalEvolutionDataError(
                "sealed holdout source block is not a valid fixed-universe subset"
            )

    implementation_sha256s = tuple(
        _fixture_contract_details(item)[1] for item in verified
    )

    episode_ids = tuple(
        f"hist-{item.session_date.isoformat()}-"
        f"{item.symbol.lower()}-{item.fixture_sha256[:12]}"
        for item in verified
    )
    episode_source_commitments = tuple(
        content_sha256(
            {
                "schema_version": "sealed_episode_source_commitment_v1",
                "episode_id": episode_id,
                "session_date": item.session_date.isoformat(),
                "symbol": item.symbol,
                "fixture_sha256": item.fixture_sha256,
                "capture_manifest_sha256": item.manifest_sha256,
                "capture_implementation_sha256": implementation_sha256,
            }
        )
        for episode_id, item, implementation_sha256 in zip(
            episode_ids,
            verified,
            implementation_sha256s,
        )
    )
    payload = {
        "state": "SEALED_UNTIL_EXPERIMENT_CLOSE",
        "inventory_sha256": inventory.inventory_sha256,
        "split_policy_version": HISTORICAL_SPLIT_POLICY_VERSION,
        "session_dates": [value.isoformat() for value in holdout_dates],
        "episode_ids": list(episode_ids),
        "episode_sha256s": list(episode_source_commitments),
        "fixture_sha256s": [item.fixture_sha256 for item in verified],
        "capture_manifest_sha256s": [
            item.manifest_sha256 for item in verified
        ],
        "capture_implementation_sha256s": list(implementation_sha256s),
    }
    return SealedHistoricalHoldout(
        inventory_sha256=inventory.inventory_sha256,
        split_policy_version=HISTORICAL_SPLIT_POLICY_VERSION,
        session_dates=holdout_dates,
        episode_ids=episode_ids,
        episode_sha256s=episode_source_commitments,
        fixture_sha256s=tuple(item.fixture_sha256 for item in verified),
        capture_manifest_sha256s=tuple(
            item.manifest_sha256 for item in verified
        ),
        capture_implementation_sha256s=implementation_sha256s,
        commitment_sha256=content_sha256(payload),
    )


def load_verified_historical_episodes(
    fixture_root: Path,
    *,
    as_of_utc: datetime,
    library_only: bool = False,
) -> HistoricalEpisodeSet:
    """Load completed immutable IEX capture pairs into leakage-free episodes."""

    if not isinstance(as_of_utc, datetime) or as_of_utc.tzinfo is None:
        raise HistoricalEvolutionDataError("as_of_utc must be timezone-aware")
    cutoff = as_of_utc.astimezone(UTC)
    if not isinstance(library_only, bool):
        raise HistoricalEvolutionDataError("library_only must be boolean")
    try:
        inventory = discover_completed_iex_fixtures(
            fixture_root,
            as_of_utc=cutoff,
        )
    except (AutomatedResearchError, OSError, ReplayError, ValueError) as exc:
        raise HistoricalEvolutionDataError(
            "historical fixture/manifest verification failed"
        ) from exc
    # Both standard and fallback scheduled paths must select one compatible
    # complete library.  Standard inventories may retain older immutable
    # singleton cohorts alongside the authorized multi-date family.
    inventory = select_compatible_complete_fixture_library(inventory)
    if not inventory.fixtures:
        raise HistoricalEvolutionDataError(
            "no completed verified IEX fixture/manifest pairs are available"
        )
    (
        train_dates,
        purge_dates,
        validation_dates,
        embargo_dates,
        holdout_dates,
        assignments,
        roles,
        date_blocks,
        contract_fingerprints,
    ) = _automatic_split_by_date(
        inventory,
    )

    episodes: list[Episode] = []
    sources: list[HistoricalEpisodeSource] = []
    try:
        ordered = sorted(
            inventory.fixtures,
            key=lambda item: (
                item.session_date,
                item.symbol,
                item.fixture_sha256,
            ),
        )
        for verified in ordered:
            role = roles[verified.session_date]
            if role in ("purge", "embargo", "holdout"):
                continue
            selected_split = assignments[verified.session_date]
            episode, source = _episode_from_fixture(
                verified,
                split=selected_split,
            )
            episodes.append(episode)
            sources.append(source)
    except (OSError, ReplayError, ValueError) as exc:
        if isinstance(exc, HistoricalEvolutionDataError):
            raise
        raise HistoricalEvolutionDataError(
            "verified historical fixture could not become an episode"
        ) from exc

    sealed_holdout = _sealed_holdout_from_inventory(
        inventory,
        holdout_dates,
    )
    metadata_arguments: dict[str, object] = {
        "schema_version": "historical_evolution_dataset_manifest_v1",
        "as_of_utc": cutoff.isoformat().replace("+00:00", "Z"),
        "inventory_sha256": inventory.inventory_sha256,
        "strategy_contract_sha256": inventory.strategy_contract_sha256,
        "sealed_holdout_commitment_sha256": (
            sealed_holdout.commitment_sha256
        ),
        "split_policy_version": HISTORICAL_SPLIT_POLICY_VERSION,
        "split_boundary_contract": {
            "train_end_index": "floor(unique_date_count*60/100)",
            "validation_end_index": "floor(unique_date_count*80/100)",
            "boundary_movement": "FORBIDDEN",
            "purge_date_blocks": 1,
            "embargo_date_blocks": 1,
            "minimum_complete_date_blocks": MINIMUM_COMPLETE_DATE_BLOCKS,
            "minimum_train_date_blocks": MINIMUM_TRAIN_DATE_BLOCKS,
            "minimum_validation_date_blocks": MINIMUM_VALIDATION_DATE_BLOCKS,
            "minimum_holdout_date_blocks": MINIMUM_HOLDOUT_DATE_BLOCKS,
            "minimum_symbols_per_date_block": MINIMUM_DATE_BLOCK_SYMBOLS,
        },
        "capture_implementation_compatibility": (
            _implementation_compatibility_payload()
        ),
        "contract_fingerprints": contract_fingerprints.to_payload(),
        "date_blocks": [block.to_payload() for block in date_blocks],
        "train_session_dates": [value.isoformat() for value in train_dates],
        "purge_session_dates": [value.isoformat() for value in purge_dates],
        "validation_session_dates": [
            value.isoformat() for value in validation_dates
        ],
        "embargo_session_dates": [
            value.isoformat() for value in embargo_dates
        ],
        "holdout_session_dates": [value.isoformat() for value in holdout_dates],
        "sources": [source.to_manifest_payload() for source in sources],
        "numeric_conversion_contract": NUMERIC_CONVERSION_CONTRACT,
        "evidence_classification": (
            "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM"
        ),
        "adaptive_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
        "runtime_source_authority": "NONE",
    }
    metadata = HistoricalEpisodeMetadata(
        as_of_utc=cutoff,
        inventory_sha256=inventory.inventory_sha256,
        strategy_contract_sha256=inventory.strategy_contract_sha256,
        dataset_manifest_sha256=content_sha256(metadata_arguments),
        sealed_holdout_commitment_sha256=sealed_holdout.commitment_sha256,
        split_policy_version=HISTORICAL_SPLIT_POLICY_VERSION,
        contract_fingerprints=contract_fingerprints,
        date_blocks=date_blocks,
        train_session_dates=train_dates,
        purge_session_dates=purge_dates,
        validation_session_dates=validation_dates,
        embargo_session_dates=embargo_dates,
        holdout_session_dates=holdout_dates,
        sources=tuple(sources),
    )
    return HistoricalEpisodeSet(
        tuple(episodes),
        metadata,
        sealed_holdout,
    )


__all__ = [
    "COMPATIBLE_CAPTURE_IMPLEMENTATION_SHA256S",
    "HISTORICAL_SPLIT_POLICY_VERSION",
    "HistoricalContractFingerprints",
    "HistoricalDateBlock",
    "HistoricalEpisodeMetadata",
    "HistoricalEpisodeSet",
    "HistoricalEpisodeSource",
    "HistoricalEvolutionDataError",
    "HistoricalFixtureCatchupTarget",
    "MINIMUM_DATE_BLOCK_SYMBOLS",
    "NUMERIC_CONVERSION_CONTRACT",
    "SealedHistoricalHoldout",
    "historical_contract_fingerprint",
    "historical_catchup_contract_identity",
    "load_verified_historical_episodes",
    "select_compatible_complete_fixture_library",
    "select_oldest_compatible_three_of_four_gap",
]
