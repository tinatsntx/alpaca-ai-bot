"""Leakage-safe, bounded research and continual-learning primitives.

This module has no broker imports or credentials.  It consumes immutable
candidate/market records, finalizes labels only after their declared horizon,
builds content-addressed datasets from an explicit all-candidate population,
and keeps an append-only trial ledger.  Drift output is intentionally limited
to observation, a new research job, or quarantine; it cannot promote a model
or change risk.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
import json
import os
from pathlib import Path
import re
import threading
from types import MappingProxyType
from typing import Any, Callable, Mapping, Sequence

from .dataset import (
    CorporateAction,
    DatasetManifest,
    LabelWindow,
    PurgeEmbargoPolicy,
)
from .domain import (
    OrderSide,
    TradeCandidate,
    canonical_json,
    finite_decimal,
    require_identifier,
    require_symbol,
    require_utc,
    stable_digest,
)


LEARNING_SCHEMA_VERSION = "learning-v1"
MAX_TRIALS_PER_CYCLE = 8
MAX_TRAINABLE_MODEL_FAMILIES_PER_CYCLE = 2
MAX_PROMOTION_CANDIDATES_PER_STRATEGY_CYCLE = 1
ALLOWED_MODEL_FAMILIES = frozenset(
    {"no_model", "logistic_regression", "bounded_tree"}
)
ALL_CANDIDATES_POPULATION = "all_eligible_and_rejected_candidates"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class LearningError(RuntimeError):
    """Base class for fail-closed research-plane errors."""


class LeakageRejected(LearningError):
    """Raised when timing, population, or label provenance is non-causal."""


class ImmutableRecordConflict(LearningError):
    """Raised when an append would overwrite immutable research truth."""


class TrialBudgetExceeded(LearningError):
    """Raised before training when a cycle exceeds a fixed policy ceiling."""


class TrialOrderViolation(LearningError):
    """Raised when metrics are recorded before a trial registration."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _sha256(value: Any) -> str:
    import hashlib

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _strict_sha256(value: str, name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise ValueError(f"{name} must be a lowercase SHA-256 hex digest")
    return value


class CandidateDisposition(str, Enum):
    ELIGIBLE = "eligible"
    REJECTED = "rejected"


@dataclass(frozen=True, slots=True)
class CandidateCapture:
    """A journal projection that retains submitted and counterfactual setups."""

    candidate_id: str
    symbol: str
    disposition: CandidateDisposition
    decision_at_utc: datetime
    feature_available_at_utc: datetime
    feature_values: tuple[tuple[str, Decimal], ...]
    rejection_reason_codes: tuple[str, ...] = ()
    submitted: bool = False
    champion_score: Decimal | None = None
    challenger_score: Decimal | None = None
    source_event_hashes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "candidate_id", require_identifier(self.candidate_id, "candidate_id")
        )
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "disposition", CandidateDisposition(self.disposition))
        decision = require_utc(self.decision_at_utc, "decision_at_utc")
        available = require_utc(
            self.feature_available_at_utc, "feature_available_at_utc"
        )
        if available > decision:
            raise LeakageRejected("features were not available at candidate decision time")
        object.__setattr__(self, "decision_at_utc", decision)
        object.__setattr__(self, "feature_available_at_utc", available)
        names: set[str] = set()
        normalized: list[tuple[str, Decimal]] = []
        for name, value in self.feature_values:
            require_identifier(name, "feature_name")
            if name in names:
                raise ValueError("feature names must be unique")
            names.add(name)
            normalized.append((name, finite_decimal(value, f"feature:{name}")))
        object.__setattr__(self, "feature_values", tuple(sorted(normalized)))
        reasons = tuple(
            require_identifier(value, "rejection_reason_code")
            for value in self.rejection_reason_codes
        )
        if self.disposition is CandidateDisposition.REJECTED and not reasons:
            raise ValueError("rejected candidates require a reason code")
        object.__setattr__(self, "rejection_reason_codes", reasons)
        for name in ("champion_score", "challenger_score"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, finite_decimal(value, name))
        hashes = tuple(_strict_sha256(item, "source_event_hash") for item in self.source_event_hashes)
        object.__setattr__(self, "source_event_hashes", hashes)

    def to_dict(self) -> dict[str, object]:
        return {
            "candidate_id": self.candidate_id,
            "symbol": self.symbol,
            "disposition": self.disposition.value,
            "decision_at_utc": self.decision_at_utc,
            "feature_available_at_utc": self.feature_available_at_utc,
            "feature_values": self.feature_values,
            "rejection_reason_codes": self.rejection_reason_codes,
            "submitted": self.submitted,
            "champion_score": self.champion_score,
            "challenger_score": self.challenger_score,
            "source_event_hashes": self.source_event_hashes,
        }


@dataclass(frozen=True, slots=True)
class LabelSpec:
    version: str
    horizon: timedelta
    positive_net_return_threshold: Decimal
    shadow_cost_scenario: str
    round_trip_cost_bps: Decimal

    def __post_init__(self) -> None:
        object.__setattr__(self, "version", require_identifier(self.version, "version"))
        if not timedelta(0) < self.horizon <= timedelta(days=5):
            raise ValueError("label horizon must be positive and at most five days")
        object.__setattr__(
            self,
            "positive_net_return_threshold",
            finite_decimal(
                self.positive_net_return_threshold,
                "positive_net_return_threshold",
            ),
        )
        object.__setattr__(
            self,
            "shadow_cost_scenario",
            require_identifier(self.shadow_cost_scenario, "shadow_cost_scenario"),
        )
        cost = finite_decimal(
            self.round_trip_cost_bps, "round_trip_cost_bps", nonnegative=True
        )
        if cost > Decimal("1000"):
            raise ValueError("round_trip_cost_bps exceeds the research bound")
        object.__setattr__(self, "round_trip_cost_bps", cost)


@dataclass(frozen=True, slots=True)
class ImmutableOutcomePath:
    """Finalized market-data outcome; paper fills are not accepted here."""

    entry_at_utc: datetime
    exit_at_utc: datetime
    available_at_utc: datetime
    finalized_at_utc: datetime
    entry_price: Decimal
    exit_price: Decimal
    minimum_price: Decimal
    maximum_price: Decimal
    feed: str
    raw_event_hashes: tuple[str, ...]
    corrections_resolved: bool = True
    source: str = "immutable_market_data"

    def __post_init__(self) -> None:
        if self.source != "immutable_market_data":
            raise LeakageRejected("alpha labels must come from immutable market data")
        entry_at = require_utc(self.entry_at_utc, "entry_at_utc")
        exit_at = require_utc(self.exit_at_utc, "exit_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        finalized = require_utc(self.finalized_at_utc, "finalized_at_utc")
        if not entry_at < exit_at <= available <= finalized:
            raise LeakageRejected("outcome timestamps are not causal/finalized")
        object.__setattr__(self, "entry_at_utc", entry_at)
        object.__setattr__(self, "exit_at_utc", exit_at)
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(self, "finalized_at_utc", finalized)
        for name in ("entry_price", "exit_price", "minimum_price", "maximum_price"):
            object.__setattr__(
                self, name, finite_decimal(getattr(self, name), name, positive=True)
            )
        if self.minimum_price > min(self.entry_price, self.exit_price):
            raise ValueError("minimum_price is inconsistent with entry/exit")
        if self.maximum_price < max(self.entry_price, self.exit_price):
            raise ValueError("maximum_price is inconsistent with entry/exit")
        object.__setattr__(self, "feed", require_identifier(self.feed, "feed"))
        if not self.raw_event_hashes:
            raise ValueError("outcome requires immutable raw event hashes")
        object.__setattr__(
            self,
            "raw_event_hashes",
            tuple(_strict_sha256(value, "raw_event_hash") for value in self.raw_event_hashes),
        )


@dataclass(frozen=True, slots=True)
class EconomicLabel:
    label_id: str
    candidate_id: str
    label_spec_version: str
    label_horizon_seconds: int
    label_matures_at: datetime
    shadow_cost_scenario: str
    entry_price_assumption: Decimal
    exit_price_assumption: Decimal
    net_return: Decimal
    mae: Decimal
    mfe: Decimal
    label: int
    finalized_at: datetime
    correction_status: str
    feed: str
    raw_event_hashes: tuple[str, ...]
    supersedes_label_id: str | None = None
    source: str = "immutable_market_data"
    schema_version: str = LEARNING_SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in (
            "label_id",
            "candidate_id",
            "label_spec_version",
            "shadow_cost_scenario",
            "correction_status",
            "feed",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        if self.source != "immutable_market_data":
            raise LeakageRejected("paper fills and model predictions cannot be alpha labels")
        if self.correction_status not in {"clean", "corrected"}:
            raise ValueError("correction_status must be clean or corrected")
        if self.correction_status == "clean" and self.supersedes_label_id is not None:
            raise ValueError("a clean label cannot supersede another label")
        if self.correction_status == "corrected" and self.supersedes_label_id is None:
            raise ValueError("a corrected label must identify the superseded label")
        if self.label_horizon_seconds <= 0:
            raise ValueError("label_horizon_seconds must be positive")
        maturity = require_utc(self.label_matures_at, "label_matures_at")
        finalized = require_utc(self.finalized_at, "finalized_at")
        if finalized < maturity:
            raise LeakageRejected("label was finalized before its horizon matured")
        object.__setattr__(self, "label_matures_at", maturity)
        object.__setattr__(self, "finalized_at", finalized)
        for name in (
            "entry_price_assumption",
            "exit_price_assumption",
            "net_return",
            "mae",
            "mfe",
        ):
            kwargs = {"positive": True} if name.endswith("price_assumption") else {}
            object.__setattr__(self, name, finite_decimal(getattr(self, name), name, **kwargs))
        if self.label not in (0, 1):
            raise ValueError("label must be binary")
        object.__setattr__(
            self,
            "raw_event_hashes",
            tuple(_strict_sha256(value, "raw_event_hash") for value in self.raw_event_hashes),
        )
        if self.supersedes_label_id is not None:
            object.__setattr__(
                self,
                "supersedes_label_id",
                require_identifier(self.supersedes_label_id, "supersedes_label_id"),
            )

    def to_dict(self) -> dict[str, object]:
        return {
            "label_id": self.label_id,
            "candidate_id": self.candidate_id,
            "label_spec_version": self.label_spec_version,
            "label_horizon_seconds": self.label_horizon_seconds,
            "label_matures_at": self.label_matures_at,
            "shadow_cost_scenario": self.shadow_cost_scenario,
            "entry_price_assumption": self.entry_price_assumption,
            "exit_price_assumption": self.exit_price_assumption,
            "net_return": self.net_return,
            "mae": self.mae,
            "mfe": self.mfe,
            "label": self.label,
            "finalized_at": self.finalized_at,
            "correction_status": self.correction_status,
            "feed": self.feed,
            "raw_event_hashes": self.raw_event_hashes,
            "supersedes_label_id": self.supersedes_label_id,
            "source": self.source,
            "schema_version": self.schema_version,
        }


class LabelFinalizer:
    """Finalize a pre-registered economic label after its horizon expires."""

    def finalize(
        self,
        candidate: TradeCandidate,
        outcome: ImmutableOutcomePath,
        spec: LabelSpec,
        *,
        now_utc: datetime,
        correction_status: str = "clean",
        supersedes_label_id: str | None = None,
    ) -> EconomicLabel:
        now = require_utc(now_utc, "now_utc")
        maturity = candidate.available_at_utc + spec.horizon
        if now < maturity or outcome.finalized_at_utc > now:
            raise LeakageRejected("label horizon/data finalization has not completed")
        if not outcome.corrections_resolved:
            raise LeakageRejected("unresolved market-data corrections block labeling")
        if outcome.entry_at_utc < candidate.available_at_utc:
            raise LeakageRejected("label entry precedes candidate availability")
        if outcome.exit_at_utc < maturity:
            raise LeakageRejected("outcome path does not cover the full label horizon")
        if candidate.label_horizon is not None and candidate.label_horizon != spec.horizon:
            raise LeakageRejected("candidate and label-spec horizons differ")

        gross = (outcome.exit_price - outcome.entry_price) / outcome.entry_price
        mae = (outcome.minimum_price - outcome.entry_price) / outcome.entry_price
        mfe = (outcome.maximum_price - outcome.entry_price) / outcome.entry_price
        if candidate.side is OrderSide.SELL:
            gross, mae, mfe = -gross, -mfe, -mae
        net = gross - (spec.round_trip_cost_bps / Decimal("10000"))
        label = int(net > spec.positive_net_return_threshold)
        identity = {
            "candidate": candidate.stable_id,
            "spec": spec.version,
            "raw": outcome.raw_event_hashes,
            "finalized": outcome.finalized_at_utc,
            "correction": correction_status,
            "supersedes": supersedes_label_id,
        }
        return EconomicLabel(
            label_id="label_" + stable_digest(identity, 24),
            candidate_id=candidate.stable_id,
            label_spec_version=spec.version,
            label_horizon_seconds=int(spec.horizon.total_seconds()),
            label_matures_at=maturity,
            shadow_cost_scenario=spec.shadow_cost_scenario,
            entry_price_assumption=outcome.entry_price,
            exit_price_assumption=outcome.exit_price,
            net_return=net,
            mae=mae,
            mfe=mfe,
            label=label,
            finalized_at=outcome.finalized_at_utc,
            correction_status=correction_status,
            feed=outcome.feed,
            raw_event_hashes=outcome.raw_event_hashes,
            supersedes_label_id=supersedes_label_id,
        )


class ImmutableLabelStore:
    """Append-only JSONL store; historical labels are never overwritten."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def _records(self) -> list[dict[str, object]]:
        if not self.path.exists():
            return []
        records: list[dict[str, object]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ImmutableRecordConflict("label store contains a non-object record")
                records.append(value)
        return records

    def append(self, label: EconomicLabel) -> bool:
        encoded = canonical_json(label.to_dict())
        with self._lock:
            records = self._records()
            by_id = {str(item["label_id"]): item for item in records}
            if label.label_id in by_id:
                if canonical_json(by_id[label.label_id]) == encoded:
                    return False
                raise ImmutableRecordConflict("an immutable label ID cannot be overwritten")
            same_key = [
                item
                for item in records
                if item.get("candidate_id") == label.candidate_id
                and item.get("label_spec_version") == label.label_spec_version
            ]
            if same_key:
                current = str(same_key[-1]["label_id"])
                if label.supersedes_label_id != current:
                    raise ImmutableRecordConflict(
                        "a corrected label must explicitly supersede the current label"
                    )
            elif label.supersedes_label_id is not None:
                raise ImmutableRecordConflict("superseded label does not exist")
            self._append_line(encoded)
        return True

    def _append_line(self, encoded: str) -> None:
        descriptor = os.open(
            self.path,
            os.O_APPEND | os.O_CREAT | os.O_WRONLY,
            0o600,
        )
        try:
            os.write(descriptor, (encoded + "\n").encode("utf-8"))
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


@dataclass(frozen=True, slots=True)
class DatasetSnapshot:
    """Learning projection over the canonical point-in-time dataset manifest."""

    manifest: DatasetManifest
    feature_schema: tuple[str, ...]
    population_policy: str
    captures: tuple[CandidateCapture, ...]
    labels: tuple[EconomicLabel, ...]
    fingerprint_sha256: str

    def purged_training_candidate_ids(
        self,
        training_candidate_ids: Sequence[str],
        validation_candidate_ids: Sequence[str],
    ) -> tuple[str, ...]:
        """Apply the canonical label-overlap purge and embargo policy.

        A caller cannot merely record purge durations in the manifest and then
        train on the unfiltered population.  Unknown, unlabeled, or overlapping
        split membership fails closed.
        """

        training_ids = tuple(training_candidate_ids)
        validation_ids = tuple(validation_candidate_ids)
        if len(training_ids) != len(set(training_ids)) or len(validation_ids) != len(
            set(validation_ids)
        ):
            raise LeakageRejected("split candidate IDs must be unique")
        if set(training_ids).intersection(validation_ids):
            raise LeakageRejected("training and validation membership must be disjoint")
        captures = {item.candidate_id: item for item in self.captures}
        labels = {item.candidate_id: item for item in self.labels}
        requested = set(training_ids).union(validation_ids)
        if requested.difference(captures) or requested.difference(labels):
            raise LeakageRejected("split membership requires captured, mature labels")

        def window(candidate_id: str) -> LabelWindow:
            capture = captures[candidate_id]
            label = labels[candidate_id]
            return LabelWindow(
                example_id=candidate_id,
                feature_at_utc=capture.feature_available_at_utc,
                label_start_utc=capture.decision_at_utc,
                label_end_utc=label.label_matures_at,
            )

        training_windows = tuple(window(candidate_id) for candidate_id in training_ids)
        validation_windows = tuple(window(candidate_id) for candidate_id in validation_ids)
        policy = PurgeEmbargoPolicy(
            self.manifest.purge_before,
            self.manifest.embargo_after,
        )
        kept = policy.filter_training(training_windows, validation_windows)
        return tuple(item.example_id for item in kept)


class DatasetBuilder:
    """Create an immutable, point-in-time dataset snapshot."""

    def build(
        self,
        *,
        captures: Sequence[CandidateCapture],
        labels: Sequence[EconomicLabel],
        source: str,
        feed: str,
        calendar_name: str,
        calendar_version: str,
        calendar_hash: str,
        normalization_version: str,
        feature_set_version: str,
        label_spec_version: str,
        corporate_actions: Sequence[CorporateAction],
        corporate_action_policy: str,
        universe_hash: str,
        missing_data_hash: str,
        correction_log_hash: str,
        code_hash: str,
        dependency_hash: str,
        purge_before: timedelta,
        embargo_after: timedelta,
        missing_data_clean: bool,
        corrections_resolved: bool,
        created_at_utc: datetime,
        population_policy: str,
        sentiment_dataset_version: str | None = None,
    ) -> DatasetSnapshot:
        if population_policy != ALL_CANDIDATES_POPULATION:
            raise LeakageRejected("executed-only or filtered candidate datasets are forbidden")
        if not captures:
            raise ValueError("dataset cannot be empty")
        if not labels:
            raise ValueError("training dataset requires finalized economic labels")
        if not missing_data_clean or not corrections_resolved:
            raise LeakageRejected("incomplete sessions or unresolved corrections are forbidden")
        created = require_utc(created_at_utc, "created_at_utc")
        capture_ids = [item.candidate_id for item in captures]
        if len(set(capture_ids)) != len(capture_ids):
            raise ValueError("candidate captures must be unique")
        schema = tuple(name for name, _ in captures[0].feature_values)
        if not schema:
            raise ValueError("feature schema cannot be empty")
        if any(tuple(name for name, _ in item.feature_values) != schema for item in captures):
            raise LeakageRejected("silent feature schema changes are forbidden")
        label_ids: set[str] = set()
        labeled_candidates: set[str] = set()
        raw_hashes: set[str] = set()
        for label in labels:
            if label.label_id in label_ids:
                raise ValueError("label IDs must be unique")
            label_ids.add(label.label_id)
            if label.candidate_id in labeled_candidates:
                raise LeakageRejected("dataset contains multiple current labels for one candidate")
            labeled_candidates.add(label.candidate_id)
            if label.candidate_id not in capture_ids:
                raise LeakageRejected("label has no captured candidate")
            if label.label_spec_version != label_spec_version:
                raise LeakageRejected("mixed label specifications are forbidden")
            if label.feed != feed:
                raise LeakageRejected("mixed market-data feeds are forbidden")
            if label.finalized_at > created:
                raise LeakageRejected("dataset includes a not-yet-available label")
            raw_hashes.update(label.raw_event_hashes)
        for capture in captures:
            raw_hashes.update(capture.source_event_hashes)
        start = min(item.decision_at_utc for item in captures)
        end = max(item.label_matures_at for item in labels)
        as_of = max(item.finalized_at for item in labels)
        manifest = DatasetManifest(
            feed=feed,
            source=require_identifier(source, "source"),
            as_of_utc=as_of,
            created_at_utc=created,
            window_start_utc=start,
            window_end_utc=end,
            calendar_name=require_identifier(calendar_name, "calendar_name"),
            calendar_version=require_identifier(calendar_version, "calendar_version"),
            calendar_hash=_strict_sha256(calendar_hash, "calendar_hash"),
            raw_event_hashes=tuple(sorted(raw_hashes)),
            normalization_version=require_identifier(
                normalization_version, "normalization_version"
            ),
            feature_version=require_identifier(
                feature_set_version, "feature_set_version"
            ),
            label_version=require_identifier(
                label_spec_version, "label_spec_version"
            ),
            sentiment_version=(
                "none"
                if sentiment_dataset_version is None
                else require_identifier(sentiment_dataset_version, "sentiment_dataset_version")
            ),
            corporate_actions=tuple(corporate_actions),
            corporate_action_policy=require_identifier(
                corporate_action_policy, "corporate_action_policy"
            ),
            universe_hash=_strict_sha256(universe_hash, "universe_hash"),
            missing_data_hash=_strict_sha256(missing_data_hash, "missing_data_hash"),
            correction_log_hash=_strict_sha256(
                correction_log_hash, "correction_log_hash"
            ),
            code_hash=_strict_sha256(code_hash, "code_hash"),
            dependency_hash=_strict_sha256(dependency_hash, "dependency_hash"),
            purge_before=purge_before,
            embargo_after=embargo_after,
        )
        fingerprint = _sha256(
            {
                "manifest_hash": manifest.manifest_hash,
                "feature_schema": schema,
                "population_policy": population_policy,
                "captures": [item.to_dict() for item in captures],
                "labels": [item.to_dict() for item in labels],
            }
        )
        return DatasetSnapshot(
            manifest,
            schema,
            population_policy,
            tuple(captures),
            tuple(labels),
            fingerprint,
        )


@dataclass(frozen=True, slots=True)
class ResearchPlan:
    cycle_id: str
    strategy_id: str
    research_question: str
    single_change: str
    changed_dimensions: tuple[str, ...]
    training_window: tuple[datetime, datetime]
    validation_windows: tuple[tuple[datetime, datetime], ...]
    test_window: tuple[datetime, datetime]
    purge: timedelta
    embargo: timedelta
    feature_schema: tuple[str, ...]
    allowed_model_families: tuple[str, ...]
    search_space: Mapping[str, Sequence[object]]
    max_trials: int
    max_compute_minutes: int
    max_provider_calls: int
    max_budget_usd: Decimal
    primary_metric: str
    blocking_metrics: tuple[str, ...]
    baselines: tuple[str, ...]
    acceptance_thresholds: Mapping[str, object]
    random_seeds: tuple[int, ...]
    cost_scenarios: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "cycle_id", require_identifier(self.cycle_id, "cycle_id"))
        object.__setattr__(
            self, "strategy_id", require_identifier(self.strategy_id, "strategy_id")
        )
        if not self.research_question.strip() or not self.single_change.strip():
            raise ValueError("research question and single change are required")
        dimensions = tuple(
            require_identifier(value, "changed_dimension") for value in self.changed_dimensions
        )
        if len(dimensions) != 1:
            raise ValueError("exactly one changed dimension is permitted per cycle")
        object.__setattr__(self, "changed_dimensions", dimensions)
        training = self._validate_window(self.training_window, "training_window")
        if not self.validation_windows:
            raise ValueError("at least one chronological validation window is required")
        validations = tuple(
            self._validate_window(value, "validation_window")
            for value in self.validation_windows
        )
        sealed_test = self._validate_window(self.test_window, "test_window")
        object.__setattr__(self, "training_window", training)
        object.__setattr__(self, "validation_windows", validations)
        object.__setattr__(self, "test_window", sealed_test)
        if self.purge < timedelta(0) or self.embargo < timedelta(0):
            raise ValueError("purge and embargo cannot be negative")
        if validations != tuple(sorted(validations, key=lambda value: value[0])):
            raise LeakageRejected("validation folds must be in chronological order")
        separation = max(self.purge, self.embargo)
        previous_end = training[1]
        for start, end in validations:
            if start < previous_end:
                raise LeakageRejected("validation folds overlap or follow training out of order")
            if previous_end + separation > start:
                raise LeakageRejected("validation fold violates purge/embargo separation")
            if start >= sealed_test[0] or end > sealed_test[0]:
                raise LeakageRejected("validation fold crosses or follows the sealed test boundary")
            previous_end = end
        if previous_end + separation > sealed_test[0]:
            raise LeakageRejected("validation and sealed test windows violate purge/embargo")
        if not self.feature_schema:
            raise ValueError("feature schema cannot be empty")
        families = tuple(dict.fromkeys(self.allowed_model_families))
        if not families or any(item not in ALLOWED_MODEL_FAMILIES for item in families):
            raise ValueError("model family is not allowlisted")
        trainable = {item for item in families if item != "no_model"}
        if len(trainable) > MAX_TRAINABLE_MODEL_FAMILIES_PER_CYCLE:
            raise TrialBudgetExceeded("too many trainable model families in one cycle")
        object.__setattr__(self, "allowed_model_families", families)
        if not 1 <= self.max_trials <= MAX_TRIALS_PER_CYCLE:
            raise TrialBudgetExceeded("max_trials exceeds the fixed weekly ceiling")
        if not 1 <= self.max_compute_minutes <= 24 * 60:
            raise ValueError("compute budget is invalid")
        if not 0 <= self.max_provider_calls <= 10_000:
            raise ValueError("provider-call budget is invalid")
        budget = finite_decimal(self.max_budget_usd, "max_budget_usd", nonnegative=True)
        object.__setattr__(self, "max_budget_usd", budget)
        if not self.primary_metric or not self.blocking_metrics or not self.baselines:
            raise ValueError("metrics and baselines must be pre-registered")
        if not self.random_seeds or any(
            isinstance(seed, bool) or not isinstance(seed, int) for seed in self.random_seeds
        ):
            raise ValueError("one or more integer random seeds are required")
        if not self.cost_scenarios:
            raise ValueError("cost scenarios must be pre-registered")
        if not self.search_space or any(not tuple(values) for values in self.search_space.values()):
            raise ValueError("bounded nonempty search space is required")
        # Prove every manifest field is deterministic JSON before training starts.
        canonical_json(dict(self.search_space))
        canonical_json(dict(self.acceptance_thresholds))
        frozen_space: dict[str, tuple[object, ...]] = {}
        for key, values in self.search_space.items():
            require_identifier(key, "search_dimension")
            bounded = tuple(values)
            if len(bounded) > 32:
                raise TrialBudgetExceeded("a search dimension exceeds the bounded grid")
            frozen_space[key] = bounded
        object.__setattr__(self, "search_space", MappingProxyType(frozen_space))
        object.__setattr__(
            self,
            "acceptance_thresholds",
            MappingProxyType(dict(self.acceptance_thresholds)),
        )

    @staticmethod
    def _validate_window(
        value: tuple[datetime, datetime], name: str
    ) -> tuple[datetime, datetime]:
        start = require_utc(value[0], f"{name}_start")
        end = require_utc(value[1], f"{name}_end")
        if start >= end:
            raise ValueError(f"{name} must have positive duration")
        return start, end

    @property
    def search_space_hash(self) -> str:
        return _sha256(dict(self.search_space))


@dataclass(frozen=True, slots=True)
class TrialSpec:
    trial_id: str
    cycle_id: str
    strategy_id: str
    parent_artifact_id: str
    model_family: str
    hypothesis: str
    changed_dimensions: tuple[str, ...]
    hyperparameters: Mapping[str, object]
    random_seed: int

    def __post_init__(self) -> None:
        for name in ("trial_id", "cycle_id", "strategy_id", "parent_artifact_id"):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        if self.model_family not in ALLOWED_MODEL_FAMILIES:
            raise ValueError("model family is not allowlisted")
        if not self.hypothesis.strip():
            raise ValueError("trial hypothesis cannot be blank")
        if len(self.changed_dimensions) != 1:
            raise ValueError("trial must change exactly one dimension")
        if isinstance(self.random_seed, bool) or not isinstance(self.random_seed, int):
            raise TypeError("random_seed must be an integer")
        canonical_json(dict(self.hyperparameters))
        object.__setattr__(
            self, "hyperparameters", MappingProxyType(dict(self.hyperparameters))
        )


class TrialStatus(str, Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    ABORTED = "aborted"


class AppendOnlyTrialRegistry:
    """JSONL ledger that requires registration before any metric is accepted."""

    def __init__(
        self, path: Path, *, now: Callable[[], datetime] | None = None
    ) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or _utc_now
        self._lock = threading.Lock()

    def _events(self) -> list[dict[str, object]]:
        if not self.path.exists():
            return []
        result: list[dict[str, object]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                event = json.loads(line)
                if not isinstance(event, dict):
                    raise ImmutableRecordConflict("trial registry contains a non-object event")
                result.append(event)
        return result

    def _append(self, event: Mapping[str, object]) -> None:
        encoded = canonical_json(event) + "\n"
        descriptor = os.open(
            self.path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600
        )
        try:
            os.write(descriptor, encoded.encode("utf-8"))
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def register_before_metrics(self, plan: ResearchPlan, trial: TrialSpec) -> None:
        """Append the complete trial specification before evaluation is allowed."""

        if (trial.cycle_id, trial.strategy_id) != (plan.cycle_id, plan.strategy_id):
            raise ValueError("trial and research plan identity differ")
        if trial.model_family not in plan.allowed_model_families:
            raise ValueError("trial model family is outside the pre-registered plan")
        if tuple(trial.changed_dimensions) != tuple(plan.changed_dimensions):
            raise ValueError("trial changes a dimension outside the single-change plan")
        if trial.random_seed not in plan.random_seeds:
            raise ValueError("trial seed was not pre-registered")
        for key, value in trial.hyperparameters.items():
            if key not in plan.search_space or value not in tuple(plan.search_space[key]):
                raise ValueError("trial hyperparameter is outside the bounded search space")
        if set(trial.hyperparameters) != set(plan.search_space):
            raise ValueError("trial must bind every pre-registered search dimension")

        with self._lock:
            events = self._events()
            registered = [
                event
                for event in events
                if event.get("event_type") == "trial_registered"
                and event.get("cycle_id") == plan.cycle_id
            ]
            if any(event.get("trial_id") == trial.trial_id for event in registered):
                raise ImmutableRecordConflict("trial_id is already registered")
            if len(registered) >= min(plan.max_trials, MAX_TRIALS_PER_CYCLE):
                raise TrialBudgetExceeded("trial count exceeds the cycle ceiling")
            families = {
                str(event["model_family"])
                for event in registered
                if event.get("model_family") != "no_model"
            }
            if trial.model_family != "no_model":
                families.add(trial.model_family)
            if len(families) > MAX_TRAINABLE_MODEL_FAMILIES_PER_CYCLE:
                raise TrialBudgetExceeded("model-family count exceeds the cycle ceiling")
            self._append(
                {
                    "event_type": "trial_registered",
                    "schema_version": LEARNING_SCHEMA_VERSION,
                    "registered_at_utc": require_utc(
                        self._now(), "registered_at_utc"
                    ),
                    "trial_id": trial.trial_id,
                    "cycle_id": trial.cycle_id,
                    "strategy_id": trial.strategy_id,
                    "parent_artifact_id": trial.parent_artifact_id,
                    "model_family": trial.model_family,
                    "hypothesis": trial.hypothesis,
                    "changed_dimensions": trial.changed_dimensions,
                    "hyperparameters": dict(trial.hyperparameters),
                    "random_seed": trial.random_seed,
                    "search_space_hash": plan.search_space_hash,
                    "primary_metric": plan.primary_metric,
                    "training_window": plan.training_window,
                    "validation_windows": plan.validation_windows,
                    "test_window": plan.test_window,
                    "cost_scenarios": plan.cost_scenarios,
                    "max_trials": plan.max_trials,
                    "metrics_viewed": False,
                }
            )

    def record_result(
        self,
        trial_id: str,
        *,
        status: TrialStatus,
        metrics: Mapping[str, object],
        reason_codes: Sequence[str] = (),
    ) -> None:
        trial_id = require_identifier(trial_id, "trial_id")
        status = TrialStatus(status)
        canonical_json(dict(metrics))
        with self._lock:
            events = self._events()
            registrations = [
                event
                for event in events
                if event.get("event_type") == "trial_registered"
                and event.get("trial_id") == trial_id
            ]
            if not registrations:
                raise TrialOrderViolation("trial must be appended before metrics are viewed")
            if any(
                event.get("event_type") == "trial_result"
                and event.get("trial_id") == trial_id
                for event in events
            ):
                raise ImmutableRecordConflict("trial result is immutable")
            registration = registrations[-1]
            self._append(
                {
                    "event_type": "trial_result",
                    "schema_version": LEARNING_SCHEMA_VERSION,
                    "completed_at_utc": require_utc(
                        self._now(), "completed_at_utc"
                    ),
                    "trial_id": trial_id,
                    "cycle_id": registration["cycle_id"],
                    "strategy_id": registration["strategy_id"],
                    "status": status.value,
                    "metrics": dict(metrics),
                    "reason_codes": tuple(
                        require_identifier(value, "reason_code") for value in reason_codes
                    ),
                }
            )

    def nominate_for_promotion(self, trial_id: str) -> None:
        trial_id = require_identifier(trial_id, "trial_id")
        with self._lock:
            events = self._events()
            results = [
                event
                for event in events
                if event.get("event_type") == "trial_result"
                and event.get("trial_id") == trial_id
                and event.get("status") == TrialStatus.COMPLETED.value
            ]
            if not results:
                raise TrialOrderViolation("only a completed registered trial may be nominated")
            result = results[-1]
            existing = [
                event
                for event in events
                if event.get("event_type") == "promotion_nomination"
                and event.get("cycle_id") == result["cycle_id"]
                and event.get("strategy_id") == result["strategy_id"]
            ]
            if len(existing) >= MAX_PROMOTION_CANDIDATES_PER_STRATEGY_CYCLE:
                raise TrialBudgetExceeded(
                    "only one promotion candidate per strategy/cycle is permitted"
                )
            self._append(
                {
                    "event_type": "promotion_nomination",
                    "schema_version": LEARNING_SCHEMA_VERSION,
                    "nominated_at_utc": require_utc(
                        self._now(), "nominated_at_utc"
                    ),
                    "trial_id": trial_id,
                    "cycle_id": result["cycle_id"],
                    "strategy_id": result["strategy_id"],
                }
            )

    def events(self) -> tuple[Mapping[str, object], ...]:
        return tuple(self._events())


class MetaAction(str, Enum):
    ACCEPT = "ACCEPT"
    VETO = "VETO"
    REDUCE = "REDUCE"
    ABSTAIN = "ABSTAIN"


META_REDUCTION_FACTORS = frozenset(
    {Decimal("0.25"), Decimal("0.50"), Decimal("0.75")}
)


@dataclass(frozen=True, slots=True)
class MetaDecision:
    """A bounded overlay that preserves candidate identity and direction."""

    candidate_id: str
    symbol: str
    side: OrderSide
    action: MetaAction
    participation_factor: Decimal
    model_artifact_id: str
    reason_codes: tuple[str, ...]

    @classmethod
    def constrained(
        cls,
        candidate: TradeCandidate,
        *,
        action: MetaAction,
        participation_factor: Decimal,
        model_artifact_id: str,
        reason_codes: Sequence[str],
    ) -> "MetaDecision":
        action = MetaAction(action)
        factor = finite_decimal(
            participation_factor, "participation_factor", nonnegative=True
        )
        if action in {MetaAction.ACCEPT, MetaAction.ABSTAIN} and factor != 1:
            raise ValueError("ACCEPT/ABSTAIN cannot alter participation")
        if action is MetaAction.VETO and factor != 0:
            raise ValueError("VETO must reduce participation to zero")
        if action is MetaAction.REDUCE and factor not in META_REDUCTION_FACTORS:
            raise ValueError("REDUCE factor is outside the fixed allowlist")
        if factor > 1:
            raise ValueError("a meta-labeler can never increase participation")
        return cls(
            candidate_id=candidate.stable_id,
            symbol=candidate.symbol,
            side=candidate.side,
            action=action,
            participation_factor=factor,
            model_artifact_id=require_identifier(
                model_artifact_id, "model_artifact_id"
            ),
            reason_codes=tuple(
                require_identifier(value, "reason_code") for value in reason_codes
            ),
        )


class DriftKind(str, Enum):
    DATA_SCHEMA_PROVIDER = "data_schema_provider"
    FEATURE_DISTRIBUTION = "feature_distribution"
    MISSINGNESS_STALENESS = "missingness_staleness"
    SCORE_CALIBRATION = "score_calibration"
    OUTCOME_PERFORMANCE = "outcome_performance"
    EXECUTION = "execution"
    REGIME_COMPOSITION = "regime_composition"


class DriftSeverity(str, Enum):
    CLEAN = "clean"
    WARNING = "warning"
    SEVERE = "severe"


@dataclass(frozen=True, slots=True)
class DriftFinding:
    kind: DriftKind
    diagnostic: str
    severity: DriftSeverity
    observed_value: Decimal
    threshold: Decimal
    observed_at_utc: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "kind", DriftKind(self.kind))
        object.__setattr__(self, "severity", DriftSeverity(self.severity))
        object.__setattr__(
            self, "diagnostic", require_identifier(self.diagnostic, "diagnostic")
        )
        object.__setattr__(
            self, "observed_value", finite_decimal(self.observed_value, "observed_value")
        )
        object.__setattr__(self, "threshold", finite_decimal(self.threshold, "threshold"))
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )


class DriftAction(str, Enum):
    OBSERVE = "observe"
    TRIGGER_RESEARCH = "trigger_research"
    QUARANTINE = "quarantine"


@dataclass(frozen=True, slots=True)
class DriftDecision:
    action: DriftAction
    reason_codes: tuple[str, ...]
    findings: tuple[DriftFinding, ...]


class DriftAnalyzer:
    """Convert diagnostics only into observe/research/quarantine decisions."""

    def analyze(self, findings: Sequence[DriftFinding]) -> DriftDecision:
        immutable = tuple(findings)
        if any(item.severity is DriftSeverity.SEVERE for item in immutable):
            return DriftDecision(
                DriftAction.QUARANTINE,
                ("SEVERE_DRIFT_QUARANTINE",),
                immutable,
            )
        warnings = [item for item in immutable if item.severity is DriftSeverity.WARNING]
        if warnings:
            return DriftDecision(
                DriftAction.TRIGGER_RESEARCH,
                ("DRIFT_RESEARCH_TRIGGER",),
                immutable,
            )
        return DriftDecision(DriftAction.OBSERVE, ("DRIFT_WITHIN_BOUNDS",), immutable)
