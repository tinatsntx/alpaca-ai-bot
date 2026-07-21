"""Deterministic meta-labeler training over mature market outcomes.

The trainer is deliberately a research-plane component.  It accepts only
strict, causal market observations, performs chronological purged splits, and
produces a bounded overlay that can accept, veto, reduce, or abstain from an
already-existing candidate.  It has no broker, provider, or network imports.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
from typing import Mapping, Sequence

from .domain import (
    TradeCandidate,
    canonical_json,
    require_identifier,
    require_symbol,
    require_utc,
)
from .learning import MetaAction, MetaDecision


SCHEMA_VERSION = "meta-trainer-v1"
FIXED_RANDOM_SEED = 20260720
PREREGISTERED_GRID: tuple[tuple[Decimal, Decimal], ...] = (
    (Decimal("0.01"), Decimal("0.03")),
    (Decimal("0.01"), Decimal("0.10")),
    (Decimal("0.10"), Decimal("0.03")),
    (Decimal("0.10"), Decimal("0.10")),
)
MAX_TRIALS = len(PREREGISTERED_GRID)
MAX_ITERATIONS = 400
MAX_CALIBRATION_ITERATIONS = 200
MAX_FEATURES = 32
MAX_OBSERVATIONS = 100_000
MAX_WORK_UNITS = 100_000_000
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_PROBABILITY_EPSILON = 1e-12
_BINARY_FLAG = getattr(os, "O_BINARY", 0)


class MetaTrainingError(RuntimeError):
    """Base error for the deterministic trainer."""


class ObservationRejected(MetaTrainingError):
    """Raised when an observation is not strict, finite, and causal."""


class LeakageRejected(ObservationRejected):
    """Raised when an observation or split could include future information."""


class TrainingBudgetExceeded(MetaTrainingError):
    """Raised before fitting when a fixed computation bound is exceeded."""


class ImmutableArtifactConflict(MetaTrainingError):
    """Raised when content-addressed output would overwrite different bytes."""


def _finite_decimal(value: object, name: str) -> Decimal:
    if isinstance(value, bool):
        raise ObservationRejected(f"{name} must be numeric")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ObservationRejected(f"{name} must be numeric") from exc
    if not result.is_finite():
        raise ObservationRejected(f"{name} must be finite")
    return result


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ObservationRejected(f"{name} must be an ISO-8601 UTC string")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise ObservationRejected(f"{name} is invalid") from exc
    return require_utc(parsed, name)


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: object) -> str:
    return _sha256_bytes(canonical_json(value).encode("utf-8"))


def _strict_object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ObservationRejected(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_constant(value: str) -> object:
    raise ObservationRejected(f"non-finite JSON constant is forbidden: {value}")


@dataclass(frozen=True, slots=True)
class MetaObservation:
    """One pre-decision feature row with a finalized market-data outcome."""

    observation_id: str
    candidate_id: str
    symbol: str
    regime: str
    features_available_at_utc: datetime
    decided_at_utc: datetime
    outcome_matures_at_utc: datetime
    outcome_finalized_at_utc: datetime
    features: tuple[tuple[str, Decimal], ...]
    label: int
    net_return: Decimal
    feature_source: str
    outcome_source: str
    market_data_sha256: str

    def __post_init__(self) -> None:
        for name in ("observation_id", "candidate_id", "regime"):
            try:
                object.__setattr__(self, name, require_identifier(getattr(self, name), name))
            except (TypeError, ValueError) as exc:
                raise ObservationRejected(str(exc)) from exc
        try:
            object.__setattr__(self, "symbol", require_symbol(self.symbol))
        except (TypeError, ValueError) as exc:
            raise ObservationRejected(str(exc)) from exc
        available = require_utc(self.features_available_at_utc, "features_available_at_utc")
        decided = require_utc(self.decided_at_utc, "decided_at_utc")
        matures = require_utc(self.outcome_matures_at_utc, "outcome_matures_at_utc")
        finalized = require_utc(self.outcome_finalized_at_utc, "outcome_finalized_at_utc")
        if not available <= decided < matures <= finalized:
            raise LeakageRejected("feature and mature-outcome timestamps are not causal")
        object.__setattr__(self, "features_available_at_utc", available)
        object.__setattr__(self, "decided_at_utc", decided)
        object.__setattr__(self, "outcome_matures_at_utc", matures)
        object.__setattr__(self, "outcome_finalized_at_utc", finalized)
        if self.feature_source != "immutable_market_data_predecision":
            raise LeakageRejected("features must be pre-decision immutable market data")
        if self.outcome_source != "immutable_market_data_mature_outcome":
            raise LeakageRejected("labels cannot come from fills or model predictions")
        if not isinstance(self.label, int) or isinstance(self.label, bool) or self.label not in (0, 1):
            raise ObservationRejected("label must be integer zero or one")
        object.__setattr__(self, "net_return", _finite_decimal(self.net_return, "net_return"))
        if not isinstance(self.market_data_sha256, str) or not _SHA256_RE.fullmatch(
            self.market_data_sha256
        ):
            raise ObservationRejected("market_data_sha256 must be a lowercase SHA-256")
        if not self.features:
            raise ObservationRejected("features cannot be empty")
        names: set[str] = set()
        normalized: list[tuple[str, Decimal]] = []
        for name, value in self.features:
            try:
                require_identifier(name, "feature_name")
            except (TypeError, ValueError) as exc:
                raise ObservationRejected(str(exc)) from exc
            if name in names:
                raise ObservationRejected("feature names must be unique")
            lowered = name.lower()
            if any(token in lowered for token in ("paper_fill", "fill_price", "model_prediction", "future_label")):
                raise LeakageRejected("fill/prediction-derived features are forbidden")
            names.add(name)
            normalized.append((name, _finite_decimal(value, f"feature:{name}")))
        object.__setattr__(self, "features", tuple(sorted(normalized)))

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> "MetaObservation":
        expected = {
            "observation_id",
            "candidate_id",
            "symbol",
            "regime",
            "features_available_at_utc",
            "decided_at_utc",
            "outcome_matures_at_utc",
            "outcome_finalized_at_utc",
            "features",
            "label",
            "net_return",
            "feature_source",
            "outcome_source",
            "market_data_sha256",
        }
        if set(value) != expected:
            missing = sorted(expected.difference(value))
            extra = sorted(set(value).difference(expected))
            raise ObservationRejected(f"observation schema mismatch; missing={missing}, extra={extra}")
        features = value["features"]
        if not isinstance(features, Mapping):
            raise ObservationRejected("features must be a JSON object")
        return cls(
            observation_id=value["observation_id"],  # type: ignore[arg-type]
            candidate_id=value["candidate_id"],  # type: ignore[arg-type]
            symbol=value["symbol"],  # type: ignore[arg-type]
            regime=value["regime"],  # type: ignore[arg-type]
            features_available_at_utc=_parse_utc(value["features_available_at_utc"], "features_available_at_utc"),
            decided_at_utc=_parse_utc(value["decided_at_utc"], "decided_at_utc"),
            outcome_matures_at_utc=_parse_utc(value["outcome_matures_at_utc"], "outcome_matures_at_utc"),
            outcome_finalized_at_utc=_parse_utc(value["outcome_finalized_at_utc"], "outcome_finalized_at_utc"),
            features=tuple((str(name), _finite_decimal(item, f"feature:{name}")) for name, item in features.items()),
            label=value["label"],  # type: ignore[arg-type]
            net_return=_finite_decimal(value["net_return"], "net_return"),
            feature_source=value["feature_source"],  # type: ignore[arg-type]
            outcome_source=value["outcome_source"],  # type: ignore[arg-type]
            market_data_sha256=value["market_data_sha256"],  # type: ignore[arg-type]
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "observation_id": self.observation_id,
            "candidate_id": self.candidate_id,
            "symbol": self.symbol,
            "regime": self.regime,
            "features_available_at_utc": self.features_available_at_utc,
            "decided_at_utc": self.decided_at_utc,
            "outcome_matures_at_utc": self.outcome_matures_at_utc,
            "outcome_finalized_at_utc": self.outcome_finalized_at_utc,
            "features": dict(self.features),
            "label": self.label,
            "net_return": self.net_return,
            "feature_source": self.feature_source,
            "outcome_source": self.outcome_source,
            "market_data_sha256": self.market_data_sha256,
        }


def load_observations_jsonl(path: Path) -> tuple[MetaObservation, ...]:
    """Load canonical JSONL; alternate encodings and duplicate keys fail closed."""

    observations: list[MetaObservation] = []
    for line_number, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not raw_line:
            continue
        try:
            value = json.loads(
                raw_line,
                parse_float=Decimal,
                parse_constant=_reject_constant,
                object_pairs_hook=_strict_object_pairs,
            )
        except (json.JSONDecodeError, ObservationRejected) as exc:
            raise ObservationRejected(f"invalid observation at line {line_number}: {exc}") from exc
        if not isinstance(value, Mapping):
            raise ObservationRejected(f"observation at line {line_number} is not an object")
        observation = MetaObservation.from_mapping(value)
        if raw_line != canonical_json(observation.to_dict()):
            raise ObservationRejected(f"observation at line {line_number} is not canonical JSON")
        observations.append(observation)
    return tuple(observations)


@dataclass(frozen=True, slots=True)
class MetaTrainerConfig:
    cycle_id: str
    feature_schema: tuple[str, ...]
    iterations: int = 200
    calibration_iterations: int = 100
    random_seed: int = FIXED_RANDOM_SEED
    purge: timedelta = timedelta(minutes=30)
    embargo: timedelta = timedelta(minutes=30)
    train_fraction: Decimal = Decimal("0.60")
    validation_fraction: Decimal = Decimal("0.20")
    min_total: int = 60
    min_train: int = 30
    min_validation: int = 10
    min_test: int = 10
    min_class_per_split: int = 3
    max_standard_score: Decimal = Decimal("6")

    def __post_init__(self) -> None:
        try:
            object.__setattr__(self, "cycle_id", require_identifier(self.cycle_id, "cycle_id"))
        except (TypeError, ValueError) as exc:
            raise MetaTrainingError(str(exc)) from exc
        schema = tuple(self.feature_schema)
        if not schema or len(schema) > MAX_FEATURES or len(set(schema)) != len(schema):
            raise TrainingBudgetExceeded("feature schema is empty, duplicated, or over budget")
        for name in schema:
            require_identifier(name, "feature_name")
        object.__setattr__(self, "feature_schema", schema)
        if not 1 <= self.iterations <= MAX_ITERATIONS:
            raise TrainingBudgetExceeded("training iterations exceed the fixed bound")
        if not 1 <= self.calibration_iterations <= MAX_CALIBRATION_ITERATIONS:
            raise TrainingBudgetExceeded("calibration iterations exceed the fixed bound")
        if self.random_seed != FIXED_RANDOM_SEED:
            raise TrainingBudgetExceeded("random seed is not the pre-registered fixed seed")
        if self.purge < timedelta(0) or self.embargo < timedelta(0):
            raise ValueError("purge and embargo cannot be negative")
        train_fraction = _finite_decimal(self.train_fraction, "train_fraction")
        validation_fraction = _finite_decimal(self.validation_fraction, "validation_fraction")
        if not Decimal("0") < train_fraction < Decimal("1"):
            raise ValueError("train_fraction is invalid")
        if not Decimal("0") < validation_fraction < Decimal("1"):
            raise ValueError("validation_fraction is invalid")
        if train_fraction + validation_fraction >= Decimal("1"):
            raise ValueError("train and validation fractions leave no sealed test set")
        object.__setattr__(self, "train_fraction", train_fraction)
        object.__setattr__(self, "validation_fraction", validation_fraction)
        for name in ("min_total", "min_train", "min_validation", "min_test", "min_class_per_split"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        max_z = _finite_decimal(self.max_standard_score, "max_standard_score")
        if max_z <= 0:
            raise ValueError("max_standard_score must be positive")
        object.__setattr__(self, "max_standard_score", max_z)

    def to_dict(self) -> dict[str, object]:
        return {
            "cycle_id": self.cycle_id,
            "feature_schema": self.feature_schema,
            "iterations": self.iterations,
            "calibration_iterations": self.calibration_iterations,
            "random_seed": self.random_seed,
            "purge_seconds": int(self.purge.total_seconds()),
            "embargo_seconds": int(self.embargo.total_seconds()),
            "train_fraction": self.train_fraction,
            "validation_fraction": self.validation_fraction,
            "min_total": self.min_total,
            "min_train": self.min_train,
            "min_validation": self.min_validation,
            "min_test": self.min_test,
            "min_class_per_split": self.min_class_per_split,
            "max_standard_score": self.max_standard_score,
            "grid": tuple({"l2": l2, "learning_rate": rate} for l2, rate in PREREGISTERED_GRID),
        }


@dataclass(frozen=True, slots=True)
class ChronologicalSplit:
    train: tuple[MetaObservation, ...]
    validation: tuple[MetaObservation, ...]
    test: tuple[MetaObservation, ...]
    purged_ids: tuple[str, ...]
    embargoed_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class MinimumEvidenceResult:
    eligible: bool
    reason_codes: tuple[str, ...]
    counts: Mapping[str, int]

    def to_dict(self) -> dict[str, object]:
        return {
            "eligible": self.eligible,
            "reason_codes": self.reason_codes,
            "counts": dict(self.counts),
        }


@dataclass(frozen=True, slots=True)
class TrainingResult:
    model: "BoundedMetaLabeler"
    artifact_path: Path
    artifact_sha256: str
    report_path: Path
    report_sha256: str
    report: Mapping[str, object]
    evidence: MinimumEvidenceResult


def _chronological_split(
    observations: Sequence[MetaObservation], config: MetaTrainerConfig
) -> ChronologicalSplit:
    ordered = tuple(sorted(observations, key=lambda item: (item.decided_at_utc, item.observation_id)))
    if len({item.observation_id for item in ordered}) != len(ordered):
        raise ObservationRejected("observation IDs must be unique")
    if len({item.candidate_id for item in ordered}) != len(ordered):
        raise ObservationRejected("candidate IDs must be unique")
    if len(ordered) < 3:
        raise ObservationRejected("at least three observations are required for sealed evaluation")
    n = len(ordered)
    train_end = max(1, min(n - 2, int(Decimal(n) * config.train_fraction)))
    validation_end = max(
        train_end + 1,
        min(n - 1, int(Decimal(n) * (config.train_fraction + config.validation_fraction))),
    )
    raw_train = ordered[:train_end]
    raw_validation = ordered[train_end:validation_end]
    raw_test = ordered[validation_end:]
    validation_boundary = raw_validation[0].decided_at_utc
    test_boundary = raw_test[0].decided_at_utc

    train = tuple(
        item
        for item in raw_train
        if item.outcome_matures_at_utc + config.purge <= validation_boundary
    )
    validation_after_embargo = tuple(
        item
        for item in raw_validation
        if item.decided_at_utc >= validation_boundary + config.embargo
    )
    validation = tuple(
        item
        for item in validation_after_embargo
        if item.outcome_matures_at_utc + config.purge <= test_boundary
    )
    test = tuple(
        item for item in raw_test if item.decided_at_utc >= test_boundary + config.embargo
    )
    kept = {item.observation_id for item in train + validation + test}
    embargoed = tuple(
        [
            item.observation_id
            for item in raw_validation
            if item.observation_id not in kept
            and item.decided_at_utc < validation_boundary + config.embargo
        ]
        + [
            item.observation_id
            for item in raw_test
            if item.observation_id not in kept
            and item.decided_at_utc < test_boundary + config.embargo
        ]
    )
    embargoed_set = set(embargoed)
    purged = tuple(
        item.observation_id
        for item in raw_train + raw_validation
        if item.observation_id not in kept and item.observation_id not in embargoed_set
    )
    return ChronologicalSplit(train, validation, test, purged, embargoed)


def _minimum_evidence(
    split: ChronologicalSplit, total: int, config: MetaTrainerConfig
) -> MinimumEvidenceResult:
    reasons: list[str] = []
    counts = {
        "total": total,
        "train": len(split.train),
        "validation": len(split.validation),
        "test": len(split.test),
        "train_positive": sum(item.label for item in split.train),
        "validation_positive": sum(item.label for item in split.validation),
        "test_positive": sum(item.label for item in split.test),
    }
    if total < config.min_total:
        reasons.append("MIN_TOTAL_NOT_MET")
    for name, minimum in (
        ("train", config.min_train),
        ("validation", config.min_validation),
        ("test", config.min_test),
    ):
        count = counts[name]
        positives = counts[f"{name}_positive"]
        negatives = count - positives
        if count < minimum:
            reasons.append(f"MIN_{name.upper()}_NOT_MET")
        if min(positives, negatives) < config.min_class_per_split:
            reasons.append(f"MIN_{name.upper()}_CLASS_BALANCE_NOT_MET")
    return MinimumEvidenceResult(not reasons, tuple(reasons or ("MINIMUM_EVIDENCE_MET",)), counts)


def _normalization(
    observations: Sequence[MetaObservation], schema: tuple[str, ...]
) -> tuple[tuple[float, ...], tuple[float, ...]]:
    if not observations:
        return tuple(0.0 for _ in schema), tuple(1.0 for _ in schema)
    columns = [[float(dict(item.features)[name]) for item in observations] for name in schema]
    means = tuple(math.fsum(column) / len(column) for column in columns)
    scales: list[float] = []
    for column, mean in zip(columns, means, strict=True):
        variance = math.fsum((value - mean) ** 2 for value in column) / len(column)
        scale = math.sqrt(variance)
        scales.append(scale if scale > 1e-12 else 1.0)
    return means, tuple(scales)


def _matrix(
    observations: Sequence[MetaObservation],
    schema: tuple[str, ...],
    means: tuple[float, ...],
    scales: tuple[float, ...],
) -> list[list[float]]:
    result: list[list[float]] = []
    for item in observations:
        values = dict(item.features)
        if tuple(sorted(values)) != tuple(sorted(schema)):
            raise ObservationRejected("feature schema changed within the dataset")
        row = [(float(values[name]) - mean) / scale for name, mean, scale in zip(schema, means, scales, strict=True)]
        if not all(math.isfinite(value) for value in row):
            raise ObservationRejected("normalized features must be finite")
        result.append(row)
    return result


def _sigmoid(value: float) -> float:
    if not math.isfinite(value):
        raise MetaTrainingError("non-finite model score")
    if value >= 0:
        inverse = math.exp(-min(value, 700.0))
        return 1.0 / (1.0 + inverse)
    exponent = math.exp(max(value, -700.0))
    return exponent / (1.0 + exponent)


def _fit_logistic(
    matrix: Sequence[Sequence[float]],
    labels: Sequence[int],
    *,
    l2: float,
    learning_rate: float,
    iterations: int,
    seed: int,
) -> tuple[tuple[float, ...], float]:
    if not matrix:
        raise MetaTrainingError("empty training split")
    width = len(matrix[0])
    rng = random.Random(seed)
    weights = [rng.uniform(-1e-6, 1e-6) for _ in range(width)]
    bias = 0.0
    count = float(len(matrix))
    for _ in range(iterations):
        grad = [0.0] * width
        bias_grad = 0.0
        for row, label in zip(matrix, labels, strict=True):
            probability = _sigmoid(bias + math.fsum(w * x for w, x in zip(weights, row, strict=True)))
            error = probability - label
            bias_grad += error
            for index, value in enumerate(row):
                grad[index] += error * value
        for index in range(width):
            weights[index] -= learning_rate * (grad[index] / count + l2 * weights[index])
        bias -= learning_rate * bias_grad / count
        if not math.isfinite(bias) or not all(math.isfinite(value) for value in weights):
            raise MetaTrainingError("training produced a non-finite parameter")
    return tuple(weights), bias


def _predict(matrix: Sequence[Sequence[float]], weights: Sequence[float], bias: float) -> tuple[float, ...]:
    return tuple(
        _sigmoid(bias + math.fsum(weight * value for weight, value in zip(weights, row, strict=True)))
        for row in matrix
    )


def _log_loss(labels: Sequence[int], probabilities: Sequence[float]) -> float:
    if not labels:
        return 0.0
    terms = []
    for label, probability in zip(labels, probabilities, strict=True):
        clipped = min(1.0 - _PROBABILITY_EPSILON, max(_PROBABILITY_EPSILON, probability))
        terms.append(-(label * math.log(clipped) + (1 - label) * math.log(1.0 - clipped)))
    result = math.fsum(terms) / len(terms)
    if not math.isfinite(result):
        raise MetaTrainingError("non-finite log loss")
    return result


def _fit_calibrator(
    probabilities: Sequence[float], labels: Sequence[int], iterations: int
) -> tuple[float, float]:
    if not probabilities or len(set(labels)) < 2:
        return 1.0, 0.0
    logits = [math.log(min(1 - _PROBABILITY_EPSILON, max(_PROBABILITY_EPSILON, p)) / (1 - min(1 - _PROBABILITY_EPSILON, max(_PROBABILITY_EPSILON, p)))) for p in probabilities]
    slope, intercept = 1.0, 0.0
    rate = 0.03
    count = float(len(labels))
    for _ in range(iterations):
        slope_grad = 0.0
        intercept_grad = 0.0
        for logit, label in zip(logits, labels, strict=True):
            error = _sigmoid(slope * logit + intercept) - label
            slope_grad += error * logit
            intercept_grad += error
        slope -= rate * (slope_grad / count + 0.001 * (slope - 1.0))
        intercept -= rate * intercept_grad / count
    if not math.isfinite(slope) or not math.isfinite(intercept):
        raise MetaTrainingError("calibration produced non-finite parameters")
    return slope, intercept


def _calibrate(probabilities: Sequence[float], slope: float, intercept: float) -> tuple[float, ...]:
    result: list[float] = []
    for probability in probabilities:
        clipped = min(1 - _PROBABILITY_EPSILON, max(_PROBABILITY_EPSILON, probability))
        result.append(_sigmoid(slope * math.log(clipped / (1 - clipped)) + intercept))
    return tuple(result)


def _action(probability: float, *, evidence_eligible: bool) -> tuple[MetaAction, Decimal, str]:
    if not evidence_eligible:
        return MetaAction.ABSTAIN, Decimal("1"), "INSUFFICIENT_EVIDENCE"
    if probability <= 0.20:
        return MetaAction.VETO, Decimal("0"), "CALIBRATED_LOW_PROBABILITY"
    if probability <= 0.30:
        return MetaAction.REDUCE, Decimal("0.25"), "CALIBRATED_WEAK_PROBABILITY"
    if probability <= 0.40:
        return MetaAction.REDUCE, Decimal("0.50"), "CALIBRATED_WEAK_PROBABILITY"
    if probability < 0.45:
        return MetaAction.REDUCE, Decimal("0.75"), "CALIBRATED_WEAK_PROBABILITY"
    if probability < 0.55:
        return MetaAction.ABSTAIN, Decimal("1"), "CALIBRATED_UNCERTAIN"
    return MetaAction.ACCEPT, Decimal("1"), "CALIBRATED_ACCEPT"


def _metric_summary(
    observations: Sequence[MetaObservation],
    probabilities: Sequence[float],
    *,
    evidence_eligible: bool,
) -> dict[str, object]:
    if not observations:
        return {"count": 0, "log_loss": None, "brier": None, "calibration_error": None, "utility": None}
    labels = [item.label for item in observations]
    brier = math.fsum((probability - label) ** 2 for probability, label in zip(probabilities, labels, strict=True)) / len(labels)
    bins: list[tuple[list[float], list[int]]] = [([], []) for _ in range(10)]
    utility: list[float] = []
    actions: dict[str, int] = {item.value: 0 for item in MetaAction}
    for item, probability in zip(observations, probabilities, strict=True):
        index = min(9, int(probability * 10))
        bins[index][0].append(probability)
        bins[index][1].append(item.label)
        action, factor, _ = _action(probability, evidence_eligible=evidence_eligible)
        actions[action.value] += 1
        utility.append(float(item.net_return) * float(factor))
    calibration = math.fsum(
        (len(ps) / len(labels)) * abs(math.fsum(ps) / len(ps) - math.fsum(ys) / len(ys))
        for ps, ys in bins
        if ps
    )
    result = {
        "count": len(labels),
        "positive_rate": math.fsum(labels) / len(labels),
        "log_loss": _log_loss(labels, probabilities),
        "brier": brier,
        "calibration_error": calibration,
        "utility": math.fsum(utility),
        "mean_utility": math.fsum(utility) / len(utility),
        "actions": actions,
    }
    if not all(
        value is None or isinstance(value, (int, dict)) or (isinstance(value, float) and math.isfinite(value))
        for value in result.values()
    ):
        raise MetaTrainingError("metrics contain a non-finite value")
    return result


def _group_metrics(
    observations: Sequence[MetaObservation], probabilities: Sequence[float], *, evidence_eligible: bool
) -> dict[str, object]:
    overall = _metric_summary(observations, probabilities, evidence_eligible=evidence_eligible)
    by_symbol: dict[str, object] = {}
    by_regime: dict[str, object] = {}
    for attribute, target in (("symbol", by_symbol), ("regime", by_regime)):
        values = sorted({getattr(item, attribute) for item in observations})
        for value in values:
            indices = [index for index, item in enumerate(observations) if getattr(item, attribute) == value]
            target[value] = _metric_summary(
                [observations[index] for index in indices],
                [probabilities[index] for index in indices],
                evidence_eligible=evidence_eligible,
            )
    return {"overall": overall, "by_symbol": by_symbol, "by_regime": by_regime}


def _baseline_probabilities(train: Sequence[MetaObservation], count: int) -> tuple[float, ...]:
    prevalence = (math.fsum(item.label for item in train) + 1.0) / (len(train) + 2.0)
    return tuple(prevalence for _ in range(count))


def _append_event(path: Path, event: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (canonical_json(event) + "\n").encode("utf-8")
    descriptor = os.open(
        path, os.O_APPEND | os.O_CREAT | os.O_WRONLY | _BINARY_FLAG, 0o600
    )
    try:
        os.write(descriptor, encoded)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_content_addressed(directory: Path, prefix: str, value: Mapping[str, object]) -> tuple[Path, str]:
    directory.mkdir(parents=True, exist_ok=True)
    encoded = (canonical_json(value) + "\n").encode("utf-8")
    digest = _sha256_bytes(encoded)
    path = directory / f"{prefix}-{digest}.json"
    try:
        descriptor = os.open(
            path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | _BINARY_FLAG, 0o400
        )
    except FileExistsError:
        if path.read_bytes() != encoded:
            raise ImmutableArtifactConflict("content-addressed path contains different bytes")
        return path, digest
    try:
        os.write(descriptor, encoded)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    try:
        path.chmod(0o400)
    except OSError:
        pass
    return path, digest


@dataclass(frozen=True, slots=True)
class BoundedMetaLabeler:
    artifact_id: str
    feature_schema: tuple[str, ...]
    means: tuple[float, ...]
    scales: tuple[float, ...]
    weights: tuple[float, ...]
    bias: float
    calibration_slope: float
    calibration_intercept: float
    evidence_eligible: bool
    max_standard_score: float

    def _standardized(self, features: Mapping[str, object]) -> tuple[tuple[float, ...], bool]:
        if set(features) != set(self.feature_schema):
            raise ObservationRejected("inference feature schema mismatch")
        row: list[float] = []
        out_of_distribution = False
        for name, mean, scale in zip(self.feature_schema, self.means, self.scales, strict=True):
            value = float(_finite_decimal(features[name], f"feature:{name}"))
            normalized = (value - mean) / scale
            if not math.isfinite(normalized):
                raise ObservationRejected("inference features must be finite")
            out_of_distribution = out_of_distribution or abs(normalized) > self.max_standard_score
            row.append(normalized)
        return tuple(row), out_of_distribution

    def predict_probability(self, features: Mapping[str, object]) -> float:
        row, _ = self._standardized(features)
        raw = _sigmoid(self.bias + math.fsum(weight * value for weight, value in zip(self.weights, row, strict=True)))
        return _calibrate((raw,), self.calibration_slope, self.calibration_intercept)[0]

    def decide(
        self,
        candidate: TradeCandidate,
        features: Mapping[str, object],
        *,
        evidence_current: bool = True,
    ) -> MetaDecision:
        row, out_of_distribution = self._standardized(features)
        probability = _calibrate(
            (_sigmoid(self.bias + math.fsum(weight * value for weight, value in zip(self.weights, row, strict=True))),),
            self.calibration_slope,
            self.calibration_intercept,
        )[0]
        if not evidence_current:
            action, factor, reason = MetaAction.ABSTAIN, Decimal("1"), "EVIDENCE_STALE"
        elif out_of_distribution:
            action, factor, reason = MetaAction.ABSTAIN, Decimal("1"), "FEATURE_OUT_OF_DISTRIBUTION"
        else:
            action, factor, reason = _action(probability, evidence_eligible=self.evidence_eligible)
        return MetaDecision.constrained(
            candidate,
            action=action,
            participation_factor=factor,
            model_artifact_id=self.artifact_id,
            reason_codes=(reason,),
        )

    @classmethod
    def from_artifact(cls, path: Path) -> "BoundedMetaLabeler":
        value = json.loads(path.read_text(encoding="utf-8"), parse_constant=_reject_constant)
        if not isinstance(value, dict) or value.get("schema_version") != SCHEMA_VERSION:
            raise MetaTrainingError("model artifact schema is invalid")
        model = value.get("model")
        if not isinstance(model, dict):
            raise MetaTrainingError("model artifact payload is invalid")
        return cls(
            artifact_id=str(value["artifact_id"]),
            feature_schema=tuple(model["feature_schema"]),
            means=tuple(float(item) for item in model["means"]),
            scales=tuple(float(item) for item in model["scales"]),
            weights=tuple(float(item) for item in model["weights"]),
            bias=float(model["bias"]),
            calibration_slope=float(model["calibration_slope"]),
            calibration_intercept=float(model["calibration_intercept"]),
            evidence_eligible=bool(value["minimum_evidence"]["eligible"]),
            max_standard_score=float(model["max_standard_score"]),
        )


def train_meta_labeler(
    observations: Sequence[MetaObservation],
    *,
    config: MetaTrainerConfig,
    as_of_utc: datetime,
    output_dir: Path,
    attempt_ledger_path: Path,
) -> TrainingResult:
    """Fit, calibrate, evaluate, and persist one bounded research cycle."""

    as_of = require_utc(as_of_utc, "as_of_utc")
    if len(observations) > MAX_OBSERVATIONS:
        raise TrainingBudgetExceeded("observation count exceeds the fixed bound")
    if any(item.outcome_finalized_at_utc > as_of for item in observations):
        raise LeakageRejected("dataset contains an outcome unavailable at as_of_utc")
    expected_schema = tuple(sorted(config.feature_schema))
    for item in observations:
        if tuple(name for name, _ in item.features) != expected_schema:
            raise ObservationRejected("observation feature schema differs from the pre-registered schema")
    work_units = len(observations) * len(config.feature_schema) * config.iterations * MAX_TRIALS
    if work_units > MAX_WORK_UNITS:
        raise TrainingBudgetExceeded("training work units exceed the fixed bound")

    split = _chronological_split(observations, config)
    evidence = _minimum_evidence(split, len(observations), config)
    if not split.train or not split.validation or not split.test:
        raise ObservationRejected("purge/embargo left an empty chronological split")
    means, scales = _normalization(split.train, config.feature_schema)
    matrices = {
        "train": _matrix(split.train, config.feature_schema, means, scales),
        "validation": _matrix(split.validation, config.feature_schema, means, scales),
        "test": _matrix(split.test, config.feature_schema, means, scales),
    }
    labels = {
        "train": [item.label for item in split.train],
        "validation": [item.label for item in split.validation],
        "test": [item.label for item in split.test],
    }
    ordered = tuple(sorted(observations, key=lambda item: (item.decided_at_utc, item.observation_id)))
    dataset_sha256 = _sha256_json([item.to_dict() for item in ordered])
    trial_results: list[dict[str, object]] = []
    successful: list[tuple[float, Decimal, Decimal, tuple[float, ...], float, str]] = []
    for index, (l2_decimal, rate_decimal) in enumerate(PREREGISTERED_GRID, 1):
        trial_id = f"{config.cycle_id}.logistic.{index}"
        registration = {
            "event_type": "attempt_registered",
            "schema_version": SCHEMA_VERSION,
            "as_of_utc": as_of,
            "trial_id": trial_id,
            "dataset_sha256": dataset_sha256,
            "feature_schema": config.feature_schema,
            "hyperparameters": {"l2": l2_decimal, "learning_rate": rate_decimal},
            "iterations": config.iterations,
            "random_seed": config.random_seed,
            "metrics_viewed": False,
        }
        _append_event(attempt_ledger_path, registration)
        try:
            weights, bias = _fit_logistic(
                matrices["train"],
                labels["train"],
                l2=float(l2_decimal),
                learning_rate=float(rate_decimal),
                iterations=config.iterations,
                seed=config.random_seed,
            )
            validation_probabilities = _predict(matrices["validation"], weights, bias)
            score = _log_loss(labels["validation"], validation_probabilities)
            metrics = {"validation_log_loss": score}
            result = {
                "event_type": "attempt_result",
                "schema_version": SCHEMA_VERSION,
                "as_of_utc": as_of,
                "trial_id": trial_id,
                "status": "completed",
                "metrics": metrics,
            }
            _append_event(attempt_ledger_path, result)
            trial_results.append({**result, "hyperparameters": registration["hyperparameters"]})
            successful.append((score, l2_decimal, rate_decimal, weights, bias, trial_id))
        except Exception as exc:
            failure = {
                "event_type": "attempt_result",
                "schema_version": SCHEMA_VERSION,
                "as_of_utc": as_of,
                "trial_id": trial_id,
                "status": "failed",
                "reason_code": type(exc).__name__,
                "metrics": {},
            }
            _append_event(attempt_ledger_path, failure)
            trial_results.append({**failure, "hyperparameters": registration["hyperparameters"]})
    if not successful:
        raise MetaTrainingError("all pre-registered trials failed")

    _, best_l2, best_rate, weights, bias, best_trial_id = min(
        successful, key=lambda item: (item[0], item[1], item[2])
    )
    raw_probabilities = {
        name: _predict(matrices[name], weights, bias) for name in ("train", "validation", "test")
    }
    calibration_slope, calibration_intercept = _fit_calibrator(
        raw_probabilities["validation"], labels["validation"], config.calibration_iterations
    )
    probabilities = {
        name: _calibrate(values, calibration_slope, calibration_intercept)
        for name, values in raw_probabilities.items()
    }
    split_observations = {"train": split.train, "validation": split.validation, "test": split.test}
    metrics = {
        name: _group_metrics(items, probabilities[name], evidence_eligible=evidence.eligible)
        for name, items in split_observations.items()
    }
    baseline = {
        name: _group_metrics(
            items,
            _baseline_probabilities(split.train, len(items)),
            # The baseline is the parent/no-overlay policy: classification uses
            # train prevalence while participation remains exactly one.
            evidence_eligible=False,
        )
        for name, items in split_observations.items()
    }
    model_payload = {
        "model_family": "logistic_meta_labeler",
        "feature_schema": config.feature_schema,
        "means": means,
        "scales": scales,
        "weights": weights,
        "bias": bias,
        "calibration_slope": calibration_slope,
        "calibration_intercept": calibration_intercept,
        "max_standard_score": config.max_standard_score,
        "thresholds": {
            "veto_at_or_below": "0.20",
            "reduce_025_at_or_below": "0.30",
            "reduce_050_at_or_below": "0.40",
            "reduce_075_below": "0.45",
            "abstain_below": "0.55",
            "accept_at_or_above": "0.55",
        },
    }
    artifact_id = "meta_" + _sha256_json(
        {"dataset_sha256": dataset_sha256, "config": config.to_dict(), "model": model_payload}
    )[:24]
    artifact = {
        "schema_version": SCHEMA_VERSION,
        "artifact_id": artifact_id,
        "cycle_id": config.cycle_id,
        "as_of_utc": as_of,
        "dataset_sha256": dataset_sha256,
        "best_trial_id": best_trial_id,
        "hyperparameters": {"l2": best_l2, "learning_rate": best_rate},
        "minimum_evidence": evidence.to_dict(),
        "model": model_payload,
        "authority": "RESEARCH_OVERLAY_ONLY",
        "allowed_actions": tuple(item.value for item in MetaAction),
        "allowed_participation_factors": ("0", "0.25", "0.50", "0.75", "1"),
    }
    artifact_path, artifact_sha256 = _write_content_addressed(output_dir, "meta-model", artifact)
    model = BoundedMetaLabeler(
        artifact_id=artifact_id,
        feature_schema=config.feature_schema,
        means=means,
        scales=scales,
        weights=weights,
        bias=bias,
        calibration_slope=calibration_slope,
        calibration_intercept=calibration_intercept,
        evidence_eligible=evidence.eligible,
        max_standard_score=float(config.max_standard_score),
    )
    report: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "cycle_id": config.cycle_id,
        "as_of_utc": as_of,
        "dataset_sha256": dataset_sha256,
        "artifact_sha256": artifact_sha256,
        "artifact_id": artifact_id,
        "config": config.to_dict(),
        "split": {
            "train_ids": tuple(item.observation_id for item in split.train),
            "validation_ids": tuple(item.observation_id for item in split.validation),
            "test_ids": tuple(item.observation_id for item in split.test),
            "purged_ids": split.purged_ids,
            "embargoed_ids": split.embargoed_ids,
        },
        "normalization_learned_from": "train_only",
        "calibration_learned_from": "validation_only_after_trial_selection",
        "sealed_test_used_for_selection": False,
        "minimum_evidence": evidence.to_dict(),
        "trials": tuple(trial_results),
        "selected_trial_id": best_trial_id,
        "metrics": metrics,
        "baseline": {"name": "train_prevalence_no_overlay", "metrics": baseline},
        "gate_result": "EVIDENCE_ELIGIBLE" if evidence.eligible else "ABSTAIN_INSUFFICIENT_EVIDENCE",
    }
    report_path, report_sha256 = _write_content_addressed(output_dir, "meta-report", report)
    return TrainingResult(
        model=model,
        artifact_path=artifact_path,
        artifact_sha256=artifact_sha256,
        report_path=report_path,
        report_sha256=report_sha256,
        report=report,
        evidence=evidence,
    )
