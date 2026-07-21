"""Point-in-time dataset provenance, corporate actions, and leakage guards."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Iterable, Sequence

from .data import Feed, canonical_sha256, require_feed, require_utc


class DatasetError(ValueError):
    """Raised when a dataset cannot be reproduced without ambiguity."""


class CorporateActionType(str, Enum):
    SPLIT = "split"
    DIVIDEND = "dividend"
    SYMBOL_CHANGE = "symbol_change"
    MERGER = "merger"
    SPINOFF = "spinoff"


@dataclass(frozen=True, slots=True)
class CorporateAction:
    action_id: str
    symbol: str
    action_type: CorporateActionType | str
    effective_at_utc: datetime
    available_at_utc: datetime
    source: str
    source_checksum: str
    split_factor: Decimal | None = None
    cash_amount: Decimal | None = None
    new_symbol: str | None = None

    def __post_init__(self) -> None:
        for name in ("action_id", "symbol", "source", "source_checksum"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise DatasetError(f"{name} cannot be blank")
        checksum = self.source_checksum.lower()
        if len(checksum) != 64:
            raise DatasetError("source_checksum must be full SHA-256 hex")
        try:
            int(checksum, 16)
        except ValueError as exc:
            raise DatasetError("source_checksum must be full SHA-256 hex") from exc
        object.__setattr__(self, "source_checksum", checksum)
        object.__setattr__(self, "symbol", self.symbol.strip().upper())
        try:
            object.__setattr__(self, "action_type", CorporateActionType(self.action_type))
        except ValueError as exc:
            raise DatasetError("unknown corporate action type") from exc
        effective = require_utc(self.effective_at_utc, "effective_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        object.__setattr__(self, "effective_at_utc", effective)
        object.__setattr__(self, "available_at_utc", available)
        for name in ("split_factor", "cash_amount"):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                    raise DatasetError(f"{name} must be a finite positive Decimal")
        if self.action_type is CorporateActionType.SPLIT and self.split_factor is None:
            raise DatasetError("split action requires split_factor")
        if self.action_type is CorporateActionType.DIVIDEND and self.cash_amount is None:
            raise DatasetError("dividend action requires cash_amount")
        if self.action_type is CorporateActionType.SYMBOL_CHANGE:
            if not self.new_symbol or not self.new_symbol.strip():
                raise DatasetError("symbol change requires new_symbol")
            object.__setattr__(self, "new_symbol", self.new_symbol.strip().upper())

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)

    def require_known_as_of(self, as_of_utc: datetime) -> None:
        if self.available_at_utc > require_utc(as_of_utc, "as_of_utc"):
            raise DatasetError(
                f"corporate action {self.action_id} was not available at snapshot time"
            )


def _normalized_hashes(values: Iterable[str], name: str) -> tuple[str, ...]:
    result: list[str] = []
    for value in values:
        if not isinstance(value, str) or len(value) != 64:
            raise DatasetError(f"{name} entries must be SHA-256 hex digests")
        try:
            int(value, 16)
        except ValueError as exc:
            raise DatasetError(f"{name} entries must be SHA-256 hex digests") from exc
        result.append(value.lower())
    if len(result) != len(set(result)):
        raise DatasetError(f"{name} contains duplicate digests")
    return tuple(sorted(result))


@dataclass(frozen=True, slots=True)
class DatasetManifest:
    """Everything needed to recreate the exact point-in-time dataset."""

    feed: Feed | str
    source: str
    as_of_utc: datetime
    created_at_utc: datetime
    window_start_utc: datetime
    window_end_utc: datetime
    calendar_name: str
    calendar_version: str
    calendar_hash: str
    raw_event_hashes: tuple[str, ...]
    normalization_version: str
    feature_version: str
    label_version: str
    sentiment_version: str
    corporate_actions: tuple[CorporateAction, ...]
    corporate_action_policy: str
    universe_hash: str
    missing_data_hash: str
    correction_log_hash: str
    code_hash: str
    dependency_hash: str
    purge_before: timedelta
    embargo_after: timedelta
    schema_version: str = "1"

    def __post_init__(self) -> None:
        object.__setattr__(self, "feed", require_feed(self.feed))
        as_of = require_utc(self.as_of_utc, "as_of_utc")
        created = require_utc(self.created_at_utc, "created_at_utc")
        start = require_utc(self.window_start_utc, "window_start_utc")
        end = require_utc(self.window_end_utc, "window_end_utc")
        if not start < end <= as_of:
            raise DatasetError("dataset window must satisfy start < end <= as_of")
        if created < as_of:
            raise DatasetError("created_at_utc cannot precede snapshot as_of_utc")
        object.__setattr__(self, "as_of_utc", as_of)
        object.__setattr__(self, "created_at_utc", created)
        object.__setattr__(self, "window_start_utc", start)
        object.__setattr__(self, "window_end_utc", end)
        for name in (
            "calendar_name",
            "calendar_version",
            "source",
            "normalization_version",
            "feature_version",
            "label_version",
            "sentiment_version",
            "corporate_action_policy",
            "schema_version",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise DatasetError(f"{name} cannot be blank")
        for name in (
            "calendar_hash",
            "universe_hash",
            "missing_data_hash",
            "correction_log_hash",
            "code_hash",
            "dependency_hash",
        ):
            object.__setattr__(
                self, name, _normalized_hashes((getattr(self, name),), name)[0]
            )
        object.__setattr__(
            self,
            "raw_event_hashes",
            _normalized_hashes(self.raw_event_hashes, "raw_event_hashes"),
        )
        actions = tuple(sorted(self.corporate_actions, key=lambda action: action.action_id))
        if len(actions) != len({action.action_id for action in actions}):
            raise DatasetError("duplicate corporate action IDs")
        for action in actions:
            action.require_known_as_of(as_of)
        object.__setattr__(self, "corporate_actions", actions)
        if self.purge_before < timedelta(0) or self.embargo_after < timedelta(0):
            raise DatasetError("purge and embargo durations cannot be negative")

    @property
    def corporate_action_hashes(self) -> tuple[str, ...]:
        return tuple(sorted(action.checksum for action in self.corporate_actions))

    @property
    def data_snapshot_id(self) -> str:
        return "dataset_" + canonical_sha256(self)

    @property
    def manifest_hash(self) -> str:
        return canonical_sha256(self)

    def require_event_feed(self, feeds: Iterable[Feed | str]) -> None:
        for value in feeds:
            if require_feed(value) is not self.feed:
                raise DatasetError("mixed feed provenance is forbidden")


@dataclass(frozen=True, slots=True)
class LabelWindow:
    example_id: str
    feature_at_utc: datetime
    label_start_utc: datetime
    label_end_utc: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.example_id, str) or not self.example_id.strip():
            raise DatasetError("example_id cannot be blank")
        for name in ("feature_at_utc", "label_start_utc", "label_end_utc"):
            object.__setattr__(self, name, require_utc(getattr(self, name), name))
        if self.label_start_utc < self.feature_at_utc:
            raise DatasetError("label cannot begin before feature availability")
        if self.label_end_utc <= self.label_start_utc:
            raise DatasetError("label window must have positive duration")


@dataclass(frozen=True, slots=True)
class PurgeEmbargoPolicy:
    purge_before: timedelta
    embargo_after: timedelta

    def __post_init__(self) -> None:
        if self.purge_before < timedelta(0) or self.embargo_after < timedelta(0):
            raise DatasetError("purge and embargo durations cannot be negative")

    def conflicts(self, training: LabelWindow, validation: LabelWindow) -> bool:
        """Return whether training information can leak into validation.

        Besides direct label overlap, examples whose feature timestamp is in
        the configured purge interval before validation or embargo interval
        after validation are removed.
        """

        direct_overlap = (
            training.label_start_utc < validation.label_end_utc
            and training.label_end_utc > validation.label_start_utc
        )
        purge_start = validation.feature_at_utc - self.purge_before
        embargo_end = validation.label_end_utc + self.embargo_after
        boundary_conflict = purge_start <= training.feature_at_utc < embargo_end
        label_reaches_validation = training.label_end_utc > purge_start and (
            training.label_start_utc < validation.label_start_utc
        )
        return direct_overlap or boundary_conflict or label_reaches_validation

    def filter_training(
        self,
        training: Sequence[LabelWindow],
        validation: Sequence[LabelWindow],
    ) -> tuple[LabelWindow, ...]:
        return tuple(
            example
            for example in training
            if not any(self.conflicts(example, holdout) for holdout in validation)
        )
