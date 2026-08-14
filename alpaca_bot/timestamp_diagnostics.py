"""Sanitized, fail-closed timestamp failure classification.

No exception message or provider payload is retained.  The fixed stage and
relation codes are sufficient to distinguish provider binding, bar
availability, clock regression, and evaluation-time failures.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum

from .data import TimestampIntegrityError, require_utc


class TimestampFailureStage(str, Enum):
    REQUEST_CLOCK = "REQUEST_CLOCK"
    PROVIDER_BINDING = "PROVIDER_BINDING"
    BAR_AVAILABILITY = "BAR_AVAILABILITY"
    DECISION_CLOCK = "DECISION_CLOCK"
    STRATEGY_EVALUATION = "STRATEGY_EVALUATION"
    QUOTE_ADMISSION = "QUOTE_ADMISSION"


class TimestampRelation(str, Enum):
    INVALID_OR_UNORDERED_PROVIDER_TIMESTAMP = "INVALID_OR_UNORDERED_PROVIDER_TIMESTAMP"
    BAR_AVAILABLE_AFTER_DECISION = "BAR_AVAILABLE_AFTER_DECISION"
    CLOCK_REGRESSED_DURING_READ = "CLOCK_REGRESSED_DURING_READ"
    EVALUATION_CLOCK_REJECTED_CLOSED_BAR = "EVALUATION_CLOCK_REJECTED_CLOSED_BAR"
    REQUEST_CLOCK_INVALID = "REQUEST_CLOCK_INVALID"
    QUOTE_AVAILABILITY_EXCEEDS_SKEW_BOUND = (
        "QUOTE_AVAILABILITY_EXCEEDS_SKEW_BOUND"
    )


@dataclass(frozen=True, slots=True)
class SanitizedTimestampFailure(TimestampIntegrityError):
    stage_code: TimestampFailureStage
    relation_code: TimestampRelation
    symbol: str | None
    requested_at_utc: datetime | None
    observed_at_utc: datetime | None
    latest_bar_end_at_utc: datetime | None = None
    latest_bar_available_at_utc: datetime | None = None
    latest_quote_available_at_utc: datetime | None = None
    exception_class: str = "TimestampIntegrityError"
    exception_message_recorded: bool = False
    raw_provider_payload_recorded: bool = False

    def __post_init__(self) -> None:
        if self.requested_at_utc is not None:
            object.__setattr__(
                self,
                "requested_at_utc",
                require_utc(self.requested_at_utc, "requested_at_utc"),
            )
        if self.observed_at_utc is not None:
            object.__setattr__(
                self,
                "observed_at_utc",
                require_utc(self.observed_at_utc, "observed_at_utc"),
            )
        if self.latest_bar_end_at_utc is not None:
            object.__setattr__(
                self,
                "latest_bar_end_at_utc",
                require_utc(self.latest_bar_end_at_utc, "latest_bar_end_at_utc"),
            )
        if self.latest_bar_available_at_utc is not None:
            object.__setattr__(
                self,
                "latest_bar_available_at_utc",
                require_utc(
                    self.latest_bar_available_at_utc, "latest_bar_available_at_utc"
                ),
            )
        if self.latest_quote_available_at_utc is not None:
            object.__setattr__(
                self,
                "latest_quote_available_at_utc",
                require_utc(
                    self.latest_quote_available_at_utc,
                    "latest_quote_available_at_utc",
                ),
            )
        if (
            self.exception_message_recorded is not False
            or self.raw_provider_payload_recorded is not False
        ):
            raise ValueError("timestamp diagnostics cannot retain messages or payloads")

    def __str__(self) -> str:
        return f"{self.stage_code.value}:{self.relation_code.value}"

    def to_evidence(self) -> dict[str, object]:
        return {
            "failure_stage_code": self.stage_code.value,
            "timestamp_relation_code": self.relation_code.value,
            "failure_symbol": self.symbol,
            "requested_at_utc": self.requested_at_utc,
            "observed_at_utc": self.observed_at_utc,
            "latest_bar_end_at_utc": self.latest_bar_end_at_utc,
            "latest_bar_available_at_utc": self.latest_bar_available_at_utc,
            "latest_quote_available_at_utc": self.latest_quote_available_at_utc,
            "exception_class": self.exception_class,
            "exception_message_recorded": False,
            "raw_provider_payload_recorded": False,
        }


__all__ = ["SanitizedTimestampFailure", "TimestampFailureStage", "TimestampRelation"]
