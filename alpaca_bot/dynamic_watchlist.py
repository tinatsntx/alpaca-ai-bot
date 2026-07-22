"""Broker-neutral V10 liquid-catalyst premarket watchlist.

This module owns no credentials, network client, broker client, order intent,
client order ID, or execution adapter.  It converts already timestamped,
point-in-time observations into one deterministic, immutable shadow snapshot.
The frozen four-ETF control strategy remains outside this module.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import IntEnum
import hashlib
import json
import os
from pathlib import Path
from types import MappingProxyType
from typing import Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

from .domain import canonical_json, finite_decimal, require_identifier, require_symbol, require_utc
from .market_calendar import (
    CalendarUnavailable,
    MarketClosed,
    OfficialSessionCalendar,
)
from .path_identity import canonical_path, path_has_link_component


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
STRATEGY_ID = "LIQUID_CATALYST_GAPUP_ORB30_LONG_V1"
SELECTION_POLICY_ID = "PREMARKET_LIQUID_CATALYST_WATCHLIST_V1"
ENTRY_PARENT = "ORB_30M_EXPIRY_5M_V1"
AUTHORITY = "SHADOW_ONLY"
EDGE_CLAIM = "NONE"
MAXIMUM_FINAL_WATCHLIST_SYMBOLS = 5
PREMARKET_START = time(4, 0)
WATCHLIST_CUTOFF = time(9, 25)
APPROVED_EXCHANGES = frozenset({"NASDAQ", "NYSE", "NYSE_AMERICAN"})
POSITIVE_EVENT_TYPES = frozenset(
    {
        "EARNINGS_BEAT_NONNEGATIVE_GUIDANCE",
        "RAISED_GUIDANCE",
        "DEFINITIVE_ACQUISITION",
        "REGULATORY_OR_CLINICAL_APPROVAL",
        "MATERIAL_CONTRACT_OR_CUSTOMER_AWARD",
        "OTHER_APPROVED_POSITIVE_FUNDAMENTAL",
    }
)
NEGATIVE_OR_EXCLUDED_EVENT_TYPES = frozenset(
    {
        "RUMOR_ONLY",
        "SOCIAL_PROMOTION",
        "DILUTIVE_FINANCING",
        "REGISTERED_OR_DIRECT_OFFERING",
        "REVERSE_SPLIT",
        "BANKRUPTCY_OR_DISTRESS",
        "STALE_OR_RECYCLED_ARTICLE",
        "CONFLICTING_PRIMARY_SOURCES",
        "UNEXPLAINED_GAP",
        "ANALYST_PRICE_TARGET_CHATTER",
        "MACRO_ONLY",
    }
)


class DynamicWatchlistError(RuntimeError):
    """A point-in-time watchlist could not be safely produced or verified."""


class SourceTier(IntEnum):
    PRIMARY = 1
    PROFESSIONAL_NEWS = 2
    SOCIAL_CORROBORATION = 3


@dataclass(frozen=True, slots=True)
class SecurityStatusDecision:
    allow_new_entry: bool
    management_action: str
    reason_code: str


def security_status_decision(
    status: str,
    *,
    lifecycle: str = "NO_POSITION",
) -> SecurityStatusDecision:
    """Return a pure owner-scoped halt/LULD response with no mutation ability."""

    selected_status = _normalized_token(status, "status")
    selected_lifecycle = _normalized_token(lifecycle, "lifecycle")
    existing_exposure = selected_lifecycle in {"PARTIAL_FILL", "OPEN_POSITION"}
    if selected_status == "NORMAL":
        return SecurityStatusDecision(True, "NONE", "SECURITY_STATUS_NORMAL")
    if selected_status == "RESUMED":
        return SecurityStatusDecision(
            False,
            "REQUIRE_FRESH_QUOTE_SPREAD_BAR_AND_RECONCILIATION",
            "RESUME_REVALIDATION_REQUIRED",
        )
    if selected_status in {"HALTED", "LULD_CONSTRAINED"}:
        return SecurityStatusDecision(
            False,
            (
                "OWNER_SCOPED_MANAGE_EXISTING_EXPOSURE"
                if existing_exposure
                else "NO_NEW_ENTRIES"
            ),
            "SECURITY_HALTED" if selected_status == "HALTED" else "LULD_CONSTRAINED",
        )
    return SecurityStatusDecision(False, "NO_NEW_ENTRIES", "SECURITY_STATUS_UNKNOWN_OR_STALE")


def _utc(value: datetime, name: str) -> datetime:
    return require_utc(value, name)


def _decimal(
    value: Decimal | int | str,
    name: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> Decimal:
    return finite_decimal(value, name, positive=positive, nonnegative=nonnegative)


def _normalized_token(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")
    return value.strip().upper()


def _utc_text(value: datetime) -> str:
    return _utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _sha256(value: str, name: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


@dataclass(frozen=True, slots=True)
class DataPlanEntitlement:
    market_data_plan: str
    real_time_equity_feed: str
    websocket_symbol_limit: int | None
    screener_access: str
    news_access: str
    historical_limitations: str
    observed_at_utc: datetime

    def __post_init__(self) -> None:
        plan = _normalized_token(self.market_data_plan, "market_data_plan")
        feed = _normalized_token(self.real_time_equity_feed, "real_time_equity_feed")
        if feed not in {"IEX", "SIP"}:
            raise ValueError("real_time_equity_feed must be IEX or SIP")
        limit = self.websocket_symbol_limit
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0
        ):
            raise ValueError("websocket_symbol_limit must be a positive integer or null")
        object.__setattr__(self, "market_data_plan", plan)
        object.__setattr__(self, "real_time_equity_feed", feed)
        object.__setattr__(
            self, "screener_access", _normalized_token(self.screener_access, "screener_access")
        )
        object.__setattr__(self, "news_access", _normalized_token(self.news_access, "news_access"))
        object.__setattr__(
            self,
            "historical_limitations",
            _normalized_token(self.historical_limitations, "historical_limitations"),
        )
        object.__setattr__(self, "observed_at_utc", _utc(self.observed_at_utc, "observed_at_utc"))

    @property
    def scanner_data_status(self) -> str:
        return "IEX_ONLY" if self.real_time_equity_feed == "IEX" else "SIP"

    @property
    def promotion_eligibility(self) -> str:
        if self.real_time_equity_feed == "IEX":
            return "INELIGIBLE_DATA_COVERAGE"
        return "DATA_COVERAGE_ELIGIBLE_OTHER_GATES_REQUIRED"

    def to_dict(self) -> dict[str, object]:
        return {
            "market_data_plan": self.market_data_plan,
            "real_time_equity_feed": self.real_time_equity_feed,
            "websocket_symbol_limit": self.websocket_symbol_limit,
            "screener_access": self.screener_access,
            "news_access": self.news_access,
            "historical_limitations": self.historical_limitations,
            "observed_at_utc": _utc_text(self.observed_at_utc),
            "scanner_data_status": self.scanner_data_status,
            "promotion_eligibility": self.promotion_eligibility,
        }


@dataclass(frozen=True, slots=True)
class AssetEligibilityEvidence:
    symbol: str
    observed_at_utc: datetime
    available_at_utc: datetime
    exchange: str
    security_type: str
    active: bool
    tradable: bool
    fractionable: bool
    otc: bool
    leveraged_or_inverse: bool
    ipo_date: date | None
    metadata_complete: bool
    security_status: str
    security_status_at_utc: datetime | None
    corporate_action_status: str
    last_reverse_split_at_utc: datetime | None = None
    sector: str | None = None
    concentration_cluster: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        observed = _utc(self.observed_at_utc, "observed_at_utc")
        available = _utc(self.available_at_utc, "available_at_utc")
        if available < observed:
            raise ValueError("asset evidence cannot be available before observation")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(self, "exchange", _normalized_token(self.exchange, "exchange"))
        object.__setattr__(
            self, "security_type", _normalized_token(self.security_type, "security_type")
        )
        object.__setattr__(
            self, "security_status", _normalized_token(self.security_status, "security_status")
        )
        object.__setattr__(
            self,
            "corporate_action_status",
            _normalized_token(self.corporate_action_status, "corporate_action_status"),
        )
        if self.security_status_at_utc is not None:
            object.__setattr__(
                self,
                "security_status_at_utc",
                _utc(self.security_status_at_utc, "security_status_at_utc"),
            )
        if self.last_reverse_split_at_utc is not None:
            object.__setattr__(
                self,
                "last_reverse_split_at_utc",
                _utc(self.last_reverse_split_at_utc, "last_reverse_split_at_utc"),
            )

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "observed_at_utc": _utc_text(self.observed_at_utc),
            "available_at_utc": _utc_text(self.available_at_utc),
            "exchange": self.exchange,
            "security_type": self.security_type,
            "active": self.active,
            "tradable": self.tradable,
            "fractionable": self.fractionable,
            "otc": self.otc,
            "leveraged_or_inverse": self.leveraged_or_inverse,
            "ipo_date": None if self.ipo_date is None else self.ipo_date.isoformat(),
            "metadata_complete": self.metadata_complete,
            "security_status": self.security_status,
            "security_status_at_utc": (
                None
                if self.security_status_at_utc is None
                else _utc_text(self.security_status_at_utc)
            ),
            "corporate_action_status": self.corporate_action_status,
            "last_reverse_split_at_utc": (
                None
                if self.last_reverse_split_at_utc is None
                else _utc_text(self.last_reverse_split_at_utc)
            ),
            "sector": self.sector,
            "concentration_cluster": self.concentration_cluster,
        }


@dataclass(frozen=True, slots=True)
class CatalystRecord:
    catalyst_id: str
    symbol: str
    event_type: str
    direction: str
    materiality: Decimal
    source_tier: SourceTier | int
    source_name: str
    source_record_id: str
    published_at_utc: datetime
    first_available_at_utc: datetime
    updated_at_utc: datetime
    headline_hash: str
    content_hash: str
    novelty: str
    duplicate_group_id: str
    contradiction_status: str
    rumor_status: str
    manipulation_risk: str
    classifier_model_id: str
    classifier_prompt_id: str
    classifier_schema_version: str
    classification_confidence: Decimal
    reason_codes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "catalyst_id", require_identifier(self.catalyst_id, "catalyst_id"))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        for name in (
            "event_type",
            "direction",
            "novelty",
            "contradiction_status",
            "rumor_status",
            "manipulation_risk",
        ):
            object.__setattr__(self, name, _normalized_token(getattr(self, name), name))
        tier = SourceTier(self.source_tier)
        object.__setattr__(self, "source_tier", tier)
        materiality = _decimal(self.materiality, "materiality", nonnegative=True)
        confidence = _decimal(
            self.classification_confidence,
            "classification_confidence",
            nonnegative=True,
        )
        if materiality not in {Decimal("1"), Decimal("2"), Decimal("3")} or confidence > 1:
            raise ValueError("catalyst materiality or confidence is outside its bound")
        object.__setattr__(self, "materiality", materiality)
        object.__setattr__(self, "classification_confidence", confidence)
        published = _utc(self.published_at_utc, "published_at_utc")
        available = _utc(self.first_available_at_utc, "first_available_at_utc")
        updated = _utc(self.updated_at_utc, "updated_at_utc")
        if available < published or updated < published:
            raise ValueError("catalyst timestamps are not causal")
        object.__setattr__(self, "published_at_utc", published)
        object.__setattr__(self, "first_available_at_utc", available)
        object.__setattr__(self, "updated_at_utc", updated)
        for name in ("headline_hash", "content_hash"):
            value = getattr(self, name)
            if not isinstance(value, str) or len(value) != 64 or any(
                char not in "0123456789abcdef" for char in value
            ):
                raise ValueError(f"{name} must be lowercase SHA-256")
        for name in (
            "source_record_id",
            "duplicate_group_id",
            "classifier_model_id",
            "classifier_prompt_id",
            "classifier_schema_version",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        if not isinstance(self.source_name, str) or not self.source_name.strip():
            raise ValueError("source_name is required")
        object.__setattr__(self, "reason_codes", tuple(dict.fromkeys(self.reason_codes)))

    def to_dict(self) -> dict[str, object]:
        return {
            "catalyst_id": self.catalyst_id,
            "symbol": self.symbol,
            "event_type": self.event_type,
            "direction": self.direction,
            "materiality": format(self.materiality, "f"),
            "source_tier": int(self.source_tier),
            "source_name": self.source_name,
            "source_record_id": self.source_record_id,
            "published_at_utc": _utc_text(self.published_at_utc),
            "first_available_at_utc": _utc_text(self.first_available_at_utc),
            "updated_at_utc": _utc_text(self.updated_at_utc),
            "headline_hash": self.headline_hash,
            "content_hash": self.content_hash,
            "novelty": self.novelty,
            "duplicate_group_id": self.duplicate_group_id,
            "contradiction_status": self.contradiction_status,
            "rumor_status": self.rumor_status,
            "manipulation_risk": self.manipulation_risk,
            "classifier_model_id": self.classifier_model_id,
            "classifier_prompt_id": self.classifier_prompt_id,
            "classifier_schema_version": self.classifier_schema_version,
            "classification_confidence": format(self.classification_confidence, "f"),
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True, slots=True)
class HistoricalSecurityEligibilityEvidence:
    """Causal security eligibility as known at one historical 09:25 cutoff."""

    symbol: str
    session_date: date
    official_session_sha256: str
    eligible: bool
    available_at_utc: datetime
    source_record_sha256s: tuple[str, ...]
    reason_codes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        if not isinstance(self.session_date, date) or isinstance(
            self.session_date, datetime
        ):
            raise TypeError("historical security session_date must be a date")
        if not isinstance(self.eligible, bool):
            raise TypeError("historical security eligible must be boolean")
        session_hash = _sha256(
            self.official_session_sha256,
            "historical security official_session_sha256",
        )
        available = _utc(
            self.available_at_utc,
            "historical security available_at_utc",
        )
        hashes = tuple(
            _sha256(value, "historical security source_record_sha256")
            for value in self.source_record_sha256s
        )
        if not hashes or len(hashes) != len(set(hashes)):
            raise ValueError(
                "historical security evidence requires unique SHA-256 lineage"
            )
        reasons = tuple(
            require_identifier(value, "historical security reason_code")
            for value in self.reason_codes
        )
        if len(reasons) != len(set(reasons)):
            raise ValueError("historical security reason codes must be unique")
        if self.eligible and reasons:
            raise ValueError("eligible historical security evidence cannot be blocked")
        if not self.eligible and not reasons:
            raise ValueError(
                "ineligible historical security evidence requires reasons"
            )
        object.__setattr__(self, "official_session_sha256", session_hash)
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(self, "source_record_sha256s", hashes)
        object.__setattr__(self, "reason_codes", reasons)

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "session_date": self.session_date.isoformat(),
            "official_session_sha256": self.official_session_sha256,
            "eligible": self.eligible,
            "available_at_utc": _utc_text(self.available_at_utc),
            "source_record_sha256s": list(self.source_record_sha256s),
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True, slots=True)
class HistoricalPremarketVolumeEvidence:
    """One causal prior-session numerator for the exact 09:25 New York cutoff."""

    symbol: str
    session_date: date
    cutoff_utc: datetime
    available_at_utc: datetime
    cumulative_share_volume: Decimal
    feed: str
    official_session_sha256: str
    source_record_sha256s: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        if not isinstance(self.session_date, date) or isinstance(
            self.session_date, datetime
        ):
            raise TypeError("historical session_date must be a date")
        cutoff = _utc(self.cutoff_utc, "historical cutoff_utc")
        available = _utc(self.available_at_utc, "historical available_at_utc")
        if available < cutoff:
            raise ValueError("historical volume cannot be available before its cutoff")
        local_cutoff = cutoff.astimezone(NEW_YORK)
        if (
            local_cutoff.date() != self.session_date
            or local_cutoff.time().replace(tzinfo=None) != WATCHLIST_CUTOFF
        ):
            raise ValueError("historical volume cutoff must be exactly 09:25 New York")
        feed = _normalized_token(self.feed, "historical feed")
        if feed not in {"IEX", "SIP"}:
            raise ValueError("historical feed must be IEX or SIP")
        hashes = tuple(
            _sha256(value, "historical source_record_sha256")
            for value in self.source_record_sha256s
        )
        if not hashes or len(hashes) != len(set(hashes)):
            raise ValueError("historical source hashes must be nonempty and unique")
        object.__setattr__(self, "cutoff_utc", cutoff)
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(
            self,
            "cumulative_share_volume",
            _decimal(
                self.cumulative_share_volume,
                "historical cumulative_share_volume",
                nonnegative=True,
            ),
        )
        object.__setattr__(self, "feed", feed)
        object.__setattr__(
            self,
            "official_session_sha256",
            _sha256(self.official_session_sha256, "official_session_sha256"),
        )
        object.__setattr__(self, "source_record_sha256s", hashes)

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "session_date": self.session_date.isoformat(),
            "cutoff_utc": _utc_text(self.cutoff_utc),
            "available_at_utc": _utc_text(self.available_at_utc),
            "cumulative_share_volume": format(self.cumulative_share_volume, "f"),
            "feed": self.feed,
            "official_session_sha256": self.official_session_sha256,
            "source_record_sha256s": list(self.source_record_sha256s),
        }


@dataclass(frozen=True, slots=True)
class PremarketSymbolObservation:
    symbol: str
    feed: str
    observed_at_utc: datetime
    available_at_utc: datetime
    prior_official_close: Decimal
    prior_close_split_consistent: bool
    premarket_reference_price: Decimal
    premarket_reference_source: str
    premarket_reference_event_at_utc: datetime
    premarket_share_volume: Decimal
    premarket_dollar_volume: Decimal
    premarket_volume_through_utc: datetime
    premarket_volume_source_record_sha256s: tuple[str, ...]
    historical_same_cutoff_volume_evidence: tuple[
        HistoricalPremarketVolumeEvidence, ...
    ]
    historical_security_eligibility_evidence: tuple[
        HistoricalSecurityEligibilityEvidence, ...
    ]
    regular_session_median_dollar_volume_20: Decimal
    regular_session_median_share_volume_20: Decimal
    atr_pct_20: Decimal
    bid_price: Decimal
    ask_price: Decimal
    quote_event_at_utc: datetime
    quote_available_at_utc: datetime
    asset: AssetEligibilityEvidence
    catalysts: tuple[CatalystRecord, ...] = ()
    premarket_trade_count: int | None = None
    premarket_vwap: Decimal | None = None
    premarket_high: Decimal | None = None
    premarket_low: Decimal | None = None
    displayed_bid_size: Decimal | None = None
    displayed_ask_size: Decimal | None = None
    candidate_seed_source: str = "BOUNDED_POINT_IN_TIME_UNIVERSE"
    atr_formula_id: str = "ATR_PCT_20_TRUE_RANGE_MEAN_V1"
    atr_source_session_count: int = 20

    def __post_init__(self) -> None:
        symbol = require_symbol(self.symbol)
        feed = _normalized_token(self.feed, "feed")
        if feed not in {"IEX", "SIP"}:
            raise ValueError("feed must be IEX or SIP")
        observed = _utc(self.observed_at_utc, "observed_at_utc")
        available = _utc(self.available_at_utc, "available_at_utc")
        quote_available = _utc(self.quote_available_at_utc, "quote_available_at_utc")
        volume_through = _utc(
            self.premarket_volume_through_utc, "premarket_volume_through_utc"
        )
        reference_event = _utc(
            self.premarket_reference_event_at_utc,
            "premarket_reference_event_at_utc",
        )
        quote_event = _utc(self.quote_event_at_utc, "quote_event_at_utc")
        if available < observed:
            raise ValueError("premarket observation availability is noncausal")
        if observed < volume_through or available < volume_through:
            raise ValueError("premarket volume cannot be observed before its cutoff")
        if self.asset.symbol != symbol:
            raise ValueError("asset evidence symbol mismatch")
        catalysts = tuple(self.catalysts)
        if any(item.symbol != symbol for item in catalysts):
            raise ValueError("catalyst symbol mismatch")
        object.__setattr__(self, "symbol", symbol)
        object.__setattr__(self, "feed", feed)
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(self, "quote_available_at_utc", quote_available)
        object.__setattr__(self, "premarket_volume_through_utc", volume_through)
        object.__setattr__(self, "premarket_reference_event_at_utc", reference_event)
        object.__setattr__(self, "quote_event_at_utc", quote_event)
        object.__setattr__(self, "catalysts", catalysts)
        for name in (
            "prior_official_close",
            "premarket_reference_price",
            "bid_price",
            "ask_price",
        ):
            object.__setattr__(self, name, _decimal(getattr(self, name), name, positive=True))
        for name in (
            "premarket_share_volume",
            "premarket_dollar_volume",
            "regular_session_median_dollar_volume_20",
            "regular_session_median_share_volume_20",
            "atr_pct_20",
        ):
            object.__setattr__(
                self, name, _decimal(getattr(self, name), name, nonnegative=True)
            )
        current_volume_hashes = tuple(
            _sha256(value, "premarket_volume_source_record_sha256")
            for value in self.premarket_volume_source_record_sha256s
        )
        if not current_volume_hashes or len(current_volume_hashes) != len(
            set(current_volume_hashes)
        ):
            raise ValueError("premarket volume source hashes must be nonempty and unique")
        history = tuple(self.historical_same_cutoff_volume_evidence)
        if any(not isinstance(item, HistoricalPremarketVolumeEvidence) for item in history):
            raise TypeError("historical volume evidence rows are required")
        if any(item.symbol != symbol for item in history):
            raise ValueError("historical volume evidence symbol mismatch")
        unsorted_historical_eligibility = tuple(
            self.historical_security_eligibility_evidence
        )
        if any(
            not isinstance(item, HistoricalSecurityEligibilityEvidence)
            for item in unsorted_historical_eligibility
        ):
            raise TypeError("historical security eligibility rows are required")
        historical_eligibility = tuple(
            sorted(
                unsorted_historical_eligibility,
                key=lambda item: item.session_date,
            )
        )
        if any(item.symbol != symbol for item in historical_eligibility):
            raise ValueError("historical security eligibility symbol mismatch")
        if len({item.session_date for item in historical_eligibility}) != len(
            historical_eligibility
        ):
            raise ValueError("historical security eligibility sessions must be unique")
        object.__setattr__(
            self, "premarket_volume_source_record_sha256s", current_volume_hashes
        )
        object.__setattr__(self, "historical_same_cutoff_volume_evidence", history)
        object.__setattr__(
            self,
            "historical_security_eligibility_evidence",
            historical_eligibility,
        )
        for name in (
            "premarket_vwap",
            "premarket_high",
            "premarket_low",
            "displayed_bid_size",
            "displayed_ask_size",
        ):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _decimal(value, name, nonnegative=True))
        if self.premarket_trade_count is not None and (
            isinstance(self.premarket_trade_count, bool)
            or not isinstance(self.premarket_trade_count, int)
            or self.premarket_trade_count < 0
        ):
            raise ValueError("premarket_trade_count must be nonnegative or null")
        object.__setattr__(
            self,
            "candidate_seed_source",
            _normalized_token(self.candidate_seed_source, "candidate_seed_source"),
        )
        object.__setattr__(
            self,
            "premarket_reference_source",
            _normalized_token(
                self.premarket_reference_source, "premarket_reference_source"
            ),
        )
        if self.premarket_reference_source not in {
            "QUOTE_MIDPOINT",
            "LAST_ELIGIBLE_TRADE",
        }:
            raise ValueError("premarket_reference_source is not frozen V10 policy")
        if self.atr_formula_id != "ATR_PCT_20_TRUE_RANGE_MEAN_V1":
            raise ValueError("atr_formula_id is not frozen V10 policy")
        if self.atr_source_session_count != 20:
            raise ValueError("ATR20 requires exactly 20 eligible sessions")

    @property
    def historical_same_cutoff_share_volumes(self) -> tuple[Decimal, ...]:
        return tuple(
            item.cumulative_share_volume
            for item in self.historical_same_cutoff_volume_evidence
        )


def same_time_premarket_rvol_20(
    current_cumulative_volume: Decimal,
    historical_same_cutoff_volumes: Sequence[Decimal],
) -> Decimal | None:
    """Return current cumulative premarket volume / prior-20 same-cutoff median."""

    current = _decimal(
        current_cumulative_volume, "current_cumulative_volume", nonnegative=True
    )
    if len(historical_same_cutoff_volumes) != 20:
        return None
    ordered = sorted(
        _decimal(value, "historical_same_cutoff_volume", nonnegative=True)
        for value in historical_same_cutoff_volumes
    )
    median = (ordered[9] + ordered[10]) / Decimal("2")
    return None if median <= 0 else current / median


def _spread_bps(observation: PremarketSymbolObservation) -> Decimal | None:
    bid = observation.bid_price
    ask = observation.ask_price
    if ask < bid:
        return None
    midpoint = (bid + ask) / Decimal("2")
    if midpoint <= 0:
        return None
    return (ask - bid) / midpoint * Decimal("10000")


def _select_catalyst(
    catalysts: Sequence[CatalystRecord], cutoff_utc: datetime
) -> tuple[CatalystRecord | None, tuple[str, ...]]:
    reasons: list[str] = []
    groups: dict[str, list[CatalystRecord]] = {}
    for record in catalysts:
        groups.setdefault(record.duplicate_group_id, []).append(record)
    usable: list[CatalystRecord] = []
    for group in groups.values():
        first_times = {item.first_available_at_utc for item in group}
        if len(first_times) != 1:
            reasons.append("CATALYST_FIRST_AVAILABILITY_CONFLICT")
            continue
        available_versions = [
            item
            for item in group
            if item.published_at_utc <= cutoff_utc
            and item.first_available_at_utc <= cutoff_utc
            and item.updated_at_utc <= cutoff_utc
        ]
        if not available_versions:
            reasons.append("CATALYST_AFTER_CUTOFF")
            continue
        latest_updated_at = max(item.updated_at_utc for item in available_versions)
        latest_versions = [
            item for item in available_versions if item.updated_at_utc == latest_updated_at
        ]
        latest_signatures = {
            (
                item.event_type,
                item.direction,
                item.materiality,
                int(item.source_tier),
                item.headline_hash,
                item.content_hash,
                item.novelty,
                item.contradiction_status,
                item.rumor_status,
                item.manipulation_risk,
            )
            for item in latest_versions
        }
        if len(latest_signatures) != 1:
            reasons.append("CATALYST_LATEST_VERSION_CONFLICT")
            continue
        # A correction available by the cutoff supersedes the original while
        # the group's original first-availability timestamp remains fixed.
        usable.append(
            min(latest_versions, key=lambda item: item.catalyst_id)
        )
    authoritative = [item for item in usable if int(item.source_tier) <= 2]
    if any(
        item.direction != "POSITIVE"
        or item.event_type in NEGATIVE_OR_EXCLUDED_EVENT_TYPES
        for item in authoritative
    ):
        reasons.append("NEGATIVE_DILUTIVE_OR_EXCLUDED_CATALYST")
    positive = [
        item
        for item in authoritative
        if item.direction == "POSITIVE"
        and item.event_type in POSITIVE_EVENT_TYPES
        and item.novelty == "NOVEL"
        and item.contradiction_status == "CLEAR"
        and item.rumor_status == "CLEAR"
        and item.manipulation_risk in {"LOW", "NONE"}
    ]
    if not positive:
        if usable and all(item.source_tier is SourceTier.SOCIAL_CORROBORATION for item in usable):
            reasons.append("SOCIAL_ONLY_CANNOT_CREATE_CATALYST")
        reasons.append("NO_APPROVED_POSITIVE_CATALYST")
        return None, tuple(dict.fromkeys(reasons))
    selected = min(
        positive,
        key=lambda item: (
            int(item.source_tier),
            -item.materiality,
            item.first_available_at_utc,
            item.catalyst_id,
        ),
    )
    return selected, tuple(dict.fromkeys(reasons))


@dataclass(frozen=True, slots=True)
class CandidateAudit:
    symbol: str
    eligible: bool
    selected: bool
    rank: int | None
    rejection_reasons: tuple[str, ...]
    feed: str
    prior_official_close: Decimal
    premarket_reference_price: Decimal
    premarket_reference_source: str
    premarket_gap_pct: Decimal
    actual_opening_gap_pct: None
    premarket_share_volume: Decimal
    premarket_dollar_volume: Decimal
    premarket_volume_through_utc: datetime
    premarket_volume_source_record_sha256s: tuple[str, ...]
    premarket_trade_count: int | None
    premarket_vwap: Decimal | None
    premarket_high: Decimal | None
    premarket_low: Decimal | None
    premarket_range_pct: Decimal | None
    same_time_premarket_rvol_20: Decimal | None
    rvol_history_sha256: str | None
    rvol_historical_volume_evidence: tuple[
        HistoricalPremarketVolumeEvidence, ...
    ]
    rvol_historical_security_eligibility_evidence: tuple[
        HistoricalSecurityEligibilityEvidence, ...
    ]
    regular_session_median_dollar_volume_20: Decimal
    regular_session_median_share_volume_20: Decimal
    atr_pct_20: Decimal
    spread_bps_at_cutoff: Decimal | None
    displayed_bid_size: Decimal | None
    displayed_ask_size: Decimal | None
    catalyst: CatalystRecord | None
    sector: str | None
    concentration_cluster: str | None
    shadow_outcome: str = "NOT_YET_SCORED"
    no_trade_reason: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "eligible": self.eligible,
            "selected": self.selected,
            "rank": self.rank,
            "rejection_reasons": list(self.rejection_reasons),
            "feed": self.feed,
            "prior_official_close": format(self.prior_official_close, "f"),
            "premarket_reference_price": format(self.premarket_reference_price, "f"),
            "premarket_reference_source": self.premarket_reference_source,
            "premarket_gap_pct": format(self.premarket_gap_pct, "f"),
            "actual_opening_gap_pct": self.actual_opening_gap_pct,
            "premarket_share_volume": format(self.premarket_share_volume, "f"),
            "premarket_dollar_volume": format(self.premarket_dollar_volume, "f"),
            "premarket_volume_through_utc": _utc_text(
                self.premarket_volume_through_utc
            ),
            "premarket_volume_source_record_sha256s": list(
                self.premarket_volume_source_record_sha256s
            ),
            "premarket_trade_count": self.premarket_trade_count,
            "premarket_vwap": (
                None if self.premarket_vwap is None else format(self.premarket_vwap, "f")
            ),
            "premarket_high": (
                None if self.premarket_high is None else format(self.premarket_high, "f")
            ),
            "premarket_low": (
                None if self.premarket_low is None else format(self.premarket_low, "f")
            ),
            "premarket_range_pct": (
                None
                if self.premarket_range_pct is None
                else format(self.premarket_range_pct, "f")
            ),
            "same_time_premarket_rvol_20": (
                None
                if self.same_time_premarket_rvol_20 is None
                else format(self.same_time_premarket_rvol_20, "f")
            ),
            "rvol_history_sha256": self.rvol_history_sha256,
            "rvol_historical_volume_evidence": [
                row.to_dict()
                for row in sorted(
                    self.rvol_historical_volume_evidence,
                    key=lambda item: item.session_date,
                )
            ],
            "rvol_historical_security_eligibility_evidence": [
                row.to_dict()
                for row in sorted(
                    self.rvol_historical_security_eligibility_evidence,
                    key=lambda item: item.session_date,
                )
            ],
            "regular_session_median_dollar_volume_20": format(
                self.regular_session_median_dollar_volume_20, "f"
            ),
            "regular_session_median_share_volume_20": format(
                self.regular_session_median_share_volume_20, "f"
            ),
            "atr_pct_20": format(self.atr_pct_20, "f"),
            "spread_bps_at_cutoff": (
                None
                if self.spread_bps_at_cutoff is None
                else format(self.spread_bps_at_cutoff, "f")
            ),
            "displayed_bid_size": (
                None
                if self.displayed_bid_size is None
                else format(self.displayed_bid_size, "f")
            ),
            "displayed_ask_size": (
                None
                if self.displayed_ask_size is None
                else format(self.displayed_ask_size, "f")
            ),
            "catalyst": None if self.catalyst is None else self.catalyst.to_dict(),
            "sector": self.sector,
            "concentration_cluster": self.concentration_cluster,
            "shadow_outcome": self.shadow_outcome,
            "no_trade_reason": self.no_trade_reason,
        }


@dataclass(frozen=True, slots=True)
class WatchlistSnapshot:
    session_date: date
    observation_start_utc: datetime
    cutoff_utc: datetime
    valid_from_utc: datetime
    expires_at_utc: datetime
    entitlement: DataPlanEntitlement
    candidates: tuple[CandidateAudit, ...]
    source_revision: str
    calendar_name: str
    calendar_version: str
    calendar_source: str
    official_calendar_sha256: str
    official_session_sha256: str
    is_early_close: bool

    @property
    def selected(self) -> tuple[CandidateAudit, ...]:
        return tuple(item for item in self.candidates if item.selected)

    @property
    def status(self) -> str:
        return "FROZEN" if self.selected else "NO_WATCHLIST"

    def eligible_universe_dict(self) -> dict[str, object]:
        rows: list[dict[str, object]] = []
        for candidate in sorted(self.candidates, key=lambda item: item.symbol):
            row = candidate.to_dict()
            row["selected"] = False
            row["rank"] = None
            rows.append(row)
        return {
            "schema_version": "point-in-time-eligible-universe-v1",
            "selection_policy_id": SELECTION_POLICY_ID,
            "session_date": self.session_date.isoformat(),
            "observation_start_utc": _utc_text(self.observation_start_utc),
            "cutoff_utc": _utc_text(self.cutoff_utc),
            "feed": self.entitlement.real_time_equity_feed,
            "entitlement": self.entitlement.to_dict(),
            "official_calendar": {
                "calendar_name": self.calendar_name,
                "calendar_version": self.calendar_version,
                "calendar_source": self.calendar_source,
                "calendar_sha256": self.official_calendar_sha256,
                "session_sha256": self.official_session_sha256,
                "is_early_close": self.is_early_close,
            },
            "source_revision": self.source_revision,
            "row_count": len(rows),
            "rows": rows,
        }

    @property
    def eligible_universe_sha256(self) -> str:
        return hashlib.sha256(
            (canonical_json(self.eligible_universe_dict()) + "\n").encode("utf-8")
        ).hexdigest()

    def to_dict(self) -> dict[str, object]:
        rejection_counts = Counter(
            reason for item in self.candidates for reason in item.rejection_reasons
        )
        return {
            "schema_version": "dynamic-catalyst-watchlist-v1",
            "strategy_id": STRATEGY_ID,
            "selection_policy_id": SELECTION_POLICY_ID,
            "entry_parent": ENTRY_PARENT,
            "authority": AUTHORITY,
            "edge_claim": EDGE_CLAIM,
            "status": self.status,
            "session_date": self.session_date.isoformat(),
            "premarket_observation_start_utc": _utc_text(self.observation_start_utc),
            "watchlist_cutoff_utc": _utc_text(self.cutoff_utc),
            "watchlist_valid_from_utc": _utc_text(self.valid_from_utc),
            "watchlist_expires_at_utc": _utc_text(self.expires_at_utc),
            "official_calendar": {
                "calendar_name": self.calendar_name,
                "calendar_version": self.calendar_version,
                "calendar_source": self.calendar_source,
                "calendar_sha256": self.official_calendar_sha256,
                "session_sha256": self.official_session_sha256,
                "is_early_close": self.is_early_close,
            },
            "source_revision": self.source_revision,
            "eligible_universe_schema_version": "point-in-time-eligible-universe-v1",
            "eligible_universe_sha256": self.eligible_universe_sha256,
            "entitlement": self.entitlement.to_dict(),
            "base_universe_count": len(self.candidates),
            "eligible_count": sum(item.eligible for item in self.candidates),
            "final_watchlist_count": len(self.selected),
            "maximum_final_watchlist_symbols": MAXIMUM_FINAL_WATCHLIST_SYMBOLS,
            "final_top_five_symbols": [item.symbol for item in self.selected],
            "rejection_counts_by_reason": dict(sorted(rejection_counts.items())),
            "candidates": [item.to_dict() for item in self.candidates],
            "execution_authority": {
                "individual_stock_paper_orders": "DISABLED",
                "shorting": "DISABLED",
                "gap_down_execution": "DISABLED_RESEARCH_ONLY",
                "dynamic_stock_sizing_authority": (
                    "NONE_SHADOW_COUNTERFACTUAL_ONLY"
                ),
                "signed_individual_stock_promotion_receipt": (
                    "REQUIRED_NOT_PRESENT"
                ),
                "automatic_promotion": False,
                "runtime_github_authority": "NONE",
                "live_money": "STRUCTURALLY_FORBIDDEN",
                "broker_clients": 0,
                "order_intents": 0,
                "client_order_ids": 0,
                "submissions": 0,
                "cancellations": 0,
                "replacements": 0,
                "position_mutations": 0,
            },
        }

    @property
    def content_sha256(self) -> str:
        return hashlib.sha256(canonical_json(self.to_dict()).encode("utf-8")).hexdigest()


def _asset_reasons(
    observation: PremarketSymbolObservation,
    *,
    cutoff_utc: datetime,
    session_date: date,
) -> list[str]:
    asset = observation.asset
    reasons: list[str] = []
    if not asset.metadata_complete or asset.available_at_utc > cutoff_utc:
        reasons.append("POINT_IN_TIME_ASSET_METADATA_MISSING_OR_LATE")
    if asset.exchange not in APPROVED_EXCHANGES:
        reasons.append("EXCHANGE_NOT_APPROVED")
    if asset.security_type != "COMMON_STOCK":
        reasons.append("NOT_COMMON_STOCK")
    if not asset.active:
        reasons.append("ASSET_NOT_ACTIVE")
    if not asset.tradable:
        reasons.append("ASSET_NOT_TRADABLE")
    if not asset.fractionable:
        reasons.append("ASSET_NOT_FRACTIONABLE")
    if asset.otc:
        reasons.append("OTC_FORBIDDEN")
    if asset.leveraged_or_inverse:
        reasons.append("LEVERAGED_OR_INVERSE_FORBIDDEN")
    if asset.ipo_date is None or (session_date - asset.ipo_date).days < 60:
        reasons.append("IPO_AGE_UNKNOWN_OR_UNDER_60_DAYS")
    if asset.corporate_action_status != "CLEAR":
        reasons.append("CORPORATE_ACTION_UNKNOWN_OR_AMBIGUOUS")
    reverse_split = asset.last_reverse_split_at_utc
    if reverse_split is not None and cutoff_utc - reverse_split < timedelta(days=60):
        reasons.append("REVERSE_SPLIT_WITHIN_60_DAYS")
    status_at = asset.security_status_at_utc
    if status_at is None or status_at > cutoff_utc or cutoff_utc - status_at > timedelta(minutes=1):
        reasons.append("SECURITY_STATUS_UNKNOWN_OR_STALE")
    if asset.security_status == "HALTED":
        reasons.append("SECURITY_HALTED")
    elif asset.security_status == "LULD_CONSTRAINED":
        reasons.append("LULD_CONSTRAINED")
    elif asset.security_status != "NORMAL":
        reasons.append("SECURITY_STATUS_UNKNOWN_OR_STALE")
    return reasons


def _validated_rvol_lineage(
    observation: PremarketSymbolObservation,
    *,
    calendar: OfficialSessionCalendar,
    session_date: date,
    cutoff_utc: datetime,
) -> tuple[Decimal | None, str | None, tuple[str, ...]]:
    """Validate dated prior-20 exact-cutoff evidence before calculating RVOL."""

    rows = tuple(observation.historical_same_cutoff_volume_evidence)
    eligibility_rows = tuple(
        observation.historical_security_eligibility_evidence
    )
    lineage_payload = {
        "schema_version": "premarket-rvol20-lineage-v2",
        "symbol": observation.symbol,
        "session_date": session_date.isoformat(),
        "current_cutoff_utc": _utc_text(observation.premarket_volume_through_utc),
        "current_cumulative_share_volume": format(
            observation.premarket_share_volume, "f"
        ),
        "current_source_record_sha256s": list(
            observation.premarket_volume_source_record_sha256s
        ),
        "historical_volume_rows": [
            row.to_dict()
            for row in sorted(rows, key=lambda item: item.session_date)
        ],
        "historical_security_eligibility_rows": [
            row.to_dict()
            for row in sorted(
                eligibility_rows,
                key=lambda item: item.session_date,
            )
        ],
    }
    lineage_sha256 = hashlib.sha256(
        canonical_json(lineage_payload).encode("utf-8")
    ).hexdigest()
    reasons: list[str] = []
    if observation.premarket_volume_through_utc != cutoff_utc:
        reasons.append("PREMARKET_VOLUME_NOT_THROUGH_EXACT_CUTOFF")
    if len(rows) != 20:
        reasons.append("PREMARKET_RVOL20_HISTORY_INCOMPLETE")
    if len({row.session_date for row in rows}) != len(rows):
        reasons.append("PREMARKET_RVOL20_DUPLICATE_SESSION")
    if not eligibility_rows:
        reasons.append("HISTORICAL_SECURITY_ELIGIBILITY_NOT_PROVIDED")
    ordered_rows = tuple(sorted(rows, key=lambda item: item.session_date))
    for row in ordered_rows:
        if row.session_date >= session_date:
            reasons.append("PREMARKET_RVOL20_NOT_PRIOR_SESSIONS")
            continue
        try:
            expected_session = calendar.session_on(row.session_date)
        except CalendarUnavailable:
            reasons.append("PREMARKET_RVOL20_CALENDAR_COVERAGE_INCOMPLETE")
            continue
        if expected_session is None:
            reasons.append("PREMARKET_RVOL20_NOT_OFFICIAL_SESSIONS")
            continue
        expected_cutoff = datetime.combine(
            row.session_date, WATCHLIST_CUTOFF, tzinfo=NEW_YORK
        ).astimezone(UTC)
        if (
            row.cutoff_utc != expected_cutoff
            or row.cutoff_utc >= expected_session.open_utc
        ):
            reasons.append("PREMARKET_RVOL20_CUTOFF_MISMATCH")
        if row.official_session_sha256 != expected_session.checksum:
            reasons.append("PREMARKET_RVOL20_SESSION_HASH_MISMATCH")
        if row.feed != observation.feed:
            reasons.append("PREMARKET_RVOL20_FEED_MISMATCH")
        if row.available_at_utc > cutoff_utc:
            reasons.append("PREMARKET_RVOL20_DATA_LATE")

    eligibility_by_date = {row.session_date: row for row in eligibility_rows}
    for row in eligibility_rows:
        if row.session_date >= session_date:
            reasons.append("HISTORICAL_SECURITY_ELIGIBILITY_NOT_PRIOR_SESSION")
            continue
        try:
            expected_session = calendar.session_on(row.session_date)
        except CalendarUnavailable:
            reasons.append(
                "HISTORICAL_SECURITY_ELIGIBILITY_CALENDAR_COVERAGE_INCOMPLETE"
            )
            continue
        if expected_session is None:
            reasons.append("HISTORICAL_SECURITY_ELIGIBILITY_NOT_OFFICIAL_SESSION")
            continue
        if row.official_session_sha256 != expected_session.checksum:
            reasons.append("HISTORICAL_SECURITY_ELIGIBILITY_SESSION_HASH_MISMATCH")
        historical_cutoff = datetime.combine(
            row.session_date,
            WATCHLIST_CUTOFF,
            tzinfo=NEW_YORK,
        ).astimezone(UTC)
        if row.available_at_utc > historical_cutoff:
            reasons.append("HISTORICAL_SECURITY_ELIGIBILITY_NONCAUSAL")

    selected_eligible_dates: list[date] = []
    cursor = session_date - timedelta(days=1)
    for _ in range(366):
        try:
            expected_session = calendar.session_on(cursor)
        except CalendarUnavailable:
            reasons.append(
                "HISTORICAL_SECURITY_ELIGIBILITY_COVERAGE_INCOMPLETE"
            )
            break
        if expected_session is not None:
            eligibility = eligibility_by_date.get(cursor)
            if eligibility is None:
                reasons.append(
                    "HISTORICAL_SECURITY_ELIGIBILITY_COVERAGE_INCOMPLETE"
                )
                break
            if eligibility.eligible:
                selected_eligible_dates.append(cursor)
                if len(selected_eligible_dates) == 20:
                    break
        cursor -= timedelta(days=1)
    if len(selected_eligible_dates) != 20:
        reasons.append("FEWER_THAN_20_PRIOR_ELIGIBLE_SESSIONS")
    elif {row.session_date for row in rows} != set(selected_eligible_dates):
        reasons.append("PREMARKET_RVOL20_ELIGIBLE_SESSION_SET_MISMATCH")
    unique_reasons = tuple(dict.fromkeys(reasons))
    if unique_reasons:
        return None, lineage_sha256, unique_reasons
    return (
        same_time_premarket_rvol_20(
            observation.premarket_share_volume,
            tuple(row.cumulative_share_volume for row in ordered_rows),
        ),
        lineage_sha256,
        (),
    )


def _candidate_rank_key(
    item: CandidateAudit,
) -> tuple[int, Decimal, Decimal, Decimal, Decimal, Decimal, str]:
    catalyst = item.catalyst
    if catalyst is None:
        raise DynamicWatchlistError("eligible ranked candidate has no catalyst")
    return (
        int(catalyst.source_tier),
        -catalyst.materiality,
        -item.premarket_dollar_volume,
        -(item.same_time_premarket_rvol_20 or Decimal("0")),
        -item.premarket_gap_pct,
        (
            item.spread_bps_at_cutoff
            if item.spread_bps_at_cutoff is not None
            else Decimal("Infinity")
        ),
        item.symbol,
    )


def freeze_watchlist(
    *,
    session_date: date,
    official_calendar: OfficialSessionCalendar,
    cutoff_utc: datetime,
    entitlement: DataPlanEntitlement,
    observations: Iterable[PremarketSymbolObservation],
    source_revision: str,
) -> WatchlistSnapshot:
    """Freeze one point-in-time V10 watchlist and retain the full denominator."""

    if not isinstance(official_calendar, OfficialSessionCalendar):
        raise TypeError("official_calendar must be an OfficialSessionCalendar")
    if official_calendar.calendar_name != "XNYS":
        raise DynamicWatchlistError("official calendar must be XNYS")
    if session_date.weekday() >= 5:
        raise DynamicWatchlistError("official session cannot be a weekend date")
    try:
        session = official_calendar.require_session(session_date)
    except (CalendarUnavailable, MarketClosed) as exc:
        raise DynamicWatchlistError("official session is unavailable or closed") from exc
    official_open = session.open_utc
    official_close = session.close_utc
    cutoff = _utc(cutoff_utc, "cutoff_utc")
    if official_close <= official_open or not cutoff < official_open:
        raise DynamicWatchlistError("official session or cutoff is invalid")
    local_open = official_open.astimezone(NEW_YORK)
    local_close = official_close.astimezone(NEW_YORK)
    local_cutoff = cutoff.astimezone(NEW_YORK)
    if (
        local_open.date() != session_date
        or local_close.date() != session_date
        or local_cutoff.date() != session_date
    ):
        raise DynamicWatchlistError("session date does not match official New York time")
    if local_open.time().replace(tzinfo=None) != time(9, 30):
        raise DynamicWatchlistError("official regular session must open at 09:30 New York")
    if local_cutoff.time().replace(tzinfo=None) != WATCHLIST_CUTOFF:
        raise DynamicWatchlistError("watchlist cutoff must be 09:25 New York")
    close_time = local_close.time().replace(tzinfo=None)
    if close_time > time(16, 0) or session.is_early_close != (
        close_time < time(16, 0)
    ):
        raise DynamicWatchlistError("official close or early-close identity is invalid")
    observation_start = datetime.combine(
        session_date, PREMARKET_START, tzinfo=NEW_YORK
    ).astimezone(UTC)
    if entitlement.observed_at_utc > cutoff:
        raise DynamicWatchlistError("entitlement evidence was not available by cutoff")
    source_revision = require_identifier(source_revision, "source_revision")

    ordered = tuple(sorted(observations, key=lambda item: item.symbol))
    if len({item.symbol for item in ordered}) != len(ordered):
        raise DynamicWatchlistError("duplicate symbol in daily eligible universe")
    observed_feeds = {item.feed for item in ordered}
    if len(observed_feeds) > 1 or (
        observed_feeds and observed_feeds != {entitlement.real_time_equity_feed}
    ):
        raise DynamicWatchlistError("mixed or unentitled feed in watchlist input")
    audits: list[CandidateAudit] = []
    for observation in ordered:
        reasons = _asset_reasons(
            observation, cutoff_utc=cutoff, session_date=session_date
        )
        if observation.feed != entitlement.real_time_equity_feed:
            reasons.append("MIXED_OR_UNENTITLED_FEED")
        if (
            observation.observed_at_utc < observation_start
            or observation.observed_at_utc > cutoff
            or observation.available_at_utc > cutoff
            or observation.quote_available_at_utc > cutoff
        ):
            reasons.append("OBSERVATION_OUTSIDE_CAUSAL_PREMARKET_WINDOW")
        reference_age = cutoff - observation.premarket_reference_event_at_utc
        reference_age_limit = (
            timedelta(seconds=5)
            if observation.premarket_reference_source == "QUOTE_MIDPOINT"
            else timedelta(seconds=60)
        )
        if (
            reference_age < timedelta(0)
            or reference_age > reference_age_limit
            or observation.premarket_reference_event_at_utc
            > observation.available_at_utc
        ):
            reasons.append("PREMARKET_REFERENCE_STALE_OR_NONCAUSAL")
        quote_age = cutoff - observation.quote_event_at_utc
        if (
            quote_age < timedelta(0)
            or quote_age > timedelta(seconds=5)
            or observation.quote_event_at_utc > observation.quote_available_at_utc
        ):
            reasons.append("CUTOFF_QUOTE_STALE_OR_NONCAUSAL")
        if observation.premarket_reference_source == "QUOTE_MIDPOINT" and (
            observation.premarket_reference_price
            != (observation.bid_price + observation.ask_price) / Decimal("2")
        ):
            reasons.append("PREMARKET_REFERENCE_NOT_QUOTE_MIDPOINT")
        if observation.premarket_reference_source == "LAST_ELIGIBLE_TRADE":
            reasons.append("LAST_TRADE_REFERENCE_DESCRIPTION_ONLY")
        if observation.candidate_seed_source == "ALPACA_MARKET_MOVERS_PREOPEN":
            reasons.append("MARKET_MOVERS_PREOPEN_NOT_AUTHORITATIVE")
        if not observation.prior_close_split_consistent:
            reasons.append("SPLIT_CONSISTENCY_UNRESOLVED")
        gap_pct = (
            observation.premarket_reference_price / observation.prior_official_close
            - Decimal("1")
        ) * Decimal("100")
        if gap_pct < 0:
            reasons.append("GAP_DOWN_RESEARCH_ONLY")
        elif gap_pct < Decimal("2"):
            reasons.append("GAP_BELOW_2_PERCENT")
        elif gap_pct > Decimal("15"):
            reasons.append("GAP_ABOVE_15_PERCENT")
        if observation.premarket_reference_price < Decimal("10"):
            reasons.append("PRICE_BELOW_10")
        if observation.regular_session_median_dollar_volume_20 < Decimal("100000000"):
            reasons.append("REGULAR_MEDIAN_DOLLAR_VOLUME_BELOW_100M")
        if observation.regular_session_median_share_volume_20 < Decimal("1000000"):
            reasons.append("REGULAR_MEDIAN_SHARE_VOLUME_BELOW_1M")
        if observation.premarket_share_volume < Decimal("100000"):
            reasons.append("PREMARKET_SHARE_VOLUME_BELOW_100K")
        if observation.premarket_dollar_volume < Decimal("5000000"):
            reasons.append("PREMARKET_DOLLAR_VOLUME_BELOW_5M")
        rvol, rvol_history_sha256, rvol_reasons = _validated_rvol_lineage(
            observation,
            calendar=official_calendar,
            session_date=session_date,
            cutoff_utc=cutoff,
        )
        reasons.extend(rvol_reasons)
        if rvol is None:
            if not rvol_reasons:
                reasons.append("PREMARKET_RVOL20_HISTORY_INCOMPLETE")
        elif rvol < Decimal("2"):
            reasons.append("PREMARKET_RVOL20_BELOW_2")
        if observation.atr_pct_20 < Decimal("1.5"):
            reasons.append("ATR20_BELOW_1_5_PERCENT")
        spread = _spread_bps(observation)
        if spread is None:
            reasons.append("QUOTE_INVALID_OR_CROSSED")
        elif spread > Decimal("20"):
            reasons.append("SPREAD_ABOVE_20_BPS")
        catalyst, catalyst_reasons = _select_catalyst(observation.catalysts, cutoff)
        reasons.extend(catalyst_reasons)
        premarket_range_pct: Decimal | None = None
        if (
            observation.premarket_high is not None
            and observation.premarket_low is not None
            and observation.premarket_vwap is not None
            and observation.premarket_vwap > 0
        ):
            if observation.premarket_high < observation.premarket_low:
                reasons.append("PREMARKET_RANGE_INVALID")
            else:
                premarket_range_pct = (
                    (observation.premarket_high - observation.premarket_low)
                    / observation.premarket_vwap
                    * Decimal("100")
                )
        unique_reasons = tuple(dict.fromkeys(reasons))
        audits.append(
            CandidateAudit(
                symbol=observation.symbol,
                eligible=not unique_reasons,
                selected=False,
                rank=None,
                rejection_reasons=unique_reasons,
                feed=observation.feed,
                prior_official_close=observation.prior_official_close,
                premarket_reference_price=observation.premarket_reference_price,
                premarket_reference_source=observation.premarket_reference_source,
                premarket_gap_pct=gap_pct,
                actual_opening_gap_pct=None,
                premarket_share_volume=observation.premarket_share_volume,
                premarket_dollar_volume=observation.premarket_dollar_volume,
                premarket_volume_through_utc=observation.premarket_volume_through_utc,
                premarket_volume_source_record_sha256s=(
                    observation.premarket_volume_source_record_sha256s
                ),
                premarket_trade_count=observation.premarket_trade_count,
                premarket_vwap=observation.premarket_vwap,
                premarket_high=observation.premarket_high,
                premarket_low=observation.premarket_low,
                premarket_range_pct=premarket_range_pct,
                same_time_premarket_rvol_20=rvol,
                rvol_history_sha256=rvol_history_sha256,
                rvol_historical_volume_evidence=tuple(
                    sorted(
                        observation.historical_same_cutoff_volume_evidence,
                        key=lambda item: item.session_date,
                    )
                ),
                rvol_historical_security_eligibility_evidence=tuple(
                    sorted(
                        observation.historical_security_eligibility_evidence,
                        key=lambda item: item.session_date,
                    )
                ),
                regular_session_median_dollar_volume_20=(
                    observation.regular_session_median_dollar_volume_20
                ),
                regular_session_median_share_volume_20=(
                    observation.regular_session_median_share_volume_20
                ),
                atr_pct_20=observation.atr_pct_20,
                spread_bps_at_cutoff=spread,
                displayed_bid_size=observation.displayed_bid_size,
                displayed_ask_size=observation.displayed_ask_size,
                catalyst=catalyst,
                sector=observation.asset.sector,
                concentration_cluster=observation.asset.concentration_cluster,
                no_trade_reason=(None if not unique_reasons else unique_reasons[0]),
            )
        )

    eligible = sorted(
        (item for item in audits if item.eligible and item.catalyst is not None),
        key=_candidate_rank_key,
    )
    ranked = {item.symbol: index for index, item in enumerate(eligible, start=1)}
    finalized = tuple(
        CandidateAudit(
            symbol=item.symbol,
            eligible=item.eligible,
            selected=bool(ranked.get(item.symbol, 999) <= MAXIMUM_FINAL_WATCHLIST_SYMBOLS),
            rank=ranked.get(item.symbol),
            rejection_reasons=item.rejection_reasons,
            feed=item.feed,
            prior_official_close=item.prior_official_close,
            premarket_reference_price=item.premarket_reference_price,
            premarket_reference_source=item.premarket_reference_source,
            premarket_gap_pct=item.premarket_gap_pct,
            actual_opening_gap_pct=None,
            premarket_share_volume=item.premarket_share_volume,
            premarket_dollar_volume=item.premarket_dollar_volume,
            premarket_volume_through_utc=item.premarket_volume_through_utc,
            premarket_volume_source_record_sha256s=(
                item.premarket_volume_source_record_sha256s
            ),
            premarket_trade_count=item.premarket_trade_count,
            premarket_vwap=item.premarket_vwap,
            premarket_high=item.premarket_high,
            premarket_low=item.premarket_low,
            premarket_range_pct=item.premarket_range_pct,
            same_time_premarket_rvol_20=item.same_time_premarket_rvol_20,
            rvol_history_sha256=item.rvol_history_sha256,
            rvol_historical_volume_evidence=(
                item.rvol_historical_volume_evidence
            ),
            rvol_historical_security_eligibility_evidence=(
                item.rvol_historical_security_eligibility_evidence
            ),
            regular_session_median_dollar_volume_20=(
                item.regular_session_median_dollar_volume_20
            ),
            regular_session_median_share_volume_20=(
                item.regular_session_median_share_volume_20
            ),
            atr_pct_20=item.atr_pct_20,
            spread_bps_at_cutoff=item.spread_bps_at_cutoff,
            displayed_bid_size=item.displayed_bid_size,
            displayed_ask_size=item.displayed_ask_size,
            catalyst=item.catalyst,
            sector=item.sector,
            concentration_cluster=item.concentration_cluster,
            shadow_outcome=item.shadow_outcome,
            no_trade_reason=item.no_trade_reason,
        )
        for item in sorted(audits, key=lambda row: (ranked.get(row.symbol, 999999), row.symbol))
    )
    return WatchlistSnapshot(
        session_date=session_date,
        observation_start_utc=observation_start,
        cutoff_utc=cutoff,
        valid_from_utc=cutoff,
        expires_at_utc=official_close,
        entitlement=entitlement,
        candidates=finalized,
        source_revision=source_revision,
        calendar_name=official_calendar.calendar_name,
        calendar_version=official_calendar.calendar_version,
        calendar_source=official_calendar.source,
        official_calendar_sha256=official_calendar.checksum,
        official_session_sha256=session.checksum,
        is_early_close=session.is_early_close,
    )


@dataclass(frozen=True, slots=True)
class PublishedWatchlist:
    universe_artifact_path: Path
    artifact_path: Path
    session_pointer_path: Path
    latest_pointer_path: Path
    artifact_sha256: str
    universe_artifact_sha256: str
    artifact_bytes: int


def _validated_state_root(state_root: Path) -> Path:
    root = canonical_path(state_root)
    if path_has_link_component(root):
        raise DynamicWatchlistError("state_root cannot contain linked components")
    if root.exists() and not root.is_dir():
        raise DynamicWatchlistError("state_root must be a directory")
    return root


def _safe_target(root: Path, target: Path) -> Path:
    normalized = canonical_path(target)
    try:
        normalized.relative_to(root)
    except ValueError as exc:
        raise DynamicWatchlistError("watchlist path escaped state_root") from exc
    if path_has_link_component(normalized):
        raise DynamicWatchlistError("watchlist path cannot contain linked components")
    return normalized


def _atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(path):
        raise DynamicWatchlistError("watchlist path cannot contain linked components")
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _write_once(path: Path, raw: bytes, *, conflict_message: str) -> None:
    """Create immutable bytes once; identical retries are idempotent."""

    path.parent.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(path):
        raise DynamicWatchlistError("watchlist path cannot contain linked components")
    try:
        with path.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        try:
            existing = path.read_bytes()
        except OSError as exc:
            raise DynamicWatchlistError(conflict_message) from exc
        if existing != raw:
            raise DynamicWatchlistError(conflict_message)


def publish_watchlist(snapshot: WatchlistSnapshot, state_root: Path) -> PublishedWatchlist:
    """Publish immutable canonical bytes plus a verified local latest pointer."""

    root = _validated_state_root(state_root)
    raw = (canonical_json(snapshot.to_dict()) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    universe_raw = (canonical_json(snapshot.eligible_universe_dict()) + "\n").encode(
        "utf-8"
    )
    universe_digest = hashlib.sha256(universe_raw).hexdigest()
    universe_artifact = (
        root
        / "research"
        / "dynamic_watchlists"
        / snapshot.session_date.isoformat()
        / universe_digest[:2]
        / f"eligible-universe-{universe_digest}.json"
    )
    artifact = (
        root
        / "research"
        / "dynamic_watchlists"
        / snapshot.session_date.isoformat()
        / digest[:2]
        / f"watchlist-{digest}.json"
    )
    universe_artifact = _safe_target(root, universe_artifact)
    artifact = _safe_target(root, artifact)
    relative = artifact.relative_to(root).as_posix()
    pointer_payload = {
        "schema_version": "dynamic-catalyst-watchlist-pointer-v1",
        "artifact_path": relative,
        "artifact_sha256": digest,
        "eligible_universe_artifact_path": universe_artifact.relative_to(root).as_posix(),
        "eligible_universe_artifact_sha256": universe_digest,
        "session_date": snapshot.session_date.isoformat(),
        "authority": AUTHORITY,
        "broker_clients": 0,
        "orders_submitted": 0,
    }
    pointer_raw = (canonical_json(pointer_payload) + "\n").encode("utf-8")
    session_pointer = (
        root
        / "research"
        / "dynamic_watchlists"
        / snapshot.session_date.isoformat()
        / "frozen.json"
    )
    session_pointer = _safe_target(root, session_pointer)
    _write_once(
        session_pointer,
        pointer_raw,
        conflict_message="a different watchlist is already frozen for this session",
    )
    if universe_artifact.exists():
        if universe_artifact.read_bytes() != universe_raw:
            raise DynamicWatchlistError("universe content-address collision or mutation")
    else:
        _atomic_write(universe_artifact, universe_raw)
    if artifact.exists():
        if artifact.read_bytes() != raw:
            raise DynamicWatchlistError("content-address collision or artifact mutation")
    else:
        _atomic_write(artifact, raw)
    pointer = root / "research" / "dynamic_watchlists" / "latest.json"
    pointer = _safe_target(root, pointer)
    replace_latest = True
    if pointer.exists():
        try:
            current_pointer = json.loads(pointer.read_text(encoding="utf-8"))
            current_date = date.fromisoformat(str(current_pointer["session_date"]))
            current_digest = str(current_pointer["artifact_sha256"])
        except (OSError, UnicodeError, json.JSONDecodeError, KeyError, ValueError) as exc:
            raise DynamicWatchlistError("latest watchlist pointer is invalid") from exc
        if current_date == snapshot.session_date and current_digest != digest:
            raise DynamicWatchlistError(
                "a different watchlist is already frozen for this session"
            )
        replace_latest = current_date <= snapshot.session_date
    if replace_latest:
        _atomic_write(pointer, pointer_raw)
    return PublishedWatchlist(
        universe_artifact,
        artifact,
        session_pointer,
        pointer,
        digest,
        universe_digest,
        len(raw),
    )


def load_latest_watchlist(state_root: Path) -> Mapping[str, object] | None:
    """Load and hash-verify the latest local shadow snapshot for the dashboard."""

    root = _validated_state_root(state_root)
    pointer = root / "research" / "dynamic_watchlists" / "latest.json"
    pointer = _safe_target(root, pointer)
    try:
        pointer_payload = json.loads(pointer.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DynamicWatchlistError("latest watchlist pointer is invalid") from exc
    expected_pointer_keys = {
        "schema_version",
        "artifact_path",
        "artifact_sha256",
        "eligible_universe_artifact_path",
        "eligible_universe_artifact_sha256",
        "session_date",
        "authority",
        "broker_clients",
        "orders_submitted",
    }
    if not isinstance(pointer_payload, dict) or set(pointer_payload) != (
        expected_pointer_keys
    ):
        raise DynamicWatchlistError("latest watchlist pointer is invalid")
    relative = pointer_payload.get("artifact_path")
    expected = pointer_payload.get("artifact_sha256")
    session_date_text = pointer_payload.get("session_date")
    if (
        pointer_payload.get("schema_version")
        != "dynamic-catalyst-watchlist-pointer-v1"
        or pointer_payload.get("authority") != AUTHORITY
        or pointer_payload.get("broker_clients") != 0
        or pointer_payload.get("orders_submitted") != 0
        or not isinstance(relative, str)
        or not isinstance(expected, str)
        or not isinstance(session_date_text, str)
    ):
        raise DynamicWatchlistError("latest watchlist pointer is incomplete")
    try:
        parsed_session_date = date.fromisoformat(session_date_text)
        expected_digest = _sha256(expected, "artifact_sha256")
    except ValueError as exc:
        raise DynamicWatchlistError("latest watchlist pointer is invalid") from exc
    if parsed_session_date.isoformat() != session_date_text:
        raise DynamicWatchlistError("latest watchlist pointer is invalid")
    expected_relative = (
        Path("research")
        / "dynamic_watchlists"
        / session_date_text
        / expected_digest[:2]
        / f"watchlist-{expected_digest}.json"
    )
    if Path(relative).as_posix() != expected_relative.as_posix():
        raise DynamicWatchlistError("latest watchlist pointer path is invalid")
    artifact = _safe_target(root, root / expected_relative)
    if not artifact.is_file():
        raise DynamicWatchlistError("latest watchlist artifact is unavailable")
    raw = artifact.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise DynamicWatchlistError("latest watchlist content hash mismatch")
    session_pointer = (
        root / "research" / "dynamic_watchlists" / session_date_text / "frozen.json"
    )
    session_pointer = _safe_target(root, session_pointer)
    try:
        session_pointer_raw = session_pointer.read_bytes()
    except OSError as exc:
        raise DynamicWatchlistError("immutable session pointer is unavailable") from exc
    if session_pointer_raw != (canonical_json(pointer_payload) + "\n").encode("utf-8"):
        raise DynamicWatchlistError("latest pointer disagrees with immutable session pointer")
    try:
        document = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise DynamicWatchlistError("latest watchlist artifact is invalid") from exc
    if not isinstance(document, dict):
        raise DynamicWatchlistError("latest watchlist artifact is invalid")
    document["artifact_sha256"] = expected
    return MappingProxyType(document)


__all__ = [
    "APPROVED_EXCHANGES",
    "AUTHORITY",
    "AssetEligibilityEvidence",
    "CandidateAudit",
    "CatalystRecord",
    "DataPlanEntitlement",
    "DynamicWatchlistError",
    "EDGE_CLAIM",
    "ENTRY_PARENT",
    "HistoricalPremarketVolumeEvidence",
    "HistoricalSecurityEligibilityEvidence",
    "MAXIMUM_FINAL_WATCHLIST_SYMBOLS",
    "NEGATIVE_OR_EXCLUDED_EVENT_TYPES",
    "POSITIVE_EVENT_TYPES",
    "PremarketSymbolObservation",
    "PublishedWatchlist",
    "SELECTION_POLICY_ID",
    "SecurityStatusDecision",
    "STRATEGY_ID",
    "SourceTier",
    "WatchlistSnapshot",
    "freeze_watchlist",
    "load_latest_watchlist",
    "publish_watchlist",
    "same_time_premarket_rvol_20",
    "security_status_decision",
]
