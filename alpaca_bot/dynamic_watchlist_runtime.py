"""Standalone, broker-neutral runtime boundary for the V10 watchlist.

The module does not fetch market data and has no broker, executor, order,
credential, or account capability.  It accepts only a strict point-in-time
provider-evidence document, converts it to the pure objects in
``dynamic_watchlist``, and publishes either a content-addressed shadow
watchlist or a fail-closed runtime receipt.

Missing or rejected input never falls back to generated, fixture, or synthetic
observations.  Every receipt explicitly reports zero broker/order mutations.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .domain import canonical_json, require_identifier, require_utc
from .dynamic_watchlist import (
    AUTHORITY,
    EDGE_CLAIM,
    AssetEligibilityEvidence,
    CatalystRecord,
    DataPlanEntitlement,
    DynamicWatchlistError,
    HistoricalPremarketVolumeEvidence,
    HistoricalSecurityEligibilityEvidence,
    PremarketSymbolObservation,
    PublishedWatchlist,
    SourceTier,
    WatchlistSnapshot,
    freeze_watchlist,
    publish_watchlist,
)
from .market_calendar import (
    CalendarUnavailable,
    MarketClosed,
    MarketSession,
    OfficialSessionCalendar,
)
from .path_identity import canonical_path, path_has_link_component


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
CAUSAL_INPUT_SCHEMA = "dynamic-watchlist-causal-provider-input-v1"
ENTITLEMENT_EVIDENCE_SCHEMA = "dynamic-watchlist-entitlement-evidence-v1"
RUNTIME_RECEIPT_SCHEMA = "dynamic-watchlist-runtime-receipt-v1"
ENTITLEMENT_RECEIPT_SCHEMA = "dynamic-watchlist-entitlement-receipt-v1"
MAX_INPUT_BYTES = 16 * 1024 * 1024
MAX_OBSERVATIONS = 10_000
MAX_CATALYSTS_PER_SYMBOL = 100
MAX_SOURCE_HASHES = 100_000
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SAFE_STATUS = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:+-]{0,127}$")
_SENSITIVE_KEY_FRAGMENTS = (
    "api_key",
    "apikey",
    "secret",
    "password",
    "credential",
    "bearer",
    "access_token",
    "refresh_token",
    "private_key",
)
_ALLOWED_SECRET_POLICY_KEYS = {"credential_values_included"}
_ZERO_EXECUTION_COUNTS: Mapping[str, object] = {
    "individual_stock_paper_orders": "DISABLED",
    "autonomous_strategy_orders": "DISABLED",
    "live_money": "STRUCTURALLY_FORBIDDEN",
    "broker_clients_created": 0,
    "order_intents_created": 0,
    "client_order_ids_created": 0,
    "orders_submitted": 0,
    "orders_canceled": 0,
    "orders_replaced": 0,
    "position_mutations": 0,
}


class DynamicWatchlistRuntimeError(RuntimeError):
    """Strict runtime input or publication failed closed."""


class CausalInputRejected(DynamicWatchlistRuntimeError):
    """Caller-supplied evidence did not satisfy the causal input contract."""


@dataclass(frozen=True, slots=True)
class OfficialPremarketWindow:
    session_date: date
    observation_start_utc: datetime
    cutoff_utc: datetime
    official_open_utc: datetime
    official_close_utc: datetime
    calendar_name: str
    calendar_version: str
    calendar_source: str
    calendar_sha256: str
    session_sha256: str
    is_early_close: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "session_date": self.session_date.isoformat(),
            "premarket_observation_start_utc": _utc_text(
                self.observation_start_utc
            ),
            "watchlist_cutoff_utc": _utc_text(self.cutoff_utc),
            "watchlist_valid_from_utc": _utc_text(self.cutoff_utc),
            "official_regular_session_open_utc": _utc_text(
                self.official_open_utc
            ),
            "watchlist_expires_at_utc": _utc_text(self.official_close_utc),
            "official_calendar": {
                "calendar_name": self.calendar_name,
                "calendar_version": self.calendar_version,
                "calendar_source": self.calendar_source,
                "calendar_sha256": self.calendar_sha256,
                "session_sha256": self.session_sha256,
                "is_early_close": self.is_early_close,
            },
            "render_timezone": "America/New_York",
            "storage_timezone": "UTC",
        }


@dataclass(frozen=True, slots=True)
class ValidatedWatchlistInput:
    input_id: str
    input_sha256: str
    captured_at_utc: datetime
    window: OfficialPremarketWindow
    official_calendar: OfficialSessionCalendar
    entitlement: DataPlanEntitlement
    observations: tuple[PremarketSymbolObservation, ...]
    source_revision: str
    source_record_sha256s: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class PublishedRuntimeReceipt:
    artifact_path: Path
    latest_pointer_path: Path
    artifact_sha256: str
    artifact_bytes: int


@dataclass(frozen=True, slots=True)
class RuntimeRunResult:
    receipt: Mapping[str, object]
    published_receipt: PublishedRuntimeReceipt
    snapshot: WatchlistSnapshot | None = None
    published_watchlist: PublishedWatchlist | None = None


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise CausalInputRejected(f"{name} must be a UTC timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise CausalInputRejected(f"{name} is invalid") from exc
    try:
        return require_utc(parsed, name)
    except (TypeError, ValueError) as exc:
        raise CausalInputRejected(f"{name} must be UTC") from exc


def _parse_date(value: object, name: str) -> date:
    if not isinstance(value, str):
        raise CausalInputRejected(f"{name} must be an ISO date")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise CausalInputRejected(f"{name} is invalid") from exc
    return parsed


def _mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise CausalInputRejected(f"{name} must be an object")
    return value


def _sequence(value: object, name: str) -> Sequence[object]:
    if not isinstance(value, list):
        raise CausalInputRejected(f"{name} must be an array")
    return value


def _text(value: object, name: str, *, maximum: int = 128) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > maximum
        or any(ord(character) < 32 for character in value)
    ):
        raise CausalInputRejected(f"{name} is invalid")
    return value.strip()


def _status(value: object, name: str) -> str:
    selected = _text(value, name).upper()
    if _SAFE_STATUS.fullmatch(selected) is None:
        raise CausalInputRejected(f"{name} is invalid")
    return selected


def _boolean(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise CausalInputRejected(f"{name} must be a boolean")
    return value


def _integer_or_none(value: object, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise CausalInputRejected(f"{name} must be an integer or null")
    return value


def _integer(value: object, name: str) -> int:
    selected = _integer_or_none(value, name)
    if selected is None:
        raise CausalInputRejected(f"{name} must be an integer")
    return selected


def _decimal(value: object, name: str) -> Decimal:
    if isinstance(value, bool) or isinstance(value, float):
        raise CausalInputRejected(f"{name} must be an exact decimal")
    try:
        selected = value if isinstance(value, Decimal) else Decimal(str(value))
    except Exception as exc:  # Decimal raises several input-specific exceptions.
        raise CausalInputRejected(f"{name} is invalid") from exc
    if not selected.is_finite():
        raise CausalInputRejected(f"{name} must be finite")
    return selected


def _optional_decimal(value: object, name: str) -> Decimal | None:
    return None if value is None else _decimal(value, name)


def _sha256(value: object, name: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise CausalInputRejected(f"{name} must be lowercase SHA-256")
    return value


def _exact_keys(
    value: Mapping[str, object],
    required: set[str],
    name: str,
    *,
    optional: set[str] | None = None,
) -> None:
    allowed = required | (optional or set())
    supplied = set(value)
    missing = required - supplied
    unexpected = supplied - allowed
    if missing or unexpected:
        detail = "missing" if missing else "unexpected"
        raise CausalInputRejected(f"{name} has {detail} fields")


def _reject_sensitive_keys(value: object) -> None:
    if isinstance(value, Mapping):
        for key, item in value.items():
            normalized = str(key).casefold().replace("-", "_")
            if normalized not in _ALLOWED_SECRET_POLICY_KEYS and any(
                fragment in normalized for fragment in _SENSITIVE_KEY_FRAGMENTS
            ):
                raise CausalInputRejected("credential-shaped input keys are forbidden")
            _reject_sensitive_keys(item)
    elif isinstance(value, list):
        for item in value:
            _reject_sensitive_keys(item)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise CausalInputRejected("duplicate JSON keys are forbidden")
        result[key] = value
    return result


def _read_strict_json(path: Path) -> tuple[Mapping[str, object], str]:
    selected = Path(path)
    try:
        if selected.is_symlink() or not selected.is_file():
            raise CausalInputRejected("input must be a regular non-link file")
        raw = selected.read_bytes()
    except CausalInputRejected:
        raise
    except OSError as exc:
        raise CausalInputRejected("input is unavailable") from exc
    if not raw or len(raw) > MAX_INPUT_BYTES:
        raise CausalInputRejected("input size is outside the bound")
    try:
        document = json.loads(
            raw.decode("utf-8"),
            parse_float=Decimal,
            object_pairs_hook=_unique_object,
        )
    except CausalInputRejected:
        raise
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise CausalInputRejected("input is not strict UTF-8 JSON") from exc
    root = _mapping(document, "input")
    _reject_sensitive_keys(root)
    return root, hashlib.sha256(raw).hexdigest()


def official_watchlist_cutoff_utc(session_date: date) -> datetime:
    """Resolve the fixed 09:25 New York cutoff with DST-aware UTC storage."""

    if not isinstance(session_date, date) or isinstance(session_date, datetime):
        raise TypeError("session_date must be a date")
    return datetime.combine(session_date, time(9, 25), tzinfo=NEW_YORK).astimezone(
        UTC
    )


def _parse_official_calendar(
    value: object,
) -> tuple[OfficialSessionCalendar, str, datetime]:
    document = _mapping(value, "official_calendar")
    required = {
        "calendar_name",
        "calendar_version",
        "source",
        "source_record_sha256",
        "available_at_utc",
        "calendar_sha256",
        "covered_dates",
        "sessions",
    }
    _exact_keys(document, required, "official_calendar")
    calendar_name = _status(document["calendar_name"], "calendar_name")
    calendar_version = _text(
        document["calendar_version"], "calendar_version", maximum=128
    )
    source = _text(document["source"], "calendar_source", maximum=128)
    if calendar_name != "XNYS" or source != "alpaca_paper_v2_calendar":
        raise CausalInputRejected("calendar must be the Alpaca XNYS provider schedule")
    if not calendar_version.startswith("alpaca_v2_"):
        raise CausalInputRejected("calendar version is not provider-bound")
    covered_rows = _sequence(document["covered_dates"], "covered_dates")
    if not covered_rows or len(covered_rows) > 400:
        raise CausalInputRejected("calendar coverage is empty or unbounded")
    covered_dates = tuple(
        _parse_date(item, "covered_date") for item in covered_rows
    )
    if len(covered_dates) != len(set(covered_dates)):
        raise CausalInputRejected("calendar coverage contains duplicates")
    ordered_coverage = tuple(sorted(covered_dates))
    expected_coverage = tuple(
        ordered_coverage[0] + timedelta(days=offset)
        for offset in range((ordered_coverage[-1] - ordered_coverage[0]).days + 1)
    )
    if ordered_coverage != expected_coverage:
        raise CausalInputRejected("calendar coverage must be a continuous date range")
    sessions: list[MarketSession] = []
    supplied_session_hashes: dict[date, str] = {}
    for row in _sequence(document["sessions"], "calendar.sessions"):
        session_document = _mapping(row, "calendar.session")
        _exact_keys(
            session_document,
            {
                "session_date",
                "open_utc",
                "close_utc",
                "is_early_close",
                "session_sha256",
            },
            "calendar.session",
        )
        selected_date = _parse_date(
            session_document["session_date"], "calendar.session_date"
        )
        if selected_date.weekday() >= 5:
            raise CausalInputRejected("official calendar cannot contain a weekend session")
        if selected_date in supplied_session_hashes:
            raise CausalInputRejected("calendar contains a duplicate session")
        session = MarketSession(
            session_date=selected_date,
            open_utc=_parse_utc(session_document["open_utc"], "calendar.open_utc"),
            close_utc=_parse_utc(
                session_document["close_utc"], "calendar.close_utc"
            ),
            calendar_name=calendar_name,
            calendar_version=calendar_version,
            source=source,
            is_early_close=_boolean(
                session_document["is_early_close"], "calendar.is_early_close"
            ),
        )
        supplied_hash = _sha256(
            session_document["session_sha256"], "calendar.session_sha256"
        )
        if supplied_hash != session.checksum:
            raise CausalInputRejected("official session checksum mismatch")
        supplied_session_hashes[selected_date] = supplied_hash
        sessions.append(session)
    try:
        calendar = OfficialSessionCalendar(
            sessions,
            covered_dates=ordered_coverage,
            calendar_name=calendar_name,
            calendar_version=calendar_version,
            source=source,
        )
    except (TypeError, ValueError) as exc:
        raise CausalInputRejected("official calendar evidence is invalid") from exc
    supplied_calendar_hash = _sha256(
        document["calendar_sha256"], "calendar_sha256"
    )
    if supplied_calendar_hash != calendar.checksum:
        raise CausalInputRejected("official calendar checksum mismatch")
    return (
        calendar,
        _sha256(
            document["source_record_sha256"], "calendar.source_record_sha256"
        ),
        _parse_utc(
            document["available_at_utc"], "calendar.available_at_utc"
        ),
    )


def official_premarket_window(
    *,
    session_date: date,
    official_calendar: OfficialSessionCalendar,
) -> OfficialPremarketWindow:
    """Derive 04:00/09:25 boundaries from one injected official session."""

    if not isinstance(official_calendar, OfficialSessionCalendar):
        raise TypeError("official_calendar must be an OfficialSessionCalendar")
    if session_date.weekday() >= 5:
        raise CausalInputRejected("official session cannot be a weekend date")
    try:
        session = official_calendar.require_session(session_date)
    except CalendarUnavailable as exc:
        raise CausalInputRejected("official calendar coverage is unavailable") from exc
    except MarketClosed as exc:
        raise CausalInputRejected("market is officially closed") from exc
    if (
        official_calendar.calendar_name != "XNYS"
        or official_calendar.source != "alpaca_paper_v2_calendar"
    ):
        raise CausalInputRejected("official calendar identity is not approved")
    opened = session.open_utc
    closed = session.close_utc
    local_open = opened.astimezone(NEW_YORK)
    local_close = closed.astimezone(NEW_YORK)
    if (
        local_open.date() != session_date
        or local_close.date() != session_date
        or local_open.time().replace(tzinfo=None) != time(9, 30)
    ):
        raise CausalInputRejected("official session is not a 09:30 New York session")
    close_time = local_close.time().replace(tzinfo=None)
    if close_time > time(16, 0) or session.is_early_close != (
        close_time < time(16, 0)
    ):
        raise CausalInputRejected("official close or early-close identity is invalid")
    observation_start = datetime.combine(
        session_date, time(4, 0), tzinfo=NEW_YORK
    ).astimezone(UTC)
    cutoff = official_watchlist_cutoff_utc(session_date)
    if not observation_start < cutoff < opened < closed:
        raise CausalInputRejected("official premarket boundaries are invalid")
    return OfficialPremarketWindow(
        session_date=session_date,
        observation_start_utc=observation_start,
        cutoff_utc=cutoff,
        official_open_utc=opened,
        official_close_utc=closed,
        calendar_name=official_calendar.calendar_name,
        calendar_version=official_calendar.calendar_version,
        calendar_source=official_calendar.source,
        calendar_sha256=official_calendar.checksum,
        session_sha256=session.checksum,
        is_early_close=session.is_early_close,
    )


def _parse_entitlement(value: object) -> DataPlanEntitlement:
    document = _mapping(value, "entitlement")
    required = {
        "market_data_plan",
        "real_time_equity_feed",
        "websocket_symbol_limit",
        "screener_access",
        "news_access",
        "historical_limitations",
        "observed_at_utc",
    }
    _exact_keys(document, required, "entitlement")
    return DataPlanEntitlement(
        market_data_plan=_status(document["market_data_plan"], "market_data_plan"),
        real_time_equity_feed=_status(
            document["real_time_equity_feed"], "real_time_equity_feed"
        ),
        websocket_symbol_limit=_integer_or_none(
            document["websocket_symbol_limit"], "websocket_symbol_limit"
        ),
        screener_access=_status(document["screener_access"], "screener_access"),
        news_access=_status(document["news_access"], "news_access"),
        historical_limitations=_status(
            document["historical_limitations"], "historical_limitations"
        ),
        observed_at_utc=_parse_utc(document["observed_at_utc"], "observed_at_utc"),
    )


def _parse_asset(value: object) -> AssetEligibilityEvidence:
    document = _mapping(value, "asset")
    required = {
        "symbol",
        "observed_at_utc",
        "available_at_utc",
        "exchange",
        "security_type",
        "active",
        "tradable",
        "fractionable",
        "otc",
        "leveraged_or_inverse",
        "ipo_date",
        "metadata_complete",
        "security_status",
        "security_status_at_utc",
        "corporate_action_status",
        "last_reverse_split_at_utc",
        "sector",
        "concentration_cluster",
    }
    _exact_keys(document, required, "asset")
    ipo_date = document["ipo_date"]
    reverse_split = document["last_reverse_split_at_utc"]
    status_at = document["security_status_at_utc"]
    return AssetEligibilityEvidence(
        symbol=_text(document["symbol"], "asset.symbol", maximum=15),
        observed_at_utc=_parse_utc(
            document["observed_at_utc"], "asset.observed_at_utc"
        ),
        available_at_utc=_parse_utc(
            document["available_at_utc"], "asset.available_at_utc"
        ),
        exchange=_status(document["exchange"], "asset.exchange"),
        security_type=_status(document["security_type"], "asset.security_type"),
        active=_boolean(document["active"], "asset.active"),
        tradable=_boolean(document["tradable"], "asset.tradable"),
        fractionable=_boolean(document["fractionable"], "asset.fractionable"),
        otc=_boolean(document["otc"], "asset.otc"),
        leveraged_or_inverse=_boolean(
            document["leveraged_or_inverse"], "asset.leveraged_or_inverse"
        ),
        ipo_date=None if ipo_date is None else _parse_date(ipo_date, "asset.ipo_date"),
        metadata_complete=_boolean(
            document["metadata_complete"], "asset.metadata_complete"
        ),
        security_status=_status(
            document["security_status"], "asset.security_status"
        ),
        security_status_at_utc=(
            None
            if status_at is None
            else _parse_utc(status_at, "asset.security_status_at_utc")
        ),
        corporate_action_status=_status(
            document["corporate_action_status"], "asset.corporate_action_status"
        ),
        last_reverse_split_at_utc=(
            None
            if reverse_split is None
            else _parse_utc(reverse_split, "asset.last_reverse_split_at_utc")
        ),
        sector=(
            None
            if document["sector"] is None
            else _status(document["sector"], "asset.sector")
        ),
        concentration_cluster=(
            None
            if document["concentration_cluster"] is None
            else _status(
                document["concentration_cluster"],
                "asset.concentration_cluster",
            )
        ),
    )


def _parse_catalyst(value: object) -> CatalystRecord:
    document = _mapping(value, "catalyst")
    required = {
        "catalyst_id",
        "symbol",
        "event_type",
        "direction",
        "materiality",
        "source_tier",
        "source_name",
        "source_record_id",
        "published_at_utc",
        "first_available_at_utc",
        "updated_at_utc",
        "headline_hash",
        "content_hash",
        "novelty",
        "duplicate_group_id",
        "contradiction_status",
        "rumor_status",
        "manipulation_risk",
        "classifier_model_id",
        "classifier_prompt_id",
        "classifier_schema_version",
        "classification_confidence",
        "reason_codes",
    }
    _exact_keys(document, required, "catalyst")
    tier = document["source_tier"]
    if isinstance(tier, bool) or not isinstance(tier, int):
        raise CausalInputRejected("catalyst.source_tier must be an integer")
    reasons = tuple(
        _status(item, "catalyst.reason_code")
        for item in _sequence(document["reason_codes"], "catalyst.reason_codes")
    )
    return CatalystRecord(
        catalyst_id=_text(document["catalyst_id"], "catalyst.catalyst_id"),
        symbol=_text(document["symbol"], "catalyst.symbol", maximum=15),
        event_type=_status(document["event_type"], "catalyst.event_type"),
        direction=_status(document["direction"], "catalyst.direction"),
        materiality=_decimal(document["materiality"], "catalyst.materiality"),
        source_tier=SourceTier(tier),
        source_name=_text(document["source_name"], "catalyst.source_name"),
        source_record_id=_text(
            document["source_record_id"], "catalyst.source_record_id"
        ),
        published_at_utc=_parse_utc(
            document["published_at_utc"], "catalyst.published_at_utc"
        ),
        first_available_at_utc=_parse_utc(
            document["first_available_at_utc"],
            "catalyst.first_available_at_utc",
        ),
        updated_at_utc=_parse_utc(
            document["updated_at_utc"], "catalyst.updated_at_utc"
        ),
        headline_hash=_sha256(document["headline_hash"], "catalyst.headline_hash"),
        content_hash=_sha256(document["content_hash"], "catalyst.content_hash"),
        novelty=_status(document["novelty"], "catalyst.novelty"),
        duplicate_group_id=_text(
            document["duplicate_group_id"], "catalyst.duplicate_group_id"
        ),
        contradiction_status=_status(
            document["contradiction_status"], "catalyst.contradiction_status"
        ),
        rumor_status=_status(document["rumor_status"], "catalyst.rumor_status"),
        manipulation_risk=_status(
            document["manipulation_risk"], "catalyst.manipulation_risk"
        ),
        classifier_model_id=_text(
            document["classifier_model_id"], "catalyst.classifier_model_id"
        ),
        classifier_prompt_id=_text(
            document["classifier_prompt_id"], "catalyst.classifier_prompt_id"
        ),
        classifier_schema_version=_text(
            document["classifier_schema_version"],
            "catalyst.classifier_schema_version",
        ),
        classification_confidence=_decimal(
            document["classification_confidence"],
            "catalyst.classification_confidence",
        ),
        reason_codes=reasons,
    )


def _parse_historical_volume_evidence(
    value: object,
) -> HistoricalPremarketVolumeEvidence:
    document = _mapping(value, "historical_volume_evidence")
    required = {
        "symbol",
        "session_date",
        "cutoff_utc",
        "available_at_utc",
        "cumulative_share_volume",
        "feed",
        "official_session_sha256",
        "source_record_sha256s",
    }
    _exact_keys(document, required, "historical_volume_evidence")
    hashes = tuple(
        _sha256(item, "historical_volume.source_record_sha256")
        for item in _sequence(
            document["source_record_sha256s"],
            "historical_volume.source_record_sha256s",
        )
    )
    return HistoricalPremarketVolumeEvidence(
        symbol=_text(
            document["symbol"], "historical_volume.symbol", maximum=15
        ),
        session_date=_parse_date(
            document["session_date"], "historical_volume.session_date"
        ),
        cutoff_utc=_parse_utc(
            document["cutoff_utc"], "historical_volume.cutoff_utc"
        ),
        available_at_utc=_parse_utc(
            document["available_at_utc"], "historical_volume.available_at_utc"
        ),
        cumulative_share_volume=_decimal(
            document["cumulative_share_volume"],
            "historical_volume.cumulative_share_volume",
        ),
        feed=_status(document["feed"], "historical_volume.feed"),
        official_session_sha256=_sha256(
            document["official_session_sha256"],
            "historical_volume.official_session_sha256",
        ),
        source_record_sha256s=hashes,
    )


def _parse_historical_security_eligibility_evidence(
    value: object,
) -> HistoricalSecurityEligibilityEvidence:
    document = _mapping(value, "historical_security_eligibility_evidence")
    required = {
        "symbol",
        "session_date",
        "official_session_sha256",
        "eligible",
        "available_at_utc",
        "source_record_sha256s",
        "reason_codes",
    }
    _exact_keys(
        document,
        required,
        "historical_security_eligibility_evidence",
    )
    hashes = tuple(
        _sha256(item, "historical_security.source_record_sha256")
        for item in _sequence(
            document["source_record_sha256s"],
            "historical_security.source_record_sha256s",
        )
    )
    reasons = tuple(
        _status(item, "historical_security.reason_code")
        for item in _sequence(
            document["reason_codes"],
            "historical_security.reason_codes",
        )
    )
    return HistoricalSecurityEligibilityEvidence(
        symbol=_text(
            document["symbol"],
            "historical_security.symbol",
            maximum=15,
        ),
        session_date=_parse_date(
            document["session_date"],
            "historical_security.session_date",
        ),
        official_session_sha256=_sha256(
            document["official_session_sha256"],
            "historical_security.official_session_sha256",
        ),
        eligible=_boolean(
            document["eligible"],
            "historical_security.eligible",
        ),
        available_at_utc=_parse_utc(
            document["available_at_utc"],
            "historical_security.available_at_utc",
        ),
        source_record_sha256s=hashes,
        reason_codes=reasons,
    )


def _parse_observation(value: object) -> PremarketSymbolObservation:
    document = _mapping(value, "observation")
    required = {
        "symbol",
        "feed",
        "observed_at_utc",
        "available_at_utc",
        "prior_official_close",
        "prior_close_split_consistent",
        "premarket_reference_price",
        "premarket_reference_source",
        "premarket_reference_event_at_utc",
        "premarket_share_volume",
        "premarket_dollar_volume",
        "premarket_volume_through_utc",
        "premarket_volume_source_record_sha256s",
        "historical_same_cutoff_volume_evidence",
        "historical_security_eligibility_evidence",
        "regular_session_median_dollar_volume_20",
        "regular_session_median_share_volume_20",
        "atr_pct_20",
        "bid_price",
        "ask_price",
        "quote_event_at_utc",
        "quote_available_at_utc",
        "asset",
        "catalysts",
        "premarket_trade_count",
        "premarket_vwap",
        "premarket_high",
        "premarket_low",
        "displayed_bid_size",
        "displayed_ask_size",
        "candidate_seed_source",
        "atr_formula_id",
        "atr_source_session_count",
    }
    _exact_keys(document, required, "observation")
    current_volume_hashes = tuple(
        _sha256(item, "premarket_volume_source_record_sha256")
        for item in _sequence(
            document["premarket_volume_source_record_sha256s"],
            "premarket_volume_source_record_sha256s",
        )
    )
    history = tuple(
        _parse_historical_volume_evidence(item)
        for item in _sequence(
            document["historical_same_cutoff_volume_evidence"],
            "historical_same_cutoff_volume_evidence",
        )
    )
    historical_eligibility = tuple(
        _parse_historical_security_eligibility_evidence(item)
        for item in _sequence(
            document["historical_security_eligibility_evidence"],
            "historical_security_eligibility_evidence",
        )
    )
    catalyst_rows = _sequence(document["catalysts"], "catalysts")
    if len(catalyst_rows) > MAX_CATALYSTS_PER_SYMBOL:
        raise CausalInputRejected("catalyst count exceeds the bound")
    return PremarketSymbolObservation(
        symbol=_text(document["symbol"], "observation.symbol", maximum=15),
        feed=_status(document["feed"], "observation.feed"),
        observed_at_utc=_parse_utc(
            document["observed_at_utc"], "observation.observed_at_utc"
        ),
        available_at_utc=_parse_utc(
            document["available_at_utc"], "observation.available_at_utc"
        ),
        prior_official_close=_decimal(
            document["prior_official_close"], "prior_official_close"
        ),
        prior_close_split_consistent=_boolean(
            document["prior_close_split_consistent"],
            "prior_close_split_consistent",
        ),
        premarket_reference_price=_decimal(
            document["premarket_reference_price"], "premarket_reference_price"
        ),
        premarket_reference_source=_status(
            document["premarket_reference_source"],
            "premarket_reference_source",
        ),
        premarket_reference_event_at_utc=_parse_utc(
            document["premarket_reference_event_at_utc"],
            "premarket_reference_event_at_utc",
        ),
        premarket_share_volume=_decimal(
            document["premarket_share_volume"], "premarket_share_volume"
        ),
        premarket_dollar_volume=_decimal(
            document["premarket_dollar_volume"], "premarket_dollar_volume"
        ),
        premarket_volume_through_utc=_parse_utc(
            document["premarket_volume_through_utc"],
            "premarket_volume_through_utc",
        ),
        premarket_volume_source_record_sha256s=current_volume_hashes,
        historical_same_cutoff_volume_evidence=history,
        historical_security_eligibility_evidence=historical_eligibility,
        regular_session_median_dollar_volume_20=_decimal(
            document["regular_session_median_dollar_volume_20"],
            "regular_session_median_dollar_volume_20",
        ),
        regular_session_median_share_volume_20=_decimal(
            document["regular_session_median_share_volume_20"],
            "regular_session_median_share_volume_20",
        ),
        atr_pct_20=_decimal(document["atr_pct_20"], "atr_pct_20"),
        bid_price=_decimal(document["bid_price"], "bid_price"),
        ask_price=_decimal(document["ask_price"], "ask_price"),
        quote_event_at_utc=_parse_utc(
            document["quote_event_at_utc"], "quote_event_at_utc"
        ),
        quote_available_at_utc=_parse_utc(
            document["quote_available_at_utc"], "quote_available_at_utc"
        ),
        asset=_parse_asset(document["asset"]),
        catalysts=tuple(_parse_catalyst(item) for item in catalyst_rows),
        premarket_trade_count=_integer_or_none(
            document["premarket_trade_count"], "premarket_trade_count"
        ),
        premarket_vwap=_optional_decimal(
            document["premarket_vwap"], "premarket_vwap"
        ),
        premarket_high=_optional_decimal(
            document["premarket_high"], "premarket_high"
        ),
        premarket_low=_optional_decimal(document["premarket_low"], "premarket_low"),
        displayed_bid_size=_optional_decimal(
            document["displayed_bid_size"], "displayed_bid_size"
        ),
        displayed_ask_size=_optional_decimal(
            document["displayed_ask_size"], "displayed_ask_size"
        ),
        candidate_seed_source=_status(
            document["candidate_seed_source"], "candidate_seed_source"
        ),
        atr_formula_id=_status(document["atr_formula_id"], "atr_formula_id"),
        atr_source_session_count=_integer(
            document["atr_source_session_count"], "atr_source_session_count"
        ),
    )


def load_validated_watchlist_input(path: Path) -> ValidatedWatchlistInput:
    """Load strict observed-provider input; fixture/synthetic inputs are rejected."""

    document, input_sha256 = _read_strict_json(path)
    required = {
        "schema_version",
        "input_id",
        "provider",
        "evidence_classification",
        "synthetic_data",
        "fixture_data",
        "retrieval_complete",
        "availability_observed",
        "credential_values_included",
        "captured_at_utc",
        "source_record_sha256s",
        "session_date",
        "official_calendar",
        "official_open_utc",
        "official_close_utc",
        "watchlist_cutoff_utc",
        "source_revision",
        "entitlement",
        "observations",
    }
    _exact_keys(document, required, "input")
    if document["schema_version"] != CAUSAL_INPUT_SCHEMA:
        raise CausalInputRejected("causal input schema is unsupported")
    if _status(document["provider"], "provider") != "ALPACA":
        raise CausalInputRejected("provider must be ALPACA")
    if (
        _status(document["evidence_classification"], "evidence_classification")
        != "OBSERVED_PROVIDER_READ_ONLY"
        or _boolean(document["synthetic_data"], "synthetic_data")
        or _boolean(document["fixture_data"], "fixture_data")
        or not _boolean(document["retrieval_complete"], "retrieval_complete")
        or not _boolean(document["availability_observed"], "availability_observed")
        or _boolean(
            document["credential_values_included"], "credential_values_included"
        )
    ):
        raise CausalInputRejected(
            "only complete observed read-only provider evidence is accepted"
        )
    hashes = tuple(
        _sha256(item, "source_record_sha256")
        for item in _sequence(
            document["source_record_sha256s"], "source_record_sha256s"
        )
    )
    if not hashes or len(hashes) > MAX_SOURCE_HASHES or len(hashes) != len(set(hashes)):
        raise CausalInputRejected("source record hash set is incomplete or invalid")
    session_date = _parse_date(document["session_date"], "session_date")
    (
        official_calendar,
        calendar_source_sha256,
        calendar_available_at,
    ) = _parse_official_calendar(document["official_calendar"])
    if calendar_source_sha256 not in hashes:
        raise CausalInputRejected("calendar source hash is absent from the input lineage")
    window = official_premarket_window(
        session_date=session_date,
        official_calendar=official_calendar,
    )
    if _parse_utc(document["official_open_utc"], "official_open_utc") != (
        window.official_open_utc
    ) or _parse_utc(document["official_close_utc"], "official_close_utc") != (
        window.official_close_utc
    ):
        raise CausalInputRejected("caller session bounds disagree with official calendar")
    supplied_cutoff = _parse_utc(
        document["watchlist_cutoff_utc"], "watchlist_cutoff_utc"
    )
    if supplied_cutoff != window.cutoff_utc:
        raise CausalInputRejected("watchlist cutoff differs from 09:25 New York")
    rows = _sequence(document["observations"], "observations")
    if not rows or len(rows) > MAX_OBSERVATIONS:
        raise CausalInputRejected("observation population is empty or exceeds the bound")
    try:
        input_id = require_identifier(_text(document["input_id"], "input_id"), "input_id")
        source_revision = require_identifier(
            _text(document["source_revision"], "source_revision"),
            "source_revision",
        )
    except (TypeError, ValueError) as exc:
        raise CausalInputRejected("input identity is invalid") from exc
    observations = tuple(_parse_observation(row) for row in rows)
    entitlement = _parse_entitlement(document["entitlement"])
    captured_at = _parse_utc(document["captured_at_utc"], "captured_at_utc")
    declared_hashes = set(hashes)
    availability_times = [
        entitlement.observed_at_utc,
        calendar_available_at,
        window.cutoff_utc,
    ]
    for observation in observations:
        referenced_hashes = set(observation.premarket_volume_source_record_sha256s)
        availability_times.extend(
            (
                observation.available_at_utc,
                observation.quote_available_at_utc,
                observation.asset.available_at_utc,
            )
        )
        if observation.asset.security_status_at_utc is not None:
            availability_times.append(observation.asset.security_status_at_utc)
        for catalyst in observation.catalysts:
            availability_times.extend(
                (catalyst.first_available_at_utc, catalyst.updated_at_utc)
            )
        for history_row in observation.historical_same_cutoff_volume_evidence:
            referenced_hashes.update(history_row.source_record_sha256s)
            availability_times.append(history_row.available_at_utc)
        for eligibility_row in observation.historical_security_eligibility_evidence:
            referenced_hashes.update(eligibility_row.source_record_sha256s)
            availability_times.append(eligibility_row.available_at_utc)
        if not referenced_hashes.issubset(declared_hashes):
            raise CausalInputRejected(
                "observation lineage references an undeclared source hash"
            )
    if captured_at < max(availability_times):
        raise CausalInputRejected("input capture precedes included evidence availability")
    return ValidatedWatchlistInput(
        input_id=input_id,
        input_sha256=input_sha256,
        captured_at_utc=captured_at,
        window=window,
        official_calendar=official_calendar,
        entitlement=entitlement,
        observations=observations,
        source_revision=source_revision,
        source_record_sha256s=hashes,
    )


def build_sanitized_entitlement_receipt(
    entitlement: DataPlanEntitlement,
    *,
    source_evidence_sha256: str,
    recorded_at_utc: datetime,
) -> dict[str, object]:
    """Build a secret-free entitlement receipt without claiming a network fetch."""

    source_digest = _sha256(source_evidence_sha256, "source_evidence_sha256")
    return {
        "schema_version": ENTITLEMENT_RECEIPT_SCHEMA,
        "status": "SANITIZED_ENTITLEMENT_RECORDED",
        "provider": "ALPACA",
        "evidence_classification": "CALLER_SUPPLIED_OBSERVED_PROVIDER_READ_ONLY",
        "provider_fetch_performed_by_this_module": False,
        "credential_values_included": False,
        "source_evidence_sha256": source_digest,
        "recorded_at_utc": _utc_text(recorded_at_utc),
        **entitlement.to_dict(),
        "execution_authority": dict(_ZERO_EXECUTION_COUNTS),
        "adaptive_champion": "NO_TRADE",
        "edge_claim": EDGE_CLAIM,
    }


def load_sanitized_entitlement_evidence(
    path: Path,
    *,
    recorded_at_utc: datetime,
) -> dict[str, object]:
    """Validate a small entitlement evidence document and return its receipt."""

    document, source_hash = _read_strict_json(path)
    required = {
        "schema_version",
        "provider",
        "evidence_classification",
        "synthetic_data",
        "credential_values_included",
        "entitlement",
    }
    _exact_keys(document, required, "entitlement evidence")
    if (
        document["schema_version"] != ENTITLEMENT_EVIDENCE_SCHEMA
        or _status(document["provider"], "provider") != "ALPACA"
        or _status(
            document["evidence_classification"], "evidence_classification"
        )
        != "OBSERVED_PROVIDER_READ_ONLY"
        or _boolean(document["synthetic_data"], "synthetic_data")
        or _boolean(
            document["credential_values_included"], "credential_values_included"
        )
    ):
        raise CausalInputRejected("entitlement evidence is not observed and secret-free")
    return build_sanitized_entitlement_receipt(
        _parse_entitlement(document["entitlement"]),
        source_evidence_sha256=source_hash,
        recorded_at_utc=recorded_at_utc,
    )


def build_blocked_runtime_receipt(
    *,
    observed_at_utc: datetime,
    reason_codes: Sequence[str],
    status: str = "BLOCKED",
    session_date: date | None = None,
    input_sha256: str | None = None,
) -> dict[str, object]:
    """Create an explicit, zero-authority fail-closed runtime result."""

    selected_status = _status(status, "status")
    if selected_status not in {"BLOCKED", "NO_WATCHLIST"}:
        raise ValueError("blocked receipt status must be BLOCKED or NO_WATCHLIST")
    reasons = tuple(dict.fromkeys(_status(item, "reason_code") for item in reason_codes))
    if not reasons:
        raise ValueError("at least one reason code is required")
    return {
        "schema_version": RUNTIME_RECEIPT_SCHEMA,
        "status": selected_status,
        "reason_codes": list(reasons),
        "observed_at_utc": _utc_text(observed_at_utc),
        "session_date": None if session_date is None else session_date.isoformat(),
        "input_sha256": input_sha256,
        "watchlist_artifact_sha256": None,
        "watchlist_published": False,
        "authority": AUTHORITY,
        "adaptive_champion": "NO_TRADE",
        "edge_claim": EDGE_CLAIM,
        "execution_authority": dict(_ZERO_EXECUTION_COUNTS),
    }


def _validated_state_root(state_root: Path) -> Path:
    root = canonical_path(state_root)
    if path_has_link_component(root):
        raise DynamicWatchlistRuntimeError(
            "state_root cannot contain linked components"
        )
    if root.exists() and not root.is_dir():
        raise DynamicWatchlistRuntimeError("state_root must be a directory")
    return root


def _safe_target(root: Path, target: Path) -> Path:
    normalized = canonical_path(target)
    try:
        normalized.relative_to(root)
    except ValueError as exc:
        raise DynamicWatchlistRuntimeError(
            "runtime receipt path escaped state_root"
        ) from exc
    if path_has_link_component(normalized):
        raise DynamicWatchlistRuntimeError(
            "runtime receipt path cannot contain linked components"
        )
    return normalized


def _atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(path):
        raise DynamicWatchlistRuntimeError(
            "runtime receipt path cannot contain linked components"
        )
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


def publish_runtime_receipt(
    receipt: Mapping[str, object], state_root: Path
) -> PublishedRuntimeReceipt:
    """Publish canonical receipt bytes and a local hash-bound latest pointer."""

    root = _validated_state_root(state_root)
    raw = (canonical_json(dict(receipt)) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    session = receipt.get("session_date")
    partition = session if isinstance(session, str) and session else "undated"
    artifact = (
        root
        / "research"
        / "dynamic_watchlists"
        / "runtime_receipts"
        / partition
        / digest[:2]
        / f"receipt-{digest}.json"
    )
    artifact = _safe_target(root, artifact)
    if artifact.exists():
        if artifact.read_bytes() != raw:
            raise DynamicWatchlistRuntimeError("runtime receipt content collision")
    else:
        _atomic_write(artifact, raw)
    relative = artifact.relative_to(root).as_posix()
    pointer_payload = {
        "schema_version": "dynamic-watchlist-runtime-receipt-pointer-v1",
        "artifact_path": relative,
        "artifact_sha256": digest,
        "status": receipt.get("status"),
        "session_date": receipt.get("session_date"),
        "authority": AUTHORITY,
        "orders_submitted": 0,
    }
    pointer = (
        root
        / "research"
        / "dynamic_watchlists"
        / "latest_runtime_receipt.json"
    )
    pointer = _safe_target(root, pointer)
    _atomic_write(pointer, (canonical_json(pointer_payload) + "\n").encode("utf-8"))
    return PublishedRuntimeReceipt(artifact, pointer, digest, len(raw))


def freeze_validated_watchlist_input(
    validated: ValidatedWatchlistInput,
    *,
    state_root: Path,
    observed_at_utc: datetime,
) -> RuntimeRunResult:
    """Freeze/publish one already validated provider input with zero order authority."""

    observed = require_utc(observed_at_utc, "observed_at_utc")
    if observed < validated.captured_at_utc:
        raise CausalInputRejected("runtime observation precedes input capture")
    snapshot = freeze_watchlist(
        session_date=validated.window.session_date,
        official_calendar=validated.official_calendar,
        cutoff_utc=validated.window.cutoff_utc,
        entitlement=validated.entitlement,
        observations=validated.observations,
        source_revision=validated.source_revision,
    )
    published_watchlist = publish_watchlist(snapshot, state_root)
    selected = snapshot.selected
    receipt: dict[str, object] = {
        "schema_version": RUNTIME_RECEIPT_SCHEMA,
        "status": snapshot.status,
        "reason_codes": [
            "WATCHLIST_FROZEN_SHADOW_ONLY"
            if selected
            else "NO_ELIGIBLE_CAUSAL_CANDIDATES"
        ],
        "observed_at_utc": _utc_text(observed),
        "session_date": validated.window.session_date.isoformat(),
        "input_id": validated.input_id,
        "input_sha256": validated.input_sha256,
        "source_record_count": len(validated.source_record_sha256s),
        "official_calendar": {
            "calendar_name": validated.window.calendar_name,
            "calendar_version": validated.window.calendar_version,
            "calendar_source": validated.window.calendar_source,
            "calendar_sha256": validated.window.calendar_sha256,
            "session_sha256": validated.window.session_sha256,
            "is_early_close": validated.window.is_early_close,
        },
        "watchlist_artifact_sha256": published_watchlist.artifact_sha256,
        "watchlist_published": True,
        "watchlist_status": snapshot.status,
        "base_universe_count": len(snapshot.candidates),
        "eligible_count": sum(item.eligible for item in snapshot.candidates),
        "final_watchlist_count": len(selected),
        "final_top_five_symbols": [item.symbol for item in selected],
        "entitlement": validated.entitlement.to_dict(),
        "authority": AUTHORITY,
        "adaptive_champion": "NO_TRADE",
        "edge_claim": EDGE_CLAIM,
        "execution_authority": dict(_ZERO_EXECUTION_COUNTS),
    }
    published_receipt = publish_runtime_receipt(receipt, state_root)
    return RuntimeRunResult(
        receipt=receipt,
        published_receipt=published_receipt,
        snapshot=snapshot,
        published_watchlist=published_watchlist,
    )


def run_shadow_watchlist(
    *,
    state_root: Path,
    input_path: Path | None,
    observed_at_utc: datetime,
) -> RuntimeRunResult:
    """Run V10 from explicit provider input or publish a safe no-watchlist receipt."""

    observed = require_utc(observed_at_utc, "observed_at_utc")
    if input_path is None:
        receipt = build_blocked_runtime_receipt(
            observed_at_utc=observed,
            status="NO_WATCHLIST",
            reason_codes=("CAUSAL_PROVIDER_INPUT_NOT_SUPPLIED",),
        )
        return RuntimeRunResult(
            receipt=receipt,
            published_receipt=publish_runtime_receipt(receipt, state_root),
        )
    input_sha256: str | None = None
    session_date: date | None = None
    try:
        validated = load_validated_watchlist_input(input_path)
        input_sha256 = validated.input_sha256
        session_date = validated.window.session_date
        return freeze_validated_watchlist_input(
            validated,
            state_root=state_root,
            observed_at_utc=observed,
        )
    except CausalInputRejected:
        reasons = ("CAUSAL_PROVIDER_INPUT_REJECTED",)
    except (DynamicWatchlistError, ValueError, TypeError):
        reasons = ("WATCHLIST_ENGINE_REJECTED_INPUT",)
    receipt = build_blocked_runtime_receipt(
        observed_at_utc=observed,
        reason_codes=reasons,
        status="BLOCKED",
        session_date=session_date,
        input_sha256=input_sha256,
    )
    return RuntimeRunResult(
        receipt=receipt,
        published_receipt=publish_runtime_receipt(receipt, state_root),
    )


def _emit(document: Mapping[str, object]) -> None:
    print(canonical_json(dict(document)), flush=True)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="run the broker-neutral V10 premarket watchlist boundary"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    window = commands.add_parser("window", help="render official New York boundaries")
    window.add_argument("--session-date", required=True)
    window.add_argument("--calendar-input", type=Path, required=True)
    entitlement = commands.add_parser(
        "entitlement-receipt", help="validate and sanitize entitlement evidence"
    )
    entitlement.add_argument("--input", type=Path, required=True)
    run = commands.add_parser(
        "run", help="freeze from causal provider input or emit NO_WATCHLIST"
    )
    run.add_argument("--state-root", type=Path, default=Path("runtime"))
    run.add_argument("--input", type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    now = datetime.now(UTC)
    if arguments.command == "window":
        try:
            calendar_document, _ = _read_strict_json(arguments.calendar_input)
            official_calendar, _, _ = _parse_official_calendar(calendar_document)
            result = official_premarket_window(
                session_date=_parse_date(arguments.session_date, "session_date"),
                official_calendar=official_calendar,
            )
        except (CausalInputRejected, TypeError, ValueError):
            _emit(
                build_blocked_runtime_receipt(
                    observed_at_utc=now,
                    reason_codes=("OFFICIAL_SESSION_WINDOW_REJECTED",),
                )
            )
            return 3
        _emit(result.to_dict())
        return 0
    if arguments.command == "entitlement-receipt":
        try:
            receipt = load_sanitized_entitlement_evidence(
                arguments.input, recorded_at_utc=now
            )
        except (CausalInputRejected, TypeError, ValueError):
            _emit(
                build_blocked_runtime_receipt(
                    observed_at_utc=now,
                    reason_codes=("ENTITLEMENT_EVIDENCE_REJECTED",),
                )
            )
            return 3
        _emit(receipt)
        return 0
    result = run_shadow_watchlist(
        state_root=arguments.state_root,
        input_path=arguments.input,
        observed_at_utc=now,
    )
    output = dict(result.receipt)
    output["runtime_receipt_sha256"] = result.published_receipt.artifact_sha256
    _emit(output)
    return 0 if output["status"] in {"FROZEN", "NO_WATCHLIST"} else 3


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "CAUSAL_INPUT_SCHEMA",
    "ENTITLEMENT_EVIDENCE_SCHEMA",
    "ENTITLEMENT_RECEIPT_SCHEMA",
    "CausalInputRejected",
    "DynamicWatchlistRuntimeError",
    "OfficialPremarketWindow",
    "PublishedRuntimeReceipt",
    "RUNTIME_RECEIPT_SCHEMA",
    "RuntimeRunResult",
    "ValidatedWatchlistInput",
    "build_blocked_runtime_receipt",
    "build_sanitized_entitlement_receipt",
    "freeze_validated_watchlist_input",
    "load_sanitized_entitlement_evidence",
    "load_validated_watchlist_input",
    "main",
    "official_premarket_window",
    "official_watchlist_cutoff_utc",
    "publish_runtime_receipt",
    "run_shadow_watchlist",
]
