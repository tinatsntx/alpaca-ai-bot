"""Injected, GET-only Alpaca provider composition for the V10 shadow lane.

The scanner binds every response through ``dynamic_market_data_adapter`` and
then derives only causal, point-in-time features.  It never imports broker,
execution, order, position, account, or live-routing code.  Provider payloads,
headlines, URLs, asset names, and credentials are never persisted.

Alpaca's active-asset and market-data responses do not prove security type,
IPO date, initial halt/LULD state, or complete corporate-action clearance.
Those fields therefore remain explicitly unknown unless a separately injected
resolver supplies typed point-in-time evidence.  News likewise remains
unclassified unless a separately injected classifier returns a validated
``CatalystRecord``.  Unknown evidence is a rejection, never an inference.
"""

from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
from statistics import median
from typing import Callable, Iterable, Mapping, Protocol, Sequence
from zoneinfo import ZoneInfo

from .data import Feed, require_feed
from .domain import canonical_json, require_identifier, require_symbol, require_utc
from .dynamic_market_data_adapter import (
    AlpacaDynamicMarketDataRest,
    BoundActiveAsset,
    BoundBarPage,
    BoundCorporateAction,
    BoundNewsArticle,
    BoundOfficialCalendar,
    BoundStockBar,
    BoundStockSnapshot,
    DynamicJsonResponse,
    DynamicMarketDataAdapterError,
    DynamicReadRequest,
    EntitlementAccess,
    MarketDataPlan,
    ProviderReadEvidence,
    SanitizedEntitlementProbe,
    bind_active_assets,
    bind_corporate_actions,
    bind_news,
    bind_official_calendar,
    bind_stock_bars,
    bind_stock_snapshots,
    build_active_us_equity_assets_request,
    build_corporate_actions_request,
    build_news_request,
    build_official_calendar_request,
    build_stock_bars_request,
    build_stock_daily_bars_request,
    build_stock_snapshots_request,
)
from .dynamic_watchlist import (
    APPROVED_EXCHANGES,
    AssetEligibilityEvidence,
    CatalystRecord,
    DataPlanEntitlement,
    DynamicWatchlistError,
    HistoricalPremarketVolumeEvidence,
    HistoricalSecurityEligibilityEvidence,
    PremarketSymbolObservation,
    SourceTier,
)
from .dynamic_watchlist_runtime import (
    RuntimeRunResult,
    ValidatedWatchlistInput,
    build_blocked_runtime_receipt,
    freeze_validated_watchlist_input,
    official_premarket_window,
    official_watchlist_cutoff_utc,
    publish_runtime_receipt,
)
from .market_calendar import MarketSession


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
PROVIDER_SCAN_SCHEMA = "dynamic-provider-scan-audit-v1"
PROVIDER_SCAN_INPUT_SCHEMA = "dynamic-provider-scan-composed-input-v1"
_PROVIDER_SYMBOL_AUDIT_KEYS = {
    "symbol",
    "candidate_seed_source",
    "observation_created",
    "scanner_blocking_reason_codes",
    "watchlist_rejection_reason_codes",
    "feature_values",
    "source_record_sha256s",
}
_PROVIDER_DENOMINATOR_KEYS = {
    "base_universe_count",
    "observation_count",
    "symbols_with_scanner_rejections",
    "scanner_rejection_counts_by_reason",
    "watchlist_rejection_counts_by_reason",
}
MAX_SYMBOLS_PER_BATCH = 100
MAX_NEWS_SYMBOLS_PER_BATCH = 50
MAX_PROVIDER_SCAN_SYMBOLS = 20_000
MAX_BAR_PAGES_PER_BATCH = 250
MAX_NEWS_PAGES_PER_BATCH = 40
MAX_ACTION_PAGES_PER_BATCH = 20
CALENDAR_LOOKBACK_DAYS = 62
NEWS_LOOKBACK_DAYS = 7
CORPORATE_ACTION_LOOKBACK_DAYS = 366
CATALYST_CONTENT_HASH_POLICY = "ALPACA_NEWS_SUMMARY_SHA256_V1"
V10_ENTITLEMENT_PREFLIGHT_PATH = (
    Path(__file__).resolve().parents[1]
    / "artifacts"
    / "research"
    / "dynamic_watchlist_entitlement_preflight_v10.json"
)
V10_ENTITLEMENT_PREFLIGHT_SHA256 = (
    "c83d2d6948bea7701d9a2e67e76866a627e4af0025096e10108710051d91857b"
)


class DynamicProviderScanError(RuntimeError):
    """The provider scan could not produce trustworthy bounded evidence."""


class DynamicReadAdapter(Protocol):
    def fetch(self, request: DynamicReadRequest) -> DynamicJsonResponse: ...


class SecurityEvidenceResolver(Protocol):
    """Optional separately validated point-in-time security-master source."""

    def resolve(
        self,
        *,
        asset: BoundActiveAsset,
        corporate_actions: tuple[BoundCorporateAction, ...],
        cutoff_utc: datetime,
        expected_prior_sessions: tuple[MarketSession, ...],
    ) -> SecurityEvidenceResolution: ...


class CatalystClassifier(Protocol):
    """Optional classifier that returns a complete governed catalyst record."""

    def classify(
        self,
        *,
        article: BoundNewsArticle,
        symbol: str,
        cutoff_utc: datetime,
    ) -> CatalystRecord | None: ...


@dataclass(frozen=True, slots=True)
class PublishedProviderScanAudit:
    artifact_path: Path
    latest_pointer_path: Path
    artifact_sha256: str
    artifact_bytes: int


@dataclass(frozen=True, slots=True)
class LoadedProviderScanAudit:
    audit: Mapping[str, object]
    artifact_path: Path
    artifact_sha256: str


@dataclass(frozen=True, slots=True)
class ProviderScanRunResult:
    runtime_result: RuntimeRunResult
    audit: Mapping[str, object]
    published_audit: PublishedProviderScanAudit


@dataclass(frozen=True, slots=True)
class SecurityEvidenceResolution:
    evidence: AssetEligibilityEvidence
    source_provider: str
    source_revision: str
    evidence_classification: str
    available_at_utc: datetime
    source_record_sha256s: tuple[str, ...]
    historical_eligibility: tuple[HistoricalSecurityEligibilityEvidence, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.evidence, AssetEligibilityEvidence):
            raise TypeError("security resolution evidence type is invalid")
        object.__setattr__(
            self,
            "source_provider",
            require_identifier(self.source_provider, "security source_provider"),
        )
        object.__setattr__(
            self,
            "source_revision",
            require_identifier(self.source_revision, "security source_revision"),
        )
        if self.evidence_classification not in {
            "OBSERVED_POINT_IN_TIME_SECURITY_EVIDENCE",
            "CONTRACT_ONLY_SECURITY_EVIDENCE",
        }:
            raise ValueError("security evidence classification is invalid")
        available = require_utc(
            self.available_at_utc, "security resolution available_at_utc"
        )
        if available != self.evidence.available_at_utc:
            raise ValueError(
                "security resolution availability must match its evidence"
            )
        hashes = tuple(self.source_record_sha256s)
        if not hashes or len(hashes) != len(set(hashes)) or any(
            len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
            for value in hashes
        ):
            raise ValueError("security resolution requires SHA-256 lineage")
        historical = tuple(self.historical_eligibility)
        if any(
            not isinstance(item, HistoricalSecurityEligibilityEvidence)
            for item in historical
        ):
            raise TypeError("historical security eligibility type is invalid")
        historical_hashes = {
            value
            for item in historical
            for value in item.source_record_sha256s
        }
        if not historical_hashes.issubset(hashes):
            raise ValueError(
                "historical security lineage is absent from resolution lineage"
            )
        object.__setattr__(self, "available_at_utc", available)
        object.__setattr__(self, "source_record_sha256s", hashes)
        object.__setattr__(self, "historical_eligibility", historical)


@dataclass(frozen=True, slots=True)
class ProviderCaptureProvenance:
    provider: str
    evidence_classification: str
    capture_architecture: str
    fixed_origin_get: bool
    cutoff_complete: bool
    synthetic_data: bool
    fixture_data: bool
    promotion_qualifying: bool

    def __post_init__(self) -> None:
        allowed = {
            "CONTRACT_ONLY_INJECTED",
            "OBSERVED_PROVIDER_READ_ONLY",
        }
        if self.evidence_classification not in allowed:
            raise ValueError("provider evidence classification is invalid")
        if self.promotion_qualifying and (
            self.evidence_classification != "OBSERVED_PROVIDER_READ_ONLY"
            or not self.fixed_origin_get
            or not self.cutoff_complete
            or self.synthetic_data
            or self.fixture_data
        ):
            raise ValueError("promotion provenance must be complete observed evidence")

    def to_dict(self) -> dict[str, object]:
        return {
            "provider": self.provider,
            "evidence_classification": self.evidence_classification,
            "capture_architecture": self.capture_architecture,
            "fixed_origin_get": self.fixed_origin_get,
            "cutoff_complete": self.cutoff_complete,
            "synthetic_data": self.synthetic_data,
            "fixture_data": self.fixture_data,
            "promotion_qualifying": self.promotion_qualifying,
        }


CONTRACT_ONLY_PROVENANCE = ProviderCaptureProvenance(
    provider="INJECTED_CONTRACT",
    evidence_classification="CONTRACT_ONLY_INJECTED",
    capture_architecture="INJECTED_DETERMINISTIC_COMPOSITION",
    fixed_origin_get=False,
    cutoff_complete=False,
    synthetic_data=True,
    fixture_data=True,
    promotion_qualifying=False,
)
ON_DEMAND_ALPACA_REST_PROVENANCE = ProviderCaptureProvenance(
    provider="ALPACA",
    evidence_classification="OBSERVED_PROVIDER_READ_ONLY",
    capture_architecture="SEQUENTIAL_ON_DEMAND_REST",
    fixed_origin_get=True,
    cutoff_complete=False,
    synthetic_data=False,
    fixture_data=False,
    promotion_qualifying=False,
)


def _adapter_provenance(adapter: DynamicReadAdapter) -> ProviderCaptureProvenance:
    if type(adapter) is AlpacaDynamicMarketDataRest:
        return ON_DEMAND_ALPACA_REST_PROVENANCE
    return CONTRACT_ONLY_PROVENANCE


@dataclass(frozen=True, slots=True)
class _BarAggregate:
    share_volume: Decimal
    dollar_volume: Decimal | None
    vwap: Decimal | None
    high: Decimal
    low: Decimal
    close: Decimal
    trade_count: int | None
    closed_through_utc: datetime | None
    available_at_utc: datetime
    record_sha256s: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _ResolvedSecurityContext:
    evidence: AssetEligibilityEvidence
    prior_eligible_sessions: tuple[MarketSession, ...]
    historical_eligibility: tuple[HistoricalSecurityEligibilityEvidence, ...]


@dataclass(slots=True)
class _SymbolWork:
    asset: BoundActiveAsset
    reasons: set[str] = field(default_factory=set)
    source_record_sha256s: set[str] = field(default_factory=set)
    feature_values: dict[str, object] = field(default_factory=dict)
    observation_created: bool = False
    watchlist_rejection_reasons: tuple[str, ...] = ()


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _batches(symbols: Sequence[str], maximum: int) -> tuple[tuple[str, ...], ...]:
    if isinstance(maximum, bool) or not isinstance(maximum, int) or maximum <= 0:
        raise ValueError("batch maximum must be positive")
    ordered = tuple(sorted(symbols))
    if len(ordered) != len(set(ordered)):
        raise DynamicProviderScanError("provider scan symbols contain duplicates")
    return tuple(
        ordered[index : index + maximum]
        for index in range(0, len(ordered), maximum)
    )


def _premarket_start_utc(session_date: date) -> datetime:
    return datetime.combine(session_date, time(4), tzinfo=NEW_YORK).astimezone(UTC)


def _historical_cutoff_utc(session_date: date) -> datetime:
    return datetime.combine(session_date, time(9, 25), tzinfo=NEW_YORK).astimezone(
        UTC
    )


def _aggregate_bars(values: Iterable[BoundStockBar]) -> _BarAggregate | None:
    bars = tuple(sorted(values, key=lambda item: item.event_at_utc))
    if not bars:
        return None
    share_volume = sum((item.volume for item in bars), Decimal("0"))
    dollar_volume: Decimal | None
    if any(item.volume_weighted_price is None for item in bars):
        dollar_volume = None
    else:
        dollar_volume = sum(
            (
                item.volume * item.volume_weighted_price
                for item in bars
                if item.volume_weighted_price is not None
            ),
            Decimal("0"),
        )
    vwap = (
        None
        if dollar_volume is None or share_volume <= 0
        else dollar_volume / share_volume
    )
    trade_count = (
        None
        if any(item.trade_count is None for item in bars)
        else sum(item.trade_count or 0 for item in bars)
    )
    closed_through = (
        max(
            item.closed_at_utc
            for item in bars
            if item.closed_at_utc is not None
        )
        if all(item.closed_at_utc is not None for item in bars)
        else None
    )
    return _BarAggregate(
        share_volume=share_volume,
        dollar_volume=dollar_volume,
        vwap=vwap,
        high=max(item.high_price for item in bars),
        low=min(item.low_price for item in bars),
        close=bars[-1].close_price,
        trade_count=trade_count,
        closed_through_utc=closed_through,
        available_at_utc=max(item.evidence.available_at_utc for item in bars),
        record_sha256s=tuple(sorted({item.record_sha256 for item in bars})),
    )


def _decimal_median(values: Sequence[Decimal]) -> Decimal:
    if not values:
        raise ValueError("median requires observations")
    selected = median(tuple(values))
    return selected if isinstance(selected, Decimal) else Decimal(str(selected))


def _atr20_pct(
    aggregates: Sequence[tuple[MarketSession, _BarAggregate]],
) -> Decimal | None:
    ordered = tuple(sorted(aggregates, key=lambda item: item[0].session_date))
    if len(ordered) != 21:
        return None
    true_ranges: list[Decimal] = []
    previous_close = ordered[0][1].close
    for _, current in ordered[1:]:
        true_ranges.append(
            max(
                current.high - current.low,
                abs(current.high - previous_close),
                abs(current.low - previous_close),
            )
        )
        previous_close = current.close
    if previous_close <= 0 or len(true_ranges) != 20:
        return None
    return sum(true_ranges, Decimal("0")) / Decimal("20") / previous_close * Decimal(
        "100"
    )


def _entitlement(probe: SanitizedEntitlementProbe) -> DataPlanEntitlement:
    limitations = "_AND_".join(probe.historical_limitations)
    return DataPlanEntitlement(
        market_data_plan=MarketDataPlan(probe.market_data_plan).value,
        real_time_equity_feed=require_feed(
            probe.real_time_equity_feed
        ).value.upper(),
        websocket_symbol_limit=probe.websocket_symbol_limit,
        screener_access=EntitlementAccess(probe.screener_access).value,
        news_access=EntitlementAccess(probe.news_access).value,
        historical_limitations=limitations,
        observed_at_utc=probe.observed_at_utc,
    )


def _load_v10_entitlement_probe(
    path: Path = V10_ENTITLEMENT_PREFLIGHT_PATH,
) -> SanitizedEntitlementProbe:
    """Load the exact preregistered, sanitized IEX-only V10 preflight."""

    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise DynamicProviderScanError(
            "the frozen V10 entitlement preflight is unavailable"
        ) from exc
    digest = hashlib.sha256(raw).hexdigest()
    if digest != V10_ENTITLEMENT_PREFLIGHT_SHA256:
        raise DynamicProviderScanError(
            "the frozen V10 entitlement preflight hash does not match"
        )
    try:
        payload = json.loads(raw)
        websocket = payload["websocket_symbol_limit"]
        observed = datetime.fromisoformat(
            payload["observed_at_utc"].replace("Z", "+00:00")
        )
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise DynamicProviderScanError(
            "the frozen V10 entitlement preflight is malformed"
        ) from exc
    expected = {
        "schema_version": "dynamic-watchlist-entitlement-preflight-v1",
        "provider": "ALPACA",
        "market_data_plan": "BASIC_INFERRED_FROM_ENTITLEMENT_BEHAVIOR",
        "real_time_equity_feed": "IEX",
        "screener_access": "AVAILABLE",
        "news_access": "AVAILABLE",
        "historical_limitations": (
            "SIP_DATA_MUST_END_AT_LEAST_15_MINUTES_BEFORE_REQUEST_TIME"
        ),
        "scanner_data_status": "IEX_ONLY",
        "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
        "second_stock_websocket_opened": False,
        "provider_payloads_included": False,
        "account_identifiers_included": False,
        "secret_values_included": False,
    }
    if not isinstance(payload, dict) or any(
        payload.get(key) != value for key, value in expected.items()
    ):
        raise DynamicProviderScanError(
            "the frozen V10 entitlement preflight semantics do not match"
        )
    if not isinstance(websocket, dict) or websocket != {
        "value": 30,
        "evidence": "PROVIDER_DOCUMENTED_BASIC_PLAN_MAPPING_NOT_STRESS_TESTED",
    }:
        raise DynamicProviderScanError(
            "the frozen V10 websocket entitlement does not match"
        )
    return SanitizedEntitlementProbe(
        market_data_plan=MarketDataPlan.BASIC,
        real_time_equity_feed=Feed.IEX,
        websocket_symbol_limit=30,
        screener_access=EntitlementAccess.VERIFIED_AVAILABLE,
        news_access=EntitlementAccess.VERIFIED_AVAILABLE,
        historical_limitations=(
            "SIP_DATA_MUST_END_AT_LEAST_15_MINUTES_BEFORE_REQUEST_TIME",
        ),
        observed_at_utc=require_utc(observed, "preflight observed_at_utc"),
        evidence_sha256s=(digest,),
    )


def _evidence_key(evidence: ProviderReadEvidence) -> tuple[str, str, str]:
    return (
        evidence.endpoint.value,
        evidence.request_sha256,
        evidence.payload_sha256,
    )


def _has_incomplete_provider_evidence(reasons: Iterable[str]) -> bool:
    return any(
        "PROVIDER_READ_FAILED" in reason
        or "PAGINATION_" in reason
        or "DUPLICATE_ACROSS_" in reason
        or reason.endswith("BAR_IDENTITY_INVALID")
        for reason in reasons
    )


def _atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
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


def _validated_state_root(state_root: Path) -> Path:
    unresolved = Path(os.path.abspath(Path(state_root)))
    if any(item.is_symlink() for item in (unresolved, *unresolved.parents)):
        raise DynamicProviderScanError("state_root cannot contain linked components")
    root = unresolved.resolve()
    if root.exists() and not root.is_dir():
        raise DynamicProviderScanError("state_root must be a directory")
    return root


def _reject_linked_components(root: Path, target: Path) -> None:
    try:
        relative = target.relative_to(root)
    except ValueError as exc:
        raise DynamicProviderScanError("provider-scan path escaped state_root") from exc
    current = root
    if current.is_symlink():
        raise DynamicProviderScanError("provider-scan path cannot be linked")
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise DynamicProviderScanError("provider-scan path cannot be linked")


def publish_provider_scan_audit(
    audit: Mapping[str, object], state_root: Path
) -> PublishedProviderScanAudit:
    root = _validated_state_root(state_root)
    raw_session_date = audit.get("session_date")
    if not isinstance(raw_session_date, str):
        raise DynamicProviderScanError("provider-scan session_date must be exact ISO")
    try:
        parsed_session_date = date.fromisoformat(raw_session_date)
    except ValueError as exc:
        raise DynamicProviderScanError(
            "provider-scan session_date must be exact ISO"
        ) from exc
    session_date = parsed_session_date.isoformat()
    if raw_session_date != session_date:
        raise DynamicProviderScanError("provider-scan session_date must be exact ISO")
    raw = (canonical_json(dict(audit)) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    pointer = root / "research" / "dynamic_provider_scans" / "latest.json"
    existing_session: date | None = None
    if pointer.exists() or pointer.is_symlink():
        existing = load_latest_provider_scan_audit(root)
        existing_session_value = existing.audit.get("session_date")
        if not isinstance(existing_session_value, str):
            raise DynamicProviderScanError("existing provider-scan session is invalid")
        existing_session = date.fromisoformat(existing_session_value)
    artifact = (
        root
        / "research"
        / "dynamic_provider_scans"
        / session_date
        / digest[:2]
        / f"provider-scan-{digest}.json"
    )
    _reject_linked_components(root, artifact)
    if artifact.exists():
        if artifact.read_bytes() != raw:
            raise DynamicProviderScanError("provider-scan artifact collision")
    else:
        _atomic_write(artifact, raw)
    if existing_session is not None and existing_session > parsed_session_date:
        return PublishedProviderScanAudit(artifact, pointer, digest, len(raw))
    _reject_linked_components(root, pointer)
    pointer_payload = {
        "schema_version": "dynamic-provider-scan-pointer-v1",
        "artifact_path": artifact.relative_to(root).as_posix(),
        "artifact_sha256": digest,
        "session_date": audit.get("session_date"),
        "authority": "SHADOW_ONLY",
        "broker_clients": 0,
        "orders_submitted": 0,
    }
    _atomic_write(
        pointer, (canonical_json(pointer_payload) + "\n").encode("utf-8")
    )
    return PublishedProviderScanAudit(artifact, pointer, digest, len(raw))


def load_latest_provider_scan_audit(state_root: Path) -> LoadedProviderScanAudit:
    """Load and verify the paired, full-denominator provider audit pointer."""

    root = _validated_state_root(state_root)
    pointer = root / "research" / "dynamic_provider_scans" / "latest.json"
    _reject_linked_components(root, pointer)
    if pointer.is_symlink() or not pointer.is_file():
        raise DynamicProviderScanError("provider-scan pointer is unavailable")

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise DynamicProviderScanError("provider-scan JSON has duplicate keys")
            result[key] = value
        return result

    try:
        pointer_document = json.loads(
            pointer.read_bytes(), object_pairs_hook=unique_object
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DynamicProviderScanError("provider-scan pointer is malformed") from exc
    expected_pointer_keys = {
        "schema_version",
        "artifact_path",
        "artifact_sha256",
        "session_date",
        "authority",
        "broker_clients",
        "orders_submitted",
    }
    if not isinstance(pointer_document, dict) or set(pointer_document) != (
        expected_pointer_keys
    ):
        raise DynamicProviderScanError("provider-scan pointer schema is invalid")
    if (
        pointer_document["schema_version"] != "dynamic-provider-scan-pointer-v1"
        or pointer_document["authority"] != "SHADOW_ONLY"
        or pointer_document["broker_clients"] != 0
        or pointer_document["orders_submitted"] != 0
    ):
        raise DynamicProviderScanError("provider-scan pointer authority is invalid")
    relative_text = pointer_document["artifact_path"]
    digest = pointer_document["artifact_sha256"]
    session_text = pointer_document["session_date"]
    if not isinstance(relative_text, str) or not isinstance(digest, str):
        raise DynamicProviderScanError("provider-scan pointer identity is invalid")
    if len(digest) != 64 or any(
        character not in "0123456789abcdef" for character in digest
    ):
        raise DynamicProviderScanError("provider-scan pointer hash is invalid")
    if not isinstance(session_text, str):
        raise DynamicProviderScanError("provider-scan pointer session is invalid")
    try:
        parsed_session = date.fromisoformat(session_text)
    except ValueError as exc:
        raise DynamicProviderScanError("provider-scan pointer session is invalid") from exc
    if parsed_session.isoformat() != session_text:
        raise DynamicProviderScanError("provider-scan pointer session is noncanonical")
    expected_relative = (
        Path("research")
        / "dynamic_provider_scans"
        / session_text
        / digest[:2]
        / f"provider-scan-{digest}.json"
    )
    if Path(relative_text).as_posix() != expected_relative.as_posix():
        raise DynamicProviderScanError("provider-scan pointer path is invalid")
    artifact_candidate = root / expected_relative
    if artifact_candidate.is_symlink():
        raise DynamicProviderScanError("provider-scan artifact cannot be a symlink")
    artifact = artifact_candidate.resolve()
    try:
        artifact.relative_to(root)
    except ValueError as exc:
        raise DynamicProviderScanError("provider-scan artifact escaped state root") from exc
    if artifact.is_symlink() or not artifact.is_file():
        raise DynamicProviderScanError("provider-scan artifact is unavailable")
    try:
        raw = artifact.read_bytes()
        audit = json.loads(raw, object_pairs_hook=unique_object)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DynamicProviderScanError("provider-scan artifact is malformed") from exc
    if hashlib.sha256(raw).hexdigest() != digest:
        raise DynamicProviderScanError("provider-scan artifact hash mismatch")
    if not isinstance(audit, dict) or raw != (
        canonical_json(audit) + "\n"
    ).encode("utf-8"):
        raise DynamicProviderScanError("provider-scan artifact is not canonical")
    if (
        audit.get("schema_version") != PROVIDER_SCAN_SCHEMA
        or audit.get("session_date") != session_text
        or audit.get("authority") != "SHADOW_ONLY"
        or audit.get("credential_values_included") is not False
        or audit.get("raw_provider_payloads_included") is not False
        or audit.get("raw_news_content_included") is not False
    ):
        raise DynamicProviderScanError("provider-scan artifact policy is invalid")
    rows = audit.get("symbol_audits")
    denominator = audit.get("full_denominator")
    pairing = audit.get("watchlist_pairing")
    execution = audit.get("execution_authority")
    if (
        not isinstance(rows, list)
        or not isinstance(denominator, dict)
        or not isinstance(pairing, dict)
        or not isinstance(execution, dict)
    ):
        raise DynamicProviderScanError("provider-scan paired denominator is invalid")
    symbols: list[str] = []
    observation_count = 0
    symbols_with_scanner_rejections = 0
    scanner_counts: Counter[str] = Counter()
    watchlist_counts: Counter[str] = Counter()
    for row in rows:
        if not isinstance(row, dict) or set(row) != _PROVIDER_SYMBOL_AUDIT_KEYS:
            raise DynamicProviderScanError("provider-scan symbol row schema is invalid")
        try:
            symbol = require_symbol(row["symbol"])
        except (TypeError, ValueError) as exc:
            raise DynamicProviderScanError(
                "provider-scan symbol row identity is invalid"
            ) from exc
        if row["symbol"] != symbol:
            raise DynamicProviderScanError(
                "provider-scan symbol row identity is noncanonical"
            )
        if row["candidate_seed_source"] != "ACTIVE_US_EQUITY_ASSETS":
            raise DynamicProviderScanError(
                "provider-scan symbol row seed authority is invalid"
            )
        if not isinstance(row["observation_created"], bool):
            raise DynamicProviderScanError(
                "provider-scan symbol row observation flag is invalid"
            )
        scanner_reasons = row["scanner_blocking_reason_codes"]
        watchlist_reasons = row["watchlist_rejection_reason_codes"]
        if (
            not isinstance(scanner_reasons, list)
            or not isinstance(watchlist_reasons, list)
            or not all(isinstance(reason, str) for reason in scanner_reasons)
            or not all(isinstance(reason, str) for reason in watchlist_reasons)
            or len(scanner_reasons) != len(set(scanner_reasons))
            or len(watchlist_reasons) != len(set(watchlist_reasons))
        ):
            raise DynamicProviderScanError(
                "provider-scan symbol row reason codes are invalid"
            )
        try:
            normalized_scanner_reasons = tuple(
                require_identifier(reason, "scanner reason code")
                for reason in scanner_reasons
            )
            normalized_watchlist_reasons = tuple(
                require_identifier(reason, "watchlist reason code")
                for reason in watchlist_reasons
            )
        except (TypeError, ValueError) as exc:
            raise DynamicProviderScanError(
                "provider-scan symbol row reason codes are invalid"
            ) from exc
        feature_values = row["feature_values"]
        source_hashes = row["source_record_sha256s"]
        if not isinstance(feature_values, dict):
            raise DynamicProviderScanError(
                "provider-scan symbol row feature values are invalid"
            )
        if (
            not isinstance(source_hashes, list)
            or not source_hashes
            or any(
                not isinstance(value, str)
                or len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)
                for value in source_hashes
            )
            or source_hashes != sorted(set(source_hashes))
        ):
            raise DynamicProviderScanError(
                "provider-scan symbol row source hashes are invalid"
            )
        symbols.append(symbol)
        observation_count += int(row["observation_created"])
        symbols_with_scanner_rejections += int(bool(normalized_scanner_reasons))
        scanner_counts.update(normalized_scanner_reasons)
        watchlist_counts.update(normalized_watchlist_reasons)
    if symbols != sorted(set(symbols)):
        raise DynamicProviderScanError(
            "provider-scan symbol rows must be unique and canonically ordered"
        )
    if set(denominator) != _PROVIDER_DENOMINATOR_KEYS:
        raise DynamicProviderScanError("provider-scan denominator schema is invalid")
    claimed_counts = (
        audit.get("base_universe_count"),
        audit.get("observation_count"),
        denominator.get("base_universe_count"),
        denominator.get("observation_count"),
        denominator.get("symbols_with_scanner_rejections"),
    )
    if any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in claimed_counts
    ):
        raise DynamicProviderScanError("provider-scan denominator counts are invalid")
    for count_field in (
        "scanner_rejection_counts_by_reason",
        "watchlist_rejection_counts_by_reason",
    ):
        claimed_map = denominator.get(count_field)
        if (
            not isinstance(claimed_map, dict)
            or any(
                not isinstance(reason, str)
                or isinstance(count, bool)
                or not isinstance(count, int)
                or count <= 0
                for reason, count in claimed_map.items()
            )
        ):
            raise DynamicProviderScanError(
                "provider-scan denominator rejection counts are invalid"
            )
        try:
            for reason in claimed_map:
                require_identifier(reason, "denominator reason code")
        except ValueError as exc:
            raise DynamicProviderScanError(
                "provider-scan denominator rejection counts are invalid"
            ) from exc
    if (
        len(rows) != audit.get("base_universe_count")
        or denominator.get("base_universe_count") != len(rows)
        or observation_count != audit.get("observation_count")
        or denominator.get("observation_count") != observation_count
        or denominator.get("symbols_with_scanner_rejections")
        != symbols_with_scanner_rejections
        or denominator.get("scanner_rejection_counts_by_reason")
        != dict(sorted(scanner_counts.items()))
        or denominator.get("watchlist_rejection_counts_by_reason")
        != dict(sorted(watchlist_counts.items()))
        or pairing.get("session_date") != session_text
        or pairing.get("runtime_receipt_status")
        != audit.get("runtime_receipt_status")
        or pairing.get("watchlist_artifact_sha256")
        != audit.get("watchlist_artifact_sha256")
    ):
        raise DynamicProviderScanError("provider-scan denominator pairing mismatch")
    numeric_mutations = (
        "broker_clients_created",
        "order_intents_created",
        "client_order_ids_created",
        "orders_submitted",
        "orders_canceled",
        "orders_replaced",
        "position_mutations",
    )
    if any(execution.get(key) != 0 for key in numeric_mutations):
        raise DynamicProviderScanError("provider-scan execution authority is nonzero")
    if (
        execution.get("individual_stock_paper_orders") != "DISABLED"
        or execution.get("dynamic_stock_sizing_authority")
        != "NONE_SHADOW_COUNTERFACTUAL_ONLY"
        or execution.get("signed_individual_stock_promotion_receipt")
        != "REQUIRED_NOT_PRESENT"
        or execution.get("automatic_promotion") is not False
        or execution.get("runtime_github_authority") != "NONE"
        or execution.get("live_money") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise DynamicProviderScanError("provider-scan execution policy is invalid")
    return LoadedProviderScanAudit(audit, artifact, digest)


class _ProviderScanner:
    def __init__(
        self,
        *,
        adapter: DynamicReadAdapter,
        entitlement_probe: SanitizedEntitlementProbe,
        state_root: Path,
        clock: Callable[[], datetime],
        security_resolver: SecurityEvidenceResolver | None,
        catalyst_classifier: CatalystClassifier | None,
    ) -> None:
        self.adapter = adapter
        self.entitlement_probe = entitlement_probe
        self.state_root = Path(state_root)
        self.clock = clock
        self.security_resolver = security_resolver
        self.catalyst_classifier = catalyst_classifier
        self.adapter_provenance = _adapter_provenance(adapter)
        self.external_callbacks_supplied = (
            security_resolver is not None or catalyst_classifier is not None
        )
        self.provenance = (
            CONTRACT_ONLY_PROVENANCE
            if self.external_callbacks_supplied
            else self.adapter_provenance
        )
        self.evidence: dict[tuple[str, str, str], ProviderReadEvidence] = {}
        self.source_hashes: set[str] = set(entitlement_probe.evidence_sha256s)
        self.works: dict[str, _SymbolWork] = {}
        self._additional_availability_utc: list[datetime] = []
        self._last_clock_utc: datetime | None = None
        self._clock_regressed = False

    def _clock_utc(self, name: str) -> datetime:
        observed = require_utc(self.clock(), name)
        if self._last_clock_utc is not None and observed < self._last_clock_utc:
            self._clock_regressed = True
            return self._last_clock_utc
        self._last_clock_utc = observed
        return observed

    def _fetch(self, request: DynamicReadRequest) -> tuple[DynamicJsonResponse, datetime]:
        response = self.adapter.fetch(request)
        received = self._clock_utc("provider received_at_utc")
        return response, received

    def _remember_evidence(self, evidence: ProviderReadEvidence) -> None:
        self.evidence[_evidence_key(evidence)] = evidence
        self.source_hashes.add(evidence.payload_sha256)

    def _provider_composition_incomplete(self) -> bool:
        incomplete = False
        for work in self.works.values():
            if _has_incomplete_provider_evidence(work.reasons):
                work.reasons.add("PROVIDER_COMPOSITION_INCOMPLETE")
                incomplete = True
        return incomplete

    def _latest_included_availability(
        self,
        *,
        cutoff_utc: datetime,
        observations: Sequence[PremarketSymbolObservation],
    ) -> datetime:
        availability = [
            cutoff_utc,
            self.entitlement_probe.observed_at_utc,
            *(item.available_at_utc for item in self.evidence.values()),
            *self._additional_availability_utc,
        ]
        for observation in observations:
            availability.extend(
                (
                    observation.available_at_utc,
                    observation.quote_available_at_utc,
                    observation.asset.available_at_utc,
                )
            )
            if observation.asset.security_status_at_utc is not None:
                availability.append(observation.asset.security_status_at_utc)
            for catalyst in observation.catalysts:
                availability.extend(
                    (catalyst.first_available_at_utc, catalyst.updated_at_utc)
                )
            availability.extend(
                row.available_at_utc
                for row in observation.historical_same_cutoff_volume_evidence
            )
            availability.extend(
                row.available_at_utc
                for row in observation.historical_security_eligibility_evidence
            )
        return max(availability)

    def _fetch_calendar(
        self, *, session_date: date, cutoff_utc: datetime
    ) -> BoundOfficialCalendar:
        request = build_official_calendar_request(
            start_date=session_date - timedelta(days=CALENDAR_LOOKBACK_DAYS),
            end_date=session_date,
        )
        response, received = self._fetch(request)
        bound = bind_official_calendar(
            request=request,
            response=response,
            received_at_utc=received,
            cutoff_utc=cutoff_utc,
        )
        self._remember_evidence(bound.evidence)
        self.source_hashes.update(item.record_sha256 for item in bound.sessions)
        return bound

    def _fetch_assets(self, *, cutoff_utc: datetime) -> tuple[BoundActiveAsset, ...]:
        request = build_active_us_equity_assets_request()
        response, received = self._fetch(request)
        bound = bind_active_assets(
            request=request,
            response=response,
            received_at_utc=received,
            cutoff_utc=cutoff_utc,
        )
        self._remember_evidence(bound.evidence)
        if len(bound.records) > MAX_PROVIDER_SCAN_SYMBOLS:
            raise DynamicProviderScanError("active universe exceeded provider-scan bound")
        self.source_hashes.update(item.record_sha256 for item in bound.records)
        return bound.records

    def _fetch_snapshots(
        self, *, symbols: tuple[str, ...], feed: Feed, cutoff_utc: datetime
    ) -> dict[str, BoundStockSnapshot]:
        records: dict[str, BoundStockSnapshot] = {}
        for batch in _batches(symbols, MAX_SYMBOLS_PER_BATCH):
            try:
                request = build_stock_snapshots_request(symbols=batch, feed=feed)
                response, received = self._fetch(request)
                bound = bind_stock_snapshots(
                    request=request,
                    response=response,
                    received_at_utc=received,
                    cutoff_utc=cutoff_utc,
                )
            except (DynamicMarketDataAdapterError, TypeError, ValueError):
                for symbol in batch:
                    self.works[symbol].reasons.add("SNAPSHOT_PROVIDER_READ_FAILED")
                continue
            self._remember_evidence(bound.evidence)
            returned_symbols = {item.symbol for item in bound.records}
            for symbol in set(batch) - returned_symbols:
                self.works[symbol].reasons.add(
                    "SNAPSHOT_PROVIDER_READ_FAILED_MISSING_SYMBOL"
                )
            for item in bound.records:
                records[item.symbol] = item
                self.source_hashes.add(item.record_sha256)
                self.works[item.symbol].source_record_sha256s.add(item.record_sha256)
        return records

    def _fetch_bar_pages(
        self,
        *,
        symbols: tuple[str, ...],
        feed: Feed,
        start_utc: datetime,
        end_utc: datetime,
        cutoff_utc: datetime,
        reason_prefix: str,
        timeframe: str,
        adjustment: str,
    ) -> tuple[BoundStockBar, ...]:
        all_records: list[BoundStockBar] = []
        identities: set[tuple[str, datetime]] = set()
        for batch in _batches(symbols, MAX_SYMBOLS_PER_BATCH):
            token: str | None = None
            seen_tokens: set[str] = set()
            complete = False
            for _ in range(MAX_BAR_PAGES_PER_BATCH):
                try:
                    request = (
                        build_stock_bars_request(
                            symbols=batch,
                            feed=feed,
                            start_utc=start_utc,
                            end_utc=end_utc,
                            page_token=token,
                        )
                        if timeframe == "1Min" and adjustment == "raw"
                        else build_stock_daily_bars_request(
                            symbols=batch,
                            feed=feed,
                            start_utc=start_utc,
                            end_utc=end_utc,
                            page_token=token,
                        )
                    )
                    response, received = self._fetch(request)
                    page: BoundBarPage = bind_stock_bars(
                        request=request,
                        response=response,
                        received_at_utc=received,
                        cutoff_utc=cutoff_utc,
                    )
                except (DynamicMarketDataAdapterError, TypeError, ValueError):
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            f"{reason_prefix}_BAR_PROVIDER_READ_FAILED"
                        )
                    break
                self._remember_evidence(page.evidence)
                if any(
                    item.timeframe != timeframe
                    or item.adjustment != adjustment
                    or item.feed is not feed
                    for item in page.records
                ):
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            f"{reason_prefix}_BAR_IDENTITY_INVALID"
                        )
                    break
                duplicate = False
                for item in page.records:
                    identity = (item.symbol, item.event_at_utc)
                    if identity in identities:
                        duplicate = True
                        break
                    identities.add(identity)
                    all_records.append(item)
                    self.source_hashes.add(item.record_sha256)
                    self.works[item.symbol].source_record_sha256s.add(
                        item.record_sha256
                    )
                if duplicate:
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            f"{reason_prefix}_BAR_DUPLICATE_ACROSS_PAGES"
                        )
                    break
                token = page.next_page_token
                if token is None:
                    complete = True
                    break
                if token in seen_tokens:
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            f"{reason_prefix}_BAR_PAGINATION_LOOP"
                        )
                    break
                seen_tokens.add(token)
            if not complete:
                for symbol in batch:
                    self.works[symbol].reasons.add(
                        f"{reason_prefix}_BAR_PAGINATION_INCOMPLETE"
                    )
        return tuple(sorted(all_records, key=lambda item: (item.symbol, item.event_at_utc)))

    def _fetch_historical_premarket_bars(
        self,
        *,
        symbols: tuple[str, ...],
        sessions: tuple[MarketSession, ...],
        feed: Feed,
        cutoff_utc: datetime,
    ) -> tuple[BoundStockBar, ...]:
        records: list[BoundStockBar] = []
        for session in sessions:
            records.extend(
                self._fetch_bar_pages(
                    symbols=symbols,
                    feed=feed,
                    start_utc=_premarket_start_utc(session.session_date),
                    end_utc=(
                        _historical_cutoff_utc(session.session_date)
                        - timedelta(microseconds=1)
                    ),
                    cutoff_utc=cutoff_utc,
                    reason_prefix="HISTORICAL_PREMARKET",
                    timeframe="1Min",
                    adjustment="raw",
                )
            )
        identities = [(item.symbol, item.event_at_utc) for item in records]
        if len(identities) != len(set(identities)):
            for symbol in symbols:
                self.works[symbol].reasons.add(
                    "HISTORICAL_PREMARKET_BAR_DUPLICATE_ACROSS_SESSIONS"
                )
            return ()
        return tuple(
            sorted(records, key=lambda item: (item.symbol, item.event_at_utc))
        )

    def _fetch_news(
        self, *, symbols: tuple[str, ...], cutoff_utc: datetime
    ) -> dict[str, tuple[BoundNewsArticle, ...]]:
        grouped: dict[str, list[BoundNewsArticle]] = {symbol: [] for symbol in symbols}
        for batch in _batches(symbols, MAX_NEWS_SYMBOLS_PER_BATCH):
            token: str | None = None
            seen_tokens: set[str] = set()
            seen_article_ids: set[str] = set()
            complete = False
            for _ in range(MAX_NEWS_PAGES_PER_BATCH):
                try:
                    request = build_news_request(
                        symbols=batch,
                        start_utc=cutoff_utc - timedelta(days=NEWS_LOOKBACK_DAYS),
                        end_utc=cutoff_utc,
                        page_token=token,
                    )
                    response, received = self._fetch(request)
                    page = bind_news(
                        request=request,
                        response=response,
                        received_at_utc=received,
                        cutoff_utc=cutoff_utc,
                    )
                except (DynamicMarketDataAdapterError, TypeError, ValueError):
                    for symbol in batch:
                        self.works[symbol].reasons.add("NEWS_PROVIDER_READ_FAILED")
                    break
                self._remember_evidence(page.evidence)
                duplicate = False
                for article in page.records:
                    if article.article_id in seen_article_ids:
                        duplicate = True
                        break
                    seen_article_ids.add(article.article_id)
                    self.source_hashes.add(article.record_sha256)
                    for symbol in article.requested_symbols:
                        grouped[symbol].append(article)
                        self.works[symbol].source_record_sha256s.add(
                            article.record_sha256
                        )
                if duplicate:
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            "NEWS_DUPLICATE_ACROSS_PAGES"
                        )
                    break
                token = page.next_page_token
                if token is None:
                    complete = True
                    break
                if token in seen_tokens:
                    for symbol in batch:
                        self.works[symbol].reasons.add("NEWS_PAGINATION_LOOP")
                    break
                seen_tokens.add(token)
            if not complete:
                for symbol in batch:
                    self.works[symbol].reasons.add("NEWS_PAGINATION_INCOMPLETE")
        return {
            symbol: tuple(sorted(rows, key=lambda item: (item.created_at_utc, item.article_id)))
            for symbol, rows in grouped.items()
        }

    def _fetch_actions(
        self, *, symbols: tuple[str, ...], session_date: date, cutoff_utc: datetime
    ) -> dict[str, tuple[BoundCorporateAction, ...]]:
        grouped: dict[str, list[BoundCorporateAction]] = {
            symbol: [] for symbol in symbols
        }
        for batch in _batches(symbols, MAX_SYMBOLS_PER_BATCH):
            token: str | None = None
            seen_tokens: set[str] = set()
            seen_action_ids: set[str] = set()
            complete = False
            for _ in range(MAX_ACTION_PAGES_PER_BATCH):
                try:
                    request = build_corporate_actions_request(
                        symbols=batch,
                        start_date=session_date
                        - timedelta(days=CORPORATE_ACTION_LOOKBACK_DAYS),
                        end_date=session_date,
                        page_token=token,
                    )
                    response, received = self._fetch(request)
                    page = bind_corporate_actions(
                        request=request,
                        response=response,
                        received_at_utc=received,
                        cutoff_utc=cutoff_utc,
                    )
                except (DynamicMarketDataAdapterError, TypeError, ValueError):
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            "CORPORATE_ACTION_PROVIDER_READ_FAILED"
                        )
                    break
                self._remember_evidence(page.evidence)
                duplicate = False
                for action in page.records:
                    if action.action_id in seen_action_ids:
                        duplicate = True
                        break
                    seen_action_ids.add(action.action_id)
                    self.source_hashes.add(action.record_sha256)
                    self.source_hashes.add(action.source_record_sha256)
                    for symbol in action.requested_symbols:
                        grouped[symbol].append(action)
                        self.works[symbol].source_record_sha256s.add(
                            action.record_sha256
                        )
                if duplicate:
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            "CORPORATE_ACTION_DUPLICATE_ACROSS_PAGES"
                        )
                    break
                token = page.next_page_token
                if token is None:
                    complete = True
                    break
                if token in seen_tokens:
                    for symbol in batch:
                        self.works[symbol].reasons.add(
                            "CORPORATE_ACTION_PAGINATION_LOOP"
                        )
                    break
                seen_tokens.add(token)
            if not complete:
                for symbol in batch:
                    self.works[symbol].reasons.add(
                        "CORPORATE_ACTION_PAGINATION_INCOMPLETE"
                    )
        return {
            symbol: tuple(
                sorted(rows, key=lambda item: (item.process_date, item.action_id))
            )
            for symbol, rows in grouped.items()
        }

    def _security_evidence(
        self,
        *,
        asset: BoundActiveAsset,
        actions: tuple[BoundCorporateAction, ...],
        cutoff_utc: datetime,
        expected_prior_sessions: tuple[MarketSession, ...],
    ) -> _ResolvedSecurityContext:
        work = self.works[asset.symbol]
        if self.security_resolver is not None:
            try:
                resolved = self.security_resolver.resolve(
                    asset=asset,
                    corporate_actions=actions,
                    cutoff_utc=cutoff_utc,
                    expected_prior_sessions=expected_prior_sessions,
                )
                if not isinstance(resolved, SecurityEvidenceResolution):
                    raise TypeError("resolver returned an unlined security evidence type")
                if (
                    resolved.evidence_classification
                    != "CONTRACT_ONLY_SECURITY_EVIDENCE"
                ):
                    raise ValueError(
                        "injected security resolver cannot self-attest observed evidence"
                    )
                evidence = resolved.evidence
                if evidence.symbol != asset.symbol:
                    raise ValueError("resolver changed the asset symbol")
                if (
                    evidence.exchange != asset.exchange
                    or evidence.active != (asset.status == "active")
                    or evidence.tradable != asset.tradable
                    or evidence.fractionable != asset.fractionable
                    or evidence.otc != (asset.exchange == "OTC")
                ):
                    raise ValueError(
                        "resolver changed provider-bound asset identity or tradability"
                    )
                if resolved.available_at_utc > cutoff_utc:
                    raise ValueError("resolver evidence was unavailable at cutoff")
                historical = resolved.historical_eligibility
                expected_identity = tuple(
                    (item.session_date, item.checksum)
                    for item in expected_prior_sessions
                )
                supplied_identity = tuple(
                    (item.session_date, item.official_session_sha256)
                    for item in historical
                )
                if supplied_identity != expected_identity:
                    work.reasons.add(
                        "HISTORICAL_SECURITY_ELIGIBILITY_COVERAGE_INCOMPLETE"
                    )
                    raise ValueError(
                        "resolver historical eligibility coverage is incomplete"
                    )
                if any(
                    item.symbol != asset.symbol
                    or item.available_at_utc
                    > _historical_cutoff_utc(item.session_date)
                    for item in historical
                ):
                    work.reasons.add(
                        "HISTORICAL_SECURITY_ELIGIBILITY_NONCAUSAL"
                    )
                    raise ValueError(
                        "resolver historical eligibility is noncausal"
                    )
                if evidence.ipo_date is not None and any(
                    item.eligible
                    and (item.session_date - evidence.ipo_date).days < 60
                    for item in historical
                ):
                    work.reasons.add(
                        "HISTORICAL_SECURITY_ELIGIBILITY_CONTRADICTS_IPO_DATE"
                    )
                    raise ValueError(
                        "resolver historical eligibility contradicts IPO date"
                    )
                prior_eligible_sessions = tuple(
                    session
                    for session, item in zip(
                        expected_prior_sessions, historical, strict=True
                    )
                    if item.eligible
                )[-20:]
                if len(prior_eligible_sessions) != 20:
                    work.reasons.add(
                        "FEWER_THAN_20_PRIOR_ELIGIBLE_SESSIONS"
                    )
                    raise ValueError(
                        "resolver supplied fewer than 20 prior eligible sessions"
                    )
                self.source_hashes.update(resolved.source_record_sha256s)
                self._additional_availability_utc.extend(
                    (
                        resolved.available_at_utc,
                        *(item.available_at_utc for item in historical),
                    )
                )
                work.source_record_sha256s.update(
                    resolved.source_record_sha256s
                )
                work.feature_values["security_evidence_lineage"] = {
                    "source_provider": resolved.source_provider,
                    "source_revision": resolved.source_revision,
                    "evidence_classification": (
                        resolved.evidence_classification
                    ),
                    "available_at_utc": _utc_text(resolved.available_at_utc),
                    "source_record_sha256s": list(
                        resolved.source_record_sha256s
                    ),
                    "historical_eligibility": [
                        item.to_dict()
                        for item in historical
                    ],
                    "selected_prior_20_eligible_sessions": [
                        {
                            "session_date": item.session_date.isoformat(),
                            "official_session_sha256": item.checksum,
                        }
                        for item in prior_eligible_sessions
                    ],
                }
                return _ResolvedSecurityContext(
                    evidence=evidence,
                    prior_eligible_sessions=prior_eligible_sessions,
                    historical_eligibility=historical,
                )
            except (TypeError, ValueError):
                work.reasons.add("SECURITY_EVIDENCE_RESOLVER_REJECTED")
        work.reasons.update(
            {
                "SECURITY_TYPE_NOT_PROVIDED",
                "IPO_DATE_NOT_PROVIDED",
                "LEVERAGED_OR_INVERSE_STATUS_NOT_PROVIDED",
                "SECURITY_STATUS_NOT_PROVIDED",
                "CORPORATE_ACTION_CERTAINTY_NOT_PROVIDED",
                "SECTOR_CLUSTER_NOT_PROVIDED",
                "HISTORICAL_SECURITY_ELIGIBILITY_NOT_PROVIDED",
            }
        )
        if actions:
            work.reasons.add("CORPORATE_ACTION_PRESENT_REQUIRES_REVIEW")
        if any(item.action_type == "reverse_split" for item in actions):
            work.reasons.add("REVERSE_SPLIT_RECORD_REQUIRES_POINT_IN_TIME_REVIEW")
        return _ResolvedSecurityContext(
            evidence=AssetEligibilityEvidence(
                symbol=asset.symbol,
                observed_at_utc=asset.evidence.received_at_utc,
                available_at_utc=asset.evidence.available_at_utc,
                exchange=asset.exchange,
                security_type="UNKNOWN",
                active=asset.status == "active",
                tradable=asset.tradable,
                fractionable=asset.fractionable,
                otc=asset.exchange == "OTC",
                leveraged_or_inverse=False,
                ipo_date=None,
                metadata_complete=False,
                security_status="UNKNOWN",
                security_status_at_utc=None,
                corporate_action_status="UNKNOWN_PROVIDER_DELAY_POSSIBLE",
                last_reverse_split_at_utc=None,
                sector=None,
                concentration_cluster=None,
            ),
            prior_eligible_sessions=(),
            historical_eligibility=(),
        )

    def _catalysts(
        self,
        *,
        symbol: str,
        articles: tuple[BoundNewsArticle, ...],
        cutoff_utc: datetime,
    ) -> tuple[CatalystRecord, ...]:
        work = self.works[symbol]
        if self.catalyst_classifier is None:
            work.reasons.add("CATALYST_CLASSIFICATION_NOT_PROVIDED")
            return ()
        classified: list[CatalystRecord] = []
        rejected = False
        for article in articles:
            try:
                record = self.catalyst_classifier.classify(
                    article=article,
                    symbol=symbol,
                    cutoff_utc=cutoff_utc,
                )
                if record is None:
                    raise ValueError("classifier omitted an input article")
                if not isinstance(record, CatalystRecord) or record.symbol != symbol:
                    raise ValueError("classifier returned invalid catalyst evidence")
                if (
                    record.source_record_id != article.article_id
                    or record.headline_hash != article.headline_sha256
                    or record.content_hash != article.summary_sha256
                    or record.published_at_utc != article.created_at_utc
                    or record.updated_at_utc != article.updated_at_utc
                    or record.source_name != article.source
                    or record.source_tier is not SourceTier.PROFESSIONAL_NEWS
                    or record.first_available_at_utc
                    < article.evidence.available_at_utc
                    or record.first_available_at_utc > cutoff_utc
                    or record.updated_at_utc > cutoff_utc
                ):
                    raise ValueError("classifier catalyst drifted from source article")
                classified.append(record)
            except (TypeError, ValueError):
                work.reasons.add("CATALYST_CLASSIFIER_REJECTED")
                rejected = True
        work.feature_values["catalyst_content_hash_policy"] = (
            CATALYST_CONTENT_HASH_POLICY
        )
        if rejected:
            work.reasons.add("CATALYST_CLASSIFICATION_SET_INCOMPLETE")
            return ()
        if len({item.catalyst_id for item in classified}) != len(classified):
            work.reasons.update(
                {
                    "CATALYST_CLASSIFIER_REJECTED",
                    "CATALYST_CLASSIFICATION_SET_INCOMPLETE",
                }
            )
            return ()
        if not classified:
            work.reasons.add("CATALYST_CLASSIFICATION_NOT_PROVIDED")
        return tuple(sorted(classified, key=lambda item: item.catalyst_id))

    def _observation(
        self,
        *,
        session_date: date,
        cutoff_utc: datetime,
        prior_sessions: tuple[MarketSession, ...],
        asset: BoundActiveAsset,
        snapshot: BoundStockSnapshot | None,
        current_bars: tuple[BoundStockBar, ...],
        historical_premarket_bars: tuple[BoundStockBar, ...],
        regular_daily_bars: tuple[BoundStockBar, ...],
        actions: tuple[BoundCorporateAction, ...],
        articles: tuple[BoundNewsArticle, ...],
        feed: Feed,
    ) -> PremarketSymbolObservation | None:
        work = self.works[asset.symbol]
        if _has_incomplete_provider_evidence(work.reasons):
            work.reasons.add("PROVIDER_COMPOSITION_INCOMPLETE")
            return None
        if snapshot is None:
            work.reasons.add("DECISION_GRADE_SNAPSHOT_MISSING")
            return None
        quote = snapshot.latest_quote
        if quote is None:
            work.reasons.add("DECISION_GRADE_QUOTE_MISSING")
            return None
        if quote.bid_price <= 0 or quote.ask_price <= 0:
            work.reasons.add("DECISION_GRADE_QUOTE_NONPOSITIVE")
            return None
        if any(
            item.timeframe != "1Min"
            or item.adjustment != "raw"
            or item.feed is not feed
            for item in (*current_bars, *historical_premarket_bars)
        ):
            work.reasons.add("PREMARKET_BAR_IDENTITY_INVALID")
            return None
        if any(
            item.timeframe != "1Day"
            or item.adjustment != "split"
            or item.feed is not feed
            for item in regular_daily_bars
        ):
            work.reasons.add("REGULAR_DAILY_BAR_IDENTITY_INVALID")
            return None

        causal_current_bars = tuple(
            item
            for item in current_bars
            if _premarket_start_utc(session_date)
            <= item.event_at_utc
            < cutoff_utc
            and (
                item.closed_at_utc is None or item.closed_at_utc <= cutoff_utc
            )
        )
        current = _aggregate_bars(causal_current_bars)
        if current is None:
            work.reasons.add("CURRENT_PREMARKET_BARS_MISSING")
            return None
        current_closed_through = current.closed_through_utc
        if (
            current_closed_through is None
            or current_closed_through != cutoff_utc
        ):
            work.reasons.add("CURRENT_PREMARKET_BARS_NOT_THROUGH_EXACT_CUTOFF")
            return None
        if current.available_at_utc < current_closed_through:
            work.reasons.add("CURRENT_PREMARKET_BAR_AGGREGATE_NONCAUSAL")
            return None
        if current.dollar_volume is None or current.vwap is None:
            work.reasons.add("CURRENT_PREMARKET_VWAP_LINEAGE_MISSING")
            return None

        if len(prior_sessions) < 21:
            work.reasons.add("PRIOR_21_OFFICIAL_SESSIONS_UNAVAILABLE")
            return None
        regular_sessions = prior_sessions[-21:]
        security_context = self._security_evidence(
            asset=asset,
            actions=actions,
            cutoff_utc=cutoff_utc,
            expected_prior_sessions=prior_sessions,
        )
        security = security_context.evidence
        prior_eligible_sessions = security_context.prior_eligible_sessions
        if len(prior_eligible_sessions) != 20:
            return None
        rvol_window_start = prior_eligible_sessions[0].session_date
        split_actions = tuple(
            action
            for action in actions
            if action.action_type
            in {"forward_split", "reverse_split", "unit_split"}
            and any(
                rvol_window_start <= action_date <= session_date
                for action_date in (
                    action.process_date,
                    *(value for _, value in action.event_dates),
                )
            )
        )
        if split_actions:
            work.reasons.add("RAW_PREMARKET_RVOL_SPLIT_BASIS_INCOMPARABLE")
            work.feature_values["split_basis_action_record_sha256s"] = [
                item.record_sha256 for item in split_actions
            ]
            return None
        historical_volume: list[HistoricalPremarketVolumeEvidence] = []
        for session in prior_eligible_sessions:
            premarket_rows = tuple(
                item
                for item in historical_premarket_bars
                if item.event_at_utc.astimezone(NEW_YORK).date()
                == session.session_date
                and _premarket_start_utc(session.session_date)
                <= item.event_at_utc
                < _historical_cutoff_utc(session.session_date)
                and (
                    item.closed_at_utc is None
                    or item.closed_at_utc <= _historical_cutoff_utc(session.session_date)
                )
            )
            premarket = _aggregate_bars(premarket_rows)
            if premarket is None:
                work.reasons.add("PREMARKET_RVOL20_BAR_HISTORY_INCOMPLETE")
                return None
            historical_cutoff = _historical_cutoff_utc(session.session_date)
            if premarket.closed_through_utc != historical_cutoff:
                work.reasons.add(
                    "PREMARKET_RVOL20_BAR_NOT_THROUGH_EXACT_CUTOFF"
                )
                return None
            if premarket.available_at_utc < historical_cutoff:
                work.reasons.add("PREMARKET_RVOL20_BAR_AGGREGATE_NONCAUSAL")
                return None
            historical_volume.append(
                HistoricalPremarketVolumeEvidence(
                    symbol=asset.symbol,
                    session_date=session.session_date,
                    cutoff_utc=historical_cutoff,
                    available_at_utc=premarket.available_at_utc,
                    cumulative_share_volume=premarket.share_volume,
                    feed=feed.value.upper(),
                    official_session_sha256=session.checksum,
                    source_record_sha256s=premarket.record_sha256s,
                )
            )

        regular: list[tuple[MarketSession, _BarAggregate]] = []
        for session in regular_sessions:
            daily_rows = tuple(
                item
                for item in regular_daily_bars
                if item.event_at_utc.astimezone(NEW_YORK).date()
                == session.session_date
            )
            if len(daily_rows) != 1:
                work.reasons.add(
                    "REGULAR_DAILY_SESSION_IDENTITY_MISSING_OR_DUPLICATE"
                )
            regular_aggregate = (
                _aggregate_bars(daily_rows) if len(daily_rows) == 1 else None
            )
            if regular_aggregate is None or regular_aggregate.dollar_volume is None:
                work.reasons.add("REGULAR_DAILY_21_SESSION_HISTORY_INCOMPLETE")
                return None
            regular.append((session, regular_aggregate))

        regular_20 = regular[-20:]
        median_shares = _decimal_median(
            tuple(item.share_volume for _, item in regular_20)
        )
        median_dollars = _decimal_median(
            tuple(
                item.dollar_volume
                for _, item in regular_20
                if item.dollar_volume is not None
            )
        )
        atr_pct = _atr20_pct(regular)
        if atr_pct is None:
            work.reasons.add("ATR20_BAR_LINEAGE_INCOMPLETE")
            return None
        prior_close = regular[-1][1].close
        catalysts = self._catalysts(
            symbol=asset.symbol, articles=articles, cutoff_utc=cutoff_utc
        )
        midpoint = (quote.bid_price + quote.ask_price) / Decimal("2")
        observed_at = max(
            quote.event_at_utc,
            max(
                (
                    item.closed_at_utc or item.event_at_utc
                    for item in causal_current_bars
                ),
                default=quote.event_at_utc,
            ),
        )
        available_at = max(
            security.available_at_utc,
            snapshot.evidence.available_at_utc,
            current.available_at_utc,
            *(item.available_at_utc for _, item in regular),
            *(item.available_at_utc for item in historical_volume),
            *(item.evidence.available_at_utc for item in actions),
            *(item.evidence.available_at_utc for item in articles),
            *(item.first_available_at_utc for item in catalysts),
        )
        work.feature_values.update(
            {
                "current_premarket_bar_identity": "1Min/raw",
                "historical_premarket_bar_identity": "1Min/raw",
                "regular_history_bar_identity": "1Day/split",
                "prior_official_close": format(prior_close, "f"),
                "premarket_reference_price": format(midpoint, "f"),
                "premarket_share_volume": format(current.share_volume, "f"),
                "premarket_dollar_volume": format(current.dollar_volume, "f"),
                "premarket_vwap": format(current.vwap, "f"),
                "premarket_high": format(current.high, "f"),
                "premarket_low": format(current.low, "f"),
                "premarket_trade_count": current.trade_count,
                "premarket_volume_closed_through_utc": _utc_text(
                    current_closed_through
                ),
                "premarket_volume_available_at_utc": _utc_text(
                    current.available_at_utc
                ),
                "regular_session_median_share_volume_20": format(
                    median_shares, "f"
                ),
                "regular_session_median_dollar_volume_20": format(
                    median_dollars, "f"
                ),
                "atr_pct_20": format(atr_pct, "f"),
                "historical_same_cutoff_session_count": len(historical_volume),
                "current_premarket_source_record_sha256s": list(
                    current.record_sha256s
                ),
                "historical_premarket_session_lineage": [
                    {
                        "session_date": item.session_date.isoformat(),
                        "official_session_sha256": item.official_session_sha256,
                        "source_record_sha256s": list(
                            item.source_record_sha256s
                        ),
                        "timeframe": "1Min",
                        "adjustment": "raw",
                    }
                    for item in historical_volume
                ],
                "regular_daily_session_lineage": [
                    {
                        "session_date": session.session_date.isoformat(),
                        "official_session_sha256": session.checksum,
                        "source_record_sha256s": list(
                            aggregate.record_sha256s
                        ),
                        "timeframe": "1Day",
                        "adjustment": "split",
                    }
                    for session, aggregate in regular
                ],
            }
        )
        observation = PremarketSymbolObservation(
            symbol=asset.symbol,
            feed=feed.value.upper(),
            observed_at_utc=observed_at,
            available_at_utc=available_at,
            prior_official_close=prior_close,
            prior_close_split_consistent=(
                security.corporate_action_status == "CLEAR"
            ),
            premarket_reference_price=midpoint,
            premarket_reference_source="QUOTE_MIDPOINT",
            premarket_reference_event_at_utc=quote.event_at_utc,
            premarket_share_volume=current.share_volume,
            premarket_dollar_volume=current.dollar_volume,
            premarket_volume_through_utc=current_closed_through,
            premarket_volume_source_record_sha256s=current.record_sha256s,
            historical_same_cutoff_volume_evidence=tuple(historical_volume),
            historical_security_eligibility_evidence=(
                security_context.historical_eligibility
            ),
            regular_session_median_dollar_volume_20=median_dollars,
            regular_session_median_share_volume_20=median_shares,
            atr_pct_20=atr_pct,
            bid_price=quote.bid_price,
            ask_price=quote.ask_price,
            quote_event_at_utc=quote.event_at_utc,
            quote_available_at_utc=quote.evidence.available_at_utc,
            asset=security,
            catalysts=catalysts,
            premarket_trade_count=current.trade_count,
            premarket_vwap=current.vwap,
            premarket_high=current.high,
            premarket_low=current.low,
            displayed_bid_size=quote.bid_size,
            displayed_ask_size=quote.ask_size,
            candidate_seed_source="ACTIVE_US_EQUITY_ASSETS",
        )
        work.observation_created = True
        return observation

    def _audit(
        self,
        *,
        session_date: date,
        cutoff_utc: datetime,
        status: str,
        reason_codes: Sequence[str],
        calendar: BoundOfficialCalendar | None,
        runtime_result: RuntimeRunResult,
    ) -> dict[str, object]:
        symbol_rows = []
        for symbol, work in sorted(self.works.items()):
            symbol_rows.append(
                {
                    "symbol": symbol,
                    "candidate_seed_source": "ACTIVE_US_EQUITY_ASSETS",
                    "observation_created": work.observation_created,
                    "scanner_blocking_reason_codes": sorted(work.reasons),
                    "watchlist_rejection_reason_codes": list(
                        work.watchlist_rejection_reasons
                    ),
                    "feature_values": dict(sorted(work.feature_values.items())),
                    "source_record_sha256s": sorted(
                        work.source_record_sha256s
                    ),
                }
            )
        scanner_rejections = Counter(
            reason
            for work in self.works.values()
            for reason in work.reasons
        )
        watchlist_rejections = Counter(
            reason
            for work in self.works.values()
            for reason in work.watchlist_rejection_reasons
        )
        return {
            "schema_version": PROVIDER_SCAN_SCHEMA,
            "status": status,
            "reason_codes": list(dict.fromkeys(reason_codes)),
            "session_date": session_date.isoformat(),
            "watchlist_cutoff_utc": _utc_text(cutoff_utc),
            "authority": "SHADOW_ONLY",
            "edge_claim": "NO_EDGE_CLAIM",
            "provider": self.provenance.provider,
            "provider_reads": (
                "GET_ONLY_FIXED_ORIGINS"
                if self.provenance.fixed_origin_get
                else "INJECTED_CONTRACT_ONLY"
            ),
            "evidence_classification": (
                self.provenance.evidence_classification
            ),
            "capture_architecture": self.provenance.capture_architecture,
            "cutoff_capture_complete": self.provenance.cutoff_complete,
            "synthetic_data": self.provenance.synthetic_data,
            "fixture_data": self.provenance.fixture_data,
            "promotion_qualifying_evidence": (
                self.provenance.promotion_qualifying
            ),
            "zero_mutation_attestation_scope": (
                "SCANNER_OWNED_ONLY"
                if self.provenance.evidence_classification
                == "CONTRACT_ONLY_INJECTED"
                else "GET_ONLY_ADAPTER_NO_EXTERNAL_CALLBACKS"
            ),
            "external_callback_side_effects": (
                "NOT_ATTESTED_CONTRACT_ONLY"
                if self.provenance.evidence_classification
                == "CONTRACT_ONLY_INJECTED"
                else "NO_EXTERNAL_CALLBACKS"
            ),
            "candidate_universe_authority": "ACTIVE_US_EQUITY_ASSETS",
            "most_actives_usage": "NOT_USED",
            "market_movers_usage": "FORBIDDEN_NOT_USED",
            "batch_symbol_limit": MAX_SYMBOLS_PER_BATCH,
            "base_universe_count": len(self.works),
            "observation_count": sum(
                work.observation_created for work in self.works.values()
            ),
            "full_denominator": {
                "base_universe_count": len(self.works),
                "observation_count": sum(
                    work.observation_created for work in self.works.values()
                ),
                "symbols_with_scanner_rejections": sum(
                    bool(work.reasons) for work in self.works.values()
                ),
                "scanner_rejection_counts_by_reason": dict(
                    sorted(scanner_rejections.items())
                ),
                "watchlist_rejection_counts_by_reason": dict(
                    sorted(watchlist_rejections.items())
                ),
            },
            "symbol_audits": symbol_rows,
            "entitlement": self.entitlement_probe.to_sanitized_dict(),
            "official_calendar": (
                None
                if calendar is None
                else {
                    "calendar_name": calendar.calendar.calendar_name,
                    "calendar_version": calendar.calendar.calendar_version,
                    "calendar_source": calendar.calendar.source,
                    "calendar_sha256": calendar.calendar.checksum,
                    "provider_payload_sha256": calendar.evidence.payload_sha256,
                }
            ),
            "provider_read_evidence": [
                evidence.to_dict()
                for _, evidence in sorted(self.evidence.items())
            ],
            "source_record_sha256s": sorted(self.source_hashes),
            "runtime_receipt_status": runtime_result.receipt.get("status"),
            "watchlist_artifact_sha256": runtime_result.receipt.get(
                "watchlist_artifact_sha256"
            ),
            "watchlist_pairing": {
                "session_date": session_date.isoformat(),
                "runtime_receipt_status": runtime_result.receipt.get("status"),
                "watchlist_artifact_sha256": runtime_result.receipt.get(
                    "watchlist_artifact_sha256"
                ),
            },
            "credential_values_included": False,
            "raw_provider_payloads_included": False,
            "raw_news_content_included": False,
            "execution_authority": {
                "attestation_scope": (
                    "SCANNER_OWNED_ONLY"
                    if self.provenance.evidence_classification
                    == "CONTRACT_ONLY_INJECTED"
                    else "GET_ONLY_ADAPTER_NO_EXTERNAL_CALLBACKS"
                ),
                "individual_stock_paper_orders": "DISABLED",
                "dynamic_stock_sizing_authority": (
                    "NONE_SHADOW_COUNTERFACTUAL_ONLY"
                ),
                "signed_individual_stock_promotion_receipt": (
                    "REQUIRED_NOT_PRESENT"
                ),
                "automatic_promotion": False,
                "runtime_github_authority": "NONE",
                "live_money": "STRUCTURALLY_FORBIDDEN",
                "broker_clients_created": 0,
                "order_intents_created": 0,
                "client_order_ids_created": 0,
                "orders_submitted": 0,
                "orders_canceled": 0,
                "orders_replaced": 0,
                "position_mutations": 0,
            },
        }

    def _blocked(
        self,
        *,
        session_date: date,
        cutoff_utc: datetime,
        reason_code: str,
        calendar: BoundOfficialCalendar | None = None,
    ) -> ProviderScanRunResult:
        observed = self._clock_utc("provider scan observed_at_utc")
        receipt = build_blocked_runtime_receipt(
            observed_at_utc=observed,
            status="BLOCKED",
            reason_codes=(reason_code,),
            session_date=session_date,
        )
        runtime_result = RuntimeRunResult(
            receipt=receipt,
            published_receipt=publish_runtime_receipt(receipt, self.state_root),
        )
        audit = self._audit(
            session_date=session_date,
            cutoff_utc=cutoff_utc,
            status="BLOCKED",
            reason_codes=(reason_code,),
            calendar=calendar,
            runtime_result=runtime_result,
        )
        return ProviderScanRunResult(
            runtime_result=runtime_result,
            audit=audit,
            published_audit=publish_provider_scan_audit(audit, self.state_root),
        )

    def run(self, session_date: date) -> ProviderScanRunResult:
        if not isinstance(session_date, date) or isinstance(session_date, datetime):
            raise TypeError("session_date must be a date")
        cutoff = official_watchlist_cutoff_utc(session_date)
        if (
            require_feed(self.entitlement_probe.real_time_equity_feed)
            is not Feed.IEX
            or self.entitlement_probe.scanner_data_status != "IEX_ONLY"
        ):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="V10_ENTITLEMENT_POLICY_MISMATCH",
            )
        if (
            self.adapter_provenance.evidence_classification
            == "OBSERVED_PROVIDER_READ_ONLY"
            and not self.adapter_provenance.cutoff_complete
        ):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code=(
                    "CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"
                ),
            )
        try:
            calendar = self._fetch_calendar(
                session_date=session_date, cutoff_utc=cutoff
            )
        except (DynamicMarketDataAdapterError, DynamicProviderScanError, TypeError, ValueError):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="OFFICIAL_CALENDAR_PROVIDER_READ_FAILED",
            )
        try:
            calendar.calendar.require_session(session_date)
        except ValueError:
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="OFFICIAL_SESSION_UNAVAILABLE",
                calendar=calendar,
            )
        ordered_sessions = tuple(
            item.session
            for item in sorted(
                calendar.sessions, key=lambda item: item.session.session_date
            )
            if item.session.session_date < session_date
        )
        regular_sessions = ordered_sessions[-21:]
        if len(regular_sessions) != 21:
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="PRIOR_21_OFFICIAL_SESSIONS_UNAVAILABLE",
                calendar=calendar,
            )
        try:
            assets = self._fetch_assets(cutoff_utc=cutoff)
        except (DynamicMarketDataAdapterError, DynamicProviderScanError, TypeError, ValueError):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="ACTIVE_ASSET_PROVIDER_READ_FAILED",
                calendar=calendar,
            )
        if not assets:
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="ACTIVE_ASSET_UNIVERSE_EMPTY_OR_INCOMPLETE",
                calendar=calendar,
            )
        self.works = {item.symbol: _SymbolWork(item) for item in assets}
        plausible: list[str] = []
        for asset in assets:
            work = self.works[asset.symbol]
            work.source_record_sha256s.add(asset.record_sha256)
            basic_blocked = False
            if asset.exchange not in APPROVED_EXCHANGES:
                work.reasons.add("EXCHANGE_NOT_APPROVED")
                basic_blocked = True
            if not asset.tradable:
                work.reasons.add("ASSET_NOT_TRADABLE")
                basic_blocked = True
            if not asset.fractionable:
                work.reasons.add("ASSET_NOT_FRACTIONABLE")
                basic_blocked = True
            if not basic_blocked:
                plausible.append(asset.symbol)
        symbols = tuple(sorted(plausible))
        feed = require_feed(self.entitlement_probe.real_time_equity_feed)
        snapshots = self._fetch_snapshots(
            symbols=symbols, feed=feed, cutoff_utc=cutoff
        ) if symbols else {}
        if self._provider_composition_incomplete():
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="PROVIDER_COMPOSITION_INCOMPLETE",
                calendar=calendar,
            )
        market_symbols = tuple(sorted(snapshots))
        actions = self._fetch_actions(
            symbols=market_symbols, session_date=session_date, cutoff_utc=cutoff
        ) if market_symbols else {}
        news = self._fetch_news(
            symbols=market_symbols, cutoff_utc=cutoff
        ) if market_symbols else {}
        current_bars = self._fetch_bar_pages(
            symbols=market_symbols,
            feed=feed,
            start_utc=_premarket_start_utc(session_date),
            end_utc=cutoff - timedelta(microseconds=1),
            cutoff_utc=cutoff,
            reason_prefix="CURRENT_PREMARKET",
            timeframe="1Min",
            adjustment="raw",
        ) if market_symbols else ()
        historical_premarket_bars = (
            self._fetch_historical_premarket_bars(
                symbols=market_symbols,
                sessions=ordered_sessions,
                feed=feed,
                cutoff_utc=cutoff,
            )
            if market_symbols and ordered_sessions
            else ()
        )
        regular_daily_bars = (
            self._fetch_bar_pages(
                symbols=market_symbols,
                feed=feed,
                start_utc=datetime.combine(
                    regular_sessions[0].session_date, time.min, tzinfo=UTC
                ),
                end_utc=regular_sessions[-1].close_utc,
                cutoff_utc=cutoff,
                reason_prefix="REGULAR_DAILY",
                timeframe="1Day",
                adjustment="split",
            )
            if market_symbols and regular_sessions
            else ()
        )
        if self._provider_composition_incomplete():
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="PROVIDER_COMPOSITION_INCOMPLETE",
                calendar=calendar,
            )
        current_by_symbol = {
            symbol: tuple(item for item in current_bars if item.symbol == symbol)
            for symbol in market_symbols
        }
        historical_premarket_by_symbol = {
            symbol: tuple(
                item
                for item in historical_premarket_bars
                if item.symbol == symbol
            )
            for symbol in market_symbols
        }
        regular_daily_by_symbol = {
            symbol: tuple(
                item for item in regular_daily_bars if item.symbol == symbol
            )
            for symbol in market_symbols
        }
        observations: list[PremarketSymbolObservation] = []
        for symbol in market_symbols:
            observation = self._observation(
                session_date=session_date,
                cutoff_utc=cutoff,
                prior_sessions=ordered_sessions,
                asset=self.works[symbol].asset,
                snapshot=snapshots.get(symbol),
                current_bars=current_by_symbol[symbol],
                historical_premarket_bars=(
                    historical_premarket_by_symbol[symbol]
                ),
                regular_daily_bars=regular_daily_by_symbol[symbol],
                actions=actions.get(symbol, ()),
                articles=news.get(symbol, ()),
                feed=feed,
            )
            if observation is not None:
                observations.append(observation)

        source_revision = (
            "dynamic_provider_scan_v1_contract_only"
            if self.provenance.evidence_classification
            == "CONTRACT_ONLY_INJECTED"
            else "dynamic_provider_scan_v1_observed_cutoff_complete"
        )
        input_material = {
            "schema_version": PROVIDER_SCAN_INPUT_SCHEMA,
            "session_date": session_date.isoformat(),
            "cutoff_utc": _utc_text(cutoff),
            "calendar_sha256": calendar.calendar.checksum,
            "entitlement": _entitlement(self.entitlement_probe).to_dict(),
            "provider_capture_provenance": self.provenance.to_dict(),
            "source_revision": source_revision,
            "observations": observations,
            "source_record_sha256s": sorted(self.source_hashes),
        }
        input_sha256 = hashlib.sha256(
            canonical_json(input_material).encode("utf-8")
        ).hexdigest()
        captured = self._clock_utc("provider scan captured_at_utc")
        if self._clock_regressed:
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="PROVIDER_SCAN_CLOCK_REGRESSION",
                calendar=calendar,
            )
        if captured < self._latest_included_availability(
            cutoff_utc=cutoff,
            observations=observations,
        ):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="COMPOSED_INPUT_CAPTURE_PRECEDES_EVIDENCE",
                calendar=calendar,
            )
        validated = ValidatedWatchlistInput(
            input_id=f"alpaca_provider_scan_{session_date.strftime('%Y%m%d')}_{input_sha256[:12]}",
            input_sha256=input_sha256,
            captured_at_utc=captured,
            window=official_premarket_window(
                session_date=session_date,
                official_calendar=calendar.calendar,
            ),
            official_calendar=calendar.calendar,
            entitlement=_entitlement(self.entitlement_probe),
            observations=tuple(observations),
            source_revision=source_revision,
            source_record_sha256s=tuple(sorted(self.source_hashes)),
        )
        try:
            runtime_result = freeze_validated_watchlist_input(
                validated,
                state_root=self.state_root,
                observed_at_utc=captured,
            )
        except (DynamicWatchlistError, TypeError, ValueError):
            return self._blocked(
                session_date=session_date,
                cutoff_utc=cutoff,
                reason_code="COMPOSED_INPUT_FREEZE_REJECTED",
                calendar=calendar,
            )
        if runtime_result.snapshot is not None:
            for candidate in runtime_result.snapshot.candidates:
                self.works[candidate.symbol].watchlist_rejection_reasons = (
                    candidate.rejection_reasons
                )
        reasons = (
            "PROVIDER_SCAN_FROZEN_SHADOW_ONLY"
            if runtime_result.receipt.get("status") == "FROZEN"
            else "PROVIDER_SCAN_NO_ELIGIBLE_CAUSAL_CANDIDATES"
        ,)
        audit = self._audit(
            session_date=session_date,
            cutoff_utc=cutoff,
            status="COMPLETED",
            reason_codes=reasons,
            calendar=calendar,
            runtime_result=runtime_result,
        )
        return ProviderScanRunResult(
            runtime_result=runtime_result,
            audit=audit,
            published_audit=publish_provider_scan_audit(audit, self.state_root),
        )


def run_provider_scan(
    *,
    adapter: DynamicReadAdapter,
    entitlement_probe: SanitizedEntitlementProbe,
    session_date: date,
    state_root: Path,
    clock: Callable[[], datetime] | None = None,
    security_resolver: SecurityEvidenceResolver | None = None,
    catalyst_classifier: CatalystClassifier | None = None,
) -> ProviderScanRunResult:
    """Fetch, bind, derive, freeze, and audit one read-only provider scan."""

    selected_clock = clock or (lambda: datetime.now(UTC))
    return _ProviderScanner(
        adapter=adapter,
        entitlement_probe=entitlement_probe,
        state_root=state_root,
        clock=selected_clock,
        security_resolver=security_resolver,
        catalyst_classifier=catalyst_classifier,
    ).run(session_date)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="run the GET-only Alpaca V10 dynamic provider scan"
    )
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    api_key = os.environ.get("ALPACA_API_KEY", "")
    secret_key = os.environ.get("ALPACA_SECRET_KEY", "")
    if not api_key or not secret_key:
        print(
            canonical_json(
                {
                    "status": "BLOCKED",
                    "reason_code": "ALPACA_ENVIRONMENT_CREDENTIALS_MISSING",
                    "credentials_in_output": False,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                }
            ),
            flush=True,
        )
        return 3
    try:
        probe = _load_v10_entitlement_probe()
    except DynamicProviderScanError:
        print(
            canonical_json(
                {
                    "status": "BLOCKED",
                    "reason_code": "V10_ENTITLEMENT_PREFLIGHT_INVALID_OR_MISSING",
                    "scanner_data_status": "IEX_ONLY",
                    "credentials_in_output": False,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                }
            ),
            flush=True,
        )
        return 3
    result = run_provider_scan(
        adapter=AlpacaDynamicMarketDataRest(
            api_key=api_key,
            secret_key=secret_key,
        ),
        entitlement_probe=probe,
        session_date=arguments.session_date,
        state_root=arguments.state_root,
    )
    output = {
        "status": result.runtime_result.receipt.get("status"),
        "reason_codes": result.runtime_result.receipt.get("reason_codes"),
        "required_capture_architecture": (
            "PRESTAGED_PREFETCH_PLUS_CUTOFF_COMPLETE_CAPTURE_OR_STREAM"
        ),
        "provider_scan_audit_sha256": result.published_audit.artifact_sha256,
        "runtime_receipt_sha256": (
            result.runtime_result.published_receipt.artifact_sha256
        ),
        "watchlist_artifact_sha256": result.runtime_result.receipt.get(
            "watchlist_artifact_sha256"
        ),
        "authority": "SHADOW_ONLY",
        "scanner_data_status": probe.scanner_data_status,
        "entitlement_preflight_sha256": V10_ENTITLEMENT_PREFLIGHT_SHA256,
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "credentials_in_output": False,
    }
    print(canonical_json(output), flush=True)
    return 3


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "CatalystClassifier",
    "DynamicProviderScanError",
    "DynamicReadAdapter",
    "HistoricalSecurityEligibilityEvidence",
    "LoadedProviderScanAudit",
    "PROVIDER_SCAN_SCHEMA",
    "ProviderCaptureProvenance",
    "ProviderScanRunResult",
    "PublishedProviderScanAudit",
    "SecurityEvidenceResolution",
    "SecurityEvidenceResolver",
    "main",
    "load_latest_provider_scan_audit",
    "publish_provider_scan_audit",
    "run_provider_scan",
]
