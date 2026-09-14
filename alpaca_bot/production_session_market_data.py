"""Production-safe hybrid session market data with REST decision fallback.

This module is a read-only coordination boundary.  It owns no broker client,
order intent, or execution method.  Official calendars and decision quotes
always use the validated fixed-origin REST source.  A BAR-only IEX stream is a
supplemental cache after the exact startup risk anchor is known; missing,
stale, unready, or terminal stream evidence transparently retains REST bar
authority and is recorded in an atomic integrity-hashed health pointer.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol, cast

from .data import (
    Feed,
    MarketBar,
    MarketQuote,
    canonical_json,
    canonical_sha256,
    require_utc,
)
from .market_calendar import MarketSession, OfficialSessionCalendar
from .market_data_adapter import AlpacaEventContext, EventBatch
from .live_bar_gap_normalization import (
    LiveBarGapError,
    bar_is_imputed,
    normalize_live_closed_bars,
)
from .percent_equity_risk import (
    PercentEquityRiskPolicy,
    RiskBudgetSnapshot,
)
from .session_market_stream import (
    BarEvidenceDeltaPlanV3,
    BarEvidenceHead,
    BarEvidenceHeadV3,
    BarEvidenceSource,
    PersistentIexEventBuffer,
    SessionBarRevision,
    SessionMarketLineage,
    SessionMarketStreamError,
    StreamFirstSessionDataSource,
)
from .session_stream_supervisor import (
    BarCallback,
    BlockingSessionStream,
    SessionStreamHealthEvidence,
    SessionStreamStatus,
    SessionStreamSupervisor,
    StreamOwnershipLease,
    StreamSymbolFreshnessEvidence,
)


UTC = timezone.utc
HYBRID_MODE = "HYBRID_BAR_STREAM_REST_REPAIR"
REST_AUTHORITY = "FIXED_ORIGIN_IEX_REST"
STREAM_ASSISTED_AUTHORITY = "STREAM_CACHE_WITH_BOUNDED_IEX_REST_REPAIR"
QUOTE_AUTHORITY = REST_AUTHORITY
HEALTH_SCHEMA_VERSION = "production-session-market-health-v1"
FROZEN_STREAM_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ERROR_CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")

StreamLeaseFactory = Callable[[str], StreamOwnershipLease]


class ProductionSessionMarketDataError(RuntimeError):
    """Hybrid session data could not preserve its immutable binding."""

    def __init__(
        self,
        message: str,
        *,
        reason_code: str | None = None,
        error_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self._market_codes = (reason_code, error_code)

    def to_market_evidence(self) -> dict[str, object]:
        reason, error = self._market_codes
        if (
            not reason
            or not error
            or not _ERROR_CODE.fullmatch(reason)
            or not _ERROR_CODE.fullmatch(error)
        ):
            return {}
        return {
            "reason_code": reason,
            "error_code": error,
            "exception_message_recorded": False,
            "raw_provider_payload_recorded": False,
        }


class _RestSessionSource(Protocol):
    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime,
    ) -> OfficialSessionCalendar: ...

    def closed_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]: ...

    def latest_quote(
        self, symbol: str, *, deadline_at_utc: datetime
    ) -> MarketQuote: ...


class _RiskSource(Protocol):
    def capture_and_persist_startup(
        self,
        session: MarketSession,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot: ...

    def capture_decision_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        decision_at_utc: datetime,
    ) -> RiskBudgetSnapshot: ...

    def capture_management_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        observed_not_before_utc: datetime,
    ) -> RiskBudgetSnapshot: ...

    def capture_flat_drawdown_recovery_observation(
        self,
    ) -> Mapping[str, object]: ...


class _MarketDataRest(Protocol):
    def historical_bar_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int,
        max_pages: int,
        max_events: int,
        deadline_at_utc: datetime,
    ) -> EventBatch: ...

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int,
        max_pages: int,
        max_events: int,
        deadline_at_utc: datetime,
    ) -> EventBatch: ...

    def latest_quote(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        deadline_at_utc: datetime,
    ) -> MarketQuote: ...


BarOnlyStreamFactory = Callable[[BarCallback], BlockingSessionStream]


def _sha256(value: str, name: str) -> str:
    normalized = str(value).strip().lower()
    if not _SHA256.fullmatch(normalized):
        raise ValueError(f"{name} must be lowercase SHA-256")
    return normalized


def _identifier(value: str, name: str) -> str:
    normalized = str(value).strip()
    if not _IDENTIFIER.fullmatch(normalized):
        raise ValueError(f"{name} is invalid")
    return normalized


def _error_code(stage: str, exc: BaseException) -> str:
    value = re.sub(
        r"[^A-Z0-9_]",
        "_",
        f"{stage}_{type(exc).__name__}".upper(),
    )[:128]
    return value if _ERROR_CODE.fullmatch(value) else "HYBRID_MARKET_DATA_FAILURE"


def _json_utc(value: object, name: str) -> datetime:
    if isinstance(value, Mapping) and set(value) == {"$datetime_utc"}:
        value = value["$datetime_utc"]
    if not isinstance(value, str):
        raise ProductionSessionMarketDataError(f"{name} is invalid")
    try:
        parsed = datetime.fromisoformat(
            value[:-1] + "+00:00" if value.endswith("Z") else value
        )
        return require_utc(parsed, name)
    except ValueError as exc:
        raise ProductionSessionMarketDataError(f"{name} is invalid") from exc


def _json_date(value: object, name: str) -> date:
    if isinstance(value, Mapping) and set(value) == {"$date"}:
        value = value["$date"]
    if not isinstance(value, str):
        raise ProductionSessionMarketDataError(f"{name} is invalid")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ProductionSessionMarketDataError(f"{name} is invalid") from exc


@dataclass(frozen=True, slots=True)
class HybridSessionBinding:
    session: MarketSession
    startup_snapshot_sha256: str
    lineage: SessionMarketLineage

    def __post_init__(self) -> None:
        if not isinstance(self.session, MarketSession):
            raise TypeError("binding session must be MarketSession")
        object.__setattr__(
            self,
            "startup_snapshot_sha256",
            _sha256(self.startup_snapshot_sha256, "startup_snapshot_sha256"),
        )
        if not isinstance(self.lineage, SessionMarketLineage):
            raise TypeError("binding lineage must be SessionMarketLineage")
        if (
            self.lineage.session_date != self.session.session_date
            or self.lineage.session_checksum != self.session.checksum
        ):
            raise ValueError("binding session differs from market-data lineage")

    @property
    def checksum(self) -> str:
        return canonical_sha256(
            {
                "session_checksum": self.session.checksum,
                "startup_snapshot_sha256": self.startup_snapshot_sha256,
                "lineage": self.lineage,
            }
        )


@dataclass(frozen=True, slots=True)
class HybridMarketDataHealthEvidence:
    observed_at_utc: datetime
    mode: str
    decision_authority: str
    quote_authority: str
    startup_bound: bool
    session_date: date | None
    binding_sha256: str | None
    specification_sha256: str
    manifest_byte_sha256: str
    risk_policy_sha256: str | None
    strategy_id: str
    model_id: str
    stream_status: str
    stream_ready: bool
    connection_evidence_level: str
    per_symbol_freshness: tuple[StreamSymbolFreshnessEvidence, ...]
    open_bar_gap_ids: tuple[str, ...]
    degraded: bool
    degraded_reason: str | None
    last_error_code: str | None
    supervisor_health_sha256: str | None
    schema_version: str = HEALTH_SCHEMA_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "hybrid health observed_at_utc"),
        )
        if self.mode != HYBRID_MODE:
            raise ValueError("hybrid health mode is invalid")
        if self.decision_authority not in {
            REST_AUTHORITY,
            STREAM_ASSISTED_AUTHORITY,
        }:
            raise ValueError("hybrid decision authority is invalid")
        if self.quote_authority != QUOTE_AUTHORITY:
            raise ValueError("decision quotes must retain fixed-origin REST authority")
        if self.connection_evidence_level != "SDK_ATTEMPT_ONLY":
            raise ValueError("SDK connection evidence must remain attempt-level")
        for name in ("startup_bound", "stream_ready", "degraded"):
            if not isinstance(getattr(self, name), bool):
                raise TypeError(f"{name} must be a boolean")
        if self.session_date is not None and (
            not isinstance(self.session_date, date)
            or isinstance(self.session_date, datetime)
        ):
            raise TypeError("hybrid health session_date must be a date")
        for name in (
            "binding_sha256",
            "specification_sha256",
            "manifest_byte_sha256",
            "risk_policy_sha256",
            "supervisor_health_sha256",
        ):
            value = getattr(self, name)
            if value is not None and not _SHA256.fullmatch(value):
                raise ValueError(f"{name} must be lowercase SHA-256")
        if self.startup_bound != (self.binding_sha256 is not None):
            raise ValueError("startup binding flag and hash disagree")
        if self.startup_bound != (self.risk_policy_sha256 is not None):
            raise ValueError("startup binding and risk-policy hash disagree")
        _identifier(self.strategy_id, "strategy_id")
        _identifier(self.model_id, "model_id")
        freshness = tuple(self.per_symbol_freshness)
        if len({item.symbol for item in freshness}) != len(freshness):
            raise ValueError("hybrid symbol freshness contains duplicates")
        object.__setattr__(self, "per_symbol_freshness", freshness)
        gap_ids = tuple(self.open_bar_gap_ids)
        if len(set(gap_ids)) != len(gap_ids):
            raise ValueError("hybrid open bar gaps contain duplicates")
        for gap_id in gap_ids:
            _identifier(gap_id, "gap_id")
        object.__setattr__(self, "open_bar_gap_ids", gap_ids)
        for name in ("degraded_reason", "last_error_code"):
            value = getattr(self, name)
            if value is not None and not _ERROR_CODE.fullmatch(value):
                raise ValueError(f"{name} is invalid")
        if self.stream_ready and self.decision_authority != STREAM_ASSISTED_AUTHORITY:
            raise ValueError("ready stream must publish stream-assisted authority")
        if self.degraded == self.stream_ready:
            raise ValueError("hybrid degraded flag must be the inverse of readiness")
        if self.schema_version != HEALTH_SCHEMA_VERSION:
            raise ValueError("hybrid health schema version is invalid")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


def load_verified_hybrid_health(path: Path) -> HybridMarketDataHealthEvidence:
    """Load the atomic latest pointer and verify its embedded integrity hash."""

    selected = Path(path)
    try:
        if selected.stat().st_size > 1024 * 1024:
            raise ProductionSessionMarketDataError(
                "hybrid health artifact exceeds its size bound"
            )
        envelope = json.loads(selected.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ProductionSessionMarketDataError(
            "hybrid health artifact is unreadable"
        ) from exc
    if not isinstance(envelope, dict) or set(envelope) != {
        "health",
        "health_sha256",
    }:
        raise ProductionSessionMarketDataError(
            "hybrid health artifact envelope is invalid"
        )
    raw = envelope["health"]
    digest = envelope["health_sha256"]
    expected_fields = {
        "observed_at_utc",
        "mode",
        "decision_authority",
        "quote_authority",
        "startup_bound",
        "session_date",
        "binding_sha256",
        "specification_sha256",
        "manifest_byte_sha256",
        "risk_policy_sha256",
        "strategy_id",
        "model_id",
        "stream_status",
        "stream_ready",
        "connection_evidence_level",
        "per_symbol_freshness",
        "open_bar_gap_ids",
        "degraded",
        "degraded_reason",
        "last_error_code",
        "supervisor_health_sha256",
        "schema_version",
    }
    if (
        not isinstance(raw, dict)
        or set(raw) != expected_fields
        or not isinstance(digest, str)
        or not _SHA256.fullmatch(digest)
    ):
        raise ProductionSessionMarketDataError(
            "hybrid health artifact payload is invalid"
        )
    raw_freshness = raw["per_symbol_freshness"]
    if not isinstance(raw_freshness, list):
        raise ProductionSessionMarketDataError(
            "hybrid health symbol freshness is invalid"
        )
    freshness: list[StreamSymbolFreshnessEvidence] = []
    try:
        for item in raw_freshness:
            if not isinstance(item, dict) or set(item) != {
                "symbol",
                "bar_last_received_at_utc",
                "quote_last_received_at_utc",
                "bar_fresh",
                "quote_fresh",
            }:
                raise ProductionSessionMarketDataError(
                    "hybrid health symbol freshness is invalid"
                )
            bar_at = item["bar_last_received_at_utc"]
            quote_at = item["quote_last_received_at_utc"]
            freshness.append(
                StreamSymbolFreshnessEvidence(
                    symbol=item["symbol"],
                    bar_last_received_at_utc=(
                        None
                        if bar_at is None
                        else _json_utc(bar_at, "bar freshness timestamp")
                    ),
                    quote_last_received_at_utc=(
                        None
                        if quote_at is None
                        else _json_utc(quote_at, "quote freshness timestamp")
                    ),
                    bar_fresh=item["bar_fresh"],
                    quote_fresh=item["quote_fresh"],
                )
            )
        session_date_raw = raw["session_date"]
        evidence = HybridMarketDataHealthEvidence(
            observed_at_utc=_json_utc(raw["observed_at_utc"], "health timestamp"),
            mode=raw["mode"],
            decision_authority=raw["decision_authority"],
            quote_authority=raw["quote_authority"],
            startup_bound=raw["startup_bound"],
            session_date=(
                None
                if session_date_raw is None
                else _json_date(session_date_raw, "health session date")
            ),
            binding_sha256=raw["binding_sha256"],
            specification_sha256=raw["specification_sha256"],
            manifest_byte_sha256=raw["manifest_byte_sha256"],
            risk_policy_sha256=raw["risk_policy_sha256"],
            strategy_id=raw["strategy_id"],
            model_id=raw["model_id"],
            stream_status=raw["stream_status"],
            stream_ready=raw["stream_ready"],
            connection_evidence_level=raw["connection_evidence_level"],
            per_symbol_freshness=tuple(freshness),
            open_bar_gap_ids=tuple(raw["open_bar_gap_ids"]),
            degraded=raw["degraded"],
            degraded_reason=raw["degraded_reason"],
            last_error_code=raw["last_error_code"],
            supervisor_health_sha256=raw["supervisor_health_sha256"],
            schema_version=raw["schema_version"],
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ProductionSessionMarketDataError(
            "hybrid health artifact payload is invalid"
        ) from exc
    if evidence.checksum != digest:
        raise ProductionSessionMarketDataError(
            "hybrid health artifact integrity hash differs"
        )
    return evidence


@dataclass(slots=True)
class _OwnedGeneration:
    run_id: str
    binding: HybridSessionBinding
    buffer: PersistentIexEventBuffer
    source: StreamFirstSessionDataSource
    supervisor: SessionStreamSupervisor
    buffer_closed: bool = False

    def close(self) -> None:
        """Never close the SQLite buffer underneath a live stream callback."""

        if self.buffer_closed:
            return
        self.supervisor.stop()
        self.buffer.close()
        self.buffer_closed = True


class ProductionSessionMarketDataCoordinator:
    """Hybrid implementation of both session-data and risk-source protocols."""

    def __init__(
        self,
        *,
        rest_source: _RestSessionSource,
        risk_source: _RiskSource,
        market_data_rest: _MarketDataRest,
        bar_stream_factory: BarOnlyStreamFactory,
        state_root: Path,
        specification_sha256: str,
        manifest_byte_sha256: str,
        strategy_id: str,
        model_id: str,
        symbols: Sequence[str] = FROZEN_STREAM_UNIVERSE,
        clock: Callable[[], datetime] | None = None,
        max_quote_age: timedelta = timedelta(seconds=5),
        bar_arrival_grace: timedelta = timedelta(seconds=2),
        stream_bar_freshness: timedelta = timedelta(seconds=90),
        rest_deadline_budget: timedelta = timedelta(seconds=20),
        stop_timeout: timedelta = timedelta(seconds=10),
        stream_lease_factory: StreamLeaseFactory | None = None,
    ) -> None:
        if not callable(bar_stream_factory):
            raise TypeError("bar_stream_factory must be callable")
        selected = tuple(dict.fromkeys(str(item).strip().upper() for item in symbols))
        if len(selected) != len(FROZEN_STREAM_UNIVERSE) or set(selected) != set(
            FROZEN_STREAM_UNIVERSE
        ):
            raise ValueError("production stream symbols must equal the frozen universe")
        if not timedelta(0) < max_quote_age <= timedelta(seconds=30):
            raise ValueError("max_quote_age must be in (0, 30 seconds]")
        if not timedelta(0) <= bar_arrival_grace <= timedelta(seconds=10):
            raise ValueError("bar_arrival_grace must be in [0, 10 seconds]")
        if not timedelta(0) < stream_bar_freshness <= timedelta(minutes=5):
            raise ValueError("stream_bar_freshness must be in (0, 5 minutes]")
        if not timedelta(0) < rest_deadline_budget <= timedelta(seconds=30):
            raise ValueError("rest_deadline_budget must be in (0, 30 seconds]")
        if not timedelta(0) < stop_timeout <= timedelta(minutes=1):
            raise ValueError("stop_timeout must be in (0, 1 minute]")
        root = Path(state_root).resolve()
        if root.exists() and not root.is_dir():
            raise ValueError("market-data state root must be a directory")

        self._rest_source = rest_source
        self._risk_source = risk_source
        self._market_data_rest = market_data_rest
        self._bar_stream_factory = bar_stream_factory
        self._runtime_root = root
        self._state_root = root / "session_market_data"
        self._buffer_root = self._state_root / "buffers"
        self.health_artifact_path = self._state_root / "latest_health.json"
        self._specification_sha256 = _sha256(
            specification_sha256, "specification_sha256"
        )
        self._manifest_byte_sha256 = _sha256(
            manifest_byte_sha256, "manifest_byte_sha256"
        )
        self._strategy_id = _identifier(strategy_id, "strategy_id")
        self._model_id = _identifier(model_id, "model_id")
        self._symbols = FROZEN_STREAM_UNIVERSE
        self._clock = clock or (lambda: datetime.now(UTC))
        self.max_quote_age = max_quote_age
        self.bar_arrival_grace = bar_arrival_grace
        self.stream_bar_freshness = stream_bar_freshness
        self.rest_deadline_budget = rest_deadline_budget
        self.stop_timeout = stop_timeout
        self._stream_lease_factory = stream_lease_factory

        self._lock = threading.RLock()
        self._binding: HybridSessionBinding | None = None
        self._generation: _OwnedGeneration | None = None
        self._generation_starting = False
        self._gap_exclusions: dict[tuple[date, str], LiveBarGapError] = {}
        self._closed = False
        self._decision_authority = REST_AUTHORITY
        self._degraded_reason: str | None = "STARTUP_ANCHOR_UNAVAILABLE"
        self._last_error_code: str | None = None
        self._quarantine_evidence: tuple[str, str] | None = None
        self.persist_health()

    def _now(self) -> datetime:
        return require_utc(self._clock(), "hybrid market-data clock")

    def _set_degraded(
        self,
        reason: str,
        *,
        error_code: str | None = None,
    ) -> None:
        reason = reason.strip().upper()
        if not _ERROR_CODE.fullmatch(reason):
            reason = "HYBRID_MARKET_DATA_DEGRADED"
        if error_code is not None and not _ERROR_CODE.fullmatch(error_code):
            error_code = "HYBRID_MARKET_DATA_FAILURE"
        with self._lock:
            self._decision_authority = REST_AUTHORITY
            if reason == "COORDINATOR_CLOSED" and self._last_error_code is not None:
                return
            self._degraded_reason = reason
            self._last_error_code = error_code

    def _set_stream_assisted(self) -> None:
        with self._lock:
            self._decision_authority = STREAM_ASSISTED_AUTHORITY
            self._degraded_reason = None
            self._last_error_code = None

    def _empty_freshness(self) -> tuple[StreamSymbolFreshnessEvidence, ...]:
        return tuple(
            StreamSymbolFreshnessEvidence(
                symbol=symbol,
                bar_last_received_at_utc=None,
                quote_last_received_at_utc=None,
                bar_fresh=False,
                quote_fresh=False,
            )
            for symbol in self._symbols
        )

    def health(self) -> HybridMarketDataHealthEvidence:
        with self._lock:
            binding = self._binding
            generation = self._generation
            authority = self._decision_authority
            reason = self._degraded_reason
            last_error = self._last_error_code
            quarantine = self._quarantine_evidence

        supervisor_health: SessionStreamHealthEvidence | None = None
        open_bar_gap_ids: tuple[str, ...] = ()
        freshness = self._empty_freshness()
        stream_status = "NOT_STARTED"
        if generation is not None:
            try:
                supervisor_health = generation.supervisor.health()
                stream_status = supervisor_health.status.value
                freshness = supervisor_health.symbol_freshness
                open_bar_gap_ids = tuple(
                    gap.gap_id
                    for gap in generation.source.evidence().open_gaps
                    if gap.event_type == "bar"
                )
            except Exception as exc:
                last_error = _error_code("HEALTH", exc)
                authority = REST_AUTHORITY
                reason = "STREAM_HEALTH_UNAVAILABLE"

        stream_ready = bool(
            supervisor_health
            and supervisor_health.ready
            and authority == STREAM_ASSISTED_AUTHORITY
        )
        if quarantine is not None:
            stream_ready = False
        if not stream_ready:
            authority = REST_AUTHORITY
            if quarantine is not None:
                reason, last_error = quarantine
            elif reason is None:
                reason = "STREAM_NOT_READY"
        else:
            authority = STREAM_ASSISTED_AUTHORITY
            reason = None
            last_error = None
        return HybridMarketDataHealthEvidence(
            observed_at_utc=self._now(),
            mode=HYBRID_MODE,
            decision_authority=authority,
            quote_authority=QUOTE_AUTHORITY,
            startup_bound=binding is not None,
            session_date=None if binding is None else binding.session.session_date,
            binding_sha256=None if binding is None else binding.checksum,
            specification_sha256=self._specification_sha256,
            manifest_byte_sha256=self._manifest_byte_sha256,
            risk_policy_sha256=(
                None if binding is None else binding.lineage.risk_policy_sha256
            ),
            strategy_id=self._strategy_id,
            model_id=self._model_id,
            stream_status=stream_status,
            stream_ready=stream_ready,
            connection_evidence_level="SDK_ATTEMPT_ONLY",
            per_symbol_freshness=freshness,
            open_bar_gap_ids=open_bar_gap_ids,
            degraded=not stream_ready,
            degraded_reason=reason,
            last_error_code=(
                None
                if stream_ready
                else last_error
                if last_error is not None
                else None
                if supervisor_health is None
                else supervisor_health.last_error_code
            ),
            supervisor_health_sha256=(
                None if supervisor_health is None else supervisor_health.checksum
            ),
        )

    def _write_health(self, evidence: HybridMarketDataHealthEvidence) -> None:
        path = self.health_artifact_path
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = canonical_json(
            {
                "health": evidence,
                "health_sha256": evidence.checksum,
            }
        )
        temporary_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                prefix=f".{path.name}.",
                suffix=".tmp",
                dir=path.parent,
                delete=False,
            ) as handle:
                handle.write(payload)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
                temporary_path = Path(handle.name)
            os.replace(temporary_path, path)
            temporary_path = None
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)

    def persist_health(self) -> HybridMarketDataHealthEvidence:
        evidence = self.health()
        try:
            self._write_health(evidence)
        except Exception as exc:
            with self._lock:
                self._last_error_code = _error_code("HEALTH_ARTIFACT_WRITE", exc)
        return evidence

    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime,
    ) -> OfficialSessionCalendar:
        result = self._rest_source.calendar(
            start_date,
            end_date,
            deadline_at_utc=deadline_at_utc,
        )
        self.persist_health()
        return result

    def _canonical_startup_risk_session(
        self,
        session: MarketSession,
    ) -> MarketSession:
        """Resolve the session-scoped calendar identity used by risk anchors.

        Alpaca calendar response versions include the requested coverage range.
        The session engine deliberately requests look-ahead coverage, while the
        paper preflight anchors exactly one official session.  Resolve the same
        one-session view here so those two read-only paths share one immutable
        risk identity.  Every schedule field still has to agree; only the
        range-derived calendar version is allowed to differ.
        """

        if not isinstance(session, MarketSession):
            raise TypeError("startup session must be MarketSession")
        calendar = self._rest_source.calendar(
            session.session_date,
            session.session_date,
            deadline_at_utc=self._now() + self.rest_deadline_budget,
        )
        canonical = calendar.require_session(session.session_date)
        schedule_fields = (
            "session_date",
            "open_utc",
            "close_utc",
            "calendar_name",
            "source",
            "is_early_close",
        )
        if any(
            getattr(canonical, field) != getattr(session, field)
            for field in schedule_fields
        ):
            raise ProductionSessionMarketDataError(
                "session-scoped startup calendar disagrees with engine calendar"
            )
        return canonical

    def capture_and_persist_startup(
        self,
        session: MarketSession,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot:
        risk_session = self._canonical_startup_risk_session(session)
        anchor = self._risk_source.capture_and_persist_startup(risk_session, policy)
        if not isinstance(anchor, RiskBudgetSnapshot):
            raise ProductionSessionMarketDataError(
                "risk source returned an invalid startup anchor"
            )
        if anchor.session_date != session.session_date:
            raise ProductionSessionMarketDataError(
                "startup anchor session differs from the official session"
            )
        lineage = SessionMarketLineage(
            session_date=session.session_date,
            session_checksum=session.checksum,
            specification_sha256=self._specification_sha256,
            manifest_byte_sha256=self._manifest_byte_sha256,
            risk_policy_sha256=anchor.policy.policy_sha256,
            strategy_id=self._strategy_id,
            model_id=self._model_id,
        )
        binding = HybridSessionBinding(
            session=session,
            startup_snapshot_sha256=anchor.snapshot_sha256,
            lineage=lineage,
        )
        with self._lock:
            if self._closed:
                raise ProductionSessionMarketDataError(
                    "hybrid market-data coordinator is closed"
                )
            if self._binding is not None and self._binding.checksum != binding.checksum:
                raise ProductionSessionMarketDataError(
                    "startup market-data binding changed within one coordinator"
                )
            self._binding = binding
            self._decision_authority = REST_AUTHORITY
            self._degraded_reason = "STREAM_NOT_STARTED"
            self._last_error_code = None
        self.persist_health()
        return anchor

    def capture_decision_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        decision_at_utc: datetime,
    ) -> RiskBudgetSnapshot:
        return self._risk_source.capture_decision_snapshot(
            startup_anchor,
            symbol,
            decision_at_utc,
        )

    def capture_management_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        observed_not_before_utc: datetime,
    ) -> RiskBudgetSnapshot:
        return self._risk_source.capture_management_snapshot(
            startup_anchor,
            symbol,
            observed_not_before_utc,
        )

    def capture_flat_drawdown_recovery_observation(
        self,
    ) -> Mapping[str, object]:
        return self._risk_source.capture_flat_drawdown_recovery_observation()

    def _buffer_path(self, binding: HybridSessionBinding) -> Path:
        return (
            self._buffer_root
            / binding.session.session_date.isoformat()
            / f"{binding.checksum}.sqlite3"
        )

    def _ensure_generation(
        self,
        *,
        session: MarketSession,
        run_id: str,
    ) -> _OwnedGeneration | None:
        with self._lock:
            if self._closed:
                self._set_degraded("COORDINATOR_CLOSED")
                return None
            binding = self._binding
            generation = self._generation
            generation_starting = self._generation_starting
        if binding is None:
            self._set_degraded("STARTUP_ANCHOR_UNAVAILABLE")
            return None
        if generation_starting:
            self._set_degraded("STREAM_START_IN_PROGRESS")
            return None
        if (
            binding.session.session_date != session.session_date
            or binding.session.checksum != session.checksum
        ):
            self._set_degraded("SESSION_BINDING_MISMATCH")
            return None
        normalized_run_id = _identifier(run_id, "run_id")
        if generation is not None:
            if generation.run_id != normalized_run_id:
                self._set_degraded("RUN_ID_BINDING_MISMATCH")
                return None
            return generation
        with self._lock:
            if self._closed:
                self._set_degraded("COORDINATOR_CLOSED")
                return None
            if self._binding is None or self._binding.checksum != binding.checksum:
                self._set_degraded("SESSION_BINDING_MISMATCH")
                return None
            if self._generation_starting:
                self._set_degraded("STREAM_START_IN_PROGRESS")
                return None
            self._generation_starting = True

        buffer: PersistentIexEventBuffer | None = None
        try:
            buffer = PersistentIexEventBuffer(
                self._buffer_path(binding),
                symbols=self._symbols,
                lineage=binding.lineage,
                max_quotes_per_symbol=1,
                clock=self._clock,
            )
            source = StreamFirstSessionDataSource(
                buffer=buffer,
                calendar_rest=self._rest_source,
                market_data_rest=self._market_data_rest,
                specification_sha256=binding.lineage.specification_sha256,
                manifest_byte_sha256=binding.lineage.manifest_byte_sha256,
                risk_policy_sha256=binding.lineage.risk_policy_sha256,
                strategy_id=binding.lineage.strategy_id,
                model_id=binding.lineage.model_id,
                clock=self._clock,
                rest_deadline_budget=self.rest_deadline_budget,
                bar_arrival_grace=self.bar_arrival_grace,
                include_quotes_in_repairs=False,
            )

            def factory(
                on_bar: BarCallback, _on_quote: object
            ) -> BlockingSessionStream:
                return self._bar_stream_factory(on_bar)

            supervisor = SessionStreamSupervisor(
                source=source,
                stream_factory=cast(Callable, factory),
                session=session,
                run_id=normalized_run_id,
                clock=self._clock,
                rest_deadline_budget=self.rest_deadline_budget,
                stop_timeout=self.stop_timeout,
                required_event_kinds=("bar",),
                bar_freshness_max_age=self.stream_bar_freshness,
                ownership_lease=(
                    None
                    if self._stream_lease_factory is None
                    else self._stream_lease_factory(normalized_run_id)
                ),
            )
            candidate = _OwnedGeneration(
                run_id=normalized_run_id,
                binding=binding,
                buffer=buffer,
                source=source,
                supervisor=supervisor,
            )
            supervisor.start()
        except Exception as exc:
            with self._lock:
                self._generation_starting = False
            if buffer is not None:
                buffer.close()
            self._set_degraded(
                "STREAM_START_FAILED",
                error_code=_error_code("STREAM_START", exc),
            )
            self.persist_health()
            return None

        with self._lock:
            self._generation_starting = False
            closed_during_start = self._closed
            if not closed_during_start:
                # A fresh generation reopens the buffer and re-detects any
                # still-durable quarantine on its next fence read.
                self._quarantine_evidence = None
                self._generation = candidate
        if closed_during_start:
            try:
                candidate.close()
            except Exception as exc:
                self._set_degraded(
                    "STREAM_CLOSE_FAILED",
                    error_code=_error_code("STREAM_CLOSE", exc),
                )
            else:
                self._set_degraded("COORDINATOR_CLOSED")
            return None
        self._set_degraded("STREAM_NOT_READY")
        self.persist_health()
        return candidate

    def _grace_bars(
        self,
        bars: tuple[MarketBar, ...],
        *,
        session: MarketSession,
        as_of_utc: datetime,
    ) -> tuple[MarketBar, ...]:
        as_of = require_utc(as_of_utc, "bar as_of")
        boundary = min(as_of, session.close_utc).replace(second=0, microsecond=0)
        boundary = min(boundary, session.close_utc)
        if boundary > session.open_utc and as_of < boundary + self.bar_arrival_grace:
            boundary = max(session.open_utc, boundary - timedelta(minutes=1))
        return tuple(bar for bar in bars if bar.end_at <= boundary)

    def _rest_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        bars = self._rest_source.closed_bars(
            symbol,
            session=session,
            as_of_utc=as_of_utc,
            run_id=run_id,
        )
        return self._grace_bars(bars, session=session, as_of_utc=as_of_utc)

    def _normalize_closed_bars(
        self,
        bars: tuple[MarketBar, ...],
        *,
        symbol: str,
        session: MarketSession,
        as_of_utc: datetime,
    ) -> tuple[MarketBar, ...]:
        key = (session.session_date, symbol.strip().upper())
        with self._lock:
            prior_failure = self._gap_exclusions.get(key)
        if prior_failure is not None:
            raise prior_failure.copy_without_traceback()
        # REST events are stamped when the response is received, after the
        # pre-request ``as_of_utc``. Validate them at the causal post-fetch
        # observation time so a successful bounded read is not misclassified
        # as future data. No event is admitted before its availability stamp.
        normalization_as_of = max(
            require_utc(as_of_utc, "bar normalization as_of"),
            self._now(),
        )
        try:
            return normalize_live_closed_bars(
                bars,
                symbol=symbol,
                session=session,
                as_of_utc=normalization_as_of,
                expected_feed=Feed.IEX,
            ).bars
        except LiveBarGapError as exc:
            with self._lock:
                self._gap_exclusions.setdefault(key, exc.copy_without_traceback())
            self._set_degraded(
                "BAR_GAP_SESSION_EXCLUDED",
                error_code=_error_code("BAR_GAP_POLICY", exc),
            )
            self.persist_health()
            raise

    def closed_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        generation = self._ensure_generation(session=session, run_id=run_id)
        stream_bars: tuple[MarketBar, ...] | None = None
        if generation is not None:
            self._require_symbol_not_quarantined(generation, symbol)
            health_before = generation.supervisor.health()
            if health_before.status is SessionStreamStatus.RUNNING:
                try:
                    # Incremental bounded REST repair remains the authoritative
                    # cache-gap recovery even when callbacks are temporarily stale.
                    stream_bars = generation.source.closed_bars(
                        symbol,
                        session=session,
                        as_of_utc=as_of_utc,
                        run_id=run_id,
                    )
                except SessionBarRevision:
                    self._persist_bar_revision_health()
                    raise
                except SessionMarketStreamError as exc:
                    self._set_degraded(
                        "STREAM_CACHE_REPAIR_FAILED",
                        error_code=_error_code("STREAM_CACHE_REPAIR", exc),
                    )
            health_after = generation.supervisor.health()
            if health_after.ready and stream_bars is not None:
                self._set_stream_assisted()
                self.persist_health()
                return self._normalize_closed_bars(
                    stream_bars,
                    symbol=symbol,
                    session=session,
                    as_of_utc=as_of_utc,
                )
            self._set_degraded(
                "STREAM_TERMINAL_REST_FALLBACK"
                if health_after.status
                in {SessionStreamStatus.FAILED, SessionStreamStatus.STOPPED}
                else "STREAM_NOT_READY_REST_FALLBACK",
                error_code=health_after.last_error_code,
            )
        if generation is None:
            self._set_degraded("DURABLE_SESSION_BUFFER_UNAVAILABLE")
            self.persist_health()
            raise ProductionSessionMarketDataError(
                "REST decision fallback requires the durable session buffer"
            )
        try:
            bars = self._rest_bars(
                symbol,
                session=session,
                as_of_utc=as_of_utc,
                run_id=run_id,
            )
        except Exception as exc:
            self._set_degraded(
                "REST_BAR_FALLBACK_FAILED",
                error_code=_error_code("REST_BAR_FALLBACK", exc),
            )
            self.persist_health()
            raise
        try:
            for bar in bars:
                generation.buffer.ingest_bar(
                    bar,
                    origin="rest_freshness_fallback",
                )
            durable_as_of = max(
                require_utc(as_of_utc, "bar durable fallback as_of"),
                self._now(),
            )
            bars = generation.buffer.bars(symbol, as_of_utc=durable_as_of)
            bars = self._grace_bars(
                bars,
                session=session,
                as_of_utc=durable_as_of,
            )
        except SessionBarRevision:
            self._persist_bar_revision_health()
            raise
        except SessionMarketStreamError as exc:
            self._set_degraded(
                "REST_BAR_FALLBACK_PERSIST_FAILED",
                error_code=_error_code("REST_BAR_PERSIST", exc),
            )
            self.persist_health()
            raise ProductionSessionMarketDataError(
                "REST fallback bars did not persist to the durable buffer",
                reason_code="REST_BAR_FALLBACK_PERSIST_FAILED",
                error_code=_error_code("REST_BAR_PERSIST", exc),
            ) from exc
        self.persist_health()
        return self._normalize_closed_bars(
            bars,
            symbol=symbol,
            session=session,
            as_of_utc=as_of_utc,
        )

    def exact_bar_batch_reference(
        self,
        *,
        symbol: str,
        session: MarketSession,
        run_id: str,
        bars: Sequence[MarketBar],
    ) -> dict[str, object]:
        """Return a stable state-root-relative proof for observed batch rows."""

        normalized_run_id = _identifier(run_id, "run_id")
        with self._lock:
            binding = self._binding
            generation = self._generation
        if (
            binding is None
            or generation is None
            or generation.run_id != normalized_run_id
            or binding.session.checksum != session.checksum
            or binding.session.session_date != session.session_date
        ):
            raise ProductionSessionMarketDataError(
                "bar reference requires the exact active session buffer"
            )
        observed = tuple(bar for bar in bars if not bar_is_imputed(bar))
        reference = generation.buffer.exact_bar_reference(symbol, observed)
        try:
            relative = generation.buffer.path.relative_to(self._runtime_root)
        except ValueError:
            raise ProductionSessionMarketDataError(
                "bar reference buffer escaped the runtime root"
            ) from None
        material = {
            key: value for key, value in reference.items() if key != "reference_sha256"
        }
        material["buffer_relative_path"] = relative.as_posix()
        return {**material, "reference_sha256": canonical_sha256(material)}

    def _bar_evidence_generation(self, *, run_id: str) -> _OwnedGeneration:
        normalized_run_id = _identifier(run_id, "run_id")
        with self._lock:
            binding = self._binding
            generation = self._generation
        if (
            binding is None
            or generation is None
            or generation.buffer_closed
            or generation.run_id != normalized_run_id
            or generation.binding.checksum != binding.checksum
        ):
            raise ProductionSessionMarketDataError(
                "bar evidence heads require the exact active session buffer"
            )
        return generation

    def _persist_bar_revision_health(self) -> None:
        # The durable quarantine outlives any single read: preserve its
        # diagnosis independently so a later healthy-symbol read or a
        # coordinator shutdown cannot erase the original cause.
        with self._lock:
            self._quarantine_evidence = (
                "BAR_REVISION_SESSION_QUARANTINED",
                "BAR_REVISION_NO_TRADE",
            )
        self._set_degraded(
            "BAR_REVISION_SESSION_QUARANTINED",
            error_code="BAR_REVISION_NO_TRADE",
        )
        self.persist_health()

    def _require_symbol_not_quarantined(
        self,
        generation: _OwnedGeneration,
        symbol: str,
    ) -> None:
        """Persist the typed durable quarantine cause before preserving it."""

        try:
            generation.buffer.require_symbol_not_quarantined(symbol)
        except SessionBarRevision:
            self._persist_bar_revision_health()
            raise

    def load_bar_evidence_head(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHead | None:
        """Forward a verified head read to the exact run-bound buffer."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.load_bar_evidence_head(
            run_id=run_id,
            symbol=symbol,
        )

    def bar_evidence_heads(self, *, run_id: str) -> tuple[BarEvidenceHead, ...]:
        """Return the exact run's durable, sorted per-symbol heads."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.bar_evidence_heads(run_id=run_id)

    def compare_and_swap_bar_evidence_head(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_count: int,
        state_lineage_sha256: str,
        state: Sequence[BarEvidenceSource | Mapping[str, object]],
    ) -> BarEvidenceHead:
        """Forward a file-first CAS only to the exact run-bound buffer."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.compare_and_swap_bar_evidence_head(
            run_id=run_id,
            symbol=symbol,
            expected_revision=expected_revision,
            expected_head_sha256=expected_head_sha256,
            head_sha256=head_sha256,
            state_count=state_count,
            state_lineage_sha256=state_lineage_sha256,
            state=state,
        )

    def load_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHeadV3 | None:
        """Load the scalar incremental cursor for the active run."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.load_bar_evidence_head_v3(
            run_id=run_id,
            symbol=symbol,
        )

    def require_symbol_data_integrity(
        self,
        *,
        run_id: str,
        session: MarketSession,
        symbol: str,
    ) -> None:
        """Re-read the durable symbol fence without any provider request."""

        generation = self._bar_evidence_generation(run_id=run_id)
        if generation.binding.session != session:
            raise ProductionSessionMarketDataError("symbol integrity session differs")
        self._require_symbol_not_quarantined(generation, symbol)

    def bar_evidence_heads_v3(
        self,
        *,
        run_id: str,
    ) -> tuple[BarEvidenceHeadV3, ...]:
        """Materialize the active run's terminal v3 source rows once."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.bar_evidence_heads_v3(run_id=run_id)

    def plan_bar_evidence_delta_v3(
        self,
        *,
        run_id: str,
        session: MarketSession,
        symbol: str,
        prior_head: BarEvidenceHeadV3 | None,
        bars: Sequence[MarketBar],
    ) -> tuple[BarEvidenceDeltaPlanV3, str]:
        """Return the exact normalized-buffer delta and its state-root path."""

        generation = self._bar_evidence_generation(run_id=run_id)
        if (
            generation.binding.session.checksum != session.checksum
            or generation.binding.session.session_date != session.session_date
        ):
            raise ProductionSessionMarketDataError(
                "v3 bar evidence plan requires the exact active session"
            )
        plan = generation.buffer.plan_bar_evidence_delta_v3(
            run_id=run_id,
            symbol=symbol,
            prior_head=prior_head,
            bars=bars,
        )
        try:
            relative = generation.buffer.path.relative_to(self._runtime_root)
        except ValueError:
            raise ProductionSessionMarketDataError(
                "v3 bar evidence buffer escaped the runtime root"
            ) from None
        return plan, relative.as_posix()

    def compare_and_swap_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_lineage_sha256: str,
        observed_rowid_cursor: int,
        replacements: Sequence[Mapping[str, object]],
        appended_sources: Sequence[BarEvidenceSource | Mapping[str, object]],
        observed_bar_count: int,
        imputed_bar_count: int,
        maximum_consecutive_imputed_bars: int,
        lineage_material: Mapping[str, object],
    ) -> BarEvidenceHeadV3:
        """Forward the exact file-first incremental CAS to the active buffer."""

        generation = self._bar_evidence_generation(run_id=run_id)
        return generation.buffer.compare_and_swap_bar_evidence_head_v3(
            run_id=run_id,
            symbol=symbol,
            expected_revision=expected_revision,
            expected_head_sha256=expected_head_sha256,
            head_sha256=head_sha256,
            state_lineage_sha256=state_lineage_sha256,
            observed_rowid_cursor=observed_rowid_cursor,
            replacements=replacements,
            appended_sources=appended_sources,
            observed_bar_count=observed_bar_count,
            imputed_bar_count=imputed_bar_count,
            maximum_consecutive_imputed_bars=(maximum_consecutive_imputed_bars),
            lineage_material=lineage_material,
        )

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        try:
            quote = self._rest_source.latest_quote(
                symbol,
                deadline_at_utc=deadline_at_utc,
            )
            # The fixed REST adapter admits at most the configured bounded
            # provider-ahead skew and preserves it by moving ``available_at``
            # forward to the provider event time.  Rechecking that quote
            # against only the local host clock would undo that causal
            # normalization and reject the same accepted response as "not yet
            # available".  The completed GET plus the quote's already-verified
            # availability is the causal post-fetch boundary; neither the raw
            # provider timestamp nor the freshness limit is changed here.
            post_fetch_at = require_utc(self._now(), "quote post-fetch clock")
            quote.require_fresh(
                max(post_fetch_at, quote.available_at),
                self.max_quote_age,
            )
        except Exception as exc:
            with self._lock:
                self._last_error_code = _error_code("REST_QUOTE", exc)
            self.persist_health()
            raise
        self.persist_health()
        return quote

    def close(self) -> None:
        """Stop/join the writer before closing its buffer; safe to retry."""

        with self._lock:
            self._closed = True
            generation = self._generation
            self._generation = None
        if generation is not None:
            try:
                generation.close()
            except Exception as exc:
                with self._lock:
                    if self._generation is None:
                        self._generation = generation
                self._set_degraded(
                    "STREAM_CLOSE_FAILED",
                    error_code=_error_code("STREAM_CLOSE", exc),
                )
                self.persist_health()
                raise
        self._set_degraded("COORDINATOR_CLOSED")
        self.persist_health()


__all__ = [
    "BarOnlyStreamFactory",
    "FROZEN_STREAM_UNIVERSE",
    "HEALTH_SCHEMA_VERSION",
    "HYBRID_MODE",
    "HybridMarketDataHealthEvidence",
    "HybridSessionBinding",
    "ProductionSessionMarketDataCoordinator",
    "ProductionSessionMarketDataError",
    "QUOTE_AUTHORITY",
    "REST_AUTHORITY",
    "STREAM_ASSISTED_AUTHORITY",
    "StreamLeaseFactory",
    "load_verified_hybrid_health",
]
