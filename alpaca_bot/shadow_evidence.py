"""Durable, zero-submit evidence primitives for live shadow validation.

The module contains data records and local evidence files only.  It has no
broker, executor, order transport, or account dependency.  Canonical market
events are checkpointed so a restarted shadow process can replay the exact
information it had already observed.  Decision records refer to those events
by content hash and always retain ``NO_TRADE`` as their active authority.
"""

from __future__ import annotations

from dataclasses import dataclass
import base64
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from enum import Enum
import json
import math
import os
from pathlib import Path
import tempfile
from types import MappingProxyType
from typing import Iterable, Mapping, Sequence

from .data import (
    EventEnvelope,
    Feed,
    canonical_json,
    canonical_sha256,
    require_feed,
    require_utc,
    stable_journal_hash,
)
from .domain import (
    OrderType,
    RiskDecision,
    TimeInForce,
    TradeCandidate,
    require_identifier,
    require_symbol,
)
from .market_calendar import MarketSession


EVENT_CHECKPOINT_SCHEMA = "live-shadow-event-checkpoint-v1"
DECISION_SCHEMA = "live-shadow-decision-v1"
DECISION_JOURNAL_SCHEMA = "live-shadow-decision-journal-v1"
OUTCOME_SCHEMA = "live-shadow-conservative-outcome-v1"


class ShadowEvidenceError(RuntimeError):
    """Raised when durable shadow evidence is ambiguous or altered."""


class ShadowSignal(str, Enum):
    ENTRY = "ENTRY"
    EXIT = "EXIT"
    NO_TRADE = "NO_TRADE"


class ShadowConfidenceStatus(str, Enum):
    UNSCORED_RULE_BASED = "UNSCORED_RULE_BASED"


class HypotheticalDisposition(str, Enum):
    FILLED = "FILLED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    UNFILLED = "UNFILLED"
    REJECTED = "REJECTED"
    CANCELED = "CANCELED"
    NOT_APPLICABLE = "NOT_APPLICABLE"


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ShadowEvidenceError(f"{name} must be nonblank")
    return value.strip()


def _decimal(value: object, name: str, *, nonnegative: bool = False) -> Decimal:
    if isinstance(value, (bool, float)):
        raise ShadowEvidenceError(f"{name} must be exact")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ShadowEvidenceError(f"{name} must be decimal") from exc
    if not result.is_finite() or (nonnegative and result < 0):
        raise ShadowEvidenceError(f"{name} is outside its valid range")
    return result


def _datetime(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if isinstance(value, dict) and set(value) == {"$datetime_utc"}:
        value = value["$datetime_utc"]
    raw = _text(value, name)
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except ValueError as exc:
        raise ShadowEvidenceError(f"{name} must be ISO-8601 UTC") from exc


def _thaw_canonical(value: object) -> object:
    """Restore the tagged scalar types emitted by data.canonical_json."""

    if isinstance(value, list):
        return [_thaw_canonical(item) for item in value]
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        if "$decimal" in value:
            return _decimal(value["$decimal"], "$decimal")
        if "$datetime_utc" in value:
            return _datetime(value["$datetime_utc"], "$datetime_utc")
        if "$date" in value:
            try:
                return date.fromisoformat(_text(value["$date"], "$date"))
            except ValueError as exc:
                raise ShadowEvidenceError("invalid canonical date") from exc
        if "$timedelta" in value:
            parts = value["$timedelta"]
            if not isinstance(parts, dict) or set(parts) != {
                "days",
                "seconds",
                "microseconds",
            }:
                raise ShadowEvidenceError("invalid canonical timedelta")
            return timedelta(**parts)
        if "$float" in value:
            raw = _text(value["$float"], "$float")
            parsed = float(raw)
            if not math.isfinite(parsed):
                raise ShadowEvidenceError("invalid canonical float")
            return parsed
        if "$bytes_b64" in value:
            try:
                return base64.b64decode(
                    _text(value["$bytes_b64"], "$bytes_b64"), validate=True
                )
            except ValueError as exc:
                raise ShadowEvidenceError("invalid canonical bytes") from exc
    return {key: _thaw_canonical(item) for key, item in value.items()}


def _reasons(values: Iterable[str], name: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(require_identifier(value, name) for value in values))


@dataclass(frozen=True, slots=True)
class ShadowInputReference:
    event_id: str
    event_type: str
    observed_at_utc: datetime
    available_at_utc: datetime
    record_sha256: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_id", require_identifier(self.event_id, "event_id"))
        object.__setattr__(
            self, "event_type", require_identifier(self.event_type, "event_type")
        )
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if observed > available:
            raise ShadowEvidenceError("shadow input was available before observation")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        if len(self.record_sha256) != 64 or any(
            char not in "0123456789abcdef" for char in self.record_sha256
        ):
            raise ShadowEvidenceError("record_sha256 must be lowercase SHA-256")


@dataclass(frozen=True, slots=True)
class ShadowCounterfactualOrder:
    """Broker-neutral order economics with structurally absent submit authority."""

    counterfactual_order_id: str
    candidate_id: str
    run_id: str
    correlation_id: str
    strategy_id: str
    strategy_version: str
    model_id: str
    symbol: str
    side: str
    purpose: str
    risk_decision_id: str
    risk_policy_hash: str
    source_event_ids: tuple[str, ...]
    quantity: Decimal | None
    notional: Decimal | None
    order_type: str
    limit_price: Decimal | None
    time_in_force: str
    created_at_utc: datetime
    submit_authority: str = "NONE"
    counterfactual_only: bool = True

    def __post_init__(self) -> None:
        for name in (
            "counterfactual_order_id",
            "candidate_id",
            "run_id",
            "correlation_id",
            "strategy_id",
            "strategy_version",
            "model_id",
            "risk_decision_id",
            "risk_policy_hash",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        for name in ("side", "purpose", "order_type", "time_in_force"):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "created_at_utc", require_utc(self.created_at_utc, "created_at_utc"))
        if (self.quantity is None) == (self.notional is None):
            raise ShadowEvidenceError("intended order needs exactly one size form")
        for name in ("quantity", "notional", "limit_price"):
            value = getattr(self, name)
            if value is not None:
                normalized = _decimal(value, name)
                if normalized <= 0:
                    raise ShadowEvidenceError(f"{name} must be positive")
                object.__setattr__(self, name, normalized)
        object.__setattr__(
            self,
            "source_event_ids",
            tuple(
                require_identifier(value, "source_event_id")
                for value in self.source_event_ids
            ),
        )
        if self.submit_authority != "NONE" or not self.counterfactual_only:
            raise ShadowEvidenceError(
                "shadow counterfactual orders cannot receive submit authority"
            )


def build_shadow_counterfactual_order(
    candidate: TradeCandidate,
    decision: RiskDecision,
    *,
    created_at_utc: datetime,
    order_type: OrderType | str = OrderType.MARKET,
    limit_price: Decimal | None = None,
    time_in_force: TimeInForce | str = TimeInForce.DAY,
) -> ShadowCounterfactualOrder:
    """Build research economics directly, without execution-domain identifiers."""

    if not decision.approved or decision.candidate_id != candidate.stable_id:
        raise ShadowEvidenceError(
            "an approved risk decision for this candidate is required"
        )
    selected_order_type = OrderType(order_type)
    selected_time_in_force = TimeInForce(time_in_force)
    normalized_limit = None
    if limit_price is not None:
        normalized_limit = _decimal(limit_price, "limit_price")
        if normalized_limit <= 0:
            raise ShadowEvidenceError("limit_price must be positive")
    if selected_order_type is OrderType.LIMIT and normalized_limit is None:
        raise ShadowEvidenceError("limit counterfactual requires a limit price")
    if selected_order_type is OrderType.MARKET and normalized_limit is not None:
        raise ShadowEvidenceError("market counterfactual cannot carry a limit price")
    created = require_utc(created_at_utc, "created_at_utc")
    material = {
        "candidate_id": candidate.stable_id,
        "risk_decision_id": decision.decision_id,
        "run_id": candidate.run_id,
        "symbol": candidate.symbol,
        "side": candidate.side,
        "purpose": candidate.purpose,
        "created_at_utc": created,
        "quantity": decision.approved_quantity,
        "notional": decision.approved_notional,
        "order_type": selected_order_type,
        "limit_price": normalized_limit,
        "time_in_force": selected_time_in_force,
        "authority": "NONE",
    }
    return ShadowCounterfactualOrder(
        counterfactual_order_id="counterfactual_order_"
        + canonical_sha256(material)[:32],
        candidate_id=candidate.stable_id,
        run_id=candidate.run_id,
        correlation_id=candidate.correlation_id,
        strategy_id=candidate.strategy_id,
        strategy_version=candidate.strategy_version,
        model_id=candidate.model_id,
        symbol=candidate.symbol,
        side=candidate.side.value,
        purpose=candidate.purpose.value,
        risk_decision_id=decision.decision_id,
        risk_policy_hash=decision.policy_hash,
        source_event_ids=candidate.source_event_ids,
        quantity=decision.approved_quantity,
        notional=decision.approved_notional,
        order_type=selected_order_type.value,
        limit_price=normalized_limit,
        time_in_force=selected_time_in_force.value,
        created_at_utc=created,
    )


@dataclass(frozen=True, slots=True)
class ShadowDecisionSnapshot:
    decision_id: str
    run_id: str
    session_id: str
    symbol: str
    provider: str
    feed: str
    model_id: str
    strategy_id: str
    signal: ShadowSignal | str
    decided_at_utc: datetime
    decision_event_id: str
    signal_event_id: str | None
    prior_entry_decision_id: str | None
    prior_entry_event_id: str | None
    position_lineage_sha256: str | None
    input_references: tuple[ShadowInputReference, ...]
    available_input_sha256: str
    decision_event_sha256: str
    quote_snapshot: Mapping[str, object]
    feature_snapshot: Mapping[str, object]
    strategy_reason_codes: tuple[str, ...]
    feature_reason_codes: tuple[str, ...]
    risk_reason_codes: tuple[str, ...]
    no_trade_reason_codes: tuple[str, ...]
    intended_order: ShadowCounterfactualOrder | None
    confidence: Decimal | None = None
    confidence_status: ShadowConfidenceStatus | str = ShadowConfidenceStatus.UNSCORED_RULE_BASED
    confidence_reason: str = "probability_not_calibrated"
    active_order_authority: str = "NO_TRADE"
    schema_version: str = DECISION_SCHEMA

    def __post_init__(self) -> None:
        for name in ("decision_id", "run_id", "session_id", "model_id", "strategy_id"):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "provider", require_identifier(self.provider, "provider"))
        object.__setattr__(self, "feed", require_feed(self.feed).value)
        object.__setattr__(self, "signal", ShadowSignal(self.signal))
        object.__setattr__(
            self, "confidence_status", ShadowConfidenceStatus(self.confidence_status)
        )
        object.__setattr__(self, "decided_at_utc", require_utc(self.decided_at_utc, "decided_at_utc"))
        object.__setattr__(
            self, "decision_event_id", require_identifier(self.decision_event_id, "decision_event_id")
        )
        if self.signal_event_id is not None:
            object.__setattr__(
                self, "signal_event_id", require_identifier(self.signal_event_id, "signal_event_id")
            )
        for name in ("prior_entry_decision_id", "prior_entry_event_id"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, require_identifier(value, name))
        if self.signal is ShadowSignal.EXIT:
            if (
                self.prior_entry_decision_id is None
                or self.prior_entry_event_id is None
                or self.position_lineage_sha256 is None
            ):
                raise ShadowEvidenceError("EXIT decision lacks prior position lineage")
            if len(self.position_lineage_sha256) != 64 or any(
                char not in "0123456789abcdef"
                for char in self.position_lineage_sha256
            ):
                raise ShadowEvidenceError("position lineage must be lowercase SHA-256")
        elif any(
            value is not None
            for value in (
                self.prior_entry_decision_id,
                self.prior_entry_event_id,
                self.position_lineage_sha256,
            )
        ):
            raise ShadowEvidenceError("only EXIT decisions carry position lineage")
        if not self.input_references:
            raise ShadowEvidenceError("decision snapshot requires available input references")
        if len({item.event_id for item in self.input_references}) != len(self.input_references):
            raise ShadowEvidenceError("decision input references contain duplicates")
        if any(item.available_at_utc > self.decided_at_utc for item in self.input_references):
            raise ShadowEvidenceError("decision snapshot includes a future input")
        if self.decision_event_id not in {item.event_id for item in self.input_references}:
            raise ShadowEvidenceError("decision event is missing from the input snapshot")
        expected_input_hash = canonical_sha256(self.input_references)
        if self.available_input_sha256 != expected_input_hash:
            raise ShadowEvidenceError("available input set hash is invalid")
        decision_ref = next(
            item for item in self.input_references if item.event_id == self.decision_event_id
        )
        if self.decision_event_sha256 != decision_ref.record_sha256:
            raise ShadowEvidenceError("decision event hash differs from its input reference")
        for name in (
            "strategy_reason_codes",
            "feature_reason_codes",
            "risk_reason_codes",
            "no_trade_reason_codes",
        ):
            object.__setattr__(self, name, _reasons(getattr(self, name), name))
        if not self.strategy_reason_codes:
            raise ShadowEvidenceError("every decision needs a strategy reason")
        if self.signal is ShadowSignal.NO_TRADE:
            if not self.no_trade_reason_codes or self.intended_order is not None:
                raise ShadowEvidenceError("NO_TRADE requires reasons and forbids an intended order")
        elif self.intended_order is None or self.no_trade_reason_codes:
            raise ShadowEvidenceError("ENTRY/EXIT requires one intended order and no NO_TRADE reason")
        if self.intended_order is not None and (
            self.intended_order.run_id != self.run_id
            or self.intended_order.symbol != self.symbol
            or self.intended_order.model_id != self.model_id
            or self.intended_order.created_at_utc != self.decided_at_utc
        ):
            raise ShadowEvidenceError(
                "counterfactual order differs from its shadow decision scope"
            )
        if self.confidence is not None:
            confidence = _decimal(self.confidence, "confidence", nonnegative=True)
            if confidence > 1:
                raise ShadowEvidenceError("confidence must be in [0, 1]")
            object.__setattr__(self, "confidence", confidence)
        if self.confidence is not None or self.confidence_status is not ShadowConfidenceStatus.UNSCORED_RULE_BASED:
            raise ShadowEvidenceError("this rule-based shadow must not invent confidence")
        object.__setattr__(
            self, "confidence_reason", require_identifier(self.confidence_reason, "confidence_reason")
        )
        if self.active_order_authority != "NO_TRADE" or self.schema_version != DECISION_SCHEMA:
            raise ShadowEvidenceError("shadow decision authority/schema invariant failed")
        object.__setattr__(self, "quote_snapshot", MappingProxyType(dict(self.quote_snapshot)))
        object.__setattr__(self, "feature_snapshot", MappingProxyType(dict(self.feature_snapshot)))

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)

    def to_dict(self) -> dict[str, object]:
        return json.loads(canonical_json(self))


def build_shadow_decision(
    *,
    signal: ShadowSignal | str,
    decision_event: EventEnvelope,
    available_events: Sequence[EventEnvelope],
    model_id: str,
    strategy_id: str,
    strategy_reason_codes: Iterable[str],
    feature_reason_codes: Iterable[str] = (),
    risk_reason_codes: Iterable[str] = (),
    no_trade_reason_codes: Iterable[str] = (),
    signal_event_id: str | None = None,
    prior_entry_decision_id: str | None = None,
    prior_entry_event_id: str | None = None,
    position_lineage_sha256: str | None = None,
    intended_order: ShadowCounterfactualOrder | None = None,
    feature_snapshot: Mapping[str, object] | None = None,
) -> ShadowDecisionSnapshot:
    """Build one deterministic decision from only information already available."""

    decided = decision_event.available_at
    unique_events: list[EventEnvelope] = []
    seen: set[str] = set()
    for event in available_events:
        if event.event_id in seen:
            continue
        if event.available_at > decided:
            raise ShadowEvidenceError("future event supplied to decision builder")
        if (
            event.run_id != decision_event.run_id
            or event.session_id != decision_event.session_id
            or event.symbol != decision_event.symbol
            or event.feed is not decision_event.feed
        ):
            raise ShadowEvidenceError("decision inputs cross run/session/symbol/feed scope")
        event.verify_checksum()
        seen.add(event.event_id)
        unique_events.append(event)
    if decision_event.event_id not in seen:
        unique_events.append(decision_event)
    references = tuple(
        ShadowInputReference(
            event_id=event.event_id,
            event_type=event.event_type,
            observed_at_utc=event.exchange_timestamp,
            available_at_utc=event.available_at,
            record_sha256=event.checksum,
        )
        for event in unique_events
    )
    selected_signal = ShadowSignal(signal)
    intended = intended_order
    quote = decision_event.payload
    quote_snapshot = {
        "event_id": decision_event.event_id,
        "event_at_utc": quote.get("event_at", decision_event.exchange_timestamp),
        "available_at_utc": decision_event.available_at,
        "bid": quote.get("bid"),
        "ask": quote.get("ask"),
        "bid_size": quote.get("bid_size"),
        "ask_size": quote.get("ask_size"),
        "feed": decision_event.feed.value,
    }
    strategy_reasons = _reasons(strategy_reason_codes, "strategy_reason_code")
    feature_reasons = _reasons(feature_reason_codes, "feature_reason_code")
    risk_reasons = _reasons(risk_reason_codes, "risk_reason_code")
    no_trade_reasons = _reasons(no_trade_reason_codes, "no_trade_reason_code")
    decision_material = {
        "run_id": decision_event.run_id,
        "decision_event_id": decision_event.event_id,
        "signal": selected_signal.value,
        "signal_event_id": signal_event_id,
        "prior_entry_decision_id": prior_entry_decision_id,
        "prior_entry_event_id": prior_entry_event_id,
        "position_lineage_sha256": position_lineage_sha256,
        "strategy_reasons": strategy_reasons,
        "feature_reasons": feature_reasons,
        "risk_reasons": risk_reasons,
        "no_trade_reasons": no_trade_reasons,
        "counterfactual_order_id": (
            None if intended is None else intended.counterfactual_order_id
        ),
        "available_input_sha256": canonical_sha256(references),
    }
    return ShadowDecisionSnapshot(
        decision_id="shadow_decision_" + canonical_sha256(decision_material)[:32],
        run_id=decision_event.run_id,
        session_id=decision_event.session_id,
        symbol=decision_event.symbol or "",
        provider=decision_event.provider,
        feed=decision_event.feed.value,
        model_id=model_id,
        strategy_id=strategy_id,
        signal=selected_signal,
        decided_at_utc=decided,
        decision_event_id=decision_event.event_id,
        signal_event_id=signal_event_id,
        prior_entry_decision_id=prior_entry_decision_id,
        prior_entry_event_id=prior_entry_event_id,
        position_lineage_sha256=position_lineage_sha256,
        input_references=references,
        available_input_sha256=canonical_sha256(references),
        decision_event_sha256=decision_event.checksum,
        quote_snapshot=quote_snapshot,
        feature_snapshot={} if feature_snapshot is None else feature_snapshot,
        strategy_reason_codes=strategy_reasons,
        feature_reason_codes=feature_reasons,
        risk_reason_codes=risk_reasons,
        no_trade_reason_codes=no_trade_reasons,
        intended_order=intended,
    )


def _reject_constant(value: str) -> None:
    raise ShadowEvidenceError(f"non-finite JSON constant {value!r} is forbidden")


def _reject_float(value: str) -> None:
    raise ShadowEvidenceError(f"binary JSON number {value!r} is forbidden")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ShadowEvidenceError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _load_canonical_document(path: Path) -> Mapping[str, object] | None:
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file():
        raise ShadowEvidenceError("shadow evidence path must be a direct regular file")
    raw = path.read_bytes()
    if not raw or len(raw) > 256 * 1024 * 1024:
        raise ShadowEvidenceError("shadow evidence size is outside its bound")
    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_float=_reject_float,
            parse_constant=_reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ShadowEvidenceError("shadow evidence is not strict UTF-8 JSON") from exc
    if not isinstance(document, dict):
        raise ShadowEvidenceError("shadow evidence root must be an object")
    if raw.decode("utf-8") != canonical_json(document) + "\n":
        raise ShadowEvidenceError("shadow evidence is not canonical JSON")
    return document


def _atomic_write(path: Path, value: Mapping[str, object]) -> Path:
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (canonical_json(value) + "\n").encode("utf-8")
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise
    return path


_EVENT_KEYS = {
    "event_id",
    "event_type",
    "schema_version",
    "symbol",
    "asset_class",
    "provider",
    "feed",
    "exchange_timestamp",
    "provider_received_at",
    "ingested_at",
    "available_at",
    "sequence",
    "deduplication_key",
    "run_id",
    "session_id",
    "code_version",
    "config_hash",
    "risk_policy_hash",
    "strategy_id",
    "model_id",
    "prompt_id",
    "payload",
    "payload_checksum",
    "redaction_class",
    "retention_class",
}


def _event_from_record(value: object) -> EventEnvelope:
    if not isinstance(value, dict) or set(value) != _EVENT_KEYS:
        raise ShadowEvidenceError("checkpoint event does not match the canonical envelope schema")
    payload = _thaw_canonical(value["payload"])
    if not isinstance(payload, dict):
        raise ShadowEvidenceError("checkpoint event payload must be an object")
    return EventEnvelope(
        event_id=_text(value["event_id"], "event_id"),
        event_type=_text(value["event_type"], "event_type"),
        schema_version=_text(value["schema_version"], "schema_version"),
        symbol=value["symbol"],
        asset_class=value["asset_class"],
        provider=_text(value["provider"], "provider"),
        feed=_text(value["feed"], "feed"),
        exchange_timestamp=_datetime(value["exchange_timestamp"], "exchange_timestamp"),
        provider_received_at=_datetime(value["provider_received_at"], "provider_received_at"),
        ingested_at=_datetime(value["ingested_at"], "ingested_at"),
        available_at=_datetime(value["available_at"], "available_at"),
        sequence=value["sequence"],
        deduplication_key=value["deduplication_key"],
        run_id=_text(value["run_id"], "run_id"),
        session_id=_text(value["session_id"], "session_id"),
        code_version=_text(value["code_version"], "code_version"),
        config_hash=_text(value["config_hash"], "config_hash"),
        risk_policy_hash=_text(value["risk_policy_hash"], "risk_policy_hash"),
        strategy_id=value["strategy_id"],
        model_id=value["model_id"],
        prompt_id=value["prompt_id"],
        payload=payload,
        payload_checksum=_text(value["payload_checksum"], "payload_checksum"),
        redaction_class=_text(value["redaction_class"], "redaction_class"),
        retention_class=_text(value["retention_class"], "retention_class"),
    )


@dataclass(frozen=True, slots=True)
class ShadowCheckpointMerge:
    events: tuple[EventEnvelope, ...]
    added: int
    duplicates_suppressed: int


class ShadowEventCheckpoint:
    """Atomic cumulative event checkpoint used for deterministic restart replay."""

    def __init__(
        self,
        path: Path,
        *,
        run_id: str,
        session_id: str,
        symbol: str,
        feed: Feed | str,
        max_events: int,
    ) -> None:
        self.path = Path(path).resolve()
        self.run_id = require_identifier(run_id, "run_id")
        self.session_id = require_identifier(session_id, "session_id")
        self.symbol = require_symbol(symbol)
        self.feed = require_feed(feed)
        if isinstance(max_events, bool) or not isinstance(max_events, int) or not 1 <= max_events <= 1_000_000:
            raise ValueError("max_events must be in [1, 1000000]")
        self.max_events = max_events

    @property
    def scope(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "session_id": self.session_id,
            "symbol": self.symbol,
            "feed": self.feed.value,
            "max_events": self.max_events,
        }

    def _document(self, events: Sequence[EventEnvelope]) -> dict[str, object]:
        unsigned = {
            "schema_version": EVENT_CHECKPOINT_SCHEMA,
            **self.scope,
            "event_count": len(events),
            "journal_sha256": stable_journal_hash(events),
            "events": [event.canonical_record() for event in events],
        }
        return {**unsigned, "document_sha256": canonical_sha256(unsigned)}

    def load(self) -> tuple[EventEnvelope, ...]:
        document = _load_canonical_document(self.path)
        if document is None:
            return ()
        if document.get("schema_version") != EVENT_CHECKPOINT_SCHEMA:
            raise ShadowEvidenceError("unsupported shadow event checkpoint schema")
        for name, expected in self.scope.items():
            if document.get(name) != expected:
                raise ShadowEvidenceError(f"shadow checkpoint {name} scope differs")
        raw_events = document.get("events")
        if not isinstance(raw_events, list):
            raise ShadowEvidenceError("shadow checkpoint events must be an array")
        events = tuple(_event_from_record(item) for item in raw_events)
        if len(events) > self.max_events or document.get("event_count") != len(events):
            raise ShadowEvidenceError("shadow checkpoint event count is invalid")
        if document.get("journal_sha256") != stable_journal_hash(events):
            raise ShadowEvidenceError("shadow checkpoint journal hash differs")
        unsigned = {key: value for key, value in document.items() if key != "document_sha256"}
        if document.get("document_sha256") != canonical_sha256(unsigned):
            raise ShadowEvidenceError("shadow checkpoint document hash differs")
        last_available: datetime | None = None
        seen: set[str] = set()
        seen_deduplication_keys: set[str] = set()
        for event in events:
            self._validate_scope(event)
            if event.event_id in seen:
                raise ShadowEvidenceError("shadow checkpoint contains duplicate events")
            if (
                event.deduplication_key is not None
                and event.deduplication_key in seen_deduplication_keys
            ):
                raise ShadowEvidenceError(
                    "shadow checkpoint contains duplicate deduplication keys"
                )
            if last_available is not None and event.available_at < last_available:
                raise ShadowEvidenceError("shadow checkpoint is out of availability order")
            seen.add(event.event_id)
            if event.deduplication_key is not None:
                seen_deduplication_keys.add(event.deduplication_key)
            last_available = event.available_at
        return events

    def _validate_scope(self, event: EventEnvelope) -> None:
        if (
            event.run_id != self.run_id
            or event.session_id != self.session_id
            or event.symbol != self.symbol
            or event.feed is not self.feed
        ):
            raise ShadowEvidenceError("event differs from shadow checkpoint scope")
        event.verify_checksum()

    @staticmethod
    def _same_observation(left: EventEnvelope, right: EventEnvelope) -> bool:
        if not (
            left.event_type == right.event_type
            and left.provider == right.provider
            and left.feed is right.feed
            and left.symbol == right.symbol
            and left.exchange_timestamp == right.exchange_timestamp
        ):
            return False
        economic_fields = (
            (
                "event_at",
                "bid",
                "ask",
                "bid_size",
                "ask_size",
                "feed",
            )
            if left.event_type == "quote"
            else (
                "start_at",
                "end_at",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "feed",
            )
            if left.event_type == "bar"
            else ()
        )
        if not economic_fields:
            return left.payload_checksum == right.payload_checksum
        return canonical_sha256(
            {name: left.payload.get(name) for name in economic_fields}
        ) == canonical_sha256(
            {name: right.payload.get(name) for name in economic_fields}
        )

    def merge(self, incoming: Iterable[EventEnvelope]) -> ShadowCheckpointMerge:
        events = list(self.load())
        by_id = {event.event_id: event for event in events}
        by_deduplication_key = {
            event.deduplication_key: event
            for event in events
            if event.deduplication_key is not None
        }
        last_available = None if not events else events[-1].available_at
        added = 0
        suppressed = 0
        for event in incoming:
            self._validate_scope(event)
            prior = by_id.get(event.event_id)
            if prior is None and event.deduplication_key is not None:
                prior = by_deduplication_key.get(event.deduplication_key)
            if prior is not None:
                if not self._same_observation(prior, event):
                    raise ShadowEvidenceError("conflicting duplicate shadow event")
                suppressed += 1
                continue
            if last_available is not None and event.available_at < last_available:
                raise ShadowEvidenceError("new shadow event precedes the durable checkpoint")
            if len(events) >= self.max_events:
                raise ShadowEvidenceError("shadow event checkpoint bound reached")
            events.append(event)
            by_id[event.event_id] = event
            if event.deduplication_key is not None:
                by_deduplication_key[event.deduplication_key] = event
            last_available = event.available_at
            added += 1
        if added or not self.path.exists():
            _atomic_write(self.path, self._document(events))
        return ShadowCheckpointMerge(tuple(events), added, suppressed)

    @property
    def checksum(self) -> str | None:
        document = _load_canonical_document(self.path)
        return None if document is None else str(document["document_sha256"])


class ShadowDecisionJournal:
    """Atomic immutable-set journal; exact duplicates are idempotent on restart."""

    def __init__(self, path: Path, *, run_id: str) -> None:
        self.path = Path(path).resolve()
        self.run_id = require_identifier(run_id, "run_id")

    def load_documents(self) -> tuple[Mapping[str, object], ...]:
        document = _load_canonical_document(self.path)
        if document is None:
            return ()
        if (
            document.get("schema_version") != DECISION_JOURNAL_SCHEMA
            or document.get("run_id") != self.run_id
        ):
            raise ShadowEvidenceError("shadow decision journal scope/schema differs")
        decisions = document.get("decisions")
        if not isinstance(decisions, list) or document.get("decision_count") != len(decisions):
            raise ShadowEvidenceError("shadow decision journal count is invalid")
        if document.get("decisions_sha256") != canonical_sha256(decisions):
            raise ShadowEvidenceError("shadow decision journal content hash differs")
        unsigned = {key: value for key, value in document.items() if key != "document_sha256"}
        if document.get("document_sha256") != canonical_sha256(unsigned):
            raise ShadowEvidenceError("shadow decision journal document hash differs")
        seen: set[str] = set()
        for item in decisions:
            if not isinstance(item, dict):
                raise ShadowEvidenceError("shadow decision journal item must be an object")
            decision_id = item.get("decision_id")
            if not isinstance(decision_id, str) or decision_id in seen:
                raise ShadowEvidenceError("shadow decision journal ID is invalid or duplicate")
            if item.get("run_id") != self.run_id or item.get("active_order_authority") != "NO_TRADE":
                raise ShadowEvidenceError("shadow decision journal authority/scope differs")
            seen.add(decision_id)
        return tuple(decisions)

    def merge(self, decisions: Iterable[ShadowDecisionSnapshot]) -> Path:
        existing = list(self.load_documents())
        by_id = {str(item["decision_id"]): item for item in existing}
        for decision in decisions:
            if decision.run_id != self.run_id:
                raise ShadowEvidenceError("decision differs from journal run")
            item = decision.to_dict()
            prior = by_id.get(decision.decision_id)
            if prior is not None:
                if canonical_sha256(prior) != canonical_sha256(item):
                    raise ShadowEvidenceError("conflicting duplicate shadow decision")
                continue
            existing.append(item)
            by_id[decision.decision_id] = item
        unsigned = {
            "schema_version": DECISION_JOURNAL_SCHEMA,
            "run_id": self.run_id,
            "decision_count": len(existing),
            "no_trade_decision_count": sum(
                item.get("signal") == ShadowSignal.NO_TRADE.value for item in existing
            ),
            "decisions_sha256": canonical_sha256(existing),
            "decisions": existing,
        }
        return _atomic_write(
            self.path, {**unsigned, "document_sha256": canonical_sha256(unsigned)}
        )

    @property
    def checksum(self) -> str | None:
        document = _load_canonical_document(self.path)
        return None if document is None else str(document["document_sha256"])


@dataclass(frozen=True, slots=True)
class ConservativeShadowAssumptions:
    latency: timedelta = timedelta(seconds=1)
    slippage_bps_each_side: Decimal = Decimal("5")
    fee_bps_each_side: Decimal = Decimal("0")
    entry_fill_fraction: Decimal = Decimal("1")
    exit_fill_fraction: Decimal = Decimal("1")
    entry_disposition: HypotheticalDisposition | str = HypotheticalDisposition.FILLED
    exit_disposition: HypotheticalDisposition | str = HypotheticalDisposition.FILLED
    regular_hours_only: bool = True
    fractional_shares: bool = True
    fractional_quantity_step: Decimal = Decimal("0.000001")

    def __post_init__(self) -> None:
        if not timedelta(0) <= self.latency <= timedelta(minutes=5):
            raise ValueError("latency must be in [0, 5 minutes]")
        for name in ("slippage_bps_each_side", "fee_bps_each_side"):
            value = _decimal(getattr(self, name), name, nonnegative=True)
            object.__setattr__(self, name, value)
        for name in ("entry_fill_fraction", "exit_fill_fraction"):
            value = _decimal(getattr(self, name), name, nonnegative=True)
            if value > 1:
                raise ValueError(f"{name} must be in [0, 1]")
            object.__setattr__(self, name, value)
        entry = HypotheticalDisposition(self.entry_disposition)
        exit_value = HypotheticalDisposition(self.exit_disposition)
        object.__setattr__(self, "entry_disposition", entry)
        object.__setattr__(self, "exit_disposition", exit_value)
        if not self.regular_hours_only or not self.fractional_shares:
            raise ValueError("current shadow scoring requires RTH fractional-share assumptions")
        step = _decimal(
            self.fractional_quantity_step,
            "fractional_quantity_step",
            nonnegative=True,
        )
        if step <= 0:
            raise ValueError("fractional_quantity_step must be positive")
        object.__setattr__(self, "fractional_quantity_step", step)

        def validate_disposition(
            disposition: HypotheticalDisposition, fraction: Decimal, name: str
        ) -> None:
            if disposition is HypotheticalDisposition.NOT_APPLICABLE:
                raise ValueError(f"{name} disposition cannot be NOT_APPLICABLE")
            if disposition is HypotheticalDisposition.FILLED and fraction != 1:
                raise ValueError(f"{name} FILLED requires fill fraction 1")
            if disposition is HypotheticalDisposition.PARTIALLY_FILLED and not 0 < fraction < 1:
                raise ValueError(f"{name} PARTIALLY_FILLED requires fraction in (0, 1)")
            if disposition in {
                HypotheticalDisposition.UNFILLED,
                HypotheticalDisposition.REJECTED,
                HypotheticalDisposition.CANCELED,
            } and fraction != 0:
                raise ValueError(f"{name} non-fill disposition requires fraction 0")

        validate_disposition(entry, self.entry_fill_fraction, "entry")
        validate_disposition(exit_value, self.exit_fill_fraction, "exit")


@dataclass(frozen=True, slots=True)
class ShadowOutcomeScore:
    score_id: str
    entry_decision_id: str
    exit_decision_id: str
    symbol: str
    scored_at_utc: datetime
    entry_observation_id: str
    exit_observation_id: str
    entry_disposition: HypotheticalDisposition | str
    exit_disposition: HypotheticalDisposition | str
    filled_quantity: Decimal
    open_quantity: Decimal
    entry_fill_price: Decimal | None
    exit_fill_price: Decimal | None
    spread_cost: Decimal
    slippage_cost: Decimal
    fees: Decimal
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    terminal_status: str
    assumptions_sha256: str
    observed_event_journal_sha256: str
    entry_quote_witness_sha256: str
    exit_quote_witness_sha256: str
    quote_selection_policy: str
    fractional_quantity_step: Decimal
    market_session_sha256: str
    market_hours_verified: bool
    conservative: bool = True
    schema_version: str = OUTCOME_SCHEMA

    def __post_init__(self) -> None:
        for name in ("score_id", "entry_decision_id", "exit_decision_id", "entry_observation_id", "exit_observation_id"):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "scored_at_utc", require_utc(self.scored_at_utc, "scored_at_utc"))
        object.__setattr__(self, "entry_disposition", HypotheticalDisposition(self.entry_disposition))
        object.__setattr__(self, "exit_disposition", HypotheticalDisposition(self.exit_disposition))
        for name in (
            "filled_quantity",
            "open_quantity",
            "spread_cost",
            "slippage_cost",
            "fees",
            "fractional_quantity_step",
        ):
            object.__setattr__(self, name, _decimal(getattr(self, name), name, nonnegative=True))
        for name in ("entry_fill_price", "exit_fill_price", "gross_pnl", "net_pnl"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _decimal(value, name))
        if not self.conservative or not self.market_hours_verified or self.schema_version != OUTCOME_SCHEMA:
            raise ShadowEvidenceError("shadow outcome cannot claim unverified/nonconservative scoring")
        for name in (
            "observed_event_journal_sha256",
            "entry_quote_witness_sha256",
            "exit_quote_witness_sha256",
            "market_session_sha256",
        ):
            value = getattr(self, name)
            if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
                raise ShadowEvidenceError(f"{name} must be lowercase SHA-256")
        if self.quote_selection_policy != "first_eligible_after_latency_v1":
            raise ShadowEvidenceError("unknown shadow quote selection policy")
        if self.terminal_status == "CLOSED":
            if self.gross_pnl is None or self.net_pnl is None:
                raise ShadowEvidenceError("closed shadow outcome lacks economics")
            if self.net_pnl != self.gross_pnl - self.spread_cost - self.slippage_cost - self.fees:
                raise ShadowEvidenceError("shadow outcome cost reconciliation differs")


def _quote_prices(event: EventEnvelope) -> tuple[Decimal, Decimal, Decimal]:
    if event.event_type != "quote":
        raise ShadowEvidenceError("shadow outcome requires quote observations")
    bid = _decimal(event.payload.get("bid"), "bid")
    ask = _decimal(event.payload.get("ask"), "ask")
    if bid <= 0 or ask <= bid:
        raise ShadowEvidenceError("shadow outcome quote is invalid")
    return bid, ask, (bid + ask) / Decimal("2")


def score_shadow_round_trip(
    entry: ShadowDecisionSnapshot,
    exit_decision: ShadowDecisionSnapshot,
    *,
    observed_events: Sequence[EventEnvelope],
    assumptions: ConservativeShadowAssumptions,
    market_session: MarketSession,
) -> ShadowOutcomeScore:
    """Score the first eligible later quotes in one complete immutable journal."""

    if entry.signal is not ShadowSignal.ENTRY or exit_decision.signal is not ShadowSignal.EXIT:
        raise ShadowEvidenceError("round-trip scoring requires ENTRY then EXIT decisions")
    if entry.intended_order is None or exit_decision.intended_order is None:
        raise ShadowEvidenceError("round-trip decisions lack intended orders")
    if (
        entry.run_id != exit_decision.run_id
        or entry.session_id != exit_decision.session_id
        or entry.symbol != exit_decision.symbol
        or entry.provider != exit_decision.provider
        or entry.feed != exit_decision.feed
    ):
        raise ShadowEvidenceError("round-trip decision scope differs")
    if exit_decision.decided_at_utc <= entry.decided_at_utc:
        raise ShadowEvidenceError("exit decision must follow the entry decision")
    if (
        exit_decision.prior_entry_decision_id != entry.decision_id
        or exit_decision.prior_entry_event_id != entry.decision_event_id
    ):
        raise ShadowEvidenceError("exit decision does not own the selected entry")
    if not market_session.contains(entry.decided_at_utc) or not market_session.contains(
        exit_decision.decided_at_utc, include_close=True
    ):
        raise ShadowEvidenceError("decision falls outside the supplied market session")
    journal = tuple(observed_events)
    if not journal:
        raise ShadowEvidenceError("shadow scoring requires a complete event journal")
    last_available: datetime | None = None
    seen_ids: set[str] = set()
    seen_deduplication_keys: set[str] = set()
    for event in journal:
        event.verify_checksum()
        if (
            event.run_id != entry.run_id
            or event.session_id != entry.session_id
            or event.symbol != entry.symbol
            or event.provider != entry.provider
            or event.feed.value != entry.feed
        ):
            raise ShadowEvidenceError("scoring journal crosses decision scope")
        if event.event_id in seen_ids:
            raise ShadowEvidenceError("scoring journal contains duplicate event IDs")
        if (
            event.deduplication_key is None
            or event.deduplication_key in seen_deduplication_keys
        ):
            raise ShadowEvidenceError(
                "scoring journal lacks unique versioned deduplication keys"
            )
        if last_available is not None and event.available_at < last_available:
            raise ShadowEvidenceError("scoring journal is out of availability order")
        seen_ids.add(event.event_id)
        seen_deduplication_keys.add(event.deduplication_key)
        last_available = event.available_at
    by_id = {event.event_id: index for index, event in enumerate(journal)}
    try:
        entry_index = by_id[entry.decision_event_id]
        exit_index = by_id[exit_decision.decision_event_id]
    except KeyError as exc:
        raise ShadowEvidenceError("decision event is absent from the scoring journal") from exc
    if entry_index >= exit_index:
        raise ShadowEvidenceError("entry decision event must precede exit decision event")
    if journal[entry_index].checksum != entry.decision_event_sha256 or journal[exit_index].checksum != exit_decision.decision_event_sha256:
        raise ShadowEvidenceError("decision event checksum differs from scoring journal")

    def first_eligible_quote(
        decision: ShadowDecisionSnapshot,
        start_index: int,
        stop_index: int,
    ) -> tuple[int, EventEnvelope]:
        threshold = decision.decided_at_utc + assumptions.latency
        for index in range(start_index + 1, stop_index):
            event = journal[index]
            if event.event_type == "quote" and event.available_at >= threshold:
                return index, event
        raise ShadowEvidenceError("no eligible quote exists after assumed latency")

    entry_execution_index, entry_execution_quote = first_eligible_quote(
        entry, entry_index, exit_index + 1
    )
    exit_execution_index, exit_execution_quote = first_eligible_quote(
        exit_decision, exit_index, len(journal)
    )
    if entry_execution_index >= exit_index or exit_execution_index <= exit_index:
        raise ShadowEvidenceError("execution quote ordering is invalid")
    if not market_session.contains(
        entry_execution_quote.available_at
    ) or not market_session.contains(
        exit_execution_quote.available_at, include_close=True
    ):
        raise ShadowEvidenceError("execution observation falls outside the market session")
    entry_bid, entry_ask, entry_mid = _quote_prices(entry_execution_quote)
    exit_bid, exit_ask, exit_mid = _quote_prices(exit_execution_quote)
    slippage_rate = assumptions.slippage_bps_each_side / Decimal("10000")
    fee_rate = assumptions.fee_bps_each_side / Decimal("10000")

    entry_disposition = assumptions.entry_disposition
    exit_disposition = assumptions.exit_disposition
    no_entry = entry_disposition in {
        HypotheticalDisposition.REJECTED,
        HypotheticalDisposition.CANCELED,
        HypotheticalDisposition.UNFILLED,
    }
    if assumptions.entry_fill_fraction == 0:
        no_entry = True
        entry_disposition = HypotheticalDisposition.UNFILLED
    if no_entry:
        quantity = Decimal("0")
        entry_price = None
        exit_price = None
        open_quantity = Decimal("0")
        spread_cost = slippage_cost = fees = Decimal("0")
        gross_pnl = net_pnl = Decimal("0")
        terminal_status = "NO_POSITION"
        exit_disposition = HypotheticalDisposition.NOT_APPLICABLE
    else:
        entry_price = entry_ask * (Decimal("1") + slippage_rate)
        requested_quantity = (
            entry.intended_order.quantity
            if entry.intended_order.quantity is not None
            else entry.intended_order.notional / entry_price
        )
        raw_quantity = requested_quantity * assumptions.entry_fill_fraction
        quantity = (
            raw_quantity / assumptions.fractional_quantity_step
        ).to_integral_value(rounding=ROUND_DOWN) * assumptions.fractional_quantity_step
        if quantity <= 0:
            entry_disposition = HypotheticalDisposition.UNFILLED
            quantity = Decimal("0")
            entry_price = exit_price = None
            open_quantity = Decimal("0")
            spread_cost = slippage_cost = fees = Decimal("0")
            gross_pnl = net_pnl = Decimal("0")
            terminal_status = "NO_POSITION"
            exit_disposition = HypotheticalDisposition.NOT_APPLICABLE
        else:
            exit_failed = exit_disposition in {
                HypotheticalDisposition.REJECTED,
                HypotheticalDisposition.CANCELED,
                HypotheticalDisposition.UNFILLED,
            }
            exited_quantity = (
                Decimal("0")
                if exit_failed
                else (
                    quantity
                    * assumptions.exit_fill_fraction
                    / assumptions.fractional_quantity_step
                ).to_integral_value(rounding=ROUND_DOWN)
                * assumptions.fractional_quantity_step
            )
            exit_price = None if exit_failed else exit_bid * (Decimal("1") - slippage_rate)
            open_quantity = quantity - exited_quantity
            spread_cost = (entry_ask - entry_mid) * quantity
            slippage_cost = (entry_price - entry_ask) * quantity
            fees = entry_price * quantity * fee_rate
            if exit_price is not None:
                spread_cost += (exit_mid - exit_bid) * exited_quantity
                slippage_cost += (exit_bid - exit_price) * exited_quantity
                fees += exit_price * exited_quantity * fee_rate
            if open_quantity > 0:
                gross_pnl = net_pnl = None
                terminal_status = "OPEN_UNSCORABLE"
                if not exit_failed:
                    exit_disposition = HypotheticalDisposition.PARTIALLY_FILLED
            else:
                assert exit_price is not None
                gross_pnl = (exit_mid - entry_mid) * quantity
                net_pnl = gross_pnl - spread_cost - slippage_cost - fees
                terminal_status = "CLOSED"

    event_journal_sha256 = stable_journal_hash(journal)
    entry_witness_sha256 = canonical_sha256(
        [event.canonical_record() for event in journal[entry_index : entry_execution_index + 1]]
    )
    exit_witness_sha256 = canonical_sha256(
        [event.canonical_record() for event in journal[exit_index : exit_execution_index + 1]]
    )
    score_material = {
        "entry_decision_id": entry.decision_id,
        "exit_decision_id": exit_decision.decision_id,
        "entry_observation": entry_execution_quote.checksum,
        "exit_observation": exit_execution_quote.checksum,
        "observed_event_journal_sha256": event_journal_sha256,
        "entry_quote_witness_sha256": entry_witness_sha256,
        "exit_quote_witness_sha256": exit_witness_sha256,
        "market_session_sha256": market_session.checksum,
        "quote_selection_policy": "first_eligible_after_latency_v1",
        "assumptions": assumptions,
    }
    return ShadowOutcomeScore(
        score_id="shadow_score_" + canonical_sha256(score_material)[:32],
        entry_decision_id=entry.decision_id,
        exit_decision_id=exit_decision.decision_id,
        symbol=entry.symbol,
        scored_at_utc=exit_execution_quote.available_at,
        entry_observation_id=entry_execution_quote.event_id,
        exit_observation_id=exit_execution_quote.event_id,
        entry_disposition=entry_disposition,
        exit_disposition=exit_disposition,
        filled_quantity=quantity,
        open_quantity=open_quantity,
        entry_fill_price=entry_price,
        exit_fill_price=exit_price,
        spread_cost=spread_cost,
        slippage_cost=slippage_cost,
        fees=fees,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        terminal_status=terminal_status,
        assumptions_sha256=canonical_sha256(assumptions),
        observed_event_journal_sha256=event_journal_sha256,
        entry_quote_witness_sha256=entry_witness_sha256,
        exit_quote_witness_sha256=exit_witness_sha256,
        quote_selection_policy="first_eligible_after_latency_v1",
        fractional_quantity_step=assumptions.fractional_quantity_step,
        market_session_sha256=market_session.checksum,
        market_hours_verified=True,
    )


__all__ = [
    "ConservativeShadowAssumptions",
    "HypotheticalDisposition",
    "ShadowCheckpointMerge",
    "ShadowConfidenceStatus",
    "ShadowCounterfactualOrder",
    "ShadowDecisionJournal",
    "ShadowDecisionSnapshot",
    "ShadowEventCheckpoint",
    "ShadowEvidenceError",
    "ShadowInputReference",
    "ShadowOutcomeScore",
    "ShadowSignal",
    "build_shadow_counterfactual_order",
    "build_shadow_decision",
    "score_shadow_round_trip",
]
