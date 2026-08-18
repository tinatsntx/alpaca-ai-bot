"""Deterministic, owner-scoped autonomous Alpaca paper canary.

This module is deliberately an orchestration layer in front of the validated
``OrderExecutor``.  It neither constructs broker transports nor implements an
alternate submit/cancel path.  A production composition root must inject the
existing ``AlpacaPaperExecutionAdapter``, wrapped by ``OrderExecutor``, plus
the durable controller, store, and reconciler.

The canary admits only the frozen deterministic opening-range candidate.  It
applies a second immutable set of limits before asking the executor to persist
and submit.  All cleanup is exact-intent or fill-ledger scoped; there is no
account-wide cancellation or liquidation operation in this module.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
import hashlib
import hmac
import re
import secrets
import sqlite3
from threading import Lock
from typing import Callable, ContextManager, Iterable, Mapping, Protocol
from zoneinfo import ZoneInfo

from .autonomy import (
    AUTONOMOUS_CANARY_LIMITS,
    LIVE_MONEY_AUTHORITY,
    PAPER_HOST,
    POLICY_HASH,
    STRATEGY_ID,
    AutonomyController,
    AutonomyError,
    AutonomyState,
    AutonomyStatus,
)
from .config import get_risk_profile
from .broker import BrokerError
from .data import MarketBar, MarketQuote, canonical_json, canonical_sha256
from .domain import (
    TERMINAL_ORDER_STATES,
    OrderPurpose,
    OrderSide,
    OrderState,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    require_utc,
    stable_digest,
)
from .execution import ExecutionError, OrderExecutor, OwnershipViolation
from .percent_equity_risk import PercentEquityRiskDecision
from .reconciliation import (
    Reconciler,
    ReconciliationStatus,
    StartupReconciliationReport,
)
from .safety import PaperArmToken, RiskContext
from .storage import CoreStore, StorageError, StoredIntent
from .strategy import (
    REGISTERED_V1R2_STRATEGY_VERSION,
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    StrategyContext,
    StrategyEvaluation,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
FROZEN_STRATEGY_VERSION = "FROZEN_V1"
REGISTERED_STRATEGY_VERSIONS = frozenset(
    {FROZEN_STRATEGY_VERSION, REGISTERED_V1R2_STRATEGY_VERSION}
)
SESSION_EXIT_BUFFER = timedelta(minutes=5)
MAX_ORDER_NOTIONAL = Decimal("25")
MAX_GROSS_EXPOSURE = Decimal("25")
MAX_POSITIONS = 1
MAX_ROUND_TRIPS_PER_SESSION = 1
MAX_DAILY_LOSS = Decimal("5")
_MAX_AUTOMATIC_OWNER_CANCEL_PROOFS = 2
FROZEN_CANDIDATE_PROOF_SCHEMA = "frozen_v1_candidate_proof_v1"

_SAFE_EXCEPTION_CLASS_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")


def _sanitized_exception_class_name(error: BaseException) -> str:
    """Return only the exception class identifier, never message payloads."""

    name = type(error).__name__
    return name if _SAFE_EXCEPTION_CLASS_NAME.fullmatch(name) else "Exception"

_ACTIVE_STATES = frozenset(
    {
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
    }
)
_WORKING_ORDER_STATES = frozenset(
    {
        OrderState.SUBMITTING,
        OrderState.SUBMIT_UNKNOWN,
        OrderState.SUBMITTED,
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.CANCEL_PENDING,
        OrderState.REPLACED,
        OrderState.SUSPENDED,
    }
)
_OWNER_CANCELABLE_STATES = frozenset(
    {
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.REPLACED,
        OrderState.SUSPENDED,
    }
)
_BAD_RECONCILIATION_STATES = frozenset(
    {
        ReconciliationStatus.MISMATCH,
        ReconciliationStatus.AMBIGUOUS,
        ReconciliationStatus.ERROR,
    }
)


class CanaryError(RuntimeError):
    """Base error for deterministic canary composition and invariants."""


class CanaryUncertain(CanaryError):
    """Broker/local truth is uncertain and entry authority was revoked."""


class CanaryStatus(str, Enum):
    NO_TRADE = "NO_TRADE"
    IDEMPOTENT_EXISTING = "IDEMPOTENT_EXISTING"
    ENTRY_SUBMITTED = "ENTRY_SUBMITTED"
    ENTRY_WORKING = "ENTRY_WORKING"
    POSITION_OPEN = "POSITION_OPEN"
    EXIT_SUBMITTED = "EXIT_SUBMITTED"
    COMPLETE = "COMPLETE"
    RECONCILED = "RECONCILED"
    SAFE_DISABLED = "SAFE_DISABLED"
    BLOCKED_SAFE = "BLOCKED_SAFE"


@dataclass(frozen=True, slots=True)
class CanaryResult:
    status: CanaryStatus
    reason_codes: tuple[str, ...]
    run_id: str
    symbol: str | None = None
    intent_id: str | None = None
    client_order_id: str | None = None
    order_state: OrderState | None = None
    owned_quantity: Decimal = Decimal("0")
    broker_mutations: int = 0
    owner_action: Mapping[str, object] | None = None


@dataclass(frozen=True, slots=True)
class FrozenCandidateProof:
    """Process-local, content-addressed proof of one real Strategy V1 evaluation.

    The HMAC secret is never stored in this value.  A proof therefore cannot be
    manufactured by copying the public candidate fields, and it intentionally
    becomes unusable after a process restart.  Restart recovery consumes the
    already-persisted durable intent instead of issuing a second entry.
    """

    schema_version: str
    authority_id: str
    proof_id: str
    candidate_sha256: str
    evaluation_sha256: str
    specification_sha256: str
    manifest_byte_sha256: str | None
    strategy_config_sha256: str
    calendar_sha256: str
    session_sha256: str
    session_date: str
    opening_range_start_utc: datetime
    opening_range_end_utc: datetime
    signal_event_id: str
    signal_created_at_utc: datetime
    signal_expires_at_utc: datetime
    decision_event_id: str
    decision_event_available_at_utc: datetime
    quote_event_at_utc: datetime
    quote_bid: Decimal
    quote_ask: Decimal
    bar_sha256s: tuple[str, ...]
    quote_sha256: str
    source_event_ids: tuple[str, ...]
    issued_at_utc: datetime
    mac_sha256: str

    def __post_init__(self) -> None:
        for name in (
            "opening_range_start_utc",
            "opening_range_end_utc",
            "signal_created_at_utc",
            "signal_expires_at_utc",
            "decision_event_available_at_utc",
            "quote_event_at_utc",
            "issued_at_utc",
        ):
            object.__setattr__(self, name, require_utc(getattr(self, name), name))
        if self.schema_version != FROZEN_CANDIDATE_PROOF_SCHEMA:
            raise CanaryError("unknown frozen-candidate proof schema")
        if self.opening_range_end_utc - self.opening_range_start_utc != timedelta(
            minutes=30
        ):
            raise CanaryError("proof opening range is not frozen at 30 minutes")
        if self.signal_expires_at_utc - self.signal_created_at_utc != timedelta(
            minutes=5
        ):
            raise CanaryError("proof signal expiry is not frozen at five minutes")
        for name in (
            "candidate_sha256",
            "evaluation_sha256",
            "specification_sha256",
            "strategy_config_sha256",
            "calendar_sha256",
            "session_sha256",
            "quote_sha256",
            "mac_sha256",
        ):
            value = getattr(self, name)
            if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
                raise CanaryError(f"{name} must be lowercase SHA-256")
        if self.manifest_byte_sha256 is not None and (
            len(self.manifest_byte_sha256) != 64
            or any(
                character not in "0123456789abcdef"
                for character in self.manifest_byte_sha256
            )
        ):
            raise CanaryError("manifest_byte_sha256 must be lowercase SHA-256")
        if not self.bar_sha256s or not self.source_event_ids:
            raise CanaryError("proof requires complete source lineage")

    def unsigned_payload(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "authority_id": self.authority_id,
            "proof_id": self.proof_id,
            "candidate_sha256": self.candidate_sha256,
            "evaluation_sha256": self.evaluation_sha256,
            "specification_sha256": self.specification_sha256,
            "manifest_byte_sha256": self.manifest_byte_sha256,
            "strategy_config_sha256": self.strategy_config_sha256,
            "calendar_sha256": self.calendar_sha256,
            "session_sha256": self.session_sha256,
            "session_date": self.session_date,
            "opening_range_start_utc": self.opening_range_start_utc,
            "opening_range_end_utc": self.opening_range_end_utc,
            "signal_event_id": self.signal_event_id,
            "signal_created_at_utc": self.signal_created_at_utc,
            "signal_expires_at_utc": self.signal_expires_at_utc,
            "decision_event_id": self.decision_event_id,
            "decision_event_available_at_utc": self.decision_event_available_at_utc,
            "quote_event_at_utc": self.quote_event_at_utc,
            "quote_bid": self.quote_bid,
            "quote_ask": self.quote_ask,
            "bar_sha256s": self.bar_sha256s,
            "quote_sha256": self.quote_sha256,
            "source_event_ids": self.source_event_ids,
            "issued_at_utc": self.issued_at_utc,
        }


class FrozenV1CandidateAuthority:
    """Evaluate the exact frozen strategy and issue single-use HMAC proofs."""

    def __init__(
        self,
        strategy: OpeningRangeMomentumStrategy,
        *,
        specification_sha256: str,
        manifest_byte_sha256: str | None = None,
        secret: bytes | None = None,
    ) -> None:
        if type(strategy) is not OpeningRangeMomentumStrategy:
            raise CanaryError("candidate authority requires the exact Strategy V1 class")
        self._require_frozen_config(strategy.config)
        self._require_sha256(specification_sha256, "specification_sha256")
        if manifest_byte_sha256 is not None:
            self._require_sha256(manifest_byte_sha256, "manifest_byte_sha256")
        key = secret if secret is not None else secrets.token_bytes(32)
        if not isinstance(key, bytes) or len(key) < 32:
            raise CanaryError("candidate proof HMAC secret must contain at least 32 bytes")
        self.strategy = strategy
        self.specification_sha256 = specification_sha256
        self.manifest_byte_sha256 = manifest_byte_sha256
        self._key = bytes(key)
        self.authority_id = "candidate_authority_" + secrets.token_hex(16)
        self._consumed: set[str] = set()
        self._lock = Lock()

    @staticmethod
    def _require_frozen_config(config: OpeningRangeConfig) -> None:
        if (
            config.strategy_id != STRATEGY_ID
            or config.strategy_version not in REGISTERED_STRATEGY_VERSIONS
            or config.opening_range != timedelta(minutes=30)
            or config.signal_expiry != timedelta(minutes=5)
            or config.bar_interval != timedelta(minutes=1)
        ):
            raise CanaryError(
                "candidate authority requires an exact registered Strategy V1 config"
            )

    @staticmethod
    def _require_sha256(value: str, field_name: str) -> None:
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
        ):
            raise CanaryError(f"{field_name} must be lowercase SHA-256")

    def _mac(self, payload: dict[str, object]) -> str:
        return hmac.new(
            self._key,
            canonical_json(payload).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def evaluate_and_issue(
        self,
        *,
        context: StrategyContext,
        symbol: str,
        bars: Iterable[MarketBar],
        quote: MarketQuote,
        decision_event_id: str,
        decision_event_available_at: datetime,
        as_of_utc: datetime,
    ) -> tuple[StrategyEvaluation, FrozenCandidateProof | None]:
        """Run the actual strategy; only its executable result receives a proof."""

        self._require_frozen_config(self.strategy.config)
        ordered = tuple(bars)
        decision_at = require_utc(
            decision_event_available_at, "decision_event_available_at"
        )
        as_of = require_utc(as_of_utc, "as_of_utc")
        evaluation = self.strategy.evaluate(
            context=context,
            symbol=symbol,
            bars=ordered,
            quote=quote,
            decision_event_id=decision_event_id,
            decision_event_available_at=decision_at,
            as_of_utc=as_of,
        )
        candidate = evaluation.candidate
        if candidate is None:
            return evaluation, None
        if (
            evaluation.signal_event_id is None
            or evaluation.signal_created_at_utc is None
            or evaluation.signal_expires_at_utc is None
        ):
            raise CanaryError("executable Strategy V1 evaluation lacks signal timing")
        session = self.strategy.calendar.require_open(decision_at)
        opening_end = session.open_utc + self.strategy.config.opening_range
        proof_id = "candidate_proof_" + secrets.token_hex(16)
        fields: dict[str, object] = {
            "schema_version": FROZEN_CANDIDATE_PROOF_SCHEMA,
            "authority_id": self.authority_id,
            "proof_id": proof_id,
            "candidate_sha256": canonical_sha256(candidate),
            "evaluation_sha256": canonical_sha256(evaluation),
            "specification_sha256": self.specification_sha256,
            "manifest_byte_sha256": self.manifest_byte_sha256,
            "strategy_config_sha256": canonical_sha256(self.strategy.config),
            "calendar_sha256": self.strategy.calendar.checksum,
            "session_sha256": session.checksum,
            "session_date": session.session_date.isoformat(),
            "opening_range_start_utc": session.open_utc,
            "opening_range_end_utc": opening_end,
            "signal_event_id": evaluation.signal_event_id,
            "signal_created_at_utc": evaluation.signal_created_at_utc,
            "signal_expires_at_utc": evaluation.signal_expires_at_utc,
            "decision_event_id": decision_event_id,
            "decision_event_available_at_utc": decision_at,
            "quote_event_at_utc": quote.event_at,
            "quote_bid": quote.bid,
            "quote_ask": quote.ask,
            "bar_sha256s": tuple(bar.checksum for bar in ordered),
            "quote_sha256": quote.checksum,
            "source_event_ids": candidate.source_event_ids,
            "issued_at_utc": as_of,
        }
        proof = FrozenCandidateProof(
            **fields,
            mac_sha256=self._mac(fields),
        )
        return evaluation, proof

    def verify_and_consume(
        self,
        proof: FrozenCandidateProof | None,
        candidate: TradeCandidate,
        context: RiskContext,
    ) -> tuple[str, ...]:
        """Verify provenance atomically and consume the proof exactly once."""

        if not isinstance(proof, FrozenCandidateProof):
            return ("FROZEN_CANDIDATE_PROOF_MISSING",)
        reasons: list[str] = []
        try:
            self._require_frozen_config(self.strategy.config)
        except CanaryError:
            reasons.append("FROZEN_STRATEGY_CONFIG_MISMATCH")
        if proof.authority_id != self.authority_id:
            reasons.append("FROZEN_CANDIDATE_PROOF_AUTHORITY_MISMATCH")
        if not hmac.compare_digest(proof.mac_sha256, self._mac(proof.unsigned_payload())):
            reasons.append("FROZEN_CANDIDATE_PROOF_MAC_INVALID")
        if proof.strategy_config_sha256 != canonical_sha256(self.strategy.config):
            reasons.append("FROZEN_STRATEGY_CONFIG_HASH_MISMATCH")
        if proof.specification_sha256 != self.specification_sha256:
            reasons.append("FROZEN_SPECIFICATION_HASH_MISMATCH")
        if proof.manifest_byte_sha256 != self.manifest_byte_sha256:
            reasons.append("FROZEN_MANIFEST_BYTE_HASH_MISMATCH")
        if proof.calendar_sha256 != self.strategy.calendar.checksum:
            reasons.append("OFFICIAL_CALENDAR_HASH_MISMATCH")
        if proof.candidate_sha256 != canonical_sha256(candidate):
            reasons.append("FROZEN_CANDIDATE_CONTENT_MISMATCH")
        if candidate.source_event_ids != proof.source_event_ids:
            reasons.append("FROZEN_CANDIDATE_LINEAGE_MISMATCH")
        if candidate.run_id != context.run_id:
            reasons.append("FROZEN_CANDIDATE_RUN_MISMATCH")
        if candidate.observed_at_utc != proof.signal_created_at_utc:
            reasons.append("FROZEN_SIGNAL_TIMESTAMP_MISMATCH")
        if candidate.available_at_utc != proof.decision_event_available_at_utc:
            reasons.append("FROZEN_DECISION_TIMESTAMP_MISMATCH")
        if context.quote_bid != proof.quote_bid or context.quote_ask != proof.quote_ask:
            reasons.append("FROZEN_DECISION_QUOTE_MISMATCH")
        if context.quote_observed_at_utc != proof.quote_event_at_utc:
            reasons.append("FROZEN_DECISION_QUOTE_TIMESTAMP_MISMATCH")
        if (
            context.now_utc < proof.decision_event_available_at_utc
            or context.now_utc >= proof.signal_expires_at_utc
        ):
            reasons.append("FROZEN_CANDIDATE_PROOF_EXPIRED_OR_EARLY")
        if proof.issued_at_utc > context.now_utc:
            reasons.append("FROZEN_CANDIDATE_PROOF_NOT_YET_ISSUED")
        try:
            session = self.strategy.calendar.require_session(
                proof.opening_range_start_utc.astimezone(NEW_YORK).date()
            )
            if (
                session.checksum != proof.session_sha256
                or session.session_date.isoformat() != proof.session_date
                or session.open_utc != proof.opening_range_start_utc
                or session.open_utc + timedelta(minutes=30)
                != proof.opening_range_end_utc
            ):
                reasons.append("FROZEN_SESSION_BOUNDARY_MISMATCH")
        except ValueError:
            reasons.append("FROZEN_SESSION_BOUNDARY_MISMATCH")
        if reasons:
            return tuple(dict.fromkeys(reasons))
        with self._lock:
            if proof.proof_id in self._consumed:
                return ("FROZEN_CANDIDATE_PROOF_REPLAYED",)
            self._consumed.add(proof.proof_id)
        return ()


class _AutonomyStatusProvider(Protocol):
    def status(self) -> AutonomyStatus: ...

    def trip_safety(
        self, *, reason_code: str, facts: dict[str, object]
    ) -> AutonomyStatus: ...

    def transition(
        self,
        target: AutonomyState | str,
        *,
        facts: dict[str, object],
        reason_code: str,
    ) -> AutonomyStatus: ...


def _session_key(value: datetime) -> str:
    return require_utc(value, "session timestamp").astimezone(NEW_YORK).date().isoformat()


class AutonomousPaperCanary:
    """Run one frozen-strategy, tiny, long-only autonomous paper lifecycle."""

    def __init__(
        self,
        *,
        controller: AutonomyController | _AutonomyStatusProvider,
        store: CoreStore,
        executor: OrderExecutor,
        reconciler: Reconciler,
        candidate_authority: FrozenV1CandidateAuthority,
        session_exit_buffer: timedelta = SESSION_EXIT_BUFFER,
        legacy_fixed_entry_test_only: bool = False,
    ) -> None:
        if executor.store is not store or reconciler.store is not store:
            raise CanaryError("executor, reconciler, and canary must share one durable store")
        if executor.reconciler is not reconciler:
            raise CanaryError("executor must use the injected startup reconciler")
        if session_exit_buffer <= timedelta(0) or session_exit_buffer > timedelta(minutes=15):
            raise CanaryError("session exit buffer must be positive and at most 15 minutes")
        self.controller = controller
        self.store = store
        self.executor = executor
        self.reconciler = reconciler
        if not isinstance(candidate_authority, FrozenV1CandidateAuthority):
            raise CanaryError("a frozen Strategy V1 candidate authority is required")
        self.candidate_authority = candidate_authority
        self.session_exit_buffer = session_exit_buffer
        if not isinstance(legacy_fixed_entry_test_only, bool):
            raise TypeError("legacy_fixed_entry_test_only must be boolean")
        self.legacy_fixed_entry_test_only = legacy_fixed_entry_test_only

    # ---- public lifecycle -------------------------------------------------

    def start_entry(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        *,
        candidate_proof: FrozenCandidateProof | None = None,
    ) -> CanaryResult:
        """Persist and submit at most one exact frozen-strategy paper entry."""

        proof_reasons = self.candidate_authority.verify_and_consume(
            candidate_proof,
            candidate,
            context,
        )
        if proof_reasons:
            self._audit_no_trade(candidate, context.now_utc, proof_reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                proof_reasons,
                candidate.run_id,
                candidate.symbol,
            )

        reasons = self._entry_rejection_reasons(candidate, context)
        if reasons:
            critical = next(
                (
                    reason
                    for reason in reasons
                    if reason
                    in {
                        "AUTONOMY_POLICY_HASH_MISMATCH",
                        "LIVE_MONEY_PROHIBITION_MISSING",
                        "PAPER_EXECUTOR_POLICY_MISMATCH",
                    }
                ),
                None,
            )
            if critical is not None:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    critical,
                )
            self._audit_no_trade(candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                candidate.run_id,
                candidate.symbol,
            )

        existing = self._entry_for_candidate(candidate)
        if existing is not None:
            reconciliation = self.reconciler.reconcile_intent(existing.intent.intent_id)
            if reconciliation.status in _BAD_RECONCILIATION_STATES:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    "EXISTING_ENTRY_RECONCILIATION_FAILED",
                )
            refreshed = self.store.get_intent(existing.intent.intent_id) or existing
            return self._stored_result(
                CanaryStatus.IDEMPOTENT_EXISTING,
                refreshed,
                ("SAME_DURABLE_CANDIDATE",),
            )

        if self._another_session_entry_exists(candidate):
            reasons = ("SESSION_CANDIDATE_ALREADY_CONSUMED",)
            self._audit_no_trade(candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                candidate.run_id,
                candidate.symbol,
            )

        bounded = self._bounded_context(candidate, context)
        limit_reasons = self._limit_rejection_reasons(candidate, bounded)
        if limit_reasons:
            self._audit_no_trade(candidate, context.now_utc, limit_reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                limit_reasons,
                candidate.run_id,
                candidate.symbol,
            )

        try:
            decision, intent = self.executor.approve_and_persist(
                candidate,
                bounded,
                arm_token,
            )
        except (ExecutionError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "ENTRY_PERSISTENCE_UNCERTAIN",
                error=exc,
            )
        if intent is None:
            reasons = tuple(decision.reason_codes) or ("RISK_REJECTED",)
            self._audit_no_trade(candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                candidate.run_id,
                candidate.symbol,
            )

        # This check occurs after durable persistence but before the sole
        # submit authority receives the intent.  Any impossible policy drift
        # therefore stops with zero broker writes.
        persisted_notional = self._intent_notional(intent.notional, intent.quantity, bounded)
        if persisted_notional > MAX_ORDER_NOTIONAL:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "PERSISTED_ORDER_EXCEEDS_CANARY_CAP",
            )

        try:
            submission = self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=bounded,
                arm_token=arm_token,
            )
        except (ExecutionError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "ENTRY_SUBMISSION_UNCERTAIN",
                error=exc,
            )
        self.store.append_audit(
            "autonomous_canary_entry_dispatched",
            candidate.run_id,
            {
                "intent_id": intent.intent_id,
                "client_order_id": intent.client_order_id,
                "strategy_id": STRATEGY_ID,
                "maximum_order_notional": MAX_ORDER_NOTIONAL,
                "broker_state": submission.stored.state.value,
            },
            occurred_at_utc=context.now_utc,
        )
        return self._stored_result(
            CanaryStatus.ENTRY_SUBMITTED,
            submission.stored,
            ("DURABLE_INTENT_SUBMITTED",),
            broker_mutations=1 if submission.broker_order is not None else 0,
        )

    def _start_verified_percentage_entry(
        self,
        original_candidate: TradeCandidate,
        sized_candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        *,
        percentage_decision: PercentEquityRiskDecision,
        percentage_authority: dict[str, object],
        controller_revision: int,
        entry_execution_fence: Callable[[], ContextManager[int]],
    ) -> CanaryResult:
        """Consume a durable V8 authority after the source proof was verified.

        Only :class:`ProductionCanaryStack` calls this boundary.  It verifies
        and consumes the frozen Strategy V1 proof against ``original_candidate``
        before constructing the separately sized candidate and registering the
        one-use percentage authority.
        """

        if (
            original_candidate.stable_id != sized_candidate.stable_id
            or original_candidate.run_id != sized_candidate.run_id
            or original_candidate.symbol != sized_candidate.symbol
            or original_candidate.base_quantity is not None
            or sized_candidate.base_notional is not None
            or sized_candidate.base_quantity != percentage_decision.approved_quantity
        ):
            return self._uncertain_result(
                original_candidate.run_id,
                original_candidate.symbol,
                "PERCENTAGE_SIZED_CANDIDATE_BINDING_INVALID",
            )
        reasons = self._entry_rejection_reasons(
            sized_candidate,
            context,
            percentage_authority=True,
        )
        if reasons:
            critical = next(
                (
                    reason
                    for reason in reasons
                    if reason
                    in {
                        "AUTONOMY_POLICY_HASH_MISMATCH",
                        "LIVE_MONEY_PROHIBITION_MISSING",
                        "PAPER_EXECUTOR_POLICY_MISMATCH",
                    }
                ),
                None,
            )
            if critical is not None:
                return self._uncertain_result(
                    original_candidate.run_id,
                    original_candidate.symbol,
                    critical,
                )
            self._audit_no_trade(original_candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                original_candidate.run_id,
                original_candidate.symbol,
            )
        existing = self._entry_for_candidate(original_candidate)
        if existing is not None:
            reconciliation = self.reconciler.reconcile_intent(existing.intent.intent_id)
            if reconciliation.status in _BAD_RECONCILIATION_STATES:
                return self._uncertain_result(
                    original_candidate.run_id,
                    original_candidate.symbol,
                    "EXISTING_ENTRY_RECONCILIATION_FAILED",
                )
            refreshed = self.store.get_intent(existing.intent.intent_id) or existing
            return self._stored_result(
                CanaryStatus.IDEMPOTENT_EXISTING,
                refreshed,
                ("SAME_DURABLE_PERCENTAGE_CANDIDATE",),
            )
        if self._another_session_entry_exists(original_candidate):
            reasons = ("SESSION_CANDIDATE_ALREADY_CONSUMED",)
            self._audit_no_trade(original_candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                original_candidate.run_id,
                original_candidate.symbol,
            )
        sink_failure_reason = "PERCENTAGE_ENTRY_PERSISTENCE_UNCERTAIN"
        intent = None
        try:
            decision, intent = self.executor.approve_percentage_and_persist(
                sized_candidate,
                context,
                arm_token,
                percentage_decision=percentage_decision,
                percentage_authority=percentage_authority,
                controller_revision=controller_revision,
                entry_execution_fence=entry_execution_fence,
            )
            if intent is not None:
                sink_failure_reason = "PERCENTAGE_ENTRY_SUBMISSION_UNCERTAIN"
                submission = self.executor.submit_intent(
                    intent.intent_id,
                    dispatch_context=context,
                    arm_token=arm_token,
                    controller_revision=controller_revision,
                    entry_execution_fence=entry_execution_fence,
                )
        except (AutonomyError, sqlite3.Error) as exc:
            if intent is not None:
                try:
                    self.executor.retire_unsubmitted_revoked_entry(intent.intent_id)
                except (ExecutionError, StorageError, ValueError):
                    pass
            return self._uncertain_result(
                original_candidate.run_id,
                original_candidate.symbol,
                "PERCENTAGE_ENTRY_AUTHORITY_REVOKED",
                error=exc,
            )
        except (ExecutionError, StorageError, ValueError) as exc:
            if intent is not None:
                try:
                    self.executor.retire_unsubmitted_revoked_entry(intent.intent_id)
                except (ExecutionError, StorageError, ValueError):
                    pass
            return self._uncertain_result(
                original_candidate.run_id,
                original_candidate.symbol,
                sink_failure_reason,
                error=exc,
            )
        if intent is None:
            reasons = tuple(decision.reason_codes) or (
                "PERCENTAGE_EXECUTION_GATE_REJECTED",
            )
            self._audit_no_trade(original_candidate, context.now_utc, reasons)
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                reasons,
                original_candidate.run_id,
                original_candidate.symbol,
            )
        self.store.append_audit(
            "autonomous_percentage_entry_dispatched",
            original_candidate.run_id,
            {
                "intent_id": intent.intent_id,
                "client_order_id": intent.client_order_id,
                "strategy_id": STRATEGY_ID,
                "authority_sha256": percentage_authority["authority_sha256"],
                "decision_sha256": percentage_decision.decision_sha256,
                "approved_quantity": percentage_decision.approved_quantity,
                "broker_state": submission.stored.state.value,
            },
            occurred_at_utc=context.now_utc,
        )
        return self._stored_result(
            CanaryStatus.ENTRY_SUBMITTED,
            submission.stored,
            ("DURABLE_PERCENTAGE_INTENT_SUBMITTED",),
            broker_mutations=1 if submission.broker_order is not None else 0,
        )

    def synchronize_run(self, run_id: str) -> CanaryResult:
        """Apply broker acknowledgement/fill/cancel/reject state by exact ID."""

        try:
            self._require_paper_endpoint()
            results = self.reconciler.reconcile_run(run_id)
        except (ExecutionError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "RUN_RECONCILIATION_ERROR",
                error=exc,
            )
        bad = tuple(result for result in results if result.status in _BAD_RECONCILIATION_STATES)
        if bad:
            return self._uncertain_result(
                run_id,
                None,
                "RUN_RECONCILIATION_MISMATCH",
            )
        intents = self.store.list_intents(run_id=run_id)
        owned = sum(
            (
                self.store.owned_quantity(run_id, symbol)
                for symbol in {stored.intent.symbol for stored in intents}
            ),
            Decimal("0"),
        )
        state = intents[-1].state if intents else None
        status = CanaryStatus.COMPLETE if intents and owned == 0 and all(
            item.state in TERMINAL_ORDER_STATES for item in intents
        ) else CanaryStatus.RECONCILED
        return CanaryResult(
            status,
            ("BROKER_AND_LEDGER_RECONCILED",),
            run_id,
            intents[-1].intent.symbol if intents else None,
            intents[-1].intent.intent_id if intents else None,
            intents[-1].intent.client_order_id if intents else None,
            state,
            owned,
        )

    def manage_position(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        *,
        session_close_utc: datetime,
    ) -> CanaryResult:
        """Reconcile and enforce stop, target, time, or RTH-cutoff exit."""

        authority = self._authority_rejection_reasons(
            percentage_authority=self._run_has_percentage_authority(candidate.run_id)
        )
        if authority:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                authority,
                candidate.run_id,
                candidate.symbol,
            )
        try:
            session_close = require_utc(session_close_utc, "session_close_utc")
        except (TypeError, ValueError):
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "SESSION_CLOSE_INVALID",
            )
        if _session_key(session_close - timedelta(microseconds=1)) != _session_key(
            candidate.available_at_utc
        ):
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "SESSION_BOUNDARY_MISMATCH",
            )

        synced = self.synchronize_run(candidate.run_id)
        if synced.status is CanaryStatus.BLOCKED_SAFE:
            return synced
        entry = self._entry_for_candidate(candidate)
        if entry is None:
            return CanaryResult(
                CanaryStatus.NO_TRADE,
                ("DURABLE_ENTRY_NOT_FOUND",),
                candidate.run_id,
                candidate.symbol,
            )
        owned = self.store.owned_quantity(candidate.run_id, candidate.symbol)
        if owned <= 0:
            status = (
                CanaryStatus.COMPLETE
                if entry.state in TERMINAL_ORDER_STATES
                else CanaryStatus.ENTRY_WORKING
            )
            return self._stored_result(
                status,
                entry,
                ("NO_OWNED_POSITION",),
                owned_quantity=Decimal("0"),
            )

        market_reasons = self._market_data_rejection_reasons(
            context, risk_reduction_exit=True
        )
        if market_reasons:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "OWNED_POSITION_DATA_UNCERTAIN",
            )
        if context.now_utc >= session_close or not context.market_open or not context.regular_hours:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "OWNED_POSITION_OUTSIDE_EXIT_WINDOW",
            )

        trigger = self._exit_trigger(candidate, context, session_close)
        if trigger is None:
            return self._stored_result(
                CanaryStatus.POSITION_OPEN,
                entry,
                ("FIXED_EXIT_NOT_TRIGGERED",),
                owned_quantity=owned,
            )

        existing_exit = self._existing_exit(candidate.run_id, candidate.symbol)
        if existing_exit is not None:
            result = self.reconciler.reconcile_intent(existing_exit.intent.intent_id)
            if result.status in _BAD_RECONCILIATION_STATES:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    "EXIT_RECONCILIATION_FAILED",
                )
            refreshed = self.store.get_intent(existing_exit.intent.intent_id) or existing_exit
            owned = self.store.owned_quantity(candidate.run_id, candidate.symbol)
            if refreshed.state in _WORKING_ORDER_STATES:
                return self._stored_result(
                    CanaryStatus.IDEMPOTENT_EXISTING,
                    refreshed,
                    ("EXIT_ALREADY_DURABLE", trigger),
                    owned_quantity=owned,
                )
            if refreshed.state is OrderState.FILLED and owned <= 0:
                return self._stored_result(
                    CanaryStatus.COMPLETE,
                    refreshed,
                    ("OWNER_SCOPED_EXIT_FILLED",),
                    owned_quantity=Decimal("0"),
                )
            if refreshed.state is not OrderState.FILLED:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    "TERMINAL_EXIT_LEFT_OWNED_QUANTITY",
                )
            # A $25 order cap can require a second exact-owner exit after a
            # favorable price move.  The first fill is terminal and the
            # remaining ledger quantity produces a different deterministic
            # candidate ID; each individual exit stays within $25.

        broker_mutations = 0
        if entry.state in _WORKING_ORDER_STATES:
            try:
                self.executor.cancel_owned_order(
                    entry.intent.client_order_id,
                    run_id=candidate.run_id,
                )
                broker_mutations += 1
                result = self.reconciler.reconcile_intent(entry.intent.intent_id)
            except (BrokerError, ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    "PARTIAL_ENTRY_CANCEL_UNCERTAIN",
                    error=exc,
                )
            if result.status in _BAD_RECONCILIATION_STATES:
                return self._uncertain_result(
                    candidate.run_id,
                    candidate.symbol,
                    "PARTIAL_ENTRY_CANCEL_MISMATCH",
                )
            owned = self.store.owned_quantity(candidate.run_id, candidate.symbol)
            if owned <= 0:
                return self._stored_result(
                    CanaryStatus.COMPLETE,
                    self.store.get_intent(entry.intent.intent_id) or entry,
                    ("PARTIAL_ENTRY_CANCELED_WITHOUT_FILL",),
                    broker_mutations=broker_mutations,
                )

        bounded = self._bounded_context(candidate, context, owned_quantity=owned)
        exit_candidate = self._build_exit_candidate(candidate, bounded.now_utc, owned, trigger)
        try:
            submission = self.executor.close_owned_quantity(
                exit_candidate,
                bounded,
                arm_token,
            )
        except (
            BrokerError,
            ExecutionError,
            OwnershipViolation,
            StorageError,
            ValueError,
        ) as exc:
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "OWNER_SCOPED_EXIT_UNCERTAIN",
                error=exc,
            )
        submission_confirmed = (
            submission.broker_order is not None
            or submission.stored.state is not OrderState.SUBMIT_UNKNOWN
        )
        broker_mutations += int(submission_confirmed)
        if (
            submission.broker_order is None
            and submission.stored.state is OrderState.SUBMIT_UNKNOWN
        ):
            return self._uncertain_result(
                candidate.run_id,
                candidate.symbol,
                "OWNER_SCOPED_EXIT_OUTCOME_UNKNOWN",
                broker_mutations=broker_mutations,
            )
        self.store.append_audit(
            "autonomous_canary_exit_dispatched",
            candidate.run_id,
            {
                "intent_id": submission.stored.intent.intent_id,
                "client_order_id": submission.stored.intent.client_order_id,
                "trigger": trigger,
                "quantity": owned,
            },
            occurred_at_utc=bounded.now_utc,
        )
        return self._stored_result(
            CanaryStatus.EXIT_SUBMITTED,
            submission.stored,
            (trigger, "OWNER_SCOPED_EXIT_SUBMITTED"),
            owned_quantity=owned,
            broker_mutations=broker_mutations,
        )

    def startup_reconcile(
        self,
        *,
        run_id: str,
        expected_account_id: str,
        dedicated_account: bool,
    ) -> tuple[CanaryResult, StartupReconciliationReport]:
        """Recover durable order/fill truth after process restart, read-only."""

        try:
            self._require_paper_endpoint()
            report = self.reconciler.startup_reconcile(
                run_id=run_id,
                expected_account_id=expected_account_id,
                dedicated_account=dedicated_account,
            )
        except (ExecutionError, StorageError, ValueError) as exc:
            result = self._uncertain_result(
                run_id,
                None,
                "STARTUP_RECONCILIATION_ERROR",
                error=exc,
            )
            empty = StartupReconciliationReport(
                run_id, False, False, 0, 0, (), ("startup_reconciliation_error",)
            )
            return result, empty
        if not report.ok:
            return (
                self._uncertain_result(
                    run_id,
                    None,
                    "STARTUP_OWNERSHIP_OR_STATE_CONFLICT",
                ),
                report,
            )
        intents = self.store.list_intents(run_id=run_id)
        owned = sum(
            (
                self.store.owned_quantity(run_id, symbol)
                for symbol in {item.intent.symbol for item in intents}
            ),
            Decimal("0"),
        )
        return (
            CanaryResult(
                CanaryStatus.RECONCILED,
                ("STARTUP_RECONCILIATION_MATCHED",),
                run_id,
                intents[-1].intent.symbol if intents else None,
                intents[-1].intent.intent_id if intents else None,
                intents[-1].intent.client_order_id if intents else None,
                intents[-1].state if intents else None,
                owned,
                0,
            ),
            report,
        )

    def recover_failure(
        self,
        *,
        run_id: str,
        expected_account_id: str,
        dedicated_account: bool,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        candidate: TradeCandidate | None = None,
    ) -> CanaryResult:
        """Run exact-owner failure cleanup, including while execution is frozen.

        The method is restart-safe: each invocation first reconstructs broker
        and fill-ledger truth.  It never cancels an order absent from this
        run's durable ownership ledger, never closes more than the ledger-owned
        quantity, and leaves the controller in the owner-cleanup state until a
        subsequent reconciliation proves both broker and ledger flat.
        """

        if context.run_id != run_id:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("RECOVERY_CONTEXT_RUN_MISMATCH",),
                run_id,
            )
        try:
            self._require_paper_endpoint()
            self._require_exact_canary_config()
        except (ExecutionError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "FAILURE_RECOVERY_RECONCILIATION_ERROR",
                error=exc,
            )

        controller_unavailable = False
        status = None
        try:
            status = self.controller.status()
            if status.state in _ACTIVE_STATES:
                status = self.controller.trip_safety(
                    reason_code="AUTONOMOUS_CANARY_RECOVERY_REQUESTED",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            if status.state is AutonomyState.NO_NEW_ENTRIES:
                status = self.controller.transition(
                    AutonomyState.RECONCILE,
                    facts={"new_entries_disabled": True, "reconciliation_started": True},
                    reason_code="AUTONOMOUS_CANARY_RECONCILE",
                )
            if status.state not in {
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                AutonomyState.SAFE_DISABLED_STATE,
            }:
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("FAILURE_RECOVERY_STATE_REQUIRED",),
                    run_id,
                )
        except Exception:
            # Losing controller read/transition authority removes every entry
            # right, but it must not strand locally proven owned exposure.
            controller_unavailable = True
            status = None

        mutations = 0

        # A protected submit reservation whose sole proof expired without
        # consumption proves the SDK boundary was not reached.  Retire that
        # exact broker-absent intent before general reconciliation, which
        # correctly treats every other SUBMITTING shape as potentially live.
        for item in tuple(
            entry
            for entry in self.store.list_intents(run_id=run_id)
            if entry.intent.purpose is OrderPurpose.ENTRY
            and entry.state is OrderState.SUBMITTING
        ):
            binding = item.approval_snapshot.get("percentage_execution_authority")
            controller_revision = (
                binding.get("controller_revision")
                if isinstance(binding, Mapping)
                else None
            )
            proof = self.store._latest_dispatch_proof_status(
                item.intent.intent_id,
                action="submit",
            )
            now = require_utc(self.executor.clock(), "recovery clock")
            safely_unconsumed = bool(
                isinstance(controller_revision, int)
                and not isinstance(controller_revision, bool)
                and item.submission_attempts == 1
                and item.broker_order_id is None
                and proof is not None
                and proof["proof_count"] == 1
                and proof["consumed_at_utc"] is None
                and proof["expires_at_utc"] <= now
            )
            if not safely_unconsumed:
                continue
            try:
                self.executor.retire_unconsumed_entry_dispatch(
                    item.intent.intent_id
                )
            except (BrokerError, ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "ENTRY_DISPATCH_RESERVATION_RECOVERY_UNCERTAIN",
                    error=exc,
                )

        # An emergency owner EXIT may reserve a proof and then fail locally
        # before the final SDK boundary (for example, lease expiry while the
        # concrete adapter waits on CoreStore).  Exact broker absence plus the
        # sole expired unconsumed proof permits retirement and construction of
        # a fresh deterministic owner exit; every other shape remains blocked.
        for item in tuple(
            entry
            for entry in self.store.list_intents(run_id=run_id)
            if entry.intent.purpose is OrderPurpose.EXIT
            and entry.state is OrderState.SUBMITTING
        ):
            proof = self.store._latest_dispatch_proof_status(
                item.intent.intent_id,
                action="submit",
            )
            now = require_utc(self.executor.clock(), "recovery clock")
            safely_unconsumed = bool(
                item.submission_attempts == 1
                and item.broker_order_id is None
                and item.approval_snapshot.get("emergency_cleanup") is True
                and proof is not None
                and proof["proof_count"] == 1
                and proof["consumed_at_utc"] is None
                and proof["expires_at_utc"] <= now
            )
            if not safely_unconsumed:
                continue
            try:
                self.executor.retire_unconsumed_exit_dispatch(
                    item.intent.intent_id
                )
            except (BrokerError, ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "EXIT_DISPATCH_RESERVATION_RECOVERY_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )

        for item in tuple(
            entry
            for entry in self.store.list_intents(run_id=run_id)
            if entry.state is OrderState.CANCEL_PENDING
        ):
            proof = self.store._latest_dispatch_proof_status(
                item.intent.intent_id,
                action="cancel",
            )
            now = require_utc(self.executor.clock(), "recovery clock")
            retryable_cancel = bool(
                item.broker_order_id is not None
                and proof is not None
                and proof["proof_count"] < _MAX_AUTOMATIC_OWNER_CANCEL_PROOFS
                and (
                    proof["consumed_at_utc"] is not None
                    or proof["expires_at_utc"] <= now
                )
            )
            if not retryable_cancel:
                if (
                    item.broker_order_id is not None
                    and proof is not None
                    and proof["proof_count"] >= _MAX_AUTOMATIC_OWNER_CANCEL_PROOFS
                ):
                    try:
                        current = self.executor.resolve_owned_cancel_after_retry_cap(
                            item.intent.intent_id,
                            run_id=run_id,
                        )
                    except (BrokerError, ExecutionError, StorageError, ValueError) as exc:
                        return self._uncertain_result(
                            run_id,
                            item.intent.symbol,
                            "OWNER_CANCEL_CAP_BROKER_TRUTH_UNCERTAIN",
                            error=exc,
                            broker_mutations=mutations,
                        )
                    if current.state not in TERMINAL_ORDER_STATES:
                        owner_action = {
                            "action": "CANCEL_EXACT_PAPER_ORDER",
                            "paper_endpoint": self.executor.broker.trading_host,
                            "account_scope": "dedicated_enrolled_paper_account",
                            "client_order_id": item.intent.client_order_id,
                            "broker_order_id": current.broker_order_id,
                            "symbol": current.symbol,
                            "side": current.side.value,
                            "instruction": "cancel_exact_paper_order_then_reconcile",
                        }
                        return self._uncertain_result(
                            run_id,
                            item.intent.symbol,
                            "OWNER_ACTION_REQUIRED_EXACT_CANCEL",
                            broker_mutations=mutations,
                            owner_action=owner_action,
                        )
                continue
            try:
                _, broker_mutated = self.executor.retry_owned_cancel_dispatch(
                    item.intent.intent_id,
                    run_id=run_id,
                )
                mutations += int(broker_mutated)
            except (BrokerError, ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "CANCEL_DISPATCH_RESERVATION_RECOVERY_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )

        # Resolve owner EXIT unknown outcomes before the general reconciler so
        # provider lookup failures are reported as uncertainty, not as an
        # ownership conflict.  A found order must match the full exact exit
        # identity, including quantity, before it can become working truth.
        for item in tuple(
            entry
            for entry in self.store.list_intents(run_id=run_id)
            if entry.intent.purpose is OrderPurpose.EXIT
            and entry.state is OrderState.SUBMIT_UNKNOWN
        ):
            try:
                broker_exit = self.executor.broker.get_order_by_client_order_id(
                    item.intent.client_order_id
                )
            except BrokerError as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "OWNER_SCOPED_EXIT_BROKER_TRUTH_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )
            if broker_exit is None:
                continue
            if (
                broker_exit.client_order_id != item.intent.client_order_id
                or broker_exit.symbol != item.intent.symbol
                or broker_exit.side is not item.intent.side
                or broker_exit.quantity != item.intent.quantity
            ):
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "OWNER_SCOPED_EXIT_BROKER_IDENTITY_MISMATCH",
                    broker_mutations=mutations,
                )
            try:
                self.executor.state_machine.apply_broker_order(
                    item.intent.intent_id,
                    broker_exit,
                    source="owner_exit_unknown_broker_truth",
                )
                fill_error = self.reconciler._record_fill_delta(item, broker_exit)
                if fill_error is not None:
                    raise ExecutionError(fill_error)
            except (ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "OWNER_SCOPED_EXIT_BROKER_TRUTH_APPLY_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )

        try:
            report = self.reconciler.startup_reconcile(
                run_id=run_id,
                expected_account_id=expected_account_id,
                dedicated_account=dedicated_account,
            )
        except (ExecutionError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "FAILURE_RECOVERY_RECONCILIATION_ERROR",
                error=exc,
                broker_mutations=mutations,
            )
        if not report.ok:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", *report.reason_codes),
                run_id,
                broker_mutations=mutations,
            )
        if status is not None and status.state is AutonomyState.SAFE_DISABLED_STATE:
            if self._verified_flat(run_id, report):
                return CanaryResult(
                    CanaryStatus.SAFE_DISABLED,
                    ("VERIFIED_FLAT_SAFE_DISABLED",),
                    run_id,
                    broker_mutations=mutations,
                )
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("SAFE_DISABLED_STATE_NOT_FLAT",),
                run_id,
                broker_mutations=mutations,
            )

        if status is not None and status.state is AutonomyState.RECONCILE:
            try:
                status = self.controller.transition(
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    facts={
                        "broker_state_observed": True,
                        "local_state_observed": True,
                        "ownership_classified": True,
                        "account_wide_cleanup_forbidden": True,
                    },
                    reason_code="AUTONOMOUS_CANARY_OWNER_SCOPED_RECOVERY",
                )
            except Exception:
                controller_unavailable = True
                status = None

        # Cancel entry risk only.  A previously persisted owner-scoped exit is
        # reconciled and retained so a restart cannot create a duplicate sell.
        entries = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
            and item.state not in TERMINAL_ORDER_STATES
        )
        for item in tuple(
            entry for entry in entries if entry.state is OrderState.PERSISTED
        ):
            binding = item.approval_snapshot.get("percentage_execution_authority")
            controller_revision = (
                binding.get("controller_revision")
                if isinstance(binding, Mapping)
                else None
            )
            if (
                not isinstance(controller_revision, int)
                or isinstance(controller_revision, bool)
            ):
                continue
            try:
                self.executor.retire_unsubmitted_revoked_entry(item.intent.intent_id)
            except (ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    item.intent.symbol,
                    "PERSISTED_ENTRY_RECOVERY_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )
        entries = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
            and item.state not in TERMINAL_ORDER_STATES
        )
        unsupported = tuple(
            item for item in entries if item.state not in _OWNER_CANCELABLE_STATES
        )
        if unsupported:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("OWNED_ENTRY_NOT_EXACTLY_CANCELABLE",),
                run_id,
                broker_mutations=mutations,
            )
        try:
            for item in entries:
                self.executor.cancel_owned_order(
                    item.intent.client_order_id,
                    run_id=run_id,
                )
                mutations += 1
            post_cancel = self.reconciler.startup_reconcile(
                run_id=run_id,
                expected_account_id=expected_account_id,
                dedicated_account=dedicated_account,
            )
        except (
            BrokerError,
            ExecutionError,
            OwnershipViolation,
            StorageError,
            ValueError,
        ) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "OWNER_SCOPED_CANCEL_UNCERTAIN",
                error=exc,
                broker_mutations=mutations,
            )
        if not post_cancel.ok:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("POST_CANCEL_OWNERSHIP_CONFLICT", *post_cancel.reason_codes),
                run_id,
                broker_mutations=mutations,
            )

        positions = self.store.owned_positions(run_id)
        if any(quantity < 0 for quantity in positions.values()) or len(positions) > 1:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("OWNED_POSITION_LEDGER_OUTSIDE_CANARY_ENVELOPE",),
                run_id,
                broker_mutations=mutations,
            )
        if not positions:
            if not self._verified_flat(run_id, post_cancel):
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("FLAT_NOT_YET_VERIFIED",),
                    run_id,
                    broker_mutations=mutations,
                )
            if controller_unavailable:
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("CONTROLLER_UNAVAILABLE_VERIFIED_FLAT_RECOVERY_PENDING",),
                    run_id,
                    broker_mutations=mutations,
                )
            return self._finalize_safe_disabled(run_id, mutations)

        symbol, owned = next(iter(positions.items()))
        durable_entries = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
            and item.intent.symbol == symbol
        )
        if len(durable_entries) != 1:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("DURABLE_ENTRY_OWNERSHIP_AMBIGUOUS",),
                run_id,
                symbol,
                owned_quantity=owned,
                broker_mutations=mutations,
            )
        durable_candidate = durable_entries[0].candidate
        if candidate is not None and canonical_sha256(candidate) != canonical_sha256(
            durable_candidate
        ):
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("RECOVERY_CANDIDATE_DIFFERS_FROM_DURABLE_ENTRY",),
                run_id,
                symbol,
                owned_quantity=owned,
                broker_mutations=mutations,
            )

        working_exits = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.EXIT
            and item.intent.symbol == symbol
            and item.state in _WORKING_ORDER_STATES
        )
        if len(working_exits) > 1:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("MULTIPLE_OWNER_SCOPED_EXITS",),
                run_id,
                symbol,
                owned_quantity=owned,
                broker_mutations=mutations,
            )
        if working_exits:
            existing = working_exits[0]
            try:
                broker_existing = self.executor.broker.get_order_by_client_order_id(
                    existing.intent.client_order_id
                )
            except BrokerError as exc:
                return self._uncertain_result(
                    run_id,
                    symbol,
                    "OWNER_SCOPED_EXIT_BROKER_TRUTH_UNCERTAIN",
                    error=exc,
                    broker_mutations=mutations,
                )
            if broker_existing is not None and (
                broker_existing.client_order_id != existing.intent.client_order_id
                or broker_existing.symbol != existing.intent.symbol
                or broker_existing.side is not existing.intent.side
                or broker_existing.quantity != existing.intent.quantity
                or (
                    existing.broker_order_id is not None
                    and broker_existing.broker_order_id != existing.broker_order_id
                )
            ):
                return self._uncertain_result(
                    run_id,
                    symbol,
                    "OWNER_SCOPED_EXIT_BROKER_IDENTITY_MISMATCH",
                    broker_mutations=mutations,
                )
            if (
                broker_existing is None
                and existing.state is not OrderState.SUBMIT_UNKNOWN
            ):
                return self._uncertain_result(
                    run_id,
                    symbol,
                    "OWNER_SCOPED_WORKING_EXIT_BROKER_ABSENT",
                    broker_mutations=mutations,
                )
            filled = self.store.recorded_fill_quantity(
                existing.intent.client_order_id
            )
            remaining = (existing.intent.quantity or Decimal("0")) - filled
            if remaining != owned:
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("WORKING_EXIT_QUANTITY_MISMATCH",),
                    run_id,
                    symbol,
                    existing.intent.intent_id,
                    existing.intent.client_order_id,
                    existing.state,
                    owned,
                    mutations,
                )
            if existing.state is OrderState.SUBMIT_UNKNOWN:
                if (
                    existing.submission_attempts != 1
                    or existing.approval_snapshot.get("emergency_cleanup") is not True
                ):
                    self.store.append_audit(
                        "owner_action_required_exact_exit",
                        run_id,
                        {
                            "intent_id": existing.intent.intent_id,
                            "client_order_id": existing.intent.client_order_id,
                            "symbol": existing.intent.symbol,
                            "quantity": existing.intent.quantity,
                            "instruction": "resolve_exact_paper_exit_then_reconcile",
                            "broker_mutations": 0,
                        },
                    )
                    return self._uncertain_result(
                        run_id,
                        symbol,
                        "OWNER_ACTION_REQUIRED_EXACT_EXIT",
                        broker_mutations=mutations,
                        owner_action={
                            "action": "RESOLVE_EXACT_PAPER_EXIT",
                            "paper_endpoint": self.executor.broker.trading_host,
                            "account_scope": "dedicated_enrolled_paper_account",
                            "client_order_id": existing.intent.client_order_id,
                            "broker_order_id": existing.broker_order_id,
                            "symbol": existing.intent.symbol,
                            "side": existing.intent.side.value,
                            "quantity": existing.intent.quantity,
                            "instruction": "resolve_exact_paper_exit_then_reconcile",
                        },
                    )
                submit_proof = self.store._latest_dispatch_proof_status(
                    existing.intent.intent_id,
                    action="submit",
                )
                if (
                    submit_proof is None
                    or submit_proof["proof_count"] != 1
                    or submit_proof["consumed_count"] != 1
                    or submit_proof["consumed_at_utc"] is None
                ):
                    return self._uncertain_result(
                        run_id,
                        symbol,
                        "OWNER_SCOPED_EXIT_DISPATCH_PROOF_UNCERTAIN",
                        broker_mutations=mutations,
                    )
                bounded = self._bounded_context(
                    durable_candidate,
                    context,
                    owned_quantity=owned,
                )
                try:
                    retried = self.executor.retry_submit_unknown(
                        existing.intent.intent_id,
                        dispatch_context=bounded,
                        arm_token=arm_token,
                    )
                except (
                    BrokerError,
                    ExecutionError,
                    OwnershipViolation,
                    StorageError,
                    ValueError,
                ) as exc:
                    return self._uncertain_result(
                        run_id,
                        symbol,
                        "OWNER_SCOPED_EXIT_RETRY_UNCERTAIN",
                        error=exc,
                        broker_mutations=mutations,
                    )
                retry_dispatched = retried.stored.submission_attempts > (
                    existing.submission_attempts
                )
                retry_confirmed = (
                    retried.broker_order is not None
                    or retried.stored.state is not OrderState.SUBMIT_UNKNOWN
                )
                mutations += int(retry_dispatched and retry_confirmed)
                existing = retried.stored
                if existing.state is OrderState.SUBMIT_UNKNOWN:
                    self.store.append_audit(
                        "owner_action_required_exact_exit",
                        run_id,
                        {
                            "intent_id": existing.intent.intent_id,
                            "client_order_id": existing.intent.client_order_id,
                            "symbol": existing.intent.symbol,
                            "quantity": existing.intent.quantity,
                            "instruction": "resolve_exact_paper_exit_then_reconcile",
                            "broker_mutations": mutations,
                        },
                    )
                    return self._uncertain_result(
                        run_id,
                        symbol,
                        "OWNER_ACTION_REQUIRED_EXACT_EXIT",
                        broker_mutations=mutations,
                        owner_action={
                            "action": "RESOLVE_EXACT_PAPER_EXIT",
                            "paper_endpoint": self.executor.broker.trading_host,
                            "account_scope": "dedicated_enrolled_paper_account",
                            "client_order_id": existing.intent.client_order_id,
                            "broker_order_id": existing.broker_order_id,
                            "symbol": existing.intent.symbol,
                            "side": existing.intent.side.value,
                            "quantity": existing.intent.quantity,
                            "instruction": "resolve_exact_paper_exit_then_reconcile",
                        },
                    )
                if existing.state not in _WORKING_ORDER_STATES:
                    return self._uncertain_result(
                        run_id,
                        symbol,
                        "OWNER_SCOPED_EXIT_RETRY_TERMINAL_UNCERTAIN",
                        broker_mutations=mutations,
                    )
            return self._stored_result(
                CanaryStatus.EXIT_SUBMITTED,
                existing,
                (
                    "RECOVERY_EXIT_RETRIED_AFTER_CONFIRMED_ABSENT"
                    if existing.submission_attempts > 1
                    else "RECOVERY_EXIT_ALREADY_WORKING",
                ),
                owned_quantity=owned,
                broker_mutations=mutations,
            )

        # A dispatch-stage freeze can strand a prior cleanup exit in
        # PERSISTED with an expired approval; its durable reservation then
        # collides with every fresh recovery exit (observed 2026-07-28).
        # Retire such never-submitted intents through the executor's
        # broker-confirmed path before building a replacement.
        stale_exits = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.EXIT
            and item.intent.symbol == symbol
            and item.state is OrderState.PERSISTED
            and item.submission_attempts == 0
        )
        for stale in stale_exits:
            try:
                self.executor.retire_unsubmitted_expired_exit(
                    stale.intent.intent_id
                )
            except (ExecutionError, StorageError, ValueError) as exc:
                return self._uncertain_result(
                    run_id,
                    symbol,
                    "STALE_PERSISTED_EXIT_RETIREMENT_UNCERTAIN",
                    error=exc,
                )

        market_reasons = self._market_data_rejection_reasons(
            context, risk_reduction_exit=True
        )
        if market_reasons:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("RECOVERY_DECISION_DATA_UNSAFE", *market_reasons),
                run_id,
                symbol,
                owned_quantity=owned,
                broker_mutations=mutations,
            )
        terminal_exit_ids = tuple(
            item.intent.intent_id
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.EXIT
            and item.intent.symbol == symbol
        )
        recovery_candidate = self._build_recovery_exit_candidate(
            durable_candidate,
            context.now_utc,
            owned,
            terminal_exit_ids,
        )
        bounded = self._bounded_context(
            durable_candidate,
            context,
            owned_quantity=owned,
        )
        try:
            submission = self.executor.close_owned_quantity(
                recovery_candidate,
                bounded,
                arm_token,
            )
        except (
            BrokerError,
            ExecutionError,
            OwnershipViolation,
            StorageError,
            ValueError,
        ) as exc:
            return self._uncertain_result(
                run_id,
                symbol,
                "OWNER_SCOPED_RECOVERY_EXIT_UNCERTAIN",
                error=exc,
            )
        submission_confirmed = (
            submission.broker_order is not None
            or submission.stored.state is not OrderState.SUBMIT_UNKNOWN
        )
        mutations += int(submission_confirmed)
        if (
            submission.broker_order is None
            and submission.stored.state is OrderState.SUBMIT_UNKNOWN
        ):
            return self._uncertain_result(
                run_id,
                symbol,
                "OWNER_SCOPED_RECOVERY_EXIT_OUTCOME_UNKNOWN",
                broker_mutations=mutations,
            )
        if submission.stored.state in TERMINAL_ORDER_STATES:
            return self._stored_result(
                CanaryStatus.BLOCKED_SAFE,
                submission.stored,
                ("EXIT_TERMINAL_RECONCILED_PENDING_RECOVERY",),
                owned_quantity=self.store.owned_quantity(run_id, symbol),
                broker_mutations=mutations,
            )
        return self._stored_result(
            CanaryStatus.EXIT_SUBMITTED,
            submission.stored,
            (
                "CONTROLLER_UNAVAILABLE_OWNER_SCOPED_RECOVERY_EXIT_SUBMITTED"
                if controller_unavailable
                else "OWNER_SCOPED_EMERGENCY_EXIT_SUBMITTED",
            ),
            owned_quantity=owned,
            broker_mutations=mutations,
        )

    def safe_disable_if_flat(
        self,
        *,
        run_id: str,
        expected_account_id: str,
        dedicated_account: bool,
    ) -> CanaryResult:
        """Complete fixed failure recovery only after a verified flat match."""

        result, report = self.startup_reconcile(
            run_id=run_id,
            expected_account_id=expected_account_id,
            dedicated_account=dedicated_account,
        )
        if not report.ok:
            return result
        if report.open_order_count or report.position_count or self.store.owned_positions(run_id):
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("OWNER_SCOPED_CLEANUP_REQUIRED",),
                run_id,
            )
        # The dispatch-stage freeze that mandated this recovery may be
        # cleared now: fresh GET-only broker truth and the durable ledger
        # both verify a flat account with zero open orders.
        if self.store.freeze_reason == "dispatch_risk_rejected":
            self.store.unfreeze_if_reason(
                "dispatch_risk_rejected",
                "verified_flat_owner_scoped_recovery_complete",
            )
        try:
            status = self.controller.status()
            if status.state is AutonomyState.NO_NEW_ENTRIES:
                status = self.controller.transition(
                    AutonomyState.RECONCILE,
                    facts={"new_entries_disabled": True, "reconciliation_started": True},
                    reason_code="AUTONOMOUS_CANARY_RECONCILE",
                )
            if status.state is AutonomyState.RECONCILE:
                status = self.controller.transition(
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    facts={
                        "broker_state_observed": True,
                        "local_state_observed": True,
                        "ownership_classified": True,
                        "account_wide_cleanup_forbidden": True,
                    },
                    reason_code="AUTONOMOUS_CANARY_FLAT_MATCH",
                )
            if status.state is AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED:
                self.executor.lease.release()
                status = self.controller.transition(
                    AutonomyState.SAFE_DISABLED_STATE,
                    facts={
                        "owned_orders_terminal_or_absent": True,
                        "owned_positions_flat_or_quarantined": True,
                        "zero_unowned_mutations": True,
                        "executor_lease_released": True,
                    },
                    reason_code="AUTONOMOUS_CANARY_SAFE_DISABLED",
                )
        except (AutonomyError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "SAFE_DISABLE_TRANSITION_FAILED",
                error=exc,
            )
        return CanaryResult(
            CanaryStatus.SAFE_DISABLED,
            ("VERIFIED_FLAT_SAFE_DISABLED",),
            run_id,
        )

    # ---- fixed policy -----------------------------------------------------

    def _authority_rejection_reasons(
        self, *, percentage_authority: bool = False
    ) -> tuple[str, ...]:
        reasons: list[str] = []
        try:
            status = self.controller.status()
        except (AutonomyError, ValueError):
            return ("AUTONOMY_STATE_UNAVAILABLE",)
        if not status.bootstrap_complete:
            reasons.append("BOOTSTRAP_NOT_COMPLETE")
        if status.policy_hash != POLICY_HASH:
            reasons.append("AUTONOMY_POLICY_HASH_MISMATCH")
        if status.state not in _ACTIVE_STATES:
            reasons.append("DETERMINISTIC_CANARY_NOT_ACTIVE")
        risk_receipt_required = (
            status.paper_order_authority
            == "DISABLED_RISK_BUDGET_SNAPSHOT_REQUIRED"
        )
        if status.paper_order_authority != "ENABLED_WITHIN_FIXED_LIMITS" and not (
            risk_receipt_required
            and (percentage_authority or self.legacy_fixed_entry_test_only)
        ):
            reasons.append("PAPER_ORDER_AUTHORITY_DISABLED")
        if status.deterministic_execution_policy != STRATEGY_ID:
            reasons.append("DETERMINISTIC_POLICY_MISMATCH")
        if status.live_money_authority != LIVE_MONEY_AUTHORITY:
            reasons.append("LIVE_MONEY_PROHIBITION_MISSING")
        try:
            self._require_paper_endpoint()
            self._require_exact_canary_config()
        except (CanaryError, ValueError):
            reasons.append("PAPER_EXECUTOR_POLICY_MISMATCH")
        return tuple(dict.fromkeys(reasons))

    def _entry_rejection_reasons(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        *,
        percentage_authority: bool = False,
    ) -> tuple[str, ...]:
        reasons = list(
            self._authority_rejection_reasons(
                percentage_authority=percentage_authority
            )
        )
        if candidate.strategy_id != STRATEGY_ID:
            reasons.append("STRATEGY_ID_NOT_FROZEN_V1")
        if candidate.strategy_version not in REGISTERED_STRATEGY_VERSIONS:
            reasons.append("STRATEGY_VERSION_NOT_REGISTERED")
        if candidate.side is not OrderSide.BUY or candidate.purpose is not OrderPurpose.ENTRY:
            reasons.append("LONG_ENTRY_ONLY")
        if candidate.model_id == "NO_TRADE":
            reasons.append("NO_TRADE_MODEL_CANNOT_EXECUTE")
        if candidate.run_id != context.run_id:
            reasons.append("RUN_OWNERSHIP_MISMATCH")
        if candidate.symbol not in self.executor.risk_engine.config.allowlisted_symbols:
            reasons.append("SYMBOL_NOT_ALLOWLISTED")
        if candidate.stop_price is None or candidate.take_profit is None:
            reasons.append("FIXED_EXIT_PRICES_MISSING")
        elif candidate.stop_price >= candidate.take_profit:
            reasons.append("FIXED_EXIT_PRICES_INVALID")
        if candidate.exit_at_utc is None or candidate.exit_at_utc <= context.now_utc:
            reasons.append("FIXED_TIME_EXIT_MISSING_OR_EXPIRED")
        if candidate.base_notional is None and candidate.base_quantity is None:
            reasons.append("ORDER_SIZE_MISSING")
        reasons.extend(self._market_data_rejection_reasons(context))
        max_age = self.executor.risk_engine.config.max_quote_age
        if (
            candidate.available_at_utc > context.now_utc
            or context.now_utc - candidate.available_at_utc >= max_age
        ):
            reasons.append("CANDIDATE_STALE_OR_UNAVAILABLE")
        return tuple(dict.fromkeys(reasons))

    def _run_has_percentage_authority(self, run_id: str) -> bool:
        return any(
            isinstance(
                item.approval_snapshot.get("percentage_execution_authority"),
                dict,
            )
            for item in self.store.list_intents(run_id=run_id)
        )

    def _market_data_rejection_reasons(
        self,
        context: RiskContext,
        *,
        risk_reduction_exit: bool = False,
    ) -> tuple[str, ...]:
        """Gate market-data quality; a risk-reducing owner-scoped exit relaxes
        only quote age and bar-gap freshness.  Reconciliation, session hours,
        quote structure, asset class, and ownership checks always apply: an
        exit of a proven owned quantity must not stay wedged behind a stale
        quote or a sparse IEX bar stream while the position keeps market risk.
        """

        reasons: list[str] = []
        if not context.market_open or not context.regular_hours:
            reasons.append("OFFICIAL_REGULAR_SESSION_REQUIRED")
        if not context.reconciliation_ok or (
            not context.data_gap_free and not risk_reduction_exit
        ):
            reasons.append("DATA_OR_RECONCILIATION_UNCERTAIN")
        if context.quote_bid is None or context.quote_ask is None:
            reasons.append("DECISION_GRADE_QUOTE_MISSING")
        elif context.quote_bid <= 0 or context.quote_ask <= context.quote_bid:
            reasons.append("DECISION_GRADE_QUOTE_INVALID")
        observed = context.quote_observed_at_utc
        max_age = self.executor.risk_engine.config.max_quote_age
        if observed is None or observed > context.now_utc:
            reasons.append("DECISION_GRADE_QUOTE_STALE")
        elif context.now_utc - observed >= max_age and not risk_reduction_exit:
            reasons.append("DECISION_GRADE_QUOTE_STALE")
        if context.asset_class != "us_equity":
            reasons.append("US_EQUITY_ONLY")
        if not context.asset_is_etf or context.asset_is_leveraged:
            reasons.append("UNLEVERAGED_ETF_ONLY")
        if not context.asset_tradable or context.asset_status.lower() != "active":
            reasons.append("ASSET_NOT_ACTIVE_TRADABLE")
        if not context.ownership_conflict_free or not context.no_unexplained_orders:
            reasons.append("OWNERSHIP_CONFLICT")
        return tuple(dict.fromkeys(reasons))

    def _limit_rejection_reasons(
        self, candidate: TradeCandidate, context: RiskContext
    ) -> tuple[str, ...]:
        reasons: list[str] = []
        if context.current_gross_notional >= MAX_GROSS_EXPOSURE:
            reasons.append("MAX_GROSS_EXPOSURE_REACHED")
        if context.current_positions >= MAX_POSITIONS:
            reasons.append("MAX_POSITION_COUNT_REACHED")
        if context.round_trips_today >= MAX_ROUND_TRIPS_PER_SESSION:
            reasons.append("MAX_ROUND_TRIPS_REACHED")
        if context.daily_loss >= MAX_DAILY_LOSS:
            reasons.append("MAX_DAILY_PAPER_LOSS_REACHED")
        requested = self._intent_notional(
            candidate.base_notional,
            candidate.base_quantity,
            context,
        )
        if requested <= 0:
            reasons.append("ORDER_NOTIONAL_INVALID")
        return tuple(reasons)

    def _bounded_context(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        *,
        owned_quantity: Decimal | None = None,
    ) -> RiskContext:
        metrics = self.store.ledger_risk_metrics(
            run_id=candidate.run_id,
            symbol=candidate.symbol,
            now_utc=context.now_utc,
            observed_future_tolerance=self.executor.risk_engine.config.max_quote_age,
        )
        return replace(
            context,
            current_gross_notional=max(
                context.current_gross_notional,
                Decimal(metrics["current_gross_notional"]),
            ),
            current_positions=max(context.current_positions, int(metrics["current_positions"])),
            submissions_today=max(
                context.submissions_today,
                self.store.submissions_today(now_utc=context.now_utc),
            ),
            round_trips_today=max(
                context.round_trips_today,
                int(metrics["round_trips_today"]),
            ),
            daily_loss=max(context.daily_loss, Decimal(metrics["daily_loss"])),
            owned_quantity=(
                Decimal(metrics["owned_quantity"])
                if owned_quantity is None
                else owned_quantity
            ),
            allow_size_reduction=True,
        )

    def _exit_trigger(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        session_close: datetime,
    ) -> str | None:
        bid = context.quote_bid
        if bid is None:  # guarded by _market_data_rejection_reasons
            return None
        if context.now_utc >= session_close - self.session_exit_buffer:
            return "SESSION_CUTOFF_EXIT"
        if candidate.stop_price is not None and bid <= candidate.stop_price:
            return "FIXED_STOP_EXIT"
        if candidate.take_profit is not None and bid >= candidate.take_profit:
            return "FIXED_TARGET_EXIT"
        if candidate.exit_at_utc is not None and context.now_utc >= candidate.exit_at_utc:
            return "FIXED_TIME_EXIT"
        return None

    def _build_exit_candidate(
        self,
        entry: TradeCandidate,
        now: datetime,
        quantity: Decimal,
        trigger: str,
    ) -> TradeCandidate:
        stable_id = "candidate_exit_" + stable_digest(
            {
                "entry_candidate_id": entry.stable_id,
                "run_id": entry.run_id,
                "symbol": entry.symbol,
                "trigger": trigger,
                "quantity": quantity,
            },
            24,
        )
        return TradeCandidate(
            stable_id=stable_id,
            strategy_id=entry.strategy_id,
            strategy_version=entry.strategy_version,
            symbol=entry.symbol,
            side=OrderSide.SELL,
            observed_at_utc=now,
            available_at_utc=now,
            run_id=entry.run_id,
            correlation_id=entry.correlation_id,
            source_event_ids=entry.source_event_ids,
            feature_snapshot_id=entry.feature_snapshot_id,
            reason_codes=(trigger, "OWNER_SCOPED_AUTONOMOUS_EXIT"),
            base_quantity=quantity,
            model_id=entry.model_id,
            purpose=OrderPurpose.EXIT,
            source="autonomous_canary",
        )

    def _build_recovery_exit_candidate(
        self,
        entry: TradeCandidate,
        now: datetime,
        quantity: Decimal,
        prior_exit_intent_ids: tuple[str, ...],
    ) -> TradeCandidate:
        stable_id = "candidate_recovery_exit_" + stable_digest(
            {
                "entry_candidate_id": entry.stable_id,
                "run_id": entry.run_id,
                "symbol": entry.symbol,
                "quantity": quantity,
                "prior_exit_intent_ids": prior_exit_intent_ids,
            },
            24,
        )
        return TradeCandidate(
            stable_id=stable_id,
            strategy_id=entry.strategy_id,
            strategy_version=entry.strategy_version,
            symbol=entry.symbol,
            side=OrderSide.SELL,
            observed_at_utc=now,
            available_at_utc=now,
            run_id=entry.run_id,
            correlation_id=entry.correlation_id,
            source_event_ids=entry.source_event_ids,
            feature_snapshot_id=entry.feature_snapshot_id,
            reason_codes=(
                "SAFETY_FAILURE_EXIT",
                "OWNER_SCOPED_AUTONOMOUS_EXIT",
            ),
            base_quantity=quantity,
            model_id=entry.model_id,
            purpose=OrderPurpose.EXIT,
            source="autonomous_canary_recovery",
        )

    def _verified_flat(
        self,
        run_id: str,
        report: StartupReconciliationReport,
    ) -> bool:
        return (
            report.ok
            and report.account_matches
            and report.open_order_count == 0
            and report.position_count == 0
            and not self.store.owned_positions(run_id)
            and all(
                item.state in TERMINAL_ORDER_STATES
                for item in self.store.list_intents(run_id=run_id)
            )
        )

    def _finalize_safe_disabled(
        self,
        run_id: str,
        broker_mutations: int,
    ) -> CanaryResult:
        # A dispatch-stage freeze only fenced one uncertain dispatch.  Owner-
        # scoped recovery has since proven this run flat, so clear exactly that
        # reason here as ``safe_disable_if_flat`` does.  Without it the freeze
        # outlives the incident and every later session fails to arm, which is
        # what stranded the 2026-08-17 dispatch freeze through 2026-08-18.
        if self.store.freeze_reason == "dispatch_risk_rejected" and (
            not self.store.owned_positions(run_id)
            and all(
                item.state in TERMINAL_ORDER_STATES
                for item in self.store.list_intents(run_id=run_id)
            )
        ):
            self.store.unfreeze_if_reason(
                "dispatch_risk_rejected",
                "verified_flat_owner_scoped_recovery_complete",
            )
        try:
            status = self.controller.status()
            if status.state is not AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED:
                raise CanaryError("owner-scoped recovery state is required")
            self.executor.lease.release()
            self.controller.transition(
                AutonomyState.SAFE_DISABLED_STATE,
                facts={
                    "owned_orders_terminal_or_absent": True,
                    "owned_positions_flat_or_quarantined": True,
                    "zero_unowned_mutations": True,
                    "executor_lease_released": True,
                },
                reason_code="AUTONOMOUS_CANARY_SAFE_DISABLED",
            )
        except (AutonomyError, CanaryError, StorageError, ValueError) as exc:
            return self._uncertain_result(
                run_id,
                None,
                "SAFE_DISABLE_TRANSITION_FAILED",
                error=exc,
            )
        return CanaryResult(
            CanaryStatus.SAFE_DISABLED,
            ("VERIFIED_FLAT_SAFE_DISABLED",),
            run_id,
            broker_mutations=broker_mutations,
        )

    # ---- ownership, failure, and result helpers --------------------------

    def _require_paper_endpoint(self) -> None:
        try:
            host = self.executor.broker.trading_host
        except Exception as exc:  # guarded adapter may reject malformed transport
            raise CanaryError("paper executor endpoint is unavailable") from exc
        if host != PAPER_HOST:
            raise CanaryError("paper executor endpoint is not the fixed paper host")

    def _require_exact_canary_config(self) -> None:
        config = self.executor.risk_engine.config
        profile = get_risk_profile(config.profile)
        expected = AUTONOMOUS_CANARY_LIMITS
        if (
            config.trading_host != PAPER_HOST
            or config.mode is not RuntimeMode.PAPER_ARMED
            or config.profile is not RiskProfileName.CANARY
            or profile.max_order_notional != expected["maximum_order_notional"]
            or profile.max_gross_notional != expected["maximum_gross_exposure"]
            or profile.max_positions != expected["maximum_concurrent_positions"]
            or profile.max_round_trips_per_day
            != expected["maximum_completed_round_trips_per_session"]
            or profile.max_daily_loss != expected["maximum_daily_paper_loss"]
            or not profile.long_only
            or not profile.regular_hours_only
        ):
            raise CanaryError("executor risk profile differs from fixed canary policy")

    def _entry_for_candidate(self, candidate: TradeCandidate) -> StoredIntent | None:
        return next(
            (
                item
                for item in self.store.list_intents(run_id=candidate.run_id)
                if item.intent.purpose is OrderPurpose.ENTRY
                and item.intent.candidate_id == candidate.stable_id
            ),
            None,
        )

    def _another_session_entry_exists(self, candidate: TradeCandidate) -> bool:
        session = _session_key(candidate.available_at_utc)
        return any(
            item.intent.purpose is OrderPurpose.ENTRY
            and item.intent.candidate_id != candidate.stable_id
            and _session_key(item.candidate.available_at_utc) == session
            for item in self.store.list_intents()
        )

    def _existing_exit(self, run_id: str, symbol: str) -> StoredIntent | None:
        exits = tuple(
            item
            for item in self.store.list_intents(run_id=run_id)
            if item.intent.purpose is OrderPurpose.EXIT and item.intent.symbol == symbol
        )
        return exits[-1] if exits else None

    @staticmethod
    def _intent_notional(
        notional: Decimal | None,
        quantity: Decimal | None,
        context: RiskContext,
    ) -> Decimal:
        if notional is not None:
            return notional
        if quantity is not None and context.quote_ask is not None:
            return quantity * context.quote_ask
        return Decimal("0")

    def _audit_no_trade(
        self,
        candidate: TradeCandidate,
        occurred_at: datetime,
        reasons: tuple[str, ...],
    ) -> None:
        self.store.append_audit(
            "autonomous_canary_no_trade",
            candidate.run_id,
            {
                "candidate_id": candidate.stable_id,
                "strategy_id": candidate.strategy_id,
                "reason_codes": reasons,
                "broker_mutations": 0,
            },
            occurred_at_utc=occurred_at,
        )

    def _begin_failure(self, run_id: str, reason_code: str) -> None:
        freeze_reason = "autonomous_canary_uncertain"
        if not self.store.is_frozen:
            self.store.freeze(freeze_reason)
        self.store.append_audit(
            "autonomous_canary_failed_closed",
            run_id,
            {
                "reason_code": reason_code,
                "new_entries_disabled": True,
                "account_wide_cleanup_forbidden": True,
            },
        )
        try:
            status = self.controller.status()
            if status.state in _ACTIVE_STATES:
                status = self.controller.trip_safety(
                    reason_code=reason_code,
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            if status.state is AutonomyState.NO_NEW_ENTRIES:
                self.controller.transition(
                    AutonomyState.RECONCILE,
                    facts={"new_entries_disabled": True, "reconciliation_started": True},
                    reason_code="AUTONOMOUS_CANARY_RECONCILE",
                )
        except AutonomyError:
            # CoreStore remains frozen even when the independent autonomy
            # journal cannot accept a transition.
            return

    def _uncertain_result(
        self,
        run_id: str,
        symbol: str | None,
        reason_code: str,
        *,
        error: Exception | None = None,
        broker_mutations: int = 0,
        owner_action: Mapping[str, object] | None = None,
    ) -> CanaryResult:
        # Never persist provider text or exception payloads.  The sanitized
        # exception class name alone is a code identifier, not provider data,
        # and is required to diagnose a recurring blocked-safe loop from the
        # durable evidence trail.
        reason_codes: tuple[str, ...] = (reason_code,)
        if error is not None:
            reason_codes = (
                reason_code,
                "EXCEPTION_CLASS_" + _sanitized_exception_class_name(error),
            )
        self._begin_failure(run_id, reason_code)
        return CanaryResult(
            CanaryStatus.BLOCKED_SAFE,
            reason_codes,
            run_id,
            symbol,
            broker_mutations=broker_mutations,
            owner_action=owner_action,
        )

    @staticmethod
    def _stored_result(
        status: CanaryStatus,
        stored: StoredIntent,
        reasons: tuple[str, ...],
        *,
        owned_quantity: Decimal = Decimal("0"),
        broker_mutations: int = 0,
    ) -> CanaryResult:
        return CanaryResult(
            status,
            reasons,
            stored.intent.run_id,
            stored.intent.symbol,
            stored.intent.intent_id,
            stored.intent.client_order_id,
            stored.state,
            owned_quantity,
            broker_mutations,
        )


def compose_autonomous_canary(
    *,
    controller: AutonomyController,
    store: CoreStore,
    executor: OrderExecutor,
    reconciler: Reconciler,
    candidate_authority: FrozenV1CandidateAuthority,
) -> AutonomousPaperCanary:
    """Narrow production boundary for the validated paper adapter stack.

    Credential loading, adapter construction, one-time bootstrap receipt, arm
    capability issuance, and fresh market-data/context construction remain in
    the private composition root.  This function intentionally accepts no
    credentials, endpoint selection, paper/live flag, or broker factory.
    """

    return AutonomousPaperCanary(
        controller=controller,
        store=store,
        executor=executor,
        reconciler=reconciler,
        candidate_authority=candidate_authority,
    )


__all__ = [
    "AutonomousPaperCanary",
    "CanaryError",
    "CanaryResult",
    "CanaryStatus",
    "CanaryUncertain",
    "FrozenCandidateProof",
    "FrozenV1CandidateAuthority",
    "FROZEN_CANDIDATE_PROOF_SCHEMA",
    "FROZEN_STRATEGY_VERSION",
    "MAX_DAILY_LOSS",
    "MAX_GROSS_EXPOSURE",
    "MAX_ORDER_NOTIONAL",
    "MAX_POSITIONS",
    "MAX_ROUND_TRIPS_PER_SESSION",
    "SESSION_EXIT_BUFFER",
    "compose_autonomous_canary",
]
