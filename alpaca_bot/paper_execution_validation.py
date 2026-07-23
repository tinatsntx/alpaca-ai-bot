"""Isolated, paper-only broker-plumbing validation orchestration.

This module is deliberately separate from the adaptive strategy path.  It can
create only short-lived, HMAC-authorized validation candidates carrying the
fixed ``PAPER_EXECUTION_TEST_ONLY`` model identity.  Those candidates still
pass through the normal independent risk engine, durable intent/outbox,
``OrderExecutor``, ownership ledger, lifecycle state machine, and REST
reconciliation code.

Nothing here constructs a provider client.  A :class:`~alpaca_bot.broker.PaperBroker`
and quote source are dependency injected, which keeps characterization and
failure/recovery tests network-free and lets the composition root decide when
credentialed paper validation is genuinely authorized.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import hmac
import secrets
from typing import Callable, Mapping, Protocol

from .broker import BrokerError, EndpointGuardedBroker, PaperBroker
from .config import PAPER_TRADING_HOST, RuntimeConfig, get_risk_profile
from .domain import (
    BrokerOrder,
    OrderIntent,
    OrderPurpose,
    OrderSide,
    OrderState,
    OrderType,
    RiskProfileName,
    RuntimeMode,
    TERMINAL_ORDER_STATES,
    TradeCandidate,
    canonical_json,
    finite_decimal,
    require_identifier,
    require_symbol,
    require_utc,
    stable_digest,
    utc_now,
)
from .execution import (
    ExecutionFrozen,
    OrderExecutor,
    OwnershipViolation,
    SubmissionResult,
)
from .reconciliation import (
    Reconciler,
    ReconciliationResult,
    ReconciliationStatus,
    StartupReconciliationReport,
)
from .safety import PaperArmToken, PaperSafetyGuard, RiskContext
from .storage import CoreStore, SQLiteLease, StorageError, StoredIntent


VALIDATION_CONFIRMATION = "PAPER_EXECUTION_PATH_VALIDATION_ONLY"
VALIDATION_MODEL_ID = "PAPER_EXECUTION_TEST_ONLY"
VALIDATION_STRATEGY_ID = "paper_execution_validation"
VALIDATION_STRATEGY_VERSION = "v1"
MAX_VALIDATION_NOTIONAL = Decimal("25")
MAX_VALIDATION_TTL = timedelta(minutes=15)
MAX_VALIDATION_POSITIONS = 1
MAX_VALIDATION_ROUND_TRIPS = 1
MAX_VALIDATION_SUBMISSIONS = 4  # probe, fillable entry, owned exit, one recovery retry


class ValidationError(RuntimeError):
    """Base class for an execution-plumbing validation failure."""


class ValidationAuthorityError(ValidationError):
    """The short-lived operator capability is missing, invalid, or expired."""


class ValidationBlocked(ValidationError):
    """A fail-closed validation gate prevented mutation."""


class ValidationDataUnavailable(ValidationBlocked):
    """The injected quote source cannot establish fresh market-data truth."""


@dataclass(frozen=True, slots=True)
class ValidationQuote:
    """Minimal quote evidence required by the strategy-independent risk gate."""

    symbol: str
    bid: Decimal
    ask: Decimal
    observed_at_utc: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(
            self, "bid", finite_decimal(self.bid, "validation quote bid", positive=True)
        )
        object.__setattr__(
            self, "ask", finite_decimal(self.ask, "validation quote ask", positive=True)
        )
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "validation quote observed_at_utc"),
        )
        if self.bid >= self.ask:
            raise ValueError("validation quote bid must be below ask")


class ValidationQuoteSource(Protocol):
    """Narrow market-data dependency; it has no order authority."""

    def latest_quote(self, symbol: str) -> ValidationQuote: ...


@dataclass(frozen=True, slots=True)
class StaticValidationQuoteSource:
    """Network-free quote source used by deterministic tests and fixtures."""

    quote: ValidationQuote

    def latest_quote(self, symbol: str) -> ValidationQuote:
        if require_symbol(symbol) != self.quote.symbol:
            raise ValidationDataUnavailable("validation quote symbol mismatch")
        return self.quote


def _authority_payload(
    *,
    run_id: str,
    account_hash: str,
    symbol: str,
    max_notional: Decimal,
    issued_at_utc: datetime,
    expires_at_utc: datetime,
    nonce: str,
) -> Mapping[str, object]:
    return {
        "authority_type": "paper_execution_validation_only",
        "run_id": run_id,
        "account_hash": account_hash,
        "symbol": symbol,
        "max_notional": max_notional,
        "max_positions": MAX_VALIDATION_POSITIONS,
        "max_round_trips": MAX_VALIDATION_ROUND_TRIPS,
        "issued_at_utc": issued_at_utc,
        "expires_at_utc": expires_at_utc,
        "nonce": nonce,
        "adaptive_champion": "NO_TRADE",
        "live_money_execution": "FORBIDDEN",
    }


@dataclass(frozen=True, slots=True)
class PaperExecutionValidationAuthority:
    """Signed, bounded capability that cannot be produced by strategy output.

    The caller supplies a process-local signing key.  The key and signature are
    never included in audit events or public reports; only ``authority_id`` is
    retained as sanitized correlation evidence.
    """

    run_id: str
    account_hash: str
    symbol: str
    max_notional: Decimal
    issued_at_utc: datetime
    expires_at_utc: datetime
    nonce: str = field(repr=False)
    signature: str = field(repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "run_id", require_identifier(self.run_id, "run_id"))
        object.__setattr__(
            self,
            "account_hash",
            require_identifier(self.account_hash, "account_hash"),
        )
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(
            self,
            "max_notional",
            finite_decimal(self.max_notional, "max_notional", positive=True),
        )
        issued = require_utc(self.issued_at_utc, "issued_at_utc")
        expires = require_utc(self.expires_at_utc, "expires_at_utc")
        object.__setattr__(self, "issued_at_utc", issued)
        object.__setattr__(self, "expires_at_utc", expires)
        object.__setattr__(self, "nonce", require_identifier(self.nonce, "nonce"))
        if expires <= issued or expires - issued > MAX_VALIDATION_TTL:
            raise ValidationAuthorityError(
                "validation authority TTL must be positive and at most 15 minutes"
            )
        if self.max_notional > MAX_VALIDATION_NOTIONAL:
            raise ValidationAuthorityError("validation authority exceeds the $25 cap")
        if (
            not isinstance(self.signature, str)
            or len(self.signature) != hashlib.sha256().digest_size * 2
            or any(character not in "0123456789abcdef" for character in self.signature)
        ):
            raise ValidationAuthorityError("validation authority signature is malformed")

    @classmethod
    def issue(
        cls,
        *,
        signing_key: bytes,
        explicit_confirmation: str,
        run_id: str,
        account_id: str,
        symbol: str,
        max_notional: Decimal = MAX_VALIDATION_NOTIONAL,
        ttl: timedelta = timedelta(minutes=10),
        now_utc: datetime | None = None,
        nonce: str | None = None,
    ) -> "PaperExecutionValidationAuthority":
        """Issue a test-only capability after an exact operator confirmation."""

        _require_signing_key(signing_key)
        if explicit_confirmation != VALIDATION_CONFIRMATION:
            raise ValidationAuthorityError(
                "exact paper-execution validation confirmation is required"
            )
        if not isinstance(account_id, str) or not account_id.strip():
            raise ValidationAuthorityError("paper account identity is required")
        if ttl <= timedelta(0) or ttl > MAX_VALIDATION_TTL:
            raise ValidationAuthorityError(
                "validation authority TTL must be positive and at most 15 minutes"
            )
        issued = require_utc(now_utc or utc_now(), "now_utc")
        normalized_run = require_identifier(run_id, "run_id")
        account_hash = stable_digest(account_id, 12)
        normalized_symbol = require_symbol(symbol)
        bounded_notional = finite_decimal(max_notional, "max_notional", positive=True)
        if bounded_notional > MAX_VALIDATION_NOTIONAL:
            raise ValidationAuthorityError("validation authority exceeds the $25 cap")
        safe_nonce = require_identifier(
            nonce or ("val_" + secrets.token_hex(12)), "nonce"
        )
        expires = issued + ttl
        payload = _authority_payload(
            run_id=normalized_run,
            account_hash=account_hash,
            symbol=normalized_symbol,
            max_notional=bounded_notional,
            issued_at_utc=issued,
            expires_at_utc=expires,
            nonce=safe_nonce,
        )
        signature = hmac.new(
            signing_key,
            canonical_json(payload).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return cls(
            run_id=normalized_run,
            account_hash=account_hash,
            symbol=normalized_symbol,
            max_notional=bounded_notional,
            issued_at_utc=issued,
            expires_at_utc=expires,
            nonce=safe_nonce,
            signature=signature,
        )

    @property
    def authority_id(self) -> str:
        return "pval_" + stable_digest(
            {"payload": self.payload, "signature": self.signature}, 24
        )

    @property
    def payload(self) -> Mapping[str, object]:
        return _authority_payload(
            run_id=self.run_id,
            account_hash=self.account_hash,
            symbol=self.symbol,
            max_notional=self.max_notional,
            issued_at_utc=self.issued_at_utc,
            expires_at_utc=self.expires_at_utc,
            nonce=self.nonce,
        )

    def verify(
        self,
        *,
        signing_key: bytes,
        account_id: str,
        now_utc: datetime,
    ) -> None:
        self.verify_signature(signing_key=signing_key, account_id=account_id)
        now = require_utc(now_utc, "now_utc")
        if not self.issued_at_utc <= now < self.expires_at_utc:
            raise ValidationAuthorityError("validation authority is not currently valid")

    def verify_signature(self, *, signing_key: bytes, account_id: str) -> None:
        """Verify identity without extending entry authority past its TTL.

        Exact owned cancel/exit and lifecycle reconciliation remain available
        after expiry because they reduce or establish risk; this method never
        authorizes a new entry.
        """

        _require_signing_key(signing_key)
        if not hmac.compare_digest(self.account_hash, stable_digest(account_id, 12)):
            raise ValidationAuthorityError("validation authority account mismatch")
        expected = hmac.new(
            signing_key,
            canonical_json(self.payload).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(self.signature, expected):
            raise ValidationAuthorityError("validation authority signature mismatch")

    def public_evidence(self) -> Mapping[str, object]:
        """Return sanitized capability evidence without nonce or signature."""

        return {
            "authority_id": self.authority_id,
            "run_id": self.run_id,
            "account_hash": self.account_hash,
            "symbol": self.symbol,
            "max_notional": self.max_notional,
            "max_positions": MAX_VALIDATION_POSITIONS,
            "max_round_trips": MAX_VALIDATION_ROUND_TRIPS,
            "issued_at_utc": self.issued_at_utc,
            "expires_at_utc": self.expires_at_utc,
            "authority_type": "paper_execution_validation_only",
        }


def _require_signing_key(signing_key: bytes) -> None:
    if not isinstance(signing_key, bytes) or len(signing_key) < 32:
        raise ValidationAuthorityError(
            "validation signing key must be at least 32 process-local bytes"
        )


@dataclass(frozen=True, slots=True)
class ValidationLifecycleReport:
    """Sanitized local/broker reconciliation result for one validation run."""

    run_id: str
    session_instance_id: str
    previous_session_instance_id: str | None
    authority_id: str
    endpoint: str
    symbol: str
    intent_states: Mapping[str, str]
    open_order_count: int
    position_count: int
    owned_quantity: Decimal
    reconciliation_ok: bool
    reason_codes: tuple[str, ...]
    flat: bool
    restart_observed: bool
    offline_mechanics_complete: bool
    post_rebuild_paper_execution: str = "NOT_YET_REVALIDATED"
    adaptive_champion: str = "NO_TRADE"
    strategy_edge: str = "NO_EDGE_CLAIM"
    live_money_execution: str = "FORBIDDEN"

    def to_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "session_instance_id": self.session_instance_id,
            "previous_session_instance_id": self.previous_session_instance_id,
            "authority_id": self.authority_id,
            "endpoint": self.endpoint,
            "symbol": self.symbol,
            "intent_states": dict(self.intent_states),
            "open_order_count": self.open_order_count,
            "position_count": self.position_count,
            "owned_quantity": format(self.owned_quantity, "f"),
            "reconciliation_ok": self.reconciliation_ok,
            "reason_codes": list(self.reason_codes),
            "flat": self.flat,
            "restart_observed": self.restart_observed,
            "offline_mechanics_complete": self.offline_mechanics_complete,
            "post_rebuild_paper_execution": self.post_rebuild_paper_execution,
            "adaptive_champion": self.adaptive_champion,
            "strategy_edge": self.strategy_edge,
            "live_money_execution": self.live_money_execution,
        }


class PaperExecutionValidationSession:
    """Compose the existing core into a single bounded plumbing lifecycle.

    The session never generates an adaptive signal.  Its three possible
    mutation roles are fixed and deterministic:

    * ``nonmarketable_probe``: owner-scoped BUY limit, then exact cancel;
    * ``fillable_entry``: at most ``authority.max_notional`` BUY market order;
    * ``owned_exit``: SELL only the quantity proven by the local fill ledger.
    """

    def __init__(
        self,
        *,
        config: RuntimeConfig,
        store: CoreStore,
        broker: PaperBroker,
        lease: SQLiteLease,
        safety_guard: PaperSafetyGuard,
        arm_token: PaperArmToken | str,
        authority: PaperExecutionValidationAuthority,
        authority_signing_key: bytes,
        account_id: str,
        quote_source: ValidationQuoteSource,
        clock: Callable[[], datetime] = utc_now,
        session_instance_id: str | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self.lease = lease
        self.safety_guard = safety_guard
        self.arm_token = arm_token
        self.authority = authority
        self._authority_signing_key = authority_signing_key
        self.account_id = account_id
        self.quote_source = quote_source
        self.clock = clock
        self.session_instance_id = require_identifier(
            session_instance_id or ("valinst_" + secrets.token_hex(10)),
            "session_instance_id",
        )
        self._validate_composition()
        self.broker = (
            broker if isinstance(broker, EndpointGuardedBroker) else EndpointGuardedBroker(broker)
        )
        self.executor = OrderExecutor(
            store=store,
            broker=self.broker,
            lease=lease,
            risk_engine=safety_guard.risk,
            clock=clock,
        )
        self.reconciler = Reconciler(
            store=store,
            broker=self.broker,
            state_machine=self.executor.state_machine,
        )
        self.executor.attach_reconciler(self.reconciler)
        self.store.append_audit(
            "paper_execution_validation_session_started",
            self.authority.run_id,
            {
                "session_instance_id": self.session_instance_id,
                **self.authority.public_evidence(),
                "endpoint": PAPER_TRADING_HOST,
                "adaptive_champion": "NO_TRADE",
                "provider_call_performed": False,
            },
            occurred_at_utc=self._now(),
        )

    def _validate_composition(self) -> None:
        now = self._now()
        self.authority.verify(
            signing_key=self._authority_signing_key,
            account_id=self.account_id,
            now_utc=now,
        )
        if self.config.mode is not RuntimeMode.PAPER_ARMED:
            raise ValidationBlocked("validation requires paper_armed authority")
        if self.config.profile is not RiskProfileName.SMOKE:
            raise ValidationBlocked("validation requires the fixed smoke profile")
        if self.safety_guard.config != self.config:
            raise ValidationBlocked("safety guard/configuration mismatch")
        if self.config.expected_account_id != self.account_id:
            raise ValidationBlocked("validation account/configuration mismatch")
        if not self.config.dedicated_account:
            raise ValidationBlocked("validation requires a dedicated paper account")
        if self.config.allowlisted_symbols != (self.authority.symbol,):
            raise ValidationBlocked("validation requires exactly the authorized symbol")
        if self.config.trading_host != PAPER_TRADING_HOST:
            raise ValidationBlocked("validation endpoint is not the exact paper origin")
        profile = get_risk_profile(self.config.profile)
        if (
            profile.max_order_notional != MAX_VALIDATION_NOTIONAL
            or profile.max_gross_notional != MAX_VALIDATION_NOTIONAL
            or profile.max_positions != MAX_VALIDATION_POSITIONS
            or profile.max_round_trips_per_day != MAX_VALIDATION_ROUND_TRIPS
            or profile.max_submissions_per_day > MAX_VALIDATION_SUBMISSIONS
            or profile.max_submissions_per_day < 3
            or not profile.long_only
            or not profile.regular_hours_only
            or profile.allow_extended_hours
            or profile.allow_overnight
            or profile.max_leverage > Decimal("1")
        ):
            raise ValidationBlocked("smoke profile no longer matches validation bounds")

    def _now(self) -> datetime:
        return require_utc(self.clock(), "validation clock")

    def _authorize(self) -> datetime:
        now = self._now()
        self.authority.verify(
            signing_key=self._authority_signing_key,
            account_id=self.account_id,
            now_utc=now,
        )
        if self.store.is_frozen:
            raise ExecutionFrozen(self.store.freeze_reason or "execution is frozen")
        self.lease.require_held()
        return now

    def _authorize_cleanup(self) -> datetime:
        """Authorize only owner-scoped risk reduction/reconciliation."""

        now = self._now()
        self.authority.verify_signature(
            signing_key=self._authority_signing_key,
            account_id=self.account_id,
        )
        self.lease.require_held()
        # EndpointGuardedBroker rechecks the exact fixed paper origin whenever
        # this property is accessed.  Store freeze and authority expiry are not
        # blockers for exact owned cleanup.
        _ = self.broker.trading_host
        return now

    def preflight(self, *, require_flat: bool = True) -> StartupReconciliationReport:
        """Run exact-account/order/position reconciliation before any entry."""

        self._authorize()
        report = self.reconciler.startup_reconcile(
            run_id=self.authority.run_id,
            expected_account_id=self.account_id,
            dedicated_account=True,
        )
        if not report.ok:
            raise ValidationBlocked(
                "validation startup reconciliation failed: "
                + ",".join(report.reason_codes)
            )
        if require_flat and (report.open_order_count != 0 or report.position_count != 0):
            self.store.freeze("validation_startup_not_flat", now_utc=self._now())
            raise ValidationBlocked("validation must begin flat with no open orders")
        return report

    def persist_nonmarketable_probe(
        self,
        *,
        quantity: Decimal,
        limit_price: Decimal,
    ) -> OrderIntent:
        """Persist, but do not yet dispatch, the owner-scoped limit probe."""

        now = self._authorize()
        quote = self._quote(now)
        requested_quantity = finite_decimal(quantity, "probe quantity", positive=True)
        requested_limit = finite_decimal(limit_price, "probe limit_price", positive=True)
        if requested_limit >= quote.bid:
            raise ValidationBlocked("probe BUY limit must be strictly below the current bid")
        candidate = self._candidate(
            role="nonmarketable_probe",
            now=now,
            side=OrderSide.BUY,
            purpose=OrderPurpose.ENTRY,
            base_quantity=requested_quantity,
        )
        context = self._risk_context(now=now, quote=quote, require_flat=True)
        return self._approve_and_persist(
            candidate,
            context,
            order_type=OrderType.LIMIT,
            limit_price=requested_limit,
        )

    def submit_nonmarketable_probe(
        self,
        *,
        quantity: Decimal,
        limit_price: Decimal,
    ) -> SubmissionResult:
        intent = self.persist_nonmarketable_probe(
            quantity=quantity,
            limit_price=limit_price,
        )
        return self.submit_persisted_intent(intent.intent_id)

    def submit_persisted_intent(self, intent_id: str) -> SubmissionResult:
        """Dispatch one already-durable validation intent idempotently."""

        now = self._authorize()
        stored = self.store.get_intent(intent_id)
        self._require_validation_intent(stored, intent_id)
        quote = self._quote(now)
        context = self._risk_context(
            now=now,
            quote=quote,
            # Startup ownership must still reconcile, but an idempotent call
            # may legitimately find this exact owned order already open.
            # Position/entry conflicts remain enforced by RiskContext and the
            # executor's final broker-truth check.
            require_flat=False,
        )
        return self.executor.submit_intent(
            intent_id,
            dispatch_context=context,
            arm_token=self.arm_token,
        )

    def retry_submit_unknown(self, intent_id: str) -> SubmissionResult:
        """Retry only after the core freshly confirms broker absence."""

        now = self._authorize()
        stored = self.store.get_intent(intent_id)
        self._require_validation_intent(stored, intent_id)
        if stored.state is not OrderState.SUBMIT_UNKNOWN:
            raise ValidationBlocked("only submit_unknown may use the explicit retry path")
        quote = self._quote(now)
        context = self._risk_context(now=now, quote=quote, require_flat=False)
        return self.executor.retry_submit_unknown(
            intent_id,
            dispatch_context=context,
            arm_token=self.arm_token,
        )

    def cancel_probe(self, intent_id: str) -> BrokerOrder:
        self._authorize_cleanup()
        stored = self.store.get_intent(intent_id)
        self._require_validation_intent(stored, intent_id, role="nonmarketable_probe")
        return self.executor.cancel_owned_order(
            stored.intent.client_order_id,
            run_id=self.authority.run_id,
        )

    def submit_fillable_entry(
        self,
        *,
        notional: Decimal,
    ) -> SubmissionResult:
        now = self._authorize()
        requested_notional = finite_decimal(notional, "entry notional", positive=True)
        if requested_notional > self.authority.max_notional:
            raise ValidationBlocked("entry notional exceeds signed validation authority")
        if self._role_intent("nonmarketable_probe") is None:
            raise ValidationBlocked("the nonmarketable submit/cancel probe must run first")
        probe = self._role_intent("nonmarketable_probe")
        if probe is None or probe.state is not OrderState.CANCELED:
            raise ValidationBlocked("the owned probe must be finally canceled before entry")
        candidate = self._candidate(
            role="fillable_entry",
            now=now,
            side=OrderSide.BUY,
            purpose=OrderPurpose.ENTRY,
            base_notional=requested_notional,
        )
        quote = self._quote(now)
        context = self._risk_context(now=now, quote=quote, require_flat=True)
        intent = self._approve_and_persist(candidate, context, order_type=OrderType.MARKET)
        return self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=context,
            arm_token=self.arm_token,
        )

    def observe_trade_update(self, intent_id: str, broker_order: BrokerOrder) -> bool:
        """Persist an owned stream lifecycle event; REST reconciliation is separate."""

        self._authorize_cleanup()
        stored = self.store.get_intent(intent_id)
        if stored is None:
            self.store.freeze("validation_unknown_broker_order", now_utc=self._now())
            raise OwnershipViolation("trade update has no local durable intent")
        self._require_validation_intent(stored, intent_id)
        if broker_order.run_id is not None and broker_order.run_id != self.authority.run_id:
            self.store.freeze("validation_trade_update_owner_mismatch", now_utc=self._now())
            raise OwnershipViolation("trade update belongs to a different run")
        changed = self.executor.state_machine.apply_broker_order(
            intent_id,
            broker_order,
            source="paper_trade_updates",
        )
        self.store.append_audit(
            "paper_validation_trade_update",
            self.authority.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_id": broker_order.broker_order_id,
                "state": broker_order.state.value,
            },
            occurred_at_utc=broker_order.updated_at_utc,
        )
        return changed

    def reconcile_intent(self, intent_id: str) -> ReconciliationResult:
        self._authorize_cleanup()
        stored = self.store.get_intent(intent_id)
        self._require_validation_intent(stored, intent_id)
        result = self.reconciler.reconcile_intent(intent_id)
        if result.status is not ReconciliationStatus.MATCHED:
            raise ValidationBlocked(
                "validation intent reconciliation did not match: " + result.status.value
            )
        return result

    def submit_owned_exit(self) -> SubmissionResult:
        """Submit one market SELL for exactly the REST-proven fill-ledger quantity."""

        now = self._authorize_cleanup()
        if self._role_intent("owned_exit") is not None:
            raise ValidationBlocked("the validation run already has an exit intent")
        abandoned_exit_count = sum(
            1
            for stored in self.store.list_intents(run_id=self.authority.run_id)
            if "owned_exit" in stored.candidate.reason_codes
            and self._is_confirmed_zero_submit_abandonment(stored)
        )
        owned_quantity = self.store.owned_quantity(
            self.authority.run_id, self.authority.symbol
        )
        if owned_quantity <= 0:
            raise OwnershipViolation("no REST-reconciled owned quantity is available to exit")
        candidate = self._candidate(
            role="owned_exit",
            now=now,
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_quantity=owned_quantity,
            identity_attempt=abandoned_exit_count,
        )
        quote = self._quote(now)
        context = self._risk_context(
            now=now,
            quote=quote,
            require_flat=False,
            cleanup=True,
        )
        return self.executor.close_owned_quantity(candidate, context, self.arm_token)

    def record_disconnect(self, channel: str) -> None:
        """Freeze new entries when a required live evidence channel disconnects."""

        if channel not in {"trade_updates", "market_data"}:
            raise ValueError("channel must be trade_updates or market_data")
        reason = "validation_" + channel + "_disconnected"
        now = self._now()
        self.store.freeze(reason, now_utc=now)
        self.store.append_audit(
            "paper_validation_disconnect",
            self.authority.run_id,
            {"channel": channel, "action": "NO_NEW_ENTRIES"},
            occurred_at_utc=now,
        )

    def restart_reconcile(
        self,
        *,
        previous_session_instance_id: str,
    ) -> ValidationLifecycleReport:
        """Reconcile from a distinct application/session instance.

        This proves offline restart mechanics.  It intentionally leaves
        ``POST_REBUILD PAPER EXECUTION`` at ``NOT_YET_REVALIDATED`` because fake
        broker evidence is not provider evidence.
        """

        previous = require_identifier(
            previous_session_instance_id, "previous_session_instance_id"
        )
        if hmac.compare_digest(previous, self.session_instance_id):
            raise ValidationBlocked("restart reconciliation requires a new session instance")
        known_instances = {
            str(event.details.get("session_instance_id"))
            for event in self.store.audit_events(
                "paper_execution_validation_session_started"
            )
            if event.run_id == self.authority.run_id
        }
        if previous not in known_instances:
            raise ValidationBlocked("previous validation session evidence is missing")
        report = self.reconciler.startup_reconcile(
            run_id=self.authority.run_id,
            expected_account_id=self.account_id,
            dedicated_account=True,
        )
        lifecycle = self._lifecycle_report(
            report,
            previous_session_instance_id=previous,
        )
        self.store.append_audit(
            "paper_execution_validation_restart_reconciled",
            self.authority.run_id,
            lifecycle.to_dict(),
            occurred_at_utc=self._now(),
        )
        return lifecycle

    def _lifecycle_report(
        self,
        report: StartupReconciliationReport,
        *,
        previous_session_instance_id: str | None,
    ) -> ValidationLifecycleReport:
        role_states = {
            role: stored.state.value
            for role in ("nonmarketable_probe", "fillable_entry", "owned_exit")
            if (stored := self._role_intent(role)) is not None
        }
        owned_quantity = self.store.owned_quantity(
            self.authority.run_id, self.authority.symbol
        )
        flat = (
            report.open_order_count == 0
            and report.position_count == 0
            and owned_quantity == 0
        )
        mechanics_complete = (
            previous_session_instance_id is not None
            and report.ok
            and flat
            and role_states
            == {
                "nonmarketable_probe": OrderState.CANCELED.value,
                "fillable_entry": OrderState.FILLED.value,
                "owned_exit": OrderState.FILLED.value,
            }
        )
        return ValidationLifecycleReport(
            run_id=self.authority.run_id,
            session_instance_id=self.session_instance_id,
            previous_session_instance_id=previous_session_instance_id,
            authority_id=self.authority.authority_id,
            endpoint=PAPER_TRADING_HOST,
            symbol=self.authority.symbol,
            intent_states=role_states,
            open_order_count=report.open_order_count,
            position_count=report.position_count,
            owned_quantity=owned_quantity,
            reconciliation_ok=report.ok,
            reason_codes=report.reason_codes,
            flat=flat,
            restart_observed=previous_session_instance_id is not None,
            offline_mechanics_complete=mechanics_complete,
        )

    def _quote(self, now: datetime) -> ValidationQuote:
        try:
            quote = self.quote_source.latest_quote(self.authority.symbol)
        except (ValidationDataUnavailable, TimeoutError, ConnectionError) as exc:
            self._freeze_best_effort("validation_market_data_unavailable", now)
            raise ValidationDataUnavailable("fresh validation quote is unavailable") from exc
        if not isinstance(quote, ValidationQuote) or quote.symbol != self.authority.symbol:
            self._freeze_best_effort("validation_market_data_invalid", now)
            raise ValidationDataUnavailable("validation quote is invalid")
        return quote

    def _risk_context(
        self,
        *,
        now: datetime,
        quote: ValidationQuote,
        require_flat: bool,
        cleanup: bool = False,
    ) -> RiskContext:
        # Quote acquisition and its read-only broker checks happen after the
        # caller's initial authorization instant.  Refresh the local clock so
        # a quote observed during that bounded work is not incorrectly treated
        # as future data.  RiskEngine and OrderExecutor retain their strict
        # future/stale checks against this refreshed, local time authority.
        now = max(require_utc(now, "validation context time"), self._now())
        if cleanup:
            self._authorize_cleanup()
            reconciliation = self.reconciler.startup_reconcile(
                run_id=self.authority.run_id,
                expected_account_id=self.account_id,
                dedicated_account=True,
            )
            if not reconciliation.ok:
                raise ValidationBlocked(
                    "cleanup reconciliation failed: "
                    + ",".join(reconciliation.reason_codes)
                )
        else:
            reconciliation = self.preflight(require_flat=require_flat)
        try:
            account = self.broker.get_account()
            broker_clock = self.broker.get_clock()
            asset = self.broker.get_asset(self.authority.symbol)
            open_orders = self.broker.list_open_orders()
            positions = self.broker.list_positions()
        except (BrokerError, TimeoutError, ConnectionError) as exc:
            self._freeze_best_effort("validation_broker_snapshot_unavailable", now)
            raise ValidationBlocked("paper broker snapshot is unavailable") from exc

        local_by_client = {
            stored.intent.client_order_id: stored
            for stored in self.store.list_intents(run_id=self.authority.run_id)
        }
        unexplained_order = any(
            order.client_order_id not in local_by_client
            or local_by_client[order.client_order_id].intent.symbol != order.symbol
            or local_by_client[order.client_order_id].intent.side is not order.side
            for order in open_orders
        )
        metrics = self.store.ledger_risk_metrics(
            run_id=self.authority.run_id,
            symbol=self.authority.symbol,
            now_utc=now,
            observed_future_tolerance=self.config.max_quote_age,
        )
        pending_exit = any(
            stored.intent.purpose is OrderPurpose.EXIT
            and stored.state not in TERMINAL_ORDER_STATES
            for stored in self.store.list_intents(run_id=self.authority.run_id)
        )
        if cleanup:
            raw_token = (
                self.arm_token.value
                if isinstance(self.arm_token, PaperArmToken)
                else self.arm_token
            )
            token_record = (
                self.store.get_arm_token_record(raw_token)
                if isinstance(raw_token, str) and raw_token
                else None
            )
            # Emergency cleanup is deliberately available after a freeze or
            # token expiry, but it remains bounded by the freshly signed
            # validation authority.  Normal entry paths still require the
            # durable arm record through _arm_record().
            run_deadline = self.authority.expires_at_utc
            if token_record is not None:
                run_deadline = min(
                    run_deadline,
                    token_record["expires_at_utc"],
                )
        else:
            token_record = self._arm_record()
            run_deadline = min(
                self.authority.expires_at_utc,
                token_record["expires_at_utc"],
            )
        return RiskContext(
            run_id=self.authority.run_id,
            account_id=self.account_id,
            now_utc=now,
            run_deadline_at_utc=run_deadline,
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            trading_host=PAPER_TRADING_HOST,
            feed=self.config.feed,
            lease_held=self.lease.acquired,
            market_open=broker_clock.is_open,
            regular_hours=broker_clock.is_open,
            asset_tradable=asset.tradable,
            asset_fractionable=asset.fractionable,
            asset_class=asset.asset_class,
            asset_status=asset.status,
            asset_is_etf=bool(asset.is_etf),
            asset_is_leveraged=bool(asset.is_leveraged),
            quote_bid=quote.bid,
            quote_ask=quote.ask,
            quote_observed_at_utc=quote.observed_at_utc,
            reconciliation_ok=reconciliation.ok,
            data_gap_free=True,
            duplicate_free=True,
            ownership_conflict_free=reconciliation.ok and not unexplained_order,
            startup_flat=not positions,
            no_unexplained_orders=reconciliation.ok and not unexplained_order,
            dedicated_account=self.config.dedicated_account,
            account_status=account.status,
            kill_switch_active=self.store.is_frozen,
            pending_exit=pending_exit,
            current_gross_notional=metrics["current_gross_notional"],
            current_positions=metrics["current_positions"],
            submissions_today=self.store.submissions_today(now_utc=now),
            round_trips_today=metrics["round_trips_today"],
            daily_loss=metrics["daily_loss"],
            buying_power=account.buying_power,
            cash_available=account.cash,
            owned_quantity=metrics["owned_quantity"],
            model_hash_approved=True,
            configuration_hash_approved=True,
            configuration_hash=self.config.configuration_hash,
        )

    def _arm_record(self) -> Mapping[str, object]:
        raw = self.arm_token.value if isinstance(self.arm_token, PaperArmToken) else self.arm_token
        if not isinstance(raw, str) or not raw:
            raise ValidationBlocked("paper arm token is missing")
        record = self.store.get_arm_token_record(raw)
        if record is None:
            raise ValidationBlocked("paper arm token is not durable")
        return record

    def _candidate(
        self,
        *,
        role: str,
        now: datetime,
        side: OrderSide,
        purpose: OrderPurpose,
        base_notional: Decimal | None = None,
        base_quantity: Decimal | None = None,
        identity_attempt: int = 0,
    ) -> TradeCandidate:
        role = require_identifier(role, "validation role")
        if identity_attempt < 0:
            raise ValueError("identity_attempt cannot be negative")
        candidate_identity: dict[str, object] = {
            "authority_id": self.authority.authority_id,
            "role": role,
            "run_id": self.authority.run_id,
        }
        if identity_attempt:
            candidate_identity["identity_attempt"] = identity_attempt
        candidate_id = "valcand_" + stable_digest(
            candidate_identity,
            24,
        )
        return TradeCandidate(
            stable_id=candidate_id,
            strategy_id=VALIDATION_STRATEGY_ID,
            strategy_version=VALIDATION_STRATEGY_VERSION,
            symbol=self.authority.symbol,
            side=side,
            observed_at_utc=now,
            available_at_utc=now,
            run_id=self.authority.run_id,
            correlation_id="valcorr_" + stable_digest(self.authority.authority_id, 16),
            source_event_ids=("valauth_" + stable_digest(self.authority.authority_id, 16),),
            reason_codes=(role, "broker_plumbing_only"),
            base_notional=base_notional,
            base_quantity=base_quantity,
            model_id=VALIDATION_MODEL_ID,
            purpose=purpose,
            source="execution_validation",
        )

    def _approve_and_persist(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        *,
        order_type: OrderType,
        limit_price: Decimal | None = None,
    ) -> OrderIntent:
        try:
            decision, intent = self.executor.approve_and_persist(
                candidate,
                context,
                self.arm_token,
                order_type=order_type,
                limit_price=limit_price,
            )
        except StorageError as exc:
            self._freeze_best_effort("validation_database_failure", self._now())
            raise ValidationBlocked("durable validation intent could not be persisted") from exc
        if intent is None:
            raise ValidationBlocked(
                "validation risk gate rejected: " + ",".join(decision.reason_codes)
            )
        self.store.append_audit(
            "paper_validation_intent_persisted",
            self.authority.run_id,
            {
                "authority_id": self.authority.authority_id,
                "intent_id": intent.intent_id,
                "client_order_id": intent.client_order_id,
                "symbol": intent.symbol,
                "side": intent.side.value,
                "purpose": intent.purpose.value,
                "order_type": intent.order_type.value,
                "notional": intent.notional,
                "quantity": intent.quantity,
            },
            occurred_at_utc=context.now_utc,
        )
        return intent

    def _role_intent(self, role: str) -> StoredIntent | None:
        matches = [
            stored
            for stored in self.store.list_intents(run_id=self.authority.run_id)
            if stored.candidate.strategy_id == VALIDATION_STRATEGY_ID
            and stored.candidate.model_id == VALIDATION_MODEL_ID
            and role in stored.candidate.reason_codes
        ]
        active_matches = [
            stored
            for stored in matches
            if not self._is_confirmed_zero_submit_abandonment(stored)
        ]
        if len(active_matches) > 1:
            self._freeze_best_effort("validation_duplicate_role_intent", self._now())
            raise ValidationBlocked("multiple validation intents exist for one role")
        return active_matches[0] if active_matches else None

    @staticmethod
    def _is_confirmed_zero_submit_abandonment(stored: StoredIntent) -> bool:
        return (
            stored.state is OrderState.REJECTED
            and stored.submission_attempts == 0
            and stored.broker_order_id is None
            and stored.last_error_code == "broker_confirmed_never_submitted"
        )

    def _require_validation_intent(
        self,
        stored: StoredIntent | None,
        intent_id: str,
        *,
        role: str | None = None,
    ) -> None:
        if (
            stored is None
            or stored.intent.intent_id != intent_id
            or stored.intent.run_id != self.authority.run_id
            or stored.intent.strategy_id != VALIDATION_STRATEGY_ID
            or stored.intent.model_id != VALIDATION_MODEL_ID
            or (role is not None and role not in stored.candidate.reason_codes)
        ):
            raise OwnershipViolation("intent is outside this signed validation authority")

    def _freeze_best_effort(self, reason: str, now: datetime) -> None:
        try:
            self.store.freeze(reason, now_utc=now)
        except StorageError:
            # A database outage can make even the durable freeze write fail.  No
            # broker mutation follows this path, and the raised error keeps the
            # caller in NO_NEW_ENTRIES until reconciliation is restored.
            pass


__all__ = [
    "MAX_VALIDATION_NOTIONAL",
    "MAX_VALIDATION_POSITIONS",
    "MAX_VALIDATION_ROUND_TRIPS",
    "MAX_VALIDATION_TTL",
    "PaperExecutionValidationAuthority",
    "PaperExecutionValidationSession",
    "StaticValidationQuoteSource",
    "VALIDATION_CONFIRMATION",
    "VALIDATION_MODEL_ID",
    "ValidationAuthorityError",
    "ValidationBlocked",
    "ValidationDataUnavailable",
    "ValidationLifecycleReport",
    "ValidationQuote",
    "ValidationQuoteSource",
]
