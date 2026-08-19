"""Write-ahead paper-order execution and validated lifecycle transitions."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
from typing import Any, Callable, ContextManager, Mapping, Protocol

from .broker import (
    BrokerError,
    BrokerSubmissionUnknown,
    EndpointGuardedBroker,
    PaperBroker,
)
from .config import get_risk_profile
from .domain import (
    BrokerClock,
    BrokerOrder,
    OrderIntent,
    OrderPurpose,
    OrderState,
    OrderType,
    RiskDecision,
    TERMINAL_ORDER_STATES,
    TradeCandidate,
    build_order_intent,
    canonical_json,
    is_owned_client_order_id,
    require_utc,
    stable_digest,
    utc_now,
)
from .safety import FixedRiskEngine, PaperArmToken, RiskContext, RiskReason
from .percent_equity_risk import (
    PercentEquityRiskDecision,
    RiskEntryAction,
    paper_canary_policy,
    paper_standard_policy,
)
from .storage import (
    CoreStore,
    SQLiteLease,
    StorageError,
    StoredIntent,
    StoredTransitionConflict,
)


class ExecutionError(RuntimeError):
    pass


class ExecutionFrozen(ExecutionError):
    pass


class OwnershipViolation(ExecutionError):
    pass


class InvalidOrderTransition(ExecutionError):
    pass


_EMERGENCY_CLEANUP_TTL = timedelta(seconds=15)
# A market entry carries no limit price, so a dispatch-time quote refresh may
# only proceed while the fresh ask stays within this bounded distance of the
# reference price the V8 decision sized against.  It is deliberately smaller
# than the sizing headroom in ``percent_equity_risk``
# (``EXECUTION_DRIFT_HEADROOM_FACTOR``), so every registered notional cap still
# holds at the refreshed price without resizing an approved quantity.
_DISPATCH_PRICE_DRIFT_TOLERANCE = Decimal("0.0025")
_MAX_AUTOMATIC_OWNER_CANCEL_PROOFS = 2
_EMERGENCY_BYPASS_REASONS = frozenset(
    {
        RiskReason.CORE_FROZEN.value,
        RiskReason.ARM_TOKEN_INVALID.value,
        RiskReason.RUN_TTL_EXPIRED.value,
        RiskReason.KILL_SWITCH_ACTIVE.value,
    }
)
# An owner-scoped risk-reducing exit must never stay wedged behind transient
# market-data quality.  These reasons gate entries; for a ledger-proven exit
# they only delay flattening while the position keeps its market risk.  A
# missing or structurally invalid quote still blocks because exit sizing
# cannot be priced at all without one.
_EXIT_DATA_QUALITY_BYPASS_REASONS = frozenset(
    {
        RiskReason.QUOTE_STALE.value,
        RiskReason.SPREAD_TOO_WIDE.value,
        RiskReason.DATA_GAP.value,
    }
)


class ReconciliationOutcome(Protocol):
    @property
    def found(self) -> bool: ...

    @property
    def confirmed_absent(self) -> bool: ...


class IntentReconciler(Protocol):
    def reconcile_intent(self, intent_id: str) -> ReconciliationOutcome: ...


ORDER_TRANSITIONS: dict[OrderState, frozenset[OrderState]] = {
    OrderState.INTENT_CREATED: frozenset(
        {OrderState.RISK_REJECTED, OrderState.RISK_APPROVED}
    ),
    OrderState.RISK_APPROVED: frozenset({OrderState.PERSISTED}),
    OrderState.PERSISTED: frozenset(
        {
            OrderState.SUBMITTING,
            # Recovery may discover a broker order after a crash between the
            # network call and the local state update.
            OrderState.SUBMITTED,
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.REJECTED,
        }
    ),
    OrderState.SUBMITTING: frozenset(
        {
            OrderState.SUBMIT_UNKNOWN,
            OrderState.SUBMITTED,
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.REJECTED,
        }
    ),
    OrderState.SUBMIT_UNKNOWN: frozenset(
        {
            OrderState.SUBMITTING,
            OrderState.SUBMITTED,
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCELED,
            OrderState.REJECTED,
            OrderState.EXPIRED,
        }
    ),
    OrderState.SUBMITTED: frozenset(
        {
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.REJECTED,
            OrderState.EXPIRED,
        }
    ),
    OrderState.ACCEPTED: frozenset(
        {
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.REPLACE_PENDING,
            OrderState.REJECTED,
            OrderState.EXPIRED,
            OrderState.SUSPENDED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.NEW: frozenset(
        {
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.REPLACE_PENDING,
            OrderState.CANCELED,
            OrderState.REJECTED,
            OrderState.EXPIRED,
            OrderState.DONE_FOR_DAY,
            OrderState.SUSPENDED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.PARTIALLY_FILLED: frozenset(
        {
            OrderState.FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.CANCELED,
            OrderState.REJECTED,
            OrderState.EXPIRED,
            OrderState.TRADE_CORRECTED,
            OrderState.TRADE_BUSTED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.FILLED: frozenset(
        {
            OrderState.TRADE_CORRECTED,
            OrderState.TRADE_BUSTED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.CANCEL_PENDING: frozenset(
        {
            OrderState.CANCELED,
            # A late fill may race the cancel acknowledgment.
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.REJECTED,
            OrderState.EXPIRED,
            OrderState.DONE_FOR_DAY,
        }
    ),
    OrderState.CANCELED: frozenset(
        {
            # Broker truth wins if a late fill follows a cancel.
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.REPLACE_PENDING: frozenset(
        {
            OrderState.REPLACED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCELED,
            OrderState.REJECTED,
        }
    ),
    OrderState.REPLACED: frozenset(
        {
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.CANCELED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.REJECTED: frozenset({OrderState.RECONCILED}),
    OrderState.EXPIRED: frozenset({OrderState.RECONCILED}),
    OrderState.DONE_FOR_DAY: frozenset({OrderState.RECONCILED}),
    OrderState.SUSPENDED: frozenset(
        {
            OrderState.NEW,
            OrderState.CANCEL_PENDING,
            OrderState.CANCELED,
            OrderState.REJECTED,
            OrderState.RECONCILED,
        }
    ),
    OrderState.TRADE_CORRECTED: frozenset(
        {OrderState.FILLED, OrderState.PARTIALLY_FILLED, OrderState.RECONCILED}
    ),
    OrderState.TRADE_BUSTED: frozenset(
        {OrderState.CANCELED, OrderState.REJECTED, OrderState.RECONCILED}
    ),
    OrderState.RECONCILED: frozenset(),
    OrderState.RISK_REJECTED: frozenset(),
}


def broker_state_to_local(state: OrderState) -> OrderState:
    state = OrderState(state)
    if state in {
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.FILLED,
        OrderState.CANCEL_PENDING,
        OrderState.CANCELED,
        OrderState.REPLACE_PENDING,
        OrderState.REPLACED,
        OrderState.REJECTED,
        OrderState.EXPIRED,
        OrderState.DONE_FOR_DAY,
        OrderState.SUSPENDED,
        OrderState.TRADE_CORRECTED,
        OrderState.TRADE_BUSTED,
    }:
        return state
    raise InvalidOrderTransition(f"unsupported broker state: {state.value}")


class OrderStateMachine:
    def __init__(self, store: CoreStore) -> None:
        self.store = store

    def transition(
        self,
        intent_id: str,
        new_state: OrderState,
        *,
        source: str,
        occurred_at_utc: datetime | None = None,
        payload: dict[str, object] | None = None,
        broker_order_id: str | None = None,
        last_error_code: str | None = None,
        increment_submission_attempts: bool = False,
        outbox_status: str | None = None,
    ) -> bool:
        stored = self.store.get_intent(intent_id)
        if stored is None:
            raise ExecutionError("unknown intent")
        new_state = OrderState(new_state)
        # SUBMITTING is a write-ahead dispatch state, not a general lifecycle
        # state.  Only OrderExecutor may create it through _begin_submission,
        # which also records the submission attempt before a proof can exist.
        if new_state is OrderState.SUBMITTING:
            self._freeze_invalid(intent_id, stored.state, new_state, source)
        if stored.state is new_state:
            return False
        allowed = ORDER_TRANSITIONS.get(stored.state, frozenset())
        if new_state not in allowed:
            self._freeze_invalid(intent_id, stored.state, new_state, source)
        try:
            return self.store.transition_intent(
                intent_id,
                expected_states={stored.state},
                new_state=new_state,
                source=source,
                occurred_at_utc=occurred_at_utc,
                payload=payload,
                broker_order_id=broker_order_id,
                last_error_code=last_error_code,
                increment_submission_attempts=increment_submission_attempts,
                outbox_status=outbox_status,
            )
        except StoredTransitionConflict as exc:
            self._freeze_invalid(intent_id, exc.current, new_state, source)
        return False  # unreachable

    def _begin_submission(
        self,
        intent_id: str,
        *,
        source: str,
        occurred_at_utc: datetime | None = None,
    ) -> bool:
        """Record the executor-only write-ahead state before dispatch."""

        stored = self.store.get_intent(intent_id)
        if stored is None:
            raise ExecutionError("unknown intent")
        if stored.state not in {OrderState.PERSISTED, OrderState.SUBMIT_UNKNOWN}:
            self._freeze_invalid(
                intent_id,
                stored.state,
                OrderState.SUBMITTING,
                source,
            )
        try:
            return self.store._transition_to_submitting(
                intent_id,
                expected_state=stored.state,
                source=source,
                occurred_at_utc=occurred_at_utc,
            )
        except StoredTransitionConflict as exc:
            self._freeze_invalid(
                intent_id,
                exc.current,
                OrderState.SUBMITTING,
                source,
            )
        return False  # unreachable

    def _freeze_invalid(
        self,
        intent_id: str,
        current: OrderState,
        requested: OrderState,
        source: str,
    ) -> None:
        self.store.freeze("invalid_order_transition")
        stored = self.store.get_intent(intent_id)
        self.store.append_audit(
            "invalid_order_transition",
            None if stored is None else stored.intent.run_id,
            {
                "intent_id": intent_id,
                "current_state": current.value,
                "requested_state": requested.value,
                "source": source,
            },
        )
        raise InvalidOrderTransition(
            f"invalid order transition {current.value} -> {requested.value}"
        )

    def apply_broker_order(
        self,
        intent_id: str,
        broker_order: BrokerOrder,
        *,
        source: str = "broker_reconciliation",
    ) -> bool:
        stored = self.store.get_intent(intent_id)
        if stored is None:
            raise ExecutionError("unknown intent")
        if (
            broker_order.client_order_id != stored.intent.client_order_id
            or broker_order.symbol != stored.intent.symbol
            or broker_order.side is not stored.intent.side
        ):
            self.store.freeze("broker_order_identity_mismatch")
            self.store.append_audit(
                "broker_order_identity_mismatch",
                stored.intent.run_id,
                {
                    "intent_id": intent_id,
                    "local_client_order_id": stored.intent.client_order_id,
                    "broker_client_order_id": broker_order.client_order_id,
                },
            )
            raise OwnershipViolation(
                "broker order does not match persisted intent identity"
            )
        return self.transition(
            intent_id,
            broker_state_to_local(broker_order.state),
            source=source,
            occurred_at_utc=broker_order.updated_at_utc,
            payload={
                "broker_order_id": broker_order.broker_order_id,
                "filled_quantity": broker_order.filled_quantity,
                "average_fill_price": broker_order.average_fill_price,
            },
            broker_order_id=broker_order.broker_order_id,
            outbox_status="done",
        )


@dataclass(frozen=True, slots=True)
class SubmissionResult:
    stored: StoredIntent
    broker_order: BrokerOrder | None
    reconciled: bool


def _risk_context_snapshot(context: RiskContext) -> Mapping[str, Any]:
    """Return the complete, token-free evidence used for an approval.

    The account identifier is reduced to the same bounded hash used by the
    enrollment record.  The opaque arm capability is deliberately absent.
    """

    return {
        "run_id": context.run_id,
        "account_hash": stable_digest(context.account_id, 12),
        "now_utc": context.now_utc,
        "run_deadline_at_utc": context.run_deadline_at_utc,
        "mode": context.mode.value,
        "profile": context.profile.value,
        "trading_host": context.trading_host,
        "feed": context.feed,
        "lease_held": context.lease_held,
        "market_open": context.market_open,
        "regular_hours": context.regular_hours,
        "asset_tradable": context.asset_tradable,
        "asset_fractionable": context.asset_fractionable,
        "asset_class": context.asset_class,
        "asset_status": context.asset_status,
        "asset_is_etf": context.asset_is_etf,
        "asset_is_leveraged": context.asset_is_leveraged,
        "quote_bid": context.quote_bid,
        "quote_ask": context.quote_ask,
        "quote_observed_at_utc": context.quote_observed_at_utc,
        "reconciliation_ok": context.reconciliation_ok,
        "data_gap_free": context.data_gap_free,
        "duplicate_free": context.duplicate_free,
        "ownership_conflict_free": context.ownership_conflict_free,
        "startup_flat": context.startup_flat,
        "no_unexplained_orders": context.no_unexplained_orders,
        "dedicated_account": context.dedicated_account,
        "account_status": context.account_status,
        "kill_switch_active": context.kill_switch_active,
        "pending_exit": context.pending_exit,
        "current_gross_notional": context.current_gross_notional,
        "current_positions": context.current_positions,
        "submissions_today": context.submissions_today,
        "round_trips_today": context.round_trips_today,
        "daily_loss": context.daily_loss,
        "buying_power": context.buying_power,
        "cash_available": context.cash_available,
        "owned_quantity": context.owned_quantity,
        "model_hash_approved": context.model_hash_approved,
        "configuration_hash_approved": context.configuration_hash_approved,
        "configuration_hash": context.configuration_hash,
        "allow_size_reduction": context.allow_size_reduction,
        "quantity_step": context.quantity_step,
    }


class OrderExecutor:
    """The sole authority allowed to turn a durable intent into a paper order."""

    def __init__(
        self,
        *,
        store: CoreStore,
        broker: PaperBroker,
        lease: SQLiteLease,
        risk_engine: FixedRiskEngine,
        reconciler: IntentReconciler | None = None,
        clock: Callable[[], datetime] = utc_now,
        quote_refresher: Callable[[str], object] | None = None,
    ) -> None:
        self.store = store
        self.broker = (
            broker
            if isinstance(broker, EndpointGuardedBroker)
            else EndpointGuardedBroker(broker)
        )
        self.lease = lease
        self.risk_engine = risk_engine
        self.state_machine = OrderStateMachine(store)
        self.reconciler = reconciler
        self.clock = clock
        # Optional fixed-origin GET-only quote source used solely to re-read
        # decision-grade price truth immediately before dispatch.  When absent
        # the dispatch window keeps its original fail-closed behavior.
        self.quote_refresher = quote_refresher
        self.broker.require_executor_authority_binding(store=store, lease=lease)
        self.broker.bind_dispatch_guard(self._consume_final_dispatch_guard)

    def attach_reconciler(self, reconciler: IntentReconciler) -> None:
        self.reconciler = reconciler

    def approve_and_persist(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str | None,
        *,
        order_type: OrderType = OrderType.MARKET,
        limit_price: Decimal | None = None,
    ) -> tuple[RiskDecision, OrderIntent | None]:
        decision = self.risk_engine.evaluate(candidate, context, arm_token)
        if not decision.approved:
            return decision, None
        intent = build_order_intent(
            candidate,
            decision,
            created_at_utc=context.now_utc,
            order_type=order_type,
            limit_price=limit_price,
        )
        raw_token = (
            arm_token.value if isinstance(arm_token, PaperArmToken) else arm_token
        )
        token_record = (
            None
            if not isinstance(raw_token, str) or not raw_token
            else self.store.get_arm_token_record(raw_token)
        )
        if token_record is None:
            raise ExecutionError("approved intent has no durable arm-token record")
        approval_expires_at_utc = min(
            context.run_deadline_at_utc,
            token_record["expires_at_utc"],
        )
        self.store.persist_intent(
            intent,
            decision,
            candidate,
            approval_expires_at_utc=approval_expires_at_utc,
            approval_snapshot=_risk_context_snapshot(context),
            now_utc=context.now_utc,
        )
        return decision, intent

    def approve_percentage_and_persist(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        *,
        percentage_decision: PercentEquityRiskDecision,
        percentage_authority: Mapping[str, Any],
        controller_revision: int,
        entry_execution_fence: Callable[[], ContextManager[int]],
    ) -> tuple[RiskDecision, OrderIntent | None]:
        """Persist an exact V8-sized entry while retaining every non-size gate."""

        # The controller fence must never wait on a separate CoreStore read.
        # Exact lease ownership and the unfrozen state are revalidated inside
        # the same fail-fast transaction that registers authority and intent.
        _ = self.broker.trading_host
        if not isinstance(percentage_decision, PercentEquityRiskDecision):
            raise TypeError("percentage_decision must be a typed V8 decision")
        authority_id = percentage_authority.get("authority_id")
        if not isinstance(authority_id, str) or not authority_id:
            raise ExecutionError("percentage execution authority ID is invalid")
        sized_sha256 = hashlib.sha256(
            canonical_json(candidate.to_dict()).encode("utf-8")
        ).hexdigest()
        registered_policies = {
            policy.policy_sha256: policy
            for policy in (paper_canary_policy(), paper_standard_policy())
        }
        selected_policy = registered_policies.get(percentage_decision.policy_sha256)
        try:
            controller_revision = percentage_authority.get("controller_revision")
            valid = bool(
                selected_policy is not None
                and percentage_decision.action is RiskEntryAction.APPROVED
                and percentage_decision.approved
                and candidate.purpose is OrderPurpose.ENTRY
                and candidate.side.value == "buy"
                and candidate.base_notional is None
                and candidate.base_quantity == percentage_decision.approved_quantity
                and percentage_authority.get("sized_candidate_sha256") == sized_sha256
                and percentage_authority.get("policy_sha256")
                == percentage_decision.policy_sha256
                == selected_policy.policy_sha256
                and percentage_authority.get("snapshot_sha256")
                == percentage_decision.snapshot_sha256
                and percentage_authority.get("request_sha256")
                == percentage_decision.request_sha256
                and percentage_authority.get("decision_sha256")
                == percentage_decision.decision_sha256
                and Decimal(str(percentage_authority.get("approved_quantity")))
                == percentage_decision.approved_quantity
                and Decimal(str(percentage_authority.get("approved_notional")))
                == percentage_decision.approved_notional
                and Decimal(str(percentage_authority.get("approved_stop_risk")))
                == percentage_decision.approved_stop_risk
                and Decimal(str(percentage_authority.get("risk_per_trade_pct")))
                == selected_policy.risk_per_trade_pct
                and Decimal(str(percentage_authority.get("drawdown_multiplier")))
                == percentage_decision.drawdown_multiplier
                and Decimal(str(percentage_authority.get("max_position_notional_pct")))
                == selected_policy.max_position_notional_pct
                and Decimal(
                    str(percentage_authority.get("buying_power_reserve_factor"))
                )
                == selected_policy.buying_power_reserve_factor
                and Decimal(str(percentage_authority.get("leverage_cap")))
                == selected_policy.leverage_cap
                and isinstance(controller_revision, int)
                and not isinstance(controller_revision, bool)
                and controller_revision >= 0
            )
        except (ArithmeticError, KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            raise ExecutionError(
                "percentage execution authority differs from its decision"
            )
        reasons = self.risk_engine.percentage_execution_invariant_reasons(
            candidate,
            context,
            arm_token,
        )
        if reasons:
            decision = RiskDecision(
                decision_id="risk_pct_reject_"
                + stable_digest(
                    {
                        "authority_id": authority_id,
                        "candidate_id": candidate.stable_id,
                        "reason_codes": reasons,
                        "at": context.now_utc,
                    },
                    24,
                ),
                candidate_id=candidate.stable_id,
                approved=False,
                reason_codes=reasons,
                profile=context.profile,
                policy_hash=percentage_decision.policy_sha256,
                decided_at_utc=context.now_utc,
            )
            self.store.append_audit(
                "percentage_execution_non_sizing_rejected",
                candidate.run_id,
                {
                    "authority_id": authority_id,
                    "decision_sha256": percentage_decision.decision_sha256,
                    "reason_codes": reasons,
                    "broker_mutations": 0,
                },
                occurred_at_utc=context.now_utc,
            )
            return decision, None
        decision = RiskDecision(
            decision_id="risk_pct_"
            + stable_digest(
                {
                    "authority_id": authority_id,
                    "percentage_decision_sha256": percentage_decision.decision_sha256,
                    "candidate_sha256": sized_sha256,
                },
                24,
            ),
            candidate_id=candidate.stable_id,
            approved=True,
            reason_codes=("percentage_equity_approved",),
            profile=context.profile,
            policy_hash=percentage_decision.policy_sha256,
            decided_at_utc=context.now_utc,
            approved_quantity=percentage_decision.approved_quantity,
        )
        intent = build_order_intent(
            candidate,
            decision,
            created_at_utc=context.now_utc,
            order_type=OrderType.MARKET,
        )
        raw_token = (
            arm_token.value if isinstance(arm_token, PaperArmToken) else arm_token
        )
        token_record = self.store.get_arm_token_record(raw_token)
        if token_record is None:
            raise ExecutionError(
                "percentage-approved intent has no durable arm authority"
            )
        expires_value = percentage_authority.get("expires_at_utc")
        try:
            authority_expires = require_utc(
                expires_value
                if isinstance(expires_value, datetime)
                else datetime.fromisoformat(str(expires_value)),
                "percentage authority expiry",
            )
        except (TypeError, ValueError):
            raise ExecutionError(
                "percentage execution authority expiry is invalid"
            ) from None
        approval_expires_at_utc = min(
            context.run_deadline_at_utc,
            token_record["expires_at_utc"],
            authority_expires,
        )
        snapshot = dict(_risk_context_snapshot(context))
        snapshot["percentage_execution_authority"] = {
            name: percentage_authority[name]
            for name in (
                "authority_id",
                "authority_sha256",
                "source_candidate_sha256",
                "sized_candidate_sha256",
                "candidate_proof_sha256",
                "policy_sha256",
                "snapshot_sha256",
                "request_sha256",
                "decision_sha256",
                "controller_revision",
            )
        }
        # Re-read the durable writer fence at the persistence sink. The first
        # check protects authority evaluation; this second check prevents a
        # lease loss during that work from creating an unfenced intent.
        self._require_writer()
        with entry_execution_fence() as fenced_revision:
            if fenced_revision != controller_revision:
                raise ExecutionError("percentage entry controller revision changed")
            self.store.persist_intent(
                intent,
                decision,
                candidate,
                approval_expires_at_utc=approval_expires_at_utc,
                approval_snapshot=snapshot,
                percentage_authority_id=authority_id,
                percentage_authority=percentage_authority,
                required_lease_name=self.lease.name,
                required_lease_owner_id=self.lease.owner_id,
                required_lease_acquisition_token=self.lease._authority_acquisition_token(),
                required_lease_clock=self.clock,
                write_audit=False,
                now_utc=context.now_utc,
            )
        self.store.append_audit(
            "intent_persisted",
            intent.run_id,
            {
                "intent_id": intent.intent_id,
                "client_order_id": intent.client_order_id,
                "symbol": intent.symbol,
                "risk_decision_id": decision.decision_id,
            },
            occurred_at_utc=context.now_utc,
        )
        self.store.append_audit(
            "percentage_execution_intent_persisted",
            candidate.run_id,
            {
                "authority_id": authority_id,
                "intent_id": intent.intent_id,
                "policy_sha256": percentage_decision.policy_sha256,
                "snapshot_sha256": percentage_decision.snapshot_sha256,
                "request_sha256": percentage_decision.request_sha256,
                "decision_sha256": percentage_decision.decision_sha256,
                "approved_quantity": percentage_decision.approved_quantity,
            },
            occurred_at_utc=context.now_utc,
        )
        return decision, intent

    def submit_next(
        self,
        *,
        dispatch_context: RiskContext,
        arm_token: PaperArmToken | str,
    ) -> SubmissionResult | None:
        self._require_writer()
        stored = self.store.claim_next_intent(self.lease.owner_id)
        if stored is None:
            return None
        return self.submit_intent(
            stored.intent.intent_id,
            dispatch_context=dispatch_context,
            arm_token=arm_token,
        )

    def submit_intent(
        self,
        intent_id: str,
        *,
        dispatch_context: RiskContext,
        arm_token: PaperArmToken | str,
        allow_retry_after_confirmed_absent: bool = False,
        controller_revision: int | None = None,
        entry_execution_fence: Callable[[], ContextManager[int]] | None = None,
    ) -> SubmissionResult:
        stored = self._require_owned_intent(intent_id)
        emergency_cleanup = bool(
            stored.intent.purpose is OrderPurpose.EXIT
            and stored.approval_snapshot.get("emergency_cleanup") is True
        )
        if emergency_cleanup:
            self._require_cleanup_writer()
        else:
            self._require_writer()
        reconciled = False
        active_context = dispatch_context
        percentage_binding = stored.approval_snapshot.get(
            "percentage_execution_authority"
        )
        protected_revision = (
            percentage_binding.get("controller_revision")
            if isinstance(percentage_binding, Mapping)
            else None
        )
        protected_entry = (
            stored.intent.purpose is OrderPurpose.ENTRY
            and isinstance(protected_revision, int)
            and not isinstance(protected_revision, bool)
        )

        if stored.state is OrderState.SUBMIT_UNKNOWN:
            if self.reconciler is None:
                raise ExecutionError("submit_unknown must be reconciled before retry")
            outcome = self.reconciler.reconcile_intent(intent_id)
            reconciled = True
            stored = self._require_owned_intent(intent_id)
            if outcome.found:
                return SubmissionResult(stored, None, True)
            if not outcome.confirmed_absent or not allow_retry_after_confirmed_absent:
                return SubmissionResult(stored, None, True)
            if emergency_cleanup:
                retry_now = require_utc(self.clock(), "clock")
                if stored.submission_attempts != 1:
                    raise ExecutionError("owner exit automatic retry cap was reached")
                if retry_now >= stored.approval_expires_at_utc:
                    self.store._renew_emergency_exit_retry_authority(
                        intent_id,
                        required_lease_name=self.lease.name,
                        required_lease_owner_id=self.lease.owner_id,
                        required_lease_acquisition_token=(
                            self.lease._authority_acquisition_token()
                        ),
                        observed_not_before_utc=retry_now,
                        clock=self.clock,
                    )
                    stored = self._require_owned_intent(intent_id)
                _, active_context = self._evaluate_emergency_cleanup_exit(
                    stored.candidate,
                    dispatch_context,
                    arm_token,
                    now_utc=require_utc(self.clock(), "clock"),
                    cleanup_deadline_utc=stored.approval_expires_at_utc,
                    intent_id=stored.intent.intent_id,
                )
            else:
                self._revalidate_dispatch(stored, dispatch_context, arm_token)
            broker_clock = self._pre_submit_broker_truth(
                stored,
                active_context,
                arm_token,
                emergency_cleanup=emergency_cleanup,
            )
            self.store.mark_outbox_ready(intent_id)
            self.state_machine._begin_submission(
                intent_id,
                source="retry_after_confirmed_absent",
                occurred_at_utc=require_utc(self.clock(), "clock"),
            )
        elif stored.state is OrderState.PERSISTED:
            if emergency_cleanup:
                _, active_context = self._evaluate_emergency_cleanup_exit(
                    stored.candidate,
                    dispatch_context,
                    arm_token,
                    now_utc=require_utc(self.clock(), "clock"),
                    cleanup_deadline_utc=stored.approval_expires_at_utc,
                    intent_id=stored.intent.intent_id,
                )
            else:
                active_context = self._dispatch_context_with_fresh_quote(
                    stored,
                    dispatch_context,
                )
                self._revalidate_dispatch(stored, active_context, arm_token)
            broker_clock = self._pre_submit_broker_truth(
                stored,
                active_context,
                arm_token,
                emergency_cleanup=emergency_cleanup,
            )
            if not protected_entry:
                self.state_machine._begin_submission(
                    intent_id,
                    source="order_executor",
                    occurred_at_utc=require_utc(self.clock(), "clock"),
                )
        else:
            # Idempotent callers get current durable truth; they cannot cause a
            # second submission from an accepted or terminal state.
            return SubmissionResult(stored, None, reconciled)

        stored = self._require_owned_intent(intent_id)
        proof_now = require_utc(self.clock(), "clock")
        dispatch_valid_until = self._require_final_dispatch_window(
            stored,
            active_context,
            broker_clock=broker_clock,
            now_utc=proof_now,
            emergency_cleanup=emergency_cleanup,
        )
        if protected_entry:
            if (
                controller_revision != protected_revision
                or entry_execution_fence is None
            ):
                raise ExecutionError("autonomous entry dispatch fence is absent")
            with entry_execution_fence() as fenced_revision:
                if fenced_revision != protected_revision:
                    raise ExecutionError("autonomous entry controller revision changed")
                reservation_now = require_utc(self.clock(), "clock")
                dispatch_proof = self.store._reserve_entry_submit_dispatch(
                    intent_id,
                    controller_revision=protected_revision,
                    required_lease_name=self.lease.name,
                    required_lease_owner_id=self.lease.owner_id,
                    required_lease_acquisition_token=(
                        self.lease._authority_acquisition_token()
                    ),
                    now_utc=reservation_now,
                    clock=self.clock,
                    valid_until_utc=dispatch_valid_until,
                )
            stored = self._require_owned_intent(intent_id)
        else:
            dispatch_proof = self.store._issue_dispatch_proof(
                intent_id,
                action="submit",
                now_utc=proof_now,
                required_lease_name=self.lease.name,
                required_lease_owner_id=self.lease.owner_id,
                required_lease_acquisition_token=self.lease._authority_acquisition_token(),
                clock=self.clock,
                valid_until_utc=dispatch_valid_until,
            )
        try:
            broker_order = self.broker.submit_order(
                stored.intent,
                dispatch_proof=dispatch_proof,
            )
        except (BrokerSubmissionUnknown, TimeoutError, ConnectionError) as exc:
            error_code = type(exc).__name__.lower()
            self.state_machine.transition(
                intent_id,
                OrderState.SUBMIT_UNKNOWN,
                source="broker_submit",
                last_error_code=error_code,
                outbox_status="blocked",
            )
            self.store.append_audit(
                "submit_outcome_unknown",
                stored.intent.run_id,
                {
                    "intent_id": intent_id,
                    "client_order_id": stored.intent.client_order_id,
                    "error_code": error_code,
                },
            )
            # Reconcile immediately, but never auto-resubmit.  A later explicit
            # retry still has to reconcile again and prove absence.
            if self.reconciler is not None:
                outcome = self.reconciler.reconcile_intent(intent_id)
                reconciled = True
                latest = self._require_owned_intent(intent_id)
                return SubmissionResult(latest, None, reconciled)
            return SubmissionResult(self._require_owned_intent(intent_id), None, False)
        except BrokerError:
            self.store.freeze("broker_submit_error")
            self.store.append_audit(
                "broker_submit_error",
                stored.intent.run_id,
                {"intent_id": intent_id},
            )
            raise

        self.state_machine.apply_broker_order(
            intent_id, broker_order, source="broker_submit_response"
        )
        self.store.append_audit(
            "paper_order_submitted",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_id": broker_order.broker_order_id,
                "state": broker_order.state.value,
            },
            occurred_at_utc=broker_order.updated_at_utc,
        )
        return SubmissionResult(
            self._require_owned_intent(intent_id), broker_order, reconciled
        )

    def retry_submit_unknown(
        self,
        intent_id: str,
        *,
        dispatch_context: RiskContext,
        arm_token: PaperArmToken | str,
    ) -> SubmissionResult:
        """Retry once only after a fresh authoritative absent reconciliation."""

        return self.submit_intent(
            intent_id,
            dispatch_context=dispatch_context,
            arm_token=arm_token,
            allow_retry_after_confirmed_absent=True,
        )

    def retire_unsubmitted_revoked_entry(self, intent_id: str) -> StoredIntent:
        """Retire a controller-revoked ENTRY only after exact broker absence."""

        self._require_cleanup_writer()
        stored = self._require_owned_intent(intent_id)
        binding = stored.approval_snapshot.get("percentage_execution_authority")
        if (
            stored.intent.purpose is not OrderPurpose.ENTRY
            or stored.state is not OrderState.PERSISTED
            or stored.submission_attempts != 0
            or stored.broker_order_id is not None
            or not isinstance(binding, Mapping)
            or not isinstance(binding.get("controller_revision"), int)
            or isinstance(binding.get("controller_revision"), bool)
        ):
            raise ExecutionError("only an untouched persisted entry can be retired")
        try:
            broker_order = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            raise ExecutionError("revoked entry broker lookup is uncertain") from None
        if broker_order is not None:
            raise ExecutionError("revoked entry client ID exists at the broker")
        now = require_utc(self.clock(), "clock")
        self.state_machine.transition(
            intent_id,
            OrderState.REJECTED,
            source="retire_controller_revoked_entry",
            occurred_at_utc=now,
            last_error_code="controller_revoked_before_dispatch",
            outbox_status="blocked",
        )
        self.store.append_audit(
            "controller_revoked_entry_retired",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_confirmed_absent": True,
                "submission_attempts": 0,
                "broker_mutations": 0,
            },
            occurred_at_utc=now,
        )
        return self._require_owned_intent(intent_id)

    def retire_unconsumed_entry_dispatch(self, intent_id: str) -> StoredIntent:
        """Retire an expired reservation whose proof never reached a broker call."""

        self._require_cleanup_writer()
        stored = self._require_owned_intent(intent_id)
        binding = stored.approval_snapshot.get("percentage_execution_authority")
        if (
            stored.intent.purpose is not OrderPurpose.ENTRY
            or stored.state is not OrderState.SUBMITTING
            or stored.submission_attempts != 1
            or stored.broker_order_id is not None
            or not isinstance(binding, Mapping)
            or not isinstance(binding.get("controller_revision"), int)
            or isinstance(binding.get("controller_revision"), bool)
        ):
            raise ExecutionError("entry dispatch is not safely retireable")
        proof = self.store._latest_dispatch_proof_status(intent_id, action="submit")
        now = require_utc(self.clock(), "clock")
        if (
            proof is None
            or proof["proof_count"] != 1
            or proof["consumed_at_utc"] is not None
            or proof["expires_at_utc"] > now
        ):
            raise ExecutionError("entry dispatch proof is live or possibly consumed")
        try:
            broker_order = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            raise ExecutionError("reserved entry broker lookup is uncertain") from None
        if broker_order is not None:
            raise ExecutionError("reserved entry client ID exists at the broker")
        self.state_machine.transition(
            intent_id,
            OrderState.REJECTED,
            source="retire_unconsumed_entry_dispatch",
            occurred_at_utc=now,
            last_error_code="dispatch_proof_expired_unconsumed",
            outbox_status="blocked",
        )
        self.store.append_audit(
            "unconsumed_entry_dispatch_retired",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_confirmed_absent": True,
                "dispatch_proof_consumed": False,
                "broker_mutations": 0,
            },
            occurred_at_utc=now,
        )
        return self._require_owned_intent(intent_id)

    def retire_unconsumed_exit_dispatch(self, intent_id: str) -> StoredIntent:
        """Retire an expired owner-exit reservation proven absent at the broker."""

        self._require_cleanup_writer()
        stored = self._require_owned_intent(intent_id)
        if (
            stored.intent.purpose is not OrderPurpose.EXIT
            or stored.state is not OrderState.SUBMITTING
            or stored.submission_attempts != 1
            or stored.broker_order_id is not None
            or stored.approval_snapshot.get("emergency_cleanup") is not True
        ):
            raise ExecutionError("exit dispatch is not safely retireable")
        proof = self.store._latest_dispatch_proof_status(intent_id, action="submit")
        now = require_utc(self.clock(), "clock")
        if (
            proof is None
            or proof["proof_count"] != 1
            or proof["consumed_at_utc"] is not None
            or proof["expires_at_utc"] > now
        ):
            raise ExecutionError("exit dispatch proof is live or possibly consumed")
        try:
            broker_order = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            raise ExecutionError("reserved exit broker lookup is uncertain") from None
        if broker_order is not None:
            raise ExecutionError("reserved exit client ID exists at the broker")
        self.state_machine.transition(
            intent_id,
            OrderState.REJECTED,
            source="retire_unconsumed_exit_dispatch",
            occurred_at_utc=now,
            last_error_code="dispatch_proof_expired_unconsumed",
            outbox_status="blocked",
        )
        self.store.append_audit(
            "unconsumed_exit_dispatch_retired",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_confirmed_absent": True,
                "dispatch_proof_consumed": False,
                "broker_mutations": 0,
            },
            occurred_at_utc=now,
        )
        return self._require_owned_intent(intent_id)

    def retry_owned_cancel_dispatch(
        self,
        intent_id: str,
        *,
        run_id: str,
    ) -> tuple[BrokerOrder, bool]:
        """Resolve or retry one exact-owner cancel within a fixed proof cap.

        Expired unconsumed proofs prove that their SDK boundary was not
        reached.  A consumed proof is outcome-unknown, so every retry still
        requires fresh exact broker identity and working-state truth.  After
        the cap, recovery remains read-only and asks the owner to cancel the
        exact paper order in the broker portal.
        """

        self._require_cleanup_writer()
        stored = self._require_owned_intent(intent_id)
        if (
            stored.intent.run_id != run_id
            or stored.state is not OrderState.CANCEL_PENDING
            or stored.broker_order_id is None
        ):
            raise ExecutionError("owned cancel is not restart-retryable")
        proof = self.store._latest_dispatch_proof_status(intent_id, action="cancel")
        now = require_utc(self.clock(), "clock")
        if (
            proof is None
            or proof["proof_count"] >= _MAX_AUTOMATIC_OWNER_CANCEL_PROOFS
            or (
                proof["consumed_at_utc"] is None
                and proof["expires_at_utc"] > now
            )
        ):
            raise ExecutionError("owned cancel proof is live or retry cap was reached")
        try:
            current = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            raise ExecutionError("owned cancel broker lookup is uncertain") from None
        if current is None:
            raise ExecutionError("owned cancel broker identity is not retryable")
        if (
            current.broker_order_id != stored.broker_order_id
            or current.client_order_id != stored.intent.client_order_id
            or current.symbol != stored.intent.symbol
            or current.side is not stored.intent.side
        ):
            raise ExecutionError("owned cancel broker identity is not retryable")
        if current.state in TERMINAL_ORDER_STATES:
            self.state_machine.apply_broker_order(
                intent_id,
                current,
                source="owner_cancel_restart_truth",
            )
            return current, False
        if current.state not in {
                OrderState.ACCEPTED,
                OrderState.NEW,
                OrderState.PARTIALLY_FILLED,
                OrderState.REPLACED,
                OrderState.SUSPENDED,
            }:
            raise ExecutionError("owned cancel broker identity is not retryable")
        now = require_utc(self.clock(), "clock")
        dispatch_proof = self.store._issue_dispatch_proof(
            intent_id,
            action="cancel",
            now_utc=now,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=self.lease._authority_acquisition_token(),
            clock=self.clock,
        )
        try:
            canceled = self.broker.cancel_order(
                stored.intent.client_order_id,
                dispatch_proof=dispatch_proof,
            )
        except BrokerError:
            self.store.freeze("cancel_retry_outcome_unknown")
            raise
        self.state_machine.apply_broker_order(
            intent_id,
            canceled,
            source="owner_cancel_restart_response",
        )
        self.store.append_audit(
            "owned_order_cancel_retried",
            run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "prior_dispatch_proof_consumed": (
                    proof["consumed_at_utc"] is not None
                ),
                "prior_dispatch_proof_count": proof["proof_count"],
                "prior_consumed_proof_count": proof["consumed_count"],
                "recovery_basis": (
                    "exact_live_after_unknown"
                    if proof["consumed_at_utc"] is not None
                    else "expired_unconsumed"
                ),
            },
            occurred_at_utc=canceled.updated_at_utc,
        )
        return canceled, True

    def resolve_owned_cancel_after_retry_cap(
        self,
        intent_id: str,
        *,
        run_id: str,
    ) -> BrokerOrder:
        """Read exact broker truth after automatic cancel authority is exhausted."""

        self._require_cleanup_writer()
        stored = self._require_owned_intent(intent_id)
        if (
            stored.intent.run_id != run_id
            or stored.state is not OrderState.CANCEL_PENDING
            or stored.broker_order_id is None
        ):
            raise ExecutionError("owned cancel is not cap-resolvable")
        proof = self.store._latest_dispatch_proof_status(intent_id, action="cancel")
        if (
            proof is None
            or proof["proof_count"] < _MAX_AUTOMATIC_OWNER_CANCEL_PROOFS
        ):
            raise ExecutionError("owned cancel automatic retry cap is not reached")
        try:
            current = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            raise ExecutionError("owned cancel broker lookup is uncertain") from None
        if current is None:
            raise ExecutionError("owned cancel broker identity is absent")
        if (
            current.broker_order_id != stored.broker_order_id
            or current.client_order_id != stored.intent.client_order_id
            or current.symbol != stored.intent.symbol
            or current.side is not stored.intent.side
        ):
            raise ExecutionError("owned cancel broker identity differs")
        if current.state in TERMINAL_ORDER_STATES:
            self.state_machine.apply_broker_order(
                intent_id,
                current,
                source="owner_cancel_cap_terminal_truth",
            )
            return current
        if current.state not in {
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.REPLACED,
            OrderState.SUSPENDED,
        }:
            raise ExecutionError("owned cancel broker state is uncertain")
        self.store.append_audit(
            "owner_action_required_exact_cancel",
            run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_id": stored.broker_order_id,
                "symbol": stored.intent.symbol,
                "side": stored.intent.side.value,
                "paper_endpoint": self.broker.trading_host,
                "account_scope": "dedicated_enrolled_paper_account",
                "instruction": "cancel_exact_paper_order_then_reconcile",
                "automatic_cancel_proof_cap": _MAX_AUTOMATIC_OWNER_CANCEL_PROOFS,
                "broker_mutations": 0,
            },
            occurred_at_utc=require_utc(self.clock(), "clock"),
        )
        return current

    def cancel_owned_order(
        self, client_order_id: str, *, run_id: str | None = None
    ) -> BrokerOrder:
        # Exact ledger-owned cancellation is a risk-reducing cleanup action and
        # must remain available while the entry authority is frozen.
        self._require_cleanup_writer()
        if not is_owned_client_order_id(client_order_id):
            raise OwnershipViolation(
                "cannot cancel an order outside the AAB4 namespace"
            )
        stored = self.store.get_intent_by_client_order_id(client_order_id)
        if stored is None:
            raise OwnershipViolation(
                "cannot cancel an order absent from the ownership ledger"
            )
        if run_id is not None and stored.intent.run_id != run_id:
            raise OwnershipViolation("order belongs to a different run")
        if stored.state in TERMINAL_ORDER_STATES:
            broker_order = self.broker.get_order_by_client_order_id(client_order_id)
            if broker_order is None:
                raise ExecutionError("terminal local order is absent at broker")
            return broker_order
        if stored.state not in {
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.REPLACED,
            OrderState.SUSPENDED,
        }:
            raise ExecutionError("order is not in an owner-cancelable state")
        self.state_machine.transition(
            stored.intent.intent_id,
            OrderState.CANCEL_PENDING,
            source="owner_cancel",
        )
        dispatch_proof = self.store._issue_dispatch_proof(
            stored.intent.intent_id,
            action="cancel",
            now_utc=self.clock(),
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=self.lease._authority_acquisition_token(),
            clock=self.clock,
        )
        try:
            broker_order = self.broker.cancel_order(
                client_order_id,
                dispatch_proof=dispatch_proof,
            )
        except BrokerError:
            self.store.freeze("cancel_outcome_unknown")
            self.store.append_audit(
                "cancel_outcome_unknown",
                stored.intent.run_id,
                {
                    "intent_id": stored.intent.intent_id,
                    "client_order_id": client_order_id,
                },
            )
            raise
        self.state_machine.apply_broker_order(
            stored.intent.intent_id, broker_order, source="owner_cancel_response"
        )
        event_type = (
            "owned_order_canceled"
            if broker_order.state is OrderState.CANCELED
            else "owned_order_cancel_requested"
        )
        self.store.append_audit(
            event_type,
            stored.intent.run_id,
            {"intent_id": stored.intent.intent_id, "client_order_id": client_order_id},
            occurred_at_utc=broker_order.updated_at_utc,
        )
        return broker_order

    def cancel_owned_orders(self, *, run_id: str) -> tuple[BrokerOrder, ...]:
        results: list[BrokerOrder] = []
        cancelable = {
            OrderState.ACCEPTED,
            OrderState.NEW,
            OrderState.PARTIALLY_FILLED,
            OrderState.REPLACED,
            OrderState.SUSPENDED,
        }
        for stored in self.store.list_intents(run_id=run_id, states=cancelable):
            results.append(
                self.cancel_owned_order(stored.intent.client_order_id, run_id=run_id)
            )
        return tuple(results)

    def close_owned_quantity(
        self,
        exit_candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
    ) -> SubmissionResult:
        """Create and submit only an exit attributable to this run's fill ledger."""

        if exit_candidate.purpose is not OrderPurpose.EXIT:
            raise OwnershipViolation("close_owned_quantity requires an exit candidate")
        owned = self.store.owned_quantity(exit_candidate.run_id, exit_candidate.symbol)
        if (
            owned <= 0
            or exit_candidate.base_quantity is None
            or exit_candidate.base_quantity > owned
            or context.owned_quantity != owned
        ):
            raise OwnershipViolation("requested exit exceeds proven owned quantity")
        actual_now = require_utc(self.clock(), "clock")
        emergency_cleanup = (
            self.store.is_frozen
            or context.kill_switch_active
            or actual_now >= context.run_deadline_at_utc
            or not self.risk_engine.arm_tokens.validate(
                arm_token,
                run_id=context.run_id,
                account_id=context.account_id,
                profile=context.profile,
                now_utc=actual_now,
            )
        )
        if not emergency_cleanup:
            preview = self.risk_engine.evaluate(
                exit_candidate, context, arm_token, _record_audit=False
            )
            if not preview.approved and set(preview.reason_codes) <= (
                _EMERGENCY_BYPASS_REASONS | _EXIT_DATA_QUALITY_BYPASS_REASONS
            ):
                # The exit would be rejected only by transient market-data
                # quality gates.  Route it through the bounded ledger-proven
                # cleanup approval instead of leaving the owned position
                # wedged; ownership, lease, paper host, and regular-hours
                # gates all still apply inside that path.
                emergency_cleanup = True
        if emergency_cleanup:
            self._require_cleanup_writer()
            cleanup_deadline = actual_now + _EMERGENCY_CLEANUP_TTL
            decision, cleanup_context = self._evaluate_emergency_cleanup_exit(
                exit_candidate,
                context,
                arm_token,
                now_utc=actual_now,
                cleanup_deadline_utc=cleanup_deadline,
            )
            intent = build_order_intent(
                exit_candidate,
                decision,
                created_at_utc=actual_now,
                order_type=OrderType.MARKET,
            )
            approval_snapshot = dict(_risk_context_snapshot(cleanup_context))
            approval_snapshot["emergency_cleanup"] = True
            approval_snapshot["cleanup_deadline_at_utc"] = cleanup_deadline
            self.store.persist_intent(
                intent,
                decision,
                exit_candidate,
                approval_expires_at_utc=cleanup_deadline,
                approval_snapshot=approval_snapshot,
                now_utc=actual_now,
            )
            self.store.append_audit(
                "emergency_cleanup_intent_persisted",
                exit_candidate.run_id,
                {
                    "intent_id": intent.intent_id,
                    "symbol": intent.symbol,
                    "quantity": intent.quantity,
                    "cleanup_deadline_at_utc": cleanup_deadline,
                },
                occurred_at_utc=actual_now,
            )
            return self.submit_intent(
                intent.intent_id,
                dispatch_context=cleanup_context,
                arm_token=arm_token,
            )
        decision, intent = self.approve_and_persist(
            exit_candidate, context, arm_token, order_type=OrderType.MARKET
        )
        if intent is None:
            raise ExecutionError(
                "owned exit failed risk gates: " + ",".join(decision.reason_codes)
            )
        return self.submit_intent(
            intent.intent_id,
            dispatch_context=context,
            arm_token=arm_token,
        )

    def retire_unsubmitted_expired_exit(self, intent_id: str) -> StoredIntent:
        """Terminally reject an owned exit intent that expired unsubmitted.

        A dispatch-stage freeze can strand an emergency-cleanup exit in
        ``PERSISTED`` with an already-expired fifteen-second approval; every
        later recovery attempt then collides with its durable reservation and
        the position stays open (observed 2026-07-28).  Retirement is only
        allowed when nothing could have reached the broker: exact ownership,
        ``PERSISTED`` state, an exit purpose, zero submission attempts, no
        broker order id, an expired approval, and reconciler-confirmed
        absence of the client order id at the broker.
        """

        stored = self._require_owned_intent(intent_id)
        now = require_utc(self.clock(), "clock")
        if (
            stored.state is not OrderState.PERSISTED
            or stored.intent.purpose is not OrderPurpose.EXIT
            or stored.submission_attempts != 0
            or stored.broker_order_id is not None
        ):
            raise ExecutionError(
                "only an unsubmitted persisted exit intent can be retired"
            )
        if now < stored.approval_expires_at_utc:
            raise ExecutionError("exit intent approval has not expired")
        if self.reconciler is None:
            raise ExecutionError("intent retirement requires a reconciler")
        outcome = self.reconciler.reconcile_intent(intent_id)
        stored = self._require_owned_intent(intent_id)
        if stored.state is not OrderState.PERSISTED:
            # Reconciliation discovered live broker truth; never override it.
            return stored
        if outcome.found or not outcome.confirmed_absent:
            raise ExecutionError(
                "broker state must confirm the retired exit is absent"
            )
        self.state_machine.transition(
            intent_id,
            OrderState.REJECTED,
            source="retire_unsubmitted_expired_exit",
            occurred_at_utc=now,
            last_error_code="approval_expired_before_submission",
        )
        self.store.append_audit(
            "unsubmitted_expired_exit_retired",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "approval_expires_at_utc": stored.approval_expires_at_utc,
            },
            occurred_at_utc=now,
        )
        return self._require_owned_intent(intent_id)

    def _evaluate_emergency_cleanup_exit(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        *,
        now_utc: datetime,
        cleanup_deadline_utc: datetime,
        intent_id: str | None = None,
    ) -> tuple[RiskDecision, RiskContext]:
        """Authorize only a short-lived, ledger-bounded risk-reducing exit."""

        now = require_utc(now_utc, "now_utc")
        deadline = require_utc(cleanup_deadline_utc, "cleanup_deadline_utc")
        if (
            candidate.purpose is not OrderPurpose.EXIT
            or candidate.side.value != "sell"
            or candidate.base_quantity is None
            or deadline <= now
            or deadline - now > _EMERGENCY_CLEANUP_TTL
        ):
            raise OwnershipViolation("invalid emergency cleanup authority")
        owned = self.store.owned_quantity(candidate.run_id, candidate.symbol)
        if (
            owned <= 0
            or candidate.base_quantity > owned
            or context.owned_quantity != owned
        ):
            raise OwnershipViolation("emergency exit exceeds proven owned quantity")
        if intent_id is not None and not self.store.dispatch_uniqueness_ok(intent_id):
            raise OwnershipViolation(
                "emergency exit lacks an exclusive durable quantity reservation"
            )
        lease_held = self.store.lease_is_held(
            self.lease.name,
            self.lease.owner_id,
            self.lease._authority_acquisition_token(),
            now_utc=now,
        )
        effective_context = replace(
            context,
            now_utc=now,
            run_deadline_at_utc=deadline,
            lease_held=lease_held,
            owned_quantity=owned,
        )
        baseline = self.risk_engine.evaluate(
            candidate,
            effective_context,
            arm_token,
        )
        unexpected = (
            set(baseline.reason_codes)
            - _EMERGENCY_BYPASS_REASONS
            - _EXIT_DATA_QUALITY_BYPASS_REASONS
        )
        if unexpected:
            self.store.append_audit(
                "emergency_cleanup_rejected",
                candidate.run_id,
                {
                    "candidate_id": candidate.stable_id,
                    "reason_codes": tuple(sorted(unexpected)),
                },
                occurred_at_utc=now,
            )
            raise ExecutionFrozen(
                "emergency cleanup failed gates: " + ",".join(sorted(unexpected))
            )
        if baseline.approved:
            return baseline, effective_context
        decision = RiskDecision(
            decision_id="risk_"
            + stable_digest(
                {
                    "baseline_decision_id": baseline.decision_id,
                    "candidate_id": candidate.stable_id,
                    "cleanup_deadline_at_utc": deadline,
                    "quantity": candidate.base_quantity,
                },
                24,
            ),
            candidate_id=candidate.stable_id,
            approved=True,
            reason_codes=("emergency_cleanup_approved",),
            profile=context.profile,
            policy_hash=baseline.policy_hash,
            decided_at_utc=now,
            approved_quantity=candidate.base_quantity,
        )
        self.store.append_audit(
            "emergency_cleanup_approved",
            candidate.run_id,
            {
                "decision_id": decision.decision_id,
                "candidate_id": candidate.stable_id,
                "bypassed_reason_codes": tuple(sorted(set(baseline.reason_codes))),
                "cleanup_deadline_at_utc": deadline,
                "quantity": candidate.base_quantity,
            },
            occurred_at_utc=now,
        )
        return decision, effective_context

    def _revalidate_dispatch(
        self,
        stored: StoredIntent,
        context: RiskContext,
        arm_token: PaperArmToken | str,
    ) -> None:
        """Re-run every mutable risk gate immediately before transport."""

        if not isinstance(context, RiskContext):
            raise TypeError("dispatch_context must be a complete RiskContext")
        actual_now = require_utc(self.clock(), "clock")
        if abs(context.now_utc - actual_now) > self.risk_engine.config.max_quote_age:
            self._freeze_dispatch(
                stored,
                "dispatch_context_stale",
                {"context_now_utc": context.now_utc, "clock_now_utc": actual_now},
                occurred_at_utc=actual_now,
            )
        if context.run_id != stored.intent.run_id:
            self._freeze_dispatch(
                stored,
                "dispatch_run_mismatch",
                {"context_run_id": context.run_id},
                occurred_at_utc=actual_now,
            )
        # The caller-supplied context is evidence, never a time authority.
        # An old-but-plausible context cannot extend a durable approval.
        if actual_now >= stored.approval_expires_at_utc:
            self._freeze_dispatch(
                stored,
                "dispatch_approval_expired",
                {"approval_expires_at_utc": stored.approval_expires_at_utc},
                occurred_at_utc=actual_now,
            )

        try:
            ledger_metrics = self.store.ledger_risk_metrics(
                run_id=stored.intent.run_id,
                symbol=stored.intent.symbol,
                now_utc=actual_now,
                observed_future_tolerance=self.risk_engine.config.max_quote_age,
            )
            durable_submissions = self.store.submissions_today(now_utc=actual_now)
            durable_unique = self.store.dispatch_uniqueness_ok(stored.intent.intent_id)
        except StorageError:
            self._freeze_dispatch(
                stored,
                "dispatch_ledger_invalid",
                {},
                occurred_at_utc=actual_now,
            )
        mark_exposure = Decimal("0")
        if context.quote_ask is not None:
            mark_exposure = abs(ledger_metrics["owned_quantity"]) * context.quote_ask
        durable_exposure = max(ledger_metrics["current_gross_notional"], mark_exposure)
        unrealized_loss = Decimal("0")
        if context.quote_bid is not None:
            unrealized_loss = max(
                Decimal("0"),
                ledger_metrics["owned_cost_notional"]
                - abs(ledger_metrics["owned_quantity"]) * context.quote_bid,
            )
        durable_daily_loss = ledger_metrics["daily_loss"] + unrealized_loss
        effective_context = replace(
            context,
            # RiskEngine freshness and token checks must share the executor's
            # authoritative instant.  Otherwise context skew and quote age can
            # stack into a fail-open freshness window.
            now_utc=actual_now,
            lease_held=(
                context.lease_held
                and self.store.lease_is_held(
                    self.lease.name,
                    self.lease.owner_id,
                    self.lease._authority_acquisition_token(),
                    now_utc=actual_now,
                )
            ),
            duplicate_free=context.duplicate_free and durable_unique,
            current_gross_notional=max(
                context.current_gross_notional, durable_exposure
            ),
            current_positions=max(
                context.current_positions,
                ledger_metrics["current_positions"],
            ),
            submissions_today=max(context.submissions_today, durable_submissions),
            round_trips_today=max(
                context.round_trips_today,
                ledger_metrics["round_trips_today"],
            ),
            daily_loss=max(context.daily_loss, durable_daily_loss),
            owned_quantity=ledger_metrics["owned_quantity"],
        )
        percentage_binding = stored.approval_snapshot.get(
            "percentage_execution_authority"
        )
        if isinstance(percentage_binding, Mapping):
            fresh_decision_id = self._revalidate_percentage_dispatch(
                stored,
                effective_context,
                arm_token,
                percentage_binding,
                actual_now,
            )
        else:
            fresh_decision = self.risk_engine.evaluate(
                stored.candidate, effective_context, arm_token
            )
            if not fresh_decision.approved:
                self._freeze_dispatch(
                    stored,
                    "dispatch_risk_rejected",
                    {"reason_codes": fresh_decision.reason_codes},
                    occurred_at_utc=actual_now,
                )
            if (
                fresh_decision.policy_hash != stored.risk_decision.policy_hash
                or fresh_decision.approved_notional != stored.intent.notional
                or fresh_decision.approved_quantity != stored.intent.quantity
            ):
                self._freeze_dispatch(
                    stored,
                    "dispatch_approval_changed",
                    {
                        "fresh_policy_hash": fresh_decision.policy_hash,
                        "persisted_policy_hash": stored.risk_decision.policy_hash,
                        "fresh_notional": fresh_decision.approved_notional,
                        "persisted_notional": stored.intent.notional,
                        "fresh_quantity": fresh_decision.approved_quantity,
                        "persisted_quantity": stored.intent.quantity,
                    },
                    occurred_at_utc=actual_now,
                )
            fresh_decision_id = fresh_decision.decision_id
        self.store.append_audit(
            "dispatch_risk_revalidated",
            stored.intent.run_id,
            {
                "intent_id": stored.intent.intent_id,
                "fresh_decision_id": fresh_decision_id,
                "approval_expires_at_utc": stored.approval_expires_at_utc,
                "durable_submissions_today": durable_submissions,
                "durable_current_positions": ledger_metrics["current_positions"],
                "durable_current_gross_notional": durable_exposure,
                "durable_round_trips_today": ledger_metrics["round_trips_today"],
                "durable_daily_loss": durable_daily_loss,
            },
            occurred_at_utc=actual_now,
        )

    def _revalidate_percentage_dispatch(
        self,
        stored: StoredIntent,
        context: RiskContext,
        arm_token: PaperArmToken | str,
        binding: Mapping[str, Any],
        now_utc: datetime,
    ) -> str:
        """Re-prove one consumed immutable V8 authority before transport."""

        authority_id = binding.get("authority_id")
        authority = (
            self.store.percentage_execution_authority(authority_id)
            if isinstance(authority_id, str)
            else None
        )
        sized_sha256 = hashlib.sha256(
            canonical_json(stored.candidate.to_dict()).encode("utf-8")
        ).hexdigest()
        bound_names = (
            "authority_sha256",
            "source_candidate_sha256",
            "sized_candidate_sha256",
            "candidate_proof_sha256",
            "policy_sha256",
            "snapshot_sha256",
            "request_sha256",
            "decision_sha256",
            "controller_revision",
        )
        try:
            valid = bool(
                authority is not None
                and authority.get("consumed_by_intent_id") == stored.intent.intent_id
                and all(
                    binding.get(name) == authority.get(name) for name in bound_names
                )
                and authority.get("sized_candidate_sha256") == sized_sha256
                and authority.get("policy_sha256") == stored.risk_decision.policy_hash
                and Decimal(str(authority.get("approved_quantity")))
                == stored.intent.quantity
                and stored.risk_decision.approved_quantity == stored.intent.quantity
                and require_utc(
                    datetime.fromisoformat(str(authority.get("expires_at_utc"))),
                    "percentage authority expiry",
                )
                > now_utc
            )
        except (ArithmeticError, KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            self._freeze_dispatch(
                stored,
                "dispatch_percentage_authority_invalid",
                {"authority_id": authority_id},
                occurred_at_utc=now_utc,
            )
        reasons = self.risk_engine.percentage_execution_invariant_reasons(
            stored.candidate,
            context,
            arm_token,
        )
        if reasons:
            self._freeze_dispatch(
                stored,
                "dispatch_risk_rejected",
                {"reason_codes": reasons, "authority_id": authority_id},
                occurred_at_utc=now_utc,
            )
        self.store.append_audit(
            "percentage_execution_authority_revalidated",
            stored.intent.run_id,
            {
                "intent_id": stored.intent.intent_id,
                "authority_id": authority_id,
                "decision_sha256": authority["decision_sha256"],  # type: ignore[index]
            },
            occurred_at_utc=now_utc,
        )
        return "percentage_" + str(authority["decision_sha256"])[:24]  # type: ignore[index]

    def _freeze_dispatch(
        self,
        stored: StoredIntent,
        reason: str,
        details: Mapping[str, Any],
        *,
        occurred_at_utc: datetime,
    ) -> None:
        self.store.freeze(reason, now_utc=occurred_at_utc)
        self.store.append_audit(
            "dispatch_blocked",
            stored.intent.run_id,
            {"intent_id": stored.intent.intent_id, "reason": reason, **details},
            occurred_at_utc=occurred_at_utc,
        )
        raise ExecutionFrozen(reason)

    def _dispatch_context_with_fresh_quote(
        self,
        stored: StoredIntent,
        context: RiskContext,
    ) -> RiskContext:
        """Substitute freshly re-read price truth for an aged decision quote.

        Every dispatch-time gate (risk revalidation, pre-submit broker truth,
        and the final dispatch window) then evaluates the same current
        observation instead of an aged one.  When the decision quote is still
        fresh, or no refresher is configured, the context is returned
        unchanged so existing behavior is byte-for-byte preserved.
        """

        now = require_utc(self.clock(), "clock")
        max_age = self.risk_engine.config.max_quote_age
        quote_time = context.quote_observed_at_utc
        # The risk gate measures staleness against ``context.now_utc``, not this
        # executor's clock, and ``_revalidate_dispatch`` tolerates the two
        # differing by up to ``max_quote_age``.  Judging freshness on this clock
        # alone let a quote that reads fresh here be rejected as stale one call
        # later, which silently disabled this whole refresh path on 2026-08-19.
        # Decide on whichever basis is furthest ahead so that can never recur.
        staleness_now = max(now, context.now_utc)
        fresh_enough = (
            quote_time is not None
            and quote_time <= staleness_now
            and staleness_now - quote_time < max_age
        )
        if fresh_enough or self.quote_refresher is None:
            return context
        refreshed = self._refreshed_dispatch_quote(
            stored,
            context,
            now_utc=now,
            staleness_now_utc=staleness_now,
        )
        return replace(
            context,
            quote_bid=refreshed.bid,
            quote_ask=refreshed.ask,
            quote_observed_at_utc=refreshed.event_at,
        )

    def _refreshed_dispatch_quote(
        self,
        stored: StoredIntent,
        context: RiskContext,
        *,
        now_utc: datetime,
        staleness_now_utc: datetime,
    ):
        """Re-read decision-grade price truth immediately before dispatch.

        The executor already re-reads account, clock, asset, order, and
        position truth here; the decision quote was the one input judged
        stale against an advancing clock while the executor's own pipeline
        spent the freshness budget (observed 2026-08-17: a 5.453s-old quote
        against a 5.000s bound, with zero broker mutations).  Re-reading it
        removes that self-inflicted staleness without weakening any bound:
        the fresh quote must satisfy the same freshness and spread limits,
        and an entry is a market order, so the fresh ask must additionally
        stay within a bounded drift of the price the position was sized
        against.  That drift bound is strictly smaller than the sizing
        headroom in ``percent_equity_risk``, so the registered notional caps
        continue to hold without resizing.
        """

        refresher = self.quote_refresher
        assert refresher is not None  # guarded by the caller
        symbol = stored.intent.symbol
        try:
            refreshed = refresher(symbol)
        except Exception:
            self._freeze_dispatch(
                stored,
                "dispatch_quote_refresh_failed",
                {"symbol": symbol},
                occurred_at_utc=now_utc,
            )
        max_age = self.risk_engine.config.max_quote_age
        observed = getattr(refreshed, "event_at", None)
        bid = getattr(refreshed, "bid", None)
        ask = getattr(refreshed, "ask", None)
        if (
            getattr(refreshed, "symbol", None) != symbol
            or not isinstance(observed, datetime)
            or observed.tzinfo is None
            or bid is None
            or ask is None
            or bid <= 0
            or ask <= bid
        ):
            self._freeze_dispatch(
                stored,
                "dispatch_quote_refresh_invalid",
                {"symbol": symbol},
                occurred_at_utc=now_utc,
            )
        observed = observed.astimezone(timezone.utc)
        # Reject a future quote under the stricter basis and an aged one under
        # the more advanced basis, so the replacement satisfies this gate and
        # the downstream risk evaluation alike.
        if (
            observed > min(now_utc, staleness_now_utc)
            or staleness_now_utc - observed >= max_age
        ):
            self._freeze_dispatch(
                stored,
                "dispatch_risk_rejected",
                {"reason_codes": ("quote_stale",)},
                occurred_at_utc=now_utc,
            )
        spread_bps = ((ask - bid) / ((ask + bid) / Decimal("2"))) * Decimal("10000")
        if spread_bps > self.risk_engine.config.max_spread_bps:
            self._freeze_dispatch(
                stored,
                "dispatch_risk_rejected",
                {"reason_codes": ("spread_too_wide",)},
                occurred_at_utc=now_utc,
            )
        # A market entry has no limit price, so the fresh ask must stay within
        # a bounded distance of the reference the risk decision was sized
        # against.  Favorable movement is unbounded for a long entry.
        reference = context.quote_ask
        if reference is not None and ask > reference * (
            Decimal("1") + _DISPATCH_PRICE_DRIFT_TOLERANCE
        ):
            self._freeze_dispatch(
                stored,
                "dispatch_quote_drift_exceeded",
                {
                    "symbol": symbol,
                    "approved_reference": reference,
                    "dispatch_ask": ask,
                },
                occurred_at_utc=now_utc,
            )
        self.store.append_audit(
            "dispatch_quote_refreshed",
            stored.intent.run_id,
            {
                "intent_id": stored.intent.intent_id,
                "symbol": symbol,
                "dispatch_quote_event_id": getattr(refreshed, "event_id", None),
                "dispatch_quote_event_at_utc": observed,
                "dispatch_bid": bid,
                "dispatch_ask": ask,
                "dispatch_spread_bps": spread_bps,
                "approved_reference": reference,
            },
            occurred_at_utc=now_utc,
        )
        return refreshed

    def _require_final_dispatch_window(
        self,
        stored: StoredIntent,
        context: RiskContext,
        *,
        broker_clock: BrokerClock,
        now_utc: datetime,
        emergency_cleanup: bool = False,
    ) -> datetime:
        """Recheck every time boundary and return the proof's hard cutoff.

        An emergency-cleanup exit does not require a fresh decision quote: the
        pre-submit broker snapshot reads are independently freshness-checked
        and are the real-time authority for a ledger-bounded market flatten.
        Session-hours and broker-clock boundaries always apply.
        """

        now = require_utc(now_utc, "now_utc")
        if now >= stored.approval_expires_at_utc or now >= context.run_deadline_at_utc:
            self._freeze_dispatch(
                stored,
                "dispatch_approval_expired",
                {
                    "approval_expires_at_utc": stored.approval_expires_at_utc,
                    "run_deadline_at_utc": context.run_deadline_at_utc,
                },
                occurred_at_utc=now,
            )
        quote_time = context.quote_observed_at_utc
        max_age = self.risk_engine.config.max_quote_age
        if not emergency_cleanup and (
            quote_time is None or quote_time > now or now - quote_time >= max_age
        ):
            self._freeze_dispatch(
                stored,
                "dispatch_risk_rejected",
                {"reason_codes": ("quote_stale",)},
                occurred_at_utc=now,
            )
        if not context.market_open or (
            get_risk_profile(self.risk_engine.config.profile).regular_hours_only
            and not context.regular_hours
        ):
            self._freeze_dispatch(
                stored,
                "dispatch_risk_rejected",
                {"reason_codes": ("market_closed", "outside_regular_hours")},
                occurred_at_utc=now,
            )
        if (
            not broker_clock.is_open
            # The broker's authoritative clock can be slightly ahead of the
            # local host.  Accept only the same bounded skew as the configured
            # quote-freshness envelope; anything beyond it remains fail-closed.
            or broker_clock.timestamp_utc - now > max_age
            or now - broker_clock.timestamp_utc >= max_age
            or now >= broker_clock.next_close_utc
        ):
            self._freeze_dispatch(
                stored,
                "pre_submit_clock_invalid",
                {},
                occurred_at_utc=now,
            )
        cutoffs = [
            stored.approval_expires_at_utc,
            context.run_deadline_at_utc,
            broker_clock.next_close_utc,
            min(broker_clock.timestamp_utc, now) + max_age,
        ]
        if not emergency_cleanup and quote_time is not None:
            cutoffs.append(quote_time + max_age)
        return min(cutoffs)

    def _pre_submit_broker_truth(
        self,
        stored: StoredIntent,
        context: RiskContext,
        arm_token: PaperArmToken | str | None,
        *,
        emergency_cleanup: bool = False,
    ) -> BrokerClock:
        """Recheck time-sensitive broker and capability truth at dispatch."""

        read_started_at = require_utc(self.clock(), "clock")
        # The five truth reads are independent GETs whose combined duration is
        # charged against max_quote_age below; issue them together so the
        # freshness budget is spent on market truth, not sequential transport.
        try:
            with ThreadPoolExecutor(
                max_workers=5, thread_name_prefix="pre-submit-truth"
            ) as reads:
                account_read = reads.submit(self.broker.get_account)
                clock_read = reads.submit(self.broker.get_clock)
                asset_read = reads.submit(
                    self.broker.get_asset, stored.intent.symbol
                )
                open_orders_read = reads.submit(self.broker.list_open_orders)
                positions_read = reads.submit(self.broker.list_positions)
                account = account_read.result()
                broker_clock = clock_read.result()
                asset = asset_read.result()
                open_orders = open_orders_read.result()
                positions = positions_read.result()
        except BrokerError:
            self.store.freeze("pre_submit_broker_read_failed", now_utc=read_started_at)
            raise ExecutionFrozen(
                "pre-submit broker truth could not be established"
            ) from None
        now = require_utc(self.clock(), "clock")
        max_age = self.risk_engine.config.max_quote_age
        strict_snapshot_times = (
            account.observed_at_utc,
            asset.observed_at_utc,
            *(position.observed_at_utc for position in positions),
        )
        if (
            now < read_started_at
            or now - read_started_at >= max_age
            or any(
                observed > now or now - observed >= max_age
                for observed in strict_snapshot_times
            )
            or broker_clock.timestamp_utc - now > max_age
            or now - broker_clock.timestamp_utc >= max_age
        ):
            self._freeze_dispatch(
                stored,
                "pre_submit_snapshot_stale",
                {
                    "read_started_at_utc": read_started_at,
                    "read_finished_at_utc": now,
                },
                occurred_at_utc=now,
            )
        self._require_final_dispatch_window(
            stored,
            context,
            broker_clock=broker_clock,
            now_utc=now,
            emergency_cleanup=emergency_cleanup,
        )
        expected_account = self.risk_engine.config.expected_account_id
        safe = True
        reason = "pre_submit_failed"
        if expected_account is None or account.account_id != expected_account:
            safe = False
            reason = "pre_submit_account_mismatch"
        elif account.status.lower() != "active":
            safe = False
            reason = "pre_submit_account_inactive"
        elif not emergency_cleanup and not self.risk_engine.arm_tokens.validate(
            arm_token,
            run_id=stored.intent.run_id,
            account_id=account.account_id,
            profile=self.risk_engine.config.profile,
            now_utc=now,
        ):
            safe = False
            reason = "pre_submit_arm_invalid"
        elif (
            asset.symbol != stored.intent.symbol
            or asset.asset_class != "us_equity"
            or not asset.is_etf
            or asset.is_leveraged
            or asset.status.lower() != "active"
            or not asset.tradable
            or (stored.intent.notional is not None and not asset.fractionable)
        ):
            safe = False
            reason = "pre_submit_asset_invalid"
        elif stored.intent.purpose is OrderPurpose.ENTRY:
            percentage_binding = stored.approval_snapshot.get(
                "percentage_execution_authority"
            )
            if isinstance(percentage_binding, Mapping):
                authority_id = percentage_binding.get("authority_id")
                authority = (
                    self.store.percentage_execution_authority(authority_id)
                    if isinstance(authority_id, str)
                    else None
                )
                try:
                    quantity = Decimal(str(stored.intent.quantity))
                    current_ask = Decimal(str(context.quote_ask))
                    original_worst_price = Decimal(
                        str(authority["worst_case_entry_price"])  # type: ignore[index]
                    )
                    original_risk_per_share = Decimal(
                        str(authority["risk_per_share"])  # type: ignore[index]
                    )
                    original_risk_equity = Decimal(
                        str(authority["risk_equity"])  # type: ignore[index]
                    )
                    risk_per_trade_pct = Decimal(
                        str(authority["risk_per_trade_pct"])  # type: ignore[index]
                    )
                    drawdown_multiplier = Decimal(
                        str(authority["drawdown_multiplier"])  # type: ignore[index]
                    )
                    position_pct = Decimal(
                        str(authority["max_position_notional_pct"])  # type: ignore[index]
                    )
                    reserve_factor = Decimal(
                        str(authority["buying_power_reserve_factor"])  # type: ignore[index]
                    )
                    leverage_cap = Decimal(
                        str(authority["leverage_cap"])  # type: ignore[index]
                    )
                    risk_equity = min(
                        original_risk_equity,
                        account.equity,
                        account.last_equity,
                    )
                    worst_price = max(original_worst_price, current_ask)
                    entry_notional = quantity * worst_price
                    adverse_price_delta = max(
                        Decimal("0"), current_ask - original_worst_price
                    )
                    current_stop_risk = quantity * (
                        original_risk_per_share + adverse_price_delta
                    )
                    percentage_safe = bool(
                        authority is not None
                        and account.order_entry_eligible
                        and quantity > 0
                        and risk_equity > 0
                        and reserve_factor == Decimal("0.90")
                        and leverage_cap == Decimal("1.0")
                        and entry_notional <= risk_equity * position_pct
                        and entry_notional <= risk_equity * leverage_cap
                        and entry_notional <= account.buying_power * reserve_factor
                        and current_stop_risk
                        <= risk_equity * risk_per_trade_pct * drawdown_multiplier
                    )
                except (ArithmeticError, KeyError, TypeError, ValueError):
                    percentage_safe = False
                if not percentage_safe:
                    safe = False
                    reason = "pre_submit_percentage_risk_invalid"
            else:
                entry_notional = stored.intent.notional
                if entry_notional is None and stored.intent.quantity is not None:
                    if context.quote_ask is not None:
                        entry_notional = stored.intent.quantity * context.quote_ask
                cash_cap = (
                    account.cash * self.risk_engine.config.max_order_fraction_of_cash
                )
                if (
                    entry_notional is None
                    or account.cash <= 0
                    or entry_notional > cash_cap
                ):
                    safe = False
                    reason = "pre_submit_cash_invalid"
        if safe:
            for order in open_orders:
                local = self.store.get_intent_by_client_order_id(order.client_order_id)
                if (
                    not is_owned_client_order_id(order.client_order_id)
                    or local is None
                    or order.symbol != local.intent.symbol
                    or order.side is not local.intent.side
                    or (
                        local.broker_order_id is not None
                        and order.broker_order_id != local.broker_order_id
                    )
                    or (
                        order.run_id is not None and order.run_id != local.intent.run_id
                    )
                ):
                    safe = False
                    reason = "pre_submit_order_conflict"
                    break
        if safe:
            local_positions = self.store.owned_positions(stored.intent.run_id)
            position_symbols = [position.symbol for position in positions]
            if len(position_symbols) != len(set(position_symbols)):
                safe = False
                reason = "pre_submit_position_conflict"
                broker_positions = {}
            else:
                broker_positions = {
                    position.symbol: position.quantity for position in positions
                }
            if local_positions != broker_positions:
                safe = False
                reason = "pre_submit_position_conflict"
        if not safe:
            self.store.freeze(reason, now_utc=now)
            self.store.append_audit(
                "pre_submit_blocked",
                stored.intent.run_id,
                {"intent_id": stored.intent.intent_id, "reason": reason},
                occurred_at_utc=now,
            )
            raise ExecutionFrozen(reason)
        return broker_clock

    def _require_writer(self) -> None:
        if self.store.is_frozen:
            raise ExecutionFrozen(self.store.freeze_reason or "execution is frozen")
        self.lease.require_held()
        # This accesses the guarded property and therefore performs a fresh
        # endpoint/override check before each write operation.
        _ = self.broker.trading_host

    def require_entry_writer(self) -> None:
        """Expose the exact writer check to the guarded entry composition root."""

        self._require_writer()

    def _consume_final_dispatch_guard(
        self, raw_proof: str, mutation_id: str, action: str
    ) -> bool:
        """Consume the proof at the last local boundary before broker mutation."""

        if action == "submit":
            stored = self.store.get_intent(mutation_id)
        elif action == "cancel":
            stored = self.store.get_intent_by_client_order_id(mutation_id)
        else:
            return False
        if stored is None:
            return False
        return self.store._consume_dispatch_proof(
            raw_proof,
            intent_id=stored.intent.intent_id,
            action=action,
            clock=self.clock,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=self.lease._authority_acquisition_token(),
            require_unfrozen_entry=(
                action == "submit"
                and stored.intent.purpose is OrderPurpose.ENTRY
            ),
        )

    def _require_cleanup_writer(self) -> None:
        """Require the sole writer without blocking exact risk reduction."""

        self.lease.require_held()
        _ = self.broker.trading_host

    def _require_owned_intent(self, intent_id: str) -> StoredIntent:
        stored = self.store.get_intent(intent_id)
        if stored is None or not is_owned_client_order_id(
            stored.intent.client_order_id
        ):
            raise OwnershipViolation("intent is not present in the ownership ledger")
        return stored


# Compatibility-friendly name for callers that prefer the generic noun.
Executor = OrderExecutor
