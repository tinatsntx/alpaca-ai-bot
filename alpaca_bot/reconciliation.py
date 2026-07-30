"""Broker/local reconciliation for startup, reconnect, uncertainty, and shutdown."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Mapping

from .broker import BrokerError, EndpointGuardedBroker, PaperBroker
from .domain import (
    BrokerOrder,
    OrderPurpose,
    OrderSide,
    OrderState,
    OrderType,
    TERMINAL_ORDER_STATES,
    is_owned_client_order_id,
    stable_digest,
)
from .execution import InvalidOrderTransition, OrderStateMachine, OwnershipViolation
from .storage import CoreStore, StorageError, StoredIntent


_RECOVERABLE_STARTUP_FREEZE = "startup_reconciliation_mismatch"
_RECOVERABLE_STARTUP_ERROR_FREEZE = "startup_reconciliation_error"
_RECOVERABLE_STARTUP_FREEZES = frozenset(
    {
        _RECOVERABLE_STARTUP_FREEZE,
        _RECOVERABLE_STARTUP_ERROR_FREEZE,
    }
)
_RECOVERABLE_ZERO_SUBMIT_FREEZE = "paper_validation_failed_safe"
_ZERO_SUBMIT_RECOVERY_ERROR = "broker_confirmed_never_submitted"
_VALIDATION_STRATEGY_ID = "paper_execution_validation"
_VALIDATION_MODEL_ID = "PAPER_EXECUTION_TEST_ONLY"


def _is_recovered_zero_submit_validation_intent(stored: StoredIntent) -> bool:
    return (
        stored.state is OrderState.REJECTED
        and stored.submission_attempts == 0
        and stored.broker_order_id is None
        and stored.last_error_code == _ZERO_SUBMIT_RECOVERY_ERROR
    )


class ReconciliationStatus(str, Enum):
    MATCHED = "matched"
    CONFIRMED_ABSENT = "confirmed_absent"
    MISMATCH = "mismatch"
    AMBIGUOUS = "ambiguous"
    ERROR = "error"


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    intent_id: str
    status: ReconciliationStatus
    broker_order: BrokerOrder | None = None
    reason: str | None = None

    @property
    def found(self) -> bool:
        return self.status is ReconciliationStatus.MATCHED

    @property
    def confirmed_absent(self) -> bool:
        return self.status is ReconciliationStatus.CONFIRMED_ABSENT


@dataclass(frozen=True, slots=True)
class StartupReconciliationReport:
    run_id: str
    ok: bool
    account_matches: bool
    open_order_count: int
    position_count: int
    intent_results: tuple[ReconciliationResult, ...]
    reason_codes: tuple[str, ...]


class Reconciler:
    def __init__(
        self,
        *,
        store: CoreStore,
        broker: PaperBroker,
        state_machine: OrderStateMachine | None = None,
    ) -> None:
        self.store = store
        self.broker = (
            broker if isinstance(broker, EndpointGuardedBroker) else EndpointGuardedBroker(broker)
        )
        self.state_machine = state_machine or OrderStateMachine(store)

    def reconcile_intent(self, intent_id: str) -> ReconciliationResult:
        stored = self.store.get_intent(intent_id)
        if stored is None:
            return ReconciliationResult(
                intent_id, ReconciliationStatus.MISMATCH, reason="local_intent_missing"
            )
        try:
            broker_order = self.broker.get_order_by_client_order_id(
                stored.intent.client_order_id
            )
        except BrokerError:
            self._freeze(
                stored,
                "broker_reconciliation_error",
                {"intent_id": intent_id},
            )
            return ReconciliationResult(
                intent_id, ReconciliationStatus.ERROR, reason="broker_lookup_failed"
            )
        if broker_order is None:
            self.store.append_audit(
                "broker_order_confirmed_absent",
                stored.intent.run_id,
                {
                    "intent_id": intent_id,
                    "client_order_id": stored.intent.client_order_id,
                    "local_state": stored.state.value,
                },
            )
            if stored.state not in {OrderState.SUBMIT_UNKNOWN, OrderState.PERSISTED} and not (
                _is_recovered_zero_submit_validation_intent(stored)
            ):
                self._freeze(
                    stored,
                    "broker_local_order_mismatch",
                    {"intent_id": intent_id, "local_state": stored.state.value},
                )
                return ReconciliationResult(
                    intent_id,
                    ReconciliationStatus.MISMATCH,
                    reason="broker_order_missing_for_local_state",
                )
            return ReconciliationResult(
                intent_id, ReconciliationStatus.CONFIRMED_ABSENT
            )

        if not is_owned_client_order_id(broker_order.client_order_id):
            self._freeze(
                stored,
                "broker_order_ownership_mismatch",
                {"intent_id": intent_id},
            )
            return ReconciliationResult(
                intent_id, ReconciliationStatus.AMBIGUOUS, reason="unowned_client_order_id"
            )
        try:
            self.state_machine.apply_broker_order(
                intent_id, broker_order, source="reconciliation"
            )
        except (InvalidOrderTransition, OwnershipViolation):
            return ReconciliationResult(
                intent_id,
                ReconciliationStatus.MISMATCH,
                broker_order=broker_order,
                reason="identity_or_state_mismatch",
            )

        fill_error = self._record_fill_delta(stored, broker_order)
        if fill_error is not None:
            return ReconciliationResult(
                intent_id,
                ReconciliationStatus.MISMATCH,
                broker_order=broker_order,
                reason=fill_error,
            )
        self.store.append_audit(
            "order_reconciled",
            stored.intent.run_id,
            {
                "intent_id": intent_id,
                "client_order_id": stored.intent.client_order_id,
                "broker_order_id": broker_order.broker_order_id,
                "broker_state": broker_order.state.value,
            },
            occurred_at_utc=broker_order.updated_at_utc,
        )
        return ReconciliationResult(
            intent_id, ReconciliationStatus.MATCHED, broker_order=broker_order
        )

    def reconcile_run(self, run_id: str) -> tuple[ReconciliationResult, ...]:
        return tuple(
            self.reconcile_intent(stored.intent.intent_id)
            for stored in self.store.list_intents(run_id=run_id)
        )

    def startup_reconcile(
        self,
        *,
        run_id: str,
        expected_account_id: str,
        dedicated_account: bool,
    ) -> StartupReconciliationReport:
        reasons: list[str] = []
        try:
            account = self.broker.get_account()
            open_orders = self.broker.list_open_orders()
            positions = self.broker.list_positions()
        except BrokerError:
            self.store.freeze("startup_reconciliation_error")
            return StartupReconciliationReport(
                run_id,
                False,
                False,
                0,
                0,
                (),
                ("broker_read_failed",),
            )

        account_matches = account.account_id == expected_account_id
        if not account_matches:
            reasons.append("account_mismatch")

        # The dedicated paper account is shared by the day and swing sleeves.
        # Reconstruct the whole ownership ledger before comparing account-level
        # broker truth; selecting only ``run_id`` would falsely classify the
        # other sleeve's proven positions as contamination.
        local_intents = self.store.list_intents()
        local_by_client = {
            stored.intent.client_order_id: stored for stored in local_intents
        }
        for order in open_orders:
            if not is_owned_client_order_id(order.client_order_id):
                reasons.append("unowned_open_order")
            elif order.client_order_id not in local_by_client:
                reasons.append("owned_namespace_without_local_intent")
            else:
                local = local_by_client[order.client_order_id]
                if (
                    order.symbol != local.intent.symbol
                    or order.side is not local.intent.side
                    or (
                        local.broker_order_id is not None
                        and order.broker_order_id != local.broker_order_id
                    )
                    or (
                        order.run_id is not None
                        and order.run_id != local.intent.run_id
                    )
                ):
                    reasons.append("owned_order_identity_mismatch")

        intent_results = tuple(
            self.reconcile_intent(stored.intent.intent_id)
            for stored in local_by_client.values()
            if (
                stored.state not in TERMINAL_ORDER_STATES
                or stored.state
                in {
                    OrderState.FILLED,
                    OrderState.TRADE_CORRECTED,
                    OrderState.TRADE_BUSTED,
                }
                or self.store.recorded_fill_quantity(
                    stored.intent.client_order_id
                )
                > 0
            )
        )
        if any(
            result.status
            in {
                ReconciliationStatus.MISMATCH,
                ReconciliationStatus.AMBIGUOUS,
                ReconciliationStatus.ERROR,
            }
            for result in intent_results
        ):
            reasons.append("intent_reconciliation_failed")

        local_positions: dict[str, Decimal] = {}
        for owner_run_id in sorted(
            {stored.intent.run_id for stored in local_intents}
        ):
            for symbol, quantity in self.store.owned_positions(owner_run_id).items():
                local_positions[symbol] = (
                    local_positions.get(symbol, Decimal("0")) + quantity
                )
        local_positions = {
            symbol: quantity
            for symbol, quantity in local_positions.items()
            if quantity != 0
        }
        position_symbols = [position.symbol for position in positions]
        if len(position_symbols) != len(set(position_symbols)):
            reasons.append("duplicate_broker_position")
        broker_positions = {position.symbol: position.quantity for position in positions}
        all_symbols = set(local_positions).union(broker_positions)
        for symbol in all_symbols:
            if local_positions.get(symbol, Decimal("0")) != broker_positions.get(
                symbol, Decimal("0")
            ):
                reasons.append("position_ownership_mismatch")
                break

        # Dedicated accounts require every position/order to be attributable.
        # Shared smoke runs use the same comparison because a net position that
        # cannot be attributed is unsafe to exit automatically.
        if dedicated_account and any(not order.owned for order in open_orders):
            reasons.append("dedicated_account_contaminated")

        reason_codes = tuple(dict.fromkeys(reasons))
        ok = not reason_codes
        if not ok:
            self.store.freeze("startup_reconciliation_mismatch")
        self.store.append_audit(
            "startup_reconciliation",
            run_id,
            {
                "ok": ok,
                "account_matches": account_matches,
                "open_order_count": len(open_orders),
                "position_count": len(positions),
                "reason_codes": reason_codes,
            },
        )
        return StartupReconciliationReport(
            run_id=run_id,
            ok=ok,
            account_matches=account_matches,
            open_order_count=len(open_orders),
            position_count=len(positions),
            intent_results=intent_results,
            reason_codes=reason_codes,
        )

    def clear_freeze_after_verified_match(
        self,
        *,
        run_id: str,
        expected_account_id: str,
        dedicated_account: bool,
    ) -> StartupReconciliationReport:
        prior_freeze_reason, prior_freeze_updated_at_utc = self.store.freeze_state
        report = self.startup_reconcile(
            run_id=run_id,
            expected_account_id=expected_account_id,
            dedicated_account=dedicated_account,
        )
        if prior_freeze_reason == _RECOVERABLE_ZERO_SUBMIT_FREEZE:
            if self.store.freeze_reason != prior_freeze_reason:
                self.store.freeze(prior_freeze_reason)
            self._recover_zero_submit_validation_failure(
                report=report,
                dedicated_account=dedicated_account,
            )
            return report
        if (
            prior_freeze_reason is not None
            and prior_freeze_reason not in _RECOVERABLE_STARTUP_FREEZES
        ):
            # Reconciliation may detect and persist another fault while it
            # verifies broker truth.  A pre-existing operator/integrity freeze
            # still owns the execution lock and cannot be converted into an
            # automatically recoverable startup reason.
            if self.store.freeze_reason != prior_freeze_reason:
                self.store.freeze(prior_freeze_reason)
            return report
        if report.ok and prior_freeze_reason in _RECOVERABLE_STARTUP_FREEZES:
            self.store.unfreeze_if_state(
                prior_freeze_reason,
                prior_freeze_updated_at_utc,
                "full_reconciliation_match",
            )
        return report

    def _recover_zero_submit_validation_failure(
        self,
        *,
        report: StartupReconciliationReport,
        dedicated_account: bool,
    ) -> None:
        """Recover only an exact validation probe that never reached submit."""

        if (
            self.store.freeze_reason != _RECOVERABLE_ZERO_SUBMIT_FREEZE
            or not dedicated_account
            or not report.ok
            or not report.account_matches
            or report.open_order_count != 0
            or report.position_count != 0
            or not self.store.integrity_check()
        ):
            return
        failures = self.store.audit_events("paper_validation_failed_safe")
        if not failures or failures[-1].run_id is None:
            return
        failed_run_id = failures[-1].run_id
        candidates = [
            stored
            for stored in self.store.list_intents(run_id=failed_run_id)
            if (
                stored.intent.strategy_id == _VALIDATION_STRATEGY_ID
                and stored.intent.model_id == _VALIDATION_MODEL_ID
                and stored.candidate.source == "execution_validation"
                and "nonmarketable_probe" in stored.candidate.reason_codes
                and stored.intent.side is OrderSide.BUY
                and stored.intent.purpose is OrderPurpose.ENTRY
                and stored.intent.order_type is OrderType.LIMIT
                and stored.submission_attempts == 0
                and stored.broker_order_id is None
                and self.store.recorded_fill_quantity(
                    stored.intent.client_order_id
                )
                == 0
                and (
                    stored.state is OrderState.PERSISTED
                    or _is_recovered_zero_submit_validation_intent(stored)
                )
            )
        ]
        if len(candidates) != 1:
            return
        target = candidates[0]
        session_started = any(
            event.run_id == failed_run_id
            for event in self.store.audit_events(
                "paper_execution_validation_session_started"
            )
        )
        persisted_matches = any(
            event.run_id == failed_run_id
            and event.details.get("intent_id") == target.intent.intent_id
            and event.details.get("client_order_id")
            == target.intent.client_order_id
            for event in self.store.audit_events("paper_validation_intent_persisted")
        )
        lifecycle_pending = any(
            event.run_id == failed_run_id
            for event in self.store.audit_events(
                "paper_validation_lifecycle_flat_pending_restart"
            )
        )
        if not session_started or not persisted_matches or lifecycle_pending:
            return
        unresolved = [
            stored
            for stored in self.store.list_intents()
            if stored.state not in TERMINAL_ORDER_STATES
        ]
        if target.state is OrderState.PERSISTED:
            if [stored.intent.intent_id for stored in unresolved] != [
                target.intent.intent_id
            ]:
                return
            absence = self.reconcile_intent(target.intent.intent_id)
            if not absence.confirmed_absent:
                if self.store.freeze_reason != _RECOVERABLE_ZERO_SUBMIT_FREEZE:
                    self.store.freeze(_RECOVERABLE_ZERO_SUBMIT_FREEZE)
                return
            try:
                self.store._terminalize_zero_submit_validation_intent(
                    target.intent.intent_id
                )
            except StorageError:
                return
        elif unresolved:
            return

        # Reconfirm the exact client id after the durable local abandonment.
        # This terminal marker is explicitly treated as confirmed absent above.
        post_recovery = self.reconcile_intent(target.intent.intent_id)
        if not post_recovery.confirmed_absent:
            if self.store.freeze_reason != _RECOVERABLE_ZERO_SUBMIT_FREEZE:
                self.store.freeze(_RECOVERABLE_ZERO_SUBMIT_FREEZE)
            return
        if (
            any(
                stored.state not in TERMINAL_ORDER_STATES
                for stored in self.store.list_intents()
            )
            or not self.store.integrity_check()
        ):
            return
        if self.store.unfreeze_if_reason(
            _RECOVERABLE_ZERO_SUBMIT_FREEZE,
            "zero_submit_validation_reconciled",
        ):
            self.store.append_audit(
                "paper_validation_zero_submit_recovered",
                failed_run_id,
                {
                    "intent_id": target.intent.intent_id,
                    "client_order_hash": stable_digest(
                        target.intent.client_order_id, 24
                    ),
                    "terminal_state": OrderState.REJECTED.value,
                    "submission_attempts": 0,
                    "account_matches": True,
                    "account_flat": True,
                    "open_order_count": 0,
                    "unresolved_intent_count": 0,
                    "broker_absence_confirmations": 2,
                    "broker_mutations": 0,
                },
            )

    def _record_fill_delta(
        self, stored: StoredIntent, broker_order: BrokerOrder
    ) -> str | None:
        client_id = stored.intent.client_order_id
        recorded = self.store.recorded_fill_quantity(client_id)
        cumulative = broker_order.filled_quantity
        if broker_order.state is OrderState.TRADE_BUSTED:
            self.store.bust_owned_fills_for_client(client_id)
            return None
        if cumulative < recorded:
            self._freeze(
                stored,
                "fill_quantity_regressed",
                {
                    "intent_id": stored.intent.intent_id,
                    "recorded_quantity": recorded,
                    "broker_quantity": cumulative,
                },
            )
            return "fill_quantity_regressed"
        delta = cumulative - recorded
        if delta == 0:
            return None
        if broker_order.average_fill_price is None:
            self._freeze(
                stored,
                "fill_price_missing",
                {"intent_id": stored.intent.intent_id},
            )
            return "fill_price_missing"
        fill_id = "fill_" + stable_digest(
            {
                "broker_order_id": broker_order.broker_order_id,
                "cumulative_quantity": cumulative,
                "updated_at": broker_order.updated_at_utc,
            },
            24,
        )
        self.store.record_owned_fill(
            fill_id=fill_id,
            client_order_id=client_id,
            run_id=stored.intent.run_id,
            symbol=stored.intent.symbol,
            side=stored.intent.side,
            quantity=delta,
            price=broker_order.average_fill_price,
            occurred_at_utc=broker_order.updated_at_utc,
        )
        return None

    def _freeze(
        self,
        stored: StoredIntent,
        reason: str,
        details: Mapping[str, object],
    ) -> None:
        self.store.freeze(reason)
        self.store.append_audit(reason, stored.intent.run_id, details)
