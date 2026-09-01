from __future__ import annotations

import hashlib
import json
import sqlite3
import unittest
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from types import SimpleNamespace
from typing import Callable, cast

from alpaca_bot.autonomous_canary import (
    AutonomousPaperCanary,
    CanaryResult,
    CanaryStatus,
)
from alpaca_bot.autonomous_session import (
    FROZEN_UNIVERSE,
    PercentageEntryOutcome,
    ScheduledPaperSessionEngine,
    SessionRecord,
    SessionStatus,
    TradeUpdateObservation,
)
from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    AutonomyController,
    AutonomyError,
    AutonomyState,
)
from alpaca_bot.autonomy_runtime import ProductionCanaryStack
from alpaca_bot.broker import BrokerError, BrokerSubmissionUnknown, FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.data import Feed, MarketBar, MarketQuote
from alpaca_bot.domain import (
    BrokerOrder,
    OrderIntent,
    OrderPurpose,
    OrderSide,
    OrderState,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
)
from alpaca_bot.execution import ExecutionError, OrderExecutor
from alpaca_bot.market_calendar import (
    MarketSession,
    OfficialSessionCalendar,
    session_from_eastern,
)
from alpaca_bot.market_data_adapter import MarketDataAdapterError
from alpaca_bot.percent_equity_risk import (
    PercentEquityRiskPolicy,
    RiskBudgetSnapshot,
    paper_canary_policy,
    paper_standard_policy,
)
from alpaca_bot.production_risk import ProductionPaperRiskSnapshotSource
from alpaca_bot.reconciliation import Reconciler
from alpaca_bot.safety import (
    AccountEnrollmentManager,
    PaperArmToken,
    PaperSafetyGuard,
    RiskContext,
)
from alpaca_bot.storage import CoreStore, SQLiteLease, StorageError
from alpaca_bot.strategy import (
    OpeningRangeMomentumStrategy,
    registered_v1r2_config,
)


UTC = timezone.utc
ACCOUNT_ID = "dedicated-paper-session-account"
SPECIFICATION_SHA256 = "a" * 64
MANIFEST_BYTE_SHA256 = "b" * 64
SESSION_DATE = date(2026, 7, 21)
SESSION_OPEN = datetime(2026, 7, 21, 13, 30, tzinfo=UTC)
FIRST_DECISION = datetime(2026, 7, 21, 14, 1, 2, tzinfo=UTC)


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


def ready_controller(path: Path, clock: MutableClock) -> AutonomyController:
    controller = AutonomyController(path, now=clock)
    controller.acknowledge_bootstrap(
        exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
        credential_rotation_confirmed=True,
        private_credentials_present=True,
        platform_automation_enabled=True,
    )
    controller.transition(
        AutonomyState.READ_ONLY_PREFLIGHT,
        facts={
            "bootstrap_receipt_valid": True,
            "credential_rotation_confirmed": True,
            "private_credentials_present": True,
            "platform_automation_enabled": True,
            "paper_host_exact": True,
            "live_endpoint_absent": True,
        },
        reason_code="TEST_BOOTSTRAP_COMPLETE",
    )
    controller.transition(
        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
        facts={
            "read_only_preflight_passed": True,
            "account_binding_verified": True,
            "official_session_calendar_loaded": True,
            "data_streams_healthy": True,
            "reconciliation_clean": True,
            "broker_positions_flat": True,
            "open_orders_zero": True,
            "unresolved_intents_zero": True,
        },
        reason_code="TEST_PREFLIGHT_COMPLETE",
    )
    controller.transition(
        AutonomyState.DETERMINISTIC_CANARY_READY,
        facts={
            "paper_lifecycle_validated": True,
            "durable_intent_proved": True,
            "paper_host_verified": True,
            "broker_acknowledgement_proved": True,
            "owner_scoped_cancel_proved": True,
            "fill_and_partial_fill_handling_proved": True,
            "owned_entry_exit_proved": True,
            "flat_confirmed": True,
            "restart_reconciliation_passed": True,
            "zero_unowned_mutations": True,
        },
        reason_code="TEST_LIFECYCLE_COMPLETE",
    )
    return controller


class FakeSessionData:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.breakouts: dict[str, int | None] = {
            symbol: None for symbol in FROZEN_UNIVERSE
        }
        self.breakouts["SPY"] = 30
        self.missing_quote = False
        self.stale_quote = False
        self.gap = False
        self.early_close = False
        self.holiday_dates: set[date] = set()
        self.broker: FakeBroker | None = None

    def calendar(
        self, start_date: date, end_date: date, *, deadline_at_utc: datetime
    ) -> OfficialSessionCalendar:
        del deadline_at_utc
        covered: list[date] = []
        sessions = []
        cursor = start_date
        while cursor <= end_date:
            covered.append(cursor)
            if cursor.weekday() < 5 and cursor not in self.holiday_dates:
                close = (
                    time(13, 0)
                    if self.early_close and cursor == SESSION_DATE
                    else time(16, 0)
                )
                sessions.append(
                    session_from_eastern(
                        cursor,
                        close_time=close,
                        calendar_version="alpaca-test-calendar-v1",
                        source="alpaca_test_calendar",
                        is_early_close=close < time(16, 0),
                    )
                )
            cursor += timedelta(days=1)
        return OfficialSessionCalendar(
            sessions,
            covered_dates=covered,
            calendar_name="XNYS",
            calendar_version="alpaca-test-calendar-v1",
            source="alpaca_test_calendar",
        )

    def _bars(
        self, symbol: str, session_open: datetime, as_of: datetime
    ) -> tuple[MarketBar, ...]:
        count = max(0, min(390, int((as_of - session_open).total_seconds() // 60)))
        output = []
        anchor = self.breakouts[symbol]
        for index in range(count):
            start = session_open + timedelta(minutes=index)
            breakout = anchor is not None and index == anchor
            close = Decimal("100.20") if breakout else Decimal("100")
            high = Decimal("100.25") if breakout else Decimal("100")
            output.append(
                MarketBar(
                    event_id=f"bar-{symbol}-{index}",
                    symbol=symbol,
                    start_at=start,
                    end_at=start + timedelta(minutes=1),
                    available_at=start + timedelta(minutes=1),
                    open=Decimal("100"),
                    high=high,
                    low=Decimal("99.95"),
                    close=close,
                    volume=Decimal("200") if breakout else Decimal("100"),
                    feed=Feed.IEX,
                    sequence=index,
                )
            )
        if self.gap and len(output) > 10:
            del output[10]
        return tuple(output)

    def closed_bars(
        self,
        symbol: str,
        *,
        session,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        del run_id
        return self._bars(symbol, session.open_utc, as_of_utc)

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        del deadline_at_utc
        if self.missing_quote:
            raise MarketDataAdapterError("fake missing quote")
        now = self.clock()
        has_position = bool(self.broker and self.broker.list_positions())
        bid = Decimal("101.20") if has_position else Decimal("100.20")
        ask = bid + Decimal("0.01")
        event_at = now - (
            timedelta(seconds=10) if self.stale_quote else timedelta(seconds=1)
        )
        return MarketQuote(
            event_id=f"quote-{symbol}-{int(now.timestamp() * 1000000)}",
            symbol=symbol,
            event_at=event_at,
            available_at=now,
            bid=bid,
            ask=ask,
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=Feed.IEX,
        )


class FakeTradeUpdates:
    def __init__(
        self, clock: MutableClock, broker: FakeBroker, *, fill_mode: str = "full"
    ) -> None:
        self.clock = clock
        self.broker = broker
        self.fill_mode = fill_mode
        self.entry_fill_price = Decimal("100.20")
        self.healthy = True
        self.connected = True
        self.poll_count = 0

    def poll(
        self,
        *,
        run_id: str,
        owned_client_order_ids,
        deadline_at_utc: datetime,
    ) -> TradeUpdateObservation:
        del run_id, deadline_at_utc
        self.poll_count += 1
        if self.fill_mode != "none":
            for client_id in tuple(owned_client_order_ids):
                order = self.broker.get_order_by_client_order_id(client_id)
                if order is None or order.state not in {
                    OrderState.NEW,
                    OrderState.PARTIALLY_FILLED,
                }:
                    continue
                if order.side is OrderSide.BUY:
                    if self.fill_mode == "partial" and order.filled_quantity == 0:
                        self.broker.fill_order(
                            client_id,
                            filled_quantity=Decimal("0.05"),
                            fill_price=self.entry_fill_price,
                            final=False,
                        )
                    elif self.fill_mode == "full":
                        self.broker.fill_order(
                            client_id,
                            filled_quantity=order.quantity or Decimal("0"),
                            fill_price=self.entry_fill_price,
                        )
                elif order.quantity is not None:
                    self.broker.fill_order(
                        client_id,
                        filled_quantity=order.quantity,
                        fill_price=Decimal("101.20"),
                    )
        return TradeUpdateObservation(
            healthy=self.healthy,
            observed_at_utc=self.clock(),
            connected=self.connected,
            terminal_reason="ttl_complete",
        )


class FakeRiskSnapshotSource:
    """Network-free, verified-flat PAPER_CANARY risk evidence."""

    def __init__(self, clock: MutableClock, broker: FakeBroker) -> None:
        self.clock = clock
        self.broker = broker
        self.startup_calls = 0
        self.decision_calls = 0
        self.management_calls = 0
        self.anchor: RiskBudgetSnapshot | None = None
        self.fail_startup = False
        self.fail_decision = False
        self.fail_management = False
        self.decision_delay = timedelta(0)
        self.decision_probe: Callable[[], None] | None = None
        self.management_realized_pnl = Decimal("0")
        self.policy = paper_canary_policy()

    def _snapshot(
        self,
        *,
        session_date: date,
        observed_at_utc: datetime,
        start_equity: Decimal,
        high_water: Decimal,
    ) -> RiskBudgetSnapshot:
        account = self.broker.get_account()
        positions = self.broker.list_positions()
        return RiskBudgetSnapshot(
            account_identity_fingerprint="a" * 12,
            session_date=session_date,
            observed_at_utc=observed_at_utc,
            start_of_day_equity=start_equity,
            current_equity=account.equity,
            buying_power=account.buying_power,
            cash=account.cash,
            owned_gross_exposure=Decimal("0"),
            total_account_gross_exposure=Decimal("0"),
            symbol_gross_exposure=Decimal("0"),
            cluster_gross_exposure=Decimal("0"),
            owned_open_risk=Decimal("0"),
            total_account_open_risk=Decimal("0"),
            symbol_open_risk=Decimal("0"),
            cluster_open_risk=Decimal("0"),
            pending_entry_notional=Decimal("0"),
            pending_symbol_notional=Decimal("0"),
            pending_cluster_notional=Decimal("0"),
            pending_order_risk=Decimal("0"),
            pending_symbol_risk=Decimal("0"),
            pending_cluster_risk=Decimal("0"),
            realized_session_pnl=Decimal("0"),
            unrealized_session_pnl=Decimal("0"),
            execution_cost_reserve=Decimal("0"),
            high_water_equity=high_water,
            policy=self.policy,
            paper_risk_capital_ceiling=Decimal("1000"),
            current_positions=len(positions),
            completed_round_trips=0,
            account_reconciled=not positions,
            broker_state_consistent=not positions,
            trading_blocked=account.trading_blocked,
            account_blocked=bool(account.account_blocked),
        )

    def capture_and_persist_startup(self, session, policy) -> RiskBudgetSnapshot:
        self.startup_calls += 1
        if self.fail_startup:
            raise RuntimeError("simulated startup risk snapshot failure")
        registered = {
            item.policy_sha256: item
            for item in (paper_canary_policy(), paper_standard_policy())
        }
        selected = registered.get(policy.policy_sha256)
        if selected is None:
            raise RuntimeError("test policy mismatch")
        self.policy = selected
        if self.anchor is None:
            account = self.broker.get_account()
            self.anchor = self._snapshot(
                session_date=session.session_date,
                observed_at_utc=self.clock(),
                start_equity=account.last_equity,
                high_water=max(account.last_equity, account.equity),
            )
            if (
                self.anchor.current_drawdown >= Decimal("0.03")
                and selected.policy_sha256 == paper_standard_policy().policy_sha256
            ):
                self.policy = paper_canary_policy()
                self.anchor = replace(self.anchor, policy=self.policy)
        return self.anchor

    def capture_flat_drawdown_recovery_observation(self) -> dict[str, object]:
        positions = self.broker.list_positions()
        orders = self.broker.list_open_orders()
        return {
            "schema_version": "flat_drawdown_recovery_observation_v1",
            "state_sha256": "d" * 64,
            "account_identity_fingerprint": "a" * 12,
            "observed_at_utc": self.clock(),
            "drawdown_lock_active": bool(
                self.anchor is not None
                and self.anchor.current_drawdown >= Decimal("0.03")
            ),
            "safe_disabled_research_only": bool(
                self.anchor is not None
                and self.anchor.current_drawdown >= Decimal("0.05")
            ),
            "broker_positions": len(positions),
            "open_orders": len(orders),
            "unresolved_intents": 0,
            "executor_lease_active": False,
            "reconciled_flat": not positions and not orders,
            "paper_host": PAPER_TRADING_HOST,
            "broker_write_authority": "NONE",
        }

    def capture_decision_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        decision_at_utc: datetime,
    ) -> RiskBudgetSnapshot:
        del symbol
        self.decision_calls += 1
        if self.fail_decision:
            raise RuntimeError("simulated decision risk snapshot failure")
        if self.decision_delay:
            self.clock.value += self.decision_delay
        account = self.broker.get_account()
        snapshot = self._snapshot(
            session_date=startup_anchor.session_date,
            observed_at_utc=max(decision_at_utc, self.clock()),
            start_equity=startup_anchor.start_of_day_equity,
            high_water=max(startup_anchor.high_water_equity, account.equity),
        )
        if self.decision_probe is not None:
            self.decision_probe()
        return snapshot

    def capture_management_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        observed_not_before_utc: datetime,
    ) -> RiskBudgetSnapshot:
        del symbol
        self.management_calls += 1
        if self.fail_management:
            raise RuntimeError("simulated management risk snapshot failure")
        account = self.broker.get_account()
        base = self._snapshot(
            session_date=startup_anchor.session_date,
            observed_at_utc=max(observed_not_before_utc, self.clock()),
            start_equity=startup_anchor.start_of_day_equity,
            high_water=max(startup_anchor.high_water_equity, account.equity),
        )
        gross = sum(
            (
                position.quantity * Decimal("100")
                for position in self.broker.list_positions()
            ),
            Decimal("0"),
        )
        open_risk = gross * Decimal("0.01")
        return replace(
            base,
            owned_gross_exposure=gross,
            total_account_gross_exposure=gross,
            symbol_gross_exposure=gross,
            cluster_gross_exposure=gross,
            owned_open_risk=open_risk,
            total_account_open_risk=open_risk,
            symbol_open_risk=open_risk,
            cluster_open_risk=open_risk,
            realized_session_pnl=self.management_realized_pnl,
            account_reconciled=True,
            broker_state_consistent=True,
        )


@dataclass
class TestStack:
    controller: AutonomyController
    store: CoreStore
    lease: SQLiteLease
    arm_token: PaperArmToken
    broker: FakeBroker
    executor: OrderExecutor
    canary: AutonomousPaperCanary
    safety_guard: PaperSafetyGuard
    reconciler: Reconciler
    token_sink: Callable[[PaperArmToken], None]

    def start_percentage_entry(
        self,
        original_candidate,
        context,
        proof,
        risk_snapshot,
        size_request,
        controller_revision,
    ) -> PercentageEntryOutcome:
        # Exercise the production proof -> V8 risk authority -> exact-quantity
        # executor bridge while keeping every dependency fake and network-free.
        bridge = ProductionCanaryStack(
            controller=self.controller,
            store=self.store,
            lease=self.lease,
            safety_guard=self.safety_guard,
            arm_token=self.arm_token,
            broker=self.broker,
            executor=self.executor,
            reconciler=self.reconciler,
            canary=self.canary,
        )
        return bridge.start_percentage_entry(
            original_candidate,
            context,
            proof,
            risk_snapshot,
            size_request,
            controller_revision,
        )

    def renew_session_authority(
        self,
        *,
        official_session_open_utc: datetime,
        official_session_close_utc: datetime,
    ) -> bool:
        now = self.safety_guard.arm_tokens.clock()
        if not official_session_open_utc <= now < official_session_close_utc:
            raise RuntimeError("test renewal is outside official RTH")
        report = self.reconciler.startup_reconcile(
            run_id=self.arm_token.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        renewed = self.safety_guard.arm_tokens.renew_autonomous_session(
            self.arm_token,
            self.safety_guard.config,
            run_id=self.arm_token.run_id,
            observed_account_id=ACCOUNT_ID,
            lease=self.lease,
            startup_reconciled=report.ok,
            no_unexplained_orders=report.ok,
            owned_exposure_verified=True,
            official_session_open=True,
            official_session_close_utc=official_session_close_utc,
        )
        self.arm_token = renewed
        self.token_sink(renewed)
        return True

    def close(self) -> None:
        self.lease.release()


class PersistentFakeStackFactory:
    def __init__(
        self,
        *,
        clock: MutableClock,
        controller: AutonomyController,
        root: Path,
        broker: FakeBroker,
    ) -> None:
        self.clock = clock
        self.controller = controller
        self.store = CoreStore(root / "core.sqlite3")
        AccountEnrollmentManager(
            self.store, process_nonce="session-enrollment"
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=clock(),
        )
        self.broker = broker
        self.token = None
        self.count = 0
        self.recovery_flags: list[bool] = []
        self.renewal_count = 0

    def _record_renewal(self, token: PaperArmToken) -> None:
        self.token = token
        self.renewal_count += 1

    def __call__(
        self,
        *,
        run_id: str,
        symbol: str,
        candidate_authority,
        recovery_required: bool,
    ) -> TestStack:
        self.count += 1
        self.recovery_flags.append(recovery_required)
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.CANARY,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            allowlisted_symbols=(symbol,),
            arm_ttl=timedelta(minutes=30),
        )
        # Real read adapters timestamp each asset snapshot at receipt.  Refresh
        # the contract fake so restart tests do not fail for fake-only staleness.
        self.broker.set_asset(symbol)
        guard = PaperSafetyGuard(
            config,
            self.store,
            clock=self.clock,
            process_nonce=f"session-stack-{self.count}",
        )
        lease = SQLiteLease(
            self.store,
            owner_id=f"session-owner-{self.count}",
            clock=self.clock,
        )
        if not lease.acquire():
            raise RuntimeError("test writer lease was unavailable")
        if self.token is None:
            self.token = guard.arm_tokens.issue(
                config,
                run_id=run_id,
                observed_account_id=ACCOUNT_ID,
                lease=lease,
                startup_reconciled=True,
                startup_flat=True,
                no_unexplained_orders=True,
            )
        executor = OrderExecutor(
            store=self.store,
            broker=self.broker,
            lease=lease,
            risk_engine=guard.risk,
            clock=self.clock,
        )
        reconciler = Reconciler(
            store=self.store,
            broker=self.broker,
            state_machine=executor.state_machine,
        )
        executor.attach_reconciler(reconciler)
        canary = AutonomousPaperCanary(
            controller=_TestCanaryController(self.controller),
            store=self.store,
            executor=executor,
            reconciler=reconciler,
            candidate_authority=candidate_authority,
        )
        return TestStack(
            self.controller,
            self.store,
            lease,
            self.token,
            self.broker,
            executor,
            canary,
            guard,
            reconciler,
            self._record_renewal,
        )

    def close(self) -> None:
        self.store.close()


class _TestCanaryController:
    """Expose conditional V8 authority only inside the fake bridge contract."""

    def __init__(self, delegate: AutonomyController) -> None:
        self.delegate = delegate

    def status(self):
        status = self.delegate.status()
        if status.state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }:
            return replace(
                status,
                paper_order_authority="ENABLED_WITHIN_FIXED_LIMITS",
            )
        return status

    def transition(self, *args, **kwargs):
        return self.delegate.transition(*args, **kwargs)

    def trip_safety(self, *args, **kwargs):
        return self.delegate.trip_safety(*args, **kwargs)


class AutonomousSessionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.clock = MutableClock(FIRST_DECISION)
        self.controller = ready_controller(self.root / "autonomy.sqlite3", self.clock)
        self.broker = FakeBroker(account_id=ACCOUNT_ID, clock=self.clock)
        self.data = FakeSessionData(self.clock)
        self.data.broker = self.broker
        self.risk_snapshots = FakeRiskSnapshotSource(self.clock, self.broker)
        self.factory = PersistentFakeStackFactory(
            clock=self.clock,
            controller=self.controller,
            root=self.root,
            broker=self.broker,
        )
        self.trade_updates = FakeTradeUpdates(self.clock, self.broker)

    def tearDown(self) -> None:
        self.factory.close()
        self.temporary.cleanup()

    def engine(
        self, *, risk_policy: PercentEquityRiskPolicy | None = None
    ) -> ScheduledPaperSessionEngine:
        return ScheduledPaperSessionEngine(
            state_root=self.root,
            controller=self.controller,
            data_source=self.data,
            risk_snapshot_source=self.risk_snapshots,
            stack_factory=self.factory,
            trade_updates=self.trade_updates,
            specification_sha256=SPECIFICATION_SHA256,
            manifest_byte_sha256=MANIFEST_BYTE_SHA256,
            risk_policy=risk_policy,
            now=self.clock,
            sleeper=self.clock.sleep,
        )

    def _install_fresh_recovery_lease(self, stack: TestStack) -> SQLiteLease:
        """Replace a retired lease object with a fresh acquisition identity."""

        successor = SQLiteLease(
            self.factory.store,
            owner_id=stack.lease.owner_id,
            clock=self.clock,
        )
        self.assertTrue(successor.acquire())
        stack.lease = successor
        stack.executor.lease = successor
        return successor

    def test_bounded_transaction_releases_lock_when_timeout_restore_fails(
        self,
    ) -> None:
        store = CoreStore(self.root / "restore-failure.sqlite3")

        class RestoreFailingConnection:
            def __init__(self, delegate) -> None:
                self.delegate = delegate
                self.timeout_writes = 0

            def execute(self, statement, parameters=()):
                if statement.startswith("PRAGMA busy_timeout ="):
                    self.timeout_writes += 1
                    if self.timeout_writes == 2:
                        raise sqlite3.OperationalError("injected restore failure")
                return self.delegate.execute(statement, parameters)

            def close(self) -> None:
                self.delegate.close()

            @property
            def in_transaction(self) -> bool:
                return bool(self.delegate.in_transaction)

        store._connection = RestoreFailingConnection(  # type: ignore[assignment]
            store._connection
        )
        with self.assertRaises(StorageError):
            with store._transaction(
                lock_wait_seconds=0.25,
                sqlite_busy_timeout_ms=250,
            ):
                pass
        self.assertTrue(store._closed)
        acquired: list[bool] = []

        def acquire_after_failure() -> None:
            result = store._lock.acquire(timeout=0.5)
            acquired.append(result)
            if result:
                store._lock.release()

        probe = Thread(target=acquire_after_failure, daemon=True)
        probe.start()
        probe.join(2)
        self.assertEqual([True], acquired)

    def test_execution_fence_event_bound_fails_closed_and_releases_trip_writer(
        self,
    ) -> None:
        revision = self.controller.status().revision
        connection = sqlite3.connect(self.controller.database)
        try:
            connection.executemany(
                "INSERT INTO autonomy_events_v1(prior_hash,event_hash,event_json) "
                "VALUES(?,?,?)",
                (
                    ("0" * 64, f"{index + 1:064x}", "{}")
                    for index in range(8193)
                ),
            )
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(AutonomyError):
            with self.controller.execution_authority_fence(
                expected_revision=revision
            ):
                self.fail("over-bound event chain admitted execution authority")
        tripped = self.controller.trip_safety(
            reason_code="TEST_EVENT_BOUND_TRIP",
            facts={
                "safety_failure_detected": True,
                "new_entries_disabled": True,
            },
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)
        raw = sqlite3.connect(self.controller.database)
        try:
            state = raw.execute(
                "SELECT state FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()[0]
        finally:
            raw.close()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES.value, state)

    def test_execution_fence_rejects_state_row_divergent_from_event_tail(self) -> None:
        tripped = self.controller.trip_safety(
            reason_code="TEST_STATE_LEDGER_DIVERGENCE",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        connection = sqlite3.connect(self.controller.database)
        try:
            connection.execute(
                "UPDATE autonomy_state_v1 SET state=? WHERE singleton=1",
                (AutonomyState.DETERMINISTIC_CANARY_ACTIVE.value,),
            )
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(AutonomyError, "differs from event ledger"):
            self.controller.status()
        entered = False
        with self.assertRaisesRegex(AutonomyError, "differs from event ledger"):
            with self.controller.execution_authority_fence(
                expected_revision=tripped.revision
            ):
                entered = True
        self.assertFalse(entered)

    def test_trip_commits_during_fence_preverification_and_stale_gate_rejects(
        self,
    ) -> None:
        revision = self.controller.status().revision
        snapshot_ready = Event()
        release_snapshot = Event()
        body_entered: list[bool] = []
        failures: list[BaseException] = []
        original_snapshot = self.controller._bounded_execution_event_snapshot

        def blocked_snapshot(connection, **kwargs):
            snapshot = original_snapshot(connection, **kwargs)
            snapshot_ready.set()
            if not release_snapshot.wait(5):
                raise AssertionError("controller snapshot barrier timed out")
            return snapshot

        self.controller._bounded_execution_event_snapshot = blocked_snapshot  # type: ignore[method-assign]

        def enter_stale_fence() -> None:
            try:
                with self.controller.execution_authority_fence(
                    expected_revision=revision
                ):
                    body_entered.append(True)
            except AutonomyError:
                return
            except BaseException as error:
                failures.append(error)

        worker = Thread(target=enter_stale_fence, daemon=True)
        worker.start()
        self.assertTrue(snapshot_ready.wait(5))
        tripped = self.controller.trip_safety(
            reason_code="TEST_TRIP_DURING_PREVERIFY",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)
        release_snapshot.set()
        worker.join(5)
        self.controller._bounded_execution_event_snapshot = original_snapshot  # type: ignore[method-assign]
        self.assertFalse(worker.is_alive())
        self.assertEqual([], failures)
        self.assertEqual([], body_entered)

    def test_execution_fence_rejects_malformed_hash_and_bootstrap_storage_types(
        self,
    ) -> None:
        revision = self.controller.status().revision
        raw = sqlite3.connect(self.controller.database)
        try:
            head = raw.execute(
                "SELECT sequence,event_hash FROM autonomy_events_v1 "
                "ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            receipt = raw.execute(
                "SELECT receipt_id,receipt_json,receipt_sha256 "
                "FROM autonomy_bootstrap_v1 WHERE singleton=1"
            ).fetchone()
            assert head is not None and receipt is not None
            event_cases = (
                ("event_hash", sqlite3.Binary(b"0" * 64)),
                ("event_hash", "A" * 64),
                ("event_hash", "0" * 63),
                ("event_hash", "0" * 65),
                ("prior_hash", sqlite3.Binary(b"0" * 64)),
                ("event_json", sqlite3.Binary(b"{}")),
                ("event_json", "x" * 20000),
            )
            original_event = raw.execute(
                "SELECT prior_hash,event_hash,event_json FROM autonomy_events_v1 "
                "WHERE sequence=?",
                (head[0],),
            ).fetchone()
            assert original_event is not None
            for column, malformed in event_cases:
                with self.subTest(event_column=column, malformed=repr(malformed)):
                    raw.execute(
                        f"UPDATE autonomy_events_v1 SET {column}=? WHERE sequence=?",
                        (malformed, head[0]),
                    )
                    raw.commit()
                    with self.assertRaises(AutonomyError):
                        with self.controller.execution_authority_fence(
                            expected_revision=revision
                        ):
                            self.fail("malformed event hash admitted authority")
                    raw.execute(
                        f"UPDATE autonomy_events_v1 SET {column}=? WHERE sequence=?",
                        (
                            {
                                "prior_hash": original_event[0],
                                "event_hash": original_event[1],
                                "event_json": original_event[2],
                            }[column],
                            head[0],
                        ),
                    )
                    raw.commit()
            bootstrap_cases = (
                ("receipt_sha256", sqlite3.Binary(b"0" * 64)),
                ("receipt_sha256", "A" * 64),
                ("receipt_sha256", "0" * 63),
                ("receipt_sha256", "0" * 65),
                ("receipt_id", sqlite3.Binary(b"bootstrap_" + b"0" * 24)),
                ("receipt_id", "bootstrap_" + "0" * 23),
                ("receipt_id", "bootstrap_" + "0" * 25),
                ("receipt_json", "x" * 20000),
            )
            for column, malformed in bootstrap_cases:
                with self.subTest(bootstrap_column=column):
                    raw.execute(
                        f"UPDATE autonomy_bootstrap_v1 SET {column}=? WHERE singleton=1",
                        (malformed,),
                    )
                    raw.commit()
                    with self.assertRaises(AutonomyError):
                        with self.controller.execution_authority_fence(
                            expected_revision=revision
                        ):
                            self.fail("malformed bootstrap admitted authority")
                    restore = {
                        "receipt_id": receipt[0],
                        "receipt_json": receipt[1],
                        "receipt_sha256": receipt[2],
                    }[column]
                    raw.execute(
                        f"UPDATE autonomy_bootstrap_v1 SET {column}=? WHERE singleton=1",
                        (restore,),
                    )
                    raw.commit()
        finally:
            raw.close()
        tripped = self.controller.trip_safety(
            reason_code="TEST_MALFORMED_FENCE_TRIP",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)

    def test_safety_trip_commits_while_event_payload_is_malformed_and_oversized(
        self,
    ) -> None:
        controller = ready_controller(
            self.root / "autonomy-malformed-trip.sqlite3",
            self.clock,
        )
        revision = controller.status().revision
        raw = sqlite3.connect(controller.database)
        try:
            head = raw.execute(
                "SELECT sequence FROM autonomy_events_v1 ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            assert head is not None
            raw.execute(
                "UPDATE autonomy_events_v1 SET event_json=? WHERE sequence=?",
                (sqlite3.Binary(b"x" * 20000), head[0]),
            )
            raw.commit()
            with self.assertRaises(AutonomyError):
                with controller.execution_authority_fence(
                    expected_revision=revision
                ):
                    self.fail("malformed event payload admitted authority")
            tripped = controller.trip_safety(
                reason_code="TEST_MALFORMED_LEDGER_TRIP",
                facts={
                    "safety_failure_detected": True,
                    "new_entries_disabled": True,
                },
            )
            self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)
            durable_state = raw.execute(
                "SELECT state FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            self.assertEqual(
                AutonomyState.NO_NEW_ENTRIES.value,
                durable_state[0],
            )
        finally:
            raw.close()

    def test_safety_trip_reports_corrupt_bootstrap_false_but_still_revokes(self) -> None:
        raw = sqlite3.connect(self.controller.database)
        try:
            raw.execute(
                "UPDATE autonomy_bootstrap_v1 SET receipt_json=? WHERE singleton=1",
                ("{}",),
            )
            raw.commit()
        finally:
            raw.close()
        tripped = self.controller.trip_safety(
            reason_code="TEST_CORRUPT_BOOTSTRAP_TRIP",
            facts={
                "safety_failure_detected": True,
                "new_entries_disabled": True,
            },
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)
        self.assertFalse(tripped.bootstrap_complete)
        raw = sqlite3.connect(self.controller.database)
        try:
            durable_state = raw.execute(
                "SELECT state FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
        finally:
            raw.close()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES.value, durable_state[0])

    def test_valid_replacement_bootstrap_receipt_cannot_escape_event_binding(
        self,
    ) -> None:
        revision = self.controller.status().revision
        raw = sqlite3.connect(self.controller.database)
        try:
            receipt_json = raw.execute(
                "SELECT receipt_json FROM autonomy_bootstrap_v1 WHERE singleton=1"
            ).fetchone()[0]
            document = json.loads(receipt_json)
            document["acknowledged_at_utc"] = (
                self.clock() + timedelta(microseconds=1)
            ).isoformat()
            replacement_json = json.dumps(
                document,
                sort_keys=True,
                separators=(",", ":"),
            )
            replacement_sha = hashlib.sha256(
                replacement_json.encode("utf-8")
            ).hexdigest()
            replacement_id = "bootstrap_" + replacement_sha[:24]
            raw.execute(
                "UPDATE autonomy_bootstrap_v1 "
                "SET receipt_id=?,receipt_json=?,receipt_sha256=?,acknowledged_at_utc=? "
                "WHERE singleton=1",
                (
                    replacement_id,
                    replacement_json,
                    replacement_sha,
                    document["acknowledged_at_utc"],
                ),
            )
            raw.commit()
        finally:
            raw.close()

        with self.assertRaisesRegex(AutonomyError, "bootstrap event differs"):
            self.controller.status()
        with self.assertRaisesRegex(AutonomyError, "bootstrap event differs"):
            with self.controller.execution_authority_fence(
                expected_revision=revision
            ):
                self.fail("replacement bootstrap receipt admitted authority")
        tripped = self.controller.trip_safety(
            reason_code="TEST_BOOTSTRAP_EVENT_BINDING_TRIP",
            facts={
                "safety_failure_detected": True,
                "new_entries_disabled": True,
            },
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, tripped.state)
        self.assertTrue(tripped.bootstrap_complete)

    def test_universe_scan_uses_causal_post_fetch_timestamp(self) -> None:
        requested_as_of = self.clock()
        original_closed_bars = self.data.closed_bars

        def delayed_closed_bars(
            symbol: str,
            *,
            session: MarketSession,
            as_of_utc: datetime,
            run_id: str,
        ) -> tuple[MarketBar, ...]:
            bars = original_closed_bars(
                symbol,
                session=session,
                as_of_utc=as_of_utc,
                run_id=run_id,
            )
            self.clock.sleep(0.25)
            return tuple(replace(bar, available_at=self.clock()) for bar in bars)

        self.data.closed_bars = delayed_closed_bars  # type: ignore[method-assign]
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE,
            deadline_at_utc=requested_as_of + timedelta(seconds=5),
        )
        session = calendar.require_session(SESSION_DATE)
        engine = self.engine()
        strategy = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX),
            calendar,
        )

        selections, evidence_hashes = engine._scan_universe(
            session=session,
            strategy=strategy,
            run_id="post_fetch_causal_scan",
            now=requested_as_of,
        )

        self.assertEqual(len(FROZEN_UNIVERSE), len(evidence_hashes))
        self.assertIsNotNone(selections["SPY"].signal)
        self.assertTrue(
            all(
                selection.evaluated_at_utc > requested_as_of
                for selection in selections.values()
            )
        )
        self.assertEqual(0, self.factory.count)
        self.assertEqual((), self.broker.list_open_orders())

    def completed_run_recast_as_recovery(
        self,
    ) -> tuple[ScheduledPaperSessionEngine, SessionRecord, MarketSession]:
        engine = self.engine()
        completed = engine.run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, completed.status)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        record = engine.sessions.update(
            record,
            state="RECOVERY_DUE",
            next_run_at_utc=self.clock(),
            terminal_reason="CRASH_AFTER_CORE_SAFE_DISABLED",
        )
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None
        # Production supplies these reads through the causal coordinator's
        # existing risk-source delegate.
        engine.risk_snapshot_source = SimpleNamespace(
            _risk_source=SimpleNamespace(
                store=self.factory.store,
                read_client=self.broker,
            )
        )
        return engine, record, session

    def test_exact_standard_stage_is_reachable_and_reported_before_session(
        self,
    ) -> None:
        self.clock.value = SESSION_OPEN - timedelta(minutes=1)
        policy = paper_standard_policy()
        result = self.engine(risk_policy=policy).run(max_iterations=1)
        self.assertEqual(SessionStatus.WAITING_FOR_OPEN, result.status)
        self.assertEqual("PAPER_STANDARD", result.active_risk_stage)
        self.assertEqual(policy.policy_sha256, result.risk_policy_sha256)
        mapping = result.to_mapping()
        self.assertEqual("PAPER_STANDARD", mapping["active_risk_stage"])
        profile = mapping["production_paper_risk_profile"]
        self.assertEqual("PAPER_CANARY", profile["initial_stage"])
        self.assertEqual("PAPER_STANDARD", profile["current_stage"])
        self.assertEqual(Decimal("0.0025"), profile["risk_per_trade_pct"])
        self.assertEqual(Decimal("0.05"), profile["max_position_notional_pct"])
        self.assertEqual(Decimal("0.0100"), profile["hard_daily_loss_pct"])

    def test_exact_standard_policy_reaches_percentage_executor_bridge(self) -> None:
        policy = paper_standard_policy()

        result = self.engine(risk_policy=policy).run(max_iterations=12)

        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual("PAPER_STANDARD", result.active_risk_stage)
        self.assertEqual(policy.policy_sha256, result.risk_policy_sha256)
        entry = next(
            item
            for item in self.factory.store.list_intents(run_id=result.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        binding = entry.approval_snapshot["percentage_execution_authority"]
        authority = self.factory.store.percentage_execution_authority(
            binding["authority_id"]
        )
        self.assertIsNotNone(authority)
        self.assertEqual(policy.policy_sha256, authority["policy_sha256"])
        assert result.receipt_sha256 is not None
        receipt_path = (
            self.root
            / "autonomy"
            / "session_evidence"
            / "session_receipt"
            / result.receipt_sha256[:2]
            / f"{result.receipt_sha256}.json"
        )
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))["payload"]
        profile = receipt["production_paper_risk_profile"]
        self.assertEqual("PAPER_STANDARD", profile["effective_stage"])
        self.assertEqual({"$decimal": "0.0025"}, profile["risk_per_trade_pct"])
        self.assertEqual({"$decimal": "0.10"}, profile["max_total_gross_exposure_pct"])
        self.assertEqual({"$decimal": "0.0050"}, profile["max_total_open_risk_pct"])
        self.assertEqual({"$decimal": "0.0100"}, profile["hard_daily_loss_pct"])

    def test_full_entry_fill_target_exit_writes_immutable_receipt(self) -> None:
        result = self.engine().run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual(
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE, self.controller.status().state
        )
        self.assertEqual(2, len(self.broker.submission_history))
        self.assertEqual({}, self.factory.store.owned_positions(result.run_id))
        self.assertIsNotNone(result.receipt_sha256)
        receipt = list(
            (self.root / "autonomy" / "session_evidence" / "nightly_inbox").glob(
                "*.json"
            )
        )
        self.assertEqual(1, len(receipt))
        operations = list(
            (self.root / "evidence-ledgers" / "paper_operations").glob("*.json")
        )
        self.assertEqual(1, len(operations))
        operation = json.loads(operations[0].read_text(encoding="utf-8"))
        self.assertTrue(operation["material"]["paper_only"])
        self.assertFalse(operation["material"]["alpha_label"])
        self.assertEqual(0, operation["authority"]["orders_submitted"])
        self.assertFalse(result.execution_lease_active)
        self.assertFalse(result.full_autonomy_proven)
        self.assertEqual("NONE", result.to_mapping()["github_runtime_authority"])
        self.assertEqual(
            "FIXED_FRACTIONAL_STOP_RISK",
            result.to_mapping()["production_position_sizing_method"],
        )
        self.assertEqual(
            "$25 TEST-ONLY", result.to_mapping()["broker_lifecycle_validation_cap"]
        )
        self.assertTrue(result.percentage_risk_authority)
        self.assertIsNotNone(result.risk_budget_snapshot_sha256)
        self.assertIsNotNone(result.percentage_risk_request_sha256)
        self.assertIsNotNone(result.percentage_risk_decision_sha256)
        self.assertIsNotNone(result.source_candidate_sha256)
        self.assertIsNotNone(result.candidate_proof_sha256)
        self.assertGreater(result.approved_quantity or Decimal("0"), Decimal("0"))
        entry = next(
            item
            for item in self.factory.store.list_intents(run_id=result.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(result.approved_quantity, entry.intent.quantity)
        self.assertIsNone(entry.intent.notional)
        self.assertNotEqual(
            Decimal("25"),
            (entry.intent.quantity or Decimal("0")) * Decimal("100.20"),
        )
        authority_binding = entry.approval_snapshot["percentage_execution_authority"]
        authority = self.factory.store.percentage_execution_authority(
            authority_binding["authority_id"]
        )
        self.assertIsNotNone(authority)
        self.assertEqual(entry.intent.intent_id, authority["consumed_by_intent_id"])
        self.assertEqual(
            result.percentage_risk_decision_sha256,
            authority["decision_sha256"],
        )

    def test_session_uses_exact_v8_paper_canary_policy(self) -> None:
        policy = paper_canary_policy()
        self.assertEqual(Decimal("0.0010"), policy.risk_per_trade_pct)
        self.assertEqual(Decimal("0.02"), policy.max_position_notional_pct)
        self.assertEqual(Decimal("0.02"), policy.max_total_gross_exposure_pct)
        self.assertEqual(Decimal("0.0010"), policy.max_total_open_risk_pct)
        self.assertEqual(Decimal("0.0025"), policy.hard_daily_loss_pct)
        self.assertEqual(1, policy.max_concurrent_positions)

    def test_startup_risk_snapshot_failure_blocks_before_broker_stack(self) -> None:
        self.risk_snapshots.fail_startup = True
        result = self.engine().run(max_iterations=1)
        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn("STARTUP_RISK_BUDGET_SNAPSHOT_UNAVAILABLE", result.reason_codes)
        self.assertEqual(1, self.risk_snapshots.startup_calls)
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)

    def test_decision_risk_snapshot_failure_releases_writer_fence(self) -> None:
        self.risk_snapshots.fail_decision = True
        result = self.engine().run(max_iterations=1)
        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn(
            "SESSION_ENGINE_EXCEPTION_RISK_SNAPSHOT_RuntimeError",
            result.reason_codes,
        )
        self.assertEqual(1, self.risk_snapshots.decision_calls)
        self.assertEqual(1, self.factory.count)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual([], self.broker.submission_history)

    def test_decision_risk_snapshot_is_fenced_from_concurrent_bot_writer(
        self,
    ) -> None:
        competing_acquisitions: list[bool] = []

        def probe_writer_lease() -> None:
            competing = SQLiteLease(
                self.factory.store,
                owner_id="competing-bot-writer",
                clock=self.clock,
            )
            acquired = competing.acquire()
            competing_acquisitions.append(acquired)
            if acquired:
                competing.release()
            raise RuntimeError("stop after observing the decision fence")

        self.risk_snapshots.decision_probe = probe_writer_lease
        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn(
            "SESSION_ENGINE_EXCEPTION_RISK_SNAPSHOT_RuntimeError",
            result.reason_codes,
        )
        self.assertEqual([False], competing_acquisitions)
        self.assertEqual(1, self.factory.count)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual([], self.broker.submission_history)

    def test_controller_demotion_before_candidate_aborts_without_broker_stack(
        self,
    ) -> None:
        self.controller.trip_safety(
            reason_code="TEST_PRIVATE_ACL_VERIFIER_TIMEOUT",
            facts={
                "safety_failure_detected": True,
                "new_entries_disabled": True,
            },
        )

        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn("SESSION_CONTROLLER_AUTHORITY_REVOKED", result.reason_codes)
        self.assertEqual(0, self.risk_snapshots.startup_calls)
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)
        evidence_path = next(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "session_controller_authority_revoked"
            ).rglob("*.json")
        )
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))["payload"]
        self.assertEqual("NO_NEW_ENTRIES", evidence["controller_state"])
        self.assertGreater(evidence["controller_revision"], 0)
        self.assertEqual(
            "TEST_PRIVATE_ACL_VERIFIER_TIMEOUT",
            evidence["controller_reason_code"],
        )
        self.assertFalse(evidence["owner_scoped_recovery_required"])
        self.assertFalse(evidence["exception_message_recorded"])

    def test_controller_demotion_with_flat_stack_closes_writer_lease(self) -> None:
        original_capture = self.risk_snapshots.capture_decision_snapshot

        def demote_after_flat_snapshot(*args, **kwargs):
            snapshot = original_capture(*args, **kwargs)
            self.controller.trip_safety(
                reason_code="TEST_EXTERNAL_CONTROLLER_DEMOTION",
                facts={
                    "safety_failure_detected": True,
                    "new_entries_disabled": True,
                },
            )
            return snapshot

        self.risk_snapshots.capture_decision_snapshot = demote_after_flat_snapshot

        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn("SESSION_CONTROLLER_AUTHORITY_REVOKED", result.reason_codes)
        self.assertEqual(1, self.factory.count)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual(0, result.broker_mutations)

    def test_lost_writer_fence_aborts_before_intent_and_releases_stack(self) -> None:
        stacks: list[TestStack] = []
        delegate = self.factory

        def capturing_factory(**kwargs):
            stack = delegate(**kwargs)
            stacks.append(stack)
            return stack

        def lose_writer_fence() -> None:
            self.assertEqual(1, len(stacks))
            self.assertTrue(stacks[0].lease.release())

        engine = self.engine()
        engine.stack_factory = capturing_factory
        self.risk_snapshots.decision_probe = lose_writer_fence

        result = engine.run(max_iterations=1)

        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertIn("SESSION_EXECUTOR_LEASE_LOST", result.reason_codes)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)
        evidence_path = next(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "session_execution_fence_loss"
            ).rglob("*.json")
        )
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))["payload"]
        self.assertFalse(evidence["executor_lease_held"])
        self.assertEqual("order_writer", evidence["executor_lease_name"])
        self.assertRegex(evidence["executor_lease_owner_sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual("LeaseLost", evidence["lease_exception_class"])
        self.assertFalse(evidence["owner_scoped_recovery_required"])

    def test_controller_demotion_after_owned_fill_uses_owner_scoped_recovery(
        self,
    ) -> None:
        original_poll = self.trade_updates.poll
        demoted = False

        def poll_then_demote(**kwargs):
            nonlocal demoted
            observation = original_poll(**kwargs)
            if not demoted and self.broker.list_positions():
                self.controller.trip_safety(
                    reason_code="TEST_EXTERNAL_CONTROLLER_DEMOTION",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
                demoted = True
            return observation

        self.trade_updates.poll = poll_then_demote

        result = self.engine().run(max_iterations=12)

        self.assertTrue(demoted)
        self.assertIn("SESSION_CONTROLLER_AUTHORITY_REVOKED", result.reason_codes)
        self.assertIn(
            result.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertTrue(self.broker.submission_history)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        entries = tuple(
            intent for intent in intents if intent.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            intent for intent in intents if intent.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertTrue(exits)
        for intent in exits:
            self.assertEqual(OrderSide.SELL, intent.intent.side)
        record = self.engine().sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertIn(record.state, {"RECOVERY_DUE", "SAFE_DISABLED", "COMPLETE"})
        evidence_path = next(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "session_controller_authority_revoked"
            ).rglob("*.json")
        )
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))["payload"]
        self.assertTrue(evidence["owner_scoped_recovery_required"])
        self.assertTrue(evidence["owner_scoped_recovery_preserved"])

    def test_controller_unavailable_after_owned_fill_still_submits_owned_exit(
        self,
    ) -> None:
        original_poll = self.trade_updates.poll
        original_status = self.controller.status
        unavailable = False

        def fail_when_unavailable():
            if unavailable:
                raise sqlite3.OperationalError("sensitive controller path unavailable")
            return original_status()

        def poll_then_fail_controller(**kwargs):
            nonlocal unavailable
            observation = original_poll(**kwargs)
            if not unavailable and self.broker.list_positions():
                unavailable = True
            return observation

        setattr(self.controller, "status", fail_when_unavailable)
        self.trade_updates.poll = poll_then_fail_controller

        result = self.engine().run(max_iterations=12)

        self.assertTrue(unavailable)
        self.assertIn("SESSION_CONTROLLER_STATE_UNAVAILABLE", result.reason_codes)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        entries = tuple(
            item for item in intents if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item for item in intents if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual(OrderSide.SELL, exits[0].intent.side)
        self.assertEqual(2, len(self.broker.submission_history))
        evidence_path = next(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "session_controller_authority_revoked"
            ).rglob("*.json")
        )
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))["payload"]
        self.assertEqual("OperationalError", evidence["controller_exception_class"])
        self.assertFalse(evidence["exception_message_recorded"])
        self.assertNotIn("sensitive controller path", evidence_path.read_text(encoding="utf-8"))

    def test_controller_demotion_at_entry_sink_persists_nothing(self) -> None:
        delegate = self.factory

        def demoting_factory(**kwargs):
            stack = delegate(**kwargs)
            original = stack.canary._entry_rejection_reasons

            def demote_after_reasons(*args, **inner_kwargs):
                reasons = original(*args, **inner_kwargs)
                if not reasons:
                    self.controller.trip_safety(
                        reason_code="TEST_DEMOTION_WINS_ENTRY_SINK_RACE",
                        facts={
                            "safety_failure_detected": True,
                            "new_entries_disabled": True,
                        },
                    )
                return reasons

            setattr(stack.canary, "_entry_rejection_reasons", demote_after_reasons)
            return stack

        engine = self.engine()
        engine.stack_factory = demoting_factory

        result = engine.run(max_iterations=1)

        self.assertIn("ENTRY_BLOCKED_OR_UNCERTAIN", result.reason_codes)
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)
        connection = sqlite3.connect(self.factory.store.path)
        try:
            authority_count = connection.execute(
                "SELECT COUNT(*) FROM percentage_execution_authorities_v1"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(0, authority_count)
        canary_documents = tuple(
            document["payload"]["result"]
            for path in (
                self.root / "autonomy" / "session_evidence" / "canary_result"
            ).rglob("*.json")
            if "result"
            in (document := json.loads(path.read_text(encoding="utf-8")))["payload"]
        )
        self.assertTrue(
            any(
                "PERCENTAGE_ENTRY_AUTHORITY_REVOKED" in item["reason_codes"]
                for item in canary_documents
            )
        )

    def test_writer_lease_loss_at_entry_sink_persists_nothing(self) -> None:
        delegate = self.factory

        def lease_losing_factory(**kwargs):
            stack = delegate(**kwargs)
            original = stack.canary._entry_rejection_reasons

            def release_after_reasons(*args, **inner_kwargs):
                reasons = original(*args, **inner_kwargs)
                if not reasons:
                    stale_token = stack.lease._authority_acquisition_token()
                    self.assertTrue(stack.lease.release())
                    successor_token = self.factory.store.acquire_lease(
                        "order_writer",
                        stack.lease.owner_id,
                        now_utc=self.clock(),
                        ttl=timedelta(seconds=30),
                    )
                    self.assertIsInstance(successor_token, str)
                    self.assertNotEqual(stale_token, successor_token)
                return reasons

            setattr(stack.canary, "_entry_rejection_reasons", release_after_reasons)
            return stack

        engine = self.engine()
        engine.stack_factory = lease_losing_factory

        result = engine.run(max_iterations=1)

        self.assertIn("ENTRY_BLOCKED_OR_UNCERTAIN", result.reason_codes)
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)
        connection = sqlite3.connect(self.factory.store.path)
        try:
            authority_count = connection.execute(
                "SELECT COUNT(*) FROM percentage_execution_authorities_v1"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(0, authority_count)
        successor = self.factory.store.get_lease("order_writer")
        self.assertIsNotNone(successor)
        assert successor is not None
        self.assertEqual("session-owner-1", successor.owner_id)
        canary_documents = tuple(
            document["payload"]["result"]
            for path in (
                self.root / "autonomy" / "session_evidence" / "canary_result"
            ).rglob("*.json")
            if "result"
            in (document := json.loads(path.read_text(encoding="utf-8")))["payload"]
        )
        self.assertTrue(
            any(
                "PERCENTAGE_ENTRY_PERSISTENCE_UNCERTAIN" in item["reason_codes"]
                for item in canary_documents
            )
        )

    def test_same_owner_reacquire_before_entry_reservation_dispatches_nothing(
        self,
    ) -> None:
        original_fence = self.controller.execution_authority_fence
        stacks: list[TestStack] = []
        fence_calls = 0

        def capturing_factory(**kwargs):
            stack = self.factory(**kwargs)
            stacks.append(stack)
            return stack

        @contextmanager
        def replace_lease_before_reservation(*, expected_revision):
            nonlocal fence_calls
            fence_calls += 1
            if fence_calls == 2:
                stack = stacks[0]
                stale_token = stack.lease._authority_acquisition_token()
                self.assertTrue(stack.lease.release())
                successor_token = self.factory.store.acquire_lease(
                    "order_writer",
                    stack.lease.owner_id,
                    now_utc=self.clock(),
                    ttl=timedelta(seconds=30),
                )
                self.assertIsInstance(successor_token, str)
                self.assertNotEqual(stale_token, successor_token)
            with original_fence(expected_revision=expected_revision) as revision:
                yield revision

        setattr(
            self.controller,
            "execution_authority_fence",
            replace_lease_before_reservation,
        )
        engine = self.engine()
        engine.stack_factory = capturing_factory

        result = engine.run(max_iterations=1)

        self.assertEqual([], self.broker.submission_history)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(0, intents[0].submission_attempts)
        proof_count = self.factory.store._connection.execute(
            "SELECT COUNT(*) FROM dispatch_proofs WHERE intent_id=?",
            (intents[0].intent.intent_id,),
        ).fetchone()[0]
        self.assertEqual(0, proof_count)

    def test_entry_fence_wins_then_demotion_commits_after_submit(self) -> None:
        submit_entered = Event()
        allow_submit = Event()
        demotion_finished = Event()
        original_submit = self.broker.submit_order

        def blocking_submit(*args, **kwargs):
            submit_entered.set()
            if not allow_submit.wait(5):
                raise AssertionError("entry-fence test submit barrier timed out")
            return original_submit(*args, **kwargs)

        setattr(self.broker, "submit_order", blocking_submit)
        engine = self.engine()
        results: list[object] = []
        failures: list[BaseException] = []

        def run_session() -> None:
            try:
                results.append(engine.run(max_iterations=1))
            except BaseException as error:
                failures.append(error)

        def demote() -> None:
            try:
                self.controller.trip_safety(
                    reason_code="TEST_FENCE_WINS_BEFORE_DEMOTION",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            except BaseException as error:
                failures.append(error)
            finally:
                demotion_finished.set()

        session_thread = Thread(target=run_session, daemon=True)
        session_thread.start()
        self.assertTrue(submit_entered.wait(5))
        demotion_thread = Thread(target=demote, daemon=True)
        demotion_thread.start()
        # Durable reservation/proof issuance under the exact controller
        # revision already linearized this one-use submit. Demotion must not
        # wait on the broker call; exact-ID recovery owns the in-flight result.
        self.assertTrue(demotion_finished.wait(2))
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, self.controller.status().state)
        allow_submit.set()
        session_thread.join(10)
        demotion_thread.join(10)

        self.assertFalse(session_thread.is_alive())
        self.assertFalse(demotion_thread.is_alive())
        self.assertEqual([], failures)
        self.assertEqual(1, len(results))
        self.assertEqual(1, len(self.broker.submission_history))
        self.assertTrue(demotion_finished.is_set())

    def test_demotion_between_persist_and_dispatch_retires_confirmed_absent_entry(
        self,
    ) -> None:
        original_fence = self.controller.execution_authority_fence
        calls = 0
        lookups: list[str] = []
        original_lookup = self.broker.get_order_by_client_order_id

        @contextmanager
        def demote_before_second_gate(*, expected_revision):
            nonlocal calls
            calls += 1
            if calls == 2:
                self.controller.trip_safety(
                    reason_code="TEST_DEMOTION_WINS_DISPATCH_RESERVATION_RACE",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            with original_fence(expected_revision=expected_revision) as revision:
                yield revision

        def recording_lookup(client_order_id):
            lookups.append(client_order_id)
            return original_lookup(client_order_id)

        setattr(self.controller, "execution_authority_fence", demote_before_second_gate)
        setattr(self.broker, "get_order_by_client_order_id", recording_lookup)

        result = self.engine().run(max_iterations=1)

        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.REJECTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertIsNone(intents[0].broker_order_id)
        self.assertEqual([intents[0].intent.client_order_id], lookups)
        self.assertEqual([], self.broker.submission_history)

    def test_core_lock_contention_during_persist_releases_controller_for_trip(
        self,
    ) -> None:
        core_locked = Event()
        release_core = Event()
        fence_entered = Event()
        trip_finished = Event()
        failures: list[BaseException] = []
        holder_threads: list[Thread] = []
        trip_states: list[AutonomyState] = []
        original_fence = self.controller.execution_authority_fence

        def hold_core_store() -> None:
            try:
                with self.factory.store._lock:
                    core_locked.set()
                    if not release_core.wait(5):
                        raise AssertionError("core lock holder timed out")
            except BaseException as error:
                failures.append(error)

        @contextmanager
        def observed_fence(*, expected_revision):
            with original_fence(expected_revision=expected_revision) as revision:
                holder = Thread(target=hold_core_store, daemon=True)
                holder_threads.append(holder)
                holder.start()
                if not core_locked.wait(2):
                    raise AssertionError("core lock was not acquired")
                fence_entered.set()
                yield revision

        def trip_controller() -> None:
            try:
                if not fence_entered.wait(5):
                    raise AssertionError("controller fence was not entered")
                trip_status = self.controller.trip_safety(
                    reason_code="TEST_CORE_PERSIST_CONTENTION_TRIP",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
                trip_states.append(trip_status.state)
            except BaseException as error:
                failures.append(error)
            finally:
                trip_finished.set()
                release_core.set()

        setattr(self.controller, "execution_authority_fence", observed_fence)
        trip_thread = Thread(target=trip_controller, daemon=True)
        trip_thread.start()
        result = self.engine().run(max_iterations=1)
        trip_thread.join(5)
        for holder in holder_threads:
            holder.join(5)

        self.assertTrue(trip_finished.is_set())
        self.assertEqual([], failures)
        self.assertEqual([AutonomyState.NO_NEW_ENTRIES], trip_states)
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)

    def test_post_persist_audit_contention_does_not_hold_controller_fence(
        self,
    ) -> None:
        core_locked = Event()
        release_core = Event()
        audit_entered = Event()
        trip_finished = Event()
        failures: list[BaseException] = []
        trip_states: list[AutonomyState] = []
        holder_threads: list[Thread] = []
        original_append_audit = self.factory.store.append_audit
        blocked_once = False

        def hold_core_store() -> None:
            try:
                with self.factory.store._lock:
                    core_locked.set()
                    if not release_core.wait(5):
                        raise AssertionError("post-persist audit lock timed out")
            except BaseException as error:
                failures.append(error)

        def contended_append(event_type, *args, **kwargs):
            nonlocal blocked_once
            if event_type == "intent_persisted" and not blocked_once:
                blocked_once = True
                holder = Thread(target=hold_core_store, daemon=True)
                holder_threads.append(holder)
                holder.start()
                if not core_locked.wait(2):
                    raise AssertionError("post-persist core lock was not acquired")
                audit_entered.set()
            return original_append_audit(event_type, *args, **kwargs)

        def trip_controller() -> None:
            try:
                if not audit_entered.wait(5):
                    raise AssertionError("post-persist audit was not entered")
                trip_status = self.controller.trip_safety(
                    reason_code="TEST_POST_PERSIST_AUDIT_CONTENTION_TRIP",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
                trip_states.append(trip_status.state)
            except BaseException as error:
                failures.append(error)
            finally:
                trip_finished.set()
                release_core.set()

        self.factory.store.append_audit = contended_append  # type: ignore[method-assign]
        trip_thread = Thread(target=trip_controller, daemon=True)
        trip_thread.start()
        result = self.engine().run(max_iterations=1)
        trip_thread.join(5)
        for holder in holder_threads:
            holder.join(5)

        self.assertTrue(trip_finished.is_set())
        self.assertEqual([], failures)
        self.assertEqual([AutonomyState.NO_NEW_ENTRIES], trip_states)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.REJECTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)

    def test_sqlite_writer_contention_is_bounded_and_restores_timeout(self) -> None:
        fence_entered = Event()
        trip_finished = Event()
        failures: list[BaseException] = []
        trip_states: list[AutonomyState] = []
        original_fence = self.controller.execution_authority_fence

        @contextmanager
        def sqlite_contended_fence(*, expected_revision):
            try:
                with original_fence(expected_revision=expected_revision) as revision:
                    writer = sqlite3.connect(
                        self.factory.store.path,
                        timeout=0.1,
                        isolation_level=None,
                    )
                    writer.execute("BEGIN IMMEDIATE")
                    fence_entered.set()
                    try:
                        yield revision
                    finally:
                        writer.execute("ROLLBACK")
                        writer.close()
            finally:
                if fence_entered.is_set() and not trip_finished.wait(2):
                    failures.append(
                        AssertionError("SQLite contention trip did not finish")
                    )

        def trip_controller() -> None:
            try:
                if not fence_entered.wait(5):
                    raise AssertionError("SQLite-contended fence was not entered")
                trip_status = self.controller.trip_safety(
                    reason_code="TEST_SQLITE_CORE_CONTENTION_TRIP",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
                trip_states.append(trip_status.state)
            except BaseException as error:
                failures.append(error)
            finally:
                trip_finished.set()

        setattr(
            self.controller,
            "execution_authority_fence",
            sqlite_contended_fence,
        )
        trip_thread = Thread(target=trip_controller, daemon=True)
        trip_thread.start()
        result = self.engine().run(max_iterations=1)
        trip_thread.join(5)

        self.assertTrue(trip_finished.is_set())
        self.assertEqual([], failures)
        self.assertEqual([AutonomyState.NO_NEW_ENTRIES], trip_states)
        timeout = self.factory.store._connection.execute(
            "PRAGMA busy_timeout"
        ).fetchone()[0]
        self.assertEqual(5000, int(timeout))
        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)

    def test_core_lock_contention_during_reservation_releases_trip_and_retires(
        self,
    ) -> None:
        core_locked = Event()
        release_core = Event()
        reservation_fence_entered = Event()
        trip_finished = Event()
        failures: list[BaseException] = []
        holder_threads: list[Thread] = []
        trip_states: list[AutonomyState] = []
        original_fence = self.controller.execution_authority_fence
        calls = 0

        def hold_core_store() -> None:
            try:
                with self.factory.store._lock:
                    core_locked.set()
                    if not release_core.wait(5):
                        raise AssertionError("core lock holder timed out")
            except BaseException as error:
                failures.append(error)

        @contextmanager
        def contend_on_reservation(*, expected_revision):
            nonlocal calls
            calls += 1
            with original_fence(expected_revision=expected_revision) as revision:
                if calls == 2:
                    holder = Thread(target=hold_core_store, daemon=True)
                    holder_threads.append(holder)
                    holder.start()
                    if not core_locked.wait(2):
                        raise AssertionError("core lock was not acquired")
                    reservation_fence_entered.set()
                yield revision

        def trip_controller() -> None:
            try:
                if not reservation_fence_entered.wait(5):
                    raise AssertionError("reservation fence was not entered")
                trip_status = self.controller.trip_safety(
                    reason_code="TEST_CORE_RESERVATION_CONTENTION_TRIP",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
                trip_states.append(trip_status.state)
            except BaseException as error:
                failures.append(error)
            finally:
                trip_finished.set()
                release_core.set()

        setattr(
            self.controller,
            "execution_authority_fence",
            contend_on_reservation,
        )
        trip_thread = Thread(target=trip_controller, daemon=True)
        trip_thread.start()
        result = self.engine().run(max_iterations=1)
        trip_thread.join(5)
        for holder in holder_threads:
            holder.join(5)

        self.assertTrue(trip_finished.is_set())
        self.assertEqual([], failures)
        self.assertEqual([AutonomyState.NO_NEW_ENTRIES], trip_states)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.REJECTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)

    def test_persist_samples_lease_clock_after_bounded_transaction_begins(self) -> None:
        original_transaction = self.factory.store._transaction
        authority_transactions = 0

        @contextmanager
        def advance_after_begin(*, lock_wait_seconds=None, sqlite_busy_timeout_ms=None):
            nonlocal authority_transactions
            with original_transaction(
                lock_wait_seconds=lock_wait_seconds,
                sqlite_busy_timeout_ms=sqlite_busy_timeout_ms,
            ) as connection:
                if lock_wait_seconds == 0.25:
                    authority_transactions += 1
                    if authority_transactions == 1:
                        self.clock.value += timedelta(seconds=16)
                yield connection

        self.factory.store._transaction = advance_after_begin  # type: ignore[method-assign]
        try:
            result = self.engine().run(max_iterations=1)
        finally:
            self.factory.store._transaction = original_transaction  # type: ignore[method-assign]

        self.assertEqual((), self.factory.store.list_intents(run_id=result.run_id))
        self.assertEqual([], self.broker.submission_history)

    def test_reservation_samples_lease_clock_after_bounded_transaction_begins(
        self,
    ) -> None:
        original_transaction = self.factory.store._transaction
        authority_transactions = 0

        @contextmanager
        def advance_after_begin(*, lock_wait_seconds=None, sqlite_busy_timeout_ms=None):
            nonlocal authority_transactions
            with original_transaction(
                lock_wait_seconds=lock_wait_seconds,
                sqlite_busy_timeout_ms=sqlite_busy_timeout_ms,
            ) as connection:
                if lock_wait_seconds == 0.25:
                    authority_transactions += 1
                    if authority_transactions == 2:
                        self.clock.value += timedelta(seconds=16)
                yield connection

        self.factory.store._transaction = advance_after_begin  # type: ignore[method-assign]
        try:
            result = self.engine().run(max_iterations=1)
        finally:
            self.factory.store._transaction = original_transaction  # type: ignore[method-assign]

        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.PERSISTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)

    def test_core_store_rejects_nested_transactions_with_typed_error(self) -> None:
        with self.assertRaisesRegex(StorageError, "nested store transaction"):
            with self.factory.store._transaction():
                with self.factory.store._transaction():
                    self.fail("nested transaction unexpectedly entered")
        self.assertEqual((), self.factory.store.list_intents())

    def test_pending_entry_lookup_uses_bounded_composite_index(self) -> None:
        pending_states = (
            OrderState.PERSISTED.value,
            OrderState.SUBMITTING.value,
            OrderState.SUBMITTED.value,
        )
        plan = self.factory.store._fetchall(
            "EXPLAIN QUERY PLAN SELECT intent_id FROM order_intents "
            "WHERE symbol=? AND purpose=? AND state IN (?,?,?) LIMIT 1",
            ("SPY", OrderPurpose.ENTRY.value, *pending_states),
        )
        details = tuple(str(row[3]) for row in plan)
        self.assertTrue(
            any(
                "SEARCH order_intents" in detail
                and "ix_order_intents_symbol_purpose_state" in detail
                for detail in details
            ),
            details,
        )
        self.assertFalse(any("SCAN order_intents" in detail for detail in details))

    def test_restart_recovery_retires_confirmed_absent_persisted_entry(self) -> None:
        original_fence = self.controller.execution_authority_fence
        calls = 0
        stacks: list[TestStack] = []
        captured: dict[str, object] = {}
        original_factory = self.factory

        @contextmanager
        def demote_before_second_gate(*, expected_revision):
            nonlocal calls
            calls += 1
            if calls == 2:
                self.controller.trip_safety(
                    reason_code="TEST_PERSISTED_ENTRY_RESTART_RECOVERY",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            with original_fence(expected_revision=expected_revision) as revision:
                yield revision

        def crash_after_persist_factory(**kwargs):
            stack = original_factory(**kwargs)
            stacks.append(stack)
            original_start = stack.canary._start_verified_percentage_entry
            original_retire = stack.executor.retire_unsubmitted_revoked_entry
            captured["retire"] = original_retire

            def capture_start(
                original_candidate,
                sized_candidate,
                context,
                arm_token,
                **inner_kwargs,
            ):
                captured["candidate"] = original_candidate
                captured["context"] = context
                return original_start(
                    original_candidate,
                    sized_candidate,
                    context,
                    arm_token,
                    **inner_kwargs,
                )

            def simulate_crash_before_retirement(_intent_id):
                raise ValueError("simulated restart seam")

            setattr(stack.canary, "_start_verified_percentage_entry", capture_start)
            setattr(
                stack.executor,
                "retire_unsubmitted_revoked_entry",
                simulate_crash_before_retirement,
            )
            return stack

        setattr(self.controller, "execution_authority_fence", demote_before_second_gate)
        engine = self.engine()
        engine.stack_factory = crash_after_persist_factory
        initial = engine.run(max_iterations=1)
        intents = self.factory.store.list_intents(run_id=initial.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.PERSISTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)

        stack = stacks[0]
        setattr(
            stack.executor,
            "retire_unsubmitted_revoked_entry",
            captured["retire"],
        )
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=initial.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=captured["context"],
                arm_token=stack.arm_token,
                candidate=captured["candidate"],
            )
        finally:
            recovery_lease.release()

        refreshed = self.factory.store.list_intents(run_id=initial.run_id)
        self.assertEqual(1, len(refreshed))
        self.assertEqual(OrderState.REJECTED, refreshed[0].state)
        self.assertEqual(0, refreshed[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)
        self.assertNotIn("OWNED_ENTRY_NOT_EXACTLY_CANCELABLE", recovery.reason_codes)

    def test_broker_present_persisted_entry_is_reconciled_and_exactly_canceled(
        self,
    ) -> None:
        original_fence = self.controller.execution_authority_fence
        calls = 0
        retirement_refusals: list[tuple[OrderState, int]] = []
        original_factory = self.factory

        @contextmanager
        def broker_present_before_second_gate(*, expected_revision):
            nonlocal calls
            calls += 1
            if calls == 2:
                stored = self.factory.store.list_intents()[0]
                self.broker._orders[stored.intent.client_order_id] = BrokerOrder(
                    client_order_id=stored.intent.client_order_id,
                    broker_order_id="broker-present-owned-entry",
                    symbol=stored.intent.symbol,
                    side=stored.intent.side,
                    state=OrderState.NEW,
                    updated_at_utc=self.clock(),
                    quantity=stored.intent.quantity,
                    notional=stored.intent.notional,
                    run_id=stored.intent.run_id,
                )
                self.controller.trip_safety(
                    reason_code="TEST_BROKER_PRESENT_BEFORE_DISPATCH",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            with original_fence(expected_revision=expected_revision) as revision:
                yield revision

        setattr(self.controller, "execution_authority_fence", broker_present_before_second_gate)

        def observing_factory(**kwargs):
            stack = original_factory(**kwargs)
            original_retire = stack.executor.retire_unsubmitted_revoked_entry

            def observe_refusal(intent_id):
                try:
                    return original_retire(intent_id)
                except ExecutionError:
                    stored = self.factory.store.get_intent(intent_id)
                    assert stored is not None
                    retirement_refusals.append(
                        (stored.state, stored.submission_attempts)
                    )
                    raise

            setattr(
                stack.executor,
                "retire_unsubmitted_revoked_entry",
                observe_refusal,
            )
            return stack

        engine = self.engine()
        engine.stack_factory = observing_factory
        result = engine.run(max_iterations=1)

        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual([(OrderState.PERSISTED, 0)], retirement_refusals)
        self.assertEqual(OrderState.CANCELED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual("broker-present-owned-entry", intents[0].broker_order_id)
        self.assertEqual(
            [intents[0].intent.client_order_id],
            self.broker.cancel_history,
        )
        self.assertEqual({}, self.factory.store.owned_positions(result.run_id))
        self.assertEqual([], self.broker.submission_history)

    def test_revoked_persisted_entry_lookup_uncertainty_refuses_retirement(self) -> None:
        original_fence = self.controller.execution_authority_fence
        calls = 0

        @contextmanager
        def demote_before_second_gate(*, expected_revision):
            nonlocal calls
            calls += 1
            if calls == 2:
                self.controller.trip_safety(
                    reason_code="TEST_LOOKUP_UNCERTAIN_BEFORE_DISPATCH",
                    facts={
                        "safety_failure_detected": True,
                        "new_entries_disabled": True,
                    },
                )
            with original_fence(expected_revision=expected_revision) as revision:
                yield revision

        def uncertain_lookup(_client_order_id):
            raise BrokerError("sensitive broker lookup failure")

        setattr(self.controller, "execution_authority_fence", demote_before_second_gate)
        setattr(self.broker, "get_order_by_client_order_id", uncertain_lookup)
        result = self.engine().run(max_iterations=1)

        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.PERSISTED, intents[0].state)
        self.assertEqual(0, intents[0].submission_attempts)
        self.assertEqual([], self.broker.submission_history)

    def test_consumed_protected_dispatch_unknown_reconciles_without_retry(self) -> None:
        original_submit = self.broker.submit_order
        fired = False

        def accept_then_unknown(*args, **kwargs):
            nonlocal fired
            order = original_submit(*args, **kwargs)
            if not fired:
                fired = True
                raise BrokerSubmissionUnknown("test accepted response lost")
            return order

        setattr(self.broker, "submit_order", accept_then_unknown)

        result = self.engine().run(max_iterations=1)

        self.assertTrue(fired)
        self.assertEqual(1, len(self.broker.submission_history))
        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(1, intents[0].submission_attempts)
        self.assertIn(
            intents[0].state,
            {
                OrderState.ACCEPTED,
                OrderState.NEW,
                OrderState.SUBMITTED,
                OrderState.FILLED,
            },
        )

    def _lease_loss_before_final_proof_fixture(self):
        delegate = self.factory
        stacks: list[TestStack] = []
        captured: dict[str, object] = {}

        def lease_losing_factory(**kwargs):
            stack = delegate(**kwargs)
            stacks.append(stack)
            original_start = stack.canary._start_verified_percentage_entry
            original_guard = stack.executor.broker._dispatch_guard
            assert original_guard is not None

            def capture_start(
                original_candidate,
                sized_candidate,
                context,
                arm_token,
                **inner_kwargs,
            ):
                captured["candidate"] = original_candidate
                captured["context"] = context
                return original_start(
                    original_candidate,
                    sized_candidate,
                    context,
                    arm_token,
                    **inner_kwargs,
                )

            def lose_lease_then_consume(raw_proof, mutation_id, action):
                self.assertTrue(stack.lease.release())
                self.assertTrue(
                    successor_token := self.factory.store.acquire_lease(
                        "order_writer",
                        "successor-owner-before-consume",
                        now_utc=self.clock(),
                        ttl=timedelta(seconds=30),
                    )
                )
                captured["successor_token"] = successor_token
                return original_guard(raw_proof, mutation_id, action)

            stack.executor.broker._dispatch_guard = lose_lease_then_consume
            setattr(stack.canary, "_start_verified_percentage_entry", capture_start)
            return stack

        engine = self.engine()
        engine.stack_factory = lease_losing_factory

        result = engine.run(max_iterations=1)

        return (
            result,
            stacks[0],
            cast(TradeCandidate, captured["candidate"]),
            cast(RiskContext, captured["context"]),
            cast(str, captured["successor_token"]),
        )

    def test_lease_loss_before_final_proof_consumption_calls_no_broker(self) -> None:
        result, stack, candidate, context, _successor_token = (
            self._lease_loss_before_final_proof_fixture()
        )

        self.assertEqual([], self.broker.submission_history)
        intents = self.factory.store.list_intents(run_id=result.run_id)
        self.assertEqual(1, len(intents))
        self.assertEqual(OrderState.SUBMITTING, intents[0].state)
        self.assertEqual(1, intents[0].submission_attempts)
        self.assertIsNone(intents[0].broker_order_id)
        successor = self.factory.store.get_lease("order_writer")
        self.assertIsNotNone(successor)
        assert successor is not None
        self.assertEqual("successor-owner-before-consume", successor.owner_id)
        self.clock.value += timedelta(seconds=31)
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=result.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
        finally:
            recovery_lease.release()
        retired = self.factory.store.get_intent(intents[0].intent.intent_id)
        self.assertIsNotNone(retired)
        assert retired is not None
        self.assertEqual(OrderState.REJECTED, retired.state)
        self.assertNotIn("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", recovery.reason_codes)
        self.assertEqual([], self.broker.submission_history)

    def test_live_unconsumed_dispatch_is_preserved_on_restart(self) -> None:
        result, stack, candidate, context, successor_token = (
            self._lease_loss_before_final_proof_fixture()
        )
        intent = self.factory.store.list_intents(run_id=result.run_id)[0]
        self.assertTrue(
            self.factory.store.release_lease(
                "order_writer",
                "successor-owner-before-consume",
                successor_token,
            )
        )
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=result.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
        finally:
            recovery_lease.release()
        preserved = self.factory.store.get_intent(intent.intent.intent_id)
        self.assertIsNotNone(preserved)
        assert preserved is not None
        self.assertEqual(OrderState.SUBMITTING, preserved.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovery.status)
        self.assertEqual([], self.broker.submission_history)

    def test_expired_unconsumed_dispatch_broker_presence_is_preserved(self) -> None:
        result, stack, candidate, context, _successor_token = (
            self._lease_loss_before_final_proof_fixture()
        )
        intent = self.factory.store.list_intents(run_id=result.run_id)[0]
        self.broker._orders[intent.intent.client_order_id] = BrokerOrder(
            client_order_id=intent.intent.client_order_id,
            broker_order_id="broker-present-reserved-entry",
            symbol=intent.intent.symbol,
            side=intent.intent.side,
            state=OrderState.NEW,
            updated_at_utc=self.clock(),
            quantity=intent.intent.quantity,
            notional=intent.intent.notional,
            run_id=intent.intent.run_id,
        )
        self.clock.value += timedelta(seconds=31)
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=result.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
        finally:
            recovery_lease.release()
        preserved = self.factory.store.get_intent(intent.intent.intent_id)
        self.assertIsNotNone(preserved)
        assert preserved is not None
        self.assertEqual(OrderState.SUBMITTING, preserved.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovery.status)
        self.assertEqual([], self.broker.cancel_history)

    def test_expired_unconsumed_dispatch_lookup_uncertainty_is_preserved(self) -> None:
        result, stack, candidate, context, _successor_token = (
            self._lease_loss_before_final_proof_fixture()
        )
        intent = self.factory.store.list_intents(run_id=result.run_id)[0]

        def uncertain_lookup(_client_order_id):
            raise BrokerError("sensitive reserved lookup failure")

        setattr(self.broker, "get_order_by_client_order_id", uncertain_lookup)
        self.clock.value += timedelta(seconds=31)
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=result.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
        finally:
            recovery_lease.release()
        preserved = self.factory.store.get_intent(intent.intent.intent_id)
        self.assertIsNotNone(preserved)
        assert preserved is not None
        self.assertEqual(OrderState.SUBMITTING, preserved.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovery.status)
        self.assertEqual([], self.broker.submission_history)

    def test_missing_dispatch_proof_is_preserved_on_restart(self) -> None:
        result, stack, candidate, context, _successor_token = (
            self._lease_loss_before_final_proof_fixture()
        )
        intent = self.factory.store.list_intents(run_id=result.run_id)[0]
        with self.factory.store._transaction() as connection:
            connection.execute(
                "DELETE FROM dispatch_proofs WHERE intent_id=? AND action='submit'",
                (intent.intent.intent_id,),
            )
        self.clock.value += timedelta(seconds=31)
        recovery_lease = self._install_fresh_recovery_lease(stack)
        try:
            recovery = stack.canary.recover_failure(
                run_id=result.run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
                context=context,
                arm_token=stack.arm_token,
                candidate=candidate,
            )
        finally:
            recovery_lease.release()
        preserved = self.factory.store.get_intent(intent.intent.intent_id)
        self.assertIsNotNone(preserved)
        assert preserved is not None
        self.assertEqual(OrderState.SUBMITTING, preserved.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovery.status)
        self.assertEqual([], self.broker.submission_history)

    def test_broker_exception_releases_controller_fence_lock(self) -> None:
        def failing_submit(*_args, **_kwargs):
            raise BrokerError("test broker failure at fenced submit")

        setattr(self.broker, "submit_order", failing_submit)

        result = self.engine().run(max_iterations=1)

        self.assertIn("SESSION_ENGINE_EXCEPTION_SESSION_LOOP_BrokerError", result.reason_codes)
        status = self.controller.status()
        if status.state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }:
            status = self.controller.trip_safety(
                reason_code="TEST_FENCE_LOCK_RELEASED_AFTER_BROKER_ERROR",
                facts={
                    "safety_failure_detected": True,
                    "new_entries_disabled": True,
                },
            )
        self.assertIn(
            status.state,
            {
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                AutonomyState.SAFE_DISABLED_STATE,
            },
        )

    def test_transient_stack_factory_failure_retries_same_candidate(self) -> None:
        attempts = 0
        delegate = self.factory

        def transient_factory(**kwargs):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise BrokerError("paper broker read failed")
            return delegate(**kwargs)

        engine = self.engine()
        engine.stack_factory = transient_factory

        result = engine.run(max_iterations=12)

        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual(3, attempts)
        self.assertEqual("SPY", result.selected_symbol)
        evidence_root = self.root / "autonomy" / "session_evidence"
        retry_documents = [
            json.loads(path.read_text(encoding="utf-8"))
            for path in evidence_root.joinpath(
                "candidate_infrastructure_retry"
            ).rglob("*.json")
        ]
        self.assertEqual(2, len(retry_documents))
        for document in retry_documents:
            payload = document["payload"]
            self.assertEqual("STACK_FACTORY", payload["failing_step"])
            self.assertEqual("BrokerError", payload["exception_class"])
            self.assertFalse(payload["exception_message_recorded"])
            self.assertNotIn("paper broker read failed", json.dumps(document))
        retry_receipts = [
            json.loads(path.read_text(encoding="utf-8"))["payload"]
            for path in evidence_root.joinpath("session_receipt").rglob("*.json")
            if "INFRASTRUCTURE_RETRY_IN_PROGRESS"
            in json.loads(path.read_text(encoding="utf-8"))["payload"][
                "reason_codes"
            ]
        ]
        self.assertEqual(2, len(retry_receipts))
        self.assertTrue(
            all("STACK_FACTORY" in receipt["reason_codes"] for receipt in retry_receipts)
        )
        self.assertTrue(
            all("BrokerError" in receipt["reason_codes"] for receipt in retry_receipts)
        )

    def test_persistent_stack_failure_releases_symbol_without_controller_trip(
        self,
    ) -> None:
        attempts = 0

        def persistent_factory(**_kwargs):
            nonlocal attempts
            attempts += 1
            raise ConnectionError("account-payload-must-never-be-recorded")

        engine = self.engine()
        engine.stack_factory = persistent_factory

        result = engine.run(max_iterations=1)

        self.assertEqual(SessionStatus.SCANNING, result.status)
        self.assertEqual(3, attempts)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(("SPY",), record.exhausted_symbols)
        self.assertIsNone(record.selected_symbol)
        self.assertNotIn("NO_NEW_ENTRIES", self.controller.status().state.value)
        self.assertEqual([], self.broker.submission_history)
        evidence_root = self.root / "autonomy" / "session_evidence"
        release_path = next(
            evidence_root.joinpath(
                "candidate_opportunity_expiry_release"
            ).rglob("*.json")
        )
        release = json.loads(release_path.read_text(encoding="utf-8"))
        self.assertEqual("STACK_FACTORY", release["payload"]["failing_step"])
        self.assertEqual("ConnectionError", release["payload"]["exception_class"])
        self.assertNotIn("account-payload", json.dumps(release))
        continuation_receipt = next(
            json.loads(path.read_text(encoding="utf-8"))["payload"]
            for path in evidence_root.joinpath("session_receipt").rglob("*.json")
            if "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES"
            in json.loads(path.read_text(encoding="utf-8"))["payload"][
                "reason_codes"
            ]
        )
        self.assertIn("STACK_FACTORY", continuation_receipt["reason_codes"])
        self.assertIn("ConnectionError", continuation_receipt["reason_codes"])
        self.assertEqual(3, continuation_receipt["symbols_remaining"])

    def test_three_percent_drawdown_without_candidate_enters_flat_recovery(
        self,
    ) -> None:
        # Preserve the prior $100,000 high-water while making the current
        # account observation 4% lower.  A three-percent drawdown lock is not
        # an ordinary session NO_TRADE: it must enter the durable recovery
        # sequence so the GET-only five-clean-session gate can later operate.
        self.broker._equity = Decimal("96000")
        for symbol in FROZEN_UNIVERSE:
            self.data.breakouts[symbol] = None

        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.SAFE_DISABLED, result.status)
        self.assertIn("PERCENTAGE_RISK_DRAWDOWN_LOCK", result.reason_codes)
        self.assertIn("VERIFIED_FLAT_SAFE_DISABLED", result.reason_codes)
        self.assertEqual(
            AutonomyState.SAFE_DISABLED_STATE,
            self.controller.status().state,
        )
        self.assertEqual(0, result.broker_mutations)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual(0, self.factory.count)

    def test_standard_startup_drawdown_demotes_to_canary_before_recovery(
        self,
    ) -> None:
        self.broker._equity = Decimal("96000")
        for symbol in FROZEN_UNIVERSE:
            self.data.breakouts[symbol] = None

        result = self.engine(risk_policy=paper_standard_policy()).run(max_iterations=1)

        self.assertEqual(SessionStatus.SAFE_DISABLED, result.status)
        self.assertEqual("PAPER_CANARY", result.active_risk_stage)
        self.assertEqual(paper_canary_policy().policy_sha256, result.risk_policy_sha256)
        record = self.engine().sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual("PAPER_CANARY", record.active_risk_stage)
        self.assertEqual(paper_canary_policy().policy_sha256, record.risk_policy_sha256)
        self.assertEqual(
            AutonomyState.SAFE_DISABLED_STATE, self.controller.status().state
        )
        self.assertEqual(0, result.broker_mutations)
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)

    def test_risk_capture_after_expiry_exhausts_symbol_with_snapshot_evidence(
        self,
    ) -> None:
        self.risk_snapshots.decision_delay = timedelta(minutes=5)
        engine = self.engine()
        result = engine.run(max_iterations=1)
        self.assertEqual(SessionStatus.SCANNING, result.status)
        self.assertEqual(1, self.factory.count)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))
        self.assertEqual([], self.broker.submission_history)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(("SPY",), record.exhausted_symbols)
        self.assertIsNone(record.selected_symbol)
        snapshots = tuple(
            (self.root / "autonomy" / "session_evidence" / "risk_budget_snapshot").glob(
                "*/*.json"
            )
        )
        self.assertEqual(2, len(snapshots))
        release_path = next(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "candidate_opportunity_expiry_release"
            ).glob("*/*.json")
        )
        release = json.loads(release_path.read_text(encoding="utf-8"))["payload"]
        self.assertEqual(
            "PERCENTAGE_RISK_CAPTURE_MISSED_CAUSAL_WINDOW",
            release["reason_code"],
        )
        self.assertEqual("NONE", release["price_or_gate_retry_authority"])
        self.assertEqual(
            [],
            list(
                (
                    self.root
                    / "autonomy"
                    / "session_evidence"
                    / "candidate_infrastructure_retry"
                ).glob("*/*.json")
            ),
        )

    def test_partial_fill_is_canceled_and_only_owned_quantity_exits(self) -> None:
        self.trade_updates.fill_mode = "partial"
        result = self.engine().run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual(1, len(self.broker.cancel_history))
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=result.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(exits))
        self.assertEqual(Decimal("0.05"), exits[0].intent.quantity)

    def test_adverse_partial_fill_cancels_remaining_entry_before_owner_exit(
        self,
    ) -> None:
        # Use the real production reconstruction against the same fake broker
        # and transactional ledger as the session executor.  The adverse fill
        # consumes more than the preregistered execution buffer, so the exact
        # remainder must be canceled rather than repriced or replaced upward.
        self.risk_snapshots = ProductionPaperRiskSnapshotSource(
            read_client=self.broker,
            store=self.factory.store,
            state_root=self.root,
            clock=self.clock,
            paper_risk_capital_ceiling=Decimal("1000"),
        )
        self.trade_updates.fill_mode = "partial"
        self.trade_updates.entry_fill_price = Decimal("102")

        first = self.engine().run(max_iterations=12)

        self.assertEqual(SessionStatus.RECOVERY_DUE, first.status)
        self.assertIn("RISK_MANAGEMENT_SNAPSHOT_UNAVAILABLE", first.reason_codes)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual(
            [entries[0].intent.client_order_id], self.broker.cancel_history
        )
        self.assertEqual(Decimal("0.05"), exits[0].intent.quantity)
        self.assertEqual(
            Decimal("0.05"),
            self.factory.store.recorded_fill_quantity(
                entries[0].intent.client_order_id
            ),
        )
        self.assertNotIn(OrderState.REPLACED, {item.state for item in entries})
        self.assertEqual(2, len(self.broker.submission_history))

        completed = self.engine().run(max_iterations=12)

        self.assertEqual(SessionStatus.SAFE_DISABLED, completed.status)
        self.assertEqual({}, self.factory.store.owned_positions(completed.run_id))
        self.assertEqual(2, len(self.broker.submission_history))
        self.assertEqual(1, len(self.broker.cancel_history))

    def test_post_entry_hard_daily_loss_triggers_exact_owner_recovery(self) -> None:
        # The fake risk ceiling is $1,000, so PAPER_CANARY's 0.25% hard
        # daily-loss boundary is $2.50.  This observation is made only after
        # the entry update, proving the management loop enforces the same V8
        # limit and routes through the existing owner-scoped recovery path.
        self.risk_snapshots.management_realized_pnl = Decimal("-3")

        first = self.engine().run(max_iterations=12)

        self.assertEqual(SessionStatus.RECOVERY_DUE, first.status)
        self.assertIn("HARD_DAILY_LOSS_LIMIT", first.reason_codes)
        self.assertIn("OWNER_SCOPED_EMERGENCY_EXIT_SUBMITTED", first.reason_codes)
        result = self.engine().run(max_iterations=12)
        self.assertEqual(SessionStatus.SAFE_DISABLED, result.status)
        self.assertIn("HARD_DAILY_LOSS_LIMIT", result.reason_codes)
        self.assertIn("VERIFIED_FLAT_SAFE_DISABLED", result.reason_codes)
        self.assertGreaterEqual(self.risk_snapshots.management_calls, 1)
        self.assertEqual({}, self.factory.store.owned_positions(result.run_id))
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=result.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=result.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual(entries[0].intent.quantity, exits[0].intent.quantity)

    def test_restart_routes_durable_candidate_to_exact_owner_cleanup(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        first = self.engine().run(max_iterations=1)
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertEqual(1, len(self.broker.submission_history))
        self.clock.value += timedelta(minutes=31)
        self.trade_updates.fill_mode = "full"
        second = self.engine().run(max_iterations=12)
        self.assertIn(
            second.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        settled = (
            self.engine().run(max_iterations=12)
            if second.status is SessionStatus.RECOVERY_DUE
            else second
        )
        self.assertEqual(SessionStatus.SAFE_DISABLED, settled.status)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual([False, True, True], self.factory.recovery_flags)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_trade_update_deadline_starts_after_slow_entry_submission(self) -> None:
        """The stream window starts after the submit/acknowledgement round trip."""

        original_submit = self.broker.submit_order
        original_poll = self.trade_updates.poll
        submit_finished_at: datetime | None = None
        observed_windows: list[tuple[datetime, datetime]] = []

        def slow_submit(
            intent: OrderIntent,
            *,
            dispatch_proof: str,
        ):
            nonlocal submit_finished_at
            self.clock.value += timedelta(seconds=6)
            submitted = original_submit(intent, dispatch_proof=dispatch_proof)
            submit_finished_at = self.clock()
            return submitted

        def strict_poll(
            *,
            run_id: str,
            owned_client_order_ids: tuple[str, ...],
            deadline_at_utc: datetime,
        ) -> TradeUpdateObservation:
            poll_started_at = self.clock()
            observed_windows.append((poll_started_at, deadline_at_utc))
            if deadline_at_utc <= poll_started_at:
                raise RuntimeError("trade-update deadline was stale before poll")
            return original_poll(
                run_id=run_id,
                owned_client_order_ids=owned_client_order_ids,
                deadline_at_utc=deadline_at_utc,
            )

        self.broker.submit_order = slow_submit  # type: ignore[method-assign]
        self.trade_updates.poll = strict_poll  # type: ignore[method-assign]
        self.trade_updates.fill_mode = "none"

        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.SCANNING, result.status)
        self.assertEqual(1, len(observed_windows))
        poll_started_at, deadline_at_utc = observed_windows[0]
        self.assertIsNotNone(submit_finished_at)
        assert submit_finished_at is not None
        self.assertGreaterEqual(poll_started_at, submit_finished_at)
        self.assertEqual(
            poll_started_at + timedelta(seconds=5),
            deadline_at_utc,
        )
        self.assertEqual(1, len(self.broker.submission_history))

    def test_same_session_entry_active_recovers_before_startup_risk_capture(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        engine = self.engine()
        first = engine.run(max_iterations=1)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertEqual("ENTRY_ACTIVE", record.state)
        self.assertIsNotNone(record.approved_quantity)
        startup_calls = self.risk_snapshots.startup_calls

        # The original five-minute candidate window is expired, and a normal
        # startup capture is forced to fail. Recovery must still be selected
        # first from the durable exact-run outcome.
        assert record.selected_signal_created_at_utc is not None
        self.clock.value = record.selected_signal_created_at_utc + timedelta(minutes=6)
        self.risk_snapshots.fail_startup = True

        resumed = engine.run(max_iterations=1)

        self.assertIn(
            resumed.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        self.assertEqual(record.run_id, resumed.run_id)
        self.assertEqual(startup_calls, self.risk_snapshots.startup_calls)
        self.assertEqual([False, True], self.factory.recovery_flags)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=record.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(self.broker.submission_history))

    def test_same_session_recovery_due_recovers_before_startup_risk_capture(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        engine = self.engine()
        first = engine.run(max_iterations=1)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertIsNotNone(record.approved_quantity)
        record = engine.sessions.update(
            record,
            state="RECOVERY_DUE",
            next_run_at_utc=self.clock(),
            terminal_reason="SIMULATED_POST_SUBMIT_PROCESS_FAILURE",
        )
        startup_calls = self.risk_snapshots.startup_calls
        assert record.selected_signal_created_at_utc is not None
        self.clock.value = record.selected_signal_created_at_utc + timedelta(minutes=6)
        self.risk_snapshots.fail_startup = True

        resumed = engine.run(max_iterations=1)

        self.assertIn(
            resumed.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        self.assertEqual(record.run_id, resumed.run_id)
        self.assertEqual(startup_calls, self.risk_snapshots.startup_calls)
        self.assertEqual([False, True], self.factory.recovery_flags)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=record.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(self.broker.submission_history))

    def test_verified_flat_restart_finalizes_before_market_data_or_order_work(
        self,
    ) -> None:
        engine = self.engine()
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None
        record = engine.sessions.ensure(session, calendar.checksum)
        record = engine.sessions.lock_candidate(
            record,
            symbol="SPY",
            signal_event_id="bar-SPY-30",
            signal_created_at_utc=FIRST_DECISION - timedelta(seconds=2),
            now_utc=self.clock(),
        )
        record = engine.sessions.update(
            record,
            state="RECOVERY_DUE",
            next_run_at_utc=self.clock(),
            terminal_reason="RESTART_AFTER_EXIT_FILL",
        )
        finalizer_calls: list[str] = []
        original_factory = self.factory

        class FlatFinalizingStack:
            def __init__(self, delegate: TestStack) -> None:
                self.delegate = delegate

            def __getattr__(self, name: str):
                return getattr(self.delegate, name)

            def finalize_verified_flat_cleanup(self) -> CanaryResult:
                finalizer_calls.append(record.run_id)
                return CanaryResult(
                    CanaryStatus.SAFE_DISABLED,
                    ("VERIFIED_FLAT_SAFE_DISABLED",),
                    record.run_id,
                    "SPY",
                )

        def flat_factory(**kwargs) -> FlatFinalizingStack:
            return FlatFinalizingStack(original_factory(**kwargs))

        market_data_calls: list[str] = []

        def forbidden_quote(*args, **kwargs):
            del args, kwargs
            market_data_calls.append("quote")
            raise AssertionError("verified-flat finalization requested a quote")

        def forbidden_bars(*args, **kwargs):
            del args, kwargs
            market_data_calls.append("bars")
            raise AssertionError("verified-flat finalization requested bars")

        engine.stack_factory = flat_factory
        self.data.latest_quote = forbidden_quote  # type: ignore[method-assign]
        self.data.closed_bars = forbidden_bars  # type: ignore[method-assign]

        result = engine.run(max_iterations=1)

        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual(record.run_id, result.run_id)
        self.assertEqual([record.run_id], finalizer_calls)
        self.assertEqual([], market_data_calls)
        self.assertEqual(0, self.trade_updates.poll_count)
        persisted = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(record.run_id, persisted.run_id)
        self.assertEqual("COMPLETE", persisted.state)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(0, len(self.factory.store.list_intents(run_id=record.run_id)))

    def test_core_safe_disabled_crash_window_converges_read_only(self) -> None:
        engine, record, _session = self.completed_run_recast_as_recovery()
        exact_status = SimpleNamespace(
            state=AutonomyState.SAFE_DISABLED_STATE,
            last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            revision=17,
        )
        engine.controller = SimpleNamespace(status=lambda: exact_status)
        stack_factory_calls: list[str] = []
        market_data_calls: list[str] = []

        def forbidden_factory(**kwargs):
            stack_factory_calls.append(str(kwargs["run_id"]))
            raise AssertionError("core-safe-disabled convergence built a stack")

        def forbidden_quote(*args, **kwargs):
            del args, kwargs
            market_data_calls.append("quote")
            raise AssertionError("core-safe-disabled convergence requested a quote")

        def forbidden_bars(*args, **kwargs):
            del args, kwargs
            market_data_calls.append("bars")
            raise AssertionError("core-safe-disabled convergence requested bars")

        engine.stack_factory = forbidden_factory
        self.data.latest_quote = forbidden_quote  # type: ignore[method-assign]
        self.data.closed_bars = forbidden_bars  # type: ignore[method-assign]
        submissions_before = tuple(self.broker.submission_history)
        cancellations_before = tuple(self.broker.cancel_history)
        trade_update_polls_before = self.trade_updates.poll_count
        intents_before = tuple(self.factory.store.list_intents(run_id=record.run_id))
        self.assertTrue(intents_before)
        self.assertTrue(
            all(
                item.state in {OrderState.FILLED, OrderState.CANCELED}
                for item in intents_before
            )
        )
        self.assertFalse(self.factory.store.is_frozen)
        self.assertIsNone(self.factory.store.get_lease("order_writer"))

        result = engine.run(max_iterations=1)

        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual(record.run_id, result.run_id)
        self.assertIn(
            "VERIFIED_FLAT_CORE_FINALIZATION_CONVERGED",
            result.reason_codes,
        )
        self.assertEqual(0, result.broker_mutations)
        self.assertEqual([], stack_factory_calls)
        self.assertEqual([], market_data_calls)
        self.assertEqual(trade_update_polls_before, self.trade_updates.poll_count)
        self.assertEqual(submissions_before, tuple(self.broker.submission_history))
        self.assertEqual(cancellations_before, tuple(self.broker.cancel_history))
        self.assertEqual(
            intents_before,
            tuple(self.factory.store.list_intents(run_id=record.run_id)),
        )
        persisted = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(record.run_id, persisted.run_id)
        self.assertEqual("COMPLETE", persisted.state)
        convergence = tuple(
            (
                self.root / "autonomy" / "session_evidence" / "core_cleanup_convergence"
            ).glob("*/*.json")
        )
        self.assertEqual(1, len(convergence))

    def test_filled_flat_lifecycle_cannot_remain_mislabeled_no_trade(
        self,
    ) -> None:
        engine, record, _session = self.completed_run_recast_as_recovery()
        record = engine.sessions.update(
            record,
            state="NO_TRADE",
            next_run_at_utc=self.clock(),
            terminal_reason="LOCKED_CANDIDATE_EXPIRED_NO_TRADE",
        )
        exact_status = SimpleNamespace(
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            last_reason_code=("PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED"),
            revision=54,
        )
        engine.controller = SimpleNamespace(status=lambda: exact_status)
        submissions_before = tuple(self.broker.submission_history)
        cancellations_before = tuple(self.broker.cancel_history)
        intents_before = tuple(self.factory.store.list_intents(run_id=record.run_id))
        self.assertTrue(
            any(
                item.intent.purpose is OrderPurpose.ENTRY
                and item.state is OrderState.FILLED
                for item in intents_before
            )
        )
        self.assertTrue(
            any(
                item.intent.purpose is OrderPurpose.EXIT
                and item.state is OrderState.FILLED
                for item in intents_before
            )
        )

        result = engine.run(max_iterations=1)

        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertIn(
            "VERIFIED_FLAT_TERMINAL_CLASSIFICATION_REPAIRED",
            result.reason_codes,
        )
        self.assertEqual(0, result.broker_mutations)
        self.assertEqual(submissions_before, tuple(self.broker.submission_history))
        self.assertEqual(cancellations_before, tuple(self.broker.cancel_history))
        self.assertEqual(
            intents_before,
            tuple(self.factory.store.list_intents(run_id=record.run_id)),
        )
        persisted = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual("COMPLETE", persisted.state)
        self.assertEqual(
            "OWNER_SCOPED_LIFECYCLE_COMPLETE",
            persisted.terminal_reason,
        )
        corrections = tuple(
            (
                self.root
                / "autonomy"
                / "session_evidence"
                / "terminal_classification_correction"
            ).glob("*/*.json")
        )
        self.assertEqual(1, len(corrections))

    def test_misclassified_terminal_repair_rejects_mismatched_intent_binding(
        self,
    ) -> None:
        engine, record, session = self.completed_run_recast_as_recovery()
        record = engine.sessions.update(
            record,
            state="NO_TRADE",
            next_run_at_utc=self.clock(),
            terminal_reason="LOCKED_CANDIDATE_EXPIRED_NO_TRADE",
        )
        exact_status = SimpleNamespace(
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            last_reason_code=("PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED"),
            revision=54,
        )
        engine.controller = SimpleNamespace(status=lambda: exact_status)
        original_store = self.factory.store
        original_intents = tuple(original_store.list_intents(run_id=record.run_id))
        entry_index = next(
            index
            for index, item in enumerate(original_intents)
            if item.intent.purpose is OrderPurpose.ENTRY
        )

        class StoreView:
            def __init__(self, intents) -> None:
                self.intents = intents

            def __getattr__(self, name: str):
                return getattr(original_store, name)

            def list_intents(self, *, run_id: str):
                if run_id != record.run_id:
                    raise AssertionError("repair read a different run")
                return self.intents

        mismatched_intents = {
            "symbol": (
                *original_intents[:entry_index],
                replace(
                    original_intents[entry_index],
                    intent=replace(
                        original_intents[entry_index].intent,
                        symbol="QQQ",
                    ),
                ),
                *original_intents[entry_index + 1 :],
            ),
            "quantity": (
                *original_intents[:entry_index],
                replace(
                    original_intents[entry_index],
                    intent=replace(
                        original_intents[entry_index].intent,
                        quantity=record.approved_quantity + Decimal("0.000001"),
                    ),
                ),
                *original_intents[entry_index + 1 :],
            ),
        }
        submissions_before = tuple(self.broker.submission_history)
        cancellations_before = tuple(self.broker.cancel_history)

        for mismatch, intents in mismatched_intents.items():
            with self.subTest(mismatch=mismatch):
                engine.risk_snapshot_source = SimpleNamespace(
                    _risk_source=SimpleNamespace(
                        store=StoreView(intents),
                        read_client=self.broker,
                    )
                )
                result = engine._repair_misclassified_completed_lifecycle(
                    record=record,
                    session=session,
                )
                self.assertIsNone(result)

        persisted = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual("NO_TRADE", persisted.state)
        self.assertEqual(submissions_before, tuple(self.broker.submission_history))
        self.assertEqual(cancellations_before, tuple(self.broker.cancel_history))

    def test_core_cleanup_convergence_rejects_changed_or_incomplete_proof(
        self,
    ) -> None:
        engine, record, session = self.completed_run_recast_as_recovery()
        exact_status = SimpleNamespace(
            state=AutonomyState.SAFE_DISABLED_STATE,
            last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            revision=17,
        )
        terminal_intents = tuple(self.factory.store.list_intents(run_id=record.run_id))
        self.assertTrue(terminal_intents)

        class StoreView:
            def __init__(
                self,
                *,
                intents=terminal_intents,
                owned=None,
                frozen=False,
            ) -> None:
                self.intents = intents
                self.owned = {} if owned is None else owned
                self.frozen = frozen

            def __getattr__(self, name: str):
                return getattr(self_store, name)

            def list_intents(self, *, run_id: str):
                self.assert_run(run_id)
                return self.intents

            def owned_positions(self, run_id: str):
                self.assert_run(run_id)
                return self.owned

            @property
            def is_frozen(self) -> bool:
                return self.frozen

            @staticmethod
            def assert_run(run_id: str) -> None:
                if run_id != record.run_id:
                    raise AssertionError("convergence read a different run")

        self_store = self.factory.store
        submissions_before = tuple(self.broker.submission_history)
        cancellations_before = tuple(self.broker.cancel_history)
        cases = {
            "wrong_controller_reason": (
                SimpleNamespace(
                    state=AutonomyState.SAFE_DISABLED_STATE,
                    last_reason_code="SOME_OTHER_SAFE_DISABLE",
                    revision=17,
                ),
                StoreView(),
            ),
            "empty_exact_run": (exact_status, StoreView(intents=())),
            "nonterminal_intent": (
                exact_status,
                StoreView(
                    intents=(
                        SimpleNamespace(state=OrderState.ACCEPTED),
                        *terminal_intents[1:],
                    )
                ),
            ),
            "local_owned_position": (
                exact_status,
                StoreView(owned={"SPY": Decimal("0.810798")}),
            ),
            "new_freeze": (exact_status, StoreView(frozen=True)),
        }
        for name, (status, store) in cases.items():
            with self.subTest(case=name):
                engine.controller = SimpleNamespace(status=lambda value=status: value)
                engine.risk_snapshot_source = SimpleNamespace(
                    store=store,
                    read_client=self.broker,
                )

                result = engine._converge_completed_core_cleanup(
                    record=record,
                    recovery_session=session,
                    now=self.clock(),
                )

                self.assertIsNone(result)
                persisted = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(persisted)
                assert persisted is not None
                self.assertEqual("RECOVERY_DUE", persisted.state)
                self.assertEqual(
                    submissions_before,
                    tuple(self.broker.submission_history),
                )
                self.assertEqual(
                    cancellations_before,
                    tuple(self.broker.cancel_history),
                )

    def test_terminal_no_trade_preserves_active_and_recovery_owner_lifecycle(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        engine = self.engine()
        first = engine.run(max_iterations=1)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertEqual("ENTRY_ACTIVE", record.state)
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None

        retained_active = engine._terminal_no_trade(
            record,
            session,
            (),
            "SIMULATED_NO_TRADE_AFTER_DURABLE_ENTRY",
        )
        self.assertEqual(SessionStatus.RECOVERY_DUE, retained_active.status)
        self.assertIn(
            "DURABLE_OWNER_RECOVERY_RETAINED",
            retained_active.reason_codes,
        )
        recovery_record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(recovery_record)
        assert recovery_record is not None
        self.assertEqual("RECOVERY_DUE", recovery_record.state)

        retained_recovery = engine._terminal_no_trade(
            recovery_record,
            session,
            (),
            "SIMULATED_REPEATED_NO_TRADE",
        )
        self.assertEqual(SessionStatus.RECOVERY_DUE, retained_recovery.status)
        self.assertIn(
            "DURABLE_OWNER_RECOVERY_RETAINED",
            retained_recovery.reason_codes,
        )
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=record.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(self.broker.submission_history))

    def test_blocked_receipt_preserves_active_and_recovery_owner_lifecycle(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        engine = self.engine()
        first = engine.run(max_iterations=1)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertEqual("ENTRY_ACTIVE", record.state)
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None

        retained_active = engine._blocked_receipt(
            record,
            session,
            (),
            "SIMULATED_BLOCK_AFTER_DURABLE_ENTRY",
        )
        self.assertEqual(SessionStatus.RECOVERY_DUE, retained_active.status)
        self.assertIn(
            "DURABLE_OWNER_RECOVERY_RETAINED",
            retained_active.reason_codes,
        )
        recovery_record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(recovery_record)
        assert recovery_record is not None
        self.assertEqual("RECOVERY_DUE", recovery_record.state)

        retained_recovery = engine._blocked_receipt(
            recovery_record,
            session,
            (),
            "SIMULATED_REPEATED_BLOCK",
        )
        self.assertEqual(SessionStatus.RECOVERY_DUE, retained_recovery.status)
        self.assertIn(
            "DURABLE_OWNER_RECOVERY_RETAINED",
            retained_recovery.reason_codes,
        )
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=record.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(self.broker.submission_history))

    def test_restart_recovery_never_duplicates_entry_or_mutates_unowned_state(
        self,
    ) -> None:
        self.trade_updates.fill_mode = "none"
        engine = self.engine()
        first = engine.run(max_iterations=1)
        record = engine.sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(SessionStatus.SCANNING, first.status)
        owned_entry_client_id = self.broker.submission_history[0]
        external_order = self.broker.inject_external_order(
            client_order_id="external-restart-order",
            symbol="QQQ",
        )
        self.broker.inject_external_position("DIA", Decimal("2"))
        startup_calls = self.risk_snapshots.startup_calls
        self.risk_snapshots.fail_startup = True

        resumed = engine.run(max_iterations=1)

        self.assertIn(
            resumed.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        self.assertEqual(record.run_id, resumed.run_id)
        self.assertEqual(startup_calls, self.risk_snapshots.startup_calls)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=record.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(owned_entry_client_id, entries[0].intent.client_order_id)
        self.assertEqual([owned_entry_client_id], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)
        preserved_order = self.broker.get_order_by_client_order_id(
            external_order.client_order_id
        )
        self.assertIsNotNone(preserved_order)
        assert preserved_order is not None
        self.assertEqual(OrderState.NEW, preserved_order.state)
        positions = {
            item.symbol: item.quantity for item in self.broker.list_positions()
        }
        self.assertEqual(Decimal("2"), positions["DIA"])

    def test_restart_retains_session_frozen_standard_policy(self) -> None:
        self.trade_updates.fill_mode = "none"
        standard = paper_standard_policy()
        first = self.engine(risk_policy=standard).run(max_iterations=1)
        self.assertEqual(SessionStatus.SCANNING, first.status)
        self.assertEqual("PAPER_STANDARD", first.active_risk_stage)

        self.clock.value += timedelta(seconds=1)
        self.trade_updates.fill_mode = "full"
        resumed = self.engine().run(max_iterations=12)

        self.assertIn(
            resumed.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        settled = (
            self.engine().run(max_iterations=12)
            if resumed.status is SessionStatus.RECOVERY_DUE
            else resumed
        )
        self.assertEqual(SessionStatus.SAFE_DISABLED, settled.status)
        self.assertEqual("PAPER_STANDARD", resumed.active_risk_stage)
        self.assertEqual(standard.policy_sha256, resumed.risk_policy_sha256)
        self.assertEqual("PAPER_STANDARD", settled.active_risk_stage)
        self.assertEqual(standard.policy_sha256, settled.risk_policy_sha256)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=resumed.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=resumed.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual(2, len(self.broker.submission_history))

    def test_rest_catch_up_executes_still_valid_locked_candidate(self) -> None:
        self.clock.value = datetime(2026, 7, 21, 14, 5, 58, tzinfo=UTC)
        result = self.engine().run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, result.status)
        self.assertEqual("SPY", result.selected_symbol)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_completed_session_cannot_submit_a_second_entry(self) -> None:
        first = self.engine().run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, first.status)
        submission_count = len(self.broker.submission_history)
        second = self.engine().run(max_iterations=4)
        self.assertEqual(SessionStatus.COMPLETE, second.status)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(submission_count, len(self.broker.submission_history))

    def test_standard_upper_limit_does_not_create_a_second_session_entry(self) -> None:
        standard = paper_standard_policy()
        self.assertEqual(2, standard.max_concurrent_positions)
        first = self.engine(risk_policy=standard).run(max_iterations=12)
        self.assertEqual(SessionStatus.COMPLETE, first.status)
        submission_count = len(self.broker.submission_history)

        second = self.engine(risk_policy=standard).run(max_iterations=4)

        self.assertEqual(SessionStatus.COMPLETE, second.status)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(submission_count, len(self.broker.submission_history))

    def test_near_expiry_session_arm_uses_cleanup_only_restart_path(self) -> None:
        self.trade_updates.fill_mode = "none"
        first = self.engine().run(max_iterations=1)
        self.assertEqual(SessionStatus.SCANNING, first.status)
        original_expiry = self.factory.token.expires_at_utc
        self.clock.value = original_expiry - timedelta(minutes=4, seconds=59)
        self.trade_updates.fill_mode = "full"
        second = self.engine().run(max_iterations=12)
        self.assertIn(
            second.status,
            {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED},
        )
        settled = (
            self.engine().run(max_iterations=12)
            if second.status is SessionStatus.RECOVERY_DUE
            else second
        )
        self.assertEqual(SessionStatus.SAFE_DISABLED, settled.status)
        self.assertEqual(0, self.factory.renewal_count)
        self.assertEqual(original_expiry, self.factory.token.expires_at_utc)
        entries = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.ENTRY
        )
        exits = tuple(
            item
            for item in self.factory.store.list_intents(run_id=first.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(entries))
        self.assertEqual(1, len(exits))
        self.assertEqual(2, len(self.broker.submission_history))

    def test_no_candidate_finishes_no_trade_and_schedules_next_official_session(
        self,
    ) -> None:
        for symbol in FROZEN_UNIVERSE:
            self.data.breakouts[symbol] = None
        self.clock.value = datetime(2026, 7, 21, 19, 56, tzinfo=UTC)
        result = self.engine().run(max_iterations=2)
        self.assertEqual(SessionStatus.NO_TRADE, result.status)
        self.assertEqual(
            datetime(2026, 7, 22, 13, 30, tzinfo=UTC), result.next_run_at_utc
        )
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)

    def test_terminal_no_trade_redeploy_cannot_rearm_same_session(self) -> None:
        for symbol in FROZEN_UNIVERSE:
            self.data.breakouts[symbol] = None
        self.clock.value = datetime(2026, 7, 21, 19, 56, tzinfo=UTC)
        first = self.engine().run(max_iterations=2)
        self.assertEqual(SessionStatus.NO_TRADE, first.status)

        self.data.breakouts["SPY"] = 30
        second = self.engine().run(max_iterations=2)

        self.assertEqual(SessionStatus.NO_TRADE, second.status)
        self.assertEqual(("SESSION_TERMINAL_RECORD_REUSED",), second.reason_codes)
        self.assertEqual(first.run_id, second.run_id)
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)

    def test_weekend_and_holiday_persist_next_eligible_rth_job(self) -> None:
        self.clock.value = datetime(
            2026, 7, 24, 21, 0, tzinfo=UTC
        )  # Friday after close
        self.data.holiday_dates.add(date(2026, 7, 27))
        result = self.engine().run(max_iterations=1)
        self.assertEqual(SessionStatus.WAITING_FOR_OPEN, result.status)
        self.assertEqual(date(2026, 7, 28).isoformat(), result.session_date)
        self.assertEqual(
            datetime(2026, 7, 28, 13, 30, tzinfo=UTC), result.next_run_at_utc
        )
        self.assertEqual(
            date(2026, 7, 28).isoformat(),
            self.engine().sessions.next_due()["session_date"],
        )

    def test_session_end_persists_prior_owner_recovery_before_next_scan(self) -> None:
        engine = self.engine()
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None
        record = engine.sessions.ensure(session, calendar.checksum)
        record = engine.sessions.lock_candidate(
            record,
            symbol="SPY",
            signal_event_id="bar-SPY-30",
            signal_created_at_utc=datetime(2026, 7, 21, 14, 1, tzinfo=UTC),
            now_utc=self.clock(),
        )
        engine.sessions.update(
            record,
            state="ENTRY_ACTIVE",
            next_run_at_utc=self.clock(),
            terminal_reason="SIMULATED_PROCESS_STOP",
        )
        self.clock.value = datetime(2026, 7, 21, 21, 0, tzinfo=UTC)
        result = engine.run(max_iterations=1)
        self.assertEqual(SessionStatus.RECOVERY_DUE, result.status)
        self.assertEqual(record.run_id, result.run_id)
        self.assertEqual(
            datetime(2026, 7, 22, 13, 30, tzinfo=UTC), result.next_run_at_utc
        )
        self.assertEqual(0, self.factory.count)

    def test_prior_standard_recovery_restores_frozen_policy_before_due_return(
        self,
    ) -> None:
        standard = paper_standard_policy()
        standard_engine = self.engine(risk_policy=standard)
        calendar = self.data.calendar(
            SESSION_DATE,
            SESSION_DATE + timedelta(days=2),
            deadline_at_utc=self.clock() + timedelta(seconds=5),
        )
        session = calendar.session_on(SESSION_DATE)
        assert session is not None
        record = standard_engine.sessions.ensure(session, calendar.checksum, standard)
        record = standard_engine.sessions.lock_candidate(
            record,
            symbol="SPY",
            signal_event_id="bar-SPY-30",
            signal_created_at_utc=datetime(2026, 7, 21, 14, 1, tzinfo=UTC),
            now_utc=self.clock(),
        )
        standard_engine.sessions.update(
            record,
            state="ENTRY_ACTIVE",
            next_run_at_utc=self.clock(),
            terminal_reason="SIMULATED_STANDARD_PROCESS_STOP",
        )

        # Governance has demoted future sessions back to Canary.  The older
        # run remains frozen Standard and is encountered before a new session
        # record can restore its policy through the ordinary path.
        self.clock.value = datetime(2026, 7, 21, 21, 0, tzinfo=UTC)
        result = self.engine().run(max_iterations=1)

        self.assertEqual(SessionStatus.RECOVERY_DUE, result.status)
        self.assertEqual("PAPER_STANDARD", result.active_risk_stage)
        self.assertEqual(standard.policy_sha256, result.risk_policy_sha256)
        profile = result.to_mapping()["production_paper_risk_profile"]
        self.assertEqual("PAPER_STANDARD", profile["current_stage"])
        self.assertEqual(Decimal("0.0025"), profile["risk_per_trade_pct"])
        self.assertEqual(0, self.factory.count)

    def test_early_close_uses_official_boundary_and_never_enters_after_cutoff(
        self,
    ) -> None:
        self.data.early_close = True
        self.clock.value = datetime(2026, 7, 21, 16, 56, tzinfo=UTC)
        for symbol in FROZEN_UNIVERSE:
            self.data.breakouts[symbol] = None
        result = self.engine().run(max_iterations=2)
        self.assertEqual(SessionStatus.NO_TRADE, result.status)
        self.assertEqual([], self.broker.submission_history)

    def test_stale_decision_data_expires_symbol_and_keeps_scanning(self) -> None:
        with self.subTest("stale"):
            self.data.breakouts["QQQ"] = 30
            self.data.stale_quote = True
            self.clock.value = datetime(2026, 7, 21, 14, 5, 59, tzinfo=UTC)
            result = self.engine().run(max_iterations=3)
            self.assertEqual(SessionStatus.SCANNING, result.status)
            record = self.engine().sessions.get(SESSION_DATE)
            self.assertIsNotNone(record)
            assert record is not None
            self.assertEqual(("SPY", "QQQ"), record.exhausted_symbols)
            self.assertEqual(("IWM", "DIA"), record.remaining_symbols)
            self.assertEqual([], self.broker.submission_history)
            self.assertEqual(
                [],
                list(
                    (
                        self.root
                        / "autonomy"
                        / "session_evidence"
                        / "candidate_infrastructure_retry"
                    ).glob("*/*.json")
                ),
            )

    def test_missing_decision_data_expires_symbol_and_keeps_scanning(self) -> None:
        self.data.breakouts["QQQ"] = 30
        self.data.missing_quote = True
        self.clock.value = datetime(2026, 7, 21, 14, 5, 59, tzinfo=UTC)
        result = self.engine().run(max_iterations=3)
        self.assertEqual(SessionStatus.SCANNING, result.status)
        record = self.engine().sessions.get(SESSION_DATE)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(("SPY", "QQQ"), record.exhausted_symbols)
        self.assertEqual(("IWM", "DIA"), record.remaining_symbols)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual(
            [],
            list(
                (
                    self.root
                    / "autonomy"
                    / "session_evidence"
                    / "candidate_infrastructure_retry"
                ).glob("*/*.json")
            ),
        )

    def test_gap_blocks_before_broker_stack(self) -> None:
        self.data.gap = True
        result = self.engine().run(max_iterations=2)
        self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
        self.assertEqual(0, self.factory.count)
        self.assertEqual([], self.broker.submission_history)

    def test_earliest_anchor_wins_stable_universe_tie_and_later_cannot_replace(
        self,
    ) -> None:
        self.data.breakouts["QQQ"] = 30
        self.data.breakouts["SPY"] = 30
        self.trade_updates.fill_mode = "none"
        result = self.engine().run(max_iterations=1)
        self.assertEqual("SPY", result.selected_symbol)
        record = self.engine().sessions.get(SESSION_DATE)
        self.assertEqual("bar-SPY-30", record.selected_signal_event_id)
        self.data.breakouts["SPY"] = None
        self.clock.value += timedelta(seconds=1)
        resumed = self.engine().run(max_iterations=1)
        self.assertEqual("SPY", resumed.selected_symbol)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_unowned_broker_state_blocks_without_cancel_or_exit(self) -> None:
        self.broker.inject_external_order(
            client_order_id="external-session", symbol="QQQ"
        )
        result = self.engine().run(max_iterations=3)
        self.assertIn(
            result.status, {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED}
        )
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual([], self.broker.submission_history)

    def test_stream_failure_after_entry_enters_exact_owner_recovery(self) -> None:
        self.trade_updates.healthy = False
        result = self.engine().run(max_iterations=3)
        self.assertIn(
            result.status, {SessionStatus.RECOVERY_DUE, SessionStatus.SAFE_DISABLED}
        )
        self.assertNotEqual(
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE, self.controller.status().state
        )
        self.assertEqual("DISABLED", self.controller.status().paper_order_authority)


if __name__ == "__main__":
    unittest.main()
