from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from types import SimpleNamespace

from alpaca_bot.broker import FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST, RiskProfile, RuntimeConfig
from alpaca_bot.domain import (
    AccountSnapshot,
    OrderPurpose,
    OrderSide,
    PositionSnapshot,
    RiskDecision,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    build_order_intent,
)
from alpaca_bot.production_risk import (
    ProductionPaperRiskSnapshotSource,
    _ReconciledTruth,
)
from alpaca_bot.storage import CoreStore, SQLiteLease
from alpaca_bot.swing_execution import run_swing_paper_session, swing_run_id
from alpaca_bot.swing_ownership import (
    non_swing_position_quantities,
    swing_marked_exposure_by_symbol,
)
from alpaca_bot.swing_strategy import DailyBar


UTC = timezone.utc
NOW = datetime(2026, 7, 30, 15, 0, tzinfo=UTC)


class SwingExecutionContractTests(unittest.TestCase):
    def test_stand_aside_session_creates_no_broker_or_order(self) -> None:
        with TemporaryDirectory() as directory:
            with CoreStore(Path(directory) / "core.sqlite3") as store:
                store.enroll_account(
                    "paper-account",
                    dedicated=True,
                    enrollment_process_nonce="swing_test_enrollment",
                    enrolled_at_utc=NOW - timedelta(days=2),
                )
                broker = FakeBroker(account_id="paper-account", clock=lambda: NOW)
                bars_by_symbol = {}
                first = date(2025, 10, 1)
                for symbol in ("SPY", "QQQ", "IWM", "DIA"):
                    bars_by_symbol[symbol] = tuple(
                        DailyBar(
                            symbol=symbol,
                            session_date=first + timedelta(days=index),
                            open=Decimal(100 + index),
                            high=Decimal(101 + index),
                            low=Decimal(99 + index),
                            close=Decimal(100 + index),
                            volume=Decimal("1000"),
                        )
                        for index in range(201)
                    )

                class Reader:
                    def fetch_completed_daily_bars(
                        self, symbol: str, *, observed_at_utc: datetime
                    ):
                        del observed_at_utc
                        return SimpleNamespace(bars=bars_by_symbol[symbol])

                class Quotes:
                    def latest_quote(self, symbol: str, *, feed: str):
                        raise AssertionError((symbol, feed))

                factory_calls = 0

                def broker_factory(*_args):
                    nonlocal factory_calls
                    factory_calls += 1
                    return broker

                payload = run_swing_paper_session(
                    store=store,
                    lease=SQLiteLease(store, owner_id="swing-test-writer"),
                    read_client=broker,
                    daily_reader=Reader(),
                    quote_reader=Quotes(),
                    broker_factory=broker_factory,
                    observed_at_utc=NOW,
                    official_regular_session_open=True,
                    clock=lambda: NOW,
                )
                self.assertEqual("SWING_SESSION_COMPLETE", payload["status"])
                self.assertEqual(0, payload["orders_submitted"])
                self.assertEqual(0, factory_calls)
                self.assertEqual(4, len(payload["decisions"]))

    def test_entry_uses_existing_executor_with_day_market_order(self) -> None:
        with TemporaryDirectory() as directory:
            with CoreStore(Path(directory) / "core.sqlite3") as store:
                store.enroll_account(
                    "paper-account",
                    dedicated=True,
                    enrollment_process_nonce="swing_entry_enrollment",
                    enrolled_at_utc=NOW - timedelta(days=2),
                )
                broker = FakeBroker(account_id="paper-account", clock=lambda: NOW)
                first = date(2025, 10, 1)

                def bars(symbol: str, *, pullback: bool):
                    closes = [Decimal(100 + index) for index in range(201)]
                    if pullback:
                        closes[-3:] = [
                            Decimal("280"),
                            Decimal("260"),
                            Decimal("250"),
                        ]
                    return tuple(
                        DailyBar(
                            symbol=symbol,
                            session_date=first + timedelta(days=index),
                            open=close,
                            high=close + 1,
                            low=close - 1,
                            close=close,
                            volume=Decimal("1000"),
                        )
                        for index, close in enumerate(closes)
                    )

                bars_by_symbol = {
                    symbol: bars(symbol, pullback=symbol == "SPY")
                    for symbol in ("SPY", "QQQ", "IWM", "DIA")
                }

                class Reader:
                    def fetch_completed_daily_bars(
                        self, symbol: str, *, observed_at_utc: datetime
                    ):
                        del observed_at_utc
                        return SimpleNamespace(bars=bars_by_symbol[symbol])

                quote = SimpleNamespace(
                    symbol="SPY",
                    event_id="quote_swing_entry",
                    event_at=NOW,
                    available_at=NOW,
                    bid=Decimal("249.99"),
                    ask=Decimal("250"),
                )

                class Quotes:
                    def latest_quote(self, symbol: str, *, feed: str):
                        self_outer.assertEqual("SPY", symbol)
                        self_outer.assertEqual("iex", feed)
                        return quote

                self_outer = self
                payload = run_swing_paper_session(
                    store=store,
                    lease=SQLiteLease(store, owner_id="swing-entry-writer"),
                    read_client=broker,
                    daily_reader=Reader(),
                    quote_reader=Quotes(),
                    broker_factory=lambda _guard, _lease, _token: broker,
                    observed_at_utc=NOW,
                    official_regular_session_open=True,
                    clock=lambda: NOW,
                )
                self.assertEqual(1, payload["orders_submitted"])
                self.assertEqual(1, len(broker.submission_history))
                stored = store.list_intents(run_id=swing_run_id("SPY"))
                self.assertEqual(1, len(stored))
                self.assertEqual("market", stored[0].intent.order_type.value)
                self.assertEqual("day", stored[0].intent.time_in_force.value)
                self.assertEqual(OrderSide.BUY, stored[0].intent.side)

    def test_swing_profile_is_the_only_overnight_legacy_profile(self) -> None:
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SWING,
            allowlisted_symbols=("SPY",),
            expected_account_id="paper-account",
            dedicated_account=True,
        )
        self.assertTrue(config.risk_profile.allow_overnight)
        with self.assertRaises(ValueError):
            RiskProfile(
                RiskProfileName.CANARY,
                Decimal("25"),
                Decimal("25"),
                1,
                1,
                1,
                Decimal("5"),
                allow_overnight=True,
            )

    def test_run_ids_use_fixed_swing_prefix(self) -> None:
        self.assertEqual("swing_spy_v1", swing_run_id("SPY"))

    def test_overnight_swing_does_not_block_day_preflight_startup_or_exposure(
        self,
    ) -> None:
        with TemporaryDirectory() as directory:
            with CoreStore(Path(directory) / "core.sqlite3") as store:
                run_id = swing_run_id("SPY")
                candidate = TradeCandidate(
                    stable_id="swing_candidate_contract",
                    strategy_id="SWING_RSI2_SMA200_V1",
                    strategy_version="REGISTERED_SWING_V1",
                    symbol="SPY",
                    side=OrderSide.BUY,
                    observed_at_utc=NOW - timedelta(days=1),
                    available_at_utc=NOW - timedelta(days=1),
                    run_id=run_id,
                    correlation_id="swing_contract",
                    source_event_ids=("swingbar_2026-07-29", "quote_contract"),
                    reason_codes=("trend_filter_passed", "rsi_oversold_entry"),
                    stop_price=Decimal("90"),
                    base_quantity=Decimal("2"),
                    model_id="SWING_V1",
                    purpose=OrderPurpose.ENTRY,
                    source="swing_strategy",
                )
                decision = RiskDecision(
                    decision_id="risk_swing_contract",
                    candidate_id=candidate.stable_id,
                    approved=True,
                    reason_codes=("approved",),
                    profile=RiskProfileName.SWING,
                    policy_hash="risk_swing_contract",
                    decided_at_utc=NOW - timedelta(days=1),
                    approved_quantity=Decimal("2"),
                )
                intent = build_order_intent(
                    candidate,
                    decision,
                    created_at_utc=NOW - timedelta(days=1),
                )
                store.persist_intent(
                    intent,
                    decision,
                    candidate,
                    approval_expires_at_utc=NOW + timedelta(days=1),
                    approval_snapshot={"contract": "swing_overnight"},
                    now_utc=NOW - timedelta(days=1),
                )
                store.record_owned_fill(
                    fill_id="fill_swing_contract",
                    client_order_id=intent.client_order_id,
                    run_id=run_id,
                    symbol="SPY",
                    side=OrderSide.BUY,
                    quantity=Decimal("2"),
                    price=Decimal("100"),
                    occurred_at_utc=NOW - timedelta(hours=20),
                )
                broker_position = PositionSnapshot(
                    symbol="SPY",
                    quantity=Decimal("2"),
                    market_value=Decimal("210"),
                    unrealized_intraday_pnl=Decimal("1"),
                    observed_at_utc=NOW,
                )

                # cli.py paper-preflight and autonomous_session._risk_context
                # consume this exact shared-ledger projection.
                self.assertEqual(
                    {},
                    non_swing_position_quantities(
                        store=store,
                        broker_positions=(broker_position,),
                    ),
                )
                self.assertEqual(
                    {"SPY": Decimal("210")},
                    swing_marked_exposure_by_symbol(
                        store=store,
                        broker_positions=(broker_position,),
                    ),
                )

                source = object.__new__(ProductionPaperRiskSnapshotSource)
                source.store = store
                truth = _ReconciledTruth(
                    account=AccountSnapshot(
                        account_id="paper-account",
                        status="ACTIVE",
                        equity=Decimal("10000"),
                        last_equity=Decimal("10000"),
                        buying_power=Decimal("10000"),
                        cash=Decimal("9790"),
                        trading_blocked=False,
                        account_blocked=False,
                        observed_at_utc=NOW,
                    ),
                    open_orders=(),
                    positions=(broker_position,),
                    intents=store.list_intents(),
                    unresolved_intents=store.list_intents(),
                    completed_at_utc=NOW,
                )
                exposure = source._exposure_truth(
                    truth,
                    symbol="SPY",
                    observed_at_utc=NOW,
                )
                self.assertEqual(Decimal("0"), exposure.owned_gross_exposure)
                self.assertEqual(
                    Decimal("0"), exposure.total_account_gross_exposure
                )
                self.assertEqual(Decimal("0"), exposure.symbol_gross_exposure)
                self.assertEqual(0, exposure.current_positions)

    def test_live_host_cannot_be_selected_for_swing(self) -> None:
        with self.assertRaises(ValueError):
            RuntimeConfig(
                mode=RuntimeMode.PAPER_ARMED,
                profile=RiskProfileName.SWING,
                trading_host="https://api.alpaca.markets",
                allowlisted_symbols=("SPY",),
                expected_account_id="paper-account",
                dedicated_account=True,
            )
        self.assertEqual(
            PAPER_TRADING_HOST,
            RuntimeConfig(
                mode=RuntimeMode.PAPER_ARMED,
                profile=RiskProfileName.SWING,
                allowlisted_symbols=("SPY",),
                expected_account_id="paper-account",
                dedicated_account=True,
            ).trading_host,
        )


if __name__ == "__main__":
    unittest.main()
