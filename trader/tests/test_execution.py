import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

from trader.alpaca_rest import AlpacaError
from trader.broker import FakeBroker
from trader.config import RiskConfig
from trader.execution import OrderManager, entry_client_id, is_bot_client_id
from trader.ledger import Ledger, Position
from trader.strategies import LONG, SHORT, Signal
from trader.tests.helpers import DAY, SESSION
from trader.timeutil import FakeClock, epoch


def signal(side=LONG, symbol="AAA", target: float | None = 102.0, stop=99.0, entry=100.0, style="intraday",
           strategy="orb"):
    t = epoch(SESSION.open) + 60 * 20
    if side == SHORT:
        target, stop = (98.0 if target else None), 101.0
    return Signal(strategy, symbol, side, style, t, t + 60, entry, stop, target, 1.0, "test")


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.clock = FakeClock(SESSION.open + timedelta(minutes=21))
        self.broker = FakeBroker(self.clock)
        self.broker.set_price("AAA", 100.0)
        self.ledger = Ledger(Path(self.tmp.name) / "t.sqlite3")
        self.om = OrderManager(self.broker, self.ledger, RiskConfig(), self.clock)
        self.om.last_prices["AAA"] = 100.0

    def tearDown(self):
        self.ledger.close()

    def get(self, position_id: int) -> Position:
        pos = self.ledger.get(position_id)
        assert pos is not None
        return pos

    def submit(self, sig: Signal | None = None, qty: int = 10) -> Position:
        pos = self.om.submit_entry(sig or signal(), qty, 100.0, DAY, 1.0)
        assert pos is not None
        return pos

    def enter(self, sig: Signal | None = None, qty: int = 10) -> Position:
        pos = self.submit(sig, qty)
        self.om.sync()
        return self.get(pos.id)

    def test_client_ids_are_deterministic_and_recognizable(self):
        cid = entry_client_id(signal(), DAY)
        self.assertEqual(cid, entry_client_id(signal(), DAY))
        self.assertTrue(cid.startswith("t5-260923-orb-AAA-"))
        self.assertTrue(is_bot_client_id(cid))
        self.assertFalse(is_bot_client_id("manual-order"))

    def test_entry_fill_places_oco_protection_and_target_closes(self):
        pos = self.enter()
        self.assertEqual((pos.status, pos.qty), ("open", 10))
        oco = self.broker.submitted[-1]
        self.assertEqual(oco["order_class"], "oco")
        self.assertEqual(oco["side"], "sell")
        self.assertEqual(oco["take_profit"]["limit_price"], "102.00")
        self.assertEqual(oco["stop_loss"]["stop_price"], "99.00")
        self.broker.on_bar("AAA", 101.0, 102.5, 100.9, 102.2)
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual((pos.status, pos.exit_reason), ("closed", "target"))
        self.assertAlmostEqual(pos.pnl or 0.0, 20.0)
        self.assertEqual(self.broker.positions(), [])

    def test_stop_closes_with_a_loss(self):
        pos = self.enter()
        self.broker.on_bar("AAA", 99.5, 99.6, 98.8, 99.0)
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual(pos.exit_reason, "stop")
        self.assertLess(pos.pnl or 0.0, 0)

    def test_short_entry_and_protection_side(self):
        self.enter(signal(SHORT))
        oco = self.broker.submitted[-1]
        self.assertEqual(oco["side"], "buy")
        self.assertLess(float(oco["take_profit"]["limit_price"]), float(oco["stop_loss"]["stop_price"]))

    def test_no_target_means_plain_stop(self):
        self.enter(signal(target=None, style="swing", strategy="swing_rsi2"))
        prot = self.broker.submitted[-1]
        self.assertEqual((prot["type"], prot["time_in_force"]), ("stop", "gtc"))

    def test_resubmitting_the_same_signal_is_idempotent(self):
        first = self.submit()
        second = self.submit()
        self.assertEqual(first.id, second.id)
        self.assertEqual(sum(1 for o in self.broker.submitted if o["client_order_id"].endswith("-e")), 1)

    def test_unfilled_entry_is_canceled_after_timeout(self):
        self.broker.auto_fill = False
        pos = self.submit()
        self.om.sync()
        self.assertEqual(self.get(pos.id).status, "pending")
        self.clock.sleep(61)
        self.om.sync()
        self.om.sync()
        self.assertEqual(self.get(pos.id).status, "canceled")

    def test_partial_fill_then_cancel_keeps_the_filled_shares(self):
        self.broker.auto_fill = False
        pos = self.submit()
        self.broker.fill(pos.entry_cid, 100.0, qty=4)
        self.clock.sleep(61)
        self.om.sync()  # timeout -> cancel remainder
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual((pos.status, pos.qty), ("open", 4))
        self.assertEqual(self.broker.submitted[-1]["qty"], "4")

    def test_uncertain_submit_is_reconciled_by_client_id(self):
        self.broker.fail_next_submit = AlpacaError("timeout", transient=True, uncertain=True)
        pos = self.submit()
        self.assertEqual(pos.status, "pending")
        self.clock.sleep(200)
        self.om.sync()
        self.assertEqual(self.get(pos.id).status, "canceled")  # never reached the broker

    def test_rejected_entry_is_recorded_not_retried(self):
        self.broker.reject_symbols.add("AAA")
        self.assertIsNone(self.om.submit_entry(signal(), 10, 100.0, DAY, 1.0))
        self.assertEqual(self.ledger.active_positions(), [])

    def test_rejected_protection_is_retried_then_exits(self):
        pos = self.submit()
        original = self.broker.submit
        calls = {"n": 0}

        def flaky(payload):
            if payload["client_order_id"].split("-")[-1].startswith("p"):
                calls["n"] += 1
                raise AlpacaError("rejected", status=422)
            return original(payload)

        self.broker.submit = flaky
        for _ in range(8):
            self.clock.sleep(15)
            self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual(calls["n"], 5)
        self.assertEqual((pos.status, pos.exit_reason), ("closed", "protection_failed"))

    def test_exit_cancels_protection_then_sells_only_own_quantity(self):
        self.broker.book["AAA"] = {"qty": 7.0, "avg": 95.0}  # shares the bot does not own
        pos = self.enter()
        self.om.begin_exit(pos, "eod")
        pos = self.get(pos.id)
        self.assertEqual((pos.status, pos.exit_reason), ("closed", "eod"))
        exit_order = self.broker.submitted[-1]
        self.assertEqual((exit_order["type"], exit_order["qty"]), ("market", "10"))
        self.assertEqual(self.broker.book["AAA"]["qty"], 7.0)
        working = [o for o in self.broker.orders_by_id.values() if o["status"] in ("new", "held")]
        self.assertEqual(working, [])

    def test_partial_target_fill_reprotects_the_remaining_shares(self):
        """2026-09-24 UBER: the target filled 33 of 65, Alpaca canceled the stop,
        and the rest sat unprotected. Now the rest gets a fresh stop and target."""
        pos = self.enter(qty=10)
        assert pos.protect_cid is not None
        self.broker.fill(pos.protect_cid, 102.0, qty=4)  # target partly fills; stop leg auto-canceled
        self.om.sync()  # cancels the remainder and books 4 shares
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual((pos.status, pos.qty, pos.partial_qty), ("open", 6, 4))
        self.assertAlmostEqual(pos.partial_pnl, 8.0)
        reprotect = self.broker.submitted[-1]
        self.assertEqual((reprotect["order_class"], reprotect["qty"]), ("oco", "6"))
        self.assertTrue(reprotect["client_order_id"].endswith("-p2"))
        self.broker.on_bar("AAA", 99.5, 99.6, 98.8, 99.0)  # the rest stops out
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual((pos.status, pos.qty), ("closed", 10))
        self.assertAlmostEqual(pos.pnl or 0.0, 8.0 - 6.0)
        self.assertEqual(self.broker.positions(), [])

    def test_exit_after_partial_fill_sells_only_the_remaining_shares(self):
        pos = self.enter(qty=10)
        assert pos.protect_cid is not None
        self.broker.fill(pos.protect_cid, 102.0, qty=4)
        self.om.begin_exit(self.get(pos.id), "eod")
        self.om.sync()
        pos = self.get(pos.id)
        self.assertEqual(pos.status, "closed")
        market = [o for o in self.broker.submitted if o.get("type") == "market"]
        self.assertEqual(market[-1]["qty"], "6")
        self.assertEqual(self.broker.positions(), [])

    def test_stuck_exit_is_retried_at_the_next_session(self):
        pos = self.enter(qty=10)
        original = self.broker.submit

        def refuse_market(payload):
            if payload.get("type") == "market":
                raise AlpacaError("temporarily refused", status=403)
            return original(payload)

        self.broker.submit = refuse_market
        self.om.begin_exit(self.get(pos.id), "eod")
        for _ in range(12):
            self.om.sync()
        self.assertEqual(self.get(pos.id).status, "closing")
        self.broker.submit = original
        self.om.sync()
        self.assertEqual(self.get(pos.id).status, "closing")  # still capped within the day
        self.assertEqual(self.om.retry_stuck_exits(), 1)
        self.om.sync()
        self.assertEqual(self.get(pos.id).status, "closed")

    def test_position_closed_outside_the_bot_is_detected(self):
        pos = self.enter()
        self.broker.book["AAA"]["qty"] = 0.0
        self.om.sync()
        self.assertEqual(self.get(pos.id).exit_reason, "broker_flat")

    def test_restart_picks_up_state_from_the_ledger(self):
        pos = self.enter()
        fresh_ledger = Ledger(Path(self.tmp.name) / "t.sqlite3")
        self.addCleanup(fresh_ledger.close)
        fresh = OrderManager(self.broker, fresh_ledger, RiskConfig(), self.clock)
        self.broker.on_bar("AAA", 101.0, 102.5, 100.9, 102.2)
        fresh.sync()
        after = fresh_ledger.get(pos.id)
        assert after is not None
        self.assertEqual(after.status, "closed")


if __name__ == "__main__":
    unittest.main()
