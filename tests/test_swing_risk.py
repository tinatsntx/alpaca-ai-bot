from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import hashlib
import json
import re
import unittest

from alpaca_bot.swing_risk import (
    SWING_RISK_POLICY_ID,
    SwingAccountState,
    SwingRiskError,
    SwingRiskPolicy,
    SwingSizeDecision,
    size_swing_entry,
)


def account_state(**overrides: object) -> SwingAccountState:
    values: dict[str, object] = {
        "equity": Decimal("30000"),
        "swing_gross_exposure": Decimal("0"),
        "swing_open_risk": Decimal("0"),
        "swing_position_count": 0,
        "cash_available": Decimal("30000"),
    }
    values.update(overrides)
    return SwingAccountState(**values)  # type: ignore[arg-type]


def size(
    *,
    state: SwingAccountState | None = None,
    entry_price: Decimal = Decimal("100"),
    stop_price: Decimal = Decimal("96"),
    quantity_step: Decimal = Decimal("0.000001"),
) -> SwingSizeDecision:
    return size_swing_entry(
        policy=SwingRiskPolicy(),
        state=state or account_state(),
        entry_price=entry_price,
        stop_price=stop_price,
        quantity_step=quantity_step,
    )


class SwingRiskPolicyTests(unittest.TestCase):
    def test_registered_values_and_flags(self) -> None:
        policy = SwingRiskPolicy()
        self.assertEqual(SWING_RISK_POLICY_ID, policy.policy_id)
        self.assertEqual("SWING_V1_REGISTERED_20260728", policy.policy_id)
        self.assertEqual(Decimal("0.0040"), policy.risk_per_trade_pct)
        self.assertEqual(Decimal("0.05"), policy.max_position_notional_pct)
        self.assertEqual(Decimal("0.15"), policy.max_total_gross_exposure_pct)
        self.assertEqual(Decimal("0.0120"), policy.max_total_open_risk_pct)
        self.assertEqual(3, policy.max_concurrent_positions)
        self.assertTrue(policy.long_only)
        self.assertTrue(policy.overnight_holding_enabled)
        self.assertFalse(policy.shorting_enabled)
        self.assertFalse(policy.extended_hours_enabled)
        self.assertFalse(policy.live_money_enabled)

    def test_registered_values_stay_under_swing_v1_upper_limits(self) -> None:
        policy = SwingRiskPolicy()
        self.assertLessEqual(policy.risk_per_trade_pct, Decimal("0.0050"))
        self.assertLessEqual(policy.max_position_notional_pct, Decimal("0.075"))
        self.assertLessEqual(policy.max_total_gross_exposure_pct, Decimal("0.20"))
        self.assertLessEqual(policy.max_total_open_risk_pct, Decimal("0.0150"))
        self.assertLessEqual(policy.max_concurrent_positions, 4)

    def test_registered_values_are_immutable(self) -> None:
        policy = SwingRiskPolicy()
        deviations = (
            ("risk_per_trade_pct", Decimal("0.0050")),
            ("max_position_notional_pct", Decimal("0.075")),
            ("max_total_gross_exposure_pct", Decimal("0.20")),
            ("max_total_open_risk_pct", Decimal("0.0150")),
            ("max_concurrent_positions", 4),
            ("policy_id", "SWING_V2"),
            ("long_only", False),
            ("shorting_enabled", True),
            ("extended_hours_enabled", True),
            ("overnight_holding_enabled", False),
            ("live_money_enabled", True),
        )
        for name, value in deviations:
            with self.assertRaises(SwingRiskError, msg=name):
                replace(policy, **{name: value})

    def test_policy_sha256_is_stable(self) -> None:
        first = SwingRiskPolicy()
        second = SwingRiskPolicy()
        self.assertEqual(first.policy_sha256, second.policy_sha256)
        self.assertIsNotNone(re.fullmatch(r"[a-f0-9]{64}", first.policy_sha256))
        expected = hashlib.sha256(
            json.dumps(
                first.to_dict(),
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(expected, first.policy_sha256)


class SwingAccountStateTests(unittest.TestCase):
    def test_validation(self) -> None:
        invalid_overrides = (
            {"equity": Decimal("0")},
            {"equity": Decimal("-1")},
            {"swing_gross_exposure": Decimal("-1")},
            {"swing_open_risk": Decimal("-1")},
            {"swing_position_count": -1},
            {"swing_position_count": True},
            {"cash_available": Decimal("-1")},
            {"equity": 30000},  # not a Decimal
        )
        for overrides in invalid_overrides:
            with self.assertRaises(SwingRiskError):
                account_state(**overrides)


class SwingSizeDecisionTests(unittest.TestCase):
    def test_validation(self) -> None:
        with self.assertRaises(SwingRiskError):
            SwingSizeDecision(
                approved=True,
                quantity=Decimal("1"),
                notional=Decimal("100"),
                stop_risk=Decimal("4"),
                reason_codes=(),
                binding_caps=(),
            )
        with self.assertRaises(SwingRiskError):
            SwingSizeDecision(
                approved=False,
                quantity=Decimal("1"),
                notional=Decimal("0"),
                stop_risk=Decimal("0"),
                reason_codes=("POSITION_LIMIT",),
                binding_caps=(),
            )
        with self.assertRaises(SwingRiskError):
            SwingSizeDecision(
                approved=True,
                quantity=Decimal("0"),
                notional=Decimal("0"),
                stop_risk=Decimal("0"),
                reason_codes=("APPROVED_SWING_FIXED_FRACTIONAL",),
                binding_caps=(),
            )


class SizeSwingEntryTests(unittest.TestCase):
    def test_exact_position_notional_bound_case(self) -> None:
        # equity 30000, entry 100, stop 96: risk budget 30000*0.004 = 120 ->
        # 120/4 = 30 shares, but the 5% notional cap allows only 15 shares.
        decision = size()
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("15"), decision.quantity)
        self.assertEqual(Decimal("1500"), decision.notional)
        self.assertEqual(Decimal("60"), decision.stop_risk)
        self.assertEqual(("APPROVED_SWING_FIXED_FRACTIONAL",), decision.reason_codes)
        self.assertEqual(("position_notional",), decision.binding_caps)

    def test_risk_budget_cap_binds(self) -> None:
        decision = size(stop_price=Decimal("90"))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("12"), decision.quantity)
        self.assertEqual(("risk_budget",), decision.binding_caps)
        self.assertEqual(Decimal("120"), decision.stop_risk)

    def test_gross_headroom_subtraction_binds(self) -> None:
        decision = size(state=account_state(swing_gross_exposure=Decimal("4300")))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("2"), decision.quantity)
        self.assertEqual(("gross",), decision.binding_caps)

    def test_open_risk_headroom_subtraction_binds(self) -> None:
        decision = size(state=account_state(swing_open_risk=Decimal("340")))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("5"), decision.quantity)
        self.assertEqual(("open_risk",), decision.binding_caps)
        self.assertEqual(Decimal("20"), decision.stop_risk)

    def test_cash_cap_binds(self) -> None:
        decision = size(state=account_state(cash_available=Decimal("700")))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("7"), decision.quantity)
        self.assertEqual(("cash",), decision.binding_caps)

    def test_binding_cap_ties_are_sorted(self) -> None:
        decision = size(state=account_state(cash_available=Decimal("1500")))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("15"), decision.quantity)
        self.assertEqual(("cash", "position_notional"), decision.binding_caps)

    def test_quantity_is_floored_to_step(self) -> None:
        # 120 / 7 = 17.142857142... floors to the registered micro-step.
        decision = size(entry_price=Decimal("50"), stop_price=Decimal("43"))
        self.assertTrue(decision.approved)
        self.assertEqual(Decimal("17.142857"), decision.quantity)
        self.assertEqual(("risk_budget",), decision.binding_caps)

    def test_position_limit_rejects(self) -> None:
        for count in (3, 4):
            decision = size(state=account_state(swing_position_count=count))
            self.assertFalse(decision.approved)
            self.assertEqual(Decimal("0"), decision.quantity)
            self.assertEqual(("POSITION_LIMIT",), decision.reason_codes)
            self.assertEqual((), decision.binding_caps)

    def test_stop_not_below_entry_rejects(self) -> None:
        for stop in (Decimal("100"), Decimal("104")):
            decision = size(stop_price=stop)
            self.assertFalse(decision.approved)
            self.assertEqual(Decimal("0"), decision.quantity)
            self.assertEqual(("STOP_NOT_BELOW_ENTRY",), decision.reason_codes)

    def test_size_below_minimum_when_cash_exhausted(self) -> None:
        decision = size(state=account_state(cash_available=Decimal("0")))
        self.assertFalse(decision.approved)
        self.assertEqual(Decimal("0"), decision.quantity)
        self.assertEqual(("SIZE_BELOW_MINIMUM",), decision.reason_codes)
        self.assertEqual(("cash",), decision.binding_caps)

    def test_size_below_minimum_after_step_floor(self) -> None:
        decision = size(
            state=account_state(cash_available=Decimal("50")),
            quantity_step=Decimal("1"),
        )
        self.assertFalse(decision.approved)
        self.assertEqual(("SIZE_BELOW_MINIMUM",), decision.reason_codes)
        self.assertEqual(("cash",), decision.binding_caps)

    def test_size_below_minimum_when_gross_exhausted(self) -> None:
        decision = size(state=account_state(swing_gross_exposure=Decimal("4500")))
        self.assertFalse(decision.approved)
        self.assertEqual(("SIZE_BELOW_MINIMUM",), decision.reason_codes)
        self.assertEqual(("gross",), decision.binding_caps)

    def test_size_below_minimum_when_open_risk_exhausted(self) -> None:
        decision = size(state=account_state(swing_open_risk=Decimal("360")))
        self.assertFalse(decision.approved)
        self.assertEqual(("SIZE_BELOW_MINIMUM",), decision.reason_codes)
        self.assertEqual(("open_risk",), decision.binding_caps)

    def test_input_validation(self) -> None:
        with self.assertRaises(SwingRiskError):
            size(entry_price=Decimal("0"))
        with self.assertRaises(SwingRiskError):
            size(stop_price=Decimal("0"))
        with self.assertRaises(SwingRiskError):
            size(quantity_step=Decimal("0"))
        with self.assertRaises(SwingRiskError):
            size(entry_price=100)  # type: ignore[arg-type]
        with self.assertRaises(SwingRiskError):
            size_swing_entry(
                policy=SwingRiskPolicy(),
                state=object(),  # type: ignore[arg-type]
                entry_price=Decimal("100"),
                stop_price=Decimal("96"),
            )


if __name__ == "__main__":
    unittest.main()
