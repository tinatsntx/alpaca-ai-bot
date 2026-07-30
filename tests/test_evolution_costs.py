from __future__ import annotations

import ast
from pathlib import Path
import unittest

from alpaca_bot.evolution.costs import (
    AnnualTaxEstimateScenario,
    TradingCostSchedule,
    estimate_annual_after_tax,
    estimate_round_trip_costs,
)


class CostEstimateTests(unittest.TestCase):
    def test_sell_side_fees_round_to_cents_and_respect_caps(self) -> None:
        schedule = TradingCostSchedule(
            version="TEST_FEES_V1",
            commission_bps_per_side=0,
            spread_slippage_bps_per_side=0,
            sell_regulatory_micros_per_dollar=50,
            taf_micros_per_share=100_000,
            taf_cap_cents_per_order=37,
            cat_micros_per_share=100_000,
            cat_cap_cents_per_order=19,
        )
        costs = estimate_round_trip_costs(
            quantity=10,
            entry_reference_price=10.0,
            exit_reference_price=10.0,
            entry_execution_price=10.0,
            exit_execution_price=10.0,
            schedule=schedule,
        )
        self.assertEqual(37, costs.sell_taf_fee_cents)
        self.assertEqual(19, costs.sell_cat_fee_cents)
        self.assertEqual(1, costs.sell_regulatory_fee_cents)
        self.assertEqual(57, costs.total_trading_cost_cents)

    def test_annual_tax_estimate_is_explicitly_limited(self) -> None:
        estimate = estimate_annual_after_tax(
            AnnualTaxEstimateScenario(
                version="TEST_TAX_V1",
                annual_pre_tax_net_pnl_cents=100_00,
                short_term_income_tax_bps=2_000,
                state_income_tax_bps=500,
                niit_bps=300,
            )
        )
        self.assertEqual("ESTIMATE_ONLY_NOT_TAX_ADVICE", estimate.label)
        self.assertEqual("NOT_MODELED_NO_TAX_LOT_EVIDENCE", estimate.wash_sale_treatment)
        self.assertEqual(2_800, estimate.estimated_tax_cents)
        self.assertEqual(7_200, estimate.annual_after_tax_net_pnl_cents)

    def test_cost_layer_has_no_network_or_broker_imports(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "costs.py"
        )
        forbidden = {
            "alpaca",
            "http",
            "httpx",
            "requests",
            "socket",
            "subprocess",
            "urllib",
            "os",
        }
        observed: set[str] = set()
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                observed.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                observed.add(node.module.split(".", 1)[0])
        self.assertFalse(forbidden & observed, forbidden & observed)


if __name__ == "__main__":
    unittest.main()
