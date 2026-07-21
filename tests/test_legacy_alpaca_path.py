from __future__ import annotations

import ast
import hashlib
from importlib.metadata import version as package_version
import json
import unittest
from pathlib import Path
from unittest.mock import patch

from alpaca.common.enums import BaseURL
from alpaca.common.rest import RESTClient
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide, OrderType, TimeInForce
from alpaca.trading.requests import MarketOrderRequest


ROOT = Path(__file__).resolve().parents[1]
LEGACY_SOURCE = ROOT / "legacy_grok_baseline" / "source"


class LegacyAlpacaPathCharacterizationTests(unittest.TestCase):
    def test_characterized_alpaca_sdk_version_is_exactly_pinned(self) -> None:
        self.assertEqual("0.43.5", package_version("alpaca-py"))

    def test_recovered_execution_sources_match_the_sealed_prechange_hashes(self) -> None:
        inventory = json.loads(
            (ROOT / "artifacts" / "baseline" / "source_inventory.json").read_text(
                encoding="utf-8"
            )
        )["files"]
        for name in ("alpaca_client.py", "execution.py"):
            recovered = (LEGACY_SOURCE / f"{name}.txt").read_bytes()
            self.assertEqual(inventory[name], hashlib.sha256(recovered).hexdigest())

    def test_recovered_client_hardwired_the_sdk_to_the_configured_paper_flag(self) -> None:
        source = (LEGACY_SOURCE / "alpaca_client.py.txt").read_text(encoding="utf-8")
        tree = ast.parse(source)
        calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
        constructor = next(
            node
            for node in calls
            if isinstance(node.func, ast.Name) and node.func.id == "TradingClient"
        )
        paper = next(item for item in constructor.keywords if item.arg == "paper")
        self.assertEqual("bool(PAPER_TRADING)", ast.unparse(paper.value))

        config = ast.parse(
            (LEGACY_SOURCE / "config.py.txt").read_text(encoding="utf-8")
        )
        paper_assignment = next(
            node
            for node in config.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "PAPER_TRADING"
                for target in node.targets
            )
        )
        self.assertIsInstance(paper_assignment.value, ast.Constant)
        self.assertIs(paper_assignment.value.value, True)

    def test_recovered_submit_sink_was_market_day_qty_via_submit_order(self) -> None:
        source = (LEGACY_SOURCE / "alpaca_client.py.txt").read_text(encoding="utf-8")
        tree = ast.parse(source)
        function = next(
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "place_market_order"
        )
        request_call = next(
            node
            for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "MarketOrderRequest"
        )
        fields = {item.arg: ast.unparse(item.value) for item in request_call.keywords}
        self.assertEqual(
            {
                "symbol": "symbol.upper()",
                "qty": "qty",
                "side": "OrderSide.BUY if side.lower() == 'buy' else OrderSide.SELL",
                "time_in_force": "TimeInForce.DAY",
            },
            fields,
        )
        submit_call = next(
            node
            for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "submit_order"
        )
        self.assertEqual(["order_data"], [ast.unparse(arg) for arg in submit_call.args])
        self.assertEqual([], submit_call.keywords)

    def test_alpaca_py_0435_market_request_matches_the_recovered_fields(self) -> None:
        request = MarketOrderRequest(
            symbol="spy".upper(),
            qty=0.25,
            side=OrderSide.BUY,
            time_in_force=TimeInForce.DAY,
        )
        self.assertEqual(
            {
                "symbol": "SPY",
                "qty": 0.25,
                "side": OrderSide.BUY,
                "type": OrderType.MARKET,
                "time_in_force": TimeInForce.DAY,
            },
            request.to_request_fields(),
        )

    def test_alpaca_py_paper_true_none_override_selects_only_paper_base(self) -> None:
        captured: dict[str, object] = {}

        def capture_rest_init(_client: object, **kwargs: object) -> None:
            captured.update(kwargs)

        with patch.object(RESTClient, "__init__", new=capture_rest_init):
            TradingClient(
                "characterization-key",
                "characterization-secret",
                paper=True,
                url_override=None,
            )

        self.assertIs(captured["base_url"], BaseURL.TRADING_PAPER)
        self.assertIs(captured["sandbox"], True)
        self.assertIs(captured["raw_data"], False)


if __name__ == "__main__":
    unittest.main()
