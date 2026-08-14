from __future__ import annotations

import ast
import tempfile
import unittest
from pathlib import Path

from alpaca_bot.static_guard import scan_file, scan_tree


class StaticGuardTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def _source(self, name: str, source: str) -> Path:
        path = self.root / name
        path.write_text(source, encoding="utf-8")
        return path

    def test_rejects_live_host_and_account_wide_operations(self) -> None:
        path = self._source(
            "bad.py",
            "HOST = 'https://api.alpaca.markets'\nclient.cancel_orders()\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG006", codes)
        self.assertIn("SG011", codes)

    def test_rejects_mutable_mode_and_removed_pdt_fields(self) -> None:
        path = self._source("bad.py", "PAPER_TRADING = True\nx = account.dtbp\n")
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG009", codes)
        self.assertIn("SG010", codes)

    def test_rejects_every_v8_deprecated_pdt_or_dtbp_field(self) -> None:
        for identifier in (
            "pattern_day_trader",
            "daytrade_count",
            "last_daytrade_count",
            "daytrading_buying_power",
            "last_daytrading_buying_power",
            "pdt_check",
            "dtbp_check",
        ):
            with self.subTest(identifier=identifier):
                path = self._source(f"{identifier}.py", f"value = account.{identifier}\n")
                self.assertIn("SG009", {item.code for item in scan_file(path)})

    def test_rejects_sentiment_authority_import(self) -> None:
        package = self.root / "alpaca_bot"
        package.mkdir()
        path = package / "sentiment.py"
        path.write_text("from alpaca_bot.execution import Executor\n", encoding="utf-8")
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG020", codes)

    def test_clean_source_passes(self) -> None:
        package = self.root / "alpaca_bot"
        package.mkdir()
        (package / "safe.py").write_text("VALUE = 3\n", encoding="utf-8")
        self.assertEqual((), scan_tree(self.root))

    def test_restricted_layer_cannot_import_broker(self) -> None:
        package = self.root / "alpaca_bot"
        package.mkdir()
        path = package / "strategy.py"
        path.write_text("from .broker import PaperBroker\n", encoding="utf-8")
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG020", codes)

    def test_dynamic_shadow_layers_cannot_import_mutation_authority(self) -> None:
        package = self.root / "alpaca_bot"
        package.mkdir()
        for filename in (
            "dynamic_watchlist.py",
            "dynamic_watchlist_runtime.py",
            "dynamic_watchlist_shadow.py",
            "dynamic_market_data_adapter.py",
            "dynamic_provider_scanner.py",
            "dynamic_cohort_capture.py",
        ):
            for forbidden in (
                "execution",
                "percent_equity_risk",
                "autonomy_runtime",
                "subprocess",
            ):
                with self.subTest(filename=filename, forbidden=forbidden):
                    path = package / filename
                    path.write_text(
                        f"from .{forbidden} import Authority\n",
                        encoding="utf-8",
                    )
                    self.assertIn("SG020", {item.code for item in scan_file(path)})

    def test_runtime_github_imports_and_commands_are_forbidden(self) -> None:
        package = self.root / "alpaca_bot"
        package.mkdir()
        sources = (
            "import github\n",
            "import git\n",
            "import subprocess\nsubprocess.run(['git', 'push'])\n",
            "import os\nos.system('gh pr create')\n",
        )
        for index, source in enumerate(sources):
            with self.subTest(index=index):
                path = package / f"runtime_{index}.py"
                path.write_text(source, encoding="utf-8")
                self.assertIn("SG029", {item.code for item in scan_file(path)})

    def test_network_client_is_restricted_to_fixed_origin_adapters(self) -> None:
        path = self._source("learning.py", "import urllib.request\n")
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG021", codes)

    def test_urllib_from_import_alias_cannot_evade_network_guard(self) -> None:
        path = self._source(
            "helper.py",
            "from urllib import request as net\n"
            "net.urlopen('https://example.invalid')\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG021", codes)

    def test_stdlib_and_common_http_clients_are_restricted(self) -> None:
        for module in ("http.client", "aiohttp", "urllib3"):
            with self.subTest(module=module):
                path = self._source(
                    module.replace(".", "_") + ".py",
                    f"import {module}\n",
                )
                codes = {item.code for item in scan_file(path)}
                self.assertIn("SG021", codes)

    def test_nested_production_modules_are_scanned(self) -> None:
        nested = self.root / "alpaca_bot" / "nested"
        nested.mkdir(parents=True)
        (nested / "unsafe.py").write_text("import pickle\n", encoding="utf-8")
        codes = {item.code for item in scan_tree(self.root)}
        self.assertIn("SG002", codes)

    def test_mutation_factory_call_is_restricted_to_composition_root(self) -> None:
        path = self._source(
            "strategy_helper.py",
            "from alpaca_bot.broker import create_armed_paper_broker\n"
            "create_armed_paper_broker()\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG022", codes)

    def test_private_mutation_transport_reference_is_rejected(self) -> None:
        path = self._source("helper.py", "transport = _AlpacaPaperMutationBroker\n")
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG023", codes)

    def test_private_mutation_transport_import_alias_is_rejected(self) -> None:
        path = self._source(
            "helper.py",
            "from alpaca_bot.broker import _AlpacaPaperMutationBroker as Transport\n"
            "Transport()\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG023", codes)

    def test_public_execution_adapter_cannot_be_constructed_outside_broker(self) -> None:
        path = self._source(
            "helper.py",
            "from alpaca_bot.broker import AlpacaPaperExecutionAdapter\n"
            "AlpacaPaperExecutionAdapter()\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG023", codes)

    def test_order_capable_sdk_client_is_restricted_to_broker(self) -> None:
        path = self._source(
            "helper.py",
            "from alpaca.trading.client import TradingClient\n"
            "TradingClient('key', 'secret', paper=True, url_override=None)\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG027", codes)

    def test_broker_sdk_client_requires_literal_paper_and_disabled_override(self) -> None:
        unsafe = self._source(
            "broker.py",
            "from alpaca.trading.client import TradingClient\n"
            "TradingClient('key', 'secret', paper=False, url_override=None)\n",
        )
        self.assertIn("SG028", {item.code for item in scan_file(unsafe)})
        safe = self._source(
            "broker.py",
            "from alpaca.trading.client import TradingClient\n"
            "TradingClient('key', 'secret', paper=True, url_override=None)\n",
        )
        self.assertEqual((), scan_file(safe))

    def test_protected_transport_calls_are_rejected(self) -> None:
        path = self._source(
            "helper.py",
            "client._request_json('POST', '/v2/orders')\n"
            "client._read_json('/v2/account')\n"
            "client._mutate_json(spec)\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG024", codes)

    def test_order_mutation_calls_are_executor_only(self) -> None:
        path = self._source(
            "helper.py",
            "broker.submit_order(intent, dispatch_proof=proof)\n"
            "broker.cancel_order(client_order_id, dispatch_proof=proof)\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG025", codes)

    def test_aliased_order_mutation_call_is_executor_only(self) -> None:
        path = self._source(
            "helper.py",
            "dispatch = broker.submit_order\n"
            "renamed = dispatch\n"
            "renamed(intent, dispatch_proof=proof)\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG025", codes)

    def test_aliased_factory_call_remains_composition_root_only(self) -> None:
        path = self._source(
            "helper.py",
            "from alpaca_bot.broker import create_armed_paper_broker as make\n"
            "make()\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG022", codes)

    def test_dispatch_proof_and_state_internals_are_layer_restricted(self) -> None:
        path = self._source(
            "helper.py",
            "machine._begin_submission(intent_id, source='bypass')\n"
            "store._issue_dispatch_proof(intent_id, action='submit', now_utc=now)\n"
            "store._consume_dispatch_proof(proof, intent_id=intent_id, action='submit', now_utc=now)\n"
            "store._transition_to_submitting(intent_id, expected_state=state, source='bypass')\n"
            "store._transition_intent(intent_id, expected_states=states, new_state=state, source='bypass')\n"
            "store.transition_intent(intent_id, expected_states=states, new_state=state, source='bypass')\n",
        )
        codes = {item.code for item in scan_file(path)}
        self.assertIn("SG026", codes)

    def test_final_dispatch_proof_consumers_are_exact_authority_layers(self) -> None:
        for filename in ("broker.py", "execution.py"):
            with self.subTest(filename=filename):
                path = self._source(
                    filename,
                    "store._consume_dispatch_proof("
                    "proof, intent_id=intent_id, action='submit', clock=clock)\n",
                )
                self.assertNotIn("SG026", {item.code for item in scan_file(path)})

    def test_discovered_tests_cannot_construct_real_mutation_transport(self) -> None:
        tests_root = Path(__file__).resolve().parent
        forbidden = {"create_armed_paper_broker", "_AlpacaPaperMutationBroker"}
        offenders: list[str] = []
        for path in tests_root.rglob("test*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                if isinstance(node.func, ast.Name):
                    called = node.func.id
                elif isinstance(node.func, ast.Attribute):
                    called = node.func.attr
                else:
                    called = ""
                if called in forbidden:
                    offenders.append(f"{path.name}:{node.lineno}:{called}")
        self.assertEqual([], offenders)


if __name__ == "__main__":
    unittest.main()
