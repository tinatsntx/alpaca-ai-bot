"""Paper-only and ownership invariants, checked against the source itself."""

import re
import unittest
from pathlib import Path

import requests

from trader import alpaca_rest
from trader.alpaca_rest import AlpacaREST
from trader.config import ConfigError, load_settings

ROOT = Path(__file__).resolve().parents[1]
SOURCES = [p for p in ROOT.rglob("*.py") if "tests" not in p.parts]


class PaperOnlyTests(unittest.TestCase):
    def test_only_paper_and_data_hosts_appear_in_source(self):
        hosts = set()
        for path in SOURCES:
            hosts.update(re.findall(r"https?://([a-z0-9.-]*alpaca\.markets)", path.read_text(encoding="utf-8")))
        self.assertEqual(hosts, {"paper-api.alpaca.markets", "data.alpaca.markets"})

    def test_trading_url_is_the_fixed_paper_endpoint(self):
        self.assertEqual(alpaca_rest.PAPER_TRADING_URL, "https://paper-api.alpaca.markets")

    def test_no_live_switch_or_account_wide_operations(self):
        forbidden = [r"paper\s*=\s*False", r"\.close_all_positions\(", r"\.cancel_orders\(",
                     r"def\s+(cancel_all|close_all|liquidate)",
                     r"\"DELETE\",\s*PAPER_TRADING_URL,\s*\"/v2/orders\"\)",
                     r"\"DELETE\",\s*PAPER_TRADING_URL,\s*\"/v2/positions"]
        for path in SOURCES:
            text = path.read_text(encoding="utf-8")
            for pattern in forbidden:
                self.assertIsNone(re.search(pattern, text), f"{pattern} found in {path.name}")

    def test_rest_client_refuses_other_hosts(self):
        client = AlpacaREST("PKTEST", "secret", session=requests.Session())
        with self.assertRaises(ValueError):
            client._request("GET", "https://api.alpaca.markets", "/v2/account")

    def test_cancel_requires_a_specific_order_id(self):
        client = AlpacaREST("PKTEST", "secret", session=requests.Session())
        for bad in ("", "../positions", "a b"):
            with self.assertRaises(ValueError):
                client.cancel_order(bad)

    def test_orders_need_a_client_order_id(self):
        client = AlpacaREST("PKTEST", "secret", session=requests.Session())
        with self.assertRaises(ValueError):
            client.submit_order({"symbol": "SPY", "qty": "1", "side": "buy", "type": "market"})

    def test_repr_never_contains_credentials(self):
        client = AlpacaREST("PKSECRETKEY", "VERYSECRET", session=requests.Session())
        self.assertNotIn("SECRET", repr(client))

    def test_live_keys_are_refused(self):
        with self.assertRaises(ConfigError):
            load_settings(env_file=Path("/nonexistent"), environ={"ALPACA_API_KEY": "AKLIVE123",
                                                                  "ALPACA_SECRET_KEY": "x"})

    def test_settings_repr_hides_secrets(self):
        s = load_settings(env_file=Path("/nonexistent"), environ={"ALPACA_API_KEY": "PKPAPER1",
                                                                  "ALPACA_SECRET_KEY": "TOPSECRET",
                                                                  "OPENAI_API_KEY": "sk-hidden"})
        self.assertNotIn("TOPSECRET", repr(s))
        self.assertNotIn("sk-hidden", repr(s))
        self.assertNotIn("PKPAPER1", repr(s))

    def test_universe_is_capped_at_30(self):
        many = ",".join(f"S{i}" for i in range(31))
        with self.assertRaises(ConfigError):
            load_settings(env_file=Path("/nonexistent"), environ={"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x",
                                                                  "TRADER_UNIVERSE": many})


if __name__ == "__main__":
    unittest.main()
