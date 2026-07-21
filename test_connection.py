"""Characterization test: importing legacy connectivity code is network-free."""

import unittest

import alpaca_client


class LegacyConnectivitySafetyTest(unittest.TestCase):
    def test_legacy_account_helper_is_disabled(self) -> None:
        with self.assertRaises(alpaca_client.LegacyBrokerInterfaceDisabled):
            alpaca_client.get_account()


if __name__ == "__main__":
    unittest.main()
