from __future__ import annotations

import socket
import unittest

from tools.offline_test_runner import (
    OfflineNetworkError,
    _address_is_loopback,
    _host_is_loopback,
    deny_non_loopback_network,
)


class OfflineTestRunnerTests(unittest.TestCase):
    def test_loopback_classification_is_strict(self) -> None:
        for host in ("localhost", "127.0.0.1", "127.99.0.4", "::1"):
            with self.subTest(host=host):
                self.assertTrue(_host_is_loopback(host))
        for host in (
            "example.com",
            "10.0.0.1",
            "0.0.0.0",
            "paper-api.alpaca.markets",
        ):
            with self.subTest(host=host):
                self.assertFalse(_host_is_loopback(host))
        self.assertTrue(_address_is_loopback(("127.0.0.1", 1234)))
        self.assertFalse(_address_is_loopback(("192.0.2.1", 443)))

    def test_external_connection_is_blocked_before_socket_use(self) -> None:
        with deny_non_loopback_network(), self.assertRaises(OfflineNetworkError):
            socket.create_connection(("paper-api.alpaca.markets", 443), timeout=0.01)


if __name__ == "__main__":
    unittest.main()
