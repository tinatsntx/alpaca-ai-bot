"""Characterization test: legacy sentiment never performs implicit retrieval."""

import unittest

from sentiment import get_x_sentiment


class LegacySentimentSafetyTest(unittest.TestCase):
    def test_returns_shadow_unavailable_without_network(self) -> None:
        self.assertEqual(
            {"SPY": "[sentiment shadow unavailable]"},
            get_x_sentiment(["SPY"]),
        )


if __name__ == "__main__":
    unittest.main()
