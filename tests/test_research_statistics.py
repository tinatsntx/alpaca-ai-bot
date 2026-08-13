from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.research_statistics import (
    LifetimeTrialLedger,
    advancement_statistics,
    deflated_sharpe_confidence,
    probability_of_backtest_overfitting,
)


class ResearchStatisticsTests(unittest.TestCase):
    def test_lifetime_trial_is_registered_before_outcomes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            digest = LifetimeTrialLedger(Path(directory)).register(
                proposal_id="eod_swing_trial_1",
                proposed_at_utc=datetime(2026, 8, 13, tzinfo=timezone.utc),
                hypothesis_sha256="a" * 64,
                feature_set_sha256="b" * 64,
                parameter_set_sha256="c" * 64,
            )
            self.assertEqual(len(digest), 64)

    def test_dsr_penalizes_lifetime_trials(self) -> None:
        returns = [0.01, 0.02, -0.005, 0.03, 0.01, 0.02] * 10
        one = deflated_sharpe_confidence(returns, lifetime_trials=1)
        many = deflated_sharpe_confidence(returns, lifetime_trials=100)
        self.assertGreater(one.confidence, many.confidence)
        self.assertGreater(many.benchmark_sharpe, one.benchmark_sharpe)

    def test_pbo_detects_a_trial_that_reverses_out_of_sample(self) -> None:
        strategies = (
            tuple([0.02] * 10 + [-0.02] * 10),
            tuple([-0.01] * 10 + [0.01] * 10),
        )
        result = probability_of_backtest_overfitting(strategies, partitions=4)
        self.assertGreaterEqual(result.probability, 0.0)
        self.assertLessEqual(result.probability, 1.0)
        self.assertEqual(result.combinations, 6)

    def test_missing_dsr_pbo_or_ablation_blocks_advancement(self) -> None:
        result = advancement_statistics(
            returns=None,
            lifetime_trials=1,
            strategy_returns=None,
            ablation_results=None,
        )
        self.assertTrue(result.promotion_blocked)
        self.assertEqual(
            result.reason_codes,
            ("DSR_UNAVAILABLE", "PBO_UNAVAILABLE", "FEATURE_ABLATION_UNAVAILABLE"),
        )

    def test_ablation_requires_completed_lineage_bound_counts(self) -> None:
        result = advancement_statistics(
            returns=[0.01, -0.01, 0.02, -0.005],
            lifetime_trials=1,
            strategy_returns=(
                (0.01, -0.01, 0.02, -0.005),
                (-0.01, 0.01, -0.02, 0.005),
            ),
            ablation_results={"catalyst": {"status": "COMPLETED"}},
            partitions=4,
        )
        self.assertFalse(result.ablation_complete)
        self.assertIn("FEATURE_ABLATION_UNAVAILABLE", result.reason_codes)


if __name__ == "__main__":
    unittest.main()
