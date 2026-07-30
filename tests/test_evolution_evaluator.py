from __future__ import annotations

from datetime import UTC, datetime, timedelta
import unittest

from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.costs import AnnualTaxEstimateScenario, TradingCostSchedule
from alpaca_bot.evolution.domain import Bar, Episode, StrategyGenome
from alpaca_bot.evolution.evaluator import (
    EvaluationConfig,
    _evaluate_episode,
    evaluate_candidate,
    selection_score,
)


def catastrophic_episode(episode_id: str, split: str) -> Episode:
    start = datetime(2026, 2, 1, 14, 30, tzinfo=UTC)
    rows = (
        (100.0, 100.2, 99.8, 100.0),
        (100.0, 100.3, 99.9, 100.1),
        (100.1, 102.2, 100.0, 102.0),
        (102.0, 102.1, 70.0, 72.0),
        (72.0, 73.0, 69.0, 70.0),
        (70.0, 71.0, 68.0, 69.0),
    )
    bars = tuple(
        Bar(
            observed_at_utc=start + timedelta(minutes=index),
            open=open_price,
            high=high,
            low=low,
            close=close,
            volume=10_000,
        )
        for index, (open_price, high, low, close) in enumerate(rows)
    )
    return Episode(episode_id=episode_id, split=split, bars=bars)  # type: ignore[arg-type]


class EvaluatorTests(unittest.TestCase):
    def test_inherited_peak_drawdown_is_preserved_across_episodes(self) -> None:
        quiet_episode = build_demo_episodes()[0]
        outcome = _evaluate_episode(
            StrategyGenome(opening_range_bars=60),
            quiet_episode,
            starting_equity=50_000.0,
            starting_peak=100_000.0,
            config=EvaluationConfig(blowup_drawdown_pct=40.0),
        )
        self.assertEqual(50.0, outcome.max_drawdown_pct)
        self.assertTrue(outcome.blown_up)

    def test_stop_gap_uses_worse_open_instead_of_optimistic_stop_price(self) -> None:
        start = datetime(2026, 2, 2, 14, 30, tzinfo=UTC)
        rows = (
            (100.0, 100.2, 99.8, 100.0),
            (100.0, 100.3, 99.9, 100.1),
            (100.1, 102.2, 100.0, 102.0),
            (90.0, 91.0, 89.0, 90.0),
        )
        episode = Episode(
            episode_id="train-gap-stop",
            split="train",
            bars=tuple(
                Bar(
                    observed_at_utc=start + timedelta(minutes=index),
                    open=open_price,
                    high=high,
                    low=low,
                    close=close,
                    volume=10_000,
                )
                for index, (open_price, high, low, close) in enumerate(rows)
            ),
        )
        outcome = _evaluate_episode(
            StrategyGenome(opening_range_bars=2),
            episode,
            starting_equity=100_000.0,
            starting_peak=100_000.0,
            config=EvaluationConfig(),
        )
        self.assertEqual(1, len(outcome.trades))
        self.assertLess(outcome.trades[0].exit_price, 90.0)

    def test_demo_candidate_produces_all_three_splits(self) -> None:
        evaluation = evaluate_candidate(
            StrategyGenome(),
            build_demo_episodes(),
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        self.assertEqual("train", evaluation.train.split)
        self.assertEqual("validation", evaluation.validation.split)
        self.assertEqual("holdout", evaluation.holdout.split)
        self.assertTrue(evaluation.selection_score_excludes_holdout)
        self.assertEqual(64, len(evaluation.episode_set_sha256))

    def test_holdout_cannot_change_selection_score_or_selection_status(self) -> None:
        episodes = build_demo_episodes()
        normal = evaluate_candidate(
            StrategyGenome(),
            episodes,
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        risky = StrategyGenome(
            opening_range_bars=2,
            stop_loss_bps=2_500,
            take_profit_bps=10_000,
            risk_fraction_bps=10_000,
            leverage_bps=40_000,
        )
        safe_train_validation = tuple(
            episode for episode in episodes if episode.split != "holdout"
        )
        with_holdout_ruin = (
            *safe_train_validation,
            catastrophic_episode("holdout-catastrophe", "holdout"),
        )
        first = evaluate_candidate(
            risky,
            with_holdout_ruin,
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        replacement_holdout = tuple(
            episode for episode in episodes if episode.split == "holdout"
        )
        second = evaluate_candidate(
            risky,
            (*safe_train_validation, *replacement_holdout),
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        self.assertEqual(first.selection_score, second.selection_score)
        self.assertEqual(first.status, second.status)
        self.assertTrue(first.holdout.blown_up)
        self.assertFalse(normal.train.blown_up)

    def test_train_ruin_is_a_terminal_selection_outcome(self) -> None:
        genome = StrategyGenome(
            opening_range_bars=2,
            stop_loss_bps=2_500,
            take_profit_bps=10_000,
            risk_fraction_bps=10_000,
            leverage_bps=40_000,
        )
        episodes = (
            catastrophic_episode("train-catastrophe", "train"),
            catastrophic_episode("validation-catastrophe", "validation"),
            catastrophic_episode("holdout-catastrophe", "holdout"),
        )
        evaluation = evaluate_candidate(
            genome,
            episodes,
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        self.assertEqual("BLOWN_UP", evaluation.status)
        self.assertTrue(evaluation.train.blown_up)
        self.assertEqual(
            -1_000_000.0,
            selection_score(
                evaluation.train,
                evaluation.validation,
                minimum_validation_trades=1,
            ),
        )

    def test_trade_and_split_preserve_gross_cost_net_identity(self) -> None:
        evaluation = evaluate_candidate(
            StrategyGenome(),
            build_demo_episodes(),
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(
                cost_schedule=TradingCostSchedule(
                    version="TEST_COST_IDENTITY_V1",
                    operating_cost_allocation_cents_per_round_trip=11,
                )
            ),
        )
        for split in (evaluation.train, evaluation.validation, evaluation.holdout):
            self.assertEqual(
                split.gross_pnl_cents - split.total_trading_cost_cents,
                split.net_pnl_cents,
            )
            self.assertEqual(split.net_pnl_cents, sum(trade.net_pnl_cents for trade in split.trades))
            for trade in split.trades:
                self.assertEqual(
                    trade.gross_pnl_cents - trade.costs.total_trading_cost_cents,
                    trade.net_pnl_cents,
                )

    def test_annual_tax_estimate_cannot_affect_survivor_selection(self) -> None:
        episodes = build_demo_episodes()
        without_tax = evaluate_candidate(
            StrategyGenome(),
            episodes,
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(),
        )
        with_tax = evaluate_candidate(
            StrategyGenome(),
            episodes,
            parent_genome_id=None,
            mutations=(),
            config=EvaluationConfig(
                annual_tax_scenario=AnnualTaxEstimateScenario(
                    version="TEST_TAX_SELECTION_V1",
                    annual_pre_tax_net_pnl_cents=500_000,
                    short_term_income_tax_bps=3_700,
                    state_income_tax_bps=600,
                    niit_bps=380,
                )
            ),
        )
        self.assertEqual(without_tax.selection_score, with_tax.selection_score)
        self.assertEqual(without_tax.status, with_tax.status)
        self.assertEqual(
            "ESTIMATE_ONLY_NOT_TAX_ADVICE",
            with_tax.annual_after_tax_estimate.label,
        )


if __name__ == "__main__":
    unittest.main()
