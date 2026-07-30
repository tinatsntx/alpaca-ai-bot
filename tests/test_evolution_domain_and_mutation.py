from __future__ import annotations

import random
import unittest

from alpaca_bot.evolution.domain import (
    EvolutionContractError,
    StrategyGenome,
    canonical_json,
)
from alpaca_bot.evolution.mutation import mutate_genome


class StrategyGenomeTests(unittest.TestCase):
    def test_genome_is_content_addressed_and_stable(self) -> None:
        first = StrategyGenome()
        second = StrategyGenome()
        self.assertEqual(first.genome_id, second.genome_id)
        self.assertTrue(first.genome_id.startswith("genome-"))

    def test_unknown_or_out_of_bounds_genome_is_rejected(self) -> None:
        with self.assertRaises(EvolutionContractError):
            StrategyGenome(risk_fraction_bps=10_001)
        with self.assertRaises(EvolutionContractError):
            StrategyGenome(risk_fraction_bps=100.5)  # type: ignore[arg-type]
        with self.assertRaises(EvolutionContractError):
            StrategyGenome(schema_version=True)  # type: ignore[arg-type]
        with self.assertRaises(EvolutionContractError):
            StrategyGenome.from_payload({"unknown": 1})

    def test_canonical_json_rejects_non_finite_values(self) -> None:
        with self.assertRaises(EvolutionContractError):
            canonical_json({"score": float("nan")})

    def test_mutation_is_deterministic_bounded_and_changes_parent(self) -> None:
        parent = StrategyGenome()
        first, first_events = mutate_genome(
            parent,
            rng=random.Random(42),
            mutation_count=3,
        )
        second, second_events = mutate_genome(
            parent,
            rng=random.Random(42),
            mutation_count=3,
        )
        self.assertEqual(first, second)
        self.assertEqual(first_events, second_events)
        self.assertNotEqual(parent.genome_id, first.genome_id)
        self.assertEqual(3, len(first_events))
        StrategyGenome.from_payload(first.to_payload())


if __name__ == "__main__":
    unittest.main()
