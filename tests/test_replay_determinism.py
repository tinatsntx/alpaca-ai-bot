from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import timedelta

from alpaca_bot.data import DataGapError, FeedIntegrityError
from alpaca_bot.replay import (
    BASE,
    OPTIMISTIC,
    SEVERE,
    STRESSED,
    ReplayClock,
    ReplayEngine,
)
from alpaca_bot.strategy import OpeningRangeMomentumStrategy
from tests.test_replay_strategy import config, context, official_calendar, replay_events


def run_once(scenario=BASE, seed: int = 29, events=None):
    journal = replay_events() if events is None else tuple(events)
    strategy = OpeningRangeMomentumStrategy(config(), official_calendar())
    return ReplayEngine(
        strategy=strategy,
        expected_feed="iex",
        scenario=scenario,
        clock=ReplayClock(journal[0].available_at),
    ).run(journal, context=context(), seed=seed)


class ReplayDeterminismTests(unittest.TestCase):
    def test_same_seed_events_and_scenario_are_byte_stable(self) -> None:
        for seed in range(20):
            first = run_once(seed=seed)
            second = run_once(seed=seed)
            self.assertEqual(first, second)
            self.assertEqual(first.result_hash, second.result_hash)
            self.assertEqual(first.order_sequence_hash, second.order_sequence_hash)

    def test_execution_scenarios_preserve_candidate_and_order_sequence(self) -> None:
        results = [run_once(scenario=scenario, seed=7) for scenario in (
            OPTIMISTIC, BASE, STRESSED, SEVERE
        )]
        candidate_ids = [tuple(item.stable_id for item in result.candidates) for result in results]
        self.assertTrue(all(value == candidate_ids[0] for value in candidate_ids))
        sequence_hashes = [result.order_sequence_hash for result in results]
        self.assertTrue(all(value == sequence_hashes[0] for value in sequence_hashes))
        self.assertEqual(len({result.result_hash for result in results}), 4)
        self.assertTrue(all(result.executions for result in results))
        for result in results:
            self.assertNotEqual(
                result.executions[0].decision_event_id,
                result.executions[0].execution_event_id,
            )

    def test_non_decision_payload_mutation_changes_only_journal_lineage(self) -> None:
        original = replay_events()
        changed_last = replace(
            original[-1], payload={"fixture_marker": "changed"}, payload_checksum=None
        )
        mutated = original[:-1] + (changed_last,)
        first = run_once(events=original)
        second = run_once(events=mutated)
        self.assertNotEqual(first.journal_hash, second.journal_hash)
        self.assertNotEqual(first.result_hash, second.result_hash)
        self.assertEqual(first.candidates, second.candidates)
        self.assertEqual(first.order_sequence_hash, second.order_sequence_hash)

    def test_gap_out_of_order_and_mixed_feed_fail_closed(self) -> None:
        events = replay_events()
        gap = events[:1] + (replace(events[1], sequence=2),) + events[2:]
        with self.assertRaises(DataGapError):
            run_once(events=gap)

        reversed_pair = events[:2] + (events[3], events[2]) + events[4:]
        with self.assertRaises(DataGapError):
            run_once(events=reversed_pair)

        mixed = (replace(events[0], feed="sip"),) + events[1:]
        with self.assertRaises(FeedIntegrityError):
            run_once(events=mixed)

    def test_client_ids_are_unique_bounded_and_stable(self) -> None:
        first = run_once()
        second = run_once()
        ids = tuple(intent.client_order_id for intent in first.intents)
        self.assertEqual(ids, tuple(intent.client_order_id for intent in second.intents))
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue(all(value.startswith("AAB4:") and len(value) <= 48 for value in ids))

    def test_execution_does_not_fill_from_a_stale_retained_quote(self) -> None:
        events = replay_events()
        quote_index = next(
            index for index, item in enumerate(events) if item.event_type == "quote"
        )
        heartbeat = next(
            item for item in events[quote_index + 1 :] if item.event_type == "heartbeat"
        )
        late_at = events[quote_index].available_at + timedelta(seconds=10)
        late_heartbeat = replace(
            heartbeat,
            exchange_timestamp=late_at - timedelta(milliseconds=3),
            provider_received_at=late_at - timedelta(milliseconds=2),
            ingested_at=late_at - timedelta(milliseconds=1),
            available_at=late_at,
        )
        result = run_once(events=events[: quote_index + 1] + (late_heartbeat,))
        self.assertEqual(result.executions[0].status, "unfilled")
        self.assertEqual(result.executions[0].filled_quantity, 0)


if __name__ == "__main__":
    unittest.main()
