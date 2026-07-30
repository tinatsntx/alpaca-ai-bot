from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
import unittest

from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import Bar, Episode
from alpaca_bot.evolution.worlds import (
    MAX_WORLD_COUNT,
    MarketWorldError,
    WorldGenerationConfig,
    build_market_worlds,
)


def source_episodes() -> tuple[Episode, ...]:
    return tuple(
        episode
        for episode in build_demo_episodes()
        if episode.split in {"train", "validation"}
    )


def generation_config(**changes: object) -> WorldGenerationConfig:
    values: dict[str, object] = {
        "as_of_utc": datetime(2026, 2, 1, tzinfo=UTC),
        "seed": 20260730,
        "world_count": 8,
    }
    values.update(changes)
    return WorldGenerationConfig(**values)  # type: ignore[arg-type]


class MarketWorldTests(unittest.TestCase):
    def test_worlds_are_content_addressed_and_input_order_independent(self) -> None:
        episodes = source_episodes()
        first = build_market_worlds(episodes, config=generation_config())
        second = build_market_worlds(
            tuple(reversed(episodes)),
            config=generation_config(),
        )
        self.assertEqual(first.to_payload(), second.to_payload())
        self.assertEqual(8, len(first.worlds))
        self.assertEqual(64, len(first.world_set_sha256))
        self.assertEqual(
            len(first.worlds),
            len({world.world_sha256 for world in first.worlds}),
        )
        for world in first.worlds:
            self.assertEqual(f"world-{world.world_sha256[:20]}", world.world_id)
            self.assertEqual({"train", "validation"}, {e.split for e in world.episodes})
            self.assertNotIn("holdout", {e.split for e in world.episodes})

    def test_worlds_apply_versioned_market_and_cost_stress(self) -> None:
        episodes = source_episodes()
        worlds = build_market_worlds(
            episodes,
            config=generation_config(
                gap_probability_bps=10_000,
                shock_probability_bps=10_000,
                maximum_cost_stress_bps=20_000,
            ),
        )
        self.assertGreater(
            len(
                {
                    world.perturbation.volatility_multiplier_bps
                    for world in worlds.worlds
                }
            ),
            1,
        )
        self.assertGreater(
            len({world.cost_schedule.version for world in worlds.worlds}),
            1,
        )
        self.assertTrue(
            any(
                bar.open != prior.close
                for world in worlds.worlds
                for episode in world.episodes
                for prior, bar in zip(episode.bars, episode.bars[1:])
            )
        )
        self.assertTrue(
            any(
                world.episodes[0].bars[index].volume
                != episodes[0].bars[index].volume
                for world in worlds.worlds
                for index in range(len(episodes[0].bars))
            )
        )

    def test_holdout_missing_split_and_stale_sources_reject(self) -> None:
        episodes = source_episodes()
        with self.assertRaisesRegex(MarketWorldError, "holdout"):
            build_market_worlds(
                build_demo_episodes(),
                config=generation_config(),
            )
        with self.assertRaisesRegex(MarketWorldError, "train and validation"):
            build_market_worlds(
                tuple(item for item in episodes if item.split == "train"),
                config=generation_config(),
            )
        with self.assertRaisesRegex(MarketWorldError, "stale"):
            build_market_worlds(
                episodes,
                config=generation_config(
                    as_of_utc=datetime(2030, 1, 1, tzinfo=UTC),
                    maximum_source_age=timedelta(days=1),
                ),
            )

    def test_future_and_missing_bar_gap_sources_reject(self) -> None:
        episodes = list(source_episodes())
        original = episodes[0]
        shifted_bars = tuple(
            replace(
                bar,
                observed_at_utc=(
                    bar.observed_at_utc
                    if index < 5
                    else bar.observed_at_utc + timedelta(minutes=10)
                ),
            )
            for index, bar in enumerate(original.bars)
        )
        episodes[0] = Episode(
            episode_id=original.episode_id,
            split=original.split,
            bars=shifted_bars,
        )
        with self.assertRaisesRegex(MarketWorldError, "stale or missing bar gap"):
            build_market_worlds(
                tuple(episodes),
                config=generation_config(maximum_source_gap=timedelta(minutes=2)),
            )

        normal = source_episodes()
        future = normal[0]
        future_bars = tuple(
            Bar(
                observed_at_utc=bar.observed_at_utc + timedelta(days=100),
                open=bar.open,
                high=bar.high,
                low=bar.low,
                close=bar.close,
                volume=bar.volume,
            )
            for bar in future.bars
        )
        altered = (
            Episode(
                episode_id=future.episode_id,
                split=future.split,
                bars=future_bars,
            ),
            *normal[1:],
        )
        with self.assertRaisesRegex(MarketWorldError, "future"):
            build_market_worlds(altered, config=generation_config())

    def test_world_count_and_immutable_hashes_are_enforced(self) -> None:
        with self.assertRaises(MarketWorldError):
            generation_config(world_count=MAX_WORLD_COUNT + 1)
        result = build_market_worlds(
            source_episodes(),
            config=generation_config(world_count=2),
        )
        with self.assertRaisesRegex(MarketWorldError, "content hash"):
            replace(result.worlds[0], world_sha256="0" * 64)
        with self.assertRaisesRegex(MarketWorldError, "content hash"):
            replace(result, world_set_sha256="0" * 64)

    def test_world_module_has_no_external_authority_imports(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "worlds.py"
        )
        forbidden = {
            "alpaca",
            "alpaca_bot",
            "git",
            "github",
            "http",
            "httpx",
            "os",
            "requests",
            "socket",
            "subprocess",
            "urllib",
        }
        observed: set[str] = set()
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                observed.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                observed.add(node.module.split(".", 1)[0])
        self.assertFalse(forbidden & observed, forbidden & observed)


if __name__ == "__main__":
    unittest.main()
