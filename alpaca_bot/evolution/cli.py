from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
from typing import Mapping, Sequence

from .archive import EvolutionArchive
from .campaign import (
    BREEDING_CONTRACT,
    CampaignConfig,
    MarketEvolutionCampaign,
    run_market_evolution_campaign,
)
from .demo_data import build_demo_episodes
from .domain import Episode, StrategyGenome
from .real_data import HistoricalEpisodeSet, load_verified_historical_episodes
from .worlds import WorldGenerationConfig


DEFAULT_SYNTHETIC_GENERATIONS = 3
DEFAULT_WORLD_COUNT = 8


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m alpaca_bot.evolution",
        description="Run this bot's brokerless strategy evolution arena.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser(
        "demo",
        help="run the offline multi-generation market evolution arena",
    )
    demo.add_argument("--archive", type=Path, required=True)
    demo.add_argument("--population", type=int, default=12)
    demo.add_argument("--survivors", type=int, default=3)
    demo.add_argument("--seed", type=int, default=20260730)
    demo.add_argument(
        "--generation",
        type=int,
        default=1,
        help="legacy compatibility option; campaign numbering starts at one",
    )
    demo.add_argument(
        "--generations",
        type=int,
        default=DEFAULT_SYNTHETIC_GENERATIONS,
        help="bounded number of arena generations",
    )
    demo.add_argument(
        "--worlds",
        type=int,
        default=DEFAULT_WORLD_COUNT,
        help="bounded independent market worlds per generation",
    )
    demo.add_argument(
        "--workers",
        type=int,
        default=1,
        help="bounded evaluation workers; excluded from campaign identity",
    )
    demo.add_argument(
        "--fixture-root",
        type=Path,
        help="verified historical IEX fixture root; otherwise use synthetic data",
    )
    demo.add_argument(
        "--as-of",
        help="required timezone-aware evidence cutoff with --fixture-root",
    )
    return parser


def _parse_explicit_utc(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError("--as-of must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise ValueError("--as-of must include a timezone offset")
    return parsed.astimezone(UTC)


def _synthetic_episodes() -> tuple[Episode, ...]:
    return tuple(
        episode
        for episode in build_demo_episodes()
        if episode.split in {"train", "validation"}
    )


def _champion_summary(campaign: MarketEvolutionCampaign) -> dict[str, object]:
    final = campaign.generations[-1]
    champion = next(
        item
        for item in final.arena.candidate_results
        if item.genome_id == final.arena.champion_genome_id
    )
    total_cost_cents = sum(
        season.train_cost_cents + season.validation_cost_cents
        for season in champion.seasons
    )
    total_gross_pnl_cents = sum(
        season.train_gross_pnl_cents
        + season.validation_gross_pnl_cents
        for season in champion.seasons
    )
    total_net_pnl_cents = sum(
        season.pre_tax_net_profit_cents for season in champion.seasons
    )
    return {
        "champion_genome_id": champion.genome_id,
        "champion_robust_after_cost_pretax_fitness": champion.robust_fitness,
        "champion_mean_net_profit_cents": champion.mean_net_profit_cents,
        "champion_worst_tail_mean_net_profit_cents": (
            champion.worst_tail_mean_net_profit_cents
        ),
        "champion_total_gross_pnl_cents": total_gross_pnl_cents,
        "champion_total_trading_cost_cents": total_cost_cents,
        "champion_total_after_cost_pretax_net_pnl_cents": (
            total_net_pnl_cents
        ),
        "tax_estimate_included": False,
    }


def _summary(
    campaign: MarketEvolutionCampaign,
    *,
    campaign_path: Path,
    source_mode: str,
    historical: HistoricalEpisodeSet | None,
) -> dict[str, object]:
    final = campaign.generations[-1]
    failure_occurrences = sum(item.count for item in campaign.failure_memory)
    holdout: dict[str, object]
    if historical is None:
        holdout = {
            "holdout_access": False,
            "holdout_policy": "NO_HOLDOUT_INPUT_SYNTHETIC_TRAIN_VALIDATION_ONLY",
            "sealed_holdout_commitment_sha256": None,
            "sealed_holdout_state": "NOT_APPLICABLE",
            "holdout_bars_exposed": False,
        }
        source_evidence = "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM"
        source_manifest_sha256 = None
        source_inventory_sha256 = None
    else:
        holdout = {
            "holdout_access": False,
            "holdout_policy": "SEALED_COMMITMENT_ONLY_NEVER_LOADED_BY_CAMPAIGN",
            "sealed_holdout_commitment_sha256": (
                historical.sealed_holdout.commitment_sha256
            ),
            "sealed_holdout_state": historical.sealed_holdout.state,
            "holdout_bars_exposed": False,
        }
        source_evidence = "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM"
        source_manifest_sha256 = (
            historical.metadata.dataset_manifest_sha256
        )
        source_inventory_sha256 = historical.metadata.inventory_sha256
    return {
        "status": "GENERATION_COMPLETED",
        "campaign_status": "CAMPAIGN_COMPLETED",
        "source_mode": source_mode,
        "source_evidence_classification": source_evidence,
        "source_dataset_manifest_sha256": source_manifest_sha256,
        "source_inventory_sha256": source_inventory_sha256,
        "source_episode_set_sha256": campaign.source_episode_set_sha256,
        "campaign_sha256": campaign.campaign_sha256,
        "campaign_archive": str(campaign_path),
        "breeding_contract": BREEDING_CONTRACT,
        "completed_generations": [
            {
                "generation": item.generation,
                "generation_sha256": item.generation_sha256,
                "world_set_sha256": item.world_set.world_set_sha256,
                "arena_sha256": item.arena.arena_sha256,
                "champion_genome_id": item.arena.champion_genome_id,
                "survivor_genome_ids": list(item.survivor_genome_ids),
            }
            for item in campaign.generations
        ],
        "generation": final.generation,
        "generation_sha256": final.generation_sha256,
        "population_size": len(final.population),
        "world_count": len(final.world_set.worlds),
        "total_season_evaluations": campaign.total_season_evaluations,
        "survivor_genome_ids": list(final.survivor_genome_ids),
        "survivor_roles": [
            survivor.to_payload() for survivor in final.arena.survivors
        ],
        **_champion_summary(campaign),
        "structured_failure_signature_count": len(campaign.failure_memory),
        "structured_failure_occurrence_count": failure_occurrences,
        **holdout,
        # Preserve the established flat summary field as the source evidence
        # classification while naming arena evidence separately.
        "evidence_classification": source_evidence,
        "arena_evidence_classification": campaign.evidence_classification,
        "adaptive_authority": campaign.adaptive_authority,
        "automatic_promotion": campaign.automatic_promotion,
        "paper_order_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "runtime_source_authority": campaign.runtime_source_authority,
        "broker_clients_constructed": campaign.broker_clients_constructed,
        "orders_submitted": campaign.orders_submitted,
        "network_calls": campaign.network_calls,
        "environment_reads": campaign.environment_reads,
        "source_writes": campaign.source_writes,
        "github_writes": campaign.github_writes,
        "source_code_modified_at_runtime": False,
        "worker_count_excluded_from_identity": True,
    }


def run_demo(
    *,
    archive_root: Path,
    population_size: int = 12,
    survivor_count: int = 3,
    seed: int = 20260730,
    first_generation: int = 1,
    generation_count: int = DEFAULT_SYNTHETIC_GENERATIONS,
    world_count: int = DEFAULT_WORLD_COUNT,
    workers: int = 1,
    fixture_root: Path | None = None,
    as_of_utc: datetime | None = None,
) -> dict[str, object]:
    """Run deterministic arena evolution and return its truthful summary."""

    if first_generation != 1:
        raise ValueError(
            "multi-generation arena campaigns must start at generation one"
        )
    historical: HistoricalEpisodeSet | None = None
    if fixture_root is None:
        if as_of_utc is not None:
            raise ValueError("--as-of is only valid with --fixture-root")
        episodes = _synthetic_episodes()
        world_as_of = max(
            bar.observed_at_utc
            for episode in episodes
            for bar in episode.bars
        )
        source_mode = "SYNTHETIC"
    else:
        if as_of_utc is None:
            raise ValueError("--fixture-root requires explicit --as-of")
        historical = load_verified_historical_episodes(
            fixture_root,
            as_of_utc=as_of_utc,
        )
        episodes = historical.episodes
        world_as_of = as_of_utc.astimezone(UTC)
        source_mode = "VERIFIED_HISTORICAL_IEX_RECONSTRUCTION"

    config = CampaignConfig(
        generations=generation_count,
        population_size=population_size,
        survivor_count=survivor_count,
        world_count=world_count,
        seed=seed,
        workers=workers,
    )
    campaign = run_market_evolution_campaign(
        (StrategyGenome(),),
        episodes,
        config=config,
        world_config=WorldGenerationConfig(
            as_of_utc=world_as_of,
            seed=seed,
            world_count=world_count,
        ),
    )
    archive = EvolutionArchive(archive_root)
    for generation in campaign.generations:
        archive.write_campaign_generation(generation)
    campaign_path = archive.write_campaign(campaign)
    return _summary(
        campaign,
        campaign_path=campaign_path,
        source_mode=source_mode,
        historical=historical,
    )


def _print_summary(payload: Mapping[str, object]) -> None:
    print(
        json.dumps(
            payload,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command != "demo":
        raise AssertionError("unsupported command")
    try:
        as_of_utc = (
            None if args.as_of is None else _parse_explicit_utc(args.as_of)
        )
        payload = run_demo(
            archive_root=args.archive,
            population_size=args.population,
            survivor_count=args.survivors,
            seed=args.seed,
            first_generation=args.generation,
            generation_count=args.generations,
            world_count=args.worlds,
            workers=args.workers,
            fixture_root=args.fixture_root,
            as_of_utc=as_of_utc,
        )
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        _print_summary(
            {
                "status": "FAILED_SAFE",
                "error_type": type(exc).__name__,
                "message": str(exc),
                "broker_clients_constructed": 0,
                "network_calls": 0,
                "orders_submitted": 0,
            }
        )
        return 2
    except Exception:
        _print_summary(
            {
                "status": "FAILED_SAFE",
                "error_type": "UnexpectedEvolutionError",
                "message": (
                    "the arena failed closed; inspect its sanitized local "
                    "evidence"
                ),
                "broker_clients_constructed": 0,
                "network_calls": 0,
                "orders_submitted": 0,
            }
        )
        return 1
    else:
        _print_summary(payload)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
