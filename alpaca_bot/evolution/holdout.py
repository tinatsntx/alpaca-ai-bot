"""Champion-only post-campaign evaluation of a sealed historical holdout.

This module is a one-way diagnostic boundary.  It can close one immutable
campaign and evaluate exactly its frozen performance champion against the
committed holdout.  It has no survivor, breeding, mutation, promotion, broker,
provider, network, environment, source, or GitHub authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Mapping

from ..automated_research import (
    AutomatedResearchError,
    discover_completed_iex_fixtures,
)
from ..replay import ReplayError
from .campaign import MarketEvolutionCampaign
from .costs import TradingCostSchedule
from .domain import (
    Episode,
    SplitMetrics,
    canonical_json,
    content_sha256,
    require_finite,
    require_identifier,
    require_int,
    require_sha256,
)
from .evaluator import EvaluationConfig, evaluate_split
from .grammar import ArenaGenome, is_arena_genome
from .real_data import (
    HISTORICAL_SPLIT_POLICY_VERSION,
    HistoricalEpisodeSet,
    HistoricalEvolutionDataError,
    SealedHistoricalHoldout,
    _automatic_split_by_date,
    _episode_from_fixture,
    _sealed_holdout_from_inventory,
)


EXPERIMENT_CLOSE_SCHEMA_VERSION = "EXPERIMENT_CLOSE_RECEIPT_V1"
FINAL_HOLDOUT_SCHEMA_VERSION = "FINAL_HOLDOUT_EVALUATION_V1"
FINAL_EVIDENCE_CLASSIFICATION = (
    "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM"
)
FINAL_DIAGNOSTIC_AUTHORITY = "FINAL_DIAGNOSTIC_ONLY"


class HoldoutFinalizationError(HistoricalEvolutionDataError):
    """Close receipt or final holdout evaluation violated its contract."""


def _cost_schedule_payload(schedule: TradingCostSchedule) -> dict[str, object]:
    return {
        "version": schedule.version,
        "commission_bps_per_side": schedule.commission_bps_per_side,
        "commission_minimum_cents_per_order": (
            schedule.commission_minimum_cents_per_order
        ),
        "spread_slippage_bps_per_side": schedule.spread_slippage_bps_per_side,
        "sell_regulatory_micros_per_dollar": (
            schedule.sell_regulatory_micros_per_dollar
        ),
        "taf_micros_per_share": schedule.taf_micros_per_share,
        "taf_cap_cents_per_order": schedule.taf_cap_cents_per_order,
        "cat_micros_per_share": schedule.cat_micros_per_share,
        "cat_cap_cents_per_order": schedule.cat_cap_cents_per_order,
        "operating_cost_allocation_cents_per_round_trip": (
            schedule.operating_cost_allocation_cents_per_round_trip
        ),
        "rate_notice": schedule.rate_notice,
    }


def _dataset_episode_set_sha256(dataset: HistoricalEpisodeSet) -> str:
    ordered = sorted(dataset.episodes, key=lambda item: item.episode_id)
    return content_sha256([item.to_payload() for item in ordered])


def _validate_campaign_champion(
    campaign: MarketEvolutionCampaign,
    champion: ArenaGenome,
) -> None:
    if not isinstance(campaign, MarketEvolutionCampaign):
        raise HoldoutFinalizationError(
            "campaign must be an immutable MarketEvolutionCampaign"
        )
    if not is_arena_genome(champion):
        raise HoldoutFinalizationError("champion must be an arena genome")
    final_generation = campaign.generations[-1]
    if final_generation.arena.champion_genome_id != champion.genome_id:
        raise HoldoutFinalizationError(
            "frozen champion differs from the final performance champion"
        )
    matching = tuple(
        item
        for item in final_generation.population
        if item.genome_id == champion.genome_id
    )
    if (
        len(matching) != 1
        or matching[0].to_payload() != champion.to_payload()
    ):
        raise HoldoutFinalizationError(
            "frozen champion bytes differ from the final campaign population"
        )


@dataclass(frozen=True, slots=True)
class ExperimentCloseReceipt:
    """Content-addressed binding that permanently freezes one campaign winner."""

    receipt_id: str
    dataset_manifest_sha256: str
    sealed_holdout_commitment_sha256: str
    inventory_sha256: str
    split_policy_version: str
    frozen_campaign_sha256: str
    frozen_campaign_source_episode_set_sha256: str
    frozen_champion_genome_id: str
    frozen_champion_sha256: str
    receipt_sha256: str
    state: str = "EXPERIMENT_CLOSED_CHAMPION_FROZEN"
    holdout_access_before_close: bool = False
    adaptive_authority: str = "NONE"
    automatic_promotion: bool = False

    def __post_init__(self) -> None:
        require_identifier(self.receipt_id, field="receipt_id")
        for field_name in (
            "dataset_manifest_sha256",
            "sealed_holdout_commitment_sha256",
            "inventory_sha256",
            "frozen_campaign_sha256",
            "frozen_campaign_source_episode_set_sha256",
            "frozen_champion_sha256",
            "receipt_sha256",
        ):
            require_sha256(getattr(self, field_name), field=field_name)
        require_identifier(
            self.frozen_champion_genome_id,
            field="frozen_champion_genome_id",
        )
        if self.split_policy_version != HISTORICAL_SPLIT_POLICY_VERSION:
            raise HoldoutFinalizationError(
                "close receipt split policy is unsupported"
            )
        if self.state != "EXPERIMENT_CLOSED_CHAMPION_FROZEN":
            raise HoldoutFinalizationError("experiment is not permanently closed")
        if (
            self.holdout_access_before_close is not False
            or self.adaptive_authority != "NONE"
            or self.automatic_promotion is not False
        ):
            raise HoldoutFinalizationError(
                "close receipt exceeds final diagnostic authority"
            )
        expected_hash = content_sha256(self.payload_without_identity())
        if self.receipt_sha256 != expected_hash:
            raise HoldoutFinalizationError("close receipt content hash mismatch")
        if self.receipt_id != f"experiment-close-{expected_hash[:20]}":
            raise HoldoutFinalizationError(
                "close receipt ID is not content-addressed"
            )

    def payload_without_identity(self) -> dict[str, object]:
        return {
            "schema_version": EXPERIMENT_CLOSE_SCHEMA_VERSION,
            "dataset_manifest_sha256": self.dataset_manifest_sha256,
            "sealed_holdout_commitment_sha256": (
                self.sealed_holdout_commitment_sha256
            ),
            "inventory_sha256": self.inventory_sha256,
            "split_policy_version": self.split_policy_version,
            "frozen_campaign_sha256": self.frozen_campaign_sha256,
            "frozen_campaign_source_episode_set_sha256": (
                self.frozen_campaign_source_episode_set_sha256
            ),
            "frozen_champion_genome_id": self.frozen_champion_genome_id,
            "frozen_champion_sha256": self.frozen_champion_sha256,
            "state": self.state,
            "holdout_access_before_close": self.holdout_access_before_close,
            "adaptive_authority": self.adaptive_authority,
            "automatic_promotion": self.automatic_promotion,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_identity()
        payload["receipt_id"] = self.receipt_id
        payload["receipt_sha256"] = self.receipt_sha256
        return payload


@dataclass(frozen=True, slots=True)
class FinalHoldoutEvaluation:
    """Immutable final diagnostic for exactly one frozen champion."""

    experiment_close_receipt_sha256: str
    dataset_manifest_sha256: str
    sealed_holdout_commitment_sha256: str
    frozen_campaign_sha256: str
    frozen_champion_genome_id: str
    frozen_champion_sha256: str
    holdout_episode_set_sha256: str
    holdout_episode_ids: tuple[str, ...]
    holdout_episode_count: int
    cost_schedule_sha256: str
    cost_schedule: Mapping[str, object]
    metrics: SplitMetrics
    evaluation_sha256: str
    evidence_classification: str = FINAL_EVIDENCE_CLASSIFICATION
    diagnostic_authority: str = FINAL_DIAGNOSTIC_AUTHORITY
    adaptive_authority: str = "NONE"
    automatic_promotion: bool = False
    broker_clients_constructed: int = 0
    orders_submitted: int = 0
    network_calls: int = 0
    environment_reads: int = 0
    source_writes: int = 0
    github_writes: int = 0
    runtime_source_authority: str = "NONE"

    def __post_init__(self) -> None:
        for field_name in (
            "experiment_close_receipt_sha256",
            "dataset_manifest_sha256",
            "sealed_holdout_commitment_sha256",
            "frozen_campaign_sha256",
            "frozen_champion_sha256",
            "holdout_episode_set_sha256",
            "cost_schedule_sha256",
            "evaluation_sha256",
        ):
            require_sha256(getattr(self, field_name), field=field_name)
        require_identifier(
            self.frozen_champion_genome_id,
            field="frozen_champion_genome_id",
        )
        if require_int(
            self.holdout_episode_count,
            field="holdout_episode_count",
        ) < 1:
            raise HoldoutFinalizationError(
                "final holdout episode count must be positive"
            )
        if (
            not isinstance(self.holdout_episode_ids, tuple)
            or len(self.holdout_episode_ids) != self.holdout_episode_count
            or len(set(self.holdout_episode_ids))
            != len(self.holdout_episode_ids)
        ):
            raise HoldoutFinalizationError(
                "final holdout episode identities are incomplete"
            )
        for episode_id in self.holdout_episode_ids:
            require_identifier(episode_id, field="holdout_episode_id")
        if not isinstance(self.cost_schedule, Mapping):
            raise HoldoutFinalizationError("final cost schedule is invalid")
        object.__setattr__(
            self,
            "cost_schedule",
            MappingProxyType(dict(self.cost_schedule)),
        )
        if self.cost_schedule_sha256 != content_sha256(
            dict(self.cost_schedule)
        ):
            raise HoldoutFinalizationError(
                "final cost schedule content hash mismatch"
            )
        if not isinstance(self.metrics, SplitMetrics) or self.metrics.split != "holdout":
            raise HoldoutFinalizationError(
                "final diagnostic metrics must be holdout-only"
            )
        cost_version = self.cost_schedule.get("version")
        if (
            not isinstance(cost_version, str)
            or any(
                trade.episode_id not in set(self.holdout_episode_ids)
                or trade.costs.schedule_version != cost_version
                for trade in self.metrics.trades
            )
        ):
            raise HoldoutFinalizationError(
                "final trades differ from committed episodes or cost schedule"
            )
        if (
            self.evidence_classification != FINAL_EVIDENCE_CLASSIFICATION
            or self.diagnostic_authority != FINAL_DIAGNOSTIC_AUTHORITY
            or self.adaptive_authority != "NONE"
            or self.automatic_promotion is not False
            or self.runtime_source_authority != "NONE"
        ):
            raise HoldoutFinalizationError(
                "final holdout result exceeds diagnostic authority"
            )
        if any(
            value != 0
            for value in (
                self.broker_clients_constructed,
                self.orders_submitted,
                self.network_calls,
                self.environment_reads,
                self.source_writes,
                self.github_writes,
            )
        ):
            raise HoldoutFinalizationError(
                "final holdout result exceeds offline authority"
            )
        if self.evaluation_sha256 != content_sha256(
            self.payload_without_hash()
        ):
            raise HoldoutFinalizationError(
                "final holdout evaluation content hash mismatch"
            )

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "schema_version": FINAL_HOLDOUT_SCHEMA_VERSION,
            "experiment_close_receipt_sha256": (
                self.experiment_close_receipt_sha256
            ),
            "dataset_manifest_sha256": self.dataset_manifest_sha256,
            "sealed_holdout_commitment_sha256": (
                self.sealed_holdout_commitment_sha256
            ),
            "frozen_campaign_sha256": self.frozen_campaign_sha256,
            "frozen_champion_genome_id": self.frozen_champion_genome_id,
            "frozen_champion_sha256": self.frozen_champion_sha256,
            "holdout_episode_set_sha256": self.holdout_episode_set_sha256,
            "holdout_episode_ids": list(self.holdout_episode_ids),
            "holdout_episode_count": self.holdout_episode_count,
            "cost_schedule_sha256": self.cost_schedule_sha256,
            "cost_schedule": dict(self.cost_schedule),
            "metrics": self.metrics.to_payload(),
            "evidence_classification": self.evidence_classification,
            "diagnostic_authority": self.diagnostic_authority,
            "adaptive_authority": self.adaptive_authority,
            "automatic_promotion": self.automatic_promotion,
            "broker_clients_constructed": self.broker_clients_constructed,
            "orders_submitted": self.orders_submitted,
            "network_calls": self.network_calls,
            "environment_reads": self.environment_reads,
            "source_writes": self.source_writes,
            "github_writes": self.github_writes,
            "runtime_source_authority": self.runtime_source_authority,
            "tax_estimate_included": False,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["evaluation_sha256"] = self.evaluation_sha256
        return payload


def create_experiment_close_receipt(
    dataset: HistoricalEpisodeSet,
    campaign: MarketEvolutionCampaign,
    champion: ArenaGenome,
) -> ExperimentCloseReceipt:
    """Freeze one exact campaign champion without opening the holdout."""

    if not isinstance(dataset, HistoricalEpisodeSet):
        raise HoldoutFinalizationError(
            "dataset must be a sealed HistoricalEpisodeSet"
        )
    _validate_campaign_champion(campaign, champion)
    source_sha256 = _dataset_episode_set_sha256(dataset)
    if campaign.source_episode_set_sha256 != source_sha256:
        raise HoldoutFinalizationError(
            "campaign sources differ from the sealed historical dataset"
        )
    champion_sha256 = content_sha256(champion.to_payload())
    material = {
        "schema_version": EXPERIMENT_CLOSE_SCHEMA_VERSION,
        "dataset_manifest_sha256": dataset.metadata.dataset_manifest_sha256,
        "sealed_holdout_commitment_sha256": (
            dataset.sealed_holdout.commitment_sha256
        ),
        "inventory_sha256": dataset.metadata.inventory_sha256,
        "split_policy_version": dataset.metadata.split_policy_version,
        "frozen_campaign_sha256": campaign.campaign_sha256,
        "frozen_campaign_source_episode_set_sha256": (
            campaign.source_episode_set_sha256
        ),
        "frozen_champion_genome_id": champion.genome_id,
        "frozen_champion_sha256": champion_sha256,
        "state": "EXPERIMENT_CLOSED_CHAMPION_FROZEN",
        "holdout_access_before_close": False,
        "adaptive_authority": "NONE",
        "automatic_promotion": False,
    }
    receipt_sha256 = content_sha256(material)
    return ExperimentCloseReceipt(
        receipt_id=f"experiment-close-{receipt_sha256[:20]}",
        dataset_manifest_sha256=dataset.metadata.dataset_manifest_sha256,
        sealed_holdout_commitment_sha256=(
            dataset.sealed_holdout.commitment_sha256
        ),
        inventory_sha256=dataset.metadata.inventory_sha256,
        split_policy_version=dataset.metadata.split_policy_version,
        frozen_campaign_sha256=campaign.campaign_sha256,
        frozen_campaign_source_episode_set_sha256=(
            campaign.source_episode_set_sha256
        ),
        frozen_champion_genome_id=champion.genome_id,
        frozen_champion_sha256=champion_sha256,
        receipt_sha256=receipt_sha256,
    )


def _write_immutable(
    path: Path,
    payload: Mapping[str, object],
    *,
    allow_identical: bool,
) -> Path:
    if path.is_symlink():
        raise HoldoutFinalizationError("links are forbidden for final artifacts")
    target = path.resolve()
    if target.parent.is_symlink():
        raise HoldoutFinalizationError("links are forbidden for final artifacts")
    if not target.parent.is_dir():
        raise HoldoutFinalizationError(
            "final artifact parent directory does not exist"
        )
    raw = (canonical_json(dict(payload)) + "\n").encode("ascii")
    if target.exists():
        if allow_identical and target.is_file() and target.read_bytes() == raw:
            return target
        raise HoldoutFinalizationError(
            "immutable final artifact already exists with conflicting state"
        )
    try:
        with target.open("xb") as handle:
            handle.write(raw)
            handle.flush()
    except FileExistsError as exc:
        raise HoldoutFinalizationError(
            "immutable final artifact was written concurrently"
        ) from exc
    return target


def write_experiment_close_receipt(
    path: Path,
    receipt: ExperimentCloseReceipt,
) -> Path:
    if not isinstance(receipt, ExperimentCloseReceipt):
        raise HoldoutFinalizationError("receipt is invalid")
    return _write_immutable(path, receipt.to_payload(), allow_identical=True)


def _validate_close_bindings(
    *,
    dataset: HistoricalEpisodeSet,
    campaign: MarketEvolutionCampaign,
    champion: ArenaGenome,
    receipt: ExperimentCloseReceipt,
) -> None:
    _validate_campaign_champion(campaign, champion)
    expected = create_experiment_close_receipt(dataset, campaign, champion)
    if receipt.to_payload() != expected.to_payload():
        raise HoldoutFinalizationError(
            "receipt differs from dataset, campaign, champion, or commitment"
        )


def _current_holdout_episodes(
    fixture_root: Path,
    *,
    as_of_utc: datetime,
    expected_seal: SealedHistoricalHoldout,
) -> tuple[Episode, ...]:
    try:
        inventory = discover_completed_iex_fixtures(
            fixture_root,
            as_of_utc=as_of_utc,
        )
        (
            _,
            _,
            _,
            _,
            holdout_dates,
            _,
            _,
            _,
            _,
        ) = _automatic_split_by_date(inventory)
        current_seal = _sealed_holdout_from_inventory(
            inventory,
            holdout_dates,
        )
    except (
        AutomatedResearchError,
        OSError,
        ReplayError,
        ValueError,
    ) as exc:
        raise HoldoutFinalizationError(
            "current historical inventory verification failed"
        ) from exc
    if current_seal.to_payload() != expected_seal.to_payload():
        raise HoldoutFinalizationError(
            "current inventory or sealed holdout commitment changed"
        )

    holdout_dates_set = set(holdout_dates)
    verified = tuple(
        sorted(
            (
                item
                for item in inventory.fixtures
                if item.session_date in holdout_dates_set
            ),
            key=lambda item: (
                item.session_date,
                item.symbol,
                item.fixture_sha256,
                item.manifest_sha256,
            ),
        )
    )
    episodes = []
    sources = []
    for item in verified:
        episode, source = _episode_from_fixture(item, split="holdout")
        episodes.append(episode)
        sources.append(source)
    if (
        tuple(item.episode_id for item in episodes)
        != expected_seal.episode_ids
        or tuple(item.fixture_sha256 for item in sources)
        != expected_seal.fixture_sha256s
        or tuple(item.capture_manifest_sha256 for item in sources)
        != expected_seal.capture_manifest_sha256s
    ):
        raise HoldoutFinalizationError(
            "unsealed holdout episodes differ from the exact commitment"
        )
    return tuple(episodes)


def finalize_champion_holdout(
    fixture_root: Path,
    *,
    dataset: HistoricalEpisodeSet,
    campaign: MarketEvolutionCampaign,
    champion: ArenaGenome,
    receipt: ExperimentCloseReceipt,
    cost_schedule: TradingCostSchedule,
    output_path: Path,
    starting_equity: float = 100_000.0,
    blowup_drawdown_pct: float = 95.0,
) -> FinalHoldoutEvaluation:
    """Re-verify, unlock once, and diagnose exactly the frozen champion."""

    if not isinstance(receipt, ExperimentCloseReceipt):
        raise HoldoutFinalizationError("receipt is invalid")
    if not isinstance(cost_schedule, TradingCostSchedule):
        raise HoldoutFinalizationError(
            "cost_schedule must be fully specified"
        )
    require_finite(starting_equity, field="starting_equity")
    require_finite(blowup_drawdown_pct, field="blowup_drawdown_pct")
    target = output_path.resolve()
    if target.exists():
        raise HoldoutFinalizationError(
            "final holdout evaluation already exists; repeated evaluation is forbidden"
        )
    _validate_close_bindings(
        dataset=dataset,
        campaign=campaign,
        champion=champion,
        receipt=receipt,
    )
    episodes = _current_holdout_episodes(
        fixture_root,
        as_of_utc=dataset.metadata.as_of_utc,
        expected_seal=dataset.sealed_holdout,
    )
    episode_set_sha256 = content_sha256(
        [
            item.to_payload()
            for item in sorted(episodes, key=lambda value: value.episode_id)
        ]
    )
    evaluation_config = EvaluationConfig(
        starting_equity=starting_equity,
        cost_schedule=cost_schedule,
        blowup_drawdown_pct=blowup_drawdown_pct,
        minimum_validation_trades=0,
    )
    metrics = evaluate_split(
        champion,
        episodes,
        split="holdout",
        config=evaluation_config,
    )
    cost_payload = _cost_schedule_payload(cost_schedule)
    cost_sha256 = content_sha256(cost_payload)
    material = {
        "schema_version": FINAL_HOLDOUT_SCHEMA_VERSION,
        "experiment_close_receipt_sha256": receipt.receipt_sha256,
        "dataset_manifest_sha256": receipt.dataset_manifest_sha256,
        "sealed_holdout_commitment_sha256": (
            receipt.sealed_holdout_commitment_sha256
        ),
        "frozen_campaign_sha256": receipt.frozen_campaign_sha256,
        "frozen_champion_genome_id": champion.genome_id,
        "frozen_champion_sha256": content_sha256(champion.to_payload()),
        "holdout_episode_set_sha256": episode_set_sha256,
        "holdout_episode_ids": [
            item.episode_id
            for item in sorted(episodes, key=lambda value: value.episode_id)
        ],
        "holdout_episode_count": len(episodes),
        "cost_schedule_sha256": cost_sha256,
        "cost_schedule": cost_payload,
        "metrics": metrics.to_payload(),
        "evidence_classification": FINAL_EVIDENCE_CLASSIFICATION,
        "diagnostic_authority": FINAL_DIAGNOSTIC_AUTHORITY,
        "adaptive_authority": "NONE",
        "automatic_promotion": False,
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
        "network_calls": 0,
        "environment_reads": 0,
        "source_writes": 0,
        "github_writes": 0,
        "runtime_source_authority": "NONE",
        "tax_estimate_included": False,
    }
    result = FinalHoldoutEvaluation(
        experiment_close_receipt_sha256=receipt.receipt_sha256,
        dataset_manifest_sha256=receipt.dataset_manifest_sha256,
        sealed_holdout_commitment_sha256=(
            receipt.sealed_holdout_commitment_sha256
        ),
        frozen_campaign_sha256=receipt.frozen_campaign_sha256,
        frozen_champion_genome_id=champion.genome_id,
        frozen_champion_sha256=content_sha256(champion.to_payload()),
        holdout_episode_set_sha256=episode_set_sha256,
        holdout_episode_ids=tuple(
            item.episode_id
            for item in sorted(episodes, key=lambda value: value.episode_id)
        ),
        holdout_episode_count=len(episodes),
        cost_schedule_sha256=cost_sha256,
        cost_schedule=cost_payload,
        metrics=metrics,
        evaluation_sha256=content_sha256(material),
    )
    _write_immutable(target, result.to_payload(), allow_identical=False)
    return result


__all__ = [
    "EXPERIMENT_CLOSE_SCHEMA_VERSION",
    "ExperimentCloseReceipt",
    "FINAL_DIAGNOSTIC_AUTHORITY",
    "FINAL_EVIDENCE_CLASSIFICATION",
    "FINAL_HOLDOUT_SCHEMA_VERSION",
    "FinalHoldoutEvaluation",
    "HoldoutFinalizationError",
    "create_experiment_close_receipt",
    "finalize_champion_holdout",
    "write_experiment_close_receipt",
]
