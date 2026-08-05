from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping, Sequence, cast

from .campaign import CampaignGeneration, MarketEvolutionCampaign
from .domain import (
    CandidateEvaluation,
    Episode,
    EvolutionContractError,
    GenerationRecord,
    StrategyGenome,
    canonical_json,
    content_sha256,
    require_identifier,
    require_int,
    require_sha256,
)
from .grammar import ArenaGenome, GrammarGenome, is_arena_genome


@dataclass(frozen=True, slots=True)
class EvolutionArchive:
    root: Path

    def __post_init__(self) -> None:
        object.__setattr__(self, "root", self.root.resolve())

    def _resolve_within_root(self, relative_path: Path) -> Path:
        if relative_path.is_absolute():
            raise EvolutionContractError("archive path must be relative")
        destination = (self.root / relative_path).resolve()
        if self.root != destination and self.root not in destination.parents:
            raise EvolutionContractError("archive path escaped its root")
        return destination

    def _write_immutable(self, relative_path: Path, payload: Mapping[str, object]) -> Path:
        destination = self._resolve_within_root(relative_path)
        encoded = canonical_json(payload) + "\n"
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            existing = destination.read_text(encoding="utf-8")
            if existing != encoded:
                raise EvolutionContractError(
                    f"immutable archive conflict at {relative_path.as_posix()}"
                )
            return destination
        file_descriptor, temporary_name = tempfile.mkstemp(
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(
                file_descriptor,
                mode="w",
                encoding="utf-8",
                newline="\n",
            ) as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, destination)
            except FileExistsError:
                existing = destination.read_text(encoding="utf-8")
                if existing != encoded:
                    raise EvolutionContractError(
                        f"immutable archive conflict at {relative_path.as_posix()}"
                    ) from None
            return destination
        finally:
            temporary.unlink(missing_ok=True)

    def _read_mapping(self, relative_path: Path) -> dict[str, object]:
        path = self._resolve_within_root(relative_path)
        try:
            raw = json.loads(
                path.read_text(encoding="utf-8"),
                parse_constant=lambda value: (_ for _ in ()).throw(
                    EvolutionContractError(
                        f"archive JSON contains non-finite value {value}"
                    )
                ),
            )
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise EvolutionContractError(
                f"archived JSON is unreadable at {relative_path.as_posix()}"
            ) from exc
        if not isinstance(raw, dict):
            raise EvolutionContractError("archived JSON must be an object")
        return cast(dict[str, object], raw)

    def write_genome(self, genome: ArenaGenome) -> Path:
        if not is_arena_genome(genome):
            raise EvolutionContractError("archive genome is invalid")
        return self._write_immutable(
            Path("genomes") / f"{genome.genome_id}.json",
            {
                "genome_id": genome.genome_id,
                "genome": genome.to_payload(),
            },
        )

    def write_episode_set(self, episodes: Sequence[Episode]) -> tuple[str, Path]:
        episode_ids = tuple(episode.episode_id for episode in episodes)
        if len(episode_ids) != len(set(episode_ids)):
            raise EvolutionContractError("episode IDs must be unique across the episode set")
        episode_payloads = [
            episode.to_payload()
            for episode in sorted(episodes, key=lambda episode: episode.episode_id)
        ]
        episode_set_sha256 = content_sha256(episode_payloads)
        path = self._write_immutable(
            Path("episode-sets") / f"{episode_set_sha256}.json",
            {
                "episode_set_sha256": episode_set_sha256,
                "evidence_classification": (
                    "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM"
                ),
                "episodes": episode_payloads,
            },
        )
        return episode_set_sha256, path

    def write_evaluation(self, evaluation: CandidateEvaluation) -> Path:
        return self._write_immutable(
            Path("evaluations")
            / evaluation.genome_id
            / f"{evaluation.evaluation_sha256}.json",
            evaluation.to_payload(),
        )

    def write_death(self, evaluation: CandidateEvaluation) -> Path:
        if not any(
            metrics.blown_up
            for metrics in (evaluation.train, evaluation.validation, evaluation.holdout)
        ):
            raise EvolutionContractError("only blown-up candidates may enter the death archive")
        return self._write_immutable(
            Path("deaths")
            / f"{evaluation.genome_id}-{evaluation.evaluation_sha256[:12]}.json",
            {
                "genome_id": evaluation.genome_id,
                "evaluation_sha256": evaluation.evaluation_sha256,
                "terminal_reason": "ACCOUNT_RUIN_OR_DRAWDOWN_LIMIT",
                "selection_status": evaluation.status,
                "train_blown_up": evaluation.train.blown_up,
                "validation_blown_up": evaluation.validation.blown_up,
                "holdout_blown_up": evaluation.holdout.blown_up,
            },
        )

    def write_generation(self, record: GenerationRecord) -> Path:
        return self._write_immutable(
            Path("generations") / f"generation-{record.generation:04d}.json",
            record.to_payload(),
        )

    def write_campaign_generation(self, record: CampaignGeneration) -> Path:
        """Persist one arena generation without mutable aliases."""

        return self._write_immutable(
            Path("generations") / f"generation-{record.generation:04d}.json",
            record.to_payload(),
        )

    def write_campaign(self, record: MarketEvolutionCampaign) -> Path:
        """Persist the complete content-addressed campaign idempotently."""

        return self._write_immutable(
            Path("campaigns") / f"{record.campaign_sha256}.json",
            record.to_payload(),
        )

    def read_generation(self, generation: int) -> dict[str, object]:
        value = require_int(generation, field="generation")
        if value < 1:
            raise EvolutionContractError("generation must be at least one")
        payload = self._read_mapping(
            Path("generations") / f"generation-{value:04d}.json"
        )
        if payload.get("generation") != value:
            raise EvolutionContractError("archived generation identity mismatch")
        generation_sha256 = payload.get("generation_sha256")
        require_sha256(
            cast(str, generation_sha256),
            field="generation_sha256",
        )
        unhashed = dict(payload)
        unhashed.pop("generation_sha256", None)
        if generation_sha256 != content_sha256(unhashed):
            raise EvolutionContractError("archived generation content hash mismatch")
        return payload

    def read_genome(self, genome_id: str) -> ArenaGenome:
        require_identifier(genome_id, field="genome_id")
        payload = self._read_mapping(Path("genomes") / f"{genome_id}.json")
        if payload.get("genome_id") != genome_id:
            raise EvolutionContractError("archived genome identity mismatch")
        genome_payload_raw = payload.get("genome")
        if not isinstance(genome_payload_raw, dict):
            raise EvolutionContractError("archived genome payload is invalid")
        genome_payload = cast(dict[str, Any], genome_payload_raw)
        genome = (
            GrammarGenome.from_payload(genome_payload)
            if genome_payload.get("artifact_kind") == "STRATEGY_GRAMMAR"
            else StrategyGenome.from_payload(genome_payload)
        )
        if genome.genome_id != genome_id:
            raise EvolutionContractError("archived genome content hash mismatch")
        return genome
