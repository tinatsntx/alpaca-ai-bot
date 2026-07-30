"""Deterministic, brokerless market-world generation for the evolution arena.

Worlds are simulations derived only from immutable TRAIN and VALIDATION
episodes. They have no provider, broker, environment, network, source, or
GitHub authority and never accept a holdout episode.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Sequence

from .costs import TradingCostSchedule
from .domain import (
    Bar,
    Episode,
    EvolutionContractError,
    content_sha256,
    require_int,
    require_sha256,
)


WORLD_SCHEMA_VERSION = "MARKET_EVOLUTION_WORLD_V1"
PERTURBATION_CONTRACT = "CAUSAL_BAR_PERTURBATIONS_V1"
WORLD_EVIDENCE_CLASSIFICATION = "SIMULATION_MECHANICS_ONLY_NO_EDGE_CLAIM"
MAX_WORLD_COUNT = 4_096
MAX_SOURCE_EPISODES = 8_192
MAX_BARS_PER_EPISODE = 2_000
_BPS = Decimal(10_000)
_PRICE_QUANTUM = Decimal("0.00000001")


class MarketWorldError(EvolutionContractError):
    """Market-world input or immutable output violated the arena contract."""


def _bounded_int(
    value: object,
    *,
    field_name: str,
    minimum: int,
    maximum: int,
) -> int:
    result = require_int(value, field=field_name)
    if not minimum <= result <= maximum:
        raise MarketWorldError(
            f"{field_name} must be between {minimum} and {maximum}"
        )
    return result


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _canonical_cost_schedule(schedule: TradingCostSchedule) -> dict[str, object]:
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


def _hash_integer(*parts: object) -> int:
    return int(content_sha256(list(parts))[:16], 16)


def _signed_bps(maximum: int, *parts: object) -> int:
    if maximum == 0:
        return 0
    return (_hash_integer(*parts) % ((2 * maximum) + 1)) - maximum


def _event_occurs(probability_bps: int, *parts: object) -> bool:
    return (_hash_integer(*parts) % 10_000) < probability_bps


def _round_decimal_to_int(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _scale_integer(value: int, multiplier_bps: int) -> int:
    return _round_decimal_to_int(Decimal(value) * Decimal(multiplier_bps) / _BPS)


def _price(value: Decimal) -> float:
    if not value.is_finite() or value <= 0:
        raise MarketWorldError("perturbation produced an invalid price")
    return float(value.quantize(_PRICE_QUANTUM, rounding=ROUND_HALF_UP))


@dataclass(frozen=True, slots=True)
class WorldGenerationConfig:
    """Bounded semantic inputs for deterministic world construction."""

    as_of_utc: datetime
    seed: int = 20260730
    world_count: int = 12
    maximum_source_age: timedelta = timedelta(days=3_650)
    maximum_source_gap: timedelta = timedelta(minutes=5)
    return_jitter_bps: int = 20
    volume_jitter_bps: int = 2_500
    gap_probability_bps: int = 500
    maximum_gap_bps: int = 500
    shock_probability_bps: int = 250
    maximum_shock_bps: int = 1_500
    minimum_volatility_multiplier_bps: int = 7_500
    maximum_volatility_multiplier_bps: int = 17_500
    maximum_regime_drift_bps_per_bar: int = 20
    maximum_cost_stress_bps: int = 10_000

    def __post_init__(self) -> None:
        if not isinstance(self.as_of_utc, datetime) or self.as_of_utc.tzinfo is None:
            raise MarketWorldError("as_of_utc must be timezone-aware")
        object.__setattr__(self, "as_of_utc", self.as_of_utc.astimezone(UTC))
        _bounded_int(
            self.seed,
            field_name="world seed",
            minimum=0,
            maximum=(2**63) - 1,
        )
        _bounded_int(
            self.world_count,
            field_name="world_count",
            minimum=1,
            maximum=MAX_WORLD_COUNT,
        )
        for name, value, lower, upper in (
            ("return_jitter_bps", self.return_jitter_bps, 0, 2_000),
            ("volume_jitter_bps", self.volume_jitter_bps, 0, 9_000),
            ("gap_probability_bps", self.gap_probability_bps, 0, 10_000),
            ("maximum_gap_bps", self.maximum_gap_bps, 0, 5_000),
            ("shock_probability_bps", self.shock_probability_bps, 0, 10_000),
            ("maximum_shock_bps", self.maximum_shock_bps, 0, 7_500),
            (
                "minimum_volatility_multiplier_bps",
                self.minimum_volatility_multiplier_bps,
                1_000,
                50_000,
            ),
            (
                "maximum_volatility_multiplier_bps",
                self.maximum_volatility_multiplier_bps,
                1_000,
                50_000,
            ),
            (
                "maximum_regime_drift_bps_per_bar",
                self.maximum_regime_drift_bps_per_bar,
                0,
                500,
            ),
            (
                "maximum_cost_stress_bps",
                self.maximum_cost_stress_bps,
                0,
                40_000,
            ),
        ):
            _bounded_int(value, field_name=name, minimum=lower, maximum=upper)
        if (
            self.minimum_volatility_multiplier_bps
            > self.maximum_volatility_multiplier_bps
        ):
            raise MarketWorldError(
                "minimum volatility multiplier exceeds maximum"
            )
        if (
            not isinstance(self.maximum_source_age, timedelta)
            or self.maximum_source_age <= timedelta(0)
        ):
            raise MarketWorldError("maximum_source_age must be positive")
        if (
            not isinstance(self.maximum_source_gap, timedelta)
            or self.maximum_source_gap <= timedelta(0)
        ):
            raise MarketWorldError("maximum_source_gap must be positive")

    def to_payload(self) -> dict[str, object]:
        return {
            "schema_version": WORLD_SCHEMA_VERSION,
            "perturbation_contract": PERTURBATION_CONTRACT,
            "as_of_utc": _utc_text(self.as_of_utc),
            "seed": self.seed,
            "world_count": self.world_count,
            "maximum_source_age_seconds": int(
                self.maximum_source_age.total_seconds()
            ),
            "maximum_source_gap_seconds": int(
                self.maximum_source_gap.total_seconds()
            ),
            "return_jitter_bps": self.return_jitter_bps,
            "volume_jitter_bps": self.volume_jitter_bps,
            "gap_probability_bps": self.gap_probability_bps,
            "maximum_gap_bps": self.maximum_gap_bps,
            "shock_probability_bps": self.shock_probability_bps,
            "maximum_shock_bps": self.maximum_shock_bps,
            "minimum_volatility_multiplier_bps": (
                self.minimum_volatility_multiplier_bps
            ),
            "maximum_volatility_multiplier_bps": (
                self.maximum_volatility_multiplier_bps
            ),
            "maximum_regime_drift_bps_per_bar": (
                self.maximum_regime_drift_bps_per_bar
            ),
            "maximum_cost_stress_bps": self.maximum_cost_stress_bps,
        }


@dataclass(frozen=True, slots=True)
class WorldPerturbation:
    """The exact perturbation schedule applied to one world."""

    volatility_multiplier_bps: int
    regime_drift_bps_per_bar: int
    return_jitter_bps: int
    volume_jitter_bps: int
    gap_probability_bps: int
    maximum_gap_bps: int
    shock_probability_bps: int
    maximum_shock_bps: int
    cost_multiplier_bps: int
    contract: str = PERTURBATION_CONTRACT

    def __post_init__(self) -> None:
        if self.contract != PERTURBATION_CONTRACT:
            raise MarketWorldError("world perturbation contract is unsupported")
        _bounded_int(
            self.volatility_multiplier_bps,
            field_name="volatility_multiplier_bps",
            minimum=1_000,
            maximum=50_000,
        )
        _bounded_int(
            self.regime_drift_bps_per_bar,
            field_name="regime_drift_bps_per_bar",
            minimum=-500,
            maximum=500,
        )
        for name in (
            "return_jitter_bps",
            "volume_jitter_bps",
            "gap_probability_bps",
            "maximum_gap_bps",
            "shock_probability_bps",
            "maximum_shock_bps",
        ):
            _bounded_int(
                getattr(self, name),
                field_name=name,
                minimum=0,
                maximum=50_000,
            )
        _bounded_int(
            self.cost_multiplier_bps,
            field_name="cost_multiplier_bps",
            minimum=10_000,
            maximum=50_000,
        )

    @property
    def perturbation_sha256(self) -> str:
        return content_sha256(self.to_payload())

    def to_payload(self) -> dict[str, object]:
        return {
            "contract": self.contract,
            "volatility_multiplier_bps": self.volatility_multiplier_bps,
            "regime_drift_bps_per_bar": self.regime_drift_bps_per_bar,
            "return_jitter_bps": self.return_jitter_bps,
            "volume_jitter_bps": self.volume_jitter_bps,
            "gap_probability_bps": self.gap_probability_bps,
            "maximum_gap_bps": self.maximum_gap_bps,
            "shock_probability_bps": self.shock_probability_bps,
            "maximum_shock_bps": self.maximum_shock_bps,
            "cost_multiplier_bps": self.cost_multiplier_bps,
        }


@dataclass(frozen=True, slots=True)
class MarketWorld:
    """One content-addressed simulation world."""

    world_id: str
    world_index: int
    world_seed: int
    source_episode_set_sha256: str
    perturbation: WorldPerturbation
    cost_schedule: TradingCostSchedule
    episodes: tuple[Episode, ...]
    world_sha256: str
    evidence_classification: str = WORLD_EVIDENCE_CLASSIFICATION
    broker_clients_constructed: int = 0
    network_calls: int = 0
    environment_reads: int = 0
    source_writes: int = 0
    github_writes: int = 0

    def __post_init__(self) -> None:
        _bounded_int(
            self.world_index,
            field_name="world_index",
            minimum=0,
            maximum=MAX_WORLD_COUNT - 1,
        )
        _bounded_int(
            self.world_seed,
            field_name="world_seed",
            minimum=0,
            maximum=(2**63) - 1,
        )
        require_sha256(
            self.source_episode_set_sha256,
            field="source_episode_set_sha256",
        )
        require_sha256(self.world_sha256, field="world_sha256")
        if not isinstance(self.perturbation, WorldPerturbation):
            raise MarketWorldError("world perturbation is invalid")
        if not isinstance(self.cost_schedule, TradingCostSchedule):
            raise MarketWorldError("world cost schedule is invalid")
        if (
            not isinstance(self.episodes, tuple)
            or not self.episodes
            or any(not isinstance(item, Episode) for item in self.episodes)
        ):
            raise MarketWorldError("world episodes must be a nonempty tuple")
        if any(item.split == "holdout" for item in self.episodes):
            raise MarketWorldError("holdout episodes are forbidden in market worlds")
        if {item.split for item in self.episodes} != {"train", "validation"}:
            raise MarketWorldError("world must contain train and validation episodes")
        if self.evidence_classification != WORLD_EVIDENCE_CLASSIFICATION:
            raise MarketWorldError("market world cannot claim strategy edge")
        if any(
            value != 0
            for value in (
                self.broker_clients_constructed,
                self.network_calls,
                self.environment_reads,
                self.source_writes,
                self.github_writes,
            )
        ):
            raise MarketWorldError("market world exceeds offline simulation authority")
        expected_hash = content_sha256(self.payload_without_identity())
        if self.world_sha256 != expected_hash:
            raise MarketWorldError("market world content hash mismatch")
        if self.world_id != f"world-{expected_hash[:20]}":
            raise MarketWorldError("market world ID is not content-addressed")

    def payload_without_identity(self) -> dict[str, object]:
        return {
            "schema_version": WORLD_SCHEMA_VERSION,
            "world_index": self.world_index,
            "world_seed": self.world_seed,
            "source_episode_set_sha256": self.source_episode_set_sha256,
            "perturbation": self.perturbation.to_payload(),
            "perturbation_sha256": self.perturbation.perturbation_sha256,
            "cost_schedule": _canonical_cost_schedule(self.cost_schedule),
            "episodes": [item.to_payload() for item in self.episodes],
            "evidence_classification": self.evidence_classification,
            "broker_clients_constructed": self.broker_clients_constructed,
            "network_calls": self.network_calls,
            "environment_reads": self.environment_reads,
            "source_writes": self.source_writes,
            "github_writes": self.github_writes,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_identity()
        payload["world_id"] = self.world_id
        payload["world_sha256"] = self.world_sha256
        return payload


@dataclass(frozen=True, slots=True)
class MarketWorldSet:
    """A content-addressed set of independently reset simulation worlds."""

    source_episode_set_sha256: str
    generation_config_sha256: str
    worlds: tuple[MarketWorld, ...]
    world_set_sha256: str
    evidence_classification: str = WORLD_EVIDENCE_CLASSIFICATION

    def __post_init__(self) -> None:
        require_sha256(
            self.source_episode_set_sha256,
            field="source_episode_set_sha256",
        )
        require_sha256(
            self.generation_config_sha256,
            field="generation_config_sha256",
        )
        require_sha256(self.world_set_sha256, field="world_set_sha256")
        if (
            not isinstance(self.worlds, tuple)
            or not self.worlds
            or len(self.worlds) > MAX_WORLD_COUNT
            or any(not isinstance(item, MarketWorld) for item in self.worlds)
        ):
            raise MarketWorldError("world set is empty, malformed, or over bound")
        ids = tuple(item.world_id for item in self.worlds)
        hashes = tuple(item.world_sha256 for item in self.worlds)
        if len(set(ids)) != len(ids) or len(set(hashes)) != len(hashes):
            raise MarketWorldError("world IDs and hashes must be unique")
        if any(
            item.source_episode_set_sha256 != self.source_episode_set_sha256
            for item in self.worlds
        ):
            raise MarketWorldError("world set lost source episode binding")
        if self.evidence_classification != WORLD_EVIDENCE_CLASSIFICATION:
            raise MarketWorldError("world set cannot claim strategy edge")
        if self.world_set_sha256 != content_sha256(self.payload_without_hash()):
            raise MarketWorldError("world set content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        ordered = sorted(self.worlds, key=lambda item: item.world_id)
        return {
            "schema_version": WORLD_SCHEMA_VERSION,
            "source_episode_set_sha256": self.source_episode_set_sha256,
            "generation_config_sha256": self.generation_config_sha256,
            "worlds": [item.to_payload() for item in ordered],
            "evidence_classification": self.evidence_classification,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["world_set_sha256"] = self.world_set_sha256
        return payload


def _validate_source_episodes(
    episodes: Sequence[Episode],
    *,
    config: WorldGenerationConfig,
) -> tuple[Episode, ...]:
    if any(not isinstance(item, Episode) for item in episodes):
        raise MarketWorldError("source episodes contain an invalid item")
    ordered = tuple(sorted(episodes, key=lambda item: item.episode_id))
    if not ordered:
        raise MarketWorldError("source episodes are missing")
    if len(ordered) > MAX_SOURCE_EPISODES:
        raise MarketWorldError("source episode count exceeds the fixed bound")
    ids = tuple(item.episode_id for item in ordered)
    if len(ids) != len(set(ids)):
        raise MarketWorldError("source episode IDs are duplicated")
    if any(item.split == "holdout" for item in ordered):
        raise MarketWorldError("holdout episodes are forbidden in world generation")
    if {item.split for item in ordered} != {"train", "validation"}:
        raise MarketWorldError("source episodes must cover train and validation")

    for episode in ordered:
        if len(episode.bars) > MAX_BARS_PER_EPISODE:
            raise MarketWorldError("source episode bar count exceeds the fixed bound")
        last = episode.bars[-1].observed_at_utc
        if last > config.as_of_utc:
            raise MarketWorldError("source episode contains future-available bars")
        if config.as_of_utc - last > config.maximum_source_age:
            raise MarketWorldError("source episode is stale at the declared cutoff")
        for prior, current in zip(episode.bars, episode.bars[1:]):
            if current.observed_at_utc - prior.observed_at_utc > (
                config.maximum_source_gap
            ):
                raise MarketWorldError("source episode has a stale or missing bar gap")
    return ordered


def _world_perturbation(
    config: WorldGenerationConfig,
    *,
    source_episode_set_sha256: str,
    world_index: int,
) -> WorldPerturbation:
    material = (
        WORLD_SCHEMA_VERSION,
        config.seed,
        source_episode_set_sha256,
        world_index,
    )
    volatility_width = (
        config.maximum_volatility_multiplier_bps
        - config.minimum_volatility_multiplier_bps
    )
    volatility = config.minimum_volatility_multiplier_bps
    if volatility_width:
        volatility += _hash_integer(*material, "volatility") % (
            volatility_width + 1
        )
    cost_multiplier = 10_000
    if config.maximum_cost_stress_bps:
        cost_multiplier += _hash_integer(*material, "cost") % (
            config.maximum_cost_stress_bps + 1
        )
    return WorldPerturbation(
        volatility_multiplier_bps=volatility,
        regime_drift_bps_per_bar=_signed_bps(
            config.maximum_regime_drift_bps_per_bar,
            *material,
            "regime",
        ),
        return_jitter_bps=config.return_jitter_bps,
        volume_jitter_bps=config.volume_jitter_bps,
        gap_probability_bps=config.gap_probability_bps,
        maximum_gap_bps=config.maximum_gap_bps,
        shock_probability_bps=config.shock_probability_bps,
        maximum_shock_bps=config.maximum_shock_bps,
        cost_multiplier_bps=cost_multiplier,
    )


def _varied_cost_schedule(
    base: TradingCostSchedule,
    *,
    perturbation: WorldPerturbation,
    world_index: int,
) -> TradingCostSchedule:
    multiplier = perturbation.cost_multiplier_bps
    version_material = content_sha256(
        {
            "base": _canonical_cost_schedule(base),
            "multiplier_bps": multiplier,
            "world_index": world_index,
        }
    )
    return TradingCostSchedule(
        version=f"WORLD_COST_V1_{version_material[:16].upper()}",
        commission_bps_per_side=min(
            10_000,
            _scale_integer(
                base.commission_bps_per_side,
                multiplier,
            ),
        ),
        commission_minimum_cents_per_order=_scale_integer(
            base.commission_minimum_cents_per_order,
            multiplier,
        ),
        spread_slippage_bps_per_side=min(
            10_000,
            _scale_integer(
                base.spread_slippage_bps_per_side,
                multiplier,
            ),
        ),
        sell_regulatory_micros_per_dollar=_scale_integer(
            base.sell_regulatory_micros_per_dollar,
            multiplier,
        ),
        taf_micros_per_share=_scale_integer(
            base.taf_micros_per_share,
            multiplier,
        ),
        taf_cap_cents_per_order=_scale_integer(
            base.taf_cap_cents_per_order,
            multiplier,
        ),
        cat_micros_per_share=_scale_integer(
            base.cat_micros_per_share,
            multiplier,
        ),
        cat_cap_cents_per_order=(
            None
            if base.cat_cap_cents_per_order is None
            else _scale_integer(base.cat_cap_cents_per_order, multiplier)
        ),
        operating_cost_allocation_cents_per_round_trip=_scale_integer(
            base.operating_cost_allocation_cents_per_round_trip,
            multiplier,
        ),
    )


def _perturb_episode(
    source: Episode,
    *,
    world_index: int,
    world_seed: int,
    perturbation: WorldPerturbation,
) -> Episode:
    bars: list[Bar] = []
    prior_source_close: Decimal | None = None
    prior_world_close: Decimal | None = None
    for bar_index, source_bar in enumerate(source.bars):
        material = (
            WORLD_SCHEMA_VERSION,
            world_seed,
            world_index,
            source.episode_sha256,
            bar_index,
        )
        source_open = Decimal(str(source_bar.open))
        source_high = Decimal(str(source_bar.high))
        source_low = Decimal(str(source_bar.low))
        source_close = Decimal(str(source_bar.close))

        if prior_source_close is None:
            source_return = (source_close / source_open) - Decimal(1)
            world_open = source_open
        else:
            source_return = (source_close / prior_source_close) - Decimal(1)
            assert prior_world_close is not None
            gap_bps = 0
            if _event_occurs(
                perturbation.gap_probability_bps,
                *material,
                "gap-event",
            ):
                gap_bps = _signed_bps(
                    perturbation.maximum_gap_bps,
                    *material,
                    "gap-size",
                )
            world_open = prior_world_close * (
                Decimal(1) + (Decimal(gap_bps) / _BPS)
            )

        source_return_bps = _round_decimal_to_int(source_return * _BPS)
        return_bps = _scale_integer(
            source_return_bps,
            perturbation.volatility_multiplier_bps,
        )
        return_bps += perturbation.regime_drift_bps_per_bar
        return_bps += _signed_bps(
            perturbation.return_jitter_bps,
            *material,
            "return-jitter",
        )
        if _event_occurs(
            perturbation.shock_probability_bps,
            *material,
            "shock-event",
        ):
            return_bps += _signed_bps(
                perturbation.maximum_shock_bps,
                *material,
                "shock-size",
            )
        return_bps = max(-9_500, return_bps)
        world_close = world_open * (
            Decimal(1) + (Decimal(return_bps) / _BPS)
        )

        source_body_high = max(source_open, source_close)
        source_body_low = min(source_open, source_close)
        upper_wick = max(Decimal(0), (source_high / source_body_high) - Decimal(1))
        lower_wick = max(Decimal(0), Decimal(1) - (source_low / source_body_low))
        volatility = Decimal(perturbation.volatility_multiplier_bps) / _BPS
        world_body_high = max(world_open, world_close)
        world_body_low = min(world_open, world_close)
        world_high = world_body_high * (Decimal(1) + (upper_wick * volatility))
        world_low = world_body_low * (Decimal(1) - (lower_wick * volatility))
        if world_low <= 0:
            world_low = world_body_low * Decimal("0.01")

        volume_multiplier = 10_000 + _signed_bps(
            perturbation.volume_jitter_bps,
            *material,
            "volume-jitter",
        )
        volume = max(0, _scale_integer(source_bar.volume, volume_multiplier))
        bars.append(
            Bar(
                observed_at_utc=source_bar.observed_at_utc,
                open=_price(world_open),
                high=_price(max(world_high, world_open, world_close)),
                low=_price(min(world_low, world_open, world_close)),
                close=_price(world_close),
                volume=volume,
            )
        )
        prior_source_close = source_close
        prior_world_close = Decimal(str(bars[-1].close))

    episode_material = {
        "source_episode_sha256": source.episode_sha256,
        "world_index": world_index,
        "world_seed": world_seed,
        "perturbation_sha256": perturbation.perturbation_sha256,
    }
    return Episode(
        episode_id=f"mw-{content_sha256(episode_material)[:24]}",
        split=source.split,
        bars=tuple(bars),
    )


def build_market_worlds(
    episodes: Sequence[Episode],
    *,
    config: WorldGenerationConfig,
    base_cost_schedule: TradingCostSchedule | None = None,
) -> MarketWorldSet:
    """Build a deterministic set of content-addressed train/validation worlds."""

    if not isinstance(config, WorldGenerationConfig):
        raise MarketWorldError("config must be WorldGenerationConfig")
    base_cost = base_cost_schedule or TradingCostSchedule()
    if not isinstance(base_cost, TradingCostSchedule):
        raise MarketWorldError("base_cost_schedule must be TradingCostSchedule")
    source_episodes = _validate_source_episodes(episodes, config=config)
    source_episode_set_sha256 = content_sha256(
        [item.to_payload() for item in source_episodes]
    )
    generation_config_sha256 = content_sha256(
        {
            "config": config.to_payload(),
            "base_cost_schedule": _canonical_cost_schedule(base_cost),
        }
    )
    worlds: list[MarketWorld] = []
    for world_index in range(config.world_count):
        world_seed = _hash_integer(
            WORLD_SCHEMA_VERSION,
            config.seed,
            source_episode_set_sha256,
            generation_config_sha256,
            world_index,
        ) % (2**63)
        perturbation = _world_perturbation(
            config,
            source_episode_set_sha256=source_episode_set_sha256,
            world_index=world_index,
        )
        world_episodes = tuple(
            sorted(
                (
                    _perturb_episode(
                        item,
                        world_index=world_index,
                        world_seed=world_seed,
                        perturbation=perturbation,
                    )
                    for item in source_episodes
                ),
                key=lambda item: item.episode_id,
            )
        )
        cost_schedule = _varied_cost_schedule(
            base_cost,
            perturbation=perturbation,
            world_index=world_index,
        )
        material = {
            "schema_version": WORLD_SCHEMA_VERSION,
            "world_index": world_index,
            "world_seed": world_seed,
            "source_episode_set_sha256": source_episode_set_sha256,
            "perturbation": perturbation.to_payload(),
            "perturbation_sha256": perturbation.perturbation_sha256,
            "cost_schedule": _canonical_cost_schedule(cost_schedule),
            "episodes": [item.to_payload() for item in world_episodes],
            "evidence_classification": WORLD_EVIDENCE_CLASSIFICATION,
            "broker_clients_constructed": 0,
            "network_calls": 0,
            "environment_reads": 0,
            "source_writes": 0,
            "github_writes": 0,
        }
        world_sha256 = content_sha256(material)
        worlds.append(
            MarketWorld(
                world_id=f"world-{world_sha256[:20]}",
                world_index=world_index,
                world_seed=world_seed,
                source_episode_set_sha256=source_episode_set_sha256,
                perturbation=perturbation,
                cost_schedule=cost_schedule,
                episodes=world_episodes,
                world_sha256=world_sha256,
            )
        )
    ordered_worlds = tuple(sorted(worlds, key=lambda item: item.world_id))
    set_material = {
        "schema_version": WORLD_SCHEMA_VERSION,
        "source_episode_set_sha256": source_episode_set_sha256,
        "generation_config_sha256": generation_config_sha256,
        "worlds": [item.to_payload() for item in ordered_worlds],
        "evidence_classification": WORLD_EVIDENCE_CLASSIFICATION,
    }
    return MarketWorldSet(
        source_episode_set_sha256=source_episode_set_sha256,
        generation_config_sha256=generation_config_sha256,
        worlds=ordered_worlds,
        world_set_sha256=content_sha256(set_material),
    )


__all__ = [
    "MAX_BARS_PER_EPISODE",
    "MAX_SOURCE_EPISODES",
    "MAX_WORLD_COUNT",
    "MarketWorld",
    "MarketWorldError",
    "MarketWorldSet",
    "PERTURBATION_CONTRACT",
    "WORLD_EVIDENCE_CLASSIFICATION",
    "WORLD_SCHEMA_VERSION",
    "WorldGenerationConfig",
    "WorldPerturbation",
    "build_market_worlds",
]
