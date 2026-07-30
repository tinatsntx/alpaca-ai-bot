from __future__ import annotations

from dataclasses import replace
import random

from .domain import EvolutionContractError, MutationEvent, StrategyGenome


_BOUNDS: dict[str, tuple[int, int]] = {
    "opening_range_bars": (2, 60),
    "breakout_buffer_bps": (0, 500),
    "retest_tolerance_bps": (0, 500),
    "stop_loss_bps": (10, 5_000),
    "take_profit_bps": (10, 10_000),
    "max_hold_bars": (1, 200),
    "cooldown_bars": (0, 100),
    "risk_fraction_bps": (1, 10_000),
    "leverage_bps": (10_000, 40_000),
}

_STEPS: dict[str, tuple[int, ...]] = {
    "opening_range_bars": (-5, -2, -1, 1, 2, 5),
    "breakout_buffer_bps": (-25, -10, -5, 5, 10, 25),
    "retest_tolerance_bps": (-25, -10, -5, 5, 10, 25),
    "stop_loss_bps": (-250, -100, -50, 50, 100, 250),
    "take_profit_bps": (-500, -250, -100, 100, 250, 500),
    "max_hold_bars": (-10, -5, -2, 2, 5, 10),
    "cooldown_bars": (-5, -2, -1, 1, 2, 5),
    "risk_fraction_bps": (-1_000, -500, -100, 100, 500, 1_000),
    "leverage_bps": (-10_000, -5_000, 5_000, 10_000),
}


def _bounded_change(field: str, before: int, rng: random.Random) -> int:
    lower, upper = _BOUNDS[field]
    choices = {
        min(upper, max(lower, before + delta))
        for delta in _STEPS[field]
    }
    choices.discard(before)
    if not choices:
        raise EvolutionContractError(f"no valid mutation remains for {field}")
    return rng.choice(sorted(choices))


def mutate_genome(
    parent: StrategyGenome,
    *,
    rng: random.Random,
    mutation_count: int | None = None,
) -> tuple[StrategyGenome, tuple[MutationEvent, ...]]:
    count = mutation_count if mutation_count is not None else rng.randint(1, 3)
    if not 1 <= count <= 3:
        raise EvolutionContractError("mutation_count must be between one and three")
    fields = ["entry_style", *_BOUNDS]
    selected = rng.sample(fields, k=count)
    child = parent
    events: list[MutationEvent] = []

    for field in selected:
        before = getattr(child, field)
        if field == "entry_style":
            after = "retest" if before == "breakout" else "breakout"
            operator = "toggle"
        else:
            after = _bounded_change(field, int(before), rng)
            operator = "bounded-step"
        child = replace(child, **{field: after})
        events.append(
            MutationEvent(
                field=field,
                before=before,
                after=after,
                operator=operator,
            )
        )

    if child.genome_id == parent.genome_id:
        raise EvolutionContractError("mutation produced an unchanged genome")
    return child, tuple(events)
