"""Sealed causal interpreter for strategy-grammar data.

Every depth, size, complexity, feature-window, sizing, and evaluation-cost
limit is fixed here.  Grammar artifacts cannot carry or override limits.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence, cast

from .domain import Bar, EvolutionContractError, require_int
from .grammar import GrammarGenome, canonical_artifact_bytes


SEALED_GRAMMAR_INTERPRETER_ID = "sealed-grammar-interpreter-v1"
MAX_GRAMMAR_ARTIFACT_BYTES = 64 * 1024
MAX_GRAMMAR_DEPTH = 8
MAX_GRAMMAR_NODES = 64
MAX_GRAMMAR_COMPLEXITY = 512
MAX_INDICATOR_WINDOW = 60
MAX_FEATURE_LAG = 60
MAX_EVALUATION_STEPS_PER_EPISODE = 100_000
MAX_WARMUP_BARS = 60
MAX_STOP_LOSS_BPS = 5_000
MAX_TARGET_BPS = 10_000
MAX_HOLD_BARS = 200
MAX_COOLDOWN_BARS = 100
MAX_RISK_FRACTION_BPS = 10_000
MAX_LEVERAGE_BPS = 40_000


class GrammarInterpreterError(EvolutionContractError):
    """The sealed interpreter rejected unsafe or over-budget grammar data."""


@dataclass(slots=True)
class EvaluationBudget:
    remaining_steps: int = MAX_EVALUATION_STEPS_PER_EPISODE

    def __post_init__(self) -> None:
        if (
            type(self.remaining_steps) is not int
            or not 1 <= self.remaining_steps <= MAX_EVALUATION_STEPS_PER_EPISODE
        ):
            raise GrammarInterpreterError("evaluation budget exceeds the sealed cap")

    def charge(self, steps: int = 1) -> None:
        if type(steps) is not int or steps < 1:
            raise GrammarInterpreterError("evaluation charge must be positive")
        self.remaining_steps -= steps
        if self.remaining_steps < 0:
            raise GrammarInterpreterError("grammar evaluation cost budget exceeded")


@dataclass(frozen=True, slots=True)
class CompiledGrammarProgram:
    genome: GrammarGenome
    warmup_bars: int
    stop_loss_bps: int
    take_profit_bps: int
    max_hold_bars: int
    cooldown_bars: int
    risk_fraction_bps: int
    leverage_bps: int
    node_count: int
    maximum_depth: int
    complexity: int
    interpreter_id: str = SEALED_GRAMMAR_INTERPRETER_ID

    def entry_reference_price(
        self,
        bars: Sequence[Bar],
        index: int,
        *,
        budget: EvaluationBudget,
    ) -> float | None:
        if not 0 <= index < len(bars):
            raise GrammarInterpreterError("grammar evaluation index is invalid")
        if index < self.warmup_bars:
            return None
        grammar = self.genome.artifact.semantic_payload()
        entry = grammar["entry"]
        if not isinstance(entry, Mapping):
            raise GrammarInterpreterError("compiled entry template disappeared")
        condition = entry["condition"]
        if _boolean_value(condition, bars, index, budget=budget):
            # A decision is made only after this bar is closed/observed, exactly
            # like the registered arena parameter strategy.
            return bars[index].close
        return None


def _bounded(
    value: object,
    *,
    name: str,
    minimum: int,
    maximum: int,
) -> int:
    try:
        result = require_int(value, field=name)
    except EvolutionContractError as exc:
        raise GrammarInterpreterError(str(exc)) from exc
    if not minimum <= result <= maximum:
        raise GrammarInterpreterError(f"{name} exceeds the sealed interpreter bound")
    return result


def _measure(value: object, *, depth: int = 1) -> tuple[int, int, int]:
    if depth > MAX_GRAMMAR_DEPTH:
        raise GrammarInterpreterError("grammar depth exceeds the sealed cap")
    if not isinstance(value, Mapping):
        raise GrammarInterpreterError("grammar node is not an object")
    node = value.get("node")
    count = 1
    maximum_depth = depth
    complexity = 1
    children: list[object] = []
    if node in {"BPS_OFFSET"}:
        children.append(value["value"])
    elif node == "RATIO_BPS":
        children.extend((value["numerator"], value["denominator"]))
    elif node == "COMPARE":
        children.extend((value["left"], value["right"]))
    elif node in {"ALL", "ANY"}:
        raw_children = value["children"]
        if not isinstance(raw_children, list | tuple):
            raise GrammarInterpreterError("logic children are invalid")
        children.extend(raw_children)
    elif node == "NOT":
        children.append(value["child"])
    if node in {"ROLLING_MEAN", "ROLLING_HIGH", "ROLLING_LOW"}:
        window = _bounded(
            value.get("window"),
            name="indicator window",
            minimum=1,
            maximum=MAX_INDICATOR_WINDOW,
        )
        complexity += window
    elif node in {"OPENING_RANGE_HIGH", "OPENING_RANGE_LOW"}:
        bars = _bounded(
            value.get("bars"),
            name="opening range bars",
            minimum=1,
            maximum=MAX_INDICATOR_WINDOW,
        )
        complexity += bars
    for child in children:
        child_count, child_depth, child_complexity = _measure(child, depth=depth + 1)
        count += child_count
        maximum_depth = max(maximum_depth, child_depth)
        complexity += child_complexity
    if count > MAX_GRAMMAR_NODES:
        raise GrammarInterpreterError("grammar node count exceeds the sealed cap")
    if complexity > MAX_GRAMMAR_COMPLEXITY:
        raise GrammarInterpreterError("grammar complexity exceeds the sealed cap")
    return count, maximum_depth, complexity


class SealedGrammarInterpreter:
    """Compile immutable grammar data into a bounded arena-only program."""

    def compile(self, genome: GrammarGenome) -> CompiledGrammarProgram:
        if not isinstance(genome, GrammarGenome):
            raise GrammarInterpreterError("sealed interpreter requires GrammarGenome")
        if len(canonical_artifact_bytes(genome.artifact)) > MAX_GRAMMAR_ARTIFACT_BYTES:
            raise GrammarInterpreterError("grammar artifact exceeds the sealed byte cap")
        grammar = genome.artifact.semantic_payload()
        entry = grammar["entry"]
        exit_template = grammar["exit"]
        stop = grammar["stop"]
        sizing = grammar["sizing"]
        entry = cast(Mapping[str, object], entry)
        exit_template = cast(Mapping[str, object], exit_template)
        stop = cast(Mapping[str, object], stop)
        sizing = cast(Mapping[str, object], sizing)
        node_count, maximum_depth, complexity = _measure(entry["condition"])
        warmup = _bounded(
            entry.get("warmup_bars"),
            name="warmup_bars",
            minimum=2,
            maximum=MAX_WARMUP_BARS,
        )
        stop_loss = _bounded(
            stop.get("distance_bps"),
            name="stop_loss_bps",
            minimum=10,
            maximum=MAX_STOP_LOSS_BPS,
        )
        target = _bounded(
            exit_template.get("target_bps"),
            name="take_profit_bps",
            minimum=10,
            maximum=MAX_TARGET_BPS,
        )
        hold = _bounded(
            exit_template.get("max_hold_bars"),
            name="max_hold_bars",
            minimum=1,
            maximum=MAX_HOLD_BARS,
        )
        cooldown = _bounded(
            exit_template.get("cooldown_bars"),
            name="cooldown_bars",
            minimum=0,
            maximum=MAX_COOLDOWN_BARS,
        )
        risk = _bounded(
            sizing.get("risk_fraction_bps"),
            name="risk_fraction_bps",
            minimum=1,
            maximum=MAX_RISK_FRACTION_BPS,
        )
        leverage = _bounded(
            sizing.get("leverage_bps"),
            name="leverage_bps",
            minimum=10_000,
            maximum=MAX_LEVERAGE_BPS,
        )
        return CompiledGrammarProgram(
            genome=genome,
            warmup_bars=warmup,
            stop_loss_bps=stop_loss,
            take_profit_bps=target,
            max_hold_bars=hold,
            cooldown_bars=cooldown,
            risk_fraction_bps=risk,
            leverage_bps=leverage,
            node_count=node_count,
            maximum_depth=maximum_depth,
            complexity=complexity,
        )


def _bar_field(bar: Bar, field: object) -> float:
    if field == "volume":
        return float(bar.volume)
    if field not in {"open", "high", "low", "close"}:
        raise GrammarInterpreterError("bar field is unsupported")
    return float(getattr(bar, str(field)))


def _numeric_value(
    node: object,
    bars: Sequence[Bar],
    index: int,
    *,
    budget: EvaluationBudget,
) -> float | None:
    budget.charge()
    if not isinstance(node, Mapping):
        raise GrammarInterpreterError("numeric grammar node is invalid")
    kind = node.get("node")
    if kind == "BAR_VALUE":
        lag = _bounded(node.get("lag"), name="feature lag", minimum=0, maximum=MAX_FEATURE_LAG)
        target = index - lag
        return None if target < 0 else _bar_field(bars[target], node.get("field"))
    if kind in {"OPENING_RANGE_HIGH", "OPENING_RANGE_LOW"}:
        count = _bounded(
            node.get("bars"),
            name="opening range bars",
            minimum=1,
            maximum=MAX_INDICATOR_WINDOW,
        )
        if index < count:
            return None
        budget.charge(count)
        values = bars[:count]
        return (
            max(bar.high for bar in values)
            if kind == "OPENING_RANGE_HIGH"
            else min(bar.low for bar in values)
        )
    if kind in {"ROLLING_MEAN", "ROLLING_HIGH", "ROLLING_LOW"}:
        window = _bounded(
            node.get("window"),
            name="indicator window",
            minimum=1,
            maximum=MAX_INDICATOR_WINDOW,
        )
        lag = _bounded(node.get("lag"), name="feature lag", minimum=0, maximum=MAX_FEATURE_LAG)
        end = index - lag + 1
        start = end - window
        if start < 0 or end <= 0:
            return None
        budget.charge(window)
        values = [_bar_field(bar, node.get("field")) for bar in bars[start:end]]
        if kind == "ROLLING_MEAN":
            return sum(values) / len(values)
        return max(values) if kind == "ROLLING_HIGH" else min(values)
    if kind == "BPS_OFFSET":
        base = _numeric_value(node.get("value"), bars, index, budget=budget)
        if base is None:
            return None
        bps = _bounded(node.get("bps"), name="basis-point offset", minimum=-500, maximum=500)
        return base * (1.0 + bps / 10_000.0)
    if kind == "RATIO_BPS":
        numerator = _numeric_value(node.get("numerator"), bars, index, budget=budget)
        denominator = _numeric_value(node.get("denominator"), bars, index, budget=budget)
        if numerator is None or denominator is None or denominator == 0:
            return None
        return numerator / denominator * 10_000.0
    if kind == "CONSTANT":
        micros = _bounded(
            node.get("value_micros"),
            name="constant value_micros",
            minimum=-1_000_000_000_000,
            maximum=1_000_000_000_000,
        )
        return micros / 1_000_000.0
    raise GrammarInterpreterError("numeric grammar node is unsupported")


def _boolean_value(
    node: object,
    bars: Sequence[Bar],
    index: int,
    *,
    budget: EvaluationBudget,
) -> bool:
    budget.charge()
    if not isinstance(node, Mapping):
        raise GrammarInterpreterError("boolean grammar node is invalid")
    kind = node.get("node")
    if kind == "COMPARE":
        left = _numeric_value(node.get("left"), bars, index, budget=budget)
        right = _numeric_value(node.get("right"), bars, index, budget=budget)
        if left is None or right is None:
            return False
        operator = node.get("operator")
        if operator == "GT":
            return left > right
        if operator == "GTE":
            return left >= right
        if operator == "LT":
            return left < right
        if operator == "LTE":
            return left <= right
        if operator == "EQ":
            return left == right
        raise GrammarInterpreterError("comparison operator is unsupported")
    if kind in {"ALL", "ANY"}:
        children = node.get("children")
        if not isinstance(children, list | tuple) or not children:
            raise GrammarInterpreterError("logic children are invalid")
        if kind == "ALL":
            return all(
                _boolean_value(child, bars, index, budget=budget)
                for child in children
            )
        return any(
            _boolean_value(child, bars, index, budget=budget)
            for child in children
        )
    if kind == "NOT":
        return not _boolean_value(node.get("child"), bars, index, budget=budget)
    raise GrammarInterpreterError("boolean grammar node is unsupported")


__all__ = [
    "CompiledGrammarProgram",
    "EvaluationBudget",
    "GrammarInterpreterError",
    "MAX_COOLDOWN_BARS",
    "MAX_EVALUATION_STEPS_PER_EPISODE",
    "MAX_FEATURE_LAG",
    "MAX_GRAMMAR_ARTIFACT_BYTES",
    "MAX_GRAMMAR_COMPLEXITY",
    "MAX_GRAMMAR_DEPTH",
    "MAX_GRAMMAR_NODES",
    "MAX_HOLD_BARS",
    "MAX_INDICATOR_WINDOW",
    "MAX_LEVERAGE_BPS",
    "MAX_RISK_FRACTION_BPS",
    "MAX_STOP_LOSS_BPS",
    "MAX_TARGET_BPS",
    "MAX_WARMUP_BARS",
    "SEALED_GRAMMAR_INTERPRETER_ID",
    "SealedGrammarInterpreter",
]
