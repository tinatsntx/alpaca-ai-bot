"""Immutable strategy-as-data grammar artifacts for the offline arena.

The grammar deliberately contains no symbol, side, order type, destination,
broker, or source-code field.  It can describe only a long-entry condition,
bounded exit/stop templates, and a sizing hook.  Structural limits and
evaluation budgets live in :mod:`alpaca_bot.evolution.grammar_interpreter`,
not in artifacts produced by the research loop.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import random
import tempfile
from types import MappingProxyType
from typing import Any, Mapping, Sequence, TypeAlias, cast

from .domain import (
    EvolutionContractError,
    MutationEvent,
    StrategyGenome,
    canonical_json,
    content_sha256,
    require_int,
    require_sha256,
)


GRAMMAR_SCHEMA_VERSION = "strategy-grammar-v1"
GRAMMAR_ARTIFACT_KIND = "STRATEGY_GRAMMAR"
GRAMMAR_INTERPRETER_AUTHORITY = "SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1"
GRAMMAR_PAPER_ORDER_AUTHORITY = "NONE"
GRAMMAR_LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"

_NUMERIC_NODES = frozenset(
    {
        "BAR_VALUE",
        "OPENING_RANGE_HIGH",
        "OPENING_RANGE_LOW",
        "ROLLING_MEAN",
        "ROLLING_HIGH",
        "ROLLING_LOW",
        "BPS_OFFSET",
        "RATIO_BPS",
        "CONSTANT",
    }
)
_BOOLEAN_NODES = frozenset({"COMPARE", "ALL", "ANY", "NOT"})
_BAR_FIELDS = frozenset({"open", "high", "low", "close", "volume"})
_COMPARISONS = frozenset({"GT", "GTE", "LT", "LTE", "EQ"})


class GrammarArtifactError(EvolutionContractError):
    """A grammar document violated its exact data-only schema."""


def _strict_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise GrammarArtifactError("grammar JSON contains a duplicate key")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise GrammarArtifactError(f"grammar JSON contains non-finite value {value}")


def strict_json_object(raw: bytes, *, description: str) -> dict[str, object]:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_strict_object,
            parse_constant=_reject_constant,
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise GrammarArtifactError(f"{description} is not strict UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise GrammarArtifactError(f"{description} must be a JSON object")
    return cast(dict[str, object], value)


def _freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return MappingProxyType(
            {str(key): _freeze(item) for key, item in value.items()}
        )
    if isinstance(value, list | tuple):
        return tuple(_freeze(item) for item in value)
    return value


def _thaw(value: object) -> object:
    if isinstance(value, Mapping):
        return {str(key): _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


def _exact_keys(value: Mapping[str, object], expected: set[str], name: str) -> None:
    if set(value) != expected:
        raise GrammarArtifactError(f"{name} schema is not exact")


def _integer(value: object, name: str) -> int:
    try:
        return require_int(value, field=name)
    except EvolutionContractError as exc:
        raise GrammarArtifactError(str(exc)) from exc


def _numeric_node(value: object) -> None:
    if not isinstance(value, Mapping):
        raise GrammarArtifactError("numeric grammar node must be an object")
    node = value.get("node")
    if node not in _NUMERIC_NODES:
        raise GrammarArtifactError("numeric grammar node is unsupported")
    if node == "BAR_VALUE":
        _exact_keys(value, {"node", "field", "lag"}, "BAR_VALUE")
        if value.get("field") not in _BAR_FIELDS or _integer(value.get("lag"), "lag") < 0:
            raise GrammarArtifactError("BAR_VALUE fields are invalid")
    elif node in {"OPENING_RANGE_HIGH", "OPENING_RANGE_LOW"}:
        _exact_keys(value, {"node", "bars"}, str(node))
        if _integer(value.get("bars"), "opening range bars") < 1:
            raise GrammarArtifactError("opening range bars must be positive")
    elif node in {"ROLLING_MEAN", "ROLLING_HIGH", "ROLLING_LOW"}:
        _exact_keys(value, {"node", "field", "window", "lag"}, str(node))
        if value.get("field") not in _BAR_FIELDS:
            raise GrammarArtifactError("rolling feature field is invalid")
        if _integer(value.get("window"), "rolling window") < 1:
            raise GrammarArtifactError("rolling window must be positive")
        if _integer(value.get("lag"), "rolling lag") < 0:
            raise GrammarArtifactError("rolling lag cannot be negative")
    elif node == "BPS_OFFSET":
        _exact_keys(value, {"node", "value", "bps"}, "BPS_OFFSET")
        _integer(value.get("bps"), "basis-point offset")
        _numeric_node(value.get("value"))
    elif node == "RATIO_BPS":
        _exact_keys(value, {"node", "numerator", "denominator"}, "RATIO_BPS")
        _numeric_node(value.get("numerator"))
        _numeric_node(value.get("denominator"))
    else:
        _exact_keys(value, {"node", "value_micros"}, "CONSTANT")
        _integer(value.get("value_micros"), "constant value_micros")


def _boolean_node(value: object) -> None:
    if not isinstance(value, Mapping):
        raise GrammarArtifactError("boolean grammar node must be an object")
    node = value.get("node")
    if node not in _BOOLEAN_NODES:
        raise GrammarArtifactError("boolean grammar node is unsupported")
    if node == "COMPARE":
        _exact_keys(value, {"node", "operator", "left", "right"}, "COMPARE")
        if value.get("operator") not in _COMPARISONS:
            raise GrammarArtifactError("comparison operator is unsupported")
        _numeric_node(value.get("left"))
        _numeric_node(value.get("right"))
    elif node in {"ALL", "ANY"}:
        _exact_keys(value, {"node", "children"}, str(node))
        children = value.get("children")
        if not isinstance(children, list | tuple) or not children:
            raise GrammarArtifactError("logic children must be a nonempty array")
        for child in children:
            _boolean_node(child)
    else:
        _exact_keys(value, {"node", "child"}, "NOT")
        _boolean_node(value.get("child"))


def _validate_grammar_schema(grammar: Mapping[str, object]) -> None:
    _exact_keys(grammar, {"entry", "exit", "stop", "sizing"}, "grammar")
    entry = grammar.get("entry")
    exit_template = grammar.get("exit")
    stop = grammar.get("stop")
    sizing = grammar.get("sizing")
    if not all(isinstance(item, Mapping) for item in (entry, exit_template, stop, sizing)):
        raise GrammarArtifactError("grammar templates must be objects")
    entry = cast(Mapping[str, object], entry)
    exit_template = cast(Mapping[str, object], exit_template)
    stop = cast(Mapping[str, object], stop)
    sizing = cast(Mapping[str, object], sizing)
    _exact_keys(entry, {"template", "warmup_bars", "condition"}, "entry")
    if entry.get("template") != "CONDITION_ON_CLOSED_BAR":
        raise GrammarArtifactError("entry template is unsupported")
    _integer(entry.get("warmup_bars"), "entry warmup_bars")
    _boolean_node(entry.get("condition"))
    _exact_keys(
        exit_template,
        {"template", "target_bps", "max_hold_bars", "cooldown_bars"},
        "exit",
    )
    if exit_template.get("template") != "FIXED_TARGET_MAX_HOLD":
        raise GrammarArtifactError("exit template is unsupported")
    for key in ("target_bps", "max_hold_bars", "cooldown_bars"):
        _integer(exit_template.get(key), f"exit {key}")
    _exact_keys(stop, {"template", "distance_bps"}, "stop")
    if stop.get("template") != "FIXED_BPS":
        raise GrammarArtifactError("stop template is unsupported")
    _integer(stop.get("distance_bps"), "stop distance_bps")
    _exact_keys(
        sizing,
        {"hook", "risk_fraction_bps", "leverage_bps"},
        "sizing",
    )
    if sizing.get("hook") != "RISK_FRACTION_WITH_LEVERAGE_CAP":
        raise GrammarArtifactError("sizing hook is unsupported")
    _integer(sizing.get("risk_fraction_bps"), "sizing risk_fraction_bps")
    _integer(sizing.get("leverage_bps"), "sizing leverage_bps")


@dataclass(frozen=True, slots=True)
class StrategyGrammarArtifact:
    """Schema-versioned immutable strategy data with a self-verifying hash."""

    grammar: Mapping[str, object]
    schema_version: str = GRAMMAR_SCHEMA_VERSION
    artifact_kind: str = GRAMMAR_ARTIFACT_KIND

    def __post_init__(self) -> None:
        if self.schema_version != GRAMMAR_SCHEMA_VERSION:
            raise GrammarArtifactError("unsupported grammar schema_version")
        if self.artifact_kind != GRAMMAR_ARTIFACT_KIND:
            raise GrammarArtifactError("grammar artifact_kind is invalid")
        if not isinstance(self.grammar, Mapping):
            raise GrammarArtifactError("grammar must be an object")
        material = cast(dict[str, object], _thaw(self.grammar))
        _validate_grammar_schema(material)
        object.__setattr__(self, "grammar", cast(Mapping[str, object], _freeze(material)))

    @property
    def grammar_sha256(self) -> str:
        return content_sha256(self.semantic_payload())

    @property
    def artifact_id(self) -> str:
        return f"grammar-{self.grammar_sha256[:20]}"

    @property
    def artifact_content_sha256(self) -> str:
        return content_sha256(self.payload_without_integrity())

    def semantic_payload(self) -> dict[str, object]:
        return cast(dict[str, object], _thaw(self.grammar))

    def payload_without_integrity(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "artifact_kind": self.artifact_kind,
            "artifact_id": self.artifact_id,
            "grammar": self.semantic_payload(),
            "authority": {
                "interpreter": GRAMMAR_INTERPRETER_AUTHORITY,
                "paper_order_authority": GRAMMAR_PAPER_ORDER_AUTHORITY,
                "live_money_authority": GRAMMAR_LIVE_MONEY_AUTHORITY,
                "runtime_source_authority": "NONE",
                "adaptive_authority": "ARENA_ENTRY_ONLY",
                "long_only": True,
                "no_trade_fallback": "NO_TRADE",
            },
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_integrity()
        digest = content_sha256(payload)
        payload["integrity"] = {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": digest,
            "content_address": f"sha256:{digest}",
        }
        return payload

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> StrategyGrammarArtifact:
        expected = {
            "schema_version",
            "artifact_kind",
            "artifact_id",
            "grammar",
            "authority",
            "integrity",
        }
        _exact_keys(payload, expected, "grammar artifact")
        grammar = payload.get("grammar")
        if not isinstance(grammar, Mapping):
            raise GrammarArtifactError("grammar artifact payload is invalid")
        artifact = cls(
            grammar=cast(Mapping[str, object], grammar),
            schema_version=str(payload.get("schema_version")),
            artifact_kind=str(payload.get("artifact_kind")),
        )
        if artifact.to_payload() != dict(payload):
            raise GrammarArtifactError("grammar artifact identity or integrity differs")
        return artifact


@dataclass(frozen=True, slots=True)
class GrammarGenome:
    artifact: StrategyGrammarArtifact

    def __post_init__(self) -> None:
        if not isinstance(self.artifact, StrategyGrammarArtifact):
            raise GrammarArtifactError("grammar genome requires a grammar artifact")

    @property
    def genome_id(self) -> str:
        return self.artifact.artifact_id

    @property
    def schema_version(self) -> str:
        return self.artifact.schema_version

    def to_payload(self) -> dict[str, object]:
        return self.artifact.to_payload()

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> GrammarGenome:
        return cls(StrategyGrammarArtifact.from_payload(payload))


ArenaGenome: TypeAlias = StrategyGenome | GrammarGenome


def is_arena_genome(value: object) -> bool:
    return isinstance(value, StrategyGenome | GrammarGenome)


@dataclass(frozen=True, slots=True)
class GrammarSearchPrior:
    """Bounded operator weights derived only from verified attribution fields."""

    tune_entry_weight: int = 10_000
    compose_filter_weight: int = 5_000
    mutate_exit_weight: int = 5_000
    mutate_stop_weight: int = 5_000
    mutate_sizing_weight: int = 2_500
    source_report_sha256s: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        for name in (
            "tune_entry_weight",
            "compose_filter_weight",
            "mutate_exit_weight",
            "mutate_stop_weight",
            "mutate_sizing_weight",
        ):
            value = _integer(getattr(self, name), name)
            if not 1 <= value <= 10_000:
                raise GrammarArtifactError("grammar search weights must be in [1, 10000]")
        if (
            not isinstance(self.source_report_sha256s, tuple)
            or tuple(sorted(set(self.source_report_sha256s)))
            != self.source_report_sha256s
        ):
            raise GrammarArtifactError("search-prior report hashes must be sorted and unique")
        for digest in self.source_report_sha256s:
            require_sha256(digest, field="source_report_sha256")

    def to_payload(self) -> dict[str, object]:
        return {
            "schema_version": "grammar-search-prior-v1",
            "operator_weights": {
                "tune_entry": self.tune_entry_weight,
                "compose_filter": self.compose_filter_weight,
                "mutate_exit": self.mutate_exit_weight,
                "mutate_stop": self.mutate_stop_weight,
                "mutate_sizing": self.mutate_sizing_weight,
            },
            "source_report_sha256s": list(self.source_report_sha256s),
            "authority": "BOUNDED_GRAMMAR_MUTATION_PRIOR_ONLY",
        }


def grammar_from_strategy_genome(genome: StrategyGenome) -> GrammarGenome:
    """Translate the registered breakout parameter genome without timing drift."""

    if not isinstance(genome, StrategyGenome):
        raise GrammarArtifactError("source genome must be StrategyGenome")
    if genome.entry_style != "breakout":
        raise GrammarArtifactError("the v1 grammar translator supports breakout entries only")
    grammar = {
        "entry": {
            "template": "CONDITION_ON_CLOSED_BAR",
            "warmup_bars": genome.opening_range_bars,
            "condition": {
                "node": "COMPARE",
                "operator": "GTE",
                "left": {"node": "BAR_VALUE", "field": "close", "lag": 0},
                "right": {
                    "node": "BPS_OFFSET",
                    "value": {
                        "node": "OPENING_RANGE_HIGH",
                        "bars": genome.opening_range_bars,
                    },
                    "bps": genome.breakout_buffer_bps,
                },
            },
        },
        "exit": {
            "template": "FIXED_TARGET_MAX_HOLD",
            "target_bps": genome.take_profit_bps,
            "max_hold_bars": genome.max_hold_bars,
            "cooldown_bars": genome.cooldown_bars,
        },
        "stop": {
            "template": "FIXED_BPS",
            "distance_bps": genome.stop_loss_bps,
        },
        "sizing": {
            "hook": "RISK_FRACTION_WITH_LEVERAGE_CAP",
            "risk_fraction_bps": genome.risk_fraction_bps,
            "leverage_bps": genome.leverage_bps,
        },
    }
    return GrammarGenome(StrategyGrammarArtifact(grammar=grammar))


def default_grammar_genome() -> GrammarGenome:
    return grammar_from_strategy_genome(StrategyGenome())


def _bounded_step(
    before: int,
    *,
    lower: int,
    upper: int,
    steps: Sequence[int],
    rng: random.Random,
) -> int:
    choices = sorted(
        {
            min(upper, max(lower, before + step))
            for step in steps
            if min(upper, max(lower, before + step)) != before
        }
    )
    if not choices:
        raise GrammarArtifactError("grammar mutation has no bounded alternative")
    return rng.choice(choices)


def _find_bps_offset(value: object) -> dict[str, object] | None:
    if isinstance(value, dict):
        if value.get("node") == "BPS_OFFSET":
            return value
        for child in value.values():
            found = _find_bps_offset(child)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _find_bps_offset(child)
            if found is not None:
                return found
    return None


def mutate_grammar_genome(
    parent: GrammarGenome,
    *,
    rng: random.Random,
    search_prior: GrammarSearchPrior | None = None,
) -> tuple[GrammarGenome, tuple[MutationEvent, ...]]:
    """Apply one sealed bounded mutation, including safe condition composition."""

    if not isinstance(parent, GrammarGenome):
        raise GrammarArtifactError("grammar mutation requires a GrammarGenome")
    if not isinstance(rng, random.Random):
        raise GrammarArtifactError("grammar mutation requires an injected RNG")
    prior = search_prior or GrammarSearchPrior()
    operators = (
        "tune-entry",
        "compose-filter",
        "mutate-exit",
        "mutate-stop",
        "mutate-sizing",
    )
    weights = (
        prior.tune_entry_weight,
        prior.compose_filter_weight,
        prior.mutate_exit_weight,
        prior.mutate_stop_weight,
        prior.mutate_sizing_weight,
    )
    grammar = deepcopy(parent.artifact.semantic_payload())
    before = deepcopy(grammar)
    operator = rng.choices(operators, weights=weights, k=1)[0]
    entry = cast(dict[str, object], grammar["entry"])
    exit_template = cast(dict[str, object], grammar["exit"])
    stop = cast(dict[str, object], grammar["stop"])
    sizing = cast(dict[str, object], grammar["sizing"])
    if operator == "tune-entry":
        offset = _find_bps_offset(entry["condition"])
        if offset is None:
            entry["warmup_bars"] = _bounded_step(
                int(entry["warmup_bars"]),
                lower=2,
                upper=60,
                steps=(-5, -2, -1, 1, 2, 5),
                rng=rng,
            )
        else:
            offset["bps"] = _bounded_step(
                int(offset["bps"]),
                lower=-500,
                upper=500,
                steps=(-25, -10, -5, 5, 10, 25),
                rng=rng,
            )
    elif operator == "compose-filter":
        filter_node: dict[str, object] = {
            "node": "COMPARE",
            "operator": "GTE",
            "left": {"node": "BAR_VALUE", "field": "close", "lag": 0},
            "right": {
                "node": "ROLLING_MEAN",
                "field": "close",
                "window": rng.choice((3, 5, 8, 13, 21)),
                "lag": 0,
            },
        }
        entry["condition"] = {
            "node": rng.choice(("ALL", "ANY")),
            "children": [entry["condition"], filter_node],
        }
    elif operator == "mutate-exit":
        field_name = rng.choice(("target_bps", "max_hold_bars", "cooldown_bars"))
        bounds = {
            "target_bps": (10, 10_000, (-500, -250, -100, 100, 250, 500)),
            "max_hold_bars": (1, 200, (-10, -5, -2, 2, 5, 10)),
            "cooldown_bars": (0, 100, (-5, -2, -1, 1, 2, 5)),
        }
        lower, upper, steps = bounds[field_name]
        exit_template[field_name] = _bounded_step(
            int(exit_template[field_name]),
            lower=lower,
            upper=upper,
            steps=steps,
            rng=rng,
        )
    elif operator == "mutate-stop":
        stop["distance_bps"] = _bounded_step(
            int(stop["distance_bps"]),
            lower=10,
            upper=5_000,
            steps=(-250, -100, -50, 50, 100, 250),
            rng=rng,
        )
    else:
        field_name = rng.choice(("risk_fraction_bps", "leverage_bps"))
        bounds = {
            "risk_fraction_bps": (1, 10_000, (-1_000, -500, -100, 100, 500, 1_000)),
            "leverage_bps": (10_000, 40_000, (-10_000, -5_000, 5_000, 10_000)),
        }
        lower, upper, steps = bounds[field_name]
        sizing[field_name] = _bounded_step(
            int(sizing[field_name]),
            lower=lower,
            upper=upper,
            steps=steps,
            rng=rng,
        )
    child = GrammarGenome(StrategyGrammarArtifact(grammar=grammar))
    from .grammar_interpreter import SealedGrammarInterpreter

    try:
        SealedGrammarInterpreter().compile(child)
    except EvolutionContractError:
        if operator != "compose-filter":
            raise
        # A composition at the sealed depth/complexity cap falls back to a
        # threshold mutation; the artifact never controls its own limits.
        grammar = before
        entry = cast(dict[str, object], grammar["entry"])
        offset = _find_bps_offset(entry["condition"])
        if offset is None:
            raise
        offset["bps"] = _bounded_step(
            int(offset["bps"]),
            lower=-500,
            upper=500,
            steps=(-25, -10, -5, 5, 10, 25),
            rng=rng,
        )
        operator = "tune-entry"
        child = GrammarGenome(StrategyGrammarArtifact(grammar=grammar))
        SealedGrammarInterpreter().compile(child)
    if child.genome_id == parent.genome_id:
        raise GrammarArtifactError("grammar mutation produced an unchanged genome")
    return (
        child,
        (
            MutationEvent(
                field="grammar",
                before=before,
                after=child.artifact.semantic_payload(),
                operator=operator,
            ),
        ),
    )


def grammar_distance_bps(first: GrammarGenome, second: GrammarGenome) -> int:
    if first.genome_id == second.genome_id:
        return 0

    def flatten(value: object, prefix: str = "") -> dict[str, str]:
        result: dict[str, str] = {}
        if isinstance(value, Mapping):
            for key, item in sorted(value.items()):
                result.update(flatten(item, f"{prefix}/{key}"))
        elif isinstance(value, list | tuple):
            for index, item in enumerate(value):
                result.update(flatten(item, f"{prefix}/{index}"))
        else:
            result[prefix] = canonical_json(value)
        return result

    left = flatten(first.artifact.semantic_payload())
    right = flatten(second.artifact.semantic_payload())
    keys = set(left) | set(right)
    differences = sum(1 for key in keys if left.get(key) != right.get(key))
    return max(1, min(10_000, round(differences * 10_000 / max(1, len(keys)))))


def canonical_artifact_bytes(artifact: StrategyGrammarArtifact) -> bytes:
    return (canonical_json(artifact.to_payload()) + "\n").encode("ascii")


def publish_grammar_artifact(root: Path, artifact: StrategyGrammarArtifact) -> Path:
    if not isinstance(artifact, StrategyGrammarArtifact):
        raise GrammarArtifactError("only grammar artifacts may enter the proposal inbox")
    destination_root = Path(root).resolve()
    destination_root.mkdir(parents=True, exist_ok=True)
    if destination_root.is_symlink() or not destination_root.is_dir():
        raise GrammarArtifactError("grammar artifact root is unsafe")
    raw = canonical_artifact_bytes(artifact)
    digest = hashlib.sha256(raw).hexdigest()
    destination = destination_root / f"{digest}.json"
    if destination.exists():
        if destination.is_file() and not destination.is_symlink() and destination.read_bytes() == raw:
            return destination
        raise GrammarArtifactError("immutable grammar artifact conflicts")
    descriptor, temporary_name = tempfile.mkstemp(
        dir=destination_root,
        prefix=f".{digest}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if destination.read_bytes() != raw:
                raise GrammarArtifactError("immutable grammar artifact conflicts") from None
        return destination
    finally:
        temporary.unlink(missing_ok=True)


def load_grammar_artifact(path: Path) -> GrammarGenome:
    candidate = Path(path)
    if candidate.is_symlink() or not candidate.is_file():
        raise GrammarArtifactError("grammar artifact is unavailable or unsafe")
    raw = candidate.read_bytes()
    if not raw:
        raise GrammarArtifactError("grammar artifact is empty")
    if candidate.stem != hashlib.sha256(raw).hexdigest():
        raise GrammarArtifactError("grammar artifact filename is not content-addressed")
    document = strict_json_object(raw, description="grammar artifact")
    artifact = StrategyGrammarArtifact.from_payload(document)
    if raw != canonical_artifact_bytes(artifact):
        raise GrammarArtifactError("grammar artifact is not canonical JSON")
    return GrammarGenome(artifact)


__all__ = [
    "ArenaGenome",
    "GRAMMAR_ARTIFACT_KIND",
    "GRAMMAR_INTERPRETER_AUTHORITY",
    "GRAMMAR_LIVE_MONEY_AUTHORITY",
    "GRAMMAR_PAPER_ORDER_AUTHORITY",
    "GRAMMAR_SCHEMA_VERSION",
    "GrammarArtifactError",
    "GrammarGenome",
    "GrammarSearchPrior",
    "StrategyGrammarArtifact",
    "canonical_artifact_bytes",
    "default_grammar_genome",
    "grammar_distance_bps",
    "grammar_from_strategy_genome",
    "is_arena_genome",
    "load_grammar_artifact",
    "mutate_grammar_genome",
    "publish_grammar_artifact",
    "strict_json_object",
]
