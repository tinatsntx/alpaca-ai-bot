"""Content-addressed, broker-free publication for strategy evaluation bundles.

The runner accepts exactly one immutable input manifest instead of an
unbounded list of command-line paths.  All referenced replay and optional
qualification/parameter-registration documents must be canonical JSON files
whose SHA-256 appears both in the manifest and in the referenced filename.

The module deliberately has no provider, broker, executor, registry, or
promotion imports.  Its only authority is to read offline evidence and publish
an immutable descriptive report retaining ``NO_EDGE_CLAIM`` and
``SHADOW_ONLY``.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import tempfile
from typing import Any, Mapping, Sequence

from .evaluation_bundle import (
    DEFAULT_CRITERIA_PATH,
    DEFAULT_PROTOCOL_PATH,
    EvaluationBundleError,
    ParameterVariantLedgerEvidence,
    QualificationEvidence,
    RegisteredParameterVariant,
    build_evaluation_bundle,
)
from .fixture_io import MAX_FIXTURE_BYTES, LoadedReplay, load_replay_fixture
from .strategy_edge import protocol_document_sha256, validate_protocol_document


UTC = timezone.utc
INPUT_SCHEMA_VERSION = 1
OUTPUT_SCHEMA_VERSION = 1
INPUT_ARTIFACT_TYPE = "alpaca_offline_evaluation_input"
OUTPUT_ARTIFACT_TYPE = "alpaca_offline_evaluation_bundle"
LATEST_POINTER_TYPE = "alpaca_offline_evaluation_latest_pointer"
QUALIFICATION_ARTIFACT_TYPE = "alpaca_evaluation_qualification_evidence"
QUALIFICATION_SCHEMA_VERSION = 2
POPULATION_MANIFEST_ARTIFACT_TYPE = "alpaca_evaluation_population_manifest"
POPULATION_MANIFEST_SCHEMA_VERSION = 2
SPLIT_MANIFEST_ARTIFACT_TYPE = "alpaca_evaluation_chronological_split_manifest"
VARIANT_ARTIFACT_TYPE = "alpaca_registered_parameter_variant"
VARIANT_SCHEMA_VERSION = 2
HISTORICAL_CAPTURE_MANIFEST_ARTIFACT_TYPE = (
    "alpaca_historical_replay_fixture_manifest"
)
HISTORICAL_CAPTURE_SCHEMA_VERSION = "alpaca-historical-capture-v3"
EXPERIMENT_LEDGER_SCHEMA_VERSION = "strategy-experiment-ledger-v1"
EXPERIMENT_LEDGER_SCOPE = "LIFETIME_GLOBAL"
EXPERIMENT_LEDGER_HASH_SCOPE = "canonical_json_excluding_record_sha256"
EXPERIMENT_LEDGER_GENESIS_SHA256 = (
    "b817139b02e0be3822b79176bd7eca23e008bfda7371f8c3c810e7bde761b021"
)
PARAMETER_VARIANT_LEDGER_RECORD_TYPE = "PARAMETER_VARIANT_REGISTERED"
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_EVIDENCE_BYTES = 1024 * 1024
MAX_FIXTURES = 240
MAX_VARIANTS = 64
MAX_LEDGER_RECORDS = 10_000
MAX_ARTIFACT_BYTES = 256 * 1024 * 1024

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_MANIFEST_NAME = re.compile(r"^evaluation-input-(?P<sha256>[0-9a-f]{64})\.json$")
_LEDGER_RECORD_ID = re.compile(r"^strategy_experiment_record_(?P<sequence>[0-9]{6})$")
_INPUT_AUTHORITY = {
    "provider_access": "NONE",
    "broker_access": "NONE",
    "order_authority": "NO_TRADE",
    "adaptive_model_authority": "SHADOW_ONLY",
    "strategy_edge": "NO_EDGE_CLAIM",
    "automatic_promotion": False,
    "live_money_execution": "FORBIDDEN",
}
_ZERO_ACTIVITY = {
    "provider_calls": 0,
    "broker_clients_constructed": 0,
    "order_intents_created": 0,
    "client_order_ids_created": 0,
    "submissions": 0,
    "cancellations": 0,
    "replacements": 0,
    "position_mutations": 0,
}
_BINARY_FLAG = getattr(os, "O_BINARY", 0)
_NOFOLLOW_FLAG = getattr(os, "O_NOFOLLOW", 0)
_EVALUATOR_IMPLEMENTATION_SCOPE = "alpaca_bot_offline_evaluator_source_v1"
_EVALUATOR_SOURCE_FILENAMES = (
    "config.py",
    "data.py",
    "domain.py",
    "evaluation_bundle.py",
    "evaluation_runner.py",
    "fixture_io.py",
    "market_calendar.py",
    "replay.py",
    "safety.py",
    "storage.py",
    "strategy.py",
    "strategy_edge.py",
    "strategy_evaluation.py",
    "strategy_v2_candidate.py",
    "strategy_v2_research.py",
)


class EvaluationRunnerError(RuntimeError):
    """An offline input or publication violated the runner contract."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code


@dataclass(frozen=True, slots=True)
class EvaluationInput:
    manifest_path: Path
    manifest_sha256: str
    protocol_sha256: str
    criteria_sha256: str
    evaluator_implementation_sha256: str
    sessions: tuple[LoadedReplay, ...]
    qualification_evidence: QualificationEvidence | None
    registered_parameter_variants: tuple[RegisteredParameterVariant, ...]
    parameter_variant_ledger_evidence: tuple[ParameterVariantLedgerEvidence, ...]


@dataclass(frozen=True, slots=True)
class PublishedEvaluation:
    artifact_path: Path
    artifact_sha256: str
    latest_pointer_path: Path
    input_manifest_sha256: str
    evaluator_implementation_sha256: str
    bundle_sha256: str
    gate_result: str
    fixture_sha256s: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _PopulationEntry:
    fixture_sha256: str
    session_date: date
    symbol: str
    capture_manifest_sha256: str


@dataclass(frozen=True, slots=True)
class _ValidatedVariant:
    registration: RegisteredParameterVariant
    ledger_sha256: str
    ledger_record_sha256: str
    ledger_sequence: int
    validation_status: str
    population_accessed_before_registration: bool
    split_accessed_before_registration: bool
    results_observed_before_registration: bool
    result_status: str


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise EvaluationRunnerError("DUPLICATE_JSON_KEY", "JSON contains a duplicate key")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise EvaluationRunnerError("NONFINITE_JSON", "non-finite JSON values are forbidden")


def _reject_float(value: str) -> None:
    raise EvaluationRunnerError("FLOAT_JSON", "JSON floating-point numbers are forbidden")


def _parse_json(raw: bytes, label: str) -> dict[str, Any]:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
            parse_float=_reject_float,
        )
    except EvaluationRunnerError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EvaluationRunnerError(
            "INVALID_JSON", f"{label} is not strict UTF-8 JSON"
        ) from exc
    if not isinstance(value, dict):
        raise EvaluationRunnerError("INVALID_JSON_ROOT", f"{label} must be a JSON object")
    return value


def _canonical_bytes(value: object) -> bytes:
    try:
        encoded = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise EvaluationRunnerError(
            "NONCANONICAL_VALUE", "evaluation evidence cannot be represented canonically"
        ) from exc
    return (encoded + "\n").encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _canonical_value_sha256(value: object) -> str:
    """Hash canonical JSON without the newline used for published files."""

    encoded = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return _sha256_bytes(encoded)


def _require_sha256(value: object, name: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise EvaluationRunnerError("INVALID_SHA256", f"{name} must be lowercase SHA-256")
    return value


def _exact_keys(value: Mapping[str, object], expected: set[str], name: str) -> None:
    if set(value) != expected:
        raise EvaluationRunnerError("SCHEMA_MISMATCH", f"{name} schema is not exact")


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, dict):
        raise EvaluationRunnerError("SCHEMA_MISMATCH", f"{name} must be an object")
    return value


def _nonnegative_integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise EvaluationRunnerError(
            "SCHEMA_MISMATCH",
            f"{name} must be a nonnegative integer",
        )
    return value


def _positive_integer(value: object, name: str) -> int:
    result = _nonnegative_integer(value, name)
    if result == 0:
        raise EvaluationRunnerError(
            "SCHEMA_MISMATCH",
            f"{name} must be a positive integer",
        )
    return result


def _text(value: object, name: str, *, maximum: int = 256) -> str:
    if not isinstance(value, str) or not value or value != value.strip() or len(value) > maximum:
        raise EvaluationRunnerError("INVALID_TEXT", f"{name} must be bounded nonblank text")
    return value


def _text_list(value: object, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or len(value) > MAX_FIXTURES:
        raise EvaluationRunnerError("SCHEMA_MISMATCH", f"{name} must be a bounded array")
    return tuple(_text(item, name) for item in value)


def _utc_timestamp(value: object, name: str) -> datetime:
    raw = _text(value, name)
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise EvaluationRunnerError("INVALID_TIMESTAMP", f"{name} is not ISO-8601") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise EvaluationRunnerError("INVALID_TIMESTAMP", f"{name} must use UTC")
    return parsed.astimezone(UTC)


def _absolute(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _is_link(path: Path) -> bool:
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    return bool(callable(is_junction) and is_junction())


def evaluator_implementation_sha256() -> str:
    """Hash the local source surface that can change evaluation output."""

    package_root = Path(__file__).resolve().parent
    digest = hashlib.sha256()
    digest.update(_EVALUATOR_IMPLEMENTATION_SCOPE.encode("ascii"))
    digest.update(b"\0")
    for filename in _EVALUATOR_SOURCE_FILENAMES:
        source_path = package_root / filename
        try:
            metadata = source_path.lstat()
        except OSError as exc:
            raise EvaluationRunnerError(
                "EVALUATOR_SOURCE_UNAVAILABLE",
                "an evaluator source file is unavailable",
            ) from exc
        if _is_link(source_path) or not stat.S_ISREG(metadata.st_mode):
            raise EvaluationRunnerError(
                "EVALUATOR_SOURCE_REJECTED",
                "an evaluator source file is not a direct regular file",
            )
        try:
            raw = source_path.read_bytes()
        except OSError as exc:
            raise EvaluationRunnerError(
                "EVALUATOR_SOURCE_UNAVAILABLE",
                "an evaluator source file could not be read",
            ) from exc
        name_bytes = filename.encode("ascii")
        digest.update(len(name_bytes).to_bytes(2, "big"))
        digest.update(name_bytes)
        digest.update(len(raw).to_bytes(8, "big"))
        digest.update(raw)
    return digest.hexdigest()


def _reject_link_components(path: Path) -> None:
    candidate = _absolute(path)
    chain = tuple(reversed(candidate.parents)) + (candidate,)
    for component in chain:
        try:
            component.lstat()
        except FileNotFoundError:
            continue
        if _is_link(component):
            raise EvaluationRunnerError("LINK_FORBIDDEN", "links are forbidden in evidence paths")


def _read_direct_file(path: Path, *, maximum_bytes: int, label: str) -> bytes:
    candidate = _absolute(path)
    _reject_link_components(candidate)
    try:
        before = candidate.lstat()
    except FileNotFoundError as exc:
        raise EvaluationRunnerError("FILE_MISSING", f"{label} is missing") from exc
    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
        raise EvaluationRunnerError(
            "DIRECT_FILE_REQUIRED", f"{label} must be one direct regular file"
        )
    if not 1 <= before.st_size <= maximum_bytes:
        raise EvaluationRunnerError("FILE_SIZE_REJECTED", f"{label} size is outside its bound")
    flags = os.O_RDONLY | _BINARY_FLAG | _NOFOLLOW_FLAG
    try:
        descriptor = os.open(candidate, flags)
    except OSError as exc:
        raise EvaluationRunnerError("FILE_OPEN_REJECTED", f"{label} could not be opened") from exc
    try:
        opened = os.fstat(descriptor)
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or (opened.st_dev, opened.st_ino, opened.st_size)
            != (before.st_dev, before.st_ino, before.st_size)
        ):
            raise EvaluationRunnerError("FILE_CHANGED", f"{label} changed before it was read")
        chunks: list[bytes] = []
        remaining = maximum_bytes + 1
        while remaining:
            chunk = os.read(descriptor, min(1024 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        after_open = os.fstat(descriptor)
    finally:
        os.close(descriptor)
    try:
        after_path = candidate.lstat()
    except FileNotFoundError as exc:
        raise EvaluationRunnerError("FILE_CHANGED", f"{label} changed while it was read") from exc
    identity_before = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
    identity_open = (
        after_open.st_dev,
        after_open.st_ino,
        after_open.st_size,
        after_open.st_mtime_ns,
    )
    identity_after = (
        after_path.st_dev,
        after_path.st_ino,
        after_path.st_size,
        after_path.st_mtime_ns,
    )
    if (
        identity_before != identity_open
        or identity_before != identity_after
        or after_path.st_nlink != 1
        or len(raw) != before.st_size
    ):
        raise EvaluationRunnerError("FILE_CHANGED", f"{label} changed while it was read")
    return raw


def _reference_path(
    root: Path,
    reference: Mapping[str, object],
    *,
    label: str,
) -> tuple[Path, str]:
    _exact_keys(reference, {"path", "sha256"}, label)
    raw_path = _text(reference.get("path"), f"{label}.path", maximum=512)
    digest = _require_sha256(reference.get("sha256"), f"{label}.sha256")
    if "\\" in raw_path or "\x00" in raw_path:
        raise EvaluationRunnerError("PATH_REJECTED", f"{label} path is not normalized")
    relative = PurePosixPath(raw_path)
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
        or any(
            ":" in part or part.endswith((" ", ".")) for part in relative.parts
        )
        or relative.as_posix() != raw_path
    ):
        raise EvaluationRunnerError("PATH_ESCAPE", f"{label} path escapes its manifest root")
    candidate = _absolute(root.joinpath(*relative.parts))
    base = _absolute(root)
    try:
        candidate.relative_to(base)
    except ValueError as exc:
        raise EvaluationRunnerError("PATH_ESCAPE", f"{label} path escapes its manifest root") from exc
    if digest not in candidate.name:
        raise EvaluationRunnerError(
            "CONTENT_ADDRESS_MISSING", f"{label} filename does not contain its SHA-256"
        )
    return candidate, digest


def _verified_json_reference(
    manifest_root: Path,
    reference: Mapping[str, object],
    *,
    maximum_bytes: int,
    label: str,
) -> tuple[Path, str, dict[str, Any]]:
    path, expected = _reference_path(manifest_root, reference, label=label)
    raw = _read_direct_file(path, maximum_bytes=maximum_bytes, label=label)
    if _sha256_bytes(raw) != expected:
        raise EvaluationRunnerError("CONTENT_HASH_MISMATCH", f"{label} hash does not match")
    document = _parse_json(raw, label)
    if raw != _canonical_bytes(document):
        raise EvaluationRunnerError("NONCANONICAL_JSON", f"{label} is not canonical JSON")
    return path, expected, document


def _sha256_array(
    value: object,
    name: str,
    *,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    if (
        not isinstance(value, list)
        or (not value and not allow_empty)
        or len(value) > 1_000_000
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            f"{name} must be a bounded SHA-256 array",
        )
    return tuple(_require_sha256(item, name) for item in value)


def _verified_experiment_ledger_reference(
    manifest_root: Path,
    reference: Mapping[str, object],
) -> tuple[str, tuple[dict[str, Any], ...]]:
    path, expected = _reference_path(
        manifest_root,
        reference,
        label="lifetime experiment ledger",
    )
    raw = _read_direct_file(
        path,
        maximum_bytes=MAX_EVIDENCE_BYTES,
        label="lifetime experiment ledger",
    )
    if _sha256_bytes(raw) != expected:
        raise EvaluationRunnerError(
            "CONTENT_HASH_MISMATCH",
            "lifetime experiment ledger hash does not match",
        )
    lines = raw.splitlines(keepends=True)
    if (
        not lines
        or len(lines) > MAX_LEDGER_RECORDS
        or any(not line.endswith(b"\n") or line.endswith(b"\r\n") for line in lines)
    ):
        raise EvaluationRunnerError(
            "VARIANT_LEDGER_REJECTED",
            "lifetime experiment ledger must be bounded canonical JSONL",
        )

    records: list[dict[str, Any]] = []
    previous_hash: str | None = None
    previous_timestamp: datetime | None = None
    for sequence, line in enumerate(lines, start=1):
        document = _parse_json(line[:-1], f"experiment ledger record {sequence}")
        if line != _canonical_bytes(document):
            raise EvaluationRunnerError(
                "VARIANT_LEDGER_REJECTED",
                "experiment ledger record is not canonical JSONL",
            )
        common = {
            "ledger_schema_version",
            "ledger_scope",
            "record_id",
            "record_type",
            "recorded_at_utc",
            "previous_record_sha256",
            "record_hash_scope",
            "record_sha256",
        }
        if not common.issubset(document):
            raise EvaluationRunnerError(
                "VARIANT_LEDGER_REJECTED",
                "experiment ledger record lacks its immutable chain fields",
            )
        record_id = _text(
            document.get("record_id"),
            "experiment ledger record_id",
            maximum=64,
        )
        record_match = _LEDGER_RECORD_ID.fullmatch(record_id)
        observed_previous = document.get("previous_record_sha256")
        if previous_hash is None:
            previous_valid = observed_previous is None
        else:
            previous_valid = observed_previous == previous_hash
        timestamp = _utc_timestamp(
            document.get("recorded_at_utc"),
            "experiment ledger recorded_at_utc",
        )
        record_hash = _require_sha256(
            document.get("record_sha256"),
            "experiment ledger record_sha256",
        )
        hash_material = dict(document)
        del hash_material["record_sha256"]
        if (
            document.get("ledger_schema_version")
            != EXPERIMENT_LEDGER_SCHEMA_VERSION
            or document.get("ledger_scope") != EXPERIMENT_LEDGER_SCOPE
            or document.get("record_hash_scope") != EXPERIMENT_LEDGER_HASH_SCOPE
            or record_match is None
            or int(record_match.group("sequence")) != sequence
            or not previous_valid
            or (previous_timestamp is not None and timestamp < previous_timestamp)
            or record_hash != _canonical_value_sha256(hash_material)
        ):
            raise EvaluationRunnerError(
                "VARIANT_LEDGER_REJECTED",
                "experiment ledger sequence or hash chain is invalid",
            )
        records.append(document)
        previous_hash = record_hash
        previous_timestamp = timestamp
    if records[0].get("record_sha256") != EXPERIMENT_LEDGER_GENESIS_SHA256:
        raise EvaluationRunnerError(
            "VARIANT_LEDGER_REJECTED",
            "lifetime experiment ledger does not descend from the frozen genesis",
        )
    return expected, tuple(records)


def _loaded_session_metadata(
    loaded: LoadedReplay,
) -> tuple[date, str, datetime, datetime]:
    session_ids = {event.session_id for event in loaded.events}
    symbols = {event.symbol for event in loaded.events if event.symbol is not None}
    if len(session_ids) != 1 or len(symbols) != 1:
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "a qualification fixture has ambiguous session identity",
        )
    try:
        session_date = date.fromisoformat(next(iter(session_ids)))
    except ValueError as exc:
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "a qualification fixture session date is invalid",
        ) from exc
    return (
        session_date,
        next(iter(symbols)),
        min(event.exchange_timestamp for event in loaded.events),
        max(event.available_at for event in loaded.events),
    )


def _verify_bar_gap_lineage(
    value: object,
    *,
    loaded: LoadedReplay,
    manifest_bar_hashes: tuple[str, ...],
) -> None:
    gap = _mapping(value, "historical capture bar-gap lineage")
    expected_keys = {
        "contract",
        "policy_sha256",
        "official_provider_semantics_reference",
        "provider_semantics",
        "method",
        "causal_prior_only",
        "bar_origin_values",
        "absence_confirmation_delay_seconds",
        "first_interval_gap_policy",
        "maximum_total_imputed_bars",
        "maximum_consecutive_imputed_bars",
        "maximum_imputed_fraction_bps",
        "provider_response_bar_count",
        "provider_bar_count",
        "normalized_bar_count",
        "imputed_bar_count",
        "maximum_observed_consecutive_imputed_bars",
        "observed_imputed_fraction_bps",
        "excluded_at_global_end_bar_count",
        "excluded_at_global_end_bars",
        "excluded_at_global_end_bars_sha256",
        "provider_record_sha256",
        "provider_record_hashes_sha256",
        "normalized_record_sha256",
        "normalized_record_hashes_sha256",
        "imputed_intervals",
        "imputed_intervals_sha256",
        "strategy_data_quality_policy",
        "strategy_data_quality_policy_sha256",
        "known_limitation",
    }
    _exact_keys(gap, expected_keys, "historical capture bar-gap lineage")
    provider_hashes = _sha256_array(
        gap.get("provider_record_sha256"),
        "provider bar record hash",
    )
    normalized_hashes = _sha256_array(
        gap.get("normalized_record_sha256"),
        "normalized bar record hash",
    )
    excluded = gap.get("excluded_at_global_end_bars")
    intervals = gap.get("imputed_intervals")
    if not isinstance(excluded, list) or not isinstance(intervals, list):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "bar-gap receipts must be arrays",
        )
    provider_count = _positive_integer(
        gap.get("provider_bar_count"),
        "provider bar count",
    )
    provider_response_count = _positive_integer(
        gap.get("provider_response_bar_count"),
        "provider response bar count",
    )
    normalized_count = _positive_integer(
        gap.get("normalized_bar_count"),
        "normalized bar count",
    )
    imputed_count = _nonnegative_integer(
        gap.get("imputed_bar_count"),
        "imputed bar count",
    )
    excluded_count = _nonnegative_integer(
        gap.get("excluded_at_global_end_bar_count"),
        "excluded bar count",
    )
    if (
        gap.get("contract") != "alpaca_omitted_bar_causal_normalization_v2"
        or gap.get("causal_prior_only") is not True
        or gap.get("bar_origin_values")
        != ["OBSERVED_PROVIDER_BAR", "IMPUTED_NO_PROVIDER_BAR"]
        or gap.get("absence_confirmation_delay_seconds") != 60
        or gap.get("first_interval_gap_policy") != "FAIL_CLOSED"
        or provider_count != len(provider_hashes)
        or normalized_count != len(normalized_hashes)
        or normalized_hashes != manifest_bar_hashes
        or imputed_count != len(intervals)
        or excluded_count != len(excluded)
        or provider_response_count != provider_count + excluded_count
        or normalized_count != provider_count + imputed_count
        or gap.get("provider_record_hashes_sha256")
        != _canonical_value_sha256(list(provider_hashes))
        or gap.get("normalized_record_hashes_sha256")
        != _canonical_value_sha256(list(normalized_hashes))
        or gap.get("excluded_at_global_end_bars_sha256")
        != _sha256_bytes(_canonical_bytes(excluded))
        or gap.get("imputed_intervals_sha256")
        != _sha256_bytes(_canonical_bytes(intervals))
        or gap.get("observed_imputed_fraction_bps")
        != (imputed_count * 10_000) // normalized_count
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "bar-gap raw and normalized lineage is inconsistent",
        )
    _require_sha256(gap.get("policy_sha256"), "bar-gap policy SHA-256")

    strategy_policy = _mapping(
        gap.get("strategy_data_quality_policy"),
        "historical capture strategy data-quality policy",
    )
    if (
        gap.get("strategy_data_quality_policy_sha256")
        != _canonical_value_sha256(dict(strategy_policy))
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "bar-gap strategy policy hash is inconsistent",
        )

    loaded_bars = tuple(event for event in loaded.events if event.event_type == "bar")
    loaded_hashes = tuple(
        _require_sha256(
            event.payload.get("source_record_sha256"),
            "fixture bar source record SHA-256",
        )
        for event in loaded_bars
    )
    if loaded_hashes != normalized_hashes:
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "fixture bars do not reproduce normalized raw-source lineage",
        )
    observed_hashes = tuple(
        loaded_hash
        for loaded_hash, event in zip(loaded_hashes, loaded_bars, strict=True)
        if event.payload.get("bar_origin") == "OBSERVED_PROVIDER_BAR"
    )
    imputed_events = {
        event.event_id: event
        for event in loaded_bars
        if event.payload.get("bar_origin") == "IMPUTED_NO_PROVIDER_BAR"
    }
    if (
        any(
            event.payload.get("bar_origin")
            not in {"OBSERVED_PROVIDER_BAR", "IMPUTED_NO_PROVIDER_BAR"}
            for event in loaded_bars
        )
        or observed_hashes != provider_hashes
        or len(imputed_events) != imputed_count
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "fixture bar origins do not reproduce provider/imputation receipts",
        )
    interval_keys = {
        "start_at_utc",
        "end_at_utc",
        "immediate_prior_record_sha256",
        "root_observed_prior_record_sha256",
        "imputed_record_sha256",
        "synthetic_event_id",
        "absence_confirmation_at_utc",
        "consecutive_index",
        "trailing_session_gap",
    }
    seen_imputed_ids: set[str] = set()
    for raw_interval in intervals:
        interval = _mapping(raw_interval, "imputed bar receipt")
        _exact_keys(interval, interval_keys, "imputed bar receipt")
        event_id = _text(
            interval.get("synthetic_event_id"),
            "imputed synthetic_event_id",
            maximum=256,
        )
        event = imputed_events.get(event_id)
        start = _utc_timestamp(interval.get("start_at_utc"), "imputed interval start")
        end = _utc_timestamp(interval.get("end_at_utc"), "imputed interval end")
        confirmation = _utc_timestamp(
            interval.get("absence_confirmation_at_utc"),
            "imputed absence confirmation",
        )
        imputed_hash = _require_sha256(
            interval.get("imputed_record_sha256"),
            "imputed record SHA-256",
        )
        _require_sha256(
            interval.get("immediate_prior_record_sha256"),
            "imputed immediate-prior SHA-256",
        )
        _require_sha256(
            interval.get("root_observed_prior_record_sha256"),
            "imputed root-observed SHA-256",
        )
        if (
            event is None
            or event_id in seen_imputed_ids
            or end - start != timedelta(minutes=1)
            or confirmation != end + timedelta(seconds=60)
            or event.payload.get("source_record_sha256") != imputed_hash
            or _positive_integer(
                interval.get("consecutive_index"),
                "imputed consecutive index",
            )
            > 10
            or not isinstance(interval.get("trailing_session_gap"), bool)
        ):
            raise EvaluationRunnerError(
                "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
                "imputed bar receipt does not bind its fixture event",
            )
        seen_imputed_ids.add(event_id)
    if seen_imputed_ids != set(imputed_events):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "imputed bar receipts do not cover fixture imputation",
        )


def _verify_quote_capture_receipts(
    transport: Mapping[str, object],
    *,
    session_open_utc: datetime,
    session_close_utc: datetime,
    source_quote_count: int,
    selected_quote_count: int,
) -> None:
    chunks = transport.get("quote_chunks")
    if not isinstance(chunks, list):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_RECEIPTS_REJECTED",
            "historical quote receipts must be an array",
        )
    duration = int((session_close_utc - session_open_utc).total_seconds())
    expected_chunks = (duration + 1_800 - 1) // 1_800
    chunk_count = _positive_integer(
        transport.get("quote_chunk_count"),
        "historical quote chunk count",
    )
    if (
        transport.get("mode") != "CHUNKED_INCREMENTAL_IEX_QUOTES_V1"
        or transport.get("quote_chunk_seconds") != 1_800
        or transport.get("quote_chunk_coverage_contract")
        != "inclusive_requests_global_event_id_boundary_dedup_v1"
        or chunk_count != expected_chunks
        or len(chunks) != expected_chunks
        or transport.get("quote_chunks_sha256")
        != _sha256_bytes(_canonical_bytes(chunks))
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_RECEIPTS_REJECTED",
            "historical quote receipt coverage is inconsistent",
        )
    receipt_keys = {
        "index",
        "request_start_at_utc",
        "request_end_at_utc",
        "pages_read",
        "pagination_complete",
        "provider_event_count",
        "accepted_regular_hours_quote_count",
        "boundary_duplicates_discarded",
        "excluded_at_global_end",
        "selected_quote_count",
        "accepted_record_hashes_sha256",
        "accepted_record_hashes_digest_contract",
    }
    cursor = session_open_utc
    pages_total = 0
    raw_total = 0
    selected_total = 0
    for index, raw_receipt in enumerate(chunks):
        receipt = _mapping(raw_receipt, "historical quote receipt")
        _exact_keys(receipt, receipt_keys, "historical quote receipt")
        expected_end = min(cursor + timedelta(seconds=1_800), session_close_utc)
        pages = _positive_integer(receipt.get("pages_read"), "quote receipt pages")
        provider_count = _nonnegative_integer(
            receipt.get("provider_event_count"),
            "quote receipt provider count",
        )
        accepted_count = _nonnegative_integer(
            receipt.get("accepted_regular_hours_quote_count"),
            "quote receipt accepted count",
        )
        duplicate_count = _nonnegative_integer(
            receipt.get("boundary_duplicates_discarded"),
            "quote receipt duplicate count",
        )
        excluded_count = _nonnegative_integer(
            receipt.get("excluded_at_global_end"),
            "quote receipt excluded count",
        )
        selected_count = _nonnegative_integer(
            receipt.get("selected_quote_count"),
            "quote receipt selected count",
        )
        _require_sha256(
            receipt.get("accepted_record_hashes_sha256"),
            "quote receipt raw-source SHA-256",
        )
        if (
            receipt.get("index") != index
            or _utc_timestamp(
                receipt.get("request_start_at_utc"),
                "quote receipt start",
            )
            != cursor
            or _utc_timestamp(
                receipt.get("request_end_at_utc"),
                "quote receipt end",
            )
            != expected_end
            or receipt.get("pagination_complete") is not True
            or receipt.get("accepted_record_hashes_digest_contract")
            != "sha256_fixed_32_byte_record_hash_sequence_v1"
            or provider_count != accepted_count + duplicate_count + excluded_count
            or selected_count > accepted_count
            or (index == 0 and duplicate_count != 0)
            or (index != expected_chunks - 1 and excluded_count != 0)
        ):
            raise EvaluationRunnerError(
                "HISTORICAL_CAPTURE_RECEIPTS_REJECTED",
                "historical quote receipt is incomplete or noncausal",
            )
        pages_total += pages
        raw_total += accepted_count
        selected_total += selected_count
        cursor = expected_end
    if (
        cursor != session_close_utc
        or pages_total
        != _positive_integer(
            transport.get("raw_provider_pages_read"),
            "raw provider page count",
        )
        or raw_total != source_quote_count
        or raw_total
        != _positive_integer(
            transport.get("raw_regular_hours_quote_count"),
            "raw quote count",
        )
        or selected_total != selected_quote_count
        or transport.get("raw_record_hashes_digest_contract")
        != "sha256_fixed_32_byte_record_hash_sequence_v1"
        or transport.get("http_methods") != ["GET"]
        or transport.get("broker_clients_constructed") != 0
        or transport.get("provider_writes") != 0
        or transport.get("orders_submitted") != 0
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_RECEIPTS_REJECTED",
            "historical quote receipts do not reproduce raw-source totals",
        )


def _verify_historical_capture_manifest(
    document: Mapping[str, object],
    *,
    manifest_sha256: str,
    entry: _PopulationEntry,
    loaded: LoadedReplay,
) -> None:
    expected_top = {
        "schema_version",
        "capture_schema_version",
        "artifact_type",
        "classification",
        "claims",
        "fixture",
        "request",
        "provider",
        "calendar",
        "fixed_bounds",
        "availability_assumption",
        "feature_derivation",
        "source_events",
        "capture_transport",
    }
    _exact_keys(document, expected_top, "historical capture manifest")
    if (
        document.get("schema_version") != 1
        or document.get("capture_schema_version")
        != HISTORICAL_CAPTURE_SCHEMA_VERSION
        or document.get("artifact_type")
        != HISTORICAL_CAPTURE_MANIFEST_ARTIFACT_TYPE
        or document.get("classification") != "HISTORICAL_RECONSTRUCTION_ONLY"
        or manifest_sha256 != entry.capture_manifest_sha256
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture manifest identity changed",
        )
    claims = _mapping(document.get("claims"), "historical capture claims")
    if claims != {
        "historical_reconstruction": True,
        "live_observation": False,
        "paper_session_observation": False,
        "paper_orders": False,
        "paper_fills": False,
        "provider_order_mutation": False,
    }:
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture claims are not read-only reconstruction",
        )

    fixture = _mapping(document.get("fixture"), "historical capture fixture binding")
    _exact_keys(
        fixture,
        {"filename", "sha256", "schema_version", "event_count", "model_id"},
        "historical capture fixture binding",
    )
    fixture_name = _text(
        fixture.get("filename"),
        "historical capture fixture filename",
        maximum=512,
    )
    if (
        fixture.get("sha256") != entry.fixture_sha256
        or entry.fixture_sha256 != loaded.fixture_sha256
        or entry.fixture_sha256 not in fixture_name
        or fixture.get("schema_version") != 2
        or fixture.get("event_count") != len(loaded.events)
        or fixture.get("model_id") != loaded.context.model_id
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture manifest does not bind the loaded fixture",
        )

    request = _mapping(document.get("request"), "historical capture request")
    _exact_keys(
        request,
        {
            "session_date",
            "symbol",
            "feed",
            "bars_start_at_utc",
            "bars_end_at_utc",
            "quotes_start_at_utc",
            "quotes_end_at_utc",
        },
        "historical capture request",
    )
    calendar = _mapping(document.get("calendar"), "historical capture calendar")
    _exact_keys(
        calendar,
        {
            "calendar_name",
            "calendar_version",
            "source",
            "checksum",
            "session_checksum",
            "open_at_utc",
            "close_at_utc",
            "is_early_close",
        },
        "historical capture calendar",
    )
    session_open = _utc_timestamp(
        calendar.get("open_at_utc"),
        "historical capture session open",
    )
    session_close = _utc_timestamp(
        calendar.get("close_at_utc"),
        "historical capture session close",
    )
    if (
        request.get("session_date") != entry.session_date.isoformat()
        or request.get("symbol") != entry.symbol
        or request.get("feed") != "iex"
        or session_close <= session_open
        or _utc_timestamp(request.get("bars_start_at_utc"), "bar request start")
        != session_open
        or _utc_timestamp(request.get("quotes_start_at_utc"), "quote request start")
        != session_open
        or _utc_timestamp(request.get("bars_end_at_utc"), "bar request end")
        != session_close
        or _utc_timestamp(request.get("quotes_end_at_utc"), "quote request end")
        != session_close
        or _require_sha256(calendar.get("checksum"), "calendar checksum") == ""
        or _require_sha256(calendar.get("session_checksum"), "session checksum")
        == ""
        or not isinstance(calendar.get("is_early_close"), bool)
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture request does not match its official session",
        )

    provider = _mapping(document.get("provider"), "historical capture provider")
    endpoints = _mapping(provider.get("endpoints"), "historical capture endpoints")
    if (
        set(provider) != {"name", "endpoints", "http_methods", "bar_adjustment"}
        or provider.get("name") != "Alpaca"
        or provider.get("http_methods") != ["GET"]
        or provider.get("bar_adjustment") != "raw"
        or endpoints
        != {
            "official_calendar": "https://paper-api.alpaca.markets/v2/calendar",
            "historical_bars": (
                f"https://data.alpaca.markets/v2/stocks/{entry.symbol}/bars"
            ),
            "historical_quotes": (
                f"https://data.alpaca.markets/v2/stocks/{entry.symbol}/quotes"
            ),
        }
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture is not bounded GET-only Alpaca evidence",
        )

    source_events = _mapping(
        document.get("source_events"),
        "historical capture source events",
    )
    _exact_keys(source_events, {"bars", "quotes"}, "historical capture source events")
    bars = _mapping(source_events.get("bars"), "historical capture bar lineage")
    quotes = _mapping(source_events.get("quotes"), "historical capture quote lineage")
    _exact_keys(
        bars,
        {"count", "record_sha256", "record_hashes_sha256"},
        "historical capture bar lineage",
    )
    _exact_keys(
        quotes,
        {
            "returned_regular_hours_count",
            "selected_count",
            "discarded_by_downsampling_or_cap",
            "all_record_hashes_sha256",
            "all_record_hashes_digest_contract",
            "selected_record_sha256",
            "selected_record_hashes_sha256",
        },
        "historical capture quote lineage",
    )
    bar_hashes = _sha256_array(
        bars.get("record_sha256"),
        "historical bar raw-source SHA-256",
    )
    quote_hashes = _sha256_array(
        quotes.get("selected_record_sha256"),
        "historical quote raw-source SHA-256",
    )
    loaded_bar_hashes = tuple(
        _require_sha256(
            event.payload.get("source_record_sha256"),
            "fixture bar source record SHA-256",
        )
        for event in loaded.events
        if event.event_type == "bar"
    )
    loaded_quote_hashes = tuple(
        _require_sha256(
            event.payload.get("source_record_sha256"),
            "fixture quote source record SHA-256",
        )
        for event in loaded.events
        if event.event_type == "quote"
    )
    returned_quote_count = _positive_integer(
        quotes.get("returned_regular_hours_count"),
        "historical returned quote count",
    )
    selected_quote_count = _positive_integer(
        quotes.get("selected_count"),
        "historical selected quote count",
    )
    if (
        bars.get("count") != len(bar_hashes)
        or bar_hashes != loaded_bar_hashes
        or bars.get("record_hashes_sha256")
        != _canonical_value_sha256(list(bar_hashes))
        or selected_quote_count != len(quote_hashes)
        or quote_hashes != loaded_quote_hashes
        or quotes.get("selected_record_hashes_sha256")
        != _canonical_value_sha256(list(quote_hashes))
        or quotes.get("discarded_by_downsampling_or_cap")
        != returned_quote_count - selected_quote_count
        or quotes.get("all_record_hashes_digest_contract")
        != "sha256_fixed_32_byte_record_hash_sequence_v1"
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            "fixture events do not reproduce historical raw-source hashes",
        )
    all_quote_hash = _require_sha256(
        quotes.get("all_record_hashes_sha256"),
        "historical all-quote raw-source SHA-256",
    )

    transport = _mapping(
        document.get("capture_transport"),
        "historical capture transport",
    )
    transport_keys = {
        "mode",
        "implementation_sha256",
        "implementation_hash_contract",
        "implementation_files_sha256",
        "base_capture_module_sha256",
        "market_data_adapter_sha256",
        "bar_gap_fill",
        "quote_chunk_seconds",
        "quote_chunk_count",
        "quote_chunk_coverage_contract",
        "quote_chunks",
        "quote_chunks_sha256",
        "raw_provider_pages_read",
        "raw_regular_hours_quote_count",
        "raw_record_hashes_sha256",
        "raw_record_hashes_digest_contract",
        "http_methods",
        "broker_clients_constructed",
        "provider_writes",
        "orders_submitted",
    }
    _exact_keys(transport, transport_keys, "historical capture transport")
    implementation_files = _mapping(
        transport.get("implementation_files_sha256"),
        "historical capture implementation files",
    )
    implementation_names = {
        "data.py",
        "fixture_io.py",
        "historical_capture.py",
        "live_shadow.py",
        "market_calendar.py",
        "market_data_adapter.py",
        "replay.py",
        "scalable_historical_capture.py",
        "strategy.py",
    }
    if set(implementation_files) != implementation_names:
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture implementation identity is incomplete",
        )
    normalized_files = {
        name: _require_sha256(
            implementation_files.get(name),
            f"historical capture implementation {name}",
        )
        for name in sorted(implementation_names)
    }
    implementation_material = {
        "contract": "semantic_python_file_sha256_map_v1",
        "files_sha256": normalized_files,
    }
    if (
        transport.get("implementation_hash_contract")
        != "semantic_python_file_sha256_map_v1"
        or transport.get("implementation_sha256")
        != _sha256_bytes(_canonical_bytes(implementation_material))
        or transport.get("base_capture_module_sha256")
        != normalized_files["historical_capture.py"]
        or transport.get("market_data_adapter_sha256")
        != normalized_files["market_data_adapter.py"]
        or transport.get("raw_record_hashes_sha256") != all_quote_hash
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture implementation or raw quote identity is inconsistent",
        )
    _verify_bar_gap_lineage(
        transport.get("bar_gap_fill"),
        loaded=loaded,
        manifest_bar_hashes=bar_hashes,
    )
    _verify_quote_capture_receipts(
        transport,
        session_open_utc=session_open,
        session_close_utc=session_close,
        source_quote_count=returned_quote_count,
        selected_quote_count=selected_quote_count,
    )

    fixed_bounds = _mapping(document.get("fixed_bounds"), "historical capture bounds")
    if (
        fixed_bounds.get("bars_pagination_complete") is not True
        or fixed_bounds.get("quotes_pagination_complete") is not True
        or fixed_bounds.get("quote_capture_scope")
        != "full_official_regular_session"
        or fixed_bounds.get("opening_range_seconds") != 1_800
        or fixed_bounds.get("bar_interval_seconds") != 60
        or fixed_bounds.get("signal_expiry_seconds") != 300
        or fixed_bounds.get("quote_chunk_count")
        != transport.get("quote_chunk_count")
        or fixed_bounds.get("quotes_pages_read")
        != transport.get("raw_provider_pages_read")
    ):
        raise EvaluationRunnerError(
            "HISTORICAL_CAPTURE_MANIFEST_REJECTED",
            "historical capture bounds do not reproduce transport receipts",
        )


def _registered_split_policy() -> tuple[int, int]:
    raw = _read_direct_file(
        DEFAULT_PROTOCOL_PATH,
        maximum_bytes=MAX_EVIDENCE_BYTES,
        label="strategy protocol",
    )
    protocol = _parse_json(raw, "strategy protocol")
    try:
        validate_protocol_document(protocol)
        chronological = _mapping(
            protocol.get("chronological_splits"),
            "chronological_splits",
        )
        walk_forward = _mapping(
            chronological.get("anchored_walk_forward"),
            "anchored_walk_forward",
        )
        purge = walk_forward.get("purge_minutes")
        embargo = walk_forward.get("embargo_minutes")
        if (
            isinstance(purge, bool)
            or not isinstance(purge, int)
            or purge < 0
            or isinstance(embargo, bool)
            or not isinstance(embargo, int)
            or embargo < 0
        ):
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_POLICY_REJECTED",
                "registered purge and embargo policy is invalid",
            )
    except EvaluationRunnerError:
        raise
    except Exception as exc:
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_POLICY_REJECTED",
            "registered split policy failed validation",
        ) from exc
    return purge, embargo


def _load_population_manifest(
    document: Mapping[str, object],
    sessions: Sequence[LoadedReplay],
    *,
    manifest_root: Path,
) -> tuple[_PopulationEntry, ...]:
    _exact_keys(
        document,
        {"schema_version", "artifact_type", "fixtures"},
        "population manifest",
    )
    if (
        document.get("schema_version") != POPULATION_MANIFEST_SCHEMA_VERSION
        or document.get("artifact_type") != POPULATION_MANIFEST_ARTIFACT_TYPE
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "population manifest identity changed",
        )
    rows = document.get("fixtures")
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_FIXTURES:
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "population fixture list is invalid",
        )
    entries: list[_PopulationEntry] = []
    for row in rows:
        item = _mapping(row, "population fixture")
        _exact_keys(
            item,
            {
                "fixture_sha256",
                "session_date",
                "symbol",
                "capture_manifest",
            },
            "population fixture",
        )
        try:
            session_date = date.fromisoformat(
                _text(item.get("session_date"), "population session_date")
            )
        except ValueError as exc:
            raise EvaluationRunnerError(
                "QUALIFICATION_POPULATION_REJECTED",
                "population session date is invalid",
            ) from exc
        symbol = _text(item.get("symbol"), "population symbol", maximum=16)
        if symbol != symbol.upper():
            raise EvaluationRunnerError(
                "QUALIFICATION_POPULATION_REJECTED",
                "population symbol must be canonical uppercase",
            )
        capture_reference = _mapping(
            item.get("capture_manifest"),
            "historical capture manifest reference",
        )
        _, capture_manifest_sha256, capture_document = _verified_json_reference(
            manifest_root,
            capture_reference,
            maximum_bytes=MAX_EVIDENCE_BYTES,
            label="historical capture manifest",
        )
        entry = _PopulationEntry(
            _require_sha256(
                item.get("fixture_sha256"),
                "population fixture SHA-256",
            ),
            session_date,
            symbol,
            capture_manifest_sha256,
        )
        loaded = next(
            (
                candidate
                for candidate in sessions
                if candidate.fixture_sha256 == entry.fixture_sha256
            ),
            None,
        )
        if loaded is None:
            raise EvaluationRunnerError(
                "QUALIFICATION_POPULATION_MISMATCH",
                "historical capture manifest references an unknown fixture",
            )
        _verify_historical_capture_manifest(
            capture_document,
            manifest_sha256=capture_manifest_sha256,
            entry=entry,
            loaded=loaded,
        )
        entries.append(entry)
    ordered = tuple(entries)
    if ordered != tuple(
        sorted(
            ordered,
            key=lambda entry: (
                entry.session_date,
                entry.symbol,
                entry.fixture_sha256,
                entry.capture_manifest_sha256,
            ),
        )
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_ORDER_REJECTED",
            "population manifest is not in chronological canonical order",
        )
    if len({entry.fixture_sha256 for entry in ordered}) != len(ordered):
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "population manifest contains duplicate fixtures",
        )
    if len({entry.capture_manifest_sha256 for entry in ordered}) != len(ordered):
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_REJECTED",
            "population manifest contains duplicate capture manifests",
        )
    expected = {
        loaded.fixture_sha256: _loaded_session_metadata(loaded)[:2]
        for loaded in sessions
    }
    observed = {
        entry.fixture_sha256: (entry.session_date, entry.symbol)
        for entry in ordered
    }
    if len(expected) != len(sessions) or observed != expected:
        raise EvaluationRunnerError(
            "QUALIFICATION_POPULATION_MISMATCH",
            "population manifest does not bind the exact fixture identities",
        )
    return ordered


def _load_split_manifest(
    document: Mapping[str, object],
    *,
    population_manifest_sha256: str,
    population: Sequence[_PopulationEntry],
    sessions: Sequence[LoadedReplay],
) -> tuple[tuple[str, ...], tuple[tuple[str, str], ...]]:
    _exact_keys(
        document,
        {
            "schema_version",
            "artifact_type",
            "population_manifest_sha256",
            "purge_minutes",
            "embargo_minutes",
            "assignments",
        },
        "split manifest",
    )
    if (
        document.get("schema_version") != INPUT_SCHEMA_VERSION
        or document.get("artifact_type") != SPLIT_MANIFEST_ARTIFACT_TYPE
        or document.get("population_manifest_sha256")
        != population_manifest_sha256
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_REJECTED",
            "split manifest identity or population binding changed",
        )
    purge_minutes, embargo_minutes = _registered_split_policy()
    if (
        document.get("purge_minutes") != purge_minutes
        or document.get("embargo_minutes") != embargo_minutes
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_POLICY_REJECTED",
            "split manifest does not use the registered purge and embargo",
        )
    rows = document.get("assignments")
    if not isinstance(rows, list) or len(rows) != len(population):
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_REJECTED",
            "split assignments do not cover the population exactly",
        )
    assignments: list[tuple[str, str, str | None]] = []
    for row in rows:
        item = _mapping(row, "split assignment")
        _exact_keys(
            item,
            {"fixture_sha256", "partition", "fold_id"},
            "split assignment",
        )
        fixture_sha256 = _require_sha256(
            item.get("fixture_sha256"),
            "split fixture SHA-256",
        )
        partition = _text(item.get("partition"), "split partition")
        if partition not in {"walk_forward_oos", "untouched_oos"}:
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_REJECTED",
                "split partition is not registered",
            )
        raw_fold = item.get("fold_id")
        fold_id = (
            None
            if raw_fold is None
            else _text(raw_fold, "split fold_id", maximum=128)
        )
        if (partition == "walk_forward_oos") != (fold_id is not None):
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_REJECTED",
                "fold identity must exist only for walk-forward OOS fixtures",
            )
        assignments.append((fixture_sha256, partition, fold_id))
    population_hashes = tuple(entry.fixture_sha256 for entry in population)
    if tuple(row[0] for row in assignments) != population_hashes:
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_ORDER_REJECTED",
            "split assignments do not preserve population order",
        )
    partitions = tuple(row[1] for row in assignments)
    if (
        "walk_forward_oos" not in partitions
        or "untouched_oos" not in partitions
        or partitions != tuple(sorted(partitions, key=lambda value: value == "untouched_oos"))
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_CHRONOLOGY_REJECTED",
            "walk-forward OOS must precede one final untouched block",
        )

    date_contract: dict[date, tuple[str, str | None]] = {}
    seen_folds: set[str] = set()
    current_fold: str | None = None
    for entry, (_, partition, fold_id) in zip(population, assignments, strict=True):
        contract = (partition, fold_id)
        existing = date_contract.setdefault(entry.session_date, contract)
        if existing != contract:
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_CHRONOLOGY_REJECTED",
                "one official session cannot cross a split boundary",
            )
        if partition == "walk_forward_oos" and fold_id != current_fold:
            assert fold_id is not None
            if fold_id in seen_folds:
                raise EvaluationRunnerError(
                    "QUALIFICATION_SPLIT_CHRONOLOGY_REJECTED",
                    "walk-forward folds must be chronological contiguous blocks",
                )
            seen_folds.add(fold_id)
            current_fold = fold_id

    windows = {
        loaded.fixture_sha256: _loaded_session_metadata(loaded)[2:]
        for loaded in sessions
    }
    minimum_boundary = timedelta(minutes=purge_minutes + embargo_minutes)
    for index in range(1, len(assignments)):
        prior_contract = assignments[index - 1][1:]
        current_contract = assignments[index][1:]
        if current_contract == prior_contract:
            continue
        prior_entry = population[index - 1]
        current_entry = population[index]
        if current_entry.session_date <= prior_entry.session_date:
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_CHRONOLOGY_REJECTED",
                "a split boundary must fall between official sessions",
            )
        prior_end = windows[prior_entry.fixture_sha256][1]
        current_start = windows[current_entry.fixture_sha256][0]
        if current_start - prior_end < minimum_boundary:
            raise EvaluationRunnerError(
                "QUALIFICATION_SPLIT_PURGE_EMBARGO_REJECTED",
                "a split boundary does not preserve purge and embargo",
            )

    untouched = tuple(
        fixture
        for fixture, partition, _ in assignments
        if partition == "untouched_oos"
    )
    folds = tuple(
        (fixture, fold_id)
        for fixture, partition, fold_id in assignments
        if partition == "walk_forward_oos" and fold_id is not None
    )
    return untouched, folds


def _load_qualification(
    document: Mapping[str, object],
    *,
    manifest_root: Path,
    sessions: Sequence[LoadedReplay],
) -> QualificationEvidence:
    expected = {
        "schema_version",
        "artifact_type",
        "population_manifest",
        "split_manifest",
        "criteria_sha256",
        "denominator_fixture_sha256s",
        "oos_fixture_sha256s",
        "untouched_fixture_sha256s",
        "fold_assignments",
        "integrity_violations",
        "post_hoc_changes",
    }
    _exact_keys(document, expected, "qualification evidence")
    if (
        document.get("schema_version") != QUALIFICATION_SCHEMA_VERSION
        or document.get("artifact_type") != QUALIFICATION_ARTIFACT_TYPE
    ):
        raise EvaluationRunnerError("QUALIFICATION_IDENTITY", "qualification evidence identity changed")
    population_reference = _mapping(
        document.get("population_manifest"),
        "population manifest reference",
    )
    _, population_sha256, population_document = _verified_json_reference(
        manifest_root,
        population_reference,
        maximum_bytes=MAX_EVIDENCE_BYTES,
        label="population manifest",
    )
    population = _load_population_manifest(
        population_document,
        sessions,
        manifest_root=manifest_root,
    )
    split_reference = _mapping(
        document.get("split_manifest"),
        "split manifest reference",
    )
    _, split_sha256, split_document = _verified_json_reference(
        manifest_root,
        split_reference,
        maximum_bytes=MAX_EVIDENCE_BYTES,
        label="split manifest",
    )
    untouched_from_split, folds_from_split = _load_split_manifest(
        split_document,
        population_manifest_sha256=population_sha256,
        population=population,
        sessions=sessions,
    )
    folds_raw = document.get("fold_assignments")
    if not isinstance(folds_raw, list) or len(folds_raw) > MAX_FIXTURES:
        raise EvaluationRunnerError("QUALIFICATION_SCHEMA", "fold assignments are invalid")
    folds: list[tuple[str, str]] = []
    for row in folds_raw:
        item = _mapping(row, "fold assignment")
        _exact_keys(item, {"fixture_sha256", "fold_id"}, "fold assignment")
        folds.append(
            (
                _require_sha256(item.get("fixture_sha256"), "fold fixture"),
                _text(item.get("fold_id"), "fold_id", maximum=128),
            )
        )
    population_hashes = tuple(entry.fixture_sha256 for entry in population)
    denominator_hashes = tuple(
        _require_sha256(value, "denominator fixture")
        for value in _text_list(
            document.get("denominator_fixture_sha256s"),
            "denominator_fixture_sha256s",
        )
    )
    oos_hashes = tuple(
        _require_sha256(value, "OOS fixture")
        for value in _text_list(
            document.get("oos_fixture_sha256s"),
            "oos_fixture_sha256s",
        )
    )
    untouched_hashes = tuple(
        _require_sha256(value, "untouched fixture")
        for value in _text_list(
            document.get("untouched_fixture_sha256s"),
            "untouched_fixture_sha256s",
        )
    )
    if (
        denominator_hashes != population_hashes
        or oos_hashes != population_hashes
        or untouched_hashes != untouched_from_split
        or tuple(folds) != folds_from_split
    ):
        raise EvaluationRunnerError(
            "QUALIFICATION_SPLIT_MISMATCH",
            "qualification evidence does not reproduce its population and split manifests",
        )
    try:
        return QualificationEvidence(
            population_manifest_sha256=population_sha256,
            split_manifest_sha256=split_sha256,
            criteria_sha256=_require_sha256(document.get("criteria_sha256"), "criteria"),
            denominator_fixture_sha256s=denominator_hashes,
            oos_fixture_sha256s=oos_hashes,
            untouched_fixture_sha256s=untouched_hashes,
            fold_assignments=tuple(folds),
            integrity_violations=_text_list(
                document.get("integrity_violations"), "integrity_violations"
            ),
            post_hoc_changes=_text_list(document.get("post_hoc_changes"), "post_hoc_changes"),
        )
    except EvaluationBundleError as exc:
        raise EvaluationRunnerError(
            "QUALIFICATION_REJECTED", "qualification evidence failed validation"
        ) from exc


def _load_variant(
    document: Mapping[str, object],
    *,
    manifest_root: Path,
) -> _ValidatedVariant:
    expected = {
        "schema_version",
        "artifact_type",
        "variant_id",
        "parameter_name",
        "direction",
        "registered_at_utc",
        "ledger_entry_sha256",
        "registration_origin",
        "ledger_scope",
        "results_observed_before_registration",
        "experiment_ledger",
        "ledger_record_sha256",
        "ledger_sequence",
    }
    _exact_keys(document, expected, "parameter variant")
    if (
        document.get("schema_version") != VARIANT_SCHEMA_VERSION
        or document.get("artifact_type") != VARIANT_ARTIFACT_TYPE
        or not isinstance(document.get("results_observed_before_registration"), bool)
    ):
        raise EvaluationRunnerError("VARIANT_IDENTITY", "parameter variant identity changed")
    try:
        registration = RegisteredParameterVariant(
            variant_id=_text(document.get("variant_id"), "variant_id", maximum=128),
            parameter_name=_text(document.get("parameter_name"), "parameter_name"),
            direction=_text(document.get("direction"), "direction"),
            registered_at_utc=_utc_timestamp(
                document.get("registered_at_utc"), "registered_at_utc"
            ),
            ledger_entry_sha256=_require_sha256(
                document.get("ledger_entry_sha256"), "ledger_entry_sha256"
            ),
            registration_origin=_text(
                document.get("registration_origin"), "registration_origin"
            ),
            ledger_scope=_text(document.get("ledger_scope"), "ledger_scope"),
            results_observed_before_registration=bool(
                document.get("results_observed_before_registration")
            ),
        )
    except EvaluationBundleError as exc:
        raise EvaluationRunnerError("VARIANT_REJECTED", "parameter variant failed validation") from exc
    ledger_reference = _mapping(
        document.get("experiment_ledger"),
        "parameter variant experiment ledger reference",
    )
    ledger_sha256, ledger_records = _verified_experiment_ledger_reference(
        manifest_root,
        ledger_reference,
    )
    ledger_sequence = _positive_integer(
        document.get("ledger_sequence"),
        "parameter variant ledger sequence",
    )
    if ledger_sequence > len(ledger_records):
        raise EvaluationRunnerError(
            "VARIANT_LEDGER_REJECTED",
            "parameter variant ledger sequence is absent",
        )
    ledger_record = ledger_records[ledger_sequence - 1]
    ledger_record_sha256 = _require_sha256(
        document.get("ledger_record_sha256"),
        "parameter variant ledger record SHA-256",
    )
    expected_record_keys = {
        "ledger_schema_version",
        "ledger_scope",
        "record_id",
        "record_type",
        "recorded_at_utc",
        "previous_record_sha256",
        "record_hash_scope",
        "record_sha256",
        "registration_origin",
        "variant_id",
        "parameter_name",
        "direction",
        "registration_payload_sha256",
        "population_accessed_before_registration",
        "split_accessed_before_registration",
        "results_observed_before_registration",
        "result_status",
    }
    _exact_keys(
        ledger_record,
        expected_record_keys,
        "parameter variant ledger record",
    )
    if (
        ledger_record.get("record_type") != PARAMETER_VARIANT_LEDGER_RECORD_TYPE
        or ledger_record.get("record_sha256") != ledger_record_sha256
        or ledger_record.get("variant_id") != registration.variant_id
        or ledger_record.get("parameter_name") != registration.parameter_name
        or ledger_record.get("direction") != registration.direction
        or ledger_record.get("registration_payload_sha256")
        != registration.ledger_entry_sha256
        or _utc_timestamp(
            ledger_record.get("recorded_at_utc"),
            "parameter variant ledger registration time",
        )
        != registration.registered_at_utc
        or ledger_record.get("registration_origin") != "HUMAN_PRE_REGISTERED"
        or ledger_record.get("ledger_scope") != EXPERIMENT_LEDGER_SCOPE
        or ledger_record.get("population_accessed_before_registration") is not False
        or ledger_record.get("split_accessed_before_registration") is not False
        or ledger_record.get("results_observed_before_registration") is not False
        or ledger_record.get("result_status") != "NOT_EVALUATED"
    ):
        raise EvaluationRunnerError(
            "VARIANT_PREREGISTRATION_REJECTED",
            "parameter variant was not ledgered before population, split, and result access",
        )
    return _ValidatedVariant(
        registration=registration,
        ledger_sha256=ledger_sha256,
        ledger_record_sha256=ledger_record_sha256,
        ledger_sequence=ledger_sequence,
        validation_status="RUNNER_VALIDATED_PRE_ACCESS_PREREGISTRATION",
        population_accessed_before_registration=False,
        split_accessed_before_registration=False,
        results_observed_before_registration=False,
        result_status="NOT_EVALUATED",
    )


def _authoritative_hashes() -> tuple[str, str]:
    protocol_raw = _read_direct_file(
        DEFAULT_PROTOCOL_PATH, maximum_bytes=MAX_EVIDENCE_BYTES, label="strategy protocol"
    )
    criteria_raw = _read_direct_file(
        DEFAULT_CRITERIA_PATH, maximum_bytes=MAX_EVIDENCE_BYTES, label="advancement criteria"
    )
    protocol = _parse_json(protocol_raw, "strategy protocol")
    try:
        validate_protocol_document(protocol)
    except Exception as exc:
        raise EvaluationRunnerError(
            "PROTOCOL_REJECTED", "the authoritative strategy protocol failed validation"
        ) from exc
    return protocol_document_sha256(protocol), _sha256_bytes(criteria_raw)


def _publication_reference(
    manifest_root: Path,
    source_path: Path,
    *,
    maximum_bytes: int,
    label: str,
) -> tuple[dict[str, str], dict[str, Any]]:
    """Return one verified root-relative reference for manifest publication."""

    root = _absolute(manifest_root)
    candidate = _absolute(source_path)
    _reject_link_components(root)
    try:
        relative = candidate.relative_to(root)
    except ValueError as exc:
        raise EvaluationRunnerError(
            "PATH_ESCAPE", f"{label} is outside the manifest root"
        ) from exc
    if not relative.parts:
        raise EvaluationRunnerError("PATH_REJECTED", f"{label} must be a file below the root")
    relative_text = PurePosixPath(*relative.parts).as_posix()
    raw = _read_direct_file(candidate, maximum_bytes=maximum_bytes, label=label)
    document = _parse_json(raw, label)
    if raw != _canonical_bytes(document):
        raise EvaluationRunnerError("NONCANONICAL_JSON", f"{label} is not canonical JSON")
    digest = _sha256_bytes(raw)
    if digest not in candidate.name:
        raise EvaluationRunnerError(
            "CONTENT_ADDRESS_MISSING", f"{label} filename does not contain its SHA-256"
        )
    reference = {"path": relative_text, "sha256": digest}
    # Exercise the same path normalization used by the reader before the
    # manifest is published, so writer and reader cannot disagree.
    verified_path, verified_digest = _reference_path(root, reference, label=label)
    if verified_path != candidate or verified_digest != digest:
        raise EvaluationRunnerError("PATH_REJECTED", f"{label} path is not stable")
    return reference, document


def _publish_input_bytes(directory: Path, content: bytes) -> Path:
    digest = _sha256_bytes(content)
    target = directory / f"evaluation-input-{digest}.json"
    if target.exists():
        existing = _read_direct_file(
            target, maximum_bytes=MAX_MANIFEST_BYTES, label="evaluation input manifest"
        )
        if existing != content:
            raise EvaluationRunnerError(
                "IMMUTABLE_MANIFEST_CONFLICT", "content-addressed input manifest differs"
            )
        return target
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory, prefix=f".{digest}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            existing = _read_direct_file(
                target,
                maximum_bytes=MAX_MANIFEST_BYTES,
                label="evaluation input manifest",
            )
            if existing != content:
                raise EvaluationRunnerError(
                    "IMMUTABLE_MANIFEST_CONFLICT",
                    "input manifest publication raced with different bytes",
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    _fsync_directory(directory)
    return target


def publish_evaluation_input_manifest(
    manifest_root: Path,
    fixture_paths: Sequence[Path],
    qualification_path: Path | None = None,
    registered_variant_paths: Sequence[Path] = (),
) -> Path:
    """Validate offline inputs and immutably publish the strict runner manifest.

    Every source must already be canonical, content addressed, direct, and
    located at or below ``manifest_root``.  Input ordering has no effect on the
    published bytes or path.
    """

    if not 1 <= len(fixture_paths) <= MAX_FIXTURES:
        raise EvaluationRunnerError("FIXTURE_COUNT_REJECTED", "fixture count is outside its bound")
    if len(registered_variant_paths) > MAX_VARIANTS:
        raise EvaluationRunnerError("VARIANT_COUNT_REJECTED", "variant count is outside its bound")
    root = _ensure_output_directory(manifest_root)

    # Preregistration is verified before this process opens any fixture,
    # population, split, or result input.  The ledger record also attests that
    # those evidence classes had not been accessed before registration.
    variant_entries: list[tuple[dict[str, str], _ValidatedVariant]] = []
    for index, path in enumerate(registered_variant_paths):
        reference, document = _publication_reference(
            root,
            Path(path),
            maximum_bytes=MAX_EVIDENCE_BYTES,
            label=f"registered parameter variant[{index}]",
        )
        variant_entries.append(
            (
                reference,
                _load_variant(document, manifest_root=root),
            )
        )
    variant_references = tuple(
        sorted(
            (entry[0] for entry in variant_entries),
            key=lambda item: (item["sha256"], item["path"]),
        )
    )
    validated_variants = tuple(entry[1] for entry in variant_entries)
    variants = tuple(item.registration for item in validated_variants)
    if (
        len({item["sha256"] for item in variant_references}) != len(variant_references)
        or len({item.variant_id for item in variants}) != len(variants)
        or len({(item.parameter_name, item.direction) for item in variants})
        != len(variants)
        or len({item.ledger_record_sha256 for item in validated_variants})
        != len(validated_variants)
        or len({item.ledger_sha256 for item in validated_variants}) > 1
        or len({item.ledger_sequence for item in validated_variants})
        != len(validated_variants)
    ):
        raise EvaluationRunnerError("DUPLICATE_VARIANT", "registered variants are not unique")

    fixture_entries: list[tuple[dict[str, str], LoadedReplay]] = []
    for index, path in enumerate(fixture_paths):
        reference, _ = _publication_reference(
            root,
            Path(path),
            maximum_bytes=MAX_FIXTURE_BYTES,
            label=f"fixture[{index}]",
        )
        try:
            loaded = load_replay_fixture(_absolute(Path(path)))
        except Exception as exc:
            raise EvaluationRunnerError(
                "FIXTURE_REJECTED", "a replay fixture failed strict loading"
            ) from exc
        if loaded.fixture_sha256 != reference["sha256"]:
            raise EvaluationRunnerError("FIXTURE_HASH_MISMATCH", "loaded fixture hash changed")
        fixture_entries.append((reference, loaded))
    fixture_references = tuple(
        sorted(
            (entry[0] for entry in fixture_entries),
            key=lambda item: (item["sha256"], item["path"]),
        )
    )
    if len({item["sha256"] for item in fixture_references}) != len(fixture_references):
        raise EvaluationRunnerError("DUPLICATE_FIXTURE", "duplicate fixtures are forbidden")
    opportunity_cells: set[tuple[str, str]] = set()
    for _, loaded in fixture_entries:
        symbols = {event.symbol for event in loaded.events if event.symbol is not None}
        cell = (loaded.events[0].session_id, next(iter(symbols)))
        if cell in opportunity_cells:
            raise EvaluationRunnerError(
                "DUPLICATE_OPPORTUNITY", "duplicate symbol/session opportunities are forbidden"
            )
        opportunity_cells.add(cell)

    protocol_sha256, criteria_sha256 = _authoritative_hashes()
    qualification_reference: dict[str, str] | None = None
    if qualification_path is not None:
        qualification_reference, qualification_document = _publication_reference(
            root,
            Path(qualification_path),
            maximum_bytes=MAX_EVIDENCE_BYTES,
            label="qualification evidence",
        )
        qualification = _load_qualification(
            qualification_document,
            manifest_root=root,
            sessions=tuple(loaded for _, loaded in fixture_entries),
        )
        fixture_hashes = {item["sha256"] for item in fixture_references}
        if (
            qualification.criteria_sha256 != criteria_sha256
            or set(qualification.denominator_fixture_sha256s) != fixture_hashes
            or set(qualification.oos_fixture_sha256s) != fixture_hashes
            or not set(qualification.untouched_fixture_sha256s).issubset(fixture_hashes)
            or not {fixture for fixture, _ in qualification.fold_assignments}.issubset(
                fixture_hashes
            )
        ):
            raise EvaluationRunnerError(
                "QUALIFICATION_BINDING_MISMATCH",
                "qualification evidence does not bind the exact fixture population",
            )

    document: dict[str, object] = {
        "schema_version": INPUT_SCHEMA_VERSION,
        "artifact_type": INPUT_ARTIFACT_TYPE,
        "protocol_sha256": protocol_sha256,
        "criteria_sha256": criteria_sha256,
        "evaluator_implementation_sha256": evaluator_implementation_sha256(),
        "authority": dict(_INPUT_AUTHORITY),
        "fixtures": list(fixture_references),
        "qualification_evidence": qualification_reference,
        "registered_parameter_variants": list(variant_references),
    }
    encoded = _canonical_bytes(document)
    if len(encoded) > MAX_MANIFEST_BYTES:
        raise EvaluationRunnerError("FILE_SIZE_REJECTED", "evaluation input manifest is too large")
    destination = _publish_input_bytes(root, encoded)
    # The published file must round-trip through the independent strict reader.
    loaded_manifest = load_evaluation_input_manifest(destination)
    if loaded_manifest.manifest_sha256 != _sha256_bytes(encoded):
        raise EvaluationRunnerError("MANIFEST_HASH_MISMATCH", "published manifest hash changed")
    return destination


def load_evaluation_input_manifest(path: Path) -> EvaluationInput:
    """Strictly load a content-addressed offline evaluation manifest."""

    manifest_path = _absolute(path)
    match = _MANIFEST_NAME.fullmatch(manifest_path.name)
    if match is None:
        raise EvaluationRunnerError(
            "MANIFEST_NAME_REJECTED", "input manifest filename is not content addressed"
        )
    raw = _read_direct_file(
        manifest_path, maximum_bytes=MAX_MANIFEST_BYTES, label="evaluation input manifest"
    )
    manifest_sha256 = _sha256_bytes(raw)
    if manifest_sha256 != match.group("sha256"):
        raise EvaluationRunnerError(
            "MANIFEST_HASH_MISMATCH", "input manifest filename hash does not match"
        )
    document = _parse_json(raw, "evaluation input manifest")
    if raw != _canonical_bytes(document):
        raise EvaluationRunnerError(
            "MANIFEST_NOT_CANONICAL", "input manifest is not canonical JSON"
        )
    _exact_keys(
        document,
        {
            "schema_version",
            "artifact_type",
            "protocol_sha256",
            "criteria_sha256",
            "evaluator_implementation_sha256",
            "authority",
            "fixtures",
            "qualification_evidence",
            "registered_parameter_variants",
        },
        "evaluation input manifest",
    )
    if (
        document.get("schema_version") != INPUT_SCHEMA_VERSION
        or document.get("artifact_type") != INPUT_ARTIFACT_TYPE
        or document.get("authority") != _INPUT_AUTHORITY
    ):
        raise EvaluationRunnerError("MANIFEST_IDENTITY", "evaluation input identity changed")
    protocol_sha256 = _require_sha256(document.get("protocol_sha256"), "protocol_sha256")
    criteria_sha256 = _require_sha256(document.get("criteria_sha256"), "criteria_sha256")
    implementation_sha256 = _require_sha256(
        document.get("evaluator_implementation_sha256"),
        "evaluator_implementation_sha256",
    )
    if implementation_sha256 != evaluator_implementation_sha256():
        raise EvaluationRunnerError(
            "EVALUATOR_IMPLEMENTATION_MISMATCH",
            "evaluation input was registered for a different evaluator implementation",
        )
    authoritative_protocol, authoritative_criteria = _authoritative_hashes()
    if (
        protocol_sha256 != authoritative_protocol
        or criteria_sha256 != authoritative_criteria
    ):
        raise EvaluationRunnerError(
            "AUTHORITATIVE_HASH_MISMATCH", "manifest does not pin the authoritative protocol"
        )

    # Validate the immutable preregistration chain before opening the replay
    # population or either split artifact.
    variants_raw = document.get("registered_parameter_variants")
    if not isinstance(variants_raw, list) or len(variants_raw) > MAX_VARIANTS:
        raise EvaluationRunnerError("VARIANT_COUNT_REJECTED", "variant count is outside its bound")
    variant_refs = tuple(_mapping(value, "variant reference") for value in variants_raw)
    variant_ref_keys = tuple(
        (
            _require_sha256(value.get("sha256"), "variant reference SHA-256"),
            _text(value.get("path"), "variant reference path", maximum=512),
        )
        for value in variant_refs
    )
    if variant_ref_keys != tuple(sorted(variant_ref_keys)):
        raise EvaluationRunnerError("VARIANT_ORDER_REJECTED", "variant references are not canonical")
    if len(variant_ref_keys) != len(set(variant_ref_keys)) or len(
        {digest for digest, _ in variant_ref_keys}
    ) != len(variant_ref_keys):
        raise EvaluationRunnerError("DUPLICATE_VARIANT", "duplicate variants are forbidden")
    validated_variants: list[_ValidatedVariant] = []
    for index, reference in enumerate(variant_refs):
        _, _, variant_document = _verified_json_reference(
            manifest_path.parent,
            reference,
            maximum_bytes=MAX_EVIDENCE_BYTES,
            label=f"registered parameter variant[{index}]",
        )
        validated_variants.append(
            _load_variant(
                variant_document,
                manifest_root=manifest_path.parent,
            )
        )
    variants = [item.registration for item in validated_variants]
    if (
        len({item.variant_id for item in variants}) != len(variants)
        or len({(item.parameter_name, item.direction) for item in variants})
        != len(variants)
        or len({item.ledger_record_sha256 for item in validated_variants})
        != len(validated_variants)
        or len({item.ledger_sha256 for item in validated_variants}) > 1
        or len({item.ledger_sequence for item in validated_variants})
        != len(validated_variants)
    ):
        raise EvaluationRunnerError("DUPLICATE_VARIANT", "registered variants are not unique")
    variant_ledger_evidence = tuple(
        ParameterVariantLedgerEvidence(
            variant_id=item.registration.variant_id,
            ledger_sha256=item.ledger_sha256,
            ledger_record_sha256=item.ledger_record_sha256,
            ledger_sequence=item.ledger_sequence,
            validation_status=item.validation_status,
            population_accessed_before_registration=(
                item.population_accessed_before_registration
            ),
            split_accessed_before_registration=item.split_accessed_before_registration,
            results_observed_before_registration=(
                item.results_observed_before_registration
            ),
            result_status=item.result_status,
        )
        for item in sorted(
            validated_variants,
            key=lambda value: value.registration.variant_id,
        )
    )

    fixtures_raw = document.get("fixtures")
    if not isinstance(fixtures_raw, list) or not 1 <= len(fixtures_raw) <= MAX_FIXTURES:
        raise EvaluationRunnerError("FIXTURE_COUNT_REJECTED", "fixture count is outside its bound")
    fixture_refs = tuple(_mapping(value, "fixture reference") for value in fixtures_raw)
    fixture_ref_keys = tuple(
        (
            _require_sha256(value.get("sha256"), "fixture reference SHA-256"),
            _text(value.get("path"), "fixture reference path", maximum=512),
        )
        for value in fixture_refs
    )
    if fixture_ref_keys != tuple(sorted(fixture_ref_keys)):
        raise EvaluationRunnerError("FIXTURE_ORDER_REJECTED", "fixture references are not canonical")
    if len(fixture_ref_keys) != len(set(fixture_ref_keys)) or len(
        {digest for digest, _ in fixture_ref_keys}
    ) != len(fixture_ref_keys):
        raise EvaluationRunnerError("DUPLICATE_FIXTURE", "duplicate fixture references are forbidden")

    sessions: list[LoadedReplay] = []
    for index, reference in enumerate(fixture_refs):
        fixture_path, expected, _ = _verified_json_reference(
            manifest_path.parent,
            reference,
            maximum_bytes=MAX_FIXTURE_BYTES,
            label=f"fixture[{index}]",
        )
        try:
            loaded = load_replay_fixture(fixture_path)
        except Exception as exc:
            raise EvaluationRunnerError(
                "FIXTURE_REJECTED", "a replay fixture failed strict loading"
            ) from exc
        if loaded.fixture_sha256 != expected:
            raise EvaluationRunnerError("FIXTURE_HASH_MISMATCH", "loaded fixture hash changed")
        sessions.append(loaded)

    qualification: QualificationEvidence | None = None
    qualification_raw = document.get("qualification_evidence")
    if qualification_raw is not None:
        reference = _mapping(qualification_raw, "qualification reference")
        _, _, qualification_document = _verified_json_reference(
            manifest_path.parent,
            reference,
            maximum_bytes=MAX_EVIDENCE_BYTES,
            label="qualification evidence",
        )
        qualification = _load_qualification(
            qualification_document,
            manifest_root=manifest_path.parent,
            sessions=tuple(sessions),
        )
        fixture_hashes = {session.fixture_sha256 for session in sessions}
        if (
            qualification.criteria_sha256 != criteria_sha256
            or set(qualification.denominator_fixture_sha256s) != fixture_hashes
            or set(qualification.oos_fixture_sha256s) != fixture_hashes
            or not set(qualification.untouched_fixture_sha256s).issubset(fixture_hashes)
            or not {fixture for fixture, _ in qualification.fold_assignments}.issubset(
                fixture_hashes
            )
        ):
            raise EvaluationRunnerError(
                "QUALIFICATION_BINDING_MISMATCH",
                "qualification evidence does not bind the exact fixture population",
            )

    return EvaluationInput(
        manifest_path=manifest_path,
        manifest_sha256=manifest_sha256,
        protocol_sha256=protocol_sha256,
        criteria_sha256=criteria_sha256,
        evaluator_implementation_sha256=implementation_sha256,
        sessions=tuple(sessions),
        qualification_evidence=qualification,
        registered_parameter_variants=tuple(variants),
        parameter_variant_ledger_evidence=variant_ledger_evidence,
    )


def _ensure_output_directory(path: Path) -> Path:
    destination = _absolute(path)
    _reject_link_components(destination.parent)
    destination.mkdir(parents=True, exist_ok=True)
    _reject_link_components(destination)
    metadata = destination.lstat()
    if not stat.S_ISDIR(metadata.st_mode):
        raise EvaluationRunnerError("OUTPUT_DIRECTORY_REJECTED", "output path is not a directory")
    return destination


def _fsync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _publish_immutable(directory: Path, content: bytes) -> tuple[Path, str]:
    if not 1 <= len(content) <= MAX_ARTIFACT_BYTES:
        raise EvaluationRunnerError("ARTIFACT_SIZE_REJECTED", "evaluation artifact is too large")
    digest = _sha256_bytes(content)
    target = directory / f"evaluation-bundle-{digest}.json"
    if target.exists():
        existing = _read_direct_file(
            target, maximum_bytes=MAX_ARTIFACT_BYTES, label="evaluation artifact"
        )
        if existing != content:
            raise EvaluationRunnerError(
                "IMMUTABLE_ARTIFACT_CONFLICT", "content-addressed evaluation artifact differs"
            )
        return target, digest
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory, prefix=f".{digest}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            existing = _read_direct_file(
                target, maximum_bytes=MAX_ARTIFACT_BYTES, label="evaluation artifact"
            )
            if existing != content:
                raise EvaluationRunnerError(
                    "IMMUTABLE_ARTIFACT_CONFLICT",
                    "evaluation publication raced with different bytes",
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    _fsync_directory(directory)
    return target, digest


def _publish_latest(directory: Path, document: Mapping[str, object]) -> Path:
    path = directory / "latest.json"
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        metadata = None
    if metadata is not None and (
        _is_link(path)
        or not stat.S_ISREG(metadata.st_mode)
        or metadata.st_nlink != 1
    ):
        raise EvaluationRunnerError(
            "LATEST_POINTER_REJECTED", "latest pointer is not a direct file"
        )
    encoded = _canonical_bytes(document)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory, prefix=".latest.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _fsync_directory(directory)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return path


def load_latest_evaluation(state_root: Path) -> PublishedEvaluation:
    """Verify and return the latest immutable offline evaluation projection."""

    evaluation_root = _absolute(state_root) / "research" / "evaluations"
    pointer_path = evaluation_root / "latest.json"
    if not pointer_path.exists() and not _is_link(pointer_path):
        raise EvaluationRunnerError(
            "LATEST_POINTER_MISSING", "latest evaluation pointer is missing"
        )
    pointer_raw = _read_direct_file(
        pointer_path,
        maximum_bytes=MAX_MANIFEST_BYTES,
        label="latest evaluation pointer",
    )
    pointer = _parse_json(pointer_raw, "latest evaluation pointer")
    if pointer_raw != _canonical_bytes(pointer):
        raise EvaluationRunnerError(
            "LATEST_POINTER_REJECTED", "latest evaluation pointer is not canonical"
        )
    _exact_keys(
        pointer,
        {
            "schema_version",
            "artifact_type",
            "artifact_relative_path",
            "artifact_sha256",
            "input_manifest_sha256",
            "evaluator_implementation_sha256",
            "bundle_sha256",
            "gate_result",
            "authority",
            "activity",
        },
        "latest evaluation pointer",
    )
    artifact_sha256 = _require_sha256(
        pointer.get("artifact_sha256"), "latest artifact SHA-256"
    )
    input_manifest_sha256 = _require_sha256(
        pointer.get("input_manifest_sha256"), "latest input manifest SHA-256"
    )
    implementation_sha256 = _require_sha256(
        pointer.get("evaluator_implementation_sha256"),
        "latest evaluator implementation SHA-256",
    )
    if implementation_sha256 != evaluator_implementation_sha256():
        raise EvaluationRunnerError(
            "EVALUATOR_IMPLEMENTATION_MISMATCH",
            "latest evaluation was produced by a different evaluator implementation",
        )
    bundle_sha256 = _require_sha256(
        pointer.get("bundle_sha256"), "latest bundle SHA-256"
    )
    gate_result = _text(pointer.get("gate_result"), "latest gate result")
    expected_relative = f"artifacts/evaluation-bundle-{artifact_sha256}.json"
    if (
        pointer.get("schema_version") != OUTPUT_SCHEMA_VERSION
        or pointer.get("artifact_type") != LATEST_POINTER_TYPE
        or pointer.get("artifact_relative_path") != expected_relative
        or pointer.get("authority") != _INPUT_AUTHORITY
        or pointer.get("activity") != _ZERO_ACTIVITY
        or gate_result
        not in {
            "FAIL_TO_ADVANCE",
            "PASS_CRITERIA_ONLY_PENDING_EXPLICIT_HUMAN_DECISION",
        }
    ):
        raise EvaluationRunnerError(
            "LATEST_POINTER_REJECTED", "latest evaluation pointer lost lineage or authority"
        )

    artifact_path = evaluation_root / "artifacts" / (
        f"evaluation-bundle-{artifact_sha256}.json"
    )
    artifact_raw = _read_direct_file(
        artifact_path,
        maximum_bytes=MAX_ARTIFACT_BYTES,
        label="latest evaluation artifact",
    )
    if _sha256_bytes(artifact_raw) != artifact_sha256:
        raise EvaluationRunnerError(
            "ARTIFACT_HASH_MISMATCH", "latest evaluation artifact hash does not match"
        )
    artifact = _parse_json(artifact_raw, "latest evaluation artifact")
    if artifact_raw != _canonical_bytes(artifact):
        raise EvaluationRunnerError(
            "ARTIFACT_REJECTED", "latest evaluation artifact is not canonical"
        )
    _exact_keys(
        artifact,
        {
            "schema_version",
            "artifact_type",
            "input_manifest_sha256",
            "evaluator_implementation_sha256",
            "authority",
            "activity",
            "bundle",
        },
        "latest evaluation artifact",
    )
    bundle = _mapping(artifact.get("bundle"), "latest evaluation bundle")
    gate = _mapping(bundle.get("gate_evaluation"), "latest evaluation gate")
    fixtures_raw = bundle.get("fixture_sha256s")
    if (
        not isinstance(fixtures_raw, list)
        or not fixtures_raw
        or any(
            not isinstance(value, str) or _SHA256.fullmatch(value) is None
            for value in fixtures_raw
        )
        or len(fixtures_raw) != len(set(fixtures_raw))
    ):
        raise EvaluationRunnerError(
            "ARTIFACT_REJECTED", "latest evaluation fixture lineage is invalid"
        )
    fixture_sha256s = tuple(str(value) for value in fixtures_raw)
    zero_fields = (
        bundle.get("broker_clients_constructed"),
        bundle.get("order_intents_created"),
        bundle.get("client_order_ids_created"),
        bundle.get("submissions"),
        bundle.get("cancellations"),
        bundle.get("replacements"),
        bundle.get("position_mutations"),
    )
    if (
        artifact.get("schema_version") != OUTPUT_SCHEMA_VERSION
        or artifact.get("artifact_type") != OUTPUT_ARTIFACT_TYPE
        or artifact.get("input_manifest_sha256") != input_manifest_sha256
        or artifact.get("evaluator_implementation_sha256") != implementation_sha256
        or artifact.get("authority") != _INPUT_AUTHORITY
        or artifact.get("activity") != _ZERO_ACTIVITY
        or bundle.get("bundle_sha256") != bundle_sha256
        or bundle.get("edge_status") != "NO_EDGE_CLAIM"
        or bundle.get("adaptive_model_authority") != "SHADOW_ONLY"
        or bundle.get("live_money_execution") != "FORBIDDEN"
        or bundle.get("automatic_promotion") is not False
        or any(value != 0 for value in zero_fields)
        or gate.get("result") != gate_result
    ):
        raise EvaluationRunnerError(
            "ARTIFACT_REJECTED", "latest evaluation artifact lost lineage or authority"
        )
    return PublishedEvaluation(
        artifact_path=artifact_path,
        artifact_sha256=artifact_sha256,
        latest_pointer_path=pointer_path,
        input_manifest_sha256=input_manifest_sha256,
        evaluator_implementation_sha256=implementation_sha256,
        bundle_sha256=bundle_sha256,
        gate_result=gate_result,
        fixture_sha256s=fixture_sha256s,
    )


def run_evaluation(manifest_path: Path, state_root: Path) -> PublishedEvaluation:
    """Evaluate verified fixtures and publish one immutable offline bundle."""

    inputs = load_evaluation_input_manifest(manifest_path)
    try:
        retained = load_latest_evaluation(state_root)
    except EvaluationRunnerError as exc:
        if exc.reason_code not in {
            "LATEST_POINTER_MISSING",
            "EVALUATOR_IMPLEMENTATION_MISMATCH",
        }:
            raise
    else:
        if retained.input_manifest_sha256 == inputs.manifest_sha256:
            expected_fixtures = tuple(
                sorted(session.fixture_sha256 for session in inputs.sessions)
            )
            if tuple(sorted(retained.fixture_sha256s)) != expected_fixtures:
                raise EvaluationRunnerError(
                    "RETAINED_LINEAGE_MISMATCH",
                    "retained evaluation fixture lineage differs from its input",
                )
            return retained
    try:
        bundle = build_evaluation_bundle(
            inputs.sessions,
            registered_parameter_variants=inputs.registered_parameter_variants,
            parameter_variant_ledger_evidence=(
                inputs.parameter_variant_ledger_evidence
            ),
            qualification_evidence=inputs.qualification_evidence,
            protocol_path=DEFAULT_PROTOCOL_PATH,
            criteria_path=DEFAULT_CRITERIA_PATH,
        )
    except Exception as exc:
        raise EvaluationRunnerError(
            "EVALUATION_REJECTED", "offline evaluation bundle construction failed"
        ) from exc
    if (
        bundle.protocol_sha256 != inputs.protocol_sha256
        or bundle.criteria_sha256 != inputs.criteria_sha256
        or bundle.edge_status != "NO_EDGE_CLAIM"
        or bundle.adaptive_model_authority != "SHADOW_ONLY"
        or bundle.live_money_execution != "FORBIDDEN"
        or bundle.automatic_promotion
        or any(
            value != 0
            for value in (
                bundle.broker_clients_constructed,
                bundle.order_intents_created,
                bundle.client_order_ids_created,
                bundle.submissions,
                bundle.cancellations,
                bundle.replacements,
                bundle.position_mutations,
            )
        )
    ):
        raise EvaluationRunnerError(
            "AUTHORITY_VIOLATION", "evaluation output attempted to acquire trading authority"
        )

    artifact_document: dict[str, object] = {
        "schema_version": OUTPUT_SCHEMA_VERSION,
        "artifact_type": OUTPUT_ARTIFACT_TYPE,
        "input_manifest_sha256": inputs.manifest_sha256,
        "evaluator_implementation_sha256": inputs.evaluator_implementation_sha256,
        "authority": dict(_INPUT_AUTHORITY),
        "activity": dict(_ZERO_ACTIVITY),
        "bundle": bundle.to_dict(),
    }
    encoded = _canonical_bytes(artifact_document)
    output_directory = _ensure_output_directory(
        _absolute(state_root) / "research" / "evaluations"
    )
    artifact_directory = _ensure_output_directory(output_directory / "artifacts")
    artifact_path, artifact_sha256 = _publish_immutable(artifact_directory, encoded)
    pointer_document: dict[str, object] = {
        "schema_version": OUTPUT_SCHEMA_VERSION,
        "artifact_type": LATEST_POINTER_TYPE,
        "artifact_relative_path": f"artifacts/{artifact_path.name}",
        "artifact_sha256": artifact_sha256,
        "input_manifest_sha256": inputs.manifest_sha256,
        "evaluator_implementation_sha256": inputs.evaluator_implementation_sha256,
        "bundle_sha256": bundle.bundle_sha256,
        "gate_result": bundle.gate_evaluation.result,
        "authority": dict(_INPUT_AUTHORITY),
        "activity": dict(_ZERO_ACTIVITY),
    }
    latest_path = _publish_latest(output_directory, pointer_document)
    return PublishedEvaluation(
        artifact_path=artifact_path,
        artifact_sha256=artifact_sha256,
        latest_pointer_path=latest_path,
        input_manifest_sha256=inputs.manifest_sha256,
        evaluator_implementation_sha256=inputs.evaluator_implementation_sha256,
        bundle_sha256=bundle.bundle_sha256,
        gate_result=bundle.gate_evaluation.result,
        fixture_sha256s=bundle.fixture_sha256s,
    )


def _safe_stdout(value: Mapping[str, object]) -> None:
    print(_canonical_bytes(value).decode("utf-8").rstrip("\n"))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m alpaca_bot.evaluation_runner",
        description="Build a deterministic broker-free strategy evaluation artifact.",
    )
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    arguments = parser.parse_args(argv)
    try:
        result = run_evaluation(arguments.manifest, arguments.state_root)
    except EvaluationRunnerError as exc:
        _safe_stdout(
            {
                "status": "FAILED_SAFE",
                "reason_code": exc.reason_code,
                "strategy_edge": "NO_EDGE_CLAIM",
                "adaptive_model_authority": "SHADOW_ONLY",
                "live_money_execution": "FORBIDDEN",
                "automatic_promotion": False,
                "broker_clients_constructed": 0,
                "order_mutations": 0,
            }
        )
        return 2
    except Exception:
        _safe_stdout(
            {
                "status": "FAILED_SAFE",
                "reason_code": "INTERNAL_FAILURE",
                "strategy_edge": "NO_EDGE_CLAIM",
                "adaptive_model_authority": "SHADOW_ONLY",
                "live_money_execution": "FORBIDDEN",
                "automatic_promotion": False,
                "broker_clients_constructed": 0,
                "order_mutations": 0,
            }
        )
        return 2
    _safe_stdout(
        {
            "status": "COMPLETED",
            "artifact_filename": result.artifact_path.name,
            "artifact_sha256": result.artifact_sha256,
            "input_manifest_sha256": result.input_manifest_sha256,
            "evaluator_implementation_sha256": result.evaluator_implementation_sha256,
            "bundle_sha256": result.bundle_sha256,
            "gate_result": result.gate_result,
            "strategy_edge": "NO_EDGE_CLAIM",
            "adaptive_model_authority": "SHADOW_ONLY",
            "live_money_execution": "FORBIDDEN",
            "automatic_promotion": False,
            "broker_clients_constructed": 0,
            "order_mutations": 0,
        }
    )
    return 0


__all__ = [
    "EvaluationInput",
    "EvaluationRunnerError",
    "EXPERIMENT_LEDGER_GENESIS_SHA256",
    "INPUT_ARTIFACT_TYPE",
    "INPUT_SCHEMA_VERSION",
    "LATEST_POINTER_TYPE",
    "OUTPUT_ARTIFACT_TYPE",
    "OUTPUT_SCHEMA_VERSION",
    "POPULATION_MANIFEST_ARTIFACT_TYPE",
    "POPULATION_MANIFEST_SCHEMA_VERSION",
    "PublishedEvaluation",
    "QUALIFICATION_ARTIFACT_TYPE",
    "QUALIFICATION_SCHEMA_VERSION",
    "SPLIT_MANIFEST_ARTIFACT_TYPE",
    "VARIANT_ARTIFACT_TYPE",
    "VARIANT_SCHEMA_VERSION",
    "evaluator_implementation_sha256",
    "load_evaluation_input_manifest",
    "load_latest_evaluation",
    "main",
    "publish_evaluation_input_manifest",
    "run_evaluation",
]


if __name__ == "__main__":
    raise SystemExit(main())
