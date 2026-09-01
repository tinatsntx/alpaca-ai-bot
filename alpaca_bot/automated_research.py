"""Deterministic evidence preparation for scheduled offline research.

This module is intentionally broker-neutral.  Its only provider-facing action
is a bounded invocation of the existing ``capture-history`` CLI workflow,
whose composition contains GET-only calendar and market-data adapters.  Every
fixture is re-opened through the strict replay loader and cross-checked against
its content-addressed historical-capture sidecar before it can reach nightly
label finalization or weekly research.
"""

from __future__ import annotations

import gc
import hashlib
import json
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence
from zoneinfo import ZoneInfo

from .data import Feed, canonical_sha256
from .evaluation_runner import (
    EvaluationRunnerError,
    OUTPUT_ARTIFACT_TYPE,
    OUTPUT_SCHEMA_VERSION,
    PublishedEvaluation,
    load_evaluation_input_manifest,
    publish_evaluation_input_manifest,
    run_evaluation,
)
from .fixture_io import MAX_FIXTURE_BYTES, LoadedReplay, load_replay_fixture
from .fixture_manifest import publish_fixture_manifest
from .historical_capture import (
    AVAILABILITY_ASSUMPTION_VERSION,
    BAR_INTERVAL,
    BAR_ADJUSTMENT,
    BARS_ENDPOINT,
    CALENDAR_ENDPOINT,
    CAPTURE_SCHEMA_VERSION,
    FEATURE_DERIVATION_VERSION,
    MAX_PAGES,
    MAX_SELECTED_QUOTES,
    MAX_SOURCE_EVENTS,
    MODEL_ID,
    OPENING_RANGE_DURATION,
    PAGE_SIZE,
    QUOTE_BUCKET_SECONDS,
    QUOTES_ENDPOINT,
    SIGNAL_EXPIRY,
    STRATEGY_ID,
)
from .live_shadow import REGIME_FEATURE_VERSION, RELATIVE_VOLUME_FEATURE_VERSION
from .ladder_evidence import report_only_nightly_hook
from .path_identity import absolute_path, canonical_path, path_has_link_component
from .research import IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE, load_research_report
from .render_research_capacity import (
    CGROUP_MEMORY_LIMIT_PATHS,
    MIB,
    NIGHTLY_MIN_MEMORY_BYTES,
    WEEKLY_MIN_MEMORY_BYTES,
    memory_limit_bytes,
    minimum_memory_bytes,
)
from .scalable_historical_capture import (
    BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
    BAR_GAP_FILL_CONTRACT,
    BAR_GAP_FILL_REFERENCE,
    BAR_GAP_STRATEGY_POLICY_CONTRACT,
    BAR_ORIGIN_IMPUTED,
    BAR_ORIGIN_OBSERVED,
    CAPTURE_FAILURE_REASON_CODES,
    CAPTURE_IMPLEMENTATION_FILES,
    CHUNK_COVERAGE_CONTRACT,
    IMPLEMENTATION_HASH_CONTRACT,
    MAX_QUOTE_CHUNKS,
    MAX_CONSECUTIVE_IMPUTED_BARS,
    MAX_IMPUTED_FRACTION_BPS,
    MAX_TOTAL_IMPUTED_BARS,
    MAX_TOTAL_QUOTE_PAGES,
    MAX_TOTAL_QUOTE_SOURCE_EVENTS,
    QUOTE_CHUNK_SECONDS,
    RAW_HASH_CONTRACT,
    TRANSPORT_MODE,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
CHICAGO = ZoneInfo("America/Chicago")
FIXED_RESEARCH_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
# A session block is usable once this many cohort symbols captured cleanly.
# DIA is too thinly traded on IEX to reconstruct every session inside the
# fixed bar-gap bounds, and requiring all four meant one sparse symbol kept
# the entire library empty and skipped every nightly evolution run.  Missing
# symbols stay recorded in the capture evidence rather than being imputed.
MINIMUM_RESEARCH_COHORT_SYMBOLS = 3
CAPTURE_FEED = "iex"
CAPTURE_SCENARIO = "base"
CAPTURE_SEED = 17
CAPTURE_DEADLINE_SECONDS = 900
MAX_CAPTURE_LOOKBACK_DAYS = 10
MAX_CATCHUP_SESSION_ATTEMPTS = 1
MAX_CATCHUP_SYMBOL_CAPTURES = 1
CATCHUP_LOOKBACK_CALENDAR_DAYS = 30
CATCHUP_CAPTURE_DEADLINE_SECONDS = 300
CATCHUP_PROCESS_TIMEOUT_GRACE_SECONDS = 60
CATCHUP_BRAIN_RESERVE_SECONDS = 30 * 60
BRAIN_OPERATOR_START_LOCAL_TIME = time(19, 30)
MAX_ARGV_RESEARCH_FIXTURES = 240
MAX_RESEARCH_FIXTURES = 512
MAX_AUTOMATED_WORKFLOW_ARGUMENTS = 500
MAX_AUTOMATED_WORKFLOW_ARGUMENT_CHARS = 24_000
MAX_FIXTURE_DIRECTORY_ENTRIES = 1_024
MAX_MANIFEST_BYTES = MAX_FIXTURE_BYTES
MAX_DATASET_POINTER_BYTES = 512 * 1024
MAX_DATASET_BYTES = 64 * 1024 * 1024
MAX_EVALUATION_ARTIFACT_BYTES = 256 * 1024 * 1024
MAX_TERMINAL_CATCHUP_EXCLUSION_RECORDS = 1_024
MAX_TERMINAL_CATCHUP_EXCLUSION_BYTES = 16 * 1024
AUTOMATED_RESEARCH_SCHEMA = 1
DATASET_POINTER_SCHEMA_VERSION = 2
RUNTIME_EDGE_CLAIM = "NO_EDGE_CLAIM"
AUTONOMY_RESEARCH_WORKER_AUTHORITY = "OUTER_AUTONOMY_RESEARCH_LEASE_ONLY"
RENDER_NIGHTLY_MIN_MEMORY_BYTES = NIGHTLY_MIN_MEMORY_BYTES
RENDER_WEEKLY_MIN_MEMORY_BYTES = WEEKLY_MIN_MEMORY_BYTES
RENDER_CGROUP_MEMORY_LIMIT_PATHS = CGROUP_MEMORY_LIMIT_PATHS
DATASET_REJECTION_REASON_CODE_ORDER = (
    "IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",
    "IMPUTED_ENTRY_MARK_FORBIDDEN",
    "IMPUTED_OUTCOME_MARK_FORBIDDEN",
    "NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING",
    "NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING",
    "RESOURCE_BOUNDED_FIXTURE_DEFERRED",
)
DATASET_REJECTION_REASON_CODES = frozenset(DATASET_REJECTION_REASON_CODE_ORDER)
_DATASET_POINTER_KEYS = frozenset(
    {
        "schema_version",
        "status",
        "dataset_id",
        "dataset_sha256",
        "dataset_path",
        "observation_count",
        "fixture_count",
        "fixture_partition_complete",
        "no_candidate_session_count",
        "no_candidate_fixture_sha256s",
        "rejected_fixture_count",
        "rejected_fixtures",
        "fixture_sha256s",
        "labeled_fixture_sha256s",
        "feature_schema",
        "as_of_utc",
        "label_source",
        "paper_fills_used_as_labels",
        "provider_calls",
        "orders_submitted",
    }
)
TERMINAL_CATCHUP_FAILURE_REASON_CODES = frozenset(
    {
        "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID",
        "CAPTURE_FIXTURE_SIZE_BOUND_EXCEEDED",
        "CAPTURE_FULL_SESSION_QUOTES_INCOMPLETE",
        "CAPTURE_NORMALIZATION_CONSECUTIVE_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_FRACTION_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_OPEN_BAR_ABSENT",
        "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
    }
)

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_FIXTURE_NAME = re.compile(
    r"^alpaca_hist_(?P<date>\d{4}-\d{2}-\d{2})_"
    r"(?P<symbol>SPY|QQQ|IWM|DIA)_iex_"
    r"(?P<sha256>[0-9a-f]{64})\.replay\.json$"
)
_MANIFEST_NAME = re.compile(
    r"^alpaca_hist_(?P<date>\d{4}-\d{2}-\d{2})_"
    r"(?P<symbol>SPY|QQQ|IWM|DIA)_iex_"
    r"(?P<sha256>[0-9a-f]{64})\.manifest\.json$"
)


class AutomatedResearchError(RuntimeError):
    """Research inputs or outputs violated an immutable evidence contract."""


class ResearchInputsUnavailable(AutomatedResearchError):
    """Expected evidence is absent or incomplete and must remain due."""

    def __init__(
        self,
        reason_code: str,
        *,
        evidence_sha256: str | None = None,
        evidence_path: Path | None = None,
        missing_symbols: Sequence[str] = (),
    ) -> None:
        super().__init__(reason_code)
        normalized_missing = tuple(str(symbol) for symbol in missing_symbols)
        if (
            len(set(normalized_missing)) != len(normalized_missing)
            or any(
                symbol not in FIXED_RESEARCH_UNIVERSE
                for symbol in normalized_missing
            )
            or normalized_missing
            != tuple(
                symbol
                for symbol in FIXED_RESEARCH_UNIVERSE
                if symbol in normalized_missing
            )
        ):
            raise AutomatedResearchError(
                "missing capture symbols are not a fixed-universe subset"
            )
        self.reason_code = reason_code
        self.evidence_sha256 = evidence_sha256
        self.evidence_path = evidence_path
        self.missing_symbols = normalized_missing


class _Invocation(Protocol):
    return_code: int
    payload: Mapping[str, object]


class _Invoker(Protocol):
    def invoke(self, workflow: str, arguments: Sequence[str]) -> _Invocation: ...


def _require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise AutomatedResearchError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _utc_text(value: datetime) -> str:
    return _require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise AutomatedResearchError(f"{name} must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AutomatedResearchError(f"{name} is not ISO-8601") from exc
    return _require_utc(parsed, name)


def _fixture_session_instant(
    session_date: date,
    value: object,
    name: str,
) -> datetime:
    if not isinstance(value, str):
        raise AutomatedResearchError(f"{name} must be one local session time")
    try:
        local = datetime.fromisoformat(f"{session_date.isoformat()}T{value}")
    except ValueError as exc:
        raise AutomatedResearchError(f"{name} is not a local session time") from exc
    if local.tzinfo is not None:
        raise AutomatedResearchError(f"{name} must not carry a time zone")
    return local.replace(tzinfo=NEW_YORK).astimezone(UTC)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise AutomatedResearchError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise AutomatedResearchError(f"non-finite JSON constant {value!r}")


def _strict_json(raw: bytes, name: str) -> dict[str, Any]:
    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AutomatedResearchError(f"{name} is not strict UTF-8 JSON") from exc
    if not isinstance(document, dict):
        raise AutomatedResearchError(f"{name} root must be an object")
    return document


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
        raise AutomatedResearchError("research evidence is not canonical JSON") from exc
    return (encoded + "\n").encode("utf-8")


def _content_sha256(value: object) -> str:
    return hashlib.sha256(_canonical_bytes(value)).hexdigest()


def _render_memory_limit_bytes() -> int | None:
    """Return the kernel-enforced Render cgroup limit, or fail closed.

    Render's built-in ``RENDER`` marker identifies the platform but does not
    describe the selected compute plan. Research capacity therefore comes
    from the cgroup controller instead of a mutable environment assertion.
    """

    return memory_limit_bytes(paths=RENDER_CGROUP_MEMORY_LIMIT_PATHS)


def _render_research_minimum_bytes(workflow: str) -> int:
    try:
        return minimum_memory_bytes(workflow)
    except RuntimeError as exc:
        raise AutomatedResearchError(str(exc)) from exc


def _absolute_without_links(path: Path) -> Path:
    selected = absolute_path(path)
    if path_has_link_component(selected):
        raise AutomatedResearchError("filesystem links and reparse points are forbidden")
    return canonical_path(selected)


def _read_direct_file(
    path: Path,
    *,
    parent: Path,
    maximum_bytes: int,
    label: str,
    minimum_bytes: int = 1,
) -> bytes:
    if (
        isinstance(minimum_bytes, bool)
        or not isinstance(minimum_bytes, int)
        or not 0 <= minimum_bytes <= maximum_bytes
    ):
        raise AutomatedResearchError(f"{label} minimum size bound is invalid")
    candidate = _absolute_without_links(path)
    expected_parent = _absolute_without_links(parent)
    if candidate.parent != expected_parent:
        raise AutomatedResearchError(f"{label} is outside its fixed directory")
    if expected_parent.is_symlink() or candidate.is_symlink():
        raise AutomatedResearchError(f"{label} links are forbidden")
    try:
        metadata = candidate.lstat()
    except FileNotFoundError as exc:
        raise AutomatedResearchError(f"{label} is missing") from exc
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise AutomatedResearchError(f"{label} must be one direct regular file")
    if not minimum_bytes <= metadata.st_size <= maximum_bytes:
        raise AutomatedResearchError(f"{label} size is outside the fixed bound")
    with candidate.open("rb") as stream:
        try:
            raw = stream.read()
        finally:
            advise = getattr(os, "posix_fadvise", None)
            dont_need = getattr(os, "POSIX_FADV_DONTNEED", None)
            if callable(advise) and isinstance(dont_need, int):
                try:
                    advise(stream.fileno(), 0, 0, dont_need)
                except OSError:
                    pass
    if len(raw) != metadata.st_size:
        raise AutomatedResearchError(f"{label} changed while it was read")
    return raw


def _drop_direct_file_cache(path: Path) -> None:
    """Release read-only child fixture pages after the verifier exits."""

    advise = getattr(os, "posix_fadvise", None)
    dont_need = getattr(os, "POSIX_FADV_DONTNEED", None)
    if not callable(advise) or not isinstance(dont_need, int):
        return
    try:
        with Path(path).resolve().open("rb") as stream:
            advise(stream.fileno(), 0, 0, dont_need)
    except OSError:
        pass


def _hash_direct_file(
    path: Path,
    *,
    parent: Path,
    maximum_bytes: int,
    label: str,
) -> str:
    """Hash a bounded direct file without retaining its bytes."""

    candidate = _absolute_without_links(path)
    expected_parent = _absolute_without_links(parent)
    if candidate.parent != expected_parent:
        raise AutomatedResearchError(f"{label} is outside its fixed directory")
    metadata = candidate.lstat()
    if (
        candidate.is_symlink()
        or not stat.S_ISREG(metadata.st_mode)
        or metadata.st_nlink != 1
        or not 1 <= metadata.st_size <= maximum_bytes
    ):
        raise AutomatedResearchError(f"{label} is not one bounded direct file")
    digest = hashlib.sha256()
    total = 0
    with candidate.open("rb") as stream:
        try:
            opened = os.fstat(stream.fileno())
            while True:
                chunk = stream.read(64 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                total += len(chunk)
            closed = os.fstat(stream.fileno())
        finally:
            advise = getattr(os, "posix_fadvise", None)
            dont_need = getattr(os, "POSIX_FADV_DONTNEED", None)
            if callable(advise) and isinstance(dont_need, int):
                try:
                    advise(stream.fileno(), 0, 0, dont_need)
                except OSError:
                    pass
    if (
        total != metadata.st_size
        or opened.st_size != metadata.st_size
        or closed.st_size != metadata.st_size
        or opened.st_ino != closed.st_ino
    ):
        raise AutomatedResearchError(f"{label} changed while it was hashed")
    return digest.hexdigest()


def _mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise AutomatedResearchError(f"{name} must be an object")
    return value


def _integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise AutomatedResearchError(f"{name} must be an integer")
    return value


def _nonnegative_integer(value: object, name: str) -> int:
    result = _integer(value, name)
    if result < 0:
        raise AutomatedResearchError(f"{name} must be nonnegative")
    return result


def _sha256_text(value: object, name: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise AutomatedResearchError(f"{name} must be one SHA-256 digest")
    return value


def _verify_bar_gap_fill(
    value: object,
    *,
    session_open_utc: datetime,
    session_close_utc: datetime,
) -> Mapping[str, object]:
    evidence = _mapping(value, "manifest.capture_transport.bar_gap_fill")
    fraction_keys = {
        "maximum_imputed_fraction_bps",
        "observed_imputed_fraction_bps",
    }
    present_fraction_keys = fraction_keys.intersection(evidence)
    if present_fraction_keys not in (set(), fraction_keys):
        raise AutomatedResearchError(
            "causal bar gap-fill fraction policy is only partially recorded"
        )
    fraction_policy = present_fraction_keys == fraction_keys
    boundary_keys = {
        "provider_response_bar_count",
        "excluded_at_global_end_bar_count",
        "excluded_at_global_end_bars",
        "excluded_at_global_end_bars_sha256",
    }
    present_boundary_keys = boundary_keys.intersection(evidence)
    if present_boundary_keys not in (set(), boundary_keys):
        raise AutomatedResearchError(
            "close-boundary bar evidence is only partially recorded"
        )
    boundary_evidence = present_boundary_keys == boundary_keys
    policy_maximum_total = MAX_TOTAL_IMPUTED_BARS if fraction_policy else 15
    policy_maximum_consecutive = (
        MAX_CONSECUTIVE_IMPUTED_BARS if fraction_policy else 3
    )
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
        "provider_bar_count",
        "normalized_bar_count",
        "imputed_bar_count",
        "maximum_observed_consecutive_imputed_bars",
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
    if fraction_policy:
        expected_keys |= fraction_keys
    if boundary_evidence:
        expected_keys |= boundary_keys
    intervals = evidence.get("imputed_intervals")
    if not isinstance(intervals, list):
        raise AutomatedResearchError("imputed bar intervals must be an array")
    provider_hashes = evidence.get("provider_record_sha256")
    normalized_hashes = evidence.get("normalized_record_sha256")
    if not isinstance(provider_hashes, list) or not isinstance(
        normalized_hashes, list
    ):
        raise AutomatedResearchError("bar record hashes must be arrays")
    for name, values in (
        ("provider bar hash", provider_hashes),
        ("normalized bar hash", normalized_hashes),
    ):
        for item in values:
            _sha256_text(item, name)
    expected_count = int((session_close_utc - session_open_utc) / timedelta(minutes=1))
    provider_count = _nonnegative_integer(
        evidence.get("provider_bar_count"), "provider bar count"
    )
    provider_response_count = provider_count
    excluded_at_global_end: list[object] = []
    excluded_at_global_end_count = 0
    if boundary_evidence:
        provider_response_count = _nonnegative_integer(
            evidence.get("provider_response_bar_count"),
            "provider response bar count",
        )
        excluded_value = evidence.get("excluded_at_global_end_bars")
        if not isinstance(excluded_value, list):
            raise AutomatedResearchError(
                "close-boundary bar receipts must be an array"
            )
        excluded_at_global_end = excluded_value
        excluded_at_global_end_count = _nonnegative_integer(
            evidence.get("excluded_at_global_end_bar_count"),
            "excluded close-boundary bar count",
        )
    normalized_count = _integer(
        evidence.get("normalized_bar_count"), "normalized bar count"
    )
    if normalized_count <= 0:
        raise AutomatedResearchError("normalized bar count must be positive")
    imputed_count = _nonnegative_integer(
        evidence.get("imputed_bar_count"), "imputed bar count"
    )
    observed_maximum = _nonnegative_integer(
        evidence.get("maximum_observed_consecutive_imputed_bars"),
        "maximum observed consecutive imputed bars",
    )
    observed_fraction_bps = imputed_count * 10_000 // normalized_count
    if fraction_policy:
        observed_fraction_bps = _nonnegative_integer(
            evidence.get("observed_imputed_fraction_bps"),
            "observed imputed bar fraction",
        )
    strategy_policy = {
        "contract": BAR_GAP_STRATEGY_POLICY_CONTRACT,
        "opening_range_imputation": "NO_TRADE",
        "candidate_anchor_imputation": "NO_TRADE",
        "target_plus_prior_5_feature_window_imputation": "NO_TRADE",
        "imputed_bar_as_executable_mark": "FORBIDDEN",
        "trailing_imputation_as_exit_mark": "FORBIDDEN",
        "automatic_strategy_promotion": False,
    }
    policy_material = {
        "contract": BAR_GAP_FILL_CONTRACT,
        "bar_origin_values": [BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED],
        "absence_confirmation_delay_seconds": (
            BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        ),
        "maximum_total_imputed_bars": policy_maximum_total,
        "maximum_consecutive_imputed_bars": policy_maximum_consecutive,
        "first_interval_gap_policy": "FAIL_CLOSED",
        "strategy_data_quality_policy": strategy_policy,
    }
    if fraction_policy:
        policy_material["maximum_imputed_fraction_bps"] = (
            MAX_IMPUTED_FRACTION_BPS
        )
    if (
        set(evidence) != expected_keys
        or evidence.get("contract") != BAR_GAP_FILL_CONTRACT
        or evidence.get("policy_sha256") != canonical_sha256(policy_material)
        or evidence.get("official_provider_semantics_reference")
        != BAR_GAP_FILL_REFERENCE
        or evidence.get("provider_semantics")
        != "no_provider_bar_emitted_for_zero_eligible_ohlcv"
        or evidence.get("method")
        != "prior_observed_close_ohlc_zero_volume_continuity_record"
        or evidence.get("causal_prior_only") is not True
        or evidence.get("bar_origin_values")
        != [BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED]
        or evidence.get("absence_confirmation_delay_seconds")
        != BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        or evidence.get("first_interval_gap_policy") != "FAIL_CLOSED"
        or evidence.get("maximum_total_imputed_bars") != policy_maximum_total
        or evidence.get("maximum_consecutive_imputed_bars")
        != policy_maximum_consecutive
        or (
            fraction_policy
            and evidence.get("maximum_imputed_fraction_bps")
            != MAX_IMPUTED_FRACTION_BPS
        )
        or normalized_count != expected_count
        or provider_response_count
        != provider_count + excluded_at_global_end_count
        or excluded_at_global_end_count != len(excluded_at_global_end)
        or excluded_at_global_end_count > 1
        or (
            boundary_evidence
            and evidence.get("excluded_at_global_end_bars_sha256")
            != _content_sha256(excluded_at_global_end)
        )
        or provider_count + imputed_count != normalized_count
        or provider_count != len(provider_hashes)
        or normalized_count != len(normalized_hashes)
        or imputed_count != len(intervals)
        or imputed_count > policy_maximum_total
        or observed_maximum > policy_maximum_consecutive
        or (
            fraction_policy
            and (
                observed_fraction_bps != imputed_count * 10_000 // normalized_count
                or observed_fraction_bps > MAX_IMPUTED_FRACTION_BPS
            )
        )
        or evidence.get("provider_record_hashes_sha256")
        != canonical_sha256(provider_hashes)
        or evidence.get("normalized_record_hashes_sha256")
        != canonical_sha256(normalized_hashes)
        or evidence.get("imputed_intervals_sha256") != _content_sha256(intervals)
        or evidence.get("strategy_data_quality_policy") != strategy_policy
        or evidence.get("strategy_data_quality_policy_sha256")
        != canonical_sha256(strategy_policy)
        or evidence.get("known_limitation")
        != (
            "historical provider absence is reconstructed only after a fixed "
            "confirmation delay and is never evidence of no market trades"
        )
    ):
        raise AutomatedResearchError("causal bar gap-fill evidence is inconsistent")

    for index, value in enumerate(excluded_at_global_end):
        receipt = _mapping(value, f"close-boundary bar receipt {index}")
        receipt_start = _parse_utc(
            receipt.get("start_at_utc"), "close-boundary bar start"
        )
        receipt_end = _parse_utc(
            receipt.get("end_at_utc"), "close-boundary bar end"
        )
        if (
            set(receipt) != {"start_at_utc", "end_at_utc", "record_sha256"}
            or receipt_start != session_close_utc
            or receipt_end != session_close_utc + timedelta(minutes=1)
        ):
            raise AutomatedResearchError("close-boundary bar receipt is not exact")
        _sha256_text(receipt.get("record_sha256"), "close-boundary bar record")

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
    interval_by_index: dict[int, Mapping[str, object]] = {}
    prior_grid_index = -1
    for index, value in enumerate(intervals):
        interval = _mapping(value, f"imputed bar interval {index}")
        start = _parse_utc(interval.get("start_at_utc"), "imputed bar start")
        end = _parse_utc(interval.get("end_at_utc"), "imputed bar end")
        confirmation = _parse_utc(
            interval.get("absence_confirmation_at_utc"),
            "imputed bar absence confirmation",
        )
        grid_index = int((start - session_open_utc) / timedelta(minutes=1))
        if (
            set(interval) != interval_keys
            or start <= session_open_utc
            or end != start + timedelta(minutes=1)
            or end > session_close_utc
            or (start - session_open_utc).total_seconds() % 60 != 0
            or grid_index in interval_by_index
            or grid_index <= prior_grid_index
            or confirmation
            != end + timedelta(seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS)
            or not isinstance(interval.get("trailing_session_gap"), bool)
        ):
            raise AutomatedResearchError("imputed bar intervals are not exact")
        immediate = _sha256_text(
            interval.get("immediate_prior_record_sha256"),
            "immediate prior bar record",
        )
        root_observed = _sha256_text(
            interval.get("root_observed_prior_record_sha256"),
            "root observed prior bar record",
        )
        imputed = _sha256_text(
            interval.get("imputed_record_sha256"), "imputed bar record"
        )
        synthetic_event_id = interval.get("synthetic_event_id")
        consecutive_index = _integer(
            interval.get("consecutive_index"), "imputed consecutive index"
        )
        prior_interval = interval_by_index.get(grid_index - 1)
        expected_consecutive = (
            _integer(
                prior_interval.get("consecutive_index"),
                "prior imputed consecutive index",
            )
            + 1
            if prior_interval is not None
            else 1
        )
        if (
            grid_index <= 0
            or grid_index >= normalized_count
            or immediate != normalized_hashes[grid_index - 1]
            or imputed != normalized_hashes[grid_index]
            or synthetic_event_id != "hist_bar_" + imputed[:32]
            or consecutive_index != expected_consecutive
        ):
            raise AutomatedResearchError("imputed bar causal chain is inconsistent")
        root_index = grid_index - 1
        while root_index in interval_by_index:
            root_index -= 1
        if root_index < 0 or root_observed != normalized_hashes[root_index]:
            raise AutomatedResearchError("imputed bar root observation is inconsistent")
        interval_by_index[grid_index] = interval
        prior_grid_index = grid_index

    imputed_indices = set(interval_by_index)
    expected_provider_hashes = [
        value
        for index, value in enumerate(normalized_hashes)
        if index not in imputed_indices
    ]
    last_observed_index = max(
        (index for index in range(normalized_count) if index not in imputed_indices),
        default=-1,
    )
    computed_maximum = 0
    for index, interval in interval_by_index.items():
        consecutive_index = _integer(
            interval.get("consecutive_index"), "imputed consecutive index"
        )
        computed_maximum = max(computed_maximum, consecutive_index)
        if interval.get("trailing_session_gap") is not (index > last_observed_index):
            raise AutomatedResearchError("imputed trailing-gap evidence is inconsistent")
    if (
        expected_provider_hashes != provider_hashes
        or observed_maximum != computed_maximum
    ):
        raise AutomatedResearchError("provider and normalized bar streams differ")
    return evidence


def _verify_scalable_transport(
    value: object,
    *,
    session_open_utc: datetime,
    session_close_utc: datetime,
) -> tuple[Mapping[str, object], int, int]:
    transport = _mapping(value, "manifest.capture_transport")
    gap_aware_transport = "bar_gap_fill" in transport
    expected_transport_keys = {
        "mode",
        "implementation_sha256",
        "implementation_hash_contract",
        "implementation_files_sha256",
        "base_capture_module_sha256",
        "market_data_adapter_sha256",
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
    if gap_aware_transport:
        expected_transport_keys.add("bar_gap_fill")
    if set(transport) != expected_transport_keys:
        raise AutomatedResearchError(
            "scalable historical transport schema is not exact"
        )

    files = _mapping(
        transport.get("implementation_files_sha256"),
        "manifest.capture_transport.implementation_files_sha256",
    )
    if set(files) != set(CAPTURE_IMPLEMENTATION_FILES):
        raise AutomatedResearchError("capture implementation file set differs")
    normalized_files = {
        filename: _sha256_text(files.get(filename), f"capture source {filename}")
        for filename in CAPTURE_IMPLEMENTATION_FILES
    }
    implementation_material = {
        "contract": IMPLEMENTATION_HASH_CONTRACT,
        "files_sha256": normalized_files,
    }
    implementation_sha256 = _sha256_text(
        transport.get("implementation_sha256"), "capture implementation"
    )
    if (
        transport.get("implementation_hash_contract") != IMPLEMENTATION_HASH_CONTRACT
        or implementation_sha256 != _content_sha256(implementation_material)
        or transport.get("base_capture_module_sha256")
        != normalized_files["historical_capture.py"]
        or transport.get("market_data_adapter_sha256")
        != normalized_files["market_data_adapter.py"]
    ):
        raise AutomatedResearchError("capture implementation identity is inconsistent")

    duration_seconds = (session_close_utc - session_open_utc).total_seconds()
    if duration_seconds <= 0 or duration_seconds != int(duration_seconds):
        raise AutomatedResearchError("official session duration is invalid")
    if gap_aware_transport:
        _verify_bar_gap_fill(
            transport.get("bar_gap_fill"),
            session_open_utc=session_open_utc,
            session_close_utc=session_close_utc,
        )
    expected_chunks = (
        int(duration_seconds) + QUOTE_CHUNK_SECONDS - 1
    ) // QUOTE_CHUNK_SECONDS
    if not 1 <= expected_chunks <= MAX_QUOTE_CHUNKS:
        raise AutomatedResearchError("official session exceeds capture chunk bounds")

    chunks = transport.get("quote_chunks")
    if not isinstance(chunks, list):
        raise AutomatedResearchError("capture quote chunks must be an array")
    chunk_count = _integer(transport.get("quote_chunk_count"), "quote chunks")
    if (
        transport.get("mode") != TRANSPORT_MODE
        or transport.get("quote_chunk_seconds") != QUOTE_CHUNK_SECONDS
        or chunk_count != expected_chunks
        or len(chunks) != expected_chunks
        or transport.get("quote_chunk_coverage_contract") != CHUNK_COVERAGE_CONTRACT
        or transport.get("quote_chunks_sha256") != _content_sha256(chunks)
    ):
        raise AutomatedResearchError("capture quote chunk coverage is inconsistent")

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
    pages_total = 0
    raw_quote_total = 0
    selected_quote_total = 0
    cursor = session_open_utc
    for index, value in enumerate(chunks):
        receipt = _mapping(value, f"manifest quote chunk {index}")
        if set(receipt) != receipt_keys or receipt.get("index") != index:
            raise AutomatedResearchError("capture quote chunk receipt is not exact")
        expected_end = min(
            cursor + timedelta(seconds=QUOTE_CHUNK_SECONDS), session_close_utc
        )
        if (
            _parse_utc(receipt.get("request_start_at_utc"), "chunk start") != cursor
            or _parse_utc(receipt.get("request_end_at_utc"), "chunk end")
            != expected_end
            or receipt.get("pagination_complete") is not True
            or receipt.get("accepted_record_hashes_digest_contract")
            != RAW_HASH_CONTRACT
        ):
            raise AutomatedResearchError("capture quote chunks are not contiguous")
        pages = _integer(receipt.get("pages_read"), "chunk pages")
        provider_count = _nonnegative_integer(
            receipt.get("provider_event_count"), "chunk provider events"
        )
        accepted_count = _nonnegative_integer(
            receipt.get("accepted_regular_hours_quote_count"),
            "chunk accepted quotes",
        )
        duplicate_count = _nonnegative_integer(
            receipt.get("boundary_duplicates_discarded"),
            "chunk boundary duplicates",
        )
        excluded_count = _nonnegative_integer(
            receipt.get("excluded_at_global_end"), "chunk close exclusions"
        )
        selected_count = _nonnegative_integer(
            receipt.get("selected_quote_count"), "chunk selected quotes"
        )
        _sha256_text(
            receipt.get("accepted_record_hashes_sha256"),
            "chunk accepted quote hashes",
        )
        if (
            not 1 <= pages <= MAX_PAGES
            or provider_count != accepted_count + duplicate_count + excluded_count
            or selected_count > accepted_count
            or (index == 0 and duplicate_count != 0)
            or (index != expected_chunks - 1 and excluded_count != 0)
        ):
            raise AutomatedResearchError("capture quote chunk counts are inconsistent")
        pages_total += pages
        raw_quote_total += accepted_count
        selected_quote_total += selected_count
        cursor = expected_end

    raw_pages = _integer(transport.get("raw_provider_pages_read"), "quote pages")
    raw_count = _integer(
        transport.get("raw_regular_hours_quote_count"), "raw quote count"
    )
    if (
        cursor != session_close_utc
        or not 1 <= pages_total == raw_pages <= MAX_TOTAL_QUOTE_PAGES
        or not 1 <= raw_quote_total == raw_count <= MAX_TOTAL_QUOTE_SOURCE_EVENTS
        or not 1 <= selected_quote_total <= MAX_SELECTED_QUOTES
        or transport.get("raw_record_hashes_digest_contract") != RAW_HASH_CONTRACT
        or transport.get("http_methods") != ["GET"]
        or transport.get("broker_clients_constructed") != 0
        or transport.get("provider_writes") != 0
        or transport.get("orders_submitted") != 0
    ):
        raise AutomatedResearchError(
            "scalable historical transport evidence is invalid"
        )
    _sha256_text(transport.get("raw_record_hashes_sha256"), "raw quote hashes")
    return transport, expected_chunks, selected_quote_total


def _verify_legacy_complete_provider_bars(
    loaded: LoadedReplay,
    *,
    session_open_utc: datetime,
    session_close_utc: datetime,
) -> None:
    """Accept the pre-normalizer scalable format only as a full observed grid."""

    events = tuple(event for event in loaded.events if event.event_type == "bar")
    expected_count = int((session_close_utc - session_open_utc) / timedelta(minutes=1))
    if len(events) != expected_count:
        raise AutomatedResearchError(
            "legacy scalable bars are not a complete provider stream"
        )
    forbidden_gap_fields = {
        "bar_gap_fill_contract",
        "absence_confirmation_at",
        "immediate_prior_record_sha256",
        "root_observed_prior_record_sha256",
        "consecutive_index",
        "trailing_session_gap",
    }
    for index, event in enumerate(events):
        expected_start = session_open_utc + timedelta(minutes=index)
        start = _parse_utc(event.payload.get("start_at"), "legacy bar start")
        end = _parse_utc(event.payload.get("end_at"), "legacy bar end")
        if (
            start != expected_start
            or end != expected_start + timedelta(minutes=1)
            or event.available_at != end + timedelta(milliseconds=250)
            or event.payload.get("bar_origin") is not None
            or forbidden_gap_fields.intersection(event.payload)
        ):
            raise AutomatedResearchError(
                "legacy scalable bars are not a complete provider stream"
            )


def _verify_gap_aware_fixture_bars(
    loaded: LoadedReplay,
    *,
    bar_hashes: list[object],
    transport: Mapping[str, object],
) -> None:
    bar_gap_fill = _mapping(
        transport.get("bar_gap_fill"),
        "manifest.capture_transport.bar_gap_fill",
    )
    imputed_intervals = bar_gap_fill.get("imputed_intervals")
    if not isinstance(imputed_intervals, list):
        raise AutomatedResearchError("imputed bar intervals must be an array")
    loaded_bars_by_start = {
        _parse_utc(event.payload.get("start_at"), "fixture bar start"): event
        for event in loaded.events
        if event.event_type == "bar"
    }
    if bar_gap_fill.get("normalized_record_sha256") != bar_hashes:
        raise AutomatedResearchError(
            "normalized bar transport differs from fixture lineage"
        )
    interval_by_start = {
        _parse_utc(
            _mapping(value, f"imputed bar interval {index}").get("start_at_utc"),
            "imputed bar start",
        ): _mapping(value, f"imputed bar interval {index}")
        for index, value in enumerate(imputed_intervals)
    }
    imputed_event_ids: set[str] = set()
    for start, current in loaded_bars_by_start.items():
        interval = interval_by_start.get(start)
        origin = current.payload.get("bar_origin")
        if interval is None:
            if (
                origin != BAR_ORIGIN_OBSERVED
                or "bar_gap_fill_contract" in current.payload
            ):
                raise AutomatedResearchError(
                    "observed provider bar origin is not exact"
                )
            continue
        prior = loaded_bars_by_start.get(start - timedelta(minutes=1))
        if prior is None:
            raise AutomatedResearchError(
                "imputed bar has no causal fixture predecessor"
            )
        prior_close = prior.payload.get("close")
        confirmation = _parse_utc(
            interval.get("absence_confirmation_at_utc"),
            "imputed bar absence confirmation",
        )
        if (
            origin != BAR_ORIGIN_IMPUTED
            or interval.get("synthetic_event_id") != current.event_id
            or interval.get("immediate_prior_record_sha256")
            != prior.payload.get("source_record_sha256")
            or interval.get("imputed_record_sha256")
            != current.payload.get("source_record_sha256")
            or current.payload.get("open") != prior_close
            or current.payload.get("high") != prior_close
            or current.payload.get("low") != prior_close
            or current.payload.get("close") != prior_close
            or current.payload.get("volume") != "0"
            or current.available_at != confirmation
            or current.payload.get("absence_confirmation_at")
            != interval.get("absence_confirmation_at_utc")
            or current.payload.get("bar_gap_fill_contract")
            != BAR_GAP_FILL_CONTRACT
            or current.payload.get("immediate_prior_record_sha256")
            != interval.get("immediate_prior_record_sha256")
            or current.payload.get("root_observed_prior_record_sha256")
            != interval.get("root_observed_prior_record_sha256")
            or current.payload.get("consecutive_index")
            != interval.get("consecutive_index")
            or current.payload.get("trailing_session_gap")
            is not interval.get("trailing_session_gap")
        ):
            raise AutomatedResearchError(
                "imputed bar fixture values differ from causal gap-fill evidence"
            )
        imputed_event_ids.add(current.event_id)
    expected_imputed_event_ids = {
        str(_mapping(value, "imputed interval").get("synthetic_event_id"))
        for value in imputed_intervals
    }
    if imputed_event_ids != expected_imputed_event_ids:
        raise AutomatedResearchError("imputed bar fixture coverage is incomplete")
    for event in loaded.events:
        if event.event_type not in {"relative_volume", "regime"}:
            continue
        source_ids = event.payload.get("source_event_ids")
        if not isinstance(source_ids, tuple) or imputed_event_ids.intersection(
            source_ids
        ):
            raise AutomatedResearchError(
                "feature lineage contains an imputed provider bar"
            )


def _expected_strategy(symbol: str) -> dict[str, object]:
    return {
        "strategy_id": STRATEGY_ID,
        "universe": [symbol],
        "opening_range_minutes": 30,
        "bar_interval_minutes": 1,
        "signal_expiry_minutes": 5,
        "breakout_buffer_bps": "2",
        "max_quote_age_seconds": 5,
        "max_feature_age_seconds": 300,
        "max_spread_bps": "20",
        "min_relative_volume": "1.25",
        "relative_volume_lookback_bars": 5,
        "regime_lookback_bars": 5,
        "regime_trend_threshold_bps": "5",
        "allowed_regimes": ["risk_on"],
        "stop_loss_bps": "40",
        "take_profit_bps": "80",
        "maximum_holding_minutes": 60,
        "base_notional": "100",
        "strategy_version": "FROZEN_V1",
    }


def _strategy_contract_sha256() -> str:
    return _content_sha256(_expected_strategy("__FIXED_SYMBOL__"))


@dataclass(frozen=True, slots=True)
class VerifiedFixture:
    path: Path
    fixture_sha256: str
    manifest_path: Path
    manifest_sha256: str
    session_date: date
    symbol: str
    first_available_at_utc: datetime
    last_available_at_utc: datetime
    event_count: int
    strategy_contract_sha256: str

    @property
    def key(self) -> tuple[date, str]:
        return self.session_date, self.symbol


@dataclass(frozen=True, slots=True)
class FixtureInventory:
    fixtures: tuple[VerifiedFixture, ...]
    inventory_sha256: str
    strategy_contract_sha256: str

    @property
    def fixture_paths(self) -> tuple[Path, ...]:
        return tuple(item.path for item in self.fixtures)

    @property
    def fixture_sha256s(self) -> tuple[str, ...]:
        return tuple(item.fixture_sha256 for item in self.fixtures)

    def by_key(self) -> dict[tuple[date, str], VerifiedFixture]:
        return {item.key: item for item in self.fixtures}


def _fixture_inventory(
    fixtures: Sequence[VerifiedFixture],
) -> FixtureInventory:
    """Build one canonical inventory from already-verified fixture pairs."""

    verified = sorted(
        fixtures,
        key=lambda item: (
            item.first_available_at_utc,
            item.symbol,
            item.fixture_sha256,
        ),
    )
    if len(verified) > MAX_RESEARCH_FIXTURES:
        raise ResearchInputsUnavailable("RESEARCH_COMMAND_FIXTURE_BOUND_EXCEEDED")
    hashes = tuple(item.fixture_sha256 for item in verified)
    keys = tuple(item.key for item in verified)
    if len(set(hashes)) != len(hashes):
        raise AutomatedResearchError("duplicate immutable fixture hash")
    if len(set(keys)) != len(keys):
        raise AutomatedResearchError("duplicate session and symbol fixture")
    contracts = {item.strategy_contract_sha256 for item in verified}
    if contracts and contracts != {_strategy_contract_sha256()}:
        raise AutomatedResearchError("mixed fixture strategies are forbidden")
    material = {
        "schema_version": AUTOMATED_RESEARCH_SCHEMA,
        "strategy_contract_sha256": _strategy_contract_sha256(),
        "fixtures": [
            {
                "session_date": item.session_date.isoformat(),
                "symbol": item.symbol,
                "fixture_sha256": item.fixture_sha256,
                "manifest_sha256": item.manifest_sha256,
                "event_count": item.event_count,
                "first_available_at_utc": _utc_text(item.first_available_at_utc),
                "last_available_at_utc": _utc_text(item.last_available_at_utc),
            }
            for item in verified
        ],
    }
    return FixtureInventory(
        tuple(verified), _content_sha256(material), _strategy_contract_sha256()
    )


def fixture_inventory_from_verified(
    fixtures: Sequence[VerifiedFixture],
) -> FixtureInventory:
    """Seal an already verified subset under the canonical inventory contract."""

    return _fixture_inventory(fixtures)


def complete_session_fixture_inventory(
    inventory: FixtureInventory,
    *,
    through_session_date: date,
) -> FixtureInventory:
    """Exclude partial or future session blocks without deleting their evidence."""

    expected_symbols = frozenset(FIXED_RESEARCH_UNIVERSE)
    by_session: dict[date, list[VerifiedFixture]] = {}
    for item in inventory.fixtures:
        if item.session_date <= through_session_date:
            by_session.setdefault(item.session_date, []).append(item)
    complete_dates = set()
    for session_date, items in by_session.items():
        symbols = {item.symbol for item in items}
        if (
            len(items) == len(symbols)
            and symbols <= expected_symbols
            and len(symbols) >= MINIMUM_RESEARCH_COHORT_SYMBOLS
        ):
            complete_dates.add(session_date)
    return _fixture_inventory(
        tuple(
            item for item in inventory.fixtures if item.session_date in complete_dates
        )
    )


def _verify_manifest(
    *,
    path: Path,
    root: Path,
    raw: bytes,
    document: Mapping[str, object],
) -> tuple[str, str, date, str]:
    match = _MANIFEST_NAME.fullmatch(path.name)
    if match is None:
        raise AutomatedResearchError("historical manifest filename is malformed")
    digest = hashlib.sha256(raw).hexdigest()
    if digest != match.group("sha256") or raw != _canonical_bytes(document):
        raise AutomatedResearchError("historical manifest content address is invalid")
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
    }
    scalable_transport = "capture_transport" in document
    if set(document) != (
        expected_top | ({"capture_transport"} if scalable_transport else set())
    ):
        raise AutomatedResearchError("historical manifest schema is not exact")
    if (
        document.get("schema_version") != 1
        or document.get("capture_schema_version") != CAPTURE_SCHEMA_VERSION
        or document.get("artifact_type") != "alpaca_historical_replay_fixture_manifest"
        or document.get("classification") != "HISTORICAL_RECONSTRUCTION_ONLY"
    ):
        raise AutomatedResearchError("historical manifest identity is invalid")
    claims = _mapping(document.get("claims"), "manifest.claims")
    if claims != {
        "historical_reconstruction": True,
        "live_observation": False,
        "paper_session_observation": False,
        "paper_orders": False,
        "paper_fills": False,
        "provider_order_mutation": False,
    }:
        raise AutomatedResearchError("historical manifest claims are unsafe")
    fixture = _mapping(document.get("fixture"), "manifest.fixture")
    if set(fixture) != {
        "filename",
        "sha256",
        "schema_version",
        "event_count",
        "model_id",
    }:
        raise AutomatedResearchError("historical manifest fixture binding is invalid")
    fixture_name = fixture.get("filename")
    fixture_sha256 = fixture.get("sha256")
    if (
        not isinstance(fixture_name, str)
        or not isinstance(fixture_sha256, str)
        or _SHA256.fullmatch(fixture_sha256) is None
        or fixture.get("schema_version") != 2
        or fixture.get("model_id") != MODEL_ID
        or _integer(fixture.get("event_count"), "manifest fixture event count") <= 0
    ):
        raise AutomatedResearchError("historical manifest fixture binding is invalid")
    request = _mapping(document.get("request"), "manifest.request")
    if set(request) != {
        "session_date",
        "symbol",
        "feed",
        "bars_start_at_utc",
        "bars_end_at_utc",
        "quotes_start_at_utc",
        "quotes_end_at_utc",
    }:
        raise AutomatedResearchError("historical manifest request schema is not exact")
    session_text = request.get("session_date")
    symbol = request.get("symbol")
    if (
        not isinstance(session_text, str)
        or not isinstance(symbol, str)
        or symbol not in FIXED_RESEARCH_UNIVERSE
        or request.get("feed") != CAPTURE_FEED
    ):
        raise AutomatedResearchError("historical manifest request is invalid")
    try:
        session_date = date.fromisoformat(session_text)
    except ValueError as exc:
        raise AutomatedResearchError(
            "historical manifest session date is invalid"
        ) from exc
    if match.group("date") != session_text or match.group("symbol") != symbol:
        raise AutomatedResearchError("historical manifest filename identity differs")
    calendar = _mapping(document.get("calendar"), "manifest.calendar")
    if set(calendar) != {
        "calendar_name",
        "calendar_version",
        "source",
        "checksum",
        "session_checksum",
        "open_at_utc",
        "close_at_utc",
        "is_early_close",
    }:
        raise AutomatedResearchError("historical calendar schema is not exact")
    session_open_utc = _parse_utc(calendar.get("open_at_utc"), "manifest calendar open")
    session_close_utc = _parse_utc(
        calendar.get("close_at_utc"), "manifest calendar close"
    )
    calendar_text_fields = (
        calendar.get("calendar_name"),
        calendar.get("calendar_version"),
        calendar.get("source"),
    )
    calendar_checksum = _sha256_text(calendar.get("checksum"), "calendar checksum")
    session_checksum = _sha256_text(
        calendar.get("session_checksum"), "calendar session checksum"
    )
    if (
        any(not isinstance(value, str) or not value for value in calendar_text_fields)
        or not calendar_checksum
        or not session_checksum
        or not isinstance(calendar.get("is_early_close"), bool)
        or session_close_utc <= session_open_utc
        or session_open_utc.astimezone(NEW_YORK).date() != session_date
        or _parse_utc(request.get("bars_start_at_utc"), "bar request start")
        != session_open_utc
        or _parse_utc(request.get("bars_end_at_utc"), "bar request end")
        != session_close_utc
        or _parse_utc(request.get("quotes_start_at_utc"), "quote request start")
        != session_open_utc
        or _parse_utc(request.get("quotes_end_at_utc"), "quote request end")
        != session_close_utc
    ):
        raise AutomatedResearchError("historical request differs from official session")
    provider = _mapping(document.get("provider"), "manifest.provider")
    endpoints = _mapping(provider.get("endpoints"), "manifest.provider.endpoints")
    if (
        set(provider) != {"name", "endpoints", "http_methods", "bar_adjustment"}
        or provider.get("name") != "Alpaca"
        or provider.get("http_methods") != ["GET"]
        or provider.get("bar_adjustment") != BAR_ADJUSTMENT
        or endpoints
        != {
            "official_calendar": CALENDAR_ENDPOINT,
            "historical_bars": BARS_ENDPOINT.format(symbol=symbol),
            "historical_quotes": QUOTES_ENDPOINT.format(symbol=symbol),
        }
    ):
        raise AutomatedResearchError(
            "historical manifest is not GET-only Alpaca evidence"
        )
    transport: Mapping[str, object] | None = None
    gap_aware_transport = False
    expected_chunk_count: int | None = None
    selected_transport_quote_count: int | None = None
    if scalable_transport:
        transport, expected_chunk_count, selected_transport_quote_count = (
            _verify_scalable_transport(
                document.get("capture_transport"),
                session_open_utc=session_open_utc,
                session_close_utc=session_close_utc,
            )
        )
        gap_aware_transport = "bar_gap_fill" in transport
        transport_sources = _mapping(
            document.get("source_events"), "manifest.source_events"
        )
        transport_quotes = _mapping(
            transport_sources.get("quotes"), "manifest.source_events.quotes"
        )
        if transport_quotes.get("selected_count") != selected_transport_quote_count:
            raise AutomatedResearchError(
                "scalable selected quote count differs from chunk receipts"
            )
    fixed_bounds = _mapping(document.get("fixed_bounds"), "manifest.fixed_bounds")
    expected_fixed_bounds = {
        "page_size",
        "max_pages_per_resource",
        "max_source_events_per_resource",
        "bars_pages_read",
        "bars_pagination_complete",
        "quotes_pages_read",
        "quotes_pagination_complete",
        "quote_bucket_seconds",
        "max_selected_quotes",
        "quote_capture_scope",
        "opening_range_seconds",
        "bar_interval_seconds",
        "signal_expiry_seconds",
        "quote_age_grace_seconds",
    }
    if scalable_transport:
        expected_fixed_bounds |= {
            "max_bar_pages",
            "max_bar_source_events",
            "quote_chunk_seconds",
            "quote_chunk_count",
            "max_pages_per_quote_chunk",
            "max_source_events_per_quote_chunk",
            "max_total_quote_pages",
            "max_total_quote_source_events",
        }
    quote_page_upper = MAX_TOTAL_QUOTE_PAGES if scalable_transport else MAX_PAGES
    resource_page_bound = MAX_TOTAL_QUOTE_PAGES if scalable_transport else MAX_PAGES
    resource_event_bound = (
        MAX_TOTAL_QUOTE_SOURCE_EVENTS if scalable_transport else MAX_SOURCE_EVENTS
    )
    if (
        set(fixed_bounds) != expected_fixed_bounds
        or fixed_bounds.get("page_size") != PAGE_SIZE
        or fixed_bounds.get("max_pages_per_resource") != resource_page_bound
        or fixed_bounds.get("max_source_events_per_resource") != resource_event_bound
        or not 1
        <= _integer(fixed_bounds.get("bars_pages_read"), "bar pages")
        <= MAX_PAGES
        or not 1
        <= _integer(fixed_bounds.get("quotes_pages_read"), "quote pages")
        <= quote_page_upper
        or fixed_bounds.get("bars_pagination_complete") is not True
        or fixed_bounds.get("quotes_pagination_complete") is not True
        or fixed_bounds.get("quote_bucket_seconds") != QUOTE_BUCKET_SECONDS
        or fixed_bounds.get("max_selected_quotes") != MAX_SELECTED_QUOTES
        or fixed_bounds.get("quote_capture_scope") != "full_official_regular_session"
        or fixed_bounds.get("opening_range_seconds")
        != int(OPENING_RANGE_DURATION.total_seconds())
        or fixed_bounds.get("bar_interval_seconds") != int(BAR_INTERVAL.total_seconds())
        or fixed_bounds.get("signal_expiry_seconds")
        != int(SIGNAL_EXPIRY.total_seconds())
    ):
        raise AutomatedResearchError("historical capture pagination is incomplete")
    if scalable_transport:
        assert transport is not None
        assert expected_chunk_count is not None
        if (
            fixed_bounds.get("max_bar_pages") != MAX_PAGES
            or fixed_bounds.get("max_bar_source_events") != MAX_SOURCE_EVENTS
            or fixed_bounds.get("quote_chunk_seconds") != QUOTE_CHUNK_SECONDS
            or fixed_bounds.get("quote_chunk_count") != expected_chunk_count
            or fixed_bounds.get("quote_chunk_count")
            != transport.get("quote_chunk_count")
            or fixed_bounds.get("max_pages_per_quote_chunk") != MAX_PAGES
            or fixed_bounds.get("max_source_events_per_quote_chunk")
            != MAX_SOURCE_EVENTS
            or fixed_bounds.get("max_total_quote_pages") != MAX_TOTAL_QUOTE_PAGES
            or fixed_bounds.get("max_total_quote_source_events")
            != MAX_TOTAL_QUOTE_SOURCE_EVENTS
            or fixed_bounds.get("quotes_pages_read")
            != transport.get("raw_provider_pages_read")
        ):
            raise AutomatedResearchError(
                "scalable capture bounds do not match transport evidence"
            )
    availability = _mapping(
        document.get("availability_assumption"), "manifest.availability_assumption"
    )
    if (
        availability.get("version") != AVAILABILITY_ASSUMPTION_VERSION
        or availability.get("historical_reconstruction") is not True
        or availability.get("retrieval_timestamps_used_as_historical_availability")
        is not False
        or availability.get("bar_available_after_close_milliseconds") != 250
        or availability.get("quote_available_after_exchange_milliseconds") != 100
        or availability.get("feature_available_with_target_closed_bar_milliseconds")
        != 250
    ):
        raise AutomatedResearchError("historical availability assumptions differ")
    if gap_aware_transport and (
        availability.get("imputed_bar_available_after_close_seconds")
        != BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        or availability.get("imputed_bar_availability_contract")
        != BAR_GAP_FILL_CONTRACT
    ):
        raise AutomatedResearchError("imputed bar availability assumptions differ")
    derivation = _mapping(
        document.get("feature_derivation"), "manifest.feature_derivation"
    )
    if (
        derivation.get("version") != FEATURE_DERIVATION_VERSION
        or derivation.get("causal_closed_inputs_only") is not True
        or derivation.get("relative_volume_version") != RELATIVE_VOLUME_FEATURE_VERSION
        or derivation.get("regime_version") != REGIME_FEATURE_VERSION
    ):
        raise AutomatedResearchError("historical feature derivation differs")
    if gap_aware_transport and (
        derivation.get("imputed_input_policy")
        != "omit_features_whose_source_window_contains_an_imputed_bar"
        or derivation.get("imputed_input_policy_contract")
        != BAR_GAP_STRATEGY_POLICY_CONTRACT
    ):
        raise AutomatedResearchError("imputed feature policy differs")
    return fixture_name, fixture_sha256, session_date, symbol


def _verify_fixture_pair(
    *,
    fixture_path: Path,
    fixture_raw: bytes,
    fixture_document: Mapping[str, object],
    manifest_path: Path,
    manifest_raw: bytes,
    manifest_document: Mapping[str, object],
    root: Path,
    as_of_utc: datetime,
) -> VerifiedFixture | None:
    fixture_match = _FIXTURE_NAME.fullmatch(fixture_path.name)
    if fixture_match is None:
        raise AutomatedResearchError("historical fixture filename is malformed")
    fixture_sha256 = hashlib.sha256(fixture_raw).hexdigest()
    if fixture_sha256 != fixture_match.group(
        "sha256"
    ) or fixture_raw != _canonical_bytes(fixture_document):
        raise AutomatedResearchError("historical fixture content address is invalid")
    bound_name, bound_sha, session_date, symbol = _verify_manifest(
        path=manifest_path,
        root=root,
        raw=manifest_raw,
        document=manifest_document,
    )
    if bound_name != fixture_path.name or bound_sha != fixture_sha256:
        raise AutomatedResearchError("historical manifest does not bind its fixture")
    if (
        fixture_match.group("date") != session_date.isoformat()
        or fixture_match.group("symbol") != symbol
    ):
        raise AutomatedResearchError("historical fixture filename identity differs")
    root_document = _mapping(fixture_document, "fixture")
    if root_document.get("feed") != CAPTURE_FEED:
        raise AutomatedResearchError("only completed IEX fixtures are accepted")
    if root_document.get("scenario") != CAPTURE_SCENARIO:
        raise AutomatedResearchError(
            "automated research requires the fixed base scenario"
        )
    if root_document.get("seed") != CAPTURE_SEED:
        raise AutomatedResearchError(
            "automated research requires the fixed replay seed"
        )
    if root_document.get("model_id") != MODEL_ID:
        raise AutomatedResearchError("historical fixture model identity differs")
    session = _mapping(root_document.get("session"), "fixture.session")
    if (
        set(session)
        != {
            "date",
            "open",
            "close",
            "is_early_close",
            "calendar_name",
            "calendar_version",
            "source",
        }
        or session.get("date") != session_date.isoformat()
    ):
        raise AutomatedResearchError("fixture session differs from its manifest")
    fixture_open_utc = _fixture_session_instant(
        session_date, session.get("open"), "fixture session open"
    )
    fixture_close_utc = _fixture_session_instant(
        session_date, session.get("close"), "fixture session close"
    )
    manifest_calendar = _mapping(manifest_document.get("calendar"), "manifest.calendar")
    if (
        fixture_open_utc
        != _parse_utc(manifest_calendar.get("open_at_utc"), "manifest calendar open")
        or fixture_close_utc
        != _parse_utc(manifest_calendar.get("close_at_utc"), "manifest calendar close")
        or session.get("is_early_close") != manifest_calendar.get("is_early_close")
        or session.get("calendar_name") != manifest_calendar.get("calendar_name")
        or session.get("calendar_version") != manifest_calendar.get("calendar_version")
        or session.get("source") != manifest_calendar.get("source")
    ):
        raise AutomatedResearchError("fixture calendar differs from manifest evidence")
    strategy = _mapping(root_document.get("strategy"), "fixture.strategy")
    if dict(strategy) != _expected_strategy(symbol):
        raise AutomatedResearchError("fixture strategy differs from frozen Strategy V1")

    loaded = load_replay_fixture(fixture_path)
    if loaded.fixture_sha256 != fixture_sha256 or loaded.context.model_id != MODEL_ID:
        raise AutomatedResearchError(
            "strict replay identity differs from captured bytes"
        )
    if not loaded.events or any(event.feed is not Feed.IEX for event in loaded.events):
        raise AutomatedResearchError(
            "fixture does not contain one completed IEX stream"
        )
    active_symbols = {
        event.symbol for event in loaded.events if event.symbol is not None
    }
    if active_symbols != {symbol}:
        raise AutomatedResearchError("fixture symbol stream differs from its manifest")
    order = tuple(event.available_at for event in loaded.events)
    event_ids = tuple(event.event_id for event in loaded.events)
    if order != tuple(sorted(order)) or len(set(event_ids)) != len(event_ids):
        raise AutomatedResearchError("fixture events are not chronological")

    manifest_fixture = _mapping(manifest_document.get("fixture"), "manifest.fixture")
    if manifest_fixture.get("event_count") != len(loaded.events):
        raise AutomatedResearchError("fixture event count differs from its manifest")
    source_events = _mapping(
        manifest_document.get("source_events"), "manifest.source_events"
    )
    if set(source_events) != {"bars", "quotes"}:
        raise AutomatedResearchError("historical source-event schema is not exact")
    bars = _mapping(source_events.get("bars"), "manifest.source_events.bars")
    quotes = _mapping(source_events.get("quotes"), "manifest.source_events.quotes")
    scalable_transport = "capture_transport" in manifest_document
    expected_quote_keys = {
        "returned_regular_hours_count",
        "selected_count",
        "discarded_by_downsampling_or_cap",
        "all_record_hashes_sha256",
        "selected_record_sha256",
        "selected_record_hashes_sha256",
    }
    if scalable_transport:
        expected_quote_keys.add("all_record_hashes_digest_contract")
    if (
        set(bars) != {"count", "record_sha256", "record_hashes_sha256"}
        or set(quotes) != expected_quote_keys
    ):
        raise AutomatedResearchError("historical source-event lineage is not exact")

    bar_count = sum(event.event_type == "bar" for event in loaded.events)
    quote_count = sum(event.event_type == "quote" for event in loaded.events)
    bar_hashes = bars.get("record_sha256")
    selected_quote_hashes = quotes.get("selected_record_sha256")
    if not isinstance(bar_hashes, list) or not isinstance(selected_quote_hashes, list):
        raise AutomatedResearchError("historical source-event hashes are malformed")
    if (
        bars.get("count") != bar_count
        or quotes.get("selected_count") != quote_count
        or len(bar_hashes) != bar_count
        or len(selected_quote_hashes) != quote_count
        or any(
            not isinstance(value, str) or _SHA256.fullmatch(value) is None
            for value in bar_hashes
        )
        or any(
            not isinstance(value, str) or _SHA256.fullmatch(value) is None
            for value in selected_quote_hashes
        )
        or bars.get("record_hashes_sha256") != canonical_sha256(bar_hashes)
        or quotes.get("selected_record_hashes_sha256")
        != canonical_sha256(selected_quote_hashes)
    ):
        raise AutomatedResearchError("fixture event counts differ from source evidence")
    loaded_bar_hashes = [
        event.payload.get("source_record_sha256")
        for event in loaded.events
        if event.event_type == "bar"
    ]
    loaded_quote_hashes = [
        event.payload.get("source_record_sha256")
        for event in loaded.events
        if event.event_type == "quote"
    ]
    if loaded_bar_hashes != bar_hashes or loaded_quote_hashes != selected_quote_hashes:
        raise AutomatedResearchError(
            "fixture source hashes differ from manifest lineage"
        )

    returned_quote_count = _integer(
        quotes.get("returned_regular_hours_count"), "returned quote count"
    )
    discarded_quote_count = _integer(
        quotes.get("discarded_by_downsampling_or_cap"), "discarded quote count"
    )
    all_quote_hashes_sha256 = quotes.get("all_record_hashes_sha256")
    if (
        returned_quote_count < quote_count
        or discarded_quote_count != returned_quote_count - quote_count
        or not isinstance(all_quote_hashes_sha256, str)
        or _SHA256.fullmatch(all_quote_hashes_sha256) is None
    ):
        raise AutomatedResearchError("historical quote source evidence is inconsistent")
    if scalable_transport:
        transport = _mapping(
            manifest_document.get("capture_transport"), "manifest.capture_transport"
        )
        if "bar_gap_fill" in transport:
            _verify_gap_aware_fixture_bars(
                loaded,
                bar_hashes=bar_hashes,
                transport=transport,
            )
        else:
            calendar_evidence = _mapping(
                manifest_document.get("calendar"), "manifest.calendar"
            )
            _verify_legacy_complete_provider_bars(
                loaded,
                session_open_utc=_parse_utc(
                    calendar_evidence.get("open_at_utc"), "manifest calendar open"
                ),
                session_close_utc=_parse_utc(
                    calendar_evidence.get("close_at_utc"), "manifest calendar close"
                ),
            )
        if (
            returned_quote_count != transport.get("raw_regular_hours_quote_count")
            or all_quote_hashes_sha256 != transport.get("raw_record_hashes_sha256")
            or quotes.get("all_record_hashes_digest_contract") != RAW_HASH_CONTRACT
            or quotes.get("all_record_hashes_digest_contract")
            != transport.get("raw_record_hashes_digest_contract")
        ):
            raise AutomatedResearchError(
                "scalable quote source evidence differs from transport lineage"
            )

    calendar = _mapping(manifest_document.get("calendar"), "manifest.calendar")
    close_at = _parse_utc(calendar.get("close_at_utc"), "manifest calendar close")
    first_available = loaded.events[0].available_at
    last_available = loaded.events[-1].available_at
    if last_available <= close_at:
        raise AutomatedResearchError(
            "historical fixture has no terminal completion evidence"
        )
    if close_at >= as_of_utc or last_available >= as_of_utc:
        return None
    manifest_sha256 = hashlib.sha256(manifest_raw).hexdigest()
    return VerifiedFixture(
        path=_absolute_without_links(fixture_path),
        fixture_sha256=fixture_sha256,
        manifest_path=_absolute_without_links(manifest_path),
        manifest_sha256=manifest_sha256,
        session_date=session_date,
        symbol=symbol,
        first_available_at_utc=first_available,
        last_available_at_utc=last_available,
        event_count=len(loaded.events),
        strategy_contract_sha256=_strategy_contract_sha256(),
    )


def _verify_fixture_paths(
    *,
    fixture_path: Path,
    manifest_path: Path,
    root: Path,
    as_of_utc: datetime,
) -> tuple[int, str, VerifiedFixture | None]:
    fixture_raw = _read_direct_file(
        fixture_path,
        parent=root,
        maximum_bytes=MAX_FIXTURE_BYTES,
        label="historical fixture",
    )
    fixture_document = _strict_json(fixture_raw, "historical fixture")
    manifest_raw = _read_direct_file(
        manifest_path,
        parent=root,
        maximum_bytes=MAX_MANIFEST_BYTES,
        label="historical manifest",
    )
    manifest_document = _strict_json(manifest_raw, "historical manifest")
    item = _verify_fixture_pair(
        fixture_path=fixture_path,
        fixture_raw=fixture_raw,
        fixture_document=fixture_document,
        manifest_path=manifest_path,
        manifest_raw=manifest_raw,
        manifest_document=manifest_document,
        root=root,
        as_of_utc=as_of_utc,
    )
    return (
        0 if "capture_transport" in manifest_document else 1,
        manifest_path.name,
        item,
    )


def _verify_render_resource_deferred_paths(
    *,
    fixture_path: Path,
    manifest_path: Path,
    root: Path,
    as_of_utc: datetime,
) -> tuple[int, str, VerifiedFixture | None]:
    """Verify immutable identity without expanding an oversized replay tree."""

    fixture_sha256 = _hash_direct_file(
        fixture_path,
        parent=root,
        maximum_bytes=MAX_FIXTURE_BYTES,
        label="historical fixture",
    )
    fixture_match = _FIXTURE_NAME.fullmatch(fixture_path.name)
    if (
        fixture_match is None
        or fixture_sha256 != fixture_match.group("sha256")
    ):
        raise AutomatedResearchError("deferred fixture content address is invalid")
    manifest_raw = _read_direct_file(
        manifest_path,
        parent=root,
        maximum_bytes=MAX_MANIFEST_BYTES,
        label="historical manifest",
    )
    manifest_document = _strict_json(manifest_raw, "historical manifest")
    fixture_name, fixture_sha, session_date, symbol = _verify_manifest(
        path=manifest_path,
        root=root,
        raw=manifest_raw,
        document=manifest_document,
    )
    if (
        fixture_name != fixture_path.name
        or fixture_sha != fixture_match.group("sha256")
        or session_date.isoformat() != fixture_match.group("date")
        or symbol != fixture_match.group("symbol")
    ):
        raise AutomatedResearchError("deferred fixture manifest binding differs")
    fixture = _mapping(manifest_document.get("fixture"), "manifest.fixture")
    calendar = _mapping(manifest_document.get("calendar"), "manifest.calendar")
    first_available = _parse_utc(
        calendar.get("open_at_utc"), "deferred fixture session open"
    )
    close_at = _parse_utc(
        calendar.get("close_at_utc"), "deferred fixture session close"
    )
    last_available = close_at + timedelta(milliseconds=250)
    priority = 0 if "capture_transport" in manifest_document else 1
    if close_at >= as_of_utc or last_available >= as_of_utc:
        return priority, manifest_path.name, None
    manifest_match = _MANIFEST_NAME.fullmatch(manifest_path.name)
    if manifest_match is None:
        raise AutomatedResearchError("deferred manifest filename is malformed")
    return (
        priority,
        manifest_path.name,
        VerifiedFixture(
            path=_absolute_without_links(fixture_path),
            fixture_sha256=fixture_sha,
            manifest_path=_absolute_without_links(manifest_path),
            manifest_sha256=manifest_match.group("sha256"),
            session_date=session_date,
            symbol=symbol,
            first_available_at_utc=first_available,
            last_available_at_utc=last_available,
            event_count=_integer(
                fixture.get("event_count"), "deferred fixture event count"
            ),
            strategy_contract_sha256=_strategy_contract_sha256(),
        ),
    )


def _verified_fixture_payload(item: VerifiedFixture | None) -> object:
    if item is None:
        return None
    return {
        "path": str(item.path),
        "fixture_sha256": item.fixture_sha256,
        "manifest_path": str(item.manifest_path),
        "manifest_sha256": item.manifest_sha256,
        "session_date": item.session_date.isoformat(),
        "symbol": item.symbol,
        "first_available_at_utc": item.first_available_at_utc.isoformat(),
        "last_available_at_utc": item.last_available_at_utc.isoformat(),
        "event_count": item.event_count,
        "strategy_contract_sha256": item.strategy_contract_sha256,
    }


def _verify_manifest_path(path: Path, root: Path) -> tuple[str, str]:
    raw = _read_direct_file(
        path,
        parent=root,
        maximum_bytes=MAX_MANIFEST_BYTES,
        label="historical manifest",
    )
    document = _strict_json(raw, "historical manifest")
    fixture_name, fixture_sha, _, _ = _verify_manifest(
        path=path,
        root=root,
        raw=raw,
        document=document,
    )
    return fixture_name, fixture_sha


def _verify_manifest_path_forked(path: Path, root: Path) -> tuple[str, str]:
    read_fd, write_fd = os.pipe()
    pid = getattr(os, "fork")()
    if pid == 0:
        os.close(read_fd)
        exit_code = 1
        try:
            fixture_name, fixture_sha = _verify_manifest_path(path, root)
            encoded = _canonical_bytes(
                {
                    "schema_version": "VERIFIED_MANIFEST_CHILD_V1",
                    "fixture_name": fixture_name,
                    "fixture_sha256": fixture_sha,
                }
            )
            if len(encoded) <= 4096:
                os.write(write_fd, encoded)
                exit_code = 0
        except BaseException:
            exit_code = 1
        finally:
            os.close(write_fd)
            os._exit(exit_code)

    os.close(write_fd)
    chunks: list[bytes] = []
    total = 0
    try:
        while total <= 4096:
            chunk = os.read(read_fd, min(4096, 4097 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
    finally:
        os.close(read_fd)
    _, status = os.waitpid(pid, 0)
    _drop_direct_file_cache(path)
    if getattr(os, "waitstatus_to_exitcode")(status) != 0 or total > 4096:
        raise AutomatedResearchError("isolated manifest verification failed safely")
    document = _mapping(
        _strict_json(b"".join(chunks), "isolated manifest verification"),
        "isolated manifest verification",
    )
    if set(document) != {"schema_version", "fixture_name", "fixture_sha256"}:
        raise AutomatedResearchError("isolated manifest verification shape differs")
    fixture_name = document.get("fixture_name")
    fixture_sha = document.get("fixture_sha256")
    if (
        document.get("schema_version") != "VERIFIED_MANIFEST_CHILD_V1"
        or not isinstance(fixture_name, str)
        or _FIXTURE_NAME.fullmatch(fixture_name) is None
        or not isinstance(fixture_sha, str)
        or _SHA256.fullmatch(fixture_sha) is None
    ):
        raise AutomatedResearchError("isolated manifest verification identity differs")
    return fixture_name, fixture_sha


def _verify_fixture_paths_forked(
    *,
    fixture_path: Path,
    manifest_path: Path,
    root: Path,
    as_of_utc: datetime,
    resource_deferred: bool = False,
) -> tuple[int, str, VerifiedFixture | None]:
    """Verify one pair in a child whose exit releases all parser arenas."""

    read_fd, write_fd = os.pipe()
    pid = getattr(os, "fork")()
    if pid == 0:
        os.close(read_fd)
        exit_code = 1
        try:
            verifier = (
                _verify_render_resource_deferred_paths
                if resource_deferred
                else _verify_fixture_paths
            )
            priority, manifest_name, item = verifier(
                fixture_path=fixture_path,
                manifest_path=manifest_path,
                root=root,
                as_of_utc=as_of_utc,
            )
            encoded = _canonical_bytes(
                {
                    "schema_version": "VERIFIED_FIXTURE_CHILD_V1",
                    "priority": priority,
                    "manifest_name": manifest_name,
                    "item": _verified_fixture_payload(item),
                }
            )
            if len(encoded) <= 32 * 1024:
                view = memoryview(encoded)
                while view:
                    written = os.write(write_fd, view)
                    view = view[written:]
                exit_code = 0
        except BaseException:
            exit_code = 1
        finally:
            os.close(write_fd)
            os._exit(exit_code)

    os.close(write_fd)
    chunks: list[bytes] = []
    total = 0
    try:
        while total <= 32 * 1024:
            chunk = os.read(read_fd, min(8192, 32 * 1024 + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
    finally:
        os.close(read_fd)
    _, status = os.waitpid(pid, 0)
    # load_replay_fixture performs its own read after _read_direct_file's cache
    # hint.  Advise again only after child exit, when no verifier references
    # remain, so those pages cannot accumulate across the 63-fixture pass.
    _drop_direct_file_cache(fixture_path)
    _drop_direct_file_cache(manifest_path)
    if getattr(os, "waitstatus_to_exitcode")(status) != 0 or total > 32 * 1024:
        raise AutomatedResearchError("isolated fixture verification failed safely")
    document = _strict_json(b"".join(chunks), "isolated fixture verification")
    payload = _mapping(document, "isolated fixture verification")
    if set(payload) != {"schema_version", "priority", "manifest_name", "item"}:
        raise AutomatedResearchError("isolated fixture verification shape differs")
    priority = _integer(payload.get("priority"), "isolated fixture priority")
    manifest_name = payload.get("manifest_name")
    if (
        payload.get("schema_version") != "VERIFIED_FIXTURE_CHILD_V1"
        or priority not in {0, 1}
        or manifest_name != manifest_path.name
    ):
        raise AutomatedResearchError("isolated fixture verification identity differs")
    item_payload = payload.get("item")
    if item_payload is None:
        return priority, str(manifest_name), None
    item_document = _mapping(item_payload, "isolated verified fixture")
    expected_keys = {
        "path",
        "fixture_sha256",
        "manifest_path",
        "manifest_sha256",
        "session_date",
        "symbol",
        "first_available_at_utc",
        "last_available_at_utc",
        "event_count",
        "strategy_contract_sha256",
    }
    if set(item_document) != expected_keys:
        raise AutomatedResearchError("isolated verified fixture shape differs")
    fixture_match = _FIXTURE_NAME.fullmatch(fixture_path.name)
    manifest_match = _MANIFEST_NAME.fullmatch(manifest_path.name)
    if fixture_match is None or manifest_match is None:
        raise AutomatedResearchError("isolated verified fixture name differs")
    first_available = _parse_utc(
        item_document.get("first_available_at_utc"), "isolated first availability"
    )
    last_available = _parse_utc(
        item_document.get("last_available_at_utc"), "isolated last availability"
    )
    event_count = _integer(item_document.get("event_count"), "isolated event count")
    if (
        item_document.get("path") != str(_absolute_without_links(fixture_path))
        or item_document.get("manifest_path")
        != str(_absolute_without_links(manifest_path))
        or item_document.get("fixture_sha256") != fixture_match.group("sha256")
        or item_document.get("manifest_sha256") != manifest_match.group("sha256")
        or item_document.get("session_date") != fixture_match.group("date")
        or item_document.get("symbol") != fixture_match.group("symbol")
        or item_document.get("strategy_contract_sha256")
        != _strategy_contract_sha256()
        or event_count <= 0
        or first_available > last_available
    ):
        raise AutomatedResearchError("isolated verified fixture evidence differs")
    return (
        priority,
        str(manifest_name),
        VerifiedFixture(
            path=_absolute_without_links(fixture_path),
            fixture_sha256=fixture_match.group("sha256"),
            manifest_path=_absolute_without_links(manifest_path),
            manifest_sha256=manifest_match.group("sha256"),
            session_date=date.fromisoformat(fixture_match.group("date")),
            symbol=fixture_match.group("symbol"),
            first_available_at_utc=first_available,
            last_available_at_utc=last_available,
            event_count=event_count,
            strategy_contract_sha256=_strategy_contract_sha256(),
        ),
    )


def discover_completed_iex_fixtures(
    fixture_root: Path,
    *,
    as_of_utc: datetime,
) -> FixtureInventory:
    """Discover and fully verify direct content-addressed capture pairs."""

    cutoff = _require_utc(as_of_utc, "fixture cutoff")
    root = _absolute_without_links(fixture_root)
    if not root.exists():
        empty_material = {
            "schema_version": AUTOMATED_RESEARCH_SCHEMA,
            "strategy_contract_sha256": _strategy_contract_sha256(),
            "fixtures": [],
        }
        return FixtureInventory(
            (), _content_sha256(empty_material), _strategy_contract_sha256()
        )
    if root.is_symlink() or not root.is_dir():
        raise AutomatedResearchError("fixture root must be one direct directory")
    entries = sorted(root.iterdir(), key=lambda item: item.name)
    if len(entries) > MAX_FIXTURE_DIRECTORY_ENTRIES:
        raise AutomatedResearchError("fixture directory exceeds its fixed entry bound")

    fixtures: dict[str, Path] = {}
    manifest_paths: list[Path] = []
    for entry in entries:
        if entry.is_symlink():
            raise AutomatedResearchError("links are forbidden in the fixture directory")
        if entry.name.endswith(".replay.json"):
            match = _FIXTURE_NAME.fullmatch(entry.name)
            if match is None:
                raise AutomatedResearchError("historical fixture filename is malformed")
            digest = match.group("sha256")
            if digest in fixtures:
                raise AutomatedResearchError("duplicate fixture content address")
            fixtures[digest] = entry
        elif entry.name.endswith(".manifest.json"):
            if _MANIFEST_NAME.fullmatch(entry.name) is None:
                raise AutomatedResearchError("historical manifest filename is malformed")
            manifest_paths.append(entry)
        elif entry.suffix == ".json" or entry.name.endswith(".tmp"):
            raise AutomatedResearchError("unexpected or incomplete fixture artifact")

    manifest_path_groups: dict[str, list[Path]] = {}
    for path in manifest_paths:
        verify_manifest = (
            _verify_manifest_path_forked
            if os.environ.get("RENDER", "").casefold() == "true"
            and hasattr(os, "fork")
            else _verify_manifest_path
        )
        fixture_name, fixture_sha = verify_manifest(path, root)
        if fixture_sha not in fixtures or fixtures[fixture_sha].name != fixture_name:
            raise AutomatedResearchError("orphaned historical manifest is forbidden")
        manifest_path_groups.setdefault(fixture_sha, []).append(path)
    if set(fixtures) != set(manifest_path_groups):
        raise ResearchInputsUnavailable("HISTORICAL_CAPTURE_PAIR_INCOMPLETE")

    render = os.environ.get("RENDER", "").casefold() == "true"
    render_full_verification = bool(
        render
        and hasattr(os, "fork")
        and (memory_limit := _render_memory_limit_bytes()) is not None
        and memory_limit >= RENDER_NIGHTLY_MIN_MEMORY_BYTES
    )
    verified: list[VerifiedFixture] = []
    for digest, fixture_path in fixtures.items():
        candidates: list[tuple[int, str, VerifiedFixture | None]] = []
        for manifest_path in manifest_path_groups[digest]:
            if render and hasattr(os, "fork"):
                candidates.append(
                    _verify_fixture_paths_forked(
                        fixture_path=fixture_path,
                        manifest_path=manifest_path,
                        root=root,
                        as_of_utc=cutoff,
                        resource_deferred=not render_full_verification,
                    )
                )
                continue
            if render:
                candidates.append(
                    _verify_render_resource_deferred_paths(
                        fixture_path=fixture_path,
                        manifest_path=manifest_path,
                        root=root,
                        as_of_utc=cutoff,
                    )
                )
                continue
            candidates.append(
                _verify_fixture_paths(
                    fixture_path=fixture_path,
                    manifest_path=manifest_path,
                    root=root,
                    as_of_utc=cutoff,
                )
            )
        candidates.sort(key=lambda candidate: (candidate[0], candidate[1]))
        chosen = candidates[0][2]
        if chosen is not None:
            verified.append(chosen)
        del candidates, chosen
        gc.collect()
    return _fixture_inventory(verified)


@dataclass(frozen=True, slots=True)
class DatasetFixtureRejection:
    fixture_sha256: str
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class DatasetEvidence:
    dataset_id: str
    path: Path
    dataset_sha256: str
    feature_schema: tuple[str, ...]
    observation_count: int
    fixture_count: int
    labeled_fixture_sha256s: tuple[str, ...]
    no_candidate_fixture_sha256s: tuple[str, ...]
    rejected_fixtures: tuple[DatasetFixtureRejection, ...]
    as_of_utc: datetime


def _all_rejections_are_safe_no_candidate(
    rejections: Sequence[DatasetFixtureRejection],
) -> bool:
    """Recognize only the fixed imputed-dependency no-trade partition."""

    return bool(rejections) and all(
        rejection.reason_codes == (IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,)
        for rejection in rejections
    )


@dataclass(frozen=True, slots=True)
class PreparedResearchWorkflow:
    workflow: str
    arguments: tuple[str, ...]
    input_sha256: str
    fixture_paths: tuple[Path, ...]
    fixture_sha256s: tuple[str, ...]
    dataset_id: str | None = None
    dataset_sha256: str | None = None
    cycle_id: str | None = None
    trial_id: str | None = None
    capture_evidence_sha256: str | None = None
    scheduled_for_utc: datetime | None = None
    evidence_cutoff_utc: datetime | None = None

    @property
    def fixture_count(self) -> int:
        return len(self.fixture_paths)


@dataclass(frozen=True, slots=True)
class ResearchWorkflowOutcome:
    did_work: bool
    reason_code: str
    evidence_sha256: str
    dataset_sha256: str | None = None
    evaluation_artifact_sha256: str | None = None
    evaluation_bundle_sha256: str | None = None
    evaluation_gate_result: str | None = None


def _stable_id(prefix: str, material: Mapping[str, object]) -> str:
    return f"{prefix}_{_content_sha256(material)[:32]}"


def _bounded_arguments(arguments: Sequence[str]) -> tuple[str, ...]:
    result = tuple(str(item) for item in arguments)
    if (
        len(result) > MAX_AUTOMATED_WORKFLOW_ARGUMENTS
        or sum(len(item) + 1 for item in result) > MAX_AUTOMATED_WORKFLOW_ARGUMENT_CHARS
    ):
        raise ResearchInputsUnavailable("RESEARCH_WINDOWS_COMMAND_BOUND_EXCEEDED")
    return result


def _fixture_transport_arguments(
    fixture_paths: Sequence[Path],
    *,
    state_root: Path,
    reserved_arguments: Sequence[str] = (),
) -> tuple[str, ...]:
    argv: list[str] = []
    for path in fixture_paths:
        argv.extend(("--fixture", str(path)))
    if (
        len(fixture_paths) <= MAX_ARGV_RESEARCH_FIXTURES
        and len(argv) + len(reserved_arguments)
        <= MAX_AUTOMATED_WORKFLOW_ARGUMENTS
        and sum(len(item) + 1 for item in (*argv, *reserved_arguments))
        <= MAX_AUTOMATED_WORKFLOW_ARGUMENT_CHARS
    ):
        return tuple(argv)
    manifest = publish_fixture_manifest(
        fixture_paths,
        _absolute_without_links(state_root)
        / "research"
        / "fixture-input-manifests",
    )
    return ("--fixture-manifest", str(manifest))


def _dataset_id(inventory: FixtureInventory, as_of_utc: datetime) -> str:
    return _stable_id(
        "dataset",
        {
            "schema_version": AUTOMATED_RESEARCH_SCHEMA,
            "kind": "mature_market_labels",
            "as_of_utc": _utc_text(as_of_utc),
            "inventory_sha256": inventory.inventory_sha256,
            "fixture_sha256s": inventory.fixture_sha256s,
        },
    )


def _dataset_fixture_sha256s(value: object, name: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise AutomatedResearchError(f"{name} must be an array")
    result = tuple(value)
    if any(not isinstance(item, str) or _SHA256.fullmatch(item) is None for item in result):
        raise AutomatedResearchError(f"{name} must contain full lowercase SHA-256 values")
    if len(set(result)) != len(result):
        raise AutomatedResearchError(f"{name} must not contain duplicates")
    return result


def _dataset_rejections(value: object, name: str) -> tuple[DatasetFixtureRejection, ...]:
    if not isinstance(value, list):
        raise AutomatedResearchError(f"{name} must be an array")
    result: list[DatasetFixtureRejection] = []
    for index, item in enumerate(value):
        record = _mapping(item, f"{name}[{index}]")
        if set(record) != {"fixture_sha256", "reason_codes"}:
            raise AutomatedResearchError(
                f"{name}[{index}] schema is not exact"
            )
        fixture_sha256 = record.get("fixture_sha256")
        reason_codes = record.get("reason_codes")
        if (
            not isinstance(fixture_sha256, str)
            or _SHA256.fullmatch(fixture_sha256) is None
            or not isinstance(reason_codes, list)
            or not reason_codes
            or any(
                not isinstance(reason, str)
                or reason not in DATASET_REJECTION_REASON_CODES
                for reason in reason_codes
            )
            or len(set(reason_codes)) != len(reason_codes)
            or reason_codes
            != sorted(
                reason_codes,
                key=DATASET_REJECTION_REASON_CODE_ORDER.index,
            )
        ):
            raise AutomatedResearchError(
                f"{name}[{index}] identity or reason code is invalid"
            )
        result.append(
            DatasetFixtureRejection(
                fixture_sha256=fixture_sha256,
                reason_codes=tuple(reason_codes),
            )
        )
    if len({item.fixture_sha256 for item in result}) != len(result):
        raise AutomatedResearchError(f"{name} must not contain duplicate fixtures")
    return tuple(result)


def _validate_dataset_fixture_partition(
    *,
    fixture_sha256s: tuple[str, ...],
    labeled_fixture_sha256s: tuple[str, ...],
    no_candidate_fixture_sha256s: tuple[str, ...],
    rejected_fixtures: tuple[DatasetFixtureRejection, ...],
    name: str,
) -> None:
    positions = {fixture_sha256: index for index, fixture_sha256 in enumerate(fixture_sha256s)}
    rejected_sha256s = tuple(item.fixture_sha256 for item in rejected_fixtures)
    partitioned = (
        *labeled_fixture_sha256s,
        *no_candidate_fixture_sha256s,
        *rejected_sha256s,
    )
    if any(fixture_sha256 not in positions for fixture_sha256 in partitioned):
        raise AutomatedResearchError(f"{name} contains an unknown fixture")
    if len(set(partitioned)) != len(partitioned):
        raise AutomatedResearchError(f"{name} fixture buckets are not disjoint")
    for bucket in (
        labeled_fixture_sha256s,
        no_candidate_fixture_sha256s,
        rejected_sha256s,
    ):
        if tuple(sorted(bucket, key=positions.__getitem__)) != bucket:
            raise AutomatedResearchError(f"{name} fixture bucket is out of input order")
    if set(partitioned) != set(fixture_sha256s):
        raise AutomatedResearchError(f"{name} fixture accounting is incomplete")


def _load_exact_dataset(
    *,
    state_root: Path,
    inventory: FixtureInventory,
    scheduled_for_utc: datetime,
    require_observations: bool = True,
) -> DatasetEvidence:
    meta_root = _absolute_without_links(state_root) / "meta-training"
    pointer_path = meta_root / "latest_dataset.json"
    if not pointer_path.exists():
        raise ResearchInputsUnavailable("WEEKLY_EXACT_DATASET_MISSING")
    raw = _read_direct_file(
        pointer_path,
        parent=meta_root,
        maximum_bytes=MAX_DATASET_POINTER_BYTES,
        label="latest dataset pointer",
    )
    pointer = _strict_json(raw, "latest dataset pointer")
    if raw != _canonical_bytes(pointer):
        raise AutomatedResearchError("latest dataset pointer is not canonical")
    if set(pointer) != _DATASET_POINTER_KEYS:
        raise AutomatedResearchError("latest dataset pointer schema is not exact")
    as_of = _parse_utc(pointer.get("as_of_utc"), "dataset as_of_utc")
    if as_of > scheduled_for_utc:
        raise AutomatedResearchError(
            "latest dataset uses evidence after the weekly cutoff"
        )
    expected_id = _dataset_id(inventory, as_of)
    dataset_id = pointer.get("dataset_id")
    dataset_sha256 = pointer.get("dataset_sha256")
    fixture_sha256s = pointer.get("fixture_sha256s")
    feature_schema = pointer.get("feature_schema")
    observation_count = _nonnegative_integer(
        pointer.get("observation_count"), "dataset observation count"
    )
    fixture_count = _nonnegative_integer(
        pointer.get("fixture_count"), "dataset fixture count"
    )
    no_candidate_count = _nonnegative_integer(
        pointer.get("no_candidate_session_count"),
        "dataset no-candidate fixture count",
    )
    rejected_count = _nonnegative_integer(
        pointer.get("rejected_fixture_count"), "dataset rejected fixture count"
    )
    no_candidate_sha256s = _dataset_fixture_sha256s(
        pointer.get("no_candidate_fixture_sha256s"),
        "dataset no-candidate fixture SHA-256s",
    )
    labeled_sha256s = _dataset_fixture_sha256s(
        pointer.get("labeled_fixture_sha256s"),
        "dataset labeled fixture SHA-256s",
    )
    rejected_fixtures = _dataset_rejections(
        pointer.get("rejected_fixtures"), "dataset rejected fixtures"
    )
    if (
        dataset_id != expected_id
        or fixture_sha256s != inventory.fixture_sha256s
        and fixture_sha256s != list(inventory.fixture_sha256s)
    ):
        raise ResearchInputsUnavailable("WEEKLY_EXACT_DATASET_STALE")
    if (
        not isinstance(dataset_sha256, str)
        or _SHA256.fullmatch(dataset_sha256) is None
        or not isinstance(feature_schema, (list, tuple))
        or not feature_schema
        or any(not isinstance(item, str) or not item for item in feature_schema)
        or fixture_count != len(inventory.fixtures)
        or no_candidate_count != len(no_candidate_sha256s)
        or rejected_count != len(rejected_fixtures)
        or rejected_count > 0
        and observation_count == 0
        and not _all_rejections_are_safe_no_candidate(rejected_fixtures)
        or observation_count != len(labeled_sha256s)
        or pointer.get("schema_version") != DATASET_POINTER_SCHEMA_VERSION
        or pointer.get("fixture_partition_complete") is not True
        or pointer.get("status")
        != (
            "MATURE_MARKET_LABELS_FINALIZED"
            if observation_count > 0
            else "DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES"
        )
        or pointer.get("label_source")
        != "immutable_market_data_mature_outcome"
        or pointer.get("paper_fills_used_as_labels") is not False
        or pointer.get("provider_calls") != 0
        or pointer.get("orders_submitted") != 0
    ):
        raise AutomatedResearchError(
            "latest dataset does not bind the exact fixture set"
        )
    _validate_dataset_fixture_partition(
        fixture_sha256s=inventory.fixture_sha256s,
        labeled_fixture_sha256s=labeled_sha256s,
        no_candidate_fixture_sha256s=no_candidate_sha256s,
        rejected_fixtures=rejected_fixtures,
        name="latest dataset",
    )
    if require_observations and observation_count == 0:
        raise ResearchInputsUnavailable("WEEKLY_DATASET_HAS_NO_MATURE_OBSERVATIONS")
    dataset_root = meta_root / "datasets"
    dataset_path = _absolute_without_links(Path(str(pointer.get("dataset_path"))))
    expected_path = dataset_root / f"{dataset_id}.jsonl"
    if dataset_path != expected_path:
        raise AutomatedResearchError("latest dataset path is not content-derived")
    if not dataset_path.exists():
        raise ResearchInputsUnavailable("WEEKLY_EXACT_DATASET_BYTES_MISSING")
    dataset_raw = _read_direct_file(
        dataset_path,
        parent=dataset_root,
        maximum_bytes=MAX_DATASET_BYTES,
        label="exact meta dataset",
        minimum_bytes=0 if observation_count == 0 else 1,
    )
    if hashlib.sha256(dataset_raw).hexdigest() != dataset_sha256:
        raise AutomatedResearchError("latest dataset bytes do not match their hash")
    if (
        len(tuple(line for line in dataset_raw.splitlines() if line))
        != observation_count
    ):
        raise AutomatedResearchError(
            "latest dataset row count differs from its pointer"
        )
    return DatasetEvidence(
        dataset_id=str(dataset_id),
        path=dataset_path,
        dataset_sha256=dataset_sha256,
        feature_schema=tuple(str(item) for item in feature_schema),
        observation_count=observation_count,
        fixture_count=fixture_count,
        labeled_fixture_sha256s=labeled_sha256s,
        no_candidate_fixture_sha256s=no_candidate_sha256s,
        rejected_fixtures=rejected_fixtures,
        as_of_utc=as_of,
    )


def _publish_capture_evidence(
    state_root: Path, payload: Mapping[str, object]
) -> tuple[Path, str]:
    envelope = {
        "schema_version": AUTOMATED_RESEARCH_SCHEMA,
        "artifact_type": "automated_research_capture_batch",
        "broker_clients_constructed": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "orders_submitted": 0,
        "orders_canceled": 0,
        "positions_mutated": 0,
        "live_money_execution": "FORBIDDEN",
        "adaptive_champion": "NO_TRADE",
        "strategy_edge": RUNTIME_EDGE_CLAIM,
        "payload": dict(payload),
    }
    encoded = _canonical_bytes(envelope)
    digest = hashlib.sha256(encoded).hexdigest()
    directory = (
        _absolute_without_links(state_root)
        / "research"
        / "automated-capture"
        / digest[:2]
    )
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{digest}.json"
    if target.exists():
        if target.is_symlink() or target.read_bytes() != encoded:
            raise AutomatedResearchError(
                "capture evidence content address is inconsistent"
            )
        return target, digest
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory, prefix=f".{digest}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != encoded:
                raise AutomatedResearchError(
                    "capture evidence publication raced with different bytes"
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return target, digest


def _terminal_catchup_exclusion_root(state_root: Path) -> Path:
    return (
        _absolute_without_links(state_root)
        / "research"
        / "historical-catchup-terminal-exclusions"
    )


def _load_terminal_catchup_exclusions(
    state_root: Path,
) -> tuple[frozenset[tuple[date, str, str]], tuple[str, ...]]:
    root = _absolute_without_links(
        _terminal_catchup_exclusion_root(state_root)
    )
    if not root.exists():
        return frozenset(), ()
    if not root.is_dir():
        raise AutomatedResearchError(
            "historical catch-up terminal-exclusion root is not a directory"
        )
    entries = tuple(sorted(root.iterdir(), key=lambda path: path.name))
    if len(entries) > MAX_TERMINAL_CATCHUP_EXCLUSION_RECORDS:
        raise AutomatedResearchError(
            "historical catch-up terminal-exclusion record bound exceeded"
        )
    keys: set[tuple[date, str, str]] = set()
    digests: list[str] = []
    authority = {
        "provider_calls": 1,
        "provider_writes": 0,
        "broker_clients_constructed": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "orders_submitted": 0,
        "orders_canceled": 0,
        "positions_mutated": 0,
        "automatic_promotion": False,
        "runtime_source_authority": "NONE",
        "live_money_execution": "FORBIDDEN",
    }
    for entry in entries:
        match = re.fullmatch(r"([0-9a-f]{64})\.json", entry.name)
        if match is None:
            raise AutomatedResearchError(
                "unexpected historical catch-up terminal-exclusion entry"
            )
        digest = match.group(1)
        raw = _read_direct_file(
            entry,
            parent=root,
            maximum_bytes=MAX_TERMINAL_CATCHUP_EXCLUSION_BYTES,
            label="historical catch-up terminal exclusion",
        )
        if hashlib.sha256(raw).hexdigest() != digest:
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion content address differs"
            )
        document = _strict_json(raw, "historical catch-up terminal exclusion")
        if raw != _canonical_bytes(document):
            raise AutomatedResearchError(
                "historical catch-up terminal exclusion is not canonical"
            )
        target = _mapping(
            document.get("target"),
            "historical catch-up terminal-exclusion target",
        )
        if (
            set(document)
            != {
                "schema_version",
                "artifact_type",
                "recorded_at_utc",
                "target",
                "failure_reason_code",
                "authority",
            }
            or document.get("schema_version") != 1
            or document.get("artifact_type")
            != "historical_catchup_terminal_exclusion_v1"
            or set(target)
            != {
                "session_date",
                "symbol",
                "capture_contract_identity_sha256",
            }
            or document.get("failure_reason_code")
            not in TERMINAL_CATCHUP_FAILURE_REASON_CODES
            or document.get("authority") != authority
        ):
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion contract is invalid"
            )
        recorded_at = _parse_utc(
            document.get("recorded_at_utc"),
            "historical catch-up terminal-exclusion timestamp",
        )
        if _utc_text(recorded_at) != document.get("recorded_at_utc"):
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion timestamp is not canonical"
            )
        try:
            session_date = date.fromisoformat(str(target.get("session_date")))
        except ValueError as exc:
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion date is invalid"
            ) from exc
        symbol = target.get("symbol")
        contract_identity = target.get("capture_contract_identity_sha256")
        if (
            session_date.isoformat() != target.get("session_date")
            or symbol not in FIXED_RESEARCH_UNIVERSE
            or not isinstance(contract_identity, str)
            or _SHA256.fullmatch(contract_identity) is None
        ):
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion target is invalid"
            )
        keys.add((session_date, str(symbol), contract_identity))
        digests.append(digest)
    return frozenset(keys), tuple(digests)


def _publish_terminal_catchup_exclusion(
    state_root: Path,
    *,
    session_date: date,
    symbol: str,
    capture_contract_identity_sha256: str,
    failure_reason_code: str,
    recorded_at_utc: datetime,
) -> tuple[Path, str]:
    if (
        symbol not in FIXED_RESEARCH_UNIVERSE
        or _SHA256.fullmatch(capture_contract_identity_sha256) is None
        or failure_reason_code not in TERMINAL_CATCHUP_FAILURE_REASON_CODES
    ):
        raise AutomatedResearchError(
            "historical catch-up terminal exclusion is outside its contract"
        )
    envelope = {
        "schema_version": 1,
        "artifact_type": "historical_catchup_terminal_exclusion_v1",
        "recorded_at_utc": _utc_text(recorded_at_utc),
        "target": {
            "session_date": session_date.isoformat(),
            "symbol": symbol,
            "capture_contract_identity_sha256": (
                capture_contract_identity_sha256
            ),
        },
        "failure_reason_code": failure_reason_code,
        "authority": {
            "provider_calls": 1,
            "provider_writes": 0,
            "broker_clients_constructed": 0,
            "order_intents_created": 0,
            "client_order_ids_created": 0,
            "orders_submitted": 0,
            "orders_canceled": 0,
            "positions_mutated": 0,
            "automatic_promotion": False,
            "runtime_source_authority": "NONE",
            "live_money_execution": "FORBIDDEN",
        },
    }
    encoded = _canonical_bytes(envelope)
    if len(encoded) > MAX_TERMINAL_CATCHUP_EXCLUSION_BYTES:
        raise AutomatedResearchError(
            "historical catch-up terminal exclusion exceeds its byte bound"
        )
    digest = hashlib.sha256(encoded).hexdigest()
    directory = _terminal_catchup_exclusion_root(state_root)
    directory.mkdir(parents=True, exist_ok=True)
    directory = _absolute_without_links(directory)
    target = directory / f"{digest}.json"
    if target.exists():
        if target.is_symlink() or target.read_bytes() != encoded:
            raise AutomatedResearchError(
                "historical catch-up terminal-exclusion content address is inconsistent"
            )
        return target, digest
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory,
        prefix=f".{digest}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != encoded:
                raise AutomatedResearchError(
                    "historical catch-up terminal-exclusion publication raced"
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return target, digest


def _run_verified_weekly_evaluation(
    *,
    state_root: Path,
    plan: PreparedResearchWorkflow,
) -> tuple[PublishedEvaluation, str]:
    """Publish and independently verify one offline weekly evaluation bundle."""

    research_root = _absolute_without_links(state_root) / "research"
    try:
        input_manifest_path = publish_evaluation_input_manifest(
            research_root,
            plan.fixture_paths,
        )
        loaded_input = load_evaluation_input_manifest(input_manifest_path)
        published = run_evaluation(input_manifest_path, state_root)
    except EvaluationRunnerError as exc:
        raise AutomatedResearchError(
            "weekly evaluation artifact construction failed"
        ) from exc
    except Exception as exc:
        raise AutomatedResearchError(
            "weekly evaluation artifact construction failed"
        ) from exc

    input_hashes = tuple(session.fixture_sha256 for session in loaded_input.sessions)
    if (
        len(input_hashes) != len(plan.fixture_sha256s)
        or tuple(sorted(input_hashes)) != tuple(sorted(plan.fixture_sha256s))
        or published.input_manifest_sha256 != loaded_input.manifest_sha256
        or published.evaluator_implementation_sha256
        != loaded_input.evaluator_implementation_sha256
        or input_manifest_path
        != research_root / f"evaluation-input-{loaded_input.manifest_sha256}.json"
    ):
        raise AutomatedResearchError(
            "weekly evaluation input lineage differs from its plan"
        )

    artifact_root = research_root / "evaluations" / "artifacts"
    artifact_path = _absolute_without_links(published.artifact_path)
    expected_artifact_path = artifact_root / (
        f"evaluation-bundle-{published.artifact_sha256}.json"
    )
    if artifact_path != expected_artifact_path:
        raise AutomatedResearchError(
            "weekly evaluation artifact path is not content-derived"
        )
    raw = _read_direct_file(
        artifact_path,
        parent=artifact_root,
        maximum_bytes=MAX_EVALUATION_ARTIFACT_BYTES,
        label="weekly evaluation artifact",
    )
    if hashlib.sha256(raw).hexdigest() != published.artifact_sha256:
        raise AutomatedResearchError(
            "weekly evaluation artifact bytes differ from their hash"
        )
    document = _strict_json(raw, "weekly evaluation artifact")
    if raw != _canonical_bytes(document) or set(document) != {
        "schema_version",
        "artifact_type",
        "input_manifest_sha256",
        "evaluator_implementation_sha256",
        "authority",
        "activity",
        "bundle",
    }:
        raise AutomatedResearchError("weekly evaluation artifact schema is not exact")
    expected_authority = {
        "provider_access": "NONE",
        "broker_access": "NONE",
        "order_authority": "NO_TRADE",
        "adaptive_model_authority": "SHADOW_ONLY",
        "strategy_edge": RUNTIME_EDGE_CLAIM,
        "automatic_promotion": False,
        "live_money_execution": "FORBIDDEN",
    }
    expected_activity = {
        "provider_calls": 0,
        "broker_clients_constructed": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "submissions": 0,
        "cancellations": 0,
        "replacements": 0,
        "position_mutations": 0,
    }
    bundle = _mapping(document.get("bundle"), "weekly evaluation bundle")
    gate = _mapping(bundle.get("gate_evaluation"), "weekly evaluation gate")
    bundle_fixtures = bundle.get("fixture_sha256s")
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
        document.get("schema_version") != OUTPUT_SCHEMA_VERSION
        or document.get("artifact_type") != OUTPUT_ARTIFACT_TYPE
        or document.get("input_manifest_sha256") != loaded_input.manifest_sha256
        or document.get("evaluator_implementation_sha256")
        != loaded_input.evaluator_implementation_sha256
        or document.get("authority") != expected_authority
        or document.get("activity") != expected_activity
        or not isinstance(bundle_fixtures, list)
        or len(bundle_fixtures) != len(plan.fixture_sha256s)
        or any(
            not isinstance(value, str) or _SHA256.fullmatch(value) is None
            for value in bundle_fixtures
        )
        or tuple(sorted(str(value) for value in bundle_fixtures))
        != tuple(sorted(plan.fixture_sha256s))
        or bundle.get("bundle_sha256") != published.bundle_sha256
        or bundle.get("edge_status") != RUNTIME_EDGE_CLAIM
        or bundle.get("adaptive_model_authority") != "SHADOW_ONLY"
        or bundle.get("live_money_execution") != "FORBIDDEN"
        or bundle.get("automatic_promotion") is not False
        or any(value != 0 for value in zero_fields)
        or gate.get("result") != published.gate_result
    ):
        raise AutomatedResearchError(
            "weekly evaluation artifact lost lineage or authority"
        )
    return published, loaded_input.manifest_sha256


class AutomatedResearchCoordinator:
    """Prepare bounded, evidence-bearing nightly and weekly CLI arguments."""

    def __init__(
        self,
        *,
        state_root: Path,
        invoker: _Invoker,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.state_root = _absolute_without_links(state_root)
        self.fixture_root = self.state_root / "research" / "fixtures"
        self.invoker = invoker
        self._now = now or (lambda: datetime.now(UTC))

    def _now_utc(self) -> datetime:
        return _require_utc(self._now(), "automated research clock")

    @staticmethod
    def _safe_capture_payload(payload: Mapping[str, object]) -> None:
        if (
            payload.get("requested_operation") != "capture-history"
            or payload.get("classification") != "HISTORICAL_RECONSTRUCTION_ONLY"
            or payload.get("fixed_alpaca_get_adapters_only") is not True
            or payload.get("provider_writes") != 0
            or payload.get("orders_submitted") != 0
            or payload.get("active_order_authority") != "NO_TRADE"
            or payload.get("secret_values_included") is not False
            or payload.get("provider_response_payloads_included") is not False
        ):
            raise AutomatedResearchError("capture-history lost its GET-only authority")

    def _capture(
        self,
        session_date: date,
        symbol: str,
        *,
        deadline_seconds: int = CAPTURE_DEADLINE_SECONDS,
    ) -> dict[str, object]:
        if (
            isinstance(deadline_seconds, bool)
            or deadline_seconds
            not in (CAPTURE_DEADLINE_SECONDS, CATCHUP_CAPTURE_DEADLINE_SECONDS)
        ):
            raise AutomatedResearchError(
                "capture deadline is outside the sealed allowlist"
            )
        arguments = (
            "--date",
            session_date.isoformat(),
            "--symbol",
            symbol,
            "--feed",
            CAPTURE_FEED,
            "--scenario",
            CAPTURE_SCENARIO,
            "--seed",
            str(CAPTURE_SEED),
            "--deadline-seconds",
            str(deadline_seconds),
        )
        invocation = self.invoker.invoke("capture-history", arguments)
        payload = invocation.payload
        if not isinstance(payload, Mapping):
            raise AutomatedResearchError("capture-history output is not an object")
        self._safe_capture_payload(payload)
        status = payload.get("status")
        if invocation.return_code == 0:
            fixture = _mapping(payload.get("fixture"), "capture fixture")
            if (
                status != "CAPTURED"
                or payload.get("reason_code") != "GET_ONLY_CAPTURE_COMPLETE"
                or payload.get("symbol") != symbol
                or payload.get("feed") != CAPTURE_FEED
                or payload.get("scenario") != CAPTURE_SCENARIO
                or payload.get("seed") != CAPTURE_SEED
                or not isinstance(fixture.get("sha256"), str)
                or _SHA256.fullmatch(str(fixture.get("sha256"))) is None
            ):
                raise AutomatedResearchError(
                    "capture-history success output is invalid"
                )
            session = _mapping(payload.get("session"), "capture session")
            if session.get("date") != session_date.isoformat():
                raise AutomatedResearchError(
                    "capture-history returned a different session"
                )
            fixture_path = _absolute_without_links(Path(str(fixture.get("path"))))
            if fixture_path.parent != self.fixture_root:
                raise AutomatedResearchError(
                    "capture-history wrote outside the fixture root"
                )
            return {
                "session_date": session_date.isoformat(),
                "symbol": symbol,
                "status": "CAPTURED",
                "reason_code": "GET_ONLY_CAPTURE_COMPLETE",
                "fixture_sha256": fixture.get("sha256"),
            }
        error_type = payload.get("error_type")
        reason_code = payload.get("reason_code")
        if (
            status != "FAILED_SAFE"
            or not isinstance(error_type, str)
            or reason_code not in CAPTURE_FAILURE_REASON_CODES
        ):
            raise AutomatedResearchError("capture-history failure output is invalid")
        return {
            "session_date": session_date.isoformat(),
            "symbol": symbol,
            "status": "FAILED_SAFE",
            "reason_code": reason_code,
        }

    def _catchup_budget_available(self, now_utc: datetime) -> bool:
        now = _require_utc(now_utc, "historical catch-up clock")
        local_now = now.astimezone(CHICAGO)
        operator_start = datetime.combine(
            local_now.date(),
            BRAIN_OPERATOR_START_LOCAL_TIME,
            tzinfo=CHICAGO,
        ).astimezone(UTC)
        return now + timedelta(seconds=CATCHUP_BRAIN_RESERVE_SECONDS) <= operator_start

    def _acquire_latest_prior_session(
        self,
        *,
        scheduled_for_utc: datetime,
    ) -> tuple[FixtureInventory, str | None, datetime]:
        scheduled = _require_utc(scheduled_for_utc, "scheduled research slot")
        initial_cutoff = self._now_utc()
        initial = discover_completed_iex_fixtures(
            self.fixture_root, as_of_utc=initial_cutoff
        )
        indexed = initial.by_key()
        reference_date = min(
            scheduled.astimezone(NEW_YORK).date(),
            self._now_utc().astimezone(NEW_YORK).date(),
        )
        newest_allowed = reference_date
        target: date | None = None
        attempts: list[dict[str, object]] = []
        probes: list[dict[str, object]] = []
        capture_failure = False

        for offset in range(MAX_CAPTURE_LOOKBACK_DAYS):
            candidate = newest_allowed - timedelta(days=offset)
            existing = [
                indexed[(candidate, symbol)]
                for symbol in FIXED_RESEARCH_UNIVERSE
                if (candidate, symbol) in indexed
            ]
            if existing:
                target = candidate
                break
            probe = self._capture(candidate, FIXED_RESEARCH_UNIVERSE[0])
            probes.append(dict(probe))
            if probe["status"] == "CAPTURED":
                target = candidate
                attempts.append(probe)
                break
            if probe.get("reason_code") == "CAPTURE_MARKET_CLOSED":
                continue
            attempts.append(probe)
            capture_failure = True
            break

        if target is not None:
            for symbol in FIXED_RESEARCH_UNIVERSE:
                if any(
                    item.get("session_date") == target.isoformat()
                    and item.get("symbol") == symbol
                    for item in attempts
                ):
                    continue
                existing = indexed.get((target, symbol))
                if existing is not None:
                    attempts.append(
                        {
                            "session_date": target.isoformat(),
                            "symbol": symbol,
                            "status": "ALREADY_CAPTURED",
                            "reason_code": "VERIFIED_CONTENT_ALREADY_PRESENT",
                            "fixture_sha256": existing.fixture_sha256,
                        }
                    )
                    continue
                result = self._capture(target, symbol)
                attempts.append(result)
                if result["status"] != "CAPTURED":
                    capture_failure = True

        verification_cutoff = self._now_utc()
        refreshed: FixtureInventory | None = None
        integrity_reason: str | None = None
        catchup: dict[str, object] = {
            "status": "NOT_ATTEMPTED",
            "reason_code": "CATCHUP_REQUIRES_COMPLETE_NEWEST_SESSION",
            "provider_calls": 0,
            "terminal_exclusion_records_loaded": 0,
            "terminal_exclusion_sha256s": [],
            "lookback_calendar_days": CATCHUP_LOOKBACK_CALENDAR_DAYS,
            "deadline_seconds": CATCHUP_CAPTURE_DEADLINE_SECONDS,
            "process_timeout_grace_seconds": (
                CATCHUP_PROCESS_TIMEOUT_GRACE_SECONDS
            ),
            "brain_reserve_seconds": CATCHUP_BRAIN_RESERVE_SECONDS,
        }
        try:
            refreshed = discover_completed_iex_fixtures(
                self.fixture_root, as_of_utc=verification_cutoff
            )
        except AutomatedResearchError as exc:
            integrity_reason = type(exc).__name__
        target_complete_before_catchup = False
        if target is not None and refreshed is not None:
            target_complete_before_catchup = all(
                (target, symbol) in refreshed.by_key()
                for symbol in FIXED_RESEARCH_UNIVERSE
            )
        if (
            target_complete_before_catchup
            and target is not None
            and refreshed is not None
        ):
            if not self._catchup_budget_available(verification_cutoff):
                catchup.update(
                    {
                        "status": "SKIPPED_SAFE",
                        "reason_code": "CATCHUP_SKIPPED_BRAIN_RESERVE",
                    }
                )
            else:
                try:
                    from .evolution.real_data import (
                        HistoricalEvolutionDataError,
                        select_oldest_compatible_three_of_four_gap,
                    )

                    terminal_exclusions, terminal_exclusion_sha256s = (
                        _load_terminal_catchup_exclusions(self.state_root)
                    )
                    catchup["terminal_exclusion_records_loaded"] = len(
                        terminal_exclusion_sha256s
                    )
                    catchup["terminal_exclusion_sha256s"] = list(
                        terminal_exclusion_sha256s
                    )
                    unfiltered_catchup_target = (
                        select_oldest_compatible_three_of_four_gap(
                            refreshed,
                            newest_session_date=target,
                            lookback_calendar_days=(
                                CATCHUP_LOOKBACK_CALENDAR_DAYS
                            ),
                        )
                    )
                    catchup_target = (
                        select_oldest_compatible_three_of_four_gap(
                            refreshed,
                            newest_session_date=target,
                            lookback_calendar_days=(
                                CATCHUP_LOOKBACK_CALENDAR_DAYS
                            ),
                            terminal_exclusions=terminal_exclusions,
                        )
                    )
                except HistoricalEvolutionDataError as exc:
                    integrity_reason = type(exc).__name__
                    catchup.update(
                        {
                            "status": "FAILED_SAFE",
                            "reason_code": "CATCHUP_INVENTORY_INTEGRITY_FAILED",
                        }
                    )
                else:
                    if catchup_target is None:
                        catchup.update(
                            {
                                "status": "SKIPPED_SAFE",
                                "reason_code": (
                                    "CATCHUP_ALL_COMPATIBLE_GAPS_TERMINALLY_EXCLUDED"
                                    if unfiltered_catchup_target is not None
                                    else "CATCHUP_COMPATIBLE_GAP_NOT_DUE"
                                ),
                            }
                        )
                    else:
                        catchup["capture_contract_identity_sha256"] = (
                            catchup_target.capture_contract_identity_sha256
                        )
                        catchup["provider_calls"] = 1
                        if int(catchup["provider_calls"]) > (
                            MAX_CATCHUP_SESSION_ATTEMPTS
                            * MAX_CATCHUP_SYMBOL_CAPTURES
                        ):
                            raise AutomatedResearchError(
                                "historical catch-up call bound exceeded"
                            )
                        try:
                            catchup_result = self._capture(
                                catchup_target.session_date,
                                catchup_target.missing_symbol,
                                deadline_seconds=(
                                    CATCHUP_CAPTURE_DEADLINE_SECONDS
                                ),
                            )
                        except (
                            OSError,
                            TimeoutError,
                        ):
                            catchup.update(
                                {
                                    "session_date": (
                                        catchup_target.session_date.isoformat()
                                    ),
                                    "symbol": catchup_target.missing_symbol,
                                    "status": "FAILED_SAFE",
                                    "reason_code": (
                                        "CATCHUP_PROVIDER_INVOCATION_FAILED"
                                    ),
                                }
                            )
                        except RuntimeError as exc:
                            invoker_output_failures = frozenset(
                                {
                                    "workflow returned no bounded machine output",
                                    "workflow output is not one sanitized JSON object",
                                    "workflow output root must be an object",
                                }
                            )
                            if (
                                type(exc).__module__
                                != "alpaca_bot.autonomy_runtime"
                                or type(exc).__name__ != "TrustedRuntimeError"
                                or str(exc) not in invoker_output_failures
                            ):
                                raise
                            catchup.update(
                                {
                                    "session_date": (
                                        catchup_target.session_date.isoformat()
                                    ),
                                    "symbol": catchup_target.missing_symbol,
                                    "status": "FAILED_SAFE",
                                    "reason_code": (
                                        "CATCHUP_PROVIDER_INVOCATION_FAILED"
                                    ),
                                }
                            )
                        else:
                            catchup.update(catchup_result)
                        verification_cutoff = self._now_utc()
                        failure_reason_code = catchup.get("reason_code")
                        if (
                            catchup.get("status") == "FAILED_SAFE"
                            and isinstance(failure_reason_code, str)
                            and failure_reason_code
                            in TERMINAL_CATCHUP_FAILURE_REASON_CODES
                        ):
                            _, exclusion_sha256 = (
                                _publish_terminal_catchup_exclusion(
                                    self.state_root,
                                    session_date=catchup_target.session_date,
                                    symbol=catchup_target.missing_symbol,
                                    capture_contract_identity_sha256=(
                                        catchup_target.capture_contract_identity_sha256
                                    ),
                                    failure_reason_code=failure_reason_code,
                                    recorded_at_utc=verification_cutoff,
                                )
                            )
                            catchup["terminal_exclusion_recorded"] = True
                            catchup["terminal_exclusion_sha256"] = (
                                exclusion_sha256
                            )
                        try:
                            refreshed = discover_completed_iex_fixtures(
                                self.fixture_root,
                                as_of_utc=verification_cutoff,
                            )
                        except AutomatedResearchError as exc:
                            integrity_reason = type(exc).__name__
                            refreshed = None
                        catchup_key = (
                            catchup_target.session_date,
                            catchup_target.missing_symbol,
                        )
                        verified_after_capture = bool(
                            refreshed is not None
                            and catchup_key in refreshed.by_key()
                        )
                        complete_after_capture = bool(
                            refreshed is not None
                            and all(
                                (catchup_target.session_date, symbol)
                                in refreshed.by_key()
                                for symbol in FIXED_RESEARCH_UNIVERSE
                            )
                        )
                        catchup["verification_reason_code"] = (
                            "VERIFIED_CONTENT_PRESENT"
                            if verified_after_capture
                            else "VERIFIED_CONTENT_MISSING"
                        )
                        catchup["completed_date_verified"] = (
                            complete_after_capture
                        )
        complete = False
        eligible_inventory: FixtureInventory | None = None
        missing_symbols = tuple(FIXED_RESEARCH_UNIVERSE)
        if target is not None and refreshed is not None:
            refreshed_index = refreshed.by_key()
            missing_symbols = tuple(
                symbol
                for symbol in FIXED_RESEARCH_UNIVERSE
                if (target, symbol) not in refreshed_index
            )
            complete = (
                len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols)
                >= MINIMUM_RESEARCH_COHORT_SYMBOLS
            )
            if complete:
                eligible_inventory = complete_session_fixture_inventory(
                    refreshed,
                    through_session_date=target,
                )
        refreshed_index = {} if refreshed is None else refreshed.by_key()
        for result in attempts:
            result_symbol = result.get("symbol")
            result_date = result.get("session_date")
            verified = bool(
                target is not None
                and result_date == target.isoformat()
                and isinstance(result_symbol, str)
                and (target, result_symbol) in refreshed_index
            )
            result["verification_reason_code"] = (
                "VERIFIED_CONTENT_PRESENT"
                if verified
                else "VERIFIED_CONTENT_MISSING"
            )
        evidence_path, evidence_sha256 = _publish_capture_evidence(
            self.state_root,
            {
                "scheduled_for_utc": _utc_text(scheduled),
                "verification_cutoff_utc": _utc_text(verification_cutoff),
                "target_session_date": None if target is None else target.isoformat(),
                "fixed_universe": list(FIXED_RESEARCH_UNIVERSE),
                "feed": CAPTURE_FEED,
                "scenario": CAPTURE_SCENARIO,
                "seed": CAPTURE_SEED,
                "deadline_seconds_per_symbol": CAPTURE_DEADLINE_SECONDS,
                "lookback_days": MAX_CAPTURE_LOOKBACK_DAYS,
                "calendar_probes": probes,
                "symbol_results": attempts,
                "historical_catchup": catchup,
                "missing_symbols": list(missing_symbols),
                "target_complete": complete,
                "cohort_minimum_symbols": MINIMUM_RESEARCH_COHORT_SYMBOLS,
                "captured_symbol_count": (
                    len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols)
                ),
                "capture_failure": capture_failure,
                "integrity_failure_type": integrity_reason,
                "verified_fixture_count": (
                    0 if refreshed is None else len(refreshed.fixtures)
                ),
                "eligible_complete_session_fixture_count": (
                    0
                    if eligible_inventory is None
                    else len(eligible_inventory.fixtures)
                ),
                "partial_or_future_fixtures_excluded": (
                    0
                    if refreshed is None or eligible_inventory is None
                    else len(refreshed.fixtures) - len(eligible_inventory.fixtures)
                ),
            },
        )
        if integrity_reason is not None:
            raise AutomatedResearchError(
                "captured fixture inventory failed strict verification"
            )
        if target is None:
            raise ResearchInputsUnavailable(
                "LATEST_OFFICIAL_SESSION_NOT_CAPTURED",
                evidence_sha256=evidence_sha256,
                evidence_path=evidence_path,
                missing_symbols=missing_symbols,
            )
        if (
            not complete
            or refreshed is None
            or eligible_inventory is None
            or not eligible_inventory.fixtures
        ):
            raise ResearchInputsUnavailable(
                "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
                evidence_sha256=evidence_sha256,
                evidence_path=evidence_path,
                missing_symbols=missing_symbols,
            )
        return eligible_inventory, evidence_sha256, verification_cutoff

    def prepare(
        self,
        workflow: str,
        *,
        scheduled_for_utc: datetime,
    ) -> PreparedResearchWorkflow:
        scheduled = _require_utc(scheduled_for_utc, "scheduled research slot")
        if os.environ.get("RENDER", "").casefold() == "true" and workflow in {
            "nightly",
            "weekly",
        }:
            memory_limit_bytes = _render_memory_limit_bytes()
            minimum_memory_bytes = _render_research_minimum_bytes(workflow)
            if (
                memory_limit_bytes is None
                or memory_limit_bytes < minimum_memory_bytes
            ):
                reason_code = f"{workflow.upper()}_RENDER_RESOURCE_BUDGET_DEFERRED"
                execution_profile = (
                    "RENDER_MEMORY_LIMIT_UNVERIFIED_METADATA_ONLY"
                    if memory_limit_bytes is None
                    else f"RENDER_{memory_limit_bytes // MIB}_MIB_METADATA_ONLY"
                )
                evidence_sha256 = _content_sha256(
                    {
                        "schema_version": AUTOMATED_RESEARCH_SCHEMA,
                        "workflow": workflow,
                        "scheduled_for_utc": _utc_text(scheduled),
                        "reason_code": reason_code,
                        "execution_profile": execution_profile,
                        "memory_limit_bytes": memory_limit_bytes,
                        "minimum_memory_bytes": minimum_memory_bytes,
                        "model_or_policy_mutated": False,
                    }
                )
                if workflow == "nightly":
                    self._append_ladder_report_only(scheduled)
                raise ResearchInputsUnavailable(
                    reason_code,
                    evidence_sha256=evidence_sha256,
                )
        if workflow == "nightly":
            try:
                (
                    inventory,
                    capture_sha256,
                    evidence_cutoff,
                ) = self._acquire_latest_prior_session(
                    scheduled_for_utc=scheduled
                )
            except ResearchInputsUnavailable:
                self._append_ladder_report_only(scheduled)
                raise
            if not inventory.fixtures:
                raise ResearchInputsUnavailable("NIGHTLY_VERIFIED_FIXTURES_MISSING")
            dataset_id = _dataset_id(inventory, evidence_cutoff)
            arguments: list[str] = ["--as-of", evidence_cutoff.isoformat()]
            suffix = ("--dataset-id", dataset_id)
            arguments.extend(
                _fixture_transport_arguments(
                    inventory.fixture_paths,
                    state_root=self.state_root,
                    reserved_arguments=(*arguments, *suffix),
                )
            )
            arguments.extend(suffix)
            material = {
                "schema_version": AUTOMATED_RESEARCH_SCHEMA,
                "workflow": workflow,
                "scheduled_for_utc": _utc_text(scheduled),
                "evidence_cutoff_utc": _utc_text(evidence_cutoff),
                "inventory_sha256": inventory.inventory_sha256,
                "dataset_id": dataset_id,
                "capture_evidence_sha256": capture_sha256,
            }
            return PreparedResearchWorkflow(
                workflow=workflow,
                arguments=_bounded_arguments(arguments),
                input_sha256=_content_sha256(material),
                fixture_paths=inventory.fixture_paths,
                fixture_sha256s=inventory.fixture_sha256s,
                dataset_id=dataset_id,
                capture_evidence_sha256=capture_sha256,
                scheduled_for_utc=scheduled,
                evidence_cutoff_utc=evidence_cutoff,
            )
        if workflow != "weekly":
            raise AutomatedResearchError(
                "automated research workflow is not allowlisted"
            )
        discovered = discover_completed_iex_fixtures(
            self.fixture_root, as_of_utc=scheduled
        )
        weekly_cutoff = min(
            scheduled.astimezone(NEW_YORK).date(),
            self._now_utc().astimezone(NEW_YORK).date(),
        ) - timedelta(days=1)
        inventory = complete_session_fixture_inventory(
            discovered,
            through_session_date=weekly_cutoff,
        )
        if not inventory.fixtures:
            raise ResearchInputsUnavailable("WEEKLY_VERIFIED_FIXTURES_MISSING")
        dataset = _load_exact_dataset(
            state_root=self.state_root,
            inventory=inventory,
            scheduled_for_utc=scheduled,
        )
        cycle_material = {
            "schema_version": AUTOMATED_RESEARCH_SCHEMA,
            "workflow": workflow,
            "scheduled_for_utc": _utc_text(scheduled),
            "inventory_sha256": inventory.inventory_sha256,
            "dataset_sha256": dataset.dataset_sha256,
            "dataset_as_of_utc": _utc_text(dataset.as_of_utc),
        }
        cycle_id = _stable_id("cycle", cycle_material)
        trial_id = _stable_id(
            "trial",
            {**cycle_material, "cycle_id": cycle_id, "trial": "fixed_scenarios_v1"},
        )
        meta_cycle_id = _stable_id(
            "meta",
            {**cycle_material, "cycle_id": cycle_id, "trial": "bounded_meta_v1"},
        )
        test_start = min(item.first_available_at_utc for item in inventory.fixtures)
        test_end = max(
            item.last_available_at_utc for item in inventory.fixtures
        ) + timedelta(seconds=1)
        arguments = ["--as-of", scheduled.isoformat()]
        suffix = [
            "--cycle-id",
            cycle_id,
            "--trial-id",
            trial_id,
            "--test-start",
            test_start.isoformat(),
            "--test-end",
            test_end.isoformat(),
            "--seed",
            str(CAPTURE_SEED),
            "--observations",
            str(dataset.path),
            "--meta-cycle-id",
            meta_cycle_id,
        ]
        for feature in dataset.feature_schema:
            suffix.extend(("--feature", feature))
        arguments.extend(
            _fixture_transport_arguments(
                inventory.fixture_paths,
                state_root=self.state_root,
                reserved_arguments=(*arguments, *suffix),
            )
        )
        arguments.extend(suffix)
        return PreparedResearchWorkflow(
            workflow=workflow,
            arguments=_bounded_arguments(arguments),
            input_sha256=_content_sha256(cycle_material),
            fixture_paths=inventory.fixture_paths,
            fixture_sha256s=inventory.fixture_sha256s,
            dataset_id=dataset.dataset_id,
            dataset_sha256=dataset.dataset_sha256,
            cycle_id=cycle_id,
            trial_id=trial_id,
            scheduled_for_utc=scheduled,
            evidence_cutoff_utc=scheduled,
        )

    def verify_outcome(
        self,
        plan: PreparedResearchWorkflow,
        *,
        return_code: int,
        payload: Mapping[str, object],
        scheduled_for_utc: datetime,
    ) -> ResearchWorkflowOutcome:
        scheduled = _require_utc(scheduled_for_utc, "research schedule")
        if plan.scheduled_for_utc is not None and (
            _require_utc(plan.scheduled_for_utc, "planned research schedule")
            != scheduled
        ):
            raise AutomatedResearchError("research schedule differs from its plan")
        evidence_cutoff = (
            scheduled
            if plan.evidence_cutoff_utc is None
            else _require_utc(plan.evidence_cutoff_utc, "research evidence cutoff")
        )
        if evidence_cutoff < scheduled:
            raise AutomatedResearchError(
                "research evidence cutoff precedes its schedule"
            )
        if return_code != 0:
            raise AutomatedResearchError(f"{plan.workflow} CLI workflow failed")
        if (
            payload.get("model_or_policy_mutated") is not False
            or payload.get("active_model_or_policy_mutated") is not False
        ):
            raise AutomatedResearchError("research workflow mutated active authority")
        result = _mapping(payload.get("result"), "research workflow result")
        worker_claimed = any(
            name in payload
            for name in (
                "worker_authority",
                "provider_calls",
                "provider_writes",
                "broker_clients_created",
                "orders_submitted",
            )
        )
        if worker_claimed and (
            payload.get("worker_authority")
            != AUTONOMY_RESEARCH_WORKER_AUTHORITY
            or payload.get("provider_calls") != 0
            or payload.get("provider_writes") != 0
            or payload.get("broker_clients_created") != 0
            or payload.get("orders_submitted") != 0
        ):
            raise AutomatedResearchError(
                "autonomy research worker authority or zero-mutation proof is invalid"
            )
        if result.get("provider_calls") != 0 or result.get("promotion_decisions") != 0:
            raise AutomatedResearchError(
                "offline research acquired provider or promotion authority"
            )
        if plan.workflow == "nightly":
            labels = _integer(result.get("labels_finalized"), "labels finalized")
            no_candidates = _integer(
                result.get("no_candidate_session_count"), "no-candidate sessions"
            )
            rejected_count = _integer(
                result.get("rejected_fixture_count"), "rejected fixtures"
            )
            worker_fixture_count = _integer(
                result.get("fixture_count"), "worker fixture count"
            )
            worker_no_candidate_sha256s = _dataset_fixture_sha256s(
                result.get("no_candidate_fixture_sha256s"),
                "worker no-candidate fixture SHA-256s",
            )
            worker_fixture_sha256s = _dataset_fixture_sha256s(
                result.get("fixture_sha256s"), "worker fixture SHA-256s"
            )
            worker_labeled_sha256s = _dataset_fixture_sha256s(
                result.get("labeled_fixture_sha256s"),
                "worker labeled fixture SHA-256s",
            )
            worker_rejected_fixtures = _dataset_rejections(
                result.get("rejected_fixtures"), "worker rejected fixtures"
            )
            if (
                labels < 0
                or no_candidates < 0
                or rejected_count < 0
                or worker_fixture_count != plan.fixture_count
                or worker_fixture_sha256s != plan.fixture_sha256s
                or result.get("fixture_partition_complete") is not True
                or labels != len(worker_labeled_sha256s)
                or no_candidates != len(worker_no_candidate_sha256s)
                or rejected_count != len(worker_rejected_fixtures)
                or rejected_count > 0
                and labels == 0
                and not _all_rejections_are_safe_no_candidate(
                    worker_rejected_fixtures
                )
                or labels + no_candidates + rejected_count != plan.fixture_count
            ):
                raise ResearchInputsUnavailable("NIGHTLY_FIXTURE_ACCOUNTING_INCOMPLETE")
            _validate_dataset_fixture_partition(
                fixture_sha256s=plan.fixture_sha256s,
                labeled_fixture_sha256s=worker_labeled_sha256s,
                no_candidate_fixture_sha256s=worker_no_candidate_sha256s,
                rejected_fixtures=worker_rejected_fixtures,
                name="nightly worker result",
            )
            discovered = discover_completed_iex_fixtures(
                self.fixture_root,
                as_of_utc=evidence_cutoff,
            )
            discovered_by_hash = {
                item.fixture_sha256: item for item in discovered.fixtures
            }
            if any(
                fixture_sha256 not in discovered_by_hash
                for fixture_sha256 in plan.fixture_sha256s
            ):
                raise AutomatedResearchError(
                    "nightly input fixture disappeared during verification"
                )
            inventory = _fixture_inventory(
                tuple(
                    discovered_by_hash[fixture_sha256]
                    for fixture_sha256 in plan.fixture_sha256s
                )
            )
            if (
                inventory.fixture_paths != plan.fixture_paths
                or inventory.fixture_sha256s != plan.fixture_sha256s
            ):
                raise AutomatedResearchError(
                    "nightly verification fixture set differs from its plan"
                )
            dataset = _load_exact_dataset(
                state_root=self.state_root,
                inventory=inventory,
                scheduled_for_utc=evidence_cutoff,
                require_observations=False,
            )
            if dataset.dataset_id != plan.dataset_id:
                raise AutomatedResearchError("nightly finalized a different dataset")
            if (
                dataset.fixture_count != worker_fixture_count
                or dataset.observation_count != labels
                or dataset.labeled_fixture_sha256s != worker_labeled_sha256s
                or dataset.no_candidate_fixture_sha256s
                != worker_no_candidate_sha256s
                or dataset.rejected_fixtures != worker_rejected_fixtures
                or result.get("dataset_sha256") != dataset.dataset_sha256
            ):
                raise AutomatedResearchError(
                    "nightly worker and dataset fixture accounting differ"
                )
            self._append_ladder_report_only(
                scheduled
            )
            evidence = {
                "workflow_input_sha256": plan.input_sha256,
                "dataset_sha256": dataset.dataset_sha256,
                "fixture_count": dataset.fixture_count,
                "fixture_sha256s": plan.fixture_sha256s,
                "labeled_fixture_sha256s": dataset.labeled_fixture_sha256s,
                "no_candidate_fixture_sha256s": (
                    dataset.no_candidate_fixture_sha256s
                ),
                "rejected_fixtures": tuple(
                    {
                        "fixture_sha256": rejection.fixture_sha256,
                        "reason_codes": rejection.reason_codes,
                    }
                    for rejection in dataset.rejected_fixtures
                ),
                "strategy_edge": RUNTIME_EDGE_CLAIM,
                "automatic_promotion": False,
            }
            return ResearchWorkflowOutcome(
                did_work=True,
                reason_code=(
                    "NIGHTLY_VERIFIED_LABEL_EVIDENCE_COMPLETED"
                    if dataset.observation_count > 0
                    else "NIGHTLY_VERIFIED_NO_CANDIDATES_NO_MODEL_MUTATION"
                ),
                evidence_sha256=_content_sha256(evidence),
                dataset_sha256=dataset.dataset_sha256,
            )

        trials = _integer(result.get("trial_count"), "weekly trial count")
        if trials <= 0:
            raise ResearchInputsUnavailable("WEEKLY_TRIAL_LEDGER_EMPTY")
        if result.get("candidate_artifact_created") is not True:
            raise ResearchInputsUnavailable("WEEKLY_META_ARTIFACT_MISSING")
        if result.get("edge_claim") not in {
            "NO_EDGE_CLAIM",
            "OFFLINE_EDGE_CANDIDATE_REQUIRES_INDEPENDENT_REVIEW",
        }:
            raise AutomatedResearchError("weekly edge assessment is invalid")
        report_path = _absolute_without_links(Path(str(result.get("immutable_report"))))
        expected_report = (
            self.state_root / "research" / "reports" / f"{plan.trial_id}.json"
        )
        if report_path != expected_report or report_path.is_symlink():
            raise AutomatedResearchError("weekly report path is not content-derived")
        report = load_research_report(report_path)
        if (
            report.get("trial_id") != plan.trial_id
            or report.get("cycle_id") != plan.cycle_id
            or report.get("status") != "completed"
            or report.get("report_sha256") != result.get("report_sha256")
            or report.get("paper_fills_used_as_alpha_labels") is not False
        ):
            raise AutomatedResearchError("weekly report identity is invalid")
        report_fixtures = report.get("fixtures")
        if (
            not isinstance(report_fixtures, list)
            or tuple(
                item.get("fixture_sha256")
                for item in report_fixtures
                if isinstance(item, Mapping)
            )
            != plan.fixture_sha256s
        ):
            raise AutomatedResearchError("weekly report fixture lineage is incomplete")
        for name in ("meta_artifact_sha256", "meta_report_sha256"):
            value = result.get(name)
            if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
                raise AutomatedResearchError("weekly meta evidence hash is invalid")
        evaluation, evaluation_input_sha256 = _run_verified_weekly_evaluation(
            state_root=self.state_root,
            plan=plan,
        )
        evidence = {
            "workflow_input_sha256": plan.input_sha256,
            "report_sha256": result.get("report_sha256"),
            "meta_artifact_sha256": result.get("meta_artifact_sha256"),
            "meta_report_sha256": result.get("meta_report_sha256"),
            "dataset_sha256": plan.dataset_sha256,
            "fixture_sha256s": plan.fixture_sha256s,
            "evaluation_input_manifest_sha256": evaluation_input_sha256,
            "evaluator_implementation_sha256": (
                evaluation.evaluator_implementation_sha256
            ),
            "evaluation_artifact_sha256": evaluation.artifact_sha256,
            "evaluation_bundle_sha256": evaluation.bundle_sha256,
            "evaluation_gate_result": evaluation.gate_result,
            "strategy_edge": RUNTIME_EDGE_CLAIM,
            "automatic_promotion": False,
        }
        return ResearchWorkflowOutcome(
            did_work=True,
            reason_code="WEEKLY_VERIFIED_RESEARCH_EVIDENCE_COMPLETED",
            evidence_sha256=_content_sha256(evidence),
            dataset_sha256=plan.dataset_sha256,
            evaluation_artifact_sha256=evaluation.artifact_sha256,
            evaluation_bundle_sha256=evaluation.bundle_sha256,
            evaluation_gate_result=evaluation.gate_result,
        )

    def _append_ladder_report_only(self, evaluated_at_utc: datetime) -> None:
        """Best-effort reporting must never change a nightly verdict or reason."""

        try:
            report_only_nightly_hook(
                state_root=self.state_root,
                evaluated_at_utc=evaluated_at_utc,
            )
        except Exception:
            return


__all__ = [
    "AUTONOMY_RESEARCH_WORKER_AUTHORITY",
    "AutomatedResearchCoordinator",
    "AutomatedResearchError",
    "CAPTURE_DEADLINE_SECONDS",
    "CAPTURE_FEED",
    "CAPTURE_SCENARIO",
    "CAPTURE_SEED",
    "CATCHUP_BRAIN_RESERVE_SECONDS",
    "CATCHUP_CAPTURE_DEADLINE_SECONDS",
    "CATCHUP_LOOKBACK_CALENDAR_DAYS",
    "CATCHUP_PROCESS_TIMEOUT_GRACE_SECONDS",
    "FIXED_RESEARCH_UNIVERSE",
    "MINIMUM_RESEARCH_COHORT_SYMBOLS",
    "FixtureInventory",
    "MAX_ARGV_RESEARCH_FIXTURES",
    "MAX_CAPTURE_LOOKBACK_DAYS",
    "MAX_AUTOMATED_WORKFLOW_ARGUMENTS",
    "MAX_AUTOMATED_WORKFLOW_ARGUMENT_CHARS",
    "MAX_RESEARCH_FIXTURES",
    "PreparedResearchWorkflow",
    "ResearchInputsUnavailable",
    "ResearchWorkflowOutcome",
    "VerifiedFixture",
    "complete_session_fixture_inventory",
    "discover_completed_iex_fixtures",
    "fixture_inventory_from_verified",
]
