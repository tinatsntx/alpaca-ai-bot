"""Fail-closed command-line composition root for Alpaca Adaptive V4.

Offline commands are deterministic and network-free. Credentialed commands
must pass the fixed local rotation acknowledgement before a broker or market
data client is even imported. The scheduled autonomous paper path remains
disabled until its one-time bootstrap and trusted machine gates pass; the
separate signed validation command can exercise broker plumbing only after a
fresh machine-readable preflight proves every integration gate.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import stat
import subprocess
import tempfile
import threading
import time
from typing import Mapping, Sequence

from .brain_operator import BrainOperatorSync
from .dashboard import DashboardState, build_server
from .fixture_io import load_replay_fixture
from .fixture_manifest import load_fixture_manifest
from .ladder_evidence import evaluate_and_record
from .learning import AppendOnlyTrialRegistry, ResearchPlan, TrialSpec
from .meta_dataset import FEATURE_SCHEMA as META_FEATURE_SCHEMA
from .meta_dataset import MetaDatasetResult, build_meta_dataset
from .meta_trainer import (
    MetaTrainerConfig,
    load_observations_jsonl,
    train_meta_labeler,
)
from .model_registry import ImmutableModelRegistry
from .replay import SCENARIOS
from .research import (
    OfflineResearchEngine,
    ResearchSentimentDecision,
)
from .scheduler import LocalScheduler
from .static_guard import scan_tree


UTC = timezone.utc
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STATE_ROOT = REPOSITORY_ROOT / "runtime"
EXIT_BLOCKED = 3
MAX_ENV_BYTES = 64 * 1024
_ENV_KEY = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_META_REJECTION_REASON_CODE_ORDER = (
    "IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",
    "IMPUTED_ENTRY_MARK_FORBIDDEN",
    "IMPUTED_OUTCOME_MARK_FORBIDDEN",
    "NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING",
    "NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING",
    "RESOURCE_BOUNDED_FIXTURE_DEFERRED",
)
_SCHEDULER_SNAPSHOT_DATABASE_MAX_BYTES = 64 * 1024 * 1024
_SCHEDULER_SNAPSHOT_WAL_MAX_BYTES = 64 * 1024 * 1024
_SCHEDULER_SNAPSHOT_TOTAL_MAX_BYTES = 128 * 1024 * 1024
_SCHEDULER_SNAPSHOT_MAX_ATTEMPTS = 3
_SCHEDULER_SNAPSHOT_COPY_CHUNK_BYTES = 1024 * 1024
OWNER_RECOVERY_CONFIRMATION = "PAPER_EXECUTION_OWNER_RECOVERY_ONLY"
PRESERVED_PAPER_VALIDATION_RUN_ID = "pval_20260723T142728Z_60efb81ca65e"
PRESERVED_PAPER_VALIDATION_BASELINE_ID = (
    "paper_execution_validated_20260723_pval_60efb81ca65e"
)
PRESERVED_PAPER_VALIDATED_PATH = (
    "artifacts/paper-runs/validated_20260723_pval_60efb81ca65e.json"
)
PRESERVED_PAPER_RECONCILIATION_PATH = (
    "artifacts/reconciliation/offline_status_20260723_pval_60efb81ca65e.json"
)
PRESERVED_PAPER_LIFECYCLE_PATH = (
    "artifacts/audits/paper-lifecycles/"
    "pval_20260723T142728Z_60efb81ca65e.json"
)
PRESERVED_PAPER_BASELINE_PATH = (
    "artifacts/baselines/paper_execution_validated_20260723.json"
)
_PRESERVED_PAPER_VALIDATION_ARTIFACTS: Mapping[str, str] = {
    PRESERVED_PAPER_VALIDATED_PATH: (
        "e448b05962f26f1d34ffca7b4f5f2d7bacb32483f69d5a63af86141ac2f36c27"
    ),
    PRESERVED_PAPER_RECONCILIATION_PATH: (
        "cbc459b69ca0801f1d27353b24edea811ff93e13070f5b89956a3dce879b164d"
    ),
    PRESERVED_PAPER_LIFECYCLE_PATH: (
        "1793c856a8a0d6608a7b70b1c2239f9f01d3607812a74ae64f5432895880c1c3"
    ),
    PRESERVED_PAPER_BASELINE_PATH: (
        "9d0b4b691ead1d8acb9bf990c506d0fb50238c25e3c6c32e7b3170d6ae448fce"
    ),
}


class CliBlocked(RuntimeError):
    """A safe terminal outcome caused by an unmet authority gate."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code


class _RenderTerminationRequested(RuntimeError):
    """A Render SIGTERM requested durable fail-closed command cleanup."""


def _jsonable(value: object) -> object:
    if is_dataclass(value):
        return _jsonable(asdict(value))
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_jsonable(item) for item in value]
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, Path):
        return str(value)
    if hasattr(value, "value") and isinstance(getattr(value, "value"), str):
        return getattr(value, "value")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return f"<{type(value).__name__}>"


def _emit(payload: Mapping[str, object]) -> None:
    print(
        json.dumps(
            _jsonable(payload),
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
    )


def _write_runtime_json(state_root: Path, relative_path: Path, payload: Mapping[str, object]) -> Path:
    root = state_root.resolve()
    destination = (root / relative_path).resolve()
    try:
        destination.relative_to(root)
    except ValueError as exc:
        raise ValueError("runtime report path escapes the state root") from exc
    destination.parent.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(
            _jsonable(payload),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    )
    descriptor, temporary_name = tempfile.mkstemp(
        dir=destination.parent,
        prefix=f".{destination.name}.",
        suffix=".tmp",
        text=True,
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, destination)
    finally:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)
    return destination


def _write_relative_text(root: Path, relative_path: Path, text: str) -> Path:
    resolved_root = root.resolve()
    destination = (resolved_root / relative_path).resolve()
    try:
        destination.relative_to(resolved_root)
    except ValueError as exc:
        raise ValueError("report path escapes its fixed root") from exc
    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=destination.parent,
        prefix=f".{destination.name}.",
        suffix=".tmp",
        text=True,
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            if not text.endswith("\n"):
                handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, destination)
    finally:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)
    return destination


def _write_content_addressed_json(
    root: Path,
    relative_path: Path,
    payload: Mapping[str, object],
) -> Path:
    destination = root.resolve() / relative_path
    expected = (
        json.dumps(
            _jsonable(payload),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    if destination.exists():
        if (
            destination.is_symlink()
            or not destination.is_file()
            or destination.read_bytes() != expected
        ):
            raise ValueError("content-addressed JSON destination conflicts")
        return destination
    return _write_runtime_json(root, relative_path, payload)


def _write_content_addressed_text(
    root: Path,
    relative_path: Path,
    text: str,
) -> Path:
    destination = root.resolve() / relative_path
    expected = (text if text.endswith("\n") else text + "\n").encode("utf-8")
    if destination.exists():
        if (
            destination.is_symlink()
            or not destination.is_file()
            or destination.read_bytes() != expected
        ):
            raise ValueError("content-addressed text destination conflicts")
        return destination
    return _write_relative_text(root, relative_path, text)


def _write_validated_paper_audit(payload: Mapping[str, object]) -> tuple[Path, Path]:
    run_id = payload.get("run_id")
    if not isinstance(run_id, str) or _IDENTIFIER.fullmatch(run_id) is None:
        raise ValueError("validated paper audit requires a safe run_id")
    evidence_sha256 = _canonical_sha256(payload)
    audit_root = Path("artifacts/audits/paper-lifecycles")
    audit_stem = f"{run_id}-{evidence_sha256}"
    json_path = _write_content_addressed_json(
        REPOSITORY_ROOT,
        audit_root / f"{audit_stem}.json",
        payload,
    )
    roles = payload.get("intent_states", {})
    role_lines = "\n".join(
        f"- `{name}`: `{state}`"
        for name, state in sorted(roles.items())  # type: ignore[union-attr]
    )
    markdown = f"""# Post-rebuild Alpaca paper lifecycle

## Final evidence labels

- **HISTORICAL PAPER EXECUTION: USER_CONFIRMED**
- **POST_REBUILD PAPER EXECUTION: VALIDATED**
- **PAPER EXECUTION INFRASTRUCTURE: OPERATIONAL**
- **ADAPTIVE CHAMPION: NO_TRADE**
- **STRATEGY EDGE: NO_EDGE_CLAIM**
- **LIVE-MONEY EXECUTION: FORBIDDEN**

The signed, owner-scoped paper lifecycle completed on the exact paper host and a new application process then reconciled the durable ledger against broker REST truth. The account was flat with no open orders, no unresolved intent, and no unowned modification.

## Sanitized identity

- Run: `{payload.get('run_id')}`
- Paper host: `{payload.get('paper_host')}`
- Account suffix: `{payload.get('account_suffix')}`
- Account hash: `{payload.get('account_hash')}`
- Symbol: `{payload.get('symbol')}`
- Maximum notional: `${payload.get('maximum_notional')}`
- Completed UTC: `{_jsonable(payload.get('completed_at_utc'))}`

## Sanitized commands

```text
{chr(10).join(str(item) for item in payload.get('sanitized_commands', []))}
```

## Terminal intent states

{role_lines}

The machine-readable report contains the sanitized stream event identities, local transition timeline, broker-identity hashes, REST reconciliation result, and restart process evidence. This validates broker plumbing only; it does not promote the adaptive champion or establish strategy edge.
"""
    markdown_path = _write_content_addressed_text(
        REPOSITORY_ROOT,
        audit_root / f"{audit_stem}.md",
        markdown,
    )
    return markdown_path, json_path


def _strict_json(path: Path) -> Mapping[str, object]:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"required artifact is unavailable: {path.name}")
    if not 1 <= path.stat().st_size <= 5 * 1024 * 1024:
        raise ValueError(f"artifact size is invalid: {path.name}")

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, item in pairs:
            if key in result:
                raise ValueError(f"artifact contains a duplicate JSON key: {path.name}")
            result[key] = item
        return result

    value = json.loads(
        path.read_text(encoding="utf-8"),
        object_pairs_hook=unique_object,
        parse_constant=lambda value: (_ for _ in ()).throw(
            ValueError(f"artifact contains a non-finite constant: {value}")
        ),
    )
    if not isinstance(value, dict):
        raise ValueError(f"artifact is not a JSON object: {path.name}")
    return value


def _optional_strict_json(path: Path) -> Mapping[str, object] | None:
    if not path.exists():
        return None
    return _strict_json(path)


def _static_no_trade_champion(path: Path) -> Mapping[str, object]:
    """Load optional local model evidence or return the safe repository default.

    ``artifacts/models`` is deliberately excluded from source control because
    runtime model artifacts belong to private local state.  A clean checkout
    therefore has no champion pointer.  Absence means NO_TRADE; a present but
    malformed, non-regular, or linked artifact still fails closed through the
    strict loader.
    """

    try:
        path.lstat()
    except FileNotFoundError:
        return {
            "artifact_id": "NO_TRADE",
            "artifact_sha256": None,
            "lifecycle_state": "NO_TRADE",
            "updated_at_utc": None,
            "reason_code": "NO_VALIDATED_CHALLENGER",
        }
    return _strict_json(path)


def _autonomy_status_snapshot(state_root: Path) -> Mapping[str, object]:
    """Read the service-produced status without creating runtime state.

    ``AutonomyService.status`` is intentionally stateful: it verifies its
    databases and publishes this content-addressed snapshot.  The ordinary
    dashboard must stay read-only, so it consumes only that already-published
    artifact and fails closed when the artifact is malformed or altered.
    """

    path = state_root / "autonomy" / "latest_status.json"
    if not path.exists():
        return {
            "status": "NOT_INITIALIZED",
            "state": "BOOTSTRAP_REQUIRED",
            "strategy_specification": "FROZEN_V1",
            "paper_execution_path": "VALIDATED_BASELINE_PRESERVED",
            "deterministic_canary": "BOOTSTRAP_REQUIRED",
            "adaptive_shadow": "NOT_ACTIVE",
            "adaptive_champion": "SHADOW_ONLY",
            "autonomous_scheduler": "NOT_INSTALLED",
            "paper_order_authority": "DISABLED",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "edge_claim": "NO_EDGE_CLAIM",
            "control_plane": {"status": "NOT_ACTIVE"},
            "full_autonomy": {
                "status": "NOT_PROVEN",
                "proven": False,
                "reason_code": "BOOTSTRAP_AND_RUNTIME_EVIDENCE_ABSENT",
            },
            "phase_work": {"due_job_count": 0, "latest_receipt": None},
            "sanitized": True,
        }
    try:
        document = dict(_strict_json(path))
        claimed = document.pop("status_sha256", None)
        encoded = json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
        actual = hashlib.sha256(encoded).hexdigest()
        if not isinstance(claimed, str) or not secrets.compare_digest(claimed, actual):
            raise ValueError("autonomy status content hash differs")
        if document.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN":
            raise ValueError("autonomy status lost the live-money prohibition")
        if document.get("sanitized") is not True:
            raise ValueError("autonomy status is not marked sanitized")
        return {**document, "status_sha256": claimed}
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
        return {
            "status": "TAMPERED_FAIL_CLOSED",
            "state": "SAFE_DISABLED_STATE",
            "strategy_specification": "FROZEN_V1",
            "paper_execution_path": "UNKNOWN_FAIL_CLOSED",
            "deterministic_canary": "NOT_ACTIVE",
            "adaptive_shadow": "NOT_ACTIVE",
            "adaptive_champion": "SHADOW_ONLY",
            "autonomous_scheduler": "TAMPERED_FAIL_CLOSED",
            "paper_order_authority": "DISABLED",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "edge_claim": "NO_EDGE_CLAIM",
            "control_plane": {"status": "NOT_ACTIVE"},
            "full_autonomy": {
                "status": "NOT_PROVEN",
                "proven": False,
                "reason_code": "AUTONOMY_STATUS_INTEGRITY_FAILED",
            },
            "phase_work": {"due_job_count": None, "latest_receipt": None},
            "sanitized": True,
        }


def _parse_utc(value: str | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        raise ValueError("--as-of must include a timezone offset")
    return parsed.astimezone(UTC)


def _ttl_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("TTL must be an integer") from exc
    if not 1 <= parsed <= 1800:
        raise argparse.ArgumentTypeError("TTL must be between 1 and 1800 seconds")
    return parsed


def _shadow_duration_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("duration must be an integer") from exc
    if not 1 <= parsed <= 1800:
        raise argparse.ArgumentTypeError("duration must be between 1 and 1800 seconds")
    return parsed


def _shadow_max_polls(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("max polls must be an integer") from exc
    if not 1 <= parsed <= 10_000:
        raise argparse.ArgumentTypeError("max polls must be between 1 and 10000")
    return parsed


def _shadow_max_events(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("max events must be an integer") from exc
    if not 1 <= parsed <= 1_000_000:
        raise argparse.ArgumentTypeError("max events must be between 1 and 1000000")
    return parsed


def _shadow_poll_seconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("poll seconds must be numeric") from exc
    if not 0.25 <= parsed <= 60:
        raise argparse.ArgumentTypeError("poll seconds must be between 0.25 and 60")
    return parsed


def _capture_deadline_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("deadline must be an integer") from exc
    if not 30 <= parsed <= 1800:
        raise argparse.ArgumentTypeError(
            "deadline must be between 30 and 1800 seconds"
        )
    return parsed


def _stream_ttl_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("stream TTL must be an integer") from exc
    if not 1 <= parsed <= 15:
        raise argparse.ArgumentTypeError("stream TTL must be between 1 and 15 seconds")
    return parsed


def _validation_notional(value: str) -> Decimal:
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("validation notional must be numeric") from exc
    if not parsed.is_finite() or not Decimal("1") <= parsed <= Decimal("25"):
        raise argparse.ArgumentTypeError(
            "validation notional must be between 1 and 25 dollars"
        )
    return parsed.quantize(Decimal("0.01"))


def _validation_state_timeout(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("state timeout must be an integer") from exc
    if not 5 <= parsed <= 10:
        raise argparse.ArgumentTypeError("state timeout must be between 5 and 10 seconds")
    return parsed


def _validation_ttl_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("validation TTL must be an integer") from exc
    if not 120 <= parsed <= 900:
        raise argparse.ArgumentTypeError("validation TTL must be between 120 and 900 seconds")
    return parsed


def _iso_session_date(value: str) -> date:
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD") from exc
    if parsed.isoformat() != value:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD")
    return parsed


def _read_fixed_env(path: Path) -> dict[str, str]:
    """Parse only the repository-local file; never merge ambient variables."""

    path = path.resolve()
    if path.is_symlink() or not path.is_file():
        raise CliBlocked("LOCAL_SECRET_FILE_MISSING", "the fixed local .env file is missing")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_ENV_BYTES:
        raise CliBlocked("LOCAL_SECRET_FILE_INVALID", "the fixed local .env file is invalid")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CliBlocked("LOCAL_SECRET_FILE_INVALID", "the fixed local .env is not UTF-8") from exc
    values: dict[str, str] = {}
    for line_number, raw_line in enumerate(text.splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith("export ") or "=" not in line:
            raise CliBlocked(
                "LOCAL_SECRET_FILE_INVALID",
                f"the fixed local .env has invalid syntax at line {line_number}",
            )
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not _ENV_KEY.fullmatch(key) or key in values:
            raise CliBlocked(
                "LOCAL_SECRET_FILE_INVALID",
                f"the fixed local .env has an invalid or duplicate key at line {line_number}",
            )
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def _require_rotated_credentials_and_risk_ceiling(
    env_path: Path,
) -> tuple[str, str, Decimal | None]:
    values = _read_fixed_env(env_path)
    if values.get("AAB4_CREDENTIALS_ROTATED") != "true":
        raise CliBlocked(
            "CREDENTIAL_ROTATION_REQUIRED",
            "revoke and replace the audited Alpaca, OpenAI, and X credentials first",
        )
    api_key = values.get("ALPACA_API_KEY", "")
    secret_key = values.get("ALPACA_SECRET_KEY", "")
    if (
        not api_key
        or not secret_key
        or api_key.startswith("<")
        or secret_key.startswith("<")
    ):
        raise CliBlocked(
            "ROTATED_ALPACA_CREDENTIALS_MISSING",
            "the fixed local .env does not contain rotated Alpaca paper credentials",
        )
    ceiling_raw = values.get("AAB4_PAPER_RISK_CAPITAL_CEILING", "")
    if not ceiling_raw:
        ceiling = None
    else:
        try:
            ceiling = Decimal(ceiling_raw)
        except InvalidOperation as exc:
            raise CliBlocked(
                "PAPER_RISK_CAPITAL_CEILING_INVALID",
                "the optional paper risk capital ceiling is invalid",
            ) from exc
        if not ceiling.is_finite() or ceiling <= 0:
            raise CliBlocked(
                "PAPER_RISK_CAPITAL_CEILING_INVALID",
                "the optional paper risk capital ceiling is invalid",
            )
    return api_key, secret_key, ceiling


def _require_rotated_credentials(env_path: Path) -> tuple[str, str]:
    api_key, secret_key, _ = _require_rotated_credentials_and_risk_ceiling(env_path)
    return api_key, secret_key


def _scheduler_source_is_regular(path: Path, metadata: os.stat_result) -> bool:
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    return bool(
        stat.S_ISREG(metadata.st_mode)
        and not path.is_symlink()
        and not attributes & reparse_flag
    )


def _bounded_scheduler_fingerprint(
    path: Path, *, maximum_bytes: int
) -> tuple[int, int, int, int, str]:
    metadata = path.lstat()
    if (
        not _scheduler_source_is_regular(path, metadata)
        or metadata.st_size < 0
        or metadata.st_size > maximum_bytes
    ):
        raise OSError("scheduler snapshot source is invalid or exceeds its bound")
    digest = hashlib.sha256()
    observed = 0
    with path.open("rb") as source:
        opened = os.fstat(source.fileno())
        if (
            opened.st_dev != metadata.st_dev
            or opened.st_ino != metadata.st_ino
            or opened.st_size != metadata.st_size
        ):
            raise OSError("scheduler snapshot source identity changed")
        while True:
            chunk = source.read(_SCHEDULER_SNAPSHOT_COPY_CHUNK_BYTES)
            if not chunk:
                break
            observed += len(chunk)
            if observed > maximum_bytes:
                raise OSError("scheduler snapshot source exceeded its bound")
            digest.update(chunk)
    after = path.lstat()
    identity = (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
    )
    if (
        observed != metadata.st_size
        or not _scheduler_source_is_regular(path, after)
        or identity
        != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
    ):
        raise OSError("scheduler snapshot source changed while hashing")
    return (*identity, digest.hexdigest())


def _copy_bounded_scheduler_source(
    source_path: Path,
    target_path: Path,
    *,
    maximum_bytes: int,
) -> str:
    metadata = source_path.lstat()
    if (
        not _scheduler_source_is_regular(source_path, metadata)
        or metadata.st_size < 0
        or metadata.st_size > maximum_bytes
    ):
        raise OSError("scheduler snapshot source is invalid or exceeds its bound")
    digest = hashlib.sha256()
    observed = 0
    with source_path.open("rb") as source, target_path.open("xb") as target:
        opened = os.fstat(source.fileno())
        if (
            opened.st_dev != metadata.st_dev
            or opened.st_ino != metadata.st_ino
            or opened.st_size != metadata.st_size
        ):
            raise OSError("scheduler snapshot source identity changed")
        while True:
            chunk = source.read(_SCHEDULER_SNAPSHOT_COPY_CHUNK_BYTES)
            if not chunk:
                break
            observed += len(chunk)
            if observed > maximum_bytes:
                raise OSError("scheduler snapshot source exceeded its bound")
            target.write(chunk)
            digest.update(chunk)
    if observed != metadata.st_size:
        raise OSError("scheduler snapshot copy is incomplete")
    return digest.hexdigest()


def _scheduler_source_set(
    database: Path,
) -> tuple[tuple[Path, int], ...]:
    sources: list[tuple[Path, int]] = [
        (database, _SCHEDULER_SNAPSHOT_DATABASE_MAX_BYTES)
    ]
    wal = Path(f"{database}-wal")
    try:
        wal.lstat()
    except FileNotFoundError:
        pass
    else:
        sources.append((wal, _SCHEDULER_SNAPSHOT_WAL_MAX_BYTES))
    return tuple(sources)


def _query_scheduler_snapshot(database: Path) -> Mapping[str, object]:
    connection = sqlite3.connect(
        f"{database.as_uri()}?mode=ro",
        uri=True,
        timeout=1.0,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        journal_mode = connection.execute("PRAGMA journal_mode").fetchone()
        if journal_mode is None or str(journal_mode[0]).lower() != "wal":
            raise sqlite3.DatabaseError("scheduler snapshot is not WAL-backed")
        integrity = connection.execute("PRAGMA quick_check").fetchone()
        if integrity is None or str(integrity[0]).lower() != "ok":
            raise sqlite3.DatabaseError("scheduler integrity check failed")
        rows = connection.execute(
            "SELECT job_id, job_name, lane, scheduled_for_utc, status, "
            "started_at_utc, finished_at_utc, result_json "
            "FROM scheduler_jobs ORDER BY scheduled_for_utc, job_id"
        ).fetchall()
        lease = connection.execute(
            "SELECT expires_at_utc,heartbeat_at_utc "
            "FROM scheduler_leases WHERE lane='research'"
        ).fetchone()
        research_job = connection.execute(
            "SELECT job_id,job_name,started_at_utc FROM scheduler_jobs "
            "WHERE lane='research' AND status='running' "
            "ORDER BY started_at_utc DESC,job_id DESC LIMIT 1"
        ).fetchone()
    finally:
        connection.close()
    jobs: list[Mapping[str, object]] = []
    for row in rows:
        result = json.loads(str(row["result_json"]))
        if not isinstance(result, dict):
            raise ValueError("scheduler result is not an object")
        jobs.append({**dict(row), "result": result})
    return {
        "status": "AVAILABLE",
        "jobs": tuple(jobs),
        "research_lease": None if lease is None else dict(lease),
        "research_running_job": (
            None if research_job is None else dict(research_job)
        ),
    }


def _read_only_scheduler_projection(database: Path) -> Mapping[str, object]:
    """Read a bounded, stable scheduler snapshot without touching live SQLite.

    SQLite read-only connections can still modify WAL shared-memory lock/index
    bytes.  Copying a stable DB+WAL pair to a bounded temporary directory lets
    SQLite rebuild any required ``-shm`` state outside the runtime tree.  The
    volatile source ``-shm`` file is deliberately neither opened nor copied.
    """

    selected = Path(database)
    try:
        metadata = selected.lstat()
        if not _scheduler_source_is_regular(selected, metadata):
            raise OSError("scheduler database is not a regular file")
        path = selected.resolve(strict=True)
        source_parent = path.parent.resolve(strict=True)
        try:
            Path(f"{path}-journal").lstat()
        except FileNotFoundError:
            pass
        else:
            raise OSError("scheduler rollback journal is not snapshot-safe")
    except OSError:
        return {
            "status": "INVALID",
            "jobs": (),
            "reason_code": "SCHEDULER_READ_ONLY_EVIDENCE_INVALID",
        }
    for _ in range(_SCHEDULER_SNAPSHOT_MAX_ATTEMPTS):
        try:
            sources = _scheduler_source_set(path)
            before = {
                source.name: _bounded_scheduler_fingerprint(
                    source, maximum_bytes=maximum
                )
                for source, maximum in sources
            }
            if (
                sum(fingerprint[2] for fingerprint in before.values())
                > _SCHEDULER_SNAPSHOT_TOTAL_MAX_BYTES
            ):
                raise OSError("scheduler snapshot exceeds its total bound")
            with tempfile.TemporaryDirectory(
                prefix="aab4-status-scheduler-"
            ) as temporary:
                snapshot_root = Path(temporary).resolve(strict=True)
                if snapshot_root == source_parent or snapshot_root.is_relative_to(
                    source_parent
                ):
                    raise OSError("scheduler snapshot directory is inside runtime")
                copied = {
                    source.name: _copy_bounded_scheduler_source(
                        source,
                        snapshot_root / source.name,
                        maximum_bytes=maximum,
                    )
                    for source, maximum in sources
                }
                after_sources = _scheduler_source_set(path)
                if tuple(item[0].name for item in after_sources) != tuple(
                    item[0].name for item in sources
                ):
                    raise OSError("scheduler source set changed during snapshot")
                after = {
                    source.name: _bounded_scheduler_fingerprint(
                        source, maximum_bytes=maximum
                    )
                    for source, maximum in after_sources
                }
                if before != after or any(
                    copied[name] != fingerprint[4]
                    for name, fingerprint in before.items()
                ):
                    raise OSError("scheduler sources changed during snapshot")
                return _query_scheduler_snapshot(snapshot_root / path.name)
        except (OSError, ValueError, json.JSONDecodeError, sqlite3.Error):
            continue
    return {
        "status": "INVALID",
        "jobs": (),
        "reason_code": "SCHEDULER_READ_ONLY_EVIDENCE_INVALID",
    }


def _status_payload(state_root: Path = DEFAULT_STATE_ROOT) -> dict[str, object]:
    state_root = state_root.resolve()
    runtime_registry_root = state_root / "model-registry"
    runtime_pointer = runtime_registry_root / "active_model.json"
    if runtime_pointer.is_file() and not runtime_pointer.is_symlink():
        pointer = ImmutableModelRegistry(runtime_registry_root).active_pointer()
        champion: Mapping[str, object] = {
            "artifact_id": pointer.artifact_id,
            "artifact_sha256": pointer.artifact_sha256,
            "lifecycle_state": pointer.lifecycle_state,
            "updated_at_utc": pointer.updated_at_utc,
            "reason_code": pointer.reason_code,
        }
        champion_source = "runtime_registry"
    else:
        champion = _static_no_trade_champion(
            REPOSITORY_ROOT / "artifacts" / "models" / "champion.json"
        )
        champion_source = "static_no_trade_baseline"
    experiments = _strict_json(
        REPOSITORY_ROOT / "artifacts" / "experiments" / "initial_registry.json"
    )
    paper = _strict_json(
        REPOSITORY_ROOT / "artifacts" / "paper-runs" / "validated.json"
    )
    reconciliation = _strict_json(
        REPOSITORY_ROOT / "artifacts" / "reconciliation" / "offline_status.json"
    )
    price_vs_sentiment = _strict_json(
        REPOSITORY_ROOT / "artifacts" / "experiments" / "price_vs_sentiment.json"
    )
    research = _optional_strict_json(state_root / "research" / "latest_report.json")
    historical_capture = _optional_strict_json(
        state_root / "research" / "latest_capture.json"
    )
    meta_training = _optional_strict_json(
        state_root / "meta-training" / "latest_report.json"
    )
    meta_dataset = _optional_strict_json(
        state_root / "meta-training" / "latest_dataset.json"
    )
    replay = _optional_strict_json(state_root / "replay" / "latest.json")
    live_shadow = _optional_strict_json(state_root / "live-shadow" / "latest_status.json")
    autonomy = _autonomy_status_snapshot(state_root)
    scheduler_database = state_root / "scheduler.sqlite3"
    scheduler: Mapping[str, object]
    if scheduler_database.is_file() and not scheduler_database.is_symlink():
        scheduler = _read_only_scheduler_projection(scheduler_database)
    else:
        scheduler = {"status": "NOT_RUN", "jobs": ()}
    paper_completion_label = paper.get("completion_label")
    if not isinstance(paper_completion_label, str) or not paper_completion_label.strip():
        raise ValueError("current paper artifact has no completion label")
    payload: dict[str, object] = {
        "schema_version": 1,
        "completion_label": paper_completion_label,
        "paper_only": True,
        "live_order_routing": False,
        "champion": champion,
        "champion_source": champion_source,
        "experiments": experiments,
        "price_vs_sentiment": price_vs_sentiment,
        "research": research
        or {
            "status": "NOT_RUN",
            "session_count": 0,
            "report_sha256": None,
        },
        "historical_capture": historical_capture
        or {
            "status": "NOT_RUN",
            "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
        },
        "meta_training": meta_training
        or {
            "status": "NOT_RUN",
            "artifact_id": None,
            "evidence": {"eligible": False, "reason_codes": ["NOT_RUN"]},
        },
        "meta_dataset": meta_dataset
        or {
            "status": "NOT_RUN",
            "observation_count": 0,
            "dataset_sha256": None,
        },
        "replay": replay or {"status": "NOT_RUN"},
        "scheduler": scheduler,
        "autonomy": autonomy,
        "paper_validation": paper,
        "reconciliation": reconciliation,
    }
    if live_shadow is not None:
        payload["live_shadow"] = live_shadow
        for key in ("feed", "market_clock", "data_freshness"):
            if key in live_shadow:
                payload[key] = live_shadow[key]
        approved = live_shadow.get("approved_risk_count")
        rejected = live_shadow.get("rejected_risk_count")
        risk_count = (
            approved + rejected
            if isinstance(approved, int)
            and not isinstance(approved, bool)
            and isinstance(rejected, int)
            and not isinstance(rejected, bool)
            else None
        )
        payload["pipeline"] = {
            "status": live_shadow.get("status"),
            "scenario": "live_shadow_counterfactual",
            "candidate_count": live_shadow.get("candidate_count"),
            "risk_decision_count": risk_count,
            "intent_count": 0,
            "counterfactual_order_plan_count": live_shadow.get(
                "counterfactual_order_plans"
            ),
            "execution_count": 0,
            **_shadow_authority_status(),
        }
    return payload


def _run_replay(fixture: Path) -> tuple[object, object]:
    loaded = load_replay_fixture(fixture)
    result = loaded.engine.run(loaded.events, context=loaded.context, seed=loaded.seed)
    return loaded, result


def _fixture_input_paths(args: argparse.Namespace) -> tuple[Path, ...]:
    fixture_manifest = getattr(args, "fixture_manifest", None)
    fixture_values = getattr(args, "fixture", None)
    if fixture_manifest is not None:
        if fixture_values:
            raise ValueError("--fixture and --fixture-manifest are mutually exclusive")
        return load_fixture_manifest(Path(fixture_manifest)).fixture_paths
    return tuple(Path(path) for path in (fixture_values or ()))


def _research_sentiment_decisions(path: Path | None) -> tuple[ResearchSentimentDecision, ...] | None:
    if path is None:
        return None
    document = _strict_json(path)
    if set(document) != {"schema_version", "decisions"} or document["schema_version"] != 1:
        raise ValueError("sentiment overlay must use the strict research schema version 1")
    rows = document["decisions"]
    if not isinstance(rows, list):
        raise ValueError("sentiment overlay decisions must be an array")
    decisions: list[ResearchSentimentDecision] = []
    required = {
        "decision_id",
        "session_id",
        "symbol",
        "observed_at_utc",
        "available_at_utc",
        "action",
        "participation_factor",
        "source_record_sha256",
    }
    optional = {"candidate_id", "expires_at_utc"}
    for index, row in enumerate(rows):
        if not isinstance(row, dict) or not required.issubset(row) or set(row) - required - optional:
            raise ValueError(f"sentiment overlay decision {index} has an invalid schema")
        decisions.append(
            ResearchSentimentDecision(
                decision_id=str(row["decision_id"]),
                session_id=str(row["session_id"]),
                symbol=str(row["symbol"]),
                observed_at_utc=_parse_utc(str(row["observed_at_utc"])),
                available_at_utc=_parse_utc(str(row["available_at_utc"])),
                action=str(row["action"]),
                participation_factor=Decimal(str(row["participation_factor"])),
                source_record_sha256=str(row["source_record_sha256"]),
                candidate_id=(
                    None if row.get("candidate_id") is None else str(row["candidate_id"])
                ),
                expires_at_utc=(
                    None
                    if row.get("expires_at_utc") is None
                    else _parse_utc(str(row["expires_at_utc"]))
                ),
            )
        )
    return tuple(decisions)


def _offline_research_plan(
    *, cycle_id: str, test_start: datetime, test_end: datetime, seed: int
) -> ResearchPlan:
    return ResearchPlan(
        cycle_id=cycle_id,
        strategy_id="opening_range_momentum",
        research_question="Does the fixed price candidate retain utility after declared costs?",
        single_change="Evaluate the preregistered execution scenarios",
        changed_dimensions=("execution_scenarios",),
        training_window=(test_start - timedelta(days=365), test_start - timedelta(days=180)),
        validation_windows=(
            (test_start - timedelta(days=120), test_start - timedelta(days=30)),
        ),
        test_window=(test_start, test_end),
        purge=timedelta(days=1),
        embargo=timedelta(days=1),
        feature_schema=("closed_bar_opening_range",),
        allowed_model_families=("no_model",),
        search_space={"execution_scenarios": ("all_v1",)},
        max_trials=1,
        max_compute_minutes=5,
        max_provider_calls=0,
        max_budget_usd=Decimal("0"),
        primary_metric="net_pnl_proxy",
        blocking_metrics=("max_drawdown_pnl_proxy",),
        baselines=("price_only_opening_range",),
        acceptance_thresholds={"minimum_sessions": 60},
        random_seeds=(seed,),
        cost_scenarios=tuple(SCENARIOS),
    )


def _replay_payload(fixture: Path, *, verify_determinism: bool) -> dict[str, object]:
    loaded, result = _run_replay(fixture)
    deterministic = None
    if verify_determinism:
        second_loaded, second = _run_replay(fixture)
        deterministic = (
            result.result_hash == second.result_hash
            and result.order_sequence_hash == second.order_sequence_hash
            and loaded.fixture_sha256 == second_loaded.fixture_sha256
        )
        if not deterministic:
            raise RuntimeError("deterministic replay verification failed")
    risk_decisions = tuple(getattr(result, "risk_decisions", ()))
    return {
        "schema_version": 1,
        "status": "PASSED",
        "run_label": "historical_replay",
        "network_calls": 0,
        "fixture_sha256": loaded.fixture_sha256,
        "journal_sha256": result.journal_hash,
        "scenario": result.scenario,
        "seed": result.seed,
        "candidate_count": len(result.candidates),
        "risk_decision_count": len(risk_decisions),
        "intent_count": len(result.intents),
        "execution_count": len(result.executions),
        "order_sequence_sha256": result.order_sequence_hash,
        "result_sha256": result.result_hash,
        "invariant_checks": result.invariant_checks,
        "determinism_verified": deterministic,
    }


def _meta_dataset_partition(result: MetaDatasetResult) -> dict[str, object]:
    """Return the exact, fail-closed fixture partition bound by dataset evidence."""

    fixture_sha256s = tuple(result.fixture_sha256s)
    if (
        not fixture_sha256s
        or any(_SHA256.fullmatch(item) is None for item in fixture_sha256s)
        or len(set(fixture_sha256s)) != len(fixture_sha256s)
    ):
        raise RuntimeError("meta dataset fixture accounting is invalid")

    no_candidates = tuple(result.no_candidate_fixture_sha256s)
    if (
        len(set(no_candidates)) != len(no_candidates)
        or any(item not in fixture_sha256s for item in no_candidates)
    ):
        raise RuntimeError("meta dataset no-candidate accounting is invalid")

    rejected_hashes: list[str] = []
    rejected_records: list[dict[str, object]] = []
    for rejection in result.rejected_fixtures:
        fixture_sha256 = rejection.fixture_sha256
        reason_codes = tuple(rejection.reason_codes)
        canonical_reason_codes = tuple(
            reason_code
            for reason_code in _META_REJECTION_REASON_CODE_ORDER
            if reason_code in reason_codes
        )
        if (
            _SHA256.fullmatch(fixture_sha256) is None
            or fixture_sha256 not in fixture_sha256s
            or fixture_sha256 in rejected_hashes
            or not reason_codes
            or len(set(reason_codes)) != len(reason_codes)
            or reason_codes != canonical_reason_codes
        ):
            raise RuntimeError("meta dataset rejection accounting is invalid")
        rejected_hashes.append(fixture_sha256)
        rejected_records.append(
            {
                "fixture_sha256": fixture_sha256,
                "reason_codes": reason_codes,
            }
        )

    no_candidate_set = set(no_candidates)
    rejected_set = set(rejected_hashes)
    if no_candidate_set & rejected_set:
        raise RuntimeError("meta dataset fixture partitions overlap")
    labeled_fixture_sha256s = tuple(
        fixture_sha256
        for fixture_sha256 in fixture_sha256s
        if fixture_sha256 not in no_candidate_set
        and fixture_sha256 not in rejected_set
    )
    if len(labeled_fixture_sha256s) != len(result.observations):
        raise RuntimeError("meta dataset label accounting is incomplete")
    if no_candidates != tuple(
        item for item in fixture_sha256s if item in no_candidate_set
    ) or tuple(rejected_hashes) != tuple(
        item for item in fixture_sha256s if item in rejected_set
    ):
        raise RuntimeError("meta dataset fixture accounting order is unstable")
    if (
        len(labeled_fixture_sha256s)
        + len(no_candidates)
        + len(rejected_hashes)
        != len(fixture_sha256s)
    ):
        raise RuntimeError("meta dataset fixture accounting is incomplete")

    return {
        "fixture_count": len(fixture_sha256s),
        "fixture_sha256s": fixture_sha256s,
        "labeled_fixture_sha256s": labeled_fixture_sha256s,
        "no_candidate_session_count": len(no_candidates),
        "no_candidate_fixture_sha256s": no_candidates,
        "rejected_fixture_count": len(rejected_hashes),
        "rejected_fixtures": tuple(rejected_records),
        "fixture_partition_complete": True,
    }


def _execute_meta_dataset(
    *,
    state_root: Path,
    fixture_paths: Sequence[Path],
    dataset_id: str,
    as_of: datetime,
):
    selected_id = _validate_identifier(dataset_id, "dataset-id")
    dataset_path = (
        state_root / "meta-training" / "datasets" / f"{selected_id}.jsonl"
    )
    result = build_meta_dataset(
        fixture_paths,
        as_of_utc=as_of,
        output_path=dataset_path,
    )
    dataset_status = (
        "MATURE_MARKET_LABELS_FINALIZED"
        if result.observations
        else "DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES"
    )
    fixture_partition = _meta_dataset_partition(result)
    summary = {
        "schema_version": 2,
        "status": dataset_status,
        "dataset_id": selected_id,
        "dataset_sha256": result.dataset_sha256,
        "dataset_path": str(result.output_path),
        "observation_count": len(result.observations),
        "feature_schema": result.feature_schema,
        "as_of_utc": as_of,
        "label_source": "immutable_market_data_mature_outcome",
        "paper_fills_used_as_labels": False,
        "provider_calls": 0,
        "orders_submitted": 0,
        "fixture_count": fixture_partition["fixture_count"],
        "fixture_sha256s": fixture_partition["fixture_sha256s"],
        "labeled_fixture_sha256s": fixture_partition[
            "labeled_fixture_sha256s"
        ],
        "no_candidate_session_count": fixture_partition[
            "no_candidate_session_count"
        ],
        "no_candidate_fixture_sha256s": fixture_partition[
            "no_candidate_fixture_sha256s"
        ],
        "rejected_fixture_count": fixture_partition["rejected_fixture_count"],
        "rejected_fixtures": fixture_partition["rejected_fixtures"],
        "fixture_partition_complete": fixture_partition[
            "fixture_partition_complete"
        ],
    }
    latest = _write_runtime_json(
        state_root,
        Path("meta-training") / "latest_dataset.json",
        summary,
    )
    return result, latest


def _run_scheduler_job(
    command: str,
    *,
    scheduled_for: datetime,
    state_root: Path,
    research_request: Mapping[str, object] | None = None,
    label_request: Mapping[str, object] | None = None,
    meta_request: Mapping[str, object] | None = None,
) -> dict[str, object]:
    state_root.mkdir(parents=True, exist_ok=True)
    scheduler = LocalScheduler(state_root / "scheduler.sqlite3")

    def no_mutation_handler(job_id: str) -> Mapping[str, object]:
        if command == "nightly":
            if label_request is not None:
                result, latest = _execute_meta_dataset(
                    state_root=state_root,
                    fixture_paths=tuple(
                        Path(str(path)) for path in label_request["fixture_paths"]
                    ),
                    dataset_id=str(
                        label_request.get("dataset_id") or f"dataset_{job_id}"
                    ),
                    as_of=label_request["as_of"],
                )
                fixture_partition = _meta_dataset_partition(result)
                return {
                    "status": (
                        "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION"
                        if result.observations
                        else "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION"
                    ),
                    "labels_finalized": len(result.observations),
                    "dataset_sha256": result.dataset_sha256,
                    "dataset_path": str(result.output_path),
                    "latest_dataset": str(latest),
                    "feature_schema": result.feature_schema,
                    "paper_fills_used_as_labels": False,
                    "provider_calls": 0,
                    "promotion_decisions": 0,
                    **fixture_partition,
                }
            return {
                "status": "NO_MATURE_LABELS_NO_MUTATION",
                "labels_finalized": 0,
                "provider_calls": 0,
                "promotion_decisions": 0,
            }
        if research_request is not None:
            paths = tuple(Path(str(path)) for path in research_request["fixture_paths"])
            cycle_id = str(research_request.get("cycle_id") or f"cycle_{job_id}")
            trial_id = str(research_request.get("trial_id") or f"trial_{job_id}")
            report, report_path, latest = _execute_offline_research(
                state_root=state_root,
                fixture_paths=paths,
                cycle_id=cycle_id,
                trial_id=trial_id,
                test_start=research_request["test_start"],
                test_end=research_request["test_end"],
                seed=int(research_request["seed"]),
                sentiment_decisions_path=research_request.get("sentiment_decisions_path"),
            )
            research_result: dict[str, object] = {
                "status": (
                    "RESEARCH_COMPLETED_NO_AUTOMATIC_PROMOTION"
                    if report.status == "completed"
                    else "RESEARCH_FAILED_ACCOUNTED_NO_PROMOTION"
                ),
                "trial_count": 1,
                "failed_trial_count": 0 if report.status == "completed" else 1,
                "provider_calls": 0,
                "promotion_decisions": 0,
                "edge_claim": report.evidence.edge_claim,
                "report_sha256": report.report_sha256,
                "immutable_report": str(report_path),
                "latest_report": str(latest),
            }
            if meta_request is None:
                return research_result
            trained, meta_latest, _ = _execute_meta_training(
                state_root=state_root,
                observations_path=Path(str(meta_request["observations_path"])),
                cycle_id=str(
                    meta_request.get("cycle_id") or f"meta_{job_id}"
                ),
                feature_schema=tuple(meta_request["feature_schema"]),
                as_of=meta_request["as_of"],
            )
            failed_meta_trials = sum(
                item.get("status") == "failed"
                for item in trained.report["trials"]
            )
            return {
                **research_result,
                "status": "WEEKLY_RESEARCH_AND_META_COMPLETED_NO_AUTOMATIC_PROMOTION",
                "trial_count": 1 + len(trained.report["trials"]),
                "failed_trial_count": (
                    research_result["failed_trial_count"] + failed_meta_trials
                ),
                "meta_artifact_id": trained.model.artifact_id,
                "meta_artifact_sha256": trained.artifact_sha256,
                "meta_report_sha256": trained.report_sha256,
                "meta_gate_result": trained.report["gate_result"],
                "latest_meta_report": str(meta_latest),
                "candidate_artifact_created": True,
            }
        if meta_request is not None:
            trained, meta_latest, _ = _execute_meta_training(
                state_root=state_root,
                observations_path=Path(str(meta_request["observations_path"])),
                cycle_id=str(
                    meta_request.get("cycle_id") or f"meta_{job_id}"
                ),
                feature_schema=tuple(meta_request["feature_schema"]),
                as_of=meta_request["as_of"],
            )
            failed_meta_trials = sum(
                item.get("status") == "failed"
                for item in trained.report["trials"]
            )
            return {
                "status": "META_TRAINING_COMPLETED_NO_AUTOMATIC_PROMOTION",
                "trial_count": len(trained.report["trials"]),
                "failed_trial_count": failed_meta_trials,
                "provider_calls": 0,
                "promotion_decisions": 0,
                "meta_artifact_id": trained.model.artifact_id,
                "meta_artifact_sha256": trained.artifact_sha256,
                "meta_report_sha256": trained.report_sha256,
                "meta_gate_result": trained.report["gate_result"],
                "latest_meta_report": str(meta_latest),
                "candidate_artifact_created": True,
            }
        return {
            "status": "NO_DATASET_NO_TRIALS_NO_MUTATION",
            "trial_count": 0,
            "failed_trial_count": 0,
            "provider_calls": 0,
            "promotion_decisions": 0,
        }

    result = scheduler.run_once(
        job_name=command,
        lane="research",
        scheduled_for=scheduled_for,
        owner=f"cli-{os.getpid()}",
        handler=no_mutation_handler,
        # Scheduled learning is offline and never changes the active pointer;
        # callers must provide a stable post-session slot and mature evidence.
        market_is_open=False,
    )
    return {
        "schema_version": 1,
        "job_id": result.job_id,
        "status": result.status,
        "reused": result.reused,
        "result": result.result,
        "model_or_policy_mutated": False,
        "active_model_or_policy_mutated": False,
    }


def _validate_identifier(value: str, name: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"{name} must be a bounded identifier")
    return value


def _command_status(args: argparse.Namespace) -> int:
    _emit(_status_payload(Path(args.state_root)))
    return 0


def _command_static(_: argparse.Namespace) -> int:
    findings = scan_tree(REPOSITORY_ROOT)
    _emit(
        {
            "status": "PASSED" if not findings else "FAILED",
            "finding_count": len(findings),
            "findings": [asdict(finding) for finding in findings],
        }
    )
    return 0 if not findings else 1


def _command_replay(args: argparse.Namespace) -> int:
    payload = _replay_payload(Path(args.fixture), verify_determinism=args.verify_determinism)
    report = _write_runtime_json(
        Path(args.state_root), Path("replay") / "latest.json", payload
    )
    payload["runtime_report"] = str(report)
    _emit(payload)
    return 0


def _command_ladder_evaluate(args: argparse.Namespace) -> int:
    evaluated_at = (
        datetime.now(UTC)
        if args.evaluated_at is None
        else _parse_utc(args.evaluated_at)
    )
    receipts_root = (
        Path(args.receipts_root)
        if args.receipts_root is not None
        else Path(args.state_root) / "autonomy" / "ladder_receipts"
    )
    result = evaluate_and_record(
        Path(args.evidence_root),
        receipts_root=receipts_root,
        now_utc=evaluated_at,
        dry_run=args.dry_run,
    )
    _emit(result.to_dict())
    return 0


def _execute_offline_research(
    *,
    state_root: Path,
    fixture_paths: Sequence[Path],
    cycle_id: str,
    trial_id: str,
    test_start: datetime,
    test_end: datetime,
    seed: int,
    sentiment_decisions_path: Path | None,
) -> tuple[object, Path, Path]:
    cycle_id = _validate_identifier(cycle_id, "cycle-id")
    trial_id = _validate_identifier(trial_id, "trial-id")
    if test_start >= test_end:
        raise ValueError("research test-start must precede test-end")
    if isinstance(seed, bool):
        raise ValueError("research seed must be an integer")
    plan = _offline_research_plan(
        cycle_id=cycle_id,
        test_start=test_start,
        test_end=test_end,
        seed=seed,
    )
    trial = TrialSpec(
        trial_id=trial_id,
        cycle_id=cycle_id,
        strategy_id="opening_range_momentum",
        parent_artifact_id="PRICE_ONLY_CONTROL_V1",
        model_family="no_model",
        hypothesis="The fixed price candidate remains measurable after declared costs.",
        changed_dimensions=("execution_scenarios",),
        hyperparameters={"execution_scenarios": "all_v1"},
        random_seed=seed,
    )
    state_root = state_root.resolve()
    research_root = state_root / "research"
    report_path = research_root / "reports" / f"{trial_id}.json"
    report = OfflineResearchEngine().run(
        fixture_paths=tuple(fixture_paths),
        plan=plan,
        trial=trial,
        registry=AppendOnlyTrialRegistry(research_root / "trials.jsonl"),
        sentiment_decisions=_research_sentiment_decisions(sentiment_decisions_path),
        output_path=report_path,
    )
    report_payload = report.to_dict()
    latest = _write_runtime_json(
        state_root, Path("research") / "latest_report.json", report_payload
    )
    return report, report_path, latest


def _command_research(args: argparse.Namespace) -> int:
    report, report_path, latest = _execute_offline_research(
        state_root=Path(args.state_root),
        fixture_paths=_fixture_input_paths(args),
        cycle_id=args.cycle_id,
        trial_id=args.trial_id,
        test_start=_parse_utc(args.test_start),
        test_end=_parse_utc(args.test_end),
        seed=args.seed,
        sentiment_decisions_path=(
            None if args.sentiment_decisions is None else Path(args.sentiment_decisions)
        ),
    )
    _emit(
        {
            "schema_version": 1,
            "status": report.status.upper(),
            "trial_id": report.trial_id,
            "cycle_id": report.cycle_id,
            "report_sha256": report.report_sha256,
            "session_count": len(report.fixtures),
            "sentiment_comparison_requested": report.sentiment_comparison_requested,
            "paper_fills_used_as_alpha_labels": report.paper_fills_used_as_alpha_labels,
            "evidence": report.evidence,
            "scenarios": {
                scenario.scenario: scenario.aggregate for scenario in report.scenarios
            },
            "immutable_report": str(report_path),
            "latest_report": str(latest),
            "failure_type": report.failure_type,
            "reason_codes": report.reason_codes,
        }
    )
    return 0 if report.status == "completed" else 1


def _command_build_meta_dataset(args: argparse.Namespace) -> int:
    result, latest = _execute_meta_dataset(
        state_root=Path(args.state_root),
        fixture_paths=_fixture_input_paths(args),
        dataset_id=args.dataset_id,
        as_of=_parse_utc(args.as_of),
    )
    fixture_partition = _meta_dataset_partition(result)
    _emit(
        {
            "schema_version": 2,
            "status": (
                "MATURE_MARKET_LABELS_FINALIZED"
                if result.observations
                else "DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES"
            ),
            "dataset_id": args.dataset_id,
            "dataset_sha256": result.dataset_sha256,
            "dataset_path": str(result.output_path),
            "latest_dataset": str(latest),
            "observation_count": len(result.observations),
            "feature_schema": result.feature_schema,
            "label_source": "immutable_market_data_mature_outcome",
            "paper_fills_used_as_labels": False,
            "provider_calls": 0,
            "orders_submitted": 0,
            **fixture_partition,
        }
    )
    return 0


def _execute_meta_training(
    *,
    state_root: Path,
    observations_path: Path,
    cycle_id: str,
    feature_schema: Sequence[str],
    as_of: datetime,
):
    selected_cycle = _validate_identifier(cycle_id, "cycle-id")
    selected_features = tuple(dict.fromkeys(feature_schema))
    if len(selected_features) != len(feature_schema):
        raise ValueError("--feature values must be unique")
    observations = load_observations_jsonl(observations_path)
    training_root = state_root / "meta-training"
    result = train_meta_labeler(
        observations,
        config=MetaTrainerConfig(
            cycle_id=selected_cycle,
            feature_schema=selected_features,
        ),
        as_of_utc=as_of,
        output_dir=training_root / "artifacts",
        attempt_ledger_path=training_root / "attempts.jsonl",
    )
    latest_payload = {
        "schema_version": 1,
        "status": result.report["gate_result"],
        "cycle_id": selected_cycle,
        "artifact_id": result.model.artifact_id,
        "artifact_sha256": result.artifact_sha256,
        "report_sha256": result.report_sha256,
        "evidence": result.evidence.to_dict(),
        "test_metrics": result.report["metrics"]["test"],
        "baseline_test_metrics": result.report["baseline"]["metrics"]["test"],
        "artifact_path": str(result.artifact_path),
        "report_path": str(result.report_path),
        "authority": "RESEARCH_OVERLAY_ONLY",
        "automatic_promotion": False,
        "orders_submitted": 0,
    }
    latest = _write_runtime_json(
        state_root, Path("meta-training") / "latest_report.json", latest_payload
    )
    return result, latest, latest_payload


def _command_train_meta(args: argparse.Namespace) -> int:
    """Train one bounded research-plane meta-labeler from mature labels."""

    result, latest, latest_payload = _execute_meta_training(
        state_root=Path(args.state_root),
        observations_path=Path(args.observations),
        cycle_id=args.cycle_id,
        feature_schema=tuple(args.feature),
        as_of=_parse_utc(args.as_of),
    )
    latest_payload["latest_report"] = str(latest)
    _emit(latest_payload)
    return 0


def _historical_capture_clock() -> datetime:
    return datetime.now(UTC)


def _run_historical_capture_after_rotation(
    args: argparse.Namespace,
    *,
    api_key: str,
    secret_key: str,
) -> dict[str, object]:
    """Capture one completed Alpaca session through fixed GET-only adapters."""

    # Imports remain behind the credential-rotation gate. This composition has
    # calendar and market-data clients only; it never imports a broker client.
    from .historical_capture import (
        HistoricalCaptureRequest,
        HistoricalFixtureCapture,
    )
    from .market_calendar import NEW_YORK
    from .market_data_adapter import (
        AlpacaMarketDataRest,
        AlpacaOfficialCalendarRest,
    )

    started_at = _historical_capture_clock().astimezone(UTC)
    if args.date >= started_at.astimezone(NEW_YORK).date():
        raise ValueError("capture-history requires a completed prior session date")
    deadline_at = started_at + timedelta(seconds=args.deadline_seconds)
    output_directory = (
        Path(args.state_root).resolve() / "research" / "fixtures"
    )
    calendar_rest = AlpacaOfficialCalendarRest(
        api_key=api_key,
        secret_key=secret_key,
        clock=_historical_capture_clock,
    )
    market_data_rest = AlpacaMarketDataRest(
        api_key=api_key,
        secret_key=secret_key,
        clock=_historical_capture_clock,
    )
    result = HistoricalFixtureCapture(
        calendar_rest=calendar_rest,
        market_data_rest=market_data_rest,
    ).capture(
        HistoricalCaptureRequest(
            session_date=args.date,
            symbol=args.symbol,
            feed=args.feed,
            output_directory=output_directory,
            seed=args.seed,
            scenario=args.scenario,
            deadline_at_utc=deadline_at,
        )
    )
    return {
        "schema_version": 1,
        "status": "CAPTURED",
        "requested_operation": "capture-history",
        "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
        "symbol": args.symbol,
        "feed": args.feed,
        "scenario": args.scenario,
        "seed": args.seed,
        "session": {
            "date": args.date.isoformat(),
            "open_at_utc": result.session.open_utc,
            "close_at_utc": result.session.close_utc,
            "is_early_close": result.session.is_early_close,
            "calendar_name": result.session.calendar_name,
            "calendar_version": result.session.calendar_version,
            "calendar_checksum": result.calendar_checksum,
        },
        "fixture": {
            "path": result.fixture_path,
            "sha256": result.fixture_sha256,
            "event_count": result.fixture_event_count,
        },
        "manifest": {
            "path": result.manifest_path,
            "sha256": result.manifest_sha256,
        },
        "source_counts": {
            "bars": result.source_bar_count,
            "quotes": result.source_quote_count,
            "selected_quotes": result.selected_quote_count,
        },
        "bounds": {
            "deadline_seconds": args.deadline_seconds,
            "deadline_at_utc": deadline_at,
        },
        "fixed_alpaca_get_adapters_only": True,
        "provider_writes": 0,
        "orders_submitted": 0,
        "active_order_authority": "NO_TRADE",
        "automatic_promotion": False,
        "secret_values_included": False,
        "provider_response_payloads_included": False,
        "note": (
            "completed historical market data reconstructed into an immutable "
            "offline replay fixture; this is not a live or paper-trading claim"
        ),
    }


def _command_capture_history(args: argparse.Namespace) -> int:
    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    try:
        payload = _run_historical_capture_after_rotation(
            args,
            api_key=api_key,
            secret_key=secret_key,
        )
    except Exception as exc:
        payload = {
            "schema_version": 1,
            "status": "FAILED_SAFE",
            "requested_operation": "capture-history",
            "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
            "symbol": args.symbol,
            "feed": args.feed,
            "session_date": args.date.isoformat(),
            "error_type": type(exc).__name__,
            "message": str(exc),
            "fixed_alpaca_get_adapters_only": True,
            "provider_writes": 0,
            "orders_submitted": 0,
            "active_order_authority": "NO_TRADE",
            "secret_values_included": False,
            "provider_response_payloads_included": False,
        }
        exit_code = 1
    else:
        exit_code = 0
    report = _write_runtime_json(
        Path(args.state_root), Path("research") / "latest_capture.json", payload
    )
    payload["runtime_report"] = str(report)
    _emit(payload)
    return exit_code


def _shadow_clock() -> datetime:
    return datetime.now(UTC)


def _shadow_zero_authority_counts() -> dict[str, int]:
    """Machine-readable proof that shadow owns no broker mutation objects."""

    return {
        "broker_clients_constructed": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "order_submissions": 0,
        "order_cancellations": 0,
        "order_replacements": 0,
        "broker_position_mutations": 0,
    }


def _shadow_authority_status() -> dict[str, str]:
    """Separate deterministic policy from adaptive and broker authority."""

    return {
        "deterministic_execution_policy": "ORB_30M_EXPIRY_5M_V1",
        "adaptive_model_authority": "SHADOW_ONLY",
        "strategy_edge_claim": "NONE",
        "active_order_authority": "NO_TRADE",
        "live_money_execution": "FORBIDDEN",
    }


def _inactive_live_shadow_payload(
    args: argparse.Namespace,
    *,
    market_clock: Mapping[str, object],
    terminal_reason: str,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "status": "NO_SESSION_ACTIVITY",
        "terminal_reason": terminal_reason,
        "requested_operation": "shadow",
        "run_label": "live_data_shadow",
        "shadow_only": True,
        **_shadow_authority_status(),
        "orders_submitted": 0,
        "counterfactual_order_plans": 0,
        **_shadow_zero_authority_counts(),
        "decision_count": 0,
        "no_trade_decision_count": 0,
        "decision_snapshots": [],
        "counterfactual_production_risk_evaluation": True,
        "symbol": args.symbol,
        "feed": args.feed,
        "market_clock": market_clock,
        "data_freshness": {
            "status": "NO_MARKET_DATA_REQUESTED",
            "fresh_quotes": 0,
            "stale_quotes": 0,
            "average_latency_ms": None,
            "max_latency_ms": None,
        },
        "bounds": {
            "duration_seconds": args.duration_seconds,
            "max_polls": args.max_polls,
            "poll_seconds": args.poll_seconds,
            "max_events": args.max_events,
        },
        "fixed_alpaca_get_adapters_only": True,
        "provider_writes": 0,
        "secret_values_included": False,
        "provider_response_payloads_included": False,
    }


def _run_live_shadow_after_rotation(
    args: argparse.Namespace,
    *,
    api_key: str,
    secret_key: str,
) -> dict[str, object]:
    """Compose fixed-origin Alpaca GET adapters after the rotation gate."""

    # Deliberately lazy: the repository-local rotation gate must pass before a
    # credentialed read adapter can be imported or constructed. No broker or
    # executor module is imported anywhere in this shadow composition.
    from dataclasses import replace

    from .data import canonical_sha256
    from .live_shadow import BoundedRestShadowSource, LiveShadowSession
    from .market_calendar import NEW_YORK
    from .market_data_adapter import (
        AlpacaEventContext,
        AlpacaMarketDataRest,
        AlpacaOfficialCalendarRest,
    )
    from .replay import ReplayRiskSnapshot
    from .safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine
    from .shadow_evidence import ShadowDecisionJournal, ShadowEventCheckpoint
    from .storage import CoreStore
    from .strategy import (
        OpeningRangeConfig,
        OpeningRangeMomentumStrategy,
        StrategyContext,
    )

    started_at = _shadow_clock().astimezone(UTC)
    requested_deadline = started_at + timedelta(seconds=args.duration_seconds)
    session_date = started_at.astimezone(NEW_YORK).date()

    # The calendar is the sole first read. Market data is not even constructed
    # unless Alpaca's official schedule says regular trading is open now.
    calendar_adapter = AlpacaOfficialCalendarRest(
        api_key=api_key,
        secret_key=secret_key,
        clock=_shadow_clock,
    )
    calendar = calendar_adapter.calendar(
        session_date,
        session_date,
        deadline_at_utc=requested_deadline,
    )
    session = calendar.session_on(session_date)
    market_clock: dict[str, object] = {
        "as_of_utc": started_at,
        "session_date": session_date.isoformat(),
        "calendar_name": calendar.calendar_name,
        "calendar_version": calendar.calendar_version,
        "calendar_source": calendar.source,
        "official_calendar_loaded": True,
    }
    if session is None:
        market_clock.update(
            {
                "status": "OFFICIAL_CLOSURE",
                "is_open": False,
                "session_open_utc": None,
                "session_close_utc": None,
                "is_early_close": False,
            }
        )
        return _inactive_live_shadow_payload(
            args,
            market_clock=market_clock,
            terminal_reason="official_calendar_closed",
        )

    is_open = session.contains(started_at)
    session_status = (
        "PRE_MARKET"
        if started_at < session.open_utc
        else "OPEN"
        if is_open
        else "AFTER_HOURS"
    )
    market_clock.update(
        {
            "status": session_status,
            "is_open": is_open,
            "session_open_utc": session.open_utc,
            "session_close_utc": session.close_utc,
            "is_early_close": session.is_early_close,
        }
    )
    if not is_open:
        return _inactive_live_shadow_payload(
            args,
            market_clock=market_clock,
            terminal_reason="outside_official_regular_session",
        )

    collection_deadline = min(requested_deadline, session.close_utc)
    # A shadow run is scoped to one official symbol/feed/session. Individual
    # invocations are bounded collection slices, while a restart replays the
    # same cumulative event checkpoint through the session close.
    deadline = session.close_utc
    strategy_config = OpeningRangeConfig(
        expected_feed=args.feed,
        universe=(args.symbol,),
    )
    shadow_model_id = "CONTEXT_GATED_ORB_FROZEN_V1"
    snapshot = ReplayRiskSnapshot(allowlisted_symbol=args.symbol)
    runtime_config = snapshot.runtime_config(args.feed)
    run_material = {
        "session_checksum": session.checksum,
        "session_date": session.session_date,
        "symbol": args.symbol,
        "feed": args.feed,
        "calendar_checksum": calendar.checksum,
        "strategy_config_hash": canonical_sha256(strategy_config),
        "risk_configuration_hash": runtime_config.configuration_hash,
        "model_id": shadow_model_id,
    }
    run_id = "shadow_" + canonical_sha256(run_material)[:32]
    event_context = AlpacaEventContext(
        run_id=run_id,
        session_id="session_"
        + canonical_sha256(
            {"date": session_date, "calendar": calendar.checksum}
        )[:24],
        code_version="alpaca_adaptive_v4_live_shadow",
        config_hash=canonical_sha256(strategy_config),
        risk_policy_hash=canonical_sha256(
            {
                "runtime_config": runtime_config.configuration_hash,
                "evaluation": "counterfactual_only",
            }
        ),
        strategy_id=strategy_config.strategy_id,
        model_id=shadow_model_id,
    )
    evidence_root = (
        Path(args.state_root).resolve() / "live-shadow" / "runs" / run_id
    )
    event_checkpoint = ShadowEventCheckpoint(
        evidence_root / "events.checkpoint.json",
        run_id=run_id,
        session_id=event_context.session_id,
        symbol=args.symbol,
        feed=args.feed,
        max_events=args.max_events,
    )
    decision_journal = ShadowDecisionJournal(
        evidence_root / "decisions.json", run_id=run_id
    )

    data_adapter = AlpacaMarketDataRest(
        api_key=api_key,
        secret_key=secret_key,
        clock=_shadow_clock,
    )
    source = BoundedRestShadowSource(
        data_adapter,
        poll_interval=timedelta(seconds=args.poll_seconds),
        max_polls=args.max_polls,
        clock=_shadow_clock,
    )
    capture = source.collect(
        session=session,
        context=event_context,
        symbol=args.symbol,
        feed=args.feed,
        deadline_at_utc=collection_deadline,
        max_events=args.max_events,
        checkpoint=event_checkpoint,
    )

    # Counterfactual production-risk parity lives only in this in-memory store.
    # It cannot reach a broker, executor, order transport, or durable outbox.
    arm_token = "counterfactual_shadow_" + canonical_sha256(run_material)
    with CoreStore(":memory:") as store:
        binding = store.enroll_account(
            snapshot.account_id,
            dedicated=True,
            enrollment_process_nonce="live_shadow_enrollment",
            enrolled_at_utc=session.open_utc,
        )
        store.store_arm_token(
            arm_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=snapshot.profile.value,
            issued_at_utc=session.open_utc,
            expires_at_utc=deadline,
        )
        enrollment = AccountEnrollmentManager(
            store, process_nonce="live_shadow_counterfactual_runtime"
        )
        risk_engine = FixedRiskEngine(
            runtime_config,
            store,
            ArmTokenService(store, enrollment, clock=lambda: started_at),
            enrollment,
        )

        def risk_context_factory(candidate, quote, now, run_deadline, state):
            base = snapshot.risk_context(
                config=runtime_config,
                run_id=run_id,
                now_utc=now,
                run_deadline_at_utc=run_deadline,
                quote=quote,
                market_open=session.contains(now),
                regular_hours=session.contains(now),
                current_gross_notional=state.current_gross_notional,
                current_positions=state.current_positions,
                submissions_today=state.counterfactual_order_plans_today,
            )
            return replace(base, owned_quantity=state.owned_quantity)

        result = LiveShadowSession(
            strategy=OpeningRangeMomentumStrategy(strategy_config, calendar),
            strategy_context=StrategyContext(
                run_id,
                "correlation_" + canonical_sha256(run_material)[:24],
                shadow_model_id,
            ),
            risk_engine=risk_engine,
            risk_context_factory=risk_context_factory,
            arm_token=arm_token,
            symbol=args.symbol,
            expected_feed=args.feed,
            deadline_at_utc=deadline,
            max_events=args.max_events,
            # Provider and availability timestamps remain untouched. Fixing the
            # processing clock keeps post-capture CPU time from changing output.
            clock=lambda: started_at,
            event_checkpoint=event_checkpoint,
            decision_journal=decision_journal,
        ).run(capture.events)

    if result.active_order_authority != "NO_TRADE":
        raise RuntimeError("live shadow authority invariant failed")
    if result.counterfactual_order_plan_count != len(result.counterfactual_orders):
        raise RuntimeError("live shadow counterfactual count invariant failed")

    freshness_status = (
        "FRESH_QUOTES_OBSERVED"
        if result.fresh_quotes
        else "STALE_QUOTES_ONLY"
        if result.stale_quotes
        else "NO_QUOTES_OBSERVED"
    )
    lifecycle_counts: dict[str, int] = {}
    for item in result.lifecycle:
        lifecycle_counts[item.event_type] = lifecycle_counts.get(item.event_type, 0) + 1

    return {
        "schema_version": 1,
        "status": result.status.value.upper(),
        "terminal_reason": result.terminal_reason,
        "requested_operation": "shadow",
        "run_label": "live_data_shadow",
        "shadow_only": True,
        "run_id": result.run_id,
        "symbol": result.symbol,
        "feed": args.feed,
        "selected_research_model_id": result.selected_research_model_id,
        **_shadow_authority_status(),
        "orders_submitted": 0,
        "counterfactual_order_plans": result.counterfactual_order_plan_count,
        **_shadow_zero_authority_counts(),
        "decision_count": result.decision_count,
        "no_trade_decision_count": result.no_trade_decision_count,
        "decision_snapshots": [item.to_dict() for item in result.decision_snapshots],
        "counterfactual_production_risk_evaluation": True,
        "counterfactual_realized_pnl": result.realized_pnl,
        "counterfactual_open_position": result.open_position is not None,
        "candidate_count": result.candidate_count,
        "approved_risk_count": result.approved_risk_count,
        "rejected_risk_count": result.rejected_risk_count,
        "lifecycle_counts": lifecycle_counts,
        "strategy_reason_counts": result.strategy_reason_counts,
        "feature_reason_counts": result.feature_reason_counts,
        "market_clock": market_clock,
        "data_freshness": {
            "status": freshness_status,
            "fresh_quotes": result.fresh_quotes,
            "stale_quotes": result.stale_quotes,
            "average_latency_ms": result.average_latency_ms,
            "max_latency_ms": result.max_latency_ms,
        },
        "capture": {
            "terminal_reason": capture.terminal_reason,
            "polls": capture.polls,
            "duplicate_quotes_suppressed": capture.duplicate_quotes_suppressed,
            "duplicate_events_suppressed": getattr(
                capture, "duplicate_events_suppressed", 0
            ),
            "events_captured": len(capture.events),
            "events_evaluated": result.events_seen,
            "bar_events": result.bar_events,
            "quote_events": result.quote_events,
        },
        "bounds": {
            "duration_seconds": args.duration_seconds,
            "effective_collection_deadline_at_utc": collection_deadline,
            "shadow_session_deadline_at_utc": deadline,
            "max_polls": args.max_polls,
            "poll_seconds": args.poll_seconds,
            "max_events": args.max_events,
        },
        "journal_sha256": result.journal_hash,
        "decision_evidence": {
            "schema_version": "live-shadow-decision-journal-v1",
            "event_checkpoint": str(event_checkpoint.path),
            "event_checkpoint_sha256": event_checkpoint.checksum,
            "decision_journal": str(decision_journal.path),
            "decision_journal_sha256": decision_journal.checksum,
            "restart_replay_enabled": True,
            "exact_input_records_retained": True,
        },
        "invariant_checks": result.invariant_checks,
        "fixed_alpaca_get_adapters_only": True,
        "provider_writes": 0,
        "secret_values_included": False,
        "provider_response_payloads_included": False,
        "note": (
            "read-only live Alpaca observations with counterfactual strategy, risk, "
            "order-plan, and lifecycle evaluation; no broker or executor is present"
        ),
    }


def _run_fixture_shadow(args: argparse.Namespace) -> dict[str, object]:
    """Run an immutable fixture through the broker-neutral shadow path only.

    Loading a fixture may construct the replay configuration container, but this
    function never calls ``ReplayEngine.run`` and therefore never creates an
    execution-domain intent or client-order identifier.
    """

    from dataclasses import replace

    from .data import canonical_sha256
    from .live_shadow import LiveShadowSession
    from .safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine
    from .shadow_evidence import ShadowDecisionJournal, ShadowEventCheckpoint
    from .storage import CoreStore
    from .strategy import StrategyContext

    loaded = load_replay_fixture(Path(args.fixture))
    events = tuple(
        event for event in loaded.events if event.event_type in {"bar", "quote"}
    )
    if not events:
        raise ValueError("fixture shadow requires bar or quote events")
    symbols = {event.symbol for event in events}
    if None in symbols or len(symbols) != 1:
        raise ValueError("fixture shadow requires one exact symbol")
    symbol = next(iter(symbols))
    assert symbol is not None
    providers = {event.provider for event in events}
    if len(providers) != 1:
        raise ValueError("fixture shadow cannot mix providers")
    provider = next(iter(providers))
    strategy = loaded.engine.strategy
    session = strategy.calendar.require_open(events[0].available_at)
    started_at = min(event.available_at for event in events) - timedelta(
        microseconds=1
    )
    model_id = "CONTEXT_GATED_ORB_FROZEN_V1"
    context = StrategyContext(
        loaded.context.run_id,
        loaded.context.correlation_id,
        model_id,
    )
    snapshot = loaded.engine.risk_snapshot
    runtime_config = snapshot.runtime_config(strategy.config.expected_feed)
    arm_token = "counterfactual_fixture_shadow_" + canonical_sha256(
        {
            "fixture_sha256": loaded.fixture_sha256,
            "run_id": context.run_id,
            "model_id": model_id,
        }
    )
    evidence_root = (
        Path(args.state_root).resolve() / "live-shadow" / "runs" / context.run_id
    )
    checkpoint = ShadowEventCheckpoint(
        evidence_root / "events.checkpoint.json",
        run_id=context.run_id,
        session_id=events[0].session_id,
        symbol=symbol,
        feed=events[0].feed,
        max_events=max(args.max_events, len(events)),
    )
    decision_journal = ShadowDecisionJournal(
        evidence_root / "decisions.json", run_id=context.run_id
    )
    with CoreStore(":memory:") as store:
        binding = store.enroll_account(
            snapshot.account_id,
            dedicated=True,
            enrollment_process_nonce="fixture_shadow_enrollment",
            enrolled_at_utc=started_at,
        )
        store.store_arm_token(
            arm_token,
            run_id=context.run_id,
            account_hash=binding.account_hash,
            profile=snapshot.profile.value,
            issued_at_utc=started_at,
            expires_at_utc=session.close_utc,
        )
        enrollment = AccountEnrollmentManager(
            store, process_nonce="fixture_shadow_counterfactual_runtime"
        )
        risk_engine = FixedRiskEngine(
            runtime_config,
            store,
            ArmTokenService(store, enrollment, clock=lambda: started_at),
            enrollment,
        )

        def risk_context_factory(candidate, quote, now, run_deadline, state):
            base = snapshot.risk_context(
                config=runtime_config,
                run_id=context.run_id,
                now_utc=now,
                run_deadline_at_utc=run_deadline,
                quote=quote,
                market_open=session.contains(now),
                regular_hours=session.contains(now),
                current_gross_notional=state.current_gross_notional,
                current_positions=state.current_positions,
                submissions_today=state.counterfactual_order_plans_today,
            )
            return replace(base, owned_quantity=state.owned_quantity)

        result = LiveShadowSession(
            strategy=strategy,
            strategy_context=context,
            risk_engine=risk_engine,
            risk_context_factory=risk_context_factory,
            arm_token=arm_token,
            symbol=symbol,
            expected_feed=events[0].feed,
            expected_provider=provider,
            deadline_at_utc=session.close_utc,
            max_events=max(args.max_events, len(events)),
            clock=lambda: started_at,
            event_checkpoint=checkpoint,
            decision_journal=decision_journal,
        ).run(events)

    return {
        "schema_version": 1,
        "status": result.status.value.upper(),
        "terminal_reason": result.terminal_reason,
        "requested_operation": "shadow",
        "run_label": "historical_fixture_shadow",
        "shadow_only": True,
        **_shadow_authority_status(),
        "selected_research_model_id": model_id,
        "symbol": symbol,
        "feed": events[0].feed.value,
        "fixture_sha256": loaded.fixture_sha256,
        "decision_count": result.decision_count,
        "no_trade_decision_count": result.no_trade_decision_count,
        "decision_snapshots": [item.to_dict() for item in result.decision_snapshots],
        "candidate_count": result.candidate_count,
        "approved_risk_count": result.approved_risk_count,
        "rejected_risk_count": result.rejected_risk_count,
        "counterfactual_order_plans": result.counterfactual_order_plan_count,
        "orders_submitted": 0,
        **_shadow_zero_authority_counts(),
        "provider_writes": 0,
        "network_calls": 0,
        "secret_values_included": False,
        "provider_response_payloads_included": False,
        "journal_sha256": result.journal_hash,
        "invariant_checks": result.invariant_checks,
        "note": (
            "fixture-backed broker-neutral shadow; no ReplayEngine execution, "
            "order intent, client-order identifier, or live-data claim"
        ),
    }


def _command_shadow(args: argparse.Namespace) -> int:
    if args.fixture is None:
        api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
        try:
            payload = _run_live_shadow_after_rotation(
                args,
                api_key=api_key,
                secret_key=secret_key,
            )
        except Exception as exc:
            payload = {
                "schema_version": 1,
                "status": "FAILED_SAFE",
                "terminal_reason": "failed_safe_" + type(exc).__name__.lower(),
                "requested_operation": "shadow",
                "run_label": "live_data_shadow",
                "shadow_only": True,
                **_shadow_authority_status(),
                "orders_submitted": 0,
                "counterfactual_order_plans": 0,
                **_shadow_zero_authority_counts(),
                "decision_count": 0,
                "no_trade_decision_count": 0,
                "decision_snapshots": [],
                "counterfactual_production_risk_evaluation": True,
                "symbol": args.symbol,
                "feed": args.feed,
                "fixed_alpaca_get_adapters_only": True,
                "provider_writes": 0,
                "secret_values_included": False,
                "provider_response_payloads_included": False,
                "error_type": type(exc).__name__,
            }
            exit_code = 1
        else:
            exit_code = 0
        report = _write_runtime_json(
            Path(args.state_root), Path("live-shadow") / "latest_status.json", payload
        )
        payload["runtime_report"] = str(report)
        _emit(payload)
        return exit_code
    payload = _run_fixture_shadow(args)
    report = _write_runtime_json(
        Path(args.state_root), Path("live-shadow") / "latest_status.json", payload
    )
    payload["runtime_report"] = str(report)
    _emit(payload)
    return 0


def _command_swing_shadow(args: argparse.Namespace) -> int:
    """Run the registered swing candidate as GET-only counterfactual research."""

    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    # Deliberately lazy and read-only: this module has no trading client,
    # executor, intent, or durable broker-state dependency.
    from .swing_shadow import SwingDailyBarRest, run_swing_shadow

    observed_at_utc = datetime.now(UTC)
    reader = SwingDailyBarRest(api_key=api_key, secret_key=secret_key)
    payload = run_swing_shadow(
        reader=reader,
        observed_at_utc=observed_at_utc,
    )
    report = _write_runtime_json(
        Path(args.state_root),
        Path("swing-shadow") / "latest_report.json",
        payload,
    )
    payload["runtime_report"] = str(report)
    _emit(payload)
    return 0


def _command_swing_run(args: argparse.Namespace) -> int:
    """Run one registered, owner-scoped SWING_V1 paper session."""

    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    from zoneinfo import ZoneInfo

    from .broker import AlpacaPaperPreflightClient, create_armed_paper_broker
    from .market_data_adapter import (
        AlpacaMarketDataRest,
        AlpacaOfficialCalendarRest,
    )
    from .storage import CoreStore, SQLiteLease
    from .swing_execution import run_swing_paper_session
    from .swing_shadow import SwingDailyBarRest

    state_root = Path(args.state_root).resolve()
    observed_at = datetime.now(UTC)
    read_client = AlpacaPaperPreflightClient(
        api_key=api_key,
        secret_key=secret_key,
    )
    broker_clock = read_client.get_clock()
    session_date = broker_clock.timestamp_utc.astimezone(
        ZoneInfo("America/New_York")
    ).date()
    calendar = AlpacaOfficialCalendarRest(
        api_key=api_key,
        secret_key=secret_key,
    ).calendar(session_date, session_date)
    session = calendar.session_for_timestamp(broker_clock.timestamp_utc)
    official_open = bool(
        session is not None and session.contains(broker_clock.timestamp_utc)
    )
    database = _runtime_store_path(state_root)
    with CoreStore(database) as store:
        lease = SQLiteLease(
            store,
            owner_id=f"swing-writer-{os.getpid()}-{secrets.token_hex(6)}",
        )

        def broker_factory(guard, active_lease, token):
            return create_armed_paper_broker(
                api_key=api_key,
                secret_key=secret_key,
                safety_guard=guard,
                lease=active_lease,
                arm_token=token,
                credentials_rotated="true",
                timeout_seconds=10,
            )

        try:
            payload = run_swing_paper_session(
                store=store,
                lease=lease,
                read_client=read_client,
                daily_reader=SwingDailyBarRest(
                    api_key=api_key,
                    secret_key=secret_key,
                ),
                quote_reader=AlpacaMarketDataRest(
                    api_key=api_key,
                    secret_key=secret_key,
                ),
                broker_factory=broker_factory,
                observed_at_utc=observed_at,
                official_regular_session_open=official_open,
            )
        except _RenderTerminationRequested:
            _write_render_shutdown_receipt(state_root, payload=None)
            raise CliBlocked(
                "RENDER_SESSION_INTERRUPTED_RECONCILIATION_REQUIRED",
                "Render interrupted the paper session; owner-scoped reconciliation is required",
            ) from None
    if bool(getattr(args, "_render_termination_requested", False)):
        _write_render_shutdown_receipt(state_root, payload=payload)
        raise CliBlocked(
            "RENDER_SESSION_INTERRUPTED_RECONCILIATION_REQUIRED",
            "Render interrupted the paper session; owner-scoped reconciliation is required",
        )
    receipt_hash = str(payload["receipt_sha256"])
    immutable = _write_runtime_json(
        state_root,
        Path("autonomy")
        / "session_evidence"
        / "swing_execution"
        / session_date.isoformat()
        / f"{receipt_hash}.json",
        payload,
    )
    latest = _write_runtime_json(
        state_root,
        Path("swing-execution") / "latest_report.json",
        payload,
    )
    _emit(
        {
            **payload,
            "immutable_receipt": immutable,
            "runtime_report": latest,
        }
    )
    return 0


def _write_render_shutdown_receipt(
    state_root: Path,
    *,
    payload: Mapping[str, object] | None,
) -> Path:
    """Persist an interruption fence without claiming broker truth or flatness."""

    from .render_shutdown import write_render_shutdown_receipt

    document = write_render_shutdown_receipt(
        state_root,
        phase="session",
        source="alpaca_bot.cli",
        orders_submitted=(
            payload.get("orders_submitted") if isinstance(payload, Mapping) else None
        ),
    )
    return (
        Path(state_root).resolve()
        / "render-shutdown"
        / f"{document['receipt_sha256']}.json"
    )


def _command_dashboard(args: argparse.Namespace) -> int:
    snapshot = _status_payload(Path(args.state_root))
    state = DashboardState(snapshot=snapshot)
    if args.snapshot_only:
        _emit(state.sanitized())
        return 0
    server, _, _ = build_server(
        state,
        host=args.host,
        port=args.port,
        allow_controls=False,
    )
    host, port = server.server_address[:2]
    _emit(
        {
            "status": "SERVING_READ_ONLY",
            "url": f"http://{host}:{port}/",
            "loopback_only": True,
            "order_entry": False,
            "controls_enabled": False,
        }
    )
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def _command_brain_operator_sync(args: argparse.Namespace) -> int:
    """Expose fixed read-only evidence and ingest data-only operator outputs."""

    sync = BrainOperatorSync(Path(args.state_root))
    proposals = tuple(Path(value) for value in (args.proposal or ()))
    attribution_reports = tuple(
        Path(value) for value in (args.attribution_report or ())
    )
    drafts = tuple(Path(value) for value in (args.draft or ()))
    if not proposals and not attribution_reports and not drafts:
        _emit(sync.evidence_manifest())
        return 0
    payload = sync.sync(
        proposals=proposals,
        attribution_reports=attribution_reports,
        drafts=drafts,
    )
    if args.include_evidence_manifest:
        payload["evidence_manifest"] = sync.evidence_manifest()
    _emit(payload)
    return 0


def _command_scheduler(args: argparse.Namespace) -> int:
    research_request: Mapping[str, object] | None = None
    label_request: Mapping[str, object] | None = None
    meta_request: Mapping[str, object] | None = None
    fixture_paths = _fixture_input_paths(args)
    if args.command == "nightly" and fixture_paths:
        label_request = {
            "fixture_paths": fixture_paths,
            "dataset_id": args.dataset_id,
            "as_of": _parse_utc(args.as_of),
        }
    if args.command == "weekly" and fixture_paths:
        if args.test_start is None or args.test_end is None:
            raise ValueError("weekly research requires --test-start and --test-end")
        research_request = {
            "fixture_paths": fixture_paths,
            "cycle_id": args.cycle_id,
            "trial_id": args.trial_id,
            "test_start": _parse_utc(args.test_start),
            "test_end": _parse_utc(args.test_end),
            "seed": args.seed,
            "sentiment_decisions_path": (
                None
                if args.sentiment_decisions is None
                else Path(args.sentiment_decisions)
            ),
        }
    if args.command == "weekly" and args.observations:
        meta_request = {
            "observations_path": args.observations,
            "cycle_id": args.meta_cycle_id,
            "feature_schema": tuple(args.feature or META_FEATURE_SCHEMA),
            "as_of": _parse_utc(args.as_of),
        }
    _emit(
        _run_scheduler_job(
            args.command,
            scheduled_for=_parse_utc(args.as_of),
            state_root=Path(args.state_root),
            research_request=research_request,
            label_request=label_request,
            meta_request=meta_request,
        )
    )
    return 0


def _command_registry(args: argparse.Namespace) -> int:
    registry = ImmutableModelRegistry(Path(args.state_root) / "model-registry")
    pointer = registry.active_pointer()
    _emit(
        {
            "artifact_id": pointer.artifact_id,
            "artifact_sha256": pointer.artifact_sha256,
            "lifecycle_state": pointer.lifecycle_state,
            "updated_at_utc": pointer.updated_at_utc,
            "reason_code": pointer.reason_code,
            "lifecycle_event_count": len(registry.events()),
            "source": "runtime_registry",
        }
    )
    return 0


def _command_promote(args: argparse.Namespace) -> int:
    receipt = Path(args.evidence_receipt)
    if receipt.is_symlink() or not receipt.is_file():
        raise CliBlocked(
            "PROMOTION_EVIDENCE_RECEIPT_REQUIRED",
            "an immutable content-addressed promotion receipt is required",
        )
    from .model_registry import (
        ActivationSnapshotReceipt,
        LifecycleState,
        PromotionEvidenceReceipt,
    )

    artifact_id = _validate_identifier(args.artifact_id, "artifact-id")
    target = LifecycleState(args.to)
    evidence = PromotionEvidenceReceipt.from_dict(_strict_json(receipt))
    if evidence.artifact_id != artifact_id or evidence.target_state is not target:
        raise CliBlocked(
            "PROMOTION_EVIDENCE_BINDING_MISMATCH",
            "the evidence receipt is not bound to the requested artifact transition",
        )
    activation = None
    if target in {LifecycleState.PAPER_CANARY, LifecycleState.PAPER_CHAMPION}:
        if args.activation_receipt is None:
            raise CliBlocked(
                "ACTIVATION_SNAPSHOT_REQUIRED",
                "paper activation requires a fresh authoritative activation snapshot",
            )
        activation = ActivationSnapshotReceipt.from_dict(
            _strict_json(Path(args.activation_receipt))
        )

    registry = ImmutableModelRegistry(Path(args.state_root) / "model-registry")
    with registry.promotion_lease(f"cli-{os.getpid()}") as lease:
        evidence_id = registry.register_promotion_evidence(evidence, lease=lease)
        activation_id = (
            registry.register_activation_snapshot(activation, lease=lease)
            if activation is not None
            else None
        )
        evaluation = registry.advance_lifecycle(
            artifact_id,
            target=target,
            evidence_receipt_id=evidence_id,
            activation_snapshot_receipt_id=activation_id,
            lease=lease,
        )
    _emit(
        {
            "status": "PROMOTED",
            "artifact_id": artifact_id,
            "target_state": target.value,
            "evidence_receipt_id": evidence_id,
            "activation_snapshot_receipt_id": activation_id,
            "gate_reasons": evaluation.failed_reason_codes,
            "future_runs_only": True,
        }
    )
    return 0


def _command_rollback(args: argparse.Namespace) -> int:
    reason = _validate_identifier(args.reason, "reason")
    registry = ImmutableModelRegistry(Path(args.state_root) / "model-registry")
    with registry.promotion_lease(f"cli-{os.getpid()}") as lease:
        pointer = registry.rollback_to_no_trade(reason_code=reason, lease=lease)
    _emit(
        {
            "status": "ROLLED_BACK_TO_NO_TRADE",
            "artifact_id": pointer.artifact_id,
            "lifecycle_state": pointer.lifecycle_state,
            "reason_code": pointer.reason_code,
        }
    )
    return 0


def _command_credentialed_block(args: argparse.Namespace) -> int:
    _require_rotated_credentials(Path(args.env_file))
    reason = {
        "paper-smoke": "PAPER_SMOKE_LIFECYCLE_NOT_VALIDATED",
        "paper-canary": "PAPER_CANARY_GATES_NOT_SATISFIED",
        "paper-bounded": "BOUNDED_PAPER_CHAMPION_NOT_VALIDATED",
    }[args.command]
    raise CliBlocked(
        reason,
        "credentialed paper activity remains disabled until the full integration preflight is validated",
    )


def _runtime_store_path(state_root: Path) -> Path:
    state_root = state_root.resolve()
    state_root.mkdir(parents=True, exist_ok=True)
    return state_root / "core.sqlite3"


def _harden_private_file(path: Path) -> None:
    """Restrict a local secret-bearing file or fail the enrollment command."""

    try:
        os.chmod(path, 0o600)
    except OSError as exc:
        raise CliBlocked(
            "LOCAL_SECRET_ACL_HARDENING_FAILED",
            "the local enrollment store could not be restricted",
        ) from exc
    if os.name != "nt":
        return
    identity = subprocess.run(
        ["whoami"],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )
    principal = identity.stdout.strip()
    if identity.returncode != 0 or not principal:
        raise CliBlocked(
            "LOCAL_SECRET_ACL_HARDENING_FAILED",
            "the local enrollment-store owner could not be resolved",
        )
    hardened = subprocess.run(
        [
            "icacls",
            str(path),
            "/inheritance:r",
            "/grant:r",
            f"{principal}:(F)",
            "*S-1-5-18:(F)",
            "*S-1-5-32-544:(F)",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    if hardened.returncode != 0:
        raise CliBlocked(
            "LOCAL_SECRET_ACL_HARDENING_FAILED",
            "the local enrollment store could not receive a private Windows ACL",
        )


def _command_enroll(args: argparse.Namespace) -> int:
    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    # Deliberately lazy: no credentialed client can exist before the local
    # rotation assertion and exact credential fields have passed validation.
    from .broker import AlpacaPaperPreflightClient
    from .config import PAPER_TRADING_HOST
    from .domain import RuntimeMode
    from .safety import AccountEnrollmentManager
    from .storage import CoreStore

    client = AlpacaPaperPreflightClient(api_key=api_key, secret_key=secret_key)
    if client.trading_host != PAPER_TRADING_HOST:
        raise CliBlocked("PAPER_HOST_MISMATCH", "the read-only client is not fixed to paper")
    account = client.get_account()  # the sole provider query in this command
    database = _runtime_store_path(Path(args.state_root))
    with CoreStore(database) as store:
        binding = AccountEnrollmentManager(store).enroll_read_only(
            observed_account_id=account.account_id,
            trading_host=client.trading_host,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=bool(args.dedicated),
            observed_at_utc=account.observed_at_utc,
        )
    _harden_private_file(database)
    _emit(
        {
            "status": "ENROLLED_READ_ONLY_RESTART_REQUIRED",
            "paper_host": PAPER_TRADING_HOST,
            "account_suffix": binding.safe_suffix,
            "account_hash": binding.account_hash,
            "dedicated_assertion": binding.dedicated,
            "binding_version": binding.binding_version,
            "orders_submitted": 0,
            "restart_required": True,
        }
    )
    return 0


def _canonical_sha256(value: object) -> str:
    encoded = json.dumps(
        _jsonable(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _load_pinned_preserved_validation_artifacts(
    repository_root: Path = REPOSITORY_ROOT,
) -> dict[str, object]:
    """Load only the code-pinned provider validation evidence bundle."""

    root = Path(repository_root).resolve()
    documents: dict[str, Mapping[str, object]] = {}
    observed_hashes: dict[str, str] = {}
    for relative, expected_sha256 in _PRESERVED_PAPER_VALIDATION_ARTIFACTS.items():
        path = root / Path(relative)
        if path.is_symlink() or not path.is_file():
            raise CliBlocked(
                "PRESERVED_VALIDATION_EVIDENCE_INVALID",
                "a pinned preserved-validation artifact is unavailable",
            )
        raw = path.read_bytes()
        actual_sha256 = hashlib.sha256(raw).hexdigest()
        if not secrets.compare_digest(actual_sha256, expected_sha256):
            raise CliBlocked(
                "PRESERVED_VALIDATION_EVIDENCE_INVALID",
                "a pinned preserved-validation artifact changed",
            )
        observed_hashes[relative] = actual_sha256
        documents[relative] = _strict_json(path)

    validated = documents[PRESERVED_PAPER_VALIDATED_PATH]
    reconciliation = documents[PRESERVED_PAPER_RECONCILIATION_PATH]
    lifecycle = documents[PRESERVED_PAPER_LIFECYCLE_PATH]
    baseline = documents[PRESERVED_PAPER_BASELINE_PATH]
    expected_states = {
        "nonmarketable_probe": "canceled",
        "fillable_entry": "filled",
        "owned_exit": "filled",
    }
    expected_recovery_states = {"owned_exit_zero_submit": "rejected"}
    validated_execution = baseline.get("validated_execution")
    lifecycle_intents = lifecycle.get("intent_evidence")
    lifecycle_roles = (
        {
            str(item.get("role")): str(item.get("terminal_state"))
            for item in lifecycle_intents
            if isinstance(item, Mapping)
        }
        if isinstance(lifecycle_intents, list)
        else {}
    )
    fixed_truth = (
        validated.get("schema_version") == 1
        and validated.get("validation_run_id")
        == PRESERVED_PAPER_VALIDATION_RUN_ID
        and validated.get("status") == "PAPER_EXECUTION_PATH_VALIDATED"
        and validated.get("paper_execution_path_validated") is True
        and validated.get("paper_host") == "https://paper-api.alpaca.markets"
        and validated.get("flat") is True
        and validated.get("broker_open_orders") == 0
        and validated.get("broker_positions") == []
        and validated.get("local_order_intents") == 4
        and validated.get("local_terminal_intents") == 4
        and validated.get("local_owned_open_orders") == 0
        and str(validated.get("local_owned_position_quantity")) in {"0", "0.0"}
        and validated.get("intent_states") == expected_states
        and validated.get("recovery_intent_states") == expected_recovery_states
        and validated.get("unowned_objects_modified") == 0
        and validated.get("secret_values_included") is False
        and reconciliation.get("schema_version") == 1
        and reconciliation.get("run_id") == PRESERVED_PAPER_VALIDATION_RUN_ID
        and reconciliation.get("status") == "RECONCILED_FLAT"
        and reconciliation.get("paper_host") == "https://paper-api.alpaca.markets"
        and reconciliation.get("account_matches") is True
        and reconciliation.get("database_integrity") == "PASSED"
        and reconciliation.get("flat") is True
        and reconciliation.get("broker_open_orders") == 0
        and reconciliation.get("broker_positions") == []
        and reconciliation.get("local_terminal_intents") == 4
        and reconciliation.get("local_owned_open_orders") == 0
        and str(reconciliation.get("local_owned_position_quantity"))
        in {"0", "0.0"}
        and reconciliation.get("freeze_active") is False
        and reconciliation.get("unowned_objects_modified") == 0
        and reconciliation.get("secret_values_included") is False
        and lifecycle.get("schema_version") == 1
        and lifecycle.get("run_id") == PRESERVED_PAPER_VALIDATION_RUN_ID
        and lifecycle.get("status") == "VALIDATED"
        and lifecycle.get("paper_host") == "https://paper-api.alpaca.markets"
        and lifecycle.get("flat") is True
        and lifecycle.get("owned_open_orders") == 0
        and str(lifecycle.get("owned_position_quantity")) in {"0", "0.0"}
        and lifecycle.get("unresolved_intents") == 0
        and lifecycle.get("unowned_objects_modified") == 0
        and lifecycle.get("intent_states") == expected_states
        and lifecycle.get("recovery_intent_states") == expected_recovery_states
        and lifecycle_roles == {**expected_states, **expected_recovery_states}
        and len(lifecycle_roles) == 4
        and lifecycle.get("secret_values_included") is False
        and baseline.get("schema_version") == 1
        and baseline.get("baseline_id") == PRESERVED_PAPER_VALIDATION_BASELINE_ID
        and isinstance(validated_execution, Mapping)
        and validated_execution.get("validation_run_id")
        == PRESERVED_PAPER_VALIDATION_RUN_ID
        and validated_execution.get("paper_execution_path") == "VALIDATED"
        and validated_execution.get("terminal_intents") == 4
        and validated_execution.get("zero_submit_recovery_intents") == 1
        and validated_execution.get("flat") is True
        and validated_execution.get("unowned_objects_modified") == 0
        and baseline.get("strategy_specification_sha256")
        == "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac"
        and baseline.get("risk_policy_sha256")
        == "0c2f0bb167ac63b9d6deb776eaaf6181fb2c78402cb1f944b78f23ce16ef0e59"
        and baseline.get("secret_values_included") is False
    )
    if not fixed_truth:
        raise CliBlocked(
            "PRESERVED_VALIDATION_EVIDENCE_INVALID",
            "the pinned preserved-validation facts do not match the approved run",
        )
    return {
        "documents": documents,
        "artifact_hashes": observed_hashes,
        "artifact_bundle_sha256": _canonical_sha256(observed_hashes),
    }


def _verify_preserved_validation_local_truth(
    store: object,
    lifecycle: Mapping[str, object],
) -> str:
    """Match the exact preserved intents to the private local ledger."""

    from .domain import TERMINAL_ORDER_STATES

    binding = store.get_account_binding()
    intents = tuple(store.list_intents(run_id=PRESERVED_PAPER_VALIDATION_RUN_ID))
    expected_evidence = lifecycle.get("intent_evidence")
    if (
        binding is None
        or not binding.dedicated
        or binding.account_hash != lifecycle.get("account_hash")
        or not isinstance(expected_evidence, list)
        or len(expected_evidence) != 4
        or len(intents) != 4
    ):
        raise CliBlocked(
            "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
            "the dedicated local preserved-validation ledger does not match",
        )
    expected_by_role = {
        str(item.get("role")): item
        for item in expected_evidence
        if isinstance(item, Mapping)
    }
    if len(expected_by_role) != 4:
        raise CliBlocked(
            "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
            "the pinned preserved-validation intent roles are invalid",
        )
    actual_by_role: dict[str, dict[str, object]] = {}
    for stored in intents:
        roles = tuple(
            reason
            for reason in stored.candidate.reason_codes
            if reason in {"nonmarketable_probe", "fillable_entry", "owned_exit"}
        )
        if len(roles) != 1:
            raise CliBlocked(
                "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                "the local preserved-validation intent roles are invalid",
            )
        role = roles[0]
        if (
            role == "owned_exit"
            and stored.state.value == "rejected"
            and stored.submission_attempts == 0
            and stored.broker_order_id is None
            and stored.last_error_code == "broker_confirmed_never_submitted"
        ):
            role = "owned_exit_zero_submit"
        if role in actual_by_role:
            raise CliBlocked(
                "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                "the local preserved-validation intent roles are invalid",
            )
        intent = stored.intent
        broker_identity_sha256 = (
            None
            if stored.broker_order_id is None
            else hashlib.sha256(stored.broker_order_id.encode("utf-8")).hexdigest()
        )
        actual = {
            "intent_id": intent.intent_id,
            "client_order_id": intent.client_order_id,
            "symbol": intent.symbol,
            "side": intent.side.value,
            "purpose": intent.purpose.value,
            "order_type": intent.order_type.value,
            "quantity": None if intent.quantity is None else format(intent.quantity, "f"),
            "notional": None if intent.notional is None else format(intent.notional, "f"),
            "terminal_state": stored.state.value,
            "broker_order_identity_sha256": broker_identity_sha256,
        }
        if role == "owned_exit_zero_submit":
            actual["submission_attempts"] = stored.submission_attempts
            actual["broker_order_confirmed_absent"] = (
                stored.last_error_code == "broker_confirmed_never_submitted"
            )
        actual_by_role[role] = actual
    if set(actual_by_role) != set(expected_by_role):
        raise CliBlocked(
            "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
            "the local preserved-validation intent set is incomplete",
        )
    for role, actual in actual_by_role.items():
        expected = expected_by_role[role]
        broker_identity = expected.get("broker_order_identity")
        zero_submit = role == "owned_exit_zero_submit"
        if zero_submit:
            if (
                broker_identity is not None
                or expected.get("submission_attempts") != 0
                or expected.get("broker_order_confirmed_absent") is not True
            ):
                raise CliBlocked(
                    "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                    "the zero-submit broker-absence proof is invalid",
                )
            broker_identity_sha256 = None
        elif not isinstance(broker_identity, Mapping):
            raise CliBlocked(
                "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                "the preserved broker identity proof is invalid",
            )
        else:
            broker_identity_sha256 = broker_identity.get("sha256")
            if (
                not isinstance(broker_identity_sha256, str)
                or re.fullmatch(r"[0-9a-f]{64}", broker_identity_sha256) is None
            ):
                raise CliBlocked(
                    "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                    "the preserved broker identity proof is invalid",
                )
        expected_values = {
            "intent_id": expected.get("intent_id"),
            "client_order_id": expected.get("client_order_id"),
            "symbol": expected.get("symbol"),
            "side": expected.get("side"),
            "purpose": expected.get("purpose"),
            "order_type": expected.get("order_type"),
            "quantity": expected.get("quantity"),
            "notional": expected.get("notional"),
            "terminal_state": expected.get("terminal_state"),
            "broker_order_identity_sha256": broker_identity_sha256,
        }
        if zero_submit:
            expected_values["submission_attempts"] = 0
            expected_values["broker_order_confirmed_absent"] = True
        if actual != expected_values:
            raise CliBlocked(
                "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                "a local preserved-validation intent differs from pinned evidence",
            )
    unresolved = [item for item in intents if item.state not in TERMINAL_ORDER_STATES]
    validated_events = tuple(
        event
        for event in store.audit_events("paper_execution_path_validated")
        if event.run_id == PRESERVED_PAPER_VALIDATION_RUN_ID
    )
    if (
        unresolved
        or store.owned_quantity(PRESERVED_PAPER_VALIDATION_RUN_ID, "SPY") != 0
        or store.freeze_reason is not None
        or not store.integrity_check()
        or not validated_events
    ):
        raise CliBlocked(
            "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
            "the local preserved-validation reconciliation is not terminal and flat",
        )
    return _canonical_sha256(
        {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "account_hash": binding.account_hash,
            "intent_evidence": actual_by_role,
            "terminal_intent_count": len(intents),
            "owned_position_quantity": "0",
            "freeze_reason": None,
            "validated_event_sha256": _canonical_sha256(
                {
                    "event_id": validated_events[-1].event_id,
                    "event_type": validated_events[-1].event_type,
                    "run_id": validated_events[-1].run_id,
                    "occurred_at_utc": validated_events[-1].occurred_at_utc,
                    "details": validated_events[-1].details,
                }
            ),
        }
    )


def _verify_render_preserved_validation_state(
    store: object,
    lifecycle: Mapping[str, object],
    *,
    artifact_bundle_sha256: str,
) -> str:
    """Bind sealed lifecycle evidence to a clean, isolated Render ledger.

    Render intentionally starts from a fresh persistent disk, so it cannot and
    must not inherit the private broker identifiers stored by the historical
    Windows validation run.  Current broker truth is proved separately by the
    immediately preceding GET-only autonomy preflight.
    """

    from .domain import TERMINAL_ORDER_STATES

    binding = store.get_account_binding()
    preserved_intents = tuple(
        store.list_intents(run_id=PRESERVED_PAPER_VALIDATION_RUN_ID)
    )
    all_intents = tuple(store.list_intents())
    unresolved = tuple(
        item for item in all_intents if item.state not in TERMINAL_ORDER_STATES
    )
    account_hash = lifecycle.get("account_hash")
    if (
        binding is None
        or not binding.dedicated
        or not isinstance(account_hash, str)
        or not secrets.compare_digest(binding.account_hash, account_hash)
        or _SHA256.fullmatch(artifact_bundle_sha256) is None
        or preserved_intents
        or unresolved
        or store.freeze_reason is not None
        or not store.integrity_check()
    ):
        raise CliBlocked(
            "PRESERVED_VALIDATION_RENDER_STATE_INVALID",
            "the isolated Render ledger does not match the preserved-validation boundary",
        )
    return _canonical_sha256(
        {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "account_hash": binding.account_hash,
            "artifact_bundle_sha256": artifact_bundle_sha256,
            "legacy_validation_intent_count": 0,
            "unresolved_intent_count": 0,
            "freeze_reason": None,
            "database_integrity": "PASSED",
            "fresh_get_only_preflight_required": True,
            "broker_identifiers_migrated": False,
        }
    )


def _command_verify_preserved_validation(args: argparse.Namespace) -> int:
    from .config import PAPER_TRADING_HOST
    from .render_host_contract import (
        RenderHostContractError,
        is_render_background_worker,
        require_render_runtime_contract,
    )
    from .storage import CoreStore

    bundle = _load_pinned_preserved_validation_artifacts()
    documents = bundle["documents"]
    lifecycle = documents[PRESERVED_PAPER_LIFECYCLE_PATH]
    database = Path(args.state_root).resolve() / "core.sqlite3"
    if database.is_symlink() or not database.is_file():
        raise CliBlocked(
            "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
            "the private local execution ledger is unavailable",
        )
    render_runtime = is_render_background_worker()
    if render_runtime:
        try:
            require_render_runtime_contract(Path(args.state_root).resolve())
        except RenderHostContractError:
            raise CliBlocked(
                "PRESERVED_VALIDATION_RENDER_HOST_INVALID",
                "the preserved-validation Render host contract did not verify",
            ) from None
    with CoreStore(database) as store:
        preserved_intents = tuple(
            store.list_intents(run_id=PRESERVED_PAPER_VALIDATION_RUN_ID)
        )
        if render_runtime and not preserved_intents:
            local_truth_sha256 = _verify_render_preserved_validation_state(
                store,
                lifecycle,
                artifact_bundle_sha256=str(bundle["artifact_bundle_sha256"]),
            )
            verification_scope = "RENDER_ISOLATED_STATE_WITH_FRESH_GET_ONLY_PREFLIGHT"
        else:
            local_truth_sha256 = _verify_preserved_validation_local_truth(store, lifecycle)
            verification_scope = "LEGACY_PRIVATE_VALIDATION_LEDGER"
    _emit(
        {
            "schema_version": 1,
            "status": "PRESERVED_PAPER_EXECUTION_PATH_VERIFIED",
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "paper_host": PAPER_TRADING_HOST,
            "artifact_count": len(_PRESERVED_PAPER_VALIDATION_ARTIFACTS),
            "artifact_bundle_sha256": bundle["artifact_bundle_sha256"],
            "local_truth_sha256": local_truth_sha256,
            "verification_scope": verification_scope,
            "intent_states": lifecycle["intent_states"],
            "flat": True,
            "owned_open_orders": 0,
            "owned_position_quantity": "0",
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "fresh_broker_reconciliation_required": True,
            "broker_clients_created": 0,
            "broker_mutations": 0,
            "orders_submitted": 0,
            "secret_values_included": False,
        }
    )
    return 0


def _gate(name: str, passed: bool, reason_code: str) -> dict[str, object]:
    return {"gate": name, "passed": bool(passed), "reason_code": reason_code}


def _preflight_quote_timestamp_is_fresh(
    observed_at_utc: datetime,
    event_at_utc: datetime,
    *,
    max_age: timedelta,
    max_future_skew: timedelta,
) -> bool:
    if max_age < timedelta(0) or max_future_skew < timedelta(0):
        raise ValueError("quote freshness bounds cannot be negative")
    apparent_age = observed_at_utc - event_at_utc
    return -max_future_skew <= apparent_age <= max_age


def _command_preflight(args: argparse.Namespace) -> int:
    api_key, secret_key, risk_capital_ceiling = (
        _require_rotated_credentials_and_risk_ceiling(Path(args.env_file))
    )
    from zoneinfo import ZoneInfo

    from .autonomy import STRATEGY_ID
    from .autonomy_runtime import (
        TrustedRuntimeError,
        _derive_live_endpoint_reachability_from_local_config,
        load_frozen_strategy_manifest_binding,
    )
    from .broker import AlpacaPaperPreflightClient, BrokerError
    from .config import PAPER_SYMBOL_UNIVERSE, PAPER_TRADING_HOST
    from .domain import TERMINAL_ORDER_STATES
    from .market_data_adapter import (
        AlpacaMarketDataRest,
        AlpacaOfficialCalendarRest,
        MAX_PROVIDER_CLOCK_SKEW,
        MarketDataAdapterError,
    )
    from .paper_streams import (
        AlpacaIexStreamHealthProbe,
        AlpacaPaperTradeUpdatesObserver,
        PaperStreamError,
    )
    from .percent_equity_risk import paper_canary_policy
    from .production_risk import (
        ProductionPaperRiskSnapshotSource,
        ProductionRiskError,
    )
    from .reconciliation import Reconciler
    from .storage import CoreStore, SQLiteLease

    production_proof_required = args.profile in {"canary", "bounded"}
    manifest_binding = None
    canary_policy = None
    live_endpoint_reachable = None
    if production_proof_required:
        try:
            manifest_binding = load_frozen_strategy_manifest_binding(
                repository_root=REPOSITORY_ROOT
            )
            canary_policy = paper_canary_policy()
            live_endpoint_reachable = (
                _derive_live_endpoint_reachability_from_local_config()
            )
        except TrustedRuntimeError:
            raise CliBlocked(
                "PAPER_CANARY_LOCAL_PROOF_INVALID",
                "the frozen strategy or paper-only runtime proof did not verify",
            ) from None
    state_root = Path(args.state_root).resolve()
    database = _runtime_store_path(state_root)
    gates: list[dict[str, object]] = []
    with CoreStore(database) as store:
        binding = store.get_account_binding()
        gates.append(
            _gate(
                "account_enrolled",
                binding is not None,
                "ACCOUNT_BINDING_PRESENT" if binding is not None else "ACCOUNT_NOT_ENROLLED",
            )
        )
        if binding is None:
            _emit(
                {
                    "status": "BLOCKED_SAFELY",
                    "run_label": f"alpaca_paper_{args.profile}",
                    "gates": gates,
                    "orders_submitted": 0,
                }
            )
            return EXIT_BLOCKED

        risk_snapshot = None
        try:
            client = AlpacaPaperPreflightClient(api_key=api_key, secret_key=secret_key)
            account = client.get_account()
            clock = client.get_clock()
            assets = {
                symbol: client.get_asset(symbol) for symbol in PAPER_SYMBOL_UNIVERSE
            }
            open_orders = client.list_open_orders()
            positions = client.list_positions()
            from .swing_ownership import (
                SwingOwnershipError,
                non_swing_position_quantities,
            )

            try:
                non_swing_positions = non_swing_position_quantities(
                    store=store,
                    broker_positions=positions,
                )
                swing_ownership_valid = True
            except SwingOwnershipError:
                non_swing_positions = {"UNKNOWN": Decimal("1")}
                swing_ownership_valid = False
            market_data = AlpacaMarketDataRest(api_key=api_key, secret_key=secret_key)
            session_date = clock.timestamp_utc.astimezone(
                ZoneInfo("America/New_York")
            ).date()
            calendar = AlpacaOfficialCalendarRest(
                api_key=api_key,
                secret_key=secret_key,
            ).calendar(session_date, session_date)
            official_session = calendar.session_for_timestamp(clock.timestamp_utc)
            official_open = bool(
                official_session is not None
                and official_session.contains(clock.timestamp_utc)
            )
            iex_stream = AlpacaIexStreamHealthProbe(
                api_key,
                secret_key,
                symbols=PAPER_SYMBOL_UNIVERSE,
            ).probe(ttl_seconds=args.stream_ttl_seconds, max_reconnects=2)
            trade_stream = AlpacaPaperTradeUpdatesObserver(
                api_key,
                secret_key,
            ).observe(ttl_seconds=args.stream_ttl_seconds, max_reconnects=2)
            lease = SQLiteLease(store, owner_id=f"preflight-{os.getpid()}")
            lease_available = lease.acquire()
            try:
                reconciler = Reconciler(store=store, broker=client)
                if lease_available:
                    reconciliation = reconciler.clear_freeze_after_verified_match(
                        run_id=f"preflight_{args.profile}_{args.symbol.lower()}",
                        expected_account_id=binding.account_id,
                        dedicated_account=bool(binding.dedicated),
                    )
                else:
                    prior_freeze_reason = store.freeze_reason
                    reconciliation = reconciler.startup_reconcile(
                        run_id=f"preflight_{args.profile}_{args.symbol.lower()}",
                        expected_account_id=binding.account_id,
                        dedicated_account=bool(binding.dedicated),
                    )
                    if (
                        prior_freeze_reason is not None
                        and store.freeze_reason != prior_freeze_reason
                    ):
                        store.freeze(prior_freeze_reason)
            finally:
                if lease_available:
                    lease.release()
            # Both bounded stream probes may consume their full observation
            # windows.  Fetch the REST quote afterward so the unchanged
            # five-second freshness gate measures current provider evidence.
            quote = market_data.latest_quote(args.symbol, feed="iex")
            if (
                production_proof_required
                and binding.dedicated
                and official_open
                and official_session is not None
                and canary_policy is not None
            ):
                risk_snapshot = ProductionPaperRiskSnapshotSource(
                    read_client=client,
                    store=store,
                    state_root=state_root,
                    paper_risk_capital_ceiling=risk_capital_ceiling,
                ).capture_and_persist_startup(official_session, canary_policy)
        except (BrokerError, MarketDataAdapterError, PaperStreamError) as exc:
            raise CliBlocked(
                "PAPER_READ_ONLY_PREFLIGHT_FAILED",
                f"a sanitized read-only paper integration check failed ({type(exc).__name__})",
            ) from None
        except ProductionRiskError as exc:
            raise CliBlocked(
                "PAPER_CANARY_RISK_SNAPSHOT_INVALID",
                f"the current paper risk snapshot failed closed ({type(exc).__name__})",
            ) from None

        asset = assets[args.symbol]
        unresolved = [
            stored
            for stored in store.list_intents()
            if stored.state not in TERMINAL_ORDER_STATES
        ]
        dedicated_required = args.profile in {"canary", "bounded"}
        risk_snapshot_valid = bool(
            risk_snapshot is not None
            and canary_policy is not None
            and risk_snapshot.policy.policy_sha256 == canary_policy.policy_sha256
            and risk_snapshot.account_reconciled
            and risk_snapshot.broker_state_consistent
            and not risk_snapshot.trading_blocked
            and not risk_snapshot.account_blocked
            and risk_snapshot.paper_risk_capital_ceiling == risk_capital_ceiling
            and re.fullmatch(r"[0-9a-f]{64}", risk_snapshot.snapshot_sha256)
            is not None
        )

        observed_now = datetime.now(UTC)
        all_assets_active = all(
            item.status.lower() == "active" for item in assets.values()
        )
        all_assets_tradable = all(item.tradable for item in assets.values())
        all_assets_fractionable = all(item.fractionable for item in assets.values())
        all_assets_unleveraged_etfs = all(
            item.asset_class == "us_equity" and item.is_etf and not item.is_leveraged
            for item in assets.values()
        )

        gates.extend(
            (
                _gate("exact_paper_host", client.trading_host == PAPER_TRADING_HOST, "EXACT_PAPER_HOST"),
                _gate("account_match", account.account_id == binding.account_id, "ACCOUNT_BINDING_MATCH"),
                _gate("account_active", account.status.upper() == "ACTIVE", "ACCOUNT_ACTIVE"),
                _gate(
                    "dedicated_account",
                    binding.dedicated or not dedicated_required,
                    "DEDICATED_ACCOUNT_PROOF",
                ),
                _gate(
                    "account_flat",
                    swing_ownership_valid and not non_swing_positions,
                    "ACCOUNT_FLAT_EXCLUDING_SWING_OWNERSHIP",
                ),
                _gate("no_open_orders", len(open_orders) == 0, "NO_OPEN_ORDERS"),
                _gate("market_open", clock.is_open, "BROKER_CLOCK_OPEN"),
                _gate("paper_symbol_allowlisted", args.symbol in PAPER_SYMBOL_UNIVERSE, "FIXED_ETF_UNIVERSE"),
                _gate("all_assets_active", all_assets_active, "ALL_FOUR_ASSETS_ACTIVE"),
                _gate("all_assets_tradable", all_assets_tradable, "ALL_FOUR_ASSETS_TRADABLE"),
                _gate("all_assets_fractionable", all_assets_fractionable, "ALL_FOUR_ASSETS_FRACTIONABLE"),
                _gate("all_assets_are_unleveraged_etfs", all_assets_unleveraged_etfs, "ALL_FOUR_UNLEVERAGED_ETFS"),
                _gate("selected_asset_active", asset.status.lower() == "active", "ASSET_ACTIVE"),
                _gate("selected_asset_tradable", asset.tradable, "ASSET_TRADABLE"),
                _gate("selected_asset_fractionable", asset.fractionable, "ASSET_FRACTIONABLE"),
                _gate("selected_asset_is_unleveraged_etf", asset.is_etf and not asset.is_leveraged, "UNLEVERAGED_ETF"),
                _gate("writer_lease_available", lease_available, "SINGLE_WRITER_AVAILABLE"),
                _gate("store_not_frozen", not store.is_frozen, "KILL_SWITCH_CLEAR"),
                _gate("database_integrity", store.integrity_check(), "SQLITE_INTEGRITY_OK"),
                _gate("local_reconciliation_clear", not unresolved, "NO_UNRESOLVED_LOCAL_INTENTS"),
                _gate("official_calendar_open", official_open, "OFFICIAL_CALENDAR_OPEN"),
                _gate("official_calendar_agreement", official_open == clock.is_open, "OFFICIAL_CALENDAR_CLOCK_AGREE"),
                _gate(
                    "iex_rest_quote_fresh",
                    _preflight_quote_timestamp_is_fresh(
                        observed_now,
                        quote.event_at,
                        max_age=timedelta(seconds=5),
                        max_future_skew=MAX_PROVIDER_CLOCK_SKEW,
                    ),
                    "IEX_QUOTE_FRESH",
                ),
                _gate("iex_stream_health", iex_stream.healthy and bool(iex_stream.heartbeats), "IEX_STREAM_HEALTHY"),
                _gate("trade_update_stream_health", trade_stream.healthy, "PAPER_TRADE_UPDATES_HEALTHY"),
                _gate("stream_reconnect_bounds", iex_stream.reconnects <= 2 and trade_stream.reconnects <= 2, "STREAM_RECONNECT_BOUNDS"),
                _gate("rest_reconciliation", reconciliation.ok, "REST_RECONCILIATION_CLEAR"),
            )
        )
        if production_proof_required:
            gates.extend(
                (
                    _gate(
                        "strategy_v1_manifest",
                        manifest_binding is not None,
                        "FROZEN_STRATEGY_V1_CONTENT_VERIFIED",
                    ),
                    _gate(
                        "paper_canary_risk_policy",
                        canary_policy is not None
                        and risk_snapshot is not None
                        and canary_policy.policy_sha256
                        == risk_snapshot.policy.policy_sha256,
                        "PAPER_CANARY_V8_POLICY_EXACT",
                    ),
                    _gate(
                        "risk_budget_snapshot",
                        risk_snapshot_valid,
                        "CURRENT_RECONCILED_RISK_BUDGET_SNAPSHOT",
                    ),
                    _gate(
                        "paper_risk_capital_ceiling",
                        risk_snapshot_valid,
                        "CAPITAL_CEILING_VALID_AND_DECREASE_ONLY_BOUND",
                    ),
                    _gate(
                        "live_endpoint_unreachable",
                        live_endpoint_reachable is False,
                        "LIVE_HOST_REJECTED_BY_RUNTIME_CONFIG",
                    ),
                )
            )
        passed = all(bool(item["passed"]) for item in gates)
        if passed:
            store.append_audit(
                "paper_read_only_preflight_passed",
                None,
                {
                    "profile": args.profile,
                    "symbol": args.symbol,
                    "account_hash": binding.account_hash,
                    "paper_host": PAPER_TRADING_HOST,
                    "calendar_checksum": calendar.checksum,
                    "iex_endpoint": iex_stream.endpoint,
                    "trade_updates_endpoint": trade_stream.endpoint,
                    "strategy_specification_sha256": (
                        None
                        if manifest_binding is None
                        else manifest_binding.specification_sha256
                    ),
                    "risk_policy_sha256": (
                        None if canary_policy is None else canary_policy.policy_sha256
                    ),
                    "risk_budget_snapshot_sha256": (
                        None if risk_snapshot is None else risk_snapshot.snapshot_sha256
                    ),
                    "orders_submitted": 0,
                },
                occurred_at_utc=datetime.now(UTC),
            )

    _emit(
        {
            "status": "PASSED" if passed else "BLOCKED_SAFELY",
            "run_label": f"alpaca_paper_{args.profile}",
            "profile": args.profile,
            "symbol": args.symbol,
            "paper_host": PAPER_TRADING_HOST,
            "account_suffix": binding.safe_suffix,
            "account_hash": binding.account_hash,
            "gates": gates,
            "calendar_checksum": calendar.checksum,
            "iex_stream": {
                "endpoint": iex_stream.endpoint,
                "feed": iex_stream.feed,
                "connection_attempts": iex_stream.connection_attempts,
                "reconnects": iex_stream.reconnects,
                "heartbeat_count": len(iex_stream.heartbeats),
            },
            "trade_updates_stream": {
                "endpoint": trade_stream.endpoint,
                "connection_attempts": trade_stream.connection_attempts,
                "reconnects": trade_stream.reconnects,
                "event_count": len(trade_stream.events),
            },
            "rest_reconciliation_reason_codes": reconciliation.reason_codes,
            "strategy_id": STRATEGY_ID,
            "strategy_specification": (
                "FROZEN_V1" if manifest_binding is not None else None
            ),
            "strategy_specification_sha256": (
                None
                if manifest_binding is None
                else manifest_binding.specification_sha256
            ),
            "strategy_manifest_byte_sha256": (
                None
                if manifest_binding is None
                else manifest_binding.manifest_byte_sha256
            ),
            "active_risk_stage": (
                None if canary_policy is None else canary_policy.stage.value
            ),
            "risk_policy_sha256": (
                None if canary_policy is None else canary_policy.policy_sha256
            ),
            "risk_budget_snapshot_sha256": (
                None if risk_snapshot is None else risk_snapshot.snapshot_sha256
            ),
            "risk_capital_ceiling_status": (
                None
                if not production_proof_required
                else (
                    "FULL_ACCOUNT_EQUITY"
                    if risk_capital_ceiling is None
                    else "FINITE_DECREASE_ONLY_BOUND"
                )
            ),
            "live_endpoint_reachable": live_endpoint_reachable,
            "fresh_broker_reconciliation": bool(
                reconciliation.ok
                and not open_orders
                and not positions
                and not unresolved
                and binding.dedicated
            ),
            "broker_clients_created": 1,
            "read_only_clients_created": 5,
            "orders_submitted": 0,
            "secret_values_included": False,
        }
    )
    return 0 if passed else EXIT_BLOCKED


def _recent_validation_preflight(
    store: object,
    *,
    account_hash: str,
    symbol: str,
    now_utc: datetime,
) -> Mapping[str, object]:
    events = store.audit_events("paper_read_only_preflight_passed")  # type: ignore[attr-defined]
    for event in reversed(events):
        age = now_utc - event.occurred_at_utc
        details = event.details
        if (
            timedelta(0) <= age <= timedelta(minutes=5)
            and details.get("profile") == "smoke"
            and details.get("symbol") == symbol
            and details.get("account_hash") == account_hash
            and details.get("paper_host") == "https://paper-api.alpaca.markets"
            and details.get("orders_submitted") == 0
        ):
            return {
                "event_id": event.event_id,
                "occurred_at_utc": event.occurred_at_utc,
                **details,
            }
    raise CliBlocked(
        "FRESH_PAPER_PREFLIGHT_REQUIRED",
        "run the passing smoke paper-preflight in a separate process immediately first",
    )


def _wait_for_provider_order_state(
    session: object,
    *,
    intent_id: str,
    target_states: frozenset[object],
    stream_updates: list[object],
    stream_condition: threading.Condition,
    stream_thread: threading.Thread,
    timeout_seconds: int,
) -> object:
    from .paper_execution_validation import ValidationBlocked

    deadline = time.monotonic() + timeout_seconds
    last_broker_order = None
    while time.monotonic() < deadline:
        if not stream_thread.is_alive():
            raise ValidationBlocked("paper trade_updates stream stopped during lifecycle")
        stored = session.store.get_intent(intent_id)
        if stored is None:
            raise ValidationBlocked("validation intent disappeared from durable storage")
        broker_order = session.broker.get_order_by_client_order_id(
            stored.intent.client_order_id
        )
        if broker_order is not None:
            last_broker_order = broker_order
            session.reconcile_intent(intent_id)
        stream_confirmed = any(
            update.broker_order.client_order_id == stored.intent.client_order_id
            and update.broker_order.state in target_states
            for update in stream_updates
        )
        refreshed = session.store.get_intent(intent_id)
        if (
            refreshed is not None
            and refreshed.state in target_states
            and last_broker_order is not None
            and last_broker_order.state in target_states
            and stream_confirmed
        ):
            return last_broker_order
        remaining = deadline - time.monotonic()
        if remaining > 0:
            with stream_condition:
                stream_condition.wait(timeout=min(0.25, remaining))
    raise ValidationBlocked("paper order did not reach the required stream and REST state")


def _attempt_owner_scoped_validation_cleanup(
    session: object,
    *,
    timeout_seconds: int,
) -> bool:
    """Best-effort exact-owner cleanup; never enumerates into account-wide mutation."""

    from .domain import OrderPurpose, OrderState, TERMINAL_ORDER_STATES

    for stored in session.store.list_intents(run_id=session.authority.run_id):
        if (
            stored.intent.purpose is OrderPurpose.ENTRY
            and stored.state not in TERMINAL_ORDER_STATES
        ):
            try:
                session.executor.cancel_owned_order(
                    stored.intent.client_order_id,
                    run_id=session.authority.run_id,
                )
            except Exception:
                pass

    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        for stored in session.store.list_intents(run_id=session.authority.run_id):
            try:
                session.reconcile_intent(stored.intent.intent_id)
            except Exception:
                pass
        owned = session.store.owned_quantity(
            session.authority.run_id,
            session.authority.symbol,
        )
        if owned <= 0:
            try:
                report = session.reconciler.startup_reconcile(
                    run_id=session.authority.run_id,
                    expected_account_id=session.account_id,
                    dedicated_account=True,
                )
                return report.ok and report.position_count == 0 and report.open_order_count == 0
            except Exception:
                return False
        existing_exit = next(
            (
                stored
                for stored in session.store.list_intents(run_id=session.authority.run_id)
                if stored.intent.purpose is OrderPurpose.EXIT
            ),
            None,
        )
        if existing_exit is None:
            try:
                session.submit_owned_exit()
            except Exception:
                return False
        elif existing_exit.state in {OrderState.REJECTED, OrderState.EXPIRED}:
            return False
        time.sleep(0.25)
    return False


def _owner_recovery_plan(
    store: object,
    broker: object,
    *,
    run_id: str,
    expected_account_id: str,
    dedicated_account: bool,
) -> Mapping[str, object]:
    """Prove one exact failed validation run owns the whole broker position.

    This helper performs no broker mutation.  It deliberately rejects every
    shape except the known validation sequence: canceled probe, filled entry,
    no exit yet, one matching long broker position, and no open orders.
    """

    from .config import PAPER_TRADING_HOST
    from .domain import (
        OrderPurpose,
        OrderSide,
        OrderState,
        OrderType,
        TERMINAL_ORDER_STATES,
        require_identifier,
    )
    from .paper_execution_validation import (
        MAX_VALIDATION_NOTIONAL,
        VALIDATION_MODEL_ID,
        VALIDATION_STRATEGY_ID,
        VALIDATION_STRATEGY_VERSION,
    )
    from .reconciliation import Reconciler

    selected_run = require_identifier(run_id, "run_id")

    def blocked(detail: str) -> None:
        raise CliBlocked(
            "OWNER_RECOVERY_PRECONDITION_FAILED",
            "exact owner-scoped paper recovery was refused: " + detail,
        )

    if not dedicated_account:
        blocked("the enrolled paper account is not dedicated")
    freeze_reason = getattr(store, "freeze_reason", None)
    if freeze_reason not in {
        "paper_validation_failed_safe",
        "dispatch_risk_rejected",
    }:
        blocked("the exact recoverable validation freeze is not active")
    if not store.integrity_check():
        blocked("the durable store integrity check did not pass")

    failures = store.audit_events("paper_validation_failed_safe")
    if (
        not failures
        or failures[-1].run_id != selected_run
        or failures[-1].details.get("owner_scoped_cleanup_flat") is not False
    ):
        blocked("the latest failed-safe audit does not identify this unflattened run")
    if not any(
        event.run_id == selected_run
        for event in store.audit_events("paper_execution_validation_session_started")
    ):
        blocked("the signed validation-session audit is missing")
    if any(
        event.run_id == selected_run
        for event in store.audit_events(
            "paper_validation_lifecycle_flat_pending_restart"
        )
    ):
        blocked("the run already has flat lifecycle evidence")

    intents = store.list_intents(run_id=selected_run)
    roles = {"nonmarketable_probe", "fillable_entry", "owned_exit"}
    by_role: dict[str, list[object]] = {role: [] for role in roles}
    for stored in intents:
        matched = roles.intersection(stored.candidate.reason_codes)
        if (
            len(matched) != 1
            or stored.intent.run_id != selected_run
            or stored.intent.strategy_id != VALIDATION_STRATEGY_ID
            or stored.intent.strategy_version != VALIDATION_STRATEGY_VERSION
            or stored.intent.model_id != VALIDATION_MODEL_ID
            or stored.candidate.strategy_id != VALIDATION_STRATEGY_ID
            or stored.candidate.strategy_version != VALIDATION_STRATEGY_VERSION
            or stored.candidate.model_id != VALIDATION_MODEL_ID
            or stored.candidate.source != "execution_validation"
        ):
            blocked("a durable intent is outside the fixed validation identity")
        role = next(iter(matched))
        by_role[role].append(stored)

    if (
        len(by_role["nonmarketable_probe"]) != 1
        or len(by_role["fillable_entry"]) != 1
    ):
        blocked("the run is not exactly a canceled probe followed by one filled entry")
    probe = by_role["nonmarketable_probe"][0]
    entry = by_role["fillable_entry"][0]
    if (
        probe.intent.side is not OrderSide.BUY
        or probe.intent.purpose is not OrderPurpose.ENTRY
        or probe.intent.order_type is not OrderType.LIMIT
        or probe.state is not OrderState.CANCELED
        or probe.submission_attempts != 1
        or probe.broker_order_id is None
        or store.recorded_fill_quantity(probe.intent.client_order_id) != 0
    ):
        blocked("the nonmarketable probe is not uniquely canceled and unfilled")
    if (
        entry.intent.side is not OrderSide.BUY
        or entry.intent.purpose is not OrderPurpose.ENTRY
        or entry.intent.order_type is not OrderType.MARKET
        or entry.intent.notional is None
        or entry.intent.notional > MAX_VALIDATION_NOTIONAL
        or entry.state is not OrderState.FILLED
        or entry.submission_attempts != 1
        or entry.broker_order_id is None
    ):
        blocked("the entry is not one bounded, filled validation order")

    exit_intents = by_role["owned_exit"]
    if len(exit_intents) > 3:
        blocked("too many zero-submit owner-recovery attempts exist")
    latest_exit = exit_intents[-1] if exit_intents else None
    for abandoned in exit_intents[:-1]:
        if not (
            abandoned.intent.side is OrderSide.SELL
            and abandoned.intent.purpose is OrderPurpose.EXIT
            and abandoned.intent.order_type is OrderType.MARKET
            and abandoned.intent.quantity is not None
            and abandoned.state is OrderState.REJECTED
            and abandoned.submission_attempts == 0
            and abandoned.broker_order_id is None
            and abandoned.last_error_code == "broker_confirmed_never_submitted"
            and abandoned.approval_snapshot.get("emergency_cleanup") is True
        ):
            blocked("an earlier owner-recovery exit is not a confirmed zero-submit attempt")
    if latest_exit is not None:
        if not (
            latest_exit.intent.side is OrderSide.SELL
            and latest_exit.intent.purpose is OrderPurpose.EXIT
            and latest_exit.intent.order_type is OrderType.MARKET
            and latest_exit.intent.quantity is not None
            and latest_exit.submission_attempts == 0
            and latest_exit.broker_order_id is None
            and latest_exit.approval_snapshot.get("emergency_cleanup") is True
        ):
            blocked("the latest owner-recovery exit is outside zero-submit bounds")
        if latest_exit.state is OrderState.PERSISTED:
            if freeze_reason != "dispatch_risk_rejected":
                blocked("a persisted recovery exit lacks the exact dispatch freeze")
            dispatch_blocks = [
                event
                for event in store.audit_events("dispatch_blocked")
                if event.run_id == selected_run
                and event.details.get("intent_id") == latest_exit.intent.intent_id
            ]
            recovery_failures = [
                event
                for event in store.audit_events(
                    "paper_validation_owner_recovery_failed_safe"
                )
                if event.run_id == selected_run
            ]
            if (
                not dispatch_blocks
                or dispatch_blocks[-1].details.get("reason")
                != "dispatch_risk_rejected"
                or tuple(dispatch_blocks[-1].details.get("reason_codes", ()))
                != ("quote_stale",)
                or not recovery_failures
                or recovery_failures[-1].details.get("error_type")
                != "ExecutionFrozen"
            ):
                blocked("the persisted recovery exit lacks exact stale-quote evidence")
            absence = Reconciler(store=store, broker=broker).reconcile_intent(
                latest_exit.intent.intent_id
            )
            if not absence.confirmed_absent:
                blocked("the persisted recovery exit is not broker-confirmed absent")
            try:
                store._terminalize_zero_submit_validation_intent(
                    latest_exit.intent.intent_id
                )
            except Exception:
                blocked("the broker-absent recovery exit could not be terminalized")
            store.append_audit(
                "paper_validation_owner_recovery_zero_submit_terminalized",
                selected_run,
                {
                    "intent_id": latest_exit.intent.intent_id,
                    "broker_order_confirmed_absent": True,
                    "submission_attempts": 0,
                    "unowned_objects_modified": 0,
                },
            )
        elif not (
            latest_exit.state is OrderState.REJECTED
            and latest_exit.last_error_code == "broker_confirmed_never_submitted"
        ):
            blocked("the latest owner-recovery exit is not safely retryable")

    if any(
        stored.state not in TERMINAL_ORDER_STATES for stored in store.list_intents()
    ):
        blocked("another durable order is nonterminal")

    symbol = entry.intent.symbol
    if probe.intent.symbol != symbol:
        blocked("probe and entry symbols differ")
    owned_quantity = store.owned_quantity(selected_run, symbol)
    entry_filled = store.recorded_fill_quantity(entry.intent.client_order_id)
    if owned_quantity <= 0 or entry_filled != owned_quantity:
        blocked("the filled entry does not equal the run-owned quantity")
    if any(
        stored.intent.quantity != owned_quantity
        or stored.approval_snapshot.get("emergency_cleanup") is not True
        for stored in exit_intents
    ):
        blocked("a recovery exit differs from the exact run-owned quantity")

    coordinates = {
        (stored.intent.run_id, stored.intent.symbol)
        for stored in store.list_intents()
    }
    nonzero_owners = {
        (owner_run, owned_symbol): store.owned_quantity(owner_run, owned_symbol)
        for owner_run, owned_symbol in coordinates
        if store.owned_quantity(owner_run, owned_symbol) != 0
    }
    if nonzero_owners != {(selected_run, symbol): owned_quantity}:
        blocked("another run has nonzero durable ownership")

    account = broker.get_account()
    open_orders = broker.list_open_orders()
    positions = broker.list_positions()
    if getattr(broker, "trading_host", None) != PAPER_TRADING_HOST:
        blocked("the broker is not fixed to the paper origin")
    if account.account_id != expected_account_id or account.status.upper() != "ACTIVE":
        blocked("broker account truth does not match the active enrollment")
    if open_orders:
        blocked("the broker has an open order")
    if (
        len(positions) != 1
        or positions[0].symbol != symbol
        or positions[0].quantity != owned_quantity
    ):
        blocked("the broker position does not exactly equal this run's ledger")

    reconciliation = Reconciler(store=store, broker=broker).startup_reconcile(
        run_id=selected_run,
        expected_account_id=expected_account_id,
        dedicated_account=True,
    )
    if (
        not reconciliation.ok
        or not reconciliation.account_matches
        or reconciliation.open_order_count != 0
        or reconciliation.position_count != 1
        or store.owned_quantity(selected_run, symbol) != owned_quantity
        or not store.integrity_check()
    ):
        blocked("fresh broker reconciliation did not preserve the exact ownership match")

    # Re-read after reconciliation; the executor will perform another broker
    # truth check immediately before its one exact SELL dispatch.
    if broker.list_open_orders():
        blocked("an order appeared during the recovery proof")
    refreshed_positions = broker.list_positions()
    if (
        len(refreshed_positions) != 1
        or refreshed_positions[0].symbol != symbol
        or refreshed_positions[0].quantity != owned_quantity
    ):
        blocked("the broker position changed during the recovery proof")

    return {
        "run_id": selected_run,
        "symbol": symbol,
        "owned_quantity": owned_quantity,
        "maximum_notional": entry.intent.notional,
        "entry_intent_id": entry.intent.intent_id,
        "owned_exit_retry_count": len(exit_intents),
        "failed_audit_event_id": failures[-1].event_id,
    }


def _run_paper_execution_recovery_after_rotation(
    args: argparse.Namespace,
    *,
    api_key: str,
    secret_key: str,
) -> Mapping[str, object]:
    """Flatten only the exact durable quantity owned by one failed validation run."""

    from .broker import (
        AlpacaPaperPreflightClient,
        BrokerError,
        create_armed_paper_broker,
    )
    from .config import PAPER_TRADING_HOST, RuntimeConfig
    from .domain import (
        OrderState,
        RiskProfileName,
        RuntimeMode,
        TERMINAL_ORDER_STATES,
        utc_now,
    )
    from .market_data_adapter import (
        AlpacaMarketDataRest,
        MAX_PROVIDER_CLOCK_SKEW,
        MarketDataAdapterError,
    )
    from .paper_execution_validation import (
        PaperExecutionValidationAuthority,
        PaperExecutionValidationSession,
        VALIDATION_CONFIRMATION,
        ValidationBlocked,
        ValidationDataUnavailable,
        ValidationQuote,
    )
    from .paper_streams import AlpacaPaperTradeUpdatesObserver
    from .safety import PaperArmToken, PaperSafetyGuard
    from .storage import CoreStore, SQLiteLease

    if args.confirm != OWNER_RECOVERY_CONFIRMATION:
        raise CliBlocked(
            "OWNER_RECOVERY_CONFIRMATION_REQUIRED",
            "the exact owner-recovery-only confirmation is required",
        )
    state_root = Path(args.state_root).resolve()
    database = _runtime_store_path(state_root)
    now = utc_now()
    process_nonce = "paper_owner_recovery_" + secrets.token_hex(12)
    signing_key = secrets.token_bytes(32)
    stream_connected = threading.Event()
    stream_stop = threading.Event()
    stream_condition = threading.Condition()
    stream_updates: list[object] = []
    stream_connections: list[object] = []
    stream_result: dict[str, object] = {}

    with CoreStore(database) as store:
        binding = store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise CliBlocked(
                "DEDICATED_PAPER_ACCOUNT_REQUIRED",
                "owner recovery requires the enrolled dedicated paper account",
            )
        try:
            read_client = AlpacaPaperPreflightClient(
                api_key=api_key,
                secret_key=secret_key,
            )
            plan = _owner_recovery_plan(
                store,
                read_client,
                run_id=args.run_id,
                expected_account_id=binding.account_id,
                dedicated_account=binding.dedicated,
            )
        except BrokerError:
            raise CliBlocked(
                "OWNER_RECOVERY_BROKER_READ_FAILED",
                "paper broker truth could not be established without mutation",
            ) from None

        symbol = str(plan["symbol"])
        owned_quantity = Decimal(str(plan["owned_quantity"]))
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            trading_host=PAPER_TRADING_HOST,
            feed="iex",
            allowlisted_symbols=(symbol,),
            expected_account_id=binding.account_id,
            dedicated_account=True,
            arm_ttl=timedelta(seconds=args.ttl_seconds),
            # Provider account/clock/asset/order/position reads are repeated
            # immediately before the exact-owner SELL.  Keep the source event
            # freshness check at five seconds above, while allowing a bounded
            # ten-second local observation-to-dispatch window for that
            # read-only verification latency.
            max_quote_age=timedelta(seconds=10),
        )
        guard = PaperSafetyGuard(config, store, process_nonce=process_nonce)
        lease = SQLiteLease(
            store,
            owner_id="owner_recovery_writer_" + secrets.token_hex(8),
        )
        if not lease.acquire():
            raise CliBlocked("WRITER_LEASE_UNAVAILABLE", "the single paper writer is busy")
        try:
            # This opaque object is deliberately not stored as a normal arm
            # capability.  The armed factory can construct a transport only
            # because the store is frozen and the exact run has durable owned
            # quantity; the executor then marks the SELL as emergency cleanup.
            cleanup_token = PaperArmToken(
                value=secrets.token_urlsafe(32),
                run_id=args.run_id,
                account_hash=binding.account_hash,
                profile=RiskProfileName.SMOKE,
                issued_at_utc=now,
                expires_at_utc=now + timedelta(seconds=args.ttl_seconds),
            )
            broker = create_armed_paper_broker(
                api_key=api_key,
                secret_key=secret_key,
                safety_guard=guard,
                lease=lease,
                arm_token=cleanup_token,
                credentials_rotated="true",
                timeout_seconds=10,
                render_recovery_only=True,
            )
            authority = PaperExecutionValidationAuthority.issue(
                signing_key=signing_key,
                # The public command has the narrower recovery-only operator
                # confirmation.  This internal session capability is needed
                # solely to reuse its exact-owner exit composition.
                explicit_confirmation=VALIDATION_CONFIRMATION,
                run_id=args.run_id,
                account_id=binding.account_id,
                symbol=symbol,
                max_notional=Decimal(str(plan["maximum_notional"])),
                ttl=timedelta(seconds=args.ttl_seconds),
                now_utc=now,
            )
            market_data = AlpacaMarketDataRest(api_key=api_key, secret_key=secret_key)

            class _RecoveryQuoteSource:
                def latest_quote(self, requested_symbol: str) -> ValidationQuote:
                    try:
                        quote = market_data.latest_quote(requested_symbol, feed="iex")
                    except MarketDataAdapterError as exc:
                        raise ValidationDataUnavailable(
                            "owner-recovery quote failed provider timestamp checks"
                        ) from exc
                    observed_at = datetime.now(UTC)
                    if not _preflight_quote_timestamp_is_fresh(
                        observed_at,
                        quote.event_at,
                        max_age=timedelta(seconds=5),
                        max_future_skew=MAX_PROVIDER_CLOCK_SKEW,
                    ):
                        raise ValidationDataUnavailable(
                            "owner-recovery quote is outside the freshness envelope"
                        )
                    return ValidationQuote(
                        symbol=quote.symbol,
                        bid=quote.bid,
                        ask=quote.ask,
                        observed_at_utc=observed_at,
                    )

            session = PaperExecutionValidationSession(
                config=config,
                store=store,
                broker=broker,
                lease=lease,
                safety_guard=guard,
                arm_token=cleanup_token,
                authority=authority,
                authority_signing_key=signing_key,
                account_id=binding.account_id,
                quote_source=_RecoveryQuoteSource(),
                session_instance_id="provider_recovery_" + secrets.token_hex(10),
            )

            def on_connected(connection: object) -> None:
                stream_connections.append(connection)
                stream_connected.set()

            def on_event(update: object) -> None:
                stored = store.get_intent_by_client_order_id(
                    update.broker_order.client_order_id
                )
                session.observe_trade_update(
                    "unknown_validation_intent"
                    if stored is None
                    else stored.intent.intent_id,
                    update.broker_order,
                )
                with stream_condition:
                    stream_updates.append(update)
                    stream_condition.notify_all()

            observer = AlpacaPaperTradeUpdatesObserver(
                api_key,
                secret_key,
                on_connected=on_connected,
                on_event=on_event,
                stop_requested=stream_stop,
            )

            def observe_stream() -> None:
                try:
                    stream_result["observation"] = observer.observe(
                        ttl_seconds=max(30, args.state_timeout_seconds + 10),
                        max_reconnects=2,
                    )
                except BaseException as exc:
                    stream_result["error_type"] = type(exc).__name__
                finally:
                    with stream_condition:
                        stream_condition.notify_all()

            stream_thread = threading.Thread(
                target=observe_stream,
                name="paper-validation-owner-recovery-updates",
                daemon=True,
            )
            stream_thread.start()
            if not stream_connected.wait(timeout=args.state_timeout_seconds):
                raise ValidationBlocked(
                    "paper trade_updates did not authenticate for owner recovery"
                )

            exit_result = session.submit_owned_exit()
            if exit_result.stored.intent.quantity != owned_quantity:
                raise ValidationBlocked("durable recovery exit quantity changed")
            _wait_for_provider_order_state(
                session,
                intent_id=exit_result.stored.intent.intent_id,
                target_states=frozenset({OrderState.FILLED}),
                stream_updates=stream_updates,
                stream_condition=stream_condition,
                stream_thread=stream_thread,
                timeout_seconds=args.state_timeout_seconds,
            )
            final_reconciliation = session.reconciler.startup_reconcile(
                run_id=args.run_id,
                expected_account_id=binding.account_id,
                dedicated_account=True,
            )
            if (
                not final_reconciliation.ok
                or final_reconciliation.open_order_count != 0
                or final_reconciliation.position_count != 0
                or broker.list_open_orders()
                or broker.list_positions()
                or store.owned_quantity(args.run_id, symbol) != 0
                or not store.integrity_check()
            ):
                raise ValidationBlocked("owner recovery did not finish exactly flat")

            stream_stop.set()
            stream_thread.join(timeout=5)
            observation = stream_result.get("observation")
            if (
                stream_thread.is_alive()
                or observation is None
                or not observation.healthy
                or not stream_connections
                or stream_result.get("error_type") is not None
            ):
                raise ValidationBlocked(
                    "owner-recovery trade_updates evidence did not terminate cleanly"
                )

            intents = store.list_intents(run_id=args.run_id)
            role_states: dict[str, str] = {}
            intent_evidence: list[Mapping[str, object]] = []
            for stored in intents:
                role = next(
                    reason
                    for reason in stored.candidate.reason_codes
                    if reason
                    in {"nonmarketable_probe", "fillable_entry", "owned_exit"}
                )
                role_states[role] = stored.state.value
                intent_evidence.append(
                    {
                        "role": role,
                        "intent_id": stored.intent.intent_id,
                        "client_order_id": stored.intent.client_order_id,
                        "broker_order_identity": None
                        if stored.broker_order_id is None
                        else {
                            "suffix": stored.broker_order_id[-4:],
                            "sha256": hashlib.sha256(
                                stored.broker_order_id.encode("utf-8")
                            ).hexdigest(),
                        },
                        "symbol": stored.intent.symbol,
                        "side": stored.intent.side.value,
                        "purpose": stored.intent.purpose.value,
                        "order_type": stored.intent.order_type.value,
                        "quantity": stored.intent.quantity,
                        "notional": stored.intent.notional,
                        "terminal_state": stored.state.value,
                    }
                )
            if (
                role_states
                != {
                    "nonmarketable_probe": OrderState.CANCELED.value,
                    "fillable_entry": OrderState.FILLED.value,
                    "owned_exit": OrderState.FILLED.value,
                }
                or any(stored.state not in TERMINAL_ORDER_STATES for stored in intents)
            ):
                raise ValidationBlocked("owner recovery lifecycle states are incomplete")

            completed_at = utc_now()
            preflight_events = store.audit_events("paper_read_only_preflight_passed")
            evidence = {
                "schema_version": 1,
                "status": "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
                "historical_paper_execution": "USER_CONFIRMED",
                "post_rebuild_paper_execution": "NOT_YET_REVALIDATED",
                "paper_execution_infrastructure": "RESTART_RECONCILIATION_PENDING",
                "adaptive_champion": "NO_TRADE",
                "strategy_edge": "NO_EDGE_CLAIM",
                "live_money_execution": "FORBIDDEN",
                "run_id": args.run_id,
                "recovery_of_failed_audit_event_id": plan["failed_audit_event_id"],
                "sanitized_command": (
                    "python -m alpaca_bot.cli --state-root runtime "
                    f"paper-validate-recover-owned --run-id {args.run_id} "
                    f"--ttl-seconds {args.ttl_seconds} --state-timeout-seconds "
                    f"{args.state_timeout_seconds} --confirm "
                    f"{OWNER_RECOVERY_CONFIRMATION} --env-file .env"
                ),
                "lifecycle_process_id": os.getpid(),
                "session_instance_id": session.session_instance_id,
                "paper_host": PAPER_TRADING_HOST,
                "account_hash": binding.account_hash,
                "account_suffix": binding.safe_suffix,
                "symbol": symbol,
                "maximum_notional": plan["maximum_notional"],
                "recovered_owned_quantity": owned_quantity,
                "intent_states": role_states,
                "intent_evidence": intent_evidence,
                "trade_update_event_ids": [
                    update.event_id for update in stream_updates
                ],
                "trade_update_connection_count": len(stream_connections),
                "rest_reconciliation_reason_codes": final_reconciliation.reason_codes,
                "flat": True,
                "owned_open_orders": 0,
                "owned_position_quantity": "0",
                "unowned_objects_modified": 0,
                "orders_submitted": 1,
                "restart_required": True,
                "preflight_event_id": None
                if not preflight_events
                else preflight_events[-1].event_id,
                "completed_at_utc": completed_at,
                "secret_values_included": False,
            }
            store.append_audit(
                "paper_validation_owner_recovery_flat",
                args.run_id,
                evidence,
                occurred_at_utc=completed_at,
            )
            store.append_audit(
                "paper_validation_lifecycle_flat_pending_restart",
                args.run_id,
                evidence,
                occurred_at_utc=completed_at,
            )
            report_path = _write_runtime_json(
                state_root,
                Path("paper-validation") / f"{args.run_id}-owner-recovery.json",
                evidence,
            )
            return {**evidence, "runtime_report": report_path}
        except Exception as exc:
            stream_stop.set()
            if "stream_thread" in locals():
                stream_thread.join(timeout=2)
            store.append_audit(
                "paper_validation_owner_recovery_failed_safe",
                args.run_id,
                {
                    "error_type": type(exc).__name__,
                    "exact_run_id": args.run_id,
                    "requested_quantity": owned_quantity,
                    "unowned_objects_modified": 0,
                },
                occurred_at_utc=utc_now(),
            )
            if isinstance(exc, CliBlocked):
                raise
            raise CliBlocked(
                "OWNER_RECOVERY_FAILED_SAFE",
                "the exact owner-scoped recovery stopped; reconcile its durable exit before retrying",
            ) from None
        finally:
            lease.release()


def _command_validate_recover_owned(args: argparse.Namespace) -> int:
    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    payload = _run_paper_execution_recovery_after_rotation(
        args,
        api_key=api_key,
        secret_key=secret_key,
    )
    _emit(payload)
    return 0


def _run_paper_execution_validation_after_rotation(
    args: argparse.Namespace,
    *,
    api_key: str,
    secret_key: str,
) -> Mapping[str, object]:
    from .broker import AlpacaPaperPreflightClient, create_armed_paper_broker
    from .config import PAPER_TRADING_HOST, RuntimeConfig
    from .domain import OrderState, RiskProfileName, RuntimeMode, utc_now
    from .market_data_adapter import (
        AlpacaMarketDataRest,
        MAX_PROVIDER_CLOCK_SKEW,
        MarketDataAdapterError,
    )
    from .paper_execution_validation import (
        PaperExecutionValidationAuthority,
        PaperExecutionValidationSession,
        VALIDATION_CONFIRMATION,
        ValidationBlocked,
        ValidationDataUnavailable,
        ValidationQuote,
    )
    from .paper_streams import AlpacaPaperTradeUpdatesObserver
    from .reconciliation import Reconciler
    from .safety import PaperSafetyGuard
    from .storage import CoreStore, SQLiteLease

    if args.confirm != VALIDATION_CONFIRMATION:
        raise CliBlocked(
            "PAPER_VALIDATION_CONFIRMATION_REQUIRED",
            "the exact execution-plumbing-only confirmation is required",
        )
    state_root = Path(args.state_root).resolve()
    database = _runtime_store_path(state_root)
    now = utc_now()
    run_id = "pval_" + now.strftime("%Y%m%dT%H%M%SZ_") + secrets.token_hex(6)
    process_nonce = "paper_validation_" + secrets.token_hex(12)
    signing_key = secrets.token_bytes(32)
    stream_connected = threading.Event()
    stream_stop = threading.Event()
    stream_condition = threading.Condition()
    stream_updates: list[object] = []
    stream_connections: list[object] = []
    stream_result: dict[str, object] = {}

    with CoreStore(database) as store:
        binding = store.get_account_binding()
        if binding is None:
            raise CliBlocked("ACCOUNT_NOT_ENROLLED", "enroll the paper account read-only first")
        if not binding.dedicated:
            raise CliBlocked(
                "DEDICATED_PAPER_ACCOUNT_REQUIRED",
                "execution-path validation requires a dedicated paper account",
            )
        preflight = _recent_validation_preflight(
            store,
            account_hash=binding.account_hash,
            symbol=args.symbol,
            now_utc=now,
        )
        read_client = AlpacaPaperPreflightClient(
            api_key=api_key,
            secret_key=secret_key,
        )
        account = read_client.get_account()
        if account.account_id != binding.account_id or account.status.upper() != "ACTIVE":
            raise CliBlocked(
                "PAPER_ACCOUNT_BINDING_MISMATCH",
                "current paper account truth does not match the dedicated enrollment",
            )
        startup = Reconciler(store=store, broker=read_client).startup_reconcile(
            run_id=run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        if (
            not startup.ok
            or startup.open_order_count != 0
            or startup.position_count != 0
            or not store.integrity_check()
        ):
            raise CliBlocked(
                "PAPER_VALIDATION_STARTUP_NOT_CLEAR",
                "paper account and durable state must be flat, reconciled, and integral",
            )
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            trading_host=PAPER_TRADING_HOST,
            feed="iex",
            allowlisted_symbols=(args.symbol,),
            expected_account_id=binding.account_id,
            dedicated_account=True,
            arm_ttl=timedelta(seconds=args.ttl_seconds),
        )
        guard = PaperSafetyGuard(
            config,
            store,
            process_nonce=process_nonce,
        )
        lease = SQLiteLease(store, owner_id="validation_writer_" + secrets.token_hex(8))
        if not lease.acquire():
            raise CliBlocked("WRITER_LEASE_UNAVAILABLE", "the single paper writer is busy")
        try:
            arm_token = guard.arm_tokens.issue(
                config,
                run_id=run_id,
                observed_account_id=binding.account_id,
                lease=lease,
                startup_reconciled=startup.ok,
                startup_flat=True,
                no_unexplained_orders=startup.ok,
            )
            broker = create_armed_paper_broker(
                api_key=api_key,
                secret_key=secret_key,
                safety_guard=guard,
                lease=lease,
                arm_token=arm_token,
                credentials_rotated="true",
                timeout_seconds=10,
            )
            authority = PaperExecutionValidationAuthority.issue(
                signing_key=signing_key,
                explicit_confirmation=args.confirm,
                run_id=run_id,
                account_id=binding.account_id,
                symbol=args.symbol,
                max_notional=args.max_notional,
                ttl=timedelta(seconds=args.ttl_seconds),
                now_utc=now,
            )
            market_data = AlpacaMarketDataRest(api_key=api_key, secret_key=secret_key)

            class _LiveValidationQuoteSource:
                def latest_quote(self, symbol: str) -> ValidationQuote:
                    try:
                        quote = market_data.latest_quote(symbol, feed="iex")
                    except MarketDataAdapterError as exc:
                        raise ValidationDataUnavailable(
                            "validation quote failed provider timestamp checks"
                        ) from exc
                    locally_observed_at = datetime.now(UTC)
                    if not _preflight_quote_timestamp_is_fresh(
                        locally_observed_at,
                        quote.event_at,
                        max_age=timedelta(seconds=5),
                        max_future_skew=MAX_PROVIDER_CLOCK_SKEW,
                    ):
                        raise ValidationDataUnavailable(
                            "validation quote is outside the freshness envelope"
                        )
                    return ValidationQuote(
                        symbol=quote.symbol,
                        bid=quote.bid,
                        ask=quote.ask,
                        # ValidationQuote records when this process knew the
                        # already-bounded provider quote.  The raw exchange
                        # timestamp remains unchanged on MarketQuote.
                        observed_at_utc=locally_observed_at,
                    )

            quote_source = _LiveValidationQuoteSource()
            session = PaperExecutionValidationSession(
                config=config,
                store=store,
                broker=broker,
                lease=lease,
                safety_guard=guard,
                arm_token=arm_token,
                authority=authority,
                authority_signing_key=signing_key,
                account_id=binding.account_id,
                quote_source=quote_source,
                session_instance_id="provider_session_" + secrets.token_hex(10),
            )
            session.preflight(require_flat=True)

            def on_connected(connection: object) -> None:
                if getattr(connection, "reconnect", False):
                    session.record_disconnect("trade_updates")
                stream_connections.append(connection)
                stream_connected.set()

            def on_event(update: object) -> None:
                stored = store.get_intent_by_client_order_id(
                    update.broker_order.client_order_id
                )
                session.observe_trade_update(
                    "unknown_validation_intent"
                    if stored is None
                    else stored.intent.intent_id,
                    update.broker_order,
                )
                with stream_condition:
                    stream_updates.append(update)
                    stream_condition.notify_all()

            observer = AlpacaPaperTradeUpdatesObserver(
                api_key,
                secret_key,
                on_connected=on_connected,
                on_event=on_event,
                stop_requested=stream_stop,
            )

            def observe_stream() -> None:
                try:
                    stream_result["observation"] = observer.observe(
                        ttl_seconds=60,
                        max_reconnects=2,
                    )
                except BaseException as exc:
                    stream_result["error_type"] = type(exc).__name__
                finally:
                    with stream_condition:
                        stream_condition.notify_all()

            stream_thread = threading.Thread(
                target=observe_stream,
                name="paper-validation-trade-updates",
                daemon=True,
            )
            stream_thread.start()
            if not stream_connected.wait(timeout=args.state_timeout_seconds):
                session.record_disconnect("trade_updates")
                raise ValidationBlocked("paper trade_updates did not authenticate in time")

            probe_quote = quote_source.latest_quote(args.symbol)
            probe_limit = (probe_quote.bid * Decimal("0.50")).quantize(
                Decimal("0.01"),
                rounding=ROUND_DOWN,
            )
            probe_budget = min(Decimal("5"), args.max_notional / Decimal("4"))
            probe_quantity = (probe_budget / probe_quote.ask).quantize(
                Decimal("0.000001"),
                rounding=ROUND_DOWN,
            )
            if probe_limit <= 0 or probe_quantity <= 0:
                raise ValidationBlocked("a bounded nonmarketable probe could not be sized")

            probe = session.submit_nonmarketable_probe(
                quantity=probe_quantity,
                limit_price=probe_limit,
            )
            _wait_for_provider_order_state(
                session,
                intent_id=probe.stored.intent.intent_id,
                target_states=frozenset({OrderState.ACCEPTED, OrderState.NEW}),
                stream_updates=stream_updates,
                stream_condition=stream_condition,
                stream_thread=stream_thread,
                timeout_seconds=args.state_timeout_seconds,
            )
            session.cancel_probe(probe.stored.intent.intent_id)
            _wait_for_provider_order_state(
                session,
                intent_id=probe.stored.intent.intent_id,
                target_states=frozenset({OrderState.CANCELED}),
                stream_updates=stream_updates,
                stream_condition=stream_condition,
                stream_thread=stream_thread,
                timeout_seconds=args.state_timeout_seconds,
            )

            entry = session.submit_fillable_entry(notional=args.max_notional)
            _wait_for_provider_order_state(
                session,
                intent_id=entry.stored.intent.intent_id,
                target_states=frozenset({OrderState.FILLED}),
                stream_updates=stream_updates,
                stream_condition=stream_condition,
                stream_thread=stream_thread,
                timeout_seconds=args.state_timeout_seconds,
            )
            exit_result = session.submit_owned_exit()
            _wait_for_provider_order_state(
                session,
                intent_id=exit_result.stored.intent.intent_id,
                target_states=frozenset({OrderState.FILLED}),
                stream_updates=stream_updates,
                stream_condition=stream_condition,
                stream_thread=stream_thread,
                timeout_seconds=args.state_timeout_seconds,
            )
            final_reconciliation = session.reconciler.startup_reconcile(
                run_id=run_id,
                expected_account_id=binding.account_id,
                dedicated_account=True,
            )
            if (
                not final_reconciliation.ok
                or final_reconciliation.open_order_count != 0
                or final_reconciliation.position_count != 0
                or store.owned_quantity(run_id, args.symbol) != 0
            ):
                raise ValidationBlocked("provider lifecycle did not finish flat and reconciled")

            stream_stop.set()
            stream_thread.join(timeout=5)
            observation = stream_result.get("observation")
            if (
                stream_thread.is_alive()
                or observation is None
                or not observation.healthy
                or not stream_connections
                or stream_result.get("error_type") is not None
            ):
                raise ValidationBlocked("paper trade_updates evidence did not terminate cleanly")

            intents = store.list_intents(run_id=run_id)
            lifecycle_states = {
                next(
                    reason
                    for reason in stored.candidate.reason_codes
                    if reason
                    in {"nonmarketable_probe", "fillable_entry", "owned_exit"}
                ): stored.state.value
                for stored in intents
            }
            intent_evidence = []
            for stored in intents:
                role = next(
                    reason
                    for reason in stored.candidate.reason_codes
                    if reason
                    in {"nonmarketable_probe", "fillable_entry", "owned_exit"}
                )
                broker_identity = (
                    None
                    if stored.broker_order_id is None
                    else {
                        "suffix": stored.broker_order_id[-4:],
                        "sha256": hashlib.sha256(
                            stored.broker_order_id.encode("utf-8")
                        ).hexdigest(),
                    }
                )
                intent_evidence.append(
                    {
                        "role": role,
                        "intent_id": stored.intent.intent_id,
                        "client_order_id": stored.intent.client_order_id,
                        "broker_order_identity": broker_identity,
                        "symbol": stored.intent.symbol,
                        "side": stored.intent.side.value,
                        "purpose": stored.intent.purpose.value,
                        "order_type": stored.intent.order_type.value,
                        "time_in_force": stored.intent.time_in_force.value,
                        "quantity": stored.intent.quantity,
                        "notional": stored.intent.notional,
                        "limit_price": stored.intent.limit_price,
                        "created_at_utc": stored.intent.created_at_utc,
                        "terminal_state": stored.state.value,
                        "transitions": [
                            {
                                "event_id": event["event_id"],
                                "from_state": event["from_state"],
                                "to_state": event["to_state"],
                                "source": event["source"],
                                "occurred_at_utc": event["occurred_at_utc"],
                            }
                            for event in store.order_events(stored.intent.intent_id)
                        ],
                    }
                )
            evidence = {
                "schema_version": 1,
                "status": "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
                "historical_paper_execution": "USER_CONFIRMED",
                "post_rebuild_paper_execution": "NOT_YET_REVALIDATED",
                "paper_execution_infrastructure": "RESTART_RECONCILIATION_PENDING",
                "adaptive_champion": "NO_TRADE",
                "strategy_edge": "NO_EDGE_CLAIM",
                "live_money_execution": "FORBIDDEN",
                "run_id": run_id,
                "sanitized_command": (
                    "python -m alpaca_bot.cli --state-root runtime "
                    "paper-validate-execution --symbol "
                    f"{args.symbol} --max-notional {args.max_notional} "
                    f"--ttl-seconds {args.ttl_seconds} --state-timeout-seconds "
                    f"{args.state_timeout_seconds} --confirm "
                    "PAPER_EXECUTION_PATH_VALIDATION_ONLY --env-file .env"
                ),
                "lifecycle_process_id": os.getpid(),
                "session_instance_id": session.session_instance_id,
                "paper_host": PAPER_TRADING_HOST,
                "account_hash": binding.account_hash,
                "account_suffix": binding.safe_suffix,
                "symbol": args.symbol,
                "maximum_notional": args.max_notional,
                "intent_states": lifecycle_states,
                "intent_evidence": intent_evidence,
                "trade_update_event_ids": [update.event_id for update in stream_updates],
                "trade_update_connection_count": len(stream_connections),
                "rest_reconciliation_reason_codes": final_reconciliation.reason_codes,
                "flat": True,
                "owned_open_orders": 0,
                "owned_position_quantity": "0",
                "unowned_objects_modified": 0,
                "orders_submitted": 3,
                "restart_required": True,
                "preflight_event_id": preflight["event_id"],
                "completed_at_utc": utc_now(),
                "secret_values_included": False,
            }
            store.append_audit(
                "paper_validation_lifecycle_flat_pending_restart",
                run_id,
                evidence,
                occurred_at_utc=utc_now(),
            )
            report_path = _write_runtime_json(
                state_root,
                Path("paper-validation") / f"{run_id}-lifecycle.json",
                evidence,
            )
            return {**evidence, "runtime_report": report_path}
        except Exception as exc:
            stream_stop.set()
            if "stream_thread" in locals():
                stream_thread.join(timeout=2)
            store.freeze("paper_validation_failed_safe", now_utc=utc_now())
            cleanup_flat = False
            if "session" in locals():
                cleanup_flat = _attempt_owner_scoped_validation_cleanup(
                    session,
                    timeout_seconds=args.state_timeout_seconds,
                )
            store.append_audit(
                "paper_validation_failed_safe",
                run_id,
                {
                    "error_type": type(exc).__name__,
                    "owner_scoped_cleanup_flat": cleanup_flat,
                    "unowned_objects_modified": 0,
                },
                occurred_at_utc=utc_now(),
            )
            if not cleanup_flat and store.list_intents(run_id=run_id):
                raise CliBlocked(
                    "UNABLE_TO_FLATTEN",
                    "validation failed and exact-owner cleanup could not prove the account flat",
                ) from None
            raise CliBlocked(
                "PAPER_VALIDATION_FAILED_SAFE",
                f"the controlled paper lifecycle stopped safely ({type(exc).__name__})",
            ) from None
        finally:
            if "arm_token" in locals():
                guard.arm_tokens.revoke(arm_token)
            lease.release()


def _command_validate_execution(args: argparse.Namespace) -> int:
    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    payload = _run_paper_execution_validation_after_rotation(
        args,
        api_key=api_key,
        secret_key=secret_key,
    )
    _emit(payload)
    return 0


def _clear_recovered_validation_freeze(
    store: object,
    *,
    completed_at_utc: datetime,
    run_id: str | None = None,
) -> tuple[str | None, bool]:
    """Clear only the failed lifecycle's exact freeze after restart proof."""

    prior_freeze_reason, freeze_updated_at_utc = store.freeze_state
    clearable_reason = prior_freeze_reason == "paper_validation_failed_safe"
    if prior_freeze_reason == "dispatch_risk_rejected" and run_id is not None:
        terminalized = [
            event
            for event in store.audit_events(
                "paper_validation_owner_recovery_zero_submit_terminalized"
            )
            if event.run_id == run_id
            and event.details.get("broker_order_confirmed_absent") is True
            and event.details.get("submission_attempts") == 0
            and event.details.get("unowned_objects_modified") == 0
        ]
        recovery_failures = [
            event
            for event in store.audit_events(
                "paper_validation_owner_recovery_failed_safe"
            )
            if event.run_id == run_id
            and event.details.get("error_type") == "ExecutionFrozen"
            and event.details.get("unowned_objects_modified") == 0
        ]
        blocked_intent_id = (
            None if not terminalized else terminalized[-1].details.get("intent_id")
        )
        dispatch_blocks = [
            event
            for event in store.audit_events("dispatch_blocked")
            if event.run_id == run_id
            and event.details.get("intent_id") == blocked_intent_id
            and event.details.get("reason") == "dispatch_risk_rejected"
            and tuple(event.details.get("reason_codes", ())) == ("quote_stale",)
        ]
        clearable_reason = bool(
            terminalized
            and recovery_failures
            and dispatch_blocks
            and dispatch_blocks[-1].occurred_at_utc == freeze_updated_at_utc
        )
    if not clearable_reason:
        return prior_freeze_reason, False
    cleared = store.unfreeze_if_state(
        prior_freeze_reason,
        freeze_updated_at_utc,
        "paper_execution_path_validated",
        now_utc=completed_at_utc,
    )
    if not cleared:
        raise CliBlocked(
            "PAPER_VALIDATION_FREEZE_CLEAR_FAILED",
            "the recovered validation freeze could not be cleared atomically",
        )
    return prior_freeze_reason, True


def _command_validate_restart(args: argparse.Namespace) -> int:
    api_key, secret_key = _require_rotated_credentials(Path(args.env_file))
    from .broker import AlpacaPaperPreflightClient, BrokerError
    from .config import PAPER_TRADING_HOST
    from .domain import OrderState, TERMINAL_ORDER_STATES, utc_now
    from .reconciliation import Reconciler
    from .storage import CoreStore

    state_root = Path(args.state_root).resolve()
    database = _runtime_store_path(state_root)
    with CoreStore(database) as store:
        binding = store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise CliBlocked(
                "DEDICATED_PAPER_ACCOUNT_REQUIRED",
                "restart reconciliation requires the enrolled dedicated paper account",
            )
        pending = [
            event
            for event in store.audit_events(
                "paper_validation_lifecycle_flat_pending_restart"
            )
            if event.run_id == args.run_id
        ]
        if not pending:
            raise CliBlocked(
                "PAPER_VALIDATION_RESTART_EVIDENCE_MISSING",
                "the completed provider lifecycle evidence is missing",
            )
        lifecycle = pending[-1]
        if lifecycle.details.get("lifecycle_process_id") == os.getpid():
            raise CliBlocked(
                "PROCESS_RESTART_REQUIRED",
                "restart reconciliation must run in a new application process",
            )
        try:
            client = AlpacaPaperPreflightClient(api_key=api_key, secret_key=secret_key)
            account = client.get_account()
            reconciliation = Reconciler(store=store, broker=client).startup_reconcile(
                run_id=args.run_id,
                expected_account_id=binding.account_id,
                dedicated_account=True,
            )
            open_orders = client.list_open_orders()
            positions = client.list_positions()
        except BrokerError:
            raise CliBlocked(
                "PAPER_RESTART_RECONCILIATION_FAILED",
                "the read-only paper broker restart check failed",
            ) from None
        intents = store.list_intents(run_id=args.run_id)
        role_states: dict[str, str] = {}
        for stored in intents:
            role = next(
                (
                    reason
                    for reason in stored.candidate.reason_codes
                    if reason in {"nonmarketable_probe", "fillable_entry", "owned_exit"}
                ),
                None,
            )
            if role is not None:
                role_states[role] = stored.state.value
        expected_states = {
            "nonmarketable_probe": OrderState.CANCELED.value,
            "fillable_entry": OrderState.FILLED.value,
            "owned_exit": OrderState.FILLED.value,
        }
        unresolved = [stored for stored in intents if stored.state not in TERMINAL_ORDER_STATES]
        validated = (
            client.trading_host == PAPER_TRADING_HOST
            and account.account_id == binding.account_id
            and account.status.upper() == "ACTIVE"
            and reconciliation.ok
            and reconciliation.open_order_count == 0
            and reconciliation.position_count == 0
            and not open_orders
            and not positions
            and not unresolved
            and role_states == expected_states
            and store.owned_quantity(args.run_id, str(lifecycle.details["symbol"])) == 0
            and store.integrity_check()
        )
        if not validated:
            raise CliBlocked(
                "PAPER_RESTART_RECONCILIATION_NOT_CLEAR",
                "restart did not prove a flat, terminal, owner-scoped lifecycle",
            )
        completed_at = utc_now()
        prior_freeze_reason, validation_freeze_cleared = (
            _clear_recovered_validation_freeze(
                store,
                completed_at_utc=completed_at,
                run_id=args.run_id,
            )
        )
        evidence = {
            "schema_version": 1,
            "status": "VALIDATED",
            "historical_paper_execution": "USER_CONFIRMED",
            "post_rebuild_paper_execution": "VALIDATED",
            "paper_execution_infrastructure": "OPERATIONAL",
            "adaptive_champion": "NO_TRADE",
            "strategy_edge": "NO_EDGE_CLAIM",
            "live_money_execution": "FORBIDDEN",
            "run_id": args.run_id,
            "sanitized_commands": [
                lifecycle.details.get("sanitized_command"),
                (
                    "python -m alpaca_bot.cli --state-root runtime "
                    f"paper-validate-restart --run-id {args.run_id} --env-file .env"
                ),
            ],
            "restart_process_id": os.getpid(),
            "prior_lifecycle_process_id": lifecycle.details["lifecycle_process_id"],
            "paper_host": PAPER_TRADING_HOST,
            "account_hash": binding.account_hash,
            "account_suffix": binding.safe_suffix,
            "symbol": lifecycle.details["symbol"],
            "maximum_notional": lifecycle.details["maximum_notional"],
            "intent_states": role_states,
            "intent_evidence": lifecycle.details.get("intent_evidence", []),
            "trade_update_event_ids": lifecycle.details.get(
                "trade_update_event_ids", []
            ),
            "trade_update_connection_count": lifecycle.details.get(
                "trade_update_connection_count", 0
            ),
            "preflight_event_id": lifecycle.details.get("preflight_event_id"),
            "provider_lifecycle_completed_at_utc": lifecycle.details.get(
                "completed_at_utc"
            ),
            "flat": True,
            "owned_open_orders": 0,
            "owned_position_quantity": "0",
            "unowned_objects_modified": 0,
            "prior_freeze_reason": prior_freeze_reason,
            "validation_freeze_cleared": validation_freeze_cleared,
            "current_freeze_reason": store.freeze_reason,
            "restart_reconciliation_reason_codes": reconciliation.reason_codes,
            "completed_at_utc": completed_at,
            "secret_values_included": False,
        }
        store.append_audit(
            "paper_execution_path_validated",
            args.run_id,
            evidence,
            occurred_at_utc=completed_at,
        )
        report_path = _write_runtime_json(
            state_root,
            Path("paper-validation") / f"{args.run_id}-restart.json",
            evidence,
        )
        markdown_path, json_path = _write_validated_paper_audit(evidence)
    _emit(
        {
            **evidence,
            "runtime_report": report_path,
            "audit_markdown": markdown_path,
            "audit_json": json_path,
        }
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="aab4", description=__doc__)
    parser.add_argument(
        "--state-root",
        default=str(DEFAULT_STATE_ROOT),
        help="local ignored runtime-state directory",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    status = subparsers.add_parser("status", help="show sanitized V4 status")
    status.set_defaults(handler=_command_status)

    static = subparsers.add_parser("static-check", help="run the production authority guard")
    static.set_defaults(handler=_command_static)

    replay = subparsers.add_parser("replay", help="run an offline deterministic fixture replay")
    replay.add_argument("--fixture", required=True)
    replay.add_argument("--verify-determinism", action="store_true")
    replay.set_defaults(handler=_command_replay)

    ladder = subparsers.add_parser(
        "ladder-evaluate",
        help="assemble durable session evidence and evaluate frozen Autonomy Ladder V1",
    )
    ladder.add_argument("--evidence-root", required=True)
    ladder.add_argument("--receipts-root")
    ladder.add_argument(
        "--evaluated-at",
        help=(
            "injected UTC evaluation clock; retries must reuse the exact value "
            "for byte-identical receipts"
        ),
    )
    ladder.add_argument("--dry-run", action="store_true")
    ladder.set_defaults(handler=_command_ladder_evaluate)

    research = subparsers.add_parser(
        "research", help="run one preregistered offline price/sentiment trial"
    )
    research_fixture = research.add_mutually_exclusive_group(required=True)
    research_fixture.add_argument("--fixture", action="append")
    research_fixture.add_argument("--fixture-manifest")
    research.add_argument("--cycle-id", required=True)
    research.add_argument("--trial-id", required=True)
    research.add_argument("--test-start", required=True)
    research.add_argument("--test-end", required=True)
    research.add_argument("--seed", type=int, default=17)
    research.add_argument("--sentiment-decisions")
    research.set_defaults(handler=_command_research)

    meta_dataset = subparsers.add_parser(
        "build-meta-dataset",
        help="finalize causal market-data outcomes into trainer-compatible JSONL",
    )
    dataset_fixture = meta_dataset.add_mutually_exclusive_group(required=True)
    dataset_fixture.add_argument("--fixture", action="append")
    dataset_fixture.add_argument("--fixture-manifest")
    meta_dataset.add_argument("--dataset-id", required=True)
    meta_dataset.add_argument(
        "--as-of",
        required=True,
        help="UTC evidence cutoff; every outcome must be mature by this instant",
    )
    meta_dataset.set_defaults(handler=_command_build_meta_dataset)

    meta = subparsers.add_parser(
        "train-meta", help="train one bounded offline ACCEPT/VETO/REDUCE/ABSTAIN overlay"
    )
    meta.add_argument("--observations", required=True)
    meta.add_argument("--cycle-id", required=True)
    meta.add_argument("--feature", action="append", required=True)
    meta.add_argument(
        "--as-of",
        required=True,
        help="UTC evidence cutoff; labels finalized later than this are rejected",
    )
    meta.set_defaults(handler=_command_train_meta)

    capture = subparsers.add_parser(
        "capture-history",
        help="capture one completed Alpaca session as an immutable replay fixture",
    )
    capture.add_argument("--date", required=True, type=_iso_session_date)
    capture.add_argument(
        "--symbol", choices=("SPY", "QQQ", "IWM", "DIA"), default="SPY"
    )
    capture.add_argument(
        "--feed",
        choices=("iex",),
        default="iex",
        help="IEX only; bounded quote capture is not advertised for SIP volume",
    )
    capture.add_argument("--scenario", choices=tuple(SCENARIOS), default="base")
    capture.add_argument("--seed", type=int, default=17)
    capture.add_argument(
        "--deadline-seconds", type=_capture_deadline_seconds, default=300
    )
    capture.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    capture.set_defaults(handler=_command_capture_history)

    shadow = subparsers.add_parser("shadow", help="run a no-order shadow workflow")
    shadow.add_argument("--fixture")
    shadow.add_argument("--symbol", choices=("SPY", "QQQ", "IWM", "DIA"), default="SPY")
    shadow.add_argument("--feed", choices=("iex", "sip"), default="iex")
    shadow.add_argument(
        "--duration-seconds", type=_shadow_duration_seconds, default=900
    )
    shadow.add_argument("--max-polls", type=_shadow_max_polls, default=300)
    shadow.add_argument("--poll-seconds", type=_shadow_poll_seconds, default=1.0)
    shadow.add_argument("--max-events", type=_shadow_max_events, default=25_000)
    shadow.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    shadow.set_defaults(handler=_command_shadow)

    swing_shadow = subparsers.add_parser(
        "swing-shadow",
        help="evaluate registered swing signals with GET-only data and zero orders",
    )
    swing_shadow.add_argument(
        "--env-file",
        default=str(REPOSITORY_ROOT / ".env"),
    )
    swing_shadow.set_defaults(handler=_command_swing_shadow)

    swing_run = subparsers.add_parser(
        "swing-run",
        help="run one registered long-only paper swing evaluation",
    )
    swing_run.add_argument(
        "--env-file",
        default=str(REPOSITORY_ROOT / ".env"),
    )
    swing_run.set_defaults(handler=_command_swing_run)

    dashboard = subparsers.add_parser("dashboard", help="serve the local read-only dashboard")
    dashboard.add_argument("--host", default="127.0.0.1")
    dashboard.add_argument("--port", type=int, default=8765)
    dashboard.add_argument("--snapshot-only", action="store_true", help=argparse.SUPPRESS)
    dashboard.set_defaults(handler=_command_dashboard)

    operator_sync = subparsers.add_parser(
        "brain-operator-sync",
        help="inspect read-only evidence or validate external operator data",
    )
    operator_sync.add_argument("--proposal", action="append")
    operator_sync.add_argument("--attribution-report", action="append")
    operator_sync.add_argument("--draft", action="append")
    operator_sync.add_argument("--include-evidence-manifest", action="store_true")
    operator_sync.set_defaults(handler=_command_brain_operator_sync)

    for name in ("nightly", "weekly"):
        job = subparsers.add_parser(name, help=f"run the idempotent {name} research job")
        job.add_argument(
            "--as-of",
            required=True,
            help="stable scheduled UTC slot; retries must reuse this exact value",
        )
        if name == "nightly":
            nightly_fixture = job.add_mutually_exclusive_group()
            nightly_fixture.add_argument("--fixture", action="append")
            nightly_fixture.add_argument("--fixture-manifest")
            job.add_argument("--dataset-id")
        if name == "weekly":
            weekly_fixture = job.add_mutually_exclusive_group()
            weekly_fixture.add_argument("--fixture", action="append")
            weekly_fixture.add_argument("--fixture-manifest")
            job.add_argument("--cycle-id")
            job.add_argument("--trial-id")
            job.add_argument("--test-start")
            job.add_argument("--test-end")
            job.add_argument("--seed", type=int, default=17)
            job.add_argument("--sentiment-decisions")
            job.add_argument("--observations")
            job.add_argument("--meta-cycle-id")
            job.add_argument("--feature", action="append")
        job.set_defaults(handler=_command_scheduler)

    registry = subparsers.add_parser("registry", help="show the sanitized champion state")
    registry.set_defaults(handler=_command_registry)

    promote = subparsers.add_parser("promote", help="evaluate one registered lifecycle transition")
    promote.add_argument("--artifact-id", required=True)
    promote.add_argument(
        "--to",
        required=True,
        choices=(
            "offline_backtest_passed",
            "deterministic_replay_passed",
            "shadow",
            "paper_canary",
            "paper_champion",
        ),
    )
    promote.add_argument("--evidence-receipt", required=True)
    promote.add_argument("--activation-receipt")
    promote.set_defaults(handler=_command_promote)

    rollback = subparsers.add_parser("rollback", help="atomically select NO_TRADE")
    rollback.add_argument("--reason", required=True)
    rollback.set_defaults(handler=_command_rollback)

    enrollment = subparsers.add_parser(
        "enroll-paper-account", help="one-time read-only paper account enrollment"
    )
    enrollment.add_argument("--read-only", action="store_true", required=True)
    enrollment.add_argument("--dedicated", action="store_true")
    enrollment.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    enrollment.set_defaults(handler=_command_enroll)

    preflight = subparsers.add_parser("paper-preflight", help="run machine-readable paper gates")
    preflight.add_argument("--profile", required=True, choices=("smoke", "canary", "bounded"))
    preflight.add_argument("--symbol", default="SPY", choices=("SPY", "QQQ", "IWM", "DIA"))
    preflight.add_argument(
        "--stream-ttl-seconds",
        type=_stream_ttl_seconds,
        default=5,
        help="bounded health window for each read-only WebSocket",
    )
    preflight.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    preflight.set_defaults(handler=_command_preflight)

    preserved = subparsers.add_parser(
        "paper-verify-preserved-validation",
        help="verify the code-pinned paper lifecycle and private local ledger",
    )
    preserved.set_defaults(handler=_command_verify_preserved_validation)

    validation = subparsers.add_parser(
        "paper-validate-execution",
        help="run the signed broker-plumbing-only paper lifecycle",
    )
    validation.add_argument(
        "--symbol",
        required=True,
        choices=("SPY", "QQQ", "IWM", "DIA"),
    )
    validation.add_argument(
        "--max-notional",
        type=_validation_notional,
        default=Decimal("10.00"),
    )
    validation.add_argument(
        "--ttl-seconds",
        type=_validation_ttl_seconds,
        default=600,
    )
    validation.add_argument(
        "--state-timeout-seconds",
        type=_validation_state_timeout,
        default=10,
    )
    validation.add_argument(
        "--confirm",
        required=True,
        choices=("PAPER_EXECUTION_PATH_VALIDATION_ONLY",),
    )
    validation.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    validation.set_defaults(handler=_command_validate_execution)

    recovery = subparsers.add_parser(
        "paper-validate-recover-owned",
        help="flatten only one failed validation run's proven paper quantity",
    )
    recovery.add_argument(
        "--run-id",
        required=True,
        type=lambda value: _validate_identifier(value, "run-id"),
    )
    recovery.add_argument(
        "--ttl-seconds",
        type=_validation_ttl_seconds,
        default=600,
    )
    recovery.add_argument(
        "--state-timeout-seconds",
        type=_validation_state_timeout,
        default=10,
    )
    recovery.add_argument(
        "--confirm",
        required=True,
        choices=(OWNER_RECOVERY_CONFIRMATION,),
    )
    recovery.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    recovery.set_defaults(handler=_command_validate_recover_owned)

    restart = subparsers.add_parser(
        "paper-validate-restart",
        help="complete read-only reconciliation in a fresh application process",
    )
    restart.add_argument("--run-id", required=True, type=lambda value: _validate_identifier(value, "run-id"))
    restart.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
    restart.set_defaults(handler=_command_validate_restart)

    for command in ("paper-smoke", "paper-canary", "paper-bounded"):
        paper = subparsers.add_parser(command, help=f"run the bounded {command} lifecycle")
        paper.add_argument("--symbol", required=True, choices=("SPY", "QQQ", "IWM", "DIA"))
        paper.add_argument("--ttl-seconds", required=True, type=_ttl_seconds)
        paper.add_argument("--env-file", default=str(REPOSITORY_ROOT / ".env"))
        paper.set_defaults(handler=_command_credentialed_block)

    return parser


def _invoke_cli_handler(args: argparse.Namespace) -> int:
    from .render_host_contract import is_render_background_worker

    render_runtime = is_render_background_worker()
    broker_commands = {
        "swing-run",
        "paper-validate-execution",
        "paper-validate-recover-owned",
    }
    if render_runtime and args.command == "enroll-paper-account":
        raise CliBlocked(
            "RENDER_ISOLATED_ENROLLMENT_REQUIRED",
            "Render account enrollment requires the isolated read-only owner launcher",
        )
    if render_runtime and args.command in broker_commands:
        from .render_host_contract import RENDER_STATE_ROOT
        from .render_shutdown import require_render_shutdown_fence
        from .render_worker import require_bootstrap_approval

        if Path(args.state_root).resolve() != RENDER_STATE_ROOT:
            raise CliBlocked(
                "RENDER_STATE_ROOT_REQUIRED",
                "Render broker authority requires the fixed persistent state root",
            )
        try:
            require_bootstrap_approval()
        except Exception:
            raise CliBlocked(
                "RENDER_OWNER_BOOTSTRAP_APPROVAL_REQUIRED",
                "Render owner bootstrap approval is required before broker authority",
            ) from None
        try:
            shutdown_fence = require_render_shutdown_fence(RENDER_STATE_ROOT)
        except Exception:
            raise CliBlocked(
                "RENDER_SHUTDOWN_FENCE_INVALID",
                "Render shutdown reconciliation evidence did not verify",
            ) from None
        if shutdown_fence is not None and args.command != "paper-validate-recover-owned":
            raise CliBlocked(
                "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                "Render entry authority remains fenced pending owner-scoped recovery",
            )
    previous_handler: object | None = None
    if render_runtime and args.command in broker_commands:
        previous_handler = signal.getsignal(signal.SIGTERM)

        def request_termination(_signum: int, _frame: object) -> None:
            from .render_shutdown import request_render_shutdown

            request_render_shutdown()
            setattr(args, "_render_termination_requested", True)
            raise _RenderTerminationRequested("Render termination requested")

        signal.signal(signal.SIGTERM, request_termination)
    try:
        return int(args.handler(args))
    finally:
        if previous_handler is not None:
            signal.signal(signal.SIGTERM, previous_handler)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return _invoke_cli_handler(args)
    except CliBlocked as exc:
        _emit(
            {
                "status": "BLOCKED_SAFELY",
                "reason_code": exc.reason_code,
                "message": str(exc),
                "orders_submitted": 0,
            }
        )
        return EXIT_BLOCKED
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        _emit(
            {
                "status": "FAILED_SAFE",
                "error_type": type(exc).__name__,
                "message": str(exc),
                "orders_submitted": 0,
            }
        )
        return 2
    except Exception as exc:
        # Provider exceptions are already sanitized, but avoid reflecting any
        # unexpected payload or request object at this outermost boundary.
        _emit(
            {
                "status": "FAILED_SAFE",
                "error_type": type(exc).__name__,
                "message": "the command failed closed; inspect sanitized local audit state",
                "orders_submitted": 0,
            }
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
