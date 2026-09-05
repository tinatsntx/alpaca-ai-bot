"""Read-only, sanitized evidence projection for the Strategy Lab.

The Strategy Lab is deliberately a dashboard report, not a control plane.  It
reads already-sealed scheduled-evolution receipts and the governed-artifact
journal without constructing a broker, loading credentials, or mutating the
runtime.  Missing or malformed evidence stays explicit rather than being
converted into a promotion or a claim of model performance.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import sqlite3
import stat

from .adaptive_governance import (
    AdaptiveStage,
    ArtifactDisposition,
    AutomaticAdaptiveGovernance,
    GovernanceIntegrityError,
)
from .evolution.scheduled import load_scheduled_evolution_status
from .path_identity import absolute_path, path_has_link_component


STRATEGY_LAB_SCHEMA = "strategy-lab-v1"
_MAX_EVOLUTION_EVIDENCE_AGE = timedelta(hours=36)
_HASH_PREFIX_LENGTH = 12
_MAX_GOVERNANCE_DATABASE_BYTES = 32 * 1024 * 1024
_GOVERNANCE_DATABASE_SIDECARS = ("-journal", "-shm", "-wal")
_PAPER_STAGES = frozenset(
    {
        AdaptiveStage.TINY_PAPER_CANARY.value,
        AdaptiveStage.BOUNDED_PAPER_CHAMPION.value,
    }
)
_ADAPTIVE_STAGES = frozenset(stage.value for stage in AdaptiveStage)
_ARTIFACT_DISPOSITIONS = frozenset(item.value for item in ArtifactDisposition)
_VERIFIED_EVOLUTION_STATUSES = frozenset(
    {
        "CAMPAIGN_COMPLETED",
        "CAMPAIGN_COMPLETED_HOLDOUT_FAILED_SAFE",
        "SKIPPED_SAFE",
    }
)


def _authority() -> dict[str, str]:
    """Return the immutable no-authority contract for this projection."""

    return {
        "git_write": "NONE",
        "source_mutation": "NONE",
        "deployment": "NONE",
        "broker": "NONE",
        "orders": "NONE",
        "live_money": "STRUCTURALLY_FORBIDDEN",
    }


def _parse_utc(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return None if parsed.tzinfo is None else parsed.astimezone(UTC)


def _utc_text(value: datetime) -> str:
    """Emit the Site contract's canonical UTC spelling."""

    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _safe_code(value: object, fallback: str) -> str:
    if not isinstance(value, str):
        return fallback
    text = value.strip().upper()
    if not text or len(text) > 128:
        return fallback
    return text if all(char.isupper() or char.isdigit() or char == "_" for char in text) else fallback


def _hash_prefix(value: object) -> str | None:
    if not isinstance(value, str) or len(value) != 64:
        return None
    if any(char not in "0123456789abcdef" for char in value):
        return None
    return value[:_HASH_PREFIX_LENGTH]


def _empty_governance(reason_code: str) -> dict[str, object]:
    return {
        "verification_status": "UNVERIFIED",
        "reason_code": reason_code,
        "governed_artifact_count": 0,
        "latest_artifact": None,
        # The deployed runtime must independently attest its sealed machine
        # authority; a dashboard read of a SQLite journal is never enough.
        "automatic_paper_governance": {
            "supported_by_governed_pipeline": False,
            "runtime_enabled": None,
            "currently_eligible": False,
            "reason_code": reason_code,
        },
    }


def _is_link_or_reparse(path: Path, metadata: os.stat_result) -> bool:
    """Return true for a link-like component without resolving it."""

    reparse_attribute = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    file_attributes = int(getattr(metadata, "st_file_attributes", 0))
    is_junction = getattr(path, "is_junction", None)
    try:
        junction = bool(is_junction()) if callable(is_junction) else False
    except OSError:
        return True
    return (
        stat.S_ISLNK(metadata.st_mode)
        or bool(file_attributes & reparse_attribute)
        or junction
    )


def _safe_state_root(state_root: Path) -> Path | None:
    """Return an absolute root only when the root itself is a real directory."""

    root = absolute_path(state_root)
    if path_has_link_component(root):
        return None
    try:
        metadata = root.lstat()
    except OSError:
        return None
    if _is_link_or_reparse(root, metadata) or not stat.S_ISDIR(metadata.st_mode):
        return None
    return root


def _has_unsafe_component(root: Path, components: tuple[str, ...]) -> bool:
    """Reject linked or non-directory ancestors below ``root``.

    This intentionally does not call ``resolve()``: resolution would follow
    precisely the symlink or Windows reparse point this report must reject.
    Missing trailing components remain safe to inspect as missing evidence.
    """

    current = root
    for index, component in enumerate(components):
        current /= component
        try:
            metadata = current.lstat()
        except FileNotFoundError:
            return False
        except OSError:
            return True
        if _is_link_or_reparse(current, metadata):
            return True
        if index < len(components) - 1 and not stat.S_ISDIR(metadata.st_mode):
            return True
    return False


def _regular_file_is_safe(path: Path, *, required: bool) -> bool:
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return not required
    except OSError:
        return False
    return (
        stat.S_ISREG(metadata.st_mode)
        and not _is_link_or_reparse(path, metadata)
        and metadata.st_size <= _MAX_GOVERNANCE_DATABASE_BYTES
    )


def _database_is_safe(path: Path) -> bool:
    """Require the database and every SQLite read sidecar to be local files."""

    return _regular_file_is_safe(path, required=True) and all(
        _regular_file_is_safe(Path(f"{path}{suffix}"), required=False)
        for suffix in _GOVERNANCE_DATABASE_SIDECARS
    )


def _read_governance(state_root: Path, *, now: datetime) -> dict[str, object]:
    database = state_root / "autonomy" / "adaptive_governance.sqlite3"
    if _has_unsafe_component(
        state_root, ("autonomy", "adaptive_governance.sqlite3")
    ):
        return _empty_governance("GOVERNANCE_EVIDENCE_INVALID")
    if not _database_is_safe(database):
        return _empty_governance("GOVERNANCE_EVIDENCE_NOT_RECORDED")
    try:
        database_uri = database.as_uri() + "?mode=ro"
        connection = sqlite3.connect(database_uri, uri=True, timeout=2.0)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA query_only=ON")
            connection.execute("PRAGMA trusted_schema=OFF")
            AutomaticAdaptiveGovernance._verify_locked(connection)
            rows = tuple(
                connection.execute(
                    "SELECT artifact_sha256,stage,disposition,revision,"
                    "updated_at_utc,last_evidence_valid_until_utc,last_reason_code "
                    "FROM adaptive_governance_artifacts_v1 ORDER BY updated_at_utc DESC"
                )
            )
        finally:
            connection.close()
    except (
        GovernanceIntegrityError,
        OSError,
        sqlite3.Error,
        ValueError,
    ):
        return _empty_governance("GOVERNANCE_EVIDENCE_INVALID")
    if _has_unsafe_component(
        state_root, ("autonomy", "adaptive_governance.sqlite3")
    ) or not _database_is_safe(database):
        return _empty_governance("GOVERNANCE_EVIDENCE_INVALID")

    latest = rows[0] if rows else None
    if latest is None:
        return {
            "verification_status": "VERIFIED",
            "reason_code": "NO_GOVERNED_ARTIFACTS",
            "governed_artifact_count": 0,
            "latest_artifact": None,
            "automatic_paper_governance": {
                "supported_by_governed_pipeline": True,
                "runtime_enabled": None,
                "currently_eligible": False,
                "reason_code": "NO_GOVERNED_ARTIFACTS",
            },
        }

    if any(
        row["stage"] not in _ADAPTIVE_STAGES
        or row["disposition"] not in _ARTIFACT_DISPOSITIONS
        for row in rows
    ):
        return _empty_governance("GOVERNANCE_EVIDENCE_INVALID")
    stage = str(latest["stage"])
    disposition = str(latest["disposition"])
    evidence_valid_until = _parse_utc(latest["last_evidence_valid_until_utc"])
    evidence_fresh = evidence_valid_until is not None and now <= evidence_valid_until
    paper_eligible = (
        disposition == ArtifactDisposition.ACTIVE.value
        and stage in _PAPER_STAGES
        and evidence_fresh
    )
    updated_at = _parse_utc(latest["updated_at_utc"])
    return {
        "verification_status": "VERIFIED",
        "reason_code": "GOVERNANCE_JOURNAL_VERIFIED",
        "governed_artifact_count": len(rows),
        "latest_artifact": {
            "artifact_hash_prefix": _hash_prefix(latest["artifact_sha256"]),
            "stage": stage,
            "disposition": disposition,
            "revision": int(latest["revision"]),
            "updated_at_utc": None if updated_at is None else _utc_text(updated_at),
            "last_evidence_valid_until_utc": (
                None
                if evidence_valid_until is None
                else _utc_text(evidence_valid_until)
            ),
            "last_reason_code": _safe_code(
                latest["last_reason_code"], "GOVERNANCE_REASON_UNAVAILABLE"
            ),
        },
        "automatic_paper_governance": {
            # The verified journal proves the governed pipeline, but it does
            # not prove a live runtime has loaded a sealed machine authority.
            "supported_by_governed_pipeline": True,
            "runtime_enabled": None,
            "currently_eligible": paper_eligible,
            "reason_code": (
                "FRESH_GOVERNED_PAPER_EVIDENCE"
                if paper_eligible
                else "SHADOW_OR_STALE_GOVERNED_EVIDENCE"
            ),
        },
    }


def _evolution_projection(state_root: Path, *, now: datetime) -> dict[str, object]:
    if _has_unsafe_component(state_root, ("evolution", "latest.json")):
        receipt = {"status": "INVALID"}
    else:
        try:
            receipt = load_scheduled_evolution_status(state_root)
        except Exception:
            receipt = {"status": "INVALID"}
    raw_status = receipt.get("status")
    status = _safe_code(raw_status, "INVALID")
    scheduled_for = _parse_utc(receipt.get("scheduled_for_utc"))
    age_seconds = (
        None
        if scheduled_for is None
        else int((now - scheduled_for).total_seconds())
    )
    candidate_ids = receipt.get("top_candidate_genome_ids")
    candidate_count = (
        len(candidate_ids)
        if isinstance(candidate_ids, list) and all(isinstance(item, str) for item in candidate_ids)
        else None
    )
    receipt_hash_prefix = _hash_prefix(receipt.get("receipt_sha256"))
    verified = (
        raw_status in _VERIFIED_EVOLUTION_STATUSES
        and scheduled_for is not None
        and receipt_hash_prefix is not None
        and candidate_count is not None
    )
    fresh = (
        verified
        and age_seconds is not None
        and 0 <= age_seconds <= int(_MAX_EVOLUTION_EVIDENCE_AGE.total_seconds())
    )
    return {
        "verification_status": "VERIFIED" if verified else "UNVERIFIED",
        "status": status,
        "reason_code": _safe_code(
            receipt.get("reason_code"), "EVOLUTION_REASON_NOT_REPORTED"
        ),
        "phase": _safe_code(receipt.get("phase"), "NOT_REPORTED"),
        # Scheduled evolution receipts bind the durable slot identity, not an
        # unverified wall-clock completion claim.
        "scheduled_for_utc": (
            None if scheduled_for is None else _utc_text(scheduled_for)
        ),
        "evidence_age_seconds": age_seconds,
        "evidence_fresh": fresh,
        "candidate_count": candidate_count,
        "holdout_state": _safe_code(
            receipt.get("holdout_access_state"), "NOT_REPORTED"
        ),
        "receipt_hash_prefix": receipt_hash_prefix,
    }


def load_strategy_lab(
    state_root: Path,
    *,
    now_utc: datetime | None = None,
) -> dict[str, object]:
    """Load a compact Strategy Lab report without granting any authority."""

    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    root = _safe_state_root(state_root)
    if root is None:
        evolution = {
            "verification_status": "UNVERIFIED",
            "status": "INVALID",
            "reason_code": "STRATEGY_LAB_ROOT_UNAVAILABLE",
            "phase": "NOT_REPORTED",
            "scheduled_for_utc": None,
            "evidence_age_seconds": None,
            "evidence_fresh": False,
            "candidate_count": None,
            "holdout_state": "NOT_REPORTED",
            "receipt_hash_prefix": None,
        }
        governance = _empty_governance("STRATEGY_LAB_ROOT_UNAVAILABLE")
    else:
        evolution = _evolution_projection(root, now=now)
        governance = _read_governance(root, now=now)
    evolution_verified = evolution["verification_status"] == "VERIFIED"
    governance_verified = governance["verification_status"] == "VERIFIED"
    evolution_fresh = evolution.get("evidence_fresh") is True
    if evolution_verified and not evolution_fresh:
        overall_status = "STALE"
    elif evolution_verified and evolution["status"] == "SKIPPED_SAFE":
        overall_status = "SAFE_SKIPPED" if governance_verified else "PARTIALLY_VERIFIED"
    elif evolution_verified and governance_verified:
        overall_status = "VERIFIED"
    elif evolution_verified or governance_verified:
        overall_status = "PARTIALLY_VERIFIED"
    else:
        overall_status = "UNVERIFIED"
    return {
        "schema_version": STRATEGY_LAB_SCHEMA,
        "report_only": True,
        "status": overall_status,
        "evolution": evolution,
        "governance": governance,
        "rollback_target": "NO_TRADE",
        "authority": _authority(),
    }


__all__ = ["STRATEGY_LAB_SCHEMA", "load_strategy_lab"]
