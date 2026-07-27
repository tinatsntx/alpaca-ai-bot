"""Read-only projections for operator-visible advancement evidence.

These projections deliberately consume only local, already-persisted evidence.
They have no broker, executor, scheduler, or order authority.  Missing or
unverifiable inputs are represented explicitly rather than inferred healthy.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping

from .clock_skew_monitor import analyze_clock_skew
from .ladder_evidence import LadderEvidenceError, load_prior_receipt


UTC = timezone.utc
_SOAK_REPORT = Path("autonomy") / "soak-evidence.json"
_MAX_REPORT_BYTES = 5 * 1024 * 1024


def _age_seconds(then: datetime, now: datetime) -> int:
    return max(0, int((now - then).total_seconds()))


def _ladder_evidence(root: Path, now: datetime) -> dict[str, object]:
    try:
        receipt = load_prior_receipt(root / "autonomy" / "ladder_receipts")
    except (LadderEvidenceError, OSError):
        return {
            "status": "UNKNOWN",
            "reason_code": "LADDER_EVALUATION_RECEIPT_INVALID",
            "decision": "UNKNOWN",
            "age_seconds": None,
            "receipt_hash_prefix": None,
        }
    if receipt is None:
        return {
            "status": "NOT_RUN",
            "reason_code": "LADDER_EVALUATION_NOT_RECORDED",
            "decision": "NOT_RUN",
            "age_seconds": None,
            "receipt_hash_prefix": None,
        }
    transition = receipt.transition
    return {
        "status": "RECORDED",
        "reason_code": "LADDER_EVALUATION_RECEIPT_VERIFIED",
        "decision": transition.decision.value,
        "age_seconds": _age_seconds(transition.evaluated_at_utc, now),
        "receipt_hash_prefix": receipt.envelope_sha256[:12],
    }


def _clock_skew_evidence(root: Path, now: datetime) -> dict[str, object]:
    status = analyze_clock_skew(root)
    observed = status.last_observed_at_utc
    return {
        "status": status.status,
        "reason_code": status.reason_code,
        "last_observation_age_seconds": (
            None if observed is None else _age_seconds(observed, now)
        ),
        "breach_count": status.last_n_breach_count,
    }


def _soak_evidence(root: Path) -> dict[str, object]:
    path = root / _SOAK_REPORT
    try:
        if path.is_symlink() or not path.is_file():
            raise FileNotFoundError
        raw = path.read_bytes()
        if not 1 <= len(raw) <= _MAX_REPORT_BYTES:
            raise ValueError("soak report size is invalid")
        report = json.loads(raw.decode("utf-8"))
        if not isinstance(report, Mapping):
            raise ValueError("soak report is not an object")
        unsigned = dict(report)
        expected_digest = unsigned.pop("report_sha256", None)
        digest = hashlib.sha256(
            json.dumps(
                unsigned,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        if (
            report.get("schema_version") != "runtime_soak_evidence_v1"
            or expected_digest != digest
        ):
            raise ValueError("soak report integrity is invalid")
        report_date = datetime.fromtimestamp(path.stat().st_mtime, UTC).date()
    except FileNotFoundError:
        return {
            "status": "NOT_RUN",
            "reason_code": "SOAK_REPORT_NOT_RECORDED",
            "report_date_utc": None,
        }
    except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError):
        return {
            "status": "UNKNOWN",
            "reason_code": "SOAK_REPORT_INVALID",
            "report_date_utc": None,
        }
    return {
        "status": "RECORDED",
        "reason_code": "SOAK_REPORT_VERIFIED",
        "report_date_utc": report_date.isoformat(),
    }


def load_advancement_evidence(
    state_root: Path,
    *,
    now_utc: datetime | None = None,
) -> dict[str, object]:
    """Return a sanitized, read-only advancement-evidence projection."""

    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    root = Path(state_root)
    if root.is_symlink() or not root.is_dir():
        return {
            "ladder_evaluation": {
                "status": "UNKNOWN",
                "reason_code": "ADVANCEMENT_EVIDENCE_ROOT_UNAVAILABLE",
                "decision": "UNKNOWN",
                "age_seconds": None,
                "receipt_hash_prefix": None,
            },
            "clock_skew": {
                "status": "UNKNOWN",
                "reason_code": "ADVANCEMENT_EVIDENCE_ROOT_UNAVAILABLE",
                "last_observation_age_seconds": None,
                "breach_count": None,
            },
            "soak_evidence": {
                "status": "NOT_RUN",
                "reason_code": "SOAK_REPORT_NOT_RECORDED",
                "report_date_utc": None,
            },
        }
    return {
        "ladder_evaluation": _ladder_evidence(root, now),
        "clock_skew": _clock_skew_evidence(root, now),
        "soak_evidence": _soak_evidence(root),
    }


__all__ = ["load_advancement_evidence"]
