"""Immutable, brokerless self-improvement proposal control plane.

This module records what a research sandbox proposed and what separately
content-addressed checks observed.  It deliberately does not run commands,
load credentials, construct transports, modify source, or publish releases.

Data/model candidates may be handed only to the existing
``AutomaticPromotionCoordinator``.  Source-change candidates stop at an
``OWNER_RELEASE_REQUIRED`` decision.  Emergency recovery delegates to the
existing model registry's atomic ``NO_TRADE`` transition.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
from types import MappingProxyType
from typing import Callable, Mapping, cast

from .adaptive_governance import AdaptiveStage, GovernanceEvaluation
from .adaptive_promotion import (
    AutomaticPromotionCoordinator,
    publish_content_addressed_json,
)
from .brain_operator import BrainOperatorError, validate_framework_draft
from .domain import require_identifier, require_utc
from .model_registry import (
    ActiveModelPointer,
    ImmutableModelRegistry,
    NO_TRADE,
    PromotionLease,
)
from .path_identity import absolute_path, canonical_path, path_has_link_component


UTC = timezone.utc
PROPOSAL_SCHEMA = "governed-sandbox-proposal-v1"
EVALUATION_SCHEMA = "governed-sandbox-evaluation-v1"
DECISION_SCHEMA = "governed-improvement-decision-v1"
ROLLBACK_RECEIPT_SCHEMA = "governed-improvement-rollback-v1"
WORKFLOW_RECEIPT_SCHEMA = "alpaca-improvement-workflow-v1"
WORKFLOW_CONSUMPTION_SCHEMA = "governed-improvement-workflow-consumption-v1"
SANDBOX_CHECK_BUNDLE_SCHEMA = "governed-sandbox-check-bundle-v1"
SANDBOX_CHECK_REPORT_SCHEMA = "governed-sandbox-check-report-v1"
OWNER_DECISION_SCHEMA = "render-operator-draft-decision-v1"
SANDBOX_PROPOSAL_CONSENT = "SANDBOX_PROPOSAL_CONSENT_ONLY"
OWNER_RELEASE_REQUIRED = "OWNER_RELEASE_REQUIRED"
EXISTING_GATES_REQUIRED = "EXISTING_ADAPTIVE_GOVERNANCE_GATES_REQUIRED"
MAX_RECORD_BYTES = 512 * 1024
MAX_EVIDENCE_AGE = timedelta(hours=6)
# R46 is the last independently sealed external source base available to this
# source proposal controller.  The current R49 seal includes this module, so it
# cannot be used here without creating a self-referential hash cycle.
BASE_IMMUTABLE_SOURCE_HEAD_PATH = (
    "artifacts/baselines/"
    "strategy_v1_runtime_v9_source_amendment_20260904_r46.json"
)
BASE_IMMUTABLE_SOURCE_HEAD_BYTE_SHA256 = (
    "3a7f6cc14a07e353c1db70ccbab586f2ee8e46472d24e746bb701471058da6df"
)
BASE_IMMUTABLE_SOURCE_HEAD_SHA256 = (
    "e19769d7e9b8eee164f418344dd0c66d5fb5b73430c83e7a2a9cbe0186898049"
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_ADAPTIVE_STAGES = frozenset(AdaptiveStage)
REQUIRED_SANDBOX_CHECKS = (
    "credential_isolation",
    "network_isolation",
    "broker_client_absent",
    "order_transport_absent",
    "runtime_source_unchanged",
    "git_authority_absent",
    "deployment_authority_absent",
    "deterministic_replay",
    "holdout_evaluation",
    "static_paper_only_guard",
    "rollback_artifact_available",
)

_WORKFLOW_AUTHORITY: Mapping[str, object] = MappingProxyType(
    {
        "auto_apply": False,
        "broker_clients_constructed": 0,
        "deployment_authority": "NONE",
        "git_write_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "orders_submitted": 0,
        "paper_order_authority": "NONE",
        "provider_selected_commands": False,
        "runtime_source_modification": False,
    }
)

_OWNER_DECISION_AUTHORITY: Mapping[str, object] = MappingProxyType(
    {
        "human_confirmation": "TYPED_APPROVE_WORD",
        "auto_apply": False,
        "source_modified": False,
        "git_write_authority": "NONE",
        "deployment_authority": "NONE",
        "broker_clients": 0,
        "orders_submitted": 0,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
)


class GovernedImprovementError(RuntimeError):
    """A proposal, evaluation, decision, or rollback failed closed."""


class ProposalKind(str, Enum):
    MODEL_ARTIFACT = "MODEL_ARTIFACT"
    STRATEGY_DATA = "STRATEGY_DATA"
    SOURCE_CHANGE = "SOURCE_CHANGE"


class EvaluationOutcome(str, Enum):
    PASSED = "PASSED"
    REJECTED = "REJECTED"


def _require_sha256(value: object, name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise GovernedImprovementError(
            f"{name} must be a full lowercase SHA-256 digest"
        )
    return value


def _canonical_bytes(value: object) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=True,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise GovernedImprovementError("record is not canonical JSON") from exc


def _strict_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise GovernedImprovementError("record contains a duplicate JSON key")
        result[key] = value
    return result


def _parse_record(raw: bytes) -> dict[str, object]:
    if not 1 <= len(raw) <= MAX_RECORD_BYTES:
        raise GovernedImprovementError("record size is invalid")
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_strict_object,
            parse_constant=lambda item: (_ for _ in ()).throw(
                GovernedImprovementError(
                    f"non-finite JSON constant {item!r} is forbidden"
                )
            ),
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise GovernedImprovementError("record JSON is invalid") from exc
    if not isinstance(value, dict) or _canonical_bytes(value) != raw:
        raise GovernedImprovementError("record is not a canonical JSON object")
    return cast(dict[str, object], value)


def _read_content_addressed_file(
    path: Path, *, description: str
) -> tuple[str, bytes]:
    supplied = Path(path)
    if supplied.is_symlink():
        raise GovernedImprovementError(f"{description} path is unsafe")
    try:
        resolved = supplied.resolve(strict=True)
        if resolved != supplied.absolute() or not resolved.is_file():
            raise GovernedImprovementError(f"{description} path is unsafe")
        raw = resolved.read_bytes()
    except OSError as exc:
        raise GovernedImprovementError(f"{description} is unavailable") from exc
    if not 1 <= len(raw) <= MAX_RECORD_BYTES:
        raise GovernedImprovementError(f"{description} size is invalid")
    digest = hashlib.sha256(raw).hexdigest()
    if resolved.suffix != ".json" or resolved.stem != digest:
        raise GovernedImprovementError(
            f"{description} filename is not its content address"
        )
    return digest, raw


def _read_safe_file(path: Path, *, description: str) -> bytes:
    supplied = Path(path)
    if supplied.is_symlink():
        raise GovernedImprovementError(f"{description} path is unsafe")
    try:
        resolved = supplied.resolve(strict=True)
        if resolved != supplied.absolute() or not resolved.is_file():
            raise GovernedImprovementError(f"{description} path is unsafe")
        raw = resolved.read_bytes()
    except OSError as exc:
        raise GovernedImprovementError(f"{description} is unavailable") from exc
    if not 1 <= len(raw) <= MAX_RECORD_BYTES:
        raise GovernedImprovementError(f"{description} size is invalid")
    return raw


def _paths_overlap(left: Path, right: Path) -> bool:
    """Return true when either absolute path contains the other."""

    left_text = os.path.normcase(os.path.normpath(os.fspath(canonical_path(left))))
    right_text = os.path.normcase(os.path.normpath(os.fspath(canonical_path(right))))
    try:
        common = os.path.commonpath((left_text, right_text))
    except ValueError:
        return False
    return common in {left_text, right_text}


def _safe_external_state_path(path: Path, *, description: str) -> Path:
    """Validate a state path without resolving away link identity."""

    selected = absolute_path(path)
    if path_has_link_component(selected):
        raise GovernedImprovementError(f"{description} path is unsafe")
    repository_root = Path(__file__).resolve().parents[1]
    normalized = canonical_path(selected)
    if _paths_overlap(normalized, repository_root):
        raise GovernedImprovementError(
            f"{description} cannot overlap the immutable source tree"
        )
    return normalized


def _normalized_hashes(values: tuple[str, ...], name: str) -> tuple[str, ...]:
    normalized = tuple(_require_sha256(value, name) for value in values)
    if not normalized or normalized != tuple(sorted(set(normalized))):
        raise GovernedImprovementError(
            f"{name} values must be nonempty, unique, and sorted"
        )
    return normalized


def _utc_text(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise GovernedImprovementError(f"{name} must be an ISO-8601 UTC timestamp")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise GovernedImprovementError(
            f"{name} must be an ISO-8601 UTC timestamp"
        ) from exc
    try:
        return require_utc(parsed, name)
    except (TypeError, ValueError) as exc:
        raise GovernedImprovementError(f"{name} must be timezone-aware") from exc


def _base_immutable_source_head_sha256() -> str:
    """Authenticate the fixed external base from which proposals must descend."""

    root = Path(__file__).resolve().parents[1]
    path = root / BASE_IMMUTABLE_SOURCE_HEAD_PATH
    raw = _read_safe_file(path, description="base immutable source head")
    byte_sha256 = hashlib.sha256(raw).hexdigest()
    if not secrets.compare_digest(
        byte_sha256, BASE_IMMUTABLE_SOURCE_HEAD_BYTE_SHA256
    ):
        raise GovernedImprovementError("base immutable source head bytes differ")
    if not raw.endswith(b"\n"):
        raise GovernedImprovementError("base immutable source head is invalid")
    document = _parse_record(raw[:-1])
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise GovernedImprovementError("base immutable source head is invalid")
    material = dict(document)
    del material["integrity"]
    actual_content_sha256 = hashlib.sha256(_canonical_bytes(material)).hexdigest()
    if (
        document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v46"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope")
        != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address")
        != f"sha256:{BASE_IMMUTABLE_SOURCE_HEAD_SHA256}"
        or integrity.get("content_sha256")
        != BASE_IMMUTABLE_SOURCE_HEAD_SHA256
        or not secrets.compare_digest(
            actual_content_sha256, BASE_IMMUTABLE_SOURCE_HEAD_SHA256
        )
    ):
        raise GovernedImprovementError("base immutable source head is invalid")
    return BASE_IMMUTABLE_SOURCE_HEAD_SHA256


def authority_boundary() -> Mapping[str, object]:
    """Return the immutable capability ceiling shared by every sandbox record."""

    return MappingProxyType(
        {
            "credential_access": False,
            "network_access": False,
            "broker_client_construction": False,
            "order_authority": "NONE",
            "runtime_source_modification": False,
            "git_authority": "NONE",
            "deployment_authority": "NONE",
            "paper_scope": "EXISTING_GOVERNANCE_ONLY",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }
    )


@dataclass(frozen=True, slots=True)
class RollbackMetadata:
    previous_artifact_id: str | None
    previous_artifact_sha256: str | None
    previous_release_sha256: str | None
    hard_fallback: str = NO_TRADE
    restoration_authority: str = "EXISTING_REGISTRY_GATES_ONLY"

    def __post_init__(self) -> None:
        if self.previous_artifact_id is not None:
            require_identifier(self.previous_artifact_id, "previous_artifact_id")
        if self.previous_artifact_sha256 is not None:
            _require_sha256(
                self.previous_artifact_sha256, "previous_artifact_sha256"
            )
        if self.previous_release_sha256 is not None:
            _require_sha256(self.previous_release_sha256, "previous_release_sha256")
        if self.previous_artifact_id == NO_TRADE:
            if self.previous_artifact_sha256 is not None:
                raise GovernedImprovementError(
                    "NO_TRADE rollback lineage cannot have an artifact hash"
                )
        elif (self.previous_artifact_id is None) != (
            self.previous_artifact_sha256 is None
        ):
            raise GovernedImprovementError(
                "previous artifact identity and hash must be recorded together"
            )
        if self.hard_fallback != NO_TRADE:
            raise GovernedImprovementError("hard rollback fallback must remain NO_TRADE")
        if self.restoration_authority != "EXISTING_REGISTRY_GATES_ONLY":
            raise GovernedImprovementError("restoration authority cannot be expanded")

    def to_dict(self) -> dict[str, object]:
        return {
            "previous_artifact_id": self.previous_artifact_id,
            "previous_artifact_sha256": self.previous_artifact_sha256,
            "previous_release_sha256": self.previous_release_sha256,
            "hard_fallback": self.hard_fallback,
            "restoration_authority": self.restoration_authority,
        }

    @classmethod
    def from_dict(cls, value: object) -> "RollbackMetadata":
        if not isinstance(value, dict) or set(value) != {
            "previous_artifact_id",
            "previous_artifact_sha256",
            "previous_release_sha256",
            "hard_fallback",
            "restoration_authority",
        }:
            raise GovernedImprovementError("rollback metadata is invalid")
        return cls(
            previous_artifact_id=cast(str | None, value["previous_artifact_id"]),
            previous_artifact_sha256=cast(
                str | None, value["previous_artifact_sha256"]
            ),
            previous_release_sha256=cast(
                str | None, value["previous_release_sha256"]
            ),
            hard_fallback=cast(str, value["hard_fallback"]),
            restoration_authority=cast(str, value["restoration_authority"]),
        )


@dataclass(frozen=True, slots=True)
class SandboxProposalManifest:
    proposal_id: str
    proposal_kind: ProposalKind
    candidate_sha256: str
    evidence_sha256s: tuple[str, ...]
    created_at_utc: datetime
    rollback: RollbackMetadata
    parent_proposal_sha256: str | None = None
    source_base_sha256: str | None = None
    existing_promotion_proposal_sha256: str | None = None

    def __post_init__(self) -> None:
        require_identifier(self.proposal_id, "proposal_id")
        object.__setattr__(self, "proposal_kind", ProposalKind(self.proposal_kind))
        _require_sha256(self.candidate_sha256, "candidate_sha256")
        object.__setattr__(
            self,
            "evidence_sha256s",
            _normalized_hashes(self.evidence_sha256s, "evidence_sha256"),
        )
        object.__setattr__(
            self,
            "created_at_utc",
            require_utc(self.created_at_utc, "created_at_utc"),
        )
        if self.parent_proposal_sha256 is not None:
            _require_sha256(
                self.parent_proposal_sha256, "parent_proposal_sha256"
            )
        if self.proposal_kind is ProposalKind.SOURCE_CHANGE:
            if self.source_base_sha256 is None:
                raise GovernedImprovementError(
                    "source proposals require an immutable base-source hash"
                )
            _require_sha256(self.source_base_sha256, "source_base_sha256")
            if self.existing_promotion_proposal_sha256 is not None:
                raise GovernedImprovementError(
                    "source proposals cannot enter automatic artifact promotion"
                )
        else:
            if self.source_base_sha256 is not None:
                raise GovernedImprovementError(
                    "data/model proposals cannot claim source-change authority"
                )
            if self.existing_promotion_proposal_sha256 is None:
                raise GovernedImprovementError(
                    "artifact proposals must bind an existing governance proposal"
                )
            _require_sha256(
                self.existing_promotion_proposal_sha256,
                "existing_promotion_proposal_sha256",
            )

    @property
    def owner_release_required(self) -> bool:
        return self.proposal_kind is ProposalKind.SOURCE_CHANGE

    @property
    def automatic_paper_progression(self) -> bool:
        return self.proposal_kind is not ProposalKind.SOURCE_CHANGE

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": PROPOSAL_SCHEMA,
            "proposal_id": self.proposal_id,
            "proposal_kind": self.proposal_kind.value,
            "candidate_sha256": self.candidate_sha256,
            "parent_proposal_sha256": self.parent_proposal_sha256,
            "evidence_sha256s": list(self.evidence_sha256s),
            "created_at_utc": self.created_at_utc.isoformat(),
            "source_base_sha256": self.source_base_sha256,
            "existing_promotion_proposal_sha256": (
                self.existing_promotion_proposal_sha256
            ),
            "owner_release_state": (
                OWNER_RELEASE_REQUIRED
                if self.owner_release_required
                else "NOT_APPLICABLE_ARTIFACT_ONLY"
            ),
            "automatic_paper_progression": self.automatic_paper_progression,
            "promotion_authority": (
                "NONE_OWNER_RELEASE_REQUIRED"
                if self.owner_release_required
                else EXISTING_GATES_REQUIRED
            ),
            "rollback": self.rollback.to_dict(),
            "authority_boundary": dict(authority_boundary()),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> "SandboxProposalManifest":
        expected = {
            "schema_version",
            "proposal_id",
            "proposal_kind",
            "candidate_sha256",
            "parent_proposal_sha256",
            "evidence_sha256s",
            "created_at_utc",
            "source_base_sha256",
            "existing_promotion_proposal_sha256",
            "owner_release_state",
            "automatic_paper_progression",
            "promotion_authority",
            "rollback",
            "authority_boundary",
        }
        if set(value) != expected or value.get("schema_version") != PROPOSAL_SCHEMA:
            raise GovernedImprovementError("proposal schema is invalid")
        evidence = value.get("evidence_sha256s")
        if not isinstance(evidence, list) or not all(
            isinstance(item, str) for item in evidence
        ):
            raise GovernedImprovementError("proposal evidence lineage is invalid")
        manifest = cls(
            proposal_id=cast(str, value["proposal_id"]),
            proposal_kind=ProposalKind(cast(str, value["proposal_kind"])),
            candidate_sha256=cast(str, value["candidate_sha256"]),
            parent_proposal_sha256=cast(
                str | None, value["parent_proposal_sha256"]
            ),
            evidence_sha256s=tuple(cast(list[str], evidence)),
            created_at_utc=_utc_text(value["created_at_utc"], "created_at_utc"),
            source_base_sha256=cast(str | None, value["source_base_sha256"]),
            existing_promotion_proposal_sha256=cast(
                str | None, value["existing_promotion_proposal_sha256"]
            ),
            rollback=RollbackMetadata.from_dict(value["rollback"]),
        )
        if value.get("authority_boundary") != dict(authority_boundary()):
            raise GovernedImprovementError("proposal authority boundary differs")
        expected_state = (
            OWNER_RELEASE_REQUIRED
            if manifest.owner_release_required
            else "NOT_APPLICABLE_ARTIFACT_ONLY"
        )
        expected_authority = (
            "NONE_OWNER_RELEASE_REQUIRED"
            if manifest.owner_release_required
            else EXISTING_GATES_REQUIRED
        )
        if (
            value.get("owner_release_state") != expected_state
            or value.get("automatic_paper_progression")
            is not manifest.automatic_paper_progression
            or value.get("promotion_authority") != expected_authority
        ):
            raise GovernedImprovementError("proposal authority claims are invalid")
        return manifest


@dataclass(frozen=True, slots=True)
class SandboxEvaluationEvidence:
    proposal_sha256: str
    evaluator_id: str
    check_results: Mapping[str, bool]
    check_report_sha256s: Mapping[str, str]
    evaluated_at_utc: datetime
    check_bundle_sha256: str | None = None

    def __post_init__(self) -> None:
        _require_sha256(self.proposal_sha256, "proposal_sha256")
        require_identifier(self.evaluator_id, "evaluator_id")
        if self.check_bundle_sha256 is not None:
            _require_sha256(self.check_bundle_sha256, "check_bundle_sha256")
        required = set(REQUIRED_SANDBOX_CHECKS)
        if set(self.check_results) != required or any(
            not isinstance(value, bool) for value in self.check_results.values()
        ):
            raise GovernedImprovementError(
                "sandbox evaluation must report every fixed check"
            )
        if set(self.check_report_sha256s) != required:
            raise GovernedImprovementError(
                "sandbox evaluation must bind every check report"
            )
        normalized_results = {
            key: bool(self.check_results[key]) for key in sorted(required)
        }
        normalized_hashes = {
            key: _require_sha256(
                self.check_report_sha256s[key], f"{key}_report_sha256"
            )
            for key in sorted(required)
        }
        if len(set(normalized_hashes.values())) != len(required):
            raise GovernedImprovementError(
                "sandbox evaluation check reports must be unique"
            )
        object.__setattr__(
            self, "check_results", MappingProxyType(normalized_results)
        )
        object.__setattr__(
            self, "check_report_sha256s", MappingProxyType(normalized_hashes)
        )
        object.__setattr__(
            self,
            "evaluated_at_utc",
            require_utc(self.evaluated_at_utc, "evaluated_at_utc"),
        )

    @property
    def outcome(self) -> EvaluationOutcome:
        return (
            EvaluationOutcome.PASSED
            if all(self.check_results.values())
            else EvaluationOutcome.REJECTED
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": EVALUATION_SCHEMA,
            "proposal_sha256": self.proposal_sha256,
            "evaluator_id": self.evaluator_id,
            "evaluated_at_utc": self.evaluated_at_utc.isoformat(),
            "outcome": self.outcome.value,
            "check_bundle_sha256": self.check_bundle_sha256,
            "check_results": dict(self.check_results),
            "check_report_sha256s": dict(self.check_report_sha256s),
            "authority_boundary": dict(authority_boundary()),
        }


@dataclass(frozen=True, slots=True)
class ImprovementWorkflowReceipt:
    """Workflow reference to local sandbox-proposal consent, never authority."""

    workflow_sha256: str
    draft_sha256: str
    owner_decision_sha256: str
    created_at_utc: datetime

    @classmethod
    def load(cls, path: Path) -> "ImprovementWorkflowReceipt":
        workflow_sha256, raw = _read_content_addressed_file(
            path, description="improvement workflow receipt"
        )
        document = _parse_record(raw)
        expected = {
            "authority",
            "automatic_paper_promotion_allowed",
            "created_at",
            "draft_sha256",
            "evaluation_state",
            "next_gate",
            "owner_decision_sha256",
            "owner_release_approval_required_after_evaluation",
            "promotion_state",
            "proposal_kind",
            "proposal_state",
            "schema_version",
        }
        if set(document) != expected:
            raise GovernedImprovementError("improvement workflow schema is not exact")
        if (
            document.get("schema_version") != WORKFLOW_RECEIPT_SCHEMA
            or document.get("proposal_kind") != ProposalKind.SOURCE_CHANGE.value
            or document.get("proposal_state") != "CREATED"
            or document.get("evaluation_state")
            != "AWAITING_SANDBOX_EVALUATION"
            or document.get("promotion_state") != "NOT_AUTHORIZED"
            or document.get("next_gate")
            != "IMMUTABLE_DIFF_SECURITY_REPLAY_ROLLBACK"
            or document.get("automatic_paper_promotion_allowed") is not False
            or document.get("owner_release_approval_required_after_evaluation")
            is not True
            or document.get("authority") != dict(_WORKFLOW_AUTHORITY)
        ):
            raise GovernedImprovementError(
                "improvement workflow authority or state is invalid"
            )
        return cls(
            workflow_sha256=workflow_sha256,
            draft_sha256=_require_sha256(
                document.get("draft_sha256"), "draft_sha256"
            ),
            owner_decision_sha256=_require_sha256(
                document.get("owner_decision_sha256"),
                "owner_decision_sha256",
            ),
            created_at_utc=_utc_text(document.get("created_at"), "created_at"),
        )


@dataclass(frozen=True, slots=True)
class OwnerDecisionEvidence:
    """Local consent to create one sandbox proposal; never release authority."""

    decision_sha256: str
    draft_sha256: str
    draft_id: str
    decided_at_utc: datetime
    document: Mapping[str, object]

    @classmethod
    def load(
        cls,
        path: Path,
        *,
        expected_decision_sha256: str,
        expected_draft_sha256: str,
        expected_draft_id: str,
        expected_parent: Path,
        draft_created_at_utc: datetime,
        workflow_created_at_utc: datetime,
        verified_at_utc: datetime,
    ) -> "OwnerDecisionEvidence":
        if Path(path).parent.absolute() != Path(expected_parent).absolute():
            raise GovernedImprovementError("owner decision path is unsafe")
        raw = _read_safe_file(path, description="owner decision")
        if not raw.endswith(b"\n"):
            raise GovernedImprovementError(
                "owner decision is not producer-canonical JSON"
            )
        document = _parse_record(raw[:-1])
        expected = {
            "schema_version",
            "decision_id",
            "decision",
            "draft_id",
            "draft_file_sha256",
            "source_commit",
            "decided_at_utc",
            "authority",
            "content_sha256",
        }
        if set(document) != expected:
            raise GovernedImprovementError("owner decision schema is not exact")
        material = {
            key: value for key, value in document.items() if key != "content_sha256"
        }
        claimed = _require_sha256(
            document.get("content_sha256"), "owner decision content_sha256"
        )
        actual = hashlib.sha256(_canonical_bytes(material) + b"\n").hexdigest()
        source_commit = document.get("source_commit")
        decision_id = document.get("decision_id")
        draft_sha256 = _require_sha256(
            document.get("draft_file_sha256"), "owner decision draft_file_sha256"
        )
        if (
            document.get("schema_version") != OWNER_DECISION_SCHEMA
            or document.get("decision") != "APPROVED_FOR_EXTERNAL_VALIDATION"
            or document.get("draft_id") != expected_draft_id
            or draft_sha256 != expected_draft_sha256
            or Path(path).name != f"{expected_draft_sha256}.json"
            or not isinstance(decision_id, str)
            or re.fullmatch(r"[0-9a-f]{16}", decision_id) is None
            or not isinstance(source_commit, str)
            or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", source_commit) is None
            or document.get("authority") != dict(_OWNER_DECISION_AUTHORITY)
            or not secrets.compare_digest(actual, claimed)
            or not secrets.compare_digest(claimed, expected_decision_sha256)
        ):
            raise GovernedImprovementError("owner decision binding is invalid")
        decided_at = _utc_text(document.get("decided_at_utc"), "decided_at_utc")
        draft_created_at = require_utc(draft_created_at_utc, "draft_created_at_utc")
        workflow_created_at = require_utc(
            workflow_created_at_utc, "workflow_created_at_utc"
        )
        verified_at = require_utc(verified_at_utc, "verified_at_utc")
        if (
            not draft_created_at <= decided_at <= workflow_created_at <= verified_at
            or workflow_created_at - decided_at > MAX_EVIDENCE_AGE
            or verified_at - workflow_created_at > MAX_EVIDENCE_AGE
        ):
            raise GovernedImprovementError("owner decision evidence is stale")
        return cls(
            decision_sha256=claimed,
            draft_sha256=draft_sha256,
            draft_id=expected_draft_id,
            decided_at_utc=decided_at,
            document=MappingProxyType(document),
        )


@dataclass(frozen=True, slots=True)
class SandboxCheckBundle:
    """Content-addressed check metadata from a credential-free evaluator."""

    workflow_sha256: str
    evaluator_id: str
    evaluated_at_utc: datetime
    check_results: Mapping[str, bool]
    check_report_sha256s: Mapping[str, str]
    bundle_sha256: str
    proposal_sha256: str
    candidate_sha256: str
    release_sha256: str
    document: Mapping[str, object]
    report_documents: Mapping[str, Mapping[str, object]]

    @classmethod
    def load(
        cls,
        path: Path,
        *,
        workflow_sha256: str,
        proposal_sha256: str,
        candidate_sha256: str,
        release_sha256: str,
        not_before_utc: datetime,
        verified_at_utc: datetime,
        report_root: Path | None = None,
    ) -> "SandboxCheckBundle":
        bundle_sha256, raw = _read_content_addressed_file(
            path, description="sandbox check bundle"
        )
        document = _parse_record(raw)
        expected = {
            "schema_version",
            "workflow_sha256",
            "proposal_sha256",
            "candidate_sha256",
            "release_sha256",
            "evaluator_id",
            "evaluated_at_utc",
            "check_results",
            "check_report_sha256s",
            "authority_boundary",
        }
        if set(document) != expected or document.get(
            "schema_version"
        ) != SANDBOX_CHECK_BUNDLE_SCHEMA:
            raise GovernedImprovementError("sandbox check bundle schema is invalid")
        if (
            document.get("workflow_sha256") != workflow_sha256
            or document.get("proposal_sha256") != proposal_sha256
            or document.get("candidate_sha256") != candidate_sha256
            or document.get("release_sha256") != release_sha256
        ):
            raise GovernedImprovementError(
                "sandbox check bundle proposal or release differs"
            )
        results = document.get("check_results")
        reports = document.get("check_report_sha256s")
        if not isinstance(results, dict) or not isinstance(reports, dict):
            raise GovernedImprovementError("sandbox check bundle checks are invalid")
        # Reuse the evaluation record's exact check and authority validation.
        validation = SandboxEvaluationEvidence(
            proposal_sha256=workflow_sha256,
            evaluator_id=cast(str, document.get("evaluator_id")),
            evaluated_at_utc=_utc_text(
                document.get("evaluated_at_utc"), "evaluated_at_utc"
            ),
            check_results=cast(Mapping[str, bool], results),
            check_report_sha256s=cast(Mapping[str, str], reports),
        )
        if document.get("authority_boundary") != dict(authority_boundary()):
            raise GovernedImprovementError(
                "sandbox check bundle authority boundary differs"
            )
        not_before = require_utc(not_before_utc, "not_before_utc")
        verified_at = require_utc(verified_at_utc, "verified_at_utc")
        if (
            validation.evaluated_at_utc < not_before
            or validation.evaluated_at_utc > verified_at
            or verified_at - validation.evaluated_at_utc > MAX_EVIDENCE_AGE
        ):
            raise GovernedImprovementError("sandbox check bundle evidence is stale")
        report_directory = (
            Path(report_root) if report_root is not None else Path(path).parent / "reports"
        )
        if report_directory.is_symlink():
            raise GovernedImprovementError("sandbox check report root is unsafe")
        try:
            resolved_report_directory = report_directory.resolve(strict=True)
            if (
                resolved_report_directory != report_directory.absolute()
                or not resolved_report_directory.is_dir()
            ):
                raise GovernedImprovementError(
                    "sandbox check report root is unsafe"
                )
        except OSError as exc:
            raise GovernedImprovementError(
                "sandbox check report root is unavailable"
            ) from exc
        report_documents: dict[str, Mapping[str, object]] = {}
        for check_name in REQUIRED_SANDBOX_CHECKS:
            expected_report_sha256 = validation.check_report_sha256s[check_name]
            report_sha256, report_raw = _read_content_addressed_file(
                resolved_report_directory / f"{expected_report_sha256}.json",
                description=f"{check_name} sandbox check report",
            )
            if not secrets.compare_digest(report_sha256, expected_report_sha256):
                raise GovernedImprovementError(
                    f"{check_name} sandbox check report hash differs"
                )
            report = _parse_record(report_raw)
            report_expected = {
                "schema_version",
                "workflow_sha256",
                "proposal_sha256",
                "candidate_sha256",
                "release_sha256",
                "evaluator_id",
                "check_name",
                "passed",
                "evaluated_at_utc",
                "authority_boundary",
            }
            report_time = _utc_text(
                report.get("evaluated_at_utc"), "check report evaluated_at_utc"
            )
            if (
                set(report) != report_expected
                or report.get("schema_version") != SANDBOX_CHECK_REPORT_SCHEMA
                or report.get("workflow_sha256") != workflow_sha256
                or report.get("proposal_sha256") != proposal_sha256
                or report.get("candidate_sha256") != candidate_sha256
                or report.get("release_sha256") != release_sha256
                or report.get("evaluator_id") != validation.evaluator_id
                or report.get("check_name") != check_name
                or report.get("passed") is not validation.check_results[check_name]
                or report_time != validation.evaluated_at_utc
                or report_time < not_before_utc
                or report.get("authority_boundary") != dict(authority_boundary())
            ):
                raise GovernedImprovementError(
                    f"{check_name} sandbox check report binding is invalid"
                )
            report_documents[check_name] = MappingProxyType(report)
        return cls(
            workflow_sha256=workflow_sha256,
            evaluator_id=validation.evaluator_id,
            evaluated_at_utc=validation.evaluated_at_utc,
            check_results=validation.check_results,
            check_report_sha256s=validation.check_report_sha256s,
            bundle_sha256=bundle_sha256,
            proposal_sha256=proposal_sha256,
            candidate_sha256=candidate_sha256,
            release_sha256=release_sha256,
            document=MappingProxyType(document),
            report_documents=MappingProxyType(report_documents),
        )


@dataclass(frozen=True, slots=True)
class StoredImprovementRecord:
    path: Path
    record_sha256: str
    document: Mapping[str, object]


class ImprovementArchive:
    """Content-addressed, append-only records under a dedicated state root."""

    def __init__(self, root: Path) -> None:
        self.root = _safe_external_state_path(root, description="archive root")
        self.root.mkdir(parents=True, exist_ok=True)
        if path_has_link_component(self.root) or not self.root.is_dir():
            raise GovernedImprovementError("archive root path is unsafe")

    def _directory(self, category: str) -> Path:
        require_identifier(category, "category")
        requested = self.root / category
        if path_has_link_component(requested):
            raise GovernedImprovementError("archive category cannot be a symlink")
        directory = canonical_path(requested)
        if self.root not in directory.parents:
            raise GovernedImprovementError("archive category escaped its root")
        return directory

    def publish(
        self, category: str, document: Mapping[str, object]
    ) -> StoredImprovementRecord:
        path = publish_content_addressed_json(self._directory(category), document)
        return self.read(category, path.stem)

    def read(self, category: str, record_sha256: str) -> StoredImprovementRecord:
        digest = _require_sha256(record_sha256, "record_sha256")
        directory = self._directory(category)
        path = directory / f"{digest}.json"
        try:
            resolved = path.resolve(strict=True)
            if (
                resolved != path
                or path.is_symlink()
                or not path.is_file()
                or directory not in resolved.parents
            ):
                raise GovernedImprovementError("archive record path is unsafe")
            raw = path.read_bytes()
        except OSError as exc:
            raise GovernedImprovementError("archive record is unavailable") from exc
        actual = hashlib.sha256(raw).hexdigest()
        if not secrets.compare_digest(actual, digest):
            raise GovernedImprovementError("archive record hash differs")
        document = _parse_record(raw)
        return StoredImprovementRecord(
            path=path,
            record_sha256=digest,
            document=MappingProxyType(document),
        )

    def publish_proposal(
        self, manifest: SandboxProposalManifest
    ) -> StoredImprovementRecord:
        if (
            manifest.proposal_kind is ProposalKind.SOURCE_CHANGE
            and manifest.source_base_sha256
            != _base_immutable_source_head_sha256()
        ):
            raise GovernedImprovementError(
                "source proposal predecessor is not the immutable external source base"
            )
        return self.publish("proposals", manifest.to_dict())

    def load_proposal(self, proposal_sha256: str) -> SandboxProposalManifest:
        record = self.read("proposals", proposal_sha256)
        return SandboxProposalManifest.from_dict(record.document)

    def publish_evaluation(
        self, evidence: SandboxEvaluationEvidence
    ) -> StoredImprovementRecord:
        self.load_proposal(evidence.proposal_sha256)
        return self.publish("evaluations", evidence.to_dict())


@dataclass(frozen=True, slots=True)
class ImprovementDecision:
    decision: str
    receipt: StoredImprovementRecord
    governance_evaluation: GovernanceEvaluation | None


class GovernedImprovementCoordinator:
    """Route passed records to existing gates; never implement a second gate."""

    def __init__(
        self,
        archive: ImprovementArchive,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.archive = archive
        self._clock = clock if clock is not None else lambda: datetime.now(UTC)

    def _verified_evaluation(
        self, proposal_sha256: str, evaluation_sha256: str
    ) -> SandboxEvaluationEvidence:
        document = self.archive.read("evaluations", evaluation_sha256).document
        expected = {
            "schema_version",
            "proposal_sha256",
            "evaluator_id",
            "evaluated_at_utc",
            "outcome",
            "check_bundle_sha256",
            "check_results",
            "check_report_sha256s",
            "authority_boundary",
        }
        if set(document) != expected or document.get("schema_version") != EVALUATION_SCHEMA:
            raise GovernedImprovementError("evaluation schema is invalid")
        results = document.get("check_results")
        hashes = document.get("check_report_sha256s")
        if not isinstance(results, dict) or not isinstance(hashes, dict):
            raise GovernedImprovementError("evaluation checks are invalid")
        evidence = SandboxEvaluationEvidence(
            proposal_sha256=cast(str, document["proposal_sha256"]),
            evaluator_id=cast(str, document["evaluator_id"]),
            evaluated_at_utc=_utc_text(
                document["evaluated_at_utc"], "evaluated_at_utc"
            ),
            check_results=cast(Mapping[str, bool], results),
            check_report_sha256s=cast(Mapping[str, str], hashes),
            check_bundle_sha256=cast(
                str | None, document["check_bundle_sha256"]
            ),
        )
        if (
            evidence.proposal_sha256 != proposal_sha256
            or document.get("outcome") != evidence.outcome.value
            or document.get("authority_boundary") != dict(authority_boundary())
        ):
            raise GovernedImprovementError("evaluation binding or authority differs")
        return evidence

    def _verify_passed_check_artifacts(
        self,
        *,
        proposal_sha256: str,
        manifest: SandboxProposalManifest,
        evidence: SandboxEvaluationEvidence,
    ) -> None:
        if evidence.check_bundle_sha256 is None:
            raise GovernedImprovementError(
                "passed sandbox evaluation lacks a verified check bundle"
            )
        bundle = self.archive.read(
            "check_bundles", evidence.check_bundle_sha256
        ).document
        expected_bundle = {
            "schema_version",
            "workflow_sha256",
            "proposal_sha256",
            "candidate_sha256",
            "release_sha256",
            "evaluator_id",
            "evaluated_at_utc",
            "check_results",
            "check_report_sha256s",
            "authority_boundary",
        }
        expected_release_sha256 = (
            manifest.source_base_sha256
            if manifest.proposal_kind is ProposalKind.SOURCE_CHANGE
            else manifest.existing_promotion_proposal_sha256
        )
        if manifest.parent_proposal_sha256 is None:
            raise GovernedImprovementError(
                "passed sandbox evaluation lacks an evidence-bound parent proposal"
            )
        parent = self.archive.load_proposal(manifest.parent_proposal_sha256)
        required_evidence = {
            evidence.check_bundle_sha256,
            *evidence.check_report_sha256s.values(),
        }
        if (
            parent.proposal_kind is not manifest.proposal_kind
            or parent.candidate_sha256 != manifest.candidate_sha256
            or parent.source_base_sha256 != manifest.source_base_sha256
            or parent.existing_promotion_proposal_sha256
            != manifest.existing_promotion_proposal_sha256
            or not set(parent.evidence_sha256s).issubset(manifest.evidence_sha256s)
            or not required_evidence.issubset(manifest.evidence_sha256s)
        ):
            raise GovernedImprovementError("proposal evidence lineage differs")
        bundle_time = _utc_text(bundle.get("evaluated_at_utc"), "evaluated_at_utc")
        now = require_utc(self._clock(), "verification clock")
        if (
            set(bundle) != expected_bundle
            or bundle.get("schema_version") != SANDBOX_CHECK_BUNDLE_SCHEMA
            or bundle.get("proposal_sha256") != manifest.parent_proposal_sha256
            or bundle.get("candidate_sha256") != manifest.candidate_sha256
            or bundle.get("release_sha256") != expected_release_sha256
            or bundle.get("evaluator_id") != evidence.evaluator_id
            or bundle_time != evidence.evaluated_at_utc
            or bundle.get("check_results") != dict(evidence.check_results)
            or bundle.get("check_report_sha256s")
            != dict(evidence.check_report_sha256s)
            or bundle.get("authority_boundary") != dict(authority_boundary())
            or evidence.evaluated_at_utc < manifest.created_at_utc
            or evidence.evaluated_at_utc > now
            or now - evidence.evaluated_at_utc > MAX_EVIDENCE_AGE
        ):
            raise GovernedImprovementError(
                "sandbox check bundle verification differs"
            )
        workflow_sha256 = _require_sha256(
            bundle.get("workflow_sha256"), "workflow_sha256"
        )
        for check_name in REQUIRED_SANDBOX_CHECKS:
            report = self.archive.read(
                "check_reports", evidence.check_report_sha256s[check_name]
            ).document
            expected_report = {
                "schema_version",
                "workflow_sha256",
                "proposal_sha256",
                "candidate_sha256",
                "release_sha256",
                "evaluator_id",
                "check_name",
                "passed",
                "evaluated_at_utc",
                "authority_boundary",
            }
            report_time = _utc_text(
                report.get("evaluated_at_utc"), "check report evaluated_at_utc"
            )
            if (
                set(report) != expected_report
                or report.get("schema_version") != SANDBOX_CHECK_REPORT_SCHEMA
                or report.get("workflow_sha256") != workflow_sha256
                or report.get("proposal_sha256") != manifest.parent_proposal_sha256
                or report.get("candidate_sha256") != manifest.candidate_sha256
                or report.get("release_sha256") != expected_release_sha256
                or report.get("evaluator_id") != evidence.evaluator_id
                or report.get("check_name") != check_name
                or report.get("passed") is not evidence.check_results[check_name]
                or report_time != evidence.evaluated_at_utc
                or report.get("authority_boundary") != dict(authority_boundary())
            ):
                raise GovernedImprovementError(
                    f"{check_name} sandbox check report verification differs"
                )

    def decide(
        self,
        *,
        proposal_sha256: str,
        evaluation_sha256: str,
        existing_promotion_proposal_path: Path | None = None,
        promotion_coordinator: AutomaticPromotionCoordinator | None = None,
    ) -> ImprovementDecision:
        manifest = self.archive.load_proposal(proposal_sha256)
        evidence = self._verified_evaluation(proposal_sha256, evaluation_sha256)
        if evidence.outcome is not EvaluationOutcome.PASSED:
            document: dict[str, object] = {
                "schema_version": DECISION_SCHEMA,
                "proposal_sha256": proposal_sha256,
                "evaluation_sha256": evaluation_sha256,
                "decision": "REJECTED_SANDBOX_CHECKS",
                "reason_codes": [
                    key for key, passed in evidence.check_results.items() if not passed
                ],
                "existing_governance_receipt_sha256": None,
                "resulting_stage": None,
                "owner_release_required": manifest.owner_release_required,
                "authority_boundary": dict(authority_boundary()),
            }
            return ImprovementDecision(
                decision="REJECTED_SANDBOX_CHECKS",
                receipt=self.archive.publish("decisions", document),
                governance_evaluation=None,
            )
        self._verify_passed_check_artifacts(
            proposal_sha256=proposal_sha256,
            manifest=manifest,
            evidence=evidence,
        )
        if manifest.owner_release_required:
            document = {
                "schema_version": DECISION_SCHEMA,
                "proposal_sha256": proposal_sha256,
                "evaluation_sha256": evaluation_sha256,
                "decision": OWNER_RELEASE_REQUIRED,
                "reason_codes": ["SOURCE_CHANGE_HAS_NO_RUNTIME_RELEASE_AUTHORITY"],
                "existing_governance_receipt_sha256": None,
                "resulting_stage": None,
                "owner_release_required": True,
                "sandbox_consent_scope": SANDBOX_PROPOSAL_CONSENT,
                "authority_boundary": dict(authority_boundary()),
            }
            return ImprovementDecision(
                decision=OWNER_RELEASE_REQUIRED,
                receipt=self.archive.publish("decisions", document),
                governance_evaluation=None,
            )
        if promotion_coordinator is None or existing_promotion_proposal_path is None:
            raise GovernedImprovementError(
                "artifact progression requires the existing promotion coordinator"
            )
        requested_gate_path = Path(existing_promotion_proposal_path)
        if requested_gate_path.is_symlink():
            raise GovernedImprovementError("existing promotion proposal path is unsafe")
        gate_path = requested_gate_path.resolve(strict=True)
        if not gate_path.is_file():
            raise GovernedImprovementError("existing promotion proposal path is unsafe")
        gate_raw = gate_path.read_bytes()
        gate_sha256 = hashlib.sha256(gate_raw).hexdigest()
        if not secrets.compare_digest(
            gate_sha256,
            cast(str, manifest.existing_promotion_proposal_sha256),
        ) or gate_path.stem != gate_sha256:
            raise GovernedImprovementError(
                "existing promotion proposal differs from sandbox lineage"
            )
        gate_document = _parse_record(gate_raw)
        gate_policy_sha256 = _require_sha256(
            gate_document.get("policy_content_sha256"), "policy_content_sha256"
        )
        gate_artifact_sha256 = _require_sha256(
            gate_document.get("artifact_sha256"), "artifact_sha256"
        )
        gate_artifact_id = require_identifier(
            cast(str, gate_document.get("artifact_id")), "artifact_id"
        )
        gate_source_hashes = gate_document.get("source_report_sha256s")
        gate_report_hashes = gate_document.get("gate_report_sha256s")
        if (
            not isinstance(gate_source_hashes, list)
            or not gate_source_hashes
            or any(not isinstance(value, str) for value in gate_source_hashes)
            or tuple(gate_source_hashes)
            != _normalized_hashes(tuple(gate_source_hashes), "source_report_sha256")
            or not isinstance(gate_report_hashes, dict)
            or not gate_report_hashes
            or any(not isinstance(key, str) for key in gate_report_hashes)
            or any(not isinstance(value, str) for value in gate_report_hashes.values())
        ):
            raise GovernedImprovementError(
                "existing promotion proposal evidence lineage is invalid"
            )
        normalized_gate_report_hashes = {
            require_identifier(key, "gate_name"): _require_sha256(
                value, f"{key}_report_sha256"
            )
            for key, value in sorted(gate_report_hashes.items())
        }
        if len(set(normalized_gate_report_hashes.values())) != len(
            normalized_gate_report_hashes
        ):
            raise GovernedImprovementError(
                "existing promotion proposal gate evidence is duplicate"
            )
        evaluation, governance_receipt_path = promotion_coordinator.process(gate_path)
        evaluation_receipt_sha256 = _require_sha256(
            evaluation.receipt_sha256, "governance evaluation receipt_sha256"
        )
        evaluation_artifact_id = require_identifier(
            evaluation.artifact_id, "governance evaluation artifact_id"
        )
        require_identifier(evaluation.evidence_id, "governance evaluation evidence_id")
        if (
            evaluation.prior_stage not in _SAFE_ADAPTIVE_STAGES
            or evaluation.resulting_stage not in _SAFE_ADAPTIVE_STAGES
            or not isinstance(evaluation.revision, int)
            or isinstance(evaluation.revision, bool)
            or evaluation.revision < 1
            or not evaluation.reason_codes
        ):
            raise GovernedImprovementError("existing governance returned an unknown stage")
        normalized_reason_codes = tuple(
            require_identifier(reason, "governance reason_code")
            for reason in evaluation.reason_codes
        )
        if normalized_reason_codes != evaluation.reason_codes:
            raise GovernedImprovementError("existing governance reasons are invalid")
        requested_receipt_path = Path(governance_receipt_path)
        if requested_receipt_path.is_symlink():
            raise GovernedImprovementError("existing governance receipt path is unsafe")
        receipt_path = requested_receipt_path.resolve(strict=True)
        receipt_raw = receipt_path.read_bytes()
        governance_receipt_sha256 = hashlib.sha256(receipt_raw).hexdigest()
        if receipt_path.stem != governance_receipt_sha256:
            raise GovernedImprovementError(
                "existing governance receipt is not content addressed"
            )
        governance_receipt = _parse_record(receipt_raw)
        expected_governance_receipt = {
            "schema_version",
            "proposal_sha256",
            "policy_content_sha256",
            "artifact_id",
            "artifact_sha256",
            "prior_stage",
            "resulting_stage",
            "outcome",
            "reason_codes",
            "governance_receipt_sha256",
            "source_report_sha256s",
            "gate_report_sha256s",
            "live_money_authority",
            "paper_order_authority",
            "secret_values_included",
        }
        if (
            set(governance_receipt) != expected_governance_receipt
            or governance_receipt.get("schema_version")
            != "adaptive-machine-promotion-receipt-v1"
            or governance_receipt.get("proposal_sha256") != gate_sha256
            or governance_receipt.get("policy_content_sha256")
            != gate_policy_sha256
            or governance_receipt.get("artifact_id") != evaluation_artifact_id
            or governance_receipt.get("artifact_id")
            != gate_artifact_id
            or governance_receipt.get("artifact_sha256")
            != gate_artifact_sha256
            or governance_receipt.get("artifact_sha256")
            != manifest.candidate_sha256
            or governance_receipt.get("prior_stage")
            != evaluation.prior_stage.value
            or governance_receipt.get("resulting_stage")
            != evaluation.resulting_stage.value
            or governance_receipt.get("outcome") != evaluation.outcome.value
            or governance_receipt.get("reason_codes")
            != list(evaluation.reason_codes)
            or governance_receipt.get("governance_receipt_sha256")
            != evaluation_receipt_sha256
            or governance_receipt.get("source_report_sha256s")
            != gate_source_hashes
            or governance_receipt.get("gate_report_sha256s")
            != normalized_gate_report_hashes
            or governance_receipt.get("paper_order_authority")
            != "NONE_CONTROL_PLANE_ONLY"
            or governance_receipt.get("live_money_authority")
            != "STRUCTURALLY_FORBIDDEN"
            or governance_receipt.get("secret_values_included") is not False
        ):
            raise GovernedImprovementError(
                "existing governance receipt authority or lineage differs"
            )
        document = {
            "schema_version": DECISION_SCHEMA,
            "proposal_sha256": proposal_sha256,
            "evaluation_sha256": evaluation_sha256,
            "decision": "DELEGATED_TO_EXISTING_GOVERNANCE",
            "reason_codes": list(evaluation.reason_codes),
            "existing_governance_receipt_sha256": governance_receipt_sha256,
            "resulting_stage": evaluation.resulting_stage.value,
            "owner_release_required": False,
            "authority_boundary": dict(authority_boundary()),
        }
        return ImprovementDecision(
            decision="DELEGATED_TO_EXISTING_GOVERNANCE",
            receipt=self.archive.publish("decisions", document),
            governance_evaluation=evaluation,
        )

    def rollback_to_no_trade(
        self,
        *,
        registry: ImmutableModelRegistry,
        lease: PromotionLease,
        reason_code: str,
        triggering_proposal_sha256: str | None = None,
    ) -> tuple[ActiveModelPointer, StoredImprovementRecord]:
        require_identifier(reason_code, "reason_code")
        if triggering_proposal_sha256 is not None:
            self.archive.load_proposal(triggering_proposal_sha256)
        prior = registry.active_pointer()
        pointer = registry.rollback_to_no_trade(
            reason_code=reason_code,
            lease=lease,
        )
        if (
            pointer.artifact_id != NO_TRADE
            or pointer.artifact_sha256 is not None
            or pointer.lifecycle_state != NO_TRADE
        ):
            raise GovernedImprovementError("registry rollback did not select NO_TRADE")
        document: dict[str, object] = {
            "schema_version": ROLLBACK_RECEIPT_SCHEMA,
            "occurred_at_utc": require_utc(
                pointer.updated_at_utc, "updated_at_utc"
            ).isoformat(),
            "reason_code": reason_code,
            "triggering_proposal_sha256": triggering_proposal_sha256,
            "previous_artifact_id": prior.artifact_id,
            "previous_artifact_sha256": prior.artifact_sha256,
            "selected_artifact_id": NO_TRADE,
            "selected_artifact_sha256": None,
            "restoration_authority": "EXISTING_REGISTRY_GATES_ONLY",
            "authority_boundary": dict(authority_boundary()),
        }
        return pointer, self.archive.publish("rollbacks", document)


@dataclass(frozen=True, slots=True)
class WorkflowConsumption:
    workflow_sha256: str
    proposal: StoredImprovementRecord
    consumption_receipt: StoredImprovementRecord
    evaluation: StoredImprovementRecord | None
    decision: ImprovementDecision | None


class ImprovementWorkflowConsumer:
    """Turn one exported dashboard workflow into inert governed records.

    The current dashboard workflow contract describes source changes only.
    Its local receipt consents only to an inert sandbox proposal. It is not
    owner authentication and cannot authorize promotion or source release.
    Model and strategy-data progression remains available through
    :meth:`GovernedImprovementCoordinator.decide`, which delegates solely to
    the existing sealed adaptive-governance coordinator.
    """

    def __init__(
        self,
        archive: ImprovementArchive,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.archive = archive
        self._clock = clock if clock is not None else lambda: datetime.now(UTC)
        self.coordinator = GovernedImprovementCoordinator(
            archive, clock=self._clock
        )

    def _existing_staged_consumption(
        self, workflow_sha256: str
    ) -> WorkflowConsumption | None:
        directory = self.archive._directory("workflow_consumptions")
        if not directory.exists():
            return None
        matching: list[StoredImprovementRecord] = []
        for path in sorted(directory.glob("*.json")):
            record = self.archive.read("workflow_consumptions", path.stem)
            if record.document.get("workflow_sha256") == workflow_sha256:
                matching.append(record)
        if any(
            record.document.get("status")
            != "PROPOSAL_CREATED_AWAITING_SANDBOX_EVALUATION"
            for record in matching
        ):
            raise GovernedImprovementError("workflow was already consumed")
        if not matching:
            return None
        if len(matching) != 1:
            raise GovernedImprovementError("workflow consumption evidence is duplicate")
        proposal_sha256 = _require_sha256(
            matching[0].document.get("proposal_sha256"), "proposal_sha256"
        )
        proposal = self.archive.read("proposals", proposal_sha256)
        return WorkflowConsumption(
            workflow_sha256=workflow_sha256,
            proposal=proposal,
            consumption_receipt=matching[0],
            evaluation=None,
            decision=None,
        )

    @staticmethod
    def _validated_draft(
        draft_path: Path, *, expected_sha256: str
    ) -> dict[str, object]:
        draft_sha256, raw = _read_content_addressed_file(
            draft_path, description="framework draft"
        )
        if draft_sha256 != expected_sha256:
            raise GovernedImprovementError(
                "framework draft differs from workflow lineage"
            )
        canonical_raw = raw[:-1] if raw.endswith(b"\n") else raw
        document = _parse_record(canonical_raw)
        try:
            return validate_framework_draft(document)
        except BrainOperatorError as exc:
            raise GovernedImprovementError("framework draft is invalid") from exc

    @staticmethod
    def _draft_lineage(document: Mapping[str, object]) -> tuple[str, tuple[str, ...]]:
        amendment = document.get("amendment_prep")
        transcript = document.get("tests_run_transcript")
        if not isinstance(amendment, Mapping) or not isinstance(transcript, list):
            raise GovernedImprovementError("framework draft lineage is incomplete")
        source_base_sha256 = _require_sha256(
            amendment.get("predecessor_manifest_sha256"),
            "predecessor_manifest_sha256",
        )
        candidate_manifest_sha256 = _require_sha256(
            amendment.get("candidate_manifest_sha256"),
            "candidate_manifest_sha256",
        )
        output_hashes: list[str] = []
        for row in transcript:
            if not isinstance(row, Mapping):
                raise GovernedImprovementError(
                    "framework draft check lineage is invalid"
                )
            output_hashes.append(
                _require_sha256(row.get("output_sha256"), "output_sha256")
            )
        return source_base_sha256, tuple(
            sorted(set((candidate_manifest_sha256, *output_hashes)))
        )

    def ingest(
        self,
        *,
        workflow_receipt_path: Path,
        draft_path: Path,
        owner_decision_path: Path | None = None,
    ) -> WorkflowConsumption:
        workflow = ImprovementWorkflowReceipt.load(workflow_receipt_path)
        draft = self._validated_draft(
            draft_path, expected_sha256=workflow.draft_sha256
        )
        source_base_sha256, draft_evidence = self._draft_lineage(draft)
        if source_base_sha256 != _base_immutable_source_head_sha256():
            raise GovernedImprovementError(
                "framework draft predecessor is not the immutable external source base"
            )
        draft_id = draft.get("draft_id")
        if not isinstance(draft_id, str):
            raise GovernedImprovementError("framework draft identity is invalid")
        draft_created_at = _utc_text(
            draft.get("created_at_utc"), "draft created_at_utc"
        )
        expected_owner_path = (
            self.archive.root.parent
            / "brain"
            / "approvals"
            / "owner-decisions"
            / f"{workflow.draft_sha256}.json"
        )
        selected_owner_path = (
            expected_owner_path
            if owner_decision_path is None
            else Path(owner_decision_path)
        )
        if selected_owner_path.absolute() != expected_owner_path.absolute():
            raise GovernedImprovementError("owner decision path is unsafe")
        owner_decision = OwnerDecisionEvidence.load(
            selected_owner_path,
            expected_decision_sha256=workflow.owner_decision_sha256,
            expected_draft_sha256=workflow.draft_sha256,
            expected_draft_id=draft_id,
            expected_parent=expected_owner_path.parent,
            draft_created_at_utc=draft_created_at,
            workflow_created_at_utc=workflow.created_at_utc,
            verified_at_utc=require_utc(self._clock(), "verification clock"),
        )
        existing = self._existing_staged_consumption(workflow.workflow_sha256)
        if existing is not None:
            return existing
        workflow_raw = _read_safe_file(
            workflow_receipt_path, description="improvement workflow receipt"
        )
        workflow_record = self.archive.publish(
            "workflow_receipts", _parse_record(workflow_raw)
        )
        if workflow_record.record_sha256 != workflow.workflow_sha256:
            raise GovernedImprovementError("workflow receipt archive hash differs")
        owner_record = self.archive.publish(
            "owner_decisions", dict(owner_decision.document)
        )
        proposal = self.archive.publish_proposal(
            SandboxProposalManifest(
                proposal_id=f"workflow_{workflow.workflow_sha256[:24]}",
                proposal_kind=ProposalKind.SOURCE_CHANGE,
                candidate_sha256=workflow.draft_sha256,
                evidence_sha256s=tuple(
                    sorted(
                        set(
                            (
                                workflow.workflow_sha256,
                                workflow.draft_sha256,
                                workflow.owner_decision_sha256,
                                owner_record.record_sha256,
                                *draft_evidence,
                            )
                        )
                    )
                ),
                created_at_utc=workflow.created_at_utc,
                source_base_sha256=source_base_sha256,
                rollback=RollbackMetadata(
                    previous_artifact_id=None,
                    previous_artifact_sha256=None,
                    previous_release_sha256=source_base_sha256,
                ),
            )
        )
        consumption = self.archive.publish(
            "workflow_consumptions",
            {
                "schema_version": WORKFLOW_CONSUMPTION_SCHEMA,
                "workflow_sha256": workflow.workflow_sha256,
                "draft_sha256": workflow.draft_sha256,
                "owner_decision_sha256": workflow.owner_decision_sha256,
                "owner_decision_record_sha256": owner_record.record_sha256,
                "consent_scope": SANDBOX_PROPOSAL_CONSENT,
                "proposal_sha256": proposal.record_sha256,
                "status": "PROPOSAL_CREATED_AWAITING_SANDBOX_EVALUATION",
                "owner_release_required_after_evaluation": True,
                "automatic_paper_promotion_allowed": False,
                "authority_boundary": dict(authority_boundary()),
            },
        )
        return WorkflowConsumption(
            workflow_sha256=workflow.workflow_sha256,
            proposal=proposal,
            consumption_receipt=consumption,
            evaluation=None,
            decision=None,
        )

    def consume(
        self,
        *,
        workflow_receipt_path: Path,
        draft_path: Path,
        sandbox_check_bundle_path: Path | None = None,
        owner_decision_path: Path | None = None,
        sandbox_check_report_root: Path | None = None,
    ) -> WorkflowConsumption:
        staged = self.ingest(
            workflow_receipt_path=workflow_receipt_path,
            draft_path=draft_path,
            owner_decision_path=owner_decision_path,
        )
        if sandbox_check_bundle_path is None:
            return staged
        bundle = SandboxCheckBundle.load(
            sandbox_check_bundle_path,
            workflow_sha256=staged.workflow_sha256,
            proposal_sha256=staged.proposal.record_sha256,
            candidate_sha256=cast(str, staged.proposal.document["candidate_sha256"]),
            release_sha256=cast(str, staged.proposal.document["source_base_sha256"]),
            not_before_utc=_utc_text(
                staged.proposal.document["created_at_utc"], "proposal created_at_utc"
            ),
            verified_at_utc=require_utc(self._clock(), "verification clock"),
            report_root=sandbox_check_report_root,
        )
        for check_name, report_document in bundle.report_documents.items():
            report = self.archive.publish(
                "check_reports", dict(report_document)
            )
            if report.record_sha256 != bundle.check_report_sha256s[check_name]:
                raise GovernedImprovementError(
                    f"{check_name} sandbox check report archive hash differs"
                )
        bundle_record = self.archive.publish(
            "check_bundles", dict(bundle.document)
        )
        if bundle_record.record_sha256 != bundle.bundle_sha256:
            raise GovernedImprovementError("sandbox check bundle archive hash differs")
        staged_manifest = self.archive.load_proposal(staged.proposal.record_sha256)
        evidence_bound_proposal = self.archive.publish_proposal(
            SandboxProposalManifest(
                proposal_id=f"evaluated_{bundle.bundle_sha256[:24]}",
                proposal_kind=staged_manifest.proposal_kind,
                candidate_sha256=staged_manifest.candidate_sha256,
                evidence_sha256s=tuple(
                    sorted(
                        set(
                            (
                                *staged_manifest.evidence_sha256s,
                                bundle.bundle_sha256,
                                *bundle.check_report_sha256s.values(),
                            )
                        )
                    )
                ),
                created_at_utc=staged_manifest.created_at_utc,
                rollback=staged_manifest.rollback,
                parent_proposal_sha256=staged.proposal.record_sha256,
                source_base_sha256=staged_manifest.source_base_sha256,
                existing_promotion_proposal_sha256=(
                    staged_manifest.existing_promotion_proposal_sha256
                ),
            )
        )
        evaluation = self.archive.publish_evaluation(
            SandboxEvaluationEvidence(
                proposal_sha256=evidence_bound_proposal.record_sha256,
                evaluator_id=bundle.evaluator_id,
                check_results=bundle.check_results,
                check_report_sha256s=bundle.check_report_sha256s,
                evaluated_at_utc=bundle.evaluated_at_utc,
                check_bundle_sha256=bundle.bundle_sha256,
            )
        )
        decision = self.coordinator.decide(
            proposal_sha256=evidence_bound_proposal.record_sha256,
            evaluation_sha256=evaluation.record_sha256,
        )
        completed = self.archive.publish(
            "workflow_consumptions",
            {
                "schema_version": WORKFLOW_CONSUMPTION_SCHEMA,
                "workflow_sha256": staged.workflow_sha256,
                "draft_sha256": ImprovementWorkflowReceipt.load(
                    workflow_receipt_path
                ).draft_sha256,
                "owner_decision_sha256": ImprovementWorkflowReceipt.load(
                    workflow_receipt_path
                ).owner_decision_sha256,
                "consent_scope": SANDBOX_PROPOSAL_CONSENT,
                "sandbox_proposal_sha256": staged.proposal.record_sha256,
                "proposal_sha256": evidence_bound_proposal.record_sha256,
                "evaluation_sha256": evaluation.record_sha256,
                "check_bundle_sha256": bundle.bundle_sha256,
                "decision_receipt_sha256": decision.receipt.record_sha256,
                "status": decision.decision,
                "owner_release_required_after_evaluation": True,
                "automatic_paper_promotion_allowed": False,
                "authority_boundary": dict(authority_boundary()),
            },
        )
        return WorkflowConsumption(
            workflow_sha256=staged.workflow_sha256,
            proposal=evidence_bound_proposal,
            consumption_receipt=completed,
            evaluation=evaluation,
            decision=decision,
        )


def consume_workflow_receipt(
    *,
    state_root: Path,
    workflow_receipt_path: Path,
    draft_path: Path,
    sandbox_check_bundle_path: Path | None = None,
    owner_decision_path: Path | None = None,
    sandbox_check_report_root: Path | None = None,
    clock: Callable[[], datetime] | None = None,
) -> WorkflowConsumption:
    """Stable paper-only entrypoint for an exported dashboard workflow."""

    selected_state_root = _safe_external_state_path(
        state_root, description="state root"
    )
    archive = ImprovementArchive(selected_state_root / "improvement")
    return ImprovementWorkflowConsumer(archive, clock=clock).consume(
        workflow_receipt_path=workflow_receipt_path,
        draft_path=draft_path,
        sandbox_check_bundle_path=sandbox_check_bundle_path,
        owner_decision_path=owner_decision_path,
        sandbox_check_report_root=sandbox_check_report_root,
    )


def main(
    argv: list[str] | None = None,
    *,
    clock: Callable[[], datetime] | None = None,
) -> int:
    parser = argparse.ArgumentParser(
        description="Consume one sanitized improvement workflow without release authority."
    )
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--workflow-receipt", type=Path, required=True)
    parser.add_argument("--draft", type=Path, required=True)
    parser.add_argument("--sandbox-check-bundle", type=Path)
    parser.add_argument("--owner-decision", type=Path)
    parser.add_argument("--sandbox-check-report-root", type=Path)
    args = parser.parse_args(argv)
    try:
        result = consume_workflow_receipt(
            state_root=args.state_root,
            workflow_receipt_path=args.workflow_receipt,
            draft_path=args.draft,
            sandbox_check_bundle_path=args.sandbox_check_bundle,
            owner_decision_path=args.owner_decision,
            sandbox_check_report_root=args.sandbox_check_report_root,
            clock=clock,
        )
    except (GovernedImprovementError, ValueError):
        print(
            json.dumps(
                {
                    "schema_version": WORKFLOW_CONSUMPTION_SCHEMA,
                    "status": "REJECTED_FAIL_CLOSED",
                    "reason_code": "WORKFLOW_OR_EVALUATION_INVALID",
                    "authority_boundary": dict(authority_boundary()),
                },
                sort_keys=True,
            )
        )
        return 2
    print(
        json.dumps(
            {
                "schema_version": WORKFLOW_CONSUMPTION_SCHEMA,
                "status": (
                    result.decision.decision
                    if result.decision is not None
                    else "PROPOSAL_CREATED_AWAITING_SANDBOX_EVALUATION"
                ),
                "workflow_sha256": result.workflow_sha256,
                "proposal_sha256": result.proposal.record_sha256,
                "evaluation_sha256": (
                    None
                    if result.evaluation is None
                    else result.evaluation.record_sha256
                ),
                "decision_receipt_sha256": (
                    None
                    if result.decision is None
                    else result.decision.receipt.record_sha256
                ),
                "authority_boundary": dict(authority_boundary()),
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
