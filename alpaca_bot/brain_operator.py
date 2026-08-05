"""Bot-side boundary for the external Phase 8 research operator.

The operator is a separate scheduled agent.  This module never invokes an
agent, model, shell, Git, broker, provider, or network.  It exposes a fixed
read-only evidence manifest and validates data-only grammar proposals,
attribution reports, and inert framework-change drafts into fixed runtime
directories.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import tempfile
from typing import Mapping, Sequence, cast

from .evolution.domain import canonical_json, require_identifier, require_int, require_sha256
from .evolution.grammar import (
    GrammarGenome,
    GrammarSearchPrior,
    StrategyGrammarArtifact,
    load_grammar_artifact,
    publish_grammar_artifact,
    strict_json_object,
)
from .evolution.grammar_interpreter import (
    MAX_GRAMMAR_ARTIFACT_BYTES,
    SealedGrammarInterpreter,
)


OPERATOR_SYNC_SCHEMA = "brain-operator-sync-v1"
ATTRIBUTION_REPORT_SCHEMA = "brain-attribution-report-v1"
FRAMEWORK_DRAFT_SCHEMA = "framework-change-draft-v1"
PROPOSAL_INTAKE_RECEIPT_SCHEMA = "grammar-proposal-intake-receipt-v1"
MAX_OPERATOR_INPUT_BYTES = 512 * 1024
MAX_ATTRIBUTION_REPORTS = 256
MAX_PROPOSALS_PER_CAMPAIGN = 8
MAX_PROPOSAL_RECEIPTS = 10_000
MAX_EVIDENCE_FILES = 10_000
MAX_EVIDENCE_FILE_BYTES = 5 * 1024 * 1024
MAX_DRAFT_DIFF_CHARS = 300_000
MAX_TRANSCRIPT_CHARS = 100_000

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_REVISION = re.compile(r"^r[0-9]{1,4}$")
_SECRET_VALUE = re.compile(
    r"(?i)(?:api[_-]?key|secret[_-]?key|password|authorization|bearer)\s*[:=]\s*"
    r"[^\s<>{}\[\],]{8,}"
)
_ATTRIBUTION_FACTORS = frozenset(
    {"entry", "filter_composition", "exit", "stop", "sizing"}
)
_ATTRIBUTION_DIRECTIONS = frozenset(
    {"INCREASE_EXPLORATION", "DECREASE_EXPLORATION", "NEUTRAL"}
)
_EVIDENCE_ROOTS = (
    PurePosixPath("autonomy/session_evidence"),
    PurePosixPath("evolution/archive"),
    PurePosixPath("brain/failure_ledger"),
    PurePosixPath("brain/strategy_performance"),
    PurePosixPath("brain/lessons"),
    PurePosixPath("research/fixtures"),
)


class BrainOperatorError(RuntimeError):
    """External-operator input failed the fixed bot-side boundary."""


def _canonical_bytes(value: Mapping[str, object]) -> bytes:
    return (canonical_json(dict(value)) + "\n").encode("ascii")


def _publish(root: Path, value: Mapping[str, object]) -> Path:
    destination_root = Path(root).resolve()
    destination_root.mkdir(parents=True, exist_ok=True)
    if destination_root.is_symlink() or not destination_root.is_dir():
        raise BrainOperatorError("operator archive root is unsafe")
    raw = _canonical_bytes(value)
    digest = hashlib.sha256(raw).hexdigest()
    destination = destination_root / f"{digest}.json"
    if destination.exists():
        if destination.is_file() and not destination.is_symlink() and destination.read_bytes() == raw:
            return destination
        raise BrainOperatorError("operator archive has an immutable conflict")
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
                raise BrainOperatorError("operator archive has an immutable conflict") from None
        return destination
    finally:
        temporary.unlink(missing_ok=True)


def _read_input(path: Path, *, description: str, maximum: int = MAX_OPERATOR_INPUT_BYTES) -> bytes:
    supplied = Path(path)
    if supplied.is_symlink():
        raise BrainOperatorError(f"{description} input is unavailable or unsafe")
    candidate = supplied.resolve()
    if not candidate.is_file():
        raise BrainOperatorError(f"{description} input is unavailable or unsafe")
    try:
        raw = candidate.read_bytes()
    except OSError as exc:
        raise BrainOperatorError(f"{description} input is unreadable") from exc
    if not 1 <= len(raw) <= maximum:
        raise BrainOperatorError(f"{description} input size is invalid")
    return raw


def _safe_text(value: object, *, field: str, maximum: int, one_line: bool = False) -> str:
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise BrainOperatorError(f"{field} text is invalid")
    if any(ord(character) < 32 and character not in "\n\r\t" for character in value):
        raise BrainOperatorError(f"{field} contains forbidden control characters")
    if "\x00" in value or _SECRET_VALUE.search(value):
        raise BrainOperatorError(f"{field} contains forbidden private material")
    if one_line and ("\n" in value or "\r" in value):
        raise BrainOperatorError(f"{field} must be one line")
    if one_line and re.search(r"(?i)(?:https?://|www\.)", value):
        raise BrainOperatorError(f"{field} cannot contain URLs")
    return value


def _utc_text(value: object, *, field: str) -> str:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise BrainOperatorError(f"{field} must be explicit UTC")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise BrainOperatorError(f"{field} must be valid UTC") from exc
    if parsed.tzinfo is None:
        raise BrainOperatorError(f"{field} must be timezone-aware")
    return parsed.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _hash_list(value: object, *, field: str, allow_empty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise BrainOperatorError(f"{field} must be an array")
    if any(not isinstance(item, str) for item in value):
        raise BrainOperatorError(f"{field} must contain hashes")
    result = tuple(value)
    if (not allow_empty and not result) or tuple(sorted(set(result))) != result:
        raise BrainOperatorError(f"{field} must be sorted and unique")
    try:
        for digest in result:
            require_sha256(cast(str, digest), field=field)
    except ValueError as exc:
        raise BrainOperatorError(f"{field} contains an invalid hash") from exc
    return cast(tuple[str, ...], result)


def _content_integrity(document: Mapping[str, object], *, description: str) -> None:
    integrity = document.get("integrity")
    if not isinstance(integrity, Mapping) or set(integrity) != {
        "algorithm",
        "scope",
        "content_sha256",
        "content_address",
    }:
        raise BrainOperatorError(f"{description} integrity schema is invalid")
    material = {key: value for key, value in document.items() if key != "integrity"}
    digest = hashlib.sha256(
        json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
    ).hexdigest()
    if (
        integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_sha256") != digest
        or integrity.get("content_address") != f"sha256:{digest}"
    ):
        raise BrainOperatorError(f"{description} content integrity differs")


def seal_operator_document(material: Mapping[str, object]) -> dict[str, object]:
    document = dict(material)
    digest = hashlib.sha256(
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
    ).hexdigest()
    document["integrity"] = {
        "algorithm": "sha256",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": digest,
        "content_address": f"sha256:{digest}",
    }
    return document


def validate_attribution_report(document: Mapping[str, object]) -> dict[str, object]:
    if set(document) != {
        "schema_version",
        "report_scope",
        "subject_id",
        "created_at_utc",
        "source_evidence_sha256s",
        "summary",
        "search_observations",
        "authority",
        "integrity",
    }:
        raise BrainOperatorError("attribution report schema is not exact")
    if document.get("schema_version") != ATTRIBUTION_REPORT_SCHEMA:
        raise BrainOperatorError("attribution report schema_version is unsupported")
    if document.get("report_scope") not in {"SESSION", "CAMPAIGN"}:
        raise BrainOperatorError("attribution report scope is invalid")
    try:
        require_identifier(cast(str, document.get("subject_id")), field="subject_id")
    except ValueError as exc:
        raise BrainOperatorError("attribution report subject_id is invalid") from exc
    _utc_text(document.get("created_at_utc"), field="created_at_utc")
    source_hashes = _hash_list(
        document.get("source_evidence_sha256s"),
        field="source_evidence_sha256s",
    )
    _safe_text(document.get("summary"), field="summary", maximum=512, one_line=True)
    observations = document.get("search_observations")
    if not isinstance(observations, list) or len(observations) > 32:
        raise BrainOperatorError("attribution search observations are invalid")
    for observation in observations:
        if not isinstance(observation, Mapping) or set(observation) != {
            "factor",
            "direction",
            "weight_bps",
            "evidence_sha256s",
        }:
            raise BrainOperatorError("attribution observation schema is not exact")
        if observation.get("factor") not in _ATTRIBUTION_FACTORS:
            raise BrainOperatorError("attribution factor is not allowlisted")
        if observation.get("direction") not in _ATTRIBUTION_DIRECTIONS:
            raise BrainOperatorError("attribution direction is invalid")
        try:
            weight = require_int(observation.get("weight_bps"), field="weight_bps")
        except ValueError as exc:
            raise BrainOperatorError("attribution weight is invalid") from exc
        if not 0 <= weight <= 5_000:
            raise BrainOperatorError("attribution weight exceeds its fixed bound")
        evidence = _hash_list(
            observation.get("evidence_sha256s"),
            field="observation evidence_sha256s",
        )
        if not set(evidence) <= set(source_hashes):
            raise BrainOperatorError("attribution observation lost evidence lineage")
    authority = document.get("authority")
    if authority != {
        "search_prior_only": True,
        "arena_entry_authority": "NONE",
        "paper_order_authority": "NONE",
        "runtime_source_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }:
        raise BrainOperatorError("attribution report authority is invalid")
    _content_integrity(document, description="attribution report")
    return dict(document)


def validate_framework_draft(document: Mapping[str, object]) -> dict[str, object]:
    if set(document) != {
        "schema_version",
        "draft_id",
        "created_at_utc",
        "summary",
        "diff",
        "tests_run_transcript",
        "amendment_prep",
        "authority",
        "integrity",
    }:
        raise BrainOperatorError("framework draft schema is not exact")
    if document.get("schema_version") != FRAMEWORK_DRAFT_SCHEMA:
        raise BrainOperatorError("framework draft schema_version is unsupported")
    try:
        require_identifier(cast(str, document.get("draft_id")), field="draft_id")
    except ValueError as exc:
        raise BrainOperatorError("framework draft_id is invalid") from exc
    _utc_text(document.get("created_at_utc"), field="created_at_utc")
    _safe_text(document.get("summary"), field="summary", maximum=512, one_line=True)
    _safe_text(document.get("diff"), field="diff", maximum=MAX_DRAFT_DIFF_CHARS)
    transcript = document.get("tests_run_transcript")
    if not isinstance(transcript, list) or not transcript or len(transcript) > 128:
        raise BrainOperatorError("draft tests-run transcript is invalid")
    total_transcript_chars = 0
    for row in transcript:
        if not isinstance(row, Mapping) or set(row) != {
            "command",
            "exit_code",
            "output_sha256",
            "output_tail",
        }:
            raise BrainOperatorError("draft transcript row schema is not exact")
        command = _safe_text(row.get("command"), field="transcript command", maximum=2_048, one_line=True)
        output_tail = _safe_text(row.get("output_tail"), field="transcript output_tail", maximum=20_000)
        total_transcript_chars += len(command) + len(output_tail)
        try:
            exit_code = require_int(row.get("exit_code"), field="exit_code")
            require_sha256(cast(str, row.get("output_sha256")), field="output_sha256")
        except ValueError as exc:
            raise BrainOperatorError("draft transcript row is invalid") from exc
        if not 0 <= exit_code <= 255:
            raise BrainOperatorError("draft transcript exit_code is invalid")
    if total_transcript_chars > MAX_TRANSCRIPT_CHARS:
        raise BrainOperatorError("draft transcript exceeds its fixed bound")
    amendment = document.get("amendment_prep")
    if not isinstance(amendment, Mapping) or set(amendment) != {
        "proposed_revision",
        "predecessor_manifest_sha256",
        "candidate_manifest_sha256",
        "authority_changes_declared",
    }:
        raise BrainOperatorError("draft amendment prep schema is not exact")
    if not isinstance(amendment.get("proposed_revision"), str) or _REVISION.fullmatch(
        cast(str, amendment.get("proposed_revision"))
    ) is None:
        raise BrainOperatorError("draft proposed revision is invalid")
    try:
        require_sha256(
            cast(str, amendment.get("predecessor_manifest_sha256")),
            field="predecessor_manifest_sha256",
        )
        require_sha256(
            cast(str, amendment.get("candidate_manifest_sha256")),
            field="candidate_manifest_sha256",
        )
    except ValueError as exc:
        raise BrainOperatorError("draft amendment hashes are invalid") from exc
    if amendment.get("authority_changes_declared") is not True:
        raise BrainOperatorError("draft must explicitly declare authority changes")
    authority = document.get("authority")
    if authority != {
        "auto_apply": False,
        "auto_merge": False,
        "git_write_authority": "NONE",
        "runtime_source_authority": "NONE",
        "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
        "paper_order_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }:
        raise BrainOperatorError("framework draft authority is invalid")
    _content_integrity(document, description="framework draft")
    return dict(document)


@dataclass(frozen=True, slots=True)
class ProposalIntakeResult:
    campaign_seed_id: str
    accepted_genomes: tuple[GrammarGenome, ...]
    accepted_receipt_sha256s: tuple[str, ...]
    rejected_receipt_sha256s: tuple[str, ...]


class GrammarProposalInbox:
    """Verify content-addressed proposals once for the next campaign only."""

    def __init__(self, brain_root: Path) -> None:
        self.brain_root = Path(brain_root).resolve()
        self.inbox_root = self.brain_root / "proposal_inbox"
        self.receipt_root = self.brain_root / "proposal_receipts"
        self.inbox_root.mkdir(parents=True, exist_ok=True)
        self.receipt_root.mkdir(parents=True, exist_ok=True)
        if any(
            path.is_symlink() or not path.is_dir()
            for path in (self.brain_root, self.inbox_root, self.receipt_root)
        ):
            raise BrainOperatorError("proposal inbox roots are unsafe")

    def _claimed(self) -> set[str]:
        claimed: set[str] = set()
        paths = sorted(self.receipt_root.glob("*.json"))
        if len(paths) > MAX_PROPOSAL_RECEIPTS:
            raise BrainOperatorError("proposal receipt archive exceeds its fixed bound")
        for path in paths:
            if path.is_symlink() or not path.is_file():
                raise BrainOperatorError("proposal receipt archive is unsafe")
            raw = path.read_bytes()
            if path.stem != hashlib.sha256(raw).hexdigest():
                raise BrainOperatorError("proposal receipt content address differs")
            document = strict_json_object(raw, description="proposal receipt")
            if _canonical_bytes(document) != raw:
                raise BrainOperatorError("proposal receipt is not canonical")
            if document.get("schema_version") != PROPOSAL_INTAKE_RECEIPT_SCHEMA:
                raise BrainOperatorError("proposal receipt schema is invalid")
            proposal_sha256 = document.get("proposal_sha256")
            if isinstance(proposal_sha256, str) and _SHA256.fullmatch(proposal_sha256):
                claimed.add(proposal_sha256)
        return claimed

    def _receipt(
        self,
        *,
        campaign_seed_id: str,
        proposal_sha256: str,
        claimed_filename_sha256: str | None,
        disposition: str,
        reason_code: str,
        artifact_id: str | None,
    ) -> str:
        receipt = {
            "schema_version": PROPOSAL_INTAKE_RECEIPT_SCHEMA,
            "campaign_seed_id": campaign_seed_id,
            "proposal_sha256": proposal_sha256,
            "claimed_filename_sha256": claimed_filename_sha256,
            "disposition": disposition,
            "reason_code": reason_code,
            "artifact_id": artifact_id,
            "proposal_authority": "ARENA_ENTRY_ONLY",
            "paper_order_authority": "NONE",
            "runtime_source_authority": "NONE",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "hostile_text_used": False,
        }
        return _publish(self.receipt_root, receipt).stem

    def ingest_for_campaign(
        self,
        campaign_seed_id: str,
        *,
        maximum_candidates: int = MAX_PROPOSALS_PER_CAMPAIGN,
    ) -> ProposalIntakeResult:
        try:
            require_identifier(campaign_seed_id, field="campaign_seed_id")
        except ValueError as exc:
            raise BrainOperatorError("campaign_seed_id is invalid") from exc
        if type(maximum_candidates) is not int or not 0 <= maximum_candidates <= MAX_PROPOSALS_PER_CAMPAIGN:
            raise BrainOperatorError("proposal intake candidate bound is invalid")
        claimed = self._claimed()
        accepted: list[GrammarGenome] = []
        accepted_receipts: list[str] = []
        rejected_receipts: list[str] = []
        candidates = sorted(self.inbox_root.glob("*.json"))
        for path in candidates:
            if len(accepted) >= maximum_candidates:
                break
            try:
                raw = path.read_bytes()
            except OSError:
                continue
            proposal_sha256 = hashlib.sha256(raw).hexdigest()
            if proposal_sha256 in claimed:
                continue
            filename_hash = path.stem if _SHA256.fullmatch(path.stem) else None
            genome: GrammarGenome | None = None
            reason_code = "PROPOSAL_SCHEMA_INVALID"
            try:
                if path.is_symlink() or not path.is_file() or path.parent != self.inbox_root:
                    reason_code = "PROPOSAL_PATH_UNSAFE"
                    raise BrainOperatorError(reason_code)
                if not 1 <= len(raw) <= MAX_GRAMMAR_ARTIFACT_BYTES:
                    reason_code = "PROPOSAL_SIZE_INVALID"
                    raise BrainOperatorError(reason_code)
                if filename_hash != proposal_sha256:
                    reason_code = "PROPOSAL_CONTENT_ADDRESS_MISMATCH"
                    raise BrainOperatorError(reason_code)
                genome = load_grammar_artifact(path)
                SealedGrammarInterpreter().compile(genome)
            except (OSError, ValueError, BrainOperatorError):
                receipt = self._receipt(
                    campaign_seed_id=campaign_seed_id,
                    proposal_sha256=proposal_sha256,
                    claimed_filename_sha256=filename_hash,
                    disposition="REJECTED",
                    reason_code=reason_code,
                    artifact_id=None,
                )
                rejected_receipts.append(receipt)
                claimed.add(proposal_sha256)
                continue
            receipt = self._receipt(
                campaign_seed_id=campaign_seed_id,
                proposal_sha256=proposal_sha256,
                claimed_filename_sha256=filename_hash,
                disposition="ACCEPTED_AS_NEXT_CAMPAIGN_SEED",
                reason_code="VERIFIED_GRAMMAR_PROPOSAL",
                artifact_id=genome.genome_id,
            )
            accepted.append(genome)
            accepted_receipts.append(receipt)
            claimed.add(proposal_sha256)
        return ProposalIntakeResult(
            campaign_seed_id=campaign_seed_id,
            accepted_genomes=tuple(sorted(accepted, key=lambda item: item.genome_id)),
            accepted_receipt_sha256s=tuple(sorted(accepted_receipts)),
            rejected_receipt_sha256s=tuple(sorted(rejected_receipts)),
        )


def load_campaign_search_prior(brain_root: Path) -> GrammarSearchPrior:
    report_root = Path(brain_root).resolve() / "attribution_reports"
    if not report_root.exists():
        return GrammarSearchPrior()
    if report_root.is_symlink() or not report_root.is_dir():
        raise BrainOperatorError("attribution report archive is unsafe")
    weights = {
        "entry": 10_000,
        "filter_composition": 5_000,
        "exit": 5_000,
        "stop": 5_000,
        "sizing": 2_500,
    }
    source_hashes: list[str] = []
    paths = sorted(report_root.glob("*.json"))[-MAX_ATTRIBUTION_REPORTS:]
    for path in paths:
        if path.is_symlink() or not path.is_file():
            raise BrainOperatorError("attribution report archive is unsafe")
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        if path.stem != digest:
            raise BrainOperatorError("attribution report content address differs")
        document = strict_json_object(raw, description="attribution report")
        if _canonical_bytes(document) != raw:
            raise BrainOperatorError("attribution report is not canonical")
        validated = validate_attribution_report(document)
        observations = validated["search_observations"]
        if not isinstance(observations, list):
            raise BrainOperatorError("verified attribution observations disappeared")
        for observation in observations:
            if not isinstance(observation, Mapping):
                raise BrainOperatorError("verified attribution observation disappeared")
            factor = cast(str, observation["factor"])
            direction = observation["direction"]
            amount = cast(int, observation["weight_bps"])
            if direction == "INCREASE_EXPLORATION":
                weights[factor] = min(10_000, weights[factor] + amount)
            elif direction == "DECREASE_EXPLORATION":
                weights[factor] = max(1, weights[factor] - amount)
        source_hashes.append(digest)
    return GrammarSearchPrior(
        tune_entry_weight=weights["entry"],
        compose_filter_weight=weights["filter_composition"],
        mutate_exit_weight=weights["exit"],
        mutate_stop_weight=weights["stop"],
        mutate_sizing_weight=weights["sizing"],
        source_report_sha256s=tuple(sorted(source_hashes)),
    )


@dataclass(frozen=True, slots=True)
class BrainOperatorSync:
    state_root: Path

    def __post_init__(self) -> None:
        object.__setattr__(self, "state_root", Path(self.state_root).resolve())

    @property
    def brain_root(self) -> Path:
        return self.state_root / "brain"

    def evidence_manifest(self) -> dict[str, object]:
        files: list[dict[str, object]] = []
        for relative_root in _EVIDENCE_ROOTS:
            root = self.state_root.joinpath(*relative_root.parts)
            if not root.exists():
                continue
            if root.is_symlink() or not root.is_dir():
                raise BrainOperatorError("evidence corpus root is unsafe")
            for path in sorted(item for item in root.rglob("*") if item.is_file()):
                if len(files) >= MAX_EVIDENCE_FILES:
                    raise BrainOperatorError("evidence corpus exceeds its fixed file bound")
                resolved = path.resolve()
                try:
                    resolved.relative_to(root)
                except ValueError as exc:
                    raise BrainOperatorError("evidence path escaped its fixed root") from exc
                if path.is_symlink():
                    raise BrainOperatorError("evidence corpus links are forbidden")
                raw = path.read_bytes()
                if len(raw) > MAX_EVIDENCE_FILE_BYTES:
                    raise BrainOperatorError("evidence file exceeds its fixed byte bound")
                files.append(
                    {
                        "path": path.relative_to(self.state_root).as_posix(),
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                )
        return {
            "schema_version": "brain-operator-evidence-manifest-v1",
            "state_root_identity": "INJECTED_LOCAL_RUNTIME_ROOT",
            "files": files,
            "evidence_file_count": len(files),
            "read_contract": "READ_ONLY_CONTENT_HASH_AND_PATH_INVENTORY",
            "excluded": [
                "credentials",
                "environment",
                "broker_state",
                "raw_provider_payloads",
                "raw_social_text",
                "unrestricted_model_reasoning",
            ],
            "network_calls": 0,
            "broker_clients_constructed": 0,
            "orders_submitted": 0,
        }

    def sync(
        self,
        *,
        proposals: Sequence[Path] = (),
        attribution_reports: Sequence[Path] = (),
        drafts: Sequence[Path] = (),
    ) -> dict[str, object]:
        if (
            len(proposals) > MAX_PROPOSALS_PER_CAMPAIGN
            or len(attribution_reports) > 32
            or len(drafts) > 8
        ):
            raise BrainOperatorError("operator sync input count exceeds its fixed bound")
        proposal_paths: list[str] = []
        report_paths: list[str] = []
        draft_paths: list[str] = []
        interpreter = SealedGrammarInterpreter()
        for source in proposals:
            raw = _read_input(
                source,
                description="grammar proposal",
                maximum=MAX_GRAMMAR_ARTIFACT_BYTES,
            )
            document = strict_json_object(raw, description="grammar proposal")
            artifact = StrategyGrammarArtifact.from_payload(document)
            interpreter.compile(GrammarGenome(artifact))
            proposal_paths.append(
                str(publish_grammar_artifact(self.brain_root / "proposal_inbox", artifact))
            )
        for source in attribution_reports:
            raw = _read_input(source, description="attribution report")
            document = strict_json_object(raw, description="attribution report")
            validated = validate_attribution_report(document)
            report_paths.append(
                str(_publish(self.brain_root / "attribution_reports", validated))
            )
        for source in drafts:
            raw = _read_input(source, description="framework draft")
            document = strict_json_object(raw, description="framework draft")
            validated = validate_framework_draft(document)
            draft_paths.append(str(_publish(self.brain_root / "drafts", validated)))
        return {
            "schema_version": OPERATOR_SYNC_SCHEMA,
            "status": "SYNCED_DATA_ONLY",
            "proposal_paths": proposal_paths,
            "attribution_report_paths": report_paths,
            "draft_paths": draft_paths,
            "proposal_authority": "ARENA_ENTRY_ONLY",
            "draft_activation": "EXPLICIT_HUMAN_ACTION_ONLY",
            "source_files_modified": 0,
            "git_writes": 0,
            "network_calls": 0,
            "broker_clients_constructed": 0,
            "orders_submitted": 0,
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }


__all__ = [
    "ATTRIBUTION_REPORT_SCHEMA",
    "BrainOperatorError",
    "BrainOperatorSync",
    "FRAMEWORK_DRAFT_SCHEMA",
    "GrammarProposalInbox",
    "MAX_PROPOSALS_PER_CAMPAIGN",
    "OPERATOR_SYNC_SCHEMA",
    "PROPOSAL_INTAKE_RECEIPT_SCHEMA",
    "ProposalIntakeResult",
    "load_campaign_search_prior",
    "seal_operator_document",
    "validate_attribution_report",
    "validate_framework_draft",
]
