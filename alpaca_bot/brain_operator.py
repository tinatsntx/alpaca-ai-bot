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
import heapq
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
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
MAX_EVIDENCE_TOTAL_BYTES = 64 * 1024 * 1024
MAX_EVIDENCE_DIRECTORY_ENTRIES_PER_SOURCE = 20_000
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
_EVIDENCE_SOURCES = (
    # Raw session events are deliberately absent.  The operator needs terminal
    # summaries and recurring failure evidence, not tens of thousands of bars,
    # quotes, trade updates, or per-symbol no-trade artifacts.
    (PurePosixPath("autonomy/session_evidence/session_receipt"), 512, "json"),
    (PurePosixPath("autonomy/session_evidence/session_engine_failure"), 256, "json"),
    (
        PurePosixPath("autonomy/session_evidence/terminal_classification_correction"),
        128,
        "json",
    ),
    (PurePosixPath("evolution/archive"), 2_048, "json"),
    (PurePosixPath("brain/failure_ledger"), 512, "json"),
    (PurePosixPath("brain/strategy_performance"), 512, "json"),
    (PurePosixPath("brain/lessons"), 512, "json"),
    # Replay payloads can be multi-megabyte provider-derived data.  The
    # operator receives only their verified manifest/summary metadata.
    (PurePosixPath("research/fixtures"), 512, "fixture_metadata"),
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

    @staticmethod
    def _filename_is_allowed(path: Path, selection: str) -> bool:
        name = path.name.lower()
        if selection == "json":
            return name.endswith(".json")
        if selection == "fixture_metadata":
            return name.endswith((".manifest.json", ".summary.json"))
        raise BrainOperatorError("evidence selection policy is invalid")

    def _select_evidence_source(
        self,
        *,
        relative_root: PurePosixPath,
        maximum_files: int,
        selection: str,
    ) -> tuple[list[Path], dict[str, object]]:
        root = self.state_root.joinpath(*relative_root.parts)
        source = relative_root.as_posix()
        if not root.exists():
            return [], {
                "source": source,
                "selection": selection,
                "maximum_files": maximum_files,
                "eligible_file_count": 0,
                "included_file_count": 0,
                "omitted_by_recent_limit": 0,
                "excluded_nonmatching_file_count": 0,
            }
        if root.is_symlink() or not root.is_dir():
            raise BrainOperatorError("evidence corpus root is unsafe")
        try:
            root.resolve(strict=True).relative_to(self.state_root)
        except (OSError, ValueError) as exc:
            raise BrainOperatorError("evidence corpus root is unsafe") from exc

        # A min-heap keeps only the newest fixed number of eligible files.
        # Walking is confined to an exact allowlisted source and itself has a
        # fixed entry ceiling, so neither memory nor file reads scale with the
        # much larger raw session-event corpus.
        newest: list[tuple[int, str, Path]] = []
        eligible_count = 0
        excluded_count = 0
        entry_count = 0
        try:
            walker = os.walk(root, topdown=True, followlinks=False)
            for current, directory_names, file_names in walker:
                current_path = Path(current)
                directory_names.sort()
                file_names.sort()
                entry_count += len(directory_names) + len(file_names)
                if entry_count > MAX_EVIDENCE_DIRECTORY_ENTRIES_PER_SOURCE:
                    raise BrainOperatorError(
                        "evidence source exceeds its fixed directory-entry bound"
                    )
                for directory_name in directory_names:
                    directory = current_path / directory_name
                    if directory.is_symlink():
                        raise BrainOperatorError("evidence corpus links are forbidden")
                    directory.resolve(strict=True).relative_to(root)
                for file_name in file_names:
                    path = current_path / file_name
                    metadata = path.lstat()
                    if stat.S_ISLNK(metadata.st_mode):
                        raise BrainOperatorError("evidence corpus links are forbidden")
                    if not stat.S_ISREG(metadata.st_mode):
                        raise BrainOperatorError("evidence corpus entry is unsafe")
                    resolved = path.resolve(strict=True)
                    resolved.relative_to(root)
                    if not self._filename_is_allowed(path, selection):
                        excluded_count += 1
                        continue
                    eligible_count += 1
                    relative_path = path.relative_to(self.state_root).as_posix()
                    candidate = (metadata.st_mtime_ns, relative_path, path)
                    if len(newest) < maximum_files:
                        heapq.heappush(newest, candidate)
                    elif candidate[:2] > newest[0][:2]:
                        heapq.heapreplace(newest, candidate)
        except BrainOperatorError:
            raise
        except (OSError, ValueError) as exc:
            raise BrainOperatorError("evidence corpus is unavailable or unsafe") from exc

        selected = [item[2] for item in sorted(newest, key=lambda item: item[1])]
        return selected, {
            "source": source,
            "selection": selection,
            "maximum_files": maximum_files,
            "eligible_file_count": eligible_count,
            "included_file_count": len(selected),
            "omitted_by_recent_limit": eligible_count - len(selected),
            "excluded_nonmatching_file_count": excluded_count,
        }

    def evidence_manifest(self) -> dict[str, object]:
        files: list[dict[str, object]] = []
        source_selection: list[dict[str, object]] = []
        evidence_total_bytes = 0
        for relative_root, maximum_files, selection in _EVIDENCE_SOURCES:
            selected, source_report = self._select_evidence_source(
                relative_root=relative_root,
                maximum_files=maximum_files,
                selection=selection,
            )
            source_selection.append(source_report)
            if len(files) + len(selected) > MAX_EVIDENCE_FILES:
                raise BrainOperatorError("evidence corpus exceeds its fixed file bound")
            for path in selected:
                try:
                    expected_length = path.stat().st_size
                    if expected_length > MAX_EVIDENCE_FILE_BYTES:
                        raise BrainOperatorError(
                            "evidence file exceeds its fixed byte bound"
                        )
                    if (
                        evidence_total_bytes + expected_length
                        > MAX_EVIDENCE_TOTAL_BYTES
                    ):
                        raise BrainOperatorError(
                            "evidence corpus exceeds its fixed total byte bound"
                        )
                    raw = path.read_bytes()
                except OSError as exc:
                    raise BrainOperatorError("evidence file is unreadable") from exc
                if len(raw) > MAX_EVIDENCE_FILE_BYTES:
                    raise BrainOperatorError("evidence file exceeds its fixed byte bound")
                if len(raw) != expected_length:
                    raise BrainOperatorError("evidence file changed during inventory")
                evidence_total_bytes += len(raw)
                files.append(
                    {
                        "path": path.relative_to(self.state_root).as_posix(),
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                )
        return {
            "schema_version": "brain-operator-evidence-manifest-v2",
            "state_root_identity": "INJECTED_LOCAL_RUNTIME_ROOT",
            "files": files,
            "evidence_file_count": len(files),
            "evidence_total_bytes": evidence_total_bytes,
            "read_contract": "READ_ONLY_BOUNDED_RELEVANT_CONTENT_HASH_INVENTORY",
            "source_selection": source_selection,
            "selection_order": "NEWEST_MTIME_THEN_RELATIVE_PATH",
            "excluded": [
                "credentials",
                "environment",
                "broker_state",
                "high_volume_raw_session_events",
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
