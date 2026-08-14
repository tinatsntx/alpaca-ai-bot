#!/usr/bin/env python3
"""Generate an additive reviewed dynamic-cohort source successor amendment.

The dynamic-cohort binding chain preserves its immutable current head and
adds a narrow successor over only the explicitly registered changed paths.
This tool makes that operation mechanical:

1. Reads the immutable r5 and r6 successor manifests and copies the r6
   authority, audit mapping, private-material block, and limitations
   verbatim.
2. Resolves the effective r6-head binding for each registered path, including
   paths last replaced by r5, then hashes only the registered additive paths.
3. Emits the new content-addressed successor manifest.
It never deletes the predecessor, never force-adds anything to Git, and never
weakens a gate. Run the full verification battery afterwards.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from alpaca_bot.autonomy_service import (  # noqa: E402
    DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB,
    DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY,
    DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX,
)

_DATE_RE = re.compile(r"^20[0-9]{6}$")
_REVISION_RE = re.compile(r"^r[1-9][0-9]*$")
_ORIGIN_RE = re.compile(r"^HUMAN_AUTHORIZED_[A-Z0-9_]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SOURCE_BINDING_SCOPE = (
    "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
)


class SuccessorBuildError(RuntimeError):
    pass


def _canonical(value: object) -> bytes:
    # File bytes: canonical JSON with the repository's trailing-newline
    # convention.  The manifest content hash, however, must match the
    # loader's verifier, which hashes the canonical document WITHOUT the
    # trailing newline; use _content_bytes for hashing.
    return _content_bytes(value) + b"\n"


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _discover_successor(
    root: Path,
    *,
    pattern: str,
    prefix: str,
    label: str,
) -> tuple[Path, dict[str, object], bytes]:
    directory = root / DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
    candidates = sorted(directory.glob(pattern))
    if len(candidates) != 1:
        raise SuccessorBuildError(
            f"expected exactly one {label}, found {len(candidates)}"
        )
    raw = candidates[0].read_bytes()
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise SuccessorBuildError("current successor is not valid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError(f"{label} is not a document")
    expected_name = f"{prefix}{_sha256(raw)}.json"
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        candidates[0].name != expected_name
        or not isinstance(integrity, dict)
        or integrity.get("content_sha256") != _sha256(_content_bytes(material))
        or integrity.get("content_address")
        != f"sha256:{integrity.get('content_sha256')}"
    ):
        raise SuccessorBuildError(f"{label} integrity is invalid")
    return candidates[0], document, raw


def discover_current_successor(root: Path) -> tuple[Path, dict[str, object], bytes]:
    return _discover_successor(
        root,
        pattern=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB,
        prefix=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX,
        label="current r6 successor",
    )


def discover_r5_predecessor(root: Path) -> tuple[Path, dict[str, object], bytes]:
    return _discover_successor(
        root,
        pattern=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB,
        prefix=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX,
        label="immutable r5 predecessor",
    )


def discover_capture_manifest(root: Path) -> dict[str, object]:
    directory = root / DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
    candidates = sorted(directory.glob(DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB))
    if len(candidates) != 1:
        raise SuccessorBuildError(
            f"expected exactly one capture manifest, found {len(candidates)}"
        )
    raw = candidates[0].read_bytes()
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise SuccessorBuildError("capture manifest is not valid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("capture manifest is not a document")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        candidates[0].name
        != f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}{_sha256(raw)}.json"
        or not isinstance(integrity, dict)
        or integrity.get("specification_sha256")
        != _sha256(_content_bytes(material))
    ):
        raise SuccessorBuildError("capture manifest integrity is invalid")
    return document


def build_successor(
    root: Path,
    current: dict[str, object],
    *,
    date: str,
    revision: str,
    approval_origin: str,
    reason: str,
    approved_at_utc: str,
    schema_version: str,
    source_revision: dict[str, object],
) -> dict[str, object]:
    rows = current.get("replacements")
    if not isinstance(rows, list) or not rows:
        raise SuccessorBuildError("current successor replacements are invalid")
    if _DATE_RE.fullmatch(date) is None or _REVISION_RE.fullmatch(revision) is None:
        raise SuccessorBuildError("date or revision is invalid")
    if _ORIGIN_RE.fullmatch(approval_origin) is None:
        raise SuccessorBuildError("approval origin is invalid")
    r5_path, r5, r5_raw = discover_r5_predecessor(root)
    r5_rows = r5.get("replacements")
    r5_integrity = r5.get("integrity")
    current_predecessor = current.get("immutable_predecessor")
    if (
        not isinstance(r5_rows, list)
        or not isinstance(r5_integrity, dict)
        or not isinstance(current_predecessor, dict)
        or current_predecessor
        != {
            "path": r5_path.relative_to(root).as_posix(),
            "manifest_byte_sha256": _sha256(r5_raw),
            "content_sha256": r5_integrity.get("content_sha256"),
        }
    ):
        raise SuccessorBuildError("r6 immutable r5 predecessor is invalid")
    r5_rows_by_path = {
        row.get("path"): row for row in r5_rows if isinstance(row, dict)
    }
    rows_by_path = dict(r5_rows_by_path)
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("path"), str):
            raise SuccessorBuildError("current successor row is invalid")
        prior = r5_rows_by_path.get(row["path"])
        if prior is not None and row.get("prior_sha256") != prior.get(
            "effective_sha256"
        ):
            raise SuccessorBuildError("r6 effective ancestry is invalid")
        rows_by_path[row["path"]] = row
    bound_paths = set(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS)
    missing_paths = bound_paths - set(rows_by_path)
    if missing_paths:
        capture_manifest = discover_capture_manifest(root)
        amendment = capture_manifest.get("source_binding_amendment")
        if not isinstance(amendment, dict):
            raise SuccessorBuildError("capture manifest source amendment is invalid")
        parent_rows = amendment.get("replacements_for_parent_source_bindings")
        if not isinstance(parent_rows, list):
            raise SuccessorBuildError("capture manifest replacement rows are invalid")
        parent_rows_by_path = {
            row.get("path"): row for row in parent_rows if isinstance(row, dict)
        }
        for path in missing_paths:
            row = parent_rows_by_path.get(path)
            if (
                not isinstance(row, dict)
                or not isinstance(row.get("effective_sha256"), str)
                or _SHA256_RE.fullmatch(row["effective_sha256"]) is None
                or DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS[path]
                != (
                    "source_binding_amendment."
                    "replacements_for_parent_source_bindings"
                )
            ):
                raise SuccessorBuildError(
                    "capture manifest lacks an additive prior path"
                )
            rows_by_path[path] = {
                "binding_group": (
                    "source_binding_amendment."
                    "replacements_for_parent_source_bindings"
                ),
                "effective_sha256": row["effective_sha256"],
            }
    if not bound_paths.issubset(rows_by_path):
        raise SuccessorBuildError("current successor lacks an additive prior path")
    replacements: list[dict[str, object]] = []
    for path in sorted(bound_paths):
        row = rows_by_path[path]
        prior = row.get("effective_sha256")
        group = DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS[path]
        scope = _SOURCE_BINDING_SCOPE
        if (
            not isinstance(path, str)
            or not isinstance(prior, str)
            or _SHA256_RE.fullmatch(prior) is None
            or not isinstance(group, str)
            or row.get("binding_group") != group
        ):
            raise SuccessorBuildError("current successor row is invalid")
        raw = (root / path).read_bytes()
        effective = _sha256(raw)
        if effective == prior:
            raise SuccessorBuildError(
                f"{path} is unchanged; a successor requires every bound file to change"
            )
        replacements.append(
            {
                "binding_group": group,
                "path": path,
                "prior_sha256": prior,
                "effective_length_bytes": len(raw),
                "effective_sha256": effective,
                "scope": scope,
            }
        )
    carried_keys = (
        "authority",
        "percentage_risk_audit_mapping",
        "private_material",
        "known_limitations",
        "status",
    )
    successor: dict[str, object] = {}
    for key in carried_keys:
        if key not in current:
            raise SuccessorBuildError(f"current successor is missing {key}")
        successor[key] = current[key]
    predecessor_path, predecessor_document, predecessor_raw = (
        discover_current_successor(root)
    )
    if predecessor_document != current:
        raise SuccessorBuildError("current r6 successor changed during build")
    predecessor_integrity = current.get("integrity")
    if not isinstance(predecessor_integrity, dict):
        raise SuccessorBuildError("current successor integrity is invalid")
    predecessor_content_sha256 = predecessor_integrity.get("content_sha256")
    if not isinstance(predecessor_content_sha256, str):
        raise SuccessorBuildError("current successor content hash is invalid")
    successor["immutable_predecessor"] = {
        "path": predecessor_path.relative_to(root).as_posix(),
        "manifest_byte_sha256": _sha256(predecessor_raw),
        "content_sha256": predecessor_content_sha256,
    }
    successor["schema_version"] = schema_version
    successor["source_revision"] = source_revision
    successor["manifest_id"] = (
        "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-"
        f"{date}-{revision}"
    )
    successor["approved_at_utc"] = approved_at_utc
    successor["approval_origin"] = approval_origin
    successor["reason"] = reason
    successor["replacements"] = replacements
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = _sha256(_content_bytes(material))
    integrity = current.get("integrity")
    canonicalization = (
        integrity.get("canonicalization") if isinstance(integrity, dict) else None
    )
    successor["integrity"] = {
        "algorithm": "sha256",
        "canonicalization": canonicalization,
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": content_sha256,
        "content_address": f"sha256:{content_sha256}",
    }
    return successor


def write_successor(root: Path, successor: dict[str, object]) -> Path:
    raw = _canonical(successor)
    manifest_id = successor["manifest_id"]
    if not isinstance(manifest_id, str):
        raise SuccessorBuildError("successor manifest id is invalid")
    name = (
        "basic_iex_cohort_cutoff_capture_v1_source_amendment_"
        f"{manifest_id.rsplit('-', 2)[-2]}_{manifest_id.rsplit('-', 1)[-1]}"
        f"-{_sha256(raw)}.json"
    )
    target = root / DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY / name
    output_prefix = name.rsplit("-", 1)[0] + "-"
    if any(target.parent.glob(f"{output_prefix}*.json")):
        raise SuccessorBuildError("successor output already exists or is ambiguous")
    target.write_bytes(raw)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--date", required=True, help="amendment date, YYYYMMDD")
    parser.add_argument("--revision", required=True, help="amendment revision, e.g. r3")
    parser.add_argument("--approval-origin", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--approved-at", required=True, help="UTC ISO-8601 timestamp")
    parser.add_argument("--baseline-commit", required=True)
    parser.add_argument("--baseline-tree", required=True)
    parser.add_argument(
        "--schema-version",
        default="basic-iex-cohort-cutoff-capture-source-amendment-v7",
    )
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve()
        current_path, current, _ = discover_current_successor(root)
        successor = build_successor(
            root,
            current,
            date=args.date,
            revision=args.revision,
            approval_origin=args.approval_origin,
            reason=args.reason,
            approved_at_utc=args.approved_at,
            schema_version=args.schema_version,
            source_revision={
                "baseline_commit": args.baseline_commit,
                "baseline_tree": args.baseline_tree,
                "branch": "main",
                "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
                "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
            },
        )
        target = write_successor(root, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        print(f"immutable predecessor preserved: {current_path.name}")
        print("next: force-add the new artifact and run the battery")
    except (SuccessorBuildError, OSError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
