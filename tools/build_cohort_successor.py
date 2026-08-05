#!/usr/bin/env python3
"""Generate a reviewed dynamic-cohort source successor amendment.

The dynamic-cohort binding chain replaces its head successor over the same
sealed source amendment: a new successor supersedes the current one (the
discovery glob requires exactly one), keeps every bound path's original
prior hash, and re-binds the current working-tree bytes.  This tool makes
that operation mechanical:

1. Reads the current successor manifest and copies its prior hashes,
   authority, audit mapping, private-material block, and limitations
   verbatim.
2. Hashes the five bound files in the working tree and requires that every
   one of them changed (the verifier rejects a row whose effective hash
   equals its prior).
3. Emits the new content-addressed successor manifest.
4. With --update-loader, rewrites the loader constants in
   alpaca_bot/autonomy_service.py (prefix, schema version, manifest id,
   approval origin) with exact-match-once semantics.

It never deletes the old successor, never force-adds anything to Git, and
never weakens a gate.  Run the full verification battery afterwards; the
old successor file is removed and the new one force-added by the human or
the draft applier as one atomic commit.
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
    DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX,
)

LOADER_PATH = Path("alpaca_bot/autonomy_service.py")
_DATE_RE = re.compile(r"^20[0-9]{6}$")
_REVISION_RE = re.compile(r"^r[1-9][0-9]*$")
_ORIGIN_RE = re.compile(r"^HUMAN_AUTHORIZED_[A-Z0-9_]+$")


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


def discover_current_successor(root: Path) -> tuple[Path, dict[str, object], bytes]:
    directory = root / DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
    candidates = sorted(directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB))
    if len(candidates) != 1:
        raise SuccessorBuildError(
            f"expected exactly one current successor, found {len(candidates)}"
        )
    raw = candidates[0].read_bytes()
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise SuccessorBuildError("current successor is not valid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("current successor is not a document")
    return candidates[0], document, raw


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
) -> dict[str, object]:
    rows = current.get("replacements")
    if not isinstance(rows, list) or not rows:
        raise SuccessorBuildError("current successor replacements are invalid")
    if _DATE_RE.fullmatch(date) is None or _REVISION_RE.fullmatch(revision) is None:
        raise SuccessorBuildError("date or revision is invalid")
    if _ORIGIN_RE.fullmatch(approval_origin) is None:
        raise SuccessorBuildError("approval origin is invalid")
    bound_paths = set(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS)
    if {row.get("path") for row in rows if isinstance(row, dict)} != bound_paths:
        raise SuccessorBuildError("current successor binds an unexpected path set")
    replacements: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise SuccessorBuildError("current successor row is invalid")
        path = row.get("path")
        prior = row.get("prior_sha256")
        group = row.get("binding_group")
        scope = row.get("scope")
        if (
            not isinstance(path, str)
            or not isinstance(prior, str)
            or not isinstance(group, str)
            or not isinstance(scope, str)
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
        "immutable_predecessor",
        "source_revision",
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
    successor["schema_version"] = schema_version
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
    if target.exists():
        raise SuccessorBuildError("successor output already exists")
    target.write_bytes(raw)
    return target


def loader_constant_updates(
    current: dict[str, object],
    *,
    date: str,
    revision: str,
    approval_origin: str,
    schema_version: str,
) -> tuple[tuple[str, str], ...]:
    old_schema = current.get("schema_version")
    old_id = current.get("manifest_id")
    old_origin = current.get("approval_origin")
    if (
        not isinstance(old_schema, str)
        or not isinstance(old_id, str)
        or not isinstance(old_origin, str)
        or "source-" not in old_id
    ):
        raise SuccessorBuildError("current successor identity fields are invalid")
    old_id_fragment = old_id.rsplit("source-", 1)[-1]
    new_prefix = (
        "basic_iex_cohort_cutoff_capture_v1_source_amendment_"
        f"{date}_{revision}-"
    )
    return (
        (old_schema, schema_version),
        (old_id_fragment, f"amendment-{date}-{revision}"),
        (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX, new_prefix),
        (old_origin, approval_origin),
    )


def update_loader_constants(root: Path, updates: tuple[tuple[str, str], ...]) -> Path:
    path = root / LOADER_PATH
    source = path.read_text(encoding="utf-8")
    for old, new in updates:
        occurrences = source.count(old)
        if occurrences != 1:
            raise SuccessorBuildError(
                f"loader constant text must appear exactly once ({occurrences}): {old!r}"
            )
        source = source.replace(old, new)
    path.write_text(source, encoding="utf-8", newline="\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--date", required=True, help="amendment date, YYYYMMDD")
    parser.add_argument("--revision", required=True, help="amendment revision, e.g. r3")
    parser.add_argument("--approval-origin", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--approved-at", required=True, help="UTC ISO-8601 timestamp")
    parser.add_argument(
        "--schema-version",
        default="basic-iex-cohort-cutoff-capture-source-amendment-v3",
    )
    parser.add_argument(
        "--update-loader",
        action="store_true",
        help="rewrite loader constants in alpaca_bot/autonomy_service.py",
    )
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve()
        current_path, current, _ = discover_current_successor(root)
        # Update the loader first: the emitted manifest must bind the
        # loader bytes that carry the new constants.
        loader: Path | None = None
        if args.update_loader:
            loader = update_loader_constants(
                root,
                loader_constant_updates(
                    current,
                    date=args.date,
                    revision=args.revision,
                    approval_origin=args.approval_origin,
                    schema_version=args.schema_version,
                ),
            )
        successor = build_successor(
            root,
            current,
            date=args.date,
            revision=args.revision,
            approval_origin=args.approval_origin,
            reason=args.reason,
            approved_at_utc=args.approved_at,
            schema_version=args.schema_version,
        )
        target = write_successor(root, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        if loader is not None:
            print(f"loader constants updated: {loader}")
        print(f"next: delete the superseded successor {current_path.name}")
        print("next: force-add the new artifact, update pinned tests, run the battery")
    except (SuccessorBuildError, OSError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
