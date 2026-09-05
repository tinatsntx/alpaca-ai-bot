#!/usr/bin/env python3
"""Seal the nightly operator and relay security closure over immutable r41.

R42 records the reviewed public source closure after the final additive
paper-only nightly operator and relay security repairs. It preserves every
inherited authority, private-material, verification-scope, and Phase 12
contract statement verbatim. The artifact is generated only once, after owner
review of this additive, paper-only closure.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder
from tools import build_runtime_source_successor_r37 as r37_builder


R41_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r41.json"
)
R41_LENGTH = 88_434
R41_BYTE_SHA256 = "68416916b18958002881ac537ddfbda0358e88fd807abb270a980013ae00cfb3"
R41_CONTENT_SHA256 = "13dfbd5323c4a14d43f2a8daf5ee2947d13238b307ed28df4d815ca7c256e41a"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r42.json"
)
_RELEASE_MANIFEST_PATH = "ops/autonomy/windows-release-source-manifest.json"
EXACT_R42_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("test_connection.py", "TEST"),
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r42 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r41(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R41_PATH)
    if len(raw) != R41_LENGTH or _sha256(raw) != R41_BYTE_SHA256:
        raise SuccessorBuildError("r41 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r41 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r41 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R41_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R41_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r41 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    """Discover the current closure without allowing r42 self-inclusion."""

    try:
        observed = {
            relative.casefold(): (relative, role)
            for relative, role in closure_builder.discover_bound_files(
                root,
                excluded_bound_files=frozenset(
                    {OUTPUT_PATH, _RELEASE_MANIFEST_PATH}
                ),
            )
        }
        for relative, role in EXACT_R42_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r42 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative, role in r37_builder.EXACT_R37_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r42 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative_root, suffixes, role in r37_builder.R37_BOUND_ROOTS:
            directory = root / relative_root
            if directory.is_symlink() or not directory.is_dir():
                raise SuccessorBuildError(
                    f"{relative_root} closure root is unavailable or unsafe"
                )
            for candidate in sorted(directory.rglob("*")):
                if candidate.suffix not in suffixes:
                    continue
                relative = candidate.relative_to(root).as_posix()
                closure_builder._read_public(root, relative)
                folded = relative.casefold()
                if folded in observed:
                    raise SuccessorBuildError("r42 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        bound_files = tuple(sorted(observed.values(), key=lambda item: item[0]))
        r37_builder.validate_checkout_stable_eol_policy(root, bound_files)
        return bound_files
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r42")) from exc


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(
        character in reason for character in "\x00\r\n"
    ):
        raise SuccessorBuildError("reason is invalid")
    r41 = _load_r41(root)
    rows: list[dict[str, object]] = []
    for relative, role in discover_bound_files(root):
        raw = closure_builder._read_public(root, relative)
        rows.append(
            {
                "path": relative,
                "role": role,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
            }
        )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v42",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260904-r42",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": (
            "HUMAN_AUTHORIZED_NIGHTLY_OPERATOR_RELAY_SECURITY_CLOSURE"
        ),
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R41_PATH,
            "manifest_byte_sha256": R41_BYTE_SHA256,
            "content_sha256": R41_CONTENT_SHA256,
        },
        # These inherited fields are deliberately copied without reconstruction
        # or augmentation; R42 cannot alter any authority or verification gate.
        "authority": r41["authority"],
        "phase12_contract": r41["phase12_contract"],
        "bound_files": rows,
        "private_material": r41["private_material"],
        "verification_scope": r41["verification_scope"],
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = _sha256(closure_builder._content_bytes(material))
    successor["integrity"] = {
        "algorithm": "sha256",
        "content_address": f"sha256:{content_sha256}",
        "content_sha256": content_sha256,
        "scope": "canonical_json_excluding_top_level_integrity",
    }
    return successor


def write_successor(root: Path, successor: dict[str, object]) -> Path:
    target = root / OUTPUT_PATH
    if target.exists():
        raise SuccessorBuildError("r42 output already exists")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(closure_builder._canonical(successor))
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve(strict=True)
        successor = build_successor(
            root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
        )
        target = write_successor(root, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        print(f"byte_sha256: {_sha256(target.read_bytes())}")
        print(f"length_bytes: {target.stat().st_size}")
    except (SuccessorBuildError, OSError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
