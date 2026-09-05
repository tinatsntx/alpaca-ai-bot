#!/usr/bin/env python3
"""Seal the final protocol/projection closure over immutable r40.

R41 records the reviewed public source closure after the finalized signed
protocol, truthful operator projection, and governed strategy-lab repairs. It
preserves every inherited authority, private-material, verification-scope, and
Phase 12 contract statement verbatim. The artifact is generated only once,
after owner review of this additive, paper-only closure.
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


R40_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260903_r40.json"
)
R40_LENGTH = 87_788
R40_BYTE_SHA256 = "076d0d71dea2f8ef14061169040aac91a52998d827251c8da84a32c42f8c6fab"
R40_CONTENT_SHA256 = "7ef202d087183f4f6a944c6160aae52d208acdb15196e6d9b222c3ac2e2c05c9"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r41.json"
)
_RELEASE_MANIFEST_PATH = "ops/autonomy/windows-release-source-manifest.json"
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r41 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r40(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R40_PATH)
    if len(raw) != R40_LENGTH or _sha256(raw) != R40_BYTE_SHA256:
        raise SuccessorBuildError("r40 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r40 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r40 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R40_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R40_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r40 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    """Discover the current closure without allowing r41 self-inclusion."""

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
        for relative, role in r37_builder.EXACT_R37_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r41 bound-file closure is ambiguous")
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
                    raise SuccessorBuildError("r41 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        bound_files = tuple(sorted(observed.values(), key=lambda item: item[0]))
        r37_builder.validate_checkout_stable_eol_policy(root, bound_files)
        return bound_files
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r41")) from exc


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
    r40 = _load_r40(root)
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
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v41",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260904-r41",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": (
            "HUMAN_AUTHORIZED_FINAL_PROTOCOL_PROJECTION_COMPATIBILITY_REPAIR"
        ),
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R40_PATH,
            "manifest_byte_sha256": R40_BYTE_SHA256,
            "content_sha256": R40_CONTENT_SHA256,
        },
        # These inherited fields are deliberately copied without reconstruction
        # or augmentation; R41 cannot alter any authority or verification gate.
        "authority": r40["authority"],
        "phase12_contract": r40["phase12_contract"],
        "bound_files": rows,
        "private_material": r40["private_material"],
        "verification_scope": r40["verification_scope"],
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
        raise SuccessorBuildError("r41 output already exists")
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
