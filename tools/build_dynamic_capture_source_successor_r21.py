#!/usr/bin/env python3
"""Build the additive r21 startup-recovery source successor.

All immutable r17 authority, risk, and capture limits are carried unchanged.
The final external pins are written after this artifact and sealed by R61.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


R17_PATH = "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587.json"
R17_LENGTH = 3_812
R17_BYTE_SHA256 = "74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587"
R17_CONTENT_SHA256 = "ba665b941a305c5c63b2e402330b5cae32396dca12e763ed1b0a7a110aa237ed"
BOUND_FILES: tuple[tuple[str, str, str], ...] = (
    (
        "alpaca_bot/autonomy_service.py",
        "source_binding_amendment.replacements",
        "7584273b597d2a634bda7028e97a20a803771d0c90485497212ccf1c93281594",
    ),
)
OUTPUT_PREFIX = "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-"
OUTPUT_DIRECTORY = "artifacts/research"
SCHEMA_VERSION = "basic-iex-cohort-cutoff-capture-source-amendment-v21"
MANIFEST_ID = (
    "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260914-r21"
)
APPROVAL_ORIGIN = "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914"
SCOPE = "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
MAX_BOUND_FILE_BYTES = 4 * 1024 * 1024

_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)
_GIT_ID_RE = re.compile(r"^[0-9a-f]{40}$")


class SuccessorBuildError(RuntimeError):
    """The immutable predecessor or narrow r21 closure is invalid."""


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _file_bytes(value: object) -> bytes:
    return _content_bytes(value) + b"\n"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_public(root: Path, relative: str, *, maximum_bytes: int) -> bytes:
    relative_path = PurePosixPath(relative)
    if (
        not relative
        or relative_path.is_absolute()
        or relative_path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in relative_path.parts)
    ):
        raise SuccessorBuildError(f"{relative} path is invalid")
    candidate = root.joinpath(*relative_path.parts)
    try:
        resolved_root = root.resolve(strict=True)
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
        before = candidate.stat()
        raw = candidate.read_bytes()
        after = candidate.stat()
    except (OSError, ValueError) as exc:
        raise SuccessorBuildError(f"{relative} is unavailable or unsafe") from exc
    if (
        resolved != candidate
        or candidate.is_symlink()
        or not candidate.is_file()
        or not 1 <= len(raw) <= maximum_bytes
        or before.st_size != len(raw)
        or after.st_size != len(raw)
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise SuccessorBuildError(f"{relative} is unavailable or unsafe")
    return raw


def _load_r17(root: Path) -> dict[str, object]:
    raw = _read_public(root, R17_PATH, maximum_bytes=MAX_BOUND_FILE_BYTES)
    if len(raw) != R17_LENGTH or _sha256(raw) != R17_BYTE_SHA256:
        raise SuccessorBuildError("immutable r17 predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("immutable r17 predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("immutable r17 predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v17"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260910-r17"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R17_CONTENT_SHA256
        or _sha256(_content_bytes(material)) != R17_CONTENT_SHA256
    ):
        raise SuccessorBuildError("immutable r17 predecessor content differs")
    return document


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
    baseline_commit: str,
    baseline_tree: str,
) -> dict[str, object]:
    if (
        _UTC_RE.fullmatch(approved_at_utc) is None
        or not approved_at_utc.startswith("2026-09-14T")
    ):
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(
        character in reason for character in "\x00\r\n"
    ):
        raise SuccessorBuildError("reason is invalid")
    if (
        _GIT_ID_RE.fullmatch(baseline_commit) is None
        or _GIT_ID_RE.fullmatch(baseline_tree) is None
    ):
        raise SuccessorBuildError("baseline Git identity is invalid")
    r17 = _load_r17(root)
    replacements: list[dict[str, object]] = []
    for relative_path, binding_group, prior_sha256 in BOUND_FILES:
        raw = _read_public(root, relative_path, maximum_bytes=MAX_BOUND_FILE_BYTES)
        if b"\r\n" in raw:
            raise SuccessorBuildError(f"{relative_path} requires LF checkout bytes")
        effective_sha256 = _sha256(raw)
        if effective_sha256 == prior_sha256:
            raise SuccessorBuildError(
                f"{relative_path} is unchanged from its immutable predecessor"
            )
        replacements.append(
            {
                "binding_group": binding_group,
                "path": relative_path,
                "prior_sha256": prior_sha256,
                "effective_length_bytes": len(raw),
                "effective_sha256": effective_sha256,
                "scope": SCOPE,
            }
        )
    successor: dict[str, object] = {}
    for key in (
        "authority",
        "percentage_risk_audit_mapping",
        "private_material",
        "known_limitations",
        "status",
    ):
        if key not in r17:
            raise SuccessorBuildError(f"immutable r17 predecessor is missing {key}")
        successor[key] = r17[key]
    successor.update(
        {
            "immutable_predecessor": {
                "path": R17_PATH,
                "manifest_byte_sha256": R17_BYTE_SHA256,
                "content_sha256": R17_CONTENT_SHA256,
            },
            "schema_version": SCHEMA_VERSION,
            "source_revision": {
                "baseline_commit": baseline_commit,
                "baseline_tree": baseline_tree,
                "branch": "main",
                "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
                "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
            },
            "manifest_id": MANIFEST_ID,
            "approved_at_utc": approved_at_utc,
            "approval_origin": APPROVAL_ORIGIN,
            "reason": reason,
            "replacements": replacements,
        }
    )
    content_sha256 = _sha256(_content_bytes(successor))
    predecessor_integrity = r17.get("integrity")
    canonicalization = (
        predecessor_integrity.get("canonicalization")
        if isinstance(predecessor_integrity, dict)
        else None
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
    raw = _file_bytes(successor)
    directory = root / OUTPUT_DIRECTORY
    target = directory / f"{OUTPUT_PREFIX}{_sha256(raw)}.json"
    if any(directory.glob(f"{OUTPUT_PREFIX}*.json")):
        raise SuccessorBuildError("r21 successor output already exists or is ambiguous")
    target.write_bytes(raw)
    return target


def write_pins(root: Path, target: Path, successor: dict[str, object]) -> Path:
    """Complete the unsealed external pin template once, after artifact creation."""
    preflight_path = root / "tools/repository_preflight.py"
    preflight_original = preflight_path.read_text(encoding="utf-8")
    placeholder = '"UNSEALED_STARTUP_RECOVERY_DYNAMIC_CAPTURE_R21_ARTIFACT"'
    if preflight_original.count(placeholder) != 1:
        raise SuccessorBuildError("r21 preflight admission is already sealed")
    linux_path = root / "alpaca_bot/linux_host_contract.py"
    linux_original = linux_path.read_text(encoding="utf-8")
    linux_placeholder = (
        '"UNSEALED_STARTUP_RECOVERY_LINUX_DYNAMIC_CAPTURE_R21_ARTIFACT"'
    )
    if linux_original.count(linux_placeholder) != 1:
        raise SuccessorBuildError("r21 Linux content pin is already sealed")
    pin_path = root / "alpaca_bot/dynamic_capture_r21_pins.py"
    original = pin_path.read_text(encoding="utf-8")
    marker = "# UNSEALED_STARTUP_RECOVERY_TEMPLATE"
    if original.count(marker) != 1:
        raise SuccessorBuildError("r21 pins are already sealed")
    raw = target.read_bytes()
    if (
        raw != _file_bytes(successor)
        or target.name != f"{OUTPUT_PREFIX}{_sha256(raw)}.json"
    ):
        raise SuccessorBuildError("r21 pin source artifact differs")
    rows = successor["replacements"]
    if not isinstance(rows, list):
        raise SuccessorBuildError("r21 pin rows are invalid")
    replacements = ",\n".join(
        "    DynamicCaptureR21ReplacementPin(**" + repr(row) + ")" for row in rows
    )
    integrity = successor["integrity"]
    if not isinstance(integrity, dict):
        raise SuccessorBuildError("r21 pin integrity is invalid")
    values = {
        "DYNAMIC_CAPTURE_R21_ARTIFACT_PATH": target.relative_to(root).as_posix(),
        "DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256": _sha256(raw),
        "DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256": integrity["content_sha256"],
        "DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC": successor["approved_at_utc"],
        "DYNAMIC_CAPTURE_R21_REASON": successor["reason"],
        "DYNAMIC_CAPTURE_R21_SOURCE_REVISION": successor["source_revision"],
    }
    header = original.split(marker)[0]
    body = "\n".join(f"{key}: Final = {value!r}" for key, value in values.items())
    pin_path.write_text(
        header
        + body
        + "\nDYNAMIC_CAPTURE_R21_REPLACEMENT_PINS: Final = (\n"
        + replacements
        + ",\n)\n",
        encoding="utf-8",
        newline="\n",
    )
    relative_target = target.relative_to(root).as_posix()
    preflight_path.write_text(
        preflight_original.replace(placeholder, repr(relative_target)),
        encoding="utf-8",
        newline="\n",
    )
    linux_path.write_text(
        linux_original.replace(linux_placeholder, repr(relative_target)),
        encoding="utf-8",
        newline="\n",
    )
    return pin_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--baseline-commit", required=True)
    parser.add_argument("--baseline-tree", required=True)
    parser.add_argument("--write-pins", action="store_true")
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve(strict=True)
        successor = build_successor(
            root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
            baseline_commit=args.baseline_commit,
            baseline_tree=args.baseline_tree,
        )
        target = write_successor(root, successor)
        if args.write_pins:
            write_pins(root, target, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        print(f"byte_sha256: {_sha256(target.read_bytes())}")
        print(f"length_bytes: {target.stat().st_size}")
    except (OSError, SuccessorBuildError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
