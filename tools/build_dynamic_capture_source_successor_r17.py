#!/usr/bin/env python3
"""Build the additive r17 startup-repair source successor.

All immutable r16 authority and paper-only limits are carried unchanged.
The final external pins are written after this artifact and sealed by R57.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


R16_PATH = "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260909_r16-0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87.json"
R16_LENGTH = 3_647
R16_BYTE_SHA256 = "0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87"
R16_CONTENT_SHA256 = "52130f7fb86962e7f08868d80ff462754b6dd793889b35df3fd9df9fa6de0e0e"
BOUND_FILES: tuple[tuple[str, str, str], ...] = (
    ("alpaca_bot/autonomy_service.py", "source_binding_amendment.replacements", "78932964de6169677c9ecffa7766ce82d531f7f63eeacec0ce90e56982151bc0"),
)
OUTPUT_PREFIX = "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-"
OUTPUT_DIRECTORY = "artifacts/research"
SCHEMA_VERSION = "basic-iex-cohort-cutoff-capture-source-amendment-v17"
MANIFEST_ID = (
    "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260910-r17"
)
SCOPE = "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
MAX_BOUND_FILE_BYTES = 4 * 1024 * 1024

_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)
_GIT_ID_RE = re.compile(r"^[0-9a-f]{40}$")


class SuccessorBuildError(RuntimeError):
    """The immutable predecessor or narrow r17 closure is invalid."""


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


def _load_r16(root: Path) -> dict[str, object]:
    raw = _read_public(root, R16_PATH, maximum_bytes=MAX_BOUND_FILE_BYTES)
    if len(raw) != R16_LENGTH or _sha256(raw) != R16_BYTE_SHA256:
        raise SuccessorBuildError("immutable r16 predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("immutable r16 predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("immutable r16 predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v16"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260909-r16"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R16_CONTENT_SHA256
        or _sha256(_content_bytes(material)) != R16_CONTENT_SHA256
    ):
        raise SuccessorBuildError("immutable r16 predecessor content differs")
    return document


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
    baseline_commit: str,
    baseline_tree: str,
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None or not approved_at_utc.startswith("2026-09-10T"):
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
    r16 = _load_r16(root)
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
        if key not in r16:
            raise SuccessorBuildError(f"immutable r16 predecessor is missing {key}")
        successor[key] = r16[key]
    successor.update(
        {
            "immutable_predecessor": {
                "path": R16_PATH,
                "manifest_byte_sha256": R16_BYTE_SHA256,
                "content_sha256": R16_CONTENT_SHA256,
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
            "approval_origin": "HUMAN_AUTHORIZED_RENDER_STARTUP_REPAIR_20260910",
            "reason": reason,
            "replacements": replacements,
        }
    )
    content_sha256 = _sha256(_content_bytes(successor))
    predecessor_integrity = r16.get("integrity")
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
        raise SuccessorBuildError("r17 successor output already exists or is ambiguous")
    target.write_bytes(raw)
    return target


def write_pins(root: Path, target: Path, successor: dict[str, object]) -> Path:
    """Complete the unsealed external pin template once, after artifact creation."""
    preflight_path = root / "tools/repository_preflight.py"
    preflight_original = preflight_path.read_text(encoding="utf-8")
    placeholder = '"UNSEALED_STARTUP_REPAIR_DYNAMIC_CAPTURE_R17_ARTIFACT"'
    if preflight_original.count(placeholder) != 1:
        raise SuccessorBuildError("r17 preflight admission is already sealed")
    linux_path = root / "alpaca_bot/linux_host_contract.py"
    linux_original = linux_path.read_text(encoding="utf-8")
    linux_placeholder = '"UNSEALED_STARTUP_REPAIR_LINUX_DYNAMIC_CAPTURE_R17_ARTIFACT"'
    if linux_original.count(linux_placeholder) != 1:
        raise SuccessorBuildError("r17 Linux content pin is already sealed")
    pin_path = root / "alpaca_bot/dynamic_capture_r17_pins.py"
    original = pin_path.read_text(encoding="utf-8")
    if "# UNSEALED_STARTUP_REPAIR_TEMPLATE" not in original:
        raise SuccessorBuildError("r17 pins are already sealed")
    raw = target.read_bytes()
    if (
        raw != _file_bytes(successor)
        or target.name != f"{OUTPUT_PREFIX}{_sha256(raw)}.json"
    ):
        raise SuccessorBuildError("r17 pin source artifact differs")
    rows = successor["replacements"]
    if not isinstance(rows, list):
        raise SuccessorBuildError("r17 pin rows are invalid")
    replacements = ",\n".join(
        "    DynamicCaptureR17ReplacementPin(**" + repr(row) + ")" for row in rows
    )
    integrity = successor["integrity"]
    if not isinstance(integrity, dict):
        raise SuccessorBuildError("r17 pin integrity is invalid")
    values = {
        "DYNAMIC_CAPTURE_R17_ARTIFACT_PATH": target.relative_to(root).as_posix(),
        "DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256": _sha256(raw),
        "DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256": integrity["content_sha256"],
        "DYNAMIC_CAPTURE_R17_APPROVED_AT_UTC": successor["approved_at_utc"],
        "DYNAMIC_CAPTURE_R17_REASON": successor["reason"],
        "DYNAMIC_CAPTURE_R17_SOURCE_REVISION": successor["source_revision"],
    }
    header = original.split("# UNSEALED_STARTUP_REPAIR_TEMPLATE")[0]
    body = "\n".join(f"{key}: Final = {value!r}" for key, value in values.items())
    pin_path.write_text(
        header
        + body
        + "\nDYNAMIC_CAPTURE_R17_REPLACEMENT_PINS: Final = (\n"
        + replacements
        + ",\n)\n",
        encoding="utf-8",
        newline="\n",
    )
    preflight_path.write_text(
        preflight_original.replace(
            placeholder, repr(target.relative_to(root).as_posix())
        ),
        encoding="utf-8",
        newline="\n",
    )
    linux_path.write_text(
        linux_original.replace(linux_placeholder, repr(target.relative_to(root).as_posix())),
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
