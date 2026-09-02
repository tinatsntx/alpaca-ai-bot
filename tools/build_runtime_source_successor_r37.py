#!/usr/bin/env python3
"""Seal the checkout-stable cloud-operator lock policy over immutable r36."""

from __future__ import annotations

import argparse
from fnmatch import fnmatchcase
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R36_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r36.json"
)
R36_LENGTH = 84_547
R36_BYTE_SHA256 = "dd034c052d78d577089f0c4e4b3c176ad374a3c50766f4854870f7fa56276e61"
R36_CONTENT_SHA256 = "d067b817868b358926c65bd6c70aaa024139e7e3e1ea5a3138cf798790737dbd"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
EXACT_R37_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),
)
R37_BOUND_ROOTS: tuple[tuple[str, frozenset[str], str], ...] = (
    ("ops/cloud_operator", frozenset({".py"}), "OPERATIONS"),
)
_LOCK_PATH = "requirements-cloud-operator.lock"
_TEXT_SUFFIXES = frozenset(
    {".in", ".json", ".jsonl", ".lock", ".md", ".ps1", ".py", ".toml", ".txt", ".yaml", ".yml"}
)
_TEXT_FILENAMES = frozenset({".dockerignore", ".gitattributes", "Dockerfile.render"})
_VALID_EOL_POLICIES = frozenset({"lf", "crlf"})
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r37 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r36(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R36_PATH)
    if len(raw) != R36_LENGTH or _sha256(raw) != R36_BYTE_SHA256:
        raise SuccessorBuildError("r36 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r36 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r36 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R36_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R36_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r36 pinned predecessor content differs")
    return document


def _parse_gitattributes(root: Path) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Read simple portable EOL rules without depending on Git being present."""

    try:
        raw = closure_builder._read_public(root, ".gitattributes")
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SuccessorBuildError(".gitattributes is not valid UTF-8") from exc
    rules: list[tuple[str, tuple[str, ...]]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        tokens = tuple(stripped.split())
        if len(tokens) < 2:
            raise SuccessorBuildError(
                f".gitattributes line {line_number} is invalid"
            )
        rules.append((tokens[0], tokens[1:]))
    return tuple(rules)


def _matches_gitattributes_pattern(relative: str, pattern: str) -> bool:
    pattern = pattern.removeprefix("/")
    if pattern.endswith("/"):
        pattern += "*"
    if fnmatchcase(relative, pattern):
        return True
    # Git patterns without a slash apply to a basename at any depth.  The
    # second check keeps that behavior explicit rather than calling Git.
    return "/" not in pattern and fnmatchcase(PurePosixPath(relative).name, pattern)


def _effective_eol_policy(
    relative: str, rules: tuple[tuple[str, tuple[str, ...]], ...]
) -> str | None:
    policy: str | None = None
    for pattern, attributes in rules:
        if not _matches_gitattributes_pattern(relative, pattern):
            continue
        for attribute in attributes:
            if attribute.startswith("eol="):
                candidate = attribute.removeprefix("eol=")
                policy = candidate if candidate in _VALID_EOL_POLICIES else None
            elif attribute in {"eol", "-eol", "!eol"}:
                policy = None
    return policy


def _is_text_bound_path(relative: str) -> bool:
    path = PurePosixPath(relative)
    return path.name in _TEXT_FILENAMES or path.suffix.casefold() in _TEXT_SUFFIXES


def validate_checkout_stable_eol_policy(
    root: Path, bound_files: tuple[tuple[str, str], ...]
) -> None:
    """Require an explicit, portable EOL policy for every bound text file."""

    rules = _parse_gitattributes(root)
    for relative, _role in bound_files:
        if not _is_text_bound_path(relative):
            continue
        policy = _effective_eol_policy(relative, rules)
        if policy not in _VALID_EOL_POLICIES:
            raise SuccessorBuildError(
                f"{relative} lacks an explicit checkout-stable EOL policy"
            )

    # The operator lock is consumed by a hash-enforcing installer.  Keep its
    # rule exact and LF-only so Windows and Linux checkouts expose identical
    # dependency bytes to the Render build.
    if not any(
        pattern == _LOCK_PATH
        and "text" in attributes
        and "eol=lf" in attributes
        for pattern, attributes in rules
    ):
        raise SuccessorBuildError(
            f"{_LOCK_PATH} lacks required checkout-stable text eol=lf policy"
        )


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    try:
        observed = {
            relative.casefold(): (relative, role)
            for relative, role in closure_builder.discover_bound_files(
                root,
                excluded_bound_files=frozenset(
                    {OUTPUT_PATH, "ops/autonomy/windows-release-source-manifest.json"}
                ),
            )
        }
        for relative, role in EXACT_R37_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r37 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative_root, suffixes, role in R37_BOUND_ROOTS:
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
                    raise SuccessorBuildError("r37 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        bound_files = tuple(sorted(observed.values(), key=lambda item: item[0]))
        validate_checkout_stable_eol_policy(root, bound_files)
        return bound_files
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r37")) from exc


def build_successor(
    root: Path, *, approved_at_utc: str, reason: str
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(c in reason for c in "\x00\r\n"):
        raise SuccessorBuildError("reason is invalid")
    r36 = _load_r36(root)
    rows = []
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
    predecessor_contract = r36.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r36 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "cloud_operator_lock_checkout_stable": True,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v37",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260902-r37",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_CHECKOUT_STABLE_CLOUD_OPERATOR_LOCK",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R36_PATH,
            "manifest_byte_sha256": R36_BYTE_SHA256,
            "content_sha256": R36_CONTENT_SHA256,
        },
        "authority": r36["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r36["private_material"],
        "verification_scope": r36["verification_scope"],
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    digest = _sha256(closure_builder._content_bytes(material))
    successor["integrity"] = {
        "algorithm": "sha256",
        "content_address": f"sha256:{digest}",
        "content_sha256": digest,
        "scope": "canonical_json_excluding_top_level_integrity",
    }
    return successor


def write_successor(root: Path, successor: dict[str, object]) -> Path:
    target = root / OUTPUT_PATH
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
            root, approved_at_utc=args.approved_at, reason=args.reason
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
