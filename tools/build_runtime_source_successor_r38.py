#!/usr/bin/env python3
"""Seal the historical-fixture checkout proof over immutable r37.

R36 coverage reconstructs an immutable historical closure from Git blobs when
the current checkout contains later replacements.  A depth-one CI checkout
cannot provide those blobs, so this additive successor records the CI
full-history requirement while preserving the R37 authority and verification
scope verbatim.  Its artifact is generated only after the owner reviews this
narrowly scoped CI repair.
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


R37_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
R37_LENGTH = 85_223
R37_BYTE_SHA256 = "e6e313417c16fbd63633968fbefe53a8261298126f70be81bc4fdc2e22a4a28d"
R37_CONTENT_SHA256 = "59360b8cb092f3eaa00c32debf505a12f01f3aee5bec47bc3bd1c82ddaba161d"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r38.json"
)
_WORKFLOW_PATH = ".github/workflows/ci.yml"
_RELEASE_MANIFEST_PATH = "ops/autonomy/windows-release-source-manifest.json"
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r38 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r37(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R37_PATH)
    if len(raw) != R37_LENGTH or _sha256(raw) != R37_BYTE_SHA256:
        raise SuccessorBuildError("r37 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r37 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r37 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R37_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R37_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r37 pinned predecessor content differs")
    return document


def validate_historical_fixture_checkout(root: Path) -> None:
    """Require offline CI to retain the Git history used by R36 fixtures."""

    try:
        workflow = closure_builder._read_public(root, _WORKFLOW_PATH).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SuccessorBuildError("CI workflow is not valid UTF-8") from exc
    workflow = workflow.replace("\r\n", "\n")
    marker = "  offline-verification:\n"
    if marker not in workflow:
        raise SuccessorBuildError("offline-verification job is unavailable")
    job = workflow.split(marker, 1)[1]
    # Limit the assertion to the first checkout/setup boundary in the
    # Windows offline job so another job's checkout cannot satisfy this gate.
    checkout_step = job.split(
        "      - uses: actions/setup-python@", 1
    )[0]
    if "      - uses: actions/checkout@" not in checkout_step:
        raise SuccessorBuildError("offline-verification checkout is unavailable")
    if "          fetch-depth: 0\n" not in checkout_step:
        raise SuccessorBuildError(
            "offline-verification checkout must retain full Git history"
        )


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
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
        # R36 introduced the isolated operator closure and R37 made its lock
        # checkout-stable.  Preserve those additive roots in every successor;
        # the original R24 discovery policy predates them.
        for relative, role in r37_builder.EXACT_R37_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r38 bound-file closure is ambiguous")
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
                    raise SuccessorBuildError("r38 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        bound_files = tuple(sorted(observed.values(), key=lambda item: item[0]))
        r37_builder.validate_checkout_stable_eol_policy(root, bound_files)
        return bound_files
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r38")) from exc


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
    validate_historical_fixture_checkout(root)
    r37 = _load_r37(root)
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
    predecessor_contract = r37.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r37 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "historical_r36_fixture_full_history_checkout": True,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v38",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260902-r38",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_HISTORICAL_FIXTURE_CHECKOUT_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R37_PATH,
            "manifest_byte_sha256": R37_BYTE_SHA256,
            "content_sha256": R37_CONTENT_SHA256,
        },
        # These are deliberately copied, not reconstructed.  R38 has no
        # model, source, order, live-money, or auto-apply authority to add.
        "authority": r37["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r37["private_material"],
        "verification_scope": r37["verification_scope"],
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
