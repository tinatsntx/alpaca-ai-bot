#!/usr/bin/env python3
"""Build the additive Phase 12 runtime-v9 r24 source successor.

The artifact seals the exact reviewed Phase 12 production, operations,
documentation, test, and CI closure over immutable r23.  It deliberately does
not include the subsequently generated Windows release-source manifest: that
manifest binds this r24 artifact and is itself authenticated out of band by
the privileged Stage-0 command, avoiding a hash cycle.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


R23_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260819_r23.json"
)
R23_LENGTH = 16_133
R23_BYTE_SHA256 = "495aac7c8a0f967ace2b0334504b010db91b098546495cc77dac21b26c9cf9c6"
R23_CONTENT_SHA256 = "8138c238ac274fba9a8ae550d5ce49b1d5c70ffb66953a1a5aa43d952db88fb4"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json"
)
MAX_BOUND_FILE_BYTES = 64 * 1024 * 1024

# This closure is intentionally broader than the runtime import set because
# Phase 12 also changed privileged launch, migration, CI, documentation, and
# exploit-regression bytes.  The root/suffix policy is fixed here; the emitted
# manifest freezes every discovered path and rejects additions or omissions at
# load time.  Existing sealed artifacts are not rewritten.
EXACT_BOUND_FILES: tuple[tuple[str, str], ...] = (
    (".dockerignore", "RELEASE_CONFIGURATION"),
    (".gitattributes", "RELEASE_CONFIGURATION"),
    (".github/workflows/ci.yml", "CI"),
    ("Dockerfile.render", "OPERATIONS"),
    ("docs/LINUX_SYSTEMD_MIGRATION.md", "DOCUMENTATION"),
    ("docs/RENDER_BACKGROUND_WORKER_MIGRATION.md", "DOCUMENTATION"),
    ("docs/RENDER_OPERATOR_DASHBOARD.md", "DOCUMENTATION"),
    ("docs/WINDOWS_STAGE0_BOOTSTRAP.md", "DOCUMENTATION"),
    (
        "docs/codex/PHASE_12_RUNTIME_RELIABILITY_AND_LINUX_MIGRATION.md",
        "DOCUMENTATION",
    ),
    ("docs/codex/reports/PHASE_12_REPORT.md", "DOCUMENTATION"),
    ("pyproject.toml", "RELEASE_CONFIGURATION"),
    ("README.md", "DOCUMENTATION"),
    ("render.yaml", "OPERATIONS"),
    ("requirements-render.lock", "RELEASE_CONFIGURATION"),
)
BOUND_ROOTS: tuple[tuple[str, frozenset[str], str], ...] = (
    ("alpaca_bot", frozenset({".py"}), "PRODUCTION_SOURCE"),
    ("artifacts/baselines", frozenset({".json"}), "IMMUTABLE_ARTIFACT"),
    ("artifacts/research", frozenset({".json"}), "IMMUTABLE_ARTIFACT"),
    ("ops/autonomy", frozenset({".json", ".ps1"}), "OPERATIONS"),
    ("ops/linux_systemd", frozenset({".in", ".md", ".py"}), "OPERATIONS"),
    ("ops/render_worker", frozenset({".py"}), "OPERATIONS"),
    ("ops/render_dashboard", frozenset({".ps1"}), "OPERATIONS"),
    ("tests", frozenset({".json", ".py"}), "TEST"),
    ("tools", frozenset({".py"}), "BUILDER"),
)
EXCLUDED_BOUND_FILES = frozenset(
    {
        OUTPUT_PATH,
        "ops/autonomy/windows-release-source-manifest.json",
    }
)

_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """Raised when the public, offline source closure cannot be sealed."""


def _canonical(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        + b"\n"
    )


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


def _read_public(root: Path, relative: str) -> bytes:
    relative_path = PurePosixPath(relative)
    if (
        not relative
        or relative_path.is_absolute()
        or relative_path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in relative_path.parts)
        or re.fullmatch(r"[A-Za-z0-9_.\-/]+", relative) is None
    ):
        raise SuccessorBuildError(f"{relative} path is invalid")
    path = root.joinpath(*relative_path.parts)
    try:
        resolved_root = root.resolve(strict=True)
        resolved = path.resolve(strict=True)
        resolved.relative_to(resolved_root)
        if resolved != path or path.is_symlink() or not path.is_file():
            raise SuccessorBuildError(f"{relative} is unavailable or unsafe")
        before = path.stat()
        raw = path.read_bytes()
        after = path.stat()
    except (OSError, ValueError) as exc:
        raise SuccessorBuildError(f"{relative} is unavailable or unsafe") from exc
    if (
        not 1 <= len(raw) <= MAX_BOUND_FILE_BYTES
        or before.st_size != len(raw)
        or after.st_size != len(raw)
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise SuccessorBuildError(f"{relative} changed or has invalid size")
    return raw


def _load_r23(root: Path) -> dict[str, object]:
    raw = _read_public(root, R23_PATH)
    if len(raw) != R23_LENGTH or _sha256(raw) != R23_BYTE_SHA256:
        raise SuccessorBuildError("r23 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r23 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r23 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R23_CONTENT_SHA256
        or _sha256(_content_bytes(material)) != R23_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r23 pinned predecessor content differs")
    return document


def discover_bound_files(
    root: Path,
    *,
    excluded_bound_files: frozenset[str] = EXCLUDED_BOUND_FILES,
) -> tuple[tuple[str, str], ...]:
    """Return the exact public Phase 12 closure under the fixed root policy."""

    observed: dict[str, tuple[str, str]] = {}

    def add(relative: str, role: str) -> None:
        folded = relative.casefold()
        if relative in excluded_bound_files:
            return
        if folded in observed:
            raise SuccessorBuildError("r24 bound-file closure is ambiguous")
        observed[folded] = (relative, role)

    for relative, role in EXACT_BOUND_FILES:
        _read_public(root, relative)
        add(relative, role)
    for relative_root, suffixes, role in BOUND_ROOTS:
        directory = root.joinpath(*PurePosixPath(relative_root).parts)
        try:
            if directory.is_symlink() or not directory.is_dir():
                raise SuccessorBuildError(
                    f"{relative_root} closure root is unavailable or unsafe"
                )
            candidates = sorted(directory.rglob("*"))
        except OSError as exc:
            raise SuccessorBuildError(
                f"{relative_root} closure root is unavailable or unsafe"
            ) from exc
        for candidate in candidates:
            if candidate.suffix not in suffixes:
                continue
            try:
                relative = candidate.relative_to(root).as_posix()
            except ValueError as exc:
                raise SuccessorBuildError("r24 closure escaped the repository") from exc
            _read_public(root, relative)
            add(relative, role)
    return tuple(sorted(observed.values(), key=lambda item: item[0]))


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
    r23 = _load_r23(root)
    bound_files = discover_bound_files(root)
    rows: list[dict[str, object]] = []
    for relative, role in bound_files:
        raw = _read_public(root, relative)
        rows.append(
            {
                "path": relative,
                "role": role,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
            }
        )

    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v24",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260824-r24",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_PHASE_12_RUNTIME_RELIABILITY",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R23_PATH,
            "manifest_byte_sha256": R23_BYTE_SHA256,
            "content_sha256": R23_CONTENT_SHA256,
        },
        "authority": r23["authority"],
        "phase12_contract": {
            "repair_scope": "RUNTIME_RELIABILITY_AND_LINUX_SYSTEMD_MIGRATION",
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
            "cold_evidence_rewritten_or_deleted": False,
            "windows_recursive_hot_path_acl_scan_removed": True,
            "cold_evidence_verified_by_content_at_consumption": True,
            "bounded_unique_bar_evidence": True,
            "single_owned_stream_per_session_generation": True,
            "quote_age_limit_widened": False,
            "terminal_session_and_watchdog_recovery_rendered_separately": True,
            "linux_service_user_unprivileged": True,
            "linux_activation_requires_explicit_destination": True,
            "render_background_worker_added": True,
            "render_loopback_dashboard_added": True,
            "render_dashboard_public_endpoint_added": False,
            "render_dashboard_mutation_authority_added": False,
            "render_runtime_git_authority_added": False,
            "local_operator_draft_decision_only": True,
            "local_operator_auto_apply": False,
            "render_persistent_single_writer_state": True,
            "render_live_money_authority_added": False,
            "windows_release_manifest_built_after_r24": True,
            "windows_release_manifest_self_inclusion": False,
        },
        "bound_files": rows,
        "private_material": {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        },
        "verification_scope": {
            "offline_network_free": True,
            "credential_reads": 0,
            "broker_clients_created": 0,
            "order_mutations": 0,
            "strategy_edge_claimed": False,
            "ubuntu_runtime_seal_execution": "MANDATORY_CI_PENDING",
            "live_linux_activation": "OWNER_DESTINATION_REQUIRED",
        },
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = _sha256(_content_bytes(material))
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
    target.write_bytes(_canonical(successor))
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
