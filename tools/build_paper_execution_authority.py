#!/usr/bin/env python3
"""Build the Git-rooted paper-execution authority source seal.

The builder is deliberately offline and reads only an exact public allowlist.
It does not inspect credentials, runtime state, broker data, or provider data.
The July paper-validation artifact is retained only as historical evidence; it
does not attest the current source bytes and grants no execution authority.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
from typing import Mapping, cast


BASELINE_COMMIT = "d232c63dc418313b60f4d15d0a805c220bd96d46"
BASELINE_TREE = "6f984eff31d73fd6b221dce6d962c562f237991e"
BASELINE_BRANCH = "main"
OUTPUT_PATH = (
    "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json"
)
HISTORICAL_VALIDATION_PATH = (
    "artifacts/baselines/paper_execution_validated_20260723.json"
)
HISTORICAL_VALIDATION_LENGTH = 1_897
HISTORICAL_VALIDATION_BYTE_SHA256 = (
    "9d0b4b691ead1d8acb9bf990c506d0fb50238c25e3c6c32e7b3170d6ae448fce"
)
DYNAMIC_R7_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json"
)
DYNAMIC_R7_BYTE_SHA256 = (
    "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"
)
DYNAMIC_R7_CONTENT_SHA256 = (
    "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"
)
STATIC_GUARD_PATH = "alpaca_bot/static_guard.py"
STATIC_GUARD_LENGTH = 21_721
STATIC_GUARD_SHA256 = "c6aa992ced6b0f2c8ef3b4a5dd537c54766c804bc82dca6b5bdda3b73fa6dbe5"
MAX_BOUND_FILE_BYTES = 2_000_000
MAX_MANIFEST_BYTES = 1_000_000

PAPER_SOURCE_BINDINGS = (
    ("alpaca_bot/autonomy.py", "CONTROLLER_AND_DURABLE_DISPATCH_AUTHORITY"),
    ("alpaca_bot/autonomous_canary.py", "OWNER_SCOPED_PAPER_LIFECYCLE"),
    ("alpaca_bot/broker.py", "FIXED_PAPER_TRANSPORT_BOUNDARY"),
    ("alpaca_bot/execution.py", "DURABLE_INTENT_EXECUTOR"),
    ("alpaca_bot/storage.py", "DURABLE_LEDGER_AND_LEASE_AUTHORITY"),
)
PAPER_VERIFICATION_COMPANIONS = (
    ("tests/test_alpaca_paper_execution_adapter.py", "PAPER_ADAPTER_MECHANICS"),
    ("tests/test_autonomous_canary.py", "OWNER_SCOPED_LIFECYCLE_AND_RECOVERY"),
    ("tests/test_autonomy.py", "CONTROLLER_AND_DISPATCH_FENCES"),
    ("tests/test_broker.py", "FIXED_PAPER_TRANSPORT"),
    ("tests/test_core_execution_reconciliation.py", "EXECUTION_RECONCILIATION"),
    ("tests/test_core_storage_safety.py", "DURABLE_STORAGE_SAFETY"),
    ("tests/test_static_guard.py", "STATIC_SUBMIT_CALLSITE_GUARD"),
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_GIT_OID_RE = re.compile(r"^[0-9a-f]{40}$")
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)
_PATH_RE = re.compile(r"^[A-Za-z0-9_.\-/]+$")
_PRIVATE_PARTS = frozenset(
    {
        ".env",
        "broker_exports",
        "captures",
        "credentials",
        "private",
        "provider_payloads",
        "raw_data",
        "runtime",
        "secrets",
        "state",
    }
)


class PaperAuthorityBuildError(RuntimeError):
    """The requested seal could not be produced without weakening provenance."""


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def canonical_file_bytes(value: object) -> bytes:
    return _content_bytes(value) + b"\n"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _relative_path(relative: str) -> PurePosixPath:
    if (
        not isinstance(relative, str)
        or not 1 <= len(relative) <= 240
        or _PATH_RE.fullmatch(relative) is None
    ):
        raise PaperAuthorityBuildError("bound path is invalid")
    path = PurePosixPath(relative)
    if (
        path.is_absolute()
        or path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in path.parts)
        or any(part.casefold() in _PRIVATE_PARTS for part in path.parts)
    ):
        raise PaperAuthorityBuildError("bound path leaves the public repository scope")
    return path


def _read_regular(root: Path, relative: str, *, maximum: int) -> bytes:
    path = _relative_path(relative)
    candidate = root.joinpath(*path.parts)
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        if resolved != candidate or candidate.is_symlink() or not candidate.is_file():
            raise PaperAuthorityBuildError("bound file is unavailable or unsafe")
        size = candidate.stat().st_size
        if isinstance(size, bool) or not 1 <= size <= maximum:
            raise PaperAuthorityBuildError("bound file size is invalid")
        raw = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise PaperAuthorityBuildError("bound file is unavailable or unsafe") from exc
    if len(raw) != size:
        raise PaperAuthorityBuildError("bound file changed while it was read")
    return raw


def _require_length(value: object, label: str, maximum: int) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= maximum
    ):
        raise PaperAuthorityBuildError(f"{label} length is invalid")
    return value


def _run_git(root: Path, arguments: list[str]) -> bytes:
    completed = subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=False,
        capture_output=True,
    )
    if completed.returncode != 0:
        raise PaperAuthorityBuildError("Git baseline provenance is unavailable")
    return completed.stdout


def _git_text(root: Path, arguments: list[str]) -> str:
    try:
        return _run_git(root, arguments).decode("ascii").strip()
    except UnicodeDecodeError as exc:
        raise PaperAuthorityBuildError("Git baseline provenance is invalid") from exc


def _git_blob(root: Path, commit: str, relative: str) -> bytes:
    path = _relative_path(relative)
    return _run_git(root, ["cat-file", "blob", f"{commit}:{path.as_posix()}"])


def _require_unique(paths: list[str]) -> None:
    if len(paths) != len(set(paths)):
        raise PaperAuthorityBuildError("bound paths contain a duplicate")
    for path in paths:
        _relative_path(path)


def _stable_public_snapshot(root: Path, paths: list[str]) -> dict[str, bytes]:
    _require_unique(paths)
    first = {
        path: _read_regular(
            root,
            path,
            maximum=MAX_MANIFEST_BYTES
            if path.endswith(".json")
            else MAX_BOUND_FILE_BYTES,
        )
        for path in paths
    }
    second = {
        path: _read_regular(
            root,
            path,
            maximum=MAX_MANIFEST_BYTES
            if path.endswith(".json")
            else MAX_BOUND_FILE_BYTES,
        )
        for path in paths
    }
    if first != second:
        raise PaperAuthorityBuildError("a bound input changed during the build")
    return first


def _parse_document(raw: bytes, label: str) -> dict[str, object]:
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise PaperAuthorityBuildError(f"{label} is not valid JSON") from exc
    if not isinstance(value, dict):
        raise PaperAuthorityBuildError(f"{label} is not a JSON document")
    return cast(dict[str, object], value)


def _content_sha256(document: Mapping[str, object]) -> str:
    return _sha256(
        _content_bytes(
            {key: value for key, value in document.items() if key != "integrity"}
        )
    )


def _verify_git_root(root: Path) -> None:
    for _attempt in range(2):
        commit = _git_text(root, ["rev-parse", "HEAD"])
        tree = _git_text(root, ["rev-parse", "HEAD^{tree}"])
        branch = _git_text(root, ["branch", "--show-current"])
        if (
            commit != BASELINE_COMMIT
            or tree != BASELINE_TREE
            or branch != BASELINE_BRANCH
            or _GIT_OID_RE.fullmatch(commit) is None
            or _GIT_OID_RE.fullmatch(tree) is None
        ):
            raise PaperAuthorityBuildError(
                "Git root differs from the authorized baseline"
            )


def _baseline_rows(
    root: Path, bindings: tuple[tuple[str, str], ...]
) -> dict[str, bytes]:
    first = {path: _git_blob(root, BASELINE_COMMIT, path) for path, _role in bindings}
    second = {path: _git_blob(root, BASELINE_COMMIT, path) for path, _role in bindings}
    if first != second:
        raise PaperAuthorityBuildError("Git baseline blobs changed during the build")
    return first


def _verify_dynamic_guard(
    snapshot: Mapping[str, bytes],
) -> dict[str, object]:
    artifact_raw = snapshot[DYNAMIC_R7_PATH]
    if _sha256(artifact_raw) != DYNAMIC_R7_BYTE_SHA256:
        raise PaperAuthorityBuildError("dynamic r7 artifact byte identity differs")
    document = _parse_document(artifact_raw, "dynamic r7 artifact")
    integrity = document.get("integrity")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or integrity.get("content_sha256") != DYNAMIC_R7_CONTENT_SHA256
        or _content_sha256(document) != DYNAMIC_R7_CONTENT_SHA256
        or not isinstance(replacements, list)
    ):
        raise PaperAuthorityBuildError("dynamic r7 artifact integrity differs")
    matches = [
        row
        for row in replacements
        if isinstance(row, Mapping) and row.get("path") == STATIC_GUARD_PATH
    ]
    if len(matches) != 1:
        raise PaperAuthorityBuildError("dynamic r7 static-guard row is unavailable")
    row = cast(Mapping[str, object], matches[0])
    length = row.get("effective_length_bytes")
    digest = row.get("effective_sha256")
    if (
        isinstance(length, bool)
        or length != STATIC_GUARD_LENGTH
        or digest != STATIC_GUARD_SHA256
        or len(snapshot[STATIC_GUARD_PATH]) != STATIC_GUARD_LENGTH
        or _sha256(snapshot[STATIC_GUARD_PATH]) != STATIC_GUARD_SHA256
    ):
        raise PaperAuthorityBuildError("dynamic r7 static-guard binding differs")
    return {
        "artifact_path": DYNAMIC_R7_PATH,
        "artifact_manifest_byte_sha256": DYNAMIC_R7_BYTE_SHA256,
        "artifact_content_sha256": DYNAMIC_R7_CONTENT_SHA256,
        "static_guard_binding": {
            "path": STATIC_GUARD_PATH,
            "effective_length_bytes": STATIC_GUARD_LENGTH,
            "effective_sha256": STATIC_GUARD_SHA256,
            "authority_role": "STATIC_SUBMIT_CALLSITE_GUARD",
        },
    }


def build_paper_execution_authority(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
) -> dict[str, object]:
    supplied_root = Path(root)
    if supplied_root.is_symlink():
        raise PaperAuthorityBuildError("repository root is unavailable or unsafe")
    root = supplied_root.resolve()
    if not root.is_dir():
        raise PaperAuthorityBuildError("repository root is unavailable or unsafe")
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise PaperAuthorityBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(value in reason for value in "\x00\r\n"):
        raise PaperAuthorityBuildError("reason is invalid")
    _require_length(
        HISTORICAL_VALIDATION_LENGTH,
        "historical validation",
        MAX_MANIFEST_BYTES,
    )
    _require_length(STATIC_GUARD_LENGTH, "static guard", MAX_BOUND_FILE_BYTES)

    source_paths = [path for path, _role in PAPER_SOURCE_BINDINGS]
    companion_paths = [path for path, _role in PAPER_VERIFICATION_COMPANIONS]
    all_paths = [
        *source_paths,
        *companion_paths,
        HISTORICAL_VALIDATION_PATH,
        DYNAMIC_R7_PATH,
        STATIC_GUARD_PATH,
    ]
    _verify_git_root(root)
    snapshot = _stable_public_snapshot(root, all_paths)
    baseline_sources = _baseline_rows(root, PAPER_SOURCE_BINDINGS)
    baseline_companions = _baseline_rows(root, PAPER_VERIFICATION_COMPANIONS)
    _verify_git_root(root)

    historical_raw = snapshot[HISTORICAL_VALIDATION_PATH]
    if (
        len(historical_raw) != HISTORICAL_VALIDATION_LENGTH
        or _sha256(historical_raw) != HISTORICAL_VALIDATION_BYTE_SHA256
    ):
        raise PaperAuthorityBuildError("historical validation reference differs")
    historical = _parse_document(historical_raw, "historical validation reference")
    validated_execution = historical.get("validated_execution")
    if (
        historical.get("schema_version") != 1
        or historical.get("baseline_id")
        != "paper_execution_validated_20260723_pval_60efb81ca65e"
        or not isinstance(validated_execution, Mapping)
        or validated_execution.get("strategy_edge_validated") is not False
        or validated_execution.get("adaptive_champion") != "NO_TRADE"
        or validated_execution.get("live_money_execution") != "FORBIDDEN"
        or validated_execution.get("paper_host") != "https://paper-api.alpaca.markets"
        or historical.get("secret_values_included") is not False
        or any(
            key in historical
            for key in (
                "current_source_attestation",
                "current_paper_readiness_claimed",
                "current_flatness_claimed",
                "grants_execution_authority",
            )
        )
    ):
        raise PaperAuthorityBuildError("historical validation identity differs")

    source_rows: list[dict[str, object]] = []
    for path, role in PAPER_SOURCE_BINDINGS:
        prior = baseline_sources[path]
        effective = snapshot[path]
        if prior == effective:
            raise PaperAuthorityBuildError(
                f"{path} is unchanged from the authorized Git root"
            )
        source_rows.append(
            {
                "path": path,
                "baseline_length_bytes": len(prior),
                "baseline_sha256": _sha256(prior),
                "effective_length_bytes": len(effective),
                "effective_sha256": _sha256(effective),
                "authority_role": role,
                "scope": "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY",
            }
        )

    companion_rows = [
        {
            "path": path,
            "baseline_length_bytes": len(baseline_companions[path]),
            "baseline_sha256": _sha256(baseline_companions[path]),
            "effective_length_bytes": len(snapshot[path]),
            "effective_sha256": _sha256(snapshot[path]),
            "verification_role": role,
            "evidence_scope": "MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
        }
        for path, role in PAPER_VERIFICATION_COMPANIONS
    ]

    document: dict[str, object] = {
        "schema_version": "paper-execution-authority-source-binding-v1",
        "manifest_id": "paper-execution-authority-source-binding-20260814-r1",
        "status": "SEALED_CURRENT_SOURCE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_PAPER_EXECUTION_SOURCE_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "git_root": {
            "branch": BASELINE_BRANCH,
            "baseline_commit": BASELINE_COMMIT,
            "baseline_tree": BASELINE_TREE,
            "revision_identity": "BASELINE_GIT_TREE_PLUS_EXACT_EFFECTIVE_SOURCE_HASHES",
        },
        "authority": {
            "paper_endpoint": "https://paper-api.alpaca.markets",
            "paper_only": True,
            "bounded_paper_execution": "EXISTING_AUTHORITY_ONLY",
            "live_money_execution": "STRUCTURALLY_FORBIDDEN",
            "no_trade_fallback": "NO_TRADE",
            "long_only": True,
            "leverage_allowed": False,
            "account_wide_cancellation_allowed": False,
            "account_wide_liquidation_allowed": False,
            "strategy_parameters_changed": False,
            "risk_policy_changed": False,
            "execution_authority_expanded": False,
            "production_symbol_universe_changed": False,
            "runtime_git_authority": "NONE",
            "runtime_source_authority": "NONE",
            "current_session_readiness_claimed": False,
            "current_flatness_claimed": False,
            "order_instruction": "NONE",
        },
        "historical_validation_reference": {
            "path": HISTORICAL_VALIDATION_PATH,
            "length_bytes": HISTORICAL_VALIDATION_LENGTH,
            "manifest_byte_sha256": HISTORICAL_VALIDATION_BYTE_SHA256,
            "historical_only": True,
            "current_source_attestation": False,
            "current_paper_readiness_claimed": False,
            "current_flatness_claimed": False,
            "grants_execution_authority": False,
        },
        "dynamic_static_guard_dependency": _verify_dynamic_guard(snapshot),
        "source_bindings": source_rows,
        "verification_companion_bindings": companion_rows,
        "verification_scope": {
            "offline_network_free": True,
            "credential_reads": 0,
            "broker_clients_created": 0,
            "order_mutations": 0,
            "current_source_hashes_attested": True,
            "paper_execution_revalidated": False,
            "strategy_edge_claimed": False,
        },
        "private_material": {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        },
    }
    if snapshot != _stable_public_snapshot(root, all_paths):
        raise PaperAuthorityBuildError("a bound input changed during the build")
    _verify_git_root(root)
    content_sha256 = _content_sha256(document)
    document["integrity"] = {
        "algorithm": "sha256",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": content_sha256,
        "content_address": f"sha256:{content_sha256}",
    }
    return document


def write_paper_execution_authority(root: Path, document: dict[str, object]) -> Path:
    supplied_root = Path(root)
    if supplied_root.is_symlink():
        raise PaperAuthorityBuildError("repository root is unavailable or unsafe")
    root = supplied_root.resolve()
    target = root.joinpath(*_relative_path(OUTPUT_PATH).parts)
    parent = target.parent
    try:
        resolved_parent = parent.resolve(strict=True)
        resolved_parent.relative_to(root)
    except (OSError, ValueError) as exc:
        raise PaperAuthorityBuildError("paper authority output is unsafe") from exc
    if (
        resolved_parent != parent
        or parent.is_symlink()
        or target.is_symlink()
        or target.exists()
    ):
        raise PaperAuthorityBuildError(
            "paper authority output already exists or is unsafe"
        )
    approved_at = document.get("approval_timestamp_utc")
    reason = document.get("reason")
    if not isinstance(approved_at, str) or not isinstance(reason, str):
        raise PaperAuthorityBuildError("paper authority output document is invalid")
    rebuilt = build_paper_execution_authority(
        root,
        approved_at_utc=approved_at,
        reason=reason,
    )
    if rebuilt != document:
        raise PaperAuthorityBuildError("paper authority inputs changed before output")
    if target.exists() or target.is_symlink():
        raise PaperAuthorityBuildError("paper authority output already exists")
    raw = canonical_file_bytes(document)
    try:
        with target.open("xb") as handle:
            handle.write(raw)
    except FileExistsError as exc:
        raise PaperAuthorityBuildError("paper authority output already exists") from exc
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True, help="UTC timestamp")
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        document = build_paper_execution_authority(
            args.root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
        )
        target = write_paper_execution_authority(args.root, document)
    except (OSError, PaperAuthorityBuildError) as exc:
        print(f"PAPER_AUTHORITY_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    integrity = cast(Mapping[str, object], document["integrity"])
    print(f"paper authority written: {target}")
    print(f"content_sha256: {integrity['content_sha256']}")
    print("next: finalize runtime r21; this builder does not stage or publish files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
