#!/usr/bin/env python3
"""Report and manually quarantine historical runtime path-alias residue.

The default action is read-only.  Repair is never automatic: it requires the
literal backup acknowledgment, never deletes a path, and refuses differing
copies unless the operator explicitly selects which exact path to keep.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Mapping, Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from alpaca_bot.path_identity import (  # noqa: E402
    absolute_path,
    canonical_path,
    path_has_link_component,
    paths_equivalent,
)


SCHEMA_VERSION = "runtime_path_alias_audit_v1"
MAX_TREE_FILES = 16384
_STORE_NAMES = ("core.db", "core.sqlite3")
_SHA256 = re.compile(r"[0-9a-f]{64}")


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _tree_inventory(path: Path, *, exclude: Path | None = None) -> dict[str, object]:
    root = absolute_path(path)
    excluded = None if exclude is None else absolute_path(exclude)
    entries: list[dict[str, object]] = []
    for directory, names, files in os.walk(root, topdown=True, followlinks=False):
        base = Path(directory)
        if path_has_link_component(base):
            raise ValueError("runtime audit does not traverse links or junctions")
        names[:] = sorted(
            name
            for name in names
            if name != "quarantine"
            and (
                excluded is None
                or not paths_equivalent(base / name, excluded)
            )
        )
        for name in sorted(files):
            candidate = base / name
            if candidate.is_symlink() or not candidate.is_file():
                raise ValueError("runtime audit encountered a non-regular file")
            entries.append(
                {
                    "path": candidate.relative_to(root).as_posix(),
                    "size_bytes": candidate.stat().st_size,
                    "sha256": _file_sha256(candidate),
                }
            )
            if len(entries) > MAX_TREE_FILES:
                raise ValueError("runtime audit tree exceeds the fixed file bound")
    return {
        "kind": "directory",
        "file_count": len(entries),
        "tree_sha256": hashlib.sha256(_canonical(entries)).hexdigest(),
    }


def _content(path: Path, *, exclude: Path | None = None) -> dict[str, object]:
    if path.is_symlink() or path_has_link_component(path):
        raise ValueError("runtime audit path may not contain links or junctions")
    if path.is_file():
        return {
            "kind": "file",
            "size_bytes": path.stat().st_size,
            "sha256": _file_sha256(path),
        }
    if path.is_dir():
        return _tree_inventory(path, exclude=exclude)
    raise ValueError("runtime audit path is not a regular file or directory")


def _digest(content: Mapping[str, object]) -> str:
    value = content.get("sha256", content.get("tree_sha256"))
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise ValueError("runtime content digest is invalid")
    return value


def _finding(
    *,
    finding_id: str,
    kind: str,
    left: Path,
    right: Path,
    left_content: Mapping[str, object],
    right_content: Mapping[str, object],
    default_keep: Path | None,
    repairable: bool,
) -> dict[str, object]:
    return {
        "finding_id": finding_id,
        "kind": kind,
        "left_path": os.fspath(absolute_path(left)),
        "right_path": os.fspath(absolute_path(right)),
        "left_content": dict(left_content),
        "right_content": dict(right_content),
        "content_equal": _digest(left_content) == _digest(right_content),
        "default_keep_path": (
            None if default_keep is None else os.fspath(absolute_path(default_keep))
        ),
        "repairable": repairable,
    }


def _alias_finding(selected: Path, canonical: Path) -> dict[str, object] | None:
    selected_key = os.path.normcase(os.path.normpath(os.fspath(selected)))
    canonical_key = os.path.normcase(os.path.normpath(os.fspath(canonical)))
    if selected_key == canonical_key:
        return None
    return _finding(
        finding_id="alias-root",
        kind="PATH_SPELLING_DIVERGENCE",
        left=selected,
        right=canonical,
        left_content=_content(selected),
        right_content=_content(canonical),
        default_keep=None,
        repairable=False,
    )


def audit_runtime_paths(state_root: Path) -> dict[str, object]:
    selected = absolute_path(state_root)
    if path_has_link_component(selected):
        raise ValueError("state root may not contain links or junctions")
    if not selected.exists() or not selected.is_dir():
        raise ValueError("state root must be an existing directory")
    canonical_root = canonical_path(selected)
    findings: list[dict[str, object]] = []
    alias = _alias_finding(selected, canonical_root)
    if alias is not None:
        findings.append(alias)

    directories = sorted(
        (
            path
            for path in canonical_root.rglob("*")
            if path.is_dir() and "quarantine" not in path.relative_to(canonical_root).parts
        ),
        key=lambda item: item.as_posix(),
    )
    for child in directories:
        parent = child.parent
        if parent == canonical_root.parent:
            continue
        if child.name.casefold() != parent.name.casefold():
            continue
        finding_id = "nested-" + hashlib.sha256(
            os.fspath(child).encode("utf-8")
        ).hexdigest()[:16]
        findings.append(
            _finding(
                finding_id=finding_id,
                kind="NESTED_DUPLICATE_STATE_DIRECTORY",
                left=parent,
                right=child,
                left_content=_content(parent, exclude=child),
                right_content=_content(child),
                default_keep=parent,
                repairable=True,
            )
        )

    roots = (canonical_root, *directories)
    for directory in roots:
        names = {
            child.name.casefold(): child
            for child in directory.iterdir()
            if child.is_file()
        }
        if not all(name in names for name in _STORE_NAMES):
            continue
        legacy = names["core.db"]
        canonical_store = names["core.sqlite3"]
        finding_id = "store-" + hashlib.sha256(
            os.fspath(directory).encode("utf-8")
        ).hexdigest()[:16]
        findings.append(
            _finding(
                finding_id=finding_id,
                kind="SIBLING_DUPLICATE_STORE",
                left=legacy,
                right=canonical_store,
                left_content=_content(legacy),
                right_content=_content(canonical_store),
                default_keep=canonical_store,
                repairable=True,
            )
        )

    findings.sort(key=lambda item: (str(item["kind"]), str(item["left_path"])))
    unsigned: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "mode": "REPORT_ONLY",
        "state_root": os.fspath(canonical_root),
        "finding_count": len(findings),
        "findings": findings,
        "repair_actions": [],
        "deletions_performed": 0,
    }
    return {
        **unsigned,
        "report_sha256": hashlib.sha256(_canonical(unsigned)).hexdigest(),
    }


def _selected_keep(
    finding: Mapping[str, object],
    choices: Sequence[Path],
) -> Path:
    left = absolute_path(Path(str(finding["left_path"])))
    right = absolute_path(Path(str(finding["right_path"])))
    matches = [
        choice
        for choice in choices
        if paths_equivalent(choice, left) or paths_equivalent(choice, right)
    ]
    if len(matches) > 1:
        raise ValueError("more than one --keep choice selects the same finding")
    if matches:
        return left if paths_equivalent(matches[0], left) else right
    if finding["content_equal"] is not True:
        raise ValueError(
            f"differing copies require --keep for {finding['finding_id']}"
        )
    default = finding.get("default_keep_path")
    if not isinstance(default, str):
        raise ValueError("repairable finding has no safe default")
    return absolute_path(Path(default))


def _quarantine_target(root: Path, batch: Path, loser: Path) -> Path:
    try:
        relative = loser.relative_to(root)
    except ValueError as exc:
        raise ValueError("repair target is outside the state root") from exc
    target = batch / relative
    if target.exists():
        raise ValueError("quarantine destination already exists")
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


def repair_runtime_paths(
    state_root: Path,
    *,
    acknowledge_manual_backup_taken: bool,
    keep: Sequence[Path] = (),
    now_utc: datetime | None = None,
) -> dict[str, object]:
    if not acknowledge_manual_backup_taken:
        raise ValueError("repair requires --acknowledge-manual-backup-taken")
    report = audit_runtime_paths(state_root)
    root = Path(str(report["state_root"]))
    repairable = [
        item
        for item in report["findings"]
        if isinstance(item, Mapping) and item.get("repairable") is True
    ]
    choices = tuple(absolute_path(item) for item in keep)
    for choice in choices:
        if not any(
            paths_equivalent(choice, Path(str(item["left_path"])))
            or paths_equivalent(choice, Path(str(item["right_path"])))
            for item in repairable
        ):
            raise ValueError("--keep must exactly match one reported duplicate path")
    selected = [(item, _selected_keep(item, choices)) for item in repairable]
    for item, _ in selected:
        left = Path(str(item["left_path"]))
        right = Path(str(item["right_path"]))
        left_content = _content(
            left,
            exclude=(
                right
                if item["kind"] == "NESTED_DUPLICATE_STATE_DIRECTORY"
                else None
            ),
        )
        right_content = _content(right)
        if (
            left_content != item["left_content"]
            or right_content != item["right_content"]
        ):
            raise ValueError("duplicate content changed after the audit")
    matched_choices = {
        os.path.normcase(os.path.normpath(os.fspath(choice)))
        for item, selected_keep in selected
        for choice in choices
        if paths_equivalent(choice, selected_keep)
        or (
            paths_equivalent(choice, Path(str(item["left_path"])))
            or paths_equivalent(choice, Path(str(item["right_path"])))
        )
    }
    all_choices = {
        os.path.normcase(os.path.normpath(os.fspath(choice))) for choice in choices
    }
    if matched_choices != all_choices:
        raise ValueError("--keep must exactly match one reported duplicate path")

    observed = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    label = observed.strftime("%Y%m%dT%H%M%S.%fZ")
    batch = root / "quarantine" / label
    if batch.exists():
        raise ValueError("timestamped quarantine batch already exists")
    actions: list[dict[str, object]] = []
    selected.sort(
        key=lambda pair: max(
            len(Path(str(pair[0]["left_path"])).parts),
            len(Path(str(pair[0]["right_path"])).parts),
        ),
        reverse=True,
    )
    for finding, selected_keep in selected:
        left = Path(str(finding["left_path"]))
        right = Path(str(finding["right_path"]))
        loser = right if paths_equivalent(selected_keep, left) else left
        if (
            finding["kind"] == "NESTED_DUPLICATE_STATE_DIRECTORY"
            and paths_equivalent(selected_keep, right)
        ):
            staging = batch / ".selected" / finding["finding_id"]
            staging.parent.mkdir(parents=True, exist_ok=True)
            os.replace(right, staging)
            target = _quarantine_target(root, batch, left)
            os.replace(left, target)
            left.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staging, left)
            kept_final = left
        else:
            target = _quarantine_target(root, batch, loser)
            os.replace(loser, target)
            kept_final = selected_keep
        actions.append(
            {
                "finding_id": finding["finding_id"],
                "kept_input_path": os.fspath(selected_keep),
                "kept_final_path": os.fspath(kept_final),
                "quarantined_from_path": os.fspath(loser),
                "quarantined_to_path": os.fspath(target),
                "deleted": False,
            }
        )
    unsigned = {
        **{key: value for key, value in report.items() if key != "report_sha256"},
        "mode": "REPAIRED_TO_QUARANTINE",
        "repair_actions": actions,
        "deletions_performed": 0,
    }
    return {
        **unsigned,
        "report_sha256": hashlib.sha256(_canonical(unsigned)).hexdigest(),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--repair", action="store_true")
    parser.add_argument("--acknowledge-manual-backup-taken", action="store_true")
    parser.add_argument("--keep", type=Path, action="append", default=[])
    args = parser.parse_args(argv)
    if not args.repair and (args.acknowledge_manual_backup_taken or args.keep):
        parser.error("backup acknowledgment and --keep require --repair")
    report = (
        repair_runtime_paths(
            args.state_root,
            acknowledge_manual_backup_taken=args.acknowledge_manual_backup_taken,
            keep=args.keep,
        )
        if args.repair
        else audit_runtime_paths(args.state_root)
    )
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["audit_runtime_paths", "main", "repair_runtime_paths"]
