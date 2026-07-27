"""Content-addressed transport for bounded replay-fixture inputs.

Schema ``fixture_input_manifest_v1``:

```
{
  "schema_version": "fixture_input_manifest_v1",
  "manifest_sha256": "<SHA-256 of canonical {schema_version, entries}>",
  "entries": [
    {"path": "<absolute or manifest-relative path>",
     "sha256": "<exact file-byte SHA-256>",
     "size_bytes": 123}
  ]
}
```

The complete manifest and every entry are verified before any fixture path is
returned to a parser. A single size/hash/path failure rejects the whole input;
partial fixture loading is forbidden.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .path_identity import absolute_path, path_has_link_component


SCHEMA_VERSION = "fixture_input_manifest_v1"
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_MANIFEST_ENTRIES = 4096
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class FixtureManifestError(ValueError):
    """A fixture manifest or one of its entries failed closed."""


@dataclass(frozen=True, slots=True)
class FixtureManifestEntry:
    path: Path
    sha256: str
    size_bytes: int


@dataclass(frozen=True, slots=True)
class LoadedFixtureManifest:
    path: Path
    manifest_sha256: str
    entries: tuple[FixtureManifestEntry, ...]

    @property
    def fixture_paths(self) -> tuple[Path, ...]:
        return tuple(item.path for item in self.entries)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _unsigned(entries: Sequence[dict[str, object]]) -> dict[str, object]:
    return {"schema_version": SCHEMA_VERSION, "entries": list(entries)}


def _entry_for(path: Path) -> dict[str, object]:
    selected = absolute_path(path)
    if path_has_link_component(selected) or not selected.is_file():
        raise FixtureManifestError("fixture manifest entry must be a direct file")
    resolved = selected.resolve()
    raw = resolved.read_bytes()
    return {
        "path": str(resolved),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
    }


def build_fixture_manifest_document(
    fixture_paths: Sequence[Path],
) -> dict[str, object]:
    """Build one canonical manifest document from a bounded path sequence."""

    if not fixture_paths:
        raise FixtureManifestError("fixture manifest requires at least one entry")
    if len(fixture_paths) > MAX_MANIFEST_ENTRIES:
        raise FixtureManifestError("fixture manifest exceeds its entry bound")
    entries = [_entry_for(path) for path in fixture_paths]
    paths = [str(item["path"]) for item in entries]
    if len(paths) != len(set(paths)):
        raise FixtureManifestError("fixture manifest paths must be unique")
    entries.sort(key=lambda item: str(item["path"]))
    unsigned = _unsigned(entries)
    return {
        "schema_version": SCHEMA_VERSION,
        "manifest_sha256": hashlib.sha256(_canonical(unsigned)).hexdigest(),
        "entries": entries,
    }


def write_fixture_manifest(
    fixture_paths: Sequence[Path],
    output_path: Path,
) -> Path:
    """Atomically write or idempotently reuse one exact canonical manifest."""

    document = build_fixture_manifest_document(fixture_paths)
    encoded = _canonical(document) + b"\n"
    if len(encoded) > MAX_MANIFEST_BYTES:
        raise FixtureManifestError("fixture manifest exceeds its byte bound")
    selected_target = absolute_path(output_path)
    if path_has_link_component(selected_target):
        raise FixtureManifestError("fixture manifest output may not traverse links")
    target = selected_target.resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        if target.is_symlink() or target.read_bytes() != encoded:
            raise FixtureManifestError("fixture manifest output is immutable")
        return target
    descriptor, temporary_name = tempfile.mkstemp(
        dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != encoded:
                raise FixtureManifestError(
                    "fixture manifest publication raced with different bytes"
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return target


def publish_fixture_manifest(
    fixture_paths: Sequence[Path],
    output_root: Path,
) -> Path:
    """Publish beneath a content-derived filename for automated transport."""

    document = build_fixture_manifest_document(fixture_paths)
    digest = str(document["manifest_sha256"])
    return write_fixture_manifest(
        fixture_paths,
        Path(output_root) / digest[:2] / f"{digest}.json",
    )


def load_fixture_manifest(path: Path) -> LoadedFixtureManifest:
    """Verify the full manifest and every byte range before returning paths."""

    selected_manifest = absolute_path(path)
    if path_has_link_component(selected_manifest) or not selected_manifest.is_file():
        raise FixtureManifestError("fixture manifest must be a direct file")
    manifest_path = selected_manifest.resolve()
    raw = manifest_path.read_bytes()
    if not 1 <= len(raw) <= MAX_MANIFEST_BYTES:
        raise FixtureManifestError("fixture manifest size is outside its bound")
    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=lambda item: (_ for _ in ()).throw(
                ValueError(f"non-finite JSON constant {item}")
            ),
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        raise FixtureManifestError("fixture manifest is not strict JSON") from exc
    if (
        not isinstance(document, dict)
        or set(document) != {"schema_version", "manifest_sha256", "entries"}
        or document.get("schema_version") != SCHEMA_VERSION
    ):
        raise FixtureManifestError("fixture manifest schema is not exact")
    entries_value = document.get("entries")
    if (
        not isinstance(entries_value, list)
        or not entries_value
        or len(entries_value) > MAX_MANIFEST_ENTRIES
    ):
        raise FixtureManifestError("fixture manifest entry count is invalid")
    claimed = document.get("manifest_sha256")
    unsigned = _unsigned(entries_value)
    actual_manifest = hashlib.sha256(_canonical(unsigned)).hexdigest()
    if (
        not isinstance(claimed, str)
        or _SHA256.fullmatch(claimed) is None
        or claimed != actual_manifest
        or raw != _canonical(document) + b"\n"
    ):
        raise FixtureManifestError("fixture manifest content hash is invalid")

    verified: list[FixtureManifestEntry] = []
    seen: set[Path] = set()
    for index, value in enumerate(entries_value):
        if not isinstance(value, dict) or set(value) != {
            "path",
            "sha256",
            "size_bytes",
        }:
            raise FixtureManifestError(f"fixture manifest entry {index} is invalid")
        raw_path = value.get("path")
        expected_hash = value.get("sha256")
        expected_size = value.get("size_bytes")
        if (
            not isinstance(raw_path, str)
            or not raw_path
            or not isinstance(expected_hash, str)
            or _SHA256.fullmatch(expected_hash) is None
            or isinstance(expected_size, bool)
            or not isinstance(expected_size, int)
            or expected_size < 1
        ):
            raise FixtureManifestError(f"fixture manifest entry {index} is invalid")
        candidate = Path(raw_path)
        if not candidate.is_absolute():
            candidate = manifest_path.parent / candidate
        candidate = absolute_path(candidate)
        if path_has_link_component(candidate):
            raise FixtureManifestError("fixture manifest entry is missing")
        candidate = candidate.resolve()
        if candidate in seen:
            raise FixtureManifestError("fixture manifest paths must be unique")
        seen.add(candidate)
        if candidate.is_symlink() or not candidate.is_file():
            raise FixtureManifestError("fixture manifest entry is missing")
        fixture_raw = candidate.read_bytes()
        if len(fixture_raw) != expected_size:
            raise FixtureManifestError("fixture manifest entry size mismatch")
        if hashlib.sha256(fixture_raw).hexdigest() != expected_hash:
            raise FixtureManifestError("fixture manifest entry hash mismatch")
        verified.append(
            FixtureManifestEntry(candidate, expected_hash, expected_size)
        )
    return LoadedFixtureManifest(
        manifest_path,
        claimed,
        tuple(verified),
    )


__all__ = [
    "FixtureManifestEntry",
    "FixtureManifestError",
    "LoadedFixtureManifest",
    "MAX_MANIFEST_ENTRIES",
    "SCHEMA_VERSION",
    "build_fixture_manifest_document",
    "load_fixture_manifest",
    "publish_fixture_manifest",
    "write_fixture_manifest",
]
