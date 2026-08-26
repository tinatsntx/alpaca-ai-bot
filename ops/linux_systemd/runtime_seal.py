"""Root-only, stdlib-only builder for the immutable Linux runtime image.

This program is installed outside the checkout and is invoked only by a
root-owned wrapper through the root-owned operating-system interpreter.  It
never imports application code and never executes the virtualenv interpreter.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from types import CodeType, MappingProxyType
from typing import Iterable, Mapping, Sequence


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SOURCE_LINE = re.compile(r"^([0-9a-f]{64})  (/[^\n\r\x00 ]+)$")
_NEEDED = re.compile(r"\(NEEDED\).*\[([^\]\n]+)\]")
_RUNPATH = re.compile(r"\(RUNPATH\).*\[([^\]\n]*)\]")
_RPATH = re.compile(r"\(RPATH\).*\[([^\]\n]*)\]")
_INTERPRETER = re.compile(r"Requesting program interpreter:\s*([^\]\n]+)")
_LDCONFIG = re.compile(r"^\s*(\S+)\s+\([^\n]*\)\s+=>\s+(/\S+)\s*$")
_MAX_MANIFEST_FILES = 100_000
_MAX_NATIVE_FILES = 4_096
_MAX_NEEDED_PER_FILE = 256
_MAX_SYMLINK_HOPS = 40
_MAX_TOOL_OUTPUT_BYTES = 4 * 1024 * 1024
_TOOL_TIMEOUT_SECONDS = 15
_RECEIPT_TYPE = "AAB4_LINUX_SYSTEMD_INSTALLATION_V1"
_SEAL_SCHEMA = "AAB4_RUNTIME_SEAL_V1"
_FAILURE_EVENT = "RUNTIME_SEAL_FAILED"
_ARGUMENT_FAILURE = "RUNTIME_SEAL_ARGUMENTS_INVALID"
_EXECUTION_IDENTITY_FAILURE = "RUNTIME_SEAL_EXECUTION_IDENTITY_FAILED"
_INSTALLATION_RECEIPT_FAILURE = "RUNTIME_SEAL_INSTALLATION_RECEIPT_FAILED"
_SOURCE_MANIFEST_FAILURE = "RUNTIME_SEAL_SOURCE_MANIFEST_FAILED"
_SOURCE_TREE_FAILURE = "RUNTIME_SEAL_SOURCE_TREE_FAILED"
_VIRTUALENV_LINK_IDENTITY_FAILURE = (
    "RUNTIME_SEAL_VIRTUALENV_LINK_IDENTITY_FAILED"
)
_OS_INTERPRETER_TARGET_IDENTITY_FAILURE = (
    "RUNTIME_SEAL_OS_INTERPRETER_TARGET_IDENTITY_FAILED"
)
_PYVENV_CONFIG_IDENTITY_FAILURE = "RUNTIME_SEAL_PYVENV_CONFIG_IDENTITY_FAILED"
_SOURCE_IDENTITY_FAILURE = "RUNTIME_SEAL_SOURCE_IDENTITY_FAILED"
_DEPENDENCY_TREE_FAILURE = "RUNTIME_SEAL_DEPENDENCY_TREE_IDENTITY_FAILED"
_STDLIB_TREE_FAILURE = "RUNTIME_SEAL_STDLIB_TREE_IDENTITY_FAILED"
_RUNTIME_LINK_TARGET_FAILURE = "RUNTIME_SEAL_RUNTIME_LINK_TARGET_IDENTITY_FAILED"
_LAUNCHER_IDENTITY_FAILURE = "RUNTIME_SEAL_LAUNCHER_IDENTITY_FAILED"
_OPERATING_SYSTEM_TOOL_FAILURE = "RUNTIME_SEAL_OPERATING_SYSTEM_TOOL_FAILED"
_NATIVE_CLOSURE_FAILURE = "RUNTIME_SEAL_NATIVE_CLOSURE_FAILED"
_LOADER_INPUT_FAILURE = "RUNTIME_SEAL_LOADER_INPUTS_FAILED"
_FINALIZATION_FAILURE = "RUNTIME_SEAL_FINALIZATION_FAILED"
_UNCLASSIFIED_FAILURE = "RUNTIME_SEAL_FAILURE_UNCLASSIFIED"
_CLI_PATH_FAILURE = "RUNTIME_SEAL_CLI_PATH_INVALID"
_SOURCE_MANIFEST_PATH_FAILURE = "RUNTIME_SEAL_SOURCE_MANIFEST_PATH_INVALID"
_RECEIPT_PATH_FAILURE = "RUNTIME_SEAL_RECEIPT_PATH_INVALID"
_ABSOLUTE_FAILURE_REASON_CODES = frozenset(
    {_CLI_PATH_FAILURE, _SOURCE_MANIFEST_PATH_FAILURE, _RECEIPT_PATH_FAILURE}
)
_ALLOWED_FAILURE_REASON_CODES = frozenset(
    {
        _ARGUMENT_FAILURE,
        _EXECUTION_IDENTITY_FAILURE,
        _INSTALLATION_RECEIPT_FAILURE,
        _SOURCE_MANIFEST_FAILURE,
        _SOURCE_TREE_FAILURE,
        _VIRTUALENV_LINK_IDENTITY_FAILURE,
        _OS_INTERPRETER_TARGET_IDENTITY_FAILURE,
        _PYVENV_CONFIG_IDENTITY_FAILURE,
        _SOURCE_IDENTITY_FAILURE,
        _DEPENDENCY_TREE_FAILURE,
        _STDLIB_TREE_FAILURE,
        _RUNTIME_LINK_TARGET_FAILURE,
        _LAUNCHER_IDENTITY_FAILURE,
        _OPERATING_SYSTEM_TOOL_FAILURE,
        _NATIVE_CLOSURE_FAILURE,
        _LOADER_INPUT_FAILURE,
        _FINALIZATION_FAILURE,
        _UNCLASSIFIED_FAILURE,
        *_ABSOLUTE_FAILURE_REASON_CODES,
    }
)
_FAILURE_REASON_BY_CODE: Mapping[CodeType, str]
_TOOL_ENV = {
    "PATH": "/usr/bin:/bin",
    "LC_ALL": "C",
    "PYTHONDONTWRITEBYTECODE": "1",
    "PYTHONNOUSERSITE": "1",
}
_RECEIPT_FIELDS = (
    "schema",
    "installation_receipt_sha256",
    "runtime_sealer_sha256",
    "runtime_seal_program_sha256",
    "runtime_verify_program_sha256",
    "runtime_verify_source_sha256",
    "source_manifest_sha256",
    "runtime_manifest_sha256",
    "runtime_manifest_count",
    "source_manifest_count",
    "dependency_file_count",
    "dependency_directory_count",
    "stdlib_file_count",
    "stdlib_directory_count",
    "native_file_count",
    "native_graph_sha256",
    "native_graph_count",
    "loader_input_count",
    "loader_config_file_count",
    "loader_config_directory_count",
    "repository_python_count",
    "package_file_count",
    "package_directory_count",
    "linux_file_count",
    "linux_directory_count",
    "artifact_file_count",
    "artifact_directory_count",
    "source_root",
    "venv_interpreter_path",
    "interpreter_path",
    "pyvenv_config_path",
    "stdlib_root",
    "dependency_root",
    "loader_config_root",
)


class RuntimeSealError(RuntimeError):
    """The deployment image cannot be sealed without weakening trust."""


class _RuntimeSealArgumentError(ValueError):
    """The fixed root-only wrapper supplied an invalid argument set."""


class _RuntimeSealArgumentParser(argparse.ArgumentParser):
    """Reject arguments without argparse echoing attacker-controlled text."""

    def error(self, message: str) -> None:
        del message
        raise _RuntimeSealArgumentError("invalid runtime seal arguments")


def _failure_reason_code(error: Exception) -> str:
    traceback = error.__traceback__
    reason_code = _UNCLASSIFIED_FAILURE
    trusted_globals = globals()
    while traceback is not None:
        frame = traceback.tb_frame
        if frame.f_globals is trusted_globals:
            for trusted_code, mapped in _FAILURE_REASON_BY_CODE.items():
                if frame.f_code is trusted_code:
                    reason_code = mapped
                    break
        traceback = traceback.tb_next
    return reason_code


def _emit_failure(reason_code: str) -> None:
    if reason_code not in _ALLOWED_FAILURE_REASON_CODES:
        reason_code = _UNCLASSIFIED_FAILURE
    payload = {"event": _FAILURE_EVENT, "reason_code": reason_code}
    try:
        sys.stderr.write(_canonical_json(payload).decode("ascii") + "\n")
        sys.stderr.flush()
    except (OSError, ValueError):
        # Sealing still fails closed when its diagnostic sink is unavailable.
        pass


@dataclass(frozen=True)
class _Identity:
    device: int
    inode: int
    mode: int
    uid: int
    gid: int
    links: int
    size: int
    modified_ns: int


def _canonical_json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "ascii"
    )


def _identity(metadata: os.stat_result) -> _Identity:
    return _Identity(
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_mode,
        metadata.st_uid,
        metadata.st_gid,
        metadata.st_nlink,
        metadata.st_size,
        metadata.st_mtime_ns,
    )


def _require_root() -> None:
    get_effective_uid = getattr(os, "geteuid", None)
    if get_effective_uid is None or int(get_effective_uid()) != 0:
        raise RuntimeSealError("root execution is required")


def _absolute(path: str, name: str) -> Path:
    value = Path(path)
    if not value.is_absolute() or ".." in value.parts or "\x00" in path or "\n" in path:
        raise RuntimeSealError(f"unsafe {name}")
    if str(value) != path or " " in path:
        raise RuntimeSealError(f"noncanonical {name}")
    return value


def _absolute_cli(path: str, name: str) -> Path:
    return _absolute(path, name)


def _absolute_source_manifest(path: str, name: str) -> Path:
    return _absolute(path, name)


def _absolute_receipt(path: str, name: str) -> Path:
    return _absolute(path, name)


def _trusted_directory(path: Path, *, exact_mode: int | None = None) -> os.stat_result:
    metadata = path.lstat()
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISDIR(metadata.st_mode):
        raise RuntimeSealError(f"unsafe directory: {path}")
    mode = stat.S_IMODE(metadata.st_mode)
    if metadata.st_uid != 0 or metadata.st_gid != 0 or mode & 0o7022:
        raise RuntimeSealError(f"untrusted directory metadata: {path}")
    if exact_mode is not None and mode != exact_mode:
        raise RuntimeSealError(f"directory mode differs: {path}")
    return metadata


def _trusted_ancestors(path: Path) -> None:
    chain = (Path(path.anchor),) + tuple(reversed(path.parents))
    for ancestor in chain:
        _trusted_directory(ancestor)


def _trusted_file_metadata(
    path: Path,
    *,
    exact_modes: frozenset[int] | None = None,
    allow_symlink: bool = False,
) -> os.stat_result:
    metadata = path.lstat()
    if stat.S_ISLNK(metadata.st_mode):
        if allow_symlink:
            if metadata.st_uid != 0 or metadata.st_gid != 0:
                raise RuntimeSealError(f"untrusted link metadata: {path}")
            return metadata
        raise RuntimeSealError(f"runtime link rejected: {path}")
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise RuntimeSealError(f"runtime file is not an exact regular file: {path}")
    mode = stat.S_IMODE(metadata.st_mode)
    if metadata.st_uid != 0 or metadata.st_gid != 0 or mode & 0o7022:
        raise RuntimeSealError(f"untrusted runtime file metadata: {path}")
    if exact_modes is not None and mode not in exact_modes:
        raise RuntimeSealError(f"runtime file mode differs: {path}")
    _trusted_ancestors(path)
    return metadata


def _hash_file(path: Path, *, exact_modes: frozenset[int] | None = None) -> str:
    before = _trusted_file_metadata(path, exact_modes=exact_modes)
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags)
    digest = hashlib.sha256()
    try:
        opened = os.fstat(descriptor)
        if _identity(opened) != _identity(before):
            raise RuntimeSealError(f"runtime identity changed before hashing: {path}")
        while True:
            block = os.read(descriptor, 1024 * 1024)
            if not block:
                break
            digest.update(block)
        after = os.fstat(descriptor)
        if _identity(after) != _identity(opened):
            raise RuntimeSealError(f"runtime identity changed while hashing: {path}")
    finally:
        os.close(descriptor)
    if _identity(path.lstat()) != _identity(before):
        raise RuntimeSealError(f"runtime identity changed after hashing: {path}")
    return digest.hexdigest()


def _read_trusted_link(path: Path) -> str:
    before = path.lstat()
    if (
        not stat.S_ISLNK(before.st_mode)
        or before.st_uid != 0
        or before.st_gid != 0
        or before.st_nlink != 1
    ):
        raise RuntimeSealError(f"untrusted runtime link: {path}")
    _trusted_ancestors(path)
    target = os.readlink(path)
    if not target or "\x00" in target or "\n" in target or "\r" in target:
        raise RuntimeSealError(f"unsafe runtime link target: {path}")
    if _identity(path.lstat()) != _identity(before):
        raise RuntimeSealError(f"runtime link identity changed: {path}")
    return target


def _resolve_with_links(path: Path) -> tuple[Path, set[Path]]:
    """Resolve an absolute loader-visible path while recording every link hop."""
    if not path.is_absolute():
        raise RuntimeSealError("loader-visible path is not absolute")
    remaining = deque(path.parts[1:])
    current = Path(path.anchor)
    links: set[Path] = set()
    hops = 0
    while remaining:
        component = remaining.popleft()
        if component in {"", ".", ".."}:
            raise RuntimeSealError("loader-visible path contains an unsafe component")
        candidate = current / component
        metadata = candidate.lstat()
        if stat.S_ISLNK(metadata.st_mode):
            links.add(candidate)
            target = Path(_read_trusted_link(candidate))
            hops += 1
            if hops > _MAX_SYMLINK_HOPS:
                raise RuntimeSealError("loader-visible path exceeds the symlink bound")
            suffix = list(remaining)
            combined = target if target.is_absolute() else current / target
            combined = Path(os.path.normpath(str(combined.joinpath(*suffix))))
            if not combined.is_absolute():
                raise RuntimeSealError("loader-visible link escapes the absolute root")
            current = Path(combined.anchor)
            remaining = deque(combined.parts[1:])
            continue
        if remaining:
            _trusted_directory(candidate)
        current = candidate
    return current, links


def _manifest_record(path: Path) -> tuple[str, str, os.stat_result]:
    metadata = path.lstat()
    if stat.S_ISLNK(metadata.st_mode):
        target = _read_trusted_link(path)
        digest = hashlib.sha256(os.fsencode(target)).hexdigest()
        final = path.lstat()
        if _identity(final) != _identity(metadata):
            raise RuntimeSealError(f"runtime link identity changed while sealing: {path}")
        return digest, "l", final
    if stat.S_ISDIR(metadata.st_mode):
        _trusted_directory(path)
        final = path.lstat()
        if _identity(final) != _identity(metadata):
            raise RuntimeSealError(f"runtime directory identity changed while sealing: {path}")
        return hashlib.sha256(b"").hexdigest(), "d", final
    digest = _hash_file(path)
    final = path.lstat()
    return digest, "f", final


def _read_installation_receipt(path: Path) -> tuple[dict[str, object], str]:
    digest = _hash_file(path, exact_modes=frozenset({0o644}))
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeSealError("installation receipt is unreadable") from exc
    if not isinstance(document, dict) or document.get("receipt_type") != _RECEIPT_TYPE:
        raise RuntimeSealError("installation receipt type differs")
    payload = dict(document)
    claimed = payload.pop("content_sha256", None)
    if not isinstance(claimed, str) or hashlib.sha256(_canonical_json(payload)).hexdigest() != claimed:
        raise RuntimeSealError("installation receipt content hash differs")
    return document, digest


def _parse_source_manifest(
    path: Path, *, receipt: Mapping[str, object]
) -> tuple[dict[Path, str], str]:
    manifest_digest = _hash_file(path, exact_modes=frozenset({0o444}))
    if manifest_digest != receipt.get("runtime_checksum_manifest_sha256"):
        raise RuntimeSealError("source manifest is not bound by the installation receipt")
    try:
        lines = path.read_text(encoding="ascii").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise RuntimeSealError("source manifest is unreadable") from exc
    if not lines or len(lines) > _MAX_MANIFEST_FILES:
        raise RuntimeSealError("source manifest count is outside the fixed bound")
    parsed: dict[Path, str] = {}
    for line in lines:
        match = _SOURCE_LINE.fullmatch(line)
        if match is None:
            raise RuntimeSealError("source manifest line differs")
        target = _absolute_source_manifest(match.group(2), "source manifest target")
        if target in parsed:
            raise RuntimeSealError("source manifest contains a duplicate")
        parsed[target] = match.group(1)

    inventory = receipt.get("source_inventory")
    repository_value = receipt.get("repository_root")
    if not isinstance(inventory, dict) or not isinstance(repository_value, str):
        raise RuntimeSealError("installation source inventory is absent")
    entries = inventory.get("files")
    if not isinstance(entries, list):
        raise RuntimeSealError("installation source inventory entries differ")
    expected: dict[Path, str] = {}
    repository = _absolute_receipt(repository_value, "repository root")
    for entry in entries:
        if not isinstance(entry, dict):
            raise RuntimeSealError("installation source inventory entry differs")
        relative, digest = entry.get("path"), entry.get("sha256")
        if not isinstance(relative, str) or not isinstance(digest, str) or not _SHA256.fullmatch(digest):
            raise RuntimeSealError("installation source inventory entry differs")
        target = repository / relative
        if not target.is_absolute() or ".." in Path(relative).parts or target in expected:
            raise RuntimeSealError("installation source inventory path differs")
        expected[target] = digest
    if parsed != expected:
        raise RuntimeSealError("source manifest is mixed, incomplete, or reordered")
    return parsed, manifest_digest


def _iter_exact_tree(
    root: Path, *, allow_links: bool = False
) -> tuple[list[Path], list[Path], list[Path]]:
    _trusted_ancestors(root)
    _trusted_directory(root)
    files: list[Path] = []
    directories: list[Path] = []
    links: list[Path] = []
    pending = [root]
    while pending:
        directory = pending.pop()
        _trusted_directory(directory)
        directories.append(directory)
        if len(directories) + len(files) > _MAX_MANIFEST_FILES:
            raise RuntimeSealError("runtime image exceeds the fixed file bound")
        with os.scandir(directory) as entries:
            children = sorted(entries, key=lambda item: item.name)
        for entry in children:
            path = Path(entry.path)
            metadata = entry.stat(follow_symlinks=False)
            if stat.S_ISLNK(metadata.st_mode):
                if not allow_links:
                    raise RuntimeSealError(f"runtime image contains a link: {path}")
                _read_trusted_link(path)
                links.append(path)
            elif stat.S_ISDIR(metadata.st_mode):
                pending.append(path)
            elif stat.S_ISREG(metadata.st_mode):
                _trusted_file_metadata(path)
                files.append(path)
            else:
                raise RuntimeSealError(f"runtime image contains a special file: {path}")
            if len(directories) + len(files) + len(links) > _MAX_MANIFEST_FILES:
                raise RuntimeSealError("runtime image exceeds the fixed file bound")
    return (
        sorted(files, key=str),
        sorted(directories, key=str),
        sorted(links, key=str),
    )


def _require_exact_source_trees(
    repository: Path, expected: set[Path]
) -> tuple[int, dict[str, tuple[int, int]]]:
    top_level_python = {path for path in repository.glob("*.py") if path.is_file() or path.is_symlink()}
    if not top_level_python.issubset(expected):
        raise RuntimeSealError("unmanifested repository Python source exists")
    counts: dict[str, tuple[int, int]] = {}
    for name, root in (
        ("package", repository / "alpaca_bot"),
        ("linux", repository / "ops" / "linux_systemd"),
        ("artifact", repository / "artifacts"),
    ):
        files, directories, links = _iter_exact_tree(root)
        if links:
            raise RuntimeSealError(f"{name} runtime tree contains a link")
        if set(files) != {path for path in expected if root in path.parents}:
            raise RuntimeSealError(f"unmanifested or omitted {name} runtime artifact exists")
        counts[name] = (len(files), len(directories))
    return len(top_level_python), counts


def _run_tool(command: Sequence[str]) -> str:
    if not command or not Path(command[0]).is_absolute():
        raise RuntimeSealError("runtime sealer refuses a non-absolute OS tool")
    tool, _tool_links = _resolve_with_links(Path(command[0]))
    _trusted_file_metadata(tool)
    resolved_command = [str(tool), *command[1:]]
    try:
        result = subprocess.run(
            resolved_command,
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=_TOOL_TIMEOUT_SECONDS,
            env=_TOOL_ENV,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeSealError("bounded operating-system tool failed") from exc
    if result.returncode != 0 or len(result.stdout) > _MAX_TOOL_OUTPUT_BYTES:
        raise RuntimeSealError("bounded operating-system tool rejected the runtime")
    try:
        return result.stdout.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RuntimeSealError("operating-system tool returned invalid text") from exc


def _ldconfig_map(ldconfig_path: Path) -> dict[str, list[Path]]:
    mappings: dict[str, list[Path]] = {}
    for line in _run_tool((str(ldconfig_path), "-p")).splitlines():
        match = _LDCONFIG.fullmatch(line)
        if match is None:
            continue
        mappings.setdefault(match.group(1), []).append(Path(match.group(2)))
    return mappings


def _elf_details(
    path: Path, *, readelf_path: Path
) -> tuple[tuple[str, ...], tuple[Path, ...], tuple[Path, ...], Path | None]:
    dynamic = _run_tool((str(readelf_path), "-d", str(path)))
    needed = tuple(_NEEDED.findall(dynamic))
    if len(needed) > _MAX_NEEDED_PER_FILE:
        raise RuntimeSealError("ELF dependency list exceeds the fixed bound")
    def expanded_paths(matches: Iterable[str]) -> tuple[Path, ...]:
        paths: list[Path] = []
        for raw in matches:
            for value in raw.split(":"):
                expanded = value.replace("${ORIGIN}", str(path.parent)).replace(
                    "$ORIGIN", str(path.parent)
                )
                if "$" in expanded:
                    raise RuntimeSealError("ELF runtime search path is unsafe")
                candidate = Path(os.path.normpath(expanded))
                if not candidate.is_absolute():
                    raise RuntimeSealError("ELF runtime search path is unsafe")
                paths.append(candidate)
        return tuple(paths)

    runpaths = expanded_paths(_RUNPATH.findall(dynamic))
    rpaths = expanded_paths(_RPATH.findall(dynamic))
    program = _run_tool((str(readelf_path), "-l", str(path)))
    match = _INTERPRETER.search(program)
    interpreter = Path(match.group(1)) if match is not None else None
    if interpreter is not None and not interpreter.is_absolute():
        raise RuntimeSealError("ELF interpreter path is not absolute")
    return needed, runpaths, rpaths, interpreter


def _is_elf(path: Path) -> bool:
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags)
    try:
        return os.read(descriptor, 4) == b"\x7fELF"
    finally:
        os.close(descriptor)


def _native_closure(
    seeds: Iterable[Path],
    *,
    readelf_path: Path,
    ldconfig_path: Path,
    sealed_search_roots: tuple[Path, ...],
) -> tuple[set[Path], set[Path], list[dict[str, object]]]:
    cache = _ldconfig_map(ldconfig_path)
    closure: set[Path] = set()
    loader_links: set[Path] = set()
    graph: dict[Path, dict[str, object]] = {}
    global_search_roots: set[Path] = set()
    processed_generation: dict[Path, int] = {}
    generation = 0
    queue: deque[Path] = deque(sorted({path for path in seeds if _is_elf(path)}))
    while queue:
        current = queue.popleft()
        resolved, current_links = _resolve_with_links(current)
        loader_links.update(current_links)
        if processed_generation.get(resolved) == generation:
            continue
        _trusted_file_metadata(resolved)
        closure.add(resolved)
        if len(closure) > _MAX_NATIVE_FILES:
            raise RuntimeSealError("native dependency closure exceeds the fixed bound")
        needed, runpaths, rpaths, interpreter = _elf_details(
            resolved, readelf_path=readelf_path
        )
        search_roots = set(runpaths) | set(rpaths)
        for search_root in search_roots:
            if not any(
                search_root == sealed or sealed in search_root.parents
                for sealed in sealed_search_roots
            ):
                raise RuntimeSealError("ELF runtime search root is outside a sealed tree")
            _trusted_directory(search_root)
        new_roots = search_roots - global_search_roots
        if new_roots:
            global_search_roots.update(new_roots)
            generation += 1
            queue.extend(sorted(closure))
        processed_generation[resolved] = generation
        discovered: list[Path] = []
        if interpreter is not None:
            interpreter_target, interpreter_links = _resolve_with_links(interpreter)
            loader_links.update(interpreter_links)
            discovered.append(interpreter_target)
        needed_bindings: list[dict[str, object]] = []
        for library in needed:
            candidates = [root / library for root in sorted(global_search_roots)]
            candidates.extend(cache.get(library, ()))
            resolved_candidates: set[Path] = set()
            lookup_bindings: list[dict[str, str]] = []
            for candidate in candidates:
                try:
                    target, candidate_links = _resolve_with_links(candidate)
                    _trusted_file_metadata(target)
                except (OSError, RuntimeSealError):
                    continue
                loader_links.update(candidate_links)
                resolved_candidates.add(target)
                lookup_bindings.append({"lookup": str(candidate), "target": str(target)})
            if not resolved_candidates:
                raise RuntimeSealError(f"native dependency cannot be resolved: {library}")
            # Seal every candidate the current loader cache/search roots can
            # select, including glibc-hwcaps alternatives; runtime cache/config
            # bytes are sealed separately below.
            discovered.extend(sorted(resolved_candidates))
            needed_bindings.append(
                {
                    "name": library,
                    "lookup_bindings": sorted(
                        lookup_bindings, key=lambda item: (item["lookup"], item["target"])
                    ),
                    "resolved_candidates": [str(item) for item in sorted(resolved_candidates)],
                }
            )
        graph[resolved] = {
                "path": str(resolved),
                "interpreter": None
                if interpreter is None
                else str(_resolve_with_links(interpreter)[0]),
                "runpaths": [str(item) for item in runpaths],
                "rpaths": [str(item) for item in rpaths],
                "effective_search_roots": [
                    str(item) for item in sorted(global_search_roots)
                ],
                "needed": needed_bindings,
            }
        for item in discovered:
            target, item_links = _resolve_with_links(item)
            loader_links.update(item_links)
            _trusted_file_metadata(target)
            if target not in closure:
                queue.append(target)
    return closure, loader_links, [graph[path] for path in sorted(graph, key=str)]


def _loader_inputs() -> list[Path]:
    preload = Path("/etc/ld.so.preload")
    try:
        preload.lstat()
    except FileNotFoundError:
        pass
    else:
        raise RuntimeSealError("dynamic-loader preload configuration must be absent")
    inputs = [Path("/etc/ld.so.cache"), Path("/etc/ld.so.conf")]
    configuration = Path("/etc/ld.so.conf.d")
    if configuration.is_dir() and not configuration.is_symlink():
        for path in sorted(configuration.iterdir()):
            if path.is_symlink() or not path.is_file():
                raise RuntimeSealError("dynamic-loader configuration contains an unsafe entry")
            inputs.append(path)
    return inputs


def _atomic_root_file(path: Path, payload: bytes, *, mode: int) -> None:
    parent = path.parent
    _trusted_directory(parent)
    if path.exists() or path.is_symlink():
        _trusted_file_metadata(path, exact_modes=frozenset({mode}))
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=parent)
    temporary = Path(temporary_name)
    try:
        getattr(os, "fchmod")(descriptor, mode)
        getattr(os, "fchown")(descriptor, 0, 0)
        with os.fdopen(descriptor, "wb", closefd=True) as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory_descriptor = os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    _trusted_file_metadata(path, exact_modes=frozenset({mode}))


def _seal_receipt(values: Mapping[str, str]) -> bytes:
    if set(values) != set(_RECEIPT_FIELDS):
        raise RuntimeSealError("runtime seal receipt fields differ")
    lines = []
    for key in _RECEIPT_FIELDS:
        value = values[key]
        if not value or "\n" in value or "\r" in value or "=" in value or " " in value:
            raise RuntimeSealError("runtime seal receipt value is unsafe")
        lines.append(f"{key}={value}\n")
    body = "".join(lines).encode("ascii")
    return body + f"content_sha256={hashlib.sha256(body).hexdigest()}\n".encode("ascii")


def _verify_virtualenv_link_identity(
    repository: Path, python: Path, os_interpreter: Path
) -> None:
    if python != repository / ".venv" / "bin" / "python":
        raise RuntimeSealError("virtualenv interpreter identity differs")
    python_metadata = _trusted_file_metadata(python, allow_symlink=True)
    if not stat.S_ISLNK(python_metadata.st_mode):
        raise RuntimeSealError("virtualenv interpreter must be an exact root-owned link")
    link_target = os.readlink(python)
    if not Path(link_target).is_absolute() or Path(link_target) != os_interpreter:
        raise RuntimeSealError("virtualenv interpreter link is not the fixed OS target")


def _verify_os_interpreter_target_identity(
    python: Path, os_interpreter: Path
) -> tuple[Path, set[Path]]:
    if python.resolve(strict=True) != os_interpreter.resolve(strict=True):
        raise RuntimeSealError("virtualenv interpreter target differs")
    interpreter_target, interpreter_links = _resolve_with_links(os_interpreter)
    _trusted_file_metadata(interpreter_target)
    return interpreter_target, interpreter_links


def _verify_pyvenv_config_identity(repository: Path) -> Path:
    pyvenv_config = repository / ".venv" / "pyvenv.cfg"
    _trusted_file_metadata(pyvenv_config)
    return pyvenv_config


def _verify_interpreter_identity(
    repository: Path, python: Path, os_interpreter: Path
) -> tuple[Path, set[Path], Path]:
    _verify_virtualenv_link_identity(repository, python, os_interpreter)
    interpreter_target, interpreter_links = _verify_os_interpreter_target_identity(
        python, os_interpreter
    )
    pyvenv_config = _verify_pyvenv_config_identity(repository)
    return interpreter_target, interpreter_links, pyvenv_config


def _verify_source_identity(
    repository: Path, source_entries: Mapping[Path, str]
) -> tuple[int, dict[str, tuple[int, int]]]:
    repository_python_count, source_tree_counts = _require_exact_source_trees(
        repository, set(source_entries)
    )
    for source, expected in source_entries.items():
        if _hash_file(source) != expected:
            raise RuntimeSealError("source file hash differs")
    return repository_python_count, source_tree_counts


def _dependency_runtime_tree(
    dependency_root: Path,
) -> tuple[list[Path], list[Path], list[Path]]:
    return _iter_exact_tree(dependency_root, allow_links=True)


def _stdlib_runtime_tree(
    stdlib_root: Path,
) -> tuple[list[Path], list[Path], list[Path]]:
    return _iter_exact_tree(stdlib_root, allow_links=True)


def _verify_runtime_link_targets(
    links: Iterable[Path],
) -> tuple[set[Path], set[Path]]:
    tree_link_hops: set[Path] = set()
    tree_link_targets: set[Path] = set()
    for link in links:
        target, hops = _resolve_with_links(link)
        _trusted_file_metadata(target)
        tree_link_hops.update(hops)
        tree_link_targets.add(target)
    return tree_link_hops, tree_link_targets


def _verify_launcher_identity(
    launchers: tuple[Path, ...],
    launcher_modes: Mapping[Path, frozenset[int]],
    *,
    receipt: Mapping[str, object],
) -> dict[Path, str]:
    launcher_hashes = {
        path: _hash_file(path, exact_modes=launcher_modes[path]) for path in launchers
    }
    wrapper_path, seal_program_path, verify_program_path, verify_source_path = launchers
    if launcher_hashes[seal_program_path] != receipt.get("runtime_seal_program_sha256"):
        raise RuntimeSealError("installed runtime seal program differs")
    if launcher_hashes[verify_source_path] != receipt.get("runtime_verify_source_sha256"):
        raise RuntimeSealError("installed native verifier source differs")
    if launcher_hashes[wrapper_path] != receipt.get("runtime_sealer_sha256"):
        raise RuntimeSealError("installed runtime sealer wrapper differs")
    if not _is_elf(verify_program_path):
        raise RuntimeSealError("native runtime verifier is not an ELF executable")
    return launcher_hashes


def _verify_static_runtime_verifier(
    verify_program_path: Path, *, readelf_path: Path
) -> None:
    program_headers = _run_tool((str(readelf_path), "-l", str(verify_program_path)))
    dynamic = _run_tool((str(readelf_path), "-d", str(verify_program_path)))
    if "Requesting program interpreter" in program_headers or "(NEEDED)" in dynamic:
        raise RuntimeSealError("native runtime verifier is not statically linked")


def _verify_loader_inputs(
) -> tuple[list[Path], list[Path], list[Path]]:
    loader_inputs = _loader_inputs()
    config_files, config_directories, config_links = _iter_exact_tree(
        Path("/etc/ld.so.conf.d")
    )
    if config_links:
        raise RuntimeSealError("dynamic-loader configuration contains a link")
    if set(loader_inputs[2:]) != set(config_files):
        raise RuntimeSealError("dynamic-loader configuration inventory differs")
    return loader_inputs, config_files, config_directories


def seal_runtime(
    *,
    installation_receipt: Path,
    source_manifest: Path,
    output_manifest: Path,
    output_receipt: Path,
    output_native_graph: Path,
    wrapper_path: Path,
    seal_program_path: Path,
    verify_program_path: Path,
    verify_source_path: Path,
    readelf_path: Path,
    ldconfig_path: Path,
) -> dict[str, str | int]:
    _require_root()
    receipt, installation_digest = _read_installation_receipt(installation_receipt)
    source_entries, source_digest = _parse_source_manifest(source_manifest, receipt=receipt)
    repository = _absolute_receipt(
        str(receipt.get("repository_root")), "repository root"
    )
    dependency_root = _absolute_receipt(
        str(receipt.get("dependency_site_packages")), "dependency root"
    )
    stdlib_root = _absolute_receipt(
        str(receipt.get("stdlib_root")), "stdlib root"
    )
    python = _absolute_receipt(
        str(receipt.get("python_path")), "virtualenv interpreter"
    )
    os_interpreter = _absolute_receipt(
        str(receipt.get("os_interpreter_path")), "OS interpreter"
    )
    interpreter_target, interpreter_links, pyvenv_config = _verify_interpreter_identity(
        repository, python, os_interpreter
    )
    repository_python_count, source_tree_counts = _verify_source_identity(
        repository, source_entries
    )
    dependency_files, dependency_directories, dependency_links = (
        _dependency_runtime_tree(dependency_root)
    )
    stdlib_files, stdlib_directories, stdlib_links = _stdlib_runtime_tree(stdlib_root)
    tree_link_hops, tree_link_targets = _verify_runtime_link_targets(
        (*dependency_links, *stdlib_links)
    )
    launchers = (wrapper_path, seal_program_path, verify_program_path, verify_source_path)
    launcher_modes = {
        wrapper_path: frozenset({0o555}),
        seal_program_path: frozenset({0o444}),
        verify_program_path: frozenset({0o555}),
        verify_source_path: frozenset({0o444}),
    }
    launcher_hashes = _verify_launcher_identity(
        launchers, launcher_modes, receipt=receipt
    )
    _verify_static_runtime_verifier(
        verify_program_path, readelf_path=readelf_path
    )

    seeds = (
        set(dependency_files)
        | set(stdlib_files)
        | tree_link_targets
        | {interpreter_target}
    )
    native, native_links, native_graph = _native_closure(
        seeds,
        readelf_path=readelf_path,
        ldconfig_path=ldconfig_path,
        sealed_search_roots=(dependency_root, stdlib_root),
    )
    native_links.update(interpreter_links)
    native_links.add(python)
    loader_inputs, loader_config_files, loader_config_directories = (
        _verify_loader_inputs()
    )
    native_graph_payload = _canonical_json(
        {"schema_version": 1, "entries": native_graph}
    ) + b"\n"
    _atomic_root_file(output_native_graph, native_graph_payload, mode=0o444)
    all_paths = (
        set(source_entries)
        | set(dependency_files)
        | set(stdlib_files)
        | native
        | set(loader_inputs)
        | set(dependency_directories)
        | set(stdlib_directories)
        | set(loader_config_directories)
        | set(dependency_links)
        | set(stdlib_links)
        | tree_link_hops
        | tree_link_targets
        | set(launchers)
        | {pyvenv_config, output_native_graph}
        | native_links
    )
    manifest_paths = set(all_paths)
    for path in tuple(all_paths):
        manifest_paths.update(path.parents)
    if len(manifest_paths) > _MAX_MANIFEST_FILES:
        raise RuntimeSealError("final runtime manifest exceeds the fixed bound")
    records = {
        path: _manifest_record(path) for path in sorted(manifest_paths, key=str)
    }
    if any(
        path in source_entries and records[path][0] != source_entries[path]
        for path in source_entries
    ):
        raise RuntimeSealError("source identity changed during sealing")
    manifest = "".join(
        f"{digest}  {kind} {stat.S_IMODE(metadata.st_mode):04o} "
        f"{metadata.st_uid} {metadata.st_gid} {metadata.st_nlink} {path}\n"
        for path, (digest, kind, metadata) in records.items()
    ).encode("ascii")
    manifest_digest = hashlib.sha256(manifest).hexdigest()
    wrapper_digest = launcher_hashes[wrapper_path]
    seal_receipt = _seal_receipt(
        {
            "schema": _SEAL_SCHEMA,
            "installation_receipt_sha256": installation_digest,
            "runtime_sealer_sha256": wrapper_digest,
            "runtime_seal_program_sha256": launcher_hashes[seal_program_path],
            "runtime_verify_program_sha256": launcher_hashes[verify_program_path],
            "runtime_verify_source_sha256": launcher_hashes[verify_source_path],
            "source_manifest_sha256": source_digest,
            "runtime_manifest_sha256": manifest_digest,
            "runtime_manifest_count": str(len(records)),
            "source_manifest_count": str(len(source_entries)),
            "dependency_file_count": str(len(dependency_files) + len(dependency_links)),
            "dependency_directory_count": str(len(dependency_directories)),
            "stdlib_file_count": str(len(stdlib_files) + len(stdlib_links)),
            "stdlib_directory_count": str(len(stdlib_directories)),
            "native_file_count": str(len(native)),
            "native_graph_sha256": hashlib.sha256(native_graph_payload).hexdigest(),
            "native_graph_count": str(len(native_graph)),
            "loader_input_count": str(len(loader_inputs)),
            "loader_config_file_count": str(len(loader_config_files)),
            "loader_config_directory_count": str(len(loader_config_directories)),
            "repository_python_count": str(repository_python_count),
            "package_file_count": str(source_tree_counts["package"][0]),
            "package_directory_count": str(source_tree_counts["package"][1]),
            "linux_file_count": str(source_tree_counts["linux"][0]),
            "linux_directory_count": str(source_tree_counts["linux"][1]),
            "artifact_file_count": str(source_tree_counts["artifact"][0]),
            "artifact_directory_count": str(source_tree_counts["artifact"][1]),
            "source_root": str(repository),
            "venv_interpreter_path": str(python),
            "interpreter_path": str(os_interpreter),
            "pyvenv_config_path": str(pyvenv_config),
            "stdlib_root": str(stdlib_root),
            "dependency_root": str(dependency_root),
            "loader_config_root": "/etc/ld.so.conf.d",
        }
    )
    _atomic_root_file(output_manifest, manifest, mode=0o444)
    _atomic_root_file(output_receipt, seal_receipt, mode=0o444)
    if _hash_file(output_manifest, exact_modes=frozenset({0o444})) != manifest_digest:
        raise RuntimeSealError("final runtime manifest identity differs")
    return {
        "status": "RUNTIME_SEALED",
        "manifest_sha256": manifest_digest,
        "count": len(records),
    }


_FAILURE_REASON_BY_CODE = MappingProxyType(
    {
        _RuntimeSealArgumentParser.error.__code__: _ARGUMENT_FAILURE,
        _require_root.__code__: _EXECUTION_IDENTITY_FAILURE,
        _absolute_cli.__code__: _CLI_PATH_FAILURE,
        _absolute_source_manifest.__code__: _SOURCE_MANIFEST_PATH_FAILURE,
        _absolute_receipt.__code__: _RECEIPT_PATH_FAILURE,
        _read_installation_receipt.__code__: _INSTALLATION_RECEIPT_FAILURE,
        _parse_source_manifest.__code__: _SOURCE_MANIFEST_FAILURE,
        _require_exact_source_trees.__code__: _SOURCE_TREE_FAILURE,
        _verify_virtualenv_link_identity.__code__: _VIRTUALENV_LINK_IDENTITY_FAILURE,
        _verify_os_interpreter_target_identity.__code__: (
            _OS_INTERPRETER_TARGET_IDENTITY_FAILURE
        ),
        _verify_pyvenv_config_identity.__code__: _PYVENV_CONFIG_IDENTITY_FAILURE,
        _verify_source_identity.__code__: _SOURCE_IDENTITY_FAILURE,
        _dependency_runtime_tree.__code__: _DEPENDENCY_TREE_FAILURE,
        _stdlib_runtime_tree.__code__: _STDLIB_TREE_FAILURE,
        _verify_runtime_link_targets.__code__: _RUNTIME_LINK_TARGET_FAILURE,
        _verify_launcher_identity.__code__: _LAUNCHER_IDENTITY_FAILURE,
        _verify_static_runtime_verifier.__code__: _OPERATING_SYSTEM_TOOL_FAILURE,
        _native_closure.__code__: _NATIVE_CLOSURE_FAILURE,
        _verify_loader_inputs.__code__: _LOADER_INPUT_FAILURE,
        _manifest_record.__code__: _FINALIZATION_FAILURE,
        _atomic_root_file.__code__: _FINALIZATION_FAILURE,
        _seal_receipt.__code__: _FINALIZATION_FAILURE,
    }
)


def build_parser() -> argparse.ArgumentParser:
    parser = _RuntimeSealArgumentParser(add_help=False)
    parser.add_argument("--installation-receipt", required=True)
    parser.add_argument("--source-manifest", required=True)
    parser.add_argument("--output-manifest", required=True)
    parser.add_argument("--output-receipt", required=True)
    parser.add_argument("--output-native-graph", required=True)
    parser.add_argument("--wrapper-path", required=True)
    parser.add_argument("--seal-program-path", required=True)
    parser.add_argument("--verify-program-path", required=True)
    parser.add_argument("--verify-source-path", required=True)
    parser.add_argument("--readelf-path", required=True)
    parser.add_argument("--ldconfig-path", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = build_parser().parse_args(argv)
        result = seal_runtime(
            installation_receipt=_absolute_cli(
                args.installation_receipt, "installation receipt"
            ),
            source_manifest=_absolute_cli(args.source_manifest, "source manifest"),
            output_manifest=_absolute_cli(args.output_manifest, "output manifest"),
            output_receipt=_absolute_cli(args.output_receipt, "output receipt"),
            output_native_graph=_absolute_cli(
                args.output_native_graph, "output native graph"
            ),
            wrapper_path=_absolute_cli(args.wrapper_path, "wrapper path"),
            seal_program_path=_absolute_cli(
                args.seal_program_path, "seal program path"
            ),
            verify_program_path=_absolute_cli(
                args.verify_program_path, "verify program path"
            ),
            verify_source_path=_absolute_cli(
                args.verify_source_path, "verify source path"
            ),
            readelf_path=_absolute_cli(args.readelf_path, "readelf path"),
            ldconfig_path=_absolute_cli(args.ldconfig_path, "ldconfig path"),
        )
    except (RuntimeSealError, OSError, ValueError) as exc:
        _emit_failure(_failure_reason_code(exc))
        return 2
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
