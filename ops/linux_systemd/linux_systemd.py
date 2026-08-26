"""Offline renderer/verifier for the credential-free Linux systemd package.

This utility deliberately does *not* invoke systemctl, create Linux users, read
credential files, copy a source checkout, copy state, or enable a unit.  It is
safe to run from development machines because all installation work is reduced
to rendering a reviewed unit manifest into an explicit staging directory.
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
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from types import CodeType, MappingProxyType
from typing import Iterable, Mapping, Sequence

from alpaca_bot.linux_host_contract import (
    LinuxSourceClosureError,
    forbidden_source_parts,
    linux_source_paths,
)


PACKAGE_ROOT = Path(__file__).resolve().parent
TEMPLATE_ROOT = PACKAGE_ROOT / "templates"
SCHEMA_VERSION = 1
SERVICE_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]{0,31}$")
_PHASE_SCHEDULES = {
    "premarket": "Mon..Fri *-*-* 07:45:00 America/Chicago",
    "session": "Mon..Fri *-*-* 08:31:00 America/Chicago",
    "session-end": "Mon..Fri *-*-* 15:05:00 America/Chicago",
    "nightly": "Mon..Fri *-*-* 18:00:00 America/Chicago",
    "weekly": "Sun *-*-* 18:30:00 America/Chicago",
}
_REQUIRED_TEMPLATE_NAMES = frozenset(
    {
        "aab4-watchdog.service.in",
        "aab4-phase.service.in",
        "aab4-phase.timer.in",
        "aab4-bootstrap.service.in",
        "aab4-seal-runtime.sh.in",
        "aab4-runtime-gate.c.in",
    }
)
_INSTALLED_UNIT_DIRECTORY = "/etc/systemd/system"
_BOOTSTRAP_MARKER_PATH = "/etc/aab4/linux-bootstrap-approved"
_BOOTSTRAP_MARKER_CONTRACT = "AAB4_LINUX_BOOTSTRAP_APPROVED_V2_RUNTIME_SEAL_BOUND"
_RUNTIME_CHECKSUM_FILE = "/etc/aab4/runtime.sha256"
_RUNTIME_SOURCE_CHECKSUM_FILE = "/etc/aab4/runtime.source.sha256"
_RUNTIME_SEAL_RECEIPT_FILE = "/etc/aab4/runtime-seal.receipt"
_RUNTIME_SEAL_WRAPPER = "/usr/local/sbin/aab4-seal-runtime"
_RUNTIME_SEAL_PROGRAM = "/usr/local/libexec/aab4-runtime-seal.py"
_RUNTIME_VERIFY_PROGRAM = "/usr/local/libexec/aab4-verify-runtime"
_TARGET_PYTHON_VERSION = "3.12"
_OS_INTERPRETER_PATH = "/usr/bin/python3.12"
_STDLIB_ROOT = "/usr/lib/python3.12"
_VERIFY_INSTALLED_UNCLASSIFIED = "LINUX_SYSTEMD_VERIFY_INSTALLED_UNCLASSIFIED"
_VERIFY_INSTALLED_UNITS = "LINUX_SYSTEMD_INSTALLED_UNIT_CONTRACT_FAILED"
_VERIFY_INSTALLED_METADATA = "LINUX_SYSTEMD_RUNTIME_METADATA_FAILED"
_VERIFY_INSTALLED_SEAL_RECEIPT = "LINUX_SYSTEMD_SEAL_RECEIPT_FAILED"
_VERIFY_INSTALLED_INSTALLATION_RECEIPT = (
    "LINUX_SYSTEMD_INSTALLATION_RECEIPT_REBUILD_FAILED"
)
_VERIFY_INSTALLED_NATIVE_GRAPH = "LINUX_SYSTEMD_NATIVE_GRAPH_REVALIDATION_FAILED"
_VERIFY_INSTALLED_HASH_BINDING = "LINUX_SYSTEMD_SEAL_HASH_BINDING_FAILED"
_VERIFY_INSTALLED_SOURCE_REBUILD = "LINUX_SYSTEMD_SOURCE_MANIFEST_REBUILD_FAILED"
_VERIFY_INSTALLED_SEALER_SOURCE = "LINUX_SYSTEMD_SEALER_SOURCE_REBUILD_FAILED"
_VERIFY_INSTALLED_VERIFIER_SOURCE = "LINUX_SYSTEMD_VERIFIER_SOURCE_REBUILD_FAILED"
_VERIFY_INSTALLED_STATIC_VERIFIER = "LINUX_SYSTEMD_STATIC_VERIFIER_RECHECK_FAILED"
_VERIFY_INSTALLED_RUNTIME_MANIFEST_COUNT = (
    "LINUX_SYSTEMD_RUNTIME_MANIFEST_COUNT_RECHECK_FAILED"
)
_VERIFY_INSTALLED_RUNTIME_MANIFEST_LINE = (
    "LINUX_SYSTEMD_RUNTIME_MANIFEST_LINE_RECHECK_FAILED"
)
_VERIFY_INSTALLED_RUNTIME_TARGET_METADATA = (
    "LINUX_SYSTEMD_RUNTIME_TARGET_METADATA_RECHECK_FAILED"
)
_VERIFY_INSTALLED_RUNTIME_TARGET_HASH = (
    "LINUX_SYSTEMD_RUNTIME_TARGET_HASH_RECHECK_FAILED"
)
_VERIFY_INSTALLED_RUNTIME_MANIFEST_ORDERING = (
    "LINUX_SYSTEMD_RUNTIME_MANIFEST_ORDERING_RECHECK_FAILED"
)
_VERIFY_INSTALLED_ROOT_IDENTITY = "LINUX_SYSTEMD_RUNTIME_ROOT_IDENTITY_FAILED"
_VERIFY_INSTALLED_TREE_COUNTS = "LINUX_SYSTEMD_RUNTIME_TREE_COUNTS_FAILED"
_VERIFY_INSTALLED_INTERPRETER = "LINUX_SYSTEMD_RUNTIME_INTERPRETER_RECHECK_FAILED"
_VERIFY_INSTALLED_REQUIRED_PATHS = "LINUX_SYSTEMD_REQUIRED_RUNTIME_PATHS_FAILED"
_VERIFY_INSTALLED_LOADER = "LINUX_SYSTEMD_RUNTIME_LOADER_RECHECK_FAILED"
_VERIFY_INSTALLED_SUMMARY_COUNTS = "LINUX_SYSTEMD_RUNTIME_SUMMARY_COUNTS_FAILED"
_VERIFY_INSTALLED_RUNTIME_DIRECT = "__TRUSTED_RUNTIME_DIRECT__"
_VERIFY_INSTALLED_REASON_BY_CODE: Mapping[CodeType, str]


class LinuxSystemdError(ValueError):
    """A deterministic installer input or rendered-contract error."""


@dataclass(frozen=True)
class LinuxSystemdConfig:
    repository_root: str
    state_root: str
    service_user: str
    python_path: str
    credential_file: str
    installation_file: str = "/etc/aab4/systemd-installation.json"

    def __post_init__(self) -> None:
        repository_root = _linux_absolute_path(self.repository_root, "repository_root")
        state_root = _linux_absolute_path(self.state_root, "state_root")
        python_path = _linux_absolute_path(self.python_path, "python_path")
        credential_file = _linux_absolute_path(self.credential_file, "credential_file")
        installation_file = _linux_absolute_path(
            self.installation_file, "installation_file"
        )
        if (
            not SERVICE_USER_RE.fullmatch(self.service_user)
            or self.service_user == "root"
        ):
            raise LinuxSystemdError(
                "service_user must be a non-root Linux service-account name"
            )
        if state_root == repository_root or _is_under(state_root, repository_root):
            raise LinuxSystemdError("state_root must be outside the source checkout")
        if _is_under(credential_file, repository_root) or _is_under(
            credential_file, state_root
        ):
            raise LinuxSystemdError(
                "credential_file must be outside repository_root and state_root"
            )
        if (
            installation_file == credential_file
            or _is_under(installation_file, repository_root)
            or _is_under(installation_file, state_root)
        ):
            raise LinuxSystemdError(
                "installation_file must be a distinct external root-owned path"
            )
        if python_path != f"{repository_root}/.venv/bin/python":
            raise LinuxSystemdError(
                "python_path must be the fixed repository virtualenv interpreter"
            )


def _canonical_json(document: object) -> str:
    return json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _linux_absolute_path(value: str, name: str) -> str:
    if not value or "\x00" in value:
        raise LinuxSystemdError(f"{name} must be a non-empty absolute Linux path")
    path = PurePosixPath(value)
    if not path.is_absolute() or ".." in path.parts or str(path) == "/":
        raise LinuxSystemdError(
            f"{name} must be an absolute non-root Linux path without traversal"
        )
    if str(path) != value:
        raise LinuxSystemdError(f"{name} must be normalized without a trailing slash")
    if any(
        not re.fullmatch(r"[A-Za-z0-9._-]+", component) for component in path.parts[1:]
    ):
        raise LinuxSystemdError(
            f"{name} contains characters unsafe for a systemd directive"
        )
    return str(path)


def _is_under(child: str, parent: str) -> bool:
    try:
        PurePosixPath(child).relative_to(PurePosixPath(parent))
        return True
    except ValueError:
        return False


def build_config(args: argparse.Namespace) -> LinuxSystemdConfig:
    return LinuxSystemdConfig(
        repository_root=args.repository_root,
        state_root=args.state_root,
        service_user=args.service_user,
        python_path=args.python_path,
        credential_file=args.credential_file,
        installation_file=args.installation_file,
    )


def _host_regular_nonsymlink(path: Path, name: str) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as exc:
        raise LinuxSystemdError(f"{name} is missing") from exc
    if path.is_symlink() or not path.is_file():
        raise LinuxSystemdError(f"{name} must be a regular non-symlink file")
    return metadata


def _service_can_read(metadata: os.stat_result, service_user: str) -> bool:
    try:
        group_module = __import__("grp")
        password_module = __import__("pwd")
        account = getattr(password_module, "getpwnam")(service_user)
    except (ImportError, KeyError) as exc:
        raise LinuxSystemdError(
            "service_user is not installed on this Linux host"
        ) from exc
    groups = {account.pw_gid}
    for group in getattr(group_module, "getgrall")():
        if service_user in group.gr_mem:
            groups.add(group.gr_gid)
    mode = metadata.st_mode & 0o777
    if account.pw_uid == metadata.st_uid:
        return bool(mode & 0o400)
    if metadata.st_gid in groups:
        return bool(mode & 0o040)
    return bool(mode & 0o004)


def verify_host_preflight(config: LinuxSystemdConfig) -> dict[str, object]:
    """Validate credential source metadata only; credential bytes stay unread."""
    if os.name != "posix":
        raise LinuxSystemdError("host preflight requires Linux")
    try:
        group_module = __import__("grp")
        password_module = __import__("pwd")
        account = getattr(password_module, "getpwnam")(config.service_user)
        primary_group = getattr(group_module, "getgrgid")(account.pw_gid)
        supplementary_groups = {
            group.gr_name
            for group in getattr(group_module, "getgrall")()
            if config.service_user in group.gr_mem
        }
    except (ImportError, KeyError) as exc:
        raise LinuxSystemdError(
            "configured service user/group is not installed"
        ) from exc
    if account.pw_uid == 0 or primary_group.gr_name != config.service_user:
        raise LinuxSystemdError("configured service account identity differs")
    if account.pw_shell not in {"/usr/sbin/nologin", "/sbin/nologin", "/bin/false"}:
        raise LinuxSystemdError("configured service account has an interactive shell")
    if supplementary_groups:
        raise LinuxSystemdError(
            "configured service account must not have supplementary groups"
        )
    repository = Path(config.repository_root)
    state = Path(config.state_root)
    source = Path(config.credential_file)
    if (
        not repository.is_dir()
        or repository.is_symlink()
        or not state.is_dir()
        or state.is_symlink()
    ):
        raise LinuxSystemdError(
            "repository_root and state_root must exist as non-symlink directories"
        )
    if (repository / ".env").exists() or (repository / ".env").is_symlink():
        raise LinuxSystemdError(
            "repository .env must be absent before the private bind mount"
        )
    metadata = _host_regular_nonsymlink(source, "credential_file")
    if metadata.st_uid != 0 or (metadata.st_mode & 0o777) not in {0o600, 0o640}:
        raise LinuxSystemdError("credential_file owner or mode differs")
    if not _service_can_read(metadata, config.service_user):
        raise LinuxSystemdError(
            "credential_file is not readable by the configured service user"
        )
    installation = Path(config.installation_file)
    installation_metadata = _host_regular_nonsymlink(installation, "installation_file")
    if installation_metadata.st_uid != 0 or (
        installation_metadata.st_mode & 0o777
    ) not in {0o444, 0o644}:
        raise LinuxSystemdError("installation_file owner or mode differs")
    try:
        installation_document = json.loads(installation.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LinuxSystemdError("installation_file is unreadable") from exc
    if installation_document != build_installation_receipt(config):
        raise LinuxSystemdError("installation_file differs from rendered contract")
    return {
        "status": "HOST_PREFLIGHT_OK",
        "credential_file_read": False,
        "repository_env_absent": True,
        "credential_source_regular": True,
        "credential_source_symlink": False,
        "service_user_can_read_credential": True,
        "installation_receipt_verified": True,
    }


def _required_package_files() -> tuple[Path, ...]:
    files = tuple(sorted(path for path in TEMPLATE_ROOT.iterdir() if path.is_file()))
    if {path.name for path in files} != _REQUIRED_TEMPLATE_NAMES:
        raise LinuxSystemdError("required systemd template set differs")
    runtime_entries = tuple(
        PACKAGE_ROOT / name
        for name in (
            "run_phase.py",
            "isolated_launcher.py",
            "isolated_phase.py",
            "runtime_seal.py",
        )
    )
    if any(not entry.is_file() or entry.is_symlink() for entry in runtime_entries):
        raise LinuxSystemdError(
            "systemd isolated runtime entrypoint is missing or unsafe"
        )
    if any(path.is_symlink() for path in files):
        raise LinuxSystemdError("systemd templates must be regular files")
    return files + runtime_entries


def _read_template(name: str) -> str:
    path = TEMPLATE_ROOT / name
    if not path.is_file() or path.is_symlink():
        raise LinuxSystemdError(f"missing required template: {name}")
    return path.read_text(encoding="utf-8")


def _render(template: str, values: Mapping[str, str]) -> str:
    rendered = template
    for key, value in values.items():
        rendered = rendered.replace(f"@{key}@", value)
    if "@" in rendered:
        raise LinuxSystemdError("template contains an unrendered placeholder")
    for line in rendered.splitlines():
        if line.startswith(("Environment=", "EnvironmentFile=")) and (
            "api.alpaca.markets" in line or "ALPACA_API_BASE_URL" in line
        ):
            raise LinuxSystemdError(
                "rendered unit attempts to specify a broker endpoint"
            )
    return rendered


def render_units(config: LinuxSystemdConfig) -> dict[str, bytes]:
    _required_package_files()
    common = {
        "REPOSITORY_ROOT": config.repository_root,
        "STATE_ROOT": config.state_root,
        "SERVICE_USER": config.service_user,
        "PYTHON_PATH": config.python_path,
        "CREDENTIAL_FILE": config.credential_file,
        "INSTALLATION_FILE": config.installation_file,
    }
    units: dict[str, bytes] = {
        "aab4-watchdog.service": _render(
            _read_template("aab4-watchdog.service.in"), common
        ).encode("utf-8")
    }
    units["aab4-bootstrap.service"] = _render(
        _read_template("aab4-bootstrap.service.in"), common
    ).encode("utf-8")
    for phase, schedule in _PHASE_SCHEDULES.items():
        values = common | {"PHASE": phase, "ON_CALENDAR": schedule}
        units[f"aab4-{phase}.service"] = _render(
            _read_template("aab4-phase.service.in"), values
        ).encode("utf-8")
        units[f"aab4-{phase}.timer"] = _render(
            _read_template("aab4-phase.timer.in"), values
        ).encode("utf-8")
    return dict(sorted(units.items()))


def render_runtime_sealer(config: LinuxSystemdConfig) -> bytes:
    return _render(
        _read_template("aab4-seal-runtime.sh.in"),
        {
            "INSTALLATION_FILE": config.installation_file,
            "OS_INTERPRETER_PATH": _OS_INTERPRETER_PATH,
            "RUNTIME_SEAL_PROGRAM": _RUNTIME_SEAL_PROGRAM,
            "RUNTIME_SEAL_PROGRAM_SHA256": _sha256_bytes(render_runtime_seal_program()),
        },
    ).encode("utf-8")


def render_runtime_seal_program() -> bytes:
    path = PACKAGE_ROOT / "runtime_seal.py"
    if not path.is_file() or path.is_symlink():
        raise LinuxSystemdError("runtime seal program is missing or unsafe")
    return path.read_bytes()


def render_runtime_verifier(config: LinuxSystemdConfig) -> bytes:
    return _render(
        _read_template("aab4-runtime-gate.c.in"),
        {
            "INSTALLATION_FILE": config.installation_file,
            "REPOSITORY_ROOT": config.repository_root,
            "PYTHON_PATH": config.python_path,
            "OS_INTERPRETER_PATH": _OS_INTERPRETER_PATH,
            "STDLIB_ROOT": _STDLIB_ROOT,
            "DEPENDENCY_ROOT": (
                f"{config.repository_root}/.venv/lib/python{_TARGET_PYTHON_VERSION}/site-packages"
            ),
        },
    ).encode("utf-8")


def build_manifest(config: LinuxSystemdConfig) -> dict[str, object]:
    units = render_units(config)
    return {
        "schema_version": SCHEMA_VERSION,
        "mode": "RENDER_ONLY_NO_ENABLE",
        "paper_only": True,
        "live_endpoint_option": "ABSENT",
        "repository_root": config.repository_root,
        "state_root": config.state_root,
        "service_user": config.service_user,
        "python_path": config.python_path,
        "credential_file_reference": config.credential_file,
        "installation_file_reference": config.installation_file,
        "credential_file_read": False,
        "runtime_state_copied": False,
        "units": [
            {"name": name, "sha256": _sha256_bytes(content), "bytes": len(content)}
            for name, content in units.items()
        ],
    }


def build_installation_receipt(config: LinuxSystemdConfig) -> dict[str, object]:
    manifest = build_manifest(config)
    source_inventory = build_dry_run_inventory(PACKAGE_ROOT.parents[1])
    runtime_checksums = build_runtime_checksum_manifest(config, source_inventory)
    receipt: dict[str, object] = {
        "schema_version": 1,
        "receipt_type": "AAB4_LINUX_SYSTEMD_INSTALLATION_V1",
        "repository_root": config.repository_root,
        "state_root": config.state_root,
        "service_user": config.service_user,
        "service_group": config.service_user,
        "python_path": config.python_path,
        "installed_unit_directory": _INSTALLED_UNIT_DIRECTORY,
        "effective_unit_contract": "SYSTEMD_EXACT_FRAGMENT_NO_OVERRIDE_V2",
        "effective_unit_fragment_paths": [
            f"{_INSTALLED_UNIT_DIRECTORY}/{name}"
            for name in sorted(render_units(config))
        ],
        "unit_manifest_sha256": _sha256_bytes(
            _canonical_json(manifest).encode("ascii")
        ),
        # The complete manifest is carried into the root-owned receipt so the
        # runtime can compare *installed* units, not merely trust a digest the
        # unprivileged process could otherwise describe as self-consistent.
        "unit_manifest": manifest,
        "credential_file_reference": config.credential_file,
        "installation_file_reference": config.installation_file,
        "source_inventory_root": config.repository_root,
        "source_inventory_manifest_sha256": source_inventory["manifest_sha256"],
        "source_inventory": source_inventory,
        "runtime_checksum_file": _RUNTIME_CHECKSUM_FILE,
        "runtime_source_checksum_file": _RUNTIME_SOURCE_CHECKSUM_FILE,
        "runtime_seal_receipt_file": _RUNTIME_SEAL_RECEIPT_FILE,
        "runtime_checksum_manifest_sha256": _sha256_bytes(runtime_checksums),
        "runtime_sealer_sha256": _sha256_bytes(render_runtime_sealer(config)),
        "runtime_sealer_path": _RUNTIME_SEAL_WRAPPER,
        "runtime_seal_program_sha256": _sha256_bytes(render_runtime_seal_program()),
        "runtime_seal_program_path": _RUNTIME_SEAL_PROGRAM,
        "runtime_verify_source_sha256": _sha256_bytes(render_runtime_verifier(config)),
        "runtime_verify_source_path": "/usr/local/libexec/aab4-runtime-gate.c",
        "runtime_verify_program_path": _RUNTIME_VERIFY_PROGRAM,
        "target_python_version": _TARGET_PYTHON_VERSION,
        "os_interpreter_path": _OS_INTERPRETER_PATH,
        "stdlib_root": _STDLIB_ROOT,
        "dependency_site_packages": (
            f"{config.repository_root}/.venv/lib/python{_TARGET_PYTHON_VERSION}/site-packages"
        ),
        "bootstrap_marker_path": _BOOTSTRAP_MARKER_PATH,
        "bootstrap_marker_group": "root",
        "bootstrap_marker_mode": "0400",
        "bootstrap_marker_contract": _BOOTSTRAP_MARKER_CONTRACT,
    }
    receipt["content_sha256"] = _sha256_bytes(_canonical_json(receipt).encode("ascii"))
    return receipt


def build_runtime_checksum_manifest(
    config: LinuxSystemdConfig, source_inventory: Mapping[str, object] | None = None
) -> bytes:
    """Root-installable native checksum input for the isolated startup gate.

    The entries name deployed paths, while their bytes originate only from the
    reviewed source closure.  Deployment preflight additionally seals the
    interpreter/dependency image in this same root-owned file.
    """
    inventory = source_inventory or build_dry_run_inventory(PACKAGE_ROOT.parents[1])
    entries = inventory.get("files")
    if not isinstance(entries, list):
        raise LinuxSystemdError("runtime inventory entries differ")
    lines = []
    for entry in entries:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("path"), str)
            or not isinstance(entry.get("sha256"), str)
        ):
            raise LinuxSystemdError("runtime inventory entry differs")
        lines.append(f"{entry['sha256']}  {config.repository_root}/{entry['path']}")
    return ("\n".join(lines) + "\n").encode("ascii")


def _is_reparse_point(metadata: os.stat_result) -> bool:
    attributes = getattr(metadata, "st_file_attributes", 0)
    return bool(attributes & 0x400)  # FILE_ATTRIBUTE_REPARSE_POINT


def _verify_private_staging_ancestors(path: Path) -> None:
    """Require a non-link, non-reparse, non-writable staging ancestry.

    A renderer may run with elevated operator authority.  Refusing `/tmp` and
    other shared ancestry prevents a directory substitution between review and
    atomic replacement; callers must choose a private operator-owned root.
    """
    existing = path
    while not existing.exists():
        if existing.parent == existing:
            raise LinuxSystemdError("output_dir has no existing staging ancestor")
        existing = existing.parent
    chain = (Path(existing.anchor),) + tuple(reversed(existing.parents)) + (existing,)
    for ancestor in chain:
        metadata = ancestor.lstat()
        if (
            ancestor.is_symlink()
            or _is_reparse_point(metadata)
            or not ancestor.is_dir()
        ):
            raise LinuxSystemdError(
                "output_dir has a symlink or reparse-point ancestor"
            )
        if os.name == "posix" and stat.S_IMODE(metadata.st_mode) & 0o022:
            raise LinuxSystemdError("output_dir has a writable staging ancestor")
        if os.name == "posix" and metadata.st_uid not in {
            0,
            int(getattr(os, "geteuid")()),
        }:
            raise LinuxSystemdError(
                "output_dir has an untrusted staging ancestor owner"
            )


def _safe_output_directory(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or path.is_symlink():
        raise LinuxSystemdError(
            "output_dir must be an absolute non-symlink staging directory"
        )
    _verify_private_staging_ancestors(path)
    if path.exists() and not path.is_dir():
        raise LinuxSystemdError("output_dir must be a directory when it exists")
    if path.exists() and os.name == "posix":
        metadata = path.lstat()
        if (
            metadata.st_uid != int(getattr(os, "geteuid")())
            or (metadata.st_mode & 0o777) != 0o700
        ):
            raise LinuxSystemdError(
                "output_dir must be a private 0700 operator staging directory"
            )
    return path


def _atomic_write_private(target: Path, content: bytes) -> None:
    if target.exists():
        metadata = target.lstat()
        if not target.is_file() or target.is_symlink() or metadata.st_nlink != 1:
            raise LinuxSystemdError(f"refusing unsafe unit target: {target.name}")
        if target.read_bytes() == content:
            return
    _verify_private_staging_ancestors(target.parent)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", dir=target.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o640)
        os.replace(temporary, target)
        if os.name == "posix":
            directory_fd = os.open(target.parent, os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        if temporary.exists():
            temporary.unlink()


def render_to_directory(
    config: LinuxSystemdConfig, output_dir: Path
) -> dict[str, object]:
    """Write only unit files and a verification manifest to explicit staging."""
    _verify_private_staging_ancestors(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    _verify_private_staging_ancestors(output_dir)
    if output_dir.is_symlink():
        raise LinuxSystemdError("output_dir became a symlink")
    if os.name == "posix":
        metadata = output_dir.lstat()
        if (
            metadata.st_uid != int(getattr(os, "geteuid")())
            or (metadata.st_mode & 0o777) != 0o700
        ):
            raise LinuxSystemdError(
                "output_dir must be a private 0700 operator staging directory"
            )
    units = render_units(config)
    expected = set(units) | {
        "aab4-systemd-manifest.json",
        "aab4-linux-installation.json",
        "aab4-runtime.sha256",
        "aab4-seal-runtime.sh",
        "aab4-runtime-seal.py",
        "aab4-runtime-gate.c",
    }
    existing = {child.name for child in output_dir.iterdir()}
    unexpected = existing - expected
    if unexpected:
        raise LinuxSystemdError("output_dir contains unexpected files")
    for name, content in units.items():
        target = output_dir / name
        _atomic_write_private(target, content)
    manifest = build_manifest(config)
    manifest_path = output_dir / "aab4-systemd-manifest.json"
    manifest_bytes = (_canonical_json(manifest) + "\n").encode("utf-8")
    _atomic_write_private(manifest_path, manifest_bytes)
    receipt_path = output_dir / "aab4-linux-installation.json"
    receipt_bytes = (_canonical_json(build_installation_receipt(config)) + "\n").encode(
        "utf-8"
    )
    _atomic_write_private(receipt_path, receipt_bytes)
    _atomic_write_private(
        output_dir / "aab4-runtime.sha256", build_runtime_checksum_manifest(config)
    )
    _atomic_write_private(
        output_dir / "aab4-seal-runtime.sh", render_runtime_sealer(config)
    )
    _atomic_write_private(
        output_dir / "aab4-runtime-seal.py", render_runtime_seal_program()
    )
    _atomic_write_private(
        output_dir / "aab4-runtime-gate.c", render_runtime_verifier(config)
    )
    return manifest


def verify_directory(config: LinuxSystemdConfig, output_dir: Path) -> dict[str, object]:
    expected_manifest = build_manifest(config)
    expected_units = render_units(config)
    manifest_path = output_dir / "aab4-systemd-manifest.json"
    if not manifest_path.is_file() or manifest_path.is_symlink():
        raise LinuxSystemdError("rendered manifest is absent or unsafe")
    try:
        actual_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LinuxSystemdError("rendered manifest is unreadable") from exc
    if actual_manifest != expected_manifest:
        raise LinuxSystemdError(
            "rendered manifest does not match current fixed contract"
        )
    expected_names = set(expected_units) | {
        manifest_path.name,
        "aab4-linux-installation.json",
        "aab4-runtime.sha256",
        "aab4-seal-runtime.sh",
        "aab4-runtime-seal.py",
        "aab4-runtime-gate.c",
    }
    actual_names = {child.name for child in output_dir.iterdir()}
    if actual_names != expected_names:
        raise LinuxSystemdError(
            "rendered directory does not contain the exact unit set"
        )
    for name, content in expected_units.items():
        target = output_dir / name
        if (
            not target.is_file()
            or target.is_symlink()
            or target.read_bytes() != content
        ):
            raise LinuxSystemdError(f"rendered unit differs: {name}")
    receipt_path = output_dir / "aab4-linux-installation.json"
    expected_receipt = (
        _canonical_json(build_installation_receipt(config)) + "\n"
    ).encode("utf-8")
    if (
        not receipt_path.is_file()
        or receipt_path.is_symlink()
        or receipt_path.read_bytes() != expected_receipt
    ):
        raise LinuxSystemdError("rendered installation receipt differs")
    runtime_checksums = output_dir / "aab4-runtime.sha256"
    if (
        not runtime_checksums.is_file()
        or runtime_checksums.is_symlink()
        or runtime_checksums.read_bytes() != build_runtime_checksum_manifest(config)
    ):
        raise LinuxSystemdError("rendered runtime checksum manifest differs")
    sealer = output_dir / "aab4-seal-runtime.sh"
    if (
        not sealer.is_file()
        or sealer.is_symlink()
        or sealer.read_bytes() != render_runtime_sealer(config)
    ):
        raise LinuxSystemdError("rendered runtime sealer differs")
    seal_program = output_dir / "aab4-runtime-seal.py"
    if (
        not seal_program.is_file()
        or seal_program.is_symlink()
        or seal_program.read_bytes() != render_runtime_seal_program()
    ):
        raise LinuxSystemdError("rendered runtime seal program differs")
    verifier = output_dir / "aab4-runtime-gate.c"
    if (
        not verifier.is_file()
        or verifier.is_symlink()
        or verifier.read_bytes() != render_runtime_verifier(config)
    ):
        raise LinuxSystemdError("rendered runtime verifier differs")
    return {"status": "VERIFIED", "manifest": expected_manifest}


def verify_installed_units(
    config: LinuxSystemdConfig, unit_directory: Path
) -> dict[str, object]:
    """Verify exact post-copy unit bytes and reject effective AAB4 drop-ins.

    This stays offline: it does not reload, enable, start, or stop systemd.
    Operators run it *after* the privileged copy, before any daemon reload.
    """
    if (
        not unit_directory.is_absolute()
        or unit_directory.is_symlink()
        or not unit_directory.is_dir()
    ):
        raise LinuxSystemdError(
            "unit_directory must be an existing absolute non-symlink directory"
        )
    expected = render_units(config)
    actual_names = {
        path.name
        for path in unit_directory.iterdir()
        if path.name.startswith("aab4-") and path.suffix in {".service", ".timer"}
    }
    if actual_names != set(expected):
        raise LinuxSystemdError("installed unit set differs")
    for name, content in expected.items():
        unit = unit_directory / name
        if not unit.is_file() or unit.is_symlink() or unit.read_bytes() != content:
            raise LinuxSystemdError(f"installed unit differs: {name}")
        if (unit_directory / f"{name}.d").exists() or (
            unit_directory / f"{name}.d"
        ).is_symlink():
            raise LinuxSystemdError("installed effective unit has a drop-in")
        for override in _effective_override_paths(name):
            if override == unit_directory / name:
                continue
            if override.exists() or override.is_symlink():
                raise LinuxSystemdError("installed effective unit has an override")
    return {
        "status": "INSTALLED_UNIT_BYTES_VERIFIED_NOT_ENABLED",
        "unit_manifest_sha256": _sha256_bytes(
            _canonical_json(build_manifest(config)).encode("ascii")
        ),
    }


def _installed_root_file(path: Path, *, modes: frozenset[int]) -> bytes:
    _installed_root_ancestors(path)
    metadata = _host_regular_nonsymlink(path, path.name)
    if (
        metadata.st_uid != 0
        or metadata.st_gid != 0
        or metadata.st_nlink != 1
        or stat.S_IMODE(metadata.st_mode) not in modes
        or stat.S_IMODE(metadata.st_mode) & 0o7022
    ):
        raise LinuxSystemdError(f"installed runtime metadata differs: {path.name}")
    before = _runtime_identity(metadata)
    descriptor = os.open(
        path,
        os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
    )
    blocks: list[bytes] = []
    try:
        if _runtime_identity(os.fstat(descriptor)) != before:
            raise LinuxSystemdError(f"installed runtime identity changed: {path.name}")
        while block := os.read(descriptor, 1024 * 1024):
            blocks.append(block)
        if _runtime_identity(os.fstat(descriptor)) != before:
            raise LinuxSystemdError(f"installed runtime identity changed: {path.name}")
    finally:
        os.close(descriptor)
    if _runtime_identity(path.lstat()) != before:
        raise LinuxSystemdError(f"installed runtime identity changed: {path.name}")
    return b"".join(blocks)


def _runtime_identity(metadata: os.stat_result) -> tuple[int, ...]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_mode,
        metadata.st_uid,
        metadata.st_gid,
        metadata.st_nlink,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def _installed_root_ancestors(path: Path) -> None:
    for ancestor in (Path(path.anchor),) + tuple(reversed(path.parents)):
        metadata = ancestor.lstat()
        if (
            ancestor.is_symlink()
            or not ancestor.is_dir()
            or metadata.st_uid != 0
            or metadata.st_gid != 0
            or stat.S_IMODE(metadata.st_mode) & 0o022
        ):
            raise LinuxSystemdError(f"installed runtime ancestor differs: {path.name}")


def _installed_root_link(
    path: Path, *, mode: int, uid: int, gid: int, links: int
) -> bytes:
    _installed_root_ancestors(path)
    before = path.lstat()
    if (
        not path.is_symlink()
        or stat.S_IMODE(before.st_mode) != mode
        or before.st_uid != uid
        or before.st_gid != gid
        or before.st_nlink != links
        or links != 1
    ):
        raise LinuxSystemdError(f"installed runtime link metadata differs: {path.name}")
    target = os.readlink(path)
    if _runtime_identity(path.lstat()) != _runtime_identity(before):
        raise LinuxSystemdError(f"installed runtime link identity changed: {path.name}")
    return os.fsencode(target)


def _installed_root_directory(
    path: Path, *, mode: int, uid: int, gid: int, links: int
) -> bytes:
    _installed_root_ancestors(path)
    before = path.lstat()
    if (
        not path.is_dir()
        or path.is_symlink()
        or stat.S_IMODE(before.st_mode) != mode
        or before.st_uid != uid
        or before.st_gid != gid
        or before.st_nlink != links
        or links < 1
        or mode & 0o7022
    ):
        raise LinuxSystemdError(
            f"installed runtime directory metadata differs: {path.name}"
        )
    descriptor = os.open(
        path,
        os.O_RDONLY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_DIRECTORY", 0),
    )
    try:
        if _runtime_identity(os.fstat(descriptor)) != _runtime_identity(before):
            raise LinuxSystemdError(
                f"installed runtime directory identity changed: {path.name}"
            )
    finally:
        os.close(descriptor)
    if _runtime_identity(path.lstat()) != _runtime_identity(before):
        raise LinuxSystemdError(
            f"installed runtime directory identity changed: {path.name}"
        )
    return b""


def _parse_runtime_seal_receipt(payload: bytes) -> dict[str, str]:
    from ops.linux_systemd.runtime_seal import _RECEIPT_FIELDS

    lines = payload.splitlines(keepends=True)
    if len(lines) != len(_RECEIPT_FIELDS) + 1 or any(
        not line.endswith(b"\n") for line in lines
    ):
        raise LinuxSystemdError("runtime seal receipt shape differs")
    values: dict[str, str] = {}
    for expected, raw in zip(_RECEIPT_FIELDS, lines[:-1], strict=True):
        try:
            line = raw.decode("ascii").removesuffix("\n")
        except UnicodeDecodeError as exc:
            raise LinuxSystemdError("runtime seal receipt encoding differs") from exc
        key, separator, value = line.partition("=")
        if (
            separator != "="
            or key != expected
            or not value
            or any(char in value for char in " =\r\n")
        ):
            raise LinuxSystemdError("runtime seal receipt field differs")
        values[key] = value
    final_key, separator, claimed = (
        lines[-1].decode("ascii").removesuffix("\n").partition("=")
    )
    if (
        final_key != "content_sha256"
        or separator != "="
        or hashlib.sha256(b"".join(lines[:-1])).hexdigest() != claimed
    ):
        raise LinuxSystemdError("runtime seal receipt content hash differs")
    return values


def _exact_tree_counts(root: Path, *, allow_links: bool = False) -> tuple[int, int]:
    if not root.is_dir() or root.is_symlink():
        raise LinuxSystemdError("sealed runtime tree root differs")
    files = 0
    directories = 0
    pending = [root]
    while pending:
        directory = pending.pop()
        metadata = directory.lstat()
        if (
            directory.is_symlink()
            or not directory.is_dir()
            or metadata.st_uid != 0
            or metadata.st_gid != 0
            or stat.S_IMODE(metadata.st_mode) & 0o7022
        ):
            raise LinuxSystemdError("sealed runtime directory metadata differs")
        directories += 1
        for child in directory.iterdir():
            child_metadata = child.lstat()
            if child.is_symlink():
                if (
                    not allow_links
                    or child_metadata.st_uid != 0
                    or child_metadata.st_gid != 0
                    or child_metadata.st_nlink != 1
                    or stat.S_IMODE(child_metadata.st_mode) != 0o777
                ):
                    raise LinuxSystemdError(
                        "sealed runtime tree contains an unsafe link"
                    )
                files += 1
            elif child.is_dir():
                pending.append(child)
            elif child.is_file():
                if (
                    child_metadata.st_uid != 0
                    or child_metadata.st_gid != 0
                    or child_metadata.st_nlink != 1
                    or stat.S_IMODE(child_metadata.st_mode) & 0o7022
                ):
                    raise LinuxSystemdError("sealed runtime file metadata differs")
                files += 1
            else:
                raise LinuxSystemdError("sealed runtime tree contains a special entry")
            if files + directories > 100_000:
                raise LinuxSystemdError("sealed runtime tree exceeds the fixed bound")
    return files, directories


def verify_runtime_seal_installation(config: LinuxSystemdConfig) -> dict[str, object]:
    """Revalidate the root-generated final image before any activation."""
    installation = _installed_root_file(
        Path(config.installation_file), modes=frozenset({0o644})
    )
    source = _installed_root_file(
        Path(_RUNTIME_SOURCE_CHECKSUM_FILE), modes=frozenset({0o444})
    )
    manifest = _installed_root_file(
        Path(_RUNTIME_CHECKSUM_FILE), modes=frozenset({0o444})
    )
    seal_receipt = _installed_root_file(
        Path(_RUNTIME_SEAL_RECEIPT_FILE), modes=frozenset({0o444})
    )
    wrapper = _installed_root_file(
        Path(_RUNTIME_SEAL_WRAPPER), modes=frozenset({0o555})
    )
    program = _installed_root_file(
        Path(_RUNTIME_SEAL_PROGRAM), modes=frozenset({0o444})
    )
    verifier_source_path = Path("/usr/local/libexec/aab4-runtime-gate.c")
    verifier_source = _installed_root_file(
        verifier_source_path, modes=frozenset({0o444})
    )
    verifier = _installed_root_file(
        Path(_RUNTIME_VERIFY_PROGRAM), modes=frozenset({0o555})
    )
    native_graph = _installed_root_file(
        Path("/etc/aab4/runtime.elf.json"), modes=frozenset({0o444})
    )
    values = _parse_runtime_seal_receipt(seal_receipt)
    try:
        installation_document = json.loads(installation.decode("utf-8"))
        graph_document = json.loads(native_graph.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LinuxSystemdError(
            "installed runtime receipt or native graph is malformed"
        ) from exc
    if installation_document != build_installation_receipt(config):
        raise LinuxSystemdError(
            "installed runtime receipt differs from reviewed contract"
        )
    if (
        not isinstance(graph_document, dict)
        or graph_document.get("schema_version") != 1
        or not isinstance(graph_document.get("entries"), list)
        or len(graph_document["entries"]) != int(values.get("native_graph_count", "-1"))
    ):
        raise LinuxSystemdError("installed native dependency graph differs")
    expected_hashes = {
        "installation_receipt_sha256": _sha256_bytes(installation),
        "runtime_sealer_sha256": _sha256_bytes(wrapper),
        "runtime_seal_program_sha256": _sha256_bytes(program),
        "runtime_verify_program_sha256": _sha256_bytes(verifier),
        "runtime_verify_source_sha256": _sha256_bytes(verifier_source),
        "source_manifest_sha256": _sha256_bytes(source),
        "runtime_manifest_sha256": _sha256_bytes(manifest),
        "native_graph_sha256": _sha256_bytes(native_graph),
    }
    if any(values.get(key) != digest for key, digest in expected_hashes.items()):
        raise LinuxSystemdError("runtime seal receipt hash binding differs")
    if source != build_runtime_checksum_manifest(config):
        raise LinuxSystemdError(
            "installed source manifest differs from reviewed source"
        )
    if (
        wrapper != render_runtime_sealer(config)
        or program != render_runtime_seal_program()
    ):
        raise LinuxSystemdError("installed runtime sealer differs from reviewed source")
    if verifier_source != render_runtime_verifier(config):
        raise LinuxSystemdError("installed native verifier source differs")
    readelf = subprocess.run(
        ["/usr/bin/readelf", "-l", str(_RUNTIME_VERIFY_PROGRAM)],
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=15,
        env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
    )
    if readelf.returncode != 0 or b"Requesting program interpreter" in readelf.stdout:
        raise LinuxSystemdError("installed native verifier is not a static executable")
    lines = manifest.decode("ascii").splitlines()
    if str(len(lines)) != values.get("runtime_manifest_count"):
        raise LinuxSystemdError("final runtime manifest count differs")
    manifest_paths: list[Path] = []
    for line in lines:
        match = re.fullmatch(
            r"([0-9a-f]{64})  ([fdl]) ([0-7]{4}) ([0-9]+) ([0-9]+) ([0-9]+) (/|/[^\x00\r\n ]+)",
            line,
        )
        if match is None:
            raise LinuxSystemdError("final runtime manifest line differs")
        kind = match.group(2)
        mode = int(match.group(3), 8)
        uid, gid, links = (int(match.group(index)) for index in (4, 5, 6))
        target = Path(match.group(7))
        if uid != 0 or gid != 0 or links < 1:
            raise LinuxSystemdError("final runtime target metadata differs")
        if kind == "f":
            if links != 1 or mode & 0o7022:
                raise LinuxSystemdError("final runtime target metadata differs")
            content = _installed_root_file(target, modes=frozenset({mode}))
            metadata = target.lstat()
            if (metadata.st_uid, metadata.st_gid, metadata.st_nlink) != (
                uid,
                gid,
                links,
            ):
                raise LinuxSystemdError("final runtime target metadata differs")
        elif kind == "l":
            if links != 1 or mode != 0o777:
                raise LinuxSystemdError("final runtime target metadata differs")
            content = _installed_root_link(
                target,
                mode=mode,
                uid=uid,
                gid=gid,
                links=links,
            )
        else:
            content = _installed_root_directory(
                target,
                mode=mode,
                uid=uid,
                gid=gid,
                links=links,
            )
        if _sha256_bytes(content) != match.group(1):
            raise LinuxSystemdError("final runtime target hash differs")
        manifest_paths.append(target)
    if manifest_paths != sorted(set(manifest_paths), key=str):
        raise LinuxSystemdError("final runtime manifest ordering differs")
    roots = {
        "dependency": Path(values["dependency_root"]),
        "stdlib": Path(values["stdlib_root"]),
        "package": Path(values["source_root"]) / "alpaca_bot",
        "linux": Path(values["source_root"]) / "ops" / "linux_systemd",
        "artifact": Path(values["source_root"]) / "artifacts",
        "loader_config": Path(values["loader_config_root"]),
    }
    if (
        values.get("source_root") != config.repository_root
        or values.get("dependency_root")
        != f"{config.repository_root}/.venv/lib/python{_TARGET_PYTHON_VERSION}/site-packages"
        or values.get("stdlib_root") != _STDLIB_ROOT
        or values.get("interpreter_path") != _OS_INTERPRETER_PATH
        or values.get("pyvenv_config_path")
        != f"{config.repository_root}/.venv/pyvenv.cfg"
        or values.get("loader_config_root") != "/etc/ld.so.conf.d"
    ):
        raise LinuxSystemdError("installed runtime seal root identity differs")
    for label, root in roots.items():
        actual = _exact_tree_counts(
            root,
            allow_links=label in {"dependency", "stdlib"},
        )
        expected = (
            int(values[f"{label}_file_count"]),
            int(values[f"{label}_directory_count"]),
        )
        if actual != expected:
            raise LinuxSystemdError(f"sealed {label} tree count differs")
    python_link = Path(values["venv_interpreter_path"])
    if (
        not python_link.is_symlink()
        or os.readlink(python_link) != values["interpreter_path"]
    ):
        raise LinuxSystemdError("sealed virtualenv interpreter link differs")
    required_manifest_paths = {
        Path(values["pyvenv_config_path"]),
        python_link,
        Path(values["interpreter_path"]),
        Path("/etc/ld.so.cache"),
        Path("/etc/ld.so.conf"),
        Path("/etc/aab4/runtime.elf.json"),
        Path("/usr/local/libexec/aab4-runtime-gate.c"),
        Path(_RUNTIME_SEAL_PROGRAM),
        Path(_RUNTIME_SEAL_WRAPPER),
        Path(_RUNTIME_VERIFY_PROGRAM),
    }
    if not required_manifest_paths.issubset(set(manifest_paths)):
        raise LinuxSystemdError("final runtime manifest omits a required target")
    try:
        Path("/etc/ld.so.preload").lstat()
    except FileNotFoundError:
        pass
    else:
        raise LinuxSystemdError("dynamic-loader preload configuration must be absent")
    source_lines = source.decode("ascii").splitlines()
    if len(source_lines) != int(values["source_manifest_count"]):
        raise LinuxSystemdError("source manifest count differs")
    if int(values["native_file_count"]) != int(values["native_graph_count"]):
        raise LinuxSystemdError("native graph/file count differs")
    if int(values["loader_input_count"]) != int(values["loader_config_file_count"]) + 2:
        raise LinuxSystemdError("dynamic-loader input count differs")
    return {
        "status": "RUNTIME_SEAL_VERIFIED_NOT_ACTIVATED",
        "runtime_manifest_sha256": values["runtime_manifest_sha256"],
        "runtime_manifest_count": int(values["runtime_manifest_count"]),
    }


def _verify_installed_failure_reason_code(error: LinuxSystemdError) -> str:
    """Classify only failures raised by exact trusted verifier code objects."""
    traceback = error.__traceback__
    frames = []
    while traceback is not None:
        frames.append(traceback.tb_frame)
        traceback = traceback.tb_next
    if not frames or frames[-1].f_globals is not globals():
        return _VERIFY_INSTALLED_UNCLASSIFIED
    leaf_code = frames[-1].f_code
    mapped = _VERIFY_INSTALLED_REASON_BY_CODE.get(leaf_code)
    if mapped is None:
        return _VERIFY_INSTALLED_UNCLASSIFIED
    if mapped != _VERIFY_INSTALLED_RUNTIME_DIRECT:
        return mapped
    message = str(error)
    exact_reasons = {
        "installed runtime receipt or native graph is malformed": (
            _VERIFY_INSTALLED_NATIVE_GRAPH
        ),
        "installed runtime receipt differs from reviewed contract": (
            _VERIFY_INSTALLED_INSTALLATION_RECEIPT
        ),
        "installed native dependency graph differs": _VERIFY_INSTALLED_NATIVE_GRAPH,
        "runtime seal receipt hash binding differs": _VERIFY_INSTALLED_HASH_BINDING,
        "installed source manifest differs from reviewed source": (
            _VERIFY_INSTALLED_SOURCE_REBUILD
        ),
        "installed runtime sealer differs from reviewed source": (
            _VERIFY_INSTALLED_SEALER_SOURCE
        ),
        "installed native verifier source differs": (
            _VERIFY_INSTALLED_VERIFIER_SOURCE
        ),
        "installed native verifier is not a static executable": (
            _VERIFY_INSTALLED_STATIC_VERIFIER
        ),
        "installed runtime seal root identity differs": _VERIFY_INSTALLED_ROOT_IDENTITY,
        "sealed virtualenv interpreter link differs": _VERIFY_INSTALLED_INTERPRETER,
        "final runtime manifest omits a required target": (
            _VERIFY_INSTALLED_REQUIRED_PATHS
        ),
        "dynamic-loader preload configuration must be absent": (
            _VERIFY_INSTALLED_LOADER
        ),
        "source manifest count differs": _VERIFY_INSTALLED_SUMMARY_COUNTS,
        "native graph/file count differs": _VERIFY_INSTALLED_SUMMARY_COUNTS,
        "dynamic-loader input count differs": _VERIFY_INSTALLED_SUMMARY_COUNTS,
        "final runtime manifest count differs": (
            _VERIFY_INSTALLED_RUNTIME_MANIFEST_COUNT
        ),
        "final runtime manifest line differs": (
            _VERIFY_INSTALLED_RUNTIME_MANIFEST_LINE
        ),
        "final runtime target metadata differs": (
            _VERIFY_INSTALLED_RUNTIME_TARGET_METADATA
        ),
        "final runtime target hash differs": _VERIFY_INSTALLED_RUNTIME_TARGET_HASH,
        "final runtime manifest ordering differs": (
            _VERIFY_INSTALLED_RUNTIME_MANIFEST_ORDERING
        ),
    }
    if message in exact_reasons:
        return exact_reasons[message]
    if (
        message.startswith("sealed ")
        and message.endswith(" tree count differs")
        and message.removeprefix("sealed ").removesuffix(" tree count differs")
        in {"dependency", "stdlib", "package", "linux", "artifact", "loader_config"}
    ):
        return _VERIFY_INSTALLED_TREE_COUNTS
    return _VERIFY_INSTALLED_UNCLASSIFIED


def _effective_override_paths(name: str) -> tuple[Path, ...]:
    roots = (
        Path("/etc/systemd/system"),
        Path("/run/systemd/system"),
        Path("/usr/lib/systemd/system"),
        Path("/usr/local/lib/systemd/system"),
        Path("/lib/systemd/system"),
        Path("/etc/systemd/system.control"),
        Path("/run/systemd/system.control"),
        Path("/etc/systemd/system.attached"),
        Path("/run/systemd/system.attached"),
        Path("/run/systemd/transient"),
        Path("/run/systemd/generator"),
        Path("/run/systemd/generator.early"),
        Path("/run/systemd/generator.late"),
    )
    stem, suffix = name.rsplit(".", maxsplit=1)
    dropins = {f"{name}.d", f"{suffix}.d"}
    parts = stem.split("-")
    dropins.update(
        f"{'-'.join(parts[:index])}-.{suffix}.d" for index in range(1, len(parts))
    )
    return tuple(
        path
        for root in roots
        for path in (root / name, *(root / item for item in sorted(dropins)))
    )


def _iter_inventory_paths(repository_root: Path) -> Iterable[Path]:
    try:
        return linux_source_paths(repository_root)
    except LinuxSourceClosureError as exc:
        raise LinuxSystemdError("reviewed Linux source closure differs") from exc


def _forbidden_inventory_parts(parts: Sequence[str]) -> bool:
    return forbidden_source_parts(parts)


def build_dry_run_inventory(repository_root: Path) -> dict[str, object]:
    if (
        not repository_root.is_absolute()
        or not repository_root.is_dir()
        or repository_root.is_symlink()
    ):
        raise LinuxSystemdError(
            "source_repository_root must be an existing absolute non-symlink directory"
        )
    root = repository_root.resolve(strict=True)
    files = []
    for path in _iter_inventory_paths(root):
        relative = path.relative_to(root).as_posix()
        if relative.startswith("runtime/") or relative == ".env":
            raise LinuxSystemdError(
                "migration inventory selected forbidden mutable material"
            )
        content = path.read_bytes()
        files.append(
            {"path": relative, "bytes": len(content), "sha256": _sha256_bytes(content)}
        )
    inventory = {
        "schema_version": SCHEMA_VERSION,
        "mode": "DRY_RUN_INVENTORY_ONLY",
        "copy_performed": False,
        "service_enablement_performed": False,
        "credential_file_read": False,
        "runtime_state_read": False,
        "excluded": [".env", "credentials", "runtime", "logs", "databases"],
        "files": files,
    }
    inventory["manifest_sha256"] = _sha256_bytes(
        _canonical_json(inventory).encode("ascii")
    )
    return inventory


def verify_dry_run_inventory(
    repository_root: Path, inventory: object
) -> dict[str, object]:
    """Recompute the exact dry-run contract and reject modified/missing inputs."""
    if not isinstance(inventory, dict):
        raise LinuxSystemdError("dry-run inventory must be an object")
    actual = build_dry_run_inventory(repository_root)
    if inventory != actual:
        raise LinuxSystemdError(
            "dry-run inventory differs from current source contract"
        )
    return {
        "status": "INVENTORY_VERIFIED",
        "manifest_sha256": actual["manifest_sha256"],
        "credential_file_read": False,
        "runtime_state_read": False,
    }


def _emit(document: object) -> None:
    sys.stdout.write(_canonical_json(document) + "\n")


def _add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--repository-root", required=True)
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--service-user", required=True)
    parser.add_argument("--python-path", required=True)
    parser.add_argument("--credential-file", required=True)
    parser.add_argument(
        "--installation-file", default="/etc/aab4/systemd-installation.json"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="offline AAB4 Linux systemd renderer")
    commands = parser.add_subparsers(dest="command", required=True)
    preflight = commands.add_parser(
        "preflight", help="validate fixed Linux deployment inputs"
    )
    _add_common_arguments(preflight)
    preflight.add_argument("--verify-host", action="store_true")
    render = commands.add_parser(
        "render", help="render units to an explicit staging directory"
    )
    _add_common_arguments(render)
    render.add_argument("--output-dir", required=True)
    verify = commands.add_parser(
        "verify", help="verify an existing rendered unit directory"
    )
    _add_common_arguments(verify)
    verify.add_argument("--output-dir", required=True)
    verify_installed = commands.add_parser(
        "verify-installed", help="verify post-copy unit bytes and reject AAB4 drop-ins"
    )
    _add_common_arguments(verify_installed)
    verify_installed.add_argument("--unit-directory", default=_INSTALLED_UNIT_DIRECTORY)
    inventory = commands.add_parser(
        "inventory", help="emit a dry-run source file hash inventory"
    )
    inventory.add_argument("--source-repository-root", required=True)
    verify_inventory = commands.add_parser(
        "verify-inventory",
        help="verify a dry-run hash inventory against current source",
    )
    verify_inventory.add_argument("--source-repository-root", required=True)
    verify_inventory.add_argument("--inventory", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "inventory":
            _emit(build_dry_run_inventory(Path(args.source_repository_root)))
            return 0
        if args.command == "verify-inventory":
            inventory_path = Path(args.inventory)
            if not inventory_path.is_file() or inventory_path.is_symlink():
                raise LinuxSystemdError(
                    "inventory path must be a regular non-symlink file"
                )
            _emit(
                verify_dry_run_inventory(
                    Path(args.source_repository_root),
                    json.loads(inventory_path.read_text(encoding="utf-8")),
                )
            )
            return 0
        config = build_config(args)
        if args.command == "preflight":
            payload: dict[str, object] = {
                "status": "PREFLIGHT_OK",
                "manifest": build_manifest(config),
            }
            if args.verify_host:
                payload["host"] = verify_host_preflight(config)
            _emit(payload)
        else:
            if args.command == "verify-installed":
                unit_result = verify_installed_units(config, Path(args.unit_directory))
                _emit(
                    {
                        "status": "INSTALLED_RUNTIME_VERIFIED_NOT_ACTIVATED",
                        "units": unit_result,
                        "runtime": verify_runtime_seal_installation(config),
                    }
                )
                return 0
            output_dir = _safe_output_directory(args.output_dir)
            if args.command == "render":
                _emit(
                    {
                        "status": "RENDERED_NOT_ENABLED",
                        "manifest": render_to_directory(config, output_dir),
                    }
                )
            else:
                _emit(verify_directory(config, output_dir))
    except (LinuxSystemdError, OSError) as exc:
        failure: dict[str, object] = {
            "status": "BLOCKED_SAFELY",
            "error_type": (
                "LinuxSystemdError"
                if isinstance(exc, LinuxSystemdError)
                else "OSError"
            ),
        }
        if args.command == "verify-installed" and isinstance(exc, LinuxSystemdError):
            failure["reason_code"] = _verify_installed_failure_reason_code(exc)
        _emit(failure)
        return 2
    return 0


_VERIFY_INSTALLED_REASON_BY_CODE = MappingProxyType(
    {
        verify_installed_units.__code__: _VERIFY_INSTALLED_UNITS,
        _host_regular_nonsymlink.__code__: _VERIFY_INSTALLED_METADATA,
        _installed_root_ancestors.__code__: _VERIFY_INSTALLED_METADATA,
        _installed_root_file.__code__: _VERIFY_INSTALLED_METADATA,
        _installed_root_link.__code__: _VERIFY_INSTALLED_METADATA,
        _installed_root_directory.__code__: _VERIFY_INSTALLED_METADATA,
        _parse_runtime_seal_receipt.__code__: _VERIFY_INSTALLED_SEAL_RECEIPT,
        _exact_tree_counts.__code__: _VERIFY_INSTALLED_TREE_COUNTS,
        verify_runtime_seal_installation.__code__: _VERIFY_INSTALLED_RUNTIME_DIRECT,
    }
)


if __name__ == "__main__":
    raise SystemExit(main())
