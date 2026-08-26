"""Fail-closed host proof for the fixed Render paper-only worker.

The Render worker is intentionally a separate Linux host profile from the
systemd installation.  This module proves the current container, immutable
source image, persistent state mount, and external credential-file boundary
before the autonomy service can construct its controller or broker workflow.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
from collections.abc import Mapping
from pathlib import Path, PurePath

from .linux_host_contract import LinuxSourceClosureError, linux_source_paths


RENDER_REPOSITORY_ROOT = Path("/opt/aab4")
RENDER_DISK_ROOT = Path("/var/lib/aab4")
RENDER_STATE_ROOT = RENDER_DISK_ROOT / "private"
RENDER_SECRET_PATH = Path("/etc/secrets/paper.env")
RENDER_IMAGE_MARKER = Path("/etc/aab4-render-image")
RENDER_SERVICE_NAME = "alpaca-paper-worker"
RENDER_REPOSITORY_SLUG = "tinatsntx/alpaca-ai-bot"
RENDER_WORKER_UID = 10001
RENDER_WORKER_GID = 10001
RENDER_DISK_GROUP_ID = 1000
RENDER_SECRET_GROUP_ID = 1000
RENDER_CAPABILITY_BOUNDING_SET = "00000000000400cb"
_SHA40_RE = re.compile(r"[0-9a-f]{40}")
_CUTOVER_EPOCH_RE = re.compile(r"[0-9a-f]{32}")
_RENDER_ID_RE = re.compile(r"[a-z0-9][a-z0-9-]{5,127}")
_ENV_KEY_RE = re.compile(r"[A-Z][A-Z0-9_]{0,127}")
_MAX_SECRET_BYTES = 64 * 1024
_MAX_DEPENDENCY_MANIFEST_BYTES = 16 * 1024 * 1024
_DEPENDENCY_MANIFEST = RENDER_REPOSITORY_ROOT / ".aab4-render-dependencies.json"
_RENDER_IMAGE_MARKER_BYTES = b"AAB4_RENDER_BACKGROUND_WORKER_IMAGE_V1\n"
_REQUIRED_RENDER_BOUND_PATHS = frozenset(
    {
        ".dockerignore",
        "Dockerfile.render",
        "render.yaml",
        "requirements-render.lock",
        "docs/RENDER_BACKGROUND_WORKER_MIGRATION.md",
        "alpaca_bot/render_host_contract.py",
        "alpaca_bot/render_worker.py",
        "ops/render_worker/isolated_launcher.py",
        "tests/test_render_deployment.py",
        "tools/build_render_dependency_manifest.py",
    }
)
_FORBIDDEN_ENVIRONMENT = frozenset(
    {
        "AAB4_CI_OFFLINE",
        "ALPACA_API_BASE_URL",
        "ALPACA_API_KEY",
        "ALPACA_SECRET_KEY",
        "ALL_PROXY",
        "GCONV_PATH",
        "GLIBC_TUNABLES",
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "LD_AUDIT",
        "LD_DEBUG",
        "LD_LIBRARY_PATH",
        "LD_PRELOAD",
        "LOCPATH",
        "NO_PROXY",
        "PYTHONHOME",
        "PYTHONINSPECT",
        "PYTHONPATH",
        "PYTHONSTARTUP",
        "PYTHONWARNINGS",
        "SSLKEYLOGFILE",
        "all_proxy",
        "https_proxy",
        "http_proxy",
        "no_proxy",
    }
)


class RenderHostContractError(RuntimeError):
    """The current process cannot prove the fixed Render worker boundary."""


def is_render_background_worker(environ: Mapping[str, str] | None = None) -> bool:
    """Detect Render even if a child removes mutable environment metadata."""

    selected = os.environ if environ is None else environ
    if selected.get("RENDER") == "true":
        return True
    try:
        metadata = RENDER_IMAGE_MARKER.lstat()
        raw = RENDER_IMAGE_MARKER.read_bytes()
    except OSError:
        return False
    return bool(
        not stat.S_ISLNK(metadata.st_mode)
        and stat.S_ISREG(metadata.st_mode)
        and metadata.st_uid == 0
        and metadata.st_gid == 0
        and stat.S_IMODE(metadata.st_mode) == 0o444
        and raw == _RENDER_IMAGE_MARKER_BYTES
    )


def _require_render_image_marker() -> None:
    marker = RENDER_IMAGE_MARKER
    try:
        metadata = marker.lstat()
        raw = marker.read_bytes()
    except OSError as exc:
        raise RenderHostContractError("Render immutable image marker is absent") from exc
    if (
        stat.S_ISLNK(metadata.st_mode)
        or not stat.S_ISREG(metadata.st_mode)
        or metadata.st_uid != 0
        or metadata.st_gid != 0
        or stat.S_IMODE(metadata.st_mode) != 0o444
        or raw != _RENDER_IMAGE_MARKER_BYTES
    ):
        raise RenderHostContractError("Render immutable image marker differs")


def validate_render_environment(environ: Mapping[str, str]) -> None:
    """Validate identity fields without reading credentials or source state."""

    expected = {
        "RENDER": "true",
        "RENDER_SERVICE_TYPE": "worker",
        "RENDER_SERVICE_NAME": RENDER_SERVICE_NAME,
        "RENDER_GIT_REPO_SLUG": RENDER_REPOSITORY_SLUG,
        "RENDER_GIT_BRANCH": "main",
        "IS_PULL_REQUEST": "false",
    }
    if any(environ.get(key) != value for key, value in expected.items()):
        raise RenderHostContractError("Render worker identity differs")
    if any(
        environ.get(key, "") != ""
        for key in ("RENDER_EXTERNAL_URL", "RENDER_EXTERNAL_HOSTNAME")
    ):
        raise RenderHostContractError("Render worker unexpectedly has a public endpoint")
    if any(key in environ for key in _FORBIDDEN_ENVIRONMENT):
        raise RenderHostContractError("Render worker environment contains a forbidden override")
    if _SHA40_RE.fullmatch(environ.get("RENDER_GIT_COMMIT", "")) is None:
        raise RenderHostContractError("Render commit identity differs")
    if _CUTOVER_EPOCH_RE.fullmatch(environ.get("AAB4_RENDER_CUTOVER_EPOCH", "")) is None:
        raise RenderHostContractError("Render cutover epoch differs")
    for key in ("RENDER_SERVICE_ID", "RENDER_INSTANCE_ID"):
        if _RENDER_ID_RE.fullmatch(environ.get(key, "")) is None:
            raise RenderHostContractError("Render service identity differs")


def _status_fields(status_text: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    for raw in status_text.splitlines():
        key, separator, value = raw.partition(":")
        if separator:
            fields[key] = value.strip()
    return fields


def validate_render_process_status(
    status_text: str,
    *,
    effective_uid: int,
    effective_gid: int,
    supplementary_groups: tuple[int, ...],
) -> None:
    """Prove the unprivileged process and its deliberately tiny group set."""

    fields = _status_fields(status_text)
    if (
        effective_uid != RENDER_WORKER_UID
        or effective_gid != RENDER_WORKER_GID
        or fields.get("Umask") != "0077"
    ):
        raise RenderHostContractError("Render worker privilege or umask differs")
    uid_values = fields.get("Uid", "").split()
    gid_values = fields.get("Gid", "").split()
    if uid_values != [str(effective_uid)] * 4 or gid_values != [str(effective_gid)] * 4:
        raise RenderHostContractError("Render worker process credentials differ")
    if (
        fields.get("NoNewPrivs") != "1"
        or fields.get("CapBnd") != RENDER_CAPABILITY_BOUNDING_SET
        or any(
            fields.get(name) != "0000000000000000"
            for name in ("CapInh", "CapPrm", "CapEff", "CapAmb")
        )
    ):
        raise RenderHostContractError("Render worker capability boundary differs")
    if set(supplementary_groups).union({effective_gid}) != {
        effective_gid,
        RENDER_SECRET_GROUP_ID,
    }:
        raise RenderHostContractError("Render worker supplementary groups differ")


def _decode_mount_path(value: str) -> str:
    return (
        value.replace(r"\040", " ")
        .replace(r"\011", "\t")
        .replace(r"\012", "\n")
        .replace(r"\134", "\\")
    )


def validate_render_state_mount(mountinfo_text: str, disk_root: PurePath) -> None:
    """Require one exact read-write mount for the persistent disk root."""

    matches: list[list[str]] = []
    for raw in mountinfo_text.splitlines():
        fields = raw.split()
        if len(fields) >= 10 and _decode_mount_path(fields[4]) == str(disk_root):
            matches.append(fields)
    if len(matches) != 1 or "rw" not in matches[0][5].split(","):
        raise RenderHostContractError("Render persistent state mount differs")


def _require_render_disk_metadata(metadata: os.stat_result) -> None:
    """Require Render's exact platform-owned disk metadata."""

    if (
        not stat.S_ISDIR(metadata.st_mode)
        or stat.S_ISLNK(metadata.st_mode)
        or metadata.st_uid != 0
        or metadata.st_gid != RENDER_DISK_GROUP_ID
        or stat.S_IMODE(metadata.st_mode) != 0o2775
    ):
        raise RenderHostContractError("Render persistent disk ownership or mode differs")


def _require_render_disk_root(disk_root: Path = RENDER_DISK_ROOT) -> os.stat_result:
    """Prove Render's fixed platform-owned, group-writable disk mount root."""

    if disk_root != RENDER_DISK_ROOT:
        raise RenderHostContractError("Render disk root differs")
    try:
        metadata = disk_root.lstat()
    except OSError as exc:
        raise RenderHostContractError("Render persistent disk root is unavailable") from exc
    _require_render_disk_metadata(metadata)
    return metadata


def prepare_render_state_root(state_root: Path = RENDER_STATE_ROOT) -> None:
    """Create the private worker-owned state child inside Render's disk mount."""

    if state_root != RENDER_STATE_ROOT:
        raise RenderHostContractError("Render state root differs")
    disk_metadata = _require_render_disk_root(state_root.parent)
    effective_uid = int(getattr(os, "geteuid")())
    effective_gid = int(getattr(os, "getegid")())
    open_flags = (
        os.O_RDONLY
        | int(getattr(os, "O_DIRECTORY", 0))
        | int(getattr(os, "O_NOFOLLOW", 0))
        | int(getattr(os, "O_CLOEXEC", 0))
    )
    try:
        disk_fd = os.open(state_root.parent, open_flags)
    except OSError as exc:
        raise RenderHostContractError("Render persistent disk root is unavailable") from exc
    created = False
    try:
        try:
            opened_disk_metadata = os.fstat(disk_fd)
            _require_render_disk_metadata(opened_disk_metadata)
        except OSError as exc:
            raise RenderHostContractError(
                "Render persistent disk root is unavailable"
            ) from exc
        if (
            opened_disk_metadata.st_dev != disk_metadata.st_dev
            or opened_disk_metadata.st_ino != disk_metadata.st_ino
        ):
            raise RenderHostContractError("Render persistent disk identity changed")
        try:
            os.mkdir(state_root.name, mode=0o700, dir_fd=disk_fd)
            created = True
        except FileExistsError:
            pass
        try:
            state_fd = os.open(state_root.name, open_flags, dir_fd=disk_fd)
        except OSError as exc:
            raise RenderHostContractError("Render private state root is unavailable") from exc
        try:
            metadata = os.fstat(state_fd)
            if (
                not stat.S_ISDIR(metadata.st_mode)
                or stat.S_ISLNK(metadata.st_mode)
                or metadata.st_uid != effective_uid
                or (
                    metadata.st_gid != effective_gid
                    and not (created and metadata.st_gid == RENDER_DISK_GROUP_ID)
                )
                or (not created and stat.S_IMODE(metadata.st_mode) != 0o700)
            ):
                raise RenderHostContractError("Render state root is unsafe")
            try:
                if created and metadata.st_gid != effective_gid:
                    getattr(os, "fchown")(state_fd, effective_uid, effective_gid)
                if created:
                    getattr(os, "fchmod")(state_fd, 0o700)
                metadata = os.fstat(state_fd)
            except OSError as exc:
                raise RenderHostContractError(
                    "Render private state ownership could not be fixed"
                ) from exc
            if (
                not stat.S_ISDIR(metadata.st_mode)
                or stat.S_ISLNK(metadata.st_mode)
                or metadata.st_uid != effective_uid
                or metadata.st_gid != effective_gid
                or stat.S_IMODE(metadata.st_mode) != 0o700
            ):
                raise RenderHostContractError(
                    "Render private state ownership or mode differs"
                )
        finally:
            os.close(state_fd)
    except OSError as exc:
        raise RenderHostContractError("Render private state root is unavailable") from exc
    finally:
        os.close(disk_fd)


def _require_root_owned_readonly(path: Path, *, directory: bool) -> None:
    try:
        metadata = path.lstat()
    except (OSError, RuntimeError) as exc:
        raise RenderHostContractError("Render source image is incomplete") from exc
    expected_type = stat.S_ISDIR if directory else stat.S_ISREG
    if (
        stat.S_ISLNK(metadata.st_mode)
        or not expected_type(metadata.st_mode)
        or metadata.st_uid != 0
        or stat.S_IMODE(metadata.st_mode) & 0o022
    ):
        raise RenderHostContractError("Render source ownership or mode differs")


def _require_source_image(repository_root: Path) -> None:
    _require_root_owned_readonly(repository_root, directory=True)
    try:
        paths = linux_source_paths(repository_root)
    except LinuxSourceClosureError as exc:
        raise RenderHostContractError("Render sealed source closure differs") from exc
    relatives = {path.relative_to(repository_root).as_posix() for path in paths}
    if not _REQUIRED_RENDER_BOUND_PATHS.issubset(relatives):
        raise RenderHostContractError("Render deployment closure is not sealed")
    for path in paths:
        _require_root_owned_readonly(path, directory=False)
        current = path.parent
        while current != repository_root:
            _require_root_owned_readonly(current, directory=True)
            current = current.parent


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")


def _require_dependency_image(
    *,
    manifest_path: Path = _DEPENDENCY_MANIFEST,
    site_packages_root: Path = Path("/usr/local/lib/python3.12/site-packages"),
    executable_path: Path | None = None,
    expected_python_version: str = "3.12.11",
) -> None:
    """Rehash the exact wheel-installed image before any secret-file read."""

    try:
        manifest_metadata = manifest_path.lstat()
        raw_manifest = manifest_path.read_bytes()
        document = json.loads(raw_manifest.decode("ascii"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RenderHostContractError("Render dependency manifest is unavailable") from exc
    if (
        manifest_path.is_symlink()
        or not manifest_path.is_file()
        or manifest_metadata.st_uid != 0
        or manifest_metadata.st_gid != 0
        or manifest_metadata.st_nlink != 1
        or manifest_metadata.st_mode & 0o7777 != 0o444
        or not 1 <= len(raw_manifest) <= _MAX_DEPENDENCY_MANIFEST_BYTES
        or not isinstance(document, dict)
        or set(document)
        != {
            "content_sha256",
            "file_count",
            "files",
            "interpreter_length_bytes",
            "interpreter_path",
            "interpreter_sha256",
            "manifest_type",
            "python_version",
            "schema_version",
            "site_packages_root",
        }
    ):
        raise RenderHostContractError("Render dependency manifest shape differs")
    claimed = document.get("content_sha256")
    material = {key: value for key, value in document.items() if key != "content_sha256"}
    root = site_packages_root.resolve(strict=True)
    executable = Path(sys.executable if executable_path is None else executable_path).resolve(
        strict=True
    )
    if (
        not isinstance(claimed, str)
        or re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(_canonical(material)).hexdigest() != claimed
        or document.get("schema_version") != 1
        or document.get("manifest_type") != "AAB4_RENDER_DEPENDENCY_IMAGE_V1"
        or document.get("python_version") != expected_python_version
        or document.get("site_packages_root") != str(root)
        or document.get("interpreter_path") != str(executable)
    ):
        raise RenderHostContractError("Render dependency manifest identity differs")
    rows = document.get("files")
    if not isinstance(rows, list) or document.get("file_count") != len(rows) or not rows:
        raise RenderHostContractError("Render dependency inventory differs")
    expected: dict[str, tuple[int, str]] = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"length_bytes", "path", "sha256"}:
            raise RenderHostContractError("Render dependency inventory row differs")
        relative = row.get("path")
        length = row.get("length_bytes")
        digest = row.get("sha256")
        if (
            not isinstance(relative, str)
            or not relative
            or PurePath(relative).is_absolute()
            or "\\" in relative
            or any(part in {"", ".", "..", "__pycache__"} for part in relative.split("/"))
            or not isinstance(length, int)
            or isinstance(length, bool)
            or length < 0
            or not isinstance(digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or relative in expected
        ):
            raise RenderHostContractError("Render dependency inventory row differs")
        expected[relative] = (length, digest)
    if list(expected) != sorted(expected):
        raise RenderHostContractError("Render dependency inventory ordering differs")
    observed: set[str] = set()
    for path in sorted(root.rglob("*")):
        metadata = path.lstat()
        if stat.S_ISLNK(metadata.st_mode) or metadata.st_uid != 0 or stat.S_IMODE(metadata.st_mode) & 0o022:
            raise RenderHostContractError("Render dependency image ownership differs")
        if not stat.S_ISREG(metadata.st_mode):
            continue
        relative = path.relative_to(root).as_posix()
        observed.add(relative)
        raw = path.read_bytes()
        if expected.get(relative) != (len(raw), hashlib.sha256(raw).hexdigest()):
            raise RenderHostContractError("Render dependency image bytes differ")
    if observed != set(expected):
        raise RenderHostContractError("Render dependency image topology differs")
    executable_raw = executable.read_bytes()
    if (
        document.get("interpreter_length_bytes") != len(executable_raw)
        or document.get("interpreter_sha256")
        != hashlib.sha256(executable_raw).hexdigest()
    ):
        raise RenderHostContractError("Render interpreter bytes differ")


def _validate_render_secret_projection(
    *,
    repository_link_metadata: os.stat_result,
    repository_link_target: str,
    secret_root_metadata: os.stat_result,
    secret_link_metadata: os.stat_result,
    secret_link_target: str,
    data_link_metadata: os.stat_result,
    data_link_target: str,
    data_directory_metadata: os.stat_result,
    target_metadata: os.stat_result,
    resolved_layout_exact: bool,
    readable: bool,
) -> None:
    """Validate Render's root-owned atomic secret-file projection."""

    relative_data_target = Path(data_link_target)
    if (
        not stat.S_ISLNK(repository_link_metadata.st_mode)
        or repository_link_metadata.st_uid != 0
        or repository_link_metadata.st_gid != 0
        or stat.S_IMODE(repository_link_metadata.st_mode) != 0o777
        or repository_link_target != str(RENDER_SECRET_PATH)
        or not stat.S_ISDIR(secret_root_metadata.st_mode)
        or stat.S_ISLNK(secret_root_metadata.st_mode)
        or secret_root_metadata.st_uid != 0
        or secret_root_metadata.st_gid != RENDER_SECRET_GROUP_ID
        or stat.S_IMODE(secret_root_metadata.st_mode) != 0o3777
        or not stat.S_ISLNK(secret_link_metadata.st_mode)
        or secret_link_metadata.st_uid != 0
        or secret_link_metadata.st_gid != RENDER_SECRET_GROUP_ID
        or stat.S_IMODE(secret_link_metadata.st_mode) != 0o777
        or secret_link_target != "..data/paper.env"
        or not stat.S_ISLNK(data_link_metadata.st_mode)
        or data_link_metadata.st_uid != 0
        or data_link_metadata.st_gid != RENDER_SECRET_GROUP_ID
        or stat.S_IMODE(data_link_metadata.st_mode) != 0o777
        or relative_data_target.is_absolute()
        or relative_data_target.name != data_link_target
        or data_link_target in {"", ".", ".."}
        or not stat.S_ISDIR(data_directory_metadata.st_mode)
        or stat.S_ISLNK(data_directory_metadata.st_mode)
        or data_directory_metadata.st_uid != 0
        or data_directory_metadata.st_gid != RENDER_SECRET_GROUP_ID
        or stat.S_IMODE(data_directory_metadata.st_mode) != 0o2755
        or not stat.S_ISREG(target_metadata.st_mode)
        or stat.S_ISLNK(target_metadata.st_mode)
        or target_metadata.st_uid != 0
        or target_metadata.st_gid != RENDER_SECRET_GROUP_ID
        or stat.S_IMODE(target_metadata.st_mode) != 0o640
        or target_metadata.st_nlink != 1
        or not resolved_layout_exact
        or not readable
    ):
        raise RenderHostContractError("Render secret-file ownership or access differs")


def _render_secret_layout_exact(
    secret_root: PurePath,
    resolved_data_directory: PurePath,
    resolved_secret: PurePath,
) -> bool:
    """Require the resolved credential to be the direct data-generation file."""

    return (
        resolved_data_directory.parent == secret_root
        and resolved_secret == resolved_data_directory / RENDER_SECRET_PATH.name
    )


def _require_secret_boundary(repository_root: Path) -> None:
    repository_link = repository_root / ".env"
    secret_root = RENDER_SECRET_PATH.parent
    data_link = secret_root / "..data"
    try:
        repository_link_metadata = repository_link.lstat()
        repository_link_target = os.readlink(repository_link)
        secret_root_metadata = secret_root.lstat()
        secret_link_metadata = RENDER_SECRET_PATH.lstat()
        secret_link_target = os.readlink(RENDER_SECRET_PATH)
        data_link_metadata = data_link.lstat()
        data_link_target = os.readlink(data_link)
        resolved_data_directory = data_link.resolve(strict=True)
        resolved_secret = RENDER_SECRET_PATH.resolve(strict=True)
        resolved_secret.relative_to(secret_root)
        projected_secret = resolved_data_directory / RENDER_SECRET_PATH.name
        target_metadata = projected_secret.lstat()
        data_directory_metadata = resolved_data_directory.lstat()
    except (OSError, RuntimeError) as exc:
        raise RenderHostContractError("Render secret-file boundary is unavailable") from exc
    except ValueError as exc:
        raise RenderHostContractError("Render secret-file projection escaped") from exc
    _validate_render_secret_projection(
        repository_link_metadata=repository_link_metadata,
        repository_link_target=repository_link_target,
        secret_root_metadata=secret_root_metadata,
        secret_link_metadata=secret_link_metadata,
        secret_link_target=secret_link_target,
        data_link_metadata=data_link_metadata,
        data_link_target=data_link_target,
        data_directory_metadata=data_directory_metadata,
        target_metadata=target_metadata,
        resolved_layout_exact=_render_secret_layout_exact(
            secret_root,
            resolved_data_directory,
            resolved_secret,
        ),
        readable=os.access(RENDER_SECRET_PATH, os.R_OK),
    )


def require_render_runtime_contract(
    state_root: Path,
    *,
    repository_root: Path = RENDER_REPOSITORY_ROOT,
    proc_root: Path = Path("/proc"),
    environ: Mapping[str, str] | None = None,
) -> dict[str, object]:
    """Prove the fixed Render host without reading the credential contents."""

    selected_environment = os.environ if environ is None else environ
    validate_render_environment(selected_environment)
    if os.name != "posix" or not (proc_root / "self" / "status").is_file():
        raise RenderHostContractError("Render worker requires Linux procfs")
    if repository_root != RENDER_REPOSITORY_ROOT or state_root != RENDER_STATE_ROOT:
        raise RenderHostContractError("Render fixed path identity differs")
    try:
        disk_metadata = _require_render_disk_root(state_root.parent)
        state_metadata = state_root.lstat()
        status_text = (proc_root / "self" / "status").read_text(encoding="utf-8")
        mountinfo_text = (proc_root / "self" / "mountinfo").read_text(encoding="utf-8")
    except OSError as exc:
        raise RenderHostContractError("Render host evidence is unavailable") from exc
    effective_uid = os.geteuid()
    effective_gid = os.getegid()
    validate_render_process_status(
        status_text,
        effective_uid=effective_uid,
        effective_gid=effective_gid,
        supplementary_groups=tuple(os.getgroups()),
    )
    if (
        not stat.S_ISDIR(state_metadata.st_mode)
        or stat.S_ISLNK(state_metadata.st_mode)
        or state_metadata.st_uid != effective_uid
        or state_metadata.st_gid != effective_gid
        or stat.S_IMODE(state_metadata.st_mode) != 0o700
    ):
        raise RenderHostContractError("Render state ownership or mode differs")
    if disk_metadata.st_nlink < 2:
        raise RenderHostContractError("Render persistent disk root topology differs")
    validate_render_state_mount(mountinfo_text, state_root.parent)
    _require_render_image_marker()
    _require_source_image(repository_root)
    _require_dependency_image()
    _require_secret_boundary(repository_root)
    executable = Path(sys.executable)
    try:
        executable_metadata = executable.resolve(strict=True).stat()
    except OSError as exc:
        raise RenderHostContractError("Render interpreter identity is unavailable") from exc
    if executable_metadata.st_uid != 0 or stat.S_IMODE(executable_metadata.st_mode) & 0o022:
        raise RenderHostContractError("Render interpreter ownership or mode differs")
    return {
        "status": "INSTALLED",
        "receipt_valid": True,
        "task_contract_valid": True,
        "private_acl_contract_valid": True,
        "private_acl_reason_code": "RENDER_HOST_CONTRACT_VALID",
        "platform": "RENDER_BACKGROUND_WORKER",
        "render_service_id_sha256": hashlib.sha256(
            selected_environment["RENDER_SERVICE_ID"].encode("utf-8")
        ).hexdigest(),
        "render_git_commit": selected_environment["RENDER_GIT_COMMIT"],
        "render_cutover_epoch_sha256": hashlib.sha256(
            selected_environment["AAB4_RENDER_CUTOVER_EPOCH"].encode("ascii")
        ).hexdigest(),
    }


def require_render_paper_secret_contents(path: Path = RENDER_SECRET_PATH) -> None:
    """Confirm bootstrap claims without returning or emitting any secret value."""

    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise RenderHostContractError("Render paper secret is unreadable") from exc
    if not 1 <= len(raw) <= _MAX_SECRET_BYTES:
        raise RenderHostContractError("Render paper secret size differs")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RenderHostContractError("Render paper secret encoding differs") from exc
    values: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if (
            separator != "="
            or _ENV_KEY_RE.fullmatch(key) is None
            or key in values
        ):
            raise RenderHostContractError("Render paper secret syntax differs")
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    if "ALPACA_API_BASE_URL" in values or values.get("AAB4_CREDENTIALS_ROTATED") != "true":
        raise RenderHostContractError("Render paper secret safety fields differ")
    for key in ("ALPACA_API_KEY", "ALPACA_SECRET_KEY"):
        value = values.get(key, "")
        if not value or value.startswith("<") or len(value) > 4096:
            raise RenderHostContractError("Render paper credentials are unavailable")


__all__ = [
    "RENDER_CAPABILITY_BOUNDING_SET",
    "RENDER_REPOSITORY_ROOT",
    "RENDER_IMAGE_MARKER",
    "RENDER_DISK_GROUP_ID",
    "RENDER_DISK_ROOT",
    "RENDER_SECRET_PATH",
    "RENDER_SERVICE_NAME",
    "RENDER_STATE_ROOT",
    "RENDER_WORKER_GID",
    "RENDER_WORKER_UID",
    "RenderHostContractError",
    "is_render_background_worker",
    "prepare_render_state_root",
    "require_render_paper_secret_contents",
    "require_render_runtime_contract",
    "validate_render_environment",
    "validate_render_process_status",
    "validate_render_state_mount",
]
