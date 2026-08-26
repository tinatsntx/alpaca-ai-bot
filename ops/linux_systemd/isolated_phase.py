"""Second isolated entrypoint; verifies receipt before any application import."""

from __future__ import annotations

import argparse
import hashlib
import importlib.abc
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import ModuleType
from importlib.machinery import ModuleSpec
from collections.abc import Sequence


_SEAL_FIELDS = (
    "schema", "installation_receipt_sha256", "runtime_sealer_sha256",
    "runtime_seal_program_sha256", "runtime_verify_program_sha256",
    "runtime_verify_source_sha256", "source_manifest_sha256",
    "runtime_manifest_sha256", "runtime_manifest_count", "source_manifest_count",
    "dependency_file_count", "dependency_directory_count", "stdlib_file_count",
    "stdlib_directory_count", "native_file_count", "native_graph_sha256",
    "native_graph_count", "loader_input_count", "loader_config_file_count",
    "loader_config_directory_count", "repository_python_count",
    "package_file_count", "package_directory_count", "linux_file_count",
    "linux_directory_count", "artifact_file_count", "artifact_directory_count",
    "source_root", "venv_interpreter_path", "interpreter_path",
    "pyvenv_config_path", "stdlib_root", "dependency_root", "loader_config_root",
)


class _ExactSourceFinder(importlib.abc.MetaPathFinder):
    def __init__(self, modules: dict[str, tuple[Path, bool]]) -> None:
        self._modules = modules

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> ModuleSpec | None:
        del path, target
        entry = self._modules.get(fullname)
        if entry is None:
            return None
        source, is_package = entry
        locations = [str(source.parent)] if is_package else None
        return importlib.util.spec_from_file_location(
            fullname,
            source,
            submodule_search_locations=locations,
        )


def _source_modules(repository: Path, document: dict[str, object]) -> dict[str, tuple[Path, bool]]:
    inventory = document.get("source_inventory")
    if not isinstance(inventory, dict) or not isinstance(inventory.get("files"), list):
        raise RuntimeError("bound source inventory differs")
    modules: dict[str, tuple[Path, bool]] = {}
    for entry in inventory["files"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            raise RuntimeError("bound source inventory entry differs")
        relative = Path(entry["path"])
        parts = relative.parts
        if not parts or parts[0] != "alpaca_bot" or relative.suffix != ".py":
            continue
        if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts[:-1]):
            raise RuntimeError("bound package source name differs")
        if relative.name == "__init__.py":
            module_parts = parts[:-1]
            is_package = True
        else:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.py", relative.name):
                raise RuntimeError("bound module source name differs")
            module_parts = (*parts[:-1], relative.stem)
            is_package = False
        name = ".".join(module_parts)
        source = repository / relative
        if name in modules or not source.is_file() or source.is_symlink():
            raise RuntimeError("bound module source identity differs")
        modules[name] = (source, is_package)
    if "alpaca_bot" not in modules:
        raise RuntimeError("bound application package is absent")
    return modules


def _final_seal_values(repository: Path, installation_payload: bytes) -> dict[str, str]:
    receipt = repository / ".aab4-runtime-seal.receipt"
    metadata = receipt.stat(follow_symlinks=False)
    if (
        not receipt.is_file()
        or receipt.is_symlink()
        or metadata.st_uid != 0
        or metadata.st_gid != 0
        or metadata.st_nlink != 1
        or metadata.st_mode & 0o7777 != 0o444
    ):
        raise RuntimeError("bound final runtime seal differs")
    lines = receipt.read_bytes().splitlines(keepends=True)
    if len(lines) != len(_SEAL_FIELDS) + 1 or any(not line.endswith(b"\n") for line in lines):
        raise RuntimeError("bound final runtime seal shape differs")
    values: dict[str, str] = {}
    for expected, raw in zip(_SEAL_FIELDS, lines[:-1], strict=True):
        try:
            line = raw.decode("ascii").removesuffix("\n")
        except UnicodeDecodeError as exc:
            raise RuntimeError("bound final runtime seal encoding differs") from exc
        key, separator, value = line.partition("=")
        if separator != "=" or key != expected or not value or any(char in value for char in " =\r\n"):
            raise RuntimeError("bound final runtime seal field differs")
        values[key] = value
    final_key, separator, claimed = lines[-1].decode("ascii").removesuffix("\n").partition("=")
    if (
        final_key != "content_sha256"
        or separator != "="
        or hashlib.sha256(b"".join(lines[:-1])).hexdigest() != claimed
    ):
        raise RuntimeError("bound final runtime seal digest differs")
    if values["installation_receipt_sha256"] != hashlib.sha256(installation_payload).hexdigest():
        raise RuntimeError("bound final runtime seal installation identity differs")
    return values


def _verify(repository: Path) -> dict[str, object]:
    receipt = repository / ".aab4-linux-installation.json"
    metadata = receipt.stat(follow_symlinks=False)
    if not receipt.is_file() or receipt.is_symlink() or metadata.st_uid != 0 or metadata.st_mode & 0o022:
        raise RuntimeError("bound receipt differs")
    installation_payload = receipt.read_bytes()
    document = json.loads(installation_payload.decode("utf-8"))
    claimed = document.pop("content_sha256", None)
    payload = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    if not isinstance(claimed, str) or hashlib.sha256(payload).hexdigest() != claimed:
        raise RuntimeError("bound receipt digest differs")
    final_seal = _final_seal_values(repository, installation_payload)
    dependency = final_seal.get("dependency_root")
    expected = re.compile(
        rf"^{re.escape(str(repository))}/\.venv/lib/python[0-9]+\.[0-9]+/site-packages$"
    )
    if not isinstance(dependency, str) or not expected.fullmatch(dependency):
        raise RuntimeError("receipt dependency path differs")
    dependency_path = Path(dependency)
    metadata = dependency_path.stat(follow_symlinks=False)
    if dependency_path.is_symlink() or not dependency_path.is_dir() or metadata.st_mode & 0o022:
        raise RuntimeError("dependency image differs")
    for forbidden in ("sitecustomize.py", "usercustomize.py"):
        if (dependency_path / forbidden).exists():
            raise RuntimeError("dependency startup hook differs")
    stdlib = Path(final_seal.get("stdlib_root", ""))
    dynload = stdlib / "lib-dynload"
    if (
        final_seal.get("schema") != "AAB4_RUNTIME_SEAL_V1"
        or final_seal.get("source_root") != str(repository)
        or final_seal.get("interpreter_path") != str(Path(sys.executable).resolve(strict=True))
        or document.get("stdlib_root") != str(stdlib)
        or document.get("dependency_site_packages") != str(dependency_path)
        or not stdlib.is_dir()
        or stdlib.is_symlink()
        or not dynload.is_dir()
        or dynload.is_symlink()
    ):
        raise RuntimeError("final sealed import roots differ")
    # Replace, rather than extend, ambient search paths.  -S prevents .pth/site
    # processing; the custom finder below is the sole application source path.
    sys.path[:] = [str(stdlib), str(dynload), str(dependency_path)]
    sys.meta_path.insert(0, _ExactSourceFinder(_source_modules(repository, document)))
    return document


def _load_exact_module(name: str, path: Path) -> ModuleType:
    if not path.is_file() or path.is_symlink():
        raise RuntimeError("sealed exact module differs")
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError("sealed exact module cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def main() -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--repository-root", required=True)
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--phase", required=True)
    parser.add_argument("--loop-seconds", default="0")
    parser.add_argument("--autonomy-phase", action="store_true")
    args = parser.parse_args()
    repository = Path(args.repository_root)
    _verify(repository)
    if args.phase == "ci-probe":
        import alpaca  # noqa: F401 - representative sealed third-party dependency
        import websockets  # noqa: F401 - representative native/network stack import only
        from alpaca_bot.domain import RunMode

        return 0 if RunMode.OFFLINE.value == "offline" else 2
    if args.phase == "bootstrap":
        from alpaca_bot.autonomy_service import main as autonomy_main

        return autonomy_main([
            "--state-root", args.state_root, "acknowledge-bootstrap",
            "--acknowledgement", "ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS",
            "--credential-rotation-confirmed", "--private-credentials-present",
        ])
    if args.autonomy_phase:
        from alpaca_bot.autonomy_service import main as autonomy_main

        return autonomy_main(["--state-root", args.state_root, "run-phase", "--phase", args.phase])
    runner = _load_exact_module(
        "_aab4_sealed_run_phase",
        repository / "ops" / "linux_systemd" / "run_phase.py",
    )
    runner_main = runner.main

    return runner_main([
        "--repository-root", str(repository), "--state-root", args.state_root,
        "--phase", args.phase, "--loop-seconds", args.loop_seconds,
    ])


if __name__ == "__main__":
    raise SystemExit(main())
