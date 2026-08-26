"""Stdlib-only first process for an AAB4 systemd invocation.

This file deliberately imports no ``alpaca_bot`` code.  systemd's native
``sha256sum --strict --status`` condition has already checked the root-owned
runtime image manifest before Python starts; this launcher rechecks the bound
receipt shape and then execs the phase adapter with isolated Python flags.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def _verify_bound_receipt(repository: Path) -> None:
    receipt = repository / ".aab4-linux-installation.json"
    metadata = receipt.stat(follow_symlinks=False)
    if not receipt.is_file() or receipt.is_symlink() or metadata.st_uid != 0 or metadata.st_mode & 0o022:
        raise RuntimeError("bound receipt is not root-owned immutable input")
    document = json.loads(receipt.read_text(encoding="utf-8"))
    claimed = document.pop("content_sha256", None)
    if not isinstance(claimed, str) or hashlib.sha256(_canonical(document)).hexdigest() != claimed:
        raise RuntimeError("bound receipt digest differs")
    if document.get("receipt_type") != "AAB4_LINUX_SYSTEMD_INSTALLATION_V1":
        raise RuntimeError("bound receipt type differs")


def main() -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--repository-root", required=True)
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--phase", required=True)
    parser.add_argument("--loop-seconds", default="0")
    args = parser.parse_args()
    repository = Path(args.repository_root)
    if not repository.is_absolute() or repository.is_symlink():
        raise RuntimeError("repository path differs")
    _verify_bound_receipt(repository)
    phase_runner = repository / "ops" / "linux_systemd" / "isolated_phase.py"
    if not phase_runner.is_file() or phase_runner.is_symlink():
        raise RuntimeError("isolated phase entrypoint differs")
    os.execve(
        sys.executable,
        [
            sys.executable,
            "-I",
            "-S",
            "-B",
            str(phase_runner),
            "--repository-root",
            str(repository),
            "--state-root",
            args.state_root,
            "--phase",
            args.phase,
            "--loop-seconds",
            args.loop_seconds,
        ],
        {"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1", "PYTHONNOUSERSITE": "1"},
    )
    return 127


if __name__ == "__main__":
    raise SystemExit(main())
