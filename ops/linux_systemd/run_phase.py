"""Run one autonomy phase without exposing child-process output to journald.

The systemd units call this small adapter instead of invoking the autonomy
service directly.  It keeps all child output private, emits only a fixed
sanitized summary, and optionally owns the bounded five-minute watchdog loop.
It does not read credentials or construct broker clients itself.
"""

from __future__ import annotations

import argparse
import json
import re
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Sequence

from alpaca_bot.linux_host_contract import LinuxHostContractError, require_linux_runtime_contract

_PHASES = ("premarket", "session", "session-end", "nightly", "weekly", "watchdog")
_SAFE_STATUS = re.compile(r"^[A-Z][A-Z0-9_.:-]{0,127}$")
_MAX_LOOP_SECONDS = 300
_TERMINATION_GRACE_SECONDS = 10
_PHASE_TIMEOUT_SECONDS = {
    "premarket": 1_800,
    "session": 27_000,
    "session-end": 1_800,
    "nightly": 7_200,
    "weekly": 7_200,
    "watchdog": 240,
}
_CHILD_ENV = {
    "PATH": "/usr/bin:/bin",
    "PYTHONDONTWRITEBYTECODE": "1",
    "PYTHONUNBUFFERED": "1",
    "PYTHONNOUSERSITE": "1",
}


def _absolute_existing_directory(value: str, name: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or not path.is_dir() or path.is_symlink():
        raise ValueError(f"{name} must be an existing absolute non-symlink directory")
    return path.resolve(strict=True)


def _sanitized_summary(phase: str, *, exit_code: int, timed_out: bool) -> dict[str, object]:
    """Return fixed fields only; child stdout/stderr never reaches journald."""
    return {
        "event": "AAB4_SYSTEMD_PHASE_COMPLETED",
        "phase": phase,
        "exit_code": exit_code,
        "status": "TIMEOUT" if timed_out else "OUTPUT_REDACTED",
        "child_output": "REDACTED",
    }


def _terminate_process_group(process: subprocess.Popen[bytes]) -> None:
    if os.name != "posix":
        process.kill()
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=_TERMINATION_GRACE_SECONDS)
        return
    except (ProcessLookupError, subprocess.TimeoutExpired):
        pass
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=_TERMINATION_GRACE_SECONDS)


def run_once(*, repository_root: Path, state_root: Path, phase: str) -> int:
    try:
        require_linux_runtime_contract(
            state_root,
            repository_root=repository_root,
            expected_unit=f"aab4-{phase}.service",
        )
    except LinuxHostContractError:
        print(
            json.dumps(
                {
                    "event": "AAB4_SYSTEMD_PHASE_BLOCKED",
                    "phase": phase,
                    "reason": "LINUX_HOST_CONTRACT_UNVERIFIED",
                    "child_output": "NOT_STARTED",
                },
                sort_keys=True,
            ),
            flush=True,
        )
        return 2
    process = subprocess.Popen(
        [
            sys.executable,
            "-I",
            "-S",
            "-B",
            str(repository_root / "ops" / "linux_systemd" / "isolated_phase.py"),
            "--repository-root",
            str(repository_root),
            "--state-root",
            str(state_root),
            "--phase",
            phase,
            "--autonomy-phase",
        ],
        cwd=repository_root,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        env=_CHILD_ENV,
    )
    timed_out = False
    try:
        exit_code = process.wait(timeout=_PHASE_TIMEOUT_SECONDS[phase])
    except subprocess.TimeoutExpired:
        timed_out = True
        _terminate_process_group(process)
        exit_code = 124
    print(
        json.dumps(
            _sanitized_summary(phase, exit_code=int(exit_code), timed_out=timed_out),
            sort_keys=True,
        ),
        flush=True,
    )
    return int(exit_code)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="systemd-safe autonomy phase runner")
    parser.add_argument("--repository-root", required=True)
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--phase", choices=_PHASES, required=True)
    parser.add_argument("--loop-seconds", type=int, default=0)
    args = parser.parse_args(argv)
    try:
        repository_root = _absolute_existing_directory(args.repository_root, "repository_root")
        state_root = _absolute_existing_directory(args.state_root, "state_root")
        if args.loop_seconds not in {0, _MAX_LOOP_SECONDS}:
            raise ValueError("loop_seconds must be zero or the fixed 300-second watchdog interval")
        if args.loop_seconds and args.phase != "watchdog":
            raise ValueError("only watchdog may run in the long-running loop")
    except ValueError as exc:
        print(
            json.dumps(
                {
                    "event": "AAB4_SYSTEMD_RUNNER_BLOCKED",
                    "reason": type(exc).__name__,
                    "child_output": "NOT_STARTED",
                },
                sort_keys=True,
            ),
            flush=True,
        )
        return 2

    if args.loop_seconds == 0:
        return run_once(repository_root=repository_root, state_root=state_root, phase=args.phase)

    # A non-zero phase failure remains visible to systemd, but the next bounded
    # watchdog pass is retained only while this long-running service is healthy.
    while True:
        exit_code = run_once(repository_root=repository_root, state_root=state_root, phase=args.phase)
        if exit_code != 0:
            return exit_code
        time.sleep(_MAX_LOOP_SECONDS)


if __name__ == "__main__":
    raise SystemExit(main())
