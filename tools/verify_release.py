#!/usr/bin/env python3
"""Run the repository verification battery and write a content-addressed receipt.

The battery is the exact "Required checks" contract from AGENTS.md, in the
documented order, followed by the extended orchestrator gates used in the
phase reports (repository preflight, lock consistency, pinned ruff, pinned
pyright, the offline test runner, the coverage gate, and a read-only
whitespace check).  Every check runs as a subprocess from the repository
root; each result records the exact argv, exit code, duration, output hash,
and a bounded output tail.

The tool is offline and read-only: it constructs no broker client, performs
no network access of its own, and its only Git commands are read-only
queries (`rev-parse`, `status --porcelain`, `diff --check`).  Receipts are
evidence written under the ignored runtime state root; they are not tracked
artifacts.  A receipt file is content-addressed and never overwritten with
differing bytes.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
from typing import TextIO

SCHEMA_VERSION = "verify-release-receipt-v1"
LATEST_POINTER_SCHEMA = "verify-release-latest-v1"
TOOL_VERSION = 2
OUTPUT_TAIL_LIMIT = 2000
DEFAULT_STATE_ROOT = Path("runtime")

UTC = timezone.utc

_STATUS_PASSED = "PASSED"
_STATUS_FAILED = "FAILED"
_STATUS_TIMEOUT = "TIMEOUT"
_STATUS_LAUNCH_ERROR = "LAUNCH_ERROR"


class VerifyReleaseError(RuntimeError):
    pass


@dataclass(frozen=True)
class Check:
    check_id: str
    argv: tuple[str, ...]
    contract: bool
    timeout_seconds: int
    env_extra: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    argv: tuple[str, ...]
    contract: bool
    timeout_seconds: int
    status: str
    exit_code: int | None
    duration_seconds: float
    output_sha256: str
    output_tail: str


Runner = Callable[[Check, Path], CheckResult]
Clock = Callable[[], datetime]
GitProbe = Callable[[Path], dict[str, object]]


def default_checks(python: str = sys.executable) -> tuple[Check, ...]:
    """Return the fixed battery in its documented, significant order."""
    return (
        # AGENTS.md "Required checks", in documented order.
        Check(
            "unittest-discover",
            (python, "-m", "unittest", "discover", "-s", "tests", "-v"),
            contract=True,
            timeout_seconds=3600,
        ),
        Check(
            "unittest-connection-sentiment",
            (
                python,
                "-m",
                "unittest",
                "test_connection.py",
                "test_x_sentiment.py",
                "-v",
            ),
            contract=True,
            timeout_seconds=600,
        ),
        Check(
            "static-guard",
            (python, "-m", "alpaca_bot.static_guard"),
            contract=True,
            timeout_seconds=900,
        ),
        Check(
            "replay-determinism",
            (
                python,
                "-m",
                "alpaca_bot.cli",
                "replay",
                "--fixture",
                "tests/fixtures/replay_session.json",
                "--verify-determinism",
            ),
            contract=True,
            timeout_seconds=900,
        ),
        Check(
            "compileall",
            (python, "-m", "compileall", "-q", "alpaca_bot", "tests"),
            contract=True,
            timeout_seconds=600,
        ),
        Check(
            "pip-check",
            (python, "-m", "pip", "check"),
            contract=True,
            timeout_seconds=600,
        ),
        # Extended orchestrator gates from the phase reports.
        Check(
            "repository-preflight",
            (python, "tools/repository_preflight.py", "--root", ".", "--json"),
            contract=False,
            timeout_seconds=900,
        ),
        Check(
            "lock-consistency",
            (python, "tools/check_lock_consistency.py", "--root", "."),
            contract=False,
            timeout_seconds=300,
        ),
        Check(
            "ruff",
            (python, "-m", "ruff", "check", "alpaca_bot", "tests", "tools"),
            contract=False,
            timeout_seconds=900,
        ),
        Check(
            "pyright",
            (python, "-m", "pyright"),
            contract=False,
            timeout_seconds=1800,
        ),
        Check(
            "offline-test-runner",
            (python, "tools/offline_test_runner.py"),
            contract=False,
            timeout_seconds=2700,
            env_extra=(("AAB4_CI_OFFLINE", "true"),),
        ),
        Check(
            "coverage-gate",
            (python, "tools/coverage_gate.py"),
            contract=False,
            timeout_seconds=3600,
        ),
        Check(
            "git-diff-check",
            ("git", "diff", "--check"),
            contract=False,
            timeout_seconds=120,
        ),
    )


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise VerifyReleaseError("receipt timestamps must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _canonical(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def run_check(check: Check, root: Path) -> CheckResult:
    """Execute one check as a subprocess and capture its sealed result."""
    started = time.monotonic()
    environment = os.environ.copy()
    environment.update(dict(check.env_extra))
    try:
        completed = subprocess.run(
            list(check.argv),
            cwd=root,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=check.timeout_seconds,
            check=False,
        )
        output = completed.stdout
        if completed.stderr:
            output += b"\n[stderr]\n" + completed.stderr
        status = _STATUS_PASSED if completed.returncode == 0 else _STATUS_FAILED
        exit_code: int | None = completed.returncode
    except subprocess.TimeoutExpired as exc:
        parts = [
            chunk for chunk in (exc.stdout, exc.stderr) if isinstance(chunk, bytes)
        ]
        output = b"\n".join(parts) + b"\n[timeout]"
        status = _STATUS_TIMEOUT
        exit_code = None
    except OSError as exc:
        output = f"[launch error] {exc}".encode("utf-8", errors="replace")
        status = _STATUS_LAUNCH_ERROR
        exit_code = None
    return CheckResult(
        check_id=check.check_id,
        argv=check.argv,
        contract=check.contract,
        timeout_seconds=check.timeout_seconds,
        status=status,
        exit_code=exit_code,
        duration_seconds=round(time.monotonic() - started, 3),
        output_sha256=hashlib.sha256(output).hexdigest(),
        output_tail=output.decode("utf-8", errors="replace")[-OUTPUT_TAIL_LIMIT:],
    )


def _git_evidence(root: Path) -> dict[str, object]:
    """Read-only Git context for the receipt; never mutates Git state."""
    try:
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
            check=False,
        )
        if head.returncode != 0:
            return {"available": False}
        status = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
            check=False,
        )
        return {
            "available": True,
            "head": head.stdout.decode("utf-8", errors="replace").strip(),
            "worktree_clean": status.returncode == 0 and not status.stdout.strip(),
        }
    except (OSError, subprocess.TimeoutExpired):
        return {"available": False}


def _result_payload(result: CheckResult) -> dict[str, object]:
    return {
        "check_id": result.check_id,
        "argv": list(result.argv),
        "contract": result.contract,
        "timeout_seconds": result.timeout_seconds,
        "status": result.status,
        "exit_code": result.exit_code,
        "duration_seconds": result.duration_seconds,
        "output_sha256": result.output_sha256,
        "output_tail": result.output_tail,
    }


def _emit_nonpassing_tail(
    result: CheckResult,
    *,
    index: int,
    total: int,
    stream: TextIO,
) -> None:
    """Emit only the bounded tail already retained in a failed receipt row."""

    if result.status == _STATUS_PASSED:
        return
    tail = result.output_tail[-OUTPUT_TAIL_LIMIT:]
    print(
        f"[{index}/{total}] OUTPUT_TAIL_BEGIN {result.status} {result.check_id}",
        file=stream,
        flush=True,
    )
    print(tail if tail else "[no captured output]", file=stream, flush=True)
    print(
        f"[{index}/{total}] OUTPUT_TAIL_END {result.status} {result.check_id}",
        file=stream,
        flush=True,
    )


def run_battery(
    checks: Sequence[Check],
    root: Path,
    *,
    runner: Runner,
    clock: Clock,
    git_probe: GitProbe | None = None,
) -> dict[str, object]:
    """Run checks sequentially and return the receipt payload (unsealed)."""
    started_at = clock()
    started = time.monotonic()
    results = [runner(check, root) for check in checks]
    finished_at = clock()
    passed = sum(1 for result in results if result.status == _STATUS_PASSED)
    probe = _git_evidence if git_probe is None else git_probe
    return {
        "schema_version": SCHEMA_VERSION,
        "tool": "tools/verify_release.py",
        "tool_version": TOOL_VERSION,
        "started_at_utc": _utc_text(started_at),
        "finished_at_utc": _utc_text(finished_at),
        "duration_seconds": round(time.monotonic() - started, 3),
        "platform": sys.platform,
        "python_version": platform.python_version(),
        "git": probe(root),
        "checks": [_result_payload(result) for result in results],
        "counts": {
            "total": len(results),
            "passed": passed,
            "failed": len(results) - passed,
        },
        "overall_status": (
            _STATUS_PASSED if passed == len(results) else _STATUS_FAILED
        ),
        "authority": {
            "network": "NONE",
            "broker_clients": 0,
            "orders_submitted": 0,
            "git_mutations": "NONE",
            "receipt_overwrite": "REFUSE_DIFFERING_CONTENT",
        },
    }


def seal_receipt(payload: dict[str, object]) -> dict[str, object]:
    """Bind the receipt to its canonical content hash."""
    core = {key: value for key, value in payload.items() if key != "content_sha256"}
    sealed = dict(payload)
    sealed["content_sha256"] = hashlib.sha256(_canonical(core)).hexdigest()
    return sealed


def _atomic_write(path: Path, content: bytes) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(content)
    os.replace(temporary, path)


def write_receipt(receipt: dict[str, object], directory: Path) -> tuple[Path, bool]:
    """Persist a sealed receipt; returns (path, reused_existing).

    A differing file at the same content address is an integrity failure and
    is never overwritten.  The mutable `latest.json` pointer is refreshed to
    reference the receipt by name and hash.
    """
    raw = _canonical(receipt)
    content_sha256 = receipt.get("content_sha256")
    if not isinstance(content_sha256, str) or len(content_sha256) != 64:
        raise VerifyReleaseError("receipt must be sealed before writing")
    started = receipt.get("started_at_utc")
    if not isinstance(started, str):
        raise VerifyReleaseError("receipt is missing its start timestamp")
    try:
        stamp = datetime.fromisoformat(started.replace("Z", "+00:00")).strftime(
            "%Y%m%dT%H%M%SZ"
        )
    except ValueError:
        raise VerifyReleaseError("receipt start timestamp is invalid") from None
    target = directory / f"verify-release-{stamp}-{content_sha256[:12]}.json"
    if target.exists():
        if target.read_bytes() != raw:
            raise VerifyReleaseError(
                "receipt conflict: differing content at the same address"
            )
        reused = True
    else:
        directory.mkdir(parents=True, exist_ok=True)
        _atomic_write(target, raw)
        reused = False
    pointer = {
        "schema_version": LATEST_POINTER_SCHEMA,
        "receipt_file": target.name,
        "content_sha256": content_sha256,
        "overall_status": receipt.get("overall_status"),
        "written_at_utc": receipt.get("finished_at_utc"),
    }
    _atomic_write(directory / "latest.json", _canonical(pointer))
    return target, reused


def _require_repository_root(root: Path) -> None:
    if (
        not (root / "alpaca_bot").is_dir()
        or not (root / "tests").is_dir()
        or not (root / "pyproject.toml").is_file()
    ):
        raise VerifyReleaseError(
            "root does not look like the repository checkout; refusing to run"
        )


def _select_checks(
    checks: Sequence[Check],
    *,
    only: str | None,
    skip: str | None,
) -> list[Check]:
    known = {check.check_id for check in checks}
    requested = {value.strip() for value in (only or "").split(",") if value.strip()}
    skipped = {value.strip() for value in (skip or "").split(",") if value.strip()}
    unknown = (requested | skipped) - known
    if unknown:
        raise VerifyReleaseError("unknown check id(s): " + ", ".join(sorted(unknown)))
    selected = [
        check
        for check in checks
        if (not requested or check.check_id in requested)
        and check.check_id not in skipped
    ]
    if not selected:
        raise VerifyReleaseError("check selection is empty")
    return selected


def main(
    argv: list[str] | None = None,
    *,
    runner: Runner | None = None,
    clock: Clock | None = None,
    git_probe: GitProbe | None = None,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--state-root", type=Path, default=DEFAULT_STATE_ROOT)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--only", default=None, help="comma-separated check ids")
    parser.add_argument("--skip", default=None, help="comma-separated check ids")
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=None,
        help="override every check timeout",
    )
    parser.add_argument("--list", action="store_true", help="list checks and exit")
    parser.add_argument("--json", action="store_true", help="print a JSON summary")
    args = parser.parse_args(argv)

    progress = sys.stderr if args.json else sys.stdout
    try:
        root = args.root.resolve()
        _require_repository_root(root)
        checks = list(default_checks(sys.executable))
        if args.timeout_seconds is not None:
            if args.timeout_seconds <= 0:
                raise VerifyReleaseError("--timeout-seconds must be positive")
            checks = [
                replace(check, timeout_seconds=args.timeout_seconds) for check in checks
            ]
        selected = _select_checks(checks, only=args.only, skip=args.skip)
    except VerifyReleaseError as exc:
        print(f"VERIFY_RELEASE_ERROR {exc}", file=sys.stderr)
        return 2

    if args.list:
        for check in selected:
            marker = "contract" if check.contract else "extended"
            print(f"{check.check_id} [{marker}] {' '.join(check.argv)}")
        return 0

    execute = run_check if runner is None else runner
    now = clock if clock is not None else (lambda: datetime.now(UTC))
    output_dir = args.output_dir
    if output_dir is None:
        output_dir = args.state_root / "verification"
    if not output_dir.is_absolute():
        output_dir = root / output_dir

    total = len(selected)
    results: list[CheckResult] = []

    def _timed(check: Check, check_root: Path) -> CheckResult:
        index = len(results) + 1
        print(f"[{index}/{total}] RUN {check.check_id}", file=progress, flush=True)
        result = execute(check, check_root)
        results.append(result)
        print(
            f"[{index}/{total}] {result.status} {check.check_id} "
            f"({result.duration_seconds:.1f}s)",
            file=progress,
            flush=True,
        )
        _emit_nonpassing_tail(
            result,
            index=index,
            total=total,
            stream=progress,
        )
        return result

    payload = run_battery(
        selected,
        root,
        runner=_timed,
        clock=now,
        git_probe=git_probe,
    )
    receipt = seal_receipt(payload)
    try:
        path, reused = write_receipt(receipt, output_dir)
    except VerifyReleaseError as exc:
        print(f"VERIFY_RELEASE_ERROR {exc}", file=sys.stderr)
        return 2
    overall = str(receipt["overall_status"])
    counts = receipt["counts"]
    assert isinstance(counts, dict)
    if args.json:
        print(
            json.dumps(
                {
                    "overall_status": overall,
                    "counts": counts,
                    "receipt_path": str(path),
                    "receipt_reused": reused,
                    "content_sha256": receipt["content_sha256"],
                    "checks": [
                        {
                            "check_id": result.check_id,
                            "status": result.status,
                            "exit_code": result.exit_code,
                            "duration_seconds": result.duration_seconds,
                        }
                        for result in results
                    ],
                },
                indent=2,
            )
        )
    else:
        print(
            f"VERIFY_RELEASE_{overall} "
            f"checks={counts['passed']}/{counts['total']} "
            f"receipt={path} content_sha256={receipt['content_sha256']}"
        )
    return 0 if overall == _STATUS_PASSED else 1


if __name__ == "__main__":
    raise SystemExit(main())
