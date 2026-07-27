#!/usr/bin/env python3
"""Fail closed when offline-suite line coverage regresses."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from coverage import Coverage


BASELINE_PATH = Path("artifacts/coverage_baseline.json")
SCHEMA_VERSION = 1
MAX_MODULE_REGRESSION = 1.0


@dataclass(frozen=True)
class CoverageSnapshot:
    modules: dict[str, float]
    overall: float


def _percentage(covered: int, statements: int) -> float:
    return 100.0 if statements == 0 else round((covered / statements) * 100, 4)


def collect_snapshot(root: Path, data_file: Path) -> CoverageSnapshot:
    coverage = Coverage(data_file=str(data_file))
    coverage.load()
    data = coverage.get_data()
    modules: dict[str, float] = {}
    covered_total = 0
    statements_total = 0
    for source in sorted((root / "alpaca_bot").rglob("*.py")):
        _, statements, _, _, _ = coverage.analysis2(str(source))
        executed = set(data.lines(str(source)) or ())
        covered = len(set(statements) & executed)
        statement_count = len(statements)
        relative = source.relative_to(root).as_posix()
        modules[relative] = _percentage(covered, statement_count)
        covered_total += covered
        statements_total += statement_count
    return CoverageSnapshot(modules, _percentage(covered_total, statements_total))


def baseline_payload(snapshot: CoverageSnapshot) -> dict[str, object]:
    return {
        "schema_version": SCHEMA_VERSION,
        "modules": snapshot.modules,
        "overall": snapshot.overall,
    }


def load_baseline(path: Path) -> CoverageSnapshot:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        modules = payload["modules"]
        overall = payload["overall"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("COV001 invalid or missing coverage baseline") from exc
    if payload.get("schema_version") != SCHEMA_VERSION or not isinstance(modules, dict):
        raise ValueError("COV001 invalid or missing coverage baseline")
    if not isinstance(overall, (int, float)) or any(
        not isinstance(value, (int, float)) for value in modules.values()
    ):
        raise ValueError("COV001 invalid or missing coverage baseline")
    return CoverageSnapshot({str(key): float(value) for key, value in modules.items()}, float(overall))


def regressions(current: CoverageSnapshot, baseline: CoverageSnapshot) -> tuple[str, ...]:
    failures: list[str] = []
    for module, prior in baseline.modules.items():
        actual = current.modules.get(module)
        if actual is None:
            failures.append(f"COV002 missing measured module: {module}")
        elif actual < prior - MAX_MODULE_REGRESSION:
            failures.append(
                f"COV003 module regression: {module} {prior:.2f}% -> {actual:.2f}%"
            )
    if current.overall < baseline.overall:
        failures.append(
            f"COV004 overall regression: {baseline.overall:.2f}% -> {current.overall:.2f}%"
        )
    return tuple(failures)


def run_offline_suite(root: Path, data_file: Path) -> None:
    environment = os.environ.copy()
    environment["AAB4_CI_OFFLINE"] = "true"
    command = [
        sys.executable,
        "-m",
        "coverage",
        "run",
        f"--data-file={data_file}",
        "--source=alpaca_bot",
        "tools/offline_test_runner.py",
    ]
    completed = subprocess.run(command, cwd=root, env=environment, check=False)
    if completed.returncode:
        raise RuntimeError("COV005 offline suite failed; baseline was not evaluated")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--update-baseline", action="store_true")
    args = parser.parse_args(argv)
    root = args.root.resolve(strict=True)
    baseline_path = root / BASELINE_PATH
    with tempfile.TemporaryDirectory() as temporary:
        data_file = Path(temporary) / ".coverage"
        try:
            run_offline_suite(root, data_file)
            current = collect_snapshot(root, data_file)
            if args.update_baseline:
                baseline_path.write_text(
                    json.dumps(baseline_payload(current), indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                print(f"COV000 baseline updated: {baseline_path.relative_to(root)}")
                return 0
            failures = regressions(current, load_baseline(baseline_path))
        except (RuntimeError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"COV000 coverage gate passed: overall {current.overall:.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
