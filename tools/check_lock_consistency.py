#!/usr/bin/env python3
"""Verify that every direct runtime dependency is exactly pinned in the lockfile."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys
import tomllib


EXACT_PIN = re.compile(r"^[A-Za-z0-9_.-]+(?:\[[A-Za-z0-9_,.-]+\])?==[^\s;]+$")


def normalized_pins(lines: list[str]) -> tuple[str, ...]:
    return tuple(
        sorted(
            line.strip().lower()
            for line in lines
            if line.strip() and not line.lstrip().startswith("#")
        )
    )


def check(root: Path) -> tuple[str, ...]:
    project_path = root / "pyproject.toml"
    lock_path = root / "requirements.lock"
    ci_lock_path = root / "requirements-ci.lock"
    project = tomllib.loads(project_path.read_text(encoding="utf-8"))
    dependencies = list(project.get("project", {}).get("dependencies", ()))
    lock_pins = normalized_pins(lock_path.read_text(encoding="utf-8").splitlines())
    ci_lock_pins = normalized_pins(
        ci_lock_path.read_text(encoding="utf-8").splitlines()
    )
    project_pins = normalized_pins([str(value) for value in dependencies])
    errors: list[str] = []
    for pin in (*project_pins, *lock_pins, *ci_lock_pins):
        if not EXACT_PIN.fullmatch(pin):
            errors.append(f"dependency is not an exact direct pin: {pin}")
    if project_pins != lock_pins:
        errors.append("pyproject direct dependencies and requirements.lock differ")
    missing_ci_pins = tuple(pin for pin in project_pins if pin not in ci_lock_pins)
    if missing_ci_pins:
        errors.append("requirements-ci.lock is missing a direct runtime pin")
    return tuple(errors)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    errors = check(args.root.resolve(strict=True))
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print("DIRECT_DEPENDENCY_LOCK_CONSISTENT")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
