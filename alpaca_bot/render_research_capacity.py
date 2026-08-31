"""Kernel-proved memory policy for brokerless Render research lanes."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Sequence


MIB = 1024 * 1024
GIB = 1024 * MIB
NIGHTLY_MIN_MEMORY_BYTES = 2 * GIB
WEEKLY_MIN_MEMORY_BYTES = 4 * GIB
CGROUP_MEMORY_LIMIT_PATHS = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)


class RenderResearchCapacityError(RuntimeError):
    """The requested workflow has no fixed Render capacity policy."""


def memory_limit_bytes(
    *, paths: Sequence[Path] = CGROUP_MEMORY_LIMIT_PATHS
) -> int | None:
    """Return the first kernel cgroup memory limit, or fail closed."""

    for path in paths:
        try:
            value = Path(path).read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            continue
        if value == "max":
            return None
        try:
            limit = int(value, 10)
        except ValueError:
            return None
        return limit if limit > 0 else None
    return None


def minimum_memory_bytes(workflow: str) -> int:
    if workflow == "nightly":
        return NIGHTLY_MIN_MEMORY_BYTES
    if workflow == "weekly":
        return WEEKLY_MIN_MEMORY_BYTES
    raise RenderResearchCapacityError(
        "research workflow has no Render capacity policy"
    )


def memory_sufficient(
    workflow: str,
    *,
    paths: Sequence[Path] = CGROUP_MEMORY_LIMIT_PATHS,
) -> bool:
    """Admit non-Render work; require a proved cgroup limit on Render."""

    if os.environ.get("RENDER", "").casefold() != "true":
        return True
    limit = memory_limit_bytes(paths=paths)
    return limit is not None and limit >= minimum_memory_bytes(workflow)


__all__ = [
    "CGROUP_MEMORY_LIMIT_PATHS",
    "GIB",
    "MIB",
    "NIGHTLY_MIN_MEMORY_BYTES",
    "RenderResearchCapacityError",
    "WEEKLY_MIN_MEMORY_BYTES",
    "memory_limit_bytes",
    "memory_sufficient",
    "minimum_memory_bytes",
]
