"""Stable filesystem path spelling without link traversal.

Windows can expose the same directory through both an 8.3 DOS alias (for
example ``RUNNER~1``) and its long name (for example ``runneradmin``).
``Path.resolve`` expands that alias, but it can also traverse links. Evidence
and containment checks need the former behaviour without silently gaining the
latter, so this module centralizes that narrower contract.
"""

from __future__ import annotations

import ctypes
import os
from pathlib import Path
import stat
from typing import Any


def absolute_path(path: os.PathLike[str] | str) -> Path:
    """Return an absolute path while preserving its component spelling."""

    return Path(os.path.abspath(os.fspath(path)))


def _windows_long_existing_path(path: Path) -> Path:
    loader = getattr(ctypes, "WinDLL", None)
    if loader is None:  # pragma: no cover - defensive non-Windows fallback
        return path
    try:
        kernel32: Any = loader("kernel32", use_last_error=True)
        get_long_path_name = kernel32.GetLongPathNameW
        get_long_path_name.argtypes = [
            ctypes.c_wchar_p,
            ctypes.c_wchar_p,
            ctypes.c_ulong,
        ]
        get_long_path_name.restype = ctypes.c_ulong
        required = int(get_long_path_name(os.fspath(path), None, 0))
        if required <= 0:
            return path
        buffer = ctypes.create_unicode_buffer(required)
        written = int(get_long_path_name(os.fspath(path), buffer, required))
        if written <= 0 or written >= required:
            return path
        return Path(buffer.value)
    except (AttributeError, OSError, TypeError, ValueError):
        return path


def canonical_path(path: os.PathLike[str] | str) -> Path:
    """Return stable absolute spelling, expanding Windows 8.3 aliases only.

    Missing trailing components are retained verbatim after the longest
    existing prefix is expanded. Unlike ``Path.resolve``, this operation does
    not intentionally follow symlinks or junctions.
    """

    selected = absolute_path(path)
    if os.name != "nt":
        return selected

    missing: list[str] = []
    existing = selected
    while True:
        try:
            existing.lstat()
            break
        except (FileNotFoundError, NotADirectoryError):
            parent = existing.parent
            if parent == existing:
                return selected
            missing.append(existing.name)
            existing = parent
        except OSError:
            return selected

    expanded = _windows_long_existing_path(existing)
    for component in reversed(missing):
        expanded /= component
    return expanded


def path_has_link_component(path: os.PathLike[str] | str) -> bool:
    """Return true for any existing link or Windows reparse component."""

    selected = absolute_path(path)
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    for component in tuple(reversed(selected.parents)) + (selected,):
        try:
            metadata = component.lstat()
        except FileNotFoundError:
            continue
        except OSError:
            return True
        attributes = getattr(metadata, "st_file_attributes", 0)
        if component.is_symlink() or (reparse_flag and attributes & reparse_flag):
            return True
        is_junction = getattr(component, "is_junction", None)
        if callable(is_junction) and is_junction():
            return True
    return False


def paths_equivalent(
    left: os.PathLike[str] | str,
    right: os.PathLike[str] | str,
) -> bool:
    """Compare paths after applying the stable-spelling contract."""

    left_key = os.path.normcase(os.path.normpath(os.fspath(canonical_path(left))))
    right_key = os.path.normcase(os.path.normpath(os.fspath(canonical_path(right))))
    return left_key == right_key


__all__ = [
    "absolute_path",
    "canonical_path",
    "path_has_link_component",
    "paths_equivalent",
]
