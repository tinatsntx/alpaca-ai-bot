"""Classify framework-draft diffs against the safety-critical path set.

The radar is a pure, fail-closed analysis layer used by the human-gated
draft applier and the pending-drafts digest.  It parses the file list out
of a unified diff and flags every path whose modification could affect
order authority, risk limits, ownership, endpoints, credentials, the
verification gates themselves, or the sealed amendment chain.  It never
executes draft content, never follows URLs, and treats any unparseable
diff as SAFETY_CRITICAL rather than guessing.
"""

from __future__ import annotations

import re


class DraftRadarError(RuntimeError):
    pass


MAX_DIFF_BYTES = 256 * 1024
MAX_FILES_PER_DIFF = 128
MAX_PATH_LENGTH = 256

ROUTINE = "ROUTINE"
SAFETY_CRITICAL = "SAFETY_CRITICAL"

# Paths whose modification can affect order authority, risk, ownership,
# endpoints, credentials, the amendment chain, or the verification gates
# themselves.  Exact module paths first; prefix rules below.
_SAFETY_CRITICAL_EXACT = frozenset(
    {
        "AGENTS.md",
        "pyproject.toml",
        "requirements.lock",
        "requirements-ci.lock",
        ".env.example",
        "x application.txt",
        "alpaca_bot/adaptive_governance.py",
        "alpaca_bot/adaptive_promotion.py",
        "alpaca_bot/autonomous_canary.py",
        "alpaca_bot/autonomous_session.py",
        "alpaca_bot/autonomy.py",
        "alpaca_bot/autonomy_runtime.py",
        "alpaca_bot/autonomy_service.py",
        "alpaca_bot/brain.py",
        "alpaca_bot/brain_operator.py",
        "alpaca_bot/broker.py",
        "alpaca_bot/cli.py",
        "alpaca_bot/config.py",
        "alpaca_bot/execution.py",
        "alpaca_bot/historical_capture.py",
        "alpaca_bot/live_shadow.py",
        "alpaca_bot/market_data_adapter.py",
        "alpaca_bot/model_registry.py",
        "alpaca_bot/paper_execution_validation.py",
        "alpaca_bot/paper_streams.py",
        "alpaca_bot/percent_equity_risk.py",
        "alpaca_bot/production_risk.py",
        "alpaca_bot/production_session_engine.py",
        "alpaca_bot/production_session_market_data.py",
        "alpaca_bot/reconciliation.py",
        "alpaca_bot/safety.py",
        "alpaca_bot/scalable_historical_capture.py",
        "alpaca_bot/scheduler.py",
        "alpaca_bot/session_market_stream.py",
        "alpaca_bot/session_stream_supervisor.py",
        "alpaca_bot/static_guard.py",
        "alpaca_bot/storage.py",
        "alpaca_bot/swing_execution.py",
        "alpaca_bot/swing_ownership.py",
        "alpaca_bot/swing_risk.py",
        # The verification gates themselves: a draft that weakens the
        # harness that vets drafts must scream.
        "tools/apply_draft.py",
        "tools/check_lock_consistency.py",
        "tools/coverage_gate.py",
        "tools/offline_test_runner.py",
        "tools/repository_preflight.py",
        "tools/verify_release.py",
    }
)

_SAFETY_CRITICAL_PREFIXES = (
    ".github/",
    ".githooks/",
    "alpaca_bot/evolution/",
    "artifacts/",
    "ops/autonomy/",
)

# Paths currently hash-bound by the amendment chain (r12/r13 framework
# bindings, the V10 dynamic-watchlist successor, and sealed artifact
# families).  Touching any of these requires an amendment reseal; the set
# mirrors the active manifests and must be updated by the same amendment
# that changes a binding.
_SEALED_BOUND_EXACT = frozenset(
    {
        "pyproject.toml",
        "requirements.lock",
        "requirements-ci.lock",
        "alpaca_bot/adaptive_governance.py",
        "alpaca_bot/adaptive_promotion.py",
        "alpaca_bot/autonomy.py",
        "alpaca_bot/autonomy_runtime.py",
        "alpaca_bot/autonomy_service.py",
        "alpaca_bot/brain.py",
        "alpaca_bot/brain_operator.py",
        "alpaca_bot/cli.py",
        "alpaca_bot/dashboard.py",
        "alpaca_bot/status_monitor.py",
        "tools/repository_preflight.py",
    }
)

_SEALED_BOUND_PREFIXES = (
    "alpaca_bot/evolution/",
    "artifacts/",
    ".github/workflows/",
)

_DIFF_GIT_RE = re.compile(r"^diff --git a/(.+) b/(.+)$")
_PATH_RE = re.compile(r"^[A-Za-z0-9_./@+-]+$")


def _normalized_path(raw: str) -> str:
    text = raw.strip()
    if not text or len(text) > MAX_PATH_LENGTH:
        raise DraftRadarError("diff path is invalid")
    if text.startswith(("/", "~")) or text.startswith("..") or "/../" in text + "/":
        raise DraftRadarError("diff path escapes the repository root")
    if text.endswith("/") or "\\" in text or "\x00" in text:
        raise DraftRadarError("diff path is invalid")
    if not _PATH_RE.fullmatch(text):
        raise DraftRadarError("diff path contains forbidden characters")
    return text


def parse_unified_diff_paths(diff_text: str) -> tuple[str, ...]:
    """Return the sorted unique touched paths, fail closed on malformed input."""
    if not diff_text or not diff_text.strip():
        raise DraftRadarError("draft diff is empty")
    if len(diff_text.encode("utf-8", errors="replace")) > MAX_DIFF_BYTES:
        raise DraftRadarError("draft diff exceeds its fixed bound")
    paths: set[str] = set()
    for line in diff_text.splitlines():
        if "http://" in line or "https://" in line:
            raise DraftRadarError("draft diff must not contain URLs")
        if line.startswith("diff --git "):
            match = _DIFF_GIT_RE.match(line)
            if match is None:
                raise DraftRadarError("diff --git header is malformed")
            paths.add(_normalized_path(match.group(2)))
        elif line.startswith("+++ "):
            target = line[4:].strip()
            if target == "/dev/null":
                continue
            if not target.startswith("b/"):
                raise DraftRadarError("diff target header is malformed")
            paths.add(_normalized_path(target[2:]))
    if not paths:
        raise DraftRadarError("draft diff touches no parseable paths")
    if len(paths) > MAX_FILES_PER_DIFF:
        raise DraftRadarError("draft diff exceeds its fixed file bound")
    return tuple(sorted(paths))


def classify_path(path: str) -> str:
    if path in _SAFETY_CRITICAL_EXACT:
        return SAFETY_CRITICAL
    if path.startswith(_SAFETY_CRITICAL_PREFIXES):
        return SAFETY_CRITICAL
    if ".env" in path or "credential" in path.lower() or "secret" in path.lower():
        return SAFETY_CRITICAL
    return ROUTINE


def is_sealed_bound(path: str) -> bool:
    return path in _SEALED_BOUND_EXACT or path.startswith(_SEALED_BOUND_PREFIXES)


def radar_report(diff_text: str) -> dict[str, object]:
    """Build the radar verdict for one draft diff.

    A malformed diff is never ROUTINE: the error surfaces as a
    SAFETY_CRITICAL verdict naming the parse failure.
    """
    try:
        paths = parse_unified_diff_paths(diff_text)
    except DraftRadarError as exc:
        return {
            "verdict": SAFETY_CRITICAL,
            "parse_error": str(exc),
            "files": [],
            "safety_critical_files": [],
            "sealed_bound_files": [],
            "requires_reseal": True,
            "file_count": 0,
        }
    classified = [(path, classify_path(path)) for path in paths]
    critical = tuple(path for path, level in classified if level == SAFETY_CRITICAL)
    sealed = tuple(path for path in paths if is_sealed_bound(path))
    return {
        "verdict": SAFETY_CRITICAL if critical else ROUTINE,
        "parse_error": None,
        "files": [{"path": path, "classification": level} for path, level in classified],
        "safety_critical_files": list(critical),
        "sealed_bound_files": list(sealed),
        "requires_reseal": bool(sealed),
        "file_count": len(paths),
    }


__all__ = [
    "ROUTINE",
    "SAFETY_CRITICAL",
    "DraftRadarError",
    "classify_path",
    "is_sealed_bound",
    "parse_unified_diff_paths",
    "radar_report",
]
