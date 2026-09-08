"""Fixed Render boundary for the read-only IEX cohort collector."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import os
import re
from typing import Callable, Sequence

from .domain import canonical_json
from .dynamic_cohort_capture import (
    MAX_PRIVATE_ENV_BYTES,
    PublishedCohortCapture,
    _CaptureStageError,
    _market_data_credentials,
    _parse_private_env_bytes,
    _run_capture_attempt,
    load_capture_attempt_status,
)
from .render_host_contract import (
    RENDER_REPOSITORY_ROOT,
    RENDER_SECRET_PATH,
    RENDER_STATE_ROOT,
    RenderHostContractError,
    _require_secret_boundary,
    require_render_runtime_contract,
)


def _secret_identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        value.st_dev, value.st_ino, value.st_mode, value.st_uid, value.st_gid,
        value.st_nlink, value.st_size, value.st_mtime_ns, value.st_ctime_ns,
    )


def _render_market_data_credentials() -> tuple[str, str]:
    """Read only the contract-validated generation; never accept ambient keys."""
    _require_secret_boundary(RENDER_REPOSITORY_ROOT)
    target = RENDER_SECRET_PATH.resolve(strict=True)
    metadata = target.lstat()
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    descriptor = os.open(target, flags)
    try:
        opened = os.fstat(descriptor)
        if _secret_identity(opened) != _secret_identity(metadata):
            raise RenderHostContractError("Render collector secret identity changed")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            raw = handle.read(MAX_PRIVATE_ENV_BYTES + 1)
        if _secret_identity(os.fstat(descriptor)) != _secret_identity(opened):
            raise RenderHostContractError("Render collector secret changed during read")
        _require_secret_boundary(RENDER_REPOSITORY_ROOT)
        if (
            RENDER_SECRET_PATH.resolve(strict=True) != target
            or _secret_identity(target.lstat()) != _secret_identity(opened)
        ):
            raise RenderHostContractError("Render collector secret projection changed")
    finally:
        os.close(descriptor)
    values = _parse_private_env_bytes(raw)
    if "ALPACA_API_BASE_URL" in values:
        raise RenderHostContractError("Render collector secret has a forbidden override")
    credentials = _market_data_credentials(values)
    if any(len(value) > 4096 for value in credentials):
        raise RenderHostContractError("Render collector credential bounds differ")
    return credentials


def run_render_provider_capture(
    *, session_date: date, clock: Callable[[], datetime] | None = None,
) -> PublishedCohortCapture:
    # This proof includes the exact private state mount, immutable code/runtime,
    # non-root identity, and Render's narrowly permitted atomic secret links.
    proof = require_render_runtime_contract(RENDER_STATE_ROOT)
    source_revision = proof.get("render_git_commit")
    if not isinstance(source_revision, str) or re.fullmatch(r"[0-9a-f]{40}", source_revision) is None:
        raise RenderHostContractError("Render collector source revision differs")
    return _run_capture_attempt(
        credentials_loader=_render_market_data_credentials,
        session_date=session_date,
        state_root=RENDER_STATE_ROOT,
        clock=clock,
        source_revision=source_revision,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="fixed Render IEX shadow collector")
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    arguments = parser.parse_args(argv)
    try:
        run_render_provider_capture(session_date=arguments.session_date)
        receipt = load_capture_attempt_status(RENDER_STATE_ROOT, arguments.session_date)
    except Exception as exc:
        # Neither provider exception text nor secret projection paths reach logs.
        stage = (
            "credentials" if isinstance(exc, RenderHostContractError)
            else exc.stage if isinstance(exc, _CaptureStageError)
            else "unexpected"
        )
        receipt = {
            "schema_version": "dynamic-cohort-capture-diagnostic-v1",
            "session_date": arguments.session_date.isoformat(),
            "status": "CAPTURE_FAILED",
            "stage": stage,
            "failure_code": f"CAPTURE_{stage.upper()}_FAILED",
            "receipt_persisted": False,
            "authority": "SHADOW_ONLY", "edge_claim": "NO_EDGE_CLAIM",
            "credential_values_included": False,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        if isinstance(exc, _CaptureStageError):
            try:
                recorded = load_capture_attempt_status(RENDER_STATE_ROOT, arguments.session_date)
                if recorded["status"] in {"CAPTURE_FAILED", "REUSED_TERMINAL_FAILURE"}:
                    receipt = recorded
            except Exception:
                pass
        print(canonical_json(receipt), flush=True)
        return 3
    print(canonical_json(receipt), flush=True)
    return 0 if receipt["status"] in {
        "CAPTURE_SUCCEEDED", "CAPTURE_EMPTY", "HOLIDAY_SKIPPED",
    } else 3


if __name__ == "__main__":
    raise SystemExit(main())
