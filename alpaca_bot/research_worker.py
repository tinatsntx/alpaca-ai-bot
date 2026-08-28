"""Unscheduled, broker-free worker for autonomy-owned research jobs.

The outer :class:`alpaca_bot.autonomy_service.AutonomyService` owns the
durable research-lane lease and retry identity.  This module performs only the
offline body of a prepared Nightly or Weekly job.  It intentionally does not
construct ``LocalScheduler``; nesting a second scheduler on the same state
database would make a fresh autonomy invocation contend with its own lease.

The manual ``alpaca_bot.cli nightly|weekly`` commands remain unchanged and
retain their standalone scheduler.  Production autonomy reaches this worker
only through ``AutonomyOwnedResearchWorkflowInvoker`` after the evidence
coordinator has constructed bounded, content-addressed arguments.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Mapping, Sequence, cast

from .cli import (
    META_FEATURE_SCHEMA,
    _execute_meta_dataset,
    _execute_meta_training,
    _execute_offline_research,
    _meta_dataset_partition,
    _parse_utc,
    _validate_identifier,
)
from .automated_research import AUTONOMY_RESEARCH_WORKER_AUTHORITY
from .fixture_manifest import load_fixture_manifest


SCHEMA_VERSION = 1
WORKER_AUTHORITY = AUTONOMY_RESEARCH_WORKER_AUTHORITY
EVOLUTION_TIMEOUT_SECONDS = {
    "nightly": 5 * 60,
    "weekly": 20 * 60,
}
MAX_EVOLUTION_OUTPUT_BYTES = 128 * 1024
MINIMUM_EVOLUTION_MEMORY_BYTES = 768 * 1024 * 1024
_CGROUP_MEMORY_LIMIT_PATHS = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)
STANDARD_EVOLUTION_SOURCE_BASIS = "VERIFIED_CAPTURE_LIBRARY"
LIBRARY_ONLY_EVOLUTION_SOURCE_BASIS = "ACCUMULATED_VERIFIED_LIBRARY_ONLY"
_FIXED_RESEARCH_SYMBOLS = ("SPY", "QQQ", "IWM", "DIA")


class ResearchWorkerError(RuntimeError):
    """A prepared offline research job violated the worker contract."""


def _render_evolution_memory_sufficient() -> bool:
    """Fail closed when Render's cgroup cannot contain the optional learner."""

    if os.environ.get("RENDER", "").casefold() != "true":
        return True
    for path in _CGROUP_MEMORY_LIMIT_PATHS:
        try:
            raw = path.read_text(encoding="ascii").strip()
        except OSError:
            continue
        if raw == "max":
            return True
        try:
            limit = int(raw)
        except ValueError:
            continue
        return limit >= MINIMUM_EVOLUTION_MEMORY_BYTES
    return False


def _evolution_skip_fallback(
    workflow: str,
    *,
    reason_code: str,
    source_basis: str = STANDARD_EVOLUTION_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    return {
        "schema_version": "SCHEDULED_OFF_HOURS_EVOLUTION_V1",
        "phase": workflow,
        "status": "SKIPPED_SAFE",
        "reason_code": reason_code,
        "source_basis": source_basis,
        "capture_incomplete": (
            source_basis == LIBRARY_ONLY_EVOLUTION_SOURCE_BASIS
        ),
        "missing_symbols": list(missing_symbols),
        "capture_evidence_sha256": capture_evidence_sha256,
        "adaptive_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "paper_order_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
        "network_calls": 0,
        "secret_values_included": False,
    }


def _run_scheduled_evolution_sidecar(
    *,
    state_root: Path,
    workflow: str,
    as_of: datetime,
    source_basis: str = STANDARD_EVOLUTION_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    """Run the optional learner with a hard bound; never fail research."""

    if workflow not in EVOLUTION_TIMEOUT_SECONDS:
        raise ResearchWorkerError("evolution workflow is not allowlisted")
    normalized_missing = tuple(str(symbol) for symbol in missing_symbols)
    library_only = source_basis == LIBRARY_ONLY_EVOLUTION_SOURCE_BASIS
    if (
        source_basis
        not in {
            STANDARD_EVOLUTION_SOURCE_BASIS,
            LIBRARY_ONLY_EVOLUTION_SOURCE_BASIS,
        }
        or normalized_missing
        != tuple(
            symbol
            for symbol in _FIXED_RESEARCH_SYMBOLS
            if symbol in normalized_missing
        )
        or len(set(normalized_missing)) != len(normalized_missing)
        or (
            library_only
            and (
                workflow != "nightly"
                or not normalized_missing
                or not isinstance(capture_evidence_sha256, str)
                or len(capture_evidence_sha256) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in capture_evidence_sha256
                )
            )
        )
        or (
            not library_only
            and (normalized_missing or capture_evidence_sha256 is not None)
        )
    ):
        raise ResearchWorkerError("evolution source context is invalid")
    if not _render_evolution_memory_sufficient():
        try:
            from .evolution.scheduled import persist_scheduled_skip

            return persist_scheduled_skip(
                state_root=state_root,
                phase=workflow,
                scheduled_for_utc=as_of,
                reason_code="RENDER_MEMORY_BOUND_EVOLUTION_DEFERRED",
                source_basis=source_basis,
                missing_symbols=normalized_missing,
                capture_evidence_sha256=capture_evidence_sha256,
            )
        except Exception:
            return _evolution_skip_fallback(
                workflow,
                reason_code="RENDER_MEMORY_BOUND_EVOLUTION_DEFERRED",
                source_basis=source_basis,
                missing_symbols=normalized_missing,
                capture_evidence_sha256=capture_evidence_sha256,
            )
    command = [
        sys.executable,
        "-m",
        "alpaca_bot.evolution.scheduled",
        "--state-root",
        str(state_root),
        "--phase",
        workflow,
        "--scheduled-for-utc",
        as_of.isoformat(),
        "--source-basis",
        source_basis,
    ]
    for symbol in normalized_missing:
        command.extend(("--missing-symbol", symbol))
    if capture_evidence_sha256 is not None:
        command.extend(
            ("--capture-evidence-sha256", capture_evidence_sha256)
        )
    try:
        completed = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=False,
            timeout=EVOLUTION_TIMEOUT_SECONDS[workflow],
        )
        stdout = completed.stdout or b""
        if (
            completed.returncode != 0
            or not 1 <= len(stdout) <= MAX_EVOLUTION_OUTPUT_BYTES
        ):
            raise ResearchWorkerError(
                "scheduled evolution returned no bounded receipt"
            )
        decoded = json.loads(stdout.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ResearchWorkerError(
                "scheduled evolution receipt root is invalid"
            )
        claimed = str(decoded.get("receipt_sha256", ""))
        material = {
            key: value
            for key, value in decoded.items()
            if key != "receipt_sha256"
        }
        digest = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        if (
            claimed != digest
            or material.get("schema_version")
            != "SCHEDULED_OFF_HOURS_EVOLUTION_V1"
            or material.get("phase") != workflow
            or _parse_utc(str(material.get("scheduled_for_utc", ""))) != as_of
            or material.get("adaptive_authority")
            != "SEALED_MACHINE_EVIDENCE_CONFIGURED"
            or material.get("automatic_promotion") is not False
            or material.get("paper_order_authority")
            != "NONE_CONTROL_PLANE_ONLY"
            or material.get("live_money_authority")
            != "STRUCTURALLY_FORBIDDEN"
            or material.get("broker_clients_constructed") != 0
            or material.get("orders_submitted") != 0
            or material.get("network_calls") != 0
            or material.get("secret_values_included") is not False
            or material.get("source_basis") != source_basis
            or material.get("capture_incomplete") is not library_only
            or material.get("missing_symbols") != list(normalized_missing)
            or material.get("capture_evidence_sha256")
            != capture_evidence_sha256
        ):
            raise ResearchWorkerError(
                "scheduled evolution receipt did not verify"
            )
        return decoded
    except Exception:
        try:
            from .evolution.scheduled import persist_scheduled_skip

            return persist_scheduled_skip(
                state_root=state_root,
                phase=workflow,
                scheduled_for_utc=as_of,
                reason_code="EVOLUTION_FAILURE_SKIPPED_SAFE",
                source_basis=source_basis,
                missing_symbols=normalized_missing,
                capture_evidence_sha256=capture_evidence_sha256,
            )
        except Exception:
            return _evolution_skip_fallback(
                workflow,
                reason_code="EVOLUTION_FAILURE_RECEIPT_UNAVAILABLE",
                source_basis=source_basis,
                missing_symbols=normalized_missing,
                capture_evidence_sha256=capture_evidence_sha256,
            )


def run_nightly_library_evolution_fallback(
    *,
    state_root: Path,
    as_of: datetime,
    missing_symbols: Sequence[str],
    capture_evidence_sha256: str,
) -> dict[str, object]:
    """Run the bounded accumulated-library path after capture incompleteness."""

    return _run_scheduled_evolution_sidecar(
        state_root=state_root,
        workflow="nightly",
        as_of=as_of,
        source_basis=LIBRARY_ONLY_EVOLUTION_SOURCE_BASIS,
        missing_symbols=missing_symbols,
        capture_evidence_sha256=capture_evidence_sha256,
    )


def _job_id(workflow: str, as_of: datetime, arguments: Mapping[str, object]) -> str:
    material = json.dumps(
        {
            "schema_version": SCHEMA_VERSION,
            "workflow": workflow,
            "as_of_utc": as_of.isoformat(),
            "arguments": arguments,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
        default=str,
    ).encode("utf-8")
    return "research-worker-" + hashlib.sha256(material).hexdigest()[:24]


def _envelope(
    workflow: str,
    *,
    as_of: datetime,
    identity: Mapping[str, object],
    result: Mapping[str, object],
) -> dict[str, object]:
    return {
        "schema_version": SCHEMA_VERSION,
        "job_id": _job_id(workflow, as_of, identity),
        "status": "completed",
        "reused": False,
        "result": dict(result),
        "model_or_policy_mutated": False,
        "active_model_or_policy_mutated": False,
        "worker_authority": WORKER_AUTHORITY,
        "provider_calls": 0,
        "provider_writes": 0,
        "broker_clients_created": 0,
        "orders_submitted": 0,
    }


def execute_nightly(
    *,
    state_root: Path,
    fixture_paths: Sequence[Path],
    dataset_id: str,
    as_of: datetime,
) -> dict[str, object]:
    if not fixture_paths:
        raise ResearchWorkerError("Nightly requires verified replay fixtures")
    selected_id = _validate_identifier(dataset_id, "dataset-id")
    result, latest = cast(
        tuple[Any, Path],
        _execute_meta_dataset(
            state_root=state_root,
            fixture_paths=tuple(fixture_paths),
            dataset_id=selected_id,
            as_of=as_of,
        ),
    )
    body = {
        "status": (
            "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION"
            if result.observations
            else "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION"
        ),
        "labels_finalized": len(result.observations),
        **_meta_dataset_partition(result),
        "dataset_sha256": result.dataset_sha256,
        "dataset_path": str(result.output_path),
        "latest_dataset": str(latest),
        "feature_schema": result.feature_schema,
        "paper_fills_used_as_labels": False,
        "provider_calls": 0,
        "promotion_decisions": 0,
    }
    return _envelope(
        "nightly",
        as_of=as_of,
        identity={
            "dataset_id": selected_id,
            "fixture_paths": tuple(str(path) for path in fixture_paths),
        },
        result=body,
    )


def execute_weekly(
    *,
    state_root: Path,
    fixture_paths: Sequence[Path],
    cycle_id: str,
    trial_id: str,
    test_start: datetime,
    test_end: datetime,
    seed: int,
    observations_path: Path,
    meta_cycle_id: str,
    feature_schema: Sequence[str],
    as_of: datetime,
    sentiment_decisions_path: Path | None = None,
) -> dict[str, object]:
    if not fixture_paths:
        raise ResearchWorkerError("Weekly requires verified replay fixtures")
    selected_cycle = _validate_identifier(cycle_id, "cycle-id")
    selected_trial = _validate_identifier(trial_id, "trial-id")
    selected_meta_cycle = _validate_identifier(meta_cycle_id, "meta-cycle-id")
    if not feature_schema:
        raise ResearchWorkerError("Weekly feature schema is empty")

    report, report_path, latest = cast(
        tuple[Any, Path, Path],
        _execute_offline_research(
            state_root=state_root,
            fixture_paths=tuple(fixture_paths),
            cycle_id=selected_cycle,
            trial_id=selected_trial,
            test_start=test_start,
            test_end=test_end,
            seed=seed,
            sentiment_decisions_path=sentiment_decisions_path,
        ),
    )
    research_result: dict[str, object] = {
        "status": (
            "RESEARCH_COMPLETED_NO_AUTOMATIC_PROMOTION"
            if report.status == "completed"
            else "RESEARCH_FAILED_ACCOUNTED_NO_PROMOTION"
        ),
        "trial_count": 1,
        "failed_trial_count": 0 if report.status == "completed" else 1,
        "provider_calls": 0,
        "promotion_decisions": 0,
        "edge_claim": report.evidence.edge_claim,
        "report_sha256": report.report_sha256,
        "immutable_report": str(report_path),
        "latest_report": str(latest),
    }
    trained, meta_latest, _ = cast(
        tuple[Any, Path, object],
        _execute_meta_training(
            state_root=state_root,
            observations_path=observations_path,
            cycle_id=selected_meta_cycle,
            feature_schema=tuple(feature_schema),
            as_of=as_of,
        ),
    )
    failed_meta_trials = sum(
        item.get("status") == "failed" for item in trained.report["trials"]
    )
    research_failed_trial_count = 0 if report.status == "completed" else 1
    body = {
        **research_result,
        "status": "WEEKLY_RESEARCH_AND_META_COMPLETED_NO_AUTOMATIC_PROMOTION",
        "trial_count": 1 + len(trained.report["trials"]),
        "failed_trial_count": (
            research_failed_trial_count + failed_meta_trials
        ),
        "meta_artifact_id": trained.model.artifact_id,
        "meta_artifact_sha256": trained.artifact_sha256,
        "meta_report_sha256": trained.report_sha256,
        "meta_gate_result": trained.report["gate_result"],
        "latest_meta_report": str(meta_latest),
        "candidate_artifact_created": True,
    }
    return _envelope(
        "weekly",
        as_of=as_of,
        identity={
            "cycle_id": selected_cycle,
            "trial_id": selected_trial,
            "meta_cycle_id": selected_meta_cycle,
            "fixture_paths": tuple(str(path) for path in fixture_paths),
        },
        result=body,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Autonomy-owned offline research worker",
        exit_on_error=False,
    )
    parser.add_argument("--state-root", required=True)
    subparsers = parser.add_subparsers(dest="workflow", required=True)

    nightly = subparsers.add_parser("nightly", exit_on_error=False)
    nightly.add_argument("--as-of", required=True)
    nightly_fixtures = nightly.add_mutually_exclusive_group(required=True)
    nightly_fixtures.add_argument("--fixture", action="append")
    nightly_fixtures.add_argument("--fixture-manifest")
    nightly.add_argument("--dataset-id", required=True)

    weekly = subparsers.add_parser("weekly", exit_on_error=False)
    weekly.add_argument("--as-of", required=True)
    weekly_fixtures = weekly.add_mutually_exclusive_group(required=True)
    weekly_fixtures.add_argument("--fixture", action="append")
    weekly_fixtures.add_argument("--fixture-manifest")
    weekly.add_argument("--cycle-id", required=True)
    weekly.add_argument("--trial-id", required=True)
    weekly.add_argument("--test-start", required=True)
    weekly.add_argument("--test-end", required=True)
    weekly.add_argument("--seed", required=True, type=int)
    weekly.add_argument("--sentiment-decisions")
    weekly.add_argument("--observations", required=True)
    weekly.add_argument("--meta-cycle-id", required=True)
    weekly.add_argument("--feature", action="append")
    return parser


def _fixture_paths(args: argparse.Namespace) -> tuple[Path, ...]:
    manifest_path = args.fixture_manifest
    if manifest_path is not None:
        return load_fixture_manifest(Path(manifest_path)).fixture_paths
    return tuple(Path(value).resolve() for value in args.fixture)


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = build_parser().parse_args(argv)
        state_root = Path(args.state_root).resolve()
        as_of = _parse_utc(args.as_of)
        fixtures = _fixture_paths(args)
        if args.workflow == "nightly":
            payload = execute_nightly(
                state_root=state_root,
                fixture_paths=fixtures,
                dataset_id=args.dataset_id,
                as_of=as_of,
            )
        else:
            payload = execute_weekly(
                state_root=state_root,
                fixture_paths=fixtures,
                cycle_id=args.cycle_id,
                trial_id=args.trial_id,
                test_start=_parse_utc(args.test_start),
                test_end=_parse_utc(args.test_end),
                seed=args.seed,
                observations_path=Path(args.observations).resolve(),
                meta_cycle_id=args.meta_cycle_id,
                feature_schema=tuple(args.feature or META_FEATURE_SCHEMA),
                as_of=as_of,
                sentiment_decisions_path=(
                    None
                    if args.sentiment_decisions is None
                    else Path(args.sentiment_decisions).resolve()
                ),
            )
        payload["scheduled_evolution"] = _run_scheduled_evolution_sidecar(
            state_root=state_root,
            workflow=args.workflow,
            as_of=as_of,
        )
    except Exception as exc:
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "FAILED_SAFE",
                    "error_type": type(exc).__name__,
                    "message": "offline research worker failed closed",
                    "model_or_policy_mutated": False,
                    "active_model_or_policy_mutated": False,
                    "provider_calls": 0,
                    "provider_writes": 0,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 1
    print(json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "ResearchWorkerError",
    "WORKER_AUTHORITY",
    "build_parser",
    "execute_nightly",
    "execute_weekly",
    "main",
    "run_nightly_library_evolution_fallback",
]
