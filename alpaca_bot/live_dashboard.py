"""Continuously refreshed, loopback-only operator dashboard entry point.

This module intentionally lives outside the sealed command-line baseline.  It
reuses the existing read-only status projection and refreshes it for every
dashboard request.  It has no execution adapter, broker client, or order-entry
route.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Mapping, Sequence

from .cli import _status_payload
from .dashboard import DashboardState, build_server
from .evaluation_runner import EvaluationRunnerError, load_latest_evaluation
from .production_session_market_data import (
    HYBRID_MODE,
    ProductionSessionMarketDataError,
    load_verified_hybrid_health,
)


def _absolute_without_resolution(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _path_has_link_component(path: Path) -> bool:
    candidate = _absolute_without_resolution(path)
    for component in tuple(reversed(candidate.parents)) + (candidate,):
        try:
            component.lstat()
        except FileNotFoundError:
            continue
        except OSError:
            return True
        if component.is_symlink():
            return True
        is_junction = getattr(component, "is_junction", None)
        if callable(is_junction) and is_junction():
            return True
    return False


def _invalid_evaluation_projection() -> Mapping[str, object]:
    return {
        "status": "EVIDENCE_INVALID",
        "gate_result": "FAIL_TO_ADVANCE",
        "edge_claim": "NO_EDGE_CLAIM",
        "adaptive_model_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "artifact_sha256": None,
        "bundle_sha256": None,
        "input_manifest_sha256": None,
        "evaluator_implementation_sha256": None,
    }


def _hybrid_market_projection(state_root: Path) -> Mapping[str, object] | None:
    """Project verified local stream health into the dashboard schema."""

    health_path = state_root / "session_market_data" / "latest_health.json"
    try:
        health_path.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        pass
    try:
        health = load_verified_hybrid_health(health_path)
    except ProductionSessionMarketDataError:
        return {
            "mode": HYBRID_MODE,
            "feed": "IEX",
            "feed_status": "HEALTH_EVIDENCE_INVALID",
            "session": "UNKNOWN",
            "stream_status": "UNKNOWN",
            "decision_authority": "UNKNOWN",
            "quote_authority": "FIXED_ORIGIN_IEX_REST",
            "connection_evidence_level": "UNKNOWN",
            "startup_bound": False,
            "degraded_reason": "HEALTH_EVIDENCE_INVALID",
            "data_freshness": {
                "status": "UNKNOWN",
                "age_seconds": None,
                "observed_at_utc": None,
            },
        }

    received = tuple(
        item.bar_last_received_at_utc
        for item in health.per_symbol_freshness
        if isinstance(item.bar_last_received_at_utc, datetime)
    )
    freshest = max(received) if received else None
    age_seconds = (
        None
        if freshest is None
        else max(0.0, (health.observed_at_utc - freshest).total_seconds())
    )
    return {
        "mode": health.mode,
        "feed": "IEX",
        "feed_status": (
            "STREAM_ASSISTED"
            if health.stream_ready
            else "REST_AUTHORITATIVE_FALLBACK"
        ),
        "session": (
            "UNBOUND" if health.session_date is None else health.session_date.isoformat()
        ),
        "stream_status": health.stream_status,
        "decision_authority": health.decision_authority,
        "quote_authority": health.quote_authority,
        "connection_evidence_level": health.connection_evidence_level,
        "startup_bound": health.startup_bound,
        "degraded_reason": health.degraded_reason,
        "data_freshness": {
            "status": (
                "STREAM_FRESH"
                if health.stream_ready
                else "REST_AUTHORITATIVE_FALLBACK"
            ),
            "age_seconds": age_seconds,
            "observed_at_utc": health.observed_at_utc.isoformat(),
        },
    }


def _evaluation_projection(state_root: Path) -> Mapping[str, object] | None:
    """Return only independently verified, execution-free evaluation status."""

    latest = state_root / "research" / "evaluations" / "latest.json"
    try:
        latest.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        return _invalid_evaluation_projection()
    try:
        evaluation = load_latest_evaluation(state_root)
    except EvaluationRunnerError:
        return _invalid_evaluation_projection()
    return {
        "status": "AVAILABLE",
        "gate_result": evaluation.gate_result,
        "edge_claim": "NO_EDGE_CLAIM",
        "adaptive_model_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "artifact_sha256": evaluation.artifact_sha256,
        "bundle_sha256": evaluation.bundle_sha256,
        "input_manifest_sha256": evaluation.input_manifest_sha256,
        "evaluator_implementation_sha256": (
            evaluation.evaluator_implementation_sha256
        ),
    }


def build_live_state(state_root: Path) -> DashboardState:
    """Build a last-known-good dashboard view backed by local runtime files."""

    root = _absolute_without_resolution(state_root)
    if _path_has_link_component(root):
        invalid = {
            "status": "EVIDENCE_INVALID",
            "reason_code": "STATE_ROOT_LINK_FORBIDDEN",
            "evaluation": dict(_invalid_evaluation_projection()),
        }
        return DashboardState(snapshot=invalid, snapshot_loader=lambda: invalid)

    def load() -> dict[str, object]:
        payload = _status_payload(root)
        market = _hybrid_market_projection(root)
        if market is not None:
            payload["market"] = dict(market)
        evaluation = _evaluation_projection(root)
        if evaluation is not None:
            payload["evaluation"] = dict(evaluation)
        return payload

    return DashboardState(snapshot=load(), snapshot_loader=load)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="serve the live local dashboard")
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--snapshot-only", action="store_true", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    state = build_live_state(args.state_root)
    if args.snapshot_only:
        print(json.dumps(state.sanitized(), sort_keys=True, separators=(",", ":")))
        return 0

    server, _, _ = build_server(
        state,
        host=args.host,
        port=args.port,
        allow_controls=False,
    )
    host, port = server.server_address[:2]
    print(
        json.dumps(
            {
                "status": "SERVING_LIVE_READ_ONLY",
                "url": f"http://{host}:{port}/",
                "loopback_only": True,
                "order_entry": False,
                "controls_enabled": False,
                "refresh_source": "LOCAL_RUNTIME_ARTIFACTS",
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised through main
    raise SystemExit(main())
