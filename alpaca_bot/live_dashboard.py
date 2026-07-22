"""Continuously refreshed, loopback-only operator dashboard entry point.

This module intentionally lives outside the sealed command-line baseline.  It
reuses the existing read-only status projection and refreshes it for every
dashboard request.  It has no execution adapter, broker client, or order-entry
route.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from datetime import date, datetime
from pathlib import Path
from typing import Mapping, Sequence

from .cli import _status_payload
from .dashboard import DashboardState, build_server
from .dynamic_provider_scanner import (
    DynamicProviderScanError,
    load_latest_provider_scan_audit,
)
from .dynamic_watchlist import DynamicWatchlistError, load_latest_watchlist
from .evaluation_runner import EvaluationRunnerError, load_latest_evaluation
from .path_identity import canonical_path, path_has_link_component
from .production_session_market_data import (
    HYBRID_MODE,
    ProductionSessionMarketDataError,
    load_verified_hybrid_health,
)


def _absolute_without_resolution(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _path_has_link_component(path: Path) -> bool:
    return path_has_link_component(path)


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


def _invalid_watchlist_projection() -> Mapping[str, object]:
    return {
        "status": "EVIDENCE_INVALID",
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": "UNKNOWN",
        "artifact_sha256": None,
        "provider_scan_artifact_sha256": None,
        "provider_scan_reason_codes": [],
        "evidence_classification": "UNKNOWN",
        "capture_architecture": "UNKNOWN",
        "cutoff_capture_complete": False,
        "denominator_source": "EVIDENCE_INVALID",
        "session_date": None,
        "premarket_observation_start_utc": None,
        "watchlist_cutoff_utc": None,
        "watchlist_valid_from_utc": None,
        "watchlist_expires_at_utc": None,
        "base_universe_count": None,
        "observation_count": None,
        "eligible_count": None,
        "final_watchlist_count": None,
        "retained_eligible_count": None,
        "final_top_five_symbols": [],
        "rejection_counts_by_reason": {},
        "entitlement": {
            "market_data_plan": "UNKNOWN",
            "real_time_equity_feed": "UNKNOWN",
            "scanner_data_status": "UNKNOWN",
            "promotion_eligibility": "INELIGIBLE_EVIDENCE_INVALID",
        },
        "candidates": [],
        "execution_authority": {
            "individual_stock_paper_orders": "DISABLED",
            "live_money": "STRUCTURALLY_FORBIDDEN",
        },
    }


def _exact_session_date(value: object, name: str) -> date:
    if not isinstance(value, str):
        raise DynamicWatchlistError(f"{name} is invalid")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise DynamicWatchlistError(f"{name} is invalid") from exc
    if parsed.isoformat() != value:
        raise DynamicWatchlistError(f"{name} is noncanonical")
    return parsed


def _provider_rejection_counts(audit: Mapping[str, object]) -> dict[str, int]:
    denominator = audit.get("full_denominator")
    if not isinstance(denominator, Mapping):
        raise DynamicWatchlistError("provider denominator is invalid")
    combined: Counter[str] = Counter()
    for field in (
        "scanner_rejection_counts_by_reason",
        "watchlist_rejection_counts_by_reason",
    ):
        values = denominator.get(field)
        if not isinstance(values, Mapping):
            raise DynamicWatchlistError("provider rejection counts are invalid")
        for reason, count in values.items():
            if (
                not isinstance(reason, str)
                or isinstance(count, bool)
                or not isinstance(count, int)
                or count < 0
            ):
                raise DynamicWatchlistError("provider rejection count is invalid")
            combined[reason] += count
    return dict(sorted(combined.items()))


def _blocked_provider_projection(
    audit: Mapping[str, object], *, artifact_sha256: str
) -> Mapping[str, object]:
    if audit.get("status") != "BLOCKED":
        raise DynamicWatchlistError("provider status is invalid")
    entitlement = audit.get("entitlement")
    denominator = audit.get("full_denominator")
    execution = audit.get("execution_authority")
    reasons = audit.get("reason_codes")
    if (
        not isinstance(entitlement, Mapping)
        or not isinstance(denominator, Mapping)
        or not isinstance(execution, Mapping)
        or not isinstance(reasons, Sequence)
        or isinstance(reasons, (str, bytes, bytearray))
        or not all(isinstance(reason, str) for reason in reasons)
    ):
        raise DynamicWatchlistError("blocked provider evidence is invalid")
    return {
        "status": "BLOCKED",
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": entitlement.get("real_time_equity_feed"),
        "artifact_sha256": None,
        "provider_scan_artifact_sha256": artifact_sha256,
        "provider_scan_reason_codes": list(reasons),
        "evidence_classification": audit.get("evidence_classification"),
        "capture_architecture": audit.get("capture_architecture"),
        "cutoff_capture_complete": audit.get("cutoff_capture_complete"),
        "denominator_source": "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR",
        "session_date": audit.get("session_date"),
        "premarket_observation_start_utc": None,
        "watchlist_cutoff_utc": audit.get("watchlist_cutoff_utc"),
        "watchlist_valid_from_utc": None,
        "watchlist_expires_at_utc": None,
        "base_universe_count": denominator.get("base_universe_count"),
        "observation_count": denominator.get("observation_count"),
        "eligible_count": None,
        "final_watchlist_count": None,
        "retained_eligible_count": None,
        "final_top_five_symbols": [],
        "rejection_counts_by_reason": _provider_rejection_counts(audit),
        "entitlement": dict(entitlement),
        "candidates": [],
        "execution_authority": {
            "individual_stock_paper_orders": execution.get(
                "individual_stock_paper_orders"
            ),
            "live_money": execution.get("live_money"),
            "broker_clients": execution.get("broker_clients_created"),
            "order_intents": execution.get("order_intents_created"),
            "client_order_ids": execution.get("client_order_ids_created"),
            "submissions": execution.get("orders_submitted"),
            "cancellations": execution.get("orders_canceled"),
            "replacements": execution.get("orders_replaced"),
            "position_mutations": execution.get("position_mutations"),
        },
    }


def _watchlist_candidate_projection(value: object) -> dict[str, object] | None:
    if not isinstance(value, Mapping) or value.get("selected") is not True:
        return None
    rank = value.get("rank")
    if isinstance(rank, bool) or not isinstance(rank, int) or not 1 <= rank <= 5:
        raise DynamicWatchlistError("selected watchlist rank is invalid")
    catalyst = value.get("catalyst")
    if catalyst is not None and not isinstance(catalyst, Mapping):
        raise DynamicWatchlistError("selected watchlist catalyst is invalid")
    catalyst_source = catalyst if isinstance(catalyst, Mapping) else {}
    reasons = value.get("rejection_reasons", ())
    if not isinstance(reasons, Sequence) or isinstance(
        reasons, (str, bytes, bytearray)
    ):
        raise DynamicWatchlistError("selected watchlist reasons are invalid")
    return {
        "symbol": value.get("symbol"),
        "rank": rank,
        "feed": value.get("feed"),
        "price": value.get("premarket_reference_price"),
        "prior_official_close": value.get("prior_official_close"),
        "premarket_reference_price": value.get("premarket_reference_price"),
        "premarket_gap_pct": value.get("premarket_gap_pct"),
        "premarket_share_volume": value.get("premarket_share_volume"),
        "premarket_dollar_volume": value.get("premarket_dollar_volume"),
        "same_time_premarket_rvol_20": value.get(
            "same_time_premarket_rvol_20"
        ),
        "atr_pct_20": value.get("atr_pct_20"),
        "spread_bps_at_cutoff": value.get("spread_bps_at_cutoff"),
        "catalyst": {
            "event_type": catalyst_source.get("event_type"),
            "materiality": catalyst_source.get("materiality"),
            "source_tier": catalyst_source.get("source_tier"),
            "first_available_at_utc": catalyst_source.get(
                "first_available_at_utc"
            ),
            "headline_hash": catalyst_source.get("headline_hash"),
            "contradiction_status": catalyst_source.get(
                "contradiction_status"
            ),
            "manipulation_risk": catalyst_source.get("manipulation_risk"),
        },
        "sector": value.get("sector"),
        "concentration_cluster": value.get("concentration_cluster"),
        "shadow_outcome": value.get("shadow_outcome"),
        "no_trade_reason": value.get("no_trade_reason"),
        "rejection_reasons": [str(reason) for reason in reasons],
    }


def _premarket_watchlist_projection(
    state_root: Path,
) -> Mapping[str, object] | None:
    """Return the newest verified watchlist/provider-scan shadow evidence."""

    watchlist_pointer = (
        state_root / "research" / "dynamic_watchlists" / "latest.json"
    )
    provider_pointer = (
        state_root / "research" / "dynamic_provider_scans" / "latest.json"
    )

    def pointer_is_present(path: Path) -> bool:
        try:
            path.lstat()
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise DynamicWatchlistError("latest evidence pointer is invalid") from exc
        if _path_has_link_component(path) or not path.is_file():
            raise DynamicWatchlistError("latest evidence pointer is invalid")
        return True

    try:
        has_watchlist = pointer_is_present(watchlist_pointer)
        has_provider = pointer_is_present(provider_pointer)
        if not has_watchlist and not has_provider:
            return None
        document = load_latest_watchlist(state_root) if has_watchlist else None
        provider = (
            load_latest_provider_scan_audit(state_root) if has_provider else None
        )
        provider_audit = None if provider is None else provider.audit
        if document is None and provider_audit is None:
            return None

        watchlist_date = (
            None
            if document is None
            else _exact_session_date(
                document.get("session_date"), "latest watchlist session"
            )
        )
        provider_date = (
            None
            if provider_audit is None
            else _exact_session_date(
                provider_audit.get("session_date"), "latest provider session"
            )
        )
        provider_is_current = provider_date is not None and (
            watchlist_date is None or provider_date >= watchlist_date
        )
        if provider_is_current and provider_audit is not None:
            provider_status = provider_audit.get("status")
            if provider_status == "BLOCKED":
                return _blocked_provider_projection(
                    provider_audit,
                    artifact_sha256=provider.artifact_sha256,
                )
            if provider_status != "COMPLETED":
                raise DynamicWatchlistError("latest provider status is invalid")
            if document is None or watchlist_date != provider_date:
                raise DynamicWatchlistError(
                    "completed provider scan has no paired watchlist"
                )
            if provider_audit.get("watchlist_artifact_sha256") != document.get(
                "artifact_sha256"
            ):
                raise DynamicWatchlistError(
                    "provider scan and watchlist hashes do not match"
                )

        if document is None:
            raise DynamicWatchlistError("latest watchlist is unavailable")
        if document.get("schema_version") != "dynamic-catalyst-watchlist-v1":
            raise DynamicWatchlistError("latest watchlist schema is invalid")
        entitlement = document.get("entitlement")
        candidates = document.get("candidates")
        symbols = document.get("final_top_five_symbols")
        rejection_counts = document.get("rejection_counts_by_reason")
        if not isinstance(entitlement, Mapping):
            raise DynamicWatchlistError("latest watchlist entitlement is invalid")
        if not isinstance(candidates, Sequence) or isinstance(
            candidates, (str, bytes, bytearray)
        ):
            raise DynamicWatchlistError("latest watchlist candidates are invalid")
        if not isinstance(symbols, Sequence) or isinstance(
            symbols, (str, bytes, bytearray)
        ):
            raise DynamicWatchlistError("latest watchlist symbols are invalid")
        if not isinstance(rejection_counts, Mapping):
            raise DynamicWatchlistError("latest watchlist rejections are invalid")
        projected_candidates = [
            projected
            for candidate in candidates
            if (projected := _watchlist_candidate_projection(candidate)) is not None
        ]
        projected_candidates.sort(key=lambda item: int(item["rank"]))
        if len(projected_candidates) > 5:
            raise DynamicWatchlistError("latest watchlist exceeds five symbols")
        final_count = document.get("final_watchlist_count")
        eligible_count = document.get("eligible_count")
        retained_count = (
            eligible_count - final_count
            if isinstance(eligible_count, int)
            and not isinstance(eligible_count, bool)
            and isinstance(final_count, int)
            and not isinstance(final_count, bool)
            and eligible_count >= final_count
            else None
        )
        projection = {
            "status": document.get("status"),
            "authority": document.get("authority"),
            "edge_claim": document.get("edge_claim"),
            "feed": entitlement.get("real_time_equity_feed"),
            "artifact_sha256": document.get("artifact_sha256"),
            "provider_scan_artifact_sha256": None,
            "provider_scan_reason_codes": [],
            "evidence_classification": "WATCHLIST_INPUT_ONLY",
            "capture_architecture": "NOT_RECORDED_IN_WATCHLIST",
            "cutoff_capture_complete": None,
            "denominator_source": "WATCHLIST_OBSERVATIONS_ONLY",
            "session_date": document.get("session_date"),
            "premarket_observation_start_utc": document.get(
                "premarket_observation_start_utc"
            ),
            "watchlist_cutoff_utc": document.get("watchlist_cutoff_utc"),
            "watchlist_valid_from_utc": document.get(
                "watchlist_valid_from_utc"
            ),
            "watchlist_expires_at_utc": document.get(
                "watchlist_expires_at_utc"
            ),
            "base_universe_count": document.get("base_universe_count"),
            "observation_count": document.get("base_universe_count"),
            "eligible_count": eligible_count,
            "final_watchlist_count": final_count,
            "retained_eligible_count": retained_count,
            "final_top_five_symbols": [str(symbol) for symbol in symbols],
            "rejection_counts_by_reason": {
                str(reason): count for reason, count in rejection_counts.items()
            },
            "entitlement": {
                "market_data_plan": entitlement.get("market_data_plan"),
                "real_time_equity_feed": entitlement.get(
                    "real_time_equity_feed"
                ),
                "websocket_symbol_limit": entitlement.get(
                    "websocket_symbol_limit"
                ),
                "screener_access": entitlement.get("screener_access"),
                "news_access": entitlement.get("news_access"),
                "historical_limitations": entitlement.get(
                    "historical_limitations"
                ),
                "observed_at_utc": entitlement.get("observed_at_utc"),
                "scanner_data_status": entitlement.get("scanner_data_status"),
                "promotion_eligibility": entitlement.get(
                    "promotion_eligibility"
                ),
            },
            "candidates": projected_candidates,
            "execution_authority": {
                key: document.get("execution_authority", {}).get(key)
                for key in (
                    "individual_stock_paper_orders",
                    "gap_down_execution",
                    "live_money",
                    "broker_clients",
                    "order_intents",
                    "client_order_ids",
                    "submissions",
                    "cancellations",
                    "replacements",
                    "position_mutations",
                )
                if isinstance(document.get("execution_authority"), Mapping)
            },
        }
        if provider_is_current and provider_audit is not None and provider is not None:
            denominator = provider_audit.get("full_denominator")
            reasons = provider_audit.get("reason_codes")
            if (
                not isinstance(denominator, Mapping)
                or not isinstance(reasons, Sequence)
                or isinstance(reasons, (str, bytes, bytearray))
                or not all(isinstance(reason, str) for reason in reasons)
            ):
                raise DynamicWatchlistError("provider scan projection is invalid")
            projection.update(
                {
                    "provider_scan_artifact_sha256": provider.artifact_sha256,
                    "provider_scan_reason_codes": list(reasons),
                    "evidence_classification": provider_audit.get(
                        "evidence_classification"
                    ),
                    "capture_architecture": provider_audit.get(
                        "capture_architecture"
                    ),
                    "cutoff_capture_complete": provider_audit.get(
                        "cutoff_capture_complete"
                    ),
                    "denominator_source": (
                        "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR"
                    ),
                    "base_universe_count": denominator.get(
                        "base_universe_count"
                    ),
                    "observation_count": denominator.get("observation_count"),
                    "rejection_counts_by_reason": _provider_rejection_counts(
                        provider_audit
                    ),
                }
            )
        return projection
    except (
        DynamicProviderScanError,
        DynamicWatchlistError,
        OSError,
        TypeError,
        ValueError,
    ):
        return _invalid_watchlist_projection()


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

    selected_root = _absolute_without_resolution(state_root)
    if _path_has_link_component(selected_root):
        invalid = {
            "status": "EVIDENCE_INVALID",
            "reason_code": "STATE_ROOT_LINK_FORBIDDEN",
            "evaluation": dict(_invalid_evaluation_projection()),
            "premarket_watchlist": dict(_invalid_watchlist_projection()),
        }
        return DashboardState(snapshot=invalid, snapshot_loader=lambda: invalid)
    root = canonical_path(selected_root)

    def load() -> dict[str, object]:
        payload = _status_payload(root)
        market = _hybrid_market_projection(root)
        if market is not None:
            payload["market"] = dict(market)
        evaluation = _evaluation_projection(root)
        if evaluation is not None:
            payload["evaluation"] = dict(evaluation)
        watchlist = _premarket_watchlist_projection(root)
        if watchlist is not None:
            payload["premarket_watchlist"] = dict(watchlist)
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
