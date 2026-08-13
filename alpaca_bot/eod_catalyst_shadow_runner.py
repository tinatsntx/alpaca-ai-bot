"""Brokerless publisher for the EOD catalyst shadow lane.

The runner consumes a pre-staged, canonical, lineage-bound GET-only input
bundle.  It refuses to run until a separate five-session ETF stability proof
passes.  Raw provider payloads, credentials, headlines and URLs are forbidden
from the input and output contract.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
from typing import Mapping, Sequence

from .domain import canonical_json
from .eod_catalyst_swing import (
    CatalystEvidence,
    DailyObservation,
    StockSessionEvidence,
    evaluate_session,
)
from .evidence_ledgers import EvidenceLedgerKind, ImmutableEvidenceLedger
from .evidence_advancement import (
    ETF_STABILITY_POINTER_SCHEMA,
    ETF_STABILITY_SCHEMA,
)
from .market_calendar import MarketSession
from .path_identity import canonical_path, path_has_link_component
from .research_statistics import LifetimeTrialLedger, trial_identity


INPUT_SCHEMA = "eod-liquid-catalyst-swing-input-v1"
RESULT_SCHEMA = "eod-liquid-catalyst-swing-shadow-result-v1"
FROZEN_HYPOTHESIS_SHA256 = (
    "99ee491250f580273875448a665273b4d17b820c57b9c80820770e75356cd572"
)
_MAX_INPUT_BYTES = 128 * 1024 * 1024


class EodShadowRunnerError(RuntimeError):
    """The shadow runner could not prove its fixed input or activation gate."""


def run_shadow_bundle(
    *,
    input_bundle_path: Path,
    stability_proof_path: Path,
    state_root: Path,
    expected_input_sha256: str | None = None,
) -> Mapping[str, object]:
    stability, stability_sha256 = _require_stability_proof(
        stability_proof_path, state_root=state_root
    )

    if not _sha(expected_input_sha256):
        raise EodShadowRunnerError("EOD input bundle hash is absent or invalid")
    bundle = _load_canonical(input_bundle_path, maximum=_MAX_INPUT_BYTES)
    input_bundle_sha256 = hashlib.sha256(
        (canonical_json(bundle) + "\n").encode("utf-8")
    ).hexdigest()
    if input_bundle_sha256 != expected_input_sha256:
        raise EodShadowRunnerError("EOD input bundle hash differs")
    return _evaluate_verified_bundle(
        bundle=bundle,
        input_bundle_sha256=input_bundle_sha256,
        stability=stability,
        stability_sha256=stability_sha256,
        state_root=state_root,
    )


def verify_stability_proof(
    *, stability_proof_path: Path, state_root: Path
) -> Mapping[str, object]:
    """Verify the exact activation gate without reading strategy inputs."""

    stability, stability_sha256 = _require_stability_proof(
        stability_proof_path, state_root=state_root
    )
    return {
        "status": "ETF_FIVE_SESSION_STABILITY_PROVEN",
        "artifact_sha256": stability_sha256,
        "planned_session_dates": stability.get("planned_session_dates"),
        "controlled_restart_drill_passed": True,
        "activation_authority": "SHADOW_RESEARCH_TASK_INSTALL_ONLY",
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
    }


def _require_stability_proof(
    pointer_path: Path, *, state_root: Path
) -> tuple[dict[str, object], str]:
    stability, stability_sha256 = _load_stability_proof(
        pointer_path, state_root=state_root
    )
    if stability.get("passed") is not True:
        raise EodShadowRunnerError("ETF five-session stability gate has not passed")
    sessions = stability.get("planned_session_sha256s")
    if (
        not isinstance(sessions, list)
        or len(sessions) != 5
        or any(not _sha(value) for value in sessions)
    ):
        raise EodShadowRunnerError("ETF stability proof does not contain five sessions")
    session_proofs = stability.get("session_proofs")
    if (
        not isinstance(session_proofs, list)
        or len(session_proofs) != 5
        or any(
            not isinstance(item, dict)
            or not isinstance(item.get("evidence_sha256s"), list)
            or len(item["evidence_sha256s"]) < 4
            or any(not _sha(value) for value in item["evidence_sha256s"])
            for item in session_proofs
        )
    ):
        raise EodShadowRunnerError("ETF session evidence lineage is incomplete")
    restart_drills = stability.get("restart_drills")
    if (
        not isinstance(restart_drills, list)
        or not restart_drills
        or any(
            not isinstance(item, dict)
            or not isinstance(item.get("evidence_sha256s"), list)
            or not item["evidence_sha256s"]
            or any(not _sha(value) for value in item["evidence_sha256s"])
            for item in restart_drills
        )
    ):
        raise EodShadowRunnerError("ETF restart evidence lineage is incomplete")
    if stability.get("controlled_restart_drill_passed") is not True:
        raise EodShadowRunnerError("ETF controlled restart proof is absent")
    return stability, stability_sha256


def _evaluate_verified_bundle(
    *,
    bundle: dict[str, object],
    input_bundle_sha256: str,
    stability: dict[str, object],
    stability_sha256: str,
    state_root: Path,
) -> Mapping[str, object]:
    sessions = stability.get("planned_session_sha256s")
    if not isinstance(sessions, list):
        raise EodShadowRunnerError("ETF stability lineage is invalid")
    if bundle.get("schema_version") != INPUT_SCHEMA:
        raise EodShadowRunnerError("EOD input bundle schema differs")
    if (
        bundle.get("raw_provider_payloads_included") is not False
        or bundle.get("secret_values_included") is not False
    ):
        raise EodShadowRunnerError(
            "EOD input bundle contains forbidden private material"
        )
    if bundle.get("source_authority") != "GET_ONLY":
        raise EodShadowRunnerError("EOD input bundle lost GET-only authority")
    if bundle.get("feed") != "sip":
        raise EodShadowRunnerError(
            "EOD input bundle must use delayed SIP daily evidence"
        )
    session = _session(bundle.get("official_session"))
    evaluated = _utc(bundle.get("evaluated_at_utc"), "evaluated_at_utc")
    rows = bundle.get("observations")
    if not isinstance(rows, list) or not rows:
        raise EodShadowRunnerError("EOD input bundle has no denominator observations")

    hypothesis_material = {
        "strategy_id": "EOD_LIQUID_CATALYST_SWING_V1",
        "strategy_version": "1.0.0",
        "universe_contract": "ACTIVE_US_EXCHANGE_LISTED_COMMON_STOCKS",
        "entry_contract": "NEXT_SESSION_FIRST_FRESH_IEX_QUOTE_AT_OR_AFTER_09_35_ET",
        "exit_contract": "ONE_ATR_STOP_TWO_ATR_TARGET_THREE_SESSION_TIME_EXIT",
    }
    proposal = trial_identity(hypothesis_material)
    frozen_at = _utc(
        bundle.get("hypothesis_frozen_at_utc"), "hypothesis_frozen_at_utc"
    )
    if frozen_at >= session.open_utc:
        raise EodShadowRunnerError("hypothesis was not frozen before the session")
    trial_sha = LifetimeTrialLedger(state_root).register(
        proposal_id=f"eod_swing_{session.session_date.strftime('%Y%m%d')}_{proposal[:12]}",
        proposed_at_utc=frozen_at,
        hypothesis_sha256=FROZEN_HYPOTHESIS_SHA256,
        feature_set_sha256=trial_identity({"features": "EOD_SWING_V1_FIXED"}),
        parameter_set_sha256=trial_identity({"parameters": hypothesis_material}),
        lineage_sha256s=(
            *(str(value) for value in sessions),
            FROZEN_HYPOTHESIS_SHA256,
            input_bundle_sha256,
        ),
    )
    # Parsing observations is the first access to strategy outcomes.  The fixed
    # hypothesis and this exact input have already been durably registered.
    observations = tuple(_observation(row, session) for row in rows)
    result = evaluate_session(observations, session=session, evaluated_at_utc=evaluated)
    earliest_decision = bundle.get("earliest_next_session_decision_at_utc")
    delayed = ImmutableEvidenceLedger(
        state_root, EvidenceLedgerKind.DELAYED_SIP
    ).append(
        record_type="eod_research_input",
        recorded_at_utc=evaluated,
        material={
            "feed": "sip",
            "retrieved_at_utc": _utc_text(evaluated),
            "official_close_utc": _utc_text(session.close_utc),
            "retroactive_decision_authority": False,
            "purpose": "NEXT_SESSION_RESEARCH",
            "earliest_decision_at_utc": str(earliest_decision),
            "evaluates_causal_record_sha256": None,
            "input_bundle_sha256": input_bundle_sha256,
        },
        lineage_sha256s=(trial_sha,),
    )
    payload: dict[str, object] = {
        "schema_version": RESULT_SCHEMA,
        "strategy_id": result.strategy_id,
        "strategy_version": result.strategy_version,
        "authority": result.authority,
        "session_date": result.session_date.isoformat(),
        "evaluated_at_utc": _utc_text(result.evaluated_at_utc),
        "denominator_rows": [
            {
                "symbol": row.symbol,
                "sector": row.sector,
                "accepted": row.accepted,
                "rejection_reasons": list(row.rejection_reasons),
                "feature_values": dict(row.feature_values),
                "primary_catalyst_sha256": row.primary_catalyst_sha256,
                "source_sha256s": list(row.source_sha256s),
                "row_sha256": row.row_sha256,
            }
            for row in result.denominator_rows
        ],
        "candidates": [
            {
                "rank": item.rank,
                "symbol": item.symbol,
                "catalyst_tier": item.catalyst_tier,
                "materiality_score": item.materiality_score,
                "median_dollar_volume": str(item.median_dollar_volume),
                "rvol20": str(item.rvol20),
                "session_return": str(item.session_return),
                "denominator_row_sha256": item.denominator_row_sha256,
            }
            for item in result.candidates
        ],
        "controls": dict(result.controls),
        "evidence_capacity_reached": result.evidence_capacity_reached,
        "result_sha256": result.result_sha256,
        "trial_registration_sha256": trial_sha,
        "delayed_sip_ledger_sha256": delayed.record_sha256,
        "etf_stability_proof_sha256": stability_sha256,
        "execution_authority": dict(result.execution_authority),
        "secret_values_included": False,
        "raw_provider_payloads_included": False,
        "raw_news_content_included": False,
    }
    raw = (canonical_json(payload) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    output_root = _safe_directory(
        Path(state_root)
        / "research"
        / "eod-liquid-catalyst-swing"
        / session.session_date.isoformat()
    )
    path = output_root / f"{digest}.json"
    _write_once(path, raw)
    return {
        "status": "COMPLETED_SHADOW",
        "artifact_sha256": digest,
        "artifact_path": str(path),
        **payload,
    }


def _session(value: object) -> MarketSession:
    if not isinstance(value, dict):
        raise EodShadowRunnerError("official session is invalid")
    return MarketSession(
        session_date=date.fromisoformat(str(value.get("session_date"))),
        open_utc=_utc(value.get("open_utc"), "open_utc"),
        close_utc=_utc(value.get("close_utc"), "close_utc"),
        calendar_name=str(value.get("calendar_name")),
        calendar_version=str(value.get("calendar_version")),
        source=str(value.get("source")),
        is_early_close=value.get("is_early_close") is True,
    )


def _observation(value: object, session: MarketSession) -> StockSessionEvidence:
    if not isinstance(value, dict):
        raise EodShadowRunnerError("stock observation is invalid")
    history = value.get("history")
    catalysts = value.get("catalysts")
    if not isinstance(history, list) or not isinstance(catalysts, list):
        raise EodShadowRunnerError("stock observation evidence is incomplete")
    return StockSessionEvidence(
        symbol=str(value.get("symbol")),
        session=session,
        asset_status=str(value.get("asset_status")),
        asset_classification=str(value.get("asset_classification")),
        exchange=str(value.get("exchange")),
        tradable=value.get("tradable") is True,
        symbol_change_status=str(value.get("symbol_change_status")),
        corporate_action_status=str(value.get("corporate_action_status")),
        history=tuple(
            DailyObservation(
                date.fromisoformat(str(row["session_date"])),
                Decimal(str(row["open"])),
                Decimal(str(row["high"])),
                Decimal(str(row["low"])),
                Decimal(str(row["close"])),
                Decimal(str(row["volume"])),
                _utc(row["available_at_utc"], "bar available_at_utc"),
                str(row["source_sha256"]),
                str(row.get("feed", "sip")),
                row.get("official_session") is True,
            )
            for row in history
            if isinstance(row, dict)
        ),
        catalysts=tuple(
            CatalystEvidence(
                str(row["article_id"]),
                str(row["source_tier"]),
                int(row["catalyst_tier"]),
                int(row["materiality_score"]),
                _utc(row["created_at_utc"], "news created_at_utc"),
                _utc(row["updated_at_utc"], "news updated_at_utc"),
                _utc(row["available_at_utc"], "news available_at_utc"),
                str(row["classification"]),
                str(row["correction_status"]),
                row.get("filing_based_claim") is True,
                row.get("sec_corroborated") is True,
                None
                if row.get("sec_available_at_utc") is None
                else _utc(row["sec_available_at_utc"], "sec available_at_utc"),
                None
                if row.get("adverse_classification") is None
                else str(row["adverse_classification"]),
                tuple(str(item) for item in row.get("source_sha256s", [])),
            )
            for row in catalysts
            if isinstance(row, dict)
        ),
        sector=None if value.get("sector") is None else str(value.get("sector")),
        source_sha256s=tuple(str(item) for item in value.get("source_sha256s", [])),
    )


def _load_canonical(path: Path, *, maximum: int) -> dict[str, object]:
    selected = canonical_path(path)
    if (
        path_has_link_component(selected)
        or selected.is_symlink()
        or not selected.is_file()
    ):
        raise EodShadowRunnerError("input evidence path is unavailable or unsafe")
    raw = selected.read_bytes()
    if not 1 <= len(raw) <= maximum:
        raise EodShadowRunnerError("input evidence size is outside its bound")
    try:
        value = json.loads(raw.decode("utf-8"), parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EodShadowRunnerError("input evidence is invalid JSON") from exc
    if not isinstance(value, dict) or raw != (canonical_json(value) + "\n").encode(
        "utf-8"
    ):
        raise EodShadowRunnerError("input evidence is not canonical JSON")
    return value


def _load_stability_proof(
    pointer_path: Path, *, state_root: Path
) -> tuple[dict[str, object], str]:
    pointer = _load_canonical(pointer_path, maximum=64 * 1024)
    if pointer.get("schema_version") != ETF_STABILITY_POINTER_SCHEMA:
        raise EodShadowRunnerError("ETF stability pointer schema differs")
    claimed = pointer.get("artifact_sha256")
    if not _sha(claimed):
        raise EodShadowRunnerError("ETF stability pointer hash is invalid")
    artifact_value = pointer.get("artifact_path")
    if not isinstance(artifact_value, str) or not artifact_value:
        raise EodShadowRunnerError("ETF stability pointer path is invalid")
    root = canonical_path(Path(state_root) / "research" / "etf-stability")
    artifact = canonical_path(Path(artifact_value))
    if artifact.parent != root or artifact.name != f"{claimed}.json":
        raise EodShadowRunnerError("ETF stability pointer escaped its fixed root")
    proof = _load_canonical(artifact, maximum=2 * 1024 * 1024)
    raw = (canonical_json(proof) + "\n").encode("utf-8")
    if hashlib.sha256(raw).hexdigest() != claimed:
        raise EodShadowRunnerError("ETF stability proof hash differs")
    if proof.get("schema_version") != ETF_STABILITY_SCHEMA:
        raise EodShadowRunnerError("ETF stability proof schema differs")
    return proof, claimed


def _safe_directory(path: Path) -> Path:
    selected = canonical_path(path)
    if path_has_link_component(selected):
        raise EodShadowRunnerError("output path traverses a link")
    selected.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(selected) or not selected.is_dir():
        raise EodShadowRunnerError("output path is unsafe")
    return selected


def _write_once(path: Path, raw: bytes) -> None:
    if path.exists():
        if path.is_symlink() or path.read_bytes() != raw:
            raise EodShadowRunnerError("immutable result conflicts")
        return
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())


def _utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise EodShadowRunnerError(f"{name} must be canonical UTC")
    try:
        return datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise EodShadowRunnerError(f"{name} is invalid") from exc


def _utc_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _sha(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="publish one brokerless EOD catalyst shadow result"
    )
    parser.add_argument("--input-bundle", type=Path)
    parser.add_argument("--input-bundle-sha256")
    parser.add_argument("--stability-proof", type=Path, required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--verify-stability-only", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        if arguments.verify_stability_only:
            if arguments.input_bundle is not None:
                raise EodShadowRunnerError(
                    "proof-only validation cannot read a strategy input bundle"
                )
            result = verify_stability_proof(
                stability_proof_path=arguments.stability_proof,
                state_root=arguments.state_root,
            )
        else:
            if arguments.input_bundle is None:
                raise EodShadowRunnerError("EOD input bundle is required")
            result = run_shadow_bundle(
                input_bundle_path=arguments.input_bundle,
                stability_proof_path=arguments.stability_proof,
                state_root=arguments.state_root,
                expected_input_sha256=arguments.input_bundle_sha256,
            )
    except Exception as error:
        result = {
            "status": "BLOCKED_SAFE",
            "reason_code": type(error).__name__,
            "exception_message_recorded": False,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "live_money": "STRUCTURALLY_FORBIDDEN",
        }
        print(canonical_json(result), flush=True)
        return 3
    print(canonical_json(result), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
