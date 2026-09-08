"""Scanner-specific operational evidence, never authority from summary booleans.

The operator's offline builder takes only content hashes. It replays retained
market events, authenticates native terminal receipts against their database,
and follows Render's actual interruption/reconciliation chain. An old ETF
summary, a synthetic fixture alone, or an unlinked restart claim cannot pass.
"""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from typing import Any, Mapping

from .autonomy import POLICY_HASH, STRATEGY_ID
from .autonomous_session import (
    FROZEN_UNIVERSE,
    SESSION_ENGINE_VERSION,
    _prior_session_recovery_strategy_config,
)
from .data import canonical_json
from .fixture_io import load_replay_fixture
from .market_calendar import MarketSession, OfficialSessionCalendar
from .path_identity import path_has_link_component
from .domain import stable_digest, TERMINAL_ORDER_STATES
from . import session_evidence_integrity as integrity


SCHEMA = "render-scanner-five-session-proof-v1"
PRODUCER = "AAB4_SCANNER_STABILITY_BUILDER_V1"
POINTER_SCHEMA = "render-scanner-five-session-pointer-v1"
MAX_SECONDS = 45.0
MAX_REFERENCES = 2048
_INCIDENT_KINDS = frozenset(
    {
        "session_engine_failure",
        "session_controller_authority_revoked",
        "session_execution_fence_loss",
    }
)
_HASH = re.compile(r"[0-9a-f]{64}")
_NO_LIVE = "STRUCTURALLY_FORBIDDEN"
_ROOT = Path("research/scanner-stability")
_INPUTS = Path("research/scanner-stability-inputs")


class ScannerStabilityError(RuntimeError):
    def __init__(self, stage: str) -> None:
        self.reason_code = "SCANNER_STABILITY_" + stage
        super().__init__(self.reason_code)


def _hash(value: object) -> str:
    if not isinstance(value, str) or _HASH.fullmatch(value) is None:
        raise ScannerStabilityError("REFERENCE_INVALID")
    return value


def _timestamp(value: object) -> datetime:
    if isinstance(value, Mapping):
        value = value.get("$datetime_utc")
    try:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if result.tzinfo is None or result.utcoffset() != timedelta(0):
            raise ValueError
        return result.astimezone(UTC)
    except (TypeError, ValueError) as exc:
        raise ScannerStabilityError("TIME_INVALID") from exc


def _zero_quantity(value: object) -> bool:
    if not isinstance(value, dict) or set(value) != {"$decimal"}:
        return False
    try:
        quantity = Decimal(value["$decimal"])
        return quantity.is_finite() and quantity == 0
    except (TypeError, ValueError, InvalidOperation):
        return False


def _raw(root: Path, relative: Path, maximum: int = 1024 * 1024) -> bytes:
    path = root / relative
    if (
        relative.is_absolute()
        or ".." in relative.parts
        or path_has_link_component(path)
    ):
        raise ScannerStabilityError("PATH_UNSAFE")
    try:
        before = path.stat()
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or not 1 <= before.st_size <= maximum
        ):
            raise ScannerStabilityError("INPUT_BOUNDS")
        raw = path.read_bytes()
        after = path.stat()
        if (before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_ino,
            len(raw),
            after.st_mtime_ns,
        ):
            raise ScannerStabilityError("INPUT_CHANGED")
        return raw
    except OSError as exc:
        raise ScannerStabilityError("INPUT_UNAVAILABLE") from exc


def _document(raw: bytes) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise ScannerStabilityError("JSON_INVALID") from exc
    if not isinstance(value, dict) or raw != (canonical_json(value) + "\n").encode():
        raise ScannerStabilityError("JSON_NONCANONICAL")
    return value


def _input(
    root: Path, kind: str, digest: object, *, maximum: int = 1024 * 1024
) -> tuple[Path, bytes]:
    digest = _hash(digest)
    relative = _INPUTS / kind / f"{digest}.json"
    raw = _raw(root, relative, maximum)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ScannerStabilityError("INPUT_HASH_MISMATCH")
    return root / relative, raw


def _connection(root: Path, relative: str) -> sqlite3.Connection:
    path = root / relative
    if path_has_link_component(path) or not path.is_file():
        raise ScannerStabilityError("DATABASE_UNAVAILABLE")
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    sql_deadline = time.monotonic() + 5.0
    db.set_progress_handler(lambda: int(time.monotonic() >= sql_deadline), 1000)
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def _calendar(root: Path, digest: object) -> OfficialSessionCalendar:
    _, raw = _input(root, "calendar", digest, maximum=64 * 1024)
    document = _document(raw)
    if set(document) != {
        "calendar_name",
        "calendar_version",
        "source",
        "covered_dates",
        "sessions",
    }:
        raise ScannerStabilityError("CALENDAR_SCHEMA")
    if (
        document["calendar_name"] != "XNYS"
        or document["source"] != "alpaca_paper_v2_calendar"
        or re.fullmatch(r"alpaca_v2_[0-9a-f]{20}", str(document["calendar_version"]))
        is None
    ):
        raise ScannerStabilityError("CALENDAR_PRODUCER")
    coverage = [date.fromisoformat(item) for item in document["covered_dates"]]
    if not 5 <= len(coverage) <= 31 or len(set(coverage)) != len(coverage):
        raise ScannerStabilityError("CALENDAR_COVERAGE")
    if sorted(coverage) != [
        min(coverage) + timedelta(days=index) for index in range(len(coverage))
    ]:
        raise ScannerStabilityError("CALENDAR_COVERAGE")
    sessions = []
    for row in document["sessions"]:
        session_date = row["session_date"]
        if isinstance(session_date, dict):
            session_date = session_date["$date"]
        sessions.append(
            MarketSession(
                date.fromisoformat(session_date),
                _timestamp(row["open_utc"]),
                _timestamp(row["close_utc"]),
                row["calendar_name"],
                row["calendar_version"],
                row["source"],
                row["is_early_close"],
            )
        )
    return OfficialSessionCalendar(
        sessions,
        covered_dates=coverage,
        calendar_name=document["calendar_name"],
        calendar_version=document["calendar_version"],
        source=document["source"],
    )


def _envelope(root: Path, kind: str, digest: object) -> dict[str, Any]:
    digest = _hash(digest)
    if re.fullmatch(r"[a-z][a-z0-9_]{2,47}", kind) is None:
        raise ScannerStabilityError("REFERENCE_KIND")
    raw = _raw(
        root, Path("autonomy/session_evidence") / kind / digest[:2] / f"{digest}.json"
    )
    document = _document(raw)
    if (
        hashlib.sha256(raw).hexdigest() != digest
        or set(document)
        != {"schema_version", "kind", "payload", "live_money_authority"}
        or document["schema_version"] != integrity.SESSION_EVIDENCE_SCHEMA
        or document["kind"] != kind
        or document["live_money_authority"] != _NO_LIVE
        or not isinstance(document["payload"], dict)
    ):
        raise ScannerStabilityError("RECEIPT_INTEGRITY")
    return document["payload"]


def _source_hashes(value: object) -> set[str]:
    hashes: set[str] = set()
    if isinstance(value, dict):
        if ("event_id" in value and ("start_at" in value or "bid" in value)) or (
            "feature_id" in value and "name" in value
        ):
            hashes.add(hashlib.sha256(canonical_json(value).encode()).hexdigest())
        for key, child in value.items():
            if key in {"source_record_sha256s", "source_record_sha256"} or (
                key == "record_sha256" and "source_kind" in value
            ):
                values = child if isinstance(child, list) else [child]
                hashes.update(_hash(item) for item in values)
            hashes.update(_source_hashes(child))
    elif isinstance(value, list):
        for child in value:
            hashes.update(_source_hashes(child))
    return hashes


def _session(
    root: Path, digest: str, replay_digests: object, *, now: datetime, monotonic
) -> dict[str, Any]:
    payload = _envelope(root, "session_receipt", digest)
    if (
        payload.get("engine_version") != SESSION_ENGINE_VERSION
        or payload.get("strategy_id") != STRATEGY_ID
        or payload.get("feed") != "iex"
        or payload.get("universe") != list(FROZEN_UNIVERSE)
        or payload.get("status") not in {"COMPLETE", "NO_TRADE"}
    ):
        raise ScannerStabilityError("SESSION_PRODUCER_OR_STATUS")
    if (
        _timestamp(payload.get("official_close_utc")) >= now
        or payload.get("remaining_symbols") != []
        or set(payload.get("locked_symbols", []) + payload.get("exhausted_symbols", []))
        != set(FROZEN_UNIVERSE)
    ):
        raise ScannerStabilityError("SESSION_DENOMINATOR_INCOMPLETE")
    scan = integrity._ScanBudget(started_at=monotonic(), monotonic=monotonic)
    integrity._verify_session_candidate(
        root, scan, integrity._SessionCandidate(digest, payload)
    )
    references = payload.get("evidence_references")
    if not isinstance(references, list) or not 1 <= len(references) <= MAX_REFERENCES:
        raise ScannerStabilityError("SESSION_REFERENCES")
    observed_hashes: set[str] = set()
    canary_results: list[Mapping[str, Any]] = []
    pending = list(references)
    seen: set[tuple[str, str]] = set()
    while pending:
        reference = pending.pop()
        monotonic()
        identity = (reference["kind"], reference["sha256"])
        if identity in seen:
            continue
        seen.add(identity)
        if len(seen) > MAX_REFERENCES:
            raise ScannerStabilityError("SESSION_REFERENCES")
        if reference["kind"] in _INCIDENT_KINDS:
            raise ScannerStabilityError("SESSION_FAILURE_OBSERVED")
        source = _envelope(root, reference["kind"], reference["sha256"])
        if reference["kind"] == "canary_result":
            result = source.get("result", source)
            if (
                not isinstance(result, dict)
                or result.get("status") == "BLOCKED_SAFE"
                or result.get("owner_action")
            ):
                raise ScannerStabilityError("HISTORICAL_PROTECTION_INCIDENT")
            canary_results.append(result)
        observed_hashes.update(_source_hashes(source))
        if reference["kind"] == "bar_batch" and source.get("previous_bar_batch_sha256"):
            pending.append(
                {
                    "kind": "bar_batch",
                    "sha256": _hash(source["previous_bar_batch_sha256"]),
                }
            )
    if not isinstance(replay_digests, dict) or set(replay_digests) != set(
        FROZEN_UNIVERSE
    ):
        raise ScannerStabilityError("REPLAY_UNIVERSE_INCOMPLETE")
    decoded_hashes: set[str] = set()
    replay_results = {}
    for symbol in FROZEN_UNIVERSE:
        replay_results[symbol] = _replay(
            root,
            _hash(replay_digests[symbol]),
            symbol,
            payload,
            decoded_hashes,
            monotonic,
        )
    if not decoded_hashes or not observed_hashes or decoded_hashes != observed_hashes:
        raise ScannerStabilityError("REPLAY_MARKET_LINEAGE_INCOMPLETE")
    operations = _historical_operations(root, payload, canary_results)
    return {
        "session_date": str(payload["session_date"]),
        "receipt_sha256": digest,
        "calendar_sha256": _hash(payload.get("calendar_sha256")),
        "replay_results": replay_results,
        "operations": operations,
        "open_utc": _timestamp(payload["official_open_utc"]).isoformat(),
        "close_utc": _timestamp(payload["official_close_utc"]).isoformat(),
    }


def _historical_operations(
    root: Path, payload: Mapping[str, Any], canary_results: list[Mapping[str, Any]]
) -> dict[str, object]:
    """Authenticate native CoreStore audits and exact-run order history read-only."""
    opened = _timestamp(payload["official_open_utc"])
    recorded = _timestamp(payload["recorded_at_utc"])
    with closing(_connection(root, "core.sqlite3")) as db:
        db.row_factory = sqlite3.Row
        audits = [
            dict(row)
            for row in db.execute(
                "SELECT * FROM audit_events WHERE run_id=? OR (run_id IS NULL AND occurred_at_utc>=? AND occurred_at_utc<=?) ORDER BY occurred_at_utc,event_id LIMIT 4097",
                (payload["run_id"], opened.isoformat(), recorded.isoformat()),
            )
        ]
        intents = [
            dict(row)
            for row in db.execute(
                "SELECT * FROM order_intents WHERE run_id=? ORDER BY intent_id LIMIT 17",
                (payload["run_id"],),
            )
        ]
        events = [
            dict(row)
            for row in db.execute(
                "SELECT e.* FROM order_events e JOIN order_intents i ON i.intent_id=e.intent_id WHERE i.run_id=? ORDER BY e.rowid LIMIT 4097",
                (payload["run_id"],),
            )
        ]
    if len(audits) > 4096 or len(intents) > 16 or len(events) > 4096:
        raise ScannerStabilityError("HISTORICAL_OPERATION_BOUNDS")
    flat = []
    for row in audits:
        details = json.loads(row["details_json"])
        observed = _timestamp(row["occurred_at_utc"])
        identity = "ae_" + stable_digest(
            {
                "type": row["event_type"],
                "run": row["run_id"],
                "at": observed,
                "details": details,
            },
            24,
        )
        if identity != row["event_id"]:
            raise ScannerStabilityError("HISTORICAL_AUDIT_INTEGRITY")
        if row["event_type"] in {
            "autonomous_canary_failed_closed",
            "owner_action_required_exact_exit",
            "execution_unfrozen",
        } or re.search(
            r"stale|uncertain|mismatch|failed|unprotected|partial",
            canonical_json(details),
            re.IGNORECASE,
        ):
            raise ScannerStabilityError("HISTORICAL_OPERATION_INCIDENT")
        if (
            row["event_type"] == "startup_reconciliation"
            and row["run_id"] == payload["run_id"]
            and opened <= observed <= recorded
            and recorded - observed <= timedelta(minutes=5)
        ):
            if details != {
                "ok": True,
                "account_matches": True,
                "open_order_count": 0,
                "position_count": 0,
                "reason_codes": [],
            }:
                raise ScannerStabilityError("HISTORICAL_RECONCILIATION_NOT_FLAT")
            flat.append(row["event_id"])
    if not flat:
        raise ScannerStabilityError("HISTORICAL_FLAT_RECONCILIATION_MISSING")
    terminal_states = {state.value for state in TERMINAL_ORDER_STATES}
    entries = []
    for intent in intents:
        if (
            intent["state"] not in terminal_states
            or _timestamp(intent["updated_at_utc"]) > recorded
        ):
            raise ScannerStabilityError("HISTORICAL_UNRESOLVED_INTENT")
        if intent["purpose"] == "entry":
            entries.append(intent)
        history = [row for row in events if row["intent_id"] == intent["intent_id"]]
        if not history or history[-1]["to_state"] != intent["state"]:
            raise ScannerStabilityError("HISTORICAL_ORDER_HISTORY_INCOMPLETE")
        previous = None
        for index, event in enumerate(history):
            occurred = _timestamp(event["occurred_at_utc"])
            if index == 0:
                material = {
                    "intent": intent["intent_id"],
                    "state": "persisted",
                    "at": occurred,
                }
                if event["to_state"] != "persisted":
                    raise ScannerStabilityError("HISTORICAL_ORDER_HISTORY_INCOMPLETE")
            else:
                material = {
                    "intent": intent["intent_id"],
                    "from": event["from_state"],
                    "to": event["to_state"],
                    "source": event["source"],
                    "at": occurred,
                    "payload": json.loads(event["payload_json"]),
                }
                if event["from_state"] != previous:
                    raise ScannerStabilityError("HISTORICAL_ORDER_HISTORY_INCOMPLETE")
            if event["event_id"] != "oe_" + stable_digest(material, 24):
                raise ScannerStabilityError("HISTORICAL_ORDER_EVENT_INTEGRITY")
            previous = event["to_state"]
        if any(
            row["to_state"] == "partially_filled"
            or _timestamp(row["occurred_at_utc"]) > recorded
            for row in history
        ):
            raise ScannerStabilityError("HISTORICAL_PARTIAL_OR_LATE_ENTRY")
    if len({item["symbol"] for item in entries}) != len(entries) or len(
        {item["client_order_id"] for item in intents}
    ) != len(intents):
        raise ScannerStabilityError("HISTORICAL_DUPLICATE_ENTRY")
    if entries and not payload.get("locked_symbols"):
        raise ScannerStabilityError("HISTORICAL_ENTRY_WITHOUT_CANDIDATE")
    for entry in entries:
        if entry["symbol"] not in payload.get("locked_symbols", []):
            raise ScannerStabilityError("HISTORICAL_ENTRY_WITHOUT_CANDIDATE")
        if not any(
            result.get("run_id") == payload["run_id"]
            and result.get("symbol") == entry["symbol"]
            and result.get("status") == "COMPLETE"
            and _zero_quantity(result.get("owned_quantity"))
            for result in canary_results
        ):
            raise ScannerStabilityError("HISTORICAL_PROTECTED_LIFECYCLE_INCOMPLETE")
    return {
        "reconciliation_event_ids": flat,
        "reconciliation_scope": "TERMINAL_ADJACENT",
        "audit_rows_sha256": hashlib.sha256(
            canonical_json(audits).encode()
        ).hexdigest(),
        "intent_rows_sha256": hashlib.sha256(
            canonical_json(intents).encode()
        ).hexdigest(),
        "order_event_rows_sha256": hashlib.sha256(
            canonical_json(events).encode()
        ).hexdigest(),
        "unresolved_intents": 0,
        "duplicate_entries": 0,
        "partial_entries": 0,
        "pre_stack_exceptions": 0,
        "stale_worker_incidents": 0,
    }


def _replay(
    root: Path,
    replay_digest: str,
    symbol: str,
    payload: Mapping[str, Any],
    decoded_hashes: set[str],
    monotonic,
) -> dict[str, str]:
    monotonic()
    fixture_path, original_raw = _input(
        root, "replay", replay_digest, maximum=5 * 1024 * 1024
    )
    first = load_replay_fixture(fixture_path)
    if (
        first.engine.strategy.config
        != _prior_session_recovery_strategy_config(str(payload.get("strategy_version")))
        or _document(original_raw).get("scenario") != "severe"
    ):
        raise ScannerStabilityError("REPLAY_FROZEN_STRATEGY_OR_COSTS")
    if {event.symbol for event in first.events} != {
        symbol
    } or first.context.run_id != payload.get("run_id"):
        raise ScannerStabilityError("REPLAY_RUN_OR_SYMBOL_MISMATCH")
    for event in first.events:
        if event.event_type == "bar":
            decoded = first.engine._decode_bar(event)
        elif event.event_type == "quote":
            decoded = first.engine._decode_quote(event)
        elif event.event_type in {"regime", "relative_volume"}:
            decoded = first.engine._decode_feature(event)
        else:
            raise ScannerStabilityError("REPLAY_EVENT_TYPE")
        decoded_hashes.add(decoded.checksum)
    day = date.fromisoformat(str(payload["session_date"]))
    replay_session = first.engine.strategy.calendar.require_session(day)
    if (
        replay_session.checksum != payload.get("session_checksum")
        or replay_session.open_utc != _timestamp(payload["official_open_utc"])
        or replay_session.close_utc != _timestamp(payload["official_close_utc"])
    ):
        raise ScannerStabilityError("REPLAY_OFFICIAL_SESSION_MISMATCH")
    a = first.engine.run(first.events, context=first.context, seed=first.seed)
    monotonic()
    second = load_replay_fixture(fixture_path)
    b = second.engine.run(second.events, context=second.context, seed=second.seed)
    monotonic()
    if (
        _input(root, "replay", replay_digest, maximum=5 * 1024 * 1024)[1]
        != original_raw
    ):
        raise ScannerStabilityError("INPUT_CHANGED")
    if (
        a.result_hash != b.result_hash
        or a.order_sequence_hash != b.order_sequence_hash
        or first.fixture_sha256 != second.fixture_sha256
    ):
        raise ScannerStabilityError("DETERMINISTIC_REPLAY_FAILED")
    return {
        "replay_fixture_sha256": replay_digest,
        "replay_result_sha256": a.result_hash,
        "strategy_version": first.engine.strategy.config.strategy_version,
    }


def _historical_incidents(root: Path, runs: set[str], monotonic) -> str:
    """Scan the three sparse native incident kinds across prior invocations.

    Ordinary historical market/receipt volumes do not enter this scan. The
    shared time budget remains enforced; unrelated records do not consume a
    fixed file-count quota or require immutable history to be pruned.
    """
    retained: list[tuple[str, str]] = []
    for kind in sorted(_INCIDENT_KINDS):
        directory = root / "autonomy/session_evidence" / kind
        if path_has_link_component(directory):
            raise ScannerStabilityError("PATH_UNSAFE")
        if not directory.exists():
            continue
        for prefix in directory.iterdir():
            monotonic()
            if (
                not prefix.is_dir()
                or re.fullmatch(r"[0-9a-f]{2}", prefix.name) is None
                or path_has_link_component(prefix)
            ):
                raise ScannerStabilityError("HISTORY_PATH_UNSAFE")
            for path in prefix.iterdir():
                monotonic()
                if path.suffix != ".json" or not path.stem.startswith(prefix.name):
                    raise ScannerStabilityError("HISTORY_PATH_UNSAFE")
                digest = _hash(path.stem)
                payload = _envelope(root, kind, digest)
                if payload.get("run_id") not in runs:
                    continue
                retained.append((kind, digest))
                raise ScannerStabilityError("HISTORICAL_SESSION_INCIDENT")
    return hashlib.sha256(canonical_json(sorted(retained)).encode()).hexdigest()


def _signed(root: Path, relative: Path, digest: str) -> dict[str, Any]:
    document = _document(_raw(root, relative, 64 * 1024))
    material = {
        key: value for key, value in document.items() if key != "receipt_sha256"
    }
    raw = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode()
    if (
        document.get("receipt_sha256") != digest
        or hashlib.sha256(raw).hexdigest() != digest
        or document.get("schema_version") != 1
        or document.get("live_money_authority") != _NO_LIVE
    ):
        raise ScannerStabilityError("RESTART_RECEIPT_INTEGRITY")
    return document


def _restart(root: Path, digest: str, *, now: datetime) -> dict[str, object]:
    recovery = _signed(
        root, Path("render-shutdown") / f"no-exposure-recovery-{digest}.json", digest
    )
    if (
        recovery.get("receipt_type") != "AAB4_RENDER_SHUTDOWN_NO_EXPOSURE_RECOVERY_V1"
        or recovery.get("status") != "NO_EXECUTION_RECONCILIATION_PROVEN"
        or recovery.get("no_exposure_reconciliation_proven") is not True
        or recovery.get("flatness_observed") is not True
        or recovery.get("flatness_inferred") is not False
        or recovery.get("owner_scoped_reconciliation_required") is not False
    ):
        raise ScannerStabilityError("RESTART_RECOVERY_NOT_PROVEN")
    interrupted_hash = _hash(recovery.get("interrupted_receipt_sha256"))
    interrupted = _signed(
        root, Path("render-shutdown") / f"{interrupted_hash}.json", interrupted_hash
    )
    if (
        interrupted.get("receipt_type") != "AAB4_RENDER_INTERRUPTED_SESSION_V1"
        or interrupted.get("source")
        not in {"production_phase_runner", "alpaca_bot.cli"}
        or interrupted.get("phase") not in {"session", "watchdog"}
        or interrupted.get("status") != "RECONCILIATION_REQUIRED"
        or interrupted.get("owner_scoped_reconciliation_required") is not True
        or interrupted.get("flatness_inferred") is not False
        or not _timestamp(interrupted.get("observed_at_utc"))
        < _timestamp(recovery.get("observed_at_utc"))
        <= now
    ):
        raise ScannerStabilityError("RESTART_INTERRUPTION_MISMATCH")
    phase_hash = _hash(recovery.get("trusted_phase_receipt_sha256"))
    with closing(_connection(root, "autonomy/phase_work.sqlite3")) as db:
        row = db.execute(
            "SELECT receipt_json FROM autonomy_phase_receipts_v1 WHERE receipt_sha256=?",
            (phase_hash,),
        ).fetchone()
    if row is None:
        raise ScannerStabilityError("RESTART_PHASE_RECEIPT_ABSENT")
    phase = json.loads(row[0])
    from .autonomy_runtime import RUNTIME_PRODUCER_ID, _sha256

    if (
        phase.get("receipt_sha256") != phase_hash
        or _sha256(
            {key: value for key, value in phase.items() if key != "receipt_sha256"}
        )
        != phase_hash
        or phase.get("producer_id") != RUNTIME_PRODUCER_ID
        or phase.get("policy_hash") != POLICY_HASH
        or phase.get("strategy_id") != STRATEGY_ID
        or phase.get("workflow") != "get-only-render-shutdown-no-exposure-recovery"
        or phase.get("phase") != "watchdog"
        or phase.get("status") != "NO_EXECUTION_RECONCILIATION_PROVEN"
        or phase.get("reason_code") != "RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN"
        or phase.get("source_state") != "NO_NEW_ENTRIES"
        or phase.get("target_state") is not None
        or phase.get("broker_clients_created") != 1
        or phase.get("orders_submitted") != 0
        or phase.get("execution_lease_active") is not False
        or phase.get("execution_profile") != "NO_ORDER_AUTHORITY"
        or phase.get("percentage_risk_authority") is not False
        or phase.get("live_money_authority") != _NO_LIVE
        or not _timestamp(interrupted.get("observed_at_utc"))
        < _timestamp(phase.get("observed_at_utc"))
        <= _timestamp(recovery.get("observed_at_utc"))
        or phase.get("shutdown_no_exposure_proven") is not True
        or phase.get("interrupted_shutdown_receipt_sha256") != interrupted_hash
        or phase.get("shutdown_no_exposure_proof_sha256")
        != recovery.get("no_exposure_proof_sha256")
    ):
        raise ScannerStabilityError("RESTART_PHASE_LINKAGE")
    proof_hash = _hash(recovery.get("no_exposure_proof_sha256"))
    proof = _envelope(root, "render_shutdown_no_exposure", proof_hash)
    if (
        proof.get("interrupted_receipt_sha256") != interrupted_hash
        or proof.get("all_candidate_and_risk_fields_absent") is not True
        or proof.get("broker_write_authority") != "NONE"
        or proof.get("paper_host") != "https://paper-api.alpaca.markets"
        or proof.get("controller_state") != "NO_NEW_ENTRIES"
        or proof.get("controller_reason_code")
        != "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
        or proof.get("session_state") != "BLOCKED_SAFE"
        or proof.get("session_terminal_reason")
        != "SESSION_CONTROLLER_AUTHORITY_REVOKED"
        or proof.get("core_freeze_reason") is not None
        or proof.get("writer_lease_present") is not False
        or _timestamp(proof.get("interrupted_at_utc"))
        != _timestamp(interrupted.get("observed_at_utc"))
        or not _timestamp(interrupted.get("observed_at_utc"))
        < _timestamp(proof.get("flat_observed_at_utc"))
        <= _timestamp(phase.get("observed_at_utc"))
        or any(
            type(proof.get(key)) is not int or proof[key] != 0
            for key in (
                "exact_run_intents",
                "exact_run_owned_positions",
                "broker_positions",
                "open_orders",
                "unresolved_intents",
                "order_intents_created",
                "client_order_ids_created",
                "orders_submitted",
                "orders_canceled",
                "orders_replaced",
                "position_mutations",
            )
        )
    ):
        raise ScannerStabilityError("RESTART_NO_EXPOSURE_LINKAGE")
    blocked = _envelope(
        root, "session_receipt", _hash(proof.get("session_receipt_sha256"))
    )
    if (
        blocked.get("session_date") != proof.get("session_date")
        or blocked.get("run_id") != proof.get("run_id")
        or blocked.get("candidate_lock_count") != 0
        or blocked.get("locked_symbols") != []
        or blocked.get("broker_mutations") != 0
        or blocked.get("engine_version") != SESSION_ENGINE_VERSION
        or blocked.get("strategy_id") != STRATEGY_ID
        or blocked.get("status") != "BLOCKED_SAFE"
    ):
        raise ScannerStabilityError("RESTART_DECISIONS_CHANGED")
    return {
        "recovery_receipt_sha256": digest,
        "interrupted_receipt_sha256": interrupted_hash,
        "trusted_phase_receipt_sha256": phase_hash,
        "no_exposure_proof_sha256": proof_hash,
        "interrupted_at_utc": _timestamp(
            interrupted.get("observed_at_utc")
        ).isoformat(),
        "decisions_before_restart": 0,
        "decisions_after_restart": 0,
    }


def build_scanner_stability(
    root: Path, request: Mapping[str, object], *, now: datetime
) -> dict[str, Any]:
    """Build from exact evidence references; there are no caller-supplied pass flags."""
    if not isinstance(request, Mapping) or set(request) != {
        "calendar_sha256",
        "session_receipt_sha256s",
        "replay_fixture_sha256s",
        "restart_recovery_sha256",
    }:
        raise ScannerStabilityError("REQUEST_SCHEMA")
    now = _timestamp(now.isoformat())
    started = time.monotonic()

    def bounded_clock() -> float:
        observed = time.monotonic()
        if observed - started >= MAX_SECONDS:
            raise ScannerStabilityError("VERIFICATION_DEADLINE")
        return observed

    try:
        digests = request["session_receipt_sha256s"]
        fixtures = request["replay_fixture_sha256s"]
        if (
            not isinstance(digests, list)
            or not isinstance(fixtures, list)
            or len(digests) != 5
            or len(fixtures) != 5
            or len(set(digests)) != 5
        ):
            raise ScannerStabilityError("FIVE_UNIQUE_SESSIONS_REQUIRED")
        calendar = _calendar(root, request["calendar_sha256"])
        runs = {
            str(_envelope(root, "session_receipt", _hash(digest)).get("run_id"))
            for digest in digests
        }
        if len(runs) != 5:
            raise ScannerStabilityError("FIVE_UNIQUE_RUNS_REQUIRED")
        history_sha256 = _historical_incidents(root, runs, bounded_clock)
        sessions = [
            _session(root, _hash(digest), fixture, now=now, monotonic=bounded_clock)
            for digest, fixture in zip(digests, fixtures)
        ]
        if sessions[0]["calendar_sha256"] != calendar.checksum:
            raise ScannerStabilityError("CALENDAR_TERMINAL_ANCHOR_MISMATCH")
        days = [date.fromisoformat(str(row["session_date"])) for row in sessions]
        if len(set(days)) != 5 or days != sorted(days):
            raise ScannerStabilityError("SESSION_SEQUENCE")
        official = [
            session
            for offset in range((days[-1] - days[0]).days + 1)
            if (session := calendar.session_on(days[0] + timedelta(days=offset)))
            is not None
        ]
        if [session.session_date for session in official] != days or any(
            session.open_utc != _timestamp(row["open_utc"])
            or session.close_utc != _timestamp(row["close_utc"])
            for session, row in zip(official, sessions)
        ):
            raise ScannerStabilityError("OFFICIAL_CONSECUTIVE_SESSIONS_REQUIRED")
        restart = _restart(root, _hash(request["restart_recovery_sha256"]), now=now)
        if _timestamp(restart["interrupted_at_utc"]) < _timestamp(
            sessions[0]["open_utc"]
        ):
            raise ScannerStabilityError("RESTART_PREDATES_SESSION_WINDOW")
        bounded_clock()
        return {
            "schema_version": SCHEMA,
            "producer_id": PRODUCER,
            "policy_hash": POLICY_HASH,
            "strategy_id": STRATEGY_ID,
            "status": "ETF_FIVE_SESSION_STABILITY_PROVEN",
            "inputs": dict(request),
            "sessions": sessions,
            "retained_incident_history_sha256": history_sha256,
            "restart": restart,
            "authority": "SHADOW_RESEARCH_ONLY",
            "edge_claim": "NO_EDGE_CLAIM",
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "live_money_authority": _NO_LIVE,
        }
    except ScannerStabilityError:
        raise
    except Exception as exc:
        raise ScannerStabilityError("SOURCE_EVIDENCE_INVALID") from exc


def verify_scanner_stability(root: Path, *, now: datetime) -> dict[str, object]:
    pointer = _document(_raw(root, _ROOT / "latest-passed.json", 4096))
    if (
        set(pointer) != {"schema_version", "artifact_sha256"}
        or pointer["schema_version"] != POINTER_SCHEMA
    ):
        raise ScannerStabilityError("POINTER_SCHEMA")
    digest = _hash(pointer["artifact_sha256"])
    raw = _raw(root, _ROOT / f"{digest}.json", 64 * 1024)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ScannerStabilityError("PROOF_HASH_MISMATCH")
    document = _document(raw)
    if (
        document.get("producer_id") != PRODUCER
        or document.get("schema_version") != SCHEMA
    ):
        raise ScannerStabilityError("PROOF_PRODUCER")
    expected = build_scanner_stability(root, document.get("inputs", {}), now=now)
    if expected != document:
        raise ScannerStabilityError("PROOF_REDERIVATION_MISMATCH")
    return {
        "status": "ETF_FIVE_SESSION_STABILITY_PROVEN",
        "artifact_sha256": digest,
        "planned_session_dates": [row["session_date"] for row in expected["sessions"]],
    }


def publish_scanner_stability(
    root: Path, request: Mapping[str, object], *, now: datetime
) -> Path:
    document = build_scanner_stability(root, request, now=now)
    raw = (canonical_json(document) + "\n").encode()
    digest = hashlib.sha256(raw).hexdigest()
    directory = root / _ROOT
    if path_has_link_component(directory):
        raise ScannerStabilityError("PATH_UNSAFE")
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{digest}.json"
    if target.exists():
        if _raw(root, target.relative_to(root)) != raw:
            raise ScannerStabilityError("IMMUTABLE_PROOF_CHANGED")
    else:
        with target.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    pointer = {"schema_version": POINTER_SCHEMA, "artifact_sha256": digest}
    temporary = directory / f".pointer-{os.getpid()}.tmp"
    with temporary.open("xb") as stream:
        stream.write((canonical_json(pointer) + "\n").encode())
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, directory / "latest-passed.json")
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--request-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        root = args.state_root.resolve(strict=True)
        _, raw = _input(root, "request", args.request_sha256, maximum=4096)
        target = publish_scanner_stability(root, _document(raw), now=datetime.now(UTC))
        print(json.dumps({"status": "PROOF_PUBLISHED", "artifact_sha256": target.stem}))
        return 0
    except ScannerStabilityError as exc:
        print(json.dumps({"status": "BLOCKED", "reason_code": exc.reason_code}))
        return 2
    except (OSError, ValueError, sqlite3.Error):
        print(
            json.dumps(
                {
                    "status": "BLOCKED",
                    "reason_code": "SCANNER_STABILITY_INPUT_UNAVAILABLE",
                }
            )
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
