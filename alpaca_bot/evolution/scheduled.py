"""Bounded off-hours evolution campaigns for the existing autonomy lanes.

The scheduler is deliberately brokerless.  It consumes only verified,
content-addressed historical fixtures, evaluates train/validation populations,
and gives winners no promotion authority.  Weekly holdout access is a separate
one-way diagnostic guarded by an append-only SQLite hash chain.
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .archive import EvolutionArchive
from .campaign import (
    CampaignConfig,
    run_market_evolution_campaign,
)
from .costs import TradingCostSchedule
from .domain import StrategyGenome, canonical_json, content_sha256
from .grammar import (
    GRAMMAR_INTERPRETER_AUTHORITY,
    ArenaGenome,
    GrammarGenome,
)
from .holdout import (
    create_experiment_close_receipt,
    finalize_champion_holdout,
    write_experiment_close_receipt,
)
from .real_data import (
    HistoricalEvolutionDataError,
    load_verified_historical_episodes,
)
from .worlds import WorldGenerationConfig
from ..adaptive_promotion import (
    POLICY_CONTENT_SHA256,
    build_sealed_governance,
    publish_arena_strategy_artifact,
)
from ..brain import BrainStore
from ..brain_operator import GrammarProposalInbox, load_campaign_search_prior
from ..research_statistics import advancement_statistics


SCHEDULED_EVOLUTION_SCHEMA = "SCHEDULED_OFF_HOURS_EVOLUTION_V1"
HOLDOUT_LEDGER_SCHEMA = "WEEKLY_HOLDOUT_ACCESS_LEDGER_V1"
STANDARD_SOURCE_BASIS = "VERIFIED_CAPTURE_LIBRARY"
LIBRARY_ONLY_SOURCE_BASIS = "ACCUMULATED_VERIFIED_LIBRARY_ONLY"
NEW_YORK = ZoneInfo("America/New_York")
_PHASES = frozenset({"nightly", "weekly"})
_FIXED_SYMBOLS = ("SPY", "QQQ", "IWM", "DIA")
_SHA256 = frozenset("0123456789abcdef")
_CAMPAIGN_LIMITS: Mapping[str, Mapping[str, int]] = {
    "nightly": {
        "generations": 2,
        "population_size": 6,
        "survivor_count": 2,
        # The Render Starter worker has a fixed 512 MiB service limit. Each
        # perturbed world materializes a complete immutable episode copy, so
        # four worlds exceed the service cgroup before the optional research
        # sidecar can emit its safe receipt. One deterministic world preserves
        # the nightly shadow-only learning path within the deployed bound.
        "world_count": 1,
        "workers": 1,
    },
    "weekly": {
        "generations": 4,
        "population_size": 12,
        "survivor_count": 3,
        "world_count": 8,
        "workers": 2,
    },
}


class ScheduledEvolutionError(RuntimeError):
    """Scheduled evolution failed closed without affecting a trading lane."""


def _require_utc(value: datetime, field: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ScheduledEvolutionError(f"{field} must be timezone-aware")
    return value.astimezone(UTC)


def _parse_utc(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ScheduledEvolutionError(
            "scheduled timestamp must be valid ISO-8601"
        ) from exc
    return _require_utc(parsed, "scheduled timestamp")


def _utc_text(value: datetime) -> str:
    return _require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _json_bytes(payload: Mapping[str, object]) -> bytes:
    return (canonical_json(dict(payload)) + "\n").encode("ascii")


def _write_immutable(path: Path, payload: Mapping[str, object]) -> Path:
    target = path.resolve()
    if path.is_symlink() or target.parent.is_symlink():
        raise ScheduledEvolutionError("evolution receipt path is unsafe")
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = _json_bytes(payload)
    if target.exists():
        if target.is_file() and target.read_bytes() == raw:
            return target
        raise ScheduledEvolutionError("immutable evolution receipt conflict")
    try:
        with target.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError as exc:
        if target.is_file() and target.read_bytes() == raw:
            return target
        raise ScheduledEvolutionError(
            "immutable evolution receipt was written concurrently"
        ) from exc
    return target


def _atomic_latest(path: Path, payload: Mapping[str, object]) -> None:
    target = path.resolve()
    if path.is_symlink() or target.parent.is_symlink():
        raise ScheduledEvolutionError("evolution latest path is unsafe")
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=target.parent,
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(_json_bytes(payload))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def _outside_regular_hours(scheduled_for_utc: datetime) -> bool:
    local = _require_utc(
        scheduled_for_utc, "scheduled_for_utc"
    ).astimezone(NEW_YORK)
    minute = local.hour * 60 + local.minute
    # The installed tasks run well after 16:00 ET.  Keep a conservative buffer
    # on both sides instead of inventing a holiday calendar in this offline
    # process.
    return minute < 9 * 60 or minute >= 16 * 60 + 15


def _campaign_seed(phase: str, scheduled_for_utc: datetime) -> int:
    material = (
        f"{phase}:{scheduled_for_utc.astimezone(UTC).date().isoformat()}"
    ).encode("ascii")
    return int.from_bytes(
        hashlib.sha256(material).digest()[:8],
        "big",
    ) & ((1 << 63) - 1)


def _week_id(scheduled_for_utc: datetime) -> str:
    local_date = scheduled_for_utc.astimezone(NEW_YORK).date()
    year, week, _ = local_date.isocalendar()
    return f"{year:04d}-W{week:02d}"


def _validated_source_context(
    *,
    phase: str,
    source_basis: str,
    missing_symbols: Sequence[str],
    capture_evidence_sha256: str | None,
) -> tuple[tuple[str, ...], str | None]:
    normalized = tuple(str(symbol) for symbol in missing_symbols)
    if (
        source_basis not in {STANDARD_SOURCE_BASIS, LIBRARY_ONLY_SOURCE_BASIS}
        or len(set(normalized)) != len(normalized)
        or normalized
        != tuple(symbol for symbol in _FIXED_SYMBOLS if symbol in normalized)
    ):
        raise ScheduledEvolutionError("evolution source context is invalid")
    library_only = source_basis == LIBRARY_ONLY_SOURCE_BASIS
    valid_digest = bool(
        isinstance(capture_evidence_sha256, str)
        and len(capture_evidence_sha256) == 64
        and set(capture_evidence_sha256) <= _SHA256
    )
    if library_only:
        if phase != "nightly" or not normalized or not valid_digest:
            raise ScheduledEvolutionError(
                "library-only evolution source context is incomplete"
            )
    elif normalized or capture_evidence_sha256 is not None:
        raise ScheduledEvolutionError(
            "standard evolution cannot claim an incomplete capture"
        )
    return normalized, capture_evidence_sha256


class HoldoutAccessLedger:
    """Append-only, hash-chained weekly holdout access authority."""

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()
        if path.is_symlink() or self.path.parent.is_symlink():
            raise ScheduledEvolutionError("holdout ledger path is unsafe")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(
            self.path,
            timeout=5.0,
            isolation_level=None,
        )
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(
            """
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            CREATE TABLE IF NOT EXISTS holdout_access_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                week_id TEXT NOT NULL,
                access_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                previous_event_sha256 TEXT,
                event_sha256 TEXT NOT NULL UNIQUE,
                UNIQUE (week_id, event_type)
            );
            CREATE TRIGGER IF NOT EXISTS holdout_access_no_update
            BEFORE UPDATE ON holdout_access_events
            BEGIN
                SELECT RAISE(ABORT, 'holdout access ledger is append-only');
            END;
            CREATE TRIGGER IF NOT EXISTS holdout_access_no_delete
            BEFORE DELETE ON holdout_access_events
            BEGIN
                SELECT RAISE(ABORT, 'holdout access ledger is append-only');
            END;
            """
        )
        self.verify()

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> HoldoutAccessLedger:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @staticmethod
    def _event_hash(
        *,
        sequence: int,
        week_id: str,
        access_id: str,
        event_type: str,
        payload_json: str,
        previous_event_sha256: str | None,
    ) -> str:
        return content_sha256(
            {
                "schema_version": HOLDOUT_LEDGER_SCHEMA,
                "sequence": sequence,
                "week_id": week_id,
                "access_id": access_id,
                "event_type": event_type,
                "payload_json": payload_json,
                "previous_event_sha256": previous_event_sha256,
            }
        )

    def verify(self) -> None:
        rows = self.connection.execute(
            """
            SELECT sequence, week_id, access_id, event_type, payload_json,
                   previous_event_sha256, event_sha256
            FROM holdout_access_events
            ORDER BY sequence
            """
        ).fetchall()
        previous: str | None = None
        for expected_sequence, row in enumerate(rows, 1):
            sequence = int(row["sequence"])
            if (
                sequence != expected_sequence
                or row["previous_event_sha256"] != previous
                or row["event_sha256"]
                != self._event_hash(
                    sequence=sequence,
                    week_id=str(row["week_id"]),
                    access_id=str(row["access_id"]),
                    event_type=str(row["event_type"]),
                    payload_json=str(row["payload_json"]),
                    previous_event_sha256=previous,
                )
            ):
                raise ScheduledEvolutionError(
                    "weekly holdout access ledger integrity failed"
                )
            previous = str(row["event_sha256"])

    def _append(
        self,
        *,
        week_id: str,
        access_id: str,
        event_type: str,
        payload: Mapping[str, object],
    ) -> str:
        payload_json = canonical_json(dict(payload))
        row = self.connection.execute(
            """
            SELECT sequence, event_sha256
            FROM holdout_access_events
            ORDER BY sequence DESC
            LIMIT 1
            """
        ).fetchone()
        sequence = 1 if row is None else int(row["sequence"]) + 1
        previous = None if row is None else str(row["event_sha256"])
        digest = self._event_hash(
            sequence=sequence,
            week_id=week_id,
            access_id=access_id,
            event_type=event_type,
            payload_json=payload_json,
            previous_event_sha256=previous,
        )
        self.connection.execute(
            """
            INSERT INTO holdout_access_events (
                week_id, access_id, event_type, payload_json,
                previous_event_sha256, event_sha256
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                week_id,
                access_id,
                event_type,
                payload_json,
                previous,
                digest,
            ),
        )
        return digest

    def reserve(
        self,
        *,
        week_id: str,
        dataset_manifest_sha256: str,
        campaign_sha256: str,
        champion_genome_id: str,
        scheduled_for_utc: datetime,
    ) -> tuple[str, str] | None:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            self.verify()
            prior = self.connection.execute(
                """
                SELECT 1 FROM holdout_access_events
                WHERE week_id = ?
                LIMIT 1
                """,
                (week_id,),
            ).fetchone()
            if prior is not None:
                self.connection.execute("ROLLBACK")
                return None
            access_material = {
                "week_id": week_id,
                "dataset_manifest_sha256": dataset_manifest_sha256,
                "campaign_sha256": campaign_sha256,
                "champion_genome_id": champion_genome_id,
                "scheduled_for_utc": _utc_text(scheduled_for_utc),
            }
            access_id = f"holdout-{content_sha256(access_material)[:24]}"
            digest = self._append(
                week_id=week_id,
                access_id=access_id,
                event_type="HOLDOUT_ACCESS_RESERVED",
                payload={
                    **access_material,
                    "holdout_access_started": False,
                    "automatic_promotion": False,
                },
            )
            self.connection.execute("COMMIT")
            return access_id, digest
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

    def record_outcome(
        self,
        *,
        week_id: str,
        access_id: str,
        status: str,
        evidence_sha256: str | None,
    ) -> str:
        event_type = (
            "HOLDOUT_ACCESS_COMPLETED"
            if status == "COMPLETED"
            else "HOLDOUT_ACCESS_FAILED_SAFE"
        )
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            self.verify()
            reserved = self.connection.execute(
                """
                SELECT 1 FROM holdout_access_events
                WHERE week_id = ? AND access_id = ?
                  AND event_type = 'HOLDOUT_ACCESS_RESERVED'
                """,
                (week_id, access_id),
            ).fetchone()
            duplicate = self.connection.execute(
                """
                SELECT 1 FROM holdout_access_events
                WHERE week_id = ? AND event_type IN (
                    'HOLDOUT_ACCESS_COMPLETED',
                    'HOLDOUT_ACCESS_FAILED_SAFE'
                )
                """,
                (week_id,),
            ).fetchone()
            if reserved is None or duplicate is not None:
                raise ScheduledEvolutionError(
                    "weekly holdout outcome is not appendable"
                )
            digest = self._append(
                week_id=week_id,
                access_id=access_id,
                event_type=event_type,
                payload={
                    "status": status,
                    "evidence_sha256": evidence_sha256,
                    "automatic_promotion": False,
                },
            )
            self.connection.execute("COMMIT")
            return digest
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

    def event_count(self, *, week_id: str) -> int:
        self.verify()
        row = self.connection.execute(
            """
            SELECT COUNT(*) AS count
            FROM holdout_access_events
            WHERE week_id = ?
            """,
            (week_id,),
        ).fetchone()
        return 0 if row is None else int(row["count"])


def _receipt(
    *,
    phase: str,
    scheduled_for_utc: datetime,
    status: str,
    reason_code: str,
    details: Mapping[str, object],
) -> dict[str, object]:
    material: dict[str, object] = {
        "schema_version": SCHEDULED_EVOLUTION_SCHEMA,
        "phase": phase,
        "scheduled_for_utc": _utc_text(scheduled_for_utc),
        "status": status,
        "reason_code": reason_code,
        **details,
        "fixture_source_policy": "VERIFIED_REAL_ONLY_SKIP_IF_UNAVAILABLE",
        "holdout_access": phase == "weekly"
        and details.get("holdout_access_state")
        in {"COMPLETED", "FAILED_SAFE_RETRY_FORBIDDEN"},
        "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
        "automatic_promotion": False,
        "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
        "network_calls": 0,
        "environment_reads": 0,
        "source_writes": 0,
        "github_writes": 0,
        "secret_values_included": False,
    }
    material["receipt_sha256"] = content_sha256(material)
    return material


def _persist_receipt(
    *,
    state_root: Path,
    phase: str,
    slot: str,
    payload: Mapping[str, object],
) -> dict[str, object]:
    receipt_sha256 = str(payload["receipt_sha256"])
    receipt_path = (
        state_root
        / "evolution"
        / "receipts"
        / phase
        / slot
        / f"{receipt_sha256}.json"
    )
    _write_immutable(receipt_path, payload)
    latest = state_root / "evolution" / "latest.json"
    _atomic_latest(latest, payload)
    try:
        brain = BrainStore(state_root / "brain")
        brain.seed_program_history()
        brain.record_campaign_end(payload)
    except Exception:
        # Machine memory is observational and cannot change campaign or trading
        # authority.  Its integrity surface reports failure independently.
        pass
    return dict(payload)


def _register_weekly_winner_in_shadow(
    *,
    state_root: Path,
    champion: ArenaGenome,
    campaign_sha256: str,
    dataset_manifest_sha256: str,
    holdout_evaluation_sha256: str,
    holdout_ledger_event_sha256: str,
) -> dict[str, object]:
    """Publish and register a winner without interpreting it or touching a broker."""

    artifact_path, artifact_sha256 = publish_arena_strategy_artifact(
        state_root / "evolution" / "governance" / "artifacts",
        champion,
    )
    governance, _ = build_sealed_governance(
        state_root=state_root,
        repository_root=Path(__file__).resolve().parents[2],
    )
    status = governance.register_shadow_artifact(
        artifact_id=champion.genome_id,
        artifact_sha256=artifact_sha256,
        registration_evidence_sha256s=(
            campaign_sha256,
            dataset_manifest_sha256,
            holdout_evaluation_sha256,
            holdout_ledger_event_sha256,
        ),
    )
    return {
        "winner_strategy_artifact_sha256": artifact_sha256,
        "winner_strategy_artifact_path": str(artifact_path),
        "winner_shadow_registration": status.stage.value,
        "winner_shadow_registration_revision": status.revision,
        "machine_gate_policy_sha256": POLICY_CONTENT_SHA256,
        "winner_interpreter_authority": (
            GRAMMAR_INTERPRETER_AUTHORITY
            if isinstance(champion, GrammarGenome)
            else "NONE_STAGE_1"
        ),
    }


def _skip(
    *,
    state_root: Path,
    phase: str,
    scheduled_for_utc: datetime,
    reason_code: str,
    source_basis: str = STANDARD_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    slot = (
        _week_id(scheduled_for_utc)
        if phase == "weekly"
        else scheduled_for_utc.astimezone(NEW_YORK).date().isoformat()
    )
    payload = _receipt(
        phase=phase,
        scheduled_for_utc=scheduled_for_utc,
        status="SKIPPED_SAFE",
        reason_code=reason_code,
        details={
            "campaign_sha256": None,
            "source_dataset_manifest_sha256": None,
            "source_inventory_sha256": None,
            "holdout_access_state": "NOT_ACCESSED",
            "top_candidate_genome_ids": [],
            "source_basis": source_basis,
            "capture_incomplete": source_basis == LIBRARY_ONLY_SOURCE_BASIS,
            "missing_symbols": list(missing_symbols),
            "capture_evidence_sha256": capture_evidence_sha256,
            "library_complete_session_count": 0,
            "library_fixture_count": 0,
        },
    )
    return _persist_receipt(
        state_root=state_root,
        phase=phase,
        slot=slot,
        payload=payload,
    )


def persist_scheduled_skip(
    *,
    state_root: Path,
    phase: str,
    scheduled_for_utc: datetime,
    reason_code: str,
    source_basis: str = STANDARD_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    """Persist one sanitized skip without evaluating a campaign."""

    if phase not in _PHASES:
        raise ScheduledEvolutionError("scheduled evolution phase is invalid")
    normalized_missing, normalized_evidence = _validated_source_context(
        phase=phase,
        source_basis=source_basis,
        missing_symbols=missing_symbols,
        capture_evidence_sha256=capture_evidence_sha256,
    )
    return _skip(
        state_root=Path(state_root).resolve(),
        phase=phase,
        scheduled_for_utc=_require_utc(
            scheduled_for_utc, "scheduled_for_utc"
        ),
        reason_code=reason_code,
        source_basis=source_basis,
        missing_symbols=normalized_missing,
        capture_evidence_sha256=normalized_evidence,
    )


def load_scheduled_evolution_status(state_root: Path) -> dict[str, object]:
    """Read and verify the latest receipt for read-only operator surfaces."""

    path = Path(state_root).resolve() / "evolution" / "latest.json"
    if not path.exists():
        return {
            "status": "NOT_OBSERVED",
            "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            "automatic_promotion": False,
        }
    try:
        unsafe = (
            path.is_symlink()
            or not path.is_file()
            or path.stat().st_size > 256 * 1024
        )
    except OSError:
        unsafe = True
    if unsafe:
        return {
            "status": "INVALID",
            "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            "automatic_promotion": False,
        }
    try:
        document = json.loads(path.read_text(encoding="ascii"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        document = None
    if not isinstance(document, dict):
        return {
            "status": "INVALID",
            "adaptive_authority": "SHADOW_ONLY",
            "automatic_promotion": False,
        }
    claimed = str(document.get("receipt_sha256", ""))
    material = {
        key: value
        for key, value in document.items()
        if key != "receipt_sha256"
    }
    top_candidates = material.get("top_candidate_genome_ids")
    source_basis = material.get("source_basis", STANDARD_SOURCE_BASIS)
    missing_symbols = material.get("missing_symbols", [])
    capture_incomplete = material.get("capture_incomplete", False)
    capture_evidence_sha256 = material.get("capture_evidence_sha256")
    try:
        observed_sha256 = content_sha256(material)
    except Exception:
        observed_sha256 = ""
    valid = bool(
        len(claimed) == 64
        and all(value in "0123456789abcdef" for value in claimed)
        and observed_sha256 == claimed
        and material.get("schema_version") == SCHEDULED_EVOLUTION_SCHEMA
        and material.get("phase") in _PHASES
        and material.get("adaptive_authority")
        == "SEALED_MACHINE_EVIDENCE_CONFIGURED"
        and material.get("automatic_promotion") is False
        and material.get("paper_order_authority") == "NONE_CONTROL_PLANE_ONLY"
        and material.get("live_money_authority") == "STRUCTURALLY_FORBIDDEN"
        and material.get("broker_clients_constructed") == 0
        and material.get("orders_submitted") == 0
        and material.get("network_calls") == 0
        and material.get("secret_values_included") is False
        and isinstance(top_candidates, list)
        and len(top_candidates) <= 3
        and all(isinstance(item, str) for item in top_candidates)
        and source_basis in {STANDARD_SOURCE_BASIS, LIBRARY_ONLY_SOURCE_BASIS}
        and isinstance(missing_symbols, list)
        and missing_symbols
        == [symbol for symbol in _FIXED_SYMBOLS if symbol in missing_symbols]
        and len(set(missing_symbols)) == len(missing_symbols)
        and isinstance(capture_incomplete, bool)
        and capture_incomplete == (source_basis == LIBRARY_ONLY_SOURCE_BASIS)
        and (
            (
                source_basis == LIBRARY_ONLY_SOURCE_BASIS
                and bool(missing_symbols)
                and isinstance(capture_evidence_sha256, str)
                and len(capture_evidence_sha256) == 64
                and set(capture_evidence_sha256) <= _SHA256
            )
            or (
                source_basis == STANDARD_SOURCE_BASIS
                and not missing_symbols
                and capture_evidence_sha256 is None
            )
        )
    )
    if not valid:
        return {
            "status": "INVALID",
            "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            "automatic_promotion": False,
        }
    return {
        "status": material.get("status"),
        "reason_code": material.get("reason_code"),
        "phase": material.get("phase"),
        "scheduled_for_utc": material.get("scheduled_for_utc"),
        "campaign_sha256": material.get("campaign_sha256"),
        "source_dataset_manifest_sha256": material.get(
            "source_dataset_manifest_sha256"
        ),
        "holdout_access_state": material.get("holdout_access_state"),
        "source_basis": source_basis,
        "capture_incomplete": capture_incomplete,
        "missing_symbols": missing_symbols,
        "capture_evidence_sha256": capture_evidence_sha256,
        "top_candidate_genome_ids": top_candidates,
        "receipt_sha256": claimed,
        "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
        "automatic_promotion": False,
    }


def run_scheduled_evolution(
    *,
    state_root: Path,
    phase: str,
    scheduled_for_utc: datetime,
    source_basis: str = STANDARD_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    """Run one bounded REAL-fixture campaign and persist sanitized evidence."""

    root = Path(state_root).resolve()
    scheduled = _require_utc(scheduled_for_utc, "scheduled_for_utc")
    if phase not in _PHASES:
        raise ScheduledEvolutionError("scheduled evolution phase is invalid")
    normalized_missing, normalized_evidence = _validated_source_context(
        phase=phase,
        source_basis=source_basis,
        missing_symbols=missing_symbols,
        capture_evidence_sha256=capture_evidence_sha256,
    )
    library_only = source_basis == LIBRARY_ONLY_SOURCE_BASIS
    if not _outside_regular_hours(scheduled):
        return _skip(
            state_root=root,
            phase=phase,
            scheduled_for_utc=scheduled,
            reason_code="REGULAR_HOURS_EVOLUTION_FORBIDDEN",
            source_basis=source_basis,
            missing_symbols=normalized_missing,
            capture_evidence_sha256=normalized_evidence,
        )
    fixture_root = root / "research" / "fixtures"
    if not fixture_root.is_dir() or fixture_root.is_symlink():
        return _skip(
            state_root=root,
            phase=phase,
            scheduled_for_utc=scheduled,
            reason_code="VERIFIED_REAL_FIXTURES_UNAVAILABLE",
            source_basis=source_basis,
            missing_symbols=normalized_missing,
            capture_evidence_sha256=normalized_evidence,
        )
    try:
        dataset = load_verified_historical_episodes(
            fixture_root,
            as_of_utc=scheduled,
            library_only=library_only,
        )
    except HistoricalEvolutionDataError:
        return _skip(
            state_root=root,
            phase=phase,
            scheduled_for_utc=scheduled,
            reason_code=(
                "VERIFIED_LIBRARY_ONLY_FIXTURES_INSUFFICIENT_OR_INVALID"
                if library_only
                else "VERIFIED_REAL_FIXTURES_INSUFFICIENT_OR_INVALID"
            ),
            source_basis=source_basis,
            missing_symbols=normalized_missing,
            capture_evidence_sha256=normalized_evidence,
        )

    limits = _CAMPAIGN_LIMITS[phase]
    seed = _campaign_seed(phase, scheduled)
    campaign_slot = (
        _week_id(scheduled)
        if phase == "weekly"
        else scheduled.astimezone(NEW_YORK).date().isoformat()
    )
    proposal_intake = GrammarProposalInbox(root / "brain").ingest_for_campaign(
        f"{phase}-{campaign_slot}".lower(),
        maximum_candidates=limits["population_size"] - 1,
    )
    grammar_search_prior = load_campaign_search_prior(root / "brain")
    seed_genomes: tuple[ArenaGenome, ...] = (
        StrategyGenome(),
        *proposal_intake.accepted_genomes,
    )
    campaign = run_market_evolution_campaign(
        seed_genomes,
        dataset.episodes,
        config=CampaignConfig(
            generations=limits["generations"],
            population_size=limits["population_size"],
            survivor_count=limits["survivor_count"],
            world_count=limits["world_count"],
            seed=seed,
            workers=limits["workers"],
            grammar_search_prior=grammar_search_prior,
        ),
        world_config=WorldGenerationConfig(
            as_of_utc=scheduled,
            seed=seed,
            world_count=limits["world_count"],
        ),
    )
    final = campaign.generations[-1]
    champion_id = final.arena.champion_genome_id
    champion = next(
        item for item in final.population if item.genome_id == champion_id
    )
    slot = campaign_slot
    archive = EvolutionArchive(
        root / "evolution" / "archive" / phase / slot
    )
    for generation in campaign.generations:
        archive.write_campaign_generation(generation)
    campaign_path = archive.write_campaign(campaign)

    holdout_state = "FORBIDDEN_NIGHTLY"
    holdout_evaluation_sha256: str | None = None
    holdout_ledger_event_sha256: str | None = None
    winner_governance: dict[str, object] = {
        "winner_strategy_artifact_sha256": None,
        "winner_strategy_artifact_path": None,
        "winner_shadow_registration": "NOT_ELIGIBLE_WITHOUT_COMPLETED_WEEKLY_HOLDOUT",
        "winner_shadow_registration_revision": None,
        "machine_gate_policy_sha256": POLICY_CONTENT_SHA256,
        "winner_interpreter_authority": (
            GRAMMAR_INTERPRETER_AUTHORITY
            if isinstance(champion, GrammarGenome)
            else "NONE_STAGE_1"
        ),
        "statistical_advancement_status": "BLOCKED_MISSING_DSR_PBO_ABLATION",
        "statistical_advancement_reason_codes": [
            "DSR_UNAVAILABLE",
            "PBO_UNAVAILABLE",
            "FEATURE_ABLATION_UNAVAILABLE",
        ],
    }
    if phase == "weekly":
        week = _week_id(scheduled)
        with HoldoutAccessLedger(
            root / "evolution" / "holdout_access.sqlite3"
        ) as ledger:
            reservation = ledger.reserve(
                week_id=week,
                dataset_manifest_sha256=(
                    dataset.metadata.dataset_manifest_sha256
                ),
                campaign_sha256=campaign.campaign_sha256,
                champion_genome_id=champion.genome_id,
                scheduled_for_utc=scheduled,
            )
            if reservation is None:
                holdout_state = "ALREADY_ACCESSED_THIS_WEEK"
            else:
                access_id, holdout_ledger_event_sha256 = reservation
                close_receipt = create_experiment_close_receipt(
                    dataset,
                    campaign,
                    champion,
                )
                final_root = (
                    root / "evolution" / "holdout" / week / access_id
                )
                final_root.mkdir(parents=True, exist_ok=True)
                try:
                    write_experiment_close_receipt(
                        final_root / "experiment_close.json",
                        close_receipt,
                    )
                    final_holdout = finalize_champion_holdout(
                        fixture_root,
                        dataset=dataset,
                        campaign=campaign,
                        champion=champion,
                        receipt=close_receipt,
                        cost_schedule=TradingCostSchedule(),
                        output_path=final_root / "final_holdout.json",
                    )
                except Exception:
                    holdout_state = "FAILED_SAFE_RETRY_FORBIDDEN"
                    holdout_ledger_event_sha256 = ledger.record_outcome(
                        week_id=week,
                        access_id=access_id,
                        status="FAILED_SAFE",
                        evidence_sha256=None,
                    )
                else:
                    holdout_state = "COMPLETED"
                    holdout_evaluation_sha256 = (
                        final_holdout.evaluation_sha256
                    )
                    holdout_ledger_event_sha256 = ledger.record_outcome(
                        week_id=week,
                        access_id=access_id,
                        status="COMPLETED",
                        evidence_sha256=holdout_evaluation_sha256,
                    )

    statistical_advancement = advancement_statistics(
        returns=None,
        lifetime_trials=None,
        strategy_returns=None,
        ablation_results=None,
    )
    if (
        phase == "weekly"
        and holdout_state == "COMPLETED"
        and holdout_evaluation_sha256 is not None
        and holdout_ledger_event_sha256 is not None
        and not statistical_advancement.promotion_blocked
    ):
        try:
            winner_governance = _register_weekly_winner_in_shadow(
                state_root=root,
                champion=champion,
                campaign_sha256=campaign.campaign_sha256,
                dataset_manifest_sha256=dataset.metadata.dataset_manifest_sha256,
                holdout_evaluation_sha256=holdout_evaluation_sha256,
                holdout_ledger_event_sha256=holdout_ledger_event_sha256,
            )
        except Exception:
            winner_governance["winner_shadow_registration"] = (
                "FAILED_SAFE_NO_PAPER_AUTHORITY"
            )
    elif phase == "weekly" and holdout_state == "COMPLETED":
        winner_governance["winner_shadow_registration"] = (
            "BLOCKED_MISSING_DSR_PBO_ABLATION"
        )

    top_candidate_ids = [
        item.genome_id
        for item in sorted(
            final.population,
            key=lambda item: item.genome_id,
        )
        if item.genome_id in set(final.survivor_genome_ids)
    ]
    status = (
        "CAMPAIGN_COMPLETED"
        if holdout_state
        not in {"FAILED_SAFE_RETRY_FORBIDDEN"}
        else "CAMPAIGN_COMPLETED_HOLDOUT_FAILED_SAFE"
    )
    payload = _receipt(
        phase=phase,
        scheduled_for_utc=scheduled,
        status=status,
        reason_code=(
            (
                "NIGHTLY_LIBRARY_ONLY_EVOLUTION_COMPLETED"
                if library_only
                else f"{phase.upper()}_EVOLUTION_COMPLETED"
            )
            if status == "CAMPAIGN_COMPLETED"
            else "WEEKLY_HOLDOUT_FAILED_SAFE"
        ),
        details={
            "campaign_sha256": campaign.campaign_sha256,
            "campaign_archive": str(campaign_path.resolve()),
            "source_mode": "VERIFIED_HISTORICAL_IEX_RECONSTRUCTION",
            "source_dataset_manifest_sha256": (
                dataset.metadata.dataset_manifest_sha256
            ),
            "source_inventory_sha256": dataset.metadata.inventory_sha256,
            "source_basis": source_basis,
            "capture_incomplete": library_only,
            "missing_symbols": list(normalized_missing),
            "capture_evidence_sha256": normalized_evidence,
            "library_complete_session_count": len(dataset.metadata.date_blocks),
            "library_fixture_count": sum(
                len(block.symbols) for block in dataset.metadata.date_blocks
            ),
            "source_episode_set_sha256": (
                campaign.source_episode_set_sha256
            ),
            "sealed_holdout_commitment_sha256": (
                dataset.sealed_holdout.commitment_sha256
            ),
            "holdout_access_state": holdout_state,
            "holdout_evaluation_sha256": holdout_evaluation_sha256,
            "holdout_ledger_event_sha256": (
                holdout_ledger_event_sha256
            ),
            "top_candidate_genome_ids": top_candidate_ids,
            "champion_genome_id": champion.genome_id,
            "completed_generations": len(campaign.generations),
            "population_size": limits["population_size"],
            "world_count": limits["world_count"],
            "worker_count": limits["workers"],
            "deterministic_seed": seed,
            "proposal_seed_genome_ids": [
                item.genome_id for item in proposal_intake.accepted_genomes
            ],
            "proposal_accepted_receipt_sha256s": list(
                proposal_intake.accepted_receipt_sha256s
            ),
            "proposal_rejected_receipt_sha256s": list(
                proposal_intake.rejected_receipt_sha256s
            ),
            "grammar_search_prior": grammar_search_prior.to_payload(),
            "selection_uses_holdout": False,
            "winner_promotion_authority": "SEALED_MACHINE_GATE_POLICY",
            **winner_governance,
        },
    )
    return _persist_receipt(
        state_root=root,
        phase=phase,
        slot=slot,
        payload=payload,
    )


def _safe_main(
    *,
    state_root: Path,
    phase: str,
    scheduled_for_utc: datetime,
    source_basis: str = STANDARD_SOURCE_BASIS,
    missing_symbols: Sequence[str] = (),
    capture_evidence_sha256: str | None = None,
) -> dict[str, object]:
    try:
        return run_scheduled_evolution(
            state_root=state_root,
            phase=phase,
            scheduled_for_utc=scheduled_for_utc,
            source_basis=source_basis,
            missing_symbols=missing_symbols,
            capture_evidence_sha256=capture_evidence_sha256,
        )
    except Exception:
        try:
            try:
                normalized_missing, normalized_evidence = (
                    _validated_source_context(
                        phase=phase if phase in _PHASES else "nightly",
                        source_basis=source_basis,
                        missing_symbols=missing_symbols,
                        capture_evidence_sha256=capture_evidence_sha256,
                    )
                )
            except Exception:
                source_basis = STANDARD_SOURCE_BASIS
                normalized_missing = ()
                normalized_evidence = None
            return _skip(
                state_root=state_root.resolve(),
                phase=phase if phase in _PHASES else "nightly",
                scheduled_for_utc=scheduled_for_utc,
                reason_code="EVOLUTION_FAILURE_SKIPPED_SAFE",
                source_basis=source_basis,
                missing_symbols=normalized_missing,
                capture_evidence_sha256=normalized_evidence,
            )
        except Exception:
            return {
                "schema_version": SCHEDULED_EVOLUTION_SCHEMA,
                "phase": phase,
                "status": "SKIPPED_SAFE",
                "reason_code": "EVOLUTION_FAILURE_RECEIPT_UNAVAILABLE",
                "adaptive_authority": "SHADOW_ONLY",
                "automatic_promotion": False,
                "paper_order_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                "broker_clients_constructed": 0,
                "orders_submitted": 0,
                "secret_values_included": False,
            }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m alpaca_bot.evolution.scheduled",
        description="Run one bounded brokerless off-hours evolution campaign.",
    )
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--phase", choices=sorted(_PHASES), required=True)
    parser.add_argument("--scheduled-for-utc", required=True)
    parser.add_argument(
        "--source-basis",
        choices=(STANDARD_SOURCE_BASIS, LIBRARY_ONLY_SOURCE_BASIS),
        default=STANDARD_SOURCE_BASIS,
    )
    parser.add_argument(
        "--missing-symbol",
        action="append",
        choices=_FIXED_SYMBOLS,
        default=[],
    )
    parser.add_argument("--capture-evidence-sha256")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    scheduled = _parse_utc(args.scheduled_for_utc)
    payload = _safe_main(
        state_root=args.state_root,
        phase=args.phase,
        scheduled_for_utc=scheduled,
        source_basis=args.source_basis,
        missing_symbols=tuple(args.missing_symbol),
        capture_evidence_sha256=args.capture_evidence_sha256,
    )
    print(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "HOLDOUT_LEDGER_SCHEMA",
    "LIBRARY_ONLY_SOURCE_BASIS",
    "SCHEDULED_EVOLUTION_SCHEMA",
    "STANDARD_SOURCE_BASIS",
    "HoldoutAccessLedger",
    "ScheduledEvolutionError",
    "load_scheduled_evolution_status",
    "persist_scheduled_skip",
    "run_scheduled_evolution",
]
