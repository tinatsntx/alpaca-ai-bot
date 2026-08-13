"""Immutable evidence ledgers for causal, delayed, and paper-operation facts.

The ledgers are deliberately separate.  A delayed consolidated observation may
score an earlier causal decision, but it can never be represented as evidence
that was available to that decision.  This module has no broker, order, account,
credential, network, or strategy-selection dependency.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Mapping, Sequence

from .domain import canonical_json, require_identifier, require_utc
from .path_identity import canonical_path, path_has_link_component


LEDGER_SCHEMA = "evidence-ledger-record-v1"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_MAX_RECORD_BYTES = 2 * 1024 * 1024


class EvidenceLedgerError(RuntimeError):
    """A ledger record or its immutable storage violated its contract."""


class EvidenceLedgerKind(str, Enum):
    CAUSAL_IEX = "causal_iex"
    DELAYED_SIP = "delayed_sip"
    PAPER_OPERATIONS = "paper_operations"
    RESEARCH_TRIALS = "research_trials"


def _utc_text(value: datetime, name: str) -> str:
    return require_utc(value, name).isoformat().replace("+00:00", "Z")


def _hashes(values: Sequence[str]) -> tuple[str, ...]:
    result = tuple(values)
    if len(result) != len(set(result)) or any(
        not isinstance(value, str) or _SHA256.fullmatch(value) is None
        for value in result
    ):
        raise EvidenceLedgerError(
            "lineage must contain unique lowercase SHA-256 values"
        )
    return result


def _safe_root(root: Path) -> Path:
    selected = canonical_path(root)
    if path_has_link_component(selected):
        raise EvidenceLedgerError(
            "ledger paths cannot traverse links or reparse points"
        )
    selected.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(selected) or not selected.is_dir():
        raise EvidenceLedgerError("ledger root is unavailable or unsafe")
    return selected


def _write_once(path: Path, raw: bytes) -> None:
    if len(raw) > _MAX_RECORD_BYTES:
        raise EvidenceLedgerError("ledger record exceeds its fixed byte bound")
    if path.exists():
        if path.is_symlink() or not path.is_file() or path.read_bytes() != raw:
            raise EvidenceLedgerError("immutable ledger record conflicts")
        return
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        if path.is_symlink() or not path.is_file() or path.read_bytes() != raw:
            raise EvidenceLedgerError("immutable ledger record conflicts") from None
        return
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        raise


@dataclass(frozen=True, slots=True)
class PublishedEvidenceRecord:
    kind: EvidenceLedgerKind
    record_sha256: str
    path: Path
    record: Mapping[str, object]


class ImmutableEvidenceLedger:
    """One content-addressed ledger with a fixed evidence authority."""

    def __init__(self, state_root: Path, kind: EvidenceLedgerKind | str) -> None:
        try:
            selected = EvidenceLedgerKind(kind)
        except ValueError as exc:
            raise EvidenceLedgerError("ledger kind is invalid") from exc
        base = _safe_root(Path(state_root))
        root = _safe_root(base / "evidence-ledgers" / selected.value)
        self.kind = selected
        self.root = root

    def append(
        self,
        *,
        record_type: str,
        recorded_at_utc: datetime,
        material: Mapping[str, object],
        lineage_sha256s: Sequence[str],
    ) -> PublishedEvidenceRecord:
        record_name = require_identifier(record_type, "record_type")
        if not isinstance(material, Mapping):
            raise TypeError("material must be a mapping")
        selected_material = dict(material)
        self._validate_material(selected_material)
        record: dict[str, object] = {
            "schema_version": LEDGER_SCHEMA,
            "ledger_kind": self.kind.value,
            "record_type": record_name,
            "recorded_at_utc": _utc_text(recorded_at_utc, "recorded_at_utc"),
            "material": selected_material,
            "lineage_sha256s": list(_hashes(lineage_sha256s)),
            "authority": {
                "broker_clients_created": 0,
                "order_intents_created": 0,
                "orders_submitted": 0,
                "orders_canceled": 0,
                "orders_replaced": 0,
                "position_mutations": 0,
                "live_money": "STRUCTURALLY_FORBIDDEN",
                "automatic_promotion": False,
            },
            "secret_values_included": False,
            "raw_provider_payloads_included": False,
        }
        raw = (canonical_json(record) + "\n").encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        path = self.root / f"{digest}.json"
        _write_once(path, raw)
        loaded = self.load(path)
        return PublishedEvidenceRecord(self.kind, digest, path, loaded)

    def load(self, path: Path) -> Mapping[str, object]:
        selected = canonical_path(path)
        if selected.parent != self.root or path_has_link_component(selected):
            raise EvidenceLedgerError("ledger record is outside its exact root")
        if selected.is_symlink() or not selected.is_file():
            raise EvidenceLedgerError("ledger record is not a direct regular file")
        raw = selected.read_bytes()
        if not raw or len(raw) > _MAX_RECORD_BYTES:
            raise EvidenceLedgerError("ledger record size is invalid")
        digest = hashlib.sha256(raw).hexdigest()
        if selected.name != f"{digest}.json":
            raise EvidenceLedgerError("ledger filename is not content-addressed")
        try:
            value = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise EvidenceLedgerError("ledger record is not strict JSON") from exc
        if not isinstance(value, dict) or raw != (canonical_json(value) + "\n").encode(
            "utf-8"
        ):
            raise EvidenceLedgerError("ledger record is not canonical JSON")
        if (
            value.get("schema_version") != LEDGER_SCHEMA
            or value.get("ledger_kind") != self.kind.value
        ):
            raise EvidenceLedgerError("ledger record contract differs")
        material = value.get("material")
        if not isinstance(material, dict):
            raise EvidenceLedgerError("ledger material is invalid")
        self._validate_material(material)
        return value

    def _validate_material(self, material: Mapping[str, object]) -> None:
        if self.kind is EvidenceLedgerKind.CAUSAL_IEX:
            if material.get("feed") != "iex":
                raise EvidenceLedgerError("causal ledger accepts IEX evidence only")
            decision = _parsed_utc(material.get("decision_at_utc"), "decision_at_utc")
            availability = _parsed_utc(
                material.get("latest_available_at_utc"),
                "latest_available_at_utc",
            )
            if availability > decision:
                raise EvidenceLedgerError(
                    "causal evidence was unavailable at decision time"
                )
            if material.get("causal_at_decision") is not True:
                raise EvidenceLedgerError(
                    "causal ledger requires an affirmative causal binding"
                )
        elif self.kind is EvidenceLedgerKind.DELAYED_SIP:
            if material.get("feed") != "sip":
                raise EvidenceLedgerError("delayed ledger accepts SIP evidence only")
            retrieved = _parsed_utc(
                material.get("retrieved_at_utc"), "retrieved_at_utc"
            )
            close = _parsed_utc(
                material.get("official_close_utc"), "official_close_utc"
            )
            if retrieved < close + timedelta(minutes=15):
                raise EvidenceLedgerError(
                    "SIP evidence was retrieved inside the delayed-data boundary"
                )
            if material.get("retroactive_decision_authority") is not False:
                raise EvidenceLedgerError(
                    "delayed SIP can never alter or backdate a decision"
                )
            purpose = material.get("purpose")
            if purpose == "RETROSPECTIVE_EVALUATION":
                causal = material.get("evaluates_causal_record_sha256")
                if not isinstance(causal, str) or _SHA256.fullmatch(causal) is None:
                    raise EvidenceLedgerError(
                        "retrospective SIP requires exact causal-record lineage"
                    )
            elif purpose == "NEXT_SESSION_RESEARCH":
                earliest = _parsed_utc(
                    material.get("earliest_decision_at_utc"),
                    "earliest_decision_at_utc",
                )
                if earliest <= retrieved:
                    raise EvidenceLedgerError(
                        "next-session SIP research must precede its earliest decision"
                    )
                if material.get("evaluates_causal_record_sha256") is not None:
                    raise EvidenceLedgerError(
                        "next-session SIP research cannot claim an earlier causal decision"
                    )
            else:
                raise EvidenceLedgerError("delayed SIP purpose is invalid")
        elif self.kind is EvidenceLedgerKind.PAPER_OPERATIONS:
            if material.get("paper_only") is not True:
                raise EvidenceLedgerError(
                    "operations ledger accepts paper operations only"
                )
            if material.get("alpha_label") is not False:
                raise EvidenceLedgerError(
                    "paper operations cannot be used as an alpha label"
                )
        else:
            if material.get("registered_before_outcome_access") is not True:
                raise EvidenceLedgerError(
                    "research trials must be registered before outcome access"
                )
            if material.get("automatic_promotion") is not False:
                raise EvidenceLedgerError(
                    "research trial records have no promotion authority"
                )


def _parsed_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise EvidenceLedgerError(f"{name} must be canonical UTC text")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise EvidenceLedgerError(f"{name} is invalid") from exc
    return require_utc(parsed, name)


__all__ = [
    "EvidenceLedgerError",
    "EvidenceLedgerKind",
    "ImmutableEvidenceLedger",
    "LEDGER_SCHEMA",
    "PublishedEvidenceRecord",
]
