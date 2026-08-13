"""Bounded SEC EDGAR corroboration records for filing-based catalyst claims."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import re

from .data import require_utc
from .domain import canonical_json, require_symbol


_ACCESSION = re.compile(r"\d{10}-\d{2}-\d{6}")
_CIK = re.compile(r"\d{1,10}")
_FORM = re.compile(r"[A-Z0-9][A-Z0-9/-]{0,15}")


class SecEvidenceError(ValueError):
    """SEC corroboration evidence is incomplete or causally invalid."""


@dataclass(frozen=True, slots=True)
class SecFilingEvidence:
    symbol: str
    cik: str
    accession_number: str
    form_type: str
    accepted_at_utc: datetime
    retrieved_at_utc: datetime
    source_document_sha256: str
    source_url_sha256: str
    correction_status: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        if _CIK.fullmatch(self.cik) is None:
            raise SecEvidenceError("CIK is invalid")
        object.__setattr__(self, "cik", self.cik.zfill(10))
        if _ACCESSION.fullmatch(self.accession_number) is None:
            raise SecEvidenceError("accession number is invalid")
        if _FORM.fullmatch(self.form_type) is None:
            raise SecEvidenceError("form type is invalid")
        accepted = require_utc(self.accepted_at_utc, "accepted_at_utc")
        retrieved = require_utc(self.retrieved_at_utc, "retrieved_at_utc")
        if retrieved < accepted:
            raise SecEvidenceError("SEC retrieval precedes filing acceptance")
        for value in (self.source_document_sha256, self.source_url_sha256):
            if len(value) != 64 or any(
                character not in "0123456789abcdef" for character in value
            ):
                raise SecEvidenceError("SEC source lineage is invalid")
        if self.correction_status not in {"ORIGINAL", "AMENDED_RESOLVED", "UNRESOLVED"}:
            raise SecEvidenceError("SEC correction status is invalid")

    @property
    def record_sha256(self) -> str:
        return hashlib.sha256(canonical_json(self).encode("utf-8")).hexdigest()

    def available_for(self, *, symbol: str, decision_at_utc: datetime) -> bool:
        return (
            require_symbol(symbol) == self.symbol
            and self.retrieved_at_utc <= require_utc(decision_at_utc, "decision_at_utc")
            and self.correction_status != "UNRESOLVED"
        )


__all__ = ["SecEvidenceError", "SecFilingEvidence"]
