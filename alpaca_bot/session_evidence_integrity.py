"""Bounded, fail-closed promotion evidence consumption.

This reader deliberately does not enumerate the cold evidence tree.  It starts
from bounded terminal-receipt pointers, authenticates every referenced
content-addressed envelope, resolves compact observed bars against their exact
read-only session buffer rows, and anchors terminal receipts to the session
engine database.  It has no broker, credential, execution, or order imports.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import threading
import time
from concurrent.futures import FIRST_EXCEPTION, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from typing import Callable, Iterator, Mapping, Protocol, Sequence

from .bar_gap_policy import (
    MAX_CONSECUTIVE_IMPUTED_BARS,
    MAX_IMPUTED_FRACTION_BPS,
    MAX_TOTAL_IMPUTED_BARS,
)
from .data import Feed, MarketBar, canonical_json, canonical_sha256
from .live_bar_gap_normalization import (
    BAR_GAP_FILL_CONTRACT,
    ImputedLiveMarketBar,
)


SESSION_EVIDENCE_SCHEMA = "autonomous_paper_session_evidence_v1"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
COMPACT_BAR_REFERENCE_SCHEMA = "persistent_iex_bar_reference_v1"
COMPACT_BAR_DELTA_V2_SCHEMA = "compact_iex_bar_delta_v2"
COMPACT_BAR_DELTA_SCHEMA = "compact_iex_bar_delta_v3"
COMPACT_BAR_LINEAGE_SCHEMA = "compact_iex_bar_lineage_v1"
COMPACT_BAR_REVISION_LINEAGE_SCHEMA = "compact_iex_bar_revision_lineage_v1"
MAX_PROMOTION_POINTERS = 20_000
MAX_REFERENCES_PER_RECEIPT = 2_048
MAX_TOTAL_REFERENCES = 100_000
MAX_EVIDENCE_KINDS = 128
MAX_POINTER_BYTES = 4 * 1024
MAX_RECEIPT_BYTES = 512 * 1024
MAX_ARTIFACT_BYTES = 1024 * 1024
MAX_TOTAL_BYTES = 64 * 1024 * 1024
MAX_PROMOTION_INDEX_BYTES = 64 * 1024 * 1024
MAX_PROMOTION_SESSION_REPORTS = 64
PROMOTION_EVIDENCE_DEADLINE_SECONDS = 60.0
PROMOTION_EVIDENCE_TOTAL_DEADLINE_SECONDS = 600.0
MAX_PROMOTION_VERIFY_WORKERS = 4
MAX_EVIDENCE_PREFIXES_PER_KIND = 256
MAX_CACHED_PATH_PREFIXES = MAX_EVIDENCE_KINDS * MAX_EVIDENCE_PREFIXES_PER_KIND + 1_024

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_KIND = re.compile(r"^[a-z][a-z0-9_]{2,47}$")
_SESSION_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_BUFFER_NAME = re.compile(r"^[0-9a-f]{64}\.sqlite3$")
_FROZEN_SESSION_SYMBOL_ORDER = ("SPY", "QQQ", "IWM", "DIA")
_FROZEN_SESSION_SYMBOLS = frozenset(_FROZEN_SESSION_SYMBOL_ORDER)


class SessionEvidenceIntegrityError(RuntimeError):
    """Cold session evidence violates its immutable trust contract."""


class SessionEvidenceBoundExceeded(SessionEvidenceIntegrityError):
    """A fixed promotion-consumption resource bound was exhausted."""


@dataclass(frozen=True, slots=True)
class VerifiedPromotionReceipt:
    sha256: str
    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class _SessionCandidate:
    sha256: str
    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class PromotionEvidenceIntegrity:
    receipts: tuple[VerifiedPromotionReceipt, ...]
    integrity_violations: int
    complete: bool
    bound_exhausted: bool
    violation_reasons: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _CompactBatchMetadata:
    run_id: str
    session_date: str
    symbol: str
    bar_count: int
    source_event_ids: tuple[str, ...]
    source_record_sha256s: tuple[str, ...]
    source_lineage_sha256: str


@dataclass(frozen=True, slots=True)
class _ReceiptBinding:
    run_id: str
    session_date: str
    session_checksum: str | None
    calendar_sha256: str
    specification_sha256: str
    manifest_byte_sha256: str
    risk_policy_sha256: str
    strategy_id: str
    strategy_version: str
    model_id: str
    feed: str
    official_open_utc: datetime


@dataclass(frozen=True, slots=True)
class _DeltaSource:
    source_kind: str
    event_id: str
    record_sha256: str
    evidence_sha256: str | None = None

    def mapping(self) -> dict[str, object]:
        result: dict[str, object] = {
            "source_kind": self.source_kind,
            "event_id": self.event_id,
            "record_sha256": self.record_sha256,
        }
        if self.evidence_sha256 is not None:
            result["evidence_sha256"] = self.evidence_sha256
        return result

    @property
    def source_sha256(self) -> str:
        return canonical_sha256(self.mapping())


class _ImputationSummary:
    """Fixed-capacity point-update summary for normalized source origins."""

    _size = MAX_REFERENCES_PER_RECEIPT

    def __init__(self) -> None:
        width = self._size * 2
        self._length = [0] * width
        self._prefix = [0] * width
        self._suffix = [0] * width
        self._maximum = [0] * width
        self.imputed_count = 0

    def set(self, index: int, imputed: bool, *, appended: bool) -> None:
        if not 0 <= index < self._size:
            raise SessionEvidenceIntegrityError(
                "bar source index exceeds its fixed bound"
            )
        node = self._size + index
        was_active = self._length[node] == 1
        prior_imputed = self._maximum[node] == 1
        if appended and was_active:
            raise SessionEvidenceIntegrityError("bar source index was already active")
        if not appended and not was_active:
            raise SessionEvidenceIntegrityError("bar replacement index is inactive")
        if prior_imputed != imputed:
            self.imputed_count += 1 if imputed else -1
        value = 1 if imputed else 0
        self._length[node] = 1
        self._prefix[node] = value
        self._suffix[node] = value
        self._maximum[node] = value
        node //= 2
        while node:
            left = node * 2
            right = left + 1
            left_length = self._length[left]
            right_length = self._length[right]
            self._length[node] = left_length + right_length
            self._prefix[node] = self._prefix[left]
            if self._prefix[left] == left_length:
                self._prefix[node] += self._prefix[right]
            self._suffix[node] = self._suffix[right]
            if self._suffix[right] == right_length:
                self._suffix[node] += self._suffix[left]
            self._maximum[node] = max(
                self._maximum[left],
                self._maximum[right],
                self._suffix[left] + self._prefix[right],
            )
            node //= 2

    @property
    def source_count(self) -> int:
        return self._length[1]

    @property
    def maximum_consecutive(self) -> int:
        return self._maximum[1]


class _EvidenceBudget(Protocol):
    def check_deadline(self) -> None: ...

    def add_reference(self) -> None: ...

    def add_bytes(self, count: int) -> None: ...


@dataclass(slots=True)
class _ImmutablePrefixIndex:
    """Bounded directory identities shared by all session file readers."""

    _identities: dict[Path, tuple[int, int, int, int, int]] = field(
        default_factory=dict
    )
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _resolved_root: Path | None = None
    _frozen: bool = False
    file_snapshots: int = 0

    @staticmethod
    def _directory_identity(path: Path) -> tuple[int, int, int, int, int]:
        try:
            metadata = path.lstat()
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence prefix metadata is unavailable"
            ) from exc
        if _is_link_or_reparse(metadata):
            raise SessionEvidenceIntegrityError(
                "evidence links, junctions, and reparse points are forbidden"
            )
        if not stat.S_ISDIR(metadata.st_mode):
            raise SessionEvidenceIntegrityError("evidence prefix is not a directory")
        return _identity(metadata)

    def _validate_prefixes(self, root: Path, prefixes: Sequence[Path]) -> None:
        observed = tuple((path, self._directory_identity(path)) for path in prefixes)
        with self._lock:
            for path, identity in observed:
                expected = self._identities.get(path)
                if expected is not None and expected != identity:
                    raise SessionEvidenceIntegrityError(
                        "immutable evidence prefix identity changed"
                    )
            additions = sum(path not in self._identities for path, _ in observed)
            if additions and self._frozen:
                raise SessionEvidenceIntegrityError(
                    "frozen evidence prefix index is incomplete"
                )
            if len(self._identities) + additions > MAX_CACHED_PATH_PREFIXES:
                raise SessionEvidenceBoundExceeded(
                    "evidence prefix index exceeded its fixed bound"
                )
            new_paths = tuple(
                path
                for path, _identity_value in observed
                if path not in self._identities
            )
            if self._resolved_root is None:
                try:
                    self._resolved_root = root.resolve(strict=True)
                except OSError as exc:
                    raise SessionEvidenceIntegrityError(
                        "trusted evidence root could not be resolved"
                    ) from exc
            for path in new_paths:
                try:
                    path.resolve(strict=True).relative_to(self._resolved_root)
                except (OSError, ValueError) as exc:
                    raise SessionEvidenceIntegrityError(
                        "resolved evidence prefix escapes its trusted root"
                    ) from exc
            for path, identity in observed:
                self._identities.setdefault(path, identity)

    def register_path(self, root: Path, target: Path) -> None:
        chain = _path_chain(root, target)
        self._validate_prefixes(root, chain[:-1])

    def snapshot_directory(
        self, root: Path, target: Path
    ) -> tuple[int, int, int, int, int]:
        chain = _path_chain(root, target)
        self._validate_prefixes(root, chain)
        with self._lock:
            return self._identities[chain[-1]]

    def verify_directory(
        self,
        root: Path,
        target: Path,
        expected_identity: tuple[int, int, int, int, int],
    ) -> None:
        chain = _path_chain(root, target)
        self._validate_prefixes(root, chain)
        with self._lock:
            if self._identities.get(chain[-1]) != expected_identity:
                raise SessionEvidenceIntegrityError(
                    "evidence directory identity changed during verification"
                )

    def freeze(self) -> None:
        with self._lock:
            self._frozen = True

    def snapshot_file(self, root: Path, target: Path) -> tuple[int, int, int, int, int]:
        chain = _path_chain(root, target)
        self._validate_prefixes(root, chain[:-1])
        try:
            metadata = chain[-1].lstat()
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence path metadata is unavailable"
            ) from exc
        if _is_link_or_reparse(metadata):
            raise SessionEvidenceIntegrityError(
                "evidence links, junctions, and reparse points are forbidden"
            )
        if not stat.S_ISREG(metadata.st_mode):
            raise SessionEvidenceIntegrityError("evidence leaf is not a regular file")
        with self._lock:
            self.file_snapshots += 1
        return _identity(metadata)

    def verify_file(
        self,
        root: Path,
        target: Path,
        leaf_identity: tuple[int, int, int, int, int],
    ) -> None:
        chain = _path_chain(root, target)
        self._validate_prefixes(root, chain[:-1])
        try:
            metadata = chain[-1].lstat()
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence path metadata is unavailable"
            ) from exc
        if (
            _is_link_or_reparse(metadata)
            or not stat.S_ISREG(metadata.st_mode)
            or _identity(metadata) != leaf_identity
        ):
            raise SessionEvidenceIntegrityError(
                "evidence file identity changed during verification"
            )


@dataclass(slots=True)
class _ScanBudget:
    started_at: float
    monotonic: Callable[[], float]
    pointers: int = 0
    references: int = 0
    total_bytes: int = 0
    sessions: int = 0
    kind_directories: tuple[str, ...] | None = None
    kind_root_identity: tuple[int, int, int, int, int] | None = None
    kind_identities: tuple[tuple[str, tuple[int, int, int, int, int]], ...] = ()
    prefix_index: _ImmutablePrefixIndex = field(default_factory=_ImmutablePrefixIndex)

    def check_deadline(self) -> None:
        if (
            self.monotonic() - self.started_at
            > PROMOTION_EVIDENCE_TOTAL_DEADLINE_SECONDS
        ):
            raise SessionEvidenceBoundExceeded(
                "promotion evidence exceeded its fixed total deadline"
            )

    def add_pointer(self) -> None:
        self.check_deadline()
        self.pointers += 1
        if self.pointers > MAX_PROMOTION_POINTERS:
            raise SessionEvidenceBoundExceeded(
                "promotion evidence exceeded its fixed pointer bound"
            )

    def add_reference(self) -> None:
        self.check_deadline()
        self.references += 1
        if self.references > MAX_PROMOTION_POINTERS:
            raise SessionEvidenceBoundExceeded(
                "promotion evidence index exceeded its fixed reference bound"
            )

    def add_bytes(self, count: int) -> None:
        self.check_deadline()
        self.total_bytes += count
        if self.total_bytes > MAX_PROMOTION_INDEX_BYTES:
            raise SessionEvidenceBoundExceeded(
                "promotion evidence index exceeded its fixed byte bound"
            )

    def new_session(self) -> _Budget:
        self.reserve_session()
        return self.start_reserved_session()

    def reserve_session(self) -> None:
        self.check_deadline()
        self.sessions += 1
        if self.sessions > MAX_PROMOTION_SESSION_REPORTS:
            raise SessionEvidenceBoundExceeded(
                "promotion evidence exceeded its fixed session-report bound"
            )

    def start_reserved_session(self) -> _Budget:
        self.check_deadline()
        return _Budget(
            started_at=self.monotonic(),
            monotonic=self.monotonic,
            scan=self,
        )


@dataclass(slots=True)
class _Budget:
    started_at: float
    monotonic: Callable[[], float]
    scan: _ScanBudget
    references: int = 0
    total_bytes: int = 0

    def check_deadline(self) -> None:
        self.scan.check_deadline()
        if self.monotonic() - self.started_at >= PROMOTION_EVIDENCE_DEADLINE_SECONDS:
            raise SessionEvidenceBoundExceeded(
                "session evidence exceeded its fixed deadline"
            )

    def add_reference(self) -> None:
        self.check_deadline()
        self.references += 1
        if self.references > MAX_TOTAL_REFERENCES:
            raise SessionEvidenceBoundExceeded(
                "session evidence exceeded its fixed reference bound"
            )

    def add_bytes(self, count: int) -> None:
        self.check_deadline()
        self.total_bytes += count
        if self.total_bytes > MAX_TOTAL_BYTES:
            raise SessionEvidenceBoundExceeded(
                "session evidence exceeded its fixed byte bound"
            )


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _violation_reason(error: BaseException) -> str:
    if isinstance(error, SessionEvidenceIntegrityError):
        return type(error).__name__ + ":" + str(error)
    return type(error).__name__.upper()


def _strict_json(raw: bytes, name: str) -> dict[str, object]:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=lambda value: (_ for _ in ()).throw(
                ValueError(f"non-finite JSON constant {value}")
            ),
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        raise SessionEvidenceIntegrityError(f"{name} is not strict JSON") from exc
    if not isinstance(value, dict):
        raise SessionEvidenceIntegrityError(f"{name} must be a JSON object")
    return value


def _is_link_or_reparse(metadata: os.stat_result) -> bool:
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    attributes = getattr(metadata, "st_file_attributes", 0)
    return stat.S_ISLNK(metadata.st_mode) or bool(attributes & reparse)


def _identity(metadata: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        int(metadata.st_dev),
        int(metadata.st_ino),
        int(metadata.st_mode),
        int(metadata.st_size),
        int(metadata.st_mtime_ns),
    )


def _absolute_without_resolution(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _path_chain(root: Path, target: Path) -> tuple[Path, ...]:
    trusted_root = _absolute_without_resolution(root)
    selected = _absolute_without_resolution(target)
    try:
        relative = selected.relative_to(trusted_root)
    except ValueError as exc:
        raise SessionEvidenceIntegrityError(
            "evidence path escapes its trusted root"
        ) from exc
    chain = [trusted_root]
    current = trusted_root
    for part in relative.parts:
        if part in {"", ".", ".."}:
            raise SessionEvidenceIntegrityError("evidence path is not canonical")
        current /= part
        chain.append(current)
    return tuple(chain)


def _snapshot_chain(
    root: Path,
    target: Path,
    *,
    leaf_kind: str,
) -> tuple[tuple[Path, tuple[int, int, int, int, int]], ...]:
    chain = _path_chain(root, target)
    snapshot: list[tuple[Path, tuple[int, int, int, int, int]]] = []
    for index, item in enumerate(chain):
        try:
            metadata = item.lstat()
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence path metadata is unavailable"
            ) from exc
        if _is_link_or_reparse(metadata):
            raise SessionEvidenceIntegrityError(
                "evidence links, junctions, and reparse points are forbidden"
            )
        expected = leaf_kind if index == len(chain) - 1 else "directory"
        if expected == "directory" and not stat.S_ISDIR(metadata.st_mode):
            raise SessionEvidenceIntegrityError("evidence parent is not a directory")
        if expected == "file" and not stat.S_ISREG(metadata.st_mode):
            raise SessionEvidenceIntegrityError("evidence leaf is not a regular file")
        identity = _identity(metadata)
        if expected == "directory":
            identity = (*identity[:3], 0, 0)
        snapshot.append((item, identity))
    resolved_root = chain[0].resolve(strict=True)
    resolved_target = chain[-1].resolve(strict=True)
    try:
        resolved_target.relative_to(resolved_root)
    except ValueError as exc:
        raise SessionEvidenceIntegrityError(
            "resolved evidence path escapes its trusted root"
        ) from exc
    return tuple(snapshot)


def _verify_snapshot(
    root: Path,
    target: Path,
    snapshot: tuple[tuple[Path, tuple[int, int, int, int, int]], ...],
    *,
    leaf_kind: str,
) -> None:
    if _snapshot_chain(root, target, leaf_kind=leaf_kind) != snapshot:
        raise SessionEvidenceIntegrityError(
            f"evidence path changed during verification: {target.name}"
        )


def _prefix_index_for_budget(budget: _EvidenceBudget) -> _ImmutablePrefixIndex:
    if isinstance(budget, _Budget):
        return budget.scan.prefix_index
    if isinstance(budget, _ScanBudget):
        return budget.prefix_index
    raise SessionEvidenceIntegrityError("evidence budget has no prefix index")


def _read_bounded_file(
    root: Path,
    path: Path,
    *,
    maximum_bytes: int,
    budget: _EvidenceBudget,
) -> bytes:
    prefix_index = _prefix_index_for_budget(budget)
    leaf_identity = prefix_index.snapshot_file(root, path)
    leaf_size = leaf_identity[3]
    if not 1 <= leaf_size <= maximum_bytes:
        raise SessionEvidenceIntegrityError(
            "evidence file exceeds its fixed byte bound"
        )
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as exc:
        raise SessionEvidenceIntegrityError(
            "evidence file could not be opened"
        ) from exc
    try:
        if _identity(os.fstat(descriptor)) != leaf_identity:
            raise SessionEvidenceIntegrityError(
                "evidence file identity changed before reading"
            )
        chunks: list[bytes] = []
        remaining = maximum_bytes + 1
        while remaining > 0:
            budget.check_deadline()
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        if len(raw) != leaf_size or len(raw) > maximum_bytes:
            raise SessionEvidenceIntegrityError(
                "evidence file changed or exceeded its byte bound"
            )
        if _identity(os.fstat(descriptor)) != leaf_identity:
            raise SessionEvidenceIntegrityError(
                "evidence file identity changed while reading"
            )
    finally:
        os.close(descriptor)
    prefix_index.verify_file(root, path, leaf_identity)
    budget.add_bytes(len(raw))
    return raw


def _enumerate_pointer_paths(
    root: Path,
    inbox: Path,
    budget: _ScanBudget,
) -> tuple[Path, ...]:
    snapshot = budget.prefix_index.snapshot_directory(root, inbox)
    names: list[str] = []
    try:
        with os.scandir(inbox) as entries:
            for entry in entries:
                budget.add_pointer()
                if (
                    not entry.name.endswith(".json")
                    or _SHA256.fullmatch(entry.name[:-5]) is None
                    or not entry.is_file(follow_symlinks=False)
                ):
                    raise SessionEvidenceIntegrityError(
                        "nightly receipt pointer entry is invalid"
                    )
                names.append(entry.name)
    except SessionEvidenceIntegrityError:
        raise
    except OSError as exc:
        raise SessionEvidenceIntegrityError(
            "nightly receipt pointer enumeration failed"
        ) from exc
    budget.prefix_index.verify_directory(root, inbox, snapshot)
    return tuple(inbox / name for name in sorted(names))


def _string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise SessionEvidenceIntegrityError(f"{name} is invalid")
    return value


def _sha256(value: object, name: str) -> str:
    selected = _string(value, name)
    if _SHA256.fullmatch(selected) is None:
        raise SessionEvidenceIntegrityError(f"{name} is invalid")
    return selected


def _integer(value: object, name: str, *, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SessionEvidenceIntegrityError(f"{name} is invalid")
    if maximum is not None and value > maximum:
        raise SessionEvidenceIntegrityError(f"{name} exceeds its fixed bound")
    return value


def _sequence(value: object, name: str) -> tuple[object, ...]:
    if not isinstance(value, list):
        raise SessionEvidenceIntegrityError(f"{name} must be a list")
    return tuple(value)


def _string_sequence(
    value: object,
    name: str,
    *,
    sha256: bool = False,
) -> tuple[str, ...]:
    items = _sequence(value, name)
    if len(items) > MAX_REFERENCES_PER_RECEIPT:
        raise SessionEvidenceIntegrityError(f"{name} exceeds its fixed bound")
    result = tuple(_string(item, name) for item in items)
    if sha256 and any(_SHA256.fullmatch(item) is None for item in result):
        raise SessionEvidenceIntegrityError(f"{name} contains an invalid SHA-256")
    if len(result) != len(set(result)):
        raise SessionEvidenceIntegrityError(f"{name} contains duplicates")
    return result


def _receipt_binding(
    receipt: Mapping[str, object], *, require_session_checksum: bool
) -> _ReceiptBinding:
    session_date = _string(receipt.get("session_date"), "receipt session date")
    if (
        _SESSION_DATE.fullmatch(session_date) is None
        or receipt.get("official_context_session_date") != session_date
    ):
        raise SessionEvidenceIntegrityError("receipt official session scope differs")
    feed = _string(receipt.get("feed"), "receipt feed")
    if feed != Feed.IEX.value:
        raise SessionEvidenceIntegrityError("receipt feed is not IEX")
    session_checksum_value = receipt.get("session_checksum")
    session_checksum = (
        None
        if session_checksum_value is None and not require_session_checksum
        else _sha256(session_checksum_value, "receipt session checksum")
    )
    return _ReceiptBinding(
        run_id=_string(receipt.get("run_id"), "receipt run_id"),
        session_date=session_date,
        session_checksum=session_checksum,
        calendar_sha256=_sha256(
            receipt.get("calendar_sha256"), "receipt calendar SHA-256"
        ),
        specification_sha256=_sha256(
            receipt.get("specification_sha256"), "receipt specification SHA-256"
        ),
        manifest_byte_sha256=_sha256(
            receipt.get("manifest_byte_sha256"), "receipt manifest SHA-256"
        ),
        risk_policy_sha256=_sha256(
            receipt.get("risk_policy_sha256"), "receipt risk-policy SHA-256"
        ),
        strategy_id=_string(receipt.get("strategy_id"), "receipt strategy ID"),
        strategy_version=_string(
            receipt.get("strategy_version"), "receipt strategy version"
        ),
        model_id=_string(receipt.get("model_id"), "receipt model ID"),
        feed=feed,
        official_open_utc=_parse_tagged_datetime(
            receipt.get("official_open_utc"), "receipt official open"
        ),
    )


def _empty_delta_lineage() -> str:
    return canonical_sha256(
        {"schema_version": COMPACT_BAR_LINEAGE_SCHEMA, "source_count": 0}
    )


def _roll_delta_lineage(previous: str, sources: Sequence[_DeltaSource]) -> str:
    result = previous
    for source in sources:
        result = canonical_sha256(
            {
                "schema_version": COMPACT_BAR_LINEAGE_SCHEMA,
                "previous_lineage_sha256": result,
                "source_identity_sha256": source.source_sha256,
            }
        )
    return result


def _empty_revision_lineage() -> str:
    return canonical_sha256(
        {
            "schema_version": COMPACT_BAR_REVISION_LINEAGE_SCHEMA,
            "revision": 0,
            "source_count": 0,
        }
    )


def _revision_lineage(
    payload: Mapping[str, object], previous_lineage_sha256: str
) -> str:
    return canonical_sha256(
        {
            "schema_version": payload["schema_version"],
            "previous_lineage_sha256": payload["previous_lineage_sha256"],
            "previous_bar_batch_sha256": payload["previous_bar_batch_sha256"],
            "run_id": payload["run_id"],
            "session_date": payload["session_date"],
            "session_checksum": payload["session_checksum"],
            "calendar_sha256": payload["calendar_sha256"],
            "specification_sha256": payload["specification_sha256"],
            "manifest_byte_sha256": payload["manifest_byte_sha256"],
            "risk_policy_sha256": payload["risk_policy_sha256"],
            "strategy_id": payload["strategy_id"],
            "strategy_version": payload["strategy_version"],
            "model_id": payload["model_id"],
            "symbol": payload["symbol"],
            "feed": payload["feed"],
            "buffer_relative_path": payload["buffer_relative_path"],
            "revision": payload["revision"],
            "base_bar_count": payload["base_bar_count"],
            "replacements": payload["replacements"],
            "appended_sources": payload["appended_sources"],
            "result_bar_count": payload["result_bar_count"],
        }
    )


def _parse_tagged_datetime(value: object, name: str) -> datetime:
    if not isinstance(value, Mapping) or set(value) != {"$datetime_utc"}:
        raise SessionEvidenceIntegrityError(f"{name} is not a canonical UTC timestamp")
    raw = value["$datetime_utc"]
    if not isinstance(raw, str):
        raise SessionEvidenceIntegrityError(f"{name} is not a canonical UTC timestamp")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise SessionEvidenceIntegrityError(
            f"{name} is not a canonical UTC timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise SessionEvidenceIntegrityError(f"{name} is not a canonical UTC timestamp")
    return parsed


def _parse_tagged_decimal(value: object, name: str) -> Decimal:
    if not isinstance(value, Mapping) or set(value) != {"$decimal"}:
        raise SessionEvidenceIntegrityError(f"{name} is not a canonical decimal")
    raw = value["$decimal"]
    if not isinstance(raw, str):
        raise SessionEvidenceIntegrityError(f"{name} is not a canonical decimal")
    try:
        parsed = Decimal(raw)
    except (InvalidOperation, ValueError) as exc:
        raise SessionEvidenceIntegrityError(
            f"{name} is not a canonical decimal"
        ) from exc
    if not parsed.is_finite():
        raise SessionEvidenceIntegrityError(f"{name} is not a finite decimal")
    return parsed


def _private_sqlite_snapshot_image(raw: bytes) -> bytes:
    """Return a deserialize-safe private image without mutating evidence bytes."""

    if len(raw) < 100 or raw[:16] != b"SQLite format 3\x00":
        raise SessionEvidenceIntegrityError(
            "evidence database snapshot is not canonical SQLite"
        )
    journaling_versions = (raw[18], raw[19])
    if journaling_versions == (1, 1):
        return raw
    if journaling_versions != (2, 2):
        raise SessionEvidenceIntegrityError(
            "evidence database snapshot journaling header is invalid"
        )
    # A fully checkpointed WAL database retains WAL read/write header bytes even
    # after its sidecar is empty or removed.  SQLite cannot deserialize that
    # disk-oriented header into a private in-memory database.  Normalize only
    # this already authenticated copy to rollback-journal mode; the descriptor
    # bytes and identities remain unchanged and are reverified below.
    private = bytearray(raw)
    private[18:20] = b"\x01\x01"
    return bytes(private)


@contextmanager
def _read_only_database(
    root: Path,
    path: Path,
    budget: _EvidenceBudget,
) -> Iterator[sqlite3.Connection]:
    prefix_index = _prefix_index_for_budget(budget)
    snapshots: dict[Path, tuple[int, int, int, int, int]] = {
        path: prefix_index.snapshot_file(root, path)
    }
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(path) + suffix)
        try:
            sidecar.lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence database sidecar metadata is unavailable"
            ) from exc
        snapshots[sidecar] = prefix_index.snapshot_file(root, sidecar)
        if suffix == "-wal" and snapshots[sidecar][3] != 0:
            raise SessionEvidenceIntegrityError(
                "evidence database has an uncheckpointed WAL"
            )
    exceeded = False
    descriptor: int | None = None
    connection: sqlite3.Connection | None = None

    def progress() -> int:
        nonlocal exceeded
        try:
            budget.check_deadline()
        except SessionEvidenceBoundExceeded:
            exceeded = True
            return 1
        return 0

    try:
        leaf_identity = snapshots[path]
        leaf_size = leaf_identity[3]
        if not 1 <= leaf_size <= MAX_TOTAL_BYTES:
            raise SessionEvidenceBoundExceeded(
                "evidence database exceeded its fixed snapshot byte bound"
            )
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(path, flags)
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence database descriptor could not be opened"
            ) from exc
        if _identity(os.fstat(descriptor)) != leaf_identity:
            raise SessionEvidenceIntegrityError(
                "evidence database identity changed before snapshot reading"
            )
        chunks: list[bytes] = []
        remaining = leaf_size
        while remaining:
            budget.check_deadline()
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        if len(raw) != leaf_size:
            raise SessionEvidenceIntegrityError(
                "evidence database changed while snapshotting"
            )
        if _identity(os.fstat(descriptor)) != leaf_identity:
            raise SessionEvidenceIntegrityError(
                "evidence database identity changed while snapshotting"
            )
        budget.add_bytes(len(raw))
        budget.check_deadline()
        try:
            connection = sqlite3.connect(":memory:", timeout=1.0)
            deserialize = getattr(connection, "deserialize", None)
            if not callable(deserialize):
                raise SessionEvidenceIntegrityError(
                    "in-memory SQLite deserialization is unavailable"
                )
            deserialize(_private_sqlite_snapshot_image(raw))
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA temp_store=MEMORY")
            connection.execute("PRAGMA query_only=ON")
            connection.set_progress_handler(progress, 100)
        except SessionEvidenceIntegrityError:
            raise
        except sqlite3.Error as exc:
            raise SessionEvidenceIntegrityError(
                "read-only evidence database snapshot could not be opened"
            ) from exc
        del raw
        budget.check_deadline()
        yield connection
    except sqlite3.Error as exc:
        if exceeded:
            raise SessionEvidenceBoundExceeded(
                "promotion evidence exceeded its fixed deadline"
            ) from exc
        raise SessionEvidenceIntegrityError(
            "read-only evidence database query failed"
        ) from exc
    finally:
        if connection is not None:
            connection.close()
        if descriptor is not None:
            try:
                if _identity(os.fstat(descriptor)) != snapshots[path]:
                    raise SessionEvidenceIntegrityError(
                        "evidence database descriptor identity changed during verification"
                    )
            except OSError as exc:
                raise SessionEvidenceIntegrityError(
                    "evidence database descriptor could not be reverified"
                ) from exc
            finally:
                os.close(descriptor)
        for selected, snapshot in snapshots.items():
            prefix_index.verify_file(root, selected, snapshot)
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(path) + suffix)
            if sidecar in snapshots:
                continue
            try:
                sidecar.lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise SessionEvidenceIntegrityError(
                    "evidence database sidecar metadata is unavailable"
                ) from exc
            else:
                raise SessionEvidenceIntegrityError(
                    "evidence database sidecar appeared during verification"
                )


class _Resolver:
    def __init__(self, state_root: Path, budget: _EvidenceBudget) -> None:
        self.state_root = _absolute_without_resolution(state_root)
        self.evidence_root = self.state_root / "autonomy" / "session_evidence"
        self.budget = budget
        self._kind_directories: tuple[str, ...] | None = None

    def envelope(self, kind: str, digest: str) -> Mapping[str, object]:
        if _KIND.fullmatch(kind) is None:
            raise SessionEvidenceIntegrityError("evidence reference kind is invalid")
        _sha256(digest, "evidence reference SHA-256")
        path = self.evidence_root / kind / digest[:2] / f"{digest}.json"
        raw = _read_bounded_file(
            self.state_root,
            path,
            maximum_bytes=(
                MAX_RECEIPT_BYTES if kind == "session_receipt" else MAX_ARTIFACT_BYTES
            ),
            budget=self.budget,
        )
        if hashlib.sha256(raw).hexdigest() != digest:
            raise SessionEvidenceIntegrityError("evidence content hash differs")
        envelope = _strict_json(raw, "evidence envelope")
        if set(envelope) != {
            "schema_version",
            "kind",
            "payload",
            "live_money_authority",
        }:
            raise SessionEvidenceIntegrityError("evidence envelope schema is not exact")
        if (
            envelope["schema_version"] != SESSION_EVIDENCE_SCHEMA
            or envelope["kind"] != kind
            or envelope["live_money_authority"] != LIVE_MONEY_AUTHORITY
            or not isinstance(envelope["payload"], dict)
        ):
            raise SessionEvidenceIntegrityError("evidence envelope binding differs")
        return envelope

    def legacy_envelope(self, digest: str) -> tuple[str, Mapping[str, object]]:
        _sha256(digest, "legacy evidence SHA-256")
        matches: list[tuple[str, Mapping[str, object]]] = []
        for kind in self.kind_directories():
            self.budget.check_deadline()
            candidate = self.evidence_root / kind / digest[:2] / f"{digest}.json"
            try:
                metadata = candidate.lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise SessionEvidenceIntegrityError(
                    "legacy evidence metadata is unavailable"
                ) from exc
            if _is_link_or_reparse(metadata) or not stat.S_ISREG(metadata.st_mode):
                raise SessionEvidenceIntegrityError(
                    "legacy evidence leaf is not a regular no-follow file"
                )
            matches.append((kind, self.envelope(kind, digest)))
            if len(matches) > 1:
                raise SessionEvidenceIntegrityError(
                    "legacy evidence reference is ambiguous"
                )
        if len(matches) != 1:
            raise SessionEvidenceIntegrityError("legacy evidence reference is missing")
        return matches[0]

    def kind_directories(self) -> tuple[str, ...]:
        if self._kind_directories is not None:
            return self._kind_directories
        scan_budget = (
            self.budget.scan
            if isinstance(self.budget, _Budget)
            else self.budget
            if isinstance(self.budget, _ScanBudget)
            else None
        )
        if scan_budget is not None and scan_budget.kind_directories is not None:
            self.budget.check_deadline()
            try:
                root_metadata = self.evidence_root.lstat()
                if (
                    _is_link_or_reparse(root_metadata)
                    or not stat.S_ISDIR(root_metadata.st_mode)
                    or _identity(root_metadata) != scan_budget.kind_root_identity
                ):
                    raise SessionEvidenceIntegrityError(
                        "shared evidence kind index root changed"
                    )
                for name, expected_identity in scan_budget.kind_identities:
                    metadata = (self.evidence_root / name).lstat()
                    if (
                        _is_link_or_reparse(metadata)
                        or not stat.S_ISDIR(metadata.st_mode)
                        or _identity(metadata) != expected_identity
                    ):
                        raise SessionEvidenceIntegrityError(
                            "shared evidence kind index changed"
                        )
            except SessionEvidenceIntegrityError:
                raise
            except OSError as exc:
                raise SessionEvidenceIntegrityError(
                    "shared evidence kind index is unavailable"
                ) from exc
            self._kind_directories = scan_budget.kind_directories
            return self._kind_directories
        if scan_budget is None:
            raise SessionEvidenceIntegrityError(
                "evidence resolver has no shared scan budget"
            )
        snapshot = scan_budget.prefix_index.snapshot_directory(
            self.state_root,
            self.evidence_root,
        )
        kinds: list[str] = []
        kind_identities: list[tuple[str, tuple[int, int, int, int, int]]] = []
        try:
            with os.scandir(self.evidence_root) as entries:
                for entry in entries:
                    self.budget.check_deadline()
                    if entry.name == "nightly_inbox":
                        continue
                    if _KIND.fullmatch(entry.name) is None:
                        continue
                    if not entry.is_dir(follow_symlinks=False):
                        raise SessionEvidenceIntegrityError(
                            "evidence kind path is not a directory"
                        )
                    kinds.append(entry.name)
                    metadata = (self.evidence_root / entry.name).lstat()
                    if _is_link_or_reparse(metadata):
                        raise SessionEvidenceIntegrityError(
                            "evidence kind links and reparse points are forbidden"
                        )
                    kind_identities.append((entry.name, _identity(metadata)))
                    if len(kinds) > MAX_EVIDENCE_KINDS:
                        raise SessionEvidenceBoundExceeded(
                            "evidence kinds exceed their fixed bound"
                        )
        except SessionEvidenceIntegrityError:
            raise
        except OSError as exc:
            raise SessionEvidenceIntegrityError(
                "evidence kind enumeration failed"
            ) from exc
        scan_budget.prefix_index.verify_directory(
            self.state_root,
            self.evidence_root,
            snapshot,
        )
        self._kind_directories = tuple(sorted(kinds))
        if scan_budget is not None:
            root_metadata = self.evidence_root.lstat()
            if _is_link_or_reparse(root_metadata) or not stat.S_ISDIR(
                root_metadata.st_mode
            ):
                raise SessionEvidenceIntegrityError(
                    "evidence kind index root is invalid"
                )
            scan_budget.kind_directories = self._kind_directories
            scan_budget.kind_root_identity = _identity(root_metadata)
            scan_budget.kind_identities = tuple(sorted(kind_identities))
        return self._kind_directories

    def prebuild_prefix_index(self) -> None:
        if not isinstance(self.budget, _ScanBudget):
            raise SessionEvidenceIntegrityError(
                "evidence prefix index must be built by the scan resolver"
            )
        for kind in self.kind_directories():
            directory = self.evidence_root / kind
            snapshot = self.budget.prefix_index.snapshot_directory(
                self.state_root,
                directory,
            )
            count = 0
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        self.budget.check_deadline()
                        count += 1
                        if (
                            count > MAX_EVIDENCE_PREFIXES_PER_KIND
                            or re.fullmatch(r"[0-9a-f]{2}", entry.name) is None
                            or not entry.is_dir(follow_symlinks=False)
                        ):
                            raise SessionEvidenceIntegrityError(
                                "evidence digest-prefix index is invalid"
                            )
                        self.budget.prefix_index.snapshot_directory(
                            self.state_root,
                            directory / entry.name,
                        )
            except SessionEvidenceIntegrityError:
                raise
            except OSError as exc:
                raise SessionEvidenceIntegrityError(
                    "evidence digest-prefix enumeration failed"
                ) from exc
            self.budget.prefix_index.verify_directory(
                self.state_root,
                directory,
                snapshot,
            )

    def validate_references(self, receipt: Mapping[str, object]) -> None:
        legacy = _string_sequence(
            receipt.get("evidence_sha256s"),
            "receipt evidence_sha256s",
            sha256=True,
        )
        if not legacy:
            raise SessionEvidenceIntegrityError(
                "terminal receipt has no referenced evidence"
            )
        structured_value = receipt.get("evidence_references")
        if structured_value is None:
            selected_values: list[tuple[str, str, Mapping[str, object]]] = []
            for digest in legacy:
                self.budget.add_reference()
                kind, envelope = self.legacy_envelope(digest)
                selected_values.append((digest, kind, envelope))
            selected = tuple(selected_values)
        else:
            structured = _sequence(structured_value, "receipt evidence_references")
            if len(structured) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "receipt evidence_references exceeds its fixed bound"
                )
            references: list[tuple[str, str]] = []
            for item in structured:
                if not isinstance(item, Mapping) or set(item) != {"kind", "sha256"}:
                    raise SessionEvidenceIntegrityError(
                        "receipt evidence reference schema is not exact"
                    )
                kind = _string(item["kind"], "evidence reference kind")
                digest = _sha256(item["sha256"], "evidence reference SHA-256")
                references.append((kind, digest))
            if tuple(digest for _, digest in references) != legacy:
                raise SessionEvidenceIntegrityError(
                    "structured and legacy evidence references differ"
                )
            selected_values = []
            for kind, digest in references:
                self.budget.add_reference()
                selected_values.append((digest, kind, self.envelope(kind, digest)))
            selected = tuple(selected_values)
        heads_value = receipt.get("bar_batch_lineage_heads")
        compact = tuple(
            (digest, envelope)
            for digest, kind, envelope in selected
            if kind == "bar_batch"
        )
        delta_schemas: set[str] = set()
        for _, envelope in compact:
            compact_payload = envelope.get("payload")
            if isinstance(compact_payload, Mapping):
                schema = compact_payload.get("compact_schema_version")
                if schema in {COMPACT_BAR_DELTA_V2_SCHEMA, COMPACT_BAR_DELTA_SCHEMA}:
                    assert isinstance(schema, str)
                    delta_schemas.add(schema)
        if len(delta_schemas) > 1:
            raise SessionEvidenceIntegrityError(
                "terminal receipt mixes bar delta schema versions"
            )
        has_delta = bool(delta_schemas)
        if has_delta != (heads_value is not None):
            raise SessionEvidenceIntegrityError(
                "delta bar evidence and terminal heads differ"
            )
        binding = (
            _receipt_binding(receipt, require_session_checksum=has_delta)
            if compact
            else None
        )
        for _digest, kind, envelope in selected:
            if kind == "bar_batch":
                payload = envelope["payload"]
                assert isinstance(payload, Mapping)
                if payload.get("compact_schema_version") in {
                    COMPACT_BAR_DELTA_V2_SCHEMA,
                    COMPACT_BAR_DELTA_SCHEMA,
                }:
                    continue
                if payload.get("full_bar_snapshot_embedded") is False:
                    assert binding is not None
                    self.validate_compact_bar_batch(payload, binding=binding)
        if heads_value is not None:
            assert binding is not None
            self._validate_delta_heads(heads_value, compact, binding)

    def _validate_delta_heads(
        self,
        value: object,
        selected: tuple[tuple[str, Mapping[str, object]], ...],
        binding: _ReceiptBinding,
    ) -> None:
        references = _sequence(value, "receipt bar batch lineage heads")
        if len(references) > len(_FROZEN_SESSION_SYMBOLS):
            raise SessionEvidenceIntegrityError(
                "receipt bar batch head count exceeds the frozen universe"
            )
        parsed: list[tuple[str, str, int, int, str]] = []
        for item in references:
            if not isinstance(item, Mapping) or set(item) != {
                "symbol",
                "sha256",
                "revision",
                "result_bar_count",
                "result_lineage_sha256",
            }:
                raise SessionEvidenceIntegrityError(
                    "receipt bar batch head schema is not exact"
                )
            symbol = _string(item["symbol"], "bar batch lineage symbol")
            if symbol not in _FROZEN_SESSION_SYMBOLS:
                raise SessionEvidenceIntegrityError(
                    "bar batch lineage symbol is outside the frozen universe"
                )
            parsed.append(
                (
                    symbol,
                    _sha256(item["sha256"], "bar batch head SHA-256"),
                    _integer(
                        item["revision"],
                        "bar batch head revision",
                        maximum=MAX_REFERENCES_PER_RECEIPT,
                    ),
                    _integer(
                        item["result_bar_count"],
                        "bar batch head result count",
                        maximum=MAX_REFERENCES_PER_RECEIPT,
                    ),
                    _sha256(
                        item["result_lineage_sha256"],
                        "bar batch head result lineage SHA-256",
                    ),
                )
            )
        symbols = tuple(item[0] for item in parsed)
        expected_order = tuple(
            symbol for symbol in _FROZEN_SESSION_SYMBOL_ORDER if symbol in symbols
        )
        if len(set(symbols)) != len(symbols) or symbols != expected_order:
            raise SessionEvidenceIntegrityError(
                "receipt bar batch heads are not in frozen-universe order"
            )
        if tuple(item[1] for item in parsed) != tuple(digest for digest, _ in selected):
            raise SessionEvidenceIntegrityError(
                "receipt and top-level bar batch heads differ"
            )
        if len(parsed) != len(selected):
            raise SessionEvidenceIntegrityError(
                "receipt bar batch head set is incomplete"
            )
        for head, (_, envelope) in zip(parsed, selected, strict=True):
            payload = envelope.get("payload")
            if not isinstance(payload, Mapping):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta payload is invalid"
                )
            schema = payload.get("compact_schema_version")
            if schema == COMPACT_BAR_DELTA_V2_SCHEMA:
                self._validate_delta_chain_v2(head, envelope, binding)
            elif schema == COMPACT_BAR_DELTA_SCHEMA:
                self._validate_delta_chain_v3(head, envelope, binding)
            else:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta schema is unsupported"
                )

    def _validate_delta_chain_v2(
        self,
        head: tuple[str, str, int, int, str],
        head_envelope: Mapping[str, object],
        binding: _ReceiptBinding,
    ) -> None:
        symbol, head_sha256, head_revision, head_count, head_lineage = head
        chain: list[tuple[str, Mapping[str, object]]] = []
        visited: set[str] = set()
        digest = head_sha256
        envelope = head_envelope
        while True:
            if digest in visited:
                raise SessionEvidenceIntegrityError("bar batch delta chain has a cycle")
            visited.add(digest)
            if len(visited) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta chain exceeds its fixed bound"
                )
            payload = envelope.get("payload")
            if not isinstance(payload, Mapping):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta payload is invalid"
                )
            chain.append((digest, payload))
            previous_value = payload.get("previous_bar_batch_sha256")
            if previous_value is None:
                break
            digest = _sha256(previous_value, "previous bar batch SHA-256")
            self.budget.add_reference()
            envelope = self.envelope("bar_batch", digest)
        chain.reverse()
        if len(chain) != head_revision:
            raise SessionEvidenceIntegrityError("bar batch head revision differs")

        sources: list[_DeltaSource] = []
        lineage = _empty_delta_lineage()
        buffer_relative_path: str | None = None
        observed: dict[str, _DeltaSource] = {}
        derived: dict[str, _DeltaSource] = {}
        for expected_revision, (batch_sha256, payload) in enumerate(chain, start=1):
            parsed_path = self._validate_delta_scope(
                payload,
                binding=binding,
                symbol=symbol,
                schema=COMPACT_BAR_DELTA_V2_SCHEMA,
            )
            if buffer_relative_path is None:
                buffer_relative_path = parsed_path
            elif parsed_path != buffer_relative_path:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta buffer path changed within its chain"
                )
            revision = _integer(
                payload["revision"],
                "bar batch delta revision",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            previous = payload["previous_bar_batch_sha256"]
            expected_previous = (
                None if expected_revision == 1 else chain[expected_revision - 2][0]
            )
            if revision != expected_revision or previous != expected_previous:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta predecessor differs"
                )
            base_count = _integer(
                payload["base_bar_count"],
                "bar batch delta base count",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            base_lineage = _sha256(
                payload["base_lineage_sha256"], "bar batch delta base lineage"
            )
            if base_count != len(sources) or base_lineage != lineage:
                raise SessionEvidenceIntegrityError("bar batch delta base differs")
            replacements = _sequence(payload["replacements"], "bar batch replacements")
            if len(replacements) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch replacements exceed their fixed bound"
                )
            prior_index = -1
            for replacement in replacements:
                if not isinstance(replacement, Mapping) or set(replacement) != {
                    "index",
                    "prior_source_sha256",
                    "new_source",
                }:
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement schema is not exact"
                    )
                index = _integer(
                    replacement["index"],
                    "bar batch replacement index",
                    maximum=MAX_REFERENCES_PER_RECEIPT,
                )
                if index <= prior_index or index >= len(sources):
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement index differs"
                    )
                prior_index = index
                old = sources[index]
                if (
                    _sha256(
                        replacement["prior_source_sha256"],
                        "bar batch replacement prior source SHA-256",
                    )
                    != old.source_sha256
                ):
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement prior source differs"
                    )
                new = self._delta_source(replacement["new_source"])
                if old.source_kind == "OBSERVED" and new != old:
                    raise SessionEvidenceIntegrityError(
                        "an observed source cannot be replaced"
                    )
                sources[index] = new
                self._track_delta_source(new, observed=observed, derived=derived)
            appended_values = _sequence(
                payload["appended_sources"], "bar batch appended sources"
            )
            if len(appended_values) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch appended sources exceed their fixed bound"
                )
            appended = tuple(self._delta_source(item) for item in appended_values)
            for source in appended:
                self._track_delta_source(source, observed=observed, derived=derived)
            sources.extend(appended)
            if len({source.event_id for source in sources}) != len(sources):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta result has duplicate event IDs"
                )
            result_count = _integer(
                payload["result_bar_count"],
                "bar batch delta result count",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            if result_count != base_count + len(appended) or result_count != len(
                sources
            ):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta result count differs"
                )
            lineage = (
                _roll_delta_lineage(base_lineage, appended)
                if not replacements
                else _roll_delta_lineage(_empty_delta_lineage(), sources)
            )
            if (
                _sha256(
                    payload["result_lineage_sha256"],
                    "bar batch delta result lineage",
                )
                != lineage
            ):
                raise SessionEvidenceIntegrityError("bar batch delta lineage differs")
            self._validate_delta_summary(payload, sources)
            if expected_revision == len(chain) and (
                batch_sha256 != head_sha256
                or result_count != head_count
                or lineage != head_lineage
            ):
                raise SessionEvidenceIntegrityError("bar batch terminal head differs")
        assert buffer_relative_path is not None
        self._validate_delta_sources(
            buffer_relative_path,
            binding=binding,
            symbol=symbol,
            head=head,
            result_sources=tuple(sources),
            observed=tuple(observed.values()),
            derived=tuple(derived.values()),
        )

    def _validate_delta_chain_v3(
        self,
        head: tuple[str, str, int, int, str],
        head_envelope: Mapping[str, object],
        binding: _ReceiptBinding,
    ) -> None:
        """Replay one revision chain in time proportional to its deltas."""

        symbol, head_sha256, head_revision, head_count, head_lineage = head
        chain: list[tuple[str, Mapping[str, object]]] = []
        visited: set[str] = set()
        digest = head_sha256
        envelope = head_envelope
        while True:
            if digest in visited:
                raise SessionEvidenceIntegrityError("bar batch delta chain has a cycle")
            visited.add(digest)
            if len(visited) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta chain exceeds its fixed bound"
                )
            payload = envelope.get("payload")
            if not isinstance(payload, Mapping):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta payload is invalid"
                )
            chain.append((digest, payload))
            previous_value = payload.get("previous_bar_batch_sha256")
            if previous_value is None:
                break
            digest = _sha256(previous_value, "previous bar batch SHA-256")
            self.budget.add_reference()
            envelope = self.envelope("bar_batch", digest)
        chain.reverse()
        if len(chain) != head_revision:
            raise SessionEvidenceIntegrityError("bar batch head revision differs")

        sources: list[_DeltaSource] = []
        seen_event_ids: set[str] = set()
        seen_record_sha256s: set[str] = set()
        summary = _ImputationSummary()
        lineage = _empty_revision_lineage()
        buffer_relative_path: str | None = None
        observed: dict[str, _DeltaSource] = {}
        derived: dict[str, _DeltaSource] = {}
        for expected_revision, (batch_sha256, payload) in enumerate(chain, start=1):
            parsed_path = self._validate_delta_scope(
                payload,
                binding=binding,
                symbol=symbol,
                schema=COMPACT_BAR_DELTA_SCHEMA,
            )
            if buffer_relative_path is None:
                buffer_relative_path = parsed_path
            elif parsed_path != buffer_relative_path:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta buffer path changed within its chain"
                )
            revision = _integer(
                payload["revision"],
                "bar batch delta revision",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            previous = payload["previous_bar_batch_sha256"]
            expected_previous = (
                None if expected_revision == 1 else chain[expected_revision - 2][0]
            )
            if revision != expected_revision or previous != expected_previous:
                raise SessionEvidenceIntegrityError(
                    "bar batch delta predecessor differs"
                )
            base_count = _integer(
                payload["base_bar_count"],
                "bar batch delta base count",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            base_lineage = _sha256(
                payload["previous_lineage_sha256"],
                "bar batch delta previous lineage",
            )
            if base_count != len(sources) or base_lineage != lineage:
                raise SessionEvidenceIntegrityError("bar batch delta base differs")

            replacements = _sequence(payload["replacements"], "bar batch replacements")
            if len(replacements) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch replacements exceed their fixed bound"
                )
            prior_index = -1
            for replacement in replacements:
                if not isinstance(replacement, Mapping) or set(replacement) != {
                    "index",
                    "prior_source_sha256",
                    "new_source",
                }:
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement schema is not exact"
                    )
                index = _integer(
                    replacement["index"],
                    "bar batch replacement index",
                    maximum=MAX_REFERENCES_PER_RECEIPT,
                )
                if index <= prior_index or index >= len(sources):
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement index differs"
                    )
                prior_index = index
                old = sources[index]
                if (
                    _sha256(
                        replacement["prior_source_sha256"],
                        "bar batch replacement prior source SHA-256",
                    )
                    != old.source_sha256
                ):
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement prior source differs"
                    )
                new = self._delta_source(replacement["new_source"])
                if new == old:
                    raise SessionEvidenceIntegrityError(
                        "bar batch replacement does not change its source"
                    )
                if old.source_kind == "OBSERVED":
                    raise SessionEvidenceIntegrityError(
                        "an observed source cannot be replaced"
                    )
                seen_event_ids.remove(old.event_id)
                seen_record_sha256s.remove(old.record_sha256)
                if (
                    new.event_id in seen_event_ids
                    or new.record_sha256 in seen_record_sha256s
                ):
                    raise SessionEvidenceIntegrityError(
                        "bar batch delta result has duplicate source identity"
                    )
                seen_event_ids.add(new.event_id)
                seen_record_sha256s.add(new.record_sha256)
                sources[index] = new
                summary.set(
                    index,
                    new.source_kind == "DERIVED",
                    appended=False,
                )
                self._track_delta_source(new, observed=observed, derived=derived)

            appended_values = _sequence(
                payload["appended_sources"], "bar batch appended sources"
            )
            if len(appended_values) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "bar batch appended sources exceed their fixed bound"
                )
            for value in appended_values:
                source = self._delta_source(value)
                if (
                    source.event_id in seen_event_ids
                    or source.record_sha256 in seen_record_sha256s
                ):
                    raise SessionEvidenceIntegrityError(
                        "bar batch delta result has duplicate source identity"
                    )
                seen_event_ids.add(source.event_id)
                seen_record_sha256s.add(source.record_sha256)
                index = len(sources)
                sources.append(source)
                summary.set(
                    index,
                    source.source_kind == "DERIVED",
                    appended=True,
                )
                self._track_delta_source(source, observed=observed, derived=derived)

            result_count = _integer(
                payload["result_bar_count"],
                "bar batch delta result count",
                maximum=MAX_REFERENCES_PER_RECEIPT,
            )
            if (
                result_count != base_count + len(appended_values)
                or result_count != len(sources)
                or result_count != summary.source_count
            ):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta result count differs"
                )
            next_lineage = _revision_lineage(payload, lineage)
            if (
                _sha256(
                    payload["result_lineage_sha256"],
                    "bar batch delta result lineage",
                )
                != next_lineage
            ):
                raise SessionEvidenceIntegrityError("bar batch delta lineage differs")
            lineage = next_lineage
            self._validate_delta_summary_counts(
                payload,
                source_count=result_count,
                imputed_count=summary.imputed_count,
                maximum_consecutive=summary.maximum_consecutive,
            )
            if expected_revision == len(chain) and (
                batch_sha256 != head_sha256
                or result_count != head_count
                or lineage != head_lineage
            ):
                raise SessionEvidenceIntegrityError("bar batch terminal head differs")

        assert buffer_relative_path is not None
        self._validate_delta_sources_v3(
            buffer_relative_path,
            binding=binding,
            symbol=symbol,
            head=head,
            result_sources=tuple(sources),
            observed=tuple(observed.values()),
            derived=tuple(derived.values()),
            imputed_count=summary.imputed_count,
            maximum_consecutive=summary.maximum_consecutive,
        )

    def _validate_delta_scope(
        self,
        payload: Mapping[str, object],
        *,
        binding: _ReceiptBinding,
        symbol: str,
        schema: str,
    ) -> str:
        required = {
            "compact_schema_version",
            "run_id",
            "session_date",
            "session_checksum",
            "calendar_sha256",
            "specification_sha256",
            "manifest_byte_sha256",
            "risk_policy_sha256",
            "strategy_id",
            "strategy_version",
            "model_id",
            "symbol",
            "feed",
            "buffer_relative_path",
            "revision",
            "previous_bar_batch_sha256",
            "base_bar_count",
            "replacements",
            "appended_sources",
            "result_bar_count",
            "result_lineage_sha256",
            "bar_gap_fill_contract",
            "observed_bar_count",
            "imputed_bar_count",
            "normalized_bar_count",
            "maximum_consecutive_imputed_bars",
            "observed_imputed_fraction_bps",
            "full_bar_snapshot_embedded",
        }
        if schema == COMPACT_BAR_DELTA_SCHEMA:
            required.add("schema_version")
            required.add("previous_lineage_sha256")
        else:
            required.add("base_lineage_sha256")
        if set(payload) != required:
            missing = sorted(required - set(payload))
            unexpected = sorted(set(payload) - required)
            raise SessionEvidenceIntegrityError(
                "bar batch delta schema is not exact: "
                f"missing={missing}, unexpected={unexpected}"
            )
        for field_name in (
            "run_id",
            "session_date",
            "session_checksum",
            "calendar_sha256",
            "specification_sha256",
            "manifest_byte_sha256",
            "risk_policy_sha256",
            "strategy_id",
            "strategy_version",
            "model_id",
            "feed",
        ):
            if payload[field_name] != getattr(binding, field_name):
                raise SessionEvidenceIntegrityError(
                    "bar batch delta receipt scope differs"
                )
        if (
            payload["compact_schema_version"] != schema
            or (
                schema == COMPACT_BAR_DELTA_SCHEMA
                and payload["schema_version"] != COMPACT_BAR_REVISION_LINEAGE_SCHEMA
            )
            or (schema == COMPACT_BAR_DELTA_V2_SCHEMA and "schema_version" in payload)
            or payload["symbol"] != symbol
            or payload["feed"] != Feed.IEX.value
            or payload["full_bar_snapshot_embedded"] is not False
        ):
            raise SessionEvidenceIntegrityError("bar batch delta scope differs")
        return self._validate_buffer_relative_path(
            payload["buffer_relative_path"], binding.session_date
        )

    def _delta_source(self, value: object) -> _DeltaSource:
        if not isinstance(value, Mapping):
            raise SessionEvidenceIntegrityError("bar batch source is invalid")
        source_kind = value.get("source_kind")
        expected = (
            {"source_kind", "event_id", "record_sha256"}
            if source_kind == "OBSERVED"
            else {"source_kind", "event_id", "record_sha256", "evidence_sha256"}
            if source_kind == "DERIVED"
            else set()
        )
        if not expected or set(value) != expected:
            raise SessionEvidenceIntegrityError("bar batch source schema is not exact")
        return _DeltaSource(
            source_kind=str(source_kind),
            event_id=_string(value["event_id"], "bar batch source event ID"),
            record_sha256=_sha256(
                value["record_sha256"], "bar batch source record SHA-256"
            ),
            evidence_sha256=(
                None
                if source_kind == "OBSERVED"
                else _sha256(
                    value["evidence_sha256"], "bar batch source evidence SHA-256"
                )
            ),
        )

    def _track_delta_source(
        self,
        source: _DeltaSource,
        *,
        observed: dict[str, _DeltaSource],
        derived: dict[str, _DeltaSource],
    ) -> None:
        if source.source_kind == "OBSERVED":
            prior = observed.get(source.event_id)
            if prior is not None and prior != source:
                raise SessionEvidenceIntegrityError(
                    "an observed event maps to different canonical rows"
                )
            if prior is None:
                self.budget.add_reference()
            observed[source.event_id] = source
        else:
            if source.source_sha256 not in derived:
                self.budget.add_reference()
            derived[source.source_sha256] = source

    def _validate_delta_summary(
        self, payload: Mapping[str, object], sources: Sequence[_DeltaSource]
    ) -> None:
        observed_count = sum(source.source_kind == "OBSERVED" for source in sources)
        imputed_count = len(sources) - observed_count
        maximum_consecutive = 0
        current = 0
        for source in sources:
            if source.source_kind == "DERIVED":
                current += 1
                maximum_consecutive = max(maximum_consecutive, current)
            else:
                current = 0
        self._validate_delta_summary_counts(
            payload,
            source_count=len(sources),
            imputed_count=imputed_count,
            maximum_consecutive=maximum_consecutive,
        )

    def _validate_delta_summary_counts(
        self,
        payload: Mapping[str, object],
        *,
        source_count: int,
        imputed_count: int,
        maximum_consecutive: int,
    ) -> None:
        observed_count = source_count - imputed_count
        expected_fraction = (
            0 if not source_count else imputed_count * 10_000 // source_count
        )
        exact = {
            "observed_bar_count": observed_count,
            "imputed_bar_count": imputed_count,
            "normalized_bar_count": source_count,
            "maximum_consecutive_imputed_bars": maximum_consecutive,
            "observed_imputed_fraction_bps": expected_fraction,
        }
        actual = {
            name: _integer(
                payload[name],
                name,
                maximum=(
                    MAX_IMPUTED_FRACTION_BPS
                    if name == "observed_imputed_fraction_bps"
                    else MAX_REFERENCES_PER_RECEIPT
                ),
            )
            for name in exact
        }
        if actual != exact:
            raise SessionEvidenceIntegrityError("bar batch delta summary differs")
        if (
            payload["bar_gap_fill_contract"] != BAR_GAP_FILL_CONTRACT
            or imputed_count > MAX_TOTAL_IMPUTED_BARS
            or maximum_consecutive > MAX_CONSECUTIVE_IMPUTED_BARS
            or expected_fraction > MAX_IMPUTED_FRACTION_BPS
        ):
            raise SessionEvidenceIntegrityError(
                "bar batch delta imputation policy differs"
            )

    def _validate_buffer_relative_path(self, value: object, session_date: str) -> str:
        relative_value = _string(value, "observed buffer relative path")
        relative = PurePosixPath(relative_value)
        if (
            relative.is_absolute()
            or "\\" in relative_value
            or relative.as_posix() != relative_value
            or len(relative.parts) != 4
            or relative.parts[:2] != ("session_market_data", "buffers")
            or relative.parts[2] != session_date
            or _BUFFER_NAME.fullmatch(relative.parts[3]) is None
            or any(part in {"", ".", ".."} for part in relative.parts)
        ):
            raise SessionEvidenceIntegrityError("observed buffer path is invalid")
        return relative_value

    def _validate_buffer_scope(
        self,
        connection: sqlite3.Connection,
        binding: _ReceiptBinding,
        *,
        session_checksum: str | None = None,
    ) -> None:
        scope = connection.execute(
            "SELECT schema_version,feed,length(CAST(lineage_json AS BLOB)) AS "
            "lineage_bytes FROM buffer_scope WHERE singleton=1"
        ).fetchone()
        if (
            scope is None
            or scope["feed"] != binding.feed
            or not isinstance(scope["lineage_bytes"], int)
            or not 1 <= scope["lineage_bytes"] <= MAX_POINTER_BYTES
        ):
            raise SessionEvidenceIntegrityError("observed buffer scope is unavailable")
        lineage_row = connection.execute(
            "SELECT lineage_json FROM buffer_scope WHERE singleton=1"
        ).fetchone()
        if lineage_row is None:
            raise SessionEvidenceIntegrityError(
                "observed buffer lineage is unavailable"
            )
        self.budget.add_bytes(int(scope["lineage_bytes"]))
        lineage = _strict_json(
            str(lineage_row["lineage_json"]).encode("utf-8"), "buffer lineage"
        )
        expected_session_checksum = binding.session_checksum or session_checksum
        if expected_session_checksum is None:
            raise SessionEvidenceIntegrityError(
                "observed buffer session checksum is unavailable"
            )
        expected = {
            "session_date": {"$date": binding.session_date},
            "session_checksum": expected_session_checksum,
            "specification_sha256": binding.specification_sha256,
            "manifest_byte_sha256": binding.manifest_byte_sha256,
            "risk_policy_sha256": binding.risk_policy_sha256,
            "strategy_id": binding.strategy_id,
            "model_id": binding.model_id,
        }
        if (
            scope["schema_version"] not in {"iex-session-event-buffer-v2", "iex-session-event-buffer-v3"}
            or lineage != expected
        ):
            raise SessionEvidenceIntegrityError("observed buffer lineage differs")
        if scope["schema_version"] == "iex-session-event-buffer-v3":
            # v2 remains read-only historical evidence. New writable buffers must
            # carry the durable revision fence; an absent table is not an empty one.
            from .bar_revision_quarantine import validate_revision

            rows = connection.execute(
                "SELECT symbol,evidence_json,evidence_sha256 "
                "FROM bar_revision_quarantines_v1 LIMIT 5"
            ).fetchall()
            count = connection.execute(
                "SELECT value FROM counters WHERE name='quarantined_symbol_count'"
            ).fetchone()
            counter = 0 if count is None else count[0]
            if type(counter) is not int or len(rows) > 4 or len(rows) != counter:
                raise SessionEvidenceIntegrityError("buffer quarantine inventory differs")
            for row in rows:
                if row["symbol"] not in _FROZEN_SESSION_SYMBOLS:
                    raise SessionEvidenceIntegrityError("buffer quarantine symbol differs")
                raw = str(row["evidence_json"]).encode("utf-8")
                if len(raw) > 4096:
                    raise SessionEvidenceIntegrityError("buffer quarantine exceeds bound")
                self.budget.add_bytes(len(raw))
                try:
                    material = validate_revision(
                        _strict_json(raw, "bar revision quarantine"), symbol=row["symbol"],
                        session_date=date.fromisoformat(binding.session_date),
                        lineage_sha256=canonical_sha256(lineage),
                    )
                except (TypeError, ValueError, KeyError) as exc:
                    raise SessionEvidenceIntegrityError("buffer quarantine differs") from exc
                if (
                    canonical_json(material).encode("utf-8") != raw
                    or canonical_sha256(material) != row["evidence_sha256"]
                ):
                    raise SessionEvidenceIntegrityError("buffer quarantine digest differs")
                original = connection.execute(
                    "SELECT event_id,origin FROM bars WHERE symbol=? AND start_at=?",
                    (row["symbol"], str(material["start_at_utc"]).replace("+00:00", "Z")),
                ).fetchone()
                if original is None or original["origin"] != material["original_origin"]:
                    raise SessionEvidenceIntegrityError("buffer quarantine original differs")
                self.budget.add_reference()
                self._validate_observed_row(
                    connection, event_id=original["event_id"], symbol=row["symbol"],
                    record_sha256=str(material["original_record_sha256"]),
                )

    def _validate_delta_sources(
        self,
        buffer_relative_path: str,
        *,
        binding: _ReceiptBinding,
        symbol: str,
        head: tuple[str, str, int, int, str],
        result_sources: Sequence[_DeltaSource],
        observed: Sequence[_DeltaSource],
        derived: Sequence[_DeltaSource],
    ) -> None:
        relative = PurePosixPath(buffer_relative_path)
        database = self.state_root.joinpath(*relative.parts)
        with _read_only_database(self.state_root, database, self.budget) as connection:
            self._validate_buffer_scope(connection, binding)
            row = connection.execute(
                "SELECT run_id,symbol,revision,head_sha256,state_count,"
                "state_lineage_sha256,length(CAST(state_json AS BLOB)) AS state_bytes "
                "FROM bar_evidence_heads "
                "WHERE run_id=? AND symbol=?",
                (binding.run_id, symbol),
            ).fetchone()
            _head_symbol, head_sha256, revision, result_count, result_lineage = head
            if (
                row is None
                or row["run_id"] != binding.run_id
                or row["symbol"] != symbol
                or row["revision"] != revision
                or row["head_sha256"] != head_sha256
                or row["state_count"] != result_count
                or row["state_lineage_sha256"] != result_lineage
                or not isinstance(row["state_bytes"], int)
                or not 1 <= row["state_bytes"] <= MAX_ARTIFACT_BYTES
            ):
                raise SessionEvidenceIntegrityError(
                    "terminal bar batch head differs from the durable buffer head"
                )
            state_row = connection.execute(
                "SELECT state_json FROM bar_evidence_heads WHERE run_id=? AND symbol=?",
                (binding.run_id, symbol),
            ).fetchone()
            if state_row is None:
                raise SessionEvidenceIntegrityError(
                    "durable bar evidence head state is unavailable"
                )
            self.budget.add_bytes(int(row["state_bytes"]))
            state = _strict_json(
                str(state_row["state_json"]).encode("utf-8"),
                "bar evidence head state",
            )
            expected_state = {
                "schema_version": "iex-bar-evidence-state-v1",
                "run_id": binding.run_id,
                "session_date": binding.session_date,
                "session_checksum": binding.session_checksum,
                "symbol": symbol,
                "sources": [source.mapping() for source in result_sources],
            }
            if state != expected_state:
                raise SessionEvidenceIntegrityError(
                    "durable bar evidence head state differs"
                )
            for source in observed:
                self.budget.add_reference()
                self._validate_observed_row(
                    connection,
                    event_id=source.event_id,
                    record_sha256=source.record_sha256,
                    symbol=symbol,
                )
        references = [
            {
                "event_id": source.event_id,
                "record_sha256": source.record_sha256,
                "evidence_sha256": source.evidence_sha256,
            }
            for source in derived
        ]
        resolved = self._validate_derived_bars(
            references,
            run_id=binding.run_id,
            session_date=binding.session_date,
            symbol=symbol,
            contract=BAR_GAP_FILL_CONTRACT,
        )
        if resolved != tuple(
            (source.event_id, source.record_sha256) for source in derived
        ):
            raise SessionEvidenceIntegrityError("derived delta sources differ")

    def _validate_delta_sources_v3(
        self,
        buffer_relative_path: str,
        *,
        binding: _ReceiptBinding,
        symbol: str,
        head: tuple[str, str, int, int, str],
        result_sources: Sequence[_DeltaSource],
        observed: Sequence[_DeltaSource],
        derived: Sequence[_DeltaSource],
        imputed_count: int,
        maximum_consecutive: int,
    ) -> None:
        relative = PurePosixPath(buffer_relative_path)
        database = self.state_root.joinpath(*relative.parts)
        observed_rows: dict[str, tuple[int, MarketBar]] = {}
        with _read_only_database(self.state_root, database, self.budget) as connection:
            self._validate_buffer_scope(connection, binding)
            row = connection.execute(
                "SELECT run_id,symbol,revision,head_sha256,state_count,"
                "state_lineage_sha256,observed_bar_count,imputed_bar_count,"
                "maximum_consecutive_imputed_bars,observed_rowid_cursor "
                "FROM bar_evidence_heads_v3 WHERE run_id=? AND symbol=?",
                (binding.run_id, symbol),
            ).fetchone()
            _head_symbol, head_sha256, revision, result_count, result_lineage = head
            expected_observed_count = result_count - imputed_count
            if (
                row is None
                or row["run_id"] != binding.run_id
                or row["symbol"] != symbol
                or row["revision"] != revision
                or row["head_sha256"] != head_sha256
                or row["state_count"] != result_count
                or row["state_lineage_sha256"] != result_lineage
                or row["observed_bar_count"] != expected_observed_count
                or row["imputed_bar_count"] != imputed_count
                or row["maximum_consecutive_imputed_bars"] != maximum_consecutive
                or row["state_count"]
                != row["observed_bar_count"] + row["imputed_bar_count"]
            ):
                raise SessionEvidenceIntegrityError(
                    "terminal bar batch head differs from the durable v3 buffer head"
                )
            cursor = _integer(
                row["observed_rowid_cursor"],
                "durable observed rowid cursor",
                maximum=2**63 - 1,
            )
            source_rows = connection.execute(
                "SELECT source_index,source_kind,event_id,record_sha256,"
                "evidence_sha256 FROM bar_evidence_sources_v3 "
                "WHERE run_id=? AND symbol=? ORDER BY source_index "
                "LIMIT ?",
                (binding.run_id, symbol, MAX_REFERENCES_PER_RECEIPT + 1),
            ).fetchall()
            if len(source_rows) != len(result_sources):
                raise SessionEvidenceIntegrityError(
                    "durable v3 bar source count differs"
                )
            durable_sources: list[_DeltaSource] = []
            for expected_index, source_row in enumerate(source_rows):
                if source_row["source_index"] != expected_index:
                    raise SessionEvidenceIntegrityError(
                        "durable v3 bar source indexes are not contiguous"
                    )
                source_value: dict[str, object] = {
                    "source_kind": source_row["source_kind"],
                    "event_id": source_row["event_id"],
                    "record_sha256": source_row["record_sha256"],
                }
                if source_row["evidence_sha256"] is not None:
                    source_value["evidence_sha256"] = source_row["evidence_sha256"]
                durable_sources.append(self._delta_source(source_value))
            if tuple(durable_sources) != tuple(result_sources):
                raise SessionEvidenceIntegrityError(
                    "durable v3 bar sources differ from the replayed chain"
                )

            for index, source in enumerate(result_sources):
                if source.source_kind != "OBSERVED":
                    continue
                observed_row = self._validate_observed_row(
                    connection,
                    event_id=source.event_id,
                    record_sha256=source.record_sha256,
                    symbol=symbol,
                )
                rowid, bar = observed_row
                seconds = (bar.start_at - binding.official_open_utc).total_seconds()
                if seconds < 0 or seconds % 60 != 0 or int(seconds // 60) != index:
                    raise SessionEvidenceIntegrityError(
                        "observed bar official-session index differs"
                    )
                observed_rows[source.event_id] = observed_row
            if len(observed_rows) != len(observed):
                raise SessionEvidenceIntegrityError(
                    "observed v3 source history differs from final state"
                )
            expected_cursor = max(
                (rowid for rowid, _bar in observed_rows.values()), default=0
            )
            if cursor != expected_cursor:
                raise SessionEvidenceIntegrityError(
                    "durable observed rowid cursor differs"
                )
            candidate_rows = connection.execute(
                "SELECT rowid AS source_rowid,event_id,symbol,start_at,"
                "record_sha256 FROM bars WHERE symbol=? AND rowid<=? "
                "ORDER BY rowid LIMIT ?",
                (symbol, cursor, MAX_REFERENCES_PER_RECEIPT + 1),
            ).fetchall()
            if len(candidate_rows) > MAX_REFERENCES_PER_RECEIPT:
                raise SessionEvidenceIntegrityError(
                    "observed cursor coverage exceeds its fixed bound"
                )
            for candidate in candidate_rows:
                try:
                    started_at = datetime.fromisoformat(
                        str(candidate["start_at"]).replace("Z", "+00:00")
                    )
                    seconds = (started_at - binding.official_open_utc).total_seconds()
                except (TypeError, ValueError) as exc:
                    raise SessionEvidenceIntegrityError(
                        "observed cursor row timestamp is invalid"
                    ) from exc
                if seconds < 0 or seconds % 60 != 0:
                    continue
                source_index = int(seconds // 60)
                if source_index >= len(result_sources):
                    continue
                source = result_sources[source_index]
                if (
                    source.source_kind != "OBSERVED"
                    or candidate["symbol"] != symbol
                    or candidate["event_id"] != source.event_id
                    or candidate["record_sha256"] != source.record_sha256
                ):
                    raise SessionEvidenceIntegrityError(
                        "observed cursor coverage omits a canonical session row"
                    )
        references = [
            {
                "event_id": source.event_id,
                "record_sha256": source.record_sha256,
                "evidence_sha256": source.evidence_sha256,
            }
            for source in derived
        ]
        resolved = self._validate_derived_bars(
            references,
            run_id=binding.run_id,
            session_date=binding.session_date,
            symbol=symbol,
            contract=BAR_GAP_FILL_CONTRACT,
        )
        if resolved != tuple(
            (source.event_id, source.record_sha256) for source in derived
        ):
            raise SessionEvidenceIntegrityError("derived v3 delta sources differ")

    def _validate_observed_row(
        self,
        connection: sqlite3.Connection,
        *,
        event_id: str,
        record_sha256: str,
        symbol: str,
    ) -> tuple[int, MarketBar]:
        row = connection.execute(
            "SELECT rowid AS source_rowid,event_id,symbol,start_at,end_at,"
            "available_at,open,high,low,"
            "close,volume,sequence,record_sha256 FROM bars WHERE event_id=?",
            (event_id,),
        ).fetchone()
        if (
            row is None
            or row["event_id"] != event_id
            or row["symbol"] != symbol
            or row["record_sha256"] != record_sha256
        ):
            raise SessionEvidenceIntegrityError("observed bar row differs")
        try:
            bar = MarketBar(
                event_id=str(row["event_id"]),
                symbol=str(row["symbol"]),
                start_at=datetime.fromisoformat(
                    str(row["start_at"]).replace("Z", "+00:00")
                ),
                end_at=datetime.fromisoformat(
                    str(row["end_at"]).replace("Z", "+00:00")
                ),
                available_at=datetime.fromisoformat(
                    str(row["available_at"]).replace("Z", "+00:00")
                ),
                open=Decimal(str(row["open"])),
                high=Decimal(str(row["high"])),
                low=Decimal(str(row["low"])),
                close=Decimal(str(row["close"])),
                volume=Decimal(str(row["volume"])),
                feed=Feed.IEX,
                sequence=None if row["sequence"] is None else int(row["sequence"]),
            )
        except (ValueError, TypeError, InvalidOperation) as exc:
            raise SessionEvidenceIntegrityError("observed bar row is invalid") from exc
        if bar.checksum != record_sha256:
            raise SessionEvidenceIntegrityError("observed bar checksum differs")
        source_rowid = row["source_rowid"]
        if isinstance(source_rowid, bool) or not isinstance(source_rowid, int):
            raise SessionEvidenceIntegrityError("observed bar rowid is invalid")
        return source_rowid, bar

    def _compact_batch_metadata(
        self, payload: Mapping[str, object]
    ) -> _CompactBatchMetadata:
        required = {
            "run_id",
            "session_date",
            "symbol",
            "feed",
            "bar_gap_fill_contract",
            "observed_bar_count",
            "imputed_bar_count",
            "normalized_bar_count",
            "maximum_consecutive_imputed_bars",
            "observed_imputed_fraction_bps",
            "imputed_event_ids",
            "bar_count",
            "source_event_ids",
            "source_record_sha256s",
            "source_lineage_sha256",
            "observed_bar_buffer",
            "derived_bar_references",
            "full_bar_snapshot_embedded",
        }
        if set(payload) != required:
            raise SessionEvidenceIntegrityError(
                "compact bar evidence schema is not exact"
            )
        run_id = _string(payload["run_id"], "compact bar run_id")
        session_date = _string(payload["session_date"], "compact bar session_date")
        if _SESSION_DATE.fullmatch(session_date) is None:
            raise SessionEvidenceIntegrityError("compact bar session date is invalid")
        symbol = _string(payload["symbol"], "compact bar symbol")
        if symbol not in _FROZEN_SESSION_SYMBOLS or payload["feed"] != Feed.IEX.value:
            raise SessionEvidenceIntegrityError("compact bar scope differs")
        contract = _string(payload["bar_gap_fill_contract"], "bar gap-fill contract")
        if contract != BAR_GAP_FILL_CONTRACT:
            raise SessionEvidenceIntegrityError("bar gap-fill contract differs")
        counts = {
            name: _integer(payload[name], name, maximum=MAX_REFERENCES_PER_RECEIPT)
            for name in (
                "observed_bar_count",
                "imputed_bar_count",
                "normalized_bar_count",
                "maximum_consecutive_imputed_bars",
                "bar_count",
            )
        }
        fraction = _integer(
            payload["observed_imputed_fraction_bps"],
            "observed_imputed_fraction_bps",
            maximum=MAX_IMPUTED_FRACTION_BPS,
        )
        if (
            counts["imputed_bar_count"] > MAX_TOTAL_IMPUTED_BARS
            or counts["maximum_consecutive_imputed_bars"] > MAX_CONSECUTIVE_IMPUTED_BARS
        ):
            raise SessionEvidenceIntegrityError(
                "compact imputation bounds differ from the frozen policy"
            )
        event_ids = _string_sequence(payload["source_event_ids"], "source event IDs")
        record_sha256s = _string_sequence(
            payload["source_record_sha256s"],
            "source record SHA-256s",
            sha256=True,
        )
        imputed_ids = _string_sequence(
            payload["imputed_event_ids"], "imputed event IDs"
        )
        if (
            counts["observed_bar_count"] + counts["imputed_bar_count"]
            != counts["normalized_bar_count"]
            or counts["normalized_bar_count"] != counts["bar_count"]
            or counts["bar_count"] != len(event_ids)
            or len(event_ids) != len(record_sha256s)
            or counts["imputed_bar_count"] != len(imputed_ids)
            or len(event_ids) != len(set(event_ids))
            or not set(imputed_ids).issubset(event_ids)
        ):
            raise SessionEvidenceIntegrityError("compact bar counts differ")
        expected_fraction = (
            0
            if not event_ids
            else counts["imputed_bar_count"] * 10_000 // len(event_ids)
        )
        if fraction != expected_fraction:
            raise SessionEvidenceIntegrityError("compact bar imputed fraction differs")
        expected_lineage = canonical_sha256(
            {
                "source_event_ids": event_ids,
                "source_record_sha256s": record_sha256s,
            }
        )
        source_lineage_sha256 = _sha256(
            payload["source_lineage_sha256"], "source lineage"
        )
        if source_lineage_sha256 != expected_lineage:
            raise SessionEvidenceIntegrityError("compact source lineage differs")
        if payload["full_bar_snapshot_embedded"] is not False:
            raise SessionEvidenceIntegrityError(
                "compact evidence embedded a full bar snapshot"
            )
        return _CompactBatchMetadata(
            run_id=run_id,
            session_date=session_date,
            symbol=symbol,
            bar_count=counts["bar_count"],
            source_event_ids=event_ids,
            source_record_sha256s=record_sha256s,
            source_lineage_sha256=source_lineage_sha256,
        )

    def validate_compact_bar_batch(
        self, payload: Mapping[str, object], *, binding: _ReceiptBinding
    ) -> None:
        metadata = self._compact_batch_metadata(payload)
        run_id = metadata.run_id
        session_date = metadata.session_date
        symbol = metadata.symbol
        if run_id != binding.run_id or session_date != binding.session_date:
            raise SessionEvidenceIntegrityError("compact bar receipt scope differs")
        event_ids = metadata.source_event_ids
        record_sha256s = metadata.source_record_sha256s
        contract = _string(payload["bar_gap_fill_contract"], "bar gap-fill contract")
        counts = {
            name: _integer(payload[name], name, maximum=MAX_REFERENCES_PER_RECEIPT)
            for name in (
                "observed_bar_count",
                "imputed_bar_count",
                "maximum_consecutive_imputed_bars",
            )
        }
        imputed_ids = _string_sequence(
            payload["imputed_event_ids"], "imputed event IDs"
        )

        observed = self._validate_observed_bar_buffer(
            payload["observed_bar_buffer"],
            session_date=session_date,
            symbol=symbol,
            binding=binding,
        )
        derived = self._validate_derived_bars(
            payload["derived_bar_references"],
            run_id=run_id,
            session_date=session_date,
            symbol=symbol,
            contract=contract,
        )
        if (
            len(observed) != counts["observed_bar_count"]
            or len(derived) != counts["imputed_bar_count"]
        ):
            raise SessionEvidenceIntegrityError("compact source counts differ")
        if tuple(event_id for event_id, _ in derived) != imputed_ids:
            raise SessionEvidenceIntegrityError("imputed event ordering differs")
        combined = {event_id: digest for event_id, digest in (*observed, *derived)}
        if len(combined) != len(event_ids):
            raise SessionEvidenceIntegrityError("compact source identity is ambiguous")
        if tuple(combined.get(event_id) for event_id in event_ids) != record_sha256s:
            raise SessionEvidenceIntegrityError("compact source rows differ")
        maximum_consecutive = 0
        current = 0
        imputed_set = set(imputed_ids)
        for event_id in event_ids:
            if event_id in imputed_set:
                current += 1
                maximum_consecutive = max(maximum_consecutive, current)
            else:
                current = 0
        if maximum_consecutive != counts["maximum_consecutive_imputed_bars"]:
            raise SessionEvidenceIntegrityError(
                "compact consecutive imputation count differs"
            )

    def _validate_observed_bar_buffer(
        self,
        value: object,
        *,
        session_date: str,
        symbol: str,
        binding: _ReceiptBinding,
    ) -> tuple[tuple[str, str], ...]:
        if not isinstance(value, Mapping):
            raise SessionEvidenceIntegrityError("observed buffer descriptor is invalid")
        required = {
            "schema_version",
            "buffer_relative_path",
            "session_date",
            "session_checksum",
            "symbol",
            "event_ids",
            "record_sha256s",
            "reference_sha256",
        }
        if (
            set(value) != required
            or value["schema_version"] != COMPACT_BAR_REFERENCE_SCHEMA
        ):
            raise SessionEvidenceIntegrityError(
                "observed buffer descriptor schema is not exact"
            )
        if value["session_date"] != session_date or value["symbol"] != symbol:
            raise SessionEvidenceIntegrityError("observed buffer scope differs")
        session_checksum = _sha256(value["session_checksum"], "session checksum")
        if (
            binding.session_checksum is not None
            and session_checksum != binding.session_checksum
        ):
            raise SessionEvidenceIntegrityError("observed buffer receipt scope differs")
        event_ids = _string_sequence(value["event_ids"], "observed event IDs")
        record_sha256s = _string_sequence(
            value["record_sha256s"], "observed record SHA-256s", sha256=True
        )
        if len(event_ids) != len(record_sha256s):
            raise SessionEvidenceIntegrityError("observed buffer rows differ")
        relative_value = self._validate_buffer_relative_path(
            value["buffer_relative_path"], session_date
        )
        relative = PurePosixPath(relative_value)
        material = {
            "schema_version": COMPACT_BAR_REFERENCE_SCHEMA,
            "session_date": session_date,
            "session_checksum": session_checksum,
            "symbol": symbol,
            "event_ids": event_ids,
            "record_sha256s": record_sha256s,
            "buffer_relative_path": relative_value,
        }
        if _sha256(value["reference_sha256"], "observed reference") != canonical_sha256(
            material
        ):
            raise SessionEvidenceIntegrityError("observed buffer reference differs")
        database = self.state_root.joinpath(*relative.parts)
        with _read_only_database(self.state_root, database, self.budget) as connection:
            self._validate_buffer_scope(
                connection, binding, session_checksum=session_checksum
            )
            observed: list[tuple[str, str]] = []
            for event_id, digest in zip(event_ids, record_sha256s, strict=True):
                self.budget.add_reference()
                self._validate_observed_row(
                    connection,
                    event_id=event_id,
                    record_sha256=digest,
                    symbol=symbol,
                )
                observed.append((event_id, digest))
        return tuple(observed)

    def _validate_derived_bars(
        self,
        value: object,
        *,
        run_id: str,
        session_date: str,
        symbol: str,
        contract: str,
    ) -> tuple[tuple[str, str], ...]:
        references = _sequence(value, "derived bar references")
        if len(references) > MAX_REFERENCES_PER_RECEIPT:
            raise SessionEvidenceIntegrityError(
                "derived bar references exceed their fixed bound"
            )
        result: list[tuple[str, str]] = []
        for value_item in references:
            self.budget.add_reference()
            if not isinstance(value_item, Mapping) or set(value_item) != {
                "event_id",
                "record_sha256",
                "evidence_sha256",
            }:
                raise SessionEvidenceIntegrityError(
                    "derived bar reference schema is not exact"
                )
            event_id = _string(value_item["event_id"], "derived event ID")
            record_sha256 = _sha256(
                value_item["record_sha256"], "derived record SHA-256"
            )
            evidence_sha256 = _sha256(
                value_item["evidence_sha256"], "derived evidence SHA-256"
            )
            envelope = self.envelope("derived_bar_record", evidence_sha256)
            payload = envelope["payload"]
            if not isinstance(payload, Mapping) or set(payload) != {
                "run_id",
                "session_date",
                "symbol",
                "bar",
                "record_sha256",
                "bar_gap_fill_contract",
            }:
                raise SessionEvidenceIntegrityError(
                    "derived bar envelope schema is not exact"
                )
            if (
                payload["run_id"] != run_id
                or payload["session_date"] != session_date
                or payload["symbol"] != symbol
                or payload["record_sha256"] != record_sha256
                or payload["bar_gap_fill_contract"] != contract
            ):
                raise SessionEvidenceIntegrityError("derived bar binding differs")
            bar_value = payload["bar"]
            if not isinstance(bar_value, Mapping) or set(bar_value) != {
                "event_id",
                "symbol",
                "start_at",
                "end_at",
                "available_at",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "feed",
                "sequence",
                "bar_origin",
                "derivation_contract",
                "immediate_prior_record_sha256",
                "root_observed_record_sha256",
                "absence_confirmation_at_utc",
            }:
                raise SessionEvidenceIntegrityError("derived bar schema is not exact")
            try:
                bar = ImputedLiveMarketBar(
                    event_id=_string(bar_value["event_id"], "derived bar event ID"),
                    symbol=_string(bar_value["symbol"], "derived bar symbol"),
                    start_at=_parse_tagged_datetime(bar_value["start_at"], "bar start"),
                    end_at=_parse_tagged_datetime(bar_value["end_at"], "bar end"),
                    available_at=_parse_tagged_datetime(
                        bar_value["available_at"], "bar availability"
                    ),
                    open=_parse_tagged_decimal(bar_value["open"], "bar open"),
                    high=_parse_tagged_decimal(bar_value["high"], "bar high"),
                    low=_parse_tagged_decimal(bar_value["low"], "bar low"),
                    close=_parse_tagged_decimal(bar_value["close"], "bar close"),
                    volume=_parse_tagged_decimal(bar_value["volume"], "bar volume"),
                    feed=_string(bar_value["feed"], "bar feed"),
                    sequence=(
                        None
                        if bar_value["sequence"] is None
                        else _integer(bar_value["sequence"], "bar sequence")
                    ),
                    bar_origin=_string(bar_value["bar_origin"], "bar origin"),
                    derivation_contract=_string(
                        bar_value["derivation_contract"], "bar derivation contract"
                    ),
                    immediate_prior_record_sha256=_sha256(
                        bar_value["immediate_prior_record_sha256"],
                        "bar immediate prior SHA-256",
                    ),
                    root_observed_record_sha256=_sha256(
                        bar_value["root_observed_record_sha256"],
                        "bar root observed SHA-256",
                    ),
                    absence_confirmation_at_utc=_parse_tagged_datetime(
                        bar_value["absence_confirmation_at_utc"],
                        "bar absence confirmation",
                    ),
                )
            except (ValueError, TypeError) as exc:
                raise SessionEvidenceIntegrityError("derived bar is invalid") from exc
            if (
                bar.event_id != event_id
                or bar.symbol != symbol
                or bar.checksum != record_sha256
            ):
                raise SessionEvidenceIntegrityError("derived bar checksum differs")
            result.append((event_id, record_sha256))
        if len(result) != len({event_id for event_id, _ in result}):
            raise SessionEvidenceIntegrityError("derived bar identity is duplicated")
        return tuple(result)


def _terminal_anchor(
    state_root: Path,
    receipt_sha256: str,
    receipt: Mapping[str, object],
    budget: _Budget,
) -> None:
    status = _string(receipt.get("status"), "receipt status")
    expected_state = {"COMPLETE": "COMPLETE", "NO_TRADE": "NO_TRADE"}.get(status)
    if expected_state is None:
        raise SessionEvidenceIntegrityError("receipt is not a terminal session")
    session_date = _string(receipt.get("session_date"), "receipt session date")
    if _SESSION_DATE.fullmatch(session_date) is None:
        raise SessionEvidenceIntegrityError("receipt session date is invalid")
    run_id = _string(receipt.get("run_id"), "receipt run_id")
    calendar_sha256 = _sha256(
        receipt.get("calendar_sha256"), "receipt calendar SHA-256"
    )
    database = state_root / "autonomy" / "session_engine.sqlite3"
    with _read_only_database(state_root, database, budget) as connection:
        row = connection.execute(
            "SELECT session_date,run_id,state,calendar_sha256,receipt_sha256,"
            "open_utc,close_utc FROM autonomous_sessions_v1 WHERE session_date=?",
            (session_date,),
        ).fetchone()
        if row is None:
            raise SessionEvidenceIntegrityError("terminal session anchor is missing")
        if (
            row["session_date"] != session_date
            or row["run_id"] != run_id
            or row["state"] != expected_state
            or row["calendar_sha256"] != calendar_sha256
            or row["receipt_sha256"] != receipt_sha256
        ):
            raise SessionEvidenceIntegrityError("terminal session anchor differs")
        for row_name, receipt_name in (
            ("open_utc", "official_open_utc"),
            ("close_utc", "official_close_utc"),
        ):
            receipt_value = receipt.get(receipt_name)
            if receipt_value is not None:
                canonical = (
                    receipt_value.get("$datetime_utc")
                    if isinstance(receipt_value, Mapping)
                    else receipt_value
                )
                if not isinstance(canonical, str):
                    raise SessionEvidenceIntegrityError(
                        "terminal receipt calendar timestamp is invalid"
                    )
                try:
                    row_time = datetime.fromisoformat(str(row[row_name]))
                    receipt_time = datetime.fromisoformat(
                        canonical.replace("Z", "+00:00")
                    )
                except ValueError as exc:
                    raise SessionEvidenceIntegrityError(
                        "terminal session calendar timestamp is invalid"
                    ) from exc
                if (
                    row_time.tzinfo is None
                    or row_time.utcoffset() is None
                    or receipt_time.tzinfo is None
                    or receipt_time.utcoffset() is None
                    or row_time.astimezone(timezone.utc)
                    != receipt_time.astimezone(timezone.utc)
                ):
                    raise SessionEvidenceIntegrityError(
                        "terminal session calendar timestamp differs"
                    )


def _verify_session_candidate(
    root: Path,
    scan: _ScanBudget,
    candidate: _SessionCandidate,
) -> VerifiedPromotionReceipt:
    budget = scan.start_reserved_session()
    resolver = _Resolver(root, budget)
    _terminal_anchor(root, candidate.sha256, candidate.payload, budget)
    resolver.validate_references(candidate.payload)
    return VerifiedPromotionReceipt(candidate.sha256, candidate.payload)


def _declared_session_databases(
    root: Path,
    receipt: Mapping[str, object],
    resolver: _Resolver,
) -> tuple[Path, ...]:
    databases = {root / "autonomy" / "session_engine.sqlite3"}
    structured_value = receipt.get("evidence_references")
    references: list[tuple[str, str]] = []
    if structured_value is None:
        legacy = _string_sequence(
            receipt.get("evidence_sha256s"),
            "receipt evidence_sha256s",
            sha256=True,
        )
        for digest in legacy:
            kind, _envelope = resolver.legacy_envelope(digest)
            references.append((kind, digest))
    else:
        structured = _sequence(structured_value, "receipt evidence_references")
        if len(structured) > MAX_REFERENCES_PER_RECEIPT:
            raise SessionEvidenceIntegrityError(
                "receipt evidence_references exceeds its fixed bound"
            )
        for item in structured:
            if not isinstance(item, Mapping) or set(item) != {"kind", "sha256"}:
                raise SessionEvidenceIntegrityError(
                    "receipt evidence reference schema is not exact"
                )
            references.append(
                (
                    _string(item["kind"], "evidence reference kind"),
                    _sha256(item["sha256"], "evidence reference SHA-256"),
                )
            )
    session_date = _string(receipt.get("session_date"), "receipt session date")
    for kind, digest in references:
        if kind != "bar_batch":
            continue
        envelope = resolver.envelope(kind, digest)
        payload = envelope.get("payload")
        if not isinstance(payload, Mapping):
            raise SessionEvidenceIntegrityError("bar batch payload is invalid")
        relative_value = payload.get("buffer_relative_path")
        if relative_value is None:
            descriptor = payload.get("observed_bar_buffer")
            if isinstance(descriptor, Mapping):
                relative_value = descriptor.get("buffer_relative_path")
        if relative_value is None:
            continue
        relative_path = resolver._validate_buffer_relative_path(  # noqa: SLF001
            relative_value,
            session_date,
        )
        databases.add(root.joinpath(*PurePosixPath(relative_path).parts))
    return tuple(sorted(databases))


def verify_promotion_session_evidence(
    state_root: Path,
    *,
    monotonic: Callable[[], float] = time.monotonic,
    required_risk_stage: str | None = None,
    required_risk_policy_sha256: str | None = None,
    eligible_after_utc: datetime | None = None,
) -> PromotionEvidenceIntegrity:
    """Return only terminal receipts with complete, anchored evidence.

    Any integrity failure or fixed pointer/reference/byte/deadline exhaustion
    invalidates the entire derivation, so a bounded or concurrent prefix can
    never become promotion evidence.  Pointer and receipt discovery use the
    fixed aggregate scan/index budget; every selected session retains an
    independent 64 MiB, 100,000-reference, 60-second verification budget.
    """

    monotonic_lock = threading.Lock()

    def locked_monotonic() -> float:
        with monotonic_lock:
            return monotonic()

    root = _absolute_without_resolution(Path(state_root))
    scan = _ScanBudget(
        started_at=locked_monotonic(),
        monotonic=locked_monotonic,
    )
    index_resolver = _Resolver(root, scan)
    inbox = root / "autonomy" / "session_evidence" / "nightly_inbox"
    try:
        if (required_risk_stage is None) != (required_risk_policy_sha256 is None):
            raise SessionEvidenceIntegrityError(
                "promotion receipt risk filter is incomplete"
            )
        if required_risk_policy_sha256 is not None:
            _sha256(
                required_risk_policy_sha256,
                "promotion receipt risk-policy filter",
            )
        if eligible_after_utc is not None and (
            eligible_after_utc.tzinfo is None or eligible_after_utc.utcoffset() is None
        ):
            raise SessionEvidenceIntegrityError(
                "promotion receipt eligibility cutoff is invalid"
            )
        pointers = _enumerate_pointer_paths(root, inbox, scan)
        index_resolver.prebuild_prefix_index()
        candidates: list[_SessionCandidate] = []
        declared_databases: set[Path] = set()
        for pointer in pointers:
            raw_pointer = _read_bounded_file(
                root,
                pointer,
                maximum_bytes=MAX_POINTER_BYTES,
                budget=scan,
            )
            document = _strict_json(raw_pointer, "session receipt pointer")
            if set(document) != {"schema_version", "session_receipt_sha256"}:
                raise SessionEvidenceIntegrityError(
                    "session receipt pointer schema is not exact"
                )
            digest = _sha256(
                document["session_receipt_sha256"],
                "session receipt pointer SHA-256",
            )
            if (
                document["schema_version"] != SESSION_EVIDENCE_SCHEMA
                or pointer.name != f"{digest}.json"
            ):
                raise SessionEvidenceIntegrityError(
                    "session receipt pointer binding differs"
                )
            scan.add_reference()
            receipt_envelope = index_resolver.envelope("session_receipt", digest)
            receipt = receipt_envelope["payload"]
            assert isinstance(receipt, Mapping)
            if receipt.get("status") not in {"COMPLETE", "NO_TRADE"}:
                continue
            if required_risk_stage is not None and (
                receipt.get("active_risk_stage") != required_risk_stage
                or receipt.get("risk_policy_sha256") != required_risk_policy_sha256
            ):
                continue
            if eligible_after_utc is not None:
                recorded_value = receipt.get("recorded_at_utc")
                if isinstance(recorded_value, Mapping):
                    recorded_at = _parse_tagged_datetime(
                        recorded_value,
                        "promotion receipt recorded timestamp",
                    )
                elif isinstance(recorded_value, str):
                    try:
                        recorded_at = datetime.fromisoformat(
                            recorded_value.replace("Z", "+00:00")
                        )
                    except ValueError as exc:
                        raise SessionEvidenceIntegrityError(
                            "promotion receipt recorded timestamp is invalid"
                        ) from exc
                    if recorded_at.tzinfo is None or recorded_at.utcoffset() is None:
                        raise SessionEvidenceIntegrityError(
                            "promotion receipt recorded timestamp is invalid"
                        )
                else:
                    raise SessionEvidenceIntegrityError(
                        "promotion receipt recorded timestamp is invalid"
                    )
                if recorded_at <= eligible_after_utc:
                    continue
            declared_databases.update(
                _declared_session_databases(root, receipt, index_resolver)
            )
            scan.reserve_session()
            candidates.append(_SessionCandidate(digest, receipt))

        for database in sorted(declared_databases):
            scan.prefix_index.register_path(root, database)
        scan.prefix_index.freeze()

        futures: list[Future[VerifiedPromotionReceipt]] = []
        receipts: list[VerifiedPromotionReceipt] = []
        executor = ThreadPoolExecutor(
            max_workers=MAX_PROMOTION_VERIFY_WORKERS,
            thread_name_prefix="promotion-evidence",
        )
        try:
            futures = [
                executor.submit(_verify_session_candidate, root, scan, candidate)
                for candidate in candidates
            ]
            remaining = max(
                0.0,
                PROMOTION_EVIDENCE_TOTAL_DEADLINE_SECONDS
                - (locked_monotonic() - scan.started_at),
            )
            _done, pending = wait(
                futures,
                timeout=remaining,
                return_when=FIRST_EXCEPTION,
            )
            first_error: BaseException | None = None
            for future in futures:
                if not future.done() or future.cancelled():
                    continue
                error = future.exception()
                if error is not None:
                    first_error = error
                    break
            if first_error is not None:
                for future in futures:
                    future.cancel()
                raise first_error
            if pending:
                for future in futures:
                    future.cancel()
                raise SessionEvidenceBoundExceeded(
                    "promotion evidence exceeded its fixed total deadline"
                )
            receipts = [future.result() for future in futures]
        except BaseException:
            executor.shutdown(wait=True, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True, cancel_futures=False)
        return PromotionEvidenceIntegrity(
            receipts=tuple(receipts),
            integrity_violations=0,
            complete=True,
            bound_exhausted=False,
            violation_reasons=(),
        )
    except SessionEvidenceBoundExceeded as exc:
        return PromotionEvidenceIntegrity(
            receipts=(),
            integrity_violations=1,
            complete=False,
            bound_exhausted=True,
            violation_reasons=("PROMOTION_EVIDENCE_BOUND_EXHAUSTED:" + str(exc),),
        )
    except (SessionEvidenceIntegrityError, OSError, ValueError, TypeError) as exc:
        return PromotionEvidenceIntegrity(
            receipts=(),
            integrity_violations=1,
            complete=False,
            bound_exhausted=False,
            violation_reasons=(_violation_reason(exc),),
        )
    except Exception:
        return PromotionEvidenceIntegrity(
            receipts=(),
            integrity_violations=1,
            complete=False,
            bound_exhausted=False,
            violation_reasons=("PROMOTION_EVIDENCE_VERIFICATION_FAILED",),
        )


__all__ = [
    "MAX_PROMOTION_INDEX_BYTES",
    "MAX_PROMOTION_POINTERS",
    "MAX_PROMOTION_SESSION_REPORTS",
    "MAX_REFERENCES_PER_RECEIPT",
    "MAX_TOTAL_BYTES",
    "MAX_TOTAL_REFERENCES",
    "PROMOTION_EVIDENCE_DEADLINE_SECONDS",
    "PROMOTION_EVIDENCE_TOTAL_DEADLINE_SECONDS",
    "PromotionEvidenceIntegrity",
    "SessionEvidenceBoundExceeded",
    "SessionEvidenceIntegrityError",
    "VerifiedPromotionReceipt",
    "verify_promotion_session_evidence",
]
