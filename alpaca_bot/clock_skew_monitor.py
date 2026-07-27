"""Pure offline monitoring for already-captured provider clock observations."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator, Mapping, Sequence


UTC = timezone.utc
SCHEMA_VERSION = "provider_clock_skew_status_v1"
MAX_SKEW_SECONDS = Decimal("5")
LAST_N = 10
MAX_FILES = 4096
MAX_FILE_BYTES = 5 * 1024 * 1024
_SCAN_ROOTS = (
    Path("autonomy") / "session_evidence",
    Path("market-data"),
    Path("paper-validation"),
    Path("live-shadow"),
)


@dataclass(frozen=True, slots=True)
class ClockSkewObservation:
    observed_at_utc: datetime
    skew_seconds: Decimal
    source_sha256: str


@dataclass(frozen=True, slots=True)
class ClockSkewStatus:
    status: str
    reason_code: str
    observation_count: int
    maximum_absolute_skew_seconds: Decimal | None
    p95_absolute_skew_seconds: Decimal | None
    last_n_observation_count: int
    last_n_breach_count: int | None
    last_observed_at_utc: datetime | None
    source_sha256s: tuple[str, ...]
    status_sha256: str

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": SCHEMA_VERSION,
            "status": self.status,
            "reason_code": self.reason_code,
            "bound_seconds": format(MAX_SKEW_SECONDS, "f"),
            "observation_count": self.observation_count,
            "maximum_absolute_skew_seconds": (
                None
                if self.maximum_absolute_skew_seconds is None
                else format(self.maximum_absolute_skew_seconds, "f")
            ),
            "p95_absolute_skew_seconds": (
                None
                if self.p95_absolute_skew_seconds is None
                else format(self.p95_absolute_skew_seconds, "f")
            ),
            "last_n_observation_count": self.last_n_observation_count,
            "last_n_breach_count": self.last_n_breach_count,
            "last_observed_at_utc": (
                None
                if self.last_observed_at_utc is None
                else self.last_observed_at_utc.isoformat().replace("+00:00", "Z")
            ),
            "source_sha256s": self.source_sha256s,
            "status_sha256": self.status_sha256,
        }


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _decimal(value: object) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _walk(value: object) -> Iterator[Mapping[str, object]]:
    if isinstance(value, Mapping):
        yield value
        for child in value.values():
            yield from _walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk(child)


def _observation_from_mapping(
    value: Mapping[str, object],
    *,
    source_sha256: str,
) -> ClockSkewObservation | None:
    observed = next(
        (
            parsed
            for key in (
                "observed_at_utc",
                "received_at_utc",
                "recorded_at_utc",
                "local_time_utc",
            )
            if (parsed := _parse_time(value.get(key))) is not None
        ),
        None,
    )
    for key in ("provider_clock_skew_seconds", "clock_skew_seconds"):
        skew = _decimal(value.get(key))
        if skew is not None and observed is not None:
            return ClockSkewObservation(observed, skew, source_sha256)
    pairs = (
        ("provider_timestamp_utc", "received_at_utc"),
        ("provider_time_utc", "local_time_utc"),
        ("event_at_utc", "received_at_utc"),
        ("event_at", "received_at"),
    )
    for provider_key, local_key in pairs:
        provider = _parse_time(value.get(provider_key))
        local = _parse_time(value.get(local_key))
        if provider is not None and local is not None:
            return ClockSkewObservation(
                observed_at_utc=local,
                skew_seconds=Decimal(str((provider - local).total_seconds())),
                source_sha256=source_sha256,
            )
    return None


def _unknown(reason_code: str) -> ClockSkewStatus:
    unsigned = {
        "schema_version": SCHEMA_VERSION,
        "status": "UNKNOWN",
        "reason_code": reason_code,
        "bound_seconds": format(MAX_SKEW_SECONDS, "f"),
        "observation_count": 0,
        "maximum_absolute_skew_seconds": None,
        "p95_absolute_skew_seconds": None,
        "last_n_observation_count": 0,
        "last_n_breach_count": None,
        "last_observed_at_utc": None,
        "source_sha256s": (),
    }
    return ClockSkewStatus(
        status="UNKNOWN",
        reason_code=reason_code,
        observation_count=0,
        maximum_absolute_skew_seconds=None,
        p95_absolute_skew_seconds=None,
        last_n_observation_count=0,
        last_n_breach_count=None,
        last_observed_at_utc=None,
        source_sha256s=(),
        status_sha256=hashlib.sha256(_canonical(unsigned)).hexdigest(),
    )


def analyze_clock_skew(state_root: Path) -> ClockSkewStatus:
    """Read captured local evidence and fail to UNKNOWN on any access problem."""

    root = Path(state_root).resolve()
    if root.is_symlink() or not root.exists() or not root.is_dir():
        return _unknown("CLOCK_SKEW_EVIDENCE_ABSENT")
    files: list[Path] = []
    try:
        for relative in _SCAN_ROOTS:
            candidate = root / relative
            if not candidate.exists():
                continue
            if candidate.is_symlink() or not candidate.is_dir():
                return _unknown("CLOCK_SKEW_EVIDENCE_UNREADABLE")
            files.extend(candidate.rglob("*.json"))
    except OSError:
        return _unknown("CLOCK_SKEW_EVIDENCE_UNREADABLE")
    files = sorted(set(files), key=lambda item: item.as_posix())
    if len(files) > MAX_FILES:
        return _unknown("CLOCK_SKEW_EVIDENCE_BOUND_EXCEEDED")

    observations: list[ClockSkewObservation] = []
    try:
        for path in files:
            if path.is_symlink() or not path.is_file():
                return _unknown("CLOCK_SKEW_EVIDENCE_UNREADABLE")
            raw = path.read_bytes()
            if not 1 <= len(raw) <= MAX_FILE_BYTES:
                return _unknown("CLOCK_SKEW_EVIDENCE_UNREADABLE")
            source_sha256 = hashlib.sha256(raw).hexdigest()
            document = json.loads(raw.decode("utf-8"))
            for mapping in _walk(document):
                observation = _observation_from_mapping(
                    mapping,
                    source_sha256=source_sha256,
                )
                if observation is not None:
                    observations.append(observation)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return _unknown("CLOCK_SKEW_EVIDENCE_UNREADABLE")
    if not observations:
        return _unknown("CLOCK_SKEW_OBSERVATIONS_MISSING")

    observations.sort(
        key=lambda item: (
            item.observed_at_utc,
            item.source_sha256,
            item.skew_seconds,
        )
    )
    absolute = sorted(abs(item.skew_seconds) for item in observations)
    p95_index = max(0, math.ceil(Decimal("0.95") * len(absolute)) - 1)
    last = observations[-LAST_N:]
    breaches = sum(abs(item.skew_seconds) > MAX_SKEW_SECONDS for item in last)
    status = "BREACH" if breaches else "OBSERVED_WITHIN_BOUND"
    reason = (
        "PROVIDER_CLOCK_SKEW_BOUND_BREACHED"
        if breaches
        else "PROVIDER_CLOCK_SKEW_WITHIN_FIXED_BOUND"
    )
    source_hashes = tuple(sorted({item.source_sha256 for item in observations}))
    unsigned = {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "reason_code": reason,
        "bound_seconds": format(MAX_SKEW_SECONDS, "f"),
        "observation_count": len(observations),
        "maximum_absolute_skew_seconds": format(absolute[-1], "f"),
        "p95_absolute_skew_seconds": format(absolute[p95_index], "f"),
        "last_n_observation_count": len(last),
        "last_n_breach_count": breaches,
        "last_observed_at_utc": observations[-1]
        .observed_at_utc.isoformat()
        .replace("+00:00", "Z"),
        "source_sha256s": source_hashes,
    }
    return ClockSkewStatus(
        status=status,
        reason_code=reason,
        observation_count=len(observations),
        maximum_absolute_skew_seconds=absolute[-1],
        p95_absolute_skew_seconds=absolute[p95_index],
        last_n_observation_count=len(last),
        last_n_breach_count=breaches,
        last_observed_at_utc=observations[-1].observed_at_utc,
        source_sha256s=source_hashes,
        status_sha256=hashlib.sha256(_canonical(unsigned)).hexdigest(),
    )


def publish_clock_skew_status(state_root: Path, output_root: Path) -> Path:
    status = analyze_clock_skew(state_root)
    document = status.to_dict()
    encoded = _canonical(document) + b"\n"
    root = Path(output_root).resolve()
    target = root / status.status_sha256[:2] / f"{status.status_sha256}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        if target.is_symlink() or target.read_bytes() != encoded:
            raise ValueError("clock-skew status content address is inconsistent")
        return target
    descriptor, temporary_name = tempfile.mkstemp(
        dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        if temporary.exists():
            temporary.unlink()
    return target


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    args = parser.parse_args(argv)
    target = publish_clock_skew_status(args.state_root, args.output_root)
    print(json.dumps({"status_path": str(target)}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "ClockSkewObservation",
    "ClockSkewStatus",
    "MAX_SKEW_SECONDS",
    "analyze_clock_skew",
    "main",
    "publish_clock_skew_status",
]
