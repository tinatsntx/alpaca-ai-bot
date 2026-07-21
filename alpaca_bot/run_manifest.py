"""Immutable, redacted per-run lineage manifest."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

from .data import canonical_json, require_feed, require_utc


RUN_LABELS = frozenset(
    {
        "offline_backtest",
        "historical_replay",
        "live_data_shadow",
        "live_data_dry_run",
        "alpaca_paper_smoke",
        "alpaca_paper_canary",
        "alpaca_paper_bounded",
    }
)
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_SENSITIVE_KEY_PARTS = (
    "secret",
    "token",
    "password",
    "credential",
    "api_key",
    "account_id",
    "authorization",
)


class ManifestError(ValueError):
    pass


def full_sha256(value: str) -> str:
    normalized = str(value).strip().lower()
    if _HASH_RE.fullmatch(normalized):
        return normalized
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()


def _sanitize(value: Any, key: str = "") -> Any:
    lowered = key.lower()
    if any(part in lowered for part in _SENSITIVE_KEY_PARTS):
        raise ManifestError(f"sensitive field is forbidden in run manifest: {key}")
    if isinstance(value, Mapping):
        return {
            str(item_key): _sanitize(item_value, str(item_key))
            for item_key, item_value in sorted(
                value.items(), key=lambda item: str(item[0])
            )
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize(item) for item in value]
    if isinstance(value, (str, bool, int, float)) or value is None:
        return value
    raise ManifestError(f"unsupported manifest value type: {type(value).__name__}")


@dataclass(frozen=True, slots=True)
class RunManifest:
    run_id: str
    run_label: str
    started_at_utc: datetime
    deadline_at_utc: datetime
    code_hash: str
    config_hash: str
    risk_policy_hash: str
    strategy_id: str
    strategy_version: str
    feature_version: str
    model_id: str
    model_hash: str
    feed: str
    cost_model_version: str
    sentiment_version: str
    prompt_hash: str
    scheduler_version: str
    random_seed: int
    assumptions: Mapping[str, Any] = field(default_factory=dict)
    schema_version: str = "4.0"

    def __post_init__(self) -> None:
        if self.run_label not in RUN_LABELS:
            raise ManifestError("run_label is not one of the seven V4 modes")
        if (
            not self.run_id
            or not self.run_id.replace("-", "").replace("_", "").isalnum()
        ):
            raise ManifestError("run_id is invalid")
        started = require_utc(self.started_at_utc, "started_at_utc")
        deadline = require_utc(self.deadline_at_utc, "deadline_at_utc")
        if deadline <= started:
            raise ManifestError("deadline must follow start")
        object.__setattr__(self, "started_at_utc", started)
        object.__setattr__(self, "deadline_at_utc", deadline)
        for name in (
            "code_hash",
            "config_hash",
            "risk_policy_hash",
            "model_hash",
            "prompt_hash",
        ):
            object.__setattr__(self, name, full_sha256(getattr(self, name)))
        object.__setattr__(self, "feed", require_feed(self.feed).value)
        if isinstance(self.random_seed, bool) or not isinstance(self.random_seed, int):
            raise ManifestError("random_seed must be an integer")
        for name in (
            "strategy_id",
            "strategy_version",
            "feature_version",
            "model_id",
            "cost_model_version",
            "sentiment_version",
            "scheduler_version",
            "schema_version",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ManifestError(f"{name} must be non-empty")
        sanitized = _sanitize(dict(self.assumptions))
        object.__setattr__(self, "assumptions", MappingProxyType(sanitized))

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "run_label": self.run_label,
            "started_at_utc": self.started_at_utc,
            "deadline_at_utc": self.deadline_at_utc,
            "code_hash": self.code_hash,
            "config_hash": self.config_hash,
            "risk_policy_hash": self.risk_policy_hash,
            "strategy_id": self.strategy_id,
            "strategy_version": self.strategy_version,
            "feature_version": self.feature_version,
            "model_id": self.model_id,
            "model_hash": self.model_hash,
            "feed": self.feed,
            "cost_model_version": self.cost_model_version,
            "sentiment_version": self.sentiment_version,
            "prompt_hash": self.prompt_hash,
            "scheduler_version": self.scheduler_version,
            "random_seed": self.random_seed,
            "assumptions": dict(self.assumptions),
        }

    @property
    def manifest_sha256(self) -> str:
        return hashlib.sha256(
            canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()

    def write_atomic(self, path: Path) -> None:
        path = path.resolve()
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.loads(canonical_json(self.to_dict()))
        payload["manifest_sha256"] = self.manifest_sha256
        encoded = (
            json.dumps(
                payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            )
            + "\n"
        )
        descriptor, temporary_name = tempfile.mkstemp(
            dir=path.parent, prefix=f".{path.name}.", suffix=".tmp", text=True
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, path)
        finally:
            if os.path.exists(temporary_name):
                os.unlink(temporary_name)
