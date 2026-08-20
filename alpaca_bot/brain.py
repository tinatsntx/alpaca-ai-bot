"""Content-addressed machine memory and a generated, read-only wiki mirror."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Callable, Mapping, Sequence


UTC = timezone.utc
BRAIN_SCHEMA = "brain-record-v1"
WIKI_SCHEMA = "brain-wiki-v1"
MAX_RECORD_BYTES = 256 * 1024
MAX_WIKI_BYTES = 2 * 1024 * 1024
_KINDS = ("failure_ledger", "strategy_performance", "lessons")
_FORBIDDEN_KEYS = frozenset(
    {
        "account_id",
        "api_key",
        "authorization",
        "command",
        "destination",
        "password",
        "prompt",
        "provider_payload",
        "raw_social_text",
        "raw_text",
        "reasoning",
        "secret",
        "token",
        "url",
    }
)


class BrainError(RuntimeError):
    """Machine-memory integrity or safety validation failed."""


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _safe(value: object, *, depth: int = 0) -> None:
    if depth > 24:
        raise BrainError("brain record nesting exceeds the bound")
    if isinstance(value, Mapping):
        for key, item in value.items():
            if str(key).casefold() in _FORBIDDEN_KEYS:
                raise BrainError("brain record contains a forbidden sensitive field")
            _safe(item, depth=depth + 1)
    elif isinstance(value, (list, tuple)):
        if len(value) > 10_000:
            raise BrainError("brain record collection exceeds the bound")
        for item in value:
            _safe(item, depth=depth + 1)
    elif isinstance(value, str) and len(value) > 16_384:
        raise BrainError("brain record string exceeds the bound")


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise BrainError("brain timestamp must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _publish(path: Path, raw: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.parent.is_symlink():
        raise BrainError("brain record directory is unsafe")
    if path.exists():
        if path.is_symlink() or path.read_bytes() != raw:
            raise BrainError("immutable brain record conflicts")
        return path
    temporary = path.parent / f".{path.name}.{os.getpid()}.tmp"
    descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        view = memoryview(raw)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("durable brain write made no progress")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    try:
        os.link(temporary, path)
    except FileExistsError:
        if path.is_symlink() or path.read_bytes() != raw:
            raise BrainError("immutable brain record conflicts")
    finally:
        temporary.unlink(missing_ok=True)
    return path


_FAILURE_SEEDS: tuple[dict[str, object], ...] = (
    {
        "stable_id": "SESSION_ENGINE_EXCEPTION_20260724",
        "reason_code": "SESSION_ENGINE_EXCEPTION",
        "observed_period": "2026-07-24 paper session",
        "occurrence_count": 1,
        "root_cause": "A session exception after an owned SPY fill began the exit-wedge recovery chain.",
        "fix": "Recovered the bounded paper lifecycle and preserved owned-exposure cleanup semantics.",
        "fix_reference": "phase-7 recovery chain; commit 6d1e4ca",
    },
    {
        "stable_id": "DECISION_GRADE_QUOTE_STALE_EXIT_WEDGE",
        "reason_code": "DECISION_GRADE_QUOTE_STALE",
        "observed_period": "2026-07-24 recovery",
        "occurrence_count": 1,
        "root_cause": "The hard-stop exit required a decision-grade quote that had gone stale.",
        "fix": "The emergency exit path retained fail-closed quote quality while recovery gained bounded cleanup handling.",
        "fix_reference": "phase-7 exit-wedge chain",
    },
    {
        "stable_id": "EXECUTION_FROZEN_EXIT_WEDGE",
        "reason_code": "EXECUTION_FROZEN",
        "observed_period": "2026-07-24 recovery",
        "occurrence_count": 1,
        "root_cause": "The safety freeze and cleanup allowlist prevented the stranded owned exit from progressing.",
        "fix": "Recovery was constrained to proven owned quantities and explicit cleanup-only states.",
        "fix_reference": "phase-7 exit-wedge chain",
    },
    {
        "stable_id": "POSITION_NOTIONAL_ZERO_HEADROOM",
        "reason_code": "POSITION_NOTIONAL_LIMIT_BREACH",
        "observed_period": "Phase 7 first restored paper attempt",
        "occurrence_count": 1,
        "root_cause": "Sizing consumed the entire per-position cap, leaving no headroom for adverse price movement.",
        "fix": "The sealed paper sizing multiplier was reduced to 0.995 under amendment r5.",
        "fix_reference": "phase-7 r5 zero-headroom repair",
    },
    {
        "stable_id": "RECOVERY_STRANDED_PERSISTED_EXIT_INTENT",
        "reason_code": "RECOVERY_STRANDED_PERSISTED_EXIT_INTENT_COLLISION",
        "observed_period": "Phase 7 recovery attempt 1",
        "occurrence_count": 1,
        "root_cause": "An expired zero-submit exit intent collided with recovery despite broker proof that no owned order existed.",
        "fix": "Exact client-ID reconciliation and broker absence can retire only the proven zero-submit stranded intent.",
        "fix_reference": "commit 8289d55",
    },
    {
        "stable_id": "RECOVERY_FROZEN_TERMINAL_FLAT_STACK",
        "reason_code": "RECOVERY_FROZEN_TERMINAL_FLAT_STACK_UNAVAILABLE",
        "observed_period": "Phase 7 recovery attempt 2",
        "occurrence_count": 1,
        "root_cause": "A frozen store plus a terminal-flat ledger had no arm or owned basis from which to build the cleanup stack.",
        "fix": "The recovery composition admitted the terminal-flat, frozen, GET-only verification case.",
        "fix_reference": "commit b9e4bbf",
    },
    {
        "stable_id": "RECOVERY_UNFROZEN_TERMINAL_FLAT_STACK",
        "reason_code": "RECOVERY_UNFROZEN_TERMINAL_FLAT_STACK_UNAVAILABLE",
        "observed_period": "Phase 7 recovery attempt 3",
        "occurrence_count": 1,
        "root_cause": "The unfrozen terminal-flat path still hit the pinned precondition requiring durable owned exposure before factory construction.",
        "fix": "The final GET-only recovery path handled terminal-flat absence without fabricating exposure.",
        "fix_reference": "commits c90a075 and b873740",
    },
    {
        "stable_id": "IEX_ONE_MINUTE_BAR_GAPS_20260727",
        "reason_code": "BAR_GAP_NO_TRADE",
        "observed_period": "2026-07-27 historical IEX capture",
        "occurrence_count": 7869,
        "root_cause": "Raw IEX minute bars were sparse: DIA 4170, QQQ 2405, and IWM 1294 missing intervals across the captured library.",
        "fix": "Amendment r6 allowed only observed-data causal window reconstruction and retained explicit NO_TRADE when completeness failed.",
        "fix_reference": "phase-7 IEX bar-gap repair",
    },
    {
        "stable_id": "LOCKED_CANDIDATE_EXPIRED_NO_TRADE",
        "reason_code": "LOCKED_CANDIDATE_EXPIRED_NO_TRADE",
        "observed_period": "2026-08-03 paper session",
        "occurrence_count": 1,
        "root_cause": "The immutable breakout anchor expired before a decision-grade quote could complete the opportunity.",
        "fix": "The anchor remains immutable and expiry remains fail-closed; later r10 work addressed quote admission without refreshing the anchor.",
        "fix_reference": "phase-7 r10 quote-completability repair",
    },
    {
        "stable_id": "DECISION_DATA_MISSING_AT_EXPIRY",
        "reason_code": "DECISION_DATA_MISSING_AT_EXPIRY",
        "observed_period": "2026-08-03 through 2026-08-04 paper observations",
        "occurrence_count": 2,
        "root_cause": "The quote-completability path starved when the sole quote admitted before exact expiry was unavailable or stale.",
        "fix": "Amendment r10 added bounded fresh-quote admission and at most one causally eligible relock without moving the original expiry.",
        "fix_reference": "phase-7 r10",
    },
    {
        "stable_id": "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
        "reason_code": "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
        "observed_period": "Phase 7 historical capture campaign",
        "occurrence_count": 1,
        "root_cause": "A bounded capture did not produce complete verified sessions for all four declared symbols.",
        "fix": "Library-only nightly work is explicitly classified incomplete and standard promotion evidence rejects it.",
        "fix_reference": "phase-7 capture verification",
    },
    {
        "stable_id": "WEEKLY_EXACT_DATASET_STALE",
        "reason_code": "WEEKLY_EXACT_DATASET_STALE",
        "observed_period": "Phase 7 weekly evolution",
        "occurrence_count": 1,
        "root_cause": "The exact weekly dataset cutoff predated the newly completed capture and therefore excluded eligible evidence.",
        "fix": "The weekly cutoff is derived after capture from the official close and verified receipt.",
        "fix_reference": "phase-7 r11",
    },
    {
        "stable_id": "CAPTURE_RECEIPT_VERIFICATION_MISMATCH",
        "reason_code": "CAPTURE_RECEIPT_VERIFICATION_MISMATCH",
        "observed_period": "Phase 7 same-day capture",
        "occurrence_count": 1,
        "root_cause": "A nominal same-day cutoff did not match the content-addressed post-capture receipt boundary.",
        "fix": "Amendment r11 binds the post-capture cutoff to the official close and verified capture bytes.",
        "fix_reference": "phase-7 r11",
    },
    {
        "stable_id": "CAUSAL_POST_FETCH_TIMESTAMP_REJECTION",
        "reason_code": "CAUSAL_POST_FETCH_TIMESTAMP_REJECTION",
        "observed_period": "Phase 7 historical fetch verification",
        "occurrence_count": 1,
        "root_cause": "A pre-request clock was compared with a REST response receipt timestamp, falsely violating causal ordering.",
        "fix": "Amendment r9 records and verifies the post-fetch timestamp after the bounded GET completes.",
        "fix_reference": "phase-7 r9",
    },
    {
        "stable_id": "IGNORED_AMENDMENT_ARTIFACT_TRAP",
        "reason_code": "IGNORED_AMENDMENT_ARTIFACT",
        "observed_period": "Phase 7 amendments r10 and r11",
        "occurrence_count": 2,
        "root_cause": "The artifacts ignore rule silently swallowed two new amendment manifests from the tracked set.",
        "fix": "Every new artifacts file must be force-added and confirmed with git ls-files before handoff.",
        "fix_reference": "PHASE_7_REPORT ignored-artifact finding",
    },
    {
        "stable_id": "IWM_SIGNED_BUY_CANDIDATE_LOST_20260806",
        "reason_code": "SIGNED_BUY_CANDIDATE_LOST_BEFORE_EXECUTOR_STACK",
        "observed_period": "2026-08-06 paper session at 14:01:06Z",
        "occurrence_count": 1,
        "root_cause": "A complete signed IWM BUY candidate with a fresh admitting quote reached executor-stack construction, but the stack failed before submission and the failure boundary was not diagnosable from the receipt.",
        "fix": "Phase 9 amendment r14 adds classified bounded infrastructure retries, sanitized step/class evidence, and symbol-scoped release after persistent failure. This incident is operational mechanics evidence only, not strategy-performance evidence.",
        "fix_reference": "phase-9 r14 session-resilience repair",
    },
    {
        "stable_id": "SYMBOL_EXPIRY_TERMINALIZED_SESSION_20260806",
        "reason_code": "SIGNAL_EXPIRED_TERMINALIZED_WHOLE_SESSION",
        "observed_period": "2026-08-06 paper session",
        "occurrence_count": 1,
        "root_cause": "The signal_expired path terminalized the entire session after IWM expired, leaving SPY, QQQ, and DIA untried despite hours remaining before the official entry cutoff.",
        "fix": "Phase 9 r14 replaces the one-shot relock flag with a durable four-symbol exhaustion ledger; an expired opportunity excludes only its symbol and scanning continues until full exhaustion or cutoff.",
        "fix_reference": "phase-9 r14 per-symbol exhaustion repair",
    },
    {
        "stable_id": "SILENT_EXECUTOR_STACK_EXCEPTION_20260806",
        "reason_code": "PERCENTAGE_RISK_INPUTS_UNAVAILABLE",
        "observed_period": "2026-08-06 paper session",
        "occurrence_count": 1,
        "root_cause": "A broad exception boundary around stack construction, decision fencing, risk observation, and sizing discarded both the exception class and failing step.",
        "fix": "Phase 9 r14 narrows transient handling, records only sanitized exception class and one of four fixed step markers, retries at most three times inside the unchanged causal window, and lets programming faults reach the fail-closed outer lifecycle boundary.",
        "fix_reference": "phase-9 r14 classified-infrastructure repair",
    },
    {
        "stable_id": "DIA_IEX_SPARSITY_STRANDED_LEARNING_LOOP_20260818",
        "reason_code": "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
        "observed_period": "2026-07-27 through 2026-08-18 nightly research evidence",
        "occurrence_count": "UNKNOWN_REPEATED_NIGHTLY",
        "root_cause": "DIA's sparse IEX one-minute bars repeatedly exceeded the fixed 120-bar imputation bound. The all-four-symbol completeness rule therefore rejected otherwise clean SPY, QQQ, and IWM captures, leaving the verified fixture library empty and skipping nightly evolution.",
        "fix": "Phase 11 amendment r22 retained DIA and every fixed gap bound but admitted duplicate-free session blocks with at least three fixed-universe symbols, recording missing symbols instead of inventing DIA bars.",
        "fix_reference": "phase-11 r22 3-of-4 research capture cohort minimum",
    },
)

_LESSON_SEEDS: tuple[dict[str, object], ...] = (
    {"stable_id": "LESSON_OWNERSHIP_FIRST", "lesson": "Recovery may mutate only quantities and intents proven owned by the selected run.", "evidence_ids": ["RECOVERY_STRANDED_PERSISTED_EXIT_INTENT", "RECOVERY_FROZEN_TERMINAL_FLAT_STACK", "RECOVERY_UNFROZEN_TERMINAL_FLAT_STACK"]},
    {"stable_id": "LESSON_HEADROOM_IS_RISK", "lesson": "Sizing at a hard cap is not conservative when ordinary price movement can breach it.", "evidence_ids": ["POSITION_NOTIONAL_ZERO_HEADROOM"]},
    {"stable_id": "LESSON_ANCHOR_IMMUTABILITY", "lesson": "Missing completion data ends in NO_TRADE; later market data cannot refresh a frozen opportunity.", "evidence_ids": ["LOCKED_CANDIDATE_EXPIRED_NO_TRADE", "DECISION_DATA_MISSING_AT_EXPIRY"]},
    {"stable_id": "LESSON_RECONSTRUCTION_NOT_OBSERVATION", "lesson": "Historical reconstruction must never be relabeled as observed availability or paper readiness.", "evidence_ids": ["IEX_ONE_MINUTE_BAR_GAPS_20260727"]},
    {"stable_id": "LESSON_CAPTURE_COMPLETENESS", "lesson": "Incomplete multi-symbol capture is useful mechanics evidence but cannot qualify promotion.", "evidence_ids": ["FOUR_SYMBOL_CAPTURE_INCOMPLETE", "WEEKLY_EXACT_DATASET_STALE"]},
    {"stable_id": "LESSON_POST_FETCH_CLOCK", "lesson": "Causal receipt time is measured after the response, never with a pre-request clock.", "evidence_ids": ["CAUSAL_POST_FETCH_TIMESTAMP_REJECTION"]},
    {"stable_id": "LESSON_AMENDMENT_TRACKING", "lesson": "An amendment artifact has no repository authority until the ignored path is force-added and confirmed tracked.", "evidence_ids": ["IGNORED_AMENDMENT_ARTIFACT_TRAP"]},
    {"stable_id": "LESSON_EVIDENCE_NOT_EDGE", "lesson": "Synthetic, reconstructed, and contract evidence prove mechanics only; unknown edge stays explicit.", "evidence_ids": ["FOUR_SYMBOL_CAPTURE_INCOMPLETE", "IEX_ONE_MINUTE_BAR_GAPS_20260727"]},
)

_PERFORMANCE_SEEDS: tuple[dict[str, object], ...] = (
    {"stable_id": "ORB_20260803_NO_TRADE", "strategy_id": "ORB_30M_EXPIRY_5M_V1", "strategy_artifact_sha256": "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac", "symbol": "SPY", "session_date": "2026-08-03", "rolling_wins": 0, "rolling_losses": 0, "rolling_no_trades": 1, "expectancy_bps": "UNKNOWN_NO_FILL", "maximum_drawdown_bps": 0, "regime_notes": "No completed decision-grade opportunity; regime attribution unavailable.", "promotion_demotion_history": [], "classification": "NO_TRADE", "reason_code": "LOCKED_CANDIDATE_EXPIRED_NO_TRADE", "edge_claim": "NONE"},
    {"stable_id": "ORB_20260804_NO_TRADE", "strategy_id": "ORB_30M_EXPIRY_5M_V1", "strategy_artifact_sha256": "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac", "symbol": "SPY", "session_date": "2026-08-04", "rolling_wins": 0, "rolling_losses": 0, "rolling_no_trades": 2, "expectancy_bps": "UNKNOWN_NO_FILL", "maximum_drawdown_bps": 0, "regime_notes": "Quote completion failed closed; no return or edge observation exists.", "promotion_demotion_history": [], "classification": "NO_TRADE", "reason_code": "DECISION_DATA_MISSING_AT_EXPIRY", "edge_claim": "NONE"},
)

_FAILURE_STATUS: Mapping[str, str] = {
    "DIA_IEX_SPARSITY_STRANDED_LEARNING_LOOP_20260818": "MITIGATED",
    "IEX_ONE_MINUTE_BAR_GAPS_20260727": "OPEN",
    "IGNORED_AMENDMENT_ARTIFACT_TRAP": "RECURRED",
}


@dataclass(frozen=True, slots=True)
class BrainSnapshot:
    status: str
    failure_count: int
    performance_count: int
    lesson_count: int
    wiki_markdown: str


class BrainStore:
    """Append-only machine truth with deterministic Markdown mirrors."""

    def __init__(
        self, root: Path, *, now: Callable[[], datetime] | None = None
    ) -> None:
        self.root = Path(root).resolve()
        self._now = now or (lambda: datetime.now(UTC))

    def append(
        self,
        kind: str,
        *,
        stable_id: str,
        payload: Mapping[str, object],
        source_evidence_links: Sequence[str],
        recorded_at_utc: str,
        source_kind: str,
    ) -> str:
        if kind not in _KINDS or not stable_id or len(stable_id) > 160:
            raise BrainError("brain record identity is invalid")
        record: dict[str, object] = {
            "schema_version": BRAIN_SCHEMA,
            "record_kind": kind,
            "stable_id": stable_id,
            "recorded_at_utc": recorded_at_utc,
            "source_kind": source_kind,
            "source_evidence_links": list(source_evidence_links),
            "payload": dict(payload),
            "secret_values_included": False,
        }
        _safe(record)
        raw = _canonical_bytes(record)
        if not 1 <= len(raw) <= MAX_RECORD_BYTES:
            raise BrainError("brain record size is invalid")
        digest = hashlib.sha256(raw).hexdigest()
        _publish(self.root / kind / f"{digest}.json", raw)
        return digest

    def seed_program_history(self) -> dict[str, int]:
        phase7_evidence = (
            "docs/codex/PHASE_7_TRADING_RECOVERY_AND_SWING.md",
            "docs/codex/reports/PHASE_7_REPORT.md",
        )
        phase7_evidence_hashes = {
            phase7_evidence[0]: "1b98518c2452e6785d82fbcf4d64fa32aa8dcf4de7e8c826cf92194f5bd8ce23",
            phase7_evidence[1]: "cf2c9e1d4eb67ee63b4c7c8aedc9817e6e50846a1ddde66a06e90e36e678670a",
        }
        phase9_evidence = ("docs/codex/PHASE_9_SESSION_RESILIENCE.md",)
        phase9_evidence_hashes = {
            phase9_evidence[0]: "9a912b7b112e2a64701c35d8ebd319f518e9ac762d6d17183242a73d4a4478c5"
        }
        phase11_evidence = (
            "docs/codex/PHASE_11_R22_LEARNING_COHORT_MINIMUM.md",
            "docs/codex/reports/PHASE_11_REPORT.md",
        )
        phase11_evidence_hashes = {
            phase11_evidence[0]: "216fdf6c9a987ea4ff276d68c143c93269d613189da8722c55867b644f759d9d",
            phase11_evidence[1]: "100a604b79c5ef9d357e5aeca1b647c49decd9aaaefffb6c6b99a7471c06380c",
        }
        phase11_failure_ids = frozenset(
            {"DIA_IEX_SPARSITY_STRANDED_LEARNING_LOOP_20260818"}
        )
        phase9_failure_ids = frozenset(
            {
                "IWM_SIGNED_BUY_CANDIDATE_LOST_20260806",
                "SYMBOL_EXPIRY_TERMINALIZED_SESSION_20260806",
                "SILENT_EXECUTOR_STACK_EXCEPTION_20260806",
            }
        )
        for row in _FAILURE_SEEDS:
            payload = dict(row)
            stable_id = str(payload.pop("stable_id"))
            observed_period = str(payload.pop("observed_period"))
            phase9_record = stable_id in phase9_failure_ids
            phase11_record = stable_id in phase11_failure_ids
            if phase11_record:
                evidence = phase11_evidence
                evidence_hashes = phase11_evidence_hashes
            elif phase9_record:
                evidence = phase9_evidence
                evidence_hashes = phase9_evidence_hashes
            else:
                evidence = phase7_evidence
                evidence_hashes = phase7_evidence_hashes
            payload.update(
                {
                    "first_seen": observed_period,
                    "last_seen": observed_period,
                    "current_status": _FAILURE_STATUS.get(stable_id, "FIXED"),
                    "source_document_sha256s": evidence_hashes,
                }
            )
            self.append(
                "failure_ledger",
                stable_id=stable_id,
                payload=payload,
                source_evidence_links=evidence,
                recorded_at_utc=(
                    "2026-08-18T18:00:00Z"
                    if phase11_record
                    else (
                        "2026-08-06T00:00:00Z"
                        if phase9_record
                        else "2026-08-04T00:00:00Z"
                    )
                ),
                source_kind="PROGRAM_HISTORY_SEED",
            )
        for row in _LESSON_SEEDS:
            payload = dict(row)
            stable_id = str(payload.pop("stable_id"))
            payload["source_document_sha256s"] = phase7_evidence_hashes
            self.append(
                "lessons",
                stable_id=stable_id,
                payload=payload,
                source_evidence_links=phase7_evidence,
                recorded_at_utc="2026-08-04T00:00:00Z",
                source_kind="PROGRAM_HISTORY_SEED",
            )
        for row in _PERFORMANCE_SEEDS:
            payload = dict(row)
            stable_id = str(payload.pop("stable_id"))
            payload["source_document_sha256s"] = phase7_evidence_hashes
            self.append(
                "strategy_performance",
                stable_id=stable_id,
                payload=payload,
                source_evidence_links=phase7_evidence,
                recorded_at_utc="2026-08-04T00:00:00Z",
                source_kind="PROGRAM_HISTORY_SEED",
            )
        self.regenerate_wiki()
        return {
            "failure_ledger": len(_FAILURE_SEEDS),
            "lessons": len(_LESSON_SEEDS),
            "strategy_performance": len(_PERFORMANCE_SEEDS),
        }

    def _records(self, kind: str) -> tuple[dict[str, object], ...]:
        directory = self.root / kind
        if not directory.exists():
            return ()
        if directory.is_symlink() or not directory.is_dir():
            raise BrainError("brain record directory is unsafe")
        records: list[dict[str, object]] = []
        for path in sorted(directory.glob("*.json")):
            if path.parent != directory or path.is_symlink() or path.stat().st_size > MAX_RECORD_BYTES:
                raise BrainError("brain record path is unsafe")
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != path.stem:
                raise BrainError("brain record filename hash differs")
            value = json.loads(raw.decode("utf-8"))
            if not isinstance(value, dict) or _canonical_bytes(value) != raw or value.get("schema_version") != BRAIN_SCHEMA or value.get("record_kind") != kind or value.get("secret_values_included") is not False:
                raise BrainError("brain record integrity failed")
            _safe(value)
            records.append(value)
        return tuple(records)

    @staticmethod
    def _markdown_text(value: object) -> str:
        if isinstance(value, (Mapping, list, tuple)):
            rendered = json.dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        else:
            rendered = str(value)
        return (
            rendered.replace("\\", "\\\\")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("[", "\\[")
            .replace("]", "\\]")
        )

    @staticmethod
    def _page(title: str, records: Sequence[Mapping[str, object]]) -> str:
        lines = [f"# {title}", "", f"Generated from {len(records)} verified content-addressed records.", ""]
        for record in sorted(records, key=lambda item: str(item.get("stable_id"))):
            lines.append(f"## {BrainStore._markdown_text(record.get('stable_id'))}")
            payload = record.get("payload")
            if isinstance(payload, Mapping):
                for key in sorted(payload):
                    value = payload[key]
                    rendered = BrainStore._markdown_text(value)
                    lines.append(f"- {key.replace('_', ' ')}: {rendered}")
            links = record.get("source_evidence_links")
            if isinstance(links, list):
                lines.append(
                    f"- evidence: {BrainStore._markdown_text(links)}"
                )
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    def regenerate_wiki(self) -> None:
        pages = {
            "Failures.md": self._page("Failure Ledger", self._records("failure_ledger")),
            "Performance.md": self._page("Strategy Performance Memory", self._records("strategy_performance")),
            "Lessons.md": self._page("Lesson Index", self._records("lessons")),
        }
        pages["Brain.md"] = "# Brain\n\nMachine truth is the verified content-addressed JSON under `runtime/brain/`; these pages are generated mirrors.\n\n- [Failure Ledger](Failures.md)\n- [Strategy Performance Memory](Performance.md)\n- [Lesson Index](Lessons.md)\n"
        wiki = self.root / "wiki"
        wiki.mkdir(parents=True, exist_ok=True)
        if wiki.is_symlink():
            raise BrainError("brain wiki directory is unsafe")
        for name, body in pages.items():
            raw = body.encode("utf-8")
            if len(raw) > MAX_WIKI_BYTES:
                raise BrainError("brain wiki page exceeds the bound")
            descriptor, temporary_name = tempfile.mkstemp(dir=wiki, prefix=f".{name}.", suffix=".tmp")
            try:
                with os.fdopen(descriptor, "wb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary_name, wiki / name)
            finally:
                Path(temporary_name).unlink(missing_ok=True)

    def record_session_end(self, receipt: Mapping[str, object]) -> str:
        allowed = ("session_id", "session_date", "status", "reason_code", "orders_submitted", "owned_entry_count", "owned_exit_count", "receipt_sha256")
        payload = {key: receipt.get(key) for key in allowed}
        payload.update({"strategy_id": "ORB_30M_EXPIRY_5M_V1", "strategy_artifact_sha256": "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac", "symbol": str(receipt.get("symbol") or "UNKNOWN_NOT_RECORDED"), "rolling_wins": "NOT_COMPUTED_BY_SESSION_HOOK", "rolling_losses": "NOT_COMPUTED_BY_SESSION_HOOK", "expectancy_bps": "UNKNOWN_NOT_COMPUTED", "maximum_drawdown_bps": "UNKNOWN_NOT_COMPUTED", "regime_notes": "MECHANICAL_FIELDS_ONLY", "promotion_demotion_history": [], "edge_claim": "NONE", "source": "SESSION_END_HOOK"})
        stable_id = "SESSION_" + hashlib.sha256(_canonical_bytes(payload)).hexdigest()[:32]
        digest = self.append("strategy_performance", stable_id=stable_id, payload=payload, source_evidence_links=tuple(str(receipt[key]) for key in ("receipt_sha256",) if isinstance(receipt.get(key), str)), recorded_at_utc=str(receipt.get("completed_at_utc") or receipt.get("scheduled_for_utc") or _utc_text(self._now())), source_kind="MECHANICAL_SESSION_END")
        self.regenerate_wiki()
        return digest

    def record_campaign_end(self, receipt: Mapping[str, object]) -> str:
        allowed = ("phase", "scheduled_for_utc", "status", "reason_code", "campaign_sha256", "holdout_access_state", "champion_genome_id", "winner_strategy_artifact_sha256", "winner_shadow_registration", "receipt_sha256")
        payload = {key: receipt.get(key) for key in allowed}
        payload.update({"strategy_id": str(receipt.get("champion_genome_id") or "NO_CHAMPION"), "strategy_artifact_sha256": receipt.get("winner_strategy_artifact_sha256") or "UNKNOWN_NOT_PUBLISHED", "symbol": "MULTI_SYMBOL_CAMPAIGN", "rolling_wins": "NOT_COMPUTED_BY_CAMPAIGN_HOOK", "rolling_losses": "NOT_COMPUTED_BY_CAMPAIGN_HOOK", "expectancy_bps": "UNKNOWN_NOT_COMPUTED", "maximum_drawdown_bps": "UNKNOWN_NOT_COMPUTED", "regime_notes": "MECHANICAL_FIELDS_ONLY", "promotion_demotion_history": [receipt.get("winner_shadow_registration")] if receipt.get("winner_shadow_registration") is not None else [], "edge_claim": "NONE", "source": "CAMPAIGN_END_HOOK"})
        stable_id = "CAMPAIGN_" + hashlib.sha256(_canonical_bytes(payload)).hexdigest()[:32]
        digest = self.append("strategy_performance", stable_id=stable_id, payload=payload, source_evidence_links=tuple(str(receipt[key]) for key in ("receipt_sha256", "campaign_sha256") if isinstance(receipt.get(key), str)), recorded_at_utc=str(receipt.get("scheduled_for_utc") or _utc_text(self._now())), source_kind="MECHANICAL_CAMPAIGN_END")
        self.regenerate_wiki()
        return digest

    def record_governance_transition(self, receipt: Mapping[str, object]) -> str:
        allowed = (
            "proposal_sha256",
            "policy_content_sha256",
            "artifact_id",
            "artifact_sha256",
            "prior_stage",
            "resulting_stage",
            "outcome",
            "reason_codes",
            "governance_receipt_sha256",
            "source_report_sha256s",
            "gate_report_sha256s",
        )
        transition = {key: receipt.get(key) for key in allowed}
        payload: dict[str, object] = {
            **transition,
            "strategy_id": str(receipt.get("artifact_id") or "UNKNOWN_ARTIFACT"),
            "strategy_artifact_sha256": receipt.get("artifact_sha256")
            or "UNKNOWN_NOT_RECORDED",
            "symbol": "UNKNOWN_STRATEGY_DATA_SCOPE",
            "rolling_wins": "NOT_COMPUTED_BY_GOVERNANCE_HOOK",
            "rolling_losses": "NOT_COMPUTED_BY_GOVERNANCE_HOOK",
            "expectancy_bps": "UNKNOWN_NOT_COMPUTED",
            "maximum_drawdown_bps": "UNKNOWN_NOT_COMPUTED",
            "regime_notes": "MECHANICAL_FIELDS_ONLY",
            "promotion_demotion_history": [
                {
                    "prior_stage": receipt.get("prior_stage"),
                    "resulting_stage": receipt.get("resulting_stage"),
                    "outcome": receipt.get("outcome"),
                }
            ],
            "edge_claim": "NONE",
            "source": "GOVERNANCE_TRANSITION_HOOK",
        }
        stable_id = "GOVERNANCE_" + hashlib.sha256(
            _canonical_bytes(transition)
        ).hexdigest()[:32]
        evidence_values: list[str] = []
        for key in ("proposal_sha256", "governance_receipt_sha256"):
            value = receipt.get(key)
            if isinstance(value, str):
                evidence_values.append(value)
        digest = self.append(
            "strategy_performance",
            stable_id=stable_id,
            payload=payload,
            source_evidence_links=tuple(evidence_values),
            recorded_at_utc=_utc_text(self._now()),
            source_kind="MECHANICAL_GOVERNANCE_TRANSITION",
        )
        self.regenerate_wiki()
        return digest

    def snapshot(self) -> BrainSnapshot:
        failures = self._records("failure_ledger")
        performance = self._records("strategy_performance")
        lessons = self._records("lessons")
        wiki_root = self.root / "wiki"
        page_names = ("Brain.md", "Failures.md", "Performance.md", "Lessons.md")
        pages: list[str] = []
        for name in page_names:
            wiki_path = wiki_root / name
            if wiki_path.is_file() and not wiki_path.is_symlink():
                pages.append(wiki_path.read_text(encoding="utf-8"))
        wiki = (
            "\n---\n\n".join(pages)
            if pages
            else "# Brain\n\nWiki mirror has not been generated.\n"
        )
        if len(wiki.encode("utf-8")) > MAX_WIKI_BYTES:
            raise BrainError("brain wiki page exceeds the bound")
        return BrainSnapshot("VERIFIED", len(failures), len(performance), len(lessons), wiki)


def load_brain_snapshot(state_root: Path) -> BrainSnapshot:
    root = Path(state_root).resolve() / "brain"
    if not root.exists():
        return BrainSnapshot("NOT_INITIALIZED", 0, 0, 0, "# Brain\n\nMachine memory has not been initialized.\n")
    try:
        return BrainStore(root).snapshot()
    except (BrainError, OSError, UnicodeError, json.JSONDecodeError, ValueError):
        return BrainSnapshot("INVALID_FAIL_CLOSED", 0, 0, 0, "# Brain\n\nMachine memory failed integrity verification.\n")


__all__ = ["BRAIN_SCHEMA", "BrainError", "BrainSnapshot", "BrainStore", "load_brain_snapshot"]
