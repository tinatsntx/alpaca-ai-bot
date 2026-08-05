"""Shared framework-draft lifecycle: validation, queue, and approval jobs.

This module is the single implementation of the `framework-change-draft-v1`
contract used by both the terminal applier (tools/apply_draft.py) and the
loopback dashboard approvals page.  Drafts remain inert data staged under
`runtime/brain/drafts/`; the only activation path is the human-gated
applier subprocess.  The backend spawns that tool, never reimplements it:
every approval runs the same scratch battery, the same live battery, and
the same commit/push discipline as the terminal flow.

Job records under `runtime/brain/approvals/jobs/` are mutable runtime
state; every terminal job also writes an immutable content-addressed
receipt under `runtime/brain/approvals/receipts/`.  No broker client, no
network access beyond the human-approved tool's own `git push`, and no
draft content is ever executed.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import threading

from .draft_radar import SAFETY_CRITICAL, radar_report

DRAFT_SCHEMA = "framework-change-draft-v1"
JOB_SCHEMA = "draft-approval-job-v1"
RECEIPT_SCHEMA = "draft-approval-receipt-v1"
MAX_DRAFT_BYTES = 512 * 1024
MAX_SUMMARY_CHARS = 240
MAX_JOB_DETAIL_CHARS = 400
MAX_ACTIVE_JOBS = 1
JOB_HISTORY_LIMIT = 25

UTC = timezone.utc

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_JOB_ID_RE = re.compile(r"^[0-9a-f]{16}$")

EXPECTED_AUTHORITY: Mapping[str, object] = {
    "auto_apply": False,
    "auto_merge": False,
    "git_write_authority": "NONE",
    "runtime_source_authority": "NONE",
    "paper_order_authority": "NONE",
    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
}


class DraftValidationError(RuntimeError):
    pass


class DraftApprovalError(RuntimeError):
    pass


@dataclass(frozen=True)
class Draft:
    path: Path
    file_sha256: str
    draft_id: str
    summary: str
    diff: str


@dataclass(frozen=True)
class QueueEntry:
    draft_id: str | None
    file: str
    verdict: str
    requires_reseal: bool
    file_count: int
    safety_critical_files: tuple[str, ...]
    summary: str
    error: str | None


@dataclass(frozen=True)
class ApprovalJob:
    job_id: str
    draft_id: str
    state: str
    started_at_utc: str
    finished_at_utc: str | None
    exit_code: int | None
    detail: str


def _canonical(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise DraftValidationError("timestamps must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _validate_draft_document(payload: object, path: Path, file_sha256: str) -> Draft:
    if not isinstance(payload, dict):
        raise DraftValidationError("draft document is not an object")
    expected_keys = {
        "schema_version",
        "draft_id",
        "summary",
        "diff",
        "tests_run_transcript",
        "amendment_prep",
        "authority",
    }
    if set(payload) != expected_keys:
        raise DraftValidationError("draft schema is not exact")
    if payload["schema_version"] != DRAFT_SCHEMA:
        raise DraftValidationError("draft schema_version is unsupported")
    draft_id = payload["draft_id"]
    if not isinstance(draft_id, str) or _IDENTIFIER_RE.fullmatch(draft_id) is None:
        raise DraftValidationError("draft_id is invalid")
    summary = payload["summary"]
    if (
        not isinstance(summary, str)
        or not summary.strip()
        or len(summary) > MAX_SUMMARY_CHARS
        or "\n" in summary
        or "\r" in summary
        or "http://" in summary
        or "https://" in summary
    ):
        raise DraftValidationError("draft summary is invalid")
    diff = payload["diff"]
    if not isinstance(diff, str) or not diff.strip():
        raise DraftValidationError("draft diff is invalid")
    transcript = payload["tests_run_transcript"]
    if (
        not isinstance(transcript, list)
        or not transcript
        or len(transcript) > 16
        or any(
            not isinstance(row, dict) or not isinstance(row.get("command"), str)
            for row in transcript
        )
    ):
        raise DraftValidationError("draft tests-run transcript is invalid")
    if not isinstance(payload["amendment_prep"], dict):
        raise DraftValidationError("draft amendment preparation is invalid")
    if payload["authority"] != EXPECTED_AUTHORITY:
        raise DraftValidationError(
            "draft authority block is not the exact human-gated contract"
        )
    report = radar_report(diff)
    if report["parse_error"] is not None:
        raise DraftValidationError(f"draft diff is unusable: {report['parse_error']}")
    return Draft(
        path=path,
        file_sha256=file_sha256,
        draft_id=draft_id,
        summary=summary.strip(),
        diff=diff,
    )


def load_draft(path: Path) -> Draft:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise DraftValidationError(f"draft is unreadable: {path}") from exc
    if not raw or len(raw) > MAX_DRAFT_BYTES:
        raise DraftValidationError("draft size is invalid")
    file_sha256 = hashlib.sha256(raw).hexdigest()
    if _SHA256_RE.fullmatch(path.stem) is None or path.stem != file_sha256:
        raise DraftValidationError("draft filename is not its content address")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise DraftValidationError("draft is not valid JSON") from exc
    return _validate_draft_document(payload, path, file_sha256)


def drafts_directory(state_root: Path) -> Path:
    return state_root / "brain" / "drafts"


def list_queue(state_root: Path) -> list[QueueEntry]:
    directory = drafts_directory(state_root)
    entries: list[QueueEntry] = []
    if not directory.is_dir():
        return entries
    for path in sorted(directory.glob("*.json")):
        try:
            draft = load_draft(path)
            report = radar_report(draft.diff)
            raw_count = report["file_count"]
            raw_critical = report["safety_critical_files"]
            entries.append(
                QueueEntry(
                    draft_id=draft.draft_id,
                    file=path.name,
                    verdict=str(report["verdict"]),
                    requires_reseal=bool(report["requires_reseal"]),
                    file_count=raw_count if isinstance(raw_count, int) else 0,
                    safety_critical_files=(
                        tuple(str(p) for p in raw_critical)
                        if isinstance(raw_critical, list)
                        else ()
                    ),
                    summary=draft.summary,
                    error=None,
                )
            )
        except DraftValidationError as exc:
            entries.append(
                QueueEntry(
                    draft_id=None,
                    file=path.name,
                    verdict=SAFETY_CRITICAL,
                    requires_reseal=True,
                    file_count=0,
                    safety_critical_files=(),
                    summary="",
                    error=str(exc),
                )
            )
    return entries


def resolve_draft(state_root: Path, selector: str) -> Draft:
    candidate = Path(selector)
    if candidate.is_file():
        return load_draft(candidate)
    matches: list[Draft] = []
    directory = drafts_directory(state_root)
    if directory.is_dir():
        for path in sorted(directory.glob("*.json")):
            if path.stem.startswith(selector):
                matches.append(load_draft(path))
                continue
            try:
                draft = load_draft(path)
            except DraftValidationError:
                continue
            if draft.draft_id == selector:
                matches.append(draft)
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise DraftValidationError(f"no staged draft matches: {selector}")
    raise DraftValidationError(f"selector is ambiguous: {selector}")


def _atomic_write(path: Path, content: bytes) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(content)
    os.replace(temporary, path)


class DraftApprovalBackend:
    """Spawn the human-gated applier as a tracked asynchronous job."""

    def __init__(
        self,
        repository_root: Path,
        state_root: Path,
        *,
        starter: Callable[..., object] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._root = Path(repository_root)
        self._state_root = Path(state_root)
        self._starter = starter if starter is not None else subprocess.Popen
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))
        self._lock = threading.Lock()
        self._active_job_id: str | None = None

    @property
    def _jobs_directory(self) -> Path:
        return self._state_root / "brain" / "approvals" / "jobs"

    @property
    def _receipts_directory(self) -> Path:
        return self._state_root / "brain" / "approvals" / "receipts"

    def queue(self) -> list[QueueEntry]:
        return list_queue(self._state_root)

    def list_jobs(self, *, limit: int = JOB_HISTORY_LIMIT) -> list[ApprovalJob]:
        directory = self._jobs_directory
        if not directory.is_dir():
            return []
        by_id: dict[str, ApprovalJob] = {}
        for path in sorted(directory.glob("*.json")):
            try:
                job = self._read_job(path)
            except DraftApprovalError:
                continue
            prior = by_id.get(job.job_id)
            if prior is None or (prior.state == "RUNNING" and job.state != "RUNNING"):
                by_id[job.job_id] = job
        return sorted(by_id.values(), key=lambda job: job.job_id, reverse=True)[:limit]

    def get(self, job_id: str) -> ApprovalJob | None:
        if _JOB_ID_RE.fullmatch(job_id) is None:
            return None
        candidates = sorted(self._jobs_directory.glob(f"{job_id}.*.json"))
        job: ApprovalJob | None = None
        for path in candidates:
            try:
                parsed = self._read_job(path)
            except DraftApprovalError:
                continue
            if job is None or (job.state == "RUNNING" and parsed.state != "RUNNING"):
                job = parsed
        return job

    def start(self, draft_selector: str, confirm_word: str) -> ApprovalJob:
        if confirm_word != "apply":
            raise DraftApprovalError("the confirmation word was not entered")
        with self._lock:
            if self._active_job_id is not None:
                raise DraftApprovalError("another approval is already running")
            try:
                draft = resolve_draft(self._state_root, draft_selector)
            except DraftValidationError as exc:
                raise DraftApprovalError(str(exc)) from exc
            job_id = secrets.token_hex(8)
            job = ApprovalJob(
                job_id=job_id,
                draft_id=draft.draft_id,
                state="RUNNING",
                started_at_utc=_utc_text(self._clock()),
                finished_at_utc=None,
                exit_code=None,
                detail="applier subprocess started",
            )
            self._jobs_directory.mkdir(parents=True, exist_ok=True)
            self._write_job(job)
            argv = [
                sys.executable,
                str(self._root / "tools" / "apply_draft.py"),
                "--root",
                str(self._root),
                "--state-root",
                str(self._state_root),
                "--draft",
                draft.draft_id,
                "--non-interactive-confirm",
                "apply",
            ]
            try:
                process = self._starter(
                    argv,
                    cwd=str(self._root),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
            except OSError as exc:
                failed = self._finish(
                    job, "FAILED", None, f"applier launch failed: {exc}"
                )
                raise DraftApprovalError(failed.detail) from exc
            self._active_job_id = job_id
            watcher = threading.Thread(
                target=self._watch,
                args=(process, job),
                name=f"draft-approval-{job_id}",
                daemon=True,
            )
            watcher.start()
            return job

    def _watch(self, process: object, job: ApprovalJob) -> None:
        try:
            exit_code = int(process.wait())  # type: ignore[attr-defined]
            output = b""
            stdout = getattr(process, "stdout", None)
            if stdout is not None:
                try:
                    output = stdout.read() or b""
                except (OSError, ValueError):
                    output = b""
            state = "PASSED" if exit_code == 0 else ("REFUSED" if exit_code == 2 else "FAILED")
            detail = output.decode("utf-8", errors="replace")[-MAX_JOB_DETAIL_CHARS:]
            if not detail.strip():
                detail = f"applier exited with code {exit_code}"
            finished = self._finish(job, state, exit_code, detail)
            self._write_receipt(finished, output)
        finally:
            with self._lock:
                if self._active_job_id == job.job_id:
                    self._active_job_id = None

    def _finish(
        self,
        job: ApprovalJob,
        state: str,
        exit_code: int | None,
        detail: str,
    ) -> ApprovalJob:
        finished = ApprovalJob(
            job_id=job.job_id,
            draft_id=job.draft_id,
            state=state,
            started_at_utc=job.started_at_utc,
            finished_at_utc=_utc_text(self._clock()),
            exit_code=exit_code,
            detail=detail[-MAX_JOB_DETAIL_CHARS:],
        )
        self._write_job(finished)
        return finished

    def _job_payload(self, job: ApprovalJob) -> dict[str, object]:
        return {
            "schema_version": JOB_SCHEMA,
            "job_id": job.job_id,
            "draft_id": job.draft_id,
            "state": job.state,
            "started_at_utc": job.started_at_utc,
            "finished_at_utc": job.finished_at_utc,
            "exit_code": job.exit_code,
            "detail": job.detail,
        }

    def _write_job(self, job: ApprovalJob) -> None:
        # Job files are append-only immutable state: one file per job state,
        # written exactly once.  This avoids replacing open files, which
        # Windows forbids while another handle is reading.
        self._jobs_directory.mkdir(parents=True, exist_ok=True)
        target = self._jobs_directory / f"{job.job_id}.{job.state.lower()}.json"
        raw = _canonical(self._job_payload(job))
        if target.exists():
            if target.read_bytes() != raw:
                raise DraftApprovalError("approval job record conflict")
            return
        _atomic_write(target, raw)

    def _read_job(self, path: Path) -> ApprovalJob:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise DraftApprovalError("approval job record is unreadable") from exc
        if not isinstance(payload, dict) or payload.get("schema_version") != JOB_SCHEMA:
            raise DraftApprovalError("approval job record is invalid")
        job_id = payload.get("job_id")
        draft_id = payload.get("draft_id")
        state = payload.get("state")
        if (
            not isinstance(job_id, str)
            or _JOB_ID_RE.fullmatch(job_id) is None
            or not isinstance(draft_id, str)
            or state not in {"RUNNING", "PASSED", "REFUSED", "FAILED"}
        ):
            raise DraftApprovalError("approval job record is invalid")
        return ApprovalJob(
            job_id=job_id,
            draft_id=draft_id,
            state=str(state),
            started_at_utc=str(payload.get("started_at_utc")),
            finished_at_utc=(
                payload.get("finished_at_utc")
                if isinstance(payload.get("finished_at_utc"), str)
                else None
            ),
            exit_code=(
                payload.get("exit_code") if isinstance(payload.get("exit_code"), int) else None
            ),
            detail=str(payload.get("detail", ""))[-MAX_JOB_DETAIL_CHARS:],
        )

    def _write_receipt(self, job: ApprovalJob, output: bytes) -> Path:
        receipt = {
            "schema_version": RECEIPT_SCHEMA,
            "job": self._job_payload(job),
            "tool": "tools/apply_draft.py",
            "output_sha256": hashlib.sha256(output).hexdigest(),
            "authority": {
                "human_confirmation": "TYPED_APPLY_WORD",
                "auto_apply": False,
                "broker_clients": 0,
                "orders_submitted": 0,
            },
        }
        raw = _canonical(receipt)
        digest = hashlib.sha256(raw).hexdigest()
        self._receipts_directory.mkdir(parents=True, exist_ok=True)
        target = self._receipts_directory / f"{digest}.json"
        if target.exists() and target.read_bytes() != raw:
            raise DraftApprovalError("approval receipt conflict at its content address")
        if not target.exists():
            _atomic_write(target, raw)
        return target


__all__ = [
    "ApprovalJob",
    "Draft",
    "DraftApprovalBackend",
    "DraftApprovalError",
    "DraftValidationError",
    "EXPECTED_AUTHORITY",
    "QueueEntry",
    "drafts_directory",
    "list_queue",
    "load_draft",
    "resolve_draft",
]
