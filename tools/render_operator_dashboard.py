"""Local operator companion for the private Render dashboard.

Render runs the trading worker as a background service, so it deliberately has
no public HTTP endpoint.  The Windows operator companion listens only on
loopback and reads the worker through the SSH tunnel created by
``ops/render_dashboard/open_render_dashboard.ps1``.  It keeps the full
dashboard renderer local while making the overnight draft decision a local,
operator-controlled action.

The remote side is a read-only source of sanitized status and inert,
content-addressed framework drafts.  A draft is written to the local runtime
tree only after its canonical hash, schema, and no-authority block have been
verified again.  The local approval form requires the exact word ``approve``
and writes an immutable owner-decision receipt in a clean development
checkout.  Approval does not execute draft content, modify source, run Git
writes, push, or deploy.  A separately reviewed Codex release step must still
validate and apply an approved finding.  This process never creates a broker
client, reads Alpaca credentials, sends an SSH command, or grants the Render
worker source/Git authority.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import html
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlsplit
from urllib.request import Request, urlopen

# ``python tools/render_operator_dashboard.py`` must work from a checkout that
# is not installed as a package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from alpaca_bot.dashboard import (  # noqa: E402
    render_approval_job_page,
    render_approvals_page,
    render_brain_page,
    render_dashboard,
    redact,
    _valid_loopback_host_header,
    validate_bind,
)
from alpaca_bot.draft_approvals import (  # noqa: E402
    ApprovalJob,
    EXPECTED_AUTHORITY,
    Draft,
    DraftApprovalError,
    DraftValidationError,
    drafts_directory,
    list_queue,
    load_draft,
    resolve_draft,
)


LOCAL_HOST = "127.0.0.1"
LOCAL_PORT = 8765
TUNNEL_HOST = "127.0.0.1"
TUNNEL_PORT = 18765
REMOTE_BASE_URL = f"http://{TUNNEL_HOST}:{TUNNEL_PORT}"
REMOTE_STATUS_PATH = "/api/status"
REMOTE_HEALTH_PATH = "/api/health"
REMOTE_DRAFT_PATH = "/api/draft"
REMOTE_DRAFTS_PATH = "/api/drafts"
COMPANION_PROTOCOL = "AAB4_RENDER_OPERATOR_DASHBOARD_V1"
DECISION_SCHEMA = "render-operator-draft-decision-v1"
MAX_STATUS_BYTES = 2 * 1024 * 1024
MAX_DRAFT_BYTES = 512 * 1024
MAX_RESPONSE_BYTES = max(MAX_STATUS_BYTES, MAX_DRAFT_BYTES)
MAX_DRAFT_SELECTORS = 32
MAX_SELECTOR_LENGTH = 128
MAX_POST_BYTES = 16 * 1024
BODY_READ_TIMEOUT_SECONDS = 2.0
STATUS_CACHE_NAME = "latest_status.json"
SYNC_CACHE_NAME = "latest_sync.json"
_SELECTOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SECRET_ENV_PARTS = (
    "ALPACA",
    "APCA",
    "BROKER",
    "API_KEY",
    "API_SECRET",
    "SECRET",
    "PASSWORD",
    "TOKEN",
    "CREDENTIAL",
)
_DRAFT_SELECTOR_KEYS = (
    "file",
    "draft_id",
    "selector",
    "id",
)
_DRAFT_CONTAINER_KEYS = (
    "drafts",
    "draft_queue",
    "overnight_drafts",
    "overnight_findings",
    "framework_drafts",
    "pending_drafts",
)


class CompanionError(RuntimeError):
    """Fail-closed local companion error with no remote diagnostic text."""


class RemoteEndpointError(CompanionError):
    """The private remote endpoint was unavailable or malformed."""

    def __init__(self, code: str, *, status: int | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.status = status


class RemoteEndpointMissing(RemoteEndpointError):
    """The optional endpoint is not present in the deployed worker yet."""


@dataclass(frozen=True, slots=True)
class RemoteSnapshot:
    status: dict[str, object]
    health: dict[str, object]
    status_source: str
    health_source: str
    status_error: str | None
    health_error: str | None
    draft_endpoint: str
    synced_drafts: int


@dataclass(frozen=True, slots=True)
class DraftSyncResult:
    synced: int
    selectors_seen: int
    endpoint_status: str
    errors: tuple[str, ...]


def _canonical_json(value: Mapping[str, object]) -> bytes:
    """Return the exact canonical bytes used by ``BrainOperatorSync``."""

    return (
        json.dumps(
            dict(value),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        + "\n"
    ).encode("ascii")


def _bounded_json(value: object, *, depth: int = 0) -> object:
    """Copy JSON data under fixed bounds and remove private-looking fields.

    The Render worker already returns a sanitized projection.  The second
    copy here protects the local cache and browser surface if a future status
    field is accidentally added without going through the worker redactor.
    """

    if depth > 12:
        raise CompanionError("remote_json_depth")
    if value is None or isinstance(value, (bool, int, float)):
        if isinstance(value, float) and not (value == value and abs(value) != float("inf")):
            raise CompanionError("remote_json_number")
        return value
    if isinstance(value, str):
        if len(value) > 20_000:
            raise CompanionError("remote_json_string")
        return value
    if isinstance(value, Mapping):
        if len(value) > 512:
            raise CompanionError("remote_json_object")
        result: dict[str, object] = {}
        for raw_key, raw_value in value.items():
            if not isinstance(raw_key, str) or len(raw_key) > 256:
                raise CompanionError("remote_json_key")
            lowered = raw_key.lower()
            if any(part in lowered for part in ("secret", "token", "credential", "password", "api_key")):
                continue
            result[raw_key] = _bounded_json(raw_value, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        if len(value) > 512:
            raise CompanionError("remote_json_array")
        return [_bounded_json(item, depth=depth + 1) for item in value]
    raise CompanionError("remote_json_type")


def _safe_selector(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    if not candidate or len(candidate) > MAX_SELECTOR_LENGTH:
        return None
    # A remote queue may use the content-addressed filename.  Never accept a
    # path; only its validated SHA-256 basename is a selector.
    if candidate.endswith(".json") and _SHA256_RE.fullmatch(candidate[:-5]) is not None:
        return candidate[:-5]
    if _SELECTOR_RE.fullmatch(candidate) is not None:
        return candidate
    return None


def _extract_draft_selectors(status: Mapping[str, object]) -> tuple[str, ...]:
    """Read only the documented queue fields from the remote status payload."""

    found: list[str] = []

    def add(value: object) -> None:
        selector = _safe_selector(value)
        if selector is not None and selector not in found and len(found) < MAX_DRAFT_SELECTORS:
            found.append(selector)

    for container_key in _DRAFT_CONTAINER_KEYS:
        container = status.get(container_key)
        if isinstance(container, Mapping):
            # Some revisions expose ``{"draft_id": {...}}``; the key itself
            # is safe to use only after the value confirms it is an object.
            for key, item in container.items():
                if isinstance(item, Mapping):
                    add(key)
                    for selector_key in _DRAFT_SELECTOR_KEYS:
                        add(item.get(selector_key))
        elif isinstance(container, Sequence) and not isinstance(container, (str, bytes, bytearray)):
            for item in container:
                if isinstance(item, Mapping):
                    for selector_key in _DRAFT_SELECTOR_KEYS:
                        add(item.get(selector_key))
                else:
                    add(item)
    return tuple(found)


def _credential_free_environment() -> dict[str, str]:
    """Return an inherited environment with provider credentials removed."""

    cleaned: dict[str, str] = {}
    for key, value in os.environ.items():
        upper = key.upper()
        if any(part in upper for part in _SECRET_ENV_PARTS):
            continue
        cleaned[key] = value
    return cleaned


def _git_environment(repository_root: Path) -> dict[str, str]:
    """Add one scoped safe-directory entry without touching global Git config."""

    cleaned = _credential_free_environment()
    # A caller may have supplied an inherited multi-entry GIT_CONFIG_* block.
    # Remove the complete indexed block before installing our one exact entry;
    # otherwise Git would combine an unrelated value with this checkout.
    for key in tuple(cleaned):
        if key == "GIT_CONFIG_COUNT" or re.fullmatch(
            r"GIT_CONFIG_(?:KEY|VALUE)_\d+", key
        ):
            cleaned.pop(key, None)
    cleaned["GIT_CONFIG_COUNT"] = "1"
    cleaned["GIT_CONFIG_KEY_0"] = "safe.directory"
    cleaned["GIT_CONFIG_VALUE_0"] = str(Path(repository_root).resolve())
    return cleaned


def _atomic_write(path: Path, data: bytes) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise CompanionError("local_cache_link")
    descriptor, temporary_name = tempfile.mkstemp(
        dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


class RemoteDashboardClient:
    """Bounded GET-only client for the loopback end of the SSH tunnel."""

    def __init__(
        self,
        base_url: str = REMOTE_BASE_URL,
        *,
        opener: Callable[..., object] | None = None,
        timeout_seconds: float = 5.0,
    ) -> None:
        parsed = urlsplit(base_url)
        if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost"}:
            raise ValueError("remote dashboard must be the loopback HTTP tunnel")
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError("remote dashboard URL contains unsupported data")
        if parsed.path not in {"", "/"}:
            raise ValueError("remote dashboard URL contains an unsupported path")
        if parsed.port is None or not 1 <= parsed.port <= 65535:
            raise ValueError("remote dashboard port is invalid")
        self.base_url = f"http://{parsed.hostname}:{parsed.port}"
        self._opener = opener if opener is not None else urlopen
        self.timeout_seconds = timeout_seconds

    def _get_json(self, path: str, *, maximum: int) -> dict[str, object]:
        body = self._get_raw(path, maximum=maximum)
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise RemoteEndpointError("remote_json_invalid") from exc
        bounded = _bounded_json(parsed)
        if not isinstance(bounded, dict):
            raise RemoteEndpointError("remote_json_object_required")
        redacted = redact(bounded)
        if not isinstance(redacted, Mapping):
            raise RemoteEndpointError("remote_json_object_required")
        return {str(key): value for key, value in redacted.items()}

    def _get_raw(self, path: str, *, maximum: int) -> bytes:
        if not path.startswith("/") or ".." in path or len(path) > 512:
            raise RemoteEndpointError("remote_path_invalid")
        request = Request(
            self.base_url + path,
            headers={"Accept": "application/json", "Cache-Control": "no-cache"},
            method="GET",
        )
        response: object | None = None
        try:
            response = self._opener(request, timeout=self.timeout_seconds)
            response_object = cast(Any, response)
            status = int(getattr(response_object, "status", getattr(response_object, "code", 200)))
            body = response_object.read(maximum + 1)
        except HTTPError as exc:
            if exc.code == HTTPStatus.NOT_FOUND:
                raise RemoteEndpointMissing("remote_endpoint_missing", status=exc.code) from None
            raise RemoteEndpointError("remote_http_error", status=exc.code) from None
        except (OSError, URLError, TimeoutError, ValueError, TypeError) as exc:
            raise RemoteEndpointError("remote_unavailable") from exc
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()
        if status != HTTPStatus.OK:
            if status == HTTPStatus.NOT_FOUND:
                raise RemoteEndpointMissing("remote_endpoint_missing", status=status)
            raise RemoteEndpointError("remote_http_error", status=status)
        if not isinstance(body, (bytes, bytearray)) or len(body) > maximum:
            raise RemoteEndpointError("remote_response_too_large")
        return bytes(body)

    def status(self) -> dict[str, object]:
        return self._get_json(REMOTE_STATUS_PATH, maximum=MAX_STATUS_BYTES)

    def health(self) -> dict[str, object]:
        return self._get_json(REMOTE_HEALTH_PATH, maximum=128 * 1024)

    def draft(self, selector: str) -> dict[str, object]:
        payload, _raw = self.draft_record(selector)
        return payload

    def draft_record(self, selector: str) -> tuple[dict[str, object], bytes | None]:
        """Return a draft payload and, when available, its exact wire bytes."""

        safe = _safe_selector(selector)
        if safe is None:
            raise RemoteEndpointError("draft_selector_invalid")
        # The plural content-addressed route is preferred for SHA selectors.
        # It returns the original immutable file, so the local queue can keep
        # the same filename/hash instead of hashing a rewritten JSON object.
        if _SHA256_RE.fullmatch(safe) is not None:
            try:
                raw = self._get_raw(
                    f"{REMOTE_DRAFTS_PATH}/{quote(safe, safe='')}", maximum=MAX_DRAFT_BYTES
                )
                if hashlib.sha256(raw).hexdigest() != safe:
                    raise RemoteEndpointError("draft_hash_mismatch")
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, ValueError) as exc:
                    raise RemoteEndpointError("remote_json_invalid") from exc
                bounded = _bounded_json(parsed)
                if not isinstance(bounded, dict):
                    raise RemoteEndpointError("remote_json_object_required")
                return dict(bounded), raw
            except RemoteEndpointMissing:
                pass
        try:
            return self._get_json(
                f"{REMOTE_DRAFT_PATH}?id={quote(safe, safe='')}", maximum=MAX_DRAFT_BYTES
            ), None
        except RemoteEndpointMissing as first_missing:
            # A deployed transition may expose the REST-style plural route
            # with a content-addressed path instead of the query route.
            try:
                return self._get_json(
                    f"{REMOTE_DRAFTS_PATH}/{quote(safe, safe='')}", maximum=MAX_DRAFT_BYTES
                ), None
            except RemoteEndpointMissing:
                raise first_missing

    def draft_index(self) -> dict[str, object]:
        """Read an optional draft index; old workers may return 404."""

        return self._get_json(REMOTE_DRAFTS_PATH, maximum=128 * 1024)


class LocalDraftStore:
    """Verify and persist remote framework drafts into the local approval queue."""

    def __init__(self, state_root: Path) -> None:
        selected = Path(state_root).expanduser().resolve()
        if selected.exists() and selected.is_symlink():
            raise CompanionError("state_root_link")
        self.state_root = selected
        self.state_root.mkdir(parents=True, exist_ok=True)
        self._operator_root = self.state_root / "render_operator"
        self._operator_root.mkdir(parents=True, exist_ok=True)
        if self._operator_root.is_symlink():
            raise CompanionError("operator_state_link")

    @property
    def cache_path(self) -> Path:
        return self._operator_root / STATUS_CACHE_NAME

    @property
    def sync_path(self) -> Path:
        return self._operator_root / SYNC_CACHE_NAME

    def load_cached_status(self) -> dict[str, object] | None:
        try:
            raw = self.cache_path.read_bytes()
            if not 1 <= len(raw) <= MAX_STATUS_BYTES:
                return None
            payload = json.loads(raw.decode("utf-8"))
            bounded = _bounded_json(payload)
            return dict(bounded) if isinstance(bounded, dict) else None
        except (OSError, UnicodeDecodeError, ValueError, CompanionError):
            return None

    def save_status(self, payload: Mapping[str, object]) -> None:
        raw = _canonical_json(payload)
        if len(raw) > MAX_STATUS_BYTES:
            raise CompanionError("status_cache_too_large")
        _atomic_write(self.cache_path, raw)

    def save_sync(self, payload: Mapping[str, object]) -> None:
        raw = _canonical_json(payload)
        if len(raw) > 128 * 1024:
            raise CompanionError("sync_cache_too_large")
        _atomic_write(self.sync_path, raw)

    def _write_verified_draft(
        self,
        document: Mapping[str, object],
        declared_hash: str | None,
        *,
        raw_override: bytes | None = None,
    ) -> Draft:
        try:
            raw = _canonical_json(document) if raw_override is None else bytes(raw_override)
        except (TypeError, ValueError) as exc:
            raise CompanionError("draft_canonicalization_failed") from exc
        digest = hashlib.sha256(raw).hexdigest()
        if declared_hash is not None and declared_hash != digest:
            raise CompanionError("draft_hash_mismatch")
        directory = drafts_directory(self.state_root)
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{digest}.json"
        if target.is_symlink():
            raise CompanionError("draft_target_link")
        try:
            existing = target.read_bytes() if target.exists() else None
        except OSError as exc:
            raise CompanionError("draft_target_unreadable") from exc
        if existing is not None and existing != raw:
            raise CompanionError("draft_content_address_conflict")
        if existing is None:
            _atomic_write(target, raw)
        try:
            return load_draft(target)
        except DraftValidationError as exc:
            # Never leave a remote payload in the approval queue unless the
            # local, stricter draft implementation accepts it.
            try:
                if target.exists() and target.read_bytes() == raw:
                    target.unlink(missing_ok=True)
            except OSError:
                pass
            raise CompanionError("draft_schema_invalid") from exc

    @staticmethod
    def _unpack_remote_draft(payload: Mapping[str, object]) -> tuple[Mapping[str, object], str | None]:
        candidate: object = payload
        declared_hash: object = payload.get("file_sha256", payload.get("content_sha256"))
        nested = payload.get("draft")
        if isinstance(nested, Mapping):
            candidate = nested
            declared_hash = payload.get(
                "file_sha256",
                payload.get("content_sha256", nested.get("file_sha256", nested.get("content_sha256"))),
            )
            nested_document = nested.get("document", nested.get("payload"))
            if isinstance(nested_document, Mapping):
                candidate = nested_document
        document = payload.get("document", payload.get("payload"))
        if isinstance(document, Mapping):
            candidate = document
        if not isinstance(candidate, Mapping):
            raise CompanionError("draft_document_missing")
        if declared_hash is not None and (
            not isinstance(declared_hash, str) or _SHA256_RE.fullmatch(declared_hash) is None
        ):
            raise CompanionError("draft_declared_hash_invalid")
        return dict(candidate), declared_hash if isinstance(declared_hash, str) else None

    def sync(
        self,
        client: RemoteDashboardClient,
        status: Mapping[str, object],
    ) -> DraftSyncResult:
        selectors = list(_extract_draft_selectors(status))
        endpoint_status = "NOT_ADVERTISED" if not selectors else "AVAILABLE"
        errors: list[str] = []
        if not selectors:
            # A deployed worker may expose the optional index while an older
            # status schema does not advertise queue entries.  A 404 is an
            # expected compatibility state, never a fatal dashboard error.
            try:
                index = client.draft_index()
            except RemoteEndpointMissing:
                index = {}
                endpoint_status = "NOT_PRESENT"
            except RemoteEndpointError as exc:
                index = {}
                endpoint_status = "UNAVAILABLE"
                errors.append(exc.code)
            index_selectors = _extract_draft_selectors(index)
            selectors.extend(index_selectors)
            if index_selectors:
                endpoint_status = "AVAILABLE"
        selectors = selectors[:MAX_DRAFT_SELECTORS]
        synced = 0
        missing_selector = False
        for selector in selectors:
            try:
                record_method = getattr(client, "draft_record", None)
                if callable(record_method):
                    record = cast(
                        Callable[[str], tuple[dict[str, object], bytes | None]],
                        record_method,
                    )
                    payload, raw_override = record(selector)
                else:
                    payload, raw_override = client.draft(selector), None
                document, declared_hash = self._unpack_remote_draft(payload)
                outer_id = payload.get("draft_id")
                if outer_id is not None and outer_id != document.get("draft_id"):
                    raise CompanionError("draft_id_mismatch")
                authority = document.get("authority")
                if authority != dict(EXPECTED_AUTHORITY):
                    raise CompanionError("draft_authority_invalid")
                self._write_verified_draft(
                    document,
                    declared_hash,
                    raw_override=raw_override,
                )
                synced += 1
            except RemoteEndpointMissing:
                missing_selector = True
                # A queue may advertise both a draft id and a content hash;
                # one route can reject the former while accepting the latter.
                # Keep trying bounded selectors before declaring the endpoint
                # unavailable.
                continue
            except (RemoteEndpointError, CompanionError) as exc:
                errors.append(exc.code if isinstance(exc, RemoteEndpointError) else str(exc))
        if missing_selector and synced == 0 and not errors:
            endpoint_status = "NOT_PRESENT"
            errors.append("remote_endpoint_missing")
        try:
            self.save_sync(
                {
                    "schema_version": 1,
                    "protocol": COMPANION_PROTOCOL,
                    "observed_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    "selectors_seen": len(selectors),
                    "synced": synced,
                    "endpoint_status": endpoint_status,
                    "errors": sorted(set(errors))[:16],
                    "broker_clients": 0,
                    "orders_submitted": 0,
                    "runtime_source_authority": "NONE",
                }
            )
        except (OSError, CompanionError):
            errors.append("sync_cache_write_failed")
        return DraftSyncResult(synced, len(selectors), endpoint_status, tuple(sorted(set(errors))))


def _clean_checkout(repository_root: Path) -> bool:
    """Return true only for a clean Git worktree, without credentialed env."""

    root = Path(repository_root).resolve()
    if not (root / ".git").exists():
        return False
    try:
        result = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=all"],
            cwd=root,
            env=_git_environment(root),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0 and not result.stdout.strip()


def _git_head(repository_root: Path) -> str:
    root = Path(repository_root).resolve()
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--verify", "HEAD"],
            cwd=root,
            env=_git_environment(root),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise DraftApprovalError("local source identity is unavailable") from exc
    head = result.stdout.decode("ascii", errors="ignore").strip().lower()
    if result.returncode != 0 or re.fullmatch(r"[0-9a-f]{40,64}", head) is None:
        raise DraftApprovalError("local source identity is unavailable")
    return head


def _create_immutable(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise DraftApprovalError("approval decision path is unsafe")
    try:
        with path.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError:
        try:
            existing = path.read_bytes()
        except OSError as exc:
            raise DraftApprovalError("approval decision is unreadable") from exc
        if existing != raw:
            raise DraftApprovalError("approval decision conflicts")


class LocalApprovalDecisionBackend:
    """Record owner consent without executing or applying an untrusted draft."""

    def __init__(
        self,
        repository_root: Path,
        state_root: Path,
        *,
        checkout_checker: Callable[[Path], bool] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.repository_root = Path(repository_root).resolve()
        self.state_root = Path(state_root).resolve()
        self._checkout_checker = (
            checkout_checker if checkout_checker is not None else _clean_checkout
        )
        self._clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))
        self._lock = threading.Lock()

    @property
    def _directory(self) -> Path:
        return self.state_root / "brain" / "approvals" / "owner-decisions"

    def queue(self):
        return list_queue(self.state_root)

    @staticmethod
    def _job(document: Mapping[str, object]) -> ApprovalJob:
        decided_at = str(document["decided_at_utc"])
        return ApprovalJob(
            job_id=str(document["decision_id"]),
            draft_id=str(document["draft_id"]),
            state="PASSED",
            started_at_utc=decided_at,
            finished_at_utc=decided_at,
            exit_code=0,
            detail=(
                "Owner approval recorded for separate reviewed validation; "
                "no draft code ran and no source, Git, or deployment state changed."
            ),
        )

    def _read(self, path: Path) -> dict[str, object]:
        try:
            raw = path.read_bytes()
            document = json.loads(raw.decode("ascii"))
        except (OSError, UnicodeError, ValueError) as exc:
            raise DraftApprovalError("approval decision is unreadable") from exc
        if not isinstance(document, dict):
            raise DraftApprovalError("approval decision is invalid")
        claimed = document.get("content_sha256")
        material = {key: value for key, value in document.items() if key != "content_sha256"}
        if (
            document.get("schema_version") != DECISION_SCHEMA
            or document.get("decision") != "APPROVED_FOR_EXTERNAL_VALIDATION"
            or not isinstance(claimed, str)
            or hashlib.sha256(_canonical_json(material)).hexdigest() != claimed
            or path.name != f"{document.get('draft_file_sha256')}.json"
        ):
            raise DraftApprovalError("approval decision is invalid")
        return document

    def list_jobs(self, *, limit: int = 25) -> list[ApprovalJob]:
        if not self._directory.is_dir():
            return []
        jobs: list[ApprovalJob] = []
        for path in sorted(self._directory.glob("*.json"), reverse=True):
            try:
                jobs.append(self._job(self._read(path)))
            except DraftApprovalError:
                continue
            if len(jobs) >= limit:
                break
        return jobs

    def get(self, job_id: str) -> ApprovalJob | None:
        if re.fullmatch(r"[0-9a-f]{16}", job_id) is None:
            return None
        for job in self.list_jobs(limit=256):
            if job.job_id == job_id:
                return job
        return None

    def start(self, selector: str, confirm_word: str) -> ApprovalJob:
        if confirm_word != "approve":
            raise DraftApprovalError("the confirmation word was not entered")
        if not self._checkout_checker(self.repository_root):
            raise DraftApprovalError("local checkout is not clean")
        source_commit = _git_head(self.repository_root)
        with self._lock:
            try:
                draft = resolve_draft(self.state_root, selector)
            except DraftValidationError as exc:
                raise DraftApprovalError(str(exc)) from exc
            target = self._directory / f"{draft.file_sha256}.json"
            if target.exists():
                return self._job(self._read(target))
            decided_at = self._clock().astimezone(timezone.utc).isoformat().replace(
                "+00:00", "Z"
            )
            decision_id = secrets.token_hex(8)
            material: dict[str, object] = {
                "schema_version": DECISION_SCHEMA,
                "decision_id": decision_id,
                "decision": "APPROVED_FOR_EXTERNAL_VALIDATION",
                "draft_id": draft.draft_id,
                "draft_file_sha256": draft.file_sha256,
                "source_commit": source_commit,
                "decided_at_utc": decided_at,
                "authority": {
                    "human_confirmation": "TYPED_APPROVE_WORD",
                    "auto_apply": False,
                    "source_modified": False,
                    "git_write_authority": "NONE",
                    "deployment_authority": "NONE",
                    "broker_clients": 0,
                    "orders_submitted": 0,
                    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                },
            }
            document = {
                **material,
                "content_sha256": hashlib.sha256(_canonical_json(material)).hexdigest(),
            }
            raw = _canonical_json(document)
            _create_immutable(target, raw)
            return self._job(self._read(target))


class LocalApprovalController:
    """Gate an immutable owner decision behind a clean checkout and exact word."""

    def __init__(
        self,
        repository_root: Path,
        state_root: Path,
        *,
        checkout_checker: Callable[[Path], bool] | None = None,
    ) -> None:
        self.repository_root = Path(repository_root).resolve()
        self.state_root = Path(state_root).resolve()
        self.backend = LocalApprovalDecisionBackend(
            self.repository_root,
            self.state_root,
            checkout_checker=checkout_checker,
        )

    def start(self, selector: str, confirm_word: str):
        if confirm_word != "approve":
            raise DraftApprovalError("the confirmation word was not entered")
        return self.backend.start(selector, confirm_word)


def _fallback_page(message: str, *, title: str = "Render dashboard unavailable") -> bytes:
    safe = html.escape(message)
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        f"<title>{html.escape(title)}</title>"
        "<style>body{background:#0a1020;color:#edf3ff;font:16px system-ui;padding:32px}"
        ".card{max-width:760px;background:#121b2f;border:1px solid #263451;"
        "border-radius:12px;padding:22px}a{color:#6da8ff}</style></head><body>"
        f"<section class='card'><h1>{html.escape(title)}</h1><p>{safe}</p>"
        "<p><a href='/'>Retry status</a> · <a href='/approvals'>Draft approvals</a></p>"
        "</section></body></html>"
    ).encode("utf-8")


class _CompanionServer(ThreadingHTTPServer):
    allow_reuse_address = False
    allow_reuse_port = False
    daemon_threads = True
    request_thread_limit = 8

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._request_slots = BoundedSemaphore(self.request_thread_limit)
        super().__init__(*args, **kwargs)

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._request_slots.acquire(blocking=False):
            try:
                request.sendall(  # type: ignore[attr-defined]
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
            except OSError:
                pass
            finally:
                request.close()  # type: ignore[attr-defined]
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._request_slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._request_slots.release()


class RenderOperatorDashboard:
    """Serve the local operator UI and coordinate remote snapshot sync."""

    def __init__(
        self,
        repository_root: Path,
        state_root: Path,
        *,
        remote_client: RemoteDashboardClient | None = None,
        host: str = LOCAL_HOST,
        port: int = LOCAL_PORT,
        checkout_checker: Callable[[Path], bool] | None = None,
    ) -> None:
        self.repository_root = Path(repository_root).resolve()
        self.store = LocalDraftStore(Path(state_root))
        self.remote = remote_client if remote_client is not None else RemoteDashboardClient()
        self.host = validate_bind(host)
        if not 0 <= port <= 65535:
            raise ValueError("invalid companion port")
        self.port = port
        self.approvals = LocalApprovalController(
            self.repository_root,
            self.store.state_root,
            checkout_checker=checkout_checker,
        )
        self.auth_token = secrets.token_urlsafe(32)
        self.csrf_token = secrets.token_urlsafe(32)
        self._lock = threading.RLock()
        self._status: dict[str, object] | None = None
        self._health: dict[str, object] = {}
        self._status_error: str | None = None
        self._health_error: str | None = None
        self._sync_result = DraftSyncResult(0, 0, "NOT_RUN", ())
        self.server = self._build_server()

    def _refresh(self) -> RemoteSnapshot:
        with self._lock:
            try:
                status = self.remote.status()
                self.store.save_status(status)
                self._status = status
                self._status_error = None
            except (RemoteEndpointError, CompanionError) as exc:
                self._status_error = exc.code if isinstance(exc, RemoteEndpointError) else str(exc)
                cached = self.store.load_cached_status()
                if cached is not None:
                    self._status = cached
            try:
                health = self.remote.health()
                self._health = health
                self._health_error = None
            except (RemoteEndpointError, CompanionError) as exc:
                self._health_error = exc.code if isinstance(exc, RemoteEndpointError) else str(exc)
            if self._status is not None:
                try:
                    self._sync_result = self.store.sync(self.remote, self._status)
                except (RemoteEndpointError, CompanionError) as exc:
                    code = exc.code if isinstance(exc, RemoteEndpointError) else str(exc)
                    self._sync_result = DraftSyncResult(0, 0, "FAILED", (code,))
            return RemoteSnapshot(
                status={} if self._status is None else dict(self._status),
                health=dict(self._health),
                status_source=("REMOTE" if self._status_error is None and self._status is not None else "CACHED" if self._status is not None else "UNAVAILABLE"),
                health_source=("REMOTE" if self._health_error is None else "UNAVAILABLE"),
                status_error=self._status_error,
                health_error=self._health_error,
                draft_endpoint=self._sync_result.endpoint_status,
                synced_drafts=self._sync_result.synced,
            )

    def _health_payload(self, snapshot: RemoteSnapshot) -> dict[str, object]:
        return {
            "protocol": COMPANION_PROTOCOL,
            "status": "ok" if snapshot.status_source == "REMOTE" else "degraded",
            "loopback_only": True,
            "remote_tunnel": f"{TUNNEL_HOST}:{TUNNEL_PORT}",
            "remote_status": snapshot.status_source,
            "remote_health": snapshot.health_source,
            "draft_endpoint": snapshot.draft_endpoint,
            "approvals_route": True,
            "controls_enabled": True,
            "kill_switch_enabled": False,
            "order_entry": False,
            "broker_clients": 0,
            "orders_submitted": 0,
            "runtime_source_authority": "NONE",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }

    def _json_response(self, handler: BaseHTTPRequestHandler, status: HTTPStatus, payload: Mapping[str, object]) -> None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json; charset=utf-8")
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("Cache-Control", "no-store")
        handler.send_header("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
        handler.send_header("X-Content-Type-Options", "nosniff")
        handler.end_headers()
        handler.wfile.write(body)

    def _html_response(self, handler: BaseHTTPRequestHandler, body: bytes) -> None:
        handler.send_response(HTTPStatus.OK)
        handler.send_header("Content-Type", "text/html; charset=utf-8")
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("Cache-Control", "no-store")
        handler.send_header(
            "Content-Security-Policy",
            "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
        )
        handler.send_header("X-Content-Type-Options", "nosniff")
        handler.end_headers()
        handler.wfile.write(body)

    @staticmethod
    def _loopback_host(header: str) -> bool:
        return _valid_loopback_host_header(header)

    @staticmethod
    def _read_bounded_post_body(
        handler: BaseHTTPRequestHandler,
    ) -> tuple[int, bytes]:
        try:
            length = int(handler.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        body_bytes = b""
        if 0 < length <= MAX_POST_BYTES:
            previous_timeout = handler.connection.gettimeout()
            try:
                handler.connection.settimeout(BODY_READ_TIMEOUT_SECONDS)
                body_bytes = handler.rfile.read(length)
            except OSError:
                body_bytes = b""
            finally:
                handler.connection.settimeout(previous_timeout)
        return length, body_bytes

    def _approval_post(
        self,
        handler: BaseHTTPRequestHandler,
        *,
        length: int,
        body_bytes: bytes,
    ) -> None:
        host_header = handler.headers.get("Host", "")
        if not self._loopback_host(host_header):
            self._json_response(handler, HTTPStatus.FORBIDDEN, {"error": "host_rejected"})
            return
        expected_origin = f"http://{self.host}:{self.server.server_port}"
        supplied_origin = handler.headers.get("Origin", "")
        if not supplied_origin or not secrets.compare_digest(
            supplied_origin, expected_origin
        ):
            self._json_response(handler, HTTPStatus.FORBIDDEN, {"error": "origin_rejected"})
            return
        if not 0 < length <= MAX_POST_BYTES:
            self._json_response(handler, HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body_size"})
            return
        if len(body_bytes) != length:
            self._json_response(handler, HTTPStatus.BAD_REQUEST, {"error": "body_incomplete"})
            return
        media_type = handler.headers.get("Content-Type", "").partition(";")[0].strip().lower()
        if media_type != "application/x-www-form-urlencoded":
            self._json_response(handler, HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "content_type"})
            return
        try:
            fields = parse_qs(body_bytes.decode("utf-8", errors="replace"), keep_blank_values=True, max_num_fields=8)
        except ValueError:
            self._json_response(handler, HTTPStatus.BAD_REQUEST, {"error": "form_invalid"})
            return
        token = fields.get("csrf", [""])[0]
        selector = fields.get("draft_id", [""])[0]
        confirm = fields.get("confirm", [""])[0]
        if not token or not secrets.compare_digest(token, self.csrf_token):
            self._redirect(handler, "/approvals?error=forbidden")
            return
        try:
            job = self.approvals.start(selector, confirm)
        except DraftApprovalError as exc:
            message = str(exc)
            if "confirmation" in message:
                code = "confirm"
            elif "another approval" in message:
                code = "busy"
            elif "clean" in message:
                code = "checkout"
            else:
                code = "invalid"
            self._redirect(handler, f"/approvals?error={code}")
            return
        self._redirect(handler, f"/approvals/job?id={quote(job.job_id, safe='')}")

    @staticmethod
    def _redirect(handler: BaseHTTPRequestHandler, location: str) -> None:
        handler.send_response(HTTPStatus.SEE_OTHER)
        handler.send_header("Location", location)
        handler.send_header("Content-Length", "0")
        handler.send_header("Cache-Control", "no-store")
        handler.end_headers()

    def _build_server(self) -> _CompanionServer:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "AAB4RenderOperatorDashboard/1"

            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                if not owner._loopback_host(self.headers.get("Host", "")):
                    owner._json_response(
                        self, HTTPStatus.FORBIDDEN, {"error": "host_rejected"}
                    )
                    return
                path = urlsplit(self.path).path
                if path == "/api/health":
                    snapshot = owner._refresh()
                    owner._json_response(self, HTTPStatus.OK, owner._health_payload(snapshot))
                    return
                if path == "/api/status":
                    snapshot = owner._refresh()
                    payload = dict(snapshot.status)
                    payload["operator_companion"] = owner._health_payload(snapshot)
                    if snapshot.status_error is not None:
                        payload["operator_companion_status_error"] = snapshot.status_error
                    owner._json_response(self, HTTPStatus.OK, payload)
                    return
                if path == "/api/draft":
                    query = parse_qs(urlsplit(self.path).query)
                    selector = query.get("id", [""])[0]
                    if _safe_selector(selector) is None:
                        owner._json_response(self, HTTPStatus.BAD_REQUEST, {"error": "draft_selector_invalid"})
                        return
                    try:
                        draft = resolve_draft(owner.store.state_root, selector)
                        payload = json.loads(draft.path.read_text(encoding="utf-8"))
                    except (DraftApprovalError, DraftValidationError, OSError, ValueError):
                        owner._json_response(self, HTTPStatus.NOT_FOUND, {"error": "not_found"})
                        return
                    if not isinstance(payload, Mapping):
                        owner._json_response(self, HTTPStatus.NOT_FOUND, {"error": "not_found"})
                        return
                    owner._json_response(
                        self,
                        HTTPStatus.OK,
                        {
                            "protocol": COMPANION_PROTOCOL,
                            "file_sha256": draft.file_sha256,
                            "draft_id": draft.draft_id,
                            "document": dict(payload),
                        },
                    )
                    return
                if path not in {"/", "/brain", "/approvals", "/approvals/job"}:
                    owner._json_response(self, HTTPStatus.NOT_FOUND, {"error": "not_found"})
                    return
                snapshot = owner._refresh()
                if path == "/approvals":
                    query = parse_qs(urlsplit(self.path).query)
                    error = query.get("error", [None])[0]
                    if error not in {None, "forbidden", "confirm", "busy", "invalid", "checkout"}:
                        error = "invalid"
                    # Reuse the audited legacy renderer so all the prior
                    # dashboard fields and escaping stay identical.
                    body = render_approvals_page(
                        snapshot.status,
                        queue=tuple(owner.approvals.backend.queue()),
                        jobs=tuple(owner.approvals.backend.list_jobs()),
                        csrf_token=owner.csrf_token,
                        controls_enabled=True,
                        error=error,
                        draft_detail_route="/api/draft?id=",
                        confirmation_word="approve",
                    )
                elif path == "/approvals/job":
                    query = parse_qs(urlsplit(self.path).query)
                    job_id = query.get("id", [""])[0]
                    body = render_approval_job_page(owner.approvals.backend.get(job_id), job_id=job_id)
                elif path == "/brain":
                    body = render_brain_page(snapshot.status)
                elif snapshot.status:
                    body = render_dashboard(snapshot.status)
                else:
                    body = _fallback_page("The Render worker has not returned a sanitized status yet.")
                owner._html_response(self, body)

            def do_POST(self) -> None:
                length, body_bytes = owner._read_bounded_post_body(self)
                path = urlsplit(self.path).path
                if path == "/api/draft-approvals":
                    owner._approval_post(
                        self,
                        length=length,
                        body_bytes=body_bytes,
                    )
                    return
                if path == "/api/kill-switch":
                    owner._json_response(self, HTTPStatus.FORBIDDEN, {"error": "disabled"})
                    return
                owner._json_response(self, HTTPStatus.NOT_FOUND, {"error": "not_found"})

        return _CompanionServer((self.host, self.port), Handler)

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def serve_forever(self) -> None:
        self.server.serve_forever(poll_interval=0.25)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="serve the loopback Render operator companion")
    parser.add_argument("--repository-root", type=Path, default=Path.cwd())
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--remote-port", type=int, default=TUNNEL_PORT)
    parser.add_argument("--host", default=LOCAL_HOST)
    parser.add_argument("--port", type=int, default=LOCAL_PORT)
    parser.add_argument("--snapshot-only", action="store_true", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    state_root = args.state_root
    if not state_root.is_absolute():
        state_root = args.repository_root / state_root
    remote_url = f"http://{TUNNEL_HOST}:{args.remote_port}"
    companion = RenderOperatorDashboard(
        args.repository_root,
        state_root,
        remote_client=RemoteDashboardClient(remote_url),
        host=args.host,
        port=args.port,
    )
    if args.snapshot_only:
        snapshot = companion._refresh()
        payload = dict(snapshot.status)
        payload["operator_companion"] = companion._health_payload(snapshot)
        print(json.dumps(payload, sort_keys=True, separators=(",", ":")))
        companion.close()
        return 0
    host, port = companion.server.server_address[:2]
    print(
        json.dumps(
            {
                "status": "SERVING_RENDER_OPERATOR_COMPANION",
                "protocol": COMPANION_PROTOCOL,
                "url": f"http://{host}:{port}/",
                "loopback_only": True,
                "remote_tunnel": f"{TUNNEL_HOST}:{args.remote_port}",
                "order_entry": False,
                "kill_switch_enabled": False,
                "draft_approval": "LOCAL_OWNER_DECISION_RECEIPT_TYPED_APPROVE",
                "runtime_source_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
        flush=True,
    )
    try:
        companion.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        companion.close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "COMPANION_PROTOCOL",
    "CompanionError",
    "DraftSyncResult",
    "LocalApprovalController",
    "LocalDraftStore",
    "REMOTE_BASE_URL",
    "RemoteDashboardClient",
    "RemoteEndpointError",
    "RemoteEndpointMissing",
    "RenderOperatorDashboard",
    "_canonical_json",
    "_extract_draft_selectors",
    "_safe_selector",
    "main",
]
