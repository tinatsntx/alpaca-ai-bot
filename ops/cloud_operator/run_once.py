"""Run one isolated, receipt-bound cloud research work item.

This process deliberately has no access to broker credentials, the paper
worker disk, Git, or deployment controls.  It can only claim one sanitized
nightly status from the operator dashboard, make at most one Responses API
call through the bounded adapter, then post an immutable outcome receipt. The
Site bypass bearer only passes the private hosting gate; the distinct operator
token still authorizes the claim and receipt routes.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sys
from typing import Protocol, cast
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from tools.openai_cloud_operator import (  # noqa: E402
    CloudOperatorError,
    MAX_SEARCH_OBSERVATIONS,
    OpenAICloudOperator,
    PINNED_MODEL,
    PreparedAttributionCall,
    SDKResponsesTransport,
    validate_cloud_operator_evidence,
)


SITE_ORIGIN = "https://alpaca-operator-dashboard.tinatsntx.chatgpt.site"
HEARTBEAT_PATH = "/api/operator/heartbeat"
CLAIM_V2_PATH = "/api/operator/claim"
BEGIN_V2_PATH = "/api/operator/begin"
COMPLETE_V2_PATH = "/api/operator/complete"
HTTP_TIMEOUT_SECONDS = 20.0
MAX_CLAIM_BYTES = 96 * 1024
MAX_FINDINGS = MAX_SEARCH_OBSERVATIONS
COMPLETION_DELIVERY_ATTEMPTS = 3
_RUN_SCHEMA_V2 = "alpaca-cloud-operator-run-v2"
_AUDIENCE = "ALPACA_OPERATOR_DASHBOARD"
_DEFAULT_RUNNER_ID = "alpaca-cloud-operator"
_RUNNER_REVISION = "cloud-operator-v2"
_ISSUER = "AAB4_CLOUD_OPERATOR"
_RUNTIME = "RENDER_BROKERLESS_OPERATOR"
_SIGNING_KEY_ID = "aab4-operator-v1"
_ZERO_SHA256 = "0" * 64
_SIGNED_REQUEST_TTL = timedelta(minutes=4)
_OPAQUE_TOKEN = re.compile(r"^[A-Za-z0-9._~-]{16,256}$")
_SIGNING_KEY = re.compile(r"^[A-Za-z0-9_-]{43,256}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SERVICE_IDENTITY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,109}$")
_NIGHTLY_WORK_KEY = re.compile(
    r"^nightly:(\d{4}-\d{2}-\d{2})T00:00:00Z$"
)
_CHICAGO = ZoneInfo("America/Chicago")
_NIGHTLY_WINDOW = timedelta(hours=8)
_NIGHTLY_WEEKDAYS = frozenset(range(5))
_VALIDATION_ERROR_CODES = frozenset(
    {
        "LOCAL_INPUT_VALIDATION_FAILED",
        "OPERATOR_BOUNDARY_REJECTED",
        "PROVIDER_MODEL_MISMATCH",
        "PROVIDER_OUTPUT_JSON_INVALID",
        "PROVIDER_OUTPUT_LOCAL_VALIDATION_FAILED",
        "PROVIDER_OUTPUT_MISSING",
        "PROVIDER_OUTPUT_SCHEMA_INVALID",
        "PROVIDER_OUTPUT_SENSITIVE_CONTENT",
        "PROVIDER_REFUSAL",
        "PROVIDER_RESPONSE_INCOMPLETE",
    }
)
_AUTHORITY: dict[str, object] = {
    "auto_apply": False,
    "auto_merge": False,
    "broker_clients_constructed": 0,
    "git_write_authority": "NONE",
    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    "orders_submitted": 0,
    "paper_order_authority": "NONE",
    "runtime_source_authority": "NONE",
}


@dataclass(frozen=True, slots=True)
class HttpResponse:
    """Small response value used by both the real and fake HTTP transports."""

    status: int
    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)


class HttpTransport(Protocol):
    def request(
        self,
        *,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None = None,
    ) -> HttpResponse: ...


class _RejectRedirects(HTTPRedirectHandler):
    """Keep authenticated operator requests pinned to their exact origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        if code in {301, 302, 303, 307, 308}:
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class UrllibHttpTransport:
    """No-retry standard-library transport for the dashboard boundary."""

    def __init__(self) -> None:
        self._opener = build_opener(_RejectRedirects())

    def request(
        self,
        *,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None = None,
    ) -> HttpResponse:
        request = Request(url, data=body, headers=dict(headers), method=method)
        try:
            with self._opener.open(request, timeout=HTTP_TIMEOUT_SECONDS) as response:  # noqa: S310
                return HttpResponse(
                    status=response.status,
                    body=response.read(MAX_CLAIM_BYTES),
                    headers={key.lower(): value for key, value in response.headers.items()},
                )
        except HTTPError as exc:
            return HttpResponse(
                status=exc.code,
                body=exc.read(MAX_CLAIM_BYTES),
                headers={key.lower(): value for key, value in exc.headers.items()},
            )
        except URLError as exc:
            raise RuntimeError("operator dashboard transport failed") from exc


class CapturingResponsesTransport:
    """Records only one response's receipt metadata, never its prompt or text."""

    def __init__(self, delegate: object) -> None:
        self._delegate = delegate
        self.call_count = 0
        self.response_received = False
        self.usage: dict[str, int] | None = None

    def create(self, **kwargs: object) -> object:
        self.call_count += 1
        if self.call_count != 1:
            raise RuntimeError("cloud operator attempted more than one provider call")
        create = getattr(self._delegate, "create", None)
        if not callable(create):
            raise RuntimeError("cloud operator transport is invalid")
        response = create(**kwargs)
        self.response_received = True
        self.usage = _usage(response)
        return cast(object, response)


@dataclass(frozen=True, slots=True)
class ClaimedInput:
    work_key: str
    input_sha256: str
    evidence_manifest_sha256: str
    observed_at: str
    content_json: str
    attempt_id: str
    attempt_no: int
    lease_token: str
    lease_expires_at_utc: str


OperatorFactory = Callable[[str, CapturingResponsesTransport], OpenAICloudOperator]
NonceFactory = Callable[[], str]


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _random_nonce() -> str:
    return secrets.token_hex(16)


def _invocation_runner_id(
    service_identity: str,
    *,
    suffix_factory: Callable[[], str] = lambda: secrets.token_hex(8),
) -> str:
    """Bind one diskless invocation to its service without reusing a chain ID."""

    if (
        not isinstance(service_identity, str)
        or _SERVICE_IDENTITY.fullmatch(service_identity) is None
    ):
        raise ValueError("operator service identity is invalid")
    suffix = suffix_factory()
    if not isinstance(suffix, str) or re.fullmatch(r"[0-9a-f]{16}", suffix) is None:
        raise ValueError("operator invocation identity is invalid")
    runner_id = f"{service_identity}:{suffix}"
    if _IDENTIFIER.fullmatch(runner_id) is None:
        raise ValueError("operator runner identity is invalid")
    return runner_id


def _canonical_json(value: Mapping[str, object]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _is_sha256(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _credentials_are_pairwise_unique(
    *,
    api_key: str,
    relay_token: str,
    bypass_token: str,
    signing_key: str,
) -> bool:
    values = (api_key, relay_token, bypass_token, signing_key)
    return (
        all(isinstance(value, str) and bool(value.strip()) for value in values)
        and _signing_key_is_valid(signing_key)
        and len(set(values)) == len(values)
    )


def _signing_key_is_valid(value: object) -> bool:
    """Accept a canonical unpadded URL-safe key with at least 256 key bits."""

    if not isinstance(value, str) or _SIGNING_KEY.fullmatch(value) is None:
        return False
    padding = "=" * (-len(value) % 4)
    try:
        decoded = base64.b64decode(
            (value + padding).encode("ascii"),
            altchars=b"-_",
            validate=True,
        )
    except (ValueError, binascii.Error):
        return False
    canonical = base64.urlsafe_b64encode(decoded).rstrip(b"=").decode("ascii")
    # Length proves a 256-bit key space; the diversity floor also rejects
    # obvious repeated-byte placeholders without excluding generated keys.
    return len(decoded) >= 32 and len(set(decoded)) >= 16 and canonical == value


def _parse_utc(value: object, *, field: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError(f"{field} must be explicit UTC")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise ValueError(f"{field} must be valid UTC") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field} must be timezone-aware")
    return parsed.astimezone(UTC)


def _nightly_window_from_work_key(work_key: object) -> tuple[datetime, datetime]:
    """Return the exact Chicago nightly slot named by its calendar identity."""

    if not isinstance(work_key, str):
        raise ValueError("claimed dashboard work key is invalid")
    matched = _NIGHTLY_WORK_KEY.fullmatch(work_key)
    if matched is None:
        raise ValueError("claimed dashboard work key is invalid")
    try:
        night_date = datetime.strptime(matched.group(1), "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("claimed dashboard work key date is invalid") from exc
    local_scheduled = datetime(
        night_date.year,
        night_date.month,
        night_date.day,
        19,
        tzinfo=_CHICAGO,
    )
    if local_scheduled.weekday() not in _NIGHTLY_WEEKDAYS:
        raise ValueError("claimed dashboard work key is not a Chicago nightly slot")
    scheduled = local_scheduled.astimezone(UTC)
    return scheduled, scheduled + _NIGHTLY_WINDOW


def _claim_is_current(claim: ClaimedInput, now_utc: str) -> bool:
    """Fail closed unless a claim is current and its Site lease is unexpired."""

    try:
        scheduled, window_end = _nightly_window_from_work_key(claim.work_key)
        observed = _parse_utc(claim.observed_at, field="observed_at")
        lease_expires = _parse_utc(
            claim.lease_expires_at_utc, field="lease_expires_at_utc"
        )
        current = _parse_utc(now_utc, field="now_utc")
    except ValueError:
        return False
    return (
        scheduled <= observed <= current <= window_end
        and current < lease_expires <= window_end
    )


class SignedRequestBuilder:
    """Create bounded HMAC-authenticated v2 request bodies.

    Each body carries a short-lived, monotonic anti-replay identity. Completion
    delivery reuses the exact returned bytes and signature so the Site can
    return the stored acknowledgement after an uncertain transport outcome.
    """

    def __init__(
        self,
        *,
        signing_key: str,
        runner_id: str,
        now: Callable[[], str],
        nonce_factory: NonceFactory,
    ) -> None:
        if (
            not isinstance(signing_key, str)
            or not _signing_key_is_valid(signing_key)
        ):
            raise ValueError("operator signing key is unavailable")
        if not isinstance(runner_id, str) or _IDENTIFIER.fullmatch(runner_id) is None:
            raise ValueError("operator runner identity is invalid")
        self._key = signing_key.encode("utf-8")
        self._runner_id = runner_id
        self._now = now
        self._nonce_factory = nonce_factory
        self._last_sequence = -1
        # A Render cron has no durable disk. The Site advances and returns this
        # per-run chain after the authenticated heartbeat handshake.
        self._epoch = 1
        self._previous_receipt_sha256 = _ZERO_SHA256

    def build(
        self,
        *,
        schema_version: str,
        values: Mapping[str, object],
    ) -> tuple[bytes, str]:
        issued = _parse_utc(self._now(), field="issued_at_utc")
        sequence = max(int(issued.timestamp() * 1_000), self._last_sequence + 1)
        self._last_sequence = sequence
        nonce = self._nonce_factory()
        if not isinstance(nonce, str) or re.fullmatch(r"[0-9a-f]{32}", nonce) is None:
            raise ValueError("operator request nonce is invalid")
        material: dict[str, object] = {
            "audience": _AUDIENCE,
            "epoch": self._epoch,
            "expires_at_utc": (issued + _SIGNED_REQUEST_TTL).isoformat(
                timespec="milliseconds"
            ).replace("+00:00", "Z"),
            "issued_at_utc": issued.isoformat(timespec="milliseconds").replace(
                "+00:00", "Z"
            ),
            "issuer": _ISSUER,
            "key_id": _SIGNING_KEY_ID,
            "nonce": nonce,
            "previous_receipt_sha256": self._previous_receipt_sha256,
            "runner_id": self._runner_id,
            "runtime": _RUNTIME,
            "schema_version": schema_version,
            "sequence": sequence,
        }
        for key, value in values.items():
            if key in material:
                raise ValueError("operator request field overlaps its signed envelope")
            material[key] = value
        body = _canonical_json(material).encode("ascii")
        signature = hmac.new(self._key, body, hashlib.sha256).hexdigest()
        return body, f"v1={signature}"

    def advance(
        self,
        *,
        request_body: bytes,
        response_body: bytes,
        response_headers: Mapping[str, str],
        acknowledgement: Mapping[str, object],
    ) -> None:
        """Advance only from a Site acknowledgement bound to exact bytes."""

        request_sha256 = hashlib.sha256(request_body).hexdigest()
        receipt_sha256 = response_headers.get("x-alpaca-operator-receipt-sha256")
        if (
            acknowledgement.get("request_sha256") != request_sha256
            or not _is_sha256(receipt_sha256)
            or hashlib.sha256(response_body).hexdigest() != receipt_sha256
        ):
            raise ValueError("operator acknowledgement binding differs")
        self._previous_receipt_sha256 = cast(str, receipt_sha256)


def _v2_headers(
    *,
    relay_token: str,
    bypass_token: str,
    signature: str,
) -> dict[str, str]:
    return {
        "accept": "application/json",
        "content-type": "application/json",
        "OAI-Sites-Authorization": f"Bearer {bypass_token}",
        "x-alpaca-operator-signature": signature,
        "x-alpaca-operator-token": relay_token,
    }


def _parse_v2_claim(raw: bytes) -> ClaimedInput:
    if not 1 <= len(raw) <= MAX_CLAIM_BYTES:
        raise ValueError("claimed dashboard input has an invalid size")
    try:
        value = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("claimed dashboard input is not JSON") from exc
    expected = {
        "schema_version",
        "work_key",
        "input_sha256",
        "evidence_manifest_sha256",
        "observed_at",
        "content_json",
        "attempt_id",
        "attempt_no",
        "lease_token",
        "lease_expires_at_utc",
        "request_sha256",
    }
    if not isinstance(value, dict) or set(value) != expected:
        raise ValueError("claimed dashboard v2 input schema differs")
    attempt_id = value.get("attempt_id")
    attempt_no = value.get("attempt_no")
    lease_token = value.get("lease_token")
    if (
        value.get("schema_version") != "alpaca-cloud-operator-input-v2"
        or not isinstance(value.get("work_key"), str)
        or not _is_sha256(value.get("input_sha256"))
        or not _is_sha256(value.get("evidence_manifest_sha256"))
        or not isinstance(value.get("observed_at"), str)
        or not isinstance(value.get("content_json"), str)
        or not isinstance(attempt_id, str)
        or _IDENTIFIER.fullmatch(attempt_id) is None
        or type(attempt_no) is not int
        or not 1 <= attempt_no <= 100
        or not isinstance(lease_token, str)
        or _OPAQUE_TOKEN.fullmatch(lease_token) is None
    ):
        raise ValueError("claimed dashboard v2 input values differ")
    scheduled, window_end = _nightly_window_from_work_key(value.get("work_key"))
    observed_at = _parse_utc(value.get("observed_at"), field="observed_at")
    lease_expires_at_utc = value.get("lease_expires_at_utc")
    lease_expires = _parse_utc(
        lease_expires_at_utc, field="lease_expires_at_utc"
    )
    if not (
        scheduled <= observed_at <= window_end
        and observed_at < lease_expires <= window_end
    ):
        raise ValueError("claimed dashboard timing is outside its nightly window")
    content_json = cast(str, value["content_json"])
    if not 1 <= len(content_json.encode("utf-8")) <= MAX_CLAIM_BYTES:
        raise ValueError("claimed dashboard content size differs")
    if _sha256_text(content_json) != value["input_sha256"]:
        raise ValueError("claimed dashboard status hash differs")
    if value["evidence_manifest_sha256"] != value["input_sha256"]:
        raise ValueError("claimed dashboard evidence lineage differs")
    content_invalid = False
    try:
        validate_cloud_operator_evidence(content_json.encode("utf-8"))
    except CloudOperatorError:
        # Leave the handler before raising so rejected content cannot survive
        # in an outward exception context or terminal receipt.
        content_invalid = True
    if content_invalid:
        raise ValueError("claimed dashboard status content is unsafe")
    try:
        content = json.loads(content_json)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("claimed dashboard status content is invalid") from exc
    nightly_scheduler = (
        content.get("nightly_scheduler") if isinstance(content, dict) else None
    )
    if not isinstance(nightly_scheduler, dict):
        raise ValueError("claimed dashboard work key and status content differ")
    embedded_schedule = nightly_scheduler.get("scheduled_for_utc")
    embedded_window_end = nightly_scheduler.get("window_ends_at_utc")
    actual_work_key = (
        "nightly:"
        + scheduled.isoformat(timespec="seconds").replace("+00:00", "Z")
    )
    if (
        _parse_utc(
            embedded_schedule, field="nightly_scheduler.scheduled_for_utc"
        )
        != scheduled
        or _parse_utc(
            embedded_window_end, field="nightly_scheduler.window_ends_at_utc"
        )
        != window_end
        or nightly_scheduler.get("work_key") != actual_work_key
        or nightly_scheduler.get("night_date_chicago")
        != scheduled.astimezone(_CHICAGO).date().isoformat()
        or (
            "work_key" in content
            and content.get("work_key") != value["work_key"]
        )
        or (
            "scheduled_for_utc" in content
            and _parse_utc(
                content.get("scheduled_for_utc"), field="scheduled_for_utc"
            )
            != scheduled
        )
    ):
        raise ValueError("claimed dashboard work key and status content differ")
    return ClaimedInput(
        work_key=cast(str, value["work_key"]),
        input_sha256=cast(str, value["input_sha256"]),
        evidence_manifest_sha256=cast(str, value["evidence_manifest_sha256"]),
        observed_at=cast(str, value["observed_at"]),
        content_json=content_json,
        attempt_id=attempt_id,
        attempt_no=attempt_no,
        lease_token=lease_token,
        lease_expires_at_utc=cast(str, lease_expires_at_utc),
    )


def _member(value: object, name: str) -> object | None:
    if isinstance(value, Mapping):
        return value.get(name)
    return getattr(value, name, None)


def _usage(response: object | None) -> dict[str, int] | None:
    value = _member(response, "usage") if response is not None else None
    input_tokens = _member(value, "input_tokens")
    output_tokens = _member(value, "output_tokens")
    total_tokens = _member(value, "total_tokens")
    if any(type(item) is not int or item < 0 for item in (input_tokens, output_tokens, total_tokens)):
        return None
    if cast(int, input_tokens) + cast(int, output_tokens) != total_tokens:
        return None
    return {
        "input_tokens": cast(int, input_tokens),
        "output_tokens": cast(int, output_tokens),
        "total_tokens": cast(int, total_tokens),
    }


def _findings(report: Mapping[str, object]) -> list[dict[str, object]]:
    observations = report.get("search_observations")
    summary = report.get("summary")
    if not isinstance(summary, str) or not isinstance(observations, list):
        raise ValueError("bounded attribution report differs")
    if len(observations) > MAX_FINDINGS:
        raise ValueError("bounded attribution report exceeds dashboard capacity")
    findings: list[dict[str, object]] = []
    for observation in observations:
        if not isinstance(observation, Mapping):
            raise ValueError("bounded attribution observation differs")
        factor = observation.get("factor")
        direction = observation.get("direction")
        weight = observation.get("weight_bps")
        evidence = observation.get("evidence_sha256s")
        if (
            not isinstance(factor, str)
            or not isinstance(direction, str)
            or type(weight) is not int
            or not isinstance(evidence, list)
            or not evidence
            or not all(_is_sha256(item) for item in evidence)
        ):
            raise ValueError("bounded attribution observation values differ")
        findings.append(
            {
                "category": "STRATEGY_EVIDENCE",
                "confidence": "LOW",
                "evidence_sha256s": sorted(cast(list[str], evidence)),
                "recommended_next_step": "OBSERVE",
                "summary": f"{summary} Factor {factor} is {direction} at {weight} bps.",
                "title": f"Search-prior observation: {factor}",
            }
        )
    return findings


def _run_document(
    *,
    claim: ClaimedInput,
    started_at: str,
    finished_at: str,
    state: str,
    reason_code: str,
    model_called: bool,
    usage: dict[str, int] | None,
    findings: list[dict[str, object]],
    validation_error_code: str | None = None,
) -> dict[str, object]:
    if not model_called:
        usage = None
        findings = []
    if validation_error_code is not None and validation_error_code not in _VALIDATION_ERROR_CODES:
        validation_error_code = "OPERATOR_BOUNDARY_REJECTED"
    material: dict[str, object] = {
        "authority": dict(_AUTHORITY),
        "evidence_manifest_sha256": claim.evidence_manifest_sha256,
        "findings": findings,
        "finished_at_utc": finished_at,
        "model_called": model_called,
        "model_id": PINNED_MODEL if model_called else None,
        "output_count": len(findings),
        "reason_code": reason_code,
        "schema_version": _RUN_SCHEMA_V2,
        "started_at_utc": started_at,
        "state": state,
        "usage": usage,
        "work_key": claim.work_key,
    }
    material.update(
        {
            "attempt_id": claim.attempt_id,
            "attempt_no": claim.attempt_no,
            "input_sha256": claim.input_sha256,
            "validation_error_code": validation_error_code,
        }
    )
    # ``run_id`` binds this receipt to exactly this claim and started instant;
    # it is content-addressed independently so it cannot encode credentials.
    run_identity: dict[str, object] = {
        "started_at_utc": started_at,
        "work_key": claim.work_key,
    }
    run_identity["input_sha256"] = claim.input_sha256
    material["run_id"] = _sha256_text(_canonical_json(run_identity))
    return material


def _response_object(raw: bytes, *, description: str) -> dict[str, object]:
    if not 1 <= len(raw) <= MAX_CLAIM_BYTES:
        raise ValueError(f"{description} size differs")
    try:
        value = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError(f"{description} is not JSON") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{description} is not an object")
    return cast(dict[str, object], value)


def _request_v2(
    http: HttpTransport,
    *,
    builder: SignedRequestBuilder,
    relay_token: str,
    bypass_token: str,
    path: str,
    schema_version: str,
    values: Mapping[str, object],
) -> tuple[HttpResponse, bytes]:
    body, signature = builder.build(schema_version=schema_version, values=values)
    response = http.request(
        method="POST",
        url=f"{SITE_ORIGIN}{path}",
        headers=_v2_headers(
            relay_token=relay_token,
            bypass_token=bypass_token,
            signature=signature,
        ),
        body=body,
    )
    return response, body


def _require_acknowledgement(
    *,
    builder: SignedRequestBuilder,
    request_body: bytes,
    response: HttpResponse,
    schema_version: str,
) -> dict[str, object]:
    if response.status not in {200, 201}:
        raise ValueError("operator acknowledgement status differs")
    acknowledgement = _response_object(
        response.body,
        description="operator acknowledgement",
    )
    if acknowledgement.get("schema_version") != schema_version:
        raise ValueError("operator acknowledgement schema differs")
    builder.advance(
        request_body=request_body,
        response_body=response.body,
        response_headers=response.headers,
        acknowledgement=acknowledgement,
    )
    return acknowledgement


def _heartbeat_v2(
    http: HttpTransport,
    *,
    builder: SignedRequestBuilder,
    relay_token: str,
    bypass_token: str,
    observed_at_utc: str,
) -> HttpResponse:
    response, body = _request_v2(
        http,
        builder=builder,
        relay_token=relay_token,
        bypass_token=bypass_token,
        path=HEARTBEAT_PATH,
        schema_version="alpaca-cloud-operator-heartbeat-v1",
        values={
            "authority": dict(_AUTHORITY),
            "configuration": {
                "openai_api_key": True,
                "operator_relay_token": True,
                "operator_signing_key": True,
                "sites_bypass_token": True,
            },
            "observed_at_utc": observed_at_utc,
            "runner_revision": _RUNNER_REVISION,
        },
    )
    acknowledgement = _require_acknowledgement(
        builder=builder,
        request_body=body,
        response=response,
        schema_version="alpaca-cloud-operator-control-ack-v2",
    )
    if set(acknowledgement) != {
        "action",
        "configuration_status",
        "heartbeat_sha256",
        "request_sha256",
        "schema_version",
    } or (
        acknowledgement.get("action") != "heartbeat"
        or acknowledgement.get("configuration_status") != "READY"
        or not _is_sha256(acknowledgement.get("heartbeat_sha256"))
    ):
        raise ValueError("operator heartbeat readiness differs")
    return response


def _claim_v2(
    http: HttpTransport,
    *,
    builder: SignedRequestBuilder,
    relay_token: str,
    bypass_token: str,
    requested_at_utc: str,
) -> tuple[HttpResponse, ClaimedInput | None]:
    response, body = _request_v2(
        http,
        builder=builder,
        relay_token=relay_token,
        bypass_token=bypass_token,
        path=CLAIM_V2_PATH,
        schema_version="alpaca-cloud-operator-claim-request-v2",
        values={"requested_at_utc": requested_at_utc},
    )
    if response.status == 204:
        receipt_sha256 = response.headers.get("x-alpaca-operator-receipt-sha256")
        if receipt_sha256 != hashlib.sha256(b"").hexdigest() or response.body:
            raise ValueError("operator empty claim acknowledgement differs")
        return response, None
    acknowledgement = _response_object(
        response.body,
        description="operator claim acknowledgement",
    )
    if acknowledgement.get("schema_version") != "alpaca-cloud-operator-input-v2":
        raise ValueError("operator claim acknowledgement schema differs")
    builder.advance(
        request_body=body,
        response_body=response.body,
        response_headers=response.headers,
        acknowledgement=acknowledgement,
    )
    return response, _parse_v2_claim(response.body)


def _begin_v2(
    http: HttpTransport,
    *,
    builder: SignedRequestBuilder,
    relay_token: str,
    bypass_token: str,
    claim: ClaimedInput,
    started_at_utc: str,
    now: Callable[[], str],
) -> bool:
    body, signature = builder.build(
        schema_version="alpaca-cloud-operator-begin-v2",
        values={
            "attempt_id": claim.attempt_id,
            "attempt_no": claim.attempt_no,
            "input_sha256": claim.input_sha256,
            "lease_token": claim.lease_token,
            "started_at_utc": started_at_utc,
            "work_key": claim.work_key,
        },
    )
    if not _claim_is_current(claim, now()):
        return False
    headers = _v2_headers(
        relay_token=relay_token,
        bypass_token=bypass_token,
        signature=signature,
    )
    try:
        response = http.request(
            method="POST",
            url=f"{SITE_ORIGIN}{BEGIN_V2_PATH}",
            headers=headers,
            body=body,
        )
    except Exception:
        # The fence may have committed before the acknowledgement was lost.
        # Retrying could grant two callers permission to invoke the provider,
        # so this attempt stops without making any model call.
        return False
    try:
        acknowledgement = _require_acknowledgement(
            builder=builder,
            request_body=body,
            response=response,
            schema_version="alpaca-cloud-operator-control-ack-v2",
        )
    except ValueError:
        return False
    return set(acknowledgement) == {
        "action",
        "attempt_id",
        "disposition",
        "provider_fenced",
        "request_sha256",
        "schema_version",
    } and (
        acknowledgement.get("action") == "begin"
        and acknowledgement.get("attempt_id") == claim.attempt_id
        and acknowledgement.get("disposition") == "fenced"
        and acknowledgement.get("provider_fenced") is True
    )


def _complete_v2(
    http: HttpTransport,
    *,
    builder: SignedRequestBuilder,
    relay_token: str,
    bypass_token: str,
    claim: ClaimedInput,
    document: Mapping[str, object],
) -> bool:
    result_content_json = _canonical_json(document)
    result_sha256 = _sha256_text(result_content_json)
    body, signature = builder.build(
        schema_version="alpaca-cloud-operator-complete-v2",
        values={
            "attempt_id": claim.attempt_id,
            "attempt_no": claim.attempt_no,
            "input_sha256": claim.input_sha256,
            "lease_token": claim.lease_token,
            "result": dict(document),
            "result_sha256": result_sha256,
            "work_key": claim.work_key,
        },
    )
    headers = _v2_headers(
        relay_token=relay_token,
        bypass_token=bypass_token,
        signature=signature,
    )
    for _ in range(COMPLETION_DELIVERY_ATTEMPTS):
        try:
            response = http.request(
                method="POST",
                url=f"{SITE_ORIGIN}{COMPLETE_V2_PATH}",
                headers=headers,
                body=body,
            )
        except Exception:
            continue
        if response.status in {408, 429} or 500 <= response.status <= 599:
            continue
        try:
            acknowledgement = _require_acknowledgement(
                builder=builder,
                request_body=body,
                response=response,
                schema_version="alpaca-cloud-operator-control-ack-v2",
            )
        except ValueError:
            return False
        return set(acknowledgement) == {
            "action",
            "attempt_id",
            "disposition",
            "request_sha256",
            "result_sha256",
            "schema_version",
        } and (
            acknowledgement.get("action") == "complete"
            and acknowledgement.get("attempt_id") == claim.attempt_id
            and acknowledgement.get("result_sha256") == result_sha256
            and acknowledgement.get("disposition") in {"inserted", "duplicate"}
        )
    return False


def _default_operator(api_key: str, capture: CapturingResponsesTransport) -> OpenAICloudOperator:
    # Constructing this transport is pre-call work.  The adapter is solely
    # responsible for the fixed model, tool-free request, and zero retries.
    return OpenAICloudOperator(capture)


def _execute_claim(
    *,
    claim: ClaimedInput,
    api_key: str,
    relay_token: str,
    bypass_token: str,
    http: HttpTransport,
    operator_factory: OperatorFactory,
    raw_responses_factory: Callable[[str], object],
    now: Callable[[], str],
    builder: SignedRequestBuilder,
) -> int:
    started_at = now()
    if not _claim_is_current(claim, started_at):
        return 2
    capture: CapturingResponsesTransport | None = None
    operator: OpenAICloudOperator | None = None
    prepared: PreparedAttributionCall | None = None
    validation_error_code: str | None = None
    try:
        capture = CapturingResponsesTransport(raw_responses_factory(api_key))
        operator = operator_factory(api_key, capture)
        prepared = operator.prepare(
            report_scope="SESSION",
            subject_id=f"nightly-{claim.input_sha256[:48]}",
            created_at_utc=started_at,
            evidence_by_sha256={
                claim.evidence_manifest_sha256: claim.content_json.encode("utf-8")
            },
        )
    except CloudOperatorError as exc:
        validation_error_code = exc.reason_code
    except Exception:
        validation_error_code = "LOCAL_INPUT_VALIDATION_FAILED"

    if prepared is None or operator is None or capture is None:
        document = _run_document(
            claim=claim,
            started_at=started_at,
            finished_at=now(),
            state="FAILED_SAFE",
            reason_code="PRECALL_VALIDATION_FAILED",
            model_called=False,
            usage=None,
            findings=[],
            validation_error_code=validation_error_code,
        )
    else:
        try:
            if not _begin_v2(
                http,
                builder=builder,
                relay_token=relay_token,
                bypass_token=bypass_token,
                claim=claim,
                started_at_utc=started_at,
                now=now,
            ):
                return 2
        except Exception:
            # The Site may have persisted the provider fence. Never call
            # the provider unless its exact acknowledgement was observed.
            return 2
        try:
            if not _claim_is_current(claim, now()):
                return 2
            report = operator.generate_prepared(prepared)
            if capture.usage is None:
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="CHARGE_UNCERTAIN",
                    reason_code="USAGE_UNAVAILABLE",
                    model_called=True,
                    usage=None,
                    findings=[],
                )
            else:
                findings = _findings(report)
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="COMPLETED_WITH_OUTPUT" if findings else "COMPLETED_NO_OUTPUT",
                    reason_code="ATTRIBUTION_COMPLETED",
                    model_called=True,
                    usage=capture.usage,
                    findings=findings,
                )
        except CloudOperatorError as exc:
            model_called = capture.call_count == 1
            if not model_called:
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="FAILED_SAFE",
                    reason_code="PRECALL_VALIDATION_FAILED",
                    model_called=False,
                    usage=None,
                    findings=[],
                    validation_error_code=exc.reason_code,
                )
            elif not capture.response_received:
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="CHARGE_UNCERTAIN",
                    reason_code="PROVIDER_OUTCOME_UNCERTAIN",
                    model_called=True,
                    usage=None,
                    findings=[],
                )
            elif capture.usage is None:
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="CHARGE_UNCERTAIN",
                    reason_code="USAGE_UNAVAILABLE",
                    model_called=True,
                    usage=None,
                    findings=[],
                )
            else:
                document = _run_document(
                    claim=claim,
                    started_at=started_at,
                    finished_at=now(),
                    state="OUTPUT_REJECTED",
                    reason_code="PROVIDER_OUTPUT_REJECTED",
                    model_called=True,
                    usage=capture.usage,
                    findings=[],
                    validation_error_code=exc.reason_code,
                )
        except ValueError:
            document = _run_document(
                claim=claim,
                started_at=started_at,
                finished_at=now(),
                state="OUTPUT_REJECTED",
                reason_code="PROVIDER_OUTPUT_REJECTED",
                model_called=capture.call_count == 1,
                usage=capture.usage,
                findings=[],
                validation_error_code="PROVIDER_OUTPUT_LOCAL_VALIDATION_FAILED",
            )
        except Exception:
            model_called = capture.call_count == 1
            document = _run_document(
                claim=claim,
                started_at=started_at,
                finished_at=now(),
                state="CHARGE_UNCERTAIN" if model_called else "FAILED_SAFE",
                reason_code="RUNNER_FAILURE",
                model_called=model_called,
                usage=None,
                findings=[],
            )

    try:
        accepted = _complete_v2(
            http,
            builder=builder,
            relay_token=relay_token,
            bypass_token=bypass_token,
            claim=claim,
            document=document,
        )
        return 0 if accepted else 2
    except Exception:
        return 2


def run_once(
    *,
    api_key: str,
    relay_token: str,
    bypass_token: str,
    signing_key: str,
    http: HttpTransport,
    runner_id: str = _DEFAULT_RUNNER_ID,
    operator_factory: OperatorFactory = _default_operator,
    raw_responses_factory: Callable[[str], object] = lambda key: SDKResponsesTransport(api_key=key),
    now: Callable[[], str] = _utc_now,
    nonce_factory: NonceFactory = _random_nonce,
) -> int:
    """Run one authenticated, fenced operator work item using protocol v2 only."""

    if not _credentials_are_pairwise_unique(
        api_key=api_key,
        relay_token=relay_token,
        bypass_token=bypass_token,
        signing_key=signing_key,
    ):
        return 2
    try:
        builder = SignedRequestBuilder(
            signing_key=signing_key,
            runner_id=runner_id,
            now=now,
            nonce_factory=nonce_factory,
        )
        _heartbeat_v2(
            http,
            builder=builder,
            relay_token=relay_token,
            bypass_token=bypass_token,
            observed_at_utc=now(),
        )
        response, claim = _claim_v2(
            http,
            builder=builder,
            relay_token=relay_token,
            bypass_token=bypass_token,
            requested_at_utc=now(),
        )
        if response.status == 204:
            return 0
        if response.status != 200 or claim is None:
            return 2
    except Exception:
        return 2
    return _execute_claim(
        claim=claim,
        api_key=api_key,
        relay_token=relay_token,
        bypass_token=bypass_token,
        http=http,
        operator_factory=operator_factory,
        raw_responses_factory=raw_responses_factory,
        now=now,
        builder=builder,
    )


def main() -> int:
    """Read only the four operator secrets and run one work item."""

    credentials = {
        "api_key": os.environ.get("OPENAI_API_KEY", ""),
        "relay_token": os.environ.get("AAB4_OPERATOR_RELAY_TOKEN", ""),
        "bypass_token": os.environ.get("AAB4_SITES_BYPASS_TOKEN", ""),
        "signing_key": os.environ.get("AAB4_OPERATOR_SIGNING_KEY", ""),
    }
    if not _credentials_are_pairwise_unique(**credentials):
        return 2
    try:
        runner_id = _invocation_runner_id(
            os.environ.get("RENDER_SERVICE_ID", _DEFAULT_RUNNER_ID)
        )
    except ValueError:
        return 2
    return run_once(
        api_key=credentials["api_key"],
        relay_token=credentials["relay_token"],
        bypass_token=credentials["bypass_token"],
        signing_key=credentials["signing_key"],
        runner_id=runner_id,
        http=UrllibHttpTransport(),
    )


if __name__ == "__main__":
    raise SystemExit(main())
