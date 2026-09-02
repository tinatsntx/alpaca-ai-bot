"""Run one isolated, receipt-bound cloud research work item.

This process deliberately has no access to broker credentials, the paper
worker disk, Git, or deployment controls.  It can only claim one sanitized
nightly status from the operator dashboard, make at most one Responses API
call through the bounded adapter, then post an immutable outcome receipt. The
Site bypass bearer only passes the private hosting gate; the distinct operator
token still authorizes the claim and receipt routes.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Protocol, cast
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from tools.openai_cloud_operator import (  # noqa: E402
    CloudOperatorError,
    OpenAICloudOperator,
    SDKResponsesTransport,
)


SITE_ORIGIN = "https://alpaca-operator-dashboard.tinatsntx.chatgpt.site"
CLAIM_PATH = "/api/operator"
RELAY_PATH = "/api/relay"
HTTP_TIMEOUT_SECONDS = 20.0
MAX_CLAIM_BYTES = 96 * 1024
MAX_FINDINGS = 5
_RUN_SCHEMA = "alpaca-cloud-operator-run-v1"
_ENVELOPE_SCHEMA = "alpaca-sites-relay-v1"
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


class HttpTransport(Protocol):
    def request(
        self,
        *,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None = None,
    ) -> HttpResponse: ...


class UrllibHttpTransport:
    """No-retry standard-library transport for the dashboard boundary."""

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
            with urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:  # noqa: S310
                return HttpResponse(status=response.status, body=response.read(MAX_CLAIM_BYTES))
        except HTTPError as exc:
            return HttpResponse(status=exc.code, body=exc.read(MAX_CLAIM_BYTES))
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
    input_status_sha256: str
    evidence_manifest_sha256: str
    observed_at: str
    content_json: str


OperatorFactory = Callable[[str, CapturingResponsesTransport], OpenAICloudOperator]


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _canonical_json(value: Mapping[str, object]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _is_sha256(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _parse_claim(raw: bytes) -> ClaimedInput:
    if not 1 <= len(raw) <= MAX_CLAIM_BYTES:
        raise ValueError("claimed dashboard input has an invalid size")
    try:
        value = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("claimed dashboard input is not JSON") from exc
    if not isinstance(value, dict) or set(value) != {
        "schema_version",
        "work_key",
        "input_status_sha256",
        "evidence_manifest_sha256",
        "observed_at",
        "content_json",
    }:
        raise ValueError("claimed dashboard input schema differs")
    if (
        value.get("schema_version") != "alpaca-cloud-operator-input-v1"
        or not isinstance(value.get("work_key"), str)
        or not value["work_key"].startswith("nightly:")
        or not _is_sha256(value.get("input_status_sha256"))
        or not _is_sha256(value.get("evidence_manifest_sha256"))
        or not isinstance(value.get("observed_at"), str)
        or not isinstance(value.get("content_json"), str)
    ):
        raise ValueError("claimed dashboard input values differ")
    content_json = cast(str, value["content_json"])
    if not 1 <= len(content_json.encode("utf-8")) <= MAX_CLAIM_BYTES:
        raise ValueError("claimed dashboard content size differs")
    # The Site relay hashes the exact UTF-8 JSON string.  Treat its status
    # content as the one evidence item rather than trusting an unbound label.
    if _sha256_text(content_json) != value["input_status_sha256"]:
        raise ValueError("claimed dashboard status hash differs")
    if value["evidence_manifest_sha256"] != value["input_status_sha256"]:
        raise ValueError("claimed dashboard evidence lineage differs")
    try:
        parsed_content = json.loads(content_json)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("claimed dashboard status content is not JSON") from exc
    if not isinstance(parsed_content, dict):
        raise ValueError("claimed dashboard status content is not an object")
    return ClaimedInput(
        work_key=cast(str, value["work_key"]),
        input_status_sha256=cast(str, value["input_status_sha256"]),
        evidence_manifest_sha256=cast(str, value["evidence_manifest_sha256"]),
        observed_at=cast(str, value["observed_at"]),
        content_json=content_json,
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
) -> dict[str, object]:
    if not model_called:
        usage = None
        findings = []
    material: dict[str, object] = {
        "authority": dict(_AUTHORITY),
        "evidence_manifest_sha256": claim.evidence_manifest_sha256,
        "findings": findings,
        "finished_at_utc": finished_at,
        "input_status_sha256": claim.input_status_sha256,
        "model_called": model_called,
        "model_id": "gpt-5.6-terra" if model_called else None,
        "output_count": len(findings),
        "reason_code": reason_code,
        "schema_version": _RUN_SCHEMA,
        "started_at_utc": started_at,
        "state": state,
        "usage": usage,
        "work_key": claim.work_key,
    }
    # ``run_id`` binds this receipt to exactly this claim and started instant;
    # it is content-addressed independently so it cannot encode credentials.
    material["run_id"] = _sha256_text(
        _canonical_json(
            {
                "input_status_sha256": claim.input_status_sha256,
                "started_at_utc": started_at,
                "work_key": claim.work_key,
            }
        )
    )
    return material


def _post_receipt(
    http: HttpTransport,
    *,
    relay_token: str,
    bypass_token: str,
    document: Mapping[str, object],
) -> bool:
    content_json = _canonical_json(document)
    envelope = _canonical_json(
        {
            "content_json": content_json,
            "content_sha256": _sha256_text(content_json),
            "kind": "operator_run",
            "observed_at": document["finished_at_utc"],
            "schema_version": _ENVELOPE_SCHEMA,
        }
    ).encode("ascii")
    response = http.request(
        method="POST",
        url=f"{SITE_ORIGIN}{RELAY_PATH}",
        headers={
            "accept": "application/json",
            "content-type": "application/json",
            "OAI-Sites-Authorization": f"Bearer {bypass_token}",
            "x-alpaca-operator-token": relay_token,
        },
        body=envelope,
    )
    return response.status in {200, 201}


def _default_operator(api_key: str, capture: CapturingResponsesTransport) -> OpenAICloudOperator:
    # Constructing this transport is pre-call work.  The adapter is solely
    # responsible for the fixed model, tool-free request, and zero retries.
    return OpenAICloudOperator(capture)


def run_once(
    *,
    api_key: str,
    relay_token: str,
    bypass_token: str,
    http: HttpTransport,
    operator_factory: OperatorFactory = _default_operator,
    raw_responses_factory: Callable[[str], object] = lambda key: SDKResponsesTransport(api_key=key),
    now: Callable[[], str] = _utc_now,
) -> int:
    """Claim at most one work item, make at most one provider call, and relay one receipt.

    Return ``0`` when there is no work or the Site accepted a receipt.  Other
    outcomes are intentionally non-retrying; the Site's exact-once claim then
    remains visible for operator investigation rather than risking duplicate
    provider charges.
    """

    if (
        not isinstance(api_key, str)
        or not api_key.strip()
        or not isinstance(relay_token, str)
        or not relay_token.strip()
        or not isinstance(bypass_token, str)
        or not bypass_token.strip()
    ):
        return 2
    try:
        claimed_response = http.request(
            method="GET",
            url=f"{SITE_ORIGIN}{CLAIM_PATH}",
            headers={
                "accept": "application/json",
                "OAI-Sites-Authorization": f"Bearer {bypass_token}",
                "x-alpaca-operator-token": relay_token,
            },
        )
    except Exception:
        return 2
    if claimed_response.status == 204:
        return 0
    if claimed_response.status != 200:
        return 2
    try:
        claim = _parse_claim(claimed_response.body)
    except ValueError:
        return 2

    started_at = now()
    capture: CapturingResponsesTransport | None = None
    document: dict[str, object]
    try:
        capture = CapturingResponsesTransport(raw_responses_factory(api_key))
        operator = operator_factory(api_key, capture)
        subject_id = f"nightly-{claim.input_status_sha256[:48]}"
        report = operator.generate(
            report_scope="SESSION",
            subject_id=subject_id,
            created_at_utc=started_at,
            evidence_by_sha256={claim.evidence_manifest_sha256: claim.content_json.encode("utf-8")},
        )
        usage = capture.usage
        if usage is None:
            document = _run_document(
                claim=claim, started_at=started_at, finished_at=now(),
                state="CHARGE_UNCERTAIN", reason_code="USAGE_UNAVAILABLE",
                model_called=True, usage=None, findings=[],
            )
        else:
            findings = _findings(report)
            document = _run_document(
                claim=claim, started_at=started_at, finished_at=now(),
                state="COMPLETED_WITH_OUTPUT" if findings else "COMPLETED_NO_OUTPUT",
                reason_code="ATTRIBUTION_COMPLETED", model_called=True,
                usage=usage, findings=findings,
            )
    except (CloudOperatorError, ValueError):
        model_called = capture is not None and capture.call_count == 1
        response_received = capture.response_received if capture is not None else False
        if not model_called:
            document = _run_document(
                claim=claim, started_at=started_at, finished_at=now(),
                state="FAILED_SAFE", reason_code="PRECALL_VALIDATION_FAILED",
                model_called=False, usage=None, findings=[],
            )
        elif not response_received:
            document = _run_document(
                claim=claim, started_at=started_at, finished_at=now(),
                state="CHARGE_UNCERTAIN", reason_code="PROVIDER_OUTCOME_UNCERTAIN",
                model_called=True, usage=None, findings=[],
            )
        else:
            usage = capture.usage if capture is not None else None
            if usage is None:
                document = _run_document(
                    claim=claim, started_at=started_at, finished_at=now(),
                    state="CHARGE_UNCERTAIN", reason_code="USAGE_UNAVAILABLE",
                    model_called=True, usage=None, findings=[],
                )
            else:
                document = _run_document(
                    claim=claim, started_at=started_at, finished_at=now(),
                    state="OUTPUT_REJECTED", reason_code="PROVIDER_OUTPUT_REJECTED",
                    model_called=True, usage=usage, findings=[],
                )
    except Exception:
        # A failure after a call may be billable, so it is never retried or
        # relabelled as a clean failed-safe result.
        model_called = capture is not None and capture.call_count == 1
        document = _run_document(
            claim=claim, started_at=started_at, finished_at=now(),
            state="CHARGE_UNCERTAIN" if model_called else "FAILED_SAFE",
            reason_code="RUNNER_FAILURE", model_called=model_called,
            usage=None, findings=[],
        )
    try:
        return 0 if _post_receipt(
            http,
            relay_token=relay_token,
            bypass_token=bypass_token,
            document=document,
        ) else 2
    except Exception:
        return 2


def main() -> int:
    """Read only the three dashboard/operator secrets and run one work item."""

    return run_once(
        api_key=os.environ.get("OPENAI_API_KEY", ""),
        relay_token=os.environ.get("AAB4_OPERATOR_RELAY_TOKEN", ""),
        bypass_token=os.environ.get("AAB4_SITES_BYPASS_TOKEN", ""),
        http=UrllibHttpTransport(),
    )


if __name__ == "__main__":
    raise SystemExit(main())
