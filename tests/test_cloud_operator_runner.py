from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Mapping, cast
import unittest
from unittest.mock import Mock, patch

from ops.cloud_operator.run_once import (
    BEGIN_V2_PATH,
    CLAIM_V2_PATH,
    COMPLETE_V2_PATH,
    HEARTBEAT_PATH,
    SITE_ORIGIN,
    HttpResponse,
    UrllibHttpTransport,
    _invocation_runner_id,
    _parse_v2_claim,
    main,
    run_once,
)
from tools.openai_cloud_operator import PINNED_MODEL


def signing_key_fixture() -> str:
    """Build deterministic 256-bit URL-safe test material at runtime."""

    return base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=").decode("ascii")


SIGNING_KEY = signing_key_fixture()


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def claim_values() -> dict[str, object]:
    content = canonical(
        {
            "headline": "Night work ended without eligible candidates.",
            "schema_version": "alpaca-cloud-operator-input-document-v2",
            "scheduled_for_utc": "2026-09-01T00:00:00Z",
            "work_key": "nightly:2026-08-31T00:00:00Z",
            "nightly_scheduler": {
                "night_date_chicago": "2026-08-31",
                "scheduled_for_utc": "2026-09-01T00:00:00Z",
                "state": "COMPLETED",
                "window_ends_at_utc": "2026-09-01T08:00:00Z",
                "work_key": "nightly:2026-09-01T00:00:00Z",
            },
            "research_outcome": {"state": "NO_ELIGIBLE_CANDIDATES"},
        }
    )
    content_digest = digest(content)
    return {
        "work_key": "nightly:2026-08-31T00:00:00Z",
        "input_sha256": content_digest,
        "evidence_manifest_sha256": content_digest,
        "observed_at": "2026-09-01T00:01:00Z",
        "content_json": content,
    }


class FakeHttp:
    def __init__(self, responses: list[HttpResponse]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def request(
        self,
        *,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None = None,
    ) -> HttpResponse:
        self.calls.append({"method": method, "url": url, "headers": headers, "body": body})
        if not self.responses:
            raise AssertionError("unexpected HTTP request")
        return self.responses.pop(0)


class V2Http:
    def __init__(
        self,
        *,
        no_work: bool = False,
        claim_status: int = 200,
        begin_status: int = 200,
        lost_begin_acknowledgements: int = 0,
        completion_failures: int = 0,
        claim_content_json: str | None = None,
        lease_expires_at_utc: str = "2026-09-01T02:00:00Z",
    ) -> None:
        self.no_work = no_work
        self.claim_status = claim_status
        self.begin_status = begin_status
        self.lost_begin_acknowledgements = lost_begin_acknowledgements
        self.begin_committed = False
        self.completion_failures = completion_failures
        self.claim_content_json = claim_content_json
        self.lease_expires_at_utc = lease_expires_at_utc
        self.calls: list[dict[str, object]] = []
        self.previous_receipt_sha256 = "0" * 64

    def _accepted(self, value: dict[str, object]) -> HttpResponse:
        raw = canonical(value).encode("ascii")
        self.previous_receipt_sha256 = hashlib.sha256(raw).hexdigest()
        return HttpResponse(
            status=200,
            body=raw,
            headers={"x-alpaca-operator-receipt-sha256": self.previous_receipt_sha256},
        )

    def request(
        self,
        *,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None = None,
    ) -> HttpResponse:
        self.calls.append({"method": method, "url": url, "headers": headers, "body": body})
        if method != "POST" or body is None:
            raise AssertionError("v2 uses POST requests only")
        signature = hmac.new(SIGNING_KEY.encode("ascii"), body, hashlib.sha256).hexdigest()
        if headers.get("x-alpaca-operator-signature") != f"v1={signature}":
            raise AssertionError("v2 signature differs")
        request = json.loads(body)
        self.assert_common(request)
        if request["previous_receipt_sha256"] != self.previous_receipt_sha256:
            raise AssertionError("v2 receipt chain differs")
        request_sha256 = hashlib.sha256(body).hexdigest()
        if url == f"{SITE_ORIGIN}{HEARTBEAT_PATH}":
            assert request["schema_version"] == "alpaca-cloud-operator-heartbeat-v1"
            assert set(request) == {
                "audience",
                "authority",
                "configuration",
                "epoch",
                "expires_at_utc",
                "issued_at_utc",
                "issuer",
                "key_id",
                "nonce",
                "observed_at_utc",
                "previous_receipt_sha256",
                "runner_id",
                "runner_revision",
                "runtime",
                "schema_version",
                "sequence",
            }
            assert request["configuration"] == {
                "openai_api_key": True,
                "operator_relay_token": True,
                "operator_signing_key": True,
                "sites_bypass_token": True,
            }
            assert request["observed_at_utc"] == "2026-09-01T01:00:00Z"
            return self._accepted(
                {
                    "action": "heartbeat",
                    "configuration_status": "READY",
                    "heartbeat_sha256": "a" * 64,
                    "request_sha256": request_sha256,
                    "schema_version": "alpaca-cloud-operator-control-ack-v2",
                },
            )
        if url == f"{SITE_ORIGIN}{CLAIM_V2_PATH}":
            assert request["schema_version"] == "alpaca-cloud-operator-claim-request-v2"
            assert set(request) == {
                "audience",
                "epoch",
                "expires_at_utc",
                "issued_at_utc",
                "issuer",
                "key_id",
                "nonce",
                "previous_receipt_sha256",
                "requested_at_utc",
                "runner_id",
                "runtime",
                "schema_version",
                "sequence",
            }
            assert request["requested_at_utc"] == "2026-09-01T01:00:00Z"
            if self.no_work:
                return HttpResponse(
                    status=204,
                    body=b"",
                    headers={
                        "x-alpaca-operator-receipt-sha256": hashlib.sha256(b"").hexdigest()
                    },
                )
            if self.claim_status != 200:
                return HttpResponse(status=self.claim_status, body=b"")
            claim = claim_values()
            if self.claim_content_json is not None:
                claim["content_json"] = self.claim_content_json
                claim["input_sha256"] = digest(self.claim_content_json)
                claim["evidence_manifest_sha256"] = digest(self.claim_content_json)
            return self._accepted(
                {
                    "attempt_id": "attempt:1",
                    "attempt_no": 1,
                    "content_json": claim["content_json"],
                    "evidence_manifest_sha256": claim["evidence_manifest_sha256"],
                    "input_sha256": claim["input_sha256"],
                    "lease_expires_at_utc": self.lease_expires_at_utc,
                    "lease_token": "lease-token-1234567890",
                    "observed_at": claim["observed_at"],
                    "request_sha256": request_sha256,
                    "schema_version": "alpaca-cloud-operator-input-v2",
                    "work_key": claim["work_key"],
                },
            )
        if url == f"{SITE_ORIGIN}{BEGIN_V2_PATH}":
            assert request["schema_version"] == "alpaca-cloud-operator-begin-v2"
            assert set(request) == {
                "attempt_id",
                "attempt_no",
                "audience",
                "epoch",
                "expires_at_utc",
                "input_sha256",
                "issued_at_utc",
                "issuer",
                "key_id",
                "lease_token",
                "nonce",
                "previous_receipt_sha256",
                "runner_id",
                "runtime",
                "schema_version",
                "sequence",
                "started_at_utc",
                "work_key",
            }
            if self.lost_begin_acknowledgements:
                self.lost_begin_acknowledgements -= 1
                self.begin_committed = True
                raise RuntimeError("simulated lost begin acknowledgement")
            if self.begin_status != 200:
                return HttpResponse(status=self.begin_status, body=b"")
            return self._accepted(
                {
                    "action": "begin",
                    "attempt_id": request["attempt_id"],
                    "disposition": "already_fenced" if self.begin_committed else "fenced",
                    "provider_fenced": True,
                    "request_sha256": request_sha256,
                    "schema_version": "alpaca-cloud-operator-control-ack-v2",
                },
            )
        if url == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}":
            assert request["schema_version"] == "alpaca-cloud-operator-complete-v2"
            assert set(request) == {
                "attempt_id",
                "attempt_no",
                "audience",
                "epoch",
                "expires_at_utc",
                "input_sha256",
                "issued_at_utc",
                "issuer",
                "key_id",
                "lease_token",
                "nonce",
                "previous_receipt_sha256",
                "result",
                "result_sha256",
                "runner_id",
                "runtime",
                "schema_version",
                "sequence",
                "work_key",
            }
            if self.completion_failures:
                self.completion_failures -= 1
                return HttpResponse(status=503, body=b"")
            return self._accepted(
                {
                    "action": "complete",
                    "attempt_id": request["attempt_id"],
                    "disposition": "inserted",
                    "request_sha256": request_sha256,
                    "result_sha256": request["result_sha256"],
                    "schema_version": "alpaca-cloud-operator-control-ack-v2",
                },
            )
        raise AssertionError("unexpected v2 path")

    @staticmethod
    def assert_common(request: dict[str, object]) -> None:
        assert request["audience"] == "ALPACA_OPERATOR_DASHBOARD"
        assert request["issuer"] == "AAB4_CLOUD_OPERATOR"
        assert request["key_id"] == "aab4-operator-v1"
        assert request["runtime"] == "RENDER_BROKERLESS_OPERATOR"
        assert request["epoch"] == 1
        assert isinstance(request["sequence"], int)
        assert len(cast(str, request["nonce"])) == 32
        assert len(cast(str, request["previous_receipt_sha256"])) == 64


class FakeResponses:
    def __init__(self, response: object | None = None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.calls: list[dict[str, object]] = []

    def create(self, **kwargs: object) -> object:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        if self.response is None:
            raise AssertionError("missing provider response")
        return self.response


def provider_response(*, payload: object, usage: object = None) -> SimpleNamespace:
    return SimpleNamespace(
        status="completed",
        model=PINNED_MODEL,
        output_text=json.dumps(payload),
        output=[],
        error=None,
        incomplete_details=None,
        usage=usage if usage is not None else SimpleNamespace(input_tokens=80, output_tokens=20, total_tokens=100),
    )


def output_payload() -> dict[str, object]:
    evidence_digest = claim_values()["input_sha256"]
    return {
        "summary": "Terminal research result supports observation only.",
        "search_observations": [
            {
                "factor": "filter_composition",
                "direction": "NEUTRAL",
                "weight_bps": 0,
                "evidence_sha256s": [evidence_digest],
            }
        ],
    }


def v2_result(http: V2Http) -> dict[str, object]:
    call = next(
        call
        for call in reversed(http.calls)
        if call["url"] == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}"
    )
    request = json.loads(cast(bytes, call["body"]))
    return cast(dict[str, object], request["result"])


class CloudOperatorRunnerTests(unittest.TestCase):
    def test_urllib_transport_installs_redirect_rejecting_opener(self) -> None:
        opener = Mock()
        with patch(
            "ops.cloud_operator.run_once.build_opener",
            return_value=opener,
        ) as factory:
            transport = UrllibHttpTransport()

        factory.assert_called_once()
        self.assertIs(opener, transport._opener)
        handler = factory.call_args.args[0]
        for status in (301, 302, 303, 307, 308):
            with self.subTest(status=status):
                self.assertIsNone(
                    handler.redirect_request(None, None, status, "redirect", {}, "https://example.invalid")
                )

    def test_pairwise_duplicate_credentials_fail_before_http_or_provider(self) -> None:
        names = ("api_key", "relay_token", "bypass_token", "signing_key")
        for left_index, left in enumerate(names):
            for right in names[left_index + 1 :]:
                with self.subTest(left=left, right=right):
                    credentials = {
                        "api_key": "api-key",
                        "relay_token": "relay-token",
                        "bypass_token": "bypass-token",
                        "signing_key": SIGNING_KEY,
                    }
                    duplicate = (
                        SIGNING_KEY
                        if "signing_key" in (left, right)
                        else "duplicate-secret"
                    )
                    credentials[left] = credentials[right] = duplicate
                    http = FakeHttp([])
                    provider_constructions: list[str] = []

                    result = run_once(
                        api_key=credentials["api_key"],
                        relay_token=credentials["relay_token"],
                        bypass_token=credentials["bypass_token"],
                        signing_key=credentials["signing_key"],
                        http=http,
                        raw_responses_factory=lambda key: provider_constructions.append(key),
                    )

                    self.assertEqual(2, result)
                    self.assertEqual([], http.calls)
                    self.assertEqual([], provider_constructions)

    def test_weak_or_malformed_signing_key_fails_before_http_or_provider(self) -> None:
        invalid_keys = (
            "",
            "short",
            "A" * 42,
            "A" * 43,
            SIGNING_KEY + "=",
            ("A" * 42) + "!",
            "A" * 257,
        )
        for signing_key in invalid_keys:
            with self.subTest(length=len(signing_key)):
                http = FakeHttp([])
                provider_constructions: list[str] = []

                result = run_once(
                    api_key="test-key",
                    relay_token="test-token",
                    bypass_token="test-bypass",
                    signing_key=signing_key,
                    http=http,
                    raw_responses_factory=lambda key: provider_constructions.append(key),
                )

                self.assertEqual(2, result)
                self.assertEqual([], http.calls)
                self.assertEqual([], provider_constructions)

    def test_main_rejects_duplicate_credentials_before_http_construction(self) -> None:
        environment = {
            "OPENAI_API_KEY": "duplicate-secret",
            "AAB4_OPERATOR_RELAY_TOKEN": "duplicate-secret",
            "AAB4_SITES_BYPASS_TOKEN": "bypass-token",
            "AAB4_OPERATOR_SIGNING_KEY": SIGNING_KEY,
        }
        with (
            patch.dict(os.environ, environment, clear=True),
            patch("ops.cloud_operator.run_once.UrllibHttpTransport") as http_factory,
        ):
            result = main()

        self.assertEqual(2, result)
        http_factory.assert_not_called()

    def test_unsafe_claimed_content_never_reaches_provider_or_begin_fence(self) -> None:
        unsafe_inputs = (
            '{"headline":"safe","headline":"duplicate"}',
            '{"metric":NaN}',
            '{"apiKeys":"never-retain"}',
            '{"path":"C:\\\\Users\\\\operator\\\\private.json"}',
        )
        for content_json in unsafe_inputs:
            with self.subTest(kind=hashlib.sha256(content_json.encode()).hexdigest()[:8]):
                http = V2Http(claim_content_json=content_json)
                provider_constructions: list[str] = []

                result = run_once(
                    api_key="test-key",
                    relay_token="test-token",
                    bypass_token="test-bypass",
                    signing_key=SIGNING_KEY,
                    http=http,
                    raw_responses_factory=lambda key: provider_constructions.append(key),
                    now=lambda: "2026-09-01T01:00:00Z",
                )

                self.assertEqual(2, result)
                self.assertEqual([], provider_constructions)
                self.assertEqual(
                    [f"{SITE_ORIGIN}{HEARTBEAT_PATH}", f"{SITE_ORIGIN}{CLAIM_V2_PATH}"],
                    [call["url"] for call in http.calls],
                )

    def test_v2_claim_attempt_number_matches_site_ceiling(self) -> None:
        values = claim_values()
        claim = {
            "attempt_id": "attempt:100",
            "attempt_no": 100,
            "content_json": values["content_json"],
            "evidence_manifest_sha256": values["evidence_manifest_sha256"],
            "input_sha256": values["input_sha256"],
            "lease_expires_at_utc": "2026-09-01T02:00:00Z",
            "lease_token": "lease-token-1234567890",
            "observed_at": values["observed_at"],
            "request_sha256": "b" * 64,
            "schema_version": "alpaca-cloud-operator-input-v2",
            "work_key": values["work_key"],
        }

        self.assertEqual(100, _parse_v2_claim(canonical(claim).encode("ascii")).attempt_no)
        claim["attempt_no"] = 101
        with self.assertRaisesRegex(ValueError, "v2 input values differ"):
            _parse_v2_claim(canonical(claim).encode("ascii"))

    def test_v2_claim_accepts_real_site_shaped_cdt_and_cst_chicago_nights(
        self,
    ) -> None:
        cases = (
            (
                "2026-07-13",
                "2026-07-14T00:00:00Z",
                "2026-07-14T00:01:00Z",
                "2026-07-14T08:00:00Z",
            ),
            (
                "2026-12-14",
                "2026-12-15T01:00:00Z",
                "2026-12-15T01:01:00Z",
                "2026-12-15T09:00:00Z",
            ),
        )
        for night_date, scheduled, observed, window_end in cases:
            with self.subTest(night_date=night_date):
                canonical_work_key = f"nightly:{night_date}T00:00:00Z"
                actual_work_key = f"nightly:{scheduled}"
                content = canonical(
                    {
                        "headline": "Night work ended without eligible candidates.",
                        "schema_version": "alpaca-cloud-operator-input-document-v2",
                        "scheduled_for_utc": scheduled,
                        "work_key": canonical_work_key,
                        "nightly_scheduler": {
                            "night_date_chicago": night_date,
                            "scheduled_for_utc": scheduled,
                            "state": "COMPLETED",
                            "window_ends_at_utc": window_end,
                            "work_key": actual_work_key,
                        },
                        "research_outcome": {
                            "state": "NO_ELIGIBLE_CANDIDATES"
                        },
                    }
                )
                content_digest = digest(content)
                claim = {
                    "attempt_id": "attempt:1",
                    "attempt_no": 1,
                    "content_json": content,
                    "evidence_manifest_sha256": content_digest,
                    "input_sha256": content_digest,
                    "lease_expires_at_utc": scheduled[:11]
                    + ("02:00:00Z" if scheduled[11:13] == "00" else "03:00:00Z"),
                    "lease_token": "lease-token-1234567890",
                    "observed_at": observed,
                    "request_sha256": "b" * 64,
                    "schema_version": "alpaca-cloud-operator-input-v2",
                    "work_key": canonical_work_key,
                }
                parsed = _parse_v2_claim(canonical(claim).encode("ascii"))
                self.assertEqual(canonical_work_key, parsed.work_key)

    def test_v2_claim_rejects_cross_night_site_content_identities(self) -> None:
        values = claim_values()
        baseline_content = cast(
            dict[str, object], json.loads(cast(str, values["content_json"]))
        )
        mutations = (
            ("top-level work key", "work_key", "nightly:2026-09-01T00:00:00Z"),
            ("top-level schedule", "scheduled_for_utc", "2026-09-02T00:00:00Z"),
            ("embedded work key", "work_key", "nightly:2026-08-31T00:00:00Z"),
            ("embedded schedule", "scheduled_for_utc", "2026-09-02T00:00:00Z"),
            ("embedded window", "window_ends_at_utc", "2026-09-02T08:00:00Z"),
            ("embedded night date", "night_date_chicago", "2026-09-01"),
        )
        for label, field, replacement in mutations:
            with self.subTest(label=label):
                content = json.loads(canonical(baseline_content))
                if label.startswith("embedded"):
                    cast(dict[str, object], content["nightly_scheduler"])[field] = replacement
                else:
                    content[field] = replacement
                content_json = canonical(content)
                content_digest = digest(content_json)
                claim = {
                    "attempt_id": "attempt:1",
                    "attempt_no": 1,
                    "content_json": content_json,
                    "evidence_manifest_sha256": content_digest,
                    "input_sha256": content_digest,
                    "lease_expires_at_utc": "2026-09-01T02:00:00Z",
                    "lease_token": "lease-token-1234567890",
                    "observed_at": values["observed_at"],
                    "request_sha256": "b" * 64,
                    "schema_version": "alpaca-cloud-operator-input-v2",
                    "work_key": values["work_key"],
                }
                with self.assertRaises(ValueError):
                    _parse_v2_claim(canonical(claim).encode("ascii"))

    def test_v2_claim_rejects_noncanonical_unbound_or_out_of_window_timing(
        self,
    ) -> None:
        values = claim_values()
        baseline = {
            "attempt_id": "attempt:1",
            "attempt_no": 1,
            "content_json": values["content_json"],
            "evidence_manifest_sha256": values["evidence_manifest_sha256"],
            "input_sha256": values["input_sha256"],
            "lease_expires_at_utc": "2026-09-01T02:00:00Z",
            "lease_token": "lease-token-1234567890",
            "observed_at": values["observed_at"],
            "request_sha256": "b" * 64,
            "schema_version": "alpaca-cloud-operator-input-v2",
            "work_key": values["work_key"],
        }
        mutations = (
            {"work_key": "nightly:2026-09-01T00:00:00+00:00"},
            {"work_key": "nightly:2026-12-15T00:00:00Z"},
            {"work_key": "nightly:2026-09-06T00:00:00Z"},
            {"observed_at": "2026-09-01T08:00:01Z"},
            {"lease_expires_at_utc": "2026-09-01T08:00:01Z"},
        )
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                claim = {**baseline, **mutation}
                with self.assertRaises(ValueError):
                    _parse_v2_claim(canonical(claim).encode("ascii"))

        unbound_content = canonical(
            {
                "headline": "Night work ended without eligible candidates.",
                "nightly_scheduler": {
                    "night_date_chicago": "2026-08-31",
                    "scheduled_for_utc": "2026-08-29T00:00:00Z",
                    "state": "COMPLETED",
                    "window_ends_at_utc": "2026-09-01T08:00:00Z",
                    "work_key": "nightly:2026-09-01T00:00:00Z",
                },
                "research_outcome": {"state": "NO_ELIGIBLE_CANDIDATES"},
            }
        )
        unbound_digest = digest(unbound_content)
        unbound = {
            **baseline,
            "content_json": unbound_content,
            "input_sha256": unbound_digest,
            "evidence_manifest_sha256": unbound_digest,
        }
        with self.assertRaisesRegex(ValueError, "work key and status content differ"):
            _parse_v2_claim(canonical(unbound).encode("ascii"))

    def test_diskless_invocations_use_distinct_service_bound_chain_identities(self) -> None:
        suffixes = iter(("1" * 16, "2" * 16))
        runner_ids = [
            _invocation_runner_id(
                "srv-cloud-operator",
                suffix_factory=lambda: next(suffixes),
            )
            for _ in range(2)
        ]

        first_requests: list[dict[str, object]] = []
        for runner_id in runner_ids:
            http = V2Http(no_work=True)
            result = run_once(
                api_key="test-key",
                relay_token="test-token",
                bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
                http=http,
                runner_id=runner_id,
                raw_responses_factory=lambda _: (_ for _ in ()).throw(
                    AssertionError("no-work invocation constructed a provider")
                ),
                now=lambda: "2026-09-01T01:00:00Z",
                nonce_factory=lambda: "a" * 32,
            )
            self.assertEqual(0, result)
            first_requests.append(json.loads(cast(bytes, http.calls[0]["body"])))

        self.assertEqual(
            ["srv-cloud-operator:" + "1" * 16, "srv-cloud-operator:" + "2" * 16],
            runner_ids,
        )
        self.assertNotEqual(runner_ids[0], runner_ids[1])
        self.assertEqual(["0" * 64, "0" * 64], [row["previous_receipt_sha256"] for row in first_requests])
        self.assertEqual(runner_ids, [cast(str, row["runner_id"]) for row in first_requests])

        with self.assertRaises(ValueError):
            _invocation_runner_id("invalid/service")
        with self.assertRaises(ValueError):
            _invocation_runner_id("x" * 111)
        with self.assertRaises(ValueError):
            _invocation_runner_id("srv-cloud-operator", suffix_factory=lambda: "not-hex")

    def test_v2_heartbeat_claim_fence_provider_and_completion_are_signed(self) -> None:
        http = V2Http()
        provider = FakeResponses(provider_response(payload=output_payload()))
        nonces = iter(f"{index:032x}" for index in range(1, 10))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            runner_id="test-runner",
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
            nonce_factory=lambda: next(nonces),
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        self.assertEqual(
            [HEARTBEAT_PATH, CLAIM_V2_PATH, BEGIN_V2_PATH, COMPLETE_V2_PATH],
            [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls],
        )
        signed = [json.loads(cast(bytes, call["body"])) for call in http.calls]
        sequences = [cast(int, row["sequence"]) for row in signed]
        self.assertEqual(
            list(range(sequences[0], sequences[0] + len(sequences))),
            sequences,
        )
        self.assertEqual("0" * 64, signed[0]["previous_receipt_sha256"])
        for prior_call, current in zip(http.calls, signed[1:], strict=True):
            # The next request binds the exact preceding Site response body.
            prior_path = cast(str, prior_call["url"])
            if prior_path.endswith(HEARTBEAT_PATH):
                # Reconstruct the deterministic fake acknowledgement.
                request_body = cast(bytes, prior_call["body"])
                request_sha = hashlib.sha256(request_body).hexdigest()
                previous_body = canonical(
                    {
                        "action": "heartbeat",
                        "configuration_status": "READY",
                        "heartbeat_sha256": "a" * 64,
                        "request_sha256": request_sha,
                        "schema_version": "alpaca-cloud-operator-control-ack-v2",
                    }
                ).encode("ascii")
                self.assertEqual(
                    hashlib.sha256(previous_body).hexdigest(),
                    current["previous_receipt_sha256"],
                )
                break
        receipt = v2_result(http)
        self.assertEqual(
            {
                "attempt_id",
                "attempt_no",
                "authority",
                "evidence_manifest_sha256",
                "findings",
                "finished_at_utc",
                "input_sha256",
                "model_called",
                "model_id",
                "output_count",
                "reason_code",
                "run_id",
                "schema_version",
                "started_at_utc",
                "state",
                "usage",
                "validation_error_code",
                "work_key",
            },
            set(receipt),
        )
        self.assertEqual("alpaca-cloud-operator-run-v2", receipt["schema_version"])
        self.assertEqual("COMPLETED_WITH_OUTPUT", receipt["state"])
        self.assertEqual("attempt:1", receipt["attempt_id"])
        self.assertEqual(1, receipt["attempt_no"])
        self.assertIn("input_sha256", receipt)
        self.assertNotIn("input_status_sha256", receipt)
        self.assertIsNone(receipt["validation_error_code"])

    def test_v2_begin_without_exact_ack_never_calls_provider(self) -> None:
        http = V2Http(begin_status=409)
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        self.assertFalse(any(call["url"] == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}" for call in http.calls))

    def test_expired_lease_stops_before_provider_construction(self) -> None:
        http = V2Http(lease_expires_at_utc="2026-09-01T00:30:00Z")
        provider_constructions: list[str] = []

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda key: provider_constructions.append(key),
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider_constructions)
        self.assertEqual(
            [HEARTBEAT_PATH, CLAIM_V2_PATH],
            [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls],
        )

    def test_lease_is_rechecked_immediately_before_begin(self) -> None:
        http = V2Http()
        provider = FakeResponses(provider_response(payload=output_payload()))
        readings = iter(
            ["2026-09-01T01:00:00Z"] * 6
            + ["2026-09-01T02:00:00Z"]
        )

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: next(readings),
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        self.assertEqual(
            [HEARTBEAT_PATH, CLAIM_V2_PATH],
            [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls],
        )

    def test_lease_is_rechecked_immediately_before_provider_call(self) -> None:
        http = V2Http()
        provider = FakeResponses(provider_response(payload=output_payload()))
        readings = iter(
            ["2026-09-01T01:00:00Z"] * 7
            + ["2026-09-01T02:00:00Z"]
        )

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: next(readings),
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        self.assertEqual(
            [HEARTBEAT_PATH, CLAIM_V2_PATH, BEGIN_V2_PATH],
            [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls],
        )

    def test_v2_lost_begin_ack_stops_without_retry_or_provider_call(self) -> None:
        http = V2Http(lost_begin_acknowledgements=1)
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        begins = [
            call for call in http.calls if call["url"] == f"{SITE_ORIGIN}{BEGIN_V2_PATH}"
        ]
        self.assertEqual(1, len(begins))
        self.assertFalse(any(call["url"] == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}" for call in http.calls))

    def test_v2_already_fenced_ack_never_calls_provider(self) -> None:
        http = V2Http()
        http.begin_committed = True
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        begins = [
            call for call in http.calls if call["url"] == f"{SITE_ORIGIN}{BEGIN_V2_PATH}"
        ]
        self.assertEqual(1, len(begins))
        self.assertFalse(any(call["url"] == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}" for call in http.calls))

    def test_v2_completion_retries_identical_bytes_without_recalling_provider(self) -> None:
        http = V2Http(completion_failures=2)
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        completions = [
            call for call in http.calls if call["url"] == f"{SITE_ORIGIN}{COMPLETE_V2_PATH}"
        ]
        self.assertEqual(3, len(completions))
        self.assertEqual(1, len({cast(bytes, call["body"]) for call in completions}))
        self.assertEqual(
            1,
            len(
                {
                    cast(Mapping[str, str], call["headers"])["x-alpaca-operator-signature"]
                    for call in completions
                }
            ),
        )

    def test_v2_no_work_has_no_provider_call(self) -> None:
        http = V2Http(no_work=True)
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual([], provider.calls)
        self.assertEqual([HEARTBEAT_PATH, CLAIM_V2_PATH], [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls])

    def test_v2_auth_failure_does_not_downgrade_to_v1(self) -> None:
        http = FakeHttp([HttpResponse(status=401, body=b"")])
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(2, result)
        self.assertEqual([], provider.calls)
        self.assertEqual([f"{SITE_ORIGIN}{HEARTBEAT_PATH}"], [call["url"] for call in http.calls])

    def test_v2_missing_heartbeat_never_downgrades_or_constructs_provider(self) -> None:
        for status in (404, 405):
            with self.subTest(status=status):
                http = FakeHttp([HttpResponse(status=status, body=b"")])
                provider_constructions: list[str] = []

                result = run_once(
                    api_key="test-key",
                    relay_token="test-token",
                    bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
                    http=http,
                    raw_responses_factory=lambda key: provider_constructions.append(key),
                    now=lambda: "2026-09-01T01:00:00Z",
                )

                self.assertEqual(2, result)
                self.assertEqual([], provider_constructions)
                self.assertEqual(
                    [f"{SITE_ORIGIN}{HEARTBEAT_PATH}"],
                    [call["url"] for call in http.calls],
                )

    def test_v2_missing_claim_never_downgrades_or_constructs_provider(self) -> None:
        for status in (404, 405):
            with self.subTest(status=status):
                http = V2Http(claim_status=status)
                provider_constructions: list[str] = []

                result = run_once(
                    api_key="test-key",
                    relay_token="test-token",
                    bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
                    http=http,
                    raw_responses_factory=lambda key: provider_constructions.append(key),
                    now=lambda: "2026-09-01T01:00:00Z",
                )

                self.assertEqual(2, result)
                self.assertEqual([], provider_constructions)
                self.assertEqual(
                    [HEARTBEAT_PATH, CLAIM_V2_PATH],
                    [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls],
                )

    def test_v2_rejected_output_records_only_sanitized_reason(self) -> None:
        http = V2Http()
        provider = FakeResponses(provider_response(payload={"summary": "missing observations"}))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        receipt = v2_result(http)
        self.assertEqual("OUTPUT_REJECTED", receipt["state"])
        self.assertEqual("PROVIDER_OUTPUT_SCHEMA_INVALID", receipt["validation_error_code"])
        rendered = canonical(receipt)
        self.assertNotIn("missing observations", rendered)

    def test_v2_sensitive_output_is_rejected_once_without_entering_receipt(self) -> None:
        for private_output in (
            "databasePasswords=q",
            r"C:\Users\operator\runtime.json",
            r"\\server\share\runtime.json",
            "/var/lib/aab4/autonomy.sqlite3",
            "cwd:/home/operator/secret",
            "/dev/null",
            "file:///tmp/operator-result.json",
        ):
            with self.subTest(private_output=private_output):
                http = V2Http()
                payload = output_payload()
                payload["summary"] = private_output
                provider = FakeResponses(provider_response(payload=payload))

                result = run_once(
                    api_key="test-key",
                    relay_token="test-token",
                    bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
                    http=http,
                    raw_responses_factory=lambda _: provider,
                    now=lambda: "2026-09-01T01:00:00Z",
                )

                self.assertEqual(0, result)
                self.assertEqual(1, len(provider.calls))
                receipt = v2_result(http)
                self.assertEqual("OUTPUT_REJECTED", receipt["state"])
                self.assertEqual("PROVIDER_OUTPUT_REJECTED", receipt["reason_code"])
                self.assertEqual(
                    "PROVIDER_OUTPUT_SENSITIVE_CONTENT",
                    receipt["validation_error_code"],
                )
                self.assertEqual([], receipt["findings"])
                self.assertNotIn(private_output, canonical(receipt))

    def test_v2_pre_call_failure_completes_without_provider_fence(self) -> None:
        http = V2Http()

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: (_ for _ in ()).throw(ValueError("private")),
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        paths = [cast(str, call["url"]).removeprefix(SITE_ORIGIN) for call in http.calls]
        self.assertEqual([HEARTBEAT_PATH, CLAIM_V2_PATH, COMPLETE_V2_PATH], paths)
        receipt = v2_result(http)
        self.assertEqual("FAILED_SAFE", receipt["state"])
        self.assertFalse(receipt["model_called"])
        self.assertEqual("LOCAL_INPUT_VALIDATION_FAILED", receipt["validation_error_code"])
        self.assertNotIn("private", canonical(receipt))

    def test_v2_provider_timeout_is_charge_uncertain_and_never_recalled(self) -> None:
        http = V2Http()
        provider = FakeResponses(error=TimeoutError("private provider detail"))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            signing_key=SIGNING_KEY,
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        receipt = v2_result(http)
        self.assertEqual("CHARGE_UNCERTAIN", receipt["state"])
        self.assertEqual("PROVIDER_OUTCOME_UNCERTAIN", receipt["reason_code"])
        self.assertIsNone(receipt["validation_error_code"])
        self.assertNotIn("private provider detail", canonical(receipt))

    def test_runner_has_no_broker_or_deployment_client_imports(self) -> None:
        source = Path(__file__).parents[1] / "ops" / "cloud_operator" / "run_once.py"
        text = source.read_text(encoding="utf-8")
        for forbidden in (
            "alpaca_bot.",
            "TradingClient",
            "StockHistoricalDataClient",
            "APCA_API",
            "RENDER_API",
            "GITHUB_TOKEN",
        ):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, text)


if __name__ == "__main__":
    unittest.main()
