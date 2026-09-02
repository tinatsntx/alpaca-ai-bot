from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Mapping, cast
import unittest

from ops.cloud_operator.run_once import (
    CLAIM_PATH,
    RELAY_PATH,
    SITE_ORIGIN,
    HttpResponse,
    run_once,
)
from tools.openai_cloud_operator import PINNED_MODEL


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def claim_body() -> bytes:
    content = canonical(
        {
            "headline": "Night work ended without eligible candidates.",
            "nightly_scheduler": {"scheduled_for_utc": "2026-09-01T00:00:00Z", "state": "COMPLETED"},
            "research_outcome": {"state": "NO_ELIGIBLE_CANDIDATES"},
        }
    )
    content_digest = digest(content)
    return canonical(
        {
            "schema_version": "alpaca-cloud-operator-input-v1",
            "work_key": "nightly:2026-09-01T00:00:00Z",
            "input_status_sha256": content_digest,
            "evidence_manifest_sha256": content_digest,
            "observed_at": "2026-09-01T00:01:00Z",
            "content_json": content,
        }
    ).encode("ascii")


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
    evidence_digest = json.loads(claim_body())["input_status_sha256"]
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


def post_envelope(http: FakeHttp) -> dict[str, object]:
    raw = cast(bytes, http.calls[1]["body"])
    value = json.loads(raw)
    assert isinstance(value, dict)
    return cast(dict[str, object], value)


def post_receipt(http: FakeHttp) -> dict[str, object]:
    value = json.loads(cast(str, post_envelope(http)["content_json"]))
    assert isinstance(value, dict)
    return cast(dict[str, object], value)


class CloudOperatorRunnerTests(unittest.TestCase):
    def test_no_claim_makes_no_provider_call_or_relay(self) -> None:
        http = FakeHttp([HttpResponse(status=204, body=b"")])
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(http.calls))
        self.assertEqual([], provider.calls)
        self.assertEqual(f"{SITE_ORIGIN}{CLAIM_PATH}", http.calls[0]["url"])
        claim_headers = cast(Mapping[str, str], http.calls[0]["headers"])
        self.assertEqual(
            "Bearer test-bypass", claim_headers["OAI-Sites-Authorization"]
        )

    def test_success_claims_once_calls_provider_once_and_relays_canonical_receipt(self) -> None:
        http = FakeHttp([
            HttpResponse(status=200, body=claim_body()),
            HttpResponse(status=201, body=b'{"disposition":"inserted"}'),
        ])
        provider = FakeResponses(provider_response(payload=output_payload()))

        result = run_once(
            api_key="test-key",
            relay_token="test-token",
            bypass_token="test-bypass",
            http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        self.assertEqual(["GET", "POST"], [call["method"] for call in http.calls])
        self.assertEqual(f"{SITE_ORIGIN}{RELAY_PATH}", http.calls[1]["url"])
        headers = cast(Mapping[str, str], http.calls[1]["headers"])
        self.assertEqual("Bearer test-bypass", headers["OAI-Sites-Authorization"])
        self.assertEqual("test-token", headers["x-alpaca-operator-token"])
        request = provider.calls[0]
        self.assertEqual(PINNED_MODEL, request["model"])
        self.assertEqual([], request["tools"])
        self.assertEqual(False, request["store"])

        envelope = post_envelope(http)
        self.assertEqual("alpaca-sites-relay-v1", envelope["schema_version"])
        self.assertEqual("operator_run", envelope["kind"])
        content_json = cast(str, envelope["content_json"])
        self.assertEqual(digest(content_json), envelope["content_sha256"])
        self.assertEqual(canonical(json.loads(content_json)), content_json)
        receipt = post_receipt(http)
        self.assertEqual("COMPLETED_WITH_OUTPUT", receipt["state"])
        self.assertTrue(receipt["model_called"])
        self.assertEqual(PINNED_MODEL, receipt["model_id"])
        self.assertEqual({"input_tokens": 80, "output_tokens": 20, "total_tokens": 100}, receipt["usage"])
        self.assertEqual(1, receipt["output_count"])
        authority = cast(Mapping[str, object], receipt["authority"])
        self.assertEqual(0, authority["orders_submitted"])
        self.assertEqual(0, authority["broker_clients_constructed"])
        self.assertEqual("NONE", authority["paper_order_authority"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_authority"])

    def test_invalid_definite_provider_output_posts_output_rejected_without_retry(self) -> None:
        http = FakeHttp([
            HttpResponse(status=200, body=claim_body()),
            HttpResponse(status=201, body=b""),
        ])
        provider = FakeResponses(provider_response(payload={"summary": "missing observations"}))

        result = run_once(
            api_key="test-key", relay_token="test-token",
            bypass_token="test-bypass", http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        receipt = post_receipt(http)
        self.assertEqual("OUTPUT_REJECTED", receipt["state"])
        self.assertTrue(receipt["model_called"])
        self.assertEqual([], receipt["findings"])
        self.assertEqual({"input_tokens": 80, "output_tokens": 20, "total_tokens": 100}, receipt["usage"])

    def test_valid_empty_attribution_posts_completed_no_output(self) -> None:
        http = FakeHttp([
            HttpResponse(status=200, body=claim_body()),
            HttpResponse(status=201, body=b""),
        ])
        provider = FakeResponses(
            provider_response(
                payload={
                    "summary": "The available terminal result supports no search-prior adjustment.",
                    "search_observations": [],
                }
            )
        )

        result = run_once(
            api_key="test-key", relay_token="test-token",
            bypass_token="test-bypass", http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        receipt = post_receipt(http)
        self.assertEqual("COMPLETED_NO_OUTPUT", receipt["state"])
        self.assertTrue(receipt["model_called"])
        self.assertEqual(0, receipt["output_count"])
        self.assertEqual([], receipt["findings"])

    def test_ambiguous_provider_failure_posts_charge_uncertain_without_retry(self) -> None:
        http = FakeHttp([
            HttpResponse(status=200, body=claim_body()),
            HttpResponse(status=201, body=b""),
        ])
        provider = FakeResponses(error=TimeoutError("simulated provider timeout"))

        result = run_once(
            api_key="test-key", relay_token="test-token",
            bypass_token="test-bypass", http=http,
            raw_responses_factory=lambda _: provider,
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        self.assertEqual(1, len(provider.calls))
        receipt = post_receipt(http)
        self.assertEqual("CHARGE_UNCERTAIN", receipt["state"])
        self.assertTrue(receipt["model_called"])
        self.assertIsNone(receipt["usage"])
        self.assertEqual([], receipt["findings"])

    def test_pre_call_factory_failure_posts_failed_safe_without_provider_call(self) -> None:
        http = FakeHttp([
            HttpResponse(status=200, body=claim_body()),
            HttpResponse(status=201, body=b""),
        ])

        result = run_once(
            api_key="test-key", relay_token="test-token",
            bypass_token="test-bypass", http=http,
            raw_responses_factory=lambda _: (_ for _ in ()).throw(ValueError("bad key")),
            now=lambda: "2026-09-01T01:00:00Z",
        )

        self.assertEqual(0, result)
        receipt = post_receipt(http)
        self.assertEqual("FAILED_SAFE", receipt["state"])
        self.assertFalse(receipt["model_called"])
        self.assertIsNone(receipt["model_id"])
        self.assertIsNone(receipt["usage"])
        self.assertEqual([], receipt["findings"])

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
