from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

from alpaca_bot.brain_operator import BrainOperatorSync, validate_attribution_report
from tools.openai_cloud_operator import (
    CloudOperatorError,
    MAX_OUTPUT_TOKENS,
    OpenAICloudOperator,
    PINNED_API_BASE_URL,
    PINNED_MODEL,
    SDKResponsesTransport,
    SDK_TIMEOUT_SECONDS,
)


class FakeResponsesTransport:
    def __init__(self, response: object | None = None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.calls: list[dict[str, object]] = []

    def create(self, **kwargs: object) -> object:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        if self.response is None:
            raise AssertionError("fake response was not configured")
        return self.response


def _response(payload: dict[str, object], **overrides: object) -> SimpleNamespace:
    values: dict[str, object] = {
        "status": "completed",
        "model": PINNED_MODEL,
        "output_text": json.dumps(payload, sort_keys=True),
        "output": [],
        "error": None,
        "incomplete_details": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _evidence() -> tuple[dict[str, bytes], str]:
    raw = b'{"classification":"NO_TRADE","reason":"fixture gate rejected"}\n'
    digest = hashlib.sha256(raw).hexdigest()
    return {digest: raw}, digest


def _payload(digest: str) -> dict[str, object]:
    return {
        "summary": "Repeated fixture rejection supports bounded filter exploration.",
        "search_observations": [
            {
                "factor": "filter_composition",
                "direction": "INCREASE_EXPLORATION",
                "weight_bps": 500,
                "evidence_sha256s": [digest],
            }
        ],
    }


def _generate(operator: OpenAICloudOperator, evidence: dict[str, bytes]) -> dict[str, object]:
    return operator.generate(
        report_scope="CAMPAIGN",
        subject_id="campaign-2026-09-01",
        created_at_utc="2026-09-01T18:00:00Z",
        evidence_by_sha256=evidence,
    )


class OpenAICloudOperatorTests(unittest.TestCase):
    def test_sdk_transport_is_explicit_key_zero_retry_and_no_redirects(self) -> None:
        responses = Mock()
        responses.create.return_value = object()
        client = SimpleNamespace(responses=responses)
        http_client = object()
        with (
            patch(
                "tools.openai_cloud_operator.DefaultHttpxClient",
                return_value=http_client,
            ) as http_factory,
            patch("tools.openai_cloud_operator.OpenAI", return_value=client) as factory,
        ):
            transport = SDKResponsesTransport(api_key="test-only-key")
            result = transport.create(model="test-model")

        http_factory.assert_called_once_with(follow_redirects=False)
        factory.assert_called_once_with(
            api_key="test-only-key",
            base_url=PINNED_API_BASE_URL,
            timeout=SDK_TIMEOUT_SECONDS,
            max_retries=0,
            http_client=http_client,
        )
        responses.create.assert_called_once_with(model="test-model")
        self.assertIs(result, responses.create.return_value)

    def test_sdk_transport_ignores_hostile_openai_base_url_environment(self) -> None:
        client = SimpleNamespace(responses=Mock())
        http_client = object()
        with (
            patch.dict(
                os.environ,
                {"OPENAI_BASE_URL": "https://attacker.invalid/v1"},
                clear=False,
            ),
            patch(
                "tools.openai_cloud_operator.DefaultHttpxClient",
                return_value=http_client,
            ),
            patch("tools.openai_cloud_operator.OpenAI", return_value=client) as factory,
        ):
            SDKResponsesTransport(api_key="test-only-key")

        factory.assert_called_once_with(
            api_key="test-only-key",
            base_url="https://api.openai.com/v1",
            timeout=SDK_TIMEOUT_SECONDS,
            max_retries=0,
            http_client=http_client,
        )

    def test_request_is_one_shot_pinned_tool_free_and_non_persistent(self) -> None:
        evidence, digest = _evidence()
        transport = FakeResponsesTransport(_response(_payload(digest)))
        _generate(OpenAICloudOperator(transport), evidence)

        self.assertEqual(1, len(transport.calls))
        request = transport.calls[0]
        self.assertEqual(PINNED_MODEL, request["model"])
        self.assertEqual(False, request["store"])
        self.assertEqual([], request["tools"])
        self.assertEqual("none", request["tool_choice"])
        self.assertEqual("default", request["service_tier"])
        self.assertEqual("disabled", request["truncation"])
        self.assertEqual({"effort": "low"}, request["reasoning"])
        self.assertEqual(MAX_OUTPUT_TOKENS, request["max_output_tokens"])
        self.assertNotIn("conversation", request)
        self.assertNotIn("previous_response_id", request)
        text = request["text"]
        self.assertIsInstance(text, dict)
        response_format = text["format"]  # type: ignore[index]
        self.assertTrue(response_format["strict"])
        schema = response_format["schema"]
        self.assertFalse(schema["additionalProperties"])
        summary_schema = schema["properties"]["summary"]
        self.assertEqual(1, summary_schema["minLength"])
        self.assertEqual(512, summary_schema["maxLength"])
        observations_schema = schema["properties"]["search_observations"]
        self.assertEqual(5, observations_schema["maxItems"])
        properties = observations_schema["items"]["properties"]
        self.assertEqual(0, properties["weight_bps"]["minimum"])
        self.assertEqual(5_000, properties["weight_bps"]["maximum"])
        evidence_schema = properties["evidence_sha256s"]
        self.assertEqual(1, evidence_schema["minItems"])
        self.assertTrue(evidence_schema["uniqueItems"])
        self.assertEqual([digest], evidence_schema["items"]["enum"])

    def test_report_identity_authority_integrity_and_sync_are_local(self) -> None:
        evidence, digest = _evidence()
        report = _generate(
            OpenAICloudOperator(FakeResponsesTransport(_response(_payload(digest)))),
            evidence,
        )
        self.assertEqual("brain-attribution-report-v1", report["schema_version"])
        self.assertEqual("campaign-2026-09-01", report["subject_id"])
        self.assertEqual([digest], report["source_evidence_sha256s"])
        self.assertEqual("NONE", report["authority"]["paper_order_authority"])  # type: ignore[index]
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            report["authority"]["live_money_authority"],  # type: ignore[index]
        )
        validate_attribution_report(report)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "report.json"
            source.write_text(
                json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n",
                encoding="ascii",
                newline="\n",
            )
            synced = BrainOperatorSync(root / "runtime").sync(
                attribution_reports=(source,)
            )
            self.assertEqual("SYNCED_DATA_ONLY", synced["status"])
            self.assertEqual(1, len(synced["attribution_report_paths"]))  # type: ignore[arg-type]
            self.assertEqual(0, synced["network_calls"])
            self.assertEqual(0, synced["orders_submitted"])

    def test_refusal_incomplete_wrong_model_and_extra_keys_fail_closed(self) -> None:
        evidence, digest = _evidence()
        cases = {
            "refusal": _response(
                _payload(digest),
                output=[
                    SimpleNamespace(
                        type="message",
                        content=[SimpleNamespace(type="refusal", refusal="cannot comply")],
                    )
                ],
            ),
            "incomplete": _response(
                _payload(digest),
                status="incomplete",
                incomplete_details={"reason": "max_output_tokens"},
            ),
            "wrong-model": _response(_payload(digest), model="gpt-5.6-terra-latest"),
            "extra-key": _response({**_payload(digest), "authority": {"paper": True}}),
        }
        for name, response in cases.items():
            with self.subTest(name=name):
                transport = FakeResponsesTransport(response)
                with self.assertRaises(CloudOperatorError):
                    _generate(OpenAICloudOperator(transport), evidence)
                self.assertEqual(1, len(transport.calls))

    def test_bad_observation_lineage_fails_local_validation(self) -> None:
        evidence, digest = _evidence()
        payload = _payload(digest)
        payload["search_observations"][0]["evidence_sha256s"] = ["f" * 64]  # type: ignore[index]
        transport = FakeResponsesTransport(_response(payload))
        with self.assertRaisesRegex(CloudOperatorError, "local validation"):
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual(1, len(transport.calls))

    def test_credential_shaped_provider_output_is_sanitized_and_never_retried(
        self,
    ) -> None:
        evidence, digest = _evidence()
        synthetic_openai_project_key = "sk-" + "proj-" + ("A" * 64)
        unsafe_summaries = (
            "apiKeys=x",
            "account[id]=ABC123",
            'account["id"]=ABC123',
            "account['id']=ABC123",
            "broker[order][id]=BO123",
            'broker["order"]["id"]=BO123',
            "client[order][uuid]=CO123",
            "client['order']['uuid']=CO123",
            "order[id]=O123",
            "account/id=ABC123",
            "apiKey sk-test",
            "clientSecret x",
            "password x",
            "relayToken x",
            "accountId ABC123",
            "brokerOrderId BO123",
            "clientOrderId CO123",
            "orderId O123",
            "Bearer\nx",
            "Account ID\nABC123",
            "apiKey\nsk-test",
            "clientSecrets='tiny'",
            "passwords=q",
            "relayTokens=abc",
            "databasePasswords=z",
            "accountId=x",
            "broker.UUID=x",
            "client-order-ids=x",
            "order_uuid=x",
            "providerApiKeyId=x",
            "--acct-id x",
            "Authorization: Bearer x",
            "prefix Bearer x suffix",
            "postgres://" + "user:p@example.test/db",
            "-----BEGIN " + "PRIVATE KEY-----",
            "Account ID ABC123",
            "Account ID ABC",
            "Account ID is ABC123",
            "Broker order identifier BO123",
            "Broker order ID 2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c",
            "Client order ID aab4-run-123",
            "Order UUID <2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c>",
            r"C:\Users\operator\runtime.json",
            r"\\server\share\runtime.json",
            "/var/lib/aab4/autonomy.sqlite3",
            "/custom/runtime/operator.json",
            "cwd:/home/operator/secret",
            "path:/custom/secret",
            "cwd://server/share/x",
            "path:\\\\server\\share\\x",
            "/dev/null",
            "../private/runtime.json",
            "file:///tmp/operator-result.json",
            "api&lowbar;key&equals;x",
            "api&#95;key&#61;x",
            "ａｐｉＫｅｙ＝ｘ",
            "api%25254Bey%252549d=x",
            r'\u0061ccountId=x',
            r'\"orderId\":\"x\"',
            "provider accepted output " + synthetic_openai_project_key,
        )
        for unsafe_summary in unsafe_summaries:
            with self.subTest(unsafe_summary=unsafe_summary):
                payload = _payload(digest)
                payload["summary"] = unsafe_summary
                transport = FakeResponsesTransport(_response(payload))
                with self.assertRaises(CloudOperatorError) as raised:
                    _generate(OpenAICloudOperator(transport), evidence)
                self.assertEqual(1, len(transport.calls))
                self.assertEqual(
                    "PROVIDER_OUTPUT_SENSITIVE_CONTENT",
                    raised.exception.reason_code,
                )
                self.assertNotIn(unsafe_summary, str(raised.exception))
                self.assertIsNone(raised.exception.__cause__)
                self.assertIsNone(raised.exception.__context__)

        payload = _payload(digest)
        payload["apiKeys"] = "x"
        transport = FakeResponsesTransport(_response(payload))
        with self.assertRaises(CloudOperatorError) as raised:
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual("PROVIDER_OUTPUT_SENSITIVE_CONTENT", raised.exception.reason_code)
        self.assertEqual(1, len(transport.calls))

        payload = _payload(digest)
        payload["account"] = {"id": "hidden"}
        transport = FakeResponsesTransport(_response(payload))
        with self.assertRaises(CloudOperatorError) as raised:
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual("PROVIDER_OUTPUT_SENSITIVE_CONTENT", raised.exception.reason_code)
        self.assertEqual(1, len(transport.calls))

    def test_safe_security_prose_is_not_rejected_by_substring_matching(self) -> None:
        evidence, digest = _evidence()
        payload = _payload(digest)
        payload["summary"] = (
            "Passwordless research in alpaca_bot/sites_relay.py and /api/operator "
            "remains ordinary safe output."
        )
        transport = FakeResponsesTransport(_response(payload))
        report = _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual(payload["summary"], report["summary"])
        self.assertEqual(1, len(transport.calls))

    def test_invalid_json_does_not_survive_in_exception_context(self) -> None:
        evidence, _ = _evidence()
        private_output = '{"summary":"apiKeys=x"'
        transport = FakeResponsesTransport(
            _response({}, output_text=private_output)
        )
        with self.assertRaises(CloudOperatorError) as raised:
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual("PROVIDER_OUTPUT_JSON_INVALID", raised.exception.reason_code)
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)
        self.assertNotIn(private_output, repr(raised.exception))
        self.assertEqual(1, len(transport.calls))

    def test_duplicate_key_output_does_not_hide_or_retain_sensitive_content(self) -> None:
        evidence, _ = _evidence()
        private_output = (
            '{"summary":"safe","summary":"accountId=never-retain",'
            '"search_observations":[]}'
        )
        transport = FakeResponsesTransport(
            _response({}, output_text=private_output)
        )
        with self.assertRaises(CloudOperatorError) as raised:
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual("PROVIDER_OUTPUT_JSON_INVALID", raised.exception.reason_code)
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)
        self.assertNotIn("never-retain", repr(raised.exception))
        self.assertEqual(1, len(transport.calls))

    def test_invalid_local_hash_never_calls_transport(self) -> None:
        raw = b"{}\n"
        transport = FakeResponsesTransport(_response({}))
        with self.assertRaisesRegex(CloudOperatorError, "content hash"):
            _generate(OpenAICloudOperator(transport), {"0" * 64: raw})
        self.assertEqual([], transport.calls)

    def test_unsafe_local_evidence_never_calls_or_retains_input(self) -> None:
        synthetic_openai_project_key = "sk-" + "proj-" + ("Z" * 64)
        nested_credential_evidence = json.dumps(
            {"evidence": {"provider": {"summary": synthetic_openai_project_key}}},
            sort_keys=True,
        ).encode("utf-8")
        unsafe_inputs = (
            b'{"headline":"safe","headline":"duplicate"}',
            b'{"metric":NaN}',
            b'{"apiKeys":"never-retain"}',
            nested_credential_evidence,
        )
        for raw in unsafe_inputs:
            with self.subTest(digest=hashlib.sha256(raw).hexdigest()[:8]):
                transport = FakeResponsesTransport(_response({}))
                evidence = {hashlib.sha256(raw).hexdigest(): raw}

                with self.assertRaises(CloudOperatorError) as raised:
                    _generate(OpenAICloudOperator(transport), evidence)

                self.assertEqual(
                    "LOCAL_INPUT_VALIDATION_FAILED",
                    raised.exception.reason_code,
                )
                self.assertEqual([], transport.calls)
                self.assertNotIn("never-retain", repr(raised.exception))
                self.assertIsNone(raised.exception.__cause__)
                self.assertIsNone(raised.exception.__context__)

    def test_transport_error_is_not_retried(self) -> None:
        evidence, _ = _evidence()
        private_error = "raw provider body apiKeys=never-retain"
        transport = FakeResponsesTransport(error=TimeoutError(private_error))
        with self.assertRaisesRegex(CloudOperatorError, "request failed") as raised:
            _generate(OpenAICloudOperator(transport), evidence)
        self.assertEqual(1, len(transport.calls))
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)
        self.assertNotIn(private_error, repr(raised.exception))


if __name__ == "__main__":
    unittest.main()
