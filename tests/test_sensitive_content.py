from __future__ import annotations

import unittest
from urllib.parse import quote

from alpaca_bot.sensitive_content import (
    StrictJsonError,
    contains_sensitive_content,
    contains_sensitive_string,
    is_sensitive_key,
    parse_strict_json,
)


class SensitiveContentTests(unittest.TestCase):
    def test_key_aliases_cover_identifiers_separators_camel_and_compact_prefixes(
        self,
    ) -> None:
        unsafe = (
            "apiKeys",
            "client.secrets",
            "database-passwords",
            "signing_key",
            "paperAccountId",
            "paperAccountIdentifier",
            "account.UUIDs",
            "account-number",
            "acct_id",
            "observedBrokerUuid",
            "observedBrokerIdentifiers",
            "broker-order-ids",
            "clientOrderUUIDs",
            "clientOrderIdentifier",
            "order_id",
            "orderIdentifiers",
            "orderUUIDs",
            "providerApiKeyId",
            "APCAAPIKEYIDS",
        )
        for key in unsafe:
            with self.subTest(key=key):
                self.assertTrue(is_sensitive_key(key))

        for safe in (
            "input_tokens",
            "outputTokens",
            "total.tokens",
            "orders_submitted",
            "identifier",
            "source_evidence_sha256s",
            "passwordless_research",
            "tokenization_outcome",
        ):
            with self.subTest(safe=safe):
                self.assertFalse(is_sensitive_key(safe))

    def test_strings_cover_assignments_cli_bearer_uri_private_key_and_decoding(
        self,
    ) -> None:
        unsafe = (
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
            '"clientOrderIds":"x"',
            "--account.uuid=x",
            "--broker-order-id value",
            "prefix Bearer x suffix",
            "https://" + "user:pass@example.test/path",
            "-----BEGIN ENCRYPTED PRIVATE KEY-----",
            "Account ID ABC123",
            "Account ID ABC",
            "Account identifier ABC123",
            "Account identity ABC123",
            "Broker identifier BRK123",
            "Broker order ID 2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c",
            "Broker order identifier BO123",
            "Client order ID aab4-run-123",
            "Client order identifier CO123",
            "Order UUID <2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c>",
            "Order identifier O123",
            "Account ID - ABC123",
            "Account ID is ABC123",
            r"C:\Users\operator\runtime.json",
            "D:/ProgramData/alpaca/runtime.json",
            r"\\server\share\runtime.json",
            "//server/share/runtime.json",
            "/var/lib/aab4/autonomy.sqlite3",
            "/home/operator/.config/aab4",
            "/app/runtime/operator.json",
            "/custom/secret/runtime.json",
            "/data/private/runtime.json",
            "/code/repo/runtime.json",
            "cwd:/home/operator/secret",
            "path:/custom/secret",
            "source:/app/runtime/x",
            "root:/var/lib/x",
            "cwd://server/share/x",
            "path://server/share/x",
            "root:\\\\server\\share\\x",
            "source:\\\\\\server\\share\\x",
            "/dev/null",
            "../private/runtime.json",
            r"..\private\runtime.json",
            "file:///tmp/operator-result.json",
            "api&lowbar;key&equals;x",
            "api&#95;key&#61;x",
            r"api\x4bey=x",
            "ａｐｉＫｅｙ＝ｘ",
            "api%25254Bey%252549d=x",
            r'\u0061piKeyId=x',
            r'\"orderId\":\"x\"',
            r'%255C%2522acct_id%255C%2522%253A%255C%2522x%255C%2522',
        )
        for value in unsafe:
            with self.subTest(value=value):
                self.assertTrue(contains_sensitive_string(value))

        for safe in (
            "Passwordless research improved tokenization outcomes.",
            "Account ID",
            "Broker order ID unavailable",
            "Account identifier unknown",
            "Account ID is redacted",
            "alpaca_bot/sites_relay.py",
            "app/api/operator/complete/route.ts",
            "/api/operator/claim",
            "https://example.test/public/path",
            "orders_submitted=0",
            "id=public-label",
            "source_evidence_sha256s: []",
        ):
            with self.subTest(safe=safe):
                self.assertFalse(contains_sensitive_string(safe))

    def test_recursive_boundary_rejects_cycles_nonfinite_and_unsupported_objects(
        self,
    ) -> None:
        self.assertTrue(contains_sensitive_content({"nested": {"accountId": "x"}}))
        self.assertTrue(contains_sensitive_content({"api&#95;key": "x"}))
        self.assertTrue(contains_sensitive_content({"ａｐｉＫｅｙ": "x"}))
        for unsafe_key in (
            r"C:\Users\operator\runtime.json",
            "/home/operator/runtime.json",
            "file:///etc/passwd",
            "https://" + "user:pass@example.test/path",
            "cwd:/home/operator/runtime",
        ):
            with self.subTest(unsafe_key=unsafe_key):
                self.assertTrue(contains_sensitive_content({unsafe_key: "x"}))
        self.assertFalse(
            contains_sensitive_content({"alpaca_bot/sites_relay.py": "module"})
        )
        self.assertTrue(contains_sensitive_content({"account": {"id": "x"}}))
        self.assertTrue(
            contains_sensitive_content({"account": {"identifier": "x"}})
        )
        self.assertTrue(contains_sensitive_content({"acct": {"identifier": "x"}}))
        self.assertTrue(
            contains_sensitive_content({"broker": {"identifier": "x"}})
        )
        self.assertTrue(
            contains_sensitive_content({"broker": {"order": {"uuid": "x"}}})
        )
        self.assertTrue(
            contains_sensitive_content(
                {"broker": {"order": {"identifier": "x"}}}
            )
        )

        self.assertTrue(contains_sensitive_content({"order": {"id": "x"}}))
        self.assertTrue(
            contains_sensitive_content({"order": {"identifier": "x"}})
        )
        self.assertTrue(
            contains_sensitive_content(
                {"client": {"order": {"identifier": "x"}}}
            )
        )
        self.assertFalse(contains_sensitive_content({"identifier": "public-label"}))
        self.assertFalse(
            contains_sensitive_content(
                {"diff": "diff --git a/new.py b/new.py\n--- /dev/null\n+++ b/new.py\n"},
                allow_git_dev_null_sentinel=True,
            )
        )
        self.assertTrue(
            contains_sensitive_content(
                {"summary": "Git sentinel /dev/null is not safe in prose."},
                allow_git_dev_null_sentinel=True,
            )
        )
        self.assertTrue(contains_sensitive_content({"value": float("nan")}))
        self.assertTrue(contains_sensitive_content({"value": object()}))
        cycle: list[object] = []
        cycle.append(cycle)
        self.assertTrue(contains_sensitive_content(cycle))
        self.assertFalse(
            contains_sensitive_content(
                {
                    "summary": "Passwordless research improved tokenization.",
                    "usage": {"input_tokens": 5, "output_tokens": 2},
                }
            )
        )

    def test_recognizable_standalone_credentials_are_rejected_without_entropy_guessing(
        self,
    ) -> None:
        synthetic_credentials = (
            "sk-" + "proj-" + ("A" * 64),
            "sk-" + "svcacct-" + ("B" * 48),
            "sk-" + ("C" * 48),
            "sk-" + "ant-api03-" + ("D" * 48),
            "ghp_" + ("E" * 36),
            "github_pat_" + ("F" * 32),
            "glpat-" + ("G" * 32),
            "AIza" + ("H" * 35),
            "AKIA" + ("J" * 16),
            "xoxb-" + ("K" * 30),
            "sk_" + "live_" + ("L" * 24),
            "SG." + ("M" * 20) + "." + ("N" * 24),
            "npm_" + ("P" * 36),
            "pypi-" + "AgEIcHlwaS5vcmc" + ("Q" * 24),
        )
        for credential in synthetic_credentials:
            with self.subTest(prefix=credential[:12]):
                self.assertTrue(contains_sensitive_string(credential))
                self.assertTrue(
                    contains_sensitive_content(
                        {"evidence": [{"provider_summary": f"observed {credential}"}]}
                    )
                )

        safe_high_entropy_values = (
            "source evidence " + ("a" * 64),
            "model artifact " + ("B" * 96),
            "sha256:" + ("c" * 64),
            "123e4567-e89b-12d3-a456-426614174000",
            "https://example.test/artifacts/" + ("D" * 64),
            "sk-" + "proj-" + ("E" * 19),
            "sketch-proj-" + ("F" * 64),
        )
        for value in safe_high_entropy_values:
            with self.subTest(value_prefix=value[:24]):
                self.assertFalse(contains_sensitive_string(value))

    def test_encoding_that_still_transforms_after_budget_fails_closed(self) -> None:
        encoded = "apiKey=x"
        for _ in range(9):
            encoded = quote(encoded, safe="")
        self.assertTrue(contains_sensitive_string(encoded))

    def test_strict_json_rejects_duplicate_keys_without_retaining_raw_document(
        self,
    ) -> None:
        raw = '{"summary":"safe","summary":"apiKeys=never-retain"}'
        with self.assertRaises(StrictJsonError) as raised:
            parse_strict_json(raw, max_bytes=1024)
        self.assertNotIn("never-retain", repr(raised.exception))
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)

        parsed = parse_strict_json('{"summary":"safe"}\n', max_bytes=1024)
        self.assertEqual({"summary": "safe"}, parsed)
        self.assertEqual(
            {"negative_zero": -0.0, "ratio": 1.0, "rate": 1e-7},
            parse_strict_json(
                '{"negative_zero":-0.0,"ratio":1.0,"rate":1e-7}',
                max_bytes=1024,
            ),
        )
        for duplicate in (
            '{"a":1,"\\u0061":2}',
            '{"a":1,"%61":2}',
            '{"a":1,"ａ":2}',
        ):
            with self.subTest(duplicate=duplicate):
                with self.assertRaises(StrictJsonError):
                    parse_strict_json(duplicate, max_bytes=1024)


if __name__ == "__main__":
    unittest.main()
