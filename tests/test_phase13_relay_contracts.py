from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
import hashlib
import hmac
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import alpaca_bot.sites_relay as relay
from alpaca_bot.sensitive_content import contains_sensitive_content


TOKEN = "A" * 64
BYPASS_TOKEN = "B" * 64
SIGNING_KEY = (
    base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=").decode("ascii")
)
OBSERVED_AT = "2026-09-08T14:00:00Z"

_SITE_V12_STATUS_REQUIRED_KEYS = frozenset(
    {
        "activity",
        "current_session_active",
        "headline",
        "last_reconciliation",
        "last_verified_at",
        "live_money",
        "market_data",
        "orders_evidence",
        "orders_submitted",
        "paper_order_authority",
        "relay_authority",
        "schema_version",
        "today_session_receipt",
        "trade_status",
        "worker_active",
    }
)
_SITE_V12_STATUS_OPTIONAL_KEYS = frozenset(
    {
        "autonomy_progression",
        "cloud_operator",
        "detail_status",
        "findings_queue",
        "message",
        "nightly_scheduler",
        "operator_view",
        "overall_status",
        "overnight_workflow",
        "reason_code",
        "research_outcome",
        "runtime_process_evidence",
        "runtime_snapshot_observed_at",
        "runtime_snapshot_status",
        "session_phase",
        "strategy_lab",
        "worker_lease",
    }
)


class _Snapshot:
    def __init__(self, payload: dict[str, object]) -> None:
        self.payload = payload

    def sanitized(self) -> dict[str, object]:
        return self.payload


def _acknowledgement(
    body: bytes,
    *,
    disposition: str,
) -> bytes:
    envelope = json.loads(body)
    return relay._canonical_json(
        {
            "content_sha256": envelope["content_sha256"],
            "envelope_sha256": hashlib.sha256(body).hexdigest(),
            "disposition": disposition,
        }
    ).encode("utf-8")


class Phase13RelayContractTests(unittest.TestCase):
    def _client(
        self,
        state_root: Path,
        transport: relay.RelayTransport,
    ) -> relay.SitesRelayClient:
        return relay.SitesRelayClient(
            TOKEN,
            BYPASS_TOKEN,
            signing_key=SIGNING_KEY,
            sequence_store=relay._RelaySequenceStore(state_root),
            transport=transport,
        )

    def _state(self, state_root: Path) -> dict[str, object]:
        return json.loads(
            (
                state_root / "autonomy" / "sites_relay_sequence_v2.json"
            ).read_text(encoding="utf-8")
        )

    def _assert_v2_envelope(self, body: bytes) -> dict[str, object]:
        envelope = json.loads(body)
        self.assertEqual(set(relay._V2_ENVELOPE_KEYS), set(envelope))
        self.assertEqual(relay.RELAY_SCHEMA_V2, envelope["schema_version"])
        unsigned = dict(envelope)
        signature = unsigned.pop("signature_hmac_sha256")
        expected = hmac.new(
            SIGNING_KEY.encode("utf-8"),
            relay._canonical_json(unsigned).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        self.assertEqual(expected, signature)
        self.assertEqual("AAB4_RENDER_PAPER_WORKER", envelope["issuer"])
        self.assertEqual("RENDER_PAPER_ONLY", envelope["runtime"])
        self.assertEqual("ALPACA_OPERATOR_DASHBOARD", envelope["audience"])
        self.assertEqual("aab4-render-v1", envelope["key_id"])
        issued = datetime.fromisoformat(str(envelope["iat"]).replace("Z", "+00:00"))
        expires = datetime.fromisoformat(str(envelope["exp"]).replace("Z", "+00:00"))
        self.assertEqual(timedelta(minutes=5), expires - issued)
        return envelope

    def _expire_pending(self, state_root: Path) -> bytes:
        state = self._state(state_root)
        envelope = json.loads(
            base64.b64decode(str(state["pending_envelope_b64"]))
        )
        envelope["observed_at"] = "2020-01-01T00:00:00Z"
        envelope["iat"] = "2020-01-01T00:00:00Z"
        envelope["exp"] = "2020-01-01T00:05:00Z"
        unsigned = dict(envelope)
        unsigned.pop("signature_hmac_sha256")
        envelope["signature_hmac_sha256"] = hmac.new(
            SIGNING_KEY.encode("utf-8"),
            relay._canonical_json(unsigned).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        body = relay._canonical_json(envelope).encode("utf-8")
        state["pending_envelope_b64"] = base64.b64encode(body).decode("ascii")
        (
            state_root / "autonomy" / "sites_relay_sequence_v2.json"
        ).write_text(relay._canonical_json(state), encoding="utf-8")
        return body

    def test_lost_ack_restart_duplicate_and_next_insert_preserve_chain(self) -> None:
        observed_at = relay._utc_text(datetime.now(UTC))
        first_calls: list[tuple[bytes, str, str, float]] = []
        accepted_acknowledgements: list[bytes] = []

        def accepted_but_response_lost(
            body: bytes,
            token: str,
            bypass_token: str,
            timeout: float,
        ) -> tuple[int, bytes]:
            first_calls.append((body, token, bypass_token, timeout))
            accepted_acknowledgements.append(
                _acknowledgement(body, disposition="inserted")
            )
            raise OSError("response lost after remote acceptance")

        restart_calls: list[tuple[bytes, str, str, float]] = []
        restart_responses: list[bytes] = []

        def duplicate_then_insert(
            body: bytes,
            token: str,
            bypass_token: str,
            timeout: float,
        ) -> tuple[int, bytes]:
            restart_calls.append((body, token, bypass_token, timeout))
            # The deployed Site stores the original 201 acknowledgement and
            # returns those exact bytes for an exact duplicate envelope.
            response = (
                accepted_acknowledgements[0]
                if len(restart_calls) == 1
                else _acknowledgement(body, disposition="inserted")
            )
            restart_responses.append(response)
            return 201, response

        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            first = self._client(state_root, accepted_but_response_lost)
            with self.assertRaisesRegex(OSError, "response lost"):
                first.post(
                    kind="status",
                    observed_at=observed_at,
                    content_json='{"snapshot":1}',
                )

            pending = self._state(state_root)
            first_body = first_calls[0][0]
            self.assertEqual(
                first_body,
                base64.b64decode(str(pending["pending_envelope_b64"])),
            )
            self.assertEqual(1, pending["last_sequence"])
            self.assertEqual("0" * 64, pending["previous_ack_sha256"])

            restarted = self._client(state_root, duplicate_then_insert)
            result = restarted.post(
                kind="status",
                observed_at=observed_at,
                content_json='{"snapshot":2}',
            )
            settled = self._state(state_root)

        self.assertEqual(first_body, restart_calls[0][0])
        self.assertEqual(accepted_acknowledgements[0], restart_responses[0])
        self.assertEqual(2, len(restart_calls))
        first_envelope = self._assert_v2_envelope(restart_calls[0][0])
        second_envelope = self._assert_v2_envelope(restart_calls[1][0])
        self.assertEqual(1, first_envelope["sequence"])
        self.assertEqual(2, second_envelope["sequence"])
        self.assertEqual(
            hashlib.sha256(restart_responses[0]).hexdigest(),
            second_envelope["previous_ack_sha256"],
        )
        self.assertEqual(
            hashlib.sha256(b'{"snapshot":2}').hexdigest(),
            result,
        )
        self.assertIsNone(settled["pending_envelope_b64"])
        self.assertEqual(2, settled["last_sequence"])
        self.assertEqual(
            hashlib.sha256(restart_responses[1]).hexdigest(),
            settled["previous_ack_sha256"],
        )
        for _body, token, bypass_token, timeout in first_calls + restart_calls:
            self.assertEqual(TOKEN, token)
            self.assertEqual(BYPASS_TOKEN, bypass_token)
            self.assertEqual(relay.REQUEST_TIMEOUT_SECONDS, timeout)

    def test_status_projection_stays_within_site_v12_and_reuses_cohort_lane(
        self,
    ) -> None:
        cohort_projection = {
            "status": "CAPTURE_FROZEN_SHADOW_ONLY",
            "authority": "SHADOW_ONLY",
            "edge_claim": "NO_EDGE_CLAIM",
            "feed": "IEX",
            "artifact_sha256": "1" * 64,
            "capture_shortlist_top_five_symbols": ["AAA"],
            "capture_attempt": {
                "schema_version": "dynamic-cohort-capture-attempt-v1",
                "session_date": "2026-09-08",
                "status": "CAPTURE_FAILED",
                "stage": "authentication",
                "failure_code": "CAPTURE_AUTHENTICATION_FAILED",
                "observed_at_utc": OBSERVED_AT,
                "source_revision": "a" * 40,
                "receipt_sha256": "2" * 64,
                "capture_artifact_sha256": "1" * 64,
                "reused_terminal_failure": False,
                "verified_non_session_skip": False,
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
            },
            "execution_authority": {
                "individual_stock_paper_orders": "NONE",
                "live_money": "STRUCTURALLY_FORBIDDEN",
                "broker_clients": 0,
                "order_intents": 0,
                "client_order_ids": 0,
                "submissions": 0,
                "cancellations": 0,
                "replacements": 0,
                "position_mutations": 0,
            },
        }
        payload: dict[str, object] = {
            "dashboard_refresh": {
                "status": "LIVE_LOCAL_SNAPSHOT",
                "observed_at_utc": OBSERVED_AT,
                "error_type": None,
            },
            "operator_view": {
                "safety": {"status": "READY", "orders_submitted": 0},
                "market": {
                    "feed": "IEX",
                    "feed_status": "AUTHORITATIVE",
                    "stream_status": "CONNECTED",
                    "freshness_status": "FRESH",
                },
                "scheduler": {"status": "AVAILABLE", "job_count": 6},
                "autonomy": {
                    "state": "NO_NEW_ENTRIES",
                    "control_plane": "ACTIVE",
                    "paper_order_authority": "DISABLED",
                    "session_display": "NOT_RUN",
                },
                "reconciliation": {
                    "status": "NOT_REVERIFIED",
                    "owned_open_orders": None,
                    "owned_positions": None,
                },
                "premarket_watchlist": cohort_projection,
            },
        }
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            relay,
            "build_live_state",
            return_value=_Snapshot(payload),
        ):
            document = relay.build_status_document(
                Path(temporary),
                now=datetime(2026, 9, 8, 14, 0, tzinfo=UTC),
            )

        keys = set(document)
        self.assertTrue(_SITE_V12_STATUS_REQUIRED_KEYS <= keys)
        self.assertTrue(
            keys
            <= _SITE_V12_STATUS_REQUIRED_KEYS | _SITE_V12_STATUS_OPTIONAL_KEYS
        )
        operator_view = document["operator_view"]
        self.assertIsInstance(operator_view, dict)
        assert isinstance(operator_view, dict)
        self.assertEqual(
            relay._safe_projection(cohort_projection),
            operator_view["premarket_watchlist"],
        )
        self.assertFalse(contains_sensitive_content(document))
        self.assertNotIn("credential_values_included", str(document))
        self.assertNotIn("scanner", document)
        self.assertNotIn("cohort_capture", document)
        self.assertNotIn("capture_attempt", document)

    def test_malformed_and_arbitrary_400_never_clear_pending(self) -> None:
        responses = (
            b"not-json",
            b'{"error":"expired_unaccepted_envelope"}',
            b'{"error":"request_rejected"}',
        )
        for response in responses:
            with self.subTest(response=response):
                calls: list[tuple[bytes, str, str, float]] = []

                def reject(
                    body: bytes,
                    token: str,
                    bypass_token: str,
                    timeout: float,
                    *,
                    response: bytes = response,
                ) -> tuple[int, bytes]:
                    calls.append((body, token, bypass_token, timeout))
                    return 400, response

                with tempfile.TemporaryDirectory() as temporary:
                    state_root = Path(temporary)
                    client = self._client(state_root, reject)
                    with self.assertRaises(relay.SitesRelayResponseError) as raised:
                        client.post(
                            kind="status",
                            observed_at=OBSERVED_AT,
                            content_json="{}",
                        )
                    state = self._state(state_root)

                self.assertEqual(400, raised.exception.status_code)
                self.assertEqual(1, len(calls))
                body, token, bypass_token, timeout = calls[0]
                self.assertEqual(TOKEN, token)
                self.assertEqual(BYPASS_TOKEN, bypass_token)
                self.assertEqual(relay.REQUEST_TIMEOUT_SECONDS, timeout)
                self.assertEqual(
                    body,
                    base64.b64decode(str(state["pending_envelope_b64"])),
                )
                self.assertEqual(1, state["last_sequence"])
                self.assertEqual("0" * 64, state["previous_ack_sha256"])

    def test_exact_authenticated_410_discards_only_unaccepted_sequence(self) -> None:
        current_observed_at = relay._utc_text(datetime.now(UTC))
        first_body: list[bytes] = []

        def lose_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            first_body.append(body)
            raise OSError("response unavailable")

        rejected_calls: list[tuple[bytes, str, str, float]] = []

        def expired_unaccepted(
            body: bytes,
            token: str,
            bypass_token: str,
            timeout: float,
        ) -> tuple[int, bytes]:
            rejected_calls.append((body, token, bypass_token, timeout))
            return 410, b'{"error":"expired_unaccepted_envelope"}'

        replacement_bodies: list[bytes] = []

        def accept_replacement(body: bytes, *_args: object) -> tuple[int, bytes]:
            replacement_bodies.append(body)
            return 201, _acknowledgement(body, disposition="inserted")

        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            with self.assertRaises(OSError):
                self._client(state_root, lose_response).post(
                    kind="status",
                    observed_at=OBSERVED_AT,
                    content_json='{"snapshot":1}',
                )
            expired_body = self._expire_pending(state_root)

            with self.assertRaises(relay.SitesRelayResponseError) as raised:
                self._client(state_root, expired_unaccepted).post(
                    kind="status",
                    observed_at="2026-09-08T14:01:00Z",
                    content_json='{"snapshot":2}',
                )
            discarded = self._state(state_root)

            self._client(state_root, accept_replacement).post(
                kind="status",
                observed_at=current_observed_at,
                content_json='{"snapshot":3}',
            )

        self.assertEqual(410, raised.exception.status_code)
        self.assertNotEqual(first_body[0], expired_body)
        self.assertEqual(expired_body, rejected_calls[0][0])
        self.assertEqual(TOKEN, rejected_calls[0][1])
        self.assertEqual(BYPASS_TOKEN, rejected_calls[0][2])
        self.assertEqual(relay.REQUEST_TIMEOUT_SECONDS, rejected_calls[0][3])
        self.assertIsNone(discarded["pending_envelope_b64"])
        self.assertEqual(1, discarded["last_sequence"])
        self.assertEqual("0" * 64, discarded["previous_ack_sha256"])
        replacement = self._assert_v2_envelope(replacement_bodies[0])
        self.assertEqual(2, replacement["sequence"])
        self.assertEqual("0" * 64, replacement["previous_ack_sha256"])

    def test_malformed_or_unrecognized_410_preserves_pending(self) -> None:
        responses = (
            b"not-json",
            b'{"error":"request_rejected"}',
            b'{"error_code":"request_rejected"}',
        )
        for response in responses:
            with self.subTest(response=response):
                calls: list[bytes] = []

                def reject(body: bytes, *_args: object) -> tuple[int, bytes]:
                    calls.append(body)
                    return 410, response

                with tempfile.TemporaryDirectory() as temporary:
                    state_root = Path(temporary)
                    with self.assertRaises(relay.SitesRelayResponseError) as raised:
                        self._client(state_root, reject).post(
                            kind="status",
                            observed_at=OBSERVED_AT,
                            content_json="{}",
                        )
                    state = self._state(state_root)

                self.assertEqual(410, raised.exception.status_code)
                self.assertEqual(
                    calls[0],
                    base64.b64decode(str(state["pending_envelope_b64"])),
                )
                self.assertEqual(1, state["last_sequence"])
                self.assertEqual("0" * 64, state["previous_ack_sha256"])


if __name__ == "__main__":
    unittest.main()
