import base64
import hashlib
import hmac
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from trader.sites_relay import (
    SequenceStore,
    SiteRelay,
    build_site_status,
    canonical_json,
    site_safe_text,
    utc_text,
)
from trader.timeutil import UTC

TOKEN = "t" * 43
BYPASS = "b" * 43
KEY = base64.urlsafe_b64encode(b"k" * 32).decode().rstrip("=")
NOW = datetime(2026, 9, 24, 17, 30, tzinfo=UTC)


def status(**overrides):
    doc = {
        "updated_at": utc_text(NOW - timedelta(seconds=20)), "updated_at_ny": "2026-09-24 13:29:40 EDT",
        "mode": "PAPER", "phase": "open", "session": {"date": "2026-09-24"},
        "account": {"equity": 30051.28, "last_equity": 30051.28, "day_pnl": 12.5, "day_pnl_pct": 0.04},
        "halted": False, "paused": False,
        "positions": [{"symbol": "WMT", "side": "short", "qty": 29, "strategy": "swing_rsi2"}],
        "today": {"entries": 3, "closed_trades": 2, "wins": 1, "realized_pnl": 8.0, "signals": 40,
                  "signals_submitted": 3},
        "strategies": {"vwap_reversion": {"weight": 1.5}, "orb": {"weight": 0.0}},
        "learned_as_of": "2026-09-23", "universe": ["SPY"] * 30, "recent_errors": [],
        "nightly": {"as_of": "2026-09-23", "generated_at": "2026-09-23T20:20:51Z", "sessions": 120, "symbols": 30,
                    "seconds": 49.6, "variants": 55, "weights": {"vwap_reversion": 1.5, "orb": 0.0},
                    "coach": {"status": "ok (gpt-6-sol, reasoning high, 1,658 output tokens)", "proposals": 2}},
    }
    doc.update(overrides)
    return doc


class FakeSite:
    """Verifies signatures and the sequence/ack chain like the real Site."""

    def __init__(self):
        self.last_sequence = 0
        self.last_ack = "0" * 64
        self.received = []
        self.fail_next: int | None = None
        self.reject_content_once = False
        self.reject_unsafe_once = False
        self.fail_body = b'{"error":"unavailable"}'

    def __call__(self, body, token, bypass, timeout):
        assert (token, bypass) == (TOKEN, BYPASS)
        env = json.loads(body)
        signature = env.pop("signature_hmac_sha256")
        expected = hmac.new(KEY.encode(), canonical_json(env).encode(), hashlib.sha256).hexdigest()
        assert signature == expected, "bad signature"
        assert env["sequence"] > self.last_sequence, "sequence must increase"
        assert env["previous_ack_sha256"] == self.last_ack, "ack chain broken"
        assert hashlib.sha256(env["content_json"].encode()).hexdigest() == env["content_sha256"]
        if self.reject_content_once:
            self.reject_content_once = False
            return 400, b'{"error":"invalid_content_contract"}'
        if self.reject_unsafe_once:
            self.reject_unsafe_once = False
            return 400, b'{"error":"unsafe_content"}'
        if self.fail_next is not None:
            code, self.fail_next = self.fail_next, None
            return code, self.fail_body
        self.last_sequence = env["sequence"]
        self.received.append(json.loads(env["content_json"]))
        ack = json.dumps({"content_sha256": env["content_sha256"],
                          "envelope_sha256": hashlib.sha256(body).hexdigest(),
                          "disposition": "inserted"}).encode()
        self.last_ack = hashlib.sha256(ack).hexdigest()
        return 201, ack


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = SequenceStore(Path(self.tmp.name) / "autonomy" / "sites_relay_sequence_v2.json")
        self.site = FakeSite()
        self.relay = SiteRelay(TOKEN, BYPASS, KEY, self.store, transport=self.site)

    def test_signed_chain_is_accepted_and_advances(self):
        for _ in range(3):
            self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(self.site.last_sequence, 3)
        self.assertEqual(self.store.load()["pending_envelope_b64"], None)
        self.assertEqual(self.site.received[-1]["schema_version"], "alpaca-dashboard-status-v1")

    def test_continues_the_retired_bots_chain(self):
        self.site.last_sequence, self.site.last_ack = 15126, "ac" * 32
        self.store.write({"epoch": 1, "last_sequence": 15126, "previous_ack_sha256": "ac" * 32,
                          "pending_envelope_b64": None})
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(self.site.last_sequence, 15127)

    def test_failed_send_keeps_the_body_pending_and_resends_it(self):
        self.site.fail_next = 503
        with self.assertRaises(Exception):
            self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertIsNotNone(self.store.load()["pending_envelope_b64"])
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(len(self.site.received), 2)  # the stuck one, then the new one
        self.assertIsNone(self.store.load()["pending_envelope_b64"])

    def test_rejected_content_is_dropped_so_fresh_content_follows(self):
        self.site.reject_content_once = True
        with self.assertRaises(Exception) as caught:
            self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(str(caught.exception), "Site rejected the status content (invalid_content_contract)")
        self.assertIsNone(self.store.load()["pending_envelope_b64"])
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual((self.site.last_sequence, len(self.site.received)), (2, 1))

    def test_rejected_pending_body_left_by_an_old_build_is_skipped(self):
        body = self.relay._envelope(canonical_json({"old": True}), utc_text(NOW), 1, 1, "0" * 64)
        self.store.write({"epoch": 1, "last_sequence": 1, "previous_ack_sha256": "0" * 64,
                          "pending_envelope_b64": base64.b64encode(body).decode()})
        self.site.reject_content_once = True
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual((self.site.last_sequence, len(self.site.received)), (2, 1))
        self.assertIsNone(self.store.load()["pending_envelope_b64"])

    def test_missing_or_reused_secrets_disable_the_relay(self):
        self.assertIsNone(SiteRelay.from_environment(Path(self.tmp.name), environ={}))
        with self.assertRaises(Exception):
            SiteRelay(TOKEN, TOKEN, KEY, self.store, transport=self.site)
        self.assertNotIn(TOKEN, repr(self.relay))

    def test_unsafe_content_is_dropped_without_resetting_the_chain(self):
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        previous_ack = self.store.load()["previous_ack_sha256"]
        self.site.reject_unsafe_once = True
        with self.assertRaisesRegex(Exception, "Site rejected the status content") as caught:
            self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(str(caught.exception), "Site rejected the status content (unsafe_content)")
        rejected = self.store.load()
        self.assertIsNone(rejected["pending_envelope_b64"])
        self.assertEqual(rejected["previous_ack_sha256"], previous_ack)
        self.assertEqual((rejected["epoch"], rejected["last_sequence"]), (1, 2))
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual((self.site.last_sequence, len(self.site.received)), (3, 2))

    def test_unsafe_pending_body_from_old_build_is_skipped(self):
        body = self.relay._envelope(canonical_json({"old": True}), utc_text(NOW), 1, 1, "0" * 64)
        self.store.write({"epoch": 1, "last_sequence": 1, "previous_ack_sha256": "0" * 64,
                          "pending_envelope_b64": base64.b64encode(body).decode()})
        self.site.reject_unsafe_once = True
        self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual((self.site.last_sequence, len(self.site.received)), (2, 1))
        self.assertIsNone(self.store.load()["pending_envelope_b64"])

    def test_site_error_code_is_named_in_the_failure(self):
        self.site.fail_next, self.site.fail_body = 400, b'{"error":"invalid_envelope_values"}'
        with self.assertRaises(Exception) as caught:
            self.relay.post_status(build_site_status(status(), NOW), NOW)
        self.assertEqual(str(caught.exception), "Site answered HTTP 400 (invalid_envelope_values)")

    def test_unexpected_site_bodies_are_never_echoed(self):
        for body in (b"<html>secret-looking stuff</html>", b'{"error": "Has Spaces/and/paths"}',
                     b'{"error": ["unsafe_content"]}', b'["unsafe_content"]', b'{"error":"' + b"a" * 65 + b'"}',
                     b'{"error":"code\\n"}', b"\xff\xfe", b""):
            with self.subTest(body=body):
                self.site.fail_next, self.site.fail_body = 500, body
                with self.assertRaises(Exception) as caught:
                    self.relay.post_status(build_site_status(status(), NOW), NOW)
                self.assertEqual(str(caught.exception), "Site answered HTTP 500")


# Keys and enum values the Site accepted in probes on 2026-09-24 (it answers
# HTTP 400 invalid_content_contract for anything else).
CONTRACT_KEYS = {
    "schema_version", "headline", "activity", "market_data", "trade_status", "last_reconciliation",
    "last_verified_at", "worker_active", "worker_lease", "current_session_active", "paper_order_authority",
    "orders_submitted", "orders_evidence", "today_session_receipt", "live_money", "overall_status", "reason_code",
    "message", "session_phase", "runtime_snapshot_status", "runtime_snapshot_observed_at",
    "runtime_process_evidence", "nightly_scheduler", "research_outcome", "cloud_operator", "overnight_workflow",
    "autonomy_progression", "strategy_lab", "findings_queue", "operator_view", "relay_authority",
}
ACCEPTED_AUTHORITIES = {"ENABLED_WITHIN_FIXED_LIMITS", "DISABLED", "DISABLED_AUTOMATION_NOT_HEALTHY"}
LANE_KEYS = {
    "nightly_scheduler": {"status", "reason_code", "scheduled_for_utc", "started_at_utc", "finished_at_utc",
                          "evidence_scope", "source", "work_key", "night_date_chicago", "window_ends_at_utc"},
    "research_outcome": {"status", "reason_code", "trial_count", "failed_trial_count", "labels_finalized",
                         "fixture_count", "evidence_scope"},
    "cloud_operator": {"status", "model_run_status", "model_ran", "reason_code"},
    "overnight_workflow": {"status", "workflow_completed", "reason_code", "error_type", "scheduled_for_utc",
                           "started_at_utc", "finished_at_utc", "work_key", "night_date_chicago",
                           "window_ends_at_utc"},
}


class StatusMappingTests(unittest.TestCase):
    def test_error_details_never_enter_the_site_document(self):
        errors = [
            "11-05 10:02:33 bars: GET /v2/stocks/bars: network ReadTimeout",
            r"unable to open C:\private\runtime.json",
            "provider account_id=synthetic-account-identifier",
            "provider diagnostic: /private/provider-error.txt",
        ]
        for overrides in ({}, {"phase": "closed"}, {"halted": True}, {"paused": True},
                          {"updated_at": utc_text(NOW - timedelta(minutes=20))}):
            with self.subTest(overrides=overrides):
                source = status(recent_errors=errors.copy(), **overrides)
                doc = build_site_status(source, NOW)
                encoded = canonical_json(doc)
                for error in errors:
                    self.assertNotIn(error, encoded)
                for marker in ("/v2/stocks/bars", "runtime.json", "synthetic-account-identifier",
                               "provider-error.txt"):
                    self.assertNotIn(marker, encoded)
                self.assertEqual(doc["operator_view"]["recent_errors"],
                                 ["Engine error details withheld; see worker logs."] * len(errors))
                self.assertEqual(source["recent_errors"], errors)
        fresh = build_site_status(status(recent_errors=errors), NOW)
        self.assertEqual((fresh["overall_status"], fresh["reason_code"]), ("AMBER", "RECENT_ENGINE_ERRORS"))
        self.assertIn("4 recent error(s)", fresh["message"])
        self.assertEqual(fresh["paper_order_authority"], "ENABLED_WITHIN_FIXED_LIMITS")

    def test_site_error_list_remains_bounded(self):
        doc = build_site_status(status(recent_errors=["error"] * 12), NOW)
        self.assertEqual(len(doc["operator_view"]["recent_errors"]), 8)
        self.assertIn("12 recent error(s)", doc["message"])

    def test_green_and_leased_when_fresh_and_trading(self):
        doc = build_site_status(status(), NOW)
        self.assertEqual((doc["overall_status"], doc["headline"]), ("GREEN", "TRADING"))
        self.assertTrue(doc["worker_active"] and doc["current_session_active"])
        self.assertEqual(doc["worker_lease"]["status"], "FRESH")
        self.assertEqual(doc["runtime_process_evidence"]["active_phase"], "session")
        self.assertEqual(doc["paper_order_authority"], "ENABLED_WITHIN_FIXED_LIMITS")
        self.assertIn("3 entries", doc["activity"])
        self.assertIn("WMT", doc["trade_status"])
        self.assertEqual(doc["operator_view"]["positions"][0]["symbol"], "WMT")

    def test_keeps_the_sites_contract(self):
        cases = [status(), status(phase="closed"), status(halted=True, halt_reason="x"), status(paused=True),
                 status(recent_errors=["boom"]), status(updated_at=utc_text(NOW - timedelta(minutes=20))),
                 status(updated_at=None, account=None, positions=None), status(nightly=None),
                 status(nightly={"as_of": "2026-09-23", "coach": {"status": "failed: CoachError"}})]
        for case in cases:
            doc = build_site_status(case, NOW)
            studied = bool((case.get("nightly") or {}).get("as_of"))
            self.assertEqual(set(doc), CONTRACT_KEYS - ({"nightly_scheduler"} if studied else set()))
            for lane, keys in LANE_KEYS.items():
                if lane not in doc:
                    continue
                self.assertEqual(set(doc[lane]), keys, lane)
                self.assertRegex(doc[lane]["reason_code"], r"^[A-Z][A-Z0-9_]{0,127}$")  # the Site's token rule
            self.assertIn(doc["research_outcome"]["status"], {"NOT_REPORTED", "VERIFIED_COMPLETED"})
            self.assertEqual(doc["cloud_operator"]["status"], "AWAITING_OPERATOR_RECEIPT")
            self.assertIn(doc["paper_order_authority"], ACCEPTED_AUTHORITIES)
            self.assertIn(doc["overall_status"], {"GREEN", "AMBER", "RED"})
            self.assertIn(doc["worker_lease"]["status"], {"FRESH", "INACTIVE"})
            self.assertEqual(doc["worker_active"], doc["worker_lease"]["active"])
            self.assertIsNone(doc["orders_submitted"])
            self.assertEqual(doc["live_money"], "STRUCTURALLY_FORBIDDEN")
            self.assertFalse(doc["autonomy_progression"]["runtime"]["runtime_activation_authorized"])
            self.assertEqual(set(doc["relay_authority"].values()), {"NONE"})

    def test_red_when_stale_amber_when_halted_or_paused(self):
        stale = build_site_status(status(updated_at=utc_text(NOW - timedelta(minutes=20))), NOW)
        self.assertEqual((stale["overall_status"], stale["worker_active"]), ("RED", False))
        self.assertEqual(stale["paper_order_authority"], "DISABLED_AUTOMATION_NOT_HEALTHY")
        halted = build_site_status(status(halted=True, halt_reason="x"), NOW)
        self.assertEqual((halted["overall_status"], halted["paper_order_authority"]), ("AMBER", "DISABLED"))
        self.assertEqual(build_site_status(status(paused=True), NOW)["reason_code"], "PAUSED_BY_OPERATOR")

    def test_overnight_lanes_report_the_nightly_study(self):
        doc = build_site_status(status(), NOW)
        # The Site only accepts its old 19:00 Chicago jobs in nightly_scheduler and reads that lane
        # before overnight_workflow, so it is left out once a study has completed.
        self.assertNotIn("nightly_scheduler", doc)
        research = doc["research_outcome"]
        self.assertEqual((research["status"], research["reason_code"], research["trial_count"]),
                         ("VERIFIED_COMPLETED", "NIGHTLY_WORK_COMPLETED", 55))
        self.assertEqual(research["evidence_scope"], "TRUSTED_WORKFLOW_RECEIPT_NO_LABEL_BREAKDOWN")
        workflow = doc["overnight_workflow"]
        self.assertEqual((workflow["status"], workflow["workflow_completed"], workflow["work_key"],
                          workflow["night_date_chicago"]), ("COMPLETED", True, "nightly:2026-09-23", "2026-09-23"))
        self.assertEqual(workflow["finished_at_utc"], "2026-09-23T20:20:51.000000Z")
        self.assertEqual(workflow["started_at_utc"], "2026-09-23T20:20:01.400000Z")
        self.assertEqual(doc["cloud_operator"]["status"], "AWAITING_OPERATOR_RECEIPT")  # the Site fills this lane
        self.assertFalse(doc["cloud_operator"]["model_ran"])
        view = doc["operator_view"]["nightly"]
        self.assertEqual((view["coach"]["proposals"], view["weights"]["vwap_reversion"]), (2, 1.5))
        self.assertIn("gpt-6-sol, reasoning high", view["coach"]["status"])

    def test_overnight_lanes_before_the_first_study_and_without_timing(self):
        doc = build_site_status(status(nightly=None), NOW)
        self.assertEqual(doc["nightly_scheduler"]["reason_code"], "NO_NIGHTLY_STUDY_YET")
        self.assertEqual(doc["research_outcome"]["status"], "NOT_REPORTED")
        self.assertFalse(doc["overnight_workflow"]["workflow_completed"])
        self.assertIsNone(doc["operator_view"]["nightly"])
        partial = build_site_status(status(nightly={"as_of": "2026-09-23"}), NOW)
        self.assertEqual(partial["research_outcome"]["status"], "VERIFIED_COMPLETED")
        self.assertIsNone(partial["research_outcome"]["trial_count"])
        self.assertIsNone(partial["overnight_workflow"]["finished_at_utc"])
        self.assertEqual(partial["overnight_workflow"]["night_date_chicago"], "2026-09-23")

    def test_ai_notes_reach_the_operator_view_only_when_the_site_will_accept_them(self):
        coach = {"status": "ok (gpt-6-sol, reasoning high, 900 output tokens)", "proposals": 2, "adopted": 1,
                 "notes": "VWAP reversion is flat:   longs fade while declines run.\nTry 50/200-day filters.",
                 "outcomes": [{"strategy": "orb", "result": "rejected by the backtest: worse on the older sessions"},
                              {"strategy": "swing_rsi2", "result": "adopted for a half-size paper trial"}]}
        doc = build_site_status(status(nightly={**status()["nightly"], "coach": coach}), NOW)
        sent = doc["operator_view"]["nightly"]["coach"]
        self.assertEqual(sent["notes"], "VWAP reversion is flat - longs fade while declines run. "
                                        "Try 50 200-day filters.")
        self.assertFalse(sent["notes_withheld"])
        self.assertEqual(sent["outcomes"][0], {"strategy": "orb",
                                               "result": "rejected by the backtest - worse on the older sessions"})
        self.assertEqual((sent["proposals"], sent["adopted"]), (2, 1))
        risky = {**coach, "notes": "The auth token budget ran out; see https://example.com"}
        sent = build_site_status(status(nightly={**status()["nightly"], "coach": risky}), NOW)["operator_view"]
        self.assertEqual((sent["nightly"]["coach"]["notes"], sent["nightly"]["coach"]["notes_withheld"]), ("", True))
        self.assertNotIn("token budget", canonical_json(build_site_status(
            status(nightly={**status()["nightly"], "coach": risky}), NOW)))

    def test_site_safe_text(self):
        self.assertEqual(site_safe_text("  two\nlines  "), "two lines")
        self.assertEqual(site_safe_text(None), "")
        for risky in ("API key", "secret sauce", "Bearer abc", "order id 12", "see www.x.com", "sk-abc", "password",
                      "account number", "Authorization"):
            self.assertIsNone(site_safe_text(risky), risky)
        self.assertEqual(site_safe_text("a/b \\c =d @e [f] {g} <h> \"i\""), "a b c d e f g h i")
        self.assertEqual(site_safe_text("C:\\Windows\\x and /tmp/y"), "C - Windows x and tmp y")
        long = site_safe_text("word " * 300, limit=50)
        assert long is not None
        self.assertTrue(long.endswith(" ...") and len(long) <= 54)

    def test_the_ai_coach_is_summarized_in_the_status_text_outside_market_hours(self):
        nightly = {**status()["nightly"], "coach": {"status": "ok (gpt-6-sol, reasoning high, 900 output tokens)",
                                                    "proposals": 3, "adopted": 1},
                   "ai_settings": {"trial": 1, "proven": 2, "retired": 0}}
        text = build_site_status(status(phase="after close", nightly=nightly), NOW)["session_phase"]
        self.assertIn("AI coach (gpt-6-sol) proposed 3 setting(s), 1 started a paper trial", text)
        self.assertIn("AI-found settings: 1 on trial, 2 kept", text)
        failed = {**nightly, "coach": {"status": "failed: CoachError", "proposals": 0}}
        self.assertIn("AI coach failed: CoachError",
                      build_site_status(status(phase="after close", nightly=failed), NOW)["session_phase"])

    def test_weekend_posts_carry_the_new_york_date_the_site_expects(self):
        saturday = datetime(2026, 9, 26, 14, 0, tzinfo=UTC)
        friday = status(phase="after close", session={"date": "2026-09-25"},
                        updated_at=utc_text(saturday - timedelta(seconds=20)))
        doc = build_site_status(friday, saturday)
        self.assertEqual(doc["orders_evidence"]["session_date"], "2026-09-26")
        self.assertIn("2026-09-25", doc["activity"])  # the counts still describe Friday's session
        just_after_midnight = datetime(2026, 9, 26, 4, 0, 30, tzinfo=UTC)  # 00:00:30 New York time
        self.assertEqual(build_site_status(friday, just_after_midnight)["orders_evidence"]["session_date"],
                         "2026-09-26")

    def test_no_session_lease_outside_market_hours(self):
        doc = build_site_status(status(phase="closed"), NOW)
        self.assertEqual((doc["overall_status"], doc["worker_active"]), ("GREEN", False))
        self.assertEqual(doc["worker_lease"]["status"], "INACTIVE")
        self.assertIsNone(doc["worker_lease"]["heartbeat_at_utc"])

    def test_document_fits_and_has_no_secret_shaped_values(self):
        text = canonical_json(build_site_status(status(), NOW))
        self.assertLess(len(text.encode()), 96 * 1024)
        for marker in ("APCA", "sk-", "Bearer"):
            self.assertNotIn(marker, text)


if __name__ == "__main__":
    unittest.main()
