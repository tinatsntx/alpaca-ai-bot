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

    def __call__(self, body, token, bypass, timeout):
        assert (token, bypass) == (TOKEN, BYPASS)
        env = json.loads(body)
        signature = env.pop("signature_hmac_sha256")
        expected = hmac.new(KEY.encode(), canonical_json(env).encode(), hashlib.sha256).hexdigest()
        assert signature == expected, "bad signature"
        assert env["sequence"] > self.last_sequence, "sequence must increase"
        assert env["previous_ack_sha256"] == self.last_ack, "ack chain broken"
        assert hashlib.sha256(env["content_json"].encode()).hexdigest() == env["content_sha256"]
        if self.fail_next is not None:
            code, self.fail_next = self.fail_next, None
            return code, b'{"error":"unavailable"}'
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

    def test_missing_or_reused_secrets_disable_the_relay(self):
        self.assertIsNone(SiteRelay.from_environment(Path(self.tmp.name), environ={}))
        with self.assertRaises(Exception):
            SiteRelay(TOKEN, TOKEN, KEY, self.store, transport=self.site)
        self.assertNotIn(TOKEN, repr(self.relay))


class StatusMappingTests(unittest.TestCase):
    def test_green_when_fresh_and_trading(self):
        doc = build_site_status(status(), NOW)
        self.assertEqual((doc["overall_status"], doc["trade_status"]), ("GREEN", "TRADING"))
        self.assertTrue(doc["worker_active"])
        self.assertEqual(doc["orders_submitted"], 3)
        self.assertEqual(doc["live_money"], "STRUCTURALLY_FORBIDDEN")
        self.assertIn("WMT", doc["activity"])

    def test_red_when_stale_amber_when_halted_or_paused(self):
        stale = status(updated_at=utc_text(NOW - timedelta(minutes=20)))
        self.assertEqual(build_site_status(stale, NOW)["overall_status"], "RED")
        self.assertEqual(build_site_status(status(halted=True, halt_reason="x"), NOW)["overall_status"], "AMBER")
        self.assertEqual(build_site_status(status(paused=True), NOW)["paper_order_authority"], "PAUSED")

    def test_document_fits_and_has_no_secret_shaped_values(self):
        text = canonical_json(build_site_status(status(), NOW))
        self.assertLess(len(text.encode()), 96 * 1024)
        for marker in ("APCA", "sk-", "Bearer"):
            self.assertNotIn(marker, text)


if __name__ == "__main__":
    unittest.main()
