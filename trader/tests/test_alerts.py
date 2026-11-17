import itertools
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from trader import alerts, cli, selftest, sites_relay
from trader.alerts import Alerter, NullAlerter, daily_summary_text, heartbeat_once, start_heartbeat
from trader.alpaca_rest import AlpacaError
from trader.config import Settings, load_settings
from trader.data import LiveBarStore
from trader.engine import DayState, Engine
from trader.ledger import Ledger
from trader.learning import learning_dir
from trader.sites_relay import RelayError
from trader.timeutil import UTC, FakeClock, iso

HOOK = "https://hooks.slack.com/services/T000/B000/XXXXXXXXXXXXXXXXXXXXXXXX"
BASE_ENV = {"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x"}
T0 = datetime(2026, 11, 17, 15, 0, tzinfo=UTC)


class Recorder:
    """Fake webhook transport: records the text of every POST; ``codes`` are returned (or raised) in order."""

    def __init__(self, codes=()):
        self.codes = list(codes)
        self.texts: list[str] = []
        self.urls: list[str] = []
        self.timeouts: list[float] = []

    def __call__(self, url, body, timeout):
        self.urls.append(url)
        self.timeouts.append(timeout)
        self.texts.append(json.loads(body)["text"])
        if self.codes:
            code = self.codes.pop(0)
            if isinstance(code, BaseException):
                raise code
            return code
        return 200


def make(codes=(), clock=None):
    rec = Recorder(codes)
    alerter = Alerter(HOOK, transport=rec, clock=clock or (lambda: T0))
    alerter.retry_delay = 0.0
    return alerter, rec


class SettingsTests(unittest.TestCase):
    def load(self, **extra):
        return load_settings(env_file=Path("/nonexistent"), environ={**BASE_ENV, **extra})

    def test_good_values_are_accepted_and_kept_out_of_repr(self):
        s = self.load(TRADER_SLACK_WEBHOOK_URL=HOOK, TRADER_HEARTBEAT_URL="https://hc-ping.com/abc-123")
        self.assertEqual((s.slack_webhook_url, s.heartbeat_url), (HOOK, "https://hc-ping.com/abc-123"))
        self.assertNotIn("hooks.slack.com", repr(s))
        self.assertNotIn("hc-ping", repr(s))
        none = self.load()
        self.assertEqual((none.slack_webhook_url, none.heartbeat_url), (None, None))

    def test_malformed_values_are_disabled_with_a_warning_that_omits_the_value(self):
        cases = [("TRADER_SLACK_WEBHOOK_URL", "http://hooks.slack.com/services/T0/B0/x"),
                 ("TRADER_SLACK_WEBHOOK_URL", "https://hooks.slack.com.evil.example/services/T0"),
                 ("TRADER_SLACK_WEBHOOK_URL", HOOK + "?x=1"),
                 ("TRADER_HEARTBEAT_URL", "http://hc-ping.com/abc"),
                 ("TRADER_HEARTBEAT_URL", "https://hc-ping.com@evil.example/abc"),
                 ("TRADER_HEARTBEAT_URL", "https://hc-ping.com/a b"),
                 ("TRADER_HEARTBEAT_URL", "https:///nohost"),
                 ("TRADER_HEARTBEAT_URL", "https://hc-ping.com/" + "a" * 300)]
        for name, value in cases:
            with self.subTest(value=value), self.assertLogs("trader.config", "WARNING") as logs:
                s = self.load(**{name: value})
            self.assertIsNone(s.slack_webhook_url if name.startswith("TRADER_SLACK") else s.heartbeat_url)
            text = "\n".join(logs.output)
            self.assertIn(name, text)
            self.assertNotIn(value, text)
            self.assertNotIn("hc-ping", text)

    def test_from_settings(self):
        self.assertIsInstance(Alerter.from_settings(Settings(state_dir=Path("."))), NullAlerter)
        real = Alerter.from_settings(Settings(state_dir=Path("."), slack_webhook_url=HOOK))
        self.assertIsInstance(real, Alerter)
        self.assertNotIn("slack", repr(real))
        self.assertEqual(repr(NullAlerter()), "NullAlerter()")


class AlerterTests(unittest.TestCase):
    def test_sends_prefixed_capped_text_as_json(self):
        alerter, rec = make()
        self.assertTrue(alerter.notify("x", "hello <!channel> & co " + "y" * 900))
        alerter.flush(5)
        self.assertEqual(len(rec.texts), 1)
        self.assertTrue(rec.texts[0].startswith("Paper bot: hello &lt;!channel&gt; &amp; co"))
        self.assertLessEqual(len(rec.texts[0]), 600 + 20)  # 600 characters before Slack escaping
        self.assertEqual((rec.urls[0], rec.timeouts[0]), (HOOK, 8.0))

    def test_notify_returns_at_once_when_the_transport_hangs_or_raises(self):
        release = threading.Event()

        def hang(url, body, timeout):
            release.wait(10)
            return 200
        alerter = Alerter(HOOK, transport=hang, clock=lambda: T0)
        self.addCleanup(release.set)
        started = time.monotonic()
        for i in range(5):
            alerter.notify("k", "text", key=str(i))
        self.assertLess(time.monotonic() - started, 0.5)
        release.set()
        alerter.flush(5)

        def boom(url, body, timeout):
            raise RuntimeError(f"failed posting to {url}")
        raising = Alerter(HOOK, transport=boom, clock=lambda: T0)
        raising.retry_delay = 0.0
        with self.assertLogs("trader.alerts", "WARNING") as logs:
            self.assertTrue(raising.notify("k", "text"))
            raising.flush(5)
        self.assertIn("alert not delivered (network error: RuntimeError)", "\n".join(logs.output))
        self.assertNotIn("hooks.slack.com", "\n".join(logs.output))

    def test_rate_limit_per_kind_and_key(self):
        clock = FakeClock(T0)
        alerter, rec = make(clock=clock.now)
        self.assertTrue(alerter.notify("exit_failed", "a", key="XOM"))
        self.assertFalse(alerter.notify("exit_failed", "a", key="XOM"))
        self.assertTrue(alerter.notify("exit_failed", "b", key="XLE"))
        self.assertTrue(alerter.notify("halted", "c"))
        clock.sleep(1799)
        self.assertFalse(alerter.notify("exit_failed", "a", key="XOM"))
        clock.sleep(1)
        self.assertTrue(alerter.notify("exit_failed", "a", key="XOM"))
        self.assertTrue(alerter.notify("x", "d", key="1", min_interval_seconds=0))
        self.assertTrue(alerter.notify("x", "d", key="1", min_interval_seconds=0))
        alerter.flush(5)
        self.assertEqual(len(rec.texts), 6)

    def test_daily_cap_sends_one_final_message(self):
        clock = FakeClock(T0)
        alerter, rec = make(clock=clock.now)
        with self.assertLogs("trader.alerts", "WARNING"):
            sent = [alerter.notify("k", f"m{i}", key=str(i)) for i in range(45)]
        self.assertEqual(sent, [True] * 40 + [False] * 5)
        alerter.flush(5)
        self.assertEqual(len(rec.texts), 41)
        self.assertEqual(rec.texts[-1], "Paper bot: Alert limit reached for today; further alerts are in the worker logs.")
        self.assertEqual(sum("Alert limit" in t for t in rec.texts), 1)
        clock.set(datetime(2026, 11, 18, 14, 0, tzinfo=UTC))  # the next New York day
        self.assertTrue(alerter.notify("k", "fresh", key="new"))
        alerter.flush(5)
        self.assertEqual(rec.texts[-1], "Paper bot: fresh")

    def test_retries_once_on_network_error_429_and_5xx_then_gives_up(self):
        for first in (OSError("down"), 429, 500, 503):
            with self.subTest(first=first):
                alerter, rec = make([first, 200])
                alerter.notify("k", "t")
                alerter.flush(5)
                self.assertEqual(len(rec.texts), 2)
        alerter, rec = make([500, 502])
        with self.assertLogs("trader.alerts", "WARNING") as logs:
            alerter.notify("k", "t")
            alerter.flush(5)
        self.assertEqual(len(rec.texts), 2)
        self.assertEqual([r.getMessage() for r in logs.records], ["alert not delivered (HTTP 502)"])
        alerter, rec = make([404])
        with self.assertLogs("trader.alerts", "WARNING") as logs:
            alerter.notify("k", "t")
            alerter.flush(5)
        self.assertEqual(len(rec.texts), 1)  # not retried
        self.assertEqual([r.getMessage() for r in logs.records], ["alert not delivered (HTTP 404)"])

    def test_null_alerter_does_nothing(self):
        null = NullAlerter()
        self.assertFalse(null.notify("k", "t"))
        null.flush(1)
        null.on_ledger_event("error", "exit_failed", "XOM: x")


class QueueFullTests(unittest.TestCase):
    def test_messages_beyond_the_queue_are_dropped_counted_and_warned_once(self):
        release = threading.Event()
        entered = threading.Event()

        def hang(url, body, timeout):
            entered.set()
            release.wait(10)
            return 200
        alerter = Alerter(HOOK, transport=hang, clock=lambda: T0)
        self.addCleanup(release.set)
        alerter.notify("k", "first", key="first")
        self.assertTrue(entered.wait(5))  # one message is in flight; the queue is now empty
        with mock.patch.object(alerts, "DAILY_CAP", 1000), self.assertLogs("trader.alerts", "WARNING") as logs:
            results = [alerter.notify("k", "t", key=str(i)) for i in range(60)]
        self.assertEqual(results, [True] * 50 + [False] * 10)
        self.assertEqual(alerter.dropped, 10)
        self.assertEqual(len([r for r in logs.records if "queue full" in r.getMessage()]), 1)
        release.set()
        alerter.flush(5)


class LedgerAlertTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ledger = Ledger(Path(tmp.name) / "t.sqlite3")
        self.addCleanup(self.ledger.close)

    def test_events_map_to_fixed_sentences(self):
        alerter, rec = make()
        self.ledger.observer = alerter.on_ledger_event
        self.ledger.event("error", "protection_failed", "XOM: protection failed repeatedly; exiting")
        self.ledger.event("error", "exit_failed", "BRK.B: exit failed 5 times")
        self.ledger.event("warn", "qty_mismatch", "XLE: broker holds 3, ledger had 6; exiting 3")
        self.ledger.event("warn", "exit_retry", "AAPL: retrying a stuck exit at the new session")
        self.ledger.event("warn", "halted", "daily loss stop: equity 29,000.00 vs prior close 30,000.00 (-3.33%)")
        self.ledger.event("error", "nightly_failed", "ValueError: boom at C:\\secret\\path")  # summary reports it
        for kind in ("entry_rejected", "closed", "entry_sent", "engine_started", "pdt_guard", "unknown"):
            self.ledger.event("warn", kind, "XOM: something")
        alerter.flush(5)
        self.assertEqual(rec.texts, [
            "Paper bot: Could not place the protective stop for XOM after repeated tries; "
            "the bot is closing that position.",
            "Paper bot: The exit for BRK.B failed repeatedly; the position may still be open. "
            "Check the Alpaca paper account.",
            "Paper bot: The share count for XLE at the broker does not match the bot's ledger.",
            "Paper bot: Retrying a stuck exit for AAPL at the new session.",
            "Paper bot: Daily loss stop reached; no new entries today. Open positions are still managed.",
        ])
        self.assertEqual(len(self.ledger.recent_events()), 12)

    def test_hostile_messages_never_reach_slack(self):
        alerter, rec = make()
        self.ledger.observer = alerter.on_ledger_event
        hostile = ("C:\\Users\\owner\\.env PKSECRETKEY123 order 7f3e-11aa-cid t5-xom-1-e "
                   "https://evil.example/steal?k=sk-abc")
        self.ledger.event("error", "exit_failed", hostile)
        self.ledger.event("error", "exit_failed", f"https://evil.example: {hostile}")
        self.ledger.event("error", "protection_failed", f"lowercase: {hostile}")
        self.ledger.event("error", "qty_mismatch", f"TOOLONGSYM: {hostile}")
        self.ledger.event("error", "nightly_failed", hostile)
        alerter.flush(5)
        self.assertEqual(len(rec.texts), 4)  # nightly_failed is not a phone alert
        sent = "\n".join(rec.texts)
        for fragment in ("Users", ".env", "PKSECRET", "7f3e", "t5-", "evil", "sk-abc", "https", "lowercase", "TOOLONG"):
            self.assertNotIn(fragment, sent)
        # "C:\..." has a symbol-shaped head; only that one validated token can ever be taken from the text.
        self.assertIn("The exit for C failed repeatedly", sent)
        self.assertIn("The exit for a position failed repeatedly", sent)
        self.assertIn("The share count for a position at the broker", sent)

    def test_an_observer_that_raises_does_not_break_the_ledger(self):
        def bad(level, kind, message):
            raise RuntimeError("observer broke")
        self.ledger.observer = bad
        self.ledger.event("error", "exit_failed", "XOM: x")
        self.assertEqual(self.ledger.recent_events()[0]["kind"], "exit_failed")


class DailySummaryTests(unittest.TestCase):
    DAY = date(2026, 11, 17)
    STUDY = {"strategies": {"swing_recipe": {"weight": 0.5}, "swing_rsi2": {"weight": 0.5}, "orb": {"weight": 0.0}},
             "scoreboard": "since 2026-09-22: account -0.16% (-$48.57), SPY -4.34%; 139 trades, realized -$42.30",
             "coach": {"notes": "AI NOTES MUST NOT APPEAR"}}

    @staticmethod
    def pos(symbol, qty, pnl=None, strategy="swing_recipe", side="long"):
        return SimpleNamespace(symbol=symbol, qty=qty, planned_qty=qty, pnl=pnl, strategy=strategy, side=side)

    def test_day_with_trades(self):
        text = daily_summary_text(
            self.DAY, entries=[self.pos("XOM", 6), self.pos("AAPL", 0)],
            exits=[self.pos("XLE", 10, 7.0), self.pos("XLF", 5, -11.13)],
            holding=[self.pos("XOM", 6), self.pos("XLE", 18)],
            daily={"end_equity": 29956.56, "pnl": 27.97}, study=self.STUDY, study_ok=True)
        self.assertEqual(text.splitlines(), [
            "Daily summary for Tue Nov 17",
            "Trades: 1 entry, 2 exits (1 winner), realized -$4.13",
            "Account: $29,956.56 (+$27.97 today)",
            "Holding: 6 XOM (swing_recipe), 18 XLE (swing_recipe)",
            "Nightly study: ok. Trading tomorrow: swing_recipe 0.5, swing_rsi2 0.5",
            "Since 2026-09-22: account -0.16% (-$48.57), SPY -4.34%; 139 trades, realized -$42.30",
        ])
        self.assertNotIn("AI NOTES", text)

    def test_flat_day(self):
        text = daily_summary_text(date(2026, 11, 5), entries=[], exits=[], holding=[],
                                  daily={"end_equity": 30000.0, "pnl": None},
                                  study={"strategies": {"orb": {"weight": 0.0}}, "scoreboard": None}, study_ok=True)
        self.assertEqual(text.splitlines(), [
            "Daily summary for Thu Nov 5", "Trades: none", "Account: $30,000.00", "Holding: nothing",
            "Nightly study: ok. Trading tomorrow: nothing is enabled"])
        no_account = daily_summary_text(self.DAY, entries=[], exits=[], holding=[], daily=None, study=None,
                                        study_ok=True)
        self.assertNotIn("Account", no_account)

    def test_failed_study(self):
        text = daily_summary_text(self.DAY, entries=[], exits=[], holding=[self.pos("XOM", 6, side="short")],
                                  daily={"end_equity": 30000.0, "pnl": -12.5}, study=None, study_ok=False)
        self.assertIn("Account: $30,000.00 (-$12.50 today)", text)
        self.assertIn("Holding: short 6 XOM (swing_recipe)", text)
        self.assertIn("Nightly study: FAILED; tomorrow trades on the previous settings.", text)
        self.assertNotIn("Trading tomorrow", text)


class EngineAlertTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)

    def build(self, codes=(), state=None):
        r = selftest.build(state or self.state, step_seconds=10.0)
        self.addCleanup(r.engine.ledger.close)
        alerter, rec = make(codes, clock=r.clock.now)
        r.engine.alerts = alerter
        r.engine.ledger.observer = alerter.on_ledger_event
        return r, alerter, rec

    def texts(self, alerter, rec):
        alerter.flush(5)
        return list(rec.texts)

    def test_engine_constructor_wires_a_real_alerter_only(self):
        r = selftest.build(self.state)
        self.addCleanup(r.engine.ledger.close)
        self.assertIsInstance(r.engine.alerts, NullAlerter)  # the selftest path never alerts
        self.assertIsNone(r.engine.ledger.observer)
        alerter, _ = make()
        engine = Engine(r.engine.s, r.broker, r.engine.md, r.clock, ledger=r.engine.ledger, alerter=alerter)
        self.assertIs(engine.alerts, alerter)
        self.assertEqual(engine.ledger.observer, alerter.on_ledger_event)

    def test_start_and_stop_alerts(self):
        for commit, tag in (("ABCDEF1234567890", " (build abcdef1)"), ("not-a-hash!", "")):
            r, alerter, rec = self.build()
            with mock.patch("trader.engine.signals_module.signal"), \
                    mock.patch.dict(os.environ, {"RENDER_GIT_COMMIT": commit}), \
                    mock.patch.object(r.engine, "tick", side_effect=lambda: setattr(r.engine, "running", False)):
                r.engine.run()
            self.assertEqual(self.texts(alerter, rec), [f"Paper bot: started, paper only, 3 symbols{tag}",
                                                        "Paper bot: stopping (shutdown signal or exit)."])

    def test_ten_failed_ticks_alert_once_and_a_good_tick_resets(self):
        r, alerter, rec = self.build()
        with mock.patch.object(r.engine, "_tick", side_effect=RuntimeError("secret detail C:\\x")), \
                self.assertLogs("trader.engine", "ERROR"):
            for _ in range(12):
                r.engine.tick()
        self.assertEqual(self.texts(alerter, rec), [
            "Paper bot: The trading loop has failed 10 times in a row. It keeps retrying; check the worker log."])
        self.assertEqual(r.engine.tick_failures, 12)
        with mock.patch.object(r.engine, "_tick"):
            r.engine.tick()
        self.assertEqual(r.engine.tick_failures, 0)

    def test_five_failed_fetches_alert_and_recovery_is_reported(self):
        r, alerter, rec = self.build()
        r.engine.day = DayState(session=r.session, store=LiveBarStore(r.session))
        now = r.session.open + timedelta(minutes=30)
        original = r.engine.md.minute_bars
        with mock.patch.object(r.engine.md, "minute_bars", side_effect=AlpacaError("outage", transient=True)), \
                self.assertLogs("trader.engine", "WARNING"):
            for _ in range(4):
                r.engine._fetch_bars(now)
            self.assertEqual(self.texts(alerter, rec), [])
            for _ in range(3):
                r.engine._fetch_bars(now)
        r.engine.md.minute_bars = original
        r.engine._fetch_bars(now)
        r.engine._fetch_bars(now)
        self.assertEqual(self.texts(alerter, rec), [
            "Paper bot: Market data has been unavailable for about 5 minutes during the session.",
            "Paper bot: Market data is back."])
        self.assertEqual(r.engine.fetch_failures, 0)

    def test_a_short_outage_sends_no_recovery_message(self):
        r, alerter, rec = self.build()
        r.engine.day = DayState(session=r.session, store=LiveBarStore(r.session))
        now = r.session.open + timedelta(minutes=30)
        original = r.engine.md.minute_bars
        with mock.patch.object(r.engine.md, "minute_bars", side_effect=AlpacaError("outage", transient=True)), \
                self.assertLogs("trader.engine", "WARNING"):
            r.engine._fetch_bars(now)
        r.engine.md.minute_bars = original
        r.engine._fetch_bars(now)
        self.assertEqual(self.texts(alerter, rec), [])

    SWING_MISSED = ("Paper bot: Today's end-of-day swing check did not run, so no swing exits or entries were "
                    "evaluated today.")

    def close_out(self, r, alerter, rec):
        """Replay the close-out of the rehearsal session (as after a restart past the close)."""
        r.clock.set(r.session.close + timedelta(minutes=5))
        r.engine.day = DayState(session=r.session, store=LiveBarStore(r.session))
        r.engine._after_close(r.clock.now())
        return [t for t in self.texts(alerter, rec) if "swing check" in t]

    def test_first_tracked_session_sends_no_missed_swing_alert(self):
        r, alerter, rec = self.build()
        self.assertEqual(self.close_out(r, alerter, rec), [])
        self.assertEqual(r.engine.ledger.kv_get("swing_tracking_since"), r.session.day.isoformat())
        # A later replay of a session with no check now alerts.
        self.assertEqual(self.close_out(r, alerter, rec), [self.SWING_MISSED])

    def test_missed_swing_check_alerts_at_the_close(self):
        r, alerter, rec = self.build()
        r.engine.ledger.kv_set("swing_tracking_since", "2026-09-01")
        with mock.patch.object(r.engine.md, "latest_prices", side_effect=AlpacaError("no quotes", transient=True)), \
                self.assertLogs("trader.engine", "WARNING"):
            selftest.run_day(r)
        sent = self.texts(alerter, rec)
        missed = [t for t in sent if "swing check did not run" in t]
        self.assertEqual(missed, [self.SWING_MISSED])
        self.assertNotIn("3:45", "\n".join(sent))

    def test_completed_swing_check_then_restart_does_not_alert_and_summary_is_sent_once(self):
        r, alerter, rec = self.build()
        r.engine.ledger.kv_set("swing_tracking_since", "2026-09-01")
        selftest.run_day(r)
        self.assertTrue(r.engine.ledger.kv_get(f"swing_done:{r.session.day.isoformat()}"))
        sent = self.texts(alerter, rec)
        self.assertFalse(any("swing check" in t for t in sent))
        summaries = [t for t in sent if t.startswith("Paper bot: Daily summary for Wed Sep 23")]
        self.assertEqual(len(summaries), 1)
        self.assertIn("Nightly study: ok.", summaries[0])
        self.assertTrue(r.engine.ledger.kv_get(f"summary_sent:{r.session.day.isoformat()}"))
        # A restart after the close: a new engine on the same ledger replays the close-out.
        alerter2, rec2 = make(clock=r.clock.now)
        engine = Engine(r.engine.s, r.broker, r.engine.md, r.clock, ledger=r.engine.ledger, alerter=alerter2,
                        nightly=lambda e, s: {"headline": "x"})
        engine.tick()
        engine.alerts.flush(5)
        self.assertIsNotNone(engine.day)
        self.assertTrue(engine.day and engine.day.closed_out)
        self.assertEqual(rec2.texts, [])
        engine._send_daily_summary(r.session, study_ok=True)  # guarded by the ledger
        engine.alerts.flush(5)
        self.assertEqual(rec2.texts, [])

    def test_failed_study_sends_the_summary_after_the_last_attempt(self):
        r, alerter, rec = self.build()

        def broken(engine, session):
            raise ValueError("C:\\secret\\path sk-abc")
        r.engine.nightly = broken
        now = r.session.close + timedelta(minutes=30)
        r.clock.set(now)
        r.engine._session_for(now)
        with self.assertLogs("trader.engine", "WARNING"):
            r.engine._catch_up_nightly(now)
            self.assertEqual([t for t in self.texts(alerter, rec) if "Daily summary" in t], [])
            r.engine._catch_up_nightly(now)
            r.engine._catch_up_nightly(now)
        sent = self.texts(alerter, rec)
        summaries = [t for t in sent if "Daily summary" in t]
        self.assertEqual(len(summaries), 1)
        self.assertIn("Nightly study: FAILED; tomorrow trades on the previous settings.", summaries[0])
        self.assertEqual(len(sent), 1)  # the failed attempts themselves send nothing; the summary reports it
        self.assertIsNone(r.engine.busy_until)
        self.assertNotIn("secret", "\n".join(sent))
        self.assertNotIn("sk-abc", "\n".join(sent))

    def test_engine_is_marked_busy_during_the_study_and_cleared_after(self):
        for fails in (False, True):
            with self.subTest(fails=fails):
                state = self.state / ("failed" if fails else "ok")
                r, _, _ = self.build(state=state)
                now = r.session.close + timedelta(minutes=30)
                r.clock.set(now)
                r.engine._session_for(now)
                seen = {}

                def study(engine, session):
                    seen["busy_until"] = engine.busy_until
                    seen["status"] = json.loads((state / "status.json").read_text())
                    if fails:
                        raise ValueError("boom")
                    return {"headline": "ok"}
                r.engine.nightly = study
                with self.assertLogs("trader.engine", "INFO"):
                    r.engine._catch_up_nightly(now)
                self.assertEqual(seen["busy_until"], now + timedelta(minutes=45))
                # The forced status write happened before the study started.
                self.assertEqual(seen["status"]["busy_until"], iso(now + timedelta(minutes=45)))
                self.assertEqual(seen["status"]["updated_at"], iso(now))
                self.assertIsNone(r.engine.busy_until)
                self.assertIsNone(r.engine.status(now)["busy_until"])
                self.assertTrue(alerts.status_is_fresh(state, now + timedelta(minutes=40)))
                self.assertFalse(alerts.status_is_fresh(state, now + timedelta(minutes=46)))

    def start_once(self, r):
        """One process start and stop (a fresh alerter each time, as after a real restart)."""
        alerter, rec = make(clock=r.clock.now)
        r.engine.alerts = alerter
        r.engine.running = True
        with mock.patch("trader.engine.signals_module.signal"), \
                mock.patch.dict(os.environ, {"RENDER_GIT_COMMIT": ""}), \
                mock.patch.object(r.engine, "tick", side_effect=lambda: setattr(r.engine, "running", False)):
            r.engine.run()
        return self.texts(alerter, rec)

    def test_restart_alerts_mute_after_five_starts_a_day(self):
        r, _, _ = self.build()
        normal = ["Paper bot: started, paper only, 3 symbols", "Paper bot: stopping (shutdown signal or exit)."]
        for _ in range(5):
            self.assertEqual(self.start_once(r), normal)
        self.assertEqual(self.start_once(r), ["Paper bot: The bot has restarted more than 5 times today; further "
                                              "restart alerts are muted until tomorrow."])
        self.assertEqual(self.start_once(r), [])
        r.clock.set(r.clock.now() + timedelta(days=1))  # a new New York day resets the count
        self.assertEqual(self.start_once(r), normal)

    def test_a_ledger_problem_still_sends_the_start_alert(self):
        r, _, _ = self.build()
        with mock.patch.object(r.engine.ledger, "kv_get", side_effect=sqlite3.OperationalError("locked")), \
                self.assertLogs("trader.engine", "WARNING") as logs:
            sent = self.start_once(r)
        self.assertEqual(sent, ["Paper bot: started, paper only, 3 symbols",
                                "Paper bot: stopping (shutdown signal or exit)."])
        self.assertIn("start count unavailable: OperationalError", "\n".join(logs.output))

    def test_a_summary_failure_does_not_affect_the_study(self):
        r, alerter, rec = self.build()
        now = r.session.close + timedelta(minutes=30)
        r.clock.set(now)
        r.engine._session_for(now)
        learning_dir(self.state).mkdir(parents=True, exist_ok=True)
        with mock.patch("trader.engine.daily_summary_text", side_effect=RuntimeError("bad")), \
                self.assertLogs("trader.engine", "WARNING") as logs:
            r.engine._catch_up_nightly(now)
        self.assertEqual((r.engine.ledger.daily(r.session.day) or {}).get("nightly_done"), 1)
        self.assertIn("daily summary failed: RuntimeError", "\n".join(logs.output))


class FakeRelay:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)

    def post_status(self, document, observed_at):
        if not self.outcomes:
            raise SystemExit  # ends the relay thread quietly
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return "ok"


class RelayAlertTests(unittest.TestCase):
    def run_relay(self, outcomes):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        state = Path(tmp.name) / "trader"
        state.mkdir()
        (state / "status.json").write_text(json.dumps({"updated_at": iso(T0), "phase": "open"}))
        steps = itertools.count()
        alerter, rec = make([], clock=lambda: T0 + timedelta(minutes=31 * next(steps)))
        with mock.patch.object(sites_relay.SiteRelay, "from_environment", return_value=FakeRelay(outcomes)), \
                mock.patch.object(sites_relay, "time", SimpleNamespace(sleep=lambda seconds: None)), \
                self.assertLogs("trader.sites_relay", "INFO"):
            thread = sites_relay.start(state, interval=60.0, alerter=alerter)
            assert thread is not None
            thread.join(30)
        self.assertFalse(thread.is_alive())
        alerter.flush(5)
        return rec.texts

    def test_alerts_at_30_failures_and_recovery(self):
        fail = RelayError("Site answered HTTP 503 (overloaded)")
        texts = self.run_relay([fail] * 29 + ["ok"] + [fail] * 30 + ["ok"])
        self.assertEqual(texts, ["Paper bot: Dashboard updates have failed for about 30 minutes "
                                 "(Site answered HTTP 503 (overloaded)).",
                                 "Paper bot: Dashboard updates are working again."])

    def test_repeats_every_1440_further_failures_with_the_real_duration(self):
        texts = self.run_relay([OSError("disk")] * (30 + 1440 * 2) + [KeyError("x")])
        self.assertEqual(texts, ["Paper bot: Dashboard updates have failed for about 30 minutes (OSError).",
                                 "Paper bot: Dashboard updates have failed for about 24 hours (OSError).",
                                 "Paper bot: Dashboard updates have failed for about 48 hours (OSError)."])

    def test_outage_text(self):
        self.assertEqual(sites_relay.outage_text(30 * 60), "about 30 minutes")
        self.assertEqual(sites_relay.outage_text(119 * 60), "about 119 minutes")
        self.assertEqual(sites_relay.outage_text(120 * 60), "about 2 hours")
        self.assertEqual(sites_relay.outage_text(1470 * 60), "about 24 hours")


class HeartbeatTests(unittest.TestCase):
    URL = "https://hc-ping.com/abc-123"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)
        self.pings: list[tuple[str, float]] = []

    def transport(self, url, timeout):
        self.pings.append((url, timeout))
        return 200

    def write(self, text):
        (self.state / "status.json").write_text(text)

    def test_pings_only_when_status_is_fresh(self):
        self.assertIsNone(heartbeat_once(self.state, self.URL, self.transport, T0))  # missing
        self.write("{not json")
        self.assertIsNone(heartbeat_once(self.state, self.URL, self.transport, T0))
        self.write(json.dumps({"updated_at": "yesterday"}))
        self.assertIsNone(heartbeat_once(self.state, self.URL, self.transport, T0))
        self.write(json.dumps({"updated_at": iso(T0 - timedelta(seconds=181))}))
        self.assertIsNone(heartbeat_once(self.state, self.URL, self.transport, T0))
        self.assertEqual(self.pings, [])
        self.write(json.dumps({"updated_at": iso(T0 - timedelta(seconds=30))}))
        self.assertEqual(heartbeat_once(self.state, self.URL, self.transport, T0), 200)
        self.assertEqual(self.pings, [(self.URL, 8.0)])

    def test_busy_status_counts_as_fresh_within_bounds(self):
        updated = T0 - timedelta(minutes=20)

        def fresh(busy_until):
            self.write(json.dumps({"updated_at": iso(updated), "busy_until": busy_until}))
            return heartbeat_once(self.state, self.URL, self.transport, T0) is not None
        self.assertTrue(fresh(iso(updated + timedelta(minutes=45))))  # the nightly study is running
        self.assertFalse(fresh(iso(T0 - timedelta(seconds=1))))  # the study overran its busy window
        self.assertFalse(fresh(iso(updated + timedelta(minutes=61))))  # absurdly far ahead
        self.assertFalse(fresh(iso(updated + timedelta(days=365))))
        self.assertFalse(fresh(None))
        self.assertFalse(fresh("not a time"))
        self.assertFalse(fresh(12345))
        self.assertEqual(len(self.pings), 1)

    def test_thread_pings_and_contains_failures(self):
        self.assertIsNone(start_heartbeat(self.state, None))
        self.write(json.dumps({"updated_at": iso(datetime.now(UTC))}))
        stop = threading.Event()
        self.addCleanup(stop.set)
        pinged = threading.Event()

        def ping(url, timeout):
            pinged.set()
            raise OSError(f"cannot reach {url}")
        with self.assertLogs("trader.alerts", "WARNING") as logs:
            thread = start_heartbeat(self.state, self.URL, interval=0.01, transport=ping, stop=stop)
            self.assertTrue(pinged.wait(5))
            time.sleep(0.1)
            stop.set()
            assert thread is not None
            thread.join(5)
        warnings = [r.getMessage() for r in logs.records if r.levelname == "WARNING"]
        self.assertEqual(warnings, ["heartbeat ping failed (OSError)"])  # at most one an hour
        self.assertNotIn("hc-ping", "\n".join(logs.output))


class WiringTests(unittest.TestCase):
    def test_cmd_run_builds_the_alerter_and_heartbeat_even_without_the_dashboard(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(state_dir=Path(tmp), slack_webhook_url=HOOK, heartbeat_url="https://hc-ping.com/x")
            for no_dashboard in (True, False):
                with self.subTest(no_dashboard=no_dashboard), \
                        mock.patch.object(cli, "_settings", return_value=settings), \
                        mock.patch.object(cli, "setup_logging"), \
                        mock.patch.object(cli, "_live_stack", return_value=(None, "broker", "md")), \
                        mock.patch("trader.engine.Engine") as engine_cls, \
                        mock.patch("trader.alerts.start_heartbeat") as heartbeat, \
                        mock.patch("trader.dashboard.serve"), \
                        mock.patch("trader.sites_relay.start") as relay:
                    args = SimpleNamespace(no_dashboard=no_dashboard, verbose=False)
                    self.assertEqual(cli.cmd_run(args), 0)
                    alerter = engine_cls.call_args.kwargs["alerter"]
                    self.assertIsInstance(alerter, Alerter)
                    heartbeat.assert_called_once_with(settings.state_dir, settings.heartbeat_url)
                    engine_cls.return_value.run.assert_called_once()
                    if no_dashboard:
                        relay.assert_not_called()
                    else:
                        self.assertIs(relay.call_args.kwargs["alerter"], alerter)

    def test_selftest_creates_no_real_alerter_or_heartbeat(self):
        with mock.patch.object(alerts.Alerter, "__init__", side_effect=AssertionError("real alerter")), \
                mock.patch.object(alerts, "start_heartbeat", side_effect=AssertionError("heartbeat")), \
                mock.patch("builtins.print"):
            self.assertEqual(selftest.main(), 0)


if __name__ == "__main__":
    unittest.main()
