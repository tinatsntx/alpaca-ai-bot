"""The AI coach's path from a proposed setting to a paper trial and back."""

import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

from trader import learning
from trader.broker import FakeBroker
from trader.config import Settings
from trader.data import FakeMarketData
from trader.learning import (
    TRIAL_TRADES,
    TRIAL_WEIGHT_CAP,
    judge_proposal,
    learning_dir,
    load_current,
    load_variants,
    params_key,
    run_nightly,
    select_params,
    settle_trials,
    variants_path,
)
from trader.ledger import Ledger
from trader.sim import synthetic_daily, synthetic_day
from trader.strategies import ALL, clean_params
from trader.timeutil import FakeClock, Session

LAST = date(2026, 9, 22)
AI_SETTING = {"band_k": 2.2, "stop_atr": 1.75}  # inside the bounds, not in the declared grid


class BoundsTests(unittest.TestCase):
    def test_every_default_and_grid_setting_is_inside_its_bounds(self):
        for name, strat in ALL.items():
            for params in (strat.defaults, *strat.grid):
                self.assertEqual(params_key(clean_params(strat, params) or {}), params_key(params), name)

    def test_values_are_coerced_from_text_and_checked(self):
        rev, late = ALL["vwap_reversion"], ALL["late_momentum"]
        self.assertEqual(clean_params(rev, {"band_k": "2.2", "stop_atr": "1.75"}), AI_SETTING)
        self.assertIsNone(clean_params(rev, {"band_k": "9", "stop_atr": "1"}))  # above the bound
        self.assertIsNone(clean_params(rev, {"band_k": "2"}))  # a setting is missing
        self.assertIsNone(clean_params(rev, {"band_k": 2, "stop_atr": 1, "size": 9}))  # unknown setting
        self.assertEqual(clean_params(late, {"threshold_bps": "40", "confirm_vwap": "false"}),
                         {"threshold_bps": 40, "confirm_vwap": False})
        self.assertIsNone(clean_params(late, {"threshold_bps": 40.5, "confirm_vwap": False}))  # whole numbers only
        self.assertIsNone(clean_params(late, {"threshold_bps": 40, "confirm_vwap": 1}))
        self.assertIsNone(clean_params(rev, {"band_k": True, "stop_atr": 1.0}))
        self.assertIsNone(clean_params(rev, {"band_k": float("nan"), "stop_atr": 1.0}))

    def test_engine_settings_accept_ai_settings_but_not_out_of_bounds_ones(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            learning_dir(state).mkdir()
            (learning_dir(state) / "current.json").write_text(json.dumps({
                "as_of": "2026-09-22",
                "strategies": {"vwap_reversion": {"params": AI_SETTING, "weight": 0.5},
                               "orb": {"params": {**ALL["orb"].defaults, "range_minutes": 240}, "weight": 1}}}))
            doc = load_current(state)
            self.assertEqual(doc["strategies"]["vwap_reversion"]["params"], AI_SETTING)
            self.assertEqual(doc["strategies"]["orb"]["params"], ALL["orb"].defaults)


def _fake_metrics(trades: int, t_stat: float) -> dict:
    return {"trades": trades, "t_stat": t_stat, "exp_bps": t_stat / 10}


class SelectionTests(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch("trader.learning.metrics", side_effect=lambda m: m)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.strat = ALL["vwap_reversion"]

    def pick(self, scores: dict, **kwargs) -> dict:
        def evaluate(params):
            return _fake_metrics(40, scores.get(params_key(params), 0.0))
        return select_params(self.strat, evaluate, evaluate, **kwargs)

    def test_ai_settings_join_the_candidates(self):
        res = self.pick({params_key(AI_SETTING): 5.0}, extra=[AI_SETTING])
        self.assertEqual(res["params"], AI_SETTING)
        self.assertEqual(res["variants_tested"], len(self.strat.grid) + 2)  # grid + default + the AI setting

    def test_the_current_setting_is_kept_unless_another_is_clearly_better(self):
        current = self.strat.grid[0]
        close = {params_key(current): 1.0, params_key(self.strat.grid[1]): 1.3}
        res = self.pick(close, incumbent=current)
        self.assertEqual((res["params"], res["kept_current"]), (current, True))
        clearly = {params_key(current): 1.0, params_key(self.strat.grid[1]): 2.0}
        self.assertEqual(self.pick(clearly, incumbent=current)["params"], self.strat.grid[1])

    def test_a_retired_or_unknown_incumbent_falls_back_to_the_default(self):
        res = self.pick({}, incumbent={"band_k": 3.3, "stop_atr": 2.9})
        self.assertEqual(res["params"], self.strat.defaults)


class JudgeTests(unittest.TestCase):
    current = {"train": {"trades": 100, "t_stat": 1.0, "exp_bps": 0.1}, "test": {"trades": 40, "exp_bps": 0.2}}

    def reason(self, train: dict, test: dict, current: dict | None = None) -> str:
        return judge_proposal(train, test, current or self.current) or "adopted"

    def test_adopts_only_what_wins_on_both_windows_and_makes_money(self):
        good_train = {"trades": 90, "t_stat": 1.2, "exp_bps": 0.2}
        self.assertEqual(self.reason(good_train, {"trades": 30, "exp_bps": 0.5}), "adopted")
        self.assertIn("older sessions", self.reason({"trades": 90, "t_stat": 0.5, "exp_bps": 0.0},
                                                    {"trades": 30, "exp_bps": 0.5}))
        self.assertIn("did not make money", self.reason(good_train, {"trades": 30, "exp_bps": -0.1}))
        self.assertIn("not better", self.reason(good_train, {"trades": 30, "exp_bps": 0.15}))
        self.assertIn("too few trades", self.reason(good_train, {"trades": 6, "exp_bps": 0.5}))
        self.assertIn("too few trades", self.reason({"trades": 3, "t_stat": 9.0, "exp_bps": 5.0},
                                                    {"trades": 30, "exp_bps": 0.5}))

    def test_a_benched_strategy_can_come_back_only_with_a_profitable_recent_result(self):
        benched = {"train": {"trades": 300, "t_stat": -2.0, "exp_bps": -0.6},
                   "test": {"trades": 200, "exp_bps": -1.2}}
        train = {"trades": 250, "t_stat": -1.0, "exp_bps": -0.2}
        self.assertIn("did not make money", self.reason(train, {"trades": 150, "exp_bps": -0.4}, benched))
        self.assertEqual(self.reason(train, {"trades": 150, "exp_bps": 0.3}, benched), "adopted")


def _close_trades(ledger: Ledger, strategy: str, day: date, pnls: list[float]) -> None:
    ledger.upsert_daily(day, start_equity=30_000.0)
    for i, pnl in enumerate(pnls):
        pos = ledger.add_pending(symbol="AAA", side="long", strategy=strategy, style="intraday", planned_qty=10,
                                 entry_cid=f"{strategy}-{day}-{i}", entry_limit=100.0, stop=99.0, target=102.0,
                                 session_date=day, weight=0.5, signal={})
        ledger.update(pos, status="closed", qty=10, pnl=pnl, entry_price=100.0, exit_price=100.0 + pnl / 10,
                      closed_at=f"{day.isoformat()}T19:00:00Z")


def _trial(since: str) -> dict:
    return {"params": AI_SETTING, "status": "trial", "added": since, "why": "", "trial_since": since,
            "paper_trades": 0, "paper_exp_bps": 0.0, "decided": None, "note": ""}


class TrialTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = Ledger(Path(self.tmp.name) / "t.sqlite3")
        self.addCleanup(self.ledger.close)

    def test_enough_paper_trades_that_do_not_lose_money_keep_the_setting(self):
        _close_trades(self.ledger, "vwap_reversion", LAST, [6.0] * 8 + [-3.0] * (TRIAL_TRADES - 8))
        found = {"vwap_reversion": [_trial("2026-09-21")]}
        settle_trials(found, self.ledger, LAST)
        v = found["vwap_reversion"][0]
        self.assertEqual((v["status"], v["paper_trades"], v["decided"]), ("proven", TRIAL_TRADES, "2026-09-22"))

    def test_losing_paper_trials_are_retired(self):
        _close_trades(self.ledger, "vwap_reversion", LAST, [-4.0] * TRIAL_TRADES)
        found = {"vwap_reversion": [_trial("2026-09-21")]}
        settle_trials(found, self.ledger, LAST)
        self.assertEqual(found["vwap_reversion"][0]["status"], "retired")
        self.assertIn("lost", found["vwap_reversion"][0]["note"])

    def test_trades_before_the_trial_or_too_few_trades_decide_nothing(self):
        _close_trades(self.ledger, "vwap_reversion", LAST, [-4.0] * TRIAL_TRADES)
        found = {"vwap_reversion": [_trial("2026-09-22")]}  # trial starts with the next session
        settle_trials(found, self.ledger, LAST)
        self.assertEqual((found["vwap_reversion"][0]["status"], found["vwap_reversion"][0]["paper_trades"]),
                         ("trial", 0))

    def test_saved_settings_are_sanitized_on_load(self):
        state = Path(self.tmp.name)
        learning_dir(state).mkdir()
        variants_path(state).write_text(json.dumps({
            "found": {"vwap_reversion": [_trial("2026-09-21"), {**_trial("x"), "params": {"band_k": 99, "stop_atr": 1}},
                                         {**_trial("2026-09-21"), "status": "live"}],
                      "made_up": [_trial("2026-09-21")]},
            "rejected": {"orb": [{"params": ALL["orb"].defaults, "night": "2026-09-20", "reason": "worse"}] * 30}}))
        loaded = load_variants(state)
        self.assertEqual([v["params"] for v in loaded["found"]["vwap_reversion"]], [AI_SETTING])
        self.assertNotIn("made_up", loaded["found"])
        self.assertEqual(len(loaded["rejected"]["orb"]), learning.MAX_REJECTED_MEMORY)
        variants_path(state).write_text("{broken")
        self.assertEqual(load_variants(state), {"found": {}, "rejected": {}, "lab": {"tested": 0, "passed": 0}})


class ProposingCoach:
    def __init__(self, settings: dict):
        self.settings = settings
        self.memory = None

    def review(self, session, results, ledger, memory=None):
        self.memory = memory
        return {"notes": "try a slightly wider stop", "model": "gpt-6-sol", "effort": "high", "output_tokens": 900,
                "proposals": [{"strategy": "vwap_reversion", "settings": self.settings, "why": "wider stop"},
                              {"strategy": "vwap_reversion", "settings": {"band_k": "2.3", "stop_atr": "1.1"},
                               "why": "second idea"},
                              {"strategy": "orb", "settings": {"range_minutes": "999"}, "why": "bad"}]}


class NightlyAdoptionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name)
        clock = FakeClock(Session.regular(LAST).close + timedelta(hours=1))
        self.broker = FakeBroker(clock)
        symbols = ("AAA", "SPY")
        sessions = [Session.from_calendar_row(r) for r in self.broker.calendar(LAST - timedelta(days=45), LAST)]
        minute = {s: [] for s in symbols}
        for i, sess in enumerate(sessions):
            for j, s in enumerate(symbols):
                minute[s].extend(synthetic_day(sess, 100 + 5 * j, ("breakout_up", "chop")[(i + j) % 2],
                                               seed=i * 7 + j))
        daily = {s: synthetic_daily(s, LAST, n=480, seed=j) for j, s in enumerate(symbols)}
        self.md = FakeMarketData(clock, minute, daily)
        self.settings = Settings(state_dir=self.state, universe=symbols, intraday_research_days=30,
                                 intraday_test_days=10, dashboard_port=0, day_trading=True)

    def night(self, coach) -> None:
        ledger = Ledger(self.state / "t.sqlite3")
        try:
            run_nightly(self.settings, self.md, self.broker, ledger, Session.regular(LAST), coach=coach)
        finally:
            ledger.close()

    def test_a_confirmed_proposal_trades_at_half_size_and_stays_a_candidate(self):
        coach = ProposingCoach({"band_k": "2.2", "stop_atr": "1.75"})
        with mock.patch("trader.learning.judge_proposal", return_value=None):
            self.night(coach)
        current = load_current(self.state)
        rev = current["strategies"]["vwap_reversion"]
        self.assertEqual(rev["params"], AI_SETTING)
        self.assertLessEqual(rev["weight"], TRIAL_WEIGHT_CAP)
        self.assertEqual(current["coach"]["adopted"], 1)
        self.assertEqual(current["ai_settings"], {"trial": 1, "proven": 0, "retired": 0})
        found = load_variants(self.state)["found"]["vwap_reversion"]
        self.assertEqual((found[0]["params"], found[0]["status"], found[0]["trial_since"]),
                         (AI_SETTING, "trial", LAST.isoformat()))
        report = (self.state / "reports" / "latest.md").read_text(encoding="utf-8")
        self.assertIn("adopted for a half-size paper trial", report)
        self.assertIn("one change per strategy per night", report)
        self.assertIn("outside the allowed bounds", report)
        self.assertIn("## Settings the AI has found", report)
        # The next night the setting is tested again alongside the declared grid,
        # and the coach is told what it found before.
        next_coach = ProposingCoach({"band_k": "2.2", "stop_atr": "1.75"})
        self.night(next_coach)
        history = json.loads((learning_dir(self.state) / "history" / f"{LAST}.json").read_text(encoding="utf-8"))
        tested = {params_key(row["params"]) for row in history["detail"]["vwap_reversion"]["grid"]}
        self.assertIn(params_key(AI_SETTING), tested)
        memory = next_coach.memory or {}
        self.assertEqual(memory["ai_variants"]["vwap_reversion"][0]["params"], AI_SETTING)

    def test_a_rejected_proposal_is_remembered_and_not_retested(self):
        with mock.patch("trader.learning.judge_proposal", return_value="worse than the current setting"):
            self.night(ProposingCoach({"band_k": "2.2", "stop_atr": "1.75"}))
        rejected = load_variants(self.state)["rejected"]["vwap_reversion"]
        self.assertEqual(rejected[0]["params"], AI_SETTING)
        self.assertEqual(load_current(self.state)["coach"]["adopted"], 0)
        self.night(ProposingCoach({"band_k": "2.2", "stop_atr": "1.75"}))
        report = (self.state / "reports" / "latest.md").read_text(encoding="utf-8")
        self.assertIn(f"not tried: rejected on {LAST}", report)


if __name__ == "__main__":
    unittest.main()
