import json
import random
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

from trader import lab
from trader.broker import FakeBroker
from trader.config import Settings
from trader.data import FakeMarketData
from trader.history import WARMUP_BARS
from trader.learning import (
    TRIAL_WEIGHT_CAP,
    learning_dir,
    load_current,
    load_variants,
    recipe_slot,
    run_nightly,
    variants_path,
)
from trader.ledger import Ledger
from trader.sim import synthetic_daily, synthetic_day
from trader.strategies import LONG, SWING, Choice, clean_params
from trader.timeutil import FakeClock, Session

END = date(2026, 9, 22)
RECIPE = SWING["swing_recipe"]
BREAKOUT = {**RECIPE.defaults, "setup": "channel_break", "setup_len": 20, "trend_filter": "none", "side": "both",
            "exit": "channel_exit", "exit_len": 10, "stop_atr": 2.0, "max_hold": 30}


def random_recipe(rng: random.Random) -> dict:
    recipe = {}
    for key, bound in RECIPE.bounds.items():
        if isinstance(bound, Choice):
            recipe[key] = rng.choice(bound.values)
        elif bound.integer:
            recipe[key] = rng.randint(int(bound.lo), int(bound.hi))
        else:
            recipe[key] = round(rng.uniform(bound.lo, bound.hi), 2)
    cleaned = clean_params(RECIPE, recipe)
    assert cleaned is not None
    return cleaned


def market(n: int = 1600) -> dict:
    names = ("SPY", "QQQ", "AAA", "BBB", "CCC", "DDD")
    return {s: synthetic_daily(s, END, n=n, start_price=50 + 10 * i, drift=0.0004, vol=0.015, seed=7 + i)
            for i, s in enumerate(names)}


class RecipeStrategyTests(unittest.TestCase):
    def test_random_recipes_are_causal_and_well_formed(self):
        rng = random.Random(3)
        daily = synthetic_daily("AAA", END, n=420, seed=5, drift=0.0003)
        for _ in range(60):
            recipe = random_recipe(rng)
            full = RECIPE.entries(daily, recipe)
            for e in full[:6]:
                self.assertIn(e, RECIPE.entries(daily.slice(0, e.index + 1), recipe), recipe)
                self.assertTrue((e.stop < daily.c[e.index]) if e.side == LONG else (e.stop > daily.c[e.index]))
            if recipe["side"] == "long":
                self.assertTrue(all(e.side == LONG for e in full))
            for t in (300, 350, 410):  # exits only look at bars up to t
                entry = t - 3
                self.assertEqual(RECIPE.should_exit(daily, t, LONG, entry, recipe),
                                 RECIPE.should_exit(daily.slice(0, t + 1), t, LONG, entry, recipe), recipe)

    def test_every_setup_and_exit_produces_trades_somewhere(self):
        daily = synthetic_daily("AAA", END, n=900, seed=11, vol=0.02)
        for setup in RECIPE.bounds["setup"].values:  # type: ignore[union-attr]
            recipe = {**RECIPE.defaults, "setup": setup, "setup_len": 10, "rsi_level": 30, "momentum_pct": 3.0,
                      "trend_filter": "none", "side": "both"}
            self.assertTrue(RECIPE.entries(daily, recipe), setup)
        for rule in RECIPE.bounds["exit"].values:  # type: ignore[union-attr]
            recipe = {**RECIPE.defaults, "exit": rule, "exit_len": 3, "max_hold": 60}
            exits = [RECIPE.should_exit(daily, t, LONG, t - 5, recipe) for t in range(300, 400)]
            self.assertEqual(any(exits), rule != "time_only", rule)

    def test_the_slot_never_trades_before_a_recipe_passes(self):
        self.assertEqual(RECIPE.default_weight, 0.0)
        with tempfile.TemporaryDirectory() as tmp:
            self.assertNotIn("swing_recipe", load_current(Path(tmp))["strategies"])
            learning_dir(Path(tmp)).mkdir()
            (learning_dir(Path(tmp)) / "current.json").write_text(json.dumps(
                {"as_of": "2026-09-22", "strategies": {"swing_recipe": {"params": RECIPE.defaults}}}))
            self.assertEqual(load_current(Path(tmp))["strategies"]["swing_recipe"]["weight"], 0.0)


class LabJudgeTests(unittest.TestCase):
    def test_splits_history_and_hides_the_held_back_numbers(self):
        data = lab.prepare(market())
        assert data is not None
        self.assertEqual(len(data.held_back), lab.HELD_BACK_DAYS)
        self.assertLess(int(data.search[-1]), int(data.held_back[0]))
        result = lab.evaluate(data, BREAKOUT)
        self.assertGreater(result["search"]["trades"], 0)
        self.assertEqual(set(lab.search_summary(result)), set(result["search"]) | {"etf_trades", "etf_equity_bps"})
        self.assertNotIn("held_back", json.dumps(lab.search_summary(result)))
        self.assertIsNone(lab.prepare({"SPY": synthetic_daily("SPY", END, n=WARMUP_BARS + 300)}))
        self.assertIsNone(lab.prepare({"AAA": synthetic_daily("AAA", END, n=1600)}))

    def _result(self, **changes) -> dict:
        good = {"trades": 80, "win_rate": 0.55, "equity_bps": 6.0, "t_stat": 2.5, "per_year": 0.08,
                "max_drawdown": 0.1, "money_at_work": 0.4, "same_money_spy_per_year": 0.05}
        search = {**good, **{k[2:]: v for k, v in changes.items() if k.startswith("s_")}}
        etfs = {**good, "trades": 30, **{k[2:]: v for k, v in changes.items() if k.startswith("e_")}}
        held = {**good, "trades": 20, **{k[2:]: v for k, v in changes.items() if k.startswith("h_")}}
        return {"search": search, "search_etfs": etfs, "held_back": held}

    def test_pass_and_every_way_to_fail(self):
        self.assertEqual(lab.judge(self._result()), (None, None))
        cases = {
            "too few trades in the ten-year search period": {"s_trades": 39},
            "not clearly profitable": {"s_t_stat": 1.9},
            "did not beat the same money held in SPY in the search period": {"s_per_year": 0.04},
            "did not make money on the six ETFs alone": {"e_equity_bps": -0.5},
            "too few trades on the six ETFs alone in the search period (9, needs 10)": {"e_trades": 9},
            "too few trades (9)": {"h_trades": 9},
            "lost money per trade": {"h_equity_bps": -0.1},
            "held-back final two years: did not beat": {"h_per_year": 0.05},
        }
        for needle, change in cases.items():
            owner, coach = lab.judge(self._result(**change))
            self.assertIn(needle, owner or "", needle)
            if needle.startswith(("too few trades (", "lost money", "held-back")):
                self.assertEqual(coach, lab.HELD_BACK_FAILURE)  # no held-back numbers for the AI
            else:
                self.assertEqual(coach, owner)


class FakeLedger:
    def __init__(self, open_strategies=()):
        self.open = [type("P", (), {"strategy": s})() for s in open_strategies]

    def active_positions(self):
        return self.open


class RecipeSlotTests(unittest.TestCase):
    session = Session.regular(END)

    def variant(self, params, status="trial"):
        return {"params": params, "status": status, "added": "2026-09-20", "why": "", "trial_since": None,
                "paper_trades": 3, "paper_exp_bps": 1.5, "decided": None, "note": "",
                "lab": {"trades": 90, "win_rate": 0.5, "equity_bps": 7.0}}

    def test_idle_trial_active_and_winding_down(self):
        idle = recipe_slot({}, {}, FakeLedger(), self.session)
        self.assertEqual((idle["weight"], idle["status"]), (0.0, "empty"))
        trial = recipe_slot({"swing_recipe": [self.variant(BREAKOUT)]}, {}, FakeLedger(), self.session)
        self.assertEqual((trial["params"], trial["weight"], trial["status"]), (BREAKOUT, TRIAL_WEIGHT_CAP, "trial"))
        self.assertEqual(trial["train"]["trades"], 90)
        kept = recipe_slot({"swing_recipe": [self.variant(BREAKOUT, "proven")]}, {}, FakeLedger(), self.session)
        self.assertEqual((kept["weight"], kept["status"]), (1.0, "active"))
        older = dict(RECIPE.defaults)
        winding = recipe_slot({}, {"swing_recipe": {"params": older}}, FakeLedger(["swing_recipe"]), self.session)
        self.assertEqual((winding["params"], winding["weight"], winding["status"]), (older, 0.0, "winding down"))


class ProposingCoach:
    def __init__(self, recipe: dict):
        self.recipe = recipe
        self.memory = None

    def review(self, session, results, ledger, memory=None):
        self.memory = memory
        settings = {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in self.recipe.items()}
        return {"notes": "try a breakout recipe", "model": "gpt-6-sol", "effort": "high", "output_tokens": 700,
                "proposals": [{"strategy": "swing_recipe", "settings": settings, "why": "trend"}]}


class NightlyLabTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name)
        clock = FakeClock(Session.regular(END).close + timedelta(hours=1))
        self.broker = FakeBroker(clock)
        symbols = ("AAA", "SPY")
        sessions = [Session.from_calendar_row(r) for r in self.broker.calendar(END - timedelta(days=45), END)]
        minute = {s: [] for s in symbols}
        for i, sess in enumerate(sessions):
            for j, s in enumerate(symbols):
                minute[s].extend(synthetic_day(sess, 100 + 5 * j, ("breakout_up", "chop")[(i + j) % 2],
                                               seed=i * 7 + j))
        daily = {s: synthetic_daily(s, END, n=1600, seed=j, drift=0.0004, vol=0.015) for j, s in enumerate(symbols)}
        self.md = FakeMarketData(clock, minute, daily)
        self.settings = Settings(state_dir=self.state, universe=symbols, intraday_research_days=30,
                                 intraday_test_days=10, dashboard_port=0)

    def night(self, coach):
        ledger = Ledger(self.state / "t.sqlite3")
        try:
            run_nightly(self.settings, self.md, self.broker, ledger, Session.regular(END), coach=coach)
        finally:
            ledger.close()

    def test_a_rejected_recipe_is_counted_remembered_and_its_held_back_numbers_stay_hidden(self):
        with mock.patch("trader.lab.judge", return_value=(f"{lab.HELD_BACK_FAILURE}: lost money per trade",
                                                          lab.HELD_BACK_FAILURE)):
            self.night(ProposingCoach(BREAKOUT))
        variants = load_variants(self.state)
        self.assertEqual(variants["lab"], {"tested": 1, "passed": 0})
        reason = variants["rejected"]["swing_recipe"][0]["reason"]
        self.assertTrue(reason.startswith(lab.HELD_BACK_FAILURE + ";"))
        self.assertNotIn("lost money", reason)
        report = (self.state / "reports" / "latest.md").read_text(encoding="utf-8")
        self.assertIn("## Strategy lab", report)
        self.assertIn("rejected by the strategy lab: failed the held-back final two years: lost money", report)
        self.assertEqual(load_current(self.state)["strategies"]["swing_recipe"]["weight"], 0.0)
        coach = ProposingCoach(BREAKOUT)
        self.night(coach)
        self.assertIn("not tried: rejected on", (self.state / "reports" / "latest.md").read_text(encoding="utf-8"))
        self.assertEqual(load_variants(self.state)["lab"]["tested"], 1)  # not retested
        sent = json.dumps(coach.memory)
        self.assertNotIn("lost money", sent)

    def test_a_passing_recipe_trades_at_half_size_and_stays_in_the_slot(self):
        with mock.patch("trader.lab.judge", return_value=(None, None)):
            self.night(ProposingCoach(BREAKOUT))
        current = load_current(self.state)
        slot = current["strategies"]["swing_recipe"]
        self.assertEqual((slot["params"], slot["weight"]), (BREAKOUT, TRIAL_WEIGHT_CAP))
        self.assertEqual(current["lab"], {"tested": 1, "passed": 1})
        found = load_variants(self.state)["found"]["swing_recipe"][0]
        self.assertEqual((found["status"], found["note"]), ("trial", "passed the strategy lab"))
        self.assertIsNotNone(found["lab"]["trades"])
        self.night(None)  # the next night keeps it without the coach
        self.assertEqual(load_current(self.state)["strategies"]["swing_recipe"]["params"], BREAKOUT)

    def test_without_long_history_recipes_wait(self):
        with mock.patch("trader.lab.prepare", return_value=None):
            self.night(ProposingCoach(BREAKOUT))
        self.assertIn("not tried: the ten-year history for the strategy lab is not available",
                      (self.state / "reports" / "latest.md").read_text(encoding="utf-8"))
        self.assertEqual(load_variants(self.state)["lab"]["tested"], 0)
        self.assertFalse(json.loads(variants_path(self.state).read_text(encoding="utf-8"))["found"])


if __name__ == "__main__":
    unittest.main()
