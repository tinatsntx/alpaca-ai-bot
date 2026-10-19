"""Nightly study: the bot's self-improvement loop.

Every night after the close it:
1. refreshes its research cache (IEX minute bars for the last ~120 sessions
   and ~480 daily bars for all 30 symbols);
2. backtests every variant in each strategy's small, fixed parameter grid on
   the older sessions ("train"), picks the best (preferring the default unless
   an alternative is clearly better), then checks that choice on the most
   recent sessions it has not selected on ("test");
3. blends the test result with the bot's own closed paper trades into a
   weight per strategy: better-performing strategies get priority, weak ones
   get smaller risk, and consistently losing ones are benched until they
   recover in later studies;
4. optionally asks an AI coach to review every tested setting and propose new
   ones within each strategy's declared bounds. A proposal is adopted only if
   the backtest confirms it on both windows; it then trades at half size as a
   paper trial until the bot's own paper trades prove it (kept, full size) or
   disprove it (retired). Settings found this way join the candidates the
   study tests every night (learning/variants.json). The coach may also
   propose a whole swing recipe (trader/strategies/recipe.py); a recipe is
   judged by the strategy lab's ten-year test (trader/lab.py) instead;
5. writes tomorrow's settings (learning/current.json) and a plain-English
   report (reports/nightly-YYYY-MM-DD.md).

Bounds: settings always lie within each strategy's declared bounds and
weights in [0, 1.5]; the weight can reduce risk per trade but never raise it
above the configured 0.5%. It cannot change risk limits, symbols, or code.
"""

from __future__ import annotations

import json
import logging
import math
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np

from trader import lab, scoreboard
from trader.backtest import Costs, TradeResult, metrics, score, simulate_intraday_day, simulate_swing
from trader.data import BarCache, DailyBars, DayBars, atomic_write_json
from trader.indicators import atr
from trader.strategies import ALL, INTRADAY, SWING, DayContext, clean_params
from trader.timeutil import NY, Session, iso, utcnow

log = logging.getLogger(__name__)

# All expectancies below are in basis points of equity per trade under the
# live sizing rule (1 bp of $30,000 = $3).
PRIOR_TRADES = 20  # shrinkage toward "no edge"
LIVE_TRADE_MULTIPLIER = 2.0  # the bot's own paper fills count double
MIN_TRAIN_TRADES = 12
DEFAULT_PREFERENCE = 0.5  # an alternative must beat the default's t-stat by this much
BENCH_EVIDENCE = 30
BENCH_EXPECTANCY_BPS = -0.5
WEIGHT_PER_BP = 1.0  # +0.5 bp/trade -> 1.5 (cap); -0.25 bp/trade -> 0.75
MAX_WEIGHT = 1.5
# AI-found settings: half size until this many of the bot's own paper trades
# decide them (kept if they did not lose money per trade, retired otherwise).
TRIAL_WEIGHT_CAP = 0.5
TRIAL_TRADES = 15
MAX_AI_SETTINGS = 6  # per strategy, on trial or kept
MAX_REJECTED_MEMORY = 12  # per strategy, so the coach does not repeat itself
VARIANT_STATUSES = ("trial", "proven", "retired")


# --------------------------------------------------------------- settings
def learning_dir(state_dir: Path) -> Path:
    return state_dir / "learning"


def params_key(params: dict) -> str:
    return json.dumps(params, sort_keys=True)


def load_current(state_dir: Path) -> dict:
    """Tomorrow's learned settings, sanitized against each strategy's bounds."""
    path = learning_dir(state_dir) / "current.json"
    empty = {"as_of": None, "strategies": {}, "generated_at": None, "research": None, "coach": None,
             "ai_settings": None, "scoreboard": None, "lab": None}
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return empty
    if not isinstance(doc, dict):
        return empty
    out: dict = {**empty, "as_of": doc.get("as_of")}
    if isinstance(doc.get("generated_at"), str):
        out["generated_at"] = doc["generated_at"][:40]
    research = doc.get("research")
    if isinstance(research, dict):  # counts only; the cache error list stays in the file
        out["research"] = {k: research[k] for k in ("intraday_sessions", "train_sessions", "test_sessions",
                                                    "symbols", "variants_tested", "seconds")
                           if isinstance(research.get(k), (int, float)) and not isinstance(research.get(k), bool)}
    coach = doc.get("coach")
    if isinstance(coach, dict):
        outcomes = coach.get("outcomes")
        outcomes = outcomes if isinstance(outcomes, list) else []
        out["coach"] = {"status": str(coach.get("status") or "not run")[:200],
                        "proposals": _count(coach.get("proposals")), "adopted": _count(coach.get("adopted")),
                        "notes": str(coach.get("notes") or "")[:1200],
                        "outcomes": [{"strategy": str(o.get("strategy") or "")[:40],
                                      "result": str(o.get("result") or "")[:200]}
                                     for o in outcomes[:4] if isinstance(o, dict)]}
    found = doc.get("ai_settings")
    out["ai_settings"] = ({s: _count(found.get(s)) for s in VARIANT_STATUSES}
                          if isinstance(found, dict) else None)
    out["scoreboard"] = doc["scoreboard"][:300] if isinstance(doc.get("scoreboard"), str) else None
    counts = doc.get("lab")
    out["lab"] = ({"tested": _count(counts.get("tested")), "passed": _count(counts.get("passed"))}
                  if isinstance(counts, dict) else None)
    for name, entry in (doc.get("strategies") or {}).items():
        strat = ALL.get(name)
        if strat is None or not isinstance(entry, dict):
            continue
        params = clean_params(strat, entry.get("params"))
        if params is None:
            params = dict(strat.defaults)
        try:
            weight = float(entry.get("weight", strat.default_weight))
        except (TypeError, ValueError):
            weight = 1.0
        if not math.isfinite(weight):
            weight = 1.0
        out["strategies"][name] = {"params": params, "weight": min(max(weight, 0.0), MAX_WEIGHT),
                                   "note": str(entry.get("note", ""))[:300]}
    return out


def _count(value) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


# ------------------------------------------------------- AI-found settings
def variants_path(state_dir: Path) -> Path:
    return learning_dir(state_dir) / "variants.json"


def _day_text(value) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value[:10]).isoformat()
    except ValueError:
        return None


def load_variants(state_dir: Path) -> dict:
    """Settings the AI coach found (with their paper-trial state) and the
    proposals the backtest rejected recently, sanitized against the bounds."""
    out: dict = {"found": {}, "rejected": {}, "lab": {"tested": 0, "passed": 0}}
    try:
        doc = json.loads(variants_path(state_dir).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return out
    if not isinstance(doc, dict):
        return out
    found = doc.get("found")
    rejected = doc.get("rejected")
    found = found if isinstance(found, dict) else {}
    rejected = rejected if isinstance(rejected, dict) else {}
    counts = doc.get("lab")
    counts = counts if isinstance(counts, dict) else {}
    out["lab"] = {"tested": _count(counts.get("tested")), "passed": _count(counts.get("passed"))}
    for name, items in found.items():
        strat = ALL.get(name)
        if strat is None or not isinstance(items, list):
            continue
        kept = []
        for item in items[:50]:
            params = clean_params(strat, item.get("params")) if isinstance(item, dict) else None
            if params is None or item.get("status") not in VARIANT_STATUSES:
                continue
            exp = item.get("paper_exp_bps")
            kept.append({
                "params": params, "status": item["status"], "added": _day_text(item.get("added")),
                "why": str(item.get("why") or "")[:300], "trial_since": _day_text(item.get("trial_since")),
                "paper_trades": _count(item.get("paper_trades")),
                "paper_exp_bps": float(exp) if isinstance(exp, (int, float)) and not isinstance(exp, bool)
                and math.isfinite(exp) else 0.0,
                "decided": _day_text(item.get("decided")), "note": str(item.get("note") or "")[:300],
                "lab": _lab_summary(item.get("lab")),
            })
        out["found"][name] = kept
    for name, items in rejected.items():
        strat = ALL.get(name)
        if strat is None or not isinstance(items, list):
            continue
        kept = []
        for item in items[-MAX_REJECTED_MEMORY:]:
            params = clean_params(strat, item.get("params")) if isinstance(item, dict) else None
            if params is not None:
                kept.append({"params": params, "night": _day_text(item.get("night")),
                             "reason": str(item.get("reason") or "")[:200]})
        out["rejected"][name] = kept
    return out


def _lab_summary(value) -> dict | None:
    """A recipe's search-period numbers from the strategy lab (never the held-back ones)."""
    if not isinstance(value, dict):
        return None
    out: dict = {}
    for key in ("trades", "win_rate", "equity_bps", "t_stat", "per_year", "same_money_spy_per_year",
                "max_drawdown", "money_at_work", "etf_trades", "etf_equity_bps"):
        v = value.get(key)
        out[key] = v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None
    for key in ("from", "to"):
        out[key] = _day_text(value.get(key))
    return out


def _metrics_from_lab(summary: dict | None) -> dict:
    out = metrics([])
    if summary:
        out.update(trades=int(summary.get("trades") or 0), exp_bps=summary.get("equity_bps"),
                   win_rate=summary.get("win_rate"))
    return out


def recipe_slot(found: dict, previous: dict, ledger, session: Session) -> dict:
    """Settings and size for the recipe slot: only a recipe that passed the
    strategy lab may trade, at half size while on trial. While positions opened
    under an older recipe are still open, that recipe is kept (with no new
    entries) so their exits follow the rules they were opened with."""
    strat = SWING[lab.RECIPE]
    active = [v for v in found.get(lab.RECIPE, []) if v["status"] in ("trial", "proven")]
    current = active[-1] if active else None
    open_now = [p for p in ledger.active_positions() if p.strategy == lab.RECIPE]
    previous_params = clean_params(strat, (previous.get(lab.RECIPE) or {}).get("params"))
    res: dict = {"train": metrics([]), "test": metrics([]), "variants_tested": 0, "grid": [],
                 "live_trades": 0, "live_exp_bps": 0.0, "combined_exp_bps": 0.0}
    if open_now and previous_params is not None and (
            current is None or params_key(current["params"]) != params_key(previous_params)):
        res.update(params=previous_params, weight=0.0, status="winding down",
                   note="keeps the recipe its open positions were opened with; no new entries until they close")
        return res
    if current is None:
        res.update(params=dict(strat.defaults), weight=0.0, status="empty",
                   note="idle: no AI recipe has passed the strategy lab yet")
        return res
    if current["status"] == "trial" and not current.get("trial_since"):
        current["trial_since"] = session.day.isoformat()
    res.update(params=current["params"], train=_metrics_from_lab(current.get("lab")), found_by_ai=current["status"],
               live_trades=current["paper_trades"], live_exp_bps=current["paper_exp_bps"],
               weight=TRIAL_WEIGHT_CAP if current["status"] == "trial" else 1.0,
               status="trial" if current["status"] == "trial" else "active")
    return res


def _find(items: list[dict], params: dict) -> dict | None:
    key = params_key(params)
    return next((v for v in items if params_key(v["params"]) == key), None)


def settle_trials(found: dict, ledger, today: date) -> None:
    """Record each AI-found setting's paper results since its trial began and
    decide the trials that have enough of them."""
    for name, items in found.items():
        for v in items:
            if v["status"] == "retired" or not v.get("trial_since"):
                continue
            n, exp = live_stats(ledger, name, date.fromisoformat(v["trial_since"]) + timedelta(days=1))
            v["paper_trades"], v["paper_exp_bps"] = n, round(exp, 3)
            if v["status"] == "trial" and n >= TRIAL_TRADES:
                v["decided"] = today.isoformat()
                if exp >= 0.0:
                    v["status"], v["note"] = "proven", f"kept: {n} paper trades, {exp:+.2f} bp per trade"
                else:
                    v["status"], v["note"] = "retired", f"paper trial lost {exp:+.2f} bp per trade over {n} trades"


def _limit_found(items: list[dict], keep: dict, today: date) -> None:
    """Retire the oldest trials beyond MAX_AI_SETTINGS (never ``keep``)."""
    active = [v for v in items if v["status"] != "retired"]
    for v in active:
        if len([a for a in items if a["status"] != "retired"]) <= MAX_AI_SETTINGS:
            break
        if v["status"] == "trial" and v is not keep:
            v.update(status="retired", decided=today.isoformat(), note="retired to make room for newer settings")


def compute_weight(test: dict, live_n: int, live_exp_bps: float) -> tuple[float, float, str]:
    n_t = int(test.get("trades") or 0)
    e_t = float(test.get("exp_bps") or 0.0)
    denom = n_t + LIVE_TRADE_MULTIPLIER * live_n + PRIOR_TRADES
    combined = (n_t * e_t + LIVE_TRADE_MULTIPLIER * live_n * live_exp_bps) / denom
    weight = min(max(1.0 + WEIGHT_PER_BP * combined, 0.25), MAX_WEIGHT)
    status = "active"
    if n_t + live_n >= BENCH_EVIDENCE and combined < BENCH_EXPECTANCY_BPS:
        weight, status = 0.0, "benched"
    elif weight < 0.95:
        status = "reduced"  # trades with proportionally smaller positions"
    elif weight > 1.1:
        status = "favored"
    return round(weight, 3), combined, status


# -------------------------------------------------------------- data prep
@dataclass
class ResearchSet:
    sessions: list[Session]
    intraday: dict[date, list[tuple[DayBars, DayContext]]]
    daily_adj: dict[str, DailyBars]


def refresh_cache(md, broker, cache: BarCache, universe: list[str], feed: str, daily_feed: str,
                  last: Session, n_sessions: int, deadline: float) -> tuple[list[Session], dict]:
    report = {"minute_requests": 0, "minute_days_added": 0, "errors": []}
    rows = broker.calendar(last.day - timedelta(days=int(n_sessions * 1.6) + 14), last.day)
    sessions = [Session.from_calendar_row(r) for r in rows]
    sessions = [s for s in sessions if s.day <= last.day][-n_sessions:]
    cache.save_sessions(sessions)
    for session in reversed(sessions):  # newest first, so a timeout keeps recent data
        if time.monotonic() > deadline:
            report["errors"].append("minute cache refresh hit its time budget")
            break
        missing = [s for s in universe if not cache.has_minute(feed, s, session.day)]
        if not missing:
            continue
        try:
            got = md.minute_bars(missing, session.open, session.close, feed)
            report["minute_requests"] += 1
        except Exception as exc:
            report["errors"].append(f"{session.day}: {type(exc).__name__}: {exc}"[:200])
            continue
        for sym in missing:
            cache.save_minute(feed, DayBars.from_tuples(sym, session, got.get(sym, [])))
            report["minute_days_added"] += 1
    start = last.day - timedelta(days=700)
    for adjustment in ("raw", "all"):
        for f in (daily_feed, "iex"):
            try:
                daily = md.daily_bars(universe, start, last.day, f, adjustment)
                for bars in daily.values():
                    cache.save_daily("daily", bars, adjustment)
                break
            except Exception as exc:
                report["errors"].append(f"daily {adjustment} {f}: {type(exc).__name__}: {exc}"[:200])
    return sessions, report


def load_research(cache: BarCache, sessions: list[Session], universe: list[str], feed: str) -> ResearchSet:
    daily_raw = {s: cache.load_daily("daily", s, "raw") for s in universe}
    daily_adj = {s: d for s in universe if (d := cache.load_daily("daily", s, "all")) is not None}
    intraday: dict[date, list[tuple[DayBars, DayContext]]] = {}
    for session in sessions:
        items = []
        for sym in universe:
            bars = cache.load_minute(feed, sym, session)
            if bars is None or len(bars) < 30:
                continue
            ctx = DayContext(session)
            raw = daily_raw.get(sym)
            if raw is not None:
                hist = raw.before(session.day)
                if len(hist) >= 15:
                    a = atr(hist.h, hist.l, hist.c, 14)[-1]
                    ctx = DayContext(session, prev_close=float(hist.c[-1]),
                                     daily_atr=None if np.isnan(a) else float(a))
            items.append((bars, ctx))
        intraday[session.day] = items
    return ResearchSet(sessions, intraday, daily_adj)


# ------------------------------------------------------------- evaluation
def run_intraday(strategy, data: ResearchSet, days: list[date], params: dict, costs: Costs,
                 views: dict | None = None) -> list[TradeResult]:
    trades = []
    for d in days:
        for bars, ctx in data.intraday.get(d, []):
            view = None
            if strategy.timeframe != 1 and views is not None:
                key = (bars.symbol, d, strategy.timeframe)
                view = views.get(key)
                if view is None:
                    view = views[key] = bars.resample(strategy.timeframe)
            result = simulate_intraday_day(strategy, bars, ctx, params, costs, view=view)
            if result is not None:
                trades.append(result)
    return trades


def run_swing(strategy, data: ResearchSet, start_day: date, end_day: date, params: dict,
              costs: Costs) -> list[TradeResult]:
    trades = []
    for daily in data.daily_adj.values():
        if len(daily) < 210:
            continue
        start = int(np.searchsorted(daily.days, start_day.toordinal(), side="left"))
        stop = int(np.searchsorted(daily.days, end_day.toordinal(), side="right"))
        if stop - start < 5:
            continue
        trades.extend(simulate_swing(strategy, daily, params, start, stop, costs))
    return trades


def select_params(strategy, evaluate_train, evaluate_test, extra: list[dict] | tuple = (),
                  incumbent: dict | None = None) -> dict:
    """Pick the setting with the best older-session score, preferring the
    current one (yesterday's pick, else the default) unless another is clearly
    better, so settings do not flip on noise. ``extra`` adds AI-found settings
    to the declared grid."""
    default_key = params_key(strategy.defaults)
    grid = list(strategy.grid)
    if default_key not in {params_key(p) for p in grid}:
        grid.insert(0, dict(strategy.defaults))
    seen = {params_key(p) for p in grid}
    for params in extra:
        if params_key(params) not in seen:
            seen.add(params_key(params))
            grid.append(dict(params))
    rows = []
    for params in grid:
        m = metrics(evaluate_train(params))
        rows.append({"params": params, "train": m, "score": score(m) if m["trades"] >= MIN_TRAIN_TRADES else -1e9})
    by_key = {params_key(r["params"]): r for r in rows}
    anchor = by_key.get(params_key(incumbent)) if incumbent is not None else None
    if anchor is None:
        anchor = by_key[default_key]
    best = max(rows, key=lambda r: r["score"])
    chosen = best if best["score"] > max(anchor["score"], -1e8) + DEFAULT_PREFERENCE else anchor
    test_m = metrics(evaluate_test(chosen["params"]))
    return {"params": chosen["params"], "train": chosen["train"], "test": test_m,
            "variants_tested": len(rows), "best_train_score": best["score"],
            "chose_default": params_key(chosen["params"]) == default_key,
            "kept_current": chosen is anchor,
            "grid": [{"params": r["params"], "train_trades": r["train"]["trades"],
                      "train_exp_bps": r["train"]["exp_bps"], "score": round(r["score"], 3)} for r in rows]}


def live_stats(ledger, strategy: str, since: date) -> tuple[int, float]:
    """The bot's own closed paper trades: count and mean P&L in equity bps."""
    trades = ledger.closed_trades(strategy=strategy, since=since, limit=200)
    fallback = next((d["start_equity"] for d in ledger.recent_daily(10) if d.get("start_equity")), None)
    vals = []
    for t in trades:
        equity = (ledger.daily(date.fromisoformat(t.session_date)) or {}).get("start_equity") or fallback
        if t.pnl is not None and equity:
            vals.append(t.pnl / equity * 1e4)
    return len(vals), float(np.mean(vals)) if vals else 0.0


# ------------------------------------------------------------------ main
def run_nightly(settings, md, broker, ledger, session: Session, *, coach=None,
                time_budget_seconds: float = 2400.0, costs: Costs = Costs()) -> dict:
    started = time.monotonic()
    deadline = started + time_budget_seconds
    cache = BarCache(settings.state_dir / "cache")
    universe = list(settings.universe)
    sessions, cache_report = refresh_cache(md, broker, cache, universe, settings.research_feed,
                                           settings.daily_feed, session, settings.intraday_research_days,
                                           started + time_budget_seconds * 0.4)
    data = load_research(cache, sessions, universe, settings.research_feed)
    days = [s.day for s in sessions if data.intraday.get(s.day)]
    test_n = min(settings.intraday_test_days, max(len(days) // 3, 1))
    train_days, test_days = days[:-test_n], days[-test_n:]
    views: dict = {}
    since = session.day - timedelta(days=90)
    results: dict[str, dict] = {}
    variants = load_variants(settings.state_dir)
    found: dict[str, list[dict]] = variants["found"]
    settle_trials(found, ledger, session.day)
    previous = load_current(settings.state_dir)["strategies"]

    def candidates(name: str) -> tuple[list[dict], dict | None]:
        extra = [v["params"] for v in found.get(name, []) if v["status"] != "retired"]
        incumbent = (previous.get(name) or {}).get("params")
        return extra, incumbent

    for name, strat in INTRADAY.items():
        if time.monotonic() > deadline:
            break
        if len(train_days) < 5:
            results[name] = {"params": dict(strat.defaults), "train": metrics([]), "test": metrics([]),
                             "note": "not enough history yet"}
            continue
        extra, incumbent = candidates(name)
        results[name] = select_params(
            strat,
            lambda p, s=strat: run_intraday(s, data, train_days, p, costs, views),
            lambda p, s=strat: run_intraday(s, data, test_days, p, costs, views),
            extra=extra, incumbent=incumbent,
        )

    swing_end = session.day
    swing_test_start = _nth_trading_day_back(data, settings.swing_test_days, swing_end)
    swing_train_start = _nth_trading_day_back(data, settings.swing_research_days, swing_end)
    for name, strat in SWING.items():
        if name == lab.RECIPE:
            continue  # judged by the strategy lab, below
        if time.monotonic() > deadline:
            break
        if swing_train_start is None or swing_test_start is None:
            results[name] = {"params": dict(strat.defaults), "train": metrics([]), "test": metrics([]),
                             "note": "not enough daily history yet"}
            continue
        train_end = swing_test_start - timedelta(days=1)
        extra, incumbent = candidates(name)
        results[name] = select_params(
            strat,
            lambda p, s=strat: run_swing(s, data, swing_train_start, train_end, p, costs),
            lambda p, s=strat: run_swing(s, data, swing_test_start, swing_end, p, costs),
            extra=extra, incumbent=incumbent,
        )

    results[lab.RECIPE] = recipe_slot(found, previous, ledger, session)
    lab_data = None
    if coach is not None and time.monotonic() < deadline:
        lab_data = lab.load(md, cache, universe, session.day, settings.daily_feed, refresh=True)

    strategies_out: dict[str, dict] = {}
    for name, res in results.items():
        if name == lab.RECIPE:
            strategies_out[name] = {"params": res["params"], "weight": res["weight"], "note": _note(name, res)}
            continue
        variant = _find(found.get(name, []), res["params"])
        if variant is not None and variant["status"] == "trial":
            # Only paper trades made with this setting judge its trial.
            if not variant.get("trial_since"):
                variant["trial_since"] = session.day.isoformat()
            live_n, live_exp = live_stats(ledger, name, date.fromisoformat(variant["trial_since"]) + timedelta(days=1))
        else:
            live_n, live_exp = live_stats(ledger, name, since)
        weight, combined, status = compute_weight(res["test"], live_n, live_exp)
        if variant is not None:
            res["found_by_ai"] = variant["status"]
            if variant["status"] == "trial" and status == "benched":
                variant.update(status="retired", decided=session.day.isoformat(),
                               note="retired: its recent backtest turned negative during the paper trial")
            elif variant["status"] == "trial":
                weight, status = min(weight, TRIAL_WEIGHT_CAP), "trial"
        if name in INTRADAY and not settings.day_trading:
            weight, status = 0.0, "off"  # still studied, so the report shows if it ever starts working
        res.update({"live_trades": live_n, "live_exp_bps": live_exp, "weight": weight,
                    "combined_exp_bps": combined, "status": status})
        strategies_out[name] = {"params": res["params"], "weight": weight, "note": _note(name, res)}
    for name, items in found.items():  # a trial pauses while the study prefers another setting
        chosen = params_key(results[name]["params"]) if name in results else None
        for v in items:
            if v["status"] == "trial" and params_key(v["params"]) != chosen:
                v["trial_since"] = None

    coach_report = None
    if coach is not None and time.monotonic() < deadline:
        coach_report = _apply_coach(coach, results, strategies_out, data, train_days, test_days,
                                    swing_train_start, swing_test_start, swing_end, costs, views, ledger, session,
                                    variants, lab_data, day_trading=settings.day_trading)
    for name in list(variants["rejected"]):
        variants["rejected"][name] = variants["rejected"][name][-MAX_REJECTED_MEMORY:]
    atomic_write_json(variants_path(settings.state_dir), variants)
    ai_counts = {s: sum(1 for items in found.values() for v in items if v["status"] == s) for s in VARIANT_STATUSES}
    board = None
    try:  # measurement only: a scoreboard problem must never fail the study
        board = scoreboard.build(ledger, cache, settings.research_feed, data.daily_adj.get(scoreboard.BENCHMARK),
                                 sessions)
        atomic_write_json(learning_dir(settings.state_dir) / "scoreboard.json", board)
    except Exception as exc:
        log.warning("scoreboard failed: %s: %s", type(exc).__name__, exc)

    today_trades = [p for p in ledger.positions_for_session(session.day) if p.status == "closed" and p.qty > 0]
    doc = {
        "as_of": session.day.isoformat(),
        "generated_at": iso(utcnow()),
        "strategies": strategies_out,
        "research": {"intraday_sessions": len(days), "train_sessions": len(train_days),
                     "test_sessions": len(test_days), "symbols": len(universe),
                     "swing_train_start": swing_train_start.isoformat() if swing_train_start else None,
                     "swing_test_start": swing_test_start.isoformat() if swing_test_start else None,
                     "variants_tested": sum(int(r.get("variants_tested") or 0) for r in results.values()),
                     "cache": cache_report, "seconds": round(time.monotonic() - started, 1)},
        # A compact, secret-free record of the coach run for status displays.
        "coach": {"status": coach_report["status"] if coach_report else "not run",
                  "proposals": len(coach_report["proposals"]) if coach_report else 0,
                  "adopted": coach_report["adopted"] if coach_report else 0,
                  "notes": str(coach_report.get("notes") or "")[:1200] if coach_report else "",
                  "outcomes": [{"strategy": str(p.get("strategy") or "")[:40],
                                "result": str(p.get("outcome") or "")[:200]}
                               for p in (coach_report["proposals"] if coach_report else [])][:4]},
        "ai_settings": ai_counts,
        "lab": dict(variants["lab"]),
        "scoreboard": scoreboard.headline(board) if board else None,
    }
    out_dir = learning_dir(settings.state_dir)
    atomic_write_json(out_dir / "history" / f"{session.day.isoformat()}.json", {**doc, "detail": results})
    atomic_write_json(out_dir / "current.json", doc)
    equity = (ledger.daily(session.day) or {}).get("end_equity") or next(
        (d["start_equity"] for d in ledger.recent_daily(10) if d.get("start_equity")), None)
    report = render_report(session, doc, results, today_trades, ledger, coach_report, equity, found, board)
    (settings.state_dir / "reports").mkdir(parents=True, exist_ok=True)
    report_path = settings.state_dir / "reports" / f"nightly-{session.day.isoformat()}.md"
    report_path.write_text(report, encoding="utf-8")
    (settings.state_dir / "reports" / "latest.md").write_text(report, encoding="utf-8")
    ledger.prune()
    headline = (f"nightly {session.day}: studied {len(days)} sessions x {len(universe)} symbols; weights "
                + ", ".join(f"{k}={v['weight']}" for k, v in strategies_out.items()))
    log.info(headline)
    return {"headline": headline, "report": str(report_path), "strategies": strategies_out}


def nightly_for_engine(engine, session: Session) -> dict:
    from trader import coach as coach_module
    coach = coach_module.Coach.from_settings(engine.s)
    return run_nightly(engine.s, engine.md, engine.broker, engine.ledger, session, coach=coach)


def _nth_trading_day_back(data: ResearchSet, n: int, end: date) -> date | None:
    spy = data.daily_adj.get("SPY") or next(iter(data.daily_adj.values()), None)
    if spy is None:
        return None
    idx = int(np.searchsorted(spy.days, end.toordinal(), side="right"))
    if idx - n < 205:  # need 200-day warm-up before the window
        return None
    return spy.day(idx - n)


def _fmt_bps(value, equity: float | None = None) -> str:
    if value is None:
        return "n/a"
    text = f"{value:+.2f} bp"
    if equity:
        text += f" (${value * equity / 1e4:+,.2f})"
    return text


def _note(name: str, res: dict) -> str:
    if res.get("note"):
        return res["note"]
    t, live = res["test"], res.get("live_trades", 0)
    parts = [f"recent backtest {t['trades']} trades, {_fmt_bps(t['exp_bps'])} of equity per trade"]
    if live:
        parts.append(f"paper {live} trades {_fmt_bps(res.get('live_exp_bps'))}/trade")
    if res.get("found_by_ai") == "trial":
        parts.append("AI-found setting on a half-size paper trial")
    elif res.get("found_by_ai") == "proven":
        parts.append("AI-found setting, kept after its paper trial")
    if res.get("status") == "off":
        parts.append("off: day trading is turned off by the owner")
    elif res.get("status") != "trial":
        parts.append(res.get("status", ""))
    return "; ".join(p for p in parts if p)


def judge_proposal(train: dict, test: dict, current: dict) -> str | None:
    """None if a proposed setting should start a paper trial, else why not."""
    if train["trades"] < MIN_TRAIN_TRADES:
        return f"too few trades on the older sessions ({train['trades']})"
    if score(train) < score(current["train"]):
        return "worse than the current setting on the older sessions"
    if test["exp_bps"] is None or test["exp_bps"] <= 0.0:
        return "did not make money on the recent sessions"
    current_test = current["test"]["exp_bps"]
    if current_test is not None and test["exp_bps"] <= current_test:
        return "not better than the current setting on the recent sessions"
    if test["trades"] < max(5, current["test"]["trades"] // 2):
        return f"too few trades on the recent sessions ({test['trades']})"
    return None


def _apply_coach(coach, results, strategies_out, data, train_days, test_days, swing_train_start,
                 swing_test_start, swing_end, costs, views, ledger, session, variants,
                 lab_data: lab.LabData | None = None, *, day_trading: bool = True) -> dict:
    report = {"status": "not run", "notes": "", "proposals": [], "adopted": 0}
    found, rejected = variants["found"], variants["rejected"]
    memory: dict = {"ai_variants": found, "rejected": rejected}
    if not day_trading:
        memory["notice"] = ("Day trading is turned off by the owner: the intraday strategies are shown for context "
                            "only. Propose only swing settings or swing_recipe recipes.")
    try:
        review = coach.review(session, results, ledger, memory=memory)
    except Exception as exc:
        report["status"] = f"failed: {type(exc).__name__}"
        return report
    if review is None:
        report["status"] = "not configured"
        return report
    tokens = review.get("output_tokens")
    report.update(status=f"ok ({review.get('model')}, reasoning {review.get('effort')}"
                  + (f", {tokens:,} output tokens)" if isinstance(tokens, int) else ")"),
                  notes=review.get("notes", ""))
    night = session.day.isoformat()
    changed: set[str] = set()
    for prop in review.get("proposals", [])[:4]:
        name = prop.get("strategy")
        strat = ALL.get(name)
        res = results.get(name)
        entry = {"strategy": name, "settings": prop.get("settings"), "why": prop.get("why", "")}
        report["proposals"].append(entry)
        if strat is None or res is None:
            entry["outcome"] = "invalid: unknown strategy"
            continue
        params = clean_params(strat, prop.get("settings"))
        if params is None:
            entry["outcome"] = "invalid: missing a setting or outside the allowed bounds"
            continue
        entry["settings"] = params
        key = params_key(params)
        earlier = _find(found.get(name, []), params)
        refused = next((r for r in rejected.get(name, []) if params_key(r["params"]) == key), None)
        if key == params_key(res["params"]):
            entry["outcome"] = "agrees with the current setting"
            continue
        if name in changed:
            entry["outcome"] = "not tried: one change per strategy per night"
            continue
        if earlier is not None and earlier["status"] == "retired":
            entry["outcome"] = f"not tried: retired earlier ({earlier['note'] or 'failed its paper trial'})"
            continue
        if key in {params_key(row["params"]) for row in res.get("grid") or []}:
            entry["outcome"] = "not tried: already tested tonight and not chosen"
            continue
        if refused is not None:
            entry["outcome"] = f"not tried: rejected on {refused['night']} ({refused['reason']})"
            continue
        if name in INTRADAY and not day_trading:
            entry["outcome"] = "not tried: day trading is turned off by the owner"
            continue
        if name == lab.RECIPE:
            _try_recipe(entry, params, prop, res, strategies_out, found, rejected, variants["lab"], lab_data,
                        ledger, session, costs)
            if entry["outcome"].startswith("adopted"):
                changed.add(name)
                report["adopted"] += 1
            continue
        if name in INTRADAY:
            train = metrics(run_intraday(strat, data, train_days, params, costs, views))
            test = metrics(run_intraday(strat, data, test_days, params, costs, views))
        elif swing_train_start and swing_test_start:
            train = metrics(run_swing(strat, data, swing_train_start, swing_test_start - timedelta(days=1), params, costs))
            test = metrics(run_swing(strat, data, swing_test_start, swing_end, params, costs))
        else:
            entry["outcome"] = "not tried: not enough history"
            continue
        entry.update(test_exp_bps=test["exp_bps"], test_trades=test["trades"],
                     train_exp_bps=train["exp_bps"], train_trades=train["trades"])
        reason = judge_proposal(train, test, res)
        if reason is not None:
            entry["outcome"] = f"rejected by the backtest: {reason}"
            recent = f"; recent {test['trades']} trades, {_fmt_bps(test['exp_bps'])} per trade"
            rejected.setdefault(name, []).append({"params": params, "night": night, "reason": reason + recent})
            continue
        variant = {"params": params, "status": "trial", "added": night, "why": str(prop.get("why", ""))[:300],
                   "trial_since": night, "paper_trades": 0, "paper_exp_bps": 0.0, "decided": None, "note": ""}
        items = found.setdefault(name, [])
        for other in items:  # the setting it replaces stops accumulating trial evidence
            if other["status"] == "trial":
                other["trial_since"] = None
        items.append(variant)
        _limit_found(items, variant, session.day)
        weight, combined, _ = compute_weight(test, 0, 0.0)
        res.update(params=params, train=train, test=test, found_by_ai="trial", adopted_tonight=True, live_trades=0,
                   live_exp_bps=0.0, weight=min(weight, TRIAL_WEIGHT_CAP), combined_exp_bps=combined, status="trial")
        strategies_out[name] = {"params": params, "weight": res["weight"], "note": _note(name, res)}
        changed.add(name)
        report["adopted"] += 1
        entry["outcome"] = "adopted for a half-size paper trial"
    return report


def _try_recipe(entry, params, prop, res, strategies_out, found, rejected, counts, lab_data, ledger, session,
                costs) -> None:
    """Judge one proposed recipe with the strategy lab and start a paper trial if it passes."""
    if lab_data is None:
        entry["outcome"] = "not tried: the ten-year history for the strategy lab is not available"
        return
    if any(p.strategy == lab.RECIPE for p in ledger.active_positions()):
        entry["outcome"] = "not tried: the current recipe still has open positions"
        return
    result = lab.evaluate(lab_data, params, costs)
    counts["tested"] += 1
    entry["lab"] = result
    owner_reason, coach_reason = lab.judge(result)
    night = session.day.isoformat()
    search = lab.search_summary(result)
    if owner_reason is not None:
        entry["outcome"] = f"rejected by the strategy lab: {owner_reason}"
        s = result["search"]
        detail = (f"; search period {s['trades']} trades, {_fmt_bps(s['equity_bps'])} per trade, "
                  f"{(s['per_year'] or 0) * 100:+.1f}% a year vs {(s['same_money_spy_per_year'] or 0) * 100:+.1f}% "
                  "for the same money in SPY")
        rejected.setdefault(lab.RECIPE, []).append({"params": params, "night": night,
                                                    "reason": (coach_reason or owner_reason) + detail})
        return
    counts["passed"] += 1
    variant = {"params": params, "status": "trial", "added": night, "why": str(prop.get("why", ""))[:300],
               "trial_since": night, "paper_trades": 0, "paper_exp_bps": 0.0, "decided": None,
               "note": "passed the strategy lab", "lab": search}
    items = found.setdefault(lab.RECIPE, [])
    for other in items:
        if other["status"] == "trial":
            other.update(status="retired", decided=night, note="replaced by a newer recipe that passed the lab")
    items.append(variant)
    _limit_found(items, variant, session.day)
    res.update(params=params, train=_metrics_from_lab(search), found_by_ai="trial", adopted_tonight=True,
               live_trades=0, live_exp_bps=0.0, weight=TRIAL_WEIGHT_CAP, status="trial", note=None)
    strategies_out[lab.RECIPE] = {"params": params, "weight": TRIAL_WEIGHT_CAP, "note": _note(lab.RECIPE, res)}
    entry["outcome"] = "adopted for a half-size paper trial"


def _pct(value) -> str:
    return "n/a" if value is None else f"{value * 100:+.1f}%"


def _lab_lines(doc: dict, results: dict, coach_report) -> list[str]:
    counts = doc.get("lab") or {}
    slot = results.get(lab.RECIPE) or {}
    lines = ["## Strategy lab", "",
             f"The AI coach can propose whole swing recipes. Each is replayed over about ten years of daily bars "
             f"and must be clearly profitable and beat the same money held in SPY in the search period, then pass "
             f"a held-back final two years the AI never sees. Recipes tested so far: {counts.get('tested', 0)}; "
             f"passed: {counts.get('passed', 0)}. With many tries, about one in twenty can pass by luck alone, so a "
             f"passing recipe trades at half size until {TRIAL_TRADES} of its own paper trades confirm it.", "",
             f"Recipe slot tonight: {slot.get('note') or slot.get('status') or 'n/a'}"
             + (f" `{json.dumps(slot.get('params'), sort_keys=True)}`" if slot.get("status") in ("trial", "active")
                else "") + "."]
    tested = [p for p in ((coach_report or {}).get("proposals") or []) if p.get("lab")]
    if tested:
        lines += ["", "| recipe | search: trades | per trade | t | per year | same money in SPY | "
                      "held back: trades | per trade | per year | same money in SPY | result |",
                  "|---|---|---|---|---|---|---|---|---|---|---|"]
        for p in tested:
            s, h = p["lab"]["search"], p["lab"]["held_back"]
            t = "n/a" if s["t_stat"] is None else f"{s['t_stat']:+.1f}"
            lines.append(f"| `{json.dumps(p.get('settings'), sort_keys=True)}` | {s['trades']} | {_fmt_bps(s['equity_bps'])} | "
                         f"{t} | {_pct(s['per_year'])} | {_pct(s['same_money_spy_per_year'])} | {h['trades']} | "
                         f"{_fmt_bps(h['equity_bps'])} | {_pct(h['per_year'])} | {_pct(h['same_money_spy_per_year'])} | "
                         f"{p.get('outcome', '')} |")
    return lines


def render_report(session: Session, doc: dict, results: dict, today_trades, ledger, coach_report,
                  equity: float | None = None, found: dict | None = None, board: dict | None = None) -> str:
    daily = ledger.daily(session.day) or {}
    lines = [f"# Nightly study — {session.day.isoformat()}", ""]
    if daily.get("end_equity"):
        lines.append(f"Equity at close: ${daily['end_equity']:,.2f} (day P&L {daily.get('pnl') or 0:+,.2f}).")
    lines += ["", "## What the bot did today", ""]
    if today_trades:
        lines.append("| symbol | strategy | side | qty | entry | exit | P&L | R | exit |")
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for p in today_trades:
            lines.append(f"| {p.symbol} | {p.strategy} | {p.side} | {p.qty:g} | {p.entry_price or 0:.2f} | "
                         f"{p.exit_price or 0:.2f} | {p.pnl or 0:+.2f} | {p.r_multiple or 0:+.2f} | {p.exit_reason} |")
        wins = sum(1 for p in today_trades if (p.pnl or 0) > 0)
        lines += ["", f"{len(today_trades)} closed trades, {wins} winners, realized "
                  f"{sum(p.pnl or 0 for p in today_trades):+,.2f}."]
    else:
        lines.append("No closed trades today.")
    signals = ledger.signals_for_session(session.day, limit=1000)
    if signals:
        rejected: dict[str, int] = {}
        for s in signals:
            if s["outcome"] != "submitted":
                key = (s["reason"] or "").split(":")[0][:60]
                rejected[key] = rejected.get(key, 0) + 1
        lines += ["", f"Signals: {len(signals)} total, {sum(1 for s in signals if s['outcome'] == 'submitted')} "
                  "sent as orders."]
        if rejected:
            lines.append("Skipped signals by reason: " + "; ".join(
                f"{k} ({v})" for k, v in sorted(rejected.items(), key=lambda kv: -kv[1])[:8]))
    if board:
        try:
            lines += ["", *scoreboard.render(board)]
        except Exception as exc:  # the report must still be written
            log.warning("scoreboard section failed: %s", type(exc).__name__)
    r = doc["research"]
    lines += ["", "## What it studied", "",
              f"Intraday: {r['intraday_sessions']} sessions x {r['symbols']} symbols of IEX minute bars "
              f"(settings chosen on the older {r['train_sessions']}, checked on the latest {r['test_sessions']}). "
              f"Swing: daily bars, recent-check window from {r['swing_test_start']}.",
              "P&L per trade is in basis points of equity at the bot's real position sizes "
              "(1 bp of $30,000 = $3), after estimated trading costs.", "",
              "| strategy | settings | older: trades | older: per trade | recent: trades | recent: per trade | recent win % | paper trades | paper per trade | weight | status |",
              "|---|---|---|---|---|---|---|---|---|---|---|"]
    for name, res in results.items():
        tr, te = res["train"], res["test"]
        win = "n/a" if te.get("win_rate") is None else f"{te['win_rate'] * 100:.0f}%"
        live = _fmt_bps(res.get("live_exp_bps")) if res.get("live_trades") else "n/a"
        lines.append(f"| {name} | `{json.dumps(res['params'], sort_keys=True)}` | {tr['trades']} | {_fmt_bps(tr['exp_bps'])} | "
                     f"{te['trades']} | {_fmt_bps(te['exp_bps'])} | {win} | {res.get('live_trades', 0)} | {live} | "
                     f"{res.get('weight')} | {res.get('status', '')} |")
    lines += ["", "## Plain-English notes", ""]
    for name, res in results.items():
        desc = ALL[name].description
        if res.get("note"):
            lines.append(f"- **{name}** ({desc}): {res['note']}.")
            continue
        verdict = {"benched": "is benched (no new trades) until a later study shows it working again",
                   "reduced": "keeps trading with smaller positions", "favored": "gets priority when slots are scarce",
                   "trial": "trades at half size as a paper trial of a setting the AI coach found",
                   "off": "does not trade because day trading is turned off by the owner (still studied nightly)",
                   "active": "trades normally"}.get(res.get("status"), "trades normally")
        if res.get("adopted_tonight"):
            default_txt = "adopted a setting the AI coach proposed tonight"
        elif res.get("chose_default"):
            default_txt = "kept its default settings"
        elif res.get("kept_current"):
            default_txt = "kept its current settings"
        else:
            default_txt = "switched to settings that tested better"
        lines.append(f"- **{name}** ({desc}): tested {res.get('variants_tested', 0)} settings and {default_txt}. "
                     f"Over the latest sessions it made {_fmt_bps(res['test']['exp_bps'], equity)} per trade over "
                     f"{res['test']['trades']} trades, so it {verdict} (weight {res.get('weight')}).")
    lines += ["", "## AI coach", ""]
    if coach_report is None:
        lines.append("Not run.")
    else:
        lines.append(f"Status: {coach_report['status']}.")
        if coach_report.get("notes"):
            lines += ["", coach_report["notes"]]
        if coach_report.get("proposals"):
            lines += ["", f"It proposed {len(coach_report['proposals'])} new setting(s); "
                          f"{coach_report.get('adopted', 0)} started a paper trial:", ""]
        for p in coach_report.get("proposals", []):
            settings = p.get("settings")
            shown = json.dumps(settings, sort_keys=True) if isinstance(settings, dict) else "?"
            tested = (f" (recent: {p['test_trades']} trades, {_fmt_bps(p.get('test_exp_bps'))} per trade)"
                      if "test_trades" in p else "")
            lines.append(f"- {p.get('strategy')} `{shown}`: {p.get('outcome')}{tested}. Why: {p.get('why', '')}")
    lines += ["", *_lab_lines(doc, results, coach_report)]
    lines += ["", "## Settings the AI has found", ""]
    items = [(name, v) for name, vs in (found or {}).items() for v in vs]
    if not items:
        lines.append("None yet. A proposal must beat the current setting in the backtest before it can trade.")
    else:
        lines += [f"New settings trade at half size until {TRIAL_TRADES} of the bot's own paper trades show "
                  "whether they lose money per trade (retired) or not (kept at full size).", "",
                  "| strategy | settings | status | found | paper trades | paper per trade | note |",
                  "|---|---|---|---|---|---|---|"]
        for name, v in items:
            paper = _fmt_bps(v["paper_exp_bps"]) if v["paper_trades"] else "n/a"
            status = {"trial": "on trial" if v.get("trial_since") else "on trial (paused: not chosen)",
                      "proven": "kept", "retired": "retired"}[v["status"]]
            lines.append(f"| {name} | `{json.dumps(v['params'], sort_keys=True)}` | {status} | {v['added']} | "
                         f"{v['paper_trades']} | {paper} | {v['note']} |")
    lines += ["", "_Backtests and paper results are evidence, not a promise of future returns._", ""]
    return "\n".join(lines)


def ny_now() -> datetime:
    return utcnow().astimezone(NY)
