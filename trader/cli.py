"""Command line: run | nightly | backtest | history-test | scoreboard | status | doctor | selftest."""

from __future__ import annotations

import argparse
import json
import logging
import logging.handlers
import sys
from datetime import date, timedelta
from pathlib import Path

from trader.config import ConfigError, Settings, load_settings


def setup_logging(state_dir: Path | None, verbose: bool = False) -> None:
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(fmt)
    root.addHandler(stream)
    if state_dir is not None:
        (state_dir / "logs").mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(state_dir / "logs" / "trader.log", maxBytes=5_000_000,
                                                  backupCount=5, encoding="utf-8")
        fh.setFormatter(fmt)
        root.addHandler(fh)
    for noisy in ("urllib3", "httpx", "openai"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _settings(args, require_credentials: bool = True) -> Settings:
    return load_settings(state_dir=Path(args.state_dir) if args.state_dir else None,
                         env_file=Path(args.env_file) if args.env_file else None,
                         require_credentials=require_credentials)


def _live_stack(settings: Settings):
    from trader.alpaca_rest import AlpacaREST
    from trader.broker import AlpacaBroker
    from trader.data import AlpacaMarketData
    rest = AlpacaREST(settings.api_key, settings.secret_key)
    return rest, AlpacaBroker(rest), AlpacaMarketData(rest)


def cmd_run(args) -> int:
    from trader import alerts
    from trader.dashboard import serve
    from trader.engine import Engine
    from trader.timeutil import SystemClock
    settings = _settings(args)
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    setup_logging(settings.state_dir, args.verbose)
    _, broker, md = _live_stack(settings)
    alerter = alerts.Alerter.from_settings(settings)  # Slack phone alerts; does nothing without the webhook
    alerts.start_heartbeat(settings.state_dir, settings.heartbeat_url)  # outside monitor; no-op without its URL
    if not args.no_dashboard:
        serve(settings.state_dir, settings.dashboard_port)
        from trader import sites_relay
        sites_relay.start(settings.state_dir, alerter=alerter)  # ChatGPT Site dashboard; no-op without its secrets
    Engine(settings, broker, md, SystemClock(), alerter=alerter).run()
    return 0


def cmd_nightly(args) -> int:
    from trader.coach import Coach
    from trader.learning import run_nightly
    from trader.ledger import Ledger
    from trader.timeutil import Session, utcnow
    settings = _settings(args)
    setup_logging(settings.state_dir, args.verbose)
    _, broker, md = _live_stack(settings)
    target = date.fromisoformat(args.date) if args.date else None
    rows = broker.calendar((target or utcnow().date()) - timedelta(days=10), target or utcnow().date())
    sessions = [Session.from_calendar_row(r) for r in rows]
    done = [s for s in sessions if s.close <= utcnow() and (target is None or s.day == target)]
    if not done:
        print("no completed session found")
        return 1
    ledger = Ledger(settings.state_dir / "trader.sqlite3")
    summary = run_nightly(settings, md, broker, ledger, done[-1], coach=None if args.no_coach else Coach.from_settings(settings))
    ledger.upsert_daily(done[-1].day, nightly_done=1)
    print(summary["headline"])
    print(f"report: {summary['report']}")
    return 0


def cmd_backtest(args) -> int:
    import time

    from trader.backtest import Costs, metrics
    from trader.data import BarCache
    from trader.learning import load_research, refresh_cache, run_intraday, run_swing
    from trader.strategies import ALL, INTRADAY
    from trader.timeutil import Session, utcnow
    settings = _settings(args)
    setup_logging(None, args.verbose)
    _, broker, md = _live_stack(settings)
    universe = [s.strip().upper() for s in args.symbols.split(",")] if args.symbols else list(settings.universe)
    rows = broker.calendar(utcnow().date() - timedelta(days=10), utcnow().date())
    last = [s for s in (Session.from_calendar_row(r) for r in rows) if s.close <= utcnow()][-1]
    cache = BarCache(settings.state_dir / "cache")
    sessions, report = refresh_cache(md, broker, cache, universe, settings.research_feed, settings.daily_feed,
                                     last, args.days, time.monotonic() + 1800)
    data = load_research(cache, sessions, universe, settings.research_feed)
    days = [s.day for s in sessions if data.intraday.get(s.day)]
    names = [args.strategy] if args.strategy else list(ALL)
    for name in names:
        strat = ALL[name]
        grid = [strat.defaults] + ([p for p in strat.grid if p != strat.defaults] if args.grid else [])
        for params in grid:
            if name in INTRADAY:
                trades = run_intraday(strat, data, days, params, Costs(), {})
            else:
                start = data.daily_adj["SPY"].day(max(0, len(data.daily_adj["SPY"]) - args.swing_days))
                trades = run_swing(strat, data, start, last.day, params, Costs())
            m = metrics(trades)
            print(json.dumps({"strategy": name, "params": params, **{k: (round(v, 3) if isinstance(v, float) else v)
                                                                    for k, v in m.items()}}))
    if report["errors"]:
        print("cache errors:", report["errors"][:5], file=sys.stderr)
    return 0


def cmd_history_test(args) -> int:
    """Replay the swing strategies over many years of daily bars. Read-only."""
    from trader import history, learning
    from trader.data import BarCache
    from trader.strategies import SWING
    from trader.timeutil import utcnow
    settings = _settings(args, require_credentials=not args.offline)
    setup_logging(None, args.verbose)
    universe = [s.strip().upper() for s in args.symbols.split(",")] if args.symbols else list(settings.universe)
    cache = BarCache(settings.state_dir / "cache")
    if args.offline:
        daily = history.load_cached(cache, universe)
    else:
        _, _, md = _live_stack(settings)
        start = date.fromisoformat(args.start) if args.start else history.default_start()
        # Up to yesterday, so a half-finished bar for today is never part of the test.
        daily = history.download(md, cache, universe, start, utcnow().date() - timedelta(days=1),
                                 settings.daily_feed)
    learned = learning.load_current(settings.state_dir)["strategies"]
    weights = {name: float((learned.get(name) or {}).get("weight", SWING[name].default_weight)) for name in SWING}
    # An idle recipe slot has no recipe of its own; leave it out rather than replay its placeholder.
    current = {name: (learned.get(name) or {}).get("params") or dict(SWING[name].defaults) for name in SWING
               if SWING[name].default_weight > 0 or weights[name] > 0}
    try:
        doc, path = history.run_and_write(settings.state_dir, daily, current, weights=weights)
    except ValueError as exc:
        print(f"cannot run the test: {exc}", file=sys.stderr)
        return 1
    main = doc["variants"]["current settings, all symbols"]
    same = main["benchmark_same_money"]
    print(f"{doc['test_from']} to {doc['test_to']}: bot {main['curve']['per_year'] * 100:+.1f}% a year "
          f"(worst fall {main['curve']['max_drawdown'] * 100:.1f}%); the same share of money held in SPY "
          f"{same['per_year'] * 100:+.1f}% a year (worst fall {same['max_drawdown'] * 100:.1f}%)")
    print(f"report: {path}")
    return 0


def cmd_scoreboard(args) -> int:
    """Account vs SPY, paper results by strategy, and paper fills vs the backtest. Read-only."""
    from trader import scoreboard
    from trader.data import BarCache
    from trader.ledger import Ledger
    settings = _settings(args, require_credentials=False)
    setup_logging(None, args.verbose)
    cache = BarCache(settings.state_dir / "cache")
    ledger = Ledger(settings.state_dir / "trader.sqlite3")
    try:
        board = scoreboard.build(ledger, cache, settings.research_feed,
                                 cache.load_daily("daily", scoreboard.BENCHMARK, "all"))
    finally:
        ledger.close()
    for line in scoreboard.render(board):
        print(line)
    return 0


def cmd_status(args) -> int:
    settings = _settings(args, require_credentials=False)
    path = settings.state_dir / "status.json"
    if not path.exists():
        print(f"no status at {path}")
        return 1
    print(path.read_text(encoding="utf-8"))
    return 0


def cmd_doctor(args) -> int:
    """Read-only connectivity check. Sends no orders."""
    from trader.timeutil import utcnow
    settings = _settings(args)
    rest, broker, md = _live_stack(settings)
    acct = broker.account()
    print(f"account: status={acct.get('status')} equity={acct.get('equity')} last_equity={acct.get('last_equity')} "
          f"shorting={acct.get('shorting_enabled')} pdt={acct.get('pattern_day_trader')}")
    print(f"clock: {rest.get_clock()}")
    today = utcnow().date()
    print(f"calendar: {broker.calendar(today, today + timedelta(days=3))[:2]}")
    prices = md.latest_prices(list(settings.universe), settings.live_feed)
    print(f"latest prices: {len(prices)}/{len(settings.universe)} symbols, e.g. "
          + ", ".join(f"{k} {v[0]:.2f}" for k, v in list(prices.items())[:5]))
    shortable = 0
    for sym in settings.universe:
        a = broker.asset(sym)
        shortable += bool(a.get("shortable") and a.get("easy_to_borrow"))
    print(f"assets: {shortable}/{len(settings.universe)} shortable & easy to borrow")
    print(f"open orders: {len(rest.list_orders(status='open'))}, positions: {len(broker.positions())}")
    print(f"requests made: {rest.request_count} (all GET)")
    return 0


def cmd_selftest(args) -> int:
    from trader import selftest
    setup_logging(None, args.verbose)
    logging.getLogger().setLevel(logging.WARNING)
    return selftest.main()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="trader", description="Alpaca paper-trading engine (paper only)")
    parser.add_argument("--state-dir")
    parser.add_argument("--env-file")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("run", help="run the trading engine")
    p.add_argument("--no-dashboard", action="store_true")
    p.set_defaults(func=cmd_run)
    p = sub.add_parser("nightly", help="run the nightly study now")
    p.add_argument("--date")
    p.add_argument("--no-coach", action="store_true")
    p.set_defaults(func=cmd_nightly)
    p = sub.add_parser("backtest", help="backtest strategies on recent history")
    p.add_argument("--strategy")
    p.add_argument("--days", type=int, default=120)
    p.add_argument("--swing-days", type=int, default=250)
    p.add_argument("--symbols")
    p.add_argument("--grid", action="store_true")
    p.set_defaults(func=cmd_backtest)
    p = sub.add_parser("history-test", help="test the swing strategies over many years (read-only)")
    p.add_argument("--start", help="first day of history to download (default: about 11 years ago)")
    p.add_argument("--symbols")
    p.add_argument("--offline", action="store_true", help="use the long history already in the cache")
    p.set_defaults(func=cmd_history_test)
    sub.add_parser("scoreboard", help="account vs SPY and paper fills vs the backtest (read-only)"
                   ).set_defaults(func=cmd_scoreboard)
    sub.add_parser("status", help="print the last status snapshot").set_defaults(func=cmd_status)
    sub.add_parser("doctor", help="read-only connectivity check").set_defaults(func=cmd_doctor)
    sub.add_parser("selftest", help="offline full-day rehearsal").set_defaults(func=cmd_selftest)
    args = parser.parse_args(argv)
    try:
        return int(args.func(args) or 0)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
