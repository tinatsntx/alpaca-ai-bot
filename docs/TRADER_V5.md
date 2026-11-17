# Paper Trader v5 — lean engine

Status: active from 2026-09-22. Paper money only.

## Why it was rebuilt

The previous bot (`alpaca_bot/`, "V4") ran on Render for 17 sessions
(2026-08-28 → 2026-09-22) and placed **zero** orders:

| Outcome | Sessions | Cause |
| --- | --- | --- |
| Whole day blocked by a data/infra exception | 8 | any market-data hiccup, restart, or missing snapshot ended the day |
| The one setup never appeared | 5 | a single opening-range breakout, 4 ETFs, one try per symbol per day |
| Setup appeared, then rejected at the last gate | 4 | e.g. a quote 5.3 s old against a 5.0 s limit (2026-09-21) |
| Every symbol quarantined by 09:49 | 1 | normal IEX bar corrections treated as corruption (2026-09-22) |

The "30 stocks" existed only as a shadow research list with stock orders
hard-disabled, and the nightly "AI" was a small search that was structurally
barred from changing live trading. Every fix required hand-sealing a chain of
hash-pinned amendments, so each repair took a day and fixed one symptom.

## What it does now

| | |
| --- | --- |
| Universe | 30 liquid names: SPY QQQ IWM DIA XLF XLE AAPL MSFT NVDA AMZN META GOOGL TSLA AMD AVGO NFLX JPM BAC XOM UNH LLY COST WMT HD CRM ORCL MU PLTR UBER BA (`TRADER_UNIVERSE` can override, max 30) |
| Data | IEX real-time minute bars (free plan), polled every minute for all symbols in one request; SIP daily history |
| Styles | swing (multi-day, broker-side GTC stop), long and short (easy-to-borrow only). **Day trading is off** since 2026-10-19 (owner's decision after 115+ day trades with no edge); the intraday strategies are still studied nightly and `TRADER_DAY_TRADING=on` turns them back on (flat by 15:55 ET) |
| Risk | 0.5% equity risk/trade, 15% max position, 5 positions (day trades use at most 4, keeping one free for the 15:45 swing check), 90% gross cap, halt new entries at -2%/day, day trades pause below $25,500 (PDT) |
| Orders | marketable limit entry (10 bp collar, 60 s timeout) → immediate OCO take-profit + stop (or a plain stop) at the broker → exits cancel the bot's own protection, then market-close the bot's own shares |

### Strategies

| Name | Style | Idea |
| --- | --- | --- |
| `orb` | intraday, 1-min | first volume-confirmed close beyond the 15/30-minute opening range; no chasing |
| `vwap_pullback` | intraday, 5-min | trend-day pullback to VWAP/EMA, entered on resumption |
| `vwap_reversion` | intraday, 5-min | stretch beyond VWAP bands, entered on the first turn back, target VWAP |
| `late_momentum` | intraday, 1-min | first half-hour direction continued into the last half hour |
| `swing_rsi2` | swing, daily | RSI(2) pullback in the direction of the 200-day trend |
| `swing_breakout` | swing, daily | 20/55-day channel breakout aligned with the 50/200-day trend |
| `swing_recipe` | swing, daily | recipe slot: a swing strategy assembled from fixed building blocks, proposed by the AI coach; idle until a recipe passes the strategy lab |

All strategies are pure functions of bar history, used unchanged by the live
engine and the backtester (tests enforce no look-ahead).

### Nightly study ("learning to trade")

After each close (16:20 ET) `trader/learning.py`:

1. refreshes the cache: the last 120 sessions (~6 months) of IEX minute bars
   and ~2 years of daily bars for all 30 symbols;
2. backtests every setting in each strategy's small fixed grid, plus the
   settings the AI coach found on earlier nights, on the older 80 sessions;
   keeps the current setting (yesterday's pick, else the default) unless
   another is clearly better; and checks the choice on the latest 40 sessions
   (swing: 190/60 days);
3. blends that with the bot's own closed paper trades (which count double)
   into a weight: +0.5 bp/trade or better is favored (weight 1.5 = priority,
   never more risk), break-even trades at full size, slightly negative trades
   smaller, and a strategy losing more than 0.5 bp of equity per trade on 30+
   trades is **benched** until a later study shows it recovering;
4. asks an AI coach — OpenAI `gpt-6.1-sol` at `high` reasoning effort (owner's
   choice, 2026-10-06), active
   when `OPENAI_API_KEY` is set on the worker (`TRADER_COACH_MODEL` /
   `TRADER_COACH_EFFORT` override) — for plain-English notes and up to four
   **new settings** to try. It sees every setting tested that night, each
   strategy's declared bounds, what it found before and how those paper trials
   went, and what was already rejected. Each proposal must lie within the
   bounds and is backtested; it is adopted only if it matches or beats the
   current setting on the older sessions **and** makes money on the recent
   sessions, better than the current setting (one change per strategy per
   night). An adopted setting trades at **half size as a paper trial**; after
   15 of the bot's own paper trades it is kept at full size if it did not lose
   money per trade, otherwise retired. Found settings join the nightly
   candidates (`learning/variants.json`); rejected ones are remembered so the
   coach does not repeat them. The coach ran on `gpt-6-luna` at `max` for its
   first two nights (under a cent each); the owner switched it to Sol (about
   $2/$10 per 1M tokens) on 2026-09-24 and allowed values beyond the fixed
   grids on 2026-09-28;
5. writes tomorrow's settings (`learning/current.json`) and a plain-English
   report (`reports/latest.md`), including the **scoreboard**
   (`trader/scoreboard.py`, measurement only): the account since the bot's
   first session beside the same money held in SPY, paper results by strategy,
   and every closed day trade replayed through the backtester on the same
   minute bars, to show whether paper fills match what the backtest assumes.

P&L is measured in basis points of equity at the bot's real position sizes
after estimated costs (2 bp slippage per side + 0.3 bp fees): 1 bp of $30,000
is $3. Backtests are evidence, not promises.

Real-data findings before launch (2026-09-22). Over 120 sessions all four
intraday setups lost after costs with their default settings (-0.4 to -0.8
bp/trade; VWAP reversion's best variant -0.17). The RSI(2) swing was positive
for every grid variant (+1.0 to +4.6 bp/trade, 59-69% winners) and the channel
breakout was positive but noisy. A 60-session window had briefly made VWAP
reversion look good, which is why the study now uses 120 sessions. These
weights are re-decided every night; expect intraday activity to depend on
whether the setups start working again.

### Long-history test (2026-09-28)

`python -m trader history-test` downloads about ten years of daily bars and
replays the swing strategies as one account (real sizing, at most five
positions, marked to market daily), beside holding SPY with the same share of
the money. It is read-only and writes `reports/history-test.md`.

First run, 2016-10-25 to 2026-09-25, 30 symbols, both swing strategies:

| | per year | worst fall |
| --- | --- | --- |
| Bot's swing strategies (46% of the money at work on average) | +6.0% | -19.3% |
| The same share of money held in SPY | +7.3% | -16.8% |
| All of it held in SPY | +15.6% | -33.8% |

- The swing strategies did **not** beat simply holding SPY with the same
  money. They held up in the 2018 and 2020 falls and lagged badly in strong
  years (2019, 2023, 2025).
- `swing_rsi2` was close to zero over ten years (+0.3 bp per trade, t 0.2).
  Its good result over the last year does not hold up over the longer period.
- `swing_breakout` made +12 bp per trade (t 2.9), almost all from buying
  individual stocks. Those stocks were chosen in 2026 knowing they had done
  well, which flatters the result; on the six ETFs it made +5 bp (t 0.8),
  which cannot be told apart from luck.
- Short sales lost money in both strategies, and so did trades entered while
  SPY was below its 200-day average.
- The nightly study weights swing strategies on about 60 recent days
  (30-45 trades), too few to tell a good strategy from a lucky one.

### Strategy lab (2026-10-01)

Tuning six strategies that have no edge cannot create one, so the AI coach can
also propose whole swing **recipes** for the `swing_recipe` slot
(`trader/strategies/recipe.py`). A recipe is data: a setup (`rsi_dip`,
`channel_break`, `ma_cross`, `n_day_low`, `momentum`) with its length and level,
a trend filter, a side (buy, sell short, or both), an exit rule
(`ma_reclaim`, `channel_exit`, `rsi_recover`, `time_only`), an ATR stop and a
maximum hold, each within declared bounds. The code that runs a recipe is
fixed; the AI cannot change it.

Each proposed recipe goes through `trader/lab.py`: about ten years of daily
bars for the universe, replayed as one account with real sizing and the
position limit, split into a **search period** and a **held-back final two
years**. It must, in the search period, make at least 40 trades, have a
t-statistic of at least 2, beat the same share of money held in SPY, and make
money on the six ETFs alone (the stocks were picked with hindsight); and in the
held-back years, make at least 10 trades, make money per trade, and beat the
same money in SPY again. The AI sees search-period numbers but only pass or
fail for the held-back years. Every recipe tested is counted: with enough
tries, about one in twenty passes by luck, which is why a passing recipe then
trades at **half size** until 15 of its own paper trades confirm it (kept at
full size) or not (retired). While a recipe's positions are open, the slot
keeps that recipe and takes no new entries, so exits follow the rules the
positions were opened with.

Preview on real data (2016-10-25 to 2026-09-25), plain recipes, none passed:

| recipe | verdict |
| --- | --- |
| RSI(2) dip, buy only, above the 200-day average | search period +2.4%/yr vs +2.8% for the same money in SPY |
| 20-day breakout, both sides | held back +4.8%/yr vs +7.8% |
| 55-day breakout, buy only, 50-day above 200-day | held back +6.0%/yr vs +6.0% (tie) |
| 10-day closing low, buy only | search period t 1.9 (needs 2.0) |
| 60-day momentum above 10%, buy only | search period t 1.6 |

Each test takes about 0.3 seconds, so up to four recipes a night cost little.

## Daily timeline (New York time)

| Time | Action |
| --- | --- |
| 08:45 | prepare: account, learned settings, daily history, asset flags, reconcile |
| 09:30–15:40 | every minute: fetch bars (the swing check needs today's range) and, only when day trading is on, evaluate intraday strategies, size and enter; sync orders every 3–10 s |
| 15:45 | swing check: rule exits for swing positions, new swing entries |
| 15:55 | flatten every intraday position |
| 16:20 | nightly study |

Half days follow the official calendar (all times shift with the close).

## Operating it

- **Status page:** `.\ops\render_dashboard\open_trader_dashboard.ps1` (SSH tunnel to
  the worker's read-only page on 127.0.0.1:8765, opens http://127.0.0.1:18765/).
- **Quick status:** `.\ops\render_dashboard\trader_status.ps1 [-Report] [-Log 50]`.
- **ChatGPT Site dashboard:** `trader/sites_relay.py` posts the status every 60 s.
  The Overnight findings tab's "Bot's nightly study and AI coach" card reads
  `operator_view.nightly` (Site commit `ccc3432`); the AI's notes are sent only
  after `site_safe_text` removes anything the Site's content checks reject,
  because one rejected word blanks the whole dashboard. The "old cloud AI"
  card is the retired cloud-operator job (stopped 2026-09-22).
- **Phone alerts (Slack):** set `TRADER_SLACK_WEBHOOK_URL` (a Slack incoming-webhook
  URL) on the worker. `trader/alerts.py` then alerts on engine start/stop, failed
  protection or exits, share mismatches, the daily loss stop, a missed swing check, 10
  failed loop ticks, 5 minutes without market data, and 30 minutes of failed dashboard
  updates (with recovery notes), and sends one daily summary after the nightly study
  (which also reports a study that failed on both attempts). Alerts are fixed wording
  (only a validated symbol comes from the ledger; never exception text or AI notes), at
  most one per kind every 30 minutes and 40 a day; restart alerts mute after 5 starts
  in a day. Sending runs in its own thread: a Slack failure is only logged and never
  blocks trading. A malformed URL is ignored with a warning.
- **Outside heartbeat:** set `TRADER_HEARTBEAT_URL` (an `https://` ping URL, e.g. a
  free healthchecks.io check the owner creates). The worker sends a GET to it each
  minute while the engine's `status.json` is under 3 minutes old and stays silent
  otherwise, so the monitor alerts when the worker is dead or stuck. Set the check's
  period to 2 minutes and its grace to 5 minutes. The nightly study blocks the loop, so
  the engine marks itself busy for up to 45 minutes while it runs and the pings
  continue; a study that overruns that silences them.
- **Pause new entries:** create `/var/lib/aab4/private/trader/PAUSE` on the worker
  (`ssh srv-da7fcr2d0e5s73edq0p0@ssh.oregon.render.com touch /var/lib/aab4/private/trader/PAUSE`);
  delete it to resume. Exits and protection keep working while paused.
- **State on the worker** (`/var/lib/aab4/private/trader/`): `trader.sqlite3`
  (ledger), `status.json`, `learning/`, `reports/`, `cache/`, `logs/trader.log`.
- The Alpaca paper dashboard shows every order; bot orders have client ids
  starting with `t5-`.

## Local commands

```powershell
python -m trader selftest                      # offline full-day rehearsal
python -m trader doctor                        # read-only connectivity check (no orders)
python -m trader --state-dir runtime\trader backtest --days 60 [--grid]
python -m trader --state-dir runtime\trader nightly --no-coach
python -m trader --state-dir runtime\trader history-test   # swing strategies over ~10 years vs holding SPY
python -m trader --state-dir runtime\trader scoreboard     # needs the ledger and bar cache (run on the worker)
python -m trader status
```

## Deploying

1. All checks pass (see `AGENTS.md`); `main` is pushed.
2. Market closed; account flat or only bot swing positions.
3. Deploy the exact commit on the Render worker (auto-deploy is off). The
   container command is `python -I -B /opt/aab4/ops/render_worker/trader_launcher.py`.
4. Verify: `trader_status.ps1` shows `"mode": "PAPER"`, a fresh `updated_at`, and
   after 16:20 ET a new `learned_as_of`.

## Known limits

- IEX is ~2–3% of market volume; bars can be sparse for quieter names. The
  engine tolerates gaps and revisions (latest bar wins) and skips a symbol
  only when too little data exists.
- Paper fills are simulated by Alpaca and are usually kinder than real fills.
- Intraday sizing is mostly capped by the 15% position limit (tight stops), so
  a 0.5% risk budget is rarely fully used intraday; swing trades use it.
- No edge is claimed. The nightly study adapts which strategies trade, but
  past results do not guarantee future ones.
