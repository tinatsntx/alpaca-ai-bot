"""Compatibility constants for the V4 migration.

There is intentionally no live/paper boolean or generic endpoint setting.
Typed V4 configuration lives in :mod:`alpaca_bot.config`.
"""

SUPPORTED_MODES = (
    "offline_backtest",
    "historical_replay",
    "live_data_shadow",
    "live_data_dry_run",
    "alpaca_paper_smoke",
    "alpaca_paper_canary",
    "alpaca_paper_bounded",
)
DEFAULT_MODE = "offline_backtest"
RESEARCH_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
INITIAL_PAPER_SYMBOL = "SPY"
