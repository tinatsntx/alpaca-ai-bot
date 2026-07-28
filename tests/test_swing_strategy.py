from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from alpaca_bot.swing_strategy import (
    SWING_STRATEGY_ID,
    SWING_STRATEGY_VERSION,
    DailyBar,
    SwingAction,
    SwingConfig,
    SwingSignal,
    SwingStrategyError,
    average_true_range,
    evaluate_swing_signal,
    simple_moving_average,
    wilder_rsi,
)


START_DATE = date(2025, 6, 2)


def ramp(start: str, step: str, count: int) -> list[Decimal]:
    begin = Decimal(start)
    delta = Decimal(step)
    return [begin + delta * index for index in range(count)]


def make_bars(
    closes: list[Decimal],
    *,
    symbol: str = "SPY",
    spread: Decimal = Decimal("1"),
) -> tuple[DailyBar, ...]:
    bars: list[DailyBar] = []
    previous = closes[0]
    for index, close in enumerate(closes):
        open_price = previous
        high = max(open_price, close) + spread
        low = min(open_price, close) - spread
        if low <= 0:
            low = Decimal("0.01")
        bars.append(
            DailyBar(
                symbol=symbol,
                session_date=START_DATE + timedelta(days=index),
                open=open_price,
                high=high,
                low=low,
                close=close,
                volume=Decimal("1000"),
            )
        )
        previous = close
    return tuple(bars)


def uptrend_pullback_closes() -> list[Decimal]:
    """Rising 200-bar ramp, then two sharp down closes above the trend SMA."""

    return ramp("50", "0.5", 200) + [Decimal("145"), Decimal("141")]


class IndicatorTests(unittest.TestCase):
    def test_registered_identity(self) -> None:
        self.assertEqual("SWING_RSI2_SMA200_V1", SWING_STRATEGY_ID)
        self.assertEqual("REGISTERED_SWING_V1", SWING_STRATEGY_VERSION)

    def test_simple_moving_average_known_value(self) -> None:
        bars = make_bars([Decimal(value) for value in ("1", "2", "3", "4", "5")])
        self.assertEqual(Decimal("4"), simple_moving_average(bars, 3))
        self.assertEqual(Decimal("3"), simple_moving_average(bars, 5))

    def test_simple_moving_average_insufficient_history(self) -> None:
        bars = make_bars([Decimal("10"), Decimal("11")])
        self.assertIsNone(simple_moving_average(bars, 3))

    def test_wilder_rsi_known_value(self) -> None:
        # Deltas +1, +1, -1 with lookback 2: initial gain 1 / loss 0, then one
        # Wilder step gives gain 0.5 / loss 0.5, an exact RSI of 50.
        closes = [Decimal(value) for value in ("100", "101", "102", "101")]
        self.assertEqual(Decimal("50"), wilder_rsi(make_bars(closes), 2))

    def test_wilder_rsi_all_gain_and_all_loss(self) -> None:
        gains = make_bars([Decimal(value) for value in ("100", "101", "102")])
        losses = make_bars([Decimal(value) for value in ("100", "99", "98")])
        self.assertEqual(Decimal("100"), wilder_rsi(gains, 2))
        self.assertEqual(Decimal("0"), wilder_rsi(losses, 2))

    def test_wilder_rsi_insufficient_history(self) -> None:
        bars = make_bars([Decimal("100"), Decimal("101")])
        self.assertIsNone(wilder_rsi(bars, 2))

    def test_average_true_range_known_values(self) -> None:
        def bar(day: int, values: tuple[str, str, str, str]) -> DailyBar:
            open_price, high, low, close = (Decimal(value) for value in values)
            return DailyBar(
                symbol="SPY",
                session_date=START_DATE + timedelta(days=day),
                open=open_price,
                high=high,
                low=low,
                close=close,
                volume=Decimal("1000"),
            )

        bars = (
            bar(0, ("9", "10", "8", "9")),
            bar(1, ("9", "11", "9", "10")),
            bar(2, ("10", "12", "10", "11")),
        )
        # True ranges are 2 and 2; the initial mean is exactly 2.
        self.assertEqual(Decimal("2"), average_true_range(bars, 2))
        # Appending a bar with true range 4 Wilder-smooths to (2*1 + 4)/2 = 3.
        extended = (*bars, bar(3, ("11", "15", "11", "12")))
        self.assertEqual(Decimal("3"), average_true_range(extended, 2))

    def test_average_true_range_insufficient_history(self) -> None:
        bars = make_bars([Decimal("100"), Decimal("101")])
        self.assertIsNone(average_true_range(bars, 2))

    def test_series_ordering_and_duplicates_rejected(self) -> None:
        first, second = make_bars([Decimal("100"), Decimal("101")])
        with self.assertRaises(SwingStrategyError):
            simple_moving_average((second, first), 1)
        duplicate = replace(second, session_date=first.session_date)
        with self.assertRaises(SwingStrategyError):
            simple_moving_average((first, duplicate), 1)
        mixed = replace(second, symbol="QQQ")
        with self.assertRaises(SwingStrategyError):
            simple_moving_average((first, mixed), 1)

    def test_lookback_validation(self) -> None:
        bars = make_bars([Decimal("100"), Decimal("101")])
        for lookback in (0, -1, True, "2"):
            with self.assertRaises(SwingStrategyError):
                simple_moving_average(bars, lookback)  # type: ignore[arg-type]


class DailyBarTests(unittest.TestCase):
    def test_valid_bar_normalizes_symbol(self) -> None:
        bar = DailyBar(
            symbol=" spy ",
            session_date=START_DATE,
            open=Decimal("10"),
            high=Decimal("11"),
            low=Decimal("9"),
            close=Decimal("10.5"),
            volume=Decimal("0"),
        )
        self.assertEqual("SPY", bar.symbol)

    def test_invalid_bars_rejected(self) -> None:
        valid = {
            "symbol": "SPY",
            "session_date": START_DATE,
            "open": Decimal("10"),
            "high": Decimal("11"),
            "low": Decimal("9"),
            "close": Decimal("10.5"),
            "volume": Decimal("1000"),
        }
        invalid_overrides = (
            {"symbol": "  "},
            {"session_date": datetime(2025, 6, 2, tzinfo=timezone.utc)},
            {"open": Decimal("0")},
            {"close": Decimal("-1")},
            {"close": Decimal("12")},  # high below close
            {"low": Decimal("10.2")},  # low above open
            {"high": Decimal("8"), "low": Decimal("12")},
            {"volume": Decimal("-1")},
            {"open": 10},  # not a Decimal
        )
        for overrides in invalid_overrides:
            with self.assertRaises(SwingStrategyError):
                DailyBar(**{**valid, **overrides})  # type: ignore[arg-type]


class SwingConfigTests(unittest.TestCase):
    def test_registered_defaults_construct(self) -> None:
        config = SwingConfig()
        self.assertEqual(200, config.trend_sma_lookback)
        self.assertEqual(2, config.rsi_lookback)
        self.assertEqual(Decimal("10"), config.rsi_entry_threshold)
        self.assertEqual(Decimal("70"), config.rsi_exit_threshold)
        self.assertEqual(5, config.exit_sma_lookback)
        self.assertEqual(14, config.atr_lookback)
        self.assertEqual(Decimal("2"), config.atr_stop_multiple)
        self.assertEqual(10, config.max_holding_sessions)
        self.assertEqual(("SPY", "QQQ", "IWM", "DIA"), config.universe)

    def test_registered_values_are_immutable(self) -> None:
        config = SwingConfig()
        deviations = (
            ("trend_sma_lookback", 100),
            ("rsi_lookback", 3),
            ("rsi_entry_threshold", Decimal("15")),
            ("rsi_exit_threshold", Decimal("60")),
            ("exit_sma_lookback", 6),
            ("atr_lookback", 10),
            ("atr_stop_multiple", Decimal("3")),
            ("max_holding_sessions", 5),
            ("strategy_id", "SWING_OTHER"),
            ("strategy_version", "UNREGISTERED"),
        )
        for name, value in deviations:
            with self.assertRaises(SwingStrategyError, msg=name):
                replace(config, **{name: value})

    def test_universe_validation(self) -> None:
        self.assertEqual(("SPY", "QQQ"), SwingConfig(universe=("spy", "qqq")).universe)
        for universe in ((), ("SPY", "SPY"), ("AAPL",), ("SPY", "MSFT")):
            with self.assertRaises(SwingStrategyError):
                SwingConfig(universe=universe)


class EvaluateSwingSignalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = SwingConfig()

    def evaluate(self, bars: tuple[DailyBar, ...], **kwargs: object):
        kwargs.setdefault("position_open", False)
        return evaluate_swing_signal(bars, config=self.config, **kwargs)  # type: ignore[arg-type]

    def test_insufficient_history_stands_aside_when_flat(self) -> None:
        bars = make_bars([Decimal("100")] * 20)
        signal = self.evaluate(bars)
        self.assertIs(SwingAction.STAND_ASIDE, signal.action)
        self.assertEqual(("insufficient_history",), signal.reason_codes)
        self.assertIsNone(signal.stop_price)

    def test_insufficient_history_holds_when_open_even_if_stop_breached(self) -> None:
        bars = make_bars([Decimal("100")] * 20)
        signal = self.evaluate(
            bars, position_open=True, entry_stop_price=Decimal("101")
        )
        self.assertIs(SwingAction.HOLD, signal.action)
        self.assertEqual(("insufficient_history",), signal.reason_codes)
        self.assertEqual(Decimal("101"), signal.stop_price)

    def test_entry_requires_trend_and_oversold(self) -> None:
        bars = make_bars(uptrend_pullback_closes())
        signal = self.evaluate(bars)
        self.assertIs(SwingAction.ENTER_LONG, signal.action)
        self.assertEqual(
            ("trend_filter_passed", "rsi_oversold_entry"), signal.reason_codes
        )
        atr = average_true_range(bars, self.config.atr_lookback)
        assert atr is not None
        self.assertEqual(Decimal("141") - Decimal("2") * atr, signal.stop_price)
        self.assertEqual(atr, signal.atr)
        self.assertEqual(bars[-1].session_date, signal.evaluated_session_date)

    def test_entry_blocked_when_not_oversold(self) -> None:
        bars = make_bars(ramp("50", "0.5", 200))
        signal = self.evaluate(bars)
        self.assertIs(SwingAction.STAND_ASIDE, signal.action)
        self.assertEqual(("rsi_not_oversold",), signal.reason_codes)

    def test_entry_blocked_below_trend_sma(self) -> None:
        bars = make_bars(ramp("150", "-0.25", 200))
        signal = self.evaluate(bars)
        self.assertIs(SwingAction.STAND_ASIDE, signal.action)
        self.assertEqual(("below_trend_sma",), signal.reason_codes)

    def test_entry_blocked_with_both_reasons(self) -> None:
        closes = ramp("150", "-0.25", 199) + [Decimal("102.5")]
        signal = self.evaluate(make_bars(closes))
        self.assertIs(SwingAction.STAND_ASIDE, signal.action)
        self.assertEqual(
            ("below_trend_sma", "rsi_not_oversold"), signal.reason_codes
        )

    def test_entry_blocked_when_stop_nonpositive(self) -> None:
        closes = ramp("4", "0.01", 200) + [Decimal("5.9"), Decimal("5.8")]
        signal = self.evaluate(make_bars(closes, spread=Decimal("3")))
        self.assertIs(SwingAction.STAND_ASIDE, signal.action)
        self.assertEqual(("stop_nonpositive",), signal.reason_codes)
        self.assertIsNone(signal.stop_price)

    def test_exit_on_rsi_alone(self) -> None:
        # Flat base, spike to 132, settle at 128, close 129: RSI(2) is exactly
        # 600/7 (about 85.7) while the close equals the 5-session SMA (129) so
        # no other exit trigger fires.
        closes = [Decimal("100")] * 200 + [
            Decimal("132"),
            Decimal("128"),
            Decimal("128"),
            Decimal("128"),
            Decimal("129"),
        ]
        bars = make_bars(closes)
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-3].session_date,
            entry_stop_price=Decimal("50"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(("rsi_exit",), signal.reason_codes)
        assert signal.rsi is not None
        self.assertGreater(signal.rsi, Decimal("70"))

    def test_exit_on_exit_sma_alone(self) -> None:
        # Rising base far above SMA200, one deep down close, then a rebound
        # close above the 5-session SMA with RSI(2) still under 70.
        closes = ramp("50", "0.25", 198) + [Decimal("90"), Decimal("99")]
        bars = make_bars(closes)
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-3].session_date,
            entry_stop_price=Decimal("1"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(("exit_sma_crossed",), signal.reason_codes)

    def test_exit_on_atr_stop_alone(self) -> None:
        closes = ramp("50", "0.25", 199) + [Decimal("99")]
        bars = make_bars(closes)
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-3].session_date,
            entry_stop_price=Decimal("99"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(("atr_stop_breached",), signal.reason_codes)

    def test_exit_on_trend_filter_lost_alone(self) -> None:
        bars = make_bars(ramp("150", "-0.25", 200))
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-3].session_date,
            entry_stop_price=Decimal("1"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(("trend_filter_lost",), signal.reason_codes)

    def test_exit_on_max_holding_sessions_alone(self) -> None:
        closes = ramp("50", "0.25", 199) + [Decimal("99")]
        bars = make_bars(closes)
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-11].session_date,
            entry_stop_price=Decimal("1"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(("max_holding_sessions_reached",), signal.reason_codes)

    def test_hold_path_keeps_entry_stop(self) -> None:
        closes = ramp("50", "0.25", 199) + [Decimal("99")]
        bars = make_bars(closes)
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-3].session_date,
            entry_stop_price=Decimal("1"),
        )
        self.assertIs(SwingAction.HOLD, signal.action)
        self.assertEqual(("hold_criteria_met",), signal.reason_codes)
        self.assertEqual(Decimal("1"), signal.stop_price)

    def test_exit_reasons_combine(self) -> None:
        bars = make_bars(ramp("150", "-0.25", 200))
        signal = self.evaluate(
            bars,
            position_open=True,
            entry_session_date=bars[-11].session_date,
            entry_stop_price=Decimal("150"),
        )
        self.assertIs(SwingAction.EXIT_LONG, signal.action)
        self.assertEqual(
            (
                "atr_stop_breached",
                "trend_filter_lost",
                "max_holding_sessions_reached",
            ),
            signal.reason_codes,
        )

    def test_evaluation_is_deterministic(self) -> None:
        bars = make_bars(uptrend_pullback_closes())
        self.assertEqual(self.evaluate(bars), self.evaluate(bars))

    def test_input_validation(self) -> None:
        bars = make_bars([Decimal("100")] * 20)
        with self.assertRaises(SwingStrategyError):
            evaluate_swing_signal((), config=self.config, position_open=False)
        with self.assertRaises(SwingStrategyError):
            self.evaluate(bars, entry_stop_price=Decimal("90"))
        with self.assertRaises(SwingStrategyError):
            self.evaluate(bars, entry_session_date=START_DATE)
        with self.assertRaises(SwingStrategyError):
            self.evaluate(
                bars,
                position_open=True,
                entry_session_date=bars[-1].session_date + timedelta(days=1),
            )
        with self.assertRaises(SwingStrategyError):
            self.evaluate(
                bars, position_open=True, entry_stop_price=Decimal("0")
            )

    def test_symbol_outside_configured_universe_rejected(self) -> None:
        config = SwingConfig(universe=("SPY",))
        bars = make_bars([Decimal("100")] * 20, symbol="QQQ")
        with self.assertRaises(SwingStrategyError):
            evaluate_swing_signal(bars, config=config, position_open=False)

    def test_signal_requires_reason_codes(self) -> None:
        with self.assertRaises(SwingStrategyError):
            SwingSignal(
                symbol="SPY",
                action=SwingAction.HOLD,
                reason_codes=(),
                close=Decimal("100"),
                sma_trend=None,
                rsi=None,
                atr=None,
                stop_price=None,
                evaluated_session_date=START_DATE,
            )


if __name__ == "__main__":
    unittest.main()
