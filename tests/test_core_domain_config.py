from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
from decimal import Decimal
import unittest
from unittest.mock import patch

import alpaca_bot
import alpaca_bot.broker as broker_module
from alpaca_bot.broker import AlpacaPaperPreflightClient, EndpointGuardedBroker
from alpaca_bot.config import (
    PAPER_TRADING_HOST,
    ConfigurationError,
    RuntimeConfig,
    authority_mode_for_run_label,
    get_risk_profile,
    runtime_config_from_mapping,
    validate_paper_host,
)
from alpaca_bot.domain import (
    OrderSide,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    V4RunLabel,
    deterministic_client_order_id,
    finite_decimal,
)


NOW = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)


def candidate(**overrides: object) -> TradeCandidate:
    values: dict[str, object] = {
        "stable_id": "candidate-1",
        "strategy_id": "strategy-1",
        "strategy_version": "v1",
        "symbol": "SPY",
        "side": OrderSide.BUY,
        "observed_at_utc": NOW,
        "available_at_utc": NOW,
        "run_id": "run-1",
        "correlation_id": "corr-1",
        "source_event_ids": ("event-1",),
        "base_notional": Decimal("10"),
        "model_id": "model-1",
    }
    values.update(overrides)
    return TradeCandidate(**values)  # type: ignore[arg-type]


class DomainAndConfigurationTests(unittest.TestCase):
    def test_exact_paper_host_only(self) -> None:
        self.assertEqual(PAPER_TRADING_HOST, validate_paper_host(PAPER_TRADING_HOST))
        for unsafe in (
            PAPER_TRADING_HOST + "/",
            "http://paper-api.alpaca.markets",
            "https://paper-api.alpaca.markets.example",
            "https://example.invalid",
        ):
            with self.subTest(unsafe=unsafe), self.assertRaises(ConfigurationError):
                validate_paper_host(unsafe)

    def test_all_eight_external_labels_are_exact_and_mapped(self) -> None:
        self.assertEqual(
            {
                "offline_backtest",
                "historical_replay",
                "live_data_shadow",
                "live_data_dry_run",
                "alpaca_paper_smoke",
                "alpaca_paper_canary",
                "alpaca_paper_bounded",
                "alpaca_paper_swing",
            },
            {item.value for item in V4RunLabel},
        )
        self.assertIs(
            authority_mode_for_run_label(V4RunLabel.HISTORICAL_REPLAY),
            RuntimeMode.OFFLINE,
        )
        self.assertIs(
            authority_mode_for_run_label(V4RunLabel.LIVE_DATA_SHADOW),
            RuntimeMode.CONNECTIVITY,
        )
        self.assertIs(
            authority_mode_for_run_label(V4RunLabel.ALPACA_PAPER_CANARY),
            RuntimeMode.PAPER_ARMED,
        )
        self.assertIs(
            authority_mode_for_run_label(V4RunLabel.ALPACA_PAPER_SWING),
            RuntimeMode.PAPER_ARMED,
        )
        with self.assertRaises(ConfigurationError):
            authority_mode_for_run_label("live")

    def test_runtime_label_mode_and_profile_cannot_disagree(self) -> None:
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            expected_account_id="paper-account",
        )
        self.assertIs(config.run_label, V4RunLabel.ALPACA_PAPER_SMOKE)
        with self.assertRaises(ConfigurationError):
            RuntimeConfig(
                mode=RuntimeMode.PAPER_ARMED,
                profile=RiskProfileName.SMOKE,
                run_label=V4RunLabel.ALPACA_PAPER_CANARY,
                expected_account_id="paper-account",
            )
        with self.assertRaises(ConfigurationError):
            RuntimeConfig(
                mode=RuntimeMode.CONNECTIVITY,
                profile=RiskProfileName.SMOKE,
            )

    def test_paper_mode_requires_one_approved_unleveraged_etf_symbol(self) -> None:
        for symbols in (("SPY", "QQQ"), ("AAPL",), ()):
            with self.subTest(symbols=symbols), self.assertRaises(ConfigurationError):
                RuntimeConfig(
                    mode=RuntimeMode.PAPER_ARMED,
                    profile=RiskProfileName.SMOKE,
                    expected_account_id="paper-account",
                    allowlisted_symbols=symbols,
                )
        for symbol in ("SPY", "QQQ", "IWM", "DIA"):
            with self.subTest(symbol=symbol):
                config = RuntimeConfig(
                    mode=RuntimeMode.PAPER_ARMED,
                    profile=RiskProfileName.SMOKE,
                    expected_account_id="paper-account",
                    allowlisted_symbols=(symbol,),
                )
                self.assertEqual((symbol,), config.allowlisted_symbols)

    def test_profiles_match_fixed_v4_envelopes(self) -> None:
        expected = {
            RiskProfileName.OFFLINE: ("0", "0", 0, 0, 0, "0"),
            RiskProfileName.CONNECTIVITY: ("0", "0", 0, 0, 0, "0"),
            RiskProfileName.SMOKE: ("25", "25", 1, 4, 1, "5"),
            RiskProfileName.CANARY: ("25", "25", 1, 4, 1, "5"),
            RiskProfileName.BOUNDED_CHAMPION: ("100", "100", 1, 12, 3, "10"),
            RiskProfileName.SWING: (
                "50000",
                "150000",
                3,
                8,
                4,
                "12000",
            ),
        }
        for name, values in expected.items():
            profile = get_risk_profile(name)
            actual = (
                format(profile.max_order_notional, "f"),
                format(profile.max_gross_notional, "f"),
                profile.max_positions,
                profile.max_submissions_per_day,
                profile.max_round_trips_per_day,
                format(profile.max_daily_loss, "f"),
            )
            self.assertEqual(values, actual)

    def test_generic_endpoint_proxy_and_delayed_feed_are_rejected(self) -> None:
        for forbidden in ("base_" + "url", "url_" + "override", "proxy"):
            with self.subTest(forbidden=forbidden), self.assertRaises(ConfigurationError):
                runtime_config_from_mapping(
                    {
                        "mode": RuntimeMode.OFFLINE,
                        "profile": RiskProfileName.OFFLINE,
                        forbidden: "https://example.invalid",
                    }
                )
        with self.assertRaises(ConfigurationError):
            RuntimeConfig(
                mode=RuntimeMode.OFFLINE,
                profile=RiskProfileName.OFFLINE,
                feed="delayed_sip",
            )

    def test_candidate_is_immutable_utc_and_rejects_nonfinite_values(self) -> None:
        value = candidate(symbol="spy")
        self.assertEqual("SPY", value.symbol)
        with self.assertRaises(FrozenInstanceError):
            value.symbol = "QQQ"  # type: ignore[misc]
        with self.assertRaises(ValueError):
            candidate(observed_at_utc=datetime(2026, 7, 20, 15, 0))
        for bad in (Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                candidate(base_notional=bad)
        with self.assertRaises(TypeError):
            finite_decimal(1.25, "money")

    def test_client_order_id_is_deterministic_bounded_and_namespaced(self) -> None:
        kwargs = {
            "run_id": "run-1",
            "strategy_id": "strategy-1",
            "model_id": "model-1",
            "intent_id": "intent-1",
        }
        first = deterministic_client_order_id(**kwargs)
        second = deterministic_client_order_id(**kwargs)
        self.assertEqual(first, second)
        self.assertTrue(first.startswith("AAB4:"))
        self.assertLessEqual(len(first), 48)
        self.assertNotIn("strategy-1", first)

    def test_preflight_client_is_lazy_read_only_and_redacts_repr(self) -> None:
        with patch.dict("os.environ", {"AAB4_CI_OFFLINE": ""}):
            adapter = AlpacaPaperPreflightClient(
                api_key="fake-key", secret_key="fake-secret"
            )
        self.assertEqual(PAPER_TRADING_HOST, adapter.trading_host)
        self.assertFalse(hasattr(adapter, "submit_order"))
        self.assertFalse(hasattr(adapter, "cancel_order"))
        self.assertFalse(hasattr(broker_module, "AlpacaPaperRestBroker"))
        self.assertFalse(hasattr(alpaca_bot, "AlpacaPaperRestBroker"))
        rendered = repr(adapter)
        self.assertNotIn("fake-key", rendered)
        self.assertNotIn("fake-secret", rendered)
        self.assertIn("REDACTED", rendered)

        class UnsafeBroker:
            trading_host = "https://example.invalid"

        with self.assertRaises(ConfigurationError):
            EndpointGuardedBroker(UnsafeBroker())  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
