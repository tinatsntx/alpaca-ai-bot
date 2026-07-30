from __future__ import annotations

from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import urllib.parse
from unittest.mock import patch

from alpaca_bot.cli import build_parser, main
from alpaca_bot.domain import canonical_json
from alpaca_bot.market_data_adapter import JsonReadResponse
from alpaca_bot.swing_shadow import (
    LIVE_MONEY_AUTHORITY,
    STRATEGY_EDGE,
    SWING_EXECUTION_AUTHORITY,
    SwingDailyBarBatch,
    SwingDailyBarRest,
    build_swing_daily_bars_request,
    run_swing_shadow,
)
from alpaca_bot.swing_strategy import DailyBar


UTC = timezone.utc
OBSERVED = datetime(2026, 7, 28, 15, 0, tzinfo=UTC)
RECEIVED = OBSERVED + timedelta(seconds=1)


def daily_bars(symbol: str, count: int = 205) -> tuple[DailyBar, ...]:
    start = date(2026, 1, 1)
    return tuple(
        DailyBar(
            symbol=symbol,
            session_date=start + timedelta(days=index),
            open=Decimal("100"),
            high=Decimal("101"),
            low=Decimal("99"),
            close=Decimal("100"),
            volume=Decimal("1000000"),
        )
        for index in range(count)
    )


def batch(symbol: str) -> SwingDailyBarBatch:
    bars = daily_bars(symbol)
    return SwingDailyBarBatch(
        symbol=symbol,
        observed_at_utc=OBSERVED,
        received_at_utc=RECEIVED,
        bars=bars,
        source_request_sha256=hashlib.sha256(symbol.encode("ascii")).hexdigest(),
        source_record_sha256s=("a" * 64,) * len(bars),
        provider_request_id_sha256="b" * 64,
    )


class FakeReader:
    def fetch_completed_daily_bars(
        self,
        symbol: str,
        *,
        observed_at_utc: datetime,
    ) -> SwingDailyBarBatch:
        if observed_at_utc != OBSERVED:
            raise AssertionError("shadow observation changed")
        return batch(symbol)


class FakeTransport:
    def __init__(self, payload: object) -> None:
        self.payload = payload
        self.requests = []

    def get_json(self, request, *, timeout_seconds: float):  # type: ignore[no-untyped-def]
        self.requests.append((request, timeout_seconds))
        return JsonReadResponse(
            payload=self.payload,
            final_url=request.url,
            request_id="request-123",
        )


class SwingShadowRequestTests(unittest.TestCase):
    def test_request_is_fixed_origin_iex_raw_daily_get(self) -> None:
        request = build_swing_daily_bars_request(
            "spy",
            observed_at_utc=OBSERVED,
        )
        parsed = urllib.parse.urlsplit(request.url)
        query = urllib.parse.parse_qs(parsed.query)
        self.assertEqual("https", parsed.scheme)
        self.assertEqual("data.alpaca.markets", parsed.netloc)
        self.assertEqual("/v2/stocks/SPY/bars", parsed.path)
        self.assertEqual(["1Day"], query["timeframe"])
        self.assertEqual(["iex"], query["feed"])
        self.assertEqual(["raw"], query["adjustment"])
        self.assertEqual(["desc"], query["sort"])
        self.assertEqual(["300"], query["limit"])
        self.assertEqual("stock_bars", request.endpoint)

    def test_reader_excludes_current_new_york_session_and_sorts(self) -> None:
        transport = FakeTransport(
            {
                "symbol": "SPY",
                "bars": [
                    {
                        "t": "2026-07-28T04:00:00Z",
                        "o": 102,
                        "h": 103,
                        "l": 101,
                        "c": 102,
                        "v": 2_000_000,
                    },
                    {
                        "t": "2026-07-27T04:00:00Z",
                        "o": 101,
                        "h": 102,
                        "l": 100,
                        "c": 101,
                        "v": 1_500_000,
                    },
                    {
                        "t": "2026-07-24T04:00:00Z",
                        "o": 100,
                        "h": 101,
                        "l": 99,
                        "c": 100,
                        "v": 1_000_000,
                    },
                ],
            }
        )
        reader = SwingDailyBarRest(
            transport=transport,
            clock=lambda: RECEIVED,
        )
        result = reader.fetch_completed_daily_bars(
            "SPY",
            observed_at_utc=OBSERVED,
        )
        self.assertEqual(
            (date(2026, 7, 24), date(2026, 7, 27)),
            tuple(item.session_date for item in result.bars),
        )
        self.assertEqual(2, len(result.source_record_sha256s))
        self.assertEqual(
            hashlib.sha256(b"request-123").hexdigest(),
            result.provider_request_id_sha256,
        )
        self.assertEqual(1, len(transport.requests))


class SwingShadowReportTests(unittest.TestCase):
    def test_report_is_counterfactual_and_has_zero_mutation_authority(self) -> None:
        first = run_swing_shadow(reader=FakeReader(), observed_at_utc=OBSERVED)
        second = run_swing_shadow(reader=FakeReader(), observed_at_utc=OBSERVED)
        self.assertEqual(first, second)
        self.assertEqual("SHADOW_COMPLETE", first["status"])
        self.assertEqual(SWING_EXECUTION_AUTHORITY, first["execution_authority"])
        self.assertEqual(STRATEGY_EDGE, first["strategy_edge"])
        self.assertEqual(LIVE_MONEY_AUTHORITY, first["live_money_execution"])
        for field in (
            "trading_clients_created",
            "execution_adapters_created",
            "order_intents_created",
            "client_order_ids_created",
            "orders_submitted",
            "cancellations_submitted",
            "replacements_submitted",
            "position_mutations",
        ):
            self.assertEqual(0, first[field], field)
        self.assertEqual(4, len(first["decisions"]))  # type: ignore[arg-type]
        for decision in first["decisions"]:  # type: ignore[union-attr]
            self.assertTrue(decision["counterfactual_only"])
            self.assertIsNone(decision["order_plan"])
        digest = first["report_sha256"]
        unsigned = dict(first)
        unsigned.pop("report_sha256")
        self.assertEqual(
            hashlib.sha256(canonical_json(unsigned).encode("utf-8")).hexdigest(),
            digest,
        )

    def test_shadow_module_has_no_trading_or_intent_dependencies(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "swing_shadow.py"
        ).read_text(encoding="utf-8")
        for forbidden in (
            "from .broker",
            "from .execution",
            "from .storage",
            "OrderExecutor",
            "OrderIntent",
            "create_armed_paper_broker",
            "close_owned_quantity",
        ):
            self.assertNotIn(forbidden, source)


class SwingShadowCliTests(unittest.TestCase):
    def test_parser_exposes_swing_shadow(self) -> None:
        args = build_parser().parse_args(["swing-shadow"])
        self.assertEqual("swing-shadow", args.command)

    def test_parser_exposes_registered_swing_run(self) -> None:
        args = build_parser().parse_args(["swing-run"])
        self.assertEqual("swing-run", args.command)

    def test_cli_writes_only_sanitized_shadow_report(self) -> None:
        class CurrentReader:
            def fetch_completed_daily_bars(
                self,
                symbol: str,
                *,
                observed_at_utc: datetime,
            ) -> SwingDailyBarBatch:
                bars = daily_bars(symbol)
                return SwingDailyBarBatch(
                    symbol=symbol,
                    observed_at_utc=observed_at_utc,
                    received_at_utc=observed_at_utc + timedelta(seconds=1),
                    bars=bars,
                    source_request_sha256=hashlib.sha256(
                        symbol.encode("ascii")
                    ).hexdigest(),
                    source_record_sha256s=("c" * 64,) * len(bars),
                    provider_request_id_sha256=None,
                )

        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            output = io.StringIO()
            with (
                patch(
                    "alpaca_bot.cli._require_rotated_credentials",
                    return_value=("not-emitted-key", "not-emitted-secret"),
                ),
                patch(
                    "alpaca_bot.swing_shadow.SwingDailyBarRest",
                    return_value=CurrentReader(),
                ),
                redirect_stdout(output),
            ):
                exit_code = main(
                    [
                        "--state-root",
                        str(state_root),
                        "swing-shadow",
                    ]
                )
            self.assertEqual(0, exit_code)
            emitted = json.loads(output.getvalue())
            self.assertEqual("SHADOW_COMPLETE", emitted["status"])
            self.assertEqual(0, emitted["orders_submitted"])
            self.assertFalse((state_root / "core.sqlite3").exists())
            report_path = state_root / "swing-shadow" / "latest_report.json"
            self.assertTrue(report_path.is_file())
            stored = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertNotIn("runtime_report", stored)
            encoded = json.dumps(stored, sort_keys=True)
            self.assertNotIn("not-emitted-key", encoded)
            self.assertNotIn("not-emitted-secret", encoded)


if __name__ == "__main__":
    unittest.main()
