from __future__ import annotations

import ast
from contextlib import redirect_stdout
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
import tempfile
from typing import cast
import unittest
from zoneinfo import ZoneInfo

from alpaca_bot.dynamic_watchlist_runtime import (
    CAUSAL_INPUT_SCHEMA,
    ENTITLEMENT_EVIDENCE_SCHEMA,
    CausalInputRejected,
    DynamicWatchlistRuntimeError,
    load_sanitized_entitlement_evidence,
    load_validated_watchlist_input,
    main,
    official_premarket_window,
    official_watchlist_cutoff_utc,
    publish_runtime_receipt,
    run_shadow_watchlist,
)
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern


UTC = timezone.utc
ROOT = Path(__file__).resolve().parents[1]
SESSION_DATE = date(2026, 7, 22)
OPEN = datetime(2026, 7, 22, 13, 30, tzinfo=UTC)
CLOSE = datetime(2026, 7, 22, 20, 0, tzinfo=UTC)
CUTOFF = datetime(2026, 7, 22, 13, 25, tzinfo=UTC)
OBSERVED = datetime(2026, 7, 22, 13, 25, 1, tzinfo=UTC)
NEW_YORK = ZoneInfo("America/New_York")
ZERO_COUNTERS = (
    "broker_clients_created",
    "order_intents_created",
    "client_order_ids_created",
    "orders_submitted",
    "orders_canceled",
    "orders_replaced",
    "position_mutations",
)


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def official_calendar() -> OfficialSessionCalendar:
    start = date(2026, 5, 25)
    covered: list[date] = []
    sessions = []
    cursor = start
    while cursor <= SESSION_DATE:
        covered.append(cursor)
        if cursor.weekday() < 5:
            sessions.append(
                session_from_eastern(
                    cursor,
                    calendar_version="alpaca_v2_test",
                    source="alpaca_paper_v2_calendar",
                )
            )
        cursor += timedelta(days=1)
    return OfficialSessionCalendar(
        sessions,
        covered_dates=covered,
        calendar_name="XNYS",
        calendar_version="alpaca_v2_test",
        source="alpaca_paper_v2_calendar",
    )


CALENDAR = official_calendar()


def official_calendar_document() -> dict[str, object]:
    sessions = []
    cursor = date(2026, 5, 25)
    covered = []
    while cursor <= SESSION_DATE:
        covered.append(cursor.isoformat())
        session = CALENDAR.session_on(cursor)
        if session is not None:
            sessions.append(
                {
                    "session_date": cursor.isoformat(),
                    "open_utc": session.open_utc.isoformat().replace("+00:00", "Z"),
                    "close_utc": session.close_utc.isoformat().replace("+00:00", "Z"),
                    "is_early_close": session.is_early_close,
                    "session_sha256": session.checksum,
                }
            )
        cursor += timedelta(days=1)
    return {
        "calendar_name": "XNYS",
        "calendar_version": "alpaca_v2_test",
        "source": "alpaca_paper_v2_calendar",
        "source_record_sha256": digest("calendar-source"),
        "available_at_utc": "2026-07-22T12:55:00Z",
        "calendar_sha256": CALENDAR.checksum,
        "covered_dates": covered,
        "sessions": sessions,
    }


def historical_volume_rows(
    *, symbol: str = "AAPL", feed: str = "IEX"
) -> list[dict[str, object]]:
    sessions = []
    cursor = SESSION_DATE - timedelta(days=1)
    while len(sessions) < 20:
        session = CALENDAR.session_on(cursor)
        if session is not None:
            sessions.append(session)
        cursor -= timedelta(days=1)
    return [
        {
            "symbol": symbol,
            "session_date": session.session_date.isoformat(),
            "cutoff_utc": datetime.combine(
                session.session_date, time(9, 25), tzinfo=NEW_YORK
            ).astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "available_at_utc": "2026-07-22T12:55:00Z",
            "cumulative_share_volume": "100000",
            "feed": feed,
            "official_session_sha256": session.checksum,
            "source_record_sha256s": [
                digest(f"history:{symbol}:{session.session_date.isoformat()}")
            ],
        }
        for session in sessions
    ]


def historical_eligibility_rows(
    *, symbol: str = "AAPL"
) -> list[dict[str, object]]:
    return [
        {
            "symbol": symbol,
            "session_date": row["session_date"],
            "official_session_sha256": row["official_session_sha256"],
            "eligible": True,
            "available_at_utc": row["cutoff_utc"],
            "source_record_sha256s": [
                digest(
                    f"eligibility:{symbol}:{row['session_date']}"
                )
            ],
            "reason_codes": [],
        }
        for row in historical_volume_rows(symbol=symbol)
    ]


def entitlement(*, feed: str = "IEX") -> dict[str, object]:
    return {
        "market_data_plan": "BASIC" if feed == "IEX" else "ALGO_TRADER_PLUS",
        "real_time_equity_feed": feed,
        "websocket_symbol_limit": 30 if feed == "IEX" else 1000,
        "screener_access": "UNVERIFIED" if feed == "IEX" else "VERIFIED",
        "news_access": "VERIFIED",
        "historical_limitations": (
            "LATEST_15_MINUTES_UNAVAILABLE" if feed == "IEX" else "NONE"
        ),
        "observed_at_utc": "2026-07-22T13:15:00Z",
    }


def asset(*, symbol: str = "AAPL") -> dict[str, object]:
    return {
        "symbol": symbol,
        "observed_at_utc": "2026-07-22T13:23:58Z",
        "available_at_utc": "2026-07-22T13:23:59Z",
        "exchange": "NASDAQ",
        "security_type": "COMMON_STOCK",
        "active": True,
        "tradable": True,
        "fractionable": True,
        "otc": False,
        "leveraged_or_inverse": False,
        "ipo_date": "1980-12-12",
        "metadata_complete": True,
        "security_status": "NORMAL",
        "security_status_at_utc": "2026-07-22T13:24:30Z",
        "corporate_action_status": "CLEAR",
        "last_reverse_split_at_utc": None,
        "sector": "TECHNOLOGY",
        "concentration_cluster": "TECHNOLOGY",
    }


def catalyst(*, symbol: str = "AAPL") -> dict[str, object]:
    return {
        "catalyst_id": f"cat_{symbol.lower()}_1",
        "symbol": symbol,
        "event_type": "RAISED_GUIDANCE",
        "direction": "POSITIVE",
        "materiality": "3",
        "source_tier": 1,
        "source_name": "Company IR",
        "source_record_id": f"src_{symbol.lower()}_1",
        "published_at_utc": "2026-07-22T13:19:59Z",
        "first_available_at_utc": "2026-07-22T13:20:00Z",
        "updated_at_utc": "2026-07-22T13:20:00Z",
        "headline_hash": digest("b"),
        "content_hash": digest("c"),
        "novelty": "NOVEL",
        "duplicate_group_id": f"dup_{symbol.lower()}_1",
        "contradiction_status": "CLEAR",
        "rumor_status": "CLEAR",
        "manipulation_risk": "LOW",
        "classifier_model_id": "catalyst_rules_v1",
        "classifier_prompt_id": "strict_catalyst_schema_v1",
        "classifier_schema_version": "catalyst_record_v1",
        "classification_confidence": "0.90",
        "reason_codes": [],
    }


def observation(*, symbol: str = "AAPL", feed: str = "IEX") -> dict[str, object]:
    return {
        "symbol": symbol,
        "feed": feed,
        "observed_at_utc": "2026-07-22T13:25:00Z",
        "available_at_utc": "2026-07-22T13:25:00Z",
        "prior_official_close": "100",
        "prior_close_split_consistent": True,
        "premarket_reference_price": "105",
        "premarket_reference_source": "QUOTE_MIDPOINT",
        "premarket_reference_event_at_utc": "2026-07-22T13:24:59Z",
        "premarket_share_volume": "200000",
        "premarket_dollar_volume": "21000000",
        "premarket_volume_through_utc": "2026-07-22T13:25:00Z",
        "premarket_volume_source_record_sha256s": [
            digest(f"current-volume:{symbol}")
        ],
        "historical_same_cutoff_volume_evidence": historical_volume_rows(
            symbol=symbol, feed=feed
        ),
        "historical_security_eligibility_evidence": (
            historical_eligibility_rows(symbol=symbol)
        ),
        "regular_session_median_dollar_volume_20": "200000000",
        "regular_session_median_share_volume_20": "2000000",
        "atr_pct_20": "2.0",
        "bid_price": "104.94",
        "ask_price": "105.06",
        "quote_event_at_utc": "2026-07-22T13:24:59Z",
        "quote_available_at_utc": "2026-07-22T13:24:59Z",
        "asset": asset(symbol=symbol),
        "catalysts": [catalyst(symbol=symbol)],
        "premarket_trade_count": 1000,
        "premarket_vwap": "104",
        "premarket_high": "106",
        "premarket_low": "102",
        "displayed_bid_size": "100",
        "displayed_ask_size": "100",
        "candidate_seed_source": "BOUNDED_POINT_IN_TIME_UNIVERSE",
        "atr_formula_id": "ATR_PCT_20_TRUE_RANGE_MEAN_V1",
        "atr_source_session_count": 20,
    }


def causal_document() -> dict[str, object]:
    row = observation()
    history = cast(
        list[dict[str, object]], row["historical_same_cutoff_volume_evidence"]
    )
    eligibility_history = cast(
        list[dict[str, object]],
        row["historical_security_eligibility_evidence"],
    )
    source_hashes = [
        digest("calendar-source"),
        digest("current-volume:AAPL"),
        *[
            cast(list[str], item["source_record_sha256s"])[0]
            for item in history
        ],
        *[
            cast(list[str], item["source_record_sha256s"])[0]
            for item in eligibility_history
        ],
    ]
    return {
        "schema_version": CAUSAL_INPUT_SCHEMA,
        "input_id": "alpaca_observed_20260722_0925",
        "provider": "ALPACA",
        "evidence_classification": "OBSERVED_PROVIDER_READ_ONLY",
        "synthetic_data": False,
        "fixture_data": False,
        "retrieval_complete": True,
        "availability_observed": True,
        "credential_values_included": False,
        "captured_at_utc": "2026-07-22T13:25:00Z",
        "source_record_sha256s": source_hashes,
        "session_date": "2026-07-22",
        "official_calendar": official_calendar_document(),
        "official_open_utc": "2026-07-22T13:30:00Z",
        "official_close_utc": "2026-07-22T20:00:00Z",
        "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
        "source_revision": "v10_observed_provider_input",
        "entitlement": entitlement(),
        "observations": [row],
    }


def write_json(directory: Path, name: str, document: object) -> Path:
    path = directory / name
    path.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    return path


class DynamicWatchlistRuntimeTests(unittest.TestCase):
    def assert_zero_authority(self, receipt: dict[str, object]) -> None:
        authority = cast(dict[str, object], receipt["execution_authority"])
        self.assertIsInstance(authority, dict)
        for field in ZERO_COUNTERS:
            self.assertEqual(authority[field], 0)
        self.assertEqual(authority["live_money"], "STRUCTURALLY_FORBIDDEN")
        self.assertEqual(receipt["adaptive_champion"], "NO_TRADE")

    def test_dst_aware_new_york_cutoff_helpers(self) -> None:
        self.assertEqual(
            official_watchlist_cutoff_utc(date(2026, 7, 22)),
            datetime(2026, 7, 22, 13, 25, tzinfo=UTC),
        )
        self.assertEqual(
            official_watchlist_cutoff_utc(date(2026, 1, 22)),
            datetime(2026, 1, 22, 14, 25, tzinfo=UTC),
        )
        window = official_premarket_window(
            session_date=SESSION_DATE,
            official_calendar=CALENDAR,
        )
        self.assertEqual(window.observation_start_utc.hour, 8)
        self.assertEqual(window.cutoff_utc, CUTOFF)

    def test_known_market_closure_is_rejected(self) -> None:
        with self.assertRaises(CausalInputRejected):
            official_premarket_window(
                session_date=date(2026, 7, 18),
                official_calendar=CALENDAR,
            )

    def test_missing_calendar_coverage_is_rejected_distinctly(self) -> None:
        session = session_from_eastern(
            date(2026, 7, 21),
            calendar_version="alpaca_v2_narrow",
            source="alpaca_paper_v2_calendar",
        )
        narrow = OfficialSessionCalendar(
            (session,),
            covered_dates=(date(2026, 7, 21),),
            calendar_name="XNYS",
            calendar_version="alpaca_v2_narrow",
            source="alpaca_paper_v2_calendar",
        )
        with self.assertRaisesRegex(CausalInputRejected, "coverage"):
            official_premarket_window(
                session_date=SESSION_DATE,
                official_calendar=narrow,
            )

    def test_official_early_close_controls_watchlist_expiry(self) -> None:
        session = session_from_eastern(
            SESSION_DATE,
            close_time=time(13, 0),
            calendar_version="alpaca_v2_early",
            source="alpaca_paper_v2_calendar",
            is_early_close=True,
        )
        calendar = OfficialSessionCalendar(
            (session,),
            covered_dates=(SESSION_DATE,),
            calendar_name="XNYS",
            calendar_version="alpaca_v2_early",
            source="alpaca_paper_v2_calendar",
        )
        window = official_premarket_window(
            session_date=SESSION_DATE,
            official_calendar=calendar,
        )
        self.assertTrue(window.is_early_close)
        self.assertEqual(session.close_utc, window.official_close_utc)

    def test_absent_input_publishes_no_watchlist_with_zero_authority(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result = run_shadow_watchlist(
                state_root=root,
                input_path=None,
                observed_at_utc=OBSERVED,
            )
            receipt = dict(result.receipt)
            self.assertEqual(receipt["status"], "NO_WATCHLIST")
            self.assertEqual(
                receipt["reason_codes"], ["CAUSAL_PROVIDER_INPUT_NOT_SUPPLIED"]
            )
            self.assertFalse(receipt["watchlist_published"])
            self.assert_zero_authority(receipt)
            self.assertTrue(result.published_receipt.artifact_path.is_file())
            self.assertFalse(
                (root / "research" / "dynamic_watchlists" / "latest.json").exists()
            )

    def test_valid_observed_input_freezes_content_addressed_watchlist(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            input_path = write_json(root, "observed.json", causal_document())
            validated = load_validated_watchlist_input(input_path)
            self.assertEqual(validated.entitlement.real_time_equity_feed, "IEX")
            result = run_shadow_watchlist(
                state_root=root,
                input_path=input_path,
                observed_at_utc=OBSERVED,
            )
            receipt = dict(result.receipt)
            self.assertEqual(receipt["status"], "FROZEN")
            self.assertEqual(receipt["final_top_five_symbols"], ["AAPL"])
            self.assertTrue(receipt["watchlist_published"])
            self.assert_zero_authority(receipt)
            published_watchlist = result.published_watchlist
            self.assertIsNotNone(published_watchlist)
            assert published_watchlist is not None
            self.assertTrue(published_watchlist.artifact_path.is_file())
            self.assertTrue(
                (root / "research" / "dynamic_watchlists" / "latest.json").is_file()
            )

    def test_caller_session_bounds_must_match_calendar_exactly(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            document["official_open_utc"] = "2026-07-22T13:30:00.000001Z"
            path = write_json(root, "mismatch.json", document)
            with self.assertRaisesRegex(CausalInputRejected, "disagree"):
                load_validated_watchlist_input(path)

    def test_calendar_checksum_tampering_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            calendar = cast(dict[str, object], document["official_calendar"])
            calendar["calendar_sha256"] = digest("tampered-calendar")
            path = write_json(root, "calendar-tampered.json", document)
            with self.assertRaisesRegex(CausalInputRejected, "checksum"):
                load_validated_watchlist_input(path)

    def test_volume_lineage_hash_must_be_declared_at_top_level(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            observations = cast(list[dict[str, object]], document["observations"])
            history = cast(
                list[dict[str, object]],
                observations[0]["historical_same_cutoff_volume_evidence"],
            )
            history[0]["source_record_sha256s"] = [digest("undeclared-history")]
            path = write_json(root, "foreign-lineage.json", document)
            with self.assertRaisesRegex(CausalInputRejected, "undeclared"):
                load_validated_watchlist_input(path)

    def test_security_eligibility_lineage_is_required_and_hash_declared(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            missing = causal_document()
            observations = cast(list[dict[str, object]], missing["observations"])
            observations[0].pop("historical_security_eligibility_evidence")
            missing_path = write_json(root, "missing-eligibility.json", missing)
            with self.assertRaisesRegex(CausalInputRejected, "missing fields"):
                load_validated_watchlist_input(missing_path)

            undeclared = causal_document()
            observations = cast(
                list[dict[str, object]], undeclared["observations"]
            )
            history = cast(
                list[dict[str, object]],
                observations[0]["historical_security_eligibility_evidence"],
            )
            history[0]["source_record_sha256s"] = [
                digest("undeclared-security-eligibility")
            ]
            undeclared_path = write_json(
                root,
                "undeclared-eligibility.json",
                undeclared,
            )
            with self.assertRaisesRegex(CausalInputRejected, "undeclared"):
                load_validated_watchlist_input(undeclared_path)

    def test_runtime_rejects_an_older_rvol_substitute_for_newest_eligible_session(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            observations = cast(list[dict[str, object]], document["observations"])
            history = cast(
                list[dict[str, object]],
                observations[0]["historical_same_cutoff_volume_evidence"],
            )
            oldest = min(date.fromisoformat(str(item["session_date"])) for item in history)
            cursor = oldest - timedelta(days=1)
            substituted = CALENDAR.session_on(cursor)
            while substituted is None:
                cursor -= timedelta(days=1)
                substituted = CALENDAR.session_on(cursor)
            substitute_hash = digest("runtime-substituted-older-volume")
            history[0] = {
                "symbol": "AAPL",
                "session_date": substituted.session_date.isoformat(),
                "cutoff_utc": datetime.combine(
                    substituted.session_date,
                    time(9, 25),
                    tzinfo=NEW_YORK,
                ).astimezone(UTC).isoformat().replace("+00:00", "Z"),
                "available_at_utc": "2026-07-22T12:55:00Z",
                "cumulative_share_volume": "100000",
                "feed": "IEX",
                "official_session_sha256": substituted.checksum,
                "source_record_sha256s": [substitute_hash],
            }
            cast(list[str], document["source_record_sha256s"]).append(
                substitute_hash
            )
            path = write_json(root, "older-substitute.json", document)
            result = run_shadow_watchlist(
                state_root=root,
                input_path=path,
                observed_at_utc=OBSERVED,
            )
            self.assertEqual("NO_WATCHLIST", result.receipt["status"])
            self.assertIsNotNone(result.snapshot)
            assert result.snapshot is not None
            self.assertIn(
                "PREMARKET_RVOL20_ELIGIBLE_SESSION_SET_MISMATCH",
                result.snapshot.candidates[0].rejection_reasons,
            )

    def test_input_capture_cannot_precede_nested_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            document["captured_at_utc"] = "2026-07-22T12:00:00Z"
            path = write_json(root, "early-capture.json", document)
            with self.assertRaisesRegex(CausalInputRejected, "precedes"):
                load_validated_watchlist_input(path)

    def test_runtime_observation_cannot_precede_input_capture(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = write_json(root, "future-capture.json", causal_document())
            result = run_shadow_watchlist(
                state_root=root,
                input_path=path,
                observed_at_utc=CUTOFF - timedelta(microseconds=1),
            )
            self.assertEqual("BLOCKED", result.receipt["status"])
            self.assertFalse(result.receipt["watchlist_published"])

    def test_synthetic_and_fixture_inputs_are_rejected(self) -> None:
        for field in ("synthetic_data", "fixture_data"):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                document = causal_document()
                document[field] = True
                path = write_json(root, "rejected.json", document)
                with self.assertRaises(CausalInputRejected):
                    load_validated_watchlist_input(path)

    def test_mixed_feed_fails_closed_without_watchlist_publication(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            observations = cast(list[dict[str, object]], document["observations"])
            observations[0]["feed"] = "SIP"
            path = write_json(root, "mixed-feed.json", document)
            result = run_shadow_watchlist(
                state_root=root,
                input_path=path,
                observed_at_utc=OBSERVED,
            )
            receipt = dict(result.receipt)
            self.assertEqual(receipt["status"], "BLOCKED")
            self.assertEqual(
                receipt["reason_codes"], ["WATCHLIST_ENGINE_REJECTED_INPUT"]
            )
            self.assert_zero_authority(receipt)
            self.assertFalse(
                (root / "research" / "dynamic_watchlists" / "latest.json").exists()
            )

    def test_post_cutoff_data_cannot_create_a_watchlist(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            observations = cast(list[dict[str, object]], document["observations"])
            row = observations[0]
            row["observed_at_utc"] = "2026-07-22T13:25:00.001000Z"
            row["available_at_utc"] = "2026-07-22T13:25:00.002000Z"
            row["quote_available_at_utc"] = "2026-07-22T13:25:00.002000Z"
            path = write_json(root, "late.json", document)
            result = run_shadow_watchlist(
                state_root=root,
                input_path=path,
                observed_at_utc=OBSERVED,
            )
            receipt = dict(result.receipt)
            self.assertEqual(receipt["status"], "BLOCKED")
            self.assertEqual(
                receipt["reason_codes"], ["CAUSAL_PROVIDER_INPUT_REJECTED"]
            )
            self.assert_zero_authority(receipt)

    def test_entitlement_receipt_is_sanitized_and_marks_iex_ineligible(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            evidence = {
                "schema_version": ENTITLEMENT_EVIDENCE_SCHEMA,
                "provider": "ALPACA",
                "evidence_classification": "OBSERVED_PROVIDER_READ_ONLY",
                "synthetic_data": False,
                "credential_values_included": False,
                "entitlement": entitlement(),
            }
            path = write_json(root, "entitlement.json", evidence)
            receipt = load_sanitized_entitlement_evidence(
                path, recorded_at_utc=OBSERVED
            )
            rendered = json.dumps(receipt, sort_keys=True)
            self.assertEqual(receipt["scanner_data_status"], "IEX_ONLY")
            self.assertEqual(
                receipt["promotion_eligibility"], "INELIGIBLE_DATA_COVERAGE"
            )
            self.assertFalse(receipt["provider_fetch_performed_by_this_module"])
            self.assertNotIn(str(path), rendered)
            self.assertNotIn("api_key", rendered.casefold())
            self.assert_zero_authority(receipt)

    def test_credential_shaped_fields_are_rejected_without_echo(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            document = causal_document()
            document["APCA_API_SECRET_KEY"] = "never-echo-this-value"
            path = write_json(root, "secret-bearing.json", document)
            with self.assertRaises(CausalInputRejected) as context:
                load_validated_watchlist_input(path)
            self.assertNotIn("never-echo-this-value", str(context.exception))
            result = run_shadow_watchlist(
                state_root=root,
                input_path=path,
                observed_at_utc=OBSERVED,
            )
            rendered = json.dumps(dict(result.receipt), sort_keys=True)
            self.assertNotIn("never-echo-this-value", rendered)
            self.assertNotIn(str(path), rendered)

    def test_runtime_receipt_publication_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            first = run_shadow_watchlist(
                state_root=root,
                input_path=None,
                observed_at_utc=OBSERVED,
            )
            second = publish_runtime_receipt(first.receipt, root)
            self.assertEqual(
                first.published_receipt.artifact_sha256, second.artifact_sha256
            )
            self.assertEqual(
                first.published_receipt.artifact_path.read_bytes(),
                second.artifact_path.read_bytes(),
            )

    def test_runtime_receipt_rejects_linked_root_and_latest_pointer(self) -> None:
        receipt = {
            "session_date": SESSION_DATE.isoformat(),
            "status": "NO_WATCHLIST",
        }
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            real_root = base / "real"
            real_root.mkdir()
            linked_root = base / "linked"
            try:
                linked_root.symlink_to(real_root, target_is_directory=True)
            except OSError as exc:
                self.skipTest(f"directory links unavailable: {exc}")
            with self.assertRaisesRegex(
                DynamicWatchlistRuntimeError,
                "linked",
            ):
                publish_runtime_receipt(receipt, linked_root)

            pointer_parent = (
                real_root / "research" / "dynamic_watchlists"
            )
            pointer_parent.mkdir(parents=True)
            pointer_target = base / "pointer-target.json"
            pointer_target.write_text("{}\n", encoding="utf-8")
            pointer = pointer_parent / "latest_runtime_receipt.json"
            try:
                pointer.symlink_to(pointer_target)
            except OSError as exc:
                self.skipTest(f"file links unavailable: {exc}")
            with self.assertRaisesRegex(
                DynamicWatchlistRuntimeError,
                "linked",
            ):
                publish_runtime_receipt(receipt, real_root)

    def test_cli_no_input_outputs_only_sanitized_no_watchlist_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main(["run", "--state-root", folder])
            receipt = json.loads(output.getvalue())
            self.assertEqual(exit_code, 0)
            self.assertEqual(receipt["status"], "NO_WATCHLIST")
            self.assertEqual(receipt["execution_authority"]["orders_submitted"], 0)

    def test_runtime_module_has_no_broker_or_order_capability(self) -> None:
        source_path = ROOT / "alpaca_bot" / "dynamic_watchlist_runtime.py"
        tree = ast.parse(source_path.read_text(encoding="utf-8"))
        imported: list[str] = []
        called: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.append(node.module or "")
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    called.append(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    called.append(node.func.attr)
        forbidden_import_fragments = ("alpaca.trading", "broker", "execution", "storage")
        self.assertFalse(
            any(
                fragment in module.casefold()
                for module in imported
                for fragment in forbidden_import_fragments
            )
        )
        self.assertTrue(
            {"submit_order", "cancel_order", "replace_order", "close_position"}.isdisjoint(
                called
            )
        )


if __name__ == "__main__":
    unittest.main()
