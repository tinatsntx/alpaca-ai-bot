from __future__ import annotations

import ast
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
import urllib.parse
from unittest.mock import patch
from zoneinfo import ZoneInfo

import alpaca_bot.dynamic_market_data_adapter as dynamic_adapter
from alpaca_bot.dynamic_market_data_adapter import (
    AlpacaDynamicMarketDataRest,
    DynamicMarketDataAdapterError,
    DynamicEndpoint,
    DynamicJsonResponse,
    EntitlementAccess,
    MarketDataPlan,
    SanitizedEntitlementProbe,
)
from alpaca_bot.dynamic_provider_scanner import (
    CATALYST_CONTENT_HASH_POLICY,
    DynamicProviderScanError,
    HistoricalSecurityEligibilityEvidence,
    ProviderCaptureProvenance,
    SecurityEvidenceResolution,
    V10_ENTITLEMENT_PREFLIGHT_PATH,
    V10_ENTITLEMENT_PREFLIGHT_SHA256,
    _load_v10_entitlement_probe,
    load_latest_provider_scan_audit,
    main,
    publish_provider_scan_audit,
    run_provider_scan,
)
from alpaca_bot.dynamic_watchlist import (
    AssetEligibilityEvidence,
    CatalystRecord,
    SourceTier,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[1]
SESSION_DATE = date(2026, 7, 22)
CUTOFF = datetime(2026, 7, 22, 13, 25, tzinfo=UTC)


def _utc_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _query(request) -> dict[str, str]:
    return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(request.url).query))


def _probe() -> SanitizedEntitlementProbe:
    return SanitizedEntitlementProbe(
        market_data_plan=MarketDataPlan.BASIC,
        real_time_equity_feed="iex",
        websocket_symbol_limit=30,
        screener_access=EntitlementAccess.VERIFIED_AVAILABLE,
        news_access=EntitlementAccess.VERIFIED_AVAILABLE,
        historical_limitations=("LATEST_15_MINUTES_UNAVAILABLE",),
        observed_at_utc=CUTOFF - timedelta(minutes=10),
        evidence_sha256s=(hashlib.sha256(b"entitlement").hexdigest(),),
    )


class _FixtureAdapter:
    def __init__(self, symbols: tuple[str, ...] = ("AAPL",)) -> None:
        self.symbols = symbols
        self.requests = []

    def fetch(self, request):
        self.requests.append(request)
        payload = self._payload(request)
        return DynamicJsonResponse(
            payload,
            request.url,
            f"req_{len(self.requests)}",
        )

    def _payload(self, request):
        if request.endpoint is DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR:
            query = _query(request)
            start = date.fromisoformat(query["start"])
            end = date.fromisoformat(query["end"])
            rows = []
            cursor = start
            while cursor <= end:
                if cursor.weekday() < 5:
                    rows.append(
                        {"date": cursor.isoformat(), "open": "09:30", "close": "16:00"}
                    )
                cursor += timedelta(days=1)
            return rows
        if request.endpoint is DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS:
            return [
                {
                    "id": f"asset-{symbol}",
                    "class": "us_equity",
                    "exchange": "NASDAQ",
                    "symbol": symbol,
                    "name": f"private provider name for {symbol}",
                    "status": "active",
                    "tradable": True,
                    "fractionable": True,
                    "attributes": [],
                }
                for symbol in self.symbols
            ]
        if request.endpoint is DynamicEndpoint.STOCK_SNAPSHOTS:
            return {
                symbol: {
                    "latestTrade": None,
                    "latestQuote": {
                        "t": "2026-07-22T13:24:59Z",
                        "bp": "104.95",
                        "ap": "105.05",
                        "bs": "100",
                        "as": "110",
                        "bx": "V",
                        "ax": "V",
                        "c": [],
                        "z": "C",
                    },
                    "minuteBar": None,
                    "dailyBar": None,
                    "prevDailyBar": None,
                }
                for symbol in request.symbols
            }
        if request.endpoint is DynamicEndpoint.STOCK_DAILY_BARS:
            query = _query(request)
            start = datetime.fromisoformat(query["start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(query["end"].replace("Z", "+00:00"))
            groups: dict[str, list[dict[str, object]]] = {}
            for symbol in request.symbols:
                rows = []
                cursor = start.date()
                while cursor <= end.date():
                    daily_timestamp = datetime.combine(
                        cursor, time(0), tzinfo=NEW_YORK
                    ).astimezone(UTC)
                    if cursor.weekday() < 5 and start <= daily_timestamp <= end:
                        rows.append(
                            self._bar(
                                daily_timestamp,
                                volume="2000000",
                                vwap="100",
                                high="102",
                                low="98",
                                close="100",
                            )
                        )
                    cursor += timedelta(days=1)
                groups[symbol] = rows
            return {"bars": groups, "next_page_token": None}
        if request.endpoint is DynamicEndpoint.STOCK_BARS:
            query = _query(request)
            start = datetime.fromisoformat(query["start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(query["end"].replace("Z", "+00:00"))
            groups: dict[str, list[dict[str, object]]] = {}
            current = start.astimezone(NEW_YORK).date() == SESSION_DATE
            for symbol in request.symbols:
                rows = []
                if current:
                    rows.append(
                        self._bar(
                            datetime.combine(
                                SESSION_DATE, time(9, 24), tzinfo=NEW_YORK
                            ).astimezone(UTC),
                            volume="250000",
                            vwap="105",
                            high="106",
                            low="104",
                            close="105",
                        )
                    )
                else:
                    cursor = start.astimezone(NEW_YORK).date()
                    end_date = end.astimezone(NEW_YORK).date()
                    while cursor <= end_date:
                        if cursor.weekday() < 5:
                            premarket = datetime.combine(
                                cursor, time(9, 24), tzinfo=NEW_YORK
                            ).astimezone(UTC)
                            if start <= premarket <= end:
                                rows.append(
                                    self._bar(
                                        premarket,
                                        volume="100000",
                                        vwap="100",
                                        high="101",
                                        low="99",
                                        close="100",
                                    )
                                )
                        cursor += timedelta(days=1)
                groups[symbol] = rows
            return {"bars": groups, "next_page_token": None}
        if request.endpoint is DynamicEndpoint.STOCK_NEWS:
            return {
                "news": [
                    {
                        "id": "news_1",
                        "headline": "private unreleased headline text",
                        "summary": "private provider summary text",
                        "author": "Provider Author",
                        "source": "Provider News",
                        "created_at": "2026-07-22T13:20:00Z",
                        "updated_at": "2026-07-22T13:20:00Z",
                        "symbols": list(request.symbols),
                        "url": "https://example.invalid/private-story",
                    }
                ],
                "next_page_token": None,
            }
        if request.endpoint is DynamicEndpoint.CORPORATE_ACTIONS:
            return {"corporate_actions": {}, "next_page_token": None}
        raise AssertionError(f"unexpected endpoint {request.endpoint}")

    @staticmethod
    def _bar(
        timestamp: datetime,
        *,
        volume: str,
        vwap: str,
        high: str,
        low: str,
        close: str,
    ) -> dict[str, object]:
        return {
            "t": _utc_text(timestamp),
            "o": close,
            "h": high,
            "l": low,
            "c": close,
            "v": volume,
            "n": 100,
            "vw": vwap,
        }


class _NeverTransport:
    def get_json(self, request, *, timeout_seconds):
        del request, timeout_seconds
        raise AssertionError("architecture guard must run before transport")


class _PartialSecondPageAdapter(_FixtureAdapter):
    def __init__(self, target_endpoint: DynamicEndpoint) -> None:
        super().__init__()
        self.target_endpoint = target_endpoint

    def fetch(self, request):
        self.requests.append(request)
        query = _query(request)
        if (
            request.endpoint is self.target_endpoint
            and "page_token" in query
        ):
            raise DynamicMarketDataAdapterError("fixture second page unavailable")
        payload = self._payload(request)
        if request.endpoint is self.target_endpoint:
            if request.endpoint is DynamicEndpoint.CORPORATE_ACTIONS:
                payload = {
                    "corporate_actions": {
                        "reverse_splits": [
                            {
                                "id": "partial-action-1",
                                "initiating_symbol": request.symbols[0],
                                "process_date": "2026-07-21",
                                "ex_date": "2026-07-22",
                                "old_rate": "10",
                                "new_rate": "1",
                            }
                        ]
                    },
                    "next_page_token": "partial-page",
                }
            else:
                assert isinstance(payload, dict)
                payload = {**payload, "next_page_token": "partial-page"}
        return DynamicJsonResponse(
            payload,
            request.url,
            f"req_{len(self.requests)}",
        )


class _DuplicateNewsPagesAdapter(_FixtureAdapter):
    def fetch(self, request):
        self.requests.append(request)
        payload = self._payload(request)
        if request.endpoint is DynamicEndpoint.STOCK_NEWS:
            assert isinstance(payload, dict)
            payload = {
                **payload,
                "next_page_token": (
                    None if "page_token" in _query(request) else "duplicate-page"
                ),
            }
        return DynamicJsonResponse(
            payload,
            request.url,
            f"req_{len(self.requests)}",
        )


class _CorporateActionPaginationLoopAdapter(_FixtureAdapter):
    def fetch(self, request):
        self.requests.append(request)
        payload = self._payload(request)
        if request.endpoint is DynamicEndpoint.CORPORATE_ACTIONS:
            payload = {
                "corporate_actions": {},
                "next_page_token": "loop-page",
            }
        return DynamicJsonResponse(
            payload,
            request.url,
            f"req_{len(self.requests)}",
        )


class _StaleCurrentBarAdapter(_FixtureAdapter):
    def _payload(self, request):
        payload = super()._payload(request)
        if request.endpoint is DynamicEndpoint.STOCK_BARS:
            query = _query(request)
            start = datetime.fromisoformat(query["start"].replace("Z", "+00:00"))
            if start.astimezone(NEW_YORK).date() == SESSION_DATE:
                assert isinstance(payload, dict)
                groups = payload["bars"]
                assert isinstance(groups, dict)
                for rows in groups.values():
                    assert isinstance(rows, list)
                    for row in rows:
                        assert isinstance(row, dict)
                        row["t"] = _utc_text(
                            datetime.combine(
                                SESSION_DATE, time(9, 23), tzinfo=NEW_YORK
                            ).astimezone(UTC)
                        )
        return payload


class _EmptyAssetAdapter(_FixtureAdapter):
    def _payload(self, request):
        if request.endpoint is DynamicEndpoint.ACTIVE_US_EQUITY_ASSETS:
            return []
        return super()._payload(request)


class _SpoofedObservedAdapter(_FixtureAdapter):
    provider_capture_provenance = ProviderCaptureProvenance(
        provider="ALPACA",
        evidence_classification="OBSERVED_PROVIDER_READ_ONLY",
        capture_architecture="PRESTAGED_CUTOFF_COMPLETE",
        fixed_origin_get=True,
        cutoff_complete=True,
        synthetic_data=False,
        fixture_data=False,
        promotion_qualifying=True,
    )


class _InsufficientCalendarAdapter(_FixtureAdapter):
    def _payload(self, request):
        payload = super()._payload(request)
        if request.endpoint is DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR:
            assert isinstance(payload, list)
            return payload[-11:]
        return payload


class _SnapshotReadFailureAdapter(_FixtureAdapter):
    def __init__(
        self,
        symbols: tuple[str, ...] = ("AAPL",),
        *,
        failed_symbol: str = "AAPL",
    ) -> None:
        super().__init__(symbols)
        self.failed_symbol = failed_symbol

    def fetch(self, request):
        if (
            request.endpoint is DynamicEndpoint.STOCK_SNAPSHOTS
            and self.failed_symbol in request.symbols
        ):
            self.requests.append(request)
            raise DynamicMarketDataAdapterError("fixture snapshot outage")
        return super().fetch(request)


class _TwoArticleAdapter(_FixtureAdapter):
    def _payload(self, request):
        payload = super()._payload(request)
        if request.endpoint is DynamicEndpoint.STOCK_NEWS:
            assert isinstance(payload, dict)
            rows = payload["news"]
            assert isinstance(rows, list)
            rows.append(
                {
                    "id": "news_2",
                    "headline": "second private provider headline",
                    "summary": "second private provider summary",
                    "author": "Provider Author",
                    "source": "Provider News",
                    "created_at": "2026-07-22T13:21:00Z",
                    "updated_at": "2026-07-22T13:21:00Z",
                    "symbols": list(request.symbols),
                    "url": "https://example.invalid/private-story-2",
                }
            )
        return payload


class _ForwardSplitAdapter(_FixtureAdapter):
    def _payload(self, request):
        if request.endpoint is DynamicEndpoint.CORPORATE_ACTIONS:
            return {
                "corporate_actions": {
                    "forward_splits": [
                        {
                            "id": "forward-split-1",
                            "initiating_symbol": request.symbols[0],
                            "process_date": "2026-07-01",
                            "ex_date": "2026-07-02",
                            "old_rate": "1",
                            "new_rate": "2",
                        }
                    ]
                },
                "next_page_token": None,
            }
        return super()._payload(request)


class _CompleteSecurityResolver:
    def __init__(
        self,
        *,
        availability_offset: timedelta = timedelta(0),
        evidence_classification: str = "CONTRACT_ONLY_SECURITY_EVIDENCE",
        omit_historical_index: int | None = None,
        ineligible_historical_index: int | None = None,
        maximum_eligible_sessions: int | None = None,
        ipo_date: date = date(2020, 1, 1),
    ) -> None:
        self.availability_offset = availability_offset
        self.evidence_classification = evidence_classification
        self.omit_historical_index = omit_historical_index
        self.ineligible_historical_index = ineligible_historical_index
        self.maximum_eligible_sessions = maximum_eligible_sessions
        self.ipo_date = ipo_date

    def resolve(
        self,
        *,
        asset,
        corporate_actions,
        cutoff_utc,
        expected_prior_sessions,
    ):
        del corporate_actions
        evidence = AssetEligibilityEvidence(
            symbol=asset.symbol,
            observed_at_utc=cutoff_utc,
            available_at_utc=cutoff_utc + self.availability_offset,
            exchange=asset.exchange,
            security_type="COMMON_STOCK",
            active=True,
            tradable=True,
            fractionable=True,
            otc=False,
            leveraged_or_inverse=False,
            ipo_date=self.ipo_date,
            metadata_complete=True,
            security_status="NORMAL",
            security_status_at_utc=cutoff_utc,
            corporate_action_status="CLEAR",
            sector="TECHNOLOGY",
            concentration_cluster="SEMICONDUCTORS",
        )
        historical = []
        ineligible_index = self.ineligible_historical_index
        if ineligible_index is not None and ineligible_index < 0:
            ineligible_index += len(expected_prior_sessions)
        for index, session in enumerate(expected_prior_sessions):
            if index == self.omit_historical_index:
                continue
            eligible = index != ineligible_index
            if self.maximum_eligible_sessions is not None:
                eligible = eligible and index >= (
                    len(expected_prior_sessions)
                    - self.maximum_eligible_sessions
                )
            historical.append(
                HistoricalSecurityEligibilityEvidence(
                    symbol=asset.symbol,
                    session_date=session.session_date,
                    official_session_sha256=session.checksum,
                    eligible=eligible,
                    available_at_utc=datetime.combine(
                        session.session_date,
                        time(9, 25),
                        tzinfo=NEW_YORK,
                    ).astimezone(UTC),
                    source_record_sha256s=(
                        hashlib.sha256(
                            f"fixture-security-{session.session_date}".encode()
                        ).hexdigest(),
                    ),
                    reason_codes=(
                        () if eligible else ("IPO_AGE_UNDER_60_DAYS",)
                    ),
                )
            )
        historical_hashes = tuple(
            value
            for item in historical
            for value in item.source_record_sha256s
        )
        return SecurityEvidenceResolution(
            evidence=evidence,
            source_provider="FIXTURE_SECURITY_MASTER",
            source_revision="fixture_security_master_v1",
            evidence_classification=self.evidence_classification,
            available_at_utc=evidence.available_at_utc,
            source_record_sha256s=(
                hashlib.sha256(b"fixture-security-master-record").hexdigest(),
                *historical_hashes,
            ),
            historical_eligibility=tuple(historical),
        )


class _BareSecurityResolver:
    def resolve(
        self,
        *,
        asset,
        corporate_actions,
        cutoff_utc,
        expected_prior_sessions,
    ):
        del corporate_actions
        del expected_prior_sessions
        return AssetEligibilityEvidence(
            symbol=asset.symbol,
            observed_at_utc=cutoff_utc,
            available_at_utc=cutoff_utc,
            exchange=asset.exchange,
            security_type="COMMON_STOCK",
            active=True,
            tradable=True,
            fractionable=True,
            otc=False,
            leveraged_or_inverse=False,
            ipo_date=date(2020, 1, 1),
            metadata_complete=True,
            security_status="NORMAL",
            security_status_at_utc=cutoff_utc,
            corporate_action_status="CLEAR",
        )


class _DriftingSecurityResolver(_CompleteSecurityResolver):
    def resolve(
        self,
        *,
        asset,
        corporate_actions,
        cutoff_utc,
        expected_prior_sessions,
    ):
        resolution = super().resolve(
            asset=asset,
            corporate_actions=corporate_actions,
            cutoff_utc=cutoff_utc,
            expected_prior_sessions=expected_prior_sessions,
        )
        return replace(
            resolution,
            evidence=replace(resolution.evidence, exchange="NYSE"),
        )


class _ArticleBoundClassifier:
    def __init__(
        self,
        *,
        mutation: dict[str, object] | None = None,
        omit_article_id: str | None = None,
    ) -> None:
        self.mutation = mutation or {}
        self.omit_article_id = omit_article_id

    def classify(self, *, article, symbol, cutoff_utc):
        if article.article_id == self.omit_article_id:
            return None
        record = CatalystRecord(
            catalyst_id=f"catalyst_{article.article_id}",
            symbol=symbol,
            event_type="EARNINGS_BEAT_NONNEGATIVE_GUIDANCE",
            direction="POSITIVE",
            materiality=Decimal("3"),
            source_tier=SourceTier.PROFESSIONAL_NEWS,
            source_name=article.source,
            source_record_id=article.article_id,
            published_at_utc=article.created_at_utc,
            first_available_at_utc=article.evidence.available_at_utc,
            updated_at_utc=article.updated_at_utc,
            headline_hash=article.headline_sha256,
            content_hash=article.summary_sha256,
            novelty="NOVEL",
            duplicate_group_id=f"group_{article.article_id}",
            contradiction_status="CLEAR",
            rumor_status="CLEAR",
            manipulation_risk="LOW",
            classifier_model_id="fixture_model_v1",
            classifier_prompt_id="fixture_prompt_v1",
            classifier_schema_version="fixture_schema_v1",
            classification_confidence=Decimal("0.99"),
        )
        del cutoff_utc
        return replace(record, **self.mutation)


class DynamicProviderScannerTests(unittest.TestCase):
    def test_typed_provider_scan_derives_features_and_freezes_fail_closed(self) -> None:
        adapter = _FixtureAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
            )
            artifact = result.published_audit.artifact_path.read_bytes()

        self.assertEqual("NO_WATCHLIST", result.runtime_result.receipt["status"])
        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(1, len(snapshot.candidates))
        candidate = snapshot.candidates[0]
        self.assertEqual("5.00", format(candidate.premarket_gap_pct, "f"))
        self.assertEqual("250000", format(candidate.premarket_share_volume, "f"))
        self.assertEqual("26250000", format(candidate.premarket_dollar_volume, "f"))
        self.assertEqual("2.5", format(candidate.same_time_premarket_rvol_20, "f"))
        self.assertEqual("2000000", format(candidate.regular_session_median_share_volume_20, "f"))
        self.assertEqual("200000000", format(candidate.regular_session_median_dollar_volume_20, "f"))
        self.assertEqual("4.00", format(candidate.atr_pct_20, "f"))
        self.assertIn("NO_APPROVED_POSITIVE_CATALYST", candidate.rejection_reasons)

        audit = result.audit
        self.assertEqual("COMPLETED", audit["status"])
        self.assertEqual("INJECTED_CONTRACT", audit["provider"])
        self.assertEqual(
            "CONTRACT_ONLY_INJECTED", audit["evidence_classification"]
        )
        self.assertTrue(audit["synthetic_data"])
        self.assertTrue(audit["fixture_data"])
        self.assertFalse(audit["promotion_qualifying_evidence"])
        self.assertEqual("SCANNER_OWNED_ONLY", audit["zero_mutation_attestation_scope"])
        self.assertEqual(
            "NOT_ATTESTED_CONTRACT_ONLY",
            audit["external_callback_side_effects"],
        )
        self.assertEqual(1, audit["base_universe_count"])
        self.assertEqual(1, audit["observation_count"])
        row = audit["symbol_audits"][0]
        self.assertIn("CATALYST_CLASSIFICATION_NOT_PROVIDED", row["scanner_blocking_reason_codes"])
        self.assertFalse(audit["credential_values_included"])
        self.assertFalse(audit["raw_provider_payloads_included"])
        self.assertFalse(audit["raw_news_content_included"])
        rendered = json.dumps(audit)
        self.assertNotIn("private unreleased headline", rendered)
        self.assertNotIn("private provider summary", rendered)
        self.assertNotIn("private provider name", rendered)
        self.assertEqual(
            result.published_audit.artifact_sha256,
            hashlib.sha256(artifact).hexdigest(),
        )
        for value in audit["execution_authority"].values():
            if isinstance(value, int):
                self.assertEqual(0, value)

    def test_all_symbols_are_retained_and_every_market_batch_is_bounded(self) -> None:
        symbols = tuple(f"A{index:03d}" for index in range(101))
        adapter = _FixtureAdapter(symbols)
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
            )

        self.assertEqual(101, result.audit["base_universe_count"])
        self.assertEqual(101, len(result.audit["symbol_audits"]))
        bounded = [
            request
            for request in adapter.requests
            if request.endpoint
            in {
                DynamicEndpoint.STOCK_SNAPSHOTS,
                DynamicEndpoint.STOCK_BARS,
                DynamicEndpoint.STOCK_DAILY_BARS,
                DynamicEndpoint.STOCK_NEWS,
                DynamicEndpoint.CORPORATE_ACTIONS,
            }
        ]
        self.assertTrue(bounded)
        self.assertTrue(all(len(request.symbols) <= 100 for request in bounded))
        snapshot_sizes = [
            len(request.symbols)
            for request in adapter.requests
            if request.endpoint is DynamicEndpoint.STOCK_SNAPSHOTS
        ]
        self.assertEqual([100, 1], snapshot_sizes)
        news_sizes = [
            len(request.symbols)
            for request in adapter.requests
            if request.endpoint is DynamicEndpoint.STOCK_NEWS
        ]
        self.assertEqual([50, 50, 1], news_sizes)

    def test_injected_adapter_cannot_self_attest_observed_provenance(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_SpoofedObservedAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual("INJECTED_CONTRACT", result.audit["provider"])
        self.assertEqual(
            "CONTRACT_ONLY_INJECTED", result.audit["evidence_classification"]
        )
        self.assertFalse(result.audit["promotion_qualifying_evidence"])
        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(
            "dynamic_provider_scan_v1_contract_only", snapshot.source_revision
        )
        self.assertEqual(
            "NOT_ATTESTED_CONTRACT_ONLY",
            result.audit["external_callback_side_effects"],
        )

    def test_regular_features_use_only_split_adjusted_daily_history(self) -> None:
        adapter = _FixtureAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
            )

        bar_queries = [
            (request.endpoint, _query(request))
            for request in adapter.requests
            if request.endpoint
            in {DynamicEndpoint.STOCK_BARS, DynamicEndpoint.STOCK_DAILY_BARS}
        ]
        self.assertTrue(bar_queries)
        self.assertTrue(
            all(
                query["timeframe"] == "1Min" and query["adjustment"] == "raw"
                for endpoint, query in bar_queries
                if endpoint is DynamicEndpoint.STOCK_BARS
            )
        )
        raw_queries = [
            query
            for endpoint, query in bar_queries
            if endpoint is DynamicEndpoint.STOCK_BARS
        ]
        self.assertTrue(raw_queries)
        for query in raw_queries:
            inclusive_end = datetime.fromisoformat(
                query["end"].replace("Z", "+00:00")
            )
            self.assertEqual(
                time(9, 24, 59, 999999),
                inclusive_end.astimezone(NEW_YORK).time().replace(tzinfo=None),
            )
            self.assertEqual(
                time(9, 25),
                (inclusive_end + timedelta(microseconds=1))
                .astimezone(NEW_YORK)
                .time()
                .replace(tzinfo=None),
            )
        daily = [
            query
            for endpoint, query in bar_queries
            if endpoint is DynamicEndpoint.STOCK_DAILY_BARS
        ]
        self.assertEqual(1, len(daily))
        self.assertEqual("1Day", daily[0]["timeframe"])
        self.assertEqual("split", daily[0]["adjustment"])
        lineage = result.audit["symbol_audits"][0]["feature_values"]
        self.assertEqual("1Min/raw", lineage["current_premarket_bar_identity"])
        self.assertEqual("1Min/raw", lineage["historical_premarket_bar_identity"])
        self.assertEqual("1Day/split", lineage["regular_history_bar_identity"])
        self.assertEqual(20, len(lineage["historical_premarket_session_lineage"]))
        self.assertEqual(21, len(lineage["regular_daily_session_lineage"]))
        self.assertEqual(
            "2026-07-22T13:25:00Z",
            lineage["premarket_volume_closed_through_utc"],
        )
        self.assertEqual(
            "2026-07-22T13:25:00Z",
            lineage["premarket_volume_available_at_utc"],
        )

    def test_current_premarket_volume_must_close_through_exact_cutoff(self) -> None:
        adapter = _StaleCurrentBarAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual(0, result.audit["observation_count"])
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("CURRENT_PREMARKET_BARS_NOT_THROUGH_EXACT_CUTOFF", reasons)
        self.assertNotIn(
            "premarket_volume_closed_through_utc",
            result.audit["symbol_audits"][0]["feature_values"],
        )

    def test_mixed_or_missing_daily_bar_identity_fails_closed(self) -> None:
        for bad_adjustment in ("raw", None):
            with self.subTest(adjustment=bad_adjustment):
                adapter = _FixtureAdapter()

                def corrupt_daily_identity(**kwargs):
                    page = dynamic_adapter.bind_stock_bars(**kwargs)
                    if (
                        kwargs["request"].endpoint
                        is DynamicEndpoint.STOCK_DAILY_BARS
                        and page.records
                    ):
                        records = (
                            replace(page.records[0], adjustment=bad_adjustment),
                            *page.records[1:],
                        )
                        return replace(page, records=records)
                    return page

                with (
                    tempfile.TemporaryDirectory() as temporary,
                    patch(
                        "alpaca_bot.dynamic_provider_scanner.bind_stock_bars",
                        side_effect=corrupt_daily_identity,
                    ),
                ):
                    result = run_provider_scan(
                        adapter=adapter,
                        entitlement_probe=_probe(),
                        session_date=SESSION_DATE,
                        state_root=Path(temporary),
                        clock=lambda: CUTOFF,
                    )

                self.assertEqual(0, result.audit["observation_count"])
                self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
                reasons = result.audit["symbol_audits"][0][
                    "scanner_blocking_reason_codes"
                ]
                self.assertIn("REGULAR_DAILY_BAR_IDENTITY_INVALID", reasons)

    def test_partial_bar_news_and_action_pagination_fail_closed(self) -> None:
        cases = (
            (
                DynamicEndpoint.STOCK_DAILY_BARS,
                "REGULAR_DAILY_BAR_PROVIDER_READ_FAILED",
                "REGULAR_DAILY_BAR_PAGINATION_INCOMPLETE",
            ),
            (
                DynamicEndpoint.STOCK_NEWS,
                "NEWS_PROVIDER_READ_FAILED",
                "NEWS_PAGINATION_INCOMPLETE",
            ),
            (
                DynamicEndpoint.CORPORATE_ACTIONS,
                "CORPORATE_ACTION_PROVIDER_READ_FAILED",
                "CORPORATE_ACTION_PAGINATION_INCOMPLETE",
            ),
        )
        for endpoint, read_reason, pagination_reason in cases:
            with self.subTest(endpoint=endpoint.value):
                adapter = _PartialSecondPageAdapter(endpoint)
                with tempfile.TemporaryDirectory() as temporary:
                    result = run_provider_scan(
                        adapter=adapter,
                        entitlement_probe=_probe(),
                        session_date=SESSION_DATE,
                        state_root=Path(temporary),
                        clock=lambda: CUTOFF,
                    )

                self.assertEqual(0, result.audit["observation_count"])
                self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
                reasons = result.audit["symbol_audits"][0][
                    "scanner_blocking_reason_codes"
                ]
                self.assertIn(read_reason, reasons)
                self.assertIn(pagination_reason, reasons)
                self.assertIn("PROVIDER_COMPOSITION_INCOMPLETE", reasons)

    def test_duplicate_news_across_pages_fails_closed(self) -> None:
        adapter = _DuplicateNewsPagesAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual(0, result.audit["observation_count"])
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("NEWS_DUPLICATE_ACROSS_PAGES", reasons)
        self.assertIn("NEWS_PAGINATION_INCOMPLETE", reasons)
        self.assertIn("PROVIDER_COMPOSITION_INCOMPLETE", reasons)

    def test_corporate_action_pagination_loop_fails_closed(self) -> None:
        adapter = _CorporateActionPaginationLoopAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual(0, result.audit["observation_count"])
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("CORPORATE_ACTION_PAGINATION_LOOP", reasons)
        self.assertIn("CORPORATE_ACTION_PAGINATION_INCOMPLETE", reasons)
        self.assertIn("PROVIDER_COMPOSITION_INCOMPLETE", reasons)

    def test_provider_response_after_cutoff_blocks_without_backdating(self) -> None:
        adapter = _FixtureAdapter()
        late = CUTOFF + timedelta(microseconds=1)
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: late,
            )

        self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
        self.assertEqual(
            ["OFFICIAL_CALENDAR_PROVIDER_READ_FAILED"],
            result.runtime_result.receipt["reason_codes"],
        )
        self.assertEqual(0, result.audit["base_universe_count"])
        self.assertEqual([], result.audit["provider_read_evidence"])

    def test_empty_active_asset_universe_blocks_as_incomplete(self) -> None:
        adapter = _EmptyAssetAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
        self.assertEqual(
            ["ACTIVE_ASSET_UNIVERSE_EMPTY_OR_INCOMPLETE"],
            result.runtime_result.receipt["reason_codes"],
        )
        self.assertEqual("BLOCKED", result.audit["status"])
        self.assertEqual(0, result.audit["base_universe_count"])

    def test_fewer_than_21_prior_official_sessions_blocks_before_market_reads(self) -> None:
        adapter = _InsufficientCalendarAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
        self.assertEqual(
            ["PRIOR_21_OFFICIAL_SESSIONS_UNAVAILABLE"],
            result.runtime_result.receipt["reason_codes"],
        )
        self.assertEqual(
            [DynamicEndpoint.OFFICIAL_US_EQUITY_CALENDAR],
            [request.endpoint for request in adapter.requests],
        )

    def test_total_and_partial_snapshot_outages_block_the_scan(self) -> None:
        cases = (
            (_SnapshotReadFailureAdapter(), 1, 1),
            (
                _SnapshotReadFailureAdapter(
                    tuple(f"A{index:03d}" for index in range(101)),
                    failed_symbol="A100",
                ),
                101,
                1,
            ),
        )
        for adapter, universe_count, failed_count in cases:
            with self.subTest(universe_count=universe_count):
                with tempfile.TemporaryDirectory() as temporary:
                    result = run_provider_scan(
                        adapter=adapter,
                        entitlement_probe=_probe(),
                        session_date=SESSION_DATE,
                        state_root=Path(temporary),
                        clock=lambda: CUTOFF,
                    )

                self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
                self.assertEqual(
                    ["PROVIDER_COMPOSITION_INCOMPLETE"],
                    result.runtime_result.receipt["reason_codes"],
                )
                self.assertEqual(universe_count, result.audit["base_universe_count"])
                failed = [
                    row
                    for row in result.audit["symbol_audits"]
                    if "SNAPSHOT_PROVIDER_READ_FAILED"
                    in row["scanner_blocking_reason_codes"]
                ]
                self.assertEqual(failed_count, len(failed))

    def test_regressing_final_capture_clock_blocks_before_freeze(self) -> None:
        adapter = _FixtureAdapter()
        last_request_count = -1

        def regressing_clock() -> datetime:
            nonlocal last_request_count
            request_count = len(adapter.requests)
            if request_count == last_request_count:
                return CUTOFF - timedelta(seconds=1)
            last_request_count = request_count
            return CUTOFF

        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=regressing_clock,
            )

        self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
        self.assertEqual(
            ["PROVIDER_SCAN_CLOCK_REGRESSION"],
            result.runtime_result.receipt["reason_codes"],
        )
        self.assertIsNone(result.runtime_result.snapshot)

    def test_resolved_candidate_has_no_false_missing_evidence_reasons(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual("FROZEN", result.runtime_result.receipt["status"])
        self.assertEqual(("AAPL",), tuple(item.symbol for item in snapshot.selected))
        self.assertEqual(
            "dynamic_provider_scan_v1_contract_only", snapshot.source_revision
        )
        self.assertIn("contract_only", snapshot.to_dict()["source_revision"])
        reasons = result.audit["symbol_audits"][0][
            "scanner_blocking_reason_codes"
        ]
        self.assertFalse(any(reason.endswith("NOT_PROVIDED") for reason in reasons))
        self.assertNotIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)
        self.assertEqual(
            CATALYST_CONTENT_HASH_POLICY,
            result.audit["symbol_audits"][0]["feature_values"][
                "catalyst_content_hash_policy"
            ],
        )
        security_lineage = result.audit["symbol_audits"][0]["feature_values"][
            "security_evidence_lineage"
        ]
        self.assertEqual(
            "CONTRACT_ONLY_SECURITY_EVIDENCE",
            security_lineage["evidence_classification"],
        )
        self.assertTrue(security_lineage["source_record_sha256s"])
        self.assertGreater(len(security_lineage["historical_eligibility"]), 20)
        self.assertEqual(
            20,
            len(security_lineage["selected_prior_20_eligible_sessions"]),
        )
        self.assertTrue(
            set(security_lineage["source_record_sha256s"]).issubset(
                result.audit["source_record_sha256s"]
            )
        )

    def test_forward_split_inside_rvol_denominator_blocks_raw_share_comparison(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_ForwardSplitAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        self.assertEqual("NO_WATCHLIST", result.runtime_result.receipt["status"])
        self.assertEqual(0, result.audit["observation_count"])
        row = result.audit["symbol_audits"][0]
        self.assertIn(
            "RAW_PREMARKET_RVOL_SPLIT_BASIS_INCOMPARABLE",
            row["scanner_blocking_reason_codes"],
        )
        self.assertEqual(
            1, len(row["feature_values"]["split_basis_action_record_sha256s"])
        )

    def test_prior_eligibility_coverage_and_minimum_count_are_required(self) -> None:
        cases = (
            (
                _CompleteSecurityResolver(omit_historical_index=0),
                "HISTORICAL_SECURITY_ELIGIBILITY_COVERAGE_INCOMPLETE",
            ),
            (
                _CompleteSecurityResolver(maximum_eligible_sessions=19),
                "FEWER_THAN_20_PRIOR_ELIGIBLE_SESSIONS",
            ),
        )
        for resolver, expected_reason in cases:
            with self.subTest(reason=expected_reason):
                with tempfile.TemporaryDirectory() as temporary:
                    result = run_provider_scan(
                        adapter=_FixtureAdapter(),
                        entitlement_probe=_probe(),
                        session_date=SESSION_DATE,
                        state_root=Path(temporary),
                        clock=lambda: CUTOFF,
                        security_resolver=resolver,
                        catalyst_classifier=_ArticleBoundClassifier(),
                    )

                snapshot = result.runtime_result.snapshot
                self.assertIsNotNone(snapshot)
                assert snapshot is not None
                self.assertEqual((), snapshot.selected)
                reasons = result.audit["symbol_audits"][0][
                    "scanner_blocking_reason_codes"
                ]
                self.assertIn(expected_reason, reasons)
                self.assertIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)

    def test_previous_20_eligible_sessions_skip_a_known_ineligible_session(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(
                    ineligible_historical_index=-1
                ),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(("AAPL",), tuple(item.symbol for item in snapshot.selected))
        lineage = result.audit["symbol_audits"][0]["feature_values"][
            "security_evidence_lineage"
        ]
        selected_dates = [
            item["session_date"]
            for item in lineage["selected_prior_20_eligible_sessions"]
        ]
        full_rows = lineage["historical_eligibility"]
        self.assertFalse(full_rows[-1]["eligible"])
        self.assertNotIn(full_rows[-1]["session_date"], selected_dates)
        self.assertEqual(20, len(selected_dates))
        candidate = snapshot.candidates[0]
        self.assertEqual(20, len(candidate.rvol_historical_volume_evidence))
        self.assertEqual(
            len(full_rows),
            len(
                candidate.rvol_historical_security_eligibility_evidence
            ),
        )
        persisted = candidate.to_dict()
        self.assertFalse(
            persisted["rvol_historical_security_eligibility_evidence"][-1][
                "eligible"
            ]
        )

    def test_historical_eligibility_cannot_contradict_recent_ipo_date(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(
                    ipo_date=date(2026, 5, 22)
                ),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn(
            "HISTORICAL_SECURITY_ELIGIBILITY_CONTRADICTS_IPO_DATE",
            reasons,
        )
        self.assertIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)

    def test_bare_security_evidence_is_rejected_and_cannot_select(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_BareSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)
        self.assertIn("SECURITY_TYPE_NOT_PROVIDED", reasons)
        self.assertNotIn(
            "security_evidence_lineage",
            result.audit["symbol_audits"][0]["feature_values"],
        )

    def test_injected_security_resolver_cannot_self_attest_observed_evidence(self) -> None:
        resolver = _CompleteSecurityResolver(
            evidence_classification="OBSERVED_POINT_IN_TIME_SECURITY_EVIDENCE"
        )
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=resolver,
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)
        self.assertNotIn(
            "security_evidence_lineage",
            result.audit["symbol_audits"][0]["feature_values"],
        )

    def test_security_resolver_cannot_rewrite_provider_asset_facts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_DriftingSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("SECURITY_EVIDENCE_RESOLVER_REJECTED", reasons)
        self.assertNotIn(
            "security_evidence_lineage",
            result.audit["symbol_audits"][0]["feature_values"],
        )

    def test_classifier_source_drift_rejects_the_symbol(self) -> None:
        cases = (
            {"source_record_id": "different_source"},
            {"headline_hash": "f" * 64},
            {"content_hash": "e" * 64},
            {"published_at_utc": CUTOFF - timedelta(minutes=6)},
            {"updated_at_utc": CUTOFF - timedelta(minutes=1)},
            {"source_name": "Different Provider"},
        )
        for mutation in cases:
            with self.subTest(field=next(iter(mutation))):
                with tempfile.TemporaryDirectory() as temporary:
                    result = run_provider_scan(
                        adapter=_FixtureAdapter(),
                        entitlement_probe=_probe(),
                        session_date=SESSION_DATE,
                        state_root=Path(temporary),
                        clock=lambda: CUTOFF,
                        security_resolver=_CompleteSecurityResolver(),
                        catalyst_classifier=_ArticleBoundClassifier(
                            mutation=mutation
                        ),
                    )

                snapshot = result.runtime_result.snapshot
                self.assertIsNotNone(snapshot)
                assert snapshot is not None
                self.assertEqual((), snapshot.selected)
                reasons = result.audit["symbol_audits"][0][
                    "scanner_blocking_reason_codes"
                ]
                self.assertIn("CATALYST_CLASSIFIER_REJECTED", reasons)
                self.assertIn("CATALYST_CLASSIFICATION_SET_INCOMPLETE", reasons)

    def test_bound_news_classifier_cannot_self_promote_to_tier_one(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(
                    mutation={"source_tier": SourceTier.PRIMARY}
                ),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("CATALYST_CLASSIFIER_REJECTED", reasons)
        self.assertIn("CATALYST_CLASSIFICATION_SET_INCOMPLETE", reasons)

    def test_omitted_article_invalidates_all_classifier_results(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=_TwoArticleAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
                security_resolver=_CompleteSecurityResolver(),
                catalyst_classifier=_ArticleBoundClassifier(
                    omit_article_id="news_2"
                ),
            )

        snapshot = result.runtime_result.snapshot
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual((), snapshot.selected)
        reasons = result.audit["symbol_audits"][0]["scanner_blocking_reason_codes"]
        self.assertIn("CATALYST_CLASSIFIER_REJECTED", reasons)
        self.assertIn("CATALYST_CLASSIFICATION_SET_INCOMPLETE", reasons)

    def test_sip_entitlement_is_blocked_by_preregistered_v10_policy(self) -> None:
        sip_probe = replace(
            _probe(),
            real_time_equity_feed="sip",
            historical_limitations=("NONE",),
        )
        adapter = _FixtureAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=sip_probe,
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )

        self.assertEqual("BLOCKED", result.runtime_result.receipt["status"])
        self.assertEqual(
            ["V10_ENTITLEMENT_POLICY_MISMATCH"],
            result.runtime_result.receipt["reason_codes"],
        )
        self.assertEqual([], adapter.requests)
        self.assertFalse(result.audit["promotion_qualifying_evidence"])

    def test_provider_scan_audit_rejects_noncanonical_or_malicious_session(self) -> None:
        cases: tuple[object, ...] = (
            "../../escape",
            "2026-W30-3",
            "2026-7-22",
            "",
            None,
        )
        for session_value in cases:
            with self.subTest(session_date=session_value):
                with tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary) / "state"
                    with self.assertRaisesRegex(
                        DynamicProviderScanError, "session_date"
                    ):
                        publish_provider_scan_audit(
                            {"session_date": session_value}, root
                        )
                    self.assertFalse(root.exists())

    def test_latest_provider_audit_loader_verifies_full_denominator_pairing(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = run_provider_scan(
                adapter=_FixtureAdapter(("AAPL", "MSFT")),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=root,
                clock=lambda: CUTOFF,
            )
            loaded = load_latest_provider_scan_audit(root)
            self.assertEqual(
                result.published_audit.artifact_sha256,
                loaded.artifact_sha256,
            )
            self.assertEqual(
                2, loaded.audit["full_denominator"]["base_universe_count"]
            )
            self.assertEqual(
                loaded.audit["watchlist_artifact_sha256"],
                loaded.audit["watchlist_pairing"]["watchlist_artifact_sha256"],
            )

            pointer = result.published_audit.latest_pointer_path
            document = json.loads(pointer.read_text(encoding="utf-8"))
            document["broker_clients"] = 1
            pointer.write_text(json.dumps(document), encoding="utf-8")
            with self.assertRaisesRegex(DynamicProviderScanError, "authority"):
                load_latest_provider_scan_audit(root)

    def test_provider_audit_loader_recomputes_every_denominator_field(self) -> None:
        with tempfile.TemporaryDirectory() as source_temporary:
            result = run_provider_scan(
                adapter=_FixtureAdapter(("AAPL", "MSFT")),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(source_temporary),
                clock=lambda: CUTOFF,
            )
            original = json.loads(json.dumps(result.audit))

        def fabricated_observation_count(audit):
            audit["observation_count"] = 999
            audit["full_denominator"]["observation_count"] = 999

        def fabricated_rejected_symbol_count(audit):
            audit["full_denominator"]["symbols_with_scanner_rejections"] = 999

        def fabricated_watchlist_rejections(audit):
            audit["full_denominator"]["watchlist_rejection_counts_by_reason"] = {
                "FABRICATED": 777
            }

        def boolean_scanner_rejection_count(audit):
            field = audit["full_denominator"]["scanner_rejection_counts_by_reason"]
            first_reason = next(iter(field))
            field[first_reason] = True

        def duplicate_symbol_row(audit):
            audit["symbol_audits"].append(dict(audit["symbol_audits"][0]))
            audit["base_universe_count"] += 1
            audit["full_denominator"]["base_universe_count"] += 1

        def malformed_symbol_row(audit):
            audit["symbol_audits"][0]["unexpected_field"] = "NOT_ALLOWED"

        mutations = {
            "observation count": fabricated_observation_count,
            "rejected symbol count": fabricated_rejected_symbol_count,
            "watchlist rejection map": fabricated_watchlist_rejections,
            "boolean rejection count": boolean_scanner_rejection_count,
            "duplicate symbol": duplicate_symbol_row,
            "symbol row schema": malformed_symbol_row,
        }
        for label, mutate in mutations.items():
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temporary:
                altered = json.loads(json.dumps(original))
                mutate(altered)
                publish_provider_scan_audit(altered, Path(temporary))
                with self.assertRaisesRegex(
                    DynamicProviderScanError, "denominator|symbol row"
                ):
                    load_latest_provider_scan_audit(Path(temporary))

    def test_provider_audit_latest_is_monotonic_and_same_session_block_supersedes(self) -> None:
        live_adapter = AlpacaDynamicMarketDataRest(transport=_NeverTransport())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = run_provider_scan(
                adapter=_FixtureAdapter(),
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=root,
                clock=lambda: CUTOFF,
            )
            original_hash = first.published_audit.artifact_sha256
            run_provider_scan(
                adapter=live_adapter,
                entitlement_probe=_probe(),
                session_date=date(2026, 7, 21),
                state_root=root,
                clock=lambda: CUTOFF,
            )
            after_older = load_latest_provider_scan_audit(root)
            self.assertEqual(original_hash, after_older.artifact_sha256)
            self.assertEqual("2026-07-22", after_older.audit["session_date"])

            same_session_blocked = run_provider_scan(
                adapter=live_adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=root,
                clock=lambda: CUTOFF,
            )
            current = load_latest_provider_scan_audit(root)
            self.assertEqual(
                same_session_blocked.published_audit.artifact_sha256,
                current.artifact_sha256,
            )
            self.assertEqual("BLOCKED", current.audit["status"])
            self.assertEqual(
                ["CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"],
                current.audit["reason_codes"],
            )

    def test_provider_audit_rejects_linked_state_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            target = base / "target"
            target.mkdir()
            linked = base / "linked"
            try:
                linked.symlink_to(target, target_is_directory=True)
            except OSError as exc:
                self.skipTest(f"directory symlinks unavailable: {exc}")
            with self.assertRaisesRegex(DynamicProviderScanError, "linked"):
                publish_provider_scan_audit(
                    {"session_date": SESSION_DATE.isoformat()}, linked
                )

    def test_scanner_never_calls_most_actives_or_market_movers(self) -> None:
        adapter = _FixtureAdapter()
        with tempfile.TemporaryDirectory() as temporary:
            result = run_provider_scan(
                adapter=adapter,
                entitlement_probe=_probe(),
                session_date=SESSION_DATE,
                state_root=Path(temporary),
                clock=lambda: CUTOFF,
            )
        endpoints = {request.endpoint for request in adapter.requests}
        self.assertNotIn(DynamicEndpoint.MOST_ACTIVES_CANDIDATE_SEED, endpoints)
        self.assertEqual("NOT_USED", result.audit["most_actives_usage"])
        self.assertEqual("FORBIDDEN_NOT_USED", result.audit["market_movers_usage"])

    def test_cli_reads_credentials_only_from_environment_and_fails_safely(self) -> None:
        output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), redirect_stdout(output):
            code = main(["--session-date", "2026-07-22"])
        document = json.loads(output.getvalue())
        self.assertEqual(3, code)
        self.assertEqual("ALPACA_ENVIRONMENT_CREDENTIALS_MISSING", document["reason_code"])
        self.assertFalse(document["credentials_in_output"])
        self.assertEqual(0, document["broker_clients_created"])
        self.assertEqual(0, document["orders_submitted"])

    def test_cli_rejects_all_mutable_entitlement_overrides(self) -> None:
        cases = (
            ("--feed", "sip"),
            ("--market-data-plan", "ALGO_TRADER_PLUS"),
            ("--websocket-symbol-limit", "999"),
        )
        for override in cases:
            with self.subTest(override=override):
                stderr = io.StringIO()
                with redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    main(["--session-date", "2026-07-22", *override])
                self.assertEqual(2, raised.exception.code)
                self.assertIn("unrecognized arguments", stderr.getvalue())

    def test_cli_uses_exact_frozen_iex_only_entitlement_preflight(self) -> None:
        probe = _load_v10_entitlement_probe()
        self.assertEqual(
            V10_ENTITLEMENT_PREFLIGHT_SHA256,
            hashlib.sha256(V10_ENTITLEMENT_PREFLIGHT_PATH.read_bytes()).hexdigest(),
        )
        self.assertEqual("IEX_ONLY", probe.scanner_data_status)
        self.assertEqual("BASIC", probe.to_sanitized_dict()["market_data_plan"])
        self.assertEqual(30, probe.websocket_symbol_limit)
        self.assertEqual(
            [V10_ENTITLEMENT_PREFLIGHT_SHA256],
            probe.to_sanitized_dict()["evidence_sha256s"],
        )

        output = io.StringIO()
        with tempfile.TemporaryDirectory() as temporary:
            with (
                patch.dict(
                    os.environ,
                    {
                        "ALPACA_API_KEY": "fixture-key",
                        "ALPACA_SECRET_KEY": "fixture-secret",
                    },
                    clear=True,
                ),
                redirect_stdout(output),
            ):
                code = main(
                    [
                        "--session-date",
                        "2026-07-22",
                        "--state-root",
                        temporary,
                    ]
                )
            self.assertTrue(
                list(
                    (Path(temporary) / "research" / "dynamic_provider_scans").rglob(
                        "provider-scan-*.json"
                    )
                )
            )

        self.assertEqual(3, code)
        document = json.loads(output.getvalue())
        self.assertEqual("BLOCKED", document["status"])
        self.assertEqual(
            ["CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"],
            document["reason_codes"],
        )
        self.assertEqual("IEX_ONLY", document["scanner_data_status"])
        self.assertEqual(
            V10_ENTITLEMENT_PREFLIGHT_SHA256,
            document["entitlement_preflight_sha256"],
        )
        self.assertRegex(document["provider_scan_audit_sha256"], r"^[0-9a-f]{64}$")
        self.assertRegex(document["runtime_receipt_sha256"], r"^[0-9a-f]{64}$")

    def test_cli_entitlement_preflight_loader_rejects_hash_drift(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "preflight.json"
            path.write_text("{}\n", encoding="utf-8")
            with self.assertRaisesRegex(DynamicProviderScanError, "hash"):
                _load_v10_entitlement_probe(path)

    def test_module_has_no_broker_execution_order_or_network_import(self) -> None:
        path = ROOT / "alpaca_bot" / "dynamic_provider_scanner.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        roots = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                roots.add(node.module.rsplit(".", 1)[-1])
            elif isinstance(node, ast.Import):
                roots.update(alias.name.rsplit(".", 1)[-1] for alias in node.names)
        self.assertTrue(
            {
                "broker",
                "execution",
                "orders",
                "storage",
                "safety",
                "urllib.request",
                "requests",
                "httpx",
            }.isdisjoint(roots)
        )


if __name__ == "__main__":
    unittest.main()
