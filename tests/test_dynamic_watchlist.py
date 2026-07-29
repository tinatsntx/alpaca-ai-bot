from __future__ import annotations

import ast
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from zoneinfo import ZoneInfo

from alpaca_bot.data import MarketBar, MarketQuote
from alpaca_bot.domain import canonical_json
from alpaca_bot.dynamic_watchlist import (
    AUTHORITY,
    ENTRY_PARENT,
    STRATEGY_ID,
    AssetEligibilityEvidence,
    CatalystRecord,
    DataPlanEntitlement,
    DynamicWatchlistError,
    HistoricalPremarketVolumeEvidence,
    HistoricalSecurityEligibilityEvidence,
    PremarketSymbolObservation,
    SourceTier,
    freeze_watchlist,
    load_latest_watchlist,
    publish_watchlist,
    same_time_premarket_rvol_20,
    security_status_decision,
)
from alpaca_bot.dynamic_watchlist_shadow import (
    DynamicShadowEvidenceError,
    DynamicShadowOpeningRangeConfig,
    DynamicWatchlistShadowEngine,
    evaluate_and_publish_dynamic_shadow,
    load_dynamic_shadow_decision,
    publish_dynamic_shadow_decision,
    replay_dynamic_shadow_decision,
    shadow_authority_receipt,
)
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.strategy import OpeningRangeConfig, StrategyContext


UTC = timezone.utc
ROOT = Path(__file__).resolve().parents[1]
SESSION_DATE = date(2026, 7, 22)
OPEN = datetime(2026, 7, 22, 13, 30, tzinfo=UTC)
CUTOFF = datetime(2026, 7, 22, 13, 25, tzinfo=UTC)
CLOSE = datetime(2026, 7, 22, 20, 0, tzinfo=UTC)
NEW_YORK = ZoneInfo("America/New_York")


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def test_calendar(*, through: date = SESSION_DATE) -> OfficialSessionCalendar:
    start = date(2026, 5, 25)
    covered: list[date] = []
    sessions = []
    cursor = start
    while cursor <= through:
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


CALENDAR = test_calendar()


def historical_volume_evidence(
    values: tuple[Decimal, ...] | None = None,
    *,
    symbol: str = "AAPL",
    feed: str = "IEX",
    calendar: OfficialSessionCalendar = CALENDAR,
) -> tuple[HistoricalPremarketVolumeEvidence, ...]:
    selected_values = values or tuple(Decimal("100000") for _ in range(20))
    prior_sessions = []
    cursor = SESSION_DATE - timedelta(days=1)
    while len(prior_sessions) < 20:
        session = calendar.session_on(cursor)
        if session is not None:
            prior_sessions.append(session)
        cursor -= timedelta(days=1)
    return tuple(
        HistoricalPremarketVolumeEvidence(
            symbol=symbol,
            session_date=session.session_date,
            cutoff_utc=datetime.combine(
                session.session_date, time(9, 25), tzinfo=NEW_YORK
            ).astimezone(UTC),
            available_at_utc=CUTOFF - timedelta(minutes=30),
            cumulative_share_volume=value,
            feed=feed,
            official_session_sha256=session.checksum,
            source_record_sha256s=(
                digest(
                    f"history:{symbol}:{session.session_date.isoformat()}:{value}"
                ),
            ),
        )
        for session, value in zip(prior_sessions, selected_values)
    )


def historical_security_eligibility_evidence(
    *,
    symbol: str = "AAPL",
    calendar: OfficialSessionCalendar = CALENDAR,
    ineligible_dates: frozenset[date] = frozenset(),
) -> tuple[HistoricalSecurityEligibilityEvidence, ...]:
    rows: list[HistoricalSecurityEligibilityEvidence] = []
    eligible_count = 0
    cursor = SESSION_DATE - timedelta(days=1)
    while eligible_count < 20:
        session = calendar.session_on(cursor)
        if session is not None:
            eligible = cursor not in ineligible_dates
            rows.append(
                HistoricalSecurityEligibilityEvidence(
                    symbol=symbol,
                    session_date=cursor,
                    official_session_sha256=session.checksum,
                    eligible=eligible,
                    available_at_utc=datetime.combine(
                        cursor,
                        time(9, 25),
                        tzinfo=NEW_YORK,
                    ).astimezone(UTC),
                    source_record_sha256s=(
                        digest(f"security-eligibility:{symbol}:{cursor}"),
                    ),
                    reason_codes=(
                        () if eligible else ("KNOWN_INELIGIBLE_SECURITY",)
                    ),
                )
            )
            eligible_count += int(eligible)
        cursor -= timedelta(days=1)
    return tuple(rows)


def entitlement(feed: str = "IEX") -> DataPlanEntitlement:
    return DataPlanEntitlement(
        market_data_plan="BASIC" if feed == "IEX" else "ALGO_TRADER_PLUS",
        real_time_equity_feed=feed,
        websocket_symbol_limit=30 if feed == "IEX" else 1000,
        screener_access="VERIFIED" if feed == "SIP" else "UNVERIFIED",
        news_access="VERIFIED",
        historical_limitations=(
            "LATEST_15_MINUTES_UNAVAILABLE" if feed == "IEX" else "NONE"
        ),
        observed_at_utc=CUTOFF - timedelta(minutes=10),
    )


def asset(
    symbol: str = "AAPL",
    *,
    status: str = "NORMAL",
    corporate_action_status: str = "CLEAR",
    reverse_split: datetime | None = None,
    available_at: datetime = CUTOFF - timedelta(minutes=1),
) -> AssetEligibilityEvidence:
    return AssetEligibilityEvidence(
        symbol=symbol,
        observed_at_utc=available_at - timedelta(seconds=1),
        available_at_utc=available_at,
        exchange="NASDAQ",
        security_type="COMMON_STOCK",
        active=True,
        tradable=True,
        fractionable=True,
        otc=False,
        leveraged_or_inverse=False,
        ipo_date=date(1980, 12, 12),
        metadata_complete=True,
        security_status=status,
        security_status_at_utc=CUTOFF - timedelta(seconds=30),
        corporate_action_status=corporate_action_status,
        last_reverse_split_at_utc=reverse_split,
        sector="TECHNOLOGY",
        concentration_cluster="TECHNOLOGY",
    )


def catalyst(
    symbol: str = "AAPL",
    *,
    catalyst_id: str | None = None,
    tier: SourceTier = SourceTier.PRIMARY,
    event_type: str = "RAISED_GUIDANCE",
    direction: str = "POSITIVE",
    materiality: str = "3",
    first_available: datetime = CUTOFF - timedelta(minutes=5),
    updated_at: datetime | None = None,
    duplicate_group_id: str | None = None,
) -> CatalystRecord:
    identity = catalyst_id or f"cat_{symbol.lower()}_{int(tier)}"
    return CatalystRecord(
        catalyst_id=identity,
        symbol=symbol,
        event_type=event_type,
        direction=direction,
        materiality=Decimal(materiality),
        source_tier=tier,
        source_name="Company IR" if tier is SourceTier.PRIMARY else "Provider News",
        source_record_id=f"src_{identity}",
        published_at_utc=first_available - timedelta(seconds=1),
        first_available_at_utc=first_available,
        updated_at_utc=updated_at or first_available,
        headline_hash=digest(f"headline:{identity}"),
        content_hash=digest(f"content:{identity}"),
        novelty="NOVEL",
        duplicate_group_id=duplicate_group_id or f"dup_{identity}",
        contradiction_status="CLEAR",
        rumor_status="CLEAR",
        manipulation_risk="LOW",
        classifier_model_id="catalyst_rules_v1",
        classifier_prompt_id="strict_catalyst_schema_v1",
        classifier_schema_version="catalyst_record_v1",
        classification_confidence=Decimal("0.90"),
        reason_codes=(),
    )


def observation(
    symbol: str = "AAPL",
    *,
    feed: str = "IEX",
    available_at: datetime = CUTOFF,
    prior_close: str = "100",
    reference: str = "105",
    reference_source: str = "QUOTE_MIDPOINT",
    split_consistent: bool = True,
    premarket_shares: str = "200000",
    premarket_dollars: str = "21000000",
    history: tuple[Decimal, ...] | None = None,
    history_evidence: tuple[HistoricalPremarketVolumeEvidence, ...] | None = None,
    eligibility_evidence: tuple[
        HistoricalSecurityEligibilityEvidence, ...
    ] | None = None,
    volume_through: datetime = CUTOFF,
    median_dollars: str = "200000000",
    median_shares: str = "2000000",
    atr: str = "2.0",
    bid: str = "104.94",
    ask: str = "105.06",
    asset_evidence: AssetEligibilityEvidence | None = None,
    catalysts: tuple[CatalystRecord, ...] | None = None,
    seed: str = "BOUNDED_POINT_IN_TIME_UNIVERSE",
) -> PremarketSymbolObservation:
    history = history or tuple(Decimal("100000") for _ in range(20))
    selected_asset = asset_evidence or asset(symbol)
    selected_catalysts = catalysts if catalysts is not None else (catalyst(symbol),)
    return PremarketSymbolObservation(
        symbol=symbol,
        feed=feed,
        observed_at_utc=available_at,
        available_at_utc=available_at,
        prior_official_close=Decimal(prior_close),
        prior_close_split_consistent=split_consistent,
        premarket_reference_price=Decimal(reference),
        premarket_reference_source=reference_source,
        premarket_reference_event_at_utc=CUTOFF - timedelta(seconds=1),
        premarket_share_volume=Decimal(premarket_shares),
        premarket_dollar_volume=Decimal(premarket_dollars),
        premarket_volume_through_utc=volume_through,
        premarket_volume_source_record_sha256s=(digest(f"current-volume:{symbol}"),),
        historical_same_cutoff_volume_evidence=(
            history_evidence
            if history_evidence is not None
            else historical_volume_evidence(history, symbol=symbol, feed=feed)
        ),
        historical_security_eligibility_evidence=(
            eligibility_evidence
            if eligibility_evidence is not None
            else historical_security_eligibility_evidence(symbol=symbol)
        ),
        regular_session_median_dollar_volume_20=Decimal(median_dollars),
        regular_session_median_share_volume_20=Decimal(median_shares),
        atr_pct_20=Decimal(atr),
        bid_price=Decimal(bid),
        ask_price=Decimal(ask),
        quote_event_at_utc=CUTOFF - timedelta(seconds=1),
        quote_available_at_utc=available_at,
        asset=selected_asset,
        catalysts=selected_catalysts,
        premarket_trade_count=1000,
        premarket_vwap=Decimal("104"),
        premarket_high=Decimal("106"),
        premarket_low=Decimal("102"),
        displayed_bid_size=Decimal("100"),
        displayed_ask_size=Decimal("100"),
        candidate_seed_source=seed,
    )


def freeze(
    observations: tuple[PremarketSymbolObservation, ...],
    *,
    plan: DataPlanEntitlement | None = None,
):
    return freeze_watchlist(
        session_date=SESSION_DATE,
        official_calendar=CALENDAR,
        cutoff_utc=CUTOFF,
        entitlement=plan or entitlement(),
        observations=observations,
        source_revision="6e07c3ef0e6d8c9fac47fa6f34a7b0e76c7afe44",
    )


def shadow_market_inputs(
    symbol: str = "AAPL",
) -> tuple[tuple[MarketBar, ...], MarketQuote]:
    opening = tuple(
        MarketBar(
            event_id=f"bar_open_{index:02d}",
            symbol=symbol,
            start_at=OPEN + timedelta(minutes=index),
            end_at=OPEN + timedelta(minutes=index + 1),
            available_at=OPEN + timedelta(minutes=index + 1),
            open=Decimal("99"),
            high=Decimal("100"),
            low=Decimal("98.5"),
            close=Decimal("99.8"),
            volume=Decimal("1000"),
            feed="iex",
            sequence=index,
        )
        for index in range(30)
    )
    signal = MarketBar(
        event_id="bar_signal_30",
        symbol=symbol,
        start_at=OPEN + timedelta(minutes=30),
        end_at=OPEN + timedelta(minutes=31),
        available_at=OPEN + timedelta(minutes=31),
        open=Decimal("99.8"),
        high=Decimal("101.2"),
        low=Decimal("99.7"),
        close=Decimal("101"),
        volume=Decimal("3000"),
        feed="iex",
        sequence=30,
    )
    decision_at = OPEN + timedelta(minutes=31, seconds=1)
    quote = MarketQuote(
        event_id="quote_decision_1",
        symbol=symbol,
        event_at=decision_at - timedelta(milliseconds=100),
        available_at=decision_at - timedelta(milliseconds=50),
        bid=Decimal("100.95"),
        ask=Decimal("101.05"),
        bid_size=Decimal("100"),
        ask_size=Decimal("100"),
        feed="iex",
        sequence=31,
    )
    return (*opening, signal), quote


class DynamicWatchlistPolicyTests(unittest.TestCase):
    def test_01_post_cutoff_observation_is_rejected(self) -> None:
        row = observation(available_at=CUTOFF + timedelta(microseconds=1))
        result = freeze((row,))
        self.assertIn(
            "OBSERVATION_OUTSIDE_CAUSAL_PREMARKET_WINDOW",
            result.candidates[0].rejection_reasons,
        )

    def test_02_exact_cutoff_observation_is_causally_eligible(self) -> None:
        result = freeze((observation(available_at=CUTOFF),))
        self.assertTrue(result.candidates[0].eligible)

    def test_03_replay_is_byte_identical(self) -> None:
        rows = (observation("MSFT"), observation("AAPL"))
        first = canonical_json(freeze(rows).to_dict()).encode()
        second = canonical_json(freeze(tuple(reversed(rows))).to_dict()).encode()
        self.assertEqual(first, second)

    def test_04_every_rejection_remains_in_denominator(self) -> None:
        result = freeze(
            (
                observation("AAPL"),
                observation("MSFT", premarket_dollars="1"),
                observation("NVDA", reference="99"),
            )
        )
        self.assertEqual(3, result.to_dict()["base_universe_count"])
        self.assertEqual({"AAPL", "MSFT", "NVDA"}, {row.symbol for row in result.candidates})

    def test_05_unresolved_split_blocks_apparent_gap(self) -> None:
        result = freeze((observation(split_consistent=False, reference="1000"),))
        self.assertIn("SPLIT_CONSISTENCY_UNRESOLVED", result.candidates[0].rejection_reasons)

    def test_06_recent_reverse_split_fails_closed(self) -> None:
        evidence = asset(reverse_split=CUTOFF - timedelta(days=3))
        result = freeze((observation(asset_evidence=evidence, reference="1000"),))
        self.assertIn("REVERSE_SPLIT_WITHIN_60_DAYS", result.candidates[0].rejection_reasons)

    def test_07_unknown_corporate_action_fails_closed(self) -> None:
        evidence = asset(corporate_action_status="UNKNOWN")
        result = freeze((observation(asset_evidence=evidence),))
        self.assertIn(
            "CORPORATE_ACTION_UNKNOWN_OR_AMBIGUOUS",
            result.candidates[0].rejection_reasons,
        )

    def test_08_rvol_uses_exact_prior_twenty_same_cutoff_values(self) -> None:
        history = tuple(Decimal(value) for value in range(1, 21))
        self.assertEqual(
            Decimal("2"),
            same_time_premarket_rvol_20(Decimal("21"), history),
        )
        self.assertIsNone(same_time_premarket_rvol_20(Decimal("21"), history[:-1]))

    def test_09_raw_share_volume_cannot_replace_dollar_volume(self) -> None:
        row = observation(premarket_shares="10000000", premarket_dollars="100")
        result = freeze((row,))
        self.assertIn("PREMARKET_DOLLAR_VOLUME_BELOW_5M", result.candidates[0].rejection_reasons)

    def test_10_mixed_iex_and_sip_fails_the_whole_snapshot(self) -> None:
        with self.assertRaisesRegex(DynamicWatchlistError, "mixed or unentitled"):
            freeze((observation("AAPL"), observation("MSFT", feed="SIP")))

    def test_11_iex_is_never_promotion_eligible(self) -> None:
        result = freeze((observation(),))
        self.assertEqual("IEX_ONLY", result.entitlement.scanner_data_status)
        self.assertEqual(
            "INELIGIBLE_DATA_COVERAGE", result.entitlement.promotion_eligibility
        )

    def test_12_sip_only_clears_data_coverage_gate(self) -> None:
        result = freeze((observation(feed="SIP"),), plan=entitlement("SIP"))
        self.assertEqual("DATA_COVERAGE_ELIGIBLE_OTHER_GATES_REQUIRED", result.entitlement.promotion_eligibility)

    def test_13_premarket_movers_endpoint_is_not_authoritative(self) -> None:
        result = freeze((observation(seed="ALPACA_MARKET_MOVERS_PREOPEN"),))
        self.assertIn(
            "MARKET_MOVERS_PREOPEN_NOT_AUTHORITATIVE",
            result.candidates[0].rejection_reasons,
        )

    def test_14_news_first_available_after_cutoff_cannot_select(self) -> None:
        late = catalyst(first_available=CUTOFF + timedelta(seconds=1))
        result = freeze((observation(catalysts=(late,)),))
        self.assertIn("CATALYST_AFTER_CUTOFF", result.candidates[0].rejection_reasons)
        self.assertFalse(result.candidates[0].selected)

    def test_15_article_update_does_not_move_first_availability(self) -> None:
        original = catalyst(
            catalyst_id="cat_original",
            duplicate_group_id="dup_story",
            first_available=CUTOFF - timedelta(minutes=3),
        )
        update = catalyst(
            catalyst_id="cat_update",
            duplicate_group_id="dup_story",
            first_available=CUTOFF - timedelta(minutes=3),
            updated_at=CUTOFF + timedelta(minutes=2),
        )
        selected = freeze((observation(catalysts=(update, original)),)).candidates[0].catalyst
        self.assertIsNotNone(selected)
        self.assertEqual("cat_original", selected.catalyst_id)

    def test_16_conflicting_dedup_availability_fails_closed(self) -> None:
        one = catalyst(catalyst_id="cat_one", duplicate_group_id="dup_story")
        two = catalyst(
            catalyst_id="cat_two",
            duplicate_group_id="dup_story",
            first_available=CUTOFF - timedelta(minutes=4),
        )
        result = freeze((observation(catalysts=(one, two)),))
        self.assertIn(
            "CATALYST_FIRST_AVAILABILITY_CONFLICT",
            result.candidates[0].rejection_reasons,
        )

    def test_17_social_only_cannot_create_eligibility(self) -> None:
        social = catalyst(tier=SourceTier.SOCIAL_CORROBORATION)
        result = freeze((observation(catalysts=(social,)),))
        self.assertIn(
            "SOCIAL_ONLY_CANNOT_CREATE_CATALYST",
            result.candidates[0].rejection_reasons,
        )

    def test_18_dilutive_or_negative_catalyst_blocks_long(self) -> None:
        dilution = catalyst(
            event_type="DILUTIVE_FINANCING",
            direction="NEGATIVE",
        )
        result = freeze((observation(catalysts=(dilution,)),))
        self.assertIn(
            "NEGATIVE_DILUTIVE_OR_EXCLUDED_CATALYST",
            result.candidates[0].rejection_reasons,
        )

    def test_19_unknown_halt_luld_status_blocks(self) -> None:
        result = freeze((observation(asset_evidence=asset(status="UNKNOWN")),))
        self.assertIn(
            "SECURITY_STATUS_UNKNOWN_OR_STALE",
            result.candidates[0].rejection_reasons,
        )

    def test_20_halted_and_luld_statuses_block(self) -> None:
        halted = freeze((observation(asset_evidence=asset(status="HALTED")),)).candidates[0]
        luld = freeze((observation(asset_evidence=asset(status="LULD_CONSTRAINED")),)).candidates[0]
        self.assertIn("SECURITY_HALTED", halted.rejection_reasons)
        self.assertIn("LULD_CONSTRAINED", luld.rejection_reasons)

    def test_21_halt_after_partial_fill_is_owner_scoped_management_only(self) -> None:
        decision = security_status_decision("HALTED", lifecycle="PARTIAL_FILL")
        self.assertFalse(decision.allow_new_entry)
        self.assertEqual("OWNER_SCOPED_MANAGE_EXISTING_EXPOSURE", decision.management_action)

    def test_22_resume_requires_fresh_data_and_reconciliation(self) -> None:
        decision = security_status_decision("RESUMED", lifecycle="OPEN_POSITION")
        self.assertFalse(decision.allow_new_entry)
        self.assertEqual(
            "REQUIRE_FRESH_QUOTE_SPREAD_BAR_AND_RECONCILIATION",
            decision.management_action,
        )

    def test_23_lexicographic_rank_is_frozen(self) -> None:
        tier_one_low = observation(
            "AAA",
            catalysts=(catalyst("AAA", materiality="1"),),
            premarket_dollars="10000000",
        )
        tier_one_high = observation(
            "BBB",
            catalysts=(catalyst("BBB", materiality="3"),),
            premarket_dollars="6000000",
        )
        tier_two = observation(
            "CCC",
            catalysts=(catalyst("CCC", tier=SourceTier.PROFESSIONAL_NEWS, materiality="3"),),
            premarket_dollars="500000000",
        )
        result = freeze((tier_one_low, tier_two, tier_one_high))
        self.assertEqual(["BBB", "AAA", "CCC"], result.to_dict()["final_top_five_symbols"])

    def test_24_sixth_eligible_symbol_is_retained_but_not_selected(self) -> None:
        rows = tuple(
            observation(
                f"A{letter}",
                catalysts=(catalyst(f"A{letter}", materiality="3"),),
                premarket_dollars=str(10000000 - index),
            )
            for index, letter in enumerate("ABCDEF")
        )
        result = freeze(rows)
        self.assertEqual(6, result.to_dict()["eligible_count"])
        self.assertEqual(5, result.to_dict()["final_watchlist_count"])
        sixth = next(item for item in result.candidates if item.rank == 6)
        self.assertFalse(sixth.selected)

    def test_25_gap_down_is_descriptive_only(self) -> None:
        result = freeze((observation(reference="95"),))
        row = result.candidates[0]
        self.assertIn("GAP_DOWN_RESEARCH_ONLY", row.rejection_reasons)
        self.assertFalse(row.selected)

    def test_26_content_addressed_publication_is_idempotent_and_verified(self) -> None:
        snapshot = freeze((observation(),))
        with tempfile.TemporaryDirectory() as directory:
            first = publish_watchlist(snapshot, Path(directory))
            second = publish_watchlist(snapshot, Path(directory))
            self.assertEqual(first.artifact_sha256, second.artifact_sha256)
            loaded = load_latest_watchlist(Path(directory))
            self.assertIsNotNone(loaded)
            self.assertEqual(first.artifact_sha256, loaded["artifact_sha256"])

    def test_27_tampered_artifact_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            published = publish_watchlist(freeze((observation(),)), Path(directory))
            published.artifact_path.write_bytes(b"{}\n")
            with self.assertRaisesRegex(DynamicWatchlistError, "hash mismatch"):
                load_latest_watchlist(Path(directory))

    def test_watchlist_publish_and_load_reject_linked_state_root(self) -> None:
        snapshot = freeze((observation(),))
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            real_root = base / "real"
            real_root.mkdir()
            publish_watchlist(snapshot, real_root)
            linked_root = base / "linked"
            try:
                linked_root.symlink_to(real_root, target_is_directory=True)
            except OSError as exc:
                self.skipTest(f"directory links unavailable: {exc}")
            with self.assertRaisesRegex(DynamicWatchlistError, "linked"):
                publish_watchlist(snapshot, linked_root)
            with self.assertRaisesRegex(DynamicWatchlistError, "linked"):
                load_latest_watchlist(linked_root)

    def test_watchlist_loader_rejects_linked_content_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            published = publish_watchlist(freeze((observation(),)), root)
            outside = root / "outside-watchlist.json"
            outside.write_bytes(published.artifact_path.read_bytes())
            published.artifact_path.unlink()
            try:
                published.artifact_path.symlink_to(outside)
            except OSError as exc:
                self.skipTest(f"file links unavailable: {exc}")
            with self.assertRaisesRegex(DynamicWatchlistError, "linked"):
                load_latest_watchlist(root)

    def test_28_snapshot_has_zero_execution_authority(self) -> None:
        document = freeze((observation(),)).to_dict()
        authority = document["execution_authority"]
        self.assertEqual("DISABLED", authority["individual_stock_paper_orders"])
        for field in (
            "broker_clients", "order_intents", "client_order_ids", "submissions",
            "cancellations", "replacements", "position_mutations",
        ):
            self.assertEqual(0, authority[field])
        self.assertEqual(
            "NONE_SHADOW_COUNTERFACTUAL_ONLY",
            authority["dynamic_stock_sizing_authority"],
        )
        self.assertEqual(
            "REQUIRED_NOT_PRESENT",
            authority["signed_individual_stock_promotion_receipt"],
        )
        self.assertFalse(authority["automatic_promotion"])
        self.assertEqual("NONE", authority["runtime_github_authority"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_29_dynamic_module_has_no_broker_execution_or_storage_import(self) -> None:
        path = ROOT / "alpaca_bot" / "dynamic_watchlist.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        roots = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                roots.add(node.module.rsplit(".", 1)[-1])
            elif isinstance(node, ast.Import):
                roots.update(alias.name.rsplit(".", 1)[-1] for alias in node.names)
        self.assertTrue({"broker", "execution", "storage", "safety"}.isdisjoint(roots))

    def test_30_frozen_parent_and_registered_successor_bind_strategy_source(self) -> None:
        manifest = json.loads(
            (ROOT / "artifacts" / "research" / "strategy_specification_v1_manifest.json").read_text(
                encoding="utf-8"
            )
        )
        parent_binding = next(
            item for item in manifest["source_bindings"] if item["path"] == "alpaca_bot/strategy.py"
        )
        amendment = json.loads(
            (
                ROOT
                / "artifacts"
                / "baselines"
                / "strategy_v1_runtime_v9_source_amendment_20260728_r5.json"
            ).read_text(encoding="utf-8")
        )
        registered_successor_binding = next(
            item
            for item in amendment["replacements"]
            if item["path"] == "alpaca_bot/strategy.py"
        )
        runtime_amendment = json.loads(
            (
                ROOT
                / "artifacts"
                / "baselines"
                / "strategy_v1_runtime_v9_source_amendment_20260729_r6.json"
            ).read_text(encoding="utf-8")
        )
        runtime_successor_binding = next(
            item
            for item in runtime_amendment["replacements"]
            if item["path"] == "alpaca_bot/strategy.py"
        )
        self.assertEqual(
            parent_binding["sha256"],
            registered_successor_binding["prior_sha256"],
        )
        self.assertEqual(
            registered_successor_binding["effective_sha256"],
            runtime_successor_binding["prior_sha256"],
        )
        self.assertEqual(
            runtime_successor_binding["effective_sha256"],
            hashlib.sha256((ROOT / "alpaca_bot" / "strategy.py").read_bytes()).hexdigest(),
        )
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", ENTRY_PARENT)
        self.assertEqual("LIQUID_CATALYST_GAPUP_ORB30_LONG_V1", STRATEGY_ID)
        self.assertEqual("SHADOW_ONLY", AUTHORITY)

    def test_31_dynamic_shadow_economics_match_frozen_parent(self) -> None:
        parent = OpeningRangeConfig(expected_feed="iex")
        shadow = DynamicShadowOpeningRangeConfig(expected_feed="iex", universe=("AAPL",))
        for field in (
            "opening_range", "bar_interval", "signal_expiry", "breakout_buffer_bps",
            "max_quote_age", "max_feature_age", "max_spread_bps", "min_relative_volume",
            "relative_volume_lookback", "regime_lookback", "regime_trend_threshold_bps",
            "allowed_regimes", "stop_loss_bps", "take_profit_bps",
            "maximum_holding_period", "base_notional",
        ):
            self.assertEqual(getattr(parent, field), getattr(shadow, field), field)

    def test_32_non_top_five_symbol_is_no_trade_without_evaluation(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        result = engine.evaluate(
            symbol="MSFT",
            bars=(),
            quote=None,  # type: ignore[arg-type]
            context=StrategyContext("run_1", "corr_1", "model_1"),
            as_of_utc=OPEN + timedelta(minutes=31),
            decision_event_id="quote_1",
        )
        self.assertEqual("NO_TRADE", result.action)
        self.assertEqual(("SYMBOL_NOT_IN_FROZEN_TOP_FIVE",), result.reason_codes)

    def test_33_shadow_authority_receipt_has_no_order_capability(self) -> None:
        receipt = shadow_authority_receipt()
        self.assertEqual("DISABLED", receipt["individual_stock_paper_authority"])
        self.assertEqual(
            "NONE_SHADOW_COUNTERFACTUAL_ONLY",
            receipt["dynamic_stock_sizing_authority"],
        )
        self.assertEqual(
            "REQUIRED_NOT_PRESENT",
            receipt["signed_individual_stock_promotion_receipt"],
        )
        self.assertFalse(receipt["automatic_promotion"])
        self.assertEqual("NONE", receipt["runtime_github_authority"])
        for field in (
            "broker_clients", "order_intents", "client_order_ids", "submissions",
            "cancellations", "replacements", "position_mutations",
        ):
            self.assertEqual(0, receipt[field])

    def test_34_shadow_decision_is_content_addressed_and_replays_exactly(self) -> None:
        snapshot = freeze((observation(),))
        engine = DynamicWatchlistShadowEngine(snapshot=snapshot, calendar=CALENDAR)
        bars, quote = shadow_market_inputs()
        evaluated_at = OPEN + timedelta(minutes=31, seconds=1)
        with tempfile.TemporaryDirectory() as directory:
            decision, first = evaluate_and_publish_dynamic_shadow(
                engine,
                Path(directory),
                symbol="AAPL",
                bars=bars,
                quote=quote,
                context=StrategyContext(
                    "run_shadow_1", "corr_shadow_1", "model_shadow_1"
                ),
                as_of_utc=evaluated_at,
                decision_event_id=quote.event_id,
            )
            self.assertEqual("COUNTERFACTUAL_LONG", decision.action)
            document = decision.to_dict()
            self.assertEqual(
                evaluated_at.isoformat().replace("+00:00", "Z"),
                document["decision_at_utc"],
            )
            self.assertNotEqual(
                document["decision_at_utc"],
                document["decision_inputs"][-1]["available_at_utc"],
            )
            self.assertEqual(32, len(document["decision_inputs"]))
            self.assertEqual(
                snapshot.session_date.isoformat(), document["session_date"]
            )
            self.assertEqual("IEX", document["feed"])
            self.assertEqual(
                "NONE", document["counterfactual_order"]["submit_authority"]
            )
            self.assertEqual(
                "NONE_SHADOW_COUNTERFACTUAL_ONLY",
                document["dynamic_stock_sizing_authority"],
            )
            self.assertEqual(
                "REQUIRED_NOT_PRESENT",
                document["signed_individual_stock_promotion_receipt"],
            )
            self.assertFalse(document["automatic_promotion"])
            self.assertEqual("NONE", document["runtime_github_authority"])
            second = publish_dynamic_shadow_decision(decision, Path(directory))
            self.assertEqual(first.artifact_sha256, second.artifact_sha256)
            self.assertEqual(first.artifact_path, second.artifact_path)
            loaded = load_dynamic_shadow_decision(
                Path(directory),
                watchlist_artifact_sha256=decision.watchlist_artifact_sha256,
                session_date=SESSION_DATE,
                symbol="AAPL",
                decision_id=decision.decision_id,
            )
            self.assertIsNotNone(loaded)
            assert loaded is not None
            replayed = replay_dynamic_shadow_decision(engine, loaded)
            self.assertEqual(decision.canonical_bytes, replayed.canonical_bytes)

    def test_35_shadow_no_trade_retains_inputs_reasons_and_zero_authority(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        _, quote = shadow_market_inputs()
        decision = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=quote,
            context=StrategyContext("run_shadow_2", "corr_shadow_2", "model_shadow_2"),
            as_of_utc=OPEN + timedelta(minutes=31, seconds=1),
            decision_event_id=quote.event_id,
        )
        document = decision.to_dict()
        self.assertEqual("NO_TRADE", document["signal"])
        self.assertEqual("NO_TRADE", document["action"])
        self.assertEqual(["missing_closed_bars"], document["reason_codes"])
        self.assertIsNone(document["counterfactual_order"])
        self.assertEqual([quote.event_id], [item["event_id"] for item in document["decision_inputs"]])
        for field in (
            "broker_clients",
            "order_intents",
            "client_order_ids",
            "submissions",
            "cancellations",
            "replacements",
            "position_mutations",
        ):
            self.assertEqual(0, document[field])

    def test_36_shadow_artifact_tampering_is_rejected(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        _, quote = shadow_market_inputs()
        decision = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=quote,
            context=StrategyContext("run_shadow_3", "corr_shadow_3", "model_shadow_3"),
            as_of_utc=OPEN + timedelta(minutes=31, seconds=1),
            decision_event_id=quote.event_id,
        )
        with tempfile.TemporaryDirectory() as directory:
            published = publish_dynamic_shadow_decision(decision, Path(directory))
            published.artifact_path.write_bytes(
                published.artifact_path.read_bytes() + b" "
            )
            with self.assertRaisesRegex(DynamicShadowEvidenceError, "canonical|hash"):
                load_dynamic_shadow_decision(
                    Path(directory),
                    watchlist_artifact_sha256=decision.watchlist_artifact_sha256,
                    session_date=SESSION_DATE,
                    symbol="AAPL",
                    decision_id=decision.decision_id,
                )

    def test_37_multiple_timestamped_shadow_decisions_are_retained(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        _, quote = shadow_market_inputs()
        context = StrategyContext("run_shadow_4", "corr_shadow_4", "model_shadow_4")
        first = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=quote,
            context=context,
            as_of_utc=OPEN + timedelta(minutes=31, seconds=1),
            decision_event_id=quote.event_id,
        )
        later_quote = MarketQuote(
            event_id="quote_decision_2",
            symbol="AAPL",
            event_at=quote.event_at + timedelta(milliseconds=200),
            available_at=quote.available_at + timedelta(milliseconds=200),
            bid=quote.bid,
            ask=quote.ask,
            bid_size=quote.bid_size,
            ask_size=quote.ask_size,
            feed=quote.feed,
            sequence=32,
        )
        second = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=later_quote,
            context=context,
            as_of_utc=OPEN + timedelta(minutes=31, seconds=2),
            decision_event_id=later_quote.event_id,
        )
        with tempfile.TemporaryDirectory() as directory:
            first_published = publish_dynamic_shadow_decision(first, Path(directory))
            second_published = publish_dynamic_shadow_decision(second, Path(directory))
            self.assertNotEqual(first.decision_id, second.decision_id)
            self.assertNotEqual(
                first_published.scope_pointer_path,
                second_published.scope_pointer_path,
            )
            self.assertTrue(first_published.scope_pointer_path.is_file())
            self.assertTrue(second_published.scope_pointer_path.is_file())
            loaded_second = load_dynamic_shadow_decision(
                Path(directory),
                watchlist_artifact_sha256=second.watchlist_artifact_sha256,
                session_date=SESSION_DATE,
                symbol="AAPL",
                decision_id=second.decision_id,
            )
            self.assertIsNotNone(loaded_second)

    def test_38_dynamic_shadow_evidence_has_no_broker_or_order_calls(self) -> None:
        path = ROOT / "alpaca_bot" / "dynamic_watchlist_shadow.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imports: list[str] = []
        calls: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imports.append(node.module or "")
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    calls.append(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    calls.append(node.func.attr)
        self.assertFalse(
            any(
                fragment in imported.casefold()
                for imported in imports
                for fragment in ("broker", "execution", "safety", "storage")
            )
        )
        self.assertTrue(
            {
                "submit_order",
                "cancel_order",
                "replace_order",
                "close_position",
            }.isdisjoint(calls)
        )

    def test_39_shadow_persistence_rejects_linked_state_root(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        _, quote = shadow_market_inputs()
        decision = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=quote,
            context=StrategyContext("run_shadow_5", "corr_shadow_5", "model_shadow_5"),
            as_of_utc=OPEN + timedelta(minutes=31, seconds=1),
            decision_event_id=quote.event_id,
        )
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            real_root = base / "real"
            real_root.mkdir()
            linked_root = base / "linked"
            try:
                linked_root.symlink_to(real_root, target_is_directory=True)
            except OSError as exc:
                self.skipTest(f"directory links unavailable: {exc}")
            with self.assertRaisesRegex(
                DynamicShadowEvidenceError, "symlink|reparse"
            ):
                publish_dynamic_shadow_decision(decision, linked_root)

    def test_40_selected_symbol_missing_quote_persists_explicit_no_trade(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        bars, _ = shadow_market_inputs()
        evaluated_at = OPEN + timedelta(minutes=31, seconds=1)
        with tempfile.TemporaryDirectory() as directory:
            decision, published = evaluate_and_publish_dynamic_shadow(
                engine,
                Path(directory),
                symbol="AAPL",
                bars=bars,
                quote=None,
                context=StrategyContext(
                    "run_shadow_missing_quote",
                    "corr_shadow_missing_quote",
                    "model_shadow_missing_quote",
                ),
                as_of_utc=evaluated_at,
                decision_event_id="missing_quote_at_decision",
            )
            document = decision.to_dict()
            self.assertEqual("NO_TRADE", document["action"])
            self.assertEqual(
                ["missing_decision_grade_quote"], document["reason_codes"]
            )
            self.assertIsNone(document["decision_event_id"])
            self.assertIsNone(document["counterfactual_order"])
            self.assertTrue(document["decision_inputs"])
            self.assertEqual(
                {"BAR"},
                {item["event_type"] for item in document["decision_inputs"]},
            )
            self.assertIsNotNone(document["signal_event_id"])
            self.assertIsNotNone(document["signal_created_at_utc"])
            self.assertIsNotNone(document["signal_expires_at_utc"])
            loaded = load_dynamic_shadow_decision(
                Path(directory),
                watchlist_artifact_sha256=decision.watchlist_artifact_sha256,
                session_date=SESSION_DATE,
                symbol="AAPL",
                decision_id=published.decision_id,
            )
            self.assertIsNotNone(loaded)
            assert loaded is not None
            replayed = replay_dynamic_shadow_decision(engine, loaded)
            self.assertEqual(decision.canonical_bytes, replayed.canonical_bytes)

    def test_shadow_same_decision_identity_cannot_change_bytes(self) -> None:
        engine = DynamicWatchlistShadowEngine(
            snapshot=freeze((observation(),)), calendar=CALENDAR
        )
        _, quote = shadow_market_inputs()
        decision = engine.evaluate(
            symbol="AAPL",
            bars=(),
            quote=quote,
            context=StrategyContext("run_shadow_6", "corr_shadow_6", "model_shadow_6"),
            as_of_utc=OPEN + timedelta(minutes=31, seconds=1),
            decision_event_id=quote.event_id,
        )
        conflicting = replace(
            decision,
            reason_codes=("conflicting_deterministic_result",),
        )
        self.assertEqual(decision.decision_id, conflicting.decision_id)
        self.assertNotEqual(decision.canonical_bytes, conflicting.canonical_bytes)
        with tempfile.TemporaryDirectory() as directory:
            publish_dynamic_shadow_decision(decision, Path(directory))
            with self.assertRaisesRegex(
                DynamicShadowEvidenceError, "immutable shadow evidence conflict"
            ):
                publish_dynamic_shadow_decision(conflicting, Path(directory))

    def test_shadow_engine_requires_exact_frozen_calendar_snapshot(self) -> None:
        altered_sessions = []
        covered = []
        cursor = date(2026, 5, 25)
        while cursor <= SESSION_DATE:
            covered.append(cursor)
            if cursor.weekday() < 5:
                altered_sessions.append(
                    session_from_eastern(
                        cursor,
                        calendar_version="alpaca_v2_changed",
                        source="alpaca_paper_v2_calendar",
                    )
                )
            cursor += timedelta(days=1)
        altered = OfficialSessionCalendar(
            altered_sessions,
            covered_dates=covered,
            calendar_name="XNYS",
            calendar_version="alpaca_v2_changed",
            source="alpaca_paper_v2_calendar",
        )
        with self.assertRaisesRegex(ValueError, "does not match"):
            DynamicWatchlistShadowEngine(
                snapshot=freeze((observation(),)), calendar=altered
            )

    def test_causal_correction_supersedes_positive_original(self) -> None:
        original = catalyst(
            catalyst_id="cat_original_positive",
            duplicate_group_id="dup_corrected_story",
            first_available=CUTOFF - timedelta(minutes=5),
            updated_at=CUTOFF - timedelta(minutes=5),
        )
        correction = catalyst(
            catalyst_id="cat_negative_correction",
            duplicate_group_id="dup_corrected_story",
            event_type="DILUTIVE_FINANCING",
            direction="NEGATIVE",
            first_available=CUTOFF - timedelta(minutes=5),
            updated_at=CUTOFF - timedelta(seconds=1),
        )
        row = freeze((observation(catalysts=(original, correction)),)).candidates[0]
        self.assertFalse(row.eligible)
        self.assertIn(
            "NEGATIVE_DILUTIVE_OR_EXCLUDED_CATALYST", row.rejection_reasons
        )

    def test_same_timestamp_conflicting_corrections_fail_closed(self) -> None:
        positive = catalyst(
            catalyst_id="cat_positive_latest",
            duplicate_group_id="dup_conflict",
            first_available=CUTOFF - timedelta(minutes=5),
            updated_at=CUTOFF - timedelta(seconds=1),
        )
        negative = catalyst(
            catalyst_id="cat_negative_latest",
            duplicate_group_id="dup_conflict",
            event_type="DILUTIVE_FINANCING",
            direction="NEGATIVE",
            first_available=CUTOFF - timedelta(minutes=5),
            updated_at=CUTOFF - timedelta(seconds=1),
        )
        row = freeze((observation(catalysts=(positive, negative)),)).candidates[0]
        self.assertIn("CATALYST_LATEST_VERSION_CONFLICT", row.rejection_reasons)
        self.assertFalse(row.selected)

    def test_last_trade_reference_is_description_only(self) -> None:
        row = freeze(
            (
                observation(
                    reference="114",
                    reference_source="LAST_ELIGIBLE_TRADE",
                ),
            )
        ).candidates[0]
        self.assertIn("LAST_TRADE_REFERENCE_DESCRIPTION_ONLY", row.rejection_reasons)
        self.assertFalse(row.eligible)
        self.assertFalse(row.selected)

    def test_second_distinct_snapshot_cannot_replace_frozen_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = publish_watchlist(freeze((observation("AAPL"),)), root)
            pointer_before = first.latest_pointer_path.read_bytes()
            with self.assertRaisesRegex(DynamicWatchlistError, "already frozen"):
                publish_watchlist(freeze((observation("MSFT"),)), root)
            self.assertEqual(pointer_before, first.latest_pointer_path.read_bytes())
            session_root = (
                root / "research" / "dynamic_watchlists" / SESSION_DATE.isoformat()
            )
            self.assertEqual(1, len(tuple(session_root.rglob("watchlist-*.json"))))
            self.assertEqual(
                1, len(tuple(session_root.rglob("eligible-universe-*.json")))
            )

    def test_weekend_cannot_be_presented_as_official_session(self) -> None:
        saturday = date(2026, 7, 25)
        calendar = test_calendar(through=saturday)
        with self.assertRaisesRegex(DynamicWatchlistError, "weekend"):
            freeze_watchlist(
                session_date=saturday,
                official_calendar=calendar,
                cutoff_utc=datetime(2026, 7, 25, 13, 25, tzinfo=UTC),
                entitlement=entitlement(),
                observations=(),
                source_revision="weekend_rejected",
            )

    def test_current_volume_must_represent_exact_cutoff(self) -> None:
        row = freeze(
            (
                observation(
                    volume_through=CUTOFF - timedelta(hours=5, minutes=24),
                ),
            )
        ).candidates[0]
        self.assertIn(
            "PREMARKET_VOLUME_NOT_THROUGH_EXACT_CUTOFF", row.rejection_reasons
        )

    def test_current_volume_cannot_be_available_before_its_cutoff(self) -> None:
        with self.assertRaisesRegex(ValueError, "volume cannot be observed"):
            observation(available_at=CUTOFF - timedelta(microseconds=1))

    def test_rvol_history_must_be_immediate_prior_sessions_and_same_feed(self) -> None:
        history = list(historical_volume_evidence())
        first = history[0]
        history[0] = HistoricalPremarketVolumeEvidence(
            symbol=first.symbol,
            session_date=first.session_date,
            cutoff_utc=first.cutoff_utc,
            available_at_utc=first.available_at_utc,
            cumulative_share_volume=first.cumulative_share_volume,
            feed="SIP",
            official_session_sha256=first.official_session_sha256,
            source_record_sha256s=first.source_record_sha256s,
        )
        row = freeze(
            (observation(history_evidence=tuple(history)),)
        ).candidates[0]
        self.assertIn("PREMARKET_RVOL20_FEED_MISMATCH", row.rejection_reasons)
        self.assertIsNone(row.same_time_premarket_rvol_20)

    def test_rvol_rejects_older_substitute_without_intervening_ineligibility(self) -> None:
        history = list(historical_volume_evidence())
        cursor = min(item.session_date for item in history) - timedelta(days=1)
        substituted_session = CALENDAR.session_on(cursor)
        while substituted_session is None:
            cursor -= timedelta(days=1)
            substituted_session = CALENDAR.session_on(cursor)
        removed = history[0]
        history[0] = HistoricalPremarketVolumeEvidence(
            symbol=removed.symbol,
            session_date=substituted_session.session_date,
            cutoff_utc=datetime.combine(
                substituted_session.session_date,
                time(9, 25),
                tzinfo=NEW_YORK,
            ).astimezone(UTC),
            available_at_utc=CUTOFF - timedelta(minutes=30),
            cumulative_share_volume=removed.cumulative_share_volume,
            feed=removed.feed,
            official_session_sha256=substituted_session.checksum,
            source_record_sha256s=(digest("substituted-older-volume"),),
        )
        row = freeze(
            (observation(history_evidence=tuple(history)),)
        ).candidates[0]
        self.assertIn(
            "PREMARKET_RVOL20_ELIGIBLE_SESSION_SET_MISMATCH",
            row.rejection_reasons,
        )
        self.assertIsNone(row.same_time_premarket_rvol_20)

    def test_rvol_skips_explicitly_ineligible_session_and_persists_full_lineage(
        self,
    ) -> None:
        newest = historical_volume_evidence()[0].session_date
        eligibility = historical_security_eligibility_evidence(
            ineligible_dates=frozenset({newest})
        )
        volume_rows = tuple(
            HistoricalPremarketVolumeEvidence(
                symbol="AAPL",
                session_date=item.session_date,
                cutoff_utc=datetime.combine(
                    item.session_date,
                    time(9, 25),
                    tzinfo=NEW_YORK,
                ).astimezone(UTC),
                available_at_utc=CUTOFF - timedelta(minutes=30),
                cumulative_share_volume=Decimal("100000"),
                feed="IEX",
                official_session_sha256=item.official_session_sha256,
                source_record_sha256s=(
                    digest(f"eligible-volume:{item.session_date}"),
                ),
            )
            for item in eligibility
            if item.eligible
        )
        row = freeze(
            (
                observation(
                    history_evidence=volume_rows,
                    eligibility_evidence=eligibility,
                ),
            )
        ).candidates[0]
        self.assertTrue(row.eligible)
        self.assertEqual(Decimal("2"), row.same_time_premarket_rvol_20)
        self.assertNotIn(
            newest,
            {item.session_date for item in row.rvol_historical_volume_evidence},
        )
        persisted = row.to_dict()
        self.assertEqual(20, len(persisted["rvol_historical_volume_evidence"]))
        self.assertEqual(
            21,
            len(
                persisted[
                    "rvol_historical_security_eligibility_evidence"
                ]
            ),
        )
        self.assertTrue(row.rvol_history_sha256)

    def test_rvol_history_is_bound_to_the_candidate_symbol(self) -> None:
        aapl_history = historical_volume_evidence(symbol="AAPL")
        with self.assertRaisesRegex(ValueError, "symbol mismatch"):
            observation("MSFT", history_evidence=aapl_history)

    def test_rvol_history_order_is_canonical_and_lineage_hashed(self) -> None:
        history = historical_volume_evidence()
        first = freeze((observation(history_evidence=history),)).candidates[0]
        second = freeze(
            (observation(history_evidence=tuple(reversed(history))),)
        ).candidates[0]
        self.assertEqual(first.rvol_history_sha256, second.rvol_history_sha256)
        self.assertEqual(Decimal("2"), first.same_time_premarket_rvol_20)

    def test_zero_spread_ranks_before_positive_spread(self) -> None:
        zero = observation(
            "AAA",
            bid="105",
            ask="105",
            catalysts=(catalyst("AAA"),),
        )
        positive = observation("BBB", catalysts=(catalyst("BBB"),))
        result = freeze((positive, zero))
        self.assertEqual(["AAA", "BBB"], result.to_dict()["final_top_five_symbols"])

    def test_official_close_cannot_extend_into_the_next_session_date(self) -> None:
        covered = []
        sessions = []
        cursor = date(2026, 5, 25)
        while cursor <= SESSION_DATE:
            covered.append(cursor)
            if cursor.weekday() < 5:
                if cursor == SESSION_DATE:
                    sessions.append(
                        type(CALENDAR.require_session(SESSION_DATE))(
                            session_date=SESSION_DATE,
                            open_utc=OPEN,
                            close_utc=CLOSE + timedelta(days=1),
                            calendar_name="XNYS",
                            calendar_version="alpaca_v2_overnight",
                            source="alpaca_paper_v2_calendar",
                        )
                    )
                else:
                    sessions.append(
                        session_from_eastern(
                            cursor,
                            calendar_version="alpaca_v2_overnight",
                            source="alpaca_paper_v2_calendar",
                        )
                    )
            cursor += timedelta(days=1)
        calendar = OfficialSessionCalendar(
            sessions,
            covered_dates=covered,
            calendar_name="XNYS",
            calendar_version="alpaca_v2_overnight",
            source="alpaca_paper_v2_calendar",
        )
        with self.assertRaisesRegex(DynamicWatchlistError, "session date"):
            freeze_watchlist(
                session_date=SESSION_DATE,
                official_calendar=calendar,
                cutoff_utc=CUTOFF,
                entitlement=entitlement(),
                observations=(),
                source_revision="overnight_close_rejected",
            )


if __name__ == "__main__":
    unittest.main()
