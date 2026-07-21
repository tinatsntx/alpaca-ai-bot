from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from alpaca_bot.broker import FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST
from alpaca_bot.domain import (
    OrderPurpose,
    OrderSide,
    OrderState,
    RiskDecision,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    build_order_intent,
    canonical_json,
)
from alpaca_bot.market_calendar import session_from_eastern
from alpaca_bot.percent_equity_risk import (
    CanaryStageEvidence,
    paper_canary_policy,
    paper_standard_policy,
)
from alpaca_bot.production_risk import (
    ProductionPaperRiskSnapshotSource,
    ProductionRiskError,
)
from alpaca_bot.safety import AccountEnrollmentManager
from alpaca_bot.storage import CoreStore


UTC = timezone.utc
ACCOUNT_ID = "production-risk-paper-account"
SESSION_DATE = date(2026, 7, 21)


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


class ProductionRiskSnapshotTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.clock = MutableClock(datetime(2026, 7, 21, 14, 1, tzinfo=UTC))
        self.store = CoreStore(self.root / "core.sqlite3")
        AccountEnrollmentManager(
            self.store,
            process_nonce="production-risk-test-enrollment",
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=self.clock(),
        )
        self.broker = FakeBroker(
            account_id=ACCOUNT_ID,
            equity=Decimal("100000"),
            last_equity=Decimal("99500"),
            buying_power=Decimal("200000"),
            cash=Decimal("100000"),
            clock=self.clock,
        )
        self.session = session_from_eastern(
            SESSION_DATE,
            calendar_version="alpaca-calendar-test-v1",
            source="alpaca-paper-calendar-test",
        )
        self.source = ProductionPaperRiskSnapshotSource(
            read_client=self.broker,
            store=self.store,
            state_root=self.root,
            clock=self.clock,
            paper_risk_capital_ceiling=Decimal("50000"),
        )

    def tearDown(self) -> None:
        self.store.close()
        self.temporary.cleanup()

    def anchor(self):  # noqa: ANN201
        return self.source.capture_and_persist_startup(
            self.session,
            paper_canary_policy(),
        )

    def set_session_clock(
        self, session_date: date, *, after_close: bool = False
    ) -> None:
        self.clock.value = datetime(
            session_date.year,
            session_date.month,
            session_date.day,
            20 if after_close else 14,
            1,
            tzinfo=UTC,
        )

    def session_on(self, session_date: date):  # noqa: ANN201
        return session_from_eastern(
            session_date,
            calendar_version="alpaca-calendar-test-v1",
            source="alpaca-paper-calendar-test",
        )

    @staticmethod
    def complete_stage_evidence() -> CanaryStageEvidence:
        return CanaryStageEvidence(
            clean_regular_sessions=20,
            closed_owner_scoped_trades=10,
            retained_no_trade_sessions=20,
            unresolved_integrity_violations=0,
            complete_session_reports=True,
            canary_hard_daily_limit_breaches=0,
            strategy_specification_unchanged=True,
            separate_paper_and_stressed_shadow_results=True,
            live_endpoint_reachable=False,
            paper_lifecycle_validated=True,
        )

    def persist_percentage_entry(
        self,
        *,
        stable_suffix: str,
        quantity: Decimal = Decimal("10"),
        worst_price: Decimal = Decimal("100"),
        risk_per_share: Decimal = Decimal("2"),
        stop_distance_per_share: Decimal | None = None,
    ):  # noqa: ANN201
        policy = paper_canary_policy()
        stop_distance = (
            risk_per_share
            if stop_distance_per_share is None
            else stop_distance_per_share
        )
        candidate = TradeCandidate(
            stable_id=f"production-risk-candidate-{stable_suffix}",
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            strategy_version="1",
            symbol="SPY",
            side=OrderSide.BUY,
            observed_at_utc=self.clock(),
            available_at_utc=self.clock(),
            run_id=f"production-risk-run-{stable_suffix}",
            correlation_id=f"production-risk-correlation-{stable_suffix}",
            stop_price=worst_price - stop_distance,
            take_profit=worst_price + risk_per_share * 2,
            base_quantity=quantity,
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        decision = RiskDecision(
            decision_id=f"production-risk-decision-{stable_suffix}",
            candidate_id=candidate.stable_id,
            approved=True,
            reason_codes=("percentage_equity_approved",),
            profile=RiskProfileName.CANARY,
            policy_hash=policy.policy_sha256,
            decided_at_utc=self.clock(),
            approved_quantity=quantity,
        )
        intent = build_order_intent(candidate, decision, created_at_utc=self.clock())
        candidate_sha256 = hashlib.sha256(
            canonical_json(candidate.to_dict()).encode("utf-8")
        ).hexdigest()

        def digest(value: str) -> str:
            return hashlib.sha256(value.encode("utf-8")).hexdigest()

        authority = {
            "schema_version": "percentage_execution_authority_v1",
            "authority_id": f"production-risk-authority-{stable_suffix}",
            "run_id": candidate.run_id,
            "source_candidate_id": candidate.stable_id,
            "source_candidate_sha256": candidate_sha256,
            "sized_candidate_sha256": candidate_sha256,
            "candidate_proof_id": f"production-risk-proof-{stable_suffix}",
            "candidate_proof_sha256": digest(f"proof-{stable_suffix}"),
            "policy_sha256": policy.policy_sha256,
            "snapshot_sha256": digest(f"snapshot-{stable_suffix}"),
            "request_sha256": digest(f"request-{stable_suffix}"),
            "decision_sha256": digest(f"decision-{stable_suffix}"),
            "approved_quantity": quantity,
            "approved_notional": quantity * worst_price,
            "approved_stop_risk": quantity * risk_per_share,
            "risk_equity": Decimal("50000"),
            "risk_per_trade_pct": policy.risk_per_trade_pct,
            "drawdown_multiplier": Decimal("1"),
            "max_position_notional_pct": policy.max_position_notional_pct,
            "buying_power_reserve_factor": policy.buying_power_reserve_factor,
            "leverage_cap": policy.leverage_cap,
            "worst_case_entry_price": worst_price,
            "risk_per_share": risk_per_share,
            "issued_at_utc": self.clock(),
            "expires_at_utc": self.clock() + timedelta(minutes=5),
        }
        authority["authority_sha256"] = hashlib.sha256(
            canonical_json(authority).encode("utf-8")
        ).hexdigest()
        self.store.register_percentage_execution_authority(
            authority,
            now_utc=self.clock(),
        )
        binding_names = (
            "authority_id",
            "authority_sha256",
            "source_candidate_sha256",
            "sized_candidate_sha256",
            "candidate_proof_sha256",
            "policy_sha256",
            "snapshot_sha256",
            "request_sha256",
            "decision_sha256",
        )
        self.store.persist_intent(
            intent,
            decision,
            candidate,
            approval_expires_at_utc=self.clock() + timedelta(minutes=5),
            approval_snapshot={
                "percentage_execution_authority": {
                    name: authority[name] for name in binding_names
                }
            },
            percentage_authority_id=authority["authority_id"],
            now_utc=self.clock(),
        )
        return intent

    def record_entry_fill(
        self,
        intent,  # noqa: ANN001
        *,
        stable_suffix: str,
        quantity: Decimal,
        price: Decimal,
        final: bool,
    ) -> None:
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=quantity,
            fill_price=price,
            final=final,
        )
        self.store.record_owned_fill(
            fill_id=f"production-risk-{stable_suffix}-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            price=price,
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=(OrderState.FILLED if final else OrderState.PARTIALLY_FILLED),
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )

    def test_startup_anchor_is_content_addressed_idempotent_and_read_only(self) -> None:
        first = self.anchor()
        second = self.anchor()
        self.assertEqual(first, second)
        binding = self.store.get_account_binding()
        self.assertIsNotNone(binding)
        assert binding is not None
        self.assertEqual(binding.account_hash, first.account_identity_fingerprint)
        self.assertEqual(Decimal("99500"), first.start_of_day_equity)
        self.assertEqual(Decimal("50000"), first.paper_risk_capital_ceiling)
        pointers = tuple(
            (self.root / "production_risk" / "startup_anchors" / "by_session").glob(
                "*.json"
            )
        )
        content = tuple(
            (self.root / "production_risk" / "startup_anchors" / "content").glob(
                "*/*.json"
            )
        )
        self.assertEqual(1, len(pointers))
        self.assertEqual(1, len(content))
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)

    def test_decision_snapshot_uses_current_equity_not_buying_power_and_is_flat(
        self,
    ) -> None:
        anchor = self.anchor()
        self.clock.value += timedelta(seconds=2)
        self.broker._equity = Decimal("98000")  # network-free account GET truth
        self.broker._buying_power = Decimal("300000")
        snapshot = self.source.capture_decision_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )
        self.assertEqual(Decimal("98000"), snapshot.current_equity)
        self.assertEqual(Decimal("99500"), snapshot.start_of_day_equity)
        self.assertEqual(Decimal("50000"), snapshot.risk_equity)
        self.assertEqual(Decimal("300000"), snapshot.buying_power)
        self.assertEqual(Decimal("0"), snapshot.total_account_gross_exposure)
        self.assertEqual(Decimal("0"), snapshot.total_account_open_risk)
        self.assertEqual(Decimal("0"), snapshot.pending_order_risk)
        self.assertEqual(0, snapshot.current_positions)
        self.assertTrue(snapshot.account_reconciled)
        self.assertTrue(snapshot.broker_state_consistent)
        self.assertEqual([], self.broker.submission_history)

    def test_unowned_order_or_position_fails_closed(self) -> None:
        with self.subTest("order"):
            self.broker.inject_external_order(
                client_order_id="external-risk", symbol="SPY"
            )
            with self.assertRaises(ProductionRiskError):
                self.anchor()

        self.broker._orders.clear()
        with self.subTest("position"):
            self.broker.inject_external_position("QQQ", Decimal("1"))
            with self.assertRaises(ProductionRiskError):
                self.anchor()
        self.assertEqual([], self.broker.cancel_history)

    def test_unresolved_local_intent_without_broker_order_fails_closed(self) -> None:
        anchor = self.anchor()
        candidate = TradeCandidate(
            stable_id="production-risk-candidate",
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            strategy_version="1",
            symbol="SPY",
            side=OrderSide.BUY,
            observed_at_utc=self.clock(),
            available_at_utc=self.clock(),
            run_id="production-risk-run",
            correlation_id="production-risk-correlation",
            stop_price=Decimal("99"),
            take_profit=Decimal("102"),
            base_quantity=Decimal("0.1"),
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        decision = RiskDecision(
            decision_id="production-risk-decision",
            candidate_id=candidate.stable_id,
            approved=True,
            reason_codes=("test_approved",),
            profile=RiskProfileName.CANARY,
            policy_hash="a" * 64,
            decided_at_utc=self.clock(),
            approved_quantity=Decimal("0.1"),
        )
        intent = build_order_intent(candidate, decision, created_at_utc=self.clock())
        self.store.persist_intent(
            intent,
            decision,
            candidate,
            approval_expires_at_utc=self.clock() + timedelta(minutes=5),
            approval_snapshot={},
            now_utc=self.clock(),
        )
        with self.assertRaises(ProductionRiskError):
            self.source.capture_decision_snapshot(anchor, "SPY", self.clock())
        self.assertEqual([], self.broker.submission_history)

    def test_changed_account_policy_session_or_anchor_is_rejected(self) -> None:
        anchor = self.anchor()
        with self.subTest("policy"):
            with self.assertRaises(ProductionRiskError):
                self.source.capture_and_persist_startup(
                    self.session,
                    paper_standard_policy(),
                )

        with self.subTest("session"):
            changed = session_from_eastern(
                SESSION_DATE,
                close_time=time(13, 0),
                calendar_version="alpaca-calendar-test-v2",
                source="alpaca-paper-calendar-test",
                is_early_close=True,
            )
            with self.assertRaises(ProductionRiskError):
                self.source.capture_and_persist_startup(changed, paper_canary_policy())

        with self.subTest("account"):
            other = FakeBroker(account_id="different-paper-account", clock=self.clock)
            changed_source = ProductionPaperRiskSnapshotSource(
                read_client=other,
                store=self.store,
                state_root=self.root,
                clock=self.clock,
                paper_risk_capital_ceiling=Decimal("50000"),
            )
            with self.assertRaises(ProductionRiskError):
                changed_source.capture_decision_snapshot(anchor, "SPY", self.clock())

        with self.subTest("content"):
            pointer_path = (
                self.root
                / "production_risk"
                / "startup_anchors"
                / "by_session"
                / f"{SESSION_DATE.isoformat()}.json"
            )
            pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
            digest = pointer["anchor_sha256"]
            content_path = (
                self.root
                / "production_risk"
                / "startup_anchors"
                / "content"
                / digest[:2]
                / f"{digest}.json"
            )
            content_path.write_bytes(content_path.read_bytes() + b"tampered")
            with self.assertRaises(ProductionRiskError):
                self.source.capture_decision_snapshot(anchor, "SPY", self.clock())

    def test_missing_account_block_flag_and_nonpaper_host_fail_closed(self) -> None:
        self.broker.account_blocked = None
        with self.assertRaises(ProductionRiskError):
            self.anchor()

        class WrongHost:
            trading_host = "https://api.alpaca.markets"

        with self.assertRaises(ProductionRiskError):
            ProductionPaperRiskSnapshotSource(
                read_client=WrongHost(),  # type: ignore[arg-type]
                store=self.store,
                state_root=self.root,
                clock=self.clock,
            )

    def test_lifetime_high_water_drawdown_lock_recovery_and_safe_disable(self) -> None:
        first = self.anchor()
        self.assertEqual(Decimal("100000"), first.high_water_equity)

        lock_date = date(2026, 7, 22)
        self.set_session_clock(lock_date)
        self.broker._equity = Decimal("96900")
        self.broker._last_equity = Decimal("100000")
        locked_anchor = self.source.capture_and_persist_startup(
            self.session_on(lock_date),
            paper_canary_policy(),
        )
        self.assertEqual(Decimal("100000"), locked_anchor.high_water_equity)
        status = self.source.governance_status()
        self.assertTrue(status["drawdown_lock_active"])
        self.assertEqual(5, status["clean_recovery_sessions_remaining"])
        self.assertEqual("PAPER_CANARY", status["active_risk_stage"])

        clean_dates = (
            lock_date,
            date(2026, 7, 23),
            date(2026, 7, 24),
            date(2026, 7, 27),
            date(2026, 7, 28),
        )
        for index, clean_date in enumerate(clean_dates, start=1):
            self.set_session_clock(clean_date, after_close=True)
            if index == len(clean_dates):
                self.broker._equity = Decimal("98000")
            status = self.source.record_completed_clean_session(
                self.session_on(clean_date)
            )
            self.assertEqual(Decimal("100000"), status["high_water_equity"])
            self.assertEqual(index < 5, status["drawdown_lock_active"])
        self.assertEqual("PAPER_CANARY", self.source.active_policy().stage.value)
        self.assertEqual(1, status["promotion_evidence_generation"])
        self.assertEqual(
            self.clock.value,
            status["promotion_evidence_eligible_after_utc"],
        )

        reopened = ProductionPaperRiskSnapshotSource(
            read_client=self.broker,
            store=self.store,
            state_root=self.root,
            clock=self.clock,
            paper_risk_capital_ceiling=Decimal("50000"),
        )
        reopened_status = reopened.governance_status()
        self.assertEqual(
            status["promotion_evidence_generation"],
            reopened_status["promotion_evidence_generation"],
        )
        self.assertEqual(
            status["promotion_evidence_eligible_after_utc"],
            reopened_status["promotion_evidence_eligible_after_utc"],
        )
        # A complete pre-lock evidence aggregate has no authority in the new
        # Canary era, even after reconstructing the risk source on restart.
        self.assertEqual(
            "PAPER_CANARY",
            reopened.active_policy(self.complete_stage_evidence()).stage.value,
        )
        rebound_evidence = replace(
            self.complete_stage_evidence(),
            promotion_evidence_generation=reopened_status[
                "promotion_evidence_generation"
            ],
            promotion_evidence_eligible_after_utc=reopened_status[
                "promotion_evidence_eligible_after_utc"
            ],
            promotion_governance_state_sha256=reopened_status["state_sha256"],
        )
        self.assertEqual(
            "PAPER_STANDARD", reopened.active_policy(rebound_evidence).stage.value
        )

        safe_date = date(2026, 7, 29)
        self.set_session_clock(safe_date)
        self.broker._equity = Decimal("94999")
        self.source.capture_and_persist_startup(
            self.session_on(safe_date),
            paper_canary_policy(),
        )
        status = self.source.governance_status()
        self.assertTrue(status["drawdown_lock_active"])
        self.assertTrue(status["safe_disabled_research_only"])
        self.assertEqual("SAFE_DISABLED_RESEARCH_ONLY", status["safe_disabled_signal"])
        self.assertIsNone(status["clean_recovery_sessions_remaining"])

    def test_capital_ceiling_is_first_use_bound_and_decrease_only(self) -> None:
        self.anchor()
        later_date = date(2026, 7, 22)
        self.set_session_clock(later_date)
        larger = ProductionPaperRiskSnapshotSource(
            read_client=self.broker,
            store=self.store,
            state_root=self.root,
            clock=self.clock,
            paper_risk_capital_ceiling=Decimal("50001"),
        )
        with self.assertRaisesRegex(
            ProductionRiskError, "cannot be removed or increased"
        ):
            larger.capture_and_persist_startup(
                self.session_on(later_date),
                paper_canary_policy(),
            )

        smaller = ProductionPaperRiskSnapshotSource(
            read_client=self.broker,
            store=self.store,
            state_root=self.root,
            clock=self.clock,
            paper_risk_capital_ceiling=Decimal("40000"),
        )
        anchor = smaller.capture_and_persist_startup(
            self.session_on(later_date),
            paper_canary_policy(),
        )
        self.assertEqual(Decimal("40000"), anchor.paper_risk_capital_ceiling)
        self.assertEqual(
            Decimal("40000"),
            smaller.governance_status()["paper_risk_capital_ceiling"],
        )

    def test_governance_head_rollback_is_detected(self) -> None:
        anchor = self.anchor()
        self.broker._equity = Decimal("101000")
        self.clock.value += timedelta(seconds=1)
        self.source.capture_decision_snapshot(anchor, "SPY", self.clock())
        pointer_path = self.root / "production_risk" / "governance" / "head.json"
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
        head_digest = pointer["state_sha256"]
        head_path = (
            self.root
            / "production_risk"
            / "governance"
            / "content"
            / head_digest[:2]
            / f"{head_digest}.json"
        )
        head = json.loads(head_path.read_text(encoding="utf-8"))
        previous = head["previous_state_sha256"]
        pointer["state_sha256"] = previous
        pointer["revision"] = head["revision"] - 1
        pointer_path.write_bytes((canonical_json(pointer) + "\n").encode("utf-8"))
        with self.assertRaisesRegex(ProductionRiskError, "rolled back"):
            self.source.governance_status()

    def test_typed_stage_promotion_persists_and_drawdown_demotes(self) -> None:
        self.anchor()
        incomplete = replace(
            self.complete_stage_evidence(),
            clean_regular_sessions=19,
        )
        self.assertEqual(
            "PAPER_CANARY", self.source.active_policy(incomplete).stage.value
        )
        promoted = self.source.active_policy(self.complete_stage_evidence())
        self.assertEqual("PAPER_STANDARD", promoted.stage.value)
        self.assertEqual(
            paper_standard_policy().policy_sha256,
            self.source.governance_status()["risk_policy_sha256"],
        )

        standard_date = date(2026, 7, 22)
        self.set_session_clock(standard_date)
        standard_anchor = self.source.capture_and_persist_startup(
            self.session_on(standard_date),
            paper_standard_policy(),
        )
        self.assertEqual("PAPER_STANDARD", standard_anchor.policy.stage.value)

        demotion_date = date(2026, 7, 23)
        self.set_session_clock(demotion_date)
        self.broker._equity = Decimal("96000")
        self.broker._last_equity = Decimal("100000")
        demoted = self.source.capture_and_persist_startup(
            self.session_on(demotion_date),
            paper_standard_policy(),
        )
        self.assertEqual("PAPER_CANARY", self.source.active_policy().stage.value)
        self.assertEqual("PAPER_CANARY", demoted.policy.stage.value)
        observation = self.source.capture_flat_drawdown_recovery_observation()
        self.assertTrue(observation["drawdown_lock_active"])
        self.assertTrue(observation["reconciled_flat"])
        self.assertEqual(0, observation["broker_positions"])
        self.assertEqual(0, observation["open_orders"])
        self.assertEqual(0, observation["unresolved_intents"])
        self.assertFalse(observation["executor_lease_active"])
        self.assertEqual("NONE", observation["broker_write_authority"])

    def test_pending_entry_is_reserved_as_if_filled(self) -> None:
        anchor = self.anchor()
        self.persist_percentage_entry(stable_suffix="pending")
        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )
        self.assertEqual(Decimal("1000"), snapshot.pending_entry_notional)
        self.assertEqual(Decimal("1000"), snapshot.pending_symbol_notional)
        self.assertEqual(Decimal("20"), snapshot.pending_order_risk)
        self.assertEqual(1, snapshot.current_positions)
        self.assertEqual(Decimal("0"), snapshot.owned_gross_exposure)
        self.assertEqual([], self.broker.submission_history)

    def test_partial_fill_reconstructs_owned_and_remaining_risk(self) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(stable_suffix="partial")
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("4"),
            fill_price=Decimal("100"),
            final=False,
        )
        self.store.record_owned_fill(
            fill_id="production-risk-partial-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("4"),
            price=Decimal("100"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.PARTIALLY_FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )
        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )
        self.assertEqual(Decimal("400"), snapshot.owned_gross_exposure)
        self.assertEqual(Decimal("8"), snapshot.owned_open_risk)
        self.assertEqual(Decimal("600"), snapshot.pending_entry_notional)
        self.assertEqual(Decimal("12"), snapshot.pending_order_risk)
        self.assertEqual(1, snapshot.current_positions)

    def test_filled_position_is_nonzero_and_authority_tampering_fails_closed(
        self,
    ) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(stable_suffix="filled")
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("100"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-full-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("10"),
            price=Decimal("100"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )
        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )
        self.assertEqual(Decimal("1000"), snapshot.total_account_gross_exposure)
        self.assertEqual(Decimal("20"), snapshot.total_account_open_risk)
        self.assertEqual(Decimal("0"), snapshot.pending_entry_notional)
        self.assertEqual(1, snapshot.current_positions)

        with self.store._transaction() as connection:
            row = connection.execute(
                "SELECT authority_id,authority_json "
                "FROM percentage_execution_authorities_v1"
            ).fetchone()
            authority = json.loads(row["authority_json"])
            authority["approved_stop_risk"] = "1"
            connection.execute(
                "UPDATE percentage_execution_authorities_v1 "
                "SET authority_json=? WHERE authority_id=?",
                (canonical_json(authority), row["authority_id"]),
            )
        with self.assertRaisesRegex(ProductionRiskError, "missing or tampered"):
            self.source.capture_management_snapshot(anchor, "SPY", self.clock())

    def test_management_snapshot_uses_current_market_value_and_unrealized_pnl(
        self,
    ) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(stable_suffix="marked-position")
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("100"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-marked-position-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("10"),
            price=Decimal("100"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )
        self.broker._position_marks["SPY"] = Decimal("120")
        self.broker._position_unrealized_intraday_pnl["SPY"] = Decimal("-25")

        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )

        self.assertEqual(Decimal("1200"), snapshot.owned_gross_exposure)
        self.assertEqual(Decimal("1200"), snapshot.total_account_gross_exposure)
        self.assertEqual(Decimal("1200"), snapshot.symbol_gross_exposure)
        self.assertEqual(Decimal("-25"), snapshot.unrealized_session_pnl)
        self.assertEqual(Decimal("45"), snapshot.projected_daily_loss_before_entry)

    def test_adverse_fill_consumes_execution_buffer_without_exceeding_authority(
        self,
    ) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(
            stable_suffix="adverse-fill",
            risk_per_share=Decimal("3"),
            stop_distance_per_share=Decimal("2"),
        )
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("100.50"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-adverse-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("10"),
            price=Decimal("100.50"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )

        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )

        self.assertEqual(Decimal("25.00"), snapshot.total_account_open_risk)
        self.assertEqual(Decimal("25.00"), snapshot.symbol_open_risk)
        self.assertEqual(Decimal("5.00"), snapshot.execution_cost_reserve)
        self.assertEqual(Decimal("30.00"), snapshot.projected_daily_loss_before_entry)

    def test_adverse_fill_beyond_execution_buffer_fails_closed(self) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(
            stable_suffix="beyond-buffer",
            risk_per_share=Decimal("3"),
            stop_distance_per_share=Decimal("2"),
        )
        self.record_entry_fill(
            intent,
            stable_suffix="beyond-buffer",
            quantity=Decimal("10"),
            price=Decimal("101.01"),
            final=True,
        )

        with self.assertRaisesRegex(
            ProductionRiskError,
            "filled plus remaining risk exceeds approved stop-risk authority",
        ):
            self.source.capture_management_snapshot(anchor, "SPY", self.clock())

    def test_partial_fill_plus_remaining_risk_cannot_exceed_authority(self) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(
            stable_suffix="partial-beyond-buffer",
            risk_per_share=Decimal("3"),
            stop_distance_per_share=Decimal("2"),
        )
        self.record_entry_fill(
            intent,
            stable_suffix="partial-beyond-buffer",
            quantity=Decimal("4"),
            price=Decimal("101.50"),
            final=False,
        )

        with self.assertRaisesRegex(
            ProductionRiskError,
            "filled plus remaining risk exceeds approved stop-risk authority",
        ):
            self.source.capture_management_snapshot(anchor, "SPY", self.clock())

    def test_missing_position_marks_or_intraday_pnl_fail_closed(self) -> None:
        anchor = self.anchor()
        intent = self.persist_percentage_entry(stable_suffix="missing-position-data")
        broker_order = self.broker.submit_order(
            intent, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("100"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-missing-position-data-fill",
            client_order_id=intent.client_order_id,
            run_id=intent.run_id,
            symbol=intent.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("10"),
            price=Decimal("100"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=broker_order.broker_order_id,
        )
        complete = self.broker.list_positions()[0]

        for missing in ("market_value", "unrealized_intraday_pnl"):
            with self.subTest(missing=missing):
                incomplete = replace(complete, **{missing: None})
                with patch.object(
                    self.broker,
                    "list_positions",
                    return_value=(incomplete,),
                ):
                    with self.assertRaisesRegex(
                        ProductionRiskError,
                        "market value or intraday P&L is unavailable",
                    ):
                        self.source.capture_management_snapshot(
                            anchor,
                            "SPY",
                            self.clock(),
                        )

    def test_profitable_realized_session_pnl_remains_signed_in_snapshot(self) -> None:
        anchor = self.anchor()
        entry = self.persist_percentage_entry(stable_suffix="realized-profit")
        entry_order = self.broker.submit_order(
            entry, dispatch_proof="offline-test-proof"
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("100"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-realized-profit-entry",
            client_order_id=entry.client_order_id,
            run_id=entry.run_id,
            symbol=entry.symbol,
            side=OrderSide.BUY,
            quantity=Decimal("10"),
            price=Decimal("100"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            entry.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=entry_order.broker_order_id,
        )

        policy = paper_canary_policy()
        exit_candidate = TradeCandidate(
            stable_id="production-risk-realized-profit-exit",
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            strategy_version="1",
            symbol="SPY",
            side=OrderSide.SELL,
            observed_at_utc=self.clock(),
            available_at_utc=self.clock(),
            run_id=entry.run_id,
            correlation_id="production-risk-correlation-realized-profit",
            base_quantity=Decimal("10"),
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
            purpose=OrderPurpose.EXIT,
        )
        exit_decision = RiskDecision(
            decision_id="production-risk-realized-profit-exit-decision",
            candidate_id=exit_candidate.stable_id,
            approved=True,
            reason_codes=("owner_scoped_exit",),
            profile=RiskProfileName.CANARY,
            policy_hash=policy.policy_sha256,
            decided_at_utc=self.clock(),
            approved_quantity=Decimal("10"),
        )
        exit_intent = build_order_intent(
            exit_candidate,
            exit_decision,
            created_at_utc=self.clock(),
        )
        self.store.persist_intent(
            exit_intent,
            exit_decision,
            exit_candidate,
            approval_expires_at_utc=self.clock() + timedelta(minutes=5),
            approval_snapshot={},
            now_utc=self.clock(),
        )
        exit_order = self.broker.submit_order(
            exit_intent,
            dispatch_proof="offline-test-proof",
        )
        self.broker.fill_order(
            exit_intent.client_order_id,
            filled_quantity=Decimal("10"),
            fill_price=Decimal("101"),
        )
        self.store.record_owned_fill(
            fill_id="production-risk-realized-profit-exit-fill",
            client_order_id=exit_intent.client_order_id,
            run_id=exit_intent.run_id,
            symbol=exit_intent.symbol,
            side=OrderSide.SELL,
            quantity=Decimal("10"),
            price=Decimal("101"),
            occurred_at_utc=self.clock(),
        )
        self.store.transition_intent(
            exit_intent.intent_id,
            expected_states=(OrderState.PERSISTED,),
            new_state=OrderState.FILLED,
            source="offline_test",
            occurred_at_utc=self.clock(),
            broker_order_id=exit_order.broker_order_id,
        )

        snapshot = self.source.capture_management_snapshot(
            anchor,
            "SPY",
            self.clock(),
        )

        self.assertEqual(Decimal("10"), snapshot.realized_session_pnl)
        self.assertEqual(Decimal("0"), snapshot.realized_loss)
        self.assertEqual(Decimal("0"), snapshot.projected_daily_loss_before_entry)


if __name__ == "__main__":
    unittest.main()
