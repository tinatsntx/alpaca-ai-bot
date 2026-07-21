from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.domain import OrderSide, TradeCandidate
from alpaca_bot.learning import (
    ALL_CANDIDATES_POPULATION,
    AppendOnlyTrialRegistry,
    CandidateCapture,
    CandidateDisposition,
    DatasetBuilder,
    DriftAction,
    DriftAnalyzer,
    DriftFinding,
    DriftKind,
    DriftSeverity,
    EconomicLabel,
    ImmutableLabelStore,
    ImmutableOutcomePath,
    ImmutableRecordConflict,
    LabelFinalizer,
    LabelSpec,
    LeakageRejected,
    MetaAction,
    MetaDecision,
    ResearchPlan,
    TrialBudgetExceeded,
    TrialOrderViolation,
    TrialSpec,
    TrialStatus,
)


UTC = timezone.utc


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def candidate() -> TradeCandidate:
    available = datetime(2026, 1, 5, 14, 0, tzinfo=UTC)
    return TradeCandidate(
        stable_id="candidate_1",
        strategy_id="opening_range",
        strategy_version="v1",
        symbol="SPY",
        side=OrderSide.BUY,
        observed_at_utc=available,
        available_at_utc=available,
        run_id="run_1",
        correlation_id="corr_1",
        feature_snapshot_id="features_1",
        label_horizon=timedelta(minutes=30),
        base_notional=Decimal("100"),
        model_id="model_1",
    )


def label_spec() -> LabelSpec:
    return LabelSpec(
        version="label_v1",
        horizon=timedelta(minutes=30),
        positive_net_return_threshold=Decimal("0"),
        shadow_cost_scenario="base_cost",
        round_trip_cost_bps=Decimal("10"),
    )


def outcome(*, suffix: str = "base") -> ImmutableOutcomePath:
    return ImmutableOutcomePath(
        entry_at_utc=datetime(2026, 1, 5, 14, 1, tzinfo=UTC),
        exit_at_utc=datetime(2026, 1, 5, 14, 31, tzinfo=UTC),
        available_at_utc=datetime(2026, 1, 5, 14, 32, tzinfo=UTC),
        finalized_at_utc=datetime(2026, 1, 5, 14, 35, tzinfo=UTC),
        entry_price=Decimal("600"),
        exit_price=Decimal("606"),
        minimum_price=Decimal("595"),
        maximum_price=Decimal("610"),
        feed="iex",
        raw_event_hashes=(digest("market-" + suffix),),
    )


def capture(*, disposition: CandidateDisposition = CandidateDisposition.ELIGIBLE) -> CandidateCapture:
    return CandidateCapture(
        candidate_id="candidate_1",
        symbol="SPY",
        disposition=disposition,
        decision_at_utc=datetime(2026, 1, 5, 14, 0, tzinfo=UTC),
        feature_available_at_utc=datetime(2026, 1, 5, 13, 59, tzinfo=UTC),
        feature_values=(("range_pct", Decimal("0.01")), ("volume_z", Decimal("1.5"))),
        rejection_reason_codes=("SPREAD_TOO_WIDE",) if disposition is CandidateDisposition.REJECTED else (),
        submitted=False,
        source_event_hashes=(digest("feature-event"),),
    )


def research_plan(*, max_trials: int = 2, dimensions: tuple[str, ...] = ("regularization",)) -> ResearchPlan:
    return ResearchPlan(
        cycle_id="cycle_2026w02",
        strategy_id="opening_range",
        research_question="Does one regularization change improve stressed utility?",
        single_change="Change only logistic regularization C",
        changed_dimensions=dimensions,
        training_window=(
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2025, 12, 31, tzinfo=UTC),
        ),
        validation_windows=(
            (
                datetime(2026, 1, 2, tzinfo=UTC),
                datetime(2026, 2, 1, tzinfo=UTC),
            ),
        ),
        test_window=(
            datetime(2026, 2, 3, tzinfo=UTC),
            datetime(2026, 3, 1, tzinfo=UTC),
        ),
        purge=timedelta(minutes=30),
        embargo=timedelta(days=1),
        feature_schema=("range_pct", "volume_z"),
        allowed_model_families=("no_model", "logistic_regression"),
        search_space={"C": (0.1, 1.0)},
        max_trials=max_trials,
        max_compute_minutes=30,
        max_provider_calls=0,
        max_budget_usd=Decimal("0"),
        primary_metric="stressed_net_utility",
        blocking_metrics=("max_drawdown", "tail_loss"),
        baselines=("NO_TRADE", "deterministic_parent", "frozen_champion"),
        acceptance_thresholds={"stressed_net_utility": 0.0},
        random_seeds=(7,),
        cost_scenarios=("base", "adverse"),
    )


def trial(trial_id: str, c_value: float) -> TrialSpec:
    return TrialSpec(
        trial_id=trial_id,
        cycle_id="cycle_2026w02",
        strategy_id="opening_range",
        parent_artifact_id="NO_TRADE",
        model_family="logistic_regression",
        hypothesis="Bounded regularization change",
        changed_dimensions=("regularization",),
        hyperparameters={"C": c_value},
        random_seed=7,
    )


class LabelFinalizationTests(unittest.TestCase):
    def test_immature_label_and_non_market_source_are_rejected(self) -> None:
        with self.assertRaises(LeakageRejected):
            LabelFinalizer().finalize(
                candidate(),
                outcome(),
                label_spec(),
                now_utc=datetime(2026, 1, 5, 14, 20, tzinfo=UTC),
            )
        with self.assertRaises(LeakageRejected):
            replace(outcome(), source="alpaca_paper_fill")

    def test_finalized_label_uses_fixed_horizon_market_data_and_cost(self) -> None:
        label = LabelFinalizer().finalize(
            candidate(),
            outcome(),
            label_spec(),
            now_utc=datetime(2026, 1, 5, 14, 40, tzinfo=UTC),
        )
        self.assertEqual(datetime(2026, 1, 5, 14, 30, tzinfo=UTC), label.label_matures_at)
        self.assertEqual(Decimal("0.009"), label.net_return)
        self.assertEqual(1, label.label)
        self.assertEqual("immutable_market_data", label.source)

    def test_label_store_is_append_only_and_corrections_must_supersede(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            store = ImmutableLabelStore(Path(temp) / "labels.jsonl")
            base = LabelFinalizer().finalize(
                candidate(),
                outcome(),
                label_spec(),
                now_utc=datetime(2026, 1, 5, 14, 40, tzinfo=UTC),
            )
            self.assertTrue(store.append(base))
            self.assertFalse(store.append(base))
            with self.assertRaises(ImmutableRecordConflict):
                store.append(replace(base, label_id="label_other", net_return=Decimal("0")))
            corrected = replace(
                base,
                label_id="label_corrected",
                net_return=Decimal("0.008"),
                correction_status="corrected",
                supersedes_label_id=base.label_id,
                raw_event_hashes=(digest("corrected-market"),),
            )
            self.assertTrue(store.append(corrected))
            self.assertEqual(2, len(Path(temp, "labels.jsonl").read_text().splitlines()))


class DatasetTests(unittest.TestCase):
    def build(self, label: EconomicLabel):
        return DatasetBuilder().build(
            captures=(capture(),),
            labels=(label,),
            source="event_journal",
            feed="iex",
            calendar_name="XNYS",
            calendar_version="calendar_v1",
            calendar_hash=digest("calendar"),
            normalization_version="normalization_v1",
            feature_set_version="features_v1",
            label_spec_version="label_v1",
            corporate_actions=(),
            corporate_action_policy="point_in_time",
            universe_hash=digest("universe"),
            missing_data_hash=digest("missing-report"),
            correction_log_hash=digest("correction-report"),
            code_hash=digest("code"),
            dependency_hash=digest("requirements.lock"),
            purge_before=timedelta(minutes=30),
            embargo_after=timedelta(days=1),
            missing_data_clean=True,
            corrections_resolved=True,
            created_at_utc=datetime(2026, 1, 6, tzinfo=UTC),
            population_policy=ALL_CANDIDATES_POPULATION,
        )

    def test_executed_only_population_and_future_features_are_rejected(self) -> None:
        label = LabelFinalizer().finalize(
            candidate(), outcome(), label_spec(), now_utc=datetime(2026, 1, 6, tzinfo=UTC)
        )
        with self.assertRaises(LeakageRejected):
            DatasetBuilder().build(
                captures=(capture(),),
                labels=(label,),
                source="paper_fills",
                feed="iex",
                calendar_name="XNYS",
                calendar_version="calendar_v1",
                calendar_hash=digest("calendar"),
                normalization_version="normalization_v1",
                feature_set_version="features_v1",
                label_spec_version="label_v1",
                corporate_actions=(),
                corporate_action_policy="point_in_time",
                universe_hash=digest("universe"),
                missing_data_hash=digest("missing"),
                correction_log_hash=digest("corrections"),
                code_hash=digest("code"),
                dependency_hash=digest("lock"),
                purge_before=timedelta(minutes=30),
                embargo_after=timedelta(days=1),
                missing_data_clean=True,
                corrections_resolved=True,
                created_at_utc=datetime(2026, 1, 6, tzinfo=UTC),
                population_policy="executed_only",
            )
        with self.assertRaises(LeakageRejected):
            replace(
                capture(),
                feature_available_at_utc=datetime(2026, 1, 5, 14, 1, tzinfo=UTC),
            )

    def test_snapshot_applies_purge_and_embargo_to_split_membership(self) -> None:
        base_label = LabelFinalizer().finalize(
            candidate(), outcome(), label_spec(), now_utc=datetime(2026, 1, 6, tzinfo=UTC)
        )
        snapshot = self.build(base_label)
        validation_capture = replace(
            capture(),
            candidate_id="candidate_validation",
            decision_at_utc=datetime(2026, 1, 5, 14, 15, tzinfo=UTC),
            feature_available_at_utc=datetime(2026, 1, 5, 14, 14, tzinfo=UTC),
        )
        validation_label = replace(
            base_label,
            label_id="label_validation",
            candidate_id="candidate_validation",
            label_matures_at=datetime(2026, 1, 5, 14, 45, tzinfo=UTC),
            finalized_at=datetime(2026, 1, 6, tzinfo=UTC),
        )
        combined = replace(
            snapshot,
            captures=(capture(), validation_capture),
            labels=(base_label, validation_label),
        )
        kept = combined.purged_training_candidate_ids(
            ("candidate_1",), ("candidate_validation",)
        )
        self.assertEqual((), kept)
        with self.assertRaises(LeakageRejected):
            combined.purged_training_candidate_ids(
                ("candidate_1",), ("candidate_1",)
            )

    def test_correction_creates_a_new_dataset_fingerprint(self) -> None:
        base = LabelFinalizer().finalize(
            candidate(), outcome(), label_spec(), now_utc=datetime(2026, 1, 6, tzinfo=UTC)
        )
        corrected = replace(
            base,
            label_id="label_corrected",
            correction_status="corrected",
            supersedes_label_id=base.label_id,
            net_return=Decimal("0.008"),
            raw_event_hashes=(digest("corrected-market"),),
        )
        first = self.build(base)
        second = self.build(corrected)
        self.assertEqual(64, len(first.fingerprint_sha256))
        self.assertNotEqual(first.fingerprint_sha256, second.fingerprint_sha256)
        self.assertFalse(first.captures[0].submitted)


class TrialRegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = datetime(2026, 1, 10, tzinfo=UTC)
        self.registry = AppendOnlyTrialRegistry(
            Path(self.temp.name) / "trials.jsonl", now=lambda: self.now
        )

    def test_registration_is_durable_before_metrics(self) -> None:
        spec = trial("trial_1", 0.1)
        self.registry.register_before_metrics(research_plan(), spec)
        first_line = json.loads(
            Path(self.temp.name, "trials.jsonl").read_text().splitlines()[0]
        )
        self.assertEqual("trial_registered", first_line["event_type"])
        self.assertNotIn("metrics", first_line)
        self.registry.record_result(
            spec.trial_id,
            status=TrialStatus.FAILED,
            metrics={"stressed_net_utility": -0.02},
            reason_codes=("PRIMARY_GATE_FAILED",),
        )
        self.assertEqual(2, len(self.registry.events()))
        self.assertEqual("failed", self.registry.events()[1]["status"])

    def test_metrics_before_registration_and_trial_budget_are_blocked(self) -> None:
        with self.assertRaises(TrialOrderViolation):
            self.registry.record_result(
                "trial_missing", status=TrialStatus.COMPLETED, metrics={"x": 1}
            )
        plan = research_plan(max_trials=1)
        self.registry.register_before_metrics(plan, trial("trial_1", 0.1))
        with self.assertRaises(TrialBudgetExceeded):
            self.registry.register_before_metrics(plan, trial("trial_2", 1.0))

    def test_only_one_promotion_nomination_per_strategy_cycle(self) -> None:
        plan = research_plan()
        for trial_id, value in (("trial_1", 0.1), ("trial_2", 1.0)):
            spec = trial(trial_id, value)
            self.registry.register_before_metrics(plan, spec)
            self.registry.record_result(
                trial_id, status=TrialStatus.COMPLETED, metrics={"utility": 0.01}
            )
        self.registry.nominate_for_promotion("trial_1")
        with self.assertRaises(TrialBudgetExceeded):
            self.registry.nominate_for_promotion("trial_2")

    def test_research_plan_enforces_exactly_one_changed_dimension(self) -> None:
        with self.assertRaises(ValueError):
            research_plan(dimensions=("regularization", "threshold"))

    def test_validation_folds_must_be_sorted_nonoverlapping_and_before_sealed_test(self) -> None:
        invalid_windows = (
            (
                (datetime(2026, 1, 20, tzinfo=UTC), datetime(2026, 1, 25, tzinfo=UTC)),
                (datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 10, tzinfo=UTC)),
            ),
            (
                (datetime(2026, 1, 2, tzinfo=UTC), datetime(2026, 1, 20, tzinfo=UTC)),
                (datetime(2026, 1, 15, tzinfo=UTC), datetime(2026, 1, 25, tzinfo=UTC)),
            ),
            (
                (datetime(2026, 1, 2, tzinfo=UTC), datetime(2026, 2, 4, tzinfo=UTC)),
            ),
            (
                (datetime(2026, 2, 4, tzinfo=UTC), datetime(2026, 2, 5, tzinfo=UTC)),
            ),
        )
        for windows in invalid_windows:
            with self.subTest(windows=windows), self.assertRaises(LeakageRejected):
                replace(research_plan(), validation_windows=windows)

    def test_validation_fold_membership_enforces_purge_and_embargo_gap(self) -> None:
        too_close = (
            (
                datetime(2025, 12, 31, 12, tzinfo=UTC),
                datetime(2026, 1, 10, tzinfo=UTC),
            ),
        )
        with self.assertRaises(LeakageRejected):
            replace(research_plan(), validation_windows=too_close)


class BoundedAuthorityTests(unittest.TestCase):
    def test_meta_labeler_preserves_candidate_and_cannot_increase(self) -> None:
        item = candidate()
        decision = MetaDecision.constrained(
            item,
            action=MetaAction.REDUCE,
            participation_factor=Decimal("0.50"),
            model_artifact_id="artifact_1",
            reason_codes=("MODEL_REDUCE",),
        )
        self.assertEqual(item.stable_id, decision.candidate_id)
        self.assertEqual(item.symbol, decision.symbol)
        self.assertEqual(item.side, decision.side)
        with self.assertRaises(ValueError):
            MetaDecision.constrained(
                item,
                action=MetaAction.REDUCE,
                participation_factor=Decimal("1.25"),
                model_artifact_id="artifact_1",
                reason_codes=("INVALID",),
            )

    def test_drift_can_only_observe_trigger_research_or_quarantine(self) -> None:
        finding = DriftFinding(
            kind=DriftKind.DATA_SCHEMA_PROVIDER,
            diagnostic="provider_identity",
            severity=DriftSeverity.SEVERE,
            observed_value=Decimal("1"),
            threshold=Decimal("0"),
            observed_at_utc=datetime(2026, 1, 10, tzinfo=UTC),
        )
        decision = DriftAnalyzer().analyze((finding,))
        self.assertEqual(DriftAction.QUARANTINE, decision.action)
        self.assertNotIn("promote", {item.value for item in DriftAction})


if __name__ == "__main__":
    unittest.main()
