from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.domain import OrderSide, TradeCandidate, canonical_json
from alpaca_bot.learning import MetaAction
from alpaca_bot.meta_trainer import (
    BoundedMetaLabeler,
    FIXED_RANDOM_SEED,
    LeakageRejected,
    MAX_ITERATIONS,
    MetaObservation,
    MetaTrainerConfig,
    ObservationRejected,
    TrainingBudgetExceeded,
    load_observations_jsonl,
    train_meta_labeler,
)


UTC = timezone.utc
BASE = datetime(2025, 1, 2, 15, 0, tzinfo=UTC)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def observations(count: int = 90) -> tuple[MetaObservation, ...]:
    result: list[MetaObservation] = []
    for index in range(count):
        decided = BASE + timedelta(days=index)
        label = int(index % 4 in (2, 3))
        signal = Decimal("1.0") if label else Decimal("-1.0")
        signal += Decimal(index % 3) / Decimal("10")
        result.append(
            MetaObservation(
                observation_id=f"obs_{index:04d}",
                candidate_id=f"candidate_{index:04d}",
                symbol="SPY" if index % 2 == 0 else "QQQ",
                regime="trend" if index % 3 else "range",
                features_available_at_utc=decided - timedelta(minutes=1),
                decided_at_utc=decided,
                outcome_matures_at_utc=decided + timedelta(minutes=30),
                outcome_finalized_at_utc=decided + timedelta(minutes=40),
                features=(
                    ("signal", signal),
                    (
                        "volatility",
                        Decimal("0.01") + Decimal(index % 5) / Decimal("1000"),
                    ),
                ),
                label=label,
                net_return=Decimal("0.008") if label else Decimal("-0.006"),
                feature_source="immutable_market_data_predecision",
                outcome_source="immutable_market_data_mature_outcome",
                market_data_sha256=digest(f"market-{index}"),
            )
        )
    return tuple(result)


def config(**changes: object) -> MetaTrainerConfig:
    values: dict[str, object] = {
        "cycle_id": "cycle_2025_01",
        "feature_schema": ("signal", "volatility"),
        "iterations": 80,
        "calibration_iterations": 40,
    }
    values.update(changes)
    return MetaTrainerConfig(**values)  # type: ignore[arg-type]


def candidate() -> TradeCandidate:
    return TradeCandidate(
        stable_id="candidate_live_1",
        strategy_id="opening_range",
        strategy_version="v1",
        symbol="SPY",
        side=OrderSide.BUY,
        observed_at_utc=BASE,
        available_at_utc=BASE,
        run_id="run_1",
        correlation_id="correlation_1",
        feature_snapshot_id="features_1",
        label_horizon=timedelta(minutes=30),
        base_notional=Decimal("100"),
        model_id="parent_1",
    )


class MetaObservationTests(unittest.TestCase):
    def test_rejects_future_features_fill_labels_and_nonfinite_values(self) -> None:
        row = observations(3)[0]
        with self.assertRaises(LeakageRejected):
            replace(
                row, features_available_at_utc=row.decided_at_utc + timedelta(seconds=1)
            )
        with self.assertRaises(LeakageRejected):
            replace(row, outcome_source="alpaca_paper_fill")
        with self.assertRaises(ObservationRejected):
            replace(
                row, features=(("signal", Decimal("NaN")), ("volatility", Decimal("1")))
            )

    def test_loader_requires_exact_canonical_json_and_duplicate_free_keys(self) -> None:
        row = observations(3)[0]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rows.jsonl"
            path.write_text(canonical_json(row.to_dict()) + "\n", encoding="utf-8")
            self.assertEqual((row,), load_observations_jsonl(path))
            path.write_text(
                json.dumps(row.to_dict(), default=str, indent=2) + "\n",
                encoding="utf-8",
            )
            with self.assertRaises(ObservationRejected):
                load_observations_jsonl(path)
            path.write_text(
                '{"observation_id":"a","observation_id":"b"}\n', encoding="utf-8"
            )
            with self.assertRaises(ObservationRejected):
                load_observations_jsonl(path)


class MetaTrainerTests(unittest.TestCase):
    def _train(
        self,
        rows: tuple[MetaObservation, ...] | None = None,
        *,
        trainer_config: MetaTrainerConfig | None = None,
        directory: str | None = None,
    ):
        target = Path(directory) if directory else Path(self.temp.name)
        return train_meta_labeler(
            rows or observations(),
            config=trainer_config or config(),
            as_of_utc=datetime(2026, 1, 1, tzinfo=UTC),
            output_dir=target / "artifacts",
            attempt_ledger_path=target / "attempts.jsonl",
        )

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_deterministic_fit_report_and_content_hashes(self) -> None:
        first_dir = Path(self.temp.name) / "first"
        second_dir = Path(self.temp.name) / "second"
        first = self._train(directory=str(first_dir))
        second = self._train(directory=str(second_dir))
        self.assertEqual(first.artifact_sha256, second.artifact_sha256)
        self.assertEqual(first.report_sha256, second.report_sha256)
        self.assertEqual(
            first.artifact_path.read_bytes(), second.artifact_path.read_bytes()
        )
        self.assertEqual(
            first.report_path.read_bytes(), second.report_path.read_bytes()
        )
        self.assertEqual(
            first.artifact_sha256,
            hashlib.sha256(first.artifact_path.read_bytes()).hexdigest(),
        )
        loaded = BoundedMetaLabeler.from_artifact(first.artifact_path)
        features = {"signal": "1", "volatility": "0.012"}
        self.assertEqual(
            first.model.predict_probability(features),
            loaded.predict_probability(features),
        )

    def test_normalization_is_learned_from_train_only_and_test_is_sealed(self) -> None:
        original = observations()
        mutated = list(original)
        # The final observation is unambiguously in the sealed test tail.
        mutated[-1] = replace(
            mutated[-1],
            features=(("signal", Decimal("5000")), ("volatility", Decimal("7000"))),
        )
        with tempfile.TemporaryDirectory() as other:
            first = self._train(rows=original)
            second = self._train(rows=tuple(mutated), directory=other)
        self.assertEqual(first.model.means, second.model.means)
        self.assertEqual(first.model.scales, second.model.scales)
        self.assertEqual(
            first.report["selected_trial_id"], second.report["selected_trial_id"]
        )
        self.assertFalse(first.report["sealed_test_used_for_selection"])
        split = first.report["split"]
        self.assertLess(max(split["train_ids"]), min(split["validation_ids"]))
        self.assertLess(max(split["validation_ids"]), min(split["test_ids"]))

    def test_attempt_is_durable_before_metrics_and_failures_are_recorded(self) -> None:
        from alpaca_bot import meta_trainer

        real_fit = meta_trainer._fit_logistic
        calls = 0

        def fail_once(*args, **kwargs):
            nonlocal calls
            calls += 1
            ledger = Path(self.temp.name) / "attempts.jsonl"
            events = [
                json.loads(line)
                for line in ledger.read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual("attempt_registered", events[-1]["event_type"])
            self.assertFalse(events[-1]["metrics_viewed"])
            if calls == 1:
                raise ArithmeticError("synthetic bounded failure")
            return real_fit(*args, **kwargs)

        with patch("alpaca_bot.meta_trainer._fit_logistic", side_effect=fail_once):
            self._train()
        events = [
            json.loads(line)
            for line in (Path(self.temp.name) / "attempts.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        self.assertEqual(8, len(events))
        self.assertEqual("attempt_registered", events[0]["event_type"])
        self.assertEqual("failed", events[1]["status"])
        self.assertEqual({}, events[1]["metrics"])
        for index in range(0, len(events), 2):
            self.assertEqual("attempt_registered", events[index]["event_type"])
            self.assertEqual("attempt_result", events[index + 1]["event_type"])

    def test_report_has_model_and_baseline_metrics_by_split_symbol_and_regime(
        self,
    ) -> None:
        result = self._train()
        self.assertTrue(result.evidence.eligible)
        for split in ("train", "validation", "test"):
            metrics = result.report["metrics"][split]
            baseline = result.report["baseline"]["metrics"][split]
            self.assertGreater(metrics["overall"]["count"], 0)
            self.assertIn("SPY", metrics["by_symbol"])
            self.assertIn("trend", metrics["by_regime"])
            self.assertIsInstance(baseline["overall"]["log_loss"], float)
        self.assertIn("utility", result.report["metrics"]["test"]["overall"])

    def test_insufficient_evidence_and_uncertainty_abstain(self) -> None:
        result = self._train(rows=observations(30))
        self.assertFalse(result.evidence.eligible)
        decision = result.model.decide(
            candidate(), {"signal": "0", "volatility": "0.012"}
        )
        self.assertEqual(MetaAction.ABSTAIN, decision.action)
        self.assertEqual(Decimal("1"), decision.participation_factor)

    def test_decisions_preserve_candidate_identity_direction_and_never_increase(
        self,
    ) -> None:
        model = BoundedMetaLabeler(
            artifact_id="meta_test",
            feature_schema=("x",),
            means=(0.0,),
            scales=(1.0,),
            weights=(1.0,),
            bias=0.0,
            calibration_slope=1.0,
            calibration_intercept=0.0,
            evidence_eligible=True,
            max_standard_score=20.0,
        )
        seen: set[MetaAction] = set()
        for value in (-4, -1.5, -0.8, -0.3, 0, 0.3, 2):
            decision = model.decide(candidate(), {"x": value})
            seen.add(decision.action)
            self.assertEqual(candidate().stable_id, decision.candidate_id)
            self.assertEqual(candidate().side, decision.side)
            self.assertLessEqual(decision.participation_factor, Decimal("1"))
            self.assertIn(
                decision.participation_factor,
                {
                    Decimal("0"),
                    Decimal("0.25"),
                    Decimal("0.50"),
                    Decimal("0.75"),
                    Decimal("1"),
                },
            )
        self.assertEqual(set(MetaAction), seen)
        stale = model.decide(candidate(), {"x": 2}, evidence_current=False)
        self.assertEqual(MetaAction.ABSTAIN, stale.action)

    def test_budget_and_as_of_gates_fail_before_training(self) -> None:
        with self.assertRaises(TrainingBudgetExceeded):
            config(iterations=MAX_ITERATIONS + 1)
        with self.assertRaises(TrainingBudgetExceeded):
            config(random_seed=FIXED_RANDOM_SEED + 1)
        rows = observations()
        with self.assertRaises(LeakageRejected):
            train_meta_labeler(
                rows,
                config=config(),
                as_of_utc=BASE,
                output_dir=Path(self.temp.name) / "artifacts",
                attempt_ledger_path=Path(self.temp.name) / "attempts.jsonl",
            )
        self.assertFalse((Path(self.temp.name) / "attempts.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
