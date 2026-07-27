from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.strategy_evaluation import V2_EVALUATION_ARM_ID
from alpaca_bot.strategy_v2_research import (
    EVIDENCE_CLASSIFICATION,
    REQUIRED_COST_SCENARIOS,
    V2WalkForwardFold,
    run_synthetic_v2_walk_forward,
)


UTC = timezone.utc
ROOT = Path(__file__).resolve().parents[1]
SOURCE_FIXTURE = ROOT / "tests" / "fixtures" / "replay_session.json"
PREREGISTRATION = (
    ROOT
    / "docs"
    / "preregistrations"
    / "STRATEGY_V2_PREREG_2026-07-27.md"
)


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def dated_fixture(root: Path, session_date: str, suffix: str) -> Path:
    document = json.loads(SOURCE_FIXTURE.read_text(encoding="utf-8"))
    original_date = str(document["session"]["date"])
    replaced = json.loads(
        json.dumps(document).replace(original_date, session_date)
    )
    replaced["run_id"] = f"run_v2_walk_{suffix}"
    replaced["correlation_id"] = f"corr_v2_walk_{suffix}"
    path = root / f"v2-{suffix}.json"
    path.write_text(
        json.dumps(replaced, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return path


class StrategyV2ResearchHarnessTests(unittest.TestCase):
    def test_full_synthetic_walk_forward_registers_before_standard_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            sessions = (
                load_replay_fixture(dated_fixture(root, "2026-07-20", "fold1")),
                load_replay_fixture(dated_fixture(root, "2026-07-21", "fold2")),
                load_replay_fixture(dated_fixture(root, "2026-07-22", "fold3")),
            )
            folds = (
                V2WalkForwardFold(
                    "fold_1",
                    (utc("2026-07-01T13:30:00Z"), utc("2026-07-17T20:00:00Z")),
                    (utc("2026-07-20T13:00:00Z"), utc("2026-07-20T21:00:00Z")),
                    (sessions[0],),
                ),
                V2WalkForwardFold(
                    "fold_2",
                    (utc("2026-07-01T13:30:00Z"), utc("2026-07-20T21:00:00Z")),
                    (utc("2026-07-21T13:00:00Z"), utc("2026-07-21T21:00:00Z")),
                    (sessions[1],),
                ),
                V2WalkForwardFold(
                    "fold_3",
                    (utc("2026-07-01T13:30:00Z"), utc("2026-07-21T21:00:00Z")),
                    (utc("2026-07-22T13:00:00Z"), utc("2026-07-22T21:00:00Z")),
                    (sessions[2],),
                ),
            )
            ledger = root / "v2-trial-ledger.jsonl"
            observed_ledger_states: list[tuple[str, ...]] = []

            import alpaca_bot.strategy_v2_research as research

            real_builder = research.build_evaluation_bundle

            def observing_builder(loaded_sessions):
                observed_ledger_states.append(
                    tuple(
                        json.loads(line)["event_type"]
                        for line in ledger.read_text(encoding="utf-8").splitlines()
                    )
                )
                return real_builder(loaded_sessions)

            fixed_now = utc("2026-07-27T18:00:00Z")
            with patch.object(
                research,
                "build_evaluation_bundle",
                side_effect=observing_builder,
            ):
                report = run_synthetic_v2_walk_forward(
                    folds,
                    sealed_test_window=(
                        utc("2026-07-23T13:00:00Z"),
                        utc("2026-07-23T21:00:00Z"),
                    ),
                    preregistration_path=PREREGISTRATION,
                    ledger_path=ledger,
                    now=lambda: fixed_now,
                )

            self.assertEqual(
                [("trial_registered",)],
                observed_ledger_states,
            )
            records = tuple(
                json.loads(line)
                for line in ledger.read_text(encoding="utf-8").splitlines()
            )
            self.assertEqual(
                ("trial_registered", "trial_result"),
                tuple(record["event_type"] for record in records),
            )
            preregistration_sha256 = hashlib.sha256(
                PREREGISTRATION.read_bytes()
            ).hexdigest()
            self.assertEqual(
                preregistration_sha256,
                records[0]["hyperparameters"]["preregistration_sha256"],
            )
            self.assertFalse(records[0]["metrics_viewed"])
            self.assertEqual(
                EVIDENCE_CLASSIFICATION,
                records[1]["metrics"]["evidence_classification"],
            )
            self.assertEqual("NO_EDGE_CLAIM", records[1]["metrics"]["edge_claim"])
            self.assertEqual(9, len(report.fold_results))
            self.assertTrue(
                all(
                    result.evidence_classification == EVIDENCE_CLASSIFICATION
                    and result.edge_claim == "NO_EDGE_CLAIM"
                    and result.execution_authority
                    == "RESEARCH_ONLY_NO_ORDER_AUTHORITY"
                    for result in report.fold_results
                )
            )
            self.assertEqual(
                set(REQUIRED_COST_SCENARIOS),
                {result.scenario_id for result in report.fold_results},
            )
            self.assertIn(
                "synthetic_mechanics_only_no_strategy_result",
                report.bundle.limitations,
            )
            v2_cells = tuple(
                item
                for item in report.bundle.arm_evaluations
                if item.evaluation_arm_id == V2_EVALUATION_ARM_ID
            )
            self.assertEqual(4, len(v2_cells))
            self.assertTrue(
                set(REQUIRED_COST_SCENARIOS).issubset(
                    {item.scenario_id for item in v2_cells}
                )
            )
            self.assertEqual("NO_EDGE_CLAIM", report.bundle.edge_status)
            self.assertEqual(0, report.bundle.broker_clients_constructed)
            self.assertEqual(0, report.bundle.order_intents_created)
            self.assertEqual(0, report.bundle.submissions)


if __name__ == "__main__":
    unittest.main()
