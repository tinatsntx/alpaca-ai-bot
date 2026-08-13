"""Offline regression coverage for the external overnight learning boundary."""

from __future__ import annotations

from datetime import UTC, date, datetime
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from typing import cast

from alpaca_bot import brain_operator
from alpaca_bot.brain_operator import (
    BrainOperatorError,
    BrainOperatorSync,
    FRAMEWORK_DRAFT_SCHEMA,
    seal_operator_document,
)
from alpaca_bot.draft_approvals import list_queue
from alpaca_bot.evolution import scheduled
from alpaca_bot.evolution.domain import canonical_json
from alpaca_bot.evolution.scheduled import run_scheduled_evolution
from tests.test_evolution_real_data import _capture_session


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
NIGHTLY_AT = datetime(2026, 7, 20, 23, 0, tzinfo=UTC)
SMALL_LIMITS = {
    "nightly": {
        "generations": 1,
        "population_size": 3,
        "survivor_count": 1,
        "world_count": 2,
        "workers": 1,
    },
    "weekly": {
        "generations": 1,
        "population_size": 3,
        "survivor_count": 1,
        "world_count": 2,
        "workers": 1,
    },
}
ROUTINE_DIFF = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1,1 +1,1 @@
-old
+new
"""


def _write_canonical(path: Path, document: dict[str, object]) -> None:
    path.write_text(
        canonical_json(document) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def _sealed_draft() -> dict[str, object]:
    output = "1 passed"
    return seal_operator_document(
        {
            "schema_version": FRAMEWORK_DRAFT_SCHEMA,
            "draft_id": "overnight-framework-draft",
            "created_at_utc": "2026-08-11T01:00:00Z",
            "summary": "Stage a bounded operator repair for review.",
            "diff": ROUTINE_DIFF,
            "tests_run_transcript": [
                {
                    "command": "python -m unittest tests.test_example -v",
                    "exit_code": 0,
                    "output_sha256": hashlib.sha256(
                        output.encode("utf-8")
                    ).hexdigest(),
                    "output_tail": output,
                }
            ],
            "amendment_prep": {
                "proposed_revision": "r14",
                "predecessor_manifest_sha256": "1" * 64,
                "candidate_manifest_sha256": "2" * 64,
                "authority_changes_declared": True,
            },
            "authority": {
                "auto_apply": False,
                "auto_merge": False,
                "git_write_authority": "NONE",
                "runtime_source_authority": "NONE",
                "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
                "paper_order_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        }
    )


class OvernightBrainOperatorTests(unittest.TestCase):
    def test_wrapper_is_anchored_to_its_repository_when_started_elsewhere(self) -> None:
        wrapper = (
            REPOSITORY_ROOT / "ops" / "autonomy" / "run_brain_operator.ps1"
        ).read_text(encoding="utf-8")

        self.assertIn("$PSScriptRoot", wrapper)
        self.assertIn("Resolve-Path -LiteralPath", wrapper)
        self.assertIn("Set-Location -LiteralPath $repositoryRoot", wrapper)
        self.assertIn("Set-Location -LiteralPath $runSandbox", wrapper)
        self.assertIn("Copy-Item -LiteralPath", wrapper)
        self.assertIn("Get-FileHash -LiteralPath", wrapper)
        self.assertIn("& $python -m alpaca_bot.cli", wrapper)
        self.assertIn("brain-operator-sync", wrapper)
        self.assertIn('--allowedTools "Read,Glob,Grep,Write"', wrapper)
        self.assertNotIn("--add-dir", wrapper)
        self.assertNotIn("Bash", wrapper)
        self.assertNotIn("Edit", wrapper)
        self.assertNotIn("Set-Location $PWD", wrapper)

    def test_inventory_ignores_large_raw_payload_corpus_but_bounds_selected_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory) / "runtime"
            selected = state_root / "brain" / "lessons" / "lesson.json"
            selected.parent.mkdir(parents=True)
            selected.write_text('{"outcome":"NO_TRADE"}\n', encoding="utf-8")
            raw_root = state_root / "research" / "fixtures" / "raw_payloads"
            raw_root.mkdir(parents=True)
            for index in range(10_001):
                (raw_root / f"provider_payload_{index:05}.ndjson").touch()

            manifest = BrainOperatorSync(state_root).evidence_manifest()
            files = cast(list[dict[str, object]], manifest["files"])

            self.assertEqual(1, manifest["evidence_file_count"])
            self.assertEqual(
                "brain/lessons/lesson.json", files[0]["path"]
            )
            self.assertEqual(0, manifest["network_calls"])
            self.assertEqual(0, manifest["broker_clients_constructed"])
            self.assertEqual(0, manifest["orders_submitted"])

            allowed_root = state_root / "brain" / "lessons"
            for index in range(1, 3):
                (allowed_root / f"allowed_{index}.json").write_text(
                    "{}\n", encoding="utf-8"
                )
            before = {
                path: path.read_bytes()
                for path in sorted(allowed_root.glob("*.json"))
            }
            with patch.object(brain_operator, "MAX_EVIDENCE_FILES", 2):
                with self.assertRaisesRegex(
                    BrainOperatorError,
                    "evidence corpus exceeds its fixed file bound",
                ):
                    BrainOperatorSync(state_root).evidence_manifest()
            self.assertEqual(
                before,
                {
                    path: path.read_bytes()
                    for path in sorted(allowed_root.glob("*.json"))
                },
            )

    def test_sealed_operator_draft_is_visible_and_semantic_tamper_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "operator-draft.json"
            _write_canonical(source, _sealed_draft())
            synced = BrainOperatorSync(root / "runtime").sync(drafts=(source,))
            draft_paths = cast(list[str], synced["draft_paths"])

            self.assertEqual("SYNCED_DATA_ONLY", synced["status"])
            self.assertEqual(1, len(draft_paths))
            queue = list_queue(root / "runtime")
            self.assertEqual(1, len(queue))
            self.assertEqual("overnight-framework-draft", queue[0].draft_id)
            self.assertIsNone(queue[0].error)

            stored = Path(draft_paths[0])
            tampered = json.loads(stored.read_text(encoding="utf-8"))
            tampered["summary"] = "Semantically changed after sealing."
            raw = (canonical_json(tampered) + "\n").encode("ascii")
            recomputed_name = hashlib.sha256(raw).hexdigest()
            (stored.parent / f"{recomputed_name}.json").write_bytes(raw)

            queue = list_queue(root / "runtime")
            invalid = [entry for entry in queue if entry.error is not None]
            self.assertEqual(1, len(invalid))
            self.assertIn("content integrity differs", invalid[0].error or "")


class ScheduledEvolutionRegressionTests(unittest.TestCase):
    def test_safe_skip_and_valid_campaign_remain_distinct(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory) / "runtime"
            skipped = run_scheduled_evolution(
                state_root=state_root,
                phase="nightly",
                scheduled_for_utc=NIGHTLY_AT,
            )
            self.assertEqual("SKIPPED_SAFE", skipped["status"])
            self.assertEqual(
                "VERIFIED_REAL_FIXTURES_UNAVAILABLE", skipped["reason_code"]
            )
            self.assertEqual(
                "SEALED_MACHINE_EVIDENCE_CONFIGURED",
                skipped["adaptive_authority"],
            )
            self.assertFalse(skipped["automatic_promotion"])
            self.assertEqual(0, skipped["orders_submitted"])
            self.assertEqual(0, skipped["network_calls"])

            fixture_root = state_root / "research" / "fixtures"
            fixture_root.mkdir(parents=True)
            for day in range(1, 11):
                for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                    _capture_session(fixture_root, date(2026, 7, day), symbol)
            with patch.object(scheduled, "_CAMPAIGN_LIMITS", SMALL_LIMITS):
                completed = run_scheduled_evolution(
                    state_root=state_root,
                    phase="nightly",
                    scheduled_for_utc=NIGHTLY_AT,
                )

            self.assertEqual("CAMPAIGN_COMPLETED", completed["status"])
            self.assertEqual(
                "NIGHTLY_EVOLUTION_COMPLETED", completed["reason_code"]
            )
            self.assertEqual("FORBIDDEN_NIGHTLY", completed["holdout_access_state"])
            self.assertFalse(completed["holdout_access"])
            self.assertEqual(0, completed["orders_submitted"])
            self.assertEqual(0, completed["network_calls"])


if __name__ == "__main__":
    unittest.main()
