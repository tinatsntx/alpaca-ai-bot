from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from alpaca_bot.autonomy_ladder import canonical_json, canonical_sha256
from alpaca_bot.autonomy_progression import load_autonomy_progression
from alpaca_bot.ladder_evidence import evaluate_and_record


UTC = timezone.utc
NOW = datetime(2026, 7, 27, 16, 0, tzinfo=UTC)
FIXTURES = Path(__file__).parent / "fixtures" / "ladder_evidence" / "complete_clean"


def _rewrite_transition_receipt(
    path: Path, *, field: str, value: object
) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    transition = document["transition_receipt"]
    transition[field] = value
    transition["receipt_sha256"] = canonical_sha256(
        {
            key: item
            for key, item in transition.items()
            if key != "receipt_sha256"
        }
    )
    encoded = canonical_json(document).encode("utf-8") + b"\n"
    replacement = path.with_name(f"{hashlib.sha256(encoded).hexdigest()}.json")
    path.unlink()
    replacement.write_bytes(encoded)
    return replacement


def _directory_link_or_skip(
    test: unittest.TestCase,
    link: Path,
    target: Path,
) -> None:
    try:
        os.symlink(target, link, target_is_directory=True)
        return
    except OSError as symlink_error:
        if os.name != "nt":
            test.skipTest(f"symlink creation is unavailable on this host: {symlink_error}")
    result = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", os.fspath(link), os.fspath(target)],
        capture_output=True,
        check=False,
        text=True,
    )
    if result.returncode != 0:
        test.skipTest("directory links are unavailable on this host")


class AutonomyProgressionTests(unittest.TestCase):
    def test_missing_receipt_is_explicitly_unverified_and_locked(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            projection = load_autonomy_progression(Path(temporary), now_utc=NOW)

        self.assertEqual("UNVERIFIED", projection["verification_status"])
        self.assertEqual("AUTONOMY_PROGRESSION_NOT_RECORDED", projection["reason_code"])
        self.assertEqual("UNVERIFIED", projection["current_stage"])
        self.assertIsNone(projection["next_stage"])
        self.assertEqual("NOT_IMPLEMENTED", projection["enrollment_state"])
        self.assertEqual("DISABLED", projection["live_unlock_status"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", projection["runtime"]["live_money"])
        self.assertFalse(projection["runtime"]["runtime_activation_authorized"])
        self.assertFalse(projection["runtime"]["order_submission_authorized"])

    def test_verified_receipt_projects_only_ladder_safe_fields(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence_root = root / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            result = evaluate_and_record(
                evidence_root,
                receipts_root=root / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            projection = load_autonomy_progression(root, now_utc=NOW)

        self.assertEqual("VERIFIED", projection["verification_status"])
        self.assertEqual("LADDER_RECEIPT_VERIFIED", projection["reason_code"])
        self.assertEqual(result.transition.to_stage.value, projection["current_stage"])
        self.assertEqual(result.transition.from_stage.value, projection["previous_stage"])
        self.assertEqual(result.transition.decision.value, projection["decision"])
        if result.transition.decision.value == "PROMOTED":
            self.assertEqual([], projection["decision_blockers"])
        self.assertEqual(0, projection["evidence_age_seconds"])
        self.assertEqual(12, len(str(projection["receipt_hash_prefix"])))
        criteria = projection["criteria"]
        self.assertEqual(
            len(result.transition.criterion_results), criteria["total_count"]
        )
        self.assertEqual(
            criteria["total_count"],
            criteria["passed_count"] + criteria["failed_count"],
        )
        self.assertEqual("NO_TRADE", projection["rollback_target"])
        self.assertTrue(projection["runtime"]["paper_only"])
        self.assertFalse(projection["runtime"]["live_route_authorized"])
        self.assertNotIn("evidence_sha256", projection)
        self.assertNotIn("broker_order_id", str(projection).lower())

    def test_tampered_receipt_fails_closed_without_stage_inference(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = root / "autonomy" / "ladder_receipts" / "bad.json"
            receipt.parent.mkdir(parents=True)
            receipt.write_text("{}", encoding="utf-8")
            projection = load_autonomy_progression(root, now_utc=NOW)

        self.assertEqual("UNVERIFIED", projection["verification_status"])
        self.assertEqual("AUTONOMY_PROGRESSION_RECEIPT_INVALID", projection["reason_code"])
        self.assertEqual("UNVERIFIED", projection["current_stage"])

    def test_malformed_enum_fails_closed_instead_of_raising(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence_root = root / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            result = evaluate_and_record(
                evidence_root,
                receipts_root=root / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            assert result.persisted_path is not None
            _rewrite_transition_receipt(
                result.persisted_path,
                field="to_stage",
                value="NOT_A_LADDER_STAGE",
            )
            projection = load_autonomy_progression(root, now_utc=NOW)

        self.assertEqual("UNVERIFIED", projection["verification_status"])
        self.assertEqual("AUTONOMY_PROGRESSION_RECEIPT_INVALID", projection["reason_code"])
        self.assertEqual("UNVERIFIED", projection["current_stage"])
        self.assertFalse(projection["runtime"]["order_submission_authorized"])

    def test_noncanonical_policy_or_unverified_chain_is_locked(self) -> None:
        for field, value in (
            ("policy_sha256", "1" * 64),
            ("chain_continuity_verified", False),
        ):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                evidence_root = root / "autonomy" / "session_evidence"
                shutil.copytree(FIXTURES, evidence_root)
                result = evaluate_and_record(
                    evidence_root,
                    receipts_root=root / "autonomy" / "ladder_receipts",
                    now_utc=NOW,
                )
                assert result.persisted_path is not None
                _rewrite_transition_receipt(
                    result.persisted_path,
                    field=field,
                    value=value,
                )
                projection = load_autonomy_progression(root, now_utc=NOW)

            self.assertEqual("UNVERIFIED", projection["verification_status"])
            self.assertEqual(
                "AUTONOMY_PROGRESSION_RECEIPT_INVALID",
                projection["reason_code"],
            )
            self.assertEqual("UNVERIFIED", projection["current_stage"])
            self.assertFalse(projection["runtime"]["runtime_activation_authorized"])

    def test_stale_and_future_receipts_are_locked(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence_root = root / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            evaluate_and_record(
                evidence_root,
                receipts_root=root / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            stale = load_autonomy_progression(
                root, now_utc=datetime(2026, 7, 29, 16, 1, tzinfo=UTC)
            )
            future = load_autonomy_progression(
                root, now_utc=datetime(2026, 7, 27, 15, 54, tzinfo=UTC)
            )

        self.assertEqual("AUTONOMY_PROGRESSION_RECEIPT_STALE", stale["reason_code"])
        self.assertEqual(
            "AUTONOMY_PROGRESSION_RECEIPT_FUTURE_DATED", future["reason_code"]
        )
        self.assertEqual("UNVERIFIED", stale["current_stage"])
        self.assertEqual("UNVERIFIED", future["current_stage"])

    def test_linked_autonomy_parent_cannot_project_external_receipts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "runtime"
            root.mkdir()
            outside = Path(temporary) / "outside"
            evidence_root = outside / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            evaluate_and_record(
                evidence_root,
                receipts_root=outside / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            _directory_link_or_skip(self, root / "autonomy", outside / "autonomy")
            projection = load_autonomy_progression(root, now_utc=NOW)

        self.assertEqual("UNVERIFIED", projection["verification_status"])
        self.assertEqual(
            "AUTONOMY_PROGRESSION_RECEIPT_INVALID", projection["reason_code"]
        )
        self.assertEqual("UNVERIFIED", projection["current_stage"])

    def test_linked_state_root_ancestor_cannot_project_external_receipts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            outside = base / "outside"
            target_root = outside / "runtime"
            evidence_root = target_root / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            evaluate_and_record(
                evidence_root,
                receipts_root=target_root / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            linked_parent = base / "linked-parent"
            _directory_link_or_skip(self, linked_parent, outside)

            projection = load_autonomy_progression(
                linked_parent / "runtime", now_utc=NOW
            )

        self.assertEqual("UNVERIFIED", projection["verification_status"])
        self.assertEqual(
            "AUTONOMY_PROGRESSION_ROOT_UNAVAILABLE", projection["reason_code"]
        )
        self.assertEqual("UNVERIFIED", projection["current_stage"])


if __name__ == "__main__":
    unittest.main()
