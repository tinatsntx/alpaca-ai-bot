from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.runtime_path_audit import audit_runtime_paths, repair_runtime_paths


UTC = timezone.utc


class RuntimePathAuditTests(unittest.TestCase):
    def test_report_only_detects_equal_nested_and_store_residue(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            outer = root / "autonomy"
            inner = outer / "autonomy"
            inner.mkdir(parents=True)
            (outer / "state.json").write_text("same", encoding="utf-8")
            (inner / "state.json").write_text("same", encoding="utf-8")
            (root / "core.db").write_bytes(b"same-store")
            (root / "core.sqlite3").write_bytes(b"same-store")

            report = audit_runtime_paths(root)

            self.assertEqual("REPORT_ONLY", report["mode"])
            self.assertEqual(2, report["finding_count"])
            self.assertEqual(
                {
                    "NESTED_DUPLICATE_STATE_DIRECTORY",
                    "SIBLING_DUPLICATE_STORE",
                },
                {item["kind"] for item in report["findings"]},
            )
            self.assertTrue(all(item["content_equal"] for item in report["findings"]))
            self.assertTrue(inner.exists())
            self.assertTrue((root / "core.db").exists())

    def test_repair_requires_literal_backup_acknowledgment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "core.db").write_bytes(b"same")
            (root / "core.sqlite3").write_bytes(b"same")

            with self.assertRaisesRegex(ValueError, "acknowledge"):
                repair_runtime_paths(
                    root,
                    acknowledge_manual_backup_taken=False,
                )

    def test_differing_copies_require_exact_keep_choice(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            legacy = root / "core.db"
            current = root / "core.sqlite3"
            legacy.write_bytes(b"legacy")
            current.write_bytes(b"current")

            with self.assertRaisesRegex(ValueError, "differing copies"):
                repair_runtime_paths(
                    root,
                    acknowledge_manual_backup_taken=True,
                )
            with self.assertRaisesRegex(ValueError, "exactly match"):
                repair_runtime_paths(
                    root,
                    acknowledge_manual_backup_taken=True,
                    keep=(root / "unknown.db",),
                )

    def test_equal_store_repair_moves_legacy_copy_to_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            legacy = root / "core.db"
            current = root / "core.sqlite3"
            legacy.write_bytes(b"same")
            current.write_bytes(b"same")

            report = repair_runtime_paths(
                root,
                acknowledge_manual_backup_taken=True,
                now_utc=datetime(2026, 7, 27, 15, tzinfo=UTC),
            )

            self.assertFalse(legacy.exists())
            self.assertTrue(current.exists())
            action = report["repair_actions"][0]
            quarantined = Path(action["quarantined_to_path"])
            self.assertTrue(quarantined.exists())
            self.assertEqual(b"same", quarantined.read_bytes())
            self.assertEqual(0, report["deletions_performed"])

    def test_explicit_keep_can_select_legacy_store(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            legacy = root / "core.db"
            current = root / "core.sqlite3"
            legacy.write_bytes(b"legacy")
            current.write_bytes(b"current")

            report = repair_runtime_paths(
                root,
                acknowledge_manual_backup_taken=True,
                keep=(legacy,),
                now_utc=datetime(2026, 7, 27, 15, 1, tzinfo=UTC),
            )

            self.assertTrue(legacy.exists())
            self.assertFalse(current.exists())
            self.assertEqual(
                str(legacy.resolve()),
                report["repair_actions"][0]["kept_final_path"],
            )

    def test_explicit_keep_inner_promotes_it_to_canonical_outer_path(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            outer = root / "autonomy"
            inner = outer / "autonomy"
            inner.mkdir(parents=True)
            (outer / "state.json").write_text("outer", encoding="utf-8")
            (inner / "state.json").write_text("inner", encoding="utf-8")

            report = repair_runtime_paths(
                root,
                acknowledge_manual_backup_taken=True,
                keep=(inner,),
                now_utc=datetime(2026, 7, 27, 15, 2, tzinfo=UTC),
            )

            self.assertEqual(
                "inner", (root / "autonomy" / "state.json").read_text(encoding="utf-8")
            )
            self.assertFalse((root / "autonomy" / "autonomy").exists())
            quarantined = Path(report["repair_actions"][0]["quarantined_to_path"])
            self.assertEqual(
                "outer", (quarantined / "state.json").read_text(encoding="utf-8")
            )

    def test_alias_spelling_divergence_is_report_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            selected = base / "SHORT~1"
            canonical = base / "long-name"
            selected.mkdir()
            canonical.mkdir()
            (selected / "state.json").write_text("same", encoding="utf-8")
            (canonical / "state.json").write_text("same", encoding="utf-8")

            with patch(
                "tools.runtime_path_audit.canonical_path",
                return_value=canonical,
            ):
                report = audit_runtime_paths(selected)

        finding = report["findings"][0]
        self.assertEqual("PATH_SPELLING_DIVERGENCE", finding["kind"])
        self.assertFalse(finding["repairable"])

    def test_equivalent_alias_spelling_is_not_reported(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            selected = base / "RUNNER~1"
            canonical = base / "runneradmin"
            selected.mkdir()
            canonical.mkdir()

            with (
                patch(
                    "tools.runtime_path_audit.canonical_path",
                    return_value=canonical,
                ),
                patch(
                    "tools.runtime_path_audit.paths_equivalent",
                    return_value=True,
                ),
            ):
                report = audit_runtime_paths(selected)

        self.assertEqual(0, report["finding_count"])
        self.assertEqual([], report["findings"])


if __name__ == "__main__":
    unittest.main()
