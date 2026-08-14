"""Behavioral coverage for bounded ladder-evidence filesystem handling."""

from __future__ import annotations

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.ladder_evidence import (
    LadderEvidenceError,
    _bounded_tree_files,
    _receipt_envelopes,
    _require_contained_path,
    load_prior_receipt,
    load_session_artifacts,
)


class LadderEvidenceFilesystemBoundsTests(unittest.TestCase):
    def test_directory_enumeration_failure_is_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with patch(
                "alpaca_bot.ladder_evidence.os.scandir",
                side_effect=PermissionError("denied"),
            ):
                with self.assertRaisesRegex(
                    LadderEvidenceError,
                    "receipt directory enumeration failed",
                ):
                    _bounded_tree_files(
                        root,
                        max_entries=1,
                        bound_name="too many entries",
                        link_name="receipt",
                    )

    def test_path_outside_trusted_root_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            trusted = base / "trusted"
            outside = base / "outside.json"
            trusted.mkdir()
            outside.write_text("{}", encoding="utf-8")

            with self.assertRaisesRegex(
                LadderEvidenceError,
                "escapes its trusted root",
            ):
                _require_contained_path(outside, trusted, "receipt")

    def test_receipt_count_bound_is_enforced_before_parsing(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            for raw in (b"not-json-a", b"not-json-b"):
                digest = hashlib.sha256(raw).hexdigest()
                (receipts / f"{digest}.json").write_bytes(raw)

            with patch("alpaca_bot.ladder_evidence.MAX_EVALUATION_RECEIPTS", 1):
                with self.assertRaisesRegex(
                    LadderEvidenceError,
                    "fixed receipt-count bound",
                ):
                    _receipt_envelopes(receipts)

    def test_non_json_receipt_inventory_entry_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            (receipts / "operator-note.txt").write_text(
                "not an evaluation receipt",
                encoding="utf-8",
            )

            self.assertIsNone(load_prior_receipt(receipts))

    def test_non_content_addressed_receipt_name_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            (receipts / "not-a-digest.json").write_text("{}", encoding="utf-8")

            with self.assertRaisesRegex(
                LadderEvidenceError,
                "filename is not content-addressed",
            ):
                _receipt_envelopes(receipts)

    def test_receipts_root_must_be_a_directory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary) / "receipts.json"
            receipts.write_text("{}", encoding="utf-8")

            with self.assertRaisesRegex(
                LadderEvidenceError,
                "receipts root must be a directory",
            ):
                _receipt_envelopes(receipts)

    def test_receipt_schema_is_checked_after_content_hash(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            raw = b"{}"
            digest = hashlib.sha256(raw).hexdigest()
            (receipts / f"{digest}.json").write_bytes(raw)

            with self.assertRaisesRegex(
                LadderEvidenceError,
                "schema version mismatch",
            ):
                _receipt_envelopes(receipts)

    def test_malformed_receipt_json_is_rejected_before_schema_parsing(self) -> None:
        malformed_documents = (
            (b'{"duplicate":1,"duplicate":2}', "not strict JSON"),
            (b"[]", "must be a JSON object"),
            (b'{"value":NaN}', "not strict JSON"),
        )
        for raw, expected in malformed_documents:
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as temporary:
                receipts = Path(temporary)
                digest = hashlib.sha256(raw).hexdigest()
                (receipts / f"{digest}.json").write_bytes(raw)

                with self.assertRaisesRegex(LadderEvidenceError, expected):
                    _receipt_envelopes(receipts)

    def test_session_inventory_ignores_non_session_json_locations(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ignored = (
                root / "operator-note.txt",
                root / "nightly_inbox" / "junk.json",
                root / "swing_execution" / "junk.json",
            )
            for path in ignored:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("not session evidence", encoding="utf-8")

            self.assertEqual((), load_session_artifacts(root))

    def test_session_evidence_root_must_be_a_directory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "evidence.json"
            root.write_text("{}", encoding="utf-8")

            with self.assertRaisesRegex(
                LadderEvidenceError,
                "evidence root must be a directory",
            ):
                load_session_artifacts(root)


if __name__ == "__main__":
    unittest.main()
