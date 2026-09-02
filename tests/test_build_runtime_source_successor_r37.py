from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r37 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR37Tests(unittest.TestCase):
    def test_repository_successor_seals_r36_and_checkout_stable_operator_lock(
        self,
    ) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-02T09:00:00Z",
            reason="Owner-authorized checkout-stable cloud-operator lock policy.",
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R36_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            builder.R36_LENGTH,
            (ROOT / builder.R36_PATH).stat().st_size,
        )
        self.assertEqual(  # type: ignore[index]
            builder.R36_BYTE_SHA256, predecessor["manifest_byte_sha256"]  # type: ignore[index]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R36_CONTENT_SHA256, predecessor["content_sha256"]  # type: ignore[index]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn(builder.R36_PATH, paths)
        self.assertIn(".gitattributes", paths)
        self.assertIn("requirements-cloud-operator.lock", paths)
        self.assertIn("ops/cloud_operator/run_once.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r37.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r37.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn(
            "ops/autonomy/windows-release-source-manifest.json", paths
        )
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["cloud_operator_lock_checkout_stable"]  # type: ignore[index]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],  # type: ignore[index]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R36_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R36_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r36"):
                builder._load_r36(root)

    def test_guard_rejects_bound_text_without_explicit_checkout_eol(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / ".gitattributes").write_bytes(b"*.py text eol=lf\n")
            with self.assertRaisesRegex(
                builder.SuccessorBuildError,
                "requirements-cloud-operator.lock.*checkout-stable",
            ):
                builder.validate_checkout_stable_eol_policy(
                    root,
                    (("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),),
                )

    def test_guard_rejects_text_bound_file_without_eol_rule(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / ".gitattributes").write_bytes(
                b"requirements-cloud-operator.lock text eol=lf\n"
            )
            with self.assertRaisesRegex(
                builder.SuccessorBuildError,
                "unclassified.txt.*checkout-stable",
            ):
                builder.validate_checkout_stable_eol_policy(
                    root,
                    (
                        ("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),
                        ("unclassified.txt", "TEST"),
                    ),
                )

    def test_guard_rejects_non_lf_operator_lock_rule(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / ".gitattributes").write_bytes(
                b"requirements-cloud-operator.lock text eol=crlf\n"
            )
            with self.assertRaisesRegex(
                builder.SuccessorBuildError,
                "requirements-cloud-operator.lock.*eol=lf",
            ):
                builder.validate_checkout_stable_eol_policy(
                    root,
                    (("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),),
                )

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R37 not sealed")
    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        raw = (ROOT / builder.OUTPUT_PATH).read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)


if __name__ == "__main__":
    unittest.main()
