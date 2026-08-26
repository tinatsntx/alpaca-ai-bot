from __future__ import annotations

import json
import unittest
from pathlib import Path
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class LegacySourceBindingRuntimeCoverageTests(unittest.TestCase):
    """Exercise immutable r23 topology over authenticated r22 bytes."""

    def test_current_verifier_accepts_exact_immutable_r23_dag(self) -> None:
        verified_files: list[tuple[str, int, str, str]] = []

        def record_bound_file(
            _repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            if not isinstance(expected_length, int) or not isinstance(
                expected_sha256, str
            ):
                self.fail(f"{label} supplied an invalid bound-file identity")
            verified_files.append((relative, expected_length, expected_sha256, label))

        document = json.loads(
            (
                REPOSITORY_ROOT / autonomy_runtime.R23_SOURCE_BINDING_AMENDMENT_MANIFEST
            ).read_text(encoding="utf-8")
        )
        previous = autonomy_runtime.SourceBindingAmendment(
            content_sha256=(
                autonomy_runtime.PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
            ),
            manifest_byte_sha256=(
                autonomy_runtime.PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
            ),
            replacements={
                key: {
                    "prior_length_bytes": 1,
                    "prior_sha256": "0" * 64,
                }
                for key in autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
            },
            path=(
                REPOSITORY_ROOT / autonomy_runtime.R22_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        with (
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=record_bound_file,
            ),
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value=document["dynamic_capture_r7_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_r22_source_binding_amendment",
                return_value=previous,
            ),
        ):
            binding = autonomy_runtime._load_r23_source_binding_amendment(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R23_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.PINNED_R23_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            binding.manifest_byte_sha256,
        )
        self.assertEqual(
            autonomy_runtime.R23_SOURCE_BINDING_AMENDMENT_MANIFEST,
            binding.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )
        self.assertIn(
            (
                "alpaca_bot/meta_dataset.py",
                29_059,
                "8922fccb222394601491f0671738b7a58a90815b2366ca507a2e74dc9eb842ef",
                "r23 direct source",
            ),
            verified_files,
        )

    def test_current_verifier_rejects_r23_direct_source_tamper(self) -> None:
        def reject_meta_dataset(
            _repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            del expected_length, expected_sha256
            if relative == "alpaca_bot/meta_dataset.py":
                raise autonomy_runtime.TrustedRuntimeError(f"{label} integrity differs")

        with patch.object(
            autonomy_runtime,
            "_verify_current_bound_file",
            side_effect=reject_meta_dataset,
        ):
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r23 direct source integrity differs",
            ):
                autonomy_runtime._load_r23_source_binding_amendment(
                    repository_root=REPOSITORY_ROOT
                )


if __name__ == "__main__":
    unittest.main()
