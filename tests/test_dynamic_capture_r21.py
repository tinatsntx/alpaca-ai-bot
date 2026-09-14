"""Offline r17-to-r21 chain routing; synthetic evidence is not capture readiness."""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
from pathlib import Path
import unittest
from unittest.mock import patch

from alpaca_bot import autonomy_service as service


ROOT = Path(__file__).resolve().parents[1]
SERVICE_PATH = "alpaca_bot/autonomy_service.py"


class DynamicCaptureR21ChainTests(unittest.TestCase):
    def test_current_chain_requires_r21_after_exact_r17_ancestry(self) -> None:
        """The bridge must not conceal an absent or rejected terminal successor."""
        prior = next(
            pin for pin in service.DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS
            if pin.path == SERVICE_PATH
        )

        def terminal(root, *, predecessor, effective_bindings):
            self.assertEqual(ROOT, root)
            self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH, predecessor["path"])
            self.assertEqual(
                service.DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
                predecessor["manifest_byte_sha256"],
            )
            self.assertEqual(
                service.DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
                predecessor["content_sha256"],
            )
            self.assertEqual(
                (prior.binding_group, prior.effective_sha256),
                effective_bindings[SERVICE_PATH],
            )
            raise service.AutonomyServiceError("synthetic r21 terminal rejection")

        def bridge(root, relative, expected, *, name):
            # Historical bridge bytes are outside this chain-routing test.
            self.assertNotEqual("dynamic cohort effective source binding", name)
            return (root / relative).read_bytes()

        with (
            patch.object(
                service, "_verify_dynamic_cohort_capture_source_successor_r17",
                wraps=service._verify_dynamic_cohort_capture_source_successor_r17,
            ) as r17,
            patch.object(
                service, "_verify_dynamic_cohort_capture_source_successor_r21",
                side_effect=terminal,
            ) as r21,
            patch.object(
                service, "_verified_repository_file_with_r24_successor",
                side_effect=bridge,
            ),
            self.assertRaisesRegex(service.AutonomyServiceError, "synthetic r21 terminal rejection"),
        ):
            service._verify_dynamic_cohort_capture_runtime_integrity(ROOT)
        r17.assert_called_once()
        self.assertEqual(
            frozenset({SERVICE_PATH}),
            r17.call_args.kwargs["downstream_replacement_paths"],
        )
        r21.assert_called_once()
        self.assertNotIn("downstream_replacement_paths", r21.call_args.kwargs)

    def test_current_chain_publishes_r21_provenance_and_final_effective_binding(self) -> None:
        """Mock only terminal evidence/bridge to isolate ordering and projection."""
        raw = (ROOT / SERVICE_PATH).read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        terminal_path = "synthetic-r21.json"
        final_hashes: dict[str, object] = {}

        def bridge(root, relative, expected, *, name):
            if name == "dynamic cohort effective source binding":
                final_hashes[relative] = expected
            return (root / relative).read_bytes()

        def terminal(root, *, predecessor, effective_bindings):
            self.assertEqual(ROOT, root)
            row = next(
                pin for pin in service.DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS
                if pin.path == SERVICE_PATH
            )
            self.assertEqual(
                (row.binding_group, row.effective_sha256),
                effective_bindings[SERVICE_PATH],
            )
            self.assertIsInstance(predecessor["carried"], Mapping)
            return {
                "path": terminal_path,
                "manifest_byte_sha256": "1" * 64,
                "content_sha256": "2" * 64,
                "carried": predecessor["carried"],
                "replacements": {
                    SERVICE_PATH: {
                        "binding_group": row.binding_group,
                        "effective_sha256": digest,
                    },
                },
            }

        with (
            patch.object(service, "_verify_dynamic_cohort_capture_source_successor_r21", side_effect=terminal),
            patch.object(service, "_verified_repository_file_with_r24_successor", side_effect=bridge),
        ):
            result = service._verify_dynamic_cohort_capture_runtime_integrity(ROOT)
        self.assertEqual(digest, final_hashes[SERVICE_PATH])
        self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH, result["source_successor_r17_path"])
        self.assertEqual(terminal_path, result["source_successor_r21_path"])
        self.assertEqual("1" * 64, result["source_successor_r21_manifest_byte_sha256"])
        self.assertEqual("2" * 64, result["source_successor_r21_content_sha256"])
        self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH, result["source_successor_r21_predecessor_path"])
        self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256, result["source_successor_r21_predecessor_manifest_byte_sha256"])
        self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256, result["source_successor_r21_predecessor_content_sha256"])


if __name__ == "__main__":
    unittest.main()
