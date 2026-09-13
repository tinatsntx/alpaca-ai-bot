"""Offline additive-chain regressions; fixtures prove integrity mechanics only."""

from __future__ import annotations

from contextlib import ExitStack
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot import autonomy_service as service
from alpaca_bot.dynamic_capture_r17_pins import DynamicCaptureR17ReplacementPin
from tools import build_dynamic_capture_source_successor_r17 as builder


ROOT = Path(__file__).resolve().parents[1]


class DynamicCaptureR17Tests(unittest.TestCase):
    def test_approval_date_cannot_reuse_predecessor_date(self) -> None:
        with self.assertRaisesRegex(builder.SuccessorBuildError, "timestamp"):
            builder.build_successor(
                self.root, approved_at_utc="2026-09-09T19:49:00Z",
                reason="SYNTHETIC_DATE_TEST", baseline_commit="a" * 40,
                baseline_tree="b" * 40,
            )

    def test_builder_priors_match_actual_immutable_r16_replacements(self) -> None:
        document = json.loads((ROOT / builder.R16_PATH).read_text(encoding="utf-8"))
        rows = document["replacements"]
        self.assertIsInstance(rows, list)
        actual_priors = {
            row["path"]: row["effective_sha256"]
            for row in rows
            if isinstance(row, dict)
        }
        self.assertEqual(
            {
                relative_path: prior_sha256
                for relative_path, _binding_group, prior_sha256 in builder.BOUND_FILES
            },
            {
                relative_path: actual_priors[relative_path]
                for relative_path, _binding_group, _prior_sha256 in builder.BOUND_FILES
            },
        )

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        for relative in (builder.R16_PATH, *(row[0] for row in builder.BOUND_FILES)):
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            raw = (ROOT / relative).read_bytes()
            if relative != builder.R16_PATH:
                raw += b"\n# synthetic successor test fixture\n"
            target.write_bytes(raw)
        self.document = builder.build_successor(
            self.root,
            approved_at_utc="2026-09-10T19:49:00Z",
            reason="SYNTHETIC_INTEGRITY_MECHANICS_ONLY",
            baseline_commit="a" * 40,
            baseline_tree="b" * 40,
        )
        r16 = builder._load_r16(self.root)
        self.predecessor = {
            "path": builder.R16_PATH,
            "manifest_byte_sha256": builder.R16_BYTE_SHA256,
            "content_sha256": builder.R16_CONTENT_SHA256,
            "carried": {
                key: r16[key]
                for key in (
                    "authority",
                    "percentage_risk_audit_mapping",
                    "private_material",
                    "known_limitations",
                    "status",
                )
            },
        }
        self.bindings = {
            relative: (group, prior) for relative, group, prior in builder.BOUND_FILES
        }

    def write_and_pin(self, document=None):
        document = self.document if document is None else document
        material = {key: value for key, value in document.items() if key != "integrity"}
        claimed = hashlib.sha256(builder._content_bytes(material)).hexdigest()
        document["integrity"]["content_sha256"] = claimed
        document["integrity"]["content_address"] = f"sha256:{claimed}"
        target = builder.write_successor(self.root, document)
        stack = ExitStack()
        self.addCleanup(stack.close)
        values = {
            "DYNAMIC_CAPTURE_R17_ARTIFACT_PATH": target.relative_to(
                self.root
            ).as_posix(),
            "DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256": hashlib.sha256(
                target.read_bytes()
            ).hexdigest(),
            "DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256": claimed,
            "DYNAMIC_CAPTURE_R17_APPROVED_AT_UTC": self.document["approved_at_utc"],
            "DYNAMIC_CAPTURE_R17_REASON": self.document["reason"],
            "DYNAMIC_CAPTURE_R17_SOURCE_REVISION": self.document["source_revision"],
            "DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS": tuple(
                DynamicCaptureR17ReplacementPin(**row)
                for row in self.document["replacements"]
            ),
        }
        for key, value in values.items():
            stack.enter_context(patch.object(service, key, value))
        return target

    def verify(self):
        return service._verify_dynamic_cohort_capture_source_successor_r17(
            self.root, predecessor=self.predecessor, effective_bindings=self.bindings
        )

    def test_exact_terminal_source_and_predecessor_carry_verify(self) -> None:
        original = (self.root / builder.R16_PATH).read_bytes()
        target = self.write_and_pin()
        result = self.verify()
        self.assertEqual(set(self.bindings), set(result["replacements"]))
        self.assertEqual(self.predecessor["carried"], result["carried"])
        self.assertEqual(original, (self.root / builder.R16_PATH).read_bytes())
        self.assertEqual(builder._file_bytes(self.document), target.read_bytes())
        self.assertEqual(0, result["carried"]["authority"]["submissions"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN", result["carried"]["authority"]["live_money"]
        )

    def test_missing_and_ambiguous_successor_are_rejected(self) -> None:
        with self.assertRaisesRegex(service.AutonomyServiceError, "exactly one"):
            self.verify()
        target = self.write_and_pin()
        target.with_name(builder.OUTPUT_PREFIX + "0" * 64 + ".json").write_bytes(
            target.read_bytes()
        )
        with self.assertRaisesRegex(service.AutonomyServiceError, "exactly one"):
            self.verify()

    def test_content_address_byte_tamper_is_rejected(self) -> None:
        target = self.write_and_pin()
        target.write_bytes(target.read_bytes() + b"\n")
        with self.assertRaises(service.AutonomyServiceError):
            self.verify()

    def test_source_drift_is_rejected_at_terminal_binding(self) -> None:
        self.write_and_pin()
        target = self.root / "alpaca_bot/autonomy_service.py"
        target.write_bytes(target.read_bytes() + b"\n")
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self.verify()

    def test_rehashed_authority_escalation_is_rejected(self) -> None:
        document = copy.deepcopy(self.document)
        document["authority"]["submissions"] = 1
        self.write_and_pin(document)
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self.verify()

    def test_rehashed_row_substitution_cannot_replace_external_pin(self) -> None:
        document = copy.deepcopy(self.document)
        document["replacements"][0]["effective_sha256"] = "0" * 64
        self.write_and_pin(document)
        with self.assertRaisesRegex(service.AutonomyServiceError, "row"):
            self.verify()

    def test_missing_or_duplicate_replacement_is_rejected(self) -> None:
        document = copy.deepcopy(self.document)
        document["replacements"].pop()
        self.write_and_pin(document)
        with self.assertRaisesRegex(service.AutonomyServiceError, "replacement set"):
            self.verify()

    def test_predecessor_continuity_is_required(self) -> None:
        self.write_and_pin()
        self.predecessor["content_sha256"] = "0" * 64
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self.verify()

    def test_effective_prior_source_hash_must_match_ancestry(self) -> None:
        self.write_and_pin()
        relative, group, _prior = builder.BOUND_FILES[0]
        self.bindings[relative] = (group, "0" * 64)
        with self.assertRaisesRegex(service.AutonomyServiceError, "row"):
            self.verify()

    def test_builder_rejects_crlf_service_bytes(self) -> None:
        target = self.root / "alpaca_bot/autonomy_service.py"
        target.write_bytes(target.read_bytes().replace(b"\n", b"\r\n"))
        with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
            builder.build_successor(self.root, approved_at_utc="2026-09-10T19:49:00Z", reason="SYNTHETIC_EOL_REGRESSION", baseline_commit="a" * 40, baseline_tree="b" * 40)

    def test_builder_refuses_predecessor_tamper(self) -> None:
        target = self.root / builder.R16_PATH
        target.write_bytes(target.read_bytes() + b"\n")
        with self.assertRaisesRegex(builder.SuccessorBuildError, "predecessor bytes"):
            builder._load_r16(self.root)

    def test_immutable_artifact_and_external_pins_are_write_once(self) -> None:
        target = self.write_and_pin()
        with self.assertRaisesRegex(builder.SuccessorBuildError, "ambiguous"):
            builder.write_successor(self.root, self.document)
        template = self.root / "alpaca_bot/dynamic_capture_r17_pins.py"
        template.write_text("# UNSEALED_STARTUP_REPAIR_TEMPLATE\n", encoding="utf-8")
        preflight = self.root / "tools/repository_preflight.py"
        preflight.parent.mkdir()
        preflight.write_text(
            'DYNAMIC_CAPTURE_R17_ARTIFACT_PATH = "UNSEALED_STARTUP_REPAIR_DYNAMIC_CAPTURE_R17_ARTIFACT"\n',
            encoding="utf-8",
        )
        linux = self.root / "alpaca_bot/linux_host_contract.py"
        linux.write_bytes(b'R17_SOURCE_SUCCESSOR_ARTIFACT = "UNSEALED_STARTUP_REPAIR_LINUX_DYNAMIC_CAPTURE_R17_ARTIFACT"\n')
        linux_template = linux.read_bytes()
        linux.write_bytes(b'R17_SOURCE_SUCCESSOR_ARTIFACT = "already sealed"\n')
        pin_template = template.read_bytes()
        with self.assertRaisesRegex(builder.SuccessorBuildError, "Linux content pin is already sealed"):
            builder.write_pins(self.root, target, self.document)
        self.assertEqual(pin_template, template.read_bytes())
        self.assertIn("UNSEALED_STARTUP_REPAIR_DYNAMIC_CAPTURE_R17_ARTIFACT", preflight.read_text(encoding="utf-8"))
        linux.write_bytes(linux_template)
        builder.write_pins(self.root, target, self.document)
        self.assertIn(target.name, linux.read_text(encoding="utf-8"))
        self.assertNotIn(b"UNSEALED_STARTUP_REPAIR_LINUX", linux.read_bytes())
        self.assertIn(target.name, preflight.read_text(encoding="utf-8"))
        sealed = template.read_bytes()
        self.assertIn(target.name.encode(), sealed)
        self.assertNotIn(b"UNSEALED_STARTUP_REPAIR_TEMPLATE", sealed)
        with self.assertRaisesRegex(builder.SuccessorBuildError, "already sealed"):
            builder.write_pins(self.root, target, self.document)
        self.assertEqual(sealed, template.read_bytes())

    def test_malformed_structure_is_rejected(self) -> None:
        document = copy.deepcopy(self.document)
        document["extra"] = True
        self.write_and_pin(document)
        with self.assertRaisesRegex(service.AutonomyServiceError, "structure"):
            self.verify()

    def test_generated_pins_match_sealed_rows(self) -> None:
        self.write_and_pin()
        self.assertEqual(
            json.loads(builder._file_bytes(self.document))["replacements"],
            [
                dict(
                    path=pin.path,
                    binding_group=pin.binding_group,
                    prior_sha256=pin.prior_sha256,
                    effective_length_bytes=pin.effective_length_bytes,
                    effective_sha256=pin.effective_sha256,
                    scope=pin.scope,
                )
                for pin in service.DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS
            ],
        )


class CurrentDynamicChainTests(unittest.TestCase):
    @unittest.skipUnless(list((ROOT / "artifacts/research").glob(builder.OUTPUT_PREFIX + "*.json")), "r17 artifact not sealed")
    def test_actual_current_dynamic_chain_and_collector_drift(self) -> None:
        result = service._verify_dynamic_cohort_capture_runtime_integrity(ROOT)
        self.assertEqual(service.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH, result["source_successor_r17_path"])
        collector = ROOT / "alpaca_bot/dynamic_cohort_capture.py"
        original = Path.read_bytes
        def drift(path):
            raw = original(path)
            return raw + b"\n# unamended collector drift\n" if path == collector else raw
        with patch.object(Path, "read_bytes", drift):
            with self.assertRaises(service.AutonomyServiceError):
                service._verify_dynamic_cohort_capture_runtime_integrity(ROOT)


if __name__ == "__main__":
    unittest.main()
