"""Provider-free r21 builder and terminal source-seal regressions."""

from __future__ import annotations

from contextlib import ExitStack
import copy
import hashlib
import json
from pathlib import Path
import tempfile
from typing import cast
import unittest
from unittest.mock import patch

from alpaca_bot import autonomy_service as service
from alpaca_bot import dynamic_capture_r21_pins as r21_pins
from alpaca_bot.dynamic_capture_r17_pins import DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS
from alpaca_bot.dynamic_capture_r21_pins import DynamicCaptureR21ReplacementPin
from tools import build_dynamic_capture_source_successor_r21 as builder


ROOT = Path(__file__).resolve().parents[1]
SERVICE_PATH = "alpaca_bot/autonomy_service.py"
APPROVED_AT = "2026-09-14T14:42:58Z"


class DynamicCaptureR21BuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        for relative in (builder.R17_PATH, *(row[0] for row in builder.BOUND_FILES)):
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            raw = (ROOT / relative).read_bytes()
            if relative != builder.R17_PATH:
                raw += b"\n# synthetic r21 successor fixture\n"
            target.write_bytes(raw)
        self.document = builder.build_successor(
            self.root,
            approved_at_utc=APPROVED_AT,
            reason="SYNTHETIC_INTEGRITY_MECHANICS_ONLY",
            baseline_commit="a" * 40,
            baseline_tree="b" * 40,
        )
        r17 = builder._load_r17(self.root)
        self.predecessor = {
            "path": builder.R17_PATH,
            "manifest_byte_sha256": builder.R17_BYTE_SHA256,
            "content_sha256": builder.R17_CONTENT_SHA256,
            "carried": {
                key: r17[key]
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
            relative: (group, prior)
            for relative, group, prior in builder.BOUND_FILES
        }

    def _write_and_pin(self, document: dict[str, object] | None = None) -> Path:
        document = self.document if document is None else document
        material = {key: value for key, value in document.items() if key != "integrity"}
        claimed = hashlib.sha256(builder._content_bytes(material)).hexdigest()
        integrity = cast(dict[str, object], document["integrity"])
        self.assertIsInstance(integrity, dict)
        integrity["content_sha256"] = claimed
        integrity["content_address"] = f"sha256:{claimed}"
        target = builder.write_successor(self.root, document)
        replacements = cast(list[dict[str, object]], document["replacements"])
        self.assertIsInstance(replacements, list)
        stack = ExitStack()
        self.addCleanup(stack.close)
        values = {
            "DYNAMIC_CAPTURE_R21_ARTIFACT_PATH": target.relative_to(
                self.root
            ).as_posix(),
            "DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256": hashlib.sha256(
                target.read_bytes()
            ).hexdigest(),
            "DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256": claimed,
            "DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC": document["approved_at_utc"],
            "DYNAMIC_CAPTURE_R21_REASON": document["reason"],
            "DYNAMIC_CAPTURE_R21_SOURCE_REVISION": document["source_revision"],
            "DYNAMIC_CAPTURE_R21_REPLACEMENT_PINS": tuple(
                DynamicCaptureR21ReplacementPin(
                    path=cast(str, row["path"]),
                    binding_group=cast(str, row["binding_group"]),
                    prior_sha256=cast(str, row["prior_sha256"]),
                    effective_length_bytes=cast(int, row["effective_length_bytes"]),
                    effective_sha256=cast(str, row["effective_sha256"]),
                    scope=cast(str, row["scope"]),
                )
                for row in replacements
            ),
        }
        for key, value in values.items():
            stack.enter_context(patch.object(service, key, value))
        return target

    def _verify(self) -> dict[str, object]:
        return service._verify_dynamic_cohort_capture_source_successor_r21(
            self.root,
            predecessor=self.predecessor,
            effective_bindings=self.bindings,
        )

    def test_builder_pins_exact_immutable_r17_bytes_and_replacement_ancestry(self) -> None:
        raw = (ROOT / builder.R17_PATH).read_bytes()
        self.assertEqual(builder.R17_LENGTH, len(raw))
        self.assertEqual(builder.R17_BYTE_SHA256, hashlib.sha256(raw).hexdigest())
        predecessor = json.loads(raw.decode("utf-8"))
        material = {
            key: value for key, value in predecessor.items() if key != "integrity"
        }
        self.assertEqual(
            builder.R17_CONTENT_SHA256,
            hashlib.sha256(builder._content_bytes(material)).hexdigest(),
        )
        actual_priors = {
            row["path"]: row["effective_sha256"]
            for row in predecessor["replacements"]
        }
        self.assertEqual(
            {
                relative: prior
                for relative, _binding_group, prior in builder.BOUND_FILES
            },
            {
                relative: actual_priors[relative]
                for relative, _binding_group, _prior in builder.BOUND_FILES
            },
        )

    def test_builder_preserves_authority_risk_capture_and_predecessor_bytes(self) -> None:
        original = (self.root / builder.R17_PATH).read_bytes()
        predecessor = builder._load_r17(self.root)
        for key in (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        ):
            self.assertEqual(predecessor[key], self.document[key])
        self.assertEqual(builder.APPROVAL_ORIGIN, self.document["approval_origin"])
        self.assertEqual(
            {
                "path": builder.R17_PATH,
                "manifest_byte_sha256": builder.R17_BYTE_SHA256,
                "content_sha256": builder.R17_CONTENT_SHA256,
            },
            self.document["immutable_predecessor"],
        )
        self.assertEqual(original, (self.root / builder.R17_PATH).read_bytes())
        authority = cast(dict[str, object], self.document["authority"])
        self.assertIsInstance(authority, dict)
        self.assertEqual(0, authority["submissions"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_exact_synthetic_terminal_successor_verifies(self) -> None:
        original = (self.root / builder.R17_PATH).read_bytes()
        target = self._write_and_pin()
        result = self._verify()
        replacements = cast(dict[str, object], result["replacements"])
        self.assertEqual(set(self.bindings), set(replacements))
        self.assertEqual(self.predecessor["carried"], result["carried"])
        self.assertEqual(builder._file_bytes(self.document), target.read_bytes())
        self.assertEqual(original, (self.root / builder.R17_PATH).read_bytes())

    def test_missing_and_ambiguous_r21_discovery_are_rejected(self) -> None:
        with self.assertRaisesRegex(service.AutonomyServiceError, "exactly one"):
            self._verify()
        target = self._write_and_pin()
        target.with_name(f"{builder.OUTPUT_PREFIX}{'0' * 64}.json").write_bytes(
            target.read_bytes()
        )
        with self.assertRaisesRegex(service.AutonomyServiceError, "exactly one"):
            self._verify()

    def test_external_pin_substitution_is_rejected(self) -> None:
        self._write_and_pin()
        row = cast(list[dict[str, object]], self.document["replacements"])[0]
        substituted = DynamicCaptureR21ReplacementPin(
            path=cast(str, row["path"]),
            binding_group=cast(str, row["binding_group"]),
            prior_sha256=cast(str, row["prior_sha256"]),
            effective_length_bytes=cast(int, row["effective_length_bytes"]),
            effective_sha256="0" * 64,
            scope=cast(str, row["scope"]),
        )
        with (
            patch.object(
                service, "DYNAMIC_CAPTURE_R21_REPLACEMENT_PINS", (substituted,)
            ),
            self.assertRaisesRegex(service.AutonomyServiceError, "row"),
        ):
            self._verify()

    def test_supplied_predecessor_continuity_mismatch_is_rejected(self) -> None:
        self._write_and_pin()
        self.predecessor["content_sha256"] = "0" * 64
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self._verify()

    def test_predecessor_and_content_address_tamper_are_rejected(self) -> None:
        target = self.root / builder.R17_PATH
        target.write_bytes(target.read_bytes() + b"\n")
        with self.assertRaisesRegex(builder.SuccessorBuildError, "predecessor bytes"):
            builder._load_r17(self.root)

        target.write_bytes((ROOT / builder.R17_PATH).read_bytes())
        artifact = self._write_and_pin()
        artifact.write_bytes(artifact.read_bytes() + b"\n")
        with self.assertRaises(service.AutonomyServiceError):
            self._verify()

    def test_rehashed_authority_escalation_is_rejected(self) -> None:
        escalated = copy.deepcopy(self.document)
        authority = cast(dict[str, object], escalated["authority"])
        self.assertIsInstance(authority, dict)
        authority["submissions"] = 1
        self._write_and_pin(escalated)
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self._verify()

    def test_terminal_source_drift_is_rejected(self) -> None:
        self._write_and_pin()
        source = self.root / SERVICE_PATH
        source.write_bytes(source.read_bytes() + b"\n# post-seal drift\n")
        with self.assertRaisesRegex(service.AutonomyServiceError, "integrity"):
            self._verify()

    def test_builder_rejects_wrong_date_unchanged_source_crlf_and_invalid_git_ids(self) -> None:
        for timestamp in ("2026-09-10T19:49:00Z", "2026-09-15T00:00:00Z"):
            with self.subTest(timestamp=timestamp), self.assertRaisesRegex(
                builder.SuccessorBuildError, "timestamp"
            ):
                builder.build_successor(
                    self.root,
                    approved_at_utc=timestamp,
                    reason="SYNTHETIC_DATE_TEST",
                    baseline_commit="a" * 40,
                    baseline_tree="b" * 40,
                )
        with self.assertRaisesRegex(builder.SuccessorBuildError, "Git identity"):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason="SYNTHETIC_GIT_TEST",
                baseline_commit="not-a-commit",
                baseline_tree="b" * 40,
            )
        source = self.root / SERVICE_PATH
        source.write_bytes(source.read_bytes().replace(b"\n", b"\r\n"))
        with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason="SYNTHETIC_EOL_TEST",
                baseline_commit="a" * 40,
                baseline_tree="b" * 40,
            )
        source.write_bytes((ROOT / SERVICE_PATH).read_bytes())
        current_sha256 = hashlib.sha256(source.read_bytes()).hexdigest()
        with (
            patch.object(
                builder,
                "BOUND_FILES",
                ((SERVICE_PATH, "source_binding_amendment.replacements", current_sha256),),
            ),
            self.assertRaisesRegex(builder.SuccessorBuildError, "unchanged"),
        ):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason="SYNTHETIC_UNCHANGED_TEST",
                baseline_commit="a" * 40,
                baseline_tree="b" * 40,
            )

    def test_write_once_pins_finalize_both_external_root_coordinates(self) -> None:
        target = self._write_and_pin()
        with self.assertRaisesRegex(builder.SuccessorBuildError, "ambiguous"):
            builder.write_successor(self.root, self.document)
        pin_template = self.root / "alpaca_bot/dynamic_capture_r21_pins.py"
        pin_template.write_text(
            "from dataclasses import dataclass\n"
            "@dataclass(frozen=True, slots=True)\n"
            "class DynamicCaptureR21ReplacementPin:\n"
            "    path: str\n"
            "    binding_group: str\n"
            "    prior_sha256: str\n"
            "    effective_length_bytes: int\n"
            "    effective_sha256: str\n"
            "    scope: str\n"
            "# UNSEALED_STARTUP_RECOVERY_TEMPLATE\n",
            encoding="utf-8",
        )
        preflight = self.root / "tools/repository_preflight.py"
        preflight.parent.mkdir(parents=True, exist_ok=True)
        preflight.write_text(
            'DYNAMIC_CAPTURE_R21_ARTIFACT_PATH = '
            '"UNSEALED_STARTUP_RECOVERY_DYNAMIC_CAPTURE_R21_ARTIFACT"\n',
            encoding="utf-8",
        )
        linux = self.root / "alpaca_bot/linux_host_contract.py"
        linux.write_text(
            'R21_SOURCE_SUCCESSOR_ARTIFACT = '
            '"UNSEALED_STARTUP_RECOVERY_LINUX_DYNAMIC_CAPTURE_R21_ARTIFACT"\n',
            encoding="utf-8",
        )
        original_pin = pin_template.read_bytes()
        original_preflight = preflight.read_bytes()
        original_linux = linux.read_bytes()
        linux.write_text('R21_SOURCE_SUCCESSOR_ARTIFACT = "already sealed"\n')
        with self.assertRaisesRegex(
            builder.SuccessorBuildError, "Linux content pin is already sealed"
        ):
            builder.write_pins(self.root, target, self.document)
        self.assertEqual(original_pin, pin_template.read_bytes())
        self.assertEqual(original_preflight, preflight.read_bytes())
        linux.write_bytes(original_linux)

        builder.write_pins(self.root, target, self.document)
        relative = target.relative_to(self.root).as_posix()
        self.assertIn(relative, pin_template.read_text(encoding="utf-8"))
        self.assertIn(relative, preflight.read_text(encoding="utf-8"))
        self.assertIn(relative, linux.read_text(encoding="utf-8"))
        self.assertNotIn("UNSEALED_STARTUP_RECOVERY_TEMPLATE", pin_template.read_text())
        with self.assertRaisesRegex(builder.SuccessorBuildError, "already sealed"):
            builder.write_pins(self.root, target, self.document)


class CurrentCanonicalDynamicCaptureR21Tests(unittest.TestCase):
    def test_checked_in_r21_is_canonical_current_and_terminal(self) -> None:
        """Final release proof deliberately fails while the r21 seal is absent."""
        relative = r21_pins.DYNAMIC_CAPTURE_R21_ARTIFACT_PATH
        self.assertNotIn("UNSEALED", relative)
        self.assertRegex(
            relative,
            r"^artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-[0-9a-f]{64}\.json$",
        )
        target = ROOT / relative
        raw = target.read_bytes()
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        self.assertEqual(r21_pins.DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256, byte_sha256)
        self.assertTrue(relative.endswith(f"-{byte_sha256}.json"))
        rebuilt = builder.build_successor(
            ROOT,
            approved_at_utc=r21_pins.DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC,
            reason=r21_pins.DYNAMIC_CAPTURE_R21_REASON,
            baseline_commit=r21_pins.DYNAMIC_CAPTURE_R21_SOURCE_REVISION["baseline_commit"],
            baseline_tree=r21_pins.DYNAMIC_CAPTURE_R21_SOURCE_REVISION["baseline_tree"],
        )
        self.assertEqual(builder._file_bytes(rebuilt), raw)
        document = json.loads(raw.decode("utf-8"))
        self.assertEqual(
            r21_pins.DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256,
            document["integrity"]["content_sha256"],
        )
        predecessor_document = builder._load_r17(ROOT)
        predecessor = {
            "path": builder.R17_PATH,
            "manifest_byte_sha256": builder.R17_BYTE_SHA256,
            "content_sha256": builder.R17_CONTENT_SHA256,
            "carried": {
                key: predecessor_document[key]
                for key in (
                    "authority",
                    "percentage_risk_audit_mapping",
                    "private_material",
                    "known_limitations",
                    "status",
                )
            },
        }
        prior = next(pin for pin in DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS if pin.path == SERVICE_PATH)
        result = service._verify_dynamic_cohort_capture_source_successor_r21(
            ROOT,
            predecessor=predecessor,
            effective_bindings={SERVICE_PATH: (prior.binding_group, prior.effective_sha256)},
        )
        self.assertEqual(relative, result["path"])
        self.assertEqual(predecessor["carried"], result["carried"])


if __name__ == "__main__":
    unittest.main()
