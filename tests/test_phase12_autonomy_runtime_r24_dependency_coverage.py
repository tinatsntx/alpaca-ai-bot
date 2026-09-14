from __future__ import annotations

import copy
import hashlib
import json
import shutil
import tempfile
import unittest
from collections.abc import Callable, Mapping
from pathlib import Path, PurePosixPath
from typing import Any, cast
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
STRATEGY_MANIFEST = "artifacts/research/strategy_specification_v1_manifest.json"


def _canonical_content_sha256(document: dict[str, Any]) -> str:
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _reseal_json(path: Path, document: dict[str, Any]) -> tuple[str, str]:
    content_sha256 = _canonical_content_sha256(document)
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError("test artifact integrity must be a mapping")
    content_key = (
        "specification_sha256"
        if "specification_sha256" in integrity
        else "content_sha256"
    )
    integrity[content_key] = content_sha256
    integrity["content_address"] = f"sha256:{content_sha256}"
    raw = (
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest(), content_sha256


class Phase12AutonomyRuntimeDependencyCoverageTests(unittest.TestCase):
    """Re-prove the current paper-only source-binding dependency boundary."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._temporary_directory = tempfile.TemporaryDirectory(
            prefix="phase12-r61-dependencies-"
        )
        cls.clean_root = Path(cls._temporary_directory.name) / "authenticated"
        cls.clean_root.mkdir()

        cls.current_document = json.loads(
            (
                REPOSITORY_ROOT
                / autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
            ).read_text(encoding="utf-8")
        )
        cls.strategy_document = json.loads(
            (REPOSITORY_ROOT / STRATEGY_MANIFEST).read_text(encoding="utf-8")
        )
        copy_paths = {
            autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
            autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
            STRATEGY_MANIFEST,
            *(str(row["path"]) for row in cls.current_document["bound_files"]),
            *(
                str(row["path"])
                for group in (
                    "document_bindings",
                    "source_bindings",
                    "test_and_fixture_bindings",
                )
                for row in cls.strategy_document[group]
            ),
        }
        current_rows = {
            str(row["path"]): row for row in cls.current_document["bound_files"]
        }
        for relative in sorted(copy_paths):
            source = REPOSITORY_ROOT.joinpath(*PurePosixPath(relative).parts)
            target = cls.clean_root.joinpath(*PurePosixPath(relative).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            row = current_rows.get(relative)
            if row is not None:
                raw = target.read_bytes()
                if (
                    len(raw) != row["length_bytes"]
                    or hashlib.sha256(raw).hexdigest() != row["sha256"]
                ):
                    raise AssertionError(
                        f"current r61 row did not authenticate {relative}"
                    )

        cls.amendment = autonomy_runtime._load_source_binding_amendment(
            repository_root=cls.clean_root
        )
        cls.dynamic_document = json.loads(
            (
                cls.clean_root
                / autonomy_runtime.DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST
            ).read_text(encoding="utf-8")
        )
        cls.dynamic_successors = {
            str(row["path"]): {
                "prior_length_bytes": row["effective_length_bytes"],
                "prior_sha256": row["effective_sha256"],
                "effective_length_bytes": current_rows[str(row["path"])]["length_bytes"],
                "effective_sha256": current_rows[str(row["path"])]["sha256"],
            }
            for row in cls.dynamic_document["replacements"]
        }
        cls.paper_document = json.loads(
            (
                cls.clean_root
                / autonomy_runtime.PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
            ).read_text(encoding="utf-8")
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls._temporary_directory.cleanup()

    def clone_authenticated_root(self, name: str) -> Path:
        target = Path(self._temporary_directory.name) / name
        shutil.copytree(self.clean_root, target)
        return target

    def paper_identity_verifier(
        self, root: Path
    ) -> tuple[Callable[..., None], list[tuple[str, str]]]:
        expected: dict[tuple[str, str], tuple[int, str]] = {}
        for row in self.paper_document["source_bindings"]:
            expected[("paper execution source", str(row["path"]))] = (
                int(row["effective_length_bytes"]),
                str(row["effective_sha256"]),
            )
        for row in self.paper_document["verification_companion_bindings"]:
            expected[("paper execution verification companion", str(row["path"]))] = (
                int(row["effective_length_bytes"]),
                str(row["effective_sha256"]),
            )
        observed: list[tuple[str, str]] = []

        def verify(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            self.assertEqual(root, repository_root)
            identity = expected.get((label, relative))
            self.assertIsNotNone(identity, f"unexpected paper dependency: {relative}")
            self.assertEqual(identity, (expected_length, expected_sha256))
            observed.append((label, relative))

        return verify, observed

    def test_current_r61_and_runtime_v9_authenticate_the_real_closure(self) -> None:
        amendment = autonomy_runtime._load_source_binding_amendment(
            repository_root=self.clean_root
        )
        self.assertEqual(
            self.current_document["integrity"]["content_sha256"],
            amendment.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(amendment.replacements),
        )
        self.assertEqual(
            autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(self.clean_root).as_posix(),
        )

        runtime = autonomy_runtime.load_production_runtime_v9_binding(
            repository_root=self.clean_root
        )
        self.assertEqual(
            autonomy_runtime.PINNED_RUNTIME_V9_CONTENT_SHA256,
            runtime.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            runtime.manifest_byte_sha256,
        )
        self.assertEqual(64, len(runtime.strategy_specification_sha256))

    def test_r61_rejects_resealed_policy_tamper_and_missing_exact_file(self) -> None:
        tampered = self.clone_authenticated_root("r61-policy-tamper")
        r61_path = (
            tampered / autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document = json.loads(r61_path.read_text(encoding="utf-8"))
        document["phase12_contract"]["risk_policy_changed"] = True
        _reseal_json(r61_path, document)
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError, "r61 Phase 12 contract differs"
        ):
            autonomy_runtime._load_source_binding_amendment(repository_root=tampered)

        missing = self.clone_authenticated_root("r61-missing-exact")
        (missing / "docs/LINUX_SYSTEMD_MIGRATION.md").unlink()
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r24 exact bound file is unavailable or unsafe",
        ):
            autonomy_runtime._load_source_binding_amendment(repository_root=missing)

    def test_r61_rejects_pinned_r54_predecessor_tamper(self) -> None:
        tampered = self.clone_authenticated_root("r61-r54-predecessor-tamper")
        predecessor = (
            tampered / autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError, "r54 predecessor bytes changed"
        ):
            autonomy_runtime._load_source_binding_amendment(repository_root=tampered)

    def test_r61_rejects_pinned_r57_predecessor_tamper(self) -> None:
        tampered = self.clone_authenticated_root("r61-r57-predecessor-tamper")
        predecessor = tampered / autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError, "r57 predecessor bytes changed"
        ):
            autonomy_runtime._load_source_binding_amendment(repository_root=tampered)

    def test_r61_rejects_resealed_structural_and_policy_drift(self) -> None:
        copied = self.clone_authenticated_root("r61-structural-policy-drift")
        manifest = copied / autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
        pristine = json.loads(manifest.read_text(encoding="utf-8"))

        def remove_role(document: dict[str, Any]) -> None:
            document["bound_files"][0].pop("role")

        def duplicate_first_row(document: dict[str, Any]) -> None:
            document["bound_files"].append(copy.deepcopy(document["bound_files"][0]))

        def remove_last_row(document: dict[str, Any]) -> None:
            document["bound_files"].pop()

        def expand_authority(document: dict[str, Any]) -> None:
            document["authority"]["paper_only"] = False

        def weaken_verification(document: dict[str, Any]) -> None:
            document["verification_scope"]["offline_network_free"] = False

        cases: tuple[
            tuple[str, str, Callable[[dict[str, Any]], None]], ...
        ] = (
            (
                "empty bound-file set",
                "r61 bound-file set is invalid",
                lambda document: document.__setitem__("bound_files", []),
            ),
            ("malformed bound-file row", "r61 bound-file row is invalid", remove_role),
            (
                "duplicate bound-file row",
                "r61 bound-file set is ambiguous or differs",
                duplicate_first_row,
            ),
            ("incomplete bound-file set", "r61 bound-file set differs", remove_last_row),
            ("expanded authority", "r61 paper-only authority differs", expand_authority),
            (
                "weakened verification",
                "r61 verification policy differs",
                weaken_verification,
            ),
        )

        for name, error, mutate in cases:
            with self.subTest(case=name):
                document = copy.deepcopy(pristine)
                mutate(document)
                _reseal_json(manifest, document)
                with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error):
                    autonomy_runtime._load_source_binding_amendment(
                        repository_root=copied
                    )

    def test_r36_rejects_each_repair_contract_tamper(self) -> None:
        for index, (field, value) in enumerate(
            (
                ("render_fresh_disk_preserved_validation_added", False),
                ("fresh_get_only_preflight_required", False),
                ("historical_private_broker_identifiers_migrated", True),
                ("render_watchdog_continuous_session_timeout_aligned", False),
                ("render_watchdog_timeout_previous_seconds", 239),
                ("render_watchdog_timeout_seconds", 240),
                ("render_engine_failure_recovery_added", False),
                ("render_engine_failure_recovery_source_reason", "OTHER"),
                ("render_engine_failure_recovery_requires_get_only_flat_truth", False),
                ("render_engine_failure_recovery_direct_rearm", True),
                (
                    "render_engine_failure_recovery_broker_mutation_authority_added",
                    True,
                ),
                ("render_shutdown_no_exposure_reconciliation_added", False),
                ("render_shutdown_no_exposure_watchdog_only", False),
                (
                    "render_shutdown_no_exposure_requires_get_only_flat_truth",
                    False,
                ),
                (
                    "render_shutdown_no_exposure_requires_exact_blocked_session_receipt",
                    False,
                ),
                ("render_shutdown_no_exposure_zero_order_mutation", False),
                ("render_shutdown_no_exposure_separate_resolver", False),
                ("render_shutdown_no_exposure_preserves_future_due_work", False),
                ("render_shutdown_no_exposure_direct_rearm", True),
                (
                    "render_shutdown_no_exposure_execution_authority_added",
                    True,
                ),
                (
                    "render_shutdown_no_exposure_controller_database_path_corrected",
                    False,
                ),
                (
                    "render_shutdown_no_exposure_controller_database_relative_path",
                    "autonomy.sqlite3",
                ),
                ("render_nightly_research_capacity_upgrade_authorized", False),
                ("render_nightly_research_minimum_memory_bytes", 512 * 1024 * 1024),
                (
                    "render_nightly_research_requires_kernel_proved_memory_limit",
                    False,
                ),
                ("render_nightly_research_insufficient_memory_metadata_only", False),
                ("render_nightly_research_execution_authority_added", True),
                ("render_nightly_schedule_changed", False),
                ("render_nightly_schedule_local_time", "18:00:00"),
                ("render_nightly_schedule_timezone", "UTC"),
                ("render_nightly_schedule_execution_authority_added", True),
                ("render_meta_dataset_child_reaping_race_fixed", False),
                ("render_meta_dataset_child_waitpid_single_reap", False),
                (
                    "render_meta_dataset_child_reaping_execution_authority_added",
                    True,
                ),
                ("render_fixture_causal_order_repair_added", False),
                (
                    "render_nightly_fixture_full_isolated_verification_at_two_gib",
                    False,
                ),
                ("render_fixture_below_two_gib_metadata_only", False),
                ("render_fixture_causal_order_execution_authority_added", True),
                (
                    "nightly_all_imputed_dependencies_empty_accounted_dataset",
                    False,
                ),
                ("nightly_all_rejected_no_trade_status", "OTHER"),
                ("nightly_zero_candidate_model_mutation_added", True),
                ("nightly_zero_candidate_execution_authority_added", True),
                (
                    "nightly_zero_candidate_outer_coordinator_gates_allowlisted",
                    False,
                ),
                ("source_binding_predecessor_verification_max_depth", 32),
                ("runtime_entry_authority_reproof_before_entry_stack", False),
                ("runtime_entry_authority_ttl_changed", True),
                ("runtime_entry_authority_cleanup_path_changed", True),
                ("runtime_entry_authority_live_money_added", True),
                ("historical_reconstruction_backfill_added", False),
                ("historical_reconstruction_backfill_get_only", False),
                ("historical_reconstruction_backfill_bounded", False),
                ("historical_reconstruction_classification", "OBSERVED"),
                ("cloud_ai_attribution_operator_added", False),
                ("cloud_ai_operator_one_request_max", False),
                ("cloud_ai_operator_credential_isolated", False),
                ("cloud_ai_operator_model_authority", "WRITE"),
                ("cloud_ai_operator_source_authority", "WRITE"),
                ("cloud_ai_operator_order_authority", "WRITE"),
                ("cloud_ai_operator_auto_apply", True),
                ("nightly_scheduler_research_relay_truth_states_separated", False),
                ("render_cloud_operator_cron_added", False),
                ("render_cloud_operator_paper_credentials_present", True),
                ("cloud_operator_lock_checkout_stable", False),
                ("historical_r36_fixture_full_history_checkout", False),
            )
        ):
            with self.subTest(field=field):
                tampered = self.clone_authenticated_root(f"r36-contract-{index}")
                manifest = (
                    tampered
                    / autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
                )
                document = json.loads(manifest.read_text(encoding="utf-8"))
                document["phase12_contract"][field] = value
                _reseal_json(manifest, document)
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "r61 Phase 12 contract differs",
                ):
                    autonomy_runtime._load_source_binding_amendment(
                        repository_root=tampered
                    )

    def test_r24_predecessor_verifier_rejects_cycle_and_malformed_identity(
        self,
    ) -> None:
        for name, malformed_identity in (
            ("cycle", False),
            ("identity", True),
        ):
            with self.subTest(case=name):
                copied = self.clone_authenticated_root(f"r24-predecessor-{name}")
                relative = autonomy_runtime.R23_SOURCE_BINDING_AMENDMENT_MANIFEST
                path = copied / relative
                document = json.loads(path.read_text(encoding="utf-8"))
                document["immutable_predecessor"] = {
                    "path": relative,
                    "manifest_byte_sha256": (
                        "invalid" if malformed_identity else "0" * 64
                    ),
                    "content_sha256": "0" * 64,
                }
                byte_sha256, content_sha256 = _reseal_json(path, document)
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    (
                        "predecessor artifact identity is invalid"
                        if malformed_identity
                        else "predecessor artifact DAG is cyclic"
                    ),
                ):
                    autonomy_runtime._verify_r24_predecessor_artifact_dag(
                        copied,
                        relative=relative,
                        expected_length=path.stat().st_size,
                        expected_byte_sha256=byte_sha256,
                        expected_content_sha256=content_sha256,
                    )

    def test_runtime_v9_rejects_post_amendment_tamper_and_missing_parent(
        self,
    ) -> None:
        tampered = self.clone_authenticated_root("runtime-v9-source-tamper")
        source = tampered / "alpaca_bot/market_data_adapter.py"
        source.write_bytes(source.read_bytes() + b"\n# test-only tamper\n")
        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment",
                return_value=self.amendment,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "sealed production runtime V9 file integrity did not verify",
            ),
        ):
            autonomy_runtime.load_production_runtime_v9_binding(
                repository_root=tampered
            )

        missing = self.clone_authenticated_root("runtime-v9-parent-missing")
        (missing / autonomy_runtime.PRODUCTION_RUNTIME_V9_MANIFEST).unlink()
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "sealed production runtime V9 manifest is unavailable",
        ):
            autonomy_runtime.load_production_runtime_v9_binding(repository_root=missing)

    def test_dynamic_r7_accepts_authenticated_current_successors(self) -> None:
        dependency = autonomy_runtime._load_dynamic_capture_r7_dependency(
            repository_root=self.clean_root,
            successor_replacements=self.dynamic_successors,
        )
        self.assertEqual(
            autonomy_runtime.DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
            dependency["artifact_path"],
        )
        pins = cast(Mapping[str, object], dependency["pins_module"])
        self.assertEqual(
            autonomy_runtime.DYNAMIC_CAPTURE_R7_PINS_MODULE,
            pins["path"],
        )
        replacement_pins = cast(
            list[Mapping[str, object]], dependency["replacement_pins"]
        )
        self.assertEqual(
            [str(row["path"]) for row in self.dynamic_document["replacements"]],
            [str(row["path"]) for row in replacement_pins],
        )

    def test_dynamic_r7_rejects_bad_lineage_source_tamper_and_missing_pins(
        self,
    ) -> None:
        bad_lineage = copy.deepcopy(self.dynamic_successors)
        bad_lineage["alpaca_bot/autonomy_service.py"]["prior_sha256"] = "0" * 64
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "dynamic capture successor does not descend from r7",
        ):
            autonomy_runtime._load_dynamic_capture_r7_dependency(
                repository_root=self.clean_root,
                successor_replacements=bad_lineage,
            )

        tampered = self.clone_authenticated_root("dynamic-r7-source-tamper")
        dashboard = tampered / "alpaca_bot/dashboard.py"
        dashboard.write_bytes(dashboard.read_bytes() + b"\n# test-only tamper\n")
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "dynamic capture r7 source integrity differs",
        ):
            autonomy_runtime._load_dynamic_capture_r7_dependency(
                repository_root=tampered,
                successor_replacements=self.dynamic_successors,
            )

        missing = self.clone_authenticated_root("dynamic-r7-pins-missing")
        (missing / autonomy_runtime.DYNAMIC_CAPTURE_R7_PINS_MODULE).unlink()
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "dynamic capture r7 external pins is unavailable or unsafe",
        ):
            autonomy_runtime._load_dynamic_capture_r7_dependency(
                repository_root=missing,
                successor_replacements=self.dynamic_successors,
            )

    def test_dynamic_r7_rejects_resealed_malformed_contract(self) -> None:
        copied = self.clone_authenticated_root("dynamic-r7-malformed")
        manifest = copied / autonomy_runtime.DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST
        document = json.loads(manifest.read_text(encoding="utf-8"))
        document["status"] = "X" * len(str(document["status"]))
        byte_sha256, content_sha256 = _reseal_json(manifest, document)
        self.assertEqual(4_443, manifest.stat().st_size)
        with (
            patch.object(
                autonomy_runtime,
                "PINNED_DYNAMIC_CAPTURE_R7_BYTE_SHA256",
                byte_sha256,
            ),
            patch.object(
                autonomy_runtime,
                "PINNED_DYNAMIC_CAPTURE_R7_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "dynamic capture r7 structure differs",
            ),
        ):
            autonomy_runtime._load_dynamic_capture_r7_dependency(
                repository_root=copied,
                successor_replacements=self.dynamic_successors,
            )

    def test_paper_authority_authenticates_policy_and_exact_historical_rows(
        self,
    ) -> None:
        verify, observed = self.paper_identity_verifier(self.clean_root)
        with patch.object(
            autonomy_runtime,
            "_verify_current_bound_file",
            side_effect=verify,
        ):
            dependency = autonomy_runtime._load_paper_execution_authority_dependency(
                repository_root=self.clean_root
            )
        self.assertEqual(
            autonomy_runtime.PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST,
            dependency["path"],
        )
        self.assertEqual(
            self.paper_document["integrity"]["content_sha256"],
            dependency["content_sha256"],
        )
        self.assertEqual(
            len(self.paper_document["source_bindings"])
            + len(self.paper_document["verification_companion_bindings"]),
            len(observed),
        )

    def test_paper_authority_rejects_missing_historical_evidence(self) -> None:
        copied = self.clone_authenticated_root("paper-history-missing")
        historical = self.paper_document["historical_validation_reference"]
        (copied / str(historical["path"])).unlink()
        verify, observed = self.paper_identity_verifier(copied)
        with (
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "historical paper validation is unavailable or unsafe",
            ),
        ):
            autonomy_runtime._load_paper_execution_authority_dependency(
                repository_root=copied
            )
        self.assertEqual([], observed)

    def test_paper_authority_rejects_resealed_live_money_policy(self) -> None:
        copied = self.clone_authenticated_root("paper-policy-tamper")
        manifest = (
            copied / autonomy_runtime.PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        )
        document = json.loads(manifest.read_text(encoding="utf-8"))
        original = str(document["authority"]["live_money_execution"])
        replacement = "STRUCTURALLY_PERMITTED"
        self.assertEqual(len(original), len(replacement))
        document["authority"]["live_money_execution"] = replacement
        byte_sha256, content_sha256 = _reseal_json(manifest, document)
        self.assertEqual(7_681, manifest.stat().st_size)
        verify, observed = self.paper_identity_verifier(copied)
        with (
            patch.object(
                autonomy_runtime,
                "PINNED_PAPER_EXECUTION_AUTHORITY_BYTE_SHA256",
                byte_sha256,
            ),
            patch.object(
                autonomy_runtime,
                "PINNED_PAPER_EXECUTION_AUTHORITY_CONTENT_SHA256",
                content_sha256,
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "paper execution authority r1 policy differs",
            ),
        ):
            autonomy_runtime._load_paper_execution_authority_dependency(
                repository_root=copied
            )
        self.assertEqual([], observed)

    def test_frozen_strategy_accepts_exact_current_replacements(self) -> None:
        autonomy_runtime._verify_frozen_strategy_file_bindings(
            self.strategy_document,
            repository_root=self.clean_root,
            manifest_path=self.clean_root / STRATEGY_MANIFEST,
            amendment=self.amendment,
        )

    def test_frozen_strategy_rejects_malformed_binding_shapes(self) -> None:
        cases: list[tuple[str, dict[str, Any], str]] = []

        unavailable = copy.deepcopy(self.strategy_document)
        unavailable["source_bindings"] = []
        cases.append(("empty group", unavailable, "source_bindings are unavailable"))

        traversal = copy.deepcopy(self.strategy_document)
        traversal["source_bindings"][0]["path"] = "alpaca_bot/../escape.py"
        cases.append(("traversal", traversal, "binding path is invalid"))

        wrong_scope = copy.deepcopy(self.strategy_document)
        wrong_scope["source_bindings"][0]["path"] = "docs/not_source.py"
        cases.append(("wrong scope", wrong_scope, "leaves its fixed public scope"))

        bool_length = copy.deepcopy(self.strategy_document)
        bool_length["source_bindings"][0]["length_bytes"] = True
        cases.append(("boolean length", bool_length, "file binding is invalid"))

        for name, document, error in cases:
            with (
                self.subTest(case=name),
                self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
            ):
                autonomy_runtime._verify_frozen_strategy_file_bindings(
                    document,
                    repository_root=self.clean_root,
                    manifest_path=self.clean_root / STRATEGY_MANIFEST,
                    amendment=self.amendment,
                )

    def test_frozen_strategy_rejects_missing_and_tampered_bound_files(self) -> None:
        missing = self.clone_authenticated_root("strategy-bound-file-missing")
        missing_document = missing / "docs/STRATEGY_SPECIFICATION.md"
        missing_document.unlink()
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "sealed Strategy V1 bound file is unavailable or unsafe",
        ):
            autonomy_runtime._verify_frozen_strategy_file_bindings(
                self.strategy_document,
                repository_root=missing,
                manifest_path=missing / STRATEGY_MANIFEST,
                amendment=self.amendment,
            )

        tampered = self.clone_authenticated_root("strategy-bound-file-tamper")
        source = tampered / "alpaca_bot/fixture_io.py"
        source.write_bytes(source.read_bytes() + b"\n# test-only tamper\n")
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "sealed Strategy V1 bound file integrity did not verify",
        ):
            autonomy_runtime._verify_frozen_strategy_file_bindings(
                self.strategy_document,
                repository_root=tampered,
                manifest_path=tampered / STRATEGY_MANIFEST,
                amendment=self.amendment,
            )

    def test_frozen_strategy_rejects_incomplete_amendment_application(self) -> None:
        document = copy.deepcopy(self.strategy_document)
        for parent, group, relative in (
            key
            for key in autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
            if key[0] == "strategy_v1"
        ):
            del parent
            matches = [row for row in document[group] if row["path"] == relative]
            self.assertEqual(1, len(matches), relative)
            raw = self.clean_root.joinpath(*PurePosixPath(relative).parts).read_bytes()
            matches[0]["length_bytes"] = len(raw)
            matches[0]["sha256"] = hashlib.sha256(raw).hexdigest()

        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "sealed Strategy V1 source amendment application is incomplete",
        ):
            autonomy_runtime._verify_frozen_strategy_file_bindings(
                document,
                repository_root=self.clean_root,
                manifest_path=self.clean_root / STRATEGY_MANIFEST,
                amendment=self.amendment,
            )


if __name__ == "__main__":
    unittest.main()
