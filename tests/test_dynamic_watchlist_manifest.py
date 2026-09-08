from __future__ import annotations

import hashlib
import json
from pathlib import Path
import unittest

from alpaca_bot.autonomy_service import _verify_dynamic_cohort_capture_runtime_integrity
from alpaca_bot.autonomy_runtime import (
    PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
    PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
    load_frozen_strategy_manifest_binding,
    load_production_runtime_v9_binding,
    load_latest_current_bound_file,
)
from alpaca_bot.dynamic_capture_r7_pins import (
    DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS,
)
from alpaca_bot.dynamic_capture_r8_pins import (
    DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS,
)
from alpaca_bot.dynamic_capture_r9_pins import (
    DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS,
)
from alpaca_bot.dynamic_capture_r10_pins import (
    DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R10_PREDECESSOR_BYTE_SHA256,
    DYNAMIC_CAPTURE_R10_PREDECESSOR_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R10_PREDECESSOR_PATH,
    DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS,
)


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = (
    ROOT / "artifacts" / "research" / "dynamic_catalyst_watchlist_v10_manifest.json"
)
MANIFEST_BYTE_SHA256 = (
    "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b"
)
SPECIFICATION_SHA256 = (
    "375e14854c70f4429be9a233d0e7cacde929c7260b9e7afeb2a90de6c278bce9"
)
V10_LEDGER_RECORD_SHA256 = (
    "906f50b41bfddcdc3d1956985ef6e854b675778a7c69c5bb3b603740a15244f3"
)
CAPTURE_MANIFEST_BYTE_SHA256 = (
    "9d478fb9061c1bc79518503f493112250bfbddd0fa411a25ccacc760f4e350d2"
)
CAPTURE_SPECIFICATION_SHA256 = (
    "6eced6b7ccca4fc8d262acffb6eb2b527cc1b18d758ae101cb7afd553f3c2b05"
)
CAPTURE_LEDGER_RECORD_SHA256 = (
    "c92e1beae3b972c52fcd73945a408054ab601c92bafee0007006ff4f3198efae"
)
CAPTURE_SOURCE_AMENDMENT_BYTE_SHA256 = (
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3"
)
CAPTURE_SOURCE_AMENDMENT_CONTENT_SHA256 = (
    "92a290ffb582efe41e3319e829a1267ffd37c8163b9b2d3e0008af4464d48f4c"
)
CAPTURE_SOURCE_SUCCESSOR_BYTE_SHA256 = (
    "7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2"
)
CAPTURE_SOURCE_SUCCESSOR_CONTENT_SHA256 = (
    "a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97"
)
CAPTURE_SOURCE_R6_BYTE_SHA256 = (
    "769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c"
)
CAPTURE_SOURCE_R6_CONTENT_SHA256 = (
    "0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0"
)
CAPTURE_SOURCE_R7_BYTE_SHA256 = (
    "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"
)
CAPTURE_SOURCE_R7_CONTENT_SHA256 = (
    "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"
)
CAPTURE_SOURCE_R8_BYTE_SHA256 = (
    "387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f"
)
CAPTURE_SOURCE_R8_CONTENT_SHA256 = (
    "4eacaa9d92d5185754c621a801ce4288de03080ac6a88701a26e17e1ee2dacbd"
)
CAPTURE_SOURCE_R9_BYTE_SHA256 = (
    "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92"
)
CAPTURE_SOURCE_R9_CONTENT_SHA256 = (
    "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5"
)
CAPTURE_SOURCE_R10_BYTE_SHA256 = (
    "6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad"
)
CAPTURE_SOURCE_R10_CONTENT_SHA256 = (
    "647bea3457c1e907c43a2e355064f6481f6baec9ede968a2b4279801b32990ed"
)
CAPTURE_MANIFEST = (
    ROOT
    / "artifacts"
    / "research"
    / f"basic_iex_cohort_cutoff_capture_v1_manifest-{CAPTURE_MANIFEST_BYTE_SHA256}.json"
)
CAPTURE_SOURCE_AMENDMENT = (
    ROOT
    / "artifacts"
    / "research"
    / (
        "basic_iex_cohort_cutoff_capture_v1_source_amendment-"
        f"{CAPTURE_SOURCE_AMENDMENT_BYTE_SHA256}.json"
    )
)
CAPTURE_SOURCE_SUCCESSOR = (
    ROOT
    / "artifacts"
    / "research"
    / (
        "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-"
        f"{CAPTURE_SOURCE_SUCCESSOR_BYTE_SHA256}.json"
    )
)
CAPTURE_SOURCE_R6_GLOB = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-*.json"
)
CAPTURE_SOURCE_R7_GLOB = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260814_r7-*.json"
)
CAPTURE_SOURCE_R8_GLOB = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r8-*.json"
)
CAPTURE_SOURCE_R9_GLOB = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-*.json"
)
CAPTURE_SOURCE_R10_GLOB = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260825_r10-*.json"
)
R24_SUPERSEDED_DYNAMIC_PATHS = frozenset(
    {
        "alpaca_bot/autonomy_service.py",
        "alpaca_bot/dashboard.py",
        "alpaca_bot/live_dashboard.py",
        "alpaca_bot/static_guard.py",
        "pyproject.toml",
    }
)


def canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class DynamicWatchlistManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.r24_current_files = {
            path: load_latest_current_bound_file(
                repository_root=ROOT,
                relative_path=path,
            )
            for path in sorted(R24_SUPERSEDED_DYNAMIC_PATHS)
        }
        if set(cls.r24_current_files) != R24_SUPERSEDED_DYNAMIC_PATHS:
            raise AssertionError("r24 superseded dynamic path set differs")

    def setUp(self) -> None:
        self.document = json.loads(MANIFEST.read_text(encoding="utf-8"))
        self.capture_manifest = json.loads(CAPTURE_MANIFEST.read_text(encoding="utf-8"))
        self.capture_source_amendment = json.loads(
            CAPTURE_SOURCE_AMENDMENT.read_text(encoding="utf-8")
        )
        self.capture_source_successor = json.loads(
            CAPTURE_SOURCE_SUCCESSOR.read_text(encoding="utf-8")
        )
        r6_matches = sorted(
            (ROOT / "artifacts" / "research").glob(CAPTURE_SOURCE_R6_GLOB)
        )
        self.assertEqual(
            1,
            len(r6_matches),
            "expected exactly one additive dynamic-cohort r6 successor",
        )
        self.capture_source_r6_path = r6_matches[0]
        self.assertEqual(
            CAPTURE_SOURCE_R6_BYTE_SHA256,
            self.capture_source_r6_path.stem.rsplit("-", 1)[-1],
        )
        self.capture_source_r6 = json.loads(
            self.capture_source_r6_path.read_text(encoding="utf-8")
        )
        r7_matches = sorted(
            (ROOT / "artifacts" / "research").glob(CAPTURE_SOURCE_R7_GLOB)
        )
        self.assertEqual(
            1,
            len(r7_matches),
            "expected exactly one additive dynamic-cohort r7 successor",
        )
        self.capture_source_r7_path = r7_matches[0]
        self.assertEqual(
            CAPTURE_SOURCE_R7_BYTE_SHA256,
            self.capture_source_r7_path.stem.rsplit("-", 1)[-1],
        )
        self.capture_source_r7 = json.loads(
            self.capture_source_r7_path.read_text(encoding="utf-8")
        )
        r8_matches = sorted(
            (ROOT / "artifacts" / "research").glob(CAPTURE_SOURCE_R8_GLOB)
        )
        self.assertEqual(
            1,
            len(r8_matches),
            "expected exactly one additive dynamic-cohort r8 successor",
        )
        self.capture_source_r8_path = r8_matches[0]
        self.assertEqual(
            DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
            self.capture_source_r8_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R8_BYTE_SHA256,
            self.capture_source_r8_path.stem.rsplit("-", 1)[-1],
        )
        self.assertEqual(
            DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256,
            self.capture_source_r8_path.stem.rsplit("-", 1)[-1],
        )
        self.capture_source_r8 = json.loads(
            self.capture_source_r8_path.read_text(encoding="utf-8")
        )
        r9_matches = sorted(
            (ROOT / "artifacts" / "research").glob(CAPTURE_SOURCE_R9_GLOB)
        )
        self.assertEqual(
            1,
            len(r9_matches),
            "expected exactly one additive dynamic-cohort r9 successor",
        )
        self.capture_source_r9_path = r9_matches[0]
        self.assertEqual(
            DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
            self.capture_source_r9_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R9_BYTE_SHA256,
            self.capture_source_r9_path.stem.rsplit("-", 1)[-1],
        )
        self.assertEqual(
            DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256,
            self.capture_source_r9_path.stem.rsplit("-", 1)[-1],
        )
        self.capture_source_r9 = json.loads(
            self.capture_source_r9_path.read_text(encoding="utf-8")
        )
        r10_matches = sorted(
            (ROOT / "artifacts" / "research").glob(CAPTURE_SOURCE_R10_GLOB)
        )
        self.assertEqual(
            1,
            len(r10_matches),
            "expected exactly one additive dynamic-cohort r10 successor",
        )
        self.capture_source_r10_path = r10_matches[0]
        self.assertEqual(
            DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            self.capture_source_r10_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R10_BYTE_SHA256,
            self.capture_source_r10_path.stem.rsplit("-", 1)[-1],
        )
        self.assertEqual(
            DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
            self.capture_source_r10_path.stem.rsplit("-", 1)[-1],
        )
        self.capture_source_r10 = json.loads(
            self.capture_source_r10_path.read_text(encoding="utf-8")
        )

    def _apply_replacement_chain(
        self,
        *,
        path: str,
        initial_sha256: str,
        replacement_maps: tuple[dict[str, dict[str, object]], ...],
    ) -> str:
        effective_sha256 = initial_sha256
        for replacements in replacement_maps:
            replacement = replacements.get(path)
            if replacement is None:
                continue
            self.assertEqual(effective_sha256, replacement["prior_sha256"])
            effective_sha256 = str(replacement["effective_sha256"])
        return effective_sha256

    def _assert_current_or_historical_binding(
        self,
        *,
        path: str,
        historical_sha256: str,
        historical_length: int | None = None,
    ) -> None:
        raw = (ROOT / path).read_bytes()
        r24_current = self.r24_current_files.get(path)
        if r24_current is not None:
            self.assertEqual(r24_current, raw)
            return
        if historical_length is not None:
            self.assertEqual(historical_length, len(raw))
        self.assertEqual(historical_sha256, hashlib.sha256(raw).hexdigest())

    def test_manifest_has_expected_registered_identity_and_no_authority(self) -> None:
        self.assertEqual(
            "LIQUID_CATALYST_GAPUP_ORB30_LONG_V1", self.document["strategy_id"]
        )
        self.assertEqual(
            "PREMARKET_LIQUID_CATALYST_WATCHLIST_V1",
            self.document["selection_policy_id"],
        )
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", self.document["entry_parent"])
        self.assertEqual(
            "HUMAN_PRE_REGISTERED", self.document["registration"]["approval_origin"]
        )
        self.assertEqual("SHADOW_ONLY", self.document["authority"])
        self.assertEqual(
            "DISABLED",
            self.document["execution_authority"]["individual_stock_paper_orders"],
        )
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN", self.document["preserved_baseline"]["live_money"]
        )

    def test_specification_hash_excludes_only_integrity(self) -> None:
        material = dict(self.document)
        material.pop("integrity")
        self.assertEqual(
            SPECIFICATION_SHA256, hashlib.sha256(canonical(material)).hexdigest()
        )
        self.assertEqual(
            SPECIFICATION_SHA256, self.document["integrity"]["specification_sha256"]
        )

    def test_content_addressed_manifest_is_byte_identical(self) -> None:
        content_addressed = MANIFEST.with_name(
            f"dynamic_catalyst_watchlist_v10_manifest-{MANIFEST_BYTE_SHA256}.json"
        )
        self.assertEqual(MANIFEST.read_bytes(), content_addressed.read_bytes())
        self.assertEqual(
            MANIFEST_BYTE_SHA256,
            hashlib.sha256(content_addressed.read_bytes()).hexdigest(),
        )

    def test_every_bound_source_and_document_matches(self) -> None:
        replacements = {
            item["path"]: item
            for item in self.capture_manifest["source_binding_amendment"][
                "replacements_for_parent_source_bindings"
            ]
        }
        successor_replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r6_replacements = {
            item["path"]: item for item in self.capture_source_r6["replacements"]
        }
        r7_replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        for binding in (
            *self.document["source_bindings"],
            *self.document["document_bindings"],
        ):
            with self.subTest(path=binding["path"]):
                effective_sha256 = self._apply_replacement_chain(
                    path=binding["path"],
                    initial_sha256=binding["sha256"],
                    replacement_maps=(
                        replacements,
                        successor_replacements,
                        r6_replacements,
                        r7_replacements,
                        r8_replacements,
                        r9_replacements,
                        r10_replacements,
                    ),
                )
                self._assert_current_or_historical_binding(
                    path=binding["path"],
                    historical_sha256=effective_sha256,
                )

    def test_additive_capture_manifest_is_content_addressed_and_bound(self) -> None:
        self.assertEqual(
            CAPTURE_MANIFEST_BYTE_SHA256,
            hashlib.sha256(CAPTURE_MANIFEST.read_bytes()).hexdigest(),
        )
        material = dict(self.capture_manifest)
        integrity = material.pop("integrity")
        self.assertEqual(
            CAPTURE_SPECIFICATION_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SPECIFICATION_SHA256,
            integrity["specification_sha256"],
        )
        self.assertEqual(
            MANIFEST_BYTE_SHA256,
            self.capture_manifest["immutable_parent"]["manifest_byte_sha256"],
        )
        source_replacements = {
            item["path"]: item for item in self.capture_source_amendment["replacements"]
        }
        successor_replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r6_replacements = {
            item["path"]: item for item in self.capture_source_r6["replacements"]
        }
        r7_replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        # Authenticate the complete current chain first, then extend the frozen
        # r1-r10 assertion through its externally pinned additive successors.
        verified = _verify_dynamic_cohort_capture_runtime_integrity(ROOT)
        revisions = sorted(
            int(key.removeprefix("source_successor_r").removesuffix("_path"))
            for key in verified
            if key.startswith("source_successor_r")
            and key.endswith("_path")
            and key.removeprefix("source_successor_r").removesuffix("_path").isdigit()
            and int(key.removeprefix("source_successor_r").removesuffix("_path")) >= 11
        )
        self.assertTrue({11, 12, 13}.issubset(revisions))
        current_replacement_maps = []
        for revision in revisions:
            prefix = f"source_successor_r{revision}"
            raw = (ROOT / verified[f"{prefix}_path"]).read_bytes()
            self.assertEqual(
                verified[f"{prefix}_manifest_byte_sha256"],
                hashlib.sha256(raw).hexdigest(),
            )
            successor = json.loads(raw)
            current_replacement_maps.append(
                {item["path"]: item for item in successor["replacements"]}
            )
        for binding in self.capture_manifest["source_binding_amendment"][
            "implementation_bindings"
        ]:
            with self.subTest(path=binding["path"]):
                effective_sha256 = self._apply_replacement_chain(
                    path=binding["path"],
                    initial_sha256=binding["sha256"],
                    replacement_maps=(
                        source_replacements,
                        successor_replacements,
                        r6_replacements,
                        r7_replacements,
                        r8_replacements,
                        r9_replacements,
                        r10_replacements,
                        *current_replacement_maps,
                    ),
                )
                self._assert_current_or_historical_binding(
                    path=binding["path"],
                    historical_sha256=effective_sha256,
                )
        self.assertEqual(
            "HUMAN_DIRECTED_BROADENING_WITH_ENGINEERING_FIXED_COHORT",
            self.capture_manifest["registration"]["approval_origin"],
        )
        self.assertFalse(
            self.capture_manifest["registration"]["human_enumerated_exact_symbols"]
        )
        self.assertEqual(
            "BLOCKED_SEPARATE_TRIAL",
            self.capture_manifest["v10_boundary"]["full_market_v10_trial_status"],
        )
        self.assertEqual(0, self.capture_manifest["execution_authority"]["submissions"])

    def test_capture_source_amendment_is_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = CAPTURE_SOURCE_AMENDMENT.read_bytes()
        self.assertEqual(
            CAPTURE_SOURCE_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        material = dict(self.capture_source_amendment)
        integrity = material.pop("integrity")
        self.assertEqual(
            CAPTURE_SOURCE_AMENDMENT_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_AMENDMENT_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        predecessor = self.capture_source_amendment["immutable_predecessor"]
        self.assertEqual(
            CAPTURE_MANIFEST_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            CAPTURE_SPECIFICATION_SHA256,
            predecessor["specification_sha256"],
        )
        replacements = self.capture_source_amendment["replacements"]
        self.assertEqual(1, len(replacements))
        self.assertEqual("alpaca_bot/autonomy_service.py", replacements[0]["path"])
        authority = self.capture_source_amendment["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_successor_is_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = CAPTURE_SOURCE_SUCCESSOR.read_bytes()
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        material = dict(self.capture_source_successor)
        integrity = material.pop("integrity")
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        predecessor = self.capture_source_successor["immutable_predecessor"]
        self.assertEqual(
            CAPTURE_SOURCE_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r6_replacements = {
            item["path"]: item for item in self.capture_source_r6["replacements"]
        }
        r7_replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        self.assertEqual(
            {
                "alpaca_bot/autonomy_service.py",
                "alpaca_bot/dashboard.py",
                "alpaca_bot/live_dashboard.py",
                "pyproject.toml",
                "requirements-ci.lock",
            },
            set(replacements),
        )
        for path, replacement in replacements.items():
            with self.subTest(path=path):
                effective_replacement = replacement
                for downstream in (
                    r6_replacements,
                    r7_replacements,
                    r8_replacements,
                    r9_replacements,
                    r10_replacements,
                ):
                    downstream_replacement = downstream.get(path)
                    if downstream_replacement is None:
                        continue
                    self.assertEqual(
                        effective_replacement["effective_sha256"],
                        downstream_replacement["prior_sha256"],
                    )
                    effective_replacement = downstream_replacement
                self._assert_current_or_historical_binding(
                    path=path,
                    historical_length=effective_replacement["effective_length_bytes"],
                    historical_sha256=effective_replacement["effective_sha256"],
                )
        authority = self.capture_source_successor["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r6_is_unique_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = self.capture_source_r6_path.read_bytes()
        self.assertEqual(
            CAPTURE_SOURCE_R6_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        material = dict(self.capture_source_r6)
        integrity = material.pop("integrity")
        self.assertEqual(
            CAPTURE_SOURCE_R6_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R6_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        predecessor = self.capture_source_r6["immutable_predecessor"]
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR,
            ROOT / predecessor["path"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_SUCCESSOR_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        replacements = {
            item["path"]: item for item in self.capture_source_r6["replacements"]
        }
        self.assertEqual(
            {"alpaca_bot/autonomy_service.py", "alpaca_bot/live_dashboard.py"},
            set(replacements),
        )
        r5_replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r7_replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        for path, replacement in replacements.items():
            with self.subTest(path=path):
                self.assertEqual(
                    r5_replacements[path]["effective_sha256"],
                    replacement["prior_sha256"],
                )
                effective_replacement = replacement
                for downstream in (
                    r7_replacements,
                    r8_replacements,
                    r9_replacements,
                    r10_replacements,
                ):
                    downstream_replacement = downstream.get(path)
                    if downstream_replacement is None:
                        continue
                    self.assertEqual(
                        effective_replacement["effective_sha256"],
                        downstream_replacement["prior_sha256"],
                    )
                    effective_replacement = downstream_replacement
                self._assert_current_or_historical_binding(
                    path=path,
                    historical_length=effective_replacement["effective_length_bytes"],
                    historical_sha256=effective_replacement["effective_sha256"],
                )
        authority = self.capture_source_r6["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r7_is_unique_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = self.capture_source_r7_path.read_bytes()
        self.assertEqual(
            CAPTURE_SOURCE_R7_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        self.assertEqual(
            self.capture_source_r7_path.relative_to(ROOT).as_posix(),
            DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
        )
        self.assertEqual(
            CAPTURE_SOURCE_R7_BYTE_SHA256,
            DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256,
        )
        material = dict(self.capture_source_r7)
        integrity = material.pop("integrity")
        self.assertEqual(
            CAPTURE_SOURCE_R7_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R7_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R7_CONTENT_SHA256,
            DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256,
        )
        self.assertEqual(
            {
                "path": self.capture_source_r6_path.relative_to(ROOT).as_posix(),
                "manifest_byte_sha256": CAPTURE_SOURCE_R6_BYTE_SHA256,
                "content_sha256": CAPTURE_SOURCE_R6_CONTENT_SHA256,
            },
            self.capture_source_r7["immutable_predecessor"],
        )
        for carried_key in (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        ):
            self.assertEqual(
                self.capture_source_r6[carried_key],
                self.capture_source_r7[carried_key],
            )
        r5_replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r6_replacements = {
            item["path"]: item for item in self.capture_source_r6["replacements"]
        }
        replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        pinned_replacements = {
            pin.path: {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            for pin in DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS
        }
        self.assertEqual(replacements, pinned_replacements)
        self.assertEqual(
            {
                "alpaca_bot/autonomy_service.py",
                "alpaca_bot/dashboard.py",
                "alpaca_bot/static_guard.py",
            },
            set(replacements),
        )
        parent_replacements = {
            item["path"]: item
            for item in self.capture_manifest["source_binding_amendment"][
                "replacements_for_parent_source_bindings"
            ]
        }
        expected_priors = {
            "alpaca_bot/autonomy_service.py": r6_replacements[
                "alpaca_bot/autonomy_service.py"
            ]["effective_sha256"],
            "alpaca_bot/dashboard.py": r5_replacements["alpaca_bot/dashboard.py"][
                "effective_sha256"
            ],
            "alpaca_bot/static_guard.py": parent_replacements[
                "alpaca_bot/static_guard.py"
            ]["effective_sha256"],
        }
        for path, replacement in replacements.items():
            with self.subTest(path=path):
                self.assertEqual(expected_priors[path], replacement["prior_sha256"])
                effective_replacement = replacement
                r8_replacement = r8_replacements.get(path)
                if r8_replacement is not None:
                    self.assertEqual(
                        replacement["effective_sha256"],
                        r8_replacement["prior_sha256"],
                    )
                    effective_replacement = r8_replacement
                r9_replacement = r9_replacements.get(path)
                if r9_replacement is not None:
                    self.assertEqual(
                        effective_replacement["effective_sha256"],
                        r9_replacement["prior_sha256"],
                    )
                    effective_replacement = r9_replacement
                r10_replacement = r10_replacements.get(path)
                if r10_replacement is not None:
                    self.assertEqual(
                        effective_replacement["effective_sha256"],
                        r10_replacement["prior_sha256"],
                    )
                    effective_replacement = r10_replacement
                self._assert_current_or_historical_binding(
                    path=path,
                    historical_length=effective_replacement["effective_length_bytes"],
                    historical_sha256=effective_replacement["effective_sha256"],
                )
                self.assertEqual(
                    "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE",
                    replacement["scope"],
                )
        authority = self.capture_source_r7["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_TRADE", authority["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("DISABLED", authority["individual_stock_paper_orders"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r8_is_unique_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = self.capture_source_r8_path.read_bytes()
        self.assertEqual(
            CAPTURE_SOURCE_R8_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        self.assertEqual(
            DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
            self.capture_source_r8_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R8_BYTE_SHA256,
            DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256,
        )
        material = dict(self.capture_source_r8)
        integrity = material.pop("integrity")
        self.assertEqual(
            "basic-iex-cohort-cutoff-capture-source-amendment-v8",
            self.capture_source_r8["schema_version"],
        )
        self.assertEqual(
            (
                "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
                "amendment-20260824-r8"
            ),
            self.capture_source_r8["manifest_id"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R8_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            {
                "algorithm": "sha256",
                "canonicalization": (
                    "UTF-8 JSON sorted keys separators comma and colon "
                    "ensure_ascii false allow_nan false"
                ),
                "content_address": f"sha256:{CAPTURE_SOURCE_R8_CONTENT_SHA256}",
                "content_sha256": CAPTURE_SOURCE_R8_CONTENT_SHA256,
                "scope": "canonical_json_excluding_top_level_integrity",
            },
            integrity,
        )
        self.assertEqual(
            CAPTURE_SOURCE_R8_CONTENT_SHA256,
            DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256,
        )
        self.assertEqual(
            {
                "path": self.capture_source_r7_path.relative_to(ROOT).as_posix(),
                "manifest_byte_sha256": CAPTURE_SOURCE_R7_BYTE_SHA256,
                "content_sha256": CAPTURE_SOURCE_R7_CONTENT_SHA256,
            },
            self.capture_source_r8["immutable_predecessor"],
        )
        for carried_key in (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        ):
            self.assertEqual(
                self.capture_source_r7[carried_key],
                self.capture_source_r8[carried_key],
            )
        replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        pinned_replacements = {
            pin.path: {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            for pin in DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS
        }
        self.assertEqual(pinned_replacements, replacements)
        self.assertEqual(
            {
                "alpaca_bot/autonomy_service.py",
                "alpaca_bot/dashboard.py",
                "ops/autonomy/run_dynamic_cohort_capture.ps1",
                "pyproject.toml",
            },
            set(replacements),
        )
        r5_replacements = {
            item["path"]: item for item in self.capture_source_successor["replacements"]
        }
        r7_replacements = {
            item["path"]: item for item in self.capture_source_r7["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        implementation_bindings = {
            item["path"]: item
            for item in self.capture_manifest["source_binding_amendment"][
                "implementation_bindings"
            ]
        }
        expected_priors = {
            "alpaca_bot/autonomy_service.py": r7_replacements[
                "alpaca_bot/autonomy_service.py"
            ]["effective_sha256"],
            "alpaca_bot/dashboard.py": r7_replacements["alpaca_bot/dashboard.py"][
                "effective_sha256"
            ],
            "ops/autonomy/run_dynamic_cohort_capture.ps1": implementation_bindings[
                "ops/autonomy/run_dynamic_cohort_capture.ps1"
            ]["sha256"],
            "pyproject.toml": r5_replacements["pyproject.toml"]["effective_sha256"],
        }
        for path, replacement in replacements.items():
            with self.subTest(path=path):
                self.assertEqual(expected_priors[path], replacement["prior_sha256"])
                effective_replacement = replacement
                r9_replacement = r9_replacements.get(path)
                if r9_replacement is not None:
                    self.assertEqual(
                        replacement["effective_sha256"],
                        r9_replacement["prior_sha256"],
                    )
                    effective_replacement = r9_replacement
                r10_replacement = r10_replacements.get(path)
                if r10_replacement is not None:
                    self.assertEqual(
                        effective_replacement["effective_sha256"],
                        r10_replacement["prior_sha256"],
                    )
                    effective_replacement = r10_replacement
                self._assert_current_or_historical_binding(
                    path=path,
                    historical_length=effective_replacement["effective_length_bytes"],
                    historical_sha256=effective_replacement["effective_sha256"],
                )
                self.assertEqual(
                    "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE",
                    replacement["scope"],
                )
        authority = self.capture_source_r8["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_TRADE", authority["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("DISABLED", authority["individual_stock_paper_orders"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r8_lineage_discontinuity_fails_closed(self) -> None:
        source_row = self.capture_source_r8["replacements"][0]
        tampered_row = dict(source_row)
        tampered_row["prior_sha256"] = "0" * 64
        with self.assertRaises(AssertionError):
            self._apply_replacement_chain(
                path=str(source_row["path"]),
                initial_sha256=str(source_row["prior_sha256"]),
                replacement_maps=({str(source_row["path"]): tampered_row},),
            )

    def test_capture_source_r9_is_unique_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = self.capture_source_r9_path.read_bytes()
        self.assertEqual(CAPTURE_SOURCE_R9_BYTE_SHA256, hashlib.sha256(raw).hexdigest())
        self.assertEqual(
            DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
            self.capture_source_r9_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R9_BYTE_SHA256,
            DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256,
        )
        material = dict(self.capture_source_r9)
        integrity = material.pop("integrity")
        self.assertEqual(
            "basic-iex-cohort-cutoff-capture-source-amendment-v9",
            self.capture_source_r9["schema_version"],
        )
        self.assertEqual(
            (
                "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
                "amendment-20260824-r9"
            ),
            self.capture_source_r9["manifest_id"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R9_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R9_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R9_CONTENT_SHA256,
            DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256,
        )
        self.assertEqual(
            {
                "path": self.capture_source_r8_path.relative_to(ROOT).as_posix(),
                "manifest_byte_sha256": CAPTURE_SOURCE_R8_BYTE_SHA256,
                "content_sha256": CAPTURE_SOURCE_R8_CONTENT_SHA256,
            },
            self.capture_source_r9["immutable_predecessor"],
        )
        for carried_key in (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        ):
            self.assertEqual(
                self.capture_source_r8[carried_key],
                self.capture_source_r9[carried_key],
            )
        replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        pinned_replacements = {
            pin.path: {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            for pin in DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS
        }
        self.assertEqual(pinned_replacements, replacements)
        self.assertEqual({"alpaca_bot/autonomy_service.py"}, set(replacements))
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        replacement = replacements["alpaca_bot/autonomy_service.py"]
        self.assertEqual(
            r8_replacements["alpaca_bot/autonomy_service.py"]["effective_sha256"],
            replacement["prior_sha256"],
        )
        r10_replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        r10_service = r10_replacements["alpaca_bot/autonomy_service.py"]
        self.assertEqual(
            replacement["effective_sha256"], r10_service["prior_sha256"]
        )
        self._assert_current_or_historical_binding(
            path="alpaca_bot/autonomy_service.py",
            historical_length=r10_service["effective_length_bytes"],
            historical_sha256=r10_service["effective_sha256"],
        )
        authority = self.capture_source_r9["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r9_lineage_discontinuity_fails_closed(self) -> None:
        source_row = self.capture_source_r9["replacements"][0]
        tampered_row = dict(source_row)
        tampered_row["prior_sha256"] = "0" * 64
        with self.assertRaises(AssertionError):
            self._apply_replacement_chain(
                path=str(source_row["path"]),
                initial_sha256=str(source_row["prior_sha256"]),
                replacement_maps=({str(source_row["path"]): tampered_row},),
            )

    def test_capture_source_r10_is_unique_content_addressed_and_fail_closed(
        self,
    ) -> None:
        raw = self.capture_source_r10_path.read_bytes()
        self.assertEqual(CAPTURE_SOURCE_R10_BYTE_SHA256, hashlib.sha256(raw).hexdigest())
        self.assertEqual(
            DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            self.capture_source_r10_path.relative_to(ROOT).as_posix(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R10_BYTE_SHA256,
            DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
        )
        material = dict(self.capture_source_r10)
        integrity = material.pop("integrity")
        self.assertEqual(
            "basic-iex-cohort-cutoff-capture-source-amendment-v10",
            self.capture_source_r10["schema_version"],
        )
        self.assertEqual(
            (
                "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
                "amendment-20260825-r10"
            ),
            self.capture_source_r10["manifest_id"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R10_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            CAPTURE_SOURCE_R10_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        self.assertEqual(
            CAPTURE_SOURCE_R10_CONTENT_SHA256,
            DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256,
        )
        expected_predecessor = {
            "path": self.capture_source_r9_path.relative_to(ROOT).as_posix(),
            "manifest_byte_sha256": CAPTURE_SOURCE_R9_BYTE_SHA256,
            "content_sha256": CAPTURE_SOURCE_R9_CONTENT_SHA256,
        }
        self.assertEqual(expected_predecessor, self.capture_source_r10["immutable_predecessor"])
        self.assertEqual(expected_predecessor["path"], DYNAMIC_CAPTURE_R10_PREDECESSOR_PATH)
        self.assertEqual(
            expected_predecessor["manifest_byte_sha256"],
            DYNAMIC_CAPTURE_R10_PREDECESSOR_BYTE_SHA256,
        )
        self.assertEqual(
            expected_predecessor["content_sha256"],
            DYNAMIC_CAPTURE_R10_PREDECESSOR_CONTENT_SHA256,
        )
        for carried_key in (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        ):
            self.assertEqual(
                self.capture_source_r9[carried_key],
                self.capture_source_r10[carried_key],
            )
        replacements = {
            item["path"]: item for item in self.capture_source_r10["replacements"]
        }
        pinned_replacements = {
            pin.path: {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            for pin in DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS
        }
        self.assertEqual(pinned_replacements, replacements)
        self.assertEqual(
            {
                "alpaca_bot/autonomy_service.py",
                "alpaca_bot/dashboard.py",
                "pyproject.toml",
            },
            set(replacements),
        )
        r8_replacements = {
            item["path"]: item for item in self.capture_source_r8["replacements"]
        }
        r9_replacements = {
            item["path"]: item for item in self.capture_source_r9["replacements"]
        }
        expected_priors = {
            "alpaca_bot/autonomy_service.py": r9_replacements[
                "alpaca_bot/autonomy_service.py"
            ]["effective_sha256"],
            "alpaca_bot/dashboard.py": r8_replacements["alpaca_bot/dashboard.py"][
                "effective_sha256"
            ],
            "pyproject.toml": r8_replacements["pyproject.toml"][
                "effective_sha256"
            ],
        }
        for path, replacement in replacements.items():
            with self.subTest(path=path):
                self.assertEqual(expected_priors[path], replacement["prior_sha256"])
                self._assert_current_or_historical_binding(
                    path=path,
                    historical_length=replacement["effective_length_bytes"],
                    historical_sha256=replacement["effective_sha256"],
                )
        authority = self.capture_source_r10["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["capture_parameters_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("NO_TRADE", authority["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_capture_source_r10_lineage_discontinuity_fails_closed(self) -> None:
        source_row = self.capture_source_r10["replacements"][0]
        tampered_row = dict(source_row)
        tampered_row["prior_sha256"] = "0" * 64
        with self.assertRaises(AssertionError):
            self._apply_replacement_chain(
                path=str(source_row["path"]),
                initial_sha256=str(source_row["prior_sha256"]),
                replacement_maps=({str(source_row["path"]): tampered_row},),
            )

    def test_percentage_risk_audit_mapping_requires_a_separate_successor(
        self,
    ) -> None:
        mapping = self.capture_source_successor["percentage_risk_audit_mapping"]
        audit = json.loads(
            (ROOT / mapping["retained_audit_path"]).read_text(encoding="utf-8")
        )
        retained_hash = audit["snapshot_file_hashes"][
            "alpaca_bot/adaptive_governance.py"
        ]
        current_body = (ROOT / mapping["current_source_path"]).read_bytes()
        current_hash = hashlib.sha256(current_body).hexdigest()
        self.assertEqual(mapping["retained_snapshot_sha256"], retained_hash)
        self.assertNotEqual(mapping["current_source_sha256_at_review"], current_hash)
        self.assertEqual(
            current_body,
            load_latest_current_bound_file(
                repository_root=ROOT,
                relative_path=mapping["current_source_path"],
            ),
        )
        self.assertNotEqual(retained_hash, current_hash)
        self.assertFalse(mapping["hash_matches_retained_snapshot"])
        self.assertTrue(
            mapping["separate_successor_required_for_current_source_attestation"]
        )
        self.assertFalse(mapping["retained_audit_rewritten"])
        self.assertEqual(
            "NOT_CLAIMED_BY_THIS_AMENDMENT",
            mapping["current_source_attestation"],
        )

    def test_bound_sources_have_a_portable_checkout_eol_contract(self) -> None:
        attributes = {
            line.strip()
            for line in (ROOT / ".gitattributes")
            .read_text(encoding="utf-8")
            .splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
        self.assertIn("*.ps1 text eol=lf", attributes)
        self.assertIn("requirements.lock text eol=crlf", attributes)
        self.assertIn("requirements-ci.lock -text whitespace=cr-at-eol", attributes)
        self.assertNotIn("*.ps1 text eol=crlf", attributes)

    def test_lifetime_global_ledger_is_canonical_and_hash_chained(self) -> None:
        path = ROOT / "artifacts" / "research" / "strategy_experiment_ledger.jsonl"
        previous = None
        records = []
        for sequence, line in enumerate(
            path.read_bytes().splitlines(keepends=True), start=1
        ):
            record = json.loads(line)
            self.assertEqual(line, canonical(record) + b"\n")
            self.assertEqual(
                f"strategy_experiment_record_{sequence:06d}", record["record_id"]
            )
            self.assertEqual(previous, record["previous_record_sha256"])
            material = dict(record)
            observed = material.pop("record_sha256")
            self.assertEqual(observed, hashlib.sha256(canonical(material)).hexdigest())
            previous = observed
            records.append(record)
        v10_records = [
            record
            for record in records
            if record.get("record_sha256") == V10_LEDGER_RECORD_SHA256
        ]
        self.assertEqual(1, len(v10_records))
        v10 = v10_records[0]
        self.assertEqual("LIQUID_CATALYST_GAPUP_ORB30_LONG_V1", v10["trial_id"])
        self.assertEqual("NOT_EVALUATED", v10["result_status"])
        self.assertEqual(MANIFEST_BYTE_SHA256, v10["manifest_byte_sha256"])
        self.assertEqual(SPECIFICATION_SHA256, v10["specification_sha256"])
        capture_records = [
            record
            for record in records
            if record.get("record_sha256") == CAPTURE_LEDGER_RECORD_SHA256
        ]
        self.assertEqual(1, len(capture_records))
        capture = capture_records[0]
        self.assertEqual(
            "BASIC_IEX_ESTABLISHED_30_CUTOFF_CAPTURE_V1",
            capture["trial_id"],
        )
        self.assertEqual("NOT_EVALUATED", capture["result_status"])
        self.assertEqual(CAPTURE_MANIFEST_BYTE_SHA256, capture["manifest_byte_sha256"])
        self.assertEqual(CAPTURE_SPECIFICATION_SHA256, capture["specification_sha256"])
        self.assertEqual(
            "HUMAN_DIRECTED_BROADENING_WITH_ENGINEERING_FIXED_COHORT",
            capture["registration_origin"],
        )

    def test_entitlement_is_iex_only_and_promotion_ineligible(self) -> None:
        plan = self.document["data_plan"]
        self.assertEqual("IEX", plan["real_time_equity_feed"])
        self.assertEqual("IEX_ONLY", plan["scanner_data_status"])
        self.assertEqual("INELIGIBLE_DATA_COVERAGE", plan["promotion_eligibility"])

    def test_dynamic_lane_has_no_sizing_promotion_or_github_authority(self) -> None:
        governance = self.document["operational_governance"]
        execution = self.document["execution_authority"]
        self.assertEqual(
            "EXISTING_PERCENT_EQUITY_AND_PORTFOLIO_HEAT_CONTROLS_ONLY",
            governance["production_sizing_authority"],
        )
        self.assertEqual(
            "NONE_SHADOW_COUNTERFACTUAL_ONLY",
            execution["dynamic_stock_sizing_authority"],
        )
        self.assertEqual(
            "REQUIRED_NOT_PRESENT",
            execution["signed_individual_stock_promotion_receipt"],
        )
        self.assertFalse(execution["automatic_promotion"])
        self.assertEqual("NONE", execution["runtime_github_authority"])

    def test_private_material_is_explicitly_excluded(self) -> None:
        private = self.document["private_material"]
        self.assertFalse(private["credential_values_included"])
        self.assertFalse(private["private_files_read_or_hashed_for_manifest"])
        self.assertEqual({".env", "x application.txt"}, set(private["excluded_paths"]))

    def test_sealed_v1_and_v9_sources_still_match_their_manifests(self) -> None:
        v1_path = (
            ROOT / "artifacts" / "research" / "strategy_specification_v1_manifest.json"
        )
        v9_path = (
            ROOT
            / "artifacts"
            / "baselines"
            / "production_paper_runtime_v9_manifest.json"
        )
        self.assertEqual(
            PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            hashlib.sha256(v1_path.read_bytes()).hexdigest(),
        )
        self.assertEqual(
            PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            hashlib.sha256(v9_path.read_bytes()).hexdigest(),
        )
        load_frozen_strategy_manifest_binding(repository_root=ROOT)
        load_production_runtime_v9_binding(repository_root=ROOT)


if __name__ == "__main__":
    unittest.main()
