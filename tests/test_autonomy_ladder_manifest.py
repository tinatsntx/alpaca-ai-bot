from __future__ import annotations

import ast
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot import autonomy_ladder


ROOT = Path(__file__).resolve().parents[1]
MANIFEST_BYTE_SHA256 = (
    "5b0ca59eb7d29de12c96ee0f3551f79ddff9bd126fe9a47c47d6ab235cf82f06"
)
SPECIFICATION_SHA256 = (
    "a3852292357bf921c410184092ff98bc8d2f8d1019a07f313bf69725ec3235cb"
)
POLICY_DOCUMENT_SHA256 = (
    "14e96c22c30462394c436a0c4f1bd29540c0dc3e570bfded2594fb22e22d6557"
)
POLICY_MODULE_SHA256 = (
    "b1cd563706d45eb71d0f8583227ef773c1838556928cda62cbf4de7c7855e3d1"
)
POLICY_TESTS_SHA256 = (
    "6c2d9e6fe565946f7c6a1be147f59079d0dec47b47a1dca8d0da4c5a506dbcab"
)
EVALUATOR_POLICY_SHA256 = (
    "38b8848fc0be07e55fccb5ac6150d6f7cee92335d944a8ec2d41b0737887e38b"
)
PREVIOUS_LEDGER_RECORD_SHA256 = (
    "c92e1beae3b972c52fcd73945a408054ab601c92bafee0007006ff4f3198efae"
)
POLICY_LEDGER_RECORD_SHA256 = (
    "94957e83b3ba792b8db3b64d93e6e9f287af3ea0597aca37787bb8c0c754ec96"
)
MANIFEST = (
    ROOT
    / "artifacts"
    / "research"
    / f"autonomy_ladder_v1_manifest-{MANIFEST_BYTE_SHA256}.json"
)
LADDER_SOURCE_AMENDMENT_BYTE_SHA256 = (
    "1d15314983587340d99fc5b4b9323fa91779a720a0ac7967907a4c7a59b8c737"
)
LADDER_SOURCE_AMENDMENT_CONTENT_SHA256 = (
    "dd00f62cdd2dc69bc4a29d5f902f5b349382b196be83a61c66f3ad02f408ae1d"
)
LADDER_SOURCE_AMENDMENT = (
    ROOT
    / "artifacts"
    / "research"
    / (
        "autonomy_ladder_v1_source_amendment-"
        f"{LADDER_SOURCE_AMENDMENT_BYTE_SHA256}.json"
    )
)
LADDER_SOURCE_AMENDMENT_GLOB = "autonomy_ladder_v1_source_amendment-*.json"
FINAL_OPERATING_CONTRACT_LENGTH_BYTES = 7777
FINAL_OPERATING_CONTRACT_SHA256 = (
    "bb8987daa9c6271fcc9f99bf472e7270527393eb0827d7d529f897f455d55d8a"
)

EXPECTED_BINDINGS = {
    "docs/AUTONOMY_LADDER_V1.md": POLICY_DOCUMENT_SHA256,
    "alpaca_bot/autonomy_ladder.py": POLICY_MODULE_SHA256,
    "tests/test_autonomy_ladder.py": POLICY_TESTS_SHA256,
    "AGENTS.md": (
        "54b0d4a931939798bb26c00c2cf37628d3eda89be835b244d41763a89e64845d"
    ),
    "artifacts/research/strategy_specification_v1_manifest.json": (
        "0b88ceb355b187ac6d547e33a5627a349eef5510145bd5f6097014caae5f12e7"
    ),
    "artifacts/research/percentage_equity_risk_policy_v8_manifest.json": (
        "f9366c98bf099f125609f908aa2006eca0d330f1f32201f8ef64a33edf2069ca"
    ),
    "artifacts/baselines/production_paper_runtime_v9_manifest.json": (
        "8011857d891ad1c2cafef41a2dc9d5e87089bb2083db244e6c235cb2c47fb261"
    ),
    (
        "artifacts/baselines/"
        "strategy_v1_runtime_v9_source_amendment_20260723_r2.json"
    ): "c959c3052270f3bd9356766e75a090867dafb4d46a8478f62a01ad34bbbdd340",
    (
        "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-"
        "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json"
    ): "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b",
    (
        "artifacts/research/basic_iex_cohort_cutoff_capture_v1_manifest-"
        "9d478fb9061c1bc79518503f493112250bfbddd0fa411a25ccacc760f4e350d2.json"
    ): "9d478fb9061c1bc79518503f493112250bfbddd0fa411a25ccacc760f4e350d2",
    "docs/ADVANCEMENT_CRITERIA.md": (
        "082f385aaa2e6422c9d2236cad5ece52aca3f62c5420897f20498795347edabc"
    ),
}

EXPECTED_STAGE_ORDER = [
    "NO_TRADE",
    "LIVE_SHADOW",
    "PAPER_CANARY",
    "PAPER_STANDARD",
    "LIVE_CANARY_ELIGIBLE",
    "LIVE_MICRO",
    "LIVE_CANARY",
    "LIVE_BOUNDED",
    "LIVE_AUTONOMOUS_CEILING",
]

EXPECTED_RISKS = {
    "NO_TRADE": ("0", "0", "0", "0", None, None, 0, None, None),
    "LIVE_SHADOW": ("0", "0", "0", "0", None, None, 0, None, None),
    "PAPER_CANARY": (
        "0.0010",
        "0.0200",
        "0.0200",
        "0.0010",
        "0.0025",
        None,
        1,
        None,
        "V8_FIXED_FRACTIONAL_STOP_RISK",
    ),
    "PAPER_STANDARD": (
        "0.0025",
        "0.0500",
        "0.1000",
        "0.0050",
        "0.0100",
        "0.0075",
        2,
        None,
        "V8_FIXED_FRACTIONAL_STOP_RISK",
    ),
    "LIVE_CANARY_ELIGIBLE": (
        "0",
        "0",
        "0",
        "0",
        None,
        None,
        0,
        None,
        None,
    ),
    "LIVE_MICRO": (
        "0.0001",
        "0.0025",
        "0.0025",
        "0.0001",
        "0.0005",
        None,
        1,
        1,
        "LESSER_OF_25_USD_OR_0.0025_EQUITY",
    ),
    "LIVE_CANARY": (
        "0.00025",
        "0.0050",
        "0.0050",
        "0.00025",
        "0.0010",
        None,
        1,
        1,
        "0.0050_EQUITY",
    ),
    "LIVE_BOUNDED": (
        "0.0005",
        "0.0100",
        "0.0200",
        "0.0010",
        "0.0025",
        None,
        2,
        2,
        "0.0100_EQUITY",
    ),
    "LIVE_AUTONOMOUS_CEILING": (
        "0.0010",
        "0.0200",
        "0.0400",
        "0.0020",
        "0.0050",
        None,
        2,
        3,
        "0.0200_EQUITY",
    ),
}


def canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def load_ladder_source_amendment(repository_root: Path) -> dict[str, object]:
    directory = repository_root / "artifacts" / "research"
    expected_path = directory / LADDER_SOURCE_AMENDMENT.name
    candidates = sorted(directory.glob(LADDER_SOURCE_AMENDMENT_GLOB))
    if candidates != [expected_path]:
        raise ValueError("exactly one known ladder source amendment is required")
    raw = expected_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != LADDER_SOURCE_AMENDMENT_BYTE_SHA256:
        raise ValueError("ladder source amendment byte integrity did not verify")
    document = json.loads(raw)
    material = dict(document)
    integrity = material.pop("integrity", None)
    if not isinstance(integrity, dict):
        raise ValueError("ladder source amendment integrity is required")
    if (
        hashlib.sha256(canonical(material)).hexdigest()
        != LADDER_SOURCE_AMENDMENT_CONTENT_SHA256
        or integrity.get("content_sha256") != LADDER_SOURCE_AMENDMENT_CONTENT_SHA256
        or integrity.get("content_address")
        != f"sha256:{LADDER_SOURCE_AMENDMENT_CONTENT_SHA256}"
    ):
        raise ValueError("ladder source amendment content integrity did not verify")
    predecessor = document.get("immutable_predecessor")
    if predecessor != {
        "path": str(MANIFEST.relative_to(ROOT)).replace("\\", "/"),
        "manifest_byte_sha256": MANIFEST_BYTE_SHA256,
        "specification_sha256": SPECIFICATION_SHA256,
    }:
        raise ValueError("ladder source amendment predecessor did not verify")
    if hashlib.sha256((repository_root / predecessor["path"]).read_bytes()).hexdigest() != MANIFEST_BYTE_SHA256:
        raise ValueError("ladder source amendment predecessor bytes did not verify")
    replacements = document.get("replacements")
    if not isinstance(replacements, list) or len(replacements) != 1:
        raise ValueError("ladder source amendment requires exactly one replacement")
    replacement = replacements[0]
    if not isinstance(replacement, dict) or replacement != {
        "binding_group": "immutable_bindings",
        "role": "REPOSITORY_OPERATING_CONTRACT",
        "path": "AGENTS.md",
        "prior_length_bytes": 7023,
        "prior_sha256": EXPECTED_BINDINGS["AGENTS.md"],
        "effective_length_bytes": FINAL_OPERATING_CONTRACT_LENGTH_BYTES,
        "effective_sha256": FINAL_OPERATING_CONTRACT_SHA256,
        "scope": "OPERATING_CONTRACT_DOCUMENT_ONLY_NO_LADDER_POLICY_RISK_STRATEGY_OR_EXECUTION_AUTHORITY_CHANGE",
    }:
        raise ValueError("ladder source amendment replacement did not verify")
    final_bytes = (repository_root / replacement["path"]).read_bytes()
    if (
        len(final_bytes) != FINAL_OPERATING_CONTRACT_LENGTH_BYTES
        or hashlib.sha256(final_bytes).hexdigest()
        != FINAL_OPERATING_CONTRACT_SHA256
    ):
        raise ValueError("ladder source amendment effective bytes did not verify")
    return document


class AutonomyLadderManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.document = json.loads(MANIFEST.read_text(encoding="utf-8"))
        self.source_amendment = load_ladder_source_amendment(ROOT)

    def test_exactly_one_manifest_has_exact_byte_content_address(self) -> None:
        candidates = sorted(
            (ROOT / "artifacts" / "research").glob(
                "autonomy_ladder_v1_manifest-*.json"
            )
        )
        self.assertEqual([MANIFEST], candidates)
        raw = MANIFEST.read_bytes()
        self.assertEqual(MANIFEST_BYTE_SHA256, hashlib.sha256(raw).hexdigest())
        self.assertEqual(
            MANIFEST_BYTE_SHA256,
            MANIFEST.stem.removeprefix("autonomy_ladder_v1_manifest-"),
        )

    def test_specification_hash_excludes_only_top_level_integrity(self) -> None:
        material = dict(self.document)
        integrity = material.pop("integrity")
        observed = hashlib.sha256(canonical(material)).hexdigest()
        self.assertEqual(SPECIFICATION_SHA256, observed)
        self.assertEqual(SPECIFICATION_SHA256, integrity["specification_sha256"])
        self.assertEqual(
            EVALUATOR_POLICY_SHA256,
            integrity["evaluator_policy_sha256"],
        )

    def test_every_exact_binding_matches_current_bytes(self) -> None:
        bindings = {
            item["path"]: item for item in self.document["immutable_bindings"]
        }
        self.assertEqual(
            EXPECTED_BINDINGS,
            {path: item["sha256"] for path, item in bindings.items()},
        )
        replacement = self.source_amendment["replacements"][0]
        for path, expected in EXPECTED_BINDINGS.items():
            with self.subTest(path=path):
                raw = (ROOT / path).read_bytes()
                if path == replacement["path"]:
                    self.assertEqual(expected, replacement["prior_sha256"])
                    self.assertEqual(
                        bindings[path]["length_bytes"],
                        replacement["prior_length_bytes"],
                    )
                    self.assertEqual(
                        FINAL_OPERATING_CONTRACT_SHA256,
                        hashlib.sha256(raw).hexdigest(),
                    )
                    self.assertEqual(
                        FINAL_OPERATING_CONTRACT_LENGTH_BYTES, len(raw)
                    )
                else:
                    self.assertEqual(expected, hashlib.sha256(raw).hexdigest())
                    self.assertEqual(len(raw), bindings[path]["length_bytes"])

    def test_source_amendment_is_content_addressed_and_cannot_expand_authority(
        self,
    ) -> None:
        raw = LADDER_SOURCE_AMENDMENT.read_bytes()
        self.assertEqual(
            LADDER_SOURCE_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        material = dict(self.source_amendment)
        integrity = material.pop("integrity")
        self.assertEqual(
            LADDER_SOURCE_AMENDMENT_CONTENT_SHA256,
            hashlib.sha256(canonical(material)).hexdigest(),
        )
        self.assertEqual(
            LADDER_SOURCE_AMENDMENT_CONTENT_SHA256,
            integrity["content_sha256"],
        )
        self.assertEqual(
            f"sha256:{LADDER_SOURCE_AMENDMENT_CONTENT_SHA256}",
            integrity["content_address"],
        )
        self.assertEqual(
            {
                "path": str(MANIFEST.relative_to(ROOT)).replace("\\", "/"),
                "manifest_byte_sha256": MANIFEST_BYTE_SHA256,
                "specification_sha256": SPECIFICATION_SHA256,
            },
            self.source_amendment["immutable_predecessor"],
        )
        authority = self.source_amendment["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["ladder_policy_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("NO_TRADE", authority["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual(0, authority["broker_clients"])
        self.assertEqual(0, authority["order_intents"])
        self.assertEqual(0, authority["submissions"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        self.assertEqual("NONE", authority["runtime_github_authority"])
        self.assertIn(
            f"!{LADDER_SOURCE_AMENDMENT.relative_to(ROOT).as_posix()}",
            (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines(),
        )

    def _copy_ladder_source_amendment_fixture(self, repository_root: Path) -> Path:
        for source in (MANIFEST, LADDER_SOURCE_AMENDMENT, ROOT / "AGENTS.md"):
            destination = repository_root / source.relative_to(ROOT)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(source.read_bytes())
        return repository_root / LADDER_SOURCE_AMENDMENT.relative_to(ROOT)

    def test_source_amendment_rejects_byte_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            repository_root = Path(temporary)
            amendment = self._copy_ladder_source_amendment_fixture(repository_root)
            amendment.write_bytes(amendment.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "byte integrity"):
                load_ladder_source_amendment(repository_root)

    def test_source_amendment_rejects_missing_or_ambiguous_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            repository_root = Path(temporary)
            amendment = self._copy_ladder_source_amendment_fixture(repository_root)
            amendment.unlink()
            with self.assertRaisesRegex(ValueError, "exactly one"):
                load_ladder_source_amendment(repository_root)
        with tempfile.TemporaryDirectory() as temporary:
            repository_root = Path(temporary)
            amendment = self._copy_ladder_source_amendment_fixture(repository_root)
            duplicate = amendment.with_name(
                "autonomy_ladder_v1_source_amendment-" + "0" * 64 + ".json"
            )
            duplicate.write_bytes(amendment.read_bytes())
            with self.assertRaisesRegex(ValueError, "exactly one"):
                load_ladder_source_amendment(repository_root)

    def test_frozen_approval_baseline_and_evaluator_hash_are_exact(self) -> None:
        registration = self.document["registration"]
        self.assertEqual(
            "HUMAN_OWNER_PREAUTHORIZED_AUTOMATION",
            registration["approval_origin"],
        )
        self.assertEqual(
            "2026-07-23T18:07:46.355599-05:00",
            registration["approved_at_local"],
        )
        self.assertEqual("America/Chicago", registration["approved_time_zone"])
        self.assertEqual(
            "2026-07-23T23:07:46.355599Z",
            registration["approved_at_utc"],
        )
        self.assertFalse(registration["qualifying_results_evaluated_before_freeze"])
        self.assertEqual("FROZEN_V1", self.document["specification_status"])
        self.assertEqual("NOT_EVALUATED", self.document["result_status"])
        self.assertEqual(
            "52743cf009fc28083728e4bdb6f763485b109ac4",
            self.document["source_revision"]["pre_freeze_baseline_commit"],
        )
        self.assertEqual(
            EVALUATOR_POLICY_SHA256,
            self.document["evaluator_equivalence"]["policy_sha256"],
        )
        self.assertEqual(
            EVALUATOR_POLICY_SHA256,
            autonomy_ladder.AUTONOMY_LADDER_V1_POLICY_SHA256,
        )

    def test_all_stages_and_risk_ceilings_are_frozen(self) -> None:
        policy = self.document["frozen_policy"]
        self.assertEqual(EXPECTED_STAGE_ORDER, policy["stage_order"])
        stages = {item["stage"]: item for item in policy["stages"]}
        self.assertEqual(set(EXPECTED_STAGE_ORDER), set(stages))
        for stage, expected in EXPECTED_RISKS.items():
            risk = stages[stage]["risk"]
            actual = (
                risk["risk_per_trade_pct"],
                risk["max_position_notional_pct"],
                risk["gross_exposure_pct"],
                risk["max_total_open_risk_pct"],
                risk["hard_daily_loss_pct"],
                risk["soft_daily_loss_pct"],
                risk["max_open_positions"],
                risk["max_round_trips_per_session"],
                risk["max_order_notional"],
            )
            with self.subTest(stage=stage):
                self.assertEqual(expected, actual)
                module_ceiling = autonomy_ladder.RISK_CEILINGS[
                    autonomy_ladder.AutonomyStage(stage)
                ]
                self.assertEqual(
                    Decimal(risk["risk_per_trade_pct"]),
                    module_ceiling.risk_per_trade_pct,
                )
                self.assertEqual(
                    Decimal(risk["max_position_notional_pct"]),
                    module_ceiling.max_position_notional_pct,
                )
                self.assertEqual(
                    Decimal(risk["gross_exposure_pct"]),
                    module_ceiling.gross_exposure_pct,
                )
                self.assertEqual(
                    Decimal(risk["max_total_open_risk_pct"]),
                    module_ceiling.max_total_open_risk_pct,
                )

    def test_all_four_live_drawdown_mappings_are_exact(self) -> None:
        observed = self.document["frozen_policy"]["automatic_demotion"][
            "live_drawdown_demotion"
        ]
        self.assertEqual(
            {
                "LIVE_MICRO": {
                    "at_or_above": "0.0050",
                    "target": "LIVE_CANARY_ELIGIBLE",
                },
                "LIVE_CANARY": {
                    "at_or_above": "0.0100",
                    "target": "LIVE_MICRO",
                },
                "LIVE_BOUNDED": {
                    "at_or_above": "0.0200",
                    "target": "LIVE_CANARY",
                },
                "LIVE_AUTONOMOUS_CEILING": {
                    "at_or_above": "0.0200",
                    "target": "LIVE_BOUNDED",
                },
            },
            observed,
        )

    def test_frozen_policy_has_every_required_structural_section(self) -> None:
        policy = self.document["frozen_policy"]
        self.assertEqual(
            {
                "historical_strategy_evidence",
                "real_time_shadow_evidence",
                "paper_canary_to_standard",
                "paper_standard_to_live_canary_eligible",
                "live_canary_eligible_to_live_micro",
                "live_promotions",
            },
            set(policy["gates"]),
        )
        self.assertEqual(
            "ALPACA_IEX",
            policy["data_assumptions"]["current_execution_feed"],
        )
        shared = policy["shared_execution_constraints"]
        self.assertEqual(
            "ACCOUNT_EQUITY_NOT_BUYING_POWER",
            shared["risk_denominator"],
        )
        self.assertEqual("FIXED_FRACTIONAL_STOP_RISK", shared["sizing_method"])
        self.assertEqual(
            "MINIMUM_OF_25_USD_AND_0.0025_TIMES_EQUITY_CROSSOVER_10000_USD",
            shared["effective_order_caps"]["LIVE_MICRO"],
        )
        evidence = policy["evidence_semantics"]
        self.assertTrue(
            evidence["independent_evidence_authority_attestation_required"]
        )
        self.assertEqual(15, evidence["operational_health_maximum_age_minutes"])
        continuity = policy["receipt_chain_continuity"]
        self.assertTrue(continuity["chain_id_required"])
        self.assertTrue(continuity["integer_chain_sequence_required"])
        self.assertEqual(
            "CLASSIFICATION_ONLY_NOT_VALID_FUTURE_HEAD",
            continuity["failed_continuity_receipt_authority"],
        )
        projected_loss = policy["v8_projected_daily_loss"]
        self.assertEqual(
            "GREATER_THAN_OR_EQUAL",
            projected_loss["hard_breach_operator"],
        )
        self.assertEqual(
            "0.0100_INCLUSIVE_SESSION_LATCH",
            projected_loss["paper_standard_hard_threshold"],
        )
        self.assertEqual(
            1000,
            policy["gates"]["historical_strategy_evidence"][
                "exact_matched_random_seed_count"
            ],
        )
        self.assertEqual(
            ["optimistic", "base", "stressed", "severe"],
            policy["cost_assumptions"]["required_scenarios"],
        )
        self.assertEqual(
            10,
            len(policy["ai_and_automation"]["permitted_roles"]),
        )
        self.assertEqual(
            13,
            len(policy["ai_and_automation"]["hard_prohibitions"]),
        )
        self.assertEqual(8, len(policy["known_limitations"]))
        self.assertIn("degraded_session_definition", policy["automatic_demotion"])
        self.assertIn("paper_v8_drawdown", policy["automatic_demotion"])
        self.assertIn("rolling_performance", policy["automatic_demotion"])
        self.assertEqual(
            "POSITIVE_INFINITY_FOR_THIS_DEMOTION_TEST_ONLY",
            policy["automatic_demotion"]["rolling_performance"][
                "positive_gross_profit_and_zero_gross_loss"
            ],
        )
        self.assertEqual(10, len(policy["automatic_demotion"]["fixed_precedence"]))
        recovery = policy["automatic_demotion"]["paper_v8_drawdown"]
        self.assertEqual(
            5,
            recovery["clearance_requirements"][
                "distinct_strictly_later_source_attested_clean_reconciled_closed_sessions"
            ],
        )
        self.assertEqual(
            "FAIL_CLOSED",
            recovery[
                "reset_truncation_duplicate_reorder_same_session_credit_or_nonpaper_advancement"
            ],
        )
        self.assertIn(
            "ACTIVE_ENTRY_LOCK_SESSION",
            policy["automatic_promotion"]["receipt_fields"],
        )

    def test_manifest_and_evaluator_grant_no_live_authority(self) -> None:
        boundary = self.document["repository_boundary"]
        self.assertEqual("PAPER_ONLY", boundary["current_repository_authority"])
        self.assertEqual("ABSENT", boundary["live_endpoint"])
        self.assertEqual("ABSENT_AND_NOT_ACCEPTED", boundary["live_credentials"])
        self.assertEqual("ABSENT_AND_FORBIDDEN", boundary["live_route"])
        self.assertEqual("FORBIDDEN", boundary["live_money_execution"])
        self.assertEqual("STRUCTURALLY_IMPOSSIBLE", boundary["current_runtime_activation"])
        self.assertEqual("NO_TRADE", boundary["adaptive_champion"])
        self.assertEqual(0, boundary["evaluator_broker_clients"])
        self.assertEqual(0, boundary["evaluator_order_intents"])
        self.assertEqual(0, boundary["evaluator_order_submissions"])
        self.assertEqual(0, boundary["orders_authorized_by_manifest"])
        self.assertEqual("NONE", boundary["runtime_github_authority"])
        self.assertFalse(self.document["private_material"]["credential_values_included"])

    def test_evaluator_imports_and_capability_tokens_stay_pure(self) -> None:
        source = (ROOT / "alpaca_bot" / "autonomy_ladder.py").read_text(
            encoding="utf-8"
        )
        tree = ast.parse(source)
        imports = {
            alias.name.split(".", 1)[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        imports.update(
            node.module.split(".", 1)[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module is not None
        )
        self.assertEqual(
            {
                "__future__",
                "dataclasses",
                "datetime",
                "decimal",
                "enum",
                "hashlib",
                "json",
                "re",
                "types",
                "typing",
            },
            imports,
        )
        forbidden_imports = {
            "alpaca",
            "alpaca_bot",
            "asyncio",
            "http",
            "httpx",
            "os",
            "pathlib",
            "requests",
            "socket",
            "sqlite3",
            "subprocess",
            "urllib",
        }
        self.assertTrue(imports.isdisjoint(forbidden_imports))
        call_names = {
            node.func.id
            if isinstance(node.func, ast.Name)
            else node.func.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, (ast.Name, ast.Attribute))
        }
        forbidden_calls = {
            "TradingClient",
            "StockHistoricalDataClient",
            "cancel_order",
            "close_all_positions",
            "close_position",
            "connect",
            "getenv",
            "open",
            "replace_order",
            "submit_order",
            "system",
            "urlopen",
        }
        self.assertTrue(call_names.isdisjoint(forbidden_calls))
        for token in (
            "https://",
            "api.alpaca.markets",
            "paper-api.alpaca.markets",
            "APCA_API_KEY_ID",
            "APCA_API_SECRET_KEY",
        ):
            with self.subTest(token=token):
                self.assertNotIn(token, source)

    def test_lifetime_ledger_is_canonical_hash_chained_and_registered(self) -> None:
        ledger = (
            ROOT / "artifacts" / "research" / "strategy_experiment_ledger.jsonl"
        )
        previous = None
        records = []
        for sequence, line in enumerate(
            ledger.read_bytes().splitlines(keepends=True),
            start=1,
        ):
            record = json.loads(line)
            self.assertEqual(line, canonical(record) + b"\n")
            self.assertEqual(
                f"strategy_experiment_record_{sequence:06d}",
                record["record_id"],
            )
            self.assertEqual(previous, record["previous_record_sha256"])
            material = dict(record)
            observed = material.pop("record_sha256")
            self.assertEqual(
                observed,
                hashlib.sha256(canonical(material)).hexdigest(),
            )
            previous = observed
            records.append(record)
        self.assertIn(
            POLICY_LEDGER_RECORD_SHA256,
            {record["record_sha256"] for record in records},
        )
        registered = [
            record
            for record in records
            if record["record_id"] == "strategy_experiment_record_000004"
        ]
        self.assertEqual(1, len(registered))
        record = registered[0]
        self.assertEqual("POLICY_REGISTERED", record["record_type"])
        self.assertEqual("NOT_EVALUATED", record["result_status"])
        self.assertEqual(
            "HUMAN_OWNER_PREAUTHORIZED_AUTOMATION",
            record["registration_origin"],
        )
        self.assertEqual(
            PREVIOUS_LEDGER_RECORD_SHA256,
            record["previous_record_sha256"],
        )
        self.assertEqual(MANIFEST_BYTE_SHA256, record["manifest_byte_sha256"])
        self.assertEqual(SPECIFICATION_SHA256, record["specification_sha256"])
        self.assertEqual(
            POLICY_DOCUMENT_SHA256,
            record["policy_document_sha256"],
        )
        self.assertEqual(
            POLICY_MODULE_SHA256,
            record["policy_evaluator_sha256"],
        )
        self.assertEqual(
            EVALUATOR_POLICY_SHA256,
            record["evaluator_policy_sha256"],
        )
        self.assertEqual(POLICY_LEDGER_RECORD_SHA256, record["record_sha256"])
        self.assertEqual(0, record["orders_authorized"])
        self.assertEqual("ABSENT", record["live_endpoint"])
        self.assertEqual("ABSENT_AND_NOT_ACCEPTED", record["live_credentials"])
        self.assertEqual("FORBIDDEN", record["live_money_execution"])


if __name__ == "__main__":
    unittest.main()
