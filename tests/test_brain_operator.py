from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.brain_operator import (
    ATTRIBUTION_REPORT_SCHEMA,
    FRAMEWORK_DRAFT_SCHEMA,
    BrainOperatorSync,
    GrammarProposalInbox,
    load_campaign_search_prior,
    seal_operator_document,
)
from alpaca_bot.cli import build_parser
from alpaca_bot.evolution.campaign import CampaignConfig, run_market_evolution_campaign
from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import canonical_json
from alpaca_bot.evolution.grammar import default_grammar_genome
from alpaca_bot.evolution.worlds import WorldGenerationConfig


def _write_document(path: Path, document: dict[str, object]) -> None:
    path.write_text(
        canonical_json(document) + "\n",
        encoding="utf-8",
        newline="\n",
    )


class BrainOperatorProposalTests(unittest.TestCase):
    def test_valid_proposal_enters_next_campaign_with_zero_authority(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "proposal.json"
            _write_document(source, default_grammar_genome().to_payload())
            synced = BrainOperatorSync(root / "runtime").sync(proposals=(source,))
            self.assertEqual("SYNCED_DATA_ONLY", synced["status"])
            intake = GrammarProposalInbox(root / "runtime" / "brain").ingest_for_campaign(
                "nightly-2026-08-04"
            )
            self.assertEqual(1, len(intake.accepted_genomes))
            self.assertEqual(1, len(intake.accepted_receipt_sha256s))
            self.assertEqual(0, len(intake.rejected_receipt_sha256s))
            campaign = run_market_evolution_campaign(
                intake.accepted_genomes,
                tuple(
                    episode
                    for episode in build_demo_episodes()
                    if episode.split in {"train", "validation"}
                ),
                config=CampaignConfig(
                    generations=1,
                    population_size=2,
                    survivor_count=1,
                    world_count=1,
                    seed=804,
                ),
                world_config=WorldGenerationConfig(
                    as_of_utc=datetime(2026, 8, 4, tzinfo=UTC),
                    seed=804,
                    world_count=1,
                ),
            )
            self.assertIn(
                intake.accepted_genomes[0].genome_id,
                {item.genome_id for item in campaign.generations[0].population},
            )
            receipts = list((root / "runtime" / "brain" / "proposal_receipts").glob("*.json"))
            receipt = json.loads(receipts[0].read_text(encoding="utf-8"))
            self.assertEqual("ARENA_ENTRY_ONLY", receipt["proposal_authority"])
            self.assertEqual("NONE", receipt["paper_order_authority"])
            self.assertEqual("NONE", receipt["runtime_source_authority"])

    def test_tampered_content_addressed_proposal_is_rejected_with_durable_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "proposal.json"
            _write_document(source, default_grammar_genome().to_payload())
            synced = BrainOperatorSync(root / "runtime").sync(proposals=(source,))
            inbox_path = Path(synced["proposal_paths"][0])
            inbox_path.write_bytes(inbox_path.read_bytes() + b" ")
            intake = GrammarProposalInbox(root / "runtime" / "brain").ingest_for_campaign(
                "nightly-2026-08-05"
            )
            self.assertEqual((), intake.accepted_genomes)
            self.assertEqual(1, len(intake.rejected_receipt_sha256s))
            receipt_path = (
                root
                / "runtime"
                / "brain"
                / "proposal_receipts"
                / f"{intake.rejected_receipt_sha256s[0]}.json"
            )
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            self.assertEqual("REJECTED", receipt["disposition"])
            self.assertEqual("PROPOSAL_CONTENT_ADDRESS_MISMATCH", receipt["reason_code"])
            self.assertEqual(receipt_path.stem, hashlib.sha256(receipt_path.read_bytes()).hexdigest())


class BrainOperatorArchiveTests(unittest.TestCase):
    def test_cli_exposes_the_external_operator_sync_entry_point(self) -> None:
        parsed = build_parser().parse_args(
            ["--state-root", "runtime-test", "brain-operator-sync"]
        )
        self.assertEqual("brain-operator-sync", parsed.command)
        self.assertEqual("_command_brain_operator_sync", parsed.handler.__name__)

    def test_attribution_report_is_archived_and_only_changes_bounded_search_prior(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence = "1" * 64
            report = seal_operator_document(
                {
                    "schema_version": ATTRIBUTION_REPORT_SCHEMA,
                    "report_scope": "CAMPAIGN",
                    "subject_id": "campaign-2026-08-04",
                    "created_at_utc": "2026-08-04T23:00:00Z",
                    "source_evidence_sha256s": [evidence],
                    "summary": "Validation no-trade frequency supports broader filter exploration.",
                    "search_observations": [
                        {
                            "factor": "filter_composition",
                            "direction": "INCREASE_EXPLORATION",
                            "weight_bps": 1_000,
                            "evidence_sha256s": [evidence],
                        }
                    ],
                    "authority": {
                        "search_prior_only": True,
                        "arena_entry_authority": "NONE",
                        "paper_order_authority": "NONE",
                        "runtime_source_authority": "NONE",
                        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                    },
                }
            )
            source = root / "attribution.json"
            _write_document(source, report)
            BrainOperatorSync(root / "runtime").sync(attribution_reports=(source,))
            prior = load_campaign_search_prior(root / "runtime" / "brain")
            self.assertEqual(6_000, prior.compose_filter_weight)
            self.assertEqual(2_500, prior.mutate_sizing_weight)
            self.assertEqual(1, len(prior.source_report_sha256s))
            self.assertEqual("BOUNDED_GRAMMAR_MUTATION_PRIOR_ONLY", prior.to_payload()["authority"])

    def test_complete_draft_is_stored_but_never_applied(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repository_file = root / "framework.py"
            repository_file.write_text("SEALED = True\n", encoding="utf-8", newline="\n")
            output = "4 passed"
            draft = seal_operator_document(
                {
                    "schema_version": FRAMEWORK_DRAFT_SCHEMA,
                    "draft_id": "draft-gap-diagnosis",
                    "created_at_utc": "2026-08-04T23:30:00Z",
                    "summary": "Stage a reviewed fix for a repeated bounded fixture defect.",
                    "diff": "--- a/framework.py\n+++ b/framework.py\n@@\n-SEALED = True\n+SEALED = False\n",
                    "tests_run_transcript": [
                        {
                            "command": "python -m unittest tests.test_example -v",
                            "exit_code": 0,
                            "output_sha256": hashlib.sha256(output.encode("utf-8")).hexdigest(),
                            "output_tail": output,
                        }
                    ],
                    "amendment_prep": {
                        "proposed_revision": "r14",
                        "predecessor_manifest_sha256": "2" * 64,
                        "candidate_manifest_sha256": "3" * 64,
                        "authority_changes_declared": True,
                    },
                    "authority": {
                        "auto_apply": False,
                        "auto_merge": False,
                        "git_write_authority": "NONE",
                        "runtime_source_authority": "NONE",
                        "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
                        "paper_order_authority": "NONE",
                        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                    },
                }
            )
            source = root / "draft.json"
            _write_document(source, draft)
            result = BrainOperatorSync(root / "runtime").sync(drafts=(source,))
            self.assertEqual("SEALED = True\n", repository_file.read_text(encoding="utf-8"))
            self.assertEqual(0, result["source_files_modified"])
            self.assertEqual(0, result["git_writes"])
            self.assertEqual(1, len(result["draft_paths"]))
            stored = json.loads(Path(result["draft_paths"][0]).read_text(encoding="utf-8"))
            self.assertFalse(stored["authority"]["auto_apply"])
            self.assertEqual("EXPLICIT_HUMAN_ACTION_ONLY", stored["authority"]["activation"])

    def test_evidence_manifest_is_a_read_only_hash_inventory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary) / "runtime"
            evidence = state / "evolution" / "archive" / "campaign.json"
            evidence.parent.mkdir(parents=True)
            evidence.write_text("{}\n", encoding="utf-8", newline="\n")
            before = evidence.read_bytes()
            manifest = BrainOperatorSync(state).evidence_manifest()
            self.assertEqual("READ_ONLY_CONTENT_HASH_AND_PATH_INVENTORY", manifest["read_contract"])
            self.assertEqual(1, manifest["evidence_file_count"])
            self.assertEqual(before, evidence.read_bytes())
            self.assertEqual(0, manifest["network_calls"])
            self.assertEqual(0, manifest["broker_clients_constructed"])


if __name__ == "__main__":
    unittest.main()
