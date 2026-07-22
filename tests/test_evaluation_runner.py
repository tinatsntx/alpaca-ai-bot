from __future__ import annotations

from contextlib import redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import alpaca_bot.evaluation_runner as evaluation_runner
from alpaca_bot.evaluation_bundle import (
    DEFAULT_CRITERIA_PATH,
    DEFAULT_PROTOCOL_PATH,
    parameter_variant_registration_sha256,
)
from alpaca_bot.evaluation_runner import (
    EXPERIMENT_LEDGER_GENESIS_SHA256,
    INPUT_ARTIFACT_TYPE,
    INPUT_SCHEMA_VERSION,
    POPULATION_MANIFEST_ARTIFACT_TYPE,
    POPULATION_MANIFEST_SCHEMA_VERSION,
    QUALIFICATION_ARTIFACT_TYPE,
    QUALIFICATION_SCHEMA_VERSION,
    SPLIT_MANIFEST_ARTIFACT_TYPE,
    VARIANT_ARTIFACT_TYPE,
    VARIANT_SCHEMA_VERSION,
    EvaluationRunnerError,
    load_evaluation_input_manifest,
    load_latest_evaluation,
    main,
    publish_evaluation_input_manifest,
    run_evaluation,
)
from alpaca_bot.strategy_edge import protocol_document_sha256


UTC = timezone.utc
SOURCE_FIXTURE = Path(__file__).parent / "fixtures" / "replay_session.json"
AUTHORITY = {
    "provider_access": "NONE",
    "broker_access": "NONE",
    "order_authority": "NO_TRADE",
    "adaptive_model_authority": "SHADOW_ONLY",
    "strategy_edge": "NO_EDGE_CLAIM",
    "automatic_promotion": False,
    "live_money_execution": "FORBIDDEN",
}
ZERO_ACTIVITY = {
    "provider_calls": 0,
    "broker_clients_constructed": 0,
    "order_intents_created": 0,
    "client_order_ids_created": 0,
    "submissions": 0,
    "cancellations": 0,
    "replacements": 0,
    "position_mutations": 0,
}


def canonical_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def content_file(root: Path, prefix: str, value: object) -> tuple[Path, str]:
    raw = canonical_bytes(value)
    digest = hashlib.sha256(raw).hexdigest()
    path = root / f"{prefix}-{digest}.json"
    path.write_bytes(raw)
    return path, digest


def content_jsonl_file(
    root: Path,
    prefix: str,
    records: list[dict[str, object]],
) -> tuple[Path, str]:
    raw = b"".join(canonical_bytes(record) for record in records)
    digest = hashlib.sha256(raw).hexdigest()
    path = root / f"{prefix}-{digest}.jsonl"
    path.write_bytes(raw)
    return path, digest


def canonical_value_sha256(value: object) -> str:
    return hashlib.sha256(canonical_bytes(value)[:-1]).hexdigest()


def authority_hashes() -> tuple[str, str]:
    protocol = json.loads(DEFAULT_PROTOCOL_PATH.read_text(encoding="utf-8"))
    return (
        protocol_document_sha256(protocol),
        hashlib.sha256(DEFAULT_CRITERIA_PATH.read_bytes()).hexdigest(),
    )


def fixture_document(*, suffix: str = "") -> dict[str, object]:
    document = json.loads(SOURCE_FIXTURE.read_text(encoding="utf-8"))
    if suffix:
        document["run_id"] = f"run_evaluation_runner_{suffix}"
        document["correlation_id"] = f"corr_evaluation_runner_{suffix}"
    return document


def fixture_document_for_symbol(symbol: str, *, suffix: str) -> dict[str, object]:
    document = fixture_document(suffix=suffix)
    if symbol == "SPY":
        return document
    return json.loads(json.dumps(document).replace('"SPY"', f'"{symbol}"'))


def fixture_document_for_date(session_date: str, *, suffix: str) -> dict[str, object]:
    document = fixture_document(suffix=suffix)
    original_date = str(document["session"]["date"])  # type: ignore[index]
    return json.loads(json.dumps(document).replace(original_date, session_date))


def captured_fixture_document_for_date(
    session_date: str,
    *,
    suffix: str,
) -> dict[str, object]:
    document = fixture_document_for_date(session_date, suffix=suffix)
    for raw_event in document["events"]:  # type: ignore[index]
        event = raw_event
        if event["event_type"] not in {"bar", "quote"}:
            continue
        source_material = {
            "event_id": event["event_id"],
            "event_type": event["event_type"],
            "payload": event["payload"],
        }
        event["payload"]["source_record_sha256"] = canonical_value_sha256(  # type: ignore[index]
            source_material
        )
        if event["event_type"] == "bar":
            event["payload"]["bar_origin"] = "OBSERVED_PROVIDER_BAR"  # type: ignore[index]
    return document


def historical_capture_manifest_file(
    root: Path,
    fixture_document_value: dict[str, object],
    fixture_ref: dict[str, str],
    *,
    transform=None,
) -> tuple[Path, dict[str, str]]:
    session_date = fixture_document_value["session"]["date"]  # type: ignore[index]
    symbol = fixture_document_value["strategy"]["universe"][0]  # type: ignore[index]
    session_open = f"{session_date}T13:30:00Z"
    session_close = f"{session_date}T20:00:00Z"
    bar_hashes = [
        event["payload"]["source_record_sha256"]
        for event in fixture_document_value["events"]  # type: ignore[index]
        if event["event_type"] == "bar"
    ]
    quote_hashes = [
        event["payload"]["source_record_sha256"]
        for event in fixture_document_value["events"]  # type: ignore[index]
        if event["event_type"] == "quote"
    ]
    raw_quote_hash = hashlib.sha256(
        b"".join(bytes.fromhex(value) for value in quote_hashes)
    ).hexdigest()
    quote_receipts: list[dict[str, object]] = []
    for index in range(13):
        start_hour = 13 + ((30 + 30 * index) // 60)
        start_minute = (30 + 30 * index) % 60
        end_minutes = 30 + 30 * (index + 1)
        end_hour = 13 + (end_minutes // 60)
        end_minute = end_minutes % 60
        accepted = len(quote_hashes) if index == 0 else 0
        quote_receipts.append(
            {
                "index": index,
                "request_start_at_utc": (
                    f"{session_date}T{start_hour:02d}:{start_minute:02d}:00Z"
                ),
                "request_end_at_utc": (
                    f"{session_date}T{end_hour:02d}:{end_minute:02d}:00Z"
                ),
                "pages_read": 1,
                "pagination_complete": True,
                "provider_event_count": accepted,
                "accepted_regular_hours_quote_count": accepted,
                "boundary_duplicates_discarded": 0,
                "excluded_at_global_end": 0,
                "selected_quote_count": accepted,
                "accepted_record_hashes_sha256": (
                    raw_quote_hash if accepted else hashlib.sha256(b"").hexdigest()
                ),
                "accepted_record_hashes_digest_contract": (
                    "sha256_fixed_32_byte_record_hash_sequence_v1"
                ),
            }
        )
    implementation_files = {
        filename: hashlib.sha256(filename.encode("utf-8")).hexdigest()
        for filename in (
            "data.py",
            "fixture_io.py",
            "historical_capture.py",
            "live_shadow.py",
            "market_calendar.py",
            "market_data_adapter.py",
            "replay.py",
            "scalable_historical_capture.py",
            "strategy.py",
        )
    }
    strategy_policy = {
        "contract": "strategy_v1_imputed_bar_no_trade_v1",
        "opening_range_imputation": "NO_TRADE",
        "candidate_anchor_imputation": "NO_TRADE",
        "target_plus_prior_5_feature_window_imputation": "NO_TRADE",
        "imputed_bar_as_executable_mark": "FORBIDDEN",
        "trailing_imputation_as_exit_mark": "FORBIDDEN",
        "automatic_strategy_promotion": False,
    }
    gap_policy = {
        "contract": "alpaca_omitted_bar_causal_normalization_v2",
        "bar_origin_values": ["OBSERVED_PROVIDER_BAR", "IMPUTED_NO_PROVIDER_BAR"],
        "absence_confirmation_delay_seconds": 60,
        "maximum_total_imputed_bars": 120,
        "maximum_consecutive_imputed_bars": 10,
        "maximum_imputed_fraction_bps": 3000,
        "first_interval_gap_policy": "FAIL_CLOSED",
        "strategy_data_quality_policy": strategy_policy,
    }
    bar_gap_fill = {
        "contract": "alpaca_omitted_bar_causal_normalization_v2",
        "policy_sha256": canonical_value_sha256(gap_policy),
        "official_provider_semantics_reference": (
            "https://docs.alpaca.markets/us/docs/market-data-faq"
        ),
        "provider_semantics": "no_provider_bar_emitted_for_zero_eligible_ohlcv",
        "method": "prior_observed_close_ohlc_zero_volume_continuity_record",
        "causal_prior_only": True,
        "bar_origin_values": ["OBSERVED_PROVIDER_BAR", "IMPUTED_NO_PROVIDER_BAR"],
        "absence_confirmation_delay_seconds": 60,
        "first_interval_gap_policy": "FAIL_CLOSED",
        "maximum_total_imputed_bars": 120,
        "maximum_consecutive_imputed_bars": 10,
        "maximum_imputed_fraction_bps": 3000,
        "provider_response_bar_count": len(bar_hashes),
        "provider_bar_count": len(bar_hashes),
        "normalized_bar_count": len(bar_hashes),
        "imputed_bar_count": 0,
        "maximum_observed_consecutive_imputed_bars": 0,
        "observed_imputed_fraction_bps": 0,
        "excluded_at_global_end_bar_count": 0,
        "excluded_at_global_end_bars": [],
        "excluded_at_global_end_bars_sha256": hashlib.sha256(
            canonical_bytes([])
        ).hexdigest(),
        "provider_record_sha256": bar_hashes,
        "provider_record_hashes_sha256": canonical_value_sha256(bar_hashes),
        "normalized_record_sha256": bar_hashes,
        "normalized_record_hashes_sha256": canonical_value_sha256(bar_hashes),
        "imputed_intervals": [],
        "imputed_intervals_sha256": hashlib.sha256(canonical_bytes([])).hexdigest(),
        "strategy_data_quality_policy": strategy_policy,
        "strategy_data_quality_policy_sha256": canonical_value_sha256(strategy_policy),
        "known_limitation": "synthetic test capture lineage",
    }
    implementation_material = {
        "contract": "semantic_python_file_sha256_map_v1",
        "files_sha256": implementation_files,
    }
    manifest: dict[str, object] = {
        "schema_version": 1,
        "capture_schema_version": "alpaca-historical-capture-v3",
        "artifact_type": "alpaca_historical_replay_fixture_manifest",
        "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
        "claims": {
            "historical_reconstruction": True,
            "live_observation": False,
            "paper_session_observation": False,
            "paper_orders": False,
            "paper_fills": False,
            "provider_order_mutation": False,
        },
        "fixture": {
            "filename": fixture_ref["path"],
            "sha256": fixture_ref["sha256"],
            "schema_version": 2,
            "event_count": len(fixture_document_value["events"]),  # type: ignore[arg-type]
            "model_id": fixture_document_value["model_id"],
        },
        "request": {
            "session_date": session_date,
            "symbol": symbol,
            "feed": "iex",
            "bars_start_at_utc": session_open,
            "bars_end_at_utc": session_close,
            "quotes_start_at_utc": session_open,
            "quotes_end_at_utc": session_close,
        },
        "provider": {
            "name": "Alpaca",
            "endpoints": {
                "official_calendar": "https://paper-api.alpaca.markets/v2/calendar",
                "historical_bars": (
                    f"https://data.alpaca.markets/v2/stocks/{symbol}/bars"
                ),
                "historical_quotes": (
                    f"https://data.alpaca.markets/v2/stocks/{symbol}/quotes"
                ),
            },
            "http_methods": ["GET"],
            "bar_adjustment": "raw",
        },
        "calendar": {
            "calendar_name": "XNYS",
            "calendar_version": "official_fixture_1",
            "source": "test_official_calendar",
            "checksum": hashlib.sha256(f"calendar:{session_date}".encode()).hexdigest(),
            "session_checksum": hashlib.sha256(
                f"session:{session_date}".encode()
            ).hexdigest(),
            "open_at_utc": session_open,
            "close_at_utc": session_close,
            "is_early_close": False,
        },
        "fixed_bounds": {
            "bars_pagination_complete": True,
            "quotes_pagination_complete": True,
            "quote_capture_scope": "full_official_regular_session",
            "opening_range_seconds": 1800,
            "bar_interval_seconds": 60,
            "signal_expiry_seconds": 300,
            "quote_chunk_count": 13,
            "quotes_pages_read": 13,
        },
        "availability_assumption": {
            "version": "historical-reconstruction-fixed-latency-v3"
        },
        "feature_derivation": {"causal_closed_inputs_only": True},
        "source_events": {
            "bars": {
                "count": len(bar_hashes),
                "record_sha256": bar_hashes,
                "record_hashes_sha256": canonical_value_sha256(bar_hashes),
            },
            "quotes": {
                "returned_regular_hours_count": len(quote_hashes),
                "selected_count": len(quote_hashes),
                "discarded_by_downsampling_or_cap": 0,
                "all_record_hashes_sha256": raw_quote_hash,
                "all_record_hashes_digest_contract": (
                    "sha256_fixed_32_byte_record_hash_sequence_v1"
                ),
                "selected_record_sha256": quote_hashes,
                "selected_record_hashes_sha256": canonical_value_sha256(
                    quote_hashes
                ),
            },
        },
        "capture_transport": {
            "mode": "CHUNKED_INCREMENTAL_IEX_QUOTES_V1",
            "implementation_sha256": hashlib.sha256(
                canonical_bytes(implementation_material)
            ).hexdigest(),
            "implementation_hash_contract": "semantic_python_file_sha256_map_v1",
            "implementation_files_sha256": implementation_files,
            "base_capture_module_sha256": implementation_files[
                "historical_capture.py"
            ],
            "market_data_adapter_sha256": implementation_files[
                "market_data_adapter.py"
            ],
            "bar_gap_fill": bar_gap_fill,
            "quote_chunk_seconds": 1800,
            "quote_chunk_count": 13,
            "quote_chunk_coverage_contract": (
                "inclusive_requests_global_event_id_boundary_dedup_v1"
            ),
            "quote_chunks": quote_receipts,
            "quote_chunks_sha256": hashlib.sha256(
                canonical_bytes(quote_receipts)
            ).hexdigest(),
            "raw_provider_pages_read": 13,
            "raw_regular_hours_quote_count": len(quote_hashes),
            "raw_record_hashes_sha256": raw_quote_hash,
            "raw_record_hashes_digest_contract": (
                "sha256_fixed_32_byte_record_hash_sequence_v1"
            ),
            "http_methods": ["GET"],
            "broker_clients_constructed": 0,
            "provider_writes": 0,
            "orders_submitted": 0,
        },
    }
    if transform is not None:
        transform(manifest)
    path, digest = content_file(root, "capture", manifest)
    return path, {"path": path.name, "sha256": digest}


def registered_variant_file(
    root: Path,
    *,
    access_transform=None,
    ledger_transform=None,
) -> Path:
    registration_values = {
        "variant_id": "max_spread_plus_10_v1",
        "parameter_name": "max_spread_bps",
        "direction": "plus_10_percent",
        "registered_at_utc": datetime(2026, 7, 21, 18, tzinfo=UTC),
    }
    registration_payload_sha256 = parameter_variant_registration_sha256(
        **registration_values
    )
    ledger_lines = (
        Path(__file__).parents[1]
        / "artifacts"
        / "research"
        / "strategy_experiment_ledger.jsonl"
    ).read_text(encoding="utf-8").splitlines()
    genesis = json.loads(ledger_lines[0])
    self_hash = genesis.pop("record_sha256")
    assert self_hash == EXPERIMENT_LEDGER_GENESIS_SHA256
    assert canonical_value_sha256(genesis) == self_hash
    genesis["record_sha256"] = self_hash
    variant_record: dict[str, object] = {
        "ledger_schema_version": "strategy-experiment-ledger-v1",
        "ledger_scope": "LIFETIME_GLOBAL",
        "record_id": "strategy_experiment_record_000002",
        "record_type": "PARAMETER_VARIANT_REGISTERED",
        "recorded_at_utc": "2026-07-21T18:00:00Z",
        "previous_record_sha256": self_hash,
        "record_hash_scope": "canonical_json_excluding_record_sha256",
        "registration_origin": "HUMAN_PRE_REGISTERED",
        "variant_id": registration_values["variant_id"],
        "parameter_name": registration_values["parameter_name"],
        "direction": registration_values["direction"],
        "registration_payload_sha256": registration_payload_sha256,
        "population_accessed_before_registration": False,
        "split_accessed_before_registration": False,
        "results_observed_before_registration": False,
        "result_status": "NOT_EVALUATED",
    }
    if access_transform is not None:
        access_transform(variant_record)
    variant_record["record_sha256"] = canonical_value_sha256(variant_record)
    records = [genesis, variant_record]
    if ledger_transform is not None:
        ledger_transform(records)
    ledger_path, ledger_sha256 = content_jsonl_file(root, "ledger", records)
    variant_document = {
        "schema_version": VARIANT_SCHEMA_VERSION,
        "artifact_type": VARIANT_ARTIFACT_TYPE,
        "variant_id": registration_values["variant_id"],
        "parameter_name": registration_values["parameter_name"],
        "direction": registration_values["direction"],
        "registered_at_utc": "2026-07-21T18:00:00Z",
        "ledger_entry_sha256": registration_payload_sha256,
        "registration_origin": "HUMAN_PRE_REGISTERED",
        "ledger_scope": "LIFETIME_GLOBAL",
        "results_observed_before_registration": False,
        "experiment_ledger": {
            "path": ledger_path.name,
            "sha256": ledger_sha256,
        },
        "ledger_record_sha256": variant_record["record_sha256"],
        "ledger_sequence": 2,
    }
    variant_path, _ = content_file(root, "variant", variant_document)
    return variant_path


def input_document(
    fixture_references: list[dict[str, str]],
    *,
    qualification: dict[str, str] | None = None,
    variants: list[dict[str, str]] | None = None,
) -> dict[str, object]:
    protocol_hash, criteria_hash = authority_hashes()
    return {
        "schema_version": INPUT_SCHEMA_VERSION,
        "artifact_type": INPUT_ARTIFACT_TYPE,
        "protocol_sha256": protocol_hash,
        "criteria_sha256": criteria_hash,
        "evaluator_implementation_sha256": (
            evaluation_runner.evaluator_implementation_sha256()
        ),
        "authority": dict(AUTHORITY),
        "fixtures": sorted(
            fixture_references, key=lambda item: (item["sha256"], item["path"])
        ),
        "qualification_evidence": qualification,
        "registered_parameter_variants": sorted(
            variants or [], key=lambda item: (item["sha256"], item["path"])
        ),
    }


def write_manifest(root: Path, document: dict[str, object]) -> Path:
    raw = canonical_bytes(document)
    digest = hashlib.sha256(raw).hexdigest()
    path = root / f"evaluation-input-{digest}.json"
    path.write_bytes(raw)
    return path


def fixture_reference(root: Path, document: dict[str, object]) -> tuple[Path, dict[str, str]]:
    path, digest = content_file(root, "fixture", document)
    return path, {"path": path.name, "sha256": digest}


def qualification_files(
    root: Path,
    fixture_rows: list[tuple[dict[str, object], dict[str, str]]],
    *,
    split_transform=None,
    qualification_transform=None,
    capture_transform=None,
) -> tuple[Path, Path, Path]:
    ordered = sorted(
        fixture_rows,
        key=lambda row: (
            row[0]["session"]["date"],  # type: ignore[index]
            row[0]["strategy"]["universe"][0],  # type: ignore[index]
            row[1]["sha256"],
        ),
    )
    capture_references = {
        reference["sha256"]: historical_capture_manifest_file(
            root,
            document,
            reference,
            transform=capture_transform,
        )[1]
        for document, reference in ordered
    }
    population_document = {
        "schema_version": POPULATION_MANIFEST_SCHEMA_VERSION,
        "artifact_type": POPULATION_MANIFEST_ARTIFACT_TYPE,
        "fixtures": [
            {
                "fixture_sha256": reference["sha256"],
                "session_date": document["session"]["date"],  # type: ignore[index]
                "symbol": document["strategy"]["universe"][0],  # type: ignore[index]
                "capture_manifest": capture_references[reference["sha256"]],
            }
            for document, reference in ordered
        ],
    }
    population_path, population_sha256 = content_file(
        root,
        "population",
        population_document,
    )
    assignments = [
        {
            "fixture_sha256": reference["sha256"],
            "partition": (
                "untouched_oos" if index == len(ordered) - 1 else "walk_forward_oos"
            ),
            "fold_id": None if index == len(ordered) - 1 else "fold_01",
        }
        for index, (_, reference) in enumerate(ordered)
    ]
    split_document = {
        "schema_version": 1,
        "artifact_type": SPLIT_MANIFEST_ARTIFACT_TYPE,
        "population_manifest_sha256": population_sha256,
        "purge_minutes": 30,
        "embargo_minutes": 30,
        "assignments": assignments,
    }
    if split_transform is not None:
        split_transform(split_document)
    split_path, split_sha256 = content_file(root, "split", split_document)
    _, criteria_hash = authority_hashes()
    population_hashes = [reference["sha256"] for _, reference in ordered]
    qualification_document = {
        "schema_version": QUALIFICATION_SCHEMA_VERSION,
        "artifact_type": QUALIFICATION_ARTIFACT_TYPE,
        "population_manifest": {
            "path": population_path.name,
            "sha256": population_sha256,
        },
        "split_manifest": {"path": split_path.name, "sha256": split_sha256},
        "criteria_sha256": criteria_hash,
        "denominator_fixture_sha256s": population_hashes,
        "oos_fixture_sha256s": population_hashes,
        "untouched_fixture_sha256s": [population_hashes[-1]],
        "fold_assignments": [
            {
                "fixture_sha256": row["fixture_sha256"],
                "fold_id": row["fold_id"],
            }
            for row in assignments
            if row["partition"] == "walk_forward_oos"
        ],
        "integrity_violations": [],
        "post_hoc_changes": [],
    }
    if qualification_transform is not None:
        qualification_transform(qualification_document)
    qualification_path, _ = content_file(
        root,
        "qualification",
        qualification_document,
    )
    return qualification_path, population_path, split_path


class EvaluationRunnerTests(unittest.TestCase):
    def test_public_manifest_api_round_trips_idempotently_and_sorts_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = root / "inputs"
            nested = inputs / "fixtures"
            nested.mkdir(parents=True)
            first_path, _ = content_file(
                nested,
                "fixture",
                fixture_document_for_symbol("SPY", suffix="publish_spy"),
            )
            second_path, _ = content_file(
                nested,
                "fixture",
                fixture_document_for_symbol("QQQ", suffix="publish_qqq"),
            )

            first = publish_evaluation_input_manifest(
                inputs, (second_path, first_path)
            )
            second = publish_evaluation_input_manifest(
                inputs, (first_path, second_path)
            )
            loaded = load_evaluation_input_manifest(first)

            self.assertEqual(first, second)
            self.assertEqual(first.read_bytes(), canonical_bytes(json.loads(first.read_bytes())))
            self.assertIn(hashlib.sha256(first.read_bytes()).hexdigest(), first.name)
            self.assertEqual(2, len(loaded.sessions))
            document = json.loads(first.read_bytes())
            self.assertEqual(
                sorted(
                    document["fixtures"],
                    key=lambda item: (item["sha256"], item["path"]),
                ),
                document["fixtures"],
            )
            self.assertTrue(
                all(item["path"].startswith("fixtures/") for item in document["fixtures"])
            )

    def test_public_manifest_api_rejects_outside_noncanonical_and_hardlinked_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = root / "inputs"
            inputs.mkdir()
            outside, _ = content_file(root, "fixture", fixture_document())
            with self.assertRaises(EvaluationRunnerError) as outside_error:
                publish_evaluation_input_manifest(inputs, (outside,))
            self.assertEqual("PATH_ESCAPE", outside_error.exception.reason_code)

            pretty_document = fixture_document(suffix="pretty")
            pretty_raw = (json.dumps(pretty_document, indent=2) + "\n").encode("utf-8")
            pretty_hash = hashlib.sha256(pretty_raw).hexdigest()
            pretty_path = inputs / f"fixture-{pretty_hash}.json"
            pretty_path.write_bytes(pretty_raw)
            with self.assertRaises(EvaluationRunnerError) as canonical_error:
                publish_evaluation_input_manifest(inputs, (pretty_path,))
            self.assertEqual("NONCANONICAL_JSON", canonical_error.exception.reason_code)

            source, source_hash = content_file(
                inputs, "source", fixture_document(suffix="hardlinked_publish")
            )
            hardlink = inputs / f"fixture-{source_hash}.json"
            os.link(source, hardlink)
            with self.assertRaises(EvaluationRunnerError) as hardlink_error:
                publish_evaluation_input_manifest(inputs, (hardlink,))
            self.assertEqual("DIRECT_FILE_REQUIRED", hardlink_error.exception.reason_code)

    def test_publishes_deterministic_content_addressed_broker_free_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = root / "inputs"
            inputs.mkdir()
            _, reference = fixture_reference(inputs, fixture_document())
            manifest = write_manifest(inputs, input_document([reference]))
            state_root = root / "state"

            first = run_evaluation(manifest, state_root)
            first_bytes = first.artifact_path.read_bytes()
            second = run_evaluation(manifest, state_root)

            self.assertEqual(first, second)
            self.assertEqual(first_bytes, second.artifact_path.read_bytes())
            self.assertEqual(first.artifact_sha256, hashlib.sha256(first_bytes).hexdigest())
            self.assertIn(first.artifact_sha256, first.artifact_path.name)
            self.assertEqual(first.bundle_sha256, first.bundle_sha256.lower())

            artifact = json.loads(first_bytes)
            self.assertEqual(first_bytes, canonical_bytes(artifact))
            self.assertEqual(AUTHORITY, artifact["authority"])
            self.assertEqual(ZERO_ACTIVITY, artifact["activity"])
            bundle = artifact["bundle"]
            self.assertEqual("NO_EDGE_CLAIM", bundle["edge_status"])
            self.assertEqual("SHADOW_ONLY", bundle["adaptive_model_authority"])
            self.assertEqual("FORBIDDEN", bundle["live_money_execution"])
            self.assertFalse(bundle["automatic_promotion"])
            for field in (
                "broker_clients_constructed",
                "order_intents_created",
                "client_order_ids_created",
                "submissions",
                "cancellations",
                "replacements",
                "position_mutations",
            ):
                self.assertEqual(0, bundle[field])

            pointer_bytes = first.latest_pointer_path.read_bytes()
            pointer = json.loads(pointer_bytes)
            self.assertEqual(pointer_bytes, canonical_bytes(pointer))
            self.assertEqual(first.artifact_sha256, pointer["artifact_sha256"])
            self.assertEqual(first.bundle_sha256, pointer["bundle_sha256"])
            self.assertEqual(
                first.evaluator_implementation_sha256,
                pointer["evaluator_implementation_sha256"],
            )
            self.assertEqual(
                f"artifacts/{first.artifact_path.name}",
                pointer["artifact_relative_path"],
            )
            self.assertEqual(AUTHORITY, pointer["authority"])
            self.assertEqual(ZERO_ACTIVITY, pointer["activity"])
            self.assertEqual(first, load_latest_evaluation(state_root))

            stdout = io.StringIO()
            with redirect_stdout(stdout):
                exit_code = main(
                    [
                        "--manifest",
                        str(manifest),
                        "--state-root",
                        str(state_root),
                    ]
                )
            summary = json.loads(stdout.getvalue())
            self.assertEqual(0, exit_code)
            self.assertEqual("COMPLETED", summary["status"])
            self.assertEqual(first.artifact_sha256, summary["artifact_sha256"])
            self.assertEqual("NO_EDGE_CLAIM", summary["strategy_edge"])
            self.assertFalse(summary["automatic_promotion"])
            self.assertEqual(0, summary["broker_clients_constructed"])
            self.assertEqual(0, summary["order_mutations"])
            self.assertEqual(
                first.evaluator_implementation_sha256,
                summary["evaluator_implementation_sha256"],
            )
            self.assertNotIn(str(root), stdout.getvalue())

            pointer_hardlink = root / "latest-hardlink.json"
            os.link(first.latest_pointer_path, pointer_hardlink)
            with self.assertRaises(EvaluationRunnerError) as pointer_error:
                load_latest_evaluation(state_root)
            self.assertEqual("DIRECT_FILE_REQUIRED", pointer_error.exception.reason_code)
            pointer_hardlink.unlink()

            first.artifact_path.write_bytes(first_bytes + b" ")
            with self.assertRaises(EvaluationRunnerError) as artifact_error:
                load_latest_evaluation(state_root)
            self.assertEqual("ARTIFACT_HASH_MISMATCH", artifact_error.exception.reason_code)
            first.artifact_path.write_bytes(first_bytes)

    def test_implementation_change_invalidates_cache_and_republishes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = root / "inputs"
            inputs.mkdir()
            fixture_path, _ = content_file(
                inputs,
                "fixture",
                fixture_document(suffix="implementation_change"),
            )
            first_manifest = publish_evaluation_input_manifest(inputs, (fixture_path,))
            state_root = root / "state"
            first = run_evaluation(first_manifest, state_root)

            changed_implementation = "f" * 64
            with patch(
                "alpaca_bot.evaluation_runner.evaluator_implementation_sha256",
                return_value=changed_implementation,
            ):
                second_manifest = publish_evaluation_input_manifest(
                    inputs, (fixture_path,)
                )
                second = run_evaluation(second_manifest, state_root)

                self.assertNotEqual(first_manifest, second_manifest)
                self.assertNotEqual(first.artifact_sha256, second.artifact_sha256)
                self.assertEqual(
                    changed_implementation,
                    second.evaluator_implementation_sha256,
                )
                self.assertEqual(second, load_latest_evaluation(state_root))

    def test_rejects_tampered_fixture_before_replay(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            fixture, reference = fixture_reference(inputs, fixture_document())
            manifest = write_manifest(inputs, input_document([reference]))
            tampered = fixture_document(suffix="tampered")
            fixture.write_bytes(canonical_bytes(tampered))

            with self.assertRaisesRegex(EvaluationRunnerError, "hash does not match") as raised:
                load_evaluation_input_manifest(manifest)
            self.assertEqual("CONTENT_HASH_MISMATCH", raised.exception.reason_code)

    def test_rejects_path_escape_and_cli_output_stays_sanitized(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = root / "inputs"
            inputs.mkdir()
            _, digest = content_file(root, "fixture", fixture_document())
            reference = {
                "path": f"../fixture-{digest}.json",
                "sha256": digest,
            }
            manifest = write_manifest(inputs, input_document([reference]))

            output = io.StringIO()
            with redirect_stdout(output):
                code = main(
                    [
                        "--manifest",
                        str(manifest),
                        "--state-root",
                        str(root / "state"),
                    ]
                )
            payload = json.loads(output.getvalue())
            self.assertEqual(2, code)
            self.assertEqual("FAILED_SAFE", payload["status"])
            self.assertEqual("PATH_ESCAPE", payload["reason_code"])
            self.assertEqual("NO_EDGE_CLAIM", payload["strategy_edge"])
            self.assertEqual(0, payload["broker_clients_constructed"])
            self.assertEqual(0, payload["order_mutations"])
            self.assertNotIn(str(root), output.getvalue())

    def test_rejects_hardlink_reference(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, digest = content_file(root, "source", fixture_document())

            hardlink_root = root / "hardlink"
            hardlink_root.mkdir()
            hardlink = hardlink_root / f"fixture-{digest}.json"
            os.link(source, hardlink)
            hardlink_manifest = write_manifest(
                hardlink_root,
                input_document([{"path": hardlink.name, "sha256": digest}]),
            )
            with self.assertRaises(EvaluationRunnerError) as hardlink_error:
                load_evaluation_input_manifest(hardlink_manifest)
            self.assertEqual("DIRECT_FILE_REQUIRED", hardlink_error.exception.reason_code)

    def test_rejects_symlink_reference_when_supported(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, digest = content_file(root, "source", fixture_document())
            symlink_root = root / "symlink"
            symlink_root.mkdir()
            symlink = symlink_root / f"fixture-{digest}.json"
            try:
                symlink.symlink_to(source)
            except OSError:
                # Windows may withhold symlink creation from this test process.
                # A direct branch test still proves that the reader rejects a
                # link before opening or hashing its target.
                symlink.write_bytes(source.read_bytes())
                manifest = write_manifest(
                    symlink_root,
                    input_document([{"path": symlink.name, "sha256": digest}]),
                )
                original = evaluation_runner._is_link
                with patch(
                    "alpaca_bot.evaluation_runner._is_link",
                    side_effect=lambda candidate: candidate == symlink
                    or original(candidate),
                ):
                    with self.assertRaises(EvaluationRunnerError) as simulated_error:
                        load_evaluation_input_manifest(manifest)
                self.assertEqual("LINK_FORBIDDEN", simulated_error.exception.reason_code)
                return
            symlink_manifest = write_manifest(
                symlink_root,
                input_document([{"path": symlink.name, "sha256": digest}]),
            )
            with self.assertRaises(EvaluationRunnerError) as symlink_error:
                load_evaluation_input_manifest(symlink_manifest)
            self.assertEqual("LINK_FORBIDDEN", symlink_error.exception.reason_code)

    def test_rejects_noncanonical_content_addressed_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            _, fixture_ref = fixture_reference(inputs, fixture_document())
            document = input_document([fixture_ref])
            raw = (json.dumps(document, indent=2) + "\n").encode("utf-8")
            digest = hashlib.sha256(raw).hexdigest()
            manifest = inputs / f"evaluation-input-{digest}.json"
            manifest.write_bytes(raw)

            with self.assertRaises(EvaluationRunnerError) as raised:
                load_evaluation_input_manifest(manifest)
            self.assertEqual("MANIFEST_NOT_CANONICAL", raised.exception.reason_code)

    def test_loads_content_addressed_optional_qualification_and_variant(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            first_document = captured_fixture_document_for_date(
                "2026-07-20",
                suffix="qualification_first",
            )
            second_document = captured_fixture_document_for_date(
                "2026-07-21",
                suffix="qualification_second",
            )
            first_path, first_ref = fixture_reference(inputs, first_document)
            second_path, second_ref = fixture_reference(inputs, second_document)
            qualification_path, _, _ = qualification_files(
                inputs,
                [(first_document, first_ref), (second_document, second_ref)],
            )
            variant_path = registered_variant_file(inputs)
            manifest = publish_evaluation_input_manifest(
                inputs,
                (first_path, second_path),
                qualification_path,
                (variant_path,),
            )

            loaded = load_evaluation_input_manifest(manifest)

            self.assertIsNotNone(loaded.qualification_evidence)
            self.assertEqual(1, len(loaded.registered_parameter_variants))
            self.assertEqual(
                "max_spread_plus_10_v1",
                loaded.registered_parameter_variants[0].variant_id,
            )
            self.assertEqual(1, len(loaded.parameter_variant_ledger_evidence))
            provenance = loaded.parameter_variant_ledger_evidence[0]
            self.assertEqual("max_spread_plus_10_v1", provenance.variant_id)
            self.assertEqual(
                "RUNNER_VALIDATED_PRE_ACCESS_PREREGISTRATION",
                provenance.validation_status,
            )
            self.assertFalse(provenance.population_accessed_before_registration)
            self.assertFalse(provenance.split_accessed_before_registration)
            self.assertFalse(provenance.results_observed_before_registration)
            self.assertEqual("NOT_EVALUATED", provenance.result_status)

            published = run_evaluation(manifest, inputs / "state")
            artifact = json.loads(published.artifact_path.read_bytes())
            retained = artifact["bundle"]["parameter_variant_ledger_evidence"]
            self.assertEqual(1, len(retained))
            self.assertEqual(provenance.ledger_sha256, retained[0]["ledger_sha256"])
            self.assertEqual(
                provenance.ledger_record_sha256,
                retained[0]["ledger_record_sha256"],
            )
            gate_0 = {
                item["clause_id"]: item
                for item in artifact["bundle"]["gate_evaluation"]["gate_0_clauses"]
            }
            self.assertEqual(
                "NOT_EVALUABLE",
                gate_0["G0.5_population_splits_seeds_sensitivity"]["status"],
            )
            self.assertIn(
                "bundle_variant_ledger_bytes_not_verified",
                gate_0["G0.5_population_splits_seeds_sensitivity"]["reason_codes"],
            )

    def test_qualification_rejects_cosmetic_hashes_without_manifests(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            fixture_path, fixture_ref = fixture_reference(inputs, fixture_document())
            _, criteria_hash = authority_hashes()
            cosmetic_document = {
                "schema_version": 1,
                "artifact_type": QUALIFICATION_ARTIFACT_TYPE,
                "population_manifest_sha256": "a" * 64,
                "split_manifest_sha256": "b" * 64,
                "criteria_sha256": criteria_hash,
                "denominator_fixture_sha256s": [fixture_ref["sha256"]],
                "oos_fixture_sha256s": [fixture_ref["sha256"]],
                "untouched_fixture_sha256s": [fixture_ref["sha256"]],
                "fold_assignments": [],
                "integrity_violations": [],
                "post_hoc_changes": [],
            }
            qualification_path, _ = content_file(
                inputs,
                "qualification",
                cosmetic_document,
            )

            with self.assertRaises(EvaluationRunnerError) as raised:
                publish_evaluation_input_manifest(
                    inputs,
                    (fixture_path,),
                    qualification_path,
                )
            self.assertEqual("SCHEMA_MISMATCH", raised.exception.reason_code)

    def test_qualification_rejects_manifest_tamper_and_missing_reference(self) -> None:
        for failure in ("tamper", "missing"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                inputs = Path(temporary)
                first_document = captured_fixture_document_for_date(
                    "2026-07-20",
                    suffix=f"{failure}_first",
                )
                second_document = captured_fixture_document_for_date(
                    "2026-07-21",
                    suffix=f"{failure}_second",
                )
                first_path, first_ref = fixture_reference(inputs, first_document)
                second_path, second_ref = fixture_reference(inputs, second_document)
                qualification_path, population_path, split_path = qualification_files(
                    inputs,
                    [(first_document, first_ref), (second_document, second_ref)],
                )
                if failure == "tamper":
                    population_path.write_bytes(population_path.read_bytes() + b" ")
                    expected_reason = "CONTENT_HASH_MISMATCH"
                else:
                    split_path.unlink()
                    expected_reason = "FILE_MISSING"

                with self.assertRaises(EvaluationRunnerError) as raised:
                    publish_evaluation_input_manifest(
                        inputs,
                        (first_path, second_path),
                        qualification_path,
                    )
                self.assertEqual(expected_reason, raised.exception.reason_code)

    def test_qualification_rejects_fold_omission_nonchronology_and_policy_drift(self) -> None:
        cases = (
            (
                "fold_omission",
                None,
                lambda document: document.update({"fold_assignments": []}),
                "QUALIFICATION_SPLIT_MISMATCH",
            ),
            (
                "nonchronological",
                lambda document: document["assignments"].reverse(),
                None,
                "QUALIFICATION_SPLIT_ORDER_REJECTED",
            ),
            (
                "purge_drift",
                lambda document: document.update({"purge_minutes": 29}),
                None,
                "QUALIFICATION_SPLIT_POLICY_REJECTED",
            ),
        )
        for name, split_transform, qualification_transform, expected_reason in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                inputs = Path(temporary)
                first_document = captured_fixture_document_for_date(
                    "2026-07-20",
                    suffix=f"{name}_first",
                )
                second_document = captured_fixture_document_for_date(
                    "2026-07-21",
                    suffix=f"{name}_second",
                )
                first_path, first_ref = fixture_reference(inputs, first_document)
                second_path, second_ref = fixture_reference(inputs, second_document)
                qualification_path, _, _ = qualification_files(
                    inputs,
                    [(first_document, first_ref), (second_document, second_ref)],
                    split_transform=split_transform,
                    qualification_transform=qualification_transform,
                )

                with self.assertRaises(EvaluationRunnerError) as raised:
                    publish_evaluation_input_manifest(
                        inputs,
                        (first_path, second_path),
                        qualification_path,
                    )
                self.assertEqual(expected_reason, raised.exception.reason_code)

    def test_generic_hand_authored_fixture_cannot_enter_qualifying_population(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            generic_document = fixture_document(suffix="generic_nonqualifying")
            fixture_path, fixture_ref = fixture_reference(inputs, generic_document)
            population_document = {
                "schema_version": 1,
                "artifact_type": POPULATION_MANIFEST_ARTIFACT_TYPE,
                "fixtures": [
                    {
                        "fixture_sha256": fixture_ref["sha256"],
                        "session_date": generic_document["session"]["date"],  # type: ignore[index]
                        "symbol": "SPY",
                    }
                ],
            }
            population_path, population_sha256 = content_file(
                inputs,
                "population",
                population_document,
            )
            split_document = {
                "schema_version": 1,
                "artifact_type": SPLIT_MANIFEST_ARTIFACT_TYPE,
                "population_manifest_sha256": population_sha256,
                "purge_minutes": 30,
                "embargo_minutes": 30,
                "assignments": [
                    {
                        "fixture_sha256": fixture_ref["sha256"],
                        "partition": "untouched_oos",
                        "fold_id": None,
                    }
                ],
            }
            split_path, split_sha256 = content_file(inputs, "split", split_document)
            _, criteria_hash = authority_hashes()
            qualification_document = {
                "schema_version": QUALIFICATION_SCHEMA_VERSION,
                "artifact_type": QUALIFICATION_ARTIFACT_TYPE,
                "population_manifest": {
                    "path": population_path.name,
                    "sha256": population_sha256,
                },
                "split_manifest": {
                    "path": split_path.name,
                    "sha256": split_sha256,
                },
                "criteria_sha256": criteria_hash,
                "denominator_fixture_sha256s": [fixture_ref["sha256"]],
                "oos_fixture_sha256s": [fixture_ref["sha256"]],
                "untouched_fixture_sha256s": [fixture_ref["sha256"]],
                "fold_assignments": [],
                "integrity_violations": [],
                "post_hoc_changes": [],
            }
            qualification_path, _ = content_file(
                inputs,
                "qualification",
                qualification_document,
            )

            with self.assertRaises(EvaluationRunnerError) as raised:
                publish_evaluation_input_manifest(
                    inputs,
                    (fixture_path,),
                    qualification_path,
                )
            self.assertEqual(
                "QUALIFICATION_POPULATION_REJECTED",
                raised.exception.reason_code,
            )

    def test_qualification_rejects_readdressed_receipt_and_raw_source_lies(self) -> None:
        def truncate_receipts(document: dict[str, object]) -> None:
            transport = document["capture_transport"]  # type: ignore[index]
            receipts = transport["quote_chunks"][:-1]  # type: ignore[index]
            transport["quote_chunks"] = receipts  # type: ignore[index]
            transport["quote_chunk_count"] = len(receipts)  # type: ignore[index]
            transport["quote_chunks_sha256"] = hashlib.sha256(  # type: ignore[index]
                canonical_bytes(receipts)
            ).hexdigest()
            transport["raw_provider_pages_read"] = len(receipts)  # type: ignore[index]
            document["fixed_bounds"]["quote_chunk_count"] = len(receipts)  # type: ignore[index]
            document["fixed_bounds"]["quotes_pages_read"] = len(receipts)  # type: ignore[index]

        def replace_raw_source(document: dict[str, object]) -> None:
            quote_lineage = document["source_events"]["quotes"]  # type: ignore[index]
            quote_lineage["selected_record_sha256"][0] = "f" * 64  # type: ignore[index]
            quote_lineage["selected_record_hashes_sha256"] = (
                canonical_value_sha256(quote_lineage["selected_record_sha256"])  # type: ignore[index]
            )

        for name, capture_transform, expected_reason in (
            (
                "truncated_receipts",
                truncate_receipts,
                "HISTORICAL_CAPTURE_RECEIPTS_REJECTED",
            ),
            (
                "raw_source_replaced",
                replace_raw_source,
                "HISTORICAL_CAPTURE_LINEAGE_REJECTED",
            ),
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                inputs = Path(temporary)
                first_document = captured_fixture_document_for_date(
                    "2026-07-20",
                    suffix=f"{name}_first",
                )
                second_document = captured_fixture_document_for_date(
                    "2026-07-21",
                    suffix=f"{name}_second",
                )
                first_path, first_ref = fixture_reference(inputs, first_document)
                second_path, second_ref = fixture_reference(inputs, second_document)
                qualification_path, _, _ = qualification_files(
                    inputs,
                    [(first_document, first_ref), (second_document, second_ref)],
                    capture_transform=capture_transform,
                )

                with self.assertRaises(EvaluationRunnerError) as raised:
                    publish_evaluation_input_manifest(
                        inputs,
                        (first_path, second_path),
                        qualification_path,
                    )
                self.assertEqual(expected_reason, raised.exception.reason_code)

    def test_parameter_variant_requires_sequenced_lifetime_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            inputs = Path(temporary)
            fixture_path, _ = fixture_reference(
                inputs,
                fixture_document(suffix="variant_ledger_required"),
            )
            registration_values = {
                "variant_id": "max_spread_plus_10_v1",
                "parameter_name": "max_spread_bps",
                "direction": "plus_10_percent",
                "registered_at_utc": datetime(2026, 7, 21, 18, tzinfo=UTC),
            }
            cosmetic_variant = {
                "schema_version": 1,
                "artifact_type": VARIANT_ARTIFACT_TYPE,
                "variant_id": registration_values["variant_id"],
                "parameter_name": registration_values["parameter_name"],
                "direction": registration_values["direction"],
                "registered_at_utc": "2026-07-21T18:00:00Z",
                "ledger_entry_sha256": parameter_variant_registration_sha256(
                    **registration_values
                ),
                "registration_origin": "HUMAN_PRE_REGISTERED",
                "ledger_scope": "LIFETIME_GLOBAL",
                "results_observed_before_registration": False,
            }
            variant_path, _ = content_file(inputs, "variant", cosmetic_variant)

            with self.assertRaises(EvaluationRunnerError) as raised:
                publish_evaluation_input_manifest(
                    inputs,
                    (fixture_path,),
                    registered_variant_paths=(variant_path,),
                )
            self.assertEqual("SCHEMA_MISMATCH", raised.exception.reason_code)

    def test_parameter_variant_rejects_preaccess_and_broken_ledger_sequence(self) -> None:
        cases = (
            (
                "population_preaccess",
                lambda record: record.update(
                    {"population_accessed_before_registration": True}
                ),
                None,
                "VARIANT_PREREGISTRATION_REJECTED",
            ),
            (
                "broken_sequence",
                None,
                lambda records: records.reverse(),
                "VARIANT_LEDGER_REJECTED",
            ),
        )
        for name, access_transform, ledger_transform, expected_reason in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                inputs = Path(temporary)
                fixture_path, _ = fixture_reference(
                    inputs,
                    fixture_document(suffix=name),
                )
                variant_path = registered_variant_file(
                    inputs,
                    access_transform=access_transform,
                    ledger_transform=ledger_transform,
                )

                with self.assertRaises(EvaluationRunnerError) as raised:
                    publish_evaluation_input_manifest(
                        inputs,
                        (fixture_path,),
                        registered_variant_paths=(variant_path,),
                    )
                self.assertEqual(expected_reason, raised.exception.reason_code)

    def test_duplicate_symbol_session_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _, first = fixture_reference(root, fixture_document(suffix="one"))
            _, second = fixture_reference(root, fixture_document(suffix="two"))
            manifest = write_manifest(root, input_document([first, second]))

            with self.assertRaises(EvaluationRunnerError) as raised:
                run_evaluation(manifest, root / "state")
            self.assertEqual("EVALUATION_REJECTED", raised.exception.reason_code)

    def test_module_has_no_network_execution_or_promotion_imports(self) -> None:
        source = (
            Path(__file__).parents[1] / "alpaca_bot" / "evaluation_runner.py"
        ).read_text(encoding="utf-8")
        for forbidden in (
            "from .broker import",
            "from .alpaca_paper_execution_adapter import",
            "from .execution import",
            "from .model_registry import",
            "TradingClient",
            "requests.",
            "urllib.",
        ):
            self.assertNotIn(forbidden, source)


if __name__ == "__main__":
    unittest.main()
