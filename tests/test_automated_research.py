from __future__ import annotations

import ast
from copy import deepcopy
import hashlib
import json
import os
import tempfile
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from alpaca_bot import automated_research
from alpaca_bot.automated_research import (
    AUTONOMY_RESEARCH_WORKER_AUTHORITY,
    AutomatedResearchCoordinator,
    AutomatedResearchError,
    CATCHUP_CAPTURE_DEADLINE_SECONDS,
    FIXED_RESEARCH_UNIVERSE,
    FixtureInventory,
    MAX_CAPTURE_LOOKBACK_DAYS,
    MINIMUM_RESEARCH_COHORT_SYMBOLS,
    PreparedResearchWorkflow,
    ResearchInputsUnavailable,
    VerifiedFixture,
    complete_session_fixture_inventory,
    discover_completed_iex_fixtures,
)
from alpaca_bot.evolution.real_data import (
    HistoricalEvolutionDataError,
    HistoricalFixtureCatchupTarget,
)
from alpaca_bot.historical_capture import (
    HistoricalCaptureRequest,
    HistoricalFixtureCapture,
)
from alpaca_bot.market_data_adapter import EventBatch
from alpaca_bot.meta_dataset import FEATURE_SCHEMA
from alpaca_bot.autonomy_runtime import TrustedRuntimeError, WorkflowInvocation
from alpaca_bot.autonomy_service import AutonomyService
from alpaca_bot import research_worker
from tests.test_historical_capture import (
    SESSION_DATE,
    _InjectedCalendar,
    _InjectedMarketData,
    _source_batches,
)


UTC = timezone.utc
CUTOFF = datetime(2026, 7, 4, 12, tzinfo=UTC)


def _canonical(value: object) -> bytes:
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


def _retarget(batch: EventBatch, symbol: str) -> EventBatch:
    events = tuple(
        replace(
            event,
            symbol=symbol,
            payload={**event.payload, "symbol": symbol},
            payload_checksum=None,
        )
        for event in batch.events
    )
    return EventBatch(
        events,
        batch.pages_read,
        batch.complete,
        batch.next_page_token,
        batch.endpoint,
    )


def _capture_fixture(root: Path, symbol: str):
    bars, quotes = _source_batches(
        received_at=datetime(2026, 7, 4, 10, tzinfo=UTC),
        retrieval_marker=f"automated-{symbol.lower()}",
    )
    capture = HistoricalFixtureCapture(
        calendar_rest=_InjectedCalendar(),
        market_data_rest=_InjectedMarketData(
            _retarget(bars, symbol), _retarget(quotes, symbol)
        ),
    )
    return capture.capture(
        HistoricalCaptureRequest(
            session_date=SESSION_DATE,
            symbol=symbol,
            feed="iex",
            output_directory=root,
            seed=17,
            scenario="base",
        )
    )


def _capture_all(root: Path) -> list[object]:
    return [_capture_fixture(root, symbol) for symbol in FIXED_RESEARCH_UNIVERSE]


def _inventory_with_old_session(
    inventory: FixtureInventory,
    *,
    symbols: tuple[str, ...],
) -> FixtureInventory:
    old_date = SESSION_DATE - timedelta(days=1)
    by_symbol = {item.symbol: item for item in inventory.fixtures}
    old = tuple(
        replace(
            by_symbol[symbol],
            path=by_symbol[symbol].path.parent / f"old-{symbol}.replay.json",
            fixture_sha256=f"{100 + index:064x}",
            manifest_path=(
                by_symbol[symbol].manifest_path.parent / f"old-{symbol}.manifest.json"
            ),
            manifest_sha256=f"{200 + index:064x}",
            session_date=old_date,
            first_available_at_utc=(
                by_symbol[symbol].first_available_at_utc - timedelta(days=1)
            ),
            last_available_at_utc=(
                by_symbol[symbol].last_available_at_utc - timedelta(days=1)
            ),
        )
        for index, symbol in enumerate(symbols)
    )
    return FixtureInventory(
        inventory.fixtures + old,
        inventory.inventory_sha256,
        inventory.strategy_contract_sha256,
    )


def _clone_pair_with_new_correlation(result: object) -> tuple[Path, Path]:
    fixture_path = Path(getattr(result, "fixture_path"))
    manifest_path = Path(getattr(result, "manifest_path"))
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    fixture["correlation_id"] = "duplicate_content_addressed_evidence"
    fixture_raw = _canonical(fixture)
    fixture_sha = hashlib.sha256(fixture_raw).hexdigest()
    prefix = fixture_path.name[: -(64 + len(".replay.json") + 1)]
    new_fixture = fixture_path.parent / (prefix + f"_{fixture_sha}.replay.json")
    new_fixture.write_bytes(fixture_raw)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["fixture"]["filename"] = new_fixture.name
    manifest["fixture"]["sha256"] = fixture_sha
    manifest_raw = _canonical(manifest)
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    new_manifest = manifest_path.parent / (prefix + f"_{manifest_sha}.manifest.json")
    new_manifest.write_bytes(manifest_raw)
    return new_fixture, new_manifest


def _rewrite_pair_strategy(result: object) -> None:
    fixture_path = Path(getattr(result, "fixture_path"))
    manifest_path = Path(getattr(result, "manifest_path"))
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    fixture["strategy"]["max_spread_bps"] = "21"
    fixture_raw = _canonical(fixture)
    fixture_sha = hashlib.sha256(fixture_raw).hexdigest()
    prefix = fixture_path.name[: -(64 + len(".replay.json") + 1)]
    new_fixture = fixture_path.parent / (prefix + f"_{fixture_sha}.replay.json")
    new_fixture.write_bytes(fixture_raw)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["fixture"]["filename"] = new_fixture.name
    manifest["fixture"]["sha256"] = fixture_sha
    manifest_raw = _canonical(manifest)
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    new_manifest = manifest_path.parent / (prefix + f"_{manifest_sha}.manifest.json")
    new_manifest.write_bytes(manifest_raw)
    fixture_path.unlink()
    manifest_path.unlink()


class _MarketClosedProbeInvoker:
    def __init__(self, *, session_date: date = date(2026, 7, 4)) -> None:
        self.session_date = session_date
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: tuple[str, ...]) -> WorkflowInvocation:
        values = tuple(arguments)
        self.calls.append((workflow, values))
        _CaptureInvoker.assert_capture_shape(workflow, values)
        requested_date = date.fromisoformat(values[1])
        symbol = values[3]
        if requested_date != self.session_date:
            raise AssertionError(
                "verified prior-session evidence must not be recaptured"
            )
        return WorkflowInvocation(
            1,
            {
                "schema_version": 1,
                "requested_operation": "capture-history",
                "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
                "symbol": symbol,
                "feed": "iex",
                "fixed_alpaca_get_adapters_only": True,
                "provider_writes": 0,
                "orders_submitted": 0,
                "active_order_authority": "NO_TRADE",
                "secret_values_included": False,
                "provider_response_payloads_included": False,
                "status": "FAILED_SAFE",
                "session_date": requested_date.isoformat(),
                "error_type": "MarketClosed",
                "reason_code": "CAPTURE_MARKET_CLOSED",
            },
        )


class _CaptureInvoker:
    def __init__(
        self,
        fixture_root: Path,
        *,
        fail_symbol: str | None = None,
        fail_symbols: tuple[str, ...] = (),
    ) -> None:
        self.fixture_root = fixture_root
        self.fail_symbols = frozenset(
            symbol for symbol in (fail_symbol, *fail_symbols) if symbol is not None
        )
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: tuple[str, ...]) -> WorkflowInvocation:
        values = tuple(arguments)
        self.calls.append((workflow, values))
        self.assert_capture_shape(workflow, values)
        session_date = date.fromisoformat(values[1])
        symbol = values[3]
        common = {
            "schema_version": 1,
            "requested_operation": "capture-history",
            "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
            "symbol": symbol,
            "feed": "iex",
            "fixed_alpaca_get_adapters_only": True,
            "provider_writes": 0,
            "orders_submitted": 0,
            "active_order_authority": "NO_TRADE",
            "secret_values_included": False,
            "provider_response_payloads_included": False,
        }
        if session_date > SESSION_DATE:
            return WorkflowInvocation(
                1,
                {
                    **common,
                    "status": "FAILED_SAFE",
                    "session_date": session_date.isoformat(),
                    "error_type": "MarketClosed",
                    "reason_code": "CAPTURE_MARKET_CLOSED",
                },
            )
        if session_date != SESSION_DATE:
            raise AssertionError("unexpected historical session probe")
        if symbol in self.fail_symbols:
            return WorkflowInvocation(
                1,
                {
                    **common,
                    "status": "FAILED_SAFE",
                    "session_date": session_date.isoformat(),
                    "error_type": "TimeoutError",
                    "reason_code": "CAPTURE_DEADLINE_EXHAUSTED",
                },
            )
        result = _capture_fixture(self.fixture_root, symbol)
        return WorkflowInvocation(
            0,
            {
                **common,
                "status": "CAPTURED",
                "reason_code": "GET_ONLY_CAPTURE_COMPLETE",
                "scenario": "base",
                "seed": 17,
                "session": {"date": session_date.isoformat()},
                "fixture": {
                    "path": str(result.fixture_path),
                    "sha256": result.fixture_sha256,
                },
            },
        )

    @staticmethod
    def assert_capture_shape(workflow: str, values: tuple[str, ...]) -> None:
        if workflow != "capture-history" or values[::2] != (
            "--date",
            "--symbol",
            "--feed",
            "--scenario",
            "--seed",
            "--deadline-seconds",
        ):
            raise AssertionError("unexpected capture-history invocation")


class _CatchupInvoker:
    def __init__(
        self,
        fixture_root: Path,
        *,
        failure: BaseException | None = None,
        safe_failure: bool = False,
        safe_failure_reason_code: str = "CAPTURE_DEADLINE_EXHAUSTED",
        unsafe_authority: bool = False,
    ) -> None:
        self.fixture_root = fixture_root
        self.failure = failure
        self.safe_failure = safe_failure
        self.safe_failure_reason_code = safe_failure_reason_code
        self.unsafe_authority = unsafe_authority
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: tuple[str, ...]) -> WorkflowInvocation:
        values = tuple(arguments)
        self.calls.append((workflow, values))
        _CaptureInvoker.assert_capture_shape(workflow, values)
        if values[-1] != str(CATCHUP_CAPTURE_DEADLINE_SECONDS):
            raise AssertionError("catch-up did not use its fixed deadline")
        if self.failure is not None:
            raise self.failure
        selected_date = date.fromisoformat(values[1])
        symbol = values[3]
        common = {
            "schema_version": 1,
            "requested_operation": "capture-history",
            "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
            "symbol": symbol,
            "feed": "iex",
            "fixed_alpaca_get_adapters_only": True,
            "provider_writes": 1 if self.unsafe_authority else 0,
            "orders_submitted": 0,
            "active_order_authority": "NO_TRADE",
            "secret_values_included": False,
            "provider_response_payloads_included": False,
        }
        if self.safe_failure:
            return WorkflowInvocation(
                1,
                {
                    **common,
                    "status": "FAILED_SAFE",
                    "session_date": selected_date.isoformat(),
                    "error_type": "TimeoutError",
                    "reason_code": self.safe_failure_reason_code,
                },
            )
        return WorkflowInvocation(
            0,
            {
                **common,
                "status": "CAPTURED",
                "reason_code": "GET_ONLY_CAPTURE_COMPLETE",
                "scenario": "base",
                "seed": 17,
                "session": {"date": selected_date.isoformat()},
                "fixture": {
                    "path": str(self.fixture_root / "catchup.replay.json"),
                    "sha256": "a" * 64,
                },
            },
        )


class _AllSessionsClosedInvoker:
    """Capture invoker reporting every probed date as market-closed."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: tuple[str, ...]) -> WorkflowInvocation:
        values = tuple(arguments)
        self.calls.append((workflow, values))
        _CaptureInvoker.assert_capture_shape(workflow, values)
        requested_date = date.fromisoformat(values[1])
        return WorkflowInvocation(
            1,
            {
                "schema_version": 1,
                "requested_operation": "capture-history",
                "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
                "symbol": values[3],
                "feed": "iex",
                "fixed_alpaca_get_adapters_only": True,
                "provider_writes": 0,
                "orders_submitted": 0,
                "active_order_authority": "NO_TRADE",
                "secret_values_included": False,
                "provider_response_payloads_included": False,
                "status": "FAILED_SAFE",
                "session_date": requested_date.isoformat(),
                "error_type": "MarketClosed",
                "reason_code": "CAPTURE_MARKET_CLOSED",
            },
        )


def _prepare_weekly_plan(
    state: Path,
    fixtures: Path,
) -> tuple[
    AutomatedResearchCoordinator,
    PreparedResearchWorkflow,
    str,
    _MarketClosedProbeInvoker,
]:
    _capture_all(fixtures)
    invoker = _MarketClosedProbeInvoker()
    coordinator = AutomatedResearchCoordinator(
        state_root=state,
        invoker=invoker,
        now=lambda: CUTOFF,
    )
    nightly = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)
    if [
        (date.fromisoformat(arguments[1]), arguments[3])
        for _, arguments in invoker.calls
    ] != [(date(2026, 7, 4), "SPY")]:
        raise AssertionError(
            "nightly should probe the latest date without recapturing July 3"
        )
    if nightly.dataset_id is None:
        raise AssertionError("nightly plan did not bind a dataset")
    dataset_root = state / "meta-training" / "datasets"
    dataset_root.mkdir(parents=True)
    rows = b"".join(
        _canonical({"observation_id": f"obs-{index}"}) for index in range(4)
    )
    dataset_path = dataset_root / f"{nightly.dataset_id}.jsonl"
    dataset_path.write_bytes(rows)
    dataset_sha = hashlib.sha256(rows).hexdigest()
    pointer = {
        "schema_version": 2,
        "status": "MATURE_MARKET_LABELS_FINALIZED",
        "dataset_id": nightly.dataset_id,
        "dataset_sha256": dataset_sha,
        "dataset_path": str(dataset_path),
        "observation_count": 4,
        "fixture_count": 4,
        "fixture_partition_complete": True,
        "labeled_fixture_sha256s": list(nightly.fixture_sha256s),
        "no_candidate_session_count": 0,
        "no_candidate_fixture_sha256s": [],
        "rejected_fixture_count": 0,
        "rejected_fixtures": [],
        "fixture_sha256s": list(nightly.fixture_sha256s),
        "feature_schema": list(FEATURE_SCHEMA),
        "as_of_utc": CUTOFF.isoformat(),
        "label_source": "immutable_market_data_mature_outcome",
        "paper_fills_used_as_labels": False,
        "provider_calls": 0,
        "orders_submitted": 0,
    }
    (state / "meta-training" / "latest_dataset.json").write_bytes(_canonical(pointer))
    weekly_at = datetime(2026, 7, 5, 12, tzinfo=UTC)
    return (
        coordinator,
        coordinator.prepare("weekly", scheduled_for_utc=weekly_at),
        dataset_sha,
        invoker,
    )


def _weekly_success_payload(
    state: Path, plan: PreparedResearchWorkflow
) -> dict[str, object]:
    trial_id = plan.trial_id
    cycle_id = plan.cycle_id
    fixture_sha256s = plan.fixture_sha256s
    report_payload = {
        "trial_id": trial_id,
        "cycle_id": cycle_id,
        "status": "completed",
        "paper_fills_used_as_alpha_labels": False,
        "fixtures": [
            {"fixture_sha256": fixture_sha256} for fixture_sha256 in fixture_sha256s
        ],
    }
    report_sha256 = hashlib.sha256(
        json.dumps(
            report_payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    report_path = state / "research" / "reports" / f"{trial_id}.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_bytes(
        _canonical({**report_payload, "report_sha256": report_sha256})
    )
    return {
        "model_or_policy_mutated": False,
        "active_model_or_policy_mutated": False,
        "result": {
            "provider_calls": 0,
            "promotion_decisions": 0,
            "trial_count": 1,
            "candidate_artifact_created": True,
            "edge_claim": "NO_EDGE_CLAIM",
            "immutable_report": str(report_path),
            "report_sha256": report_sha256,
            "meta_artifact_sha256": "c" * 64,
            "meta_report_sha256": "d" * 64,
        },
    }


def _hand_fixture(
    *,
    symbol: str,
    session_date: date = SESSION_DATE,
    digest: str,
) -> VerifiedFixture:
    available = datetime(2026, 7, 3, 20, tzinfo=UTC)
    return VerifiedFixture(
        path=Path(f"{symbol.lower()}-{digest[:8]}.replay.json"),
        fixture_sha256=digest,
        manifest_path=Path(f"{symbol.lower()}-{digest[:8]}.manifest.json"),
        manifest_sha256=f"{digest[::-1]}",
        session_date=session_date,
        symbol=symbol,
        first_available_at_utc=available,
        last_available_at_utc=available + timedelta(minutes=1),
        event_count=1,
        strategy_contract_sha256=automated_research._strategy_contract_sha256(),
    )


class AutomatedResearchTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.state = Path(self.temp.name)
        self.fixtures = self.state / "research" / "fixtures"
        self.fixtures.mkdir(parents=True)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_sixty_three_fixture_partition_accounts_for_all_nightly_inputs(
        self,
    ) -> None:
        fixture_sha256s = tuple(f"{index:064x}" for index in range(63))
        labels = fixture_sha256s[:28]
        no_candidates = fixture_sha256s[28:57]
        rejections = tuple(
            automated_research.DatasetFixtureRejection(
                fixture_sha256=fixture_sha256,
                reason_codes=("IMPUTED_OUTCOME_MARK_FORBIDDEN",),
            )
            for fixture_sha256 in fixture_sha256s[57:]
        )

        automated_research._validate_dataset_fixture_partition(
            fixture_sha256s=fixture_sha256s,
            labeled_fixture_sha256s=labels,
            no_candidate_fixture_sha256s=no_candidates,
            rejected_fixtures=rejections,
            name="realistic nightly fixture partition",
        )
        self.assertEqual(63, len(labels) + len(no_candidates) + len(rejections))
        self.assertEqual(
            (28, 29, 6), (len(labels), len(no_candidates), len(rejections))
        )

        with self.assertRaisesRegex(
            AutomatedResearchError, "fixture accounting is incomplete"
        ):
            automated_research._validate_dataset_fixture_partition(
                fixture_sha256s=fixture_sha256s,
                labeled_fixture_sha256s=labels[:-1],
                no_candidate_fixture_sha256s=no_candidates,
                rejected_fixtures=rejections,
                name="realistic nightly fixture partition",
            )

    def test_nightly_plan_transports_all_sixty_three_verified_fixtures(self) -> None:
        fixtures = tuple(
            _hand_fixture(
                symbol=symbol,
                session_date=SESSION_DATE + timedelta(days=date_index),
                digest=f"{date_index * 3 + symbol_index + 1:064x}",
            )
            for date_index in range(21)
            for symbol_index, symbol in enumerate(("SPY", "QQQ", "IWM"))
        )
        inventory = automated_research.fixture_inventory_from_verified(fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_MarketClosedProbeInvoker(),
            now=lambda: CUTOFF,
        )
        with patch.object(
            coordinator,
            "_acquire_latest_prior_session",
            return_value=(inventory, "c" * 64, CUTOFF),
        ):
            plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual(63, plan.fixture_count)
        self.assertEqual(inventory.fixture_paths, plan.fixture_paths)
        self.assertEqual(inventory.fixture_sha256s, plan.fixture_sha256s)
        self.assertEqual(63, plan.arguments.count("--fixture"))
        self.assertNotIn("--fixture-manifest", plan.arguments)
        transported = tuple(
            Path(plan.arguments[index + 1])
            for index, value in enumerate(plan.arguments)
            if value == "--fixture"
        )
        self.assertEqual(inventory.fixture_paths, transported)

    def test_complete_session_inventory_admits_three_of_four_cohort(self) -> None:
        inventory = automated_research.fixture_inventory_from_verified(
            (
                _hand_fixture(symbol="SPY", digest="a" * 64),
                _hand_fixture(symbol="QQQ", digest="b" * 64),
                _hand_fixture(symbol="IWM", digest="c" * 64),
            )
        )
        admitted = complete_session_fixture_inventory(
            inventory, through_session_date=SESSION_DATE
        )
        self.assertEqual(3, len(admitted.fixtures))
        self.assertEqual(
            {"SPY", "QQQ", "IWM"}, {item.symbol for item in admitted.fixtures}
        )

    def test_complete_session_inventory_still_admits_full_four_symbol_block(
        self,
    ) -> None:
        inventory = automated_research.fixture_inventory_from_verified(
            tuple(
                _hand_fixture(symbol=symbol, digest=f"{index:064x}")
                for index, symbol in enumerate(FIXED_RESEARCH_UNIVERSE, start=1)
            )
        )
        admitted = complete_session_fixture_inventory(
            inventory, through_session_date=SESSION_DATE
        )
        self.assertEqual(4, len(admitted.fixtures))
        self.assertEqual(
            set(FIXED_RESEARCH_UNIVERSE), {item.symbol for item in admitted.fixtures}
        )

    def test_complete_session_inventory_rejects_two_symbol_block(self) -> None:
        inventory = automated_research.fixture_inventory_from_verified(
            (
                _hand_fixture(symbol="SPY", digest="d" * 64),
                _hand_fixture(symbol="QQQ", digest="e" * 64),
            )
        )
        admitted = complete_session_fixture_inventory(
            inventory, through_session_date=SESSION_DATE
        )
        self.assertEqual((), admitted.fixtures)

    def test_complete_session_inventory_rejects_symbol_outside_universe(
        self,
    ) -> None:
        inventory = automated_research.fixture_inventory_from_verified(
            (
                _hand_fixture(symbol="SPY", digest="1" * 64),
                _hand_fixture(symbol="QQQ", digest="2" * 64),
                _hand_fixture(symbol="IWM", digest="3" * 64),
                _hand_fixture(symbol="TQQQ", digest="4" * 64),
            )
        )
        admitted = complete_session_fixture_inventory(
            inventory, through_session_date=SESSION_DATE
        )
        self.assertEqual((), admitted.fixtures)

    def test_discovers_four_content_addressed_fixtures_deterministically(self) -> None:
        _capture_all(self.fixtures)
        first = discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)
        second = discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)

        self.assertEqual(
            tuple(sorted(FIXED_RESEARCH_UNIVERSE)),
            tuple(x.symbol for x in first.fixtures),
        )
        self.assertEqual(4, len(first.fixtures))
        self.assertEqual(first.inventory_sha256, second.inventory_sha256)
        self.assertEqual(first.fixture_sha256s, second.fixture_sha256s)

    def test_fresh_service_nightly_does_not_contend_with_its_outer_scheduler(
        self,
    ) -> None:
        _capture_all(self.fixtures)
        service = AutonomyService(self.state, now=lambda: CUTOFF)

        with patch.object(
            service,
            "_require_current_windows_runtime_contract",
            return_value=None,
        ):
            first = service.run_phase("nightly", scheduled_for_utc=CUTOFF)
            retry = service.run_phase("nightly", scheduled_for_utc=CUTOFF)

        self.assertFalse(first["reused"])
        self.assertTrue(retry["reused"])
        # This test proves the outer scheduler does not contend with its own
        # worker and that retry is idempotent.  The adjacent research outcome
        # may either complete from the exact fixture set or fail closed when
        # the current official-session target is not represented; neither
        # boundary changes the scheduler contract under test.
        self.assertIn(
            first["result"]["reason_code"],
            {"NIGHTLY_WORK_COMPLETED", "LATEST_OFFICIAL_SESSION_NOT_CAPTURED"},
        )
        self.assertEqual(0, first["broker_clients_created"])
        self.assertEqual(0, first["orders_submitted"])
        jobs = service.scheduler.jobs()
        self.assertEqual(1, len(jobs))
        self.assertTrue(str(jobs[0]["job_name"]).startswith("autonomy_nightly_"))

    def test_nightly_without_any_captured_session_fails_closed(self) -> None:
        invoker = _AllSessionsClosedInvoker()
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )

        with self.assertRaises(ResearchInputsUnavailable) as caught:
            coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual(
            "LATEST_OFFICIAL_SESSION_NOT_CAPTURED", caught.exception.reason_code
        )
        self.assertEqual(
            tuple(FIXED_RESEARCH_UNIVERSE), tuple(caught.exception.missing_symbols)
        )
        self.assertEqual(MAX_CAPTURE_LOOKBACK_DAYS, len(invoker.calls))
        self.assertIsNotNone(caught.exception.evidence_path)
        assert caught.exception.evidence_path is not None
        receipt = json.loads(caught.exception.evidence_path.read_text(encoding="utf-8"))
        self.assertFalse(receipt["payload"]["target_complete"])
        self.assertFalse(receipt["payload"]["capture_failure"])
        self.assertEqual(
            MAX_CAPTURE_LOOKBACK_DAYS, len(receipt["payload"]["calendar_probes"])
        )

    def test_render_resource_gate_defers_before_fixture_discovery(self) -> None:
        memory_limit = self.state / "memory.max"
        memory_limit.write_text(str(512 * automated_research.MIB), encoding="ascii")
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_AllSessionsClosedInvoker(),
            now=lambda: CUTOFF,
        )

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ),
            patch.object(
                coordinator,
                "_acquire_latest_prior_session",
                side_effect=AssertionError("Render fixture discovery was entered"),
            ),
            self.assertRaises(ResearchInputsUnavailable) as caught,
        ):
            coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual(
            "NIGHTLY_RENDER_RESOURCE_BUDGET_DEFERRED",
            caught.exception.reason_code,
        )
        self.assertRegex(caught.exception.evidence_sha256 or "", r"^[0-9a-f]{64}$")

    def test_render_nightly_enters_fixture_discovery_at_two_gib(self) -> None:
        memory_limit = self.state / "memory.max"
        memory_limit.write_text(
            str(automated_research.RENDER_NIGHTLY_MIN_MEMORY_BYTES),
            encoding="ascii",
        )
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_AllSessionsClosedInvoker(),
            now=lambda: CUTOFF,
        )

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ),
            patch.object(
                coordinator,
                "_acquire_latest_prior_session",
                side_effect=ResearchInputsUnavailable("CAPACITY_ACCEPTED"),
            ) as acquire,
            self.assertRaises(ResearchInputsUnavailable) as caught,
        ):
            coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual("CAPACITY_ACCEPTED", caught.exception.reason_code)
        acquire.assert_called_once_with(scheduled_for_utc=CUTOFF)

    def test_render_fixture_discovery_uses_full_isolated_verification_at_two_gib(
        self,
    ) -> None:
        for symbol in ("SPY", "QQQ", "IWM"):
            _capture_fixture(self.fixtures, symbol)
        memory_limit = self.state / "memory.max"
        memory_limit.write_text(
            str(automated_research.RENDER_NIGHTLY_MIN_MEMORY_BYTES),
            encoding="ascii",
        )
        resource_deferred_values: list[bool] = []
        discovery_symbols: list[str] = []
        available_at = {
            "SPY": datetime(2026, 7, 3, 20, 0, tzinfo=UTC),
            "QQQ": datetime(2026, 7, 3, 20, 1, tzinfo=UTC),
            "IWM": datetime(2026, 7, 3, 20, 2, tzinfo=UTC),
        }

        def verify_in_isolated_child(**kwargs: object):
            resource_deferred = kwargs.pop("resource_deferred")
            assert isinstance(resource_deferred, bool)
            resource_deferred_values.append(resource_deferred)
            fixture_path = kwargs["fixture_path"]
            assert isinstance(fixture_path, Path)
            symbol = next(
                symbol
                for symbol in FIXED_RESEARCH_UNIVERSE
                if f"_{symbol}_iex_" in fixture_path.name
            )
            discovery_symbols.append(symbol)
            priority, manifest_name, item = automated_research._verify_fixture_paths(
                **kwargs
            )
            assert item is not None
            available = available_at[symbol]
            return (
                priority,
                manifest_name,
                replace(
                    item,
                    first_available_at_utc=available,
                    last_available_at_utc=available + timedelta(minutes=1),
                ),
            )

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ),
            patch.object(automated_research.os, "fork", create=True),
            patch.object(
                automated_research,
                "_verify_manifest_path_forked",
                side_effect=automated_research._verify_manifest_path,
            ),
            patch.object(
                automated_research,
                "_verify_fixture_paths_forked",
                side_effect=verify_in_isolated_child,
            ) as verify,
        ):
            inventory = discover_completed_iex_fixtures(
                self.fixtures,
                as_of_utc=CUTOFF,
            )

        self.assertEqual(
            ("SPY", "QQQ", "IWM"),
            tuple(item.symbol for item in inventory.fixtures),
        )
        self.assertEqual(["IWM", "QQQ", "SPY"], discovery_symbols)
        self.assertEqual([False, False, False], resource_deferred_values)
        self.assertEqual(3, verify.call_count)
        self.assertEqual(
            [False, False, False],
            [call.kwargs["resource_deferred"] for call in verify.call_args_list],
        )

    def test_isolated_fixture_verifier_child_serializes_complete_and_deferred_results(
        self,
    ) -> None:
        """The child protocol must preserve both verified and deferred evidence."""

        captured = _capture_fixture(self.fixtures, "SPY")
        fixture_path = Path(getattr(captured, "fixture_path"))
        manifest_path = Path(getattr(captured, "manifest_path"))
        verified = VerifiedFixture(
            path=fixture_path.resolve(),
            fixture_sha256=fixture_path.name.split("_")[-1].split(".")[0],
            manifest_path=manifest_path.resolve(),
            manifest_sha256=manifest_path.name.split("_")[-1].split(".")[0],
            session_date=SESSION_DATE,
            symbol="SPY",
            first_available_at_utc=CUTOFF,
            last_available_at_utc=CUTOFF + timedelta(minutes=1),
            event_count=3,
            strategy_contract_sha256=automated_research._strategy_contract_sha256(),
        )

        class ChildExit(BaseException):
            pass

        for resource_deferred, expected_item in ((False, verified), (True, None)):
            with self.subTest(resource_deferred=resource_deferred):
                writes: list[bytes] = []

                def record_write(_fd: int, payload: object) -> int:
                    encoded = bytes(payload)
                    writes.append(encoded)
                    return len(encoded)

                with (
                    patch.object(automated_research.os, "pipe", return_value=(10, 11)),
                    patch.object(
                        automated_research.os, "fork", return_value=0, create=True
                    ),
                    patch.object(automated_research.os, "close"),
                    patch.object(
                        automated_research.os, "write", side_effect=record_write
                    ),
                    patch.object(
                        automated_research.os,
                        "_exit",
                        side_effect=ChildExit,
                    ),
                    patch.object(
                        automated_research,
                        "_verify_fixture_paths",
                        return_value=(1, manifest_path.name, verified),
                    ) as full_verify,
                    patch.object(
                        automated_research,
                        "_verify_render_resource_deferred_paths",
                        return_value=(0, manifest_path.name, None),
                    ) as deferred_verify,
                    self.assertRaises(ChildExit),
                ):
                    automated_research._verify_fixture_paths_forked(
                        fixture_path=fixture_path,
                        manifest_path=manifest_path,
                        root=self.fixtures,
                        as_of_utc=CUTOFF,
                        resource_deferred=resource_deferred,
                    )

                payload = json.loads(b"".join(writes).decode("utf-8"))
                self.assertEqual("VERIFIED_FIXTURE_CHILD_V1", payload["schema_version"])
                self.assertEqual(manifest_path.name, payload["manifest_name"])
                self.assertEqual(expected_item is None, payload["item"] is None)
                self.assertEqual(resource_deferred, deferred_verify.called)
                self.assertEqual(not resource_deferred, full_verify.called)

    def test_isolated_manifest_verifier_child_serializes_verified_identity(
        self,
    ) -> None:
        captured = _capture_fixture(self.fixtures, "SPY")
        manifest_path = Path(getattr(captured, "manifest_path"))

        class ChildExit(BaseException):
            pass

        writes: list[bytes] = []

        def record_write(_fd: int, payload: object) -> int:
            encoded = bytes(payload)
            writes.append(encoded)
            return len(encoded)

        with (
            patch.object(automated_research.os, "pipe", return_value=(10, 11)),
            patch.object(automated_research.os, "fork", return_value=0, create=True),
            patch.object(automated_research.os, "close"),
            patch.object(automated_research.os, "write", side_effect=record_write),
            patch.object(automated_research.os, "_exit", side_effect=ChildExit),
            patch.object(
                automated_research,
                "_verify_manifest_path",
                return_value=("fixture.replay.json", "a" * 64),
            ) as verify,
            self.assertRaises(ChildExit),
        ):
            automated_research._verify_manifest_path_forked(
                manifest_path, self.fixtures
            )

        self.assertEqual(
            {
                "schema_version": "VERIFIED_MANIFEST_CHILD_V1",
                "fixture_name": "fixture.replay.json",
                "fixture_sha256": "a" * 64,
            },
            json.loads(b"".join(writes).decode("utf-8")),
        )
        verify.assert_called_once_with(manifest_path, self.fixtures)

    def test_isolated_manifest_verifier_parent_rechecks_identity_and_fails_closed(
        self,
    ) -> None:
        """The parent trusts neither a child status nor a malformed result body."""

        captured = _capture_fixture(self.fixtures, "SPY")
        fixture_path = Path(getattr(captured, "fixture_path"))
        manifest_path = Path(getattr(captured, "manifest_path"))
        fixture_sha256 = fixture_path.name.split("_")[-1].split(".")[0]
        encoded = automated_research._canonical_bytes(
            {
                "schema_version": "VERIFIED_MANIFEST_CHILD_V1",
                "fixture_name": fixture_path.name,
                "fixture_sha256": fixture_sha256,
            }
        )

        def invoke(*, raw: bytes, exit_code: int) -> tuple[str, str]:
            with (
                patch.object(automated_research.os, "pipe", return_value=(10, 11)),
                patch.object(
                    automated_research.os, "fork", return_value=1234, create=True
                ),
                patch.object(automated_research.os, "close"),
                patch.object(automated_research.os, "read", side_effect=[raw, b""]),
                patch.object(automated_research.os, "waitpid", return_value=(1234, 0)),
                patch.object(
                    automated_research.os,
                    "waitstatus_to_exitcode",
                    return_value=exit_code,
                    create=True,
                ),
                patch.object(automated_research, "_drop_direct_file_cache"),
            ):
                return automated_research._verify_manifest_path_forked(
                    manifest_path, self.fixtures
                )

        self.assertEqual(
            (fixture_path.name, fixture_sha256), invoke(raw=encoded, exit_code=0)
        )
        with self.assertRaisesRegex(AutomatedResearchError, "failed safely"):
            invoke(raw=encoded, exit_code=1)
        with self.assertRaisesRegex(AutomatedResearchError, "shape differs"):
            invoke(raw=b"{}", exit_code=0)

    def test_isolated_fixture_verifier_parent_rechecks_child_identity(self) -> None:
        """The parent accepts only a complete child result bound to both paths."""

        _capture_fixture(self.fixtures, "SPY")
        verified = discover_completed_iex_fixtures(
            self.fixtures, as_of_utc=CUTOFF
        ).fixtures[0]
        child_payload = automated_research._canonical_bytes(
            {
                "schema_version": "VERIFIED_FIXTURE_CHILD_V1",
                "priority": 1,
                "manifest_name": verified.manifest_path.name,
                "item": automated_research._verified_fixture_payload(verified),
            }
        )
        with (
            patch.object(automated_research.os, "pipe", return_value=(10, 11)),
            patch.object(automated_research.os, "fork", return_value=1234, create=True),
            patch.object(automated_research.os, "close"),
            patch.object(
                automated_research.os, "read", side_effect=[child_payload, b""]
            ),
            patch.object(automated_research.os, "waitpid", return_value=(1234, 0)),
            patch.object(
                automated_research.os,
                "waitstatus_to_exitcode",
                return_value=0,
                create=True,
            ),
            patch.object(automated_research, "_drop_direct_file_cache"),
        ):
            result = automated_research._verify_fixture_paths_forked(
                fixture_path=verified.path,
                manifest_path=verified.manifest_path,
                root=self.fixtures,
                as_of_utc=CUTOFF,
            )

        self.assertEqual((1, verified.manifest_path.name, verified), result)

    def test_render_fixture_discovery_stays_metadata_only_below_two_gib(self) -> None:
        _capture_fixture(self.fixtures, "SPY")
        memory_limit = self.state / "memory.max"
        memory_limit.write_text(
            str(automated_research.RENDER_NIGHTLY_MIN_MEMORY_BYTES - 1),
            encoding="ascii",
        )
        resource_deferred_values: list[bool] = []

        def verify_in_isolated_child(**kwargs: object):
            resource_deferred = kwargs.pop("resource_deferred")
            assert isinstance(resource_deferred, bool)
            resource_deferred_values.append(resource_deferred)
            return automated_research._verify_render_resource_deferred_paths(**kwargs)

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ),
            patch.object(automated_research.os, "fork", create=True),
            patch.object(
                automated_research,
                "_verify_manifest_path_forked",
                side_effect=automated_research._verify_manifest_path,
            ),
            patch.object(
                automated_research,
                "_verify_fixture_paths_forked",
                side_effect=verify_in_isolated_child,
            ) as verify,
        ):
            inventory = discover_completed_iex_fixtures(
                self.fixtures,
                as_of_utc=CUTOFF,
            )

        self.assertEqual(("SPY",), tuple(item.symbol for item in inventory.fixtures))
        self.assertEqual([True], resource_deferred_values)
        verify.assert_called_once()
        self.assertTrue(verify.call_args.kwargs["resource_deferred"])

    def test_render_weekly_remains_deferred_at_two_gib(self) -> None:
        memory_limit = self.state / "memory.max"
        memory_limit.write_text(
            str(automated_research.RENDER_NIGHTLY_MIN_MEMORY_BYTES),
            encoding="ascii",
        )
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_AllSessionsClosedInvoker(),
            now=lambda: CUTOFF,
        )

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ),
            self.assertRaises(ResearchInputsUnavailable) as caught,
        ):
            coordinator.prepare("weekly", scheduled_for_utc=CUTOFF)

        self.assertEqual(
            "WEEKLY_RENDER_RESOURCE_BUDGET_DEFERRED",
            caught.exception.reason_code,
        )

    def test_render_unverified_memory_limit_fails_closed(self) -> None:
        missing = self.state / "missing-memory.max"
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_AllSessionsClosedInvoker(),
            now=lambda: CUTOFF,
        )

        with (
            patch.dict(automated_research.os.environ, {"RENDER": "true"}),
            patch.object(
                automated_research,
                "RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (missing,),
            ),
            self.assertRaises(ResearchInputsUnavailable) as caught,
        ):
            coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual(
            "NIGHTLY_RENDER_RESOURCE_BUDGET_DEFERRED",
            caught.exception.reason_code,
        )

    def test_autonomy_research_worker_has_no_nested_scheduler_dependency(self) -> None:
        source = Path(research_worker.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        imported_modules = {
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module is not None
        }
        referenced_names = {
            node.id for node in ast.walk(tree) if isinstance(node, ast.Name)
        }
        self.assertNotIn("scheduler", imported_modules)
        self.assertNotIn("alpaca_bot.scheduler", imported_modules)
        self.assertNotIn("LocalScheduler", referenced_names)

    def test_rejects_tampering_links_duplicates_and_mixed_strategy(self) -> None:
        results = _capture_all(self.fixtures)
        fixture = Path(getattr(results[0], "fixture_path"))
        fixture.write_bytes(fixture.read_bytes() + b" ")
        with self.assertRaisesRegex(AutomatedResearchError, "content address"):
            discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)

        self.temp.cleanup()
        self.temp = tempfile.TemporaryDirectory()
        self.state = Path(self.temp.name)
        self.fixtures = self.state / "research" / "fixtures"
        self.fixtures.mkdir(parents=True)
        results = _capture_all(self.fixtures)
        outside_link = self.state / "manifest-hardlink.json"
        os.link(Path(getattr(results[0], "manifest_path")), outside_link)
        with self.assertRaisesRegex(AutomatedResearchError, "direct regular file"):
            discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)

        outside_link.unlink()
        duplicate_fixture, duplicate_manifest = _clone_pair_with_new_correlation(
            results[0]
        )
        with self.assertRaisesRegex(
            AutomatedResearchError, "duplicate session and symbol"
        ):
            discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)

        # Remove the cloned pair and then prove a consistently re-hashed but
        # non-frozen strategy is still rejected.
        duplicate_fixture.unlink()
        duplicate_manifest.unlink()
        _rewrite_pair_strategy(results[1])
        with self.assertRaisesRegex(AutomatedResearchError, "frozen Strategy V1"):
            discover_completed_iex_fixtures(self.fixtures, as_of_utc=CUTOFF)

    def test_nightly_captures_all_four_symbols_and_records_failure(self) -> None:
        invoker = _CaptureInvoker(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )
        plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)

        self.assertEqual(4, plan.fixture_count)
        self.assertEqual(5, len(invoker.calls))
        self.assertEqual(
            ("SPY", *FIXED_RESEARCH_UNIVERSE),
            tuple(call[1][3] for call in invoker.calls),
        )
        self.assertEqual(
            (date(2026, 7, 4),) + (SESSION_DATE,) * 4,
            tuple(date.fromisoformat(call[1][1]) for call in invoker.calls),
        )
        fixture_arguments = [
            plan.arguments[index + 1]
            for index, value in enumerate(plan.arguments)
            if value == "--fixture"
        ]
        self.assertEqual(4, len(fixture_arguments))
        self.assertIsNotNone(plan.capture_evidence_sha256)
        assert plan.capture_evidence_sha256 is not None
        capture_receipt = json.loads(
            (
                self.state
                / "research"
                / "automated-capture"
                / plan.capture_evidence_sha256[:2]
                / f"{plan.capture_evidence_sha256}.json"
            ).read_text(encoding="utf-8")
        )
        self.assertEqual(0, capture_receipt["broker_clients_constructed"])
        self.assertEqual(0, capture_receipt["orders_submitted"])
        self.assertEqual(
            ["CAPTURE_MARKET_CLOSED", "GET_ONLY_CAPTURE_COMPLETE"],
            [
                item["reason_code"]
                for item in capture_receipt["payload"]["calendar_probes"]
            ],
        )
        self.assertEqual([], capture_receipt["payload"]["missing_symbols"])
        self.assertTrue(capture_receipt["payload"]["target_complete"])
        self.assertEqual(
            MINIMUM_RESEARCH_COHORT_SYMBOLS,
            capture_receipt["payload"]["cohort_minimum_symbols"],
        )
        self.assertEqual(4, capture_receipt["payload"]["captured_symbol_count"])
        self.assertEqual(
            ["VERIFIED_CONTENT_PRESENT"] * 4,
            [
                item["verification_reason_code"]
                for item in capture_receipt["payload"]["symbol_results"]
            ],
        )

        with tempfile.TemporaryDirectory() as directory:
            failed_state = Path(directory)
            failed_fixtures = failed_state / "research" / "fixtures"
            failed_fixtures.mkdir(parents=True)
            failed_invoker = _CaptureInvoker(failed_fixtures, fail_symbol="QQQ")
            failed = AutomatedResearchCoordinator(
                state_root=failed_state,
                invoker=failed_invoker,
                now=lambda: CUTOFF,
            )
            plan = failed.prepare("nightly", scheduled_for_utc=CUTOFF)
            self.assertEqual(3, plan.fixture_count)
            self.assertEqual(5, len(failed_invoker.calls))
            self.assertIsNotNone(plan.capture_evidence_sha256)
            assert plan.capture_evidence_sha256 is not None
            receipt = json.loads(
                (
                    failed_state
                    / "research"
                    / "automated-capture"
                    / plan.capture_evidence_sha256[:2]
                    / f"{plan.capture_evidence_sha256}.json"
                ).read_text(encoding="utf-8")
            )
            symbol_results = receipt["payload"]["symbol_results"]
            self.assertEqual(
                ["SPY", "QQQ", "IWM", "DIA"],
                [item["symbol"] for item in symbol_results],
            )
            self.assertEqual("FAILED_SAFE", symbol_results[1]["status"])
            self.assertEqual(
                "CAPTURE_DEADLINE_EXHAUSTED",
                symbol_results[1]["reason_code"],
            )
            self.assertEqual(
                "VERIFIED_CONTENT_MISSING",
                symbol_results[1]["verification_reason_code"],
            )
            self.assertEqual(["QQQ"], receipt["payload"]["missing_symbols"])
            self.assertTrue(receipt["payload"]["target_complete"])
            self.assertEqual(
                MINIMUM_RESEARCH_COHORT_SYMBOLS,
                receipt["payload"]["cohort_minimum_symbols"],
            )
            self.assertEqual(3, receipt["payload"]["captured_symbol_count"])
            self.assertNotIn("message", symbol_results[1])

    def test_nightly_rejects_two_missing_cohort_symbols(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            failed_state = Path(directory)
            failed_fixtures = failed_state / "research" / "fixtures"
            failed_fixtures.mkdir(parents=True)
            failed_invoker = _CaptureInvoker(
                failed_fixtures, fail_symbols=("QQQ", "DIA")
            )
            failed = AutomatedResearchCoordinator(
                state_root=failed_state,
                invoker=failed_invoker,
                now=lambda: CUTOFF,
            )
            with self.assertRaises(ResearchInputsUnavailable) as caught:
                failed.prepare("nightly", scheduled_for_utc=CUTOFF)
            self.assertEqual(
                "FOUR_SYMBOL_CAPTURE_INCOMPLETE", caught.exception.reason_code
            )
            self.assertEqual(("QQQ", "DIA"), caught.exception.missing_symbols)
            self.assertEqual(5, len(failed_invoker.calls))
            assert caught.exception.evidence_path is not None
            receipt = json.loads(
                caught.exception.evidence_path.read_text(encoding="utf-8")
            )
            self.assertEqual(["QQQ", "DIA"], receipt["payload"]["missing_symbols"])
            self.assertFalse(receipt["payload"]["target_complete"])
            self.assertEqual(
                MINIMUM_RESEARCH_COHORT_SYMBOLS,
                receipt["payload"]["cohort_minimum_symbols"],
            )
            self.assertEqual(2, receipt["payload"]["captured_symbol_count"])

    def test_nightly_completes_at_most_one_compatible_historical_gap(self) -> None:
        _capture_all(self.fixtures)
        newest = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial = _inventory_with_old_session(
            newest,
            symbols=("SPY", "QQQ", "IWM"),
        )
        completed = _inventory_with_old_session(
            newest,
            symbols=FIXED_RESEARCH_UNIVERSE,
        )
        invoker = _CatchupInvoker(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )
        target = HistoricalFixtureCatchupTarget(
            SESSION_DATE - timedelta(days=1),
            "DIA",
            "c" * 64,
        )
        scheduled_slot = datetime(2026, 7, 3, 20, tzinfo=UTC)

        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial, completed),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                return_value=target,
            ),
        ):
            inventory, receipt_sha256, _ = coordinator._acquire_latest_prior_session(
                scheduled_for_utc=scheduled_slot
            )

        self.assertEqual(8, len(inventory.fixtures))
        self.assertEqual(1, len(invoker.calls))
        self.assertEqual("DIA", invoker.calls[0][1][3])
        self.assertEqual(
            str(CATCHUP_CAPTURE_DEADLINE_SECONDS),
            invoker.calls[0][1][-1],
        )
        assert receipt_sha256 is not None
        receipt = json.loads(
            (
                self.state
                / "research"
                / "automated-capture"
                / receipt_sha256[:2]
                / f"{receipt_sha256}.json"
            ).read_text(encoding="utf-8")
        )
        catchup = receipt["payload"]["historical_catchup"]
        self.assertEqual(1, catchup["provider_calls"])
        self.assertTrue(catchup["completed_date_verified"])
        self.assertEqual(
            "VERIFIED_CONTENT_PRESENT",
            catchup["verification_reason_code"],
        )

    def test_catchup_invocation_failure_is_nonfatal_to_newest_session(self) -> None:
        _capture_all(self.fixtures)
        newest = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial = _inventory_with_old_session(
            newest,
            symbols=("SPY", "QQQ", "IWM"),
        )
        target = HistoricalFixtureCatchupTarget(
            SESSION_DATE - timedelta(days=1),
            "DIA",
            "c" * 64,
        )
        scheduled_slot = datetime(2026, 7, 3, 20, tzinfo=UTC)
        failures = (
            (TimeoutError("provider detail must not escape"), False),
            (
                TrustedRuntimeError("workflow returned no bounded machine output"),
                False,
            ),
            (None, True),
        )

        for failure, safe_failure in failures:
            with self.subTest(
                failure=(
                    "returned_FAILED_SAFE"
                    if failure is None
                    else type(failure).__name__
                )
            ):
                invoker = _CatchupInvoker(
                    self.fixtures,
                    failure=failure,
                    safe_failure=safe_failure,
                )
                coordinator = AutomatedResearchCoordinator(
                    state_root=self.state,
                    invoker=invoker,
                    now=lambda: CUTOFF,
                )
                with (
                    patch(
                        "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                        side_effect=(partial, partial, partial),
                    ),
                    patch(
                        "alpaca_bot.evolution.real_data."
                        "select_oldest_compatible_three_of_four_gap",
                        return_value=target,
                    ),
                ):
                    inventory, receipt_sha256, _ = (
                        coordinator._acquire_latest_prior_session(
                            scheduled_for_utc=scheduled_slot
                        )
                    )

                self.assertEqual(7, len(inventory.fixtures))
                self.assertEqual(
                    {SESSION_DATE, SESSION_DATE - timedelta(days=1)},
                    {item.session_date for item in inventory.fixtures},
                )
                self.assertEqual(1, len(invoker.calls))
                assert receipt_sha256 is not None
                receipt = json.loads(
                    (
                        self.state
                        / "research"
                        / "automated-capture"
                        / receipt_sha256[:2]
                        / f"{receipt_sha256}.json"
                    ).read_text(encoding="utf-8")
                )
                catchup = receipt["payload"]["historical_catchup"]
                self.assertEqual("FAILED_SAFE", catchup["status"])
                self.assertEqual(
                    (
                        "CAPTURE_DEADLINE_EXHAUSTED"
                        if safe_failure
                        else "CATCHUP_PROVIDER_INVOCATION_FAILED"
                    ),
                    catchup["reason_code"],
                )
                self.assertNotIn("message", catchup)
                exclusion_root = (
                    self.state / "research" / "historical-catchup-terminal-exclusions"
                )
                self.assertFalse(exclusion_root.exists())

    def test_deterministic_capture_failure_publishes_terminal_exclusion(self) -> None:
        _capture_all(self.fixtures)
        newest = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial = _inventory_with_old_session(
            newest,
            symbols=("SPY", "QQQ", "IWM"),
        )
        target = HistoricalFixtureCatchupTarget(
            SESSION_DATE - timedelta(days=1),
            "DIA",
            "c" * 64,
        )
        invoker = _CatchupInvoker(
            self.fixtures,
            safe_failure=True,
            safe_failure_reason_code=("CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED"),
        )
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )

        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial, partial),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                return_value=target,
            ),
        ):
            _, receipt_sha256, _ = coordinator._acquire_latest_prior_session(
                scheduled_for_utc=datetime(2026, 7, 3, 20, tzinfo=UTC)
            )

        exclusions, hashes = automated_research._load_terminal_catchup_exclusions(
            self.state
        )
        self.assertEqual(frozenset({target.exclusion_key}), exclusions)
        self.assertEqual(1, len(hashes))
        exclusion_path = (
            self.state
            / "research"
            / "historical-catchup-terminal-exclusions"
            / f"{hashes[0]}.json"
        )
        exclusion = json.loads(exclusion_path.read_text(encoding="utf-8"))
        self.assertEqual(
            "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
            exclusion["failure_reason_code"],
        )
        self.assertEqual(
            {
                "provider_calls": 1,
                "provider_writes": 0,
                "broker_clients_constructed": 0,
                "order_intents_created": 0,
                "client_order_ids_created": 0,
                "orders_submitted": 0,
                "orders_canceled": 0,
                "positions_mutated": 0,
                "automatic_promotion": False,
                "runtime_source_authority": "NONE",
                "live_money_execution": "FORBIDDEN",
            },
            exclusion["authority"],
        )
        assert receipt_sha256 is not None
        receipt = json.loads(
            (
                self.state
                / "research"
                / "automated-capture"
                / receipt_sha256[:2]
                / f"{receipt_sha256}.json"
            ).read_text(encoding="utf-8")
        )
        catchup = receipt["payload"]["historical_catchup"]
        self.assertTrue(catchup["terminal_exclusion_recorded"])
        self.assertEqual(hashes[0], catchup["terminal_exclusion_sha256"])

    def test_terminal_exclusion_root_is_link_checked_before_existence(self) -> None:
        selected = self.state / "research" / "terminal-link"
        with (
            patch(
                "alpaca_bot.automated_research._terminal_catchup_exclusion_root",
                return_value=selected,
            ),
            patch(
                "alpaca_bot.automated_research._absolute_without_links",
                side_effect=AutomatedResearchError(
                    "filesystem links and reparse points are forbidden"
                ),
            ) as validate,
            patch.object(
                Path,
                "exists",
                side_effect=AssertionError(
                    "existence was consulted before link validation"
                ),
            ) as exists,
            self.assertRaisesRegex(
                AutomatedResearchError,
                "links and reparse points are forbidden",
            ),
        ):
            automated_research._load_terminal_catchup_exclusions(self.state)
        validate.assert_called_once_with(selected)
        exists.assert_not_called()

    def test_all_compatible_gaps_excluded_skips_without_provider_call(self) -> None:
        _capture_all(self.fixtures)
        newest = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial = _inventory_with_old_session(
            newest,
            symbols=("SPY", "QQQ", "IWM"),
        )
        target = HistoricalFixtureCatchupTarget(
            SESSION_DATE - timedelta(days=1),
            "DIA",
            "c" * 64,
        )
        automated_research._publish_terminal_catchup_exclusion(
            self.state,
            session_date=target.session_date,
            symbol=target.missing_symbol,
            capture_contract_identity_sha256=(target.capture_contract_identity_sha256),
            failure_reason_code=("CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED"),
            recorded_at_utc=CUTOFF,
        )
        invoker = _CatchupInvoker(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )
        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                side_effect=(target, None),
            ),
        ):
            _, receipt_sha256, _ = coordinator._acquire_latest_prior_session(
                scheduled_for_utc=datetime(2026, 7, 3, 20, tzinfo=UTC)
            )
        self.assertEqual([], invoker.calls)
        assert receipt_sha256 is not None
        receipt = json.loads(
            (
                self.state
                / "research"
                / "automated-capture"
                / receipt_sha256[:2]
                / f"{receipt_sha256}.json"
            ).read_text(encoding="utf-8")
        )
        catchup = receipt["payload"]["historical_catchup"]
        self.assertEqual("SKIPPED_SAFE", catchup["status"])
        self.assertEqual(
            "CATCHUP_ALL_COMPATIBLE_GAPS_TERMINALLY_EXCLUDED",
            catchup["reason_code"],
        )
        self.assertEqual(0, catchup["provider_calls"])

    def test_catchup_integrity_and_unrelated_runtime_failures_remain_fatal(
        self,
    ) -> None:
        _capture_all(self.fixtures)
        newest = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial = _inventory_with_old_session(
            newest,
            symbols=("SPY", "QQQ", "IWM"),
        )
        scheduled_slot = datetime(2026, 7, 3, 20, tzinfo=UTC)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_CatchupInvoker(self.fixtures),
            now=lambda: CUTOFF,
        )
        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                side_effect=HistoricalEvolutionDataError(
                    "capture manifest changed after inventory verification"
                ),
            ),
            self.assertRaisesRegex(
                AutomatedResearchError,
                "failed strict verification",
            ),
        ):
            coordinator._acquire_latest_prior_session(scheduled_for_utc=scheduled_slot)

        target = HistoricalFixtureCatchupTarget(
            SESSION_DATE - timedelta(days=1),
            "DIA",
            "c" * 64,
        )
        unsafe_invoker = _CatchupInvoker(
            self.fixtures,
            unsafe_authority=True,
        )
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=unsafe_invoker,
            now=lambda: CUTOFF,
        )
        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                return_value=target,
            ),
            self.assertRaisesRegex(
                AutomatedResearchError,
                "lost its GET-only authority",
            ),
        ):
            coordinator._acquire_latest_prior_session(scheduled_for_utc=scheduled_slot)

        invariant_invoker = _CatchupInvoker(
            self.fixtures,
            failure=TrustedRuntimeError("r16 sealed source integrity differs"),
        )
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invariant_invoker,
            now=lambda: CUTOFF,
        )
        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                side_effect=(partial, partial),
            ),
            patch(
                "alpaca_bot.evolution.real_data."
                "select_oldest_compatible_three_of_four_gap",
                return_value=target,
            ),
            self.assertRaisesRegex(
                TrustedRuntimeError,
                "r16 sealed source integrity differs",
            ),
        ):
            coordinator._acquire_latest_prior_session(scheduled_for_utc=scheduled_slot)

    def test_catchup_skips_before_brain_operator_reserve_is_consumed(self) -> None:
        _capture_all(self.fixtures)
        base = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        late = datetime(2026, 7, 5, 0, 1, tzinfo=UTC)
        newest = FixtureInventory(
            tuple(
                replace(
                    item,
                    session_date=date(2026, 7, 4),
                    first_available_at_utc=(
                        item.first_available_at_utc + timedelta(days=1)
                    ),
                    last_available_at_utc=(
                        item.last_available_at_utc + timedelta(days=1)
                    ),
                )
                for item in base.fixtures
            ),
            base.inventory_sha256,
            base.strategy_contract_sha256,
        )
        invoker = _CatchupInvoker(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: late,
        )

        with patch(
            "alpaca_bot.automated_research.discover_completed_iex_fixtures",
            side_effect=(newest, newest),
        ):
            inventory, receipt_sha256, _ = coordinator._acquire_latest_prior_session(
                scheduled_for_utc=late
            )

        self.assertEqual(4, len(inventory.fixtures))
        self.assertEqual([], invoker.calls)
        assert receipt_sha256 is not None
        receipt = json.loads(
            (
                self.state
                / "research"
                / "automated-capture"
                / receipt_sha256[:2]
                / f"{receipt_sha256}.json"
            ).read_text(encoding="utf-8")
        )
        self.assertEqual(
            "CATCHUP_SKIPPED_BRAIN_RESERVE",
            receipt["payload"]["historical_catchup"]["reason_code"],
        )

    def test_partial_future_session_is_preserved_but_excluded_everywhere(
        self,
    ) -> None:
        _capture_all(self.fixtures)
        complete = discover_completed_iex_fixtures(
            self.fixtures,
            as_of_utc=CUTOFF,
        )
        partial_source = next(
            item for item in complete.fixtures if item.symbol == "SPY"
        )
        partial = replace(
            partial_source,
            path=self.fixtures / "preserved-partial-spy.replay.json",
            fixture_sha256="1" * 64,
            manifest_path=self.fixtures / "preserved-partial-spy.manifest.json",
            manifest_sha256="2" * 64,
            session_date=date(2026, 7, 4),
            first_available_at_utc=(
                partial_source.first_available_at_utc + timedelta(days=1)
            ),
            last_available_at_utc=(
                partial_source.last_available_at_utc + timedelta(days=1)
            ),
        )
        mixed = FixtureInventory(
            fixtures=complete.fixtures + (partial,),
            inventory_sha256="3" * 64,
            strategy_contract_sha256=complete.strategy_contract_sha256,
        )
        nightly_at = datetime(2026, 7, 5, 3, 59, tzinfo=UTC)
        nightly_invoker = _MarketClosedProbeInvoker()
        nightly = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=nightly_invoker,
            now=lambda: nightly_at,
        )

        with patch(
            "alpaca_bot.automated_research.discover_completed_iex_fixtures",
            return_value=mixed,
        ):
            with self.assertRaises(ResearchInputsUnavailable) as caught:
                nightly.prepare(
                    "nightly",
                    scheduled_for_utc=nightly_at,
                )

        self.assertEqual(5, len(mixed.fixtures))
        self.assertEqual(
            "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
            caught.exception.reason_code,
        )
        self.assertEqual(("QQQ", "IWM", "DIA"), caught.exception.missing_symbols)
        self.assertEqual(
            [(date(2026, 7, 4), symbol) for symbol in ("QQQ", "IWM", "DIA")],
            [
                (date.fromisoformat(arguments[1]), arguments[3])
                for _, arguments in nightly_invoker.calls
            ],
        )
        assert caught.exception.evidence_path is not None
        capture_receipt = json.loads(
            caught.exception.evidence_path.read_text(encoding="utf-8")
        )
        self.assertEqual(0, capture_receipt["broker_clients_constructed"])
        self.assertEqual(0, capture_receipt["orders_submitted"])
        self.assertEqual(5, capture_receipt["payload"]["verified_fixture_count"])
        self.assertEqual(
            0,
            capture_receipt["payload"]["eligible_complete_session_fixture_count"],
        )
        self.assertEqual(
            0,
            capture_receipt["payload"]["partial_or_future_fixtures_excluded"],
        )
        self.assertEqual([], capture_receipt["payload"]["calendar_probes"])
        self.assertEqual(
            ["SPY", "QQQ", "IWM", "DIA"],
            [item["symbol"] for item in capture_receipt["payload"]["symbol_results"]],
        )
        self.assertEqual(
            "ALREADY_CAPTURED",
            capture_receipt["payload"]["symbol_results"][0]["status"],
        )
        self.assertEqual(
            "VERIFIED_CONTENT_PRESENT",
            capture_receipt["payload"]["symbol_results"][0]["verification_reason_code"],
        )
        self.assertEqual(
            ["VERIFIED_CONTENT_MISSING"] * 3,
            [
                item["verification_reason_code"]
                for item in capture_receipt["payload"]["symbol_results"][1:]
            ],
        )

        weekly_at = datetime(2026, 7, 12, 22, 30, tzinfo=UTC)
        weekly_invoker = _MarketClosedProbeInvoker()
        weekly = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=weekly_invoker,
            now=lambda: weekly_at,
        )
        dataset = SimpleNamespace(
            dataset_id="dataset_complete_sessions_only",
            path=self.state / "observations.jsonl",
            dataset_sha256="4" * 64,
            feature_schema=("context",),
            observation_count=1,
            as_of_utc=nightly_at,
        )
        with (
            patch(
                "alpaca_bot.automated_research.discover_completed_iex_fixtures",
                return_value=mixed,
            ),
            patch(
                "alpaca_bot.automated_research._load_exact_dataset",
                return_value=dataset,
            ) as load_dataset,
        ):
            weekly_plan = weekly.prepare(
                "weekly",
                scheduled_for_utc=weekly_at,
            )

        weekly_inventory = load_dataset.call_args.kwargs["inventory"]
        self.assertEqual([], weekly_invoker.calls)
        self.assertEqual(4, len(weekly_inventory.fixtures))
        self.assertEqual(
            complete.fixture_sha256s,
            weekly_inventory.fixture_sha256s,
        )
        self.assertEqual(4, weekly_plan.fixture_count)
        self.assertNotIn(partial.fixture_sha256, weekly_plan.fixture_sha256s)

    def test_weekly_uses_all_fixtures_and_the_exact_latest_dataset(self) -> None:
        coordinator, first, dataset_sha, invoker = _prepare_weekly_plan(
            self.state, self.fixtures
        )
        weekly_at = datetime(2026, 7, 5, 12, tzinfo=UTC)
        second = coordinator.prepare("weekly", scheduled_for_utc=weekly_at)
        self.assertEqual(first.input_sha256, second.input_sha256)
        self.assertEqual(first.cycle_id, second.cycle_id)
        self.assertEqual(first.trial_id, second.trial_id)
        self.assertEqual(dataset_sha, first.dataset_sha256)
        self.assertIn("--observations", first.arguments)
        self.assertEqual(4, first.arguments.count("--fixture"))
        self.assertEqual(1, len(invoker.calls))

    def test_nightly_verifies_an_empty_no_candidate_dataset(self) -> None:
        _capture_all(self.fixtures)
        invoker = _MarketClosedProbeInvoker()
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=invoker,
            now=lambda: CUTOFF,
        )
        plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)
        self.assertEqual(
            [(date(2026, 7, 4), "SPY")],
            [
                (date.fromisoformat(arguments[1]), arguments[3])
                for _, arguments in invoker.calls
            ],
        )
        assert plan.dataset_id is not None
        dataset_root = self.state / "meta-training" / "datasets"
        dataset_root.mkdir(parents=True)
        dataset_path = dataset_root / f"{plan.dataset_id}.jsonl"
        dataset_path.write_bytes(b"")
        dataset_sha256 = hashlib.sha256(b"").hexdigest()
        pointer = {
            "schema_version": 2,
            "status": "DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES",
            "dataset_id": plan.dataset_id,
            "dataset_sha256": dataset_sha256,
            "dataset_path": str(dataset_path),
            "observation_count": 0,
            "fixture_count": 4,
            "fixture_partition_complete": True,
            "labeled_fixture_sha256s": [],
            "no_candidate_session_count": 4,
            "no_candidate_fixture_sha256s": list(plan.fixture_sha256s),
            "rejected_fixture_count": 0,
            "rejected_fixtures": [],
            "fixture_sha256s": list(plan.fixture_sha256s),
            "feature_schema": list(FEATURE_SCHEMA),
            "as_of_utc": CUTOFF.isoformat(),
            "label_source": "immutable_market_data_mature_outcome",
            "paper_fills_used_as_labels": False,
            "provider_calls": 0,
            "orders_submitted": 0,
        }
        meta_root = self.state / "meta-training"
        (meta_root / "latest_dataset.json").write_bytes(_canonical(pointer))
        payload = {
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": False,
            "worker_authority": AUTONOMY_RESEARCH_WORKER_AUTHORITY,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "result": {
                "provider_calls": 0,
                "promotion_decisions": 0,
                "labels_finalized": 0,
                "fixture_count": 4,
                "fixture_partition_complete": True,
                "fixture_sha256s": list(plan.fixture_sha256s),
                "labeled_fixture_sha256s": [],
                "no_candidate_session_count": 4,
                "no_candidate_fixture_sha256s": list(plan.fixture_sha256s),
                "rejected_fixture_count": 0,
                "rejected_fixtures": [],
                "dataset_sha256": dataset_sha256,
            },
        }
        outcome = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=payload,
            scheduled_for_utc=CUTOFF,
        )

        self.assertTrue(outcome.did_work)
        self.assertEqual(
            "NIGHTLY_VERIFIED_NO_CANDIDATES_NO_MODEL_MUTATION",
            outcome.reason_code,
        )
        self.assertEqual(dataset_sha256, outcome.dataset_sha256)

        mutations = (
            (("worker_authority",), "UNVERIFIED"),
            (("provider_calls",), 1),
            (("provider_writes",), 1),
            (("broker_clients_created",), 1),
            (("orders_submitted",), 1),
        )
        for path, value in mutations:
            with self.subTest(path=path):
                tampered = deepcopy(payload)
                target = tampered
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                with self.assertRaises(AutomatedResearchError):
                    coordinator.verify_outcome(
                        plan,
                        return_code=0,
                        payload=tampered,
                        scheduled_for_utc=CUTOFF,
                    )

    def test_nightly_verifies_all_imputed_no_trade_rejections_as_no_candidates(
        self,
    ) -> None:
        """A fully accounted no-trade rejection batch is a valid empty result."""

        _capture_all(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_MarketClosedProbeInvoker(),
            now=lambda: CUTOFF,
        )
        plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)
        assert plan.dataset_id is not None
        rejected_fixtures = [
            {
                "fixture_sha256": fixture_sha256,
                "reason_codes": ["IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE"],
            }
            for fixture_sha256 in plan.fixture_sha256s
        ]
        dataset_root = self.state / "meta-training" / "datasets"
        dataset_root.mkdir(parents=True)
        dataset_path = dataset_root / f"{plan.dataset_id}.jsonl"
        dataset_path.write_bytes(b"")
        dataset_sha256 = hashlib.sha256(b"").hexdigest()
        pointer = {
            "schema_version": 2,
            "status": "DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES",
            "dataset_id": plan.dataset_id,
            "dataset_sha256": dataset_sha256,
            "dataset_path": str(dataset_path),
            "observation_count": 0,
            "fixture_count": plan.fixture_count,
            "fixture_partition_complete": True,
            "labeled_fixture_sha256s": [],
            "no_candidate_session_count": 0,
            "no_candidate_fixture_sha256s": [],
            "rejected_fixture_count": len(rejected_fixtures),
            "rejected_fixtures": rejected_fixtures,
            "fixture_sha256s": list(plan.fixture_sha256s),
            "feature_schema": list(FEATURE_SCHEMA),
            "as_of_utc": CUTOFF.isoformat(),
            "label_source": "immutable_market_data_mature_outcome",
            "paper_fills_used_as_labels": False,
            "provider_calls": 0,
            "orders_submitted": 0,
        }
        meta_root = self.state / "meta-training"
        (meta_root / "latest_dataset.json").write_bytes(_canonical(pointer))
        payload = {
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": False,
            "worker_authority": AUTONOMY_RESEARCH_WORKER_AUTHORITY,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "result": {
                "provider_calls": 0,
                "promotion_decisions": 0,
                "labels_finalized": 0,
                "fixture_count": plan.fixture_count,
                "fixture_partition_complete": True,
                "fixture_sha256s": list(plan.fixture_sha256s),
                "labeled_fixture_sha256s": [],
                "no_candidate_session_count": 0,
                "no_candidate_fixture_sha256s": [],
                "rejected_fixture_count": len(rejected_fixtures),
                "rejected_fixtures": rejected_fixtures,
                "dataset_sha256": dataset_sha256,
            },
        }

        outcome = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=payload,
            scheduled_for_utc=CUTOFF,
        )

        self.assertTrue(outcome.did_work)
        self.assertEqual(
            "NIGHTLY_VERIFIED_NO_CANDIDATES_NO_MODEL_MUTATION",
            outcome.reason_code,
        )
        self.assertEqual(dataset_sha256, outcome.dataset_sha256)

    def test_nightly_rejects_mixed_or_other_rejected_only_partitions(self) -> None:
        """Only the exact imputed no-trade tuple may stand in for no candidates."""

        _capture_all(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_MarketClosedProbeInvoker(),
            now=lambda: CUTOFF,
        )
        plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)
        partitions = (
            (
                "safe plus resource deferral",
                (
                    ("IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",),
                    ("RESOURCE_BOUNDED_FIXTURE_DEFERRED",),
                )
                * 2,
            ),
            (
                "safe plus imputed outcome",
                (
                    ("IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",),
                    ("IMPUTED_OUTCOME_MARK_FORBIDDEN",),
                )
                * 2,
            ),
            (
                "other rejected only",
                (("IMPUTED_OUTCOME_MARK_FORBIDDEN",),) * 4,
            ),
        )
        for name, reason_tuples in partitions:
            with self.subTest(partition=name):
                rejected_fixtures = [
                    {
                        "fixture_sha256": fixture_sha256,
                        "reason_codes": list(reason_codes),
                    }
                    for fixture_sha256, reason_codes in zip(
                        plan.fixture_sha256s,
                        reason_tuples,
                        strict=True,
                    )
                ]
                payload = {
                    "model_or_policy_mutated": False,
                    "active_model_or_policy_mutated": False,
                    "worker_authority": AUTONOMY_RESEARCH_WORKER_AUTHORITY,
                    "provider_calls": 0,
                    "provider_writes": 0,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "result": {
                        "provider_calls": 0,
                        "promotion_decisions": 0,
                        "labels_finalized": 0,
                        "fixture_count": plan.fixture_count,
                        "fixture_partition_complete": True,
                        "fixture_sha256s": list(plan.fixture_sha256s),
                        "labeled_fixture_sha256s": [],
                        "no_candidate_session_count": 0,
                        "no_candidate_fixture_sha256s": [],
                        "rejected_fixture_count": len(rejected_fixtures),
                        "rejected_fixtures": rejected_fixtures,
                        "dataset_sha256": "0" * 64,
                    },
                }
                with self.assertRaisesRegex(
                    ResearchInputsUnavailable,
                    "NIGHTLY_FIXTURE_ACCOUNTING_INCOMPLETE",
                ):
                    coordinator.verify_outcome(
                        plan,
                        return_code=0,
                        payload=payload,
                        scheduled_for_utc=CUTOFF,
                    )

    def test_nightly_verifies_mixed_rejections_and_rejects_bucket_tampering(
        self,
    ) -> None:
        _capture_all(self.fixtures)
        coordinator = AutomatedResearchCoordinator(
            state_root=self.state,
            invoker=_MarketClosedProbeInvoker(),
            now=lambda: CUTOFF,
        )
        plan = coordinator.prepare("nightly", scheduled_for_utc=CUTOFF)
        assert plan.dataset_id is not None
        fixture_sha256s = plan.fixture_sha256s
        dataset_root = self.state / "meta-training" / "datasets"
        dataset_root.mkdir(parents=True)
        dataset_path = dataset_root / f"{plan.dataset_id}.jsonl"
        rows = _canonical({"observation_id": "one-valid-label"})
        dataset_path.write_bytes(rows)
        dataset_sha256 = hashlib.sha256(rows).hexdigest()
        rejected_fixtures = [
            {
                "fixture_sha256": fixture_sha256s[2],
                "reason_codes": ["IMPUTED_OUTCOME_MARK_FORBIDDEN"],
            },
            {
                "fixture_sha256": fixture_sha256s[3],
                "reason_codes": [
                    "NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING"
                ],
            },
        ]
        pointer = {
            "schema_version": 2,
            "status": "MATURE_MARKET_LABELS_FINALIZED",
            "dataset_id": plan.dataset_id,
            "dataset_sha256": dataset_sha256,
            "dataset_path": str(dataset_path),
            "observation_count": 1,
            "fixture_count": 4,
            "fixture_partition_complete": True,
            "labeled_fixture_sha256s": [fixture_sha256s[0]],
            "no_candidate_session_count": 1,
            "no_candidate_fixture_sha256s": [fixture_sha256s[1]],
            "rejected_fixture_count": 2,
            "rejected_fixtures": rejected_fixtures,
            "fixture_sha256s": list(fixture_sha256s),
            "feature_schema": list(FEATURE_SCHEMA),
            "as_of_utc": CUTOFF.isoformat(),
            "label_source": "immutable_market_data_mature_outcome",
            "paper_fills_used_as_labels": False,
            "provider_calls": 0,
            "orders_submitted": 0,
        }
        pointer_path = self.state / "meta-training" / "latest_dataset.json"
        pointer_path.write_bytes(_canonical(pointer))
        payload = {
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": False,
            "worker_authority": AUTONOMY_RESEARCH_WORKER_AUTHORITY,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "result": {
                "provider_calls": 0,
                "promotion_decisions": 0,
                "labels_finalized": 1,
                "fixture_count": 4,
                "fixture_partition_complete": True,
                "fixture_sha256s": list(fixture_sha256s),
                "labeled_fixture_sha256s": [fixture_sha256s[0]],
                "no_candidate_session_count": 1,
                "no_candidate_fixture_sha256s": [fixture_sha256s[1]],
                "rejected_fixture_count": 2,
                "rejected_fixtures": rejected_fixtures,
                "dataset_sha256": dataset_sha256,
            },
        }

        outcome = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=payload,
            scheduled_for_utc=CUTOFF,
        )
        self.assertEqual(
            "NIGHTLY_VERIFIED_LABEL_EVIDENCE_COMPLETED", outcome.reason_code
        )

        reason_changed_pointer = deepcopy(pointer)
        reason_changed_pointer["rejected_fixtures"][0]["reason_codes"] = [
            "IMPUTED_ENTRY_MARK_FORBIDDEN"
        ]
        reason_changed_payload = deepcopy(payload)
        reason_changed_payload["result"]["rejected_fixtures"][0]["reason_codes"] = [
            "IMPUTED_ENTRY_MARK_FORBIDDEN"
        ]
        pointer_path.write_bytes(_canonical(reason_changed_pointer))
        reason_changed_outcome = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=reason_changed_payload,
            scheduled_for_utc=CUTOFF,
        )
        self.assertEqual(dataset_sha256, reason_changed_outcome.dataset_sha256)
        self.assertNotEqual(
            outcome.evidence_sha256, reason_changed_outcome.evidence_sha256
        )
        pointer_path.write_bytes(_canonical(pointer))

        worker_mutations = []
        unknown_hash = deepcopy(payload)
        unknown_hash["result"]["rejected_fixtures"][0]["fixture_sha256"] = "f" * 64
        worker_mutations.append(unknown_hash)
        unknown_reason = deepcopy(payload)
        unknown_reason["result"]["rejected_fixtures"][0]["reason_codes"] = [
            "UNREVIEWED_REASON"
        ]
        worker_mutations.append(unknown_reason)
        overlapping = deepcopy(payload)
        overlapping["result"]["no_candidate_fixture_sha256s"] = [fixture_sha256s[2]]
        worker_mutations.append(overlapping)
        out_of_order = deepcopy(payload)
        out_of_order["result"]["rejected_fixtures"] = list(
            reversed(out_of_order["result"]["rejected_fixtures"])
        )
        worker_mutations.append(out_of_order)
        wrong_total = deepcopy(payload)
        wrong_total["result"]["rejected_fixture_count"] = 1
        worker_mutations.append(wrong_total)
        for tampered in worker_mutations:
            with self.subTest(tampered=tampered["result"]):
                with self.assertRaises(AutomatedResearchError):
                    coordinator.verify_outcome(
                        plan,
                        return_code=0,
                        payload=tampered,
                        scheduled_for_utc=CUTOFF,
                    )

        pointer_mutations = []
        extra_key = deepcopy(pointer)
        extra_key["unexpected"] = False
        pointer_mutations.append(extra_key)
        mismatched_buckets = deepcopy(pointer)
        mismatched_buckets["no_candidate_fixture_sha256s"] = [fixture_sha256s[2]]
        mismatched_buckets["rejected_fixtures"][0]["fixture_sha256"] = fixture_sha256s[
            1
        ]
        pointer_mutations.append(mismatched_buckets)
        bad_reason = deepcopy(pointer)
        bad_reason["rejected_fixtures"][0]["reason_codes"] = ["UNKNOWN"]
        pointer_mutations.append(bad_reason)
        for tampered_pointer in pointer_mutations:
            with self.subTest(pointer=tampered_pointer):
                pointer_path.write_bytes(_canonical(tampered_pointer))
                with self.assertRaises(AutomatedResearchError):
                    coordinator.verify_outcome(
                        plan,
                        return_code=0,
                        payload=payload,
                        scheduled_for_utc=CUTOFF,
                    )

    def test_weekly_verification_publishes_idempotent_evaluation_evidence(self) -> None:
        coordinator, plan, dataset_sha, invoker = _prepare_weekly_plan(
            self.state, self.fixtures
        )
        payload = _weekly_success_payload(self.state, plan)
        weekly_at = datetime(2026, 7, 5, 12, tzinfo=UTC)

        first = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=payload,
            scheduled_for_utc=weekly_at,
        )
        second = coordinator.verify_outcome(
            plan,
            return_code=0,
            payload=payload,
            scheduled_for_utc=weekly_at,
        )

        self.assertEqual(first, second)
        self.assertEqual(1, len(invoker.calls))
        self.assertTrue(first.did_work)
        self.assertEqual(dataset_sha, first.dataset_sha256)
        self.assertIsNotNone(first.evaluation_artifact_sha256)
        self.assertIsNotNone(first.evaluation_bundle_sha256)
        self.assertEqual("FAIL_TO_ADVANCE", first.evaluation_gate_result)
        artifact = (
            self.state
            / "research"
            / "evaluations"
            / "artifacts"
            / f"evaluation-bundle-{first.evaluation_artifact_sha256}.json"
        )
        document = json.loads(artifact.read_bytes())
        self.assertEqual("NO_EDGE_CLAIM", document["authority"]["strategy_edge"])
        self.assertEqual(
            "SHADOW_ONLY", document["authority"]["adaptive_model_authority"]
        )
        self.assertEqual("FORBIDDEN", document["authority"]["live_money_execution"])
        self.assertEqual(
            [0, 0, 0, 0, 0, 0, 0, 0],
            list(document["activity"].values()),
        )
        self.assertEqual(
            sorted(plan.fixture_sha256s),
            sorted(document["bundle"]["fixture_sha256s"]),
        )

    def test_weekly_evaluation_integrity_error_blocks_instead_of_omitting(self) -> None:
        coordinator, plan, _, invoker = _prepare_weekly_plan(self.state, self.fixtures)
        payload = _weekly_success_payload(self.state, plan)
        fixture = plan.fixture_paths[0]
        fixture.write_bytes(fixture.read_bytes() + b" ")

        with self.assertRaisesRegex(
            AutomatedResearchError,
            "weekly evaluation artifact construction failed",
        ):
            coordinator.verify_outcome(
                plan,
                return_code=0,
                payload=payload,
                scheduled_for_utc=datetime(2026, 7, 5, 12, tzinfo=UTC),
            )
        self.assertEqual(1, len(invoker.calls))
        self.assertFalse((self.state / "research" / "evaluations").exists())


if __name__ == "__main__":
    unittest.main()
