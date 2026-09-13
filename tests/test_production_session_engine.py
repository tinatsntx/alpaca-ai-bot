from __future__ import annotations

import json
import os
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from alpaca_bot.autonomous_session import (
    FROZEN_UNIVERSE,
    ImmutableSessionEvidence,
    MODEL_ID,
    SessionEngineError,
    SessionStatus,
)
from alpaca_bot.broker import FakeBroker
from alpaca_bot.autonomy_runtime import TrustedRuntimeError
from alpaca_bot.data import (
    DataIntegrityError,
    Feed,
    MarketBar,
    MarketQuote,
    TimestampIntegrityError,
    canonical_sha256,
)
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.market_data_adapter import (
    AlpacaMarketDataRest,
    JsonReadResponse,
    MarketDataAdapterError,
    MarketDataBoundExceeded,
    MarketDataUnavailableError,
)
from alpaca_bot.live_bar_gap_normalization import (
    LiveBarGapError,
    bar_is_imputed,
    normalize_live_closed_bars,
)
from alpaca_bot.production_session_engine import (
    ProductionCausalSessionEngine,
    SanitizedTimestampFailure,
)
from alpaca_bot.percent_equity_risk import paper_canary_policy
from alpaca_bot.session_market_stream import (
    BarEvidenceDeltaPlanV3,
    BarEvidenceHeadV3,
    BarEvidenceReplacementV3,
    PersistentIexEventBuffer,
    SessionMarketLineage,
    StreamFirstSessionDataSource,
)
from alpaca_bot.strategy import (
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    registered_v1r2_config,
)
from tests.test_autonomous_session import (
    ACCOUNT_ID,
    MANIFEST_BYTE_SHA256,
    SPECIFICATION_SHA256,
    FakeRiskSnapshotSource,
    FakeSessionData,
    FakeTradeUpdates,
    PersistentFakeStackFactory,
    ready_controller,
)


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 21)
SESSION = session_from_eastern(
    SESSION_DATE,
    calendar_version="production-causal-test-v1",
    source="unit_test",
)
CALENDAR = OfficialSessionCalendar(
    (SESSION,),
    covered_dates=(SESSION_DATE,),
    calendar_name=SESSION.calendar_name,
    calendar_version=SESSION.calendar_version,
    source=SESSION.source,
)


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value

    def advance(self, duration: timedelta) -> None:
        self.value += duration

    def sleep(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


def test_bar_buffer_reference(
    *,
    symbol: str,
    session: Any,
    bars: tuple[MarketBar, ...],
) -> dict[str, object]:
    observed = tuple(bar for bar in bars if not bar_is_imputed(bar))
    material: dict[str, object] = {
        "schema_version": "persistent_iex_bar_reference_v1",
        "session_date": session.session_date.isoformat(),
        "session_checksum": session.checksum,
        "symbol": symbol,
        "event_ids": tuple(bar.event_id for bar in observed),
        "record_sha256s": tuple(bar.checksum for bar in observed),
        "buffer_relative_path": (
            "session_market_data/buffers/2026-07-21/test-buffer.sqlite3"
        ),
    }
    return {**material, "reference_sha256": canonical_sha256(material)}


class DurableReferenceTestMixin:
    def require_symbol_data_integrity(self, *, run_id: str, session: Any, symbol: str) -> None:
        del run_id, session
        failure = getattr(self, "integrity_failures", {}).get(symbol)
        if failure is not None:
            raise failure

    def exact_bar_batch_reference(
        self,
        *,
        symbol: str,
        session: Any,
        run_id: str,
        bars: tuple[MarketBar, ...],
    ) -> dict[str, object]:
        del run_id
        return test_bar_buffer_reference(symbol=symbol, session=session, bars=bars)

    def load_bar_evidence_head(self, *, run_id: str, symbol: str) -> object | None:
        heads = getattr(self, "_test_bar_evidence_heads", {})
        return heads.get((run_id, symbol))

    def bar_evidence_heads(self, *, run_id: str) -> tuple[object, ...]:
        heads = getattr(self, "_test_bar_evidence_heads", {})
        return tuple(
            head
            for (selected_run_id, _symbol), head in heads.items()
            if selected_run_id == run_id
        )

    def compare_and_swap_bar_evidence_head(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_count: int,
        state_lineage_sha256: str,
        state: tuple[dict[str, object], ...],
    ) -> object:
        heads = getattr(self, "_test_bar_evidence_heads", None)
        if heads is None:
            heads = {}
            setattr(self, "_test_bar_evidence_heads", heads)
        prior = heads.get((run_id, symbol))
        if (0 if prior is None else prior.revision) != expected_revision or (
            None if prior is None else prior.head_sha256
        ) != expected_head_sha256:
            raise SessionEngineError("test bar head compare-and-swap failed")
        head = SimpleNamespace(
            run_id=run_id,
            symbol=symbol,
            revision=expected_revision + 1,
            head_sha256=head_sha256,
            state_count=state_count,
            state_lineage_sha256=state_lineage_sha256,
            state=state,
        )
        heads[(run_id, symbol)] = head
        return head

    def load_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHeadV3 | None:
        self._test_v3_load_calls = getattr(self, "_test_v3_load_calls", 0) + 1
        heads = getattr(self, "_test_bar_evidence_heads_v3", {})
        return heads.get((run_id, symbol))

    def plan_bar_evidence_delta_v3(
        self,
        *,
        run_id: str,
        session: Any,
        symbol: str,
        prior_head: BarEvidenceHeadV3 | None,
        bars: tuple[MarketBar, ...],
    ) -> tuple[BarEvidenceDeltaPlanV3, str]:
        del session
        self._test_v3_plan_calls = getattr(self, "_test_v3_plan_calls", 0) + 1
        states = getattr(self, "_test_bar_evidence_states_v3", {})
        prior_state = tuple(states.get((run_id, symbol), ()))
        if len(bars) < len(prior_state):
            raise SessionEngineError("test v3 bar evidence cannot shrink")
        replacements: list[BarEvidenceReplacementV3] = []
        for index, prior in enumerate(prior_state):
            bar = bars[index]
            kind = "DERIVED" if bar_is_imputed(bar) else "OBSERVED"
            if (
                prior["source_kind"] != kind
                or prior["event_id"] != bar.event_id
                or prior["record_sha256"] != bar.checksum
            ):
                if prior["source_kind"] == "OBSERVED":
                    raise SessionEngineError("test v3 observed source changed")
                replacements.append(
                    BarEvidenceReplacementV3(
                        index=index,
                        prior_source_sha256=canonical_sha256(prior),
                        bar=bar,
                    )
                )
        appended = bars[len(prior_state) :]
        imputed = sum(bar_is_imputed(bar) for bar in bars)
        maximum = 0
        consecutive = 0
        for bar in bars:
            if bar_is_imputed(bar):
                consecutive += 1
                maximum = max(maximum, consecutive)
            else:
                consecutive = 0
        plan = BarEvidenceDeltaPlanV3(
            prior_head=prior_head,
            observed_rowid_cursor=len(bars) - imputed,
            replacements=tuple(replacements),
            appended_bars=appended,
            observed_bar_count=len(bars) - imputed,
            imputed_bar_count=imputed,
            maximum_consecutive_imputed_bars=maximum,
        )
        return (
            plan,
            "session_market_data/buffers/2026-07-21/test-buffer.sqlite3",
        )

    def compare_and_swap_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_lineage_sha256: str,
        observed_rowid_cursor: int,
        replacements: tuple[dict[str, object], ...],
        appended_sources: tuple[dict[str, object], ...],
        observed_bar_count: int,
        imputed_bar_count: int,
        maximum_consecutive_imputed_bars: int,
        lineage_material: dict[str, object],
    ) -> BarEvidenceHeadV3:
        del lineage_material
        self._test_v3_cas_calls = getattr(self, "_test_v3_cas_calls", 0) + 1
        self._test_v3_source_delta_count = (
            getattr(
                self,
                "_test_v3_source_delta_count",
                0,
            )
            + len(replacements)
            + len(appended_sources)
        )
        heads = getattr(self, "_test_bar_evidence_heads_v3", None)
        if heads is None:
            heads = {}
            self._test_bar_evidence_heads_v3 = heads
        states = getattr(self, "_test_bar_evidence_states_v3", None)
        if states is None:
            states = {}
            self._test_bar_evidence_states_v3 = states
        prior = heads.get((run_id, symbol))
        if (0 if prior is None else prior.revision) != expected_revision or (
            None if prior is None else prior.head_sha256
        ) != expected_head_sha256:
            raise SessionEngineError("test v3 bar head compare-and-swap failed")
        state = list(states.get((run_id, symbol), ()))
        for replacement in replacements:
            index = int(replacement["index"])
            if canonical_sha256(state[index]) != replacement["prior_source_sha256"]:
                raise SessionEngineError("test v3 replacement predecessor differs")
            state[index] = dict(replacement["new_source"])
        state.extend(dict(source) for source in appended_sources)
        head = BarEvidenceHeadV3(
            run_id=run_id,
            symbol=symbol,
            revision=expected_revision + 1,
            head_sha256=head_sha256,
            state_count=len(state),
            state_lineage_sha256=state_lineage_sha256,
            observed_bar_count=observed_bar_count,
            imputed_bar_count=imputed_bar_count,
            maximum_consecutive_imputed_bars=maximum_consecutive_imputed_bars,
            observed_rowid_cursor=observed_rowid_cursor,
        )
        states[(run_id, symbol)] = tuple(state)
        heads[(run_id, symbol)] = head
        return head

    def bar_evidence_heads_v3(
        self,
        *,
        run_id: str,
    ) -> tuple[BarEvidenceHeadV3, ...]:
        heads = getattr(self, "_test_bar_evidence_heads_v3", {})
        states = getattr(self, "_test_bar_evidence_states_v3", {})
        selected: list[BarEvidenceHeadV3] = []
        for (head_run_id, symbol), head in heads.items():
            if head_run_id != run_id:
                continue
            selected.append(
                BarEvidenceHeadV3(
                    run_id=head.run_id,
                    symbol=head.symbol,
                    revision=head.revision,
                    head_sha256=head.head_sha256,
                    state_count=head.state_count,
                    state_lineage_sha256=head.state_lineage_sha256,
                    observed_bar_count=head.observed_bar_count,
                    imputed_bar_count=head.imputed_bar_count,
                    maximum_consecutive_imputed_bars=(
                        head.maximum_consecutive_imputed_bars
                    ),
                    observed_rowid_cursor=head.observed_rowid_cursor,
                    state=states[(run_id, symbol)],
                )
            )
        return tuple(sorted(selected, key=lambda item: item.symbol))


class ReferenceStampedStreamFirstSessionDataSource(
    DurableReferenceTestMixin,
    StreamFirstSessionDataSource,
):
    pass


class ReceiptStampedSource(DurableReferenceTestMixin):
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.calls: list[tuple[str, datetime]] = []
        self.quote_calls: list[str] = []
        self.breakout_indices: dict[str, int | None] = {
            symbol: 30 for symbol in FROZEN_UNIVERSE
        }
        self.missing_quote_symbols: set[str] = set()
        self.stale_quote_symbols: set[str] = set()
        self.wide_quote_symbols: set[str] = set()
        self.regress_on_last_read = False
        self.future_availability = False
        self.gap_symbols: set[str] = set()
        self.normalized_gap_symbols: set[str] = set()
        self.duplicate_symbols: set[str] = set()
        self.failures: dict[str, BaseException] = {}
        self.provider_ahead_quote = timedelta(0)
        self.bar_count = 32

    def closed_bars(
        self,
        symbol: str,
        *,
        session: Any,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        del run_id
        self.calls.append((symbol, as_of_utc))
        self.clock.advance(timedelta(milliseconds=1))
        failure = self.failures.get(symbol)
        if failure is not None:
            raise failure
        if self.regress_on_last_read and symbol == FROZEN_UNIVERSE[-1]:
            self.clock.value = as_of_utc - timedelta(milliseconds=1)
        available_at = self.clock()
        if self.future_availability:
            available_at += timedelta(seconds=1)
        bars = []
        for index in range(self.bar_count):
            start = session.open_utc + timedelta(minutes=index)
            breakout = index == self.breakout_indices[symbol]
            bars.append(
                MarketBar(
                    event_id=f"{symbol}-bar-{index}",
                    symbol=symbol,
                    start_at=start,
                    end_at=start + timedelta(minutes=1),
                    available_at=available_at,
                    open=Decimal("100"),
                    high=Decimal("100.50") if breakout else Decimal("100"),
                    low=Decimal("99.90"),
                    close=Decimal("100.50") if breakout else Decimal("100"),
                    volume=Decimal("2000") if breakout else Decimal("1000"),
                    feed=Feed.IEX,
                    sequence=index,
                )
            )
        if symbol in self.gap_symbols or symbol in self.normalized_gap_symbols:
            bars.pop(10)
        if symbol in self.duplicate_symbols:
            bars[11] = replace(bars[11], event_id=bars[10].event_id)
        if symbol in self.normalized_gap_symbols:
            return normalize_live_closed_bars(
                bars,
                symbol=symbol,
                session=session,
                as_of_utc=self.clock(),
                expected_feed=Feed.IEX,
            ).bars
        return tuple(bars)

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        del deadline_at_utc
        self.quote_calls.append(symbol)
        if symbol in self.missing_quote_symbols:
            raise MarketDataUnavailableError("simulated missing quote")
        now = self.clock()
        event_at = (
            now + self.provider_ahead_quote
            if self.provider_ahead_quote
            else now
            - (
                timedelta(seconds=10)
                if symbol in self.stale_quote_symbols
                else timedelta(seconds=1)
            )
        )
        available_at = max(now, event_at)
        ask = Decimal("101") if symbol in self.wide_quote_symbols else Decimal("100.01")
        return MarketQuote(
            event_id=f"{symbol}-quote-{len(self.quote_calls)}",
            symbol=symbol,
            event_at=event_at,
            available_at=available_at,
            bid=Decimal("100"),
            ask=ask,
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=Feed.IEX,
        )

    def exact_bar_batch_reference(
        self,
        *,
        symbol: str,
        session: Any,
        run_id: str,
        bars: tuple[MarketBar, ...],
    ) -> dict[str, object]:
        del run_id
        return test_bar_buffer_reference(symbol=symbol, session=session, bars=bars)


class InclusiveCurrentMinuteTransport:
    """Offline Alpaca stand-in whose bars endpoint includes its end minute."""

    def __init__(self, clock: MutableClock, session: Any) -> None:
        self.clock = clock
        self.session = session
        self.requests: list[object] = []
        self.requested_ends: list[datetime] = []

    def get_json(self, request: object, *, timeout_seconds: float) -> JsonReadResponse:
        del timeout_seconds
        url = str(getattr(request, "url"))
        path = urlsplit(url).path
        if not path.endswith("/bars"):
            raise AssertionError(
                "the no-breakout scan must not request another endpoint"
            )
        query = parse_qs(urlsplit(url).query)
        requested_start = datetime.fromisoformat(
            query["start"][0].replace("Z", "+00:00")
        )
        requested_end = datetime.fromisoformat(query["end"][0].replace("Z", "+00:00"))
        self.requests.append(request)
        self.requested_ends.append(requested_end)
        self.clock.advance(timedelta(milliseconds=1))
        symbol = path.split("/")[3]
        bars: list[dict[str, str]] = []
        for index in range(33):
            start = self.session.open_utc + timedelta(minutes=index)
            # The provider endpoint treats ``end`` as inclusive.  The adapter
            # must therefore keep this forming interval out of this response.
            if requested_start <= start <= requested_end:
                bars.append(
                    {
                        "t": start.isoformat().replace("+00:00", "Z"),
                        "o": "100",
                        "h": "100",
                        "l": "99.90",
                        "c": "100",
                        "v": "1000",
                    }
                )
        return JsonReadResponse(
            {"symbol": symbol, "bars": bars, "next_page_token": None},
            url,
            f"inclusive-bars-{len(self.requests)}",
        )


class CapturingEvidence:
    def __init__(self) -> None:
        self.rows: list[tuple[str, dict[str, object]]] = []

    def append(self, kind: str, payload: object) -> str:
        assert isinstance(payload, dict)
        self.rows.append((kind, payload))
        return f"{len(self.rows):064x}"


class CapturingCausalLedger:
    def __init__(self) -> None:
        self.rows: list[dict[str, object]] = []

    def append(self, **kwargs: object) -> SimpleNamespace:
        self.rows.append(dict(kwargs))
        return SimpleNamespace(record_sha256=f"{10_000 + len(self.rows):064x}")


class CapturingRecord(SimpleNamespace):
    @property
    def exhausted_symbols(self) -> tuple[str, ...]:
        if self.selected_symbol is None:
            return self.locked_symbols
        return self.locked_symbols[:-1]

    @property
    def remaining_symbols(self) -> tuple[str, ...]:
        return tuple(
            symbol for symbol in FROZEN_UNIVERSE if symbol not in self.locked_symbols
        )


class CapturingSessions:
    def __init__(self, run_id: str) -> None:
        self.record = CapturingRecord(
            run_id=run_id,
            session_date=SESSION_DATE.isoformat(),
            selected_symbol=None,
            locked_symbols=(),
            last_candidate_release_sha256=None,
        )
        self.lock_calls: list[dict[str, object]] = []

    def get(self, _session_date: str) -> object:
        return self.record

    def lock_candidate(self, _record: object, **kwargs: object) -> object:
        self.lock_calls.append(kwargs)
        self.record.selected_symbol = kwargs["symbol"]
        self.record.locked_symbols = (*self.record.locked_symbols, kwargs["symbol"])
        return self.record


class AdvancingSessionData(DurableReferenceTestMixin, FakeSessionData):
    def closed_bars(
        self,
        symbol: str,
        *,
        session: Any,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        bars = super().closed_bars(
            symbol,
            session=session,
            as_of_utc=as_of_utc,
            run_id=run_id,
        )
        self.clock.advance(timedelta(milliseconds=1))
        return tuple(replace(bar, available_at=self.clock()) for bar in bars)


class ExpiringCandidateSessionData(DurableReferenceTestMixin, FakeSessionData):
    def __init__(self, clock: MutableClock) -> None:
        super().__init__(clock)
        self.quote_call_counts: dict[str, int] = {}
        self.missing_after_admission: set[str] = set()
        self.expire_after_admission: set[str] = set()

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        count = self.quote_call_counts.get(symbol, 0) + 1
        self.quote_call_counts[symbol] = count
        if count > 1 and symbol in self.missing_after_admission:
            raise MarketDataAdapterError("simulated post-lock quote starvation")
        if count > 1 and symbol in self.expire_after_admission:
            anchor = self.breakouts[symbol]
            assert anchor is not None
            self.clock.value = SESSION.open_utc + timedelta(minutes=anchor + 1 + 5)
        return super().latest_quote(symbol, deadline_at_utc=deadline_at_utc)


class FailingPreBrokerSessionEngine(ProductionCausalSessionEngine):
    def _scan_universe(self, **_kwargs: object) -> object:
        raise DataIntegrityError("private-provider-detail-must-not-be-recorded")


def make_engine(
    clock: MutableClock,
    source: ReceiptStampedSource,
    evidence: CapturingEvidence,
) -> ProductionCausalSessionEngine:
    engine = object.__new__(ProductionCausalSessionEngine)
    engine._causal_evidence_ledger = CapturingCausalLedger()
    engine._now = clock
    engine.data_source = source
    engine.evidence = evidence
    engine.sessions = CapturingSessions("causal-production-run")
    engine.specification_sha256 = SPECIFICATION_SHA256
    engine.manifest_byte_sha256 = MANIFEST_BYTE_SHA256
    engine.risk_policy = paper_canary_policy()
    return engine


def make_strategy() -> OpeningRangeMomentumStrategy:
    return OpeningRangeMomentumStrategy(
        OpeningRangeConfig(expected_feed=Feed.IEX),
        CALENDAR,
        use_context_gates=False,
    )


class PersistentBufferEvidenceFacade:
    """Count the production forwarding contract over one real SQLite buffer."""

    def __init__(self, buffer: PersistentIexEventBuffer, state_root: Path) -> None:
        self.buffer = buffer
        self.state_root = state_root
        self.load_calls = 0
        self.plan_calls = 0
        self.cas_calls = 0
        self.source_delta_count = 0
        self.head_set_calls = 0
        self.vm_step_counter: Callable[[], int] | None = None
        self.unchanged_plan_vm_steps: dict[int, list[int]] = {}

    def load_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHeadV3 | None:
        self.load_calls += 1
        return self.buffer.load_bar_evidence_head_v3(
            run_id=run_id,
            symbol=symbol,
        )

    def plan_bar_evidence_delta_v3(
        self,
        *,
        run_id: str,
        session: object,
        symbol: str,
        prior_head: BarEvidenceHeadV3 | None,
        bars: tuple[MarketBar, ...],
    ) -> tuple[BarEvidenceDeltaPlanV3, str]:
        del session
        self.plan_calls += 1
        before_vm_steps = (
            None if self.vm_step_counter is None else self.vm_step_counter()
        )
        plan = self.buffer.plan_bar_evidence_delta_v3(
            run_id=run_id,
            symbol=symbol,
            prior_head=prior_head,
            bars=bars,
        )
        if before_vm_steps is not None and plan.unchanged:
            assert self.vm_step_counter is not None
            self.unchanged_plan_vm_steps.setdefault(len(bars), []).append(
                self.vm_step_counter() - before_vm_steps
            )
        return plan, self.buffer.path.relative_to(self.state_root).as_posix()

    def compare_and_swap_bar_evidence_head_v3(
        self,
        **kwargs: Any,
    ) -> BarEvidenceHeadV3:
        self.cas_calls += 1
        replacements = tuple(kwargs["replacements"])
        appended_sources = tuple(kwargs["appended_sources"])
        self.source_delta_count += len(replacements) + len(appended_sources)
        return self.buffer.compare_and_swap_bar_evidence_head_v3(**kwargs)

    def bar_evidence_heads_v3(
        self,
        *,
        run_id: str,
    ) -> tuple[BarEvidenceHeadV3, ...]:
        self.head_set_calls += 1
        return self.buffer.bar_evidence_heads_v3(run_id=run_id)


class ProductionCausalSessionEngineTests(unittest.TestCase):
    def test_full_session_delta_evidence_is_linear_and_terminal_has_four_heads(
        self,
    ) -> None:
        clock = MutableClock(SESSION.close_utc + timedelta(seconds=1))
        calendar_sha256 = "c" * 64
        all_bars: dict[str, tuple[MarketBar, ...]] = {}
        for symbol in FROZEN_UNIVERSE:
            all_bars[symbol] = tuple(
                MarketBar(
                    event_id=f"{symbol}-full-day-{minute:03d}",
                    symbol=symbol,
                    start_at=SESSION.open_utc + timedelta(minutes=minute),
                    end_at=SESSION.open_utc + timedelta(minutes=minute + 1),
                    available_at=(
                        SESSION.open_utc + timedelta(minutes=minute + 1, seconds=1)
                    ),
                    open=Decimal("100"),
                    high=Decimal("101"),
                    low=Decimal("99"),
                    close=Decimal("100.5"),
                    volume=Decimal("1000"),
                    feed=Feed.IEX,
                )
                for minute in range(390)
            )

        with TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            risk_policy = paper_canary_policy()
            strategy = registered_v1r2_config(expected_feed=Feed.IEX)
            buffer_path = (
                state_root
                / "session_market_data"
                / "buffers"
                / SESSION.session_date.isoformat()
                / "full-session.sqlite3"
            )
            lineage = SessionMarketLineage(
                session_date=SESSION.session_date,
                session_checksum=SESSION.checksum,
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                risk_policy_sha256=risk_policy.policy_sha256,
                strategy_id=strategy.strategy_id,
                model_id=MODEL_ID,
            )
            evidence = ImmutableSessionEvidence(state_root / "session_evidence")
            with PersistentIexEventBuffer(
                buffer_path,
                symbols=FROZEN_UNIVERSE,
                lineage=lineage,
                clock=clock,
            ) as buffer:
                for symbol in FROZEN_UNIVERSE:
                    for bar in all_bars[symbol]:
                        buffer.ingest_bar(bar)

                source = PersistentBufferEvidenceFacade(buffer, state_root)
                engine = object.__new__(ProductionCausalSessionEngine)
                engine.data_source = source
                engine.evidence = evidence
                engine.specification_sha256 = SPECIFICATION_SHA256
                engine.manifest_byte_sha256 = MANIFEST_BYTE_SHA256
                engine.risk_policy = risk_policy
                emitted: list[str] = []
                latest_by_symbol: dict[str, str] = {}
                sql_statements = 0
                sqlite_vm_steps = 0

                def count_sql(statement: str) -> None:
                    nonlocal sql_statements
                    if (
                        statement.lstrip()
                        .upper()
                        .startswith(
                            (
                                "BEGIN",
                                "COMMIT",
                                "DELETE",
                                "INSERT",
                                "ROLLBACK",
                                "SELECT",
                                "UPDATE",
                            )
                        )
                    ):
                        sql_statements += 1

                def count_sqlite_vm_step() -> int:
                    nonlocal sqlite_vm_steps
                    sqlite_vm_steps += 1
                    return 0

                buffer._connection.set_trace_callback(count_sql)
                buffer._connection.set_progress_handler(count_sqlite_vm_step, 1)
                source.vm_step_counter = lambda: sqlite_vm_steps
                try:
                    for count in range(1, 391):
                        for symbol in FROZEN_UNIVERSE:
                            for _poll in range(12):
                                digest = engine._append_bar_batch_evidence(
                                    run_id="full-session-delta-run",
                                    session=SESSION,
                                    calendar_sha256=calendar_sha256,
                                    symbol=symbol,
                                    bars=all_bars[symbol][:count],
                                    observed_at_utc=clock(),
                                )
                                emitted.append(digest)
                                latest_by_symbol[symbol] = digest

                    terminal_hashes, terminal_heads = (
                        engine._terminal_bar_evidence_references(
                            record=SimpleNamespace(
                                run_id="full-session-delta-run",
                                session_date=SESSION.session_date.isoformat(),
                                calendar_sha256=calendar_sha256,
                                risk_policy_sha256=risk_policy.policy_sha256,
                            ),
                            session=SESSION,
                            evidence_hashes=tuple(emitted),
                        )
                    )
                finally:
                    buffer._connection.set_progress_handler(None, 0)
                    buffer._connection.set_trace_callback(None)

                bar_files = tuple((evidence.root / "bar_batch").glob("*/*.json"))
                total_bytes = sum(path.stat().st_size for path in bar_files)
                self.assertEqual(4 * 390, len(bar_files))
                self.assertLess(total_bytes, 16 * 1024 * 1024)
                self.assertEqual(4 * 390 * 12, source.plan_calls)
                self.assertEqual(4 * 390, source.cas_calls)
                self.assertEqual(4 * 390, source.source_delta_count)
                self.assertEqual(
                    4 * 390 * 11,
                    source.plan_calls - source.cas_calls,
                )
                self.assertEqual(4, source.load_calls)
                self.assertEqual(1, source.head_set_calls)
                self.assertLessEqual(sql_statements, 60_000)
                measured_vm_steps = {
                    count: tuple(source.unchanged_plan_vm_steps[count])
                    for count in (10, 100, 390)
                }
                self.assertTrue(
                    all(len(steps) == 4 * 11 for steps in measured_vm_steps.values()),
                    measured_vm_steps,
                )
                flattened_vm_steps = tuple(
                    step for steps in measured_vm_steps.values() for step in steps
                )
                self.assertLessEqual(max(flattened_vm_steps), 256, measured_vm_steps)
                self.assertLessEqual(
                    max(flattened_vm_steps) - min(flattened_vm_steps),
                    64,
                    measured_vm_steps,
                )

                table_counts = {
                    table: int(
                        buffer._connection.execute(
                            f"SELECT COUNT(*) FROM {table}"
                        ).fetchone()[0]
                    )
                    for table in (
                        "bars",
                        "bar_evidence_heads_v3",
                        "bar_evidence_sources_v3",
                        "bar_evidence_imputed_runs_v3",
                    )
                }
                self.assertEqual(
                    {
                        "bars": 4 * 390,
                        "bar_evidence_heads_v3": 4,
                        "bar_evidence_sources_v3": 4 * 390,
                        "bar_evidence_imputed_runs_v3": 0,
                    },
                    table_counts,
                )
                self.assertIsNotNone(terminal_heads)
                self.assertEqual(4, len(terminal_hashes))
                self.assertEqual(4, len(terminal_heads or ()))
                self.assertEqual(
                    list(FROZEN_UNIVERSE),
                    [head["symbol"] for head in terminal_heads or ()],
                )
                self.assertTrue(
                    all(
                        head["revision"] == 390 and head["result_bar_count"] == 390
                        for head in terminal_heads or ()
                    )
                )

                before_repeat = len(bar_files)
                repeated = engine._append_bar_batch_evidence(
                    run_id="full-session-delta-run",
                    session=SESSION,
                    calendar_sha256=calendar_sha256,
                    symbol="SPY",
                    bars=all_bars["SPY"],
                    observed_at_utc=clock() + timedelta(seconds=5),
                )
                self.assertEqual(latest_by_symbol["SPY"], repeated)
                self.assertEqual(4 * 390 * 12 + 1, source.plan_calls)
                self.assertEqual(4 * 390, source.cas_calls)
                self.assertEqual(
                    before_repeat,
                    len(tuple((evidence.root / "bar_batch").glob("*/*.json"))),
                )

    def test_evidence_references_recover_exact_kind_without_recursive_scan(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary) / "session_evidence"
            evidence = ImmutableSessionEvidence(root)
            digest = evidence.append("bar_batch", {"stable": True})
            self.assertEqual(
                ({"kind": "bar_batch", "sha256": digest},),
                evidence.references((digest, digest)),
            )

            reopened = ImmutableSessionEvidence(root)
            self.assertEqual(
                ({"kind": "bar_batch", "sha256": digest},),
                reopened.references((digest,)),
            )

    def test_evidence_writer_rejects_linked_kind_without_outside_write(self) -> None:
        with TemporaryDirectory() as temporary, TemporaryDirectory() as outside:
            root = Path(temporary) / "session_evidence"
            evidence = ImmutableSessionEvidence(root)
            linked_kind = root / "bar_batch"
            try:
                os.symlink(outside, linked_kind, target_is_directory=True)
            except OSError:
                self.skipTest("directory symlinks are unavailable on this host")

            with self.assertRaisesRegex(SessionEngineError, "link"):
                evidence.append("bar_batch", {"must_not_escape": True})
            self.assertEqual([], list(Path(outside).iterdir()))

    def test_identical_bar_set_reuses_compact_artifact_across_clock_advance(
        self,
    ) -> None:
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        bars = source.closed_bars(
            "SPY",
            session=SESSION,
            as_of_utc=clock(),
            run_id="stable-evidence-run",
        )
        with TemporaryDirectory() as temporary:
            evidence = ImmutableSessionEvidence(Path(temporary) / "session_evidence")
            engine = object.__new__(ProductionCausalSessionEngine)
            engine.data_source = source
            engine.evidence = evidence

            first_payload = engine._bar_batch_evidence_payload(
                run_id="stable-evidence-run",
                session=SESSION,
                symbol="SPY",
                bars=bars,
                observed_at_utc=clock(),
            )
            first = evidence.append("bar_batch", first_payload)
            clock.advance(timedelta(seconds=5))
            second_payload = engine._bar_batch_evidence_payload(
                run_id="stable-evidence-run",
                session=SESSION,
                symbol="SPY",
                bars=bars,
                observed_at_utc=clock(),
            )
            second = evidence.append("bar_batch", second_payload)

            self.assertEqual(first, second)
            self.assertEqual(first_payload, second_payload)
            self.assertNotIn("bars", first_payload)
            self.assertNotIn("requested_as_of_utc", first_payload)
            self.assertNotIn("observed_at_utc", first_payload)
            self.assertEqual(
                1,
                len(list(evidence.root.joinpath("bar_batch").rglob("*.json"))),
            )

            clock.advance(timedelta(minutes=1))
            source.bar_count += 1
            expanded = source.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="stable-evidence-run",
            )
            third = evidence.append(
                "bar_batch",
                engine._bar_batch_evidence_payload(
                    run_id="stable-evidence-run",
                    session=SESSION,
                    symbol="SPY",
                    bars=expanded,
                    observed_at_utc=clock(),
                ),
            )
            self.assertNotEqual(first, third)
            self.assertEqual(
                2,
                len(list(evidence.root.joinpath("bar_batch").rglob("*.json"))),
            )

    def test_imputed_bar_record_is_stable_and_nested_in_compact_batch(self) -> None:
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        source.normalized_gap_symbols.add("SPY")
        bars = source.closed_bars(
            "SPY",
            session=SESSION,
            as_of_utc=clock(),
            run_id="imputed-evidence-run",
        )
        with TemporaryDirectory() as temporary:
            evidence = ImmutableSessionEvidence(Path(temporary) / "session_evidence")
            engine = object.__new__(ProductionCausalSessionEngine)
            engine.data_source = source
            engine.evidence = evidence

            payload = engine._bar_batch_evidence_payload(
                run_id="imputed-evidence-run",
                session=SESSION,
                symbol="SPY",
                bars=bars,
                observed_at_utc=clock(),
            )
            first = evidence.append("bar_batch", payload)
            repeated = evidence.append(
                "bar_batch",
                engine._bar_batch_evidence_payload(
                    run_id="imputed-evidence-run",
                    session=SESSION,
                    symbol="SPY",
                    bars=bars,
                    observed_at_utc=clock() + timedelta(seconds=5),
                ),
            )

            self.assertEqual(first, repeated)
            self.assertEqual(1, len(payload["derived_bar_references"]))
            self.assertEqual(
                1,
                len(list(evidence.root.joinpath("derived_bar_record").rglob("*.json"))),
            )
            self.assertEqual(
                1,
                len(list(evidence.root.joinpath("bar_batch").rglob("*.json"))),
            )

    def test_one_symbol_normalization_limit_does_not_abort_clean_universe(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.failures["DIA"] = LiveBarGapError(
            "live bar absences exceed the fixed consecutive bound",
            feed=Feed.IEX,
            observed_bar_count=21,
            missing_bar_count=11,
            expected_bar_count=32,
            maximum_consecutive_missing_bars=11,
            missing_fraction_bps=3437,
        )
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, _hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual("SPY-bar-30", selections["SPY"].signal.event_id)
        self.assertIsNone(selections["DIA"].signal)
        self.assertEqual("bar_gap_no_trade", selections["DIA"].reason_code)
        rows = [
            payload
            for kind, payload in evidence.rows
            if kind == "symbol_data_no_trade" and payload["symbol"] == "DIA"
        ]
        self.assertEqual(1, len(rows))
        self.assertTrue(rows[0]["counts_available"])
        self.assertEqual("iex", rows[0]["feed"])
        self.assertEqual(21, rows[0]["observed_bar_count"])
        self.assertEqual(0, rows[0]["imputed_bar_count"])
        self.assertEqual(11, rows[0]["missing_bar_count"])
        self.assertEqual(32, rows[0]["expected_bar_count"])
        self.assertEqual(11, rows[0]["maximum_consecutive_missing_bars"])
        self.assertEqual(3437, rows[0]["missing_fraction_bps"])
        self.assertEqual("LiveBarGapError", rows[0]["exception_class"])

    def test_normalized_gap_counts_and_feed_are_durable_session_evidence(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.normalized_gap_symbols.add("DIA")
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, _hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertIsNone(selections["DIA"].signal)
        self.assertEqual(
            "opening_range_imputed_no_trade",
            selections["DIA"].reason_code,
        )
        rows = [
            payload
            for kind, payload in evidence.rows
            if kind == "bar_batch" and payload["symbol"] == "DIA"
        ]
        self.assertEqual(1, len(rows))
        self.assertEqual("iex", rows[0]["feed"])
        self.assertEqual(31, rows[0]["observed_bar_count"])
        self.assertEqual(1, rows[0]["imputed_bar_count"])
        self.assertEqual(32, rows[0]["normalized_bar_count"])
        self.assertEqual(1, rows[0]["maximum_consecutive_imputed_bars"])
        self.assertEqual(312, rows[0]["observed_imputed_fraction_bps"])
        self.assertEqual(
            1,
            sum(
                source_row["source_kind"] == "DERIVED"
                for source_row in rows[0]["appended_sources"]
            ),
        )

    def test_rest_receipt_time_is_used_for_immediate_candidate_lock_handoff(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        decision_at = clock()
        self.assertEqual(4, len(source.calls))
        self.assertTrue(all(call[1] == requested_at for call in source.calls))
        self.assertEqual(5, len(hashes))
        self.assertTrue(
            all("requested_as_of_utc" not in row[1] for row in evidence.rows[:4])
        )
        self.assertTrue(
            all("observed_at_utc" not in row[1] for row in evidence.rows[:4])
        )
        causal_rows = engine._causal_evidence_ledger.rows
        self.assertTrue(
            all(
                row["material"]["decision_at_utc"]
                == decision_at.isoformat().replace("+00:00", "Z")
                for row in causal_rows[:4]
            )
        )

        self.assertEqual(4, len(source.calls))
        self.assertEqual("SPY-bar-30", selections["SPY"].signal.event_id)
        self.assertEqual(decision_at, selections["SPY"].evaluated_at_utc)
        self.assertEqual(
            decision_at,
            engine.sessions.lock_calls[0]["now_utc"],
        )
        lock_rows = [
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_causal_lock"
        ]
        self.assertEqual("SPY-quote-1", lock_rows[0]["admitting_quote_event_id"])
        self.assertTrue(lock_rows[0]["quote_fresh"])
        self.assertTrue(lock_rows[0]["spread_within_bound"])

    def test_expired_signal_is_rejected_before_quote_request(self) -> None:
        failure_session = session_from_eastern(
            date(2026, 8, 14),
            calendar_version="aug14-timestamp-regression-v1",
            source="unit_test",
        )
        failure_calendar = OfficialSessionCalendar(
            (failure_session,),
            covered_dates=(failure_session.session_date,),
            calendar_name=failure_session.calendar_name,
            calendar_version=failure_session.calendar_version,
            source=failure_session.source,
        )
        requested_at = datetime(2026, 8, 14, 14, 38, 7, tzinfo=UTC)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.bar_count = 68
        source.breakout_indices = {
            "SPY": None,
            "QQQ": None,
            "IWM": 41,
            "DIA": None,
        }
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)
        engine.sessions.record.session_date = failure_session.session_date.isoformat()
        strategy = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX),
            failure_calendar,
        )

        selections, _hashes = engine._scan_universe(
            session=failure_session,
            strategy=strategy,
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual("IWM-bar-41", selections["IWM"].signal.event_id)
        self.assertEqual([], source.quote_calls)
        self.assertEqual([], engine.sessions.lock_calls)
        admission = next(
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_quote_admission"
        )
        self.assertEqual("IWM", admission["symbol"])
        self.assertFalse(admission["quote_request_performed"])
        self.assertEqual(
            "admission_signal_expired_before_quote_request",
            admission["reason_code"],
        )
        self.assertEqual(
            datetime(2026, 8, 14, 14, 17, tzinfo=UTC),
            admission["signal_expires_at_utc"],
        )

    def test_bounded_provider_ahead_quote_uses_causal_admission_clock(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.provider_ahead_quote = timedelta(seconds=2)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual(["SPY"], source.quote_calls)
        lock = engine.sessions.lock_calls[0]
        self.assertEqual("SPY", lock["symbol"])
        self.assertEqual(clock() + timedelta(seconds=2), lock["now_utc"])
        lock_row = next(
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_causal_lock"
        )
        self.assertEqual(lock["now_utc"], lock_row["decision_at_utc"])
        self.assertEqual(0, lock_row["admitting_quote_age_microseconds"])

    def test_quote_availability_beyond_skew_bound_fails_closed_with_stage(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.provider_ahead_quote = timedelta(seconds=5, microseconds=1)
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="causal-production-run",
                now=requested_at,
            )

        self.assertEqual("QUOTE_ADMISSION", captured.exception.stage_code.value)
        self.assertEqual(
            "QUOTE_AVAILABILITY_EXCEEDS_SKEW_BOUND",
            captured.exception.relation_code.value,
        )
        evidence = captured.exception.to_evidence()
        self.assertEqual("SPY", evidence["failure_symbol"])
        self.assertEqual(
            clock() + source.provider_ahead_quote,
            evidence["latest_quote_available_at_utc"],
        )
        self.assertFalse(evidence["exception_message_recorded"])
        self.assertFalse(evidence["raw_provider_payload_recorded"])

    def test_inclusive_current_minute_repair_scans_without_broker_stack(
        self,
    ) -> None:
        """Real adapter + stream repair must not abort the production scan."""

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            calendar_source = FakeSessionData(MutableClock(SESSION.open_utc))
            official_calendar = calendar_source.calendar(
                SESSION_DATE,
                SESSION_DATE,
                deadline_at_utc=SESSION.open_utc + timedelta(seconds=20),
            )
            official_session = official_calendar.require_session(SESSION_DATE)
            requested_at = official_session.open_utc + timedelta(minutes=32, seconds=2)
            clock = MutableClock(requested_at)
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            transport = InclusiveCurrentMinuteTransport(clock, official_session)
            market = AlpacaMarketDataRest(transport=transport, clock=clock)
            lineage = SessionMarketLineage(
                session_date=SESSION_DATE,
                session_checksum=official_session.checksum,
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                risk_policy_sha256="d" * 64,
                strategy_id="opening_range_momentum",
                model_id="PRICE_ONLY_CONTROL_V1",
            )
            buffer = PersistentIexEventBuffer(
                root / "stream.sqlite3",
                symbols=FROZEN_UNIVERSE,
                lineage=lineage,
                clock=clock,
            )
            data = ReferenceStampedStreamFirstSessionDataSource(
                buffer=buffer,
                calendar_rest=SimpleNamespace(calendar=calendar_source.calendar),
                market_data_rest=market,
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                risk_policy_sha256="d" * 64,
                strategy_id="opening_range_momentum",
                model_id="PRICE_ONLY_CONTROL_V1",
                clock=clock,
            )
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=1)

                self.assertEqual(SessionStatus.SCANNING, result.status)
                self.assertEqual(0, result.broker_mutations)
                self.assertEqual([], broker.submission_history)
                self.assertEqual(0, factory.count)
                self.assertEqual(len(FROZEN_UNIVERSE), len(transport.requests))
                current_minute = requested_at.replace(second=0, microsecond=0)
                self.assertTrue(
                    all(
                        requested_end < current_minute
                        for requested_end in transport.requested_ends
                    )
                )
                self.assertEqual(
                    {symbol: 32 for symbol in FROZEN_UNIVERSE},
                    {
                        symbol: len(buffer.bars(symbol, as_of_utc=clock()))
                        for symbol in FROZEN_UNIVERSE
                    },
                )
            finally:
                buffer.close()
                factory.close()

    def test_thin_symbol_without_fresh_quote_loses_lock_race_to_spy(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.breakout_indices = {
            "SPY": 31,
            "QQQ": None,
            "IWM": 30,
            "DIA": None,
        }
        source.stale_quote_symbols.add("IWM")
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual(["IWM", "SPY"], source.quote_calls)
        self.assertEqual("SPY", engine.sessions.lock_calls[0]["symbol"])
        admission_rows = [
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_quote_admission"
        ]
        self.assertEqual(1, len(admission_rows))
        self.assertEqual("IWM", admission_rows[0]["symbol"])
        self.assertEqual("admission_quote_stale", admission_rows[0]["reason_code"])
        lock_row = next(
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_causal_lock"
        )
        self.assertEqual("SPY", lock_row["symbol"])
        self.assertEqual("SPY-quote-2", lock_row["admitting_quote_event_id"])

    def test_expired_symbol_releases_and_successor_can_trade(self) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=35, seconds=58))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = ExpiringCandidateSessionData(clock)
            data.broker = broker
            data.breakouts = {
                "SPY": 31,
                "QQQ": None,
                "IWM": 30,
                "DIA": None,
            }
            data.missing_after_admission.add("IWM")
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=12)

                self.assertEqual(SessionStatus.COMPLETE, result.status)
                self.assertEqual("SPY", result.selected_symbol)
                self.assertEqual(2, len(broker.submission_history))
                record = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual(("IWM", "SPY"), record.locked_symbols)
                self.assertEqual(("IWM",), record.exhausted_symbols)

                evidence_root = root / "autonomy" / "session_evidence"
                lock_documents = [
                    (path.stem, json.loads(path.read_text(encoding="utf-8")))
                    for path in evidence_root.joinpath("candidate_causal_lock").rglob(
                        "*.json"
                    )
                ]
                lock_documents.sort(key=lambda item: item[1]["payload"]["lock_ordinal"])
                self.assertEqual(2, len(lock_documents))
                first_lock_sha256, first_lock = lock_documents[0]
                second_lock_sha256, second_lock = lock_documents[1]
                self.assertEqual("IWM", first_lock["payload"]["symbol"])
                self.assertEqual("SPY", second_lock["payload"]["symbol"])
                self.assertTrue(first_lock["payload"]["admitting_quote_event_id"])
                self.assertTrue(second_lock["payload"]["admitting_quote_event_id"])

                release_path = next(
                    evidence_root.joinpath("candidate_data_expiry_release").rglob(
                        "*.json"
                    )
                )
                release = json.loads(release_path.read_text(encoding="utf-8"))
                self.assertEqual(
                    first_lock_sha256,
                    release["payload"]["candidate_lock_sha256"],
                )
                self.assertEqual(
                    release_path.stem,
                    second_lock["payload"]["prior_candidate_release_sha256"],
                )
                self.assertEqual(
                    ["IWM"],
                    second_lock["payload"]["previously_locked_symbols"],
                )
                self.assertEqual(
                    second_lock_sha256,
                    record.last_candidate_lock_sha256,
                )
                self.assertEqual(
                    release_path.stem,
                    record.last_candidate_release_sha256,
                )
                relock_scan_path = next(
                    evidence_root.joinpath("candidate_successor_scan").rglob("*.json")
                )
                relock_scan = json.loads(relock_scan_path.read_text(encoding="utf-8"))
                self.assertEqual(
                    release_path.stem,
                    relock_scan["payload"]["release_evidence_sha256"],
                )
                self.assertEqual(["IWM"], relock_scan["payload"]["excluded_symbols"])
                assert result.receipt_sha256 is not None
                receipt_path = (
                    evidence_root
                    / "session_receipt"
                    / (result.receipt_sha256[:2])
                    / f"{result.receipt_sha256}.json"
                )
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
                self.assertEqual(["IWM", "SPY"], receipt["payload"]["locked_symbols"])
                self.assertEqual(2, receipt["payload"]["candidate_lock_count"])
                self.assertEqual(["IWM"], receipt["payload"]["exhausted_symbols"])
                self.assertEqual(2, receipt["payload"]["symbols_remaining"])
                self.assertEqual(
                    second_lock_sha256,
                    receipt["payload"]["last_candidate_lock_sha256"],
                )
                self.assertEqual(
                    release_path.stem,
                    receipt["payload"]["last_candidate_release_sha256"],
                )
            finally:
                factory.close()

    def test_price_timed_expiry_exhausts_only_symbol_without_retry(self) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=35, seconds=58))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = ExpiringCandidateSessionData(clock)
            data.broker = broker
            data.breakouts = {
                "SPY": None,
                "QQQ": None,
                "IWM": 30,
                "DIA": None,
            }
            data.expire_after_admission.add("IWM")
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=3)

                self.assertEqual(SessionStatus.SCANNING, result.status)
                self.assertEqual([], broker.submission_history)
                record = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual(("IWM",), record.locked_symbols)
                self.assertEqual(("IWM",), record.exhausted_symbols)
                self.assertIsNone(record.selected_symbol)
                evidence_root = root / "autonomy" / "session_evidence"
                self.assertEqual(
                    [],
                    list(
                        evidence_root.joinpath("candidate_data_expiry_release").rglob(
                            "*.json"
                        )
                    ),
                )
                expiry_path = next(
                    evidence_root.joinpath(
                        "candidate_opportunity_expiry_release"
                    ).rglob("*.json")
                )
                expiry = json.loads(expiry_path.read_text(encoding="utf-8"))
                self.assertEqual("signal_expired", expiry["payload"]["reason_code"])
                self.assertEqual(
                    "NONE", expiry["payload"]["price_or_gate_retry_authority"]
                )
                self.assertEqual(
                    [],
                    list(
                        evidence_root.joinpath("candidate_infrastructure_retry").rglob(
                            "*.json"
                        )
                    ),
                )
            finally:
                factory.close()

    def test_two_expiries_continue_to_third_symbol_which_can_trade(self) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=35, seconds=58))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = ExpiringCandidateSessionData(clock)
            data.broker = broker
            data.breakouts = {
                "SPY": 31,
                "QQQ": 32,
                "IWM": 30,
                "DIA": None,
            }
            data.missing_after_admission.update(("IWM", "SPY"))
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=75)

                self.assertEqual(SessionStatus.COMPLETE, result.status)
                self.assertEqual("QQQ", result.selected_symbol)
                self.assertEqual(2, len(broker.submission_history))
                record = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual(("IWM", "SPY", "QQQ"), record.locked_symbols)
                self.assertEqual(("IWM", "SPY"), record.exhausted_symbols)
                evidence_root = root / "autonomy" / "session_evidence"
                self.assertEqual(
                    3,
                    len(
                        list(
                            evidence_root.joinpath("candidate_causal_lock").rglob(
                                "*.json"
                            )
                        )
                    ),
                )
                self.assertEqual(
                    2,
                    len(
                        list(
                            evidence_root.joinpath(
                                "candidate_data_expiry_release"
                            ).rglob("*.json")
                        )
                    ),
                )
                self.assertEqual(
                    [],
                    list(
                        evidence_root.joinpath(
                            "candidate_opportunity_expiry_release"
                        ).rglob("*.json")
                    ),
                )
            finally:
                factory.close()

    def test_session_terminalizes_only_after_all_four_symbols_exhaust(self) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=35, seconds=58))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = ExpiringCandidateSessionData(clock)
            data.broker = broker
            data.breakouts = {"SPY": 31, "QQQ": 32, "IWM": 30, "DIA": 33}
            data.missing_after_admission.update(FROZEN_UNIVERSE)
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=256)

                self.assertEqual(SessionStatus.NO_TRADE, result.status)
                self.assertIn("ALL_SYMBOLS_EXHAUSTED_NO_TRADE", result.reason_codes)
                record = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual(("IWM", "SPY", "QQQ", "DIA"), record.exhausted_symbols)
                self.assertEqual((), record.remaining_symbols)
                self.assertEqual([], broker.submission_history)
                evidence_root = root / "autonomy" / "session_evidence"
                self.assertEqual(
                    4,
                    len(
                        list(
                            evidence_root.joinpath(
                                "candidate_data_expiry_release"
                            ).rglob("*.json")
                        )
                    ),
                )
            finally:
                factory.close()

    def test_exact_and_crossing_entry_cutoff_never_lock_or_submit(self) -> None:
        for offset in (timedelta(0), -timedelta(milliseconds=1)):
            with self.subTest(offset=offset), TemporaryDirectory() as temporary:
                root = Path(temporary)
                early_close = SESSION.open_utc + timedelta(hours=3, minutes=30)
                cutoff = early_close - timedelta(minutes=5)
                clock = MutableClock(cutoff + offset)
                controller = ready_controller(root / "autonomy.sqlite3", clock)
                broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
                data = AdvancingSessionData(clock)
                data.broker = broker
                data.early_close = True
                data.breakouts = {symbol: None for symbol in FROZEN_UNIVERSE}
                data.breakouts["SPY"] = 204
                risk = FakeRiskSnapshotSource(clock, broker)
                factory = PersistentFakeStackFactory(
                    clock=clock,
                    controller=controller,
                    root=root,
                    broker=broker,
                )
                try:
                    engine = ProductionCausalSessionEngine(
                        state_root=root,
                        controller=controller,
                        data_source=data,
                        risk_snapshot_source=risk,
                        stack_factory=factory,
                        trade_updates=FakeTradeUpdates(clock, broker),
                        specification_sha256=SPECIFICATION_SHA256,
                        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                        now=clock,
                        sleeper=clock.sleep,
                    )

                    result = engine.run()

                    self.assertEqual(SessionStatus.NO_TRADE, result.status)
                    self.assertIn(
                        "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",
                        result.reason_codes,
                    )
                    self.assertEqual([], broker.submission_history)
                    record = engine.sessions.get(SESSION_DATE.isoformat())
                    self.assertIsNotNone(record)
                    self.assertIsNone(record.selected_symbol)
                finally:
                    factory.close()

    def test_post_read_clock_regression_fails_closed(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.regress_on_last_read = True
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="regressing-clock-run",
                now=requested_at,
            )
        self.assertEqual("DECISION_CLOCK", captured.exception.stage_code.value)
        self.assertEqual(
            "CLOCK_REGRESSED_DURING_READ",
            captured.exception.relation_code.value,
        )
        self.assertFalse(captured.exception.to_evidence()["exception_message_recorded"])

    def test_bar_unavailable_at_post_read_clock_fails_closed(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.future_availability = True
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="future-availability-run",
                now=requested_at,
            )
        self.assertEqual("BAR_AVAILABILITY", captured.exception.stage_code.value)
        self.assertEqual(
            "BAR_AVAILABLE_AFTER_DECISION",
            captured.exception.relation_code.value,
        )

    def test_one_symbol_bar_gap_is_explicit_no_trade_not_universe_failure(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.add("DIA")
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual("SPY-bar-30", selections["SPY"].signal.event_id)
        self.assertIsNone(selections["DIA"].signal)
        self.assertEqual("bar_gap_no_trade", selections["DIA"].reason_code)
        self.assertEqual("SPY", engine.sessions.lock_calls[0]["symbol"])
        self.assertEqual(6, len(hashes))
        causal = engine._causal_evidence_ledger.rows
        self.assertEqual(4, len(causal))
        self.assertTrue(all(row["material"]["feed"] == "iex" for row in causal))
        self.assertTrue(
            all(row["material"]["causal_at_decision"] is True for row in causal)
        )
        gap_rows = [row for row in evidence.rows if row[0] == "symbol_data_no_trade"]
        self.assertEqual(1, len(gap_rows))
        self.assertEqual("DIA", gap_rows[0][1]["symbol"])
        self.assertEqual("bar_gap_no_trade", gap_rows[0][1]["reason_code"])
        self.assertEqual(f"{4:064x}", gap_rows[0][1]["bar_batch_sha256"])

    def test_gapped_tie_break_winner_cannot_hide_clean_candidate(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.add("SPY")
        engine = make_engine(clock, source, CapturingEvidence())

        selections, _hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertIsNone(selections["SPY"].signal)
        self.assertEqual("bar_gap_no_trade", selections["SPY"].reason_code)
        self.assertEqual("QQQ", engine.sessions.lock_calls[0]["symbol"])

    def test_all_gapped_symbols_produce_no_candidates_or_broker_stack(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.update(FROZEN_UNIVERSE)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertTrue(all(item.signal is None for item in selections.values()))
        self.assertTrue(
            all(item.reason_code == "bar_gap_no_trade" for item in selections.values())
        )
        self.assertEqual([], engine.sessions.lock_calls)
        self.assertEqual(8, len(hashes))

    def test_duplicate_events_remain_global_data_integrity_failure(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.duplicate_symbols.add("QQQ")
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaisesRegex(DataIntegrityError, "duplicate bar events"):
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="causal-production-run",
                now=requested_at,
            )

    def test_transport_failure_is_retryable_per_symbol_and_scan_continues(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.failures["SPY"] = MarketDataUnavailableError(
            "Alpaca read failed at stock_bars"
        )
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual(4, len(source.calls))
        self.assertIsNone(selections["SPY"].signal)
        self.assertEqual(
            "market_data_availability_retry_no_trade",
            selections["SPY"].reason_code,
        )
        self.assertEqual("QQQ", engine.sessions.lock_calls[0]["symbol"])
        self.assertEqual(5, len(hashes))
        retry_rows = [
            payload for kind, payload in evidence.rows if kind == "symbol_data_no_trade"
        ]
        self.assertEqual(1, len(retry_rows))
        self.assertEqual("SPY", retry_rows[0]["symbol"])
        self.assertIs(True, retry_rows[0]["retryable"])
        self.assertEqual(
            "MarketDataUnavailableError",
            retry_rows[0]["exception_class"],
        )
        self.assertNotIn(
            "Alpaca read failed",
            json.dumps(retry_rows[0], sort_keys=True, default=str),
        )

    def test_deadline_and_retryable_http_failures_are_per_symbol_no_trade(
        self,
    ) -> None:
        failures = (
            MarketDataUnavailableError("Alpaca read deadline already expired"),
            MarketDataUnavailableError("Alpaca read failed at stock_bars (HTTP 429)"),
            MarketDataUnavailableError("Alpaca read failed at stock_bars (HTTP 503)"),
            TimeoutError("socket detail"),
            ConnectionError("network detail"),
        )
        for failure in failures:
            with self.subTest(failure=type(failure).__name__):
                requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
                clock = MutableClock(requested_at)
                source = ReceiptStampedSource(clock)
                source.failures["DIA"] = failure
                engine = make_engine(clock, source, CapturingEvidence())

                selections, _hashes = engine._scan_universe(
                    session=SESSION,
                    strategy=make_strategy(),
                    run_id="causal-production-run",
                    now=requested_at,
                )

                self.assertIsNone(selections["DIA"].signal)
                self.assertEqual(
                    "market_data_availability_retry_no_trade",
                    selections["DIA"].reason_code,
                )
                self.assertEqual("SPY", engine.sessions.lock_calls[0]["symbol"])

    def test_all_transport_failures_leave_session_retryable_without_candidate(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.failures = {
            symbol: MarketDataUnavailableError("deadline") for symbol in FROZEN_UNIVERSE
        }
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertTrue(all(item.signal is None for item in selections.values()))
        self.assertTrue(
            all(
                item.reason_code == "market_data_availability_retry_no_trade"
                for item in selections.values()
            )
        )
        self.assertEqual([], engine.sessions.lock_calls)
        self.assertEqual(4, len(hashes))

    def test_hard_market_data_errors_still_block_the_entire_scan(self) -> None:
        hard_failures = (
            MarketDataAdapterError("Alpaca read failed at stock_bars (HTTP 403)"),
            MarketDataAdapterError("Alpaca read failed at stock_bars (HTTP 503)"),
            MarketDataBoundExceeded("stock_bars backfill hit its pagination bound"),
            MarketDataAdapterError("Alpaca read response origin changed"),
            MarketDataAdapterError("Alpaca stock bars payload must be an object"),
            DataIntegrityError("duplicate bar events"),
            TimestampIntegrityError("bar is not closed and available at as_of"),
        )
        for failure in hard_failures:
            with self.subTest(failure=str(failure)):
                requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
                clock = MutableClock(requested_at)
                source = ReceiptStampedSource(clock)
                source.failures["SPY"] = failure
                engine = make_engine(clock, source, CapturingEvidence())

                expected = (
                    SanitizedTimestampFailure
                    if isinstance(failure, TimestampIntegrityError)
                    else type(failure)
                )
                with self.assertRaises(expected) as captured:
                    engine._scan_universe(
                        session=SESSION,
                        strategy=make_strategy(),
                        run_id="causal-production-run",
                        now=requested_at,
                    )

                if isinstance(failure, TimestampIntegrityError):
                    self.assertEqual(
                        "PROVIDER_BINDING", captured.exception.stage_code.value
                    )
                    self.assertEqual(
                        "INVALID_OR_UNORDERED_PROVIDER_TIMESTAMP",
                        captured.exception.relation_code.value,
                    )

                self.assertEqual(["SPY"], [symbol for symbol, _at in source.calls])
                self.assertEqual([], engine.sessions.lock_calls)

    def test_generic_pre_broker_failure_records_only_sanitized_exception_class(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = AdvancingSessionData(clock)
            data.broker = broker
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = FailingPreBrokerSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=1)

                self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
                self.assertEqual(
                    (
                        "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED_"
                        "DataIntegrityError",
                    ),
                    result.reason_codes,
                )
                self.assertEqual(0, result.broker_mutations)
                self.assertEqual([], broker.submission_history)
                failure_paths = list(
                    (
                        root
                        / "autonomy"
                        / "session_evidence"
                        / "session_engine_failure"
                    ).rglob("*.json")
                )
                self.assertEqual(1, len(failure_paths))
                failure_text = failure_paths[0].read_text(encoding="utf-8")
                failure = json.loads(failure_text)
                self.assertEqual(
                    "DataIntegrityError",
                    failure["payload"]["exception_class"],
                )
                self.assertEqual(
                    "BEFORE_STACK_REFERENCE_ACQUIRED",
                    failure["payload"]["failing_step"],
                )
                self.assertIs(
                    False,
                    failure["payload"]["exception_message_recorded"],
                )
                self.assertEqual(
                    "BEFORE_STACK_FACTORY_INVOCATION",
                    failure["payload"]["failure_boundary"],
                )
                self.assertIs(
                    False,
                    failure["payload"]["broker_stack_reference_acquired"],
                )
                self.assertEqual(
                    "NOT_STARTED",
                    failure["payload"]["broker_stack_construction_status"],
                )
                self.assertNotIn(
                    "broker_stack_constructed",
                    failure["payload"],
                )
                self.assertNotIn(
                    "private-provider-detail-must-not-be-recorded",
                    failure_text,
                )
            finally:
                factory.close()

    def test_stack_factory_failure_preserves_recovery_without_claiming_never_started(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = AdvancingSessionData(clock)
            data.broker = broker
            risk = FakeRiskSnapshotSource(clock, broker)

            def failing_factory(**_kwargs: object) -> object:
                raise RuntimeError("private-construction-detail-must-not-be-recorded")

            engine = ProductionCausalSessionEngine(
                state_root=root,
                controller=controller,
                data_source=data,
                risk_snapshot_source=risk,
                stack_factory=failing_factory,
                trade_updates=FakeTradeUpdates(clock, broker),
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                now=clock,
                sleeper=clock.sleep,
            )
            calendar = engine._calendar(clock())
            session = calendar.require_session(SESSION_DATE)
            record = engine.sessions.ensure(
                session,
                calendar.checksum,
                engine.risk_policy,
            )
            record = engine.sessions.lock_candidate(
                record,
                symbol="SPY",
                signal_event_id="bar-SPY-30",
                signal_created_at_utc=session.open_utc + timedelta(minutes=31),
                now_utc=clock(),
            )
            engine.sessions.update(
                record,
                state="ENTRY_ACTIVE",
                next_run_at_utc=clock(),
            )

            result = engine.run(max_iterations=1)

            self.assertEqual(SessionStatus.RECOVERY_DUE, result.status)
            self.assertEqual(
                ("PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE",),
                result.reason_codes,
            )
            self.assertEqual(0, result.broker_mutations)
            self.assertEqual([], broker.submission_history)
            persisted = engine.sessions.get(SESSION_DATE)
            self.assertIsNotNone(persisted)
            assert persisted is not None
            self.assertEqual("RECOVERY_DUE", persisted.state)
            self.assertEqual(
                "PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE",
                persisted.terminal_reason,
            )
            failure_paths = list(
                (
                    root / "autonomy" / "session_evidence" / "session_engine_failure"
                ).rglob("*.json")
            )
            self.assertEqual(1, len(failure_paths))
            failure_text = failure_paths[0].read_text(encoding="utf-8")
            failure = json.loads(failure_text)["payload"]
            self.assertEqual(
                "STACK_FACTORY_INVOCATION_BEFORE_REFERENCE",
                failure["failure_boundary"],
            )
            self.assertEqual("RuntimeError", failure["exception_class"])
            self.assertIs(False, failure["broker_stack_reference_acquired"])
            self.assertEqual(
                "NOT_CONFIRMED",
                failure["broker_stack_construction_status"],
            )
            self.assertNotIn("broker_stack_constructed", failure)
            self.assertNotIn(
                "private-construction-detail-must-not-be-recorded",
                failure_text,
            )

    def test_stack_factory_trusted_runtime_literal_is_recorded_safely(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = AdvancingSessionData(clock)
            data.broker = broker
            risk = FakeRiskSnapshotSource(clock, broker)
            expected_message = (
                "cleanup-only composition requires durable owned exposure"
            )

            def failing_factory(**_kwargs: object) -> object:
                raise TrustedRuntimeError(expected_message)

            engine = ProductionCausalSessionEngine(
                state_root=root,
                controller=controller,
                data_source=data,
                risk_snapshot_source=risk,
                stack_factory=failing_factory,
                trade_updates=FakeTradeUpdates(clock, broker),
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                now=clock,
                sleeper=clock.sleep,
            )
            calendar = engine._calendar(clock())
            session = calendar.require_session(SESSION_DATE)
            record = engine.sessions.ensure(
                session,
                calendar.checksum,
                engine.risk_policy,
            )
            record = engine.sessions.lock_candidate(
                record,
                symbol="SPY",
                signal_event_id="bar-SPY-30",
                signal_created_at_utc=session.open_utc + timedelta(minutes=31),
                now_utc=clock(),
            )
            engine.sessions.update(
                record,
                state="ENTRY_ACTIVE",
                next_run_at_utc=clock(),
            )

            result = engine.run(max_iterations=1)

            self.assertEqual(SessionStatus.RECOVERY_DUE, result.status)
            failure_path = next(
                (
                    root / "autonomy" / "session_evidence" / "session_engine_failure"
                ).rglob("*.json")
            )
            failure_text = failure_path.read_text(encoding="utf-8")
            failure = json.loads(failure_text)["payload"]
            self.assertEqual("TrustedRuntimeError", failure["exception_class"])
            self.assertIs(True, failure["exception_message_recorded"])
            self.assertEqual(expected_message, failure["exception_message"])
            self.assertNotIn("test-paper-key", failure_text)
            self.assertEqual([], broker.submission_history)


if __name__ == "__main__":
    unittest.main()
