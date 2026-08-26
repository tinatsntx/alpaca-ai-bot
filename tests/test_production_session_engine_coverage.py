"""Focused safety-path coverage for the production causal session boundary."""

from __future__ import annotations

import unittest
from datetime import timedelta
from types import SimpleNamespace

from alpaca_bot.autonomous_session import SessionEngineError
from alpaca_bot.data import MarketBar, TimestampIntegrityError
from alpaca_bot.production_session_engine import (
    SanitizedTimestampFailure,
    _head_int_value,
    _head_value,
    _sanitized_exception_class,
    _source_lineage_sha256,
)
from alpaca_bot.strategy import OpeningRangeMomentumStrategy, QualifyingSignalSelection
from alpaca_bot.timestamp_diagnostics import TimestampFailureStage, TimestampRelation
from tests.test_production_session_engine import (
    SESSION,
    SPECIFICATION_SHA256,
    CapturingEvidence,
    MutableClock,
    ReceiptStampedSource,
    make_engine,
    make_strategy,
)


class ProductionSessionEngineCoverageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = MutableClock(SESSION.open_utc + timedelta(minutes=32))
        self.source = ReceiptStampedSource(self.clock)
        self.evidence = CapturingEvidence()
        self.engine = make_engine(self.clock, self.source, self.evidence)
        self.bars = self.source.closed_bars(
            "SPY",
            session=SESSION,
            as_of_utc=self.clock(),
            run_id="coverage-run",
        )

    def _append_first_head(self) -> dict[str, object]:
        self.engine._append_bar_batch_evidence(
            run_id="coverage-run",
            session=SESSION,
            calendar_sha256=SPECIFICATION_SHA256,
            symbol="SPY",
            bars=self.bars,
            observed_at_utc=self.clock(),
        )
        return self.evidence.rows[-1][1]

    def test_serialized_head_helpers_reject_ambiguous_integer_forms(self) -> None:
        self.assertEqual(7, _head_int_value({"revision": 7}, "revision"))
        self.assertEqual(8, _head_int_value(SimpleNamespace(revision=8), "revision"))
        self.assertIsNone(_head_value(SimpleNamespace(), "missing"))
        for invalid in (True, "7", None):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(SessionEngineError, "revision is invalid"):
                    _head_int_value({"revision": invalid}, "revision")

    def test_lineage_and_exception_class_are_canonical_and_sanitized(self) -> None:
        first = _source_lineage_sha256(({"event_id": "one"},))
        self.assertEqual(64, len(first))
        self.assertNotEqual(first, _source_lineage_sha256(({"event_id": "two"},)))
        unsafe = type("unsafe-error", (Exception,), {})
        self.assertEqual("Exception", _sanitized_exception_class(unsafe()))

    def test_bar_payload_rejects_missing_or_malformed_durable_reference(self) -> None:
        for replacement, expected in (
            (None, "requires a durable buffer reference"),
            (lambda **_kwargs: object(), "buffer reference is invalid"),
            (
                lambda **_kwargs: {"schema_version": "wrong"},
                "buffer reference differs",
            ),
        ):
            with self.subTest(expected=expected):
                source = ReceiptStampedSource(self.clock)
                if replacement is None:
                    source.exact_bar_batch_reference = None  # type: ignore[method-assign]
                else:
                    source.exact_bar_batch_reference = replacement  # type: ignore[method-assign]
                engine = make_engine(self.clock, source, CapturingEvidence())
                with self.assertRaisesRegex(SessionEngineError, expected):
                    engine._bar_batch_evidence_payload(
                        run_id="coverage-run",
                        session=SESSION,
                        symbol="SPY",
                        bars=self.bars,
                        observed_at_utc=self.clock(),
                    )

    def test_delta_evidence_rejects_invalid_contracts_before_advancing_head(
        self,
    ) -> None:
        cases = (
            ("calendar", lambda source: None, "calendar lineage is invalid"),
            (
                "missing-store",
                lambda source: setattr(source, "load_bar_evidence_head_v3", None),
                "requires a durable v3 delta store",
            ),
            (
                "invalid-plan",
                lambda source: setattr(
                    source, "plan_bar_evidence_delta_v3", lambda **_kwargs: object()
                ),
                "delta plan is invalid",
            ),
        )
        for name, configure, expected in cases:
            with self.subTest(name=name):
                source = ReceiptStampedSource(self.clock)
                configure(source)
                engine = make_engine(self.clock, source, CapturingEvidence())
                calendar_sha = (
                    "not-a-digest" if name == "calendar" else SPECIFICATION_SHA256
                )
                with self.assertRaisesRegex(SessionEngineError, expected):
                    engine._append_bar_batch_evidence(
                        run_id="coverage-run",
                        session=SESSION,
                        calendar_sha256=calendar_sha,
                        symbol="SPY",
                        bars=self.bars,
                        observed_at_utc=self.clock(),
                    )

    def test_restart_revalidates_persisted_head_and_unchanged_delta(self) -> None:
        payload = self._append_first_head()
        digest = f"{len(self.evidence.rows):064x}"
        self.evidence.read_document = lambda kind, sha: {"payload": payload}  # type: ignore[attr-defined]
        restarted = make_engine(self.clock, self.source, self.evidence)
        self.assertEqual(
            digest,
            restarted._append_bar_batch_evidence(
                run_id="coverage-run",
                session=SESSION,
                calendar_sha256=SPECIFICATION_SHA256,
                symbol="SPY",
                bars=self.bars,
                observed_at_utc=self.clock(),
            ),
        )

    def test_restart_rejects_non_mapping_and_scope_changed_payloads(self) -> None:
        payload = self._append_first_head()
        for document, expected in (
            ({"payload": "not-a-mapping"}, "restart head envelope is invalid"),
            (
                {
                    "payload": {
                        **payload,
                        "session_date": "1999-01-01",
                    }
                },
                "restart head envelope differs",
            ),
        ):
            with self.subTest(expected=expected):
                self.evidence.read_document = (  # type: ignore[attr-defined]
                    lambda _kind, _sha, document=document: document
                )
                restarted = make_engine(self.clock, self.source, self.evidence)
                with self.assertRaisesRegex(SessionEngineError, expected):
                    restarted._append_bar_batch_evidence(
                        run_id="coverage-run",
                        session=SESSION,
                        calendar_sha256=SPECIFICATION_SHA256,
                        symbol="SPY",
                        bars=self.bars,
                        observed_at_utc=self.clock(),
                    )

    def test_delta_evidence_rejects_empty_unchanged_and_failed_cas(self) -> None:
        source = ReceiptStampedSource(self.clock)
        source.plan_bar_evidence_delta_v3 = lambda **_kwargs: (  # type: ignore[method-assign]
            SimpleNamespace(unchanged=True),
            "buffer.sqlite3",
        )
        engine = make_engine(self.clock, source, CapturingEvidence())
        with self.assertRaisesRegex(SessionEngineError, "empty v3 evidence"):
            engine._append_bar_batch_evidence(
                run_id="coverage-run",
                session=SESSION,
                calendar_sha256=SPECIFICATION_SHA256,
                symbol="SPY",
                bars=self.bars,
                observed_at_utc=self.clock(),
            )

    def test_delta_evidence_validates_replacement_and_append_shapes(self) -> None:
        def plan_with(
            replacements: object,
            appended_bars: object,
        ) -> SimpleNamespace:
            return SimpleNamespace(
                unchanged=False,
                replacements=replacements,
                appended_bars=appended_bars,
                observed_bar_count=len(self.bars),
                imputed_bar_count=0,
                maximum_consecutive_imputed_bars=0,
                observed_rowid_cursor=len(self.bars),
            )

        def append_for(plan: SimpleNamespace) -> None:
            self.source.plan_bar_evidence_delta_v3 = (  # type: ignore[method-assign]
                lambda **_kwargs: (plan, "buffer.sqlite3")
            )
            self.engine._bar_evidence_v3_head_cache = {}
            self.engine._append_bar_batch_evidence(
                run_id="coverage-run",
                session=SESSION,
                calendar_sha256=SPECIFICATION_SHA256,
                symbol="SPY",
                bars=self.bars,
                observed_at_utc=self.clock(),
            )

        with self.assertRaisesRegex(SessionEngineError, "delta sources are invalid"):
            append_for(plan_with("not-a-sequence", ()))
        with self.assertRaisesRegex(SessionEngineError, "appended bar is invalid"):
            append_for(plan_with((), (object(),)))
        bad_replacement = SimpleNamespace(
            index=0,
            prior_source_sha256="not-validated-by-this-boundary",
            bar="not-a-market-bar",
        )
        with self.assertRaisesRegex(SessionEngineError, "replacement bar is invalid"):
            append_for(plan_with((bad_replacement,), ()))

        valid_replacement = SimpleNamespace(
            index=0,
            prior_source_sha256="not-validated-by-this-boundary",
            bar=self.bars[0],
        )
        self.source.compare_and_swap_bar_evidence_head_v3 = (  # type: ignore[method-assign]
            lambda **kwargs: SimpleNamespace(
                revision=1,
                head_sha256=kwargs["head_sha256"],
            )
        )
        append_for(plan_with((valid_replacement,), (self.bars[1],)))

        source = ReceiptStampedSource(self.clock)
        source.compare_and_swap_bar_evidence_head_v3 = lambda **_kwargs: None  # type: ignore[method-assign]
        engine = make_engine(self.clock, source, CapturingEvidence())
        with self.assertRaisesRegex(SessionEngineError, "compare-and-swap failed"):
            engine._append_bar_batch_evidence(
                run_id="coverage-run",
                session=SESSION,
                calendar_sha256=SPECIFICATION_SHA256,
                symbol="SPY",
                bars=self.bars,
                observed_at_utc=self.clock(),
            )

    def test_terminal_references_reject_missing_and_malformed_heads(self) -> None:
        record = SimpleNamespace(
            run_id="coverage-run",
            session_date=SESSION.session_date.isoformat(),
            calendar_sha256=SPECIFICATION_SHA256,
            risk_policy_sha256=self.engine.risk_policy.policy_sha256,
        )
        self.source.bar_evidence_heads_v3 = None  # type: ignore[method-assign]
        with self.assertRaisesRegex(
            SessionEngineError, "requires durable lineage heads"
        ):
            self.engine._terminal_bar_evidence_references(
                record=record, session=SESSION, evidence_hashes=()
            )

        source = ReceiptStampedSource(self.clock)
        source.bar_evidence_heads_v3 = lambda **_kwargs: (  # type: ignore[method-assign]
            SimpleNamespace(symbol="NOT-A-SYMBOL"),
        )
        engine = make_engine(self.clock, source, CapturingEvidence())
        with self.assertRaisesRegex(SessionEngineError, "symbol set differs"):
            engine._terminal_bar_evidence_references(
                record=record, session=SESSION, evidence_hashes=()
            )

    def test_terminal_references_reject_bad_cardinality_state_and_scope(self) -> None:
        record = SimpleNamespace(
            run_id="coverage-run",
            session_date=SESSION.session_date.isoformat(),
            calendar_sha256=SPECIFICATION_SHA256,
            risk_policy_sha256=self.engine.risk_policy.policy_sha256,
        )
        self.source.bar_evidence_heads_v3 = lambda **_kwargs: (  # type: ignore[method-assign]
            *(SimpleNamespace(symbol="SPY") for _ in range(5)),
        )
        with self.assertRaisesRegex(SessionEngineError, "head set is invalid"):
            self.engine._terminal_bar_evidence_references(
                record=record, session=SESSION, evidence_hashes=()
            )

        incomplete = SimpleNamespace(
            symbol="SPY",
            head_sha256="a" * 64,
            revision=1,
            state_count=1,
            state_lineage_sha256="b" * 64,
            state=(),
        )
        self.source.bar_evidence_heads_v3 = lambda **_kwargs: (incomplete,)  # type: ignore[method-assign]
        with self.assertRaisesRegex(SessionEngineError, "was not materialized"):
            self.engine._terminal_bar_evidence_references(
                record=record, session=SESSION, evidence_hashes=()
            )

        scope_changed = SimpleNamespace(
            symbol="SPY",
            head_sha256="a" * 64,
            revision=1,
            state_count=0,
            state_lineage_sha256="b" * 64,
            state=(),
        )
        self.source.bar_evidence_heads_v3 = lambda **_kwargs: (scope_changed,)  # type: ignore[method-assign]
        self.evidence.read_document = lambda _kind, _sha: {"payload": {}}  # type: ignore[attr-defined]
        with self.assertRaisesRegex(SessionEngineError, "head scope differs"):
            self.engine._terminal_bar_evidence_references(
                record=record, session=SESSION, evidence_hashes=()
            )

    def test_delta_rejects_invalid_market_bar_source_digest(self) -> None:
        class InvalidChecksumBar(MarketBar):
            @property
            def checksum(self) -> str:
                return "not-a-sha256"

        original = self.bars[0]
        invalid = InvalidChecksumBar(
            event_id=original.event_id,
            symbol=original.symbol,
            start_at=original.start_at,
            end_at=original.end_at,
            available_at=original.available_at,
            open=original.open,
            high=original.high,
            low=original.low,
            close=original.close,
            volume=original.volume,
            feed=original.feed,
            sequence=original.sequence,
        )
        self.source.plan_bar_evidence_delta_v3 = lambda **_kwargs: (  # type: ignore[method-assign]
            SimpleNamespace(
                unchanged=False,
                replacements=(),
                appended_bars=(invalid,),
                observed_bar_count=1,
                imputed_bar_count=0,
                maximum_consecutive_imputed_bars=0,
                observed_rowid_cursor=1,
            ),
            "buffer.sqlite3",
        )
        with self.assertRaisesRegex(SessionEngineError, "source identity digest"):
            self.engine._append_bar_batch_evidence(
                run_id="coverage-run",
                session=SESSION,
                calendar_sha256=SPECIFICATION_SHA256,
                symbol="SPY",
                bars=self.bars,
                observed_at_utc=self.clock(),
            )

    def test_quote_clock_rejects_regression_and_handles_absent_quote(self) -> None:
        requested = self.clock()
        self.clock.value = requested - timedelta(microseconds=1)
        with self.assertRaises(SanitizedTimestampFailure):
            self.engine._quote_admission_observed_at(
                quote_requested_at=requested,
                quote=None,
            )
        self.clock.value = requested
        self.assertEqual(
            requested,
            self.engine._quote_admission_observed_at(
                quote_requested_at=requested,
                quote=None,
            ),
        )

    def test_scan_rejects_invalid_request_clock_before_provider_read(self) -> None:
        with self.assertRaises(SanitizedTimestampFailure):
            self.engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="coverage-run",
                now="not-a-timestamp",  # type: ignore[arg-type]
            )
        self.assertEqual([], self.source.calls[1:])

    def test_scan_sanitizes_a_strategy_clock_rejection_after_causal_read(self) -> None:
        class TimestampRejectingStrategy(OpeningRangeMomentumStrategy):
            def select_qualifying_signal(
                self, **_kwargs: object
            ) -> QualifyingSignalSelection:
                raise TimestampIntegrityError("strategy-private-clock-detail")

        baseline = make_strategy()
        strategy = TimestampRejectingStrategy(
            baseline.config,
            baseline.calendar,
            use_context_gates=baseline.use_context_gates,
        )
        with self.assertRaises(SanitizedTimestampFailure) as raised:
            self.engine._scan_universe(
                session=SESSION,
                strategy=strategy,
                run_id="coverage-run",
                now=self.clock(),
            )
        failure = raised.exception
        self.assertEqual(TimestampFailureStage.STRATEGY_EVALUATION, failure.stage_code)
        self.assertEqual(
            TimestampRelation.EVALUATION_CLOCK_REJECTED_CLOSED_BAR,
            failure.relation_code,
        )
        self.assertEqual("SPY", failure.symbol)
        self.assertNotIn("strategy-private-clock-detail", str(failure))
        self.assertNotIn("strategy-private-clock-detail", str(failure.to_evidence()))


if __name__ == "__main__":
    unittest.main()
