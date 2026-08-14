"""Causal production boundary around the frozen paper session engine.

The frozen engine captures its loop clock immediately before asking the market
data source for a universe snapshot.  A real REST response is necessarily
received after that clock value, so evaluating it against the pre-request time
would either backdate the data or reject every fallback response.  This module
keeps the frozen strategy and executor unchanged: it evaluates the completed
read at a fresh clock value and hands the causally evaluated selection back to
the frozen engine for its existing immediate durable candidate lock.
"""

from __future__ import annotations

import re
from datetime import datetime

from .bar_gap_policy import BAR_GAP_FILL_CONTRACT
from .autonomous_session import (
    FROZEN_UNIVERSE,
    ScheduledPaperSessionEngine,
)
from .data import (
    DataGapError,
    MarketQuote,
    TimestampIntegrityError,
    require_feed,
    require_utc,
)
from .evidence_ledgers import EvidenceLedgerKind, ImmutableEvidenceLedger
from .live_bar_gap_normalization import (
    LiveBarGapError,
    summarize_live_bar_batch,
)
from .market_calendar import MarketSession
from .market_data_adapter import MAX_PROVIDER_CLOCK_SKEW, MarketDataUnavailableError
from .strategy import OpeningRangeMomentumStrategy, QualifyingSignalSelection
from .timestamp_diagnostics import (
    SanitizedTimestampFailure,
    TimestampFailureStage,
    TimestampRelation,
)


_SAFE_EXCEPTION_CLASS = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")


def _sanitized_exception_class(error: BaseException) -> str:
    name = type(error).__name__
    return name if _SAFE_EXCEPTION_CLASS.fullmatch(name) else "Exception"


def _is_retryable_market_data_availability_failure(
    error: BaseException,
) -> bool:
    """Classify only transport/deadline availability failures as retryable."""

    return isinstance(
        error,
        (MarketDataUnavailableError, ConnectionError, TimeoutError),
    )


class ProductionCausalSessionEngine(ScheduledPaperSessionEngine):
    """Use actual post-read availability without changing frozen V1 code."""

    _quote_completability_lock_in_scan = True

    def _quote_admission_observed_at(
        self,
        *,
        quote_requested_at: datetime,
        quote: MarketQuote | None,
    ) -> datetime:
        """Use the bounded provider-normalized post-GET availability clock."""

        requested_at = require_utc(quote_requested_at, "quote request clock")
        local_observed_at = require_utc(
            self._clock(), "quote post-fetch local clock"
        )
        if local_observed_at < requested_at:
            raise SanitizedTimestampFailure(
                TimestampFailureStage.DECISION_CLOCK,
                TimestampRelation.CLOCK_REGRESSED_DURING_READ,
                None,
                requested_at,
                local_observed_at,
            )
        if quote is None:
            return local_observed_at
        available_at = require_utc(
            getattr(quote, "available_at"), "quote available_at"
        )
        if available_at - local_observed_at > MAX_PROVIDER_CLOCK_SKEW:
            raise SanitizedTimestampFailure(
                TimestampFailureStage.QUOTE_ADMISSION,
                TimestampRelation.QUOTE_AVAILABILITY_EXCEEDS_SKEW_BOUND,
                str(getattr(quote, "symbol", "")) or None,
                requested_at,
                local_observed_at,
                latest_quote_available_at_utc=available_at,
            )
        return max(local_observed_at, available_at)

    def _append_causal_decision_ledger(
        self,
        *,
        run_id: str,
        session: MarketSession,
        symbol: str,
        decision_at: datetime,
        latest_available_at: datetime,
        selection: QualifyingSignalSelection,
        source_evidence_sha256: str,
    ) -> str:
        ledger = getattr(self, "_causal_evidence_ledger", None)
        if ledger is None:
            ledger = ImmutableEvidenceLedger(
                self.state_root, EvidenceLedgerKind.CAUSAL_IEX
            )
            self._causal_evidence_ledger = ledger
        return ledger.append(
            record_type="etf_symbol_decision",
            recorded_at_utc=decision_at,
            material={
                "feed": "iex",
                "decision_at_utc": decision_at.isoformat().replace("+00:00", "Z"),
                "latest_available_at_utc": latest_available_at.isoformat().replace(
                    "+00:00", "Z"
                ),
                "causal_at_decision": True,
                "run_id": run_id,
                "session_date": session.session_date.isoformat(),
                "symbol": symbol,
                "selection_reason_code": selection.reason_code,
                "signal_event_id": (
                    None if selection.signal is None else selection.signal.event_id
                ),
                "source_evidence_sha256": source_evidence_sha256,
            },
            lineage_sha256s=(source_evidence_sha256,),
        ).record_sha256

    def _scan_universe(
        self,
        *,
        session: MarketSession,
        strategy: OpeningRangeMomentumStrategy,
        run_id: str,
        now: datetime,
    ) -> tuple[dict[str, QualifyingSignalSelection], tuple[str, ...]]:
        try:
            requested_at = require_utc(now, "universe scan request clock")
        except (TypeError, ValueError) as error:
            raise SanitizedTimestampFailure(
                TimestampFailureStage.REQUEST_CLOCK,
                TimestampRelation.REQUEST_CLOCK_INVALID,
                None,
                None,
                None,
            ) from error
        batches = {}
        availability_failures: dict[str, BaseException] = {}
        gap_failures: dict[str, DataGapError] = {}
        for symbol in FROZEN_UNIVERSE:
            try:
                batches[symbol] = self.data_source.closed_bars(
                    symbol,
                    session=session,
                    as_of_utc=requested_at,
                    run_id=run_id,
                )
            except DataGapError as error:
                gap_failures[symbol] = error
            except TimestampIntegrityError as error:
                raise SanitizedTimestampFailure(
                    TimestampFailureStage.PROVIDER_BINDING,
                    TimestampRelation.INVALID_OR_UNORDERED_PROVIDER_TIMESTAMP,
                    symbol,
                    requested_at,
                    None,
                ) from error
            except Exception as error:
                if not _is_retryable_market_data_availability_failure(error):
                    raise
                availability_failures[symbol] = error
        decision_at = self._clock()
        if decision_at < requested_at:
            raise SanitizedTimestampFailure(
                TimestampFailureStage.DECISION_CLOCK,
                TimestampRelation.CLOCK_REGRESSED_DURING_READ,
                None,
                requested_at,
                decision_at,
            )

        selections: dict[str, QualifyingSignalSelection] = {}
        hashes: list[str] = []
        feed = require_feed(strategy.config.expected_feed)
        for symbol in FROZEN_UNIVERSE:
            gap_failure = gap_failures.get(symbol)
            if gap_failure is not None:
                live_gap = (
                    gap_failure if isinstance(gap_failure, LiveBarGapError) else None
                )
                reason_code = "bar_gap_no_trade"
                source_evidence_sha256 = self.evidence.append(
                        "symbol_data_no_trade",
                        {
                            "run_id": run_id,
                            "session_date": session.session_date.isoformat(),
                            "symbol": symbol,
                            "feed": feed.value,
                            "requested_as_of_utc": requested_at,
                            "observed_at_utc": decision_at,
                            "reason_code": reason_code,
                            "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                            "counts_available": live_gap is not None,
                            "observed_bar_count": (
                                0 if live_gap is None else live_gap.observed_bar_count
                            ),
                            "imputed_bar_count": 0,
                            "missing_bar_count": (
                                0 if live_gap is None else live_gap.missing_bar_count
                            ),
                            "normalized_bar_count": (
                                0 if live_gap is None else live_gap.observed_bar_count
                            ),
                            "expected_bar_count": (
                                0 if live_gap is None else live_gap.expected_bar_count
                            ),
                            "maximum_consecutive_missing_bars": (
                                0
                                if live_gap is None
                                else live_gap.maximum_consecutive_missing_bars
                            ),
                            "missing_fraction_bps": (
                                0 if live_gap is None else live_gap.missing_fraction_bps
                            ),
                            "exception_class": _sanitized_exception_class(gap_failure),
                            "exception_message_recorded": False,
                        },
                    )
                hashes.append(source_evidence_sha256)
                selections[symbol] = QualifyingSignalSelection(
                    signal=None,
                    frozen_features=(),
                    opening_bars=(),
                    opening_high=None,
                    breakout_threshold=None,
                    reason_code=reason_code,
                    session=session,
                    evaluated_at_utc=decision_at,
                )
                self._append_causal_decision_ledger(
                    run_id=run_id,
                    session=session,
                    symbol=symbol,
                    decision_at=decision_at,
                    latest_available_at=requested_at,
                    selection=selections[symbol],
                    source_evidence_sha256=source_evidence_sha256,
                )
                continue
            availability_failure = availability_failures.get(symbol)
            if availability_failure is not None:
                reason_code = "market_data_availability_retry_no_trade"
                source_evidence_sha256 = self.evidence.append(
                        "symbol_data_no_trade",
                        {
                            "run_id": run_id,
                            "session_date": session.session_date.isoformat(),
                            "symbol": symbol,
                            "feed": feed.value,
                            "requested_as_of_utc": requested_at,
                            "observed_at_utc": decision_at,
                            "reason_code": reason_code,
                            "retryable": True,
                            "exception_class": _sanitized_exception_class(
                                availability_failure
                            ),
                            "exception_message_recorded": False,
                        },
                    )
                hashes.append(source_evidence_sha256)
                selections[symbol] = QualifyingSignalSelection(
                    signal=None,
                    frozen_features=(),
                    opening_bars=(),
                    opening_high=None,
                    breakout_threshold=None,
                    reason_code=reason_code,
                    session=session,
                    evaluated_at_utc=decision_at,
                )
                self._append_causal_decision_ledger(
                    run_id=run_id,
                    session=session,
                    symbol=symbol,
                    decision_at=decision_at,
                    latest_available_at=requested_at,
                    selection=selections[symbol],
                    source_evidence_sha256=source_evidence_sha256,
                )
                continue
            bars = batches[symbol]
            bar_evidence = summarize_live_bar_batch(bars)
            if any(bar.available_at > decision_at for bar in bars):
                raise SanitizedTimestampFailure(
                    TimestampFailureStage.BAR_AVAILABILITY,
                    TimestampRelation.BAR_AVAILABLE_AFTER_DECISION,
                    symbol,
                    requested_at,
                    decision_at,
                    max(bar.end_at for bar in bars),
                    max(bar.available_at for bar in bars),
                )
            bar_batch_sha256 = self.evidence.append(
                "bar_batch",
                {
                    "run_id": run_id,
                    "session_date": session.session_date.isoformat(),
                    "symbol": symbol,
                    "feed": bar_evidence.feed.value,
                    "requested_as_of_utc": requested_at,
                    "observed_at_utc": decision_at,
                    "bar_gap_fill_contract": bar_evidence.contract,
                    "observed_bar_count": bar_evidence.observed_bar_count,
                    "imputed_bar_count": bar_evidence.imputed_bar_count,
                    "normalized_bar_count": bar_evidence.normalized_bar_count,
                    "maximum_consecutive_imputed_bars": (
                        bar_evidence.maximum_consecutive_imputed_bars
                    ),
                    "observed_imputed_fraction_bps": (
                        bar_evidence.observed_imputed_fraction_bps
                    ),
                    "imputed_event_ids": bar_evidence.imputed_event_ids,
                    "bars": bars,
                },
            )
            hashes.append(bar_batch_sha256)
            try:
                selections[symbol] = strategy.select_qualifying_signal(
                    symbol=symbol,
                    bars=bars,
                    as_of_utc=decision_at,
                )
            except TimestampIntegrityError as error:
                raise SanitizedTimestampFailure(
                    TimestampFailureStage.STRATEGY_EVALUATION,
                    TimestampRelation.EVALUATION_CLOCK_REJECTED_CLOSED_BAR,
                    symbol,
                    requested_at,
                    decision_at,
                    max((bar.end_at for bar in bars), default=None),
                    max((bar.available_at for bar in bars), default=None),
                ) from error
            except DataGapError:
                opening_end = session.open_utc + strategy.config.opening_range
                opening_bars = tuple(
                    bar
                    for bar in bars
                    if session.open_utc <= bar.start_at < opening_end
                )
                gaps = tuple(
                    {
                        "left_end_at_utc": left.end_at,
                        "right_start_at_utc": right.start_at,
                    }
                    for left, right in zip(bars, bars[1:])
                    if left.end_at != right.start_at
                )
                hashes.append(
                    self.evidence.append(
                        "symbol_data_no_trade",
                        {
                            "run_id": run_id,
                            "session_date": session.session_date.isoformat(),
                            "symbol": symbol,
                            "feed": bar_evidence.feed.value,
                            "observed_at_utc": decision_at,
                            "reason_code": "bar_gap_no_trade",
                            "bar_batch_sha256": bar_batch_sha256,
                            "bar_gap_fill_contract": bar_evidence.contract,
                            "observed_bar_count": bar_evidence.observed_bar_count,
                            "imputed_bar_count": bar_evidence.imputed_bar_count,
                            "normalized_bar_count": bar_evidence.normalized_bar_count,
                            "gap_boundaries": gaps,
                        },
                    )
                )
                selections[symbol] = QualifyingSignalSelection(
                    signal=None,
                    frozen_features=(),
                    opening_bars=opening_bars,
                    opening_high=None,
                    breakout_threshold=None,
                    reason_code="bar_gap_no_trade",
                    session=session,
                    evaluated_at_utc=decision_at,
                )
            self._append_causal_decision_ledger(
                run_id=run_id,
                session=session,
                symbol=symbol,
                decision_at=decision_at,
                latest_available_at=max(
                    (bar.available_at for bar in bars), default=requested_at
                ),
                selection=selections[symbol],
                source_evidence_sha256=bar_batch_sha256,
            )

        hashes.extend(
            self._lock_quote_completable_candidate(
                session=session,
                strategy=strategy,
                run_id=run_id,
                selections=selections,
            )
        )
        return selections, tuple(hashes)


__all__ = ["ProductionCausalSessionEngine", "SanitizedTimestampFailure"]
