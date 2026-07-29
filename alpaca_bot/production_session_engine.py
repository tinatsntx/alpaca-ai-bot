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
from dataclasses import replace
from datetime import datetime

from .bar_gap_policy import BAR_GAP_FILL_CONTRACT
from .autonomous_session import (
    FROZEN_UNIVERSE,
    SESSION_EXIT_BUFFER,
    ScheduledPaperSessionEngine,
    SessionEngineError,
)
from .data import DataGapError, require_feed, require_utc
from .live_bar_gap_normalization import (
    LiveBarGapError,
    summarize_live_bar_batch,
)
from .market_calendar import MarketSession
from .market_data_adapter import MarketDataUnavailableError
from .strategy import OpeningRangeMomentumStrategy, QualifyingSignalSelection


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

    def _scan_universe(
        self,
        *,
        session: MarketSession,
        strategy: OpeningRangeMomentumStrategy,
        run_id: str,
        now: datetime,
    ) -> tuple[dict[str, QualifyingSignalSelection], tuple[str, ...]]:
        requested_at = require_utc(now, "universe scan request clock")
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
            except Exception as error:
                if not _is_retryable_market_data_availability_failure(error):
                    raise
                availability_failures[symbol] = error
        decision_at = self._clock()
        if decision_at < requested_at:
            raise SessionEngineError("session engine clock regressed during market read")

        selections: dict[str, QualifyingSignalSelection] = {}
        hashes: list[str] = []
        feed = require_feed(strategy.config.expected_feed)
        for symbol in FROZEN_UNIVERSE:
            gap_failure = gap_failures.get(symbol)
            if gap_failure is not None:
                live_gap = (
                    gap_failure
                    if isinstance(gap_failure, LiveBarGapError)
                    else None
                )
                reason_code = "bar_gap_no_trade"
                hashes.append(
                    self.evidence.append(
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
                                0
                                if live_gap is None
                                else live_gap.observed_bar_count
                            ),
                            "imputed_bar_count": 0,
                            "missing_bar_count": (
                                0 if live_gap is None else live_gap.missing_bar_count
                            ),
                            "normalized_bar_count": (
                                0
                                if live_gap is None
                                else live_gap.observed_bar_count
                            ),
                            "expected_bar_count": (
                                0
                                if live_gap is None
                                else live_gap.expected_bar_count
                            ),
                            "maximum_consecutive_missing_bars": (
                                0
                                if live_gap is None
                                else live_gap.maximum_consecutive_missing_bars
                            ),
                            "missing_fraction_bps": (
                                0
                                if live_gap is None
                                else live_gap.missing_fraction_bps
                            ),
                            "exception_class": _sanitized_exception_class(
                                gap_failure
                            ),
                            "exception_message_recorded": False,
                        },
                    )
                )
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
                continue
            availability_failure = availability_failures.get(symbol)
            if availability_failure is not None:
                reason_code = "market_data_availability_retry_no_trade"
                hashes.append(
                    self.evidence.append(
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
                )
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
                continue
            bars = batches[symbol]
            bar_evidence = summarize_live_bar_batch(bars)
            if any(bar.available_at > decision_at for bar in bars):
                raise SessionEngineError(
                    "universe scan contains data unavailable at the decision clock"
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

        eligible = tuple(
            (symbol, selection)
            for symbol, selection in selections.items()
            if selection.signal is not None
        )
        if not eligible:
            return selections, tuple(hashes)
        if decision_at >= session.close_utc - SESSION_EXIT_BUFFER:
            hashes.append(
                self.evidence.append(
                    "candidate_after_entry_cutoff",
                    {
                        "run_id": run_id,
                        "session_date": session.session_date.isoformat(),
                        "feed": feed.value,
                        "decision_at_utc": decision_at,
                        "entry_cutoff_utc": (
                            session.close_utc - SESSION_EXIT_BUFFER
                        ),
                        "candidate_event_ids": {
                            symbol: selection.signal.event_id
                            for symbol, selection in eligible
                            if selection.signal is not None
                        },
                    },
                )
            )
            return (
                {
                    symbol: (
                        replace(
                            selection,
                            signal=None,
                            frozen_features=(),
                            reason_code="candidate_at_or_after_entry_cutoff",
                        )
                        if selection.signal is not None
                        else selection
                    )
                    for symbol, selection in selections.items()
                },
                tuple(hashes),
            )

        symbol, selected = min(
            eligible,
            key=lambda item: (
                item[1].signal.end_at,  # type: ignore[union-attr]
                FROZEN_UNIVERSE.index(item[0]),
            ),
        )
        assert selected.signal is not None
        record = self.sessions.get(session.session_date.isoformat())
        if record is None or record.run_id != run_id:
            raise SessionEngineError(
                "universe selection has no matching durable session"
            )
        hashes.append(
            self.evidence.append(
                "candidate_causal_lock",
                {
                    "run_id": run_id,
                    "session_date": session.session_date.isoformat(),
                    "symbol": symbol,
                    "feed": feed.value,
                    "signal_event_id": selected.signal.event_id,
                    "signal_created_at_utc": selected.signal.end_at,
                    "decision_at_utc": decision_at,
                    "deterministic_tie_break": list(FROZEN_UNIVERSE),
                },
            )
        )
        self.sessions.lock_candidate(
            record,
            symbol=symbol,
            signal_event_id=selected.signal.event_id,
            signal_created_at_utc=selected.signal.end_at,
            now_utc=decision_at,
        )
        return selections, tuple(hashes)


__all__ = ["ProductionCausalSessionEngine"]
