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
from datetime import datetime, timedelta
from typing import Mapping, Sequence

from .bar_gap_policy import BAR_GAP_FILL_CONTRACT
from .autonomous_session import (
    FROZEN_UNIVERSE,
    MODEL_ID,
    ScheduledPaperSessionEngine,
    SessionRecord,
    SessionEngineError,
    _new_session_strategy_config,
)
from .data import (
    DataGapError,
    MarketBar,
    MarketQuote,
    TimestampIntegrityError,
    canonical_sha256,
    require_feed,
    require_utc,
)
from .evidence_ledgers import EvidenceLedgerKind, ImmutableEvidenceLedger
from .live_bar_gap_normalization import (
    LiveBarGapError,
    bar_is_imputed,
    normalize_live_closed_bars,
    summarize_live_bar_batch,
)
from .market_calendar import MarketSession
from .market_data_adapter import MAX_PROVIDER_CLOCK_SKEW, MarketDataUnavailableError
from .strategy import OpeningRangeMomentumStrategy, QualifyingSignalSelection
from .session_market_stream import SessionBarRevision, SessionMarketConflict
from .timestamp_diagnostics import (
    SanitizedTimestampFailure,
    TimestampFailureStage,
    TimestampRelation,
)


_SAFE_EXCEPTION_CLASS = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
COMPACT_BAR_DELTA_SCHEMA = "compact_iex_bar_delta_v3"
COMPACT_BAR_LINEAGE_SCHEMA = "compact_iex_bar_lineage_v1"
COMPACT_BAR_REVISION_LINEAGE_SCHEMA = "compact_iex_bar_revision_lineage_v1"
EMPTY_BAR_LINEAGE_SHA256 = canonical_sha256(
    {
        "schema_version": COMPACT_BAR_REVISION_LINEAGE_SCHEMA,
        "revision": 0,
        "source_count": 0,
    }
)


def _source_lineage_sha256(sources: Sequence[Mapping[str, object]]) -> str:
    lineage = EMPTY_BAR_LINEAGE_SHA256
    for source in sources:
        lineage = canonical_sha256(
            {
                "schema_version": COMPACT_BAR_LINEAGE_SCHEMA,
                "previous_lineage_sha256": lineage,
                "source_identity_sha256": canonical_sha256(source),
            }
        )
    return lineage


def _head_value(head: object, name: str) -> object:
    if isinstance(head, Mapping):
        return head.get(name)
    return getattr(head, name, None)


def _head_int_value(head: object, name: str) -> int:
    """Read one serialized durable-head integer without coercion."""

    value = _head_value(head, name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise SessionEngineError(f"durable bar evidence head {name} is invalid")
    return value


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

    def _require_symbol_data_integrity(
        self, *, run_id: str, session: MarketSession, symbol: str,
    ) -> None:
        checker = getattr(self.data_source, "require_symbol_data_integrity", None)
        if not callable(checker):
            raise SessionEngineError("production symbol integrity capability is unavailable")
        checker(run_id=run_id, session=session, symbol=symbol)

    def _candidate_market_data_rejection(
        self, *, run_id: str, session: MarketSession, symbol: str,
        requested_at: datetime, decision_at: datetime,
    ) -> tuple[QualifyingSignalSelection, str] | None:
        try:
            self._require_symbol_data_integrity(run_id=run_id, session=session, symbol=symbol)
        except SessionBarRevision as error:
            return self._record_bar_revision_no_trade(
                run_id=run_id, session=session, symbol=symbol,
                requested_at=requested_at, decision_at=decision_at,
                error=error,
            )
        return None

    def _bar_batch_evidence_payload(
        self,
        *,
        run_id: str,
        session: MarketSession,
        symbol: str,
        bars: Sequence[MarketBar],
        observed_at_utc: datetime,
    ) -> dict[str, object]:
        """Persist one stable compact decision record for an exact bar set."""

        del observed_at_utc
        reference_method = getattr(
            self.data_source,
            "exact_bar_batch_reference",
            None,
        )
        if not callable(reference_method):
            raise SessionEngineError(
                "production bar evidence requires a durable buffer reference"
            )
        ordered = tuple(bars)
        descriptor = reference_method(
            symbol=symbol,
            session=session,
            run_id=run_id,
            bars=ordered,
        )
        if not isinstance(descriptor, Mapping):
            raise SessionEngineError(
                "production bar evidence buffer reference is invalid"
            )
        descriptor_keys = {
            "schema_version",
            "buffer_relative_path",
            "session_date",
            "session_checksum",
            "symbol",
            "event_ids",
            "record_sha256s",
            "reference_sha256",
        }
        observed = tuple(bar for bar in ordered if not bar_is_imputed(bar))
        descriptor_material = {
            key: value
            for key, value in descriptor.items()
            if key != "reference_sha256"
        }
        descriptor_event_ids = descriptor.get("event_ids")
        descriptor_record_sha256s = descriptor.get("record_sha256s")
        if set(descriptor) != descriptor_keys or (
            not isinstance(descriptor_event_ids, (list, tuple))
            or not isinstance(descriptor_record_sha256s, (list, tuple))
            or descriptor.get("schema_version")
            != "persistent_iex_bar_reference_v1"
            or descriptor.get("session_date")
            != session.session_date.isoformat()
            or descriptor.get("session_checksum") != session.checksum
            or descriptor.get("symbol") != symbol
            or tuple(descriptor_event_ids)
            != tuple(bar.event_id for bar in observed)
            or tuple(descriptor_record_sha256s)
            != tuple(bar.checksum for bar in observed)
            or descriptor.get("reference_sha256")
            != canonical_sha256(descriptor_material)
        ):
            raise SessionEngineError(
                "production bar evidence buffer reference differs"
            )
        derived_references: list[dict[str, str]] = []
        for bar in ordered:
            if not bar_is_imputed(bar):
                continue
            digest = self.evidence.append(
                "derived_bar_record",
                {
                    "run_id": run_id,
                    "session_date": session.session_date.isoformat(),
                    "symbol": symbol,
                    "bar": bar,
                    "record_sha256": bar.checksum,
                    "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                },
            )
            derived_references.append(
                {
                    "event_id": bar.event_id,
                    "record_sha256": bar.checksum,
                    "evidence_sha256": digest,
                }
            )
        batch = summarize_live_bar_batch(ordered)
        event_ids = tuple(bar.event_id for bar in ordered)
        record_sha256s = tuple(bar.checksum for bar in ordered)
        return {
            "run_id": run_id,
            "session_date": session.session_date.isoformat(),
            "symbol": symbol,
            "feed": batch.feed.value,
            "bar_gap_fill_contract": batch.contract,
            "observed_bar_count": batch.observed_bar_count,
            "imputed_bar_count": batch.imputed_bar_count,
            "normalized_bar_count": batch.normalized_bar_count,
            "maximum_consecutive_imputed_bars": (
                batch.maximum_consecutive_imputed_bars
            ),
            "observed_imputed_fraction_bps": batch.observed_imputed_fraction_bps,
            "imputed_event_ids": batch.imputed_event_ids,
            "bar_count": len(ordered),
            "source_event_ids": event_ids,
            "source_record_sha256s": record_sha256s,
            "source_lineage_sha256": canonical_sha256(
                {
                    "source_event_ids": event_ids,
                    "source_record_sha256s": record_sha256s,
                }
            ),
            "observed_bar_buffer": dict(descriptor),
            "derived_bar_references": tuple(derived_references),
            "full_bar_snapshot_embedded": False,
        }

    def _append_bar_batch_evidence(
        self,
        *,
        run_id: str,
        session: MarketSession,
        calendar_sha256: str | None,
        symbol: str,
        bars: Sequence[MarketBar],
        observed_at_utc: datetime,
    ) -> str:
        """Emit one v3 revision using only durable cursor deltas."""

        del observed_at_utc
        selected_calendar_sha256 = (
            str(calendar_sha256)
            if calendar_sha256 is not None
            else canonical_sha256(
                {
                    "direct_test_session_checksum": session.checksum,
                    "calendar_authority": "NOT_TERMINAL_AUTHORITY",
                }
            )
        )
        if _SHA256.fullmatch(selected_calendar_sha256) is None:
            raise SessionEngineError("bar evidence calendar lineage is invalid")
        read_head = getattr(self.data_source, "load_bar_evidence_head_v3", None)
        plan_delta = getattr(self.data_source, "plan_bar_evidence_delta_v3", None)
        compare_and_swap = getattr(
            self.data_source,
            "compare_and_swap_bar_evidence_head_v3",
            None,
        )
        if not callable(read_head) or (
            not callable(plan_delta)
            or not callable(compare_and_swap)
        ):
            raise SessionEngineError(
                "production bar evidence requires a durable v3 delta store"
            )
        cache = getattr(self, "_bar_evidence_v3_head_cache", None)
        if cache is None:
            cache = {}
            self._bar_evidence_v3_head_cache = cache
        cache_key = (run_id, session.checksum, symbol)
        if cache_key not in cache:
            loaded_head = read_head(run_id=run_id, symbol=symbol)
            if loaded_head is not None:
                loaded_digest = str(_head_value(loaded_head, "head_sha256"))
                loaded_document = self.evidence.read_document(
                    "bar_batch",
                    loaded_digest,
                )
                loaded_payload = loaded_document.get("payload")
                lineage_fields = (
                    "schema_version",
                    "previous_lineage_sha256",
                    "previous_bar_batch_sha256",
                    "run_id",
                    "session_date",
                    "session_checksum",
                    "calendar_sha256",
                    "specification_sha256",
                    "manifest_byte_sha256",
                    "risk_policy_sha256",
                    "strategy_id",
                    "strategy_version",
                    "model_id",
                    "symbol",
                    "feed",
                    "buffer_relative_path",
                    "revision",
                    "base_bar_count",
                    "replacements",
                    "appended_sources",
                    "result_bar_count",
                )
                if not isinstance(loaded_payload, Mapping):
                    raise SessionEngineError("v3 restart head envelope is invalid")
                loaded_lineage = {
                    key: loaded_payload.get(key) for key in lineage_fields
                }
                if loaded_payload.get(
                    "compact_schema_version"
                ) != COMPACT_BAR_DELTA_SCHEMA or (
                    loaded_payload.get("run_id") != run_id
                    or loaded_payload.get("session_date")
                    != session.session_date.isoformat()
                    or loaded_payload.get("session_checksum") != session.checksum
                    or loaded_payload.get("calendar_sha256")
                    != selected_calendar_sha256
                    or loaded_payload.get("symbol") != symbol
                    or loaded_payload.get("revision")
                    != _head_int_value(loaded_head, "revision")
                    or loaded_payload.get("result_bar_count")
                    != _head_int_value(loaded_head, "state_count")
                    or loaded_payload.get("result_lineage_sha256")
                    != str(_head_value(loaded_head, "state_lineage_sha256"))
                    or canonical_sha256(loaded_lineage)
                    != loaded_payload.get("result_lineage_sha256")
                ):
                    raise SessionEngineError("v3 restart head envelope differs")
            cache[cache_key] = loaded_head
        prior_head = cache[cache_key]
        planned = plan_delta(
            run_id=run_id,
            session=session,
            symbol=symbol,
            prior_head=prior_head,
            bars=bars,
        )
        if not isinstance(planned, tuple) or (
            len(planned) != 2
            or not isinstance(planned[1], str)
        ):
            raise SessionEngineError("v3 bar evidence delta plan is invalid")
        plan, buffer_relative_path = planned
        if bool(_head_value(plan, "unchanged")):
            if prior_head is None:
                raise SessionEngineError("empty v3 evidence has no durable head")
            return str(_head_value(prior_head, "head_sha256"))

        def source_for_bar(bar: MarketBar) -> dict[str, object]:
            if bar_is_imputed(bar):
                evidence_sha256 = self.evidence.append(
                    "derived_bar_record",
                    {
                        "run_id": run_id,
                        "session_date": session.session_date.isoformat(),
                        "symbol": symbol,
                        "bar": bar,
                        "record_sha256": bar.checksum,
                        "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                    },
                )
                source: dict[str, object] = {
                    "source_kind": "DERIVED",
                    "event_id": bar.event_id,
                    "record_sha256": bar.checksum,
                    "evidence_sha256": evidence_sha256,
                }
            else:
                source = {
                    "source_kind": "OBSERVED",
                    "event_id": bar.event_id,
                    "record_sha256": bar.checksum,
                }
            if any(
                _SHA256.fullmatch(str(source.get(key, ""))) is None
                for key in (
                    ("record_sha256", "evidence_sha256")
                    if bar_is_imputed(bar)
                    else ("record_sha256",)
                )
            ):
                raise SessionEngineError("v3 bar source identity digest is invalid")
            return source

        raw_replacements = _head_value(plan, "replacements")
        raw_appended_bars = _head_value(plan, "appended_bars")
        if not isinstance(raw_replacements, (tuple, list)) or not isinstance(
            raw_appended_bars,
            (tuple, list),
        ):
            raise SessionEngineError("v3 bar evidence delta sources are invalid")
        replacements: list[dict[str, object]] = []
        for replacement in raw_replacements:
            index = _head_int_value(replacement, "index")
            prior_source_sha256 = str(
                _head_value(replacement, "prior_source_sha256")
            )
            bar = _head_value(replacement, "bar")
            if not isinstance(bar, MarketBar):
                raise SessionEngineError("v3 replacement bar is invalid")
            replacements.append(
                {
                    "index": index,
                    "prior_source_sha256": prior_source_sha256,
                    "new_source": source_for_bar(bar),
                }
            )
        appended_sources = tuple(
            source_for_bar(bar)
            for bar in raw_appended_bars
            if isinstance(bar, MarketBar)
        )
        if len(appended_sources) != len(raw_appended_bars):
            raise SessionEngineError("v3 appended bar is invalid")

        prior_revision = 0 if prior_head is None else _head_int_value(
            prior_head,
            "revision",
        )
        prior_sha256 = (
            None if prior_head is None else str(_head_value(prior_head, "head_sha256"))
        )
        prior_lineage = (
            EMPTY_BAR_LINEAGE_SHA256
            if prior_head is None
            else str(_head_value(prior_head, "state_lineage_sha256"))
        )
        base_count = 0 if prior_head is None else _head_int_value(
            prior_head,
            "state_count",
        )
        result_count = base_count + len(appended_sources)
        strategy = _new_session_strategy_config()
        lineage_material = {
            "schema_version": COMPACT_BAR_REVISION_LINEAGE_SCHEMA,
            "previous_lineage_sha256": prior_lineage,
            "previous_bar_batch_sha256": prior_sha256,
            "run_id": run_id,
            "session_date": session.session_date.isoformat(),
            "session_checksum": session.checksum,
            "calendar_sha256": selected_calendar_sha256,
            "specification_sha256": self.specification_sha256,
            "manifest_byte_sha256": self.manifest_byte_sha256,
            "risk_policy_sha256": self.risk_policy.policy_sha256,
            "strategy_id": strategy.strategy_id,
            "strategy_version": strategy.strategy_version,
            "model_id": MODEL_ID,
            "symbol": symbol,
            "feed": "iex",
            "buffer_relative_path": buffer_relative_path,
            "revision": prior_revision + 1,
            "base_bar_count": base_count,
            "replacements": tuple(replacements),
            "appended_sources": appended_sources,
            "result_bar_count": result_count,
        }
        result_lineage = canonical_sha256(lineage_material)
        observed_bar_count = _head_int_value(plan, "observed_bar_count")
        imputed_bar_count = _head_int_value(plan, "imputed_bar_count")
        maximum_imputed = _head_int_value(
            plan,
            "maximum_consecutive_imputed_bars",
        )
        payload = {
            "compact_schema_version": COMPACT_BAR_DELTA_SCHEMA,
            **lineage_material,
            "result_lineage_sha256": result_lineage,
            "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
            "observed_bar_count": observed_bar_count,
            "imputed_bar_count": imputed_bar_count,
            "normalized_bar_count": result_count,
            "maximum_consecutive_imputed_bars": maximum_imputed,
            "observed_imputed_fraction_bps": (
                imputed_bar_count * 10_000 // result_count
            ),
            "full_bar_snapshot_embedded": False,
        }
        digest = self.evidence.append("bar_batch", payload)
        advanced = compare_and_swap(
            run_id=run_id,
            symbol=symbol,
            expected_revision=prior_revision,
            expected_head_sha256=prior_sha256,
            head_sha256=digest,
            state_lineage_sha256=result_lineage,
            observed_rowid_cursor=_head_int_value(plan, "observed_rowid_cursor"),
            replacements=tuple(replacements),
            appended_sources=appended_sources,
            observed_bar_count=observed_bar_count,
            imputed_bar_count=imputed_bar_count,
            maximum_consecutive_imputed_bars=maximum_imputed,
            lineage_material=lineage_material,
        )
        advanced_revision = (
            _head_int_value(advanced, "revision") if advanced is not None else -1
        )
        if advanced is None or (
            advanced_revision != prior_revision + 1
            or str(_head_value(advanced, "head_sha256")) != digest
        ):
            raise SessionEngineError("bar evidence head compare-and-swap failed")
        cache[cache_key] = advanced
        return digest

    def _terminal_bar_evidence_references(
        self,
        *,
        record: SessionRecord,
        session: MarketSession,
        evidence_hashes: Sequence[str],
    ) -> tuple[tuple[str, ...], tuple[dict[str, object], ...] | None]:
        """Replace intermediate delta refs with exact durable terminal heads."""

        read_heads = getattr(self.data_source, "bar_evidence_heads_v3", None)
        if not callable(read_heads):
            raise SessionEngineError(
                "terminal bar evidence requires durable lineage heads"
            )
        raw_heads = read_heads(run_id=record.run_id)
        if not isinstance(raw_heads, (tuple, list)) or len(raw_heads) > len(
            FROZEN_UNIVERSE
        ):
            raise SessionEngineError("terminal bar evidence head set is invalid")
        by_symbol: dict[str, object] = {}
        for head in raw_heads:
            selected_symbol = str(_head_value(head, "symbol"))
            if selected_symbol not in FROZEN_UNIVERSE or selected_symbol in by_symbol:
                raise SessionEngineError("terminal bar evidence symbol set differs")
            by_symbol[selected_symbol] = head

        head_references: list[dict[str, object]] = []
        head_hashes: list[str] = []
        for selected_symbol in FROZEN_UNIVERSE:
            head = by_symbol.get(selected_symbol)
            if head is None:
                continue
            digest = str(_head_value(head, "head_sha256"))
            revision = _head_int_value(head, "revision")
            count = _head_int_value(head, "state_count")
            lineage = str(_head_value(head, "state_lineage_sha256"))
            materialized_state = _head_value(head, "state")
            if not isinstance(materialized_state, (tuple, list)) or (
                len(materialized_state) != count
            ):
                raise SessionEngineError(
                    "terminal v3 bar evidence state was not materialized"
                )
            document = self.evidence.read_document("bar_batch", digest)
            payload = document.get("payload")
            if not isinstance(payload, Mapping) or (
                payload.get("compact_schema_version") != COMPACT_BAR_DELTA_SCHEMA
                or payload.get("run_id") != record.run_id
                or payload.get("session_date") != record.session_date
                or payload.get("session_checksum") != session.checksum
                or payload.get("calendar_sha256") != record.calendar_sha256
                or payload.get("specification_sha256")
                != self.specification_sha256
                or payload.get("manifest_byte_sha256")
                != self.manifest_byte_sha256
                or payload.get("risk_policy_sha256") != record.risk_policy_sha256
                or payload.get("symbol") != selected_symbol
                or payload.get("revision") != revision
                or payload.get("result_bar_count") != count
                or payload.get("result_lineage_sha256") != lineage
            ):
                raise SessionEngineError("terminal bar evidence head scope differs")
            head_hashes.append(digest)
            head_references.append(
                {
                    "symbol": selected_symbol,
                    "sha256": digest,
                    "revision": revision,
                    "result_bar_count": count,
                    "result_lineage_sha256": lineage,
                }
            )

        non_bar_hashes: list[str] = []
        for reference in self.evidence.references(tuple(dict.fromkeys(evidence_hashes))):
            if reference["kind"] != "bar_batch":
                non_bar_hashes.append(reference["sha256"])
        return (
            tuple(dict.fromkeys((*non_bar_hashes, *head_hashes))),
            tuple(head_references),
        )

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

    def _record_market_no_trade(
        self, *, session: MarketSession, run_id: str, symbol: str,
        requested_at: datetime, decision_at: datetime, reason_code: str,
        diagnostics: Mapping[str, object] | None = None,
    ) -> tuple[QualifyingSignalSelection, str]:
        source_sha256 = self.evidence.append("symbol_data_no_trade", {
            "run_id": run_id, "session_date": session.session_date.isoformat(),
            "symbol": symbol, "feed": "iex", "requested_as_of_utc": requested_at,
            "observed_at_utc": decision_at, "reason_code": reason_code,
            "retryable": reason_code == "market_data_availability_retry_no_trade",
            "market_data_diagnostics": dict(diagnostics or {}),
            "exception_message_recorded": False,
        })
        selection = QualifyingSignalSelection(
            signal=None, frozen_features=(), opening_bars=(), opening_high=None,
            breakout_threshold=None, reason_code=reason_code, session=session,
            evaluated_at_utc=decision_at,
        )
        self._append_causal_decision_ledger(
            run_id=run_id, session=session, symbol=symbol, decision_at=decision_at,
            latest_available_at=requested_at, selection=selection,
            source_evidence_sha256=source_sha256,
        )
        return selection, source_sha256

    def _record_bar_revision_no_trade(
        self, *, session: MarketSession, run_id: str, symbol: str,
        requested_at: datetime, decision_at: datetime, error: SessionBarRevision,
    ) -> tuple[QualifyingSignalSelection, str]:
        # Each call follows a fresh durable fence read. Reuse its first decision
        # rather than spending the bounded terminal receipt budget every poll.
        key = (run_id, session.checksum, symbol)
        cache = getattr(self, "_bar_revision_no_trade_cache", None)
        if cache is None:
            cache = {}
            self._bar_revision_no_trade_cache = cache
        existing = cache.get(key)
        if existing is not None:
            if existing[0] != error.quarantine_sha256:
                raise SessionMarketConflict("first bar revision quarantine changed")
            return existing[1]
        recorded = self._record_market_no_trade(
            session=session, run_id=run_id, symbol=symbol,
            requested_at=requested_at, decision_at=decision_at,
            reason_code="bar_revision_no_trade", diagnostics=error.to_market_evidence(),
        )
        cache[key] = (error.quarantine_sha256, recorded)
        return recorded

    def _require_empty_batch_has_no_head(self, *, run_id: str, session: MarketSession, symbol: str) -> None:
        read_head = getattr(self.data_source, "load_bar_evidence_head_v3", None)
        if not callable(read_head):
            raise SessionEngineError("empty production batch requires a durable v3 delta store")
        cache = getattr(self, "_bar_evidence_v3_head_cache", {})
        if read_head(run_id=run_id, symbol=symbol) is not None or cache.get((run_id, session.checksum, symbol)) is not None:
            raise SessionMarketConflict("v3 bar evidence cannot shrink")

    def _scan_universe(
        self,
        *,
        session: MarketSession,
        strategy: OpeningRangeMomentumStrategy,
        run_id: str,
        now: datetime,
        calendar_sha256: str | None = None,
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
        revision_failures: dict[str, SessionBarRevision] = {}
        for symbol in FROZEN_UNIVERSE:
            try:
                batches[symbol] = self.data_source.closed_bars(
                    symbol,
                    session=session,
                    as_of_utc=requested_at,
                    run_id=run_id,
                )
            except SessionBarRevision as error:
                revision_failures[symbol] = error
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
            revision_failure = revision_failures.get(symbol)
            if revision_failure is not None:
                selections[symbol], source_hash = self._record_bar_revision_no_trade(
                    session=session, run_id=run_id, symbol=symbol, requested_at=requested_at,
                    decision_at=decision_at, error=revision_failure,
                )
                hashes.append(source_hash)
                continue
            if batches.get(symbol) == ():
                self._require_empty_batch_has_no_head(run_id=run_id, session=session, symbol=symbol)
                try:
                    normalize_live_closed_bars((), symbol=symbol, session=session,
                                              as_of_utc=decision_at, expected_feed=feed)
                except DataGapError as error:
                    gap_failures[symbol] = error
                else:
                    grace = getattr(self.data_source, "bar_arrival_grace", timedelta(seconds=2))
                    if not isinstance(grace, timedelta) or not timedelta(0) <= grace <= timedelta(seconds=10):
                        raise SessionEngineError("bar arrival grace differs")
                    waiting = decision_at < session.open_utc + timedelta(minutes=1) + grace
                    selections[symbol], source_hash = self._record_market_no_trade(
                        session=session, run_id=run_id, symbol=symbol, requested_at=requested_at,
                        decision_at=decision_at, reason_code=("market_data_waiting_no_trade" if waiting
                                                            else "market_data_availability_retry_no_trade"),
                    )
                    hashes.append(source_hash)
                    continue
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
            try:
                bar_batch_sha256 = self._append_bar_batch_evidence(
                    run_id=run_id, session=session, calendar_sha256=calendar_sha256,
                    symbol=symbol, bars=bars, observed_at_utc=decision_at,
                )
            except SessionBarRevision as error:
                selections[symbol], source_hash = self._record_bar_revision_no_trade(
                    session=session, run_id=run_id, symbol=symbol, requested_at=requested_at,
                    decision_at=decision_at, error=error,
                )
                hashes.append(source_hash)
                continue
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
