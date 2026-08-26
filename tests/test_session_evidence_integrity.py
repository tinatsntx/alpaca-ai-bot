from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch

import alpaca_bot.session_evidence_integrity as evidence_integrity
from alpaca_bot.autonomy import AutonomyState
from alpaca_bot.autonomous_session import ImmutableSessionEvidence
from alpaca_bot.autonomy_runtime import _derive_canary_stage_evidence
from alpaca_bot.bar_gap_policy import BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
from alpaca_bot.data import Feed, MarketBar, canonical_json, canonical_sha256
from alpaca_bot.live_bar_gap_normalization import (
    BAR_GAP_FILL_CONTRACT,
    ImputedLiveMarketBar,
)
from alpaca_bot.market_calendar import MarketSession
from alpaca_bot.percent_equity_risk import paper_canary_policy
from alpaca_bot.production_session_engine import ProductionCausalSessionEngine
from alpaca_bot.session_evidence_integrity import (
    SESSION_EVIDENCE_SCHEMA,
    verify_promotion_session_evidence,
)
from alpaca_bot.session_market_stream import (
    PersistentIexEventBuffer,
    SessionMarketLineage,
)


UTC = timezone.utc
SESSION_DATE = "2026-08-24"
OPEN = datetime(2026, 8, 24, 13, 30, tzinfo=UTC)
CLOSE = datetime(2026, 8, 24, 20, 0, tzinfo=UTC)
CALENDAR_SHA256 = "1" * 64
SPECIFICATION_SHA256 = "2" * 64
MANIFEST_SHA256 = "3" * 64
RISK_POLICY_SHA256 = paper_canary_policy().policy_sha256
RUN_ID = "run_integrity_control"


class EvidenceFixture:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.evidence_root = root / "autonomy" / "session_evidence"
        self.evidence_root.mkdir(parents=True)
        self.derived_paths: list[Path] = []
        self.buffer_path: Path | None = None

    def write_evidence(self, kind: str, payload: object) -> tuple[str, Path]:
        envelope = {
            "schema_version": SESSION_EVIDENCE_SCHEMA,
            "kind": kind,
            "payload": payload,
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }
        raw = canonical_json(envelope).encode("utf-8") + b"\n"
        digest = hashlib.sha256(raw).hexdigest()
        path = self.evidence_root / kind / digest[:2] / f"{digest}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return digest, path

    def observed_bars(self) -> tuple[MarketBar, ...]:
        bars: list[MarketBar] = []
        for index in range(3):
            start = OPEN + timedelta(minutes=index)
            bars.append(
                MarketBar(
                    event_id=f"observed_{index}",
                    symbol="SPY",
                    start_at=start,
                    end_at=start + timedelta(minutes=1),
                    available_at=start + timedelta(minutes=1, seconds=1),
                    open=Decimal("500"),
                    high=Decimal("501"),
                    low=Decimal("499"),
                    close=Decimal("500"),
                    volume=Decimal("1000"),
                    feed=Feed.IEX,
                    sequence=index,
                )
            )
        return tuple(bars)

    def compact_bar_batch(self, *, with_imputed: bool = True) -> str:
        observed = self.observed_bars()
        binding_sha256 = "4" * 64
        self.buffer_path = (
            self.root
            / "session_market_data"
            / "buffers"
            / SESSION_DATE
            / f"{binding_sha256}.sqlite3"
        )
        lineage = SessionMarketLineage(
            session_date=date.fromisoformat(SESSION_DATE),
            session_checksum=CALENDAR_SHA256,
            specification_sha256=SPECIFICATION_SHA256,
            manifest_byte_sha256=MANIFEST_SHA256,
            risk_policy_sha256=RISK_POLICY_SHA256,
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        with PersistentIexEventBuffer(
            self.buffer_path,
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            lineage=lineage,
            clock=lambda: CLOSE,
        ) as buffer:
            for bar in observed:
                buffer.ingest_bar(bar)
            descriptor = buffer.exact_bar_reference("SPY", observed)
        relative = self.buffer_path.relative_to(self.root).as_posix()
        descriptor_material = {
            key: value for key, value in descriptor.items() if key != "reference_sha256"
        }
        descriptor_material["buffer_relative_path"] = relative
        descriptor = {
            **descriptor_material,
            "reference_sha256": canonical_sha256(descriptor_material),
        }

        normalized: tuple[MarketBar, ...] = observed
        derived_references: tuple[dict[str, str], ...] = ()
        imputed_ids: tuple[str, ...] = ()
        if with_imputed:
            start = observed[-1].end_at
            end = start + timedelta(minutes=1)
            confirmation = end + timedelta(
                seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
            )
            imputed = ImputedLiveMarketBar(
                event_id="imputed_3",
                symbol="SPY",
                start_at=start,
                end_at=end,
                available_at=confirmation,
                open=observed[-1].close,
                high=observed[-1].close,
                low=observed[-1].close,
                close=observed[-1].close,
                volume=Decimal("0"),
                feed=Feed.IEX,
                sequence=3,
                immediate_prior_record_sha256=observed[-1].checksum,
                root_observed_record_sha256=observed[-1].checksum,
                absence_confirmation_at_utc=confirmation,
            )
            derived_sha256, derived_path = self.write_evidence(
                "derived_bar_record",
                {
                    "run_id": RUN_ID,
                    "session_date": SESSION_DATE,
                    "symbol": "SPY",
                    "bar": imputed,
                    "record_sha256": imputed.checksum,
                    "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                },
            )
            self.derived_paths.append(derived_path)
            derived_references = (
                {
                    "event_id": imputed.event_id,
                    "record_sha256": imputed.checksum,
                    "evidence_sha256": derived_sha256,
                },
            )
            imputed_ids = (imputed.event_id,)
            normalized = (*observed, imputed)

        event_ids = tuple(bar.event_id for bar in normalized)
        record_sha256s = tuple(bar.checksum for bar in normalized)
        imputed_count = len(imputed_ids)
        payload = {
            "run_id": RUN_ID,
            "session_date": SESSION_DATE,
            "symbol": "SPY",
            "feed": "iex",
            "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
            "observed_bar_count": len(observed),
            "imputed_bar_count": imputed_count,
            "normalized_bar_count": len(normalized),
            "maximum_consecutive_imputed_bars": imputed_count,
            "observed_imputed_fraction_bps": imputed_count * 10_000 // len(normalized),
            "imputed_event_ids": imputed_ids,
            "bar_count": len(normalized),
            "source_event_ids": event_ids,
            "source_record_sha256s": record_sha256s,
            "source_lineage_sha256": canonical_sha256(
                {
                    "source_event_ids": event_ids,
                    "source_record_sha256s": record_sha256s,
                }
            ),
            "observed_bar_buffer": descriptor,
            "derived_bar_references": derived_references,
            "full_bar_snapshot_embedded": False,
        }
        digest, _ = self.write_evidence("bar_batch", payload)
        return digest

    def delta_bar_session(
        self,
        *,
        symbols: tuple[str, ...],
        minutes: int,
        session_date: str = SESSION_DATE,
        run_id: str = RUN_ID,
        open_utc: datetime = OPEN,
        close_utc: datetime = CLOSE,
        session_checksum: str = CALENDAR_SHA256,
        calendar_sha256: str = CALENDAR_SHA256,
        derived_last: bool = False,
        schema_version: str = "compact_iex_bar_delta_v2",
    ) -> tuple[str, tuple[dict[str, object], ...], dict[str, tuple[Path, ...]]]:
        if schema_version not in {
            "compact_iex_bar_delta_v2",
            "compact_iex_bar_delta_v3",
        }:
            raise ValueError("unsupported delta fixture schema")
        binding_sha256 = canonical_sha256(
            {"session_date": session_date, "run_id": run_id, "delta_fixture": True}
        )
        buffer_path = (
            self.root
            / "session_market_data"
            / "buffers"
            / session_date
            / f"{binding_sha256}.sqlite3"
        )
        lineage = SessionMarketLineage(
            session_date=date.fromisoformat(session_date),
            session_checksum=session_checksum,
            specification_sha256=SPECIFICATION_SHA256,
            manifest_byte_sha256=MANIFEST_SHA256,
            risk_policy_sha256=RISK_POLICY_SHA256,
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        bars_by_symbol: dict[str, tuple[MarketBar, ...]] = {}
        with PersistentIexEventBuffer(
            buffer_path,
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            lineage=lineage,
            clock=lambda: close_utc,
        ) as buffer:
            for symbol_index, symbol in enumerate(symbols):
                bars: list[MarketBar] = []
                observed_minutes = minutes - 1 if derived_last else minutes
                for index in range(observed_minutes):
                    start = open_utc + timedelta(minutes=index)
                    price = Decimal(400 + symbol_index)
                    bar = MarketBar(
                        event_id=f"{symbol}_{index:03d}",
                        symbol=symbol,
                        start_at=start,
                        end_at=start + timedelta(minutes=1),
                        available_at=start + timedelta(minutes=1, seconds=1),
                        open=price,
                        high=price + Decimal("1"),
                        low=price - Decimal("1"),
                        close=price,
                        volume=Decimal("1000"),
                        feed=Feed.IEX,
                        sequence=index,
                    )
                    buffer.ingest_bar(bar)
                    bars.append(bar)
                if derived_last:
                    if not bars:
                        raise ValueError("derived delta fixture requires a prior bar")
                    prior = bars[-1]
                    start = prior.end_at
                    end = start + timedelta(minutes=1)
                    confirmation = end + timedelta(
                        seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
                    )
                    bars.append(
                        ImputedLiveMarketBar(
                            event_id=f"{symbol}_{minutes - 1:03d}_derived",
                            symbol=symbol,
                            start_at=start,
                            end_at=end,
                            available_at=confirmation,
                            open=prior.close,
                            high=prior.close,
                            low=prior.close,
                            close=prior.close,
                            volume=Decimal("0"),
                            feed=Feed.IEX,
                            sequence=minutes - 1,
                            immediate_prior_record_sha256=prior.checksum,
                            root_observed_record_sha256=prior.checksum,
                            absence_confirmation_at_utc=confirmation,
                        )
                    )
                bars_by_symbol[symbol] = tuple(bars)

        relative_path = buffer_path.relative_to(self.root).as_posix()
        lineage_schema = (
            "compact_iex_bar_lineage_v1"
            if schema_version == "compact_iex_bar_delta_v2"
            else "compact_iex_bar_revision_lineage_v1"
        )
        empty_lineage = canonical_sha256(
            (
                {"schema_version": lineage_schema, "source_count": 0}
                if schema_version == "compact_iex_bar_delta_v2"
                else {
                    "schema_version": lineage_schema,
                    "revision": 0,
                    "source_count": 0,
                }
            )
        )
        heads: list[dict[str, object]] = []
        chain_paths: dict[str, tuple[Path, ...]] = {}
        final_sources: dict[str, tuple[dict[str, object], ...]] = {}
        for symbol in symbols:
            previous_sha256: str | None = None
            result_lineage = empty_lineage
            paths: list[Path] = []
            sources: list[dict[str, object]] = []
            for revision, bar in enumerate(bars_by_symbol[symbol], start=1):
                source: dict[str, object]
                if isinstance(bar, ImputedLiveMarketBar):
                    evidence_sha256, _ = self.write_evidence(
                        "derived_bar_record",
                        {
                            "run_id": run_id,
                            "session_date": session_date,
                            "symbol": symbol,
                            "bar": bar,
                            "record_sha256": bar.checksum,
                            "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                        },
                    )
                    source = {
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
                sources.append(source)
                base_lineage = result_lineage
                imputed_count = int(derived_last and revision == minutes)
                payload = {
                    "compact_schema_version": schema_version,
                    "run_id": run_id,
                    "session_date": session_date,
                    "session_checksum": session_checksum,
                    "calendar_sha256": calendar_sha256,
                    "specification_sha256": SPECIFICATION_SHA256,
                    "manifest_byte_sha256": MANIFEST_SHA256,
                    "risk_policy_sha256": RISK_POLICY_SHA256,
                    "strategy_id": "ORB_30M_EXPIRY_5M_V1",
                    "strategy_version": "FROZEN_V1",
                    "model_id": "CONTEXT_GATED_ORB_FROZEN_V1",
                    "symbol": symbol,
                    "feed": "iex",
                    "buffer_relative_path": relative_path,
                    "revision": revision,
                    "previous_bar_batch_sha256": previous_sha256,
                    "base_bar_count": revision - 1,
                    "base_lineage_sha256": base_lineage,
                    "replacements": (),
                    "appended_sources": (source,),
                    "result_bar_count": revision,
                    "result_lineage_sha256": "",
                    "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                    "observed_bar_count": revision - imputed_count,
                    "imputed_bar_count": imputed_count,
                    "normalized_bar_count": revision,
                    "maximum_consecutive_imputed_bars": imputed_count,
                    "observed_imputed_fraction_bps": (
                        imputed_count * 10_000 // revision
                    ),
                    "full_bar_snapshot_embedded": False,
                }
                if schema_version == "compact_iex_bar_delta_v3":
                    payload["schema_version"] = lineage_schema
                    payload["previous_lineage_sha256"] = payload.pop(
                        "base_lineage_sha256"
                    )
                result_lineage = (
                    canonical_sha256(
                        {
                            "schema_version": lineage_schema,
                            "previous_lineage_sha256": base_lineage,
                            "source_identity_sha256": canonical_sha256(source),
                        }
                    )
                    if schema_version == "compact_iex_bar_delta_v2"
                    else canonical_sha256(
                        {
                            "schema_version": lineage_schema,
                            "previous_lineage_sha256": base_lineage,
                            "previous_bar_batch_sha256": previous_sha256,
                            "run_id": run_id,
                            "session_date": session_date,
                            "session_checksum": session_checksum,
                            "calendar_sha256": calendar_sha256,
                            "specification_sha256": SPECIFICATION_SHA256,
                            "manifest_byte_sha256": MANIFEST_SHA256,
                            "risk_policy_sha256": RISK_POLICY_SHA256,
                            "strategy_id": "ORB_30M_EXPIRY_5M_V1",
                            "strategy_version": "FROZEN_V1",
                            "model_id": "CONTEXT_GATED_ORB_FROZEN_V1",
                            "symbol": symbol,
                            "feed": "iex",
                            "buffer_relative_path": relative_path,
                            "revision": revision,
                            "base_bar_count": revision - 1,
                            "replacements": (),
                            "appended_sources": (source,),
                            "result_bar_count": revision,
                        }
                    )
                )
                payload["result_lineage_sha256"] = result_lineage
                previous_sha256, path = self.write_evidence("bar_batch", payload)
                paths.append(path)
            assert previous_sha256 is not None
            heads.append(
                {
                    "symbol": symbol,
                    "sha256": previous_sha256,
                    "revision": minutes,
                    "result_bar_count": minutes,
                    "result_lineage_sha256": result_lineage,
                }
            )
            chain_paths[symbol] = tuple(paths)
            final_sources[symbol] = tuple(sources)
        connection = sqlite3.connect(buffer_path)
        try:
            if schema_version == "compact_iex_bar_delta_v3":
                connection.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS bar_evidence_heads_v3(
                        run_id TEXT NOT NULL,
                        symbol TEXT NOT NULL,
                        revision INTEGER NOT NULL,
                        head_sha256 TEXT NOT NULL,
                        state_count INTEGER NOT NULL,
                        state_lineage_sha256 TEXT NOT NULL,
                        observed_bar_count INTEGER NOT NULL,
                        imputed_bar_count INTEGER NOT NULL,
                        maximum_consecutive_imputed_bars INTEGER NOT NULL,
                        observed_rowid_cursor INTEGER NOT NULL,
                        PRIMARY KEY(run_id,symbol)
                    );
                    CREATE TABLE IF NOT EXISTS bar_evidence_sources_v3(
                        run_id TEXT NOT NULL,
                        symbol TEXT NOT NULL,
                        source_index INTEGER NOT NULL,
                        source_kind TEXT NOT NULL,
                        event_id TEXT NOT NULL,
                        record_sha256 TEXT NOT NULL,
                        evidence_sha256 TEXT,
                        PRIMARY KEY(run_id,symbol,source_index),
                        UNIQUE(run_id,symbol,event_id)
                    );
                    """
                )
            for head in heads:
                symbol = str(head["symbol"])
                if schema_version == "compact_iex_bar_delta_v2":
                    state = {
                        "schema_version": "iex-bar-evidence-state-v1",
                        "run_id": run_id,
                        "session_date": session_date,
                        "session_checksum": session_checksum,
                        "symbol": symbol,
                        "sources": final_sources[symbol],
                    }
                    connection.execute(
                        "INSERT OR REPLACE INTO bar_evidence_heads "
                        "VALUES(?,?,?,?,?,?,?)",
                        (
                            run_id,
                            symbol,
                            head["revision"],
                            head["sha256"],
                            head["result_bar_count"],
                            head["result_lineage_sha256"],
                            canonical_json(state),
                        ),
                    )
                    continue
                final_state_sources = final_sources[symbol]
                observed_count = sum(
                    source["source_kind"] == "OBSERVED"
                    for source in final_state_sources
                )
                imputed_count = len(final_state_sources) - observed_count
                maximum_consecutive = 0
                current = 0
                for source in final_state_sources:
                    if source["source_kind"] == "DERIVED":
                        current += 1
                        maximum_consecutive = max(maximum_consecutive, current)
                    else:
                        current = 0
                cursor_row = connection.execute(
                    "SELECT COALESCE(MAX(rowid),0) FROM bars WHERE symbol=?",
                    (symbol,),
                ).fetchone()
                assert cursor_row is not None
                connection.execute(
                    "INSERT OR REPLACE INTO bar_evidence_heads_v3("
                    "run_id,symbol,revision,head_sha256,state_count,"
                    "state_lineage_sha256,observed_bar_count,imputed_bar_count,"
                    "maximum_consecutive_imputed_bars,observed_rowid_cursor) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        run_id,
                        symbol,
                        head["revision"],
                        head["sha256"],
                        head["result_bar_count"],
                        head["result_lineage_sha256"],
                        observed_count,
                        imputed_count,
                        maximum_consecutive,
                        int(cursor_row[0]),
                    ),
                )
                for source_index, source in enumerate(final_state_sources):
                    connection.execute(
                        "INSERT OR REPLACE INTO bar_evidence_sources_v3("
                        "run_id,symbol,source_index,source_kind,event_id,"
                        "record_sha256,evidence_sha256) VALUES(?,?,?,?,?,?,?)",
                        (
                            run_id,
                            symbol,
                            source_index,
                            source["source_kind"],
                            source["event_id"],
                            source["record_sha256"],
                            source.get("evidence_sha256"),
                        ),
                    )
            connection.commit()
        finally:
            connection.close()
        receipt_sha256 = self.write_delta_receipt(
            tuple(heads),
            session_date=session_date,
            run_id=run_id,
            open_utc=open_utc,
            close_utc=close_utc,
            session_checksum=session_checksum,
            calendar_sha256=calendar_sha256,
        )
        return receipt_sha256, tuple(heads), chain_paths

    def write_delta_receipt(
        self,
        heads: tuple[dict[str, object], ...],
        *,
        session_date: str,
        run_id: str,
        open_utc: datetime,
        close_utc: datetime,
        session_checksum: str,
        calendar_sha256: str,
        strategy_version: str = "FROZEN_V1",
    ) -> str:
        receipt = {
            "run_id": run_id,
            "session_date": session_date,
            "official_context_session_date": session_date,
            "official_open_utc": open_utc,
            "official_close_utc": close_utc,
            "session_checksum": session_checksum,
            "calendar_sha256": calendar_sha256,
            "status": "NO_TRADE",
            "reason_codes": ("ALL_SYMBOLS_EXHAUSTED_NO_TRADE",),
            "evidence_sha256s": tuple(str(head["sha256"]) for head in heads),
            "evidence_references": tuple(
                {"kind": "bar_batch", "sha256": head["sha256"]} for head in heads
            ),
            "bar_batch_lineage_heads": heads,
            "specification_sha256": SPECIFICATION_SHA256,
            "manifest_byte_sha256": MANIFEST_SHA256,
            "strategy_id": "ORB_30M_EXPIRY_5M_V1",
            "strategy_version": strategy_version,
            "model_id": "CONTEXT_GATED_ORB_FROZEN_V1",
            "feed": "iex",
            "active_risk_stage": "PAPER_CANARY",
            "risk_policy_sha256": RISK_POLICY_SHA256,
            "recorded_at_utc": close_utc + timedelta(seconds=1),
        }
        receipt_sha256, _ = self.write_evidence("session_receipt", receipt)
        inbox = self.evidence_root / "nightly_inbox"
        inbox.mkdir(parents=True, exist_ok=True)
        (inbox / f"{receipt_sha256}.json").write_text(
            json.dumps(
                {
                    "schema_version": SESSION_EVIDENCE_SCHEMA,
                    "session_receipt_sha256": receipt_sha256,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
            encoding="utf-8",
        )
        self.write_session_anchor(
            receipt_sha256,
            session_date=session_date,
            run_id=run_id,
            open_utc=open_utc,
            close_utc=close_utc,
            calendar_sha256=calendar_sha256,
        )
        return receipt_sha256

    def write_terminal_receipt(
        self,
        *,
        anchor: bool = True,
        bar_batch_sha256: str | None = None,
        structured: bool = True,
        structured_digest: str | None = None,
        include_session_checksum: bool = True,
    ) -> str:
        bar_batch_sha256 = bar_batch_sha256 or self.compact_bar_batch()
        selected_structured_digest = structured_digest or bar_batch_sha256
        receipt: dict[str, object] = {
            "run_id": RUN_ID,
            "session_date": SESSION_DATE,
            "official_context_session_date": SESSION_DATE,
            "official_open_utc": OPEN,
            "official_close_utc": CLOSE,
            "session_checksum": CALENDAR_SHA256,
            "calendar_sha256": CALENDAR_SHA256,
            "status": "NO_TRADE",
            "reason_codes": ("ALL_SYMBOLS_EXHAUSTED_NO_TRADE",),
            "evidence_sha256s": (bar_batch_sha256,),
            "specification_sha256": SPECIFICATION_SHA256,
            "manifest_byte_sha256": MANIFEST_SHA256,
            "strategy_id": "ORB_30M_EXPIRY_5M_V1",
            "strategy_version": "FROZEN_V1",
            "model_id": "CONTEXT_GATED_ORB_FROZEN_V1",
            "feed": "iex",
            "active_risk_stage": "PAPER_CANARY",
            "risk_policy_sha256": RISK_POLICY_SHA256,
            "recorded_at_utc": CLOSE + timedelta(seconds=1),
        }
        if structured:
            receipt["evidence_references"] = (
                {"kind": "bar_batch", "sha256": selected_structured_digest},
            )
        if not include_session_checksum:
            receipt.pop("session_checksum")
        receipt_sha256, _ = self.write_evidence("session_receipt", receipt)
        inbox = self.evidence_root / "nightly_inbox"
        inbox.mkdir(parents=True, exist_ok=True)
        pointer = inbox / f"{receipt_sha256}.json"
        pointer.write_text(
            json.dumps(
                {
                    "schema_version": SESSION_EVIDENCE_SCHEMA,
                    "session_receipt_sha256": receipt_sha256,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
            encoding="utf-8",
        )
        if anchor:
            self.write_session_anchor(receipt_sha256)
        return receipt_sha256

    def write_session_anchor(
        self,
        receipt_sha256: str,
        *,
        session_date: str = SESSION_DATE,
        run_id: str = RUN_ID,
        open_utc: datetime = OPEN,
        close_utc: datetime = CLOSE,
        calendar_sha256: str = CALENDAR_SHA256,
    ) -> None:
        database = self.root / "autonomy" / "session_engine.sqlite3"
        database.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(database)
        try:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS autonomous_sessions_v1(
                    session_date TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    state TEXT NOT NULL,
                    calendar_sha256 TEXT NOT NULL,
                    receipt_sha256 TEXT NOT NULL,
                    open_utc TEXT NOT NULL,
                    close_utc TEXT NOT NULL
                )
                """
            )
            connection.execute(
                "INSERT OR REPLACE INTO autonomous_sessions_v1 VALUES(?,?,?,?,?,?,?)",
                (
                    session_date,
                    run_id,
                    "NO_TRADE",
                    calendar_sha256,
                    receipt_sha256,
                    open_utc.isoformat(),
                    close_utc.isoformat(),
                ),
            )
            connection.commit()
        finally:
            connection.close()


class SessionEvidenceIntegrityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.fixture = EvidenceFixture(self.root)

    def test_legitimate_terminal_resolves_buffer_and_imputed_evidence(self) -> None:
        expected = self.fixture.write_terminal_receipt()

        result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertFalse(result.bound_exhausted)
        self.assertEqual(0, result.integrity_violations)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))

    def test_full_session_four_symbol_delta_heads_stay_within_fixed_bounds(
        self,
    ) -> None:
        expected, _heads, _paths = self.fixture.delta_bar_session(
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            minutes=390,
        )

        result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertFalse(result.bound_exhausted)
        self.assertEqual(0, result.integrity_violations)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))

    def test_v3_full_session_replay_has_linear_source_operations(self) -> None:
        expected, _heads, _paths = self.fixture.delta_bar_session(
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            minutes=390,
            schema_version="compact_iex_bar_delta_v3",
        )
        calls = 0
        resolve_calls = 0
        resolve_lock = threading.Lock()
        resolver_type: Any = getattr(evidence_integrity, "_Resolver")
        original = resolver_type._delta_source
        path_type = type(self.root)
        original_resolve = path_type.resolve

        def counted_delta_source(resolver: object, value: object) -> Any:
            nonlocal calls
            calls += 1
            return original(resolver, value)

        def counted_resolve(path: Path, *args: object, **kwargs: object) -> Path:
            nonlocal resolve_calls
            with resolve_lock:
                resolve_calls += 1
            return original_resolve(path, *args, **kwargs)  # type: ignore[arg-type]

        with (
            patch.object(
                resolver_type,
                "_delta_source",
                counted_delta_source,
            ),
            patch.object(path_type, "resolve", counted_resolve),
        ):
            result = verify_promotion_session_evidence(self.root)

        expected_sources = 4 * 390
        self.assertTrue(result.complete, result.violation_reasons)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))
        self.assertLessEqual(calls, expected_sources * 2)
        self.assertLessEqual(resolve_calls, 512)
        self.assertLess(resolve_calls, expected_sources // 2)

    def test_session_verification_uses_fixed_four_worker_concurrency(self) -> None:
        expected: list[str] = []
        for offset in range(8):
            session_day = date.fromisoformat(SESSION_DATE) + timedelta(days=offset)
            receipt, _heads, _paths = self.fixture.delta_bar_session(
                symbols=("SPY",),
                minutes=1,
                session_date=session_day.isoformat(),
                run_id=f"run_concurrency_{offset}",
                open_utc=OPEN + timedelta(days=offset),
                close_utc=CLOSE + timedelta(days=offset),
                session_checksum=canonical_sha256(
                    {"session": session_day, "concurrency": True}
                ),
                calendar_sha256=canonical_sha256(
                    {"session": session_day, "calendar": True}
                ),
                schema_version="compact_iex_bar_delta_v3",
            )
            expected.append(receipt)
        original_worker: Any = getattr(
            evidence_integrity,
            "_verify_session_candidate",
        )
        active = 0
        maximum_active = 0
        resolve_calls = 0
        active_lock = threading.Lock()
        path_type = type(self.root)
        original_resolve = path_type.resolve

        def tracked_worker(*args: object, **kwargs: object) -> Any:
            nonlocal active, maximum_active
            with active_lock:
                active += 1
                maximum_active = max(maximum_active, active)
            try:
                time.sleep(0.05)
                return original_worker(*args, **kwargs)
            finally:
                with active_lock:
                    active -= 1

        def counted_resolve(path: Path, *args: object, **kwargs: object) -> Path:
            nonlocal resolve_calls
            with active_lock:
                resolve_calls += 1
            return original_resolve(path, *args, **kwargs)  # type: ignore[arg-type]

        with (
            patch.object(
                evidence_integrity,
                "_verify_session_candidate",
                tracked_worker,
            ),
            patch.object(path_type, "resolve", counted_resolve),
        ):
            result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertEqual(4, maximum_active)
        self.assertEqual(
            tuple(sorted(expected)),
            tuple(item.sha256 for item in result.receipts),
        )
        self.assertLessEqual(resolve_calls, 128)

    def test_unexpected_worker_error_fails_closed_without_escaping(self) -> None:
        self.fixture.write_terminal_receipt()

        with patch.object(
            evidence_integrity,
            "_verify_session_candidate",
            side_effect=RuntimeError("unexpected worker failure"),
        ):
            result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertFalse(result.bound_exhausted)
        self.assertEqual((), result.receipts)
        self.assertEqual(
            ("PROMOTION_EVIDENCE_VERIFICATION_FAILED",),
            result.violation_reasons,
        )

    def test_slow_worker_exhausts_aggregate_deadline_and_is_joined(self) -> None:
        self.fixture.write_terminal_receipt()
        original_worker: Any = getattr(
            evidence_integrity,
            "_verify_session_candidate",
        )

        def slow_worker(*args: object, **kwargs: object) -> Any:
            time.sleep(0.3)
            return original_worker(*args, **kwargs)

        started_at = time.monotonic()
        with (
            patch.object(
                evidence_integrity,
                "_verify_session_candidate",
                slow_worker,
            ),
            patch.object(
                evidence_integrity,
                "PROMOTION_EVIDENCE_TOTAL_DEADLINE_SECONDS",
                0.1,
            ),
        ):
            result = verify_promotion_session_evidence(self.root)
        elapsed = time.monotonic() - started_at

        self.assertTrue(result.bound_exhausted)
        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)
        self.assertLess(elapsed, 1.0)

    def test_thirty_full_v3_sessions_reach_the_promotion_gate_within_bounds(
        self,
    ) -> None:
        for offset in range(30):
            session_day = date.fromisoformat(SESSION_DATE) + timedelta(days=offset)
            open_utc = OPEN + timedelta(days=offset)
            close_utc = CLOSE + timedelta(days=offset)
            session_checksum = canonical_sha256(
                {"session_date": session_day, "fixture": "thirty-session-v3"}
            )
            calendar_sha256 = canonical_sha256(
                {"session_date": session_day, "calendar": "XNYS-fixture"}
            )
            self.fixture.delta_bar_session(
                symbols=("SPY", "QQQ", "IWM", "DIA"),
                minutes=390,
                session_date=session_day.isoformat(),
                run_id=f"run_integrity_{offset:02d}",
                open_utc=open_utc,
                close_utc=close_utc,
                session_checksum=session_checksum,
                calendar_sha256=calendar_sha256,
                schema_version="compact_iex_bar_delta_v3",
            )
        report_path = self.root / "research" / "latest_report.json"
        report_path.parent.mkdir(parents=True)
        report_path.write_text("{}\n", encoding="utf-8")
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE
            )
        )
        report = {
            "scenarios": [
                {"scenario": "base"},
                {"scenario": "stressed"},
                {"scenario": "severe"},
            ],
            "paper_fills_used_as_alpha_labels": False,
        }

        started_at = time.monotonic()
        verified = verify_promotion_session_evidence(self.root)
        elapsed = time.monotonic() - started_at
        self.assertTrue(verified.complete, verified.violation_reasons)
        self.assertFalse(verified.bound_exhausted, verified.violation_reasons)
        self.assertEqual(30, len(verified.receipts))
        with (
            patch("alpaca_bot.research.load_research_report", return_value=report),
            patch(
                "alpaca_bot.autonomy_runtime.verify_promotion_session_evidence",
                return_value=verified,
            ),
        ):
            evidence = _derive_canary_stage_evidence(
                state_root=self.root,
                specification_sha256=SPECIFICATION_SHA256,
                controller=controller,  # type: ignore[arg-type]
            )

        self.assertEqual(30, evidence.clean_regular_sessions)
        self.assertEqual(30, evidence.retained_no_trade_sessions)
        self.assertEqual(0, evidence.unresolved_integrity_violations)
        self.assertTrue(evidence.complete_session_reports)
        self.assertLess(elapsed, 300.0)

    def test_delta_chain_resolves_transitive_imputed_record(self) -> None:
        expected, _heads, _paths = self.fixture.delta_bar_session(
            symbols=("SPY",), minutes=4, derived_last=True
        )

        result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))

    def test_production_delta_output_is_cold_consumable(self) -> None:
        session = MarketSession(
            session_date=date.fromisoformat(SESSION_DATE),
            open_utc=OPEN,
            close_utc=CLOSE,
            calendar_name="XNYS",
            calendar_version="consumer-integration-v1",
            source="unit_test",
        )
        run_id = "producer_consumer_integration"
        buffer_path = (
            self.root
            / "session_market_data"
            / "buffers"
            / SESSION_DATE
            / f"{'7' * 64}.sqlite3"
        )
        lineage = SessionMarketLineage(
            session_date=session.session_date,
            session_checksum=session.checksum,
            specification_sha256=SPECIFICATION_SHA256,
            manifest_byte_sha256=MANIFEST_SHA256,
            risk_policy_sha256=RISK_POLICY_SHA256,
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        bars = self.fixture.observed_bars()
        evidence = ImmutableSessionEvidence(self.fixture.evidence_root)
        with PersistentIexEventBuffer(
            buffer_path,
            symbols=("SPY", "QQQ", "IWM", "DIA"),
            lineage=lineage,
            clock=lambda: CLOSE,
        ) as buffer:
            for bar in bars:
                buffer.ingest_bar(bar)

            class Source:
                def exact_bar_batch_reference(
                    self,
                    *,
                    symbol: str,
                    session: MarketSession,
                    run_id: str,
                    bars: tuple[MarketBar, ...],
                ) -> dict[str, object]:
                    del run_id
                    descriptor = buffer.exact_bar_reference(symbol, bars)
                    material = {
                        key: value
                        for key, value in descriptor.items()
                        if key != "reference_sha256"
                    }
                    material["buffer_relative_path"] = buffer_path.relative_to(
                        self_root
                    ).as_posix()
                    return {
                        **material,
                        "reference_sha256": canonical_sha256(material),
                    }

                def load_bar_evidence_head(
                    self, *, run_id: str, symbol: str
                ) -> object | None:
                    return buffer.load_bar_evidence_head(run_id=run_id, symbol=symbol)

                def bar_evidence_heads(self, *, run_id: str) -> tuple[object, ...]:
                    return buffer.bar_evidence_heads(run_id=run_id)

                def compare_and_swap_bar_evidence_head(
                    self, **kwargs: object
                ) -> object:
                    return buffer.compare_and_swap_bar_evidence_head(**kwargs)  # type: ignore[arg-type]

                def load_bar_evidence_head_v3(
                    self, *, run_id: str, symbol: str
                ) -> object | None:
                    return buffer.load_bar_evidence_head_v3(
                        run_id=run_id,
                        symbol=symbol,
                    )

                def bar_evidence_heads_v3(self, *, run_id: str) -> tuple[object, ...]:
                    return buffer.bar_evidence_heads_v3(run_id=run_id)

                def plan_bar_evidence_delta_v3(
                    self,
                    *,
                    run_id: str,
                    session: MarketSession,
                    symbol: str,
                    prior_head: object | None,
                    bars: tuple[MarketBar, ...],
                ) -> tuple[object, str]:
                    del session
                    plan = buffer.plan_bar_evidence_delta_v3(
                        run_id=run_id,
                        symbol=symbol,
                        prior_head=prior_head,  # type: ignore[arg-type]
                        bars=bars,
                    )
                    return plan, buffer_path.relative_to(self_root).as_posix()

                def compare_and_swap_bar_evidence_head_v3(
                    self, **kwargs: object
                ) -> object:
                    buffer_any: Any = buffer
                    return buffer_any.compare_and_swap_bar_evidence_head_v3(**kwargs)

            self_root = self.root
            engine = object.__new__(ProductionCausalSessionEngine)
            engine_any: Any = engine
            engine_any.data_source = Source()
            engine.evidence = evidence
            engine.specification_sha256 = SPECIFICATION_SHA256
            engine.manifest_byte_sha256 = MANIFEST_SHA256
            engine.risk_policy = paper_canary_policy()
            emitted = tuple(
                engine._append_bar_batch_evidence(
                    run_id=run_id,
                    session=session,
                    calendar_sha256=CALENDAR_SHA256,
                    symbol="SPY",
                    bars=bars[:count],
                    observed_at_utc=CLOSE,
                )
                for count in range(1, len(bars) + 1)
            )
            _hashes, heads = engine._terminal_bar_evidence_references(
                record=cast(
                    Any,
                    SimpleNamespace(
                        run_id=run_id,
                        session_date=SESSION_DATE,
                        calendar_sha256=CALENDAR_SHA256,
                        risk_policy_sha256=RISK_POLICY_SHA256,
                    ),
                ),
                session=session,
                evidence_hashes=emitted,
            )
            assert heads is not None
            head_path = (
                self.fixture.evidence_root
                / "bar_batch"
                / str(heads[0]["sha256"])[:2]
                / f"{heads[0]['sha256']}.json"
            )
            head_payload = json.loads(head_path.read_text(encoding="utf-8"))["payload"]
            expected = self.fixture.write_delta_receipt(
                heads,
                session_date=SESSION_DATE,
                run_id=run_id,
                open_utc=OPEN,
                close_utc=CLOSE,
                session_checksum=session.checksum,
                calendar_sha256=CALENDAR_SHA256,
                strategy_version=str(head_payload["strategy_version"]),
            )

        result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))

    def test_missing_intermediate_delta_invalidates_terminal_head(self) -> None:
        _receipt, _heads, paths = self.fixture.delta_bar_session(
            symbols=("SPY",), minutes=3
        )
        paths["SPY"][1].unlink()

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertFalse(result.bound_exhausted)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_tampered_intermediate_delta_invalidates_terminal_head(self) -> None:
        _receipt, _heads, paths = self.fixture.delta_bar_session(
            symbols=("SPY",), minutes=3
        )
        target = paths["SPY"][1]
        target.write_bytes(target.read_bytes() + b" ")

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertFalse(result.bound_exhausted)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_one_concurrent_failure_discards_every_valid_session(self) -> None:
        first_receipt, _heads, _paths = self.fixture.delta_bar_session(
            symbols=("SPY",),
            minutes=2,
        )
        _second_receipt, _second_heads, second_paths = self.fixture.delta_bar_session(
            symbols=("SPY",),
            minutes=2,
            session_date="2026-08-25",
            run_id="run_concurrent_failure",
            open_utc=OPEN + timedelta(days=1),
            close_utc=CLOSE + timedelta(days=1),
            session_checksum="5" * 64,
            calendar_sha256="6" * 64,
        )
        self.assertTrue(
            (
                self.fixture.evidence_root / "nightly_inbox" / f"{first_receipt}.json"
            ).is_file()
        )
        second_paths["SPY"][0].write_bytes(second_paths["SPY"][0].read_bytes() + b" ")

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_stale_but_valid_terminal_head_differs_from_durable_buffer(self) -> None:
        receipt, _heads, paths = self.fixture.delta_bar_session(
            symbols=("SPY",), minutes=3
        )
        stale_path = paths["SPY"][1]
        stale_envelope = json.loads(stale_path.read_text(encoding="utf-8"))
        stale_payload = stale_envelope["payload"]
        (self.fixture.evidence_root / "nightly_inbox" / f"{receipt}.json").unlink()
        self.fixture.write_delta_receipt(
            (
                {
                    "symbol": "SPY",
                    "sha256": stale_path.stem,
                    "revision": stale_payload["revision"],
                    "result_bar_count": stale_payload["result_bar_count"],
                    "result_lineage_sha256": stale_payload["result_lineage_sha256"],
                },
            ),
            session_date=SESSION_DATE,
            run_id=RUN_ID,
            open_utc=OPEN,
            close_utc=CLOSE,
            session_checksum=CALENDAR_SHA256,
            calendar_sha256=CALENDAR_SHA256,
        )

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_cross_session_head_substitution_rejects_both_valid_lineages(self) -> None:
        first_receipt, _first_heads, _first_paths = self.fixture.delta_bar_session(
            symbols=("SPY",), minutes=2
        )
        second_open = OPEN + timedelta(days=1)
        second_close = CLOSE + timedelta(days=1)
        second_receipt, second_heads, _second_paths = self.fixture.delta_bar_session(
            symbols=("SPY",),
            minutes=2,
            session_date="2026-08-25",
            run_id="run_integrity_second",
            open_utc=second_open,
            close_utc=second_close,
            session_checksum="5" * 64,
            calendar_sha256="6" * 64,
        )
        control = verify_promotion_session_evidence(self.root)
        self.assertTrue(control.complete, control.violation_reasons)
        self.assertEqual(
            {first_receipt, second_receipt},
            {item.sha256 for item in control.receipts},
        )

        inbox = self.fixture.evidence_root / "nightly_inbox"
        (inbox / f"{first_receipt}.json").unlink()
        (inbox / f"{second_receipt}.json").unlink()
        self.fixture.write_delta_receipt(
            second_heads,
            session_date=SESSION_DATE,
            run_id=RUN_ID,
            open_utc=OPEN,
            close_utc=CLOSE,
            session_checksum=CALENDAR_SHA256,
            calendar_sha256=CALENDAR_SHA256,
        )

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_legacy_hash_only_receipt_remains_verifiable(self) -> None:
        expected = self.fixture.write_terminal_receipt(
            structured=False, include_session_checksum=False
        )

        result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.complete, result.violation_reasons)
        self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))

    def test_tampered_observed_buffer_row_invalidates_receipt(self) -> None:
        self.fixture.write_terminal_receipt()
        assert self.fixture.buffer_path is not None
        connection = sqlite3.connect(self.fixture.buffer_path)
        try:
            connection.execute(
                "UPDATE bars SET record_sha256=? WHERE event_id='observed_1'",
                ("f" * 64,),
            )
            connection.commit()
        finally:
            connection.close()

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_missing_transitive_imputed_record_invalidates_receipt(self) -> None:
        self.fixture.write_terminal_receipt()
        self.fixture.derived_paths[0].unlink()

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual(1, result.integrity_violations)
        self.assertEqual((), result.receipts)

    def test_forged_pointer_without_terminal_database_row_cannot_count(self) -> None:
        self.fixture.write_terminal_receipt(anchor=False)

        with (
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as broker_client,
            patch("alpaca_bot.execution.OrderExecutor") as executor,
        ):
            result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)
        broker_client.assert_not_called()
        executor.assert_not_called()

    def test_structured_and_legacy_reference_mismatch_is_rejected(self) -> None:
        self.fixture.write_terminal_receipt(structured_digest="f" * 64)

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_pointer_bound_exhaustion_discards_valid_prefix(self) -> None:
        self.fixture.write_terminal_receipt()
        inbox = self.fixture.evidence_root / "nightly_inbox"
        second = "f" * 64
        (inbox / f"{second}.json").write_text(
            json.dumps(
                {
                    "schema_version": SESSION_EVIDENCE_SCHEMA,
                    "session_receipt_sha256": second,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
            encoding="utf-8",
        )

        with patch("alpaca_bot.session_evidence_integrity.MAX_PROMOTION_POINTERS", 1):
            result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.bound_exhausted)
        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_reference_and_byte_bounds_discard_valid_prefix(self) -> None:
        self.fixture.write_terminal_receipt()

        with patch("alpaca_bot.session_evidence_integrity.MAX_TOTAL_REFERENCES", 0):
            reference_result = verify_promotion_session_evidence(self.root)
        with patch("alpaca_bot.session_evidence_integrity.MAX_TOTAL_BYTES", 1):
            byte_result = verify_promotion_session_evidence(self.root)

        self.assertTrue(reference_result.bound_exhausted)
        self.assertEqual((), reference_result.receipts)
        self.assertTrue(byte_result.bound_exhausted)
        self.assertEqual((), byte_result.receipts)

    def test_deadline_exhaustion_discards_valid_prefix(self) -> None:
        self.fixture.write_terminal_receipt()
        ticks = iter((0.0, 601.0))

        result = verify_promotion_session_evidence(
            self.root,
            monotonic=lambda: next(ticks, 21.0),
        )

        self.assertTrue(result.bound_exhausted)
        self.assertEqual((), result.receipts)

    def test_per_session_deadline_exhaustion_discards_valid_prefix(self) -> None:
        self.fixture.write_terminal_receipt()

        with patch(
            "alpaca_bot.session_evidence_integrity.PROMOTION_EVIDENCE_DEADLINE_SECONDS",
            0.0,
        ):
            result = verify_promotion_session_evidence(self.root)

        self.assertTrue(result.bound_exhausted)
        self.assertEqual((), result.receipts)

    def test_evidence_kind_index_is_built_once_across_session_budgets(self) -> None:
        self.fixture.write_evidence("bar_batch", {"fixture": True})
        scan_type: Any = getattr(evidence_integrity, "_ScanBudget")
        resolver_type: Any = getattr(evidence_integrity, "_Resolver")
        scan_budget = scan_type(
            started_at=time.monotonic(),
            monotonic=time.monotonic,
        )
        first = resolver_type(self.root, scan_budget.new_session())
        second = resolver_type(self.root, scan_budget.new_session())

        with patch.object(os, "scandir", wraps=os.scandir) as scandir:
            first_kinds = first.kind_directories()
            second_kinds = second.kind_directories()

        evidence_root = self.root / "autonomy" / "session_evidence"
        index_scans = sum(
            Path(call.args[0]) == evidence_root
            for call in scandir.call_args_list
            if call.args
        )
        self.assertEqual(("bar_batch",), first_kinds)
        self.assertEqual(first_kinds, second_kinds)
        self.assertEqual(1, index_scans)

    def test_cached_prefix_identity_change_is_rejected(self) -> None:
        _digest, artifact = self.fixture.write_evidence(
            "bar_batch",
            {"fixture": "prefix-identity"},
        )
        index_type: Any = getattr(evidence_integrity, "_ImmutablePrefixIndex")
        prefix_index = index_type()
        leaf_identity = prefix_index.snapshot_file(self.root, artifact)
        original_prefix = artifact.parent
        displaced_prefix = original_prefix.with_name(original_prefix.name + "-old")
        original_prefix.rename(displaced_prefix)
        original_prefix.mkdir()

        with self.assertRaisesRegex(
            evidence_integrity.SessionEvidenceIntegrityError,
            "prefix identity changed",
        ):
            prefix_index.verify_file(self.root, artifact, leaf_identity)

    def test_reparse_database_sidecar_is_rejected_when_supported(self) -> None:
        self.fixture.write_terminal_receipt()
        assert self.fixture.buffer_path is not None
        outside = self.root / "outside-wal"
        outside.write_bytes(b"")
        sidecar = Path(str(self.fixture.buffer_path) + "-wal")
        try:
            os.symlink(outside, sidecar)
        except (OSError, NotImplementedError):
            self.skipTest("file symlinks are unavailable on this host")

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_database_swap_during_descriptor_open_never_reads_attacker(self) -> None:
        self.fixture.write_terminal_receipt()
        database = self.root / "autonomy" / "session_engine.sqlite3"
        displaced = database.with_name(database.name + ".original")
        attacker = database.with_name(database.name + ".attacker")
        connection = sqlite3.connect(attacker)
        try:
            connection.execute("CREATE TABLE attacker_marker(value TEXT NOT NULL)")
            connection.execute("INSERT INTO attacker_marker VALUES('ATTACKER')")
            connection.commit()
        finally:
            connection.close()

        real_open = os.open
        swapped = False

        def swap_before_open(
            selected: str | bytes | os.PathLike[str] | os.PathLike[bytes],
            flags: int,
            mode: int = 0o777,
        ) -> int:
            nonlocal swapped
            if not swapped and Path(selected) == database:
                database.replace(displaced)
                attacker.replace(database)
                swapped = True
            return real_open(selected, flags, mode)

        try:
            with (
                patch.object(
                    evidence_integrity.os,
                    "open",
                    side_effect=swap_before_open,
                ),
                patch.object(
                    evidence_integrity.sqlite3,
                    "connect",
                    wraps=sqlite3.connect,
                ) as sqlite_connect,
            ):
                result = verify_promotion_session_evidence(self.root)
        finally:
            if swapped:
                database.replace(attacker)
                displaced.replace(database)

        self.assertTrue(swapped)
        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)
        sqlite_connect.assert_not_called()

    def test_missing_sqlite_deserialize_capability_fails_closed(self) -> None:
        self.fixture.write_terminal_receipt()
        real_connect = sqlite3.connect

        class ConnectionWithoutDeserialize:
            deserialize = None

            def __init__(self, delegate: sqlite3.Connection) -> None:
                self.delegate = delegate

            def close(self) -> None:
                self.delegate.close()

        def connect_without_deserialize(
            database: str,
            *args: object,
            **kwargs: object,
        ) -> object:
            return ConnectionWithoutDeserialize(real_connect(database, *args, **kwargs))

        with patch.object(
            evidence_integrity.sqlite3,
            "connect",
            side_effect=connect_without_deserialize,
        ):
            result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)
        self.assertTrue(
            any(
                "in-memory SQLite deserialization is unavailable" in reason
                for reason in result.violation_reasons
            )
        )

    def test_relative_buffer_escape_is_rejected_before_database_read(self) -> None:
        original_sha256 = self.fixture.compact_bar_batch()
        original_path = (
            self.fixture.evidence_root
            / "bar_batch"
            / original_sha256[:2]
            / f"{original_sha256}.json"
        )
        envelope = json.loads(original_path.read_text(encoding="utf-8"))
        payload = envelope["payload"]
        descriptor = payload["observed_bar_buffer"]
        descriptor["buffer_relative_path"] = "../escaped.sqlite3"
        descriptor["reference_sha256"] = canonical_sha256(
            {
                key: value
                for key, value in descriptor.items()
                if key != "reference_sha256"
            }
        )
        forged_sha256, _ = self.fixture.write_evidence("bar_batch", payload)
        self.fixture.write_terminal_receipt(bar_batch_sha256=forged_sha256)

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_terminal_database_state_mismatch_is_rejected(self) -> None:
        self.fixture.write_terminal_receipt()
        database = self.root / "autonomy" / "session_engine.sqlite3"
        connection = sqlite3.connect(database)
        try:
            connection.execute("UPDATE autonomous_sessions_v1 SET state='COMPLETE'")
            connection.commit()
        finally:
            connection.close()

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_symlinked_receipt_prefix_is_rejected_when_supported(self) -> None:
        receipt_sha256 = self.fixture.write_terminal_receipt()
        receipt_prefix = (
            self.fixture.evidence_root / "session_receipt" / receipt_sha256[:2]
        )
        outside = self.root / "outside_receipts"
        outside.mkdir()
        receipt_path = receipt_prefix / f"{receipt_sha256}.json"
        outside_path = outside / receipt_path.name
        receipt_path.replace(outside_path)
        receipt_prefix.rmdir()
        try:
            os.symlink(outside, receipt_prefix, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("directory symlinks are unavailable on this host")

        result = verify_promotion_session_evidence(self.root)

        self.assertFalse(result.complete)
        self.assertEqual((), result.receipts)

    def test_canary_derivation_counts_only_fully_anchored_receipt(self) -> None:
        self.fixture.write_terminal_receipt()
        report_path = self.root / "research" / "latest_report.json"
        report_path.parent.mkdir(parents=True)
        report_path.write_text("{}\n", encoding="utf-8")
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE
            )
        )
        report = {
            "scenarios": [
                {"scenario": "base"},
                {"scenario": "stressed"},
                {"scenario": "severe"},
            ],
            "paper_fills_used_as_alpha_labels": False,
        }

        with patch("alpaca_bot.research.load_research_report", return_value=report):
            evidence = _derive_canary_stage_evidence(
                state_root=self.root,
                specification_sha256=SPECIFICATION_SHA256,
                controller=controller,  # type: ignore[arg-type]
            )

        self.assertEqual(1, evidence.clean_regular_sessions)
        self.assertEqual(1, evidence.retained_no_trade_sessions)
        self.assertEqual(0, evidence.unresolved_integrity_violations)
        self.assertTrue(evidence.complete_session_reports)


if __name__ == "__main__":
    unittest.main()
