from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from alpaca_bot.domain import canonical_json
from alpaca_bot.macro_events import (
    BEA_JSON_URL,
    BLS_ICS_URL,
    EventKind,
    FOMC_CALENDAR_URL,
    MacroCalendarError,
    OMB_PFEI_2026_PDF_URL,
    SourceId,
    assess_decision_shadow,
    assess_recorded_candidates,
    build_snapshot,
    collect_snapshot,
    collect_snapshot_from_files,
    failed_source_result,
    load_latest_snapshot,
    load_snapshot_for_decision,
    parse_bea_json,
    parse_bls_ics,
    parse_fomc_calendar_html,
    parse_omb_pfei_2026_pdf,
    publish_snapshot,
)


UTC = timezone.utc
OBSERVED = datetime(2026, 8, 12, 11, 0, tzinfo=UTC)


def _bls_event(
    *,
    uid: str,
    summary: str,
    local_timestamp: str,
    sequence: str = "1",
) -> str:
    return "\r\n".join(
        (
            "BEGIN:VEVENT",
            f"UID:{uid}",
            f"SEQUENCE:{sequence}",
            "DTSTAMP:20260810T193000Z",
            f"DTSTART;VALUE=DATE:{local_timestamp}Z",
            f"SUMMARY:{summary}",
            "END:VEVENT",
        )
    )


def _bls_fixture() -> bytes:
    return (
        "\r\n".join(
            (
                "BEGIN:VCALENDAR",
                _bls_event(
                    uid="cpi-august",
                    summary="Consumer Price Index",
                    local_timestamp="20260812T083000",
                ),
                _bls_event(
                    uid="employment-september",
                    summary="Employment Situation",
                    local_timestamp="20260904T083000",
                ),
                _bls_event(
                    uid="ignored-release",
                    summary="Real Earnings",
                    local_timestamp="20260812T083000",
                ),
                "END:VCALENDAR",
                "",
            )
        )
    ).encode()


def _bea_fixture() -> bytes:
    return json.dumps(
        {
            "Gross Domestic Product": {
                "release_dates": [
                    "2026-08-26T12:30:00+00:00",
                    "2026-09-30T12:30:00+00:00",
                ]
            },
            "Personal Income and Outlays": {
                "release_dates": ["2026-08-26T12:30:00+00:00"]
            },
            "file_last_updated": "2026-07-13T08:00:42.402013",
        },
        sort_keys=True,
    ).encode()


def _fomc_fixture() -> bytes:
    return b"""
    <div class="panel-heading"><h4>2026 FOMC Meetings</h4></div>
    <div class="row fomc-meeting">
      <div class="fomc-meeting__month"><strong>July</strong></div>
      <div class="fomc-meeting__date">28-29</div>
    </div>
    <div class="row fomc-meeting">
      <div class="fomc-meeting__month"><strong>September</strong></div>
      <div class="fomc-meeting__date">15-16*</div>
    </div>
    """


def _complete_snapshot():
    return build_snapshot(
        (
            parse_bls_ics(_bls_fixture(), observed_at_utc=OBSERVED),
            parse_bea_json(_bea_fixture(), observed_at_utc=OBSERVED),
            parse_fomc_calendar_html(_fomc_fixture(), observed_at_utc=OBSERVED),
        ),
        observed_at_utc=OBSERVED,
    )


class MacroEventParserTests(unittest.TestCase):
    def test_bls_wall_clock_is_converted_from_eastern_not_misread_as_utc(self) -> None:
        result = parse_bls_ics(_bls_fixture(), observed_at_utc=OBSERVED)

        self.assertEqual(result.status, "VERIFIED")
        self.assertEqual([event.kind for event in result.events], [EventKind.CPI, EventKind.EMPLOYMENT_SITUATION])
        self.assertEqual(result.events[0].scheduled_at_utc, datetime(2026, 8, 12, 12, 30, tzinfo=UTC))
        self.assertNotIn(b"ignored-release", canonical_json(result.to_dict()).encode())

    def test_bls_event_revision_conflict_fails_closed(self) -> None:
        raw = (
            "\r\n".join(
                (
                    "BEGIN:VCALENDAR",
                    _bls_event(uid="same", summary="Consumer Price Index", local_timestamp="20260812T083000"),
                    _bls_event(
                        uid="different",
                        summary="Consumer Price Index",
                        local_timestamp="20260812T083000",
                        sequence="2",
                    ),
                    "END:VCALENDAR",
                    "",
                )
            )
        ).encode()

        with self.assertRaisesRegex(MacroCalendarError, "OFFICIAL_EVENT_CONFLICT"):
            parse_bls_ics(raw, observed_at_utc=OBSERVED)

    def test_bea_real_shape_and_duplicates_are_normalized(self) -> None:
        payload = json.loads(_bea_fixture())
        payload["Gross Domestic Product"]["release_dates"].append(
            "2026-08-26T12:30:00+00:00"
        )

        result = parse_bea_json(json.dumps(payload).encode(), observed_at_utc=OBSERVED)

        self.assertEqual(result.status, "VERIFIED")
        self.assertEqual(len(result.events), 3)
        self.assertEqual(
            {event.kind for event in result.events},
            {EventKind.GDP, EventKind.PERSONAL_INCOME_AND_OUTLAYS},
        )

    def test_bea_missing_required_series_fails_closed(self) -> None:
        payload = json.loads(_bea_fixture())
        del payload["Personal Income and Outlays"]

        with self.assertRaisesRegex(MacroCalendarError, "BEA_REQUIRED_SERIES_MISSING"):
            parse_bea_json(json.dumps(payload).encode(), observed_at_utc=OBSERVED)

    def test_fomc_meeting_end_day_is_normalized_to_two_pm_eastern(self) -> None:
        result = parse_fomc_calendar_html(_fomc_fixture(), observed_at_utc=OBSERVED)

        self.assertEqual(result.status, "VERIFIED")
        self.assertEqual(len(result.events), 2)
        self.assertEqual(result.events[0].kind, EventKind.FOMC_STATEMENT)
        self.assertEqual(
            result.events[1].scheduled_at_utc,
            datetime(2026, 9, 16, 18, 0, tzinfo=UTC),
        )


class MacroCalendarSnapshotTests(unittest.TestCase):
    def test_complete_snapshot_is_shadow_only_and_excludes_secondary_sites(self) -> None:
        snapshot = _complete_snapshot()
        document = snapshot.to_dict()

        self.assertEqual(snapshot.status, "COMPLETE")
        self.assertEqual(document["shadow_policy"]["applied_action"], "ABSTAIN")
        self.assertEqual(document["shadow_policy"]["execution_authority"], "NONE")
        self.assertEqual(document["shadow_policy"]["orders_submitted"], 0)
        self.assertEqual(document["shadow_policy"]["live_money_authority"], "STRUCTURALLY_FORBIDDEN")
        self.assertEqual(
            set(document["secondary_websites"].values()),
            {"CONTEXT_ONLY_NOT_INGESTED"},
        )

    def test_missing_source_is_incomplete_and_does_not_discard_verified_events(self) -> None:
        snapshot = build_snapshot(
            (
                parse_bls_ics(_bls_fixture(), observed_at_utc=OBSERVED),
                failed_source_result(
                    SourceId.BEA_JSON,
                    observed_at_utc=OBSERVED,
                    reason_code="SOURCE_TIMEOUT",
                ),
                parse_fomc_calendar_html(_fomc_fixture(), observed_at_utc=OBSERVED),
            ),
            observed_at_utc=OBSERVED,
        )

        self.assertEqual(snapshot.status, "INCOMPLETE_FAIL_CLOSED")
        self.assertIn("SOURCE_TIMEOUT", snapshot.reason_codes)
        self.assertEqual(
            {event.source_id for event in snapshot.events},
            {SourceId.LABOR_SCHEDULE, SourceId.FEDERAL_RESERVE_SCHEDULE},
        )

    def test_verified_source_without_future_coverage_is_incomplete(self) -> None:
        past_bls = _bls_event(
            uid="past-cpi",
            summary="Consumer Price Index",
            local_timestamp="20260801T083000",
        )
        raw = f"BEGIN:VCALENDAR\r\n{past_bls}\r\nEND:VCALENDAR\r\n".encode()

        snapshot = build_snapshot(
            (
                parse_bls_ics(raw, observed_at_utc=OBSERVED),
                parse_bea_json(_bea_fixture(), observed_at_utc=OBSERVED),
                parse_fomc_calendar_html(_fomc_fixture(), observed_at_utc=OBSERVED),
            ),
            observed_at_utc=OBSERVED,
        )

        self.assertEqual(snapshot.status, "INCOMPLETE_FAIL_CLOSED")
        self.assertIn("OFFICIAL_SOURCE_FUTURE_HORIZON_EMPTY", snapshot.reason_codes)

    def test_collect_sanitizes_provider_failure_and_retains_other_source(self) -> None:
        provider_detail = "DO_NOT_PERSIST_PROVIDER_BODY"

        def fetch(url: str) -> bytes:
            if url in {BLS_ICS_URL, OMB_PFEI_2026_PDF_URL}:
                raise OSError(provider_detail)
            return {
                BEA_JSON_URL: _bea_fixture(),
                FOMC_CALENDAR_URL: _fomc_fixture(),
            }[url]

        snapshot = collect_snapshot(observed_at_utc=OBSERVED, fetch=fetch)
        rendered = canonical_json(snapshot.to_dict())

        self.assertEqual(snapshot.status, "INCOMPLETE_FAIL_CLOSED")
        self.assertNotIn(provider_detail, rendered)
        self.assertIn("SOURCE_IO_ERROR", snapshot.reason_codes)
        self.assertEqual(
            {event.source_id for event in snapshot.events},
            {SourceId.BEA_JSON, SourceId.FEDERAL_RESERVE_SCHEDULE},
        )

    def test_collect_uses_hash_pinned_official_omb_fallback(self) -> None:
        pdf = b"reviewed official OMB PDF fixture"
        fixture_sha256 = hashlib.sha256(pdf).hexdigest()

        def fetch(url: str) -> bytes:
            if url == BLS_ICS_URL:
                raise OSError("BLS host denied this machine")
            if url == OMB_PFEI_2026_PDF_URL:
                return pdf
            return {
                BEA_JSON_URL: _bea_fixture(),
                FOMC_CALENDAR_URL: _fomc_fixture(),
            }[url]

        with mock.patch(
            "alpaca_bot.macro_events.OMB_PFEI_2026_PDF_SHA256", fixture_sha256
        ):
            snapshot = collect_snapshot(observed_at_utc=OBSERVED, fetch=fetch)

        self.assertEqual(snapshot.status, "COMPLETE")
        labor = snapshot.sources[0]
        self.assertEqual(labor.reason_code, "OFFICIAL_OMB_FALLBACK_VERIFIED")
        self.assertEqual(labor.source_url, OMB_PFEI_2026_PDF_URL)
        self.assertEqual(labor.source_sha256, fixture_sha256)

    def test_omb_fallback_rejects_changed_bytes(self) -> None:
        with self.assertRaisesRegex(MacroCalendarError, "OMB_SOURCE_IDENTITY_INVALID"):
            parse_omb_pfei_2026_pdf(b"not the reviewed pdf", observed_at_utc=OBSERVED)

    def test_collect_from_bounded_files_uses_omb_fallback(self) -> None:
        pdf = b"reviewed official OMB PDF fixture"
        fixture_sha256 = hashlib.sha256(pdf).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            omb = root / "pfei.pdf"
            bea = root / "bea.json"
            fomc = root / "fomc.html"
            omb.write_bytes(pdf)
            bea.write_bytes(_bea_fixture())
            fomc.write_bytes(_fomc_fixture())

            with mock.patch(
                "alpaca_bot.macro_events.OMB_PFEI_2026_PDF_SHA256", fixture_sha256
            ):
                snapshot = collect_snapshot_from_files(
                    observed_at_utc=OBSERVED,
                    bls_ics_path=None,
                    omb_pfei_pdf_path=omb,
                    bea_json_path=bea,
                    fomc_html_path=fomc,
                )

        self.assertEqual(snapshot.status, "COMPLETE")
        self.assertEqual(snapshot.sources[0].reason_code, "OFFICIAL_OMB_FALLBACK_VERIFIED")

    def test_collect_from_files_rejects_link_before_read(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            omb = root / "pfei.pdf"
            bea = root / "bea.json"
            fomc = root / "fomc.html"
            omb.write_bytes(b"fixture")
            bea.write_bytes(_bea_fixture())
            fomc.write_bytes(_fomc_fixture())
            with mock.patch(
                "alpaca_bot.macro_events.path_has_link_component",
                side_effect=lambda path: Path(path).name == "pfei.pdf",
            ):
                with self.assertRaisesRegex(MacroCalendarError, "SOURCE_FILE_LINKED"):
                    collect_snapshot_from_files(
                        observed_at_utc=OBSERVED,
                        bls_ics_path=None,
                        omb_pfei_pdf_path=omb,
                        bea_json_path=bea,
                        fomc_html_path=fomc,
                    )


class MacroShadowAssessmentTests(unittest.TestCase):
    def test_all_windows_are_counterfactual_and_never_apply_a_trade_action(self) -> None:
        snapshot = _complete_snapshot()

        assessment = assess_decision_shadow(
            snapshot,
            decision_at_utc=datetime(2026, 8, 12, 13, 35, tzinfo=UTC),
            session_open_utc=datetime(2026, 8, 12, 13, 30, tzinfo=UTC),
            session_close_utc=datetime(2026, 8, 12, 20, 0, tzinfo=UTC),
        )

        self.assertEqual(assessment["applied_action"], "ABSTAIN")

    def test_window_boundaries_and_stale_calendar_fail_closed(self) -> None:
        snapshot = _complete_snapshot()
        cpi = next(event for event in snapshot.events if event.kind is EventKind.CPI)
        shifted_event = type(cpi)(
            event_id=cpi.event_id,
            source_id=cpi.source_id,
            kind=cpi.kind,
            scheduled_at_utc=datetime(2026, 8, 12, 14, 30, tzinfo=UTC),
            source_record_sha256=cpi.source_record_sha256,
            revision_token_sha256=cpi.revision_token_sha256,
        )
        shifted = type(snapshot)(
            observed_at_utc=OBSERVED,
            range_start=snapshot.range_start,
            range_end=snapshot.range_end,
            status=snapshot.status,
            reason_codes=snapshot.reason_codes,
            sources=snapshot.sources,
            events=tuple(sorted((shifted_event, *[e for e in snapshot.events if e is not cpi]), key=lambda e: e.scheduled_at_utc)),
        )
        assessment = assess_decision_shadow(
            shifted,
            decision_at_utc=datetime(2026, 8, 12, 14, 25, tzinfo=UTC),
            session_open_utc=datetime(2026, 8, 12, 13, 30, tzinfo=UTC),
            session_close_utc=datetime(2026, 8, 12, 20, 0, tzinfo=UTC),
        )

        self.assertTrue(assessment["calendar_fresh"])
        self.assertTrue(all(row["counterfactual_result"] == "WOULD_VETO" for row in assessment["counterfactual_windows"]))
        self.assertIsNone(assessment["selected_window"])
        self.assertIsNone(assessment["candidate_taken"])
        self.assertEqual(assessment["candidate_outcome"], "NOT_YET_BOUND")
        self.assertEqual(assessment["orders_submitted"], 0)

        stale = assess_decision_shadow(
            shifted,
            decision_at_utc=OBSERVED + timedelta(hours=26, seconds=1),
            session_open_utc=OBSERVED + timedelta(hours=25),
            session_close_utc=OBSERVED + timedelta(hours=31),
        )
        self.assertFalse(stale["calendar_fresh"])
        self.assertTrue(
            all(
                row["counterfactual_result"] == "UNKNOWN_FAIL_CLOSED_WOULD_VETO"
                for row in stale["counterfactual_windows"]
            )
        )

    def test_calendar_observed_after_decision_is_rejected(self) -> None:
        with self.assertRaisesRegex(MacroCalendarError, "CALENDAR_NOT_CAUSALLY_AVAILABLE"):
            assess_decision_shadow(
                _complete_snapshot(),
                decision_at_utc=OBSERVED - timedelta(minutes=1),
                session_open_utc=OBSERVED - timedelta(hours=1),
                session_close_utc=OBSERVED + timedelta(hours=5),
            )


class MacroPublicationTests(unittest.TestCase):
    def test_content_addressed_publish_load_and_same_time_replay(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            snapshot = _complete_snapshot()

            first = publish_snapshot(snapshot, root)
            second = publish_snapshot(snapshot, root)
            loaded = load_latest_snapshot(root)

            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(first.artifact_sha256, second.artifact_sha256)
            self.assertEqual(first.artifact_path.read_bytes(), second.artifact_path.read_bytes())
            self.assertEqual(loaded["status"], "COMPLETE")
            self.assertEqual(loaded["shadow_policy"]["execution_authority"], "NONE")

    def test_artifact_tamper_and_pointer_time_regression_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            snapshot = _complete_snapshot()
            published = publish_snapshot(snapshot, root)
            published.artifact_path.write_bytes(b"{}\n")

            with self.assertRaisesRegex(MacroCalendarError, "MACRO_ARTIFACT_HASH_INVALID"):
                load_latest_snapshot(root)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            snapshot = _complete_snapshot()
            publish_snapshot(snapshot, root)
            older = type(snapshot)(
                observed_at_utc=snapshot.observed_at_utc - timedelta(minutes=1),
                range_start=snapshot.range_start,
                range_end=snapshot.range_end,
                status=snapshot.status,
                reason_codes=snapshot.reason_codes,
                sources=snapshot.sources,
                events=snapshot.events,
            )

            with self.assertRaisesRegex(MacroCalendarError, "MACRO_POINTER_TIME_REGRESSION"):
                publish_snapshot(older, root)

    def test_linked_macro_path_is_rejected_before_content_write(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with mock.patch(
                "alpaca_bot.macro_events.path_has_link_component",
                side_effect=lambda path: "research" in Path(path).parts,
            ):
                with self.assertRaisesRegex(MacroCalendarError, "MACRO_PATH_LINKED"):
                    publish_snapshot(_complete_snapshot(), root)

    def test_linked_state_root_is_rejected_before_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with mock.patch(
                "alpaca_bot.macro_events.path_has_link_component",
                side_effect=lambda path: Path(path).absolute() == root.absolute(),
            ):
                with self.assertRaisesRegex(MacroCalendarError, "STATE_ROOT_LINKED"):
                    publish_snapshot(_complete_snapshot(), root)

    def test_recorded_candidate_is_assessed_without_trade_authority(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            snapshot = _complete_snapshot()
            publish_snapshot(snapshot, root)
            payload = {
                "run_id": "autocanary_test",
                "session_date": "2026-08-12",
                "symbol": "SPY",
                "signal_event_id": "signal_test",
                "decision_at_utc": "2026-08-12T13:35:00Z",
            }
            document = {
                "schema_version": "autonomous_paper_session_evidence_v1",
                "kind": "candidate_causal_lock",
                "payload": payload,
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            }
            raw = canonical_json(document).encode() + b"\n"
            digest = hashlib.sha256(raw).hexdigest()
            candidate = (
                root
                / "autonomy"
                / "session_evidence"
                / "candidate_causal_lock"
                / digest[:2]
                / f"{digest}.json"
            )
            candidate.parent.mkdir(parents=True)
            candidate.write_bytes(raw)

            receipt = assess_recorded_candidates(
                root, observed_at_utc=datetime(2026, 8, 12, 20, 1, tzinfo=UTC)
            )

            self.assertEqual(receipt["status"], "COMPLETE")
            self.assertEqual(receipt["candidate_assessments_published"], 1)
            self.assertEqual(receipt["applied_action"], "ABSTAIN")
            self.assertEqual(receipt["orders_submitted"], 0)
            artifacts = list(
                (root / "research" / "macro_events" / "assessments").glob(
                    "??/assessment-*.json"
                )
            )
            self.assertEqual(len(artifacts), 1)
            assessment = json.loads(artifacts[0].read_bytes())
            self.assertEqual(assessment["candidate_evidence_sha256"], digest)
            self.assertIsNone(assessment["candidate_taken"])
            self.assertEqual(assessment["edge_claim"], "NONE")

    def test_candidate_before_first_calendar_is_not_backfilled_from_future(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            publish_snapshot(_complete_snapshot(), root)

            self.assertIsNone(
                load_snapshot_for_decision(
                    root, OBSERVED - timedelta(microseconds=1)
                )
            )


if __name__ == "__main__":
    unittest.main()
