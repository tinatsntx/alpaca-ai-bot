from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Mapping, cast
from unittest.mock import patch

from alpaca_bot.brain import BrainStore
from alpaca_bot.live_dashboard import build_live_state
from alpaca_bot.path_identity import paths_equivalent


class LiveDashboardBrainTests(unittest.TestCase):
    def _build(self, root: Path) -> Mapping[str, object]:
        with (
            patch(
                "alpaca_bot.live_dashboard._status_payload",
                return_value={"status": "READ_ONLY"},
            ),
            patch(
                "alpaca_bot.live_dashboard.load_advancement_evidence",
                return_value={},
            ),
            patch(
                "alpaca_bot.live_dashboard._hybrid_market_projection",
                return_value=None,
            ),
            patch(
                "alpaca_bot.live_dashboard._evaluation_projection",
                return_value=None,
            ),
            patch(
                "alpaca_bot.live_dashboard._premarket_watchlist_projection",
                return_value=None,
            ),
            patch(
                "alpaca_bot.live_dashboard.load_session_resilience_status",
                return_value={},
            ),
        ):
            state = build_live_state(root)
            return state.sanitized()

    def test_verified_brain_snapshot_is_projected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            brain = BrainStore(root / "brain")
            brain.append(
                "failure_ledger",
                stable_id="TEST_FAILURE",
                payload={"status": "OPEN"},
                source_evidence_links=(),
                recorded_at_utc="2026-08-12T12:00:00Z",
                source_kind="MECHANICAL_TEST_EVIDENCE",
            )
            brain.regenerate_wiki()
            projected = self._build(root)

        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("VERIFIED", brain_projection["status"])
        self.assertEqual(1, brain_projection["failure_count"])
        self.assertEqual(0, brain_projection["performance_count"])
        self.assertEqual(0, brain_projection["lesson_count"])
        self.assertIn("# Brain", cast(str, brain_projection["wiki_markdown"]))

    def test_not_initialized_brain_snapshot_is_projected_truthfully(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            projected = self._build(Path(temporary))

        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("NOT_INITIALIZED", brain_projection["status"])
        self.assertEqual(0, brain_projection["failure_count"])

    def test_invalid_brain_snapshot_fails_closed_in_projection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            records = root / "brain" / "failure_ledger"
            records.mkdir(parents=True)
            (records / "not-content-addressed.json").write_text(
                "{}", encoding="utf-8"
            )
            projected = self._build(root)

        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("INVALID_FAIL_CLOSED", brain_projection["status"])
        self.assertEqual(0, brain_projection["performance_count"])
        self.assertIn(
            "failed integrity verification",
            cast(str, brain_projection["wiki_markdown"]),
        )

    def test_regular_file_at_brain_root_fails_closed_without_loading(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "brain").write_text("not a directory", encoding="utf-8")
            with patch(
                "alpaca_bot.live_dashboard.load_brain_snapshot"
            ) as brain_loader:
                projected = self._build(root)

        brain_loader.assert_not_called()
        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("INVALID_FAIL_CLOSED", brain_projection["status"])

    def test_linked_wiki_descendant_fails_closed_without_loading(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            wiki = root / "brain" / "wiki"
            wiki.mkdir(parents=True)
            expected_wiki = wiki.absolute()

            def linked(path: Path) -> bool:
                return paths_equivalent(path, expected_wiki)

            with (
                patch(
                    "alpaca_bot.live_dashboard._path_has_link_component",
                    side_effect=linked,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_brain_snapshot"
                ) as brain_loader,
                patch(
                    "alpaca_bot.live_dashboard._status_payload",
                    return_value={"status": "READ_ONLY"},
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_advancement_evidence",
                    return_value={},
                ),
                patch(
                    "alpaca_bot.live_dashboard._hybrid_market_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard._evaluation_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard._premarket_watchlist_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_session_resilience_status",
                    return_value={},
                ),
            ):
                projected = build_live_state(root).sanitized()

        brain_loader.assert_not_called()
        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("INVALID_FAIL_CLOSED", brain_projection["status"])

    def test_linked_brain_root_fails_closed_without_loading(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            brain_root = root / "brain"
            brain_root.mkdir()
            expected_brain_root = brain_root.absolute()

            def linked(path: Path) -> bool:
                return paths_equivalent(path, expected_brain_root)

            with (
                patch(
                    "alpaca_bot.live_dashboard._path_has_link_component",
                    side_effect=linked,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_brain_snapshot"
                ) as brain_loader,
                patch(
                    "alpaca_bot.live_dashboard._status_payload",
                    return_value={"status": "READ_ONLY"},
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_advancement_evidence",
                    return_value={},
                ),
                patch(
                    "alpaca_bot.live_dashboard._hybrid_market_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard._evaluation_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard._premarket_watchlist_projection",
                    return_value=None,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_session_resilience_status",
                    return_value={},
                ),
            ):
                projected = build_live_state(root).sanitized()

        brain_loader.assert_not_called()
        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("INVALID_FAIL_CLOSED", brain_projection["status"])

    def test_linked_state_root_includes_fail_closed_brain_projection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with (
                patch(
                    "alpaca_bot.live_dashboard._path_has_link_component",
                    return_value=True,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_brain_snapshot"
                ) as brain_loader,
            ):
                projected = build_live_state(root).sanitized()

        brain_loader.assert_not_called()
        brain_projection = cast(Mapping[str, object], projected["brain"])
        self.assertEqual("INVALID_FAIL_CLOSED", brain_projection["status"])


if __name__ == "__main__":
    unittest.main()
