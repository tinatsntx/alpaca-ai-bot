from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from alpaca_bot.automated_research import _fixture_transport_arguments
from alpaca_bot.fixture_manifest import (
    FixtureManifestError,
    load_fixture_manifest,
    write_fixture_manifest,
)
from alpaca_bot.meta_dataset import build_meta_dataset
from alpaca_bot.path_identity import canonical_path
from tests.test_meta_dataset import mature_fixture


UTC = timezone.utc


class FixtureManifestTests(unittest.TestCase):
    def test_more_than_240_entries_verify_before_return(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures: list[Path] = []
            for index in range(241):
                path = root / f"fixture_{index:03d}.replay.json"
                path.write_text(
                    json.dumps({"fixture_index": index}, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                fixtures.append(path)
            manifest = write_fixture_manifest(fixtures, root / "manifest.json")

            loaded = load_fixture_manifest(manifest)

        self.assertEqual(241, len(loaded.entries))
        expected_paths = tuple(canonical_path(path) for path in fixtures)
        observed_paths = tuple(canonical_path(path) for path in loaded.fixture_paths)
        self.assertEqual(
            expected_paths,
            observed_paths,
        )

    def test_round_trip_preserves_caller_order_when_it_is_not_lexical(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            later_lexically = root / "z_first-in-canonical-order.replay.json"
            earlier_lexically = root / "a_second-in-canonical-order.replay.json"
            later_lexically.write_text('{"fixture":1}\n', encoding="utf-8")
            earlier_lexically.write_text('{"fixture":2}\n', encoding="utf-8")
            supplied = (later_lexically, earlier_lexically)

            manifest = write_fixture_manifest(supplied, root / "manifest.json")
            loaded = load_fixture_manifest(manifest)
            reverse_manifest = write_fixture_manifest(
                tuple(reversed(supplied)), root / "reverse-manifest.json"
            )
            reverse_loaded = load_fixture_manifest(reverse_manifest)

        self.assertEqual(
            tuple(canonical_path(path) for path in supplied),
            tuple(canonical_path(path) for path in loaded.fixture_paths),
        )
        self.assertNotEqual(loaded.manifest_sha256, reverse_loaded.manifest_sha256)

    def test_one_tampered_entry_rejects_the_whole_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = root / "first.replay.json"
            second = root / "second.replay.json"
            first.write_text('{"fixture":1}\n', encoding="utf-8")
            second.write_text('{"fixture":2}\n', encoding="utf-8")
            manifest = write_fixture_manifest((first, second), root / "manifest.json")
            second.write_text('{"fixture":"tampered"}\n', encoding="utf-8")

            with self.assertRaisesRegex(
                FixtureManifestError, "size mismatch|hash mismatch"
            ):
                load_fixture_manifest(manifest)

    def test_automated_transport_switches_to_manifest_above_argv_cap(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures: list[Path] = []
            for index in range(241):
                fixture = root / f"{index:03d}.replay.json"
                fixture.write_text(f'{{"index":{index}}}\n', encoding="utf-8")
                fixtures.append(fixture)

            arguments = _fixture_transport_arguments(
                fixtures,
                state_root=root / "state",
            )
            loaded = load_fixture_manifest(Path(arguments[1]))
            reserved_arguments = _fixture_transport_arguments(
                fixtures[:240],
                state_root=root / "reserved-state",
                reserved_arguments=tuple(f"reserved-{index}" for index in range(30)),
            )

        self.assertEqual("--fixture-manifest", arguments[0])
        self.assertEqual(2, len(arguments))
        self.assertEqual(241, len(loaded.entries))
        self.assertEqual("--fixture-manifest", reserved_arguments[0])

    def test_argv_and_manifest_paths_produce_identical_dataset_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "winner", outcome="winner")
            manifest = write_fixture_manifest((fixture,), root / "manifest.json")
            manifest_paths = load_fixture_manifest(manifest).fixture_paths
            as_of = datetime(2026, 9, 1, 12, tzinfo=UTC)

            argv_result = build_meta_dataset(
                (fixture,),
                as_of_utc=as_of,
                output_path=root / "argv.jsonl",
            )
            manifest_result = build_meta_dataset(
                manifest_paths,
                as_of_utc=as_of,
                output_path=root / "manifest.jsonl",
            )

        self.assertEqual(argv_result.dataset_sha256, manifest_result.dataset_sha256)
        self.assertEqual(argv_result.fixture_sha256s, manifest_result.fixture_sha256s)
        self.assertEqual(argv_result.observations, manifest_result.observations)


if __name__ == "__main__":
    unittest.main()
