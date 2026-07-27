"""Build one verified content-addressed fixture input manifest."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Sequence

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from alpaca_bot.fixture_manifest import (  # noqa: E402
    FixtureManifestError,
    load_fixture_manifest,
    write_fixture_manifest,
)
from alpaca_bot.path_identity import absolute_path, path_has_link_component  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-root", required=True)
    parser.add_argument("--output", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    selected_root = absolute_path(args.fixture_root)
    if path_has_link_component(selected_root) or not selected_root.is_dir():
        raise FixtureManifestError("fixture root must be one direct directory")
    root = selected_root.resolve()
    fixtures = tuple(sorted(root.glob("*.replay.json"), key=lambda item: item.name))
    target = write_fixture_manifest(fixtures, Path(args.output))
    loaded = load_fixture_manifest(target)
    print(
        json.dumps(
            {
                "status": "PASSED",
                "schema_version": "fixture_manifest_builder_status_v1",
                "manifest_path": str(target),
                "manifest_sha256": loaded.manifest_sha256,
                "fixture_count": len(loaded.entries),
                "partial_loads": 0,
            },
            sort_keys=True,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
