"""Fixed isolated Render entrypoint for the shadow-only cohort capture."""

from pathlib import Path
import sys


if __name__ == "__main__":
    if not sys.flags.isolated or not sys.flags.dont_write_bytecode:
        raise SystemExit("Render collector requires isolated no-bytecode Python")
    repository_root = Path("/opt/aab4")
    if Path(__file__).resolve(strict=True) != repository_root / "tools/render_scanner_capture.py":
        raise SystemExit("Render collector source location differs")
    sys.path.insert(0, str(repository_root))
    from alpaca_bot.render_cohort_capture import main

    raise SystemExit(main())
