"""Render worker entry point for the lean paper-trading engine (trader v5).

Render runs this as the container command:

    python -I -B /opt/aab4/ops/render_worker/trader_launcher.py            # run the engine
    python -I -B /opt/aab4/ops/render_worker/trader_launcher.py selftest   # offline rehearsal

State lives on the persistent disk under /var/lib/aab4/private/trader and the
paper credentials come from the Render secret file linked at /opt/aab4/.env.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
RENDER_STATE = Path("/var/lib/aab4/private/trader")


def main(argv: list[str]) -> int:
    if os.name == "posix" and os.geteuid() == 0:
        raise SystemExit("refusing to run the trading engine as root")
    os.umask(0o077)
    sys.path.insert(0, str(REPOSITORY))
    from trader.cli import main as cli_main

    command = argv or ["run"]
    prefix: list[str] = []
    if RENDER_STATE.parent.is_dir():
        prefix += ["--state-dir", str(RENDER_STATE)]
    env_file = REPOSITORY / ".env"
    if env_file.exists():
        prefix += ["--env-file", str(env_file)]
    return cli_main(prefix + command)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
