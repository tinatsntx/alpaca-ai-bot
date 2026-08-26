"""Fixed first Python process for the Render worker and its phase children."""

from __future__ import annotations

import argparse
import os
import signal
import stat
import sys
from pathlib import Path


_REPOSITORY = Path("/opt/aab4")
_STATE = Path("/var/lib/aab4/private")
_PHASES = frozenset(
    {"bootstrap", "premarket", "session", "session-end", "nightly", "weekly", "watchdog"}
)


class _RenderPhaseInterrupted(RuntimeError):
    """SIGTERM entered the shared fail-closed Render shutdown path."""


def _preimport_boundary() -> None:
    if os.name != "posix" or os.environ.get("RENDER") != "true" or os.geteuid() <= 0:
        raise RuntimeError("Render pre-import identity differs")
    if Path(__file__).resolve(strict=True) != _REPOSITORY / "ops/render_worker/isolated_launcher.py":
        raise RuntimeError("Render launcher path differs")
    for path, directory in ((_REPOSITORY, True), (Path(__file__), False)):
        metadata = path.lstat()
        if (
            stat.S_ISLNK(metadata.st_mode)
            or (not stat.S_ISDIR(metadata.st_mode) if directory else not stat.S_ISREG(metadata.st_mode))
            or metadata.st_uid != 0
            or stat.S_IMODE(metadata.st_mode) & 0o022
        ):
            raise RuntimeError("Render pre-import source boundary differs")
    os.umask(0o077)
    sys.path.insert(0, str(_REPOSITORY))


def main() -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--phase", choices=sorted(_PHASES))
    parser.add_argument("--scheduled-for-utc")
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--enroll-paper-account", action="store_true")
    parser.add_argument("--confirmation")
    parser.add_argument("--authorize-bootstrap", action="store_true")
    parser.add_argument("--acknowledgement")
    args = parser.parse_args()
    _preimport_boundary()
    if args.phase is None:
        from alpaca_bot.render_host_contract import prepare_render_state_root

        prepare_render_state_root(_STATE)
        if (
            args.scheduled_for_utc is not None
            or args.probe
            or args.enroll_paper_account
            or args.authorize_bootstrap
        ):
            if (
                args.probe
                and not args.enroll_paper_account
                and not args.authorize_bootstrap
                and args.scheduled_for_utc is None
                and args.confirmation is None
                and args.acknowledgement is None
            ):
                from alpaca_bot.render_host_contract import (
                    require_render_paper_secret_contents,
                    require_render_runtime_contract,
                )

                require_render_runtime_contract(_STATE)
                require_render_paper_secret_contents()
                return 0
            if (
                args.enroll_paper_account
                and not args.probe
                and not args.authorize_bootstrap
                and args.scheduled_for_utc is None
                and args.confirmation is not None
                and args.acknowledgement is None
            ):
                from alpaca_bot.render_worker import enroll_paper_account

                enroll_paper_account(args.confirmation)
                return 0
            if (
                args.authorize_bootstrap
                and not args.probe
                and not args.enroll_paper_account
                and args.scheduled_for_utc is None
                and args.confirmation is None
                and args.acknowledgement is not None
            ):
                from alpaca_bot.render_worker import authorize_bootstrap

                authorize_bootstrap(args.acknowledgement)
                return 0
            raise RuntimeError("Render supervisor arguments differ")
        from alpaca_bot.render_worker import main as worker_main

        return worker_main()

    if (
        args.probe
        or args.enroll_paper_account
        or args.confirmation is not None
        or args.authorize_bootstrap
        or args.acknowledgement is not None
    ):
        raise RuntimeError("Render phase arguments differ")
    from alpaca_bot.render_host_contract import (
        require_render_paper_secret_contents,
        require_render_runtime_contract,
    )

    require_render_runtime_contract(_STATE)
    require_render_paper_secret_contents()
    from alpaca_bot.render_worker import require_bootstrap_approval

    require_bootstrap_approval()
    from alpaca_bot.render_shutdown import (
        nested_render_child_active,
        render_shutdown_requested,
        request_render_shutdown,
        write_render_shutdown_receipt,
    )

    def interrupt_phase(_signum: int, _frame: object) -> None:
        request_render_shutdown()
        # A nested CLI receives the same process-group signal and owns its
        # immediate broker cleanup. Keep the parent alive until it returns.
        # Otherwise interrupt the in-process day engine immediately.
        if not nested_render_child_active():
            raise _RenderPhaseInterrupted("Render phase termination requested")

    signal.signal(signal.SIGTERM, interrupt_phase)
    from alpaca_bot.autonomy_service import main as autonomy_main

    if args.phase == "bootstrap":
        raise RuntimeError("Render bootstrap requires an explicit owner command")
    if args.scheduled_for_utc is None:
        raise RuntimeError("Render phase schedule identity is missing")
    try:
        result = autonomy_main(
            [
                "--state-root",
                str(_STATE),
                "run-phase",
                "--phase",
                args.phase,
                "--scheduled-for-utc",
                args.scheduled_for_utc,
            ]
        )
    except _RenderPhaseInterrupted:
        write_render_shutdown_receipt(
            _STATE,
            phase=args.phase,
            source="isolated_launcher",
            orders_submitted=None,
        )
        return 143
    if render_shutdown_requested():
        write_render_shutdown_receipt(
            _STATE,
            phase=args.phase,
            source="isolated_launcher",
            orders_submitted=None,
        )
        return result if result != 0 else 143
    return result


if __name__ == "__main__":
    raise SystemExit(main())
