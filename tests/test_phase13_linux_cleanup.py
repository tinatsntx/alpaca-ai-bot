from __future__ import annotations

from datetime import UTC, datetime
import json
import os
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile
import threading
import time
from typing import cast
import unittest
from unittest.mock import patch

from alpaca_bot import render_worker as worker
from alpaca_bot import render_scanner_state as scanner_state


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_PROCESS_TREE_PROGRAM = r"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

record = Path(sys.argv[1])
mode = sys.argv[2]
descendant_program = "import time; time.sleep(120)"
descendant_arguments = [sys.executable, "-c", descendant_program]
if mode == "ignore-term":
    descendant_ready = record.with_suffix(".descendant-ready")
    descendant_program = (
        "import signal\n"
        "from pathlib import Path\n"
        "import sys\n"
        "import time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "Path(sys.argv[1]).write_text('ready', encoding='utf-8')\n"
        "time.sleep(120)\n"
    )
    descendant_arguments = [
        sys.executable,
        "-c",
        descendant_program,
        str(descendant_ready),
    ]
descendant = subprocess.Popen(
    descendant_arguments,
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)
if mode == "ignore-term":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    ready_deadline = time.monotonic() + 5
    while not descendant_ready.is_file() and time.monotonic() < ready_deadline:
        time.sleep(0.01)
    if not descendant_ready.is_file():
        raise RuntimeError("descendant did not install its signal handler")
record.write_text(
    json.dumps(
        {
            "leader_pid": os.getpid(),
            "leader_pgid": os.getpgrp(),
            "descendant_pid": descendant.pid,
            "descendant_pgid": os.getpgid(descendant.pid),
        },
        sort_keys=True,
    ),
    encoding="utf-8",
)
if mode == "leader-exits":
    os._exit(0)
time.sleep(120)
"""


@unittest.skipUnless(
    os.name == "posix" and hasattr(os, "killpg"),
    "requires a real POSIX process-group boundary",
)
class Phase13LinuxProcessGroupCleanupTests(unittest.TestCase):
    """Prove scanner descendants are gone before the shared lane is released."""

    def _run_tree(
        self,
        root: Path,
        *,
        mode: str,
        maximum_seconds: int,
    ) -> tuple[worker.PhaseProcess, int, dict[str, int], float]:
        record = root / f"{mode}.json"
        process = worker.PhaseProcess()
        item = worker.ScheduledPhase("scanner", datetime.now(UTC))
        started = time.monotonic()
        with patch.object(worker, "RENDER_REPOSITORY_ROOT", REPOSITORY_ROOT):
            result = process._run_child(
                item,
                threading.Event(),
                arguments=[sys.executable, "-c", _PROCESS_TREE_PROGRAM, str(record), mode],
                maximum_seconds=maximum_seconds,
            )
        elapsed = time.monotonic() - started
        self.assertTrue(record.is_file(), "process tree did not publish its identity")
        identity = json.loads(record.read_text(encoding="utf-8"))
        self.assertIsInstance(identity, dict)
        return process, result, identity, elapsed

    def assert_real_process_group(self, identity: dict[str, int]) -> None:
        leader = identity["leader_pid"]
        descendant = identity["descendant_pid"]
        group = identity["leader_pgid"]
        self.assertNotEqual(leader, descendant)
        self.assertEqual(leader, group)
        self.assertEqual(group, identity["descendant_pgid"])

    def assert_group_gone(self, process_group: int) -> None:
        with self.assertRaises(ProcessLookupError):
            getattr(os, "killpg")(process_group, 0)

    def force_group_cleanup(self, process_group: int) -> None:
        try:
            getattr(os, "killpg")(process_group, getattr(signal, "SIGKILL"))
        except ProcessLookupError:
            return
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                getattr(os, "killpg")(process_group, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)
        self.assert_group_gone(process_group)

    def test_hung_scanner_and_descendant_terminate_before_bounded_deadline(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory(prefix="phase13-linux-hung-") as directory:
            process, result, identity, elapsed = self._run_tree(
                Path(directory), mode="hung", maximum_seconds=1
            )

        self.assert_real_process_group(identity)
        self.assertEqual(124, result)
        self.assertLess(elapsed, 8.0)
        self.assert_group_gone(identity["leader_pgid"])
        self.assertIsNone(process.active_phase)

    def test_exited_leader_cannot_leave_a_live_descendant_group(self) -> None:
        with tempfile.TemporaryDirectory(prefix="phase13-linux-orphan-") as directory:
            process, result, identity, elapsed = self._run_tree(
                Path(directory), mode="leader-exits", maximum_seconds=5
            )

        self.assert_real_process_group(identity)
        self.assertEqual(0, result)
        self.assertLess(elapsed, 5.0)
        self.assert_group_gone(identity["leader_pgid"])
        self.assertIsNone(process.active_phase)

    def test_sigterm_ignoring_group_escalates_to_sigkill_after_real_grace(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory(prefix="phase13-linux-sigkill-") as directory:
            root = Path(directory)
            record = root / "ignore-term.json"
            process = worker.PhaseProcess()
            item = worker.ScheduledPhase("scanner", datetime.now(UTC))
            identity: dict[str, int] = {}
            try:
                started = time.monotonic()
                with patch.object(worker, "RENDER_REPOSITORY_ROOT", REPOSITORY_ROOT):
                    result = process._run_child(
                        item,
                        threading.Event(),
                        arguments=[
                            sys.executable,
                            "-c",
                            _PROCESS_TREE_PROGRAM,
                            str(record),
                            "ignore-term",
                        ],
                        maximum_seconds=1,
                    )
                elapsed = time.monotonic() - started
                identity = json.loads(record.read_text(encoding="utf-8"))
                self.assert_real_process_group(identity)
                self.assertEqual(124, result)
                self.assertGreaterEqual(elapsed, 20.0)
                self.assertLess(elapsed, 30.0)
                self.assert_group_gone(identity["leader_pgid"])
                self.assertIsNone(process.active_phase)
            finally:
                process_group = identity.get("leader_pgid")
                if process_group is None and process._process is not None:
                    process_group = process._process.pid
                if process_group is not None:
                    self.force_group_cleanup(process_group)

    def test_real_group_cleanup_is_durable_and_restart_recoverable(self) -> None:
        with tempfile.TemporaryDirectory(prefix="phase13-linux-ledger-") as directory:
            root = Path(directory)
            database = root / "render_schedule.sqlite3"
            record = root / "durable-group.json"
            item = worker.ScheduledPhase("scanner", datetime.now(UTC))
            ledger = worker.ScheduleLedger(database)
            self.assertTrue(ledger.claim(item, now=datetime.now(UTC)))
            process = worker.PhaseProcess()
            process.scanner_ledger = ledger
            process_group: int | None = None
            try:
                with patch.object(worker, "RENDER_REPOSITORY_ROOT", REPOSITORY_ROOT):
                    result = process._run_child(
                        item,
                        threading.Event(),
                        arguments=[
                            sys.executable,
                            "-c",
                            _PROCESS_TREE_PROGRAM,
                            str(record),
                            "hung",
                        ],
                        maximum_seconds=1,
                    )
                self.assertEqual(124, result)
                self.assertIsInstance(process.scanner_group, dict)
                group = process.scanner_group
                assert group is not None
                self.assertEqual(
                    {"boot_id", "pid_namespace", "pgid", "start_ticks"}, set(group)
                )
                self.assertIs(type(group["pid_namespace"]), int)
                self.assertIs(type(group["pgid"]), int)
                self.assertTrue(str(group["start_ticks"]).isdigit())
                process_group = cast(int, group["pgid"])
                self.assert_group_gone(process_group)

                scheduled = item.scheduled_for_utc.astimezone(UTC).isoformat()
                cleaned = scanner_state._latest(database, scheduled)
                self.assertEqual("GROUP_CLEANED", cleaned["status"])
                self.assertEqual(group, cleaned["group"])
                self.assertTrue(scanner_state.recovery_proven(database, scheduled))

                recovered = ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True,
                    now=datetime.now(UTC),
                )
                self.assertEqual(
                    "INTERRUPTED_PHASE_CLAIMS_RECOVERED", recovered["status"]
                )
                latest = scanner_state._latest(database, scheduled)
                self.assertEqual("INTERRUPTED_CLEANED", latest["status"])
                self.assertEqual(
                    "SCANNER_INTERRUPTED_BEFORE_CAPTURE", latest["reason_code"]
                )
                with sqlite3.connect(database) as connection:
                    statuses = [
                        json.loads(row[0])["status"]
                        for row in connection.execute(
                            "SELECT receipt_json FROM render_scanner_receipts_v1 "
                            "ORDER BY sequence"
                        )
                    ]
                self.assertEqual(
                    [
                        "GROUP_START_INTENT",
                        "GROUP_STARTED",
                        "GROUP_CLEANED",
                        "RESTART_CLEANUP_PROVEN",
                        "INTERRUPTED_CLEANED",
                    ],
                    statuses,
                )
            finally:
                if process_group is None and process._process is not None:
                    process_group = process._process.pid
                if process_group is not None:
                    self.force_group_cleanup(process_group)

    def test_unproven_cleanup_blocks_any_second_process_launch(self) -> None:
        with tempfile.TemporaryDirectory(prefix="phase13-linux-blocked-") as directory:
            root = Path(directory)
            record = root / "leader-exits.json"
            second_record = root / "second-launch.json"
            process = worker.PhaseProcess()
            item = worker.ScheduledPhase("scanner", datetime.now(UTC))
            try:
                with (
                    patch.object(worker, "RENDER_REPOSITORY_ROOT", REPOSITORY_ROOT),
                    patch.object(
                        worker.os,
                        "killpg",
                        side_effect=PermissionError("test cleanup proof denied"),
                    ),
                    self.assertRaisesRegex(
                        worker.RenderProcessCleanupError,
                        "group termination unavailable",
                    ),
                ):
                    process._run_child(
                        item,
                        threading.Event(),
                        arguments=[
                            sys.executable,
                            "-c",
                            _PROCESS_TREE_PROGRAM,
                            str(record),
                            "leader-exits",
                        ],
                        maximum_seconds=5,
                    )

                identity = json.loads(record.read_text(encoding="utf-8"))
                self.assert_real_process_group(identity)
                self.assertEqual("scanner", process.active_phase)
                with self.assertRaisesRegex(
                    worker.RenderProcessCleanupError,
                    "cleanup remains unproven",
                ):
                    process._run_child(
                        item,
                        threading.Event(),
                        arguments=[
                            sys.executable,
                            "-c",
                            f"from pathlib import Path; Path({str(second_record)!r}).touch()",
                        ],
                        maximum_seconds=1,
                    )
                self.assertFalse(second_record.exists())
            finally:
                if record.is_file():
                    identity = json.loads(record.read_text(encoding="utf-8"))
                    self.force_group_cleanup(identity["leader_pgid"])


if __name__ == "__main__":
    unittest.main()
