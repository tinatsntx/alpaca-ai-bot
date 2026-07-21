from __future__ import annotations

from contextlib import redirect_stderr
import io
import unittest

from alpaca_bot.cli import build_parser


class SchedulerCliContractTests(unittest.TestCase):
    def test_scheduled_slot_is_required_for_idempotent_jobs(self) -> None:
        parser = build_parser()
        for command in ("nightly", "weekly"):
            with self.subTest(command=command), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    parser.parse_args([command])
                self.assertEqual(2, raised.exception.code)


if __name__ == "__main__":
    unittest.main()
