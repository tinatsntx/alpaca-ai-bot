from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

from alpaca_bot.brain_operator import seal_operator_document
from tools.apply_draft import (
    APPLY_WORD,
    BatteryOutcome,
    ExecResult,
    _git_apply,
    _real_executor,
    load_draft,
    main,
)


UTC = timezone.utc
NOW = datetime(2026, 8, 5, 3, 0, tzinfo=UTC)

ROUTINE_DIFF = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1,1 +1,1 @@
-old
+new
"""

IGNORED_DIFF = """\
diff --git a/artifacts/baselines/new_evidence.json b/artifacts/baselines/new_evidence.json
new file mode 100644
index 0000000..2222222
--- /dev/null
+++ b/artifacts/baselines/new_evidence.json
@@ -0,0 +1,1 @@
+{}
"""

VALID_AUTHORITY = {
    "auto_apply": False,
    "auto_merge": False,
    "git_write_authority": "NONE",
    "runtime_source_authority": "NONE",
    "paper_order_authority": "NONE",
    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
}


def _same_path(left: Path, right: Path) -> bool:
    """Compare Windows paths by identity so 8.3 aliases do not fail tests."""
    try:
        return left.samefile(right)
    except OSError:
        return left == right


def _draft_payload(**overrides: object) -> dict[str, object]:
    material: dict[str, object] = {
        "schema_version": "framework-change-draft-v1",
        "draft_id": "draft-20260805-alpha",
        "created_at_utc": "2026-08-05T03:00:00Z",
        "summary": "Refresh the operations runbook wording",
        "diff": ROUTINE_DIFF,
        "tests_run_transcript": [
            {
                "command": "python -m unittest discover -s tests -v",
                "exit_code": 0,
                "output_sha256": hashlib.sha256(b"tests passed").hexdigest(),
                "output_tail": "tests passed",
            }
        ],
        "amendment_prep": {
            "proposed_revision": "r14",
            "predecessor_manifest_sha256": "1" * 64,
            "candidate_manifest_sha256": "2" * 64,
            "authority_changes_declared": True,
        },
        "authority": VALID_AUTHORITY,
    }
    material.update(overrides)
    return seal_operator_document(material)


def _stage_draft(state_root: Path, payload: dict[str, object] | None = None) -> Path:
    raw = (json.dumps(payload or _draft_payload(), sort_keys=True) + "\n").encode()
    directory = state_root / "brain" / "drafts"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{hashlib.sha256(raw).hexdigest()}.json"
    target.write_bytes(raw)
    return target


def _repo_root(path: Path) -> Path:
    (path / "alpaca_bot").mkdir(parents=True)
    (path / "tests").mkdir(parents=True)
    (path / "pyproject.toml").write_text("[project]\n", encoding="utf-8")
    return path


class _FakeExecutor:
    def __init__(
        self,
        *,
        dirty: bool = False,
        check_rc: int = 0,
        ignored: tuple[str, ...] = (),
        push_rc: int = 0,
    ) -> None:
        self.dirty = dirty
        self.check_rc = check_rc
        self.ignored = ignored
        self.push_rc = push_rc
        self.calls: list[tuple[tuple[str, ...], Path]] = []

    def __call__(self, argv, cwd, input_bytes):
        self.calls.append((tuple(argv), cwd))
        if argv[:2] == ("git", "status"):
            return ExecResult(0, b" M dirty.py\n" if self.dirty else b"", b"")
        if argv[:2] == ("git", "apply") and "--check" in argv:
            return ExecResult(self.check_rc, b"", b"patch does not apply" if self.check_rc else b"")
        if argv[:2] == ("git", "apply"):
            return ExecResult(0, b"", b"")
        if argv[:2] == ("git", "check-ignore"):
            return ExecResult(0, ("\n".join(self.ignored) + "\n").encode() if self.ignored else b"", b"")
        if argv[:2] in (("git", "add"), ("git", "commit"), ("git", "rev-parse")):
            return ExecResult(0, b"f" * 40 + b"\n", b"")
        if argv[:2] == ("git", "push"):
            return ExecResult(self.push_rc, b"", b"push refused" if self.push_rc else b"")
        raise AssertionError(f"unexpected command: {argv}")

    def ran(self, *prefix: str, cwd: Path | None = None) -> bool:
        return any(
            call_argv[: len(prefix)] == prefix
            and (cwd is None or _same_path(call_cwd, cwd))
            for call_argv, call_cwd in self.calls
        )


def _battery(status: str = "PASSED") -> tuple[list[tuple[Path, bool]], object]:
    calls: list[tuple[Path, bool]] = []

    def runner(root: Path, output_dir: Path, full: bool) -> BatteryOutcome:
        calls.append((root, full))
        return BatteryOutcome(status, "b" * 64, str(output_dir / "receipt.json"))

    return calls, runner


class DraftLoadingTests(unittest.TestCase):
    def test_loads_a_valid_draft(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = _stage_draft(Path(directory))
            draft = load_draft(path)
            self.assertEqual("draft-20260805-alpha", draft.draft_id)
            self.assertEqual(path.stem, draft.file_sha256)

    def test_refuses_every_contract_violation(self) -> None:
        bad_payloads = [
            {**_draft_payload(), "schema_version": "other"},
            {**_draft_payload(), "extra": 1},
            {k: v for k, v in _draft_payload().items() if k != "diff"},
            _draft_payload(draft_id="bad id!"),
            _draft_payload(summary="two\nlines"),
            _draft_payload(summary="see https://evil.example"),
            _draft_payload(diff="not a diff"),
            _draft_payload(tests_run_transcript=[]),
            _draft_payload(amendment_prep="nope"),
            _draft_payload(authority={**VALID_AUTHORITY, "auto_apply": True}),
            _draft_payload(authority={**VALID_AUTHORITY, "activation": "AUTO"}),
        ]
        with tempfile.TemporaryDirectory() as directory:
            for index, payload in enumerate(bad_payloads):
                path = _stage_draft(Path(directory), payload)
                with self.assertRaises(Exception, msg=f"payload {index}"):
                    load_draft(path)
                path.unlink()

    def test_refuses_filename_that_is_not_the_content_address(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = _stage_draft(Path(directory))
            renamed = path.with_name("0" * 64 + ".json")
            path.rename(renamed)
            with self.assertRaises(Exception):
                load_draft(renamed)


class ApplyFlowTests(unittest.TestCase):
    def _run(self, root: Path, state: Path, **kwargs: object) -> int:
        argv = [
            "--root",
            str(root),
            "--state-root",
            str(state),
            "--draft",
            "draft-20260805-alpha",
        ]
        argv.extend(str(arg) for arg in kwargs.pop("extra", ()))
        return main(
            argv,
            executor=kwargs.get("executor"),
            prompter=kwargs.get("prompter", lambda prompt: APPLY_WORD),
            battery_runner=kwargs.get("battery_runner"),
            clock=lambda: NOW,
        )

    def test_happy_path_commits_and_pushes_with_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state, _draft_payload(diff=IGNORED_DIFF))
            executor = _FakeExecutor(ignored=("artifacts/baselines/new_evidence.json",))
            battery_calls, runner = _battery("PASSED")

            code = self._run(
                root,
                state,
                executor=executor,
                battery_runner=runner,
            )
            self.assertEqual(0, code)
            # Scratch battery ran before the live battery, on different roots.
            self.assertEqual(2, len(battery_calls))
            self.assertFalse(_same_path(root, battery_calls[0][0]))
            self.assertTrue(_same_path(root, battery_calls[1][0]))
            # The ignored artifact path was force-added (the gitignore trap).
            self.assertTrue(
                executor.ran("git", "add", "-f", "--", "artifacts/baselines/new_evidence.json")
            )
            commit = [
                argv for argv, _ in executor.calls if argv[:2] == ("git", "commit")
            ]
            self.assertEqual(1, len(commit))
            self.assertIn("draft-20260805-alpha", commit[0][3])
            self.assertIn("human-approved", commit[0][3])
            self.assertIn("b" * 64, commit[0][3])
            self.assertTrue(executor.ran("git", "push", "origin", "main"))

            receipts = list((state / "brain" / "applied").glob("*.json"))
            self.assertEqual(1, len(receipts))
            receipt = json.loads(receipts[0].read_text(encoding="utf-8"))
            self.assertEqual("draft-20260805-alpha", receipt["draft_id"])
            self.assertTrue(receipt["committed"])
            self.assertEqual("f" * 40, receipt["commit_sha"])
            self.assertEqual(
                "explicit-human-via-tools/apply_draft.py", receipt["applied_by"]
            )

    def test_any_answer_but_the_exact_word_aborts_before_touching_the_tree(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor()
            _, runner = _battery("PASSED")
            code = self._run(
                root,
                state,
                executor=executor,
                battery_runner=runner,
                prompter=lambda prompt: "sure why not",
            )
            self.assertEqual(2, code)
            self.assertFalse(executor.ran("git", "apply", cwd=root))
            self.assertFalse(executor.ran("git", "commit"))
            self.assertFalse((state / "brain" / "applied").exists())

    def test_failed_scratch_battery_never_prompts_and_never_touches_the_tree(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor()
            prompts: list[str] = []
            _, runner = _battery("FAILED")
            code = self._run(
                root,
                state,
                executor=executor,
                battery_runner=runner,
                prompter=lambda prompt: prompts.append(prompt) or APPLY_WORD,
            )
            self.assertEqual(1, code)
            self.assertEqual([], prompts)
            self.assertFalse(executor.ran("git", "apply", cwd=root))
            self.assertFalse(executor.ran("git", "commit"))

    def test_failed_post_battery_reverses_the_patch_and_commits_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor()
            outcomes = iter(("PASSED", "FAILED"))
            calls: list[Path] = []

            def runner(run_root: Path, output_dir: Path, full: bool) -> BatteryOutcome:
                calls.append(run_root)
                return BatteryOutcome(next(outcomes), "c" * 64, None)

            code = self._run(root, state, executor=executor, battery_runner=runner)
            self.assertEqual(1, code)
            self.assertTrue(executor.ran("git", "apply", "-R", cwd=root))
            self.assertFalse(executor.ran("git", "commit"))

    def test_dirty_tree_refuses_before_any_work(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor(dirty=True)
            battery_calls, runner = _battery()
            code = self._run(root, state, executor=executor, battery_runner=runner)
            self.assertEqual(1, code)
            self.assertEqual([], battery_calls)
            self.assertFalse(executor.ran("git", "apply"))

    def test_patch_that_does_not_apply_cleanly_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor(check_rc=1)
            battery_calls, runner = _battery()
            code = self._run(root, state, executor=executor, battery_runner=runner)
            self.assertEqual(1, code)
            self.assertEqual([], battery_calls)

    def test_push_failure_is_reported(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor(push_rc=1)
            _, runner = _battery("PASSED")
            code = self._run(root, state, executor=executor, battery_runner=runner)
            self.assertEqual(1, code)

    def test_no_commit_mode_applies_without_committing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state)
            executor = _FakeExecutor()
            _, runner = _battery("PASSED")
            code = self._run(
                root,
                state,
                executor=executor,
                battery_runner=runner,
                extra=("--no-commit",),
            )
            self.assertEqual(0, code)
            self.assertFalse(executor.ran("git", "commit"))
            receipt = json.loads(
                next((state / "brain" / "applied").glob("*.json")).read_text(
                    encoding="utf-8"
                )
            )
            self.assertFalse(receipt["committed"])


class QueueSurfaceTests(unittest.TestCase):
    def test_list_empty_and_populated_queue(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            import io
            from contextlib import redirect_stdout

            buffer = io.StringIO()
            with redirect_stdout(buffer):
                self.assertEqual(0, main(["--root", str(root), "--state-root", str(state), "--list"]))
            self.assertIn("no pending framework drafts", buffer.getvalue())

            _stage_draft(state)
            (state / "brain" / "drafts" / "garbage.json").write_text(
                "not json", encoding="utf-8"
            )
            buffer = io.StringIO()
            with redirect_stdout(buffer):
                self.assertEqual(0, main(["--root", str(root), "--state-root", str(state), "--list"]))
            output = buffer.getvalue()
            self.assertIn("draft-20260805-alpha", output)
            self.assertIn("ROUTINE", output)
            self.assertIn("INVALID", output)

    def test_show_writes_an_escaped_digest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory) / "repo")
            state = Path(directory) / "runtime"
            _stage_draft(state, _draft_payload(summary="x <script>alert(1)</script>"))
            with mock.patch("os.startfile", create=True) as startfile:
                self.assertEqual(
                    0, main(["--root", str(root), "--state-root", str(state), "--show"])
                )
            digest = (state / "brain" / "draft_digest.html").read_text(encoding="utf-8")
            self.assertIn("&lt;script&gt;", digest)
            self.assertNotIn("<script>alert", digest)
            if startfile.called:
                startfile.assert_called_once()


class RealGitApplyTests(unittest.TestCase):
    def test_git_apply_round_trip_on_a_real_tree(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init"], cwd=root, check=True, capture_output=True)
            target = root / "docs"
            target.mkdir()
            (target / "OPERATIONS_RUNBOOK.md").write_text("old\n", encoding="utf-8")
            check = _git_apply(_real_executor, root, ROUTINE_DIFF, "--check")
            self.assertEqual(0, check.returncode, check.stderr.decode())
            applied = _git_apply(_real_executor, root, ROUTINE_DIFF)
            self.assertEqual(0, applied.returncode, applied.stderr.decode())
            self.assertEqual(
                "new\n", (target / "OPERATIONS_RUNBOOK.md").read_text(encoding="utf-8")
            )
            reverted = _git_apply(_real_executor, root, ROUTINE_DIFF, "-R")
            self.assertEqual(0, reverted.returncode, reverted.stderr.decode())
            self.assertEqual(
                "old\n", (target / "OPERATIONS_RUNBOOK.md").read_text(encoding="utf-8")
            )


if __name__ == "__main__":
    unittest.main()
