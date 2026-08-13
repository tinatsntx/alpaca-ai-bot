from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone

from alpaca_bot.brain_operator import BrainOperatorSync, seal_operator_document
from alpaca_bot.draft_approvals import (
    DraftApprovalBackend,
    DraftApprovalError,
    DraftValidationError,
    EXPECTED_AUTHORITY,
    list_queue,
    load_draft,
    resolve_draft,
)


UTC = timezone.utc
T0 = datetime(2026, 8, 5, 16, 0, tzinfo=UTC)

ROUTINE_DIFF = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1,1 +1,1 @@
-old
+new
"""


def _payload(**overrides: object) -> dict[str, object]:
    material: dict[str, object] = {
        "schema_version": "framework-change-draft-v1",
        "draft_id": "draft-20260805-beta",
        "created_at_utc": "2026-08-05T16:00:00Z",
        "summary": "Clarify the weekly review checklist",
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
        "authority": dict(EXPECTED_AUTHORITY),
    }
    material.update(overrides)
    return seal_operator_document(material)


def _stage(state_root: Path, payload: dict[str, object] | None = None) -> Path:
    raw = (json.dumps(payload or _payload(), sort_keys=True) + "\n").encode()
    directory = state_root / "brain" / "drafts"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{hashlib.sha256(raw).hexdigest()}.json"
    target.write_bytes(raw)
    return target


class _FakeProcess:
    def __init__(self, exit_code: int = 0, gate: threading.Event | None = None) -> None:
        self._exit_code = exit_code
        self._gate = gate
        self.stdout = io.BytesIO(b"draft applied\n")

    def wait(self) -> int:
        if self._gate is not None:
            self._gate.wait(timeout=10)
        return self._exit_code


def _backend(root: Path, state: Path, process: _FakeProcess) -> DraftApprovalBackend:
    calls: list[tuple] = []

    def starter(argv, **kwargs):
        calls.append((argv, kwargs))
        return process

    backend = DraftApprovalBackend(root, state, starter=starter, clock=lambda: T0)
    backend._test_calls = calls  # type: ignore[attr-defined]
    return backend


def _settled(backend: DraftApprovalBackend, job_id: str, timeout: float = 5.0) -> object:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = backend.get(job_id)
        # The terminal job record is written immediately before its immutable
        # receipt.  Wait for the watcher to clear the active marker so a
        # TemporaryDirectory cannot race the final receipt write on Windows.
        if (
            job is not None
            and job.state != "RUNNING"
            and getattr(backend, "_active_job_id", None) is None
        ):
            return job
        time.sleep(0.02)
    raise AssertionError("approval job did not settle")


class QueueTests(unittest.TestCase):
    def test_brain_operator_synced_draft_enters_the_approval_queue(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / "runtime"
            source = root / "draft.json"
            source.write_text(json.dumps(_payload(), sort_keys=True), encoding="utf-8")

            result = BrainOperatorSync(state).sync(drafts=(source,))

            draft_paths = result["draft_paths"]
            self.assertIsInstance(draft_paths, list)
            assert isinstance(draft_paths, list)
            draft = load_draft(Path(draft_paths[0]))
            self.assertEqual("draft-20260805-beta", draft.draft_id)
            entries = list_queue(state)
            self.assertEqual(1, len(entries))
            self.assertIsNone(entries[0].error)

    def test_readdressed_semantic_tamper_fails_embedded_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = _stage(state)
            tampered = json.loads(path.read_text(encoding="utf-8"))
            tampered["summary"] = "Tampered after sealing"
            path.unlink()
            tampered_path = _stage(state, tampered)

            with self.assertRaisesRegex(DraftValidationError, "integrity"):
                load_draft(tampered_path)

    def test_unsealed_legacy_draft_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            legacy = _payload()
            legacy.pop("created_at_utc")
            legacy.pop("integrity")
            path = _stage(state, legacy)

            with self.assertRaisesRegex(DraftValidationError, "schema"):
                load_draft(path)

    def test_shared_validation_matches_the_applier_contract(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = _stage(state)
            draft = load_draft(path)
            self.assertEqual("draft-20260805-beta", draft.draft_id)
            for bad in (
                _payload(authority={**EXPECTED_AUTHORITY, "auto_apply": True}),
                _payload(summary="two\nlines"),
                _payload(diff="not a diff"),
                _payload(extra_key=1),
            ):
                bad_path = _stage(state, bad)
                with self.assertRaises(DraftValidationError):
                    load_draft(bad_path)
                bad_path.unlink()

    def test_queue_lists_valid_and_invalid_entries(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            _stage(state)
            (state / "brain" / "drafts" / "garbage.json").write_text(
                "not json", encoding="utf-8"
            )
            entries = list_queue(state)
            self.assertEqual(2, len(entries))
            valid = [entry for entry in entries if entry.error is None]
            invalid = [entry for entry in entries if entry.error is not None]
            self.assertEqual(1, len(valid))
            self.assertEqual(1, len(invalid))
            self.assertEqual("ROUTINE", valid[0].verdict)
            self.assertEqual("SAFETY_CRITICAL", invalid[0].verdict)
            self.assertTrue(invalid[0].requires_reseal)

    def test_resolve_draft_by_id_prefix_and_failures(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = _stage(state)
            self.assertEqual(
                "draft-20260805-beta", resolve_draft(state, "draft-20260805-beta").draft_id
            )
            self.assertEqual(
                "draft-20260805-beta", resolve_draft(state, path.stem[:16]).draft_id
            )
            self.assertEqual(
                "draft-20260805-beta", resolve_draft(state, str(path)).draft_id
            )
            with self.assertRaises(DraftValidationError):
                resolve_draft(state, "no-such-draft")
            _stage(
                state,
                _payload(
                    draft_id="draft-20260805-beta",
                    summary="A different summary for the same id",
                ),
            )
            with self.assertRaises(DraftValidationError):
                resolve_draft(state, "draft-20260805-beta")


class BackendTests(unittest.TestCase):
    def test_successful_job_finalizes_with_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            state = Path(directory) / "runtime"
            root.mkdir()
            _stage(state)
            backend = _backend(root, state, _FakeProcess(exit_code=0))

            job = backend.start("draft-20260805-beta", "apply")
            self.assertEqual("RUNNING", job.state)
            settled = _settled(backend, job.job_id)

            self.assertEqual("PASSED", settled.state)
            self.assertEqual(0, settled.exit_code)
            argv = backend._test_calls[0][0]  # type: ignore[attr-defined]
            self.assertIn("tools", argv[1])
            self.assertIn("--non-interactive-confirm", argv)
            self.assertIn("apply", argv)
            receipts = list((state / "brain" / "approvals" / "receipts").glob("*.json"))
            self.assertEqual(1, len(receipts))
            receipt = json.loads(receipts[0].read_text(encoding="utf-8"))
            self.assertEqual(job.job_id, receipt["job"]["job_id"])
            self.assertEqual("TYPED_APPLY_WORD", receipt["authority"]["human_confirmation"])
            self.assertEqual(0, receipt["authority"]["orders_submitted"])
            self.assertTrue(backend.list_jobs())

    def test_refusals_never_spawn_the_applier(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            state = Path(directory) / "runtime"
            root.mkdir()
            _stage(state)
            backend = _backend(root, state, _FakeProcess())
            with self.assertRaises(DraftApprovalError):
                backend.start("draft-20260805-beta", "sure")
            with self.assertRaises(DraftApprovalError):
                backend.start("no-such-draft", "apply")
            self.assertEqual([], backend._test_calls)  # type: ignore[attr-defined]

    def test_one_active_job_at_a_time(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            state = Path(directory) / "runtime"
            root.mkdir()
            _stage(state)
            gate = threading.Event()
            backend = _backend(root, state, _FakeProcess(gate=gate))
            first = backend.start("draft-20260805-beta", "apply")
            with self.assertRaises(DraftApprovalError):
                backend.start("draft-20260805-beta", "apply")
            gate.set()
            self.assertEqual("PASSED", _settled(backend, first.job_id).state)

    def test_failed_and_refused_exit_codes_map_to_states(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            state = Path(directory) / "runtime"
            root.mkdir()
            _stage(state)
            backend = _backend(root, state, _FakeProcess(exit_code=2))
            job = backend.start("draft-20260805-beta", "apply")
            self.assertEqual("REFUSED", _settled(backend, job.job_id).state)

            backend2 = _backend(root, state, _FakeProcess(exit_code=1))
            job2 = backend2.start("draft-20260805-beta", "apply")
            self.assertEqual("FAILED", _settled(backend2, job2.job_id).state)

    def test_launch_failure_is_a_failed_job(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            state = Path(directory) / "runtime"
            root.mkdir()
            _stage(state)

            def starter(argv, **kwargs):
                raise OSError("no python")

            backend = DraftApprovalBackend(root, state, starter=starter, clock=lambda: T0)
            with self.assertRaises(DraftApprovalError):
                backend.start("draft-20260805-beta", "apply")
            jobs = backend.list_jobs()
            self.assertEqual(1, len(jobs))
            self.assertEqual("FAILED", jobs[0].state)

    def test_get_rejects_malformed_job_ids(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            backend = DraftApprovalBackend(Path(directory), Path(directory))
            self.assertIsNone(backend.get("../../etc/passwd"))
            self.assertIsNone(backend.get("z" * 16))
            self.assertIsNone(backend.get("0" * 16))


if __name__ == "__main__":
    unittest.main()
