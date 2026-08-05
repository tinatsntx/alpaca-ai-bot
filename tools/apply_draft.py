#!/usr/bin/env python3
"""Human-gated applier for staged framework-change drafts.

This tool is the single explicit human action in the draft lifecycle.  A
draft produced by the external research operator is inert data; only this
tool, driven by a human at a terminal, can apply it.  The flow is:

1. Re-validate the archived draft contract (schema, integrity, authority).
2. Run the danger radar over the diff's touched paths.
3. Refuse to run while the working tree has uncommitted changes.
4. Apply the diff to a scratch copy of the repository and run the
   verification battery there using THIS checkout's pristine battery tool,
   so a draft can never be vetted by gates it weakened itself.
5. Present one screen - draft identity, radar verdict, patch stats, and
   the scratch battery receipt - and wait for the human to type exactly
   "apply".  Any other input aborts without touching the live tree.
6. Apply to the live tree, re-run the battery, and fail closed (reverse
   the patch) if the applied state does not pass.
7. Only then, unless --no-commit was given, commit and push to main with
   the draft identity and both battery receipts in the message, and write
   an immutable application receipt under runtime/brain/applied/.

The tool constructs no broker client, performs no network access of its
own beyond the explicitly human-approved `git push`, never executes draft
content, and never overwrites differing receipt content.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import html
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from alpaca_bot.draft_radar import SAFETY_CRITICAL, radar_report  # noqa: E402

DRAFT_SCHEMA = "framework-change-draft-v1"
RECEIPT_SCHEMA = "framework-draft-application-receipt-v1"
APPLY_WORD = "apply"
MAX_DRAFT_BYTES = 512 * 1024
MAX_SUMMARY_CHARS = 240

UTC = timezone.utc

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_EXPECTED_AUTHORITY = {
    "auto_apply": False,
    "auto_merge": False,
    "git_write_authority": "NONE",
    "runtime_source_authority": "NONE",
    "paper_order_authority": "NONE",
    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
}

_COPY_IGNORE = shutil.ignore_patterns(
    ".git", ".venv", "runtime", "logs", "__pycache__", ".ruff_cache", "node_modules"
)


class ApplyDraftError(RuntimeError):
    pass


@dataclass(frozen=True)
class ExecResult:
    returncode: int
    stdout: bytes
    stderr: bytes


@dataclass(frozen=True)
class BatteryOutcome:
    status: str
    receipt_sha256: str | None
    receipt_path: str | None


@dataclass(frozen=True)
class Draft:
    path: Path
    file_sha256: str
    draft_id: str
    summary: str
    diff: str


Executor = Callable[[tuple[str, ...], Path, bytes | None], ExecResult]
Prompter = Callable[[str], str]
BatteryRunner = Callable[[Path, Path, bool], BatteryOutcome]
Clock = Callable[[], datetime]


def _canonical(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def _real_executor(argv: tuple[str, ...], cwd: Path, input_bytes: bytes | None) -> ExecResult:
    completed = subprocess.run(
        list(argv),
        cwd=cwd,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=900,
        check=False,
    )
    return ExecResult(completed.returncode, completed.stdout, completed.stderr)


def _real_battery_runner(root: Path, output_dir: Path, full: bool) -> BatteryOutcome:
    pristine_tool = Path(__file__).resolve().with_name("verify_release.py")
    tool = pristine_tool if root != pristine_tool.parents[1] else root / "tools" / "verify_release.py"
    skip = ["coverage-gate", "repository-preflight", "git-diff-check"]
    if not full:
        skip.append("offline-test-runner")
    completed = subprocess.run(
        [
            sys.executable,
            str(tool),
            "--root",
            str(root),
            "--output-dir",
            str(output_dir),
            "--skip",
            ",".join(skip),
            "--json",
        ],
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    try:
        summary = json.loads(completed.stdout.decode("utf-8", errors="replace"))
    except ValueError:
        return BatteryOutcome("LAUNCH_ERROR", None, None)
    return BatteryOutcome(
        str(summary.get("overall_status")),
        (
            summary.get("content_sha256")
            if isinstance(summary.get("content_sha256"), str)
            else None
        ),
        summary.get("receipt_path") if isinstance(summary.get("receipt_path"), str) else None,
    )


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise ApplyDraftError("timestamps must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _validate_draft_document(payload: object, path: Path, file_sha256: str) -> Draft:
    if not isinstance(payload, dict):
        raise ApplyDraftError("draft document is not an object")
    expected_keys = {
        "schema_version",
        "draft_id",
        "summary",
        "diff",
        "tests_run_transcript",
        "amendment_prep",
        "authority",
    }
    if set(payload) != expected_keys:
        raise ApplyDraftError("draft schema is not exact")
    if payload["schema_version"] != DRAFT_SCHEMA:
        raise ApplyDraftError("draft schema_version is unsupported")
    draft_id = payload["draft_id"]
    if not isinstance(draft_id, str) or _IDENTIFIER_RE.fullmatch(draft_id) is None:
        raise ApplyDraftError("draft_id is invalid")
    summary = payload["summary"]
    if (
        not isinstance(summary, str)
        or not summary.strip()
        or len(summary) > MAX_SUMMARY_CHARS
        or "\n" in summary
        or "\r" in summary
        or "http://" in summary
        or "https://" in summary
    ):
        raise ApplyDraftError("draft summary is invalid")
    diff = payload["diff"]
    if not isinstance(diff, str) or not diff.strip():
        raise ApplyDraftError("draft diff is invalid")
    transcript = payload["tests_run_transcript"]
    if (
        not isinstance(transcript, list)
        or not transcript
        or len(transcript) > 16
        or any(
            not isinstance(row, dict) or not isinstance(row.get("command"), str)
            for row in transcript
        )
    ):
        raise ApplyDraftError("draft tests-run transcript is invalid")
    amendment_prep = payload["amendment_prep"]
    if not isinstance(amendment_prep, dict):
        raise ApplyDraftError("draft amendment preparation is invalid")
    if payload["authority"] != _EXPECTED_AUTHORITY:
        raise ApplyDraftError("draft authority block is not the exact human-gated contract")
    report = radar_report(diff)
    if report["parse_error"] is not None:
        raise ApplyDraftError(f"draft diff is unusable: {report['parse_error']}")
    return Draft(
        path=path,
        file_sha256=file_sha256,
        draft_id=draft_id,
        summary=summary.strip(),
        diff=diff,
    )


def load_draft(path: Path) -> Draft:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ApplyDraftError(f"draft is unreadable: {path}") from exc
    if not raw or len(raw) > MAX_DRAFT_BYTES:
        raise ApplyDraftError("draft size is invalid")
    file_sha256 = hashlib.sha256(raw).hexdigest()
    if _SHA256_RE.fullmatch(path.stem) is None or path.stem != file_sha256:
        raise ApplyDraftError("draft filename is not its content address")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ApplyDraftError("draft is not valid JSON") from exc
    return _validate_draft_document(payload, path, file_sha256)


def _drafts_directory(state_root: Path) -> Path:
    return state_root / "brain" / "drafts"


def _resolve_draft(state_root: Path, selector: str) -> Path:
    candidate = Path(selector)
    if candidate.is_file():
        return candidate
    directory = _drafts_directory(state_root)
    matches: list[Path] = []
    if directory.is_dir():
        for path in sorted(directory.glob("*.json")):
            if path.stem.startswith(selector):
                matches.append(path)
                continue
            try:
                if load_draft(path).draft_id == selector:
                    matches.append(path)
            except ApplyDraftError:
                continue
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise ApplyDraftError(f"no staged draft matches: {selector}")
    raise ApplyDraftError(f"selector is ambiguous: {selector}")


def _queue_rows(state_root: Path) -> list[dict[str, object]]:
    directory = _drafts_directory(state_root)
    rows: list[dict[str, object]] = []
    if not directory.is_dir():
        return rows
    for path in sorted(directory.glob("*.json")):
        try:
            draft = load_draft(path)
            report = radar_report(draft.diff)
            rows.append(
                {
                    "draft_id": draft.draft_id,
                    "file": path.name,
                    "verdict": report["verdict"],
                    "requires_reseal": report["requires_reseal"],
                    "file_count": report["file_count"],
                    "safety_critical_files": report["safety_critical_files"],
                    "summary": draft.summary,
                    "error": None,
                }
            )
        except ApplyDraftError as exc:
            rows.append(
                {
                    "draft_id": None,
                    "file": path.name,
                    "verdict": SAFETY_CRITICAL,
                    "requires_reseal": True,
                    "file_count": 0,
                    "safety_critical_files": [],
                    "summary": "",
                    "error": str(exc),
                }
            )
    return rows


def _print_queue(state_root: Path) -> None:
    rows = _queue_rows(state_root)
    if not rows:
        print("no pending framework drafts")
        return
    print(f"pending framework drafts: {len(rows)}")
    for row in rows:
        marker = "INVALID" if row["error"] else row["verdict"]
        reseal = " reseal" if row["requires_reseal"] else ""
        print(f"- {row['draft_id'] or row['file']} [{marker}{reseal}] {row['summary']}")


def _write_digest(state_root: Path, generated_at: datetime) -> Path:
    rows = _queue_rows(state_root)
    parts = [
        "<!doctype html><html><head><meta charset='utf-8'>",
        "<title>Pending framework drafts</title></head><body>",
        "<h1>Pending framework drafts</h1>",
        f"<p>generated {html.escape(_utc_text(generated_at))} &middot; "
        f"{len(rows)} staged &middot; read-only digest; apply only via "
        "<code>python tools\\apply_draft.py --draft &lt;id&gt;</code></p>",
    ]
    if not rows:
        parts.append("<p><strong>Queue is empty.</strong></p>")
    for row in rows:
        verdict = html.escape(str(row["verdict"]))
        parts.append(f"<h2>{html.escape(str(row['draft_id'] or row['file']))} [{verdict}]</h2>")
        if row["error"]:
            parts.append(f"<p>INVALID: {html.escape(str(row['error']))}</p>")
        else:
            parts.append(f"<p>{html.escape(str(row['summary']))}</p>")
            critical = row["safety_critical_files"]
            if critical:
                listing = "".join(f"<li>{html.escape(str(p))}</li>" for p in critical)
                parts.append(f"<p>SAFETY-CRITICAL paths:</p><ul>{listing}</ul>")
            else:
                parts.append("<p>routine paths only</p>")
            if row["requires_reseal"]:
                parts.append("<p><strong>touches sealed files; amendment reseal required</strong></p>")
    parts.append("</body></html>")
    target = _drafts_directory(state_root).parent / "draft_digest.html"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("\n".join(parts), encoding="utf-8")
    return target


def _require_clean_tree(executor: Executor, root: Path) -> None:
    result = executor(("git", "status", "--porcelain"), root, None)
    if result.returncode != 0:
        raise ApplyDraftError("git status failed; refusing to apply")
    if result.stdout.strip():
        raise ApplyDraftError(
            "working tree has uncommitted changes; commit or stash them first"
        )


def _git_apply(
    executor: Executor, cwd: Path, diff: str, *extra: str
) -> ExecResult:
    return executor(("git", "apply", *extra), cwd, diff.encode("utf-8"))


def _atomic_write(path: Path, content: bytes) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(content)
    os.replace(temporary, path)


def _write_application_receipt(
    state_root: Path,
    receipt: dict[str, object],
) -> Path:
    core = {key: value for key, value in receipt.items() if key != "content_sha256"}
    sealed = dict(receipt)
    sealed["content_sha256"] = hashlib.sha256(_canonical(core)).hexdigest()
    raw = _canonical(sealed)
    directory = state_root / "brain" / "applied"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{sealed['content_sha256']}.json"
    if target.exists() and target.read_bytes() != raw:
        raise ApplyDraftError("application receipt conflict at its content address")
    if not target.exists():
        _atomic_write(target, raw)
    return target


def _commit_and_push(
    executor: Executor,
    root: Path,
    draft: Draft,
    touched: tuple[str, ...],
    message: str,
) -> None:
    ignored = executor(("git", "check-ignore", "--stdin"), root, "\n".join(touched).encode())
    ignored_paths = {
        line.strip() for line in ignored.stdout.decode().splitlines() if line.strip()
    }
    for path in touched:
        if path in ignored_paths:
            add = executor(("git", "add", "-f", "--", path), root, None)
        else:
            add = executor(("git", "add", "--", path), root, None)
        if add.returncode != 0:
            raise ApplyDraftError(f"git add failed for {path}")
    commit = executor(("git", "commit", "-m", message), root, None)
    if commit.returncode != 0:
        raise ApplyDraftError(
            "git commit failed: " + commit.stderr.decode("utf-8", errors="replace")[-400:]
        )
    push = executor(("git", "push", "origin", "main"), root, None)
    if push.returncode != 0:
        raise ApplyDraftError(
            "draft committed locally but push failed: "
            + push.stderr.decode("utf-8", errors="replace")[-400:]
        )


def _apply_flow(
    args: argparse.Namespace,
    *,
    executor: Executor,
    prompter: Prompter,
    battery_runner: BatteryRunner,
    clock: Clock,
) -> int:
    root = args.root.resolve()
    state_root = args.state_root
    if not state_root.is_absolute():
        state_root = root / state_root
    draft_path = _resolve_draft(state_root, args.draft)
    draft = load_draft(draft_path)
    report = radar_report(draft.diff)
    touched = tuple(str(item["path"]) for item in report["files"])

    print(f"draft: {draft.draft_id}")
    print(f"summary: {draft.summary}")
    print(f"draft file: {draft_path.name} (sha256 verified)")
    print(f"radar verdict: {report['verdict']} ({report['file_count']} file(s))")
    for path in report["safety_critical_files"]:
        print(f"  SAFETY-CRITICAL: {path}")
    if report["requires_reseal"]:
        print("  touches sealed files; amendment reseal required:")
        for path in report["sealed_bound_files"]:
            print(f"  SEALED: {path}")

    _require_clean_tree(executor, root)

    with tempfile.TemporaryDirectory(prefix="aab4-draft-") as scratch_name:
        scratch = Path(scratch_name)
        shutil.copytree(root, scratch, ignore=_COPY_IGNORE, dirs_exist_ok=True)
        check = _git_apply(executor, scratch, draft.diff, "--check")
        if check.returncode != 0:
            raise ApplyDraftError(
                "draft does not apply cleanly: "
                + check.stderr.decode("utf-8", errors="replace")[-400:]
            )
        applied = _git_apply(executor, scratch, draft.diff)
        if applied.returncode != 0:
            raise ApplyDraftError(
                "scratch application failed: "
                + applied.stderr.decode("utf-8", errors="replace")[-400:]
            )
        print("scratch battery: running the verification battery on the patched copy...")
        scratch_outcome = battery_runner(scratch, scratch / "runtime" / "verification", args.full)
    print(f"scratch battery: {scratch_outcome.status} (receipt {scratch_outcome.receipt_sha256})")
    if scratch_outcome.status != "PASSED":
        raise ApplyDraftError(
            "scratch battery did not pass; the live tree was never touched"
        )

    answer = prompter(
        f"Type '{APPLY_WORD}' to apply draft {draft.draft_id} to the live tree: "
    )
    if answer != APPLY_WORD:
        print("aborted; the live tree was never touched")
        return 2

    live = _git_apply(executor, root, draft.diff)
    if live.returncode != 0:
        raise ApplyDraftError(
            "live application failed after a clean scratch run: "
            + live.stderr.decode("utf-8", errors="replace")[-400:]
        )
    print("post-apply battery: verifying the applied tree...")
    post_outcome = battery_runner(root, state_root / "verification", args.full)
    print(f"post-apply battery: {post_outcome.status} (receipt {post_outcome.receipt_sha256})")
    if post_outcome.status != "PASSED":
        reversed_patch = _git_apply(executor, root, draft.diff, "-R")
        if reversed_patch.returncode != 0:
            raise ApplyDraftError(
                "post-apply battery FAILED and the patch could not be reversed; "
                "the tree is in the patched state and needs manual inspection"
            )
        raise ApplyDraftError(
            "post-apply battery FAILED; the patch was reversed and nothing was committed"
        )

    commit_sha: str | None = None
    if not args.no_commit:
        message = (
            f"Apply framework draft {draft.draft_id} (human-approved)\n\n"
            f"radar verdict: {report['verdict']}\n"
            f"safety-critical files: {', '.join(report['safety_critical_files']) or 'none'}\n"
            f"sealed files (reseal required): {', '.join(report['sealed_bound_files']) or 'none'}\n"
            f"scratch battery receipt: {scratch_outcome.receipt_sha256}\n"
            f"post-apply battery receipt: {post_outcome.receipt_sha256}\n"
            f"draft archive: runtime/brain/drafts/{draft_path.name}"
        )
        _commit_and_push(executor, root, draft, touched, message)
        head = executor(("git", "rev-parse", "HEAD"), root, None)
        if head.returncode == 0:
            commit_sha = head.stdout.decode().strip() or None

    receipt_path = _write_application_receipt(
        state_root,
        {
            "schema_version": RECEIPT_SCHEMA,
            "draft_id": draft.draft_id,
            "draft_file_sha256": draft.file_sha256,
            "radar": report,
            "scratch_battery_receipt": scratch_outcome.receipt_sha256,
            "post_apply_battery_receipt": post_outcome.receipt_sha256,
            "commit_sha": commit_sha,
            "committed": not args.no_commit,
            "applied_at_utc": _utc_text(clock()),
            "applied_by": "explicit-human-via-tools/apply_draft.py",
        },
    )
    print(f"application receipt: {receipt_path}")
    print("draft applied" + (" and pushed to origin/main" if not args.no_commit else ""))
    return 0


def main(
    argv: list[str] | None = None,
    *,
    executor: Executor | None = None,
    prompter: Prompter | None = None,
    battery_runner: BatteryRunner | None = None,
    clock: Clock | None = None,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--draft", default=None, help="draft id, filename prefix, or path")
    parser.add_argument("--list", action="store_true", help="list pending drafts and exit")
    parser.add_argument(
        "--show",
        action="store_true",
        help="write the pending-drafts HTML digest and open it",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="include the offline network-guarded suite in each battery",
    )
    parser.add_argument(
        "--no-commit",
        action="store_true",
        help="apply to the working tree without committing or pushing",
    )
    args = parser.parse_args(argv)

    root = args.root.resolve()
    if (
        not (root / "alpaca_bot").is_dir()
        or not (root / "tests").is_dir()
        or not (root / "pyproject.toml").is_file()
    ):
        print("root does not look like the repository checkout", file=sys.stderr)
        return 2
    state_root = args.state_root if args.state_root.is_absolute() else root / args.state_root
    now = clock if clock is not None else (lambda: datetime.now(UTC))

    if args.list:
        _print_queue(state_root)
        return 0
    if args.show:
        digest = _write_digest(state_root, now())
        print(f"digest: {digest}")
        if sys.platform == "win32":
            os.startfile(digest)  # noqa: S606 - human-requested local file view
        return 0
    if not args.draft:
        parser.print_help()
        return 2

    execute = _real_executor if executor is None else executor
    ask = (lambda prompt: input(prompt)) if prompter is None else prompter
    battery = _real_battery_runner if battery_runner is None else battery_runner
    try:
        return _apply_flow(
            args,
            executor=execute,
            prompter=ask,
            battery_runner=battery,
            clock=now,
        )
    except ApplyDraftError as exc:
        print(f"APPLY_DRAFT_REFUSED {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
