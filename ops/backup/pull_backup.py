"""Nightly owner-side backup of the paper bot's ledger, pulled from the Render worker to this PC.

    .venv/Scripts/python.exe ops/backup/pull_backup.py [--dest DIR] [--keep-daily 30] [--keep-monthly 12]
    .venv/Scripts/python.exe ops/backup/pull_backup.py --verify-only ARCHIVE      # the restore drill

The only remote command is a fixed, read-only Python snippet run over the owner's existing SSH access
(the same pattern as ops/render_dashboard/trader_daily_report.py). It snapshots the ledger with the
SQLite backup API into a temporary directory on the worker, packs it with the learning files, reports,
status file and logs, and streams the archive back framed with its length and sha256. Nothing on the
worker's state disk is written. The archive is verified here before it is stored and old copies pruned.

Credentials, account ids and file contents are never printed, logged or sent. The optional Slack alert
uses fixed sentences only.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
import zlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
TARGET = "srv-da7fcr2d0e5s73edq0p0@ssh.oregon.render.com"  # same SSH target as trader_daily_report.py
SSH_TIMEOUT_SECONDS = 600

MARKER = b"AAB4BACKUP1\n"
SCHEMA = "aab4-backup-v1"
TABLES = ("positions", "signals", "daily", "events", "kv")
SNAPSHOT_MEMBER = "trader/trader.sqlite3"
MANIFEST_MEMBER = "manifest.json"
LEARNING_CURRENT_MEMBER = "trader/learning/current.json"
MAX_EXTRACT_BYTES = 2 * 1024 ** 3
STALE_AFTER = timedelta(minutes=15)

ARCHIVE_RE = re.compile(r"^aab4-backup-\d{8}-\d{6}\.tar\.gz$")
WEBHOOK_RE = re.compile(r"^https://hooks\.slack\.com/services/[A-Za-z0-9/_-]+$")
WEBHOOK_KEY = "TRADER_SLACK_WEBHOOK_URL"
STAGES = ("connect", "snapshot", "verify", "store", "prune")
FAIL_TEXT = "Paper bot: nightly backup failed at the {stage} step."
STALE_TEXT = "Paper bot: backup pulled, but the worker's status file is stale."
ALERT_TEXTS = frozenset({FAIL_TEXT.format(stage=s) for s in STAGES} | {STALE_TEXT})
_REMOTE_STDERR_RE = re.compile(r"^backup: [A-Za-z ()]{1,80}$")  # the snippet's own fixed messages

# Runs on the worker (Python 3.12, stdlib only) as `python3 -B - [STATE_ROOT]`. Read-only on the state root.
REMOTE_SNAPSHOT = r'''
import hashlib, io, json, os, shutil, sqlite3, sys, tarfile, tempfile, time
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_ROOT = "/var/lib/aab4/private"
TABLES = ("positions", "signals", "daily", "events", "kv")


def regular(path):
    return os.path.isfile(path) and not os.path.islink(path)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def scrub(info):
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def main():
    root = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] else DEFAULT_ROOT)
    trader = os.path.join(root, "trader")
    ledger = os.path.join(trader, "trader.sqlite3")
    if not regular(ledger):
        sys.stderr.write("backup: ledger file not found\n")
        return 3
    work = tempfile.mkdtemp(prefix="aab4-backup-")
    try:
        stage = os.path.join(work, "stage")
        snap = os.path.join(stage, "trader", "trader.sqlite3")
        os.makedirs(os.path.dirname(snap))
        src = sqlite3.connect(Path(ledger).as_uri() + "?mode=ro", uri=True, timeout=30)
        try:
            dst = sqlite3.connect(snap)
            try:
                src.backup(dst)
                dst.execute("PRAGMA journal_mode=DELETE").fetchall()
                counts = {t: int(dst.execute("SELECT COUNT(*) FROM " + t).fetchone()[0]) for t in TABLES}
            finally:
                dst.close()
        finally:
            src.close()
        created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        names = ["trader/trader.sqlite3"]

        def take(path, arc):
            if not regular(path):
                return
            target = os.path.join(stage, *arc.split("/"))
            try:
                os.makedirs(os.path.dirname(target), exist_ok=True)
                shutil.copyfile(path, target)
            except OSError:
                try:
                    os.remove(target)
                except OSError:
                    pass
                return
            names.append(arc)

        for sub in ("learning", "reports"):
            base = os.path.join(trader, sub)
            if os.path.islink(base) or not os.path.isdir(base):
                continue
            for dirpath, dirnames, filenames in os.walk(base):
                dirnames[:] = sorted(d for d in dirnames if not os.path.islink(os.path.join(dirpath, d)))
                for name in sorted(filenames):
                    full = os.path.join(dirpath, name)
                    take(full, "trader/" + os.path.relpath(full, trader).replace(os.sep, "/"))
        take(os.path.join(trader, "status.json"), "trader/status.json")
        logs = os.path.join(trader, "logs")
        if os.path.isdir(logs) and not os.path.islink(logs):
            for name in sorted(os.listdir(logs)):
                if name.startswith("trader.log"):
                    take(os.path.join(logs, name), "trader/logs/" + name)
        take(os.path.join(root, "autonomy", "sites_relay_sequence_v2.json"), "autonomy/sites_relay_sequence_v2.json")

        status_updated = None
        try:
            with open(os.path.join(stage, "trader", "status.json"), encoding="utf-8") as fh:
                value = json.load(fh).get("updated_at")
            if isinstance(value, str):
                status_updated = value
        except (OSError, ValueError, AttributeError):
            pass

        manifest = {
            "schema": "aab4-backup-v1",
            "created_at_utc": created,
            "snapshot_sha256": sha256_file(snap),
            "row_counts": counts,
            "status_updated_at": status_updated,
            "members": [{"name": n, "size": os.path.getsize(os.path.join(stage, *n.split("/")))} for n in names],
        }
        archive = os.path.join(work, "backup.tar.gz")
        with tarfile.open(archive, "w:gz") as tar:
            data = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
            info = tarfile.TarInfo("manifest.json")
            info.size = len(data)
            info.mtime = int(time.time())
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(data))
            for name in names:
                tar.add(os.path.join(stage, *name.split("/")), arcname=name, recursive=False, filter=scrub)
        with open(archive, "rb") as fh:
            payload = fh.read()
        header = json.dumps({"length": len(payload), "sha256": hashlib.sha256(payload).hexdigest()})
        out = sys.stdout.buffer
        out.write(b"AAB4BACKUP1\n" + header.encode("ascii") + b"\n")
        out.write(payload)
        out.flush()
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


try:
    code = main()
except Exception as exc:
    sys.stderr.write("backup: snapshot failed (" + type(exc).__name__ + ")\n")
    code = 3
sys.exit(code)
'''

Runner = Callable[[list[str], bytes, float], tuple[int, bytes, bytes]]
Sender = Callable[[str, bytes], None]


class StageError(Exception):
    """A failure at one named stage. ``reason`` is fixed text written here, never provider output."""

    def __init__(self, stage: str, reason: str):
        assert stage in STAGES
        super().__init__(reason)
        self.stage = stage
        self.reason = reason


@dataclass(frozen=True)
class Stored:
    path: Path
    size: int


# ---------------------------------------------------------------- snapshot
def _subprocess_runner(cmd: list[str], stdin: bytes, timeout: float) -> tuple[int, bytes, bytes]:
    proc = subprocess.run(cmd, input=stdin, capture_output=True, timeout=timeout)
    return proc.returncode, proc.stdout, proc.stderr


def snapshot_command(state_root: str | None, local: bool) -> list[str]:
    if local:
        return [sys.executable, "-B", "-", *([state_root] if state_root else [])]
    remote = "python3 -B -" + (f" {shlex.quote(state_root)}" if state_root else "")
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", TARGET, remote]


def fetch_payload(runner: Runner, state_root: str | None, local: bool) -> tuple[bytes, str]:
    """Run the snapshot snippet and return (archive bytes, optional fixed note from the snippet)."""
    try:
        code, out, err = runner(snapshot_command(state_root, local), REMOTE_SNAPSHOT.encode("utf-8"),
                                SSH_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        raise StageError("connect", "the worker did not answer in time") from None
    except OSError:
        raise StageError("connect", "could not start ssh") from None
    except Exception:
        raise StageError("connect", "could not run the snapshot command") from None
    note = _fixed_remote_note(err)
    if code == 255 and not local:
        raise StageError("connect", "ssh could not connect to the worker (exit 255)")
    if code != 0:
        raise StageError("snapshot", f"the snapshot script exited with code {code}" + (f" ({note})" if note else ""))
    return parse_frame(out), note


def _fixed_remote_note(err: bytes) -> str:
    for line in reversed(err.decode("utf-8", "replace").splitlines()):
        if _REMOTE_STDERR_RE.fullmatch(line.strip()):
            return line.strip()
    return ""


def parse_frame(stdout: bytes) -> bytes:
    """Find the marker (any banner text before it is ignored) and return the checked payload."""
    start = stdout.find(MARKER)
    if start < 0:
        raise StageError("snapshot", "no backup payload in the worker's output")
    rest = stdout[start + len(MARKER):]
    line_end = rest.find(b"\n")
    if line_end < 0:
        raise StageError("snapshot", "the payload header is missing")
    try:
        header = json.loads(rest[:line_end].rstrip(b"\r").decode("ascii"))
        length = header["length"]
        digest = header["sha256"]
    except (ValueError, KeyError, TypeError, UnicodeDecodeError):
        raise StageError("snapshot", "the payload header is malformed") from None
    if (not isinstance(length, int) or isinstance(length, bool) or length < 0
            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise StageError("snapshot", "the payload header is malformed")
    body = rest[line_end + 1:]
    if len(body) < length:
        raise StageError("verify", f"the payload is truncated ({len(body)} of {length} bytes)")
    payload = body[:length]
    if hashlib.sha256(payload).hexdigest() != digest:
        raise StageError("verify", "the payload checksum does not match")
    return payload


# ------------------------------------------------------------------ verify
_DRIVE_RE = re.compile(r"^[A-Za-z]:")


def _member_parts(name: str) -> list[str]:
    clean = name[:-1] if name.endswith("/") else name
    if (not clean or clean.startswith(("/", "\\")) or _DRIVE_RE.match(clean)
            or any(ch in clean for ch in ("\\", ":", "\0"))):
        raise StageError("verify", "the archive contains an unsafe member name")
    parts = clean.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise StageError("verify", "the archive contains an unsafe member name")
    return parts


def safe_extract(tar: tarfile.TarFile, dest: Path) -> dict[str, int]:
    """Extract only plain files and directories under ``dest``; anything else rejects the archive."""
    members = tar.getmembers()
    seen: set[str] = set()
    total = 0
    for m in members:
        parts = _member_parts(m.name)
        if not (m.isreg() or m.isdir()):
            raise StageError("verify", "the archive contains a link or special file")
        key = "/".join(parts).casefold()
        if key in seen:
            raise StageError("verify", "the archive contains a duplicate member")
        seen.add(key)
        total += max(m.size, 0)
        if total > MAX_EXTRACT_BYTES:
            raise StageError("verify", "the archive is implausibly large")
    root = os.path.normcase(os.path.abspath(dest))
    files: dict[str, int] = {}
    dest.mkdir(parents=True, exist_ok=True)
    for m in members:
        parts = _member_parts(m.name)
        target = dest.joinpath(*parts)
        if os.path.commonpath([root, os.path.normcase(os.path.abspath(target))]) != root:
            raise StageError("verify", "the archive contains an unsafe member name")
        if m.isdir():
            target.mkdir(parents=True, exist_ok=True)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        src = tar.extractfile(m)
        if src is None:
            raise StageError("verify", "an archive member could not be read")
        with src, open(target, "wb") as out:
            shutil.copyfileobj(src, out)
        size = target.stat().st_size
        if size != m.size:
            raise StageError("verify", "an archive member is incomplete")
        files["/".join(parts)] = size
    return files


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def parse_utc(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    match = re.search(r"\.(\d+)", text)
    if match and len(match.group(1)) > 6:
        text = text[:match.start()] + "." + match.group(1)[:6] + text[match.end():]
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _check_manifest(manifest: Any) -> dict:
    if not isinstance(manifest, dict) or manifest.get("schema") != SCHEMA:
        raise StageError("verify", "the manifest schema is not " + SCHEMA)
    if parse_utc(manifest.get("created_at_utc")) is None:
        raise StageError("verify", "the manifest has no valid creation time")
    digest = manifest.get("snapshot_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise StageError("verify", "the manifest has no valid snapshot checksum")
    counts = manifest.get("row_counts")
    if not isinstance(counts, dict) or any(not isinstance(counts.get(t), int) for t in TABLES):
        raise StageError("verify", "the manifest row counts are incomplete")
    members = manifest.get("members")
    if (not isinstance(members, list)
            or any(not isinstance(m, dict) or not isinstance(m.get("name"), str)
                   or not isinstance(m.get("size"), int) for m in members)):
        raise StageError("verify", "the manifest member list is malformed")
    return manifest


def verify_archive(data: bytes, work: Path) -> dict:
    """Verify an archive's bytes, extracting into ``work``. Returns the checked manifest."""
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            files = safe_extract(tar, work)
    except StageError:
        raise
    except (tarfile.TarError, EOFError, OSError, zlib.error, ValueError):
        raise StageError("verify", "the archive does not open") from None
    if MANIFEST_MEMBER not in files:
        raise StageError("verify", "the archive has no manifest")
    try:
        manifest = json.loads((work / MANIFEST_MEMBER).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise StageError("verify", "the manifest is not valid JSON") from None
    manifest = _check_manifest(manifest)
    listed = {m["name"]: m["size"] for m in manifest["members"]}
    actual = {name: size for name, size in files.items() if name != MANIFEST_MEMBER}
    if listed != actual:
        raise StageError("verify", "the archive members do not match the manifest")
    snap = work.joinpath(*SNAPSHOT_MEMBER.split("/"))
    if SNAPSHOT_MEMBER not in files:
        raise StageError("verify", "the archive has no ledger snapshot")
    if _sha256_file(snap) != manifest["snapshot_sha256"]:
        raise StageError("verify", "the ledger snapshot checksum does not match")
    try:
        conn = sqlite3.connect(snap.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            check = [row[0] for row in conn.execute("PRAGMA integrity_check").fetchall()]
            counts = {t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]) for t in TABLES}
        finally:
            conn.close()
    except sqlite3.Error:
        raise StageError("verify", "the ledger snapshot is not a readable database") from None
    if check != ["ok"]:
        raise StageError("verify", "the ledger snapshot failed its integrity check")
    if any(counts[t] != manifest["row_counts"][t] for t in TABLES):
        raise StageError("verify", "the ledger row counts do not match the manifest")
    if LEARNING_CURRENT_MEMBER in files:
        try:
            json.loads(work.joinpath(*LEARNING_CURRENT_MEMBER.split("/")).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise StageError("verify", "learning/current.json is not valid JSON") from None
    return manifest


def is_stale(manifest: Mapping[str, Any], limit: timedelta = STALE_AFTER) -> bool:
    """True when the worker's status time is missing or more than ``limit`` older than the snapshot."""
    created = parse_utc(manifest.get("created_at_utc"))
    updated = parse_utc(manifest.get("status_updated_at"))
    if created is None or updated is None:
        return True
    return created - updated > limit


# ------------------------------------------------------------------- store
def _is_within(child: Path, parent: Path) -> bool:
    c = os.path.normcase(os.path.abspath(child))
    p = os.path.normcase(os.path.abspath(parent))
    try:
        return os.path.commonpath([c, p]) == p
    except ValueError:  # different drives
        return False


def resolve_destination(dest: str | None, environ: Mapping[str, str]) -> Path:
    if dest:
        path = Path(dest).expanduser()
    else:
        base = None
        for key in ("OneDrive", "OneDriveConsumer"):
            value = (environ.get(key) or "").strip()
            if value and Path(value).is_dir():
                base = Path(value)
                break
        if base is None:
            raise StageError("store", "no destination folder: the OneDrive (or OneDriveConsumer) environment "
                                      "variable is not set to an existing folder; pass --dest DIR")
        path = base / "AlpacaBotBackups"
    path = path.resolve()
    if _is_within(path, REPO):
        raise StageError("store", "the destination is inside the repository; choose a folder outside it")
    return path


def archive_name(manifest: Mapping[str, Any]) -> str:
    created = parse_utc(manifest.get("created_at_utc"))
    assert created is not None
    return created.strftime("aab4-backup-%Y%m%d-%H%M%S.tar.gz")


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.partial")
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        for attempt in range(4):  # a sync client may briefly hold the old file open
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                if attempt == 3:
                    raise
                time.sleep(1.0)
    finally:
        if tmp.exists():
            tmp.unlink()


def store(data: bytes, manifest: Mapping[str, Any], dest: Path) -> Stored:
    if _is_within(dest, REPO):
        raise StageError("store", "the destination is inside the repository; choose a folder outside it")
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / archive_name(manifest)
    _atomic_write(path, data)
    latest = {
        "archive": path.name,
        "size": len(data),
        "created_at_utc": manifest["created_at_utc"],
        "stored_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "row_counts": {t: manifest["row_counts"][t] for t in TABLES},
        "status_updated_at": manifest.get("status_updated_at"),
        "snapshot_sha256": manifest["snapshot_sha256"],
        "verified": True,
    }
    _atomic_write(dest / "latest.json", (json.dumps(latest, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return Stored(path, len(data))


# ------------------------------------------------------------------- prune
def plan_prune(names: Iterable[str], keep_daily: int, keep_monthly: int) -> tuple[list[str], list[str]]:
    """Return (keep, delete) among archive names. Names that do not match the pattern are ignored."""
    dated: list[tuple[datetime, str]] = []
    for name in names:
        if not ARCHIVE_RE.fullmatch(name):
            continue
        try:
            dated.append((datetime.strptime(name[12:27], "%Y%m%d-%H%M%S"), name))
        except ValueError:
            continue  # not a real date: never touched
    dated.sort(reverse=True)
    keep = {name for _, name in dated[:max(keep_daily, 0)]}
    if dated and keep_monthly > 0:
        year, month = dated[0][0].year, dated[0][0].month
        months: set[tuple[int, int]] = set()
        for _ in range(keep_monthly):
            months.add((year, month))
            year, month = (year, month - 1) if month > 1 else (year - 1, 12)
        earliest: dict[tuple[int, int], str] = {}
        for dt, name in dated:  # newest first, so the last assignment per month is its earliest archive
            if (dt.year, dt.month) in months:
                earliest[(dt.year, dt.month)] = name
        keep |= set(earliest.values())
    ordered = [name for _, name in dated]
    return [n for n in ordered if n in keep], [n for n in ordered if n not in keep]


def prune(dest: Path, keep_daily: int, keep_monthly: int) -> tuple[int, int]:
    with os.scandir(dest) as entries:
        names = [e.name for e in entries if e.is_file(follow_symlinks=False) and ARCHIVE_RE.fullmatch(e.name)]
    keep, delete = plan_prune(names, keep_daily, keep_monthly)
    for name in delete:
        assert ARCHIVE_RE.fullmatch(name)
        (dest / name).unlink()
    return len(keep), len(delete)


# ------------------------------------------------------------------- alert
def _read_env_key(path: Path, key: str) -> str | None:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        name, value = line.split("=", 1)
        if name.strip() == key:
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            return value
    return None


def webhook_url(environ: Mapping[str, str], env_file: Path) -> str | None:
    value = (environ.get(WEBHOOK_KEY) or "").strip() or (_read_env_key(env_file, WEBHOOK_KEY) or "").strip()
    return value if WEBHOOK_RE.fullmatch(value) else None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # refuse redirects: urllib then raises for the 3xx response


def _post_json(url: str, body: bytes) -> None:
    opener = urllib.request.build_opener(_NoRedirect)
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    with opener.open(request, timeout=8) as response:
        response.read(256)


def send_alert(text: str, environ: Mapping[str, str], env_file: Path, sender: Sender | None) -> None:
    if text not in ALERT_TEXTS:  # only the fixed sentences can ever be sent
        return
    url = webhook_url(environ, env_file)
    if url is None:
        return
    try:
        (sender or _post_json)(url, json.dumps({"text": text}).encode("utf-8"))
    except Exception:
        print("Note: the Slack alert could not be sent.")


# -------------------------------------------------------------------- main
def _size(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    value = n / 1024
    for unit in ("KB", "MB"):
        if value < 1024:
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} GB"


def _counts_text(counts: Mapping[str, int]) -> str:
    return " ".join(f"{t}={counts[t]}" for t in TABLES)


def _money(x: Any) -> str:
    return "n/a" if x is None else f"{'+' if x >= 0 else '-'}${abs(x):,.2f}"


def _dollars(x: Any) -> str:
    return "n/a" if x is None else f"${x:,.2f}"


def run_backup(args: argparse.Namespace, runner: Runner, sender: Sender | None,
               environ: Mapping[str, str], env_file: Path) -> int:
    stage = "store"
    try:
        dest = resolve_destination(args.dest, environ)
        stage = "connect"
        data, _note = fetch_payload(runner, args.state_root, args.local_snapshot)
        stage = "verify"
        with tempfile.TemporaryDirectory(prefix="aab4-verify-", ignore_cleanup_errors=True) as work:
            manifest = verify_archive(data, Path(work) / "x")
        stage = "store"
        stored = store(data, manifest, dest)
        stage = "prune"
        kept, deleted = prune(dest, args.keep_daily, args.keep_monthly)
    except StageError as exc:
        print(f"Backup FAILED at the {exc.stage} step: {exc.reason}.")
        send_alert(FAIL_TEXT.format(stage=exc.stage), environ, env_file, sender)
        return 1
    except Exception as exc:
        print(f"Backup FAILED at the {stage} step: unexpected {type(exc).__name__}.")
        send_alert(FAIL_TEXT.format(stage=stage), environ, env_file, sender)
        return 1
    print(f"Backup OK: {stored.path.name} ({_size(stored.size)}); rows {_counts_text(manifest['row_counts'])}; "
          f"archives kept {kept}, deleted {deleted}.")
    if is_stale(manifest):
        print(f"Warning: worker status is stale (status time {manifest.get('status_updated_at') or 'missing'}, "
              f"snapshot {manifest['created_at_utc']}).")
        send_alert(STALE_TEXT, environ, env_file, sender)
    return 0


def verify_only(path: Path) -> int:
    try:
        data = path.read_bytes()
    except OSError:
        print("Cannot read the archive file.")
        return 1
    with tempfile.TemporaryDirectory(prefix="aab4-drill-", ignore_cleanup_errors=True) as tmp:
        work = Path(tmp)
        try:
            manifest = verify_archive(data, work / "x")
        except StageError as exc:
            print(f"Archive FAILED verification: {exc.reason}.")
            return 1
        drill = work / "drill" / "trader.sqlite3"
        drill.parent.mkdir()
        shutil.copyfile((work / "x").joinpath(*SNAPSHOT_MEMBER.split("/")), drill)
        if str(REPO) not in sys.path:
            sys.path.insert(0, str(REPO))
        from trader.ledger import Ledger

        ledger = Ledger(drill)
        try:
            active = ledger.active_positions()
            daily = ledger.recent_daily(5)
        finally:
            ledger.close()
    print(f"Archive verified: {path.name}")
    print(f"  snapshot taken on the worker at {manifest['created_at_utc']}; integrity_check ok; checksums match")
    print(f"  rows: {_counts_text(manifest['row_counts'])}")
    print(f"  worker status time: {manifest.get('status_updated_at') or 'missing'}"
          + (" (STALE)" if is_stale(manifest) else " (fresh)"))
    print(f"The bot's own ledger code opened a copy: {len(active)} active position(s)")
    for p in active:
        print(f"  - {p.side} {p.qty:g} {p.symbol} ({p.strategy}), status {p.status}")
    print("Latest daily rows:")
    for row in daily:
        print(f"  {row['session_date']}  start {_dollars(row.get('start_equity'))}  "
              f"end {_dollars(row.get('end_equity'))}  P&L {_money(row.get('pnl'))}")
    if not daily:
        print("  none")
    return 0


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def _non_negative(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Pull, verify and store a backup of the paper bot's ledger.")
    parser.add_argument("--dest", help="destination folder (default: <OneDrive>\\AlpacaBotBackups)")
    parser.add_argument("--keep-daily", type=_positive, default=30, help="newest archives to keep (default 30)")
    parser.add_argument("--keep-monthly", type=_non_negative, default=12,
                        help="also keep the first archive of each of the last N months (default 12)")
    parser.add_argument("--verify-only", metavar="ARCHIVE", help="re-verify an existing archive (restore drill)")
    parser.add_argument("--state-root", help=argparse.SUPPRESS)
    parser.add_argument("--local-snapshot", action="store_true", help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None, *, runner: Runner | None = None, sender: Sender | None = None,
         environ: Mapping[str, str] | None = None, env_file: Path | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.verify_only:
        return verify_only(Path(args.verify_only))
    return run_backup(args, runner or _subprocess_runner, sender, os.environ if environ is None else environ,
                      env_file or REPO / ".env")


if __name__ == "__main__":
    sys.exit(main())
