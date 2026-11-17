"""Offline tests for ops/backup/pull_backup.py. No SSH, no network: the snapshot snippet runs locally."""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import io
import json
import os
import sqlite3
import tarfile
import tempfile
import unittest
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from ops.backup import pull_backup as pb
from trader.ledger import Ledger

HOOK = "https://hooks.slack.com/services/TEST/B000/fake"
SESSION = date(2026, 11, 16)


def _utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def build_state_root(base: Path, *, status_age: timedelta = timedelta(minutes=1)) -> tuple[Path, Ledger]:
    """A fake worker state root with a real ledger (WAL mode) and the files the backup should take."""
    root = base / "root"
    trader = root / "trader"
    ledger = Ledger(trader / "trader.sqlite3")
    open_id = ledger.add_pending(symbol="AAPL", side="long", strategy="test_breakout", style="swing",
                                 planned_qty=10, entry_cid="t5-test-open", entry_limit=190.0, stop=180.0,
                                 target=210.0, session_date=SESSION, weight=1.0, signal={"symbol": "AAPL"})
    ledger.update(open_id, status="open", qty=10, entry_price=190.5, opened_at="2026-11-16T15:00:00Z")
    closed_id = ledger.add_pending(symbol="MSFT", side="short", strategy="test_fade", style="day",
                                   planned_qty=5, entry_cid="t5-test-closed", entry_limit=400.0, stop=410.0,
                                   target=380.0, session_date=SESSION, weight=1.0, signal={"symbol": "MSFT"})
    ledger.update(closed_id, status="closed", qty=5, entry_price=400.0, exit_price=395.0, pnl=25.0)
    ledger.record_signal(SESSION, {"strategy": "test_breakout", "symbol": "AAPL", "side": "long",
                                   "decision_ts": 1_700_000_000, "entry_ref": 190.0, "stop": 180.0},
                         "submitted", "ok")
    ledger.upsert_daily(date(2026, 11, 13), start_equity=100_000.0, end_equity=100_250.0, pnl=250.0)
    ledger.upsert_daily(SESSION, start_equity=100_250.0, end_equity=100_100.0, pnl=-150.0)
    ledger.event("info", "test", "hello")
    ledger.kv_set("test-key", {"a": 1})

    (trader / "learning" / "history").mkdir(parents=True)
    (trader / "learning" / "current.json").write_text(json.dumps({"as_of": "2026-11-16"}), encoding="utf-8")
    (trader / "learning" / "history" / "2026-11-16.json").write_text("{}", encoding="utf-8")
    (trader / "reports").mkdir()
    (trader / "reports" / "nightly-2026-11-16.md").write_text("# report\n", encoding="utf-8")
    (trader / "logs").mkdir()
    (trader / "logs" / "trader.log").write_text("2026-11-16 INFO started\n", encoding="utf-8")
    (trader / "logs" / "trader.log.1").write_text("older\n", encoding="utf-8")
    (trader / "logs" / "other.log").write_text("not ours\n", encoding="utf-8")
    (trader / "cache").mkdir()
    (trader / "cache" / "bars-SPY.csv").write_text("decoy\n", encoding="utf-8")
    (trader / "unrelated.txt").write_text("decoy\n", encoding="utf-8")
    created = datetime.now(timezone.utc)
    (trader / "status.json").write_text(json.dumps({"updated_at": _utc(created - status_age), "mode": "PAPER"}),
                                        encoding="utf-8")
    (root / "autonomy").mkdir()
    (root / "autonomy" / "sites_relay_sequence_v2.json").write_text('{"sequence": 3}', encoding="utf-8")
    (root / "autonomy" / "other.json").write_text("{}", encoding="utf-8")
    (root / "decoy-secret.txt").write_text("must-never-appear", encoding="utf-8")
    return root, ledger


EXPECTED_MEMBERS = {
    "trader/trader.sqlite3",
    "trader/learning/current.json",
    "trader/learning/history/2026-11-16.json",
    "trader/reports/nightly-2026-11-16.md",
    "trader/status.json",
    "trader/logs/trader.log",
    "trader/logs/trader.log.1",
    "autonomy/sites_relay_sequence_v2.json",
}
EXPECTED_COUNTS = {"positions": 2, "signals": 1, "daily": 2, "events": 1, "kv": 1}


class Recorder:
    """Wraps the real local runner and records stdout so tests can tamper with it."""

    def __init__(self) -> None:
        self.stdout = b""

    def __call__(self, cmd: list[str], stdin: bytes, timeout: float) -> tuple[int, bytes, bytes]:
        code, out, err = pb._subprocess_runner(cmd, stdin, timeout)
        self.stdout = out
        return code, out, err


def fixed(code: int, out: bytes, err: bytes = b""):
    def runner(cmd: list[str], stdin: bytes, timeout: float) -> tuple[int, bytes, bytes]:
        return code, out, err
    return runner


def frame(payload: bytes) -> bytes:
    header = json.dumps({"length": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}).encode()
    return pb.MARKER + header + b"\n" + payload


def tar_bytes(entries: list[tuple[tarfile.TarInfo, bytes | None]]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for info, data in entries:
            if data is not None:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
            else:
                tar.addfile(info)
    return buf.getvalue()


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.base = Path(self._tmp.name)
        self.root, self.ledger = build_state_root(self.base)
        self.dest = self.base / "dest"
        self.env_file = self.base / "no-such.env"
        self.sent: list[tuple[str, bytes]] = []

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def sender(self, url: str, body: bytes) -> None:
        self.sent.append((url, body))

    def snapshot(self) -> tuple[bytes, bytes]:
        rec = Recorder()
        payload, _ = pb.fetch_payload(rec, str(self.root), True)
        return payload, rec.stdout

    def run_main(self, argv: list[str], runner=None, environ: dict | None = None) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = pb.main(argv, runner=runner, sender=self.sender, environ=environ or {},
                           env_file=self.env_file)
        return code, out.getvalue()

    def texts(self) -> list[str]:
        return [json.loads(body)["text"] for _, body in self.sent]


class SnapshotTests(Base):
    def test_frame_manifest_and_members(self) -> None:
        before = {p.relative_to(self.root) for p in self.root.rglob("*")}
        payload, stdout = self.snapshot()
        self.assertTrue(stdout.startswith(pb.MARKER))
        header = json.loads(stdout[len(pb.MARKER):].split(b"\n", 1)[0])
        self.assertEqual(header["length"], len(payload))
        self.assertEqual(len(stdout), len(pb.MARKER) + len(json.dumps(header)) + 1 + len(payload))
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            manifest = pb.verify_archive(payload, Path(work))
            snap = Path(work) / "trader" / "trader.sqlite3"
            self.assertEqual(snap.read_bytes()[18:20], b"\x01\x01")  # self-contained, not WAL mode
        self.assertEqual(manifest["schema"], "aab4-backup-v1")
        self.assertEqual(manifest["row_counts"], EXPECTED_COUNTS)
        self.assertEqual({m["name"] for m in manifest["members"]}, EXPECTED_MEMBERS)
        with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as tar:
            names = set(tar.getnames())
        self.assertEqual(names, EXPECTED_MEMBERS | {"manifest.json"})
        self.assertFalse(any("cache" in n or "unrelated" in n or "decoy" in n or "other" in n for n in names))
        after = {p.relative_to(self.root) for p in self.root.rglob("*")}
        self.assertEqual({p for p in after - before if not p.name.endswith(("-wal", "-shm"))}, set())

    def test_snapshot_with_closed_ledger_and_missing_optional_files(self) -> None:
        self.ledger.close()
        for p in (self.root / "trader" / "reports").iterdir():
            p.unlink()
        (self.root / "trader" / "status.json").unlink()
        (self.root / "autonomy" / "sites_relay_sequence_v2.json").unlink()
        payload, _ = self.snapshot()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            manifest = pb.verify_archive(payload, Path(work))
        self.assertIsNone(manifest["status_updated_at"])
        self.assertNotIn("trader/status.json", {m["name"] for m in manifest["members"]})
        self.assertEqual(manifest["row_counts"], EXPECTED_COUNTS)
        self.ledger = Ledger(self.root / "trader" / "trader.sqlite3")  # for tearDown

    def test_missing_ledger_fails_at_snapshot_with_fixed_message(self) -> None:
        with self.assertRaises(pb.StageError) as ctx:
            pb.fetch_payload(pb._subprocess_runner, str(self.base / "nowhere"), True)
        self.assertEqual(ctx.exception.stage, "snapshot")
        self.assertIn("backup: ledger file not found", ctx.exception.reason)

    def test_wal_snapshot_is_consistent(self) -> None:
        db = self.root / "trader" / "trader.sqlite3"
        writer = sqlite3.connect(str(db), isolation_level=None)
        pending = sqlite3.connect(str(db), isolation_level=None)
        try:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            for i in range(3):
                writer.execute("INSERT INTO events (at, level, kind, message) VALUES (?, 'info', 'c', ?)",
                               ("2026-11-17T00:00:00Z", f"committed {i}"))
            self.assertGreater((db.parent / "trader.sqlite3-wal").stat().st_size, 0)
            pending.execute("BEGIN IMMEDIATE")
            for i in range(5):
                pending.execute("INSERT INTO events (at, level, kind, message) VALUES (?, 'info', 'u', ?)",
                                ("2026-11-17T00:00:00Z", f"uncommitted {i}"))
            pending.execute("INSERT INTO kv (key, value, updated_at) VALUES ('u', '1', 'x')")
            payload, _ = self.snapshot()
        finally:
            pending.execute("ROLLBACK")
            pending.close()
            writer.close()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            manifest = pb.verify_archive(payload, Path(work))
            conn = sqlite3.connect(str(Path(work) / "trader" / "trader.sqlite3"))
            try:
                kinds = sorted(r[0] for r in conn.execute("SELECT kind FROM events"))
            finally:
                conn.close()
        self.assertEqual(manifest["row_counts"]["events"], 4)
        self.assertEqual(manifest["row_counts"]["kv"], 1)
        self.assertEqual(kinds, ["c", "c", "c", "test"])


class FrameTests(Base):
    def setUp(self) -> None:
        super().setUp()
        self.payload, self.stdout = self.snapshot()

    def test_banner_before_marker_is_tolerated(self) -> None:
        noisy = b"Welcome to the worker\r\nlast login: never\n" + self.stdout
        self.assertEqual(pb.parse_frame(noisy), self.payload)

    def test_truncated_payload_fails_verify(self) -> None:
        with self.assertRaises(pb.StageError) as ctx:
            pb.parse_frame(self.stdout[:-100])
        self.assertEqual(ctx.exception.stage, "verify")

    def test_bit_flip_fails_verify(self) -> None:
        flipped = bytearray(self.stdout)
        flipped[-50] ^= 0x01
        with self.assertRaises(pb.StageError) as ctx:
            pb.parse_frame(bytes(flipped))
        self.assertEqual(ctx.exception.stage, "verify")

    def test_missing_marker_fails_snapshot(self) -> None:
        with self.assertRaises(pb.StageError) as ctx:
            pb.parse_frame(b"Welcome\n" + self.payload)
        self.assertEqual(ctx.exception.stage, "snapshot")

    def test_reframed_tampered_snapshot_fails_verify(self) -> None:
        with tarfile.open(fileobj=io.BytesIO(self.payload), mode="r:gz") as tar:
            entries = [(m, tar.extractfile(m).read()) for m in tar.getmembers()]  # type: ignore[union-attr]
        tampered = []
        for info, data in entries:
            if info.name == "trader/trader.sqlite3":
                data = data[:-1] + bytes([data[-1] ^ 0xFF])
            tampered.append((info, data))
        reframed = pb.parse_frame(frame(tar_bytes(tampered)))  # the transport frame is consistent ...
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            with self.assertRaisesRegex(pb.StageError, "snapshot checksum") as ctx:
                pb.verify_archive(reframed, Path(work))  # ... but the content is not
        self.assertEqual(ctx.exception.stage, "verify")

    def test_wrong_row_counts_fail_verify(self) -> None:
        with tarfile.open(fileobj=io.BytesIO(self.payload), mode="r:gz") as tar:
            entries = [(m, tar.extractfile(m).read()) for m in tar.getmembers()]  # type: ignore[union-attr]
        changed = []
        for info, data in entries:
            if info.name == "manifest.json":
                doc = json.loads(data)
                doc["row_counts"]["positions"] += 1
                data = json.dumps(doc).encode()
            changed.append((info, data))
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            with self.assertRaisesRegex(pb.StageError, "row counts"):
                pb.verify_archive(tar_bytes(changed), Path(work))

    def test_bad_current_json_fails_verify(self) -> None:
        (self.root / "trader" / "learning" / "current.json").write_text("{not json", encoding="utf-8")
        payload, _ = self.snapshot()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            with self.assertRaisesRegex(pb.StageError, "current.json"):
                pb.verify_archive(payload, Path(work))

    def test_not_an_archive_fails_verify(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            with self.assertRaises(pb.StageError) as ctx:
                pb.verify_archive(b"definitely not gzip", Path(work))
        self.assertEqual(ctx.exception.stage, "verify")


class UnsafeTarTests(unittest.TestCase):
    def _reject(self, info: tarfile.TarInfo, data: bytes | None = b"x") -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            work = Path(tmp) / "work"
            with self.assertRaises(pb.StageError) as ctx:
                pb.verify_archive(tar_bytes([(info, data)]), work)
            self.assertEqual(ctx.exception.stage, "verify")
            self.assertEqual([p.name for p in Path(tmp).iterdir() if p.name != "work"], [])
            self.assertEqual(list(work.rglob("*")) if work.exists() else [], [])

    def test_rejects_path_tricks(self) -> None:
        for name in ("../evil.txt", "/abs.txt", "C:/evil.txt", "a/../../evil.txt", "a\\..\\evil.txt",
                     "./a/../evil", "file.txt:stream", ""):
            with self.subTest(name=name):
                self._reject(tarfile.TarInfo(name))

    def test_rejects_links_and_special_files(self) -> None:
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.CHRTYPE, tarfile.BLKTYPE, tarfile.FIFOTYPE):
            with self.subTest(kind=kind):
                info = tarfile.TarInfo("trader/trader.sqlite3")
                info.type = kind
                info.linkname = "../../outside"
                self._reject(info, None)

    def test_rejects_duplicates(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            data = tar_bytes([(tarfile.TarInfo("a.txt"), b"1"), (tarfile.TarInfo("A.TXT"), b"2")])
            with self.assertRaisesRegex(pb.StageError, "duplicate"):
                pb.verify_archive(data, Path(tmp) / "work")


class StoreAndPruneTests(Base):
    def test_store_is_atomic_and_writes_latest(self) -> None:
        payload, _ = self.snapshot()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as work:
            manifest = pb.verify_archive(payload, Path(work))
        stored = pb.store(payload, manifest, self.dest)
        created = pb.parse_utc(manifest["created_at_utc"])
        assert created is not None
        self.assertEqual(stored.path.name, created.strftime("aab4-backup-%Y%m%d-%H%M%S.tar.gz"))
        self.assertEqual(stored.path.read_bytes(), payload)
        latest = json.loads((self.dest / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(latest["archive"], stored.path.name)
        self.assertEqual(latest["size"], len(payload))
        self.assertEqual(latest["row_counts"], EXPECTED_COUNTS)
        self.assertIs(latest["verified"], True)
        self.assertEqual(sorted(p.name for p in self.dest.iterdir()), sorted([stored.path.name, "latest.json"]))

    def test_plan_prune_daily_plus_monthly(self) -> None:
        start = datetime(2025, 6, 1, 22, 30, 5)
        names = [(start + timedelta(days=i)).strftime("aab4-backup-%Y%m%d-%H%M%S.tar.gz") for i in range(535)]
        keep, delete = pb.plan_prune(names, 30, 12)
        newest = sorted(names, reverse=True)[:30]
        months = [(2026, m) for m in range(11, 0, -1)] + [(2025, 12)]
        firsts = [min(n for n in names if n[12:18] == f"{y}{m:02d}") for y, m in months]
        self.assertEqual(set(keep), set(newest) | set(firsts))
        self.assertEqual(len(keep), 41)
        self.assertEqual(set(keep) | set(delete), set(names))
        self.assertFalse(set(keep) & set(delete))
        self.assertIn("aab4-backup-20251201-223005.tar.gz", keep)
        self.assertNotIn("aab4-backup-20251130-223005.tar.gz", keep)

    def test_prune_never_deletes_non_matching_files(self) -> None:
        self.dest.mkdir()
        protected = ["notes.txt", "latest.json", "aab4-backup-20200101-000000.tar.gz.partial",
                     "aab4-backup-20261399-000000.tar.gz", "aab4-backup-2026.tar.gz", "xaab4-backup-20200101-000000.tar.gz"]
        for name in protected:
            (self.dest / name).write_text("keep", encoding="utf-8")
        (self.dest / "aab4-backup-20190101-000000.tar.gz").mkdir()  # a directory with a matching name
        archives = [f"aab4-backup-202611{d:02d}-000000.tar.gz" for d in range(1, 11)] + [
            "aab4-backup-20200101-000000.tar.gz"]
        for name in archives:
            (self.dest / name).write_bytes(b"x")
        kept, deleted = pb.prune(self.dest, 3, 1)
        remaining = {p.name for p in self.dest.iterdir()}
        self.assertTrue(set(protected) <= remaining)
        self.assertIn("aab4-backup-20190101-000000.tar.gz", remaining)
        self.assertEqual(remaining & set(archives), {"aab4-backup-20261110-000000.tar.gz",
                                                     "aab4-backup-20261109-000000.tar.gz",
                                                     "aab4-backup-20261108-000000.tar.gz",
                                                     "aab4-backup-20261101-000000.tar.gz"})
        self.assertEqual((kept, deleted), (4, 7))

    def test_failed_verify_prunes_nothing(self) -> None:
        self.dest.mkdir()
        old = [f"aab4-backup-2024{m:02d}{d:02d}-010101.tar.gz" for m in range(1, 3) for d in range(1, 21)]
        for name in old:
            (self.dest / name).write_bytes(b"old")
        _, stdout = self.snapshot()
        flipped = bytearray(stdout)
        flipped[-10] ^= 0x01
        code, out = self.run_main(["--dest", str(self.dest), "--keep-daily", "1", "--keep-monthly", "0"],
                                  runner=fixed(0, bytes(flipped)))
        self.assertEqual(code, 1)
        self.assertIn("FAILED at the verify step", out)
        self.assertEqual(sorted(p.name for p in self.dest.iterdir()), sorted(old))


class DestinationTests(unittest.TestCase):
    def test_from_environment(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            self.assertEqual(pb.resolve_destination(None, {"OneDrive": tmp}),
                             (Path(tmp) / "AlpacaBotBackups").resolve())
            self.assertEqual(pb.resolve_destination(None, {"OneDriveConsumer": tmp}),
                             (Path(tmp) / "AlpacaBotBackups").resolve())
            self.assertEqual(pb.resolve_destination(None, {"OneDrive": str(Path(tmp) / "missing"),
                                                           "OneDriveConsumer": tmp}),
                             (Path(tmp) / "AlpacaBotBackups").resolve())
            self.assertEqual(pb.resolve_destination(str(Path(tmp) / "mine"), {}), (Path(tmp) / "mine").resolve())

    def test_unset_fails_clearly(self) -> None:
        with self.assertRaises(pb.StageError) as ctx:
            pb.resolve_destination(None, {})
        self.assertEqual(ctx.exception.stage, "store")
        self.assertIn("OneDrive", ctx.exception.reason)
        self.assertIn("--dest", ctx.exception.reason)

    def test_inside_repository_is_refused(self) -> None:
        with self.assertRaisesRegex(pb.StageError, "inside the repository"):
            pb.resolve_destination(str(pb.REPO / "backups"), {})
        self.assertFalse((pb.REPO / "backups").exists())

    def test_main_reports_unset_destination(self) -> None:
        out = io.StringIO()
        sent: list = []
        with contextlib.redirect_stdout(out):
            code = pb.main([], runner=fixed(0, b""), sender=lambda u, b: sent.append(b), environ={},
                           env_file=Path("no-such.env"))
        self.assertEqual(code, 1)
        self.assertIn("FAILED at the store step", out.getvalue())


class StalenessTests(Base):
    def test_rule(self) -> None:
        created = "2026-11-17T22:30:00Z"
        self.assertFalse(pb.is_stale({"created_at_utc": created, "status_updated_at": "2026-11-17T22:15:00Z"}))
        self.assertTrue(pb.is_stale({"created_at_utc": created, "status_updated_at": "2026-11-17T22:14:59Z"}))
        self.assertFalse(pb.is_stale({"created_at_utc": created,
                                      "status_updated_at": "2026-11-17T22:29:59.123456789Z"}))
        self.assertFalse(pb.is_stale({"created_at_utc": created, "status_updated_at": "2026-11-17T22:40:00Z"}))
        self.assertTrue(pb.is_stale({"created_at_utc": created, "status_updated_at": None}))
        self.assertTrue(pb.is_stale({"created_at_utc": created, "status_updated_at": "garbage"}))

    def test_stale_status_alerts_but_succeeds(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.base = Path(self._tmp.name)
        self.root, self.ledger = build_state_root(self.base, status_age=timedelta(minutes=20))
        dest = self.base / "dest"
        code, out = self.run_main(["--dest", str(dest), "--local-snapshot", "--state-root", str(self.root)],
                                  environ={pb.WEBHOOK_KEY: HOOK})
        self.assertEqual(code, 0)
        self.assertIn("worker status is stale", out)
        self.assertEqual(self.texts(), [pb.STALE_TEXT])


class AlertTests(Base):
    def test_success_end_to_end_sends_nothing(self) -> None:
        code, out = self.run_main(["--dest", str(self.dest), "--local-snapshot", "--state-root", str(self.root)],
                                  environ={pb.WEBHOOK_KEY: HOOK})
        self.assertEqual(code, 0, out)
        self.assertIn("Backup OK: aab4-backup-", out)
        self.assertIn("positions=2", out)
        self.assertIn("archives kept 1, deleted 0", out)
        self.assertEqual(self.sent, [])
        self.assertTrue((self.dest / "latest.json").exists())

    def test_failure_sentences_are_fixed_and_never_leak(self) -> None:
        leak = "LEAK-CHECK-must-never-appear"

        def raising(cmd, stdin, timeout):
            raise OSError(leak)

        cases = [
            (raising, "connect"),
            (fixed(255, b"", f"ssh: {leak}".encode()), "connect"),
            (fixed(3, b"", f"Traceback {leak}\nbackup: snapshot failed (KeyError)".encode()), "snapshot"),
            (fixed(0, f"{leak}\n".encode()), "snapshot"),
            (fixed(0, pb.MARKER + b'{"length": 10, "sha256": "' + b"0" * 64 + b'"}\n' + b"short"), "verify"),
        ]
        for runner, stage in cases:
            with self.subTest(stage=stage):
                self.sent.clear()
                code, out = self.run_main(["--dest", str(self.dest)], runner=runner,
                                          environ={pb.WEBHOOK_KEY: HOOK})
                self.assertEqual(code, 1)
                self.assertIn(f"FAILED at the {stage} step", out)
                self.assertNotIn(leak, out)
                self.assertEqual(len(self.sent), 1)
                url, body = self.sent[0]
                self.assertEqual(url, HOOK)
                self.assertEqual(json.loads(body), {"text": f"Paper bot: nightly backup failed at the {stage} step."})
                self.assertNotIn(leak.encode(), body)
                self.assertNotIn(HOOK, out)

    def test_malformed_urls_are_skipped(self) -> None:
        for url in ("http://hooks.slack.com/services/T/B/x", "https://hooks.slack.com.evil.test/services/T/B/x",
                    "https://example.test/services/T/B/x", "https://hooks.slack.com/services/T/B/x?y=1",
                    "https://hooks.slack.com/services/T/B /x", "https://user@hooks.slack.com/services/T/B/x",
"https://hooks.slack.com/other/T/B/x"):
            with self.subTest(url=url):
                self.sent.clear()
                code, _ = self.run_main(["--dest", str(self.dest)], runner=fixed(255, b""),
                                        environ={pb.WEBHOOK_KEY: url})
                self.assertEqual(code, 1)
                self.assertEqual(self.sent, [])

    def test_webhook_from_env_file(self) -> None:
        self.env_file = self.base / "fake.env"
        self.env_file.write_text(f"# comment\nOTHER=1\nexport {pb.WEBHOOK_KEY}=\"{HOOK}\"\n", encoding="utf-8")
        code, _ = self.run_main(["--dest", str(self.dest)], runner=fixed(255, b""))
        self.assertEqual(code, 1)
        self.assertEqual(self.texts(), [pb.FAIL_TEXT.format(stage="connect")])

    def test_sender_failure_is_quiet(self) -> None:
        def broken(url: str, body: bytes) -> None:
            raise RuntimeError(f"cannot reach {url}")

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            pb.send_alert(pb.STALE_TEXT, {pb.WEBHOOK_KEY: HOOK}, self.env_file, broken)
        self.assertIn("could not be sent", out.getvalue())
        self.assertNotIn(HOOK, out.getvalue())

    def test_only_fixed_texts_can_be_sent(self) -> None:
        pb.send_alert("Paper bot: anything else", {pb.WEBHOOK_KEY: HOOK}, self.env_file, self.sender)
        self.assertEqual(self.sent, [])

    def test_redirects_are_refused(self) -> None:
        handler = pb._NoRedirect()
        request = urllib.request.Request("https://example.test/start")
        self.assertIsNone(handler.redirect_request(request, io.BytesIO(), 302, "Found", http.client.HTTPMessage(),
                                                   "https://example.test/"))


class VerifyOnlyTests(Base):
    def test_restore_drill_prints_open_position_and_leaves_archive_untouched(self) -> None:
        payload, _ = self.snapshot()
        archive = self.base / "aab4-backup-20261117-223000.tar.gz"
        archive.write_bytes(payload)
        os.utime(archive, (1_700_000_000, 1_700_000_000))
        before = (hashlib.sha256(archive.read_bytes()).hexdigest(), archive.stat().st_mtime)
        code, out = self.run_main(["--verify-only", str(archive)])
        self.assertEqual(code, 0, out)
        self.assertIn("1 active position(s)", out)
        self.assertIn("long 10 AAPL (test_breakout), status open", out)
        self.assertNotIn("MSFT", out)
        self.assertIn("2026-11-16  start $100,250.00  end $100,100.00  P&L -$150.00", out)
        self.assertIn("positions=2 signals=1 daily=2 events=1 kv=1", out)
        self.assertEqual((hashlib.sha256(archive.read_bytes()).hexdigest(), archive.stat().st_mtime), before)
        self.assertEqual(sorted(p.name for p in self.base.iterdir()), sorted(["root", archive.name]))

    def test_restore_drill_rejects_bad_archive(self) -> None:
        archive = self.base / "bad.tar.gz"
        archive.write_bytes(b"not an archive")
        code, out = self.run_main(["--verify-only", str(archive)])
        self.assertEqual(code, 1)
        self.assertIn("FAILED verification", out)


if __name__ == "__main__":
    unittest.main()
