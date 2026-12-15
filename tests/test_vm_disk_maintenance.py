"""Tests for scripts/vm-disk-maintenance.sh fail-closed WAL & scratch cleanup."""
from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MAINT_SCRIPT = REPO_ROOT / "scripts" / "vm-disk-maintenance.sh"
IST = timezone(timedelta(hours=5, minutes=30))
DATR_APPLICATION_ID = 0x44415452


def _ist_ns(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, 0, tzinfo=IST).timestamp()) * 1_000_000_000


def _make_fake_rclone(bin_dir: Path, remote_dir: Path) -> Path:
    script = bin_dir / "rclone"
    script.write_text(
        f"""#!{sys.executable}
import pathlib, shutil, sys

remote_root = pathlib.Path({str(remote_dir)!r})
args = sys.argv[1:]
if not args:
    sys.exit(2)
cmd = args[0]
if cmd == "listremotes":
    print("gdrive:")
    sys.exit(0)
if cmd == "lsf":
    for p in sorted(remote_root.iterdir()):
        if p.is_file():
            print(p.name)
    sys.exit(0)
if cmd == "copyto":
    src = pathlib.Path(args[1])
    dst_spec = args[2]
    rel = dst_spec.split(":", 1)[1]
    if rel.startswith("ai-daytrader-archive/"):
        rel = rel[len("ai-daytrader-archive/"):]
    dst = remote_root / rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    sys.exit(0)
sys.exit(2)
""",
        encoding="utf-8",
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return script


def _create_wal_session(
    wal_root: Path,
    session_id: str,
    *,
    dates: list[tuple[int, int, int]],
    closed: bool = True,
    stop_requested: bool = True,
    reconcile_clean: bool = True,
    positions: list | None = None,
    active_orders: list | None = None,
    application_id: int = DATR_APPLICATION_ID,
    keep_uncheckpointed_wal: bool = False,
    last_seq_override: int | None = None,
) -> Path:
    sdir = wal_root / session_id
    sdir.mkdir(parents=True, exist_ok=True)
    db_path = sdir / f"journal-{session_id}.sqlite"
    spec_path = sdir / f"spec-{session_id}.json"
    lock_path = sdir / f"journal-{session_id}.lock"
    start_ns = _ist_ns(*dates[0], 9, 15)
    spec_obj = {
        "version": 1,
        "session_id": session_id,
        "start_ns": start_ns,
        "allow_multi_day_nrml": True,
    }
    spec_path.write_text(json.dumps(spec_obj), encoding="utf-8")
    lock_path.touch()

    con = sqlite3.connect(str(db_path))
    con.execute("PRAGMA journal_mode=WAL")
    con.execute(f"PRAGMA application_id={application_id}")
    con.execute("PRAGMA user_version=1")
    if keep_uncheckpointed_wal:
        con.execute("PRAGMA wal_autocheckpoint=0")
    con.execute(
        "CREATE TABLE run(id INTEGER PRIMARY KEY CHECK(id=1), spec_json TEXT NOT NULL, "
        "spec_hash TEXT NOT NULL, last_seq INTEGER NOT NULL, last_hash TEXT NOT NULL)"
    )
    con.execute(
        "CREATE TABLE inputs(seq INTEGER PRIMARY KEY, input_id TEXT NOT NULL UNIQUE, "
        "observed_ns INTEGER NOT NULL, payload_json TEXT NOT NULL, receipt_json TEXT NOT NULL, "
        "previous_hash TEXT NOT NULL, row_hash TEXT NOT NULL)"
    )
    seq = 0
    for idx, d in enumerate(dates):
        seq += 1
        obs_ns = _ist_ns(*d, 15, 30 if idx == len(dates) - 1 else 10)
        is_last = idx == len(dates) - 1
        receipt = {
            "seq": seq,
            "input_id": f"inp-{seq}",
            "observed_ns": obs_ns,
            "disposition": "APPLIED",
            "report": {"fills_total": 0, "net_pnl_inr": 0.0, "reconcile_clean": reconcile_clean},
            "positions": (positions or []) if is_last else [],
            "active_orders": (active_orders or []) if is_last else [],
            "stop_requested": stop_requested if is_last else False,
            "closed": closed if is_last else False,
        }
        con.execute(
            "INSERT INTO inputs VALUES (?, ?, ?, ?, ?, ?, ?)",
            (seq, f"inp-{seq}", obs_ns, "{}", json.dumps(receipt), f"prev-{seq}", f"hash-{seq}"),
        )
    recorded_last_seq = seq if last_seq_override is None else last_seq_override
    con.execute(
        "INSERT INTO run VALUES (1, ?, ?, ?, ?)",
        (json.dumps(spec_obj), "spec-hash-abc", recorded_last_seq, f"hash-{recorded_last_seq}"),
    )
    con.commit()
    if keep_uncheckpointed_wal:
        # Leave an open reader while closing writer so genuine SQLite -wal/-shm frames remain on disk.
        reader = sqlite3.connect(str(db_path))
        reader.execute("SELECT COUNT(*) FROM inputs").fetchone()
        con.close()
        reader.close()
    else:
        con.close()
    return db_path


def _add_remote_triplet(remote_dir: Path, day: str, *, include_manifest: bool = True) -> None:
    (remote_dir / f"date={day}.tar").write_bytes(b"tar")
    (remote_dir / f"date={day}.tar.sha256").write_text("0" * 64 + f"  date={day}.tar\n", encoding="utf-8")
    if include_manifest:
        (remote_dir / f"date={day}.manifest.sha256").write_text("0" * 64 + f"  date={day}/a.gz\n", encoding="utf-8")


class VmDiskMaintenanceTests(unittest.TestCase):
    def _base_env(self, tmp: Path, fake_rclone: Path) -> dict[str, str]:
        env = os.environ.copy()
        env.update(
            {
                "DAYTRADER_REPO_ROOT": str(tmp),
                "DAYTRADER_ARCHIVE_ROOT": str(tmp / "data" / "archive"),
                "DAYTRADER_LIVE_PAPER_WAL_ROOT": str(tmp / "data" / "wal" / "live-paper"),
                "DAYTRADER_RUNTIME_ROOT": str(tmp / "data" / "runtime"),
                "DAYTRADER_AUDITS_ROOT": str(tmp / "data" / "research" / "post-session-audits"),
                "DAYTRADER_RCLONE_REMOTE": "gdrive:ai-daytrader-archive",
                "DAYTRADER_RCLONE_BIN": str(fake_rclone),
                "DAYTRADER_PYTHON_BIN": sys.executable,
                "DAYTRADER_RCLONE_RETRY_DELAYS": "0",
            }
        )
        return env

    def test_bash_syntax(self) -> None:
        proc = subprocess.run(["bash", "-n", str(MAINT_SCRIPT)], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_prunes_verified_closed_wal_and_guards_unclosed_unflat_dirty_and_partial_drive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            remote = tmp / "remote"
            remote.mkdir()
            rclone = _make_fake_rclone(tmp, remote)
            wal_root = tmp / "data" / "wal" / "live-paper"
            (tmp / "data" / "runtime").mkdir(parents=True)

            db_closed = _create_wal_session(
                wal_root, "live-paper-v5-2026-12-03", dates=[(2026, 12, 3)], keep_uncheckpointed_wal=True
            )
            db_partial_drive = _create_wal_session(wal_root, "live-paper-v5-2026-12-04", dates=[(2026, 12, 4)])
            db_unclosed = _create_wal_session(
                wal_root, "live-paper-v5-2026-12-05", dates=[(2026, 12, 5)], closed=False, stop_requested=False
            )
            db_unflat = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-06",
                dates=[(2026, 12, 6)],
                positions=[{"instrument_id": "OPT1", "net_qty": 65}],
            )
            db_active_orders = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-07",
                dates=[(2026, 12, 7)],
                active_orders=[{"order_id": "O1"}],
            )
            db_dirty_reconcile = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-08",
                dates=[(2026, 12, 8)],
                reconcile_clean=False,
            )
            db_bad_app_id = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-09",
                dates=[(2026, 12, 9)],
                application_id=0,
            )
            db_seq_mismatch = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-10",
                dates=[(2026, 12, 10), (2026, 12, 11)],
                last_seq_override=1,
            )

            _add_remote_triplet(remote, "2026-12-03")
            # Partial triplet (missing .manifest.sha256) must NOT count as backed up
            _add_remote_triplet(remote, "2026-12-04", include_manifest=False)
            for day in ("2026-12-05", "2026-12-06", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"):
                _add_remote_triplet(remote, day)

            proc = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)

            # Only 2026-12-03 pruned
            self.assertFalse(db_closed.exists())
            self.assertFalse((db_closed.parent / f"{db_closed.name}-wal").exists())
            self.assertFalse((db_closed.parent / "journal-live-paper-v5-2026-12-03.lock").exists())
            self.assertTrue((db_closed.parent / "spec-live-paper-v5-2026-12-03.json").is_file())
            receipt_file = db_closed.parent / "wal-pruned-receipt.json"
            self.assertTrue(receipt_file.is_file())
            receipt = json.loads(receipt_file.read_text(encoding="utf-8"))
            self.assertEqual(receipt["last_seq"], 1)
            self.assertEqual(receipt["last_hash"], "hash-1")
            self.assertEqual(receipt["spec_hash"], "spec-hash-abc")
            self.assertEqual(receipt["observed_dates_ist"], ["2026-12-03"])
            self.assertTrue(receipt["final_receipt"]["closed"])

            for kept in (
                db_partial_drive,
                db_unclosed,
                db_unflat,
                db_active_orders,
                db_dirty_reconcile,
                db_bad_app_id,
                db_seq_mismatch,
            ):
                self.assertTrue(kept.is_file(), f"Expected {kept.name} to remain intact")

            self.assertIn("remote_archive_missing(2026-12-04)", proc.stdout)
            self.assertIn("unexpected_application_id", proc.stdout)
            self.assertIn("seq_head_mismatch", proc.stdout)

    def test_multiday_carry_checks_intermediate_dates_on_drive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            remote = tmp / "remote"
            remote.mkdir()
            rclone = _make_fake_rclone(tmp, remote)
            wal_root = tmp / "data" / "wal" / "live-paper"
            (tmp / "data" / "runtime").mkdir(parents=True)

            db_3day = _create_wal_session(
                wal_root,
                "live-paper-v5-2026-12-07",
                dates=[(2026, 12, 7), (2026, 12, 8), (2026, 12, 9)],
            )
            # Only boundary dates exist on Drive — intermediate 2026-12-08 is missing!
            _add_remote_triplet(remote, "2026-12-07")
            _add_remote_triplet(remote, "2026-12-09")

            proc = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(db_3day.is_file())
            self.assertIn("remote_archive_missing(2026-12-08)", proc.stdout)

            # Once intermediate date is also backed up, pruning succeeds cleanly.
            _add_remote_triplet(remote, "2026-12-08")
            proc2 = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertFalse(db_3day.exists())
            receipt = json.loads((db_3day.parent / "wal-pruned-receipt.json").read_text(encoding="utf-8"))
            self.assertEqual(receipt["observed_dates_ist"], ["2026-12-07", "2026-12-08", "2026-12-09"])

    def test_active_carry_corrupt_carry_and_symlinks_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            remote = tmp / "remote"
            remote.mkdir()
            rclone = _make_fake_rclone(tmp, remote)
            wal_root = tmp / "data" / "wal" / "live-paper"
            runtime_root = tmp / "data" / "runtime"
            runtime_root.mkdir(parents=True)

            db_carried = _create_wal_session(
                wal_root, "live-paper-v5-2026-12-07", dates=[(2026, 12, 7), (2026, 12, 8)]
            )
            db_other = _create_wal_session(wal_root, "live-paper-v5-2026-12-03", dates=[(2026, 12, 3)])
            for day in ("2026-12-03", "2026-12-07", "2026-12-08"):
                _add_remote_triplet(remote, day)

            # Symlinked live-paper.lock must fail closed (never skip locking)
            decoy = tmp / "decoy.lock"
            decoy.touch()
            lp_lock = runtime_root / "live-paper.lock"
            lp_lock.symlink_to(decoy)
            proc_sym = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_sym.returncode, 0, proc_sym.stderr)
            self.assertIn("SKIP_WAL_PRUNE reason=live_paper_lock_held_or_unsafe", proc_sym.stdout)
            self.assertTrue(db_other.is_file())
            lp_lock.unlink()

            # Corrupt active-nrml-carry.json must refuse ALL WAL pruning
            carry_file = wal_root / "active-nrml-carry.json"
            carry_file.write_text("{corrupt", encoding="utf-8")
            proc = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("SKIP_WAL_PRUNE reason=corrupt_active_carry", proc.stdout)
            self.assertTrue(db_carried.is_file())
            self.assertTrue(db_other.is_file())

            # Valid active-nrml-carry.json protects carried session while pruning unrelated closed one
            carry_file.write_text(
                json.dumps({"session_id": "live-paper-v5-2026-12-07", "db_path": str(db_carried)}),
                encoding="utf-8",
            )
            proc2 = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                env=self._base_env(tmp, rclone),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertTrue(db_carried.is_file())
            self.assertFalse(db_other.exists())

    def test_held_live_paper_lock_and_held_journal_lock_block_pruning(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            remote = tmp / "remote"
            remote.mkdir()
            rclone = _make_fake_rclone(tmp, remote)
            wal_root = tmp / "data" / "wal" / "live-paper"
            runtime_root = tmp / "data" / "runtime"
            runtime_root.mkdir(parents=True)

            db1 = _create_wal_session(wal_root, "live-paper-v5-2026-12-03", dates=[(2026, 12, 3)])
            db2 = _create_wal_session(wal_root, "live-paper-v5-2026-12-04", dates=[(2026, 12, 4)])
            _add_remote_triplet(remote, "2026-12-03")
            _add_remote_triplet(remote, "2026-12-04")

            # Held live-paper.lock skips everything
            lock_file = runtime_root / "live-paper.lock"
            with lock_file.open("a+") as fh:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                proc = subprocess.run(
                    ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                    env=self._base_env(tmp, rclone),
                    capture_output=True,
                    text=True,
                    check=False,
                )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("SKIP_WAL_PRUNE reason=live_paper_lock_held_or_unsafe", proc.stdout)
            self.assertTrue(db1.is_file())
            self.assertTrue(db2.is_file())

            # Held per-journal lock protects only db1 while allowing db2 to prune
            jlock1 = db1.parent / "journal-live-paper-v5-2026-12-03.lock"
            with jlock1.open("r+") as jfh:
                fcntl.flock(jfh.fileno(), fcntl.LOCK_EX)
                proc2 = subprocess.run(
                    ["bash", str(MAINT_SCRIPT), "--prune-closed-wal"],
                    env=self._base_env(tmp, rclone),
                    capture_output=True,
                    text=True,
                    check=False,
                )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertTrue(db1.is_file())
            self.assertFalse(db2.exists())

    def test_upload_live_paper_status_and_scratch_and_generation_guards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            remote = tmp / "remote"
            remote.mkdir()
            rclone = _make_fake_rclone(tmp, remote)
            runtime_root = tmp / "data" / "runtime"
            audits_root = tmp / "data" / "research" / "post-session-audits"
            gens_root = audits_root / "generations"
            orphan_root = tmp / "data" / "archive" / ".orphaned-tmp"
            runtime_root.mkdir(parents=True)
            gens_root.mkdir(parents=True)
            orphan_root.mkdir(parents=True)

            lp_status = runtime_root / "live-paper-status.json"
            lp_status.write_text(json.dumps({"state": "stopped", "closed": True}), encoding="utf-8")

            stale_dir = audits_root / ".audit-run-2026-11-30-old"
            stale_dir.mkdir()
            stale_file = stale_dir / "huge.bin"
            stale_file.write_bytes(b"x" * 1024)
            old_ts = time.time() - 100_000
            os.utime(stale_file, (old_ts, old_ts))
            os.utime(stale_dir, (old_ts, old_ts))

            fresh_dir = audits_root / ".audit-run-2026-12-04-new"
            fresh_dir.mkdir()
            (fresh_dir / "active.tmp").write_bytes(b"y")

            for idx in range(1, 5):
                g = gens_root / f"2026-12-0{idx}-gen"
                g.mkdir()
                (g / "audit.json").write_text("{}", encoding="utf-8")
            # Corrupt audit-*.json must fail closed on generation pruning
            corrupt_audit = audits_root / "audit-2026-12-01.json"
            corrupt_audit.write_text("{bad", encoding="utf-8")

            # Held .audit-publish.lock must skip ALL scratch pruning
            env = self._base_env(tmp, rclone)
            env["DAYTRADER_KEEP_AUDIT_GENERATIONS"] = "2"
            pub_lock = audits_root / ".audit-publish.lock"
            with pub_lock.open("a+") as pfh:
                fcntl.flock(pfh.fileno(), fcntl.LOCK_EX)
                proc_locked = subprocess.run(
                    ["bash", str(MAINT_SCRIPT), "--prune-stale-scratch"],
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
            self.assertEqual(proc_locked.returncode, 0, proc_locked.stderr)
            self.assertIn("SKIP_SCRATCH_PRUNE reason=audit_publish_lock_held_or_unsafe", proc_locked.stdout)
            self.assertTrue(stale_dir.is_dir())

            # Unlocked with corrupt audit JSON: stale scratch pruned, generations skipped fail-closed
            proc_corrupt = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--prune-stale-scratch"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_corrupt.returncode, 0, proc_corrupt.stderr)
            self.assertIn("SKIP_GEN_PRUNE reason=corrupt_or_symlink_top_level_audit_json", proc_corrupt.stdout)
            self.assertFalse(stale_dir.exists())
            self.assertTrue(fresh_dir.is_dir())
            self.assertTrue((gens_root / "2026-12-02-gen").is_dir())

            # Fix audit JSON + add stale orphan tmp -> upload status + prune gen-2 + prune orphan tmp
            corrupt_audit.write_text(json.dumps({"generation_id": "2026-12-01-gen"}), encoding="utf-8")
            old_orphan = orphan_root / "2026-11-20"
            old_orphan.mkdir()
            os.utime(old_orphan, (time.time() - 800_000, time.time() - 800_000))

            proc = subprocess.run(
                ["bash", str(MAINT_SCRIPT), "--upload-live-paper-status", "--prune-stale-scratch"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
            uploaded = remote / "audits" / "cloud-live-paper-status.json"
            self.assertTrue(uploaded.is_file())
            self.assertTrue(json.loads(uploaded.read_text(encoding="utf-8"))["closed"])
            self.assertTrue((gens_root / "2026-12-01-gen").is_dir())
            self.assertFalse((gens_root / "2026-12-02-gen").exists())
            self.assertTrue((gens_root / "2026-12-03-gen").is_dir())
            self.assertTrue((gens_root / "2026-12-04-gen").is_dir())
            self.assertFalse(old_orphan.exists())


if __name__ == "__main__":
    unittest.main()
