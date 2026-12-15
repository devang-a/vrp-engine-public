"""End-to-end tests for scripts/archive-gdrive.sh, scripts/vm-post-close.sh, and sync-cloud-archive.sh."""
from __future__ import annotations

import gzip
import hashlib
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GDRIVE_SCRIPT = REPO_ROOT / "scripts" / "archive-gdrive.sh"
SYNC_SCRIPT = REPO_ROOT / "scripts" / "sync-cloud-archive.sh"
VM_POST_CLOSE_SCRIPT = REPO_ROOT / "scripts" / "vm-post-close.sh"


def _file_hashes(root: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            out[str(p.relative_to(root))] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def _make_fake_rclone(bin_dir: Path, remote_root: Path) -> Path:
    """Create a deterministic mock `rclone` script backed by a local directory."""
    rclone_path = bin_dir / "rclone"
    rclone_path.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
REMOTE_ROOT="{remote_root}"
cmd="${{1:-}}"
shift || true
case "$cmd" in
  listremotes)
    echo "gdrive:"
    ;;
  copyto)
    src="$1"
    dst="$2"
    rel="${{dst#gdrive:ai-daytrader-archive/}}"
    mkdir -p "$(dirname "$REMOTE_ROOT/$rel")"
    cp "$src" "$REMOTE_ROOT/$rel"
    ;;
  moveto)
    src="$1"
    dst="$2"
    src_rel="${{src#gdrive:ai-daytrader-archive/}}"
    dst_rel="${{dst#gdrive:ai-daytrader-archive/}}"
    mkdir -p "$(dirname "$REMOTE_ROOT/$dst_rel")"
    mv "$REMOTE_ROOT/$src_rel" "$REMOTE_ROOT/$dst_rel"
    ;;
  check)
    exit 0
    ;;
  lsf)
    shift || true
    files_only=false
    includes=()
    while [ "$#" -gt 0 ]; do
      if [ "$1" = "--files-only" ]; then
        files_only=true
        shift
      elif [ "$1" = "--include" ] && [ "$#" -ge 2 ]; then
        includes+=("$2")
        shift 2
      else
        shift
      fi
    done
    for f in "$REMOTE_ROOT"/*; do
      [ -e "$f" ] || continue
      bn="$(basename "$f")"
      if [ -d "$f" ]; then
        if [ "$files_only" = false ]; then
          echo "$bn/"
        fi
        continue
      fi
      if [ "${{#includes[@]}}" -eq 0 ]; then
        echo "$bn"
      else
        for pat in "${{includes[@]}}"; do
          if [ "$bn" = "$pat" ]; then
            echo "$bn"
            break
          fi
        done
      fi
    done
    ;;
  cat)
    target="$1"
    rel="${{target#gdrive:ai-daytrader-archive/}}"
    if [ ! -f "$REMOTE_ROOT/$rel" ]; then
      exit 3
    fi
    cat "$REMOTE_ROOT/$rel"
    ;;
  *)
    echo "unsupported mock rclone subcommand: $cmd" >&2
    exit 2
    ;;
esac
""",
        encoding="utf-8",
    )
    rclone_path.chmod(rclone_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return rclone_path


class TestArchiveGdriveScript(unittest.TestCase):
    def test_shell_syntax_valid_for_archive_sync_and_vm_scripts(self) -> None:
        for script in (GDRIVE_SCRIPT, SYNC_SCRIPT, VM_POST_CLOSE_SCRIPT):
            self.assertTrue(script.is_file(), f"Missing script: {script}")
            self.assertTrue(os.access(script, os.X_OK), f"Script not executable: {script}")
            res = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, f"bash -n failed for {script}: {res.stderr}")

    def test_missing_gdrive_mount_gives_actionable_message(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env = dict(os.environ)
            env.pop("GDRIVE_ARCHIVE_DIR", None)
            env["HOME"] = td
            res = subprocess.run(
                [str(GDRIVE_SCRIPT), "status"],
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("Google Drive for Desktop", res.stderr)
            self.assertIn("GDRIVE_ARCHIVE_DIR", res.stderr)

    def test_push_verify_prune_and_pull_roundtrip_byte_identical(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            local_archive = root / "local_archive"
            gdrive_dir = root / "mock_gdrive" / "My Drive" / "ai-daytrader-archive"

            # Create 3 trading days: 2 completed (2026-11-20, 2026-11-21) and 1 in-progress (2026-11-22 at 11:00 IST)
            originals: dict[str, dict[str, str]] = {}
            for day, payload_tag in (
                ("2026-11-20", "day1-payload"),
                ("2026-11-21", "day2-payload"),
                ("2026-11-22", "day3-in-progress"),
            ):
                d = local_archive / f"date={day}"
                d.mkdir(parents=True)
                (d / "instruments.json").write_text(f'[{{"day":"{day}"}}]\n', encoding="utf-8")
                with gzip.open(d / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
                    fh.write(f'{{"tag":"{payload_tag}","seq":1}}\n')
                if day == "2026-11-20":
                    # Include an in-progress .tmp file: tar excludes *.tmp, AND prune refuses while .tmp exists
                    (d / "ws_ticks-9999.jsonl.gz.tmp").write_text("partial", encoding="utf-8")
                originals[day] = {
                    k: v
                    for k, v in _file_hashes(d).items()
                    if not k.endswith(".tmp")
                }

            env = dict(os.environ)
            env["LOCAL_ARCHIVE_DIR"] = str(local_archive)
            env["GDRIVE_ARCHIVE_DIR"] = str(gdrive_dir)
            env["ARCHIVE_GDRIVE_TODAY_IST"] = "2026-11-22"
            env["ARCHIVE_GDRIVE_HM_IST"] = "1100"
            env["ARCHIVE_GDRIVE_SKIP_RECORDER_CHECK"] = "1"

            def run_cmd(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    [str(GDRIVE_SCRIPT), *args],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=check,
                )

            # 1. status shows all 3 local dates and none backed up yet
            st = run_cmd("status")
            self.assertIn("2026-11-20", st.stdout)
            self.assertIn("2026-11-21", st.stdout)
            self.assertIn("2026-11-22", st.stdout)
            self.assertIn("in-progress", st.stdout)

            # 2. push --all --keep-local-days 2 --prune-local:
            #    - archives 2026-11-20 and 2026-11-21 (excluding *.tmp)
            #    - refuses to prune 2026-11-20 while unfinalized .tmp file is present
            #    - skips 2026-11-22 (in-progress < 15:35 IST)
            p1 = run_cmd("push", "--all", "--keep-local-days", "2", "--prune-local")
            self.assertIn("PUSH_OK date=2026-11-20", p1.stdout)
            self.assertIn("PUSH_OK date=2026-11-21", p1.stdout)
            self.assertIn("SKIP date=2026-11-22", p1.stdout)
            self.assertIn("unfinalized .tmp", p1.stdout)
            self.assertTrue((local_archive / "date=2026-11-20").exists())
            self.assertTrue((gdrive_dir / "date=2026-11-20.tar").is_file())
            self.assertTrue((gdrive_dir / "date=2026-11-20.tar.sha256").is_file())
            self.assertTrue((gdrive_dir / "date=2026-11-20.manifest.sha256").is_file())

            # Once .tmp is removed, finalized 2026-11-20 matches archive manifest and prunes cleanly
            (local_archive / "date=2026-11-20" / "ws_ticks-9999.jsonl.gz.tmp").unlink()
            p1b = run_cmd("push", "--all", "--keep-local-days", "2", "--prune-local")
            self.assertIn("ALREADY_ARCHIVED date=2026-11-20", p1b.stdout)
            self.assertIn("PRUNED_LOCAL date=2026-11-20", p1b.stdout)
            self.assertIn("KEEP_LOCAL date=2026-11-21", p1b.stdout)
            self.assertFalse((local_archive / "date=2026-11-20").exists())
            self.assertTrue((local_archive / "date=2026-11-21").exists())
            self.assertTrue((local_archive / "date=2026-11-22").exists())
            self.assertFalse((gdrive_dir / "date=2026-11-22.tar").exists())

            # 3. list & verify --all pass cleanly
            lst = run_cmd("list")
            self.assertIn("2026-11-20", lst.stdout)
            self.assertIn("2026-11-21", lst.stdout)
            ver = run_cmd("verify", "--all")
            self.assertIn("VERIFY_OK date=2026-11-20", ver.stdout)
            self.assertIn("VERIFY_OK date=2026-11-21", ver.stdout)

            # 4. pull 2026-11-20 restores files byte-for-byte identically (excluding .tmp)
            pulled = run_cmd("pull", "2026-11-20")
            self.assertIn("PULL_OK date=2026-11-20", pulled.stdout)
            restored_dir = local_archive / "date=2026-11-20"
            self.assertTrue(restored_dir.is_dir())
            self.assertEqual(_file_hashes(restored_dir), originals["2026-11-20"])

            # Re-running pull without --force is idempotent (skips existing)
            pull_again = run_cmd("pull", "2026-11-20")
            self.assertIn("SKIP_LOCAL date=2026-11-20", pull_again.stdout)

            # 5. Stale tar detection: adding a locally unique shard MUST block ALREADY_ARCHIVED & prune!
            (local_archive / "date=2026-11-21" / "ws_ticks-extra.jsonl.gz").write_bytes(
                gzip.compress(b'{"extra":true}\n')
            )
            stale_push = run_cmd("push", "2026-11-21", "--keep-local-days", "0", "--prune-local", check=False)
            self.assertNotEqual(stale_push.returncode, 0)
            self.assertIn("differs from existing archive", stale_push.stderr)
            self.assertTrue((local_archive / "date=2026-11-21" / "ws_ticks-extra.jsonl.gz").is_file())

            # Remove extra shard -> now manifest matches and prune succeeds
            (local_archive / "date=2026-11-21" / "ws_ticks-extra.jsonl.gz").unlink()
            p0 = run_cmd("push", "2026-11-21", "--keep-local-days", "0", "--prune-local")
            self.assertIn("ALREADY_ARCHIVED date=2026-11-21", p0.stdout)
            self.assertIn("PRUNED_LOCAL date=2026-11-21", p0.stdout)
            self.assertFalse((local_archive / "date=2026-11-21").exists())

            # 6. Tamper detection + pull --force preserves existing directory on corrupt remote tar
            tar_20 = gdrive_dir / "date=2026-11-20.tar"
            tar_bytes = bytearray(tar_20.read_bytes())
            tar_bytes[0] ^= 0xFF
            tar_20.write_bytes(bytes(tar_bytes))
            bad_force_pull = run_cmd("pull", "2026-11-20", "--force", check=False)
            self.assertNotEqual(bad_force_pull.returncode, 0)
            self.assertIn("SHA-256 mismatch", bad_force_pull.stderr)
            # Existing local date=2026-11-20 must still be completely intact!
            self.assertEqual(_file_hashes(local_archive / "date=2026-11-20"), originals["2026-11-20"])

    def test_cloudstorage_mount_refuses_unconfirmed_prune(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            local_archive = root / "local_archive"
            # Simulate macOS Google Drive CloudStorage mount path
            gdrive_dir = (
                root
                / "Library"
                / "CloudStorage"
                / "GoogleDrive-test@example.com"
                / "My Drive"
                / "ai-daytrader-archive"
            )
            d = local_archive / "date=2026-11-20"
            d.mkdir(parents=True)
            (d / "instruments.json").write_text('[{"day":"2026-11-20"}]\n', encoding="utf-8")

            env = dict(os.environ)
            env["LOCAL_ARCHIVE_DIR"] = str(local_archive)
            env["GDRIVE_ARCHIVE_DIR"] = str(gdrive_dir)
            env["ARCHIVE_GDRIVE_TODAY_IST"] = "2026-11-25"
            env["ARCHIVE_GDRIVE_HM_IST"] = "1600"
            env["ARCHIVE_GDRIVE_SKIP_RECORDER_CHECK"] = "1"
            env.pop("ARCHIVE_GDRIVE_RCLONE_REMOTE", None)

            res = subprocess.run(
                [str(GDRIVE_SCRIPT), "push", "2026-11-20", "--keep-local-days", "0", "--prune-local"],
                capture_output=True,
                text=True,
                env=env,
                check=True,
            )
            self.assertIn("PUSH_OK date=2026-11-20", res.stdout)
            self.assertIn("uploads asynchronously", res.stdout)
            # Local directory MUST NOT be deleted without remote confirmation
            self.assertTrue(d.is_dir())

            # Symlink pointing to a CloudStorage/GoogleDrive-* mount MUST also refuse unconfirmed prune!
            symlink_dir = root / "gdrive_link"
            symlink_dir.symlink_to(gdrive_dir)
            env_link = dict(env, GDRIVE_ARCHIVE_DIR=str(symlink_dir))
            res_link = subprocess.run(
                [str(GDRIVE_SCRIPT), "push", "2026-11-20", "--keep-local-days", "0", "--prune-local"],
                capture_output=True,
                text=True,
                env=env_link,
                check=True,
            )
            self.assertIn("uploads asynchronously", res_link.stdout)
            self.assertTrue(d.is_dir())

    def test_vm_post_close_retention_blocks_corrupt_or_stale_and_prunes_verified(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            remote_root = root / "remote_gdrive"
            bin_dir = root / "bin"
            bin_dir.mkdir(parents=True)
            remote_root.mkdir(parents=True)
            fake_rclone = _make_fake_rclone(bin_dir, remote_root)

            # Create 4 dates so KEEP_VM_DAYS=1 makes the oldest 3 candidates for pruning:
            # - 2026-11-20: will have CORRUPT remote tar -> MUST KEEP
            # - 2026-11-21: will have STALE remote tar (extra local shard added after upload) -> MUST KEEP
            # - 2026-11-22: will have VALID remote tar + sha256 + manifest -> MUST PRUNE
            # - 2026-11-23: target date (kept as newest 1 day)
            for day in ("2026-11-20", "2026-11-21", "2026-11-22", "2026-11-23"):
                d = archive_root / f"date={day}"
                d.mkdir(parents=True)
                (d / "instruments.json").write_text(f'[{{"day":"{day}"}}]\n', encoding="utf-8")
                with gzip.open(d / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
                    fh.write(f'{{"day":"{day}","seq":1}}\n')

            base_env = dict(os.environ)
            base_env["DAYTRADER_REPO_ROOT"] = str(REPO_ROOT)
            base_env["DAYTRADER_ARCHIVE_ROOT"] = str(archive_root)
            base_env["DAYTRADER_RCLONE_REMOTE"] = "gdrive:ai-daytrader-archive"
            base_env["DAYTRADER_RCLONE_BIN"] = str(fake_rclone)
            base_env["DAYTRADER_SKIP_FEED_WAIT"] = "1"

            # Upload 2026-11-20, 2026-11-21, 2026-11-22 cleanly first (KEEP_VM_DAYS=10 so none pruned yet)
            env_up = dict(base_env, DAYTRADER_KEEP_VM_DAYS="10")
            for day in ("2026-11-20", "2026-11-21", "2026-11-22"):
                r = subprocess.run(
                    [str(VM_POST_CLOSE_SCRIPT), day, "--skip-audit"],
                    capture_output=True,
                    text=True,
                    env=env_up,
                    check=True,
                )
                self.assertIn(f"VM_POST_CLOSE_OK date={day}", r.stdout)

            # Corrupt remote tar for 2026-11-20
            tar_20 = remote_root / "date=2026-11-20.tar"
            b20 = bytearray(tar_20.read_bytes())
            b20[0] ^= 0xFF
            tar_20.write_bytes(bytes(b20))

            # Add an extra local shard to 2026-11-21 (making remote tar stale!)
            (archive_root / "date=2026-11-21" / "ws_ticks-0002.jsonl.gz").write_bytes(
                gzip.compress(b'{"day":"2026-11-21","seq":2}\n')
            )

            # Now run post-close for 2026-11-23 with KEEP_VM_DAYS=1
            env_prune = dict(base_env, DAYTRADER_KEEP_VM_DAYS="1")
            res = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), "2026-11-23", "--skip-audit"],
                capture_output=True,
                text=True,
                env=env_prune,
                check=True,
            )
            self.assertIn("KEEP_VM_ARCHIVE date=2026-11-20", res.stdout)
            self.assertIn("KEEP_VM_ARCHIVE date=2026-11-21 reason=local_vs_remote_manifest_mismatch", res.stdout)
            self.assertIn("PRUNED_VM_ARCHIVE date=2026-11-22", res.stdout)
            self.assertIn("pruned_vm_days=1", res.stdout)

            self.assertTrue((archive_root / "date=2026-11-20").is_dir())
            self.assertTrue((archive_root / "date=2026-11-21").is_dir())
            self.assertFalse((archive_root / "date=2026-11-22").exists())
            self.assertTrue((archive_root / "date=2026-11-23").is_dir())

    def test_vm_post_close_quarantines_orphan_tmp_skips_verified_and_refuses_partial_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            remote_root = root / "remote_gdrive"
            bin_dir = root / "bin"
            bin_dir.mkdir(parents=True)
            remote_root.mkdir(parents=True)
            fake_rclone = _make_fake_rclone(bin_dir, remote_root)

            day = "2026-11-24"
            d = archive_root / f"date={day}"
            d.mkdir(parents=True)
            (d / "instruments.json").write_text('[{"day":"2026-11-24"}]\n', encoding="utf-8")
            (d / "ws_ticks-0001.jsonl.gz").write_bytes(gzip.compress(b'{"seq":1}\n'))
            (d / "ws_ticks-0002.jsonl.gz").write_bytes(gzip.compress(b'{"seq":2}\n'))
            # Orphaned crash .tmp file left behind when daytrader-feed is NOT running
            orphan_tmp = d / "ws_ticks-0003.jsonl.gz.12345.tmp"
            orphan_tmp.write_bytes(b"partial-unfinalized")

            env = dict(os.environ)
            env["DAYTRADER_REPO_ROOT"] = str(REPO_ROOT)
            env["DAYTRADER_ARCHIVE_ROOT"] = str(archive_root)
            env["DAYTRADER_RCLONE_REMOTE"] = "gdrive:ai-daytrader-archive"
            env["DAYTRADER_RCLONE_BIN"] = str(fake_rclone)
            env["DAYTRADER_KEEP_VM_DAYS"] = "10"
            env.pop("DAYTRADER_SKIP_FEED_WAIT", None)

            # 1. Orphan .tmp must be quarantined (not stall backup) and tar published cleanly
            r1 = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), day, "--skip-audit"],
                capture_output=True,
                text=True,
                env=env,
                check=True,
            )
            self.assertIn(f"VM_POST_CLOSE_OK date={day}", r1.stdout)
            self.assertIn("QUARANTINED_ORPHAN_TMP", r1.stderr)
            self.assertFalse(orphan_tmp.exists())
            self.assertTrue((remote_root / f"date={day}.tar").is_file())

            # 2. Identical rerun must detect verified remote archive and skip redundant overwrite
            r2 = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), day, "--skip-audit"],
                capture_output=True,
                text=True,
                env=env,
                check=True,
            )
            self.assertIn(f"REMOTE_ALREADY_VERIFIED date={day}", r2.stdout)

            # 3. Partial local directory (missing a finalized shard) MUST NOT overwrite fuller remote archive
            #    even if local adds an unrelated file so file counts match!
            tar_before = (remote_root / f"date={day}.tar").read_bytes()
            (d / "ws_ticks-0002.jsonl.gz").unlink()
            (d / "ws_ticks-9999.jsonl.gz").write_bytes(gzip.compress(b'{"seq":99}\n'))
            r3 = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), day, "--skip-audit"],
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertNotEqual(r3.returncode, 0)
            self.assertIn("Refusing to overwrite fuller remote archive", r3.stderr)
            self.assertEqual((remote_root / f"date={day}.tar").read_bytes(), tar_before)


if __name__ == "__main__":
    unittest.main()
