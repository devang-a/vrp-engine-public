#!/usr/bin/env bash
# Fail-closed disk maintenance & serialized live-paper status publisher for the GCP Mumbai VM.
#
# Usage:
#   ./scripts/vm-disk-maintenance.sh [--upload-live-paper-status] [--prune-closed-wal] [--prune-stale-scratch]
#
# Design invariants:
#   - Strictly paper-only / ops-only; never modifies config/policy.json or ai-portfolio.
#   - Serializes `cloud-live-paper-status.json` uploads under an exclusive O_NOFOLLOW flock,
#     staging a fresh snapshot inside the lock on every retry so concurrent `vm-post-close.sh`
#     and `daytrader-live-paper.service` ExecStopPost runs can never clobber a newer final status.
#   - Never prunes ANY live-paper SQLite WAL while `live-paper.lock` or `journal-*.lock` is held
#     (opened unconditionally with O_NOFOLLOW + O_CREAT), while `active-nrml-carry.json` references
#     it (or is corrupt/symlinked), while the WAL fails PRAGMA application_id / MAX(seq)==last_seq /
#     closed / stop_requested / flat / reconcile_clean checks, or before EVERY IST trading date
#     present in the WAL is backed up on Google Drive (`.tar` + `.tar.sha256` + `.manifest.sha256`).
#   - Runs stale scratch cleanup BEFORE closed-WAL pruning so free space is reclaimed prior to
#     writing compact `*-pruned-receipt.json` provenance files.
#   - Never prunes `.audit-run-*` while `.audit-publish.lock` is held or newer than age threshold.
#   - Never prunes an audit generation referenced by any top-level `audit-*.json`.
set -euo pipefail

REPO_ROOT="${DAYTRADER_REPO_ROOT:-$HOME/ai-daytrader}"
ARCHIVE_ROOT="${DAYTRADER_ARCHIVE_ROOT:-$REPO_ROOT/data/archive}"
WAL_ROOT="${DAYTRADER_LIVE_PAPER_WAL_ROOT:-$REPO_ROOT/data/wal/live-paper}"
RUNTIME_ROOT="${DAYTRADER_RUNTIME_ROOT:-$REPO_ROOT/data/runtime}"
AUDITS_ROOT="${DAYTRADER_AUDITS_ROOT:-$REPO_ROOT/data/research/post-session-audits}"
RCLONE_REMOTE="${DAYTRADER_RCLONE_REMOTE:-gdrive:ai-daytrader-archive}"
RCLONE_BIN="${DAYTRADER_RCLONE_BIN:-rclone}"
PYTHON_BIN="${DAYTRADER_PYTHON_BIN:-python3}"
STALE_SCRATCH_AGE_SEC="${DAYTRADER_STALE_SCRATCH_AGE_SEC:-86400}"
ORPHAN_TMP_AGE_SEC="${DAYTRADER_ORPHAN_TMP_AGE_SEC:-604800}"
KEEP_GENERATIONS="${DAYTRADER_KEEP_AUDIT_GENERATIONS:-30}"

DO_UPLOAD_LP_STATUS=false
DO_PRUNE_CLOSED_WAL=false
DO_PRUNE_STALE_SCRATCH=false

for arg in "$@"; do
  case "$arg" in
    --upload-live-paper-status) DO_UPLOAD_LP_STATUS=true ;;
    --prune-closed-wal) DO_PRUNE_CLOSED_WAL=true ;;
    --prune-stale-scratch) DO_PRUNE_STALE_SCRATCH=true ;;
    -h|--help)
      echo "Usage: $0 [--upload-live-paper-status] [--prune-closed-wal] [--prune-stale-scratch]"
      exit 0
      ;;
    *)
      echo "ERROR: Unknown argument '$arg'" >&2
      exit 2
      ;;
  esac
done

if [ "$DO_UPLOAD_LP_STATUS" = false ] && [ "$DO_PRUNE_CLOSED_WAL" = false ] && [ "$DO_PRUNE_STALE_SCRATCH" = false ]; then
  DO_PRUNE_CLOSED_WAL=true
  DO_PRUNE_STALE_SCRATCH=true
fi

if ! [[ "$STALE_SCRATCH_AGE_SEC" =~ ^[0-9]+$ ]]; then
  echo "ERROR: DAYTRADER_STALE_SCRATCH_AGE_SEC must be a non-negative integer" >&2
  exit 2
fi
if ! [[ "$ORPHAN_TMP_AGE_SEC" =~ ^[0-9]+$ ]]; then
  echo "ERROR: DAYTRADER_ORPHAN_TMP_AGE_SEC must be a non-negative integer" >&2
  exit 2
fi
if ! [[ "$KEEP_GENERATIONS" =~ ^[0-9]+$ ]]; then
  echo "ERROR: DAYTRADER_KEEP_AUDIT_GENERATIONS must be a non-negative integer" >&2
  exit 2
fi

TMP_PATHS=()
CLEANUP_DONE=false
cleanup() {
  if [ "$CLEANUP_DONE" = true ]; then
    return 0
  fi
  CLEANUP_DONE=true
  trap - EXIT INT TERM HUP
  local p
  for p in "${TMP_PATHS[@]:-}"; do
    if [ -n "$p" ] && [ -e "$p" ]; then
      rm -rf -- "$p"
    fi
  done
}
cleanup_signal() {
  local sig_rc="$1"
  cleanup || true
  exit "$sig_rc"
}
trap cleanup EXIT
trap 'cleanup_signal 130' INT
trap 'cleanup_signal 143' TERM
trap 'cleanup_signal 129' HUP

rclone_retry_to_file() {
  local out_file="$1"
  shift
  local delays_raw="${DAYTRADER_RCLONE_RETRY_DELAYS:-5 15}"
  local -a delays=()
  read -r -a delays <<<"$delays_raw"
  local attempt=0
  local tmp_dir
  tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-rclone-out.XXXXXX")"
  TMP_PATHS+=("$tmp_dir")
  local tmp_out="$tmp_dir/out.tmp"
  while true; do
    local rc=0
    rm -f -- "$tmp_out"
    "$RCLONE_BIN" "$@" --contimeout 15s --timeout 30s >"$tmp_out" || rc=$?
    if [ "$rc" -eq 0 ]; then
      mv -f "$tmp_out" "$out_file"
      rm -rf -- "$tmp_dir"
      return 0
    fi
    rm -f -- "$tmp_out"
    if [ "$attempt" -ge "${#delays[@]}" ]; then
      rm -rf -- "$tmp_dir"
      return "$rc"
    fi
    local wait_s="${delays[$attempt]}"
    attempt=$((attempt + 1))
    echo "WARNING: rclone ${1:-cmd} failed (rc=$rc); retrying in ${wait_s}s" >&2
    sleep "$wait_s"
  done
}

RCLONE_READY=false
REMOTE_NAME="${RCLONE_REMOTE%%:*}"
if command -v "$RCLONE_BIN" >/dev/null 2>&1; then
  REMOTES="$("$RCLONE_BIN" listremotes 2>/dev/null || true)"
  if printf '%s\n' "$REMOTES" | awk -v target="${REMOTE_NAME}:" 'BEGIN{ok=0} $0==target{ok=1} END{exit(ok?0:1)}'; then
    RCLONE_READY=true
  fi
fi

# 1. Serialized live-paper status upload (stages a fresh snapshot inside exclusive flock on every retry).
if [ "$DO_UPLOAD_LP_STATUS" = true ]; then
  if [ "$RCLONE_READY" != true ]; then
    echo "SKIP_LIVE_PAPER_STATUS_UPLOAD reason=rclone_not_configured"
  elif [ -L "$RUNTIME_ROOT" ] || [ ! -d "$RUNTIME_ROOT" ]; then
    echo "SKIP_LIVE_PAPER_STATUS_UPLOAD reason=invalid_runtime_root" >&2
  else
    "$PYTHON_BIN" - "$RUNTIME_ROOT" "$RCLONE_BIN" "$RCLONE_REMOTE" "${DAYTRADER_RCLONE_RETRY_DELAYS:-5 15}" <<'PY'
import fcntl
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

runtime_root = pathlib.Path(sys.argv[1])
rclone_bin = sys.argv[2]
rclone_remote = sys.argv[3]
delays = [int(x) for x in sys.argv[4].split() if x.strip().isdigit()]

if runtime_root.is_symlink() or not runtime_root.is_dir():
    print("SKIP_LIVE_PAPER_STATUS_UPLOAD reason=invalid_runtime_root", file=sys.stderr)
    sys.exit(0)

status_path = runtime_root / "live-paper-status.json"
if status_path.is_symlink() or not status_path.is_file():
    sys.exit(0)

lock_path = runtime_root / ".live-paper-status-upload.lock"
nofollow = getattr(os, "O_NOFOLLOW", 0)
try:
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | nofollow, 0o600)
except OSError as exc:
    print(f"SKIP_LIVE_PAPER_STATUS_UPLOAD reason=lock_open_failed:{type(exc).__name__}", file=sys.stderr)
    sys.exit(0)

with os.fdopen(fd, "r+") as lock_fh:
    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
    attempt = 0
    while True:
        if status_path.is_symlink() or not status_path.is_file():
            sys.exit(0)
        with tempfile.TemporaryDirectory(prefix="daytrader-lp-sync-") as stage_dir:
            staged = pathlib.Path(stage_dir) / "cloud-live-paper-status.json"
            shutil.copy2(status_path, staged)
            proc = subprocess.run(
                [
                    rclone_bin,
                    "copyto",
                    str(staged),
                    f"{rclone_remote}/audits/cloud-live-paper-status.json",
                    "--retries",
                    "2",
                    "--contimeout",
                    "15s",
                    "--timeout",
                    "30s",
                ],
                check=False,
            )
        if proc.returncode == 0:
            print(f"UPLOADED_LIVE_PAPER_STATUS remote={rclone_remote}/audits/cloud-live-paper-status.json")
            sys.exit(0)
        if attempt >= len(delays):
            print(f"WARNING: Failed to upload cloud-live-paper-status.json to {rclone_remote}", file=sys.stderr)
            sys.exit(0)
        wait_s = delays[attempt]
        attempt += 1
        print(f"WARNING: rclone copyto live-paper-status failed (rc={proc.returncode}); retrying in {wait_s}s", file=sys.stderr)
        time.sleep(wait_s)
PY
  fi
fi

# 2. Stale scratch & old generation cleanup runs BEFORE closed-WAL pruning so disk space is
# reclaimed prior to writing compact WAL receipts.
if [ "$DO_PRUNE_STALE_SCRATCH" = true ]; then
  "$PYTHON_BIN" - "$AUDITS_ROOT" "$ARCHIVE_ROOT" "$STALE_SCRATCH_AGE_SEC" "$ORPHAN_TMP_AGE_SEC" "$KEEP_GENERATIONS" <<'PY'
import fcntl
import json
import os
import pathlib
import re
import shutil
import sys
import time

audits_root = pathlib.Path(sys.argv[1])
archive_root = pathlib.Path(sys.argv[2])
stale_scratch_age_sec = int(sys.argv[3])
orphan_tmp_age_sec = int(sys.argv[4])
keep_generations = int(sys.argv[5])
now = time.time()
nofollow = getattr(os, "O_NOFOLLOW", 0)

def _newest_mtime(root: pathlib.Path) -> float:
    newest = root.lstat().st_mtime
    for dirpath, _, filenames in os.walk(root, followlinks=False):
        dp = pathlib.Path(dirpath)
        try:
            newest = max(newest, dp.lstat().st_mtime)
        except OSError:
            pass
        for name in filenames:
            try:
                newest = max(newest, (dp / name).lstat().st_mtime)
            except OSError:
                pass
    return newest

def _dir_size_bytes(root: pathlib.Path) -> int:
    total = 0
    for dirpath, _, filenames in os.walk(root, followlinks=False):
        dp = pathlib.Path(dirpath)
        for name in filenames:
            try:
                p = dp / name
                st = p.lstat()
                if not os.path.islink(p):
                    total += st.st_size
            except OSError:
                pass
    return total

scratch_pruned = 0
scratch_freed = 0
gen_pruned = 0
orphan_pruned = 0

if audits_root.is_dir() and not audits_root.is_symlink():
    pub_lock = audits_root / ".audit-publish.lock"
    lock_fh = None
    locked = True
    try:
        fd = os.open(pub_lock, os.O_RDWR | os.O_CREAT | nofollow, 0o600)
        lock_fh = os.fdopen(fd, "r+")
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        locked = False
        if lock_fh is not None:
            lock_fh.close()
            lock_fh = None

    if not locked:
        print("SKIP_SCRATCH_PRUNE reason=audit_publish_lock_held_or_unsafe")
    else:
        try:
            # 2a. Remove orphaned .audit-run-* crash scratch directories older than stale_scratch_age_sec.
            for entry in sorted(audits_root.iterdir()):
                try:
                    if entry.is_symlink() or not entry.is_dir():
                        continue
                    if not entry.name.startswith(".audit-run-"):
                        continue
                    age = now - _newest_mtime(entry)
                    if age < stale_scratch_age_sec:
                        continue
                    sz = _dir_size_bytes(entry)
                    shutil.rmtree(entry)
                    scratch_pruned += 1
                    scratch_freed += sz
                    print(f"PRUNED_STALE_AUDIT_SCRATCH dir={entry.name} freed_mb={sz / (1024 * 1024):.1f}")
                except OSError as exc:
                    print(f"WARNING: Failed inspecting/pruning scratch {entry.name}: {exc}", file=sys.stderr)

            # 2b. Prune old audit generations beyond keep_generations, protecting any referenced by audit-*.json.
            gens_dir = audits_root / "generations"
            if keep_generations > 0 and gens_dir.is_dir() and not gens_dir.is_symlink():
                referenced_gens = set()
                parse_failed = False
                for audit_file in sorted(audits_root.glob("audit-*.json")):
                    if audit_file.is_symlink() or not audit_file.is_file():
                        parse_failed = True
                        break
                    try:
                        obj = json.loads(audit_file.read_text(encoding="utf-8"))
                    except Exception:
                        parse_failed = True
                        break
                    if not isinstance(obj, dict):
                        parse_failed = True
                        break
                    gid = obj.get("generation_id")
                    if isinstance(gid, str) and gid.strip():
                        referenced_gens.add(gid.strip())
                    gdir_field = obj.get("generation_dir")
                    if isinstance(gdir_field, str) and gdir_field.strip():
                        referenced_gens.add(pathlib.Path(gdir_field).name)

                if parse_failed:
                    print("SKIP_GEN_PRUNE reason=corrupt_or_symlink_top_level_audit_json")
                else:
                    gen_dirs = [
                        p for p in sorted(gens_dir.iterdir(), key=lambda x: x.name)
                        if not p.is_symlink() and p.is_dir()
                    ]
                    if len(gen_dirs) > keep_generations:
                        candidates = gen_dirs[: len(gen_dirs) - keep_generations]
                        for gdir in candidates:
                            if gdir.name in referenced_gens:
                                continue
                            try:
                                shutil.rmtree(gdir)
                                gen_pruned += 1
                                print(f"PRUNED_OLD_AUDIT_GENERATION gen={gdir.name}")
                            except OSError as exc:
                                print(f"WARNING: Failed pruning generation {gdir.name}: {exc}", file=sys.stderr)
        finally:
            if lock_fh is not None:
                lock_fh.close()

# 2c. Clean stale .orphaned-tmp/YYYY-MM-DD folders under data/archive/.
orphan_root = archive_root / ".orphaned-tmp"
if not archive_root.is_symlink() and orphan_root.is_dir() and not orphan_root.is_symlink():
    for entry in sorted(orphan_root.iterdir()):
        try:
            if entry.is_symlink() or not entry.is_dir():
                continue
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", entry.name):
                continue
            if (now - _newest_mtime(entry)) >= orphan_tmp_age_sec:
                shutil.rmtree(entry)
                orphan_pruned += 1
                print(f"PRUNED_ORPHAN_TMP dir={entry.name}")
        except OSError as exc:
            print(f"WARNING: Failed pruning orphan tmp {entry.name}: {exc}", file=sys.stderr)

print(
    f"SCRATCH_PRUNE_DONE stale_audit_runs={scratch_pruned} freed_mb={scratch_freed / (1024 * 1024):.1f} "
    f"old_generations={gen_pruned} orphan_tmp={orphan_pruned}"
)
PY
fi

# 3. Fail-closed pruning of verified closed, flat, reconciled, Drive-backed-up live-paper WALs.
if [ "$DO_PRUNE_CLOSED_WAL" = true ] && [ -d "$WAL_ROOT" ]; then
  if [ "$RCLONE_READY" != true ]; then
    echo "SKIP_WAL_PRUNE reason=rclone_not_configured"
  elif [ -L "$WAL_ROOT" ] || [ -L "$RUNTIME_ROOT" ] || [ ! -d "$RUNTIME_ROOT" ]; then
    echo "SKIP_WAL_PRUNE reason=invalid_wal_or_runtime_root"
  else
    REMOTE_LIST_TMP="$(mktemp "${TMPDIR:-/tmp}/daytrader-remote-files.XXXXXX")"
    TMP_PATHS+=("$REMOTE_LIST_TMP")
    if ! rclone_retry_to_file "$REMOTE_LIST_TMP" lsf "$RCLONE_REMOTE" --files-only; then
      echo "SKIP_WAL_PRUNE reason=rclone_lsf_failed" >&2
    else
      "$PYTHON_BIN" - "$WAL_ROOT" "$RUNTIME_ROOT" "$REMOTE_LIST_TMP" <<'PY'
import datetime
import fcntl
import json
import os
import pathlib
import re
import sqlite3
import sys
import tempfile
import urllib.parse

wal_root = pathlib.Path(sys.argv[1])
runtime_root = pathlib.Path(sys.argv[2])
remote_list_path = pathlib.Path(sys.argv[3])
IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
EXPECTED_APPLICATION_ID = 0x44415452  # "DATR" (rust/crates/daytrader-core/src/journal.rs)
nofollow = getattr(os, "O_NOFOLLOW", 0)

if wal_root.is_symlink() or not wal_root.is_dir() or runtime_root.is_symlink() or not runtime_root.is_dir():
    print("SKIP_WAL_PRUNE reason=invalid_wal_or_runtime_root")
    sys.exit(0)

# Build set of dates with complete remote archive triplets (.tar + .tar.sha256 + .manifest.sha256).
remote_files = {
    line.strip()
    for line in remote_list_path.read_text(encoding="utf-8").splitlines()
    if line.strip()
}
backed_up_dates = set()
for name in remote_files:
    m = re.fullmatch(r"date=(\d{4}-\d{2}-\d{2})\.tar", name)
    if m:
        day = m.group(1)
        if (
            f"date={day}.tar.sha256" in remote_files
            and f"date={day}.manifest.sha256" in remote_files
        ):
            backed_up_dates.add(day)

# Fail-closed guard 1: acquire live-paper.lock unconditionally via O_NOFOLLOW + O_CREAT.
lp_lock_path = runtime_root / "live-paper.lock"
lp_lock_fh = None
try:
    lp_fd = os.open(lp_lock_path, os.O_RDWR | os.O_CREAT | nofollow, 0o600)
    lp_lock_fh = os.fdopen(lp_fd, "r+")
    fcntl.flock(lp_lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    if lp_lock_fh is not None:
        lp_lock_fh.close()
    print("SKIP_WAL_PRUNE reason=live_paper_lock_held_or_unsafe")
    sys.exit(0)

try:
    # Fail-closed guard 2: active-nrml-carry.json protection.
    protected_paths = set()
    protected_session_ids = set()
    carry_path = wal_root / "active-nrml-carry.json"
    if carry_path.exists() or carry_path.is_symlink():
        if carry_path.is_symlink():
            print("SKIP_WAL_PRUNE reason=active_carry_symlink")
            sys.exit(0)
        try:
            carry = json.loads(carry_path.read_text(encoding="utf-8"))
        except Exception:
            print("SKIP_WAL_PRUNE reason=corrupt_active_carry")
            sys.exit(0)
        if not isinstance(carry, dict) or not isinstance(carry.get("db_path"), str) or not carry["db_path"].strip():
            print("SKIP_WAL_PRUNE reason=invalid_active_carry")
            sys.exit(0)
        try:
            carry_db = pathlib.Path(carry["db_path"]).resolve()
            protected_paths.add(carry_db)
            protected_paths.add(carry_db.parent)
        except Exception:
            print("SKIP_WAL_PRUNE reason=unresolvable_active_carry")
            sys.exit(0)
        sid = carry.get("session_id")
        if isinstance(sid, str) and sid.strip():
            protected_session_ids.add(sid.strip())

    def _is_pos_int(val: object) -> bool:
        return isinstance(val, int) and not isinstance(val, bool) and val > 0

    def _ns_to_ist_date(ns: int) -> str:
        return datetime.datetime.fromtimestamp(ns // 1_000_000_000, tz=IST).strftime("%Y-%m-%d")

    def _ist_day_bounds_ns(day_str: str) -> tuple[int, int]:
        d = datetime.date.fromisoformat(day_str)
        start = datetime.datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=IST)
        end = start + datetime.timedelta(days=1)
        return int(start.timestamp()) * 1_000_000_000, int(end.timestamp()) * 1_000_000_000

    def _collect_all_observed_dates(
        con: sqlite3.Connection, min_seq: int, max_seq: int, first_ns: int, last_ns: int
    ) -> set[str]:
        first_date = _ns_to_ist_date(first_ns)
        last_date = _ns_to_ist_date(last_ns)
        dates = {first_date, last_date}
        if first_date == last_date:
            return dates
        # O(D * log N) binary search over monotonic (seq, observed_ns) for every intermediate day.
        cur = datetime.date.fromisoformat(first_date) + datetime.timedelta(days=1)
        end = datetime.date.fromisoformat(last_date)
        while cur < end:
            day_s = cur.isoformat()
            day_start_ns, day_end_ns = _ist_day_bounds_ns(day_s)
            lo, hi = min_seq, max_seq
            found_seq = None
            while lo <= hi:
                mid = (lo + hi) // 2
                row = con.execute("SELECT observed_ns FROM inputs WHERE seq = ?", (mid,)).fetchone()
                if row is None:
                    # Sparse seq fallback: find first row >= mid
                    row = con.execute(
                        "SELECT seq, observed_ns FROM inputs WHERE seq >= ? ORDER BY seq ASC LIMIT 1",
                        (mid,),
                    ).fetchone()
                    if row is None or row[0] > hi:
                        hi = mid - 1
                        continue
                    mid_seq, mid_ns = row[0], row[1]
                else:
                    mid_seq, mid_ns = mid, row[0]
                if not _is_pos_int(mid_ns):
                    raise ValueError("corrupt_observed_ns")
                if mid_ns < day_start_ns:
                    lo = mid_seq + 1
                else:
                    found_seq = mid_seq
                    hi = mid_seq - 1
            if found_seq is not None:
                row = con.execute("SELECT observed_ns FROM inputs WHERE seq = ?", (found_seq,)).fetchone()
                if row and _is_pos_int(row[0]) and day_start_ns <= row[0] < day_end_ns:
                    dates.add(day_s)
            cur += datetime.timedelta(days=1)
        return dates

    def _atomic_write_json(dest: pathlib.Path, payload: dict) -> None:
        if dest.is_symlink():
            raise OSError(f"Refusing to overwrite symlink {dest}")
        data = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.tmp.", dir=str(dest.parent))
        tmp_path = pathlib.Path(tmp_name)
        try:
            os.chmod(tmp_path, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, dest)
        except BaseException:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    pruned_count = 0
    freed_bytes_total = 0

    for session_dir in sorted(wal_root.iterdir()):
        if session_dir.is_symlink() or not session_dir.is_dir():
            continue
        resolved_dir = session_dir.resolve()
        if resolved_dir in protected_paths or session_dir.name in protected_session_ids:
            print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=active_nrml_carry")
            continue

        sqlite_files = [
            p for p in sorted(session_dir.iterdir())
            if p.name.startswith("journal-") and p.name.endswith(".sqlite")
        ]
        if not sqlite_files:
            continue

        for db_path in sqlite_files:
            if db_path.is_symlink() or not db_path.is_file():
                continue
            resolved_db = db_path.resolve()
            if resolved_db in protected_paths:
                print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=active_nrml_carry_db")
                continue

            # Fail-closed guard 3: acquire per-journal lock unconditionally via O_NOFOLLOW + O_CREAT.
            stem = db_path.name[:-len(".sqlite")]
            jlock_path = session_dir / f"{stem}.lock"
            jlock_fh = None
            try:
                jfd = os.open(jlock_path, os.O_RDWR | os.O_CREAT | nofollow, 0o600)
                jlock_fh = os.fdopen(jfd, "r+")
                fcntl.flock(jlock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                if jlock_fh is not None:
                    jlock_fh.close()
                print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=journal_lock_held_or_unsafe")
                continue

            try:
                # Fail-closed guard 4: read-only SQLite validation (application_id, seq bounds, closed, flat, reconcile_clean).
                uri = f"file:{urllib.parse.quote(str(resolved_db), safe='/')}?mode=ro"
                con = None
                try:
                    con = sqlite3.connect(uri, uri=True, timeout=5.0)
                    app_id_row = con.execute("PRAGMA application_id").fetchone()
                    if not app_id_row or app_id_row[0] != EXPECTED_APPLICATION_ID:
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=unexpected_application_id")
                        continue
                    run_row = con.execute(
                        "SELECT spec_json, spec_hash, last_seq, last_hash FROM run WHERE id=1"
                    ).fetchone()
                    if not run_row:
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=missing_run_row")
                        continue
                    spec_json_raw, spec_hash, last_seq, last_hash = run_row
                    if not _is_pos_int(last_seq):
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=empty_journal")
                        continue
                    # Keep MIN(seq) and MAX(seq) as separate single-aggregate queries so SQLite uses
                    # O(log N) primary-key index edge seeks instead of a multi-GB full table scan.
                    min_row = con.execute("SELECT MIN(seq) FROM inputs").fetchone()
                    max_row = con.execute("SELECT MAX(seq) FROM inputs").fetchone()
                    if not min_row or not max_row or not _is_pos_int(min_row[0]) or max_row[0] != last_seq:
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=seq_head_mismatch")
                        continue
                    min_seq = min_row[0]
                    first_row = con.execute(
                        "SELECT observed_ns FROM inputs WHERE seq = ?",
                        (min_seq,),
                    ).fetchone()
                    last_row = con.execute(
                        "SELECT observed_ns, receipt_json FROM inputs WHERE seq = ?",
                        (last_seq,),
                    ).fetchone()
                    if not first_row or not last_row:
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=missing_boundary_rows")
                        continue
                    first_ns, last_ns = first_row[0], last_row[0]
                    if not (_is_pos_int(first_ns) and _is_pos_int(last_ns) and first_ns <= last_ns):
                        print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=invalid_observed_timestamps")
                        continue
                    obs_dates = _collect_all_observed_dates(con, min_seq, last_seq, first_ns, last_ns)
                except Exception as exc:
                    print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=sqlite_read_error:{type(exc).__name__}")
                    continue
                finally:
                    if con is not None:
                        con.close()

                try:
                    spec_obj = json.loads(spec_json_raw)
                    receipt_obj = json.loads(last_row[1])
                except Exception:
                    print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=corrupt_json")
                    continue

                if not isinstance(receipt_obj, dict):
                    print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=invalid_receipt")
                    continue

                closed = receipt_obj.get("closed") is True
                stop_requested = receipt_obj.get("stop_requested") is True
                positions = receipt_obj.get("positions")
                active_orders = receipt_obj.get("active_orders")
                report = receipt_obj.get("report")
                is_flat = isinstance(positions, list) and len(positions) == 0
                no_orders = isinstance(active_orders, list) and len(active_orders) == 0
                reconcile_clean = isinstance(report, dict) and report.get("reconcile_clean") is True

                if not (closed and stop_requested and is_flat and no_orders and reconcile_clean):
                    print(
                        f"KEEP_LIVE_PAPER_WAL session={session_dir.name} "
                        f"reason=not_closed_flat_clean(closed={closed},stop={stop_requested},"
                        f"pos={len(positions) if isinstance(positions, list) else '?'},"
                        f"ord={len(active_orders) if isinstance(active_orders, list) else '?'},"
                        f"clean={reconcile_clean})"
                    )
                    continue

                # Fail-closed guard 5: every IST date covered by the WAL must be verified on Google Drive.
                if isinstance(spec_obj, dict) and _is_pos_int(spec_obj.get("start_ns")):
                    obs_dates.add(_ns_to_ist_date(spec_obj["start_ns"]))
                if not obs_dates:
                    print(f"KEEP_LIVE_PAPER_WAL session={session_dir.name} reason=no_observed_dates")
                    continue

                missing_remote = sorted(d for d in obs_dates if d not in backed_up_dates)
                if missing_remote:
                    print(
                        f"KEEP_LIVE_PAPER_WAL session={session_dir.name} "
                        f"reason=remote_archive_missing({','.join(missing_remote)})"
                    )
                    continue

                # Compute bytes to reclaim & persist compact cryptographic receipt BEFORE deleting WAL.
                targets = [
                    db_path,
                    session_dir / f"{db_path.name}-wal",
                    session_dir / f"{db_path.name}-shm",
                ]
                freed_bytes = sum(p.stat().st_size for p in targets if p.exists() and not p.is_symlink())
                receipt_name = (
                    "wal-pruned-receipt.json"
                    if len(sqlite_files) == 1
                    else f"{stem}-pruned-receipt.json"
                )
                receipt_summary = {
                    "version": 1,
                    "kind": "pruned_live_paper_wal_receipt",
                    "session_id": spec_obj.get("session_id") if isinstance(spec_obj, dict) else session_dir.name,
                    "journal_file": db_path.name,
                    "spec_hash": spec_hash,
                    "last_seq": last_seq,
                    "last_hash": last_hash,
                    "observed_dates_ist": sorted(obs_dates),
                    "drive_verified_dates": sorted(obs_dates),
                    "freed_bytes": freed_bytes,
                    "pruned_at_ist": datetime.datetime.now(IST).isoformat(),
                    "final_receipt": receipt_obj,
                }
                _atomic_write_json(session_dir / receipt_name, receipt_summary)

                for p in targets:
                    if p.exists() and not p.is_symlink():
                        p.unlink()
                pruned_count += 1
                freed_bytes_total += freed_bytes
                print(
                    f"PRUNED_LIVE_PAPER_WAL session={session_dir.name} "
                    f"dates={','.join(sorted(obs_dates))} freed_mb={freed_bytes / (1024 * 1024):.1f}"
                )
                # Unlink lockfile while STILL holding exclusive flock so no waiter can race.
                if jlock_path.exists() and not jlock_path.is_symlink():
                    try:
                        jlock_path.unlink()
                    except OSError:
                        pass
            except OSError as exc:
                print(f"WARNING: Skipping WAL {session_dir.name}/{db_path.name} due to OSError: {exc}", file=sys.stderr)
            finally:
                if jlock_fh is not None:
                    jlock_fh.close()

    print(
        f"WAL_PRUNE_DONE pruned={pruned_count} freed_mb={freed_bytes_total / (1024 * 1024):.1f}"
    )
finally:
    if lp_lock_fh is not None:
        lp_lock_fh.close()
PY
    fi
    rm -f -- "$REMOTE_LIST_TMP"
  fi
fi
