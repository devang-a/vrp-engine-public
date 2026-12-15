#!/usr/bin/env bash
# Offload completed NSE market archives (data/archive/date=YYYY-MM-DD) to Google Drive for Desktop
# as 1 uncompressed .tar + .tar.sha256 + .manifest.sha256 per trading day (inner .jsonl.gz shards
# are already compressed).
#
# Usage:
#   ./scripts/archive-gdrive.sh status
#   ./scripts/archive-gdrive.sh list
#   ./scripts/archive-gdrive.sh verify [YYYY-MM-DD|--all]
#   ./scripts/archive-gdrive.sh push [YYYY-MM-DD|--all] [--keep-local-days N] [--prune-local] [--force] [--allow-unconfirmed-mount-prune]
#   ./scripts/archive-gdrive.sh pull <YYYY-MM-DD|--all> [--force]
#
# Environment overrides:
#   GDRIVE_ARCHIVE_DIR            Explicit destination directory (default: auto-discover
#                                 ~/Library/CloudStorage/GoogleDrive-*/My Drive/ai-daytrader-archive)
#   LOCAL_ARCHIVE_DIR             Explicit local archive root (default: <repo>/data/archive)
#   ARCHIVE_GDRIVE_RCLONE_REMOTE  Optional rclone remote (e.g. gdrive:ai-daytrader-archive) used for
#                                 independent cloud read-back confirmation prior to --prune-local.
#
# Strictly read-only with respect to broker/policy state; never modifies config/policy.json.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOCAL_ARCHIVE="${LOCAL_ARCHIVE_DIR:-$REPO_ROOT/data/archive}"
PYTHON_BIN="${ARCHIVE_GDRIVE_PYTHON_BIN:-python3}"
RCLONE_BIN="${ARCHIVE_GDRIVE_RCLONE_BIN:-rclone}"

TMP_PATHS=()
ACTIVE_PULL_DEST=""
ACTIVE_PULL_BACKUP=""
CLEANUP_DONE=false
cleanup_tmps() {
  if [ "$CLEANUP_DONE" = true ]; then
    return 0
  fi
  CLEANUP_DONE=true
  trap - EXIT INT TERM HUP
  # If interrupted mid-pull swap after moving the old dir aside, restore the old copy before removing staging files.
  if [ -n "${ACTIVE_PULL_BACKUP:-}" ] && [ -d "$ACTIVE_PULL_BACKUP" ] && [ -n "${ACTIVE_PULL_DEST:-}" ] && [ ! -e "$ACTIVE_PULL_DEST" ]; then
    mv "$ACTIVE_PULL_BACKUP" "$ACTIVE_PULL_DEST" || true
  fi
  local p
  for p in "${TMP_PATHS[@]:-}"; do
    if [ -n "$p" ] && [ -e "$p" ]; then
      rm -rf -- "$p"
    fi
  done
}
cleanup_signal() {
  local sig_rc="$1"
  cleanup_tmps || true
  exit "$sig_rc"
}
trap cleanup_tmps EXIT
trap 'cleanup_signal 130' INT
trap 'cleanup_signal 143' TERM
trap 'cleanup_signal 129' HUP

usage() {
  cat <<'EOF'
Usage:
  archive-gdrive.sh status
  archive-gdrive.sh list
  archive-gdrive.sh verify [YYYY-MM-DD|--all]
  archive-gdrive.sh push [YYYY-MM-DD|--all] [--keep-local-days N] [--prune-local] [--force] [--allow-unconfirmed-mount-prune]
  archive-gdrive.sh pull <YYYY-MM-DD|--all> [--force]

Defaults:
  --keep-local-days 5   Keep newest 5 local trading days when --prune-local is passed (0 allowed).
  GDRIVE_ARCHIVE_DIR    Auto-discovers ~/Library/CloudStorage/GoogleDrive-*/My Drive/ai-daytrader-archive.
EOF
}

is_valid_date() {
  [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]
}

sha256_of_file() {
  local file="$1"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print $1}'
  elif command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print $1}'
  else
    echo "ERROR: Neither shasum nor sha256sum is available in PATH." >&2
    return 1
  fi
}

is_completed_day() {
  local day="$1"
  local today_ist hm_ist
  today_ist="${ARCHIVE_GDRIVE_TODAY_IST:-$(TZ=Asia/Kolkata date +%Y-%m-%d)}"
  hm_ist="${ARCHIVE_GDRIVE_HM_IST:-$(TZ=Asia/Kolkata date +%H%M)}"
  if [[ "$day" < "$today_ist" ]]; then
    return 0
  fi
  if [[ "$day" == "$today_ist" ]] && [ "$((10#$hm_ist))" -ge 1535 ]; then
    return 0
  fi
  return 1
}

is_cloudstorage_mount() {
  local path="$1"
  local real_path
  real_path="$("$PYTHON_BIN" -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$path" 2>/dev/null || printf '%s' "$path")"
  [[ "$path" == *"/Library/CloudStorage/GoogleDrive-"* ]] || [[ "$real_path" == *"/Library/CloudStorage/GoogleDrive-"* ]]
}

write_manifest_and_sha_from_tar() {
  local tar_path="$1"
  local out_manifest="$2"
  "$PYTHON_BIN" - "$tar_path" "$out_manifest" <<'PY'
import hashlib, pathlib, sys, tarfile

tar_path = pathlib.Path(sys.argv[1])
out_manifest = pathlib.Path(sys.argv[2])

class HashingReader:
    def __init__(self, stream):
        self._stream = stream
        self.hasher = hashlib.sha256()

    def read(self, size=-1):
        data = self._stream.read(size)
        if data:
            self.hasher.update(data)
        return data

entries = {}
with tar_path.open("rb") as raw_fh:
    reader = HashingReader(raw_fh)
    with tarfile.open(fileobj=reader, mode="r|") as tf:
        for member in tf:
            if not member.isfile():
                continue
            rel = member.name.lstrip("./")
            fobj = tf.extractfile(member)
            if fobj is None:
                raise SystemExit(f"ERROR: Unreadable tar member {rel}")
            mh = hashlib.sha256()
            for chunk in iter(lambda: fobj.read(1024 * 1024), b""):
                mh.update(chunk)
            entries[rel] = mh.hexdigest()
    while reader.read(1024 * 1024):
        pass

if not entries:
    raise SystemExit("ERROR: Refusing to publish empty tar archive")
out_manifest.write_text(
    "".join(f"{entries[k]}  {k}\n" for k in sorted(entries.keys())),
    encoding="utf-8",
)
print(reader.hasher.hexdigest())
PY
}

# Quarantine-then-verify atomic pruner using ONLY an already-verified manifest file:
#   1. Atomically renames `date=YYYY-MM-DD` to a unique same-filesystem quarantine dir so NO live
#      writer can replace or add an inode during hashing.
#   2. Verifies zero `.tmp` files, zero symlinks, and 100% SHA-256 parity against `verified_manifest`.
#   3. Deletes the isolated quarantine dir ONLY on exact match; otherwise atomically restores it.
prune_verified_local_dir() {
  local local_dir="$1"
  local verified_manifest="$2"
  "$PYTHON_BIN" - "$local_dir" "$verified_manifest" <<'PY'
import hashlib, os, pathlib, shutil, signal, sys, tempfile

day_dir = pathlib.Path(sys.argv[1])
manifest_path = pathlib.Path(sys.argv[2])
orig_name = day_dir.name

expected = {}
for line in manifest_path.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    digest, rel = line.split("  ", 1)
    expected[rel] = digest.lower()
if not expected:
    print("empty_verified_manifest")
    sys.exit(1)

quarantine_dir = pathlib.Path(
    tempfile.mkdtemp(prefix=f".prune-quarantine-{orig_name}-", dir=str(day_dir.parent))
)
quarantine_dir.rmdir()

def _restore_only() -> None:
    if quarantine_dir.exists() and not day_dir.exists():
        try:
            os.rename(quarantine_dir, day_dir)
        except OSError:
            pass

def _sig_handler(signum, _frame):
    _restore_only()
    sys.exit(128 + signum)

signal.signal(signal.SIGTERM, _sig_handler)
signal.signal(signal.SIGINT, _sig_handler)
signal.signal(signal.SIGHUP, _sig_handler)

try:
    os.rename(day_dir, quarantine_dir)
except OSError:
    print("quarantine_rename_failed")
    sys.exit(1)

def restore_quarantine(reason: str) -> None:
    _restore_only()
    print(reason)
    sys.exit(1)

try:
    live_hashes = {}
    for p in sorted(quarantine_dir.rglob("*")):
        if p.is_symlink():
            restore_quarantine("unexpected_symlink")
        if not p.is_file():
            continue
        if p.name.endswith(".tmp"):
            restore_quarantine("unfinalized_tmp_files")
        if p.name.startswith("catalog.sqlite"):
            continue
        rel = f"{orig_name}/{p.relative_to(quarantine_dir).as_posix()}"
        if rel not in expected:
            restore_quarantine("local_dir_mutated")
        h = hashlib.sha256()
        with p.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        if h.hexdigest() != expected[rel]:
            restore_quarantine("local_dir_mutated")
        live_hashes[rel] = h.hexdigest()

    if set(live_hashes.keys()) != set(expected.keys()):
        restore_quarantine("local_dir_mutated")
except BaseException:
    if quarantine_dir.exists() and not day_dir.exists():
        try:
            os.rename(quarantine_dir, day_dir)
        except OSError:
            pass
    raise

# Verification succeeded: disarm restore handlers before recursive delete so an
# interrupting signal can NEVER resurrect a partially deleted directory at date=...
signal.signal(signal.SIGTERM, signal.SIG_DFL)
signal.signal(signal.SIGINT, signal.SIG_DFL)
signal.signal(signal.SIGHUP, signal.SIG_DFL)
shutil.rmtree(quarantine_dir)
sys.exit(0)
PY
}

# Verify a tar archive against its .tar.sha256 AND exact per-file SHA-256 parity with local_dir.
# Optionally writes the verified tar manifest to $4 so callers never re-read the tar for pruning.
verify_tar_matches_local_dir() {
  local tar_file="$1"
  local sha_file="$2"
  local local_dir="$3"
  local out_manifest="${4:-}"
  "$PYTHON_BIN" - "$tar_file" "$sha_file" "$local_dir" "$out_manifest" <<'PY'
import hashlib, pathlib, re, sys, tarfile

tar_path = pathlib.Path(sys.argv[1])
sha_path = pathlib.Path(sys.argv[2])
local_dir = pathlib.Path(sys.argv[3])
out_manifest = sys.argv[4]

if not tar_path.is_file() or not sha_path.is_file():
    print("missing_archive_or_checksum", file=sys.stderr)
    sys.exit(1)

sha_parts = sha_path.read_text(encoding="utf-8").strip().split()
if not sha_parts or not re.fullmatch(r"[0-9a-fA-F]{64}", sha_parts[0]):
    print("malformed_checksum", file=sys.stderr)
    sys.exit(1)
expected_tar_sha = sha_parts[0].lower()

local_manifest = {}
for p in sorted(local_dir.rglob("*")):
    if not p.is_file():
        continue
    if p.name.endswith(".tmp") or p.name.startswith("catalog.sqlite"):
        continue
    rel = f"{local_dir.name}/{p.relative_to(local_dir).as_posix()}"
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    local_manifest[rel] = h.hexdigest()

if not local_manifest:
    print("empty_local_dir", file=sys.stderr)
    sys.exit(1)

class HashingReader:
    def __init__(self, stream):
        self._stream = stream
        self.hasher = hashlib.sha256()

    def read(self, size=-1):
        data = self._stream.read(size)
        if data:
            self.hasher.update(data)
        return data

tar_manifest = {}
try:
    with tar_path.open("rb") as raw_fh:
        reader = HashingReader(raw_fh)
        with tarfile.open(fileobj=reader, mode="r|") as tf:
            for member in tf:
                if not member.isfile():
                    continue
                rel = member.name.lstrip("./")
                if rel in tar_manifest:
                    print(f"duplicate_tar_member:{rel}", file=sys.stderr)
                    sys.exit(1)
                fobj = tf.extractfile(member)
                if fobj is None:
                    print(f"unreadable_tar_member:{rel}", file=sys.stderr)
                    sys.exit(1)
                mh = hashlib.sha256()
                for chunk in iter(lambda: fobj.read(1024 * 1024), b""):
                    mh.update(chunk)
                tar_manifest[rel] = mh.hexdigest()
        while reader.read(1024 * 1024):
            pass
except Exception as exc:
    print(f"corrupt_tar:{exc}", file=sys.stderr)
    sys.exit(1)

if reader.hasher.hexdigest() != expected_tar_sha:
    print("tar_sha256_mismatch", file=sys.stderr)
    sys.exit(1)

if tar_manifest != local_manifest:
    extra_local = sorted(set(local_manifest) - set(tar_manifest))
    missing_local = sorted(set(tar_manifest) - set(local_manifest))
    changed = sorted(k for k in (set(local_manifest) & set(tar_manifest)) if local_manifest[k] != tar_manifest[k])
    print(
        f"manifest_mismatch extra_local={len(extra_local)} missing_local={len(missing_local)} changed={len(changed)}",
        file=sys.stderr,
    )
    sys.exit(1)
if out_manifest:
    pathlib.Path(out_manifest).write_text(
        "".join(f"{tar_manifest[k]}  {k}\n" for k in sorted(tar_manifest.keys())),
        encoding="utf-8",
    )
sys.exit(0)
PY
}

verify_remote_rclone_matches_local_dir() {
  local day="$1"
  local remote="$2"
  local local_dir="$3"
  local out_manifest="${4:-}"
  local vdir
  vdir="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-rclone-verify-${day}.XXXXXX")"
  TMP_PATHS+=("$vdir")
  local rsha="$vdir/remote.tar.sha256"
  if ! "$RCLONE_BIN" cat "$remote/date=${day}.tar.sha256" >"$rsha" 2>/dev/null; then
    rm -rf -- "$vdir"
    return 1
  fi
  local verify_py="$vdir/verify_rclone.py"
  cat >"$verify_py" <<'PY'
import hashlib, pathlib, re, sys, tarfile

sha_parts = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").strip().split()
if not sha_parts or not re.fullmatch(r"[0-9a-fA-F]{64}", sha_parts[0]):
    sys.exit(1)
expected_tar_sha = sha_parts[0].lower()
local_dir = pathlib.Path(sys.argv[2])
out_manifest = sys.argv[3]

local_manifest = {}
for p in sorted(local_dir.rglob("*")):
    if not p.is_file():
        continue
    if p.name.endswith(".tmp") or p.name.startswith("catalog.sqlite"):
        continue
    rel = f"{local_dir.name}/{p.relative_to(local_dir).as_posix()}"
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    local_manifest[rel] = h.hexdigest()

class HashingReader:
    def __init__(self, stream):
        self._stream = stream
        self.hasher = hashlib.sha256()
        self.total = 0

    def read(self, size=-1):
        data = self._stream.read(size)
        if data:
            self.hasher.update(data)
            self.total += len(data)
        return data

reader = HashingReader(sys.stdin.buffer)
tar_manifest = {}
try:
    with tarfile.open(fileobj=reader, mode="r|") as tf:
        for member in tf:
            if not member.isfile():
                continue
            rel = member.name.lstrip("./")
            if rel in tar_manifest:
                sys.exit(1)
            fobj = tf.extractfile(member)
            if fobj is None:
                sys.exit(1)
            mh = hashlib.sha256()
            for chunk in iter(lambda: fobj.read(1024 * 1024), b""):
                mh.update(chunk)
            tar_manifest[rel] = mh.hexdigest()
    while reader.read(1024 * 1024):
        pass
except Exception:
    try:
        while reader.read(1024 * 1024):
            pass
    except Exception:
        pass
    sys.exit(1)

if reader.total == 0 or reader.hasher.hexdigest() != expected_tar_sha or tar_manifest != local_manifest:
    sys.exit(1)
if out_manifest:
    pathlib.Path(out_manifest).write_text(
        "".join(f"{tar_manifest[k]}  {k}\n" for k in sorted(tar_manifest.keys())),
        encoding="utf-8",
    )
sys.exit(0)
PY

  set +e
  "$RCLONE_BIN" cat "$remote/date=${day}.tar" 2>/dev/null \
    | "$PYTHON_BIN" "$verify_py" "$rsha" "$local_dir" "$out_manifest"
  local pipe_rc=("${PIPESTATUS[@]}")
  set -e
  rm -rf -- "$vdir"
  [ "${pipe_rc[0]}" -eq 0 ] && [ "${pipe_rc[1]}" -eq 0 ]
}

verify_extracted_against_manifest() {
  local extracted_day_dir="$1"
  local manifest_file="$2"
  "$PYTHON_BIN" - "$extracted_day_dir" "$manifest_file" <<'PY'
import hashlib, pathlib, sys

day_dir = pathlib.Path(sys.argv[1])
manifest_path = pathlib.Path(sys.argv[2])
expected = {}
for line in manifest_path.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    digest, rel = line.split("  ", 1)
    expected[rel] = digest.lower()

actual = {}
for p in sorted(day_dir.rglob("*")):
    if p.is_symlink():
        print(f"symlink_not_allowed={p}", file=sys.stderr)
        sys.exit(1)
    if p.is_dir():
        continue
    if not p.is_file():
        print(f"non_regular_file_not_allowed={p}", file=sys.stderr)
        sys.exit(1)
    rel = f"{day_dir.name}/{p.relative_to(day_dir).as_posix()}"
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    actual[rel] = h.hexdigest()

if not expected or actual != expected:
    print("extracted_manifest_mismatch", file=sys.stderr)
    sys.exit(1)
sys.exit(0)
PY
}

resolve_gdrive_dir() {
  if [ -n "${GDRIVE_ARCHIVE_DIR:-}" ]; then
    printf '%s\n' "$GDRIVE_ARCHIVE_DIR"
    return 0
  fi
  local matches=()
  local candidate
  shopt -s nullglob
  for candidate in "$HOME/Library/CloudStorage"/GoogleDrive-*/"My Drive"; do
    if [ -d "$candidate" ]; then
      matches+=("$candidate")
    fi
  done
  shopt -u nullglob

  if [ "${#matches[@]}" -eq 0 ]; then
    cat >&2 <<'EOF'
ERROR: Google Drive for Desktop mount not found under ~/Library/CloudStorage/GoogleDrive-*/My Drive.
Next steps:
  1. Install and sign in to Google Drive for Desktop on macOS so your Drive mounts at:
       ~/Library/CloudStorage/GoogleDrive-<your-email>/My Drive
  2. Re-run this command, or set an explicit path via:
       GDRIVE_ARCHIVE_DIR="/path/to/ai-daytrader-archive" ./scripts/archive-gdrive.sh status
EOF
    return 1
  fi

  if [ "${#matches[@]}" -gt 1 ]; then
    echo "ERROR: Multiple Google Drive mounts detected. Set GDRIVE_ARCHIVE_DIR explicitly:" >&2
    for candidate in "${matches[@]}"; do
      echo "  GDRIVE_ARCHIVE_DIR=\"$candidate/ai-daytrader-archive\"" >&2
    done
    return 1
  fi

  printf '%s/ai-daytrader-archive\n' "${matches[0]}"
}

collect_local_dates() {
  local d base day
  shopt -s nullglob
  for d in "$LOCAL_ARCHIVE"/date=*; do
    if [ -d "$d" ]; then
      base="$(basename "$d")"
      day="${base#date=}"
      if [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
        printf '%s\n' "$day"
      fi
    fi
  done | sort
  shopt -u nullglob
}

collect_remote_dates() {
  local gdir="$1"
  local f base day
  shopt -s nullglob
  for f in "$gdir"/date=*.tar; do
    if [ -f "$f" ]; then
      base="$(basename "$f")"
      day="${base#date=}"
      day="${day%.tar}"
      if [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
        printf '%s\n' "$day"
      fi
    fi
  done | sort
  shopt -u nullglob
}

verify_one_archive() {
  local day="$1"
  local gdir="$2"
  local tar_file="$gdir/date=${day}.tar"
  local sha_file="$gdir/date=${day}.tar.sha256"

  if [ ! -f "$tar_file" ]; then
    echo "FAIL date=$day: missing archive $tar_file" >&2
    return 1
  fi
  if [ ! -f "$sha_file" ]; then
    echo "FAIL date=$day: missing checksum $sha_file" >&2
    return 1
  fi

  local expected actual
  expected="$(awk 'NR==1 {print $1}' "$sha_file")"
  if ! [[ "$expected" =~ ^[0-9a-fA-F]{64}$ ]]; then
    echo "FAIL date=$day: malformed checksum in $sha_file" >&2
    return 1
  fi
  actual="$(sha256_of_file "$tar_file")"
  if [ "$actual" != "$expected" ]; then
    echo "FAIL date=$day: SHA-256 mismatch (expected $expected, got $actual)" >&2
    return 1
  fi
  return 0
}

cmd_status() {
  local gdir="$1"
  echo "Local archive : $LOCAL_ARCHIVE"
  echo "Google Drive  : $gdir"
  echo ""

  local local_dates=()
  local d
  while IFS= read -r d; do
    [ -n "$d" ] && local_dates+=("$d")
  done < <(collect_local_dates)

  echo "Local dates (${#local_dates[@]}):"
  if [ "${#local_dates[@]}" -eq 0 ]; then
    echo "  (none)"
  else
    for d in "${local_dates[@]}"; do
      local sz
      sz="$(du -sh "$LOCAL_ARCHIVE/date=$d" | awk '{print $1}')"
      printf '  %-12s %8s\n' "$d" "$sz"
    done
  fi

  echo ""
  local remote_dates=()
  if [ -d "$gdir" ]; then
    while IFS= read -r d; do
      [ -n "$d" ] && remote_dates+=("$d")
    done < <(collect_remote_dates "$gdir")
  fi

  echo "Google Drive backed-up dates (${#remote_dates[@]}):"
  if [ "${#remote_dates[@]}" -eq 0 ]; then
    echo "  (none)"
  else
    for d in "${remote_dates[@]}"; do
      local f="$gdir/date=${d}.tar"
      local sz sha_note
      sz="$(du -sh "$f" | awk '{print $1}')"
      if [ -f "${f}.sha256" ]; then
        sha_note="sha256"
      else
        sha_note="NO_SHA256"
      fi
      printf '  %-12s %8s  [%s]\n' "$d" "$sz" "$sha_note"
    done
  fi

  echo ""
  local not_backed_up=()
  for d in "${local_dates[@]:-}"; do
    [ -z "$d" ] && continue
    if [ ! -f "$gdir/date=${d}.tar" ] || [ ! -f "$gdir/date=${d}.tar.sha256" ]; then
      not_backed_up+=("$d")
    fi
  done

  echo "Local dates NOT yet backed up (${#not_backed_up[@]}):"
  if [ "${#not_backed_up[@]}" -eq 0 ]; then
    echo "  (all local dates are backed up)"
  else
    for d in "${not_backed_up[@]}"; do
      local state="completed"
      if ! is_completed_day "$d"; then
        state="in-progress"
      fi
      printf '  %-12s (%s)\n' "$d" "$state"
    done
  fi
}

cmd_list() {
  local gdir="$1"
  if [ ! -d "$gdir" ]; then
    echo "No Google Drive archive directory yet at: $gdir"
    return 0
  fi
  local remote_dates=()
  local d
  while IFS= read -r d; do
    [ -n "$d" ] && remote_dates+=("$d")
  done < <(collect_remote_dates "$gdir")

  if [ "${#remote_dates[@]}" -eq 0 ]; then
    echo "No archived dates found in: $gdir"
    return 0
  fi

  printf '%-12s %8s  %-19s  %s\n' "DATE" "SIZE" "MODIFIED" "CHECKSUM"
  for d in "${remote_dates[@]}"; do
    local f="$gdir/date=${d}.tar"
    local sz mtime sha_state
    sz="$(du -sh "$f" | awk '{print $1}')"
    if stat -f '%Sm' -t '%Y-%m-%d %H:%M:%S' "$f" >/dev/null 2>&1; then
      mtime="$(stat -f '%Sm' -t '%Y-%m-%d %H:%M:%S' "$f")"
    else
      mtime="$(date -r "$f" '+%Y-%m-%d %H:%M:%S' 2>/dev/null || echo 'unknown')"
    fi
    if [ -f "${f}.sha256" ]; then
      sha_state="present"
    else
      sha_state="MISSING"
    fi
    printf '%-12s %8s  %-19s  %s\n' "$d" "$sz" "$mtime" "$sha_state"
  done
}

cmd_verify() {
  local gdir="$1"
  shift || true
  local target="--all"
  if [ "$#" -gt 0 ]; then
    target="$1"
    shift
  fi
  if [ "$#" -gt 0 ]; then
    echo "ERROR: Unexpected extra argument to verify: $1" >&2
    exit 2
  fi
  if [ "$target" != "--all" ] && ! is_valid_date "$target"; then
    echo "ERROR: Invalid date '$target' (expected YYYY-MM-DD or --all)" >&2
    exit 2
  fi
  if [ ! -d "$gdir" ]; then
    echo "ERROR: Google Drive archive directory does not exist: $gdir" >&2
    exit 1
  fi

  local dates=()
  local d
  if [ "$target" = "--all" ]; then
    while IFS= read -r d; do
      [ -n "$d" ] && dates+=("$d")
    done < <(collect_remote_dates "$gdir")
  else
    dates+=("$target")
  fi

  if [ "${#dates[@]}" -eq 0 ]; then
    echo "No archives found to verify in: $gdir"
    return 0
  fi

  local passed=0 failed=0
  for d in "${dates[@]}"; do
    if verify_one_archive "$d" "$gdir"; then
      echo "VERIFY_OK date=$d"
      passed=$((passed + 1))
    else
      failed=$((failed + 1))
    fi
  done
  echo "Verified $passed archive(s), $failed failed."
  [ "$failed" -eq 0 ]
}

cmd_push() {
  local gdir="$1"
  shift || true
  local target="--all"
  local keep_local_days=5
  local prune_local=false
  local force=false
  local allow_unconfirmed_mount_prune=false

  while [ "$#" -gt 0 ]; do
    case "$1" in
      --all)
        target="--all"
        shift
        ;;
      --keep-local-days)
        if [ "$#" -lt 2 ]; then
          echo "ERROR: --keep-local-days requires a non-negative integer" >&2
          exit 2
        fi
        if ! [[ "$2" =~ ^[0-9]+$ ]]; then
          echo "ERROR: --keep-local-days must be a non-negative integer (got '$2')" >&2
          exit 2
        fi
        keep_local_days="$2"
        shift 2
        ;;
      --prune-local)
        prune_local=true
        shift
        ;;
      --force)
        force=true
        shift
        ;;
      --allow-unconfirmed-mount-prune)
        allow_unconfirmed_mount_prune=true
        shift
        ;;
      -*)
        echo "ERROR: Unknown option for push: $1" >&2
        exit 2
        ;;
      *)
        if ! is_valid_date "$1"; then
          echo "ERROR: Invalid date '$1' (expected YYYY-MM-DD or --all)" >&2
          exit 2
        fi
        target="$1"
        shift
        ;;
    esac
  done

  mkdir -p "$gdir"

  local all_local_dates=()
  local d
  while IFS= read -r d; do
    [ -n "$d" ] && all_local_dates+=("$d")
  done < <(collect_local_dates)

  local total_local="${#all_local_dates[@]}"
  local protected_start_idx="$total_local"
  if [ "$keep_local_days" -gt 0 ]; then
    if [ "$total_local" -gt "$keep_local_days" ]; then
      protected_start_idx=$((total_local - keep_local_days))
    else
      protected_start_idx=0
    fi
  fi

  is_protected_local_date() {
    local check_day="$1"
    local i
    for ((i = protected_start_idx; i < total_local; i++)); do
      if [ "${all_local_dates[$i]}" = "$check_day" ]; then
        return 0
      fi
    done
    return 1
  }

  local target_dates=()
  if [ "$target" = "--all" ]; then
    target_dates=("${all_local_dates[@]:-}")
  else
    if [ ! -d "$LOCAL_ARCHIVE/date=$target" ]; then
      echo "ERROR: Local archive directory not found: $LOCAL_ARCHIVE/date=$target" >&2
      exit 1
    fi
    target_dates=("$target")
  fi

  if [ "${#target_dates[@]}" -eq 0 ] || [ -z "${target_dates[0]:-}" ]; then
    echo "No local archive directories found under $LOCAL_ARCHIVE"
    return 0
  fi

  local pushed=0 skipped=0 pruned=0
  for d in "${target_dates[@]}"; do
    [ -z "$d" ] && continue
    if ! is_completed_day "$d"; then
      echo "SKIP date=$d (trading day not yet completed; wait until after 15:35 IST)"
      skipped=$((skipped + 1))
      continue
    fi

    local local_day_dir="$LOCAL_ARCHIVE/date=$d"
    local dest_tar="$gdir/date=${d}.tar"
    local dest_sha="$gdir/date=${d}.tar.sha256"
    local dest_manifest="$gdir/date=${d}.manifest.sha256"
    local verified=false
    local freshly_pushed=false
    local verify_dir verified_manifest_file
    verify_dir="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-push-verify-${d}.XXXXXX")"
    TMP_PATHS+=("$verify_dir")
    verified_manifest_file="$verify_dir/verified.manifest.sha256"

    local has_any_dest=false
    if [ -e "$dest_tar" ] || [ -e "$dest_sha" ] || [ -e "$dest_manifest" ]; then
      has_any_dest=true
    fi

    if [ "$has_any_dest" = true ] && [ "$force" != true ]; then
      if [ ! -f "$dest_tar" ] || [ ! -f "$dest_sha" ]; then
        echo "ERROR: Incomplete existing archive objects found for date=$d on Drive. Re-run with --force to replace cleanly." >&2
        exit 1
      fi
      if ! verify_one_archive "$d" "$gdir"; then
        echo "ERROR: Existing archive for date=$d failed SHA-256 verification. Re-run with --force to re-upload." >&2
        exit 1
      fi
      if ! verify_tar_matches_local_dir "$dest_tar" "$dest_sha" "$local_day_dir" "$verified_manifest_file"; then
        echo "ERROR: Local directory date=$d differs from existing archive $dest_tar (locally unique or modified shards). Re-run with --force to update archive." >&2
        exit 1
      fi
      echo "ALREADY_ARCHIVED date=$d (SHA-256 and local manifest parity verified)"
      verified=true
    else
      local stage_dir tmp_tar tmp_manifest part_tar tmp_sha part_manifest local_sha copied_sha nonce
      stage_dir="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-archive-${d}.XXXXXX")"
      TMP_PATHS+=("$stage_dir")
      tmp_tar="$stage_dir/date=${d}.tar"
      tmp_manifest="$stage_dir/date=${d}.manifest.sha256"

      echo "Packing date=$d into uncompressed tar..."
      COPYFILE_DISABLE=1 tar -cf "$tmp_tar" --exclude='*.tmp' --exclude='catalog.sqlite*' -C "$LOCAL_ARCHIVE" "date=$d"
      # Derive manifest + tar SHA-256 directly from the immutable packed tar bytes so tar & manifest never drift.
      local_sha="$(write_manifest_and_sha_from_tar "$tmp_tar" "$tmp_manifest")"

      nonce="$$.${RANDOM}"
      part_tar="$gdir/.date=${d}.tar.part.${nonce}"
      tmp_sha="$gdir/.date=${d}.tar.sha256.tmp.${nonce}"
      part_manifest="$gdir/.date=${d}.manifest.sha256.tmp.${nonce}"
      TMP_PATHS+=("$part_tar" "$tmp_sha" "$part_manifest")

      cp "$tmp_tar" "$part_tar"
      copied_sha="$(sha256_of_file "$part_tar")"
      if [ "$copied_sha" != "$local_sha" ]; then
        echo "ERROR: Byte-for-byte SHA-256 mismatch after copying date=$d to Google Drive!" >&2
        rm -rf -- "$part_tar" "$stage_dir"
        exit 1
      fi
      printf '%s  date=%s.tar\n' "$local_sha" "$d" >"$tmp_sha"
      cp "$tmp_manifest" "$part_manifest"

      # If replacing an existing generation, evacuate old generation into .replaced/
      # in reverse commit order (.manifest -> .sha256 -> .tar) BEFORE publishing the new
      # generation (.tar -> .sha256 -> .manifest), so a crash can never leave mixed generations.
      if [ "$has_any_dest" = true ]; then
        local replaced_dir="$gdir/.replaced/push-${d}-${nonce}"
        mkdir -p "$replaced_dir"
        for old_pair in "$dest_manifest:date=${d}.manifest.sha256" "$dest_sha:date=${d}.tar.sha256" "$dest_tar:date=${d}.tar"; do
          local old_src="${old_pair%%:*}"
          local old_name="${old_pair#*:}"
          if [ -e "$old_src" ]; then
            mv -f "$old_src" "$replaced_dir/$old_name"
          fi
        done
      fi

      mv -f "$part_tar" "$dest_tar"
      mv -f "$tmp_sha" "$dest_sha"
      mv -f "$part_manifest" "$dest_manifest"
      rm -rf -- "$stage_dir"

      if ! verify_tar_matches_local_dir "$dest_tar" "$dest_sha" "$local_day_dir" "$verified_manifest_file"; then
        echo "ERROR: Final verification on Google Drive failed for date=$d" >&2
        exit 1
      fi
      verified=true
      freshly_pushed=true
      pushed=$((pushed + 1))
      echo "PUSH_OK date=$d sha256=$local_sha"
    fi

    if [ "$prune_local" = true ] && [ "$verified" = true ]; then
      if is_protected_local_date "$d"; then
        echo "KEEP_LOCAL date=$d (within newest $keep_local_days local days)"
        rm -rf -- "$verify_dir"
        continue
      fi
      if [ "${ARCHIVE_GDRIVE_SKIP_RECORDER_CHECK:-0}" != "1" ] && pgrep -f "daytrader-feed" >/dev/null 2>&1; then
        echo "KEEP_LOCAL date=$d (refusing prune while daytrader-feed recorder is running)"
        rm -rf -- "$verify_dir"
        continue
      fi
      local tmp_count
      tmp_count="$(find "$local_day_dir" -name '*.tmp' 2>/dev/null | wc -l | tr -d ' ')"
      if [ "$tmp_count" != "0" ]; then
        echo "KEEP_LOCAL date=$d (refusing prune: $tmp_count unfinalized .tmp file(s) present)"
        rm -rf -- "$verify_dir"
        continue
      fi
      if [ -n "${ARCHIVE_GDRIVE_RCLONE_REMOTE:-}" ]; then
        # Overwrite verified_manifest_file strictly from the independent cloud stream (never re-read mounted tar).
        if ! verify_remote_rclone_matches_local_dir "$d" "$ARCHIVE_GDRIVE_RCLONE_REMOTE" "$local_day_dir" "$verified_manifest_file"; then
          echo "KEEP_LOCAL date=$d (independent rclone cloud verification failed for $ARCHIVE_GDRIVE_RCLONE_REMOTE)"
          rm -rf -- "$verify_dir"
          continue
        fi
      elif is_cloudstorage_mount "$gdir" && [ "$allow_unconfirmed_mount_prune" != true ]; then
        echo "KEEP_LOCAL date=$d (Google Drive mount uploads asynchronously; verify via ARCHIVE_GDRIVE_RCLONE_REMOTE or pass --allow-unconfirmed-mount-prune once synced; freshly_pushed=$freshly_pushed)"
        rm -rf -- "$verify_dir"
        continue
      fi
      local prune_reason=""
      if prune_reason="$(prune_verified_local_dir "$local_day_dir" "$verified_manifest_file")"; then
        pruned=$((pruned + 1))
        echo "PRUNED_LOCAL date=$d (verified archive + manifest parity)"
      else
        echo "KEEP_LOCAL date=$d (refusing prune: ${prune_reason:-local_dir_mutated})"
      fi
    fi
    rm -rf -- "$verify_dir"
  done

  echo "ARCHIVE_PUSH_DONE pushed=$pushed skipped=$skipped pruned=$pruned keep_local_days=$keep_local_days"
}

cmd_pull() {
  local gdir="$1"
  shift || true
  local target=""
  local force=false

  while [ "$#" -gt 0 ]; do
    case "$1" in
      --all)
        target="--all"
        shift
        ;;
      --force)
        force=true
        shift
        ;;
      -*)
        echo "ERROR: Unknown option for pull: $1" >&2
        exit 2
        ;;
      *)
        if ! is_valid_date "$1"; then
          echo "ERROR: Invalid date '$1' (expected YYYY-MM-DD or --all)" >&2
          exit 2
        fi
        target="$1"
        shift
        ;;
    esac
  done

  if [ -z "$target" ]; then
    echo "ERROR: pull requires a date (YYYY-MM-DD) or --all" >&2
    exit 2
  fi
  if [ ! -d "$gdir" ]; then
    echo "ERROR: Google Drive archive directory does not exist: $gdir" >&2
    exit 1
  fi

  mkdir -p "$LOCAL_ARCHIVE"

  local dates=()
  local d
  if [ "$target" = "--all" ]; then
    while IFS= read -r d; do
      [ -n "$d" ] && dates+=("$d")
    done < <(collect_remote_dates "$gdir")
  else
    dates+=("$target")
  fi

  if [ "${#dates[@]}" -eq 0 ]; then
    echo "No archives found to pull in: $gdir"
    return 0
  fi

  local pulled=0 skipped=0
  for d in "${dates[@]}"; do
    local dest_dir="$LOCAL_ARCHIVE/date=$d"
    if [ -d "$dest_dir" ] && [ "$force" != true ]; then
      echo "SKIP_LOCAL date=$d (already exists locally; pass --force to overwrite)"
      skipped=$((skipped + 1))
      continue
    fi

    local src_tar="$gdir/date=${d}.tar"
    local src_sha="$gdir/date=${d}.tar.sha256"
    local src_manifest="$gdir/date=${d}.manifest.sha256"
    if [ ! -f "$src_tar" ] || [ ! -f "$src_sha" ]; then
      echo "ERROR: Refusing to extract missing archive or checksum for date=$d" >&2
      exit 1
    fi

    # Stage tar + checksum locally ONCE so verification and extraction inspect identical bytes (no TOCTOU).
    local stage_dir staged_tar staged_sha staged_manifest extract_dir backup_dir
    stage_dir="$(mktemp -d "$LOCAL_ARCHIVE/.pull-${d}.XXXXXX")"
    TMP_PATHS+=("$stage_dir")
    staged_tar="$stage_dir/date=${d}.tar"
    staged_sha="$stage_dir/date=${d}.tar.sha256"
    staged_manifest="$stage_dir/date=${d}.manifest.sha256"
    extract_dir="$stage_dir/extracted"
    mkdir -p "$extract_dir"

    cp "$src_tar" "$staged_tar"
    cp "$src_sha" "$staged_sha"
    if [ -f "$src_manifest" ]; then
      cp "$src_manifest" "$staged_manifest"
    fi

    if ! verify_one_archive "$d" "$stage_dir"; then
      echo "ERROR: Refusing to extract unverified archive for date=$d" >&2
      exit 1
    fi

    "$PYTHON_BIN" - "$staged_tar" "$extract_dir" "date=$d" <<'PY'
import pathlib, shutil, sys, tarfile

tar_path = pathlib.Path(sys.argv[1])
extract_root = pathlib.Path(sys.argv[2]).resolve()
expected_prefix = sys.argv[3]

with tarfile.open(tar_path, "r") as tf:
    for m in tf.getmembers():
        if m.issym() or m.islnk() or not (m.isdir() or m.isreg()):
            print(f"unsafe_tar_member_type={m.name}", file=sys.stderr)
            sys.exit(1)
        rel = pathlib.PurePosixPath(m.name)
        if rel.is_absolute() or ".." in rel.parts or not rel.parts or rel.parts[0] != expected_prefix:
            print(f"unsafe_tar_member_path={m.name}", file=sys.stderr)
            sys.exit(1)
        dest = (extract_root / pathlib.Path(*rel.parts)).resolve()
        try:
            dest.relative_to(extract_root)
        except ValueError:
            print(f"tar_path_escape={m.name}", file=sys.stderr)
            sys.exit(1)
        if m.isdir():
            dest.mkdir(parents=True, exist_ok=True)
        else:
            dest.parent.mkdir(parents=True, exist_ok=True)
            src = tf.extractfile(m)
            if src is None:
                print(f"unreadable_tar_member={m.name}", file=sys.stderr)
                sys.exit(1)
            with src, dest.open("wb") as out:
                shutil.copyfileobj(src, out, 1024 * 1024)
PY
    if [ ! -d "$extract_dir/date=$d" ]; then
      echo "ERROR: Archive date=${d}.tar did not extract expected directory date=$d" >&2
      exit 1
    fi
    if [ -f "$staged_manifest" ]; then
      if ! verify_extracted_against_manifest "$extract_dir/date=$d" "$staged_manifest"; then
        echo "ERROR: Extracted files for date=$d did not match manifest" >&2
        exit 1
      fi
    fi

    # Perform the swap under an exclusive per-date flock using POSIX os.rename (never shell mv,
    # which would silently nest date=$d inside an existing dest_dir on concurrent pulls).
    "$PYTHON_BIN" - "$LOCAL_ARCHIVE/.pull-lock-${d}.lock" "$extract_dir/date=$d" "$dest_dir" "$force" <<'PY'
import fcntl, os, pathlib, shutil, signal, sys, tempfile

lock_path = pathlib.Path(sys.argv[1])
staged_src = pathlib.Path(sys.argv[2])
dest_dir = pathlib.Path(sys.argv[3])
force_flag = sys.argv[4] == "true"

with lock_path.open("a+", encoding="utf-8") as lock_fh:
    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
    if dest_dir.exists() and not force_flag:
        sys.exit(0)
    backup_dir = pathlib.Path(
        tempfile.mkdtemp(prefix=f".pull-backup-{dest_dir.name}-", dir=str(dest_dir.parent))
    )
    backup_dir.rmdir()

    def _restore() -> None:
        if backup_dir.exists() and not dest_dir.exists():
            try:
                os.rename(backup_dir, dest_dir)
            except OSError:
                pass

    def _sig_handler(signum, _frame):
        _restore()
        sys.exit(128 + signum)

    old_term = signal.signal(signal.SIGTERM, _sig_handler)
    old_int = signal.signal(signal.SIGINT, _sig_handler)
    old_hup = signal.signal(signal.SIGHUP, _sig_handler)
    try:
        if dest_dir.exists():
            os.rename(dest_dir, backup_dir)
        # os.rename raises OSError (EEXIST/ENOTEMPTY) if dest_dir was somehow recreated; never nests!
        os.rename(staged_src, dest_dir)
    except BaseException:
        _restore()
        raise
    finally:
        signal.signal(signal.SIGTERM, old_term)
        signal.signal(signal.SIGINT, old_int)
        signal.signal(signal.SIGHUP, old_hup)

    if backup_dir.exists():
        shutil.rmtree(backup_dir, ignore_errors=True)
PY
    rm -rf -- "$stage_dir"
    pulled=$((pulled + 1))
    echo "PULL_OK date=$d -> $dest_dir"
  done

  echo "ARCHIVE_PULL_DONE pulled=$pulled skipped=$skipped"
}

main() {
  if [ "$#" -lt 1 ]; then
    usage >&2
    exit 2
  fi
  local subcmd="$1"
  shift

  case "$subcmd" in
    -h|--help|help)
      usage
      return 0
      ;;
  esac

  local gdir
  gdir="$(resolve_gdrive_dir)"

  case "$subcmd" in
    status) cmd_status "$gdir" "$@" ;;
    list)   cmd_list "$gdir" "$@" ;;
    verify) cmd_verify "$gdir" "$@" ;;
    push)   cmd_push "$gdir" "$@" ;;
    pull)   cmd_pull "$gdir" "$@" ;;
    *)
      echo "ERROR: Unknown subcommand '$subcmd'" >&2
      usage >&2
      exit 2
      ;;
  esac
}

main "$@"
