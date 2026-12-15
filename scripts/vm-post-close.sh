#!/usr/bin/env bash
# Automated post-close pipeline for the GCP Mumbai VM (`daytrader-recorder`).
# Scheduled Mon-Fri 15:35 IST via systemd `daytrader-post-close.timer`:
#   1. Skips cleanly if no session data exists for target date (holiday/closed).
#   2. Waits up to 90s for `daytrader-feed` to exit and all `.tmp` shards to finalize.
#   3. FIRST packs `date=YYYY-MM-DD` into one uncompressed `.tar` + `.tar.sha256` +
#      `.manifest.sha256` and uploads + verifies them on Google Drive via sandboxed
#      `rclone` (`scope=drive.file`) — guaranteeing the raw archive is safely in Drive
#      within ~1 min of close regardless of audit runtime.
#   4. Runs `post-session-audit` (`--max-workers 2`, low-RAM streaming parse <80 MB,
#      batched WAL, immediate per-strategy scratch pruning) and uploads lightweight
#      `audits/*.json` summaries + calibration/status snapshots to Google Drive.
#   5. Prunes VM `date=*` folders older than `KEEP_VM_DAYS` ONLY after streaming the
#      remote `.tar` back from Google Drive and verifying BOTH its SHA-256 against
#      remote `.tar.sha256` AND exact per-file SHA-256 manifest parity with the
#      current finalized local folder (0 `.tmp` files, 0 missing/extra/changed shards).
#
# Strictly paper-only (`live_execution_enabled = false`). Never logs tokens/secrets.
set -euo pipefail

REPO_ROOT="${DAYTRADER_REPO_ROOT:-$HOME/ai-daytrader}"
ARCHIVE_ROOT="${DAYTRADER_ARCHIVE_ROOT:-$REPO_ROOT/data/archive}"
RCLONE_REMOTE="${DAYTRADER_RCLONE_REMOTE:-gdrive:ai-daytrader-archive}"
RCLONE_BIN="${DAYTRADER_RCLONE_BIN:-rclone}"
PYTHON_BIN="${DAYTRADER_PYTHON_BIN:-python3}"
KEEP_VM_DAYS="${DAYTRADER_KEEP_VM_DAYS:-5}"
BATCH_SIZE="${DAYTRADER_OFFLINE_BATCH_SIZE:-2000}"
MAX_WORKERS="${DAYTRADER_AUDIT_MAX_WORKERS:-2}"
TARGET_DATE=""
SKIP_AUDIT=false
for arg in "$@"; do
  case "$arg" in
    --skip-audit) SKIP_AUDIT=true ;;
    *) TARGET_DATE="$arg" ;;
  esac
done
if [ -z "$TARGET_DATE" ]; then
  TARGET_DATE="$(TZ=Asia/Kolkata date +%Y-%m-%d)"
fi

if ! [[ "$TARGET_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "ERROR: Invalid target date '$TARGET_DATE' (expected YYYY-MM-DD)" >&2
  exit 2
fi
if ! [[ "$KEEP_VM_DAYS" =~ ^[0-9]+$ ]]; then
  echo "ERROR: DAYTRADER_KEEP_VM_DAYS must be a non-negative integer (got '$KEEP_VM_DAYS')" >&2
  exit 2
fi

TMP_PATHS=()
CLEANUP_DONE=false
SCRIPT_SUCCEEDED=false

notify_alert() {
  if [ -z "${DAYTRADER_TELEGRAM_BOT_TOKEN:-}" ] && [ -z "${DAYTRADER_ALERT_WEBHOOK_URL:-}" ]; then
    return 0
  fi
  local severity="$1"
  local event="$2"
  local title="$3"
  local body="$4"
  local dedupe_key="$5"
  local cooldown_sec="${6:-300}"
  shift 6 || true
  PYTHONPATH="$REPO_ROOT/src" "$PYTHON_BIN" -m daytrader.cli send-alert \
    "--severity=$severity" \
    "--event=$event" \
    "--title=$title" \
    "--body=$body" \
    "--dedupe-key=$dedupe_key" \
    "--cooldown-sec=$cooldown_sec" \
    "$@" >/dev/null 2>&1 || true
}

cleanup() {
  local exit_rc="${1:-$?}"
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
  if [ "$SCRIPT_SUCCEEDED" != true ] && [ "$exit_rc" -ne 0 ]; then
    notify_alert "CRITICAL" "post_close_failed" "Post-close job failed ($TARGET_DATE)" "The daily backup and audit job stopped unexpectedly (exit code $exit_rc). Check Mumbai VM logs." "post_close_failed:$TARGET_DATE" 300 || true
  fi
}
cleanup_signal() {
  local sig_rc="$1"
  cleanup "$sig_rc" || true
  exit "$sig_rc"
}
trap 'cleanup $?' EXIT
trap 'cleanup_signal 130' INT
trap 'cleanup_signal 143' TERM
trap 'cleanup_signal 129' HUP

sha256_of_file() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print $1}'
  else
    "$PYTHON_BIN" -c 'import hashlib, pathlib, sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$file"
  fi
}

# Retry transient rclone failures (including Google Drive fs.NewFs 403 rateLimitExceeded
# bursts that rclone's built-in --retries does not retry during destination initialization).
rclone_retry() {
  local delays_raw="${DAYTRADER_RCLONE_RETRY_DELAYS:-5 15 30}"
  local -a delays=()
  read -r -a delays <<<"$delays_raw"
  local attempt=0
  while true; do
    local rc=0
    "$RCLONE_BIN" "$@" || rc=$?
    if [ "$rc" -eq 0 ]; then
      return 0
    fi
    if [ "$attempt" -ge "${#delays[@]}" ]; then
      return "$rc"
    fi
    local wait_s="${delays[$attempt]}"
    attempt=$((attempt + 1))
    echo "WARNING: rclone ${1:-cmd} failed (rc=$rc); retrying in ${wait_s}s (attempt $((attempt + 1))/$(( ${#delays[@]} + 1 )))" >&2
    sleep "$wait_s"
  done
}

# Capture stdout of an rclone command atomically per attempt so partial output from a failed
# attempt can never concatenate with a later retry.
rclone_retry_to_file() {
  local out_file="$1"
  shift
  local delays_raw="${DAYTRADER_RCLONE_RETRY_DELAYS:-5 15 30}"
  local -a delays=()
  read -r -a delays <<<"$delays_raw"
  local attempt=0
  local tmp_out="${out_file}.attempt.$$"
  while true; do
    local rc=0
    rm -f -- "$tmp_out"
    "$RCLONE_BIN" "$@" >"$tmp_out" || rc=$?
    if [ "$rc" -eq 0 ]; then
      mv -f "$tmp_out" "$out_file"
      return 0
    fi
    rm -f -- "$tmp_out"
    if [ "$attempt" -ge "${#delays[@]}" ]; then
      return "$rc"
    fi
    local wait_s="${delays[$attempt]}"
    attempt=$((attempt + 1))
    echo "WARNING: rclone ${1:-cmd} failed (rc=$rc); retrying in ${wait_s}s (attempt $((attempt + 1))/$(( ${#delays[@]} + 1 )))" >&2
    sleep "$wait_s"
  done
}

# Idempotent server-side moveto: if an earlier attempt succeeded server-side right before a
# client timeout, treat missing source + present destination as already moved.
rclone_moveto_idempotent() {
  local src="$1"
  local dst="$2"
  shift 2
  if rclone_retry moveto "$src" "$dst" "$@"; then
    return 0
  fi
  local src_exists=false dst_exists=false
  if [ -n "$("$RCLONE_BIN" lsf "$src" 2>/dev/null || true)" ]; then
    src_exists=true
  fi
  if [ -n "$("$RCLONE_BIN" lsf "$dst" 2>/dev/null || true)" ]; then
    dst_exists=true
  fi
  if [ "$src_exists" = false ] && [ "$dst_exists" = true ]; then
    echo "INFO: rclone moveto $src -> $dst already completed on prior attempt" >&2
    return 0
  fi
  return 1
}

write_local_manifest() {
  local day_dir="$1"
  local out_manifest="$2"
  "$PYTHON_BIN" - "$day_dir" "$out_manifest" <<'PY'
import hashlib, pathlib, sys

day_dir = pathlib.Path(sys.argv[1])
out_path = pathlib.Path(sys.argv[2])
entries = []
for p in sorted(day_dir.rglob("*")):
    if not p.is_file():
        continue
    name = p.name
    if name.endswith(".tmp") or name.startswith("catalog.sqlite"):
        continue
    rel = f"{day_dir.name}/{p.relative_to(day_dir).as_posix()}"
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    entries.append(f"{h.hexdigest()}  {rel}\n")
if not entries:
    raise SystemExit("ERROR: Refusing to build empty archive manifest")
out_path.write_text("".join(entries), encoding="utf-8")
PY
}

write_manifest_and_sha_from_tar() {
  local tar_path="$1"
  local out_sha="$2"
  local out_manifest="$3"
  local tar_name="$4"
  "$PYTHON_BIN" - "$tar_path" "$out_sha" "$out_manifest" "$tar_name" <<'PY'
import hashlib, pathlib, sys, tarfile

tar_path = pathlib.Path(sys.argv[1])
out_sha = pathlib.Path(sys.argv[2])
out_manifest = pathlib.Path(sys.argv[3])
tar_name = sys.argv[4]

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
tar_sha = reader.hasher.hexdigest()
out_sha.write_text(f"{tar_sha}  {tar_name}\n", encoding="utf-8")
out_manifest.write_text(
    "".join(f"{entries[k]}  {k}\n" for k in sorted(entries.keys())),
    encoding="utf-8",
)
print(tar_sha)
PY
}

# Quarantine-then-verify atomic pruner:
#   1. Atomically renames `date=YYYY-MM-DD` to a unique same-filesystem quarantine dir so NO live
#      writer/recorder targeting `date=YYYY-MM-DD` can replace or add a single inode during hashing.
#   2. Verifies zero `.tmp` files, zero symlinks, and 100% SHA-256 parity with `verified_manifest`.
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
            restore_quarantine("unexpected_symlink_in_archive_dir")
        if not p.is_file():
            continue
        if p.name.endswith(".tmp"):
            restore_quarantine("unfinalized_tmp_files")
        if p.name.startswith("catalog.sqlite"):
            continue
        rel = f"{orig_name}/{p.relative_to(quarantine_dir).as_posix()}"
        if rel not in expected:
            restore_quarantine("local_dir_mutated_during_verify")
        h = hashlib.sha256()
        with p.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        if h.hexdigest() != expected[rel]:
            restore_quarantine("local_dir_mutated_during_verify")
        live_hashes[rel] = h.hexdigest()

    if set(live_hashes.keys()) != set(expected.keys()):
        restore_quarantine("local_dir_mutated_during_verify")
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

# Single-pass streaming read-back verification of remote tar against remote .tar.sha256,
# remote .manifest.sha256, AND current finalized local files (zero extra disk).
# Writes the verified manifest to $3 on success.
verify_remote_archive_for_prune() {
  local old_date="$1"
  local local_dir="$2"
  local out_verified_manifest="$3"
  local verify_tmp
  verify_tmp="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-verify-${old_date}.XXXXXX")"
  TMP_PATHS+=("$verify_tmp")

  local remote_sha_file="$verify_tmp/remote.tar.sha256"
  local remote_manifest_file="$verify_tmp/remote.manifest.sha256"
  local local_manifest_file="$verify_tmp/local.manifest.sha256"

  if ! "$RCLONE_BIN" cat "$RCLONE_REMOTE/date=${old_date}.tar.sha256" >"$remote_sha_file" 2>/dev/null; then
    echo "missing_remote_tar_sha256"
    rm -rf -- "$verify_tmp"
    return 1
  fi
  if ! "$RCLONE_BIN" cat "$RCLONE_REMOTE/date=${old_date}.manifest.sha256" >"$remote_manifest_file" 2>/dev/null; then
    echo "missing_remote_manifest_sha256"
    rm -rf -- "$verify_tmp"
    return 1
  fi
  if ! write_local_manifest "$local_dir" "$local_manifest_file" 2>/dev/null; then
    echo "empty_local_manifest"
    rm -rf -- "$verify_tmp"
    return 1
  fi
  if ! cmp -s "$local_manifest_file" "$remote_manifest_file"; then
    echo "local_vs_remote_manifest_mismatch"
    rm -rf -- "$verify_tmp"
    return 1
  fi

  local reason_file="$verify_tmp/reason.txt"
  local verify_py="$verify_tmp/verify_stream.py"
  cat >"$verify_py" <<'PY'
import hashlib, pathlib, re, sys, tarfile

sha_text = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").strip()
parts = sha_text.split()
if not parts or not re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]):
    print("malformed_remote_tar_sha256")
    sys.exit(1)
expected_tar_sha = parts[0].lower()

expected_manifest = {}
for line in pathlib.Path(sys.argv[2]).read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    digest, rel = line.split("  ", 1)
    expected_manifest[rel] = digest.lower()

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
                print("duplicate_tar_member")
                sys.exit(1)
            fobj = tf.extractfile(member)
            if fobj is None:
                print("unreadable_tar_member")
                sys.exit(1)
            mh = hashlib.sha256()
            for chunk in iter(lambda: fobj.read(1024 * 1024), b""):
                mh.update(chunk)
            tar_manifest[rel] = mh.hexdigest()
    # Drain any trailing tar zero-padding blocks so the full file SHA-256 is computed.
    while reader.read(1024 * 1024):
        pass
except Exception:
    # Drain remaining stream so upstream rclone does not abort with SIGPIPE before we report corrupt tar.
    try:
        while reader.read(1024 * 1024):
            pass
    except Exception:
        pass
    print("corrupt_remote_tar_stream")
    sys.exit(1)

if reader.total == 0:
    print("empty_remote_tar_stream")
    sys.exit(1)
if reader.hasher.hexdigest() != expected_tar_sha:
    print("remote_tar_sha256_mismatch")
    sys.exit(1)
if tar_manifest != expected_manifest:
    print("remote_tar_contents_mismatch_local_manifest")
    sys.exit(1)
sys.exit(0)
PY

  set +e
  "$RCLONE_BIN" cat "$RCLONE_REMOTE/date=${old_date}.tar" 2>/dev/null \
    | "$PYTHON_BIN" "$verify_py" "$remote_sha_file" "$local_manifest_file" >"$reason_file"
  local pipe_rc=("${PIPESTATUS[@]}")
  set -e
  local reason=""
  [ -f "$reason_file" ] && reason="$(tr -d '\r\n' <"$reason_file")"

  if [ "${pipe_rc[0]}" -ne 0 ]; then
    rm -rf -- "$verify_tmp"
    echo "${reason:-rclone_cat_tar_failed}"
    return 1
  fi
  if [ "${pipe_rc[1]}" -ne 0 ]; then
    rm -rf -- "$verify_tmp"
    echo "${reason:-remote_tar_verification_failed}"
    return 1
  fi
  cp "$remote_manifest_file" "$out_verified_manifest"
  rm -rf -- "$verify_tmp"
  return 0
}

DAY_DIR="$ARCHIVE_ROOT/date=$TARGET_DATE"
if [ ! -d "$DAY_DIR" ]; then
  echo "POST_CLOSE_SKIP date=$TARGET_DATE reason=no_archive_dir"
  exit 0
fi

# Guard: require at least one option-chain snapshot, finalized tick shard, or finalized raw shard.
FIRST_SHARD="$(find "$DAY_DIR" -maxdepth 2 -type f \( -name '*option_chain*.jsonl*' -o -name 'ws_ticks-*.jsonl*' -o -name 'upstox_v3-*.jsonl*' \) -print -quit 2>/dev/null || true)"
if [ -z "$FIRST_SHARD" ]; then
  echo "POST_CLOSE_SKIP date=$TARGET_DATE reason=empty_archive_dir"
  exit 0
fi

# Wait up to 90s while daytrader-feed is still running. Once daytrader-feed is NOT running,
# quarantine any orphaned crash `.tmp` files so finalized shards still get backed up and audited.
if [ "${DAYTRADER_SKIP_FEED_WAIT:-0}" != "1" ]; then
  for i in $(seq 1 30); do
    FEED_RUNNING=false
    if pgrep -x "daytrader-feed" >/dev/null 2>&1; then
      FEED_RUNNING=true
    elif [ -f "$REPO_ROOT/data/runtime/feed-daemon-status.json" ]; then
      if "$PYTHON_BIN" - "$REPO_ROOT/data/runtime/feed-daemon-status.json" <<'PY'
import json, os, pathlib, sys
p = pathlib.Path(sys.argv[1])
try:
    d = json.loads(p.read_text(encoding="utf-8"))
except Exception:
    sys.exit(1)
state = str(d.get("state") or "")
pid = d.get("pid")
if state not in ("collecting", "collecting_rest_degraded"):
    sys.exit(1)
try:
    os.kill(int(pid), 0)
    sys.exit(0)
except Exception:
    sys.exit(1)
PY
      then
        FEED_RUNNING=true
      fi
    fi
    TMP_COUNT="$(find "$DAY_DIR" -name '*.tmp' 2>/dev/null | wc -l | tr -d ' ')"
    if [ "$FEED_RUNNING" = false ]; then
      if [ "$TMP_COUNT" != "0" ]; then
        ORPHAN_DIR="$ARCHIVE_ROOT/.orphaned-tmp/$TARGET_DATE"
        mkdir -p "$ORPHAN_DIR"
        while IFS= read -r tmpf; do
          [ -n "$tmpf" ] && mv "$tmpf" "$ORPHAN_DIR/$(basename "$tmpf").$$" 2>/dev/null || true
        done < <(find "$DAY_DIR" -name '*.tmp' 2>/dev/null)
        echo "QUARANTINED_ORPHAN_TMP date=$TARGET_DATE count=$TMP_COUNT dir=$ORPHAN_DIR" >&2
      fi
      break
    fi
    if [ "$i" -eq 30 ]; then
      echo "ERROR: Timed out waiting for running recorder to exit (running=$FEED_RUNNING tmp=$TMP_COUNT)" >&2
      exit 1
    fi
    sleep 3
  done
fi

cd "$REPO_ROOT"

# Serialize post-close Drive publish per target date so overlapping runs cannot race.
POST_CLOSE_LOCK_DIR="$REPO_ROOT/data/runtime"
mkdir -p "$POST_CLOSE_LOCK_DIR"
POST_CLOSE_LOCK_FILE="$POST_CLOSE_LOCK_DIR/vm-post-close-${TARGET_DATE}.lock"
if command -v flock >/dev/null 2>&1; then
  exec 9>"$POST_CLOSE_LOCK_FILE"
  if ! flock -n 9; then
    echo "ERROR: Another vm-post-close run is already active for date=$TARGET_DATE" >&2
    exit 1
  fi
fi

RCLONE_READY=false
REMOTE_NAME="${RCLONE_REMOTE%%:*}"
if command -v "$RCLONE_BIN" >/dev/null 2>&1; then
  REMOTES="$("$RCLONE_BIN" listremotes 2>/dev/null || true)"
  if printf '%s\n' "$REMOTES" | awk -v target="${REMOTE_NAME}:" 'BEGIN{ok=0} $0==target{ok=1} END{exit(ok?0:1)}'; then
    RCLONE_READY=true
  fi
fi

SHA_HEX="skipped"
if [ "$RCLONE_READY" = true ]; then
  STAGE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-post-close.XXXXXX")"
  TMP_PATHS+=("$STAGE_DIR")

  TAR_NAME="date=$TARGET_DATE.tar"
  SHA_NAME="date=$TARGET_DATE.tar.sha256"
  MANIFEST_NAME="date=$TARGET_DATE.manifest.sha256"
  TAR_PATH="$STAGE_DIR/$TAR_NAME"
  SHA_PATH="$STAGE_DIR/$SHA_NAME"
  MANIFEST_PATH="$STAGE_DIR/$MANIFEST_NAME"

  echo "=== [1/4] PACK, MANIFEST & HASH $TAR_NAME ==="
  COPYFILE_DISABLE=1 tar -cf "$TAR_PATH" -C "$ARCHIVE_ROOT" --exclude='*.tmp' --exclude='catalog.sqlite*' "date=$TARGET_DATE"
  # Derive BOTH .tar.sha256 and .manifest.sha256 directly from the immutable packed tar bytes.
  SHA_HEX="$(write_manifest_and_sha_from_tar "$TAR_PATH" "$SHA_PATH" "$MANIFEST_PATH" "$TAR_NAME")"

  echo "=== [2/4] UPLOAD & VERIFY RAW ARCHIVE ON GOOGLE DRIVE ($RCLONE_REMOTE) ==="
  EXISTING_MANIFEST="$STAGE_DIR/existing.manifest.sha256"
  REMOTE_LIST="$STAGE_DIR/remote_existing.txt"
  SKIP_UPLOAD=false
  REMOTE_HAS_EXISTING=false
  if ! rclone_retry_to_file "$REMOTE_LIST" lsf "$RCLONE_REMOTE" --files-only --include "$TAR_NAME" --include "$SHA_NAME" --include "$MANIFEST_NAME" 2>/dev/null; then
    echo "ERROR: Failed to inspect remote archive state for date=$TARGET_DATE (refusing blind overwrite)" >&2
    exit 1
  fi
  if [ -s "$REMOTE_LIST" ]; then
    REMOTE_HAS_EXISTING=true
    if ! "$RCLONE_BIN" cat "$RCLONE_REMOTE/$MANIFEST_NAME" >"$EXISTING_MANIFEST" 2>/dev/null || [ ! -s "$EXISTING_MANIFEST" ]; then
      if [ "${DAYTRADER_ALLOW_OVERWRITE_REMOTE:-0}" != "1" ]; then
        echo "ERROR: Existing remote archive objects found for date=$TARGET_DATE but manifest could not be read (refusing blind overwrite)" >&2
        exit 1
      fi
    else
      if cmp -s "$EXISTING_MANIFEST" "$MANIFEST_PATH"; then
        # Local and remote manifests are identical: verify existing remote tar before skipping re-upload.
        VERIFY_EXISTING_OUT="$STAGE_DIR/verified_existing.manifest"
        if verify_remote_archive_for_prune "$TARGET_DATE" "$DAY_DIR" "$VERIFY_EXISTING_OUT" >/dev/null; then
          echo "REMOTE_ALREADY_VERIFIED date=$TARGET_DATE (skipping redundant overwrite)"
          SKIP_UPLOAD=true
        fi
      elif [ "${DAYTRADER_ALLOW_OVERWRITE_REMOTE:-0}" != "1" ]; then
        # Enforce strict set-subset check: local archive must contain EVERY file present in remote manifest.
        if ! "$PYTHON_BIN" - "$EXISTING_MANIFEST" "$MANIFEST_PATH" <<'PY'
import pathlib, re, sys

def load_keys(p):
    out = set()
    for line in pathlib.Path(p).read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        parts = line.split("  ", 1)
        if len(parts) != 2 or not re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]) or not parts[1]:
            print(f"malformed_manifest={p}", file=sys.stderr)
            sys.exit(1)
        out.add(parts[1])
    if not out:
        print(f"empty_manifest={p}", file=sys.stderr)
        sys.exit(1)
    return out

remote_keys = load_keys(sys.argv[1])
local_keys = load_keys(sys.argv[2])
missing = sorted(remote_keys - local_keys)
if missing:
    print(f"missing_from_local={len(missing)} first={missing[0]}", file=sys.stderr)
    sys.exit(1)
PY
        then
          echo "ERROR: Refusing to overwrite fuller remote archive date=$TARGET_DATE (local missing files present in remote manifest)" >&2
          exit 1
        fi
      fi
    fi
  fi

  if [ "$SKIP_UPLOAD" != true ]; then
    REMOTE_STAGE="$RCLONE_REMOTE/.staging/post-close-${TARGET_DATE}-$$"
    rclone_retry copyto "$TAR_PATH" "$REMOTE_STAGE/$TAR_NAME" --retries 3 --low-level-retries 5
    rclone_retry copyto "$SHA_PATH" "$REMOTE_STAGE/$SHA_NAME" --retries 3 --low-level-retries 5
    rclone_retry copyto "$MANIFEST_PATH" "$REMOTE_STAGE/$MANIFEST_NAME" --retries 3 --low-level-retries 5
    rclone_retry check "$STAGE_DIR" "$REMOTE_STAGE" --include "$TAR_NAME" --include "$SHA_NAME" --include "$MANIFEST_NAME" --one-way

    # If replacing an existing remote generation, evacuate old generation into .replaced/
    # in reverse commit order (.manifest -> .sha256 -> .tar) BEFORE publishing the new generation
    # (.tar -> .sha256 -> .manifest), so a crash can NEVER leave mixed tar + checksum generations.
    if [ "$REMOTE_HAS_EXISTING" = true ]; then
      REMOTE_REPLACED="$RCLONE_REMOTE/.replaced/post-close-${TARGET_DATE}-$$"
      for old_obj in "$MANIFEST_NAME" "$SHA_NAME" "$TAR_NAME"; do
        if grep -Fxq "$old_obj" "$REMOTE_LIST"; then
          rclone_moveto_idempotent "$RCLONE_REMOTE/$old_obj" "$REMOTE_REPLACED/$old_obj" --retries 3 --low-level-retries 5
        fi
      done
    fi

    # Publish via server-side moveto with .manifest.sha256 written LAST as the commit marker.
    rclone_moveto_idempotent "$REMOTE_STAGE/$TAR_NAME" "$RCLONE_REMOTE/$TAR_NAME" --retries 3 --low-level-retries 5
    rclone_moveto_idempotent "$REMOTE_STAGE/$SHA_NAME" "$RCLONE_REMOTE/$SHA_NAME" --retries 3 --low-level-retries 5
    rclone_moveto_idempotent "$REMOTE_STAGE/$MANIFEST_NAME" "$RCLONE_REMOTE/$MANIFEST_NAME" --retries 3 --low-level-retries 5

    # Confirm remote sidecars read back identically right after publish (captured cleanly per attempt).
    VERIFY_SHA_DL="$STAGE_DIR/verify_remote.sha256"
    VERIFY_MAN_DL="$STAGE_DIR/verify_remote.manifest"
    if ! rclone_retry_to_file "$VERIFY_SHA_DL" cat "$RCLONE_REMOTE/$SHA_NAME" || ! cmp -s "$VERIFY_SHA_DL" "$SHA_PATH"; then
      echo "ERROR: Remote sidecar $SHA_NAME did not match uploaded checksum" >&2
      exit 1
    fi
    if ! rclone_retry_to_file "$VERIFY_MAN_DL" cat "$RCLONE_REMOTE/$MANIFEST_NAME" || ! cmp -s "$VERIFY_MAN_DL" "$MANIFEST_PATH"; then
      echo "ERROR: Remote sidecar $MANIFEST_NAME did not match uploaded manifest" >&2
      exit 1
    fi
  fi
  rm -rf -- "$STAGE_DIR"
else
  echo "WARNING: rclone remote '${REMOTE_NAME}:' not configured; skipping raw archive upload." >&2
fi

if [ "$SKIP_AUDIT" = true ]; then
  echo "=== [3/4] POST-SESSION AUDIT SKIPPED (--skip-audit) ==="
else
  echo "=== [3/4] POST-SESSION AUDIT date=$TARGET_DATE (max_workers=$MAX_WORKERS batch=$BATCH_SIZE) ==="
  PYTHONPATH=src "$PYTHON_BIN" -m daytrader.cli post-session-audit \
    --archive "$ARCHIVE_ROOT" \
    --date "$TARGET_DATE" \
    --max-workers "$MAX_WORKERS" \
    --offline-batch-size "$BATCH_SIZE"
fi

AUDIT_JSON="$REPO_ROOT/data/research/post-session-audits/audit-$TARGET_DATE.json"
FNO_CAL_JSON="$REPO_ROOT/data/research/index-fno-calibration-audit.json"
SENSEX_FNO_CAL_JSON="$REPO_ROOT/data/research/sensex-fno-calibration-audit.json"
FRICTION_JSON="$REPO_ROOT/data/research/friction-audit.json"
STATUS_JSON="$REPO_ROOT/data/runtime/feed-daemon-status.json"

PRUNED=0
if [ "$RCLONE_READY" = true ]; then
  if [ "$SKIP_AUDIT" = true ]; then
    echo "=== [4/4] UPLOAD RECORDER STATUS & PRUNE VERIFIED OLD VM ARCHIVES (KEEP NEWEST $KEEP_VM_DAYS DAYS; AUDIT UPLOADS SKIPPED) ==="
  else
    echo "=== [4/4] UPLOAD AUDIT SUMMARIES & PRUNE VERIFIED OLD VM ARCHIVES (KEEP NEWEST $KEEP_VM_DAYS DAYS) ==="
    [ -f "$AUDIT_JSON" ] && rclone_retry copyto "$AUDIT_JSON" "$RCLONE_REMOTE/audits/audit-$TARGET_DATE.json" --retries 3
    [ -f "$FNO_CAL_JSON" ] && rclone_retry copyto "$FNO_CAL_JSON" "$RCLONE_REMOTE/audits/index-fno-calibration-audit.json" --retries 3
    [ -f "$SENSEX_FNO_CAL_JSON" ] && rclone_retry copyto "$SENSEX_FNO_CAL_JSON" "$RCLONE_REMOTE/audits/sensex-fno-calibration-audit.json" --retries 3
    [ -f "$FRICTION_JSON" ] && rclone_retry copyto "$FRICTION_JSON" "$RCLONE_REMOTE/audits/friction-audit.json" --retries 3
  fi
  if [ -f "$STATUS_JSON" ]; then
    STATUS_STAGE="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-status.XXXXXX")"
    TMP_PATHS+=("$STATUS_STAGE")
    cp "$STATUS_JSON" "$STATUS_STAGE/cloud-feed-daemon-status.json"
    rclone_retry copyto "$STATUS_STAGE/cloud-feed-daemon-status.json" "$RCLONE_REMOTE/audits/cloud-feed-daemon-status.json" --retries 3
    rm -rf -- "$STATUS_STAGE"
  fi
  LIVE_PAPER_STATUS_JSON="$REPO_ROOT/data/runtime/live-paper-status.json"
  DISK_MAINT_SCRIPT="$REPO_ROOT/scripts/vm-disk-maintenance.sh"
  if [ -f "$LIVE_PAPER_STATUS_JSON" ]; then
    if [ -x "$DISK_MAINT_SCRIPT" ]; then
      DAYTRADER_REPO_ROOT="$REPO_ROOT" \
      DAYTRADER_ARCHIVE_ROOT="$ARCHIVE_ROOT" \
      DAYTRADER_RCLONE_REMOTE="$RCLONE_REMOTE" \
      DAYTRADER_RCLONE_BIN="$RCLONE_BIN" \
      DAYTRADER_PYTHON_BIN="$PYTHON_BIN" \
        "$DISK_MAINT_SCRIPT" --upload-live-paper-status || \
        echo "WARNING: Serialized live-paper status upload failed (non-fatal)" >&2
    else
      LP_STATUS_STAGE="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-lp-status.XXXXXX")"
      TMP_PATHS+=("$LP_STATUS_STAGE")
      cp "$LIVE_PAPER_STATUS_JSON" "$LP_STATUS_STAGE/cloud-live-paper-status.json"
      rclone_retry copyto "$LP_STATUS_STAGE/cloud-live-paper-status.json" "$RCLONE_REMOTE/audits/cloud-live-paper-status.json" --retries 3
      rm -rf -- "$LP_STATUS_STAGE"
    fi
  fi

  ALL_DATES=()
  while IFS= read -r d; do
    [ -n "$d" ] && ALL_DATES+=("$d")
  done < <(
    shopt -s nullglob
    for dir in "$ARCHIVE_ROOT"/date=*; do
      if [ -d "$dir" ]; then
        base="$(basename "$dir")"
        day="${base#date=}"
        if [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
          printf '%s\n' "$day"
        fi
      fi
    done | sort
  )

  TOTAL_DATES="${#ALL_DATES[@]}"
  if [ "$TOTAL_DATES" -gt "$KEEP_VM_DAYS" ]; then
    CUTOFF_COUNT=$((TOTAL_DATES - KEEP_VM_DAYS))
    PRUNE_STAGE="$(mktemp -d "${TMPDIR:-/tmp}/daytrader-prune.XXXXXX")"
    TMP_PATHS+=("$PRUNE_STAGE")
    for (( idx=0; idx<CUTOFF_COUNT; idx++ )); do
      OLD_DATE="${ALL_DATES[$idx]}"
      OLD_DIR="$ARCHIVE_ROOT/date=$OLD_DATE"
      OLD_TMP_COUNT="$(find "$OLD_DIR" -name '*.tmp' 2>/dev/null | wc -l | tr -d ' ')"
      if [ "$OLD_TMP_COUNT" != "0" ]; then
        echo "KEEP_VM_ARCHIVE date=$OLD_DATE reason=unfinalized_tmp_files"
        continue
      fi
      VERIFIED_MANIFEST="$PRUNE_STAGE/verified-${OLD_DATE}.manifest.sha256"
      VERIFY_REASON=""
      if VERIFY_REASON="$(verify_remote_archive_for_prune "$OLD_DATE" "$OLD_DIR" "$VERIFIED_MANIFEST")"; then
        PRUNE_REASON=""
        if PRUNE_REASON="$(prune_verified_local_dir "$OLD_DIR" "$VERIFIED_MANIFEST")"; then
          echo "PRUNED_VM_ARCHIVE date=$OLD_DATE (verified immutable remote tar + manifest read-back on $RCLONE_REMOTE)"
          PRUNED=$((PRUNED + 1))
        else
          echo "KEEP_VM_ARCHIVE date=$OLD_DATE reason=${PRUNE_REASON:-local_dir_mutated_during_verify}"
        fi
      else
        echo "KEEP_VM_ARCHIVE date=$OLD_DATE reason=${VERIFY_REASON:-verification_failed}"
      fi
      rm -f -- "$VERIFIED_MANIFEST"
    done
    rm -rf -- "$PRUNE_STAGE"
  fi
fi

# Run fail-closed disk maintenance (prune verified closed non-carried live-paper WALs & stale scratch)
# BEFORE measuring final DISK_PCT so alerts reflect post-cleanup free headroom.
DISK_MAINT_SCRIPT="$REPO_ROOT/scripts/vm-disk-maintenance.sh"
if [ "${DAYTRADER_SKIP_DISK_MAINTENANCE:-0}" != "1" ] && [ -x "$DISK_MAINT_SCRIPT" ]; then
  DAYTRADER_REPO_ROOT="$REPO_ROOT" \
  DAYTRADER_ARCHIVE_ROOT="$ARCHIVE_ROOT" \
  DAYTRADER_RCLONE_REMOTE="$RCLONE_REMOTE" \
  DAYTRADER_RCLONE_BIN="$RCLONE_BIN" \
  DAYTRADER_PYTHON_BIN="$PYTHON_BIN" \
    "$DISK_MAINT_SCRIPT" --prune-closed-wal --prune-stale-scratch || \
    echo "WARNING: vm-disk-maintenance.sh exited non-zero (non-fatal)" >&2
fi

DISK_PCT="$(df -Pk "$REPO_ROOT" 2>/dev/null | awk 'NR==2 {gsub(/%/, "", $5); print $5}' || echo 0)"
if ! [[ "$DISK_PCT" =~ ^[0-9]+$ ]]; then
  DISK_PCT=0
fi
POST_SEV="INFO"
POST_EVENT="post_close_ok"
POST_TITLE="Daily summary ($TARGET_DATE)"
POST_DEDUPE="post_close_ok:$TARGET_DATE"
if [ "$DISK_PCT" -ge 80 ]; then
  POST_SEV="WARNING"
fi
if [ "$SKIP_AUDIT" != true ] && [ -f "$AUDIT_JSON" ]; then
  AUDIT_WARN_LINE="$("$PYTHON_BIN" - "$AUDIT_JSON" <<'PY' 2>/dev/null || true
import json, sys
from pathlib import Path
try:
    data = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
except Exception:
    sys.exit(0)
warns = data.get("audit_warnings") if isinstance(data, dict) else None
if isinstance(warns, list) and warns:
    cleaned = [
        " ".join(str(w).splitlines()).strip()
        for w in warns
        if w is not None and " ".join(str(w).splitlines()).strip()
    ]
    preview = "; ".join(cleaned[:3])[:240]
    if preview:
        print(preview)
PY
)"
  if [ -n "$AUDIT_WARN_LINE" ]; then
    POST_SEV="CRITICAL"
    POST_EVENT="post_close_warnings"
    POST_TITLE="Post-close warnings ($TARGET_DATE)"
    POST_DEDUPE="post_close_warnings:$TARGET_DATE"
  fi
fi
if [ "$RCLONE_READY" = true ]; then
  POST_BODY="Backup verified on Google Drive."
  if [ "$PRUNED" -eq 1 ]; then
    POST_BODY="Backup verified on Google Drive (1 old day cleaned up)."
  elif [ "$PRUNED" -gt 1 ]; then
    POST_BODY="Backup verified on Google Drive ($PRUNED old days cleaned up)."
  fi
else
  POST_BODY="Google Drive upload skipped (rclone remote not configured)."
  if [ "$POST_SEV" = "INFO" ]; then
    POST_SEV="WARNING"
  fi
fi
ALERT_EXTRA=()
if [ "$SKIP_AUDIT" != true ] && [ -f "$AUDIT_JSON" ]; then
  ALERT_EXTRA+=(--audit-json "$AUDIT_JSON")
fi
ALERT_EXTRA+=(--disk-pct "$DISK_PCT")
if [ -f "$REPO_ROOT/config/cloud_budget.json" ]; then
  ALERT_EXTRA+=(--cloud-budget --cloud-budget-root "$REPO_ROOT")
fi
SCRIPT_SUCCEEDED=true
notify_alert "$POST_SEV" "$POST_EVENT" "$POST_TITLE" "$POST_BODY" "$POST_DEDUPE" 300 "${ALERT_EXTRA[@]}" || true

# Emit dedicated escalating GCP trial-expiry reminder (<=14d WARNING, <=3d CRITICAL; max once/day).
# Evaluated against live IST date so alert title and send-alert --cloud-budget details always match.
if [ -f "$REPO_ROOT/config/cloud_budget.json" ]; then
  CLOUD_GUARD_INFO="$(PYTHONPATH="$REPO_ROOT/src" "$PYTHON_BIN" - "$REPO_ROOT" <<'PY' 2>/dev/null || true
import json, sys
from pathlib import Path
from daytrader.ops.cloud_budget import load_cloud_budget_status

status, err = load_cloud_budget_status(Path(sys.argv[1]))
if err is None and status is not None:
    bg = status["billing_guard"]
    lvl = bg.get("alert_level", "OK")
    if lvl in ("WARNING", "CRITICAL"):
        print(json.dumps({
            "sev": lvl,
            "title": f"GCP Welcome Trial {bg['expiry_phrase']}",
            "body": bg["action_summary"],
            "eval_date": status["evaluated_date_ist"],
        }))
PY
)"
  if [ -n "$CLOUD_GUARD_INFO" ]; then
    CG_SEV="$(printf '%s' "$CLOUD_GUARD_INFO" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["sev"])' 2>/dev/null || true)"
    CG_TITLE="$(printf '%s' "$CLOUD_GUARD_INFO" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["title"])' 2>/dev/null || true)"
    CG_MSG="$(printf '%s' "$CLOUD_GUARD_INFO" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["body"])' 2>/dev/null || true)"
    CG_DATE="$(printf '%s' "$CLOUD_GUARD_INFO" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["eval_date"])' 2>/dev/null || echo "$TARGET_DATE")"
    if [ -n "$CG_SEV" ] && [ -n "$CG_TITLE" ]; then
      notify_alert "$CG_SEV" "cloud_trial_expiry" "$CG_TITLE" "$CG_MSG" "cloud_trial_expiry:$CG_DATE" 86400 --cloud-budget --cloud-budget-root "$REPO_ROOT" || true
    fi
  fi
fi

echo "VM_POST_CLOSE_OK date=$TARGET_DATE sha256=$SHA_HEX remote=$RCLONE_REMOTE pruned_vm_days=$PRUNED keep_vm_days=$KEEP_VM_DAYS"
