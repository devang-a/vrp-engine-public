#!/usr/bin/env bash
# On-demand ephemeral high-CPU GCP Mumbai research runner for ai-daytrader.
#
# Safety & Cost Guardrails:
#   1. Strictly paper-only: fails closed unless config/policy.json has
#      mode="paper_only" and live_execution_enabled=false.
#   2. Production isolation: refuses to touch daytrader-recorder (203.0.113.10),
#      any instance name containing "recorder" or "prod", or any pre-existing VM
#      lacking label managed-by=gcp-research-vm.
#   3. Zero secrets: syncs only an explicit source allowlist (never .env, *.env,
#      keys, ~/.config, SQLite/DB files, or broker credentials).
#   4. Server-side hard cost ceiling: every VM is created with
#      --max-run-duration=<1..8>h, --instance-termination-action=DELETE,
#      --boot-disk-auto-delete, and least-privilege scopes (storage-rw + logging).
#   5. Auto-teardown: `run` deletes a VM it created in an EXIT/INT/TERM/HUP trap
#      unless --keep is explicitly passed; `--reuse` preserves the pre-existing VM.
#
# Usage:
#   ./scripts/gcp-research-vm.sh status
#   ./scripts/gcp-research-vm.sh sync-datasets
#   ./scripts/gcp-research-vm.sh up [--machine-type c2d-highcpu-16] [--max-hours 4] [--disk-gb 60]
#   ./scripts/gcp-research-vm.sh run [options] -- "<remote command>"
#   ./scripts/gcp-research-vm.sh ssh [--iap]
#   ./scripts/gcp-research-vm.sh down
#
# Options for `up` / `run`:
#   --name <vm-name>           Ephemeral VM name (default: daytrader-research)
#   --machine-type <type>      GCP machine type (default: c2d-highcpu-16; use c2d-highcpu-8 during market hours)
#   --max-hours <1..8>         GCP server-side auto-delete ceiling (default: 4)
#   --disk-gb <30..200>        pd-ssd boot disk size in GB (default: 60)
#   --no-datasets              Skip pulling GCS datasets onto VM
#   --pull-dir <rel/path>      Pull back results under data/research/<subdir> after `run`
#   --gcs-out <run-id>         Also mirror pulled dir to gs://<bucket>/runs/<run-id>/ (requires --pull-dir)
#   --reuse                    Allow `run` to reuse an already-running research VM (preserves VM on exit)
#   --keep                     Do not delete newly created VM when `run` finishes (still capped by --max-hours)
#   --iap                      Force gcloud IAP tunnel for SSH/rsync
#   --dry-run                  Print validated config & planned actions without calling GCP
# END_HELP
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${DAYTRADER_REPO_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}"

PROJECT="${DAYTRADER_GCP_PROJECT:-my-gcp-project-id}"
ZONE="${DAYTRADER_GCP_ZONE:-asia-south1-a}"
GCS_BUCKET="${DAYTRADER_GCS_BUCKET:-gs://my-vrp-engine-bucket}"
INSTANCE="${RESEARCH_VM_NAME:-daytrader-research}"
REMOTE_USER="${CLOUD_RESEARCH_USER:-$USER}"
SSH_KEY="${DAYTRADER_SSH_KEY:-$HOME/.ssh/google_compute_engine}"
SSH_PUB_KEY="${SSH_KEY}.pub"
PROTECTED_PROD_IP="203.0.113.10"
MANAGED_LABEL_VAL="gcp-research-vm"

MACHINE_TYPE="${RESEARCH_VM_MACHINE_TYPE:-c2d-highcpu-16}"
MAX_HOURS="${RESEARCH_VM_MAX_HOURS:-4}"
DISK_GB="${RESEARCH_VM_DISK_GB:-60}"
SYNC_DATASETS=true
PULL_DIR=""
GCS_OUT=""
REUSE_EXISTING=false
KEEP_VM=false
FORCE_IAP=false
DRY_RUN=false
REMOTE_CMD=""

SUBCMD="${1:-}"
if [ -z "$SUBCMD" ] || [ "$SUBCMD" = "-h" ] || [ "$SUBCMD" = "--help" ]; then
  sed -n '2,/^# END_HELP$/{/^# END_HELP$/d; s/^# \{0,1\}//p;}' "$0"
  exit 0
fi
shift

while [ $# -gt 0 ]; do
  case "$1" in
    --name)
      [ $# -ge 2 ] || { echo "ERROR: --name requires a value" >&2; exit 2; }
      INSTANCE="$2"; shift 2 ;;
    --machine-type)
      [ $# -ge 2 ] || { echo "ERROR: --machine-type requires a value" >&2; exit 2; }
      MACHINE_TYPE="$2"; shift 2 ;;
    --max-hours)
      [ $# -ge 2 ] || { echo "ERROR: --max-hours requires a value" >&2; exit 2; }
      MAX_HOURS="$2"; shift 2 ;;
    --disk-gb)
      [ $# -ge 2 ] || { echo "ERROR: --disk-gb requires a value" >&2; exit 2; }
      DISK_GB="$2"; shift 2 ;;
    --pull-dir)
      [ $# -ge 2 ] || { echo "ERROR: --pull-dir requires a value" >&2; exit 2; }
      PULL_DIR="$2"; shift 2 ;;
    --gcs-out)
      [ $# -ge 2 ] || { echo "ERROR: --gcs-out requires a value" >&2; exit 2; }
      GCS_OUT="$2"; shift 2 ;;
    --no-datasets)
      SYNC_DATASETS=false; shift ;;
    --reuse)
      REUSE_EXISTING=true; shift ;;
    --keep)
      KEEP_VM=true; shift ;;
    --iap)
      FORCE_IAP=true; shift ;;
    --dry-run)
      DRY_RUN=true; shift ;;
    --)
      shift
      REMOTE_CMD="$*"
      break ;;
    *)
      echo "ERROR: Unknown option '$1'" >&2
      exit 2 ;;
  esac
done

# ---------------------------------------------------------------------------
# Strict Input & Safety Validation (fail closed before touching GCP)
# ---------------------------------------------------------------------------
validate_env_identifiers() {
  if ! [[ "$REMOTE_USER" =~ ^[a-z_][a-z0-9_-]{0,31}$ ]]; then
    echo "ERROR: Invalid CLOUD_RESEARCH_USER '$REMOTE_USER'." >&2
    exit 2
  fi
  if ! [[ "$PROJECT" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
    echo "ERROR: Invalid DAYTRADER_GCP_PROJECT '$PROJECT'." >&2
    exit 2
  fi
  if ! [[ "$ZONE" =~ ^[a-z]+-[a-z0-9]+-[a-z]$ ]]; then
    echo "ERROR: Invalid DAYTRADER_GCP_ZONE '$ZONE'." >&2
    exit 2
  fi
  while [[ "$GCS_BUCKET" == */ ]]; do
    GCS_BUCKET="${GCS_BUCKET%/}"
  done
  if ! [[ "$GCS_BUCKET" =~ ^gs://[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]]; then
    echo "ERROR: Invalid DAYTRADER_GCS_BUCKET '$GCS_BUCKET' (expected gs://<bucket-name>)." >&2
    exit 2
  fi
  case "$SSH_KEY" in
    *"'"*|*$'\n'*|*$'\r'*)
      echo "ERROR: Invalid characters in DAYTRADER_SSH_KEY path." >&2
      exit 2 ;;
  esac
}

validate_instance_name() {
  local name="$1"
  local lower
  lower="$(printf '%s' "$name" | tr '[:upper:]' '[:lower:]')"
  if ! [[ "$name" =~ ^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$ ]]; then
    echo "ERROR: Invalid GCP instance name '$name'." >&2
    exit 2
  fi
  if [[ "$lower" == *"recorder"* ]] || [[ "$lower" == *"prod"* ]]; then
    echo "ERROR: Refusing to operate on protected instance name '$name' (production isolation)." >&2
    exit 2
  fi
}

validate_machine_type() {
  local mt="$1"
  if ! [[ "$mt" =~ ^[a-z][a-z0-9]*-[a-z0-9]+-[0-9]+$ ]]; then
    echo "ERROR: Invalid GCP machine type '$mt'." >&2
    exit 2
  fi
}

validate_int_range() {
  local label="$1" val="$2" lo="$3" hi="$4"
  if ! [[ "$val" =~ ^[0-9]+$ ]] || [ "$val" -lt "$lo" ] || [ "$val" -gt "$hi" ]; then
    echo "ERROR: $label must be an integer between $lo and $hi (got '$val')." >&2
    exit 2
  fi
}

validate_pull_dir() {
  local rel="$1"
  if [ -z "$rel" ]; then
    return 0
  fi
  local normalized
  normalized="$(python3 - "$rel" <<'PY'
import re, sys
raw = sys.argv[1]
if not raw or raw.startswith("/") or "\\" in raw:
    sys.stderr.write(f"ERROR: --pull-dir must be a safe relative subdirectory under data/research/ (got {raw!r}).\n")
    sys.exit(2)
stripped = raw.rstrip("/")
if "//" in stripped:
    sys.stderr.write(f"ERROR: --pull-dir must not contain empty path segments (got {raw!r}).\n")
    sys.exit(2)
parts = stripped.split("/")
if len(parts) < 3 or parts[0] != "data" or parts[1] != "research":
    sys.stderr.write(f"ERROR: --pull-dir must be a safe relative subdirectory under data/research/ (got {raw!r}).\n")
    sys.exit(2)
seg_re = re.compile(r"^[A-Za-z0-9._-]+$")
for seg in parts:
    if seg in (".", "..") or not seg_re.match(seg):
        sys.stderr.write(f"ERROR: --pull-dir contains unsafe segment {seg!r} (got {raw!r}).\n")
        sys.exit(2)
if parts[2] == "ml-venv":
    sys.stderr.write("ERROR: Refusing to overwrite data/research/ml-venv via --pull-dir.\n")
    sys.exit(2)
print("/".join(parts))
PY
)"
  PULL_DIR="$normalized"
}

validate_gcs_out() {
  local id="$1"
  if [ -z "$id" ]; then
    return 0
  fi
  if [ -z "$PULL_DIR" ]; then
    echo "ERROR: --gcs-out requires --pull-dir to specify which output directory to archive." >&2
    exit 2
  fi
  if ! [[ "$id" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ERROR: --gcs-out run ID must match ^[A-Za-z0-9._-]+$ (got '$id')." >&2
    exit 2
  fi
}

verify_paper_only_policy() {
  local policy="$REPO_ROOT/config/policy.json"
  if [ ! -f "$policy" ] || [ -L "$policy" ]; then
    echo "ERROR: Missing or symlinked policy file: $policy" >&2
    exit 2
  fi
  python3 - "$policy" <<'PY'
import json, sys
path = sys.argv[1]
try:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
except Exception as exc:
    sys.stderr.write(f"ERROR: Failed to parse {path}: {exc}\n")
    sys.exit(2)
if not isinstance(data, dict) or data.get("mode") != "paper_only" or data.get("live_execution_enabled") is not False:
    sys.stderr.write(
        "ERROR: Refusing to run cloud research VM unless config/policy.json is strictly "
        "paper_only with live_execution_enabled=false.\n"
    )
    sys.exit(2)
PY
}

validate_ssh_pub_key() {
  local pub_path="$1"
  if [ ! -f "$pub_path" ] || [ -L "$pub_path" ]; then
    echo "ERROR: Missing or symlinked SSH public key: $pub_path" >&2
    exit 2
  fi
  python3 - "$pub_path" <<'PY'
import re, sys
path = sys.argv[1]
raw = open(path, "r", encoding="utf-8").read()
lines = [ln for ln in raw.splitlines() if ln.strip()]
if len(lines) != 1:
    sys.stderr.write(f"ERROR: SSH public key must contain exactly one non-empty line: {path}\n")
    sys.exit(2)
line = lines[0].strip()
if "PRIVATE KEY" in line:
    sys.stderr.write(f"ERROR: Refusing to upload private key material as SSH public key: {path}\n")
    sys.exit(2)
pat = re.compile(
    r"^(ssh-(ed25519|rsa|dss)|ecdsa-sha2-nistp(256|384|521)|"
    r"sk-(ssh-ed25519|ecdsa-sha2-nistp256)@openssh\.com)\s+[A-Za-z0-9+/=]+(?:\s+[^\x00-\x1f\x7f]+)?$"
)
if not pat.match(line):
    sys.stderr.write(f"ERROR: Invalid OpenSSH public key format in {path}\n")
    sys.exit(2)
print(line)
PY
}

validate_env_identifiers
validate_instance_name "$INSTANCE"
validate_machine_type "$MACHINE_TYPE"
validate_int_range "--max-hours" "$MAX_HOURS" 1 8
validate_int_range "--disk-gb" "$DISK_GB" 30 200
validate_pull_dir "$PULL_DIR"
validate_gcs_out "$GCS_OUT"

case "$SUBCMD" in
  status|sync-datasets|up|run|ssh|down) ;;
  *)
    echo "ERROR: Unknown subcommand '$SUBCMD' (expected: status|sync-datasets|up|run|ssh|down)" >&2
    exit 2 ;;
esac

if [ "$SUBCMD" = "run" ] && [ -z "$REMOTE_CMD" ]; then
  echo "ERROR: 'run' requires a remote command after '--', e.g.: $0 run -- 'cargo test'" >&2
  exit 2
fi

if [ "$SUBCMD" = "up" ] || [ "$SUBCMD" = "run" ]; then
  verify_paper_only_policy
fi

if [ "$DRY_RUN" = true ]; then
  python3 - "$SUBCMD" "$PROJECT" "$ZONE" "$GCS_BUCKET" "$INSTANCE" "$REMOTE_USER" "$MACHINE_TYPE" \
    "$MAX_HOURS" "$DISK_GB" "$SYNC_DATASETS" "$PULL_DIR" "$GCS_OUT" \
    "$REUSE_EXISTING" "$KEEP_VM" "$FORCE_IAP" "$REMOTE_CMD" <<'PY'
import json, sys
keys = [
    "subcmd", "project", "zone", "gcs_bucket", "instance", "remote_user", "machine_type",
    "max_hours", "disk_gb", "sync_datasets", "pull_dir", "gcs_out",
    "reuse_existing", "keep_vm", "force_iap", "remote_cmd",
]
vals = sys.argv[1:]
out = dict(zip(keys, vals))
out["max_hours"] = int(out["max_hours"])
out["disk_gb"] = int(out["disk_gb"])
for b in ("sync_datasets", "reuse_existing", "keep_vm", "force_iap"):
    out[b] = out[b] == "true"
out["max_run_duration"] = f"{out['max_hours']}h"
out["instance_termination_action"] = "DELETE"
out["boot_disk_auto_delete"] = True
out["scopes"] = [
    "https://www.googleapis.com/auth/devstorage.read_write",
    "https://www.googleapis.com/auth/logging.write",
]
print(json.dumps(out, indent=2, sort_keys=True))
PY
  exit 0
fi

# ---------------------------------------------------------------------------
# Runtime Preflight & Cleanup Management
# ---------------------------------------------------------------------------
require_bins() {
  local bin
  for bin in "$@"; do
    if ! command -v "$bin" >/dev/null 2>&1; then
      echo "ERROR: Required dependency '$bin' not found in PATH." >&2
      exit 2
    fi
  done
}

is_not_found_err() {
  printf '%s' "$1" | grep -qiE 'was not found|NOT_FOUND|HTTP 404|code.?404'
}

IAP_PID=""
IAP_PORT=""
TMP_FILES=()
SSH_OPTS=()
SSH_TARGET=""
TRANSPORT=""
AUTO_DELETE_ON_EXIT=false
CLEANUP_DONE=false

register_tmp() {
  TMP_FILES+=("$1")
}

stop_iap_tunnel() {
  if [ -n "${IAP_PID:-}" ]; then
    if kill -0 "$IAP_PID" 2>/dev/null; then
      kill "$IAP_PID" 2>/dev/null || true
      wait "$IAP_PID" 2>/dev/null || true
    fi
    IAP_PID=""
  fi
}

delete_instance_now() {
  echo "Deleting ephemeral VM '$INSTANCE' in $ZONE..." >&2
  local attempt del_err=""
  for attempt in 1 2 3; do
    if del_err="$(gcloud compute instances delete "$INSTANCE" \
        --project="$PROJECT" --zone="$ZONE" --quiet 2>&1 >/dev/null)"; then
      echo "Deleted '$INSTANCE' cleanly (boot disk auto-deleted)." >&2
      return 0
    fi
    if is_not_found_err "$del_err"; then
      echo "Instance '$INSTANCE' is already absent." >&2
      return 0
    fi
    if [ "$attempt" -lt 3 ]; then
      echo "Delete attempt $attempt failed; retrying in 3s..." >&2
      sleep 3
    fi
  done
  echo "ERROR: Failed to delete '$INSTANCE' (gcloud error: ${del_err})!" >&2
  echo "Run manually to avoid idle billing:" >&2
  echo "  gcloud compute instances delete $INSTANCE --project=$PROJECT --zone=$ZONE --quiet" >&2
  return 1
}

cleanup() {
  local rc="${1:-$?}"
  if [ "$CLEANUP_DONE" = true ]; then
    return "$rc"
  fi
  CLEANUP_DONE=true
  trap - EXIT INT TERM HUP
  stop_iap_tunnel
  if [ "${#TMP_FILES[@]}" -gt 0 ]; then
    rm -f "${TMP_FILES[@]}" 2>/dev/null || true
  fi
  if [ "$AUTO_DELETE_ON_EXIT" = true ]; then
    if ! delete_instance_now; then
      if [ "$rc" -eq 0 ]; then
        rc=1
      fi
    fi
  fi
  return "$rc"
}
cleanup_exit() {
  local rc=$?
  cleanup "$rc"
  exit "$?"
}
cleanup_signal() {
  local sig="$1" sig_rc="$2"
  cleanup "$sig_rc" || true
  trap - "$sig" EXIT INT TERM HUP
  exit "$sig_rc"
}
trap cleanup_exit EXIT
trap 'cleanup_signal INT 130' INT
trap 'cleanup_signal TERM 143' TERM
trap 'cleanup_signal HUP 129' HUP

TMP_KNOWN_HOSTS="$(mktemp)"
chmod 600 "$TMP_KNOWN_HOSTS"
register_tmp "$TMP_KNOWN_HOSTS"
case "$TMP_KNOWN_HOSTS" in
  *"'"*|*"|"*|*$'\n'*|*$'\r'*)
    echo "ERROR: Unsafe characters in TMPDIR path." >&2
    exit 2 ;;
esac

pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

# Prints status (e.g. RUNNING) or empty string if confirmed 404/absent.
# Fails non-zero on non-404 network/auth errors so callers fail closed.
instance_status() {
  local out err_file err
  err_file="$(mktemp)"
  chmod 600 "$err_file"
  if out="$(gcloud compute instances describe "$INSTANCE" \
      --project="$PROJECT" --zone="$ZONE" \
      --format='value(status)' 2>"$err_file")"; then
    rm -f "$err_file"
    printf '%s' "$out"
    return 0
  fi
  err="$(cat "$err_file")"
  rm -f "$err_file"
  if is_not_found_err "$err"; then
    return 0
  fi
  echo "ERROR: Failed to describe instance '$INSTANCE': $err" >&2
  return 1
}

# Ensures a pre-existing VM is managed by this script and never holds the
# production Kotak-whitelisted static IP (203.0.113.10).
verify_managed_research_instance() {
  local desc_json err_file err
  err_file="$(mktemp)"
  chmod 600 "$err_file"
  if ! desc_json="$(gcloud compute instances describe "$INSTANCE" \
      --project="$PROJECT" --zone="$ZONE" --format=json 2>"$err_file")"; then
    err="$(cat "$err_file")"
    rm -f "$err_file"
    if is_not_found_err "$err"; then
      return 44
    fi
    echo "ERROR: Failed to inspect instance '$INSTANCE': $err" >&2
    return 1
  fi
  rm -f "$err_file"
  python3 -c '
import json, sys
prod_ip, expected_label, name = sys.argv[1], sys.argv[2], sys.argv[3]
data = json.load(sys.stdin)
for nic in data.get("networkInterfaces") or []:
    for ac in nic.get("accessConfigs") or []:
        if ac.get("natIP") == prod_ip:
            sys.stderr.write(
                f"ERROR: Refusing to operate on instance {name!r}: holds protected production IP {prod_ip}.\n"
            )
            sys.exit(2)
labels = data.get("labels") or {}
actual = labels.get("managed-by")
if actual != expected_label:
    sys.stderr.write(
        f"ERROR: Refusing to operate on unmanaged instance {name!r} "
        f"(expected label managed-by={expected_label}, got {actual!r}).\n"
    )
    sys.exit(2)
' "$PROTECTED_PROD_IP" "$MANAGED_LABEL_VAL" "$INSTANCE" <<<"$desc_json"
}

instance_external_ip() {
  gcloud compute instances describe "$INSTANCE" \
    --project="$PROJECT" --zone="$ZONE" \
    --format='value(networkInterfaces[0].accessConfigs[0].natIP)' 2>/dev/null || true
}

build_rsync_ssh_cmd() {
  local cmd="ssh" arg
  for arg in "${SSH_OPTS[@]}"; do
    cmd+=" '${arg}'"
  done
  printf '%s' "$cmd"
}

start_iap_tunnel() {
  stop_iap_tunnel
  IAP_PORT="$(pick_free_port)"
  echo "Opening ephemeral gcloud IAP tunnel to $INSTANCE on 127.0.0.1:${IAP_PORT}..." >&2
  gcloud compute start-iap-tunnel "$INSTANCE" 22 \
    --local-host-port="127.0.0.1:${IAP_PORT}" \
    --project="$PROJECT" \
    --zone="$ZONE" \
    --quiet >/dev/null 2>&1 &
  IAP_PID=$!

  SSH_OPTS=(
    -i "$SSH_KEY"
    -o IdentitiesOnly=yes
    -o Port="$IAP_PORT"
    -o HostKeyAlias="$INSTANCE"
    -o UserKnownHostsFile="$TMP_KNOWN_HOSTS"
    -o StrictHostKeyChecking=accept-new
    -o BatchMode=yes
    -o ConnectTimeout=10
  )
  SSH_TARGET="${REMOTE_USER}@127.0.0.1"
  TRANSPORT="iap"

  local i
  for i in $(seq 1 30); do
    if ! kill -0 "$IAP_PID" 2>/dev/null; then
      echo "ERROR: gcloud IAP tunnel exited unexpectedly." >&2
      stop_iap_tunnel
      return 1
    fi
    if ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "true" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: Timed out waiting for SSH over IAP tunnel." >&2
  stop_iap_tunnel
  return 1
}

connect_ssh() {
  if [ ! -f "$SSH_KEY" ]; then
    echo "ERROR: Missing SSH private key: $SSH_KEY" >&2
    exit 2
  fi
  local ip
  ip="$(instance_external_ip)"
  if [ "$FORCE_IAP" = true ] || [ -z "$ip" ]; then
    start_iap_tunnel
    return $?
  fi

  local attempt port
  for attempt in $(seq 1 18); do
    for port in 443 22; do
      SSH_OPTS=(
        -i "$SSH_KEY"
        -o IdentitiesOnly=yes
        -o Port="$port"
        -o HostKeyAlias="$INSTANCE"
        -o UserKnownHostsFile="$TMP_KNOWN_HOSTS"
        -o StrictHostKeyChecking=accept-new
        -o BatchMode=yes
        -o ConnectTimeout=5
      )
      SSH_TARGET="${REMOTE_USER}@${ip}"
      if ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "true" 2>/dev/null; then
        TRANSPORT="direct:${port}"
        return 0
      fi
    done
    if [ "$attempt" -eq 6 ]; then
      echo "Direct SSH ports 443/22 unreachable; falling back to gcloud IAP tunnel..." >&2
      if start_iap_tunnel; then
        return 0
      fi
    fi
    sleep 3
  done
  start_iap_tunnel
}

wait_for_bootstrap() {
  echo "Waiting for VM bootstrap (apt + rustup + Python research venv)..." >&2
  local i state
  for i in $(seq 1 120); do
    state="$(ssh "${SSH_OPTS[@]}" "$SSH_TARGET" '
      if [ -f /var/lib/daytrader-research-ready ]; then echo READY
      elif [ -f /var/lib/daytrader-research-failed ]; then echo FAILED
      else echo PENDING
      fi
    ' 2>/dev/null || echo SSH_ERR)"
    case "$state" in
      READY)
        echo "VM bootstrap complete." >&2
        return 0 ;;
      FAILED)
        echo "ERROR: VM bootstrap failed! Last 40 lines of /var/log/daytrader-bootstrap.log:" >&2
        ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "tail -n 40 /var/log/daytrader-bootstrap.log" >&2 || true
        return 1 ;;
      *)
        if [ $((i % 6)) -eq 0 ]; then
          echo "  still bootstrapping (${i}x5s)..." >&2
        fi
        sleep 5 ;;
    esac
  done
  echo "ERROR: Timed out waiting for VM bootstrap." >&2
  ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "tail -n 40 /var/log/daytrader-bootstrap.log" >&2 || true
  return 1
}

write_startup_script() {
  local target_file="$1"
  {
    printf '#!/usr/bin/env bash\n'
    printf "REMOTE_USER='%s'\n" "$REMOTE_USER"
    cat <<'EOF'
set -euo pipefail
exec > /var/log/daytrader-bootstrap.log 2>&1
trap 'rc=$?; if [ "$rc" -ne 0 ] && [ ! -f /var/lib/daytrader-research-ready ]; then touch /var/lib/daytrader-research-failed; fi' EXIT

export DEBIAN_FRONTEND=noninteractive
export PATH="/snap/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
timedatectl set-timezone Asia/Kolkata || true

# Enable SSH on port 443 alongside port 22 (matches allow-ssh-443 firewall rule).
mkdir -p /etc/ssh/sshd_config.d
printf 'Port 22\nPort 443\n' > /etc/ssh/sshd_config.d/99-port-443.conf
sshd -t
if systemctl is-active --quiet ssh.socket || systemctl is-enabled --quiet ssh.socket 2>/dev/null; then
  systemctl disable --now ssh.socket || true
fi
systemctl enable ssh.service || true
systemctl restart ssh.service

# Wait for GCP guest agent to provision REMOTE_USER from ssh-keys metadata.
user_ready=false
for _ in $(seq 1 30); do
  if id "${REMOTE_USER}" >/dev/null 2>&1; then
    user_ready=true
    break
  fi
  sleep 1
done
if [ "$user_ready" != true ]; then
  echo "ERROR: User '${REMOTE_USER}' was not created within 30s." >&2
  exit 1
fi

apt-get update -qq
apt-get install -y -qq --no-install-recommends \
  build-essential pkg-config libssl-dev \
  python3 python3-venv python3-pip \
  rsync zstd jq curl ca-certificates git

# Wait for snap seeding and confirm gcloud CLI is available for GCS dataset sync.
if command -v snap >/dev/null 2>&1; then
  snap wait system seed.loaded || true
fi
if ! PATH="/snap/bin:/usr/local/bin:$PATH" command -v gcloud >/dev/null 2>&1; then
  echo "ERROR: gcloud CLI not found on VM PATH." >&2
  exit 1
fi

# Install Rust toolchain & Python research venv for REMOTE_USER.
su -s /bin/bash - "${REMOTE_USER}" -c '
  set -euo pipefail
  mkdir -p "$HOME/ai-daytrader/data/research"
  if [ ! -x "$HOME/.cargo/bin/cargo" ]; then
    curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
  fi
  if [ ! -x "$HOME/ai-daytrader/data/research/ml-venv/bin/python" ]; then
    python3 -m venv "$HOME/ai-daytrader/data/research/ml-venv"
    "$HOME/ai-daytrader/data/research/ml-venv/bin/pip" install --quiet --upgrade pip
    "$HOME/ai-daytrader/data/research/ml-venv/bin/pip" install --quiet \
      numpy==2.0.2 scikit-learn==1.6.1 scipy==1.13.1 pyarrow==21.0.0 \
      fastapi==0.128.8 uvicorn==0.39.0 httpx==0.28.1
  fi
'

touch /var/lib/daytrader-research-ready
EOF
  } > "$target_file"
}

create_and_bootstrap_vm() {
  require_bins gcloud ssh rsync python3
  if [ ! -f "$SSH_KEY" ] || [ -L "$SSH_KEY" ]; then
    echo "ERROR: Missing or symlinked SSH private key: $SSH_KEY" >&2
    exit 2
  fi
  local pub_content ssh_meta startup_file create_err
  pub_content="$(validate_ssh_pub_key "$SSH_PUB_KEY")"

  ssh_meta="$(mktemp)"
  chmod 600 "$ssh_meta"
  register_tmp "$ssh_meta"
  printf '%s:%s\n' "$REMOTE_USER" "$pub_content" > "$ssh_meta"

  startup_file="$(mktemp)"
  chmod 600 "$startup_file"
  register_tmp "$startup_file"
  write_startup_script "$startup_file"

  AUTO_DELETE_ON_EXIT=true
  echo "Creating ephemeral VM '$INSTANCE' ($MACHINE_TYPE, ${DISK_GB}GB pd-ssd, auto-delete after ${MAX_HOURS}h) in $ZONE..." >&2
  if ! create_err="$(gcloud compute instances create "$INSTANCE" \
      --project="$PROJECT" \
      --zone="$ZONE" \
      --machine-type="$MACHINE_TYPE" \
      --image-family=ubuntu-2404-lts-amd64 \
      --image-project=ubuntu-os-cloud \
      --boot-disk-size="${DISK_GB}GB" \
      --boot-disk-type=pd-ssd \
      --boot-disk-auto-delete \
      --provisioning-model=STANDARD \
      --maintenance-policy=TERMINATE \
      --no-restart-on-failure \
      --max-run-duration="${MAX_HOURS}h" \
      --instance-termination-action=DELETE \
      --scopes=https://www.googleapis.com/auth/devstorage.read_write,https://www.googleapis.com/auth/logging.write \
      --labels="project=ai-daytrader,role=ephemeral-research,managed-by=${MANAGED_LABEL_VAL}" \
      --metadata=block-project-ssh-keys=true \
      --metadata-from-file="^|^ssh-keys=${ssh_meta}|startup-script=${startup_file}" \
      --quiet 2>&1 >/dev/null)"; then
    if printf '%s' "$create_err" | grep -qiE 'alreadyExists|already exists'; then
      # Never delete a pre-existing VM on create race!
      AUTO_DELETE_ON_EXIT=false
    fi
    echo "ERROR: Failed to create VM '$INSTANCE': $create_err" >&2
    return 1
  fi

  connect_ssh
  echo "Connected to $INSTANCE via ${TRANSPORT}." >&2
  wait_for_bootstrap
}

sync_code_to_vm() {
  echo "Syncing paper-only source allowlist to $INSTANCE:~/ai-daytrader/ (zero secrets)..." >&2
  ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "mkdir -p ~/ai-daytrader/data/research"

  local ssh_cmd
  ssh_cmd="$(build_rsync_ssh_cmd)"

  local sources=() item
  for item in rust src config scripts tests requirements-research.txt pyproject.toml README.md AGENTS.md; do
    if [ -e "$REPO_ROOT/$item" ]; then
      sources+=("$REPO_ROOT/$item")
    fi
  done
  if [ "${#sources[@]}" -eq 0 ]; then
    echo "ERROR: No allowlisted source paths found under $REPO_ROOT." >&2
    return 1
  fi

  rsync -az --delete \
    -e "$ssh_cmd" \
    --exclude='target/' \
    --exclude='.git/' \
    --exclude='__pycache__/' \
    --exclude='*.pyc' \
    --exclude='.env' \
    --exclude='.env.*' \
    --exclude='*.env' \
    --exclude='*.pem' \
    --exclude='*.key' \
    --exclude='*.p12' \
    --exclude='*.pfx' \
    --exclude='*.jks' \
    --exclude='*.sqlite*' \
    --exclude='*.db' \
    --exclude='*.db-wal' \
    --exclude='*.db-shm' \
    --exclude='*.wal' \
    --exclude='*.shm' \
    --exclude='.DS_Store' \
    "${sources[@]}" \
    "${SSH_TARGET}:~/ai-daytrader/"
}

sync_datasets_on_vm() {
  if [ "$SYNC_DATASETS" != true ]; then
    return 0
  fi
  echo "Pulling core F&O research datasets from ${GCS_BUCKET}/datasets/ onto $INSTANCE..." >&2
  ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -s -- '${GCS_BUCKET}'" <<'REMOTE'
set -euo pipefail
export PATH="/snap/bin:/usr/local/bin:$PATH"
BUCKET="$1"
mkdir -p "$HOME/ai-daytrader/data/research/nifty-options-1m" "$HOME/ai-daytrader/data/research/rissin-options-1m" "$HOME/ai-daytrader/data/research/context-v10/context/INDIAVIX"
gcloud storage rsync -r "${BUCKET}/datasets/nifty-options-1m" "$HOME/ai-daytrader/data/research/nifty-options-1m" --quiet
gcloud storage rsync -r "${BUCKET}/datasets/rissin-options-1m" "$HOME/ai-daytrader/data/research/rissin-options-1m" --quiet
if gcloud storage ls "${BUCKET}/datasets/context-v10/context/INDIAVIX/*" >/dev/null 2>&1; then
  gcloud storage rsync -r "${BUCKET}/datasets/context-v10/context/INDIAVIX" "$HOME/ai-daytrader/data/research/context-v10/context/INDIAVIX" --quiet
else
  echo "WARNING: ${BUCKET}/datasets/context-v10/context/INDIAVIX not present in bucket; skipping 1m INDIAVIX sync." >&2
fi
gcloud storage cp "${BUCKET}/datasets/priors/*" "$HOME/ai-daytrader/data/research/" --quiet
REMOTE
}

prepare_safe_pull_dest() {
  python3 - "$REPO_ROOT" "$PULL_DIR" <<'PY'
import os, pathlib, sys
repo = pathlib.Path(sys.argv[1])
rel = sys.argv[2]
base = repo / "data" / "research"
cur = repo
for part in rel.split("/"):
    cur = cur / part
    if os.path.islink(cur):
        sys.stderr.write(f"ERROR: Refusing to pull through symlinked path component: {cur}\n")
        sys.exit(2)
cur.mkdir(parents=True, exist_ok=True)
real_base = os.path.realpath(base)
real_dest = os.path.realpath(cur)
if os.path.commonpath([real_base, real_dest]) != real_base or real_dest == real_base:
    sys.stderr.write(f"ERROR: Resolved pull destination escapes data/research: {real_dest}\n")
    sys.exit(2)
print(real_dest)
PY
}

pull_results_from_vm() {
  if [ -z "$PULL_DIR" ]; then
    return 0
  fi
  local local_dest
  local_dest="$(prepare_safe_pull_dest)"

  if [ -n "$GCS_OUT" ]; then
    echo "Archiving remote ~/ai-daytrader/${PULL_DIR} to ${GCS_BUCKET}/runs/${GCS_OUT}/..." >&2
    ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -s -- '${PULL_DIR}' '${GCS_BUCKET}/runs/${GCS_OUT}'" <<'REMOTE'
set -euo pipefail
export PATH="/snap/bin:/usr/local/bin:$PATH"
REL="$1"
DEST="$2"
gcloud storage rsync -r "$HOME/ai-daytrader/${REL}" "$DEST" --quiet
REMOTE
  fi

  local ssh_cmd
  ssh_cmd="$(build_rsync_ssh_cmd)"
  echo "Pulling results from $INSTANCE:~/ai-daytrader/${PULL_DIR}/ -> ${local_dest}/..." >&2
  rsync -az --no-links --no-specials --no-devices \
    -e "$ssh_cmd" \
    "${SSH_TARGET}:~/ai-daytrader/${PULL_DIR}/" \
    "${local_dest}/"
}

# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------
case "$SUBCMD" in
  status)
    require_bins gcloud
    echo "=== Ephemeral Research VM ($INSTANCE) ==="
    status_err_file="$(mktemp)"
    chmod 600 "$status_err_file"
    if ! gcloud compute instances describe "$INSTANCE" \
        --project="$PROJECT" --zone="$ZONE" \
        --format='table(name,machineType.basename(),status,creationTimestamp,scheduling.maxRunDuration.seconds:label=MAX_SEC,networkInterfaces[0].accessConfigs[0].natIP:label=EXT_IP)' 2>"$status_err_file"; then
      status_err="$(cat "$status_err_file")"
      rm -f "$status_err_file"
      if is_not_found_err "$status_err"; then
        echo "Not running (absent — \$0 compute cost)."
      else
        echo "ERROR: Failed to query status of '$INSTANCE': $status_err" >&2
        exit 1
      fi
    else
      rm -f "$status_err_file"
    fi
    echo ""
    echo "=== Mumbai GCS Bucket ($GCS_BUCKET) ==="
    gcloud storage ls -l "${GCS_BUCKET}/datasets/" 2>/dev/null || echo "(no datasets synced yet)"
    ;;

  sync-datasets)
    require_bins gcloud
    echo "Syncing local multi-year F&O datasets to ${GCS_BUCKET}/datasets/..." >&2
    gcloud storage rsync -r "$REPO_ROOT/data/research/nifty-options-1m" "${GCS_BUCKET}/datasets/nifty-options-1m"
    gcloud storage rsync -r "$REPO_ROOT/data/research/rissin-options-1m" "${GCS_BUCKET}/datasets/rissin-options-1m"
    if [ -d "$REPO_ROOT/data/research/context-v10/context/INDIAVIX" ]; then
      gcloud storage rsync -r "$REPO_ROOT/data/research/context-v10/context/INDIAVIX" "${GCS_BUCKET}/datasets/context-v10/context/INDIAVIX"
    fi
    gcloud storage cp \
      "$REPO_ROOT/data/research/india-vix-daily.json" \
      "$REPO_ROOT/data/research/nifty-daily-closes.json" \
      "$REPO_ROOT/data/research/index-fno-calibration-audit.json" \
      "${GCS_BUCKET}/datasets/priors/"
    echo "GCS dataset sync complete." >&2
    ;;

  up)
    require_bins gcloud ssh rsync python3
    st="$(instance_status)"
    if [ -n "$st" ]; then
      echo "ERROR: Instance '$INSTANCE' already exists (status=$st). Use 'ssh', 'run --reuse', or 'down' first." >&2
      exit 1
    fi
    create_and_bootstrap_vm
    sync_code_to_vm
    sync_datasets_on_vm
    AUTO_DELETE_ON_EXIT=false
    echo "READY: $INSTANCE ($MACHINE_TYPE, auto-deletes after ${MAX_HOURS}h) via ${TRANSPORT}." >&2
    ;;

  run)
    require_bins gcloud ssh rsync python3 base64
    st="$(instance_status)"
    if [ -n "$st" ]; then
      if [ "$REUSE_EXISTING" != true ]; then
        echo "ERROR: Instance '$INSTANCE' already exists (status=$st). Pass --reuse or run 'down' first." >&2
        exit 1
      fi
      if [ "$st" != "RUNNING" ]; then
        echo "ERROR: Existing instance '$INSTANCE' is not RUNNING (status=$st)." >&2
        exit 1
      fi
      verify_managed_research_instance
      connect_ssh
      wait_for_bootstrap
      echo "Reusing running $INSTANCE via ${TRANSPORT}." >&2
    else
      create_and_bootstrap_vm
    fi

    sync_code_to_vm
    sync_datasets_on_vm

    if [ "$KEEP_VM" = true ]; then
      AUTO_DELETE_ON_EXIT=false
    fi

    echo "Executing remote research command on $INSTANCE..." >&2
    cmd_b64="$(printf '%s' "$REMOTE_CMD" | base64 | tr -d '\r\n')"
    run_rc=0
    ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -s -- '${cmd_b64}'" <<'REMOTE' || run_rc=$?
set -euo pipefail
export PATH="$HOME/.cargo/bin:/snap/bin:/usr/local/bin:$PATH"
export PYTHONPATH="$HOME/ai-daytrader/src"
export DAYTRADER_ML_PYTHON="$HOME/ai-daytrader/data/research/ml-venv/bin/python"
cmd="$(printf '%s' "$1" | base64 -d)"
cd "$HOME/ai-daytrader"
bash -c "$cmd"
REMOTE

    if [ "$run_rc" -eq 0 ]; then
      pull_results_from_vm
    else
      echo "ERROR: Remote command failed with exit code $run_rc (skipping --pull-dir)." >&2
    fi
    exit "$run_rc"
    ;;

  ssh)
    require_bins gcloud ssh python3
    st="$(instance_status)"
    if [ "$st" != "RUNNING" ]; then
      echo "ERROR: Instance '$INSTANCE' is not running (status=${st:-ABSENT})." >&2
      exit 1
    fi
    verify_managed_research_instance
    connect_ssh
    echo "Connecting interactively to $INSTANCE via ${TRANSPORT}..." >&2
    ssh_rc=0
    ssh -t "${SSH_OPTS[@]}" "$SSH_TARGET" || ssh_rc=$?
    exit "$ssh_rc"
    ;;

  down)
    require_bins gcloud python3
    verify_rc=0
    verify_managed_research_instance || verify_rc=$?
    if [ "$verify_rc" -eq 44 ]; then
      echo "Instance '$INSTANCE' is already absent." >&2
      exit 0
    elif [ "$verify_rc" -ne 0 ]; then
      exit "$verify_rc"
    fi
    delete_instance_now
    ;;
esac
