#!/usr/bin/env bash
# Sync read-only NSE market archives from the Mumbai GCP recorder VM to local data/archive/.
# Usage:
#   ./scripts/sync-cloud-archive.sh [YYYY-MM-DD|--all] [--wake] [--iap]
# With --wake, if the VM is stopped (e.g., evening after 16:15 IST), starts it briefly,
# syncs all new files, and stops it back down automatically so zero overnight compute is billed.
# With --iap (or automatically if direct port-22 SSH times out/fails), routes SSH/rsync/scp
# through an ephemeral `gcloud compute start-iap-tunnel` on localhost and tears it down on exit.
# Strictly read-only: never modifies broker state or config/policy.json.
set -euo pipefail

PROJECT="my-gcp-project-id"
ZONE="asia-south1-a"
INSTANCE="daytrader-recorder"
VM_IP="203.0.113.10"
SSH_KEY="$HOME/.ssh/google_compute_engine"
REPO_ROOT="/path/to/vrp-engine"
LOCAL_ARCHIVE="$REPO_ROOT/data/archive"
REMOTE_USER="${CLOUD_RECORDER_USER:-$USER}"

TARGET_DATE=""
WAKE_IF_STOPPED=false
FORCE_IAP=false
for arg in "$@"; do
  case "$arg" in
    --wake) WAKE_IF_STOPPED=true ;;
    --iap) FORCE_IAP=true ;;
    *) TARGET_DATE="$arg" ;;
  esac
done
if [ -z "$TARGET_DATE" ]; then
  TARGET_DATE="$(TZ=Asia/Kolkata date +%Y-%m-%d)"
fi
if [ "$TARGET_DATE" != "--all" ] && ! [[ "$TARGET_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Invalid date argument: '$TARGET_DATE' (expected YYYY-MM-DD or --all)" >&2
  exit 2
fi

# Preflight required binaries BEFORE waking the VM.
for bin in gcloud ssh scp rsync; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: Required dependency '$bin' not found in PATH." >&2
    exit 2
  fi
done

mkdir -p "$LOCAL_ARCHIVE" "$REPO_ROOT/data/runtime"

SSH_OPTS=(-i "$SSH_KEY" -o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=10)
SSH_TARGET="${REMOTE_USER}@${VM_IP}"
TRANSPORT="direct"
IAP_PID=""
IAP_PORT=""
WOKE_VM=false
VM_STOPPED=false

pick_free_port() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
  else
    echo $((22000 + RANDOM % 8000))
  fi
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
    -o Port="$IAP_PORT"
    -o HostKeyAlias="$INSTANCE"
    -o StrictHostKeyChecking=accept-new
    -o BatchMode=yes
    -o ConnectTimeout=10
  )
  SSH_TARGET="${REMOTE_USER}@127.0.0.1"
  TRANSPORT="iap"

  local ready=false
  for _ in $(seq 1 25); do
    if ! kill -0 "$IAP_PID" 2>/dev/null; then
      echo "ERROR: gcloud IAP tunnel process exited unexpectedly." >&2
      return 1
    fi
    if ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "true" 2>/dev/null; then
      ready=true
      break
    fi
    sleep 1
  done

  if [ "$ready" != true ]; then
    echo "ERROR: Timed out waiting for SSH over IAP tunnel (127.0.0.1:${IAP_PORT})." >&2
    return 1
  fi
  return 0
}

in_nse_schedule_window() {
  local dow hm
  dow="$(TZ=Asia/Kolkata date +%u)"
  hm="$(TZ=Asia/Kolkata date +%H%M)"
  [ "$dow" -le 5 ] && [ "$((10#$hm))" -ge 845 ] && [ "$((10#$hm))" -lt 1615 ]
}

stop_woken_vm() {
  if [ "$WOKE_VM" != true ] || [ "$VM_STOPPED" = true ]; then
    return 0
  fi
  if in_nse_schedule_window; then
    echo "Leaving $INSTANCE running (now inside Mon-Fri 08:45-16:15 IST scheduled window)." >&2
    VM_STOPPED=true
    return 0
  fi
  echo "Stopping $INSTANCE back down cleanly..."
  if ! gcloud compute instances stop "$INSTANCE" --project="$PROJECT" --zone="$ZONE" --quiet >/dev/null; then
    echo "ERROR: Failed to stop $INSTANCE! Stop manually to avoid idle billing." >&2
    return 1
  fi
  VM_STOPPED=true
  return 0
}

CLEANUP_DONE=false
cleanup() {
  local rc="${1:-$?}"
  if [ "$CLEANUP_DONE" = true ]; then
    return "$rc"
  fi
  CLEANUP_DONE=true
  trap - EXIT INT TERM HUP
  stop_iap_tunnel
  if ! stop_woken_vm; then
    if [ "$rc" -eq 0 ]; then
      rc=1
    fi
  fi
  return "$rc"
}
cleanup_exit() {
  local rc=$?
  cleanup "$rc"
  exit $?
}
cleanup_signal() {
  local sig_rc="$1"
  cleanup "$sig_rc" || true
  exit "$sig_rc"
}
trap cleanup_exit EXIT
trap 'cleanup_signal 130' INT
trap 'cleanup_signal 143' TERM
trap 'cleanup_signal 129' HUP

if ! STATUS="$(gcloud compute instances describe "$INSTANCE" --project="$PROJECT" --zone="$ZONE" --format='get(status)' 2>/dev/null)" || [ -z "$STATUS" ]; then
  echo "ERROR: Could not query status of $INSTANCE via gcloud; refusing to wake or stop VM." >&2
  exit 1
fi
if [ "$STATUS" != "RUNNING" ]; then
  if [ "$STATUS" != "TERMINATED" ] && [ "$STATUS" != "STOPPED" ]; then
    echo "ERROR: Cloud recorder VM ($INSTANCE) is in transitional/unexpected state '$STATUS'; refusing to wake or stop." >&2
    exit 1
  fi
  if [ "$WAKE_IF_STOPPED" = true ]; then
    echo "Waking $INSTANCE ($STATUS -> RUNNING) for quick archive sync..."
    # Arm stop-on-cleanup only when VM was verified STOPPED/TERMINATED before start.
    WOKE_VM=true
    gcloud compute instances start "$INSTANCE" --project="$PROJECT" --zone="$ZONE" --quiet >/dev/null
    if [ "$FORCE_IAP" = true ]; then
      # Give sshd a moment to boot, then connect via IAP tunnel.
      sleep 5
      start_iap_tunnel
    else
      SSH_READY=false
      for _ in $(seq 1 6); do
        if ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "true" 2>/dev/null; then
          SSH_READY=true
          break
        fi
        sleep 3
      done
      if [ "$SSH_READY" != true ]; then
        echo "Direct SSH to ${VM_IP}:22 timed out after wake; falling back to gcloud IAP tunnel..." >&2
        start_iap_tunnel
      fi
    fi
  else
    echo "Cloud recorder VM ($INSTANCE) is currently $STATUS (scheduled Mon-Fri 08:45-16:15 IST)."
    echo "Re-run with --wake to briefly boot, sync, and shut it back down automatically."
    exit 1
  fi
else
  if [ "$FORCE_IAP" = true ]; then
    start_iap_tunnel
  elif ! ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "true" 2>/dev/null; then
    echo "Direct SSH to ${VM_IP}:22 failed/timed out; falling back to gcloud IAP tunnel..." >&2
    start_iap_tunnel
  fi
fi

if [ "$TARGET_DATE" = "--all" ]; then
  REMOTE_DATES="$(ssh "${SSH_OPTS[@]}" "$SSH_TARGET" 'ls -1d ~/ai-daytrader/data/archive/date=* 2>/dev/null || true')"
  if [ -n "$REMOTE_DATES" ]; then
    # Sync immutable shards without re-copying, and update mutable metadata/snapshots by checksum.
    rsync -az --stats --checksum --exclude='*.tmp' --exclude='catalog.sqlite*' \
      -e "ssh ${SSH_OPTS[*]}" \
      "${SSH_TARGET}:~/ai-daytrader/data/archive/date=*" \
      "$LOCAL_ARCHIVE/"
  else
    echo "No date=* archive folders on VM yet."
  fi
else
  REMOTE_CHECK="$(ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "test -d ~/ai-daytrader/data/archive/date=$TARGET_DATE && echo EXISTS || echo MISSING")"
  if [ "$REMOTE_CHECK" = "EXISTS" ]; then
    mkdir -p "$LOCAL_ARCHIVE/date=$TARGET_DATE"
    rsync -az --stats --checksum --exclude='*.tmp' --exclude='catalog.sqlite*' \
      -e "ssh ${SSH_OPTS[*]}" \
      "${SSH_TARGET}:~/ai-daytrader/data/archive/date=$TARGET_DATE/" \
      "$LOCAL_ARCHIVE/date=$TARGET_DATE/"
  elif [ "$REMOTE_CHECK" = "MISSING" ]; then
    echo "No archive folder date=$TARGET_DATE found on VM."
  else
    echo "ERROR: Unexpected SSH probe response for date=$TARGET_DATE" >&2
    exit 1
  fi
fi

# Fetch read-only status snapshot atomically (never leaves partial JSON or clobbers local daemon status)
STATUS_TMP="$REPO_ROOT/data/runtime/.cloud-feed-daemon-status.json.tmp.$$"
if scp -q "${SSH_OPTS[@]}" \
  "${SSH_TARGET}:~/ai-daytrader/data/runtime/feed-daemon-status.json" \
  "$STATUS_TMP"; then
  mv -f "$STATUS_TMP" "$REPO_ROOT/data/runtime/cloud-feed-daemon-status.json"
else
  rm -f -- "$STATUS_TMP"
  echo "WARNING: Could not fetch remote feed-daemon-status.json from $VM_IP" >&2
fi

stop_iap_tunnel
# Stop woken VM BEFORE emitting CLOUD_SYNC_OK so cleanup failures never print false success.
stop_woken_vm
echo "CLOUD_SYNC_OK target=$TARGET_DATE vm=$VM_IP woke=$WOKE_VM transport=$TRANSPORT"
