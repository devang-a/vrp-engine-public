#!/usr/bin/env bash
# GCP Free Trial Expiry Guard & Post-Trial Cost Downsize Script for ai-daytrader.
#
# What this script DOES automatically (safe, reversible GCP compute operations):
#   1. Reads config/cloud_budget.json to compute exact days until Welcome Trial expiry.
#   2. `enforce-post-trial`:
#        - Refuses to run > 7 days before trial expiry OR during Mon-Fri 08:45-16:15 IST
#          NSE market hours unless --force is explicitly passed.
#        - Deletes any leftover `daytrader-research` VM via scripts/gcp-research-vm.sh down.
#        - Stops `daytrader-recorder` cleanly if running.
#        - Default: resizes `daytrader-recorder` to `e2-micro` (~Rs 550/mo, covered 100% by
#          banked Google Developer Program credits = Rs 0 out of pocket while
#          keeping static IP 203.0.113.10 and daily recording alive).
#        - With `--stop-all`: leaves `daytrader-recorder` TERMINATED and detaches the
#          `daytrader-nse-hours` auto-start schedule so monthly compute spend drops to Rs 0.
#
# What NO local script can do (manual user action required):
#   - Cloud billing / autopay mandates require interactive authenticated user
#     confirmation / 2FA. This script prints the exact manual checklist and billing URL.
#
# Usage:
#   ./scripts/gcp-trial-guard.sh status [--today YYYY-MM-DD]
#   ./scripts/gcp-trial-guard.sh enforce-post-trial [--stop-all] [--force] [--dry-run] [--today YYYY-MM-DD]
# END_HELP
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${DAYTRADER_REPO_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}"
PROJECT="${DAYTRADER_GCP_PROJECT:-my-gcp-project-id}"
ZONE="${DAYTRADER_GCP_ZONE:-asia-south1-a}"
RECORDER_VM="${DAYTRADER_RECORDER_VM:-daytrader-recorder}"
SCHEDULE_POLICY="${DAYTRADER_SCHEDULE_POLICY:-daytrader-nse-hours}"
PYTHON_BIN="${DAYTRADER_PYTHON_BIN:-python3}"

STOP_ALL=false
FORCE=false
DRY_RUN=false
TODAY_OVERRIDE=""

SUBCMD="${1:-}"
if [ -z "$SUBCMD" ] || [ "$SUBCMD" = "-h" ] || [ "$SUBCMD" = "--help" ]; then
  sed -n '2,/^# END_HELP$/{/^# END_HELP$/d; s/^# \{0,1\}//p;}' "$0"
  exit 0
fi
shift

while [ $# -gt 0 ]; do
  case "$1" in
    --stop-all) STOP_ALL=true; shift ;;
    --force) FORCE=true; shift ;;
    --dry-run) DRY_RUN=true; shift ;;
    --today)
      [ $# -ge 2 ] || { echo "ERROR: --today requires YYYY-MM-DD" >&2; exit 2; }
      TODAY_OVERRIDE="$2"; shift 2 ;;
    *)
      echo "ERROR: Unknown option '$1'" >&2
      exit 2 ;;
  esac
done

case "$SUBCMD" in
  status|enforce-post-trial) ;;
  *)
    echo "ERROR: Unknown subcommand '$SUBCMD' (expected: status|enforce-post-trial)" >&2
    exit 2 ;;
esac

if ! [[ "$PROJECT" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "ERROR: Invalid DAYTRADER_GCP_PROJECT '$PROJECT'." >&2
  exit 2
fi
if ! [[ "$ZONE" =~ ^[a-z]+-[a-z0-9]+-[a-z]$ ]]; then
  echo "ERROR: Invalid DAYTRADER_GCP_ZONE '$ZONE'." >&2
  exit 2
fi
if ! [[ "$RECORDER_VM" =~ ^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$ ]]; then
  echo "ERROR: Invalid DAYTRADER_RECORDER_VM '$RECORDER_VM'." >&2
  exit 2
fi
if ! [[ "$SCHEDULE_POLICY" =~ ^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$ ]]; then
  echo "ERROR: Invalid DAYTRADER_SCHEDULE_POLICY '$SCHEDULE_POLICY'." >&2
  exit 2
fi
if [ -n "$TODAY_OVERRIDE" ] && ! [[ "$TODAY_OVERRIDE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "ERROR: Invalid --today '$TODAY_OVERRIDE' (expected YYYY-MM-DD)." >&2
  exit 2
fi

read_budget_json() {
  PYTHONPATH="$REPO_ROOT/src" "$PYTHON_BIN" - "$REPO_ROOT" "$TODAY_OVERRIDE" <<'PY'
import json, sys
from datetime import date
from pathlib import Path
from daytrader.ops.cloud_budget import load_cloud_budget_status

repo = Path(sys.argv[1])
today_raw = sys.argv[2]
today_dt = None
if today_raw:
    try:
        today_dt = date.fromisoformat(today_raw)
    except ValueError:
        sys.stderr.write(f"ERROR: Invalid calendar date for --today: {today_raw!r}\n")
        sys.exit(2)
status, err = load_cloud_budget_status(repo, today_ist=today_dt)
if err is not None or status is None:
    sys.stderr.write(f"ERROR: Unable to load config/cloud_budget.json: {err or 'missing'}\n")
    sys.exit(2)
print(json.dumps(status, indent=2, sort_keys=True))
PY
}

in_nse_market_window() {
  if [ "${DAYTRADER_ASSUME_OUTSIDE_MARKET:-0}" = "1" ]; then
    return 1
  fi
  local dow hm
  dow="$(TZ=Asia/Kolkata date +%u)"
  hm="$(TZ=Asia/Kolkata date +%H%M)"
  [ "$dow" -le 5 ] && [ "$((10#$hm))" -ge 845 ] && [ "$((10#$hm))" -lt 1615 ]
}

print_manual_autopay_checklist() {
  cat >&2 <<'EOF'

=== Manual Autopay & Billing Safety Checklist (cannot be automated by a script) ===
1. GCP Free Trial does NOT auto-charge when it expires (VMs simply pause
   unless you manually click "Upgrade to full account").
2. If you choose to upgrade so daytrader-recorder keeps running on e2-micro (~Rs 550/mo,
   covered 100% by banked Google Developer Program credits):
   - Review your billing payment method / autopay settings in the cloud console
     if you want strict manual-only payments.
   - Verify your monthly Rs 850 budget alert at:
     https://console.cloud.google.com/billing/budgets
EOF
}

BUDGET_JSON="$(read_budget_json)"

DAYS_LEFT="$(printf '%s' "$BUDGET_JSON" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["billing_guard"]["days_until_trial_expiry"])')"
POST_TRIAL_TYPE="$(printf '%s' "$BUDGET_JSON" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["primary_vm"]["post_trial_machine_type"])')"
ALERT_LEVEL="$(printf '%s' "$BUDGET_JSON" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["billing_guard"]["alert_level"])')"

if ! [[ "$POST_TRIAL_TYPE" =~ ^[a-z][a-z0-9]*-[a-z0-9]+(-[0-9]+)?$ ]]; then
  echo "ERROR: Invalid post_trial_machine_type '$POST_TRIAL_TYPE' in config/cloud_budget.json." >&2
  exit 2
fi

if [ "$SUBCMD" = "status" ]; then
  printf '%s\n' "$BUDGET_JSON"
  if command -v gcloud >/dev/null 2>&1 && [ "$DRY_RUN" != true ]; then
    echo "" >&2
    echo "=== Live GCP Instances ($PROJECT) ===" >&2
    gcloud compute instances list --project="$PROJECT" \
      --format='table(name,zone.basename(),machineType.basename(),status,networkInterfaces[0].accessConfigs[0].natIP:label=EXT_IP)' >&2 || true
  fi
  print_manual_autopay_checklist
  exit 0
fi

# enforce-post-trial
if [ "$DAYS_LEFT" -gt 7 ] && [ "$FORCE" != true ]; then
  echo "REFUSED: Trial still has ${DAYS_LEFT} days left (> 7d window, alert_level=${ALERT_LEVEL}). Pass --force to override." >&2
  exit 2
fi

if in_nse_market_window && [ "$FORCE" != true ]; then
  echo "REFUSED: Currently inside Mon-Fri 08:45-16:15 IST NSE market window. Run after 16:15 IST or pass --force." >&2
  exit 2
fi

if [ "$DRY_RUN" = true ]; then
  "$PYTHON_BIN" - "$PROJECT" "$ZONE" "$RECORDER_VM" "$POST_TRIAL_TYPE" "$SCHEDULE_POLICY" "$STOP_ALL" "$DAYS_LEFT" "$ALERT_LEVEL" <<'PY'
import json, sys
out = {
    "action": "enforce-post-trial",
    "dry_run": True,
    "project": sys.argv[1],
    "zone": sys.argv[2],
    "recorder_vm": sys.argv[3],
    "target_machine_type": sys.argv[4],
    "schedule_policy": sys.argv[5],
    "stop_all": sys.argv[6] == "true",
    "days_until_trial_expiry": int(sys.argv[7]),
    "alert_level": sys.argv[8],
    "planned_steps": [
        "delete_ephemeral_research_vm_if_present",
        "stop_recorder_vm_if_running",
        "detach_auto_start_schedule_for_zero_compute" if sys.argv[6] == "true" else f"resize_recorder_vm_to_{sys.argv[4]}",
    ],
}
print(json.dumps(out, indent=2, sort_keys=True))
PY
  print_manual_autopay_checklist
  exit 0
fi

if ! command -v gcloud >/dev/null 2>&1; then
  echo "ERROR: gcloud CLI not found in PATH." >&2
  exit 2
fi

# Step 1: Delete any leftover ephemeral research VM cleanly via gcp-research-vm.sh down.
if [ -x "$REPO_ROOT/scripts/gcp-research-vm.sh" ]; then
  echo "[1/3] Ensuring ephemeral research VM is deleted..." >&2
  DAYTRADER_REPO_ROOT="$REPO_ROOT" DAYTRADER_GCP_PROJECT="$PROJECT" DAYTRADER_GCP_ZONE="$ZONE" \
    "$REPO_ROOT/scripts/gcp-research-vm.sh" down
fi

# Step 2: Inspect recorder VM and stop if running.
echo "[2/3] Checking $RECORDER_VM status..." >&2
rec_status="$(gcloud compute instances describe "$RECORDER_VM" \
  --project="$PROJECT" --zone="$ZONE" --format='value(status)')"
if [ "$rec_status" != "TERMINATED" ]; then
  echo "Stopping $RECORDER_VM (current status=$rec_status)..." >&2
  gcloud compute instances stop "$RECORDER_VM" --project="$PROJECT" --zone="$ZONE" --quiet
fi

# Step 3: Either detach schedule (--stop-all) OR resize cleanly to e2-micro.
if [ "$STOP_ALL" = true ]; then
  echo "[3/3] Checking attached auto-start schedule '$SCHEDULE_POLICY' on $RECORDER_VM..." >&2
  attached_policies="$(gcloud compute instances describe "$RECORDER_VM" \
    --project="$PROJECT" --zone="$ZONE" --format='value(resourcePolicies)')"
  if printf '%s\n' "$attached_policies" | grep -qE "(^|/|;|,| )${SCHEDULE_POLICY}($|;|,| )"; then
    echo "Detaching auto-start schedule '$SCHEDULE_POLICY' from $RECORDER_VM for Rs 0 compute..." >&2
    gcloud compute instances remove-resource-policies "$RECORDER_VM" \
      --project="$PROJECT" --zone="$ZONE" \
      --resource-policies="$SCHEDULE_POLICY" --quiet
  else
    echo "Schedule '$SCHEDULE_POLICY' is already detached from $RECORDER_VM." >&2
  fi
  echo "POST_TRIAL_STOP_ALL_OK vm=$RECORDER_VM status=TERMINATED schedule_detached=$SCHEDULE_POLICY"
else
  cur_type="$(gcloud compute instances describe "$RECORDER_VM" \
    --project="$PROJECT" --zone="$ZONE" --format='value(machineType.basename())')"
  if [ "$cur_type" = "$POST_TRIAL_TYPE" ]; then
    echo "[3/3] $RECORDER_VM is already $POST_TRIAL_TYPE." >&2
  else
    echo "[3/3] Resizing $RECORDER_VM from $cur_type -> $POST_TRIAL_TYPE..." >&2
    gcloud compute instances set-machine-type "$RECORDER_VM" \
      --project="$PROJECT" --zone="$ZONE" \
      --machine-type="$POST_TRIAL_TYPE" --quiet
  fi
  echo "POST_TRIAL_DOWNSIZE_OK vm=$RECORDER_VM machine_type=$POST_TRIAL_TYPE"
fi

print_manual_autopay_checklist
