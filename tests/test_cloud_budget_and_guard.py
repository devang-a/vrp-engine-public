"""Tests for cloud_budget.py, Cockpit cloud_budget telemetry, CLI alerts, and scripts/gcp-trial-guard.sh."""
from __future__ import annotations

import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

from daytrader.cockpit.service import load_cockpit_snapshot
from daytrader.core.clock import IST
from daytrader.ops.cloud_budget import load_cloud_budget_status, summarize_cloud_budget_for_alert

REPO_ROOT = Path(__file__).resolve().parents[1]
GUARD_SCRIPT = REPO_ROOT / "scripts" / "gcp-trial-guard.sh"
BUDGET_CONFIG = REPO_ROOT / "config" / "cloud_budget.json"


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _write_budget(repo: Path, payload: dict) -> None:
    (repo / "config").mkdir(parents=True, exist_ok=True)
    (repo / "config" / "cloud_budget.json").write_text(json.dumps(payload), encoding="utf-8")


def _base_budget() -> dict:
    return json.loads(BUDGET_CONFIG.read_text(encoding="utf-8"))


class TestCloudBudgetAndTrialGuard(unittest.TestCase):
    def test_live_config_math_boundaries_and_timezone(self) -> None:
        # Jan 10, 2026: 81 days until 2026-04-01 -> OK.
        st_ok, err = load_cloud_budget_status(REPO_ROOT, today_ist=date(2026, 1, 10))
        self.assertIsNone(err)
        assert st_ok is not None
        bg = st_ok["billing_guard"]
        self.assertEqual(bg["days_until_trial_expiry"], 81)
        self.assertEqual(bg["alert_level"], "OK")
        self.assertFalse(bg["auto_charge_on_trial_end"])
        self.assertAlmostEqual(bg["total_active_credits_inr"], 32000.0, places=1)
        self.assertGreater(bg["post_trial_dev_months_covered"], 12.0)

        # Mar 27, 2026: 5 days left -> WARNING.
        st_warn, err2 = load_cloud_budget_status(REPO_ROOT, today_ist=date(2026, 3, 27))
        self.assertIsNone(err2)
        assert st_warn is not None
        self.assertEqual(st_warn["billing_guard"]["days_until_trial_expiry"], 5)
        self.assertEqual(st_warn["billing_guard"]["alert_level"], "WARNING")

        # UTC-aware 2026-03-31T20:00:00Z == 2026-04-01 01:30 IST -> days_left == 0 (EXPIRED TODAY).
        st_zero, err_z = load_cloud_budget_status(
            REPO_ROOT, today_ist=datetime(2026, 3, 31, 20, 0, tzinfo=timezone.utc)
        )
        self.assertIsNone(err_z)
        assert st_zero is not None
        bgz = st_zero["billing_guard"]
        self.assertEqual(bgz["days_until_trial_expiry"], 0)
        self.assertEqual(bgz["expiry_phrase"], "EXPIRED TODAY")
        self.assertEqual(bgz["welcome_trial_remaining_inr"], 0.0)
        self.assertAlmostEqual(bgz["total_active_credits_inr"], bgz["developer_program_total_inr"], places=2)

        # Expired 3 days ago: clean phrase, no negative "-3d to trial end", expired welcome zeroed.
        st_exp, err_e = load_cloud_budget_status(REPO_ROOT, today_ist=date(2026, 4, 4))
        self.assertIsNone(err_e)
        assert st_exp is not None
        bge = st_exp["billing_guard"]
        self.assertEqual(bge["days_until_trial_expiry"], -3)
        self.assertEqual(bge["expiry_phrase"], "EXPIRED 3d ago")
        self.assertIn("EXPIRED 3d ago", bge["action_summary"])
        self.assertEqual(bge["welcome_trial_remaining_inr"], 0.0)
        self.assertEqual(bge["alert_level"], "CRITICAL")

        summary = summarize_cloud_budget_for_alert(REPO_ROOT, today_ist=date(2026, 1, 10))
        self.assertEqual(summary["gcp_trial_days_left"], 81)
        self.assertEqual(summary["gcp_guard_level"], "OK")

    def test_adversarial_and_corrupt_configs_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)

            # Invalid today_ist string returns explicit error.
            st, err = load_cloud_budget_status(REPO_ROOT, today_ist="2027-02-30")
            self.assertIsNone(st)
            self.assertEqual(err, "invalid_today_ist")

            # Missing config returns (None, None) and does NOT degrade Cockpit.
            missing_repo = base / "missing"
            (missing_repo / "config").mkdir(parents=True)
            (missing_repo / "config" / "policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False}),
                encoding="utf-8",
            )
            snap_missing = load_cockpit_snapshot(missing_repo, now_ist=datetime(2026, 12, 6, 14, 0, tzinfo=IST))
            self.assertFalse(snap_missing["cloud_budget"]["available"])
            self.assertNotIn("cloud_budget", snap_missing["source_health"]["degraded_sources"])

            # Symlinked config fails closed.
            sym_repo = base / "sym"
            (sym_repo / "config").mkdir(parents=True)
            (sym_repo / "config" / "cloud_budget.json").symlink_to(BUDGET_CONFIG)
            st_sym, err_sym = load_cloud_budget_status(sym_repo)
            self.assertIsNone(st_sym)
            self.assertEqual(err_sym, "symlinked_cloud_budget_config")

            # NaN / Infinity rejected.
            nan_repo = base / "nan"
            (nan_repo / "config").mkdir(parents=True)
            (nan_repo / "config" / "cloud_budget.json").write_text('{"billing_guard":{"welcome_trial_remaining_inr":NaN}}')
            self.assertEqual(load_cloud_budget_status(nan_repo)[1], "invalid_cloud_budget_json")

            # Non-list payment_methods_observed rejected cleanly (no TypeError crash).
            for bad_pm in (123, True, "Primary billing account"):
                r = base / f"pm_{type(bad_pm).__name__}"
                cfg = _base_budget()
                cfg["billing_guard"]["payment_methods_observed"] = bad_pm
                _write_budget(r, cfg)
                self.assertEqual(load_cloud_budget_status(r)[1], "invalid_payment_methods")

            # Inverted alert thresholds (warn < crit) rejected.
            inv_thr = base / "inv_thr"
            cfg = _base_budget()
            cfg["billing_guard"]["warn_days_before_expiry"] = 2
            cfg["billing_guard"]["critical_days_before_expiry"] = 5
            _write_budget(inv_thr, cfg)
            self.assertEqual(load_cloud_budget_status(inv_thr)[1], "invalid_alert_day_thresholds")

            # Non-bool auto_charge_on_trial_end rejected.
            bad_ac = base / "bad_ac"
            cfg = _base_budget()
            cfg["billing_guard"]["auto_charge_on_trial_end"] = "no"
            _write_budget(bad_ac, cfg)
            self.assertEqual(load_cloud_budget_status(bad_ac)[1], "invalid_auto_charge_flag")

            # Corrupt config degrades Cockpit cleanly instead of HTTP 500.
            corrupt_repo = base / "corrupt"
            (corrupt_repo / "config").mkdir(parents=True)
            (corrupt_repo / "config" / "policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False}),
                encoding="utf-8",
            )
            (corrupt_repo / "config" / "cloud_budget.json").write_text("{corrupt", encoding="utf-8")
            snap_bad = load_cockpit_snapshot(corrupt_repo, now_ist=datetime(2026, 12, 6, 14, 0, tzinfo=IST))
            self.assertFalse(snap_bad["cloud_budget"]["available"])
            self.assertIn("cloud_budget", snap_bad["source_health"]["degraded_sources"])

    def test_no_leaked_billing_ids_or_emails_in_tracked_files(self) -> None:
        billing_id_re = re.compile(r"\b[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}\b")
        email_re = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
        for path in (BUDGET_CONFIG, GUARD_SCRIPT):
            text = path.read_text(encoding="utf-8")
            self.assertIsNone(billing_id_re.search(text), f"Billing Account ID leaked in {path}")
            self.assertIsNone(email_re.search(text), f"Email leaked in {path}")

    def test_cli_send_alert_with_cloud_budget_fails_open_on_corrupt_config(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_repo = Path(td)
            (tmp_repo / "config").mkdir()
            (tmp_repo / "config" / "cloud_budget.json").write_text("{broken", encoding="utf-8")
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "daytrader.cli",
                    "send-alert",
                    "--severity",
                    "INFO",
                    "--event",
                    "test_cloud_guard",
                    "--title",
                    "Test",
                    "--cloud-budget",
                    "--cloud-budget-root",
                    str(tmp_repo),
                ],
                cwd=str(REPO_ROOT),
                env={
                    **os.environ,
                    "PYTHONPATH": str(REPO_ROOT / "src"),
                    "DAYTRADER_TELEGRAM_BOT_TOKEN": "",
                    "DAYTRADER_TELEGRAM_CHAT_ID": "",
                    "DAYTRADER_ALERT_WEBHOOK_URL": "",
                    "DAYTRADER_ALERTS_NO_KEYCHAIN": "1",
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out_payload = json.loads(proc.stdout)
            self.assertFalse(out_payload["configured"])
            self.assertFalse(out_payload["sent"])

    def test_guard_script_syntax_refusals_and_invalid_inputs(self) -> None:
        proc = subprocess.run(["bash", "-n", str(GUARD_SCRIPT)], capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)

        # Invalid calendar date exits cleanly with code 2 (not Python traceback exit 1).
        bad_dt = subprocess.run(
            ["bash", str(GUARD_SCRIPT), "status", "--today", "2027-02-30", "--dry-run"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(bad_dt.returncode, 2)
        self.assertIn("Invalid calendar date", bad_dt.stderr)

        # Invalid DAYTRADER_SCHEDULE_POLICY rejected.
        bad_pol = subprocess.run(
            ["bash", str(GUARD_SCRIPT), "status", "--dry-run"],
            env={**os.environ, "DAYTRADER_SCHEDULE_POLICY": "pol-a,pol-b"},
            capture_output=True,
            text=True,
        )
        self.assertEqual(bad_pol.returncode, 2)
        self.assertIn("DAYTRADER_SCHEDULE_POLICY", bad_pol.stderr)

        # Refuses enforce-post-trial when > 7 days left without --force.
        refused = subprocess.run(
            ["bash", str(GUARD_SCRIPT), "enforce-post-trial", "--today", "2026-01-10", "--dry-run"],
            env={**os.environ, "DAYTRADER_ASSUME_OUTSIDE_MARKET": "1"},
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("REFUSED", refused.stderr)

        # --force overrides > 7 days refusal.
        forced = subprocess.run(
            ["bash", str(GUARD_SCRIPT), "enforce-post-trial", "--today", "2026-01-10", "--force", "--dry-run"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(forced.returncode, 0, forced.stderr)
        self.assertEqual(json.loads(forced.stdout)["target_machine_type"], "e2-micro")

        # Allows --stop-all dry-run inside the 7-day window.
        ok_stop = subprocess.run(
            ["bash", str(GUARD_SCRIPT), "enforce-post-trial", "--stop-all", "--today", "2026-03-28", "--dry-run"],
            env={**os.environ, "DAYTRADER_ASSUME_OUTSIDE_MARKET": "1"},
            capture_output=True,
            text=True,
        )
        self.assertEqual(ok_stop.returncode, 0, ok_stop.stderr)
        plan_stop = json.loads(ok_stop.stdout)
        self.assertTrue(plan_stop["stop_all"])
        self.assertIn("detach_auto_start_schedule_for_zero_compute", plan_stop["planned_steps"])

    def test_guard_script_downsize_and_stop_all_fail_closed_with_fake_gcloud(self) -> None:
        for mode, remove_rc, attached, expect_rc in (
            ("downsize", 0, "", 0),
            ("stop_all_ok", 0, "https://compute/projects/p/regions/asia-south1/resourcePolicies/daytrader-nse-hours", 0),
            ("stop_all_already_detached", 1, "", 0),
            ("stop_all_remove_fails", 1, "daytrader-nse-hours", 1),
        ):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                bin_dir = tmp / "bin"
                bin_dir.mkdir()
                log_file = tmp / "gcloud.jsonl"
                _write_exec(
                    bin_dir / "gcloud",
                    f"""#!{sys.executable}
import json, pathlib, sys
log_p = pathlib.Path({str(log_file)!r})
args = sys.argv[1:]
with log_p.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(args) + "\\n")
if args[:3] == ["compute", "instances", "describe"]:
    if args[3] == "daytrader-research":
        sys.stderr.write("The resource was not found\\n")
        sys.exit(1)
    fmt = next((a.split("=", 1)[1] for a in args if a.startswith("--format=")), "")
    if fmt == "value(status)":
        print("RUNNING" if {mode!r} == "downsize" else "TERMINATED")
    elif "machineType" in fmt:
        print("e2-medium")
    elif "resourcePolicies" in fmt:
        print({attached!r})
    sys.exit(0)
if args[:3] == ["compute", "instances", "remove-resource-policies"]:
    sys.exit({remove_rc})
sys.exit(0)
""",
                )
                env = {
                    **os.environ,
                    "PATH": f"{bin_dir}:{os.environ['PATH']}",
                    "DAYTRADER_ASSUME_OUTSIDE_MARKET": "1",
                    "DAYTRADER_PYTHON_BIN": sys.executable,
                }
                cmd = ["bash", str(GUARD_SCRIPT), "enforce-post-trial", "--today", "2026-03-28"]
                if mode != "downsize":
                    cmd.append("--stop-all")
                proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
                self.assertEqual(proc.returncode, expect_rc, proc.stderr)
                calls = [json.loads(ln) for ln in log_file.read_text(encoding="utf-8").splitlines()]
                if mode == "downsize":
                    self.assertIn("POST_TRIAL_DOWNSIZE_OK", proc.stdout)
                    self.assertTrue(any(c[:4] == ["compute", "instances", "stop", "daytrader-recorder"] for c in calls))
                    self.assertTrue(
                        any(
                            c[:4] == ["compute", "instances", "set-machine-type", "daytrader-recorder"]
                            and "--machine-type=e2-micro" in c
                            for c in calls
                        )
                    )
                elif mode == "stop_all_ok":
                    self.assertIn("POST_TRIAL_STOP_ALL_OK", proc.stdout)
                    self.assertTrue(any(c[:3] == ["compute", "instances", "remove-resource-policies"] for c in calls))
                elif mode == "stop_all_already_detached":
                    self.assertIn("POST_TRIAL_STOP_ALL_OK", proc.stdout)
                    self.assertFalse(any(c[:3] == ["compute", "instances", "remove-resource-policies"] for c in calls))
                elif mode == "stop_all_remove_fails":
                    self.assertNotIn("POST_TRIAL_STOP_ALL_OK", proc.stdout)


if __name__ == "__main__":
    unittest.main()
