"""Unit tests for the local-only (127.0.0.1) FastAPI Web Cockpit service and API endpoints."""
from __future__ import annotations

import importlib.util
import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from daytrader.cockpit.service import (
    clear_emergency_halt,
    compute_nse_session_countdown,
    inspect_local_pid,
    load_cockpit_snapshot,
    trigger_emergency_stop,
    validate_loopback_host,
    verify_cockpit_mutation_request,
    verify_cockpit_request,
)
from daytrader.core.clock import IST
from unittest import mock


def _seed_temp_repo(root: Path) -> None:
    (root / "config").mkdir(parents=True)
    (root / "config/policy.json").write_text(json.dumps({
        "mode": "paper_only",
        "live_execution_enabled": False,
        "execution_venue": "paper_matching_engine",
        "data_provider": "upstox_v3_analytics_readonly",
        "books": {
            "equity_mis": {"initial_capital_inr": 25000.0},
            "index_fno": {"initial_capital_inr": 100000.0, "require_defined_risk_hedges_for_shorts": True},
        },
        "sebi_and_session": {
            "max_orders_per_second": 8,
            "max_orders_per_minute": 15,
            "no_new_entries_ist": "15:10:00",
            "hard_flatten_ist": "15:12:00",
            "broker_rms_cutoff_ist": "15:20:00",
            "stale_feed_timeout_sec": 10.0,
            "market_protection_bps": {"INDEX_OPTION": 150},
        },
    }))
    (root / "data/runtime").mkdir(parents=True)
    (root / "data/research/post-session-audits").mkdir(parents=True)
    (root / "data/research/index-fno-calibration-audit.json").write_text(json.dumps({
        "qualified_for_calibration": False,
        "gate": {"observed_qualifying_sessions": 0, "min_qualifying_sessions": 5},
        "coverage": {"total_chain_snapshots": 2, "valid_option_ticks": 84},
        "spread_by_moneyness": [],
    }))
    (root / "data/research/friction-audit.json").write_text(json.dumps({
        "measurement_ready": False,
        "ready_instruments": 0,
        "asof": "2026-11-23",
        "requirements": {"min_instruments": 5, "min_sessions": 5},
        "instruments": [],
    }))
    (root / "data/research/post-session-audits/audit-2026-11-23.json").write_text(json.dumps({
        "trade_date": "2026-11-23",
        "durable_paper_replay": {
            "session_id": "fno-vrp-2026-11-23",
            "events_submitted": 88,
            "crash_restart_idempotent_duplicates": 1,
            "fills_total": 0,
            "gross_pnl_inr": 0.0,
            "slippage_drag_already_in_gross_inr": 0.0,
            "fees_2026_inr": 0.0,
            "net_pnl_inr": 0.0,
            "flat": True,
            "reconcile_clean": True,
            "journal_closed": True,
        },
    }))


class CockpitServiceTests(unittest.TestCase):
    def test_loopback_host_enforcement(self):
        self.assertEqual(validate_loopback_host("127.0.0.1"), "127.0.0.1")
        self.assertEqual(validate_loopback_host("localhost"), "localhost")
        self.assertEqual(validate_loopback_host("::1"), "::1")
        for bad in ("0.0.0.0", "192.168.1.10", "example.com", ""):
            with self.assertRaises(ValueError):
                validate_loopback_host(bad)

    def test_nse_holiday_countdown_points_to_25_nov_open(self):
        dt = datetime(2026, 11, 24, 10, 0, 0, tzinfo=IST)
        cd = compute_nse_session_countdown(dt)
        self.assertEqual(cd["phase"], "NSE_HOLIDAY")
        self.assertEqual(cd["next_open_ist"], "2026-11-25T09:15:00+05:30")
        self.assertEqual(cd["seconds_to_next_open"], 23 * 3600 + 15 * 60)

        live_dt = datetime(2026, 11, 25, 15, 11, 0, tzinfo=IST)
        self.assertEqual(compute_nse_session_countdown(live_dt)["phase"], "NO_NEW_ENTRIES")

    def test_snapshot_and_emergency_stop_never_signal_unverified_pid_or_edit_policy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            policy_before = (root / "config/policy.json").read_text()
            # Put current test PID in status file -> must refuse to signal it (not a daytrader recorder & self)
            (root / "data/runtime/feed-daemon-status.json").write_text(json.dumps({
                "pid": os.getpid(), "state": "waiting_for_session", "live_execution_enabled": False,
            }))
            snap = load_cockpit_snapshot(root)
            self.assertEqual(snap["safety"]["mode"], "paper_only")
            self.assertFalse(snap["safety"]["live_execution_enabled"])
            self.assertEqual(snap["safety"]["sebi_april_2026"]["max_orders_per_second"], 8)
            self.assertEqual(snap["calibration_gates"]["index_fno"]["observed_sessions"], 0)
            self.assertEqual(len(snap["strategies"]["post_session_audits"]), 1)

            stop_res = trigger_emergency_stop(root, reason="unit_test")
            self.assertTrue(stop_res["halted"])
            self.assertFalse(stop_res["broker_touched"])
            self.assertEqual(stop_res["signalled_pids"], [])
            self.assertTrue((root / "data/runtime/emergency-halt.json").exists())
            self.assertEqual((root / "config/policy.json").read_text(), policy_before)

            clr = clear_emergency_halt(root)
            self.assertFalse(clr["halted"])
            self.assertTrue(clr["cleared"])
            self.assertFalse((root / "data/runtime/emergency-halt.json").exists())

    def test_host_origin_default_port_and_non_ascii_token_validation(self):
        from daytrader.cockpit.service import parse_host_header

        # Host header parsing handles IPv6, loopback ports, and rejects malformed ports cleanly
        self.assertEqual(parse_host_header("127.0.0.1:8765"), ("127.0.0.1", 8765))
        self.assertEqual(parse_host_header("[::1]:8765"), ("::1", 8765))
        self.assertEqual(parse_host_header("localhost"), ("localhost", None))
        self.assertEqual(parse_host_header("127.0.0.1:notaport"), (None, None))
        self.assertEqual(parse_host_header("127.0.0.1:99999"), (None, None))

        # Default port normalization: http://localhost matches port 80 and implicit None
        self.assertIsNone(
            verify_cockpit_request("localhost", 80, "http://localhost", req_scheme="http")
        )
        self.assertIsNone(
            verify_cockpit_request("localhost", None, "http://localhost:80", req_scheme="http")
        )
        # Mismatched port rejected
        self.assertIsNotNone(
            verify_cockpit_request("127.0.0.1", 8765, "http://127.0.0.1:9999")
        )
        # Malformed Origin ports return error string (never raise ValueError)
        for bad_origin in (
            "http://127.0.0.1:notaport",
            "http://127.0.0.1:99999",
            "http://127.0.0.1:-1",
            "null",
            "",
        ):
            self.assertIsNotNone(
                verify_cockpit_mutation_request("127.0.0.1", 8765, bad_origin, "tok", "tok")
            )
        # Non-ASCII token returns error string (never raises TypeError from secrets.compare_digest)
        self.assertIsNotNone(
            verify_cockpit_mutation_request("127.0.0.1", 8765, "http://127.0.0.1:8765", "tökën-é", "ascii-token")
        )

    def test_strict_pid_verification_rejects_spoofs_out_of_bounds_and_cloud_pids(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            other_repo = (root.parent / f"{root.name}-other").resolve()
            _seed_temp_repo(root)

            # Out-of-bounds, bool, and huge PIDs must be rejected BEFORE os.kill
            with mock.patch("daytrader.cockpit.service.os.kill") as mock_kill:
                for bad_pid in (0, 1, -42, 4_194_305, 10**30, True, "1234"):
                    res = inspect_local_pid(bad_pid, repo_root=root)  # type: ignore[arg-type]
                    self.assertFalse(res["alive"])
                    self.assertFalse(res["verified_daytrader_process"])
                mock_kill.assert_not_called()

            # Spoofed command lines and out-of-repo processes must be rejected
            spoof_cmds = [
                ("100 python3 -c 'import time; time.sleep(60)' -m daytrader.cli record-daemon", root),
                ("100 python3 /tmp/evil.py -m daytrader.cli record-daemon", root),
                ("100 python3 -m daytrader.cli cockpit", root),
                ("100 /tmp/evil/daytrader-feed --keys-file /tmp/k.json", root),
                ("100 python3 -m daytrader.cli record-daemon", other_repo),
            ]
            for ps_out, cwd_path in spoof_cmds:
                with mock.patch("daytrader.cockpit.service.os.kill", return_value=None), \
                     mock.patch("daytrader.cockpit.service.subprocess.check_output", side_effect=[ps_out, ""]), \
                     mock.patch("daytrader.cockpit.service._get_process_cwd", return_value=cwd_path):
                    res = inspect_local_pid(4242, repo_root=root)
                    self.assertTrue(res["alive"])
                    self.assertFalse(res["verified_daytrader_process"], msg=f"Should reject: {ps_out} cwd={cwd_path}")

            # Genuine local in-repo daytrader recorder daemon passes verification
            with mock.patch("daytrader.cockpit.service.os.kill", return_value=None), \
                 mock.patch(
                     "daytrader.cockpit.service.subprocess.check_output",
                     side_effect=["100 /usr/bin/python3 -u -m daytrader.cli record-daemon --duration-sec 60", ""],
                 ), \
                 mock.patch("daytrader.cockpit.service._get_process_cwd", return_value=root):
                ok_res = inspect_local_pid(4242, repo_root=root)
                self.assertTrue(ok_res["alive"])
                self.assertTrue(ok_res["verified_daytrader_process"])

            # Cloud VM PID in cloud-feed-daemon-status.json must NEVER be signalled by local emergency stop
            (root / "data/runtime/cloud-feed-daemon-status.json").write_text(json.dumps({
                "pid": 4242,
                "state": "collecting",
                "heartbeat_ns": 1_795_458_000_000_000_000,
                "snapshots": 12,
                "live_execution_enabled": False,
            }))
            with mock.patch("daytrader.cockpit.service.os.kill") as mock_kill:
                stop_res = trigger_emergency_stop(root, reason="cloud_isolation_test")
                self.assertEqual(stop_res["signalled_pids"], [])
                self.assertEqual(stop_res["skipped_reason"], "no_live_recorder_pid")
                mock_kill.assert_not_called()

            # Even if cloud status is accidentally copied over local status, remote archive_root excludes it
            (root / "data/runtime/feed-daemon-status.json").write_text(json.dumps({
                "pid": 4242,
                "state": "collecting",
                "archive_root": "/home/vmuser/ai-daytrader/data/archive",
                "live_execution_enabled": False,
            }))
            with mock.patch("daytrader.cockpit.service.os.kill") as mock_kill:
                stop_res = trigger_emergency_stop(root, reason="cloud_copy_guard_test")
                self.assertEqual(stop_res["signalled_pids"], [])
                self.assertEqual(stop_res["skipped_reason"], "cloud_vm_status_excluded")
                mock_kill.assert_not_called()

    def test_resilient_corrupt_telemetry_and_cloud_capture_audit_visibility(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            _seed_temp_repo(root)

            # Corrupt UTF-8 in local recorder status & oversized PID/timestamps in launch/cloud
            (root / "data/runtime/feed-daemon-status.json").write_bytes(b"\xff\xfe\x00not-utf8")
            (root / "data/runtime/feed-daemon-launch.json").write_text(json.dumps({
                "pid": 10**30,
                "caffeinate_pid": 10**30,
            }))
            # Malformed field types in calibration audit & corrupt UTF-8 dated audit
            (root / "data/research/index-fno-calibration-audit.json").write_text(json.dumps({
                "qualified_for_calibration": False,
                "gate": "not-a-dict",
                "coverage": {"total_chain_snapshots": "bad-int", "valid_option_ticks": None},
            }))
            (root / "data/research/post-session-audits/audit-2026-11-24.json").write_bytes(b"\x80\x81invalid")

            # Valid synced cloud status in audits/ and cloud-only dated audit in audits/
            (root / "audits").mkdir()
            (root / "audits/cloud-feed-daemon-status.json").write_text(json.dumps({
                "pid": 7777,
                "state": "collecting",
                "heartbeat_ns": 1_795_600_000_000_000_000,
                "snapshots": 45,
                "live_execution_enabled": False,
            }))
            (root / "audits/audit-2026-11-26.json").write_text(json.dumps({
                "trade_date": "2026-11-26",
                "durable_paper_replay": {
                    "session_id": "cloud-fno-vrp-2026-11-26",
                    "events_submitted": 250,
                    "fills_total": 4,
                    "gross_pnl_inr": 1200.0,
                    "slippage_drag_already_in_gross_inr": 100.0,
                    "fees_2026_inr": 80.0,
                    "net_pnl_inr": 1120.0,
                    "flat": True,
                    "reconcile_clean": True,
                    "journal_closed": True,
                },
            }))
            (root / "data/archive/date=2026-11-26").mkdir(parents=True)

            with mock.patch("daytrader.cockpit.service.os.kill") as mock_kill:
                snap = load_cockpit_snapshot(root)
                # Cloud PID 7777 must NEVER be probed locally!
                mock_kill.assert_not_called()

            self.assertTrue(snap["source_health"]["degraded"])
            self.assertIn("recorder_status", snap["source_health"]["degraded_sources"])
            self.assertIn("audit:local:audit-2026-11-24.json", snap["source_health"]["degraded_sources"])
            self.assertEqual(snap["recorder"]["state"], "degraded")
            self.assertTrue(snap["recorder"]["cloud"]["available"])
            self.assertEqual(snap["recorder"]["cloud"]["state"], "collecting")
            self.assertEqual(snap["recorder"]["cloud"]["snapshots"], 45)
            self.assertFalse(snap["recorder"]["cloud"]["local_stop_eligible"])
            self.assertEqual(snap["recorder"]["active_source"], "cloud")
            self.assertIn("2026-11-26", snap["recorder"]["archive_dates"])

            audit_dates = [a["trade_date"] for a in snap["strategies"]["post_session_audits"]]
            self.assertEqual(audit_dates, ["2026-11-26", "2026-11-23"])

            # Oversized local PID and heartbeat_ns JSON must also degrade cleanly without OverflowError
            (root / "data/runtime/feed-daemon-status.json").write_text(json.dumps({
                "pid": 10**30,
                "started_ns": 10**30,
                "heartbeat_ns": 10**30,
                "snapshots": "NaN",
                "state": "collecting",
            }))
            snap2 = load_cockpit_snapshot(root)
            self.assertTrue(snap2["recorder"]["degraded"])
            self.assertIsNone(snap2["recorder"]["pid"])
            self.assertIsNone(snap2["recorder"]["heartbeat_ist"])
            self.assertIn("invalid_pid", snap2["recorder"]["degraded_reasons"])
            self.assertIn("invalid_heartbeat_ns", snap2["recorder"]["degraded_reasons"])

    def test_v5_1dte_overnight_oos_and_live_paper_soak_aggregation_and_corrupt_resilience(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)

            # 1. Missing fno-oos-finalists-v1/results.json MUST NOT mark degraded
            snap_missing = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 2, 10, 0, tzinfo=IST))
            self.assertFalse(snap_missing["source_health"]["degraded"])
            v5_empty = snap_missing["strategies"]["v5_1dte_overnight"]
            self.assertFalse(v5_empty["oos_available"])
            self.assertFalse(v5_empty["qualified_for_live"])
            self.assertEqual(v5_empty["paper_soak"]["cycles_total"], 0)
            self.assertEqual(v5_empty["paper_soak"]["equity_curve"], [])

            # 2. Seed valid 6-year OOS results + 3 chronological v5 weekly paper soak audits
            oos_dir = root / "data" / "research" / "fno-oos-finalists-v1"
            oos_dir.mkdir(parents=True)
            def _split(trades: int, net: float, dd: float, pf: float) -> dict:
                return {
                    "trades": trades,
                    "win_rate_pct": 80.0,
                    "raw_gross_inr": net + 300.0,
                    "gross_pnl_inr": net + 100.0,
                    "slippage_in_gross_inr": 200.0,
                    "fees_2026_inr": 100.0,
                    "net_pnl_inr": net,
                    "max_dd_inr": dd,
                    "profit_factor": pf,
                }
            (oos_dir / "results.json").write_text(
                json.dumps({
                    "wing_variants": {
                        "champ_1p0_250w_sl2": {
                            "2021_2x": _split(29, 9356.84, 9630.8, 1.715),
                            "2022_2024_2x": _split(127, 60279.9, 13911.11, 1.848),
                            "2025_2x": _split(48, 18181.94, 7609.74, 1.604),
                            "2026_2x": _split(20, 6502.17, 14048.8, 1.299),
                        }
                    },
                    "champion_full_2022_2026": {
                        "kotak_1x": _split(192, 92539.54, 22788.88, 1.862),
                        "kotak_2x": _split(192, 84638.72, 23191.55, 1.772),
                        "kotak_3x": _split(192, 76780.08, 23594.21, 1.687),
                    },
                    "margin_check": {
                        "rust_hedged_ic_margin_inr": 78129.82,
                        "fits_book": True,
                        "wing_250_max_loss_gross_inr": 16250,
                        "wing_300_max_loss_gross_inr": 19500,
                    },
                }),
                encoding="utf-8",
            )

            audits_dir = root / "data" / "research" / "post-session-audits"
            soak_cases = [
                ("2026-12-01", "2026-11-30", 8, 2629.25, 16.25, 6.96, 2622.29, True, True),
                ("2026-12-08", "2026-12-07", 8, -1100.00, 20.00, 10.00, -1110.00, True, True),
                ("2026-12-15", "2026-12-14", 8, 1500.00, 15.00, 8.00, 1492.00, True, False),
            ]
            for exit_dt, entry_dt, fills, gross, slip, fees, net, clean, flat in soak_cases:
                (audits_dir / f"audit-{exit_dt}.json").write_text(
                    json.dumps({
                        "trade_date": exit_dt,
                        "durable_paper_replay_v5_1dte_overnight": {
                            "session_id": f"fno-vrp-v5-1dte-overnight-{entry_dt}-to-{exit_dt}",
                            "entry_date": entry_dt,
                            "exit_date": exit_dt,
                            "product_type": "NRML",
                            "fills_total": fills,
                            "gross_pnl_inr": gross,
                            "slippage_drag_already_in_gross_inr": slip,
                            "fees_2026_inr": fees,
                            "net_pnl_inr": net,
                            "reconcile_clean": clean,
                            "flat": flat,
                            "journal_closed": True,
                        },
                    }),
                    encoding="utf-8",
                )

            snap = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 16, 10, 0, tzinfo=IST))
            json.dumps(snap, allow_nan=False)
            self.assertFalse(snap["source_health"]["degraded"])

            v5 = snap["strategies"]["v5_1dte_overnight"]
            self.assertTrue(v5["available"])
            self.assertTrue(v5["oos_available"])
            self.assertFalse(v5["qualified_for_live"])
            self.assertEqual(
                [r["key"] for r in v5["oos_rows"]],
                ["2021_2x", "2022_2024_2x", "2025_2x", "2026_2x"],
            )
            self.assertAlmostEqual(v5["oos_by_period"]["2026_2x"]["net_pnl_inr"], 6502.17)
            self.assertAlmostEqual(v5["champion_full_2022_2026"]["kotak_2x"]["profit_factor"], 1.772)
            self.assertTrue(v5["margin_check"]["fits_book"])

            soak = v5["paper_soak"]
            self.assertEqual(soak["cycles_total"], 3)
            self.assertEqual(soak["total_fills"], 24)
            self.assertAlmostEqual(soak["cumulative_gross_pnl_inr"], 3029.25)
            self.assertAlmostEqual(soak["cumulative_slippage_drag_inr"], 51.25)
            self.assertAlmostEqual(soak["cumulative_fees_2026_inr"], 24.96)
            self.assertAlmostEqual(soak["cumulative_net_pnl_inr"], 3004.29)
            # Peak after cycle 1 = 102622.29; cycle 2 drops by 1110.00 -> max DD = 1110.00
            self.assertAlmostEqual(soak["max_drawdown_inr"], 1110.0)
            self.assertAlmostEqual(soak["win_rate_pct"], 66.67)
            self.assertEqual(soak["clean_count"], 3)
            self.assertEqual(soak["flat_count"], 2)
            self.assertEqual(
                soak["equity_curve"],
                [
                    {"date": "2026-12-01", "equity": 102622.29, "net_pnl_inr": 2622.29},
                    {"date": "2026-12-08", "equity": 101512.29, "net_pnl_inr": -1110.0},
                    {"date": "2026-12-15", "equity": 103004.29, "net_pnl_inr": 1492.0},
                ],
            )

            # 3. Corrupt / NaN in fno-oos-finalists-v1/results.json degrades cleanly without crashing
            (oos_dir / "results.json").write_text('{"wing_variants": {"x": NaN}}', encoding="utf-8")
            snap_bad = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 16, 10, 0, tzinfo=IST))
            json.dumps(snap_bad, allow_nan=False)
            self.assertTrue(snap_bad["source_health"]["degraded"])
            self.assertIn("fno_oos_finalists_v1", snap_bad["source_health"]["degraded_sources"])
            self.assertFalse(snap_bad["strategies"]["v5_1dte_overnight"]["oos_available"])
            # Live paper soak still remains intact even when OOS JSON is corrupt
            self.assertEqual(snap_bad["strategies"]["v5_1dte_overnight"]["paper_soak"]["cycles_total"], 3)

    def test_macro_regime_calm_vs_pre_rbi_mpc_vs_corrupt_calendar_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            (root / "data" / "research" / "india-vix-daily.json").write_text(
                json.dumps({"closes": {"2026-12-01": 15.8, "2026-12-02": 16.1, "2026-12-03": 16.4}}),
                encoding="utf-8",
            )

            # 1. Calm day (2026-12-02): next session 2026-12-03 is clear -> overnight carry ALLOWED
            snap_calm = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 2, 14, 55, tzinfo=IST))
            self.assertFalse(snap_calm["source_health"]["degraded"])
            mr_calm = snap_calm["macro_regime"]
            self.assertEqual(mr_calm["trade_date"], "2026-12-02")
            self.assertEqual(mr_calm["regime"], "NORMAL")
            self.assertTrue(mr_calm["overnight_carry_allowed"])
            self.assertEqual(mr_calm["overnight_carry_risk_multiplier"], 1.0)
            self.assertEqual(mr_calm["overnight_scan_dates"], ["2026-12-03"])
            # Strictly causal prior-day VIX (< 2026-12-02 -> 2026-12-01: 15.8)
            self.assertAlmostEqual(mr_calm["latest_causal_vix"], 15.8)
            self.assertEqual(mr_calm["latest_causal_vix_date"], "2026-12-01")
            self.assertEqual(len(mr_calm["upcoming_events"]), 6)
            self.assertEqual(
                mr_calm["upcoming_events"][0],
                {"date": "2026-12-04", "tag": "RBI_MPC_DECISION", "impact": "high", "days_away": 2},
            )

            # 2. Day before RBI MPC (2026-12-03): tomorrow 2026-12-04 is RBI_MPC_DECISION -> BLOCKED!
            snap_pre = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 3, 14, 55, tzinfo=IST))
            mr_pre = snap_pre["macro_regime"]
            self.assertEqual(mr_pre["regime"], "NORMAL")
            self.assertTrue(mr_pre["vrp_short_vol_allowed"])
            self.assertFalse(mr_pre["overnight_carry_allowed"])
            self.assertEqual(mr_pre["overnight_carry_risk_multiplier"], 0.0)
            self.assertEqual(mr_pre["overnight_scan_dates"], ["2026-12-04"])
            self.assertTrue(
                any("RBI_MPC_DECISION" in str(r.get("tag", "")) for r in mr_pre["overnight_carry_reasons"])
            )

            # 3. Corrupt config/macro_events_calendar.json MUST fail-closed!
            cal_path = root / "config" / "macro_events_calendar.json"
            cal_path.write_text("{corrupt json", encoding="utf-8")
            snap_corrupt = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 2, 14, 55, tzinfo=IST))
            json.dumps(snap_corrupt, allow_nan=False)
            mr_bad = snap_corrupt["macro_regime"]
            self.assertTrue(mr_bad["calendar_corrupt"])
            self.assertEqual(mr_bad["regime"], "EVENT_RISK_BLOCKED")
            self.assertFalse(mr_bad["vrp_short_vol_allowed"])
            self.assertFalse(mr_bad["overnight_carry_allowed"])
            self.assertEqual(mr_bad["risk_multiplier"], 0.0)
            self.assertEqual(mr_bad["overnight_carry_risk_multiplier"], 0.0)
            self.assertIn("macro_events_calendar", snap_corrupt["source_health"]["degraded_sources"])

            # 4. NaN inside config/macro_events_calendar.json MUST ALSO fail-closed & stay strict JSON
            cal_path.write_text('{"2026-12-09": [{"tag": NaN, "impact": "high"}]}', encoding="utf-8")
            snap_nan = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 2, 14, 55, tzinfo=IST))
            json.dumps(snap_nan, allow_nan=False)
            self.assertTrue(snap_nan["macro_regime"]["calendar_corrupt"])
            self.assertFalse(snap_nan["macro_regime"]["overnight_carry_allowed"])
            self.assertEqual(snap_nan["macro_regime"]["regime"], "EVENT_RISK_BLOCKED")


@unittest.skipUnless(
    importlib.util.find_spec("fastapi") and importlib.util.find_spec("httpx"),
    "Optional cockpit FastAPI environment required",
)
class CockpitApiTests(unittest.TestCase):
    def test_fastapi_endpoints_and_emergency_stop_confirmation(self):
        from fastapi.testclient import TestClient
        from daytrader.cockpit.app import create_app

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            app = create_app(repo_root=root)
            client = TestClient(app)
            token_hdr = {"X-Cockpit-Token": app.state.csrf_token}

            r_root = client.get("/")
            self.assertEqual(r_root.status_code, 200)
            self.assertEqual(r_root.headers.get("cache-control"), "no-store")
            self.assertIn("PAPER ONLY", r_root.text)
            self.assertIn("escHtml", r_root.text)

            # Non-loopback Host must be rejected with 403 on EVERY route (including / and /api/overview)
            self.assertEqual(client.get("/", headers={"Host": "evil.example"}).status_code, 403)
            self.assertEqual(client.get("/api/overview", headers={"Host": "evil.example:8765"}).status_code, 403)
            self.assertEqual(client.get("/api/overview", headers={"Host": "127.0.0.1:notaport"}).status_code, 403)
            self.assertEqual(
                client.get("/api/overview", headers={"Host": "127.0.0.1:8765", "Origin": "https://evil.example"}).status_code,
                403,
            )
            self.assertEqual(
                client.get("/api/overview", headers={"Host": "127.0.0.1:8765", "Origin": "http://127.0.0.1:99999"}).status_code,
                403,
            )
            # Valid loopback Host with default-port normalization passes
            self.assertEqual(
                client.get("/api/overview", headers={"Host": "localhost:80", "Origin": "http://localhost"}).status_code,
                200,
            )

            r_health = client.get("/api/health")
            self.assertEqual(r_health.status_code, 200)
            self.assertEqual(r_health.json()["mode"], "paper_only")
            self.assertFalse(r_health.json()["live_execution_enabled"])

            r_over = client.get("/api/overview")
            self.assertEqual(r_over.status_code, 200)
            body = r_over.json()
            self.assertIn("recorder", body)
            self.assertIn("calibration_gates", body)
            self.assertIn("strategies", body)
            self.assertEqual(body["safety"]["sebi_april_2026"]["hard_flatten_ist"], "15:12:00")

            self.assertEqual(client.get("/api/recorder").status_code, 200)
            self.assertEqual(client.get("/api/strategies").status_code, 200)
            self.assertEqual(client.get("/api/safety").status_code, 200)

            # Missing CSRF token, cross-origin, malformed Origin port, or non-ASCII token must fail with 403 (never 500)
            self.assertEqual(client.post("/api/emergency-stop", json={"confirm": True}).status_code, 403)
            self.assertEqual(
                client.post(
                    "/api/emergency-stop",
                    json={"confirm": True},
                    headers={**token_hdr, "Origin": "https://evil.example"},
                ).status_code,
                403,
            )
            self.assertEqual(
                client.post(
                    "/api/emergency-stop",
                    json={"confirm": True},
                    headers={**token_hdr, "Host": "127.0.0.1:8765", "Origin": "http://127.0.0.1:notaport"},
                ).status_code,
                403,
            )
            self.assertEqual(
                client.post(
                    "/api/emergency-stop",
                    json={"confirm": True},
                    headers=[(b"host", b"127.0.0.1:8765"), (b"x-cockpit-token", b"tok\xe9")],
                ).status_code,
                403,
            )

            # Unconfirmed emergency stop must fail with 400
            r_unconf = client.post("/api/emergency-stop", json={"confirm": False}, headers=token_hdr)
            self.assertEqual(r_unconf.status_code, 400)

            # Confirmed emergency stop writes halt flag cleanly
            r_stop = client.post(
                "/api/emergency-stop", json={"confirm": True, "reason": "api_test"}, headers=token_hdr
            )
            self.assertEqual(r_stop.status_code, 200)
            self.assertTrue(r_stop.json()["halted"])
            self.assertFalse(r_stop.json()["broker_touched"])
            self.assertTrue(client.get("/api/health").json()["emergency_halt_active"])

            r_clr = client.post("/api/emergency-halt/clear", headers=token_hdr)
            self.assertEqual(r_clr.status_code, 200)
            self.assertFalse(client.get("/api/health").json()["emergency_halt_active"])

    def test_m1_review_cockpit_recycled_pid_scheme_nan_empty_halt_and_gdrive_audits(self) -> None:
        import os
        from unittest.mock import patch
        from daytrader.cockpit.service import (
            load_cockpit_snapshot,
            trigger_emergency_stop,
            verify_cockpit_request,
        )

        # 1. Origin scheme mismatch (HTTP Host vs HTTPS Origin) MUST be rejected
        err_scheme = verify_cockpit_request(
            req_host="localhost",
            req_port=8765,
            origin="https://localhost:8765",
            req_scheme="http",
        )
        self.assertIsNotNone(err_scheme)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "config").mkdir()
            (root / "config" / "policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False}), encoding="utf-8"
            )
            rt = root / "data" / "runtime"
            rt.mkdir(parents=True)

            # 2. Stopped status with missing started_ns MUST NEVER signal PID
            (rt / "feed-daemon-status.json").write_text(
                json.dumps({"state": "stopped", "pid": 99999}), encoding="utf-8"
            )
            with patch("daytrader.cockpit.service.os.kill") as mock_kill:
                res_stop = trigger_emergency_stop(root, reason="test_stopped_pid")
                mock_kill.assert_not_called()
            self.assertEqual(res_stop["signalled_pids"], [])
            self.assertIn("recorder_not_active", res_stop["skipped_reason"])

            # 3. Active status with MISSING started_ns MUST ALSO refuse signalling AND report running=False
            (rt / "feed-daemon-status.json").write_text(
                json.dumps({"state": "collecting", "pid": os.getpid()}), encoding="utf-8"
            )
            with patch("daytrader.cockpit.service.os.kill") as mock_kill:
                res_no_ts = trigger_emergency_stop(root, reason="test_missing_started_ns")
                mock_kill.assert_not_called()
            self.assertEqual(res_no_ts["signalled_pids"], [])
            self.assertEqual(res_no_ts["skipped_reason"], "missing_or_invalid_started_ns")
            snap_missing_ts = load_cockpit_snapshot(root)
            self.assertFalse(snap_missing_ts["recorder"]["running"])
            self.assertNotEqual(snap_missing_ts["recorder"]["active_source"], "local")

            # 4. Empty `{}` emergency-halt.json MUST fail-closed (emergency_halt_active=True)
            (rt / "emergency-halt.json").write_text("{}", encoding="utf-8")
            snap_empty_halt = load_cockpit_snapshot(root)
            self.assertTrue(snap_empty_halt["safety"]["emergency_halt_active"])

            # 5. Non-finite NaN inside an audit JSON degrades only that source & keeps strict JSON serialization clean
            audits_dir = root / "data" / "research" / "post-session-audits"
            audits_dir.mkdir(parents=True)
            (audits_dir / "audit-2026-11-25.json").write_text(
                '{"trade_date": "2026-11-25", "pnl": NaN}', encoding="utf-8"
            )
            # 6. Configured GDRIVE_ARCHIVE_DIR/audits dated audit IS discovered cleanly
            gdrive_dir = root / "gdrive_mount"
            (gdrive_dir / "audits").mkdir(parents=True)
            (gdrive_dir / "audits" / "audit-2026-11-26.json").write_text(
                json.dumps({"trade_date": "2026-11-26", "reconcile_clean": True}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap = load_cockpit_snapshot(root)
            # Must serialize with allow_nan=False without crashing!
            json.dumps(snap, allow_nan=False)
            self.assertTrue(snap["source_health"]["degraded"])
            self.assertIn("audit:local:audit-2026-11-25.json", snap["source_health"]["degraded_sources"])
            found_dates = [a["trade_date"] for a in snap["strategies"]["post_session_audits"]]
            self.assertEqual(found_dates, ["2026-11-26"])

    def test_cockpit_audit_merge_never_mixes_different_generations_or_fee_profiles(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            local_audits = root / "data" / "research" / "post-session-audits"
            local_audits.mkdir(parents=True, exist_ok=True)
            (local_audits / "audit-2026-11-26.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-26",
                        "generation_id": "gen-local-zerodha",
                        "fee_profile": "zerodha_20",
                        "policy_sha256": "aaa",
                        "durable_paper_replay": {"session_id": "fno-vrp-2026-11-26", "fills_total": 0},
                    }
                ),
                encoding="utf-8",
            )
            gdrive_dir = root / "gdrive_mount"
            (gdrive_dir / "audits").mkdir(parents=True)
            (gdrive_dir / "audits" / "audit-2026-11-26.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-26",
                        "generation_id": "gen-cloud-kotak",
                        "fee_profile": "kotak_api_zero",
                        "policy_sha256": "bbb",
                        "durable_paper_replay_v4_kotak_smart": {
                            "session_id": "fno-vrp-v4-kotak-smart-2026-11-26",
                            "fills_total": 8,
                        },
                    }
                ),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap = load_cockpit_snapshot(root)
            audits = [a for a in snap["strategies"]["post_session_audits"] if a["trade_date"] == "2026-11-26"]
            self.assertEqual(len(audits), 1)
            self.assertEqual(audits[0]["fee_profile"], "zerodha_20")
            self.assertNotIn("durable_paper_replay_v4_kotak_smart", audits[0])

            # Same generation_id & fee_profile but DIFFERENT policy_sha256 must ALSO refuse to merge
            (local_audits / "audit-2026-11-27.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-27",
                        "generation_id": "gen-same",
                        "fee_profile": "kotak_api_zero",
                        "policy_sha256": "pol-aaa",
                        "engine_sha256": "eng-111",
                        "durable_paper_replay": {"session_id": "fno-vrp-2026-11-27", "fills_total": 0},
                    }
                ),
                encoding="utf-8",
            )
            (gdrive_dir / "audits" / "audit-2026-11-27.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-27",
                        "generation_id": "gen-same",
                        "fee_profile": "kotak_api_zero",
                        "policy_sha256": "pol-bbb",
                        "engine_sha256": "eng-111",
                        "durable_paper_replay_v4_kotak_smart": {
                            "session_id": "fno-vrp-v4-kotak-smart-2026-11-27",
                            "fills_total": 8,
                        },
                    }
                ),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap2 = load_cockpit_snapshot(root)
            audits27 = [a for a in snap2["strategies"]["post_session_audits"] if a["trade_date"] == "2026-11-27"]
            self.assertEqual(len(audits27), 1)
            self.assertEqual(audits27[0]["policy_sha256"], "pol-aaa")
            self.assertNotIn("durable_paper_replay_v4_kotak_smart", audits27[0])

            # Missing provenance hashes on BOTH records must NEVER merge
            (local_audits / "audit-2026-11-28.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-28",
                        "durable_paper_replay": {"session_id": "fno-vrp-2026-11-28", "fills_total": 0},
                    }
                ),
                encoding="utf-8",
            )
            (gdrive_dir / "audits" / "audit-2026-11-28.json").write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-28",
                        "durable_paper_replay_v4_kotak_smart": {
                            "session_id": "fno-vrp-v4-kotak-smart-2026-11-28",
                            "fills_total": 8,
                        },
                    }
                ),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap3 = load_cockpit_snapshot(root)
            audits28 = [a for a in snap3["strategies"]["post_session_audits"] if a["trade_date"] == "2026-11-28"]
            self.assertEqual(len(audits28), 1)
            self.assertNotIn("durable_paper_replay_v4_kotak_smart", audits28[0])

    def test_live_paper_missing_valid_cloud_newer_and_corrupt(self) -> None:
        import time as _time
        from fastapi.testclient import TestClient
        from daytrader.cockpit.app import create_app

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            now_ns = _time.time_ns()

            # 1. Missing live-paper-status.json -> idle, non-degraded
            snap_idle = load_cockpit_snapshot(root)
            self.assertFalse(snap_idle["source_health"]["degraded"])
            self.assertEqual(snap_idle["live_paper"]["available"], False)
            self.assertEqual(snap_idle["live_paper"]["state"], "idle")

            # 2. Valid carried NRML status with real live_paper.py Kotak shadow schema + secret-key stripping
            (root / "data" / "runtime" / "live-paper-status.json").write_text(
                json.dumps({
                    "version": 1,
                    "mode": "paper_only",
                    "live_execution_enabled": False,
                    "session_id": "v5-live-2026-12-02",
                    "preset": "v5-1dte-overnight",
                    "state": "carried_overnight",
                    "trade_date": "2026-12-02",
                    "entry_date": "2026-12-02",
                    "expiry_date": "2026-12-03",
                    "pid": 12345,
                    "heartbeat_ns": now_ns - 60 * 10**9,
                    "events_applied": 42000,
                    "orders_total": 4,
                    "fills_total": 4,
                    "open_positions": 4,
                    "carried_overnight_positions": 4,
                    "nrml_carry_verified": True,
                    "closed": False,
                    "carried_legs": [
                        {"instrument_id": "NFO:OPT:NIFTY:2026-12-03:25700:PE", "net_qty": -65},
                        {"instrument_id": "NFO:OPT:NIFTY:2026-12-03:25450:PE", "net_qty": 65},
                    ],
                    "gross_pnl_inr": 450.0,
                    "slippage_drag_already_in_gross_inr": 12.5,
                    "fees_2026_inr": 5.2,
                    "net_pnl_inr": 444.8,
                    "flat": False,
                    "reconcile_clean": True,
                    "last_skip_reason": None,
                    "last_exit_reason": None,
                    "pre_market_regime": {"regime": "NORMAL", "overnight_carry_allowed": True},
                    "kotak_shadow_check": {
                        "ok": True,
                        "read_only": True,
                        "live_execution_enabled": False,
                        "mapped_legs": 4,
                        "missing_legs": [],
                        "available_margin_inr": 105000.5,
                        "estimated_rust_margin_inr": 78129.82,
                        "margin_fits": True,
                        "broker_open_positions": 0,
                        "error": None,
                        "access_token": "SUPER_SECRET_MUST_NOT_LEAK",
                    },
                    "wal_path": "data/runtime/wal-v5-2026-12-02",
                    "stop_reason": None,
                }),
                encoding="utf-8",
            )

            app = create_app(repo_root=root)
            client = TestClient(app)
            ov = client.get("/api/overview").json()
            st = client.get("/api/strategies").json()
            self.assertIn("live_paper", ov)
            self.assertIn("live_paper", st)
            lp = ov["live_paper"]
            self.assertTrue(lp["available"])
            self.assertFalse(lp["degraded"])
            self.assertEqual(lp["source"], "local")
            self.assertEqual(lp["state"], "carried_overnight")
            self.assertFalse(lp["heartbeat_fresh"])
            self.assertTrue(lp["nrml_carry_verified"])
            self.assertFalse(lp["closed"])
            self.assertEqual(lp["carried_overnight_positions"], 4)
            self.assertEqual(len(lp["carried_legs"]), 2)
            self.assertAlmostEqual(lp["net_pnl_inr"], 444.8)
            self.assertTrue(lp["kotak_shadow_check"]["ok"])
            self.assertEqual(lp["kotak_shadow_check"]["mapped_legs"], 4)
            self.assertAlmostEqual(lp["kotak_shadow_check"]["estimated_rust_margin_inr"], 78129.82)
            self.assertTrue(lp["kotak_shadow_check"]["margin_fits"])
            self.assertNotIn("access_token", lp["kotak_shadow_check"])
            self.assertNotIn("SUPER_SECRET_MUST_NOT_LEAK", json.dumps(ov))

            # 3. Newer (non-future) cloud copy in GDRIVE_ARCHIVE_DIR/audits/cloud-live-paper-status.json wins
            gdrive_dir = root / "gdrive_mount"
            (gdrive_dir / "audits").mkdir(parents=True)
            (gdrive_dir / "audits" / "cloud-live-paper-status.json").write_text(
                json.dumps({
                    "state": "flattened_complete",
                    "session_id": "v5-cloud-2026-12-03",
                    "heartbeat_ns": now_ns - 5 * 10**9,
                    "carried_overnight_positions": 0,
                    "carried_legs": [],
                    "nrml_carry_verified": False,
                    "closed": True,
                    "flat": True,
                    "reconcile_clean": True,
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap_cloud = load_cockpit_snapshot(root)
            self.assertEqual(snap_cloud["live_paper"]["source"], "gdrive")
            self.assertEqual(snap_cloud["live_paper"]["state"], "flattened_complete")
            self.assertTrue(snap_cloud["live_paper"]["flat"])
            self.assertTrue(snap_cloud["live_paper"]["closed"])

            # 4. Spoofed future heartbeat_ns in cloud copy MUST NOT beat valid local status!
            (gdrive_dir / "audits" / "cloud-live-paper-status.json").write_text(
                json.dumps({
                    "state": "running",
                    "session_id": "spoofed-future-cloud",
                    "heartbeat_ns": now_ns + 3600 * 10**9,
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GDRIVE_ARCHIVE_DIR": str(gdrive_dir)}):
                snap_spoof = load_cockpit_snapshot(root)
            self.assertEqual(snap_spoof["live_paper"]["source"], "local")
            self.assertEqual(snap_spoof["live_paper"]["session_id"], "v5-live-2026-12-02")

            # 5. Corrupt live-paper-status.json -> degraded cleanly
            (root / "data" / "runtime" / "live-paper-status.json").write_text("{bad json", encoding="utf-8")
            snap_corrupt = load_cockpit_snapshot(root)
            self.assertTrue(snap_corrupt["source_health"]["degraded"])
            self.assertIn("live_paper_status", snap_corrupt["source_health"]["degraded_sources"])
            self.assertFalse(snap_corrupt["live_paper"]["available"])
            self.assertEqual(snap_corrupt["live_paper"]["state"], "degraded")

    def test_live_paper_adversarial_future_hb_string_bools_none_qty_wal_traversal_and_invalid_vix_date(self) -> None:
        import time as _time

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            now_ns = _time.time_ns()

            # Adversarial status: future heartbeat, string "false" booleans, net_qty=None, wal_path traversal, halted state
            (root / "data" / "runtime" / "live-paper-status.json").write_text(
                json.dumps({
                    "state": "halted",
                    "heartbeat_ns": now_ns + 600 * 10**9,
                    "flat": "false",
                    "reconcile_clean": "false",
                    "nrml_carry_verified": "true",
                    "closed": "false",
                    "live_execution_enabled": "false",
                    "carried_legs": [{"instrument_id": "NFO:OPT:NIFTY:2026-12-08:25700:PE", "net_qty": None}],
                    "wal_path": "../../etc/passwd",
                    "kotak_shadow_check": {"ok": False, "error": "auth_failed", "mapped_legs": 0},
                }),
                encoding="utf-8",
            )
            # Invalid calendar date "2025-99-99" in india-vix-daily.json must be ignored cleanly
            (root / "data" / "research" / "india-vix-daily.json").write_text(
                json.dumps({"closes": {"2025-99-99": 99.9, "2026-12-01": 15.25}}),
                encoding="utf-8",
            )

            snap = load_cockpit_snapshot(root, now_ist=datetime(2026, 12, 2, 10, 0, tzinfo=IST))
            json.dumps(snap, allow_nan=False)
            lp = snap["live_paper"]
            self.assertTrue(lp["degraded"])
            self.assertFalse(lp["heartbeat_fresh"])
            self.assertIsNone(lp["heartbeat_age_sec"])
            self.assertIn("future_heartbeat_ns", lp["degraded_reasons"])
            self.assertIn("malformed_bool_fields", lp["degraded_reasons"])
            self.assertIn("invalid_carried_leg_item", lp["degraded_reasons"])
            self.assertIn("wal_path_outside_repo", lp["degraded_reasons"])
            # Fail-closed booleans
            self.assertFalse(lp["flat"])
            self.assertFalse(lp["reconcile_clean"])
            self.assertFalse(lp["nrml_carry_verified"])
            self.assertFalse(lp["closed"])
            self.assertEqual(lp["carried_legs"], [])
            self.assertIsNone(lp["wal_path"])
            self.assertFalse(lp["kotak_shadow_check"]["ok"])
            self.assertEqual(lp["kotak_shadow_check"]["error"], "auth_failed")

            # Valid calendar date 2026-12-01 wins; "2025-99-99" rejected
            self.assertEqual(snap["macro_regime"]["latest_causal_vix_date"], "2026-12-01")
            self.assertAlmostEqual(snap["macro_regime"]["latest_causal_vix"], 15.25)

    def test_calibrated_spreads_execution_realism_and_html_xss_safety(self) -> None:
        from fastapi.testclient import TestClient
        from daytrader.cockpit.app import create_app

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)

            # Enrich F&O + Equity calibration audits + Track A execution realism
            (root / "data" / "research" / "index-fno-calibration-audit.json").write_text(
                json.dumps({
                    "qualified_for_calibration": True,
                    "qualification": "Calibrated from >=5 full live option-chain sessions.",
                    "gate": {"observed_qualifying_sessions": 5, "min_qualifying_sessions": 5},
                    "coverage": {"total_chain_snapshots": 2081, "valid_option_ticks": 8133205},
                    "reference_1lot_defined_risk_condor": {
                        "book_capital_inr": 100000.0,
                        "estimated_2026_rt_fees_inr": 23.19,
                        "estimated_expiry_hedged_margin_inr": 78129.82,
                        "fee_profile": "kotak_api_zero",
                        "fits_index_fno_book": True,
                        "lot_size": 65,
                    },
                    "spread_by_moneyness": [
                        {
                            "bucket": "ATM_0_75",
                            "median_spread_inr": 0.35,
                            "p90_spread_inr": 0.5,
                            "median_half_spread_bps": 11.82,
                            "median_bid_qty": 455,
                            "median_ask_qty": 455,
                            "quotes": 11409,
                        },
                        {
                            "bucket": "WING_250_400",
                            "median_spread_inr": 0.35,
                            "p90_spread_inr": 1.15,
                            "median_half_spread_bps": 13.67,
                            "median_bid_qty": 455,
                            "median_ask_qty": 455,
                            "quotes": 30316,
                        },
                    ],
                }),
                encoding="utf-8",
            )
            (root / "data" / "research" / "friction-audit.json").write_text(
                json.dumps({
                    "measurement_ready": True,
                    "ready_instruments": 2,
                    "asof": "2026-12-02",
                    "requirements": {"min_instruments": 5, "min_sessions": 5},
                    "instruments": [
                        {
                            "instrument_id": "NSE:EQ:RELIANCE",
                            "measurement_ready": True,
                            "qualifying_sessions": 5,
                            "quoted_spread": {"p50_half_spread_bps": 0.37, "p90_half_spread_bps": 1.45},
                        },
                        {
                            "instrument_id": "NSE:EQ:INFY",
                            "measurement_ready": True,
                            "qualifying_sessions": 5,
                            "quoted_spread": {"p50_half_spread_bps": 0.44, "p90_half_spread_bps": 1.70},
                        },
                    ],
                }),
                encoding="utf-8",
            )
            track_a_dir = root / "data" / "research" / "track-a-execution-realism-v1"
            track_a_dir.mkdir(parents=True)
            (track_a_dir / "results.json").write_text(
                json.dumps({
                    "asof": "2026-12-02",
                    "qualifying_dates": ["2026-11-27", "2026-12-02"],
                    "ws_vs_rest_timestamp_audit": {
                        "verdict": "PASS_ZERO_ORDERING_OR_LOOKAHEAD_BUGS",
                        "per_day": [
                            {"day": "2026-11-27", "raw_skew_recv_minus_ws_ms": {"p50": 2.8}},
                            {"day": "2026-12-02", "raw_skew_recv_minus_ws_ms": {"p50": 3.2}},
                        ],
                    },
                    "l2_execution_realism": {
                        "opening_quote_sync": {
                            "2026-11-27": {"first_exec_p50_sec": 2.619},
                            "2026-12-02": {"first_exec_p50_sec": 2.994},
                        },
                        "l5_depth_sweep": {
                            "entry_1458_1508": {
                                "buy_1lot": {"extra_beyond_l1_p90_inr": 0.0, "insufficient_l5_cnt": 0},
                                "sell_1lot": {"extra_beyond_l1_p90_inr": 0.0, "insufficient_l5_cnt": 0},
                            },
                            "open_0915_0916": {
                                "buy_1lot": {"extra_beyond_l1_p90_inr": 0.0, "insufficient_l5_cnt": 0},
                                "sell_1lot": {"extra_beyond_l1_p90_inr": 0.0, "insufficient_l5_cnt": 0},
                            },
                        },
                        "smart_pricing_1500_1dte_2026_11_30": {"step0_fill_pct": 95.8},
                    },
                }),
                encoding="utf-8",
            )

            # Inject malicious XSS payloads in live-paper-status.json and macro_events_calendar.json
            xss_tag = '<img src=x onerror="alert(1)"><script>alert(2)</script>'
            (root / "data" / "runtime" / "live-paper-status.json").write_text(
                json.dumps({
                    "state": xss_tag,
                    "session_id": xss_tag,
                    "carried_legs": [{"instrument_id": xss_tag, "net_qty": -65}],
                }),
                encoding="utf-8",
            )
            (root / "config" / "macro_events_calendar.json").write_text(
                json.dumps({"2026-12-09": [{"tag": xss_tag, "impact": "medium"}]}),
                encoding="utf-8",
            )

            app = create_app(repo_root=root)
            client = TestClient(app)

            r_over = client.get("/api/overview")
            self.assertEqual(r_over.status_code, 200)
            body = r_over.json()
            json.dumps(body, allow_nan=False)

            fno_cal = body["calibration_gates"]["index_fno"]
            self.assertEqual(len(fno_cal["spread_by_moneyness"]), 2)
            self.assertEqual(fno_cal["spread_by_moneyness"][0]["bucket"], "ATM_0_75")
            self.assertAlmostEqual(fno_cal["reference_1lot_defined_risk_condor"]["estimated_2026_rt_fees_inr"], 23.19)
            self.assertEqual(fno_cal["reference_condor"], fno_cal["reference_1lot_defined_risk_condor"])

            eq_sum = body["calibration_gates"]["equity_mis"]["instruments_summary"]
            self.assertEqual([x["symbol"] for x in eq_sum], ["RELIANCE", "INFY"])
            self.assertAlmostEqual(eq_sum[0]["median_half_spread_bps"], 0.37)

            er = body["calibration_gates"]["execution_realism"]
            self.assertTrue(er["available"])
            self.assertAlmostEqual(er["ws_clock_skew_p50_ms"], 3.0)
            self.assertEqual(er["open_sync_sec_range"], [2.619, 2.994])
            self.assertEqual(er["l5_1lot_extra_inr"], 0.0)
            self.assertAlmostEqual(er["smart_pricing_1dte_step0_pct"], 95.8)

            # Verify HTML structure, security headers, preserved legacy IDs, collapsed archive, and zero innerHTML usage
            r_html = client.get("/")
            self.assertEqual(r_html.status_code, 200)
            self.assertEqual(r_html.headers.get("x-frame-options"), "DENY")
            self.assertEqual(r_html.headers.get("content-security-policy"), "frame-ancestors 'none'")
            self.assertEqual(r_html.headers.get("cache-control"), "no-store")
            html = r_html.text
            for required_id in (
                'id="v5PrimaryPanel"',
                'id="v5OosTable"',
                'id="v5SoakChart"',
                'id="livePaperLegs"',
                'id="macroRegimePanel"',
                'id="macroEventsTable"',
                'id="overnightCarryPill"',
                'id="calibratedSpreadsPanel"',
                'id="fnoSpreadTable"',
                'id="auditTable"',
                '<details class="panel archive-drawer" id="legacyArchive">',
                'id="v2Table"',
                'id="v2Charts"',
                'id="v1Table"',
                'id="c15Table"',
                "PAPER SOAK — NOT LIVE PROMOTED",
            ):
                self.assertIn(required_id, html)
            # Zero innerHTML assignments in the entire cockpit page -> DOM APIs (textContent/createElement) only!
            self.assertNotIn("innerHTML", html)
            # Malicious untrusted payloads are never server-interpolated into / HTML
            self.assertNotIn(xss_tag, html)

            # Verify executive Capital & Profit hero strip + capital_summary telemetry
            for hero_id in ('id="capitalHero"', 'id="capTotalVal"', 'id="capProfitVal"', 'id="capMarginVal"'):
                self.assertIn(hero_id, html)
            cap = body["capital_summary"]
            self.assertEqual(cap["active_book_capital_inr"], 100000.0)
            self.assertEqual(cap["equity_reserve_capital_inr"], 25000.0)
            self.assertEqual(cap["total_paper_capital_inr"], 125000.0)
            self.assertAlmostEqual(cap["est_1lot_margin_inr"], 78129.82)
            self.assertAlmostEqual(cap["est_1lot_margin_utilization_pct"], 78.1)
            self.assertEqual(cap["deployed_margin_inr"], 0.0)
            self.assertIsNone(cap["live_broker_funded_inr"])
            self.assertFalse(cap["live_broker_balance_reported"])
            self.assertFalse(cap["live_broker_check_failed"])
            self.assertFalse(cap["live_execution_enabled"])

    def test_capital_summary_tracks_soak_profit_roi_and_active_margin_deployment(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _seed_temp_repo(root)
            (root / "data" / "research" / "index-fno-calibration-audit.json").write_text(
                json.dumps({
                    "qualified_for_calibration": True,
                    "gate": {"observed_qualifying_sessions": 5, "min_qualifying_sessions": 5},
                    "coverage": {"total_chain_snapshots": 1800, "valid_option_ticks": 5000000},
                    "reference_1lot_defined_risk_condor": {
                        "estimated_expiry_hedged_margin_inr": 78500.0,
                        "estimated_2026_rt_fees_inr": 23.19,
                        "fee_profile": "kotak_api_zero",
                        "fits_index_fno_book": True,
                        "lot_size": 65,
                    },
                }),
                encoding="utf-8",
            )
            (root / "data" / "research" / "post-session-audits" / "audit-2026-12-01.json").write_text(
                json.dumps({
                    "trade_date": "2026-12-01",
                    "durable_paper_replay_v5_1dte_overnight": {
                        "session_id": "v5-soak-1",
                        "entry_date": "2026-11-30",
                        "exit_date": "2026-12-01",
                        "fills_total": 8,
                        "gross_pnl_inr": 2629.25,
                        "slippage_drag_already_in_gross_inr": 16.25,
                        "fees_2026_inr": 6.96,
                        "net_pnl_inr": 2622.29,
                        "reconcile_clean": True,
                        "flat": True,
                        "journal_closed": True,
                    },
                }),
                encoding="utf-8",
            )
            (root / "data" / "runtime" / "live-paper-status.json").write_text(
                json.dumps({
                    "state": "stopped",
                    "closed": False,
                    "flat": False,
                    "open_positions": 4,
                    "carried_overnight_positions": 4,
                    "net_pnl_inr": 420.5,
                    "kotak_shadow_check": {"ok": True, "available_margin_inr": 0.0},
                }),
                encoding="utf-8",
            )
            snap = load_cockpit_snapshot(root)
            json.dumps(snap, allow_nan=False)
            cap = snap["capital_summary"]
            self.assertEqual(cap["active_book_capital_inr"], 100000.0)
            self.assertEqual(cap["total_paper_capital_inr"], 125000.0)
            self.assertAlmostEqual(cap["soak_net_pnl_inr"], 2622.29)
            self.assertAlmostEqual(cap["soak_roi_pct"], 2.62)
            self.assertAlmostEqual(cap["current_fno_equity_inr"], 102622.29)
            self.assertAlmostEqual(cap["current_total_paper_equity_inr"], 127622.29)
            self.assertEqual(cap["deployed_margin_inr"], 78500.0)
            self.assertAlmostEqual(cap["deployed_margin_utilization_pct"], 78.5)
            self.assertAlmostEqual(cap["free_fno_buffer_inr"], 24122.29)
            # Interrupted mid-session open exposure keeps live_session_active=True
            self.assertTrue(cap["live_session_active"])
            self.assertAlmostEqual(cap["live_session_net_pnl_inr"], 420.5)
            self.assertTrue(cap["live_broker_balance_reported"])
            self.assertFalse(cap["live_broker_check_failed"])
            self.assertEqual(cap["live_broker_funded_inr"], 0.0)

            # Closed/flat status with historical carried_overnight_positions=4 & failed Kotak check
            (root / "data" / "runtime" / "live-paper-status.json").write_text(
                json.dumps({
                    "state": "stopped",
                    "closed": True,
                    "flat": True,
                    "open_positions": 0,
                    "carried_overnight_positions": 4,
                    "net_pnl_inr": 0.0,
                    "kotak_shadow_check": {"ok": False, "error": "auth_failed"},
                }),
                encoding="utf-8",
            )
            snap2 = load_cockpit_snapshot(root)
            cap2 = snap2["capital_summary"]
            self.assertEqual(cap2["active_legs_count"], 0)
            self.assertEqual(cap2["deployed_margin_inr"], 0.0)
            self.assertFalse(cap2["live_session_active"])
            self.assertIsNone(cap2["live_broker_funded_inr"])
            self.assertFalse(cap2["live_broker_balance_reported"])
            self.assertTrue(cap2["live_broker_check_failed"])


if __name__ == "__main__":
    unittest.main()
