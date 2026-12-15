"""Unit tests for deterministic Pre-Market Macro Regime Gate & `fno-vrp-v3-smart` config contract."""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from daytrader.engine_cli import EngineCliNotFoundError, resolve_engine_cli
from daytrader.research.forward_paper import (
    default_vrp_condor_config,
    vrp_v2_0dte_condor_config,
    vrp_v3_smart_0dte_condor_config,
    vrp_v4_kotak_smart_all_dte_condor_config,
    vrp_v5_1dte_overnight_condor_config,
)
from daytrader.research.pre_market_regime import (
    evaluate_pre_market_regime,
    load_pre_market_regime,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestPreMarketRegimeAndV3Smart(unittest.TestCase):
    def test_normal_day_allows_vrp_with_multiplier_one(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            res = evaluate_pre_market_regime(
                trade_date="2026-11-25",
                repo_root=Path(td),
                overnight_gap_pct=0.20,
                india_vix_pct=14.5,
                write_output=True,
            )
            self.assertEqual(res["regime"], "NORMAL")
            self.assertEqual(res["risk_multiplier"], 1.0)
            self.assertTrue(res["vrp_short_vol_allowed"])
            self.assertFalse(res["policy_changed"])
            self.assertFalse(res["live_execution_enabled"])
            self.assertTrue(Path(res["output_path"]).is_file())

    def test_budget_day_and_high_vix_or_gap_block_short_vol(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            budget = evaluate_pre_market_regime("2026-02-01", root, write_output=False)
            self.assertEqual(budget["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(budget["risk_multiplier"], 0.0)
            self.assertFalse(budget["vrp_short_vol_allowed"])
            self.assertTrue(any(r["tag"] == "INDIA_UNION_BUDGET" for r in budget["reasons"]))

            high_vix = evaluate_pre_market_regime("2026-11-25", root, india_vix_pct=24.5, write_output=False)
            self.assertEqual(high_vix["regime"], "EVENT_RISK_BLOCKED")
            self.assertFalse(high_vix["vrp_short_vol_allowed"])

            big_gap = evaluate_pre_market_regime("2026-11-25", root, overnight_gap_pct=-0.90, write_output=False)
            self.assertEqual(big_gap["regime"], "EVENT_RISK_BLOCKED")
            self.assertFalse(big_gap["vrp_short_vol_allowed"])

            caution = evaluate_pre_market_regime("2026-11-25", root, india_vix_pct=20.5, write_output=False)
            self.assertEqual(caution["regime"], "CAUTION_HALF_RISK")
            self.assertEqual(caution["risk_multiplier"], 0.5)
            self.assertTrue(caution["vrp_short_vol_allowed"])

    def test_monotonic_clamp_prevents_loosening_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            p = root / "data" / "runtime" / "pre_market_regime_2026-11-25.json"
            p.parent.mkdir(parents=True, exist_ok=True)
            # Even if an external file attempts multiplier 2.5, loader strictly clamps to <= 1.0
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-25",
                        "regime": "NORMAL",
                        "risk_multiplier": 2.5,
                        "vrp_short_vol_allowed": True,
                        "live_execution_enabled": True,
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_pre_market_regime(root, "2026-11-25")
            self.assertEqual(loaded["risk_multiplier"], 1.0)
            self.assertFalse(loaded["live_execution_enabled"])
            self.assertFalse(loaded["policy_changed"])

    def test_nan_fails_closed_and_stale_normal_never_overrides_fresh_blocks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            p = root / "data" / "runtime" / "pre_market_regime_2026-11-25.json"
            p.parent.mkdir(parents=True, exist_ok=True)

            # 1. Saved NORMAL cannot override fresh high VIX=25 or large gap=1.0%
            p.write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-11-25",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "reasons": [],
                    }
                ),
                encoding="utf-8",
            )
            fresh_vix = load_pre_market_regime(root, "2026-11-25", india_vix_pct=25.0)
            self.assertEqual(fresh_vix["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(fresh_vix["risk_multiplier"], 0.0)
            self.assertFalse(fresh_vix["vrp_short_vol_allowed"])

            fresh_gap = load_pre_market_regime(root, "2026-11-25", overnight_gap_pct=1.0)
            self.assertEqual(fresh_gap["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(fresh_gap["risk_multiplier"], 0.0)
            self.assertFalse(fresh_gap["vrp_short_vol_allowed"])

            # 2. NaN risk_multiplier in saved file fails closed (0.0, not 1.0!)
            p.write_text(
                '{"trade_date":"2026-11-25","regime":"NORMAL","risk_multiplier":NaN,"vrp_short_vol_allowed":true}',
                encoding="utf-8",
            )
            nan_loaded = load_pre_market_regime(root, "2026-11-25")
            self.assertEqual(nan_loaded["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(nan_loaded["risk_multiplier"], 0.0)
            self.assertFalse(nan_loaded["vrp_short_vol_allowed"])

            # 3. Malformed boolean string ("false") fails closed
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-11-25",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": "false",
                    }
                ),
                encoding="utf-8",
            )
            bad_schema = load_pre_market_regime(root, "2026-11-25")
            self.assertEqual(bad_schema["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(bad_schema["risk_multiplier"], 0.0)
            self.assertFalse(bad_schema["vrp_short_vol_allowed"])

            # 4. NaN VIX / gap inputs in evaluate_pre_market_regime fail closed
            nan_vix = evaluate_pre_market_regime("2026-11-25", root, india_vix_pct=float("nan"), write_output=False)
            self.assertEqual(nan_vix["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(nan_vix["risk_multiplier"], 0.0)
            self.assertFalse(nan_vix["vrp_short_vol_allowed"])

    def test_v3_smart_config_emits_exact_rust_serde_contract(self) -> None:
        cli = resolve_engine_cli()
        # All three VRP presets delegate to Rust and preserve canonical parameters
        v1 = default_vrp_condor_config(
            prior_close_spot=25500.0, trailing_rv_pct=10.0, india_vix_pct=15.0, engine_path=cli
        )
        self.assertEqual(v1["short_offset_points"], 200.0)
        self.assertEqual(v1["wing_width_points"], 200.0)
        self.assertIsNone(v1["max_dte_calendar_days"])
        self.assertFalse(v1["enable_bid_ask_guard"])

        v2 = vrp_v2_0dte_condor_config(
            prior_close_spot=25500.0, trailing_rv_pct=10.0, india_vix_pct=15.0, engine_path=cli
        )
        self.assertEqual(v2["wing_width_points"], 250.0)
        self.assertAlmostEqual(v2["short_offset_pct"], 0.8)
        self.assertEqual(v2["max_dte_calendar_days"], 0)
        self.assertEqual(v2["max_atm_iv_pct"], 22.0)

        blocked_regime = {
            "regime": "EVENT_RISK_BLOCKED",
            "vrp_short_vol_allowed": False,
            "reasons": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
        }
        cfg = vrp_v3_smart_0dte_condor_config(
            prior_close_spot=25500.0,
            trailing_rv_pct=10.0,
            india_vix_pct=15.0,
            pre_market_regime=blocked_regime,
            engine_path=cli,
        )
        self.assertTrue(cfg["enable_bid_ask_guard"])
        self.assertEqual(cfg["stop_loss_confirm_ticks"], 3)
        self.assertAlmostEqual(cfg["trailing_profit_activate_pct"], 0.35)
        self.assertAlmostEqual(cfg["trailing_profit_pullback_pct"], 0.12)
        self.assertTrue(cfg["smart_pricing_enabled"])
        self.assertEqual(cfg["smart_pricing_step_sec"], 5)
        self.assertEqual(cfg["smart_pricing_max_steps"], 2)
        self.assertTrue(cfg["blocked_by_macro_event"])
        self.assertEqual(cfg["macro_event_reason"], "RBI_MPC_DECISION")
        self.assertEqual(cfg["max_dte_calendar_days"], 0)
        self.assertAlmostEqual(cfg["short_offset_pct"], 0.8)

        cfg_v4 = vrp_v4_kotak_smart_all_dte_condor_config(
            prior_close_spot=25500.0,
            trailing_rv_pct=10.0,
            india_vix_pct=15.0,
            pre_market_regime={"vrp_short_vol_allowed": True, "risk_multiplier": 0.75},
            engine_path=cli,
        )
        for field in (
            "short_offset_points",
            "wing_width_points",
            "short_offset_pct",
            "max_atm_iv_pct",
            "max_open_gap_pct",
            "min_net_credit_inr_per_qty",
            "enable_bid_ask_guard",
            "stop_loss_confirm_ticks",
            "profit_target_pct_of_credit",
            "trailing_profit_activate_pct",
            "trailing_profit_pullback_pct",
            "smart_pricing_enabled",
            "smart_pricing_step_sec",
            "smart_pricing_max_steps",
            "wing_fill_timeout_sec",
        ):
            self.assertEqual(cfg_v4[field], cfg[field], msg=f"Mismatch on {field}")
        self.assertIsNone(cfg_v4["max_dte_calendar_days"])
        self.assertFalse(cfg_v4["blocked_by_macro_event"])
        self.assertAlmostEqual(cfg_v4["risk_multiplier"], 0.75)

        # Valid risk reduction (0.5) forwards cleanly, while malformed/NaN multiplier fails closed
        half_cfg = vrp_v3_smart_0dte_condor_config(
            prior_close_spot=25500.0,
            pre_market_regime={"vrp_short_vol_allowed": True, "risk_multiplier": 0.5},
            engine_path=cli,
        )
        self.assertFalse(half_cfg["blocked_by_macro_event"])
        self.assertAlmostEqual(half_cfg["risk_multiplier"], 0.5)

        malformed_cfg = vrp_v3_smart_0dte_condor_config(
            prior_close_spot=25500.0,
            pre_market_regime={"vrp_short_vol_allowed": True, "risk_multiplier": float("nan")},
            engine_path=cli,
        )
        self.assertTrue(malformed_cfg["blocked_by_macro_event"])
        self.assertEqual(malformed_cfg["risk_multiplier"], 0.0)
        self.assertEqual(malformed_cfg["macro_event_reason"], "INVALID_RISK_MULTIPLIER")

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(EngineCliNotFoundError):
                vrp_v3_smart_0dte_condor_config(engine_path=Path(td) / "missing-cli")

    def test_cli_pre_market_regime_no_write(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "daytrader.cli",
                "pre-market-regime",
                "--date",
                "2026-12-04",
                "--no-write",
            ],
            cwd=str(REPO_ROOT),
            env={"PYTHONPATH": str(REPO_ROOT / "src")},
            capture_output=True,
            text=True,
            check=True,
        )
        out = json.loads(proc.stdout)
        self.assertEqual(out["trade_date"], "2026-12-04")
        self.assertEqual(out["regime"], "EVENT_RISK_BLOCKED")
        self.assertFalse(out["vrp_short_vol_allowed"])
        self.assertFalse(out["overnight_carry_allowed"])

        # CLI forward scan from 1-DTE (2026-12-03) -> 0-DTE RBI MPC (2026-12-04):
        # intraday allowed on Dec 3, overnight carry strictly blocked!
        proc_fwd = subprocess.run(
            [
                sys.executable,
                "-m",
                "daytrader.cli",
                "pre-market-regime",
                "--date",
                "2026-12-03",
                "--overnight-target-date",
                "2026-12-04",
                "--no-write",
            ],
            cwd=str(REPO_ROOT),
            env={"PYTHONPATH": str(REPO_ROOT / "src")},
            capture_output=True,
            text=True,
            check=True,
        )
        out_fwd = json.loads(proc_fwd.stdout)
        self.assertEqual(out_fwd["regime"], "NORMAL")
        self.assertTrue(out_fwd["vrp_short_vol_allowed"])
        self.assertFalse(out_fwd["overnight_carry_allowed"])
        self.assertEqual(out_fwd["overnight_carry_risk_multiplier"], 0.0)
        self.assertEqual(out_fwd["overnight_scan_dates"], ["2026-12-04"])
        self.assertTrue(
            any("RBI_MPC_DECISION" in r["tag"] for r in out_fwd["overnight_carry_reasons"])
        )

    def test_forward_overnight_macro_gate_blocks_v5_into_rbi_budget_fomc_without_blocking_intraday(self) -> None:
        cli = resolve_engine_cli()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # 1. Day before RBI MPC (2026-12-03 -> 2026-12-04): intraday NORMAL, overnight BLOCKED
            eve_rbi = evaluate_pre_market_regime("2026-12-03", root, write_output=False)
            self.assertEqual(eve_rbi["regime"], "NORMAL")
            self.assertTrue(eve_rbi["vrp_short_vol_allowed"])
            self.assertEqual(eve_rbi["risk_multiplier"], 1.0)
            self.assertFalse(eve_rbi["overnight_carry_allowed"])
            self.assertEqual(eve_rbi["overnight_carry_risk_multiplier"], 0.0)
            self.assertEqual(eve_rbi["overnight_scan_dates"], ["2026-12-04"])
            self.assertTrue(
                any(
                    r["tag"] == "OVERNIGHT_NEXT_SESSION_EVENT(2026-12-04):RBI_MPC_DECISION"
                    for r in eve_rbi["overnight_carry_reasons"]
                )
            )

            # v5-1dte-overnight MUST be blocked by overnight_carry_allowed=False,
            # while intraday v3-smart / v4-kotak-smart remain unblocked on 2026-12-03!
            cfg_v5 = vrp_v5_1dte_overnight_condor_config(
                prior_close_spot=25500.0,
                trailing_rv_pct=12.0,
                india_vix_pct=16.0,
                pre_market_regime=eve_rbi,
                engine_path=cli,
            )
            self.assertTrue(cfg_v5["blocked_by_macro_event"])
            self.assertEqual(cfg_v5["risk_multiplier"], 0.0)
            self.assertEqual(
                cfg_v5["macro_event_reason"],
                "OVERNIGHT_NEXT_SESSION_EVENT(2026-12-04):RBI_MPC_DECISION",
            )
            self.assertEqual(cfg_v5["overnight_gap_stop_pct"], 1.5)

            cfg_v3 = vrp_v3_smart_0dte_condor_config(
                prior_close_spot=25500.0,
                pre_market_regime=eve_rbi,
                engine_path=cli,
            )
            self.assertFalse(cfg_v3["blocked_by_macro_event"])
            self.assertEqual(cfg_v3["risk_multiplier"], 1.0)

            # 2. Friday before weekend Union Budget (2026-01-30 -> Sun 2026-02-01) and
            #    Friday before Monday Union Budget (2027-01-29 -> Mon 2027-02-01)
            fri_26 = evaluate_pre_market_regime("2026-01-30", root, write_output=False)
            self.assertTrue(fri_26["vrp_short_vol_allowed"])
            self.assertFalse(fri_26["overnight_carry_allowed"])
            self.assertEqual(fri_26["overnight_scan_dates"], ["2026-01-31", "2026-02-01", "2026-02-02"])
            self.assertTrue(any("INDIA_UNION_BUDGET" in r["tag"] for r in fri_26["overnight_carry_reasons"]))

            fri_27 = evaluate_pre_market_regime("2027-01-29", root, write_output=False)
            self.assertTrue(fri_27["vrp_short_vol_allowed"])
            self.assertFalse(fri_27["overnight_carry_allowed"])
            self.assertEqual(fri_27["overnight_scan_dates"], ["2027-01-30", "2027-01-31", "2027-02-01"])
            self.assertTrue(any("INDIA_UNION_BUDGET" in r["tag"] for r in fri_27["overnight_carry_reasons"]))

            # 3. Eve of US FOMC spillover (2026-12-09 -> 2026-12-10 & 2027-03-17 -> 2027-03-18)
            eve_fomc_26 = evaluate_pre_market_regime("2026-12-09", root, write_output=False)
            self.assertFalse(eve_fomc_26["overnight_carry_allowed"])
            self.assertTrue(any("US_FOMC_SPILLOVER" in r["tag"] for r in eve_fomc_26["overnight_carry_reasons"]))

            eve_fomc_27 = evaluate_pre_market_regime("2027-03-17", root, write_output=False)
            self.assertFalse(eve_fomc_27["overnight_carry_allowed"])
            self.assertTrue(any("US_FOMC_SPILLOVER" in r["tag"] for r in eve_fomc_27["overnight_carry_reasons"]))

            # 4. Multi-day holiday gap explicit overnight_target_date (2026-12-02 -> 2026-12-04)
            multi = evaluate_pre_market_regime(
                "2026-12-02", root, overnight_target_date="2026-12-04", write_output=False
            )
            self.assertEqual(multi["overnight_scan_dates"], ["2026-12-03", "2026-12-04"])
            self.assertFalse(multi["overnight_carry_allowed"])

            with self.assertRaises(ValueError):
                evaluate_pre_market_regime("2026-12-02", root, overnight_target_date="2026-12-02", write_output=False)
            with self.assertRaises(ValueError):
                evaluate_pre_market_regime("2026-12-02", root, overnight_target_date="bad-date", write_output=False)

            # 5. Stale saved NORMAL file on 2026-12-03 cannot override fresh next-session RBI MPC block
            p = root / "data" / "runtime" / "pre_market_regime_2026-12-03.json"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-12-03",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "overnight_carry_allowed": True,
                        "overnight_carry_risk_multiplier": 1.0,
                        "reasons": [],
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_pre_market_regime(root, "2026-12-03")
            self.assertTrue(loaded["vrp_short_vol_allowed"])
            self.assertFalse(loaded["overnight_carry_allowed"])
            self.assertEqual(loaded["overnight_carry_risk_multiplier"], 0.0)

            # 6. Explicit null overnight_carry_allowed in saved JSON fails closed;
            #    zero overnight_carry_risk_multiplier blocks v5 cleanly
            p_null = root / "data" / "runtime" / "pre_market_regime_2026-11-25.json"
            p_null.write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-11-25",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "overnight_carry_allowed": None,
                    }
                ),
                encoding="utf-8",
            )
            null_loaded = load_pre_market_regime(root, "2026-11-25")
            self.assertEqual(null_loaded["regime"], "EVENT_RISK_BLOCKED")
            self.assertFalse(null_loaded["vrp_short_vol_allowed"])
            self.assertFalse(null_loaded["overnight_carry_allowed"])

            zero_ov_cfg = vrp_v5_1dte_overnight_condor_config(
                prior_close_spot=25500.0,
                pre_market_regime={
                    "vrp_short_vol_allowed": True,
                    "risk_multiplier": 1.0,
                    "overnight_carry_risk_multiplier": 0.0,
                },
                engine_path=cli,
            )
            self.assertTrue(zero_ov_cfg["blocked_by_macro_event"])
            self.assertEqual(zero_ov_cfg["risk_multiplier"], 0.0)
            self.assertEqual(zero_ov_cfg["macro_event_reason"], "OVERNIGHT_CARRY_BLOCKED")

            # 7. Saved inputs.overnight_target_date is strictly validated and re-evaluated on load:
            #    (a) malformed target date fails closed
            p_bad_target = root / "data" / "runtime" / "pre_market_regime_2026-12-02.json"
            p_bad_target.write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-12-02",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "inputs": {"overnight_target_date": "bad-date"},
                    }
                ),
                encoding="utf-8",
            )
            bad_tgt_loaded = load_pre_market_regime(root, "2026-12-02")
            self.assertEqual(bad_tgt_loaded["regime"], "EVENT_RISK_BLOCKED")
            self.assertFalse(bad_tgt_loaded["overnight_carry_allowed"])

            #    (b) saved multi-day target 2026-12-04 (RBI MPC) with stale overnight_carry_allowed=True
            #        still blocks overnight carry when loaded with overnight_target_date=None
            p_bad_target.write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-12-02",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "overnight_carry_allowed": True,
                        "overnight_carry_risk_multiplier": 1.0,
                        "inputs": {"overnight_target_date": "2026-12-04"},
                    }
                ),
                encoding="utf-8",
            )
            recheck_loaded = load_pre_market_regime(root, "2026-12-02")
            self.assertTrue(recheck_loaded["vrp_short_vol_allowed"])
            self.assertFalse(recheck_loaded["overnight_carry_allowed"])
            self.assertEqual(recheck_loaded["overnight_carry_risk_multiplier"], 0.0)
            self.assertEqual(recheck_loaded["overnight_scan_dates"], ["2026-12-03", "2026-12-04"])


if __name__ == "__main__":
    unittest.main()
