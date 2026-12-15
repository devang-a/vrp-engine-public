"""Unit tests for multi-year NSE F&O Bhavcopy v2 downloader, schema validation, and spread haircuts."""
from __future__ import annotations

import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from unittest import mock

from daytrader.engine_cli import EngineCliNotFoundError, eval_vrp_study_batch, resolve_engine_cli
from daytrader.research.fno_bhavcopy_v2 import (
    CondorGridConfig,
    build_predeclared_grid,
    evaluate_config_on_sessions,
    load_parsed_chains,
    parse_bhavcopy_zip,
    sync_bhavcopy_history,
)
from daytrader.research.fno_vrp_study import SessionMetric, validate_real_bhavcopy_condors


def _make_zip(path: Path, csv_name: str, csv_text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(csv_name, csv_text)


class FnoBhavcopyV2Tests(unittest.TestCase):
    def test_predeclared_grid_size_and_offset_rounding(self):
        grid = build_predeclared_grid()
        self.assertEqual(len(grid), 48)
        self.assertEqual(len({c.config_id for c in grid}), 48)
        self.assertTrue(all(c.max_open_gap_pct == 0.50 for c in grid))
        # Verify Rust pct-mode offset rounding via batched eval_vrp_study_batch (1.0% of 24800->250, 17800->200)
        cli = resolve_engine_cli()
        spread_cal = {
            "ATM_0_75": {"median_spread_inr": 0.175, "median_half_spread_bps": 12.15},
            "NEAR_OTM_100_200": {"median_spread_inr": 0.175, "median_half_spread_bps": 14.67},
            "WING_250_400": {"median_spread_inr": 0.35, "median_half_spread_bps": 20.47},
            "FAR_WING_450_PLUS": {"median_spread_inr": 0.075, "median_half_spread_bps": 35.72},
        }
        reqs = [
            {
                "trade_date": "2026-07-28",
                "nearest_expiry": "2026-07-28",
                "open_spot": 24800.0,
                "close_spot": 24800.0,
                "entry_vix": 14.0,
                "offset_mode": "pct",
                "offset_value": 1.0,
                "wing_width": 200.0,
                "max_vix": 22.0,
                "max_open_gap_pct": 0.50,
                "dte_bucket": "all",
                "min_open_credit": 5.0,
                "spread_cal": spread_cal,
                "spread_multipliers": [0.0],
                "chain": [
                    {"strike": 25050.0, "right": "CE", "open": 30.0, "high": 40.0, "low": 5.0, "close": 10.0},
                    {"strike": 25250.0, "right": "CE", "open": 10.0, "high": 15.0, "low": 2.0, "close": 2.0},
                    {"strike": 24550.0, "right": "PE", "open": 28.0, "high": 35.0, "low": 4.0, "close": 8.0},
                    {"strike": 24350.0, "right": "PE", "open": 8.0, "high": 12.0, "low": 1.0, "close": 1.0},
                ],
            },
            {
                "trade_date": "2022-01-06",
                "nearest_expiry": "2022-01-06",
                "open_spot": 17800.0,
                "close_spot": 17800.0,
                "entry_vix": 14.0,
                "offset_mode": "pct",
                "offset_value": 1.0,
                "wing_width": 200.0,
                "max_vix": 22.0,
                "max_open_gap_pct": 0.50,
                "dte_bucket": "all",
                "min_open_credit": 5.0,
                "spread_cal": spread_cal,
                "spread_multipliers": [0.0],
                "chain": [
                    {"strike": 18000.0, "right": "CE", "open": 30.0, "high": 40.0, "low": 5.0, "close": 10.0},
                    {"strike": 18200.0, "right": "CE", "open": 10.0, "high": 15.0, "low": 2.0, "close": 2.0},
                    {"strike": 17600.0, "right": "PE", "open": 28.0, "high": 35.0, "low": 4.0, "close": 8.0},
                    {"strike": 17400.0, "right": "PE", "open": 8.0, "high": 12.0, "low": 1.0, "close": 1.0},
                ],
            },
        ]
        res = eval_vrp_study_batch(reqs, engine_path=cli)
        self.assertEqual(res[0]["strikes"]["sce"] - 24800.0, 250.0)
        self.assertEqual(res[1]["strikes"]["sce"] - 17800.0, 200.0)

    def test_udiff_and_legacy_schema_validation_rejects_malformed_ohlc(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            udiff_csv = "\n".join([
                "TradDt,FinInstrmTp,TckrSymb,XpryDt,StrkPric,OptnTp,OpnPric,HghPric,LwPric,ClsPric,SttlmPric,TtlTradgVol,OpnIntrst,NewBrdLotQty",
                "2026-07-28,IDO,NIFTY,2026-07-28,24200.0,CE,20.0,35.0,5.0,10.0,10.0,1000,5000,65",
                # Malformed OHLC: high < low -> must be rejected, not fabricated
                "2026-07-28,IDO,NIFTY,2026-07-28,24400.0,CE,10.0,5.0,12.0,8.0,8.0,500,1000,65",
                # Zero volume -> ignored
                "2026-07-28,IDO,NIFTY,2026-07-28,24600.0,CE,5.0,6.0,4.0,5.0,5.0,0,1000,65",
            ])
            uzip = root / "BhavCopy_NSE_FO_0_0_0_20260728_F_0000.csv.zip"
            _make_zip(uzip, "udiff.csv", udiff_csv)
            fmt, rows, rejected, exp, hist_lot = parse_bhavcopy_zip(uzip, "2026-07-28", "udiff")
            self.assertEqual(fmt, "udiff")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rejected, 1)
            self.assertEqual(exp, "2026-07-28")
            self.assertEqual(hist_lot, 65)

            legacy_csv = "\n".join([
                "INSTRUMENT,SYMBOL,EXPIRY_DT,STRIKE_PR,OPTION_TYP,OPEN,HIGH,LOW,CLOSE,SETTLE_PR,CONTRACTS,OPEN_INT,TIMESTAMP",
                "OPTIDX,NIFTY,06-Jan-2022,17800,CE,40.0,60.0,15.0,20.0,20.0,1200,50000,03-JAN-2022",
                "OPTIDX,NIFTY,06-Jan-2022,17400,PE,35.0,45.0,10.0,12.0,12.0,1500,60000,03-JAN-2022",
            ])
            lzip = root / "fo03JAN2022bhav.csv.zip"
            _make_zip(lzip, "legacy.csv", legacy_csv)
            fmt2, rows2, rej2, exp2, _ = parse_bhavcopy_zip(lzip, "2022-01-03", "legacy")
            self.assertEqual(fmt2, "legacy")
            self.assertEqual(len(rows2), 2)
            self.assertEqual(rej2, 0)
            self.assertEqual(exp2, "2022-01-06")

            # Trade-date mismatch must raise ValueError
            with self.assertRaises(ValueError):
                parse_bhavcopy_zip(lzip, "2022-01-04", "legacy")

    def test_resumable_sync_spread_haircuts_and_intraday_tail_metrics(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = root / "bhavcopy"
            # Build a complete 4-leg condor day at open_spot=24000, ATM=24000, short +/-200, wing +/-200
            udiff_csv = "\n".join([
                "TradDt,FinInstrmTp,TckrSymb,XpryDt,StrkPric,OptnTp,OpnPric,HghPric,LwPric,ClsPric,SttlmPric,TtlTradgVol,OpnIntrst,NewBrdLotQty",
                "2026-07-28,IDO,NIFTY,2026-07-28,24200.0,CE,30.0,120.0,5.0,10.0,10.0,5000,10000,65",
                "2026-07-28,IDO,NIFTY,2026-07-28,24400.0,CE,10.0,40.0,2.0,2.0,2.0,4000,9000,65",
                "2026-07-28,IDO,NIFTY,2026-07-28,23800.0,PE,28.0,45.0,4.0,8.0,8.0,5000,10000,65",
                "2026-07-28,IDO,NIFTY,2026-07-28,23600.0,PE,8.0,15.0,1.0,1.0,1.0,4000,9000,65",
            ])
            _make_zip(cache / "BhavCopy_NSE_FO_0_0_0_20260728_F_0000.csv.zip", "u.csv", udiff_csv)

            s1 = sync_bhavcopy_history(["2026-07-28"], root, offline_only=True)
            self.assertEqual(s1["parsed_from_disk"], 1)
            self.assertEqual(s1["verified_cached_skipped"], 0)
            # Second call must skip via SHA-256 checksum
            s2 = sync_bhavcopy_history(["2026-07-28"], root, offline_only=True)
            self.assertEqual(s2["verified_cached_skipped"], 1)
            self.assertEqual(s2["parsed_from_disk"], 0)

            meta, chains = load_parsed_chains(root / "bhavcopy_manifest.sqlite")
            spread_cal = {
                "ATM_0_75": {"median_spread_inr": 0.175, "p90_spread_inr": 0.2, "median_half_spread_bps": 12.15, "quotes": 12},
                "NEAR_OTM_100_200": {"median_spread_inr": 0.175, "p90_spread_inr": 0.5, "median_half_spread_bps": 14.67, "quotes": 20},
                "WING_250_400": {"median_spread_inr": 0.35, "p90_spread_inr": 1.0, "median_half_spread_bps": 20.47, "quotes": 32},
                "FAR_WING_450_PLUS": {"median_spread_inr": 0.075, "p90_spread_inr": 2.4, "median_half_spread_bps": 35.72, "quotes": 20},
            }

            sess = SessionMetric(
                trade_date="2026-07-28", split="validation", weekday="Tue", bar_count=375,
                open_spot=24000.0, spot_0930=24010.0, high_0915_0930=24040.0, low_0915_0930=23980.0,
                high_0930_1505=24250.0, low_0930_1505=23950.0, close_1505=24020.0, close_1530=24010.0,
                prev_close=23980.0, open_gap_pct=0.08, early_range_pct=0.25, early_drift_pct=0.04,
                max_up_0930_1505_pct=1.0, max_dn_0930_1505_pct=0.25, max_abs_exc_pct=1.0, max_abs_exc_pts=240.0,
                close_abs_move_pct=0.04, close_abs_move_pts=10.0, intraday_rv_pct=9.0,
                trailing_rv10_pct=10.0, trailing_rv20_pct=10.5, vix_0930=14.0, vrp_vs_rv20=3.5, vrp_vs_intraday=5.0,
            )
            cfg = CondorGridConfig("test_cfg", "fixed", 200.0, 200.0, 22.0, 0.50, "all")
            cli = resolve_engine_cli()
            # Verify batched execution: 2 sessions -> exactly ONE eval_vrp_study_batch call
            with mock.patch(
                "daytrader.research.fno_bhavcopy_v2.eval_vrp_study_batch",
                wraps=eval_vrp_study_batch,
            ) as spy:
                res = evaluate_config_on_sessions(
                    cfg, [sess, sess], {"2026-07-28": {"causal_entry_vix": 14.0}},
                    meta, chains, spread_cal, collect_session_rows=True, engine_path=cli,
                )
                self.assertEqual(spy.call_count, 1)
                self.assertEqual(len(spy.call_args.args[0]), 2)

            res = evaluate_config_on_sessions(
                cfg, [sess], {"2026-07-28": {"causal_entry_vix": 14.0}},
                meta, chains, spread_cal, collect_session_rows=True, engine_path=cli,
                fee_profile="zerodha_20",
            )
            m0 = res["by_spread_mult"]["0x"]
            m1 = res["by_spread_mult"]["1x"]
            m2 = res["by_spread_mult"]["2x"]
            m3 = res["by_spread_mult"]["3x"]
            # Honest attribution invariant: Gross (fill) = Pre-Spread Gross - Slippage, Net = Gross - Fees
            for m in (m0, m1, m2, m3):
                self.assertAlmostEqual(m["raw_gross_pre_spread_inr"] - m["slippage_drag_in_gross_inr"], m["gross_pnl_inr"], places=1)
                self.assertAlmostEqual(m["gross_pnl_inr"] - m["fees_2026_inr"], m["net_pnl_inr"], places=1)
            self.assertEqual(m0["slippage_drag_in_gross_inr"], 0.0)
            self.assertGreater(m1["slippage_drag_in_gross_inr"], 0.0)
            self.assertGreater(m0["net_pnl_inr"], m1["net_pnl_inr"])
            self.assertGreater(m1["net_pnl_inr"], m2["net_pnl_inr"])
            self.assertGreater(m2["net_pnl_inr"], m3["net_pnl_inr"])
            # Intraday High/Low breach exposed even though close recovered cleanly!
            self.assertEqual(m2["short_strike_breach_rate_pct"], 100.0)
            self.assertEqual(m2["wing_strike_breach_rate_pct"], 0.0)
            self.assertLess(m2["worst_intraday_peak_mtm_inr"], 0.0)

            res_kotak = evaluate_config_on_sessions(
                cfg,
                [sess],
                {"2026-07-28": {"causal_entry_vix": 14.0}},
                meta,
                chains,
                spread_cal,
                collect_session_rows=True,
                engine_path=cli,
                fee_profile="kotak_api_zero",
            )
            mk2 = res_kotak["by_spread_mult"]["2x"]
            self.assertAlmostEqual(mk2["gross_pnl_inr"], m2["gross_pnl_inr"], places=2)
            self.assertLess(mk2["fees_2026_inr"], m2["fees_2026_inr"])
            self.assertAlmostEqual(
                m2["fees_2026_inr"] - mk2["fees_2026_inr"],
                188.80,
                places=1,
            )
            self.assertAlmostEqual(
                mk2["net_pnl_inr"] - m2["net_pnl_inr"],
                m2["fees_2026_inr"] - mk2["fees_2026_inr"],
                places=1,
            )

            # Verify fno_vrp_study.validate_real_bhavcopy_condors uses Rust batch and preserves schema
            v1_res = validate_real_bhavcopy_condors(
                [sess], cache_dir=cache, short_offset_pts=200.0, wing_width_pts=200.0, engine_path=cli
            )
            self.assertEqual(v1_res["sessions_evaluated"], 1)
            row = v1_res["sessions"][0]
            self.assertEqual(row["trade_date"], "2026-07-28")
            self.assertEqual(row["strikes"], {"lpe": 23600.0, "spe": 23800.0, "sce": 24200.0, "lce": 24400.0})
            self.assertGreater(row["fees_2026_inr"], 0.0)
            self.assertIn("b76_open_credit_per_qty", row)
            self.assertIn("pnl_gap_real_minus_b76_inr", row)

            # Default fee_profile=None resolves from config/policy.json (kotak_api_zero)
            res_default = evaluate_config_on_sessions(
                cfg, [sess], {"2026-07-28": {"causal_entry_vix": 14.0}},
                meta, chains, spread_cal, engine_path=cli,
            )
            self.assertAlmostEqual(
                res_default["by_spread_mult"]["2x"]["fees_2026_inr"],
                mk2["fees_2026_inr"],
                places=2,
            )

            # Invalid fee_profile fails closed even when sessions list is empty (zero Rust requests)
            for bad_prof in ("invalid_broker", "", False, 0):
                with self.assertRaises(ValueError):
                    evaluate_config_on_sessions(
                        cfg, [], {}, meta, chains, spread_cal, engine_path=cli,
                        fee_profile=bad_prof,  # type: ignore[arg-type]
                    )

            # Default CLI output directory isolates non-Zerodha runs from preserved fno-vrp-v2 Zerodha study
            from daytrader.research.fno_bhavcopy_v2 import _default_output_dir_for_fee_profile

            self.assertEqual(
                _default_output_dir_for_fee_profile(root, "zerodha_20"),
                root / "data" / "research" / "fno-vrp-v2",
            )
            self.assertEqual(
                _default_output_dir_for_fee_profile(root, "kotak_api_zero"),
                root / "data" / "research" / "fno-vrp-v2-kotak_api_zero",
            )

            # Preserved Zerodha output dir must refuse overwrite by a different fee_profile
            from daytrader.research.fno_bhavcopy_v2 import run_fno_bhavcopy_v2

            fake_repo = root / "fake_repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False, "planned_fee_profile": "kotak_api_zero"}),
                encoding="utf-8",
            )
            preserved_out = fake_repo / "data" / "research" / "fno-vrp-v2"
            preserved_out.mkdir(parents=True)
            (preserved_out / "results.json").write_text(
                json.dumps({"version": "fno-vrp-v2"}), encoding="utf-8"
            )
            with self.assertRaises(ValueError):
                run_fno_bhavcopy_v2(fake_repo, preserved_out, offline_only=True, engine_path=cli)

            # Missing engine_path fails clearly
            with self.assertRaises(EngineCliNotFoundError):
                evaluate_config_on_sessions(
                    cfg, [sess], {"2026-07-28": {"causal_entry_vix": 14.0}},
                    meta, chains, spread_cal, engine_path=root / "missing-cli",
                )


if __name__ == "__main__":
    unittest.main()
