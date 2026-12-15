"""Adversarial & parity tests for the thin Python `engine_cli.py` client against Rust `engine-batch`."""
from __future__ import annotations

import math
import stat
import tempfile
import unittest
from pathlib import Path

from daytrader.domain.costs import (
    FeeProfile,
    Side,
    compute_incremental_leg_charges,
    compute_leg_charges,
    estimate_required_margin,
)
from daytrader.domain.greeks import black76_greeks, implied_volatility_black76
from daytrader.domain.instruments import (
    Exchange,
    OptionRight,
    make_equity_mis,
    make_index_future,
    make_index_option,
)
from daytrader.engine_cli import (
    EngineCliNotFoundError,
    EngineCliOperationError,
    EngineCliProtocolError,
    EngineCliTimeoutError,
    build_vrp_presets_batch,
    calc_black76_batch,
    calc_fees_batch,
    calc_incremental_fees_batch,
    calc_indicative_margin_batch,
    calc_iv_batch,
    eval_vrp_study_batch,
    inr_to_scaled,
    resolve_engine_cli,
    run_engine_batch,
)
from daytrader.research.fno_bhavcopy_v2 import CondorGridConfig, evaluate_config_on_sessions
from daytrader.research.fno_vrp_study import SessionMetric
from daytrader.research.forward_paper import (
    default_vrp_condor_config,
    vrp_v2_0dte_condor_config,
    vrp_v3_smart_0dte_condor_config,
    vrp_v4_kotak_smart_all_dte_condor_config,
)


class EngineCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cli = resolve_engine_cli()

    def test_missing_or_bad_binary_raises_clear_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "nonexistent-daytrader-cli"
            with self.assertRaises(EngineCliNotFoundError):
                calc_fees_batch(
                    [{"segment": "EQUITY_MIS", "exchange": "NSE", "side": "BUY", "qty": 1, "price": 100.0}],
                    engine_path=missing,
                )

            # Non-executable file must fail cleanly
            not_exec = Path(tmp) / "not-exec"
            not_exec.write_text("hello", encoding="utf-8")
            with self.assertRaises(EngineCliNotFoundError):
                resolve_engine_cli(not_exec)

            # Fake script returning wrong ID triggers protocol error
            bad_id_script = Path(tmp) / "bad-id-cli"
            bad_id_script.write_text(
                '#!/bin/sh\necho \'{"version":1,"id":"wrong-id","ok":true,"result":{}}\'\n',
                encoding="utf-8",
            )
            bad_id_script.chmod(bad_id_script.stat().st_mode | stat.S_IXUSR)
            with self.assertRaises(EngineCliProtocolError):
                run_engine_batch(
                    [{"version": 1, "id": "req-1", "op": "fees", "args": {}}],
                    engine_path=bad_id_script,
                )

            # Slow script triggers timeout error
            slow_script = Path(tmp) / "slow-cli"
            slow_script.write_text("#!/bin/sh\nsleep 2\n", encoding="utf-8")
            slow_script.chmod(slow_script.stat().st_mode | stat.S_IXUSR)
            with self.assertRaises(EngineCliTimeoutError):
                run_engine_batch(
                    [{"version": 1, "id": "req-1", "op": "fees", "args": {}}],
                    engine_path=slow_script,
                    timeout_sec=0.1,
                )

    def test_contract_errors_and_non_finite_rejection(self) -> None:
        # Python client rejects NaN/Inf before spawning Rust (allow_nan=False / finite check)
        with self.assertRaises(ValueError):
            inr_to_scaled(float("nan"))
        with self.assertRaises(ValueError):
            inr_to_scaled(float("inf"))
        with self.assertRaises(ValueError):
            calc_black76_batch(
                [{"forward": float("nan"), "strike": 25500.0, "tte_years": 0.02, "iv": 0.15, "right": "CE"}],
                engine_path=self.cli,
            )
        with self.assertRaises(ValueError):
            run_engine_batch(
                [{"version": 1, "id": "nan-raw", "op": "black76", "args": {"forward": float("inf")}}],
                engine_path=self.cli,
            )

        # Duplicate IDs in batch rejected locally
        with self.assertRaises(ValueError):
            run_engine_batch(
                [
                    {"version": 1, "id": "dup", "op": "black76", "args": {}},
                    {"version": 1, "id": "dup", "op": "black76", "args": {}},
                ],
                engine_path=self.cli,
            )

        # Rust contract errors surface with structured codes
        res = run_engine_batch(
            [
                {"version": 99, "id": "bad-ver", "op": "fees", "args": {}},
                {"version": 1, "id": "bad-op", "op": "nope", "args": {}},
                {"version": 1, "id": "bad-mult", "op": "vrp_presets", "args": {"preset": "v3-smart", "risk_multiplier": 1.5}},
                {"version": 1, "id": "bad-iv", "op": "implied_volatility", "args": {
                    "option_price": -1.0, "forward": 25500.0, "strike": 25500.0, "tte_years": 0.02, "right": "CE"
                }},
            ],
            engine_path=self.cli,
            allow_item_errors=True,
        )
        self.assertEqual(res[0]["error"]["code"], "UNSUPPORTED_VERSION")
        self.assertEqual(res[1]["error"]["code"], "UNKNOWN_OP")
        self.assertEqual(res[2]["error"]["code"], "INVALID_INPUT")
        self.assertEqual(res[3]["error"]["code"], "INVALID_INPUT")

        with self.assertRaises(EngineCliOperationError) as ctx:
            build_vrp_presets_batch(
                [{"preset": "v3-smart", "risk_multiplier": 1.5}],
                engine_path=self.cli,
            )
        self.assertEqual(ctx.exception.code, "INVALID_INPUT")

    def test_parity_with_python_costs_and_margins(self) -> None:
        eq = make_equity_mis("ICICIBANK", "INE090A01021")
        opt = make_index_option("NIFTY", "2026-11-26", 25600.0, OptionRight.CE, 65, 1755)
        fut = make_index_future("NIFTY", "2026-11-26", 65, 1755)

        fee_cases = [
            (eq, Side.BUY, 10, 1600.0, 0.0, FeeProfile.ZERODHA_20),
            (eq, Side.SELL, 100, 1600.0, 0.0, FeeProfile.SHOONYA_5),
            (eq, Side.SELL, 100, 1600.0, 0.0, FeeProfile.KOTAK_API_ZERO),
            (opt, Side.SELL, 65, 100.0, 0.0, FeeProfile.ZERODHA_20),
            (opt, Side.BUY, 65, 100.0, 250.0, FeeProfile.ZERODHA_20),
            (opt, Side.SELL, 65, 100.0, 0.0, FeeProfile.KOTAK_API_ZERO),
            (opt, Side.SELL, 65, 100.0, 0.0, FeeProfile.SHOONYA_5),
            (fut, Side.SELL, 65, 25600.0, 0.0, FeeProfile.ZERODHA_20),
        ]
        rust_fees = calc_fees_batch(
            [
                {
                    "instrument": inst,
                    "side": side,
                    "qty": qty,
                    "price": px,
                    "exercised_intrinsic": ex_in,
                    "fee_profile": prof,
                }
                for inst, side, qty, px, ex_in, prof in fee_cases
            ],
            engine_path=self.cli,
        )
        for (inst, side, qty, px, ex_in, prof), rf in zip(fee_cases, rust_fees):
            pf = compute_leg_charges(inst, side, qty, px, ex_in, prof)
            self.assertAlmostEqual(rf["turnover"], pf.turnover, places=4)
            self.assertAlmostEqual(rf["brokerage"], pf.brokerage, places=4)
            self.assertAlmostEqual(rf["stt"], pf.stt, places=4)
            self.assertAlmostEqual(rf["exchange_txn"], pf.exchange_txn, places=4)
            self.assertAlmostEqual(rf["sebi_fee"], pf.sebi_fee, places=4)
            self.assertAlmostEqual(rf["stamp_duty"], pf.stamp_duty, places=4)
            self.assertAlmostEqual(rf["gst"], pf.gst, places=3)
            self.assertAlmostEqual(rf["total"], pf.total, places=3)

        # Incremental partial fills
        p1_py = compute_incremental_leg_charges(eq, Side.BUY, 40, 1000.0, fee_profile=FeeProfile.ZERODHA_20)
        p2_py = compute_incremental_leg_charges(
            eq,
            Side.BUY,
            60,
            1000.0,
            fee_profile=FeeProfile.ZERODHA_20,
            prior_order_turnover=p1_py.turnover,
            prior_order_brokerage=p1_py.brokerage,
        )
        rust_inc = calc_incremental_fees_batch(
            [
                {
                    "instrument": eq,
                    "side": Side.BUY,
                    "qty": 40,
                    "price": 1000.0,
                    "fee_profile": FeeProfile.ZERODHA_20,
                },
                {
                    "instrument": eq,
                    "side": Side.BUY,
                    "qty": 60,
                    "price": 1000.0,
                    "fee_profile": FeeProfile.ZERODHA_20,
                    "prior_order_turnover_inr": p1_py.turnover,
                    "prior_order_brokerage_inr": p1_py.brokerage,
                },
            ],
            engine_path=self.cli,
        )
        self.assertAlmostEqual(rust_inc[0]["brokerage"], p1_py.brokerage, places=4)
        self.assertAlmostEqual(rust_inc[1]["brokerage"], p2_py.brokerage, places=4)

        # Indicative margin parity
        margin_cases = [
            (eq, Side.BUY, 10, 1600.0, 1600.0, 3.0, False, False),
            (opt, Side.BUY, 65, 100.0, 25600.0, 1.0, True, False),
            (opt, Side.SELL, 65, 100.0, 25600.0, 1.0, True, False),
            (opt, Side.SELL, 65, 100.0, 25600.0, 1.0, True, True),
            (fut, Side.SELL, 65, 25600.0, 25600.0, 1.0, False, False),
        ]
        rust_margins = calc_indicative_margin_batch(
            [
                {
                    "instrument": inst,
                    "side": side,
                    "qty": qty,
                    "price": px,
                    "spot_price": spot,
                    "equity_mis_leverage": lev,
                    "is_expiry_day": exp,
                    "has_protective_hedge": hedge,
                }
                for inst, side, qty, px, spot, lev, exp, hedge in margin_cases
            ],
            engine_path=self.cli,
        )
        for (inst, side, qty, px, spot, lev, exp, hedge), rm in zip(margin_cases, rust_margins):
            pm = estimate_required_margin(inst, side, qty, px, spot, lev, exp, hedge)
            self.assertAlmostEqual(rm, pm, places=2)

    def test_parity_with_python_black76_and_iv(self) -> None:
        cases = [
            (25600.0, 25600.0, 7.0 / 365.0, 0.15, OptionRight.CE, 0.065),
            (25600.0, 25600.0, 7.0 / 365.0, 0.15, OptionRight.PE, 0.065),
            (25650.0, 25400.0, 1.0 / 365.0, 0.22, OptionRight.PE, 0.065),
        ]
        rust_g = calc_black76_batch(
            [
                {"forward": f, "strike": k, "tte_years": t, "iv": iv, "right": r, "rate": rate}
                for f, k, t, iv, r, rate in cases
            ],
            engine_path=self.cli,
        )
        for (f, k, t, iv, r, rate), rg in zip(cases, rust_g):
            pg = black76_greeks(f, k, t, iv, r, rate)
            self.assertAlmostEqual(rg["price"], pg.price, places=2)
            self.assertAlmostEqual(rg["delta"], pg.delta, places=4)
            self.assertAlmostEqual(rg["gamma"], pg.gamma, places=6)
            self.assertAlmostEqual(rg["theta_per_day"], pg.theta_per_day, places=2)
            self.assertAlmostEqual(rg["vega_per_1pct"], pg.vega_per_1pct, places=2)

        iv_inputs = [
            {
                "option_price": rust_g[0]["price"],
                "forward": 25600.0,
                "strike": 25600.0,
                "tte_years": 7.0 / 365.0,
                "right": OptionRight.CE,
                "rate": 0.065,
            },
            # Valid quote above upper bound -> None (no_solution), NOT an exception
            {
                "option_price": 30000.0,
                "forward": 25600.0,
                "strike": 25600.0,
                "tte_years": 7.0 / 365.0,
                "right": OptionRight.CE,
                "rate": 0.065,
            },
        ]
        rust_ivs = calc_iv_batch(iv_inputs, engine_path=self.cli)
        py_iv0 = implied_volatility_black76(
            rust_g[0]["price"], 25600.0, 25600.0, 7.0 / 365.0, OptionRight.CE, 0.065
        )
        self.assertIsNotNone(rust_ivs[0])
        self.assertIsNotNone(py_iv0)
        assert rust_ivs[0] is not None and py_iv0 is not None
        self.assertAlmostEqual(rust_ivs[0], py_iv0, places=4)
        self.assertIsNone(rust_ivs[1])

    def test_parity_with_python_vrp_presets_v1_v2_v3_smart(self) -> None:
        priors = {"prior_close_spot": 25500.0, "trailing_rv_pct": 11.2, "india_vix_pct": 14.5}
        py_v1 = default_vrp_condor_config(**priors)
        py_v2 = vrp_v2_0dte_condor_config(**priors)
        py_v3_open = vrp_v3_smart_0dte_condor_config(**priors)
        py_v3_blocked = vrp_v3_smart_0dte_condor_config(
            **priors,
            pre_market_regime={
                "vrp_short_vol_allowed": False,
                "risk_multiplier": 0.5,
                "reasons": [{"tag": "RBI_MPC_DAY"}],
            },
        )
        py_v4_open = vrp_v4_kotak_smart_all_dte_condor_config(
            **priors,
            pre_market_regime={"vrp_short_vol_allowed": True, "risk_multiplier": 0.75},
        )

        rust_presets = build_vrp_presets_batch(
            [
                {"preset": "v1", **priors},
                {"preset": "v2", **priors},
                {"preset": "v3-smart", **priors},
                {
                    "preset": "v3-smart",
                    **priors,
                    "blocked_by_macro_event": True,
                    "macro_event_reason": "RBI_MPC_DAY",
                    "risk_multiplier": 0.5,
                },
                {
                    "preset": "v4-kotak-smart",
                    **priors,
                    "blocked_by_macro_event": False,
                    "risk_multiplier": 0.75,
                },
            ],
            engine_path=self.cli,
        )

        for py_cfg, rust_cfg in zip([py_v1, py_v2, py_v3_open, py_v3_blocked, py_v4_open], rust_presets):
            for key, expected_val in py_cfg.items():
                self.assertEqual(
                    rust_cfg[key],
                    expected_val,
                    f"Mismatch on field '{key}': rust={rust_cfg[key]!r} vs py={expected_val!r}",
                )

    def test_parity_with_python_daily_bar_vrp_study_evaluator(self) -> None:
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
        chain_py = {
            "2026-07-28": {
                (24200.0, "CE"): {"open": 30.0, "high": 120.0, "low": 5.0, "close": 10.0, "settle": 10.0, "volume": 5000.0, "oi": 10000.0},
                (24400.0, "CE"): {"open": 10.0, "high": 40.0, "low": 2.0, "close": 2.0, "settle": 2.0, "volume": 4000.0, "oi": 9000.0},
                (23800.0, "PE"): {"open": 28.0, "high": 45.0, "low": 4.0, "close": 8.0, "settle": 8.0, "volume": 5000.0, "oi": 10000.0},
                (23600.0, "PE"): {"open": 8.0, "high": 15.0, "low": 1.0, "close": 1.0, "settle": 1.0, "volume": 4000.0, "oi": 9000.0},
            }
        }
        meta_py = {"2026-07-28": {"format": "udiff", "nearest_expiry": "2026-07-28", "historical_lot_size": 65}}
        cfg = CondorGridConfig("test_cfg", "fixed", 200.0, 200.0, 22.0, 0.50, "all")
        py_res = evaluate_config_on_sessions(
            cfg, [sess], {"2026-07-28": {"causal_entry_vix": 14.0}},
            meta_py, chain_py, spread_cal, collect_session_rows=True,
            fee_profile="zerodha_20",
        )

        rust_res = eval_vrp_study_batch(
            [
                {
                    "trade_date": "2026-07-28",
                    "nearest_expiry": "2026-07-28",
                    "open_spot": 24000.0,
                    "close_spot": 24010.0,
                    "day_high": 24250.0,
                    "day_low": 23950.0,
                    "open_gap_pct": 0.08,
                    "entry_vix": 14.0,
                    "offset_mode": "fixed",
                    "offset_value": 200.0,
                    "wing_width": 200.0,
                    "min_vix": 10.0,
                    "max_vix": 22.0,
                    "max_open_gap_pct": 0.50,
                    "dte_bucket": "all",
                    "min_open_credit": 5.0,
                    "chain": [
                        {"strike": 24200.0, "right": "CE", "open": 30.0, "high": 120.0, "low": 5.0, "close": 10.0},
                        {"strike": 24400.0, "right": "CE", "open": 10.0, "high": 40.0, "low": 2.0, "close": 2.0},
                        {"strike": 23800.0, "right": "PE", "open": 28.0, "high": 45.0, "low": 4.0, "close": 8.0},
                        {"strike": 23600.0, "right": "PE", "open": 8.0, "high": 15.0, "low": 1.0, "close": 1.0},
                    ],
                    "spread_cal": {
                        k: {
                            "median_spread_inr": v["median_spread_inr"],
                            "median_half_spread_bps": v["median_half_spread_bps"],
                        }
                        for k, v in spread_cal.items()
                    },
                    "spread_multipliers": [0.0, 1.0, 2.0, 3.0],
                }
            ],
            engine_path=self.cli,
        )[0]

        self.assertEqual(rust_res["status"], "evaluated")
        for sc in rust_res["scenarios"]:
            py_m = py_res["by_spread_mult"][sc["label"]]
            self.assertAlmostEqual(sc["gross_pnl_inr"], py_m["gross_pnl_inr"], places=2)
            self.assertAlmostEqual(sc["slippage_drag_inr"], py_m["slippage_drag_in_gross_inr"], places=2)
            self.assertAlmostEqual(sc["fees_2026_inr"], py_m["fees_2026_inr"], places=2)
            self.assertAlmostEqual(sc["net_pnl_inr"], py_m["net_pnl_inr"], places=2)

    def test_m1_review_adversarial_edge_cases(self) -> None:
        from daytrader.engine_cli import (
            EngineCliOperationError,
            EngineCliProtocolError,
            run_engine_batch,
        )

        # 1. String "false" MUST raise ValueError (never coerce to True & understate margin!)
        with self.assertRaises(ValueError):
            calc_indicative_margin_batch(
                [
                    {
                        "segment": "INDEX_OPTION",
                        "exchange": "NFO",
                        "side": "SELL",
                        "qty": 65,
                        "price": 120.0,
                        "spot_price": 26000.0,
                        "strike": 26000.0,
                        "is_expiry_day": True,
                        "has_protective_hedge": "false",
                    }
                ],
                engine_path=self.cli,
            )
        with self.assertRaises(ValueError):
            build_vrp_presets_batch(
                [{"preset": "v3-smart", "blocked_by_macro_event": "false"}],
                engine_path=self.cli,
            )

        # 2. Extreme IV domain (`strike=1e100, tte=1000, rate=-1`) MUST reject as INVALID_INPUT (not false solved!)
        with self.assertRaises(EngineCliOperationError) as ctx:
            calc_iv_batch(
                [
                    {
                        "option_price": 100.0,
                        "forward": 1.0,
                        "strike": 1e100,
                        "tte_years": 1000.0,
                        "right": "CE",
                        "rate": -1.0,
                    }
                ],
                engine_path=self.cli,
            )
        self.assertEqual(ctx.exception.code, "INVALID_INPUT")

        # 3. Overflowing spread multiplier (`1e308`) MUST reject (never return ok: true with null economics)
        with self.assertRaises(EngineCliOperationError) as ctx2:
            eval_vrp_study_batch(
                [
                    {
                        "trade_date": "2026-07-28",
                        "nearest_expiry": "2026-07-28",
                        "open_spot": 24000.0,
                        "close_spot": 24010.0,
                        "offset_mode": "fixed",
                        "offset_value": 200.0,
                        "wing_width": 200.0,
                        "chain": [
                            {"strike": 24200.0, "right": "CE", "open": 30.0, "high": 40.0, "low": 5.0, "close": 10.0},
                            {"strike": 24400.0, "right": "CE", "open": 10.0, "high": 15.0, "low": 2.0, "close": 2.0},
                            {"strike": 23800.0, "right": "PE", "open": 28.0, "high": 35.0, "low": 4.0, "close": 8.0},
                            {"strike": 23600.0, "right": "PE", "open": 8.0, "high": 12.0, "low": 1.0, "close": 1.0},
                        ],
                        "spread_cal": {
                            "NEAR_OTM_100_200": {"median_spread_inr": 0.2, "median_half_spread_bps": 15.0},
                            "WING_250_400": {"median_spread_inr": 0.35, "median_half_spread_bps": 20.0},
                        },
                        "spread_multipliers": [1e308],
                    }
                ],
                engine_path=self.cli,
            )
        self.assertEqual(ctx2.exception.code, "INVALID_INPUT")

        # 4. Valid request ID containing U+2028 MUST survive JSONL round-trip without line fracture!
        u2028_id = "req\u2028line-sep"
        resps = run_engine_batch(
            [
                {
                    "version": 1,
                    "id": u2028_id,
                    "op": "vrp_presets",
                    "args": {"preset": "v1"},
                }
            ],
            engine_path=self.cli,
        )
        self.assertEqual(resps[0]["id"], u2028_id)
        self.assertTrue(resps[0]["ok"])

        # 5. Raw `1e400` in JSON request args preserves request ID & returns INVALID_INPUT
        import json
        import os
        import subprocess
        raw_proc = subprocess.run(
            [str(self.cli), "engine-batch"],
            input='{"version":1,"id":"huge-float-1","op":"black76","args":{"forward":1e400}}\n',
            capture_output=True,
            text=True,
            check=True,
        )
        raw_resp = json.loads(raw_proc.stdout.strip())
        self.assertEqual(raw_resp["id"], "huge-float-1")
        self.assertFalse(raw_resp["ok"])
        self.assertEqual(raw_resp["error"]["code"], "INVALID_INPUT")

        # 6. Fake CLI returning `version: true` or `NaN` in solved IV MUST raise EngineCliProtocolError
        with tempfile.TemporaryDirectory() as td:
            bad_cli = Path(td) / "bad_cli.py"
            bad_cli.write_text(
                '#!/usr/bin/env python3\nprint(\'{"version":true,"id":"x","ok":true,"result":{}}\')\n',
                encoding="utf-8",
            )
            bad_cli.chmod(0o755)
            with self.assertRaises(EngineCliProtocolError):
                run_engine_batch([{"version": 1, "id": "x", "op": "vrp_presets", "args": {}}], engine_path=bad_cli)

            nan_cli = Path(td) / "nan_cli.py"
            nan_cli.write_text(
                '#!/usr/bin/env python3\nprint(\'{"version":1,"id":"iv-0","ok":true,"result":{"status":"solved","iv":NaN}}\')\n',
                encoding="utf-8",
            )
            nan_cli.chmod(0o755)
            with self.assertRaises(EngineCliProtocolError):
                calc_iv_batch(
                    [{"option_price": 100.0, "forward": 25000.0, "strike": 25000.0, "tte_years": 0.02, "right": "CE"}],
                    engine_path=nan_cli,
                )

            # 7. Version `1.0` (float) or `1e400` (overflowing float -> inf) MUST raise EngineCliProtocolError
            float_ver_cli = Path(td) / "float_ver_cli.py"
            float_ver_cli.write_text(
                '#!/usr/bin/env python3\nprint(\'{"version":1.0,"id":"x","ok":true,"result":{"price":1e400}}\')\n',
                encoding="utf-8",
            )
            float_ver_cli.chmod(0o755)
            with self.assertRaises(EngineCliProtocolError):
                run_engine_batch([{"version": 1, "id": "x", "op": "vrp_presets", "args": {}}], engine_path=float_ver_cli)

            inf_float_cli = Path(td) / "inf_float_cli.py"
            inf_float_cli.write_text(
                '#!/usr/bin/env python3\nprint(\'{"version":1,"id":"x","ok":true,"result":{"price":1e400}}\')\n',
                encoding="utf-8",
            )
            inf_float_cli.chmod(0o755)
            with self.assertRaises(EngineCliProtocolError):
                run_engine_batch([{"version": 1, "id": "x", "op": "vrp_presets", "args": {}}], engine_path=inf_float_cli)

        # 8. Valid OTM 1-DTE quote (C=2.50, F=25000, K=25350, T=1/365) MUST solve cleanly (~14.48%)
        solved = calc_iv_batch(
            [{"option_price": 2.50, "forward": 25000.0, "strike": 25350.0, "tte_years": 1.0 / 365.0, "right": "CE", "rate": 0.065}],
            engine_path=self.cli,
        )[0]
        self.assertIsNotNone(solved)
        assert solved is not None
        self.assertAlmostEqual(solved, 0.144836, places=4)

        # 9. Zero-premium option prior fill (turnover=0, brokerage=20) MUST be accepted by incremental_fees
        inc_after_zero = calc_incremental_fees_batch(
            [
                {
                    "segment": "INDEX_OPTION",
                    "exchange": "NFO",
                    "side": "SELL",
                    "qty": 65,
                    "price": 10.0,
                    "fee_profile": "zerodha_20",
                    "prior_order_turnover_inr": 0.0,
                    "prior_order_brokerage_inr": 20.0,
                }
            ],
            engine_path=self.cli,
        )[0]
        self.assertEqual(inc_after_zero["brokerage"], 0.0)

        # 10. MAX_BATCH_ITEMS enforced BEFORE subprocess launch
        from daytrader.engine_cli import MAX_BATCH_ITEMS
        with self.assertRaises(ValueError):
            run_engine_batch(
                [{"version": 1, "id": f"r-{i}", "op": "vrp_presets", "args": {"preset": "v1"}} for i in range(MAX_BATCH_ITEMS + 1)],
                engine_path=self.cli,
            )

        # 11. Escaped key `"\u0069d"` preserves top-level ID on 1e400; root array `[...]` does NOT echo nested ID
        esc_proc = subprocess.run(
            [str(self.cli), "engine-batch"],
            input='{"version":1,"\\u0069d":"escaped-id-1","op":"black76","args":{"forward":1e400}}\n[{"id":"arr-spoof","x":1e400}]\n',
            capture_output=True,
            text=True,
            check=True,
        )
        esc_lines = [json.loads(l) for l in esc_proc.stdout.strip().split("\n")]
        self.assertEqual(esc_lines[0]["id"], "escaped-id-1")
        self.assertEqual(esc_lines[0]["error"]["code"], "INVALID_INPUT")
        self.assertEqual(esc_lines[1]["id"], "")

        # 12. Malformed entry_start_ist `09:030:0` MUST be rejected by Rust replay-demo policy validator
        with tempfile.TemporaryDirectory() as td:
            repo_root = Path(__file__).resolve().parents[1]
            bad_pol = Path(td) / "bad_policy.json"
            pol_data = json.loads((repo_root / "config" / "policy.json").read_text(encoding="utf-8"))
            pol_data["sebi_and_session"]["entry_start_ist"] = "09:030:0"
            bad_pol.write_text(json.dumps(pol_data), encoding="utf-8")
            env = dict(os.environ, DAYTRADER_POLICY_PATH=str(bad_pol))
            bad_demo = subprocess.run(
                [str(self.cli), "replay-demo"],
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertNotEqual(bad_demo.returncode, 0)
            self.assertIn("entry_start_ist", bad_demo.stderr)

    def test_independent_rust_backed_wrapper_values_and_no_legacy_math(self) -> None:
        import daytrader.domain.greeks as greeks_mod

        # Legacy Python Black-76 helpers must be gone
        self.assertFalse(hasattr(greeks_mod, "synthetic_forward"))
        self.assertFalse(hasattr(greeks_mod, "_black76_raw_price"))
        self.assertFalse(hasattr(greeks_mod, "_norm_cdf"))
        self.assertFalse(hasattr(greeks_mod, "_norm_pdf"))

        # Independent hand-verified 2026 Zerodha Equity MIS SELL charges:
        # 100 * 1000 = 100,000 turnover -> brok=min(20, 30)=20, stt=25, exch=3.07, sebi=0.10, stamp=0,
        # gst=0.18*(20+3.07+0.10)=4.1706 -> total=52.3406
        eq = make_equity_mis("ICICIBANK", "INE090A01021")
        fb = compute_leg_charges(eq, Side.SELL, 100, 1000.0, engine_path=self.cli)
        self.assertAlmostEqual(fb.turnover, 100000.0, places=4)
        self.assertAlmostEqual(fb.brokerage, 20.0, places=4)
        self.assertAlmostEqual(fb.stt, 25.0, places=4)
        self.assertAlmostEqual(fb.exchange_txn, 3.07, places=4)
        self.assertAlmostEqual(fb.sebi_fee, 0.1, places=4)
        self.assertAlmostEqual(fb.stamp_duty, 0.0, places=4)
        self.assertAlmostEqual(fb.gst, 4.1706, places=4)
        self.assertAlmostEqual(fb.total, 52.3406, places=4)

        # Independent option margin: 1-lot (65) short NIFTY option on expiry day with hedge
        # notional = 65 * 25000 = 1,625,000; expiry rate = 0.13; hedged = 0.13 * 0.35 = 0.0455 -> 73,937.50
        opt = make_index_option("NIFTY", "2026-11-26", 25000.0, OptionRight.CE, 65, 1755)
        margin = estimate_required_margin(
            opt, Side.SELL, 65, 70.0, spot_price=25000.0, is_expiry_day=True, has_protective_hedge=True,
            engine_path=self.cli,
        )
        self.assertAlmostEqual(margin, 73937.50, places=2)

        # Black-76 ATM call/put parity (F == K -> C == P) + IV round-trip
        ce = black76_greeks(25000.0, 25000.0, 7.0 / 365.0, 0.15, OptionRight.CE, 0.065, engine_path=self.cli)
        pe = black76_greeks(25000.0, 25000.0, 7.0 / 365.0, 0.15, OptionRight.PE, 0.065, engine_path=self.cli)
        self.assertAlmostEqual(ce.price, pe.price, places=4)
        solved = implied_volatility_black76(
            ce.price, 25000.0, 25000.0, 7.0 / 365.0, OptionRight.CE, 0.065, engine_path=self.cli
        )
        self.assertIsNotNone(solved)
        assert solved is not None
        self.assertAlmostEqual(solved, 0.15, places=4)

    def test_cli_replay_demo_forwards_to_rust_and_record_daemon_help_is_cli_independent(self) -> None:
        import io
        import json
        import os
        import subprocess
        import sys
        from contextlib import redirect_stdout
        from daytrader.cli import REPO_ROOT, cmd_replay_demo

        wal_file = REPO_ROOT / "data" / "wal" / "replay-demo.jsonl"
        existed_before = wal_file.exists()
        if existed_before:
            wal_file.unlink()

        # 1. Direct cmd_replay_demo forwards to Rust and prints canonical report keys without creating legacy WAL
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cmd_replay_demo(engine_path=self.cli)
        self.assertEqual(rc, 0)
        report = json.loads(buf.getvalue())
        for key in ("mode", "events_processed", "wal_seq_count", "reconcile_clean", "books", "orders_total", "fills_total"):
            self.assertIn(key, report)
        self.assertEqual(report["mode"], "paper_only")
        self.assertTrue(report["reconcile_clean"])
        self.assertFalse(wal_file.exists(), "replay-demo must NOT create legacy data/wal/replay-demo.jsonl")

        # 2. Missing daytrader-cli fails clearly on both direct call and CLI invocation
        with tempfile.TemporaryDirectory() as td:
            missing = Path(td) / "missing-daytrader-cli"
            with self.assertRaises(EngineCliNotFoundError):
                cmd_replay_demo(engine_path=missing)

            env_missing = {
                **os.environ,
                "PYTHONPATH": str(REPO_ROOT / "src"),
                "DAYTRADER_ENGINE_CLI": str(missing),
            }
            fail_proc = subprocess.run(
                [sys.executable, "-m", "daytrader.cli", "replay-demo"],
                cwd=str(REPO_ROOT),
                env=env_missing,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(fail_proc.returncode, 0)
            self.assertIn("daytrader-cli", fail_proc.stderr)

            # 3. Broken binary returning malformed JSON triggers EngineCliProtocolError
            bad_cli = Path(td) / "bad-replay-cli"
            bad_cli.write_text("#!/bin/sh\necho 'not-json'\n", encoding="utf-8")
            bad_cli.chmod(0o755)
            with self.assertRaises(EngineCliProtocolError):
                cmd_replay_demo(engine_path=bad_cli)

            # 4. record-daemon --help must work cleanly even when daytrader-cli is absent
            help_proc = subprocess.run(
                [sys.executable, "-m", "daytrader.cli", "record-daemon", "--help"],
                cwd=str(REPO_ROOT),
                env=env_missing,
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertIn("record-daemon", help_proc.stdout)

    def test_zero_legacy_engine_or_orders_imports_in_m2a_modules(self) -> None:
        from daytrader.cli import REPO_ROOT

        m2a_files = [
            "src/daytrader/domain/costs.py",
            "src/daytrader/domain/greeks.py",
            "src/daytrader/research/fno_calibration.py",
            "src/daytrader/research/fno_vrp_study.py",
            "src/daytrader/research/fno_bhavcopy_v2.py",
            "src/daytrader/research/forward_paper.py",
            "src/daytrader/research/post_session_audit.py",
            "src/daytrader/cli.py",
        ]
        forbidden = (
            "daytrader.domain.orders",
            "daytrader.core.kernel",
            "daytrader.core.bus",
            "daytrader.core.cache",
            "daytrader.data.replay",
            "daytrader.strategies",
            "SimClock",
        )
        for rel in m2a_files:
            text = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for needle in forbidden:
                self.assertNotIn(needle, text, f"Forbidden import/reference '{needle}' found in {rel}")


if __name__ == "__main__":
    unittest.main()
