"""End-to-end Python tests for NIFTY VRP Iron Condor pipeline, regime study,
durable Rust SQLite WAL crash-restart replay, and one-command post-session audit.
"""
from __future__ import annotations

import gzip
import io
import json
import tempfile
import unittest
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.domain.greeks import black76_greeks
from daytrader.domain.instruments import OptionRight
from daytrader.research.fno_vrp_study import (
    SessionMetric,
    passes_vrp_filter,
    summarize_split,
    validate_real_bhavcopy_condors,
)
from daytrader.research.forward_paper import (
    default_vrp_condor_config,
    replay_archived_fno_day_through_journal,
)
from daytrader.research.post_session_audit import run_post_session_audit

REPO_ROOT = Path(__file__).resolve().parents[1]
ENGINE = REPO_ROOT / "rust" / "target" / "release" / "daytrader-cli"
POLICY = REPO_ROOT / "config" / "policy.json"


def _write_synthetic_option_day(day_dir: Path, trade_date: str, expiry: str) -> None:
    """Create a complete synthetic calm-decay option tick + chain archive day."""
    day_dir.mkdir(parents=True, exist_ok=True)
    y, m, d = (int(x) for x in trade_date.split("-"))
    t0 = ist_datetime_to_ns(datetime(y, m, d, 9, 30, 0, tzinfo=IST))
    t_exit = ist_datetime_to_ns(datetime(y, m, d, 13, 0, 0, tzinfo=IST))

    ticks_out = []
    chains_out = []
    waves = [
        (t0, 25500.0, 0.25, 0.16),
        (t0 + NS_PER_SEC, 25500.0, 0.25, 0.16),
        (t0 + 2 * NS_PER_SEC, 25500.0, 0.25, 0.16),
        (t_exit, 25500.0, 0.08, 0.095),
        (t_exit + NS_PER_SEC, 25500.0, 0.08, 0.095),
        (t_exit + 2 * NS_PER_SEC, 25500.0, 0.08, 0.095),
    ]
    for ts, spot, tte_days, iv_dec in waves:
        tte = max(tte_days / 365.0, 0.0005)
        strikes_rows = []
        for i in range(-8, 9):
            k = 25500.0 + i * 50.0
            skew = iv_dec + 0.35 * (abs(k - spot) / spot)
            cg = black76_greeks(spot, k, tte, skew, OptionRight.CE, 0.065)
            pg = black76_greeks(spot, k, tte, skew, OptionRight.PE, 0.065)
            cid = f"NFO:OPT:NIFTY:{expiry}:{int(k)}:CE"
            pid = f"NFO:OPT:NIFTY:{expiry}:{int(k)}:PE"
            for iid, g in ((cid, cg), (pid, pg)):
                ltp = round(max(2.0, g.price) * 20) / 20
                half = max(0.15, round(ltp * 0.004 * 20) / 20)
                ticks_out.append(
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": ts,
                            "instrument_id": iid,
                            "ltp": ltp,
                            "bid": round(max(0.05, ltp - half), 2),
                            "ask": round(ltp + half, 2),
                            "bid_qty": 650,
                            "ask_qty": 650,
                            "volume": 100000,
                            "oi": 1500000,
                            "iv": round(skew * 100.0, 2),
                            "delta": round(g.delta, 4),
                        },
                    }
                )
            strikes_rows.append(
                {
                    "strike": k,
                    "call_id": cid,
                    "put_id": pid,
                    "call_ltp": round(max(2.0, cg.price) * 20) / 20,
                    "put_ltp": round(max(2.0, pg.price) * 20) / 20,
                    "call_iv": round(skew * 100.0, 2),
                    "put_iv": round(skew * 100.0, 2),
                    "call_delta": round(cg.delta, 4),
                    "put_delta": round(pg.delta, 4),
                }
            )
        chains_out.append(
            {
                "event_type": "OptionChainSnapshotEvent",
                "payload": {
                    "ts_event_ns": ts,
                    "underlying": "NIFTY",
                    "expiry": expiry,
                    "spot_price": spot,
                    "strikes": strikes_rows,
                },
            }
        )

    with gzip.open(day_dir / "nifty_option_ticks.jsonl.gz", "wt", encoding="utf-8") as fh:
        for row in ticks_out:
            fh.write(json.dumps(row) + "\n")
    with gzip.open(day_dir / "nifty_option_chain.jsonl.gz", "wt", encoding="utf-8") as fh:
        for row in chains_out:
            fh.write(json.dumps(row) + "\n")


class TestFnoVrpPipeline(unittest.TestCase):
    def test_vrp_study_filter_and_bhavcopy_parser(self) -> None:
        m_pass = SessionMetric(
            trade_date="2026-08-10",
            split="validation",
            weekday="Mon",
            bar_count=375,
            open_spot=24600.0,
            spot_0930=24610.0,
            high_0915_0930=24650.0,
            low_0915_0930=24580.0,
            high_0930_1505=24680.0,
            low_0930_1505=24550.0,
            close_1505=24605.0,
            close_1530=24600.0,
            prev_close=24550.0,
            open_gap_pct=0.20,
            early_range_pct=0.28,
            early_drift_pct=0.04,
            max_up_0930_1505_pct=0.28,
            max_dn_0930_1505_pct=0.24,
            max_abs_exc_pct=0.28,
            max_abs_exc_pts=70.0,
            close_abs_move_pct=0.02,
            close_abs_move_pts=5.0,
            intraday_rv_pct=8.5,
            trailing_rv10_pct=9.0,
            trailing_rv20_pct=9.2,
            vix_0930=13.5,
            vrp_vs_rv20=4.3,
            vrp_vs_intraday=5.0,
        )
        m_shock = SessionMetric(**{**m_pass.__dict__, "trade_date": "2026-08-11", "open_gap_pct": 1.85})
        self.assertTrue(passes_vrp_filter(m_pass))
        self.assertFalse(passes_vrp_filter(m_shock))
        summary = summarize_split([m_pass, m_shock])
        self.assertEqual(summary["sessions"], 2)
        self.assertEqual(summary["filtered_sessions"], 1)

        with tempfile.TemporaryDirectory() as td:
            cache_dir = Path(td)
            zpath = cache_dir / "BhavCopy_NSE_FO_0_0_0_20260810_F_0000.csv.zip"
            buf = io.StringIO()
            buf.write(
                "TradDt,FinInstrmTp,TckrSymb,XpryDt,StrkPric,OptnTp,OpnPric,HghPric,LwPric,ClsPric,UndrlygPric,TtlTradgVol,OpnIntrst,NewBrdLotQty\n"
            )
            for k, rt, op, cl in [
                (24800.0, "CE", 45.0, 20.0),
                (25000.0, "CE", 15.0, 6.0),
                (24400.0, "PE", 40.0, 18.0),
                (24200.0, "PE", 12.0, 5.0),
            ]:
                buf.write(
                    f"2026-08-10,IDO,NIFTY,2026-08-11,{k:.2f},{rt},{op},{op+5},{cl},{cl},24600.0,100000,500000,65\n"
                )
            with zipfile.ZipFile(zpath, "w") as zf:
                zf.writestr("BhavCopy_NSE_FO_0_0_0_20260810_F_0000.csv", buf.getvalue())
            res = validate_real_bhavcopy_condors(
                [m_pass], cache_dir, short_offset_pts=200.0, wing_width_pts=200.0, sample_count=1
            )
            self.assertEqual(res["sessions_evaluated"], 1)
            row = res["sessions"][0]
            self.assertAlmostEqual(row["real_open_credit_per_qty"], 58.0, places=2)
            self.assertAlmostEqual(row["real_close_cost_per_qty"], 27.0, places=2)
            self.assertAlmostEqual(row["real_gross_open_to_close_inr"], 31.0 * 65, places=2)
            self.assertGreater(row["fees_2026_inr"], 190.0)

    def test_durable_fno_vrp_journal_crash_restart_and_post_session_audit(self) -> None:
        if not ENGINE.exists():
            self.skipTest("Release daytrader-cli binary not built")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive = root / "archive"
            day_dir = archive / "date=2026-11-25"
            _write_synthetic_option_day(day_dir, "2026-11-25", "2026-11-26")

            cfg = default_vrp_condor_config(
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                india_vix_pct=16.0,
                short_offset_points=100.0,
                wing_width_points=200.0,
            )
            res = replay_archived_fno_day_through_journal(
                engine_path=ENGINE,
                policy_path=POLICY,
                archive_day_dir=day_dir,
                work_dir=root / "wal",
                vrp_config=cfg,
                purpose="synthetic_test",
                simulate_mid_session_restart=True,
            )
            self.assertEqual(res["phase2_idempotent_duplicates"], 1)
            latest = res["verified_latest"]
            self.assertTrue(latest["closed"])
            self.assertTrue(latest["report"]["reconcile_clean"])
            fno = latest["report"]["books"]["index_fno"]
            self.assertEqual(fno["open_positions"], 0)
            self.assertEqual(fno["fills_count"], 8)
            self.assertGreater(fno["net_pnl"], 0.0)

            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())
            audit = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date="2026-11-25",
                output_dir=root / "audits",
                engine_path=ENGINE,
                policy_path=POLICY,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                include_legacy_presets=True,
            )
            self.assertFalse(audit["live_execution_enabled"])
            self.assertFalse(audit["policy_changed"])
            self.assertFalse(audit["fno_calibration_gate"]["qualified_for_calibration"])
            self.assertTrue(audit["durable_paper_replay"]["flat"])
            self.assertTrue(audit["durable_paper_replay"]["reconcile_clean"])
            self.assertEqual(audit["fee_profile"], "kotak_api_zero")
            self.assertIn("durable_paper_replay_v2_0dte", audit)
            self.assertEqual(audit["durable_paper_replay_v2_0dte"]["fills_total"], 0)
            self.assertTrue(audit["durable_paper_replay_v2_0dte"]["flat"])
            self.assertTrue(audit["durable_paper_replay_v2_0dte"]["reconcile_clean"])
            self.assertIn("durable_paper_replay_v4_kotak_smart", audit)
            self.assertTrue(audit["durable_paper_replay_v4_kotak_smart"]["flat"])
            self.assertTrue(audit["durable_paper_replay_v4_kotak_smart"]["reconcile_clean"])
            self.assertTrue(Path(audit["audit_path"]).exists())

            audits_dir = root / "audits"
            for audit_key in (
                "durable_paper_replay",
                "durable_paper_replay_v2_0dte",
                "durable_paper_replay_v3_smart",
                "durable_paper_replay_v4_kotak_smart",
            ):
                wdir = Path(audit[audit_key]["journal_dir"])
                self.assertTrue((wdir / "spec-fno-2026-11-25.json").exists())
                self.assertEqual(list(wdir.glob("journal-fno-*.sqlite*")), [])
                self.assertEqual(list(wdir.glob("journal-fno-*.inputs.jsonl")), [])
            self.assertEqual(list(audits_dir.glob("journal-fno-*.inputs.jsonl")), [])

            audit_keep = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date="2026-11-25",
                output_dir=root / "audits_keep",
                engine_path=ENGINE,
                policy_path=POLICY,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=True,
                offline_batch_size=50,
                include_legacy_presets=True,
            )
            self.assertEqual(
                audit["durable_paper_replay"]["net_pnl_inr"],
                audit_keep["durable_paper_replay"]["net_pnl_inr"],
            )
            self.assertEqual(
                audit["durable_paper_replay"]["fills_total"],
                audit_keep["durable_paper_replay"]["fills_total"],
            )
            self.assertEqual(
                audit["durable_paper_replay"]["verified_seq"],
                audit["durable_paper_replay"]["events_submitted"],
            )
            kept_db = Path(audit_keep["durable_paper_replay"]["journal_dir"]) / "journal-fno-2026-11-25.sqlite"
            self.assertTrue(kept_db.exists())
            kept_size_before = kept_db.stat().st_size

            def _run_concurrent_audit(batch_sz: int) -> dict:
                return run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date="2026-11-25",
                    output_dir=root / "audits_keep",
                    engine_path=ENGINE,
                    policy_path=POLICY,
                    prior_close_spot=25500.0,
                    trailing_rv_pct=9.5,
                    keep_wal=True,
                    offline_batch_size=batch_sz,
                    max_workers=2,
                    include_legacy_presets=True,
                )

            with ThreadPoolExecutor(max_workers=2) as ex:
                f_a = ex.submit(_run_concurrent_audit, 10)
                f_b = ex.submit(_run_concurrent_audit, 25)
                res_a = f_a.result()
                res_b = f_b.result()
            self.assertEqual(
                res_a["durable_paper_replay"]["net_pnl_inr"], res_b["durable_paper_replay"]["net_pnl_inr"]
            )
            self.assertTrue(kept_db.exists())
            self.assertEqual(kept_db.stat().st_size, kept_size_before)

            audit_default_after = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date="2026-11-25",
                output_dir=root / "audits_keep",
                engine_path=ENGINE,
                policy_path=POLICY,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=False,
                offline_batch_size=50,
            )
            # Earlier --keep-wal generation journals remain intact while default rerun publishes its own immutable generation
            self.assertNotEqual(audit_default_after["generation_id"], audit_keep["generation_id"])
            for audit_key in (
                "durable_paper_replay",
                "durable_paper_replay_v2_0dte",
                "durable_paper_replay_v3_smart",
                "durable_paper_replay_v4_kotak_smart",
            ):
                self.assertTrue(
                    (Path(audit_keep[audit_key]["journal_dir"]) / "journal-fno-2026-11-25.sqlite").exists(),
                    f"Default rerun deleted retained journal in {audit_key}",
                )

            with self.assertRaises(ValueError):
                run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date="2026-11-25",
                    output_dir=root / "audits_keep",
                    engine_path=ENGINE,
                    policy_path=POLICY,
                    offline_batch_size=0,
                )
            with self.assertRaises(ValueError):
                run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date="2026-11-25",
                    output_dir=root / "audits_keep",
                    engine_path=ENGINE,
                    policy_path=POLICY,
                    max_workers=0,
                )
            self.assertTrue(kept_db.exists())


if __name__ == "__main__":
    unittest.main()
