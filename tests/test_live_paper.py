"""Adversarial & integration tests for `live_paper.py` (real-time paper daemon, multi-day NRML WAL persistence, read-only Kotak shadow check)."""
from __future__ import annotations

import fcntl
import gzip
import json
import math
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from unittest import mock

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.data.config import load_policy
from daytrader.domain.greeks import black76_greeks
from daytrader.domain.instruments import OptionRight
from daytrader.execution.kotak_neo import KotakCredentials, KotakNeoClient
from daytrader.execution.live_paper import (
    ACTIVE_CARRY_FILENAME,
    LIVE_PAPER_STATUS_FILENAME,
    ArchiveDayTailer,
    LivePaperError,
    _discover_day_expiry_and_instruments,
    compute_v5_target_legs,
    run_kotak_shadow_check,
    run_live_paper_session,
)


def _write_gz_jsonl(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, separators=(",", ":")) + "\n")


def _build_synthetic_option_day(
    archive_root: Path,
    trade_date: str,
    expiry: str,
    spot: float,
    waves: List[tuple[int, int, int, float, float]],
) -> None:
    """Create a realistic date=YYYY-MM-DD archive directory with instruments.json, ws_ticks, and option_chain."""
    day_dir = archive_root / f"date={trade_date}"
    day_dir.mkdir(parents=True, exist_ok=True)
    y, m, d = (int(x) for x in trade_date.split("-"))

    instruments_meta = []
    strikes = [int(round(spot / 50.0) * 50) + i * 50 for i in range(-10, 11)]
    for k in strikes:
        for rt in ("CE", "PE"):
            cid = f"NFO:OPT:NIFTY:{expiry}:{k}:{rt}"
            instruments_meta.append(
                {
                    "canonical_id": cid,
                    "exchange": "NFO",
                    "segment": "INDEX_OPTION",
                    "symbol": f"NIFTY_{expiry}_{k}_{rt}",
                    "tick_size": 0.05,
                    "lot_size": 65,
                    "freeze_quantity": 1755,
                    "underlying": "NIFTY",
                    "expiry": expiry,
                    "strike": float(k),
                    "right": rt,
                    "is_weekly": True,
                }
            )
    (day_dir / "instruments.json").write_text(json.dumps(instruments_meta, indent=2), encoding="utf-8")

    for w_idx, (hh, mm, ss, tte_days, iv_dec) in enumerate(waves):
        ts_ns = ist_datetime_to_ns(datetime(y, m, d, hh, mm, ss, tzinfo=IST))
        tte = max(0.0005, tte_days / 365.0)
        tick_rows: List[Dict[str, Any]] = [
            {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": ts_ns,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": spot,
                    "bid": spot,
                    "ask": spot,
                    "bid_qty": 0,
                    "ask_qty": 0,
                    "volume": 0,
                    "oi": 0,
                },
            },
            {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": ts_ns,
                    "instrument_id": "NSE:IDX:INDIAVIX",
                    "ltp": 16.0,
                    "bid": 16.0,
                    "ask": 16.0,
                    "bid_qty": 0,
                    "ask_qty": 0,
                    "volume": 0,
                    "oi": 0,
                },
            },
        ]
        chain_strikes = []
        for k in strikes:
            cg = black76_greeks(spot, float(k), tte, iv_dec, OptionRight.CE, 0.065)
            pg = black76_greeks(spot, float(k), tte, iv_dec, OptionRight.PE, 0.065)
            cp = max(2.0, round(cg.price, 2))
            pp = max(2.0, round(pg.price, 2))
            c_half = min(0.15, max(0.025, cp * 0.005))
            p_half = min(0.15, max(0.025, pp * 0.005))
            c_bid = max(0.05, math.floor((cp - c_half) / 0.05) * 0.05)
            c_ask = max(c_bid + 0.05, math.ceil((cp + c_half) / 0.05) * 0.05)
            p_bid = max(0.05, math.floor((pp - p_half) / 0.05) * 0.05)
            p_ask = max(p_bid + 0.05, math.ceil((pp + p_half) / 0.05) * 0.05)
            cid = f"NFO:OPT:NIFTY:{expiry}:{k}:CE"
            pid = f"NFO:OPT:NIFTY:{expiry}:{k}:PE"
            tick_rows.append(
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": ts_ns,
                        "instrument_id": cid,
                        "ltp": cp,
                        "bid": round(c_bid, 2),
                        "ask": round(c_ask, 2),
                        "bid_qty": 650,
                        "ask_qty": 650,
                        "volume": 50000,
                        "oi": 100000,
                        "iv": iv_dec * 100.0,
                        "delta": cg.delta,
                    },
                }
            )
            tick_rows.append(
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": ts_ns,
                        "instrument_id": pid,
                        "ltp": pp,
                        "bid": round(p_bid, 2),
                        "ask": round(p_ask, 2),
                        "bid_qty": 650,
                        "ask_qty": 650,
                        "volume": 50000,
                        "oi": 100000,
                        "iv": iv_dec * 100.0,
                        "delta": pg.delta,
                    },
                }
            )
            chain_strikes.append(
                {
                    "strike": float(k),
                    "call_id": cid,
                    "put_id": pid,
                    "call_ltp": cp,
                    "put_ltp": pp,
                    "call_iv": iv_dec * 100.0,
                    "put_iv": iv_dec * 100.0,
                    "call_delta": cg.delta,
                    "put_delta": pg.delta,
                }
            )
        _write_gz_jsonl(day_dir / f"ws_ticks-{ts_ns}-1-{w_idx:06d}.jsonl.gz", tick_rows)
        _write_gz_jsonl(
            day_dir / f"nifty_option_chain-{w_idx:06d}.jsonl.gz",
            [
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": ts_ns,
                        "underlying": "NIFTY",
                        "expiry": expiry,
                        "spot_price": spot,
                        "strikes": chain_strikes,
                    },
                }
            ],
        )


class TestLivePaperAndKotakShadow(unittest.TestCase):
    def test_compute_v5_target_legs_rounding_and_validation(self) -> None:
        plan = compute_v5_target_legs(25950.0, "2026-12-08")
        self.assertEqual(plan["atm_strike"], 25950)
        self.assertEqual(plan["short_offset_points"], 250)
        self.assertEqual(plan["wing_width_points"], 250)
        ids = {leg["role"]: leg["canonical_id"] for leg in plan["legs"]}
        self.assertEqual(ids["long_pe"], "NFO:OPT:NIFTY:2026-12-08:25450:PE")
        self.assertEqual(ids["short_pe"], "NFO:OPT:NIFTY:2026-12-08:25700:PE")
        self.assertEqual(ids["short_ce"], "NFO:OPT:NIFTY:2026-12-08:26200:CE")
        self.assertEqual(ids["long_ce"], "NFO:OPT:NIFTY:2026-12-08:26450:CE")
        with self.assertRaises(ValueError):
            compute_v5_target_legs(-10.0, "2026-12-08")
        with self.assertRaises(ValueError):
            compute_v5_target_legs(25950.0, "not-a-date")

    def test_kotak_shadow_check_maps_all_4_legs_read_only_and_checks_margin(self) -> None:
        expiry_epoch_1980 = int(
            (datetime(2026, 12, 8, 15, 30, 0, tzinfo=IST).timestamp()) - 315532800
        )
        csv_lines = [
            "pSymbol,pGroup,pExchSeg,pInstType,pSymbolName,pTrdSymbol,pOptionType,pScripRefKey,pISIN,dStrikePrice;,lLotSize,lFreezeQty,lPrecision,lExpiryDate,dTickSize",
            f"1001,,nse_fo,OPTIDX,NIFTY,NIFTY26D0825450PE,PE,NIFTY08DEC2625450PE,,2545000,65,1755,2,{expiry_epoch_1980},5",
            f"1002,,nse_fo,OPTIDX,NIFTY,NIFTY26D0825700PE,PE,NIFTY08DEC2625700PE,,2570000,65,1755,2,{expiry_epoch_1980},5",
            f"1003,,nse_fo,OPTIDX,NIFTY,NIFTY26D0826200CE,CE,NIFTY08DEC2626200CE,,2620000,65,1755,2,{expiry_epoch_1980},5",
            f"1004,,nse_fo,OPTIDX,NIFTY,NIFTY26D0826450CE,CE,NIFTY08DEC2626450CE,,2645000,65,1755,2,{expiry_epoch_1980},5",
        ]
        csv_body = "\n".join(csv_lines) + "\n"

        def mock_transport(method: str, url: str, headers: Dict[str, str], body: Any, timeout: int):
            del method, headers, body, timeout
            if "tradeApiLogin" in url:
                return 200, json.dumps({"data": {"token": "view_tok_secret", "sid": "view_sid_secret"}})
            if "tradeApiValidate" in url:
                return 200, json.dumps(
                    {
                        "data": {
                            "token": "trade_tok_secret",
                            "sid": "trade_sid_secret",
                            "baseUrl": "https://gw-napi.kotaksecurities.com",
                        }
                    }
                )
            if "masterscrip/file-paths" in url:
                return 200, json.dumps(
                    {"data": {"filesPaths": ["https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod/2026-12-07/transformed/nse_fo.csv"]}}
                )
            if "nse_fo.csv" in url:
                return 200, csv_body
            if "quick/user/limits" in url:
                return 200, json.dumps({"stat": "Ok", "Net": "105000.50", "MarginUsed": "0.00"})
            if "quick/user/positions" in url:
                return 200, json.dumps({"stCode": 5203, "stat": "Not_Ok"})
            raise AssertionError(f"Unexpected Kotak URL called: {url}")

        creds = KotakCredentials(
            api_token="dummy_api_tok_secret",
            totp_secret="JBSWY3DPEHPK3PXP",
            ucc="UCC123",
            mobile="+919999999999",
            mpin="123456",
        )
        policy = load_policy(Path("config/policy.json"))
        res = run_kotak_shadow_check(
            spot_price=25950.0,
            expiry="2026-12-08",
            policy=policy,
            client_factory=lambda: KotakNeoClient(credentials=creds, policy=policy, transport=mock_transport),
        )
        self.assertTrue(res["ok"], res)
        self.assertTrue(res["read_only"])
        self.assertFalse(res["live_execution_enabled"])
        self.assertEqual(res["mapped_legs"], 4)
        self.assertEqual(res["missing_legs"], [])
        self.assertEqual(res["available_margin_inr"], 105000.5)
        self.assertIsNotNone(res["estimated_rust_margin_inr"])
        self.assertTrue(res["margin_fits"])
        self.assertEqual(res["broker_open_positions"], 0)
        # Ensure ZERO secret strings leak into output
        raw_out = json.dumps(res)
        for secret in ("dummy_api_tok_secret", "trade_tok_secret", "view_tok_secret", "JBSWY3DPEHPK3PXP"):
            self.assertNotIn(secret, raw_out)

    def test_archive_tailer_watermark_merges_late_rest_chain_in_order(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            day_dir = Path(td) / "date=2026-12-07"
            day_dir.mkdir(parents=True)
            t0 = ist_datetime_to_ns(datetime(2026, 12, 7, 15, 0, 0, tzinfo=IST))
            t_ws_late = t0 + 3 * NS_PER_SEC
            t_ws_later = t0 + 15 * NS_PER_SEC
            # Shard 1 has WS tick at t0+3s BEFORE REST chain at t0+1s lands on disk
            _write_gz_jsonl(
                day_dir / "ws_ticks-1.jsonl.gz",
                [
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": t_ws_late,
                            "instrument_id": "NSE:IDX:NIFTY50",
                            "ltp": 25950.0,
                            "bid": 25950.0,
                            "ask": 25950.0,
                        },
                    }
                ],
            )
            tailer = ArchiveDayTailer(day_dir, "2026-12-07", reorder_buffer_ns=8 * NS_PER_SEC)
            # First poll: t0+3s is inside 8s watermark -> buffered, not emitted prematurely!
            first = tailer.drain_envelopes(drain_all=False)
            self.assertEqual(first, [])

            # Now REST chain at t0+1s AND next WS shard at t0+15s arrive
            _write_gz_jsonl(
                day_dir / "nifty_option_chain-0001.jsonl.gz",
                [
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": t0 + NS_PER_SEC,
                            "underlying": "NIFTY",
                            "expiry": "2026-12-08",
                            "spot_price": 25950.0,
                            "strikes": [],
                        },
                    }
                ],
            )
            _write_gz_jsonl(
                day_dir / "ws_ticks-2.jsonl.gz",
                [
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": t_ws_later,
                            "instrument_id": "NSE:IDX:NIFTY50",
                            "ltp": 25952.0,
                            "bid": 25952.0,
                            "ask": 25952.0,
                        },
                    }
                ],
            )
            second = tailer.drain_envelopes(drain_all=False)
            # Watermark is t0+7s -> chain (t0+1s) and ws1 (t0+3s) both emit in strict chronological order!
            self.assertEqual(len(second), 2)
            self.assertEqual(second[0]["input"]["kind"], "option_chain")
            self.assertEqual(second[1]["input"]["kind"], "tick")
            self.assertLess(second[0]["observed_ns"], second[1]["observed_ns"])

    def test_two_day_overnight_nrml_carry_across_cold_restart_and_halt_and_lock(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            runtime_root = root / "runtime"
            wal_root = root / "wal"
            research_root = root / "research"
            research_root.mkdir(parents=True)
            (research_root / "nifty-daily-closes.json").write_text(
                json.dumps({"closes": {"2026-11-27": 25950.0}}), encoding="utf-8"
            )
            (research_root / "india-vix-daily.json").write_text(
                json.dumps({"closes": {"2026-11-27": 16.0}}), encoding="utf-8"
            )

            # Build synthetic 1-DTE (2026-11-30) and 0-DTE (2026-12-01) archives
            _build_synthetic_option_day(
                archive_root,
                "2026-11-30",
                "2026-12-01",
                25950.0,
                [
                    (9, 16, 0, 1.3, 0.18),
                    (15, 0, 0, 1.0, 0.18),
                    (15, 0, 1, 1.0, 0.18),
                    (15, 0, 6, 1.0, 0.18),
                    (15, 0, 7, 1.0, 0.18),
                    (15, 0, 12, 1.0, 0.18),
                    (15, 0, 13, 1.0, 0.18),
                    (15, 0, 18, 1.0, 0.18),
                    (15, 0, 19, 1.0, 0.18),
                    (15, 0, 23, 1.0, 0.18),
                    (15, 0, 24, 1.0, 0.18),
                    (15, 25, 0, 1.0, 0.18),
                ],
            )
            _build_synthetic_option_day(
                archive_root,
                "2026-12-01",
                "2026-12-01",
                25950.0,
                [
                    (9, 15, 5, 0.3, 0.16),
                    (15, 5, 0, 0.01, 0.14),
                    (15, 5, 1, 0.01, 0.14),
                    (15, 5, 6, 0.01, 0.14),
                    (15, 5, 7, 0.01, 0.14),
                    (15, 5, 12, 0.01, 0.14),
                    (15, 5, 13, 0.01, 0.14),
                    (15, 5, 18, 0.01, 0.14),
                    (15, 5, 19, 0.01, 0.14),
                    (15, 5, 23, 0.01, 0.14),
                    (15, 5, 24, 0.01, 0.14),
                ],
            )

            # 1. Fail-closed emergency halt prevents running
            runtime_root.mkdir(parents=True)
            (runtime_root / "emergency-halt.json").write_text(
                json.dumps({"halted": True, "reason": "manual_drill"}), encoding="utf-8"
            )
            halted = run_live_paper_session(
                trade_date="2026-11-30",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=True,
            )
            self.assertEqual(halted["state"], "halted")
            self.assertEqual(halted["stop_reason"], "manual_drill")
            (runtime_root / "emergency-halt.json").unlink()

            # 2. Single-writer lock rejects concurrent live-paper daemon
            lock_fh = (runtime_root / "live-paper.lock").open("a+", encoding="utf-8")
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                with self.assertRaises(LivePaperError):
                    run_live_paper_session(
                        trade_date="2026-11-30",
                        archive_root=archive_root,
                        runtime_root=runtime_root,
                        wal_root=wal_root,
                        research_root=research_root,
                        drain_existing_only=True,
                    )
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
                lock_fh.close()

            # 3. Day 1 (1-DTE 2026-11-30): enters 4 legs, persists verified NRML carry across process exit
            res1 = run_live_paper_session(
                trade_date="2026-11-30",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=True,
            )
            self.assertEqual(res1["state"], "carried_overnight", res1)
            self.assertTrue(res1["nrml_carry_verified"])
            self.assertEqual(res1["carried_overnight_positions"], 4)
            self.assertFalse(res1["flat"])
            self.assertTrue((wal_root / ACTIVE_CARRY_FILENAME).is_file())
            self.assertTrue((runtime_root / LIVE_PAPER_STATUS_FILENAME).is_file())

            # 4. Day 2 (0-DTE 2026-12-01): cold restart recovers WAL, exits flat at 15:05, verifies read-only
            res2 = run_live_paper_session(
                trade_date="2026-12-01",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=True,
                verify_on_close=True,
            )
            self.assertEqual(res2["state"], "stopped", res2)
            self.assertTrue(res2["flat"])
            self.assertTrue(res2["closed"])
            self.assertTrue(res2["reconcile_clean"])
            self.assertEqual(res2["fills_total"], 8)
            self.assertGreater(res2["net_pnl_inr"], 0.0)
            self.assertFalse((wal_root / ACTIVE_CARRY_FILENAME).exists())

    def test_compute_v5_target_legs_rejects_bool_and_non_finite_params(self) -> None:
        for bad_spot in (True, False, float("nan"), float("inf"), 0.0, -25000.0):
            with self.assertRaises(ValueError):
                compute_v5_target_legs(bad_spot, "2026-12-08")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            compute_v5_target_legs(25950.0, "2026-12-08", short_offset_pct=True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            compute_v5_target_legs(25950.0, "2026-12-08", wing_width_points=0)
        with self.assertRaises(ValueError):
            compute_v5_target_legs(25950.0, "2026-12-08", wing_width_points=-50)

    def test_kotak_shadow_check_uses_mapped_lot_size_and_fails_without_rust_margin(self) -> None:
        expiry_epoch_1980 = int(
            (datetime(2026, 12, 8, 15, 30, 0, tzinfo=IST).timestamp()) - 315532800
        )
        # Custom lot_size=75 in scrip master CSV
        csv_body = "\n".join(
            [
                "pSymbol,pGroup,pExchSeg,pInstType,pSymbolName,pTrdSymbol,pOptionType,pScripRefKey,pISIN,dStrikePrice;,lLotSize,lFreezeQty,lPrecision,lExpiryDate,dTickSize",
                f"1001,,nse_fo,OPTIDX,NIFTY,NIFTY26D0825450PE,PE,NIFTY08DEC2625450PE,,2545000,75,1800,2,{expiry_epoch_1980},5",
                f"1002,,nse_fo,OPTIDX,NIFTY,NIFTY26D0825700PE,PE,NIFTY08DEC2625700PE,,2570000,75,1800,2,{expiry_epoch_1980},5",
                f"1003,,nse_fo,OPTIDX,NIFTY,NIFTY26D0826200CE,CE,NIFTY08DEC2626200CE,,2620000,75,1800,2,{expiry_epoch_1980},5",
                f"1004,,nse_fo,OPTIDX,NIFTY,NIFTY26D0826450CE,CE,NIFTY08DEC2626450CE,,2645000,75,1800,2,{expiry_epoch_1980},5",
            ]
        ) + "\n"

        def mock_transport(method: str, url: str, headers: Dict[str, str], body: Any, timeout: int):
            del method, headers, body, timeout
            if "tradeApiLogin" in url:
                return 200, json.dumps({"data": {"token": "vtok", "sid": "vsid"}})
            if "tradeApiValidate" in url:
                return 200, json.dumps({"data": {"token": "ttok", "sid": "tsid", "baseUrl": "https://gw-napi.kotaksecurities.com"}})
            if "masterscrip/file-paths" in url:
                return 200, json.dumps({"data": {"filesPaths": ["https://lapi.kotaksecurities.com/nse_fo.csv"]}})
            if "nse_fo.csv" in url:
                return 200, csv_body
            if "quick/user/limits" in url:
                return 200, json.dumps({"stat": "Ok", "Net": "120000.00"})
            if "quick/user/positions" in url:
                return 200, json.dumps({"stCode": 5203, "stat": "Not_Ok"})
            raise AssertionError(f"Unexpected URL: {url}")

        creds = KotakCredentials("api_t", "JBSWY3DPEHPK3PXP", "UCC1", "+919999999999", "123456")
        policy = load_policy(Path("config/policy.json"))

        seen_qtys: List[int] = []
        orig_calc = __import__("daytrader.execution.live_paper", fromlist=["calc_indicative_margin_batch"]).calc_indicative_margin_batch

        def spy_calc(items: List[Dict[str, Any]], **kwargs: Any) -> List[Dict[str, Any]]:
            seen_qtys.extend(int(x["qty"]) for x in items)
            return orig_calc(items, **kwargs)

        with mock.patch("daytrader.execution.live_paper.calc_indicative_margin_batch", side_effect=spy_calc):
            res_ok = run_kotak_shadow_check(
                spot_price=25950.0,
                expiry="2026-12-08",
                policy=policy,
                client_factory=lambda: KotakNeoClient(credentials=creds, policy=policy, transport=mock_transport),
            )
        self.assertTrue(res_ok["ok"], res_ok)
        self.assertEqual(seen_qtys, [75, 75, 75, 75])

        # If Rust margin check fails, ok MUST be False (fail-closed)
        with mock.patch(
            "daytrader.execution.live_paper.calc_indicative_margin_batch",
            side_effect=RuntimeError("rust_margin_failed"),
        ):
            res_fail = run_kotak_shadow_check(
                spot_price=25950.0,
                expiry="2026-12-08",
                policy=policy,
                client_factory=lambda: KotakNeoClient(credentials=creds, policy=policy, transport=mock_transport),
            )
        self.assertFalse(res_fail["ok"])
        self.assertIsNone(res_fail["estimated_rust_margin_inr"])
        self.assertEqual(res_fail["error"], "rust_margin_estimate_unavailable")

    def test_tailer_blackout_timers_partial_gzip_retry_and_dedupe_id_uniqueness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            day_dir = Path(td) / "date=2026-12-07"
            day_dir.mkdir(parents=True)
            t_1500 = ist_datetime_to_ns(datetime(2026, 12, 7, 15, 0, 0, tzinfo=IST))
            t_1513 = ist_datetime_to_ns(datetime(2026, 12, 7, 15, 13, 0, tzinfo=IST))

            # Write two ticks at identical (ts, iid) differing only in (iv, delta)
            _write_gz_jsonl(
                day_dir / "ws_ticks-0001.jsonl.gz",
                [
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": t_1500,
                            "instrument_id": "NFO:OPT:NIFTY:2026-12-08:25700:PE",
                            "ltp": 25.0,
                            "bid": 24.9,
                            "ask": 25.1,
                            "iv": 16.0,
                            "delta": -0.15,
                        },
                    },
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": t_1500,
                            "instrument_id": "NFO:OPT:NIFTY:2026-12-08:25700:PE",
                            "ltp": 25.0,
                            "bid": 24.9,
                            "ask": 25.1,
                            "iv": 17.5,
                            "delta": -0.17,
                        },
                    },
                ],
            )
            # Write two option chains at same (ts, expiry) differing in spot_price
            _write_gz_jsonl(
                day_dir / "nifty_option_chain-0001.jsonl.gz",
                [
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": t_1500,
                            "underlying": "NIFTY",
                            "expiry": "2026-12-08",
                            "spot_price": 25950.0,
                            "strikes": [],
                        },
                    },
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": t_1500,
                            "underlying": "NIFTY",
                            "expiry": "2026-12-08",
                            "spot_price": 25955.0,
                            "strikes": [],
                        },
                    },
                ],
            )
            # Write a truncated/corrupt gzip shard simulating an in-flight writer at 15:13:05
            partial_shard = day_dir / "ws_ticks-0002.jsonl.gz"
            good_gz = gzip.compress(
                (json.dumps({
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_1513 + 5 * NS_PER_SEC,
                        "instrument_id": "NSE:IDX:NIFTY50",
                        "ltp": 25960.0,
                        "bid": 25960.0,
                        "ask": 25960.0,
                    },
                }) + "\n").encode("utf-8")
            )
            partial_shard.write_bytes(good_gz[: len(good_gz) // 2])

            tailer = ArchiveDayTailer(day_dir, "2026-12-07", reorder_buffer_ns=8 * NS_PER_SEC)
            # Feed blackout past 15:12 IST -> wall_clock_ns=t_1513 MUST flush earlier 15:00 events AND inject/emit 15:10 & 15:12 timers!
            emitted = tailer.drain_envelopes(drain_all=False, wall_clock_ns=t_1513)
            # Partial shard MUST NOT be marked seen
            self.assertNotIn(partial_shard.name, tailer.seen_shards)

            # All 4 initial events + 2 timers emitted in strict chronological order with unique input_ids
            tick_envs = [e for e in emitted if e["input"]["kind"] == "tick"]
            chain_envs = [e for e in emitted if e["input"]["kind"] == "option_chain"]
            timer_envs = [e for e in emitted if e["input"]["kind"] == "timer"]
            self.assertEqual(len(tick_envs), 2)
            self.assertNotEqual(tick_envs[0]["input_id"], tick_envs[1]["input_id"])
            self.assertEqual(len(chain_envs), 2)
            self.assertNotEqual(chain_envs[0]["input_id"], chain_envs[1]["input_id"])
            self.assertEqual(len(timer_envs), 2)
            self.assertEqual(
                [e["observed_ns"] for e in timer_envs],
                [
                    ist_datetime_to_ns(datetime(2026, 12, 7, 15, 10, 0, tzinfo=IST)),
                    ist_datetime_to_ns(datetime(2026, 12, 7, 15, 12, 0, tzinfo=IST)),
                ],
            )
            self.assertLess(tick_envs[-1]["observed_ns"], timer_envs[0]["observed_ns"])

            # Once partial gzip shard finishes writing cleanly, next poll ingests it without crashing
            partial_shard.write_bytes(good_gz)
            emitted2 = tailer.drain_envelopes(drain_all=True)
            self.assertIn(partial_shard.name, tailer.seen_shards)
            self.assertEqual(len(emitted2), 1)
            self.assertEqual(emitted2[0]["input"]["data"]["instrument_id"], "NSE:IDX:NIFTY50")

    def test_discover_instruments_caps_over_250_centered_around_atm_and_nearest_expiry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            day_dir = Path(td) / "date=2026-12-07"
            day_dir.mkdir(parents=True)
            meta = []
            # 200 strikes (400 CE/PE instruments) for near expiry 2026-12-08 + 20 for far expiry 2026-12-15
            for exp, lo, hi in (("2026-12-08", 21000, 31000), ("2026-12-15", 25000, 26000)):
                for k in range(lo, hi, 50):
                    for rt in ("CE", "PE"):
                        meta.append(
                            {
                                "canonical_id": f"NFO:OPT:NIFTY:{exp}:{k}:{rt}",
                                "exchange": "NFO",
                                "segment": "INDEX_OPTION",
                                "symbol": f"NIFTY_{exp}_{k}_{rt}",
                                "tick_size": 0.05,
                                "lot_size": 65,
                                "freeze_quantity": 1755,
                                "underlying": "NIFTY",
                                "expiry": exp,
                                "strike": float(k),
                                "right": rt,
                                "is_weekly": True,
                            }
                        )
            (day_dir / "instruments.json").write_text(json.dumps(meta), encoding="utf-8")
            _write_gz_jsonl(
                day_dir / "nifty_option_chain-0001.jsonl.gz",
                [
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": ist_datetime_to_ns(datetime(2026, 12, 7, 10, 0, 0, tzinfo=IST)),
                            "underlying": "NIFTY",
                            "expiry": "2026-12-15",
                            "spot_price": 25950.0,
                            "strikes": [],
                        },
                    },
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": ist_datetime_to_ns(datetime(2026, 12, 7, 10, 1, 0, tzinfo=IST)),
                            "underlying": "NIFTY",
                            "expiry": "2026-12-08",
                            "spot_price": 25950.0,
                            "strikes": [],
                        },
                    },
                ],
            )
            expiry, insts = _discover_day_expiry_and_instruments(day_dir, "2026-12-07")
            self.assertEqual(expiry, "2026-12-08")
            self.assertEqual(len(insts), 250)
            kept_ids = {m["canonical_id"] for m in insts}
            for k in (25450, 25700, 25950, 26200, 26450):
                self.assertIn(f"NFO:OPT:NIFTY:2026-12-08:{k}:CE", kept_ids)
                self.assertIn(f"NFO:OPT:NIFTY:2026-12-08:{k}:PE", kept_ids)

    def test_mid_session_duration_interrupt_keeps_wal_resumable_and_carry_validation_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            runtime_root = root / "runtime"
            wal_root = root / "wal"
            research_root = root / "research"
            research_root.mkdir(parents=True)
            (research_root / "nifty-daily-closes.json").write_text(
                json.dumps({"closes": {"2030-11-29": 25950.0}}), encoding="utf-8"
            )
            (research_root / "india-vix-daily.json").write_text(
                json.dumps({"closes": {"2030-11-29": 16.0}}), encoding="utf-8"
            )
            # Future weekday 2030-12-02 ensures wall clock < 15:31 IST session close
            _build_synthetic_option_day(
                archive_root,
                "2030-12-02",
                "2030-12-03",
                25950.0,
                [(9, 16, 0, 1.3, 0.18)],
            )
            # 1. Mid-session duration timeout while flat must NOT send PaperInput::Stop -> closed == False
            res_mid = run_live_paper_session(
                trade_date="2030-12-02",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=False,
                duration_sec=0.05,
                poll_interval_sec=0.05,
            )
            self.assertEqual(res_mid["stop_reason"], "duration_elapsed_resumable")
            self.assertFalse(res_mid["closed"])
            self.assertTrue(res_mid["flat"])

            # 2. Same-day WAL remains cleanly resumable after mid-session stop
            res_resume = run_live_paper_session(
                trade_date="2030-12-02",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=True,
                verify_on_close=True,
            )
            self.assertTrue(res_resume["closed"])
            self.assertTrue(res_resume["reconcile_clean"])

            # 3. active-nrml-carry.json with path traversal or missing WAL fails closed and preserves file
            carry_path = wal_root / ACTIVE_CARRY_FILENAME
            carry_path.write_text(
                json.dumps(
                    {
                        "session_id": "bad-carry",
                        "entry_date": "2030-12-02",
                        "expiry_date": "2030-12-03",
                        "db_path": str(root / "outside.sqlite"),
                        "spec_path": str(wal_root / "spec.json"),
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(LivePaperError):
                run_live_paper_session(
                    trade_date="2030-12-03",
                    archive_root=archive_root,
                    runtime_root=runtime_root,
                    wal_root=wal_root,
                    research_root=research_root,
                    drain_existing_only=True,
                )
            self.assertTrue(carry_path.is_file())

    def test_day2_resuming_carry_skips_pre_entry_kotak_shadow_check(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            runtime_root = root / "runtime"
            wal_root = root / "wal"
            research_root = root / "research"
            research_root.mkdir(parents=True)
            (research_root / "nifty-daily-closes.json").write_text(
                json.dumps({"closes": {"2026-11-27": 25950.0}}), encoding="utf-8"
            )
            (research_root / "india-vix-daily.json").write_text(
                json.dumps({"closes": {"2026-11-27": 16.0}}), encoding="utf-8"
            )
            _build_synthetic_option_day(
                archive_root,
                "2026-11-30",
                "2026-12-01",
                25950.0,
                [
                    (9, 16, 0, 1.3, 0.18),
                    (15, 0, 0, 1.0, 0.18),
                    (15, 0, 1, 1.0, 0.18),
                    (15, 0, 6, 1.0, 0.18),
                    (15, 0, 7, 1.0, 0.18),
                    (15, 0, 12, 1.0, 0.18),
                    (15, 0, 13, 1.0, 0.18),
                    (15, 0, 18, 1.0, 0.18),
                    (15, 0, 19, 1.0, 0.18),
                    (15, 0, 23, 1.0, 0.18),
                    (15, 0, 24, 1.0, 0.18),
                    (15, 25, 0, 1.0, 0.18),
                ],
            )
            _build_synthetic_option_day(
                archive_root,
                "2026-12-01",
                "2026-12-01",
                25950.0,
                [
                    (9, 15, 5, 0.3, 0.16),
                    (15, 5, 0, 0.01, 0.14),
                    (15, 5, 1, 0.01, 0.14),
                    (15, 5, 6, 0.01, 0.14),
                    (15, 5, 7, 0.01, 0.14),
                    (15, 5, 12, 0.01, 0.14),
                    (15, 5, 13, 0.01, 0.14),
                    (15, 5, 18, 0.01, 0.14),
                    (15, 5, 19, 0.01, 0.14),
                    (15, 5, 23, 0.01, 0.14),
                    (15, 5, 24, 0.01, 0.14),
                ],
            )
            res1 = run_live_paper_session(
                trade_date="2026-11-30",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=True,
                with_kotak_shadow=False,
            )
            self.assertEqual(res1["state"], "carried_overnight")

            with mock.patch("daytrader.execution.live_paper.run_kotak_shadow_check") as spy_shadow:
                res2 = run_live_paper_session(
                    trade_date="2026-12-01",
                    archive_root=archive_root,
                    runtime_root=runtime_root,
                    wal_root=wal_root,
                    research_root=research_root,
                    drain_existing_only=True,
                    with_kotak_shadow=True,
                )
                spy_shadow.assert_not_called()
            self.assertEqual(res2["state"], "stopped")
            self.assertIsNone(res2["kotak_shadow_check"])

    def test_pre_session_wait_exits_at_session_close_and_releases_lock_on_holiday(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "archive"
            runtime_root = root / "runtime"
            wal_root = root / "wal"
            research_root = root / "research"
            archive_root.mkdir(parents=True)
            research_root.mkdir(parents=True)
            # Past date with missing archive dir + duration_sec=0 (unattended mode) must exit immediately at session_close_dt
            res = run_live_paper_session(
                trade_date="2020-01-02",
                archive_root=archive_root,
                runtime_root=runtime_root,
                wal_root=wal_root,
                research_root=research_root,
                drain_existing_only=False,
                duration_sec=0.0,
                poll_interval_sec=0.05,
            )
            self.assertEqual(res["state"], "stopped")
            self.assertEqual(res["stop_reason"], "session_close_reached_without_archive")
            # Lock must be released cleanly so next day's daemon can acquire it
            lock_fh = (runtime_root / "live-paper.lock").open("a+", encoding="utf-8")
            try:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
                lock_fh.close()


if __name__ == "__main__":
    unittest.main()
