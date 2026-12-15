"""End-to-end tests for BSE SENSEX live recording, BFO prefixing, live calibration & NRML replay."""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.core.events import OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent, serialize_event
from daytrader.data import feed_daemon as daemon
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client, parse_upstox_option_chain
from daytrader.data.recorder import MarketRecorder, load_archived_events
from daytrader.domain.instruments import (
    Exchange,
    InstrumentRegistry,
    OptionRight,
    make_index_option,
)
from daytrader.execution.live_paper import ArchiveDayTailer, _discover_day_expiry_and_instruments
from daytrader.research.archive_scan_cache import run_rust_scan_archive_day
from daytrader.research.fno_calibration import (
    calibrate_option_archive,
    calibrate_option_archive_from_day_scans,
)
from daytrader.research.post_session_audit import run_post_session_audit


REPO_ROOT = Path(__file__).resolve().parents[1]
ENGINE_CLI = REPO_ROOT / "rust" / "target" / "release" / "daytrader-cli"


def _make_sensex_option(expiry: str, strike: float, right: OptionRight, ukey: str):
    return make_index_option(
        underlying="SENSEX",
        expiry=expiry,
        strike=strike,
        right=right,
        lot_size=20,
        freeze_quantity=1000,
        exchange=Exchange.BFO,
        upstox_key=ukey,
    )


def _write_mixed_nifty_sensex_day(
    archive_root: Path,
    trade_date: str,
    nifty_expiry: str,
    sensex_expiry: str,
    *,
    nifty_spot: float = 25700.0,
    sensex_spot: float = 84000.0,
    india_vix: float = 15.0,
    minutes: int = 10,
    include_entry_window: bool = False,
) -> Path:
    """Create a synthetic mixed NIFTY + SENSEX archived session with realistic quotes."""
    day_dir = archive_root / f"date={trade_date}"
    day_dir.mkdir(parents=True, exist_ok=True)
    y, m, d = (int(x) for x in trade_date.split("-"))

    instruments_meta = []
    # NIFTY strikes around spot
    nifty_strikes = [int(round(nifty_spot / 50.0) * 50) + 50 * k for k in range(-6, 7)]
    for k in nifty_strikes:
        for right in ("CE", "PE"):
            cid = f"NFO:OPT:NIFTY:{nifty_expiry}:{k}:{right}"
            instruments_meta.append(
                {
                    "canonical_id": cid,
                    "symbol": f"NIFTY_{nifty_expiry}_{k}_{right}",
                    "segment": "INDEX_OPTION",
                    "exchange": "NFO",
                    "tick_size": 0.05,
                    "lot_size": 65,
                    "freeze_quantity": 1755,
                    "underlying": "NIFTY",
                    "expiry": nifty_expiry,
                    "strike": float(k),
                    "right": right,
                    "is_weekly": True,
                }
            )

    # SENSEX strikes around spot (100-pt grid covering ATM ± 2000 pts)
    sx_atm = int(round(sensex_spot / 100.0) * 100)
    sx_strikes = [sx_atm + 100 * k for k in range(-20, 21)]
    for k in sx_strikes:
        for right in ("CE", "PE"):
            cid = f"BFO:OPT:SENSEX:{sensex_expiry}:{k}:{right}"
            instruments_meta.append(
                {
                    "canonical_id": cid,
                    "symbol": f"SENSEX_{sensex_expiry}_{k}_{right}",
                    "segment": "INDEX_OPTION",
                    "exchange": "BFO",
                    "tick_size": 0.05,
                    "lot_size": 20,
                    "freeze_quantity": 1000,
                    "underlying": "SENSEX",
                    "expiry": sensex_expiry,
                    "strike": float(k),
                    "right": right,
                    "is_weekly": True,
                }
            )

    (day_dir / "instruments.json").write_text(
        json.dumps(instruments_meta, indent=2, sort_keys=True),
        encoding="utf-8",
    )

    if include_entry_window:
        minute_offsets = list(range(0, 5)) + list(range(340, 358))  # 09:15-09:19 and 14:55-15:12
    else:
        minute_offsets = list(range(minutes))

    tick_lines = []
    for off in minute_offsets:
        hh = 9 + (15 + off) // 60
        mm = (15 + off) % 60
        ts = ist_datetime_to_ns(datetime(y, m, d, hh, mm, 5, tzinfo=IST))
        slot = ts // 60_000_000_000

        # NIFTY option chain
        n_quotes = tuple(
            OptionStrikeQuote(
                strike=float(k),
                call_id=f"NFO:OPT:NIFTY:{nifty_expiry}:{k}:CE",
                put_id=f"NFO:OPT:NIFTY:{nifty_expiry}:{k}:PE",
                call_ltp=max(10.0, 120.0 - abs(k - nifty_spot) * 0.25),
                put_ltp=max(10.0, 120.0 - abs(k - nifty_spot) * 0.25),
                call_iv=16.5,
                put_iv=16.5,
                call_delta=0.5,
                put_delta=-0.5,
            )
            for k in nifty_strikes
        )
        n_snap = OptionChainSnapshotEvent(
            ts_event_ns=ts,
            underlying="NIFTY",
            expiry=nifty_expiry,
            spot_price=nifty_spot,
            strikes=n_quotes,
        )
        with gzip.open(day_dir / f"nifty_option_chain-{slot}.jsonl.gz", "wt", encoding="utf-8") as fh:
            fh.write(json.dumps(serialize_event(n_snap), sort_keys=True) + "\n")

        # SENSEX option chain
        sx_scale = 0.45 if trade_date == sensex_expiry else 1.0
        s_quotes = tuple(
            OptionStrikeQuote(
                strike=float(k),
                call_id=f"BFO:OPT:SENSEX:{sensex_expiry}:{k}:CE",
                put_id=f"BFO:OPT:SENSEX:{sensex_expiry}:{k}:PE",
                call_ltp=max(15.0, round((260.0 - abs(k - sensex_spot) * 0.11) * sx_scale, 2)),
                put_ltp=max(15.0, round((260.0 - abs(k - sensex_spot) * 0.11) * sx_scale, 2)),
                call_iv=16.0,
                put_iv=16.0,
                call_delta=max(0.05, min(0.45, 0.50 - abs(k - sensex_spot) / 4000.0)),
                put_delta=-max(0.05, min(0.45, 0.50 - abs(k - sensex_spot) / 4000.0)),
            )
            for k in sx_strikes
        )
        s_snap = OptionChainSnapshotEvent(
            ts_event_ns=ts,
            underlying="SENSEX",
            expiry=sensex_expiry,
            spot_price=sensex_spot,
            strikes=s_quotes,
        )
        with gzip.open(day_dir / f"sensex_option_chain-{slot}.jsonl.gz", "wt", encoding="utf-8") as fh:
            fh.write(json.dumps(serialize_event(s_snap), sort_keys=True) + "\n")

        # Continuous WS ticks at snapshot time (+ 5s cadence during entry/exit windows for smart-pricing walk)
        tick_offsets_sec = (0, 5, 10, 15, 20, 25, 30, 35, 40, 45) if off >= 340 else (0,)
        sx_sample_strikes = sorted(
            {
                sx_atm,
                sx_atm + 500,
                sx_atm - 500,
                sx_atm + 800,
                sx_atm - 800,
                sx_atm + 1800,
                sx_atm - 1800,
            }
        )
        for dt_s in tick_offsets_sec:
            t_tick = ts + dt_s * 1_000_000_000
            for iid, px in (
                ("NSE:IDX:NIFTY50", nifty_spot),
                ("BSE:IDX:SENSEX", sensex_spot),
                ("NSE:IDX:INDIAVIX", india_vix),
            ):
                tick_lines.append(
                    json.dumps(
                        serialize_event(
                            TickEvent(ts_event_ns=t_tick, instrument_id=iid, ltp=px, bid=0.0, ask=0.0)
                        ),
                        sort_keys=True,
                    )
                )

            if dt_s == 0:
                # NIFTY option ticks across buckets (65 qty)
                for k in (nifty_strikes[6], nifty_strikes[8], nifty_strikes[12]):
                    cid = f"NFO:OPT:NIFTY:{nifty_expiry}:{k}:CE"
                    mid = max(25.0, 120.0 - abs(k - nifty_spot) * 0.25)
                    tick_lines.append(
                        json.dumps(
                            serialize_event(
                                TickEvent(
                                    ts_event_ns=t_tick,
                                    instrument_id=cid,
                                    ltp=mid,
                                    bid=round(mid - 0.25, 2),
                                    ask=round(mid + 0.25, 2),
                                    bid_qty=130,
                                    ask_qty=130,
                                    volume=1000,
                                    oi=50000,
                                    iv=16.5,
                                )
                            ),
                            sort_keys=True,
                        )
                    )

            # SENSEX option ticks across all condor & calibration buckets (20+ qty)
            for k in sx_sample_strikes:
                dist = abs(k - sensex_spot)
                mid = max(15.0, round((260.0 - dist * 0.11) * sx_scale, 2))
                half_sp = 0.50 if dist <= 1000 else 0.35
                abs_delta = max(0.05, min(0.45, 0.50 - dist / 4000.0))
                for right in ("CE", "PE"):
                    cid = f"BFO:OPT:SENSEX:{sensex_expiry}:{k}:{right}"
                    tick_lines.append(
                        json.dumps(
                            serialize_event(
                                TickEvent(
                                    ts_event_ns=t_tick,
                                    instrument_id=cid,
                                    ltp=mid,
                                    bid=round(mid - half_sp, 2),
                                    ask=round(mid + half_sp, 2),
                                    bid_qty=40,
                                    ask_qty=40,
                                    volume=500,
                                    oi=80000,
                                    iv=16.0,
                                    delta=abs_delta if right == "CE" else -abs_delta,
                                )
                            ),
                            sort_keys=True,
                        )
                    )

    with gzip.open(day_dir / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.write("\n".join(tick_lines) + "\n")
    return day_dir


class SensexWiringTests(unittest.TestCase):
    def test_upstox_option_chain_uses_bfo_prefix_for_sensex_without_key_mismatch(self) -> None:
        reg = InstrumentRegistry()
        ce = _make_sensex_option("2026-12-10", 84800.0, OptionRight.CE, "BSE_FO|1111")
        pe = _make_sensex_option("2026-12-10", 84800.0, OptionRight.PE, "BSE_FO|2222")
        reg.register(ce)
        reg.register(pe)

        payload_rows = [
            {
                "expiry": "2026-12-10",
                "strike_price": 84800.0,
                "underlying_spot_price": 84010.5,
                "call_options": {
                    "instrument_key": "BSE_FO|1111",
                    "market_data": {"ltp": 140.0, "bid_price": 139.5, "ask_price": 140.5, "bid_qty": 40, "ask_qty": 40},
                    "option_greeks": {"iv": 16.2, "delta": 0.28},
                },
                "put_options": {
                    "instrument_key": "BSE_FO|2222",
                    "market_data": {"ltp": 920.0, "bid_price": 919.0, "ask_price": 921.0, "bid_qty": 40, "ask_qty": 40},
                    "option_greeks": {"iv": 16.5, "delta": -0.72},
                },
            }
        ]
        validation = {}
        snap, ticks = parse_upstox_option_chain(
            payload_rows=payload_rows,
            underlying="SENSEX",
            expiry="2026-12-10",
            ts_event_ns=1_796_800_000_000_000_000,
            registry=reg,
            validation_out=validation,
        )
        self.assertEqual(validation["key_mismatches"], [])
        self.assertEqual(snap.underlying, "SENSEX")
        self.assertEqual(snap.strikes[0].call_id, "BFO:OPT:SENSEX:2026-12-10:84800:CE")
        self.assertEqual(snap.strikes[0].put_id, "BFO:OPT:SENSEX:2026-12-10:84800:PE")
        self.assertEqual({t.instrument_id for t in ticks}, {ce.canonical_id, pe.canonical_id})

        # Even without registry, BSE_FO key / SENSEX underlying still produces BFO:OPT:SENSEX:...
        snap_noreg, _ = parse_upstox_option_chain(
            payload_rows=payload_rows,
            underlying="SENSEX",
            expiry="2026-12-10",
            ts_event_ns=1_796_800_000_000_000_000,
            registry=None,
        )
        self.assertEqual(snap_noreg.strikes[0].call_id, "BFO:OPT:SENSEX:2026-12-10:84800:CE")

    def test_recorder_writes_separate_sensex_and_nifty_snapshot_shards_and_recovers_catalog(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rec = MarketRecorder(Path(tmp))
            ts = ist_datetime_to_ns(datetime(2026, 12, 9, 10, 0, 5, tzinfo=IST))
            n_snap = OptionChainSnapshotEvent(ts, "NIFTY", "2026-12-15", 25700.0, ())
            s_snap = OptionChainSnapshotEvent(ts, "SENSEX", "2026-12-10", 84000.0, ())
            n_path = rec.write_snapshot_shard(n_snap)
            s_path = rec.write_snapshot_shard(s_snap)
            self.assertNotEqual(n_path, s_path)
            self.assertTrue(n_path.name.startswith("nifty_option_chain-"))
            self.assertTrue(s_path.name.startswith("sensex_option_chain-"))
            self.assertEqual(load_archived_events(s_path)[0].underlying, "SENSEX")
            with sqlite3.connect(rec.catalog_path) as con:
                con.execute("DELETE FROM archive_files")
            self.assertEqual(rec.index_native_shards("2026-12-09", ts), 2)
            with sqlite3.connect(rec.catalog_path) as con:
                kinds = {r[0] for r in con.execute("SELECT stream_kind FROM archive_files").fetchall()}
            self.assertEqual(kinds, {"nifty_option_chain", "sensex_option_chain"})

    def test_feed_daemon_records_sensex_and_isolates_sensex_failures_from_nifty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False}),
                encoding="utf-8",
            )
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.write_text("#!/bin/sh\n", encoding="utf-8")

            n_opt = make_index_option("NIFTY", "2026-12-15", 25700, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            s_opt = _make_sensex_option("2026-12-10", 84000, OptionRight.CE, "BSE_FO|2")

            class FakeClock:
                def __init__(self) -> None:
                    self.t = 0.0

                def monotonic(self) -> float:
                    return self.t

                def sleep(self, sec: float) -> None:
                    self.t += max(sec, 1.0)

                def now(self, tz=None) -> datetime:
                    base = datetime(2026, 12, 9, 10, 0, 5, tzinfo=IST)
                    return datetime.fromtimestamp(base.timestamp() + self.t, tz=IST)

            # Case 1: Both NIFTY and SENSEX succeed
            clock = FakeClock()
            client = Mock()
            client.last_chain_validation = {}
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.side_effect = lambda key, sym: (
                [s_opt] if sym == "SENSEX" else [n_opt]
            )

            def fake_chain(key, sym, exp, ts_ns, registry=None, atm_window_strikes=10):
                now_ns = ist_datetime_to_ns(clock.now())
                if sym == "SENSEX":
                    self.assertEqual(atm_window_strikes, daemon.SENSEX_ATM_WINDOW_STRIKES)
                    return (
                        OptionChainSnapshotEvent(
                            now_ns, "SENSEX", exp, 84000.0, (OptionStrikeQuote(84000.0, s_opt.canonical_id, None),)
                        ),
                        [],
                    )
                return (
                    OptionChainSnapshotEvent(
                        now_ns, "NIFTY", exp, 25700.0, (OptionStrikeQuote(25700.0, n_opt.canonical_id, None),)
                    ),
                    [],
                )

            client.fetch_option_chain.side_effect = fake_chain
            fake_child = Mock()
            fake_child.poll.return_value = None
            fake_child.returncode = 0
            observed_keys = {}

            def capture_keys(path: Path, mapping: dict[str, str]) -> None:
                observed_keys.clear()
                observed_keys.update(mapping)
                path.write_text(json.dumps(mapping), encoding="utf-8")

            with (
                patch.object(daemon, "UpstoxV3Client", return_value=client),
                patch.object(daemon, "write_keys", side_effect=capture_keys),
                patch.object(daemon.subprocess, "Popen", return_value=fake_child),
                patch.object(daemon.time, "monotonic", side_effect=clock.monotonic),
                patch.object(daemon.time, "sleep", side_effect=clock.sleep),
                patch.object(daemon, "datetime") as dt_mod,
            ):
                dt_mod.now.side_effect = clock.now
                rc = daemon.run_daemon(root, duration_sec=65, top_equities=0, record_sensex=True)

            self.assertEqual(rc, 0)
            self.assertIn("BSE_INDEX|SENSEX", observed_keys)
            self.assertEqual(observed_keys["BSE_INDEX|SENSEX"], "BSE:IDX:SENSEX")
            self.assertIn("BSE_FO|2", observed_keys)
            self.assertEqual(observed_keys["BSE_FO|2"], s_opt.canonical_id)
            self.assertGreaterEqual(
                len(list((root / "data/archive").glob("date=*/sensex_option_chain-*.jsonl.gz"))), 1
            )
            st = json.loads((root / "data/runtime/feed-daemon-status.json").read_text(encoding="utf-8"))
            self.assertTrue(st["sensex_enabled"])
            self.assertFalse(st["sensex_degraded"])
            self.assertGreaterEqual(st["sensex_snapshots"], 1)

            # Case 2: SENSEX raises an error; NIFTY must still record cleanly!
            clock2 = FakeClock()
            client2 = Mock()
            client2.last_chain_validation = {}
            client2.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}

            def failing_contracts(key, sym):
                if sym == "SENSEX":
                    raise RuntimeError("simulated_bse_outage")
                return [n_opt]

            client2.fetch_option_contracts.side_effect = failing_contracts
            client2.fetch_option_chain.side_effect = lambda key, sym, exp, ts_ns, **kw: (
                OptionChainSnapshotEvent(
                    ist_datetime_to_ns(clock2.now()),
                    "NIFTY",
                    exp,
                    25700.0,
                    (OptionStrikeQuote(25700.0, n_opt.canonical_id, None),),
                ),
                [],
            )
            with (
                patch.object(daemon, "UpstoxV3Client", return_value=client2),
                patch.object(daemon.subprocess, "Popen", return_value=fake_child),
                patch.object(daemon.time, "monotonic", side_effect=clock2.monotonic),
                patch.object(daemon.time, "sleep", side_effect=clock2.sleep),
                patch.object(daemon, "datetime") as dt_mod2,
            ):
                dt_mod2.now.side_effect = clock2.now
                rc2 = daemon.run_daemon(root, duration_sec=65, top_equities=0, record_sensex=True)

            self.assertEqual(rc2, 0)
            st2 = json.loads((root / "data/runtime/feed-daemon-status.json").read_text(encoding="utf-8"))
            self.assertTrue(st2["sensex_degraded"])
            self.assertGreaterEqual(st2["snapshots"], 1)

    def test_sensex_calibration_python_vs_rust_parity_and_post_session_chained_replay(self) -> None:
        self.assertTrue(ENGINE_CLI.is_file(), f"Release binary missing: {ENGINE_CLI}")
        with tempfile.TemporaryDirectory() as tmp:
            fake_repo = Path(tmp) / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config/policy.json").write_bytes((REPO_ROOT / "config/policy.json").read_bytes())
            if (REPO_ROOT / "config/macro_events_calendar.json").is_file():
                (fake_repo / "config/macro_events_calendar.json").write_bytes(
                    (REPO_ROOT / "config/macro_events_calendar.json").read_bytes()
                )
            archive_root = fake_repo / "data/archive"

            # Wed Nov 18 (SENSEX 1-DTE) -> Thu Nov 19 (SENSEX 0-DTE expiry); NIFTY expiry Tue Nov 24
            day1 = _write_mixed_nifty_sensex_day(
                archive_root,
                "2026-11-18",
                nifty_expiry="2026-11-24",
                sensex_expiry="2026-11-19",
                include_entry_window=True,
            )
            day2 = _write_mixed_nifty_sensex_day(
                archive_root,
                "2026-11-19",
                nifty_expiry="2026-11-24",
                sensex_expiry="2026-11-19",
                include_entry_window=True,
            )

            # 1. Bit-exact Python vs Rust SENSEX calibration parity
            py_sx = calibrate_option_archive(
                archive_root,
                asof="2026-11-19",
                engine_path=ENGINE_CLI,
                fee_profile="kotak_api_zero",
                underlying="SENSEX",
            )
            day_scans = {
                "2026-11-18": run_rust_scan_archive_day(day1, "2026-11-19", ENGINE_CLI, max_workers=2),
                "2026-11-19": run_rust_scan_archive_day(day2, "2026-11-19", ENGINE_CLI, max_workers=2),
            }
            rs_sx = calibrate_option_archive_from_day_scans(
                archive_root,
                day_scans,
                asof="2026-11-19",
                engine_path=ENGINE_CLI,
                fee_profile="kotak_api_zero",
                underlying="SENSEX",
            )
            self.assertEqual(py_sx, rs_sx)
            self.assertEqual(py_sx["underlying"], "SENSEX")
            self.assertEqual(py_sx["exchange"], "BFO")
            self.assertEqual(py_sx["reference_1lot_defined_risk_condor"]["lot_size"], 20)
            self.assertTrue(py_sx["reference_1lot_defined_risk_condor"]["fits_index_fno_book"])
            self.assertGreater(py_sx["coverage"]["valid_option_ticks"], 0)
            self.assertEqual(py_sx["coverage"]["rejected_option_ticks"], 0)
            buckets = {row["bucket"] for row in py_sx["exploratory_spread_by_moneyness"]}
            self.assertEqual(
                buckets,
                {"ATM_0_250", "NEAR_OTM_300_700", "WING_800_1400", "FAR_WING_1500_PLUS"},
            )
            self.assertEqual(day_scans["2026-11-18"]["sensex_close"][1], 84000.0)

            # 2. NIFTY live_paper discovery & tailer completely ignore coexisting SENSEX shards
            n_exp, n_insts = _discover_day_expiry_and_instruments(day1, "2026-11-18")
            self.assertEqual(n_exp, "2026-11-24")
            self.assertTrue(all(i["canonical_id"].startswith("NFO:OPT:NIFTY:") for i in n_insts))
            tailer = ArchiveDayTailer(day1, "2026-11-18")
            tailer.drain_envelopes(drain_all=True)
            self.assertEqual(tailer.latest_expiry, "2026-11-24")
            self.assertAlmostEqual(tailer.latest_spot_price or 0.0, 25700.0)

            # 3. post-session-audit on Thu Nov 19 publishes SENSEX calibration + runs chained SENSEX NRML replay
            audit = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive_root,
                trade_date="2026-11-19",
                engine_path=ENGINE_CLI,
                max_workers=2,
            )
            self.assertEqual(audit["active_presets"], ["v5-1dte-overnight", "v2-0dte"])
            self.assertIn("sensex_fno_calibration_gate", audit)
            self.assertEqual(audit["sensex_fno_calibration_gate"]["underlying"], "SENSEX")
            self.assertEqual(audit["sensex_fno_calibration_gate"]["exchange"], "BFO")
            self.assertGreater(audit["sensex_fno_calibration_gate"]["session_snapshots_for_date"], 0)
            self.assertTrue((fake_repo / "data/research/sensex-fno-calibration-audit.json").is_file())

            # Chained SENSEX v5-sensex-1dte-overnight executed cleanly on Wed->Thu cycle!
            sx_rep = audit.get("durable_paper_replay_v5_sensex_1dte_overnight")
            self.assertIsNotNone(sx_rep)
            self.assertEqual(sx_rep["underlying"], "SENSEX")
            self.assertEqual(sx_rep["exchange"], "BFO")
            self.assertEqual(sx_rep["entry_date"], "2026-11-18")
            self.assertEqual(sx_rep["exit_date"], "2026-11-19")
            self.assertEqual(sx_rep["carried_overnight_positions"], 4)
            self.assertTrue(sx_rep["overnight_carry_verified"])
            self.assertEqual(sx_rep["fills_total"], 8)
            self.assertTrue(sx_rep["flat"])
            self.assertTrue(sx_rep["reconcile_clean"])
            self.assertTrue(sx_rep["journal_closed"])
            self.assertGreater(sx_rep["fees_2026_inr"], 0.0)
            self.assertGreater(sx_rep["net_pnl_inr"], 0.0)
            self.assertAlmostEqual(
                sx_rep["gross_pnl_inr"] - sx_rep["fees_2026_inr"],
                sx_rep["net_pnl_inr"],
                places=2,
            )

    def test_audit_regressions_isolation_corrupt_shard_prewarm_and_full_wal_parity(self) -> None:
        from daytrader.research.post_session_audit import (
            _day_has_option_chains,
            _day_has_sensex_option_chains,
            _day_is_sensex_expiry,
            _resolve_latest_option_day,
            _resolve_sensex_chained_nrml_entry_date,
        )

        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config/policy.json").write_bytes((REPO_ROOT / "config/policy.json").read_bytes())
            if (REPO_ROOT / "config/macro_events_calendar.json").exists():
                (fake_repo / "config/macro_events_calendar.json").write_bytes(
                    (REPO_ROOT / "config/macro_events_calendar.json").read_bytes()
                )
            archive_root = fake_repo / "data/archive"

            # 1. Pre-warmed SENSEX instruments.json with ZERO sensex_option_chain shards
            #    must NEVER trigger SENSEX chained replay or crash NIFTY post-session-audit.
            d_tue = _write_mixed_nifty_sensex_day(
                archive_root,
                "2026-11-17",
                nifty_expiry="2026-11-17",
                sensex_expiry="2026-11-19",
                sensex_spot=83500.0,
                include_entry_window=False,
                minutes=3,
            )
            d_wed = _write_mixed_nifty_sensex_day(
                archive_root,
                "2026-11-18",
                nifty_expiry="2026-11-24",
                sensex_expiry="2026-11-19",
                sensex_spot=84000.0,
                include_entry_window=True,
            )
            d_thu = _write_mixed_nifty_sensex_day(
                archive_root,
                "2026-11-19",
                nifty_expiry="2026-11-24",
                sensex_expiry="2026-11-19",
                sensex_spot=84000.0,
                include_entry_window=True,
            )

            # Bug 6: Non-expiry day returns False immediately via boundary probe
            self.assertFalse(_day_is_sensex_expiry(d_wed, "2026-11-18"))
            self.assertTrue(_day_is_sensex_expiry(d_thu, "2026-11-19"))

            # Bug 5: --full-wal (keep_wal=True) resolves exact same causal prior SENSEX close (83500.0) as fast mode
            audit_wal = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive_root,
                trade_date="2026-11-19",
                engine_path=ENGINE_CLI,
                max_workers=2,
                keep_wal=True,
            )
            sx_wal = audit_wal.get("durable_paper_replay_v5_sensex_1dte_overnight")
            self.assertIsNotNone(sx_wal)
            self.assertEqual(sx_wal["entry_causal_priors"]["prior_close_spot"], 83500.0)
            self.assertEqual(sx_wal["entry_causal_priors"]["last_prior_date"], "2026-11-17")
            self.assertEqual(sx_wal["carried_overnight_positions"], 4)

            # Bug 1: Remove all sensex_option_chain shards from Thu (keep pre-warmed instruments.json + NIFTY chains)
            for p in list(d_thu.glob("sensex_option_chain*.jsonl*")):
                p.unlink()
            self.assertFalse(_day_has_sensex_option_chains(d_thu))
            self.assertFalse(_day_is_sensex_expiry(d_thu, "2026-11-19"))
            self.assertIsNone(_resolve_sensex_chained_nrml_entry_date(archive_root, "2026-11-19", d_thu))

            # Bug 2 + Round 2: Drop BOTH a bad-header gzip AND a corrupt-deflate-payload gzip (triggers zlib.error!)
            (d_thu / "sensex_option_chain-99999999.jsonl.gz").write_bytes(b"\x1f\x8bcorrupt-truncated-gzip")
            valid_gz = bytearray(gzip.compress(b'{"event_type":"OptionChainSnapshotEvent","payload":{"underlying":"SENSEX"}}\n'))
            for idx in range(12, min(len(valid_gz) - 8, 24)):
                valid_gz[idx] ^= 0xFF
            (d_thu / "sensex_option_chain-99999998.jsonl.gz").write_bytes(bytes(valid_gz))
            self.assertFalse(_day_is_sensex_expiry(d_thu, "2026-11-19"))
            audit_fast_isolated = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive_root,
                trade_date="2026-11-19",
                engine_path=ENGINE_CLI,
                max_workers=2,
            )
            self.assertIsNone(audit_fast_isolated.get("durable_paper_replay_v5_sensex_1dte_overnight"))
            self.assertTrue(audit_fast_isolated["durable_paper_replay_v2_0dte"]["journal_closed"])

            audit_wal_isolated = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive_root,
                trade_date="2026-11-19",
                engine_path=ENGINE_CLI,
                max_workers=2,
                keep_wal=True,
            )
            self.assertIsNone(audit_wal_isolated.get("durable_paper_replay_v5_sensex_1dte_overnight"))
            self.assertTrue(audit_wal_isolated["durable_paper_replay_v2_0dte"]["journal_closed"])

            # Bug 4: A SENSEX-only day (zero NIFTY chains) must NOT be matched as a NIFTY option day
            d_sx_only = archive_root / "date=2026-11-20"
            d_sx_only.mkdir(parents=True)
            (d_sx_only / "sensex_option_chain-1.jsonl.gz").write_bytes(b"placeholder")
            self.assertFalse(_day_has_option_chains(d_sx_only))
            self.assertEqual(_resolve_latest_option_day(archive_root), "2026-11-19")

    def test_feed_daemon_isolates_sensex_persistence_failure_from_nifty(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "config").mkdir(parents=True)
            (root / "config/policy.json").write_text(
                json.dumps({"mode": "paper_only", "live_execution_enabled": False}),
                encoding="utf-8",
            )
            (root / "config/equity_universe.json").write_text(json.dumps({"symbols": []}), encoding="utf-8")
            fake_bin = root / "rust/target/release/daytrader-feed"
            fake_bin.parent.mkdir(parents=True)
            fake_bin.write_text("#!/bin/sh\n", encoding="utf-8")
            fake_bin.chmod(0o755)

            n_opt = make_index_option(
                underlying="NIFTY",
                expiry="2026-12-15",
                strike=25700.0,
                right=OptionRight.CE,
                lot_size=65,
                freeze_quantity=1800,
                exchange=Exchange.NFO,
                upstox_key="NSE_FO|1001",
            )
            s_opt = _make_sensex_option("2026-12-10", 84000.0, OptionRight.CE, "BSE_FO|2001")

            class FakeClock:
                def __init__(self) -> None:
                    self.t = 0.0
                    self.base = datetime(2026, 12, 9, 10, 0, 10, tzinfo=IST)

                def now(self, tz=None) -> datetime:
                    return self.base + timedelta(seconds=self.t)

                def monotonic(self) -> float:
                    return self.t

                def sleep(self, sec: float) -> None:
                    self.t += max(sec, 1.0)

            clock = FakeClock()
            client = Mock()
            client.last_chain_validation = {}
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.side_effect = lambda key, sym: (
                [s_opt] if sym == "SENSEX" else [n_opt]
            )
            client.fetch_option_chain.side_effect = lambda key, sym, exp, ts_ns, **kw: (
                OptionChainSnapshotEvent(
                    ist_datetime_to_ns(clock.now()),
                    sym,
                    exp,
                    84000.0 if sym == "SENSEX" else 25700.0,
                    (
                        OptionStrikeQuote(
                            strike=84000.0 if sym == "SENSEX" else 25700.0,
                            call_id=s_opt.canonical_id if sym == "SENSEX" else n_opt.canonical_id,
                            put_id=None,
                            call_ltp=350.0 if sym == "SENSEX" else 150.0,
                            put_ltp=0.0,
                            call_iv=15.0,
                            put_iv=0.0,
                            call_delta=0.5,
                            put_delta=0.0,
                        ),
                    ),
                ),
                [],
            )
            fake_child = Mock()
            fake_child.poll.return_value = None
            fake_child.wait.return_value = 0

            orig_write_snap = MarketRecorder.write_snapshot_shard

            def failing_sensex_write(self_rec, snapshot):
                if snapshot.underlying.upper() == "SENSEX":
                    raise OSError("simulated disk error on sensex shard")
                return orig_write_snap(self_rec, snapshot)

            with (
                patch.object(daemon, "UpstoxV3Client", return_value=client),
                patch.object(daemon.subprocess, "Popen", return_value=fake_child),
                patch.object(daemon.time, "monotonic", side_effect=clock.monotonic),
                patch.object(daemon.time, "sleep", side_effect=clock.sleep),
                patch.object(daemon, "datetime") as dt_mod,
                patch.object(MarketRecorder, "write_snapshot_shard", autospec=True, side_effect=failing_sensex_write),
            ):
                dt_mod.now.side_effect = clock.now
                rc = daemon.run_daemon(root, duration_sec=65, top_equities=0, record_sensex=True)

            self.assertEqual(rc, 0)
            status = json.loads((root / "data/runtime/feed-daemon-status.json").read_text(encoding="utf-8"))
            self.assertGreaterEqual(status["snapshots"], 1)
            self.assertEqual(status["sensex_snapshots"], 0)
            self.assertTrue(status["sensex_degraded"])
            day_dir = root / "data/archive/date=2026-12-09"
            self.assertTrue(list(day_dir.glob("nifty_option_chain-*.jsonl.gz")))


if __name__ == "__main__":
    unittest.main()
