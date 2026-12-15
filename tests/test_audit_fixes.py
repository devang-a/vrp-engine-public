"""Regression tests for archive corruption, causal spot/VIX, bar ordering, frozen policy hashes,
clock integer-nanosecond boundaries, and cockpit/ingestion safety invariants."""
from __future__ import annotations

import gzip
import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

from daytrader.cockpit.service import _sanitize_equity_curve, verify_cockpit_mutation_request
from daytrader.core.clock import (
    IST,
    ist_datetime_to_ns,
    ns_to_ist_date,
    ns_to_ist_dt,
    ns_to_ist_hms,
)
from daytrader.core.events import TickEvent
from daytrader.data.bar_builder import BarBuilder
from daytrader.data.recorder import MarketRecorder
from daytrader.research import walk_forward
from daytrader.research.fno_bhavcopy_v2 import load_causal_vix_open_by_date, load_spread_calibration
from daytrader.research.fno_calibration import calibrate_option_archive
from daytrader.research.forward_paper import (
    load_causal_nifty_priors,
    replay_archived_fno_day_through_journal,
)
from daytrader.research.friction import audit_archive, summarize

POLICY_PATH = Path(__file__).resolve().parents[1] / "config" / "policy.json"
ENGINE_PATH = Path(__file__).resolve().parents[1] / "rust" / "target" / "release" / "daytrader-cli"


class TestAuditFixes(unittest.TestCase):
    def test_h4_calibration_requires_quote_minutes_and_causal_spot_and_skips_tmp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day_dir = root / "date=2026-11-25"
            day_dir.mkdir(parents=True)
            t_early = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 20, 0, tzinfo=IST))
            t_late = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 0, tzinfo=IST))
            snap = {
                "event_type": "OptionChainSnapshotEvent",
                "payload": {
                    "ts_event_ns": t_late,
                    "underlying": "NIFTY",
                    "expiry": "2026-11-26",
                    "spot_price": 25500.0,
                    "strikes": [
                        {
                            "strike": 25500.0,
                            "call_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                            "put_id": "NFO:OPT:NIFTY:2026-11-26:25500:PE",
                            "call_ltp": 95.0,
                            "put_ltp": 90.0,
                            "call_iv": 14.0,
                            "put_iv": 15.0,
                        }
                    ],
                },
            }
            with gzip.open(day_dir / "nifty_option_chain-1.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(snap) + "\n")
            (day_dir / "nifty_option_chain-2.jsonl.gz.tmp").write_text("NOT_GZIP_PARTIAL", encoding="utf-8")
            tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_early,
                    "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                    "ltp": 95.0,
                    "bid": 94.5,
                    "ask": 95.5,
                    "bid_qty": 650,
                    "ask_qty": 650,
                    "volume": 5000,
                },
            }
            with gzip.open(day_dir / "ws_ticks-1.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(tick) + "\n")

            rep = calibrate_option_archive(root, asof="2026-11-25")
            self.assertEqual(rep["coverage"]["valid_option_ticks"], 0)
            self.assertEqual(rep["coverage"]["rejected_option_ticks"], 1)
            rep_prior = calibrate_option_archive(root, asof="2026-11-24")
            self.assertEqual(rep_prior["coverage"]["total_chain_snapshots"], 0)

    def test_h5_vix_loader_rejects_late_0924_bar(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            vix_dir = Path(td)
            t_late = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 24, 0, tzinfo=IST))
            row = {
                "event_type": "BarEvent",
                "payload": {
                    "instrument_id": "NSE:IDX:INDIAVIX",
                    "ts_close_ns": t_late,
                    "open": 15.2,
                    "close": 15.4,
                },
            }
            with gzip.open(vix_dir / "vix.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(row) + "\n")
            out = load_causal_vix_open_by_date(vix_dir)
            self.assertIsNone(out.get("2026-11-25", {}).get("vix_0915_open"))

    def test_h11_corrupt_shard_isolated_by_index_native_shards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day_dir = root / "date=2026-11-25"
            day_dir.mkdir(parents=True)
            (day_dir / "ws_ticks-bad.jsonl.gz").write_bytes(b"corrupt_gzip_bytes")
            with gzip.open(day_dir / "ws_ticks-good.jsonl.gz", "wt") as fh:
                fh.write('{"event_type":"TickEvent"}\n')
            rec = MarketRecorder(root)
            indexed = rec.index_native_shards("2026-11-25", 123456)
            self.assertEqual(indexed, 1)

    def test_m5_bar_builder_no_vwap_leak_and_stale_tick_ignored(self) -> None:
        bb = BarBuilder(interval_sec=60)
        t0 = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 15, 10, tzinfo=IST))
        t_next = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 16, 1, tzinfo=IST))
        self.assertIsNone(bb.on_tick(TickEvent(t0, "NSE:EQ:A", 100.0, 99.9, 100.1, volume=100)))
        closed = bb.on_tick(TickEvent(t_next, "NSE:EQ:A", 110.0, 109.9, 110.1, volume=200))
        self.assertIsNotNone(closed)
        assert closed is not None
        self.assertAlmostEqual(closed.vwap, 100.0, places=4)
        self.assertIsNone(bb.on_tick(TickEvent(t0, "NSE:EQ:A", 50.0, 49.9, 50.1, volume=300)))
        flushed = bb.flush_all()
        self.assertAlmostEqual(flushed[0].vwap, 105.0, places=4)

    def test_c1_m6_forward_paper_loads_native_ws_ticks_and_recorded_meta(self) -> None:
        if not ENGINE_PATH.exists():
            self.skipTest("Release daytrader-cli binary not built")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day_dir = root / "date=2026-11-25"
            day_dir.mkdir(parents=True)
            t_open = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 30, 0, tzinfo=IST))
            oid = "NFO:OPT:NIFTY:2026-11-26:25500:CE"
            (day_dir / "instruments.json").write_text(
                json.dumps(
                    [
                        {
                            "canonical_id": oid,
                            "exchange": "NFO",
                            "segment": "INDEX_OPTION",
                            "symbol": "NIFTY_2026-11-26_25500_CE",
                            "tick_size": 5.0,  # paise -> defensively normalized to 0.05
                            "lot_size": 75,  # recorded lot size must override inferred 65
                            "freeze_quantity": 1800,
                            "underlying": "NIFTY",
                            "expiry": "2026-11-26",
                            "strike": 25500.0,
                            "right": "CE",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_open,
                    "instrument_id": oid,
                    "ltp": 95.0,
                    "bid": 94.5,
                    "ask": 95.5,
                    "bid_qty": 750,
                    "ask_qty": 750,
                    "volume": 5000,
                    "oi": 10000,
                },
            }
            with gzip.open(day_dir / "ws_ticks-123-000000.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(tick) + "\n")
                fh.write(json.dumps(tick) + "\n")  # duplicate must be deduplicated
            (day_dir / "ws_ticks-123-000001.jsonl.gz.tmp").write_text("INCOMPLETE", encoding="utf-8")
            snap = {
                "event_type": "OptionChainSnapshotEvent",
                "payload": {
                    "ts_event_ns": t_open,
                    "underlying": "NIFTY",
                    "expiry": "2026-11-26",
                    "spot_price": 25500.0,
                    "strikes": [
                        {
                            "strike": 25500.0,
                            "call_id": oid,
                            "put_id": None,
                            "call_ltp": 95.0,
                            "put_ltp": 0.0,
                            "call_iv": 15.0,
                            "put_iv": 0.0,
                            "call_delta": 0.5,
                            "put_delta": 0.0,
                        }
                    ],
                },
            }
            with gzip.open(day_dir / "nifty_option_chain-1.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(snap) + "\n")

            work = root / "work"
            res = replay_archived_fno_day_through_journal(ENGINE_PATH, POLICY_PATH, day_dir, work)
            cov = res["quote_coverage"]
            self.assertEqual(cov["native_tick_shards"], 1)
            self.assertEqual(cov["option_ticks_loaded"], 1)
            self.assertEqual(cov["executable_option_ticks"], 1)
            self.assertTrue(cov["used_recorded_instruments_meta"])
            spec = json.loads((work / "spec-fno-2026-11-25.json").read_text(encoding="utf-8"))
            self.assertEqual(spec["instruments"][0]["lot_size"], 75)
            self.assertEqual(spec["instruments"][0]["tick_size"], 500)

    def test_audit_h4_spot_tick_priors_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for idx, (dstr, px) in enumerate(
                [("2026-11-23", 25400.0), ("2026-11-24", 25550.0), ("2026-11-25", 25600.0)]
            ):
                ddir = root / f"date={dstr}"
                ddir.mkdir(parents=True)
                ts = ist_datetime_to_ns(datetime(2026, 11, 23 + idx, 15, 29, 0, tzinfo=IST))
                with gzip.open(ddir / "ws_ticks-1-000000.jsonl.gz", "wt") as fh:
                    fh.write(
                        json.dumps(
                            {
                                "event_type": "TickEvent",
                                "payload": {
                                    "ts_event_ns": ts,
                                    "instrument_id": "NSE:IDX:NIFTY50",
                                    "ltp": px,
                                },
                            }
                        )
                        + "\n"
                    )
            priors = load_causal_nifty_priors([root], "2026-11-25")
            self.assertAlmostEqual(priors["prior_close_spot"], 25550.0)
            self.assertFalse(priors["missing_prior_close"])

    def test_audit_m4_m5_causal_chain_join_qualified_calibration_and_strict_0915_vix(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ddir = root / "archive" / "date=2026-11-25"
            ddir.mkdir(parents=True)
            oid = "NFO:OPT:NIFTY:2026-11-26:25500:CE"
            t_tick = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 1, tzinfo=IST))
            t_snap_later = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 50, tzinfo=IST))
            with gzip.open(ddir / "nifty_option_chain-1.jsonl.gz", "wt") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "OptionChainSnapshotEvent",
                            "payload": {"ts_event_ns": t_snap_later, "spot_price": 25500.0, "strikes": []},
                        }
                    )
                    + "\n"
                )
            with gzip.open(ddir / "ws_ticks-1-000000.jsonl.gz", "wt") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_tick,
                                "instrument_id": oid,
                                "ltp": 90.0,
                                "bid": 89.5,
                                "ask": 90.5,
                                "bid_qty": 650,
                                "ask_qty": 650,
                            },
                        }
                    )
                    + "\n"
                )
            cal = calibrate_option_archive(root / "archive")
            self.assertFalse(cal["qualified_for_calibration"])
            self.assertEqual(cal["spread_by_moneyness"], [])
            self.assertEqual(cal["exploratory_spread_by_moneyness"], [])
            cal_path = root / "cal.json"
            cal_path.write_text(json.dumps(cal), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_spread_calibration(cal_path)

            vix_dir = root / "vix"
            vix_dir.mkdir()
            t_0919 = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 19, 0, tzinfo=IST))
            t_0920 = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 20, 0, tzinfo=IST))
            with gzip.open(vix_dir / "2026-11-25.jsonl.gz", "wt") as fh:
                fh.write(
                    json.dumps(
                        {
                            "ts_open_ns": t_0919,
                            "ts_close_ns": t_0920,
                            "open": 14.0,
                            "high": 14.5,
                            "low": 13.8,
                            "close": 14.2,
                        }
                    )
                    + "\n"
                )
            self.assertEqual(load_causal_vix_open_by_date(vix_dir), {})

    def test_walk_forward_frozen_policy_sha256_enforcement(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            (repo / "config").mkdir(parents=True)
            (repo / "config" / "policy.json").write_bytes(POLICY_PATH.read_bytes())
            bin_dir = repo / "rust" / "target" / "release"
            bin_dir.mkdir(parents=True)
            (bin_dir / "daytrader-cli").write_bytes(b"fake-binary")
            arch = root / "arch"
            arch.mkdir()
            (arch / "backfill-summary.json").write_text('{"failed_chunks":0,"empty_chunks":0}', encoding="utf-8")
            (arch / "cohort.json").write_text("[]", encoding="utf-8")
            (arch / "d.jsonl").write_text("{}", encoding="utf-8")
            out = root / "out"
            captured_env: dict[str, str] = {}

            def fake_run(cmd, capture_output=True, text=True, env=None):
                del cmd, capture_output, text
                captured_env.update(env or {})
                return mock.Mock(returncode=0, stdout=json.dumps({"policy_sha256": "0" * 64}), stderr="")

            with mock.patch.dict(os.environ, {"DAYTRADER_POLICY_PATH": "/tmp/rogue-policy.json"}):
                with mock.patch.object(walk_forward.subprocess, "run", side_effect=fake_run):
                    with self.assertRaises(RuntimeError) as ctx:
                        walk_forward.run_walk_forward(repo, arch, out, 2, 1, 1)
            self.assertIn("policy_sha256 mismatch", str(ctx.exception))
            self.assertEqual(captured_env.get("DAYTRADER_POLICY_PATH"), str((out / "frozen-policy.json").resolve()))

    def test_cockpit_svg_date_sanitization_and_loopback_origin_guard(self) -> None:
        safe = _sanitize_equity_curve(
            [
                {"date": "2026-11-25", "equity": 100500.0},
                {"date": '2026-11-26"><script>alert(1)</script>', "equity": 101000.0},
            ]
        )
        self.assertEqual(len(safe), 1)
        self.assertEqual(safe[0]["date"], "2026-11-25")
        self.assertIsNone(
            verify_cockpit_mutation_request("127.0.0.1", 8765, "http://127.0.0.1:8765", "tok", "tok")
        )
        self.assertIsNotNone(
            verify_cockpit_mutation_request("127.0.0.1", 8765, "http://127.0.0.1.evil.com:8765", "tok", "tok")
        )
        self.assertIsNotNone(
            verify_cockpit_mutation_request("evil.example", 8765, "http://127.0.0.1:8765", "tok", "tok")
        )

    def test_bar_builder_drops_same_minute_out_of_order_tick_and_regressed_volume(self) -> None:
        bb = BarBuilder(interval_sec=60)
        t_50 = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 50, tzinfo=IST))
        t_10 = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 10, tzinfo=IST))
        t_55 = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 55, tzinfo=IST))
        bb.on_tick(TickEvent(t_50, "NSE:EQ:A", 100.0, 99.9, 100.1, 100, 100, 5000))
        bb.on_tick(TickEvent(t_10, "NSE:EQ:A", 90.0, 89.9, 90.1, 100, 100, 4000))  # late -> dropped!
        bb.on_tick(TickEvent(t_55, "NSE:EQ:A", 101.0, 100.9, 101.1, 100, 100, 4900))  # regressed vol -> delta 0
        bars = bb.flush_all()
        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0].low, 100.0)
        self.assertEqual(bars[0].close, 101.0)
        self.assertEqual(bars[0].volume, 5000)

    def test_clock_integer_nanosecond_boundaries(self) -> None:
        # Verify exact integer nanosecond conversions at -1ns, exact, and +1ns across
        # both session cutoff (15:10:00 IST) and midnight date rollover (00:00:00 IST).
        t_1510 = ist_datetime_to_ns(datetime(2026, 11, 25, 15, 10, 0, tzinfo=IST))
        self.assertEqual(ns_to_ist_hms(t_1510 - 1), "15:09:59")
        self.assertEqual(ns_to_ist_hms(t_1510), "15:10:00")
        self.assertEqual(ns_to_ist_hms(t_1510 + 1), "15:10:00")
        self.assertEqual(ns_to_ist_dt(t_1510 - 1).microsecond, 999_999)
        self.assertEqual(ns_to_ist_dt(t_1510).microsecond, 0)
        self.assertEqual(ns_to_ist_dt(t_1510 + 1).microsecond, 0)

        t_midnight = ist_datetime_to_ns(datetime(2026, 11, 26, 0, 0, 0, tzinfo=IST))
        self.assertEqual(ns_to_ist_date(t_midnight - 1), "2026-11-25")
        self.assertEqual(ns_to_ist_hms(t_midnight - 1), "23:59:59")
        self.assertEqual(ns_to_ist_date(t_midnight), "2026-11-26")
        self.assertEqual(ns_to_ist_hms(t_midnight), "00:00:00")
        self.assertEqual(ns_to_ist_date(t_midnight + 1), "2026-11-26")
        self.assertEqual(ns_to_ist_hms(t_midnight + 1), "00:00:00")

    def test_slice_b_friction_rejects_malformed_non_finite_numeric_id_and_corrupt_shards(self) -> None:
        t_ok = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 55, tzinfo=IST))
        t_other_day = ist_datetime_to_ns(datetime(2026, 11, 26, 10, 0, 55, tzinfo=IST))

        rep = summarize(
            [
                "not_a_dict",
                {"instrument_id": 12345, "ts_event_ns": t_ok, "bid": 100.0, "ask": 100.1, "bid_qty": 10, "ask_qty": 10},
                {
                    "instrument_id": "NSE:EQ:SBIN",
                    "ts_event_ns": t_ok,
                    "ltp": float("nan"),
                    "bid": 100.0,
                    "ask": 100.1,
                    "bid_qty": 10,
                    "ask_qty": 10,
                },
                {
                    "instrument_id": "NSE:EQ:SBIN",
                    "ts_event_ns": t_ok,
                    "ltp": 100.05,
                    "bid": float("inf"),
                    "ask": 100.1,
                    "bid_qty": 10,
                    "ask_qty": 10,
                },
                {
                    "instrument_id": "NSE:EQ:SBIN",
                    "ts_event_ns": t_ok,
                    "ltp": 100.05,
                    "bid": 100.0,
                    "ask": 100.1,
                    "bid_qty": 10,
                    "ask_qty": 10,
                },
            ],
            "2026-11-25",
        )
        self.assertEqual(rep["rejected"]["malformed_tick"], 2)
        self.assertEqual(rep["rejected"]["invalid_locked_or_empty_depth"], 2)
        self.assertEqual(len(rep["sessions"]), 1)
        self.assertEqual(rep["sessions"][0]["covered_minutes"], 1)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            d = root / "date=2026-11-25"
            d.mkdir(parents=True)

            (d / "ws_ticks-trunc.jsonl.gz").write_bytes(b"\x1f\x8b\x08\x00truncated")

            with gzip.open(d / "ws_ticks-badjson.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "instrument_id": "NSE:EQ:SBIN",
                                "ts_event_ns": t_ok,
                                "ltp": 100.05,
                                "bid": 100.0,
                                "ask": 100.1,
                                "bid_qty": 10,
                                "ask_qty": 10,
                            },
                        }
                    )
                    + "\n"
                )
                fh.write("{corrupt_json\n")

            with gzip.open(d / "ws_ticks-wrongday.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "instrument_id": "NSE:EQ:TCS",
                                "ts_event_ns": t_other_day,
                                "ltp": 4000.0,
                                "bid": 3999.0,
                                "ask": 4001.0,
                                "bid_qty": 10,
                                "ask_qty": 10,
                            },
                        }
                    )
                    + "\n"
                )

            aud = audit_archive(root, "2026-11-25")
            self.assertFalse(aud["measurement_ready"])
            self.assertEqual(len(aud["unreadable_or_mispartitioned_shards"]), 3)
            self.assertEqual(aud["sessions"], [])


if __name__ == "__main__":
    unittest.main()
