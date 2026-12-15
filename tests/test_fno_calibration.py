"""Unit tests for live NIFTY option-chain calibration & readiness audit."""
from __future__ import annotations

import gzip
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.engine_cli import EngineCliNotFoundError, resolve_engine_cli
from daytrader.research.fno_calibration import calibrate_option_archive


class TestFnoCalibration(unittest.TestCase):
    def test_rejects_after_hours_zero_depth_and_insufficient_sessions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day_dir = root / "date=2026-11-25"
            day_dir.mkdir(parents=True)

            t_open = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 0, tzinfo=IST))
            t_after = ist_datetime_to_ns(datetime(2026, 11, 25, 16, 0, 0, tzinfo=IST))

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
            with gzip.open(day_dir / "nifty_option_chain.jsonl.gz", "wt") as fh:
                fh.write(json.dumps(snap) + "\n")

            ticks = [
                # Valid ATM option tick
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 650, "ask_qty": 650, "volume": 50000,
                    },
                },
                # Invalid zero-depth tick -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open + NS_PER_SEC,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 0, "ask_qty": 650, "volume": 50000,
                    },
                },
                # Invalid crossed tick -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open + 2 * NS_PER_SEC,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 96.0, "ask": 95.5, "bid_qty": 650, "ask_qty": 650, "volume": 50000,
                    },
                },
                # Invalid after-hours tick -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_after,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 650, "ask_qty": 650, "volume": 50000,
                    },
                },
            ]
            with gzip.open(day_dir / "nifty_option_ticks.jsonl.gz", "wt") as fh:
                for t in ticks:
                    fh.write(json.dumps(t) + "\n")

            rep = calibrate_option_archive(root)
            self.assertFalse(rep["live_execution_enabled"])
            self.assertFalse(rep["qualified_for_calibration"])
            self.assertEqual(rep["coverage"]["valid_option_ticks"], 1)
            self.assertEqual(rep["coverage"]["rejected_option_ticks"], 3)
            # Unqualified session must NOT pollute calibrated spread_by_moneyness; diagnostic stats live separately.
            self.assertEqual(len(rep["spread_by_moneyness"]), 0)
            self.assertEqual(len(rep["exploratory_spread_by_moneyness"]), 1)
            self.assertAlmostEqual(rep["exploratory_spread_by_moneyness"][0]["median_spread_inr"], 1.0, places=4)
            self.assertTrue(rep["reference_1lot_defined_risk_condor"]["fits_index_fno_book"])

    def test_rejects_non_finite_mispartitioned_non_nifty_empty_chain_and_sub_lot_depth(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day_dir = root / "date=2026-11-25"
            day_dir.mkdir(parents=True)

            t_open = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 0, tzinfo=IST))
            t_wrong_day = ist_datetime_to_ns(datetime(2026, 11, 26, 10, 0, 0, tzinfo=IST))

            chains = [
                # Non-dict envelope -> ignored
                "not_a_dict",
                # Non-dict payload -> ignored
                {"event_type": "OptionChainSnapshotEvent", "payload": "bad"},
                # BANKNIFTY snapshot -> ignored
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": t_open,
                        "underlying": "BANKNIFTY",
                        "expiry": "2026-11-26",
                        "spot_price": 52000.0,
                        "strikes": [
                            {
                                "strike": 52000.0,
                                "call_id": "NFO:OPT:BANKNIFTY:2026-11-26:52000:CE",
                                "put_id": "NFO:OPT:BANKNIFTY:2026-11-26:52000:PE",
                            }
                        ],
                    },
                },
                # Empty strikes -> ignored
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": t_open,
                        "underlying": "NIFTY",
                        "expiry": "2026-11-26",
                        "spot_price": 25500.0,
                        "strikes": [],
                    },
                },
                # Wrong-expiry strike option ID -> ignored
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": t_open,
                        "underlying": "NIFTY",
                        "expiry": "2026-11-26",
                        "spot_price": 25500.0,
                        "strikes": [
                            {
                                "strike": 25500.0,
                                "call_id": "NFO:OPT:NIFTY:2026-12-03:25500:CE",
                                "put_id": None,
                            }
                        ],
                    },
                },
                # Mispartitioned date (2026-11-26 inside date=2026-11-25) -> ignored
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": t_wrong_day,
                        "underlying": "NIFTY",
                        "expiry": "2026-11-26",
                        "spot_price": 25500.0,
                        "strikes": [
                            {
                                "strike": 25500.0,
                                "call_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                                "put_id": "NFO:OPT:NIFTY:2026-11-26:25500:PE",
                            }
                        ],
                    },
                },
                # Valid NIFTY snapshot at 10:00:00
                {
                    "event_type": "OptionChainSnapshotEvent",
                    "payload": {
                        "ts_event_ns": t_open,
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
                },
            ]
            with gzip.open(day_dir / "nifty_option_chain.jsonl.gz", "wt") as fh:
                for c in chains:
                    fh.write(json.dumps(c) + "\n")

            ticks = [
                # Non-dict envelope -> rejected
                "bad_envelope",
                # Non-dict payload -> rejected
                {"event_type": "TickEvent", "payload": 123},
                # NaN bid -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": float("nan"), "ask": 95.5, "bid_qty": 650, "ask_qty": 650,
                    },
                },
                # Inf ask -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open + NS_PER_SEC,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": float("inf"), "bid_qty": 650, "ask_qty": 650,
                    },
                },
                # Sub-lot depth (< 65) -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open + 2 * NS_PER_SEC,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 1, "ask_qty": 65,
                    },
                },
                # Mispartitioned date tick (2026-11-26 inside date=2026-11-25) -> rejected
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_wrong_day,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 650, "ask_qty": 650,
                    },
                },
                # Valid 1-lot executable tick (bid_qty=65, ask_qty=65) -> accepted
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_open + 3 * NS_PER_SEC,
                        "instrument_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                        "ltp": 95.0, "bid": 94.5, "ask": 95.5, "bid_qty": 65, "ask_qty": 65,
                    },
                },
            ]
            with gzip.open(day_dir / "nifty_option_ticks.jsonl.gz", "wt") as fh:
                for t in ticks:
                    fh.write(json.dumps(t) + "\n")

            rep = calibrate_option_archive(root, asof="2026-11-25", engine_path=resolve_engine_cli())
            self.assertEqual(rep["coverage"]["total_chain_snapshots"], 1)
            self.assertEqual(rep["coverage"]["valid_option_ticks"], 1)
            self.assertEqual(rep["coverage"]["rejected_option_ticks"], 6)
            self.assertEqual(rep["coverage"]["sessions_with_quote_minutes"]["2026-11-25"], 1)

            # Missing engine_path must fail clearly instead of silently falling back to Python math
            with self.assertRaises(EngineCliNotFoundError):
                calibrate_option_archive(root, asof="2026-11-25", engine_path=Path(td) / "missing-cli")

    def test_fee_profile_switches_reference_condor_charges_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "date=2026-11-25").mkdir(parents=True)
            cli = resolve_engine_cli()
            rep_z = calibrate_option_archive(root, asof="2026-11-25", engine_path=cli, fee_profile="zerodha_20")
            rep_k = calibrate_option_archive(root, asof="2026-11-25", engine_path=cli, fee_profile="kotak_api_zero")
            ref_z = rep_z["reference_1lot_defined_risk_condor"]
            ref_k = rep_k["reference_1lot_defined_risk_condor"]
            self.assertEqual(ref_z["fee_profile"], "zerodha_20")
            self.assertEqual(ref_k["fee_profile"], "kotak_api_zero")
            self.assertAlmostEqual(
                ref_z["estimated_2026_rt_fees_inr"] - ref_k["estimated_2026_rt_fees_inr"],
                188.80,
                places=1,
            )
            rep_default = calibrate_option_archive(root, asof="2026-11-25", engine_path=cli)
            self.assertEqual(rep_default["reference_1lot_defined_risk_condor"]["fee_profile"], "kotak_api_zero")
            for bad in ("bad_broker", "", False, 0):
                with self.assertRaises(ValueError):
                    calibrate_option_archive(root, asof="2026-11-25", engine_path=cli, fee_profile=bad)  # type: ignore[arg-type]

            from daytrader.domain.costs import resolve_policy_fee_profile

            self.assertEqual(resolve_policy_fee_profile({}), "zerodha_20")
            for bad_pol in ("", None, False, 0, "unknown"):
                with self.assertRaises(ValueError):
                    resolve_policy_fee_profile({"planned_fee_profile": bad_pol})
                with self.assertRaises(ValueError):
                    resolve_policy_fee_profile({"planned_fee_profile": bad_pol}, override="zerodha_20")


if __name__ == "__main__":
    unittest.main()
