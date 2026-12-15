"""End-to-end test for Python -> Rust durable SQLite PaperSession driver."""
from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.research.forward_paper import (
    _fixed_price_scaled,
    build_session_spec,
    run_durable_bar_session,
)

ENGINE = Path(__file__).resolve().parents[1] / "rust" / "target" / "release" / "daytrader-cli"
POLICY = Path(__file__).resolve().parents[1] / "config" / "policy.json"


class TestForwardPaperDriver(unittest.TestCase):
    def test_offline_batch_mode_matches_default_single_commit_and_idempotency(self) -> None:
        if not ENGINE.exists():
            self.skipTest("Release daytrader-cli binary not built")
        with tempfile.TemporaryDirectory() as td:
            work = Path(td)
            spec = build_session_spec(
                session_id="test-batch-2026-11-25",
                session_date="2026-11-25",
                engine_path=ENGINE,
                model_spec={"strategy": "unit_test_batch"},
                policy_path=POLICY,
                instruments=[
                    {
                        "canonical_id": "NSE:EQ:ICICIBANK",
                        "symbol": "ICICIBANK",
                        "isin": "INE090A01021",
                        "tick_size": 0.05,
                        "lot_size": 1,
                    }
                ],
                market_mode="minute_bars",
                purpose="synthetic_test",
            )
            spec_path = work / "spec.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")

            t0 = ist_datetime_to_ns(datetime(2026, 11, 25, 10, 0, 0, tzinfo=IST))
            envelopes = []
            for i in range(6):
                t_open = t0 + i * 60 * NS_PER_SEC
                t_close = t_open + 60 * NS_PER_SEC
                envelopes.append(
                    {
                        "input_id": f"b-{i+1}",
                        "observed_ns": t_close,
                        "input": {
                            "kind": "bar",
                            "data": {
                                "ts_open_ns": t_open,
                                "ts_close_ns": t_close,
                                "instrument_id": "NSE:EQ:ICICIBANK",
                                "interval_sec": 60,
                                "open": _fixed_price_scaled(100.0 + i * 0.1),
                                "high": _fixed_price_scaled(101.0 + i * 0.1),
                                "low": _fixed_price_scaled(99.5 + i * 0.1),
                                "close": _fixed_price_scaled(100.5 + i * 0.1),
                                "volume": 50000,
                                "vwap": _fixed_price_scaled(100.2 + i * 0.1),
                                "oi": 0,
                            },
                        },
                    }
                )
            envelopes.append(
                {
                    "input_id": "stop-final",
                    "observed_ns": t0 + 7 * 60 * NS_PER_SEC,
                    "input": {"kind": "stop"},
                }
            )

            db_single = work / "single.sqlite"
            db_batch = work / "batch.sqlite"
            r_single = run_durable_bar_session(ENGINE, db_single, spec_path, envelopes, offline_batch_size=1)
            self.assertEqual(r_single["submitted_count"], len(envelopes))
            self.assertEqual(r_single["duplicates"], 0)
            self.assertTrue(r_single["verified_latest"]["closed"])
            self.assertTrue(r_single["verified_latest"]["report"]["reconcile_clean"])

            # Re-submitting exact same envelopes to single-commit journal must be 100% idempotent
            r_single_dup = run_durable_bar_session(ENGINE, db_single, spec_path, envelopes, offline_batch_size=1)
            self.assertEqual(r_single_dup["submitted_count"], len(envelopes))
            self.assertEqual(r_single_dup["duplicates"], len(envelopes))
            self.assertTrue(r_single_dup["verified_latest"]["closed"])
            self.assertEqual(r_single_dup["verified_latest"], r_single["verified_latest"])

            # Simulate crash-restart with overlapping duplicate in batched mode (batch size 3)
            r_b1 = run_durable_bar_session(
                ENGINE, db_batch, spec_path, envelopes[:4], offline_batch_size=3, verify=False
            )
            r_b2 = run_durable_bar_session(
                ENGINE, db_batch, spec_path, envelopes[3:], offline_batch_size=3, verify=True
            )
            self.assertEqual(r_b1["submitted_count"], 4)
            self.assertEqual(r_b1["duplicates"], 0)
            self.assertEqual(r_b2["submitted_count"], 4)
            self.assertEqual(r_b2["duplicates"], 1)
            self.assertEqual(r_single["verified_latest"], r_b2["verified_latest"])

            # Full re-submission in batched mode must also be 100% idempotent
            r_b_dup = run_durable_bar_session(ENGINE, db_batch, spec_path, envelopes, offline_batch_size=3)
            self.assertEqual(r_b_dup["duplicates"], len(envelopes))
            self.assertEqual(r_b_dup["verified_latest"], r_single["verified_latest"])

    def test_causal_nifty_seed_closes_never_leak_future_dates(self) -> None:
        from daytrader.research.forward_paper import export_causal_nifty_closes, load_causal_nifty_priors

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            seed_path = tmp / "nifty-daily-closes.json"
            seed_path.write_text(
                json.dumps(
                    {
                        "kind": "causal_nifty_daily_closes",
                        "closes": {
                            "2026-11-16": 25000.0,
                            "2026-11-17": 25100.0,
                            "2026-11-18": 25200.0,
                            "2026-11-19": 25150.0,
                            "2026-11-20": 25300.0,
                            "2026-11-23": 25400.0,
                            "2026-11-25": 25500.0,
                            "2026-11-26": 29999.0,  # same-day: MUST NOT leak into 2026-11-26 priors
                            "2026-11-27": 31000.0,  # future: MUST NOT leak
                        },
                    }
                ),
                encoding="utf-8",
            )
            priors = load_causal_nifty_priors([tmp / "empty-archive"], "2026-11-26", seed_closes_path=seed_path)
            self.assertEqual(priors["prior_close_spot"], 25500.0)
            self.assertEqual(priors["last_prior_date"], "2026-11-25")
            self.assertEqual(priors["prior_sessions_used"], 7)
            self.assertIsNotNone(priors["trailing_rv_pct"])

            exported = export_causal_nifty_closes(
                [tmp / "empty-archive"],
                tmp / "exported.json",
                through_date="2026-11-25",
                existing_seed_path=seed_path,
            )
            self.assertEqual(exported["last_date"], "2026-11-25")
            self.assertNotIn("2026-11-26", exported["closes"])

    def test_streaming_fno_day_prepare_matches_in_memory_bit_for_bit(self) -> None:
        import gzip
        from daytrader.research.forward_paper import (
            prepare_archived_fno_day,
            prepare_archived_fno_day_streaming,
            write_envelopes_jsonl,
        )

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            day_dir = tmp / "date=2026-11-26"
            day_dir.mkdir()
            t0 = ist_datetime_to_ns(datetime(2026, 11, 26, 9, 20, 0, tzinfo=IST))
            tick_a = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t0 + 2_000_000_000,
                    "instrument_id": "NFO:OPT:NIFTY:2026-12-01:26000:CE",
                    "ltp": 120.5,
                    "bid": 120.0,
                    "ask": 121.0,
                    "bid_qty": 325,
                    "ask_qty": 325,
                    "volume": 1000,
                    "oi": 5000,
                },
            }
            tick_b = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t0 + 1_000_000_000,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 25860.0,
                    "bid": 0.0,
                    "ask": 0.0,
                    "bid_qty": 0,
                    "ask_qty": 0,
                    "volume": 0,
                    "oi": 0,
                },
            }
            # Include out-of-order + exact duplicate tick to verify multi-chunk external merge & dedupe
            with gzip.open(day_dir / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
                for row in (tick_a, tick_b, tick_a):
                    fh.write(json.dumps(row) + "\n")
            chain = {
                "event_type": "OptionChainSnapshotEvent",
                "payload": {
                    "ts_event_ns": t0 + 1_000_000_000,
                    "underlying": "NIFTY",
                    "expiry": "2026-12-01",
                    "spot_price": 25860.0,
                    "strikes": [
                        {
                            "strike": 26000.0,
                            "call_id": "NFO:OPT:NIFTY:2026-12-01:26000:CE",
                            "put_id": "NFO:OPT:NIFTY:2026-12-01:26000:PE",
                            "call_ltp": 120.5,
                            "put_ltp": 115.0,
                            "call_iv": 0.14,
                            "put_iv": 0.15,
                            "call_delta": 0.45,
                            "put_delta": -0.55,
                        }
                    ],
                },
            }
            with gzip.open(day_dir / "nifty_option_chain-1.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(chain) + "\n")

            mem = prepare_archived_fno_day(day_dir)
            mem_p1 = tmp / "mem1.jsonl"
            mem_p2 = tmp / "mem2.jsonl"
            mid = mem.events_total // 2
            write_envelopes_jsonl(mem_p1, mem.envelopes[:mid])
            write_envelopes_jsonl(mem_p2, mem.envelopes[mid - 1 :])

            stream_out = tmp / "stream"
            stream_meta, (st_p1, st_p2) = prepare_archived_fno_day_streaming(
                day_dir, stream_out, simulate_mid_session_restart=True, chunk_size=2
            )
            self.assertEqual(stream_meta.events_total, mem.events_total)
            self.assertEqual(stream_meta.instruments, mem.instruments)
            self.assertEqual(stream_meta.quote_coverage, mem.quote_coverage)
            self.assertEqual(st_p1.read_text(encoding="utf-8"), mem_p1.read_text(encoding="utf-8"))
            self.assertEqual(st_p2.read_text(encoding="utf-8"), mem_p2.read_text(encoding="utf-8"))

            # Verify bounded merge fan-in (max_merge_fanin=2) matches byte-for-byte
            stream_out_fanin = tmp / "stream_fanin"
            stream_meta_f, (st_f1, st_f2) = prepare_archived_fno_day_streaming(
                day_dir,
                stream_out_fanin,
                simulate_mid_session_restart=True,
                chunk_size=1,
                max_merge_fanin=2,
            )
            self.assertEqual(stream_meta_f.events_total, mem.events_total)
            self.assertEqual(st_f1.read_text(encoding="utf-8"), mem_p1.read_text(encoding="utf-8"))
            self.assertEqual(st_f2.read_text(encoding="utf-8"), mem_p2.read_text(encoding="utf-8"))

            # Verify malformed optional IV on a discarded duplicate tick matches legacy loader
            bad_dup = json.loads(json.dumps(tick_a))
            bad_dup["payload"]["iv"] = "NOT_A_FLOAT"
            # Also verify -0.0 vs 0.0 float dedupe matches Python numeric tuple equality
            neg_zero_dup = json.loads(json.dumps(tick_b))
            neg_zero_dup["payload"]["bid"] = "-0.0"
            with gzip.open(day_dir / "ws_ticks-0002.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(bad_dup) + "\n")
                fh.write(json.dumps(neg_zero_dup) + "\n")
            mem_dup = prepare_archived_fno_day(day_dir)
            stream_out_dup = tmp / "stream_dup"
            stream_meta_dup, (sd1, sd2) = prepare_archived_fno_day_streaming(
                day_dir, stream_out_dup, simulate_mid_session_restart=True, chunk_size=2
            )
            self.assertEqual(stream_meta_dup.events_total, mem_dup.events_total)
            self.assertEqual(sd1.read_text(encoding="utf-8"), mem_p1.read_text(encoding="utf-8"))
            self.assertEqual(sd2.read_text(encoding="utf-8"), mem_p2.read_text(encoding="utf-8"))

    def test_mispartitioned_rows_and_truncated_shards_never_leak_into_causal_priors(self) -> None:
        import gzip
        from daytrader.research.forward_paper import export_causal_nifty_closes, load_causal_nifty_priors

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            arch = tmp / "archive"
            d25 = arch / "date=2026-11-25"
            d25.mkdir(parents=True)
            # Valid 2026-11-25 tick
            t_valid = ist_datetime_to_ns(datetime(2026, 11, 25, 15, 25, 0, tzinfo=IST))
            # Mispartitioned 2026-11-27 future tick stored under date=2026-11-25!
            t_future = ist_datetime_to_ns(datetime(2026, 11, 27, 15, 29, 0, tzinfo=IST))
            with gzip.open(d25 / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_valid,
                                "instrument_id": "NSE:IDX:NIFTY50",
                                "ltp": 25800.0,
                            },
                        }
                    )
                    + "\n"
                )
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_future,
                                "instrument_id": "NSE:IDX:NIFTY50",
                                "ltp": 29999.0,
                            },
                        }
                    )
                    + "\n"
                )
            # Truncated gzip shard with a higher valid price before corruption -> MUST be rejected atomically
            good_gz = gzip.compress(
                (
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_valid + 60 * NS_PER_SEC,
                                "instrument_id": "NSE:IDX:NIFTY50",
                                "ltp": 26500.0,
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            (d25 / "ws_ticks-0002.jsonl.gz").write_bytes(good_gz[:-10])

            # Malformed trailing JSON line AND JSON null row -> whole shard MUST be rejected without raising
            with gzip.open(d25 / "ws_ticks-0003.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_valid + 120 * NS_PER_SEC,
                                "instrument_id": "NSE:IDX:NIFTY50",
                                "ltp": 26750.0,
                            },
                        }
                    )
                    + "\n{broken-json\n"
                )
            with gzip.open(d25 / "ws_ticks-0004.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "event_type": "TickEvent",
                            "payload": {
                                "ts_event_ns": t_valid + 180 * NS_PER_SEC,
                                "instrument_id": "NSE:IDX:NIFTY50",
                                "ltp": 26850.0,
                            },
                        }
                    )
                    + "\nnull\n"
                )

            priors = load_causal_nifty_priors([arch], "2026-11-26")
            self.assertEqual(priors["prior_close_spot"], 25800.0)
            self.assertEqual(priors["last_prior_date"], "2026-11-25")

            # Rolling seed preservation: re-exporting through 2026-11-25 preserves newer 2026-11-26 entry
            seed_path = tmp / "nifty-daily-closes.json"
            seed_path.write_text(
                json.dumps(
                    {
                        "kind": "causal_nifty_daily_closes",
                        "closes": {
                            "2026-11-24": 25700.0,
                            "2026-11-26": 25900.0,
                            "not-a-date": 100.0,
                            "2026-11-23": float("nan"),
                        },
                    }
                ),
                encoding="utf-8",
            )
            updated = export_causal_nifty_closes(
                [arch],
                seed_path,
                through_date="2026-11-25",
                existing_seed_path=seed_path,
                preserve_newer_seed_entries=True,
            )
            self.assertEqual(updated["closes"]["2026-11-25"], 25800.0)
            self.assertEqual(updated["closes"]["2026-11-26"], 25900.0)
            self.assertNotIn("not-a-date", updated["closes"])
            self.assertNotIn("2026-11-23", updated["closes"])

    def test_cli_rejects_offline_flags_on_live_stdin_and_invalid_batch_size(self) -> None:
        import subprocess

        if not ENGINE.exists():
            self.skipTest("Release daytrader-cli binary not built")
        with tempfile.TemporaryDirectory() as td:
            work = Path(td)
            spec = build_session_spec(
                session_id="test-stdin-guard",
                session_date="2026-11-25",
                engine_path=ENGINE,
                model_spec={"strategy": "unit_test"},
                policy_path=POLICY,
                instruments=[
                    {
                        "canonical_id": "NSE:EQ:ICICIBANK",
                        "symbol": "ICICIBANK",
                        "isin": "INE090A01021",
                        "tick_size": 0.05,
                        "lot_size": 1,
                    }
                ],
                market_mode="minute_bars",
                purpose="synthetic_test",
            )
            spec_path = work / "spec.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            db_path = work / "session.sqlite"

            for extra_flags in (["--offline-batch-size", "2"], ["--summary-only"]):
                res = subprocess.run(
                    [str(ENGINE), "paper-session", str(db_path), str(spec_path), *extra_flags],
                    input="",
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(res.returncode, 0, f"Expected failure for stdin with {extra_flags}")
                self.assertIn("not live stdin", res.stderr)
                # Guard must run BEFORE creating any SQLite database or writer lock!
                self.assertFalse(db_path.exists())
                self.assertFalse(db_path.with_suffix(".lock").exists())

            with self.assertRaises(ValueError):
                run_durable_bar_session(ENGINE, db_path, spec_path, [], offline_batch_size=0)

    def test_streaming_and_in_memory_ignore_malformed_rows_and_out_of_session_dates(self) -> None:
        import gzip
        from daytrader.research.forward_paper import (
            prepare_archived_fno_day,
            prepare_archived_fno_day_streaming,
            write_envelopes_jsonl,
        )

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            day_dir = tmp / "date=2026-11-26"
            day_dir.mkdir()
            t_in_session = ist_datetime_to_ns(datetime(2026, 11, 26, 9, 20, 0, tzinfo=IST))
            t_next_day = ist_datetime_to_ns(datetime(2026, 11, 27, 9, 20, 0, tzinfo=IST))
            valid_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_in_session,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 25860.0,
                    "bid": 0.0,
                    "ask": 0.0,
                    "bid_qty": 0,
                    "ask_qty": 0,
                    "volume": 0,
                    "oi": 0,
                },
            }
            valid_opt_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_in_session + 2_000_000_000,
                    "instrument_id": "NFO:OPT:NIFTY:2026-12-01:26000:CE",
                    "ltp": 120.5,
                    "bid": 120.0,
                    "ask": 121.0,
                    "bid_qty": 325,
                    "ask_qty": 325,
                    "volume": 1000,
                    "oi": 5000,
                    "iv": [],  # malformed optional greek -> coerced cleanly to None
                    "delta": "nan",  # non-finite optional greek -> coerced cleanly to None
                },
            }
            # Final in-range nanosecond of IST session day (23:59:59.999999999) MUST be admitted
            t_last_ns = ist_datetime_to_ns(datetime(2026, 11, 26, 23, 59, 59, tzinfo=IST)) + NS_PER_SEC - 1
            last_ns_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_last_ns,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 25861.0,
                },
            }
            overflow_ltp_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_in_session + 3_000_000_000,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 1e308,
                },
            }
            next_day_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_next_day,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 26100.0,
                },
            }
            overflow_ts_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": 10**25,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": 25900.0,
                },
            }
            nonfinite_tick = {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": t_in_session + 1_000_000_000,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": "nan",
                },
            }
            with gzip.open(day_dir / "ws_ticks-0001.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write("[]\n")
                fh.write("null\n")
                fh.write('"unexpected-string"\n')
                fh.write(json.dumps(overflow_ts_tick) + "\n")
                fh.write(json.dumps(overflow_ltp_tick) + "\n")
                fh.write(json.dumps(next_day_tick) + "\n")
                fh.write(json.dumps(nonfinite_tick) + "\n")
                fh.write(json.dumps(valid_tick) + "\n")
                fh.write(json.dumps(valid_opt_tick) + "\n")
                fh.write(json.dumps(last_ns_tick) + "\n")

            mem = prepare_archived_fno_day(day_dir)
            mem_out = tmp / "mem.jsonl"
            write_envelopes_jsonl(mem_out, mem.envelopes)
            stream_meta, (st_out,) = prepare_archived_fno_day_streaming(
                day_dir, tmp / "stream", simulate_mid_session_restart=False, chunk_size=2
            )
            self.assertEqual(mem.events_total, 6)  # 3 valid ticks (incl. final ns) + 15:10 + 15:12 + stop
            self.assertEqual(stream_meta.events_total, mem.events_total)
            self.assertEqual(st_out.read_text(encoding="utf-8"), mem_out.read_text(encoding="utf-8"))
            self.assertNotIn("NaN", st_out.read_text(encoding="utf-8"))

    def test_cli_rejects_fifo_input_without_blocking_or_creating_db(self) -> None:
        import os
        import subprocess

        if not ENGINE.exists():
            self.skipTest("Release daytrader-cli binary not built")
        if not hasattr(os, "mkfifo"):
            self.skipTest("mkfifo unavailable")
        with tempfile.TemporaryDirectory() as td:
            work = Path(td)
            spec = build_session_spec(
                session_id="test-fifo-guard",
                session_date="2026-11-25",
                engine_path=ENGINE,
                model_spec={"strategy": "unit_test"},
                policy_path=POLICY,
                instruments=[
                    {
                        "canonical_id": "NSE:EQ:ICICIBANK",
                        "symbol": "ICICIBANK",
                        "isin": "INE090A01021",
                        "tick_size": 0.05,
                        "lot_size": 1,
                    }
                ],
                market_mode="minute_bars",
                purpose="synthetic_test",
            )
            spec_path = work / "spec.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            db_path = work / "session.sqlite"
            fifo_path = work / "input.fifo"
            os.mkfifo(fifo_path)

            for extra_flags in (["--offline-batch-size", "4", "--summary-only"], []):
                res = subprocess.run(
                    [
                        str(ENGINE),
                        "paper-session",
                        str(db_path),
                        str(spec_path),
                        str(fifo_path),
                        *extra_flags,
                    ],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(res.returncode, 2)
                self.assertIn("regular input file", res.stderr)
                self.assertFalse(db_path.exists())
                self.assertFalse(db_path.with_suffix(".lock").exists())


if __name__ == "__main__":
    unittest.main()
