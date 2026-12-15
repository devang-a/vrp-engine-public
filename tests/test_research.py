"""History integrity, restart checkpoints and frozen-experiment regression tests."""
import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.core.events import BarEvent
from daytrader.data.adapters.upstox_v3 import parse_upstox_candles
from daytrader.data.backfill import backfill_history, historical_cohort, month_chunks, validate_bars
from daytrader.research.walk_forward import freeze_plan, fingerprint


def bar(day="2024-08-12", instrument="NSE:IDX:NIFTY50"):
    ts=ist_datetime_to_ns(datetime.fromisoformat(day+"T09:15:00+05:30"))
    return BarEvent(ts,ts+60_000_000_000,instrument,60,100,102,99,101,1000,100)


class HistoryTests(unittest.TestCase):
    def test_month_chunks_inclusive_leap_year_and_no_overlap(self):
        self.assertEqual(list(month_chunks(date(2024,1,31),date(2024,3,1))),
            [("2024-01-31","2024-01-31"),("2024-02-01","2024-02-29"),("2024-03-01","2024-03-01")])
        with self.assertRaises(ValueError):
            list(month_chunks(date(2024,2,2),date(2024,1,1)))

    def test_vwap_resets_each_session_and_has_no_later_bar_dependency(self):
        rows=[["2024-08-12T09:15:00+05:30",100,100,100,100,10],
              ["2024-08-13T09:15:00+05:30",200,200,200,200,10],
              ["2024-08-13T09:16:00+05:30",300,300,300,300,10]]
        bars=parse_upstox_candles(rows,"NSE:EQ:TEST",60)
        self.assertEqual([b.vwap for b in bars],[100,200,250])
        self.assertEqual(parse_upstox_candles(rows[:2],"NSE:EQ:TEST",60),bars[:2])

    def test_bad_ohlc_future_dates_and_conflicting_duplicates_rejected(self):
        b=bar()
        for bad in [replace(b, high=90),replace(b,close=float("nan")),replace(b,volume=-1)]:
            with self.assertRaises(ValueError):
                validate_bars([bad],"2024-08-12","2024-08-12")
        with self.assertRaises(ValueError):
            validate_bars([b],"2024-08-13","2024-08-13")
        with self.assertRaises(ValueError):
            validate_bars([b,replace(b,volume=10)],"2024-08-12","2024-08-12")
        self.assertEqual(len(validate_bars([b,b],"2024-08-12","2024-08-12")[0]),1)

    def test_universe_uses_historical_symbols_and_excludes_future_turnover(self):
        with tempfile.TemporaryDirectory() as temp:
            db=Path(temp)/"daily.sqlite"
            with sqlite3.connect(db) as c:
                c.execute("CREATE TABLE sessions(trade_date TEXT)")
                c.execute("CREATE TABLE daily_bars(isin TEXT,symbol TEXT,trade_date TEXT,turnover REAL,close REAL,series TEXT)")
                for i in range(20):
                    d=(date(2024,1,1)+timedelta(days=i)).isoformat()
                    c.execute("INSERT INTO sessions VALUES(?)",(d,))
                    c.executemany("INSERT INTO daily_bars VALUES(?,?,?,?,?,?)",[("ISIN1","OLD_NAME",d,100e7,200,"EQ"),("ISIN2","OTHER",d,80e7,200,"EQ")])
                c.execute("INSERT INTO sessions VALUES('2024-12-01')")
                c.execute("INSERT INTO daily_bars VALUES('ISIN2','NEW_NAME','2024-12-01',999999999999,200,'EQ')")
            chosen=historical_cohort(db,"2024-01-20",1)
            self.assertEqual(chosen[0].symbol,"OLD_NAME")
            self.assertEqual(chosen[0].isin,"ISIN1")
            additional=historical_cohort(db,"2024-01-20",1,[chosen[0].canonical_id])
            self.assertEqual(additional[0].symbol,"OTHER")
            # No securities table exists: today's symbol/status metadata cannot be consulted.

    def test_checkpoint_resume_and_corruption_redownload(self):
        with tempfile.TemporaryDirectory() as temp, redirect_stdout(io.StringIO()):
            root=Path(temp)
            client=Mock()
            client.fetch_historical_candles_v3.return_value=[bar()]
            kwargs=dict(root=root,db=root/"unused",start="2024-08-12",end="2024-08-13",asof="2024-08-09",top_equities=0,client=client,pause_sec=0)
            first=backfill_history(**kwargs)
            self.assertEqual(first["downloaded_chunks"],1)
            self.assertEqual(backfill_history(**kwargs)["skipped_chunks"],1)
            self.assertEqual(client.fetch_historical_candles_v3.call_count,1)
            next(root.glob("date=*/bars_1m*.jsonl.gz")).write_bytes(b"broken")
            self.assertEqual(backfill_history(**kwargs)["downloaded_chunks"],1)
            self.assertEqual(client.fetch_historical_candles_v3.call_count,2)
            self.assertEqual(len(first["failed_chunks"]),0)
            with self.assertRaises(ValueError):
                backfill_history(**dict(kwargs,asof="2024-08-12"))

    def test_empty_responses_not_checkpointed_and_auth_not_retried(self):
        with tempfile.TemporaryDirectory() as temp, redirect_stdout(io.StringIO()):
            root=Path(temp);client=Mock();client.fetch_historical_candles_v3.return_value=[]
            kw=dict(root=root,db=root/"unused",start="2024-08-12",end="2024-08-13",asof="2024-08-09",top_equities=0,client=client,pause_sec=0)
            self.assertEqual(len(backfill_history(**kw)["empty_chunks"]),1)
            backfill_history(**kw)
            self.assertEqual(client.fetch_historical_candles_v3.call_count,2)
            client.fetch_historical_candles_v3.side_effect=RuntimeError("Upstox read-only GET failed HTTP 401")
            with self.assertRaises(RuntimeError):
                backfill_history(**kw)
            self.assertEqual(client.fetch_historical_candles_v3.call_count,3)

    def test_permanent_bad_instrument_request_is_not_retried_as_a_transient_error(self):
        with tempfile.TemporaryDirectory() as temp, redirect_stdout(io.StringIO()):
            root = Path(temp)
            client = Mock()
            client.fetch_historical_candles_v3.side_effect = RuntimeError("Upstox read-only GET failed HTTP 400")
            report = backfill_history(root, root/"unused", "2024-08-12", "2024-08-13", "2024-08-09",
                                      top_equities=0, client=client, pause_sec=0)
            self.assertEqual(client.fetch_historical_candles_v3.call_count, 1)
            self.assertEqual(len(report["failed_chunks"]), 1)

    def test_sealed_experiment_rejects_input_changes(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"plan.json"
            freeze_plan(path,{"dataset":"first","holdout":60})
            freeze_plan(path,{"dataset":"first","holdout":60})
            with self.assertRaises(RuntimeError):
                freeze_plan(path,{"dataset":"changed","holdout":60})

class ProvenanceTests(unittest.TestCase):
    def test_engine_snapshot_survives_source_binary_replacement(self):
        from daytrader.research.walk_forward import snapshot_engine
        import hashlib
        with tempfile.TemporaryDirectory() as temp:
            binary=Path(temp)/"binary";frozen=Path(temp)/"frozen-engine"
            binary.write_bytes(b"first-executable")
            digest=snapshot_engine(binary,frozen)
            binary.write_bytes(b"rebuilt-executable")
            self.assertEqual(hashlib.sha256(frozen.read_bytes()).hexdigest(),digest)
            self.assertEqual(frozen.read_bytes(),b"first-executable")
            with self.assertRaises(RuntimeError):
                snapshot_engine(binary,frozen)
