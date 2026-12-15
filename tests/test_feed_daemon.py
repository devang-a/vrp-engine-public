"""Recorder session, subscription, atomic archive and restart recovery tests."""
from __future__ import annotations

import gzip
import io
import json
import sqlite3
import tempfile
import unittest
import urllib.error
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.core.events import OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent, serialize_event
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.feed_daemon import in_session, market_open, prepare_day, select_keys, stop_child
from daytrader.data.recorder import MarketRecorder, load_archived_events
from daytrader.domain.instruments import InstrumentRegistry, make_equity_mis, make_index_option, OptionRight


class FeedTests(unittest.TestCase):
    def test_session_boundaries_weekends_and_holidays(self):
        for hh, mm, expected in [(9, 14, False), (9, 15, True), (15, 29, True), (15, 30, False)]:
            self.assertEqual(in_session(datetime(2026, 11, 23, hh, mm, tzinfo=IST)), expected)
        self.assertFalse(in_session(datetime(2026, 11, 22, 10, tzinfo=IST)))
        self.assertTrue(market_open({"data": {"status": "NORMAL_OPEN"}}))
        for payload in ({}, {"data": {"status": "CLOSED"}}, {"data": {"status": "PRE_OPEN_START"}}):
            self.assertFalse(market_open(payload))

    def test_atm_subscription_window_and_expiry_rollover(self):
        reg = InstrumentRegistry()
        eq = make_equity_mis("SBIN", "TEST")
        reg.register(eq)
        contracts = [make_index_option("NIFTY", expiry, 25000, OptionRight.CE, 65, 1755,
                                       upstox_key=f"NSE_FO|{i}")
                     for i, expiry in enumerate(["2026-11-20", "2026-11-23", "2026-11-26"])]
        for c in contracts:
            reg.register(c)
        snap = OptionChainSnapshotEvent(1, "NIFTY", "2026-11-23", 25000,
            (OptionStrikeQuote(25000, contracts[1].canonical_id, None),))
        mapping = select_keys(reg, snap)
        self.assertEqual(
            set(mapping),
            {"NSE_INDEX|Nifty 50", "NSE_INDEX|India VIX", eq.upstox_key, contracts[1].upstox_key},
        )
        self.assertEqual(mapping["NSE_INDEX|India VIX"], "NSE:IDX:INDIAVIX")
        from unittest.mock import Mock
        client = Mock()
        client.fetch_option_contracts.return_value = contracts
        _, expiry = prepare_day(client, {"ai_portfolio_daily_db_ro": "/not-present"}, "2026-11-24", 0)
        self.assertEqual(expiry, "2026-11-26")

    def test_atomic_snapshot_retry_and_catalog_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            recorder = MarketRecorder(Path(tmp))
            ts = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 0, tzinfo=IST))
            snap = OptionChainSnapshotEvent(ts, "NIFTY", "2026-11-26", 25000, ())
            path = recorder.write_snapshot_shard(snap)
            recorder.write_snapshot_shard(snap)
            self.assertEqual(len(load_archived_events(path)), 1)
            day = path.parent
            tick = TickEvent(ts, "NSE:EQ:SBIN", 100, 99, 101)
            with gzip.open(day / "ws_ticks-test.jsonl.gz", "wt") as out:
                out.write(json.dumps(serialize_event(tick)) + "\n")
            (day / "ws_ticks-crash.jsonl.gz.tmp").write_bytes(b"incomplete gzip")
            raw = day / "raw"
            raw.mkdir()
            with gzip.open(raw / "upstox_v3-test.jsonl.gz", "wt") as out:
                out.write('{"data":"fixture"}\n')
            self.assertEqual(recorder.index_native_shards("2026-11-23", ts), 2)
            self.assertEqual(recorder.index_native_shards("2026-11-23", ts), 0)
            with sqlite3.connect(recorder.catalog_path) as con:
                self.assertEqual(con.execute("SELECT sum(record_count) FROM archive_files").fetchone()[0], 3)
                con.execute("DELETE FROM archive_files")
            self.assertEqual(recorder.index_native_shards("2026-11-23", ts), 3)

    def test_http_errors_never_expose_response_or_signed_url(self):
        from daytrader.data.adapters import upstox_v3
        client = UpstoxV3Client(access_token="test-fixture")
        exc = urllib.error.HTTPError("https://example.test/?code=SECRET", 401, "SECRET", {}, io.BytesIO(b"SECRET"))
        with patch.object(upstox_v3._NO_REDIRECT_OPENER, "open", side_effect=exc):
            with self.assertRaises(RuntimeError) as caught:
                client.check_ws_v3_authorized()
        self.assertEqual(str(caught.exception), "Upstox read-only GET failed HTTP 401")
        self.assertTrue(caught.exception.__suppress_context__)

    def test_upstox_tick_size_paise_normalization_and_redirect_blocking(self):
        from daytrader.data.adapters.upstox_v3 import _NoRedirectHandler, normalize_upstox_tick_size
        self.assertEqual(normalize_upstox_tick_size(5.0), 0.05)
        self.assertEqual(normalize_upstox_tick_size("5"), 0.05)
        self.assertEqual(normalize_upstox_tick_size(0.05), 0.05)
        self.assertEqual(normalize_upstox_tick_size(None), 0.05)
        handler = _NoRedirectHandler()
        req = urllib.request.Request("https://api.upstox.com/v2/test")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            handler.redirect_request(req, None, 302, "Found", {}, "https://evil.example/")
        self.assertEqual(ctx.exception.code, 302)

    def test_child_shutdown_flushes_or_reaps_stuck_process(self):
        from unittest.mock import Mock
        import subprocess
        child = Mock()
        child.poll.return_value = None
        child.wait.side_effect = [subprocess.TimeoutExpired("test", 15), 0]
        stop_child(child)
        child.terminate.assert_called_once()
        child.kill.assert_called_once()
        self.assertEqual(child.wait.call_count, 2)


class SupervisorTests(unittest.TestCase):
    def test_minute_cadence_subscription_roll_and_graceful_stop(self):
        from contextlib import ExitStack, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()
            elapsed = [0.0]
            base = datetime(2026, 11, 23, 10, tzinfo=IST)

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            opt = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            client.fetch_option_contracts.return_value = [opt]
            client.fetch_option_chain.side_effect = lambda *args, **kw: (
                OptionChainSnapshotEvent(int((base.timestamp()+elapsed[0])*1e9), "NIFTY", opt.expiry, 25000,
                    (OptionStrikeQuote(25000, opt.canonical_id, None),)), [])
            child = Mock()
            child.poll.return_value = None
            child.returncode = None
            def terminate():
                child.returncode = 0
                child.poll.return_value = 0
            child.terminate.side_effect = terminate
            popen = Mock(return_value=child)
            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", popen))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp()+elapsed[0])*1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda seconds: elapsed.__setitem__(0, elapsed[0]+seconds)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            self.assertEqual(daemon.run_daemon(root, duration_sec=125, top_equities=0), 0)
            self.assertEqual(client.fetch_option_chain.call_count, 3)
            self.assertEqual(popen.call_count, 1)
            child.terminate.assert_called_once()
            self.assertEqual(len(list((root / "data/archive").glob("date=*/nifty_option_chain-*.jsonl.gz"))), 3)
            self.assertFalse((root / "data/runtime/feed-keys.json").exists())
            # A resource limit stops the already-started child and is observable.
            elapsed[0] = 0.0
            child.reset_mock()
            child.poll.return_value = None
            child.returncode = None
            with patch.object(daemon, "capture_limit_reason", side_effect=[None,"capture_limit_reached"]):
                self.assertEqual(daemon.run_daemon(root, duration_sec=125, top_equities=0, max_capture_mb=1), 2)
            child.terminate.assert_called_once()
            status = json.loads((root / "data/runtime/feed-daemon-status.json").read_text())
            self.assertEqual(status["state"], "stopped")
            self.assertEqual(status["stop_reason"], "capture_limit_reached")

    def test_detached_child_ignores_sighup_and_restores_handler(self):
        import signal
        from contextlib import ExitStack, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon
        if not hasattr(signal, "SIGHUP"):
            self.skipTest("SIGHUP not available on platform")
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()
            elapsed = [0.0]
            # Outside session (Sunday) so it enters waiting_for_session immediately
            base = datetime(2026, 11, 22, 10, tzinfo=IST)

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            observed_sighup = []

            def fake_sleep(sec):
                observed_sighup.append(signal.getsignal(signal.SIGHUP))
                elapsed[0] += sec

            prev_hup = signal.getsignal(signal.SIGHUP)
            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=Mock()))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", fake_sleep))
            stack.enter_context(redirect_stdout(io.StringIO()))
            rc = daemon.run_daemon(root, duration_sec=2, top_equities=0, detached_child=True)
            self.assertEqual(rc, 0)
            self.assertTrue(observed_sighup)
            self.assertEqual(observed_sighup[0], signal.SIG_IGN)
            self.assertEqual(signal.getsignal(signal.SIGHUP), prev_hup)
            status = json.loads((root / "data/runtime/feed-daemon-status.json").read_text())
            self.assertTrue(status["detached"])
            self.assertEqual(status["state"], "stopped")
            self.assertFalse(status["live_execution_enabled"])

    def test_launch_detached_daemon_enforces_lock_sessions_and_caffeinate(self):
        import fcntl
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            # 1. Duplicate-daemon lock must be rejected before spawning anything
            lock_path = root / "data/runtime/feed-daemon.lock"
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            with lock_path.open("a") as lock_fh:
                fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaisesRegex(RuntimeError, "already running"):
                    daemon.launch_detached_daemon(root, duration_sec=60, enable_caffeinate=False)
                fcntl.flock(lock_fh, fcntl.LOCK_UN)

            # 2. Live execution enabled must be rejected
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": True,
            }))
            with self.assertRaisesRegex(RuntimeError, "live_execution_enabled=true"):
                daemon.launch_detached_daemon(root, duration_sec=60, enable_caffeinate=False)

            # 3. Clean detached launch uses start_new_session=True and spawns caffeinate -i -w <pid>
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
            }))
            popen_calls = []

            def fake_popen(cmd, **kwargs):
                popen_calls.append((cmd, kwargs))
                proc = Mock()
                proc.poll.return_value = None
                if "caffeinate" in str(cmd[0]):
                    proc.pid = 54321
                else:
                    proc.pid = 12345
                    (root / "data/runtime/feed-daemon-status.json").write_text(json.dumps({
                        "pid": 12345, "state": "waiting_for_session",
                        "heartbeat_ns": 1795458000000000000, "live_execution_enabled": False,
                    }))
                return proc

            with patch.object(daemon.subprocess, "Popen", side_effect=fake_popen), \
                 patch.object(daemon.shutil, "which", return_value="/usr/bin/caffeinate"):
                meta = daemon.launch_detached_daemon(
                    root, duration_sec=172800, max_capture_mb=2048, enable_caffeinate=True,
                )
            self.assertTrue(meta["detached"])
            self.assertEqual(meta["pid"], 12345)
            self.assertEqual(meta["caffeinate_pid"], 54321)
            self.assertFalse(meta["live_execution_enabled"])
            self.assertEqual(len(popen_calls), 2)
            # First call: detached daemon with start_new_session=True and --detached-child
            self.assertTrue(popen_calls[0][1]["start_new_session"])
            self.assertIn("--detached-child", popen_calls[0][0])
            # Second call: caffeinate -i -w 12345 with start_new_session=True
            self.assertEqual(popen_calls[1][0], ["/usr/bin/caffeinate", "-i", "-w", "12345"])
            self.assertTrue(popen_calls[1][1]["start_new_session"])
            self.assertTrue((root / "data/runtime/feed-daemon-launch.json").exists())

    def test_prepare_day_uses_equity_universe_json_fallback(self) -> None:
        import os
        from unittest.mock import Mock, patch
        from daytrader.data import feed_daemon as daemon
        from daytrader.domain.instruments import OptionRight, make_index_option

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            universe_file = root / "equities.json"
            universe_file.write_text(json.dumps([
                {"symbol": "HDFCBANK", "isin": "INE040A01034", "is_asm_esm": False},
                {"symbol": "RELIANCE", "isin": "INE002A01018", "is_asm_esm": False},
            ]), encoding="utf-8")
            fake_client = Mock()
            fake_client.fetch_option_contracts.return_value = [
                make_index_option("NIFTY", "2026-12-01", 25800.0, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|111")
            ]
            policy = {"ai_portfolio_daily_db_ro": str(root / "missing.sqlite")}
            with patch.dict(os.environ, {"DAYTRADER_EQUITY_UNIVERSE_JSON": str(universe_file)}):
                registry, nearest = daemon.prepare_day(fake_client, policy, "2026-11-26", top_equities=1)
            self.assertEqual(nearest, "2026-12-01")
            ids = {inst.canonical_id for inst in registry.all_instruments()}
            self.assertIn("NSE:EQ:HDFCBANK", ids)
            self.assertNotIn("NSE:EQ:RELIANCE", ids)
            self.assertIn("NFO:OPT:NIFTY:2026-12-01:25800:CE", ids)

    def test_fetch_option_chain_stamps_time_when_ts_event_ns_is_none(self) -> None:
        from unittest.mock import patch
        from daytrader.data.adapters.upstox_v3 import UpstoxV3Client

        client = UpstoxV3Client(access_token="dummy-read-only-token")
        fake_payload = {
            "status": "success",
            "data": [
                {
                    "expiry": "2026-12-01",
                    "strike_price": 25800.0,
                    "underlying_spot_price": 25810.5,
                    "call_options": {
                        "instrument_key": "NSE_FO|111",
                        "market_data": {"ltp": 120.0, "bid_price": 119.5, "ask_price": 120.5, "oi": 1000, "volume": 500},
                        "option_greeks": {"iv": 12.5, "delta": 0.52, "gamma": 0.001, "theta": -15.0, "vega": 8.0},
                    },
                    "put_options": {
                        "instrument_key": "NSE_FO|112",
                        "market_data": {"ltp": 110.0, "bid_price": 109.5, "ask_price": 110.5, "oi": 1200, "volume": 600},
                        "option_greeks": {"iv": 13.0, "delta": -0.48, "gamma": 0.001, "theta": -14.0, "vega": 8.0},
                    },
                }
            ],
        }
        with patch.object(client, "_get_json", return_value=fake_payload):
            snap, ticks = client.fetch_option_chain(
                "NSE_INDEX|Nifty 50", "NIFTY", "2026-12-01", ts_event_ns=None
            )
        self.assertGreater(snap.ts_event_ns, 0)
        self.assertEqual(snap.spot_price, 25810.5)
        self.assertEqual(len(snap.strikes), 1)
        self.assertEqual(len(ticks), 2)


class SliceAReliabilityRegressionTests(unittest.TestCase):
    def test_bug1_corrupt_catalog_quarantined_rebuilt_and_lock_acquired_before_catalog(self) -> None:
        import fcntl
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / "data/archive"
            day_dir = archive / "date=2026-11-23"
            day_dir.mkdir(parents=True)
            ts = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 0, tzinfo=IST))
            tick = TickEvent(ts, "NSE:EQ:SBIN", 100, 99, 101)
            with gzip.open(day_dir / "ws_ticks-1-000000.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(serialize_event(tick)) + "\n")
            with gzip.open(day_dir / "ws_ticks-1-000001.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(serialize_event(tick)) + "\n")

            # Corrupt catalog bytes must be quarantined and rebuilt from finalized shards!
            (archive / "catalog.sqlite").write_bytes(b"NOT_A_VALID_SQLITE_DATABASE_HEADER")
            recorder = MarketRecorder(archive)
            self.assertIsNotNone(recorder.quarantined_catalog_path)
            assert recorder.quarantined_catalog_path is not None
            self.assertTrue(recorder.quarantined_catalog_path.exists())
            self.assertIn("catalog.sqlite.corrupt.", recorder.quarantined_catalog_path.name)
            self.assertFalse(recorder.catalog_degraded)

            con = sqlite3.connect(recorder.catalog_path)
            try:
                count = con.execute("SELECT COUNT(*), SUM(record_count) FROM archive_files").fetchone()
            finally:
                con.close()
            self.assertEqual(count, (2, 2))

            # Lock must be acquired BEFORE MarketRecorder touches catalog.sqlite.
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()
            lock_path = root / "data/runtime/feed-daemon.lock"
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            with lock_path.open("a") as lock_fh:
                fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                try:
                    with patch.object(daemon, "MarketRecorder") as mock_rec:
                        with self.assertRaisesRegex(RuntimeError, "already running"):
                            daemon.run_daemon(root, duration_sec=5, top_equities=0)
                        mock_rec.assert_not_called()
                finally:
                    fcntl.flock(lock_fh, fcntl.LOCK_UN)

    def test_bug1_catalog_busy_lock_handled_with_bounded_retry_without_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rec = MarketRecorder(root)
            orig_connect = rec._connect_catalog

            class LockedConn:
                def execute(self, *args, **kwargs):
                    raise sqlite3.OperationalError("database is locked")

                def commit(self):
                    pass

                def close(self):
                    pass

            with patch.object(rec, "_connect_catalog", return_value=LockedConn()), \
                 patch("daytrader.data.recorder.time.sleep", return_value=None):
                ok = rec._upsert_catalog_rows([("2026-11-23", "ws_ticks", "/tmp/a.gz", 1, 1)])
            self.assertFalse(ok)
            self.assertTrue(rec.catalog_degraded)
            # Locked/busy must NOT quarantine a healthy catalog!
            self.assertIsNone(rec.quarantined_catalog_path)
            self.assertEqual(list(root.glob("catalog.sqlite.corrupt.*")), [])
            rec._connect_catalog = orig_connect  # type: ignore[method-assign]

    def test_bug3_prewarm_2s_open_polling_and_degraded_status_keeps_child_alive(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            # Start at 09:14:57 IST (inside prewarm + opening transition)
            base = datetime(2026, 11, 23, 9, 14, 57, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            status_calls = []

            def fake_market_status(_exch):
                t = elapsed[0]
                status_calls.append(t)
                # At 09:15:00 -> PRE_OPEN_END, at 09:15:02 -> NORMAL_OPEN, at 09:16:00 -> empty/missing status!
                if t < 4.5:
                    return {"data": {"status": "PRE_OPEN_END"}}
                if t >= 62.0 and t < 90.0:
                    return {}  # missing/transient empty status while child is running
                if t >= 90.0:
                    return {"data": {"status": "CLOSED"}}
                return {"data": {"status": "NORMAL_OPEN"}}

            client = Mock()
            client.market_status.side_effect = fake_market_status
            client.fetch_option_contracts.return_value = [opt]
            client.fetch_option_chain.side_effect = lambda *args, **kw: (
                OptionChainSnapshotEvent(
                    int((base.timestamp() + elapsed[0]) * 1e9),
                    "NIFTY",
                    opt.expiry,
                    25000.0,
                    (OptionStrikeQuote(25000.0, opt.canonical_id, None),),
                ),
                [],
            )
            client.last_chain_validation = {}

            child = Mock()
            child.poll.return_value = None
            child.returncode = None
            terminated_at = []

            def terminate():
                terminated_at.append(elapsed[0])
                child.returncode = 0
                child.poll.return_value = 0

            child.terminate.side_effect = terminate
            popen = Mock(return_value=child)

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", popen))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=95, top_equities=0, record_sensex=False)
            self.assertEqual(rc, 0)
            # Pre-warm ran once before 09:15; no extra fetch_option_contracts needed at 09:15!
            self.assertEqual(client.fetch_option_contracts.call_count, 1)
            # Market status polled within ~2s during opening transition instead of waiting 60s!
            self.assertGreaterEqual(len(status_calls), 3)
            self.assertLess(status_calls[1] - status_calls[0], 5.0)
            # Child launched once shortly after 09:15:02 and NOT torn down during empty status (62s..90s),
            # only torn down on confirmed CLOSED (>= 90s)!
            self.assertEqual(popen.call_count, 1)
            self.assertTrue(terminated_at)
            self.assertGreaterEqual(terminated_at[0], 90.0)

    def test_bug4_bad_equity_config_validation_fallback_and_degraded_continuation(self) -> None:
        import os
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Corrupt DB falls back to validated JSON with strict bool coercion & dedupe
            corrupt_db = root / "corrupt.sqlite"
            corrupt_db.write_bytes(b"corrupt_db_bytes")
            universe = root / "equities.json"
            universe.write_text(json.dumps([
                "not-a-dict",
                {"symbol": 123, "isin": "INE000A01001"},
                {"symbol": "HDFCBANK", "isin": "INE040A01034", "is_asm_esm": "false"},
                {"symbol": "HDFCBANK", "isin": "INE040A01034", "is_asm_esm": "true"},  # duplicate
                {"symbol": "BADBOOL", "isin": "INE111A01001", "is_asm_esm": "maybe"},
                {"symbol": "RELIANCE", "isin": "INE002A01018", "is_asm_esm": "true"},
            ]), encoding="utf-8")
            fake_client = Mock()
            fake_client.fetch_option_contracts.return_value = [
                make_index_option("NIFTY", "2026-12-01", 25800.0, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|111")
            ]
            policy = {"ai_portfolio_daily_db_ro": str(corrupt_db)}
            with patch.dict(os.environ, {"DAYTRADER_EQUITY_UNIVERSE_JSON": str(universe)}):
                reg, nearest = daemon.prepare_day(fake_client, policy, "2026-11-26", top_equities=5)
            self.assertEqual(nearest, "2026-12-01")
            self.assertFalse(getattr(reg, "equities_degraded", True))
            hdfc = reg.find("NSE:EQ:HDFCBANK")
            rel = reg.find("NSE:EQ:RELIANCE")
            self.assertIsNotNone(hdfc)
            self.assertIsNotNone(rel)
            assert hdfc is not None and rel is not None
            self.assertFalse(hdfc.is_asm_esm)  # "false" strictly parsed as False!
            self.assertTrue(rel.is_asm_esm)
            self.assertIsNone(reg.find("NSE:EQ:BADBOOL"))

            # 2. Both DB and JSON bad -> NIFTY still prepared with equities_degraded=True
            bad_json = root / "bad.json"
            bad_json.write_text('{"not":"a-list"}', encoding="utf-8")
            with patch.dict(os.environ, {"DAYTRADER_EQUITY_UNIVERSE_JSON": str(bad_json)}):
                reg2, nearest2 = daemon.prepare_day(fake_client, policy, "2026-11-26", top_equities=5)
            self.assertEqual(nearest2, "2026-12-01")
            self.assertTrue(getattr(reg2, "equities_degraded", False))
            self.assertIsNotNone(reg2.find("NFO:OPT:NIFTY:2026-12-01:25800:CE"))

    def test_bug5_key_mismatch_and_404_expiry_refresh_updates_keys_atomically(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            base = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt_old_exp = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|OLD")
            opt_next_exp = make_index_option("NIFTY", "2026-12-03", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|NEW")

            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.return_value = [opt_old_exp, opt_next_exp]
            client.last_chain_validation = {}

            def fake_chain(_ukey, _sym, expiry_date, _ts, registry=None, atm_window_strikes=10):
                if expiry_date == "2026-11-26":
                    raise RuntimeError("Upstox read-only GET failed HTTP 404")
                return (
                    OptionChainSnapshotEvent(
                        int((base.timestamp() + elapsed[0]) * 1e9),
                        "NIFTY",
                        "2026-12-03",
                        25000.0,
                        (OptionStrikeQuote(25000.0, opt_next_exp.canonical_id, None),),
                    ),
                    [],
                )

            client.fetch_option_chain.side_effect = fake_chain
            child = Mock()
            child.poll.return_value = None
            child.returncode = 0
            written_keys = []
            orig_write_keys = daemon.write_keys

            def spy_write_keys(path, mapping):
                written_keys.append(dict(mapping))
                return orig_write_keys(path, mapping)

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon, "write_keys", side_effect=spy_write_keys))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", return_value=child))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=5, top_equities=0, record_sensex=False)
            self.assertEqual(rc, 0)
            self.assertTrue(written_keys)
            self.assertIn("NSE_FO|NEW", written_keys[-1])
            self.assertNotIn("NSE_FO|OLD", written_keys[-1])

    def test_bug5_broker_key_change_same_expiry_refreshes_registry_without_switching_expiry(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon
        from daytrader.data.adapters.upstox_v3 import parse_upstox_option_chain

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            base = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt_v1 = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|V1")
            opt_v2 = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|V2")
            opt_next = make_index_option("NIFTY", "2026-12-03", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|NEXT")

            contract_calls = [0]
            def fake_contracts(*args, **kw):
                contract_calls[0] += 1
                return [opt_v1, opt_next] if contract_calls[0] == 1 else [opt_v2, opt_next]

            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.side_effect = fake_contracts
            client.last_chain_validation = {}

            def fake_chain(_ukey, _sym, expiry_date, _ts, registry=None, atm_window_strikes=10):
                validation = {}
                snap, ticks = parse_upstox_option_chain(
                    [{
                        "expiry": "2026-11-26",
                        "strike_price": 25000.0,
                        "underlying_spot_price": 25000.0,
                        "call_options": {
                            "instrument_key": "NSE_FO|V2",
                            "market_data": {"ltp": 100.0, "bid_price": 99.5, "ask_price": 100.5},
                        },
                    }],
                    "NIFTY",
                    expiry_date,
                    int((base.timestamp() + elapsed[0]) * 1e9),
                    registry=registry,
                    atm_window_strikes=atm_window_strikes,
                    validation_out=validation,
                )
                client.last_chain_validation = validation
                return snap, ticks

            client.fetch_option_chain.side_effect = fake_chain
            child = Mock()
            child.poll.return_value = None
            child.returncode = 0
            written_keys = []
            orig_write_keys = daemon.write_keys

            def spy_write_keys(path, mapping):
                written_keys.append(dict(mapping))
                return orig_write_keys(path, mapping)

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon, "write_keys", side_effect=spy_write_keys))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", return_value=child))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=5, top_equities=0, record_sensex=False)
            self.assertEqual(rc, 0)
            self.assertEqual(contract_calls[0], 2)  # initial + single contract refresh
            self.assertTrue(written_keys)
            # Updated to new broker key for SAME expiry (2026-11-26), NOT switched to 2026-12-03!
            self.assertEqual(written_keys[-1].get("NSE_FO|V2"), opt_v2.canonical_id)
            self.assertNotIn("NSE_FO|V1", written_keys[-1])
            self.assertNotIn("NSE_FO|NEXT", written_keys[-1])

    def test_bug6_slow_snapshot_preserves_first_valid_and_never_spawns_after_1530(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            # 1. MarketRecorder preserves first valid observation per minute
            rec = MarketRecorder(Path(tmp) / "arch")
            ts1 = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 0, 5, tzinfo=IST))
            ts2 = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 0, 45, tzinfo=IST))
            snap1 = OptionChainSnapshotEvent(ts1, "NIFTY", "2026-11-26", 25000.0, ())
            snap2 = OptionChainSnapshotEvent(ts2, "NIFTY", "2026-11-26", 25999.0, ())
            p1 = rec.write_snapshot_shard(snap1)
            p2 = rec.write_snapshot_shard(snap2)
            self.assertEqual(p1, p2)
            loaded = load_archived_events(p1)
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0].spot_price, 25000.0)

            # 2. Slow REST crossing 15:30:00 IST must NOT publish snapshot or spawn child!
            root = Path(tmp) / "repo"
            (root / "config").mkdir(parents=True)
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            base = datetime(2026, 11, 23, 15, 29, 55, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.return_value = [opt]
            client.last_chain_validation = {}

            def slow_chain(*args, **kw):
                # REST takes 8 seconds -> crosses 15:30:03 IST!
                elapsed[0] += 8.0
                return (
                    OptionChainSnapshotEvent(
                        int((base.timestamp() + elapsed[0]) * 1e9),
                        "NIFTY",
                        opt.expiry,
                        25000.0,
                        (OptionStrikeQuote(25000.0, opt.canonical_id, None),),
                    ),
                    [],
                )

            client.fetch_option_chain.side_effect = slow_chain
            child = Mock()
            child.poll.return_value = None
            child.returncode = 0
            popen = Mock(return_value=child)

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", popen))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=10, top_equities=0)
            self.assertEqual(rc, 0)
            # Child may launch at 15:29:55 (while session is open), MUST be stopped once slow REST crosses 15:30:00,
            # and zero snapshots may be published after 15:30:00.
            if popen.called:
                child.terminate.assert_called()
            self.assertEqual(list((root / "data/archive").glob("date=*/nifty_option_chain-*.jsonl.gz")), [])

            # 3. If prepare_day itself crosses 15:30:00 IST, child must NEVER be spawned at all.
            elapsed[0] = 0.0
            popen2 = Mock()
            def slow_contracts(*args, **kw):
                elapsed[0] += 8.0
                return [opt]
            client.fetch_option_contracts.side_effect = slow_contracts
            with patch.object(daemon.subprocess, "Popen", popen2):
                rc2 = daemon.run_daemon(root, duration_sec=10, top_equities=0)
            self.assertEqual(rc2, 0)
            popen2.assert_not_called()

    def test_bug7_nonfinite_rejection_in_upstox_parser_and_recorder_allow_nan_false(self) -> None:
        from daytrader.data.adapters.upstox_v3 import parse_upstox_option_chain

        ts = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 0, tzinfo=IST))
        validation = {}
        rows = [
            {
                "expiry": "2026-12-03",  # wrong expiry -> skipped
                "strike_price": 25000.0,
                "underlying_spot_price": 25000.0,
            },
            {
                "expiry": "2026-11-26",
                "strike_price": float("nan"),  # non-finite strike -> skipped
                "underlying_spot_price": float("inf"),
            },
            {
                "expiry": "2026-11-26",
                "strike_price": 25000.0,
                "underlying_spot_price": 25010.0,
                "call_options": {
                    "instrument_key": "NSE_FO|1",
                    "market_data": {"ltp": 100.0, "bid_price": 99.5, "ask_price": 100.5, "oi": 500, "volume": 100},
                    "option_greeks": {"iv": float("nan"), "delta": float("inf"), "gamma": 0.01},
                },
                "put_options": {
                    "instrument_key": "NSE_FO|2",
                    "market_data": {"ltp": float("nan"), "bid_price": 99.0, "ask_price": 100.0},
                    "option_greeks": {"iv": 12.0, "delta": -0.5},
                },
            },
        ]
        snap, ticks = parse_upstox_option_chain(rows, "NIFTY", "2026-11-26", ts, validation_out=validation)
        self.assertEqual(validation["mismatched_expiry_rows"], 1)
        self.assertEqual(snap.spot_price, 25010.0)
        self.assertEqual(len(snap.strikes), 1)
        self.assertEqual(len(ticks), 1)
        self.assertIsNone(ticks[0].iv)
        self.assertIsNone(ticks[0].delta)
        self.assertEqual(ticks[0].gamma, 0.01)

        # Recorder must strictly reject NaN via allow_nan=False
        with tempfile.TemporaryDirectory() as tmp:
            rec = MarketRecorder(Path(tmp))
            bad_snap = OptionChainSnapshotEvent(ts, "NIFTY", "2026-11-26", float("nan"), ())
            with self.assertRaises(ValueError):
                rec.write_snapshot_shard(bad_snap)

    def test_bug9_child_restart_with_bounded_backoff_and_session_cap(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            base = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.return_value = [opt]
            client.last_chain_validation = {}
            client.fetch_option_chain.side_effect = lambda *args, **kw: (
                OptionChainSnapshotEvent(
                    int((base.timestamp() + elapsed[0]) * 1e9),
                    "NIFTY",
                    opt.expiry,
                    25000.0,
                    (OptionStrikeQuote(25000.0, opt.canonical_id, None),),
                ),
                [],
            )

            spawn_times = []
            children = []

            def fake_popen(cmd, **kw):
                spawn_times.append(elapsed[0])
                c = Mock()
                idx = len(children)
                # First child dies immediately (rc=7), second child stays alive!
                if idx == 0:
                    c.poll.return_value = 7
                    c.returncode = 7
                else:
                    c.poll.return_value = None
                    c.returncode = None
                    def term():
                        c.poll.return_value = 0
                        c.returncode = 0
                    c.terminate.side_effect = term
                children.append(c)
                return c

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", side_effect=fake_popen))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=6, top_equities=0)
            self.assertEqual(rc, 0)
            # Restarted after ~2s backoff instead of killing the supervisor!
            self.assertEqual(len(spawn_times), 2)
            self.assertGreaterEqual(spawn_times[1] - spawn_times[0], 2.0)
            status = json.loads((root / "data/runtime/feed-daemon-status.json").read_text())
            self.assertEqual(status["child_restarts"], 1)
            self.assertEqual(status["last_child_exit_code"], 7)
            self.assertEqual(status["stop_reason"], "duration_elapsed")

    def test_bug10_secret_hygiene_ro_uri_halt_fail_closed_and_bar_builder(self) -> None:
        from daytrader.data.bar_builder import BarBuilder
        from daytrader.data.feed_daemon import _emergency_halt_active, _emergency_halt_reason
        from daytrader.data.nse_context import load_intraday_equity_candidates

        # 1. Control characters in Upstox token rejected without echoing token
        secret = "SUPER_SECRET_TOKEN\r\nX-Injected: 1"
        with self.assertRaises(ValueError) as ctx:
            UpstoxV3Client(access_token=secret)
        self.assertNotIn("SUPER_SECRET_TOKEN", str(ctx.exception))

        # 2. HTTP error closes response cleanly
        from daytrader.data.adapters import upstox_v3
        client = UpstoxV3Client(access_token="clean-token")
        fp = io.BytesIO(b"secret-body")
        exc = urllib.error.HTTPError("https://api.upstox.com/test", 500, "err", {}, fp)
        with patch.object(upstox_v3._NO_REDIRECT_OPENER, "open", side_effect=exc):
            with self.assertRaises(RuntimeError):
                client.market_status("NSE")
        self.assertTrue(fp.closed)

        # 3. Emergency-halt fail-closed on truncated / invalid UTF-8 / non-dict
        with tempfile.TemporaryDirectory() as tmp:
            rt = Path(tmp)
            self.assertFalse(_emergency_halt_active(rt))
            (rt / "emergency-halt.json").write_bytes(b"\xff\xfe{truncated")
            self.assertTrue(_emergency_halt_active(rt))
            self.assertEqual(_emergency_halt_reason(rt), "emergency_halt_unreadable")
            (rt / "emergency-halt.json").write_text('["not-a-dict"]', encoding="utf-8")
            self.assertTrue(_emergency_halt_active(rt))
            self.assertEqual(_emergency_halt_reason(rt), "emergency_halt_invalid")
            (rt / "emergency-halt.json").write_text('{"halted": false}', encoding="utf-8")
            self.assertFalse(_emergency_halt_active(rt))

            # 4. Read-only URI handles special characters in path + PRAGMA query_only
            weird_dir = rt / "dir with space #1"
            weird_dir.mkdir()
            db_path = weird_dir / "eq_daily.sqlite"
            con = sqlite3.connect(db_path)
            con.execute("CREATE TABLE sessions (trade_date TEXT)")
            con.execute("CREATE TABLE securities (isin TEXT, symbol TEXT, price_band TEXT, remarks TEXT, industry TEXT, is_etf INTEGER, series TEXT)")
            con.execute("CREATE TABLE daily_bars (isin TEXT, trade_date TEXT, high REAL, low REAL, close REAL, prev_close REAL, turnover REAL, series TEXT)")
            con.commit()
            con.close()
            self.assertEqual(load_intraday_equity_candidates(db_path=db_path, limit=5), [])

        # 5. BarBuilder late-start baseline & positive-delta-only VWAP weighting
        bb = BarBuilder(interval_sec=60, baseline_late_start=True)
        t_late = ist_datetime_to_ns(datetime(2026, 11, 23, 10, 30, 5, tzinfo=IST))
        bb.on_tick(TickEvent(t_late, "NSE:EQ:SBIN", 800.0, 799.5, 800.5, volume=500_000))
        bb.on_tick(TickEvent(t_late + 10_000_000_000, "NSE:EQ:SBIN", 805.0, 804.5, 805.5, volume=500_100))
        # Zero-volume quote tick at extreme price must NOT pollute VWAP!
        bb.on_tick(TickEvent(t_late + 20_000_000_000, "NSE:EQ:SBIN", 900.0, 899.5, 900.5, volume=500_100))
        bars = bb.flush_all()
        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0].volume, 100)  # baselined 500_000 -> only +100 counted!
        self.assertAlmostEqual(bars[0].vwap, 805.0, places=4)

    def test_opening_child_spawns_immediately_before_slow_option_chain_rest(self) -> None:
        from contextlib import ExitStack, redirect_stderr, redirect_stdout
        from datetime import timedelta
        from unittest.mock import Mock
        from daytrader.data import feed_daemon as daemon

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            (root / "config").mkdir()
            (root / "config/policy.json").write_text(json.dumps({
                "mode": "paper_only", "live_execution_enabled": False,
                "ai_portfolio_daily_db_ro": str(root / "missing-db"),
            }))
            binary = root / "rust/target/release/daytrader-feed"
            binary.parent.mkdir(parents=True)
            binary.touch()

            base = datetime(2026, 11, 23, 9, 14, 58, tzinfo=IST)
            elapsed = [0.0]

            class Clock:
                @staticmethod
                def now(tz):
                    return base + timedelta(seconds=elapsed[0])

            opt = make_index_option("NIFTY", "2026-11-26", 25000, OptionRight.CE, 65, 1755, upstox_key="NSE_FO|1")
            client = Mock()
            client.market_status.return_value = {"data": {"status": "NORMAL_OPEN"}}
            client.fetch_option_contracts.return_value = [opt]

            events: list[tuple[str, float]] = []

            def slow_chain(*args, **kw):
                events.append(("chain_start", elapsed[0]))
                elapsed[0] += 15.0  # Simulate 15s REST timeout
                raise RuntimeError("Upstox read-only GET network failure")

            client.fetch_option_chain.side_effect = slow_chain
            child = Mock()
            child.poll.return_value = None
            child.returncode = 0

            def fake_popen(*args, **kw):
                events.append(("popen", elapsed[0]))
                return child

            stack.enter_context(patch.object(daemon, "datetime", Clock))
            stack.enter_context(patch.object(daemon, "UpstoxV3Client", return_value=client))
            stack.enter_context(patch.object(daemon.subprocess, "Popen", side_effect=fake_popen))
            stack.enter_context(patch.object(daemon.time, "monotonic", lambda: elapsed[0]))
            stack.enter_context(patch.object(daemon.time, "time_ns", lambda: int((base.timestamp() + elapsed[0]) * 1e9)))
            stack.enter_context(patch.object(daemon.time, "sleep", lambda s: elapsed.__setitem__(0, elapsed[0] + s)))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))

            rc = daemon.run_daemon(root, duration_sec=20, top_equities=0)
            self.assertEqual(rc, 0)
            # Child MUST launch at 09:15:00 (elapsed ~= 2.0s) BEFORE the 15s REST timeout!
            self.assertGreaterEqual(len(events), 2)
            self.assertEqual(events[0][0], "popen")
            self.assertEqual(events[1][0], "chain_start")
            self.assertLessEqual(events[0][1], 3.0)

    def test_feed_daemon_imports_data_config_without_legacy_core_kernel(self):
        import ast
        import os
        import subprocess
        import sys
        from daytrader.data.config import load_policy as config_load_policy

        repo_root = Path(__file__).resolve().parents[1]
        feed_src = (repo_root / "src/daytrader/data/feed_daemon.py").read_text(encoding="utf-8")
        tree = ast.parse(feed_src)
        imported_modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_modules.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_modules.add(node.module)
        self.assertIn("daytrader.data.config", imported_modules)
        self.assertNotIn("daytrader.core.kernel", imported_modules)

        # Clean subprocess import verifies feed_daemon loads without pulling in daytrader.core.kernel
        env = dict(os.environ, PYTHONPATH=str(repo_root / "src"))
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys, daytrader.data.feed_daemon; "
                "assert 'daytrader.data.config' in sys.modules; "
                "assert 'daytrader.core.kernel' not in sys.modules",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)

        # load_policy validates dict structure and fails closed on non-bool live flag
        with tempfile.TemporaryDirectory() as tmp:
            bad_list = Path(tmp) / "list.json"
            bad_list.write_text("[]", encoding="utf-8")
            with self.assertRaises(ValueError):
                config_load_policy(bad_list)

            bad_flag = Path(tmp) / "flag.json"
            bad_flag.write_text(json.dumps({"mode": "paper_only", "live_execution_enabled": "false"}), encoding="utf-8")
            with self.assertRaises(RuntimeError):
                config_load_policy(bad_flag)


if __name__ == "__main__":
    unittest.main()
