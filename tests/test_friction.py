import datetime
import tempfile
import unittest
from pathlib import Path

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.research.friction import summarize, audit_archive


def quote(day, minute, instrument="NSE:EQ:T", bid=100, ask=100.1):
    dt = datetime.datetime(2026, 11, day, minute//60, minute%60, 59, tzinfo=IST)
    return dict(instrument_id=instrument, ts_event_ns=ist_datetime_to_ns(dt),
                bid=bid, ask=ask, bid_qty=100, ask_qty=100)


class SpreadMeasurementTests(unittest.TestCase):
    def test_after_hours_crossed_locked_and_partial_sessions_cannot_reduce_cost_assumptions(self):
        ticks = [quote(20, 560), quote(20, 561), quote(20, 1000), quote(20, 562, bid=101, ask=100),
                 quote(20, 563, bid=100, ask=100)]
        r = summarize(ticks, "2026-11-20")
        self.assertFalse(r["measurement_ready"])
        self.assertFalse(r["policy_changed"])
        self.assertFalse(r["sessions"][0]["coverage_qualified"])
        self.assertEqual(r["rejected"]["invalid_locked_or_empty_depth"], 2)
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, "smoke"):
                audit_archive(Path(temp)/"feed-smoke", "2026-11-20")

    def test_minute_weighting_keeps_message_bursts_from_hiding_wider_quotes(self):
        ticks = [quote(day, minute, f"NSE:EQ:T{i}") for day in range(16,21)
                 for minute in range(560,910) for i in range(5)]
        # Duplicate quote traffic must not change time-weighted statistics.
        r = summarize(ticks+ticks[:100]*20, "2026-11-20")
        self.assertTrue(r["measurement_ready"])
        self.assertEqual(r["ready_instruments"], 5)
        self.assertEqual(r["instruments"][0]["qualifying_minutes"], 1750)
        self.assertAlmostEqual(r["instruments"][0]["quoted_spread"]["p50_half_spread_bps"], .1/200.1*10000)
        self.assertFalse(r["policy_changed"])
