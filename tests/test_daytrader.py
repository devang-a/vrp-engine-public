"""Ingestion, Upstox parser, recorder, and read-only ai-portfolio bridge tests."""
from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.core.events import TickEvent
from daytrader.data.adapters.upstox_v3 import parse_upstox_candles, parse_upstox_option_chain
from daytrader.data.bar_builder import BarBuilder
from daytrader.data.nse_context import DEFAULT_AI_PORTFOLIO_DB, load_intraday_equity_candidates
from daytrader.data.recorder import MarketRecorder, load_archived_events
from daytrader.domain.instruments import make_equity_mis


class TestDataIngestionAndBridges(unittest.TestCase):
    def test_bar_builder_deterministic_tick_to_1m_bar(self) -> None:
        bb = BarBuilder(interval_sec=60)
        t0 = ist_datetime_to_ns(datetime(2026, 11, 23, 9, 15, 10, tzinfo=IST))
        self.assertIsNone(bb.on_tick(TickEvent(t0, "NSE:EQ:ICICIBANK", 1600.0, 1599.5, 1600.5, volume=1000)))
        self.assertIsNone(
            bb.on_tick(TickEvent(t0 + 20 * NS_PER_SEC, "NSE:EQ:ICICIBANK", 1605.0, 1604.5, 1605.5, volume=2500))
        )
        bar = bb.on_tick(TickEvent(t0 + 60 * NS_PER_SEC, "NSE:EQ:ICICIBANK", 1602.0, 1601.5, 1602.5, volume=3000))
        self.assertIsNotNone(bar)
        assert bar is not None
        self.assertEqual(bar.open, 1600.0)
        self.assertEqual(bar.high, 1605.0)
        self.assertEqual(bar.volume, 2500)

    def test_upstox_candle_and_option_chain_parsers(self) -> None:
        t0 = ist_datetime_to_ns(datetime(2026, 11, 23, 9, 15, 10, tzinfo=IST))
        raw = [
            ["2026-11-23T09:16:00+05:30", 1602, 1606, 1601, 1605, 12000, 0],
            ["2026-11-23T09:15:00+05:30", 1600, 1603, 1599, 1602, 10000, 0],
        ]
        bars = parse_upstox_candles(raw, "NSE:EQ:ICICIBANK", 60)
        self.assertEqual(len(bars), 2)
        self.assertLess(bars[0].ts_open_ns, bars[1].ts_open_ns)

        chain_rows = [
            {
                "strike_price": 25600.0,
                "underlying_spot_price": 25580.0,
                "call_options": {
                    "instrument_key": "NSE_FO|123",
                    "market_data": {
                        "ltp": 110.0,
                        "bid_price": 109.5,
                        "ask_price": 110.5,
                        "volume": 5000,
                        "oi": 100000,
                    },
                    "option_greeks": {"delta": 0.48, "iv": 13.2},
                },
                "put_options": {
                    "instrument_key": "NSE_FO|124",
                    "market_data": {
                        "ltp": 125.0,
                        "bid_price": 124.5,
                        "ask_price": 125.5,
                        "volume": 4800,
                        "oi": 95000,
                    },
                    "option_greeks": {"delta": -0.52, "iv": 13.5},
                },
            }
        ]
        snap, ticks = parse_upstox_option_chain(chain_rows, "NIFTY", "2026-11-26", t0)
        self.assertEqual(snap.spot_price, 25580.0)
        self.assertEqual(len(ticks), 2)

    def test_market_recorder_archive_idempotency_and_meta_roundtrip(self) -> None:
        t0 = ist_datetime_to_ns(datetime(2026, 11, 23, 9, 15, 10, tzinfo=IST))
        bars = parse_upstox_candles(
            [
                ["2026-11-23T09:16:00+05:30", 1602, 1606, 1601, 1605, 12000, 0],
                ["2026-11-23T09:15:00+05:30", 1600, 1603, 1599, 1602, 10000, 0],
            ],
            "NSE:EQ:ICICIBANK",
            60,
        )
        snap, _ = parse_upstox_option_chain(
            [
                {
                    "strike_price": 25600.0,
                    "underlying_spot_price": 25580.0,
                    "call_options": {
                        "instrument_key": "NSE_FO|123",
                        "market_data": {"ltp": 110.0, "bid_price": 109.5, "ask_price": 110.5, "volume": 5000, "oi": 100000},
                        "option_greeks": {"delta": 0.48, "iv": 13.2},
                    },
                    "put_options": {
                        "instrument_key": "NSE_FO|124",
                        "market_data": {"ltp": 125.0, "bid_price": 124.5, "ask_price": 125.5, "volume": 4800, "oi": 95000},
                        "option_greeks": {"delta": -0.52, "iv": 13.5},
                    },
                }
            ],
            "NIFTY",
            "2026-11-26",
            t0,
        )
        with tempfile.TemporaryDirectory() as tmp:
            rec = MarketRecorder(Path(tmp))
            out_path = rec.write_events([snap], "nifty_option_chain", "2026-11-23", t0)
            loaded = load_archived_events(out_path)
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0].spot_price, 25580.0)
            rec.write_bars(bars, t0)
            counts2 = rec.write_bars(bars, t0)
            self.assertEqual(counts2["2026-11-23"], 2)  # zero duplicates on re-write!
            meta_p = rec.write_instruments_meta([make_equity_mis("ICICIBANK", "INE090A01021")], "2026-11-23")
            self.assertTrue(meta_p.exists())

    def test_readonly_ai_portfolio_bridge(self) -> None:
        if DEFAULT_AI_PORTFOLIO_DB.exists():
            cands = load_intraday_equity_candidates(DEFAULT_AI_PORTFOLIO_DB, limit=5)
            self.assertGreater(len(cands), 0)
            self.assertTrue(all(not c.is_asm_esm for c in cands))


if __name__ == "__main__":
    unittest.main()
