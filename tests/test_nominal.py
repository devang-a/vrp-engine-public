import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from daytrader.data.nominal import price_factor, restore_bar, HistoricalTransportClient, QuarantiningHistoricalClient
from daytrader.core.events import BarEvent


class NominalPriceTests(unittest.TestCase):
    def test_share_factor_restores_nominal_prices_and_volume_without_moving_the_ex_date(self):
        actions = [dict(instrument_id="T", ex_date="2025-01-02", shares_per_old_share=2)]
        payload = dict(instrument_id="T", open=100.1, high=101, low=99, close=100.5, vwap=100.4, volume=203)
        restored, factor = restore_bar(payload, actions, "2025-01-01")
        self.assertEqual(factor, 2)
        self.assertEqual(restored["close"], 201)
        self.assertEqual(restored["volume"], 101)
        self.assertEqual(price_factor(actions, "T", "2025-01-02"), 1)
        self.assertEqual(price_factor(actions, "OTHER", "2025-01-01"), 1)
        self.assertEqual(payload["close"], 100.5)  # Original evidence unchanged.

    def test_transport_alias_keeps_the_historical_instrument_identity(self):
        inner = Mock()
        client = HistoricalTransportClient(inner, [dict(old_transport_key="old", current_transport_key="current")])
        client.fetch_historical_candles_v3("old", "HISTORICAL_ID", "2022-01-31", "2022-01-03")
        inner.fetch_historical_candles_v3.assert_called_once_with("current", "HISTORICAL_ID", "2022-01-31", "2022-01-03")

    def test_non_share_price_adjustment_is_separate_from_share_count_and_reversible(self):
        actions = [dict(instrument_id="T", ex_date="2023-07-20", shares_per_old_share=1,
                        price_multiplier_numerator=10000, price_multiplier_denominator=9532,
                        inverse_volume_adjustment=True)]
        payload = dict(instrument_id="T", open=95.32, high=95.32, low=95.32,
                       close=95.32, vwap=95.32, volume=10000)
        nominal, _ = restore_bar(payload, actions, "2023-07-19")
        self.assertEqual(nominal["close"], 100.0)
        self.assertEqual(nominal["volume"], 9532)
        unchanged, _ = restore_bar(payload, actions, "2023-07-20")
        self.assertEqual(unchanged, payload)

    def test_malformed_source_bar_is_preserved_and_omitted_without_fabricating_a_replacement(self):
        good = BarEvent(ts_open_ns=0, ts_close_ns=60_000_000_000, instrument_id="T", interval_sec=60,
                        open=100, high=101, low=99, close=100, volume=100, vwap=100)
        from dataclasses import replace
        bad = replace(good, ts_open_ns=60_000_000_000, open=98)
        inner = Mock()
        inner.fetch_historical_candles_v3.return_value = [good, bad]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/"quarantine.json"
            client = QuarantiningHistoricalClient(inner, path)
            accepted = client.fetch_historical_candles_v3("key", "T", "2022-01-03", "2022-01-03")
            self.assertEqual(accepted, [good])
            evidence = json.loads(path.read_text())
            self.assertEqual(len(evidence), 1)
            self.assertEqual(next(iter(evidence.values()))["bar"]["open"], 98)
