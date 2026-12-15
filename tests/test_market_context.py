import gzip
import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.core.events import BarEvent
from daytrader.data.market_context import download
from daytrader.research.context_features import ContextFeatures, enrich


def bar(hour=9, minute=15, day=3, price=20, identifier="NSE:IDX:INDIAVIX"):
    ts=ist_datetime_to_ns(datetime(2022,1,day,hour,minute,tzinfo=IST))
    return BarEvent(ts_open_ns=ts,ts_close_ns=ts+300_000_000_000,instrument_id=identifier,
                    interval_sec=300,open=price,high=price+1,low=price-1,close=price,volume=100,vwap=price)


class MarketContextTests(unittest.TestCase):
    def test_monthly_checkpoints_are_verified_and_corruption_is_not_reused(self):
        with tempfile.TemporaryDirectory() as temp, patch("daytrader.data.market_context.time.sleep"):
            client=Mock()
            client.fetch_historical_candles_v3.side_effect=lambda key,identifier,*a,**kw:[bar(identifier=identifier)]
            root=Path(temp)
            first=download(root,"2022-01-03","2022-01-31",client)
            second=download(root,"2022-01-03","2022-01-31",client)
            self.assertEqual(first["downloaded_chunks"],3)
            self.assertEqual(second["skipped_chunks"],3)
            self.assertEqual(client.fetch_historical_candles_v3.call_count,3)
            next(root.glob("*/*.gz")).write_bytes(b"corrupt")
            self.assertEqual(download(root,"2022-01-03","2022-01-31",client)["downloaded_chunks"],1)

    def test_future_index_bars_and_peer_outcomes_cannot_change_current_context(self):
        with tempfile.TemporaryDirectory() as temp, patch("daytrader.data.market_context.time.sleep"):
            root=Path(temp)
            client=Mock()
            client.fetch_historical_candles_v3.side_effect=lambda key,identifier,*a,**kw:[bar(identifier=identifier),bar(minute=20,price=21,identifier=identifier),bar(15,25,price=22,identifier=identifier)]
            download(root,"2022-01-03","2022-01-31",client)
            ts=bar().ts_close_ns
            row=dict(date="2022-01-03",ts_ns=ts,instrument_id="NSE:EQ:TEST",atr=.01,x=[0.0]*26,long_net_bps=10,short_net_bps=-20)
            before=enrich([row],ContextFeatures(root))[0]["x"]
            manifest=json.loads((root/"manifest.json").read_text())
            for name,meta in manifest["chunks"].items():
                p=root/name
                values=[json.loads(line) for line in gzip.open(p,"rt")]
                for r in values:
                    if r["payload"]["ts_close_ns"]>ts:
                        r["payload"]["close"]=1000
                        r["payload"]["high"]=1001
                with gzip.open(p,"wt") as stream:
                    for value in values:stream.write(json.dumps(value)+"\n")
                meta["sha256"]=hashlib.sha256(p.read_bytes()).hexdigest()
            (root/"manifest.json").write_text(json.dumps(manifest))
            row.update(long_net_bps=-400,short_net_bps=400)
            after=enrich([row],ContextFeatures(root))[0]["x"]
            self.assertEqual(before,after)
            self.assertIsNone(ContextFeatures(root).asof("NSE:IDX:INDIAVIX",ts-1))
