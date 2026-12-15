import hashlib
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.data.announcements import download, validate
from daytrader.research.event_features import EventFeatures, enrich


def record(seq=1, hour=9, minute=20, subject="Financial Results", isin="TESTISIN", disseminated=None):
    dt=f"03-Jan-2022 {hour:02}:{minute:02}:00"
    return dict(symbol="TEST",sm_name="Test Limited",sm_isin=isin,seq_id=seq,an_dt=dt,exchdisstime=disseminated or dt,desc=subject)


def timestamp(minute):
    return ist_datetime_to_ns(datetime(2022,1,3,9,minute,tzinfo=IST))


class AnnouncementTests(unittest.TestCase):
    def store(self, root, rows):
        return download(root,{"TEST":dict(instrument_id="NSE:EQ:TEST",isins=["TESTISIN"])},
                        "2022-01-01","2022-03-31",request=lambda url:json.dumps(rows).encode())

    @patch("daytrader.data.announcements.time.sleep")
    def test_verified_resume_corruption_and_response_filters(self,_):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            self.assertEqual(self.store(root,[record()])["downloaded"],1)
            self.assertEqual(self.store(root,[])["skipped"],1)
            next(root.glob("*/*.json")).write_text("corrupt")
            self.assertEqual(self.store(root,[record()])["downloaded"],1)
            with self.assertRaises(ValueError):
                validate([dict(record(),symbol="WRONG")],"TEST","2022-01-01","2022-03-31")
            with self.assertRaises(ValueError):
                validate([record()]*500,"TEST","2022-01-01","2022-03-31")

    @patch("daytrader.data.announcements.time.sleep")
    def test_later_exchange_time_and_latency_gate_and_future_mutation(self,_):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            self.store(root,[record(disseminated="03-Jan-2022 09:23:00"),record(seq=2,minute=40)])
            events=EventFeatures(root)
            row=dict(instrument_id="NSE:EQ:TEST",ts_ns=timestamp(23),x=[1,2],long_net_bps=999)
            self.assertEqual(events.vector(row)[4],0)
            row["ts_ns"]=timestamp(24)
            before=enrich([row],events)[0]["x"]
            self.assertGreater(before[2+4],0)
            manifest=json.loads((root/"manifest.json").read_text())
            for name,meta in manifest["chunks"].items():
                path=root/name
                rows=json.loads(path.read_text());rows[1]["desc"]="Fraud and default"
                path.write_text(json.dumps(rows));meta["sha256"]=hashlib.sha256(path.read_bytes()).hexdigest()
            (root/"manifest.json").write_text(json.dumps(manifest))
            row["long_net_bps"]=-999
            self.assertEqual(before,enrich([row],EventFeatures(root))[0]["x"])
            with self.assertRaises(RuntimeError):
                events.verify()

    @patch("daytrader.data.announcements.time.sleep")
    def test_wrong_identity_and_missing_dissemination_are_excluded_without_dropping_price_rows(self,_):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            self.store(root,[record(isin="OTHER"),dict(record(seq=2),exchdisstime=None)])
            events=EventFeatures(root)
            self.assertEqual(events.audit["excluded_identity"],1)
            self.assertEqual(events.audit["excluded_timestamp_or_subject"],1)
            rows=[dict(instrument_id="NSE:EQ:TEST",ts_ns=timestamp(30),x=[0]),
                  dict(instrument_id="NSE:EQ:UNKNOWN",ts_ns=timestamp(30),x=[0])]
            joined=enrich(rows,events)
            self.assertEqual(len(joined),2)
            self.assertEqual(joined[0]["x"][1],1)
            self.assertEqual(joined[1]["x"][1],0)

    @patch("daytrader.data.announcements.time.sleep")
    def test_verified_issuer_alias_still_requires_the_same_company_and_sealed_evidence(self,_):
        with tempfile.TemporaryDirectory() as temp:
            parent=Path(temp);root=parent/"news"
            self.store(root,[record(isin="OLDISIN"),dict(record(seq=2,isin="OLDISIN"),sm_name="Another company")])
            master=parent/"master.csv";master.write_text("Verified issuer source")
            identity=dict(instrument_id="NSE:EQ:TEST",news_isins=["OLDISIN"],issuer_names=["Test Limited"])
            (parent/"issuer-identities.json").write_text(json.dumps(dict(identities={"TEST":identity},master_file=master.name,
                                                                       master_sha256=hashlib.sha256(master.read_bytes()).hexdigest())))
            events=EventFeatures(root)
            self.assertEqual(events.audit["accepted_records"],1)
            self.assertEqual(events.audit["excluded_identity"],1)
            master.write_text("Changed")
            with self.assertRaises(RuntimeError):
                events.verify()
