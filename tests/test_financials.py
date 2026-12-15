import hashlib
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.data.financials import download, metadata
from daytrader.research.financial_features import FinancialFeatures, quarter_values


def ts(day):
    return ist_datetime_to_ns(datetime.fromisoformat(day).replace(tzinfo=IST))


def xml(start="2022-01-01",end="2022-03-31",income=200,profit=20,context=True):
    declared=f'<context id="OneD"><entity><identifier scheme="http://www.nseindia.com/NSESymbol">TEST</identifier></entity><period><startDate>{start}</startDate><endDate>{end}</endDate></period></context>' if context else ""
    return (f'<xbrl xmlns="http://www.xbrl.org/2003/instance">{declared}'
            '<unit id="INR"><measure>iso4217:INR</measure></unit>'
            '<Symbol contextRef="OneD">TEST</Symbol>'
            '<NatureOfReportStandaloneConsolidated contextRef="OneD">Standalone</NatureOfReportStandaloneConsolidated>'
            f'<DateOfStartOfReportingPeriod contextRef="OneD">{start}</DateOfStartOfReportingPeriod>'
            f'<DateOfEndOfReportingPeriod contextRef="OneD">{end}</DateOfEndOfReportingPeriod>'
            f'<RevenueFromOperations contextRef="OneD" unitRef="INR" decimals="-7">{income}</RevenueFromOperations>'
            f'<ProfitLossForPeriod contextRef="OneD" unitRef="INR" decimals="-7">{profit}</ProfitLossForPeriod>'
            '<RevenueFromOperations contextRef="FourD" unitRef="INR">999999999</RevenueFromOperations>'
            '</xbrl>').encode()


def filing(end="2022-03-31",available="2022-04-20T12:00:00",sequence="1"):
    return dict(symbol="TEST",instrument_id="NSE:EQ:TEST",period_end=end,available_ns=ts(available),sequence=sequence,
                basis="Standalone",family="legacy",reporting_period="Quarterly",period_start=end[:5]+"01-01")


class FinancialTests(unittest.TestCase):
    def test_current_quarter_units_basis_and_ytd_are_not_confused(self):
        item=quarter_values(xml(),filing())
        self.assertEqual(item["income"],200)
        self.assertEqual(item["profit"],20)  # decimals=-7 does not scale the value.
        for content in [xml().replace(b'iso4217:INR',b'iso4217:USD'),
                        xml().replace(b'>Standalone<',b'>Consolidated<'),
                        xml(start="2021-04-01"),xml(start="2022-01-05")]:
            with self.assertRaises(ValueError):quarter_values(content,filing())

    def test_missing_legacy_context_requires_explicit_period_proof(self):
        raw=xml(context=False)
        self.assertEqual(quarter_values(raw,filing())["period_source"],"explicit_period_facts")
        start=b'<DateOfStartOfReportingPeriod contextRef="OneD">2022-01-01</DateOfStartOfReportingPeriod>'
        raw=raw.replace(start,b'')
        self.assertEqual(quarter_values(raw,filing())["period_source"],"quarterly_metadata_plus_explicit_end")
        with self.assertRaises(ValueError):quarter_values(raw,dict(filing(),reporting_period="Annual"))
        with self.assertRaises(ValueError):quarter_values(raw,dict(filing(),period_end="2022-06-30"))

    def fixture(self,root,future_profit):
        manifest=dict(plan=dict(identities={"TEST":dict(instrument_id="NSE:EQ:TEST")}),queries={},attachments={},failed=[])
        for i in range(3):
            name=f"query{i}.json";(root/name).write_text("[]")
            manifest["queries"][name]=dict(sha256=hashlib.sha256(b"[]").hexdigest())
        specs=[("2021-10-01","2021-12-31",100,10,"2022-01-20T12:00:00"),
               ("2022-01-01","2022-03-31",200,20,"2022-04-20T12:00:00"),
               ("2021-10-01","2021-12-31",100,future_profit,"2022-06-01T12:00:00")]
        for i,(start,end,income,profit,known) in enumerate(specs):
            name=f"{i}.xml";content=xml(start,end,income,profit);(root/name).write_bytes(content)
            manifest["attachments"][name]=dict(sha256=hashlib.sha256(content).hexdigest(),filing=filing(end,known,str(i)))
        (root/"manifest.json").write_text(json.dumps(manifest))
        return FinancialFeatures(root)

    def test_future_filing_changes_do_not_change_current_features_and_old_revisions_do_not_replace_new_quarters(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);before=self.fixture(root,30)
            row=dict(instrument_id="NSE:EQ:TEST",ts_ns=ts("2022-05-01T10:00:00"))
            x=before.vector(row)
            after=self.fixture(root,40)
            self.assertEqual(x,after.vector(row))
            self.assertAlmostEqual(x[4],.1)
            self.assertAlmostEqual(x[9],1/3)
            row["ts_ns"]=ts("2022-06-02T10:00:00")
            self.assertAlmostEqual(after.vector(row)[4],.1)  # March remains the current period.
            self.assertAlmostEqual(after.vector(row)[9],-1/3)  # The now-known December revision affects the comparison.
            with self.assertRaises(RuntimeError):before.verify()

    def test_metadata_uses_later_exchange_time_plus_five_minutes(self):
        row=dict(symbol="TEST",companyName="Test Limited",consolidated="Non-Consolidated",broadCastDate="20-Apr-2022 12:00:00",
                 exchdisstime="20-Apr-2022 12:03:00",toDate="31-Mar-2022",fromDate="01-Jan-2022",period="Quarterly",seqNumber="1",
                 xbrl="https://nsearchives.nseindia.in/corporate/test.xml")
        identities={"TEST":dict(issuer_names=["Test Limited"],instrument_id="NSE:EQ:TEST")}
        item=metadata(row,"legacy",identities,"2022-01-01","2022-12-31")
        self.assertEqual(item["available_ns"],ts("2022-04-20T12:08:00"))
        with self.assertRaises(ValueError):metadata(dict(row,exchdisstime=None),"legacy",identities,"2022-01-01","2022-12-31")
        with self.assertRaises(ValueError):metadata(dict(row,companyName="Wrong"),"legacy",identities,"2022-01-01","2022-12-31")

    @patch("daytrader.data.financials.time.sleep")
    def test_zero_based_page_echo_resume_and_authorization_failure(self,_):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);identity=root/"identities.json"
            identity.write_text(json.dumps(dict(identities={"TEST":dict(issuer_names=["Test Limited"],instrument_id="NSE:EQ:TEST")})))
            requests=[]
            def empty(url):
                requests.append(url)
                return json.dumps(dict(page=0,totalCount=0,data=[])).encode() if "integrated" in url else b"[]"
            first=download(root/"data",identity,request=empty)
            self.assertEqual(first["failed"],[])
            download(root/"data",identity,request=empty)
            self.assertEqual(len(requests),3)
            def forbidden(url):raise AssertionError("Verified cache must not request network")
            imported=download(root/"imported",identity,request=forbidden,cache_root=root/"data")
            self.assertEqual(imported["failed"],[])
            def denied(url):raise HTTPError(url,403,"Denied",None,None)
            with self.assertRaises(RuntimeError):download(root/"denied",identity,request=denied)
            manifest=json.loads((root/"denied/manifest.json").read_text())
            self.assertEqual(manifest["failed"][0]["http_status"],403)

    @patch("daytrader.data.financials.time.sleep")
    @patch("daytrader.data.financials.MAX_SOURCE_BYTES",2000)
    def test_oversized_attachment_is_negatively_checkpointed_before_research(self,_):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);identity=root/"identities.json"
            identity.write_text(json.dumps(dict(identities={"TEST":dict(issuer_names=["Test Limited"],instrument_id="NSE:EQ:TEST")})))
            row=dict(symbol="TEST",companyName="Test Limited",consolidated="Non-Consolidated",broadCastDate="20-Apr-2022 12:00:00",
                     exchdisstime="20-Apr-2022 12:03:00",toDate="31-Mar-2022",fromDate="01-Jan-2022",period="Quarterly",seqNumber="1",
                     xbrl="https://nsearchives.nseindia.in/corporate/test.xml")
            calls=[]
            def request(url):
                calls.append(url)
                if url.endswith(".xml"):return b"x"*2001
                if "integrated-filing" in url:return b'{"page":0,"totalCount":0,"data":[]}'
                return json.dumps([row]).encode() if "period=Quarterly" in url else b"[]"
            first=download(root/"data",identity,request=request)
            self.assertEqual(first["failed"],[])
            self.assertEqual(len(first["excluded"]),1)
            count=len(calls)
            again=download(root/"data",identity,request=request)
            self.assertEqual(again["failed"],[])
            self.assertEqual(len(calls),count)
