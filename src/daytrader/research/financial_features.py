"""Strict standalone XBRL quarter values, joined at their own publication time."""
from __future__ import annotations

import bisect
import calendar
import hashlib
import json
import math
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

from daytrader.core.clock import IST, ist_datetime_to_ns

DAY_NS=86_400_000_000_000
FEATURES=["fin_known","fin_release_age_180d","fin_released_24h","fin_released_72h",
          "fin_profit_margin","fin_revenue_yoy","fin_profit_yoy","fin_yoy_missing",
          "fin_revenue_qoq","fin_profit_qoq","fin_qoq_missing","fin_reporting_delay_120d"]


def local(tag):
    return tag.split("}")[-1]


def quarter_values(content, filing):
    """Never use annual/YTD or segment totals as the current quarter."""
    if b"<!DOCTYPE" in content.upper() or b"<!ENTITY" in content.upper():
        raise ValueError("Unsupported XML entity/document type")
    root=ET.fromstring(content)
    if local(root.tag)!="xbrl":
        raise ValueError("Not an XBRL instance")
    values=defaultdict(list)
    units={}
    context=None
    for el in root:
        name=local(el.tag)
        if name=="unit":
            measures=[x.text for x in el.iter() if local(x.tag)=="measure"]
            if len(measures)==1 and isinstance(measures[0],str) and len(list(el))==1:
                units[el.get("id")]=measures[0].split(":")[-1]
        if name=="context" and el.get("id")=="OneD":
            if any(local(x.tag) in ["explicitMember","typedMember"] for x in el.iter()):
                raise ValueError("Current financial context has segment dimensions")
            context={local(x.tag):(x.text or "") for x in el.iter() if local(x.tag) in ["startDate","endDate"]}
            for x in el.iter():
                if local(x.tag)=="identifier" and "NSESymbol" in x.get("scheme","") and x.text!=filing["symbol"]:
                    raise ValueError("XBRL context issuer mismatch")
        if el.get("contextRef")=="OneD":
            values[name].append(el)
    def text(name):
        found={x.text.strip() for x in values[name] if x.text and not any(local(k)=="nil" and v.lower()=="true" for k,v in x.attrib.items())}
        if len(found)>1:
            raise ValueError("Conflicting XBRL fact: "+name)
        return next(iter(found)) if found else None
    if text("Symbol") not in [None,filing["symbol"]]:
        raise ValueError("XBRL symbol mismatch")
    if text("NatureOfReportStandaloneConsolidated") not in [None,"Standalone"]:
        raise ValueError("XBRL reporting basis does not match standalone metadata")
    explicit_start=text("DateOfStartOfReportingPeriod")
    explicit_end=text("DateOfEndOfReportingPeriod")
    if context:
        if explicit_start and explicit_start!=context.get("startDate") or explicit_end and explicit_end!=context.get("endDate"):
            raise ValueError("Conflicting explicit/context reporting dates")
        start=context.get("startDate");end=context.get("endDate");period_source="declared_context"
    else:
        # Older NSE templates omit OneD's context definition but retain its
        # explicit period facts. Bank templates can also omit the start fact;
        # use an independently dated Quarterly metadata row only in that case.
        start=explicit_start;end=explicit_end;period_source="explicit_period_facts"
        if start is None and end==filing["period_end"] and filing.get("reporting_period")=="Quarterly":
            start=filing.get("period_start");period_source="quarterly_metadata_plus_explicit_end"
    if not start or not end or end!=filing["period_end"]:
        raise ValueError("Unverified quarter dates")
    begin,finish=date.fromisoformat(start),date.fromisoformat(end)
    if (finish.month not in [3,6,9,12] or finish.day!=calendar.monthrange(finish.year,finish.month)[1]
            or begin!=date(finish.year,finish.month-2,1)):
        raise ValueError("Not a single financial quarter")
    def number(names):
        for name in names:
            found=[]
            for el in values[name]:
                if any(local(k)=="nil" and v.lower()=="true" for k,v in el.attrib.items()):
                    continue
                if units.get(el.get("unitRef"))!="INR":
                    raise ValueError("Financial amount is not in unscaled INR units")
                value=float(el.text or "nan")
                if not math.isfinite(value):
                    raise ValueError("Nonfinite financial amount")
                found.append(value)
            if found:
                if len(set(found))!=1:
                    raise ValueError("Conflicting duplicate financial values")
                # XBRL decimals reports precision; it is not a multiplier.
                return found[0],name
        raise ValueError("Missing supported financial total")
    income,income_name=number(["RevenueFromOperations","Income","TotalIncome"])
    profit,profit_name=number(["ProfitLossForPeriod","ProfitLossForThePeriod"])
    if income<=0 or not -5<=profit/income<=5:
        raise ValueError("Financial totals fail basic plausibility")
    return dict(filing,period_start=start,period_end=end,income=income,profit=profit,
                income_kind="revenue" if income_name=="RevenueFromOperations" else "total_income",
                income_fact=income_name,profit_fact=profit_name,period_source=period_source)


def period_timestamp(period):
    day=date.fromisoformat(period)
    return ist_datetime_to_ns(datetime(day.year,day.month,day.day,tzinfo=IST))


def prior_quarter(period):
    day=date.fromisoformat(period)
    begin=date(day.year,day.month-2,1)
    return (begin-timedelta(days=1)).isoformat()


def symmetric_change(current,old):
    return (current-old)/max(abs(current)+abs(old),1.0)


class FinancialFeatures:
    def __init__(self,root):
        self.root=Path(root)
        self.manifest=json.loads((self.root/"manifest.json").read_text())
        self.manifest_sha256=hashlib.sha256((self.root/"manifest.json").read_bytes()).hexdigest()
        self.ids={i["instrument_id"] for i in self.manifest["plan"]["identities"].values()}
        if self.manifest["failed"] or len(self.manifest["queries"])!=3*len(self.ids):
            raise RuntimeError("Incomplete financial source requests")
        groups=defaultdict(list);self.audit=Counter();self.exclusions=[]
        for name,meta in self.manifest["attachments"].items():
            content=(self.root/name).read_bytes()
            if hashlib.sha256(content).hexdigest()!=meta["sha256"]:
                raise RuntimeError("Financial attachment checksum mismatch")
            try:
                value=quarter_values(content,meta["filing"])
                groups[value["instrument_id"]].append(value)
                self.audit["accepted_quarters"]+=1
                self.audit[value["period_source"]]+=1
            except (ValueError,KeyError,ET.ParseError) as exc:
                self.exclusions.append(dict(source=name,reason=str(exc)))
                self.audit["excluded_attachments"]+=1
        self.series={}
        for identifier,rows in groups.items():
            rows.sort(key=lambda r:(r["available_ns"],r["sequence"]))
            self.series[identifier]=([r["available_ns"] for r in rows],rows)
        self.audit["issuers_with_quarters"]=len(self.series)
        self.audit["unique_issuer_quarters"]=sum(len({r["period_end"] for r in rows}) for _,rows in self.series.values())

    def verify(self):
        if hashlib.sha256((self.root/"manifest.json").read_bytes()).hexdigest()!=self.manifest_sha256:
            raise RuntimeError("Financial manifest changed")
        for section in ["queries","attachments"]:
            for name,meta in self.manifest[section].items():
                if hashlib.sha256((self.root/name).read_bytes()).hexdigest()!=meta["sha256"]:
                    raise RuntimeError("Financial source changed")

    def vector(self,row):
        ts=row["ts_ns"]
        times,rows=self.series.get(row["instrument_id"],([],[]))
        known=rows[:bisect.bisect_right(times,ts)]
        # A late revision of an older period cannot replace a newer quarter.
        latest={}
        for item in known:
            latest[item["period_end"]]=item
        if not latest:
            return [0,1,0,0,0,0,0,1,0,0,1,0]
        value=latest[max(latest)]
        if ts-period_timestamp(value["period_end"])>180*DAY_NS:
            return [0,1,0,0,0,0,0,1,0,0,1,0]
        age=(ts-value["available_ns"])/DAY_NS
        period=date.fromisoformat(value["period_end"])
        year_ago=period.replace(year=period.year-1).isoformat()
        comparisons=[]
        for key in [year_ago,prior_quarter(value["period_end"])]:
            previous=latest.get(key)
            if previous is None or previous["income_kind"]!=value["income_kind"]:
                comparisons += [0,0,1]
            else:
                comparisons += [symmetric_change(value["income"],previous["income"]),
                                symmetric_change(value["profit"],previous["profit"]),0]
        delay=(value["available_ns"]-period_timestamp(value["period_end"]))/DAY_NS
        out=[1,min(1,age/180),float(age<=1),float(age<=3),max(-5,min(5,value["profit"]/value["income"]))]+comparisons+[min(1,delay/120)]
        assert len(out)==len(FEATURES) and all(math.isfinite(v) for v in out)
        return out


def enrich(rows,financials):
    return [dict(row,x=row["x"]+financials.vector(row)) for row in rows]
