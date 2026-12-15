"""Read-only NSE standalone financial filings and immutable XBRL source snapshots."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import shutil
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

from daytrader.core.clock import ist_datetime_to_ns
from daytrader.data.announcements import parse_time
from daytrader.data.backfill import atomic_json

SOURCE = "https://www.nseindia.com/companies-listing/corporate-filings-financial-results"
HOSTS = {"nsearchives.nseindia.com", "nsearchives.nseindia.in", "archives.nseindia.com", "archives.nseindia.in"}
MAX_SOURCE_BYTES=16*1024*1024


def fetch(url):
    for attempt in range(4):
        try:
            with urlopen(Request(url, headers={"User-Agent":"Mozilla/5.0", "Accept":"application/json, application/xml, text/xml"}),timeout=25) as response:
                data=response.read(MAX_SOURCE_BYTES+1)
                if len(data)>MAX_SOURCE_BYTES:
                    raise ValueError("Financial source exceeds declared size limit")
                return data
        except (HTTPError, TimeoutError, OSError) as exc:
            if getattr(exc,"code",None) in [400,401,403,404] or attempt==3:
                raise
            time.sleep(2**attempt)


def metadata(row, family, identities, start, end):
    symbol=row.get("symbol")
    if symbol not in identities:
        raise ValueError("Financial symbol filter failed")
    identity=identities[symbol]
    if family=="integrated":
        company=row.get("smName") or row.get("cmName")
        basis=row.get("consolidated")
        filed=parse_time(row.get("broadcast_Date"))
        published=parse_time(row.get("creation_Date"))
        period_end=datetime.strptime(row["qe_Date"],"%d-%b-%Y").date()
        sequence=str(row["seq_Id"])
        revised=row.get("revised_Date")
        if revised:
            published=max(published,parse_time(revised))
    else:
        company=row.get("companyName")
        basis=row.get("consolidated")
        filed=parse_time(row.get("broadCastDate"))
        published=parse_time(row.get("exchdisstime"))
        period_end=datetime.strptime(row["toDate"],"%d-%b-%Y").date()
        sequence=str(row["seqNumber"])
    if company not in identity["issuer_names"]:
        raise ValueError("Unverified financial issuer name")
    if not start<=filed.date().isoformat()<=end:
        raise ValueError("Financial filing outside requested window")
    if period_end>filed.date():
        raise ValueError("Financial period ends after publication")
    if basis not in ["Standalone", "Non-Consolidated"]:
        return None
    url=row.get("xbrl") or ""
    parsed=urlparse(url)
    if parsed.scheme!="https" or parsed.hostname not in HOSTS or not parsed.path.lower().endswith(".xml"):
        raise ValueError("No supported official XBRL attachment")
    return dict(symbol=symbol,instrument_id=identity["instrument_id"],family=family,sequence=sequence,
                filed_ns=ist_datetime_to_ns(filed),available_ns=ist_datetime_to_ns(max(filed,published)+timedelta(minutes=5)),
                period_end=period_end.isoformat(),basis="Standalone",url=url,
                period_start=datetime.strptime(row["fromDate"],"%d-%b-%Y").date().isoformat() if family!="integrated" else None,
                reporting_period=row.get("period") if family!="integrated" else None)


def download(root, identity_path, start="2021-01-01", end="2026-08-24", request=fetch, cache_root=None):
    root.mkdir(parents=True,exist_ok=True)
    identities=json.loads(identity_path.read_text())["identities"]
    plan=dict(version=2,source=SOURCE,start=start,end=end,basis="Standalone only; never choose basis from performance",max_source_bytes=MAX_SOURCE_BYTES,
              issuer_identity_sha256=hashlib.sha256(identity_path.read_bytes()).hexdigest(),identities=identities,
              availability="max(broadcast,exchange dissemination/creation,explicit revision)+five minutes",
              qualification="Retrospective public archive; completeness and historical source revisions not independently certified")
    with (root/".financials.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        path=root/"manifest.json"
        manifest=json.loads(path.read_text()) if path.exists() else dict(plan=plan,queries={},attachments={},rejected_downloads={},excluded=[],failed=[])
        if manifest["plan"]!=plan:
            raise RuntimeError("Financial inputs changed; preserve source and use another root")
        if cache_root and not path.exists():
            previous=json.loads((cache_root/"manifest.json").read_text())
            if any(previous["plan"][key]!=plan[key] for key in ["source","start","end","basis","identities","issuer_identity_sha256"]):
                raise RuntimeError("Financial cache identity/window differs")
            for section in ["queries","attachments"]:
                for name,meta in previous[section].items():
                    origin=cache_root/name
                    if hashlib.sha256(origin.read_bytes()).hexdigest()!=meta["sha256"]:
                        raise RuntimeError("Corrupted financial import cache")
                    target=root/name;target.parent.mkdir(parents=True,exist_ok=True)
                    shutil.copyfile(origin,target);manifest[section][name]=meta
            manifest["cache_import"]=dict(source_manifest_sha256=hashlib.sha256((cache_root/"manifest.json").read_bytes()).hexdigest(),
                                          purpose="Reuse verified bytes in a separate source version; preserve original failures")
            if previous["plan"].get("max_source_bytes")==MAX_SOURCE_BYTES:
                manifest["rejected_downloads"]=previous.get("rejected_downloads",{})
        manifest["failed"]=[]
        manifest["excluded"]=[]
        def acquire(name,url,section):
            target=root/name
            cached=manifest[section].get(name)
            if cached and target.exists() and hashlib.sha256(target.read_bytes()).hexdigest()==cached["sha256"]:
                return target.read_bytes()
            if name in manifest["rejected_downloads"]:
                raise ValueError(manifest["rejected_downloads"][name]["reason"])
            try:
                data=request(url)
                if len(data)>MAX_SOURCE_BYTES:
                    raise ValueError("Financial source exceeds declared size limit")
            except ValueError as exc:
                if "exceeds declared size limit" in str(exc):
                    manifest["rejected_downloads"][name]=dict(url=url,reason=str(exc),limit_bytes=MAX_SOURCE_BYTES)
                    atomic_json(path,manifest)
                raise
            target.parent.mkdir(parents=True,exist_ok=True)
            tmp=target.with_suffix(target.suffix+".tmp");tmp.write_bytes(data);tmp.replace(target)
            manifest[section][name]=dict(url=url,sha256=hashlib.sha256(data).hexdigest(),fetched_ns=time.time_ns())
            atomic_json(path,manifest)
            time.sleep(.25)
            return data
        for symbol in sorted(identities):
            queries=[]
            for period in ["Quarterly","Annual"]:
                params=dict(index="equities",symbol=symbol,period=period,
                            from_date=date.fromisoformat(start).strftime("%d-%m-%Y"),to_date=date.fromisoformat(end).strftime("%d-%m-%Y"))
                queries.append(("legacy",f"queries/{symbol}-{period}.json","https://www.nseindia.com/api/corporates-financial-results?"+urlencode(params)))
            params=dict(index="equities",symbol=symbol,type="Integrated Filing- Financials",
                        from_date=date.fromisoformat(start).strftime("%d-%m-%Y"),to_date=date.fromisoformat(end).strftime("%d-%m-%Y"),page=1,size=100)
            queries.append(("integrated",f"queries/{symbol}-integrated.json","https://www.nseindia.com/api/integrated-filing-results?"+urlencode(params)))
            for family,name,url in queries:
                try:
                    data=json.loads(acquire(name,url,"queries"))
                    if family=="integrated":
                        # NSE accepts page=1 but echoes its internal zero-based0.
                        if data["page"] not in [0,1] or data["totalCount"]!=len(data["data"]):
                            raise ValueError("Integrated financial response is paginated; do not truncate silently")
                        rows=data["data"]
                    else:
                        rows=data
                    if not isinstance(rows,list) or len(rows)>=100:
                        raise ValueError("Unexpected/possibly truncated financial metadata")
                    accepted=0
                    for row in rows:
                        try:
                            item=metadata(row,family,identities,start,end)
                            if item is None:
                                continue
                            filename=f"xbrl/{symbol}-{family}-{item['sequence']}.xml"
                            content=acquire(filename,item["url"],"attachments")
                            if b"<!DOCTYPE" in content.upper() or b"<!ENTITY" in content.upper():
                                raise ValueError("Unsupported XML document type/entity")
                            manifest["attachments"][filename]["filing"]=item
                            accepted+=1
                        except (ValueError,KeyError,TypeError) as exc:
                            manifest["excluded"].append(dict(query=name,sequence=str(row.get("seqNumber",row.get("seq_Id"))),reason=str(exc)))
                    print(json.dumps(dict(query=name,rows=len(rows),standalone_attachments=accepted,total_attachments=len(manifest["attachments"]))),flush=True)
                except Exception as exc:
                    manifest["failed"].append(dict(query=name,error=type(exc).__name__,http_status=getattr(exc,"code",None)))
                    atomic_json(path,manifest)
                    if getattr(exc,"code",None) in [401,403]:
                        raise RuntimeError("Public financial source denied access; no workaround attempted") from None
                atomic_json(path,manifest)
        return dict(queries=len(manifest["queries"]),attachments=len(manifest["attachments"]),
                    excluded=manifest["excluded"],failed=manifest["failed"])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=Path("data/research/financial-v13/source-v2"))
    parser.add_argument("--identities",type=Path,default=Path("data/research/events-v12/issuer-identities.json"))
    parser.add_argument("--cache",type=Path)
    args=parser.parse_args()
    print(json.dumps(download(args.output,args.identities,cache_root=args.cache),indent=2))


if __name__=="__main__":
    main()
