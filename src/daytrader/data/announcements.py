"""Read-only, checksum-resumable NSE filing metadata; no attachments or AI calls."""
from __future__ import annotations

import argparse
import calendar
import fcntl
import hashlib
import json
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from daytrader.core.clock import IST
from daytrader.data.backfill import atomic_json

SOURCE = "https://www.nseindia.com/companies-listing/corporate-filings-announcements"
ENDPOINT = "https://www.nseindia.com/api/corporate-announcements"


def parse_time(value):
    if not isinstance(value, str):
        raise ValueError("Missing exchange timestamp")
    return datetime.strptime(value, "%d-%b-%Y %H:%M:%S").replace(tzinfo=IST)


def quarter_chunks(start, end):
    while start <= end:
        month = ((start.month-1)//3+1)*3
        finish = min(date(start.year, month, calendar.monthrange(start.year, month)[1]), end)
        yield start.isoformat(), finish.isoformat()
        start = finish+timedelta(days=1)


def universe(repo):
    identities = {}
    for name in ["data/research/long-history/archive/cohort.json", "data/research/archive/cohort.json"]:
        for instrument in json.loads((repo/name).read_text())["instruments"]:
            if instrument["canonical_id"].startswith("NSE:EQ:"):
                identities[instrument["symbol"]] = dict(instrument_id=instrument["canonical_id"],
                                                         isins=[instrument["isin"]])
    for action in json.loads((repo/"config/corporate_actions.json").read_text())["actions"]:
        if action.get("current_transport_key"):
            identities[action["instrument_id"].split(":")[-1]]["isins"].append(action["current_transport_key"].split("|")[-1])
    # Do not guess a news identity across the Tata demerger/renaming. Price rows
    # remain in research with an explicit missing-news indicator.
    identities.pop("TATAMOTORS", None)
    return identities


def fetch(url):
    with urlopen(Request(url, headers={"User-Agent":"Mozilla/5.0", "Accept":"application/json"}),timeout=30) as response:
        return response.read()


def validate(rows, symbol, begin, finish):
    if not isinstance(rows, list):
        raise ValueError("NSE announcement response is not a list")
    if len(rows) >= 500:
        raise ValueError("Possible response truncation; do not assume complete coverage")
    for row in rows:
        if row.get("symbol") != symbol:
            raise ValueError("Announcement symbol filter was not respected")
        dt = parse_time(row.get("an_dt"))
        if not begin <= dt.date().isoformat() <= finish:
            raise ValueError("Announcement outside requested date window")
    return rows


def download(root, identities, start="2022-01-01", end="2026-08-24", request=fetch):
    root.mkdir(parents=True, exist_ok=True)
    plan = dict(version=1, source=SOURCE, endpoint=ENDPOINT, identities=identities,
                start=start, end=end, chunk="quarter", attachments_downloaded=False,
                qualification="Fetched retrospectively; archive completeness and historical field revisions are not independently certified",
                excluded_news_identity="TATAMOTORS; ambiguous demerger/renaming; retain its price rows with missing-news flag")
    with (root/".announcements.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = root/"manifest.json"
        manifest = json.loads(path.read_text()) if path.exists() else dict(plan=plan, chunks={}, failed=[])
        if manifest["plan"] != plan:
            raise RuntimeError("Announcement inputs changed; preserve archive, use another root")
        manifest["failed"] = []
        completed = skipped = 0
        for symbol in sorted(identities):
            for begin, finish in quarter_chunks(date.fromisoformat(start), date.fromisoformat(end)):
                name = f"{symbol}/{begin}_{finish}.json"
                target = root/name
                prior = manifest["chunks"].get(name)
                if prior and target.exists() and hashlib.sha256(target.read_bytes()).hexdigest() == prior["sha256"]:
                    skipped += 1
                    continue
                url = ENDPOINT+"?"+urlencode(dict(index="equities", from_date=date.fromisoformat(begin).strftime("%d-%m-%Y"),
                                                to_date=date.fromisoformat(finish).strftime("%d-%m-%Y"), symbol=symbol))
                try:
                    for attempt in range(4):
                        try:
                            payload = request(url)
                            break
                        except HTTPError as exc:
                            if exc.code in [400,401,403,404] or attempt == 3:
                                raise
                            time.sleep(min(30, 2**attempt))
                    rows = validate(json.loads(payload),symbol,begin,finish)
                    target.parent.mkdir(exist_ok=True)
                    tmp = target.with_suffix(".tmp")
                    tmp.write_bytes(payload)
                    tmp.replace(target)
                    manifest["chunks"][name] = dict(sha256=hashlib.sha256(payload).hexdigest(), records=len(rows),
                                                  url=url, fetched_ns=time.time_ns())
                    completed += 1
                    print(json.dumps(dict(symbol=symbol, begin=begin, records=len(rows), completed=completed, skipped=skipped)),flush=True)
                except Exception as exc:
                    manifest["failed"].append(dict(chunk=name, error=type(exc).__name__, http_status=getattr(exc,"code",None)))
                    atomic_json(path,manifest)
                    if getattr(exc,"code",None) in [401,403]:
                        raise RuntimeError("Public source access denied; no access-control workaround attempted") from None
                atomic_json(path,manifest)
                time.sleep(.3)
        return dict(downloaded=completed, skipped=skipped, chunks=len(manifest["chunks"]),
                    records=sum(x["records"] for x in manifest["chunks"].values()), failed=manifest["failed"])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=Path("data/research/events-v12/announcements"))
    args=parser.parse_args()
    print(json.dumps(download(args.output,universe(Path.cwd())),indent=2))


if __name__=="__main__":
    main()
