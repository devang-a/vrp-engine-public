"""Resumable read-only five-minute VIX / sector-index history for research."""
from __future__ import annotations

import argparse
import fcntl
import gzip
import hashlib
import json
import math
import time
from datetime import date
from pathlib import Path

from daytrader.core.clock import ns_to_ist_dt
from daytrader.core.events import serialize_event
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.backfill import atomic_json, month_chunks

INSTRUMENTS = {"INDIAVIX": "NSE_INDEX|India VIX", "BANKNIFTY": "NSE_INDEX|Nifty Bank", "NIFTYIT": "NSE_INDEX|Nifty IT"}


def validate(rows, start, end):
    accepted, invalid, outside = {}, [], 0
    for b in rows:
        dt = ns_to_ist_dt(b.ts_open_ns)
        if not start <= dt.date().isoformat() <= end or b.interval_sec != 300 or b.ts_close_ns-b.ts_open_ns != 300_000_000_000:
            raise ValueError("Context candle outside requested interval")
        if not (555 <= dt.hour*60+dt.minute < 930 and dt.minute % 5 == 0 and dt.second == 0):
            outside += 1
            continue
        if (not all(math.isfinite(p) and p > 0 for p in [b.open,b.high,b.low,b.close])
                or b.low > min(b.open,b.close) or b.high < max(b.open,b.close) or b.volume < 0):
            invalid.append(serialize_event(b))
            continue
        if b.ts_open_ns in accepted and accepted[b.ts_open_ns] != b:
            raise ValueError("Conflicting context candles")
        accepted[b.ts_open_ns] = b
    return sorted(accepted.values(), key=lambda b:b.ts_open_ns), invalid, outside


def download(root, start="2022-01-03", end="2026-08-24", client=None):
    root.mkdir(parents=True, exist_ok=True)
    plan = dict(version=1, from_date=start, to_date=end, unit="minutes", interval=5,
                instruments=INSTRUMENTS, purpose="causal volatility/sector context; no orders or policy changes",
                source="https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/")
    with (root/".context.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan_path = root/"plan.json"
        if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
            raise RuntimeError("Context inputs changed; preserve archive and use a new root")
        atomic_json(plan_path, plan)
        path = root/"manifest.json"
        manifest = json.loads(path.read_text()) if path.exists() else dict(plan=plan, chunks={}, quarantined={}, failed=[])
        manifest["failed"] = []
        client = client or UpstoxV3Client()
        completed = skipped = 0
        for symbol, key in INSTRUMENTS.items():
            for begin, finish in month_chunks(date.fromisoformat(start),date.fromisoformat(end)):
                name = f"{symbol}/{begin}_{finish}.jsonl.gz"
                target = root/name
                previous = manifest["chunks"].get(name)
                if previous and target.exists() and hashlib.sha256(target.read_bytes()).hexdigest() == previous["sha256"]:
                    skipped += 1
                    continue
                try:
                    for attempt in range(4):
                        try:
                            bars = client.fetch_historical_candles_v3(key,"NSE:IDX:"+symbol,finish,begin,interval=5)
                            break
                        except RuntimeError as exc:
                            if any(f"HTTP {c}" in str(exc) for c in [400,401,403,404]) or attempt == 3:
                                raise
                            time.sleep(2**attempt)
                    rows, invalid, outside = validate(bars,begin,finish)
                    if not rows:
                        raise ValueError("Empty context chunk")
                    target.parent.mkdir(exist_ok=True)
                    tmp = target.with_suffix(".gz.tmp")
                    with gzip.open(tmp,"wt") as stream:
                        for row in rows:
                            stream.write(json.dumps(serialize_event(row),separators=(",",":"))+"\n")
                    tmp.replace(target)
                    manifest["chunks"][name] = dict(sha256=hashlib.sha256(target.read_bytes()).hexdigest(), rows=len(rows), outside_session=outside)
                    if invalid:
                        manifest["quarantined"][name] = invalid
                    completed += 1
                    print(json.dumps(dict(context=symbol,from_date=begin,rows=len(rows),completed=completed,skipped=skipped)),flush=True)
                except Exception as exc:
                    manifest["failed"].append(dict(chunk=name,error_type=type(exc).__name__))
                    if "HTTP 401" in str(exc) or "HTTP 403" in str(exc):
                        atomic_json(path,manifest)
                        raise RuntimeError("Context authorization denied; response suppressed") from None
                atomic_json(path,manifest)
                time.sleep(.25)
        return dict(downloaded_chunks=completed, skipped_chunks=skipped, stored_chunks=len(manifest["chunks"]),
                    rows=sum(c["rows"] for c in manifest["chunks"].values()), failed=manifest["failed"],
                    quarantined_rows=sum(len(x) for x in manifest["quarantined"].values()))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=Path("data/research/context-v10/context"))
    args=parser.parse_args()
    report=download(args.output)
    atomic_json(args.output/"summary.json",report)
    print(json.dumps(report,indent=2))


if __name__ == "__main__":
    main()
