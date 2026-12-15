"""Resumable, calendar-month Upstox backfill with a pre-period equity cohort."""
from __future__ import annotations

import calendar
import fcntl
import gzip
import hashlib
import json
import math
import sqlite3
import statistics
import time
from collections import defaultdict
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

from daytrader.core.clock import ns_to_ist_dt
from daytrader.core.events import serialize_event
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.recorder import MarketRecorder
from daytrader.domain.instruments import make_equity_mis


PARSER_VERSION = 2  # session-reset, bar-derived VWAP


def month_chunks(start: date, end: date):
    if start > end:
        raise ValueError("from-date must precede to-date")
    while start <= end:
        last = date(start.year, start.month, calendar.monthrange(start.year, start.month)[1])
        stop = min(last, end)
        yield start.isoformat(), stop.isoformat()
        start = stop + timedelta(days=1)


def historical_cohort(db: Path, asof: str, limit: int, exclude_ids=()):
    """Use historical symbols/turnover only; never join today's securities metadata."""
    with sqlite3.connect(f"file:{db.resolve()}?mode=ro", uri=True) as con:
        days = [r[0] for r in con.execute(
            "SELECT trade_date FROM sessions WHERE trade_date<=? ORDER BY trade_date DESC LIMIT 20", (asof,))]
        if len(days) < 20:
            raise ValueError("Need 20 daily-context sessions on/before universe-asof")
        rows = con.execute("""SELECT isin, symbol, trade_date, turnover, close FROM daily_bars
            WHERE series='EQ' AND trade_date BETWEEN ? AND ? ORDER BY isin, trade_date""", (days[-1], days[0])).fetchall()
    groups = defaultdict(list)
    for row in rows:
        groups[row[0]].append(row)
    ranked = []
    for isin, records in groups.items():
        if len(records) < 20 or records[-1][2] != days[0]:
            continue
        # All values are observed at cohort selection, before the first replay day.
        if not 100 <= records[-1][4] <= 10000:
            continue
        turnover = statistics.median(r[3] for r in records)
        if turnover >= 50e7:
            ranked.append((turnover, isin, records[-1][1]))
    ranked.sort(key=lambda r: (-r[0], r[1]))
    eligible = [make_equity_mis(symbol, isin) for _, isin, symbol in ranked]
    return [i for i in eligible if i.canonical_id not in set(exclude_ids)][:limit]


def validate_bars(bars, start: str, end: str):
    """Reject malformed data; separately count special/outside-session candles."""
    unique = {}
    outside = 0
    for bar in bars:
        dt = ns_to_ist_dt(bar.ts_open_ns)
        if not start <= dt.date().isoformat() <= end:
            raise ValueError("provider returned a candle outside requested dates")
        numbers = (bar.open, bar.high, bar.low, bar.close, bar.vwap)
        if not all(math.isfinite(v) and v > 0 for v in numbers):
            raise ValueError("invalid candle prices")
        if bar.low > min(bar.open, bar.close) or bar.high < max(bar.open, bar.close) or bar.low > bar.high or bar.volume < 0:
            raise ValueError("invalid candle OHLC/volume")
        if bar.interval_sec != 60 or bar.ts_close_ns-bar.ts_open_ns != 60_000_000_000 or dt.second != 0:
            raise ValueError("invalid minute interval")
        if not "09:15" <= dt.strftime("%H:%M") < "15:30":
            outside += 1
            continue
        key = (bar.instrument_id, bar.ts_open_ns)
        if key in unique and unique[key] != bar:
            raise ValueError("conflicting duplicate candles")
        unique[key] = bar
    return sorted(unique.values(), key=lambda b: (b.ts_open_ns, b.instrument_id)), outside


def atomic_json(path: Path, value):
    import os
    import tempfile

    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(value, indent=2, sort_keys=True))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def backfill_history(root: Path, db: Path, start: str, end: str, asof: str,
                     top_equities: int = 10, refresh: bool = False, client=None,
                     pause_sec: float = 0.25, exclude_ids=()):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if asof >= start:
        raise ValueError("universe-asof must be strictly before from-date")
    if top_equities < 0:
        raise ValueError("top-equities must be nonnegative")
    chunks = list(month_chunks(first, last))
    root.mkdir(parents=True, exist_ok=True)
    lock = (root / ".backfill.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _backfill_locked(root, db, start, end, asof, top_equities, refresh,
                                client, pause_sec, chunks, exclude_ids)
    finally:
        lock.close()


def _backfill_locked(root, db, start, end, asof, top_equities, refresh, client, pause_sec, chunks, exclude_ids=()):
    recorder = MarketRecorder(root)
    cohort_path = root / "cohort.json"
    cohort = historical_cohort(db, asof, top_equities, exclude_ids) if top_equities else []
    selection = {"asof": asof, "selection": "fixed_preperiod_top20day_median_turnover",
        "instruments": [asdict(i) for i in cohort],
        "limitations": ["Historical surveillance flags and tick-size history unavailable; research only",
            "Coverage conditional on broker availability for the original cohort; missing symbols are reported, never replaced",
            "Universe is a fixed cohort; not a reconstruction of the full historical exchange universe"]}
    if exclude_ids:
        selection["excluded_training_identities"] = sorted(set(exclude_ids))
    if cohort_path.exists() and json.loads(cohort_path.read_text()) != selection:
        raise ValueError("Archive cohort differs; use a separate archive root")
    atomic_json(cohort_path, selection)
    targets = [("NSE_INDEX|Nifty 50", "NSE:IDX:NIFTY50", None)] + [
        (inst.upstox_key, inst.canonical_id, inst) for inst in cohort]
    client = client or UpstoxV3Client()
    con = sqlite3.connect(root / "backfill.sqlite")
    con.execute("""CREATE TABLE IF NOT EXISTS chunks (
        instrument TEXT, start TEXT, end TEXT, parser_version INTEGER, files_json TEXT,
        count INTEGER, outside_session INTEGER, PRIMARY KEY(instrument,start,end,parser_version))""")
    summary = {"from_date": start, "to_date": end, "universe_asof": asof,
        "requested_chunks": len(targets)*len(chunks), "downloaded_chunks": 0,
        "skipped_chunks": 0, "bars_downloaded": 0, "outside_session": 0,
        "empty_chunks": [], "failed_chunks": [], "cohort": [i.symbol for i in cohort]}
    try:
        for key, cid, inst in targets:
            for chunk_start, chunk_end in chunks:
                saved = con.execute("SELECT files_json FROM chunks WHERE instrument=? AND start=? AND end=? AND parser_version=?",
                    (cid, chunk_start, chunk_end, PARSER_VERSION)).fetchone()
                if saved and not refresh:
                    files = json.loads(saved[0])
                    if files and all((root/p).is_file() and hashlib.sha256((root/p).read_bytes()).hexdigest()==digest for p,digest in files):
                        summary["skipped_chunks"] += 1
                        continue
                try:
                    for attempt in range(4):
                        try:
                            bars = client.fetch_historical_candles_v3(key, cid, chunk_end, chunk_start)
                            break
                        except RuntimeError as exc:
                            if any(f"HTTP {code}" in str(exc) for code in [400, 401, 403, 404]):
                                raise
                            if attempt == 3:
                                raise
                            time.sleep(min(8, 2**attempt))
                    bars, outside = validate_bars(bars, chunk_start, chunk_end)
                    if not bars:
                        # An empty response must not be mistaken for a durable completed chunk.
                        summary["empty_chunks"].append({"instrument": cid, "start": chunk_start, "end": chunk_end})
                        continue
                    days = defaultdict(list)
                    for bar in bars:
                        days[ns_to_ist_dt(bar.ts_open_ns).date().isoformat()].append(bar)
                    files = []
                    tag = hashlib.sha256(cid.encode()).hexdigest()[:12]
                    for day, day_bars in sorted(days.items()):
                        directory = root / f"date={day}"
                        directory.mkdir(exist_ok=True)
                        # Chunk identity avoids overlapping/partial-month overwrites on later requests.
                        path = directory / f"bars_1m-{tag}-{chunk_start}-{chunk_end}.jsonl.gz"
                        tmp = path.with_suffix(".gz.tmp")
                        with gzip.open(tmp, "wt", encoding="utf-8") as out:
                            for bar in day_bars:
                                out.write(json.dumps(serialize_event(bar), separators=(",", ":")) + "\n")
                        tmp.replace(path)
                        recorder._catalog_shard(path, day, "bars_1m", len(day_bars), time.time_ns())
                        if inst:
                            recorder.write_instruments_meta([inst], day)
                        files.append((str(path.relative_to(root)), hashlib.sha256(path.read_bytes()).hexdigest()))
                    con.execute("INSERT OR REPLACE INTO chunks VALUES (?,?,?,?,?,?,?)",
                        (cid, chunk_start, chunk_end, PARSER_VERSION, json.dumps(files), len(bars), outside))
                    con.commit()  # Checkpoint only after every atomic shard is finalized.
                    summary["downloaded_chunks"] += 1
                    summary["bars_downloaded"] += len(bars)
                    summary["outside_session"] += outside
                    print(json.dumps({"backfill": cid, "start": chunk_start, "end": chunk_end,
                        "bars": len(bars), "done": summary["downloaded_chunks"]+summary["skipped_chunks"],
                        "total": summary["requested_chunks"]}), flush=True)
                except Exception as exc:
                    summary["failed_chunks"].append({"instrument": cid, "start": chunk_start,
                        "end": chunk_end, "error_type": type(exc).__name__})
                    print(json.dumps({"backfill_failed":cid,"start":chunk_start,"end":chunk_end,
                        "error_type":type(exc).__name__}),flush=True)
                    if "HTTP 401" in str(exc) or "HTTP 403" in str(exc):
                        atomic_json(root / "backfill-summary.json", summary)
                        raise RuntimeError("Historical-data authorization denied; values suppressed") from None
                finally:
                    time.sleep(pause_sec)
    finally:
        totals = con.execute("SELECT coalesce(sum(count),0),coalesce(sum(outside_session),0) FROM chunks").fetchone()
        summary["checkpointed_bar_records"] = totals[0]
        summary["checkpointed_outside_session"] = totals[1]
        con.close()
    atomic_json(root / "backfill-summary.json", summary)
    return summary
