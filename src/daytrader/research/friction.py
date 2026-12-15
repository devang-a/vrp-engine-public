"""Measure quoted spreads from recorded, sufficiently covered equity sessions.

This measures displayed spread, not realized fill slippage or market impact.
It never changes policy, fees, risk limits, subscriptions, or broker accounts.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import statistics
import zlib
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from daytrader.core.clock import IST, ns_to_ist_dt
from daytrader.data.backfill import atomic_json

ENTRY_FIRST_MINUTE = 9*60+20
ENTRY_END_MINUTE = 15*60+10
MIN_SESSIONS = 5
MIN_MINUTES = 300
MAX_MISSING_RUN = 10
MIN_INSTRUMENTS = 5


def quantile(values, fraction):
    ordered = sorted(values)
    index = (len(ordered)-1)*fraction
    low = int(index)
    high = min(low+1, len(ordered)-1)
    return ordered[low] + (ordered[high]-ordered[low])*(index-low)


def _finite_number(value):
    if value is None or isinstance(value, bool):
        return None
    val = float(value)
    return val if math.isfinite(val) else None


def _positive_int(value):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
        return None
    out = int(value)
    return out if out > 0 else None


def _summarize_observed(observed, rejected, asof):
    by_day = defaultdict(dict)
    for (identifier, day, minute), (_, spread) in observed.items():
        by_day[identifier, day][minute] = spread
    sessions = []
    eligible = defaultdict(list)
    all_ids = {identifier for identifier, _, _ in observed}
    for (identifier, day), minutes in sorted(by_day.items()):
        missing = longest = 0
        for minute in range(ENTRY_FIRST_MINUTE, ENTRY_END_MINUTE):
            missing = 0 if minute in minutes else missing+1
            longest = max(longest, missing)
        valid = len(minutes) >= MIN_MINUTES and longest <= MAX_MISSING_RUN
        sessions.append(dict(instrument_id=identifier, date=day, covered_minutes=len(minutes),
                             longest_missing_run=longest, coverage_qualified=valid))
        if valid:
            eligible[identifier].append((day, minutes))
    instruments = []
    for identifier in sorted(all_ids):
        days = eligible[identifier]
        values = [v for _, minutes in days for v in minutes.values()]
        def stats(items):
            return dict(p50_half_spread_bps=statistics.median(items),
                        p90_half_spread_bps=quantile(items, .9), p99_half_spread_bps=quantile(items, .99)) if items else None
        instruments.append(dict(instrument_id=identifier, qualifying_sessions=len(days),
            qualifying_minutes=len(values), measurement_ready=len(days) >= MIN_SESSIONS,
            quoted_spread=stats(values),
            opening_spread=stats([v for _, minutes in days for minute, v in minutes.items() if minute < 10*60+30]),
            late_spread=stats([v for _, minutes in days for minute, v in minutes.items() if minute >= 13*60])))
    ready = sum(x["measurement_ready"] for x in instruments)
    return dict(kind="recorded_equity_quoted_spread_audit", asof=asof,
        measurement_ready=ready >= MIN_INSTRUMENTS, ready_instruments=ready,
        requirements=dict(min_sessions=MIN_SESSIONS, min_minutes_per_session=MIN_MINUTES,
                          max_missing_run_minutes=MAX_MISSING_RUN, min_instruments=MIN_INSTRUMENTS,
                          quote_sampling="last valid positive-depth quote in final ten seconds of each entry minute"),
        instruments=instruments, sessions=sessions, rejected=dict(rejected),
        policy_changed=False, live_execution_enabled=False,
        limitations=["Quoted spread is not realized fill slippage, queue position or impact",
                     "Feed timestamps do not independently certify exchange-book freshness",
                     "No historical backtest becomes new or validated merely by changing spread assumptions"])


def summarize(ticks, asof):
    # One near-minute-close quote per instrument: bursts cannot dominate weighting.
    observed = {}
    rejected = defaultdict(int)
    for tick in ticks:
        try:
            if not isinstance(tick, dict):
                rejected["malformed_tick"] += 1
                continue
            identifier = tick.get("instrument_id")
            if not isinstance(identifier, str):
                rejected["malformed_tick"] += 1
                continue
            if not identifier.startswith("NSE:EQ:"):
                rejected["non_equity"] += 1
                continue
            ts_raw = tick["ts_event_ns"]
            if isinstance(ts_raw, bool):
                rejected["malformed_tick"] += 1
                continue
            timestamp = int(ts_raw)
            dt = ns_to_ist_dt(timestamp)
            minute = dt.hour*60+dt.minute
            if dt.weekday() >= 5 or dt.date().isoformat() > asof or not ENTRY_FIRST_MINUTE <= minute < ENTRY_END_MINUTE:
                rejected["outside_completed_entry_session"] += 1
                continue
            if dt.second < 50:
                rejected["not_near_minute_close"] += 1
                continue
            bid = _finite_number(tick["bid"])
            ask = _finite_number(tick["ask"])
            if "ltp" in tick and tick["ltp"] is not None:
                ltp = _finite_number(tick["ltp"])
                if ltp is None or ltp <= 0:
                    rejected["invalid_locked_or_empty_depth"] += 1
                    continue
            bid_qty = _positive_int(tick.get("bid_qty", 0))
            ask_qty = _positive_int(tick.get("ask_qty", 0))
            if not (bid is not None and ask is not None and 0 < bid < ask
                    and bid_qty is not None and ask_qty is not None):
                rejected["invalid_locked_or_empty_depth"] += 1
                continue
            half_spread = (ask-bid)/(ask+bid)*10000
            if not math.isfinite(half_spread):
                rejected["invalid_locked_or_empty_depth"] += 1
                continue
            key = identifier, dt.date().isoformat(), minute
            if key not in observed or timestamp > observed[key][0]:
                observed[key] = timestamp, half_spread
        except (KeyError, TypeError, ValueError, OverflowError, OSError, AttributeError):
            rejected["malformed_tick"] += 1
    return _summarize_observed(observed, rejected, asof)


def audit_archive_from_day_scans(archive, asof, day_scans):
    """Assemble the exact same equity spread audit from parallel Rust per-day scans."""
    if "feed-smoke" in archive.resolve().parts:
        raise ValueError("After-hours smoke archive cannot calibrate execution costs")
    observed = {}
    rejected = defaultdict(int)
    hashes = {}
    failures = set()
    for day in sorted(day_scans.keys()):
        if day > asof:
            continue
        fric = day_scans[day].get("friction") or {}
        for rel, digest in (fric.get("source_shard_sha256") or {}).items():
            hashes[rel] = digest
        for failed in fric.get("unreadable_or_mispartitioned_shards") or []:
            failures.add(failed)
        for rk, rv in (fric.get("rejected") or {}).items():
            rejected[rk] += int(rv)
        for iid, mmap in (fric.get("observed") or {}).items():
            for min_s, vals in mmap.items():
                key = (iid, day, int(min_s))
                ts_ns = int(vals[0])
                half_spread = float(vals[1])
                if key not in observed or ts_ns > observed[key][0]:
                    observed[key] = (ts_ns, half_spread)
    report = _summarize_observed(observed, rejected, asof)
    report["source_shard_sha256"] = dict(sorted(hashes.items()))
    report["unreadable_or_mispartitioned_shards"] = sorted(failures)
    report["measurement_ready"] = report["measurement_ready"] and not failures
    return report


def _is_valid_iso_date_str(text: str) -> bool:
    if len(text) != 10 or text[4] != "-" or text[7] != "-":
        return False
    try:
        datetime.strptime(text, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def audit_archive(archive, asof):
    if "feed-smoke" in archive.resolve().parts:
        raise ValueError("After-hours smoke archive cannot calibrate execution costs")
    paths = sorted(
        p
        for p in archive.glob("date=*/*ticks*.jsonl.gz")
        if _is_valid_iso_date_str(p.parent.name[5:]) and p.parent.name[5:] <= asof
    )
    hashes = {str(p.relative_to(archive)): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    failures = set()

    def records():
        for path in paths:
            rel = str(path.relative_to(archive))
            expected_day = path.parent.name[5:]
            shard_rows = []
            shard_failed = False
            try:
                with gzip.open(path, "rt", encoding="utf-8") as stream:
                    for line in stream:
                        stripped = line.strip()
                        if not stripped:
                            continue
                        row = json.loads(stripped)
                        if not isinstance(row, dict):
                            shard_failed = True
                            break
                        if row.get("event_type") == "TickEvent":
                            payload = row.get("payload")
                            if not isinstance(payload, dict):
                                shard_failed = True
                                break
                            ts_raw = payload.get("ts_event_ns")
                            if ts_raw is None or isinstance(ts_raw, bool):
                                shard_failed = True
                                break
                            row_date = ns_to_ist_dt(int(ts_raw)).date().isoformat()
                            if row_date != expected_day or row_date > asof:
                                shard_failed = True
                                break
                            shard_rows.append(payload)
            except (OSError, EOFError, ValueError, KeyError, TypeError, OverflowError, UnicodeDecodeError, zlib.error):
                shard_failed = True
            if shard_failed:
                failures.add(rel)
            else:
                yield from shard_rows

    report = summarize(records(), asof)
    report["source_shard_sha256"] = hashes
    report["unreadable_or_mispartitioned_shards"] = sorted(failures)
    report["measurement_ready"] = report["measurement_ready"] and not failures
    if any(hashlib.sha256((archive/name).read_bytes()).hexdigest() != digest for name, digest in hashes.items()):
        raise RuntimeError("Archive changed during spread measurement")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=Path("data/archive"))
    parser.add_argument("--output", type=Path, default=Path("data/research/friction-audit.json"))
    now = datetime.now(IST)
    completed = now.date() if now.strftime("%H:%M") >= "15:30" else now.date()-timedelta(days=1)
    parser.add_argument("--asof", default=completed.isoformat())
    args = parser.parse_args()
    if args.asof > completed.isoformat():
        parser.error("Only completed sessions may calibrate spreads")
    report = audit_archive(args.archive, args.asof)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    atomic_json(args.output, report)
    print(json.dumps(dict(measurement_ready=report["measurement_ready"], ready_instruments=report["ready_instruments"],
                          source_shards=len(report["source_shard_sha256"]), policy_changed=False), indent=2))


if __name__ == "__main__":
    main()
