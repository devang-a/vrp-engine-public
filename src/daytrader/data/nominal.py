"""Preserved raw candles -> research copies in historical nominal share units.

Only explicit, source-backed share factors are used. No per-day fitted price
factor, interpolation, substitute security, or performance-dependent correction.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import shutil
import sqlite3
import fcntl
from decimal import Decimal, ROUND_FLOOR
from fractions import Fraction
from dataclasses import asdict
from pathlib import Path

from daytrader.data.backfill import atomic_json
SOURCE_BYTES = Path(__file__).read_bytes()


def price_factor(actions, instrument_id, day):
    factor = Decimal(1)
    for action in actions:
        if action["instrument_id"] == instrument_id and day < action["ex_date"]:
            value = action["shares_per_old_share"]
            if not isinstance(value, int) or value < 1:
                raise ValueError("Only positive integer share factors are supported")
            factor *= value
            factor *= Decimal(action.get("price_multiplier_numerator", 1)) / Decimal(action.get("price_multiplier_denominator", 1))
    return factor


def restore_bar(payload, actions, day):
    out = dict(payload)
    factor = price_factor(actions, payload["instrument_id"], day)
    for key in ["open", "high", "low", "close", "vwap"]:
        out[key] = float(round(Decimal(str(payload[key])) * factor, 4))
    # Floor conservatively; lost adjusted-candle precision cannot be reconstructed.
    volume_factor = Fraction(1)
    for action in actions:
        if action["instrument_id"] == payload["instrument_id"] and day < action["ex_date"]:
            volume_factor *= action["shares_per_old_share"]
            if action.get("inverse_volume_adjustment"):
                volume_factor *= Fraction(action.get("price_multiplier_numerator", 1), action.get("price_multiplier_denominator", 1))
    out["volume"] = payload["volume"] * volume_factor.denominator // volume_factor.numerator
    return out, factor


class HistoricalTransportClient:
    """Corporate-action key aliases change transport only, never cohort identity."""
    def __init__(self, client, actions):
        self.client = client
        self.aliases = {a["old_transport_key"]: a["current_transport_key"]
                        for a in actions if "old_transport_key" in a}

    def fetch_historical_candles_v3(self, key, canonical_id, end, start):
        return self.client.fetch_historical_candles_v3(
            self.aliases.get(key, key), canonical_id, end, start)


class QuarantiningHistoricalClient:
    """Retain malformed OHLC bars as evidence; missing minutes exclude that session."""
    def __init__(self, client, path):
        self.client, self.path = client, path
        self.records = json.loads(path.read_text()) if path.exists() else {}

    def fetch_historical_candles_v3(self, key, canonical_id, end, start):
        bars = self.client.fetch_historical_candles_v3(key, canonical_id, end, start)
        accepted = []
        for b in bars:
            if b.low > min(b.open, b.close) or b.high < max(b.open, b.close) or b.low > b.high or b.volume < 0:
                self.records[f"{canonical_id}:{b.ts_open_ns}"] = dict(reason="malformed_source_OHLC_or_volume", bar=asdict(b))
            else:
                accepted.append(b)
        if len(accepted) != len(bars):
            atomic_json(self.path, self.records)
        return accepted


def scoped_fingerprint(root, cutoff):
    digest = hashlib.sha256()
    paths = [root / "cohort.json"] + sorted(p for p in root.glob("date=*/bars_1m*.jsonl.gz")
                                             if p.parent.name[5:] <= cutoff)
    for path in paths:
        digest.update(str(path.relative_to(root)).encode())
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def normalize(source, output, schedule_path, cutoff):
    if source.resolve() == output.resolve():
        raise ValueError("Raw source and nominal destination must be separate")
    if (source / "nominal-manifest.json").exists():
        raise ValueError("Source is already normalized; double scaling is forbidden")
    schedule = json.loads(schedule_path.read_text())
    plan = dict(source_sha256=scoped_fingerprint(source, cutoff),
                schedule_sha256=hashlib.sha256(schedule_path.read_bytes()).hexdigest(),
                normalizer_sha256=hashlib.sha256(SOURCE_BYTES).hexdigest(),
                cutoff=cutoff, corporate_actions=schedule["actions"],
                limitations=schedule["limitations"], volume_rounding="floor",
                raw_source_preserved=True, live_execution_enabled=False)
    if schedule.get("excluded_instruments"):
        plan["excluded_instruments"] = schedule["excluded_instruments"]
    output.mkdir(parents=True, exist_ok=True)
    manifest = output / "nominal-manifest.json"
    if manifest.exists():
        saved = json.loads(manifest.read_text())
        if saved["plan"] != plan or saved["output_sha256"] != scoped_fingerprint(output, cutoff):
            raise RuntimeError("Sealed nominal archive changed; preserve it and use a new output")
        return saved
    plan_path = output / "normalization-plan.json"
    if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
        raise RuntimeError("Partial nominal archive belongs to different inputs")
    atomic_json(plan_path, plan)
    shutil.copy2(source / "cohort.json", output / "cohort.json")
    records = changed = remainders = 0
    by_instrument = {}
    for partition in sorted(source.glob("date=*")):
        day = partition.name[5:]
        if day > cutoff or not partition.is_dir():
            continue
        dest = output / partition.name
        dest.mkdir(exist_ok=True)
        for meta in partition.glob("instruments*.json"):
            shutil.copy2(meta, dest / meta.name)
        for path in sorted(partition.glob("bars_1m*.jsonl.gz")):
            target = dest / path.name
            temporary = target.with_suffix(".gz.tmp")
            with gzip.open(path, "rt") as src, gzip.open(temporary, "wt") as out:
                for line in src:
                    row = json.loads(line)
                    payload, factor = restore_bar(row["payload"], schedule["actions"], day)
                    records += 1
                    if factor != 1:
                        changed += 1
                        remainders += int(row["payload"]["volume"] % factor != 0)
                        key = payload["instrument_id"]
                        by_instrument[key] = by_instrument.get(key, 0) + 1
                    row["payload"] = payload
                    out.write(json.dumps(row, separators=(",", ":")) + "\n")
            temporary.replace(target)
    if scoped_fingerprint(source, cutoff) != plan["source_sha256"]:
        raise RuntimeError("Raw input changed during normalization")
    result = dict(plan=plan, records=records, rescaled_records=changed,
                  volume_remainders_floored=remainders, rescaled_by_instrument=by_instrument,
                  output_sha256=scoped_fingerprint(output, cutoff))
    (output / "frozen-normalizer.py").write_bytes(SOURCE_BYTES)
    (output / "frozen-corporate-actions.json").write_bytes(schedule_path.read_bytes())
    atomic_json(manifest, result)
    return result


def audit_daily(root, database, cutoff):
    """Independent high/low checks; daily closing auction differs from last minute."""
    records = []
    cohort = json.loads((root / "cohort.json").read_text())
    identities = {i["canonical_id"]: [i["isin"]] for i in cohort["instruments"]}
    manifest_path = root / "nominal-manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    excluded = manifest.get("plan", {}).get("excluded_instruments", [])
    excluded_ids = {x["instrument_id"] for x in excluded}
    for action in manifest.get("plan", {}).get("corporate_actions", []):
        if "current_transport_key" in action and action["instrument_id"] in identities:
            identities[action["instrument_id"]].append(action["current_transport_key"].split("|")[-1])
    with sqlite3.connect(f"file:{database.resolve()}?mode=ro", uri=True) as con:
        for partition in sorted(root.glob("date=*")):
            day = partition.name[5:]
            if day > cutoff:
                continue
            daily = {r[0]: r[1:] for r in con.execute(
                "SELECT isin,high,low FROM daily_bars WHERE series='EQ' AND trade_date=?", (day,))}
            groups = {}
            for path in partition.glob("bars_1m*.jsonl.gz"):
                with gzip.open(path, "rt") as stream:
                    for line in stream:
                        b = json.loads(line)["payload"]
                        instrument_id = b["instrument_id"]
                        if instrument_id in excluded_ids:
                            continue
                        candidates = identities.get(instrument_id, [])
                        matched = next((isin for isin in candidates if isin in daily), None)
                        if matched is None:
                            continue
                        symbol = instrument_id
                        hi, lo = groups.get(symbol, (0, float("inf")))
                        groups[symbol] = max(hi, b["high"]), min(lo, b["low"])
            for symbol, (hi, lo) in groups.items():
                matched = next(isin for isin in identities[symbol] if isin in daily)
                ref_hi, ref_lo = daily[matched]
                error = max(abs(hi / ref_hi - 1), abs(lo / ref_lo - 1))
                records.append(dict(date=day, symbol=symbol, maximum_relative_extreme_error=error))
    return dict(compared_symbol_sessions=len(records),
                excluded_instruments=excluded,
                scale_mismatches=[r for r in records if r["maximum_relative_extreme_error"] > 0.05],
                discrepancies_over_half_percent=[r for r in records if r["maximum_relative_extreme_error"] > 0.005],
                notes=["High/low checks detect scale errors, not complete candle accuracy", "No missing dates are silently filled"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--schedule", type=Path, default=Path("config/corporate_actions.json"))
    parser.add_argument("--cutoff", default="2026-08-24")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.source / ".backfill.lock").open("a") as raw_lock, (args.output / ".normalization.lock").open("a") as output_lock:
        fcntl.flock(raw_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(output_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(json.dumps(normalize(args.source, args.output, args.schedule, args.cutoff), indent=2))


if __name__ == "__main__":
    main()
