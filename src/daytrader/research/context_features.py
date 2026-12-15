"""Join only closed index candles and same-time peer features; never labels."""
from __future__ import annotations

import bisect
import gzip
import hashlib
import json
import math
import statistics
from collections import defaultdict, deque
from pathlib import Path

from daytrader.core.clock import ns_to_ist_dt

FEATURES = ["peer_above_open", "peer_above_vwap", "peer_mean_open_atr", "peer_dispersion_open_atr", "peer_coverage",
            "vix_level", "vix_from_prior_close", "vix_recent_change", "vix_prior20_percentile", "vix_missing",
            "stock_atr_to_vix_daily_move"]
for prefix in ["bank", "it"]:
    FEATURES += [prefix+s for s in ["_from_open_scaled", "_recent_scaled", "_gap_scaled", "_range_scaled", "_missing", "_own_relative_open_atr"]]
FEATURES += ["bank_identity", "it_identity"]


class ContextFeatures:
    def __init__(self, root):
        self.root = Path(root)
        path = self.root/"manifest.json"
        self.manifest_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
        self.manifest = json.loads(path.read_text())
        if self.manifest["failed"]:
            raise RuntimeError("Incomplete context download")
        groups = defaultdict(dict)
        for name, meta in self.manifest["chunks"].items():
            path = self.root/name
            if hashlib.sha256(path.read_bytes()).hexdigest() != meta["sha256"]:
                raise RuntimeError("Context checksum mismatch")
            with gzip.open(path,"rt") as stream:
                for line in stream:
                    b = json.loads(line)["payload"]
                    key = b["instrument_id"], b["ts_close_ns"]
                    if key in groups[b["instrument_id"]] and groups[b["instrument_id"]][key] != b:
                        raise RuntimeError("Conflicting context observations")
                    groups[b["instrument_id"]][key] = b
        self.series = {}
        self.prior = {}
        for identifier, values in groups.items():
            rows = sorted(values.values(),key=lambda b:b["ts_close_ns"])
            self.series[identifier] = ([b["ts_close_ns"] for b in rows], rows)
            by_day = defaultdict(list)
            for row in rows:
                by_day[ns_to_ist_dt(row["ts_open_ns"]).date().isoformat()].append(row)
            history = deque(maxlen=20)
            previous = None
            for day, bars in sorted(by_day.items()):
                self.prior[identifier,day] = (previous, tuple(history))
                last = bars[-1]
                # A partial day's early quote is not silently a closing observation.
                previous = last["close"] if ns_to_ist_dt(last["ts_close_ns"]).strftime("%H:%M") == "15:30" else None
                if previous is not None:
                    history.append(previous)

    def verify(self):
        if hashlib.sha256((self.root/"manifest.json").read_bytes()).hexdigest() != self.manifest_sha256:
            raise RuntimeError("Context manifest changed during evaluation")
        for name, meta in self.manifest["chunks"].items():
            if hashlib.sha256((self.root/name).read_bytes()).hexdigest() != meta["sha256"]:
                raise RuntimeError("Context candle file changed during evaluation")

    def asof(self, identifier, timestamp):
        if identifier not in self.series:
            return None
        times, rows = self.series[identifier]
        index = bisect.bisect_right(times,timestamp)-1
        if index < 0:
            return None
        row = rows[index]
        if timestamp-row["ts_close_ns"] > 600_000_000_000 or ns_to_ist_dt(row["ts_close_ns"]).date() != ns_to_ist_dt(timestamp).date():
            return None
        return row

    def observations(self, identifier, timestamp):
        row = self.asof(identifier,timestamp)
        if row is None:
            return None
        times, rows = self.series[identifier]
        day = ns_to_ist_dt(timestamp).date().isoformat()
        day_start = timestamp - (ns_to_ist_dt(timestamp).hour*60+ns_to_ist_dt(timestamp).minute-555)*60_000_000_000
        first_index = bisect.bisect_right(times,day_start)
        if first_index >= len(rows):
            return None
        first = rows[first_index]
        if first["ts_close_ns"] > timestamp or ns_to_ist_dt(first["ts_open_ns"]).strftime("%H:%M") != "09:15":
            return None
        final_index = bisect.bisect_right(times,timestamp)
        known = rows[first_index:final_index]
        earlier = self.asof(identifier,timestamp-15*60_000_000_000)
        recent_base = earlier["close"] if earlier is not None else first["open"]
        previous, history = self.prior.get((identifier,day),(None,()))
        return dict(close=row["close"], open=first["open"], recent_base=recent_base,
                    high=max(b["high"] for b in known), low=min(b["low"] for b in known),
                    previous=previous, history=history)

    def vector(self, row, peers):
        # Peer input is only the simultaneous feature cross-section, never outcomes.
        x = row["x"]
        if len(x) != 26:
            raise RuntimeError("Context transform requires the frozen 26 baseline features")
        values = [sum(p["x"][9]>0 for p in peers)/len(peers), sum(p["x"][10]>0 for p in peers)/len(peers),
                  statistics.mean(p["x"][9] for p in peers), statistics.pstdev(p["x"][9] for p in peers), len(peers)/10]
        vix = self.observations("NSE:IDX:INDIAVIX",row["ts_ns"])
        if vix:
            history = vix["history"]
            values += [vix["close"]/100, vix["close"]/vix["previous"]-1 if vix["previous"] else 0,
                       vix["close"]/vix["recent_base"]-1, sum(v<=vix["close"] for v in history)/len(history) if history else .5, 0]
            daily_move = max(vix["close"]/100/math.sqrt(252),.003)
        else:
            values += [0,0,0,.5,1]
            daily_move = .01
        values.append(row["atr"]/daily_move)
        for identifier in ["NSE:IDX:BANKNIFTY","NSE:IDX:NIFTYIT"]:
            obs = self.observations(identifier,row["ts_ns"])
            if obs:
                own_open = obs["close"]/obs["open"]-1
                values += [own_open/daily_move, (obs["close"]/obs["recent_base"]-1)/daily_move,
                           (obs["open"]/obs["previous"]-1)/daily_move if obs["previous"] else 0,
                           (obs["high"]-obs["low"])/obs["close"]/daily_move, 0, x[9]-own_open/row["atr"]]
            else:
                values += [0,0,0,0,1,0]
        values += [int(row["instrument_id"] in {"NSE:EQ:"+v for v in ["HDFCBANK","ICICIBANK","SBIN","AXISBANK","KOTAKBANK"]}),
                   int(row["instrument_id"] in {"NSE:EQ:INFY","NSE:EQ:TCS"})]
        if len(values) != len(FEATURES) or not all(math.isfinite(v) for v in values):
            raise RuntimeError("Invalid causal context vector")
        return [max(-20,min(20,v)) for v in values]


def enrich(rows, context):
    groups = defaultdict(dict)
    for row in rows:
        groups[row["ts_ns"]][row["instrument_id"]] = row
    result = []
    for row in rows:
        peers = list(groups[row["ts_ns"]].values())
        result.append(dict(row,x=row["x"]+context.vector(row,peers)))
    return result
