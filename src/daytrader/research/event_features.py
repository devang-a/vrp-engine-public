"""Use public filing metadata only after conservative exchange availability time."""
from __future__ import annotations

import bisect
import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path

from daytrader.core.clock import ist_datetime_to_ns
from daytrader.data.announcements import parse_time, quarter_chunks

FEATURES = ["news_identity_covered", "news_count_24h", "news_count_72h", "news_recency_72h",
            "earnings_count_24h", "earnings_count_72h", "board_outcome_count_24h",
            "business_count_24h", "rating_count_24h", "management_count_24h",
            "regulatory_count_24h", "analyst_count_24h", "material_recent_90min"]
HOUR_NS = 3_600_000_000_000


def category(subject):
    text = subject.lower()
    if "financial result" in text or "audited result" in text or "unaudited result" in text:
        return "earnings"
    if "outcome of board" in text or "board meeting outcome" in text:
        return "board"
    if any(word in text for word in ["analyst", "investor meet", "conference call", "con. call"]):
        return "analyst"
    if any(word in text for word in ["order", "contract", "acquisition", "disposal", "joint venture", "merger", "restructuring", "capacity", "product launch"]):
        return "business"
    if "rating" in text:
        return "rating"
    if any(word in text for word in ["appointment", "resignation", "management", "director"]):
        return "management"
    if any(word in text for word in ["litigation", "penalty", "fine", "regulatory", "fraud", "default"]):
        return "regulatory"
    return "other"


class EventFeatures:
    def __init__(self, root):
        from datetime import date
        self.root = Path(root)
        path = self.root/"manifest.json"
        self.manifest_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
        self.manifest = json.loads(path.read_text())
        plan = self.manifest["plan"]
        self.identities = plan["identities"]
        self.ids = {x["instrument_id"] for x in self.identities.values()}
        self.issuer_path = self.root.parent/"issuer-identities.json"
        self.issuer_sha256 = None
        self.issuer = None
        if self.issuer_path.exists():
            self.issuer_sha256 = hashlib.sha256(self.issuer_path.read_bytes()).hexdigest()
            self.issuer = json.loads(self.issuer_path.read_text())
            aliases = self.issuer["identities"]
            if set(aliases) != set(self.identities) or any(aliases[s]["instrument_id"]!=v["instrument_id"] for s,v in self.identities.items()):
                raise RuntimeError("News issuer mapping changed the original identity set")
            self.master_path = self.root.parent/self.issuer["master_file"]
            if hashlib.sha256(self.master_path.read_bytes()).hexdigest()!=self.issuer["master_sha256"]:
                raise RuntimeError("News issuer master checksum mismatch")
        expected = {f"{symbol}/{begin}_{finish}.json" for symbol in self.identities
                    for begin,finish in quarter_chunks(date.fromisoformat(plan["start"]),date.fromisoformat(plan["end"]))}
        if self.manifest["failed"] or set(self.manifest["chunks"]) != expected:
            raise RuntimeError("Incomplete announcement request coverage")
        self.audit = Counter()
        groups = defaultdict(list)
        seen = {}
        for name, meta in self.manifest["chunks"].items():
            data = (self.root/name).read_bytes()
            if hashlib.sha256(data).hexdigest() != meta["sha256"]:
                raise RuntimeError("Announcement checksum mismatch")
            symbol = name.split("/")[0]
            identity = self.identities[symbol]
            alias = self.issuer["identities"][symbol] if self.issuer else None
            for record in json.loads(data):
                self.audit["source_records"] += 1
                try:
                    allowed_isins = alias["news_isins"] if alias else identity["isins"]
                    if (record.get("symbol")!=symbol or (record.get("sm_isin") or "").strip() not in allowed_isins
                            or (alias and record.get("sm_name") not in alias["issuer_names"])):
                        self.audit["excluded_identity"] += 1
                        continue
                    filed = parse_time(record.get("an_dt"))
                    disseminated = parse_time(record.get("exchdisstime"))
                    # Do not use the board/period date or file submission time alone.
                    known = max(filed, disseminated)+timedelta(seconds=60)
                    ts = ist_datetime_to_ns(known)
                    subject = record["desc"]
                    if not isinstance(subject,str) or not subject.strip():
                        raise ValueError("Missing subject")
                    key = (identity["instrument_id"],str(record["seq_id"]))
                    event = (ts,category(subject))
                    if key in seen:
                        if seen[key] != event:
                            raise RuntimeError("Conflicting announcement sequence")
                        self.audit["duplicates"] += 1
                        continue
                    seen[key] = event
                    groups[identity["instrument_id"]].append(event)
                    self.audit["accepted_records"] += 1
                    self.audit["category_"+event[1]] += 1
                except (ValueError, KeyError, TypeError):
                    self.audit["excluded_timestamp_or_subject"] += 1
        self.series = {}
        for identifier, events in groups.items():
            events.sort()
            self.series[identifier] = ([e[0] for e in events],events)

    def verify(self):
        if hashlib.sha256((self.root/"manifest.json").read_bytes()).hexdigest() != self.manifest_sha256:
            raise RuntimeError("Announcement manifest changed during evaluation")
        for name,meta in self.manifest["chunks"].items():
            if hashlib.sha256((self.root/name).read_bytes()).hexdigest() != meta["sha256"]:
                raise RuntimeError("Announcement source changed during evaluation")
        if self.issuer and (hashlib.sha256(self.issuer_path.read_bytes()).hexdigest()!=self.issuer_sha256
                            or hashlib.sha256(self.master_path.read_bytes()).hexdigest()!=self.issuer["master_sha256"]):
            raise RuntimeError("News issuer identity evidence changed during evaluation")

    def vector(self, row):
        identifier, ts = row["instrument_id"], row["ts_ns"]
        covered = identifier in self.ids
        times, events = self.series.get(identifier,([],[]))
        left = bisect.bisect_right(times,ts-72*HOUR_NS)
        right = bisect.bisect_right(times,ts)
        recent = events[left:right]
        today = [e for e in recent if e[0] > ts-24*HOUR_NS]
        counts = Counter(e[1] for e in today)
        values = [float(covered), math.log1p(len(today)), math.log1p(len(recent)),
                  min(1.0,(ts-recent[-1][0])/(72*HOUR_NS)) if recent else 1.0,
                  math.log1p(counts["earnings"]), math.log1p(sum(e[1]=="earnings" for e in recent))]
        values += [math.log1p(counts[c]) for c in ["board","business","rating","management","regulatory","analyst"]]
        values += [float(any(t >= ts-1.5*HOUR_NS and c in ["earnings","board","business","rating","regulatory"] for t,c in today))]
        assert len(values)==len(FEATURES) and all(math.isfinite(x) for x in values)
        return values


def enrich(rows, events):
    return [dict(row,x=row["x"]+events.vector(row)) for row in rows]
