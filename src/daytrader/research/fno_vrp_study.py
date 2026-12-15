"""Honest NIFTY VRP Regime, Tail-Risk & Real NSE F&O Bhavcopy Validation Study.

Separates strictly:
  (A) Spot/VIX Intraday Excursion & Tail-Risk Study across real 1m NIFTY + 5m India VIX
      sessions (strict Train: 2022-01-03..2025-12-31 vs Validation: 2026-01-01..2026-08-24;
      never touches consumed 2026-08-25..2026-11-20 dates).
  (B) ₹0 Official NSE UDiFF F&O Daily Bhavcopy Sanity Check on real traded NIFTY weekly
      option OHLC premiums vs Black-76 theoretical open-to-close decay (explicitly
      documenting daily-bar vs live-tick limitations; never claiming live profitability
      or replacing >=5 live captured sessions starting 25 Nov 2026).

Saves sealed, reproducible artifacts (`results.json`, `bhavcopy_validation.json`,
`results.html`) under `data/research/fno-vrp-v1/`. Strictly paper/research only.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import html
import io
import json
import math
import statistics
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from daytrader.core.clock import ns_to_ist_dt
from daytrader.engine_cli import eval_vrp_study_batch


NIFTY_ID = "NSE:IDX:NIFTY50"
VIX_ID = "NSE:IDX:INDIAVIX"
NSE_FO_BHAVCOPY_URL = (
    "https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{ymd}_F_0000.csv.zip"
)


@dataclass(frozen=True)
class SessionMetric:
    trade_date: str
    split: str  # "train" (<=2025-12-31) or "validation" (2026-01-01..2026-08-24)
    weekday: str
    bar_count: int
    open_spot: float
    spot_0930: float
    high_0915_0930: float
    low_0915_0930: float
    high_0930_1505: float
    low_0930_1505: float
    close_1505: float
    close_1530: float
    prev_close: Optional[float]
    open_gap_pct: Optional[float]
    early_range_pct: float
    early_drift_pct: float
    max_up_0930_1505_pct: float
    max_dn_0930_1505_pct: float
    max_abs_exc_pct: float
    max_abs_exc_pts: float
    close_abs_move_pct: float
    close_abs_move_pts: float
    intraday_rv_pct: float
    trailing_rv10_pct: Optional[float]
    trailing_rv20_pct: Optional[float]
    vix_0930: Optional[float]
    vrp_vs_rv20: Optional[float]
    vrp_vs_intraday: Optional[float]


def _quantile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    pos = (len(sorted_vals) - 1) * q
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)


def _dist_summary(vals: Sequence[float]) -> Dict[str, Any]:
    if not vals:
        return {"count": 0}
    s = sorted(vals)
    return {
        "count": len(s),
        "mean": round(sum(s) / len(s), 4),
        "p50": round(_quantile(s, 0.50), 4),
        "p75": round(_quantile(s, 0.75), 4),
        "p85": round(_quantile(s, 0.85), 4),
        "p90": round(_quantile(s, 0.90), 4),
        "p95": round(_quantile(s, 0.95), 4),
        "p99": round(_quantile(s, 0.99), 4),
        "max": round(s[-1], 4),
    }


def load_vix_0930_by_date(vix_dir: Path) -> Dict[str, float]:
    """Load strictly causal India VIX bar closed <= 09:30 IST for each trading date."""
    best: Dict[str, Tuple[int, float]] = {}
    if not vix_dir.exists():
        return {}
    for path in sorted(vix_dir.glob("*.jsonl.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                if row.get("event_type") != "BarEvent":
                    continue
                p = row["payload"]
                if p.get("instrument_id") != VIX_ID:
                    continue
                ts_close = int(p["ts_close_ns"])
                dt = ns_to_ist_dt(ts_close)
                hms = dt.strftime("%H:%M:%S")
                if not ("09:15:00" <= hms <= "09:30:00"):
                    continue
                day = dt.date().isoformat()
                val = float(p["close"])
                if val > 0.0 and (day not in best or ts_close > best[day][0]):
                    best[day] = (ts_close, val)
    return {d: v for d, (_, v) in best.items()}


def _find_nifty_bar_file(day_dir: Path) -> Optional[Path]:
    """Identify the NIFTY50 1m bar gzip shard in a nominal-v3 day directory."""
    # Fast check: check which shard contains NSE:IDX:NIFTY50 on first line
    for path in sorted(day_dir.glob("bars_1m*.jsonl.gz")):
        try:
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                first = fh.readline().strip()
                if not first:
                    continue
                if NIFTY_ID in first:
                    return path
        except OSError:
            continue
    return None


def load_nifty_sessions(
    archive_roots: Sequence[Path],
    vix_0930: Dict[str, float],
    max_date: str = "2026-08-24",
) -> Tuple[List[SessionMetric], List[Dict[str, Any]]]:
    """Load complete NIFTY 1m sessions and compute strictly causal gap/VRP/excursion metrics."""
    day_dirs: Dict[str, Path] = {}
    for root in archive_roots:
        if not root.exists():
            continue
        for d in sorted(root.glob("date=*")):
            if not d.is_dir():
                continue
            day = d.name[5:]
            if day <= max_date:
                day_dirs[day] = d

    raw_sessions: List[Tuple[str, List[Dict[str, Any]]]] = []
    exclusions: List[Dict[str, Any]] = []

    for day in sorted(day_dirs.keys()):
        day_dir = day_dirs[day]
        nf = _find_nifty_bar_file(day_dir)
        if nf is None:
            exclusions.append({"date": day, "reason": "MISSING_NIFTY_SHARD"})
            continue
        bars: List[Dict[str, Any]] = []
        with gzip.open(nf, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                if row.get("event_type") != "BarEvent":
                    continue
                p = row["payload"]
                if p.get("instrument_id") != NIFTY_ID:
                    continue
                bars.append(p)
        bars.sort(key=lambda b: int(b["ts_close_ns"]))
        # Deduplicate by ts_open_ns
        dedup: Dict[int, Dict[str, Any]] = {}
        for b in bars:
            dedup[int(b["ts_open_ns"])] = b
        ordered = [dedup[k] for k in sorted(dedup.keys())]
        if len(ordered) < 350:
            exclusions.append({"date": day, "reason": f"INCOMPLETE_SESSION({len(ordered)}_bars)"})
            continue
        raw_sessions.append((day, ordered))

    metrics: List[SessionMetric] = []
    prior_closes: List[float] = []
    prior_intraday_rvs: List[float] = []

    for day, bars in raw_sessions:
        open_spot = float(bars[0]["open"])
        close_1530 = float(bars[-1]["close"])
        if open_spot <= 0 or close_1530 <= 0:
            exclusions.append({"date": day, "reason": "INVALID_PRICES"})
            continue

        early_bars = []
        hold_bars = []
        spot_0930 = 0.0
        close_1505 = 0.0
        log_ret_sq = 0.0
        prev_c = open_spot

        for b in bars:
            dt = ns_to_ist_dt(int(b["ts_close_ns"]))
            hms = dt.strftime("%H:%M:%S")
            c = float(b["close"])
            if prev_c > 0 and c > 0:
                lr = math.log(c / prev_c)
                log_ret_sq += lr * lr
            prev_c = c
            if "09:15:00" <= hms <= "09:30:00":
                early_bars.append(b)
                spot_0930 = c
            if "09:31:00" <= hms <= "15:05:00":
                hold_bars.append(b)
                close_1505 = c

        if not early_bars or not hold_bars or spot_0930 <= 0 or close_1505 <= 0:
            exclusions.append({"date": day, "reason": "MISSING_EARLY_OR_HOLD_WINDOW"})
            continue

        hi_early = max(float(b["high"]) for b in early_bars)
        lo_early = min(float(b["low"]) for b in early_bars)
        hi_hold = max(float(b["high"]) for b in hold_bars)
        lo_hold = min(float(b["low"]) for b in hold_bars)

        intraday_rv_pct = math.sqrt(log_ret_sq * 252.0) * 100.0
        prev_close = prior_closes[-1] if prior_closes else None
        open_gap_pct = (
            ((open_spot / prev_close) - 1.0) * 100.0 if (prev_close and prev_close > 0) else None
        )
        # Strictly causal trailing realized vol using prior sessions ONLY
        trailing_rv10 = None
        trailing_rv20 = None
        if len(prior_closes) >= 11:
            rets10 = [
                math.log(prior_closes[i] / prior_closes[i - 1])
                for i in range(len(prior_closes) - 10, len(prior_closes))
            ]
            trailing_rv10 = statistics.pstdev(rets10) * math.sqrt(252.0) * 100.0
        if len(prior_closes) >= 21:
            rets20 = [
                math.log(prior_closes[i] / prior_closes[i - 1])
                for i in range(len(prior_closes) - 20, len(prior_closes))
            ]
            trailing_rv20 = statistics.pstdev(rets20) * math.sqrt(252.0) * 100.0

        early_range_pct = ((hi_early - lo_early) / open_spot) * 100.0
        early_drift_pct = abs(spot_0930 - open_spot) / open_spot * 100.0
        max_up_pct = max(0.0, (hi_hold / spot_0930 - 1.0) * 100.0)
        max_dn_pct = max(0.0, (1.0 - lo_hold / spot_0930) * 100.0)
        max_abs_pct = max(max_up_pct, max_dn_pct)
        max_abs_pts = max(max(0.0, hi_hold - spot_0930), max(0.0, spot_0930 - lo_hold))
        close_abs_pct = abs(close_1505 / spot_0930 - 1.0) * 100.0
        close_abs_pts = abs(close_1505 - spot_0930)

        vix = vix_0930.get(day)
        vrp20 = (vix - trailing_rv20) if (vix is not None and trailing_rv20 is not None) else None
        vrp_intra = (vix - intraday_rv_pct) if vix is not None else None
        wd = date.fromisoformat(day).strftime("%a")
        split = "train" if day <= "2025-12-31" else "validation"

        metrics.append(
            SessionMetric(
                trade_date=day,
                split=split,
                weekday=wd,
                bar_count=len(bars),
                open_spot=round(open_spot, 2),
                spot_0930=round(spot_0930, 2),
                high_0915_0930=round(hi_early, 2),
                low_0915_0930=round(lo_early, 2),
                high_0930_1505=round(hi_hold, 2),
                low_0930_1505=round(lo_hold, 2),
                close_1505=round(close_1505, 2),
                close_1530=round(close_1530, 2),
                prev_close=round(prev_close, 2) if prev_close is not None else None,
                open_gap_pct=round(open_gap_pct, 4) if open_gap_pct is not None else None,
                early_range_pct=round(early_range_pct, 4),
                early_drift_pct=round(early_drift_pct, 4),
                max_up_0930_1505_pct=round(max_up_pct, 4),
                max_dn_0930_1505_pct=round(max_dn_pct, 4),
                max_abs_exc_pct=round(max_abs_pct, 4),
                max_abs_exc_pts=round(max_abs_pts, 2),
                close_abs_move_pct=round(close_abs_pct, 4),
                close_abs_move_pts=round(close_abs_pts, 2),
                intraday_rv_pct=round(intraday_rv_pct, 4),
                trailing_rv10_pct=round(trailing_rv10, 4) if trailing_rv10 is not None else None,
                trailing_rv20_pct=round(trailing_rv20, 4) if trailing_rv20 is not None else None,
                vix_0930=round(vix, 4) if vix is not None else None,
                vrp_vs_rv20=round(vrp20, 4) if vrp20 is not None else None,
                vrp_vs_intraday=round(vrp_intra, 4) if vrp_intra is not None else None,
            )
        )
        prior_closes.append(close_1530)
        prior_intraday_rvs.append(intraday_rv_pct)

    return metrics, exclusions


def _vix_bucket(vix: Optional[float]) -> str:
    if vix is None:
        return "MISSING"
    if vix < 12.0:
        return "<12"
    if vix < 15.0:
        return "12-15"
    if vix < 18.0:
        return "15-18"
    if vix < 22.0:
        return "18-22"
    return ">=22"


def _gap_bucket(gap: Optional[float]) -> str:
    if gap is None:
        return "MISSING"
    ag = abs(gap)
    if ag <= 0.50:
        return "<=0.50%"
    if ag <= 1.00:
        return "0.50-1.00%"
    if ag <= 1.25:
        return "1.00-1.25%"
    return ">1.25%"


def _early_range_bucket(rng: float) -> str:
    if rng <= 0.50:
        return "<=0.50%"
    if rng <= 0.85:
        return "0.50-0.85%"
    return ">0.85%"


def passes_vrp_filter(
    s: SessionMetric,
    max_gap_pct: float = 1.25,
    max_early_range_pct: float = 0.85,
    min_vix: float = 10.0,
    max_vix: float = 25.0,
    min_vrp_pts: float = 2.0,
) -> bool:
    if s.open_gap_pct is not None and abs(s.open_gap_pct) > max_gap_pct:
        return False
    if s.early_range_pct > max_early_range_pct or s.early_drift_pct > max_early_range_pct:
        return False
    if s.vix_0930 is None or not (min_vix <= s.vix_0930 <= max_vix):
        return False
    if s.vrp_vs_rv20 is None or s.vrp_vs_rv20 < min_vrp_pts:
        return False
    return True


def summarize_split(rows: Sequence[SessionMetric]) -> Dict[str, Any]:
    if not rows:
        return {"sessions": 0}
    filtered = [r for r in rows if passes_vrp_filter(r)]
    vix_rows = [r for r in rows if r.vix_0930 is not None]
    vrp_pos_intra = sum(1 for r in vix_rows if (r.vrp_vs_intraday or -999) > 0)
    vrp20_rows = [r for r in rows if r.vrp_vs_rv20 is not None]
    vrp_pos_rv20 = sum(1 for r in vrp20_rows if (r.vrp_vs_rv20 or -999) > 0)

    def _stratify(items: Sequence[SessionMetric], key_fn, order: Sequence[str]) -> Dict[str, Any]:
        groups: Dict[str, List[SessionMetric]] = defaultdict(list)
        for it in items:
            groups[key_fn(it)].append(it)
        out = {}
        for k in order:
            g = groups.get(k, [])
            if not g:
                continue
            out[k] = {
                "sessions": len(g),
                "max_abs_exc_pct": _dist_summary([x.max_abs_exc_pct for x in g]),
                "max_abs_exc_pts": _dist_summary([x.max_abs_exc_pts for x in g]),
                "close_abs_move_pct": _dist_summary([x.close_abs_move_pct for x in g]),
                "breach_075pct_rate": round(sum(1 for x in g if x.max_abs_exc_pct >= 0.75) / len(g), 4),
                "breach_100pct_rate": round(sum(1 for x in g if x.max_abs_exc_pct >= 1.00) / len(g), 4),
                "breach_200pts_rate": round(sum(1 for x in g if x.max_abs_exc_pts >= 200.0) / len(g), 4),
            }
        return out

    def _breach_table(items: Sequence[SessionMetric]) -> Dict[str, Any]:
        n = max(1, len(items))
        return {
            "sessions": len(items),
            "by_points": {
                str(pts): {
                    "intraday_touch_rate": round(sum(1 for x in items if x.max_abs_exc_pts >= pts) / n, 4),
                    "close_1505_breach_rate": round(sum(1 for x in items if x.close_abs_move_pts >= pts) / n, 4),
                }
                for pts in (100, 150, 200, 250, 300)
            },
            "by_pct": {
                f"{pct:.2f}%": {
                    "intraday_touch_rate": round(sum(1 for x in items if x.max_abs_exc_pct >= pct) / n, 4),
                    "close_1505_breach_rate": round(sum(1 for x in items if x.close_abs_move_pct >= pct) / n, 4),
                }
                for pct in (0.50, 0.75, 1.00, 1.25, 1.50)
            },
        }

    return {
        "sessions": len(rows),
        "date_range": [rows[0].trade_date, rows[-1].trade_date],
        "vix_stats": _dist_summary([r.vix_0930 for r in vix_rows if r.vix_0930 is not None]),
        "intraday_rv_stats": _dist_summary([r.intraday_rv_pct for r in rows]),
        "vrp_vs_intraday_mean": round(
            statistics.mean(r.vrp_vs_intraday for r in vix_rows if r.vrp_vs_intraday is not None), 4
        )
        if vix_rows
        else None,
        "vrp_vs_intraday_positive_rate": round(vrp_pos_intra / max(1, len(vix_rows)), 4),
        "vrp_vs_rv20_mean": round(
            statistics.mean(r.vrp_vs_rv20 for r in vrp20_rows if r.vrp_vs_rv20 is not None), 4
        )
        if vrp20_rows
        else None,
        "vrp_vs_rv20_positive_rate": round(vrp_pos_rv20 / max(1, len(vrp20_rows)), 4),
        "overall_max_abs_exc_pct": _dist_summary([r.max_abs_exc_pct for r in rows]),
        "overall_max_abs_exc_pts": _dist_summary([r.max_abs_exc_pts for r in rows]),
        "overall_close_abs_move_pct": _dist_summary([r.close_abs_move_pct for r in rows]),
        "filtered_sessions": len(filtered),
        "filtered_retention_rate": round(len(filtered) / len(rows), 4),
        "filtered_max_abs_exc_pct": _dist_summary([r.max_abs_exc_pct for r in filtered]),
        "filtered_max_abs_exc_pts": _dist_summary([r.max_abs_exc_pts for r in filtered]),
        "filtered_close_abs_move_pct": _dist_summary([r.close_abs_move_pct for r in filtered]),
        "breach_unfiltered": _breach_table(rows),
        "breach_filtered": _breach_table(filtered),
        "by_vix_bucket": _stratify(rows, lambda r: _vix_bucket(r.vix_0930), ["<12", "12-15", "15-18", "18-22", ">=22"]),
        "by_gap_bucket": _stratify(rows, lambda r: _gap_bucket(r.open_gap_pct), ["<=0.50%", "0.50-1.00%", "1.00-1.25%", ">1.25%"]),
        "by_early_range_bucket": _stratify(rows, lambda r: _early_range_bucket(r.early_range_pct), ["<=0.50%", "0.50-0.85%", ">0.85%"]),
        "by_weekday": _stratify(rows, lambda r: r.weekday, ["Mon", "Tue", "Wed", "Thu", "Fri"]),
    }


def fetch_or_load_bhavcopy(trade_date: str, cache_dir: Path) -> Optional[Path]:
    """Download official free NSE UDiFF F&O daily bhavcopy ZIP once and cache locally."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    ymd = trade_date.replace("-", "")
    dest = cache_dir / f"BhavCopy_NSE_FO_0_0_0_{ymd}_F_0000.csv.zip"
    if dest.exists() and zipfile.is_zipfile(dest):
        return dest
    url = NSE_FO_BHAVCOPY_URL.format(ymd=ymd)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            if resp.status != 200:
                return None
            blob = resp.read()
        if len(blob) < 1000:
            return None
        tmp = dest.with_suffix(".tmp")
        tmp.write_bytes(blob)
        tmp.replace(dest)
        return dest
    except (urllib.error.URLError, TimeoutError, OSError):
        return None


def validate_real_bhavcopy_condors(
    sessions: Sequence[SessionMetric],
    cache_dir: Path,
    short_offset_pts: float = 200.0,
    wing_width_pts: float = 200.0,
    sample_count: int = 20,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """₹0 real-option sanity check against official NSE F&O daily bhavcopy OHLC premiums.

    Compares actual traded nearest-expiry NIFTY Iron Condor open-to-close decay against
    Black-76 theoretical open-to-close decay on the exact same contracts (evaluated in one
    batched Rust `engine-batch` call via `vrp_study_eval`).
    Explicitly NOT a live-tick profitability claim (daily bars have no 09:30 quote,
    no bid-ask spread/depth, and no intraday stop-loss path).
    """
    sample = list(sessions[-sample_count:]) if len(sessions) >= sample_count else list(sessions)
    rows_out: List[Dict[str, Any]] = []
    fetched = 0
    missing = 0
    batch_requests: List[Dict[str, Any]] = []
    batch_meta: List[Tuple[SessionMetric, Path]] = []

    for s in sample:
        zpath = fetch_or_load_bhavcopy(s.trade_date, cache_dir)
        if zpath is None:
            missing += 1
            continue
        fetched += 1
        by_exp_strike: Dict[str, Dict[Tuple[float, str], Dict[str, float]]] = defaultdict(dict)
        lot_size = 65
        with zipfile.ZipFile(zpath) as zf:
            csv_name = zf.namelist()[0]
            with zf.open(csv_name) as fh:
                reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8"))
                for row in reader:
                    if row.get("TckrSymb") != "NIFTY" or row.get("FinInstrmTp") != "IDO":
                        continue
                    exp = (row.get("XpryDt") or "").strip()
                    if exp < s.trade_date:
                        continue
                    opn = float(row.get("OpnPric") or 0.0)
                    cls = float(row.get("ClsPric") or 0.0)
                    vol = int(float(row.get("TtlTradgVol") or 0.0))
                    if opn <= 0.0 or cls <= 0.0 or vol <= 0:
                        continue
                    strike = round(float(row["StrkPric"]), 2)
                    right = row["OptnTp"].strip().upper()
                    if strike <= 0.0 or right not in ("CE", "PE"):
                        continue
                    lot_size = int(float(row.get("NewBrdLotQty") or 65))
                    raw_hi = float(row.get("HghPric") or opn)
                    raw_lo = float(row.get("LwPric") or cls)
                    hi = max(opn, cls, raw_hi)
                    lo = min(opn, cls, raw_lo) if raw_lo > 0.0 else min(opn, cls)
                    by_exp_strike[exp][(strike, right)] = {
                        "open": opn,
                        "high": hi,
                        "low": lo,
                        "close": cls,
                        "volume": float(vol),
                        "oi": float(row.get("OpnIntrst") or 0.0),
                    }

        if not by_exp_strike:
            continue
        nearest_exp = min(by_exp_strike.keys())
        chain = by_exp_strike[nearest_exp]
        chain_rows = [
            {
                "strike": k,
                "right": r,
                "open": q["open"],
                "high": q["high"],
                "low": q["low"],
                "close": q["close"],
            }
            for (k, r), q in sorted(chain.items())
        ]
        batch_requests.append(
            {
                "trade_date": s.trade_date,
                "nearest_expiry": nearest_exp,
                "open_spot": s.open_spot,
                "close_spot": s.close_1530,
                "entry_vix": s.vix_0930,
                "offset_mode": "fixed",
                "offset_value": short_offset_pts,
                "wing_width": wing_width_pts,
                "min_vix": 0.0,
                "max_vix": 1000.0,
                "max_open_gap_pct": 1000.0,
                "dte_bucket": "any",
                "min_open_credit": None,
                "require_vix": False,
                "lot_size": lot_size,
                "spread_multipliers": [0.0],
                "include_black76_benchmark": True,
                "chain": chain_rows,
            }
        )
        batch_meta.append((s, zpath))

    batch_results = (
        eval_vrp_study_batch(batch_requests, engine_path=engine_path, timeout_sec=120.0)
        if batch_requests
        else []
    )
    for (s, zpath), res in zip(batch_meta, batch_results):
        if res.get("status") != "evaluated":
            continue
        sc0 = res["scenarios"][0]
        b76 = res["black76_benchmark"]
        real_open_credit = float(res["raw_open_credit_per_qty"])
        real_close_cost = float(res["raw_close_cost_per_qty"])
        real_gross_inr = float(res["raw_gross_pre_spread_inr"])
        fees_2026 = float(sc0["fees_2026_inr"])
        rows_out.append(
            {
                "trade_date": s.trade_date,
                "nearest_expiry": res["nearest_expiry"],
                "dte_calendar_days": max(0, int(res["dte"])),
                "lot_size": int(res["lot_size"]),
                "open_spot": s.open_spot,
                "close_spot": s.close_1530,
                "vix_0930": s.vix_0930,
                "passed_causal_filter": passes_vrp_filter(s),
                "strikes": res["strikes"],
                "real_open_credit_per_qty": round(real_open_credit, 2),
                "real_close_cost_per_qty": round(real_close_cost, 2),
                "real_gross_open_to_close_inr": round(real_gross_inr, 2),
                "fees_2026_inr": round(fees_2026, 2),
                "real_net_before_spread_inr": round(real_gross_inr - fees_2026, 2),
                "b76_open_credit_per_qty": round(float(b76["b76_open_credit_per_qty"]), 2),
                "b76_gross_open_to_close_inr": round(float(b76["b76_gross_open_to_close_inr"]), 2),
                "credit_pricing_gap_real_minus_b76": round(float(b76["credit_pricing_gap_real_minus_b76"]), 2),
                "pnl_gap_real_minus_b76_inr": round(float(b76["pnl_gap_real_minus_b76_inr"]), 2),
                "bhavcopy_sha256": hashlib.sha256(zpath.read_bytes()).hexdigest()[:16],
            }
        )

    pricing_gaps = [abs(r["credit_pricing_gap_real_minus_b76"]) for r in rows_out]
    pnl_gaps = [abs(r["pnl_gap_real_minus_b76_inr"]) for r in rows_out]
    return {
        "kind": "nse_fo_daily_bhavcopy_sanity_check",
        "source": "Official public NSE UDiFF F&O Daily Bhavcopy (nsearchives.nseindia.com, INR 0)",
        "short_offset_points": short_offset_pts,
        "wing_width_points": wing_width_pts,
        "sessions_requested": len(sample),
        "bhavcopy_files_fetched": fetched,
        "bhavcopy_files_missing": missing,
        "sessions_evaluated": len(rows_out),
        "summary": {
            "mean_real_open_credit_per_qty": round(
                statistics.mean(r["real_open_credit_per_qty"] for r in rows_out), 2
            )
            if rows_out
            else 0.0,
            "mean_b76_open_credit_per_qty": round(
                statistics.mean(r["b76_open_credit_per_qty"] for r in rows_out), 2
            )
            if rows_out
            else 0.0,
            "median_abs_credit_gap_real_vs_b76": round(statistics.median(pricing_gaps), 2)
            if pricing_gaps
            else 0.0,
            "median_abs_pnl_gap_real_vs_b76_inr": round(statistics.median(pnl_gaps), 2)
            if pnl_gaps
            else 0.0,
            "total_real_gross_open_to_close_inr": round(
                sum(r["real_gross_open_to_close_inr"] for r in rows_out), 2
            ),
            "total_2026_fees_inr": round(sum(r["fees_2026_inr"] for r in rows_out), 2),
            "total_real_net_before_spread_inr": round(
                sum(r["real_net_before_spread_inr"] for r in rows_out), 2
            ),
            "filtered_sessions_count": sum(1 for r in rows_out if r["passed_causal_filter"]),
            "filtered_real_net_before_spread_inr": round(
                sum(r["real_net_before_spread_inr"] for r in rows_out if r["passed_causal_filter"]),
                2,
            ),
        },
        "limitations": [
            "Daily bhavcopy Open is the 09:15 opening trade/auction print, NOT the 09:30 live order book.",
            "Daily bhavcopy Close is the 15:30 closing price, NOT a 15:05/15:12 intraday exit.",
            "Daily bars contain ZERO bid-ask spread, ZERO displayed depth, ZERO slippage, and ZERO intraday stop-loss path.",
            "This sanity check demonstrates real NSE option premium levels & skew divergence vs Black-76 ONLY; it does NOT establish live/paper profitability or replace >=5 live captured sessions from record-daemon starting 25 Nov 2026.",
        ],
        "sessions": rows_out,
    }


def render_html_report(report: Dict[str, Any]) -> str:
    train = report["train"]
    val = report["validation"]
    bhav = report.get("bhavcopy_sanity_check", {})
    rec = report["recommended_non_overfit_config"]

    def _fmt(v: Any) -> str:
        return html.escape(str(v))

    def _bucket_rows(d: Dict[str, Any]) -> str:
        out = []
        for k, v in d.items():
            out.append(
                f"<tr><td>{_fmt(k)}</td><td>{v['sessions']}</td>"
                f"<td>{v['max_abs_exc_pct']['p50']:.2f}%</td>"
                f"<td>{v['max_abs_exc_pct']['p90']:.2f}%</td>"
                f"<td>{v['max_abs_exc_pct']['p95']:.2f}%</td>"
                f"<td>{v['max_abs_exc_pts']['p90']:.0f}</td>"
                f"<td>{v['breach_100pct_rate']*100:.1f}%</td></tr>"
            )
        return "\n".join(out)

    bhav_rows = []
    for r in bhav.get("sessions", []):
        bhav_rows.append(
            f"<tr><td>{_fmt(r['trade_date'])}</td><td>{_fmt(r['nearest_expiry'])} (DTE {r['dte_calendar_days']})</td>"
            f"<td>{'YES' if r['passed_causal_filter'] else 'SKIP'}</td>"
            f"<td>₹{r['real_open_credit_per_qty']:.2f}</td>"
            f"<td>₹{r['b76_open_credit_per_qty']:.2f}</td>"
            f"<td>₹{r['real_gross_open_to_close_inr']:+.2f}</td>"
            f"<td>₹{r['fees_2026_inr']:.2f}</td>"
            f"<td>₹{r['real_net_before_spread_inr']:+.2f}</td>"
            f"<td>₹{r['pnl_gap_real_minus_b76_inr']:+.2f}</td></tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>NIFTY VRP Regime, Tail-Risk &amp; NSE Bhavcopy Validation Study (fno-vrp-v1)</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 24px auto; max-width: 1120px; color: #1b222c; line-height: 1.5; }}
  h1, h2, h3 {{ color: #0f172a; }}
  .banner {{ background: #fff7ed; border-left: 4px solid #ea580c; padding: 12px 16px; margin: 16px 0; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(230px, 1fr)); gap: 12px; margin: 16px 0; }}
  .card {{ background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 8px; padding: 12px 14px; }}
  .card .k {{ font-size: 12px; color: #475569; text-transform: uppercase; }}
  .card .v {{ font-size: 20px; font-weight: 700; margin-top: 4px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 12px 0 24px; font-size: 13px; }}
  th, td {{ border: 1px solid #cbd5e1; padding: 6px 8px; text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ background: #f1f5f9; }}
  code {{ background: #f1f5f9; padding: 2px 5px; border-radius: 4px; }}
</style>
</head>
<body>
<h1>NIFTY VRP Regime, Tail-Risk &amp; NSE Bhavcopy Validation Study (<code>fno-vrp-v1</code>)</h1>
<div class="banner">
  <strong>Anti-Illusion &amp; Safety Notice:</strong> Strictly <code>paper_only</code> (<code>live_execution_enabled = false</code>).
  This study calibrates NIFTY intraday spot excursions, VRP regime filters, and strike/stop geometry on historical spot+VIX data
  (Train: <code>2022–2025</code> vs Validation: <code>2026-01..08</code>) plus a ₹0 daily NSE F&amp;O bhavcopy sanity check.
  <strong>Neither synthetic Black-76 nor daily bhavcopy bars establish live/paper profitability</strong> — real option-chain calibration requires
  &ge;5 full live captured sessions from <code>record-daemon</code> starting 25 Nov 2026 via <code>fno_calibration.py</code>.
</div>

<h2>1. Headline Train (2022–2025) vs Validation (2026-01..08) Metrics</h2>
<div class="grid">
  <div class="card"><div class="k">Train Sessions</div><div class="v">{train['sessions']}</div><div>{train['date_range'][0]} &rarr; {train['date_range'][1]}</div></div>
  <div class="card"><div class="k">Validation Sessions</div><div class="v">{val['sessions']}</div><div>{val['date_range'][0]} &rarr; {val['date_range'][1]}</div></div>
  <div class="card"><div class="k">Train VIX &minus; Intraday RV</div><div class="v">+{train['vrp_vs_intraday_mean']:.2f} vol pts</div><div>Positive on {train['vrp_vs_intraday_positive_rate']*100:.1f}% of days</div></div>
  <div class="card"><div class="k">Val VIX &minus; Intraday RV</div><div class="v">+{val['vrp_vs_intraday_mean']:.2f} vol pts</div><div>Positive on {val['vrp_vs_intraday_positive_rate']*100:.1f}% of days</div></div>
  <div class="card"><div class="k">Train Filtered Retention</div><div class="v">{train['filtered_retention_rate']*100:.1f}% ({train['filtered_sessions']}d)</div><div>p90 exc: {train['filtered_max_abs_exc_pct']['p90']:.2f}% ({train['filtered_max_abs_exc_pts']['p90']:.0f} pts)</div></div>
  <div class="card"><div class="k">Val Filtered Retention</div><div class="v">{val['filtered_retention_rate']*100:.1f}% ({val['filtered_sessions']}d)</div><div>p90 exc: {val['filtered_max_abs_exc_pct']['p90']:.2f}% ({val['filtered_max_abs_exc_pts']['p90']:.0f} pts)</div></div>
</div>

<h2>2. Intraday Excursion (09:30 &rarr; 15:05 IST) by VIX Bucket — Train vs Validation</h2>
<h3>Train (2022–2025)</h3>
<table>
  <thead><tr><th>VIX Bucket</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(train['by_vix_bucket'])}</tbody>
</table>
<h3>Validation (2026-01..08)</h3>
<table>
  <thead><tr><th>VIX Bucket</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(val['by_vix_bucket'])}</tbody>
</table>

<h2>3. Shock-Day Tail Risk by Opening Gap &amp; Early 15m Range (Train 2022–2025)</h2>
<table>
  <thead><tr><th>Opening Gap</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(train['by_gap_bucket'])}</tbody>
</table>
<table>
  <thead><tr><th>09:15–09:30 Range</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(train['by_early_range_bucket'])}</tbody>
</table>

<h2>4. Weekday Distribution (Train 2022–2025 vs Validation 2026-01..08)</h2>
<table>
  <thead><tr><th>Weekday (Train)</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(train['by_weekday'])}</tbody>
</table>
<table>
  <thead><tr><th>Weekday (Val 2026)</th><th>Sessions</th><th>p50 Exc %</th><th>p90 Exc %</th><th>p95 Exc %</th><th>p90 Pts</th><th>&ge;1.00% Touch</th></tr></thead>
  <tbody>{_bucket_rows(val['by_weekday'])}</tbody>
</table>

<h2>5. Recommended Non-Overfit Paper Config (Selected Strictly From Train Quantiles)</h2>
<pre>{html.escape(json.dumps(rec, indent=2))}</pre>

<h2>6. ₹0 Real Official NSE F&amp;O Daily Bhavcopy Sanity Check ({bhav.get('sessions_evaluated', 0)} Sessions)</h2>
<p><strong>Note:</strong> Daily Open (09:15) to Close (15:30) traded NIFTY weekly option prices — ZERO bid-ask spread/slippage and ZERO intraday stop-loss path. Demonstrates actual NSE option pricing &amp; skew gap vs naive Black-76 (median |credit gap| = ₹{bhav.get('summary', {}).get('median_abs_credit_gap_real_vs_b76', 0):.2f}/qty, median |P&amp;L gap| = ₹{bhav.get('summary', {}).get('median_abs_pnl_gap_real_vs_b76_inr', 0):.2f}/lot).</p>
<table>
  <thead><tr><th>Date</th><th>Expiry</th><th>Filter</th><th>Real Open Cr</th><th>B76 Open Cr</th><th>Real Gross O&rarr;C</th><th>2026 Fees</th><th>Real Net (pre-spread)</th><th>Real&minus;B76 Gap</th></tr></thead>
  <tbody>{"".join(bhav_rows)}</tbody>
</table>
</body>
</html>
"""


def run_vrp_study(
    archive_roots: Sequence[Path],
    vix_dir: Path,
    output_dir: Path,
    fetch_bhavcopy: bool = True,
    bhavcopy_sample: int = 20,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    vix_map = load_vix_0930_by_date(vix_dir)
    sessions, exclusions = load_nifty_sessions(archive_roots, vix_map, max_date="2026-08-24")
    train_rows = [s for s in sessions if s.split == "train"]
    val_rows = [s for s in sessions if s.split == "validation"]

    train_summary = summarize_split(train_rows)
    val_summary = summarize_split(val_rows)

    # Pick sensible, non-overfit defaults strictly from train filtered quantiles (NOT synthetic P&L!)
    train_p85_pts = train_summary["filtered_max_abs_exc_pts"].get("p85", 200.0)
    rec_short_offset = float(max(150, min(250, int(round(train_p85_pts / 50.0) * 50))))
    recommended_cfg = {
        "underlying": "NIFTY",
        "lots": 1,
        "short_offset_points": rec_short_offset,
        "wing_width_points": 200.0,
        "entry_start_hms": "09:30:00",
        "entry_cutoff_hms": "11:30:00",
        "exit_hms": "15:05:00",
        "min_vrp_vol_pts": 2.0,
        "min_atm_iv_pct": 10.0,
        "max_atm_iv_pct": 25.0,
        "max_open_gap_pct": 1.25,
        "max_early_range_pct": 0.85,
        "min_net_credit_inr_per_qty": 12.0,
        "max_leg_spread_bps": 250.0,
        "min_leg_depth_qty": 65,
        "max_quote_age_sec": 10.0,
        "profit_target_pct_of_credit": 0.45,
        "stop_loss_mult_of_credit": 1.50,
        "max_spot_move_stop_pct": 1.25,
        "wing_fill_timeout_sec": 15,
        "allow_reentry": False,
        "selection_rationale": (
            f"short_offset_points={rec_short_offset:.0f} matches rounded train-filtered p85 intraday excursion "
            f"({train_p85_pts:.1f} pts); gap<=1.25% and early_range<=0.85% cut shock-day tails while retaining "
            f"{train_summary['filtered_retention_rate']*100:.1f}% of train sessions. Selected strictly on spot/VIX "
            f"train quantiles without synthetic Black-76 P&L optimization."
        ),
    }

    bhavcopy_res: Dict[str, Any] = {"skipped": True}
    if fetch_bhavcopy and val_rows:
        bhavcopy_res = validate_real_bhavcopy_condors(
            val_rows,
            cache_dir=output_dir / "bhavcopy",
            short_offset_pts=rec_short_offset,
            wing_width_pts=200.0,
            sample_count=bhavcopy_sample,
            engine_path=engine_path,
        )
        (output_dir / "bhavcopy_validation.json").write_text(
            json.dumps(bhavcopy_res, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

    report: Dict[str, Any] = {
        "kind": "nifty_vrp_regime_tail_risk_and_bhavcopy_study",
        "version": "fno-vrp-v1",
        "mode": "paper_only",
        "live_execution_enabled": False,
        "consumed_holdout_untouched": "2026-08-25..2026-11-20 excluded",
        "total_complete_sessions": len(sessions),
        "excluded_sessions_count": len(exclusions),
        "exclusions": exclusions,
        "train": train_summary,
        "validation": val_summary,
        "recommended_non_overfit_config": recommended_cfg,
        "bhavcopy_sanity_check": bhavcopy_res,
        "live_qualification_status": {
            "qualified_for_live_or_promotion": False,
            "reason": "Spot/VIX regime calibration + daily bhavcopy sanity check only; requires >=5 full captured live minute option-chain sessions starting 25 Nov 2026 via fno_calibration.py.",
        },
    }

    (output_dir / "results.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (output_dir / "session_metrics.json").write_text(
        json.dumps([asdict(s) for s in sessions], indent=2) + "\n", encoding="utf-8"
    )
    (output_dir / "results.html").write_text(render_html_report(report), encoding="utf-8")
    return report


def main() -> None:
    p = argparse.ArgumentParser(description="Run honest NIFTY VRP regime, tail-risk & NSE bhavcopy validation study.")
    p.add_argument(
        "--archive-roots",
        type=Path,
        nargs="+",
        default=[
            Path("data/research/long-history/nominal-v3"),
            Path("data/research/nominal-v3"),
        ],
    )
    p.add_argument("--vix-dir", type=Path, default=Path("data/research/context-v10/context/INDIAVIX"))
    p.add_argument("--output", type=Path, default=Path("data/research/fno-vrp-v1"))
    p.add_argument("--no-bhavcopy", action="store_true")
    p.add_argument("--bhavcopy-sample", type=int, default=20)
    p.add_argument("--engine", type=Path, default=None)
    args = p.parse_args()
    rep = run_vrp_study(
        archive_roots=args.archive_roots,
        vix_dir=args.vix_dir,
        output_dir=args.output,
        fetch_bhavcopy=not args.no_bhavcopy,
        bhavcopy_sample=args.bhavcopy_sample,
        engine_path=args.engine,
    )
    print(
        json.dumps(
            {
                "total_complete_sessions": rep["total_complete_sessions"],
                "train_sessions": rep["train"]["sessions"],
                "validation_sessions": rep["validation"]["sessions"],
                "recommended_short_offset_points": rep["recommended_non_overfit_config"]["short_offset_points"],
                "train_filtered_p90_exc_pct": rep["train"]["filtered_max_abs_exc_pct"]["p90"],
                "val_filtered_p90_exc_pct": rep["validation"]["filtered_max_abs_exc_pct"]["p90"],
                "bhavcopy_sessions_evaluated": rep["bhavcopy_sanity_check"].get("sessions_evaluated", 0),
                "bhavcopy_summary": rep["bhavcopy_sanity_check"].get("summary", {}),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
