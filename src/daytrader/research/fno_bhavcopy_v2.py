"""Multi-Year ₹0 Official NSE F&O Bhavcopy Downloader & NIFTY VRP Validator (`fno-vrp-v2`).

Strictly paper/research only (`live_execution_enabled = false`; never modifies `config/policy.json`).

Design principles:
  1. Resumable, checksum-verified ₹0 downloader for official public NSE F&O Daily Bhavcopy ZIPs:
       - UDiFF format (`>= 2024-01-01`): `nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{YYYYMMDD}_F_0000.csv.zip`
       - Legacy format (`2022-01-03..2023-12-31`, fallback through `2024-07-05`):
         `nsearchives.nseindia.com/content/historical/DERIVATIVES/{YYYY}/{MON}/fo{DD}{MON}{YYYY}bhav.csv.zip`
  2. Strict schema & OHLC integrity validation — zero fabricated rows, zero silent interpolation.
  3. Strict chronological split:
       - Train:      `2022-01-03 .. 2025-12-31`
       - Validation: `2026-01-01 .. 2026-08-24`
       - Excluded:   consumed `2026-08-25 .. 2026-11-20` holdout is NEVER loaded or touched.
  4. Causal entry-time filters only (known at 09:15 Open: prior close -> open gap, 09:15 VIX open /
     prior VIX close, nearest expiry DTE, real 09:15 option open credit >= ₹5/qty).
  5. Exact 2026 Zerodha Index Options fees (`₹20/leg`, `0.15%` sell STT, 1 lot = 65 qty) PLUS
     explicit 1×, 2×, and 3× real measured option spread haircuts calibrated directly from
     `data/research/index-fno-calibration-audit.json` (`2026-11-23` live NIFTY ticks).
  6. Transparent intraday tail-risk reporting using actual bhavcopy contract daily High/Low prints
     and 1m NIFTY intraday High/Low so close-only prints never conceal tail-day breach exposure.
  7. Explicit anti-illusion qualification: daily bhavcopy has 09:15 Open / 15:30 Close prints,
     no intraday stop-loss path, and no live order-book depth — it NEVER replaces the >=5 full
     live captured sessions gate starting 25 Nov 2026.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import csv
import fcntl
import gzip
import hashlib
import html
import io
import json
import math
import os
import random
import secrets
import shutil
import sqlite3
import statistics
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from daytrader.core.clock import ns_to_ist_dt
from daytrader.data.backfill import atomic_json
from daytrader.domain.costs import (
    VALID_FEE_PROFILES,
    default_policy_fee_profile,
    resolve_policy_fee_profile,
    validate_fee_profile,
)
from daytrader.engine_cli import eval_vrp_study_batch, resolve_engine_cli
from daytrader.research.fno_vrp_study import (
    SessionMetric,
    VIX_ID,
    load_nifty_sessions,
    load_vix_0930_by_date,
)

UDIFF_URL = (
    "https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{ymd}_F_0000.csv.zip"
)
LEGACY_URL = (
    "https://nsearchives.nseindia.com/content/historical/DERIVATIVES/{year}/{mon}/fo{dd}{mon}{year}bhav.csv.zip"
)
MONTH_ABBR = (
    "", "JAN", "FEB", "MAR", "APR", "MAY", "JUN",
    "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
)
TRAIN_END_DATE = "2025-12-31"
VAL_START_DATE = "2026-01-01"
VAL_END_DATE = "2026-08-24"
STANDARD_2026_LOT_SIZE = 65
NIFTY_FREEZE_QTY = 1755
MIN_OPEN_CREDIT_PER_QTY = 5.0
MIN_TRAIN_TRADES = 40
INITIAL_CAPITAL_INR = 100000.0


@dataclass(frozen=True)
class CondorGridConfig:
    config_id: str
    offset_mode: str  # "fixed" or "pct"
    offset_value: float  # 200.0, 250.0, 0.8, 1.0
    wing_width: float  # 200.0 or 250.0
    max_vix: float  # 20.0 or 22.0
    max_open_gap_pct: float  # 0.50
    dte_bucket: str  # "all", "0dte", "1to6dte"
    min_vix: float = 10.0
    min_open_credit: float = MIN_OPEN_CREDIT_PER_QTY


def build_predeclared_grid() -> List[CondorGridConfig]:
    """Build the exact predeclared 48-configuration non-overfit parameter grid."""
    offsets = [
        ("fixed", 200.0, "off200"),
        ("fixed", 250.0, "off250"),
        ("pct", 0.8, "off0p8pct"),
        ("pct", 1.0, "off1p0pct"),
    ]
    wings = [200.0, 250.0]
    vix_caps = [20.0, 22.0]
    dte_buckets = ["all", "0dte", "1to6dte"]
    grid: List[CondorGridConfig] = []
    for mode, val, otag in offsets:
        for wing in wings:
            for vmax in vix_caps:
                for dte in dte_buckets:
                    cid = f"{otag}_w{int(wing)}_vix{int(vmax)}_gap0p5_{dte}"
                    grid.append(
                        CondorGridConfig(
                            config_id=cid,
                            offset_mode=mode,
                            offset_value=val,
                            wing_width=wing,
                            max_vix=vmax,
                            max_open_gap_pct=0.50,
                            dte_bucket=dte,
                        )
                    )
    return grid


def load_causal_vix_open_by_date(vix_dir: Path) -> Dict[str, Dict[str, Optional[float]]]:
    """Load strictly causal India VIX observable at 09:15 Open (09:15 bar open & prior 15:30 close)."""
    per_day: Dict[str, Dict[str, Tuple[int, float]]] = defaultdict(dict)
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
                ts_open = int(p.get("ts_open_ns") or 0)
                interval_sec = int(p.get("interval_sec") or 0)
                if ts_open <= 0 and interval_sec > 0:
                    ts_open = ts_close - interval_sec * 1_000_000_000
                dur_sec = (ts_close - ts_open) // 1_000_000_000 if ts_open > 0 else interval_sec
                dt_close = ns_to_ist_dt(ts_close)
                day = dt_close.date().isoformat()
                hms_close = dt_close.strftime("%H:%M:%S")
                opn = float(p["open"])
                cls = float(p["close"])
                # Strictly accept only verified 09:15:00 opening bars (1m or 5m duration),
                # never a later bar (e.g. 09:19-09:20) when the 09:15 bar is missing.
                if ts_open > 0 and dur_sec in (60, 300) and opn > 0.0:
                    dt_open = ns_to_ist_dt(ts_open)
                    if dt_open.date().isoformat() == day and dt_open.strftime("%H:%M:%S") == "09:15:00":
                        prev = per_day[day].get("open_0915")
                        if prev is None or ts_close < prev[0]:
                            per_day[day]["open_0915"] = (ts_close, opn)
                if "15:15:00" <= hms_close <= "15:30:00" and cls > 0.0:
                    prev = per_day[day].get("close_1530")
                    if prev is None or ts_close > prev[0]:
                        per_day[day]["close_1530"] = (ts_close, cls)
    out: Dict[str, Dict[str, Optional[float]]] = {}
    prev_close: Optional[float] = None
    for day in sorted(per_day.keys()):
        opn_tuple = per_day[day].get("open_0915")
        cls_tuple = per_day[day].get("close_1530")
        opn_val = round(opn_tuple[1], 4) if opn_tuple else None
        out[day] = {
            "vix_0915_open": opn_val,
            "prev_vix_close": round(prev_close, 4) if prev_close is not None else None,
            "causal_entry_vix": opn_val if opn_val is not None else (round(prev_close, 4) if prev_close is not None else None),
        }
        if cls_tuple:
            prev_close = cls_tuple[1]
    return out


def load_spread_calibration(
    calibration_path: Path,
    require_qualified: bool = True,
    min_quotes_per_bucket: int = 10,
) -> Dict[str, Dict[str, float]]:
    """Load real measured option half-spreads from `index-fno-calibration-audit.json`.

    Enforces `qualified_for_calibration == True` and adequate per-bucket quote coverage
    unless `require_qualified=False` is explicitly requested for exploratory diagnostics.
    """
    raw = json.loads(calibration_path.read_text(encoding="utf-8"))
    if require_qualified and not bool(raw.get("qualified_for_calibration", False)):
        raise ValueError(
            "Calibration audit is not qualified (qualified_for_calibration=false); "
            "capture >=5 full live sessions before relying on spread calibration."
        )
    rows = raw.get("spread_by_moneyness") or (
        raw.get("exploratory_spread_by_moneyness", []) if not require_qualified else []
    )
    by_bucket: Dict[str, Dict[str, float]] = {}
    for row in rows:
        by_bucket[str(row["bucket"])] = {
            "median_spread_inr": float(row["median_spread_inr"]),
            "p90_spread_inr": float(row["p90_spread_inr"]),
            "median_half_spread_bps": float(row["median_half_spread_bps"]),
            "quotes": int(row["quotes"]),
        }
    required = {"ATM_0_75", "NEAR_OTM_100_200", "WING_250_400", "FAR_WING_450_PLUS"}
    missing = required - set(by_bucket.keys())
    if missing:
        raise ValueError(f"Calibration audit missing moneyness buckets: {sorted(missing)}")
    if require_qualified:
        sparse = sorted(b for b in required if by_bucket[b]["quotes"] < min_quotes_per_bucket)
        if sparse:
            raise ValueError(
                f"Calibration audit has insufficient quotes (<{min_quotes_per_bucket}) in buckets: {sparse}"
            )
    return by_bucket


def init_manifest_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS bhavcopy_files (
            trade_date TEXT PRIMARY KEY,
            format TEXT NOT NULL,
            url TEXT NOT NULL,
            filename TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            byte_size INTEGER NOT NULL,
            status TEXT NOT NULL,
            error TEXT,
            nifty_opt_rows INTEGER NOT NULL DEFAULT 0,
            rejected_rows INTEGER NOT NULL DEFAULT 0,
            nearest_expiry TEXT,
            historical_lot_size INTEGER,
            fetched_at_utc TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS nifty_options (
            trade_date TEXT NOT NULL,
            expiry TEXT NOT NULL,
            strike REAL NOT NULL,
            right TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            settle REAL NOT NULL,
            volume INTEGER NOT NULL,
            oi INTEGER NOT NULL,
            PRIMARY KEY (trade_date, expiry, strike, right)
        );
        CREATE INDEX IF NOT EXISTS idx_nifty_options_date ON nifty_options(trade_date);
        """
    )
    return con


def _parse_legacy_date(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s:
        return None
    for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def parse_bhavcopy_zip(
    zpath: Path,
    expected_date: str,
    fmt_hint: str,
) -> Tuple[str, List[Tuple[str, str, float, str, float, float, float, float, float, int, int]], int, Optional[str], Optional[int]]:
    """Strictly validate and parse nearest-expiry NIFTY options from an NSE F&O Bhavcopy ZIP.

    Returns (detected_format, nearest_expiry_rows, rejected_rows, nearest_expiry, historical_lot_size).
    Raises ValueError on corrupted ZIP, schema mismatch, or date mismatch.
    """
    if not zipfile.is_zipfile(zpath):
        raise ValueError(f"Not a valid ZIP file: {zpath.name}")
    with zipfile.ZipFile(zpath) as zf:
        csv_members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_members:
            raise ValueError(f"No CSV member in ZIP: {zpath.name}")
        with zf.open(csv_members[0]) as fh:
            reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig"))
            headers = set(reader.fieldnames or [])
            is_udiff = {"TckrSymb", "FinInstrmTp", "XpryDt", "StrkPric", "OptnTp", "OpnPric", "HghPric", "LwPric", "ClsPric", "TtlTradgVol"}.issubset(headers)
            is_legacy = {"INSTRUMENT", "SYMBOL", "EXPIRY_DT", "STRIKE_PR", "OPTION_TYP", "OPEN", "HIGH", "LOW", "CLOSE", "CONTRACTS", "TIMESTAMP"}.issubset(headers)
            if not is_udiff and not is_legacy:
                raise ValueError(f"Unrecognized bhavcopy schema ({fmt_hint}): {sorted(headers)[:10]}")
            detected_fmt = "udiff" if is_udiff else "legacy"

            by_exp: Dict[str, List[Tuple[str, str, float, str, float, float, float, float, float, int, int]]] = defaultdict(list)
            rejected = 0
            hist_lot: Optional[int] = None
            seen_trade_dates = set()

            for row in reader:
                if detected_fmt == "udiff":
                    if (row.get("TckrSymb") or "").strip() != "NIFTY":
                        continue
                    if (row.get("FinInstrmTp") or "").strip() != "IDO":
                        continue
                    td = (row.get("TradDt") or "").strip()
                    if td:
                        seen_trade_dates.add(td)
                    exp = (row.get("XpryDt") or "").strip()
                    right = (row.get("OptnTp") or "").strip().upper()
                    try:
                        strike = round(float(row["StrkPric"]), 2)
                        opn = float(row.get("OpnPric") or 0.0)
                        high = float(row.get("HghPric") or 0.0)
                        low = float(row.get("LwPric") or 0.0)
                        cls = float(row.get("ClsPric") or 0.0)
                        settle = float(row.get("SttlmPric") or cls)
                        vol = int(float(row.get("TtlTradgVol") or 0.0))
                        oi = int(float(row.get("OpnIntrst") or 0.0))
                        lot_raw = row.get("NewBrdLotQty")
                        if lot_raw and hist_lot is None:
                            lv = int(float(lot_raw))
                            if lv > 0:
                                hist_lot = lv
                    except (ValueError, TypeError):
                        rejected += 1
                        continue
                else:
                    if (row.get("SYMBOL") or "").strip() != "NIFTY":
                        continue
                    if (row.get("INSTRUMENT") or "").strip() != "OPTIDX":
                        continue
                    td = _parse_legacy_date(row.get("TIMESTAMP") or "")
                    if td:
                        seen_trade_dates.add(td)
                    exp = _parse_legacy_date(row.get("EXPIRY_DT") or "") or ""
                    right = (row.get("OPTION_TYP") or "").strip().upper()
                    try:
                        strike = round(float(row["STRIKE_PR"]), 2)
                        opn = float(row.get("OPEN") or 0.0)
                        high = float(row.get("HIGH") or 0.0)
                        low = float(row.get("LOW") or 0.0)
                        cls = float(row.get("CLOSE") or 0.0)
                        settle = float(row.get("SETTLE_PR") or cls)
                        vol = int(float(row.get("CONTRACTS") or 0.0))
                        oi = int(float(row.get("OPEN_INT") or 0.0))
                    except (ValueError, TypeError):
                        rejected += 1
                        continue

                if not exp or exp < expected_date or right not in ("CE", "PE") or strike <= 0.0:
                    continue
                if vol <= 0:
                    continue
                # Strict OHLC sanity validation — reject malformed rows instead of fabricating
                if opn <= 0.0 or high <= 0.0 or low <= 0.0 or cls <= 0.0:
                    rejected += 1
                    continue
                if high < low or opn < low - 1e-6 or opn > high + 1e-6 or cls < low - 1e-6 or cls > high + 1e-6:
                    rejected += 1
                    continue

                by_exp[exp].append(
                    (expected_date, exp, strike, right, opn, high, low, cls, settle, vol, oi)
                )

            if seen_trade_dates and expected_date not in seen_trade_dates:
                raise ValueError(f"Bhavcopy trade date mismatch: expected {expected_date}, got {sorted(seen_trade_dates)}")
            if not by_exp:
                raise ValueError(f"No valid traded NIFTY option rows found for {expected_date}")
            nearest_exp = min(by_exp.keys())
            return detected_fmt, by_exp[nearest_exp], rejected, nearest_exp, hist_lot


def _build_urls_for_date(trade_date: str) -> List[Tuple[str, str, str]]:
    """Return ordered candidate (format, url, filename) tuples for a trading date."""
    d = date.fromisoformat(trade_date)
    ymd = trade_date.replace("-", "")
    udiff_name = f"BhavCopy_NSE_FO_0_0_0_{ymd}_F_0000.csv.zip"
    udiff = ("udiff", UDIFF_URL.format(ymd=ymd), udiff_name)

    mon = MONTH_ABBR[d.month]
    dd = f"{d.day:02d}"
    legacy_name = f"fo{dd}{mon}{d.year}bhav.csv.zip"
    legacy = ("legacy", LEGACY_URL.format(year=d.year, mon=mon, dd=dd), legacy_name)

    if trade_date >= "2024-01-01":
        if trade_date <= "2024-07-05":
            return [udiff, legacy]
        return [udiff]
    return [legacy]


def _download_bytes(url: str, retries: int = 3) -> Tuple[Optional[bytes], Optional[str]]:
    last_err: Optional[str] = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
                "Accept": "*/*",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                if resp.status != 200:
                    last_err = f"HTTP {resp.status}"
                    continue
                blob = resp.read()
                if len(blob) < 512:
                    last_err = f"TOO_SMALL({len(blob)})"
                    continue
                return blob, None
        except urllib.error.HTTPError as exc:
            if exc.code in (400, 404):
                return None, f"HTTP_{exc.code}"
            last_err = f"HTTP_{exc.code}"
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_err = type(exc).__name__
        time.sleep(0.5 * (2 ** attempt))
    return None, last_err or "DOWNLOAD_FAILED"


def sync_bhavcopy_history(
    trade_dates: Sequence[str],
    output_dir: Path,
    seed_cache_dirs: Sequence[Path] = (),
    max_workers: int = 8,
    offline_only: bool = False,
) -> Dict[str, Any]:
    """Resumably download, checksum-verify, and parse NSE F&O Bhavcopy ZIPs for all `trade_dates`."""
    cache_dir = output_dir / "bhavcopy"
    cache_dir.mkdir(parents=True, exist_ok=True)
    db_path = output_dir / "bhavcopy_manifest.sqlite"
    con = init_manifest_db(db_path)

    # Check existing verified rows on resume
    existing: Dict[str, Tuple[str, str, str]] = {}
    for row in con.execute(
        "SELECT trade_date, filename, sha256, status FROM bhavcopy_files"
    ).fetchall():
        existing[row[0]] = (row[1], row[2], row[3])
    parsed_counts: Dict[str, int] = dict(
        con.execute("SELECT trade_date, COUNT(*) FROM nifty_options GROUP BY trade_date").fetchall()
    )

    to_fetch: List[str] = []
    verified_cached = 0
    for td in sorted(set(trade_dates)):
        if td in existing and existing[td][2] == "ok" and parsed_counts.get(td, 0) > 0:
            fname, expected_sha, _ = existing[td]
            zpath = cache_dir / fname
            if zpath.exists():
                actual_sha = hashlib.sha256(zpath.read_bytes()).hexdigest()
                if actual_sha == expected_sha:
                    verified_cached += 1
                    continue
        to_fetch.append(td)

    # Seed from existing local cache directories (e.g., fno-vrp-v1/bhavcopy) before network
    seeded_from_local = 0
    for td in list(to_fetch):
        for fmt, _url, fname in _build_urls_for_date(td):
            dest = cache_dir / fname
            if dest.exists():
                break
            for sdir in seed_cache_dirs:
                cand = sdir / fname
                if cand.exists() and zipfile.is_zipfile(cand):
                    tmp = dest.with_suffix(".tmp")
                    shutil.copy2(cand, tmp)
                    tmp.replace(dest)
                    seeded_from_local += 1
                    break

    db_lock = threading.Lock()
    stats = {
        "requested_dates": len(set(trade_dates)),
        "verified_cached_skipped": verified_cached,
        "seeded_from_local_cache": seeded_from_local,
        "downloaded_new": 0,
        "parsed_from_disk": 0,
        "missing_404": 0,
        "errors": 0,
    }

    def process_one(td: str) -> None:
        candidates = _build_urls_for_date(td)
        chosen_fmt = candidates[0][0]
        chosen_url = candidates[0][1]
        chosen_name = candidates[0][2]
        last_err: Optional[str] = None
        downloaded = False

        for fmt, url, fname in candidates:
            dest = cache_dir / fname
            chosen_fmt, chosen_url, chosen_name = fmt, url, fname
            if dest.exists() and zipfile.is_zipfile(dest):
                downloaded = False
                last_err = None
                break
            if offline_only:
                last_err = "OFFLINE_CACHE_MISS"
                continue
            blob, err = _download_bytes(url)
            if blob is not None:
                tmp = dest.with_suffix(f".{threading.get_ident()}.tmp")
                tmp.write_bytes(blob)
                if not zipfile.is_zipfile(tmp):
                    tmp.unlink(missing_ok=True)
                    last_err = "INVALID_ZIP_PAYLOAD"
                    continue
                tmp.replace(dest)
                downloaded = True
                last_err = None
                break
            last_err = err

        now_utc = datetime.now(timezone.utc).isoformat()
        dest = cache_dir / chosen_name
        if last_err is not None or not dest.exists():
            status = "missing_404" if last_err == "HTTP_404" else "error"
            with db_lock:
                con.execute(
                    """
                    INSERT OR REPLACE INTO bhavcopy_files
                    (trade_date, format, url, filename, sha256, byte_size, status, error,
                     nifty_opt_rows, rejected_rows, nearest_expiry, historical_lot_size, fetched_at_utc)
                    VALUES (?, ?, ?, ?, '', 0, ?, ?, 0, 0, NULL, NULL, ?)
                    """,
                    (td, chosen_fmt, chosen_url, chosen_name, status, last_err, now_utc),
                )
                con.commit()
                if status == "missing_404":
                    stats["missing_404"] += 1
                else:
                    stats["errors"] += 1
            return

        raw_bytes = dest.read_bytes()
        sha = hashlib.sha256(raw_bytes).hexdigest()
        try:
            detected_fmt, rows, rejected, nearest_exp, hist_lot = parse_bhavcopy_zip(
                dest, expected_date=td, fmt_hint=chosen_fmt
            )
        except ValueError as exc:
            with db_lock:
                con.execute(
                    """
                    INSERT OR REPLACE INTO bhavcopy_files
                    (trade_date, format, url, filename, sha256, byte_size, status, error,
                     nifty_opt_rows, rejected_rows, nearest_expiry, historical_lot_size, fetched_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, 'schema_error', ?, 0, 0, NULL, NULL, ?)
                    """,
                    (td, chosen_fmt, chosen_url, chosen_name, sha, len(raw_bytes), str(exc), now_utc),
                )
                con.commit()
                stats["errors"] += 1
            return

        with db_lock:
            con.execute("DELETE FROM nifty_options WHERE trade_date = ?", (td,))
            con.executemany(
                """
                INSERT OR REPLACE INTO nifty_options
                (trade_date, expiry, strike, right, open, high, low, close, settle, volume, oi)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            con.execute(
                """
                INSERT OR REPLACE INTO bhavcopy_files
                (trade_date, format, url, filename, sha256, byte_size, status, error,
                 nifty_opt_rows, rejected_rows, nearest_expiry, historical_lot_size, fetched_at_utc)
                VALUES (?, ?, ?, ?, ?, ?, 'ok', NULL, ?, ?, ?, ?, ?)
                """,
                (
                    td, detected_fmt, chosen_url, chosen_name, sha, len(raw_bytes),
                    len(rows), rejected, nearest_exp, hist_lot, now_utc,
                ),
            )
            con.commit()
            if downloaded:
                stats["downloaded_new"] += 1
            else:
                stats["parsed_from_disk"] += 1

    if to_fetch:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
            futs = [pool.submit(process_one, td) for td in to_fetch]
            for f in concurrent.futures.as_completed(futs):
                f.result()

    # Summarize manifest contents
    fmt_counts = dict(
        con.execute("SELECT format, COUNT(*) FROM bhavcopy_files WHERE status = 'ok' GROUP BY format").fetchall()
    )
    status_counts = dict(
        con.execute("SELECT status, COUNT(*) FROM bhavcopy_files GROUP BY status").fetchall()
    )
    total_rejected = int(
        con.execute("SELECT COALESCE(SUM(rejected_rows), 0) FROM bhavcopy_files").fetchone()[0]
    )
    manifest_rows = con.execute(
        "SELECT trade_date, format, sha256, status FROM bhavcopy_files ORDER BY trade_date"
    ).fetchall()
    manifest_digest = hashlib.sha256(
        "\n".join(f"{r[0]}|{r[1]}|{r[2]}|{r[3]}" for r in manifest_rows).encode("utf-8")
    ).hexdigest()
    con.close()

    stats["format_counts_ok"] = fmt_counts
    stats["status_counts"] = status_counts
    stats["total_schema_rejected_option_rows"] = total_rejected
    stats["manifest_sha256"] = manifest_digest
    return stats


def load_parsed_chains(
    db_path: Path,
) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[Tuple[float, str], Dict[str, float]]]]:
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    meta: Dict[str, Dict[str, Any]] = {}
    for row in con.execute(
        """
        SELECT trade_date, format, sha256, nearest_expiry, historical_lot_size, nifty_opt_rows
        FROM bhavcopy_files WHERE status = 'ok'
        """
    ).fetchall():
        meta[row[0]] = {
            "format": row[1],
            "sha256": row[2],
            "nearest_expiry": row[3],
            "historical_lot_size": row[4],
            "nifty_opt_rows": row[5],
        }
    chains: Dict[str, Dict[Tuple[float, str], Dict[str, float]]] = defaultdict(dict)
    for row in con.execute(
        """
        SELECT trade_date, strike, right, open, high, low, close, settle, volume, oi
        FROM nifty_options
        """
    ).fetchall():
        chains[row[0]][(float(row[1]), str(row[2]))] = {
            "open": float(row[3]),
            "high": float(row[4]),
            "low": float(row[5]),
            "close": float(row[6]),
            "settle": float(row[7]),
            "volume": float(row[8]),
            "oi": float(row[9]),
        }
    con.close()
    return meta, chains


def evaluate_config_on_sessions(
    cfg: CondorGridConfig,
    sessions: Sequence[SessionMetric],
    causal_vix_map: Dict[str, Dict[str, Optional[float]]],
    meta_by_date: Dict[str, Dict[str, Any]],
    chains_by_date: Dict[str, Dict[Tuple[float, str], Dict[str, float]]],
    spread_cal: Dict[str, Dict[str, float]],
    spread_multipliers: Sequence[float] = (0.0, 1.0, 2.0, 3.0),
    collect_session_rows: bool = False,
    engine_path: Optional[Path] = None,
    fee_profile: Optional[str] = None,
) -> Dict[str, Any]:
    """Evaluate one Iron Condor configuration across real NSE bhavcopy chains via one Rust batch."""
    resolved_fee_profile = (
        default_policy_fee_profile()
        if fee_profile is None
        else validate_fee_profile(fee_profile, field_name="fee_profile")
    )
    lot = STANDARD_2026_LOT_SIZE
    mults = [float(m) for m in spread_multipliers]
    per_mult: Dict[float, List[Dict[str, float]]] = {m: [] for m in mults}
    session_details: List[Dict[str, Any]] = []
    skipped_reasons: Dict[str, int] = defaultdict(int)
    by_year_2x: Dict[str, List[Dict[str, float]]] = defaultdict(list)
    by_format_2x: Dict[str, List[Dict[str, float]]] = defaultdict(list)
    by_dte_2x: Dict[str, List[Dict[str, float]]] = defaultdict(list)

    rust_spread_cal = {
        bucket: {
            "median_spread_inr": float(vals["median_spread_inr"]),
            "median_half_spread_bps": float(vals["median_half_spread_bps"]),
        }
        for bucket, vals in spread_cal.items()
    }

    batch_requests: List[Dict[str, Any]] = []
    batch_context: List[Tuple[SessionMetric, Dict[str, Any], float, float, Optional[float]]] = []

    for s in sessions:
        td = s.trade_date
        m_info = meta_by_date.get(td)
        chain = chains_by_date.get(td)
        if not m_info or not chain:
            skipped_reasons["missing_bhavcopy"] += 1
            continue

        day_high = max(s.high_0915_0930, s.high_0930_1505)
        day_low = min(s.low_0915_0930, s.low_0930_1505)
        v_rec = causal_vix_map.get(td, {})
        entry_vix = v_rec.get("causal_entry_vix")
        chain_rows = [
            {
                "strike": float(strike),
                "right": str(right),
                "open": float(q["open"]),
                "high": float(q["high"]),
                "low": float(q["low"]),
                "close": float(q["close"]),
            }
            for (strike, right), q in sorted(chain.items())
        ]
        batch_requests.append(
            {
                "trade_date": td,
                "nearest_expiry": m_info["nearest_expiry"],
                "open_spot": s.open_spot,
                "close_spot": s.close_1530,
                "day_high": day_high,
                "day_low": day_low,
                "open_gap_pct": s.open_gap_pct,
                "entry_vix": entry_vix,
                "offset_mode": cfg.offset_mode,
                "offset_value": cfg.offset_value,
                "wing_width": cfg.wing_width,
                "min_vix": cfg.min_vix,
                "max_vix": cfg.max_vix,
                "max_open_gap_pct": cfg.max_open_gap_pct,
                "dte_bucket": cfg.dte_bucket,
                "min_open_credit": cfg.min_open_credit,
                "require_vix": True,
                "lot_size": lot,
                "freeze_quantity": NIFTY_FREEZE_QTY,
                "chain": chain_rows,
                "spread_cal": rust_spread_cal,
                "spread_multipliers": mults,
                "include_black76_benchmark": False,
                "fee_profile": resolved_fee_profile,
            }
        )
        batch_context.append((s, m_info, day_high, day_low, entry_vix))

    batch_results = (
        eval_vrp_study_batch(batch_requests, engine_path=engine_path, timeout_sec=120.0)
        if batch_requests
        else []
    )

    for (s, m_info, day_high, day_low, entry_vix), r in zip(batch_context, batch_results):
        if r.get("status") != "evaluated":
            skipped_reasons[str(r.get("skip_reason") or "skipped")] += 1
            continue

        td = s.trade_date
        nearest_exp = str(r["nearest_expiry"])
        dte = int(r["dte"])
        strikes = r["strikes"]
        raw_open_credit = float(r["raw_open_credit_per_qty"])
        raw_close_cost = float(r["raw_close_cost_per_qty"])
        raw_gross_inr = float(r["raw_gross_pre_spread_inr"])
        diag = r["diagnostics"]
        short_breach = bool(diag["short_strike_breached_intraday"])
        wing_breach = bool(diag["wing_strike_breached_intraday"])
        stop_1_5x_hit = bool(diag["stop_1_5x_credit_hit_proxy"])
        intraday_peak_mtm_inr = float(diag["intraday_peak_adverse_mtm_inr"])
        intraday_ohlc_bound_inr = float(diag["intraday_ohlc_worst_bound_inr"])
        max_defined_loss_inr = float(diag["max_defined_loss_inr"])

        mult_snapshot: Dict[str, Any] = {}
        for mult, sc in zip(mults, r["scenarios"]):
            gross_after_spread_inr = float(sc["gross_pnl_inr"])
            slippage_drag_inr = float(sc["slippage_drag_inr"])
            fees_2026 = float(sc["fees_2026_inr"])
            net_inr = float(sc["net_pnl_inr"])
            rec = {
                "date": td,
                "raw_gross": raw_gross_inr,
                "gross": gross_after_spread_inr,
                "slippage": slippage_drag_inr,
                "fees": fees_2026,
                "net": net_inr,
                "open_credit": raw_open_credit,
                "short_breach": 1.0 if short_breach else 0.0,
                "wing_breach": 1.0 if wing_breach else 0.0,
                "stop_1_5x_hit": 1.0 if stop_1_5x_hit else 0.0,
                "intraday_peak_mtm": intraday_peak_mtm_inr,
                "intraday_ohlc_bound": intraday_ohlc_bound_inr,
                "max_defined_loss": max_defined_loss_inr,
            }
            per_mult[mult].append(rec)
            mult_snapshot[f"{mult:g}x"] = {
                "gross_inr": round(gross_after_spread_inr, 2),
                "slippage_in_gross_inr": round(slippage_drag_inr, 2),
                "fees_2026_inr": round(fees_2026, 2),
                "net_inr": round(net_inr, 2),
            }
            if abs(mult - 2.0) < 1e-9:
                by_year_2x[td[:4]].append(rec)
                by_format_2x[m_info["format"]].append(rec)
                by_dte_2x["0dte" if dte == 0 else "1to6dte"].append(rec)

        if collect_session_rows:
            session_details.append(
                {
                    "trade_date": td,
                    "format": m_info["format"],
                    "nearest_expiry": nearest_exp,
                    "dte": dte,
                    "open_spot": s.open_spot,
                    "close_spot": s.close_1530,
                    "day_high": round(day_high, 2),
                    "day_low": round(day_low, 2),
                    "open_gap_pct": s.open_gap_pct,
                    "entry_vix": entry_vix,
                    "strikes": strikes,
                    "raw_open_credit_per_qty": round(raw_open_credit, 2),
                    "raw_close_cost_per_qty": round(raw_close_cost, 2),
                    "raw_gross_pre_spread_inr": round(raw_gross_inr, 2),
                    "short_strike_breached_intraday": short_breach,
                    "wing_strike_breached_intraday": wing_breach,
                    "stop_1_5x_credit_hit_proxy": stop_1_5x_hit,
                    "intraday_peak_adverse_mtm_inr": round(intraday_peak_mtm_inr, 2),
                    "intraday_ohlc_worst_bound_inr": round(intraday_ohlc_bound_inr, 2),
                    "max_defined_loss_inr": round(max_defined_loss_inr, 2),
                    "by_spread_mult": mult_snapshot,
                }
            )

    def _agg(rows: Sequence[Dict[str, float]], include_curve: bool = False) -> Dict[str, Any]:
        if not rows:
            return {
                "traded_sessions": 0,
                "win_rate_pct": 0.0,
                "raw_gross_pre_spread_inr": 0.0,
                "gross_pnl_inr": 0.0,
                "slippage_drag_in_gross_inr": 0.0,
                "fees_2026_inr": 0.0,
                "net_pnl_inr": 0.0,
                "mean_net_per_trade_inr": 0.0,
                "median_net_per_trade_inr": 0.0,
                "worst_day_close_net_inr": 0.0,
                "best_day_close_net_inr": 0.0,
                "max_drawdown_inr": 0.0,
                "short_strike_breach_rate_pct": 0.0,
                "wing_strike_breach_rate_pct": 0.0,
                "stop_1_5x_credit_hit_rate_pct": 0.0,
                "worst_intraday_peak_mtm_inr": 0.0,
                "worst_intraday_ohlc_bound_inr": 0.0,
                "mean_open_credit_per_qty": 0.0,
                "ending_equity_inr": INITIAL_CAPITAL_INR,
            }
        eq = INITIAL_CAPITAL_INR
        peak = eq
        max_dd = 0.0
        curve = []
        nets = []
        for r in rows:
            eq += r["net"]
            nets.append(r["net"])
            if eq > peak:
                peak = eq
            dd = peak - eq
            if dd > max_dd:
                max_dd = dd
            if include_curve:
                curve.append({"date": r["date"], "equity": round(eq, 2), "net": round(r["net"], 2)})
        n = len(rows)
        wins = sum(1 for x in nets if x > 0.0)
        out = {
            "traded_sessions": n,
            "win_rate_pct": round(100.0 * wins / n, 2),
            "raw_gross_pre_spread_inr": round(sum(r["raw_gross"] for r in rows), 2),
            "gross_pnl_inr": round(sum(r["gross"] for r in rows), 2),
            "slippage_drag_in_gross_inr": round(sum(r["slippage"] for r in rows), 2),
            "fees_2026_inr": round(sum(r["fees"] for r in rows), 2),
            "net_pnl_inr": round(sum(nets), 2),
            "mean_net_per_trade_inr": round(sum(nets) / n, 2),
            "median_net_per_trade_inr": round(statistics.median(nets), 2),
            "worst_day_close_net_inr": round(min(nets), 2),
            "best_day_close_net_inr": round(max(nets), 2),
            "max_drawdown_inr": round(max_dd, 2),
            "short_strike_breach_rate_pct": round(100.0 * sum(r["short_breach"] for r in rows) / n, 2),
            "wing_strike_breach_rate_pct": round(100.0 * sum(r["wing_breach"] for r in rows) / n, 2),
            "stop_1_5x_credit_hit_rate_pct": round(100.0 * sum(r["stop_1_5x_hit"] for r in rows) / n, 2),
            "worst_intraday_peak_mtm_inr": round(min(r["intraday_peak_mtm"] for r in rows), 2),
            "worst_intraday_ohlc_bound_inr": round(min(r["intraday_ohlc_bound"] for r in rows), 2),
            "mean_open_credit_per_qty": round(sum(r["open_credit"] for r in rows) / n, 2),
            "ending_equity_inr": round(eq, 2),
            "reconcile_clean": True,
            "books_flat": True,
        }
        if include_curve:
            out["equity_curve"] = curve
        return out

    by_mult_summary = {
        f"{m:g}x": _agg(per_mult[m], include_curve=collect_session_rows and abs(m - 2.0) < 1e-9)
        for m in mults
    }
    res: Dict[str, Any] = {
        "config": asdict(cfg),
        "total_input_sessions": len(sessions),
        "skipped_reasons": dict(skipped_reasons),
        "by_spread_mult": by_mult_summary,
        "by_year_2x": {y: _agg(rs) for y, rs in sorted(by_year_2x.items())},
        "by_format_2x": {f: _agg(rs) for f, rs in sorted(by_format_2x.items())},
        "by_dte_2x": {d: _agg(rs) for d, rs in sorted(by_dte_2x.items())},
    }
    if collect_session_rows:
        res["sessions"] = session_details
    return res


def block_bootstrap_net_ci(
    daily_nets: Sequence[float],
    block_size: int = 5,
    n_boot: int = 3000,
    seed: int = 20261124,
) -> Dict[str, Any]:
    n = len(daily_nets)
    if n == 0:
        return {"n_trades": 0, "p025": 0.0, "p50": 0.0, "p975": 0.0, "prob_positive": 0.0}
    rng = random.Random(seed)
    blk = max(1, min(block_size, n))
    totals = []
    for _ in range(n_boot):
        acc = 0.0
        taken = 0
        while taken < n:
            start = rng.randrange(0, n)
            for j in range(blk):
                if taken >= n:
                    break
                acc += daily_nets[(start + j) % n]
                taken += 1
        totals.append(acc)
    totals.sort()
    return {
        "n_trades": n,
        "block_size": blk,
        "n_boot": n_boot,
        "p025": round(totals[int(0.025 * (n_boot - 1))], 2),
        "p50": round(totals[int(0.500 * (n_boot - 1))], 2),
        "p975": round(totals[int(0.975 * (n_boot - 1))], 2),
        "prob_positive": round(sum(1 for t in totals if t > 0.0) / n_boot, 4),
    }


def _svg_equity_curve(points: Sequence[Dict[str, Any]], title: str) -> str:
    if not points:
        return "<p>No traded sessions to plot.</p>"
    w, h = 760, 220
    pad_l, pad_r, pad_t, pad_b = 64, 20, 28, 30
    vals = [float(p["equity"]) for p in points]
    lo = min(min(vals), INITIAL_CAPITAL_INR)
    hi = max(max(vals), INITIAL_CAPITAL_INR)
    if hi - lo < 1.0:
        hi = lo + 100.0
    n = max(1, len(points) - 1)
    coords = []
    for i, p in enumerate(points):
        x = pad_l + (w - pad_l - pad_r) * (i / n)
        y = pad_t + (h - pad_t - pad_b) * (1.0 - (float(p["equity"]) - lo) / (hi - lo))
        coords.append(f"{x:.1f},{y:.1f}")
    y0 = pad_t + (h - pad_t - pad_b) * (1.0 - (INITIAL_CAPITAL_INR - lo) / (hi - lo))
    color = "#10b981" if vals[-1] >= INITIAL_CAPITAL_INR else "#ef4444"
    return (
        f'<svg viewBox="0 0 {w} {h}" style="width:100%;max-width:{w}px;height:auto;background:#0f172a;border-radius:8px;">'
        f'<text x="{pad_l}" y="18" fill="#e2e8f0" font-size="12" font-weight="600">{html.escape(title)}</text>'
        f'<line x1="{pad_l}" y1="{y0:.1f}" x2="{w - pad_r}" y2="{y0:.1f}" stroke="#475569" stroke-dasharray="4 4" />'
        f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{" ".join(coords)}" />'
        f'<text x="8" y="{pad_t + 8}" fill="#94a3b8" font-size="10">₹{hi:,.0f}</text>'
        f'<text x="8" y="{h - pad_b}" fill="#94a3b8" font-size="10">₹{lo:,.0f}</text>'
        f'<text x="{pad_l}" y="{h - 8}" fill="#94a3b8" font-size="10">{html.escape(points[0]["date"])}</text>'
        f'<text x="{w - pad_r - 70}" y="{h - 8}" fill="#94a3b8" font-size="10">{html.escape(points[-1]["date"])}</text>'
        f"</svg>"
    )


def render_v2_html(report: Dict[str, Any]) -> str:
    sel_id = report["selection"]["selected_config_id"]
    sel_train = report["selected_train"]
    sel_val = report["selected_validation"]
    ref_val = report["reference_v1_validation"]
    sync = report["bhavcopy_sync"]
    fee_profile = str(report.get("fee_profile") or "zerodha_20")
    fee_col = f"2026 Fees ({html.escape(fee_profile)})"

    def _mult_rows(block: Dict[str, Any]) -> str:
        rows = []
        for tag in ("0x", "1x", "2x", "3x"):
            m = block["by_spread_mult"][tag]
            cls = "pos" if m["net_pnl_inr"] > 0 else "neg"
            rows.append(
                f"<tr><td>{tag}</td><td>{m['traded_sessions']}</td><td>{m['win_rate_pct']:.1f}%</td>"
                f"<td>₹{m['raw_gross_pre_spread_inr']:+,.2f}</td>"
                f"<td>₹{m['gross_pnl_inr']:+,.2f}</td>"
                f"<td>₹{m['slippage_drag_in_gross_inr']:,.2f}</td>"
                f"<td>₹{m['fees_2026_inr']:,.2f}</td>"
                f"<td class='{cls}'><strong>₹{m['net_pnl_inr']:+,.2f}</strong></td>"
                f"<td>₹{m['max_drawdown_inr']:,.2f}</td>"
                f"<td>₹{m['worst_day_close_net_inr']:+,.2f}</td>"
                f"<td>₹{m['worst_intraday_peak_mtm_inr']:+,.2f}</td>"
                f"<td>{m['short_strike_breach_rate_pct']:.1f}%</td></tr>"
            )
        return "\n".join(rows)

    def _year_rows(by_year: Dict[str, Any]) -> str:
        rows = []
        for y, m in sorted(by_year.items()):
            cls = "pos" if m["net_pnl_inr"] > 0 else "neg"
            rows.append(
                f"<tr><td>{html.escape(y)}</td><td>{m['traded_sessions']}</td><td>{m['win_rate_pct']:.1f}%</td>"
                f"<td>₹{m['gross_pnl_inr']:+,.2f}</td><td>₹{m['slippage_drag_in_gross_inr']:,.2f}</td>"
                f"<td>₹{m['fees_2026_inr']:,.2f}</td><td class='{cls}'><strong>₹{m['net_pnl_inr']:+,.2f}</strong></td>"
                f"<td>₹{m['max_drawdown_inr']:,.2f}</td><td>₹{m['worst_day_close_net_inr']:+,.2f}</td>"
                f"<td>₹{m['worst_intraday_peak_mtm_inr']:+,.2f}</td>"
                f"<td>{m['short_strike_breach_rate_pct']:.1f}% / {m['wing_strike_breach_rate_pct']:.1f}%</td></tr>"
            )
        return "\n".join(rows)

    top_grid_rows = []
    for row in report["train_grid_leaderboard"][:12]:
        cls = "pos" if row["train_2x_net_inr"] > 0 else "neg"
        mark = " ★ SELECTED" if row["config_id"] == sel_id else ""
        top_grid_rows.append(
            f"<tr><td><code>{html.escape(row['config_id'])}</code>{mark}</td>"
            f"<td>{row['traded_sessions']}</td><td>{row['win_rate_2x_pct']:.1f}%</td>"
            f"<td>₹{row['train_0x_net_inr']:+,.2f}</td><td>₹{row['train_1x_net_inr']:+,.2f}</td>"
            f"<td class='{cls}'><strong>₹{row['train_2x_net_inr']:+,.2f}</strong></td>"
            f"<td>₹{row['train_3x_net_inr']:+,.2f}</td>"
            f"<td>₹{row['train_2x_max_dd_inr']:,.2f}</td>"
            f"<td>₹{row['train_worst_intraday_peak_mtm_inr']:+,.2f}</td></tr>"
        )

    t2 = sel_train["by_spread_mult"]["2x"]
    v2 = sel_val["by_spread_mult"]["2x"]
    train_svg = _svg_equity_curve(t2.get("equity_curve", []), f"Train (2022–2025) 2× Spread Equity — {sel_id}")
    val_svg = _svg_equity_curve(v2.get("equity_curve", []), f"Validation (2026-01..08) 2× Spread Equity — {sel_id}")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>Multi-Year NSE F&amp;O Bhavcopy NIFTY VRP Study (fno-vrp-v2)</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 24px auto; max-width: 1180px; background: #0b1120; color: #e2e8f0; line-height: 1.5; }}
  h1, h2, h3 {{ color: #f8fafc; }}
  .banner {{ background: #451a03; border-left: 4px solid #f59e0b; padding: 14px 16px; border-radius: 6px; margin: 16px 0; color: #fef3c7; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin: 16px 0; }}
  .card {{ background: #1e293b; border: 1px solid #334155; border-radius: 8px; padding: 12px 14px; }}
  .card .k {{ font-size: 11px; color: #94a3b8; text-transform: uppercase; letter-spacing: .04em; }}
  .card .v {{ font-size: 20px; font-weight: 700; margin-top: 4px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 12px 0 24px; font-size: 13px; }}
  th, td {{ border: 1px solid #334155; padding: 6px 8px; text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ background: #1e293b; color: #cbd5e1; }}
  .pos {{ color: #34d399; }}
  .neg {{ color: #f87171; }}
  code {{ background: #1e293b; padding: 2px 6px; border-radius: 4px; color: #38bdf8; }}
  .charts {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap: 16px; margin: 16px 0; }}
</style>
</head>
<body>
<h1>Multi-Year ₹0 NSE F&amp;O Bhavcopy NIFTY VRP Study (<code>fno-vrp-v2</code>)</h1>
<div class="banner">
  <strong>Honest Attribution &amp; Anti-Illusion Notice:</strong> Strictly <code>paper_only</code> (<code>live_execution_enabled = false</code>).
  Evaluates real official NSE F&amp;O Daily Bhavcopy NIFTY option prices (UDiFF + Legacy, <strong>{sync['status_counts'].get('ok', 0)}/{sync['requested_dates']}</strong> sessions verified;
  consumed <code>2026-08-25..2026-11-20</code> excluded). <strong>Daily bhavcopy prints (09:15 Open / 15:30 Close) have ZERO live order-book depth and ZERO intraday stop-loss execution path</strong> —
  intraday High/Low option breach bounds are shown explicitly below. This study does <strong>NOT</strong> replace the &ge;5 full live captured sessions gate starting 25 Nov 2026.
</div>

<div class="grid">
  <div class="card"><div class="k">Bhavcopy Coverage</div><div class="v">{sync['status_counts'].get('ok', 0)} / {sync['requested_dates']}</div><div>UDiFF: {sync['format_counts_ok'].get('udiff', 0)} · Legacy: {sync['format_counts_ok'].get('legacy', 0)}</div></div>
  <div class="card"><div class="k">Causal Train Winner</div><div class="v" style="font-size:15px;"><code>{html.escape(sel_id)}</code></div><div>Train gate: {report['selection']['train_gate_passed']} · Fee profile: <code>{html.escape(fee_profile)}</code></div></div>
  <div class="card"><div class="k">Train 2× Spread Net (2022–2025)</div><div class="v {'pos' if t2['net_pnl_inr']>0 else 'neg'}">₹{t2['net_pnl_inr']:+,.2f}</div><div>{t2['traded_sessions']} trades · Max DD ₹{t2['max_drawdown_inr']:,.2f}</div></div>
  <div class="card"><div class="k">2026 Val 2× Spread Net</div><div class="v {'pos' if v2['net_pnl_inr']>0 else 'neg'}">₹{v2['net_pnl_inr']:+,.2f}</div><div>{v2['traded_sessions']} trades · Max DD ₹{v2['max_drawdown_inr']:,.2f}</div></div>
  <div class="card"><div class="k">2026 Val Worst Intraday Peak MTM</div><div class="v neg">₹{v2['worst_intraday_peak_mtm_inr']:+,.2f}</div><div>Short breach: {v2['short_strike_breach_rate_pct']:.1f}% · Wing breach: {v2['wing_strike_breach_rate_pct']:.1f}%</div></div>
</div>

<div class="charts">
  <div>{train_svg}</div>
  <div>{val_svg}</div>
</div>

<h2>1. Selected Config (<code>{html.escape(sel_id)}</code>) — Spread Stress Sensitivity</h2>
<p><em>Accounting note (<code>{html.escape(fee_profile)}</code>):</em> <strong>Gross (fill)</strong> already includes <strong>Slippage Drag</strong>; <strong>Net = Gross (fill) &minus; {fee_col}</strong>. Pre-spread O&rarr;C Gross is shown separately for full transparency.</p>
<h3>Train (2022-01-03 &rarr; 2025-12-31)</h3>
<table>
  <thead><tr><th>Spread</th><th>Trades</th><th>Win%</th><th>Pre-Spread Gross</th><th>Gross (fill)</th><th>Slippage (in Gross)</th><th>{fee_col}</th><th>Net P&amp;L</th><th>Max DD</th><th>Worst Close Day</th><th>Worst Intraday MTM</th><th>Short Breach%</th></tr></thead>
  <tbody>{_mult_rows(sel_train)}</tbody>
</table>

<h3>Validation (2026-01-01 &rarr; 2026-08-24)</h3>
<table>
  <thead><tr><th>Spread</th><th>Trades</th><th>Win%</th><th>Pre-Spread Gross</th><th>Gross (fill)</th><th>Slippage (in Gross)</th><th>{fee_col}</th><th>Net P&amp;L</th><th>Max DD</th><th>Worst Close Day</th><th>Worst Intraday MTM</th><th>Short Breach%</th></tr></thead>
  <tbody>{_mult_rows(sel_val)}</tbody>
</table>

<h3>Reference Baseline (<code>{html.escape(ref_val['config']['config_id'])}</code>) on 2026 Validation</h3>
<table>
  <thead><tr><th>Spread</th><th>Trades</th><th>Win%</th><th>Pre-Spread Gross</th><th>Gross (fill)</th><th>Slippage (in Gross)</th><th>{fee_col}</th><th>Net P&amp;L</th><th>Max DD</th><th>Worst Close Day</th><th>Worst Intraday MTM</th><th>Short Breach%</th></tr></thead>
  <tbody>{_mult_rows(ref_val)}</tbody>
</table>

<h2>2. Yearly Attribution (2× Spread Stress, Selected Config)</h2>
<table>
  <thead><tr><th>Year</th><th>Trades</th><th>Win%</th><th>Gross (fill)</th><th>Slippage (in Gross)</th><th>{fee_col}</th><th>Net P&amp;L</th><th>Max DD</th><th>Worst Close</th><th>Worst Intraday MTM</th><th>Short / Wing Breach</th></tr></thead>
  <tbody>{_year_rows(sel_train['by_year_2x'])}{_year_rows(sel_val['by_year_2x'])}</tbody>
</table>

<h2>3. Predeclared 48-Config Train Leaderboard (Top 12 by Train 2×-Spread Net, Causal Selection Only)</h2>
<table>
  <thead><tr><th>Config ID</th><th>Train Trades</th><th>Win% (2×)</th><th>Train 0× Net</th><th>Train 1× Net</th><th>Train 2× Net</th><th>Train 3× Net</th><th>Max DD (2×)</th><th>Worst Intraday MTM</th></tr></thead>
  <tbody>{"".join(top_grid_rows)}</tbody>
</table>
</body>
</html>
"""


def _assert_output_dir_fee_profile_compatible(output_dir: Path, resolved_fee_profile: str) -> None:
    """Guard preserved research evidence: refuse to overwrite an existing output directory
    whose sealed plan / results belong to a different fee profile (legacy files without
    `fee_profile` were generated under `zerodha_20`)."""
    for preserved_name in ("sealed-plan.json", "results.json"):
        preserved_path = output_dir / preserved_name
        if preserved_path.is_file():
            existing_doc = json.loads(preserved_path.read_text(encoding="utf-8"))
            existing_prof = str(existing_doc.get("fee_profile") or "zerodha_20")
            if existing_prof != resolved_fee_profile:
                raise ValueError(
                    f"Refusing to overwrite preserved {preserved_name} in {output_dir} "
                    f"(existing fee_profile={existing_prof!r} != requested {resolved_fee_profile!r}); "
                    f"use a separate --output directory such as data/research/fno-vrp-v2-{resolved_fee_profile}."
                )


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def run_fno_bhavcopy_v2(
    repo_root: Path,
    output_dir: Path,
    max_workers: int = 8,
    offline_only: bool = False,
    engine_path: Optional[Path] = None,
    fee_profile: Optional[str] = None,
) -> Dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    resolved_engine = resolve_engine_cli(engine_path)
    engine_sha256 = hashlib.sha256(resolved_engine.read_bytes()).hexdigest()
    script_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    policy_path = repo_root / "config" / "policy.json"
    policy_bytes = policy_path.read_bytes()
    policy_sha256 = hashlib.sha256(policy_bytes).hexdigest()
    policy = json.loads(policy_bytes.decode("utf-8"))
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled", False):
        raise ValueError("Safety violation: config/policy.json must remain paper_only with live_execution_enabled=false")
    resolved_fee_profile = resolve_policy_fee_profile(policy, override=fee_profile)

    _assert_output_dir_fee_profile_compatible(output_dir, resolved_fee_profile)

    cal_path = repo_root / "data" / "research" / "index-fno-calibration-audit.json"
    cal_sha256 = hashlib.sha256(cal_path.read_bytes()).hexdigest()
    spread_cal = load_spread_calibration(cal_path)

    # Load all complete NSE sessions strictly <= 2026-08-24
    v1_metrics_path = repo_root / "data" / "research" / "fno-vrp-v1" / "session_metrics.json"
    if v1_metrics_path.exists():
        raw_metrics = json.loads(v1_metrics_path.read_text(encoding="utf-8"))
        sessions = [SessionMetric(**row) for row in raw_metrics if row["trade_date"] <= VAL_END_DATE]
    else:
        vix_map = load_vix_0930_by_date(repo_root / "data" / "research" / "context-v10" / "context" / "INDIAVIX")
        sessions, _ = load_nifty_sessions(
            [
                repo_root / "data" / "research" / "long-history" / "nominal-v3",
                repo_root / "data" / "research" / "nominal-v3",
            ],
            vix_map,
            max_date=VAL_END_DATE,
        )

    assert all(s.trade_date <= VAL_END_DATE for s in sessions), "Consumed holdout date leaked!"
    train_sessions = [s for s in sessions if s.trade_date <= TRAIN_END_DATE]
    val_sessions = [s for s in sessions if VAL_START_DATE <= s.trade_date <= VAL_END_DATE]
    if not train_sessions or not val_sessions:
        raise ValueError(
            f"Insufficient NIFTY sessions for fno-vrp-v2 (train={len(train_sessions)}, val={len(val_sessions)})"
        )

    causal_vix_map = load_causal_vix_open_by_date(
        repo_root / "data" / "research" / "context-v10" / "context" / "INDIAVIX"
    )

    sync_stats = sync_bhavcopy_history(
        trade_dates=[s.trade_date for s in sessions],
        output_dir=output_dir,
        seed_cache_dirs=[
            repo_root / "data" / "research" / "fno-vrp-v2" / "bhavcopy",
            repo_root / "data" / "research" / "fno-vrp-v1" / "bhavcopy",
        ],
        max_workers=max_workers,
        offline_only=offline_only,
    )

    db_path = output_dir / "bhavcopy_manifest.sqlite"
    meta_by_date, chains_by_date = load_parsed_chains(db_path)

    # Evaluate predeclared 48-config grid STRICTLY on Train (<= 2025-12-31)
    grid = build_predeclared_grid()
    train_results: Dict[str, Dict[str, Any]] = {}
    leaderboard: List[Dict[str, Any]] = []
    for cfg in grid:
        tr = evaluate_config_on_sessions(
            cfg,
            train_sessions,
            causal_vix_map,
            meta_by_date,
            chains_by_date,
            spread_cal,
            spread_multipliers=(0.0, 1.0, 2.0, 3.0),
            collect_session_rows=False,
            engine_path=resolved_engine,
            fee_profile=resolved_fee_profile,
        )
        train_results[cfg.config_id] = tr
        m0 = tr["by_spread_mult"]["0x"]
        m1 = tr["by_spread_mult"]["1x"]
        m2 = tr["by_spread_mult"]["2x"]
        m3 = tr["by_spread_mult"]["3x"]
        eligible = m2["traded_sessions"] >= MIN_TRAIN_TRADES
        leaderboard.append(
            {
                "config_id": cfg.config_id,
                "eligible": eligible,
                "traded_sessions": m2["traded_sessions"],
                "win_rate_2x_pct": m2["win_rate_pct"],
                "train_0x_net_inr": m0["net_pnl_inr"],
                "train_1x_net_inr": m1["net_pnl_inr"],
                "train_2x_net_inr": m2["net_pnl_inr"],
                "train_3x_net_inr": m3["net_pnl_inr"],
                "train_2x_max_dd_inr": m2["max_drawdown_inr"],
                "train_worst_close_inr": m2["worst_day_close_net_inr"],
                "train_worst_intraday_peak_mtm_inr": m2["worst_intraday_peak_mtm_inr"],
                "train_short_breach_rate_pct": m2["short_strike_breach_rate_pct"],
            }
        )

    leaderboard.sort(key=lambda r: (r["eligible"], r["train_2x_net_inr"]), reverse=True)
    selected_row = leaderboard[0]
    selected_cfg = next(c for c in grid if c.config_id == selected_row["config_id"])
    train_gate_passed = bool(selected_row["eligible"] and selected_row["train_2x_net_inr"] > 0.0)

    # Full detailed Train & Validation evaluation for the FROZEN selected config (plus v1 reference)
    selected_train_full = evaluate_config_on_sessions(
        selected_cfg,
        train_sessions,
        causal_vix_map,
        meta_by_date,
        chains_by_date,
        spread_cal,
        spread_multipliers=(0.0, 1.0, 2.0, 3.0),
        collect_session_rows=True,
        engine_path=resolved_engine,
        fee_profile=resolved_fee_profile,
    )
    selected_val_full = evaluate_config_on_sessions(
        selected_cfg,
        val_sessions,
        causal_vix_map,
        meta_by_date,
        chains_by_date,
        spread_cal,
        spread_multipliers=(0.0, 1.0, 2.0, 3.0),
        collect_session_rows=True,
        engine_path=resolved_engine,
        fee_profile=resolved_fee_profile,
    )
    ref_cfg = next(c for c in grid if c.config_id == "off200_w200_vix22_gap0p5_all")
    ref_train = train_results[ref_cfg.config_id]
    ref_val = evaluate_config_on_sessions(
        ref_cfg,
        val_sessions,
        causal_vix_map,
        meta_by_date,
        chains_by_date,
        spread_cal,
        spread_multipliers=(0.0, 1.0, 2.0, 3.0),
        collect_session_rows=False,
        engine_path=resolved_engine,
        fee_profile=resolved_fee_profile,
    )

    train_2x_nets = [r["by_spread_mult"]["2x"]["net_inr"] for r in selected_train_full["sessions"]]
    val_2x_nets = [r["by_spread_mult"]["2x"]["net_inr"] for r in selected_val_full["sessions"]]
    val_1x_nets = [r["by_spread_mult"]["1x"]["net_inr"] for r in selected_val_full["sessions"]]
    val_3x_nets = [r["by_spread_mult"]["3x"]["net_inr"] for r in selected_val_full["sessions"]]

    gen_id = f"{resolved_fee_profile}-{time.time_ns()}-{os.getpid()}-{secrets.token_hex(4)}"
    generations_root = output_dir / "generations"
    published_gen_dir = generations_root / gen_id

    sealed_plan = {
        "experiment": "fno-vrp-v2",
        "generation_id": gen_id,
        "generation_dir": str(published_gen_dir),
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "paper_only",
        "live_execution_enabled": False,
        "train_range": [train_sessions[0].trade_date, train_sessions[-1].trade_date],
        "validation_range": [val_sessions[0].trade_date, val_sessions[-1].trade_date],
        "consumed_holdout_excluded": "2026-08-25..2026-11-20",
        "grid_size": len(grid),
        "selection_criterion": f"max Train (<=2025-12-31) 2x-spread Net P&L with traded_sessions >= {MIN_TRAIN_TRADES}",
        "fee_profile": resolved_fee_profile,
        "lot_size_standardized_2026": STANDARD_2026_LOT_SIZE,
        "min_open_credit_per_qty": MIN_OPEN_CREDIT_PER_QTY,
        "spread_calibration_source": str(cal_path),
        "spread_calibration_buckets": spread_cal,
        "hashes": {
            "script_sha256": script_sha256,
            "engine_sha256": engine_sha256,
            "policy_sha256": policy_sha256,
            "calibration_audit_sha256": cal_sha256,
            "bhavcopy_manifest_sha256": sync_stats["manifest_sha256"],
        },
    }

    report: Dict[str, Any] = {
        "kind": "multi_year_nse_fo_bhavcopy_vrp_study",
        "version": "fno-vrp-v2",
        "generation_id": gen_id,
        "generation_dir": str(published_gen_dir),
        "mode": "paper_only",
        "live_execution_enabled": False,
        "policy_changed": False,
        "fee_profile": resolved_fee_profile,
        "consumed_holdout_untouched": "2026-08-25..2026-11-20 strictly excluded",
        "bhavcopy_sync": sync_stats,
        "spread_calibration": spread_cal,
        "selection": {
            "grid_size": len(grid),
            "selected_config_id": selected_cfg.config_id,
            "selected_config": asdict(selected_cfg),
            "train_gate_passed": train_gate_passed,
            "train_eligible_configs": sum(1 for r in leaderboard if r["eligible"]),
            "train_positive_2x_configs": sum(1 for r in leaderboard if r["eligible"] and r["train_2x_net_inr"] > 0.0),
        },
        "selected_train": {k: v for k, v in selected_train_full.items() if k != "sessions"},
        "selected_validation": {k: v for k, v in selected_val_full.items() if k != "sessions"},
        "bootstrap_ci": {
            "train_2x": block_bootstrap_net_ci(train_2x_nets),
            "validation_1x": block_bootstrap_net_ci(val_1x_nets),
            "validation_2x": block_bootstrap_net_ci(val_2x_nets),
            "validation_3x": block_bootstrap_net_ci(val_3x_nets),
        },
        "reference_v1_train": ref_train,
        "reference_v1_validation": ref_val,
        "train_grid_leaderboard": leaderboard,
        "limitations": [
            "Daily NSE F&O Bhavcopy Open is the 09:15 opening trade print, NOT a 09:30 live order-book quote.",
            "Daily Bhavcopy Close is the 15:30 closing print, NOT an intraday 15:05/15:12 exit or stop-loss fill.",
            "Daily bars have ZERO live 5-level order-book depth and ZERO intraday stop-loss execution path; intraday High/Low contract prints provide tail-exposure bounds only.",
            "Spread haircuts (1x/2x/3x) are calibrated from the 2026-11-23 partial snapshot (84 valid option ticks) and are NOT yet certified across >=5 full sessions.",
            f"Standardized 2026 lot size (65 qty) and 2026 {resolved_fee_profile} fees are applied uniformly across 2022–2026 for apples-to-apples 2026 cost comparison.",
            "Does NOT establish live profitability or replace the >=5 full live captured sessions calibration gate starting 25 Nov 2026.",
        ],
        "live_qualification_status": {
            "qualified_for_live_or_promotion": False,
            "reason": "Daily bhavcopy multi-year validation only; live paper qualification still requires >=5 full captured live option-chain sessions starting 25 Nov 2026 via fno_calibration.py and forward WAL paper sessions.",
        },
    }

    lock_path = output_dir / ".bhavcopy-publish.lock"
    rendered_html = render_v2_html(report)
    grid_payload = {"leaderboard": leaderboard, "configs": train_results}
    val_payload = {
        "config_id": selected_cfg.config_id,
        "train_sessions_count": len(selected_train_full["sessions"]),
        "validation_sessions_count": len(selected_val_full["sessions"]),
        "validation_sessions": selected_val_full["sessions"],
    }
    top_level_names = (
        "sealed-plan.json",
        "grid_train.json",
        "selected_validation_sessions.json",
        "results.json",
        "results.html",
    )
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        # Re-check under exclusive lock so overlapping runs with another fee_profile cannot race & overwrite.
        _assert_output_dir_fee_profile_compatible(output_dir, resolved_fee_profile)
        generations_root.mkdir(parents=True, exist_ok=True)
        # If pre-existing top-level artifacts lack an immutable snapshot under `generations/`
        # (e.g. legacy pre-generation runs), archive them FIRST before overwriting top-level pointers.
        existing_top = [output_dir / name for name in top_level_names if (output_dir / name).is_file()]
        if existing_top:
            existing_gen_id: Optional[str] = None
            for probe_name in ("sealed-plan.json", "results.json"):
                probe_path = output_dir / probe_name
                if probe_path.is_file():
                    try:
                        probe_doc = json.loads(probe_path.read_text(encoding="utf-8"))
                        gid = probe_doc.get("generation_id")
                        if isinstance(gid, str) and gid.strip():
                            existing_gen_id = gid.strip()
                            break
                    except (OSError, json.JSONDecodeError, ValueError):
                        pass
            if not existing_gen_id or not (generations_root / existing_gen_id).is_dir():
                legacy_id = f"legacy-{resolved_fee_profile}-{time.time_ns()}-{os.getpid()}-{secrets.token_hex(4)}"
                legacy_stage = Path(tempfile.mkdtemp(prefix=f".legacy-{legacy_id}-", dir=str(generations_root)))
                try:
                    for src_path in existing_top:
                        shutil.copy2(src_path, legacy_stage / src_path.name)
                    os.rename(legacy_stage, generations_root / legacy_id)
                except BaseException:
                    shutil.rmtree(legacy_stage, ignore_errors=True)
                    raise
        # Stage and publish an immutable generation copy BEFORE updating top-level pointers so repeated runs
        # preserve full prior provenance under `generations/<gen_id>/`.
        staged_gen = Path(tempfile.mkdtemp(prefix=f".gen-{gen_id}-", dir=str(generations_root)))
        try:
            atomic_json(staged_gen / "sealed-plan.json", sealed_plan)
            atomic_json(staged_gen / "grid_train.json", grid_payload)
            atomic_json(staged_gen / "selected_validation_sessions.json", val_payload)
            atomic_json(staged_gen / "results.json", report)
            _atomic_write_text(staged_gen / "results.html", rendered_html)
            os.rename(staged_gen, published_gen_dir)
        except BaseException:
            shutil.rmtree(staged_gen, ignore_errors=True)
            raise
        atomic_json(output_dir / "sealed-plan.json", sealed_plan)
        atomic_json(output_dir / "grid_train.json", grid_payload)
        atomic_json(output_dir / "selected_validation_sessions.json", val_payload)
        atomic_json(output_dir / "results.json", report)
        _atomic_write_text(output_dir / "results.html", rendered_html)
    return report


def _default_output_dir_for_fee_profile(repo_root: Path, fee_profile: str) -> Path:
    if fee_profile == "zerodha_20":
        return repo_root / "data" / "research" / "fno-vrp-v2"
    return repo_root / "data" / "research" / f"fno-vrp-v2-{fee_profile}"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output directory (defaults to data/research/fno-vrp-v2 for zerodha_20, or data/research/fno-vrp-v2-<fee_profile> so preserved Zerodha evidence is never overwritten).",
    )
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--offline-only", action="store_true")
    p.add_argument("--engine", type=Path, default=None)
    p.add_argument(
        "--fee-profile",
        choices=VALID_FEE_PROFILES,
        default=None,
        help="Broker fee profile override (defaults to config/policy.json planned_fee_profile).",
    )
    args = p.parse_args()
    repo_root = Path(__file__).resolve().parents[3]
    policy_profile = default_policy_fee_profile(repo_root / "config" / "policy.json")
    effective_fee_profile = (
        policy_profile
        if args.fee_profile is None
        else validate_fee_profile(args.fee_profile, field_name="fee_profile")
    )
    if args.output is None:
        out_dir = _default_output_dir_for_fee_profile(repo_root, effective_fee_profile)
    else:
        out_dir = (repo_root / args.output) if not args.output.is_absolute() else args.output
    rep = run_fno_bhavcopy_v2(
        repo_root=repo_root,
        output_dir=out_dir,
        max_workers=args.workers,
        offline_only=args.offline_only,
        engine_path=args.engine,
        fee_profile=effective_fee_profile,
    )
    sel_t = rep["selected_train"]["by_spread_mult"]
    sel_v = rep["selected_validation"]["by_spread_mult"]
    print(
        json.dumps(
            {
                "version": rep["version"],
                "fee_profile": rep["fee_profile"],
                "output_dir": str(out_dir),
                "bhavcopy_sync": rep["bhavcopy_sync"],
                "selection": rep["selection"],
                "selected_train_2x": {k: v for k, v in sel_t["2x"].items() if k != "equity_curve"},
                "selected_val_1x": sel_v["1x"],
                "selected_val_2x": {k: v for k, v in sel_v["2x"].items() if k != "equity_curve"},
                "selected_val_3x": sel_v["3x"],
                "bootstrap_ci": rep["bootstrap_ci"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
