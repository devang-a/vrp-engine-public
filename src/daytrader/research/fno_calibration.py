"""Live NIFTY Option Chain Calibration & Defined-Risk Spread Readiness Audit.

Prepares the untouched ₹1,00,000 `index_fno` paper lane without inventing synthetic
option prices or claiming profitability from uncalibrated Black-76 assumptions.
Measures from real archived `OptionChainSnapshotEvent` + `TickEvent` shards:
  - Quote coverage & session completeness (distinct minute snapshots per expiry)
  - Realized ATM±10 bid-ask half-spreads (INR and bps) by moneyness bucket
  - Live ATM IV, put-call skew, and intraday ATM straddle decay curve
  - Exact 2026 Zerodha Index Options round-trip breakeven cost (₹20/leg, 0.15% sell STT)
  - Defined-risk hedged spread margin & qualification gates (>=5 full sessions)
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
import gzip
import json
import math
import statistics
import zlib
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daytrader.core.clock import IST, ns_to_ist_dt
from daytrader.domain.costs import (
    Side,
    VALID_FEE_PROFILES,
    default_policy_fee_profile,
    validate_fee_profile,
)
from daytrader.domain.instruments import Exchange, OptionRight, make_index_option
from daytrader.engine_cli import calc_fees_batch, calc_indicative_margin_batch


MIN_QUALIFYING_SESSIONS = 5
MIN_SNAPSHOTS_PER_SESSION = 300  # >=300 of 350 entry-window minutes
MIN_QUOTE_MINUTES_PER_SESSION = 240  # >=240 distinct minutes with valid executable option quotes
MIN_EXECUTABLE_LOT_QTY = 65  # >=1 NIFTY lot on both bid and ask for executable quote qualification
MIN_EXECUTABLE_LOT_QTY_SENSEX = 20  # >=1 SENSEX lot (2026 BSE lot) on both bid and ask

SUPPORTED_CALIBRATION_UNDERLYINGS = ("NIFTY", "SENSEX")


def _resolve_underlying_spec(underlying: str) -> Dict[str, Any]:
    und = str(underlying or "NIFTY").strip().upper()
    if und == "NIFTY":
        return {
            "underlying": "NIFTY",
            "exchange": Exchange.NFO,
            "exchange_str": "NFO",
            "opt_prefix": "NFO:OPT:NIFTY:",
            "min_lot_qty": MIN_EXECUTABLE_LOT_QTY,
            "lot_size": 65,
            "freeze_quantity": 1755,
            "strike_step": 50.0,
            "default_spot": 25500.0,
            "buckets": ["ATM_0_75", "NEAR_OTM_100_200", "WING_250_400", "FAR_WING_450_PLUS"],
            "scan_key": "fno",
        }
    if und == "SENSEX":
        return {
            "underlying": "SENSEX",
            "exchange": Exchange.BFO,
            "exchange_str": "BFO",
            "opt_prefix": "BFO:OPT:SENSEX:",
            "min_lot_qty": MIN_EXECUTABLE_LOT_QTY_SENSEX,
            "lot_size": 20,
            "freeze_quantity": 1000,
            "strike_step": 100.0,
            "default_spot": 83000.0,
            "buckets": ["ATM_0_250", "NEAR_OTM_300_700", "WING_800_1400", "FAR_WING_1500_PLUS"],
            "scan_key": "sensex_fno",
        }
    raise ValueError(
        f"Unsupported calibration underlying {underlying!r} (expected one of {SUPPORTED_CALIBRATION_UNDERLYINGS})"
    )


def _is_finalized_jsonl(path: Path) -> bool:
    return path.name.endswith(".jsonl") or path.name.endswith(".jsonl.gz")


def _is_valid_iso_date(text: str) -> bool:
    if len(text) != 10 or text[4] != "-" or text[7] != "-":
        return False
    try:
        datetime.strptime(text, "%Y-%m-%d")
        return True
    except ValueError:
        return False


@dataclass(frozen=True)
class SpreadQuoteStat:
    bucket: str
    quotes: int
    median_spread_inr: float
    p90_spread_inr: float
    median_half_spread_bps: float
    median_bid_qty: float
    median_ask_qty: float


def _parse_finite_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return out if math.isfinite(out) else None


def _parse_int(val: Any) -> Optional[int]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            return None
        return int(val)
    if isinstance(val, str):
        try:
            return int(val.strip())
        except ValueError:
            return None
    return None


def _parse_option_id(
    iid: Any,
    expected_exchange: str = "NFO",
    expected_underlying: str = "NIFTY",
    expected_expiry: Optional[str] = None,
    expected_right: Optional[str] = None,
) -> Optional[Tuple[str, float, str]]:
    if not isinstance(iid, str):
        return None
    parts = iid.split(":")
    if len(parts) != 6:
        return None
    if parts[0] != expected_exchange or parts[1] != "OPT" or parts[2] != expected_underlying:
        return None
    expiry = parts[3].strip()
    if not expiry:
        return None
    if expected_expiry is not None and expiry != expected_expiry:
        return None
    strike = _parse_finite_float(parts[4])
    if strike is None or strike <= 0.0:
        return None
    right = parts[5]
    if right not in ("CE", "PE"):
        return None
    if expected_right is not None and right != expected_right:
        return None
    return (expiry, strike, right)


def _parse_nifty_option_id(
    iid: Any,
    expected_expiry: Optional[str] = None,
    expected_right: Optional[str] = None,
) -> Optional[Tuple[str, float, str]]:
    return _parse_option_id(
        iid,
        expected_exchange="NFO",
        expected_underlying="NIFTY",
        expected_expiry=expected_expiry,
        expected_right=expected_right,
    )


def _iter_jsonl_rows(path: Path):
    opener = gzip.open if path.suffix == ".gz" else open
    try:
        with opener(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    yield True, json.loads(line)
                except json.JSONDecodeError:
                    yield False, None
    except (OSError, EOFError, UnicodeDecodeError, zlib.error):
        yield False, None


def _moneyness_bucket(strike: float, spot: float, underlying: str = "NIFTY") -> str:
    diff = abs(strike - spot)
    if underlying.upper() == "SENSEX":
        if diff <= 250.0:
            return "ATM_0_250"
        if diff <= 700.0:
            return "NEAR_OTM_300_700"
        if diff <= 1400.0:
            return "WING_800_1400"
        return "FAR_WING_1500_PLUS"
    if diff <= 75.0:
        return "ATM_0_75"
    if diff <= 200.0:
        return "NEAR_OTM_100_200"
    if diff <= 400.0:
        return "WING_250_400"
    return "FAR_WING_450_PLUS"


def calibrate_option_archive(
    archive_root: Path,
    asof: Optional[str] = None,
    engine_path: Optional[Path] = None,
    fee_profile: Optional[str] = None,
    underlying: str = "NIFTY",
) -> Dict[str, Any]:
    """Audit real recorded NIFTY or SENSEX option chains & ticks under `archive_root`.

    Strictly ignores smoke directories, in-progress `.tmp` files, dates after `asof`,
    mispartitioned rows, wrong-underlying/empty chains, non-finite values, and after-hours/crossed/sub-lot ticks.
    Never modifies `config/policy.json`.
    """
    spec = _resolve_underlying_spec(underlying)
    target_und = spec["underlying"]
    target_exch_str = spec["exchange_str"]
    target_opt_prefix = spec["opt_prefix"]
    min_lot_qty = int(spec["min_lot_qty"])

    resolved_fee_profile = (
        default_policy_fee_profile()
        if fee_profile is None
        else validate_fee_profile(fee_profile, field_name="fee_profile")
    )
    if not archive_root.exists():
        raise FileNotFoundError(f"Archive root not found: {archive_root}")

    session_minutes: Dict[str, set] = defaultdict(set)
    session_quote_minutes: Dict[str, set] = defaultdict(set)
    session_straddles: Dict[str, List[tuple[str, float, float, float]]] = defaultdict(list)
    # Keyed by (day, bucket, minute_key) -> latest causal quote sample in that minute
    # (prevents intra-minute lookahead AND burst-minute weighting distortion).
    per_day_minute_quotes: Dict[str, Dict[str, Dict[str, Tuple[int, float, float, int, int]]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    snaps_by_day: Dict[str, List[Tuple[int, float]]] = defaultdict(list)
    valid_option_ticks = 0
    rejected_option_ticks = 0
    chain_snapshots = 0

    for day_dir in sorted(archive_root.glob("date=*")):
        if not day_dir.is_dir():
            continue
        day = day_dir.name[5:]
        if not _is_valid_iso_date(day):
            continue
        if asof is not None and day > asof:
            continue

        # 1. Read finalized OptionChainSnapshotEvent files with exact nanosecond timestamps
        for path in sorted(day_dir.glob("*option_chain*.jsonl*")):
            if not _is_finalized_jsonl(path):
                continue
            for ok, row in _iter_jsonl_rows(path):
                if not ok or not isinstance(row, dict):
                    continue
                if row.get("event_type") != "OptionChainSnapshotEvent":
                    continue
                payload = row.get("payload")
                if not isinstance(payload, dict):
                    continue
                underlying_raw = payload.get("underlying")
                if not isinstance(underlying_raw, str) or underlying_raw.strip().upper() != target_und:
                    continue
                expiry_raw = payload.get("expiry")
                if not isinstance(expiry_raw, str) or not expiry_raw.strip():
                    continue
                expiry = expiry_raw.strip()
                ts_ns = _parse_int(payload.get("ts_event_ns"))
                if ts_ns is None:
                    continue
                try:
                    dt = ns_to_ist_dt(ts_ns)
                except (ValueError, OverflowError, OSError):
                    continue
                row_date = dt.date().isoformat()
                if row_date != day or (asof is not None and row_date > asof):
                    continue
                hms = dt.strftime("%H:%M:%S")
                if not ("09:15:00" <= hms <= "15:30:00"):
                    continue
                spot = _parse_finite_float(payload.get("spot_price"))
                if spot is None or spot <= 0.0:
                    continue

                strikes = payload.get("strikes")
                if not isinstance(strikes, list) or not strikes:
                    continue
                valid_strikes: List[Tuple[float, Dict[str, Any]]] = []
                snapshot_valid = True
                has_valid_option_id = False
                for s in strikes:
                    if not isinstance(s, dict):
                        snapshot_valid = False
                        break
                    k_val = _parse_finite_float(s.get("strike"))
                    if k_val is None or k_val <= 0.0:
                        snapshot_valid = False
                        break
                    c_id = s.get("call_id")
                    p_id = s.get("put_id")
                    if c_id is not None:
                        if (
                            _parse_option_id(
                                c_id,
                                expected_exchange=target_exch_str,
                                expected_underlying=target_und,
                                expected_expiry=expiry,
                                expected_right="CE",
                            )
                            is None
                        ):
                            snapshot_valid = False
                            break
                        has_valid_option_id = True
                    if p_id is not None:
                        if (
                            _parse_option_id(
                                p_id,
                                expected_exchange=target_exch_str,
                                expected_underlying=target_und,
                                expected_expiry=expiry,
                                expected_right="PE",
                            )
                            is None
                        ):
                            snapshot_valid = False
                            break
                        has_valid_option_id = True
                    valid_strikes.append((k_val, s))
                if not snapshot_valid or not has_valid_option_id or not valid_strikes:
                    continue

                minute_key = dt.strftime("%H:%M")
                chain_snapshots += 1
                session_minutes[day].add(minute_key)
                snaps_by_day[day].append((ts_ns, spot))

                _, atm = min(valid_strikes, key=lambda pair: abs(pair[0] - spot))
                c_ltp = _parse_finite_float(atm.get("call_ltp")) or 0.0
                p_ltp = _parse_finite_float(atm.get("put_ltp")) or 0.0
                c_iv = _parse_finite_float(atm.get("call_iv")) or 0.0
                p_iv = _parse_finite_float(atm.get("put_iv")) or 0.0
                if c_ltp > 0.0 and p_ltp > 0.0:
                    iv_mid = (c_iv + p_iv) / 2.0 if (c_iv > 0.0 and p_iv > 0.0) else max(c_iv, p_iv)
                    session_straddles[day].append((minute_key, spot, c_ltp + p_ltp, iv_mid))

        snaps_by_day[day].sort(key=lambda x: x[0])
        snap_ts_list = [ts for ts, _ in snaps_by_day[day]]

        # 2. Read finalized option TickEvent files; join strictly on latest snapshot <= tick ts_ns
        for path in sorted(day_dir.glob("*ticks*.jsonl*")):
            if not _is_finalized_jsonl(path):
                continue
            for ok, row in _iter_jsonl_rows(path):
                if not ok or not isinstance(row, dict):
                    rejected_option_ticks += 1
                    continue
                if row.get("event_type") != "TickEvent":
                    continue
                payload = row.get("payload")
                if not isinstance(payload, dict):
                    rejected_option_ticks += 1
                    continue
                iid = payload.get("instrument_id")
                if not isinstance(iid, str):
                    rejected_option_ticks += 1
                    continue
                if not iid.startswith(target_opt_prefix):
                    continue
                parsed_id = _parse_option_id(
                    iid,
                    expected_exchange=target_exch_str,
                    expected_underlying=target_und,
                )
                if parsed_id is None:
                    rejected_option_ticks += 1
                    continue
                _, strike, _ = parsed_id
                ts_ns = _parse_int(payload.get("ts_event_ns"))
                if ts_ns is None:
                    rejected_option_ticks += 1
                    continue
                try:
                    dt = ns_to_ist_dt(ts_ns)
                except (ValueError, OverflowError, OSError):
                    rejected_option_ticks += 1
                    continue
                row_date = dt.date().isoformat()
                if row_date != day or (asof is not None and row_date > asof):
                    rejected_option_ticks += 1
                    continue
                hms = dt.strftime("%H:%M:%S")
                if not ("09:15:00" <= hms <= "15:30:00"):
                    rejected_option_ticks += 1
                    continue
                if "ltp" in payload and payload.get("ltp") is not None:
                    ltp = _parse_finite_float(payload.get("ltp"))
                    if ltp is None or ltp <= 0.0:
                        rejected_option_ticks += 1
                        continue
                bid = _parse_finite_float(payload.get("bid"))
                ask = _parse_finite_float(payload.get("ask"))
                bid_qty = _parse_int(payload.get("bid_qty"))
                ask_qty = _parse_int(payload.get("ask_qty"))
                if (
                    bid is None
                    or ask is None
                    or bid_qty is None
                    or ask_qty is None
                    or bid <= 0.0
                    or ask <= 0.0
                    or bid >= ask
                    or bid_qty < min_lot_qty
                    or ask_qty < min_lot_qty
                ):
                    rejected_option_ticks += 1
                    continue
                idx = bisect_right(snap_ts_list, ts_ns) - 1
                if idx < 0:
                    rejected_option_ticks += 1
                    continue
                spot = snaps_by_day[day][idx][1]
                if not math.isfinite(spot) or spot <= 0.0:
                    rejected_option_ticks += 1
                    continue
                mid = 0.5 * (bid + ask)
                spread = ask - bid
                half_bps = (0.5 * spread / mid) * 10000.0 if mid > 0.0 else float("nan")
                if not (math.isfinite(mid) and math.isfinite(spread) and math.isfinite(half_bps)):
                    rejected_option_ticks += 1
                    continue
                valid_option_ticks += 1
                minute_key = dt.strftime("%H:%M")
                session_quote_minutes[day].add(minute_key)
                bucket = _moneyness_bucket(strike, spot, underlying=target_und)
                sample_key = f"{minute_key}:{iid}"
                prev = per_day_minute_quotes[day][bucket].get(sample_key)
                if prev is None or ts_ns >= prev[0]:
                    per_day_minute_quotes[day][bucket][sample_key] = (
                        ts_ns,
                        spread,
                        half_bps,
                        bid_qty,
                        ask_qty,
                    )

    return _finalize_calibration_report(
        archive_root=archive_root,
        asof=asof,
        resolved_fee_profile=resolved_fee_profile,
        engine_path=engine_path,
        chain_snapshots=chain_snapshots,
        valid_option_ticks=valid_option_ticks,
        rejected_option_ticks=rejected_option_ticks,
        session_minutes=session_minutes,
        session_quote_minutes=session_quote_minutes,
        per_day_minute_quotes=per_day_minute_quotes,
        ref_spot=next(
            (snaps[-1][1] for _, snaps in sorted(snaps_by_day.items()) if snaps),
            float(spec["default_spot"]),
        ),
        underlying=target_und,
    )


def _finalize_calibration_report(
    *,
    archive_root: Path,
    asof: Optional[str],
    resolved_fee_profile: str,
    engine_path: Optional[Path],
    chain_snapshots: int,
    valid_option_ticks: int,
    rejected_option_ticks: int,
    session_minutes: Dict[str, set],
    session_quote_minutes: Dict[str, set],
    per_day_minute_quotes: Dict[str, Dict[str, Dict[str, Tuple[int, float, float, int, int]]]],
    ref_spot: float,
    underlying: str = "NIFTY",
) -> Dict[str, Any]:
    spec = _resolve_underlying_spec(underlying)
    target_und = spec["underlying"]
    target_exch = spec["exchange"]
    lot_size = int(spec["lot_size"])
    freeze_qty = int(spec["freeze_quantity"])
    strike_step = float(spec["strike_step"])
    bucket_names = list(spec["buckets"])

    qualifying_sessions = sorted(
        d
        for d, mins in session_minutes.items()
        if len(mins) >= MIN_SNAPSHOTS_PER_SESSION
        and len(session_quote_minutes.get(d, set())) >= MIN_QUOTE_MINUTES_PER_SESSION
    )
    qualifying_set = set(qualifying_sessions)

    def _build_spread_stats(allowed_days: Optional[set]) -> List[Dict[str, Any]]:
        out_stats: List[Dict[str, Any]] = []
        for bucket in bucket_names:
            rows: List[Tuple[float, float, int, int]] = []
            for d, bmap in sorted(per_day_minute_quotes.items()):
                if allowed_days is not None and d not in allowed_days:
                    continue
                for _, spread, half_bps, bid_qty, ask_qty in bmap.get(bucket, {}).values():
                    rows.append((spread, half_bps, bid_qty, ask_qty))
            if not rows:
                continue
            sp = sorted(r[0] for r in rows)
            hb = sorted(r[1] for r in rows)
            bq = sorted(r[2] for r in rows)
            aq = sorted(r[3] for r in rows)
            p90_idx = min(len(sp) - 1, int(math.floor(0.90 * (len(sp) - 1))))
            out_stats.append(
                asdict(
                    SpreadQuoteStat(
                        bucket=bucket,
                        quotes=len(rows),
                        median_spread_inr=round(statistics.median(sp), 4),
                        p90_spread_inr=round(sp[p90_idx], 4),
                        median_half_spread_bps=round(statistics.median(hb), 2),
                        median_bid_qty=round(statistics.median(bq), 1),
                        median_ask_qty=round(statistics.median(aq), 1),
                    )
                )
            )
        return out_stats

    # Qualified spread stats come STRICTLY from sessions meeting full coverage thresholds.
    spread_stats = _build_spread_stats(qualifying_set)
    exploratory_spread_stats = _build_spread_stats(None)

    # Exact 2026 Index Options friction & margin estimate for a 1-lot defined-risk Iron Condor.
    atm_strike = round(ref_spot / strike_step) * strike_step
    if target_und == "SENSEX":
        short_off = max(strike_step, round((ref_spot * 0.01) / strike_step) * strike_step)
        wing_w = 1000.0
        ref_expiry = "2026-12-10"
        short_open_px, short_close_px = 180.0, 90.0
        long_open_px, long_close_px = 50.0, 25.0
    else:
        short_off = 100.0
        wing_w = 200.0
        ref_expiry = "2026-11-26"
        short_open_px, short_close_px = 70.0, 35.0
        long_open_px, long_close_px = 20.0, 10.0

    short_ce = make_index_option(
        target_und, ref_expiry, atm_strike + short_off, OptionRight.CE, lot_size, freeze_qty, exchange=target_exch
    )
    long_ce = make_index_option(
        target_und, ref_expiry, atm_strike + short_off + wing_w, OptionRight.CE, lot_size, freeze_qty, exchange=target_exch
    )
    short_pe = make_index_option(
        target_und, ref_expiry, atm_strike - short_off, OptionRight.PE, lot_size, freeze_qty, exchange=target_exch
    )
    long_pe = make_index_option(
        target_und, ref_expiry, atm_strike - short_off - wing_w, OptionRight.PE, lot_size, freeze_qty, exchange=target_exch
    )
    fee_legs = [
        {"instrument": short_ce, "side": Side.SELL, "qty": lot_size, "price": short_open_px, "fee_profile": resolved_fee_profile},
        {"instrument": short_ce, "side": Side.BUY, "qty": lot_size, "price": short_close_px, "fee_profile": resolved_fee_profile},
        {"instrument": short_pe, "side": Side.SELL, "qty": lot_size, "price": short_open_px, "fee_profile": resolved_fee_profile},
        {"instrument": short_pe, "side": Side.BUY, "qty": lot_size, "price": short_close_px, "fee_profile": resolved_fee_profile},
        {"instrument": long_ce, "side": Side.BUY, "qty": lot_size, "price": long_open_px, "fee_profile": resolved_fee_profile},
        {"instrument": long_ce, "side": Side.SELL, "qty": lot_size, "price": long_close_px, "fee_profile": resolved_fee_profile},
        {"instrument": long_pe, "side": Side.BUY, "qty": lot_size, "price": long_open_px, "fee_profile": resolved_fee_profile},
        {"instrument": long_pe, "side": Side.SELL, "qty": lot_size, "price": long_close_px, "fee_profile": resolved_fee_profile},
    ]
    est_rt_fees = sum(float(r["total"]) for r in calc_fees_batch(fee_legs, engine_path=engine_path))
    margin_legs = [
        {
            "instrument": short_ce,
            "side": Side.SELL,
            "qty": lot_size,
            "price": short_open_px,
            "spot_price": ref_spot,
            "is_expiry_day": True,
            "has_protective_hedge": True,
        },
        {
            "instrument": long_ce,
            "side": Side.BUY,
            "qty": lot_size,
            "price": long_open_px,
            "spot_price": ref_spot,
            "is_expiry_day": True,
            "has_protective_hedge": False,
        },
        {
            "instrument": long_pe,
            "side": Side.BUY,
            "qty": lot_size,
            "price": long_open_px,
            "spot_price": ref_spot,
            "is_expiry_day": True,
            "has_protective_hedge": False,
        },
    ]
    est_hedged_margin = sum(calc_indicative_margin_batch(margin_legs, engine_path=engine_path))

    qualified = len(qualifying_sessions) >= MIN_QUALIFYING_SESSIONS and len(spread_stats) >= 2
    exchange_label = "BSE" if target_und == "SENSEX" else "NSE"
    report: Dict[str, Any] = {
        "kind": "index_fno_live_chain_calibration_audit",
        "archive_root": str(archive_root),
        "live_execution_enabled": False,
        "qualified_for_calibration": qualified,
        "gate": {
            "min_qualifying_sessions": MIN_QUALIFYING_SESSIONS,
            "min_snapshots_per_session": MIN_SNAPSHOTS_PER_SESSION,
            "min_quote_minutes_per_session": MIN_QUOTE_MINUTES_PER_SESSION,
            "asof": asof,
            "observed_qualifying_sessions": len(qualifying_sessions),
            "qualifying_dates": qualifying_sessions,
        },
        "coverage": {
            "total_chain_snapshots": chain_snapshots,
            "sessions_with_snapshots": {d: len(m) for d, m in sorted(session_minutes.items())},
            "sessions_with_quote_minutes": {d: len(m) for d, m in sorted(session_quote_minutes.items())},
            "valid_option_ticks": valid_option_ticks,
            "rejected_option_ticks": rejected_option_ticks,
        },
        "spread_by_moneyness": spread_stats,
        "exploratory_spread_by_moneyness": exploratory_spread_stats,
        "reference_1lot_defined_risk_condor": {
            "lot_size": lot_size,
            "fee_profile": resolved_fee_profile,
            "estimated_2026_rt_fees_inr": round(est_rt_fees, 2),
            "estimated_expiry_hedged_margin_inr": round(est_hedged_margin, 2),
            "book_capital_inr": 100000.0,
            "fits_index_fno_book": est_hedged_margin <= 100000.0,
        },
        "qualification": (
            f"Calibrated from >=5 full live {target_und} option-chain sessions."
            if (qualified and target_und != "NIFTY")
            else "Calibrated from >=5 full live option-chain sessions."
            if qualified
            else f"NOT QUALIFIED YET: awaiting >=5 full {exchange_label} sessions of live recorded {target_und} option chains from record-daemon."
            if target_und != "NIFTY"
            else "NOT QUALIFIED YET: awaiting >=5 full NSE sessions of live recorded NIFTY option chains from record-daemon (25 Nov+)."
        ),
    }
    if target_und != "NIFTY":
        report["underlying"] = target_und
        report["exchange"] = spec["exchange_str"]
    return report


def calibrate_option_archive_from_day_scans(
    archive_root: Path,
    day_scans: Dict[str, Dict[str, Any]],
    *,
    asof: Optional[str] = None,
    engine_path: Optional[Path] = None,
    fee_profile: Optional[str] = None,
    underlying: str = "NIFTY",
) -> Dict[str, Any]:
    """Assemble the exact same calibration audit from parallel Rust per-day scans."""
    spec = _resolve_underlying_spec(underlying)
    target_und = spec["underlying"]
    scan_key = spec["scan_key"]
    resolved_fee_profile = (
        default_policy_fee_profile()
        if fee_profile is None
        else validate_fee_profile(fee_profile, field_name="fee_profile")
    )
    if not archive_root.exists():
        raise FileNotFoundError(f"Archive root not found: {archive_root}")

    session_minutes: Dict[str, set] = {}
    session_quote_minutes: Dict[str, set] = {}
    per_day_minute_quotes: Dict[str, Dict[str, Dict[str, Tuple[int, float, float, int, int]]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    chain_snapshots = 0
    valid_option_ticks = 0
    rejected_option_ticks = 0
    ref_spot: Optional[float] = None

    for day in sorted(day_scans.keys()):
        if asof is not None and day > asof:
            continue
        fno = day_scans[day].get(scan_key) or {}
        chain_snapshots += int(fno.get("chain_snapshots", 0))
        valid_option_ticks += int(fno.get("valid_option_ticks", 0))
        rejected_option_ticks += int(fno.get("rejected_option_ticks", 0))
        mins = fno.get("session_minutes") or []
        if mins:
            session_minutes[day] = set(mins)
        qmins = fno.get("session_quote_minutes") or []
        if qmins:
            session_quote_minutes[day] = set(qmins)
        last_snap = fno.get("last_snap")
        if ref_spot is None and isinstance(last_snap, (list, tuple)) and len(last_snap) == 2:
            ref_spot = float(last_snap[1])
        for bucket, bmap in (fno.get("minute_quotes") or {}).items():
            dest = per_day_minute_quotes[day][bucket]
            for skey, vals in bmap.items():
                dest[skey] = (int(vals[0]), float(vals[1]), float(vals[2]), int(vals[3]), int(vals[4]))

    return _finalize_calibration_report(
        archive_root=archive_root,
        asof=asof,
        resolved_fee_profile=resolved_fee_profile,
        engine_path=engine_path,
        chain_snapshots=chain_snapshots,
        valid_option_ticks=valid_option_ticks,
        rejected_option_ticks=rejected_option_ticks,
        session_minutes=session_minutes,
        session_quote_minutes=session_quote_minutes,
        per_day_minute_quotes=per_day_minute_quotes,
        ref_spot=ref_spot if ref_spot is not None else float(spec["default_spot"]),
        underlying=target_und,
    )


def _default_policy_fee_profile() -> str:
    return default_policy_fee_profile()


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit live recorded NIFTY or SENSEX option chains for index_fno calibration.")
    parser.add_argument("--archive", type=Path, default=Path("data/archive"))
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--engine", type=Path, default=None)
    parser.add_argument(
        "--underlying",
        choices=SUPPORTED_CALIBRATION_UNDERLYINGS,
        default="NIFTY",
    )
    parser.add_argument(
        "--fee-profile",
        choices=VALID_FEE_PROFILES,
        default=None,
    )
    args = parser.parse_args()
    fee_profile = (
        _default_policy_fee_profile()
        if args.fee_profile is None
        else validate_fee_profile(args.fee_profile, field_name="fee_profile")
    )
    result = calibrate_option_archive(
        args.archive,
        engine_path=args.engine,
        fee_profile=fee_profile,
        underlying=args.underlying,
    )
    encoded = json.dumps(result, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)


if __name__ == "__main__":
    main()
