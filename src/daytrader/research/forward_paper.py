"""Durable Forward Paper-Session Driver bridging Python archives to Rust `PaperSession`.

Drives `rust/target/release/daytrader-cli paper-session` with commit-before-ack
SQLite durability, deterministic restart replay verification (`paper-session-verify`),
and strictly causal 09:20 IST signal generation. Paper-only (`live_execution_enabled=false`).
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import heapq
import json
import math
import os
import re
import sqlite3
import subprocess
import tempfile
import time
import zlib
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns, ns_to_ist_dt
from daytrader.engine_cli import build_vrp_presets_batch

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _is_valid_iso_date(value: Any) -> bool:
    if not isinstance(value, str) or not _ISO_DATE_RE.match(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class PriorContext:
    prev_close: float
    prev5_ret: float
    atr14: float
    ready: bool


def load_causal_daily_priors(
    daily_db: Path, session_date: str, isins: Dict[str, str]
) -> Dict[str, PriorContext]:
    """Read strictly preceding daily bars (`trade_date < session_date`) in read-only URI mode."""
    out: Dict[str, PriorContext] = {}
    if not daily_db.exists():
        return out
    with sqlite3.connect(f"file:{daily_db.resolve()}?mode=ro", uri=True) as con:
        for cid, isin in isins.items():
            rows = con.execute(
                """SELECT open, high, low, close FROM daily_bars
                   WHERE isin = ? AND series = 'EQ' AND trade_date < ?
                   ORDER BY trade_date DESC LIMIT 20""",
                (isin, session_date),
            ).fetchall()
            if len(rows) < 14:
                continue
            rows.reverse()  # chronological oldest -> newest
            prev_close = float(rows[-1][3])
            close_5ago = float(rows[-6][3])
            if prev_close <= 0 or close_5ago <= 0:
                continue
            trs: List[float] = []
            for idx in range(len(rows) - 14, len(rows)):
                _, hi, lo, _ = rows[idx]
                prev_c = float(rows[idx - 1][3]) if idx > 0 else float(rows[idx][0])
                tr = max(float(hi) - float(lo), abs(float(hi) - prev_c), abs(float(lo) - prev_c))
                trs.append(tr)
            atr14 = (sum(trs) / len(trs)) / prev_close
            out[cid] = PriorContext(
                prev_close=prev_close,
                prev5_ret=prev_close / close_5ago - 1.0,
                atr14=atr14,
                ready=atr14 >= 0.005,
            )
    return out


_MAX_FIXED_PRICE_INR = 1e11


def _fixed_price_scaled(inr: float) -> int:
    return int(round(inr * 10_000.0))


def _safe_fixed_price_inr(
    val: Any, *, allow_zero: bool = True, default: Optional[float] = None
) -> Optional[float]:
    if val is None:
        return default
    if isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(num):
        return None
    if allow_zero:
        if num < 0.0 or num > _MAX_FIXED_PRICE_INR:
            return None
    else:
        if num <= 0.0 or num > _MAX_FIXED_PRICE_INR:
            return None
    return num


def _safe_optional_finite_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _safe_finite_float(val: Any, default: float = 0.0) -> float:
    parsed = _safe_optional_finite_float(val)
    return parsed if parsed is not None else default


def _safe_int_field(val: Any, default: int = 0) -> int:
    if val is None:
        return default
    if isinstance(val, bool):
        raise ValueError("bool_not_int")
    return int(val)


def _rust_instrument_dict(inst: Dict[str, Any]) -> Dict[str, Any]:
    seg = str(inst.get("segment", "EQUITY_MIS")).upper()
    if seg == "INDEX_OPTION":
        strike_val = inst.get("strike")
        strike_scaled = (
            _fixed_price_scaled(float(strike_val)) if strike_val is not None else None
        )
        return {
            "canonical_id": inst["canonical_id"],
            "exchange": str(inst.get("exchange", "NFO")).upper(),
            "segment": "INDEX_OPTION",
            "symbol": inst.get("symbol", inst["canonical_id"]),
            "tick_size": _fixed_price_scaled(float(inst.get("tick_size", 0.05))),
            "lot_size": int(inst.get("lot_size", 65)),
            "freeze_quantity": int(inst.get("freeze_quantity", 1755)),
            "isin": None,
            "underlying": inst.get("underlying", "NIFTY"),
            "expiry": inst["expiry"],
            "strike": strike_scaled,
            "right": str(inst["right"]).upper(),
            "is_weekly": bool(inst.get("is_weekly", True)),
            "is_asm_esm": False,
            "lower_circuit": None,
            "upper_circuit": None,
            "upstox_key": inst.get("upstox_key"),
            "zerodha_symbol": inst.get("zerodha_symbol"),
        }
    if seg == "INDEX_FUTURE":
        return {
            "canonical_id": inst["canonical_id"],
            "exchange": str(inst.get("exchange", "NFO")).upper(),
            "segment": "INDEX_FUTURE",
            "symbol": inst.get("symbol", inst["canonical_id"]),
            "tick_size": _fixed_price_scaled(float(inst.get("tick_size", 0.05))),
            "lot_size": int(inst.get("lot_size", 65)),
            "freeze_quantity": int(inst.get("freeze_quantity", 1755)),
            "isin": None,
            "underlying": inst.get("underlying", "NIFTY"),
            "expiry": inst["expiry"],
            "strike": None,
            "right": None,
            "is_weekly": False,
            "is_asm_esm": False,
            "lower_circuit": None,
            "upper_circuit": None,
            "upstox_key": inst.get("upstox_key"),
            "zerodha_symbol": inst.get("zerodha_symbol"),
        }
    return {
        "canonical_id": inst["canonical_id"],
        "symbol": inst["symbol"],
        "exchange": inst.get("exchange", "NSE"),
        "segment": "EQUITY_MIS",
        "isin": inst.get("isin", "RESEARCH"),
        "tick_size": _fixed_price_scaled(float(inst.get("tick_size", 0.05))),
        "lot_size": int(inst.get("lot_size", 1)),
        "freeze_quantity": int(inst.get("freeze_quantity", 100_000)),
        "expiry": None,
        "strike": None,
        "right": None,
        "is_weekly": False,
        "is_asm_esm": bool(inst.get("is_asm_esm", False)),
    }


def build_session_spec(
    session_id: str,
    session_date: str,
    engine_path: Path,
    model_spec: Dict[str, Any],
    policy_path: Path,
    instruments: Sequence[Dict[str, Any]],
    market_mode: str = "minute_bars",
    purpose: str = "forward_research",
    seed: int = 42,
    strategy: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    if policy.get("live_execution_enabled", False) or policy.get("mode") != "paper_only":
        raise ValueError("Policy must be strictly paper_only with live_execution_enabled=false")
    y, m, d = (int(x) for x in session_date.split("-"))
    start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
    model_sha = sha256_bytes(json.dumps(model_spec, sort_keys=True).encode("utf-8"))
    rust_insts = [_rust_instrument_dict(inst) for inst in instruments]
    spec: Dict[str, Any] = {
        "version": 1,
        "session_id": session_id,
        "purpose": purpose,
        "start_ns": start_ns,
        "seed": seed,
        "engine_sha256": sha256_file(engine_path),
        "model_sha256": model_sha,
        "policy": policy,
        "instruments": rust_insts,
        "market_mode": market_mode,
    }
    if strategy is not None:
        spec["strategy"] = strategy
    return spec


def write_envelopes_jsonl(path: Path, envelopes: Sequence[Dict[str, Any]]) -> Path:
    """Stream envelopes as compact JSONL without materializing a giant string in RAM."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for env in envelopes:
            fh.write(json.dumps(env, separators=(",", ":"), allow_nan=False))
            fh.write("\n")
    return path


def prune_journal_scratch_files(work_dir: Path) -> int:
    """Remove disposable SQLite WAL + inputs scratch files while keeping spec/audit JSONs."""
    removed = 0
    if not work_dir.exists():
        return 0
    patterns = (
        "journal-fno-*.sqlite",
        "journal-fno-*.sqlite-wal",
        "journal-fno-*.sqlite-shm",
        "journal-fno-*.inputs.jsonl",
        "journal-fno-*.lock",
    )
    for pat in patterns:
        for path in work_dir.glob(pat):
            if path.is_file():
                path.unlink(missing_ok=True)
                removed += 1
    return removed


def run_durable_bar_session(
    engine_path: Path,
    db_path: Path,
    spec_path: Path,
    envelopes: Optional[Sequence[Dict[str, Any]]] = None,
    *,
    inputs_path: Optional[Path] = None,
    offline_batch_size: int = 1,
    verify: bool = True,
) -> Dict[str, Any]:
    """Stream envelopes to Rust `paper-session`, then verify full restart replay."""
    batch_size = int(offline_batch_size)
    if batch_size < 1:
        raise ValueError(f"offline_batch_size must be >= 1 (got {offline_batch_size})")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if inputs_path is not None:
        inp_path = inputs_path
    else:
        if envelopes is None:
            raise ValueError("Either envelopes or inputs_path must be provided")
        inp_path = db_path.with_suffix(".inputs.jsonl")
        write_envelopes_jsonl(inp_path, envelopes)

    # All calls here replay a completed regular input file; always request `--summary-only`
    # so Python never buffers millions of per-tick receipts in RAM even when batch_size == 1.
    cmd = [str(engine_path), "paper-session", str(db_path), str(spec_path), str(inp_path), "--summary-only"]
    if batch_size > 1:
        cmd.extend(["--offline-batch-size", str(batch_size)])

    t_sub0 = time.monotonic()
    run_res = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=True,
    )
    submit_sec = round(time.monotonic() - t_sub0, 3)
    lines = [line for line in run_res.stdout.strip().splitlines() if line.strip()]
    summary = json.loads(lines[-1]) if lines else {"submitted_count": 0, "duplicates": 0}
    submitted_count = int(summary["submitted_count"])
    duplicates = int(summary["duplicates"])

    verified_latest = None
    verify_sec = 0.0
    if verify:
        t_ver0 = time.monotonic()
        ver_res = subprocess.run(
            [str(engine_path), "paper-session-verify", str(db_path), str(spec_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        verify_sec = round(time.monotonic() - t_ver0, 3)
        verified_latest = json.loads(ver_res.stdout)
    return {
        "submitted_count": submitted_count,
        "duplicates": duplicates,
        "verified_latest": verified_latest,
        "submit_sec": submit_sec,
        "verify_sec": verify_sec,
    }


def replay_archived_day_through_journal(
    engine_path: Path,
    policy_path: Path,
    archive_day_dir: Path,
    daily_db: Path,
    work_dir: Path,
    purpose: str = "synthetic_test",
) -> Dict[str, Any]:
    """End-to-end driver: convert an archived NSE equity session into durable journal inputs."""
    session_date = archive_day_dir.name.replace("date=", "")
    meta_path = archive_day_dir / "instruments.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else []
    eq_insts = [i for i in meta if str(i.get("canonical_id", "")).startswith("NSE:EQ:")]
    if not eq_insts:
        raise ValueError(f"No NSE:EQ instruments found in {meta_path}")
    eq_ids = {i["canonical_id"] for i in eq_insts}
    isins = {i["canonical_id"]: i.get("isin", "") for i in eq_insts}

    bars: List[Dict[str, Any]] = []
    for bf in sorted(archive_day_dir.glob("bars_1m*.jsonl.gz")):
        with gzip.open(bf, "rt", encoding="utf-8") as fh:
            for line in fh:
                row = json.loads(line)
                if row.get("event_type") != "BarEvent":
                    continue
                p = row["payload"]
                if p["instrument_id"] in eq_ids:
                    bars.append(p)
    bars.sort(key=lambda b: (int(b["ts_close_ns"]), b["instrument_id"]))

    priors = load_causal_daily_priors(daily_db, session_date, isins)
    model_spec = {
        "strategy": "catalyst_v15_union_surge8_rvol30_st10",
        "min_prev5_ret": 0.08,
        "min_gap": 0.005,
        "stop_atr_mult": 1.0,
        "exit_hms": "15:05:00",
    }
    spec = build_session_spec(
        session_id=f"paper-{session_date}",
        session_date=session_date,
        engine_path=engine_path,
        model_spec=model_spec,
        policy_path=policy_path,
        instruments=eq_insts,
        market_mode="minute_bars",
        purpose=purpose,
    )
    work_dir.mkdir(parents=True, exist_ok=True)
    spec_path = work_dir / f"spec-{session_date}.json"
    spec_path.write_text(json.dumps(spec, indent=2, sort_keys=True), encoding="utf-8")
    db_path = work_dir / f"journal-{session_date}.sqlite"

    envelopes: List[Dict[str, Any]] = []
    seq = 0
    seen_open: Dict[str, float] = {}
    emitted_entry: set[str] = set()
    last_ts = spec["start_ns"]

    for b in bars:
        ts_close = int(b["ts_close_ns"])
        ts_open = int(b["ts_open_ns"])
        iid = b["instrument_id"]
        if iid not in seen_open:
            seen_open[iid] = float(b["open"])
        seq += 1
        last_ts = max(last_ts, ts_close)
        envelopes.append(
            {
                "input_id": f"bar-{seq:06d}",
                "observed_ns": ts_close,
                "input": {
                    "kind": "bar",
                    "data": {
                        "ts_open_ns": ts_open,
                        "ts_close_ns": ts_close,
                        "instrument_id": iid,
                        "interval_sec": int(b.get("interval_sec", 60)),
                        "open": _fixed_price_scaled(float(b["open"])),
                        "high": _fixed_price_scaled(float(b["high"])),
                        "low": _fixed_price_scaled(float(b["low"])),
                        "close": _fixed_price_scaled(float(b["close"])),
                        "volume": int(b["volume"]),
                        "vwap": _fixed_price_scaled(float(b.get("vwap") or b["close"])),
                        "oi": int(b.get("oi", 0)),
                    },
                },
            }
        )
        hms = ns_to_ist_dt(ts_close).strftime("%H:%M:%S")
        if hms == "09:20:00" and iid not in emitted_entry and iid in priors and priors[iid].ready:
            pr = priors[iid]
            gap = seen_open[iid] / pr.prev_close - 1.0
            if pr.prev5_ret > 0.08 and 0.005 < gap < 0.12:
                emitted_entry.add(iid)
                stop_frac = max(0.008, min(0.05, pr.atr14 * 1.0))
                qty = min(
                    int(25000.0 * 0.0075 / (float(b["close"]) * stop_frac)),
                    int(25000.0 * 0.95 / float(b["close"])),
                )
                if qty > 0:
                    seq += 1
                    envelopes.append(
                        {
                            "input_id": f"ord-{seq:06d}",
                            "observed_ns": ts_close,
                            "input": {
                                "kind": "order",
                                "data": {
                                    "model_sha256": spec["model_sha256"],
                                    "feature_cutoff_ns": ts_close,
                                    "produced_ns": ts_close,
                                    "expires_ns": ts_close + 60 * NS_PER_SEC,
                                    "intent": {
                                        "ts_ns": ts_close,
                                        "strategy_id": "catalyst_v15",
                                        "instrument_id": iid,
                                        "side": "SELL",
                                        "qty": qty,
                                        "order_type": "LIMIT",
                                        "limit_price": 0,
                                        "reduce_only": False,
                                        "has_protective_hedge": False,
                                        "is_emergency_flatten": False,
                                        "basket_id": None,
                                        "tag": "surge5d",
                                    },
                                },
                            },
                        }
                    )

    # Merge chronological 15:10:00 and 15:12:00 IST timers so feed gaps never delay cutoffs.
    y, m, d = (int(x) for x in session_date.split("-"))
    t_1510 = ist_datetime_to_ns(datetime(y, m, d, 15, 10, 0, tzinfo=IST))
    t_1512 = ist_datetime_to_ns(datetime(y, m, d, 15, 12, 0, tzinfo=IST))
    merged_envelopes: List[Dict[str, Any]] = []
    sent_1510 = False
    sent_1512 = False
    for env in envelopes:
        obs = int(env["observed_ns"])
        if not sent_1510 and obs >= t_1510:
            seq += 1
            merged_envelopes.append({"input_id": f"timer-1510-{seq:06d}", "observed_ns": t_1510, "input": {"kind": "timer"}})
            sent_1510 = True
        if not sent_1512 and obs >= t_1512:
            seq += 1
            merged_envelopes.append({"input_id": f"timer-1512-{seq:06d}", "observed_ns": t_1512, "input": {"kind": "timer"}})
            sent_1512 = True
        merged_envelopes.append(env)
    if not sent_1510:
        seq += 1
        merged_envelopes.append({"input_id": f"timer-1510-{seq:06d}", "observed_ns": t_1510, "input": {"kind": "timer"}})
    if not sent_1512:
        seq += 1
        merged_envelopes.append({"input_id": f"timer-1512-{seq:06d}", "observed_ns": t_1512, "input": {"kind": "timer"}})
    t_stop = max(last_ts, t_1512) + NS_PER_SEC
    seq += 1
    merged_envelopes.append({"input_id": f"stop-{seq:06d}", "observed_ns": t_stop, "input": {"kind": "stop"}})

    return run_durable_bar_session(engine_path, db_path, spec_path, merged_envelopes)


def default_vrp_condor_config(
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    short_offset_points: float = 200.0,
    wing_width_points: float = 200.0,
    short_offset_pct: Optional[float] = None,
    max_dte_calendar_days: Optional[int] = None,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Train-calibrated, non-overfit default config for `NiftyVrpIronCondorStrategy` via Rust."""
    cfg = build_vrp_presets_batch(
        [
            {
                "preset": "v1",
                "prior_close_spot": prior_close_spot,
                "trailing_rv_pct": trailing_rv_pct,
                "india_vix_pct": india_vix_pct,
            }
        ],
        engine_path=engine_path,
    )[0]
    if short_offset_points != 200.0:
        cfg["short_offset_points"] = float(short_offset_points)
    if wing_width_points != 200.0:
        cfg["wing_width_points"] = float(wing_width_points)
    if short_offset_pct is not None:
        cfg["short_offset_pct"] = float(short_offset_pct)
    if max_dte_calendar_days is not None:
        cfg["max_dte_calendar_days"] = int(max_dte_calendar_days)
    return cfg


def vrp_v2_0dte_condor_config(
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Preregistered `fno-vrp-v2` causal Train-selected 0-DTE config via Rust `vrp_presets`."""
    return build_vrp_presets_batch(
        [
            {
                "preset": "v2",
                "prior_close_spot": prior_close_spot,
                "trailing_rv_pct": trailing_rv_pct,
                "india_vix_pct": india_vix_pct,
            }
        ],
        engine_path=engine_path,
    )[0]


def _parse_pre_market_regime_gate(
    pre_market_regime: Optional[Dict[str, Any]],
    *,
    require_overnight_carry: bool = False,
) -> Tuple[bool, Optional[str], float]:
    """Extract fail-closed macro block flag, reason, and clamped risk multiplier.

    When `require_overnight_carry=True`, ALSO enforces
    `overnight_carry_allowed` and `overnight_carry_risk_multiplier` so an overnight-carry
    entry never carries overnight into a scheduled `0-DTE` macro shock (Budget/RBI/FOMC).
    """
    blocked = False
    block_reason: Optional[str] = None
    risk_mult = 1.0
    if pre_market_regime is not None:
        raw_mult = pre_market_regime.get("risk_multiplier", 1.0)
        if isinstance(raw_mult, bool):
            risk_mult = 0.0
            blocked = True
            block_reason = "INVALID_RISK_MULTIPLIER"
        else:
            try:
                parsed_mult = float(raw_mult)
                if not math.isfinite(parsed_mult):
                    risk_mult = 0.0
                    blocked = True
                    block_reason = "INVALID_RISK_MULTIPLIER"
                else:
                    risk_mult = max(0.0, min(1.0, parsed_mult))
            except (TypeError, ValueError, OverflowError):
                risk_mult = 0.0
                blocked = True
                block_reason = "INVALID_RISK_MULTIPLIER"
        allowed = pre_market_regime.get("vrp_short_vol_allowed", True)
        raw_reasons = pre_market_regime.get("reasons")
        reason_list = raw_reasons if isinstance(raw_reasons, list) else []
        if not isinstance(allowed, bool) or not allowed:
            blocked = True
            tags = [str(r.get("tag", "")) for r in reason_list if isinstance(r, dict) and r.get("tag")]
            block_reason = ",".join(tags) if tags else str(pre_market_regime.get("regime", "EVENT_RISK_BLOCKED"))

        if require_overnight_carry:
            ov_mult_zero = False
            if "overnight_carry_risk_multiplier" in pre_market_regime:
                raw_ov_mult = pre_market_regime.get("overnight_carry_risk_multiplier")
                if isinstance(raw_ov_mult, bool):
                    risk_mult = 0.0
                    blocked = True
                    block_reason = block_reason or "INVALID_OVERNIGHT_RISK_MULTIPLIER"
                else:
                    try:
                        parsed_ov_mult = float(raw_ov_mult)
                        if not math.isfinite(parsed_ov_mult):
                            risk_mult = 0.0
                            blocked = True
                            block_reason = block_reason or "INVALID_OVERNIGHT_RISK_MULTIPLIER"
                        else:
                            risk_mult = min(risk_mult, max(0.0, min(1.0, parsed_ov_mult)))
                            if risk_mult <= 0.0:
                                ov_mult_zero = True
                    except (TypeError, ValueError, OverflowError):
                        risk_mult = 0.0
                        blocked = True
                        block_reason = block_reason or "INVALID_OVERNIGHT_RISK_MULTIPLIER"
            if "overnight_carry_allowed" in pre_market_regime:
                ov_allowed = pre_market_regime.get("overnight_carry_allowed")
                if not isinstance(ov_allowed, bool) or not ov_allowed:
                    blocked = True
                    risk_mult = 0.0
                    raw_ov_reasons = pre_market_regime.get("overnight_carry_reasons")
                    ov_reason_list = raw_ov_reasons if isinstance(raw_ov_reasons, list) else []
                    ov_tags = [
                        str(r.get("tag", ""))
                        for r in ov_reason_list
                        if isinstance(r, dict) and r.get("tag")
                    ]
                    if not ov_tags:
                        ov_tags = [
                            str(r.get("tag", ""))
                            for r in reason_list
                            if isinstance(r, dict) and r.get("tag")
                        ]
                    ov_reason = ",".join(ov_tags) if ov_tags else "OVERNIGHT_CARRY_BLOCKED"
                    block_reason = (
                        f"{block_reason},{ov_reason}"
                        if (block_reason and ov_reason not in block_reason)
                        else (block_reason or ov_reason)
                    )
            if ov_mult_zero:
                blocked = True
                block_reason = block_reason or "OVERNIGHT_CARRY_BLOCKED"
    return blocked, block_reason, risk_mult


def _build_smart_vrp_condor_config(
    preset: str,
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    pre_market_regime: Optional[Dict[str, Any]] = None,
    engine_path: Optional[Path] = None,
    *,
    require_overnight_carry: bool = False,
) -> Dict[str, Any]:
    blocked, block_reason, risk_mult = _parse_pre_market_regime_gate(
        pre_market_regime,
        require_overnight_carry=require_overnight_carry,
    )
    return build_vrp_presets_batch(
        [
            {
                "preset": preset,
                "prior_close_spot": prior_close_spot,
                "trailing_rv_pct": trailing_rv_pct,
                "india_vix_pct": india_vix_pct,
                "blocked_by_macro_event": blocked,
                "macro_event_reason": block_reason,
                "risk_multiplier": risk_mult,
            }
        ],
        engine_path=engine_path,
    )[0]


def vrp_v3_smart_0dte_condor_config(
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    pre_market_regime: Optional[Dict[str, Any]] = None,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Preregistered `fno-vrp-v3-smart` 0-DTE config via Rust `vrp_presets` + Pre-Market Macro Gate."""
    return _build_smart_vrp_condor_config(
        "v3-smart",
        prior_close_spot=prior_close_spot,
        trailing_rv_pct=trailing_rv_pct,
        india_vix_pct=india_vix_pct,
        pre_market_regime=pre_market_regime,
        engine_path=engine_path,
    )


def vrp_v4_kotak_smart_all_dte_condor_config(
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    pre_market_regime: Optional[Dict[str, Any]] = None,
    engine_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Preregistered `fno-vrp-v4-kotak-smart` all-DTE config via Rust `vrp_presets` + Pre-Market Macro Gate."""
    return _build_smart_vrp_condor_config(
        "v4-kotak-smart",
        prior_close_spot=prior_close_spot,
        trailing_rv_pct=trailing_rv_pct,
        india_vix_pct=india_vix_pct,
        pre_market_regime=pre_market_regime,
        engine_path=engine_path,
    )


def _load_seed_nifty_closes(
    seed_path: Path, cutoff_date: Optional[str], inclusive: bool = False
) -> Dict[str, float]:
    """Load strictly causal daily NIFTY closes from a lightweight JSON seed file."""
    if not seed_path.is_file():
        return {}
    try:
        raw = json.loads(seed_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    closes_map = raw.get("closes", raw) if isinstance(raw, dict) else {}
    if not isinstance(closes_map, dict):
        return {}
    out: Dict[str, float] = {}
    for day, val in closes_map.items():
        if not _is_valid_iso_date(day):
            continue
        if cutoff_date is not None:
            if inclusive:
                if day > cutoff_date:
                    continue
            else:
                if day >= cutoff_date:
                    continue
        try:
            c = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(c) and c > 0.0:
            out[day] = c
    return out


def _collect_nifty_closes_from_archives(
    archive_roots: Sequence[Path],
    cutoff_date: str,
    *,
    inclusive: bool = False,
    seed_closes_path: Optional[Path] = None,
    preserve_newer_seed_entries: bool = False,
    known_closes: Optional[Dict[str, float]] = None,
) -> Dict[str, Tuple[int, float]]:
    closes_by_date: Dict[str, Tuple[int, float]] = {}
    seed_cutoff = None if preserve_newer_seed_entries else cutoff_date
    seed_candidates: List[Path] = []
    if seed_closes_path is not None:
        seed_candidates.append(seed_closes_path)
    for root in archive_roots:
        seed_candidates.append(root / "nifty-daily-closes.json")
    for sp in seed_candidates:
        for day, c in _load_seed_nifty_closes(sp, seed_cutoff, inclusive=inclusive).items():
            if day not in closes_by_date:
                closes_by_date[day] = (0, c)
    if known_closes:
        for day, val in known_closes.items():
            if not _is_valid_iso_date(day):
                continue
            if inclusive:
                if day > cutoff_date:
                    continue
            else:
                if day >= cutoff_date:
                    continue
            ts = 1
            raw_close = val
            if isinstance(val, (tuple, list)) and len(val) == 2:
                try:
                    ts = int(val[0])
                except (TypeError, ValueError):
                    continue
                if ts <= 0:
                    continue
                raw_close = val[1]
            try:
                c = float(raw_close)
            except (TypeError, ValueError):
                continue
            if math.isfinite(c) and c > 0.0:
                prev_ts, _ = closes_by_date.get(day, (-1, 0.0))
                if ts >= prev_ts:
                    closes_by_date[day] = (ts, c)

    shard_errors = (
        OSError,
        EOFError,
        zlib.error,
        json.JSONDecodeError,
        KeyError,
        ValueError,
        TypeError,
        AttributeError,
        OverflowError,
    )

    for root in archive_roots:
        if not root.exists():
            continue
        for day_dir in sorted(root.glob("date=*")):
            if not day_dir.is_dir():
                continue
            day = day_dir.name[5:]
            if not _is_valid_iso_date(day):
                continue
            if inclusive:
                if day > cutoff_date:
                    continue
            else:
                if day >= cutoff_date:
                    continue
            prev_ts, prev_close = closes_by_date.get(day, (-1, 0.0))
            last_ts = prev_ts
            last_close = prev_close

            # 1. Verified 1m bars (require exact partition IST date, regular session hours, and full EOF read)
            for path in sorted(day_dir.glob("bars_1m*.jsonl*")):
                if not _is_finalized_jsonl(path):
                    continue
                opener = gzip.open if path.suffix == ".gz" else open
                shard_ts = -1
                shard_close = 0.0
                try:
                    with opener(path, "rt", encoding="utf-8") as fh:
                        for line in fh:
                            line = line.strip()
                            if not line:
                                continue
                            row = json.loads(line)
                            if not isinstance(row, dict):
                                raise ValueError("non-object JSON row")
                            if row.get("event_type") != "BarEvent":
                                continue
                            p = row.get("payload")
                            if not isinstance(p, dict):
                                raise ValueError("non-object payload")
                            if p.get("instrument_id") != "NSE:IDX:NIFTY50":
                                continue
                            ts = int(p["ts_close_ns"])
                            dt = ns_to_ist_dt(ts)
                            if dt.date().isoformat() != day:
                                continue
                            hms = dt.strftime("%H:%M:%S")
                            if not ("09:15:00" <= hms <= "15:30:00"):
                                continue
                            c = float(p["close"])
                            if math.isfinite(c) and c > 0.0 and ts >= shard_ts:
                                shard_ts = ts
                                shard_close = c
                except shard_errors:
                    continue
                if shard_close > 0.0 and shard_ts >= last_ts:
                    last_ts = shard_ts
                    last_close = shard_close

            # 2. Native recorded index ticks & option-chain snapshots (when bars_1m absent)
            if last_close <= 0.0 or last_ts <= 0:
                for path in sorted(day_dir.glob("ws_ticks-*.jsonl*")):
                    if not _is_finalized_jsonl(path):
                        continue
                    opener = gzip.open if path.suffix == ".gz" else open
                    shard_ts = -1
                    shard_close = 0.0
                    try:
                        with opener(path, "rt", encoding="utf-8") as fh:
                            for line in fh:
                                line = line.strip()
                                if not line:
                                    continue
                                row = json.loads(line)
                                if not isinstance(row, dict):
                                    raise ValueError("non-object JSON row")
                                if row.get("event_type") != "TickEvent":
                                    continue
                                p = row.get("payload")
                                if not isinstance(p, dict):
                                    raise ValueError("non-object payload")
                                if p.get("instrument_id") != "NSE:IDX:NIFTY50":
                                    continue
                                ts = int(p["ts_event_ns"])
                                dt = ns_to_ist_dt(ts)
                                if dt.date().isoformat() != day:
                                    continue
                                hms = dt.strftime("%H:%M:%S")
                                if not ("09:15:00" <= hms <= "15:30:00"):
                                    continue
                                c = float(p.get("ltp") or 0.0)
                                if math.isfinite(c) and c > 0.0 and ts >= shard_ts:
                                    shard_ts = ts
                                    shard_close = c
                    except shard_errors:
                        continue
                    if shard_close > 0.0 and shard_ts >= last_ts:
                        last_ts = shard_ts
                        last_close = shard_close

            if last_close <= 0.0 or last_ts <= 0:
                for path in sorted(day_dir.glob("*option_chain*.jsonl*")):
                    if not _is_finalized_jsonl(path):
                        continue
                    opener = gzip.open if path.suffix == ".gz" else open
                    shard_ts = -1
                    shard_close = 0.0
                    try:
                        with opener(path, "rt", encoding="utf-8") as fh:
                            for line in fh:
                                line = line.strip()
                                if not line:
                                    continue
                                row = json.loads(line)
                                if not isinstance(row, dict):
                                    raise ValueError("non-object JSON row")
                                if row.get("event_type") != "OptionChainSnapshotEvent":
                                    continue
                                p = row.get("payload")
                                if not isinstance(p, dict):
                                    raise ValueError("non-object payload")
                                if str(p.get("underlying") or "").upper() != "NIFTY":
                                    continue
                                ts = int(p["ts_event_ns"])
                                dt = ns_to_ist_dt(ts)
                                if dt.date().isoformat() != day:
                                    continue
                                hms = dt.strftime("%H:%M:%S")
                                if not ("09:15:00" <= hms <= "15:30:00"):
                                    continue
                                c = float(p.get("spot_price") or 0.0)
                                if math.isfinite(c) and c > 0.0 and ts >= shard_ts:
                                    shard_ts = ts
                                    shard_close = c
                    except shard_errors:
                        continue
                    if shard_close > 0.0 and shard_ts >= last_ts:
                        last_ts = shard_ts
                        last_close = shard_close

            if math.isfinite(last_close) and last_close > 0.0:
                closes_by_date[day] = (last_ts, last_close)
    return closes_by_date


def export_causal_nifty_closes(
    archive_roots: Sequence[Path],
    out_path: Path,
    *,
    through_date: str = "9999-12-31",
    existing_seed_path: Optional[Path] = None,
    preserve_newer_seed_entries: bool = False,
    known_closes: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    """Export lightweight causal daily NIFTY close map (for fast/cloud prior hydration)."""
    closes_by_date = _collect_nifty_closes_from_archives(
        archive_roots,
        through_date,
        inclusive=True,
        seed_closes_path=existing_seed_path or out_path,
        preserve_newer_seed_entries=preserve_newer_seed_entries,
        known_closes=known_closes,
    )
    ordered = {d: round(closes_by_date[d][1], 2) for d in sorted(closes_by_date.keys())}
    payload = {
        "kind": "causal_nifty_daily_closes",
        "sessions_count": len(ordered),
        "first_date": next(iter(ordered), None),
        "last_date": next(reversed(ordered), None) if ordered else None,
        "closes": ordered,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{out_path.name}.", suffix=".tmp", dir=str(out_path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, out_path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return payload


def load_causal_nifty_priors(
    archive_roots: Sequence[Path],
    session_date: str,
    *,
    seed_closes_path: Optional[Path] = None,
    known_closes: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    """Compute strictly causal prior NIFTY close & trailing 20-day realized vol using dates `< session_date`.

    Supports lightweight causal seed JSON (`nifty-daily-closes.json`), minute-bar archives
    (`bars_1m*.jsonl.gz`), native ticks (`ws_ticks-*.jsonl*`), and option-chain snapshots.
    """
    import math
    import statistics

    closes_by_date = _collect_nifty_closes_from_archives(
        archive_roots,
        session_date,
        inclusive=False,
        seed_closes_path=seed_closes_path,
        known_closes=known_closes,
    )

    ordered_days = sorted(closes_by_date.keys())
    if not ordered_days:
        return {
            "prior_close_spot": None,
            "trailing_rv_pct": None,
            "prior_sessions_used": 0,
            "last_prior_date": None,
            "missing_prior_close": True,
            "missing_trailing_rv": True,
        }
    closes = [closes_by_date[d][1] for d in ordered_days]
    prior_close = round(closes[-1], 2)
    rv20: Optional[float] = None
    if len(closes) >= 21:
        rets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - 20, len(closes))]
        rv20 = round(statistics.pstdev(rets) * math.sqrt(252.0) * 100.0, 4)
    elif len(closes) >= 6:
        rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
        rv20 = round(statistics.pstdev(rets) * math.sqrt(252.0) * 100.0, 4)
    return {
        "prior_close_spot": prior_close,
        "trailing_rv_pct": rv20,
        "prior_sessions_used": len(closes),
        "last_prior_date": ordered_days[-1],
        "missing_prior_close": False,
        "missing_trailing_rv": rv20 is None,
    }


def _collect_india_vix_closes_from_archives(
    archive_roots: Sequence[Path],
    cutoff_date: str,
    *,
    inclusive: bool = False,
    seed_vix_path: Optional[Path] = None,
    known_vix_closes: Optional[Dict[str, Any]] = None,
    scanned_days: Optional[Sequence[str]] = None,
) -> Dict[str, Tuple[int, float]]:
    """Collect latest regular-session (ts_ns, ltp) India VIX close per day strictly <= or < cutoff_date."""
    closes_by_date: Dict[str, Tuple[int, float]] = {}
    if seed_vix_path is not None:
        for day, val in _load_seed_nifty_closes(seed_vix_path, cutoff_date, inclusive=inclusive).items():
            closes_by_date[day] = (-1, val)

    if known_vix_closes:
        for day, raw in known_vix_closes.items():
            if not _is_valid_iso_date(day):
                continue
            if (day > cutoff_date) if inclusive else (day >= cutoff_date):
                continue
            ts_ns = 0
            val_raw = raw
            if isinstance(raw, (list, tuple)) and len(raw) == 2:
                try:
                    ts_ns = int(raw[0])
                except (TypeError, ValueError):
                    continue
                val_raw = raw[1]
            try:
                c = float(val_raw)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(c) or c <= 0.0:
                continue
            prev = closes_by_date.get(day)
            if prev is None or ts_ns >= prev[0]:
                closes_by_date[day] = (ts_ns, c)

    known_days = {
        d
        for d in (known_vix_closes or {})
        if _is_valid_iso_date(d) and ((d <= cutoff_date) if inclusive else (d < cutoff_date))
    }
    if scanned_days:
        known_days.update(
            d
            for d in scanned_days
            if _is_valid_iso_date(d) and ((d <= cutoff_date) if inclusive else (d < cutoff_date))
        )

    for root in archive_roots:
        if not root or not root.exists():
            continue
        for day_dir in sorted(root.glob("date=*")):
            if not day_dir.is_dir():
                continue
            day = day_dir.name[5:]
            if not _is_valid_iso_date(day):
                continue
            if (day > cutoff_date) if inclusive else (day >= cutoff_date):
                continue
            if day in known_days:
                continue
            for path in sorted(day_dir.glob("ws_ticks-*.jsonl*")):
                if not _is_finalized_jsonl(path):
                    continue
                opener = gzip.open if path.suffix == ".gz" else open
                shard_best: Optional[Tuple[int, float]] = None
                shard_ok = True
                try:
                    with opener(path, "rt", encoding="utf-8") as fh:
                        for line in fh:
                            line = line.strip()
                            if not line:
                                continue
                            row = json.loads(line)
                            if not isinstance(row, dict) or row.get("event_type") != "TickEvent":
                                continue
                            p = row.get("payload")
                            if not isinstance(p, dict) or p.get("instrument_id") != "NSE:IDX:INDIAVIX":
                                continue
                            ts_raw = p.get("ts_event_ns")
                            if ts_raw is None or isinstance(ts_raw, bool):
                                shard_ok = False
                                break
                            ts = int(ts_raw)
                            dt = ns_to_ist_dt(ts)
                            if dt.date().isoformat() != day:
                                continue
                            hms = dt.strftime("%H:%M:%S")
                            if not ("09:15:00" <= hms <= "15:30:00"):
                                continue
                            c = _safe_finite_float(p.get("ltp"), 0.0)
                            if c > 0.0 and (shard_best is None or ts >= shard_best[0]):
                                shard_best = (ts, c)
                except (OSError, EOFError, ValueError, KeyError, TypeError, OverflowError, UnicodeDecodeError, zlib.error):
                    shard_ok = False
                if shard_ok and shard_best is not None:
                    prev = closes_by_date.get(day)
                    if prev is None or shard_best[0] >= prev[0]:
                        closes_by_date[day] = shard_best
    return closes_by_date


def export_causal_india_vix_closes(
    archive_roots: Sequence[Path],
    output_path: Path,
    *,
    through_date: str,
    existing_seed_path: Optional[Path] = None,
    preserve_newer_seed_entries: bool = False,
    known_vix_closes: Optional[Dict[str, Any]] = None,
    scanned_days: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build or atomically update `india-vix-daily.json` from archived `NSE:IDX:INDIAVIX` closes."""
    closes_by_date = _collect_india_vix_closes_from_archives(
        archive_roots,
        through_date,
        inclusive=True,
        seed_vix_path=existing_seed_path,
        known_vix_closes=known_vix_closes,
        scanned_days=scanned_days,
    )
    merged: Dict[str, float] = {d: round(v, 4) for d, (_, v) in sorted(closes_by_date.items())}
    if preserve_newer_seed_entries and existing_seed_path is not None:
        for day, val in _load_seed_nifty_closes(existing_seed_path, cutoff_date=None).items():
            if day > through_date and day not in merged:
                merged[day] = round(val, 4)
    merged = dict(sorted(merged.items()))
    payload = {
        "kind": "causal_india_vix_daily_closes",
        "through_date": max(merged.keys()) if merged else through_date,
        "sessions": len(merged),
        "closes": merged,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{output_path.name}.", suffix=".tmp", dir=str(output_path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, output_path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return payload


def load_causal_india_vix_prior(
    archive_roots: Sequence[Path],
    session_date: str,
    *,
    seed_vix_path: Optional[Path] = None,
    known_vix_closes: Optional[Dict[str, Any]] = None,
    scanned_days: Optional[Sequence[str]] = None,
) -> Optional[float]:
    """Return latest strictly causal (`< session_date`) India VIX close if available, else None."""
    closes_by_date = _collect_india_vix_closes_from_archives(
        archive_roots,
        session_date,
        inclusive=False,
        seed_vix_path=seed_vix_path,
        known_vix_closes=known_vix_closes,
        scanned_days=scanned_days,
    )
    if not closes_by_date:
        return None
    latest_day = sorted(closes_by_date.keys())[-1]
    return round(closes_by_date[latest_day][1], 4)


def _infer_option_instrument(canonical_id: str) -> Optional[Dict[str, Any]]:
    parts = canonical_id.split(":")
    if len(parts) != 6 or parts[1] != "OPT":
        return None
    exch, _, und, expiry, strike_s, right = parts
    try:
        strike = float(strike_s)
    except ValueError:
        return None
    lot_map = {"NIFTY": (65, 1755), "SENSEX": (20, 1000), "BANKNIFTY": (30, 900), "FINNIFTY": (60, 1800)}
    lot_size, freeze_qty = lot_map.get(und.upper(), (65, 1755))
    return {
        "canonical_id": canonical_id,
        "exchange": exch.upper(),
        "segment": "INDEX_OPTION",
        "symbol": f"{und}_{expiry}_{int(strike)}_{right}",
        "tick_size": 0.05,
        "lot_size": lot_size,
        "freeze_quantity": freeze_qty,
        "underlying": und.upper(),
        "expiry": expiry,
        "strike": strike,
        "right": right.upper(),
        "is_weekly": True,
    }


def _is_finalized_jsonl(path: Path) -> bool:
    name = path.name
    return name.endswith(".jsonl") or name.endswith(".jsonl.gz")


def _load_recorded_option_metadata(archive_day_dir: Path) -> Dict[str, Dict[str, Any]]:
    meta_path = archive_day_dir / "instruments.json"
    if not meta_path.is_file():
        return {}
    try:
        rows = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(rows, list):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        cid = str(row.get("canonical_id") or "")
        if not cid.startswith("NFO:OPT:NIFTY:"):
            continue
        raw_tick = float(row.get("tick_size") or 0.05)
        norm_tick = round(raw_tick / 100.0, 4) if raw_tick >= 1.0 else round(max(0.01, raw_tick), 4)
        lot_size = int(row.get("lot_size") or 65)
        freeze_qty = int(row.get("freeze_quantity") or 0)
        inferred = _infer_option_instrument(cid) or {}
        out[cid] = {
            "canonical_id": cid,
            "exchange": str(row.get("exchange") or inferred.get("exchange", "NFO")).upper(),
            "segment": "INDEX_OPTION",
            "symbol": str(row.get("symbol") or inferred.get("symbol", cid)),
            "tick_size": norm_tick,
            "lot_size": lot_size if lot_size > 0 else int(inferred.get("lot_size", 65)),
            "freeze_quantity": freeze_qty if freeze_qty > 0 else int(inferred.get("freeze_quantity", 1755)),
            "underlying": str(row.get("underlying") or inferred.get("underlying", "NIFTY")).upper(),
            "expiry": str(row.get("expiry") or inferred.get("expiry", "")),
            "strike": float(row.get("strike") if row.get("strike") is not None else inferred.get("strike", 0.0)),
            "right": str(row.get("right") or inferred.get("right", "CE")).upper(),
            "is_weekly": bool(row.get("is_weekly", True)),
        }
    return out


@dataclass(frozen=True)
class PreparedFnoDay:
    """Single-parse archived NIFTY F&O session shared across parallel strategy replays."""

    session_date: str
    instruments: List[Dict[str, Any]]
    envelopes: List[Dict[str, Any]]
    events_total: int
    quote_coverage: Dict[str, Any]


def prepare_archived_fno_day(archive_day_dir: Path) -> PreparedFnoDay:
    """Parse an archived NIFTY option day ONCE into deterministic Rust journal envelopes."""
    session_date = archive_day_dir.name.replace("date=", "")
    y, m, d = (int(x) for x in session_date.split("-"))
    start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
    end_ns = ist_datetime_to_ns(datetime(y, m, d, 23, 59, 59, tzinfo=IST)) + NS_PER_SEC
    row_parse_errors = (json.JSONDecodeError, KeyError, ValueError, TypeError, OverflowError, AttributeError)

    raw_events: List[tuple[int, int, str, Dict[str, Any]]] = []
    recorded_meta = _load_recorded_option_metadata(archive_day_dir)
    instruments_by_id: Dict[str, Dict[str, Any]] = {}
    seen_ticks: set[tuple[Any, ...]] = set()
    option_ticks_loaded = 0
    executable_option_ticks = 0
    spot_ticks_loaded = 0
    chain_snapshots_loaded = 0

    native_tick_paths = [p for p in sorted(archive_day_dir.glob("ws_ticks-*.jsonl*")) if _is_finalized_jsonl(p)]
    legacy_tick_paths = [
        p for p in sorted(archive_day_dir.glob("*option_ticks*.jsonl*"))
        if _is_finalized_jsonl(p) and p not in native_tick_paths
    ]
    for path in native_tick_paths + legacy_tick_paths:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict) or row.get("event_type") != "TickEvent":
                        continue
                    p = row.get("payload")
                    if not isinstance(p, dict):
                        continue
                    iid = str(p.get("instrument_id", ""))
                    is_spot_idx = iid == "NSE:IDX:NIFTY50"
                    is_vix_idx = iid == "NSE:IDX:INDIAVIX"
                    is_nifty_opt = iid.startswith("NFO:OPT:NIFTY:")
                    if not (is_nifty_opt or is_spot_idx or is_vix_idx):
                        continue
                    ts = _safe_int_field(p["ts_event_ns"])
                    if ts < start_ns or ts >= end_ns:
                        continue
                    ltp_f = _safe_fixed_price_inr(p.get("ltp"), allow_zero=False)
                    bid_f = _safe_fixed_price_inr(p.get("bid"), allow_zero=True, default=0.0)
                    ask_f = _safe_fixed_price_inr(p.get("ask"), allow_zero=True, default=0.0)
                    if ltp_f is None or bid_f is None or ask_f is None:
                        continue
                    bid_q = _safe_int_field(p.get("bid_qty"), 0)
                    ask_q = _safe_int_field(p.get("ask_qty"), 0)
                    vol_i = _safe_int_field(p.get("volume"), 0)
                    oi_i = _safe_int_field(p.get("oi"), 0)
                except row_parse_errors:
                    continue
                dedupe_key = (ts, iid, ltp_f, bid_f, ask_f, bid_q, ask_q, vol_i, oi_i)
                if dedupe_key in seen_ticks:
                    continue
                seen_ticks.add(dedupe_key)
                if is_nifty_opt:
                    if iid not in instruments_by_id:
                        meta = recorded_meta.get(iid) or _infer_option_instrument(iid)
                        if meta:
                            instruments_by_id[iid] = meta
                    option_ticks_loaded += 1
                    if bid_f > 0.0 and ask_f > 0.0 and bid_f < ask_f and bid_q > 0 and ask_q > 0:
                        executable_option_ticks += 1
                elif is_spot_idx:
                    spot_ticks_loaded += 1
                raw_events.append((ts, 0, iid, {"kind": "tick", "payload": p}))

    chain_paths = [
        p
        for p in sorted(archive_day_dir.glob("*option_chain*.jsonl*"))
        if _is_finalized_jsonl(p) and not p.name.startswith("sensex_option_chain")
    ]
    for path in chain_paths:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict) or row.get("event_type") != "OptionChainSnapshotEvent":
                        continue
                    p = row.get("payload")
                    if not isinstance(p, dict):
                        continue
                    if str(p.get("underlying", "NIFTY")).strip().upper() != "NIFTY":
                        continue
                    ts = _safe_int_field(p["ts_event_ns"])
                    if ts < start_ns or ts >= end_ns:
                        continue
                    spot_val = _safe_fixed_price_inr(p.get("spot_price"), allow_zero=False)
                    if spot_val is None:
                        continue
                    strikes_raw = p.get("strikes") or []
                    if not isinstance(strikes_raw, list):
                        continue
                    strikes_parsed = []
                    for s in strikes_raw:
                        if not isinstance(s, dict):
                            continue
                        st_f = _safe_fixed_price_inr(s.get("strike"), allow_zero=False)
                        c_ltp = _safe_fixed_price_inr(s.get("call_ltp"), allow_zero=True, default=0.0)
                        p_ltp = _safe_fixed_price_inr(s.get("put_ltp"), allow_zero=True, default=0.0)
                        if st_f is None or c_ltp is None or p_ltp is None:
                            continue
                        strikes_parsed.append(
                            {
                                "strike": _fixed_price_scaled(st_f),
                                "call_id": s.get("call_id"),
                                "put_id": s.get("put_id"),
                                "call_ltp": _fixed_price_scaled(c_ltp),
                                "put_ltp": _fixed_price_scaled(p_ltp),
                                "call_iv": _safe_finite_float(s.get("call_iv"), 0.0),
                                "put_iv": _safe_finite_float(s.get("put_iv"), 0.0),
                                "call_delta": _safe_finite_float(s.get("call_delta"), 0.0),
                                "put_delta": _safe_finite_float(s.get("put_delta"), 0.0),
                            }
                        )
                except row_parse_errors:
                    continue
                for s in strikes_raw:
                    if not isinstance(s, dict):
                        continue
                    for k in ("call_id", "put_id"):
                        oid = s.get(k)
                        if isinstance(oid, str) and oid.startswith("NFO:OPT:NIFTY:") and oid not in instruments_by_id:
                            meta = recorded_meta.get(oid) or _infer_option_instrument(oid)
                            if meta:
                                instruments_by_id[oid] = meta
                chain_snapshots_loaded += 1
                raw_events.append(
                    (
                        ts,
                        1,
                        str(p.get("expiry", "")),
                        {
                            "kind": "option_chain",
                            "payload": {
                                "underlying": str(p.get("underlying", "NIFTY")),
                                "expiry": str(p.get("expiry", "")),
                                "spot_price": _fixed_price_scaled(spot_val),
                                "strikes": strikes_parsed,
                            },
                        },
                    )
                )

    if not instruments_by_id:
        raise ValueError(f"No NFO:OPT:NIFTY instruments or snapshots found in {archive_day_dir}")

    # Schedule independent 15:10 and 15:12 IST timers merged chronologically into replay
    # so feed gaps across cutoff boundaries never postpone risk actions.
    t_1510 = ist_datetime_to_ns(datetime(y, m, d, 15, 10, 0, tzinfo=IST))
    t_1512 = ist_datetime_to_ns(datetime(y, m, d, 15, 12, 0, tzinfo=IST))
    raw_events.append((t_1510, -1, "TIMER_1510", {"kind": "timer", "tag": "1510"}))
    raw_events.append((t_1512, -1, "TIMER_1512", {"kind": "timer", "tag": "1512"}))

    raw_events.sort(key=lambda x: (x[0], x[1], x[2]))

    envelopes: List[Dict[str, Any]] = []
    seq = 0
    last_ts = start_ns
    for ts, _, _, item in raw_events:
        seq += 1
        last_ts = max(last_ts, ts)
        if item["kind"] == "timer":
            envelopes.append(
                {
                    "input_id": f"timer-{item['tag']}-{seq:06d}",
                    "observed_ns": ts,
                    "input": {"kind": "timer"},
                }
            )
            continue
        p = item["payload"]
        if item["kind"] == "tick":
            envelopes.append(
                {
                    "input_id": f"opt-tick-{seq:06d}",
                    "observed_ns": ts,
                    "input": {
                        "kind": "tick",
                        "data": {
                            "ts_event_ns": ts,
                            "instrument_id": p["instrument_id"],
                            "ltp": _fixed_price_scaled(float(p["ltp"])),
                            "bid": _fixed_price_scaled(float(p.get("bid") or 0.0)),
                            "ask": _fixed_price_scaled(float(p.get("ask") or 0.0)),
                            "bid_qty": _safe_int_field(p.get("bid_qty"), 0),
                            "ask_qty": _safe_int_field(p.get("ask_qty"), 0),
                            "volume": _safe_int_field(p.get("volume"), 0),
                            "oi": _safe_int_field(p.get("oi"), 0),
                            "iv": _safe_optional_finite_float(p.get("iv")),
                            "delta": _safe_optional_finite_float(p.get("delta")),
                        },
                    },
                }
            )
        else:
            envelopes.append(
                {
                    "input_id": f"opt-chain-{seq:06d}",
                    "observed_ns": ts,
                    "input": {
                        "kind": "option_chain",
                        "data": {
                            "ts_event_ns": ts,
                            "underlying": p["underlying"],
                            "expiry": p["expiry"],
                            "spot_price": p["spot_price"],
                            "strikes": p["strikes"],
                        },
                    },
                }
            )

    t_stop = max(last_ts, t_1512) + NS_PER_SEC
    seq += 1
    envelopes.append({"input_id": f"stop-{seq:06d}", "observed_ns": t_stop, "input": {"kind": "stop"}})

    quote_coverage = {
        "native_tick_shards": len(native_tick_paths),
        "legacy_tick_shards": len(legacy_tick_paths),
        "option_ticks_loaded": option_ticks_loaded,
        "executable_option_ticks": executable_option_ticks,
        "spot_ticks_loaded": spot_ticks_loaded,
        "missing_spot_ticks": spot_ticks_loaded == 0,
        "chain_snapshots_loaded": chain_snapshots_loaded,
        "used_recorded_instruments_meta": bool(recorded_meta),
    }

    return PreparedFnoDay(
        session_date=session_date,
        instruments=[instruments_by_id[k] for k in sorted(instruments_by_id.keys())],
        envelopes=envelopes,
        events_total=len(envelopes),
        quote_coverage=quote_coverage,
    )


def _reduce_merge_chunks(chunk_paths: List[Path], tmp_dir: Path, max_fanin: int = 64) -> List[Path]:
    """Bound open file handles during k-way merge by reducing chunks in waves of <= max_fanin."""
    current = list(chunk_paths)
    round_idx = 0
    while len(current) > max_fanin:
        next_round: List[Path] = []
        for group_idx in range(0, len(current), max_fanin):
            group = current[group_idx : group_idx + max_fanin]
            if len(group) == 1:
                next_round.append(group[0])
                continue
            merged_path = tmp_dir / f"merge-r{round_idx:02d}-g{group_idx:04d}.tsv"
            handles = [p.open("r", encoding="utf-8") for p in group]
            try:
                with merged_path.open("w", encoding="utf-8") as out_fh:
                    for rec in heapq.merge(*handles):
                        out_fh.write(rec)
            finally:
                for h in handles:
                    h.close()
            for p in group:
                p.unlink(missing_ok=True)
            next_round.append(merged_path)
        current = next_round
        round_idx += 1
    return current


def prepare_archived_fno_day_streaming(
    archive_day_dir: Path,
    out_root: Path,
    *,
    simulate_mid_session_restart: bool = True,
    chunk_size: int = 150_000,
    max_merge_fanin: int = 64,
) -> Tuple[PreparedFnoDay, Tuple[Path, ...]]:
    """Low-RAM (<80 MB) external-merge-sort equivalent of `prepare_archived_fno_day`.

    Produces bit-identical Rust journal JSONL envelopes directly on disk without holding
    1.68M Python dicts + 1.68M dedupe tuples in RAM (safe even on 1 GB e2-micro VMs).
    """
    session_date = archive_day_dir.name.replace("date=", "")
    y, m, d = (int(x) for x in session_date.split("-"))
    start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
    end_ns = ist_datetime_to_ns(datetime(y, m, d, 23, 59, 59, tzinfo=IST)) + NS_PER_SEC
    row_parse_errors = (json.JSONDecodeError, KeyError, ValueError, TypeError, OverflowError, AttributeError)

    recorded_meta = _load_recorded_option_metadata(archive_day_dir)
    instruments_by_id: Dict[str, Dict[str, Any]] = {}
    native_tick_paths = [p for p in sorted(archive_day_dir.glob("ws_ticks-*.jsonl*")) if _is_finalized_jsonl(p)]
    legacy_tick_paths = [
        p for p in sorted(archive_day_dir.glob("*option_ticks*.jsonl*"))
        if _is_finalized_jsonl(p) and p not in native_tick_paths
    ]
    chain_paths = [
        p
        for p in sorted(archive_day_dir.glob("*option_chain*.jsonl*"))
        if _is_finalized_jsonl(p) and not p.name.startswith("sensex_option_chain")
    ]

    out_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"fno-sort-{session_date}-", dir=str(out_root)) as td:
        tmp_dir = Path(td)
        chunk_paths: List[Path] = []
        buf: List[str] = []
        orig_idx = 0

        def _flush_chunk() -> None:
            if not buf:
                return
            buf.sort()
            cp = tmp_dir / f"chunk-{len(chunk_paths):04d}.tsv"
            cp.write_text("".join(buf), encoding="utf-8")
            chunk_paths.append(cp)
            buf.clear()

        for path in native_tick_paths + legacy_tick_paths:
            opener = gzip.open if path.suffix == ".gz" else open
            with opener(path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                        if not isinstance(row, dict) or row.get("event_type") != "TickEvent":
                            continue
                        p = row.get("payload")
                        if not isinstance(p, dict):
                            continue
                        iid = str(p.get("instrument_id", ""))
                        is_spot_idx = iid == "NSE:IDX:NIFTY50"
                        is_vix_idx = iid == "NSE:IDX:INDIAVIX"
                        is_nifty_opt = iid.startswith("NFO:OPT:NIFTY:")
                        if not (is_nifty_opt or is_spot_idx or is_vix_idx):
                            continue
                        ts = _safe_int_field(p["ts_event_ns"])
                        if ts < start_ns or ts >= end_ns:
                            continue
                        ltp_f = _safe_fixed_price_inr(p.get("ltp"), allow_zero=False)
                        bid_f = _safe_fixed_price_inr(p.get("bid"), allow_zero=True, default=0.0)
                        ask_f = _safe_fixed_price_inr(p.get("ask"), allow_zero=True, default=0.0)
                        if ltp_f is None or bid_f is None or ask_f is None:
                            continue
                        bid_q = _safe_int_field(p.get("bid_qty"), 0)
                        ask_q = _safe_int_field(p.get("ask_qty"), 0)
                        vol_i = _safe_int_field(p.get("volume"), 0)
                        oi_i = _safe_int_field(p.get("oi"), 0)
                    except row_parse_errors:
                        continue
                    if is_nifty_opt and iid not in instruments_by_id:
                        meta = recorded_meta.get(iid) or _infer_option_instrument(iid)
                        if meta:
                            instruments_by_id[iid] = meta
                    # Normalize -0.0 -> 0.0 so string dedupe matches Python numeric tuple equality (0.0 == -0.0).
                    ltp_norm = ltp_f + 0.0
                    bid_norm = bid_f + 0.0
                    ask_norm = ask_f + 0.0
                    dedupe_str = f"{ltp_norm!r}|{bid_norm!r}|{ask_norm!r}|{bid_q}|{ask_q}|{vol_i}|{oi_i}"
                    is_exec = (
                        1
                        if (is_nifty_opt and bid_f > 0.0 and ask_f > 0.0 and bid_f < ask_f and bid_q > 0 and ask_q > 0)
                        else 0
                    )
                    data_json = json.dumps(
                        {
                            "ts_event_ns": ts,
                            "instrument_id": iid,
                            "ltp": _fixed_price_scaled(ltp_f),
                            "bid": _fixed_price_scaled(bid_f),
                            "ask": _fixed_price_scaled(ask_f),
                            "bid_qty": bid_q,
                            "ask_qty": ask_q,
                            "volume": vol_i,
                            "oi": oi_i,
                            "iv": _safe_optional_finite_float(p.get("iv")),
                            "delta": _safe_optional_finite_float(p.get("delta")),
                        },
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    orig_idx += 1
                    flag = "O" if is_nifty_opt else ("S" if is_spot_idx else "V")
                    buf.append(f"{ts:020d}\t1\t{iid}\t{orig_idx:010d}\t{flag}{is_exec}\t{dedupe_str}\t{data_json}\n")
                    if len(buf) >= chunk_size:
                        _flush_chunk()

        chain_snapshots_loaded = 0
        for path in chain_paths:
            opener = gzip.open if path.suffix == ".gz" else open
            with opener(path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                        if not isinstance(row, dict) or row.get("event_type") != "OptionChainSnapshotEvent":
                            continue
                        p = row.get("payload")
                        if not isinstance(p, dict):
                            continue
                        if str(p.get("underlying", "NIFTY")).strip().upper() != "NIFTY":
                            continue
                        ts = _safe_int_field(p["ts_event_ns"])
                        if ts < start_ns or ts >= end_ns:
                            continue
                        spot_val = _safe_fixed_price_inr(p.get("spot_price"), allow_zero=False)
                        if spot_val is None:
                            continue
                        strikes_raw = p.get("strikes") or []
                        if not isinstance(strikes_raw, list):
                            continue
                        strikes_out = []
                        for s in strikes_raw:
                            if not isinstance(s, dict):
                                continue
                            st_f = _safe_fixed_price_inr(s.get("strike"), allow_zero=False)
                            c_ltp = _safe_fixed_price_inr(s.get("call_ltp"), allow_zero=True, default=0.0)
                            p_ltp = _safe_fixed_price_inr(s.get("put_ltp"), allow_zero=True, default=0.0)
                            if st_f is None or c_ltp is None or p_ltp is None:
                                continue
                            strikes_out.append(
                                {
                                    "strike": _fixed_price_scaled(st_f),
                                    "call_id": s.get("call_id"),
                                    "put_id": s.get("put_id"),
                                    "call_ltp": _fixed_price_scaled(c_ltp),
                                    "put_ltp": _fixed_price_scaled(p_ltp),
                                    "call_iv": _safe_finite_float(s.get("call_iv"), 0.0),
                                    "put_iv": _safe_finite_float(s.get("put_iv"), 0.0),
                                    "call_delta": _safe_finite_float(s.get("call_delta"), 0.0),
                                    "put_delta": _safe_finite_float(s.get("put_delta"), 0.0),
                                }
                            )
                    except row_parse_errors:
                        continue
                    for s in strikes_raw:
                        if not isinstance(s, dict):
                            continue
                        for k in ("call_id", "put_id"):
                            oid = s.get(k)
                            if isinstance(oid, str) and oid.startswith("NFO:OPT:NIFTY:") and oid not in instruments_by_id:
                                meta = recorded_meta.get(oid) or _infer_option_instrument(oid)
                                if meta:
                                    instruments_by_id[oid] = meta
                    chain_snapshots_loaded += 1
                    exp_s = str(p.get("expiry", ""))
                    data_json = json.dumps(
                        {
                            "kind": "option_chain",
                            "data": {
                                "ts_event_ns": ts,
                                "underlying": str(p.get("underlying", "NIFTY")),
                                "expiry": exp_s,
                                "spot_price": _fixed_price_scaled(spot_val),
                                "strikes": strikes_out,
                            },
                        },
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    orig_idx += 1
                    buf.append(f"{ts:020d}\t2\t{exp_s}\t{orig_idx:010d}\tC0\t\t{data_json}\n")
                    if len(buf) >= chunk_size:
                        _flush_chunk()

        if not instruments_by_id:
            raise ValueError(f"No NFO:OPT:NIFTY instruments or snapshots found in {archive_day_dir}")

        t_1510 = ist_datetime_to_ns(datetime(y, m, d, 15, 10, 0, tzinfo=IST))
        t_1512 = ist_datetime_to_ns(datetime(y, m, d, 15, 12, 0, tzinfo=IST))
        orig_idx += 1
        buf.append(f'{t_1510:020d}\t0\tTIMER_1510\t{orig_idx:010d}\tT0\t1510\t{{"kind":"timer"}}\n')
        orig_idx += 1
        buf.append(f'{t_1512:020d}\t0\tTIMER_1512\t{orig_idx:010d}\tT0\t1512\t{{"kind":"timer"}}\n')
        _flush_chunk()

        merge_inputs = _reduce_merge_chunks(chunk_paths, tmp_dir, max_fanin=max(2, int(max_merge_fanin)))

        # Pass 2: bounded k-way merge -> stream envelopes JSONL with exact adjacent dedupe.
        all_path = tmp_dir / "all.inputs.jsonl"
        option_ticks_loaded = 0
        executable_option_ticks = 0
        spot_ticks_loaded = 0
        seq = 0
        last_ts = start_ns
        prev_group: Optional[Tuple[int, str]] = None
        seen_in_group: set[str] = set()

        handles = [cp.open("r", encoding="utf-8") for cp in merge_inputs]
        try:
            with all_path.open("w", encoding="utf-8") as out_fh:
                for rec in heapq.merge(*handles):
                    ts_s, prio_s, sort_id, _idx_s, flags, dedupe_s, input_json = rec.rstrip("\n").split("\t", 6)
                    ts = int(ts_s)
                    if prio_s == "1":
                        grp = (ts, sort_id)
                        if grp != prev_group:
                            prev_group = grp
                            seen_in_group.clear()
                        if dedupe_s in seen_in_group:
                            continue
                        seen_in_group.add(dedupe_s)
                        tick_input_json = f'{{"kind":"tick","data":{input_json}}}'
                        if flags[0] == "O":
                            option_ticks_loaded += 1
                            if flags[1] == "1":
                                executable_option_ticks += 1
                        elif flags[0] == "S":
                            spot_ticks_loaded += 1
                        seq += 1
                        last_ts = max(last_ts, ts)
                        out_fh.write(
                            f'{{"input_id":"opt-tick-{seq:06d}","observed_ns":{ts},"input":{tick_input_json}}}\n'
                        )
                    elif prio_s == "0":
                        seq += 1
                        last_ts = max(last_ts, ts)
                        out_fh.write(
                            f'{{"input_id":"timer-{dedupe_s}-{seq:06d}","observed_ns":{ts},"input":{input_json}}}\n'
                        )
                    else:
                        seq += 1
                        last_ts = max(last_ts, ts)
                        out_fh.write(
                            f'{{"input_id":"opt-chain-{seq:06d}","observed_ns":{ts},"input":{input_json}}}\n'
                        )
                t_stop = max(last_ts, t_1512) + NS_PER_SEC
                seq += 1
                out_fh.write(
                    f'{{"input_id":"stop-{seq:06d}","observed_ns":{t_stop},"input":{{"kind":"stop"}}}}\n'
                )
        finally:
            for h in handles:
                h.close()

        events_total = seq
        created_outputs: List[Path] = []
        try:
            if simulate_mid_session_restart and events_total >= 4:
                mid = events_total // 2
                staged_p1 = tmp_dir / "shared-part1.inputs.jsonl"
                staged_p2 = tmp_dir / "shared-part2.inputs.jsonl"
                with all_path.open("r", encoding="utf-8") as src, staged_p1.open("w", encoding="utf-8") as f1, staged_p2.open(
                    "w", encoding="utf-8"
                ) as f2:
                    for line_idx, line in enumerate(src):
                        if line_idx < mid:
                            f1.write(line)
                        if line_idx >= mid - 1:
                            f2.write(line)
                p1_path = out_root / f"journal-fno-{session_date}.shared-part1.inputs.jsonl"
                p2_path = out_root / f"journal-fno-{session_date}.shared-part2.inputs.jsonl"
                os.replace(staged_p1, p1_path)
                created_outputs.append(p1_path)
                os.replace(staged_p2, p2_path)
                created_outputs.append(p2_path)
                shared_paths: Tuple[Path, ...] = (p1_path, p2_path)
            else:
                full_path = out_root / f"journal-fno-{session_date}.shared.inputs.jsonl"
                os.replace(all_path, full_path)
                created_outputs.append(full_path)
                shared_paths = (full_path,)
        except BaseException:
            for p in created_outputs:
                p.unlink(missing_ok=True)
            raise

    quote_coverage = {
        "native_tick_shards": len(native_tick_paths),
        "legacy_tick_shards": len(legacy_tick_paths),
        "option_ticks_loaded": option_ticks_loaded,
        "executable_option_ticks": executable_option_ticks,
        "spot_ticks_loaded": spot_ticks_loaded,
        "missing_spot_ticks": spot_ticks_loaded == 0,
        "chain_snapshots_loaded": chain_snapshots_loaded,
        "used_recorded_instruments_meta": bool(recorded_meta),
    }
    prepared_light = PreparedFnoDay(
        session_date=session_date,
        instruments=[instruments_by_id[k] for k in sorted(instruments_by_id.keys())],
        envelopes=[],
        events_total=events_total,
        quote_coverage=quote_coverage,
    )
    return prepared_light, shared_paths


def replay_archived_fno_day_through_journal(
    engine_path: Path,
    policy_path: Path,
    archive_day_dir: Path,
    work_dir: Path,
    vrp_config: Optional[Dict[str, Any]] = None,
    purpose: str = "forward_research",
    simulate_mid_session_restart: bool = False,
    session_id_prefix: str = "fno-vrp",
    *,
    prepared_day: Optional[PreparedFnoDay] = None,
    shared_inputs_paths: Optional[Tuple[Path, ...]] = None,
    offline_batch_size: int = 1,
) -> Dict[str, Any]:
    """Replay an archived NIFTY option day (native `ws_ticks-*` + legacy `nifty_option_ticks` +
    `nifty_option_chain`) through the durable Rust SQLite WAL `PaperSession` with
    `NiftyVrpIronCondorStrategy`.
    """
    prepared = prepared_day if prepared_day is not None else prepare_archived_fno_day(archive_day_dir)
    session_date = prepared.session_date

    cfg = vrp_config if vrp_config is not None else default_vrp_condor_config(engine_path=engine_path)
    strategy_spec = {"kind": "nifty_vrp_iron_condor", "config": cfg}
    spec = build_session_spec(
        session_id=f"{session_id_prefix}-{session_date}",
        session_date=session_date,
        engine_path=engine_path,
        model_spec=strategy_spec,
        policy_path=policy_path,
        instruments=prepared.instruments,
        market_mode="tick_quotes",
        purpose=purpose,
        strategy=strategy_spec,
    )

    work_dir.mkdir(parents=True, exist_ok=True)
    spec_path = work_dir / f"spec-fno-{session_date}.json"
    spec_path.write_text(json.dumps(spec, indent=2, sort_keys=True), encoding="utf-8")
    db_path = work_dir / f"journal-fno-{session_date}.sqlite"

    if int(offline_batch_size) < 1:
        raise ValueError(f"offline_batch_size must be >= 1 (got {offline_batch_size})")

    t_replay0 = time.monotonic()
    if simulate_mid_session_restart and prepared.events_total >= 4:
        if shared_inputs_paths is not None and len(shared_inputs_paths) == 2:
            p1_path, p2_path = shared_inputs_paths
            part1 = run_durable_bar_session(
                engine_path,
                db_path,
                spec_path,
                inputs_path=p1_path,
                offline_batch_size=offline_batch_size,
                verify=False,
            )
            part2 = run_durable_bar_session(
                engine_path,
                db_path,
                spec_path,
                inputs_path=p2_path,
                offline_batch_size=offline_batch_size,
                verify=True,
            )
        else:
            mid = len(prepared.envelopes) // 2
            part1 = run_durable_bar_session(
                engine_path,
                db_path,
                spec_path,
                prepared.envelopes[:mid],
                offline_batch_size=offline_batch_size,
                verify=False,
            )
            part2 = run_durable_bar_session(
                engine_path,
                db_path,
                spec_path,
                prepared.envelopes[mid - 1 :],
                offline_batch_size=offline_batch_size,
                verify=True,
            )
        verified_latest = part2["verified_latest"]
        if not isinstance(verified_latest, dict):
            raise RuntimeError(f"Missing verified receipt for {session_id_prefix}-{session_date}")
        verified_seq = int(verified_latest.get("seq", -1))
        if verified_seq != prepared.events_total:
            raise RuntimeError(
                f"Verified journal seq mismatch for {session_id_prefix}-{session_date}: "
                f"expected {prepared.events_total}, verified {verified_seq}"
            )
        if not bool(verified_latest.get("closed")):
            raise RuntimeError(
                f"Verified journal is not closed for {session_id_prefix}-{session_date}"
            )
        if int(part2["duplicates"]) != 1:
            raise RuntimeError(
                f"Expected exactly 1 crash-restart idempotent duplicate for {session_id_prefix}-{session_date}, "
                f"got {part2['duplicates']}"
            )
        unique_submitted = int(part1["submitted_count"]) + int(part2["submitted_count"]) - int(part2["duplicates"])
        if unique_submitted != prepared.events_total:
            raise RuntimeError(
                f"Submitted event count mismatch for {session_id_prefix}-{session_date}: "
                f"unique_submitted={unique_submitted} != expected={prepared.events_total}"
            )
        return {
            "session_date": session_date,
            "mode": "fno_vrp_iron_condor_crash_restart_verified",
            "instruments_registered": len(prepared.instruments),
            "events_total": prepared.events_total,
            "verified_seq": verified_seq,
            "quote_coverage": prepared.quote_coverage,
            "phase1_submitted": part1["submitted_count"],
            "phase2_submitted": part2["submitted_count"],
            "phase2_idempotent_duplicates": part2["duplicates"],
            "verified_latest": verified_latest,
            "timings_sec": {
                "part1_submit_sec": part1.get("submit_sec", 0.0),
                "part2_submit_sec": part2.get("submit_sec", 0.0),
                "verify_sec": part2.get("verify_sec", 0.0),
                "total_sec": round(time.monotonic() - t_replay0, 3),
            },
        }

    if shared_inputs_paths is not None and len(shared_inputs_paths) == 1:
        res = run_durable_bar_session(
            engine_path,
            db_path,
            spec_path,
            inputs_path=shared_inputs_paths[0],
            offline_batch_size=offline_batch_size,
            verify=True,
        )
    else:
        res = run_durable_bar_session(
            engine_path,
            db_path,
            spec_path,
            prepared.envelopes,
            offline_batch_size=offline_batch_size,
            verify=True,
        )
    verified_latest = res["verified_latest"]
    if not isinstance(verified_latest, dict):
        raise RuntimeError(f"Missing verified receipt for {session_id_prefix}-{session_date}")
    verified_seq = int(verified_latest.get("seq", -1))
    if verified_seq != prepared.events_total:
        raise RuntimeError(
            f"Verified journal seq mismatch for {session_id_prefix}-{session_date}: "
            f"expected {prepared.events_total}, verified {verified_seq}"
        )
    if not bool(verified_latest.get("closed")):
        raise RuntimeError(f"Verified journal is not closed for {session_id_prefix}-{session_date}")
    res["session_date"] = session_date
    res["instruments_registered"] = len(prepared.instruments)
    res["events_total"] = prepared.events_total
    res["verified_seq"] = verified_seq
    res["quote_coverage"] = prepared.quote_coverage
    res["timings_sec"] = {
        "submit_sec": res.get("submit_sec", 0.0),
        "verify_sec": res.get("verify_sec", 0.0),
        "total_sec": round(time.monotonic() - t_replay0, 3),
    }
    return res


def main() -> None:
    p = argparse.ArgumentParser(description="Replay an archived NSE day through the durable Rust PaperSession journal.")
    p.add_argument("--archive-day", type=Path, required=True)
    p.add_argument("--work-dir", type=Path, required=True)
    p.add_argument("--mode", choices=["equity", "fno"], default="fno")
    p.add_argument("--crash-restart", action="store_true")
    p.add_argument("--engine", type=Path, default=Path("rust/target/release/daytrader-cli"))
    p.add_argument("--policy", type=Path, default=Path("config/policy.json"))
    p.add_argument(
        "--daily-db",
        type=Path,
        default=Path("/path/to/ai-portfolio/data/derived/eq_daily.sqlite"),
    )
    args = p.parse_args()
    if args.mode == "fno":
        out = replay_archived_fno_day_through_journal(
            args.engine,
            args.policy,
            args.archive_day,
            args.work_dir,
            simulate_mid_session_restart=args.crash_restart,
        )
    else:
        out = replay_archived_day_through_journal(
            args.engine, args.policy, args.archive_day, args.daily_db, args.work_dir
        )
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
