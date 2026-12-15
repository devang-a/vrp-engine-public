"""Real-time paper-only live execution daemon, multi-day NRML WAL persistence, and read-only Kotak shadow check.

Hard safety invariants:
1. Strictly `paper_only` (`live_execution_enabled = false` in `config/policy.json`).
   Never submits live broker orders or mutates broker state.
2. Zero duplicate Upstox WebSocket connections: tails finalized `ws_ticks-*.jsonl*` and
   `*option_chain*.jsonl*` shards produced by `daytrader-feed` + `feed_daemon.py`.
3. Every trading decision, risk check, OMS transition, fill, and cost calculation executes
   inside the canonical Rust `TradingKernel` via `daytrader-cli live-paper-stream` with
   FULL-synchronous SQLite WAL durability (`journal.rs`).
4. Respects `data/runtime/emergency-halt.json` fail-closed.
5. Kotak shadow checks use strictly read-only `KotakNeoClient` endpoints (`login`,
   `load_nifty_option_symbols`, `fetch_limits`, `fetch_positions`) and never echo secrets.
"""
from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import math
import os
import signal
import subprocess
import tempfile
import time
import zlib
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns, ns_to_ist_dt
from daytrader.data.config import load_policy
from daytrader.domain.instruments import InstrumentRegistry
from daytrader.engine_cli import (
    calc_indicative_margin_batch,
    resolve_engine_cli,
)
from daytrader.execution.kotak_neo import (
    KotakAPIError,
    KotakAuthError,
    KotakNeoClient,
    KotakSafetyError,
    KotakTransportError,
    normalize_kotak_positions,
)
from daytrader.research.forward_paper import (
    _fixed_price_scaled,
    _infer_option_instrument,
    _is_finalized_jsonl,
    _is_valid_iso_date,
    _load_recorded_option_metadata,
    _rust_instrument_dict,
    _safe_finite_float,
    _safe_fixed_price_inr,
    _safe_int_field,
    _safe_optional_finite_float,
    load_causal_india_vix_prior,
    load_causal_nifty_priors,
    sha256_bytes,
    sha256_file,
    vrp_v2_condor_config,
)
from daytrader.research.pre_market_regime import evaluate_pre_market_regime
from daytrader.ops.alerts import emit_alert, emit_alert_async, friendly_strategy_name, load_alert_config

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_POLICY_PATH = REPO_ROOT / "config" / "policy.json"
DEFAULT_ARCHIVE_ROOT = REPO_ROOT / "data" / "archive"
DEFAULT_RUNTIME_ROOT = REPO_ROOT / "data" / "runtime"
DEFAULT_WAL_ROOT = REPO_ROOT / "data" / "wal" / "live-paper"
DEFAULT_RESEARCH_ROOT = REPO_ROOT / "data" / "research"
LIVE_PAPER_STATUS_FILENAME = "live-paper-status.json"
ACTIVE_CARRY_FILENAME = "active-nrml-carry.json"


class LivePaperError(RuntimeError):
    """Raised when live paper safety, provenance, or Rust stream invariants fail."""


def _atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _emergency_halt_reason(runtime_root: Path) -> Optional[str]:
    """Fail-closed emergency halt check matching `feed_daemon.py` and `cockpit/service.py`."""
    halt_path = runtime_root / "emergency-halt.json"
    if not halt_path.exists():
        return None
    try:
        raw = json.loads(halt_path.read_text(encoding="utf-8"))
    except Exception:
        return "emergency_halt_unreadable"
    if not isinstance(raw, dict):
        return "emergency_halt_malformed"
    if raw.get("halted") is False:
        return None
    reason = str(raw.get("reason") or "emergency_halt_active").strip()
    return reason or "emergency_halt_active"


def _validate_paper_only_policy(policy: Dict[str, Any]) -> None:
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled") is not False:
        raise LivePaperError("Live paper daemon requires mode='paper_only' and live_execution_enabled=false")
    fno_book = (policy.get("books") or {}).get("index_fno")
    if not isinstance(fno_book, dict) or fno_book.get("require_defined_risk_hedges_for_shorts") is not True:
        raise LivePaperError("Live paper daemon requires index_fno.require_defined_risk_hedges_for_shorts=true")


def compute_v5_target_legs(
    spot_price: float,
    expiry: str,
    *,
    short_offset_pct: float = 0.8,
    wing_width_points: float = 250.0,
) -> Dict[str, Any]:
    """Compute canonical 4-leg baseline NIFTY Iron Condor strikes & IDs."""
    for label, val in (
        ("spot_price", spot_price),
        ("short_offset_pct", short_offset_pct),
        ("wing_width_points", wing_width_points),
    ):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)) or float(val) <= 0.0:
            raise ValueError(f"Invalid {label}: {val!r}")
    if not _is_valid_iso_date(expiry):
        raise ValueError(f"Invalid ISO expiry date: {expiry!r}")
    atm = int(round(float(spot_price) / 50.0) * 50)
    short_off = max(50, int(round((float(spot_price) * float(short_offset_pct) / 100.0) / 50.0) * 50))
    wing = max(50, int(round(float(wing_width_points) / 50.0) * 50))
    short_ce_k = atm + short_off
    long_ce_k = short_ce_k + wing
    short_pe_k = atm - short_off
    long_pe_k = short_pe_k - wing
    if long_pe_k <= 0:
        raise ValueError(f"Computed non-positive long_pe strike: {long_pe_k}")
    return {
        "atm_strike": atm,
        "short_offset_points": short_off,
        "wing_width_points": wing,
        "expiry": expiry,
        "legs": [
            {"role": "long_pe", "side": "BUY", "strike": long_pe_k, "right": "PE", "canonical_id": f"NFO:OPT:NIFTY:{expiry}:{long_pe_k}:PE"},
            {"role": "long_ce", "side": "BUY", "strike": long_ce_k, "right": "CE", "canonical_id": f"NFO:OPT:NIFTY:{expiry}:{long_ce_k}:CE"},
            {"role": "short_pe", "side": "SELL", "strike": short_pe_k, "right": "PE", "canonical_id": f"NFO:OPT:NIFTY:{expiry}:{short_pe_k}:PE"},
            {"role": "short_ce", "side": "SELL", "strike": short_ce_k, "right": "CE", "canonical_id": f"NFO:OPT:NIFTY:{expiry}:{short_ce_k}:CE"},
        ],
    }


def _extract_available_margin_inr(limits_payload: Dict[str, Any]) -> Optional[float]:
    """Parse Kotak `quick/user/limits` Net / available margin conservatively."""
    for key in ("Net", "net", "AvailableMargin", "availableMargin", "Cash", "cash"):
        raw = limits_payload.get(key)
        if raw is None or isinstance(raw, bool):
            continue
        try:
            val = float(str(raw).replace(",", "").strip())
            if math.isfinite(val):
                return round(val, 2)
        except (TypeError, ValueError):
            continue
    return None


def run_kotak_shadow_check(
    *,
    spot_price: float,
    expiry: str,
    policy: Optional[Dict[str, Any]] = None,
    client_factory: Optional[Callable[[], KotakNeoClient]] = None,
    engine_path: Optional[Path] = None,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Run strictly read-only Kotak Neo shadow check: scrip-master symbol mapping + margin vs Rust estimate.

    NEVER calls any order-write endpoint. Never echoes credentials, tokens, or SIDs.
    """
    pol = policy if policy is not None else load_policy(DEFAULT_POLICY_PATH)
    _validate_paper_only_policy(pol)
    checked_at = (now_ist or datetime.now(IST)).astimezone(IST).isoformat()
    plan = compute_v5_target_legs(spot_price, expiry)
    target_ids = [leg["canonical_id"] for leg in plan["legs"]]

    def _compute_rust_condor_margin(lot_sizes: Optional[Dict[str, int]] = None) -> Optional[float]:
        try:
            margin_reqs = [
                {
                    "segment": "INDEX_OPTION",
                    "exchange": "NFO",
                    "strike": float(leg["strike"]),
                    "side": leg["side"],
                    "qty": int((lot_sizes or {}).get(leg["role"], 65)),
                    "price_inr": 70.0 if leg["side"] == "SELL" else 20.0,
                    "spot_price_inr": float(spot_price),
                    "is_expiry_day": True,
                    "has_protective_hedge": leg["side"] == "SELL",
                }
                for leg in plan["legs"]
            ]
            per_leg = calc_indicative_margin_batch(margin_reqs, engine_path=engine_path)
            by_role = {leg["role"]: float(m) for leg, m in zip(plan["legs"], per_leg)}
            m_val = (
                max(by_role.get("short_ce", 0.0), by_role.get("short_pe", 0.0))
                + by_role.get("long_ce", 0.0)
                + by_role.get("long_pe", 0.0)
            )
            if math.isfinite(m_val) and m_val > 0.0:
                return round(m_val, 2)
        except Exception:
            return None
        return None

    rust_margin_inr: Optional[float] = None
    try:
        client = client_factory() if client_factory is not None else KotakNeoClient(policy=pol)
        if client.live_orders_enabled:
            raise KotakSafetyError("Kotak shadow check refuses live-enabled client")
        client.login()
        registry = InstrumentRegistry()
        client.load_nifty_option_symbols(registry=registry, underlying="NIFTY", include_futures=False)
        mapped_details: List[Dict[str, Any]] = []
        missing_legs: List[str] = []
        mapped_lots: Dict[str, int] = {}
        for leg in plan["legs"]:
            inst = registry.find(leg["canonical_id"])
            if inst is None or not inst.kotak_symbol or not inst.kotak_token:
                missing_legs.append(leg["canonical_id"])
            else:
                lot_sz = int(inst.lot_size) if inst.lot_size and inst.lot_size > 0 else 65
                mapped_lots[leg["role"]] = lot_sz
                mapped_details.append(
                    {
                        "role": leg["role"],
                        "canonical_id": leg["canonical_id"],
                        "kotak_symbol": inst.kotak_symbol,
                        "kotak_token": inst.kotak_token,
                        "kotak_segment": inst.kotak_segment,
                        "lot_size": lot_sz,
                    }
                )
        rust_margin_inr = _compute_rust_condor_margin(mapped_lots)
        limits = client.fetch_limits()
        avail_margin = _extract_available_margin_inr(limits)
        raw_positions = client.fetch_positions()
        norm_positions = normalize_kotak_positions(raw_positions, instruments=registry)
        margin_fits = (
            avail_margin is not None
            and rust_margin_inr is not None
            and avail_margin >= rust_margin_inr
        )
        ok = len(missing_legs) == 0 and avail_margin is not None and rust_margin_inr is not None
        err_msg: Optional[str] = None
        if not ok:
            if missing_legs:
                err_msg = "missing_scrip_master_legs"
            elif avail_margin is None:
                err_msg = "missing_margin_limit"
            else:
                err_msg = "rust_margin_estimate_unavailable"
        return {
            "checked_at_ist": checked_at,
            "ok": ok,
            "read_only": True,
            "live_execution_enabled": False,
            "spot_price": round(float(spot_price), 2),
            "expiry": expiry,
            "target_legs": target_ids,
            "mapped_legs": len(mapped_details),
            "missing_legs": missing_legs,
            "mapped_symbols": mapped_details,
            "available_margin_inr": avail_margin,
            "estimated_rust_margin_inr": rust_margin_inr,
            "margin_fits": margin_fits,
            "broker_open_positions": len(norm_positions),
            "scrip_master_source": client.last_scrip_master_source or None,
            "scrip_master_date": client.last_scrip_master_date or None,
            "error": err_msg,
        }
    except (KotakAuthError, KotakAPIError, KotakTransportError, KotakSafetyError) as exc:
        return {
            "checked_at_ist": checked_at,
            "ok": False,
            "read_only": True,
            "live_execution_enabled": False,
            "spot_price": round(float(spot_price), 2),
            "expiry": expiry,
            "target_legs": target_ids,
            "mapped_legs": 0,
            "missing_legs": target_ids,
            "mapped_symbols": [],
            "available_margin_inr": None,
            "estimated_rust_margin_inr": rust_margin_inr,
            "margin_fits": False,
            "broker_open_positions": None,
            "scrip_master_source": None,
            "scrip_master_date": None,
            "error": f"{type(exc).__name__}: {exc}",
        }
    except Exception as exc:
        return {
            "checked_at_ist": checked_at,
            "ok": False,
            "read_only": True,
            "live_execution_enabled": False,
            "spot_price": round(float(spot_price), 2),
            "expiry": expiry,
            "target_legs": target_ids,
            "mapped_legs": 0,
            "missing_legs": target_ids,
            "mapped_symbols": [],
            "available_margin_inr": None,
            "estimated_rust_margin_inr": rust_margin_inr,
            "margin_fits": False,
            "broker_open_positions": None,
            "scrip_master_source": None,
            "scrip_master_date": None,
            "error": type(exc).__name__,
        }


class LivePaperStreamClient:
    """Lock-step JSONL pipe client for `daytrader-cli live-paper-stream`."""

    def __init__(self, engine_path: Path, db_path: Path, spec_path: Path) -> None:
        self._engine_path = engine_path
        self._db_path = db_path
        self._spec_path = spec_path
        self._stderr_tmp = tempfile.TemporaryFile(mode="w+t", encoding="utf-8")
        try:
            self._proc = subprocess.Popen(
                [str(engine_path), "live-paper-stream", str(db_path), str(spec_path)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=self._stderr_tmp,
                text=True,
                bufsize=1,
            )
        except BaseException:
            self._stderr_tmp.close()
            raise
        self._closed = False

    def _read_stderr_tail(self) -> str:
        try:
            self._stderr_tmp.flush()
            self._stderr_tmp.seek(0)
            return self._stderr_tmp.read().strip()[-400:]
        except Exception:
            return ""

    def _send(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._closed or self._proc.stdin is None or self._proc.stdout is None:
            raise LivePaperError("live-paper-stream process is closed")
        line = json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n"
        try:
            self._proc.stdin.write(line)
            self._proc.stdin.flush()
            resp_line = self._proc.stdout.readline()
        except OSError as exc:
            self.close()
            raise LivePaperError(f"live-paper-stream IPC error: {exc}") from exc
        if not resp_line:
            stderr_tail = self._read_stderr_tail()
            rc = self._proc.poll()
            self.close()
            raise LivePaperError(f"live-paper-stream exited unexpectedly (rc={rc}): {stderr_tail}")
        try:
            resp = json.loads(resp_line)
        except json.JSONDecodeError as exc:
            self.close()
            raise LivePaperError(f"live-paper-stream returned malformed JSON: {exc}") from exc
        if not isinstance(resp, dict) or resp.get("ok") is not True:
            err = resp.get("error") if isinstance(resp, dict) else "unknown_error"
            self.close()
            raise LivePaperError(f"live-paper-stream error: {err}")
        return resp

    def status(self) -> Dict[str, Any]:
        return self._send({"op": "status"})["status"]

    def submit_batch(self, envelopes: List[Dict[str, Any]]) -> Dict[str, Any]:
        if not envelopes:
            return {"ok": True, "applied": 0, "duplicates": 0, "status": self.status()}
        return self._send({"op": "batch", "envelopes": envelopes})

    def shutdown(self) -> Dict[str, Any]:
        if self._closed:
            self.close()
            return {}
        try:
            resp = self._send({"op": "shutdown"})
            self._proc.wait(timeout=15)
            return resp.get("status", {})
        finally:
            self.close()

    def close(self) -> None:
        self._closed = True
        for pipe in (self._proc.stdin, self._proc.stdout):
            if pipe is not None:
                try:
                    pipe.close()
                except Exception:
                    pass
        if self._proc.poll() is None:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=5)
            except Exception:
                try:
                    self._proc.kill()
                    self._proc.wait(timeout=5)
                except Exception:
                    pass
        try:
            self._stderr_tmp.close()
        except Exception:
            pass


def _discover_day_expiry_and_instruments(
    archive_day_dir: Path,
    trade_date: str,
) -> Tuple[Optional[str], List[Dict[str, Any]]]:
    """Discover nearest active NIFTY option expiry (`>= trade_date`) and ATM-centered instrument metadata."""
    recorded_meta = _load_recorded_option_metadata(archive_day_dir)
    chain_paths = [
        p
        for p in sorted(archive_day_dir.glob("*option_chain*.jsonl*"))
        if _is_finalized_jsonl(p) and not p.name.startswith("sensex_option_chain")
    ]
    chain_expiries: Set[str] = set()
    discovered_ids: Set[str] = set()
    ref_spot: Optional[float] = None

    for path in chain_paths:
        opener = gzip.open if path.suffix == ".gz" else open
        try:
            with opener(path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    row = json.loads(line)
                    if not isinstance(row, dict) or row.get("event_type") != "OptionChainSnapshotEvent":
                        continue
                    p = row.get("payload")
                    if not isinstance(p, dict):
                        continue
                    if str(p.get("underlying", "NIFTY")).strip().upper() != "NIFTY":
                        continue
                    exp = str(p.get("expiry") or "").strip()
                    if _is_valid_iso_date(exp) and exp >= trade_date:
                        chain_expiries.add(exp)
                    sp = _safe_fixed_price_inr(p.get("spot_price"), allow_zero=False)
                    if sp is not None:
                        ref_spot = float(sp)
                    for s in p.get("strikes") or []:
                        if not isinstance(s, dict):
                            continue
                        for k in ("call_id", "put_id"):
                            oid = s.get(k)
                            if isinstance(oid, str) and oid.startswith("NFO:OPT:NIFTY:"):
                                discovered_ids.add(oid)
        except Exception:
            continue

    if chain_expiries:
        chain_expiry: Optional[str] = min(chain_expiries)
    else:
        meta_expiries = sorted(
            {
                str(meta.get("expiry") or "")
                for meta in recorded_meta.values()
                if _is_valid_iso_date(str(meta.get("expiry") or ""))
                and str(meta.get("expiry") or "") >= trade_date
            }
        )
        chain_expiry = meta_expiries[0] if meta_expiries else None

    instruments_by_id: Dict[str, Dict[str, Any]] = {}
    for cid, meta in recorded_meta.items():
        if chain_expiry and meta.get("expiry") != chain_expiry:
            continue
        instruments_by_id[cid] = meta
    for cid in sorted(discovered_ids):
        if cid not in instruments_by_id:
            meta = recorded_meta.get(cid) or _infer_option_instrument(cid)
            if meta is not None:
                if chain_expiry and meta.get("expiry") != chain_expiry:
                    continue
                instruments_by_id[cid] = meta

    # Keep within Rust SessionSpec's 250-instrument limit, centered numerically around ATM/median strike
    sorted_ids = sorted(instruments_by_id.keys())
    if len(sorted_ids) > 250:
        strikes_all = sorted(
            {
                float(instruments_by_id[cid].get("strike") or 0.0)
                for cid in sorted_ids
                if float(instruments_by_id[cid].get("strike") or 0.0) > 0.0
            }
        )
        center = ref_spot if (ref_spot is not None and ref_spot > 0.0) else (
            strikes_all[len(strikes_all) // 2] if strikes_all else 0.0
        )

        def _rank_key(cid: str) -> Tuple[int, float, str]:
            st_val = float(instruments_by_id[cid].get("strike") or 0.0)
            in_chain = 0 if cid in discovered_ids else 1
            return (in_chain, abs(st_val - center), cid)

        kept = sorted(sorted_ids, key=_rank_key)[:250]
        sorted_ids = sorted(kept)

    return chain_expiry, [instruments_by_id[k] for k in sorted_ids]


@dataclass
class ArchiveDayTailer:
    """Deterministic incremental tailer over finalized `date=YYYY-MM-DD/` shards.

    Uses a bounded watermark buffer (`reorder_buffer_ns`) in live mode so REST option-chain
    snapshots and 5-second WS tick batches merge in exact chronological order without
    out-of-order timestamp rejections. Setting `drain_all=True` flushes every buffered event
    in bit-exact order matching `fast_audit.rs`.
    """

    archive_day_dir: Path
    trade_date: str
    reorder_buffer_ns: int = 8 * NS_PER_SEC
    seen_shards: Set[str] = field(default_factory=set)
    _pending: List[Tuple[int, int, str, int, int, Optional[Tuple[Any, ...]], Dict[str, Any]]] = field(
        default_factory=list
    )
    _file_ord: int = 0
    _max_seen_ts_ns: int = 0
    _emitted_1510: bool = False
    _emitted_1512: bool = False
    _last_emitted_ts_ns: int = 0
    _prev_dedupe_grp: Optional[Tuple[int, str]] = None
    _seen_in_dedupe_grp: Set[Tuple[Any, ...]] = field(default_factory=set)
    _latest_spot_price: Optional[float] = None
    _latest_expiry: Optional[str] = None

    def __post_init__(self) -> None:
        y, m, d = (int(x) for x in self.trade_date.split("-"))
        self._start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
        self._end_ns = ist_datetime_to_ns(datetime(y, m, d, 23, 59, 59, tzinfo=IST)) + NS_PER_SEC
        self._t_1510 = ist_datetime_to_ns(datetime(y, m, d, 15, 10, 0, tzinfo=IST))
        self._t_1512 = ist_datetime_to_ns(datetime(y, m, d, 15, 12, 0, tzinfo=IST))

    @property
    def latest_spot_price(self) -> Optional[float]:
        return self._latest_spot_price

    @property
    def latest_expiry(self) -> Optional[str]:
        return self._latest_expiry

    def _ingest_new_shards(self) -> int:
        if not self.archive_day_dir.is_dir():
            return 0
        row_parse_errors = (json.JSONDecodeError, KeyError, ValueError, TypeError, OverflowError, AttributeError)
        native_ticks = [p for p in sorted(self.archive_day_dir.glob("ws_ticks-*.jsonl*")) if _is_finalized_jsonl(p)]
        legacy_ticks = [
            p for p in sorted(self.archive_day_dir.glob("*option_ticks*.jsonl*"))
            if _is_finalized_jsonl(p) and p not in native_ticks
        ]
        chains = [
            p
            for p in sorted(self.archive_day_dir.glob("*option_chain*.jsonl*"))
            if _is_finalized_jsonl(p) and not p.name.startswith("sensex_option_chain")
        ]

        ingested = 0
        for path in native_ticks + legacy_ticks:
            if path.name in self.seen_shards:
                continue
            self._file_ord += 1
            f_ord = self._file_ord
            opener = gzip.open if path.suffix == ".gz" else open
            parsed_rows: List[Tuple[int, int, str, int, int, Optional[Tuple[Any, ...]], Dict[str, Any]]] = []
            try:
                with opener(path, "rt", encoding="utf-8") as fh:
                    for line_ord, line in enumerate(fh):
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
                            is_spot = iid == "NSE:IDX:NIFTY50"
                            is_vix = iid == "NSE:IDX:INDIAVIX"
                            is_opt = iid.startswith("NFO:OPT:NIFTY:")
                            if not (is_opt or is_spot or is_vix):
                                continue
                            ts = _safe_int_field(p["ts_event_ns"])
                            if ts < self._start_ns or ts >= self._end_ns:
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
                        if is_spot:
                            self._latest_spot_price = float(ltp_f)
                        iv_f = _safe_optional_finite_float(p.get("iv"))
                        delta_f = _safe_optional_finite_float(p.get("delta"))
                        dedupe = (ltp_f + 0.0, bid_f + 0.0, ask_f + 0.0, bid_q, ask_q, vol_i, oi_i, iv_f, delta_f)
                        inp = {
                            "kind": "tick",
                            "data": {
                                "ts_event_ns": ts,
                                "instrument_id": iid,
                                "ltp": _fixed_price_scaled(ltp_f),
                                "bid": _fixed_price_scaled(bid_f),
                                "ask": _fixed_price_scaled(ask_f),
                                "bid_qty": bid_q,
                                "ask_qty": ask_q,
                                "volume": vol_i,
                                "oi": oi_i,
                                "iv": iv_f,
                                "delta": delta_f,
                            },
                        }
                        parsed_rows.append((ts, 1, iid, f_ord, line_ord, dedupe, inp))
            except (OSError, EOFError, zlib.error):
                # Shard may still be moving/writing into place; retry on next poll without marking seen
                continue
            self.seen_shards.add(path.name)
            for rec in parsed_rows:
                if rec[0] > self._max_seen_ts_ns:
                    self._max_seen_ts_ns = rec[0]
            self._pending.extend(parsed_rows)
            ingested += len(parsed_rows)

        for path in chains:
            if path.name in self.seen_shards:
                continue
            self._file_ord += 1
            f_ord = self._file_ord
            opener = gzip.open if path.suffix == ".gz" else open
            parsed_chains: List[Tuple[int, int, str, int, int, Optional[Tuple[Any, ...]], Dict[str, Any]]] = []
            try:
                with opener(path, "rt", encoding="utf-8") as fh:
                    for line_ord, line in enumerate(fh):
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
                            if ts < self._start_ns or ts >= self._end_ns:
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
                        exp_s = str(p.get("expiry", ""))
                        self._latest_spot_price = float(spot_val)
                        if _is_valid_iso_date(exp_s):
                            self._latest_expiry = exp_s
                        inp = {
                            "kind": "option_chain",
                            "data": {
                                "ts_event_ns": ts,
                                "underlying": str(p.get("underlying", "NIFTY")),
                                "expiry": exp_s,
                                "spot_price": _fixed_price_scaled(spot_val),
                                "strikes": strikes_out,
                            },
                        }
                        parsed_chains.append((ts, 2, exp_s, f_ord, line_ord, None, inp))
            except (OSError, EOFError, zlib.error):
                continue
            self.seen_shards.add(path.name)
            for rec in parsed_chains:
                if rec[0] > self._max_seen_ts_ns:
                    self._max_seen_ts_ns = rec[0]
            self._pending.extend(parsed_chains)
            ingested += len(parsed_chains)

        return ingested

    def drain_envelopes(
        self,
        *,
        drain_all: bool = False,
        min_observed_ns: int = 0,
        wall_clock_ns: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Ingest newly finalized shards and emit chronologically ordered Rust `Envelope`s.

        When `wall_clock_ns` is supplied during live polling, `15:10`/`15:12 IST` cutoff timers
        still inject on schedule even under a complete market-data feed blackout.
        """
        self._ingest_new_shards()
        buf_ns = max(0, int(self.reorder_buffer_ns))
        data_watermark_ns = self._end_ns if drain_all else max(0, self._max_seen_ts_ns - buf_ns)
        effective_watermark_ns = (
            self._end_ns
            if drain_all
            else (
                max(data_watermark_ns, max(0, int(wall_clock_ns) - buf_ns))
                if wall_clock_ns is not None
                else data_watermark_ns
            )
        )

        # Inject 15:10 and 15:12 cutoff timers chronologically as soon as data or wall-clock watermark passes them
        if not self._emitted_1510 and (drain_all or effective_watermark_ns >= self._t_1510):
            if self._t_1510 >= min_observed_ns and self._t_1510 >= self._last_emitted_ts_ns:
                self._pending.append((self._t_1510, 0, "TIMER_1510", 0, 0, None, {"kind": "timer"}))
            self._emitted_1510 = True
        if not self._emitted_1512 and (drain_all or effective_watermark_ns >= self._t_1512):
            if self._t_1512 >= min_observed_ns and self._t_1512 >= self._last_emitted_ts_ns:
                self._pending.append((self._t_1512, 0, "TIMER_1512", 0, 1, None, {"kind": "timer"}))
            self._emitted_1512 = True

        if not self._pending:
            return []

        self._pending.sort(key=lambda r: (r[0], r[1], r[2], r[3], r[4]))
        ready: List[Tuple[int, int, str, int, int, Optional[Tuple[Any, ...]], Dict[str, Any]]] = []
        keep: List[Tuple[int, int, str, int, int, Optional[Tuple[Any, ...]], Dict[str, Any]]] = []
        for rec in self._pending:
            if drain_all or rec[0] <= effective_watermark_ns:
                ready.append(rec)
            else:
                keep.append(rec)
        self._pending = keep

        envelopes: List[Dict[str, Any]] = []
        floor_ns = max(min_observed_ns, self._last_emitted_ts_ns)
        for ts, prio, sort_id, _f_ord, _l_ord, dedupe, inp in ready:
            if ts < floor_ns:
                # Out-of-order late arrival behind committed WAL clock: skip cleanly to preserve determinism
                continue
            if prio == 1 and dedupe is not None:
                grp = (ts, sort_id)
                if grp != self._prev_dedupe_grp:
                    self._prev_dedupe_grp = grp
                    self._seen_in_dedupe_grp.clear()
                if dedupe in self._seen_in_dedupe_grp:
                    continue
                self._seen_in_dedupe_grp.add(dedupe)
                # Full canonical payload hash prevents duplicate input_id collisions on restart
                canonical_data = json.dumps(inp["data"], sort_keys=True, separators=(",", ":"), allow_nan=False)
                digest = hashlib.sha256(canonical_data.encode("utf-8")).hexdigest()[:24]
                input_id = f"tk-{self.trade_date}-{digest}"
            elif prio == 0:
                tag = "1510" if sort_id == "TIMER_1510" else "1512"
                input_id = f"tm-{self.trade_date}-{tag}"
            else:
                canonical_data = json.dumps(inp["data"], sort_keys=True, separators=(",", ":"), allow_nan=False)
                digest = hashlib.sha256(canonical_data.encode("utf-8")).hexdigest()[:24]
                input_id = f"ch-{self.trade_date}-{digest}"
            floor_ns = max(floor_ns, ts)
            self._last_emitted_ts_ns = floor_ns
            envelopes.append({"input_id": input_id, "observed_ns": ts, "input": inp})

        return envelopes


def _status_to_cockpit_payload(
    *,
    rust_status: Optional[Dict[str, Any]],
    session_id: str,
    preset: str,
    state: str,
    trade_date: str,
    entry_date: str,
    expiry_date: Optional[str],
    pre_market_regime: Optional[Dict[str, Any]],
    kotak_shadow: Optional[Dict[str, Any]],
    wal_path: Optional[Path],
    stop_reason: Optional[str],
) -> Dict[str, Any]:
    report = (rust_status or {}).get("report") or {}
    books = report.get("books") or {}
    fno = books.get("index_fno") or {}
    positions = (rust_status or {}).get("positions") or []
    carried_legs = [
        {"instrument_id": str(p.get("instrument_id", "")), "net_qty": int(p.get("net_qty", 0))}
        for p in positions
        if isinstance(p, dict) and int(p.get("net_qty", 0)) != 0
    ]
    open_cnt = len(carried_legs)
    nrml_verified = bool((rust_status or {}).get("nrml_carry_verified", False))
    return {
        "version": 1,
        "mode": "paper_only",
        "live_execution_enabled": False,
        "session_id": session_id,
        "preset": preset,
        "state": state,
        "trade_date": trade_date,
        "entry_date": entry_date,
        "expiry_date": expiry_date,
        "pid": os.getpid(),
        "heartbeat_ns": time.time_ns(),
        "events_applied": int((rust_status or {}).get("seq", 0)),
        "orders_total": int(report.get("orders_total", 0)),
        "fills_total": int(report.get("fills_total", 0)),
        "open_positions": open_cnt,
        "carried_overnight_positions": open_cnt if nrml_verified else 0,
        "carried_legs": carried_legs,
        "nrml_carry_verified": nrml_verified,
        "gross_pnl_inr": round(_safe_finite_float(fno.get("gross_pnl"), 0.0), 2),
        "slippage_drag_already_in_gross_inr": round(_safe_finite_float(fno.get("total_slippage"), 0.0), 2),
        "fees_2026_inr": round(_safe_finite_float(fno.get("total_fees"), 0.0), 2),
        "net_pnl_inr": round(_safe_finite_float(fno.get("net_pnl"), 0.0), 2),
        "flat": open_cnt == 0,
        "reconcile_clean": bool(report.get("reconcile_clean", True)),
        "closed": bool((rust_status or {}).get("closed", False)),
        "last_skip_reason": report.get("last_skip_reason"),
        "last_exit_reason": report.get("last_exit_reason"),
        "pre_market_regime": pre_market_regime,
        "kotak_shadow_check": kotak_shadow,
        "wal_path": str(wal_path) if wal_path is not None else None,
        "stop_reason": stop_reason,
    }


def _load_active_carry(wal_root: Path) -> Optional[Dict[str, Any]]:
    carry_path = wal_root / ACTIVE_CARRY_FILENAME
    if not carry_path.is_file():
        return None
    try:
        data = json.loads(carry_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise LivePaperError(f"Malformed {carry_path}: expected JSON object")
        for req in ("session_id", "entry_date", "expiry_date", "db_path", "spec_path", "engine_sha256"):
            if not isinstance(data.get(req), str) or not str(data.get(req)).strip():
                raise LivePaperError(f"Malformed {carry_path}: missing {req}")
        if not _is_valid_iso_date(data["entry_date"]) or not _is_valid_iso_date(data["expiry_date"]):
            raise LivePaperError(f"Malformed {carry_path}: invalid ISO entry_date or expiry_date")
        if data["expiry_date"] < data["entry_date"]:
            raise LivePaperError(f"Malformed {carry_path}: expiry_date precedes entry_date")
        wal_resolved = wal_root.resolve()
        for path_key in ("db_path", "spec_path"):
            p = Path(data[path_key]).resolve()
            try:
                p.relative_to(wal_resolved)
            except ValueError as exc:
                raise LivePaperError(
                    f"Active carry {path_key} escapes wal_root ({wal_resolved}): {p}"
                ) from exc
            if not p.is_file():
                raise LivePaperError(
                    f"Active carry {path_key} is missing on disk (refusing empty WAL creation): {p}"
                )
        return data
    except LivePaperError:
        raise
    except Exception as exc:
        raise LivePaperError(f"Unreadable active NRML carry state {carry_path}: {exc}") from exc


def _clear_active_carry(wal_root: Path) -> None:
    carry_path = wal_root / ACTIVE_CARRY_FILENAME
    carry_path.unlink(missing_ok=True)


def run_live_paper_session(
    *,
    trade_date: str,
    archive_root: Path = DEFAULT_ARCHIVE_ROOT,
    runtime_root: Path = DEFAULT_RUNTIME_ROOT,
    wal_root: Path = DEFAULT_WAL_ROOT,
    research_root: Path = DEFAULT_RESEARCH_ROOT,
    policy_path: Optional[Path] = None,
    engine_path: Optional[Path] = None,
    preset: str = "v2",
    poll_interval_sec: float = 2.0,
    reorder_buffer_sec: float = 8.0,
    batch_size: int = 5000,
    drain_existing_only: bool = False,
    duration_sec: int = 0,
    with_kotak_shadow: bool = False,
    kotak_client_factory: Optional[Callable[[], KotakNeoClient]] = None,
    verify_on_close: bool = True,
) -> Dict[str, Any]:
    """Run a single trading day of the strictly paper-only live paper daemon.

    - Automatically resumes an active `1-DTE` carried NRML SQLite WAL (`active-nrml-carry.json`)
      across process/VM restarts when `trade_date > entry_date` and `trade_date <= expiry_date`.
    - When `drain_existing_only=True`, consumes all currently finalized shards for `trade_date`
      in deterministic order and exits cleanly (preserving overnight carry if `nrml_carry_verified`,
      or sending `PaperInput::Stop` + running `paper-session-verify` when flat).
    - When `drain_existing_only=False`, polls continuously during NSE session hours (`09:15–15:30 IST`)
      until session close (`>= 15:31 IST`), `duration_sec`, SIGINT/SIGTERM, or `emergency-halt.json`.
    """
    if not _is_valid_iso_date(trade_date):
        raise ValueError(f"Invalid ISO trade_date: {trade_date!r}")
    if preset not in {"v1", "v2", "v3-smart", "v4-kotak-smart"}:
        raise ValueError(f"Unsupported live-paper preset: {preset!r} (expected one of: v1, v2, v3-smart, v4-kotak-smart)")

    policy = load_policy(policy_path or DEFAULT_POLICY_PATH)
    _validate_paper_only_policy(policy)

    runtime_root.mkdir(parents=True, exist_ok=True)
    wal_root.mkdir(parents=True, exist_ok=True)
    status_path = runtime_root / LIVE_PAPER_STATUS_FILENAME
    lock_path = runtime_root / "live-paper.lock"

    # Single-writer daemon lock
    lock_fh = lock_path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        lock_fh.close()
        raise LivePaperError(f"Another live-paper instance already holds {lock_path}") from exc

    stop_flag = False

    def _on_signal(_sig: int, _frame: Any) -> None:
        nonlocal stop_flag
        stop_flag = True

    old_sigint = signal.getsignal(signal.SIGINT)
    old_sigterm = signal.getsignal(signal.SIGTERM)
    try:
        signal.signal(signal.SIGINT, _on_signal)
        signal.signal(signal.SIGTERM, _on_signal)
    except ValueError:
        # Running inside a non-main thread (e.g. unit test); skip signal hooks
        old_sigint = None
        old_sigterm = None

    stream: Optional[LivePaperStreamClient] = None
    try:
        halt_reason = _emergency_halt_reason(runtime_root)
        if halt_reason is not None:
            payload = _status_to_cockpit_payload(
                rust_status=None,
                session_id=f"live-paper-{preset}-{trade_date}",
                preset=preset,
                state="halted",
                trade_date=trade_date,
                entry_date=trade_date,
                expiry_date=None,
                pre_market_regime=None,
                kotak_shadow=None,
                wal_path=None,
                stop_reason=halt_reason,
            )
            _atomic_write_json(status_path, payload)
            return payload

        cli_path = resolve_engine_cli(engine_path)
        engine_sha = sha256_file(cli_path)
        archive_day_dir = archive_root / f"date={trade_date}"

        # Check for active overnight NRML carry FIRST so resume validation happens fail-closed before waiting
        active_carry = _load_active_carry(wal_root)
        resuming_carry = False
        if active_carry is not None:
            c_entry = str(active_carry["entry_date"])
            c_expiry = str(active_carry["expiry_date"])
            if trade_date >= c_entry and trade_date <= c_expiry:
                resuming_carry = True
            else:
                stale_wal_raw = active_carry.get("db_path")
                stale_wal_path = Path(stale_wal_raw) if isinstance(stale_wal_raw, str) and stale_wal_raw else None
                stale_legs = active_carry.get("carried_legs")
                stale_legs_list: List[Dict[str, Any]] = []
                if isinstance(stale_legs, list):
                    for item in stale_legs:
                        if not isinstance(item, dict):
                            continue
                        iid = item.get("instrument_id")
                        qty = item.get("net_qty")
                        if (
                            isinstance(iid, str)
                            and iid.strip()
                            and not isinstance(qty, bool)
                            and isinstance(qty, int)
                            and qty != 0
                        ):
                            stale_legs_list.append({"instrument_id": iid.strip(), "net_qty": qty})
                raw_regime = active_carry.get("entry_pre_market_regime")
                safe_regime = None
                if isinstance(raw_regime, dict):
                    try:
                        json.dumps(raw_regime, allow_nan=False)
                        safe_regime = raw_regime
                    except (TypeError, ValueError):
                        safe_regime = None
                stale_payload = _status_to_cockpit_payload(
                    rust_status=None,
                    session_id=str(active_carry.get("session_id") or f"live-paper-{preset}-{c_entry}"),
                    preset=str(active_carry.get("preset") or preset),
                    state="halted",
                    trade_date=trade_date,
                    entry_date=c_entry,
                    expiry_date=c_expiry,
                    pre_market_regime=safe_regime,
                    kotak_shadow=None,
                    wal_path=stale_wal_path,
                    stop_reason="stale_unclosed_nrml_carry",
                )
                stale_payload["carried_legs"] = stale_legs_list
                stale_payload["open_positions"] = len(stale_legs_list)
                stale_payload["flat"] = False
                try:
                    _atomic_write_json(status_path, stale_payload)
                except Exception:
                    pass
                try:
                    stale_alert_cfg = load_alert_config(use_keychain=False, timeout_sec=3.0)
                    if not drain_existing_only and stale_alert_cfg.configured:
                        strat_label = friendly_strategy_name(preset)
                        n_legs = len(stale_legs_list)
                        leg_word = "leg" if n_legs == 1 else "legs"
                        emit_alert(
                            severity="CRITICAL",
                            event="live_paper_stale_carry",
                            title=f"Blocked: previous overnight trade still open ({trade_date})",
                            body=(
                                f"An earlier {strat_label} carry from {c_entry} (expiry {c_expiry}) "
                                f"still has {n_legs} open {leg_word}. Resolve it before starting {trade_date}."
                            ),
                            details={
                                "session_id": stale_payload["session_id"],
                                "trade_date": trade_date,
                                "entry_date": c_entry,
                                "expiry_date": c_expiry,
                                "carried_legs": stale_legs_list,
                            },
                            dedupe_key=f"live_paper_stale_carry:{c_entry}:{c_expiry}:{trade_date}",
                            cooldown_sec=3600.0,
                            state_path=runtime_root / "alerts-state.json",
                            config=stale_alert_cfg,
                        )
                except Exception:
                    pass
                raise LivePaperError(
                    f"Unclosed overnight NRML carry from {c_entry} (expiry {c_expiry}) "
                    f"does not cover trade_date={trade_date}; resolve before starting new session"
                )

        # Wait for archive_day_dir (and instruments when starting fresh) in real-time live mode
        y_td, m_td, d_td = (int(x) for x in trade_date.split("-"))
        session_close_dt = datetime(y_td, m_td, d_td, 15, 31, 0, tzinfo=IST)
        deadline = time.monotonic() + duration_sec if duration_sec > 0 else None
        discovered_expiry: Optional[str] = None
        discovered_instruments: List[Dict[str, Any]] = []

        def _day_ready() -> bool:
            nonlocal discovered_expiry, discovered_instruments
            if not archive_day_dir.is_dir():
                return False
            if resuming_carry:
                return True
            exp, insts = _discover_day_expiry_and_instruments(archive_day_dir, trade_date)
            if insts:
                discovered_expiry = exp
                discovered_instruments = insts
                return True
            return False

        if not drain_existing_only:
            while not _day_ready():
                halt_reason = _emergency_halt_reason(runtime_root)
                if halt_reason is not None or stop_flag:
                    break
                if datetime.now(IST) >= session_close_dt:
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    break
                _atomic_write_json(
                    status_path,
                    _status_to_cockpit_payload(
                        rust_status=None,
                        session_id=str(active_carry["session_id"]) if (resuming_carry and active_carry) else f"live-paper-{preset}-{trade_date}",
                        preset=preset,
                        state="waiting_for_session",
                        trade_date=trade_date,
                        entry_date=str(active_carry["entry_date"]) if (resuming_carry and active_carry) else trade_date,
                        expiry_date=str(active_carry["expiry_date"]) if (resuming_carry and active_carry) else None,
                        pre_market_regime=active_carry.get("entry_pre_market_regime") if (resuming_carry and active_carry) else None,
                        kotak_shadow=None,
                        wal_path=Path(active_carry["db_path"]) if (resuming_carry and active_carry) else None,
                        stop_reason=None,
                    ),
                )
                time.sleep(max(0.2, poll_interval_sec))

        if halt_reason is not None or stop_flag or not archive_day_dir.is_dir() or (not resuming_carry and not drain_existing_only and not discovered_instruments):
            if halt_reason:
                reason = halt_reason
            elif stop_flag:
                reason = "signal_interrupted"
            elif not drain_existing_only and datetime.now(IST) >= session_close_dt:
                reason = "session_close_reached_without_archive"
            else:
                reason = "archive_day_not_ready"
            payload = _status_to_cockpit_payload(
                rust_status=None,
                session_id=str(active_carry["session_id"]) if (resuming_carry and active_carry) else f"live-paper-{preset}-{trade_date}",
                preset=preset,
                state="halted" if halt_reason else "stopped",
                trade_date=trade_date,
                entry_date=str(active_carry["entry_date"]) if (resuming_carry and active_carry) else trade_date,
                expiry_date=str(active_carry["expiry_date"]) if (resuming_carry and active_carry) else None,
                pre_market_regime=active_carry.get("entry_pre_market_regime") if (resuming_carry and active_carry) else None,
                kotak_shadow=None,
                wal_path=Path(active_carry["db_path"]) if (resuming_carry and active_carry) else None,
                stop_reason=reason,
            )
            _atomic_write_json(status_path, payload)
            return payload

        if resuming_carry and active_carry is not None:
            session_id = str(active_carry["session_id"])
            entry_date = str(active_carry["entry_date"])
            expiry_date = str(active_carry["expiry_date"])
            db_path = Path(active_carry["db_path"]).resolve()
            spec_path = Path(active_carry["spec_path"]).resolve()
            regime = active_carry.get("entry_pre_market_regime")
            prior_seen = set((active_carry.get("processed_shards_by_day") or {}).get(trade_date, []))
            if active_carry["engine_sha256"] != engine_sha:
                raise LivePaperError(
                    f"Engine SHA mismatch resuming NRML carry: saved={active_carry['engine_sha256']} vs current={engine_sha}"
                )
        else:
            if not discovered_instruments:
                discovered_expiry, discovered_instruments = _discover_day_expiry_and_instruments(
                    archive_day_dir, trade_date
                )
            expiry_date = discovered_expiry
            instruments = discovered_instruments
            if not instruments:
                raise LivePaperError(f"No NIFTY option instruments found in {archive_day_dir}")
            archive_roots = [archive_root, research_root / "archive", research_root / "nominal-v3"]
            priors = load_causal_nifty_priors(
                archive_roots,
                trade_date,
                seed_closes_path=research_root / "nifty-daily-closes.json",
            )
            prior_close = priors.get("prior_close_spot")
            trailing_rv = priors.get("trailing_rv_pct")
            india_vix = load_causal_india_vix_prior(
                archive_roots,
                trade_date,
                seed_vix_path=research_root / "india-vix-daily.json",
            )
            cal_path = REPO_ROOT / "config" / "macro_events_calendar.json"
            overnight_target: Optional[str] = None
            if expiry_date and _is_valid_iso_date(expiry_date):
                delta_days = (date.fromisoformat(expiry_date) - date.fromisoformat(trade_date)).days
                if 1 <= delta_days <= 7:
                    overnight_target = expiry_date
            regime = evaluate_pre_market_regime(
                trade_date=trade_date,
                repo_root=REPO_ROOT,
                overnight_gap_pct=None,
                india_vix_pct=india_vix,
                overnight_target_date=overnight_target,
                extra_events_path=cal_path if cal_path.is_file() else None,
                write_output=False,
            )
            vrp_cfg = vrp_v2_condor_config(
                prior_close_spot=prior_close,
                trailing_rv_pct=trailing_rv,
                india_vix_pct=india_vix,
                engine_path=cli_path,
            )
            session_id = f"live-paper-{preset}-{trade_date}"
            entry_date = trade_date
            session_dir = wal_root / session_id
            session_dir.mkdir(parents=True, exist_ok=True)
            db_path = session_dir / f"journal-{session_id}.sqlite"
            spec_path = session_dir / f"spec-{session_id}.json"
            prior_seen = set()

            if not spec_path.is_file():
                y, m, d = (int(x) for x in trade_date.split("-"))
                start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
                model_spec = {"preset": preset, "vrp_config": vrp_cfg, "entry_date": trade_date}
                model_sha = sha256_bytes(json.dumps(model_spec, sort_keys=True).encode("utf-8"))
                spec = {
                    "version": 1,
                    "session_id": session_id,
                    "purpose": "forward_research",
                    "start_ns": start_ns,
                    "seed": 42,
                    "engine_sha256": engine_sha,
                    "model_sha256": model_sha,
                    "policy": policy,
                    "instruments": [_rust_instrument_dict(i) for i in instruments],
                    "market_mode": "tick_quotes",
                    "strategy": {"kind": "nifty_vrp_iron_condor", "config": vrp_cfg},
                    "allow_multi_day_nrml": True,
                }
                _atomic_write_json(spec_path, spec)

        # Open persistent Rust WAL stream (replays & verifies Day 1 WAL automatically on Day 2 resume!)
        stream = LivePaperStreamClient(cli_path, db_path, spec_path)
        rust_status = stream.status()
        if resuming_carry:
            if int(rust_status.get("seq", 0)) <= 0 or not (rust_status.get("positions") or []):
                raise LivePaperError(
                    f"Active carry WAL {db_path} recovered empty or flat (seq={rust_status.get('seq')}); "
                    f"refusing to silently clear overnight carry tracking"
                )
        min_observed_ns = int(rust_status.get("last_observed_ns", 0))

        tailer = ArchiveDayTailer(
            archive_day_dir=archive_day_dir,
            trade_date=trade_date,
            reorder_buffer_ns=0 if drain_existing_only else int(max(0.0, reorder_buffer_sec) * NS_PER_SEC),
            seen_shards=prior_seen,
        )

        kotak_shadow: Optional[Dict[str, Any]] = None
        kotak_checked = False
        last_heartbeat = 0.0
        past_close = False
        alert_cfg = load_alert_config(use_keychain=False, timeout_sec=3.0)

        def _flush_envelopes(envs: List[Dict[str, Any]]) -> Dict[str, Any]:
            nonlocal rust_status, min_observed_ns
            if not envs:
                return rust_status
            step = max(1, min(int(batch_size), 50_000))
            for i in range(0, len(envs), step):
                chunk = envs[i : i + step]
                resp = stream.submit_batch(chunk)
                rust_status = resp["status"]
                min_observed_ns = max(min_observed_ns, int(rust_status.get("last_observed_ns", 0)))
            return rust_status

        def _maybe_run_kotak_shadow(force: bool = False) -> None:
            nonlocal kotak_shadow, kotak_checked
            if not with_kotak_shadow or kotak_checked:
                return
            # Pre-entry shadow check applies only on entry days (never on Day-2 expiry exit)
            if resuming_carry or (expiry_date and trade_date >= expiry_date):
                return
            sp = tailer.latest_spot_price
            exp = expiry_date or tailer.latest_expiry
            if sp is None or not exp:
                return
            if not force:
                if min_observed_ns <= 0:
                    return
                obs_dt = ns_to_ist_dt(min_observed_ns)
                if obs_dt.date().isoformat() != trade_date or obs_dt.strftime("%H:%M:%S") < "14:50:00":
                    return
            kotak_shadow = run_kotak_shadow_check(
                spot_price=sp,
                expiry=exp,
                policy=policy,
                client_factory=kotak_client_factory,
                engine_path=cli_path,
            )
            kotak_checked = True

        if drain_existing_only:
            envs = tailer.drain_envelopes(drain_all=True, min_observed_ns=min_observed_ns)
            _flush_envelopes(envs)
            _maybe_run_kotak_shadow(force=True)
        else:
            while True:
                halt_reason = _emergency_halt_reason(runtime_root)
                if halt_reason is not None or stop_flag:
                    break
                now_dt = datetime.now(IST)
                past_close = now_dt >= session_close_dt
                wall_ns = ist_datetime_to_ns(now_dt) if now_dt.date().isoformat() == trade_date else None
                envs = tailer.drain_envelopes(
                    drain_all=past_close,
                    min_observed_ns=min_observed_ns,
                    wall_clock_ns=wall_ns,
                )
                prev_fills = int((rust_status.get("report") or {}).get("fills_total", 0))
                if envs:
                    _flush_envelopes(envs)
                _maybe_run_kotak_shadow(force=False)
                cur_fills = int((rust_status.get("report") or {}).get("fills_total", 0))
                if cur_fills > prev_fills and alert_cfg.configured:
                    strat_label = friendly_strategy_name(preset)
                    new_fills = cur_fills - prev_fills
                    fill_word = "fill" if new_fills == 1 else "fills"
                    open_cnt = len(rust_status.get("positions") or [])
                    leg_word = "leg" if open_cnt == 1 else "legs"
                    emit_alert_async(
                        severity="INFO",
                        event="live_paper_fills",
                        title=f"Paper fill — {strat_label}",
                        body=f"{new_fills} new {fill_word} executed ({cur_fills} total) · {open_cnt} open {leg_word}.",
                        details={
                            "session_id": session_id,
                            "trade_date": trade_date,
                            "expiry_date": expiry_date,
                            "fills_total": cur_fills,
                            "last_exit_reason": (rust_status.get("report") or {}).get("last_exit_reason"),
                        },
                        dedupe_key=f"live_paper_fills:{session_id}:{cur_fills}",
                        cooldown_sec=10.0,
                        state_path=runtime_root / "alerts-state.json",
                        config=alert_cfg,
                    )
                now_mono = time.monotonic()
                if cur_fills != prev_fills or (now_mono - last_heartbeat) >= 5.0:
                    _atomic_write_json(
                        status_path,
                        _status_to_cockpit_payload(
                            rust_status=rust_status,
                            session_id=session_id,
                            preset=preset,
                            state="running",
                            trade_date=trade_date,
                            entry_date=entry_date,
                            expiry_date=expiry_date,
                            pre_market_regime=regime,
                            kotak_shadow=kotak_shadow,
                            wal_path=db_path,
                            stop_reason=None,
                        ),
                    )
                    last_heartbeat = now_mono
                if past_close:
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    break
                time.sleep(max(0.2, poll_interval_sec))

        # Finalize day: distinguish mid-session interruption (keep WAL resumable!) vs completed session
        open_positions = rust_status.get("positions") or []
        active_orders = rust_status.get("active_orders") or []
        nrml_verified = bool(rust_status.get("nrml_carry_verified", False))
        is_expiry_day = bool(expiry_date and trade_date >= expiry_date)
        session_completed = (drain_existing_only or past_close) and not stop_flag and halt_reason is None
        final_stop_reason: Optional[str] = None

        if halt_reason is not None:
            final_state = "halted"
            final_stop_reason = halt_reason
            rust_status = stream.shutdown()
        elif not session_completed:
            # Mid-session SIGINT/SIGTERM or bounded duration elapsed: checkpoint WAL cleanly
            # WITHOUT sending PaperInput::Stop so the same-day WAL remains 100% resumable!
            rust_status = stream.shutdown()
            final_state = "stopped"
            final_stop_reason = "signal_interrupted" if stop_flag else "duration_elapsed_resumable"
        elif open_positions and nrml_verified and not is_expiry_day:
            # Clean overnight NRML carry across VM shutdown / reboot (DO NOT send PaperInput::Stop!)
            rust_status = stream.shutdown()
            processed_map = dict((active_carry or {}).get("processed_shards_by_day") or {})
            processed_map[trade_date] = sorted(tailer.seen_shards)
            carry_payload = {
                "version": 1,
                "session_id": session_id,
                "preset": preset,
                "entry_date": entry_date,
                "expiry_date": expiry_date,
                "db_path": str(db_path),
                "spec_path": str(spec_path),
                "engine_sha256": engine_sha,
                "entry_pre_market_regime": regime,
                "carried_overnight_positions": len(open_positions),
                "carried_legs": [
                    {"instrument_id": str(p.get("instrument_id", "")), "net_qty": int(p.get("net_qty", 0))}
                    for p in open_positions
                ],
                "last_observed_ns": int(rust_status.get("last_observed_ns", 0)),
                "processed_shards_by_day": processed_map,
                "saved_at_ist": datetime.now(IST).isoformat(),
            }
            _atomic_write_json(wal_root / ACTIVE_CARRY_FILENAME, carry_payload)
            final_state = "carried_overnight"
            final_stop_reason = "overnight_nrml_carry_checkpointed"
        elif open_positions or active_orders:
            # Fail-closed: open positions or working orders on expiry/close MUST NOT silently clear carry state
            rust_status = stream.shutdown()
            final_state = "halted"
            final_stop_reason = "unflat_at_session_end_or_unverified_carry"
        else:
            # Completed flat book with zero working orders: close cleanly with PaperInput::Stop & verify WAL
            t_1512 = ist_datetime_to_ns(datetime(y_td, m_td, d_td, 15, 12, 0, tzinfo=IST))
            t_stop = max(int(rust_status.get("last_observed_ns", 0)), t_1512) + NS_PER_SEC
            t_eod = ist_datetime_to_ns(datetime(y_td, m_td, d_td, 23, 59, 59, tzinfo=IST))
            t_stop = min(t_stop, t_eod)
            if t_stop < int(rust_status.get("last_observed_ns", 0)):
                t_stop = int(rust_status.get("last_observed_ns", 0))
            if not rust_status.get("closed"):
                stop_env = {
                    "input_id": f"stop-{trade_date}-{t_stop}",
                    "observed_ns": t_stop,
                    "input": {"kind": "stop"},
                }
                rust_status = stream.submit_batch([stop_env])["status"]
            rust_status = stream.shutdown()
            _clear_active_carry(wal_root)
            final_state = "stopped"
            final_stop_reason = "session_closed_flat"

            if verify_on_close and db_path.is_file() and spec_path.is_file():
                proc = subprocess.run(
                    [str(cli_path), "paper-session-verify", str(db_path), str(spec_path)],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode != 0:
                    raise LivePaperError(f"paper-session-verify failed: {proc.stderr.strip()}")

        final_payload = _status_to_cockpit_payload(
            rust_status=rust_status,
            session_id=session_id,
            preset=preset,
            state=final_state,
            trade_date=trade_date,
            entry_date=entry_date,
            expiry_date=expiry_date,
            pre_market_regime=regime,
            kotak_shadow=kotak_shadow,
            wal_path=db_path,
            stop_reason=final_stop_reason,
        )
        _atomic_write_json(status_path, final_payload)
        if not drain_existing_only and alert_cfg.configured:
            exit_reason = str(final_payload.get("last_exit_reason") or "")
            strat_label = friendly_strategy_name(preset)
            if final_state == "halted":
                open_cnt = int(final_payload.get("open_positions", 0))
                leg_word = "leg" if open_cnt == 1 else "legs"
                emit_alert(
                    severity="CRITICAL",
                    event="live_paper_halted",
                    title=f"Paper trading halted — {strat_label} ({trade_date})",
                    body=f"Stopped with {open_cnt} open {leg_word}. Check VM status before next session.",
                    details={
                        "stop_reason": final_stop_reason,
                        "session_id": session_id,
                        "trade_date": trade_date,
                        "open_positions": final_payload["open_positions"],
                        "net_pnl_inr": final_payload["net_pnl_inr"],
                    },
                    dedupe_key=f"live_paper_halted:{session_id}:{trade_date}",
                    cooldown_sec=60.0,
                    state_path=runtime_root / "alerts-state.json",
                    config=alert_cfg,
                )
            elif final_state == "carried_overnight":
                carried_cnt = int(final_payload.get("carried_overnight_positions", 0))
                leg_word = "leg" if carried_cnt == 1 else "legs"
                emit_alert(
                    severity="INFO",
                    event="live_paper_nrml_carry",
                    title=f"Overnight carry saved — {strat_label}",
                    body=f"{carried_cnt} hedged {leg_word} saved safely across VM shutdown (expiry {expiry_date}).",
                    details={
                        "session_id": session_id,
                        "fills_total": final_payload["fills_total"],
                        "gross_pnl_inr": final_payload["gross_pnl_inr"],
                        "slippage_drag_already_in_gross_inr": final_payload["slippage_drag_already_in_gross_inr"],
                        "fees_2026_inr": final_payload["fees_2026_inr"],
                        "net_pnl_inr": final_payload["net_pnl_inr"],
                    },
                    dedupe_key=f"live_paper_carry:{session_id}:{trade_date}",
                    cooldown_sec=300.0,
                    state_path=runtime_root / "alerts-state.json",
                    config=alert_cfg,
                )
            elif (
                final_state == "stopped"
                and final_stop_reason == "session_closed_flat"
                and bool(final_payload.get("flat"))
                and int(final_payload.get("fills_total", 0)) > 0
            ):
                sev = "WARNING" if "GAP_BREACH" in exit_reason.upper() or "STOP_LOSS" in exit_reason.upper() else "INFO"
                emit_alert(
                    severity=sev,
                    event="live_paper_closed_flat",
                    title=f"Position closed — {strat_label}",
                    body=f"Closed flat on {trade_date}.",
                    details={
                        "last_exit_reason": exit_reason or final_stop_reason,
                        "session_id": session_id,
                        "gross_pnl_inr": final_payload["gross_pnl_inr"],
                        "slippage_drag_already_in_gross_inr": final_payload["slippage_drag_already_in_gross_inr"],
                        "fees_2026_inr": final_payload["fees_2026_inr"],
                        "net_pnl_inr": final_payload["net_pnl_inr"],
                        "fills_total": final_payload["fills_total"],
                        "flat": final_payload["flat"],
                        "reconcile_clean": final_payload["reconcile_clean"],
                    },
                    dedupe_key=f"live_paper_closed:{session_id}:{trade_date}",
                    cooldown_sec=300.0,
                    state_path=runtime_root / "alerts-state.json",
                    config=alert_cfg,
                )
            elif (
                final_state == "stopped"
                and final_stop_reason in ("signal_interrupted", "duration_elapsed_resumable")
                and int(final_payload.get("open_positions", 0)) > 0
            ):
                open_cnt = int(final_payload.get("open_positions", 0))
                leg_word = "leg" if open_cnt == 1 else "legs"
                emit_alert(
                    severity="WARNING",
                    event="live_paper_interrupted_resumable",
                    title=f"Paper session paused — {strat_label}",
                    body=f"Session paused with {open_cnt} open {leg_word}. State is saved and resumable.",
                    details={
                        "stop_reason": final_stop_reason,
                        "session_id": session_id,
                        "fills_total": final_payload["fills_total"],
                        "open_positions": final_payload["open_positions"],
                    },
                    dedupe_key=f"live_paper_interrupted:{session_id}:{trade_date}",
                    cooldown_sec=60.0,
                    state_path=runtime_root / "alerts-state.json",
                    config=alert_cfg,
                )
        return final_payload
    finally:
        if stream is not None:
            stream.close()
        if old_sigint is not None:
            signal.signal(signal.SIGINT, old_sigint)
        if old_sigterm is not None:
            signal.signal(signal.SIGTERM, old_sigterm)
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        lock_fh.close()
