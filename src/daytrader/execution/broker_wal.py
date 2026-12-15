"""Durable single-writer Broker ACK Write-Ahead Log (WAL) with Rust bit-exact parity.

Matches `rust/crates/daytrader-core/src/broker_wal.rs`:
- `PRAGMA application_id = 0x44415442` ("DATB", distinct from paper WAL `0x44415452` "DATR")
- `PRAGMA user_version = 1` verified on open & read-only verify
- `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;`
- Exclusive single-writer advisory `flock` (`O_NOFOLLOW`, `0o600`)
- SHA-256 hash chain over canonical sorted-key JSON with integer fixed-point (`1e4`) prices
  so Python-written WALs verify cleanly with `daytrader-cli broker-wal-verify` (and vice versa).
- Separate `trade_filled_qty` and `reconciled_filled_qty` watermarks so late-arriving
  `BROKER_FILL` rows never double-count fills already observed via `BROKER_ORDER_RECONCILED`.
"""
from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import urllib.parse
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

BROKER_WAL_APPLICATION_ID = 0x44415442  # "DATB"
BROKER_WAL_USER_VERSION = 1

_ID_RE = re.compile(r"^[A-Za-z0-9_.:/@-]{1,128}$")
_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

ALLOWED_RESOLVED_STATUSES: Set[str] = {
    "OPEN",
    "PARTIALLY_FILLED",
    "FILLED",
    "CANCELLED",
    "REJECTED",
}

VALID_EVENT_KINDS: Set[str] = {
    "PLACE_DISPATCHED",
    "PLACE_DRY_RUN_BLOCKED",
    "PLACE_ACK",
    "PLACE_REJECTED",
    "PLACE_TRANSPORT_UNCERTAIN",
    "MODIFY_DISPATCHED",
    "MODIFY_ACK",
    "MODIFY_REJECTED",
    "MODIFY_TRANSPORT_UNCERTAIN",
    "CANCEL_DISPATCHED",
    "CANCEL_ACK",
    "CANCEL_REJECTED",
    "CANCEL_TRANSPORT_UNCERTAIN",
    "BROKER_ORDER_RECONCILED",
    "BROKER_FILL",
    "RECONCILE_SNAPSHOT",
    "VENUE_HALTED",
}

DISPATCH_EVENT_KINDS: Set[str] = {
    "PLACE_DISPATCHED",
    "MODIFY_DISPATCHED",
    "CANCEL_DISPATCHED",
}


class BrokerWalError(RuntimeError):
    """Raised on Broker ACK WAL lock, schema, provenance, or cryptographic chain failure."""


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _reject_floats(obj: Any) -> None:
    """Enforce integer fixed-point payloads (zero IEEE-754 formatting drift vs Rust)."""
    if isinstance(obj, float):
        raise BrokerWalError("Broker WAL payloads must use integer scaled prices, never floats")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise BrokerWalError("Broker WAL JSON keys must be strings")
            _reject_floats(v)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            _reject_floats(item)


def canonical_json(obj: Any) -> str:
    _reject_floats(obj)
    try:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise BrokerWalError(f"Non-serializable broker WAL JSON: {exc}") from None


def _valid_iso_date(s: str) -> bool:
    if not _ISO_DATE_RE.fullmatch(s):
        return False
    try:
        date.fromisoformat(s)
        return True
    except ValueError:
        return False


def _strict_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise BrokerWalError(f"Broker WAL field '{label}' must be an integer")
    return val


def _strict_opt_int(val: Any, label: str) -> Optional[int]:
    if val is None:
        return None
    return _strict_int(val, label)


def _strict_str(val: Any, label: str) -> str:
    if not isinstance(val, str) or not val.strip():
        raise BrokerWalError(f"Broker WAL field '{label}' must be a non-empty string")
    return val.strip()


def _strict_opt_str(val: Any, label: str) -> Optional[str]:
    if val is None:
        return None
    if not isinstance(val, str):
        raise BrokerWalError(f"Broker WAL optional field '{label}' must be a string or null")
    cleaned = val.strip()
    return cleaned if cleaned else None


def _strict_bool(val: Any, label: str) -> bool:
    if not isinstance(val, bool):
        raise BrokerWalError(f"Broker WAL field '{label}' must be a boolean")
    return val


def _compute_row_hash(
    *,
    previous: str,
    seq: int,
    event_id: str,
    ts_ns: int,
    kind: str,
    client_order_id: str,
    broker_order_id: Optional[str],
    payload_json: str,
) -> str:
    hash_input = {
        "broker_order_id": broker_order_id,
        "client_order_id": client_order_id,
        "event_id": event_id,
        "kind": kind,
        "payload": payload_json,
        "previous": previous,
        "seq": int(seq),
        "ts_ns": int(ts_ns),
    }
    return _sha256_hex(canonical_json(hash_input).encode("utf-8"))


@dataclass(frozen=True)
class BrokerWalSpec:
    session_id: str
    venue: str
    execution_mode: str
    policy_sha256: str
    trade_date: str
    version: int = 1

    def validate(self) -> None:
        if isinstance(self.version, bool) or not isinstance(self.version, int) or self.version != 1:
            raise BrokerWalError(f"Unsupported broker WAL version: {self.version!r}")
        if not isinstance(self.session_id, str) or not _ID_RE.fullmatch(self.session_id):
            raise BrokerWalError("Invalid broker WAL session_id")
        if self.venue != "kotak_neo_api_v2":
            raise BrokerWalError(f"Unsupported broker WAL venue: {self.venue!r}")
        if self.execution_mode not in ("dry_run", "live"):
            raise BrokerWalError(f"Invalid broker WAL execution_mode: {self.execution_mode!r}")
        if not isinstance(self.policy_sha256, str) or not _DIGEST_RE.fullmatch(self.policy_sha256):
            raise BrokerWalError("Invalid broker WAL policy_sha256")
        if not isinstance(self.trade_date, str) or not _valid_iso_date(self.trade_date):
            raise BrokerWalError(f"Invalid broker WAL trade_date: {self.trade_date!r}")

    def to_dict(self) -> Dict[str, Any]:
        return {
            "execution_mode": self.execution_mode,
            "policy_sha256": self.policy_sha256,
            "session_id": self.session_id,
            "trade_date": self.trade_date,
            "venue": self.venue,
            "version": int(self.version),
        }

    @classmethod
    def from_dict(cls, raw: Any) -> "BrokerWalSpec":
        if not isinstance(raw, Mapping):
            raise BrokerWalError("Broker WAL spec must be a JSON object")
        allowed = {"version", "session_id", "venue", "execution_mode", "policy_sha256", "trade_date"}
        keys = set(raw.keys())
        extra = keys - allowed
        missing = allowed - keys
        if extra:
            raise BrokerWalError(f"Unexpected broker WAL spec fields: {sorted(extra)}")
        if missing:
            raise BrokerWalError(f"Missing broker WAL spec fields: {sorted(missing)}")
        spec = cls(
            version=_strict_int(raw["version"], "version"),
            session_id=_strict_str(raw["session_id"], "session_id"),
            venue=_strict_str(raw["venue"], "venue"),
            execution_mode=_strict_str(raw["execution_mode"], "execution_mode"),
            policy_sha256=_strict_str(raw["policy_sha256"], "policy_sha256"),
            trade_date=_strict_str(raw["trade_date"], "trade_date"),
        )
        spec.validate()
        return spec


@dataclass
class BrokerOrderState:
    client_order_id: str
    idempotency_tag: str
    broker_order_id: Optional[str]
    instrument_id: str
    kotak_segment: str
    kotak_symbol: str
    side: str
    initial_qty: int
    qty: int
    filled_qty: int
    trade_filled_qty: int
    reconciled_filled_qty: int
    initial_limit_price_scaled: int
    limit_price_scaled: int
    product: str
    reduce_only: bool
    has_protective_hedge: bool
    basket_id: Optional[str]
    status: str
    uncertain_op: Optional[str]
    last_ts_ns: int
    last_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "basket_id": self.basket_id,
            "broker_order_id": self.broker_order_id,
            "client_order_id": self.client_order_id,
            "filled_qty": self.filled_qty,
            "has_protective_hedge": self.has_protective_hedge,
            "idempotency_tag": self.idempotency_tag,
            "initial_limit_price_scaled": self.initial_limit_price_scaled,
            "initial_qty": self.initial_qty,
            "instrument_id": self.instrument_id,
            "kotak_segment": self.kotak_segment,
            "kotak_symbol": self.kotak_symbol,
            "last_reason": self.last_reason,
            "last_ts_ns": self.last_ts_ns,
            "limit_price_scaled": self.limit_price_scaled,
            "product": self.product,
            "qty": self.qty,
            "reconciled_filled_qty": self.reconciled_filled_qty,
            "reduce_only": self.reduce_only,
            "side": self.side,
            "status": self.status,
            "trade_filled_qty": self.trade_filled_qty,
            "uncertain_op": self.uncertain_op,
        }


class _BrokerStateReconstructor:
    def __init__(self) -> None:
        self.orders: Dict[str, BrokerOrderState] = {}
        self.uncertain_ops: Dict[str, Set[str]] = {}
        self.seen_trade_ids: Set[str] = set()
        self.fills_total: int = 0
        self.net_positions: Dict[str, int] = {}
        self.halted: bool = False
        self.halt_reason: Optional[str] = None

    def _sync_uncertain_op(self, cid: str) -> None:
        ord_st = self.orders.get(cid)
        if ord_st is None:
            return
        ops = self.uncertain_ops.get(cid)
        ord_st.uncertain_op = min(ops) if ops else None

    def _apply_position_delta(self, instrument_id: str, side: str, delta: int) -> None:
        if delta <= 0:
            return
        signed = delta if side == "BUY" else -delta
        nxt = self.net_positions.get(instrument_id, 0) + signed
        if nxt == 0:
            self.net_positions.pop(instrument_id, None)
        else:
            self.net_positions[instrument_id] = nxt

    def apply(
        self,
        ts_ns: int,
        kind: str,
        client_order_id: str,
        broker_order_id: Optional[str],
        payload: Any,
    ) -> None:
        if not isinstance(payload, Mapping):
            raise BrokerWalError(f"Broker WAL payload for {kind} must be a JSON object")

        clean_bid = _strict_opt_str(broker_order_id, "broker_order_id")

        if kind == "PLACE_DISPATCHED":
            if client_order_id in self.orders:
                raise BrokerWalError(f"Duplicate PLACE_DISPATCHED for {client_order_id}")
            side = _strict_str(payload.get("side"), "side")
            if side not in ("BUY", "SELL"):
                raise BrokerWalError(f"Invalid PLACE_DISPATCHED side: {side}")
            qty = _strict_int(payload.get("qty"), "qty")
            if qty <= 0:
                raise BrokerWalError(f"Invalid PLACE_DISPATCHED qty: {qty}")
            limit_px = _strict_int(payload.get("limit_price_scaled"), "limit_price_scaled")
            if limit_px <= 0:
                raise BrokerWalError(f"Invalid PLACE_DISPATCHED limit_price_scaled: {limit_px}")
            inst_id = _strict_str(payload.get("instrument_id"), "instrument_id")
            reduce_only = _strict_bool(payload.get("reduce_only", False), "reduce_only")
            has_hedge = _strict_bool(payload.get("has_protective_hedge", False), "has_protective_hedge")

            self.orders[client_order_id] = BrokerOrderState(
                client_order_id=client_order_id,
                idempotency_tag=_strict_opt_str(payload.get("idempotency_tag"), "idempotency_tag") or "",
                broker_order_id=clean_bid,
                instrument_id=inst_id,
                kotak_segment=_strict_opt_str(payload.get("kotak_segment"), "kotak_segment") or "",
                kotak_symbol=_strict_opt_str(payload.get("kotak_symbol"), "kotak_symbol") or "",
                side=side,
                initial_qty=qty,
                qty=qty,
                filled_qty=0,
                trade_filled_qty=0,
                reconciled_filled_qty=0,
                initial_limit_price_scaled=limit_px,
                limit_price_scaled=limit_px,
                product=_strict_opt_str(payload.get("product"), "product") or "",
                reduce_only=reduce_only,
                has_protective_hedge=has_hedge,
                basket_id=_strict_opt_str(payload.get("basket_id"), "basket_id"),
                status="DISPATCHED_UNCERTAIN",
                uncertain_op="PLACE",
                last_ts_ns=ts_ns,
                last_reason=None,
            )
            self.uncertain_ops.setdefault(client_order_id, set()).add("PLACE")
            return

        if kind == "RECONCILE_SNAPSHOT":
            return

        if kind == "VENUE_HALTED":
            self.halted = True
            self.halt_reason = _strict_opt_str(payload.get("reason"), "reason")
            return

        ord_st = self.orders.get(client_order_id)
        if ord_st is None:
            raise BrokerWalError(f"{kind} for unknown client_order_id={client_order_id}")

        if kind == "PLACE_DRY_RUN_BLOCKED":
            ord_st.status = "DRY_RUN_BLOCKED"
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.pop(client_order_id, None)
            self._sync_uncertain_op(client_order_id)
        elif kind == "PLACE_ACK":
            oid = clean_bid or _strict_opt_str(payload.get("broker_order_id"), "broker_order_id")
            if not oid:
                raise BrokerWalError(f"PLACE_ACK missing broker_order_id for {client_order_id}")
            ord_st.broker_order_id = oid
            ord_st.status = "OPEN"
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = None
            if client_order_id in self.uncertain_ops:
                self.uncertain_ops[client_order_id].discard("PLACE")
            self._sync_uncertain_op(client_order_id)
        elif kind == "PLACE_REJECTED":
            if clean_bid:
                ord_st.broker_order_id = clean_bid
            ord_st.status = "REJECTED"
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.pop(client_order_id, None)
            self._sync_uncertain_op(client_order_id)
        elif kind == "PLACE_TRANSPORT_UNCERTAIN":
            ord_st.status = "DISPATCHED_UNCERTAIN"
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.setdefault(client_order_id, set()).add("PLACE")
            self._sync_uncertain_op(client_order_id)
        elif kind == "MODIFY_DISPATCHED":
            ord_st.last_ts_ns = ts_ns
            self.uncertain_ops.setdefault(client_order_id, set()).add("MODIFY")
            self._sync_uncertain_op(client_order_id)
        elif kind == "MODIFY_ACK":
            new_px = _strict_opt_int(payload.get("new_limit_price_scaled"), "new_limit_price_scaled") or 0
            if new_px > 0:
                ord_st.limit_price_scaled = new_px
            new_qty = _strict_opt_int(payload.get("new_qty"), "new_qty") or 0
            if new_qty > 0:
                if new_qty < ord_st.filled_qty:
                    raise BrokerWalError(
                        f"MODIFY_ACK new_qty={new_qty} < filled_qty={ord_st.filled_qty}"
                    )
                ord_st.qty = new_qty
            ord_st.last_ts_ns = ts_ns
            if client_order_id in self.uncertain_ops:
                self.uncertain_ops[client_order_id].discard("MODIFY")
            self._sync_uncertain_op(client_order_id)
        elif kind == "MODIFY_REJECTED":
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            if client_order_id in self.uncertain_ops:
                self.uncertain_ops[client_order_id].discard("MODIFY")
            self._sync_uncertain_op(client_order_id)
        elif kind == "MODIFY_TRANSPORT_UNCERTAIN":
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.setdefault(client_order_id, set()).add("MODIFY")
            self._sync_uncertain_op(client_order_id)
        elif kind == "CANCEL_DISPATCHED":
            ord_st.last_ts_ns = ts_ns
            self.uncertain_ops.setdefault(client_order_id, set()).add("CANCEL")
            self._sync_uncertain_op(client_order_id)
        elif kind == "CANCEL_ACK":
            ord_st.status = "CANCELLED"
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.pop(client_order_id, None)
            self._sync_uncertain_op(client_order_id)
        elif kind == "CANCEL_REJECTED":
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            if client_order_id in self.uncertain_ops:
                self.uncertain_ops[client_order_id].discard("CANCEL")
            self._sync_uncertain_op(client_order_id)
        elif kind == "CANCEL_TRANSPORT_UNCERTAIN":
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.setdefault(client_order_id, set()).add("CANCEL")
            self._sync_uncertain_op(client_order_id)
        elif kind == "BROKER_ORDER_RECONCILED":
            resolved = _strict_str(payload.get("resolved_status"), "resolved_status")
            if resolved not in ALLOWED_RESOLVED_STATUSES:
                raise BrokerWalError(f"BROKER_ORDER_RECONCILED invalid resolved_status={resolved}")
            reported_qty = _strict_opt_int(payload.get("qty"), "qty")
            if reported_qty is not None:
                if reported_qty <= 0 or reported_qty < ord_st.filled_qty:
                    raise BrokerWalError(
                        f"BROKER_ORDER_RECONCILED invalid qty={reported_qty} (filled={ord_st.filled_qty})"
                    )
                ord_st.qty = reported_qty
            reported_filled = _strict_opt_int(payload.get("filled_qty"), "filled_qty")
            reported_filled_val = 0 if reported_filled is None else reported_filled
            if reported_filled_val < 0:
                raise BrokerWalError(f"BROKER_ORDER_RECONCILED negative filled_qty={reported_filled_val}")
            if reported_filled_val > ord_st.qty:
                raise BrokerWalError(
                    f"BROKER_ORDER_RECONCILED overfill on {client_order_id}: {reported_filled_val} > {ord_st.qty}"
                )
            oid = clean_bid or _strict_opt_str(payload.get("broker_order_id"), "broker_order_id")
            if oid:
                ord_st.broker_order_id = oid
            prev_effective = ord_st.filled_qty
            if reported_filled_val > ord_st.reconciled_filled_qty:
                ord_st.reconciled_filled_qty = reported_filled_val
            new_effective = max(ord_st.trade_filled_qty, ord_st.reconciled_filled_qty)
            ord_st.filled_qty = new_effective
            self._apply_position_delta(ord_st.instrument_id, ord_st.side, new_effective - prev_effective)
            reported_px = _strict_opt_int(payload.get("limit_price_scaled"), "limit_price_scaled") or 0
            if reported_px > 0:
                ord_st.limit_price_scaled = reported_px
            ord_st.status = resolved
            ord_st.last_ts_ns = ts_ns
            ord_st.last_reason = _strict_opt_str(payload.get("reason"), "reason")
            self.uncertain_ops.pop(client_order_id, None)
            self._sync_uncertain_op(client_order_id)
        elif kind == "BROKER_FILL":
            trade_id = _strict_str(payload.get("trade_id"), "trade_id")
            fill_qty = _strict_int(payload.get("fill_qty"), "fill_qty")
            if fill_qty <= 0:
                raise BrokerWalError(f"BROKER_FILL non-positive fill_qty={fill_qty}")
            if trade_id in self.seen_trade_ids:
                return
            next_trade_filled = ord_st.trade_filled_qty + fill_qty
            if next_trade_filled > ord_st.qty:
                raise BrokerWalError(
                    f"BROKER_FILL overfill on {client_order_id}: {ord_st.trade_filled_qty}+{fill_qty}>{ord_st.qty}"
                )
            self.seen_trade_ids.add(trade_id)
            prev_effective = ord_st.filled_qty
            ord_st.trade_filled_qty = next_trade_filled
            new_effective = max(ord_st.trade_filled_qty, ord_st.reconciled_filled_qty)
            ord_st.filled_qty = new_effective
            self._apply_position_delta(ord_st.instrument_id, ord_st.side, new_effective - prev_effective)
            if ord_st.filled_qty == ord_st.qty:
                ord_st.status = "FILLED"
                self.uncertain_ops.pop(client_order_id, None)
            elif ord_st.status in ("OPEN", "DISPATCHED_UNCERTAIN"):
                ord_st.status = "PARTIALLY_FILLED"
                if client_order_id in self.uncertain_ops:
                    self.uncertain_ops[client_order_id].discard("PLACE")
            if clean_bid and not ord_st.broker_order_id:
                ord_st.broker_order_id = clean_bid
            self.fills_total += 1
            ord_st.last_ts_ns = ts_ns
            self._sync_uncertain_op(client_order_id)
        else:
            raise BrokerWalError(f"Unknown broker WAL event kind: {kind}")

    def summary(
        self,
        *,
        spec: BrokerWalSpec,
        spec_hash: str,
        last_seq: int,
        head_hash: str,
    ) -> Dict[str, Any]:
        uncertain = sorted(
            cid
            for cid, o in self.orders.items()
            if o.uncertain_op is not None or o.status == "DISPATCHED_UNCERTAIN"
        )
        active = sum(
            1
            for o in self.orders.values()
            if o.status in ("OPEN", "PARTIALLY_FILLED", "DISPATCHED_UNCERTAIN")
        )
        return {
            "active_orders": active,
            "fills_total": self.fills_total,
            "halt_reason": self.halt_reason,
            "halted": self.halted,
            "head_hash": head_hash,
            "last_seq": last_seq,
            "net_positions": dict(sorted(self.net_positions.items())),
            "orders": {cid: self.orders[cid].to_dict() for cid in sorted(self.orders.keys())},
            "orders_total": len(self.orders),
            "spec": spec.to_dict(),
            "spec_hash": spec_hash,
            "uncertain_orders": uncertain,
        }


class BrokerAckJournal:
    """Single-writer FULL-synchronous SQLite Broker ACK WAL (Rust-compatible)."""

    def __init__(self, path: Path, spec: BrokerWalSpec) -> None:
        spec.validate()
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.spec = spec
        self._poisoned = False
        self._closed = False
        self._lock_fd: Optional[int] = None
        self._conn: Optional[sqlite3.Connection] = None

        lock_path = self.path.with_suffix(".lock")
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(lock_path), flags, 0o600)
        except OSError as exc:
            raise BrokerWalError(f"Cannot open broker WAL lock: {exc}") from None
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise BrokerWalError("Broker WAL lock unavailable; only one writer is allowed") from None
        self._lock_fd = fd

        try:
            conn = sqlite3.connect(str(self.path), timeout=0.0, isolation_level=None)
            self._conn = conn
            conn.execute("PRAGMA busy_timeout=0;")
            app_id = int(conn.execute("PRAGMA application_id;").fetchone()[0])
            user_version = int(conn.execute("PRAGMA user_version;").fetchone()[0])
            tables = int(
                conn.execute(
                    "SELECT count(*) FROM sqlite_master WHERE type='table'"
                ).fetchone()[0]
            )
            if app_id != BROKER_WAL_APPLICATION_ID and (app_id != 0 or tables != 0):
                raise BrokerWalError(f"Not a broker ACK WAL database (application_id={app_id})")
            if tables > 0 and user_version != BROKER_WAL_USER_VERSION:
                raise BrokerWalError(
                    f"Unsupported broker WAL user_version={user_version} (expected {BROKER_WAL_USER_VERSION})"
                )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=FULL;")
            conn.execute("PRAGMA wal_autocheckpoint=1000;")
            integrity = str(conn.execute("PRAGMA integrity_check;").fetchone()[0])
            if integrity != "ok":
                raise BrokerWalError("Broker WAL integrity check failed")

            spec_json = canonical_json(spec.to_dict())
            spec_hash = _sha256_hex(spec_json.encode("utf-8"))
            self.spec_hash = spec_hash

            if tables == 0:
                conn.execute("BEGIN IMMEDIATE;")
                try:
                    conn.execute(
                        "CREATE TABLE broker_run("
                        "id INTEGER PRIMARY KEY CHECK(id=1),"
                        "spec_json TEXT NOT NULL,"
                        "spec_hash TEXT NOT NULL,"
                        "last_seq INTEGER NOT NULL,"
                        "last_hash TEXT NOT NULL) STRICT"
                    )
                    conn.execute(
                        "CREATE TABLE broker_events("
                        "seq INTEGER PRIMARY KEY,"
                        "event_id TEXT NOT NULL UNIQUE,"
                        "ts_ns INTEGER NOT NULL,"
                        "kind TEXT NOT NULL,"
                        "client_order_id TEXT NOT NULL,"
                        "broker_order_id TEXT,"
                        "payload_json TEXT NOT NULL,"
                        "previous_hash TEXT NOT NULL,"
                        "row_hash TEXT NOT NULL) STRICT"
                    )
                    conn.execute(f"PRAGMA application_id={BROKER_WAL_APPLICATION_ID};")
                    conn.execute(f"PRAGMA user_version={BROKER_WAL_USER_VERSION};")
                    conn.execute(
                        "INSERT INTO broker_run VALUES(1, ?, ?, 0, ?)",
                        (spec_json, spec_hash, spec_hash),
                    )
                    conn.execute("COMMIT;")
                except BaseException:
                    conn.execute("ROLLBACK;")
                    raise

            row = conn.execute(
                "SELECT spec_json, spec_hash, last_seq, last_hash FROM broker_run WHERE id=1"
            ).fetchone()
            if row is None:
                raise BrokerWalError("Broker WAL missing broker_run header row")
            stored_json, stored_hash, head_seq, head_hash = row
            if stored_json != spec_json or stored_hash != spec_hash:
                raise BrokerWalError("Broker WAL specification provenance changed")

            self._seq = 0
            self._head = spec_hash
            self._state = _BrokerStateReconstructor()
            for r in conn.execute(
                "SELECT seq, event_id, ts_ns, kind, client_order_id, broker_order_id, "
                "payload_json, previous_hash, row_hash FROM broker_events ORDER BY seq"
            ):
                n, event_id, ts_ns, kind, cid, bid, payload_json, prev_h, row_h = r
                if kind not in VALID_EVENT_KINDS:
                    raise BrokerWalError(f"Unknown broker WAL event kind: {kind}")
                expected = _compute_row_hash(
                    previous=self._head,
                    seq=int(n),
                    event_id=str(event_id),
                    ts_ns=int(ts_ns),
                    kind=str(kind),
                    client_order_id=str(cid),
                    broker_order_id=bid if bid is None else str(bid),
                    payload_json=str(payload_json),
                )
                if int(n) != self._seq + 1 or str(prev_h) != self._head or expected != str(row_h):
                    raise BrokerWalError(f"Broker WAL hash/sequence mismatch at seq={n}")
                payload = json.loads(str(payload_json))
                _reject_floats(payload)
                self._state.apply(
                    int(ts_ns),
                    str(kind),
                    str(cid),
                    bid if bid is None else str(bid),
                    payload,
                )
                self._seq = int(n)
                self._head = str(row_h)

            if self._seq != int(head_seq) or self._head != str(head_hash):
                raise BrokerWalError("Broker WAL committed tail is missing or changed")
        except BrokerWalError:
            self.close()
            raise
        except (sqlite3.Error, json.JSONDecodeError, ValueError, TypeError, KeyError, OSError) as exc:
            self.close()
            raise BrokerWalError(f"Broker WAL open/recovery error: {exc}") from None
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> "BrokerAckJournal":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        if self._lock_fd is not None:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                os.close(self._lock_fd)
            except Exception:
                pass
            self._lock_fd = None
        self._closed = True

    def checkpoint_wal(self) -> None:
        if self._closed or self._conn is None or self._poisoned:
            raise BrokerWalError("Cannot checkpoint closed or poisoned broker WAL")
        try:
            self._conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
        except sqlite3.Error as exc:
            raise BrokerWalError(f"Broker WAL checkpoint failed: {exc}") from None

    def recent_dispatch_timestamps_ns(self, since_ns: int) -> List[int]:
        if self._closed or self._conn is None or self._poisoned:
            raise BrokerWalError("Cannot query closed or poisoned broker WAL")
        try:
            rows = self._conn.execute(
                "SELECT ts_ns FROM broker_events WHERE ts_ns >= ? AND kind IN "
                "('PLACE_DISPATCHED', 'MODIFY_DISPATCHED', 'CANCEL_DISPATCHED') ORDER BY seq",
                (int(since_ns),),
            ).fetchall()
            return [int(r[0]) for r in rows]
        except sqlite3.Error as exc:
            raise BrokerWalError(f"Broker WAL dispatch history query failed: {exc}") from None

    def append(
        self,
        *,
        event_id: str,
        ts_ns: int,
        kind: str,
        client_order_id: str,
        payload: Mapping[str, Any],
        broker_order_id: Optional[str] = None,
    ) -> Tuple[int, str, bool]:
        if self._closed or self._conn is None:
            raise BrokerWalError("Broker WAL is closed")
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned after a failed commit; reopen and recover")
        if not isinstance(event_id, str) or not _ID_RE.fullmatch(event_id):
            raise BrokerWalError("Invalid broker WAL event_id")
        if not isinstance(client_order_id, str) or not _ID_RE.fullmatch(client_order_id):
            raise BrokerWalError("Invalid broker WAL client_order_id")
        if isinstance(ts_ns, bool) or not isinstance(ts_ns, int) or ts_ns <= 0:
            raise BrokerWalError("Invalid broker WAL ts_ns")
        if kind not in VALID_EVENT_KINDS:
            raise BrokerWalError(f"Unknown broker WAL event kind: {kind}")
        if not isinstance(payload, Mapping):
            raise BrokerWalError("Broker WAL payload must be a mapping")

        clean_bid = _strict_opt_str(broker_order_id, "broker_order_id")
        payload_json = canonical_json(dict(payload))

        try:
            dup = self._conn.execute(
                "SELECT seq, ts_ns, kind, client_order_id, broker_order_id, payload_json, row_hash "
                "FROM broker_events WHERE event_id=?",
                (event_id,),
            ).fetchone()
        except sqlite3.Error as exc:
            raise BrokerWalError(f"Broker WAL duplicate check failed: {exc}") from None

        if dup is not None:
            old_seq, old_ts, old_kind, old_cid, old_bid, old_payload, old_hash = dup
            if (
                int(old_ts) != ts_ns
                or str(old_kind) != kind
                or str(old_cid) != client_order_id
                or old_bid != clean_bid
                or str(old_payload) != payload_json
            ):
                raise BrokerWalError(f"Conflicting duplicate broker WAL event_id={event_id}")
            return int(old_seq), str(old_hash), True

        next_seq = self._seq + 1
        try:
            self._conn.execute("BEGIN IMMEDIATE;")
            db_seq, db_head = self._conn.execute(
                "SELECT last_seq, last_hash FROM broker_run WHERE id=1"
            ).fetchone()
            if int(db_seq) != self._seq or str(db_head) != self._head:
                self._poisoned = True
                raise BrokerWalError("Broker WAL modified outside its single writer")

            self._poisoned = True
            self._state.apply(ts_ns, kind, client_order_id, clean_bid, payload)
            r_hash = _compute_row_hash(
                previous=self._head,
                seq=next_seq,
                event_id=event_id,
                ts_ns=ts_ns,
                kind=kind,
                client_order_id=client_order_id,
                broker_order_id=clean_bid,
                payload_json=payload_json,
            )
            self._conn.execute(
                "INSERT INTO broker_events VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    next_seq,
                    event_id,
                    ts_ns,
                    kind,
                    client_order_id,
                    clean_bid,
                    payload_json,
                    self._head,
                    r_hash,
                ),
            )
            self._conn.execute(
                "UPDATE broker_run SET last_seq=?, last_hash=? WHERE id=1",
                (next_seq, r_hash),
            )
            self._conn.execute("COMMIT;")
            self._seq = next_seq
            self._head = r_hash
            self._poisoned = False
            return next_seq, r_hash, False
        except BrokerWalError:
            try:
                self._conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        except sqlite3.Error as exc:
            try:
                self._conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise BrokerWalError(f"Broker WAL commit failed: {exc}") from None
        except BaseException:
            try:
                self._conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise

    @property
    def last_seq(self) -> int:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return self._seq

    def has_seen_trade_id(self, trade_id: str) -> bool:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return trade_id.strip() in self._state.seen_trade_ids

    @property
    def orders(self) -> Dict[str, BrokerOrderState]:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return {cid: dataclasses.replace(st) for cid, st in self._state.orders.items()}

    def get_order(self, client_order_id: str) -> Optional[BrokerOrderState]:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        st = self._state.orders.get(client_order_id)
        return dataclasses.replace(st) if st is not None else None

    @property
    def net_positions(self) -> Dict[str, int]:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return dict(self._state.net_positions)

    @property
    def halted(self) -> bool:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return self._state.halted

    @property
    def uncertain_orders(self) -> List[str]:
        if self._poisoned:
            raise BrokerWalError("Broker WAL is poisoned")
        return sorted(
            cid
            for cid, o in self._state.orders.items()
            if o.uncertain_op is not None or o.status == "DISPATCHED_UNCERTAIN"
        )

    def summary(self) -> Dict[str, Any]:
        if self._poisoned:
            raise BrokerWalError("Uncommitted broker WAL state cannot be reported")
        return self._state.summary(
            spec=self.spec,
            spec_hash=self.spec_hash,
            last_seq=self._seq,
            head_hash=self._head,
        )

    @classmethod
    def verify_existing(cls, path: Path) -> Dict[str, Any]:
        """Strictly read-only cryptographic verification of an existing Broker ACK WAL."""
        p = Path(path)
        if not p.is_file():
            raise BrokerWalError(f"Broker WAL database does not exist: {p}")
        uri = f"file:{urllib.parse.quote(str(p.resolve()))}?mode=ro"
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=0.0)
            conn.execute("PRAGMA busy_timeout=0;")
            app_id = int(conn.execute("PRAGMA application_id;").fetchone()[0])
            if app_id != BROKER_WAL_APPLICATION_ID:
                raise BrokerWalError(f"Not a broker ACK WAL database (application_id={app_id})")
            user_version = int(conn.execute("PRAGMA user_version;").fetchone()[0])
            if user_version != BROKER_WAL_USER_VERSION:
                raise BrokerWalError(
                    f"Unsupported broker WAL user_version={user_version} (expected {BROKER_WAL_USER_VERSION})"
                )
            integrity = str(conn.execute("PRAGMA integrity_check;").fetchone()[0])
            if integrity != "ok":
                raise BrokerWalError("Broker WAL integrity check failed")
            row = conn.execute(
                "SELECT spec_json, spec_hash, last_seq, last_hash FROM broker_run WHERE id=1"
            ).fetchone()
            if row is None:
                raise BrokerWalError("Broker WAL missing broker_run row")
            stored_json, stored_hash, head_seq, head_hash = row
            spec = BrokerWalSpec.from_dict(json.loads(str(stored_json)))
            canon_spec = canonical_json(spec.to_dict())
            spec_hash = _sha256_hex(canon_spec.encode("utf-8"))
            if str(stored_json) != canon_spec or str(stored_hash) != spec_hash:
                raise BrokerWalError("Broker WAL spec hash mismatch")

            seq = 0
            head = spec_hash
            state = _BrokerStateReconstructor()
            for r in conn.execute(
                "SELECT seq, event_id, ts_ns, kind, client_order_id, broker_order_id, "
                "payload_json, previous_hash, row_hash FROM broker_events ORDER BY seq"
            ):
                n, event_id, ts_ns, kind, cid, bid, payload_json, prev_h, row_h = r
                if kind not in VALID_EVENT_KINDS:
                    raise BrokerWalError(f"Unknown broker WAL event kind: {kind}")
                expected = _compute_row_hash(
                    previous=head,
                    seq=int(n),
                    event_id=str(event_id),
                    ts_ns=int(ts_ns),
                    kind=str(kind),
                    client_order_id=str(cid),
                    broker_order_id=bid if bid is None else str(bid),
                    payload_json=str(payload_json),
                )
                if int(n) != seq + 1 or str(prev_h) != head or expected != str(row_h):
                    raise BrokerWalError(f"Broker WAL hash/sequence mismatch at seq={n}")
                payload = json.loads(str(payload_json))
                _reject_floats(payload)
                state.apply(
                    int(ts_ns),
                    str(kind),
                    str(cid),
                    bid if bid is None else str(bid),
                    payload,
                )
                seq = int(n)
                head = str(row_h)

            if seq != int(head_seq) or head != str(head_hash):
                raise BrokerWalError("Broker WAL committed tail mismatch")
            return state.summary(spec=spec, spec_hash=spec_hash, last_seq=seq, head_hash=head)
        except BrokerWalError:
            raise
        except (sqlite3.Error, json.JSONDecodeError, ValueError, TypeError, KeyError, OSError) as exc:
            raise BrokerWalError(f"Broker WAL verification failed: {exc}") from None
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
