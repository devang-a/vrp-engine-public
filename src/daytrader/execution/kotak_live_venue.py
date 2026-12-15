"""Paper-gated Kotak Neo Trade API v2 live execution adapter with Broker ACK WAL durability.

Hard safety invariants:
1. Strictly gated behind a fail-closed 4-key live execution interlock (`policy.mode == "live"` +
   `policy.live_execution_enabled is True`, explicit `LiveArmingConfig` with strict booleans,
   `completed_soak_cycles >= 4`, owner approval, verified SEBI static IP, matching runtime
   `DAYTRADER_LIVE_ARM_TOKEN`, `execution_mode == "live"`, and mandatory valid `runtime_root`
   with `emergency-halt.json` clear).
2. In default `execution_mode="dry_run"` (or whenever `config/policy.json` is `paper_only`),
   ZERO HTTP order-write requests can ever be transmitted to Kotak Neo.
3. `KotakNeoClient` remains 100% read-only; live HTTP order-write endpoints exist exclusively
   behind this venue's interlock and reuse Kotak's no-redirect HTTPS allowlist and header guards.
4. Enforces SEBI April 2026 & NSE invariants inside the venue as defense-in-depth:
   - `<= 8` orders/sec and `<= max_orders_per_minute` sliding-window rate limits (seeded from WAL)
   - Zero `MARKET` or `SL-M` orders (`LIMIT` / `SL_LIMIT` only, strictly positive tick-aligned)
   - `NRML` for `nse_fo`/`bse_fo`, `MIS` for `nse_cm`/`bse_cm`
   - `trade_date` match, `session_open_ist` (`09:15:00`) open gate, and `15:10:00 IST` entry cutoff
   - Strict `reduce_only` open-position + pending-reduce bounds (never opens/reverses a position)
   - Defined-risk BUY-before-SELL (accounting for resting long-wing exits) &
     SHORT-cover-before-BUY-wing-release option condor guards across BOTH `place_order` and `modify_order`
   - Pre-dispatch auth/interlock checks + commit-before-send WAL durability + crash-recovery
     broker reconciliation blocking new entries while any `DISPATCHED_UNCERTAIN` order exists.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import re
import time
import urllib.parse
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Mapping, Optional, Tuple

from daytrader.core.clock import IST, NS_PER_SEC
from daytrader.domain.instruments import Instrument, InstrumentRegistry, ProductType, Segment
from daytrader.execution.broker_wal import BrokerAckJournal, BrokerOrderState
from daytrader.execution.kotak_neo import (
    KOTAK_NEO_FIN_KEY,
    KotakAPIError,
    KotakAuthError,
    KotakNeoClient,
    KotakSafetyError,
    KotakTransportError,
    TransportFn,
    _default_transport,
    _parse_int_opt,
    _safe_float,
    _safe_json_loads,
    _validate_header_token,
    _validate_kotak_base_url,
    _validate_product_for_segment,
    normalize_kotak_positions,
)

LIVE_ARM_ENV_VAR = "DAYTRADER_LIVE_ARM_TOKEN"
MIN_REQUIRED_SOAK_CYCLES = 4
MIN_ARM_TOKEN_LEN = 16
_PRICE_SCALE = 10_000
_HMS_RE = re.compile(r"^\d{2}:\d{2}:\d{2}$")
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.:/@-]+$")
_MISSING_SENTINELS = ("", "--", "NA", "N/A")


class LiveExecutionBlockedError(KotakSafetyError):
    """Raised whenever any live-execution safety gate or pre-trade firewall rejects a write."""


@dataclass(frozen=True)
class LiveArmingConfig:
    """Explicit multi-factor arming gate required before `execution_mode='live'` can dispatch."""

    live_armed: bool = False
    owner_explicit_approval: bool = False
    sebi_static_ip_verified: bool = False
    completed_soak_cycles: int = 0
    arm_token: str = ""

    def __repr__(self) -> str:
        return (
            f"LiveArmingConfig(live_armed={self.live_armed}, "
            f"owner_explicit_approval={self.owner_explicit_approval}, "
            f"sebi_static_ip_verified={self.sebi_static_ip_verified}, "
            f"completed_soak_cycles={self.completed_soak_cycles}, "
            f"arm_token_present={bool(self.arm_token)})"
        )


@dataclass(frozen=True)
class KotakLiveOrderRequest:
    """Validated order intent routed to `KotakNeoLiveVenue`."""

    client_order_id: str
    instrument_id: str
    side: str  # "BUY" | "SELL"
    qty: int
    order_type: str  # "LIMIT" | "SL_LIMIT" (MARKET/SL-M unconditionally blocked)
    limit_price_inr: float
    product: ProductType
    trigger_price_inr: Optional[float] = None
    reduce_only: bool = False
    has_protective_hedge: bool = False
    is_emergency_flatten: bool = False
    basket_id: Optional[str] = None
    tag: str = ""


def _inr_to_scaled_strict(price_inr: float, label: str) -> int:
    if isinstance(price_inr, bool) or not isinstance(price_inr, (int, float)):
        raise LiveExecutionBlockedError(f"{label} must be numeric")
    if not math.isfinite(float(price_inr)) or float(price_inr) <= 0.0:
        raise LiveExecutionBlockedError(f"{label} must be finite and strictly positive")
    dec = (Decimal(str(float(price_inr))) * Decimal(_PRICE_SCALE)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    val = int(dec)
    if val <= 0:
        raise LiveExecutionBlockedError(f"{label} scaled value must be positive")
    return val


def _check_tick_alignment(price_scaled: int, tick_size_inr: float, label: str) -> None:
    tick_scaled = _inr_to_scaled_strict(tick_size_inr, "tick_size")
    if price_scaled % tick_scaled != 0:
        raise LiveExecutionBlockedError(
            f"{label}={price_scaled / _PRICE_SCALE:.4f} is not aligned to tick_size={tick_size_inr:.4f}"
        )


def _format_kotak_price(price_scaled: int) -> str:
    if price_scaled % 100 == 0:
        return f"{price_scaled / _PRICE_SCALE:.2f}"
    return f"{price_scaled / _PRICE_SCALE:.4f}".rstrip("0").rstrip(".")


def compute_idempotency_tag(session_id: str, client_order_id: str) -> str:
    """Deterministic 18-char uppercase ASCII alphanumeric Kotak `tag` (<= 20 char broker cap)."""
    digest = hashlib.sha256(f"{session_id}:{client_order_id}".encode("utf-8")).hexdigest().upper()
    return f"DT{digest[:16]}"


def _validate_policy_sebi_invariants(policy: Mapping[str, Any]) -> Tuple[int, int, str, str, int]:
    sebi = policy.get("sebi_and_session")
    if not isinstance(sebi, Mapping):
        raise LiveExecutionBlockedError("Policy missing sebi_and_session section")
    max_ops = sebi.get("max_orders_per_second")
    max_opm = sebi.get("max_orders_per_minute")
    session_open = str(sebi.get("session_open_ist") or "09:15:00").strip()
    cutoff = str(sebi.get("no_new_entries_ist") or "").strip()
    hard_flatten = str(sebi.get("hard_flatten_ist") or "").strip()
    max_recon = sebi.get("max_consecutive_reconcile_mismatches", 2)

    if isinstance(max_ops, bool) or not isinstance(max_ops, int) or not (1 <= max_ops <= 8):
        raise LiveExecutionBlockedError(f"SEBI velocity cap violation: max_orders_per_second={max_ops!r}")
    if isinstance(max_opm, bool) or not isinstance(max_opm, int) or max_opm < 1:
        raise LiveExecutionBlockedError(f"SEBI velocity cap violation: max_orders_per_minute={max_opm!r}")
    if not _HMS_RE.fullmatch(session_open) or session_open >= "15:10:00":
        raise LiveExecutionBlockedError(f"Invalid session_open_ist={session_open!r}")
    if cutoff != "15:10:00":
        raise LiveExecutionBlockedError(f"NSE cutoff invariant violation: no_new_entries_ist={cutoff!r}")
    if hard_flatten != "15:12:00":
        raise LiveExecutionBlockedError(f"NSE flatten invariant violation: hard_flatten_ist={hard_flatten!r}")
    if isinstance(max_recon, bool) or not isinstance(max_recon, int) or max_recon < 1:
        raise LiveExecutionBlockedError(f"Invalid max_consecutive_reconcile_mismatches={max_recon!r}")

    books = policy.get("books")
    if not isinstance(books, Mapping):
        raise LiveExecutionBlockedError("Policy missing required books section")
    fno = books.get("index_fno")
    if not isinstance(fno, Mapping) or fno.get("require_defined_risk_hedges_for_shorts") is not True:
        raise LiveExecutionBlockedError(
            "Policy must explicitly set books.index_fno.require_defined_risk_hedges_for_shorts=true"
        )
    return max_ops, max_opm, session_open, cutoff, max_recon


def _emergency_halt_reason(runtime_root: Optional[Path]) -> Optional[str]:
    if runtime_root is None:
        return None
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


def _map_kotak_order_status(raw_status: str, filled_qty: int, qty: int) -> str:
    """Conservatively map Kotak/Omnesys order statuses without misclassifying live pending states."""
    s = re.sub(r"[\s_-]+", " ", (raw_status or "").strip().lower())
    # Non-terminal / pending / modify-or-cancel-rejected statuses MUST remain live/open.
    if (
        "pending" in s
        or s in (
            "open",
            "cancel rejected",
            "modify rejected",
            "not executed",
            "put order req received",
            "after market order req received",
            "modified",
            "partially filled",
            "partial fill",
            "partial",
        )
    ):
        if qty > 0 and filled_qty >= qty:
            return "FILLED"
        return "PARTIALLY_FILLED" if filled_qty > 0 else "OPEN"

    if s in ("complete", "completed", "filled", "traded", "executed") or (qty > 0 and filled_qty >= qty):
        return "FILLED"
    if s in ("rejected", "reject", "error"):
        return "REJECTED"
    if s in ("cancelled", "canceled", "cancel", "expired"):
        return "CANCELLED"
    return "PARTIALLY_FILLED" if filled_qty > 0 else "OPEN"


def _first_present_numeric(row: Mapping[str, Any], keys: Tuple[str, ...]) -> Optional[float]:
    for key in keys:
        if key not in row:
            continue
        val = row.get(key)
        if val is None or isinstance(val, bool):
            continue
        if isinstance(val, str) and val.strip() in _MISSING_SENTINELS:
            continue
        parsed = _safe_float(val, default=float("nan"))
        if math.isfinite(parsed):
            return parsed
    return None


class KotakNeoLiveVenue:
    """Paper-gated Kotak Neo v2 execution venue with commit-before-send Broker ACK WAL."""

    def __init__(
        self,
        *,
        client: KotakNeoClient,
        registry: InstrumentRegistry,
        wal: BrokerAckJournal,
        policy: Mapping[str, Any],
        execution_mode: str = "dry_run",
        arming: Optional[LiveArmingConfig] = None,
        runtime_root: Optional[Path] = None,
        transport: Optional[TransportFn] = None,
        clock_ns_fn: Optional[Callable[[], int]] = None,
        mono_sec_fn: Optional[Callable[[], float]] = None,
        env: Optional[Mapping[str, str]] = None,
        timeout: int = 15,
    ) -> None:
        if execution_mode not in ("dry_run", "live"):
            raise LiveExecutionBlockedError(f"Unsupported execution_mode: {execution_mode!r}")
        if wal.spec.execution_mode != execution_mode:
            raise LiveExecutionBlockedError(
                f"Broker WAL execution_mode ({wal.spec.execution_mode!r}) does not match "
                f"venue execution_mode ({execution_mode!r})"
            )

        max_ops, max_opm, session_open_ist, no_new_entries_ist, max_recon = (
            _validate_policy_sebi_invariants(policy)
        )

        self._client = client
        self._registry = registry
        self._wal = wal
        self._policy = dict(policy)
        self._execution_mode = execution_mode
        self._arming = arming or LiveArmingConfig()
        self._runtime_root = Path(runtime_root) if runtime_root is not None else None
        self._transport: TransportFn = _default_transport if transport is None else transport
        self._clock_ns = clock_ns_fn if clock_ns_fn is not None else time.time_ns
        self._mono_sec = mono_sec_fn if mono_sec_fn is not None else time.monotonic
        self._env: Mapping[str, str] = os.environ if env is None else env
        self._timeout = int(timeout)

        self._max_ops = min(8, max_ops)
        self._max_opm = max_opm
        self._session_open_ist = session_open_ist
        self._no_new_entries_ist = no_new_entries_ist
        self._max_recon_mismatches = max_recon
        self._consecutive_recon_mismatches = 0
        self._op_timestamps: Deque[float] = deque()
        self._event_seq = 0
        self._baseline_positions: Dict[str, int] = {}

        # Fail fast at construction if live mode was requested without satisfying the 4-key interlock.
        if self._execution_mode == "live":
            self.assert_live_armed_for_write(allow_halted_state=True)

        # Seed SEBI sliding-window velocity timestamps from WAL dispatches in the last 60s so
        # rapid crash-restarts cannot bypass 8 OPS / max OPM caps.
        self._seed_velocity_window_from_wal()

    def _seed_velocity_window_from_wal(self) -> None:
        now_ns = int(self._clock_ns())
        now_mono = float(self._mono_sec())
        cutoff_ns = max(0, now_ns - 60 * NS_PER_SEC)
        for ts_ns in self._wal.recent_dispatch_timestamps_ns(cutoff_ns):
            age_sec = max(0.0, (now_ns - ts_ns) / float(NS_PER_SEC))
            if age_sec < 60.0:
                self._op_timestamps.append(now_mono - age_sec)

    @property
    def execution_mode(self) -> str:
        return self._execution_mode

    @property
    def is_live_armed(self) -> bool:
        try:
            self.assert_live_armed_for_write(allow_halted_state=False)
            return True
        except LiveExecutionBlockedError:
            return False

    def set_baseline_positions(self, positions: Mapping[str, int]) -> None:
        """Seed verified opening NRML carry positions (e.g. Day 2 carry from prior session)."""
        clean: Dict[str, int] = {}
        for cid, qty in positions.items():
            if isinstance(qty, bool) or not isinstance(qty, int):
                raise LiveExecutionBlockedError(f"Invalid baseline position qty for {cid}: {qty!r}")
            if qty != 0:
                clean[str(cid)] = int(qty)
        self._baseline_positions = clean

    def effective_net_positions(self) -> Dict[str, int]:
        combined = dict(self._baseline_positions)
        for cid, delta in self._wal.net_positions.items():
            nxt = combined.get(cid, 0) + delta
            if nxt == 0:
                combined.pop(cid, None)
            else:
                combined[cid] = nxt
        return combined

    def assert_live_armed_for_write(self, *, allow_halted_state: bool = False) -> None:
        """Enforce all 4 independent live-execution safety keys (strictly fail-closed)."""
        if self._execution_mode != "live":
            raise LiveExecutionBlockedError("Venue is in dry_run mode; live broker writes are blocked")

        if self._policy.get("mode") != "live" or self._policy.get("live_execution_enabled") is not True:
            raise LiveExecutionBlockedError(
                "Policy gate blocked live write: requires mode='live' and live_execution_enabled=true"
            )

        arm = self._arming
        if arm.live_armed is not True:
            raise LiveExecutionBlockedError("Arming gate blocked live write: live_armed is not True")
        if arm.owner_explicit_approval is not True:
            raise LiveExecutionBlockedError(
                "Arming gate blocked live write: owner_explicit_approval is not True"
            )
        if arm.sebi_static_ip_verified is not True:
            raise LiveExecutionBlockedError(
                "Arming gate blocked live write: sebi_static_ip_verified is not True"
            )
        if (
            isinstance(arm.completed_soak_cycles, bool)
            or not isinstance(arm.completed_soak_cycles, int)
            or arm.completed_soak_cycles < MIN_REQUIRED_SOAK_CYCLES
        ):
            raise LiveExecutionBlockedError(
                f"Arming gate blocked live write: completed_soak_cycles={arm.completed_soak_cycles!r} "
                f"< required {MIN_REQUIRED_SOAK_CYCLES}"
            )
        if not isinstance(arm.arm_token, str) or len(arm.arm_token.strip()) < MIN_ARM_TOKEN_LEN:
            raise LiveExecutionBlockedError(
                f"Arming gate blocked live write: arm_token must be a string >= {MIN_ARM_TOKEN_LEN} chars"
            )
        env_token = self._env.get(LIVE_ARM_ENV_VAR, "")
        if not isinstance(env_token, str) or not env_token.strip() or not hmac.compare_digest(
            env_token.strip(), arm.arm_token.strip()
        ):
            raise LiveExecutionBlockedError(
                f"Arming gate blocked live write: runtime env {LIVE_ARM_ENV_VAR} mismatch"
            )

        # Mandatory fail-closed runtime_root for emergency-halt.json in live mode!
        if self._runtime_root is None or not self._runtime_root.is_dir():
            raise LiveExecutionBlockedError(
                "Live mode requires an existing runtime_root directory for emergency-halt.json monitoring"
            )

        if not allow_halted_state:
            halt_reason = _emergency_halt_reason(self._runtime_root)
            if halt_reason is not None:
                raise LiveExecutionBlockedError(f"Emergency halt active: {halt_reason}")
            if self._wal.halted:
                raise LiveExecutionBlockedError("Venue halted in Broker ACK WAL")

    def _next_event_id(self, prefix: str, client_order_id: str) -> str:
        self._event_seq += 1
        seq_hint = self._wal.last_seq + 1
        candidate = f"{prefix}:{client_order_id}:{seq_hint}:{self._event_seq}"
        if len(candidate) <= 128 and _SAFE_ID_RE.fullmatch(candidate):
            return candidate
        digest = hashlib.sha256(candidate.encode("utf-8")).hexdigest()[:32]
        return f"{prefix}:{digest}:{seq_hint}:{self._event_seq}"

    def _check_velocity_budget(self) -> None:
        now = float(self._mono_sec())
        while self._op_timestamps and (now - self._op_timestamps[0]) >= 60.0:
            self._op_timestamps.popleft()
        in_last_sec = sum(1 for ts in self._op_timestamps if (now - ts) < 1.0)
        if in_last_sec >= self._max_ops:
            raise LiveExecutionBlockedError(
                f"SEBI velocity cap exceeded: {in_last_sec} >= {self._max_ops} orders/sec"
            )
        if len(self._op_timestamps) >= self._max_opm:
            raise LiveExecutionBlockedError(
                f"SEBI velocity cap exceeded: {len(self._op_timestamps)} >= {self._max_opm} orders/min"
            )
        self._op_timestamps.append(now)

    def _check_session_window(self, ts_ns: int, *, reduce_only: bool) -> None:
        dt_ist = datetime.fromtimestamp(ts_ns / NS_PER_SEC, tz=IST)
        ev_date = dt_ist.date().isoformat()
        if ev_date != self._wal.spec.trade_date:
            raise LiveExecutionBlockedError(
                f"Stale WAL or date mismatch: clock IST date {ev_date} != WAL trade_date {self._wal.spec.trade_date}"
            )
        if reduce_only:
            return
        hms = dt_ist.strftime("%H:%M:%S")
        if hms < self._session_open_ist:
            raise LiveExecutionBlockedError(
                f"NSE pre-open gate blocked new entry at {hms} IST (< {self._session_open_ist})"
            )
        if hms >= self._no_new_entries_ist:
            raise LiveExecutionBlockedError(
                f"NSE session cutoff blocked new entry at {hms} IST (>= {self._no_new_entries_ist})"
            )

    def _check_reduce_only_bounds(
        self,
        *,
        instrument_id: str,
        side: str,
        requested_qty: int,
        exclude_client_order_id: Optional[str] = None,
    ) -> None:
        pos = self.effective_net_positions().get(instrument_id, 0)
        pending_reduce = 0
        for o in self._wal.orders.values():
            if exclude_client_order_id is not None and o.client_order_id == exclude_client_order_id:
                continue
            if o.status not in ("OPEN", "PARTIALLY_FILLED", "DISPATCHED_UNCERTAIN"):
                continue
            if o.instrument_id == instrument_id and o.side == side:
                pending_reduce += max(0, o.qty - o.filled_qty)
        if side == "SELL":
            if pos <= 0 or (requested_qty + pending_reduce) > pos:
                raise LiveExecutionBlockedError(
                    f"reduce_only SELL blocked on {instrument_id}: requested={requested_qty} + "
                    f"pending_reduce={pending_reduce} exceeds open long position={pos}"
                )
        elif side == "BUY":
            if pos >= 0 or (requested_qty + pending_reduce) > abs(pos):
                raise LiveExecutionBlockedError(
                    f"reduce_only BUY blocked on {instrument_id}: requested={requested_qty} + "
                    f"pending_reduce={pending_reduce} exceeds open short position={abs(pos)}"
                )

    def _check_option_hedge_and_exit_invariants(
        self,
        inst: Instrument,
        *,
        side: str,
        qty: int,
        reduce_only: bool,
        has_protective_hedge: bool,
        exclude_client_order_id: Optional[str] = None,
    ) -> None:
        if inst.segment != Segment.INDEX_OPTION:
            return
        if not inst.underlying or not inst.expiry or inst.right is None:
            raise LiveExecutionBlockedError(f"Incomplete option instrument metadata: {inst.canonical_id}")

        positions = self.effective_net_positions()

        def same_spread(other: Instrument) -> bool:
            return (
                other.segment == Segment.INDEX_OPTION
                and other.underlying == inst.underlying
                and other.expiry == inst.expiry
                and other.right == inst.right
            )

        long_wing_qty = 0
        short_qty = 0
        for cid, net_q in positions.items():
            other = self._registry.find(cid)
            if other is None or not same_spread(other):
                continue
            if net_q > 0:
                long_wing_qty += net_q
            elif net_q < 0:
                short_qty += abs(net_q)

        pending_short_qty = 0
        pending_long_exit_qty = 0
        for o in self._wal.orders.values():
            if exclude_client_order_id is not None and o.client_order_id == exclude_client_order_id:
                continue
            if o.status not in ("OPEN", "PARTIALLY_FILLED", "DISPATCHED_UNCERTAIN"):
                continue
            if o.side != "SELL":
                continue
            other = self._registry.find(o.instrument_id)
            if other is None or not same_spread(other):
                continue
            rem = max(0, o.qty - o.filled_qty)
            if o.reduce_only:
                if positions.get(o.instrument_id, 0) > 0:
                    pending_long_exit_qty += rem
            else:
                pending_short_qty += rem

        effective_long_wing_qty = max(0, long_wing_qty - pending_long_exit_qty)

        if side == "SELL" and not reduce_only:
            if not has_protective_hedge:
                raise LiveExecutionBlockedError(
                    f"Naked option short blocked: has_protective_hedge=false on {inst.canonical_id}"
                )
            required_cover = short_qty + pending_short_qty + qty
            if effective_long_wing_qty < required_cover:
                raise LiveExecutionBlockedError(
                    f"BUY-before-SELL invariant blocked short {inst.canonical_id}: "
                    f"effective_long_wing_qty={effective_long_wing_qty} "
                    f"(filled={long_wing_qty} - pending_exit={pending_long_exit_qty}) "
                    f"< required={required_cover}"
                )

        if side == "SELL" and reduce_only:
            if short_qty > 0 or pending_short_qty > 0:
                raise LiveExecutionBlockedError(
                    f"SHORT-cover-before-BUY-wing-release invariant blocked wing exit "
                    f"{inst.canonical_id}: open_short_qty={short_qty}, pending_short_qty={pending_short_qty}"
                )

    def _validate_order_request(
        self, req: KotakLiveOrderRequest, ts_ns: int
    ) -> Tuple[Instrument, str, int, Optional[int], str, str]:
        halt_reason = _emergency_halt_reason(self._runtime_root)
        if halt_reason is not None:
            raise LiveExecutionBlockedError(f"Emergency halt active: {halt_reason}")
        if self._wal.halted:
            raise LiveExecutionBlockedError("Venue halted in Broker ACK WAL")

        if not req.reduce_only and self._wal.uncertain_orders:
            raise LiveExecutionBlockedError(
                "Blocked new entry while DISPATCHED_UNCERTAIN orders await broker reconciliation: "
                + ", ".join(self._wal.uncertain_orders)
            )

        self._check_session_window(ts_ns, reduce_only=bool(req.reduce_only))

        side = (req.side or "").strip().upper()
        if side not in ("BUY", "SELL"):
            raise LiveExecutionBlockedError(f"Invalid side: {req.side!r}")

        otype = (req.order_type or "").strip().upper()
        if otype == "LIMIT":
            kotak_pt = "L"
        elif otype == "SL_LIMIT":
            kotak_pt = "SL"
        else:
            raise LiveExecutionBlockedError(
                f"Blocked forbidden order_type={req.order_type!r}; only LIMIT and SL_LIMIT are allowed"
            )

        if isinstance(req.qty, bool) or not isinstance(req.qty, int) or req.qty <= 0:
            raise LiveExecutionBlockedError(f"Invalid order qty: {req.qty!r}")

        inst = self._registry.find(req.instrument_id)
        if inst is None:
            raise LiveExecutionBlockedError(f"Unknown instrument in registry: {req.instrument_id}")
        if not inst.kotak_symbol or not inst.kotak_segment:
            raise LiveExecutionBlockedError(
                f"Instrument {inst.canonical_id} missing Kotak scrip-master mapping"
            )

        if inst.lot_size <= 0 or (req.qty % inst.lot_size) != 0:
            raise LiveExecutionBlockedError(
                f"Order qty={req.qty} is not a positive multiple of lot_size={inst.lot_size}"
            )
        if inst.freeze_quantity > 0 and req.qty > inst.freeze_quantity:
            raise LiveExecutionBlockedError(
                f"Order qty={req.qty} exceeds exchange freeze_quantity={inst.freeze_quantity}"
            )

        prod_code = _validate_product_for_segment(req.product, inst.kotak_segment)
        limit_scaled = _inr_to_scaled_strict(req.limit_price_inr, "limit_price_inr")
        _check_tick_alignment(limit_scaled, inst.tick_size, "limit_price_inr")

        trigger_scaled: Optional[int] = None
        if kotak_pt == "SL":
            if req.trigger_price_inr is None:
                raise LiveExecutionBlockedError("SL_LIMIT order requires trigger_price_inr")
            trigger_scaled = _inr_to_scaled_strict(req.trigger_price_inr, "trigger_price_inr")
            _check_tick_alignment(trigger_scaled, inst.tick_size, "trigger_price_inr")
        elif req.trigger_price_inr is not None and req.trigger_price_inr != 0.0:
            raise LiveExecutionBlockedError("LIMIT order must not specify non-zero trigger_price_inr")

        if req.reduce_only:
            self._check_reduce_only_bounds(
                instrument_id=inst.canonical_id,
                side=side,
                requested_qty=req.qty,
            )

        self._check_option_hedge_and_exit_invariants(
            inst,
            side=side,
            qty=req.qty,
            reduce_only=bool(req.reduce_only),
            has_protective_hedge=bool(req.has_protective_hedge),
        )
        return inst, side, limit_scaled, trigger_scaled, kotak_pt, prod_code

    def _build_place_jdata(
        self,
        *,
        inst: Instrument,
        side: str,
        qty: int,
        limit_scaled: int,
        trigger_scaled: Optional[int],
        kotak_pt: str,
        prod_code: str,
        idempotency_tag: str,
    ) -> Dict[str, str]:
        return {
            "am": "NO",
            "dq": "0",
            "es": str(inst.kotak_segment),
            "mp": "0",
            "pc": prod_code,
            "pf": "N",
            "pr": _format_kotak_price(limit_scaled),
            "pt": kotak_pt,
            "qt": str(qty),
            "rt": "DAY",
            "tag": idempotency_tag,
            "tp": _format_kotak_price(trigger_scaled) if trigger_scaled is not None else "0",
            "ts": str(inst.kotak_symbol),
            "tt": "B" if side == "BUY" else "S",
        }

    def _prepare_live_request(
        self, path: str, *, allow_halted_state: bool = False
    ) -> Tuple[str, Dict[str, str]]:
        """Validate 4-key live interlock, auth session, base URL, and header tokens BEFORE WAL dispatch."""
        self.assert_live_armed_for_write(allow_halted_state=allow_halted_state)
        sess = self._client.session
        if sess is None:
            raise KotakAuthError("KotakNeoClient is not authenticated; call login() before live dispatch")
        base_url = _validate_kotak_base_url(sess.base_url)
        clean_path = path.lstrip("/")
        url = f"{base_url.rstrip('/')}/{clean_path}"
        if sess.server_id:
            url = f"{url}?{urllib.parse.urlencode({'sId': sess.server_id})}"
        headers = {
            "Auth": _validate_header_token(sess.trading_token, "trading_token"),
            "Sid": _validate_header_token(sess.trading_sid, "trading_sid"),
            "neo-fin-key": KOTAK_NEO_FIN_KEY,
            "accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        return url, headers

    def _post_prepared_jdata(
        self,
        url: str,
        headers: Dict[str, str],
        jdata: Mapping[str, str],
        *,
        allow_halted_state: bool = False,
    ) -> Tuple[int, str]:
        # Re-verify full 4-key live interlock immediately before touching the wire.
        self.assert_live_armed_for_write(allow_halted_state=allow_halted_state)
        body = urllib.parse.urlencode(
            {"jData": json.dumps(dict(jdata), sort_keys=True, separators=(",", ":"))}
        ).encode("utf-8")
        return self._transport("POST", url, headers, body, self._timeout)

    def place_order(self, req: KotakLiveOrderRequest) -> Dict[str, Any]:
        """Validate, journal commit-before-send, and dispatch (or dry-run block) an order."""
        ts_ns = int(self._clock_ns())
        existing = self._wal.get_order(req.client_order_id)
        if existing is not None:
            if isinstance(req.qty, bool) or not isinstance(req.qty, int):
                raise LiveExecutionBlockedError(f"Invalid duplicate order qty: {req.qty!r}")
            limit_scaled = _inr_to_scaled_strict(req.limit_price_inr, "limit_price_inr")
            req_prod = (
                req.product.value if isinstance(req.product, ProductType) else str(req.product)
            ).strip().upper()
            if (
                existing.instrument_id != req.instrument_id
                or existing.side != (req.side or "").strip().upper()
                or existing.initial_qty != req.qty
                or existing.initial_limit_price_scaled != limit_scaled
                or existing.product != req_prod
                or existing.reduce_only != bool(req.reduce_only)
            ):
                raise LiveExecutionBlockedError(
                    f"Conflicting duplicate client_order_id={req.client_order_id}"
                )
            return {
                "client_order_id": existing.client_order_id,
                "broker_order_id": existing.broker_order_id,
                "status": existing.status,
                "idempotent_duplicate": True,
                "execution_mode": self._execution_mode,
            }

        inst, side, limit_scaled, trigger_scaled, kotak_pt, prod_code = self._validate_order_request(
            req, ts_ns
        )

        # Pre-validate live auth/interlock BEFORE committing PLACE_DISPATCHED so unauthenticated
        # calls never leave phantom DISPATCHED_UNCERTAIN rows in the WAL.
        prepared: Optional[Tuple[str, Dict[str, str]]] = None
        if self._execution_mode == "live":
            prepared = self._prepare_live_request("quick/order/rule/ms/place", allow_halted_state=False)

        self._check_velocity_budget()
        idempotency_tag = compute_idempotency_tag(self._wal.spec.session_id, req.client_order_id)
        jdata = self._build_place_jdata(
            inst=inst,
            side=side,
            qty=req.qty,
            limit_scaled=limit_scaled,
            trigger_scaled=trigger_scaled,
            kotak_pt=kotak_pt,
            prod_code=prod_code,
            idempotency_tag=idempotency_tag,
        )

        # COMMIT-BEFORE-SEND: durability before touching network.
        self._wal.append(
            event_id=self._next_event_id("place-dispatch", req.client_order_id),
            ts_ns=ts_ns,
            kind="PLACE_DISPATCHED",
            client_order_id=req.client_order_id,
            payload={
                "basket_id": req.basket_id or "",
                "execution_mode": self._execution_mode,
                "has_protective_hedge": bool(req.has_protective_hedge),
                "idempotency_tag": idempotency_tag,
                "instrument_id": inst.canonical_id,
                "is_emergency_flatten": bool(req.is_emergency_flatten),
                "kotak_order_type": kotak_pt,
                "kotak_segment": str(inst.kotak_segment),
                "kotak_symbol": str(inst.kotak_symbol),
                "kotak_token": str(inst.kotak_token or ""),
                "limit_price_scaled": limit_scaled,
                "product": prod_code,
                "qty": int(req.qty),
                "reduce_only": bool(req.reduce_only),
                "side": side,
                "trigger_price_scaled": int(trigger_scaled or 0),
            },
        )

        if self._execution_mode == "dry_run":
            self._wal.append(
                event_id=self._next_event_id("place-dryrun", req.client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="PLACE_DRY_RUN_BLOCKED",
                client_order_id=req.client_order_id,
                payload={"reason": "PAPER_ONLY_DRY_RUN_NO_BROKER_WRITE"},
            )
            return {
                "client_order_id": req.client_order_id,
                "broker_order_id": None,
                "idempotency_tag": idempotency_tag,
                "status": "DRY_RUN_BLOCKED",
                "execution_mode": "dry_run",
                "wire_jdata": jdata,
                "idempotent_duplicate": False,
            }

        assert prepared is not None
        url, headers = prepared
        try:
            http_status, raw = self._post_prepared_jdata(url, headers, jdata, allow_halted_state=False)
        except KotakTransportError as exc:
            self._wal.append(
                event_id=self._next_event_id("place-uncertain", req.client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="PLACE_TRANSPORT_UNCERTAIN",
                client_order_id=req.client_order_id,
                payload={"reason": f"TRANSPORT_ERROR:{type(exc).__name__}"},
            )
            return {
                "client_order_id": req.client_order_id,
                "broker_order_id": None,
                "idempotency_tag": idempotency_tag,
                "status": "DISPATCHED_UNCERTAIN",
                "execution_mode": "live",
                "idempotent_duplicate": False,
            }

        if http_status in (408, 429) or http_status >= 500:
            self._wal.append(
                event_id=self._next_event_id("place-uncertain", req.client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="PLACE_TRANSPORT_UNCERTAIN",
                client_order_id=req.client_order_id,
                payload={"http_status": int(http_status), "reason": f"HTTP_{http_status}"},
            )
            return {
                "client_order_id": req.client_order_id,
                "broker_order_id": None,
                "idempotency_tag": idempotency_tag,
                "status": "DISPATCHED_UNCERTAIN",
                "execution_mode": "live",
                "idempotent_duplicate": False,
            }

        try:
            parsed = _safe_json_loads(raw, "quick/order/rule/ms/place", http_status)
        except KotakAPIError:
            self._wal.append(
                event_id=self._next_event_id("place-uncertain", req.client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="PLACE_TRANSPORT_UNCERTAIN",
                client_order_id=req.client_order_id,
                payload={"http_status": int(http_status), "reason": "MALFORMED_JSON_RESPONSE"},
            )
            return {
                "client_order_id": req.client_order_id,
                "broker_order_id": None,
                "idempotency_tag": idempotency_tag,
                "status": "DISPATCHED_UNCERTAIN",
                "execution_mode": "live",
                "idempotent_duplicate": False,
            }

        st_code = _parse_int_opt(parsed.get("stCode"))
        stat = str(parsed.get("stat") or "").strip().lower()
        raw_oid = str(parsed.get("nOrdNo") or "").strip()
        broker_oid = "" if raw_oid.upper() in _MISSING_SENTINELS else raw_oid

        if 200 <= http_status < 300 and (stat == "ok" or (not stat and broker_oid)):
            if not broker_oid or not stat:
                self._wal.append(
                    event_id=self._next_event_id("place-uncertain", req.client_order_id),
                    ts_ns=int(self._clock_ns()),
                    kind="PLACE_TRANSPORT_UNCERTAIN",
                    client_order_id=req.client_order_id,
                    broker_order_id=broker_oid or None,
                    payload={
                        "http_status": int(http_status),
                        "reason": "OK_MISSING_NORDNO" if not broker_oid else "HTTP_200_MISSING_STAT_WITH_NORDNO",
                    },
                )
                return {
                    "client_order_id": req.client_order_id,
                    "broker_order_id": broker_oid or None,
                    "idempotency_tag": idempotency_tag,
                    "status": "DISPATCHED_UNCERTAIN",
                    "execution_mode": "live",
                    "idempotent_duplicate": False,
                }
            self._wal.append(
                event_id=self._next_event_id("place-ack", req.client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="PLACE_ACK",
                client_order_id=req.client_order_id,
                broker_order_id=broker_oid,
                payload={
                    "broker_order_id": broker_oid,
                    "http_status": int(http_status),
                    "st_code": int(st_code or 200),
                },
            )
            return {
                "client_order_id": req.client_order_id,
                "broker_order_id": broker_oid,
                "idempotency_tag": idempotency_tag,
                "status": "OPEN",
                "execution_mode": "live",
                "idempotent_duplicate": False,
            }

        reason = str(parsed.get("emsg") or parsed.get("errMsg") or f"HTTP_{http_status}_ST_{st_code}")[:160]
        self._wal.append(
            event_id=self._next_event_id("place-rej", req.client_order_id),
            ts_ns=int(self._clock_ns()),
            kind="PLACE_REJECTED",
            client_order_id=req.client_order_id,
            broker_order_id=broker_oid or None,
            payload={
                "http_status": int(http_status),
                "reason": reason,
                "st_code": int(st_code or 0),
            },
        )
        return {
            "client_order_id": req.client_order_id,
            "broker_order_id": broker_oid or None,
            "idempotency_tag": idempotency_tag,
            "status": "REJECTED",
            "reason": reason,
            "execution_mode": "live",
            "idempotent_duplicate": False,
        }

    def modify_order(
        self,
        *,
        client_order_id: str,
        new_limit_price_inr: float,
        new_qty: Optional[int] = None,
        order_type: str = "LIMIT",
        trigger_price_inr: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Modify a resting order's limit price/qty with commit-before-send durability."""
        ts_ns = int(self._clock_ns())
        halt_reason = _emergency_halt_reason(self._runtime_root)
        if halt_reason is not None:
            raise LiveExecutionBlockedError(f"Emergency halt active: {halt_reason}")
        if self._wal.halted:
            raise LiveExecutionBlockedError("Venue halted in Broker ACK WAL")

        ord_st = self._wal.get_order(client_order_id)
        if ord_st is None:
            raise LiveExecutionBlockedError(f"Cannot modify unknown order: {client_order_id}")
        if ord_st.uncertain_op is not None:
            raise LiveExecutionBlockedError(
                f"Cannot modify order {client_order_id} with unresolved uncertain_op={ord_st.uncertain_op}; "
                "reconcile with broker first"
            )
        if ord_st.status not in ("OPEN", "PARTIALLY_FILLED"):
            raise LiveExecutionBlockedError(
                f"Cannot modify order {client_order_id} in status={ord_st.status}"
            )
        if not ord_st.broker_order_id:
            raise LiveExecutionBlockedError(f"Order {client_order_id} has no broker_order_id yet")

        inst = self._registry.find(ord_st.instrument_id)
        if inst is None or not inst.kotak_token:
            raise LiveExecutionBlockedError(
                f"Instrument {ord_st.instrument_id} missing Kotak token for modify"
            )

        otype = (order_type or "").strip().upper()
        if otype == "LIMIT":
            kotak_pt = "L"
        elif otype == "SL_LIMIT":
            kotak_pt = "SL"
        else:
            raise LiveExecutionBlockedError(f"Forbidden modify order_type={order_type!r}")

        limit_scaled = _inr_to_scaled_strict(new_limit_price_inr, "new_limit_price_inr")
        _check_tick_alignment(limit_scaled, inst.tick_size, "new_limit_price_inr")
        trigger_scaled: Optional[int] = None
        if kotak_pt == "SL":
            if trigger_price_inr is None:
                raise LiveExecutionBlockedError("SL_LIMIT modify requires trigger_price_inr")
            trigger_scaled = _inr_to_scaled_strict(trigger_price_inr, "trigger_price_inr")
            _check_tick_alignment(trigger_scaled, inst.tick_size, "trigger_price_inr")
        elif trigger_price_inr is not None and trigger_price_inr != 0.0:
            raise LiveExecutionBlockedError("LIMIT modify must not specify non-zero trigger_price_inr")

        if new_qty is None:
            qty = ord_st.qty
        else:
            if isinstance(new_qty, bool) or not isinstance(new_qty, int):
                raise LiveExecutionBlockedError(f"Invalid modify new_qty: {new_qty!r}")
            qty = new_qty

        if qty <= ord_st.filled_qty or (qty % inst.lot_size) != 0:
            raise LiveExecutionBlockedError(f"Invalid modify qty={qty} (filled={ord_st.filled_qty})")
        if inst.freeze_quantity > 0 and qty > inst.freeze_quantity:
            raise LiveExecutionBlockedError(f"Modify qty={qty} exceeds freeze_quantity={inst.freeze_quantity}")

        # Enforce session date, cutoff, global uncertainty, reduce_only, and condor hedge bounds on qty increases!
        self._check_session_window(ts_ns, reduce_only=(ord_st.reduce_only or qty <= ord_st.qty))
        if qty > ord_st.qty:
            if not ord_st.reduce_only and self._wal.uncertain_orders:
                raise LiveExecutionBlockedError(
                    "Blocked risk-increasing modify while DISPATCHED_UNCERTAIN orders await broker reconciliation: "
                    + ", ".join(self._wal.uncertain_orders)
                )
            rem_new = qty - ord_st.filled_qty
            if ord_st.reduce_only:
                self._check_reduce_only_bounds(
                    instrument_id=inst.canonical_id,
                    side=ord_st.side,
                    requested_qty=rem_new,
                    exclude_client_order_id=client_order_id,
                )
            self._check_option_hedge_and_exit_invariants(
                inst,
                side=ord_st.side,
                qty=rem_new,
                reduce_only=ord_st.reduce_only,
                has_protective_hedge=ord_st.has_protective_hedge,
                exclude_client_order_id=client_order_id,
            )

        prepared: Optional[Tuple[str, Dict[str, str]]] = None
        if self._execution_mode == "live":
            prepared = self._prepare_live_request("quick/order/rule/ms/modify", allow_halted_state=False)

        self._check_velocity_budget()
        jdata = {
            "dd": "NA",
            "dq": "0",
            "es": str(ord_st.kotak_segment),
            "mp": "0",
            "no": str(ord_st.broker_order_id),
            "pc": str(ord_st.product),
            "pr": _format_kotak_price(limit_scaled),
            "pt": kotak_pt,
            "qt": str(qty),
            "tk": str(inst.kotak_token),
            "tp": _format_kotak_price(trigger_scaled) if trigger_scaled is not None else "0",
            "ts": str(ord_st.kotak_symbol),
            "tt": "B" if ord_st.side == "BUY" else "S",
            "vd": "DAY",
        }

        if self._execution_mode == "dry_run":
            return {
                "client_order_id": client_order_id,
                "broker_order_id": ord_st.broker_order_id,
                "status": "DRY_RUN_BLOCKED",
                "execution_mode": "dry_run",
                "wire_jdata": jdata,
            }

        self._wal.append(
            event_id=self._next_event_id("mod-dispatch", client_order_id),
            ts_ns=ts_ns,
            kind="MODIFY_DISPATCHED",
            client_order_id=client_order_id,
            broker_order_id=ord_st.broker_order_id,
            payload={
                "new_limit_price_scaled": limit_scaled,
                "new_qty": qty,
                "trigger_price_scaled": int(trigger_scaled or 0),
            },
        )
        assert prepared is not None
        url, headers = prepared
        try:
            http_status, raw = self._post_prepared_jdata(url, headers, jdata, allow_halted_state=False)
        except KotakTransportError as exc:
            self._wal.append(
                event_id=self._next_event_id("mod-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="MODIFY_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"reason": f"TRANSPORT_ERROR:{type(exc).__name__}"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        if http_status in (408, 429) or http_status >= 500:
            self._wal.append(
                event_id=self._next_event_id("mod-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="MODIFY_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"http_status": int(http_status), "reason": f"HTTP_{http_status}"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        try:
            parsed = _safe_json_loads(raw, "quick/order/rule/ms/modify", http_status)
        except KotakAPIError:
            self._wal.append(
                event_id=self._next_event_id("mod-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="MODIFY_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"http_status": int(http_status), "reason": "MALFORMED_JSON_RESPONSE"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        stat = str(parsed.get("stat") or "").strip().lower()
        st_code = _parse_int_opt(parsed.get("stCode"))
        if 200 <= http_status < 300 and stat == "ok":
            self._wal.append(
                event_id=self._next_event_id("mod-ack", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="MODIFY_ACK",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={
                    "http_status": int(http_status),
                    "new_limit_price_scaled": limit_scaled,
                    "new_qty": qty,
                    "st_code": int(st_code or 200),
                },
            )
            return {
                "client_order_id": client_order_id,
                "broker_order_id": ord_st.broker_order_id,
                "status": "MODIFIED",
            }

        reason = str(parsed.get("emsg") or parsed.get("errMsg") or f"HTTP_{http_status}_ST_{st_code}")[:160]
        self._wal.append(
            event_id=self._next_event_id("mod-rej", client_order_id),
            ts_ns=int(self._clock_ns()),
            kind="MODIFY_REJECTED",
            client_order_id=client_order_id,
            broker_order_id=ord_st.broker_order_id,
            payload={"http_status": int(http_status), "reason": reason, "st_code": int(st_code or 0)},
        )
        return {"client_order_id": client_order_id, "status": "MODIFY_REJECTED", "reason": reason}

    def cancel_order(self, client_order_id: str, *, reason: str = "CANCEL_REQUESTED") -> Dict[str, Any]:
        """Cancel a resting order with commit-before-send durability (allowed even if halted)."""
        ts_ns = int(self._clock_ns())
        ord_st = self._wal.get_order(client_order_id)
        if ord_st is None:
            raise LiveExecutionBlockedError(f"Cannot cancel unknown order: {client_order_id}")
        if ord_st.uncertain_op is not None:
            raise LiveExecutionBlockedError(
                f"Cannot cancel order {client_order_id} with unresolved uncertain_op={ord_st.uncertain_op}; "
                "reconcile with broker first"
            )
        if ord_st.status not in ("OPEN", "PARTIALLY_FILLED"):
            raise LiveExecutionBlockedError(
                f"Cannot cancel order {client_order_id} in status={ord_st.status}"
            )
        if not ord_st.broker_order_id:
            raise LiveExecutionBlockedError(f"Order {client_order_id} has no broker_order_id")

        jdata = {"am": "NO", "on": str(ord_st.broker_order_id)}
        if self._execution_mode == "dry_run":
            self._check_velocity_budget()
            return {
                "client_order_id": client_order_id,
                "broker_order_id": ord_st.broker_order_id,
                "status": "DRY_RUN_BLOCKED",
                "execution_mode": "dry_run",
                "wire_jdata": jdata,
            }

        # Cancels are risk-reducing: still require live arming keys + auth, but permit during halt.
        url, headers = self._prepare_live_request("quick/order/rule/ms/cancel", allow_halted_state=True)
        self._check_velocity_budget()
        self._wal.append(
            event_id=self._next_event_id("cxl-dispatch", client_order_id),
            ts_ns=ts_ns,
            kind="CANCEL_DISPATCHED",
            client_order_id=client_order_id,
            broker_order_id=ord_st.broker_order_id,
            payload={"reason": str(reason)[:160]},
        )

        try:
            http_status, raw = self._post_prepared_jdata(url, headers, jdata, allow_halted_state=True)
        except KotakTransportError as exc:
            self._wal.append(
                event_id=self._next_event_id("cxl-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="CANCEL_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"reason": f"TRANSPORT_ERROR:{type(exc).__name__}"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        if http_status in (408, 429) or http_status >= 500:
            self._wal.append(
                event_id=self._next_event_id("cxl-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="CANCEL_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"http_status": int(http_status), "reason": f"HTTP_{http_status}"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        try:
            parsed = _safe_json_loads(raw, "quick/order/rule/ms/cancel", http_status)
        except KotakAPIError:
            self._wal.append(
                event_id=self._next_event_id("cxl-uncertain", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="CANCEL_TRANSPORT_UNCERTAIN",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={"http_status": int(http_status), "reason": "MALFORMED_JSON_RESPONSE"},
            )
            return {"client_order_id": client_order_id, "status": "DISPATCHED_UNCERTAIN"}

        stat = str(parsed.get("stat") or "").strip().lower()
        st_code = _parse_int_opt(parsed.get("stCode"))
        if 200 <= http_status < 300 and stat == "ok":
            self._wal.append(
                event_id=self._next_event_id("cxl-ack", client_order_id),
                ts_ns=int(self._clock_ns()),
                kind="CANCEL_ACK",
                client_order_id=client_order_id,
                broker_order_id=ord_st.broker_order_id,
                payload={
                    "http_status": int(http_status),
                    "reason": str(reason)[:160],
                    "st_code": int(st_code or 200),
                },
            )
            return {
                "client_order_id": client_order_id,
                "broker_order_id": ord_st.broker_order_id,
                "status": "CANCELLED",
            }

        rej = str(parsed.get("emsg") or parsed.get("errMsg") or f"HTTP_{http_status}_ST_{st_code}")[:160]
        self._wal.append(
            event_id=self._next_event_id("cxl-rej", client_order_id),
            ts_ns=int(self._clock_ns()),
            kind="CANCEL_REJECTED",
            client_order_id=client_order_id,
            broker_order_id=ord_st.broker_order_id,
            payload={"http_status": int(http_status), "reason": rej, "st_code": int(st_code or 0)},
        )
        return {"client_order_id": client_order_id, "status": "CANCEL_REJECTED", "reason": rej}

    def reconcile_with_broker(self, *, not_found_grace_sec: float = 5.0) -> Dict[str, Any]:
        """Reconcile WAL orders/fills/positions against read-only Kotak order, trade & position books."""
        now_ns = int(self._clock_ns())
        broker_orders = self._client.fetch_orders()
        broker_trades = self._client.fetch_trades()
        broker_positions_raw = self._client.fetch_positions()

        by_oid: Dict[str, Mapping[str, Any]] = {}
        by_tag: Dict[str, Mapping[str, Any]] = {}
        for row in broker_orders:
            oid = str(row.get("nOrdNo") or "").strip()
            if oid:
                by_oid[oid] = row
            for tag_key in ("tag", "guiOrdId", "remarks", "ordTag"):
                tval = str(row.get(tag_key) or "").strip()
                if tval and tval not in by_tag:
                    by_tag[tval] = row

        # 1. Reconcile uncertain & open orders FIRST so modified broker `qty` (e.g., uncertain
        # modify_order qty increase) and newly discovered `nOrdNo` are committed before fills!
        reconciled_cids: List[str] = []
        overfill_detected = False
        grace_ns = int(max(0.0, float(not_found_grace_sec)) * NS_PER_SEC)
        for cid, o in list(self._wal.orders.items()):
            needs_check = o.uncertain_op is not None or o.status in (
                "DISPATCHED_UNCERTAIN",
                "OPEN",
                "PARTIALLY_FILLED",
            )
            if not needs_check:
                continue
            matched = (
                by_oid.get(o.broker_order_id) if o.broker_order_id else None
            ) or by_tag.get(o.idempotency_tag)
            if matched is not None:
                matched_oid = str(matched.get("nOrdNo") or o.broker_order_id or "").strip() or None
                b_filled_raw = _first_present_numeric(matched, ("fldQty",))
                b_filled = max(0, int(b_filled_raw)) if b_filled_raw is not None else o.filled_qty
                b_qty_raw = _first_present_numeric(matched, ("qty",))
                b_qty = int(b_qty_raw) if (b_qty_raw is not None and int(b_qty_raw) > 0) else o.qty
                if b_filled > b_qty or b_qty < o.filled_qty:
                    overfill_detected = True
                    continue
                b_px_raw = _first_present_numeric(matched, ("prc",))
                b_px_scaled = (
                    _inr_to_scaled_strict(b_px_raw, "broker_prc")
                    if (b_px_raw is not None and b_px_raw > 0)
                    else o.limit_price_scaled
                )
                resolved = _map_kotak_order_status(
                    str(matched.get("ordSt") or ""), max(b_filled, o.filled_qty), b_qty
                )
                if (
                    o.uncertain_op is not None
                    or resolved != o.status
                    or b_filled > o.reconciled_filled_qty
                    or b_qty != o.qty
                    or matched_oid != o.broker_order_id
                    or b_px_scaled != o.limit_price_scaled
                ):
                    self._wal.append(
                        event_id=self._next_event_id("reconcile-ord", cid),
                        ts_ns=now_ns,
                        kind="BROKER_ORDER_RECONCILED",
                        client_order_id=cid,
                        broker_order_id=matched_oid,
                        payload={
                            "broker_order_id": matched_oid or "",
                            "filled_qty": b_filled,
                            "limit_price_scaled": b_px_scaled,
                            "qty": b_qty,
                            "reason": f"BROKER_STATUS:{str(matched.get('ordSt') or '').strip()[:64]}",
                            "resolved_status": resolved,
                        },
                    )
                    reconciled_cids.append(cid)
            elif o.uncertain_op == "PLACE" and (now_ns - o.last_ts_ns) >= grace_ns:
                self._wal.append(
                    event_id=self._next_event_id("reconcile-missing", cid),
                    ts_ns=now_ns,
                    kind="BROKER_ORDER_RECONCILED",
                    client_order_id=cid,
                    broker_order_id=None,
                    payload={
                        "broker_order_id": "",
                        "filled_qty": o.filled_qty,
                        "limit_price_scaled": o.limit_price_scaled,
                        "qty": o.qty,
                        "reason": "NOT_FOUND_ON_BROKER_AFTER_GRACE",
                        "resolved_status": "REJECTED",
                    },
                )
                reconciled_cids.append(cid)

        # 2. Ingest deduplicated trade-book fills (safe against late arrival after BROKER_ORDER_RECONCILED).
        fills_recorded = 0
        oid_to_cid = {
            o.broker_order_id: cid
            for cid, o in self._wal.orders.items()
            if o.broker_order_id
        }
        fp_counts: Dict[str, int] = {}
        for trow in broker_trades:
            oid = str(trow.get("nOrdNo") or "").strip()
            cid = oid_to_cid.get(oid)
            if not cid:
                continue
            ord_st = self._wal.get_order(cid)
            if ord_st is None:
                continue
            fl_qty_raw = _first_present_numeric(trow, ("fldQty", "qty"))
            fl_qty = int(fl_qty_raw) if fl_qty_raw is not None else 0
            if fl_qty <= 0:
                continue
            fl_px_raw = _first_present_numeric(trow, ("flPrc", "avgPrc", "prc"))
            fl_px_scaled = (
                _inr_to_scaled_strict(fl_px_raw, "fill_price")
                if (fl_px_raw is not None and fl_px_raw > 0)
                else ord_st.limit_price_scaled
            )
            # Only per-fill identifiers (excluding sentinels like "--"/"NA" and NEVER exchOrdId alone).
            raw_tid = ""
            for tid_key in ("flId", "trdId", "fillId"):
                cand = str(trow.get(tid_key) or "").strip()
                if cand and cand.upper() not in _MISSING_SENTINELS:
                    raw_tid = cand
                    break
            if raw_tid:
                trade_id = raw_tid
            else:
                # Per-snapshot content-fingerprint occurrence counter: invariant to newest-first
                # prepends / reordering while keeping identical-second partial fills distinct.
                fp = f"{oid}:{fl_qty}:{fl_px_scaled}:{trow.get('flTm') or ''}:{trow.get('exchOrdId') or ''}"
                occ = fp_counts.get(fp, 0) + 1
                fp_counts[fp] = occ
                trade_id = hashlib.sha256(f"{fp}:{occ}".encode("utf-8")).hexdigest()[:24]
            if self._wal.has_seen_trade_id(trade_id):
                continue
            if ord_st.trade_filled_qty + fl_qty > ord_st.qty:
                overfill_detected = True
                continue
            fill_ev_hash = hashlib.sha256(f"{cid}:{trade_id}".encode("utf-8")).hexdigest()[:32]
            self._wal.append(
                event_id=f"fill:{fill_ev_hash}",
                ts_ns=now_ns,
                kind="BROKER_FILL",
                client_order_id=cid,
                broker_order_id=oid,
                payload={
                    "fill_price_scaled": fl_px_scaled,
                    "fill_qty": fl_qty,
                    "trade_id": trade_id,
                },
            )
            fills_recorded += 1

        # 3. Position reconciliation against normalized Kotak positions.
        broker_net = normalize_kotak_positions(broker_positions_raw, self._registry)
        local_net = self.effective_net_positions()
        all_keys = sorted(set(broker_net.keys()) | set(local_net.keys()))
        diffs: Dict[str, List[int]] = {}
        for key in all_keys:
            lq = int(local_net.get(key, 0))
            bq = int(broker_net.get(key, 0))
            if lq != bq:
                diffs[key] = [lq, bq]

        uncertain_after = self._wal.uncertain_orders
        clean = (len(diffs) == 0) and (len(uncertain_after) == 0) and (not overfill_detected)
        if clean:
            self._consecutive_recon_mismatches = 0
        else:
            self._consecutive_recon_mismatches += 1

        self._wal.append(
            event_id=self._next_event_id("reconcile-snap", "SESSION"),
            ts_ns=now_ns,
            kind="RECONCILE_SNAPSHOT",
            client_order_id="SESSION",
            payload={
                "broker_open_orders_count": len(broker_orders),
                "clean": clean,
                "consecutive_mismatches": self._consecutive_recon_mismatches,
                "diffs_count": len(diffs),
                "overfill_detected": overfill_detected,
                "uncertain_orders_count": len(uncertain_after),
            },
        )

        if overfill_detected and not self._wal.halted:
            self._wal.append(
                event_id=self._next_event_id("venue-halt", "SESSION"),
                ts_ns=now_ns,
                kind="VENUE_HALTED",
                client_order_id="SESSION",
                payload={"reason": "BROKER_RECONCILE_OVERFILL_ANOMALY"},
            )
        elif self._consecutive_recon_mismatches >= self._max_recon_mismatches and not self._wal.halted:
            self._wal.append(
                event_id=self._next_event_id("venue-halt", "SESSION"),
                ts_ns=now_ns,
                kind="VENUE_HALTED",
                client_order_id="SESSION",
                payload={
                    "reason": (
                        f"CONSECUTIVE_RECONCILE_MISMATCHES:"
                        f"{self._consecutive_recon_mismatches}>={self._max_recon_mismatches}"
                    )
                },
            )

        return {
            "clean": clean,
            "consecutive_mismatches": self._consecutive_recon_mismatches,
            "fills_recorded": fills_recorded,
            "halted": self._wal.halted,
            "local_positions": local_net,
            "broker_positions": broker_net,
            "overfill_detected": overfill_detected,
            "position_diffs": diffs,
            "reconciled_orders": reconciled_cids,
            "uncertain_orders": uncertain_after,
        }
