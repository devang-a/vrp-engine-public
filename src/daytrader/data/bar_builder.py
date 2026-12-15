"""Deterministic tick-to-bar OHLCV + cumulative intraday VWAP aggregator.

Avoids relying on CDN-cached REST intraday endpoints during live trading:
every 1m/5m bar is built deterministically from incoming WebSocket ticks.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import math
from typing import Dict, List, Optional, Tuple

from daytrader.core.clock import IST, NS_PER_SEC, ns_to_ist_date
from daytrader.core.events import BarEvent, TickEvent


@dataclass
class _WorkingBar:
    bucket_start_ns: int
    open: float
    high: float
    low: float
    close: float
    volume: int
    oi: int


class BarBuilder:
    """Aggregates TickEvents into aligned interval BarEvents with cumulative session VWAP."""

    def __init__(self, interval_sec: int = 60, *, baseline_late_start: bool = False) -> None:
        if interval_sec <= 0:
            raise ValueError(f"interval_sec must be positive: {interval_sec}")
        self.interval_sec = interval_sec
        self.baseline_late_start = baseline_late_start
        self._step_ns = interval_sec * NS_PER_SEC
        self._working: Dict[str, _WorkingBar] = {}
        self._last_ts_ns: Dict[str, int] = {}
        self._last_cum_vol: Dict[str, int] = {}
        self._last_session_date: Dict[str, str] = {}
        self._vwap_num: Dict[str, float] = {}
        self._vwap_den: Dict[str, int] = {}

    def _is_late_session_start(self, ts_event_ns: int) -> bool:
        local = datetime.fromtimestamp(ts_event_ns / NS_PER_SEC, tz=IST)
        session_open = local.replace(hour=9, minute=15, second=0, microsecond=0)
        open_ns = int(session_open.timestamp() * NS_PER_SEC)
        return ts_event_ns >= open_ns + self._step_ns

    def _current_vwap(self, iid: str, fallback_price: float) -> float:
        den = self._vwap_den.get(iid, 0)
        if den > 0:
            return round(self._vwap_num.get(iid, 0.0) / den, 4)
        return round(fallback_price, 4)

    def on_tick(self, tick: TickEvent) -> Optional[BarEvent]:
        """Ingest one tick; returns a finalized BarEvent when the previous bucket closes."""
        if not math.isfinite(tick.ltp) or tick.ltp <= 0.0:
            return None
        iid = tick.instrument_id
        # Reject ANY out-of-order late tick (including same-minute late ticks) before mutating state.
        last_ts = self._last_ts_ns.get(iid)
        if last_ts is not None and tick.ts_event_ns < last_ts:
            return None
        bucket_start = (tick.ts_event_ns // self._step_ns) * self._step_ns
        cur = self._working.get(iid)
        if cur is not None and bucket_start < cur.bucket_start_ns:
            return None
        self._last_ts_ns[iid] = tick.ts_event_ns

        tick_date = ns_to_ist_date(tick.ts_event_ns)
        closed: Optional[BarEvent] = None
        if cur is not None and bucket_start > cur.bucket_start_ns:
            # Finalize previous bar with PRIOR session VWAP before incorporating the new tick.
            prev_vwap = self._current_vwap(iid, cur.close)
            closed = BarEvent(
                ts_open_ns=cur.bucket_start_ns,
                ts_close_ns=cur.bucket_start_ns + self._step_ns,
                instrument_id=iid,
                interval_sec=self.interval_sec,
                open=cur.open,
                high=cur.high,
                low=cur.low,
                close=cur.close,
                volume=cur.volume,
                vwap=prev_vwap,
                oi=cur.oi,
            )

        tick_vol = max(0, int(tick.volume))
        if self._last_session_date.get(iid) != tick_date:
            self._last_session_date[iid] = tick_date
            if self.baseline_late_start and self._is_late_session_start(tick.ts_event_ns):
                # Mid-session start: baseline cumulative day volume so the first bar does not
                # absorb all morning volume prior to subscription.
                self._last_cum_vol[iid] = tick_vol
            else:
                self._last_cum_vol[iid] = 0
            self._vwap_num[iid] = 0.0
            self._vwap_den[iid] = 0

        prev_cum = self._last_cum_vol.get(iid, 0)
        # Never inflate bar volume if a same-session cumulative counter regresses.
        if tick_vol >= prev_cum:
            delta_vol = tick_vol - prev_cum
            self._last_cum_vol[iid] = tick_vol
        else:
            delta_vol = 0

        # Weight VWAP strictly by positive traded-volume deltas (never quote-only zero-volume ticks).
        if delta_vol > 0:
            self._vwap_num[iid] = self._vwap_num.get(iid, 0.0) + tick.ltp * delta_vol
            self._vwap_den[iid] = self._vwap_den.get(iid, 0) + delta_vol

        if cur is None or closed is not None:
            self._working[iid] = _WorkingBar(
                bucket_start_ns=bucket_start,
                open=tick.ltp,
                high=tick.ltp,
                low=tick.ltp,
                close=tick.ltp,
                volume=delta_vol,
                oi=tick.oi,
            )
            return closed

        cur.high = max(cur.high, tick.ltp)
        cur.low = min(cur.low, tick.ltp)
        cur.close = tick.ltp
        cur.volume += delta_vol
        cur.oi = tick.oi
        return None

    def flush_all(self) -> List[BarEvent]:
        out: List[BarEvent] = []
        for iid, cur in list(self._working.items()):
            vwap = self._current_vwap(iid, cur.close)
            out.append(
                BarEvent(
                    ts_open_ns=cur.bucket_start_ns,
                    ts_close_ns=cur.bucket_start_ns + self._step_ns,
                    instrument_id=iid,
                    interval_sec=self.interval_sec,
                    open=cur.open,
                    high=cur.high,
                    low=cur.low,
                    close=cur.close,
                    volume=cur.volume,
                    vwap=vwap,
                    oi=cur.oi,
                )
            )
        self._working.clear()
        return out
