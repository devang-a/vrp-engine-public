"""Immutable typed market-data events and archive serialization helpers."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
from typing import Any, Dict, Optional, Tuple


def serialize_event(event: Any) -> Dict[str, Any]:
    """Deterministic JSON-safe dictionary representation of any dataclass event."""

    def _clean(obj: Any) -> Any:
        if isinstance(obj, Enum):
            return obj.value
        if isinstance(obj, dict):
            return {str(k): _clean(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [_clean(x) for x in obj]
        return obj

    payload = _clean(asdict(event))
    return {"event_type": type(event).__name__, "payload": payload}


@dataclass(frozen=True)
class TickEvent:
    ts_event_ns: int
    instrument_id: str
    ltp: float
    bid: float
    ask: float
    bid_qty: int = 0
    ask_qty: int = 0
    volume: int = 0
    oi: int = 0
    iv: Optional[float] = None
    delta: Optional[float] = None
    gamma: Optional[float] = None
    theta: Optional[float] = None
    vega: Optional[float] = None


@dataclass(frozen=True)
class BarEvent:
    ts_open_ns: int
    ts_close_ns: int
    instrument_id: str
    interval_sec: int
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float
    oi: int = 0


@dataclass(frozen=True)
class OptionStrikeQuote:
    strike: float
    call_id: Optional[str]
    put_id: Optional[str]
    call_ltp: float = 0.0
    call_bid: float = 0.0
    call_ask: float = 0.0
    call_oi: int = 0
    call_iv: float = 0.0
    call_delta: float = 0.0
    put_ltp: float = 0.0
    put_bid: float = 0.0
    put_ask: float = 0.0
    put_oi: int = 0
    put_iv: float = 0.0
    put_delta: float = 0.0


@dataclass(frozen=True)
class OptionChainSnapshotEvent:
    ts_event_ns: int
    underlying: str
    expiry: str
    spot_price: float
    strikes: Tuple[OptionStrikeQuote, ...]
