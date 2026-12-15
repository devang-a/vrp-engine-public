"""Canonical instrument domain models for NSE Equity MIS and Index F&O.

No strategy, risk check, or OMS module ever operates on broker-specific symbol
formats (Upstox `NSE_EQ|INE...`, Zerodha `NSE:RELIANCE`, etc.). Adapters map
at the system boundary into canonical InstrumentId instances:

- Equity MIS:   NSE:EQ:ICICIBANK
- Index Future: NFO:FUT:NIFTY:2026-11-26
- Index Option: NFO:OPT:NIFTY:2026-11-26:25600:CE
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from enum import Enum
from typing import Dict, List, Optional, Tuple


class Segment(str, Enum):
    EQUITY_MIS = "EQUITY_MIS"
    INDEX_FUTURE = "INDEX_FUTURE"
    INDEX_OPTION = "INDEX_OPTION"


class Exchange(str, Enum):
    NSE = "NSE"
    NFO = "NFO"
    BSE = "BSE"
    BFO = "BFO"


class OptionRight(str, Enum):
    CE = "CE"
    PE = "PE"


class ProductType(str, Enum):
    MIS = "MIS"
    NRML = "NRML"


@dataclass(frozen=True)
class Instrument:
    """Immutable canonical instrument specification hydrated daily at 08:30 IST."""

    canonical_id: str
    exchange: Exchange
    segment: Segment
    symbol: str
    tick_size: float = 0.05
    lot_size: int = 1
    freeze_quantity: int = 0  # 0 means no exchange freeze limit
    isin: Optional[str] = None
    underlying: Optional[str] = None
    expiry: Optional[str] = None  # YYYY-MM-DD
    strike: Optional[float] = None
    right: Optional[OptionRight] = None
    is_weekly: bool = False
    is_asm_esm: bool = False
    lower_circuit: Optional[float] = None
    upper_circuit: Optional[float] = None
    upstox_key: Optional[str] = None
    zerodha_symbol: Optional[str] = None
    kotak_symbol: Optional[str] = None
    kotak_segment: Optional[str] = None
    kotak_token: Optional[str] = None

    def __post_init__(self) -> None:
        if isinstance(self.tick_size, bool) or not math.isfinite(self.tick_size) or self.tick_size <= 0:
            raise ValueError(f"tick_size must be finite and positive: {self.tick_size}")
        if isinstance(self.lot_size, bool) or self.lot_size <= 0:
            raise ValueError(f"lot_size must be positive: {self.lot_size}")
        if self.expiry is not None:
            try:
                date.fromisoformat(self.expiry)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Invalid ISO expiry date: {self.expiry!r}") from exc
        if self.strike is not None and (
            isinstance(self.strike, bool) or not math.isfinite(self.strike) or self.strike <= 0
        ):
            raise ValueError(f"strike must be finite and positive: {self.strike}")
        if self.segment == Segment.INDEX_OPTION:
            if not self.expiry or self.strike is None or self.right is None:
                raise ValueError(f"INDEX_OPTION requires expiry, strike, right: {self.canonical_id}")
        if self.segment == Segment.INDEX_FUTURE and not self.expiry:
            raise ValueError(f"INDEX_FUTURE requires expiry: {self.canonical_id}")

    @property
    def book_name(self) -> str:
        return "equity_mis" if self.segment == Segment.EQUITY_MIS else "index_fno"

    @property
    def default_product(self) -> ProductType:
        return ProductType.MIS if self.segment == Segment.EQUITY_MIS else ProductType.NRML


def make_equity_mis(
    symbol: str,
    isin: str,
    tick_size: float = 0.05,
    is_asm_esm: bool = False,
    lower_circuit: Optional[float] = None,
    upper_circuit: Optional[float] = None,
    kotak_symbol: Optional[str] = None,
    kotak_segment: Optional[str] = None,
    kotak_token: Optional[str] = None,
) -> Instrument:
    sym = symbol.upper().strip()
    return Instrument(
        canonical_id=f"NSE:EQ:{sym}",
        exchange=Exchange.NSE,
        segment=Segment.EQUITY_MIS,
        symbol=sym,
        tick_size=tick_size,
        lot_size=1,
        freeze_quantity=0,
        isin=isin,
        underlying=sym,
        is_asm_esm=is_asm_esm,
        lower_circuit=lower_circuit,
        upper_circuit=upper_circuit,
        upstox_key=f"NSE_EQ|{isin}",
        zerodha_symbol=f"NSE:{sym}",
        kotak_symbol=kotak_symbol if kotak_symbol is not None else f"{sym}-EQ",
        kotak_segment=kotak_segment if kotak_segment is not None else "nse_cm",
        kotak_token=kotak_token,
    )


def make_index_future(
    underlying: str,
    expiry: str,
    lot_size: int,
    freeze_quantity: int,
    tick_size: float = 0.05,
    exchange: Exchange = Exchange.NFO,
    upstox_key: Optional[str] = None,
    zerodha_symbol: Optional[str] = None,
    kotak_symbol: Optional[str] = None,
    kotak_segment: Optional[str] = None,
    kotak_token: Optional[str] = None,
) -> Instrument:
    und = underlying.upper().strip()
    return Instrument(
        canonical_id=f"{exchange.value}:FUT:{und}:{expiry}",
        exchange=exchange,
        segment=Segment.INDEX_FUTURE,
        symbol=f"{und}_{expiry}_FUT",
        tick_size=tick_size,
        lot_size=lot_size,
        freeze_quantity=freeze_quantity,
        underlying=und,
        expiry=expiry,
        upstox_key=upstox_key,
        zerodha_symbol=zerodha_symbol,
        kotak_symbol=kotak_symbol,
        kotak_segment=kotak_segment,
        kotak_token=kotak_token,
    )


def make_index_option(
    underlying: str,
    expiry: str,
    strike: float,
    right: OptionRight,
    lot_size: int,
    freeze_quantity: int,
    tick_size: float = 0.05,
    is_weekly: bool = True,
    exchange: Exchange = Exchange.NFO,
    upstox_key: Optional[str] = None,
    zerodha_symbol: Optional[str] = None,
    kotak_symbol: Optional[str] = None,
    kotak_segment: Optional[str] = None,
    kotak_token: Optional[str] = None,
) -> Instrument:
    und = underlying.upper().strip()
    strike_str = str(int(strike)) if float(strike).is_integer() else f"{strike:.2f}"
    return Instrument(
        canonical_id=f"{exchange.value}:OPT:{und}:{expiry}:{strike_str}:{right.value}",
        exchange=exchange,
        segment=Segment.INDEX_OPTION,
        symbol=f"{und}_{expiry}_{strike_str}_{right.value}",
        tick_size=tick_size,
        lot_size=lot_size,
        freeze_quantity=freeze_quantity,
        underlying=und,
        expiry=expiry,
        strike=float(strike),
        right=right,
        is_weekly=is_weekly,
        upstox_key=upstox_key,
        zerodha_symbol=zerodha_symbol,
        kotak_symbol=kotak_symbol,
        kotak_segment=kotak_segment,
        kotak_token=kotak_token,
    )


_KOTAK_SEG_ALIASES: Dict[str, str] = {
    "nfo": "nse_fo",
    "bfo": "bse_fo",
    "nse": "nse_cm",
    "bse": "bse_cm",
}


def _norm_kotak_segment(kotak_segment: Optional[str]) -> Optional[str]:
    if not kotak_segment:
        return None
    seg = kotak_segment.strip().lower()
    if not seg:
        return None
    return _KOTAK_SEG_ALIASES.get(seg, seg)


class InstrumentRegistry:
    """In-memory bidirectional lookup across canonical IDs, ISINs, and broker keys."""

    def __init__(self) -> None:
        self._by_id: Dict[str, Instrument] = {}
        self._by_upstox: Dict[str, Instrument] = {}
        self._by_zerodha: Dict[str, Instrument] = {}
        self._by_kotak: Dict[str, Instrument] = {}
        self._by_kotak_seg: Dict[Tuple[str, str], Instrument] = {}
        self._by_kotak_token: Dict[str, Instrument] = {}
        self._by_kotak_token_seg: Dict[Tuple[str, str], Instrument] = {}
        self._by_isin: Dict[str, Instrument] = {}
        self._by_symbol: Dict[str, Instrument] = {}

    def _remove_reverse_entries(self, inst: Instrument) -> None:
        """Remove all reverse-index entries currently pointing to `inst.canonical_id`,
        repointing shared unqualified aliases (symbol / kotak_symbol / kotak_token) to any
        other still-registered instrument that owns the same alias."""
        cid = inst.canonical_id
        if inst.upstox_key:
            cur = self._by_upstox.get(inst.upstox_key)
            if cur is not None and cur.canonical_id == cid:
                del self._by_upstox[inst.upstox_key]
        if inst.zerodha_symbol:
            cur = self._by_zerodha.get(inst.zerodha_symbol)
            if cur is not None and cur.canonical_id == cid:
                del self._by_zerodha[inst.zerodha_symbol]
        if inst.kotak_symbol:
            ksym = inst.kotak_symbol.strip()
            if ksym:
                cur = self._by_kotak.get(ksym)
                if cur is not None and cur.canonical_id == cid:
                    del self._by_kotak[ksym]
                    for other in self._by_id.values():
                        if other.canonical_id != cid and (other.kotak_symbol or "").strip() == ksym:
                            self._by_kotak[ksym] = other
                            break
                norm_seg = _norm_kotak_segment(inst.kotak_segment)
                if norm_seg:
                    cur_seg = self._by_kotak_seg.get((norm_seg, ksym))
                    if cur_seg is not None and cur_seg.canonical_id == cid:
                        del self._by_kotak_seg[(norm_seg, ksym)]
        if inst.kotak_token:
            ktok = inst.kotak_token.strip()
            if ktok:
                cur = self._by_kotak_token.get(ktok)
                if cur is not None and cur.canonical_id == cid:
                    del self._by_kotak_token[ktok]
                    for other in self._by_id.values():
                        if other.canonical_id != cid and (other.kotak_token or "").strip() == ktok:
                            self._by_kotak_token[ktok] = other
                            break
                norm_seg = _norm_kotak_segment(inst.kotak_segment)
                if norm_seg:
                    cur_seg = self._by_kotak_token_seg.get((norm_seg, ktok))
                    if cur_seg is not None and cur_seg.canonical_id == cid:
                        del self._by_kotak_token_seg[(norm_seg, ktok)]
        if inst.isin:
            cur = self._by_isin.get(inst.isin)
            if cur is not None and cur.canonical_id == cid:
                del self._by_isin[inst.isin]
        if inst.symbol:
            sym = inst.symbol.strip()
            if sym:
                cur = self._by_symbol.get(sym)
                if cur is not None and cur.canonical_id == cid:
                    del self._by_symbol[sym]
                    for other in self._by_id.values():
                        if other.canonical_id != cid and (other.symbol or "").strip() == sym:
                            self._by_symbol[sym] = other
                            break

    def register(self, inst: Instrument) -> None:
        if not isinstance(inst, Instrument):
            raise TypeError(f"Expected Instrument, got {type(inst).__name__}")
        ksym = inst.kotak_symbol.strip() if inst.kotak_symbol else ""
        ktok = inst.kotak_token.strip() if inst.kotak_token else ""
        norm_seg = _norm_kotak_segment(inst.kotak_segment)
        sym = inst.symbol.strip() if inst.symbol else ""

        # Atomically clear any superseded reverse-index aliases before indexing the replacement.
        existing = self._by_id.get(inst.canonical_id)
        if existing is not None:
            self._remove_reverse_entries(existing)

        self._by_id[inst.canonical_id] = inst
        if inst.upstox_key:
            self._by_upstox[inst.upstox_key] = inst
        if inst.zerodha_symbol:
            self._by_zerodha[inst.zerodha_symbol] = inst
        if ksym:
            self._by_kotak[ksym] = inst
            if norm_seg:
                self._by_kotak_seg[(norm_seg, ksym)] = inst
        if ktok:
            self._by_kotak_token[ktok] = inst
            if norm_seg:
                self._by_kotak_token_seg[(norm_seg, ktok)] = inst
        if inst.isin:
            self._by_isin[inst.isin] = inst
        if sym:
            self._by_symbol[sym] = inst

    def get(self, canonical_id: str) -> Instrument:
        return self._by_id[canonical_id]

    def find(self, canonical_id: str) -> Optional[Instrument]:
        return self._by_id.get(canonical_id)

    def from_upstox_key(self, upstox_key: str) -> Optional[Instrument]:
        return self._by_upstox.get(upstox_key)

    def from_zerodha_symbol(self, zerodha_symbol: str) -> Optional[Instrument]:
        return self._by_zerodha.get(zerodha_symbol)

    def from_kotak_symbol(
        self, kotak_symbol: str, kotak_segment: Optional[str] = None
    ) -> Optional[Instrument]:
        ksym = kotak_symbol.strip()
        norm_seg = _norm_kotak_segment(kotak_segment)
        if norm_seg:
            return self._by_kotak_seg.get((norm_seg, ksym))
        return self._by_kotak.get(ksym)

    def from_kotak_token(
        self, kotak_token: str, kotak_segment: Optional[str] = None
    ) -> Optional[Instrument]:
        ktok = kotak_token.strip()
        norm_seg = _norm_kotak_segment(kotak_segment)
        if norm_seg:
            return self._by_kotak_token_seg.get((norm_seg, ktok))
        return self._by_kotak_token.get(ktok)

    def from_isin(self, isin: str) -> Optional[Instrument]:
        return self._by_isin.get(isin)

    def from_symbol(self, symbol: str) -> Optional[Instrument]:
        return self._by_symbol.get(symbol.strip())

    def all_instruments(self) -> Tuple[Instrument, ...]:
        return tuple(self._by_id.values())

    def options_for(self, underlying: str, expiry: Optional[str] = None) -> List[Instrument]:
        und = underlying.upper().strip()
        out = [
            inst
            for inst in self._by_id.values()
            if inst.segment == Segment.INDEX_OPTION
            and inst.underlying == und
            and (expiry is None or inst.expiry == expiry)
        ]
        out.sort(key=lambda x: (x.expiry or "", x.strike or 0.0, x.right.value if x.right else ""))
        return out
