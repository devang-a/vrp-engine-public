"""Strictly read-only bridge to ai-portfolio's daily NSE SQLite database.

Opens eq_daily.sqlite in SQLite read-only URI mode (?mode=ro) so ai-daytrader
can rank liquid intraday NSE Equity MIS candidates (turnover, ATR%, ASM/ESM
surveillance exclusion, ISIN mapping) without ever modifying ai-portfolio.
"""
from __future__ import annotations

import sqlite3
import statistics
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from daytrader.domain.instruments import Instrument, make_equity_mis

DEFAULT_AI_PORTFOLIO_DB = Path(
    "/path/to/ai-portfolio/data/derived/eq_daily.sqlite"
)


@dataclass(frozen=True)
class DailyEquityCandidate:
    symbol: str
    isin: str
    last_date: str
    last_close: float
    median_turnover_cr: float
    atr14_pct: float
    price_band: str
    remarks: str
    is_asm_esm: bool
    industry: str

    def to_instrument(self) -> Instrument:
        return make_equity_mis(
            symbol=self.symbol,
            isin=self.isin,
            is_asm_esm=self.is_asm_esm,
        )


def _is_surveillance_flagged(remarks: str, price_band: str) -> bool:
    rem = (remarks or "").upper()
    band = (price_band or "").upper().strip()
    if any(tag in rem for tag in ("ASM", "ESM", "GSM", "SURVEILLANCE", "IRP", "BZ", "BE")):
        return True
    if band in ("2", "5", "2%", "5%"):
        return True
    return False


def load_intraday_equity_candidates(
    db_path: Path = DEFAULT_AI_PORTFOLIO_DB,
    limit: int = 20,
    min_median_turnover_cr: float = 50.0,
    min_price: float = 100.0,
    max_price: float = 10000.0,
    exclude_surveillance: bool = True,
) -> List[DailyEquityCandidate]:
    """Rank liquid EQ-series NSE stocks for intraday MIS scanning (strictly read-only)."""
    if not db_path.exists():
        raise FileNotFoundError(f"Read-only NSE daily DB not found: {db_path}")

    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute("PRAGMA query_only = ON;")
        latest_row = con.execute("SELECT MAX(trade_date) FROM sessions").fetchone()
        if not latest_row or not latest_row[0]:
            return []
        dates = [
            r[0]
            for r in con.execute(
                "SELECT trade_date FROM sessions ORDER BY trade_date DESC LIMIT 21"
            ).fetchall()
        ]
        if not dates:
            return []
        min_date = dates[-1]
        latest_date = dates[0]

        sec_rows = {
            r[0]: (r[1], r[2] or "", r[3] or "", r[4] or "", int(r[5] or 0))
            for r in con.execute(
                "SELECT isin, symbol, price_band, remarks, industry, is_etf FROM securities WHERE series = 'EQ'"
            ).fetchall()
        }

        bar_rows = con.execute(
            """
            SELECT isin, trade_date, high, low, close, prev_close, turnover
            FROM daily_bars
            WHERE trade_date >= ? AND series = 'EQ'
            ORDER BY isin, trade_date ASC
            """,
            (min_date,),
        ).fetchall()
    finally:
        con.close()

    by_isin = {}
    for row in bar_rows:
        by_isin.setdefault(row[0], []).append(row)

    candidates: List[DailyEquityCandidate] = []
    for isin, rows in by_isin.items():
        if len(rows) < 10 or rows[-1][1] != latest_date:
            continue
        meta = sec_rows.get(isin)
        if meta is None:
            continue
        symbol, price_band, remarks, industry, is_etf = meta
        if is_etf:
            continue
        flagged = _is_surveillance_flagged(remarks, price_band)
        if exclude_surveillance and flagged:
            continue

        last_close = float(rows[-1][4])
        if not (min_price <= last_close <= max_price):
            continue

        turnovers_cr = [float(r[6]) / 1e7 for r in rows[-20:]]
        med_to = statistics.median(turnovers_cr)
        if med_to < min_median_turnover_cr:
            continue

        trs = []
        for _isin, _dt, hi, lo, cl, prev_cl, _to in rows[-14:]:
            tr = max(hi - lo, abs(hi - prev_cl), abs(lo - prev_cl))
            if cl > 0:
                trs.append(tr / cl * 100.0)
        atr_pct = statistics.mean(trs) if trs else 0.0

        candidates.append(
            DailyEquityCandidate(
                symbol=symbol,
                isin=isin,
                last_date=latest_date,
                last_close=round(last_close, 2),
                median_turnover_cr=round(med_to, 2),
                atr14_pct=round(atr_pct, 3),
                price_band=price_band,
                remarks=remarks,
                is_asm_esm=flagged,
                industry=industry,
            )
        )

    candidates.sort(key=lambda c: (c.median_turnover_cr, c.atr14_pct), reverse=True)
    return candidates[:limit]
