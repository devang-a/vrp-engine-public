"""Strictly read-only Upstox API v3 market data adapter (1-year Analytics Token).

Security guarantees:
- Reads the Analytics Token strictly from runtime env `UPSTOX_ANALYTICS_TOKEN`
  or encrypted macOS Keychain (`service="ai-daytrader-upstox"`, `account="analytics_token"`).
- Never stores, logs, or prints credentials or signed WebSocket URLs.
- Strictly read-only GET endpoints only; zero order submission methods exist here.
"""
from __future__ import annotations

from datetime import date, datetime
import http.client
import json
import math
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daytrader.core.clock import NS_PER_SEC, ns_to_ist_date, parse_ist_iso_to_ns
from daytrader.core.events import (
    BarEvent,
    OptionChainSnapshotEvent,
    OptionStrikeQuote,
    TickEvent,
)
from daytrader.domain.instruments import (
    Exchange,
    Instrument,
    InstrumentRegistry,
    OptionRight,
    make_index_option,
)

UPSTOX_API_BASE = "https://api.upstox.com"
KEYCHAIN_SERVICE = "ai-daytrader-upstox"
KEYCHAIN_ACCOUNT = "analytics_token"


def get_upstox_analytics_token() -> str:
    env_tok = os.environ.get("UPSTOX_ANALYTICS_TOKEN", "").strip()
    if env_tok:
        return env_tok
    try:
        proc = subprocess.run(
            [
                "security",
                "find-generic-password",
                "-s",
                KEYCHAIN_SERVICE,
                "-a",
                KEYCHAIN_ACCOUNT,
                "-w",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except Exception:
        pass
    return ""


def _finite_float(val: Any, default: Optional[float] = 0.0) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return default
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    return num if math.isfinite(num) else default


def _safe_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(num):
        return default
    return max(0, int(num))


def parse_upstox_candles(
    candles_raw: Sequence[Sequence[Any]],
    instrument_id: str,
    interval_sec: int,
) -> List[BarEvent]:
    """Parse Upstox v3 candle arrays `[ts_iso, o, h, l, c, vol, oi]` into chronological BarEvents."""
    parsed = []
    for row in candles_raw:
        if len(row) < 6:
            continue
        ts_open_ns = parse_ist_iso_to_ns(str(row[0]))
        o = _finite_float(row[1], None)
        h = _finite_float(row[2], None)
        l = _finite_float(row[3], None)
        c = _finite_float(row[4], None)
        if o is None or h is None or l is None or c is None or min(o, h, l, c) <= 0.0 or h < l:
            continue
        vol = _safe_int(row[5], 0)
        oi = _safe_int(row[6], 0) if len(row) > 6 else 0
        parsed.append((ts_open_ns, o, h, l, c, vol, oi))

    parsed.sort(key=lambda x: x[0])  # Upstox returns newest-first; sort strictly oldest-first

    bars: List[BarEvent] = []
    cum_pv = 0.0
    cum_v = 0
    session = None
    for ts_open_ns, o, h, l, c, vol, oi in parsed:
        day = ns_to_ist_date(ts_open_ns)
        if day != session:
            cum_pv, cum_v, session = 0.0, 0, day
        typical = (h + l + c) / 3.0
        eff_v = vol if vol > 0 else 1
        cum_pv += typical * eff_v
        cum_v += eff_v
        vwap = round(cum_pv / max(1, cum_v), 4)
        bars.append(
            BarEvent(
                ts_open_ns=ts_open_ns,
                ts_close_ns=ts_open_ns + interval_sec * NS_PER_SEC,
                instrument_id=instrument_id,
                interval_sec=interval_sec,
                open=o,
                high=h,
                low=l,
                close=c,
                volume=vol,
                vwap=vwap,
                oi=oi,
            )
        )
    return bars


def _option_exchange_prefix(
    underlying: str,
    ukey: str = "",
    exchange: Optional[Exchange] = None,
) -> str:
    if exchange is not None:
        return exchange.value
    ukey_up = ukey.strip().upper()
    if ukey_up.startswith(("BSE_FO|", "BFO|", "BSE_INDEX|")):
        return Exchange.BFO.value
    if ukey_up.startswith(("NSE_FO|", "NFO|", "NSE_INDEX|")):
        return Exchange.NFO.value
    if underlying.strip().upper() in ("SENSEX", "BANKEX", "SENSEX50"):
        return Exchange.BFO.value
    return Exchange.NFO.value


def parse_upstox_option_chain(
    payload_rows: Sequence[Dict[str, Any]],
    underlying: str,
    expiry: str,
    ts_event_ns: int,
    registry: Optional[InstrumentRegistry] = None,
    atm_window_strikes: Optional[int] = None,
    validation_out: Optional[Dict[str, Any]] = None,
    exchange: Optional[Exchange] = None,
) -> Tuple[OptionChainSnapshotEvent, List[TickEvent]]:
    """Parse Upstox `/v2/option/chain` rows into OptionChainSnapshotEvent + option TickEvents.

    Rejects non-finite prices/Greeks and validates row expiry + broker keys against `registry`.
    """
    mismatched_expiry_rows = 0
    key_mismatches: List[str] = []
    observed_keys: Dict[str, str] = {}

    valid_rows: List[Tuple[float, Dict[str, Any]]] = []
    spot = 0.0
    for r in payload_rows:
        if not isinstance(r, dict):
            continue
        row_expiry = str(r.get("expiry") or "").strip()
        if row_expiry and row_expiry != expiry:
            mismatched_expiry_rows += 1
            continue
        sp = _finite_float(r.get("underlying_spot_price"), None)
        if spot <= 0.0 and sp is not None and sp > 0.0:
            spot = sp
        strike_val = _finite_float(r.get("strike_price"), None)
        if strike_val is None or strike_val <= 0.0:
            continue
        valid_rows.append((strike_val, r))

    valid_rows.sort(key=lambda item: item[0])
    if atm_window_strikes is not None and spot > 0.0 and valid_rows:
        atm_idx = min(
            range(len(valid_rows)),
            key=lambda i: abs(valid_rows[i][0] - spot),
        )
        lo = max(0, atm_idx - atm_window_strikes)
        hi = min(len(valid_rows), atm_idx + atm_window_strikes + 1)
        valid_rows = valid_rows[lo:hi]

    strike_quotes: List[OptionStrikeQuote] = []
    ticks: List[TickEvent] = []

    for strike, row in valid_rows:
        strike_str = str(int(strike)) if strike.is_integer() else f"{strike:.2f}"

        def _extract_side(side_obj: Optional[Dict[str, Any]], right: OptionRight) -> Tuple[Optional[str], float, float, float, int, float, float]:
            if not isinstance(side_obj, dict):
                return None, 0.0, 0.0, 0.0, 0, 0.0, 0.0
            ukey = str(side_obj.get("instrument_key") or "").strip()
            md = side_obj.get("market_data") or {}
            gr = side_obj.get("option_greeks") or {}
            if not isinstance(md, dict):
                md = {}
            if not isinstance(gr, dict):
                gr = {}

            raw_ltp = md.get("ltp")
            ltp_opt = _finite_float(raw_ltp, None) if raw_ltp is not None else 0.0
            raw_bid = md.get("bid_price")
            bid_opt = _finite_float(raw_bid, None) if raw_bid is not None else 0.0
            raw_ask = md.get("ask_price")
            ask_opt = _finite_float(raw_ask, None) if raw_ask is not None else 0.0

            prices_valid = (
                ltp_opt is not None
                and ltp_opt >= 0.0
                and bid_opt is not None
                and bid_opt >= 0.0
                and ask_opt is not None
                and ask_opt >= 0.0
            )
            ltp = ltp_opt if (ltp_opt is not None and ltp_opt >= 0.0) else 0.0
            bid = bid_opt if (bid_opt is not None and bid_opt >= 0.0) else 0.0
            ask = ask_opt if (ask_opt is not None and ask_opt >= 0.0) else 0.0

            bid_qty = _safe_int(md.get("bid_qty"), 0)
            ask_qty = _safe_int(md.get("ask_qty"), 0)
            vol = _safe_int(md.get("volume"), 0)
            oi = _safe_int(md.get("oi"), 0)

            iv_opt = _finite_float(gr.get("iv"), None)
            delta_opt = _finite_float(gr.get("delta"), None)
            gamma_opt = _finite_float(gr.get("gamma"), None)
            theta_opt = _finite_float(gr.get("theta"), None)
            vega_opt = _finite_float(gr.get("vega"), None)

            iv_q = iv_opt if iv_opt is not None else 0.0
            delta_q = delta_opt if delta_opt is not None else 0.0

            exch_prefix = _option_exchange_prefix(underlying, ukey, exchange)
            expected_cid = f"{exch_prefix}:OPT:{underlying.upper()}:{expiry}:{strike_str}:{right.value}"
            cid: Optional[str] = None
            if registry is not None and ukey:
                inst = registry.from_upstox_key(ukey)
                if (
                    inst is not None
                    and inst.expiry == expiry
                    and inst.right == right
                    and inst.strike is not None
                    and abs(inst.strike - strike) < 1e-6
                ):
                    cid = inst.canonical_id
                else:
                    key_mismatches.append(f"{expected_cid}:{ukey}")
                    cid = expected_cid
                reg_by_cid = registry.find(cid)
                if reg_by_cid is None or reg_by_cid.upstox_key != ukey:
                    if f"{expected_cid}:{ukey}" not in key_mismatches:
                        key_mismatches.append(f"{expected_cid}:{ukey}")
            elif cid is None:
                cid = expected_cid

            if ukey:
                observed_keys[cid] = ukey

            if prices_valid and ltp > 0.0:
                ticks.append(
                    TickEvent(
                        ts_event_ns=ts_event_ns,
                        instrument_id=cid,
                        ltp=ltp,
                        bid=bid,
                        ask=ask,
                        bid_qty=bid_qty,
                        ask_qty=ask_qty,
                        volume=vol,
                        oi=oi,
                        iv=iv_opt,
                        delta=delta_opt,
                        gamma=gamma_opt,
                        theta=theta_opt,
                        vega=vega_opt,
                    )
                )
            return cid, ltp, bid, ask, oi, iv_q, delta_q

        c_id, c_ltp, c_bid, c_ask, c_oi, c_iv, c_delta = _extract_side(
            row.get("call_options"), OptionRight.CE
        )
        p_id, p_ltp, p_bid, p_ask, p_oi, p_iv, p_delta = _extract_side(
            row.get("put_options"), OptionRight.PE
        )
        strike_quotes.append(
            OptionStrikeQuote(
                strike=strike,
                call_id=c_id,
                put_id=p_id,
                call_ltp=c_ltp,
                call_bid=c_bid,
                call_ask=c_ask,
                call_oi=c_oi,
                call_iv=c_iv,
                call_delta=c_delta,
                put_ltp=p_ltp,
                put_bid=p_bid,
                put_ask=p_ask,
                put_oi=p_oi,
                put_iv=p_iv,
                put_delta=p_delta,
            )
        )

    if validation_out is not None:
        validation_out.clear()
        validation_out.update(
            {
                "mismatched_expiry_rows": mismatched_expiry_rows,
                "key_mismatches": key_mismatches,
                "observed_keys": observed_keys,
            }
        )

    snap = OptionChainSnapshotEvent(
        ts_event_ns=ts_event_ns,
        underlying=underlying.upper(),
        expiry=expiry,
        spot_price=spot,
        strikes=tuple(strike_quotes),
    )
    return snap, ticks


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Never follow HTTP 3xx redirects on bearer-authenticated API calls."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "Redirect blocked", headers, fp)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def normalize_upstox_tick_size(raw: Any, default: float = 0.05) -> float:
    """Normalize Upstox tick_size to INR (Upstox contract API reports paise, e.g. 5.0 -> ₹0.05)."""
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return default
    if not (val > 0 and val == val) or val == float("inf"):
        return default
    # NSE/BSE equity & F&O tick sizes are in [₹0.01, ₹0.25]; values >= 1.0 are paise.
    if val >= 1.0:
        val = val / 100.0
    return round(max(0.01, val), 4)


class UpstoxV3Client:
    """Read-only Upstox API v2/v3 REST market-data client (Analytics Token)."""

    def __init__(self, access_token: Optional[str] = None, timeout: int = 15) -> None:
        raw_token = access_token if access_token is not None else get_upstox_analytics_token()
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_token):
            # Reject CR/LF/NUL/control bytes before http.client can echo the token in an exception.
            raise ValueError("Upstox Analytics Token contains invalid control characters")
        self._token = raw_token.strip()
        if not self._token:
            raise RuntimeError(
                "Upstox Analytics Token not found in UPSTOX_ANALYTICS_TOKEN env or macOS Keychain "
                f"(service={KEYCHAIN_SERVICE}, account={KEYCHAIN_ACCOUNT})."
            )
        self._timeout = timeout
        self.last_chain_validation: Dict[str, Any] = {}

    def _get_json(self, path: str) -> Dict[str, Any]:
        url = UPSTOX_API_BASE + path
        req = urllib.request.Request(
            url,
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {self._token}",
                "User-Agent": "ai-daytrader-upstox-v3/0.1",
            },
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            code = exc.code
            try:
                exc.close()
            except Exception:
                pass
            # Authorization responses and transport errors may contain signed URLs.
            raise RuntimeError(f"Upstox read-only GET failed HTTP {code}") from None
        except (
            urllib.error.URLError,
            TimeoutError,
            ConnectionResetError,
            http.client.HTTPException,
            OSError,
        ):
            raise RuntimeError("Upstox read-only GET network failure") from None
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise RuntimeError("Upstox read-only GET invalid JSON response") from None

    def market_status(self, exchange: str = "NSE") -> Dict[str, Any]:
        return self._get_json(f"/v2/market/status/{urllib.parse.quote(exchange)}")

    def check_ws_v3_authorized(self) -> bool:
        data = self._get_json("/v3/feed/market-data-feed/authorize")
        uri = str((data.get("data") or {}).get("authorized_redirect_uri") or "")
        return uri.startswith("wss://")

    def fetch_option_contracts(
        self,
        underlying_key: str = "NSE_INDEX|Nifty 50",
        underlying_symbol: str = "NIFTY",
        expiry_date: Optional[str] = None,
    ) -> List[Instrument]:
        qs = f"instrument_key={urllib.parse.quote(underlying_key)}"
        if expiry_date:
            qs += f"&expiry_date={urllib.parse.quote(expiry_date)}"
        payload = self._get_json(f"/v2/option/contract?{qs}")
        out: List[Instrument] = []
        for row in payload.get("data") or []:
            if not isinstance(row, dict):
                continue
            itype = str(row.get("instrument_type") or "").upper()
            if itype not in ("CE", "PE"):
                continue
            strike = _finite_float(row.get("strike_price"), None)
            lot_size = _safe_int(row.get("lot_size"), 0)
            expiry = str(row.get("expiry") or "").strip()
            ukey = str(row.get("instrument_key") or "").strip()
            if strike is None or strike <= 0.0 or lot_size <= 0 or not expiry or not ukey:
                continue
            if len(expiry) != 10:
                continue
            try:
                date.fromisoformat(expiry)
            except ValueError:
                continue
            raw_exch = row.get("segment") or row.get("exchange")
            if raw_exch:
                exch_str = str(raw_exch).upper()
                exch = Exchange.BFO if "BSE" in exch_str or "BFO" in exch_str else Exchange.NFO
            else:
                exch = (
                    Exchange.BFO
                    if _option_exchange_prefix(underlying_symbol, ukey) == "BFO"
                    else Exchange.NFO
                )
            try:
                inst = make_index_option(
                    underlying=underlying_symbol,
                    expiry=expiry,
                    strike=strike,
                    right=OptionRight(itype),
                    lot_size=lot_size,
                    freeze_quantity=_safe_int(row.get("freeze_quantity"), 0),
                    tick_size=normalize_upstox_tick_size(row.get("tick_size"), default=0.05),
                    is_weekly=bool(row.get("weekly", True)),
                    exchange=exch,
                    upstox_key=ukey,
                    zerodha_symbol=str(row.get("trading_symbol") or ""),
                )
            except (TypeError, ValueError):
                continue
            out.append(inst)
        return out

    def fetch_option_chain(
        self,
        underlying_key: str,
        underlying_symbol: str,
        expiry_date: str,
        ts_event_ns: Optional[int] = None,
        registry: Optional[InstrumentRegistry] = None,
        atm_window_strikes: Optional[int] = 10,
    ) -> Tuple[OptionChainSnapshotEvent, List[TickEvent]]:
        qs = (
            f"instrument_key={urllib.parse.quote(underlying_key)}"
            f"&expiry_date={urllib.parse.quote(expiry_date)}"
        )
        payload = self._get_json(f"/v2/option/chain?{qs}")
        # Stamp observation availability strictly AFTER response receipt when caller omits ts_event_ns.
        observed_ns = time.time_ns() if ts_event_ns is None else int(ts_event_ns)
        validation: Dict[str, Any] = {}
        inferred_exchange = (
            Exchange.BFO
            if underlying_key.strip().upper().startswith(("BSE_", "BFO|"))
            or underlying_symbol.strip().upper() in ("SENSEX", "BANKEX", "SENSEX50")
            else Exchange.NFO
        )
        snap, ticks = parse_upstox_option_chain(
            payload_rows=payload.get("data") or [],
            underlying=underlying_symbol,
            expiry=expiry_date,
            ts_event_ns=observed_ns,
            registry=registry,
            atm_window_strikes=atm_window_strikes,
            validation_out=validation,
            exchange=inferred_exchange,
        )
        self.last_chain_validation = validation
        return snap, ticks

    def fetch_quotes(
        self,
        upstox_keys: Sequence[str],
        ts_event_ns: int,
        registry: InstrumentRegistry,
    ) -> List[TickEvent]:
        if not upstox_keys:
            return []
        joined = ",".join(upstox_keys)
        payload = self._get_json(
            f"/v2/market-quote/quotes?instrument_key={urllib.parse.quote(joined)}"
        )
        ticks: List[TickEvent] = []
        for _k, row in (payload.get("data") or {}).items():
            if not isinstance(row, dict):
                continue
            ukey = str(row.get("instrument_token") or "")
            inst = registry.from_upstox_key(ukey)
            if inst is None:
                continue
            ltp = _finite_float(row.get("last_price"), None)
            depth = row.get("depth") or {}
            buys = depth.get("buy") or []
            sells = depth.get("sell") or []
            bid = _finite_float(buys[0].get("price"), None) if buys and isinstance(buys[0], dict) else 0.0
            bid_qty = _safe_int(buys[0].get("quantity"), 0) if buys and isinstance(buys[0], dict) else 0
            ask = _finite_float(sells[0].get("price"), None) if sells and isinstance(sells[0], dict) else 0.0
            ask_qty = _safe_int(sells[0].get("quantity"), 0) if sells and isinstance(sells[0], dict) else 0
            vol = _safe_int(row.get("volume"), 0)
            oi = _safe_int(row.get("oi"), 0)
            if (
                ltp is not None
                and ltp > 0.0
                and bid is not None
                and bid >= 0.0
                and ask is not None
                and ask >= 0.0
            ):
                ticks.append(
                    TickEvent(
                        ts_event_ns=ts_event_ns,
                        instrument_id=inst.canonical_id,
                        ltp=ltp,
                        bid=bid,
                        ask=ask,
                        bid_qty=bid_qty,
                        ask_qty=ask_qty,
                        volume=vol,
                        oi=oi,
                    )
                )
        return ticks

    def fetch_historical_candles_v3(
        self,
        upstox_key: str,
        instrument_id: str,
        to_date: str,
        from_date: str,
        unit: str = "minutes",
        interval: int = 1,
    ) -> List[BarEvent]:
        enc_key = urllib.parse.quote(upstox_key, safe="")
        path = (
            f"/v3/historical-candle/{enc_key}/{unit}/{interval}/{to_date}/{from_date}"
        )
        payload = self._get_json(path)
        interval_sec = interval * (60 if unit == "minutes" else 3600 if unit == "hours" else 86400)
        candles = (payload.get("data") or {}).get("candles") or []
        return parse_upstox_candles(candles, instrument_id=instrument_id, interval_sec=interval_sec)

    def fetch_intraday_candles_v3(
        self,
        upstox_key: str,
        instrument_id: str,
        unit: str = "minutes",
        interval: int = 1,
    ) -> List[BarEvent]:
        enc_key = urllib.parse.quote(upstox_key, safe="")
        path = f"/v3/historical-candle/intraday/{enc_key}/{unit}/{interval}"
        payload = self._get_json(path)
        interval_sec = interval * (60 if unit == "minutes" else 3600 if unit == "hours" else 86400)
        candles = (payload.get("data") or {}).get("candles") or []
        return parse_upstox_candles(candles, instrument_id=instrument_id, interval_sec=interval_sec)
