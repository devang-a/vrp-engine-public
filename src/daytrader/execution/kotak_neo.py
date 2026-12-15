"""Pure-stdlib read-only Kotak Neo Trade API v2 adapter.

Wire format verified against Kotak's official `Kotak-Neo/Kotak-neo-api-v2` repository:
- Login Step 1: `POST https://mis.kotaksecurities.com/login/1.0/tradeApiLogin`
- Login Step 2: `POST https://mis.kotaksecurities.com/login/1.0/tradeApiValidate`
- Scrip Master: `GET <baseUrl>/script-details/1.0/masterscrip/file-paths`
- Read-only:    `GET <baseUrl>/quick/user/positions`, `GET <baseUrl>/quick/user/orders`,
                `POST <baseUrl>/quick/user/limits` (form-encoded `jData`)

Hard safety guarantees:
1. Strictly read-only in the `paper_only` architecture: `place_order`, `modify_order`, and
   `cancel_order` unconditionally raise `KotakSafetyError` before any network/transport call,
   even if called with forged live policy flags or `allow_live_orders=True`.
2. Zero secrets in code, logs, exceptions, or reprs. Reads credentials strictly from
   runtime env vars (`KOTAK_*`) first, falling back to macOS Keychain
   (`service="ai-daytrader-kotak"`).
3. Blocks all HTTP 3xx redirects and enforces strict `https://*.kotaksecurities.com` origin
   allowlists on login `baseUrl` and scrip-master CSV downloads.
"""
from __future__ import annotations

import base64
import csv
import dataclasses
import hashlib
import hmac
import http.client
import io
import json
import math
import os
import re
import struct
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union

from daytrader.core.clock import IST
from daytrader.domain.instruments import (
    Exchange,
    Instrument,
    InstrumentRegistry,
    OptionRight,
    ProductType,
    Segment,
    make_index_future,
    make_index_option,
)

KOTAK_LOGIN_BASE_URL = "https://mis.kotaksecurities.com"
KOTAK_LAPI_SCRIPMASTER_BASE = "https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod"
KOTAK_KEYCHAIN_SERVICE = "ai-daytrader-kotak"
KOTAK_NEO_FIN_KEY = "neotradeapi"

# NSE F&O scrip master uses seconds since 1980-01-01 00:00:00 UTC
_NSE_1980_EPOCH_OFFSET_SEC = 315532800

_SEGMENT_ALIASES = {
    "nfo": "nse_fo",
    "bfo": "bse_fo",
    "nse": "nse_cm",
    "bse": "bse_cm",
    "nse_fo": "nse_fo",
    "bse_fo": "bse_fo",
    "nse_cm": "nse_cm",
    "bse_cm": "bse_cm",
    "cde_fo": "cde_fo",
    "mcx_fo": "mcx_fo",
}
_MONTH_MAP = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}
_REF_KEY_DATE_RE = re.compile(r"(\d{2})([A-Z]{3})(\d{2})")
_MONTHLY_TRDSYM_RE = re.compile(r"^[A-Z]+\d{2}(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)\d+")

_READ_ONLY_TRIPWIRE_MSG = "Kotak Neo Python client is strictly read-only in paper_only architecture"

TransportFn = Callable[[str, str, Dict[str, str], Optional[bytes], int], Tuple[int, str]]
KeychainLookupFn = Callable[[str, str], str]


class KotakAPIError(RuntimeError):
    """Sanitized Kotak Neo API error (never contains credentials, tokens, or SIDs)."""

    def __init__(
        self,
        message: str,
        *,
        endpoint: str = "",
        http_status: Optional[int] = None,
        st_code: Optional[int] = None,
    ) -> None:
        super().__init__(message)
        self.endpoint = endpoint
        self.http_status = http_status
        self.st_code = st_code


class KotakAuthError(KotakAPIError):
    """Raised on missing credentials or failed Kotak Neo 2-step login."""


class KotakTransportError(KotakAPIError):
    """Raised on network/timeout transport errors."""


class KotakSafetyError(RuntimeError):
    """Raised when a read-only interlock, URL allowlist, product, or scrip-master invariant fails."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse all HTTP 3xx redirects so auth headers are never forwarded to another host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "Redirect blocked", headers, fp)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())

_MAX_SCRIPMASTER_PRECISION = 6


def _validate_kotak_base_url(base_url: str) -> str:
    """Strictly validate login-supplied baseUrl (HTTPS + *.kotaksecurities.com only)."""
    cleaned = (base_url or "").strip().rstrip("/")
    parsed = urllib.parse.urlparse(cleaned)
    try:
        port = parsed.port
    except ValueError:
        port = -1
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme != "https"
        or not host
        or (port is not None and port != 443)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not (host == "kotaksecurities.com" or host.endswith(".kotaksecurities.com"))
    ):
        raise KotakAuthError(
            "Kotak Neo tradeApiValidate returned untrusted baseUrl",
            endpoint="login/1.0/tradeApiValidate",
        )
    return cleaned


def _validate_kotak_scripmaster_url(csv_url: str) -> str:
    """Allowlist official HTTPS Kotak CSV scrip-master hosts before issuing any HTTP request."""
    cleaned = (csv_url or "").strip()
    if not cleaned or any(ch.isspace() or ord(ch) < 32 for ch in cleaned):
        raise KotakSafetyError("Blocked malformed Kotak scrip-master CSV URL")
    try:
        parsed = urllib.parse.urlparse(cleaned)
        port = parsed.port
    except ValueError:
        raise KotakSafetyError("Blocked Kotak scrip-master CSV URL with malformed port") from None
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme != "https"
        or not host
        or not parsed.path
        or (port is not None and port != 443)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
        or not (host == "kotaksecurities.com" or host.endswith(".kotaksecurities.com"))
    ):
        raise KotakSafetyError(
            f"Blocked untrusted or non-HTTPS Kotak scrip-master CSV URL host={host!r} scheme={parsed.scheme!r}"
        )
    return cleaned


def _normalize_kotak_segment(exchange_segment: str) -> str:
    seg = (exchange_segment or "").strip().lower()
    return _SEGMENT_ALIASES.get(seg, seg)


def _validate_product_for_segment(product: Union[ProductType, str], exchange_segment: str) -> str:
    """Validate and normalize Kotak product codes (`NRML` for F&O, `MIS` for Equity)."""
    prod = (product.value if isinstance(product, ProductType) else str(product)).strip().upper()
    seg = _normalize_kotak_segment(exchange_segment)
    if seg in ("nse_fo", "bse_fo"):
        if prod != "NRML":
            raise KotakSafetyError(
                f"Index F&O segment '{seg}' requires product 'NRML', got '{prod}'"
            )
        return "NRML"
    if seg in ("nse_cm", "bse_cm"):
        if prod != "MIS":
            raise KotakSafetyError(
                f"Equity intraday segment '{seg}' requires product 'MIS', got '{prod}'"
            )
        return "MIS"
    if prod not in ("NRML", "MIS"):
        raise KotakSafetyError(f"Unsupported product '{prod}' for segment '{seg}'")
    return prod


def _default_keychain_lookup(service: str, account: str) -> str:
    try:
        proc = subprocess.run(
            ["security", "find-generic-password", "-s", service, "-a", account, "-w"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except Exception:
        pass
    return ""


def _validate_header_token(value: str, label: str) -> str:
    """Reject CR/LF/NUL/control bytes before http.client can echo a secret in ValueError."""
    raw = str(value or "")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        raise KotakAuthError(f"Kotak Neo {label} contains invalid control characters")
    cleaned = raw.strip()
    if not cleaned:
        raise KotakAuthError(f"Kotak Neo {label} is empty")
    return cleaned


def _default_transport(
    method: str,
    url: str,
    headers: Dict[str, str],
    body: Optional[bytes],
    timeout: int,
) -> Tuple[int, str]:
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        try:
            err_body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            err_body = ""
        return int(exc.code), err_body
    except (
        urllib.error.URLError,
        TimeoutError,
        ConnectionResetError,
        http.client.HTTPException,
        OSError,
        ValueError,
    ):
        raise KotakTransportError("Kotak Neo network transport failure") from None


def generate_totp(
    secret: str,
    for_time: Optional[float] = None,
    interval: int = 30,
    digits: int = 6,
) -> str:
    """Generate an RFC 6238 HMAC-SHA1 TOTP code using pure Python stdlib."""
    cleaned = secret.strip().replace(" ", "").replace("-", "").upper()
    if not cleaned:
        raise KotakAuthError("TOTP secret is empty")
    padded = cleaned + "=" * ((-len(cleaned)) % 8)
    try:
        key = base64.b32decode(padded, casefold=True)
    except Exception as exc:
        raise KotakAuthError("Invalid Base32 TOTP secret") from exc

    ts = time.time() if for_time is None else float(for_time)
    counter = int(ts) // int(interval)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    otp = code_int % (10**digits)
    return f"{otp:0{digits}d}"


@dataclass(frozen=True)
class KotakCredentials:
    """Kotak Neo Trade API v2 credentials with redacted repr."""

    api_token: str
    totp_secret: str
    ucc: str
    mobile: str
    mpin: str

    def __repr__(self) -> str:
        return "KotakCredentials(***REDACTED***)"

    @classmethod
    def load(
        cls,
        env: Optional[Mapping[str, str]] = None,
        keychain_service: str = KOTAK_KEYCHAIN_SERVICE,
        keychain_lookup: Optional[KeychainLookupFn] = None,
    ) -> "KotakCredentials":
        """Load credentials from env vars first, falling back to macOS Keychain."""
        env_map = os.environ if env is None else env
        kc_fn = _default_keychain_lookup if keychain_lookup is None else keychain_lookup

        specs = (
            ("api_token", "KOTAK_API_TOKEN"),
            ("totp_secret", "KOTAK_TOTP_SECRET"),
            ("ucc", "KOTAK_UCC"),
            ("mobile", "KOTAK_MOBILE"),
            ("mpin", "KOTAK_MPIN"),
        )
        values: Dict[str, str] = {}
        missing: List[str] = []
        for field_name, env_var in specs:
            val = str(env_map.get(env_var, "")).strip()
            if not val:
                val = str(kc_fn(keychain_service, field_name) or "").strip()
            if not val:
                missing.append(f"{env_var}/{field_name}")
            else:
                values[field_name] = val

        if missing:
            raise KotakAuthError(
                "Missing Kotak Neo credentials in environment and Keychain "
                f"(service={keychain_service}): {', '.join(missing)}"
            )
        api_token = _validate_header_token(values["api_token"], "api_token")
        return cls(
            api_token=api_token,
            totp_secret=values["totp_secret"],
            ucc=values["ucc"],
            mobile=values["mobile"],
            mpin=values["mpin"],
        )


@dataclass(frozen=True)
class KotakSession:
    """Authenticated Kotak Neo v2 read-only session with redacted repr."""

    trading_token: str
    trading_sid: str
    base_url: str
    server_id: str = ""
    data_center: str = ""
    authenticated_at_epoch: float = 0.0

    @property
    def base_url_host(self) -> str:
        return urllib.parse.urlparse(self.base_url).hostname or ""

    def __repr__(self) -> str:
        return (
            f"KotakSession(base_url_host={self.base_url_host!r}, "
            f"data_center={self.data_center!r}, server_id_present={bool(self.server_id)})"
        )


def _normalize_row(row: Dict[Optional[str], Optional[str]]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for k, v in row.items():
        if k is None:
            continue
        clean_k = k.lstrip("\ufeff").strip().rstrip(";")
        out[clean_k] = (v or "").strip()
    return out


def _validate_iso_date(candidate: str) -> Optional[str]:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", candidate):
        return None
    try:
        return date.fromisoformat(candidate).isoformat()
    except ValueError:
        return None


def _parse_kotak_expiry_date(
    raw_expiry: str,
    ref_key: str = "",
    *,
    segment: str = "nse_fo",
    reference_year: Optional[int] = None,
) -> Optional[str]:
    """Parse Kotak scrip master expiry into ISO YYYY-MM-DD using segment-aware epoch rules.

    - `nse_fo`: NSE 1980-01-01 epoch seconds (`+315532800`).
    - `bse_fo`, `mcx_fo`, `cde_fo`: standard Unix 1970 epoch seconds.
    """
    raw = (raw_expiry or "").strip()
    ref_yr = reference_year if reference_year is not None else datetime.now(IST).year
    min_yr = ref_yr - 1
    max_yr = ref_yr + 6
    seg = _normalize_kotak_segment(segment)

    if raw:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
            return _validate_iso_date(raw)
        try:
            ts_float = float(raw)
            if math.isfinite(ts_float):
                ts_int = int(ts_float)
                if ts_int > 0:
                    if seg in ("bse_fo", "mcx_fo", "cde_fo"):
                        dt_1970 = datetime.fromtimestamp(ts_int, tz=IST)
                        if min_yr <= dt_1970.year <= max_yr:
                            return _validate_iso_date(dt_1970.strftime("%Y-%m-%d"))
                    else:
                        dt_1980 = datetime.fromtimestamp(ts_int + _NSE_1980_EPOCH_OFFSET_SEC, tz=IST)
                        if min_yr <= dt_1980.year <= max_yr:
                            return _validate_iso_date(dt_1980.strftime("%Y-%m-%d"))
                        dt_1970 = datetime.fromtimestamp(ts_int, tz=IST)
                        if min_yr <= dt_1970.year <= max_yr:
                            return _validate_iso_date(dt_1970.strftime("%Y-%m-%d"))
        except (ValueError, OverflowError, OSError):
            pass
        for fmt in ("%d-%b-%Y", "%d%b%Y", "%d/%m/%Y"):
            try:
                return _validate_iso_date(datetime.strptime(raw.upper(), fmt).strftime("%Y-%m-%d"))
            except ValueError:
                continue
        # Explicit expiry column was present and non-empty but malformed: reject the row
        # instead of silently falling back to `ref_key`.
        return None

    if ref_key:
        m = _REF_KEY_DATE_RE.search(ref_key.upper())
        if m:
            day_s, mon_s, yr_s = m.group(1), m.group(2), m.group(3)
            mon = _MONTH_MAP.get(mon_s)
            if mon:
                return _validate_iso_date(f"{2000 + int(yr_s):04d}-{mon:02d}-{int(day_s):02d}")
    return None


def _parse_bounded_precision(raw_val: str) -> Optional[int]:
    cleaned = (raw_val or "").strip()
    if not cleaned:
        return 2
    try:
        pf = float(cleaned)
    except ValueError:
        return None
    if not math.isfinite(pf) or not pf.is_integer():
        return None
    prec = int(pf)
    if prec < 0 or prec > _MAX_SCRIPMASTER_PRECISION:
        return None
    return prec


def _parse_finite_positive_int(raw_val: str) -> Optional[int]:
    cleaned = (raw_val or "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    if not math.isfinite(val) or not val.is_integer() or val <= 0:
        return None
    return int(val)


def parse_nse_fo_csv(
    csv_text: str,
    underlying: str = "NIFTY",
    include_futures: bool = False,
) -> List[Instrument]:
    """Parse Kotak Neo `nse_fo.csv` into canonical Instrument objects with Kotak mapping."""
    und_target = underlying.upper().strip()
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    instruments: List[Instrument] = []
    by_canonical: Dict[str, Instrument] = {}
    by_seg_symbol: Dict[Tuple[str, str], str] = {}
    by_seg_token: Dict[Tuple[str, str], str] = {}

    for raw_row in reader:
        row = _normalize_row(raw_row)
        sym_name = row.get("pSymbolName", "").upper()
        if sym_name != und_target:
            continue

        inst_type = row.get("pInstType", "").upper()
        if inst_type == "OPTIDX":
            is_opt = True
        elif include_futures and inst_type == "FUTIDX":
            is_opt = False
        else:
            continue

        kotak_sym = row.get("pTrdSymbol", "")
        kotak_seg = _normalize_kotak_segment(row.get("pExchSeg", "") or "nse_fo")
        kotak_tok = row.get("pSymbol", "") or None
        if not kotak_sym:
            continue

        exch = Exchange.BFO if "bse" in kotak_seg or "bfo" in kotak_seg else Exchange.NFO
        expiry = _parse_kotak_expiry_date(
            row.get("lExpiryDate") or row.get("pExpiryDate") or "",
            ref_key=row.get("pScripRefKey", ""),
            segment=kotak_seg,
        )
        if not expiry:
            continue

        precision = _parse_bounded_precision(row.get("lPrecision", ""))
        if precision is None:
            continue
        scale = float(10**precision)

        lot_size = _parse_finite_positive_int(row.get("lLotSize") or row.get("iLotSize") or "")
        if lot_size is None:
            continue

        raw_freeze_s = (row.get("lFreezeQty") or row.get("iMaxOrderSize") or "").strip()
        if raw_freeze_s:
            try:
                freeze_f = float(raw_freeze_s)
            except ValueError:
                continue
            if not math.isfinite(freeze_f) or not freeze_f.is_integer() or freeze_f < 0:
                continue
            freeze_raw = int(freeze_f)
        else:
            freeze_raw = 0
        if freeze_raw <= 0:
            default_freeze = {"NIFTY": 1755, "BANKNIFTY": 900, "FINNIFTY": 1800}.get(und_target, 0)
            freeze_raw = default_freeze
        # Floor exchange max order size cleanly to a legal lot multiple (e.g. 1801 -> 1755 for lot=65)
        freeze_qty = (freeze_raw // lot_size) * lot_size if freeze_raw >= lot_size else max(0, freeze_raw)

        raw_tick_s = row.get("dTickSize", "").strip()
        if not raw_tick_s:
            raw_tick = 5.0
        else:
            try:
                raw_tick = float(raw_tick_s)
            except ValueError:
                continue
        if not math.isfinite(raw_tick) or raw_tick <= 0:
            continue
        tick_size = round(raw_tick / scale, 4) if raw_tick >= 1.0 else round(raw_tick, 4)
        if not math.isfinite(tick_size) or tick_size <= 0:
            continue

        if is_opt:
            opt_type = row.get("pOptionType", "").upper()
            if opt_type not in ("CE", "PE"):
                continue
            raw_strike_s = row.get("dStrikePrice", "")
            if not raw_strike_s:
                continue
            try:
                raw_strike = float(raw_strike_s)
            except ValueError:
                continue
            if not math.isfinite(raw_strike) or raw_strike <= 0:
                continue
            strike = round(raw_strike / scale, 2)
            if not math.isfinite(strike) or strike <= 0:
                continue
            is_weekly = not bool(_MONTHLY_TRDSYM_RE.match(kotak_sym.upper()))
            inst = make_index_option(
                underlying=und_target,
                expiry=expiry,
                strike=strike,
                right=OptionRight(opt_type),
                lot_size=lot_size,
                freeze_quantity=freeze_qty,
                tick_size=tick_size,
                is_weekly=is_weekly,
                exchange=exch,
                kotak_symbol=kotak_sym,
                kotak_segment=kotak_seg,
                kotak_token=kotak_tok,
            )
        else:
            inst = make_index_future(
                underlying=und_target,
                expiry=expiry,
                lot_size=lot_size,
                freeze_quantity=freeze_qty,
                tick_size=tick_size,
                exchange=exch,
                kotak_symbol=kotak_sym,
                kotak_segment=kotak_seg,
                kotak_token=kotak_tok,
            )

        seg_sym_key = (kotak_seg, kotak_sym)
        prev_sym_cid = by_seg_symbol.get(seg_sym_key)
        if prev_sym_cid is not None and prev_sym_cid != inst.canonical_id:
            raise KotakSafetyError(
                f"Conflicting Kotak scrip-master symbol mapping for {seg_sym_key}: "
                f"{prev_sym_cid} vs {inst.canonical_id}"
            )
        if kotak_tok is not None:
            seg_tok_key = (kotak_seg, kotak_tok)
            prev_tok_cid = by_seg_token.get(seg_tok_key)
            if prev_tok_cid is not None and prev_tok_cid != inst.canonical_id:
                raise KotakSafetyError(
                    f"Conflicting Kotak scrip-master token mapping for {seg_tok_key}: "
                    f"{prev_tok_cid} vs {inst.canonical_id}"
                )

        existing = by_canonical.get(inst.canonical_id)
        if existing is not None:
            if (
                existing.kotak_segment != inst.kotak_segment
                or existing.kotak_symbol != inst.kotak_symbol
                or existing.kotak_token != inst.kotak_token
                or existing.lot_size != inst.lot_size
                or existing.tick_size != inst.tick_size
                or existing.freeze_quantity != inst.freeze_quantity
            ):
                raise KotakSafetyError(
                    f"Conflicting Kotak scrip-master mapping/specs for {inst.canonical_id}: "
                    f"({existing.kotak_segment}, {existing.kotak_symbol}, {existing.kotak_token}, "
                    f"lot={existing.lot_size}, tick={existing.tick_size}, freeze={existing.freeze_quantity}) vs "
                    f"({inst.kotak_segment}, {inst.kotak_symbol}, {inst.kotak_token}, "
                    f"lot={inst.lot_size}, tick={inst.tick_size}, freeze={inst.freeze_quantity})"
                )
            continue

        by_canonical[inst.canonical_id] = inst
        by_seg_symbol[seg_sym_key] = inst.canonical_id
        if kotak_tok is not None:
            by_seg_token[(kotak_seg, kotak_tok)] = inst.canonical_id
        instruments.append(inst)

    instruments.sort(
        key=lambda x: (x.expiry or "", x.strike or 0.0, x.right.value if x.right else "")
    )
    return instruments


def _safe_json_loads(raw_text: str, endpoint: str, http_status: int) -> Dict[str, Any]:
    try:
        parsed = json.loads(raw_text)
    except Exception:
        raise KotakAPIError(
            f"Kotak Neo {endpoint} returned non-JSON response (HTTP {http_status})",
            endpoint=endpoint,
            http_status=http_status,
        ) from None
    if not isinstance(parsed, dict):
        raise KotakAPIError(
            f"Kotak Neo {endpoint} returned unexpected JSON root type (HTTP {http_status})",
            endpoint=endpoint,
            http_status=http_status,
        )
    return parsed


def _parse_int_opt(val: Any) -> Optional[int]:
    try:
        if val is None or str(val).strip() in ("", "--", "NA", "N/A"):
            return None
        return int(float(val))
    except (ValueError, TypeError):
        return None


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or str(val).strip() in ("", "--", "NA", "N/A"):
            return default
        out = float(val)
        return out if math.isfinite(out) else default
    except (ValueError, TypeError):
        return default


def compute_kotak_position_net_qty(pos_row: Mapping[str, Any]) -> int:
    """Compute net position quantity from Kotak Neo position row (safe on '--'/'NA'/empty)."""
    has_split = any(k in pos_row for k in ("cfBuyQty", "flBuyQty", "cfSellQty", "flSellQty"))
    if has_split:
        buy_qty = int(_safe_float(pos_row.get("cfBuyQty"))) + int(_safe_float(pos_row.get("flBuyQty")))
        sell_qty = int(_safe_float(pos_row.get("cfSellQty"))) + int(_safe_float(pos_row.get("flSellQty")))
        return buy_qty - sell_qty
    raw_net = pos_row.get("netQty")
    if raw_net is None or (isinstance(raw_net, str) and not raw_net.strip()):
        raw_net = pos_row.get("qty")
    return int(_safe_float(raw_net))


def normalize_kotak_positions(
    raw_positions: Sequence[Mapping[str, Any]],
    instruments: InstrumentRegistry,
    *,
    allowed_products: Optional[Sequence[str]] = ("NRML", "MIS"),
) -> Dict[str, int]:
    """Normalize raw Kotak Neo position rows into canonical net quantities.

    Scopes to `allowed_products` (default NRML/MIS), surfaces unmapped positions explicitly,
    flags product mismatches (`PRODUCT_MISMATCH`), and never silently nets opposing
    products (`PRODUCT_CONFLICT`) on the same contract to zero.
    """
    allowed: Optional[Set[str]] = (
        {p.strip().upper() for p in allowed_products} if allowed_products is not None else None
    )
    by_key_and_prod: Dict[str, Dict[str, int]] = {}
    expected_prod_by_key: Dict[str, Optional[str]] = {}
    for row in raw_positions:
        prod = str(row.get("prod") or "").strip().upper()
        if allowed is not None and prod and prod not in allowed:
            continue
        net_qty = compute_kotak_position_net_qty(row)
        if net_qty == 0:
            continue
        trd_sym = str(row.get("trdSym") or "").strip()
        ex_seg = _normalize_kotak_segment(str(row.get("exSeg") or ""))
        inst = (
            instruments.from_kotak_symbol(trd_sym, kotak_segment=ex_seg or None)
            if trd_sym
            else None
        )
        key = (
            inst.canonical_id
            if inst is not None
            else f"UNMAPPED_KOTAK:{ex_seg or 'unknown'}:{trd_sym or 'unknown'}"
        )
        if inst is not None:
            expected_prod_by_key[key] = (
                ProductType.MIS.value if inst.segment == Segment.EQUITY_MIS else ProductType.NRML.value
            )
        else:
            expected_prod_by_key.setdefault(key, None)
        prod_map = by_key_and_prod.setdefault(key, {})
        prod_key = prod or "UNKNOWN"
        prod_map[prod_key] = prod_map.get(prod_key, 0) + net_qty

    net_by_id: Dict[str, int] = {}
    for key, prod_map in by_key_and_prod.items():
        non_zero = {p: q for p, q in prod_map.items() if q != 0}
        if not non_zero:
            continue
        expected_prod = expected_prod_by_key.get(key)
        if len(non_zero) == 1:
            only_prod, only_qty = next(iter(non_zero.items()))
            if expected_prod is None or only_prod == expected_prod:
                net_by_id[key] = only_qty
            else:
                net_by_id[f"{key}:PRODUCT_MISMATCH:{only_prod}"] = only_qty
        else:
            for p, q in non_zero.items():
                net_by_id[f"{key}:PRODUCT_CONFLICT:{p}"] = q
    return net_by_id


class KotakNeoClient:
    """Pure-stdlib read-only Kotak Neo Trade API v2 REST client."""

    def __init__(
        self,
        credentials: Optional[KotakCredentials] = None,
        policy: Optional[Mapping[str, Any]] = None,
        allow_live_orders: bool = False,
        timeout: int = 15,
        transport: Optional[TransportFn] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        del allow_live_orders  # Order writes are unconditionally disabled in paper_only architecture.
        self._credentials = credentials if credentials is not None else KotakCredentials.load()
        _validate_header_token(self._credentials.api_token, "api_token")
        self._policy: Mapping[str, Any] = (
            policy
            if policy is not None
            else {"mode": "paper_only", "live_execution_enabled": False}
        )
        self._timeout = int(timeout)
        self._transport: TransportFn = _default_transport if transport is None else transport
        self._sleep = sleep_fn
        self._time = time_fn
        self._session: Optional[KotakSession] = None
        self.last_scrip_master_source: str = ""
        self.last_scrip_master_date: str = ""

    @property
    def session(self) -> Optional[KotakSession]:
        return self._session

    @property
    def live_orders_enabled(self) -> bool:
        return False

    def _require_session(self) -> KotakSession:
        if self._session is None:
            raise KotakAuthError("KotakNeoClient is not authenticated; call login() first.")
        return self._session

    def _build_trading_url(self, path: str) -> str:
        sess = self._require_session()
        clean_path = path.lstrip("/")
        url = f"{sess.base_url.rstrip('/')}/{clean_path}"
        if sess.server_id:
            url = f"{url}?{urllib.parse.urlencode({'sId': sess.server_id})}"
        return url

    def _trading_headers(self, *, form_post: bool = False) -> Dict[str, str]:
        sess = self._require_session()
        headers = {
            "Auth": _validate_header_token(sess.trading_token, "trading_token"),
            "Sid": _validate_header_token(sess.trading_sid, "trading_sid"),
            "neo-fin-key": KOTAK_NEO_FIN_KEY,
            "accept": "application/json",
        }
        if form_post:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        return headers

    def _encode_jdata(self, payload: Dict[str, Any]) -> bytes:
        filtered = {k: v for k, v in payload.items() if v is not None}
        return urllib.parse.urlencode(
            {"jData": json.dumps(filtered, separators=(",", ":"))}
        ).encode("utf-8")

    # --- 1. Authentication (strictly read-only session creation) ---

    def login(self, totp_code: Optional[str] = None) -> KotakSession:
        """Execute Kotak Neo v2 2-step authentication (tradeApiLogin -> tradeApiValidate)."""
        code = totp_code or generate_totp(self._credentials.totp_secret, for_time=self._time())
        step1_url = f"{KOTAK_LOGIN_BASE_URL}/login/1.0/tradeApiLogin"
        step1_headers = {
            "Authorization": self._credentials.api_token,
            "neo-fin-key": KOTAK_NEO_FIN_KEY,
            "Content-Type": "application/json",
            "accept": "application/json",
        }
        step1_body = json.dumps(
            {
                "mobileNumber": self._credentials.mobile,
                "ucc": self._credentials.ucc,
                "totp": code,
            }
        ).encode("utf-8")
        st1, raw1 = self._transport("POST", step1_url, step1_headers, step1_body, self._timeout)
        if st1 < 200 or st1 >= 300:
            raise KotakAuthError(
                f"Kotak Neo tradeApiLogin failed (HTTP {st1})",
                endpoint="login/1.0/tradeApiLogin",
                http_status=st1,
            )
        d1 = _safe_json_loads(raw1, "login/1.0/tradeApiLogin", st1)
        data1 = d1.get("data") or {}
        raw_view_token = str(data1.get("token") or "")
        raw_view_sid = str(data1.get("sid") or "")
        if not raw_view_token.strip() or not raw_view_sid.strip():
            raise KotakAuthError(
                "Kotak Neo tradeApiLogin succeeded but omitted view token/sid",
                endpoint="login/1.0/tradeApiLogin",
                http_status=st1,
            )
        view_token = _validate_header_token(raw_view_token, "view_token")
        view_sid = _validate_header_token(raw_view_sid, "view_sid")

        step2_url = f"{KOTAK_LOGIN_BASE_URL}/login/1.0/tradeApiValidate"
        step2_headers = {
            "Authorization": _validate_header_token(self._credentials.api_token, "api_token"),
            "neo-fin-key": KOTAK_NEO_FIN_KEY,
            "sid": view_sid,
            "Auth": view_token,
            "Content-Type": "application/json",
            "accept": "application/json",
        }
        step2_body = json.dumps({"mpin": self._credentials.mpin}).encode("utf-8")
        st2, raw2 = self._transport("POST", step2_url, step2_headers, step2_body, self._timeout)
        if st2 < 200 or st2 >= 300:
            raise KotakAuthError(
                f"Kotak Neo tradeApiValidate failed (HTTP {st2})",
                endpoint="login/1.0/tradeApiValidate",
                http_status=st2,
            )
        d2 = _safe_json_loads(raw2, "login/1.0/tradeApiValidate", st2)
        data2 = d2.get("data") or {}
        raw_trading_token = str(data2.get("token") or "")
        raw_trading_sid = str(data2.get("sid") or "")
        base_url = _validate_kotak_base_url(str(data2.get("baseUrl") or ""))
        if not raw_trading_token.strip() or not raw_trading_sid.strip():
            raise KotakAuthError(
                "Kotak Neo tradeApiValidate succeeded but omitted trading token/sid",
                endpoint="login/1.0/tradeApiValidate",
                http_status=st2,
            )
        trading_token = _validate_header_token(raw_trading_token, "trading_token")
        trading_sid = _validate_header_token(raw_trading_sid, "trading_sid")

        self._session = KotakSession(
            trading_token=trading_token,
            trading_sid=trading_sid,
            base_url=base_url,
            server_id=str(data2.get("hsServerId") or "").strip(),
            data_center=str(data2.get("dataCenter") or "").strip(),
            authenticated_at_epoch=self._time(),
        )
        return self._session

    # --- 2. Read-Only Scrip Master & Account State ---

    def _probe_public_lapi_scrip_master_urls(
        self, lookback_days: int = 7
    ) -> Tuple[Dict[str, str], str]:
        now_ist = datetime.fromtimestamp(self._time(), tz=IST)
        for delta in range(max(1, lookback_days)):
            dstr = (now_ist - timedelta(days=delta)).strftime("%Y-%m-%d")
            probe_fo = f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed/nse_fo.csv"
            try:
                st, snippet = self._transport(
                    "GET", probe_fo, {"Range": "bytes=0-512", "accept": "text/csv,*/*"}, None, self._timeout
                )
            except KotakTransportError:
                continue
            if st in (200, 206) and "pSymbol" in snippet:
                return (
                    {
                        "nse_fo": probe_fo,
                        "nse_cm": f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed-v1/nse_cm-v1.csv",
                        "bse_fo": f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed/bse_fo.csv",
                        "bse_cm": f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed-v1/bse_cm-v1.csv",
                        "cde_fo": f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed/cde_fo.csv",
                        "mcx_fo": f"{KOTAK_LAPI_SCRIPMASTER_BASE}/{dstr}/transformed/mcx_fo.csv",
                    },
                    dstr,
                )
        return {}, ""

    def fetch_scrip_master_urls(self, fallback_to_public_lapi: bool = True) -> Dict[str, str]:
        """Fetch daily Kotak Neo scrip master CSV URLs keyed by segment (`nse_fo`, `nse_cm`, ...)."""
        sess = self._require_session()
        url = f"{sess.base_url.rstrip('/')}/script-details/1.0/masterscrip/file-paths"
        headers = {
            "Authorization": self._credentials.api_token,
            "Content-Type": "application/x-www-form-urlencoded",
            "accept": "application/json",
        }
        st = 0
        raw = ""
        try:
            st, raw = self._transport("GET", url, headers, None, self._timeout)
        except KotakTransportError:
            if not fallback_to_public_lapi:
                raise
        if 200 <= st < 300:
            payload = _safe_json_loads(raw, "script-details/1.0/masterscrip/file-paths", st)
            files = (payload.get("data") or {}).get("filesPaths") or payload.get("filesPaths") or []
            mapped: Dict[str, str] = {}
            for fpath in files:
                url_s = str(fpath).strip()
                low = url_s.lower()
                for seg in ("nse_fo", "nse_cm", "bse_fo", "bse_cm", "cde_fo", "mcx_fo"):
                    if seg in low and seg not in mapped:
                        mapped[seg] = _validate_kotak_scripmaster_url(url_s)
            if mapped:
                self.last_scrip_master_source = "api"
                m = re.search(r"(\d{4}-\d{2}-\d{2})", mapped.get("nse_fo", ""))
                self.last_scrip_master_date = m.group(1) if m else ""
                return mapped

        if fallback_to_public_lapi:
            fallback_map, dstr = self._probe_public_lapi_scrip_master_urls()
            if fallback_map:
                self.last_scrip_master_source = "lapi_fallback"
                self.last_scrip_master_date = dstr
                return fallback_map

        raise KotakAPIError(
            f"Kotak Neo scrip master file-paths lookup failed (HTTP {st})",
            endpoint="script-details/1.0/masterscrip/file-paths",
            http_status=st or None,
        )

    def load_nifty_option_symbols(
        self,
        registry: Optional[InstrumentRegistry] = None,
        underlying: str = "NIFTY",
        include_futures: bool = False,
        fallback_to_public_lapi: bool = True,
    ) -> List[Instrument]:
        """Download Kotak `nse_fo` scrip master and map NIFTY option (and optional future) contracts."""
        urls = self.fetch_scrip_master_urls(fallback_to_public_lapi=fallback_to_public_lapi)
        fo_url = urls.get("nse_fo")
        if not fo_url:
            raise KotakAPIError(
                "Kotak Neo scrip master missing nse_fo CSV URL",
                endpoint="script-details/1.0/masterscrip/file-paths",
            )
        safe_fo_url = _validate_kotak_scripmaster_url(fo_url)
        st, csv_text = self._transport(
            "GET", safe_fo_url, {"accept": "text/csv,*/*"}, None, max(30, self._timeout)
        )
        if st < 200 or st >= 300:
            raise KotakAPIError(
                f"Failed to download Kotak nse_fo scrip master CSV (HTTP {st})",
                endpoint="masterscrip/nse_fo.csv",
                http_status=st,
            )
        instruments = parse_nse_fo_csv(csv_text, underlying=underlying, include_futures=include_futures)
        if registry is not None:
            # Validate conflicts against existing registry entries before mutating anything.
            for inst in instruments:
                if inst.kotak_symbol:
                    other_sym = registry.from_kotak_symbol(
                        inst.kotak_symbol, kotak_segment=inst.kotak_segment
                    )
                    if other_sym is not None and other_sym.canonical_id != inst.canonical_id:
                        raise KotakSafetyError(
                            f"Conflicting Kotak symbol {inst.kotak_symbol!r} in registry: "
                            f"{other_sym.canonical_id} vs {inst.canonical_id}"
                        )
                if inst.kotak_token:
                    other_tok = registry.from_kotak_token(
                        inst.kotak_token, kotak_segment=inst.kotak_segment
                    )
                    if other_tok is not None and other_tok.canonical_id != inst.canonical_id:
                        raise KotakSafetyError(
                            f"Conflicting Kotak token {inst.kotak_token!r} in registry: "
                            f"{other_tok.canonical_id} vs {inst.canonical_id}"
                        )

            merged_list: List[Instrument] = []
            for inst in instruments:
                existing = registry.find(inst.canonical_id)
                if existing is not None:
                    merged = dataclasses.replace(
                        existing,
                        lot_size=inst.lot_size if inst.lot_size > 0 else existing.lot_size,
                        tick_size=inst.tick_size if inst.tick_size > 0 else existing.tick_size,
                        freeze_quantity=(
                            inst.freeze_quantity if inst.freeze_quantity > 0 else existing.freeze_quantity
                        ),
                        is_weekly=inst.is_weekly,
                        kotak_symbol=inst.kotak_symbol,
                        kotak_segment=inst.kotak_segment,
                        kotak_token=inst.kotak_token,
                    )
                    registry.register(merged)
                    merged_list.append(merged)
                else:
                    registry.register(inst)
                    merged_list.append(inst)
            return merged_list
        return instruments

    def fetch_positions(self) -> List[Dict[str, Any]]:
        """Read-only GET `quick/user/positions`. Maps Kotak `stCode=5203` (No Data) to `[]`."""
        url = self._build_trading_url("quick/user/positions")
        st, raw = self._transport("GET", url, self._trading_headers(), None, self._timeout)
        if st < 200 or st >= 300:
            raise KotakAPIError(
                f"Kotak Neo positions request failed (HTTP {st})",
                endpoint="quick/user/positions",
                http_status=st,
            )
        payload = _safe_json_loads(raw, "quick/user/positions", st)
        st_code = _parse_int_opt(payload.get("stCode"))
        if st_code == 5203:
            return []
        stat = str(payload.get("stat") or "").strip().lower()
        if stat not in ("ok", ""):
            raise KotakAPIError(
                f"Kotak Neo positions returned non-OK status (stCode={st_code})",
                endpoint="quick/user/positions",
                http_status=st,
                st_code=st_code,
            )
        data = payload.get("data")
        if not isinstance(data, list):
            raise KotakAPIError(
                "Kotak Neo positions returned malformed or missing data list",
                endpoint="quick/user/positions",
                http_status=st,
                st_code=st_code,
            )
        return list(data)

    def fetch_orders(self) -> List[Dict[str, Any]]:
        """Read-only GET `quick/user/orders`. Maps Kotak `stCode=5203` (No Data) to `[]`."""
        url = self._build_trading_url("quick/user/orders")
        st, raw = self._transport("GET", url, self._trading_headers(), None, self._timeout)
        if st < 200 or st >= 300:
            raise KotakAPIError(
                f"Kotak Neo orders request failed (HTTP {st})",
                endpoint="quick/user/orders",
                http_status=st,
            )
        payload = _safe_json_loads(raw, "quick/user/orders", st)
        st_code = _parse_int_opt(payload.get("stCode"))
        if st_code == 5203:
            return []
        stat = str(payload.get("stat") or "").strip().lower()
        if stat not in ("ok", ""):
            raise KotakAPIError(
                f"Kotak Neo orders returned non-OK status (stCode={st_code})",
                endpoint="quick/user/orders",
                http_status=st,
                st_code=st_code,
            )
        data = payload.get("data")
        if not isinstance(data, list):
            raise KotakAPIError(
                "Kotak Neo orders returned malformed or missing data list",
                endpoint="quick/user/orders",
                http_status=st,
                st_code=st_code,
            )
        return list(data)

    def fetch_trades(self) -> List[Dict[str, Any]]:
        """Read-only GET `quick/user/trades`. Maps Kotak `stCode=5203` (No Data) to `[]`."""
        url = self._build_trading_url("quick/user/trades")
        st, raw = self._transport("GET", url, self._trading_headers(), None, self._timeout)
        if st < 200 or st >= 300:
            raise KotakAPIError(
                f"Kotak Neo trades request failed (HTTP {st})",
                endpoint="quick/user/trades",
                http_status=st,
            )
        payload = _safe_json_loads(raw, "quick/user/trades", st)
        st_code = _parse_int_opt(payload.get("stCode"))
        if st_code == 5203:
            return []
        stat = str(payload.get("stat") or "").strip().lower()
        if stat not in ("ok", ""):
            raise KotakAPIError(
                f"Kotak Neo trades returned non-OK status (stCode={st_code})",
                endpoint="quick/user/trades",
                http_status=st,
                st_code=st_code,
            )
        data = payload.get("data")
        if not isinstance(data, list):
            raise KotakAPIError(
                "Kotak Neo trades returned malformed or missing data list",
                endpoint="quick/user/trades",
                http_status=st,
                st_code=st_code,
            )
        return list(data)

    def fetch_limits(
        self,
        segment: str = "ALL",
        exchange: str = "ALL",
        product: str = "ALL",
    ) -> Dict[str, Any]:
        """Read-only POST `quick/user/limits` with form-encoded `jData`."""
        url = self._build_trading_url("quick/user/limits")
        body = self._encode_jdata({"seg": segment, "exch": exchange, "prod": product})
        st, raw = self._transport(
            "POST", url, self._trading_headers(form_post=True), body, self._timeout
        )
        if st < 200 or st >= 300:
            st_code = None
            if raw.strip().startswith("{"):
                try:
                    st_code = _parse_int_opt(json.loads(raw).get("stCode"))
                except Exception:
                    st_code = None
            raise KotakAPIError(
                f"Kotak Neo limits request failed (HTTP {st}, stCode={st_code})",
                endpoint="quick/user/limits",
                http_status=st,
                st_code=st_code,
            )
        parsed = _safe_json_loads(raw, "quick/user/limits", st)
        st_code = _parse_int_opt(parsed.get("stCode"))
        stat = str(parsed.get("stat") or "").strip().lower()
        if stat and stat != "ok":
            raise KotakAPIError(
                f"Kotak Neo limits returned error status (stCode={st_code})",
                endpoint="quick/user/limits",
                http_status=st,
                st_code=st_code,
            )
        if not stat and not any(k in parsed for k in ("Net", "MarginUsed", "CollateralValue")):
            raise KotakAPIError(
                "Kotak Neo limits returned unexpected payload without stat or Net",
                endpoint="quick/user/limits",
                http_status=st,
            )
        return parsed

    # --- 3. Unconditional Read-Only Safety Tripwires (ZERO order-write transport) ---

    def place_order(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """Unconditionally blocked: Python client is strictly read-only."""
        del args, kwargs
        raise KotakSafetyError(_READ_ONLY_TRIPWIRE_MSG)

    def modify_order(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """Unconditionally blocked: Python client is strictly read-only."""
        del args, kwargs
        raise KotakSafetyError(_READ_ONLY_TRIPWIRE_MSG)

    def cancel_order(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """Unconditionally blocked: Python client is strictly read-only."""
        del args, kwargs
        raise KotakSafetyError(_READ_ONLY_TRIPWIRE_MSG)
