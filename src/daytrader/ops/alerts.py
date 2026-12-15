"""Fail-open, secret-safe proactive push alerts (Telegram Bot API + HTTPS Webhook).

Hard safety invariants:
1. Strictly read-only operational telemetry — never modifies `config/policy.json`,
   never places broker orders, never touches `ai-portfolio`.
2. Zero secrets on disk or in logs: reads credentials exclusively from runtime
   environment variables or macOS Keychain (`service: ai-daytrader-alerts`), strips
   secret-like keys from details, and never echoes credentials or URL paths in errors.
3. SSRF-hardened HTTPS transport: rejects non-HTTPS schemes, blocks all non-global IPs
   (loopback, private, link-local/cloud metadata, CGNAT, 6to4/Teredo/IPv4-mapped),
   disables all HTTP 3xx redirects and proxy bypasses, and pins TLS connections
   directly to the validated IP with explicit TLS SNI hostname verification (zero
   DNS-rebinding TOCTOU).
4. Fail-open always: `emit_alert(...)` and `emit_alert_async(...)` never raise and
   never stall live event loops.
5. Rate-limited deduplication via atomic file-locked `alerts-state.json` (reserving
   cooldown only on successful delivery and pruning future/stale timestamps).
"""
from __future__ import annotations

import fcntl
import http.client
import ipaddress
import json
import math
import os
import platform
import queue
import re
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from daytrader.core.clock import IST

KEYCHAIN_SERVICE = "ai-daytrader-alerts"
ENV_TELEGRAM_TOKEN = "DAYTRADER_TELEGRAM_BOT_TOKEN"
ENV_TELEGRAM_CHAT_ID = "DAYTRADER_TELEGRAM_CHAT_ID"
ENV_WEBHOOK_URL = "DAYTRADER_ALERT_WEBHOOK_URL"
ENV_DISABLE_KEYCHAIN = "DAYTRADER_ALERTS_NO_KEYCHAIN"

ALLOWED_SEVERITIES = frozenset({"INFO", "WARNING", "CRITICAL"})
MAX_MESSAGE_CHARS = 3500
DEFAULT_TIMEOUT_SEC = 5.0
DEFAULT_COOLDOWN_SEC = 300.0
_MIN_VALID_EPOCH = 946_684_800.0  # 2000-01-01T00:00:00Z
_MAX_VALID_EPOCH = 4_102_444_800.0  # 2100-01-01T00:00:00Z

_TG_TOKEN_RE = re.compile(r"^[0-9]+:[A-Za-z0-9_-]+$")
_TG_CHAT_ID_RE = re.compile(r"^(?:-?[0-9]+|@[A-Za-z0-9_]{5,})$")
_NAT64_WELL_KNOWN = ipaddress.IPv6Network("64:ff9b::/96")
_NAT64_LOCAL = ipaddress.IPv6Network("64:ff9b:1::/48")

_SECRET_KEY_SUBSTRINGS = (
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "mpin",
    "totp",
    "bearer",
    "private_key",
    "webhook",
)

# Signature: (url, headers, body_bytes, timeout_sec) -> (status_code, response_text)
AlertTransport = Callable[[str, Dict[str, str], bytes, float], Tuple[int, str]]


class AlertTransportError(RuntimeError):
    """Sanitized transport error whose message is always a safe, secret-free reason code."""


@dataclass(frozen=True)
class AlertConfig:
    telegram_bot_token: Optional[str] = None
    telegram_chat_id: Optional[str] = None
    webhook_url: Optional[str] = None
    timeout_sec: float = DEFAULT_TIMEOUT_SEC
    config_errors: Tuple[str, ...] = ()

    @property
    def has_telegram(self) -> bool:
        return bool(self.telegram_bot_token and self.telegram_chat_id)

    @property
    def has_webhook(self) -> bool:
        return bool(self.webhook_url)

    @property
    def configured(self) -> bool:
        return self.has_telegram or self.has_webhook


def _has_control_chars(val: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in val)


def _clean_credential(raw: Optional[str]) -> Optional[str]:
    if not isinstance(raw, str):
        return None
    if _has_control_chars(raw):
        return None
    cleaned = raw.strip(" ")
    if not cleaned:
        return None
    return cleaned


def _read_keychain_secret(account: str) -> Optional[str]:
    if platform.system() != "Darwin":
        return None
    try:
        proc = subprocess.run(
            ["security", "find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", account, "-w"],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    # macOS `security -w` appends a single trailing newline; strip only that trailing line ending.
    raw_out = proc.stdout
    if raw_out.endswith("\r\n"):
        raw_out = raw_out[:-2]
    elif raw_out.endswith("\n"):
        raw_out = raw_out[:-1]
    return _clean_credential(raw_out)


def _is_forbidden_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Reject any non-global, multicast, or NAT64/transition-embedded internal IP."""
    if isinstance(ip, ipaddress.IPv6Address):
        if ip in _NAT64_WELL_KNOWN or ip in _NAT64_LOCAL:
            return True
        if ip.ipv4_mapped is not None and _is_forbidden_ip(ip.ipv4_mapped):
            return True
        if ip.sixtofour is not None and _is_forbidden_ip(ip.sixtofour):
            return True
        if ip.teredo is not None:
            server_ip, client_ip = ip.teredo
            if _is_forbidden_ip(server_ip) or _is_forbidden_ip(client_ip):
                return True
    return bool(
        ip.is_multicast
        or ip.is_reserved
        or ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_unspecified
        or not ip.is_global
    )


def _is_forbidden_webhook_host(hostname: str) -> bool:
    host = hostname.strip().lower().rstrip(".")
    if not host:
        return True
    if host in ("localhost", "ip6-localhost", "metadata", "metadata.google.internal"):
        return True
    if host.endswith(".localhost") or host.endswith(".internal") or host.endswith(".local"):
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    return _is_forbidden_ip(ip)


def validate_webhook_url(url: str) -> Tuple[Optional[str], Optional[str]]:
    """Validate an outbound webhook URL strictly (HTTPS only, global host, no control chars)."""
    cleaned = _clean_credential(url)
    if not cleaned:
        return None, "invalid_webhook_url"
    try:
        parsed = urllib.parse.urlsplit(cleaned)
    except ValueError:
        return None, "invalid_webhook_url"
    if parsed.scheme.lower() != "https":
        return None, "webhook_must_be_https"
    if not parsed.hostname or parsed.username is not None or parsed.password is not None:
        return None, "invalid_webhook_url"
    if _is_forbidden_webhook_host(parsed.hostname):
        return None, "webhook_forbidden_host"
    try:
        port = parsed.port
    except ValueError:
        return None, "invalid_webhook_port"
    if port is not None and not (1 <= port <= 65535):
        return None, "invalid_webhook_port"
    return cleaned, None


def validate_telegram_credentials(
    bot_token: Optional[str],
    chat_id: Optional[str],
) -> Tuple[Optional[str], Optional[str]]:
    tok = _clean_credential(bot_token)
    cid = _clean_credential(chat_id)
    if not tok or not cid:
        return None, None
    if not _TG_TOKEN_RE.fullmatch(tok):
        return None, None
    if not _TG_CHAT_ID_RE.fullmatch(cid):
        return None, None
    return tok, cid


def load_alert_config(
    *,
    env: Optional[Dict[str, str]] = None,
    use_keychain: bool = True,
    timeout_sec: float = DEFAULT_TIMEOUT_SEC,
) -> AlertConfig:
    """Load alert credentials from env vars (with optional macOS Keychain fallback)."""
    src = env if env is not None else os.environ
    raw_tok_env = src.get(ENV_TELEGRAM_TOKEN)
    raw_chat_env = src.get(ENV_TELEGRAM_CHAT_ID)
    raw_hook_env = src.get(ENV_WEBHOOK_URL)

    errors: List[str] = []
    raw_tok = _clean_credential(raw_tok_env)
    raw_chat = _clean_credential(raw_chat_env)
    raw_hook = _clean_credential(raw_hook_env)

    if raw_tok_env and not raw_tok:
        errors.append("invalid_telegram_token")
    if raw_chat_env and not raw_chat:
        errors.append("invalid_telegram_chat_id")
    if raw_hook_env and not raw_hook:
        errors.append("invalid_webhook_url")

    keychain_disabled = (
        str(src.get(ENV_DISABLE_KEYCHAIN) or "").strip().lower() in ("1", "true", "yes")
    )
    if use_keychain and not keychain_disabled:
        if not raw_tok:
            raw_tok = _read_keychain_secret("telegram_bot_token")
        if not raw_chat:
            raw_chat = _read_keychain_secret("telegram_chat_id")
        if not raw_hook:
            raw_hook = _read_keychain_secret("webhook_url")

    tok, cid = validate_telegram_credentials(raw_tok, raw_chat)
    if (raw_tok or raw_chat) and not (tok and cid):
        errors.append("invalid_telegram_credentials")

    hook: Optional[str] = None
    if raw_hook:
        hook, hook_err = validate_webhook_url(raw_hook)
        if hook_err:
            errors.append(hook_err)

    clamped_timeout = DEFAULT_TIMEOUT_SEC
    if isinstance(timeout_sec, (int, float)) and not isinstance(timeout_sec, bool) and math.isfinite(float(timeout_sec)):
        clamped_timeout = max(1.0, min(15.0, float(timeout_sec)))

    return AlertConfig(
        telegram_bot_token=tok,
        telegram_chat_id=cid,
        webhook_url=hook,
        timeout_sec=clamped_timeout,
        config_errors=tuple(sorted(set(errors))),
    )


def _is_secret_key(key: str) -> bool:
    low = key.strip().lower()
    if low in ("sid", "auth", "jwt", "session_cookie", "url"):
        return True
    return any(tok in low for tok in _SECRET_KEY_SUBSTRINGS)


def _sanitize_details(val: Any, *, depth: int = 0) -> Any:
    if depth > 4:
        return None
    if val is None or isinstance(val, bool) or isinstance(val, int):
        return val
    if isinstance(val, float):
        return round(val, 4) if math.isfinite(val) else None
    if isinstance(val, str):
        return " ".join(val.splitlines()).strip()[:240]
    if isinstance(val, list):
        return [_sanitize_details(x, depth=depth + 1) for x in val[:24]]
    if isinstance(val, dict):
        out: Dict[str, Any] = {}
        for k, v in list(val.items())[:32]:
            ks = str(k)
            if _is_secret_key(ks):
                continue
            out[ks[:64]] = _sanitize_details(v, depth=depth + 1)
        return out
    return str(val)[:240]


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPSConnection pinned to pre-validated IPs with shared-deadline failover & TLS SNI verification."""

    def __init__(
        self,
        *,
        server_hostname: str,
        resolved_ips: Tuple[str, ...],
        port: int,
        timeout: float,
        context: ssl.SSLContext,
    ) -> None:
        super().__init__(host=server_hostname, port=port, timeout=timeout, context=context)
        self._resolved_ips = resolved_ips
        self._server_hostname = server_hostname

    def connect(self) -> None:
        deadline = time.monotonic() + max(0.5, float(self.timeout or DEFAULT_TIMEOUT_SEC))
        last_exc: Optional[OSError] = None
        for ip in self._resolved_ips:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                last_exc = TimeoutError("connect_deadline_exceeded")
                break
            raw_sock = None
            try:
                raw_sock = socket.create_connection((ip, self.port), timeout=remaining)
                self.sock = self._context.wrap_socket(raw_sock, server_hostname=self._server_hostname)
                return
            except OSError as exc:
                last_exc = exc
                if raw_sock is not None:
                    try:
                        raw_sock.close()
                    except Exception:
                        pass
                continue
        if last_exc is not None:
            raise last_exc
        raise OSError("no_validated_ips")


def _default_transport(url: str, headers: Dict[str, str], body: bytes, timeout_sec: float) -> Tuple[int, str]:
    """Direct, SSRF-hardened HTTPS POST with zero redirects, zero proxies, and IP-pinned TLS SNI."""
    try:
        parsed = urllib.parse.urlsplit(url)
    except ValueError as exc:
        raise AlertTransportError("invalid_url") from exc
    if parsed.scheme.lower() != "https":
        raise AlertTransportError("https_required")
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host or parsed.username is not None or parsed.password is not None:
        raise AlertTransportError("invalid_host")
    try:
        port = 443 if parsed.port is None else parsed.port
    except ValueError as exc:
        raise AlertTransportError("invalid_port") from exc
    if not (1 <= port <= 65535):
        raise AlertTransportError("invalid_port")
    if host == "api.telegram.org" and port != 443:
        raise AlertTransportError("invalid_telegram_port")
    if _is_forbidden_webhook_host(host):
        raise AlertTransportError("webhook_forbidden_host")

    addr_flags = getattr(socket, "AI_ADDRCONFIG", 0)
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, flags=addr_flags)
    except OSError:
        try:
            infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise AlertTransportError(f"dns_resolution_failed:{type(exc).__name__}") from exc
    if not infos:
        raise AlertTransportError("dns_empty_result")

    validated_ips: List[str] = []
    seen_ips: set[str] = set()
    for info in infos:
        ip_str = str(info[4][0])
        if _is_forbidden_webhook_host(ip_str):
            raise AlertTransportError("webhook_resolved_forbidden_ip")
        if ip_str not in seen_ips:
            seen_ips.add(ip_str)
            validated_ips.append(ip_str)

    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    req_headers = dict(headers)
    host_hdr = f"[{host}]" if ":" in host else host
    req_headers["Host"] = host_hdr if port == 443 else f"{host_hdr}:{port}"

    ssl_ctx = ssl.create_default_context()
    conn = _PinnedHTTPSConnection(
        server_hostname=host,
        resolved_ips=tuple(validated_ips),
        port=port,
        timeout=timeout_sec,
        context=ssl_ctx,
    )
    try:
        conn.request("POST", path, body=body, headers=req_headers)
        resp = conn.getresponse()
        status = int(resp.status)
        resp.read(4096)
        if 300 <= status < 400:
            raise AlertTransportError(f"redirect_blocked_{status}")
        return status, ""
    except AlertTransportError:
        raise
    except (OSError, http.client.HTTPException, ssl.SSLError) as exc:
        raise AlertTransportError(f"transport_error:{type(exc).__name__}") from exc
    finally:
        try:
            conn.close()
        except Exception:
            pass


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


def _cooldown_lock_path(state_path: Path) -> Path:
    return Path(f"{state_path}.lock")


def _load_cooldown_state(state_path: Path, now_epoch: float) -> Dict[str, float]:
    state: Dict[str, float] = {}
    if not state_path.is_file():
        return state
    try:
        raw = json.loads(state_path.read_text(encoding="utf-8"))
    except Exception:
        return state
    if not isinstance(raw, dict):
        return state
    min_keep = now_epoch - 7 * 86400.0
    max_keep = now_epoch + 60.0
    for k, v in raw.items():
        if isinstance(k, str) and isinstance(v, (int, float)) and not isinstance(v, bool):
            fv = float(v)
            if math.isfinite(fv) and min_keep <= fv <= max_keep:
                state[k] = fv
    return state


def _is_in_cooldown(state_path: Path, dedupe_key: str, cooldown_sec: float, now_epoch: float) -> bool:
    if cooldown_sec <= 0.0:
        return False
    lock_path = _cooldown_lock_path(state_path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_SH)
        try:
            state = _load_cooldown_state(state_path, now_epoch)
            last_ts = state.get(dedupe_key)
            if last_ts is None:
                return False
            elapsed = now_epoch - last_ts
            return 0.0 <= elapsed < cooldown_sec
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def _record_cooldown(state_path: Path, dedupe_key: str, now_epoch: float) -> None:
    lock_path = _cooldown_lock_path(state_path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            state = _load_cooldown_state(state_path, now_epoch)
            state[dedupe_key] = now_epoch
            _atomic_write_json(state_path, state)
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


_ISO_DATE_RE = re.compile(
    r"(?<![A-Za-z0-9_/-])(\d{4}-\d{2}-\d{2})(?![A-Za-z0-9_/-]|\.[A-Za-z0-9])"
)
_UNFLAT_REPLAY_RE = re.compile(
    r"UNFLAT_REPLAY:(?P<sid>[^:\s]+):open_positions=(?P<open>-?\d+)"
    r":flat=(?P<flat>true|false):journal_closed=(?P<closed>true|false)",
    re.IGNORECASE,
)
_MORE_WARNINGS_RE = re.compile(r"^\+(\d+)\s+more\s+warnings?$")

_POSITIVE_INFO_EVENTS = frozenset({
    "post_close_ok",
    "live_paper_closed_flat",
    "live_paper_nrml_carry",
    "alert_test",
})
_ACTIVITY_INFO_EVENTS = frozenset({
    "live_paper_fills",
})

_FRIENDLY_HOSTS = {
    "daytrader-recorder": "Mumbai VM",
    "daytrader-research": "Research VM",
}

_EXIT_REASON_LABELS = {
    "time_exit": "Scheduled time exit",
    "stop_loss": "Stop-loss triggered",
    "gap_breach": "Overnight gap stop triggered",
    "gap_stop": "Overnight gap stop triggered",
    "session_closed_flat": "Session closed flat",
    "overnight_nrml_carry_checkpointed": "Saved for overnight carry",
    "signal_interrupted": "Stopped by signal",
    "duration_elapsed_resumable": "Run timer ended (resumable)",
    "unflat_at_session_end_or_unverified_carry": "Still had open legs or unverified carry at close",
    "stale_unclosed_nrml_carry": "Previous overnight carry is still unclosed",
    "emergency_halt_flag": "Emergency halt flag is active",
}

_CLOUD_BUDGET_ERROR_LABELS = {
    "invalid_cloud_budget_json": "Could not read config/cloud_budget.json",
    "symlinked_cloud_budget_config": "Rejected symlinked cloud_budget.json",
    "invalid_payment_methods": "Invalid payment methods list in cloud_budget.json",
    "invalid_alert_day_thresholds": "Invalid alert day thresholds in cloud_budget.json",
    "invalid_auto_charge_flag": "Invalid auto-charge setting in cloud_budget.json",
}

_DETAIL_LABELS = {
    "session_id": "Session",
    "trade_date": "Trade date",
    "entry_date": "Entry date",
    "expiry_date": "Expiry",
    "date": "Date",
    "fills_total": "Total fills",
    "open_positions": "Open legs",
    "carried_legs": "Carried legs",
    "gross_pnl_inr": "Gross P&L",
    "slippage_drag_already_in_gross_inr": "Slippage (in gross)",
    "fees_2026_inr": "Fees (2026)",
    "net_pnl_inr": "Net P&L",
    "flat": "Flat",
    "reconcile_clean": "Reconcile clean",
    "last_exit_reason": "Exit reason",
    "consecutive_failures": "Consecutive failures",
    "exit_code": "Exit code",
    "restarts": "Restarts",
    "ws_alive": "Live stream",
}

_STRATEGY_PREFIXES = (
    ("v5", "Overnight VRP (NIFTY)"),
    ("v5_sensex", "Overnight VRP (SENSEX)"),
    ("v2", "Intraday VRP (NIFTY)"),
)


def _is_finite_number(val: Any) -> bool:
    if not isinstance(val, (int, float)) or isinstance(val, bool):
        return False
    try:
        return math.isfinite(float(val))
    except (OverflowError, ValueError, TypeError):
        return False


def _to_exact_int(val: Any) -> Optional[int]:
    if isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float) and math.isfinite(val) and val.is_integer():
        return int(val)
    return None


def _format_inr(val: Any, *, signed: bool = False) -> str:
    if not _is_finite_number(val):
        return str(val)
    fval = float(val)
    if abs(fval) < 0.005:
        fval = 0.0
    mag = f"{abs(fval):,.2f}"
    if fval < 0:
        return f"-₹{mag}"
    if signed and fval > 0:
        return f"+₹{mag}"
    return f"₹{mag}"


def _format_human_date(raw: Any) -> str:
    s = "" if raw is None else str(raw).strip()
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        try:
            return datetime.strptime(s, "%Y-%m-%d").strftime("%d %b %Y")
        except ValueError:
            return s
    return s


def _humanize_dates_in_text(text: Any) -> str:
    s = "" if text is None else str(text)

    def _repl(match: re.Match[str]) -> str:
        return _format_human_date(match.group(1))

    return _ISO_DATE_RE.sub(_repl, s)


def _format_human_time(ts_ist: Any) -> str:
    s = "" if ts_ist is None else str(ts_ist).strip()
    try:
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S IST")
        hour_12 = dt.strftime("%I").lstrip("0") or "12"
        return f"{dt.strftime('%d %b')}, {hour_12}:{dt.strftime('%M %p')} IST"
    except ValueError:
        return s


def _friendly_host(host: Any) -> str:
    clean = "" if host is None else " ".join(str(host).splitlines()).strip()
    low = clean.lower()
    if low in _FRIENDLY_HOSTS:
        return _FRIENDLY_HOSTS[low]
    if low.endswith(".local") and len(clean) > 6:
        return clean[:-6].replace("-", " ").strip() or clean
    return clean or "unknown-host"


def friendly_strategy_name(raw: Any) -> str:
    s = "" if raw is None else str(raw).strip()
    low = s.lower()
    if "sensex" in low and ("v5" in low or "overnight" in low):
        return "Overnight VRP (SENSEX)"
    if "v5" in low or "1dte-overnight" in low or "1dte_overnight" in low:
        return "Overnight VRP (NIFTY)"
    if "v2" in low or "0dte" in low:
        return "Intraday VRP (NIFTY)"
    return s


def _humanize_exit_reason(raw: Any) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    low = s.lower()
    if low in _EXIT_REASON_LABELS:
        return _EXIT_REASON_LABELS[low]
    if "gap_breach" in low or "gap_stop" in low:
        return f"Overnight gap stop ({s})"
    if "stop_loss" in low:
        return f"Stop-loss ({s})"
    if "_" in s and " " not in s:
        return s.replace("_", " ").capitalize()
    return s


def _humanize_warning(raw: Any) -> str:
    clean = "" if raw is None else " ".join(str(raw).splitlines()).strip()
    if not clean:
        return ""

    def _replace_match(m: re.Match[str]) -> str:
        strat = friendly_strategy_name(m.group("sid"))
        open_pos = int(m.group("open"))
        is_flat = m.group("flat").lower() == "true"
        is_closed = m.group("closed").lower() == "true"
        leg_txt = f"{open_pos} open leg" if abs(open_pos) == 1 else f"{open_pos} open legs"
        if not is_flat:
            suffix = ", journal still open" if not is_closed else ""
            return f"{strat} replay did not close flat ({leg_txt}{suffix})"
        if not is_closed:
            return f"{strat} replay journal did not close cleanly ({leg_txt})"
        return f"{strat} replay closure check flagged ({leg_txt})"

    if _UNFLAT_REPLAY_RE.search(clean):
        replaced = _UNFLAT_REPLAY_RE.sub(_replace_match, clean)
        return _humanize_dates_in_text(replaced)
    return _humanize_dates_in_text(clean)


def _format_clean_flat(raw: Any) -> str:
    s = str(raw or "").strip()
    parts = [p.strip().lower() for p in s.split("/")]
    if len(parts) == 2 and all(p in ("true", "false") for p in parts):
        clean_ok = parts[0] == "true"
        flat_ok = parts[1] == "true"
        if clean_ok and flat_ok:
            return "Clean & flat"
        if clean_ok and not flat_ok:
            return "Not flat ⚠️"
        if not clean_ok and flat_ok:
            return "Reconcile mismatch ⚠️"
        return "Not flat & reconcile mismatch ⚠️"
    return s


def _severity_badge(severity: str, event: str) -> str:
    if severity == "CRITICAL":
        return "🔴"
    if severity == "WARNING":
        return "⚠️"
    if event in _POSITIVE_INFO_EVENTS:
        return "🟢"
    if event in _ACTIVITY_INFO_EVENTS:
        return "📌"
    return "ℹ️"


def _format_strategy_section(details: Dict[str, Any], consumed: set[str]) -> List[str]:
    rows: List[str] = []
    for prefix, label in _STRATEGY_PREFIXES:
        fills_k = f"{prefix}_fills"
        net_k = f"{prefix}_net_inr"
        cf_k = f"{prefix}_clean_flat"
        gross_k = f"{prefix}_gross_inr"
        slip_k = f"{prefix}_slippage_inr"
        fees_k = f"{prefix}_fees_inr"
        if fills_k not in details and net_k not in details:
            continue
        for k in (fills_k, net_k, cf_k, gross_k, slip_k, fees_k):
            if k in details:
                consumed.add(k)
        fills = details.get(fills_k)
        net = details.get(net_k)
        cf_raw = details.get(cf_k)
        cf_txt = _format_clean_flat(cf_raw) if cf_raw is not None else ""

        fills_int = _to_exact_int(fills)
        net_num = float(net) if _is_finite_number(net) else None
        gross = details.get(gross_k)
        slip = details.get(slip_k)
        fees = details.get(fees_k)
        has_nonzero_attr = any(
            _is_finite_number(x) and abs(float(x)) >= 0.005 for x in (gross, slip, fees)
        )

        if (
            fills_int == 0
            and (net_num is None or abs(net_num) < 0.005)
            and cf_txt == "Clean & flat"
            and not has_nonzero_attr
        ):
            rows.append(f"• {label}: No trades · Clean & flat")
            continue

        parts: List[str] = []
        if net_num is not None:
            parts.append(_format_inr(net_num, signed=True))
        if fills_int is not None:
            parts.append(f"{fills_int} fill" if abs(fills_int) == 1 else f"{fills_int} fills")
        if cf_txt:
            parts.append(cf_txt)
        rows.append(f"• {label}: {' · '.join(parts)}" if parts else f"• {label}")

        if _is_finite_number(gross) or _is_finite_number(slip) or _is_finite_number(fees):
            attr_parts: List[str] = []
            if _is_finite_number(gross):
                g_txt = f"Gross {_format_inr(gross, signed=True)}"
                if _is_finite_number(slip):
                    g_txt += f" (slip {_format_inr(slip)})"
                attr_parts.append(g_txt)
            elif _is_finite_number(slip):
                attr_parts.append(f"Slip {_format_inr(slip)}")
            if _is_finite_number(fees):
                attr_parts.append(f"Fees {_format_inr(fees)}")
            if attr_parts:
                rows.append("  " + " · ".join(attr_parts))

    if "audit_parse_error" in details:
        consumed.add("audit_parse_error")
        rows.append("• Strategy audit: Could not read audit summary file ⚠️")
    if "audit_summary_error" in details:
        consumed.add("audit_summary_error")
        rows.append(f"• Strategy audit: Error reading summary ({details['audit_summary_error']}) ⚠️")
    return rows


def _format_pnl_section(details: Dict[str, Any], consumed: set[str]) -> List[str]:
    has_breakdown = (
        "gross_pnl_inr" in details
        or "fees_2026_inr" in details
        or "slippage_drag_already_in_gross_inr" in details
    )
    if not has_breakdown:
        return []
    rows: List[str] = []
    if _is_finite_number(details.get("net_pnl_inr")):
        consumed.add("net_pnl_inr")
        rows.append(f"• Net P&L: {_format_inr(details['net_pnl_inr'], signed=True)}")
    if _is_finite_number(details.get("gross_pnl_inr")):
        consumed.add("gross_pnl_inr")
        gross_line = f"• Gross P&L: {_format_inr(details['gross_pnl_inr'], signed=True)}"
        if _is_finite_number(details.get("slippage_drag_already_in_gross_inr")):
            consumed.add("slippage_drag_already_in_gross_inr")
            gross_line += f" (incl. {_format_inr(details['slippage_drag_already_in_gross_inr'])} slippage)"
        rows.append(gross_line)
    elif _is_finite_number(details.get("slippage_drag_already_in_gross_inr")):
        consumed.add("slippage_drag_already_in_gross_inr")
        rows.append(f"• Slippage: {_format_inr(details['slippage_drag_already_in_gross_inr'])}")
    if _is_finite_number(details.get("fees_2026_inr")):
        consumed.add("fees_2026_inr")
        rows.append(f"• Fees (2026): {_format_inr(details['fees_2026_inr'])}")

    book_parts: List[str] = []
    ft = _to_exact_int(details.get("fills_total"))
    if ft is not None:
        consumed.add("fills_total")
        book_parts.append(f"{ft} fill" if abs(ft) == 1 else f"{ft} fills")
    if isinstance(details.get("flat"), bool) and isinstance(details.get("reconcile_clean"), bool):
        consumed.add("flat")
        consumed.add("reconcile_clean")
        book_parts.append(_format_clean_flat(f"{details['reconcile_clean']}/{details['flat']}"))
    if book_parts:
        rows.append("• Book: " + " · ".join(book_parts))
    return rows


def _format_server_cloud_section(details: Dict[str, Any], consumed: set[str]) -> List[str]:
    rows: List[str] = []
    if _is_finite_number(details.get("disk_used_pct")):
        consumed.add("disk_used_pct")
        pct = int(round(float(details["disk_used_pct"])))
        warn_flag = " ⚠️" if pct >= 80 else ""
        rows.append(f"• VM Disk: {pct}% used{warn_flag}")

    if "cloud_budget_error" in details:
        consumed.add("cloud_budget_error")
        err_key = str(details["cloud_budget_error"]).strip()
        friendly_err = _CLOUD_BUDGET_ERROR_LABELS.get(err_key, err_key.replace("_", " "))
        rows.append(f"• Cloud budget: {friendly_err} ⚠️")

    gcp_keys = (
        "gcp_trial_status",
        "gcp_trial_days_left",
        "gcp_trial_expiry",
        "gcp_credits_inr",
        "gcp_guard_level",
    )
    if any(k in details for k in gcp_keys):
        for k in gcp_keys:
            if k in details:
                consumed.add(k)
        credits_raw = str(details.get("gcp_credits_inr") or "").strip().replace("Rs ", "₹")
        trial_status = str(details.get("gcp_trial_status") or "").strip()
        if not trial_status and _is_finite_number(details.get("gcp_trial_days_left")):
            days_left = int(round(float(details["gcp_trial_days_left"])))
            if days_left > 0:
                trial_status = f"expires in {days_left}d"
            elif days_left == 0:
                trial_status = "EXPIRED TODAY"
            else:
                trial_status = f"EXPIRED {abs(days_left)}d ago"
        expiry_raw = details.get("gcp_trial_expiry")
        expiry_str = _format_human_date(expiry_raw) if expiry_raw else ""
        trial_note_parts = [p for p in (trial_status, expiry_str) if p]
        trial_note = ", ".join(trial_note_parts)

        if credits_raw:
            if trial_note and " trial" in credits_raw:
                credits_line = credits_raw.replace(" trial", f" trial ({trial_note})", 1)
            elif trial_note:
                credits_line = f"{credits_raw} ({trial_note})"
            else:
                credits_line = credits_raw
            rows.append(f"• GCP Credits: {credits_line}")
        elif trial_note:
            rows.append(f"• GCP Trial: {trial_note}")
    return rows


def _format_generic_detail_line(key: Any, val: Any) -> Optional[str]:
    if val is None:
        return None
    key_s = str(key)
    label = _DETAIL_LABELS.get(key_s, key_s.replace("_", " ").strip().capitalize())
    if key_s == "ws_alive" and isinstance(val, bool):
        return f"• {label}: {'Still running ✅' if val else 'Disconnected ❌'}"
    if isinstance(val, bool):
        return f"• {label}: {'Yes' if val else 'No'}"
    if key_s.endswith("_pnl_inr") and _is_finite_number(val):
        return f"• {label}: {_format_inr(val, signed=True)}"
    if key_s.endswith("_inr") and _is_finite_number(val):
        return f"• {label}: {_format_inr(val)}"
    if key_s.endswith("_pct") and _is_finite_number(val):
        return f"• {label}: {val}%"
    if key_s in ("last_exit_reason", "stop_reason"):
        pretty = _humanize_exit_reason(val)
        return f"• {label}: {pretty}" if pretty else None
    if key_s == "carried_legs" and isinstance(val, list):
        n = len(val)
        return f"• {label}: {n} leg" if n == 1 else f"• {label}: {n} legs"
    if isinstance(val, list):
        if not val:
            return None
        return f"• {label}: {', '.join(str(x) for x in val[:6])}"
    if isinstance(val, dict):
        if not val:
            return None
        compact = ", ".join(f"{k}: {v}" for k, v in list(val.items())[:6])
        return f"• {label}: {compact}"
    sval = _format_human_date(val) if key_s.endswith("_date") or key_s == "date" else str(val).strip()
    if not sval:
        return None
    return f"• {label}: {sval}"


def _format_alert_text(
    *,
    severity: Any,
    event: Any,
    title: Any,
    body: Any,
    ts_ist: Any,
    host: Any,
    details: Any,
) -> str:
    sev = "" if severity is None else str(severity).strip().upper()
    ev = "" if event is None else str(event).strip()
    safe_details: Dict[str, Any] = {str(k): v for k, v in details.items()} if isinstance(details, dict) else {}

    badge = _severity_badge(sev, ev)
    raw_title = "" if title is None else " ".join(str(title).splitlines()).strip()[:160]
    clean_title = _humanize_dates_in_text(raw_title or ev or "Alert")
    blocks: List[str] = [f"{badge} Daytrader · {clean_title}"]

    clean_body = "" if body is None else str(body).strip()
    if clean_body:
        body_lines = [
            _humanize_warning(ln) if _UNFLAT_REPLAY_RE.search(ln) else _humanize_dates_in_text(ln)
            for ln in clean_body.splitlines()
            if ln.strip()
        ]
        if body_lines:
            blocks.append("\n".join(body_lines))

    consumed: set[str] = set()

    # 1. Explicit audit warnings (rendered first for instant visibility)
    warn_items: List[str] = []
    raw_warnings = safe_details.get("audit_warnings")
    if isinstance(raw_warnings, list):
        consumed.add("audit_warnings")
        warn_items = [
            _humanize_warning(w)
            for w in raw_warnings
            if w is not None and str(w).strip()
        ]
        warn_items = [w for w in warn_items if w]
        if warn_items:
            warn_total = len(warn_items)
            more_m = _MORE_WARNINGS_RE.match(warn_items[-1])
            if more_m and len(warn_items) > 1:
                warn_total = (len(warn_items) - 1) + int(more_m.group(1))
            hdr = f"⚠️ {warn_total} warning found:" if warn_total == 1 else f"⚠️ {warn_total} warnings found:"
            blocks.append("\n".join([hdr] + [f"• {w}" for w in warn_items]))

    # 2. Paper strategy replay summary (v5 / v5_sensex / v2)
    strategy_rows = _format_strategy_section(safe_details, consumed)
    if strategy_rows:
        blocks.append("\n".join(["📊 Paper Strategy Summary"] + strategy_rows))

    # 3. Direct live-paper P&L breakdown (when gross/fees/slippage present)
    pnl_rows = _format_pnl_section(safe_details, consumed)
    if pnl_rows:
        blocks.append("\n".join(["💰 Paper P&L"] + pnl_rows))

    # 4. Server disk & GCP cloud credits
    server_rows = _format_server_cloud_section(safe_details, consumed)
    if server_rows:
        use_server_hdr = bool(strategy_rows or pnl_rows or warn_items)
        if use_server_hdr:
            blocks.append("\n".join(["☁️ Server & Credits"] + server_rows))
        else:
            blocks.append("\n".join(server_rows))

    # 5. Any remaining ungrouped details (skip verbose session_id on routine INFO alerts)
    if sev == "INFO" and "session_id" in safe_details:
        consumed.add("session_id")
    extra_rows: List[str] = []
    for k, v in safe_details.items():
        if k in consumed:
            continue
        line = _format_generic_detail_line(k, v)
        if line:
            extra_rows.append(line)
    if extra_rows:
        blocks.append("\n".join(extra_rows))

    footer = f"Paper only (paper_only) · {_friendly_host(host)} · {_format_human_time(ts_ist)}"
    content = "\n\n".join(blocks)
    full_text = f"{content}\n\n{footer}"
    if len(full_text) <= MAX_MESSAGE_CHARS:
        return full_text
    suffix = f"\n...[truncated]\n\n{footer}"
    if len(suffix) >= MAX_MESSAGE_CHARS:
        return footer[:MAX_MESSAGE_CHARS]
    budget = MAX_MESSAGE_CHARS - len(suffix)
    return content[:budget].rstrip() + suffix


def emit_alert(
    *,
    event: str,
    title: str,
    body: Any = "",
    severity: str = "INFO",
    details: Optional[Dict[str, Any]] = None,
    dedupe_key: Optional[str] = None,
    cooldown_sec: float = DEFAULT_COOLDOWN_SEC,
    state_path: Optional[Path] = None,
    config: Optional[AlertConfig] = None,
    transport: Optional[AlertTransport] = None,
    now_epoch: Optional[float] = None,
) -> Dict[str, Any]:
    """Emit a fail-open, rate-limited alert to configured Telegram / HTTPS webhook channels.

    Never raises; always returns a structured sanitized result dictionary.
    """
    try:
        sev = str(severity or "INFO").strip().upper()
        if sev not in ALLOWED_SEVERITIES:
            sev = "INFO"
        clean_event = str(event or "generic").strip()[:80] or "generic"
        clean_title = str(title or clean_event).strip()[:160] or clean_event
        clean_body = "" if body is None else str(body)
        clean_details = _sanitize_details(details) if isinstance(details, dict) else {}
        if not isinstance(clean_details, dict):
            clean_details = {}

        cfg = config if config is not None else load_alert_config()
        if not cfg.configured:
            out: Dict[str, Any] = {
                "configured": False,
                "sent": False,
                "suppressed": False,
                "channels": {},
                "skipped_reason": "unconfigured",
            }
            if cfg.config_errors:
                out["config_errors"] = list(cfg.config_errors)
            return out

        if (
            now_epoch is not None
            and isinstance(now_epoch, (int, float))
            and not isinstance(now_epoch, bool)
            and math.isfinite(float(now_epoch))
            and _MIN_VALID_EPOCH <= float(now_epoch) <= _MAX_VALID_EPOCH
        ):
            now_ts = float(now_epoch)
        else:
            now_ts = time.time()

        dkey = (str(dedupe_key) if dedupe_key is not None else f"{sev}:{clean_event}").strip()[:160]
        cd = (
            float(cooldown_sec)
            if (
                isinstance(cooldown_sec, (int, float))
                and not isinstance(cooldown_sec, bool)
                and math.isfinite(float(cooldown_sec))
            )
            else DEFAULT_COOLDOWN_SEC
        )
        if state_path is not None and cd > 0.0:
            try:
                if _is_in_cooldown(state_path, dkey, cd, now_ts):
                    return {
                        "configured": True,
                        "sent": False,
                        "suppressed": True,
                        "dedupe_key": dkey,
                        "channels": {},
                    }
            except Exception:
                # Fail-open on cooldown file corruption/IO error: still deliver alert
                pass

        ts_ist = datetime.fromtimestamp(now_ts, tz=IST).strftime("%Y-%m-%d %H:%M:%S IST")
        try:
            host = socket.gethostname()[:64] or "unknown-host"
        except Exception:
            host = "unknown-host"
        text = _format_alert_text(
            severity=sev,
            event=clean_event,
            title=clean_title,
            body=clean_body,
            ts_ist=ts_ist,
            host=host,
            details=clean_details,
        )

        send_fn = transport if transport is not None else _default_transport
        channels: Dict[str, Dict[str, Any]] = {}
        any_sent = False

        if cfg.has_telegram and cfg.telegram_bot_token and cfg.telegram_chat_id:
            tg_url = f"https://api.telegram.org/bot{cfg.telegram_bot_token}/sendMessage"
            tg_payload = json.dumps(
                {
                    "chat_id": cfg.telegram_chat_id,
                    "text": text,
                    "disable_web_page_preview": True,
                },
                allow_nan=False,
            ).encode("utf-8")
            try:
                status_code, _ = send_fn(
                    tg_url,
                    {"Content-Type": "application/json", "User-Agent": "ai-daytrader-alerts/1.0"},
                    tg_payload,
                    cfg.timeout_sec,
                )
                ok = 200 <= int(status_code) < 300
                channels["telegram"] = {"ok": ok, "status_code": int(status_code)}
                any_sent = any_sent or ok
            except AlertTransportError as exc:
                channels["telegram"] = {"ok": False, "error": str(exc)[:120]}
            except Exception as exc:
                # Never echo raw exception text (could contain bot URL/token)
                channels["telegram"] = {"ok": False, "error": f"transport_error:{type(exc).__name__}"}

        if cfg.has_webhook and cfg.webhook_url:
            hook_payload = json.dumps(
                {
                    "app": "ai-daytrader",
                    "mode": "paper_only",
                    "live_execution_enabled": False,
                    "severity": sev,
                    "event": clean_event,
                    "title": clean_title,
                    "text": text,
                    "content": text,  # Discord-compatible field name
                    "ts_ist": ts_ist,
                    "host": host,
                    "details": clean_details,
                },
                allow_nan=False,
            ).encode("utf-8")
            try:
                status_code, _ = send_fn(
                    cfg.webhook_url,
                    {"Content-Type": "application/json", "User-Agent": "ai-daytrader-alerts/1.0"},
                    hook_payload,
                    cfg.timeout_sec,
                )
                ok = 200 <= int(status_code) < 300
                channels["webhook"] = {"ok": ok, "status_code": int(status_code)}
                any_sent = any_sent or ok
            except AlertTransportError as exc:
                channels["webhook"] = {"ok": False, "error": str(exc)[:120]}
            except Exception as exc:
                # Never echo raw exception text (could contain webhook secret path/query)
                channels["webhook"] = {"ok": False, "error": f"transport_error:{type(exc).__name__}"}

        if any_sent and state_path is not None and cd > 0.0:
            try:
                _record_cooldown(state_path, dkey, now_ts)
            except Exception:
                pass

        out_res: Dict[str, Any] = {
            "configured": True,
            "sent": any_sent,
            "all_ok": bool(channels) and all(bool(ch.get("ok")) for ch in channels.values()),
            "suppressed": False,
            "severity": sev,
            "event": clean_event,
            "channels": channels,
        }
        if cfg.config_errors:
            out_res["config_errors"] = list(cfg.config_errors)
        return out_res
    except Exception as exc:
        return {
            "configured": False,
            "sent": False,
            "suppressed": False,
            "channels": {},
            "error": f"emit_alert_error:{type(exc).__name__}",
        }


_ASYNC_QUEUE: queue.Queue[Dict[str, Any]] = queue.Queue(maxsize=32)
_ASYNC_LOCK = threading.Lock()
_ASYNC_WORKER: Optional[threading.Thread] = None


def _async_worker_loop() -> None:
    while True:
        kwargs = _ASYNC_QUEUE.get()
        try:
            emit_alert(**kwargs)
        except Exception:
            pass
        finally:
            _ASYNC_QUEUE.task_done()


def emit_alert_async(**kwargs: Any) -> bool:
    """Enqueue an alert onto a bounded background daemon thread; never blocks or raises."""
    try:
        cfg = kwargs.get("config")
        if cfg is not None and not cfg.configured:
            return False
        global _ASYNC_WORKER
        with _ASYNC_LOCK:
            if _ASYNC_WORKER is None or not _ASYNC_WORKER.is_alive():
                _ASYNC_WORKER = threading.Thread(
                    target=_async_worker_loop,
                    name="daytrader-alert-worker",
                    daemon=True,
                )
                _ASYNC_WORKER.start()
        _ASYNC_QUEUE.put_nowait(dict(kwargs))
        return True
    except Exception:
        return False


def summarize_audit_for_alert(audit_path: Path) -> Dict[str, Any]:
    """Extract concise, strictly sanitized P&L/health fields from a post-session audit JSON."""
    if not audit_path.is_file():
        return {}
    try:
        raw = json.loads(audit_path.read_text(encoding="utf-8"))
    except Exception:
        return {"audit_parse_error": True}
    if not isinstance(raw, dict):
        return {}
    out: Dict[str, Any] = {}
    for label, key in (
        ("v5", "durable_paper_replay_v5_1dte_overnight"),
        ("v5_sensex", "durable_paper_replay_v5_sensex_1dte_overnight"),
        ("v2", "durable_paper_replay_v2_0dte"),
    ):
        blk = raw.get(key)
        if isinstance(blk, dict):
            fills = blk.get("fills_total", 0)
            net = blk.get("net_pnl_inr", 0.0)
            flat = blk.get("flat", True)
            clean = blk.get("reconcile_clean", True)
            out[f"{label}_fills"] = fills
            out[f"{label}_net_inr"] = net
            out[f"{label}_clean_flat"] = f"{bool(clean)}/{bool(flat)}"
            if _is_finite_number(blk.get("gross_pnl_inr")):
                out[f"{label}_gross_inr"] = float(blk["gross_pnl_inr"])
            if _is_finite_number(blk.get("slippage_drag_already_in_gross_inr")):
                out[f"{label}_slippage_inr"] = float(blk["slippage_drag_already_in_gross_inr"])
            if _is_finite_number(blk.get("fees_2026_inr")):
                out[f"{label}_fees_inr"] = float(blk["fees_2026_inr"])
    raw_warns = raw.get("audit_warnings")
    if isinstance(raw_warns, list):
        cleaned_all = [
            " ".join(str(w).splitlines()).strip()[:240]
            for w in raw_warns
            if w is not None and " ".join(str(w).splitlines()).strip()
        ]
        if cleaned_all:
            if len(cleaned_all) > 5:
                extra = len(cleaned_all) - 5
                out["audit_warnings"] = cleaned_all[:5] + [
                    f"+{extra} more warning" if extra == 1 else f"+{extra} more warnings"
                ]
            else:
                out["audit_warnings"] = cleaned_all
    return out
