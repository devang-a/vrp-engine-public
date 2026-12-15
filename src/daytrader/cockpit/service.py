"""Pure-stdlib telemetry aggregator & safe local emergency-stop controller for the Web Cockpit.

Strictly read-only against broker/policy (`live_execution_enabled = false`; never edits `config/policy.json`,
never sends broker orders, never touches `/path/to/ai-portfolio`).
"""
from __future__ import annotations

import fcntl
import json
import math
import os
import re
import secrets
import shlex
import shutil
import signal
import statistics
import subprocess
import threading
import time
import urllib.parse
from contextlib import contextmanager
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from daytrader.core.clock import IST
from daytrader.data.backfill import atomic_json
from daytrader.ops.cloud_budget import load_cloud_budget_status
from daytrader.research.pre_market_regime import (
    BUILTIN_HIGH_IMPACT_EVENTS,
    _load_extra_calendar,
    evaluate_pre_market_regime,
)

_HALT_THREAD_LOCK = threading.Lock()

ALLOWED_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
MAX_VALID_PID = 4_194_304
_MIN_VALID_TS_NS = 946_684_800_000_000_000  # 2000-01-01T00:00:00Z
_MAX_VALID_TS_NS = 4_102_444_800_000_000_000  # 2100-01-01T00:00:00Z
_PYTHON_EXE_RE = re.compile(r"^python(\d+(\.\d+)*)?$", re.IGNORECASE)
_PYTHON_OPTS_WITH_ARG = frozenset({"-W", "-X"})
_PYTHON_BOOL_OPTS = frozenset({"-B", "-E", "-I", "-O", "-OO", "-P", "-S", "-b", "-bb", "-d", "-i", "-q", "-s", "-u", "-v", "-x"})
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Official 2026 NSE trading holidays per Circular NSE/CMTR/71775 (12 Dec 2025).
KNOWN_NSE_HOLIDAYS = frozenset({
    "2026-01-26",  # Republic Day
    "2026-03-03",  # Holi
    "2026-03-26",  # Shri Ram Navami
    "2026-03-31",  # Shri Mahavir Jayanti
    "2026-04-03",  # Good Friday
    "2026-04-14",  # Dr. Baba Saheb Ambedkar Jayanti
    "2026-05-01",  # Maharashtra Day
    "2026-05-28",  # Bakri Id
    "2026-06-26",  # Muharram
    "2026-09-14",  # Ganesh Chaturthi
    "2026-10-02",  # Mahatma Gandhi Jayanti
    "2026-10-20",  # Dussehra
    "2026-11-10",  # Diwali-Balipratipada
    "2026-11-24",  # Prakash Gurpurb Sri Guru Nanak Dev
    "2026-12-25",  # Christmas
})


def validate_loopback_host(host: str) -> str:
    cleaned = (host or "").strip()
    if cleaned not in ALLOWED_LOOPBACK_HOSTS:
        raise ValueError(
            f"Cockpit must bind strictly to loopback ({sorted(ALLOWED_LOOPBACK_HOSTS)}), got {cleaned!r}"
        )
    return cleaned


def _normalize_default_port(scheme: str, port: Optional[int]) -> Optional[int]:
    if port is not None:
        return port
    s = (scheme or "http").lower()
    if s == "https":
        return 443
    if s == "http":
        return 80
    return None


def parse_host_header(
    raw_host: Optional[str],
    req_scheme: str = "http",
) -> Tuple[Optional[str], Optional[int]]:
    """Parse an HTTP Host header into (lowercase_hostname, explicit_port_or_none) without raising."""
    if not isinstance(raw_host, str):
        return None, None
    cleaned = raw_host.strip()
    if not cleaned or any(ch.isspace() or ord(ch) < 32 for ch in cleaned):
        return None, None
    if "/" in cleaned or "@" in cleaned or "?" in cleaned or "#" in cleaned:
        return None, None
    scheme = (req_scheme or "http").lower()
    if scheme not in ("http", "https"):
        scheme = "http"
    try:
        parsed = urllib.parse.urlsplit(f"{scheme}://{cleaned}")
        port = parsed.port
    except ValueError:
        return None, None
    if (
        not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        return None, None
    if port is not None and not (1 <= port <= 65535):
        return None, None
    return parsed.hostname.lower(), port


def _compare_tokens_safely(supplied: Any, expected: Any) -> bool:
    """Constant-time token comparison safe for arbitrary Unicode / non-ASCII strings."""
    if not isinstance(supplied, str) or not isinstance(expected, str):
        return False
    if not expected:
        return False
    try:
        sup_bytes = supplied.encode("utf-8", errors="strict")
        exp_bytes = expected.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return False
    return secrets.compare_digest(sup_bytes, exp_bytes)


def verify_cockpit_request(
    req_host: str,
    req_port: Optional[int],
    origin: Optional[str] = None,
    *,
    req_scheme: str = "http",
    require_token: bool = False,
    supplied_token: str = "",
    expected_token: str = "",
    allow_testserver: bool = True,
) -> Optional[str]:
    """Return an error string if a cockpit request fails Host, Origin, or CSRF token checks, else None."""
    if not isinstance(req_host, str):
        return "Non-loopback cockpit Host forbidden"
    host = req_host.strip().lower()
    allowed_hosts = {"127.0.0.1", "localhost", "::1"}
    if allow_testserver:
        allowed_hosts.add("testserver")
    if not host or host not in allowed_hosts:
        return "Non-loopback cockpit Host forbidden"

    if req_port is not None:
        if isinstance(req_port, bool) or not isinstance(req_port, int) or not (1 <= req_port <= 65535):
            return "Malformed cockpit Host port"

    norm_req_port = _normalize_default_port(req_scheme, req_port)

    if origin is not None:
        if not isinstance(origin, str):
            return "Cross-origin cockpit request forbidden"
        cleaned_origin = origin.strip()
        if not cleaned_origin or any(ch.isspace() or ord(ch) < 32 for ch in cleaned_origin):
            return "Cross-origin cockpit request forbidden"
        try:
            parsed = urllib.parse.urlsplit(cleaned_origin)
            orig_port = parsed.port
        except ValueError:
            return "Malformed cockpit Origin header"
        orig_host = (parsed.hostname or "").lower()
        if (
            parsed.scheme not in ("http", "https")
            or not orig_host
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in ("", "/")
            or parsed.query
            or parsed.fragment
            or orig_host not in ("127.0.0.1", "localhost", "::1")
        ):
            return "Cross-origin cockpit request forbidden"
        if orig_port is not None and not (1 <= orig_port <= 65535):
            return "Malformed cockpit Origin header"
        norm_req_scheme = (req_scheme or "http").strip().lower()
        norm_orig_port = _normalize_default_port(parsed.scheme, orig_port)
        if host != "testserver" and (
            parsed.scheme != norm_req_scheme
            or orig_host != host
            or norm_orig_port != norm_req_port
        ):
            return "Cross-origin cockpit request forbidden"

    if require_token and not _compare_tokens_safely(supplied_token, expected_token):
        return "Missing or invalid X-Cockpit-Token"
    return None


def verify_cockpit_mutation_request(
    req_host: str,
    req_port: Optional[int],
    origin: Optional[str],
    supplied_token: str,
    expected_token: str,
    *,
    req_scheme: str = "http",
    allow_testserver: bool = True,
) -> Optional[str]:
    """Return an error string if a cockpit mutation request fails Host/Origin/CSRF checks, else None."""
    return verify_cockpit_request(
        req_host=req_host,
        req_port=req_port,
        origin=origin,
        req_scheme=req_scheme,
        require_token=True,
        supplied_token=supplied_token,
        expected_token=expected_token,
        allow_testserver=allow_testserver,
    )


def _reject_nonfinite_json_constant(token: str) -> Any:
    raise ValueError(f"nonfinite_json:{token}")


def _parse_finite_json_float(raw: str) -> float:
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"nonfinite_json_float:{raw}")
    return val


def _read_json_with_status(path: Path) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Read a JSON object safely, distinguishing missing (None, None) from corrupt (None, reason)."""
    if not path.exists():
        return None, None
    if not path.is_file():
        return None, "not_a_file"
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None, "invalid_utf8_or_unreadable"
    try:
        data = json.loads(
            raw,
            parse_constant=_reject_nonfinite_json_constant,
            parse_float=_parse_finite_json_float,
        )
    except (json.JSONDecodeError, ValueError):
        return None, "malformed_json"
    if not isinstance(data, dict):
        return None, "non_object_json"
    return data, None


def _read_json_safe(path: Path) -> Optional[Dict[str, Any]]:
    data, _ = _read_json_with_status(path)
    return data


def _safe_dict(val: Any) -> Dict[str, Any]:
    return val if isinstance(val, dict) else {}


def _safe_list(val: Any) -> List[Any]:
    return val if isinstance(val, list) else []


def _safe_int(
    val: Any,
    default: int = 0,
    *,
    min_val: Optional[int] = None,
    max_val: Optional[int] = None,
) -> Tuple[int, bool]:
    if val is None:
        return default, True
    if isinstance(val, bool):
        return default, False
    if isinstance(val, int):
        out = val
    elif isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            return default, False
        out = int(val)
    elif isinstance(val, str):
        cleaned = val.strip()
        if not cleaned:
            return default, True
        try:
            out = int(cleaned)
        except ValueError:
            return default, False
    else:
        return default, False
    if min_val is not None and out < min_val:
        return default, False
    if max_val is not None and out > max_val:
        return default, False
    return out, True


def _safe_float(
    val: Any,
    default: float = 0.0,
    *,
    min_val: Optional[float] = None,
    max_val: Optional[float] = None,
) -> Tuple[float, bool]:
    if val is None:
        return default, True
    if isinstance(val, bool):
        return default, False
    try:
        out = float(val)
    except (TypeError, ValueError, OverflowError):
        return default, False
    if not math.isfinite(out):
        return default, False
    if min_val is not None and out < min_val:
        return default, False
    if max_val is not None and out > max_val:
        return default, False
    return out, True


def _safe_optional_float(
    val: Any,
    *,
    min_val: Optional[float] = None,
    max_val: Optional[float] = None,
) -> Tuple[Optional[float], bool]:
    if val is None:
        return None, True
    if isinstance(val, bool):
        return None, False
    try:
        out = float(val)
    except (TypeError, ValueError, OverflowError):
        return None, False
    if not math.isfinite(out):
        return None, False
    if min_val is not None and out < min_val:
        return None, False
    if max_val is not None and out > max_val:
        return None, False
    return out, True


def _safe_str(val: Any, default: Optional[str] = None, *, max_len: int = 240) -> Optional[str]:
    if not isinstance(val, str):
        return default
    cleaned = val.strip()
    if not cleaned:
        return default
    return cleaned[:max_len]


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
)


def _is_secret_key(key: str) -> bool:
    low = key.strip().lower()
    if low in ("sid", "auth", "jwt", "session_cookie"):
        return True
    return any(tok in low for tok in _SECRET_KEY_SUBSTRINGS)


def _sanitize_telemetry_obj(val: Any, *, depth: int = 0) -> Any:
    """Recursively sanitize nested telemetry objects: finite numbers only, no secret keys."""
    if depth > 6:
        return None
    if val is None or isinstance(val, bool):
        return val
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return val if math.isfinite(val) else None
    if isinstance(val, str):
        return val[:500]
    if isinstance(val, list):
        return [_sanitize_telemetry_obj(item, depth=depth + 1) for item in val[:100]]
    if isinstance(val, dict):
        out: Dict[str, Any] = {}
        for k, v in list(val.items())[:100]:
            ks = str(k)
            if _is_secret_key(ks):
                continue
            out[ks] = _sanitize_telemetry_obj(v, depth=depth + 1)
        return out
    return str(val)[:240]


def _validate_local_pid(pid: Any) -> Optional[int]:
    if isinstance(pid, bool) or not isinstance(pid, int):
        return None
    if pid <= 1 or pid > MAX_VALID_PID:
        return None
    return pid


def _validate_ts_ns(ts_ns: Any) -> Tuple[Optional[int], bool]:
    if ts_ns is None:
        return None, True
    if isinstance(ts_ns, bool) or not isinstance(ts_ns, int):
        return None, False
    if ts_ns < _MIN_VALID_TS_NS or ts_ns > _MAX_VALID_TS_NS:
        return None, False
    return ts_ns, True


def _format_ts_ns_ist(ts_ns: int) -> Optional[str]:
    try:
        return datetime.fromtimestamp(ts_ns / 1e9, tz=IST).isoformat()
    except (OverflowError, OSError, ValueError):
        return None


def _dir_size_bytes(root: Path) -> int:
    if not root.exists():
        return 0
    total = 0
    for p in root.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            continue
    return total


def _is_path_within(candidate: Path, root: Path) -> bool:
    try:
        cand_res = candidate.resolve()
        root_res = root.resolve()
        return cand_res == root_res or root_res in cand_res.parents
    except OSError:
        return False


def _get_process_cwd(pid: int) -> Optional[Path]:
    """Return the live process's working directory on Linux (/proc) or macOS (lsof), else None."""
    proc_cwd = Path(f"/proc/{pid}/cwd")
    try:
        if proc_cwd.exists():
            return Path(os.readlink(proc_cwd)).resolve()
    except OSError:
        pass
    try:
        out = subprocess.check_output(
            ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=2,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    for line in out.splitlines():
        if line.startswith("n") and len(line) > 1:
            try:
                return Path(line[1:]).resolve()
            except OSError:
                return None
    return None


def _matches_daytrader_command(
    argv: List[str],
    repo_root: Optional[Path] = None,
) -> Tuple[bool, str]:
    """Strictly verify argv is a real local daytrader recorder/paper process (no substring spoofs)."""
    if not argv:
        return False, "empty_argv"
    exe_path = Path(argv[0])
    exe_base = exe_path.name

    # Case 1: Native Rust daytrader-feed binary
    if exe_base == "daytrader-feed":
        if repo_root is not None and not _is_path_within(exe_path, repo_root):
            return False, "native_feed_outside_repo"
        return True, "native_feed"

    # Case 2: Python `-m daytrader.cli (record-daemon|paper-session)` or `-m daytrader.data.feed_daemon`
    if not _PYTHON_EXE_RE.fullmatch(exe_base):
        return False, "non_daytrader_executable"

    idx = 1
    n = len(argv)
    while idx < n:
        arg = argv[idx]
        if arg == "-m":
            if idx + 1 >= n:
                return False, "missing_module_after_m"
            mod = argv[idx + 1]
            if mod == "daytrader.data.feed_daemon":
                return True, "python_feed_daemon"
            if mod == "daytrader.cli":
                if idx + 2 < n and argv[idx + 2] in ("record-daemon", "paper-session"):
                    return True, "python_cli"
                return False, "non_daemon_cli_subcommand"
            return False, "non_daytrader_module"
        if arg in _PYTHON_OPTS_WITH_ARG:
            idx += 2
            continue
        if arg in _PYTHON_BOOL_OPTS:
            idx += 1
            continue
        if arg.startswith(("-W", "-X")) and len(arg) > 2:
            idx += 1
            continue
        # `-c`, `-`, script path, or unknown flag before `-m` -> reject spoofed invocations!
        return False, "script_or_code_before_m"

    return False, "missing_module_flag"


def _command_references_repo(argv: List[str], repo_root: Path) -> bool:
    """Check whether explicit path arguments in argv point inside `repo_root`."""
    path_flags = {"--repo", "--archive", "--keys-file", "--policy"}
    for i, arg in enumerate(argv):
        if arg in path_flags and i + 1 < len(argv):
            if _is_path_within(Path(argv[i + 1]), repo_root):
                return True
        for flag in path_flags:
            prefix = f"{flag}="
            if arg.startswith(prefix):
                if _is_path_within(Path(arg[len(prefix):]), repo_root):
                    return True
    return False


def inspect_local_pid(
    pid: Optional[int],
    expected_started_ns: Optional[int] = None,
    repo_root: Optional[Path] = None,
    *,
    require_start_time: bool = False,
) -> Dict[str, Any]:
    """Verify whether `pid` is alive and belongs to this repo's local daytrader daemon."""
    valid_pid = _validate_local_pid(pid)
    if valid_pid is None:
        return {
            "alive": False,
            "verified_daytrader_process": False,
            "ppid": None,
            "command": "",
            "lstart": "",
            "rejection_reason": "invalid_pid",
        }

    started_ns_valid = True
    valid_started_ns: Optional[int] = None
    if expected_started_ns is not None:
        valid_started_ns, started_ns_valid = _validate_ts_ns(expected_started_ns)
        if not started_ns_valid or valid_started_ns is None:
            return {
                "alive": False,
                "verified_daytrader_process": False,
                "ppid": None,
                "command": "",
                "lstart": "",
                "rejection_reason": "invalid_started_ns",
            }
    elif require_start_time:
        return {
            "alive": False,
            "verified_daytrader_process": False,
            "ppid": None,
            "command": "",
            "lstart": "",
            "rejection_reason": "missing_started_ns",
        }

    try:
        os.kill(valid_pid, 0)
    except ProcessLookupError:
        return {"alive": False, "verified_daytrader_process": False, "ppid": None, "command": "", "lstart": ""}
    except PermissionError:
        return {
            "alive": True,
            "verified_daytrader_process": False,
            "ppid": None,
            "command": "",
            "lstart": "",
            "rejection_reason": "permission_denied",
        }
    except (OverflowError, ValueError, OSError):
        return {
            "alive": False,
            "verified_daytrader_process": False,
            "ppid": None,
            "command": "",
            "lstart": "",
            "rejection_reason": "kill_probe_error",
        }

    try:
        out = subprocess.check_output(
            ["ps", "-p", str(valid_pid), "-o", "ppid=,command="],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=2,
        ).strip()
        lstart = subprocess.check_output(
            ["ps", "-p", str(valid_pid), "-o", "lstart="],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=2,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return {
            "alive": True,
            "verified_daytrader_process": False,
            "ppid": None,
            "command": "",
            "lstart": "",
            "rejection_reason": "ps_failed",
        }

    if not out:
        return {"alive": False, "verified_daytrader_process": False, "ppid": None, "command": "", "lstart": ""}

    parts = out.split(None, 1)
    ppid = int(parts[0]) if parts and parts[0].isdigit() else None
    cmd = parts[1] if len(parts) > 1 else ""
    try:
        argv = shlex.split(cmd)
    except ValueError:
        argv = cmd.split()

    cmd_ok, cmd_kind = _matches_daytrader_command(argv, repo_root=repo_root)
    repo_ok = True
    if cmd_ok and repo_root is not None and cmd_kind != "native_feed":
        proc_cwd = _get_process_cwd(valid_pid)
        repo_ok = bool(
            (proc_cwd is not None and _is_path_within(proc_cwd, repo_root))
            or _command_references_repo(argv, repo_root)
        )

    start_time_ok = True
    if valid_started_ns is not None:
        if not lstart:
            start_time_ok = False
        else:
            try:
                proc_start_dt = datetime.strptime(" ".join(lstart.split()), "%a %b %d %H:%M:%S %Y")
                proc_start_epoch = proc_start_dt.timestamp()
                # Reject recycled PIDs started well outside the recorded supervisor launch time.
                start_time_ok = abs(proc_start_epoch - (valid_started_ns / 1e9)) <= 30.0
            except (ValueError, OverflowError, OSError):
                start_time_ok = False
    elif require_start_time:
        start_time_ok = False

    verified = bool(cmd_ok and repo_ok and start_time_ok)
    reason = None
    if not cmd_ok:
        reason = cmd_kind
    elif not repo_ok:
        reason = "process_outside_repo"
    elif not start_time_ok:
        reason = "start_time_mismatch"

    return {
        "alive": True,
        "verified_daytrader_process": verified,
        "ppid": ppid,
        "command": cmd[:240],
        "lstart": lstart,
        "rejection_reason": reason,
    }


def compute_nse_session_countdown(now_ist: Optional[datetime] = None) -> Dict[str, Any]:
    """Compute current NSE session phase and countdown to the next trading open (09:15 IST)."""
    now = (now_ist or datetime.now(IST)).astimezone(IST)
    today = now.date()
    today_iso = today.isoformat()
    is_holiday = today_iso in KNOWN_NSE_HOLIDAYS
    is_weekend = today.weekday() >= 5
    open_dt = datetime.combine(today, dtime(9, 15, 0), tzinfo=IST)
    close_dt = datetime.combine(today, dtime(15, 30, 0), tzinfo=IST)
    no_new_dt = datetime.combine(today, dtime(15, 10, 0), tzinfo=IST)
    flatten_dt = datetime.combine(today, dtime(15, 12, 0), tzinfo=IST)

    if is_holiday:
        phase = "NSE_HOLIDAY"
        phase_note = "NSE holiday (24 Nov 2026 per CMTR71775.pdf)" if today_iso == "2026-11-24" else "NSE holiday"
    elif is_weekend:
        phase = "WEEKEND"
        phase_note = "Weekend — NSE closed"
    elif now < open_dt:
        phase = "PRE_OPEN"
        phase_note = "Pre-market ahead of 09:15 IST open"
    elif now < no_new_dt:
        phase = "LIVE_SESSION"
        phase_note = "Active NSE cash/F&O trading window (entries allowed until 15:10 IST)"
    elif now < flatten_dt:
        phase = "NO_NEW_ENTRIES"
        phase_note = "15:10 IST cutoff active — hard flatten at 15:12 IST"
    elif now < close_dt:
        phase = "HARD_FLATTEN_WINDOW"
        phase_note = "15:12 IST hard flatten enforced ahead of 15:20 IST Zerodha MIS RMS"
    else:
        phase = "POST_CLOSE"
        phase_note = "After NSE 15:30 IST close"

    # Find next session open
    if not is_holiday and not is_weekend and now < open_dt:
        next_open = open_dt
    else:
        cand = today + timedelta(days=1)
        while cand.weekday() >= 5 or cand.isoformat() in KNOWN_NSE_HOLIDAYS:
            cand += timedelta(days=1)
        next_open = datetime.combine(cand, dtime(9, 15, 0), tzinfo=IST)

    sec_to_open = max(0, int((next_open - now).total_seconds()))
    hrs, rem = divmod(sec_to_open, 3600)
    mins, secs = divmod(rem, 60)
    return {
        "now_ist": now.isoformat(),
        "trade_date_ist": today_iso,
        "phase": phase,
        "phase_note": phase_note,
        "next_open_ist": next_open.isoformat(),
        "next_open_label": next_open.strftime("%d %b %Y %H:%M IST"),
        "seconds_to_next_open": sec_to_open,
        "countdown_human": f"{hrs:02d}h {mins:02d}m {secs:02d}s",
    }


_CANONICAL_REPO_ROOT = Path(__file__).resolve().parents[3]


def _discover_cloud_audit_dirs(repo_root: Path) -> List[Tuple[str, Path]]:
    """Return configured cloud audit directories (repo-local `audits/`, `GDRIVE_ARCHIVE_DIR/audits`,
    and standard macOS Google Drive mount when running against the canonical repository)."""
    dirs: List[Tuple[str, Path]] = [("cloud", repo_root / "audits")]
    seen: set[Path] = {(repo_root / "audits").resolve(strict=False)}

    env_gdrive = os.environ.get("GDRIVE_ARCHIVE_DIR")
    if env_gdrive is not None:
        cleaned = env_gdrive.strip()
        if cleaned:
            cand = Path(cleaned).expanduser() / "audits"
            resolved = cand.resolve(strict=False)
            if resolved not in seen:
                seen.add(resolved)
                dirs.append(("gdrive", cand))
        return dirs

    # Only auto-discover macOS Google Drive mount when viewing the canonical repo
    # (keeps temporary-directory unit tests cleanly isolated).
    if repo_root.resolve(strict=False) == _CANONICAL_REPO_ROOT.resolve(strict=False):
        cloud_storage = Path.home() / "Library" / "CloudStorage"
        if cloud_storage.is_dir():
            for drive_root in sorted(cloud_storage.glob("GoogleDrive-*")):
                cand = drive_root / "My Drive" / "ai-daytrader-archive" / "audits"
                resolved = cand.resolve(strict=False)
                if cand.is_dir() and resolved not in seen:
                    seen.add(resolved)
                    dirs.append(("gdrive", cand))
    return dirs


def _load_cloud_recorder_telemetry(
    repo_root: Path,
    degraded_sources: Dict[str, str],
) -> Dict[str, Any]:
    """Read locally synced cloud VM recorder status (NEVER probes or signals remote PIDs locally)."""
    candidates: List[Tuple[str, Path]] = [
        ("cloud_recorder_status", repo_root / "data" / "runtime" / "cloud-feed-daemon-status.json"),
    ]
    for label, adir in _discover_cloud_audit_dirs(repo_root):
        candidates.append((f"{label}_recorder_audit_status", adir / "cloud-feed-daemon-status.json"))
    chosen_path: Optional[Path] = None
    data: Optional[Dict[str, Any]] = None
    degraded_reasons: List[str] = []

    for label, cand in candidates:
        if cand.exists():
            chosen_path = cand
            parsed, err = _read_json_with_status(cand)
            if err is not None:
                degraded_sources[label] = err
                degraded_reasons.append(f"{label}:{err}")
                continue
            if parsed is not None:
                data = parsed
                break

    if data is None:
        return {
            "available": False,
            "degraded": bool(degraded_reasons),
            "degraded_reasons": degraded_reasons,
            "path": str(chosen_path) if chosen_path else None,
            "state": "degraded" if degraded_reasons else "not_found",
            "remote_pid": None,
            "heartbeat_age_sec": None,
            "heartbeat_ist": None,
            "heartbeat_fresh": False,
            "snapshots": 0,
            "stop_reason": None,
            "live_execution_enabled": False,
            "local_stop_eligible": False,
        }

    raw_pid = data.get("pid")
    remote_pid = _validate_local_pid(raw_pid) if raw_pid is not None else None
    if raw_pid is not None and remote_pid is None:
        degraded_reasons.append("invalid_remote_pid")

    hb_ns, hb_ok = _validate_ts_ns(data.get("heartbeat_ns"))
    if not hb_ok:
        degraded_reasons.append("invalid_heartbeat_ns")
    now_ns = time.time_ns()
    hb_age_sec: Optional[float] = None
    hb_ist: Optional[str] = None
    if hb_ns is not None:
        hb_ist = _format_ts_ns_ist(hb_ns)
        if hb_ist is not None:
            hb_age_sec = round(max(0.0, (now_ns - hb_ns) / 1e9), 1)
        else:
            degraded_reasons.append("invalid_heartbeat_ns")

    snapshots, snap_ok = _safe_int(data.get("snapshots"), 0, min_val=0)
    if not snap_ok:
        degraded_reasons.append("invalid_snapshots")

    raw_state = data.get("state")
    state = raw_state if isinstance(raw_state, str) and raw_state.strip() else "unknown"
    if raw_state is not None and not isinstance(raw_state, str):
        degraded_reasons.append("invalid_state")

    stop_reason = data.get("stop_reason")
    if stop_reason is not None and not isinstance(stop_reason, str):
        stop_reason = str(stop_reason)

    if degraded_reasons:
        degraded_sources["cloud_recorder_fields"] = ",".join(degraded_reasons)

    heartbeat_fresh = bool(state != "stopped" and hb_age_sec is not None and hb_age_sec <= 90.0)
    return {
        "available": True,
        "degraded": bool(degraded_reasons),
        "degraded_reasons": degraded_reasons,
        "path": str(chosen_path) if chosen_path else None,
        "state": state,
        "remote_pid": remote_pid,
        "heartbeat_age_sec": hb_age_sec,
        "heartbeat_ist": hb_ist,
        "heartbeat_fresh": heartbeat_fresh,
        "snapshots": snapshots,
        "stop_reason": stop_reason,
        "live_execution_enabled": bool(data.get("live_execution_enabled", False)),
        "local_stop_eligible": False,
    }


def _discover_archive_dates(archive_root: Path) -> List[str]:
    if not archive_root.exists() or not archive_root.is_dir():
        return []
    dates: List[str] = []
    try:
        for entry in archive_root.iterdir():
            if entry.is_dir() and entry.name.startswith("date="):
                dstr = entry.name[len("date="):]
                if _DATE_RE.match(dstr):
                    dates.append(dstr)
    except OSError:
        return []
    return sorted(dates, reverse=True)


def _load_recorder_telemetry(
    repo_root: Path,
    degraded_sources: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    degraded = degraded_sources if degraded_sources is not None else {}
    runtime = repo_root / "data" / "runtime"
    status_raw, status_err = _read_json_with_status(runtime / "feed-daemon-status.json")
    launch_raw, launch_err = _read_json_with_status(runtime / "feed-daemon-launch.json")
    local_degraded_reasons: List[str] = []
    if status_err is not None:
        degraded["recorder_status"] = status_err
        local_degraded_reasons.append(f"status:{status_err}")
    if launch_err is not None:
        degraded["recorder_launch"] = launch_err
        local_degraded_reasons.append(f"launch:{launch_err}")

    status = status_raw or {}
    launch = launch_raw or {}

    raw_pid = status.get("pid")
    valid_pid = _validate_local_pid(raw_pid) if raw_pid is not None else None
    if raw_pid is not None and valid_pid is None:
        local_degraded_reasons.append("invalid_pid")

    raw_started_ns = status.get("started_ns")
    valid_started_ns, started_ok = _validate_ts_ns(raw_started_ns)
    if not started_ok:
        local_degraded_reasons.append("invalid_started_ns")
    elif valid_pid is not None and valid_started_ns is None:
        local_degraded_reasons.append("missing_started_ns")

    if valid_pid is not None and started_ok and valid_started_ns is not None:
        proc = inspect_local_pid(
            valid_pid,
            expected_started_ns=valid_started_ns,
            repo_root=repo_root,
            require_start_time=True,
        )
    else:
        proc = {"alive": False, "verified_daytrader_process": False, "ppid": None, "command": "", "lstart": ""}

    raw_caff_pid = launch.get("caffeinate_pid") if valid_pid is not None and launch.get("pid") == valid_pid else None
    caff_pid = _validate_local_pid(raw_caff_pid) if raw_caff_pid is not None else None
    if raw_caff_pid is not None and caff_pid is None:
        local_degraded_reasons.append("invalid_caffeinate_pid")
    caff_alive = False
    if caff_pid is not None:
        try:
            os.kill(caff_pid, 0)
            caff_alive = True
        except (OSError, OverflowError, ValueError):
            caff_alive = False

    hb_ns, hb_ok = _validate_ts_ns(status.get("heartbeat_ns"))
    if not hb_ok:
        local_degraded_reasons.append("invalid_heartbeat_ns")
    now_ns = time.time_ns()
    hb_age_sec: Optional[float] = None
    hb_ist: Optional[str] = None
    if hb_ns is not None:
        hb_ist = _format_ts_ns_ist(hb_ns)
        if hb_ist is not None:
            hb_age_sec = round(max(0.0, (now_ns - hb_ns) / 1e9), 1)
        else:
            local_degraded_reasons.append("invalid_heartbeat_ns")

    default_archive_root = (repo_root / "data" / "archive").resolve(strict=False)
    allowed_archive_roots = [
        default_archive_root,
        (repo_root / "data" / "feed-smoke").resolve(strict=False),
    ]
    raw_archive_root = status.get("archive_root")
    archive_root = default_archive_root
    if isinstance(raw_archive_root, str) and raw_archive_root.strip():
        cand = Path(raw_archive_root.strip())
        if not cand.is_absolute():
            cand = repo_root / cand
        resolved_cand = cand.resolve(strict=False)
        if any(_is_path_within(resolved_cand, allowed) for allowed in allowed_archive_roots):
            archive_root = resolved_cand
        else:
            local_degraded_reasons.append("archive_root_outside_allowed_roots")
    elif raw_archive_root is not None:
        local_degraded_reasons.append("invalid_archive_root")
    if not archive_root.exists():
        archive_root = default_archive_root

    archive_mb = round(_dir_size_bytes(archive_root) / (1024 * 1024), 2)
    disk_target = archive_root if archive_root.exists() else repo_root
    try:
        usage = shutil.disk_usage(disk_target)
        free_gb = round(usage.free / (1024 ** 3), 2)
    except OSError:
        free_gb = 0.0
        local_degraded_reasons.append("disk_usage_failed")

    snapshots, snap_ok = _safe_int(status.get("snapshots"), 0, min_val=0)
    if not snap_ok:
        local_degraded_reasons.append("invalid_snapshots")
    duration_sec, dur_ok = _safe_int(status.get("duration_sec"), 0, min_val=0)
    if not dur_ok:
        local_degraded_reasons.append("invalid_duration_sec")
    max_capture_mb, cap_ok = _safe_float(status.get("max_capture_mb"), 0.0, min_val=0.0)
    if not cap_ok:
        local_degraded_reasons.append("invalid_max_capture_mb")
    min_free_mb, free_ok = _safe_float(status.get("min_free_mb"), 1024.0, min_val=0.0)
    if not free_ok:
        local_degraded_reasons.append("invalid_min_free_mb")

    raw_state = status.get("state")
    if raw_state is None:
        state = "degraded" if status_err is not None else "not_found"
    elif isinstance(raw_state, str) and raw_state.strip():
        state = raw_state.strip()
    else:
        state = "degraded"
        local_degraded_reasons.append("invalid_state")

    _active_states = frozenset(
        {
            "starting",
            "waiting_for_session",
            "waiting_for_market_status",
            "collecting",
            "collecting_rest_degraded",
            "retrying_rest",
            "restarting_native_feed",
        }
    )
    running = bool(
        proc["alive"]
        and proc["verified_daytrader_process"]
        and state.lower() in _active_states
    )
    heartbeat_fresh = bool(running and hb_age_sec is not None and hb_age_sec <= 90.0)

    if local_degraded_reasons and "recorder_status" not in degraded:
        degraded["recorder_fields"] = ",".join(local_degraded_reasons)

    cloud = _load_cloud_recorder_telemetry(repo_root, degraded)
    active_source = "local" if running else ("cloud" if cloud["available"] and not cloud["degraded"] else "none")
    log_path = launch.get("log_path") if valid_pid is not None and launch.get("pid") == valid_pid else None
    if log_path is not None and not isinstance(log_path, str):
        log_path = None

    effective_state = (
        state
        if running or state == "stopped"
        else ("degraded" if status_err is not None else ("stale_exited" if status else "not_found"))
    )

    return {
        "running": running,
        "heartbeat_fresh": heartbeat_fresh,
        "state": effective_state,
        "raw_state": state,
        "pid": valid_pid,
        "ppid": proc["ppid"],
        "verified_process": proc["verified_daytrader_process"],
        "detached": bool(status.get("detached", False)),
        "caffeinate_pid": caff_pid,
        "caffeinate_alive": caff_alive,
        "heartbeat_age_sec": hb_age_sec,
        "heartbeat_ist": hb_ist,
        "snapshots": snapshots,
        "duration_sec": duration_sec,
        "max_capture_mb": max_capture_mb,
        "min_free_mb": min_free_mb,
        "archive_disk_mb": archive_mb,
        "free_disk_gb": free_gb,
        "live_execution_enabled": bool(status.get("live_execution_enabled", False)),
        "stop_reason": status.get("stop_reason") if isinstance(status.get("stop_reason"), str) else None,
        "log_path": log_path,
        "degraded": bool(local_degraded_reasons),
        "degraded_reasons": local_degraded_reasons,
        "active_source": active_source,
        "archive_dates": _discover_archive_dates(archive_root),
        "cloud": cloud,
    }


def _read_first_valid_json(
    candidates: List[Tuple[str, Path]],
    degraded_sources: Dict[str, str],
) -> Dict[str, Any]:
    for label, path in candidates:
        data, err = _read_json_with_status(path)
        if err is not None:
            degraded_sources[label] = err
            continue
        if data is not None:
            return data
    return {}


def _load_calibration_gates(
    repo_root: Path,
    degraded_sources: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    degraded = degraded_sources if degraded_sources is not None else {}
    cloud_dirs = _discover_cloud_audit_dirs(repo_root)
    fno_candidates: List[Tuple[str, Path]] = [
        ("index_fno_calibration_audit", repo_root / "data" / "research" / "index-fno-calibration-audit.json"),
    ]
    eq_candidates: List[Tuple[str, Path]] = [
        ("friction_audit", repo_root / "data" / "research" / "friction-audit.json"),
    ]
    for label, adir in cloud_dirs:
        fno_candidates.append((f"{label}_index_fno_calibration_audit", adir / "index-fno-calibration-audit.json"))
        eq_candidates.append((f"{label}_friction_audit", adir / "friction-audit.json"))
    fno = _read_first_valid_json(fno_candidates, degraded)
    eq = _read_first_valid_json(eq_candidates, degraded)
    fno_gate = _safe_dict(fno.get("gate"))
    fno_cov = _safe_dict(fno.get("coverage"))
    eq_req = _safe_dict(eq.get("requirements"))

    obs_sess, obs_ok = _safe_int(fno_gate.get("observed_qualifying_sessions"), 0, min_val=0)
    req_sess, req_ok = _safe_int(fno_gate.get("min_qualifying_sessions"), 5, min_val=1)
    tot_snaps, snaps_ok = _safe_int(fno_cov.get("total_chain_snapshots"), 0, min_val=0)
    val_ticks, ticks_ok = _safe_int(fno_cov.get("valid_option_ticks"), 0, min_val=0)
    if not (obs_ok and req_ok and snaps_ok and ticks_ok):
        degraded["index_fno_calibration_fields"] = "malformed_numeric_fields"

    ready_inst, ready_ok = _safe_int(eq.get("ready_instruments"), 0, min_val=0)
    req_inst, ri_ok = _safe_int(eq_req.get("min_instruments"), 5, min_val=1)
    req_sess_inst, rs_ok = _safe_int(eq_req.get("min_sessions"), 5, min_val=1)
    if not (ready_ok and ri_ok and rs_ok):
        degraded["friction_audit_fields"] = "malformed_numeric_fields"

    ref_condor = _safe_dict(fno.get("reference_1lot_defined_risk_condor"))
    spread_buckets: List[Dict[str, Any]] = []
    for raw_b in _safe_list(fno.get("spread_by_moneyness")):
        if not isinstance(raw_b, dict):
            continue
        bucket_name = _safe_str(raw_b.get("bucket"))
        if not bucket_name:
            continue
        med_sp, _ = _safe_optional_float(raw_b.get("median_spread_inr"), min_val=0.0)
        p90_sp, _ = _safe_optional_float(raw_b.get("p90_spread_inr"), min_val=0.0)
        med_bps, _ = _safe_optional_float(raw_b.get("median_half_spread_bps"), min_val=0.0)
        bid_qty, _ = _safe_optional_float(raw_b.get("median_bid_qty"), min_val=0.0)
        ask_qty, _ = _safe_optional_float(raw_b.get("median_ask_qty"), min_val=0.0)
        quotes, _ = _safe_int(raw_b.get("quotes"), 0, min_val=0)
        spread_buckets.append(
            {
                "bucket": bucket_name,
                "median_spread_inr": round(med_sp, 4) if med_sp is not None else None,
                "p90_spread_inr": round(p90_sp, 4) if p90_sp is not None else None,
                "median_half_spread_bps": round(med_bps, 2) if med_bps is not None else None,
                "median_bid_qty": round(bid_qty, 1) if bid_qty is not None else None,
                "median_ask_qty": round(ask_qty, 1) if ask_qty is not None else None,
                "quotes": quotes,
            }
        )

    eq_instruments = _safe_list(eq.get("instruments"))
    instruments_summary: List[Dict[str, Any]] = []
    for raw_inst in eq_instruments:
        if not isinstance(raw_inst, dict):
            continue
        inst_id = _safe_str(raw_inst.get("instrument_id"))
        if not inst_id:
            continue
        is_ready = bool(raw_inst.get("measurement_ready", False))
        q_sess, _ = _safe_int(raw_inst.get("qualifying_sessions"), 0, min_val=0)
        qs = _safe_dict(raw_inst.get("quoted_spread"))
        p50_bps, _ = _safe_optional_float(
            qs.get("p50_half_spread_bps") if "p50_half_spread_bps" in qs else raw_inst.get("median_half_spread_bps"),
            min_val=0.0,
        )
        p90_bps, _ = _safe_optional_float(
            qs.get("p90_half_spread_bps") if "p90_half_spread_bps" in qs else raw_inst.get("p90_half_spread_bps"),
            min_val=0.0,
        )
        instruments_summary.append(
            {
                "instrument_id": inst_id,
                "symbol": inst_id.split(":")[-1] if ":" in inst_id else inst_id,
                "measurement_ready": is_ready,
                "qualifying_sessions": q_sess,
                "median_half_spread_bps": round(p50_bps, 2) if p50_bps is not None else None,
                "p90_half_spread_bps": round(p90_bps, 2) if p90_bps is not None else None,
            }
        )
    ready_summary = [row for row in instruments_summary if row["measurement_ready"]]
    chosen_summary = ready_summary if ready_summary else instruments_summary
    chosen_summary.sort(
        key=lambda r: (
            r["median_half_spread_bps"] is None,
            r["median_half_spread_bps"] if r["median_half_spread_bps"] is not None else 0.0,
            r["symbol"],
        )
    )

    execution_realism = _load_execution_realism_telemetry(repo_root, degraded)

    return {
        "index_fno": {
            "qualified": bool(fno.get("qualified_for_calibration", False)),
            "observed_sessions": obs_sess,
            "required_sessions": req_sess,
            "total_chain_snapshots": tot_snaps,
            "valid_option_ticks": val_ticks,
            "sessions_with_snapshots": _safe_dict(fno_cov.get("sessions_with_snapshots")),
            "spread_by_moneyness": spread_buckets,
            "reference_condor": ref_condor,
            "reference_1lot_defined_risk_condor": ref_condor,
            "qualification": (
                fno.get("qualification")
                if isinstance(fno.get("qualification"), str)
                else "Awaiting calibration audit"
            ),
        },
        "equity_mis": {
            "qualified": bool(eq.get("measurement_ready", False)),
            "ready_instruments": ready_inst,
            "required_instruments": req_inst,
            "required_sessions_per_instrument": req_sess_inst,
            "asof": eq.get("asof") if isinstance(eq.get("asof"), str) else None,
            "instruments": eq_instruments,
            "instruments_summary": chosen_summary,
        },
        "execution_realism": execution_realism,
    }


def _load_execution_realism_telemetry(
    repo_root: Path,
    degraded_sources: Dict[str, str],
) -> Dict[str, Any]:
    """Load optional Track A L2 execution realism & WS/REST clock-skew audit (missing is NOT degraded)."""
    path = repo_root / "data" / "research" / "track-a-execution-realism-v1" / "results.json"
    raw, err = _read_json_with_status(path)
    if err is not None:
        degraded_sources["track_a_execution_realism"] = err
        return {"available": False, "degraded": True}
    if raw is None:
        return {"available": False}

    ws_audit = _safe_dict(raw.get("ws_vs_rest_timestamp_audit"))
    l2 = _safe_dict(raw.get("l2_execution_realism"))

    # 1. WS clock skew p50 (ms) across recorded sessions
    skew_p50s: List[float] = []
    for day_row in _safe_list(ws_audit.get("per_day")):
        if not isinstance(day_row, dict):
            continue
        skew_obj = _safe_dict(day_row.get("raw_skew_recv_minus_ws_ms"))
        val, ok = _safe_optional_float(skew_obj.get("p50"))
        if ok and val is not None:
            skew_p50s.append(val)
    ws_clock_skew_p50_ms = round(statistics.median(skew_p50s), 2) if skew_p50s else None

    # 2. Opening quote sync (09:15 IST) p50 range across sessions
    open_sync_by_day: Dict[str, float] = {}
    all_sync_vals: List[float] = []
    normal_sync_vals: List[float] = []
    for dt_key, sync_obj in sorted(_safe_dict(l2.get("opening_quote_sync")).items()):
        if not isinstance(sync_obj, dict):
            continue
        p50_sec, ok = _safe_optional_float(sync_obj.get("first_exec_p50_sec"), min_val=0.0)
        if ok and p50_sec is not None:
            rounded = round(p50_sec, 3)
            open_sync_by_day[str(dt_key)] = rounded
            all_sync_vals.append(rounded)
            if rounded <= 60.0:
                normal_sync_vals.append(rounded)
    chosen_sync = normal_sync_vals if normal_sync_vals else all_sync_vals
    open_sync_sec_range = [round(min(chosen_sync), 3), round(max(chosen_sync), 3)] if chosen_sync else None
    open_sync_all_days_sec_range = (
        [round(min(all_sync_vals), 3), round(max(all_sync_vals), 3)] if all_sync_vals else None
    )

    # 3. 5-level depth sweep 1-lot extra cost beyond L1 (₹)
    l5 = _safe_dict(l2.get("l5_depth_sweep"))
    l5_1lot_vals: List[float] = []
    l5_5lot_vals: List[float] = []
    l5_insufficient_cnt = 0
    for win_name in ("entry_1458_1508", "open_0915_0916"):
        win = _safe_dict(l5.get(win_name))
        for side_key in ("buy_1lot", "sell_1lot"):
            s_obj = _safe_dict(win.get(side_key))
            extra_p90, ok90 = _safe_optional_float(s_obj.get("extra_beyond_l1_p90_inr"), min_val=0.0)
            extra_p50, ok50 = _safe_optional_float(s_obj.get("extra_beyond_l1_p50_inr"), min_val=0.0)
            if ok90 and extra_p90 is not None:
                l5_1lot_vals.append(extra_p90)
            elif ok50 and extra_p50 is not None:
                l5_1lot_vals.append(extra_p50)
            ins, _ = _safe_int(s_obj.get("insufficient_l5_cnt"), 0, min_val=0)
            l5_insufficient_cnt += ins
        for side_key in ("buy_5lot", "sell_5lot"):
            s_obj = _safe_dict(win.get(side_key))
            extra_p90, ok90 = _safe_optional_float(s_obj.get("extra_beyond_l1_p90_inr"), min_val=0.0)
            if ok90 and extra_p90 is not None:
                l5_5lot_vals.append(extra_p90)
    l5_1lot_extra_inr = round(max(l5_1lot_vals), 4) if l5_1lot_vals else None
    l5_5lot_extra_p90_inr = round(max(l5_5lot_vals), 4) if l5_5lot_vals else None

    # 4. Smart pricing step-0 fill rate (%)
    smart_1dte_step0: Optional[float] = None
    for k, v in sorted(l2.items()):
        if isinstance(k, str) and k.startswith("smart_pricing_1500_1dte") and isinstance(v, dict):
            pct, ok = _safe_optional_float(v.get("step0_fill_pct"), min_val=0.0, max_val=100.0)
            if ok and pct is not None:
                smart_1dte_step0 = round(pct, 2)
    smart_all = _safe_dict(l2.get("smart_pricing_1500_all_5d"))
    smart_all_step0, _ = _safe_optional_float(smart_all.get("step0_fill_pct"), min_val=0.0, max_val=100.0)
    if smart_1dte_step0 is None and smart_all_step0 is not None:
        smart_1dte_step0 = round(smart_all_step0, 2)

    return {
        "available": True,
        "asof": _safe_str(raw.get("asof")),
        "verdict": _safe_str(ws_audit.get("verdict")),
        "qualifying_dates": [
            str(d) for d in _safe_list(raw.get("qualifying_dates")) if isinstance(d, str) and _DATE_RE.match(d)
        ],
        "ws_clock_skew_p50_ms": ws_clock_skew_p50_ms,
        "open_sync_sec_range": open_sync_sec_range,
        "open_sync_all_days_sec_range": open_sync_all_days_sec_range,
        "open_sync_p50_by_day": open_sync_by_day,
        "l5_1lot_extra_inr": l5_1lot_extra_inr,
        "l5_5lot_extra_p90_inr": l5_5lot_extra_p90_inr,
        "l5_insufficient_cnt": l5_insufficient_cnt,
        "smart_pricing_1dte_step0_pct": smart_1dte_step0,
        "smart_pricing_all_5d_step0_pct": round(smart_all_step0, 2) if smart_all_step0 is not None else None,
    }


def _sanitize_equity_curve(points: Any) -> List[Dict[str, Any]]:
    """Validate equity-curve points at ingestion (strict YYYY-MM-DD dates & finite equity)."""
    out: List[Dict[str, Any]] = []
    if not isinstance(points, list):
        return out
    for row in points:
        if not isinstance(row, dict):
            continue
        raw_date = str(row.get("date") or "").strip()
        if not _DATE_RE.match(raw_date):
            continue
        eq, ok = _safe_float(row.get("equity"))
        if not ok:
            continue
        out.append({"date": raw_date, "equity": eq})
    return out


def _load_merged_post_session_audits(
    repo_root: Path,
    degraded_sources: Dict[str, str],
) -> List[Dict[str, Any]]:
    """Merge local (`data/research/post-session-audits`), synced cloud (`audits`), and configured Drive audits cleanly."""
    audit_dirs: List[Tuple[str, Path]] = [
        ("local", repo_root / "data" / "research" / "post-session-audits"),
        *_discover_cloud_audit_dirs(repo_root),
    ]
    by_date: Dict[str, Dict[str, Any]] = {}
    replay_keys = (
        "durable_paper_replay",
        "durable_paper_replay_v2_0dte",
        "durable_paper_replay_v3_smart",
        "durable_paper_replay_v4_kotak_smart",
        "durable_paper_replay_v5_1dte_overnight",
    )

    for source_label, adir in audit_dirs:
        if not adir.exists() or not adir.is_dir():
            continue
        for p in sorted(adir.glob("audit-*.json"), reverse=True):
            row, err = _read_json_with_status(p)
            if err is not None:
                degraded_sources[f"audit:{source_label}:{p.name}"] = err
                continue
            if row is None:
                continue
            raw_td = row.get("trade_date")
            if isinstance(raw_td, str) and _DATE_RE.match(raw_td.strip()):
                trade_date = raw_td.strip()
            else:
                stem_date = p.stem[len("audit-"):] if p.stem.startswith("audit-") else ""
                if _DATE_RE.match(stem_date):
                    trade_date = stem_date
                else:
                    degraded_sources[f"audit:{source_label}:{p.name}"] = "invalid_trade_date"
                    continue

            normalized = dict(row)
            normalized["trade_date"] = trade_date
            if trade_date not in by_date:
                normalized.setdefault("source", source_label)
                by_date[trade_date] = normalized
            else:
                existing = by_date[trade_date]

                def _prov_str(doc: Dict[str, Any], key: str) -> Optional[str]:
                    v = doc.get(key)
                    return v.strip() if isinstance(v, str) and v.strip() else None

                ex_pol, nm_pol = _prov_str(existing, "policy_sha256"), _prov_str(normalized, "policy_sha256")
                ex_eng, nm_eng = _prov_str(existing, "engine_sha256"), _prov_str(normalized, "engine_sha256")
                ex_gen, nm_gen = _prov_str(existing, "generation_id"), _prov_str(normalized, "generation_id")
                ex_fee, nm_fee = _prov_str(existing, "fee_profile"), _prov_str(normalized, "fee_profile")
                has_core_prov = (
                    ex_pol is not None
                    and ex_pol == nm_pol
                    and ex_eng is not None
                    and ex_eng == nm_eng
                )
                same_fee = ex_fee == nm_fee and (ex_fee is not None or (ex_gen is None and nm_gen is None))
                same_gen = (ex_gen is not None and ex_gen == nm_gen) or (
                    ex_gen is None and nm_gen is None
                )
                if has_core_prov and same_fee and same_gen:
                    merged_any = False
                    for rk in replay_keys:
                        if rk not in existing and isinstance(normalized.get(rk), dict):
                            existing[rk] = normalized[rk]
                            merged_any = True
                    if merged_any and existing.get("source") != source_label:
                        existing["source"] = "merged"

    return [by_date[d] for d in sorted(by_date.keys(), reverse=True)]


def _extract_v5_oos_split(
    raw_obj: Any,
    *,
    key: str,
    label: str,
    degraded: Dict[str, str],
) -> Optional[Dict[str, Any]]:
    if not isinstance(raw_obj, dict):
        return None
    trades, ok_t = _safe_int(raw_obj.get("trades"), 0, min_val=0)
    win_rate, ok_wr = _safe_float(raw_obj.get("win_rate_pct"), 0.0)
    raw_gross, ok_rg = _safe_float(raw_obj.get("raw_gross_inr"), 0.0)
    gross, ok_g = _safe_float(raw_obj.get("gross_pnl_inr"), 0.0)
    slip, ok_s = _safe_float(raw_obj.get("slippage_in_gross_inr"), 0.0)
    fees, ok_f = _safe_float(raw_obj.get("fees_2026_inr"), 0.0)
    net, ok_n = _safe_float(raw_obj.get("net_pnl_inr"), 0.0)
    max_dd, ok_dd = _safe_float(raw_obj.get("max_dd_inr"), 0.0, min_val=0.0)
    pf, ok_pf = _safe_float(raw_obj.get("profit_factor"), 0.0, min_val=0.0)
    calmar, ok_cal = _safe_optional_float(raw_obj.get("calmar_4yr_ratio"))
    worst, ok_w = _safe_optional_float(raw_obj.get("worst_trade_inr"))
    best, ok_b = _safe_optional_float(raw_obj.get("best_trade_inr"))
    prob_pos, ok_pp = _safe_optional_float(raw_obj.get("boot_prob_pos"), min_val=0.0, max_val=1.0)
    if not all((ok_t, ok_wr, ok_rg, ok_g, ok_s, ok_f, ok_n, ok_dd, ok_pf, ok_cal, ok_w, ok_b, ok_pp)):
        degraded["fno_oos_finalists_v1_fields"] = "malformed_numeric_fields"

    exit_reasons: Dict[str, int] = {}
    for ek, ev in _safe_dict(raw_obj.get("exit_reasons")).items():
        cnt, cnt_ok = _safe_int(ev, 0, min_val=0)
        if cnt_ok:
            exit_reasons[str(ek)[:80]] = cnt

    return {
        "key": key,
        "label": label,
        "trades": trades,
        "win_rate_pct": round(win_rate, 2),
        "raw_gross_inr": round(raw_gross, 2),
        "gross_pnl_inr": round(gross, 2),
        "slippage_in_gross_inr": round(slip, 2),
        "fees_2026_inr": round(fees, 2),
        "net_pnl_inr": round(net, 2),
        "max_dd_inr": round(max_dd, 2),
        "profit_factor": round(pf, 3),
        "calmar_4yr_ratio": round(calmar, 2) if calmar is not None else None,
        "worst_trade_inr": round(worst, 2) if worst is not None else None,
        "best_trade_inr": round(best, 2) if best is not None else None,
        "boot_prob_pos": round(prob_pos, 4) if prob_pos is not None else None,
        "exit_reasons": exit_reasons,
    }


def _load_v5_1dte_overnight_panel(
    res_root: Path,
    audits: List[Dict[str, Any]],
    degraded: Dict[str, str],
    *,
    initial_capital_inr: float = 100000.0,
) -> Dict[str, Any]:
    """Load primary `v5-1dte-overnight` 6-year OOS summary + live weekly paper soak aggregation."""
    oos_raw, oos_err = _read_json_with_status(res_root / "fno-oos-finalists-v1" / "results.json")
    if oos_err is not None:
        degraded["fno_oos_finalists_v1"] = oos_err

    oos_by_period: Dict[str, Dict[str, Any]] = {}
    oos_rows: List[Dict[str, Any]] = []
    champion_full: Dict[str, Dict[str, Any]] = {}
    margin_check: Dict[str, Any] = {}
    oos_available = False

    if oos_raw:
        wing_variants = _safe_dict(oos_raw.get("wing_variants"))
        champ_wing = _safe_dict(wing_variants.get("champ_1p0_250w_sl2"))
        period_specs = (
            ("2021_2x", "2021 OOS (2× Slip, Kotak ₹0)"),
            ("2022_2024_2x", "2022–2024 Train (2× Slip, Kotak ₹0)"),
            ("2025_2x", "2025 Val (2× Slip, Kotak ₹0)"),
            ("2026_2x", "2026 OOS (2× Slip, Kotak ₹0)"),
        )
        for pkey, plabel in period_specs:
            extracted = _extract_v5_oos_split(champ_wing.get(pkey), key=pkey, label=plabel, degraded=degraded)
            if extracted is not None:
                oos_by_period[pkey] = extracted
                oos_rows.append(extracted)

        for full_key, full_label in (
            ("full_22_26_1x", "2022–2026 Wing250 (1× Slip, Kotak ₹0)"),
            ("full_22_26_2x", "2022–2026 Wing250 (2× Slip, Kotak ₹0)"),
            ("full_22_26_3x", "2022–2026 Wing250 (3× Slip, Kotak ₹0)"),
            ("full_22_26_zer2x", "2022–2026 Wing250 (2× Slip, Zerodha ₹20)"),
        ):
            extracted = _extract_v5_oos_split(champ_wing.get(full_key), key=full_key, label=full_label, degraded=degraded)
            if extracted is not None:
                oos_by_period[full_key] = extracted

        champ_raw = _safe_dict(oos_raw.get("champion_full_2022_2026"))
        for ckey, clabel in (
            ("kotak_1x", "2022–2026 Full (Kotak 1×)"),
            ("kotak_2x", "2022–2026 Full (Kotak 2×)"),
            ("kotak_3x", "2022–2026 Full (Kotak 3×)"),
            ("zerodha_2x", "2022–2026 Full (Zerodha 2×)"),
        ):
            extracted = _extract_v5_oos_split(champ_raw.get(ckey), key=ckey, label=clabel, degraded=degraded)
            if extracted is not None:
                champion_full[ckey] = extracted

        mc_raw = _safe_dict(oos_raw.get("margin_check"))
        if mc_raw:
            marg, ok_m = _safe_optional_float(mc_raw.get("rust_hedged_ic_margin_inr"), min_val=0.0)
            w250, ok_250 = _safe_optional_float(mc_raw.get("wing_250_max_loss_gross_inr"), min_val=0.0)
            w300, ok_300 = _safe_optional_float(mc_raw.get("wing_300_max_loss_gross_inr"), min_val=0.0)
            if not (ok_m and ok_250 and ok_300):
                degraded["fno_oos_finalists_v1_fields"] = "malformed_numeric_fields"
            margin_check = {
                "rust_hedged_ic_margin_inr": round(marg, 2) if marg is not None else None,
                "fits_book": bool(mc_raw.get("fits_book", False)),
                "wing_250_max_loss_gross_inr": round(w250, 2) if w250 is not None else None,
                "wing_300_max_loss_gross_inr": round(w300, 2) if w300 is not None else None,
            }

        oos_available = bool(oos_by_period or champion_full)

    # Aggregate live weekly `v5-1dte-overnight` paper soak telemetry from merged post_session_audits
    soak_raw_rows: List[Tuple[str, str, str, Dict[str, Any]]] = []
    for audit_row in audits:
        if not isinstance(audit_row, dict):
            continue
        v5_replay = audit_row.get("durable_paper_replay_v5_1dte_overnight")
        if v5_replay is None:
            continue
        td = _safe_str(audit_row.get("trade_date"), "") or ""
        if not isinstance(v5_replay, dict):
            degraded[f"v5_paper_soak:{td or 'unknown'}"] = "non_object_replay"
            continue
        raw_exit = _safe_str(v5_replay.get("exit_date"), "") or ""
        raw_entry = _safe_str(v5_replay.get("entry_date"), "") or ""
        exit_date = raw_exit if _DATE_RE.match(raw_exit) else td
        entry_date = raw_entry if _DATE_RE.match(raw_entry) else td
        session_id = _safe_str(v5_replay.get("session_id"), "") or ""
        soak_raw_rows.append((exit_date, entry_date, session_id, v5_replay))

    soak_raw_rows.sort(key=lambda item: (item[0], item[1], item[2]))

    initial_capital = float(initial_capital_inr) if initial_capital_inr > 0.0 else 100000.0
    running_net = 0.0
    peak_equity = initial_capital
    max_dd = 0.0
    cycles_total = 0
    traded_cycles = 0
    winning_cycles = 0
    total_fills = 0
    clean_count = 0
    flat_count = 0
    cum_gross = 0.0
    cum_slip = 0.0
    cum_fees = 0.0
    cum_net = 0.0
    equity_curve: List[Dict[str, Any]] = []
    cycles_summary: List[Dict[str, Any]] = []

    for exit_date, entry_date, session_id, r in soak_raw_rows:
        fills, ok_fills = _safe_int(r.get("fills_total"), 0, min_val=0)
        gross, ok_gross = _safe_float(r.get("gross_pnl_inr"), 0.0)
        slip, ok_slip = _safe_float(r.get("slippage_drag_already_in_gross_inr"), 0.0, min_val=0.0)
        fees, ok_fees = _safe_float(r.get("fees_2026_inr"), 0.0, min_val=0.0)
        net, ok_net = _safe_float(r.get("net_pnl_inr"), 0.0)
        if not all((ok_fills, ok_gross, ok_slip, ok_fees, ok_net)):
            degraded[f"v5_paper_soak:{exit_date or 'unknown'}"] = "malformed_numeric_fields"
            continue

        cycles_total += 1
        total_fills += fills
        cum_gross += gross
        cum_slip += slip
        cum_fees += fees
        cum_net += net
        running_net += net
        equity = round(initial_capital + running_net, 2)
        peak_equity = max(peak_equity, equity)
        max_dd = max(max_dd, peak_equity - equity)

        if fills > 0:
            traded_cycles += 1
            if net > 0.0:
                winning_cycles += 1
        is_clean = r.get("reconcile_clean") is True
        is_flat = r.get("flat") is True
        if is_clean:
            clean_count += 1
        if is_flat:
            flat_count += 1

        if _DATE_RE.match(exit_date):
            equity_curve.append(
                {
                    "date": exit_date,
                    "equity": equity,
                    "net_pnl_inr": round(net, 2),
                }
            )
        cycles_summary.append(
            {
                "entry_date": entry_date,
                "exit_date": exit_date,
                "session_id": session_id or None,
                "product_type": _safe_str(r.get("product_type"), "NRML"),
                "fills_total": fills,
                "gross_pnl_inr": round(gross, 2),
                "slippage_drag_already_in_gross_inr": round(slip, 2),
                "fees_2026_inr": round(fees, 2),
                "net_pnl_inr": round(net, 2),
                "reconcile_clean": is_clean,
                "flat": is_flat,
                "overnight_carry_verified": bool(r.get("overnight_carry_verified", False)),
                "last_exit_reason": _safe_str(r.get("last_exit_reason")),
                "last_skip_reason": _safe_str(r.get("last_skip_reason")),
            }
        )

    win_rate_pct = round(100.0 * winning_cycles / traded_cycles, 2) if traded_cycles > 0 else 0.0

    return {
        "available": bool(oos_available or cycles_total > 0),
        "oos_available": oos_available,
        "strategy_id": "v2-0dte",
        "wing_variant_id": "champ_1p0_250w_sl2",
        "status_badge": "PAPER SOAK — NOT LIVE PROMOTED",
        "qualified_for_live": False,
        "oos_by_period": oos_by_period,
        "oos_rows": oos_rows,
        "champion_full_2022_2026": champion_full,
        "margin_check": margin_check,
        "paper_soak": {
            "initial_capital_inr": initial_capital,
            "current_equity_inr": round(initial_capital + cum_net, 2),
            "cycles_total": cycles_total,
            "traded_cycles": traded_cycles,
            "winning_cycles": winning_cycles,
            "win_rate_pct": win_rate_pct,
            "total_fills": total_fills,
            "cumulative_gross_pnl_inr": round(cum_gross, 2),
            "cumulative_slippage_drag_inr": round(cum_slip, 2),
            "cumulative_fees_2026_inr": round(cum_fees, 2),
            "cumulative_net_pnl_inr": round(cum_net, 2),
            "max_drawdown_inr": round(max_dd, 2),
            "clean_count": clean_count,
            "flat_count": flat_count,
            "equity_curve": equity_curve,
            "cycles": list(reversed(cycles_summary)),
        },
    }


def _safe_strict_bool(
    val: Any,
    default: bool,
    *,
    fail_closed: bool,
) -> Tuple[bool, bool]:
    """Parse an optional boolean strictly: None -> (default, True), bool -> (val, True), else -> (fail_closed, False)."""
    if val is None:
        return default, True
    if isinstance(val, bool):
        return val, True
    return fail_closed, False


def _load_live_paper_telemetry(
    repo_root: Path,
    degraded_sources: Dict[str, str],
) -> Dict[str, Any]:
    """Read optional live paper daemon status (`data/runtime/live-paper-status.json` or newer cloud copy).

    Missing files return `{"available": False, "state": "idle"}` without marking degraded.
    Corrupt files mark degraded cleanly without crashing or leaking secrets.
    """
    candidates: List[Tuple[str, str, Path]] = [
        ("local", "live_paper_status", repo_root / "data" / "runtime" / "live-paper-status.json"),
        ("cloud", "cloud_live_paper_status", repo_root / "data" / "runtime" / "cloud-live-paper-status.json"),
    ]
    for label, adir in _discover_cloud_audit_dirs(repo_root):
        candidates.append((label, f"{label}_live_paper_status", adir / "cloud-live-paper-status.json"))

    now_ns = time.time_ns()
    max_allowed_hb_ns = now_ns + 60 * 10**9

    valid_candidates: List[Tuple[Tuple[int, int, int, int, int], str, Path, Dict[str, Any]]] = []
    degraded_reasons: List[str] = []
    seen_paths: set[Path] = set()

    for idx, (src_label, deg_key, cand_path) in enumerate(candidates):
        resolved = cand_path.resolve(strict=False)
        if resolved in seen_paths:
            continue
        seen_paths.add(resolved)
        if not cand_path.exists():
            continue
        parsed, err = _read_json_with_status(cand_path)
        if err is not None:
            degraded_sources[deg_key] = err
            degraded_reasons.append(f"{deg_key}:{err}")
            continue
        if parsed is None:
            continue
        hb_ns, hb_ok = _validate_ts_ns(parsed.get("heartbeat_ns"))
        hb_future = bool(hb_ok and hb_ns is not None and hb_ns > max_allowed_hb_ns)
        hb_rank_ok = bool(hb_ok and hb_ns is not None and not hb_future)
        try:
            mtime_ns = cand_path.stat().st_mtime_ns
        except OSError:
            mtime_ns = 0
        sort_key = (
            1 if hb_rank_ok else 0,
            hb_ns if hb_rank_ok else 0,
            0 if hb_future else 1,
            mtime_ns,
            -idx,
        )
        valid_candidates.append((sort_key, src_label, cand_path, parsed))

    if not valid_candidates:
        return {
            "available": False,
            "degraded": bool(degraded_reasons),
            "degraded_reasons": degraded_reasons,
            "state": "degraded" if degraded_reasons else "idle",
            "mode": "paper_only",
            "live_execution_enabled": False,
            "carried_overnight_positions": 0,
            "carried_legs": [],
            "nrml_carry_verified": False,
            "closed": False,
        }

    _, chosen_source, chosen_path, data = max(valid_candidates, key=lambda item: item[0])

    field_degraded: List[str] = []
    raw_pid = data.get("pid")
    valid_pid = _validate_local_pid(raw_pid) if raw_pid is not None else None
    if raw_pid is not None and valid_pid is None:
        field_degraded.append("invalid_pid")

    hb_ns, hb_ok = _validate_ts_ns(data.get("heartbeat_ns"))
    if not hb_ok:
        field_degraded.append("invalid_heartbeat_ns")
    hb_ist: Optional[str] = None
    hb_age_sec: Optional[float] = None
    if hb_ns is not None:
        if hb_ns > max_allowed_hb_ns:
            field_degraded.append("future_heartbeat_ns")
            hb_ist = _format_ts_ns_ist(hb_ns)
            hb_age_sec = None
        else:
            hb_ist = _format_ts_ns_ist(hb_ns)
            if hb_ist is not None:
                hb_age_sec = round(max(0.0, (now_ns - hb_ns) / 1e9), 1)
            else:
                field_degraded.append("invalid_heartbeat_ns")

    events_applied, ok_ev = _safe_int(data.get("events_applied"), 0, min_val=0)
    orders_total, ok_ord = _safe_int(data.get("orders_total"), 0, min_val=0)
    fills_total, ok_fil = _safe_int(data.get("fills_total"), 0, min_val=0)
    open_positions, ok_op = _safe_int(data.get("open_positions"), 0, min_val=0)
    carried_pos, ok_cp = _safe_int(data.get("carried_overnight_positions"), 0, min_val=0)
    gross, ok_g = _safe_float(data.get("gross_pnl_inr"), 0.0)
    slip, ok_s = _safe_float(data.get("slippage_drag_already_in_gross_inr"), 0.0, min_val=0.0)
    fees, ok_f = _safe_float(data.get("fees_2026_inr"), 0.0, min_val=0.0)
    net, ok_n = _safe_float(data.get("net_pnl_inr"), 0.0)
    if not all((ok_ev, ok_ord, ok_fil, ok_op, ok_cp, ok_g, ok_s, ok_f, ok_n)):
        field_degraded.append("malformed_numeric_fields")

    live_exec_enabled, ok_live = _safe_strict_bool(
        data.get("live_execution_enabled"), False, fail_closed=False
    )
    flat_flag, ok_flat = _safe_strict_bool(
        data.get("flat"), open_positions == 0 and carried_pos == 0, fail_closed=False
    )
    reconcile_clean, ok_rec = _safe_strict_bool(
        data.get("reconcile_clean"), True, fail_closed=False
    )
    nrml_carry_verified, ok_carry_ver = _safe_strict_bool(
        data.get("nrml_carry_verified"), False, fail_closed=False
    )
    closed_flag, ok_closed = _safe_strict_bool(
        data.get("closed"), False, fail_closed=False
    )
    if not all((ok_live, ok_flat, ok_rec, ok_carry_ver, ok_closed)):
        field_degraded.append("malformed_bool_fields")

    carried_legs: List[Dict[str, Any]] = []
    raw_legs = data.get("carried_legs")
    if raw_legs is not None:
        if not isinstance(raw_legs, list):
            field_degraded.append("invalid_carried_legs")
        else:
            for item in raw_legs[:64]:
                if not isinstance(item, dict):
                    field_degraded.append("invalid_carried_leg_item")
                    continue
                inst_id = _safe_str(item.get("instrument_id"), max_len=120)
                raw_qty = item.get("net_qty")
                net_qty, qty_ok = _safe_int(raw_qty, 0)
                if not inst_id or raw_qty is None or not qty_ok:
                    field_degraded.append("invalid_carried_leg_item")
                    continue
                carried_legs.append({"instrument_id": inst_id, "net_qty": net_qty})

    raw_state = data.get("state")
    state = _safe_str(raw_state, "unknown", max_len=80) or "unknown"
    if raw_state is not None and not isinstance(raw_state, str):
        field_degraded.append("invalid_state")

    raw_version = data.get("version")
    version: Any = None
    if isinstance(raw_version, (int, str)) and not isinstance(raw_version, bool):
        version = raw_version if isinstance(raw_version, int) else raw_version[:40]

    pre_market_regime = (
        _sanitize_telemetry_obj(data.get("pre_market_regime"))
        if isinstance(data.get("pre_market_regime"), dict)
        else None
    )
    kotak_shadow_check = (
        _sanitize_telemetry_obj(data.get("kotak_shadow_check"))
        if isinstance(data.get("kotak_shadow_check"), dict)
        else None
    )

    wal_path = _safe_str(data.get("wal_path"), max_len=300)
    if wal_path is not None and chosen_source == "local":
        raw_wal_p = Path(wal_path)
        cand_wal = raw_wal_p if raw_wal_p.is_absolute() else (repo_root / raw_wal_p)
        if not _is_path_within(cand_wal, repo_root):
            field_degraded.append("wal_path_outside_repo")
            wal_path = None

    if field_degraded:
        degraded_sources["live_paper_fields"] = ",".join(sorted(set(field_degraded)))
        degraded_reasons.extend(field_degraded)

    heartbeat_fresh = bool(
        state.lower() not in ("stopped", "idle", "exited", "degraded", "halted", "carried_overnight")
        and hb_age_sec is not None
        and hb_age_sec <= 90.0
    )

    return {
        "available": True,
        "degraded": bool(degraded_reasons),
        "degraded_reasons": degraded_reasons,
        "source": chosen_source,
        "path": str(chosen_path),
        "version": version,
        "mode": _safe_str(data.get("mode"), "paper_only", max_len=60) or "paper_only",
        "live_execution_enabled": live_exec_enabled,
        "session_id": _safe_str(data.get("session_id"), max_len=140),
        "preset": _safe_str(data.get("preset"), max_len=80),
        "state": state,
        "trade_date": _safe_str(data.get("trade_date"), max_len=32),
        "entry_date": _safe_str(data.get("entry_date"), max_len=32),
        "expiry_date": _safe_str(data.get("expiry_date"), max_len=32),
        "pid": valid_pid,
        "heartbeat_ns": hb_ns,
        "heartbeat_ist": hb_ist,
        "heartbeat_age_sec": hb_age_sec,
        "heartbeat_fresh": heartbeat_fresh,
        "events_applied": events_applied,
        "orders_total": orders_total,
        "fills_total": fills_total,
        "open_positions": open_positions,
        "carried_overnight_positions": carried_pos,
        "carried_legs": carried_legs,
        "nrml_carry_verified": nrml_carry_verified,
        "closed": closed_flag,
        "gross_pnl_inr": round(gross, 2),
        "slippage_drag_already_in_gross_inr": round(slip, 2),
        "fees_2026_inr": round(fees, 2),
        "net_pnl_inr": round(net, 2),
        "flat": flat_flag,
        "reconcile_clean": reconcile_clean,
        "last_skip_reason": _safe_str(data.get("last_skip_reason"), max_len=160),
        "last_exit_reason": _safe_str(data.get("last_exit_reason"), max_len=160),
        "pre_market_regime": pre_market_regime,
        "kotak_shadow_check": kotak_shadow_check,
        "wal_path": wal_path,
        "stop_reason": _safe_str(data.get("stop_reason"), max_len=160),
    }


def _load_latest_causal_vix(
    repo_root: Path,
    today_ist: str,
    degraded_sources: Dict[str, str],
) -> Tuple[Optional[float], Optional[str]]:
    """Return latest strictly prior (< today_ist) India VIX close from `data/research/india-vix-daily.json`."""
    vix_path = repo_root / "data" / "research" / "india-vix-daily.json"
    vix_raw, vix_err = _read_json_with_status(vix_path)
    if vix_err is not None:
        degraded_sources["india_vix_daily"] = vix_err
        return None, None
    if vix_raw is None:
        return None, None

    closes = _safe_dict(vix_raw.get("closes"))
    best_date: Optional[str] = None
    best_val: Optional[float] = None
    for dt_key, raw_val in closes.items():
        if not isinstance(dt_key, str) or not _DATE_RE.match(dt_key):
            continue
        try:
            datetime.strptime(dt_key, "%Y-%m-%d")
        except ValueError:
            continue
        if dt_key >= today_ist:
            continue
        val, ok = _safe_optional_float(raw_val, min_val=0.0)
        if not ok or val is None:
            continue
        if best_date is None or dt_key > best_date:
            best_date = dt_key
            best_val = round(val, 2)
    return best_val, best_date


def _load_macro_regime(
    repo_root: Path,
    today_ist: str,
    degraded_sources: Dict[str, str],
) -> Dict[str, Any]:
    """Evaluate live pre-market macro regime, overnight carry gate, and upcoming scheduled events."""
    latest_vix, latest_vix_date = _load_latest_causal_vix(repo_root, today_ist, degraded_sources)
    calendar_path = repo_root / "config" / "macro_events_calendar.json"

    # Strict finite JSON check on optional extra calendar before evaluation (catches NaN/Infinity too)
    _, cal_json_err = _read_json_with_status(calendar_path)
    extra_cal, extra_cal_err = _load_extra_calendar(calendar_path)

    regime_eval = evaluate_pre_market_regime(
        trade_date=today_ist,
        repo_root=repo_root,
        overnight_gap_pct=None,
        india_vix_pct=latest_vix,
        extra_events_path=calendar_path,
        write_output=False,
    )

    calendar_corrupt = bool(
        cal_json_err is not None
        or extra_cal_err is not None
        or any(r.get("tag") == "CORRUPT_MACRO_EVENTS_CALENDAR" for r in regime_eval.get("reasons", []))
    )

    reasons = list(regime_eval.get("reasons", []))
    overnight_reasons = list(regime_eval.get("overnight_carry_reasons", []))
    regime_name = str(regime_eval.get("regime", "EVENT_RISK_BLOCKED"))
    risk_mult = float(regime_eval.get("risk_multiplier", 0.0))
    vrp_allowed = bool(regime_eval.get("vrp_short_vol_allowed", False))
    ov_allowed = bool(regime_eval.get("overnight_carry_allowed", False))
    ov_mult = float(regime_eval.get("overnight_carry_risk_multiplier", 0.0))

    if calendar_corrupt:
        degraded_sources["macro_events_calendar"] = cal_json_err or extra_cal_err or "corrupt_macro_events_calendar"
        regime_name = "EVENT_RISK_BLOCKED"
        risk_mult = 0.0
        vrp_allowed = False
        ov_allowed = False
        ov_mult = 0.0
        err_item = {
            "tag": "CORRUPT_MACRO_EVENTS_CALENDAR",
            "impact": "high",
            "source": calendar_path.name,
        }
        if not any(r.get("tag") == "CORRUPT_MACRO_EVENTS_CALENDAR" for r in reasons):
            reasons.insert(0, dict(err_item))
        if not any(r.get("tag") == "CORRUPT_MACRO_EVENTS_CALENDAR" for r in overnight_reasons):
            overnight_reasons.insert(0, dict(err_item))

    # Build next 6 scheduled high/medium-impact events on or after `today_ist`
    today_date = datetime.strptime(today_ist, "%Y-%m-%d").date()
    merged_events: List[Tuple[str, int, str, str, int]] = []
    seen_ev: set[Tuple[str, str, str]] = set()
    sources: List[Dict[str, List[Dict[str, str]]]] = [BUILTIN_HIGH_IMPACT_EVENTS]
    if not calendar_corrupt and extra_cal:
        sources.append(extra_cal)

    for cal_dict in sources:
        for dt_str, items in cal_dict.items():
            if not isinstance(dt_str, str) or not _DATE_RE.match(dt_str) or dt_str < today_ist:
                continue
            try:
                ev_date = datetime.strptime(dt_str, "%Y-%m-%d").date()
            except ValueError:
                continue
            days_away = (ev_date - today_date).days
            for item in items:
                if not isinstance(item, dict) or not item.get("tag"):
                    continue
                tag = str(item["tag"])[:120]
                impact = str(item.get("impact", "high")).strip().lower()
                if impact not in ("high", "medium"):
                    continue
                dedup_key = (dt_str, tag, impact)
                if dedup_key in seen_ev:
                    continue
                seen_ev.add(dedup_key)
                impact_rank = 0 if impact == "high" else 1
                merged_events.append((dt_str, impact_rank, tag, impact, days_away))

    merged_events.sort(key=lambda row: (row[0], row[1], row[2]))
    upcoming_events = [
        {
            "date": dt_str,
            "tag": tag,
            "impact": impact,
            "days_away": days_away,
        }
        for dt_str, _, tag, impact, days_away in merged_events[:6]
    ]

    return {
        "trade_date": today_ist,
        "regime": regime_name,
        "risk_multiplier": risk_mult,
        "vrp_short_vol_allowed": vrp_allowed,
        "overnight_carry_allowed": ov_allowed,
        "overnight_carry_risk_multiplier": ov_mult,
        "overnight_scan_dates": list(regime_eval.get("overnight_scan_dates", [])),
        "overnight_carry_reasons": _sanitize_telemetry_obj(overnight_reasons),
        "reasons": _sanitize_telemetry_obj(reasons),
        "latest_causal_vix": latest_vix,
        "latest_causal_vix_date": latest_vix_date,
        "calendar_corrupt": calendar_corrupt,
        "upcoming_events": upcoming_events,
    }


def _load_strategy_panels(
    repo_root: Path,
    degraded_sources: Optional[Dict[str, str]] = None,
    *,
    fno_initial_capital_inr: float = 100000.0,
) -> Dict[str, Any]:
    degraded = degraded_sources if degraded_sources is not None else {}
    res_root = repo_root / "data" / "research"

    # 1. fno-vrp-v2 (Multi-year NSE F&O Bhavcopy)
    v2_raw, v2_err = _read_json_with_status(res_root / "fno-vrp-v2" / "results.json")
    if v2_err is not None:
        degraded["fno_vrp_v2_results"] = v2_err
    v2_panel: Dict[str, Any] = {"available": False}
    if v2_raw:
        sel_t = _safe_dict(_safe_dict(v2_raw.get("selected_train")).get("by_spread_mult"))
        sel_v = _safe_dict(_safe_dict(v2_raw.get("selected_validation")).get("by_spread_mult"))
        selection = _safe_dict(v2_raw.get("selection"))
        v2_panel = {
            "available": True,
            "selected_config_id": selection.get("selected_config_id"),
            "train_gate_passed": selection.get("train_gate_passed"),
            "bhavcopy_sync": _safe_dict(v2_raw.get("bhavcopy_sync")),
            "train_by_spread": {
                k: {kk: vv for kk, vv in v.items() if kk != "equity_curve"}
                for k, v in sel_t.items()
                if isinstance(v, dict)
            },
            "validation_by_spread": {
                k: {kk: vv for kk, vv in v.items() if kk != "equity_curve"}
                for k, v in sel_v.items()
                if isinstance(v, dict)
            },
            "train_2x_curve": _sanitize_equity_curve(_safe_dict(sel_t.get("2x")).get("equity_curve", [])),
            "val_2x_curve": _sanitize_equity_curve(_safe_dict(sel_v.get("2x")).get("equity_curve", [])),
            "bootstrap_ci": _safe_dict(v2_raw.get("bootstrap_ci")),
            "limitations": _safe_list(v2_raw.get("limitations")),
            "qualified_for_live": False,
        }

    # 2. fno-vrp-v1 (Spot/VIX study + 20d sanity + 4 stress rehearsals)
    v1_raw, v1_err = _read_json_with_status(res_root / "fno-vrp-v1" / "results.json")
    v1_stress, v1_stress_err = _read_json_with_status(res_root / "fno-vrp-v1" / "stress-rehearsal.json")
    if v1_err is not None:
        degraded["fno_vrp_v1_results"] = v1_err
    if v1_stress_err is not None:
        degraded["fno_vrp_v1_stress"] = v1_stress_err
    v1_panel: Dict[str, Any] = {"available": bool(v1_raw or v1_stress)}
    if v1_raw:
        bhav_sum = _safe_dict(_safe_dict(v1_raw.get("bhavcopy_sanity_check")).get("summary"))
        v1_panel.update(
            {
                "total_complete_sessions": v1_raw.get("total_complete_sessions"),
                "train_vrp_vs_intraday_mean": _safe_dict(v1_raw.get("train")).get("vrp_vs_intraday_mean"),
                "val_vrp_vs_intraday_mean": _safe_dict(v1_raw.get("validation")).get("vrp_vs_intraday_mean"),
                "bhavcopy_20d_summary": bhav_sum,
                "qualified_for_live": False,
            }
        )
    if v1_stress:
        v1_panel["stress_rehearsals"] = v1_stress.get("scenarios", v1_stress)

    # 3. catalyst-v15 (Equity MIS broad-universe & untouched holdout-v17)
    c15_raw, c15_err = _read_json_with_status(res_root / "catalyst-v15" / "master-summary.json")
    if c15_err is not None:
        degraded["catalyst_v15_summary"] = c15_err
    c15_rows: List[Dict[str, Any]] = []
    if c15_raw:
        for b in _safe_list(c15_raw.get("benchmarks")):
            if not isinstance(b, dict):
                continue
            m = _safe_dict(b.get("metrics"))
            c15_rows.append(
                {
                    "label": b.get("label"),
                    "scope": b.get("scope"),
                    "closed_trades": m.get("closed_trades"),
                    "gross_pnl_inr": m.get("gross_pnl_inr"),
                    "slippage_in_gross_inr": m.get("slippage_drag_inr_already_in_gross"),
                    "fees_2026_inr": m.get("fees_2026_inr"),
                    "net_pnl_inr": m.get("net_pnl_inr"),
                    "stress_2x_net_pnl_inr": m.get("stress_2x_net_pnl_inr"),
                    "max_drawdown_inr": m.get("max_drawdown_inr"),
                    "reconcile_clean": m.get("reconcile_clean"),
                    "books_flat": m.get("books_flat"),
                }
            )
    c15_panel = {
        "available": bool(c15_rows),
        "verdict": "REJECTED FOR PROMOTION (failed untouched holdout-v17: -₹3,038.29 std / -₹4,090.18 2x stress)",
        "benchmarks": c15_rows,
    }

    # 4. Post-session audits (durable WAL replays, local + synced cloud audits)
    audits = _load_merged_post_session_audits(repo_root, degraded)

    # 5. Primary strategy: v5-1dte-overnight (6-year OOS + live weekly paper soak)
    v5_panel = _load_v5_1dte_overnight_panel(
        res_root, audits, degraded, initial_capital_inr=fno_initial_capital_inr
    )

    return {
        "v5_1dte_overnight": v5_panel,
        "fno_vrp_v2": v2_panel,
        "fno_vrp_v1": v1_panel,
        "catalyst_v15": c15_panel,
        "post_session_audits": audits,
    }


def _build_capital_summary(
    *,
    policy: Dict[str, Any],
    books: Dict[str, Any],
    calibration_gates: Dict[str, Any],
    strategies: Dict[str, Any],
    live_paper: Dict[str, Any],
) -> Dict[str, Any]:
    """Compute honest, NaN-free paper capital, margin utilization, and profit summary."""
    fno_book = _safe_dict(books.get("index_fno"))
    eq_book = _safe_dict(books.get("equity_mis"))
    fno_cap, _ = _safe_float(fno_book.get("initial_capital_inr"), 100000.0, min_val=0.0)
    eq_cap, _ = _safe_float(eq_book.get("initial_capital_inr"), 25000.0, min_val=0.0)
    if fno_cap <= 0.0:
        fno_cap = 100000.0

    other_caps = 0.0
    for bname, bcfg in books.items():
        if bname in ("index_fno", "equity_mis"):
            continue
        cval, _ = _safe_float(_safe_dict(bcfg).get("initial_capital_inr"), 0.0, min_val=0.0)
        other_caps += cval
    total_paper_cap = round(fno_cap + eq_cap + other_caps, 2)

    v5 = _safe_dict(strategies.get("v5_1dte_overnight"))
    soak = _safe_dict(v5.get("paper_soak"))
    soak_cycles, _ = _safe_int(soak.get("cycles_total"), 0, min_val=0)
    soak_fills, _ = _safe_int(soak.get("total_fills"), 0, min_val=0)
    soak_gross, _ = _safe_float(soak.get("cumulative_gross_pnl_inr"), 0.0)
    soak_slip, _ = _safe_float(soak.get("cumulative_slippage_drag_inr"), 0.0, min_val=0.0)
    soak_fees, _ = _safe_float(soak.get("cumulative_fees_2026_inr"), 0.0, min_val=0.0)
    soak_net, _ = _safe_float(soak.get("cumulative_net_pnl_inr"), 0.0)
    soak_max_dd, _ = _safe_float(soak.get("max_drawdown_inr"), 0.0, min_val=0.0)
    soak_win_rate, _ = _safe_float(soak.get("win_rate_pct"), 0.0, min_val=0.0, max_val=100.0)
    soak_roi_pct = round((100.0 * soak_net / fno_cap), 2) if fno_cap > 0.0 else 0.0

    current_fno_equity = round(fno_cap + soak_net, 2)
    current_total_equity = round(total_paper_cap + soak_net, 2)

    # Active 1-lot condor hedged margin estimate (prefer live calibrated audit, then OOS, then shadow check)
    fno_gate = _safe_dict(calibration_gates.get("index_fno"))
    ref_condor = _safe_dict(fno_gate.get("reference_1lot_defined_risk_condor"))
    v5_margin_check = _safe_dict(v5.get("margin_check"))
    ks = _safe_dict(live_paper.get("kotak_shadow_check"))
    est_margin, _ = _safe_optional_float(ref_condor.get("estimated_expiry_hedged_margin_inr"), min_val=0.0)
    if est_margin is None:
        est_margin, _ = _safe_optional_float(v5_margin_check.get("rust_hedged_ic_margin_inr"), min_val=0.0)
    if est_margin is None:
        est_margin, _ = _safe_optional_float(ks.get("estimated_rust_margin_inr"), min_val=0.0)
    est_margin_val = round(est_margin, 2) if est_margin is not None else None
    est_util_pct = (
        round(100.0 * est_margin_val / fno_cap, 1)
        if (est_margin_val is not None and fno_cap > 0.0)
        else None
    )

    open_pos, _ = _safe_int(live_paper.get("open_positions"), 0, min_val=0)
    carried_pos, _ = _safe_int(live_paper.get("carried_overnight_positions"), 0, min_val=0)
    has_open_exposure = bool(
        live_paper.get("available")
        and live_paper.get("closed") is False
        and live_paper.get("flat") is not True
        and max(open_pos, carried_pos) > 0
    )
    active_legs = max(open_pos, carried_pos) if has_open_exposure else 0
    deployed_margin = round(est_margin_val, 2) if (has_open_exposure and est_margin_val is not None) else 0.0
    deployed_util_pct = round(100.0 * deployed_margin / fno_cap, 1) if fno_cap > 0.0 else 0.0
    free_fno_buffer = round(max(0.0, current_fno_equity - deployed_margin), 2)

    lp_net, _ = _safe_float(live_paper.get("net_pnl_inr"), 0.0)
    lp_state = str(live_paper.get("state") or "idle").strip().lower()
    live_session_active = bool(
        has_open_exposure
        or (
            live_paper.get("available")
            and live_paper.get("closed") is False
            and lp_state not in ("idle", "stopped", "exited", "degraded", "flattened_complete", "halted")
        )
    )

    broker_avail, _ = _safe_optional_float(ks.get("available_margin_inr"))
    broker_check_failed = bool(ks) and (ks.get("ok") is False or bool(ks.get("error")))

    champ_2x = _safe_dict(_safe_dict(v5.get("champion_full_2022_2026")).get("kotak_2x"))
    oos_2x_net, _ = _safe_optional_float(champ_2x.get("net_pnl_inr"))
    oos_2x_dd, _ = _safe_optional_float(champ_2x.get("max_dd_inr"), min_val=0.0)
    oos_2x_roi = (
        round(100.0 * oos_2x_net / fno_cap, 1)
        if (oos_2x_net is not None and fno_cap > 0.0)
        else None
    )

    return {
        "mode": policy.get("mode") if isinstance(policy.get("mode"), str) else "paper_only",
        "live_execution_enabled": bool(policy.get("live_execution_enabled", False)),
        "planned_fee_profile": (
            policy.get("planned_fee_profile")
            if isinstance(policy.get("planned_fee_profile"), str)
            else "kotak_api_zero"
        ),
        "active_strategy_id": "v2-0dte",
        "active_book_capital_inr": round(fno_cap, 2),
        "equity_reserve_capital_inr": round(eq_cap, 2),
        "total_paper_capital_inr": total_paper_cap,
        "current_fno_equity_inr": current_fno_equity,
        "current_total_paper_equity_inr": current_total_equity,
        "soak_cycles_total": soak_cycles,
        "soak_fills_total": soak_fills,
        "soak_gross_pnl_inr": round(soak_gross, 2),
        "soak_slippage_drag_inr": round(soak_slip, 2),
        "soak_fees_2026_inr": round(soak_fees, 2),
        "soak_net_pnl_inr": round(soak_net, 2),
        "soak_roi_pct": soak_roi_pct,
        "soak_max_drawdown_inr": round(soak_max_dd, 2),
        "soak_win_rate_pct": round(soak_win_rate, 2),
        "live_session_active": live_session_active,
        "live_session_net_pnl_inr": round(lp_net, 2),
        "active_legs_count": active_legs,
        "est_1lot_margin_inr": est_margin_val,
        "est_1lot_margin_utilization_pct": est_util_pct,
        "deployed_margin_inr": deployed_margin,
        "deployed_margin_utilization_pct": deployed_util_pct,
        "free_fno_buffer_inr": free_fno_buffer,
        "live_broker_funded_inr": round(broker_avail, 2) if broker_avail is not None else None,
        "live_broker_balance_reported": broker_avail is not None,
        "live_broker_check_failed": broker_check_failed,
        "oos_2022_2026_2x_net_pnl_inr": round(oos_2x_net, 2) if oos_2x_net is not None else None,
        "oos_2022_2026_2x_max_dd_inr": round(oos_2x_dd, 2) if oos_2x_dd is not None else None,
        "oos_2022_2026_2x_roi_pct": oos_2x_roi,
    }


def load_cockpit_snapshot(repo_root: Path, now_ist: Optional[datetime] = None) -> Dict[str, Any]:
    """Build complete read-only JSON snapshot for the Local Web Cockpit."""
    effective_now = (now_ist or datetime.now(IST)).astimezone(IST)
    today_ist = effective_now.date().isoformat()
    degraded_sources: Dict[str, str] = {}
    policy_raw, policy_err = _read_json_with_status(repo_root / "config" / "policy.json")
    if policy_err is not None:
        degraded_sources["policy"] = policy_err
    policy = policy_raw or {}
    sebi = _safe_dict(policy.get("sebi_and_session"))
    books = _safe_dict(policy.get("books"))
    halt_path = repo_root / "data" / "runtime" / "emergency-halt.json"
    halt_state, halt_err = _read_json_with_status(halt_path)
    if halt_err is not None:
        degraded_sources["emergency_halt"] = halt_err

    # Fail closed on unreadable/corrupt emergency-halt.json OR any existing halt file
    # that does not explicitly declare `"halted": false` (matching feed_daemon.py!).
    emergency_halt_active = bool(
        halt_err is not None
        or (halt_state is not None and halt_state.get("halted") is not False)
    )

    fno_cap_init, _ = _safe_float(_safe_dict(books.get("index_fno")).get("initial_capital_inr"), 100000.0, min_val=0.0)
    if fno_cap_init <= 0.0:
        fno_cap_init = 100000.0
    recorder = _load_recorder_telemetry(repo_root, degraded_sources=degraded_sources)
    calibration_gates = _load_calibration_gates(repo_root, degraded_sources=degraded_sources)
    strategies = _load_strategy_panels(
        repo_root, degraded_sources=degraded_sources, fno_initial_capital_inr=fno_cap_init
    )
    live_paper = _load_live_paper_telemetry(repo_root, degraded_sources=degraded_sources)
    macro_regime = _load_macro_regime(repo_root, today_ist=today_ist, degraded_sources=degraded_sources)
    cloud_budget, cb_err = load_cloud_budget_status(repo_root, today_ist=effective_now.date())
    if cb_err is not None:
        degraded_sources["cloud_budget"] = cb_err
    capital_summary = _build_capital_summary(
        policy=policy,
        books=books,
        calibration_gates=calibration_gates,
        strategies=strategies,
        live_paper=live_paper,
    )

    return {
        "generated_at_ist": effective_now.isoformat(),
        "source_health": {
            "degraded": bool(degraded_sources),
            "degraded_sources": degraded_sources,
        },
        "capital_summary": capital_summary,
        "safety": {
            "mode": policy.get("mode") if isinstance(policy.get("mode"), str) else "paper_only",
            "live_execution_enabled": bool(policy.get("live_execution_enabled", False)),
            "execution_venue": (
                policy.get("execution_venue")
                if isinstance(policy.get("execution_venue"), str)
                else "paper_matching_engine"
            ),
            "data_provider": (
                policy.get("data_provider")
                if isinstance(policy.get("data_provider"), str)
                else "upstox_v3_analytics_readonly"
            ),
            "emergency_halt_active": emergency_halt_active,
            "emergency_halt": halt_state,
            "sebi_april_2026": {
                "max_orders_per_second": sebi.get("max_orders_per_second", 8),
                "max_orders_per_minute": sebi.get("max_orders_per_minute", 15),
                "fat_finger_price_collar_pct": sebi.get("fat_finger_price_collar_pct", 3.0),
                "market_protection_bps": _safe_dict(sebi.get("market_protection_bps")),
                "entry_start_ist": sebi.get("entry_start_ist", "09:20:00"),
                "no_new_entries_ist": sebi.get("no_new_entries_ist", "15:10:00"),
                "hard_flatten_ist": sebi.get("hard_flatten_ist", "15:12:00"),
                "broker_rms_cutoff_ist": sebi.get("broker_rms_cutoff_ist", "15:20:00"),
                "stale_feed_timeout_sec": sebi.get("stale_feed_timeout_sec", 10.0),
                "require_defined_risk_hedges_for_shorts": bool(
                    _safe_dict(books.get("index_fno")).get("require_defined_risk_hedges_for_shorts", True)
                ),
            },
            "books": books,
        },
        "session": compute_nse_session_countdown(now_ist=effective_now),
        "recorder": recorder,
        "live_paper": live_paper,
        "macro_regime": macro_regime,
        "cloud_budget": cloud_budget or {"available": False},
        "calibration_gates": calibration_gates,
        "strategies": strategies,
    }


def _status_looks_like_cloud_vm(status: Dict[str, Any], repo_root: Path) -> bool:
    """Detect cloud/remote telemetry accidentally copied into local status so we never signal a remote PID."""
    if str(status.get("source") or "").strip().lower() == "cloud":
        return True
    if status.get("cloud_vm") or status.get("remote_host"):
        return True
    archive_root = status.get("archive_root")
    if isinstance(archive_root, str) and archive_root.strip():
        cand = Path(archive_root)
        if cand.is_absolute() and not _is_path_within(cand, repo_root):
            return True
    return False


@contextmanager
def _emergency_halt_lock(runtime: Path) -> Iterator[None]:
    """Serialize emergency stop & clear across both threads and processes."""
    runtime.mkdir(parents=True, exist_ok=True)
    lock_path = runtime / ".emergency-halt.lock"
    with _HALT_THREAD_LOCK:
        with lock_path.open("a+", encoding="utf-8") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def trigger_emergency_stop(
    repo_root: Path,
    reason: str = "cockpit_emergency_stop",
    allow_signal: bool = True,
) -> Dict[str, Any]:
    """Persist and verify a durable local emergency halt flag under an exclusive lock.

    Control mechanism: durable `data/runtime/emergency-halt.json` polled by the local recorder
    (`feed_daemon.py` every 0.2s and `cli.py::cmd_record`). Never sends racy numeric-PID
    `SIGTERM` signals (eliminating PID-reuse risk and unsignalled-without-halt failure windows),
    NEVER touches any broker account, and NEVER modifies `config/policy.json`.
    """
    runtime = repo_root / "data" / "runtime"
    halt_path = runtime / "emergency-halt.json"
    now_ist = datetime.now(IST).isoformat()

    with _emergency_halt_lock(runtime):
        status_raw, status_err = _read_json_with_status(runtime / "feed-daemon-status.json")
        status = status_raw or {}
        raw_pid = status.get("pid")
        raw_started_ns = status.get("started_ns")
        valid_pid = _validate_local_pid(raw_pid) if raw_pid is not None else None
        valid_started_ns, started_ok = _validate_ts_ns(raw_started_ns)

        _ACTIVE_RECORDER_STATES = frozenset(
            {
                "starting",
                "waiting_for_session",
                "waiting_for_market_status",
                "collecting",
                "collecting_rest_degraded",
                "retrying_rest",
                "restarting_native_feed",
            }
        )
        raw_state = status.get("state")
        norm_state = raw_state.strip().lower() if isinstance(raw_state, str) else ""

        skipped_reason: Optional[str] = None
        if not allow_signal:
            skipped_reason = "signalling_disabled"
        elif status_err is not None:
            skipped_reason = f"local_status_unreadable:{status_err}"
        elif not status:
            skipped_reason = "no_live_recorder_pid"
        elif _status_looks_like_cloud_vm(status, repo_root):
            skipped_reason = "cloud_vm_status_excluded"
        elif norm_state not in _ACTIVE_RECORDER_STATES:
            skipped_reason = f"recorder_not_active:{norm_state or 'missing'}"
        elif valid_pid is None:
            skipped_reason = "invalid_or_out_of_range_pid" if raw_pid is not None else "no_live_recorder_pid"
        elif not started_ok or valid_started_ns is None:
            skipped_reason = "missing_or_invalid_started_ns"
        elif valid_pid == os.getpid():
            skipped_reason = "refused_self_signal"
        else:
            skipped_reason = "durable_halt_file_control"

        flag = {
            "halted": True,
            "mode": "paper_only",
            "live_execution_enabled": False,
            "broker_touched": False,
            "control_mode": "durable_halt_file",
            "triggered_at_ist": now_ist,
            "reason": str(reason or "cockpit_emergency_stop")[:200],
            "signalled_pids": [],
            "skipped_reason": skipped_reason,
        }
        # Persist AND read-back verify the durable halt flag before returning.
        atomic_json(halt_path, flag)
        verified, ver_err = _read_json_with_status(halt_path)
        if ver_err is not None or verified is None or verified.get("halted") is not True:
            raise RuntimeError(f"Failed to verify persisted emergency halt flag at {halt_path}: {ver_err}")
        return dict(flag, flag_path=str(halt_path))


def clear_emergency_halt(repo_root: Path) -> Dict[str, Any]:
    runtime = repo_root / "data" / "runtime"
    halt_path = runtime / "emergency-halt.json"
    with _emergency_halt_lock(runtime):
        existed = halt_path.exists()
        halt_path.unlink(missing_ok=True)
        return {
            "halted": False,
            "cleared": existed,
            "cleared_at_ist": datetime.now(IST).isoformat(),
            "broker_touched": False,
        }
