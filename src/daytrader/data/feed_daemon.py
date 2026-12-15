"""Session-aware supervisor for the native read-only Upstox v3 recorder.

Rust owns the socket, Protobuf decode and atomic tick/raw shards. Python owns
minute REST snapshots, contract metadata/ATM selection and SQLite catalog recovery.
No trading kernel or order submission path is started.
"""
from __future__ import annotations

import fcntl
import json
import math
import signal
import stat
import subprocess
import sys
import time
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

from daytrader.core.clock import IST, ns_to_ist_date
from daytrader.data.config import load_policy
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.nse_context import load_intraday_equity_candidates
from daytrader.data.recorder import MarketRecorder
from daytrader.domain.instruments import Instrument, InstrumentRegistry, make_equity_mis
from daytrader.data.backfill import atomic_json
from daytrader.ops.alerts import emit_alert, emit_alert_async, load_alert_config

NIFTY_KEY = "NSE_INDEX|Nifty 50"
INDIA_VIX_KEY = "NSE_INDEX|India VIX"
INDIA_VIX_ID = "NSE:IDX:INDIAVIX"
SENSEX_KEY = "BSE_INDEX|SENSEX"
SENSEX_ID = "BSE:IDX:SENSEX"
NIFTY_ATM_WINDOW_STRIKES = 16
SENSEX_ATM_WINDOW_STRIKES = 22
MAX_PER_UNDERLYING_STICKY_OPTION_KEYS = 300
ACTIVE_CARRY_FILENAME = "active-nrml-carry.json"
CONFIRMED_CLOSED_STATUSES = frozenset({"NORMAL_CLOSE", "CLOSING_START", "CLOSING_END", "CLOSED", "POST_CLOSE"})
CHILD_RESTART_BACKOFF_SEC = (2.0, 5.0, 15.0)
MAX_CHILD_RESTARTS_PER_SESSION = 10


def _emergency_halt_reason(runtime: Path) -> str | None:
    """Fail-closed emergency halt check.

    Missing file -> None (not halted).
    Existing file with explicit {"halted": false} -> None.
    Existing unreadable, truncated, invalid-UTF8, non-dict, or halted file -> reason string.
    """
    halt_path = runtime / "emergency-halt.json"
    if not halt_path.exists():
        return None
    if not halt_path.is_file():
        return "emergency_halt_unreadable"
    try:
        data = json.loads(halt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return "emergency_halt_unreadable"
    if not isinstance(data, dict):
        return "emergency_halt_invalid"
    if data.get("halted") is False:
        return None
    return "emergency_halt_active"


def _emergency_halt_active(runtime: Path) -> bool:
    return _emergency_halt_reason(runtime) is not None


def archive_bytes(root: Path) -> int:
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_file():
                total += path.stat().st_size
        except FileNotFoundError:  # Native atomic rename while counting.
            continue
    return total


def capture_limit_reason(root: Path, initial_bytes: int, max_capture_mb: float,
                         min_free_mb: float = 1024) -> str | None:
    if shutil.disk_usage(root).free < min_free_mb*1024*1024:
        return "disk_reserve_reached"
    if max_capture_mb and archive_bytes(root)-initial_bytes >= max_capture_mb*1024*1024:
        return "capture_limit_reached"
    return None


def in_session(now: datetime) -> bool:
    local = now.astimezone(IST)
    return local.weekday() < 5 and "09:15:00" <= local.strftime("%H:%M:%S") < "15:30:00"


def in_prewarm_window(now: datetime) -> bool:
    local = now.astimezone(IST)
    return local.weekday() < 5 and "09:05:00" <= local.strftime("%H:%M:%S") < "09:15:00"


def in_opening_transition(now: datetime) -> bool:
    local = now.astimezone(IST)
    return local.weekday() < 5 and "09:14:30" <= local.strftime("%H:%M:%S") < "09:20:00"


def market_status_value(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ""
    data = payload.get("data")
    if not isinstance(data, dict):
        return ""
    return str(data.get("status") or "").strip().upper()


def market_open(payload: dict[str, Any]) -> bool:
    return market_status_value(payload) == "NORMAL_OPEN"


def market_confirmed_closed(payload: Any) -> bool:
    return market_status_value(payload) in CONFIRMED_CLOSED_STATUSES


def _sensex_enabled(record_sensex: bool) -> bool:
    if not record_sensex:
        return False
    raw = os.environ.get("DAYTRADER_RECORD_SENSEX")
    if raw is None or not raw.strip():
        return True
    try:
        return _parse_strict_bool(raw, default=True)
    except ValueError:
        return True


def _is_valid_iso_date(value: Any) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def load_active_carried_leg_ids(wal_root: Path, today: str) -> set[str]:
    """Fail-open read of active overnight NRML carried option legs for WebSocket pinning.

    Returns canonical option instrument IDs (e.g. ``NFO:OPT:NIFTY:2026-12-08:25300:PE``)
    whose expiry is still active (``>= today``) so overnight gap moves never drop carried
    protective wings outside the ATM subscription window. Never raises.
    """
    carry_path = wal_root / ACTIVE_CARRY_FILENAME
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(str(carry_path), flags)
    except OSError:
        return set()
    fd_owned = True
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or st.st_size > 1_048_576:
            return set()
        fh = os.fdopen(fd, "r", encoding="utf-8")
        fd_owned = False
        with fh:
            raw = json.load(fh)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return set()
    finally:
        if fd_owned:
            try:
                os.close(fd)
            except OSError:
                pass

    if not isinstance(raw, dict):
        return set()
    carry_expiry = raw.get("expiry_date")
    if _is_valid_iso_date(carry_expiry) and _is_valid_iso_date(today) and carry_expiry < today:
        return set()
    legs = raw.get("carried_legs")
    if not isinstance(legs, list):
        return set()

    pinned: set[str] = set()
    for leg in legs:
        if not isinstance(leg, dict):
            continue
        net_qty = leg.get("net_qty")
        if isinstance(net_qty, bool) or not isinstance(net_qty, int) or net_qty == 0:
            continue
        iid = leg.get("instrument_id")
        if not isinstance(iid, str):
            continue
        parts = iid.split(":")
        if len(parts) != 6 or parts[1] != "OPT" or parts[5] not in ("CE", "PE"):
            continue
        leg_expiry = parts[3]
        if not _is_valid_iso_date(leg_expiry):
            continue
        if _is_valid_iso_date(today) and leg_expiry < today:
            continue
        pinned.add(iid)
    return pinned


def select_keys(
    registry: InstrumentRegistry,
    snapshot: Any | None,
    *,
    extra_registries: list[InstrumentRegistry] | None = None,
    extra_snapshots: list[Any] | None = None,
    include_sensex: bool = False,
    pinned_instrument_ids: set[str] | None = None,
) -> dict[str, str]:
    """Subscribe the exact ATM chain window(s), pinned carried legs, plus the daily equity universe."""
    snaps = [s for s in ([snapshot] + list(extra_snapshots or [])) if s is not None]
    ids = {
        cid
        for snap in snaps
        for strike in snap.strikes
        for cid in (strike.call_id, strike.put_id)
        if cid
    }
    pinned = set(pinned_instrument_ids or ())
    registries = [registry] + [r for r in (extra_registries or []) if r is not None]
    has_sensex = include_sensex or any(
        getattr(snap, "underlying", "").upper() == "SENSEX" for snap in snaps
    )
    mapping = {NIFTY_KEY: "NSE:IDX:NIFTY50", INDIA_VIX_KEY: INDIA_VIX_ID}
    for reg in registries:
        for inst in reg.all_instruments():
            if inst.canonical_id.startswith("BFO:OPT:SENSEX:"):
                has_sensex = True
            if inst.upstox_key and (
                inst.canonical_id.startswith("NSE:EQ:")
                or inst.canonical_id in ids
                or inst.canonical_id in pinned
            ):
                mapping[inst.upstox_key] = inst.canonical_id
    if has_sensex:
        mapping[SENSEX_KEY] = SENSEX_ID
    return mapping


def write_keys(path: Path, mapping: dict[str, str]) -> None:
    tmp = path.parent / f"{path.name}.{os.getpid()}.{time.time_ns()}.tmp"
    try:
        tmp.write_text(json.dumps(mapping, sort_keys=True, allow_nan=False), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _parse_strict_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in ("true", "1", "yes", "y"):
            return True
        if norm in ("false", "0", "no", "n", ""):
            return False
    raise ValueError("invalid_bool")


def _load_equity_universe_json(path: Path, top_equities: int) -> list[Instrument]:
    if not path.is_file():
        return []
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("equity_universe_json_must_be_list")
    out: list[Instrument] = []
    seen_ids: set[str] = set()
    seen_keys: set[str] = set()
    for item in raw:
        if len(out) >= top_equities:
            break
        if not isinstance(item, dict):
            continue
        raw_sym = item.get("symbol")
        raw_isin = item.get("isin")
        if not isinstance(raw_sym, str) or not isinstance(raw_isin, str):
            continue
        symbol = raw_sym.strip().upper()
        isin = raw_isin.strip().upper()
        if not symbol or not isin or "|" in symbol or "|" in isin or any(c.isspace() for c in symbol) or any(c.isspace() for c in isin):
            continue
        try:
            is_asm_esm = _parse_strict_bool(item.get("is_asm_esm", False), default=False)
        except ValueError:
            continue
        inst = make_equity_mis(symbol=symbol, isin=isin, is_asm_esm=is_asm_esm)
        if inst.canonical_id in seen_ids or (inst.upstox_key and inst.upstox_key in seen_keys):
            continue
        seen_ids.add(inst.canonical_id)
        if inst.upstox_key:
            seen_keys.add(inst.upstox_key)
        out.append(inst)
    return out


def load_equity_universe(policy: dict, top_equities: int) -> tuple[list[Instrument], bool]:
    """Load daily equities from ai-portfolio DB with validated JSON fallback.

    Returns `(instruments, equities_degraded)`. Never raises so NIFTY capture
    continues even if both equity sources are unavailable or corrupt.
    """
    if top_equities <= 0:
        return [], False

    equities: list[Instrument] = []
    seen_ids: set[str] = set()
    seen_keys: set[str] = set()

    db_raw = policy.get("ai_portfolio_daily_db_ro")
    if db_raw:
        db = Path(db_raw)
        if db.exists():
            try:
                for candidate in load_intraday_equity_candidates(db_path=db, limit=top_equities):
                    inst = candidate.to_instrument()
                    if inst.canonical_id in seen_ids or (inst.upstox_key and inst.upstox_key in seen_keys):
                        continue
                    seen_ids.add(inst.canonical_id)
                    if inst.upstox_key:
                        seen_keys.add(inst.upstox_key)
                    equities.append(inst)
            except Exception:
                equities.clear()

    if not equities and os.environ.get("DAYTRADER_EQUITY_UNIVERSE_JSON"):
        universe_path = Path(os.environ["DAYTRADER_EQUITY_UNIVERSE_JSON"])
        try:
            equities = _load_equity_universe_json(universe_path, top_equities)
        except Exception:
            equities = []

    return equities, (len(equities) == 0)


def _build_option_registry(
    equities: list[Instrument],
    contracts: list[Instrument],
    expiry: str,
    *,
    equities_degraded: bool,
) -> InstrumentRegistry:
    registry = InstrumentRegistry()
    for eq in equities:
        registry.register(eq)
    for contract in contracts:
        if contract.expiry == expiry:
            registry.register(contract)
    registry.equities_degraded = equities_degraded  # type: ignore[attr-defined]
    return registry


def prepare_day(client: UpstoxV3Client, policy: dict, today: str, top_equities: int):
    equities, equities_degraded = load_equity_universe(policy, top_equities)
    contracts = client.fetch_option_contracts(NIFTY_KEY, "NIFTY")
    expiries = sorted({c.expiry for c in contracts if c.expiry and c.expiry >= today})
    if not expiries:
        raise RuntimeError("no_active_nifty_expiry")
    nearest = expiries[0]
    registry = _build_option_registry(equities, contracts, nearest, equities_degraded=equities_degraded)
    return registry, nearest


def prepare_sensex_day(
    client: UpstoxV3Client,
    today: str,
    *,
    current_expiry: str = "",
    require_next_expiry: bool = False,
) -> tuple[InstrumentRegistry, str, list[str]]:
    """Fetch nearest active BSE SENSEX option contracts into an isolated registry."""
    contracts = [
        c
        for c in client.fetch_option_contracts(SENSEX_KEY, "SENSEX")
        if c.canonical_id.startswith("BFO:OPT:SENSEX:") and c.expiry and c.expiry >= today
    ]
    expiries = sorted({c.expiry for c in contracts if c.expiry})
    if not expiries:
        raise RuntimeError("no_active_sensex_expiry")
    if require_next_expiry:
        later = [exp for exp in expiries if exp > current_expiry]
        selected = later[0] if later else expiries[0]
    elif current_expiry and current_expiry in expiries:
        selected = current_expiry
    else:
        selected = expiries[0]
    reg = InstrumentRegistry()
    for contract in contracts:
        if contract.expiry == selected:
            reg.register(contract)
    return reg, selected, expiries


def _refresh_contracts_for_session(
    client: UpstoxV3Client,
    existing_registry: InstrumentRegistry,
    today: str,
    current_expiry: str,
    *,
    require_next_expiry: bool = False,
) -> tuple[InstrumentRegistry, str, list[str]]:
    equities = [
        inst for inst in existing_registry.all_instruments()
        if inst.canonical_id.startswith("NSE:EQ:")
    ]
    equities_degraded = bool(getattr(existing_registry, "equities_degraded", False))
    contracts = client.fetch_option_contracts(NIFTY_KEY, "NIFTY")
    expiries = sorted({c.expiry for c in contracts if c.expiry and c.expiry >= today})
    if not expiries:
        raise RuntimeError("no_active_nifty_expiry")
    if require_next_expiry:
        later = [exp for exp in expiries if exp > current_expiry]
        selected = later[0] if later else expiries[0]
    elif current_expiry in expiries:
        selected = current_expiry
    else:
        selected = expiries[0]
    new_registry = _build_option_registry(
        equities, contracts, selected, equities_degraded=equities_degraded
    )
    return new_registry, selected, expiries


def _snapshot_needs_contract_refresh(
    registry: InstrumentRegistry,
    snap: Any,
    nearest: str,
    client: Any,
) -> bool:
    if not snap.strikes or snap.spot_price <= 0 or snap.expiry != nearest:
        return True
    validation = getattr(client, "last_chain_validation", None)
    if isinstance(validation, dict):
        if validation.get("mismatched_expiry_rows") or validation.get("key_mismatches"):
            return True
    for strike in snap.strikes:
        for cid in (strike.call_id, strike.put_id):
            if cid:
                inst = registry.find(cid)
                if inst is None or not inst.upstox_key or inst.expiry != nearest:
                    return True
    return False


def _prune_sticky_option_keys(
    sticky_option_keys: dict[str, str],
    registry: InstrumentRegistry,
    nearest: str,
) -> None:
    stale = []
    for ukey, cid in sticky_option_keys.items():
        inst = registry.from_upstox_key(ukey)
        if inst is None or inst.canonical_id != cid or inst.expiry != nearest:
            stale.append(ukey)
    for ukey in stale:
        sticky_option_keys.pop(ukey, None)


def stop_child(child: subprocess.Popen | None) -> None:
    if child is None:
        return
    if child.poll() is None:
        child.terminate()  # Rust handles SIGTERM and finalizes buffered shards.
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def _safe_print(msg: str, *, err: bool = False) -> None:
    stream = sys.stderr if err else sys.stdout
    try:
        print(msg, file=stream, flush=True)
    except BrokenPipeError:
        pass


def _is_lock_held(lock_path: Path) -> bool:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = lock_path.open("a")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fh, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    finally:
        fh.close()


def launch_detached_daemon(
    repo: Path,
    duration_sec: int = 0,
    top_equities: int = 10,
    smoke_test: bool = False,
    max_capture_mb: float = 0,
    log_file: Path | None = None,
    enable_caffeinate: bool = True,
    startup_timeout_sec: float = 8.0,
    record_sensex: bool = True,
) -> dict[str, Any]:
    """Spawn a PTY-independent, SIGHUP-safe read-only recorder in a new POSIX session.

    Does NOT install any macOS launchd startup service. Optionally spawns a companion
    `caffeinate -i -w <pid>` inhibitor tied strictly to the recorder PID lifetime.
    """
    if duration_sec < 0 or top_equities < 0 or not math.isfinite(max_capture_mb) or max_capture_mb < 0:
        raise ValueError("duration, equity count and capture limit must be nonnegative and finite")
    if smoke_test and not 1 <= duration_sec <= 60:
        raise ValueError("smoke test requires --duration-sec between 1 and 60")
    policy = load_policy(repo / "config/policy.json")
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled", False):
        raise RuntimeError("paper_only policy required with live_execution_enabled=false")
    binary = repo / "rust/target/release/daytrader-feed"
    if not binary.is_file():
        raise RuntimeError("Build first: cd rust && cargo build --release -p daytrader-feed")

    runtime = repo / "data/runtime"
    runtime.mkdir(parents=True, exist_ok=True)
    lock_path = runtime / "feed-daemon.lock"
    if _is_lock_held(lock_path):
        raise RuntimeError("A feed daemon is already running")

    log_path = log_file or (runtime / "feed-daemon.log")
    if not log_path.is_absolute():
        log_path = repo / log_path
    log_path.parent.mkdir(parents=True, exist_ok=True)

    status_path = runtime / "feed-daemon-status.json"
    env = os.environ.copy()
    src_dir = str((repo / "src").resolve())
    existing_py = env.get("PYTHONPATH", "")
    if src_dir not in existing_py.split(os.pathsep):
        env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing_py}" if existing_py else src_dir

    cmd = [
        sys.executable,
        "-m",
        "daytrader.cli",
        "record-daemon",
        "--duration-sec",
        str(duration_sec),
        "--top-equities",
        str(top_equities),
        "--max-capture-mb",
        str(max_capture_mb),
        "--detached-child",
    ]
    if smoke_test:
        cmd.append("--smoke-test")
    if not record_sensex:
        cmd.append("--no-sensex")

    with log_path.open("a", encoding="utf-8") as log_fh:
        proc = subprocess.Popen(
            cmd,
            cwd=str(repo),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=log_fh,
            start_new_session=True,
            close_fds=True,
        )

    deadline = time.monotonic() + max(1.0, startup_timeout_sec)
    observed_status: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            raise RuntimeError(f"Detached feed daemon exited early (code={rc}); inspect {log_path}")
        if status_path.exists():
            try:
                cand = json.loads(status_path.read_text(encoding="utf-8"))
                if cand.get("pid") == proc.pid and cand.get("state") in (
                    "starting",
                    "waiting_for_session",
                    "waiting_for_market_status",
                    "collecting",
                ):
                    observed_status = cand
                    break
            except (OSError, json.JSONDecodeError):
                pass
        time.sleep(0.1)

    if observed_status is None:
        if proc.poll() is not None:
            raise RuntimeError(f"Detached feed daemon exited early (code={proc.returncode}); inspect {log_path}")
        stop_child(proc)
        raise RuntimeError(f"Detached feed daemon (pid={proc.pid}) did not write live status within {startup_timeout_sec}s")

    caffeinate_pid: int | None = None
    caff_bin = shutil.which("caffeinate")
    if enable_caffeinate and caff_bin:
        caff = subprocess.Popen(
            [caff_bin, "-i", "-w", str(proc.pid)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
        caffeinate_pid = caff.pid

    launch_meta = {
        "detached": True,
        "mode": "read_only_collection",
        "live_execution_enabled": False,
        "pid": proc.pid,
        "caffeinate_pid": caffeinate_pid,
        "state": observed_status.get("state"),
        "heartbeat_ns": observed_status.get("heartbeat_ns"),
        "duration_sec": duration_sec,
        "max_capture_mb": max_capture_mb,
        "log_path": str(log_path),
        "status_path": str(status_path),
        "launched_at_ist": datetime.now(IST).isoformat(),
    }
    atomic_json(runtime / "feed-daemon-launch.json", launch_meta)
    return launch_meta


def run_daemon(repo: Path, duration_sec: int = 0, top_equities: int = 10,
               smoke_test: bool = False, max_capture_mb: float = 0,
               detached_child: bool = False, record_sensex: bool = True) -> int:
    if duration_sec < 0 or top_equities < 0 or not math.isfinite(max_capture_mb) or max_capture_mb < 0:
        raise ValueError("duration, equity count and capture limit must be nonnegative and finite")
    if smoke_test and not 1 <= duration_sec <= 60:
        raise ValueError("smoke test requires --duration-sec between 1 and 60")
    policy = load_policy(repo / "config/policy.json")
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled", False):
        raise RuntimeError("paper_only policy required")
    binary = repo / "rust/target/release/daytrader-feed"
    if not binary.is_file():
        raise RuntimeError("Build first: cd rust && cargo build --release -p daytrader-feed")

    # Acquire singleton supervisor lock FIRST before constructing MarketRecorder or touching catalog.sqlite.
    runtime = repo / "data/runtime"
    runtime.mkdir(parents=True, exist_ok=True)
    lock = (runtime / "feed-daemon.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise RuntimeError("A feed daemon is already running") from None

    root = repo / "data" / ("feed-smoke" if smoke_test else "archive")
    wal_env = os.environ.get("DAYTRADER_LIVE_PAPER_WAL_ROOT", "").strip()
    wal_root = Path(wal_env) if wal_env else (repo / "data/wal/live-paper")
    keys_path = runtime / "feed-keys.json"
    # Never inherit stale/expired keys from a prior crashed or previous-day supervisor run.
    keys_path.unlink(missing_ok=True)
    stopped = False

    def request_stop(signum, frame):
        nonlocal stopped
        stopped = True

    previous: dict[int, Any] = {
        sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)
    }
    if detached_child and hasattr(signal, "SIGHUP"):
        previous[signal.SIGHUP] = signal.signal(signal.SIGHUP, signal.SIG_IGN)
    sensex_enabled = _sensex_enabled(record_sensex)
    child: subprocess.Popen | None = None
    recorder: MarketRecorder | None = None
    registry: InstrumentRegistry | None = None
    sensex_registry: InstrumentRegistry | None = None
    day = ""
    nearest = ""
    sensex_nearest = ""
    last_minute = -1
    next_retry = 0.0
    failures = 0
    snapshots = 0
    sensex_snapshots = 0
    sensex_failures = 0
    sensex_next_retry = 0.0
    indexed = 0
    exit_code = 0
    equities_degraded = False
    sensex_degraded = False
    market_confirmed_open = False
    child_restarts = 0
    next_child_restart = 0.0
    last_child_exit_code: int | None = None
    start = time.monotonic()
    root.mkdir(parents=True, exist_ok=True)
    initial_bytes = archive_bytes(root)
    next_resource_check = start
    stop_reason = ""
    status_path = runtime / "feed-daemon-status.json"
    status = dict(mode="read_only_collection", pid=os.getpid(), started_ns=time.time_ns(),
                  duration_sec=duration_sec, max_capture_mb=max_capture_mb,
                  capture_limit="soft; five-second checks plus graceful final flush",
                  min_free_mb=1024, archive_root=str(root), live_execution_enabled=False,
                  detached=detached_child, sensex_enabled=sensex_enabled)
    sticky_option_keys: dict[str, str] = {}
    sensex_sticky_option_keys: dict[str, str] = {}
    last_status = ""
    next_status = start

    def update_status(state: str) -> None:
        nonlocal last_status, next_status
        if state != last_status or time.monotonic() >= next_status:
            payload = dict(
                status,
                state=state,
                heartbeat_ns=time.time_ns(),
                snapshots=snapshots,
                sensex_snapshots=sensex_snapshots,
                sensex_expiry=sensex_nearest or None,
                sensex_degraded=sensex_degraded,
                equities_degraded=equities_degraded,
                catalog_degraded=bool(recorder.catalog_degraded) if recorder is not None else False,
                child_restarts=child_restarts,
                last_child_exit_code=last_child_exit_code,
                stop_reason=stop_reason if state == "stopped" else None,
                exit_code=exit_code if state == "stopped" else None,
            )
            atomic_json(status_path, payload)
            last_status = state
            next_status = time.monotonic() + 60

    def _spawn_native_child() -> subprocess.Popen | None:
        if stopped or _emergency_halt_reason(runtime) is not None:
            return None
        if not smoke_test and not in_session(datetime.now(IST)):
            return None
        if not keys_path.is_file():
            return None
        cmd = [str(binary), "--keys-file", str(keys_path), "--archive", str(root)]
        if duration_sec:
            remaining = max(1, math.ceil(duration_sec - (time.monotonic() - start)))
            cmd += ["--duration-sec", str(remaining)]
        if smoke_test:
            cmd += ["--smoke-test"]
        return subprocess.Popen(cmd, stdin=subprocess.DEVNULL)  # token read independently from env/Keychain

    try:
        alert_cfg = load_alert_config(use_keychain=False, timeout_sec=3.0)

        def _notify(
            severity: str,
            event: str,
            title: str,
            body: str,
            *,
            dedupe_key: str,
            cooldown_sec: float = 300.0,
            details: dict[str, Any] | None = None,
            sync: bool = False,
        ) -> None:
            if smoke_test or not alert_cfg.configured:
                return
            fn = emit_alert if sync else emit_alert_async
            fn(
                severity=severity,
                event=event,
                title=title,
                body=body,
                details=details,
                dedupe_key=dedupe_key,
                cooldown_sec=cooldown_sec,
                state_path=runtime / "alerts-state.json",
                config=alert_cfg,
            )

        halt_reason = _emergency_halt_reason(runtime)
        if halt_reason is not None:
            stop_reason = halt_reason
            update_status("stopped")
            _safe_print(f"recorder: {halt_reason}; refusing startup", err=True)
            _notify(
                "CRITICAL",
                "recorder_halted",
                "Market recorder refused to start",
                "Emergency halt is active — clear the halt flag before restarting.",
                details={"stop_reason": halt_reason},
                dedupe_key=f"recorder_halted:{datetime.now(IST).strftime('%Y-%m-%d')}",
                cooldown_sec=900.0,
                sync=True,
            )
            return 0

        # Publish "starting" heartbeat BEFORE catalog/shard recovery so detached launcher does not
        # kill a legitimately recovering supervisor when indexing large multi-day archives.
        update_status("starting")
        recorder = MarketRecorder(root)
        if recorder.quarantined_catalog_path is not None:
            _safe_print(
                f"recorder: quarantined_corrupt_catalog path={recorder.quarantined_catalog_path.name}",
                err=True,
            )
        # Also recover a previous day's finalized shards after an overnight crash.
        for directory in sorted(root.glob("date=*")):
            if directory.is_dir():
                try:
                    indexed += recorder.index_native_shards(directory.name[5:], time.time_ns())
                except Exception:
                    _safe_print(f"recorder: startup_index_failed date={directory.name[5:]}; continuing", err=True)
        client = UpstoxV3Client()
        _safe_print("recorder: read_only_supervisor_started")
        while not stopped and (duration_sec == 0 or time.monotonic() - start < duration_sec):
            halt_reason = _emergency_halt_reason(runtime)
            if halt_reason is not None:
                stop_reason = halt_reason
                _safe_print(f"recorder: {halt_reason}; stopping", err=True)
                _notify(
                    "CRITICAL",
                    "recorder_halted",
                    "Market recorder halted",
                    "Stopped immediately because the emergency halt flag was set.",
                    details={"stop_reason": halt_reason},
                    dedupe_key=f"recorder_halted_run:{datetime.now(IST).strftime('%Y-%m-%d')}",
                    cooldown_sec=300.0,
                    sync=True,
                )
                break
            if time.monotonic() >= next_resource_check:
                limit_reason = capture_limit_reason(root, initial_bytes, max_capture_mb)
                next_resource_check = time.monotonic() + 5
                if limit_reason:
                    stop_reason = limit_reason
                    exit_code = 2
                    _safe_print(f"recorder: {limit_reason}", err=True)
                    _notify(
                        "CRITICAL",
                        "recorder_capture_limit",
                        "Market recorder stopped (disk limit)",
                        "Stopped recording to protect VM disk space.",
                        details={"stop_reason": limit_reason},
                        dedupe_key=f"recorder_capture_limit:{datetime.now(IST).strftime('%Y-%m-%d')}",
                        cooldown_sec=300.0,
                        sync=True,
                    )
                    break
            now = datetime.now(IST)
            today = now.strftime("%Y-%m-%d")
            if not smoke_test and not in_session(now):
                update_status("waiting_for_session")
                had_child = child is not None
                stop_child(child)
                child = None
                market_confirmed_open = False
                if day and had_child:
                    try:
                        indexed += recorder.index_native_shards(day, time.time_ns())
                    except Exception:
                        _safe_print("recorder: post_session_index_failed; continuing", err=True)
                # Pre-warm contracts, equity universe, and base keys before 09:15 IST open.
                if in_prewarm_window(now) and today != day and time.monotonic() >= next_retry:
                    try:
                        sticky_option_keys.clear()
                        sensex_sticky_option_keys.clear()
                        sensex_registry = None
                        sensex_nearest = ""
                        sensex_degraded = False
                        sensex_failures = 0
                        sensex_next_retry = 0.0
                        child_restarts = 0
                        next_child_restart = 0.0
                        last_child_exit_code = None
                        registry, nearest = prepare_day(client, policy, today, top_equities)
                        equities_degraded = bool(getattr(registry, "equities_degraded", False))
                        day = today
                        recorder.write_instruments_meta(registry.all_instruments(), today)
                        if sensex_enabled:
                            try:
                                sensex_registry, sensex_nearest, _ = prepare_sensex_day(client, today)
                                recorder.write_instruments_meta(sensex_registry.all_instruments(), today)
                                sensex_degraded = False
                            except Exception:
                                sensex_registry = None
                                sensex_nearest = ""
                                sensex_degraded = True
                                _safe_print("recorder: sensex_prewarm_degraded; continuing nifty", err=True)
                        carried_ids = load_active_carried_leg_ids(wal_root, today)
                        base_mapping = select_keys(
                            registry,
                            None,
                            extra_registries=[sensex_registry] if sensex_registry is not None else None,
                            include_sensex=sensex_enabled,
                            pinned_instrument_ids=carried_ids,
                        )
                        write_keys(keys_path, base_mapping)
                        failures = 0
                        next_retry = 0.0
                        _safe_print(
                            f"recorder: prewarmed date={today} expiry={nearest}"
                            f" sensex_expiry={sensex_nearest or 'none'} equities_degraded={equities_degraded}"
                        )
                    except Exception:
                        failures += 1
                        next_retry = time.monotonic() + min(30, 2 ** min(failures, 5))
                        _safe_print("recorder: prewarm_failed; retrying", err=True)
                        if failures in (3, 10, 30):
                            _notify(
                                "WARNING",
                                "recorder_prewarm_failed",
                                f"Morning pre-warm failing ({today})",
                                "Check Upstox token expiry or API connectivity before 9:15 AM IST open.",
                                dedupe_key=f"recorder_prewarm_failed:{today}:{failures}",
                                cooldown_sec=900.0,
                                details={"date": today, "consecutive_failures": failures},
                            )
                time.sleep(0.2 if in_opening_transition(now) else 1.0)
                continue

            minute = int(now.timestamp()) // 60
            if child is not None and child.poll() is not None:
                rc = child.returncode
                stop_child(child)
                child = None
                last_child_exit_code = rc
                if smoke_test:
                    exit_code = rc or 1
                    stop_reason = "native_feed_stopped"
                    _safe_print(f"recorder: native_feed_stopped rc={rc}", err=True)
                    break
                try:
                    indexed += recorder.index_native_shards(today, time.time_ns())
                except Exception:
                    _safe_print("recorder: child_exit_index_failed; continuing", err=True)
                child_restarts += 1
                _safe_print(
                    f"recorder: native_feed_exited rc={rc} restarts={child_restarts}/{MAX_CHILD_RESTARTS_PER_SESSION}",
                    err=True,
                )
                if child_restarts > MAX_CHILD_RESTARTS_PER_SESSION:
                    exit_code = rc or 1
                    stop_reason = "native_feed_restart_limit_reached"
                    _safe_print("recorder: native_feed_restart_limit_reached; stopping", err=True)
                    _notify(
                        "CRITICAL",
                        "recorder_restart_limit",
                        f"Live data feed stopped ({today})",
                        f"The live feed crashed {child_restarts} times and hit the restart limit. Recording is paused.",
                        dedupe_key=f"recorder_restart_limit:{today}",
                        cooldown_sec=300.0,
                        details={"date": today, "exit_code": rc, "restarts": child_restarts},
                        sync=True,
                    )
                    break
                if child_restarts in (1, 3, 5):
                    _notify(
                        "WARNING",
                        "recorder_child_restarted",
                        f"Live data feed restarting ({today})",
                        f"Feed disconnected unexpectedly — restarting automatically (attempt {child_restarts} of {MAX_CHILD_RESTARTS_PER_SESSION}).",
                        dedupe_key=f"recorder_child_restarted:{today}:{child_restarts}",
                        cooldown_sec=300.0,
                        details={"date": today, "exit_code": rc, "restarts": child_restarts},
                    )
                delay = CHILD_RESTART_BACKOFF_SEC[
                    min(child_restarts - 1, len(CHILD_RESTART_BACKOFF_SEC) - 1)
                ]
                next_child_restart = time.monotonic() + delay
                update_status("restarting_native_feed")

            if minute != last_minute and time.monotonic() >= next_retry:
                try:
                    if not smoke_test:
                        ms_payload = client.market_status("NSE")
                        if not market_open(ms_payload):
                            if child is not None and child.poll() is None:
                                if market_confirmed_closed(ms_payload):
                                    update_status("waiting_for_market_status")
                                    stop_child(child)
                                    child = None
                                    market_confirmed_open = False
                                    try:
                                        indexed += recorder.index_native_shards(today, time.time_ns())
                                    except Exception:
                                        _safe_print("recorder: market_closed_index_failed; continuing", err=True)
                                    last_minute = minute
                                    time.sleep(0.2)
                                    continue
                                # Missing/empty/unknown status while native feed is healthy inside session:
                                # keep child alive and mark REST status degraded.
                                failures += 1
                                next_retry = time.monotonic() + min(60, 2 ** min(failures, 6))
                                update_status("collecting_rest_degraded")
                                _safe_print("recorder: market_status_degraded; keeping native feed alive", err=True)
                                time.sleep(0.2)
                                continue
                            market_confirmed_open = False
                            update_status("waiting_for_market_status")
                            try:
                                indexed += recorder.index_native_shards(today, time.time_ns())
                            except Exception:
                                _safe_print("recorder: market_closed_index_failed; continuing", err=True)
                            if in_opening_transition(now):
                                # Poll every 2 seconds during 09:14:30-09:20:00 IST opening transition.
                                next_retry = time.monotonic() + 2.0
                            else:
                                last_minute = minute
                            time.sleep(0.2)
                            continue
                        market_confirmed_open = True
                    else:
                        market_confirmed_open = True

                    if today != day or registry is None or not nearest:
                        stop_child(child)
                        child = None
                        keys_path.unlink(missing_ok=True)
                        sticky_option_keys.clear()
                        sensex_sticky_option_keys.clear()
                        sensex_registry = None
                        sensex_nearest = ""
                        sensex_degraded = False
                        sensex_failures = 0
                        sensex_next_retry = 0.0
                        child_restarts = 0
                        next_child_restart = 0.0
                        last_child_exit_code = None
                        registry, nearest = prepare_day(client, policy, today, top_equities)
                        equities_degraded = bool(getattr(registry, "equities_degraded", False))
                        day = today

                    # Launch native WebSocket capture IMMEDIATELY on confirmed open using pre-warmed
                    # base keys BEFORE option-chain REST, so slow REST never delays the first tick.
                    if (
                        not smoke_test
                        and child is None
                        and time.monotonic() >= next_child_restart
                        and registry is not None
                    ):
                        if not keys_path.is_file():
                            carried_ids = load_active_carried_leg_ids(wal_root, today)
                            base_mapping = select_keys(
                                registry,
                                None,
                                extra_registries=[sensex_registry] if sensex_registry is not None else None,
                                include_sensex=sensex_enabled,
                                pinned_instrument_ids=carried_ids,
                            )
                            if base_mapping:
                                recorder.write_instruments_meta(registry.all_instruments(), today)
                                write_keys(keys_path, base_mapping)
                        if keys_path.is_file() and in_session(datetime.now(IST)) and not stopped:
                            child = _spawn_native_child()
                            update_status("collecting")

                    # Pass ts_event_ns=None so snapshot is stamped strictly AFTER HTTP receipt.
                    chain_unavailable = False
                    snap = None
                    try:
                        snap, _ = client.fetch_option_chain(
                            NIFTY_KEY, "NIFTY", nearest, None, registry=registry, atm_window_strikes=NIFTY_ATM_WINDOW_STRIKES
                        )
                        if not snap.strikes or snap.spot_price <= 0 or snap.expiry != nearest:
                            chain_unavailable = True
                    except Exception as exc:
                        if "HTTP 404" in str(exc):
                            chain_unavailable = True
                        else:
                            raise

                    if chain_unavailable or _snapshot_needs_contract_refresh(registry, snap, nearest, client):
                        # Refresh contracts once on empty/404 or key/expiry mismatch.
                        registry, nearest, available_expiries = _refresh_contracts_for_session(
                            client, registry, today, nearest, require_next_expiry=False
                        )
                        equities_degraded = bool(getattr(registry, "equities_degraded", equities_degraded))
                        _prune_sticky_option_keys(sticky_option_keys, registry, nearest)
                        refetch_unavailable = False
                        try:
                            snap, _ = client.fetch_option_chain(
                                NIFTY_KEY, "NIFTY", nearest, None, registry=registry, atm_window_strikes=NIFTY_ATM_WINDOW_STRIKES
                            )
                            if not snap.strikes or snap.spot_price <= 0 or snap.expiry != nearest:
                                refetch_unavailable = True
                        except Exception as exc:
                            if "HTTP 404" in str(exc):
                                refetch_unavailable = True
                            else:
                                raise
                        if refetch_unavailable:
                            # Switch to next listed expiry only when current expiry is genuinely unavailable.
                            later = [exp for exp in available_expiries if exp > nearest]
                            if later:
                                registry, nearest, _ = _refresh_contracts_for_session(
                                    client, registry, today, nearest, require_next_expiry=True
                                )
                                _prune_sticky_option_keys(sticky_option_keys, registry, nearest)
                                snap, _ = client.fetch_option_chain(
                                    NIFTY_KEY, "NIFTY", nearest, None, registry=registry, atm_window_strikes=NIFTY_ATM_WINDOW_STRIKES
                                )

                    if snap is None:
                        raise RuntimeError("empty_chain_or_metadata")
                    carried_ids = load_active_carried_leg_ids(wal_root, today)
                    snap_mapping = select_keys(registry, snap, include_sensex=sensex_enabled)
                    option_keys = [cid for cid in snap_mapping.values() if ":OPT:" in cid]
                    if not snap.strikes or snap.spot_price <= 0 or not option_keys:
                        raise RuntimeError("empty_chain_or_metadata")
                    current_mapping = select_keys(
                        registry,
                        snap,
                        include_sensex=sensex_enabled,
                        pinned_instrument_ids=carried_ids,
                    )

                    # Fail-isolated BSE SENSEX option chain capture (never interrupts NIFTY on error/holiday).
                    sensex_snap = None
                    sensex_current_mapping: dict[str, str] = {}
                    if sensex_enabled and time.monotonic() >= sensex_next_retry:
                        try:
                            if sensex_registry is None or not sensex_nearest:
                                sensex_registry, sensex_nearest, _ = prepare_sensex_day(client, today)
                            sx_unavailable = False
                            try:
                                sensex_snap, _ = client.fetch_option_chain(
                                    SENSEX_KEY,
                                    "SENSEX",
                                    sensex_nearest,
                                    None,
                                    registry=sensex_registry,
                                    atm_window_strikes=SENSEX_ATM_WINDOW_STRIKES,
                                )
                                if (
                                    not sensex_snap.strikes
                                    or sensex_snap.spot_price <= 0
                                    or sensex_snap.expiry != sensex_nearest
                                ):
                                    sx_unavailable = True
                            except Exception as exc:
                                if "HTTP 404" in str(exc):
                                    sx_unavailable = True
                                else:
                                    raise

                            if sx_unavailable or _snapshot_needs_contract_refresh(
                                sensex_registry, sensex_snap, sensex_nearest, client
                            ):
                                sensex_registry, sensex_nearest, sx_expiries = prepare_sensex_day(
                                    client, today, current_expiry=sensex_nearest, require_next_expiry=False
                                )
                                _prune_sticky_option_keys(
                                    sensex_sticky_option_keys, sensex_registry, sensex_nearest
                                )
                                sx_refetch_unavail = False
                                try:
                                    sensex_snap, _ = client.fetch_option_chain(
                                        SENSEX_KEY,
                                        "SENSEX",
                                        sensex_nearest,
                                        None,
                                        registry=sensex_registry,
                                        atm_window_strikes=SENSEX_ATM_WINDOW_STRIKES,
                                    )
                                    if (
                                        not sensex_snap.strikes
                                        or sensex_snap.spot_price <= 0
                                        or sensex_snap.expiry != sensex_nearest
                                    ):
                                        sx_refetch_unavail = True
                                except Exception as exc:
                                    if "HTTP 404" in str(exc):
                                        sx_refetch_unavail = True
                                    else:
                                        raise
                                if sx_refetch_unavail:
                                    sx_later = [exp for exp in sx_expiries if exp > sensex_nearest]
                                    if sx_later:
                                        sensex_registry, sensex_nearest, _ = prepare_sensex_day(
                                            client,
                                            today,
                                            current_expiry=sensex_nearest,
                                            require_next_expiry=True,
                                        )
                                        _prune_sticky_option_keys(
                                            sensex_sticky_option_keys, sensex_registry, sensex_nearest
                                        )
                                        sensex_snap, _ = client.fetch_option_chain(
                                            SENSEX_KEY,
                                            "SENSEX",
                                            sensex_nearest,
                                            None,
                                            registry=sensex_registry,
                                            atm_window_strikes=SENSEX_ATM_WINDOW_STRIKES,
                                        )

                            if sensex_snap is not None and sensex_snap.strikes and sensex_snap.spot_price > 0:
                                sx_ids = {
                                    cid
                                    for strike in sensex_snap.strikes
                                    for cid in (strike.call_id, strike.put_id)
                                    if cid
                                }
                                sx_snap_mapped = 0
                                for inst in sensex_registry.all_instruments():
                                    if inst.upstox_key and inst.canonical_id in sx_ids:
                                        sensex_current_mapping[inst.upstox_key] = inst.canonical_id
                                        sx_snap_mapped += 1
                                if sx_snap_mapped > 0:
                                    sensex_degraded = False
                                    sensex_failures = 0
                                    sensex_next_retry = 0.0
                                else:
                                    sensex_snap = None
                                    sensex_degraded = True
                                    sensex_failures += 1
                                    sensex_next_retry = time.monotonic() + min(300.0, 60.0 * (2 ** min(sensex_failures - 1, 3)))
                            else:
                                sensex_snap = None
                                sensex_degraded = True
                                sensex_failures += 1
                                sensex_next_retry = time.monotonic() + min(300.0, 60.0 * (2 ** min(sensex_failures - 1, 3)))
                        except Exception:
                            sensex_snap = None
                            sensex_degraded = True
                            sensex_failures += 1
                            sensex_next_retry = time.monotonic() + min(300.0, 60.0 * (2 ** min(sensex_failures - 1, 3)))
                            _safe_print("recorder: sensex_refresh_failed; continuing nifty", err=True)

                    # Re-check session + stop_flag AFTER slow REST returns before publishing or spawning.
                    post_now = datetime.now(IST)
                    if stopped or _emergency_halt_reason(runtime) is not None:
                        continue
                    if not smoke_test and not in_session(post_now):
                        stop_child(child)
                        child = None
                        market_confirmed_open = False
                        continue

                    # Retain a bounded session-sticky union of subscribed option strikes through close
                    # so protective wings entered earlier are never unsubscribed when spot moves.
                    for k, cid in current_mapping.items():
                        if ":OPT:" in cid:
                            if (
                                k in sticky_option_keys
                                or len(sticky_option_keys) < MAX_PER_UNDERLYING_STICKY_OPTION_KEYS
                            ):
                                sticky_option_keys[k] = cid
                    _prune_sticky_option_keys(sticky_option_keys, registry, nearest)
                    mapping = dict(current_mapping)
                    mapping.update(sticky_option_keys)

                    if sensex_enabled:
                        if sensex_registry is not None and carried_ids:
                            for inst in sensex_registry.all_instruments():
                                if inst.upstox_key and inst.canonical_id in carried_ids:
                                    sensex_current_mapping[inst.upstox_key] = inst.canonical_id
                        for k, cid in sensex_current_mapping.items():
                            if ":OPT:" in cid:
                                if (
                                    k in sensex_sticky_option_keys
                                    or len(sensex_sticky_option_keys) < MAX_PER_UNDERLYING_STICKY_OPTION_KEYS
                                ):
                                    sensex_sticky_option_keys[k] = cid
                        if sensex_registry is not None and sensex_nearest:
                            _prune_sticky_option_keys(
                                sensex_sticky_option_keys, sensex_registry, sensex_nearest
                            )
                        mapping.update(sensex_current_mapping)
                        mapping.update(sensex_sticky_option_keys)

                    receipt_ns = snap.ts_event_ns if snap.ts_event_ns > 0 else time.time_ns()
                    receipt_minute = receipt_ns // 60_000_000_000
                    receipt_day = ns_to_ist_date(receipt_ns)

                    recorder.write_instruments_meta(registry.all_instruments(), receipt_day)
                    recorder.write_snapshot_shard(snap)
                    write_keys(keys_path, mapping)
                    snapshots += 1
                    if sensex_registry is not None and sensex_snap is not None:
                        try:
                            sx_receipt_ns = (
                                sensex_snap.ts_event_ns if sensex_snap.ts_event_ns > 0 else receipt_ns
                            )
                            sx_receipt_day = ns_to_ist_date(sx_receipt_ns)
                            recorder.write_instruments_meta(
                                sensex_registry.all_instruments(), sx_receipt_day
                            )
                            recorder.write_snapshot_shard(sensex_snap)
                            sensex_snapshots += 1
                        except Exception:
                            sensex_degraded = True
                            _safe_print("recorder: sensex_persist_failed; continuing nifty", err=True)
                    try:
                        indexed += recorder.index_native_shards(receipt_day, time.time_ns())
                    except Exception:
                        _safe_print("recorder: catalog_index_failed; continuing", err=True)

                    if child is None and time.monotonic() >= next_child_restart:
                        child = _spawn_native_child()
                    last_minute = max(minute, receipt_minute)
                    failures = 0
                    update_status("collecting")
                    sx_msg = (
                        f" sensex_expiry={sensex_nearest or 'none'} sensex_snapshots={sensex_snapshots}"
                        if sensex_enabled
                        else ""
                    )
                    _safe_print(
                        f"recorder: date={receipt_day} expiry={nearest} instruments={len(mapping)}"
                        f" snapshots={snapshots}{sx_msg}"
                    )
                except Exception:
                    # Exception text from dependencies may contain credentials/URLs.
                    # Keep healthy native WebSocket capture running on its last verified subscription.
                    failures += 1
                    next_retry = time.monotonic() + min(60, 2 ** min(failures, 6))
                    if child is not None and child.poll() is None:
                        update_status("collecting_rest_degraded")
                        _safe_print("recorder: rest_refresh_failed; keeping native feed alive", err=True)
                    else:
                        update_status("retrying_rest")
                        _safe_print("recorder: rest_refresh_failed; retrying", err=True)
                    if not smoke_test and failures in (3, 10, 30):
                        _notify(
                            "WARNING",
                            "recorder_rest_failed",
                            f"Upstox data refresh failing ({today})",
                            "Repeated API errors — Upstox token may have expired or network is down.",
                            dedupe_key=f"recorder_rest_failed:{today}:{failures}",
                            cooldown_sec=900.0,
                            details={
                                "date": today,
                                "consecutive_failures": failures,
                                "ws_alive": bool(child is not None and child.poll() is None),
                            },
                        )
                    if smoke_test:
                        stop_child(child)
                        child = None
                        exit_code = 1
                        stop_reason = "rest_refresh_failed"
                        break

            # Restart a previously exited child once its bounded backoff expires during an open session.
            if (
                child is None
                and market_confirmed_open
                and day == today
                and keys_path.is_file()
                and time.monotonic() >= next_child_restart
            ):
                spawned = _spawn_native_child()
                if spawned is not None:
                    child = spawned
                    update_status("collecting")
                    _safe_print(f"recorder: native_feed_started restarts={child_restarts}")

            time.sleep(0.2)

        if not stop_reason:
            if stopped:
                stop_reason = "signal_stop"
            elif duration_sec > 0 and time.monotonic() - start >= duration_sec:
                stop_reason = "duration_elapsed"
            else:
                stop_reason = "duration_or_requested_stop"
    except Exception:
        if not stop_reason:
            stop_reason = "supervisor_error"
        if exit_code == 0:
            exit_code = 1
        raise
    finally:
        had_running_child = child is not None and child.poll() is None
        stop_child(child)
        if child is not None and child.returncode and not had_running_child and exit_code == 0:
            exit_code = 1
        if day and recorder is not None:
            try:
                indexed += recorder.index_native_shards(day, time.time_ns())
            except Exception:
                _safe_print("recorder: shutdown_index_failed; continuing", err=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        keys_path.unlink(missing_ok=True)
        if not stop_reason:
            stop_reason = "duration_or_requested_stop"
        update_status("stopped")
        lock.close()
    _safe_print(json.dumps({"mode": "read_only_collection", "smoke_test": smoke_test,
                            "snapshots": snapshots, "sensex_snapshots": sensex_snapshots,
                            "sensex_degraded": sensex_degraded,
                            "shards_indexed": indexed,
                            "archive_root": str(root), "exit_code": exit_code,
                            "captured_bytes": max(0, archive_bytes(root) - initial_bytes),
                            "equities_degraded": equities_degraded,
                            "child_restarts": child_restarts,
                            "stop_reason": stop_reason}))
    return exit_code
