"""One-command post-session audit & durable F&O VRP paper replay workflow.

After each live NSE session recorded by `record-daemon` (25 Nov 2026 onward),
run one command:

    PYTHONPATH=src python3 -m daytrader.cli post-session-audit --date 2026-11-25

This atomically:
  1. Inspects `data/runtime/feed-daemon-status.json` (read-only) for recorder health.
  2. Updates `fno_calibration.py` (`data/research/index-fno-calibration-audit.json`)
     to track progress toward the >=5 full live option-chain session gate.
  3. Updates `friction.py` (`data/research/friction-audit.json`) for equity spread coverage.
  4. Replays the captured session's real NIFTY option ticks & chains through the durable
     SQLite WAL Rust `paper-session` + `paper-session-verify` (`NiftyVrpIronCondorStrategy`)
     and reports Gross P&L, Slippage Drag (already in Gross), 2026 Statutory/Brokerage Fees,
     Net P&L, Reconciliation status, and Flatness separately.

Strictly paper-only (`live_execution_enabled = false`); never edits `config/policy.json`.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import zlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.data.backfill import atomic_json
from daytrader.domain.costs import resolve_policy_fee_profile
from daytrader.engine_cli import resolve_engine_cli
from daytrader.research.archive_scan_cache import (
    day_dir_fingerprint,
    load_or_scan_archive_day,
)
from daytrader.research.fno_calibration import (
    calibrate_option_archive,
    calibrate_option_archive_from_day_scans,
)
from daytrader.research.forward_paper import (
    _is_valid_iso_date,
    default_vrp_condor_config,
    export_causal_india_vix_closes,
    export_causal_nifty_closes,
    load_causal_india_vix_prior,
    load_causal_nifty_priors,
    prepare_archived_fno_day_streaming,
    prune_journal_scratch_files,
    replay_archived_fno_day_through_journal,
    sha256_bytes,
    vrp_v2_0dte_condor_config,
    vrp_v3_smart_0dte_condor_config,
    vrp_v4_kotak_smart_all_dte_condor_config,
)
from daytrader.research.friction import (
    audit_archive as audit_equity_friction,
    audit_archive_from_day_scans as audit_equity_friction_from_day_scans,
)
from daytrader.research.pre_market_regime import (
    load_pre_market_regime,
)


def _atomic_copy_file(src: Path, dst: Path, *, executable: bool = False) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    src_mode = src.stat().st_mode & 0o777
    target_mode = (src_mode | 0o111) if executable else src_mode
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dst.name}.", suffix=".tmp", dir=str(dst.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as out_fh, src.open("rb") as in_fh:
            shutil.copyfileobj(in_fh, out_fh)
            out_fh.flush()
            os.fchmod(out_fh.fileno(), target_mode)
            os.fsync(out_fh.fileno())
        os.replace(tmp, dst)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _is_nifty_option_chain_shard(path: Path) -> bool:
    name = path.name
    return (
        name.endswith((".jsonl", ".jsonl.gz"))
        and "option_chain" in name
        and not name.startswith("sensex_option_chain")
    )


def _is_sensex_option_chain_shard(path: Path) -> bool:
    name = path.name
    return name.endswith((".jsonl", ".jsonl.gz")) and name.startswith("sensex_option_chain")


def _resolve_latest_option_day(archive_root: Path) -> Optional[str]:
    days = []
    for d in sorted(archive_root.glob("date=*")):
        if not d.is_dir():
            continue
        day = d.name[5:]
        if not _is_valid_iso_date(day):
            continue
        if _day_has_option_chains(d):
            days.append(day)
    return days[-1] if days else None


def _day_has_option_chains(day_dir: Path) -> bool:
    return day_dir.is_dir() and any(
        _is_nifty_option_chain_shard(p) for p in day_dir.glob("*option_chain*.jsonl*")
    )


def _day_has_sensex_option_chains(day_dir: Path) -> bool:
    if not day_dir.is_dir():
        return False
    return any(
        _is_sensex_option_chain_shard(p) for p in day_dir.glob("sensex_option_chain*.jsonl*")
    )


def _day_is_sensex_expiry(day_dir: Path, trade_date: str) -> bool:
    if not day_dir.is_dir():
        return False
    sx_paths = [
        p
        for p in sorted(day_dir.glob("sensex_option_chain*.jsonl*"))
        if _is_sensex_option_chain_shard(p)
    ]
    if not sx_paths:
        return False
    import gzip

    # Probe boundary shards first (O(1) on normal sessions), then fall back only if boundary shards are unreadable.
    probe_order = [sx_paths[0]]
    if len(sx_paths) > 1:
        probe_order.append(sx_paths[-1])
    seen_probe = set(probe_order)
    probe_order.extend(p for p in sx_paths if p not in seen_probe)

    observed_valid_shards = 0
    for path in probe_order:
        opener = gzip.open if path.suffix == ".gz" else open
        try:
            with opener(path, "rt", encoding="utf-8") as fh:
                shard_valid = False
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    obj = json.loads(line)
                    p = obj.get("payload") if isinstance(obj, dict) else None
                    if (
                        isinstance(p, dict)
                        and str(p.get("underlying") or "").strip().upper() == "SENSEX"
                    ):
                        exp = str(p.get("expiry") or "").strip()
                        if exp:
                            shard_valid = True
                            if exp == trade_date:
                                return True
                if shard_valid:
                    observed_valid_shards += 1
                    # Once both first and last valid SENSEX shards report non-expiry dates, stop scanning.
                    if observed_valid_shards >= 2 or len(sx_paths) == 1:
                        return False
        except (OSError, EOFError, UnicodeDecodeError, json.JSONDecodeError, zlib.error):
            continue
    return False


def _load_causal_sensex_prior_close(
    prior_roots: Sequence[Path],
    before_date: str,
) -> Tuple[Optional[float], Optional[str]]:
    """Load the latest archived regular-session BSE:IDX:SENSEX close strictly before `before_date`."""
    import gzip
    import math

    day_dirs_by_date: Dict[str, List[Path]] = {}
    for root in prior_roots:
        if not root.is_dir():
            continue
        for d in sorted(root.glob("date=*")):
            if not d.is_dir():
                continue
            day = d.name[5:]
            if _is_valid_iso_date(day) and day < before_date:
                day_dirs_by_date.setdefault(day, []).append(d)

    for day in sorted(day_dirs_by_date.keys(), reverse=True):
        best_tick: Optional[Tuple[int, float]] = None
        best_chain: Optional[Tuple[int, float]] = None
        for d in day_dirs_by_date[day]:
            for path in sorted(d.glob("ws_ticks-*.jsonl*")):
                if not path.name.endswith((".jsonl", ".jsonl.gz")):
                    continue
                opener = gzip.open if path.suffix == ".gz" else open
                shard_best: Optional[Tuple[int, float]] = None
                shard_ok = True
                try:
                    with opener(path, "rt", encoding="utf-8") as fh:
                        for line in fh:
                            line = line.strip()
                            if not line:
                                continue
                            obj = json.loads(line)
                            if not isinstance(obj, dict) or obj.get("event_type") != "TickEvent":
                                continue
                            p = obj.get("payload")
                            if not isinstance(p, dict) or p.get("instrument_id") != "BSE:IDX:SENSEX":
                                continue
                            ts = p.get("ts_event_ns")
                            ltp = p.get("ltp")
                            if not isinstance(ts, int) or isinstance(ts, bool):
                                shard_ok = False
                                break
                            if not isinstance(ltp, (int, float)) or isinstance(ltp, bool):
                                continue
                            ltp_f = float(ltp)
                            if not math.isfinite(ltp_f) or ltp_f <= 0.0:
                                continue
                            try:
                                dt_ist = datetime.fromtimestamp(ts // 1_000_000_000, tz=IST)
                            except (ValueError, OverflowError, OSError):
                                continue
                            hm = dt_ist.hour * 60 + dt_ist.minute
                            if dt_ist.strftime("%Y-%m-%d") != day or hm < (9 * 60 + 15) or hm > (15 * 60 + 30):
                                continue
                            if hm == 15 * 60 + 30 and dt_ist.second > 0:
                                continue
                            if shard_best is None or ts >= shard_best[0]:
                                shard_best = (ts, ltp_f)
                except (OSError, EOFError, UnicodeDecodeError, json.JSONDecodeError, zlib.error):
                    shard_ok = False
                if shard_ok and shard_best is not None:
                    if best_tick is None or shard_best[0] >= best_tick[0]:
                        best_tick = shard_best

            if best_tick is None:
                for path in sorted(d.glob("sensex_option_chain*.jsonl*")):
                    if not _is_sensex_option_chain_shard(path):
                        continue
                    opener = gzip.open if path.suffix == ".gz" else open
                    shard_best = None
                    shard_ok = True
                    try:
                        with opener(path, "rt", encoding="utf-8") as fh:
                            for line in fh:
                                line = line.strip()
                                if not line:
                                    continue
                                obj = json.loads(line)
                                if not isinstance(obj, dict) or obj.get("event_type") != "OptionChainSnapshotEvent":
                                    continue
                                p = obj.get("payload")
                                if not isinstance(p, dict) or str(p.get("underlying") or "").strip().upper() != "SENSEX":
                                    continue
                                ts = p.get("ts_event_ns")
                                sp = p.get("spot_price")
                                if not isinstance(ts, int) or isinstance(ts, bool):
                                    shard_ok = False
                                    break
                                if not isinstance(sp, (int, float)) or isinstance(sp, bool):
                                    continue
                                sp_f = float(sp)
                                if not math.isfinite(sp_f) or sp_f <= 0.0:
                                    continue
                                try:
                                    dt_ist = datetime.fromtimestamp(ts // 1_000_000_000, tz=IST)
                                except (ValueError, OverflowError, OSError):
                                    continue
                                hm = dt_ist.hour * 60 + dt_ist.minute
                                if dt_ist.strftime("%Y-%m-%d") != day or hm < (9 * 60 + 15) or hm > (15 * 60 + 30):
                                    continue
                                if hm == 15 * 60 + 30 and dt_ist.second > 0:
                                    continue
                                if shard_best is None or ts >= shard_best[0]:
                                    shard_best = (ts, sp_f)
                    except (OSError, EOFError, UnicodeDecodeError, json.JSONDecodeError, zlib.error):
                        shard_ok = False
                    if shard_ok and shard_best is not None:
                        if best_chain is None or shard_best[0] >= best_chain[0]:
                            best_chain = shard_best

        chosen = best_tick or best_chain
        if chosen is not None:
            return chosen[1], day
    return None, None


def _resolve_sensex_chained_nrml_entry_date(
    archive_root: Path,
    trade_date: str,
    day_dir: Path,
    *,
    enable_chained_nrml: bool = True,
) -> Optional[str]:
    """Auto-detect BSE SENSEX 0-DTE expiry day with an archived 1-DTE SENSEX predecessor."""
    if not enable_chained_nrml:
        return None
    if not _day_has_sensex_option_chains(day_dir) or not _day_is_sensex_expiry(day_dir, trade_date):
        return None
    prev_date = (datetime.strptime(trade_date, "%Y-%m-%d").date() - timedelta(days=1)).isoformat()
    prev_dir = archive_root / f"date={prev_date}"
    if not _day_has_sensex_option_chains(prev_dir):
        return None
    return prev_date


def _resolve_chained_nrml_entry_date(
    archive_root: Path,
    trade_date: str,
    today_instruments: List[Dict[str, Any]],
    *,
    chain_from: Optional[str] = None,
    enable_chained_nrml: bool = True,
) -> Optional[str]:
    """Resolve the 1-DTE entry date for a 2-day chained NRML (`1-DTE -> 0-DTE`) replay."""
    if not enable_chained_nrml:
        return None
    if chain_from is not None:
        if not _is_valid_iso_date(chain_from):
            raise ValueError(f"Invalid --chain-from date: {chain_from!r}")
        if chain_from >= trade_date:
            raise ValueError(f"--chain-from ({chain_from}) must be strictly before --date ({trade_date})")
        prev_dir = archive_root / f"date={chain_from}"
        if not _day_has_option_chains(prev_dir):
            raise FileNotFoundError(f"Chained NRML entry archive directory missing option chains: {prev_dir}")
        return chain_from

    # Auto-detect 0-DTE expiry day with an archived 1-DTE predecessor (exact 1 calendar day prior).
    is_expiry_day = any(
        str(inst.get("expiry", "")) == trade_date
        or str(inst.get("canonical_id", "")).startswith(f"NFO:OPT:NIFTY:{trade_date}:")
        for inst in today_instruments
    )
    if not is_expiry_day:
        return None
    prev_date = (datetime.strptime(trade_date, "%Y-%m-%d").date() - timedelta(days=1)).isoformat()
    prev_dir = archive_root / f"date={prev_date}"
    if not _day_has_option_chains(prev_dir):
        return None
    return prev_date


def _write_fast_variant_spec(
    staged_dir: Path,
    *,
    session_id: str,
    trade_date: str,
    engine_sha256: str,
    policy: Dict[str, Any],
    rust_instruments: List[Dict[str, Any]],
    vrp_cfg: Dict[str, Any],
    seed: int = 42,
    spec_filename: Optional[str] = None,
) -> Path:
    y, m, d = (int(x) for x in trade_date.split("-"))
    start_ns = ist_datetime_to_ns(datetime(y, m, d, 9, 15, 0, tzinfo=IST))
    strategy_spec = {"kind": "nifty_vrp_iron_condor", "config": vrp_cfg}
    model_sha = sha256_bytes(json.dumps(strategy_spec, sort_keys=True).encode("utf-8"))
    spec = {
        "version": 1,
        "session_id": session_id,
        "purpose": "forward_research",
        "start_ns": start_ns,
        "seed": seed,
        "engine_sha256": engine_sha256,
        "model_sha256": model_sha,
        "policy": policy,
        "instruments": rust_instruments,
        "market_mode": "tick_quotes",
        "strategy": strategy_spec,
    }
    staged_dir.mkdir(parents=True, exist_ok=True)
    spec_path = staged_dir / (spec_filename or f"spec-fno-{trade_date}.json")
    spec_path.write_text(json.dumps(spec, indent=2, sort_keys=True), encoding="utf-8")
    return spec_path


def _check_replay_closure_or_warn(
    sid: str,
    vr: Dict[str, Any],
    warnings: List[str],
    *,
    label: str = "replay",
) -> None:
    """Validate replay closure: raise only if a flat book failed to close; otherwise record honest warning."""
    is_flat = bool(vr.get("flat", False))
    raw_open = vr.get("open_positions", 0)
    if isinstance(raw_open, bool) or not isinstance(raw_open, int):
        raise RuntimeError(f"Invalid open_positions={raw_open!r} in {label} for {sid}")
    open_pos = raw_open
    is_closed = bool(vr.get("journal_closed", False))
    if not is_closed and is_flat and open_pos == 0:
        raise RuntimeError(f"Verified {label} is not closed despite flat book for {sid}")
    if not is_flat or open_pos != 0 or not is_closed:
        msg = (
            f"UNFLAT_REPLAY:{sid}:open_positions={open_pos}"
            f":flat={str(is_flat).lower()}:journal_closed={str(is_closed).lower()}"
        )
        warnings.append(msg)
        print(f"WARNING: [post-session-audit] {msg}", file=sys.stderr)


def run_post_session_audit(
    repo_root: Path,
    archive_root: Path,
    trade_date: Optional[str] = None,
    output_dir: Optional[Path] = None,
    engine_path: Optional[Path] = None,
    policy_path: Optional[Path] = None,
    prior_close_spot: Optional[float] = None,
    trailing_rv_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    keep_wal: bool = False,
    offline_batch_size: int = 2000,
    max_workers: int = 4,
    full_wal: bool = False,
    chain_from: Optional[str] = None,
    enable_chained_nrml: bool = True,
    include_legacy_presets: bool = False,
) -> Dict[str, Any]:
    batch_size = int(offline_batch_size)
    if batch_size < 1:
        raise ValueError(f"offline_batch_size must be >= 1 (got {offline_batch_size})")
    replay_workers = int(max_workers)
    if replay_workers < 1:
        raise ValueError(f"max_workers must be >= 1 (got {max_workers})")

    resolved_date = trade_date or _resolve_latest_option_day(archive_root)
    if not resolved_date:
        raise FileNotFoundError(f"No date=YYYY-MM-DD option archive directory found under {archive_root}")

    day_dir = archive_root / f"date={resolved_date}"
    if not day_dir.exists():
        raise FileNotFoundError(f"Archive day directory not found: {day_dir}")

    policy_file = policy_path or (repo_root / "config" / "policy.json")
    policy_bytes = policy_file.read_bytes()
    policy = json.loads(policy_bytes.decode("utf-8"))
    if policy.get("live_execution_enabled", False) or policy.get("mode") != "paper_only":
        raise ValueError("Safety guard: policy must remain paper_only with live_execution_enabled=false")
    resolved_fee_profile = resolve_policy_fee_profile(policy)

    # Resolve engine CLI once and snapshot BOTH binary + policy bytes into this run's
    # isolated scratch directory so mid-run rebuilds or policy edits can NEVER mix inputs.
    if engine_path is not None:
        source_engine = resolve_engine_cli(engine_path)
    elif os.environ.get("DAYTRADER_ENGINE_CLI", "").strip():
        source_engine = resolve_engine_cli(None)
    else:
        source_engine = resolve_engine_cli(repo_root / "rust" / "target" / "release" / "daytrader-cli")
    out_root = output_dir or (repo_root / "data" / "research" / "post-session-audits")
    out_root.mkdir(parents=True, exist_ok=True)

    run_scratch = Path(tempfile.mkdtemp(prefix=f".audit-run-{resolved_date}-", dir=str(out_root)))
    gen_id = f"{resolved_date}-{time.time_ns()}-{os.getpid()}-{secrets.token_hex(4)}"
    staged_gen_dir = run_scratch / "generation"
    staged_gen_dir.mkdir(parents=True, exist_ok=True)
    staged_v1 = staged_gen_dir / f"wal-{resolved_date}"
    staged_v2 = staged_gen_dir / f"wal-v2-{resolved_date}"
    staged_v3 = staged_gen_dir / f"wal-v3-smart-{resolved_date}"
    staged_v4 = staged_gen_dir / f"wal-v4-kotak-smart-{resolved_date}"

    pinned_policy_file = staged_gen_dir / "policy.json"
    pinned_policy_file.write_bytes(policy_bytes)
    policy_sha256 = hashlib.sha256(policy_bytes).hexdigest()

    engine = run_scratch / "pinned-daytrader-cli"
    shutil.copy2(source_engine, engine)
    engine.chmod(engine.stat().st_mode | 0o111)
    engine_sha256 = hashlib.sha256(engine.read_bytes()).hexdigest()

    generations_root = out_root / "generations"
    published_gen_dir = generations_root / gen_id
    journal_work = published_gen_dir / f"wal-{resolved_date}"
    journal_work_v2 = published_gen_dir / f"wal-v2-{resolved_date}"
    journal_work_v3 = published_gen_dir / f"wal-v3-smart-{resolved_date}"
    journal_work_v4 = published_gen_dir / f"wal-v4-kotak-smart-{resolved_date}"

    try:
        t_audit_start = time.monotonic()
        # 1. Read-only recorder status check
        daemon_status_path = repo_root / "data" / "runtime" / "feed-daemon-status.json"
        recorder_status = (
            json.loads(daemon_status_path.read_text(encoding="utf-8"))
            if daemon_status_path.exists()
            else {"state": "not_found"}
        )

        now_ist = datetime.now(IST)
        completed = now_ist.date() if now_ist.strftime("%H:%M") >= "15:30" else now_ist.date() - timedelta(days=1)
        asof = min(resolved_date, completed.isoformat())
        research_dir = repo_root / "data" / "research"
        research_dir.mkdir(parents=True, exist_ok=True)
        fno_cal_path = research_dir / "index-fno-calibration-audit.json"
        sensex_fno_cal_path = research_dir / "sensex-fno-calibration-audit.json"
        eq_friction_path = research_dir / "friction-audit.json"

        prior_roots = [archive_root]
        research_archive = research_dir / "archive"
        if research_archive.exists() and research_archive.resolve() != archive_root.resolve():
            prior_roots.append(research_archive)

        seed_closes_path = research_dir / "nifty-daily-closes.json"
        seed_vix_path = research_dir / "india-vix-daily.json"
        use_full_wal = bool(keep_wal or full_wal)
        scan_cache_dir = research_dir / ".day-scan-cache"
        day_scans: Dict[str, Dict[str, Any]] = {}
        other_scan_sec = 0.0
        known_closes_for_priors: Dict[str, Any] = {}
        known_vix_for_priors: Dict[str, Any] = {}

        if not use_full_wal:
            # Scan (or load content-fingerprinted cached scans for) completed historical days
            # BEFORE computing causal priors so `load_causal_nifty_priors` always sees fresh
            # archived closes without slow Python re-parsing and never relies on stale seed entries.
            other_day_dirs = [
                d
                for d in sorted(archive_root.glob("date=*"))
                if d.is_dir()
                and _is_valid_iso_date(d.name[5:])
                and d.name[5:] <= asof
                and d.name[5:] != resolved_date
            ]
            t_sc0 = time.monotonic()
            for d in other_day_dirs:
                day_str = d.name[5:]
                sc = load_or_scan_archive_day(
                    d,
                    asof,
                    engine,
                    cache_dir=scan_cache_dir,
                    engine_sha256=engine_sha256,
                    max_workers=replay_workers,
                )
                day_scans[day_str] = sc
                nc = sc.get("nifty_close")
                if isinstance(nc, (list, tuple)) and len(nc) == 2 and nc[0] is not None and nc[1] is not None:
                    known_closes_for_priors[day_str] = (int(nc[0]), float(nc[1]))
                vc = sc.get("india_vix_close")
                if isinstance(vc, (list, tuple)) and len(vc) == 2 and vc[0] is not None and vc[1] is not None:
                    known_vix_for_priors[day_str] = (int(vc[0]), float(vc[1]))
            other_scan_sec = round(time.monotonic() - t_sc0, 3)

        # Auto-hydrate strictly causal priors + offline pre-market regime gate
        priors = load_causal_nifty_priors(
            prior_roots,
            resolved_date,
            seed_closes_path=seed_closes_path if seed_closes_path.is_file() else None,
            known_closes=known_closes_for_priors or None,
        )
        resolved_prior_close = prior_close_spot if prior_close_spot is not None else priors["prior_close_spot"]
        resolved_trailing_rv = trailing_rv_pct if trailing_rv_pct is not None else priors["trailing_rv_pct"]
        resolved_india_vix = (
            india_vix_pct
            if india_vix_pct is not None
            else load_causal_india_vix_prior(
                prior_roots,
                resolved_date,
                seed_vix_path=seed_vix_path if seed_vix_path.is_file() else None,
                known_vix_closes=known_vix_for_priors or None,
                scanned_days=list(day_scans.keys()) if not use_full_wal else None,
            )
        )
        pre_market = load_pre_market_regime(
            repo_root=repo_root,
            trade_date=resolved_date,
            india_vix_pct=resolved_india_vix,
        )

        cfg_v2 = vrp_v2_0dte_condor_config(
            prior_close_spot=resolved_prior_close,
            trailing_rv_pct=resolved_trailing_rv,
            india_vix_pct=resolved_india_vix,
            engine_path=engine,
        )
        cfg_v1 = (
            default_vrp_condor_config(
                prior_close_spot=resolved_prior_close,
                trailing_rv_pct=resolved_trailing_rv,
                india_vix_pct=resolved_india_vix,
                engine_path=engine,
            )
            if include_legacy_presets
            else None
        )
        cfg_v3 = (
            vrp_v3_smart_0dte_condor_config(
                prior_close_spot=resolved_prior_close,
                trailing_rv_pct=resolved_trailing_rv,
                india_vix_pct=resolved_india_vix,
                pre_market_regime=pre_market,
                engine_path=engine,
            )
            if include_legacy_presets
            else None
        )
        cfg_v4 = (
            vrp_v4_kotak_smart_all_dte_condor_config(
                prior_close_spot=resolved_prior_close,
                trailing_rv_pct=resolved_trailing_rv,
                india_vix_pct=resolved_india_vix,
                pre_market_regime=pre_market,
                engine_path=engine,
            )
            if include_legacy_presets
            else None
        )

        known_closes_for_seed: Dict[str, Any] = dict(known_closes_for_priors)
        known_vix_for_seed: Dict[str, Any] = dict(known_vix_for_priors)

        sum_v1: Optional[Dict[str, Any]] = None
        sum_v3: Optional[Dict[str, Any]] = None
        sum_v4: Optional[Dict[str, Any]] = None
        audit_warnings: List[str] = []

        if use_full_wal:
            def _run_fno_calibration() -> Tuple[Dict[str, Any], float]:
                t0 = time.monotonic()
                res = calibrate_option_archive(
                    archive_root,
                    asof=asof,
                    engine_path=engine,
                    fee_profile=resolved_fee_profile,
                    underlying="NIFTY",
                )
                return res, round(time.monotonic() - t0, 3)

            def _run_sensex_fno_calibration() -> Tuple[Dict[str, Any], float]:
                t0 = time.monotonic()
                res = calibrate_option_archive(
                    archive_root,
                    asof=asof,
                    engine_path=engine,
                    fee_profile=resolved_fee_profile,
                    underlying="SENSEX",
                )
                return res, round(time.monotonic() - t0, 3)

            def _run_equity_friction() -> Tuple[Dict[str, Any], float]:
                t0 = time.monotonic()
                res = audit_equity_friction(archive_root, asof)
                return res, round(time.monotonic() - t0, 3)

            # Single low-RAM streaming parse (<80 MB) -> run-owned JSONL inputs written ONCE
            t_prep0 = time.monotonic()
            prepared_light, shared_inputs_paths = prepare_archived_fno_day_streaming(
                day_dir,
                run_scratch,
                simulate_mid_session_restart=True,
            )
            prep_sec = round(time.monotonic() - t_prep0, 3)

            def _run_strategy_replay(staged_dir: Path, vrp_cfg: Dict[str, Any], prefix: str) -> Dict[str, Any]:
                res = replay_archived_fno_day_through_journal(
                    engine_path=engine,
                    policy_path=pinned_policy_file,
                    archive_day_dir=day_dir,
                    work_dir=staged_dir,
                    vrp_config=vrp_cfg,
                    purpose="forward_research",
                    simulate_mid_session_restart=True,
                    session_id_prefix=prefix,
                    prepared_day=prepared_light,
                    shared_inputs_paths=shared_inputs_paths,
                    offline_batch_size=batch_size,
                )
                if not keep_wal:
                    prune_journal_scratch_files(staged_dir)
                return res

            wal_specs: List[Tuple[str, str, Path, Path, Dict[str, Any], str]] = [
                ("v2_0dte", f"fno-vrp-v2-0dte-{resolved_date}", staged_v2, journal_work_v2, cfg_v2, "fno-vrp-v2-0dte"),
            ]
            if include_legacy_presets and cfg_v1 is not None and cfg_v3 is not None and cfg_v4 is not None:
                wal_specs = [
                    ("v1", f"fno-vrp-{resolved_date}", staged_v1, journal_work, cfg_v1, "fno-vrp"),
                    ("v2_0dte", f"fno-vrp-v2-0dte-{resolved_date}", staged_v2, journal_work_v2, cfg_v2, "fno-vrp-v2-0dte"),
                    ("v3_smart", f"fno-vrp-v3-smart-{resolved_date}", staged_v3, journal_work_v3, cfg_v3, "fno-vrp-v3-smart"),
                    ("v4_kotak_smart", f"fno-vrp-v4-kotak-smart-{resolved_date}", staged_v4, journal_work_v4, cfg_v4, "fno-vrp-v4-kotak-smart"),
                ]

            t_exec0 = time.monotonic()
            wal_results: Dict[str, Dict[str, Any]] = {}
            if replay_workers == 1:
                fno_cal, fno_cal_sec = _run_fno_calibration()
                sensex_fno_cal, sensex_fno_cal_sec = _run_sensex_fno_calibration()
                eq_friction, eq_friction_sec = _run_equity_friction()
                for vkey, _sid, sdir, _jdir, vcfg, pref in wal_specs:
                    wal_results[vkey] = _run_strategy_replay(sdir, vcfg, pref)
            else:
                with ThreadPoolExecutor(max_workers=3) as cal_pool, ThreadPoolExecutor(
                    max_workers=replay_workers
                ) as replay_pool:
                    fut_fno_cal = cal_pool.submit(_run_fno_calibration)
                    fut_sensex_cal = cal_pool.submit(_run_sensex_fno_calibration)
                    fut_eq_friction = cal_pool.submit(_run_equity_friction)
                    futs = {
                        vkey: replay_pool.submit(_run_strategy_replay, sdir, vcfg, pref)
                        for vkey, _sid, sdir, _jdir, vcfg, pref in wal_specs
                    }
                    fno_cal, fno_cal_sec = fut_fno_cal.result()
                    sensex_fno_cal, sensex_fno_cal_sec = fut_sensex_cal.result()
                    eq_friction, eq_friction_sec = fut_eq_friction.result()
                    for vkey, fut in futs.items():
                        wal_results[vkey] = fut.result()
            exec_wall_sec = round(time.monotonic() - t_exec0, 3)

            def _summarize_replay(
                session_id: str, res_obj: Dict[str, Any], lat: Dict[str, Any], book: Dict[str, Any], jdir: Path
            ) -> Dict[str, Any]:
                rep = lat["report"]
                return {
                    "session_id": session_id,
                    "instruments_registered": res_obj["instruments_registered"],
                    "events_submitted": res_obj["events_total"],
                    "verified_seq": res_obj.get("verified_seq", lat.get("seq")),
                    "quote_coverage": res_obj.get("quote_coverage", {}),
                    "crash_restart_idempotent_duplicates": res_obj["phase2_idempotent_duplicates"],
                    "orders_total": rep["orders_total"],
                    "fills_total": rep["fills_total"],
                    "gross_pnl_inr": book["gross_pnl"],
                    "slippage_drag_already_in_gross_inr": book["total_slippage"],
                    "fees_2026_inr": book["total_fees"],
                    "net_pnl_inr": book["net_pnl"],
                    "open_positions": book["open_positions"],
                    "remaining_exposure": [
                        {"instrument_id": p["instrument_id"], "net_qty": p["net_qty"]}
                        for p in (lat.get("positions") or [])
                        if p.get("net_qty", 0) != 0
                    ],
                    "flat": book["open_positions"] == 0,
                    "reconcile_clean": rep["reconcile_clean"],
                    "journal_closed": lat["closed"],
                    "journal_dir": str(jdir),
                    "last_skip_reason": rep.get("last_skip_reason"),
                    "last_exit_reason": rep.get("last_exit_reason"),
                    "skip_reason_counts": dict(rep.get("skip_reason_counts") or {}),
                    "risk_rejections": dict(rep.get("risk_rejections") or {}),
                    "last_risk_rejection": rep.get("last_risk_rejection"),
                }

            wal_summaries: Dict[str, Dict[str, Any]] = {}
            for vkey, sid, _sdir, jdir, _vcfg, _pref in wal_specs:
                res_obj = wal_results[vkey]
                lat = res_obj["verified_latest"]
                book = lat["report"]["books"]["index_fno"]
                wal_summaries[vkey] = _summarize_replay(sid, res_obj, lat, book, jdir)

            sum_v2 = wal_summaries["v2_0dte"]
            sum_v1 = wal_summaries.get("v1")
            sum_v3 = wal_summaries.get("v3_smart")
            sum_v4 = wal_summaries.get("v4_kotak_smart")
            today_instruments_for_chain = list(prepared_light.instruments or [])
            stage_timings_sec = {
                "audit_mode": "durable_wal",
                "prep_streaming_sec": prep_sec,
                "calibration_and_replay_wall_sec": exec_wall_sec,
                "fno_calibration_sec": fno_cal_sec,
                "sensex_fno_calibration_sec": sensex_fno_cal_sec,
                "equity_friction_sec": eq_friction_sec,
                "replay_v2_0dte": wal_results["v2_0dte"].get("timings_sec", {}),
                "total_pre_publish_sec": round(time.monotonic() - t_audit_start, 3),
            }
            if include_legacy_presets:
                stage_timings_sec["replay_v1"] = wal_results["v1"].get("timings_sec", {})
                stage_timings_sec["replay_v3_smart"] = wal_results["v3_smart"].get("timings_sec", {})
                stage_timings_sec["replay_v4_kotak_smart"] = wal_results["v4_kotak_smart"].get("timings_sec", {})
        else:
            # Fast parallel Rust single-pass path:
            # Decodes & sorts today's shards ONCE across CPU cores, runs active presets concurrently
            # in memory on the exact same Rust TradingKernel/RiskEngine/OMS, and reuses verified
            # per-day Rust scans for historical days.
            t_exec0 = time.monotonic()
            variant_specs_meta: List[Tuple[str, str, Dict[str, Any], Path, Path]] = [
                ("v2_0dte", f"fno-vrp-v2-0dte-{resolved_date}", cfg_v2, staged_v2, journal_work_v2),
            ]
            if include_legacy_presets and cfg_v1 is not None and cfg_v3 is not None and cfg_v4 is not None:
                variant_specs_meta = [
                    ("v1", f"fno-vrp-{resolved_date}", cfg_v1, staged_v1, journal_work),
                    ("v2_0dte", f"fno-vrp-v2-0dte-{resolved_date}", cfg_v2, staged_v2, journal_work_v2),
                    ("v3_smart", f"fno-vrp-v3-smart-{resolved_date}", cfg_v3, staged_v3, journal_work_v3),
                    ("v4_kotak_smart", f"fno-vrp-v4-kotak-smart-{resolved_date}", cfg_v4, staged_v4, journal_work_v4),
                ]
            fast_req = {
                "archive_day_dir": str(day_dir),
                "trade_date": resolved_date,
                "asof": asof,
                "engine_sha256": engine_sha256,
                "policy": policy,
                "include_day_scan": True,
                "max_workers": replay_workers,
                "variants": [
                    {
                        "key": vkey,
                        "session_id": sid,
                        "strategy": {"kind": "nifty_vrp_iron_condor", "config": vcfg},
                        "seed": 42,
                    }
                    for vkey, sid, vcfg, _sd, _jd in variant_specs_meta
                ],
            }
            req_path = run_scratch / "fast-fno-audit-req.json"
            req_path.write_text(json.dumps(fast_req, separators=(",", ":")), encoding="utf-8")

            # Capture directory fingerprint BEFORE reading shards so concurrent mutations cannot poison cache.
            fp_today_before = (
                day_dir_fingerprint(day_dir, engine_sha256=engine_sha256)
                if resolved_date <= asof
                else None
            )
            proc = subprocess.run(
                [str(engine), "fast-fno-audit", str(req_path)],
                capture_output=True,
                text=True,
                check=True,
            )
            fast_resp = json.loads(proc.stdout)

            today_scan = fast_resp.get("day_scan")
            if isinstance(today_scan, dict) and resolved_date <= asof:
                day_scans[resolved_date] = load_or_scan_archive_day(
                    day_dir,
                    asof,
                    engine,
                    cache_dir=scan_cache_dir,
                    engine_sha256=engine_sha256,
                    precomputed_scan=today_scan,
                    precomputed_fingerprint=fp_today_before,
                )
                nc = today_scan.get("nifty_close")
                if isinstance(nc, (list, tuple)) and len(nc) == 2 and nc[0] is not None and nc[1] is not None:
                    known_closes_for_seed[resolved_date] = (int(nc[0]), float(nc[1]))
                vc = today_scan.get("india_vix_close")
                if isinstance(vc, (list, tuple)) and len(vc) == 2 and vc[0] is not None and vc[1] is not None:
                    known_vix_for_seed[resolved_date] = (int(vc[0]), float(vc[1]))

            t_cal0 = time.monotonic()
            fno_cal = calibrate_option_archive_from_day_scans(
                archive_root,
                day_scans,
                asof=asof,
                engine_path=engine,
                fee_profile=resolved_fee_profile,
                underlying="NIFTY",
            )
            fno_cal_sec = round((time.monotonic() - t_cal0) + other_scan_sec, 3)

            t_sx_cal0 = time.monotonic()
            sensex_fno_cal = calibrate_option_archive_from_day_scans(
                archive_root,
                day_scans,
                asof=asof,
                engine_path=engine,
                fee_profile=resolved_fee_profile,
                underlying="SENSEX",
            )
            sensex_fno_cal_sec = round(time.monotonic() - t_sx_cal0, 3)

            t_fr0 = time.monotonic()
            eq_friction = audit_equity_friction_from_day_scans(archive_root, asof, day_scans)
            eq_friction_sec = round(time.monotonic() - t_fr0, 3)

            rust_instruments = fast_resp["instruments"]
            quote_cov = fast_resp["quote_coverage"]
            events_total = int(fast_resp["events_total"])
            variants_by_key = {v["key"]: v for v in fast_resp["variants"]}

            fast_summaries: Dict[str, Dict[str, Any]] = {}
            for vkey, sid, vcfg, sdir, jdir in variant_specs_meta:
                vr = variants_by_key[vkey]
                verified_seq = int(vr["verified_seq"])
                if verified_seq != events_total:
                    raise RuntimeError(
                        f"Verified replay seq mismatch for {sid}: expected {events_total}, verified {verified_seq}"
                    )
                if not bool(vr["journal_closed"]):
                    raise RuntimeError(f"Verified replay is not closed for {sid}")
                _write_fast_variant_spec(
                    sdir,
                    session_id=sid,
                    trade_date=resolved_date,
                    engine_sha256=engine_sha256,
                    policy=policy,
                    rust_instruments=rust_instruments,
                    vrp_cfg=vcfg,
                )
                fast_summaries[vkey] = {
                    "session_id": sid,
                    "instruments_registered": int(vr["instruments_registered"]),
                    "events_submitted": int(vr["events_submitted"]),
                    "verified_seq": verified_seq,
                    "quote_coverage": quote_cov,
                    "crash_restart_idempotent_duplicates": 0,
                    "orders_total": int(vr["orders_total"]),
                    "fills_total": int(vr["fills_total"]),
                    "gross_pnl_inr": float(vr["gross_pnl_inr"]),
                    "slippage_drag_already_in_gross_inr": float(vr["slippage_drag_already_in_gross_inr"]),
                    "fees_2026_inr": float(vr["fees_2026_inr"]),
                    "net_pnl_inr": float(vr["net_pnl_inr"]),
                    "open_positions": int(vr["open_positions"]),
                    "remaining_exposure": list(vr.get("remaining_exposure") or []),
                    "flat": bool(vr["flat"]),
                    "reconcile_clean": bool(vr["reconcile_clean"]),
                    "journal_closed": bool(vr["journal_closed"]),
                    "journal_dir": str(jdir),
                    "last_skip_reason": vr.get("last_skip_reason"),
                    "last_exit_reason": vr.get("last_exit_reason"),
                    "skip_reason_counts": dict(vr.get("skip_reason_counts") or {}),
                    "risk_rejections": dict(vr.get("risk_rejections") or {}),
                    "last_risk_rejection": vr.get("last_risk_rejection"),
                }

            sum_v2 = fast_summaries["v2_0dte"]
            sum_v1 = fast_summaries.get("v1")
            sum_v3 = fast_summaries.get("v3_smart")
            sum_v4 = fast_summaries.get("v4_kotak_smart")
            today_instruments_for_chain = rust_instruments
            prep_sec = round(float(fast_resp.get("prep_sec", 0.0)), 3)
            exec_wall_sec = round(time.monotonic() - t_exec0, 3)
            stage_timings_sec = {
                "audit_mode": "fast_in_memory",
                "prep_streaming_sec": prep_sec,
                "calibration_and_replay_wall_sec": exec_wall_sec,
                "fno_calibration_sec": fno_cal_sec,
                "sensex_fno_calibration_sec": sensex_fno_cal_sec,
                "equity_friction_sec": eq_friction_sec,
                "replay_v2_0dte": {"total_sec": float(variants_by_key["v2_0dte"].get("replay_sec", 0.0))},
                "total_pre_publish_sec": round(time.monotonic() - t_audit_start, 3),
            }
            if include_legacy_presets:
                stage_timings_sec["replay_v1"] = {
                    "total_sec": float(variants_by_key["v1"].get("replay_sec", 0.0))
                }
                stage_timings_sec["replay_v3_smart"] = {
                    "total_sec": float(variants_by_key["v3_smart"].get("replay_sec", 0.0))
                }
                stage_timings_sec["replay_v4_kotak_smart"] = {
                    "total_sec": float(variants_by_key["v4_kotak_smart"].get("replay_sec", 0.0))
                }

        # Proprietary overnight strategy presets are omitted in this public showcase.
        _ = (today_instruments_for_chain, chain_from, enable_chained_nrml)
        stage_timings_sec["total_pre_publish_sec"] = round(time.monotonic() - t_audit_start, 3)

        legacy_log = ""
        if include_legacy_presets:
            legacy_log = (
                f" v1={stage_timings_sec.get('replay_v1', {}).get('total_sec', 0.0)}s"
                f" v3={stage_timings_sec.get('replay_v3_smart', {}).get('total_sec', 0.0)}s"
                f" v4={stage_timings_sec.get('replay_v4_kotak_smart', {}).get('total_sec', 0.0)}s"
            )
        print(
            f"[post-session-audit] date={resolved_date} mode={stage_timings_sec['audit_mode']} prep={prep_sec}s "
            f"cal_fno={fno_cal_sec}s cal_eq={eq_friction_sec}s "
            f"v2={stage_timings_sec['replay_v2_0dte'].get('total_sec', 0.0)}s"
            f"{legacy_log} "
            f"wall={stage_timings_sec['total_pre_publish_sec']}s",
            file=sys.stderr,
        )

        audit: Dict[str, Any] = {
            "kind": "post_session_fno_vrp_audit",
            "trade_date": resolved_date,
            "mode": "paper_only",
            "audit_mode": stage_timings_sec["audit_mode"],
            "live_execution_enabled": False,
            "generation_id": gen_id,
            "generation_dir": str(published_gen_dir),
            "keep_wal": bool(keep_wal),
            "include_legacy_presets": bool(include_legacy_presets),
            "active_presets": ["v2-0dte"],
            "retired_presets": ["v1", "v3-smart", "v4-kotak-smart"],
            "engine_sha256": engine_sha256,
            "policy_sha256": policy_sha256,
            "fee_profile": resolved_fee_profile,
            "causal_priors": {
                "prior_close_spot": resolved_prior_close,
                "trailing_rv_pct": resolved_trailing_rv,
                "india_vix_pct": resolved_india_vix,
                "prior_sessions_used": priors.get("prior_sessions_used", 0),
                "last_prior_date": priors.get("last_prior_date"),
                "missing_prior_close": resolved_prior_close is None,
                "missing_trailing_rv": resolved_trailing_rv is None,
            },
            "recorder_status": {
                "pid": recorder_status.get("pid"),
                "state": recorder_status.get("state"),
                "snapshots": recorder_status.get("snapshots"),
                "live_execution_enabled": recorder_status.get("live_execution_enabled"),
            },
            "fno_calibration_gate": {
                "qualified_for_calibration": fno_cal["qualified_for_calibration"],
                "observed_qualifying_sessions": fno_cal["gate"]["observed_qualifying_sessions"],
                "min_qualifying_sessions": fno_cal["gate"]["min_qualifying_sessions"],
                "session_snapshots_for_date": fno_cal["coverage"]["sessions_with_snapshots"].get(resolved_date, 0),
                "valid_option_ticks_total": fno_cal["coverage"]["valid_option_ticks"],
                "fee_profile": resolved_fee_profile,
                "audit_path": str(published_gen_dir / "index-fno-calibration-audit.json"),
                "shared_audit_path": str(fno_cal_path),
            },
            "sensex_fno_calibration_gate": {
                "underlying": "SENSEX",
                "exchange": "BFO",
                "qualified_for_calibration": sensex_fno_cal["qualified_for_calibration"],
                "observed_qualifying_sessions": sensex_fno_cal["gate"]["observed_qualifying_sessions"],
                "min_qualifying_sessions": sensex_fno_cal["gate"]["min_qualifying_sessions"],
                "session_snapshots_for_date": sensex_fno_cal["coverage"]["sessions_with_snapshots"].get(resolved_date, 0),
                "valid_option_ticks_total": sensex_fno_cal["coverage"]["valid_option_ticks"],
                "fee_profile": resolved_fee_profile,
                "audit_path": str(published_gen_dir / "sensex-fno-calibration-audit.json"),
                "shared_audit_path": str(sensex_fno_cal_path),
            },
            "equity_friction_gate": {
                "measurement_ready": eq_friction["measurement_ready"],
                "ready_instruments": eq_friction["ready_instruments"],
                "audit_path": str(published_gen_dir / "friction-audit.json"),
                "shared_audit_path": str(eq_friction_path),
            },
            "pre_market_regime": {
                "regime": pre_market.get("regime"),
                "risk_multiplier": pre_market.get("risk_multiplier"),
                "vrp_short_vol_allowed": pre_market.get("vrp_short_vol_allowed"),
                "overnight_carry_allowed": pre_market.get("overnight_carry_allowed"),
                "overnight_carry_risk_multiplier": pre_market.get("overnight_carry_risk_multiplier"),
                "overnight_scan_dates": pre_market.get("overnight_scan_dates", []),
                "overnight_carry_reasons": pre_market.get("overnight_carry_reasons", []),
                "reasons": pre_market.get("reasons", []),
            },
            "durable_paper_replay_v2_0dte": sum_v2,
            "audit_warnings": audit_warnings,
            "stage_timings_sec": stage_timings_sec,
            "policy_changed": False,
        }
        if include_legacy_presets:
            if sum_v1 is not None:
                audit["durable_paper_replay"] = sum_v1
            if sum_v3 is not None:
                audit["durable_paper_replay_v3_smart"] = sum_v3
            if sum_v4 is not None:
                audit["durable_paper_replay_v4_kotak_smart"] = sum_v4

        audit_path = out_root / f"audit-{resolved_date}.json"

        # Serialize publication of global reports, rolling seed, and retained WAL dirs in deterministic lock order.
        lock_paths = sorted({(research_dir / ".audit-publish.lock").resolve(), (out_root / ".audit-publish.lock").resolve()})
        with ExitStack() as stack:
            for lp in lock_paths:
                fh = stack.enter_context(lp.open("a+", encoding="utf-8"))
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)

            # Publish this run's complete, immutable generation (all 4 variants + pinned policy +
            # self-contained audit copy) into a unique directory under `generations/` BEFORE
            # updating global research pointers or flipping `audit-{date}.json` in ONE atomic
            # `os.replace()`. Prior generations & retained WALs are NEVER mutated or deleted, so
            # an ENOSPC/SIGKILL mid-publish never leaves global reports out of sync with the audit.
            if keep_wal:
                engines_dir = out_root / "engines"
                engines_dir.mkdir(parents=True, exist_ok=True)
                engine_snapshot = engines_dir / f"daytrader-cli-{engine_sha256}"
                if not engine_snapshot.is_file():
                    _atomic_copy_file(engine, engine_snapshot, executable=True)
                audit["engine_snapshot_path"] = str(engine_snapshot)

            atomic_json(staged_gen_dir / "index-fno-calibration-audit.json", fno_cal)
            atomic_json(staged_gen_dir / "sensex-fno-calibration-audit.json", sensex_fno_cal)
            atomic_json(staged_gen_dir / "friction-audit.json", eq_friction)
            atomic_json(staged_gen_dir / f"audit-{resolved_date}.json", audit)
            generations_root.mkdir(parents=True, exist_ok=True)
            os.rename(staged_gen_dir, published_gen_dir)

            atomic_json(fno_cal_path, fno_cal)
            atomic_json(sensex_fno_cal_path, sensex_fno_cal)
            atomic_json(eq_friction_path, eq_friction)
            # Single atomic commit pointer for the entire generation.
            atomic_json(audit_path, audit)

            # Keep causal prior seed file self-updating WITHOUT truncating newer dates when re-auditing older sessions,
            # and strictly bounded to completed sessions (`through_date=asof`).
            if seed_closes_path.is_file():
                export_causal_nifty_closes(
                    [archive_root],
                    seed_closes_path,
                    through_date=asof,
                    existing_seed_path=seed_closes_path,
                    preserve_newer_seed_entries=True,
                    known_closes=known_closes_for_seed or None,
                )
            if seed_vix_path.is_file() or known_vix_for_seed:
                export_causal_india_vix_closes(
                    [archive_root],
                    seed_vix_path,
                    through_date=asof,
                    existing_seed_path=seed_vix_path if seed_vix_path.is_file() else None,
                    preserve_newer_seed_entries=True,
                    known_vix_closes=known_vix_for_seed or None,
                    scanned_days=list(day_scans.keys()) if not use_full_wal else None,
                )
    finally:
        shutil.rmtree(run_scratch, ignore_errors=True)

    audit["audit_path"] = str(audit_path)
    return audit


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, default=Path("data/archive"))
    p.add_argument("--date", default=None, help="Trade date YYYY-MM-DD (defaults to latest archived option date)")
    p.add_argument("--output-dir", type=Path, default=None)
    p.add_argument("--engine", type=Path, default=None, help="Path to pinned daytrader-cli binary")
    p.add_argument("--prior-close", type=float, default=None)
    p.add_argument("--trailing-rv", type=float, default=None)
    p.add_argument("--india-vix", type=float, default=None)
    p.add_argument("--keep-wal", action="store_true", help="Keep disposable SQLite WAL and inputs scratch files after verification")
    p.add_argument("--full-wal", action="store_true", help="Force full per-tick SQLite WAL + crash-restart verification even when not keeping WALs")
    p.add_argument("--offline-batch-size", type=int, default=2000, help="SQLite batch commit size for offline archive replay (default: 2000)")
    p.add_argument("--max-workers", type=int, default=4, help="Max concurrent strategy replays (default: 4; use 1 on low-RAM/disk VMs)")
    p.add_argument("--chain-from", default=None, help="Optional 1-DTE entry date YYYY-MM-DD for 2-day chained NRML replay (auto-detected on 0-DTE expiry days)")
    p.add_argument("--no-chained-nrml", action="store_true", help="Disable automatic 2-day chained NRML replay on 0-DTE expiry days")
    p.add_argument("--include-legacy-presets", action="store_true", help="Also run retired v1/v3-smart/v4-kotak-smart presets for historical provenance comparison")
    args = p.parse_args()
    repo_root = Path(__file__).resolve().parents[3]
    res = run_post_session_audit(
        repo_root=repo_root,
        archive_root=args.archive.resolve(),
        trade_date=args.date,
        output_dir=args.output_dir.resolve() if args.output_dir else None,
        engine_path=args.engine.resolve() if args.engine else None,
        prior_close_spot=args.prior_close,
        trailing_rv_pct=args.trailing_rv,
        india_vix_pct=args.india_vix,
        keep_wal=args.keep_wal,
        offline_batch_size=args.offline_batch_size,
        max_workers=args.max_workers,
        full_wal=args.full_wal,
        chain_from=args.chain_from,
        enable_chained_nrml=not args.no_chained_nrml,
        include_legacy_presets=args.include_legacy_presets,
    )
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
