"""Command-line interface for ai-daytrader (paper replay, Upstox v3 checks, backfill, recorder)."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional

from daytrader.core.clock import IST, LiveISTClock
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.config import load_policy
from daytrader.data.nse_context import load_intraday_equity_candidates
from daytrader.data.recorder import MarketRecorder
from daytrader.domain.instruments import InstrumentRegistry
from daytrader.engine_cli import (
    EngineCliError,
    EngineCliProtocolError,
    EngineCliTimeoutError,
    resolve_engine_cli,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
POLICY_PATH = REPO_ROOT / "config" / "policy.json"
ARCHIVE_ROOT = REPO_ROOT / "data" / "archive"


def cmd_replay_demo(engine_path: Optional[Path] = None) -> int:
    """Forward synthetic Equity MIS + NIFTY Options replay to native Rust `daytrader-cli replay-demo`."""
    policy = load_policy(POLICY_PATH)
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled", False):
        raise RuntimeError("paper_only policy required with live_execution_enabled=false")

    cli = resolve_engine_cli(engine_path)
    env = dict(os.environ)
    env["DAYTRADER_POLICY_PATH"] = str(POLICY_PATH)
    try:
        proc = subprocess.run(
            [str(cli), "replay-demo"],
            capture_output=True,
            text=True,
            timeout=60.0,
            env=env,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise EngineCliTimeoutError("daytrader-cli replay-demo timed out after 60s") from exc

    if proc.returncode != 0:
        stderr_snippet = (proc.stderr or "").strip()[:500]
        raise EngineCliProtocolError(
            f"daytrader-cli replay-demo failed with exit code {proc.returncode}: {stderr_snippet}"
        )

    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise EngineCliProtocolError(f"Malformed JSON from daytrader-cli replay-demo: {exc}") from exc

    if not isinstance(payload, dict) or not isinstance(payload.get("report"), dict):
        raise EngineCliProtocolError("daytrader-cli replay-demo output missing dict 'report'")

    print(json.dumps(payload["report"], indent=2))
    return 0


def cmd_nse_candidates(limit: int) -> int:
    policy = load_policy(POLICY_PATH)
    db_path = Path(policy["ai_portfolio_daily_db_ro"])
    cands = load_intraday_equity_candidates(db_path=db_path, limit=limit)
    print(
        json.dumps(
            [
                {
                    "symbol": c.symbol,
                    "isin": c.isin,
                    "last_date": c.last_date,
                    "last_close": c.last_close,
                    "median_turnover_cr": c.median_turnover_cr,
                    "atr14_pct": c.atr14_pct,
                    "industry": c.industry,
                }
                for c in cands
            ],
            indent=2,
        )
    )
    return 0


def cmd_upstox_check() -> int:
    try:
        client = UpstoxV3Client()
        clock = LiveISTClock()
        today = clock.date_ist()
        status = client.market_status("NSE")
        ws_ok = client.check_ws_v3_authorized()
        contracts = client.fetch_option_contracts("NSE_INDEX|Nifty 50", "NIFTY")
        expiries = sorted({c.expiry for c in contracts if c.expiry and c.expiry >= today})
        if not expiries:
            expiries = sorted({c.expiry for c in contracts if c.expiry})
        nearest = expiries[0] if expiries else ""
        reg = InstrumentRegistry()
        for c in contracts:
            reg.register(c)

        chain_info = {}
        if nearest:
            snap, ticks = client.fetch_option_chain(
                underlying_key="NSE_INDEX|Nifty 50",
                underlying_symbol="NIFTY",
                expiry_date=nearest,
                ts_event_ns=None,
                registry=reg,
                atm_window_strikes=5,
            )
            chain_info = {
                "nearest_expiry": nearest,
                "spot_price": snap.spot_price,
                "strikes_sampled": len(snap.strikes),
                "option_ticks": len(ticks),
                "lot_size": contracts[0].lot_size if contracts else 0,
                "freeze_qty": contracts[0].freeze_quantity if contracts else 0,
            }

        print(
            json.dumps(
                {
                    "nse_market_status": status.get("data"),
                    "ws_v3_authorized": ws_ok,
                    "nifty_active_contracts": len(contracts),
                    "nifty_chain_sample": chain_info,
                },
                indent=2,
                allow_nan=False,
            )
        )
        return 0
    except Exception as exc:
        # Never leak raw headers, tokens, or signed URLs in CLI error output.
        print(json.dumps({"ok": False, "error": type(exc).__name__}), flush=True)
        return 1


def cmd_kotak_check() -> int:
    """Strictly read-only Kotak Neo Trade API v2 health check (zero secrets printed)."""
    from daytrader.execution.kotak_neo import (
        KotakAPIError,
        KotakNeoClient,
        compute_kotak_position_net_qty,
    )

    try:
        policy = load_policy(POLICY_PATH)
        client = KotakNeoClient(policy=policy, allow_live_orders=False)
        session = client.login()

        limits_summary: dict
        try:
            lim = client.fetch_limits()
            limits_summary = {
                "ok": True,
                "net": lim.get("Net"),
                "margin_used": lim.get("MarginUsed"),
                "collateral_value": lim.get("CollateralValue"),
                "category": lim.get("Category"),
            }
        except KotakAPIError as exc:
            limits_summary = {
                "ok": False,
                "http_status": exc.http_status,
                "st_code": exc.st_code,
                "note": "Kotak limits bridge unavailable (common during overnight BOD maintenance)",
            }

        positions = client.fetch_positions()
        open_positions = sum(1 for row in positions if compute_kotak_position_net_qty(row) != 0)
        orders = client.fetch_orders()

        reg = InstrumentRegistry()
        nifty_options = client.load_nifty_option_symbols(registry=reg, underlying="NIFTY")
        expiries = sorted({inst.expiry for inst in nifty_options if inst.expiry})
        sample = None
        if nifty_options:
            s0 = nifty_options[0]
            sample = {
                "canonical_id": s0.canonical_id,
                "kotak_symbol": s0.kotak_symbol,
                "kotak_segment": s0.kotak_segment,
                "lot_size": s0.lot_size,
                "freeze_quantity": s0.freeze_quantity,
                "tick_size": s0.tick_size,
            }

        report = {
            "policy_mode": policy.get("mode"),
            "live_execution_enabled": bool(policy.get("live_execution_enabled", False)),
            "planned_live_execution_venue": policy.get("planned_live_execution_venue"),
            "planned_fee_profile": policy.get("planned_fee_profile"),
            "login_ok": True,
            "base_url_host": session.base_url_host,
            "data_center": session.data_center,
            "limits": limits_summary,
            "positions_total": len(positions),
            "positions_open": open_positions,
            "orders_total": len(orders),
            "scrip_master_source": client.last_scrip_master_source,
            "scrip_master_date": client.last_scrip_master_date,
            "nifty_option_contracts": len(nifty_options),
            "nifty_expiries_count": len(expiries),
            "nearest_nifty_expiry": expiries[0] if expiries else None,
            "sample_mapped_contract": sample,
        }
        print(json.dumps(report, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__}), flush=True)
        return 1


def cmd_backfill(days: int, top_equities: int) -> int:
    policy = load_policy(POLICY_PATH)
    client = UpstoxV3Client()
    clock = LiveISTClock()
    recorder = MarketRecorder(ARCHIVE_ROOT)

    now_ist = datetime.now(IST)
    to_date = now_ist.strftime("%Y-%m-%d")
    from_date = (now_ist - timedelta(days=days)).strftime("%Y-%m-%d")

    targets = [("NSE_INDEX|Nifty 50", "NSE:IDX:NIFTY50")]
    hydrated_insts = []
    db_path = Path(policy["ai_portfolio_daily_db_ro"])
    if db_path.exists():
        for cand in load_intraday_equity_candidates(db_path=db_path, limit=top_equities):
            inst = cand.to_instrument()
            hydrated_insts.append(inst)
            if inst.upstox_key:
                targets.append((inst.upstox_key, inst.canonical_id))

    summary = {}
    all_days = set()
    for ukey, cid in targets:
        hist_bars = client.fetch_historical_candles_v3(
            upstox_key=ukey,
            instrument_id=cid,
            to_date=to_date,
            from_date=from_date,
            unit="minutes",
            interval=1,
        )
        intra_bars = client.fetch_intraday_candles_v3(
            upstox_key=ukey,
            instrument_id=cid,
            unit="minutes",
            interval=1,
        )
        merged = {b.ts_open_ns: b for b in hist_bars}
        for b in intra_bars:
            merged[b.ts_open_ns] = b
        ordered = [merged[k] for k in sorted(merged.keys())]
        day_counts = recorder.write_bars(ordered, ts_now_ns=clock.now_ns())
        all_days.update(day_counts.keys())
        summary[cid] = {"bars_archived": len(ordered), "days": day_counts}

    for d in sorted(all_days):
        if hydrated_insts:
            recorder.write_instruments_meta(hydrated_insts, trade_date=d)

    print(json.dumps({"archive_root": str(ARCHIVE_ROOT), "backfilled": summary}, indent=2))
    return 0


def cmd_record(duration_sec: int, interval_sec: int, top_equities: int) -> int:
    from daytrader.data.feed_daemon import _emergency_halt_reason, load_equity_universe

    if duration_sec < 0 or interval_sec <= 0 or top_equities < 0:
        raise ValueError("duration_sec and top_equities must be nonnegative and interval_sec positive")
    policy = load_policy(POLICY_PATH)
    if policy.get("mode") != "paper_only" or policy.get("live_execution_enabled", False):
        raise RuntimeError("paper_only policy required with live_execution_enabled=false")
    halt_reason = _emergency_halt_reason(REPO_ROOT / "data" / "runtime")
    if halt_reason is not None:
        print(json.dumps({"ok": False, "stop_reason": halt_reason}, indent=2))
        return 0

    try:
        client = UpstoxV3Client()
        clock = LiveISTClock()
        recorder = MarketRecorder(ARCHIVE_ROOT)

        reg = InstrumentRegistry()
        eq_instruments, equities_degraded = load_equity_universe(policy, top_equities)
        eq_keys: List[str] = []
        for inst in eq_instruments:
            reg.register(inst)
            if inst.upstox_key:
                eq_keys.append(inst.upstox_key)

        today = clock.date_ist()
        contracts = client.fetch_option_contracts("NSE_INDEX|Nifty 50", "NIFTY")
        expiries = sorted({c.expiry for c in contracts if c.expiry and c.expiry >= today})
        if not expiries:
            expiries = sorted({c.expiry for c in contracts if c.expiry})
        nearest = expiries[0] if expiries else ""
        for c in contracts:
            if not nearest or c.expiry == nearest:
                reg.register(c)
        recorder.write_instruments_meta(reg.all_instruments(), trade_date=today)

        end_time = time.monotonic() + max(1, duration_sec)
        snapshots = 0
        ticks_total = 0
        errors = 0
        while True:
            if _emergency_halt_reason(REPO_ROOT / "data" / "runtime") is not None:
                break
            try:
                if eq_keys:
                    eq_ticks = client.fetch_quotes(eq_keys, ts_event_ns=clock.now_ns(), registry=reg)
                    if eq_ticks:
                        now_eq_ns = clock.now_ns()
                        recorder.write_events(
                            eq_ticks,
                            stream_kind="equity_ticks",
                            trade_date=clock.date_ist(),
                            ts_now_ns=now_eq_ns,
                        )
                        ticks_total += len(eq_ticks)
                if nearest:
                    snap, opt_ticks = client.fetch_option_chain(
                        underlying_key="NSE_INDEX|Nifty 50",
                        underlying_symbol="NIFTY",
                        expiry_date=nearest,
                        ts_event_ns=None,
                        registry=reg,
                        atm_window_strikes=10,
                    )
                    receipt_ns = snap.ts_event_ns if snap.ts_event_ns > 0 else clock.now_ns()
                    today_snap = clock.date_ist()
                    recorder.write_events([snap], stream_kind="nifty_option_chain", trade_date=today_snap, ts_now_ns=receipt_ns)
                    if opt_ticks:
                        recorder.write_events(opt_ticks, stream_kind="nifty_option_ticks", trade_date=today_snap, ts_now_ns=receipt_ns)
                        ticks_total += len(opt_ticks)
                snapshots += 1
            except Exception:
                # Never leak credentials or signed URLs from transport exceptions.
                errors += 1
            if time.monotonic() >= end_time:
                break
            time.sleep(max(1, interval_sec))

        print(
            json.dumps(
                {
                    "archive_root": str(ARCHIVE_ROOT),
                    "snapshots_recorded": snapshots,
                    "ticks_recorded": ticks_total,
                    "nearest_nifty_expiry": nearest,
                    "equities_degraded": equities_degraded,
                    "errors": errors,
                },
                indent=2,
                allow_nan=False,
            )
        )
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__}), flush=True)
        return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="ai-daytrader CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("replay-demo", help="Run deterministic synthetic Equity MIS + NIFTY Options replay")
    p_cand = sub.add_parser("nse-candidates", help="List top liquid NSE intraday candidates from ai-portfolio DB (RO)")
    p_cand.add_argument("--limit", type=int, default=15)
    sub.add_parser("upstox-check", help="Verify Upstox read-only Analytics Token & live NIFTY option chain")
    sub.add_parser("kotak-check", help="Verify Kotak Neo Trade API v2 read-only login, limits, positions, orders & NIFTY scrip master")
    p_bf = sub.add_parser("backfill", help="Backfill 1m historical + intraday candles from Upstox v3 into local archive")
    p_bf.add_argument("--days", type=int, default=5)
    p_bf.add_argument("--top-equities", type=int, default=5)
    p_hist = sub.add_parser("backfill-history", help="Resumable monthly historical candles with a pre-period cohort")
    p_hist.add_argument("--from-date", required=True)
    p_hist.add_argument("--to-date", required=True)
    p_hist.add_argument("--universe-asof", required=True)
    p_hist.add_argument("--top-equities", type=int, default=10)
    p_hist.add_argument("--archive-root", type=Path, default=REPO_ROOT / "data/research/archive")
    p_hist.add_argument("--refresh", action="store_true")
    p_hist.add_argument("--context-db", type=Path, help="Read-only historical cohort context; defaults to policy database")
    p_hist.add_argument("--corporate-actions", type=Path, help="Source-backed historical transport aliases")
    p_hist.add_argument("--quarantine-malformed-source", action="store_true")
    p_hist.add_argument("--exclude-cohort", type=Path, help="Frozen JSON list of training identities to exclude before ranking")
    p_wf = sub.add_parser("walk-forward", help="Freeze and run native chronological equity research")
    p_wf.add_argument("--archive-root", type=Path, default=REPO_ROOT / "data/research/archive")
    p_wf.add_argument("--output", type=Path, default=REPO_ROOT / "data/research/runs/orb-v1-verified")
    p_wf.add_argument("--train-sessions", type=int, default=120)
    p_wf.add_argument("--test-sessions", type=int, default=20)
    p_wf.add_argument("--holdout-sessions", type=int, default=60)
    p_rec = sub.add_parser("record", help="Record live Upstox equity quotes + NIFTY ATM±10 option-chain snapshots")
    p_rec.add_argument("--duration-sec", type=int, default=30)
    p_rec.add_argument("--interval-sec", type=int, default=10)
    p_rec.add_argument("--top-equities", type=int, default=10)
    p_daemon = sub.add_parser("record-daemon", help="Continuous native WS v3 ticks + minute option chains (read-only)")
    p_daemon.add_argument("--duration-sec", type=int, default=0, help="0 runs until interrupted")
    p_daemon.add_argument("--top-equities", type=int, default=10)
    p_daemon.add_argument("--max-capture-mb", type=float, default=0, help="Soft capture growth limit; 0 disables it, 1GiB free-disk reserve always applies")
    p_daemon.add_argument("--smoke-test", action="store_true", help="Allow up to 60s outside hours; isolate output in data/feed-smoke")
    p_daemon.add_argument("--detach", action="store_true", help="Launch PTY-independent, SIGHUP-safe background session (no launchd)")
    p_daemon.add_argument("--log-file", type=Path, default=None, help="Log path when using --detach (defaults to data/runtime/feed-daemon.log)")
    p_daemon.add_argument("--no-caffeinate", action="store_true", help="Disable companion caffeinate -i -w <pid> when using --detach")
    p_daemon.add_argument("--no-sensex", action="store_true", help="Disable BSE SENSEX live option-chain & tick capture")
    p_daemon.add_argument("--detached-child", action="store_true", help=argparse.SUPPRESS)
    p_post = sub.add_parser("post-session-audit", help="Update fno_calibration + friction audits and replay captured NIFTY option day")
    p_post.add_argument("--archive", type=Path, default=ARCHIVE_ROOT)
    p_post.add_argument("--date", default=None, help="Trade date YYYY-MM-DD (defaults to latest archived option date)")
    p_post.add_argument("--prior-close", type=float, default=None)
    p_post.add_argument("--trailing-rv", type=float, default=None)
    p_post.add_argument("--india-vix", type=float, default=None)
    p_post.add_argument("--keep-wal", action="store_true", help="Keep disposable SQLite WAL and inputs scratch files after verification")
    p_post.add_argument("--full-wal", action="store_true", help="Force full per-tick SQLite WAL + crash-restart verification even when not keeping WALs")
    p_post.add_argument("--offline-batch-size", type=int, default=2000, help="SQLite batch commit size for offline archive replay (default: 2000)")
    p_post.add_argument("--max-workers", type=int, default=4, help="Max concurrent strategy replays (default: 4; use 1 on low-RAM/disk VMs)")
    p_post.add_argument("--chain-from", default=None, help="Optional 1-DTE entry date YYYY-MM-DD for 2-day chained NRML replay (auto-detected on 0-DTE expiry days)")
    p_post.add_argument("--no-chained-nrml", action="store_true", help="Disable automatic 2-day chained NRML replay on 0-DTE expiry days")
    p_post.add_argument("--include-legacy-presets", action="store_true", help="Also replay retired presets (v1, v3-smart, v4-kotak-smart) for historical comparison")
    p_pre = sub.add_parser("pre-market-regime", help="Run offline deterministic pre-market macro/event gate (monotonic risk-tightening only)")
    p_pre.add_argument("--date", default=None, help="Trade date YYYY-MM-DD (defaults to today IST)")
    p_pre.add_argument("--overnight-gap", type=float, default=None, help="Optional overnight GIFT/NIFTY gap %")
    p_pre.add_argument("--india-vix", type=float, default=None, help="Optional pre-open India VIX %")
    p_pre.add_argument("--overnight-target-date", default=None, help="Optional expiry/exit date YYYY-MM-DD (> --date) for forward overnight macro scan")
    p_pre.add_argument("--no-write", action="store_true", help="Evaluate without writing data/runtime/pre_market_regime_<date>.json")
    p_cockpit = sub.add_parser("cockpit", help="Run local-only (127.0.0.1) FastAPI paper-monitoring Web Cockpit")
    p_cockpit.add_argument("--host", default="127.0.0.1", help="Loopback bind host only (127.0.0.1 / localhost / ::1)")
    p_cockpit.add_argument("--port", type=int, default=8765)
    p_live = sub.add_parser(
        "live-paper",
        help="Run strictly paper-only live tick-tailing daemon with multi-day NRML WAL persistence",
    )
    p_live.add_argument("--date", default=None, help="Trade date YYYY-MM-DD (defaults to today IST)")
    p_live.add_argument("--archive", type=Path, default=ARCHIVE_ROOT)
    p_live.add_argument("--wal-root", type=Path, default=REPO_ROOT / "data/wal/live-paper")
    p_live.add_argument("--preset", default="v2")
    p_live.add_argument("--poll-interval-sec", type=float, default=2.0)
    p_live.add_argument("--reorder-buffer-sec", type=float, default=8.0)
    p_live.add_argument("--batch-size", type=int, default=5000)
    p_live.add_argument("--duration-sec", type=int, default=0, help="0 runs until session close or SIGINT/SIGTERM")
    p_live.add_argument("--drain-existing", action="store_true", help="Drain finalized shards for --date once and exit cleanly")
    p_live.add_argument("--with-kotak-shadow", action="store_true", help="Run read-only Kotak margin & scrip-master shadow check pre-entry")
    p_live.add_argument("--no-verify-on-close", action="store_true", help="Skip read-only paper-session-verify after flat session close")
    p_kshadow = sub.add_parser(
        "kotak-shadow-check",
        help="Read-only Kotak Neo shadow check: map v5 Iron Condor legs & verify margin vs Rust estimate",
    )
    p_kshadow.add_argument("--spot", type=float, required=True, help="Reference NIFTY spot price")
    p_kshadow.add_argument("--expiry", required=True, help="Target NIFTY expiry date YYYY-MM-DD")
    p_bwal = sub.add_parser(
        "broker-wal-verify",
        help="Read-only cryptographic verification of a Broker ACK SQLite WAL (Python + Rust parity)",
    )
    p_bwal.add_argument("db_path", type=Path, help="Path to broker ACK WAL sqlite database")
    sub.add_parser(
        "alert-test",
        help="Send a sanitized test alert to configured Telegram/webhook channels (strictly read-only)",
    )
    p_alert = sub.add_parser(
        "send-alert",
        help="Send a fail-open operational alert (used by scripts/vm-post-close.sh and ops hooks)",
    )
    p_alert.add_argument("--severity", default="INFO", choices=["INFO", "WARNING", "CRITICAL"])
    p_alert.add_argument("--event", required=True)
    p_alert.add_argument("--title", required=True)
    p_alert.add_argument("--body", default="")
    p_alert.add_argument("--dedupe-key", default=None)
    p_alert.add_argument("--cooldown-sec", type=float, default=300.0)
    p_alert.add_argument("--audit-json", type=Path, default=None)
    p_alert.add_argument("--disk-pct", type=int, default=None)
    p_alert.add_argument("--cloud-budget", action="store_true", default=False)
    p_alert.add_argument("--cloud-budget-root", type=Path, default=None)

    args = parser.parse_args()
    if args.cmd == "replay-demo":
        try:
            return cmd_replay_demo()
        except EngineCliError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
    if args.cmd == "nse-candidates":
        return cmd_nse_candidates(args.limit)
    if args.cmd == "upstox-check":
        return cmd_upstox_check()
    if args.cmd == "kotak-check":
        return cmd_kotak_check()
    if args.cmd == "backfill":
        return cmd_backfill(args.days, args.top_equities)
    if args.cmd == "backfill-history":
        from daytrader.data.backfill import backfill_history
        if args.to_date >= datetime.now(IST).date().isoformat():
            parser.error("backfill-history requires completed dates before today")
        policy = load_policy(POLICY_PATH)
        client = None
        if args.corporate_actions or args.quarantine_malformed_source:
            from daytrader.data.nominal import HistoricalTransportClient, QuarantiningHistoricalClient
            client = UpstoxV3Client()
            if args.corporate_actions:
                client = HistoricalTransportClient(client, json.loads(args.corporate_actions.read_text())["actions"])
            if args.quarantine_malformed_source:
                args.archive_root.mkdir(parents=True, exist_ok=True)
                client = QuarantiningHistoricalClient(client, args.archive_root / "quarantined-source-bars.json")
        result = backfill_history(args.archive_root.resolve(), args.context_db or Path(policy["ai_portfolio_daily_db_ro"]),
            args.from_date, args.to_date, args.universe_asof, args.top_equities, args.refresh, client=client,
            exclude_ids=json.loads(args.exclude_cohort.read_text()) if args.exclude_cohort else ())
        print(json.dumps(result, indent=2))
        return int(bool(result["failed_chunks"] or result["empty_chunks"]))
    if args.cmd == "walk-forward":
        from daytrader.research.walk_forward import run_walk_forward
        report = run_walk_forward(REPO_ROOT, args.archive_root.resolve(), args.output.resolve(),
            args.train_sessions, args.test_sessions, args.holdout_sessions)
        print(json.dumps({key: report[key] for key in ("usable_sessions", "candidates_tested", "walk_forward",
            "frozen_final_candidate", "holdout_start", "holdout_end", "holdout", "holdout_stressed", "research_gate_passed")}, indent=2))
        return 0
    if args.cmd == "record":
        return cmd_record(args.duration_sec, args.interval_sec, args.top_equities)
    if args.cmd == "record-daemon":
        from daytrader.data.feed_daemon import launch_detached_daemon, run_daemon
        if args.detach:
            meta = launch_detached_daemon(
                REPO_ROOT,
                duration_sec=args.duration_sec,
                top_equities=args.top_equities,
                smoke_test=args.smoke_test,
                max_capture_mb=args.max_capture_mb,
                log_file=args.log_file,
                enable_caffeinate=not args.no_caffeinate,
                record_sensex=not args.no_sensex,
            )
            print(json.dumps(meta, indent=2))
            return 0
        return run_daemon(
            REPO_ROOT,
            args.duration_sec,
            args.top_equities,
            args.smoke_test,
            args.max_capture_mb,
            detached_child=args.detached_child,
            record_sensex=not args.no_sensex,
        )
    if args.cmd == "post-session-audit":
        from daytrader.research.post_session_audit import run_post_session_audit
        res = run_post_session_audit(
            repo_root=REPO_ROOT,
            archive_root=args.archive.resolve(),
            trade_date=args.date,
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
        return 0
    if args.cmd == "pre-market-regime":
        from daytrader.research.pre_market_regime import evaluate_pre_market_regime
        tdate = args.date or datetime.now(IST).date().isoformat()
        res = evaluate_pre_market_regime(
            trade_date=tdate,
            repo_root=REPO_ROOT,
            overnight_gap_pct=args.overnight_gap,
            india_vix_pct=args.india_vix,
            overnight_target_date=args.overnight_target_date,
            write_output=not args.no_write,
        )
        print(json.dumps(res, indent=2))
        return 0
    if args.cmd == "cockpit":
        from daytrader.cockpit.app import serve_cockpit
        return serve_cockpit(repo_root=REPO_ROOT, host=args.host, port=args.port)
    if args.cmd == "live-paper":
        from daytrader.execution.live_paper import run_live_paper_session
        tdate = args.date or datetime.now(IST).date().isoformat()
        res = run_live_paper_session(
            trade_date=tdate,
            archive_root=args.archive.resolve(),
            runtime_root=REPO_ROOT / "data" / "runtime",
            wal_root=args.wal_root.resolve(),
            research_root=REPO_ROOT / "data" / "research",
            policy_path=POLICY_PATH,
            preset=args.preset,
            poll_interval_sec=args.poll_interval_sec,
            reorder_buffer_sec=args.reorder_buffer_sec,
            batch_size=args.batch_size,
            drain_existing_only=args.drain_existing,
            duration_sec=args.duration_sec,
            with_kotak_shadow=args.with_kotak_shadow,
            verify_on_close=not args.no_verify_on_close,
        )
        print(json.dumps(res, indent=2, allow_nan=False))
        return 0
    if args.cmd == "kotak-shadow-check":
        from daytrader.execution.live_paper import run_kotak_shadow_check
        res = run_kotak_shadow_check(
            spot_price=args.spot,
            expiry=args.expiry,
            policy=load_policy(POLICY_PATH),
        )
        print(json.dumps(res, indent=2, allow_nan=False))
        return 0 if res.get("ok") else 1
    if args.cmd == "broker-wal-verify":
        from daytrader.execution.broker_wal import BrokerAckJournal, BrokerWalError
        try:
            summary = BrokerAckJournal.verify_existing(args.db_path)
            print(json.dumps(summary, indent=2, allow_nan=False))
            return 0
        except BrokerWalError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
    if args.cmd == "alert-test":
        from daytrader.ops.alerts import emit_alert
        res = emit_alert(
            severity="INFO",
            event="alert_test",
            title="Alert connectivity test",
            body="Push alerts are configured and working.",
            dedupe_key=f"alert_test:{int(time.time())}",
            cooldown_sec=0.0,
            state_path=REPO_ROOT / "data" / "runtime" / "alerts-state.json",
        )
        print(json.dumps(res, indent=2, allow_nan=False))
        if res.get("config_errors"):
            return 1
        if not res.get("configured"):
            return 0
        return 0 if res.get("all_ok") else 1
    if args.cmd == "send-alert":
        from daytrader.ops.alerts import emit_alert, summarize_audit_for_alert
        from daytrader.ops.cloud_budget import summarize_cloud_budget_for_alert
        details: dict = {}
        if args.disk_pct is not None:
            details["disk_used_pct"] = int(args.disk_pct)
        if args.audit_json is not None:
            try:
                details.update(summarize_audit_for_alert(args.audit_json))
            except Exception as exc:
                details["audit_summary_error"] = type(exc).__name__
        if args.cloud_budget:
            try:
                cb_root = args.cloud_budget_root.resolve() if args.cloud_budget_root is not None else REPO_ROOT
                details.update(summarize_cloud_budget_for_alert(cb_root))
            except Exception as exc:
                details["cloud_budget_error"] = type(exc).__name__
        res = emit_alert(
            severity=args.severity,
            event=args.event,
            title=args.title,
            body=args.body,
            details=details or None,
            dedupe_key=args.dedupe_key,
            cooldown_sec=args.cooldown_sec,
            state_path=REPO_ROOT / "data" / "runtime" / "alerts-state.json",
        )
        print(json.dumps(res, indent=2, allow_nan=False))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
