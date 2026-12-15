//! Fast native Rust CLI for `ai-daytrader`: deterministic replay demo, durable paper-session,
//! and versioned JSONL `engine-batch` RPC boundary.

mod engine_batch;

use daytrader_core::archive::replay_archive_path;
use daytrader_core::clock::{ist_ymd_hms_to_ns, NS_PER_MS, NS_PER_SEC};
use daytrader_core::events::{KernelEvent, OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent};
use daytrader_core::greeks::black76_greeks;
use daytrader_core::instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight, Side};
use daytrader_core::kernel::{build_synthetic_nse_session, TradingKernel};
use daytrader_core::money::{FixedPrice, RoundDir};
use daytrader_core::risk::Policy;
use daytrader_core::strategy::{
    EquityOrbVwapStrategy, IndexFnoVerticalSpreadStrategy, NiftyVrpConfig,
    NiftyVrpIronCondorStrategy,
};
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

fn load_policy_with_sha_for_books(required_books: &[&str]) -> (Policy, String) {
    let policy_path = match env::var("DAYTRADER_POLICY_PATH") {
        Ok(p) if !p.trim().is_empty() => PathBuf::from(p),
        _ => {
            let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            manifest_dir.join("../../../config/policy.json")
        }
    };
    let raw = fs::read_to_string(&policy_path).unwrap_or_else(|e| {
        eprintln!("failed to read {}: {e}", policy_path.display());
        std::process::exit(1);
    });
    let sha = daytrader_core::journal::hash_bytes(raw.as_bytes());
    let policy = Policy::from_json_str(&raw).unwrap_or_else(|e| {
        eprintln!("invalid policy {}: {e}", policy_path.display());
        std::process::exit(1);
    });
    if let Err(e) = policy.validate_required_books(required_books) {
        eprintln!("policy validation failed {}: {e}", policy_path.display());
        std::process::exit(1);
    }
    (policy, sha)
}

fn load_policy_with_sha() -> (Policy, String) {
    load_policy_with_sha_for_books(&["equity_mis"])
}

fn load_policy_for_books(required_books: &[&str]) -> Policy {
    load_policy_with_sha_for_books(required_books).0
}

fn attach_policy_sha(mut val: serde_json::Value, policy_sha: &str) -> serde_json::Value {
    if let Some(obj) = val.as_object_mut() {
        obj.insert("policy_sha256".into(), serde_json::Value::String(policy_sha.to_string()));
    }
    val
}

fn run_replay_demo() {
    let policy = load_policy_for_books(&["equity_mis", "index_fno"]);
    let (reg, events) = build_synthetic_nse_session(101);
    let start = ist_ymd_hms_to_ns(2026, 11, 23, 9, 15, 0);
    let mut kernel = TradingKernel::new(policy, start, reg, true, 42);
    kernel.add_strategy(Box::new(EquityOrbVwapStrategy::new(vec![
        "NSE:EQ:ICICIBANK".into(),
        "NSE:EQ:BHARTIARTL".into(),
    ])));
    kernel.add_strategy(Box::new(IndexFnoVerticalSpreadStrategy::new(
        "NIFTY", 100.0, 1,
    )));

    let n = events.len();
    let t0 = Instant::now();
    for ev in events {
        kernel.feed_event(ev);
    }
    let elapsed_us = t0.elapsed().as_micros();
    let report = kernel.report(n);

    let out = serde_json::json!({
        "engine": "rust_daytrader_core_v0.1",
        "elapsed_us": elapsed_us,
        "events_per_sec": ((n as f64) / (elapsed_us.max(1) as f64) * 1_000_000.0).round() as u64,
        "report": report,
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}

fn run_vrp_condor_stress() {
    let policy = load_policy_for_books(&["index_fno"]);
    let expiry = "2026-11-26";
    let build_reg = || {
        let mut reg = InstrumentRegistry::new();
        for i in -12..=12 {
            let k = 25500.0 + (i as f64) * 50.0;
            reg.register(Instrument::index_option(
                "NIFTY",
                expiry,
                k,
                OptionRight::Ce,
                65,
                1755,
                Exchange::Nfo,
            ));
            reg.register(Instrument::index_option(
                "NIFTY",
                expiry,
                k,
                OptionRight::Pe,
                65,
                1755,
                Exchange::Nfo,
            ));
        }
        reg
    };
    let emit_wave = |k: &mut TradingKernel,
                     ts_ns: i64,
                     spot: f64,
                     tte_days: f64,
                     iv_dec: f64,
                     zero_depth: bool| {
        let tte = (tte_days / 365.0).max(0.0005);
        let tick_sz = FixedPrice::from_inr(0.05);
        let mut rows = Vec::new();
        for i in -12..=12 {
            let strike = 25500.0 + (i as f64) * 50.0;
            let skew = iv_dec + 0.35 * ((strike - spot).abs() / spot);
            let cg = black76_greeks(spot, strike, tte, skew, OptionRight::Ce, 0.065);
            let pg = black76_greeks(spot, strike, tte, skew, OptionRight::Pe, 0.065);
            let cid = format!("NFO:OPT:NIFTY:{expiry}:{}:CE", strike as i64);
            let pid = format!("NFO:OPT:NIFTY:{expiry}:{}:PE", strike as i64);
            let depth = if zero_depth { 0 } else { 650 };
            for (iid, g) in [(&cid, cg), (&pid, pg)] {
                let ltp = FixedPrice::from_inr(g.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest);
                let half_sp = FixedPrice::from_inr((ltp.to_inr() * 0.004).max(0.15))
                    .round_to_tick(tick_sz, RoundDir::Up);
                k.feed_event(KernelEvent::Tick(TickEvent {
                    ts_event_ns: ts_ns,
                    instrument_id: iid.clone(),
                    ltp,
                    bid: FixedPrice((ltp.0 - half_sp.0).max(500))
                        .round_to_tick(tick_sz, RoundDir::Down),
                    ask: FixedPrice(ltp.0 + half_sp.0).round_to_tick(tick_sz, RoundDir::Up),
                    bid_qty: depth,
                    ask_qty: depth,
                    volume: 100_000,
                    oi: 1_500_000,
                    iv: Some(skew * 100.0),
                    delta: Some(g.delta),
                }));
            }
            rows.push(OptionStrikeQuote {
                strike: FixedPrice::from_inr(strike),
                call_id: Some(cid),
                put_id: Some(pid),
                call_ltp: FixedPrice::from_inr(cg.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest),
                put_ltp: FixedPrice::from_inr(pg.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest),
                call_iv: skew * 100.0,
                put_iv: skew * 100.0,
                call_delta: cg.delta,
                put_delta: pg.delta,
            });
        }
        k.feed_event(KernelEvent::OptionChain(OptionChainSnapshotEvent {
            ts_event_ns: ts_ns,
            underlying: "NIFTY".into(),
            expiry: expiry.into(),
            spot_price: FixedPrice::from_inr(spot),
            strikes: rows,
        }));
    };

    let base_cfg = || NiftyVrpConfig {
        short_offset_points: 150.0,
        wing_width_points: 200.0,
        prior_close_spot: Some(25500.0),
        trailing_rv_pct: Some(9.5),
        min_vrp_vol_pts: 2.0,
        min_net_credit_inr_per_qty: 10.0,
        ..NiftyVrpConfig::default()
    };

    let summarize = |name: &str, k: &mut TradingKernel| {
        let rep = k.report(k.wal.len());
        let fno = &rep.books["index_fno"];
        let entry_buy_before_sell = if k.cache.fills.len() >= 4 {
            k.cache.fills[0].side == Side::Buy
                && k.cache.fills[1].side == Side::Buy
                && k.cache.fills[2].side == Side::Sell
                && k.cache.fills[3].side == Side::Sell
        } else {
            k.cache.fills.iter().all(|f| f.side == Side::Buy)
        };
        let exit_short_before_wing = if k.cache.fills.len() >= 8 {
            let last_cover = k.cache.fills[4..]
                .iter()
                .enumerate()
                .filter(|(_, f)| f.side == Side::Buy)
                .map(|(i, _)| i)
                .max();
            let first_wing = k.cache.fills[4..]
                .iter()
                .enumerate()
                .filter(|(_, f)| f.side == Side::Sell)
                .map(|(i, _)| i)
                .min();
            match (last_cover, first_wing) {
                (Some(lc), Some(fw)) => lc < fw,
                _ => false,
            }
        } else {
            true
        };
        serde_json::json!({
            "scenario": name,
            "mode": rep.mode,
            "fills_total": rep.fills_total,
            "orders_total": rep.orders_total,
            "gross_pnl_inr": fno.gross_pnl,
            "slippage_drag_already_in_gross_inr": fno.total_slippage,
            "fees_2026_inr": fno.total_fees,
            "net_pnl_inr": fno.net_pnl,
            "open_positions": fno.open_positions,
            "flat": fno.open_positions == 0,
            "reconcile_clean": rep.reconcile_clean,
            "buy_before_sell_entry_verified": entry_buy_before_sell,
            "short_cover_before_wing_release_verified": exit_short_before_wing,
        })
    };

    let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
    let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);

    // 1. Calm theta-decay day
    let mut k_calm = TradingKernel::new(policy.clone(), start, build_reg(), true, 42);
    k_calm.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
    emit_wave(&mut k_calm, t0, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_calm, t0 + NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_calm, t0 + 2 * NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    let t_decay = ist_ymd_hms_to_ns(2026, 11, 25, 13, 0, 0);
    emit_wave(&mut k_calm, t_decay, 25510.0, 0.8, 0.095, false);
    emit_wave(&mut k_calm, t_decay + NS_PER_SEC, 25510.0, 0.8, 0.095, false);
    emit_wave(&mut k_calm, t_decay + 2 * NS_PER_SEC, 25510.0, 0.8, 0.095, false);

    // 2. Sudden -2.5% NIFTY flash-shock day
    let mut k_shock = TradingKernel::new(policy.clone(), start, build_reg(), true, 42);
    k_shock.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
    emit_wave(&mut k_shock, t0, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_shock, t0 + NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_shock, t0 + 2 * NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    let t_crash = ist_ymd_hms_to_ns(2026, 11, 25, 10, 15, 0);
    emit_wave(&mut k_shock, t_crash, 24862.5, 1.9, 0.26, false);
    emit_wave(&mut k_shock, t_crash + 500 * NS_PER_MS, 24780.0, 1.9, 0.28, false);
    emit_wave(&mut k_shock, t_crash + NS_PER_SEC, 24780.0, 1.9, 0.28, false);
    emit_wave(&mut k_shock, t_crash + 2 * NS_PER_SEC, 24780.0, 1.9, 0.28, false);
    emit_wave(&mut k_shock, t_crash + 3 * NS_PER_SEC, 24780.0, 1.9, 0.28, false);

    // 3. Stale-feed / zero-depth halt day
    let mut k_stale = TradingKernel::new(policy.clone(), start, build_reg(), true, 42);
    k_stale.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
    emit_wave(&mut k_stale, t0, 25500.0, 2.0, 0.16, true);
    emit_wave(&mut k_stale, t0 + NS_PER_SEC, 25500.0, 2.0, 0.16, true);

    // 4. 15:12 IST hard-flatten mid-condor
    let mut cfg_flat = base_cfg();
    cfg_flat.exit_hms = "15:25:00".into();
    let mut k_flat = TradingKernel::new(policy, start, build_reg(), true, 42);
    k_flat.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_flat)));
    emit_wave(&mut k_flat, t0, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_flat, t0 + NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    emit_wave(&mut k_flat, t0 + 2 * NS_PER_SEC, 25500.0, 2.0, 0.16, false);
    let t_flat = ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0);
    emit_wave(&mut k_flat, t_flat, 25520.0, 1.6, 0.15, false);
    emit_wave(&mut k_flat, t_flat + NS_PER_SEC, 25520.0, 1.6, 0.15, false);
    emit_wave(&mut k_flat, t_flat + 2 * NS_PER_SEC, 25520.0, 1.6, 0.15, false);

    let out = serde_json::json!({
        "kind": "nifty_vrp_iron_condor_stress_rehearsal",
        "live_execution_enabled": false,
        "note": "Synthetic Black-76 stress rehearsal for execution/risk/margin verification ONLY; NOT evidence of live profitability.",
        "scenarios": [
            summarize("calm_theta_decay", &mut k_calm),
            summarize("flash_crash_2_5pct", &mut k_shock),
            summarize("stale_feed_zero_depth_halt", &mut k_stale),
            summarize("hard_flatten_1512_ist", &mut k_flat),
        ]
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}

fn run_bench(sessions: usize) {
    let policy = load_policy_for_books(&["equity_mis", "index_fno"]);
    let start = ist_ymd_hms_to_ns(2026, 11, 23, 9, 15, 0);
    let mut total_events = 0usize;
    let mut total_fills = 0usize;

    let t0 = Instant::now();
    for s in 0..sessions {
        let (reg, events) = build_synthetic_nse_session(1000 + s as u64);
        let mut kernel = TradingKernel::new(policy.clone(), start, reg, false, 42 + s as u64);
        kernel.add_strategy(Box::new(EquityOrbVwapStrategy::new(vec![
            "NSE:EQ:ICICIBANK".into(),
            "NSE:EQ:BHARTIARTL".into(),
        ])));
        kernel.add_strategy(Box::new(IndexFnoVerticalSpreadStrategy::new(
            "NIFTY", 100.0, 1,
        )));
        total_events += events.len();
        for ev in events {
            kernel.feed_event(ev);
        }
        total_fills += kernel.cache.fills.len();
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let ev_per_sec = (total_events as f64) / (elapsed_ms / 1000.0);
    let out = serde_json::json!({
        "engine": "rust_daytrader_core_v0.1",
        "sessions_replayed": sessions,
        "total_events": total_events,
        "total_fills": total_fills,
        "elapsed_ms": (elapsed_ms * 100.0).round() / 100.0,
        "events_per_sec": ev_per_sec.round() as u64,
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}

fn run_replay_archive(path_arg: Option<String>) {
    let policy = load_policy_for_books(&[]);
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target = path_arg
        .map(PathBuf::from)
        .unwrap_or_else(|| manifest_dir.join("../../../data/archive"));
    let t0 = Instant::now();
    match replay_archive_path(&target, &policy, 42) {
        Ok(report) => {
            let elapsed_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            let out = serde_json::json!({
                "engine": "rust_daytrader_core_v0.1",
                "elapsed_ms": elapsed_ms,
                "archive_report": report,
            });
            println!("{}", serde_json::to_string_pretty(&out).unwrap());
        }
        Err(err) => {
            eprintln!("replay-archive error: {err}");
            std::process::exit(1);
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("replay-demo") | None => run_replay_demo(),
        Some("replay-archive") => run_replay_archive(args.get(2).cloned()),
        Some("export-ml") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("archive path required");
            let output = args
                .get(3)
                .map(PathBuf::from)
                .expect("output path required");
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::ml::export_features_with_opening(
                &root,
                &output,
                &policy,
                args.get(4).is_some_and(|s| s == "opening"),
            ) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("export: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("replay-forecasts") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("archive path required");
            let input = args
                .get(3)
                .map(PathBuf::from)
                .expect("forecast path required");
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::ml::replay_forecasts(
                &root,
                &input,
                &policy,
                args.get(4).is_some_and(|s| s == "stress"),
            ) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("forecast replay: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("pairs-development") => {
            let old = PathBuf::from(args.get(2).expect("older nominal archive required"));
            let new = PathBuf::from(args.get(3).expect("later nominal archive required"));
            let selected = args.get(4).map(PathBuf::from);
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::pairs::research(&old, &new, &policy, selected.as_deref()) {
                Ok(result) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(result, &policy_sha)).unwrap()),
                Err(error) => {
                    eprintln!("pair research: {error}");
                    std::process::exit(1);
                }
            }
        }
        Some("learn-development") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("archive path required");
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::learning::tune_models(&root, &policy) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("learn: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("tune-development") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("archive path required");
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::research::tune_development(&root, &policy) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("tune: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("development-audit") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("archive path required");
            let end = args.get(3).map(String::as_str).unwrap_or("2026-08-24");
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::research::development_audit(&root, &policy, end) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("audit: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("walk-forward") => {
            let root = args
                .get(2)
                .map(PathBuf::from)
                .expect("walk-forward requires archive path");
            let parse = |i: usize, default: usize| {
                args.get(i)
                    .map(|s| s.parse().expect("invalid session count"))
                    .unwrap_or(default)
            };
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::research::walk_forward(
                &root,
                &policy,
                parse(3, 120),
                parse(4, 20),
                parse(5, 60),
            ) {
                Ok(report) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(report, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("walk-forward: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("catalyst-v15") => {
            // Usage: daytrader-cli catalyst-v15 <from_date> <to_date> <config_id|all> <std|stress> <archive1> [archive2...]
            let from_date = args.get(2).expect("from_date required");
            let to_date = args.get(3).expect("to_date required");
            let cfg_arg = args.get(4).expect("config_id or 'all' required");
            let stress = args.get(5).is_some_and(|s| s == "stress");
            let root_paths: Vec<PathBuf> = args[6..].iter().map(PathBuf::from).collect();
            let root_refs: Vec<&std::path::Path> = root_paths.iter().map(PathBuf::as_path).collect();
            let cfg_filter = if cfg_arg == "all" {
                None
            } else {
                Some(cfg_arg.as_str())
            };
            let (policy, policy_sha) = load_policy_with_sha();
            match daytrader_core::catalyst::run_catalyst_grid(
                &root_refs,
                &policy,
                from_date,
                to_date,
                cfg_filter,
                stress,
            ) {
                Ok(r) => println!("{}", serde_json::to_string_pretty(&attach_policy_sha(r, &policy_sha)).unwrap()),
                Err(e) => {
                    eprintln!("catalyst-v15: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("paper-session") => {
            use daytrader_core::journal::{hash_current_executable, Envelope, PaperSession, SessionSpec};
            use std::io::{self, BufRead, Write};
            let db_path = PathBuf::from(args.get(2).expect("paper-session requires db path"));
            let spec_path = PathBuf::from(args.get(3).expect("paper-session requires spec json path"));
            let mut input_path: Option<String> = None;
            let mut offline_batch_size: usize = 1;
            let mut summary_only = false;
            let mut idx = 4usize;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--offline-batch-size" => {
                        let raw_val = args.get(idx + 1).unwrap_or_else(|| {
                            eprintln!("paper-session: --offline-batch-size requires a positive integer");
                            std::process::exit(1);
                        });
                        let parsed: usize = raw_val.parse().unwrap_or(0);
                        if parsed == 0 {
                            eprintln!("paper-session: --offline-batch-size must be >= 1 (got {raw_val})");
                            std::process::exit(1);
                        }
                        offline_batch_size = parsed;
                        idx += 2;
                    }
                    "--summary-only" => {
                        summary_only = true;
                        idx += 1;
                    }
                    other if other.starts_with('-') => {
                        eprintln!("paper-session: unknown flag {other}");
                        std::process::exit(1);
                    }
                    pos => {
                        if input_path.is_some() {
                            eprintln!("paper-session: unexpected positional argument {pos}");
                            std::process::exit(1);
                        }
                        input_path = Some(pos.to_string());
                        idx += 1;
                    }
                }
            }
            // Validate offline-mode flags and open with O_NONBLOCK on Unix (so even a swapped FIFO
            // can NEVER hang) + fstat the exact opened FD strictly before PaperSession::open.
            let reader: Box<dyn BufRead> = if let Some(ref p) = input_path {
                let file = {
                    let mut opts = fs::OpenOptions::new();
                    opts.read(true);
                    #[cfg(target_os = "macos")]
                    {
                        use std::os::unix::fs::OpenOptionsExt;
                        opts.custom_flags(0x0004); // O_NONBLOCK on macOS
                    }
                    #[cfg(target_os = "linux")]
                    {
                        use std::os::unix::fs::OpenOptionsExt;
                        opts.custom_flags(0x0800); // O_NONBLOCK on Linux
                    }
                    opts.open(p).unwrap_or_else(|e| {
                        eprintln!("paper-session failed to open {p}: {e}");
                        std::process::exit(1);
                    })
                };
                let fd_meta = file.metadata().unwrap_or_else(|e| {
                    eprintln!("paper-session failed to fstat {p}: {e}");
                    std::process::exit(1);
                });
                if !fd_meta.is_file() {
                    eprintln!(
                        "paper-session: positional input path must be a regular input file (opened FD is not regular: {p})"
                    );
                    std::process::exit(2);
                }
                Box::new(io::BufReader::new(file))
            } else {
                if offline_batch_size > 1 || summary_only {
                    eprintln!(
                        "paper-session: --offline-batch-size > 1 and --summary-only are only permitted for offline regular-file replays, not live stdin"
                    );
                    std::process::exit(2);
                }
                Box::new(io::BufReader::new(io::stdin()))
            };
            let spec_raw = fs::read_to_string(&spec_path)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", spec_path.display()));
            let spec: SessionSpec = serde_json::from_str(&spec_raw).expect("invalid SessionSpec json");
            let actual_exe_sha = hash_current_executable().unwrap_or_else(|e| {
                eprintln!("paper-session executable hash: {e}");
                std::process::exit(1);
            });
            if spec.engine_sha256 != actual_exe_sha {
                eprintln!(
                    "paper-session provenance mismatch: spec engine_sha256={} != running binary {}",
                    spec.engine_sha256, actual_exe_sha
                );
                std::process::exit(1);
            }
            let mut session = PaperSession::open(&db_path, spec).unwrap_or_else(|e| {
                eprintln!("paper-session open: {e}");
                std::process::exit(1);
            });
            let mut stdout = io::BufWriter::new(io::stdout());
            let mut submitted_count: usize = 0;
            let mut duplicates: usize = 0;
            let mut last_seq: u64 = 0;
            let mut last_row_hash: Option<String> = None;

            if offline_batch_size == 1 {
                for line in reader.lines() {
                    let raw = line.expect("read input line");
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let env: Envelope = serde_json::from_str(trimmed).unwrap_or_else(|e| {
                        eprintln!("paper-session envelope parse: {e}");
                        std::process::exit(1);
                    });
                    let sub = session.submit(env).unwrap_or_else(|e| {
                        eprintln!("paper-session submit: {e}");
                        std::process::exit(1);
                    });
                    submitted_count += 1;
                    if sub.duplicate {
                        duplicates += 1;
                    }
                    last_seq = sub.receipt.seq;
                    last_row_hash = Some(sub.row_hash.clone());
                    if !summary_only {
                        writeln!(stdout, "{}", serde_json::to_string(&sub).unwrap()).unwrap();
                        stdout.flush().unwrap();
                    }
                }
            } else {
                let mut batch: Vec<Envelope> = Vec::with_capacity(offline_batch_size);
                let mut flush_batch = |session: &mut PaperSession,
                                       batch: &mut Vec<Envelope>,
                                       stdout: &mut io::BufWriter<io::Stdout>| {
                    if batch.is_empty() {
                        return;
                    }
                    let subs = session
                        .submit_batch(std::mem::take(batch))
                        .unwrap_or_else(|e| {
                            eprintln!("paper-session submit_batch: {e}");
                            std::process::exit(1);
                        });
                    for sub in subs {
                        submitted_count += 1;
                        if sub.duplicate {
                            duplicates += 1;
                        }
                        last_seq = sub.receipt.seq;
                        last_row_hash = Some(sub.row_hash.clone());
                        if !summary_only {
                            writeln!(stdout, "{}", serde_json::to_string(&sub).unwrap()).unwrap();
                        }
                    }
                    if !summary_only {
                        stdout.flush().unwrap();
                    }
                };
                for line in reader.lines() {
                    let raw = line.expect("read input line");
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let env: Envelope = serde_json::from_str(trimmed).unwrap_or_else(|e| {
                        eprintln!("paper-session envelope parse: {e}");
                        std::process::exit(1);
                    });
                    batch.push(env);
                    if batch.len() >= offline_batch_size {
                        flush_batch(&mut session, &mut batch, &mut stdout);
                    }
                }
                flush_batch(&mut session, &mut batch, &mut stdout);
            }
            if summary_only {
                let summary = serde_json::json!({
                    "submitted_count": submitted_count,
                    "duplicates": duplicates,
                    "last_seq": last_seq,
                    "last_row_hash": last_row_hash,
                    "offline_batch_size": offline_batch_size,
                });
                writeln!(stdout, "{}", serde_json::to_string(&summary).unwrap()).unwrap();
                stdout.flush().unwrap();
            }
        }
        Some("paper-session-verify") => {
            use daytrader_core::journal::{hash_current_executable, PaperSession, SessionSpec};
            let db_path = PathBuf::from(args.get(2).expect("paper-session-verify requires db path"));
            let spec_path = PathBuf::from(args.get(3).expect("paper-session-verify requires spec json path"));
            let spec_raw = fs::read_to_string(&spec_path)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", spec_path.display()));
            let spec: SessionSpec = serde_json::from_str(&spec_raw).expect("invalid SessionSpec json");
            let actual_exe_sha = hash_current_executable().unwrap_or_else(|e| {
                eprintln!("paper-session-verify executable hash: {e}");
                std::process::exit(1);
            });
            if spec.engine_sha256 != actual_exe_sha {
                eprintln!(
                    "paper-session-verify provenance mismatch: spec engine_sha256={} != running binary {}",
                    spec.engine_sha256, actual_exe_sha
                );
                std::process::exit(1);
            }
            match PaperSession::verify_existing(&db_path, spec) {
                Ok(latest) => println!("{}", serde_json::to_string_pretty(&latest).unwrap()),
                Err(e) => {
                    eprintln!("paper-session-verify: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("live-paper-stream") => {
            use daytrader_core::journal::{hash_current_executable, Envelope, PaperSession, SessionSpec};
            use std::io::{self, BufRead, Write};

            #[derive(serde::Deserialize)]
            #[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
            enum StreamOp {
                Batch { envelopes: Vec<Envelope> },
                Status,
                Shutdown,
            }

            const MAX_BATCH_ENVELOPES: usize = 50_000;
            const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

            fn read_bounded_line<R: BufRead>(
                reader: &mut R,
                buf: &mut Vec<u8>,
                max_bytes: usize,
            ) -> Result<Option<usize>, String> {
                buf.clear();
                let mut total = 0usize;
                loop {
                    let available = match reader.fill_buf() {
                        Ok(b) => b,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(format!("read error: {e}")),
                    };
                    if available.is_empty() {
                        return Ok(if total == 0 { None } else { Some(total) });
                    }
                    if let Some(pos) = available.iter().position(|&b| b == b'\n') {
                        let take = pos + 1;
                        if total.saturating_add(take) > max_bytes {
                            reader.consume(take);
                            return Err("live-paper-stream frame exceeds 32 MiB cap".into());
                        }
                        buf.extend_from_slice(&available[..take]);
                        reader.consume(take);
                        total += take;
                        return Ok(Some(total));
                    }
                    let len = available.len();
                    if total.saturating_add(len) > max_bytes {
                        reader.consume(len);
                        return Err("live-paper-stream frame exceeds 32 MiB cap".into());
                    }
                    buf.extend_from_slice(available);
                    reader.consume(len);
                    total += len;
                }
            }

            fn write_resp<W: Write>(out: &mut W, payload: &serde_json::Value) -> bool {
                match serde_json::to_string(payload) {
                    Ok(line) => writeln!(out, "{line}").is_ok() && out.flush().is_ok(),
                    Err(_) => false,
                }
            }

            let Some(db_arg) = args.get(2) else {
                eprintln!("live-paper-stream requires db path");
                std::process::exit(1);
            };
            let Some(spec_arg) = args.get(3) else {
                eprintln!("live-paper-stream requires spec json path");
                std::process::exit(1);
            };
            let db_path = PathBuf::from(db_arg);
            let spec_path = PathBuf::from(spec_arg);
            let spec_raw = fs::read_to_string(&spec_path).unwrap_or_else(|e| {
                eprintln!("live-paper-stream failed to read {}: {e}", spec_path.display());
                std::process::exit(1);
            });
            let spec: SessionSpec = serde_json::from_str(&spec_raw).unwrap_or_else(|e| {
                eprintln!("live-paper-stream invalid SessionSpec json: {e}");
                std::process::exit(1);
            });
            let actual_exe_sha = hash_current_executable().unwrap_or_else(|e| {
                eprintln!("live-paper-stream executable hash: {e}");
                std::process::exit(1);
            });
            if spec.engine_sha256 != actual_exe_sha {
                eprintln!(
                    "live-paper-stream provenance mismatch: spec engine_sha256={} != running binary {}",
                    spec.engine_sha256, actual_exe_sha
                );
                std::process::exit(1);
            }
            let mut session = PaperSession::open(&db_path, spec).unwrap_or_else(|e| {
                eprintln!("live-paper-stream open: {e}");
                std::process::exit(1);
            });

            let stdin = io::stdin();
            let mut reader = io::BufReader::new(stdin.lock());
            let mut stdout = io::BufWriter::new(io::stdout());
            let mut buf = Vec::with_capacity(64 * 1024);

            loop {
                match read_bounded_line(&mut reader, &mut buf, MAX_FRAME_BYTES) {
                    Ok(None) => break,
                    Ok(Some(_)) => {}
                    Err(e) => {
                        let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                        std::process::exit(2);
                    }
                }
                let raw = match std::str::from_utf8(&buf) {
                    Ok(s) => s.trim(),
                    Err(e) => {
                        let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": format!("invalid utf-8 frame: {e}")}));
                        std::process::exit(2);
                    }
                };
                if raw.is_empty() {
                    continue;
                }
                let op: StreamOp = match serde_json::from_str(raw) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": format!("invalid stream op: {e}")}));
                        std::process::exit(2);
                    }
                };
                match op {
                    StreamOp::Status => match session.status_snapshot() {
                        Ok(st) => {
                            if !write_resp(&mut stdout, &serde_json::json!({"ok": true, "status": st})) {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                            std::process::exit(1);
                        }
                    },
                    StreamOp::Batch { envelopes } => {
                        if envelopes.len() > MAX_BATCH_ENVELOPES {
                            let _ = write_resp(
                                &mut stdout,
                                &serde_json::json!({"ok": false, "error": format!("batch size {} exceeds cap {}", envelopes.len(), MAX_BATCH_ENVELOPES)}),
                            );
                            std::process::exit(2);
                        }
                        match session.submit_batch(envelopes) {
                            Ok(subs) => {
                                let dup_cnt = subs.iter().filter(|s| s.duplicate).count();
                                let applied_cnt = subs.len() - dup_cnt;
                                match session.status_snapshot() {
                                    Ok(st) => {
                                        if !write_resp(
                                            &mut stdout,
                                            &serde_json::json!({
                                                "ok": true,
                                                "applied": applied_cnt,
                                                "duplicates": dup_cnt,
                                                "status": st,
                                            }),
                                        ) {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                                        std::process::exit(1);
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                                std::process::exit(1);
                            }
                        }
                    }
                    StreamOp::Shutdown => {
                        if let Err(e) = session.checkpoint_wal() {
                            let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                            std::process::exit(1);
                        }
                        match session.status_snapshot() {
                            Ok(st) => {
                                let _ = write_resp(
                                    &mut stdout,
                                    &serde_json::json!({"ok": true, "shutdown": true, "status": st}),
                                );
                                break;
                            }
                            Err(e) => {
                                let _ = write_resp(&mut stdout, &serde_json::json!({"ok": false, "error": e}));
                                std::process::exit(1);
                            }
                        }
                    }
                }
            }
        }
        Some("engine-batch") => engine_batch::run(),
        Some("fast-fno-audit") => {
            use daytrader_core::fast_audit::{run_fast_fno_audit, FastFnoAuditRequest};
            use daytrader_core::journal::hash_current_executable;
            let Some(req_arg) = args.get(2) else {
                eprintln!("fast-fno-audit requires request json path");
                std::process::exit(1);
            };
            let req_path = PathBuf::from(req_arg);
            let req_raw = fs::read_to_string(&req_path).unwrap_or_else(|e| {
                eprintln!("fast-fno-audit failed to read {}: {e}", req_path.display());
                std::process::exit(1);
            });
            let req: FastFnoAuditRequest = serde_json::from_str(&req_raw).unwrap_or_else(|e| {
                eprintln!("fast-fno-audit invalid request json: {e}");
                std::process::exit(1);
            });
            let actual_exe_sha = hash_current_executable().unwrap_or_else(|e| {
                eprintln!("fast-fno-audit executable hash: {e}");
                std::process::exit(1);
            });
            if req.engine_sha256 != actual_exe_sha {
                eprintln!(
                    "fast-fno-audit provenance mismatch: request engine_sha256={} != running binary {}",
                    req.engine_sha256, actual_exe_sha
                );
                std::process::exit(1);
            }
            match run_fast_fno_audit(req) {
                Ok(resp) => println!("{}", serde_json::to_string(&resp).unwrap()),
                Err(e) => {
                    eprintln!("fast-fno-audit: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("fast-fno-chained-audit") => {
            use daytrader_core::fast_audit::{
                run_fast_fno_chained_audit, FastFnoChainedAuditRequest,
            };
            use daytrader_core::journal::hash_current_executable;
            let Some(req_arg) = args.get(2) else {
                eprintln!("fast-fno-chained-audit requires request json path");
                std::process::exit(1);
            };
            let req_path = PathBuf::from(req_arg);
            let req_raw = fs::read_to_string(&req_path).unwrap_or_else(|e| {
                eprintln!("fast-fno-chained-audit failed to read {}: {e}", req_path.display());
                std::process::exit(1);
            });
            let req: FastFnoChainedAuditRequest = serde_json::from_str(&req_raw).unwrap_or_else(|e| {
                eprintln!("fast-fno-chained-audit invalid request json: {e}");
                std::process::exit(1);
            });
            let actual_exe_sha = hash_current_executable().unwrap_or_else(|e| {
                eprintln!("fast-fno-chained-audit executable hash: {e}");
                std::process::exit(1);
            });
            if req.engine_sha256 != actual_exe_sha {
                eprintln!(
                    "fast-fno-chained-audit provenance mismatch: request engine_sha256={} != running binary {}",
                    req.engine_sha256, actual_exe_sha
                );
                std::process::exit(1);
            }
            match run_fast_fno_chained_audit(req) {
                Ok(resp) => println!("{}", serde_json::to_string(&resp).unwrap()),
                Err(e) => {
                    eprintln!("fast-fno-chained-audit: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("scan-archive-day") => {
            use daytrader_core::fast_audit::scan_archive_day;
            let Some(day_arg) = args.get(2) else {
                eprintln!("scan-archive-day requires archive day directory path");
                std::process::exit(1);
            };
            let day_dir = PathBuf::from(day_arg);
            let asof = args
                .get(3)
                .cloned()
                .unwrap_or_else(|| "9999-12-31".to_string());
            let max_workers = args.get(4).and_then(|s| s.parse::<usize>().ok());
            match scan_archive_day(&day_dir, &asof, max_workers) {
                Ok(scan) => println!("{}", serde_json::to_string(&scan).unwrap()),
                Err(e) => {
                    eprintln!("scan-archive-day: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("vrp-condor-stress") => run_vrp_condor_stress(),
        Some("broker-wal-verify") => {
            use daytrader_core::broker_wal::BrokerAckJournal;
            let Some(db_arg) = args.get(2) else {
                eprintln!("broker-wal-verify requires sqlite db path");
                std::process::exit(1);
            };
            match BrokerAckJournal::verify_existing(&PathBuf::from(db_arg)) {
                Ok(summary) => println!("{}", serde_json::to_string(&summary).unwrap()),
                Err(e) => {
                    eprintln!("broker-wal-verify: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some("bench") => {
            let n = args
                .get(2)
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(100);
            run_bench(n);
        }
        Some(other) => {
            eprintln!(
                "Usage: daytrader-cli [replay-demo | replay-archive [path] | engine-batch | paper-session | paper-session-verify | live-paper-stream | broker-wal-verify <db> | bench <sessions>] (got {other})"
            );
            std::process::exit(1);
        }
    }
}
