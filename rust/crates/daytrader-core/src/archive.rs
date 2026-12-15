//! Native Rust reader & multi-day replay runner for `MarketRecorder` archives (`.jsonl` & `.jsonl.gz`).
//!
//! Reads date-partitioned archives produced by the Python Upstox v3 `MarketRecorder`
//! (`data/archive/date=YYYY-MM-DD/{bars_1m,equity_ticks,nifty_option_chain,nifty_option_ticks}.jsonl.gz`
//! plus optional `instruments.json`), converts INR floats to `FixedPrice`, deduplicates,
//! sorts causally by timestamp, and replays each trading session cleanly through `TradingKernel`.

use crate::cache::BookSummary;
use crate::clock::{ist_ymd_hms_to_ns, ns_to_ist_date, parse_hms, parse_ymd};
use crate::events::{
    BarEvent, KernelEvent, OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent,
};
use crate::instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight};
use crate::kernel::{ReplayReport, TradingKernel};
use crate::money::FixedPrice;
use crate::risk::Policy;
use crate::strategy::{EquityOrbVwapStrategy, IndexFnoVerticalSpreadStrategy};
use flate2::read::MultiGzDecoder;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

#[derive(Debug, Deserialize)]
struct ArchiveEnvelope {
    event_type: String,
    payload: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct PyBarPayload {
    ts_open_ns: i64,
    ts_close_ns: i64,
    instrument_id: String,
    interval_sec: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: i64,
    vwap: f64,
    #[serde(default)]
    oi: i64,
}

#[derive(Debug, Deserialize)]
struct PyTickPayload {
    ts_event_ns: i64,
    instrument_id: String,
    ltp: f64,
    #[serde(default)]
    bid: f64,
    #[serde(default)]
    ask: f64,
    #[serde(default)]
    bid_qty: i64,
    #[serde(default)]
    ask_qty: i64,
    #[serde(default)]
    volume: i64,
    #[serde(default)]
    oi: i64,
    iv: Option<f64>,
    delta: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct PyStrikePayload {
    strike: f64,
    call_id: Option<String>,
    put_id: Option<String>,
    #[serde(default)]
    call_ltp: f64,
    #[serde(default)]
    put_ltp: f64,
    #[serde(default)]
    call_iv: f64,
    #[serde(default)]
    put_iv: f64,
    #[serde(default)]
    call_delta: f64,
    #[serde(default)]
    put_delta: f64,
}

#[derive(Debug, Deserialize)]
struct PyChainPayload {
    ts_event_ns: i64,
    underlying: String,
    expiry: String,
    spot_price: f64,
    strikes: Vec<PyStrikePayload>,
}

#[derive(Debug, Deserialize)]
struct InstrumentMetaJson {
    canonical_id: String,
    symbol: String,
    segment: String,
    exchange: String,
    #[serde(default = "default_tick")]
    tick_size: f64,
    #[serde(default = "default_lot")]
    lot_size: i64,
    #[serde(default)]
    freeze_quantity: i64,
    isin: Option<String>,
    underlying: Option<String>,
    expiry: Option<String>,
    strike: Option<f64>,
    right: Option<String>,
    #[serde(default)]
    is_asm_esm: bool,
    upstox_key: Option<String>,
    zerodha_symbol: Option<String>,
}

fn default_tick() -> f64 {
    0.05
}
fn default_lot() -> i64 {
    1
}

fn event_sort_key(ev: &KernelEvent) -> (i64, u8, String) {
    match ev {
        // Order at identical timestamp: Tick (0) -> Bar (1) -> OptionChain (2) -> Timer (3)
        KernelEvent::Tick(t) => (t.ts_event_ns, 0, t.instrument_id.clone()),
        KernelEvent::Bar(b) => (b.ts_close_ns, 1, b.instrument_id.clone()),
        KernelEvent::OptionChain(c) => (c.ts_event_ns, 2, format!("{}:{}", c.underlying, c.expiry)),
        KernelEvent::Timer { ts_ns } => (*ts_ns, 3, String::new()),
        _ => (0, 9, String::new()),
    }
}

fn event_ts_ns(ev: &KernelEvent) -> Option<i64> {
    match ev {
        KernelEvent::Tick(t) => Some(t.ts_event_ns),
        KernelEvent::Bar(b) => Some(b.ts_close_ns),
        KernelEvent::OptionChain(c) => Some(c.ts_event_ns),
        KernelEvent::Timer { ts_ns } => Some(*ts_ns),
        _ => None,
    }
}

fn validate_archive_events_date(events: &[KernelEvent], expected_date: &str) -> Result<(), String> {
    if parse_ymd(expected_date).is_none() {
        return Err(format!("invalid archive partition date: date={expected_date}"));
    }
    for ev in events {
        if let Some(ts_ns) = event_ts_ns(ev) {
            let ev_date = ns_to_ist_date(ts_ns);
            if ev_date != expected_date {
                return Err(format!(
                    "mispartitioned archive row in date={expected_date}: event IST date {ev_date} != {expected_date}"
                ));
            }
        }
    }
    Ok(())
}

fn event_dedup_key(ev: &KernelEvent) -> String {
    match ev {
        KernelEvent::Bar(b) => format!("B|{}|{}|{}", b.instrument_id, b.interval_sec, b.ts_open_ns),
        // Preserve depth-only updates at the same timestamp and trade price.
        KernelEvent::Tick(t) => format!(
            "T|{}|{}|{}|{}|{}|{}|{}|{}|{}|{:?}|{:?}",
            t.instrument_id,
            t.ts_event_ns,
            t.ltp.0,
            t.bid.0,
            t.ask.0,
            t.bid_qty,
            t.ask_qty,
            t.volume,
            t.oi,
            t.iv,
            t.delta
        ),
        KernelEvent::OptionChain(c) => format!("C|{}|{}|{}", c.underlying, c.expiry, c.ts_event_ns),
        _ => String::new(),
    }
}

pub fn load_archive_file(path: &Path) -> Result<Vec<KernelEvent>, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let reader: Box<dyn Read> = if path.extension().and_then(|s| s.to_str()) == Some("gz") {
        Box::new(MultiGzDecoder::new(file))
    } else {
        Box::new(file)
    };
    let buf = BufReader::new(reader);
    let mut events = Vec::new();
    for (idx, line_res) in buf.lines().enumerate() {
        let line = line_res.map_err(|e| format!("read {}:{}: {e}", path.display(), idx + 1))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let env: ArchiveEnvelope = serde_json::from_str(trimmed)
            .map_err(|e| format!("json {}:{}: {e}", path.display(), idx + 1))?;
        match env.event_type.as_str() {
            "BarEvent" => {
                let p: PyBarPayload = serde_json::from_value(env.payload)
                    .map_err(|e| format!("BarEvent {}:{}: {e}", path.display(), idx + 1))?;
                events.push(KernelEvent::Bar(BarEvent {
                    ts_open_ns: p.ts_open_ns,
                    ts_close_ns: p.ts_close_ns,
                    instrument_id: p.instrument_id,
                    interval_sec: p.interval_sec,
                    open: FixedPrice::from_inr(p.open),
                    high: FixedPrice::from_inr(p.high),
                    low: FixedPrice::from_inr(p.low),
                    close: FixedPrice::from_inr(p.close),
                    volume: p.volume,
                    vwap: FixedPrice::from_inr(p.vwap),
                    oi: p.oi,
                }));
            }
            "TickEvent" => {
                let p: PyTickPayload = serde_json::from_value(env.payload)
                    .map_err(|e| format!("TickEvent {}:{}: {e}", path.display(), idx + 1))?;
                events.push(KernelEvent::Tick(TickEvent {
                    ts_event_ns: p.ts_event_ns,
                    instrument_id: p.instrument_id,
                    ltp: FixedPrice::from_inr(p.ltp),
                    bid: FixedPrice::from_inr(p.bid),
                    ask: FixedPrice::from_inr(p.ask),
                    bid_qty: p.bid_qty,
                    ask_qty: p.ask_qty,
                    volume: p.volume,
                    oi: p.oi,
                    iv: p.iv,
                    delta: p.delta,
                }));
            }
            "OptionChainSnapshotEvent" => {
                let p: PyChainPayload = serde_json::from_value(env.payload).map_err(|e| {
                    format!(
                        "OptionChainSnapshotEvent {}:{}: {e}",
                        path.display(),
                        idx + 1
                    )
                })?;
                let strikes = p
                    .strikes
                    .into_iter()
                    .map(|s| OptionStrikeQuote {
                        strike: FixedPrice::from_inr(s.strike),
                        call_id: s.call_id,
                        put_id: s.put_id,
                        call_ltp: FixedPrice::from_inr(s.call_ltp),
                        put_ltp: FixedPrice::from_inr(s.put_ltp),
                        call_iv: s.call_iv,
                        put_iv: s.put_iv,
                        call_delta: s.call_delta,
                        put_delta: s.put_delta,
                    })
                    .collect();
                events.push(KernelEvent::OptionChain(OptionChainSnapshotEvent {
                    ts_event_ns: p.ts_event_ns,
                    underlying: p.underlying,
                    expiry: p.expiry,
                    spot_price: FixedPrice::from_inr(p.spot_price),
                    strikes,
                }));
            }
            _ => {}
        }
    }
    Ok(events)
}

fn infer_instrument_from_id(id: &str) -> Option<Instrument> {
    let parts: Vec<&str> = id.split(':').collect();
    match parts.as_slice() {
        ["NSE", "EQ", sym] => Some(Instrument::equity_mis(sym, "UNKNOWN", false)),
        [exch, "OPT", und, expiry, strike_s, right_s] => {
            let strike: f64 = strike_s.parse().ok()?;
            let right = match *right_s {
                "CE" => OptionRight::Ce,
                "PE" => OptionRight::Pe,
                _ => return None,
            };
            let exchange = if *exch == "BFO" {
                Exchange::Bfo
            } else {
                Exchange::Nfo
            };
            let (lot, freeze) = match *und {
                "NIFTY" => (65, 1755),
                "BANKNIFTY" => (30, 900),
                "FINNIFTY" => (60, 1800),
                "MIDCPNIFTY" => (120, 4200),
                "SENSEX" => (20, 1000),
                _ => (1, 0),
            };
            Some(Instrument::index_option(
                und, expiry, strike, right, lot, freeze, exchange,
            ))
        }
        [exch, "FUT", und, expiry] => {
            let exchange = if *exch == "BFO" {
                Exchange::Bfo
            } else {
                Exchange::Nfo
            };
            let (lot, freeze) = match *und {
                "NIFTY" => (65, 1755),
                "BANKNIFTY" => (30, 900),
                _ => (1, 0),
            };
            Some(Instrument::index_future(und, expiry, lot, freeze, exchange))
        }
        _ => None,
    }
}

fn load_instruments_meta(day_dir: &Path, registry: &mut InstrumentRegistry) {
    let meta_path = day_dir.join("instruments.json");
    let Ok(raw) = fs::read_to_string(&meta_path) else {
        return;
    };
    let Ok(items) = serde_json::from_str::<Vec<InstrumentMetaJson>>(&raw) else {
        return;
    };
    for m in items {
        let exchange = match m.exchange.to_uppercase().as_str() {
            "NFO" => Exchange::Nfo,
            "BSE" => Exchange::Bse,
            "BFO" => Exchange::Bfo,
            _ => Exchange::Nse,
        };
        let mut inst = match m.segment.to_uppercase().as_str() {
            "INDEX_OPTION" => {
                let right = if m
                    .right
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case("PE"))
                {
                    OptionRight::Pe
                } else {
                    OptionRight::Ce
                };
                Instrument::index_option(
                    m.underlying.as_deref().unwrap_or("NIFTY"),
                    m.expiry.as_deref().unwrap_or("2026-11-26"),
                    m.strike.unwrap_or(0.0),
                    right,
                    m.lot_size.max(1),
                    m.freeze_quantity,
                    exchange,
                )
            }
            "INDEX_FUTURE" => Instrument::index_future(
                m.underlying.as_deref().unwrap_or("NIFTY"),
                m.expiry.as_deref().unwrap_or("2026-11-26"),
                m.lot_size.max(1),
                m.freeze_quantity,
                exchange,
            ),
            _ => Instrument::equity_mis(
                &m.symbol,
                m.isin.as_deref().unwrap_or("UNKNOWN"),
                m.is_asm_esm,
            ),
        };
        inst.canonical_id = m.canonical_id;
        let normalized_tick = if m.tick_size >= 1.0 {
            m.tick_size / 100.0
        } else {
            m.tick_size
        };
        inst.tick_size = FixedPrice::from_inr(normalized_tick.max(0.01));
        inst.upstox_key = m.upstox_key;
        inst.zerodha_symbol = m.zerodha_symbol;
        registry.register(inst);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DayReplaySummary {
    pub trade_date: String,
    pub equity_instruments: usize,
    pub option_chain_snapshots: usize,
    pub report: ReplayReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiDayArchiveReport {
    pub archive_path: String,
    pub days_replayed: usize,
    pub total_events: usize,
    pub total_fills: usize,
    pub all_reconciled_clean: bool,
    pub aggregate_books: BTreeMap<String, AggregateBookMetrics>,
    pub per_day: Vec<DayReplaySummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AggregateBookMetrics {
    pub initial_capital: f64,
    pub total_gross_pnl: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub total_net_pnl: f64,
    pub total_net_pnl_pct: f64,
    pub total_fills: u64,
    pub positive_net_days: usize,
    pub trading_days_with_fills: usize,
    pub worst_day_net_pnl: f64,
    pub best_day_net_pnl: f64,
}

fn r2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn discover_day_dirs(root: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    if !root.exists() {
        return Err(format!("archive path does not exist: {}", root.display()));
    }
    if root.is_file() {
        let name = root
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .and_then(|s| s.strip_prefix("date="))
            .unwrap_or("unknown")
            .to_string();
        return Ok(vec![(name, root.to_path_buf())]);
    }
    if let Some(fname) = root.file_name().and_then(|s| s.to_str()) {
        if let Some(d) = fname.strip_prefix("date=") {
            return Ok(vec![(d.to_string(), root.to_path_buf())]);
        }
    }
    let mut days = Vec::new();
    for entry in fs::read_dir(root).map_err(|e| format!("read_dir {}: {e}", root.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let p = entry.path();
        if p.is_dir() {
            if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                if let Some(d) = fname.strip_prefix("date=") {
                    days.push((d.to_string(), p));
                }
            }
        }
    }
    days.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(days)
}

/// Replay one day folder (or an entire multi-day `data/archive` tree) through `TradingKernel`.
pub fn replay_archive_path(
    archive_path: &Path,
    policy: &Policy,
    sim_seed: u64,
) -> Result<MultiDayArchiveReport, String> {
    let day_entries = discover_day_dirs(archive_path)?;
    if day_entries.is_empty() {
        return Err(format!(
            "no date=YYYY-MM-DD archive directories found under {}",
            archive_path.display()
        ));
    }

    let mut per_day = Vec::new();
    let mut total_events = 0usize;
    let mut total_fills = 0usize;
    let mut all_clean = true;
    let mut agg: BTreeMap<String, AggregateBookMetrics> = BTreeMap::new();
    for (bname, bcfg) in &policy.books {
        agg.insert(
            bname.clone(),
            AggregateBookMetrics {
                initial_capital: bcfg.initial_capital_inr,
                ..Default::default()
            },
        );
    }

    for (day_idx, (day_label, path)) in day_entries.into_iter().enumerate() {
        let mut reg = InstrumentRegistry::new();
        let mut raw_events = Vec::new();

        if path.is_file() {
            raw_events.extend(load_archive_file(&path)?);
        } else {
            load_instruments_meta(&path, &mut reg);
            let mut files: Vec<PathBuf> = Vec::new();
            for entry in fs::read_dir(&path)
                .map_err(|e| format!("read_dir {}: {e}", path.display()))?
            {
                let p = entry
                    .map_err(|e| format!("read_dir entry {}: {e}", path.display()))?
                    .path();
                if p.is_file() {
                    let s = p.to_string_lossy();
                    if s.ends_with(".jsonl") || s.ends_with(".jsonl.gz") {
                        files.push(p);
                    }
                }
            }
            files.sort();
            for f in files {
                raw_events.extend(load_archive_file(&f)?);
            }
        }

        if raw_events.is_empty() {
            continue;
        }

        if day_label != "unknown" {
            validate_archive_events_date(&raw_events, &day_label)?;
        } else {
            let inferred_date = ns_to_ist_date(event_sort_key(&raw_events[0]).0);
            validate_archive_events_date(&raw_events, &inferred_date)?;
        }

        // Deduplicate & sort strictly causally
        let mut seen = HashSet::with_capacity(raw_events.len());
        let mut events: Vec<KernelEvent> = raw_events
            .into_iter()
            .filter(|ev| seen.insert(event_dedup_key(ev)))
            .collect();
        events.sort_by_key(event_sort_key);

        // Auto-register any instruments present in the archive not already in instruments.json
        let mut eq_universe: BTreeSet<String> = BTreeSet::new();
        let mut chain_count = 0usize;
        for ev in &events {
            match ev {
                KernelEvent::Bar(b) => {
                    if reg.get(&b.instrument_id).is_none() {
                        if let Some(inst) = infer_instrument_from_id(&b.instrument_id) {
                            reg.register(inst);
                        }
                    }
                    if b.instrument_id.starts_with("NSE:EQ:") {
                        eq_universe.insert(b.instrument_id.clone());
                    }
                }
                KernelEvent::Tick(t) => {
                    if reg.get(&t.instrument_id).is_none() {
                        if let Some(inst) = infer_instrument_from_id(&t.instrument_id) {
                            reg.register(inst);
                        }
                    }
                    if t.instrument_id.starts_with("NSE:EQ:") {
                        eq_universe.insert(t.instrument_id.clone());
                    }
                }
                KernelEvent::OptionChain(c) => {
                    chain_count += 1;
                    for row in &c.strikes {
                        for oid in [&row.call_id, &row.put_id].into_iter().flatten() {
                            if reg.get(oid).is_none() {
                                if let Some(inst) = infer_instrument_from_id(oid) {
                                    reg.register(inst);
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        let start_ns = match &events[0] {
            KernelEvent::Tick(t) => t.ts_event_ns,
            KernelEvent::Bar(b) => b.ts_open_ns,
            KernelEvent::OptionChain(c) => c.ts_event_ns,
            _ => 0,
        };
        let last_ts_ns = events
            .last()
            .and_then(event_ts_ns)
            .unwrap_or(start_ns);
        let resolved_date = if day_label == "unknown" {
            ns_to_ist_date(start_ns)
        } else {
            day_label
        };

        let mut required_books: BTreeSet<&'static str> = BTreeSet::new();
        if !eq_universe.is_empty() {
            required_books.insert("equity_mis");
        }
        if chain_count > 0 {
            required_books.insert("index_fno");
        }
        for inst in reg.all_instruments() {
            required_books.insert(inst.book_name());
        }
        let req_vec: Vec<&str> = required_books.into_iter().collect();
        policy.validate_required_books(&req_vec)?;

        let mut kernel = TradingKernel::new(
            policy.clone(),
            start_ns,
            reg,
            false,
            sim_seed + day_idx as u64,
        );
        if !eq_universe.is_empty() {
            kernel.add_strategy(Box::new(EquityOrbVwapStrategy::new(
                eq_universe.iter().cloned().collect(),
            )));
        }
        if chain_count > 0 {
            kernel.add_strategy(Box::new(IndexFnoVerticalSpreadStrategy::new(
                "NIFTY", 100.0, 1,
            )));
        }

        let n_ev = events.len();
        for ev in events {
            kernel.feed_event(ev);
        }
        // Inject 15:10 / 15:12 IST cutoff timers on incomplete sessions so resting entries
        // are cancelled and any unflattened open exposure is accurately surfaced.
        if let Some((y, m, d)) = parse_ymd(&resolved_date) {
            if let Some((ch, cm, cs)) = parse_hms(&policy.sebi_and_session.no_new_entries_ist) {
                let cutoff_ns = ist_ymd_hms_to_ns(y, m, d, ch, cm, cs);
                if last_ts_ns < cutoff_ns {
                    kernel.feed_event(KernelEvent::Timer { ts_ns: cutoff_ns });
                }
            }
            if let Some((fh, fm, fs)) = parse_hms(&policy.sebi_and_session.hard_flatten_ist) {
                let flatten_ns = ist_ymd_hms_to_ns(y, m, d, fh, fm, fs);
                if last_ts_ns < flatten_ns {
                    kernel.feed_event(KernelEvent::Timer { ts_ns: flatten_ns });
                }
            }
        }
        let report = kernel.report(n_ev);
        total_events += report.events_processed;
        total_fills += report.fills_total;
        all_clean &= report.reconcile_clean;

        for (bname, bsum) in &report.books {
            if let Some(m) = agg.get_mut(bname) {
                update_agg(m, bsum);
            }
        }
        per_day.push(DayReplaySummary {
            trade_date: resolved_date,
            equity_instruments: eq_universe.len(),
            option_chain_snapshots: chain_count,
            report,
        });
    }

    for m in agg.values_mut() {
        m.total_gross_pnl = r2(m.total_gross_pnl);
        m.total_fees = r2(m.total_fees);
        m.total_slippage = r2(m.total_slippage);
        m.total_net_pnl = r2(m.total_net_pnl);
        m.worst_day_net_pnl = r2(m.worst_day_net_pnl);
        m.best_day_net_pnl = r2(m.best_day_net_pnl);
        if m.initial_capital > 0.0 {
            m.total_net_pnl_pct =
                ((m.total_net_pnl / m.initial_capital) * 100_000.0).round() / 1000.0;
        }
    }

    Ok(MultiDayArchiveReport {
        archive_path: archive_path.display().to_string(),
        days_replayed: per_day.len(),
        total_events,
        total_fills,
        all_reconciled_clean: all_clean,
        aggregate_books: agg,
        per_day,
    })
}

fn update_agg(m: &mut AggregateBookMetrics, bsum: &BookSummary) {
    m.total_gross_pnl += bsum.gross_pnl;
    m.total_fees += bsum.total_fees;
    m.total_slippage += bsum.total_slippage;
    m.total_net_pnl += bsum.net_pnl;
    m.total_fills += bsum.fills_count;
    if bsum.fills_count > 0 {
        m.trading_days_with_fills += 1;
        if bsum.net_pnl > 0.0 {
            m.positive_net_days += 1;
        }
        if m.trading_days_with_fills == 1 || bsum.net_pnl < m.worst_day_net_pnl {
            m.worst_day_net_pnl = bsum.net_pnl;
        }
        if m.trading_days_with_fills == 1 || bsum.net_pnl > m.best_day_net_pnl {
            m.best_day_net_pnl = bsum.net_pnl;
        }
    }
}

#[cfg(test)]
mod depth_tests {
    use super::*;
    #[test]
    fn dedup_retains_depth_updates_at_the_same_trade_price() {
        let mut tick = TickEvent {
            ts_event_ns: 123,
            instrument_id: "NSE:EQ:SBIN".into(),
            ltp: FixedPrice::from_inr(100.0),
            bid: FixedPrice::from_inr(99.0),
            ask: FixedPrice::from_inr(101.0),
            bid_qty: 10,
            ask_qty: 20,
            volume: 1000,
            oi: 0,
            iv: None,
            delta: None,
        };
        let first = event_dedup_key(&KernelEvent::Tick(tick.clone()));
        tick.bid_qty = 11;
        assert_ne!(first, event_dedup_key(&KernelEvent::Tick(tick)));
    }
}

#[cfg(test)]
mod gzip_member_tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn reads_all_gzip_members_written_by_append_recorder() {
        let path =
            std::env::temp_dir().join(format!("daytrader-members-{}.jsonl.gz", std::process::id()));
        let mut bytes = Vec::new();
        for ts in [1, 2] {
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            writeln!(
                gz,
                "{}",
                serde_json::json!({"event_type":"TickEvent","payload":{
                "ts_event_ns":ts,"instrument_id":"NSE:EQ:TEST","ltp":100.0}})
            )
            .unwrap();
            bytes.extend(gz.finish().unwrap());
        }
        fs::write(&path, bytes).unwrap();
        assert_eq!(load_archive_file(&path).unwrap().len(), 2);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_mispartitioned_date_and_injects_cutoff_timers_on_incomplete_session() {
        use crate::clock::ist_ymd_hms_to_ns;
        use crate::risk::Policy;

        let pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let tmp = std::env::temp_dir().join(format!(
            "daytrader-archive-sliceb-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp);

        // 1. Mispartitioned row (2026-11-26 inside date=2026-11-25) -> must return Err!
        let bad_day = tmp.join("bad").join("date=2026-11-25");
        fs::create_dir_all(&bad_day).unwrap();
        let ts_wrong = ist_ymd_hms_to_ns(2026, 11, 26, 10, 0, 0);
        fs::write(
            bad_day.join("equity_ticks.jsonl"),
            format!(
                "{}\n",
                serde_json::json!({
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": ts_wrong, "instrument_id": "NSE:EQ:SBIN", "ltp": 800.0}
                })
            ),
        )
        .unwrap();
        let err = replay_archive_path(&tmp.join("bad"), &pol, 42).unwrap_err();
        assert!(err.contains("mispartitioned"), "unexpected err: {err}");

        // 2. Incomplete session (09:15..09:40 IST with ORB breakout) -> 15:10/15:12 timers injected
        // so open exposure is surfaced and 15:12 emergency flatten order is emitted!
        let inc_day = tmp.join("inc").join("date=2026-11-20");
        fs::create_dir_all(&inc_day).unwrap();
        let start = ist_ymd_hms_to_ns(2026, 11, 20, 9, 15, 0);
        let mut lines = String::new();
        for m in 0..25i64 {
            let t_open = start + m * 60 * 1_000_000_000;
            let t_close = t_open + 60 * 1_000_000_000;
            let px = 1600.0 + (m as f64) * 0.15;
            lines.push_str(
                &serde_json::json!({
                    "event_type": "BarEvent",
                    "payload": {
                        "ts_open_ns": t_open,
                        "ts_close_ns": t_close,
                        "instrument_id": "NSE:EQ:ICICIBANK",
                        "interval_sec": 60,
                        "open": px,
                        "high": px + 0.5,
                        "low": px - 0.5,
                        "close": px + 0.2,
                        "volume": 30000,
                        "vwap": px - 0.1,
                        "oi": 0
                    }
                })
                .to_string(),
            );
            lines.push('\n');
        }
        fs::write(inc_day.join("bars_1m.jsonl"), lines).unwrap();
        let rep = replay_archive_path(&tmp.join("inc"), &pol, 42).unwrap();
        assert_eq!(rep.days_replayed, 1);
        assert_eq!(rep.total_events, 25);
        // Position was opened before feed stopped; 15:12 timer submitted flatten order without
        // faking a fill (no post-09:40 market data), so open exposure is accurately surfaced!
        let eq = &rep.per_day[0].report.books["equity_mis"];
        assert!(eq.open_positions > 0, "incomplete session should surface unflattened exposure");
        assert!(
            rep.per_day[0].report.orders_total >= 2,
            "15:12 cutoff timer must emit emergency flatten order on open exposure"
        );
        let _ = fs::remove_dir_all(&tmp);
    }
}
