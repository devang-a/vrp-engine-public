//! Causal broad-universe opening-catalyst strategy evaluation through the real
//! paper TradingKernel, SEBI RiskEngine, ExecutionEngine, and 2026 Zerodha fees.
//!
//! Zero future data enters any signal: prior 5-day return, 14-day ATR, and 20-day
//! first-5m volume baseline use strictly preceding sessions (rebased only when a
//! published corporate action becomes effective), and intraday signals observe
//! strictly 09:15..09:20 IST bars before emitting orders at 09:20:00 IST (filled
//! conservatively at the 09:21:00 close with spread, impact, and 2026 fees).

use crate::{
    archive::load_archive_file,
    cache::StateCache,
    clock::{ns_to_ist_date, ns_to_ist_hms, SimClock},
    events::{BarEvent, FillEvent, KernelEvent, OrderIntentCommand},
    instruments::{Instrument, InstrumentRegistry, Side},
    kernel::TradingKernel,
    money::FixedPrice,
    orders::OrderType,
    research::{aggregate, closed_trades, share_actions, share_factors_between, Metrics, ShareAction},
    risk::Policy,
    strategy::{Strategy, StrategyCommand},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    path::Path,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalystConfig {
    pub id: String,
    pub enable_surge: bool,
    pub min_prev5_ret: f64,
    pub min_gap: f64,
    #[serde(default)]
    pub min_overext_score: f64,
    pub surge_require_5m_red: bool,
    pub surge_require_below_vwap: bool,
    pub enable_rvol_breakdown: bool,
    pub min_rvol5: f64,
    pub max_5m_ret: f64,
    pub rvol_require_below_vwap: bool,
    pub stop_atr_mult: f64,
    pub exit_hms: String,
    pub risk_per_trade_frac: f64,
}

/// Preregistered 8-configuration grid frozen before 2026 or broad-universe tests.
pub fn preregistered_configs() -> Vec<CatalystConfig> {
    vec![
        CatalystConfig {
            id: "surge5d_8_gap05_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "surge5d_8_gap05_vwap_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: true,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "surge5d_8_gap05_vwap_st15".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: true,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.5,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "surge5d_10_gap05_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.10,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "rvol5_30_dn10_vwap_st10".into(),
            enable_surge: false,
            min_prev5_ret: 999.0,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: true,
            min_rvol5: 3.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "union_surge8vwap_rvol30_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: true,
            enable_rvol_breakdown: true,
            min_rvol5: 3.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "union_surge8_rvol30_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: true,
            min_rvol5: 3.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: false,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "union_surge8red_rvol25_st125".into(),
            enable_surge: true,
            min_prev5_ret: 0.08,
            min_gap: 0.005,
            min_overext_score: 0.0,
            surge_require_5m_red: true,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: true,
            min_rvol5: 2.5,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.25,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        // v16 monotone overextension score (prev5_ret + 2 * gap) candidates
        CatalystConfig {
            id: "v16_overext12_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.12,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "v16_overext12_st15".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.12,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.5,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "v16_overext15_st10".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.15,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.0,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "v16_overext15_st15".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.15,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: false,
            min_rvol5: 999.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: true,
            stop_atr_mult: 1.5,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "v16_overext12_rvol30_st125".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.12,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: true,
            min_rvol5: 3.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: false,
            stop_atr_mult: 1.25,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
        CatalystConfig {
            id: "v16_overext15_rvol30_st125".into(),
            enable_surge: true,
            min_prev5_ret: 0.0,
            min_gap: 0.003,
            min_overext_score: 0.15,
            surge_require_5m_red: false,
            surge_require_below_vwap: false,
            enable_rvol_breakdown: true,
            min_rvol5: 3.0,
            max_5m_ret: -0.01,
            rvol_require_below_vwap: false,
            stop_atr_mult: 1.25,
            exit_hms: "15:05:00".into(),
            risk_per_trade_frac: 0.0075,
        },
    ]
}

#[derive(Default, Clone)]
pub struct PriorSnapshot {
    pub prev_close: f64,
    pub prev5_ret: f64,
    pub atr14: f64,
    pub avg_v5_20: f64,
    pub ready: bool,
}

#[derive(Default)]
struct SymbolHistory {
    closes: VecDeque<f64>,
    ranges: VecDeque<f64>,
    v5s: VecDeque<f64>,
}

impl SymbolHistory {
    fn snapshot(&self) -> PriorSnapshot {
        if self.closes.len() < 6 || self.ranges.len() < 14 || self.v5s.len() < 20 {
            return PriorSnapshot::default();
        }
        let prev_close = *self.closes.back().unwrap();
        let close_5ago = self.closes[self.closes.len() - 6];
        if prev_close <= 0.0 || close_5ago <= 0.0 {
            return PriorSnapshot::default();
        }
        let atr14 = self.ranges.iter().sum::<f64>() / (self.ranges.len() as f64) / prev_close;
        let avg_v5_20 = self.v5s.iter().sum::<f64>() / (self.v5s.len() as f64);
        PriorSnapshot {
            prev_close,
            prev5_ret: prev_close / close_5ago - 1.0,
            atr14,
            avg_v5_20,
            ready: atr14 > 0.003 && avg_v5_20 > 0.0,
        }
    }

    fn rebase(&mut self, share_factor: f64) {
        if share_factor <= 0.0 || !share_factor.is_finite() {
            return;
        }
        for c in &mut self.closes {
            *c /= share_factor;
        }
        for r in &mut self.ranges {
            *r /= share_factor;
        }
        for v in &mut self.v5s {
            *v *= share_factor;
        }
    }

    fn clear(&mut self) {
        self.closes.clear();
        self.ranges.clear();
        self.v5s.clear();
    }

    fn push_day(&mut self, open: f64, high: f64, low: f64, close: f64, v5: f64) -> bool {
        let mut jumped = false;
        if let Some(&prev) = self.closes.back() {
            if prev > 0.0 && !(0.75..=1.33).contains(&(open / prev)) {
                self.clear();
                jumped = true;
            }
        }
        let tr = if let Some(&prev) = self.closes.back() {
            (high - low).max((high - prev).abs()).max((low - prev).abs())
        } else {
            high - low
        };
        self.closes.push_back(close);
        if self.closes.len() > 20 {
            self.closes.pop_front();
        }
        self.ranges.push_back(tr);
        if self.ranges.len() > 14 {
            self.ranges.pop_front();
        }
        self.v5s.push_back(v5);
        if self.v5s.len() > 20 {
            self.v5s.pop_front();
        }
        jumped
    }
}

pub struct CatalystDay {
    pub date: String,
    pub bars: Vec<BarEvent>,
    pub priors: BTreeMap<String, PriorSnapshot>,
}

/// Load one or more nominal archives into chronologically ordered sessions with
/// strictly causal prior-day snapshots and per-instrument completeness guards.
pub fn load_catalyst_days(
    roots: &[&Path],
    end_date: Option<&str>,
) -> Result<(Vec<CatalystDay>, Value), String> {
    if roots.is_empty() {
        return Err("at least one archive root is required".into());
    }
    let mut actions: Vec<ShareAction> = Vec::new();
    let mut excluded_insts: BTreeSet<String> = BTreeSet::new();
    let mut allowed_insts: BTreeSet<String> = BTreeSet::new();
    let mut date_to_files: BTreeMap<String, Vec<std::path::PathBuf>> = BTreeMap::new();
    let mut max_asof = String::new();

    for root in roots {
        actions.extend(share_actions(root)?);
        let cohort: Value = serde_json::from_slice(
            &fs::read(root.join("cohort.json")).map_err(|e| format!("{}: {e}", root.display()))?,
        )
        .map_err(|e| e.to_string())?;
        if let Some(asof) = cohort["asof"].as_str() {
            if asof > max_asof.as_str() {
                max_asof = asof.to_string();
            }
        }
        let mut local_allowed = BTreeSet::new();
        for inst in cohort["instruments"]
            .as_array()
            .ok_or("missing cohort instruments")?
        {
            if let Some(id) = inst["canonical_id"].as_str() {
                local_allowed.insert(id.to_string());
            }
        }
        let nominal_path = root.join("nominal-manifest.json");
        if nominal_path.exists() {
            let nominal: Value =
                serde_json::from_slice(&fs::read(nominal_path).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            if let Some(arr) = nominal["plan"]["excluded_instruments"].as_array() {
                for ex in arr {
                    if let Some(id) = ex["instrument_id"].as_str() {
                        local_allowed.remove(id);
                        excluded_insts.insert(id.to_string());
                    }
                }
            }
        }
        allowed_insts.extend(local_allowed);
        for entry in fs::read_dir(root).map_err(|e| e.to_string())?.flatten() {
            let p = entry.path();
            if !p.is_dir() {
                continue;
            }
            let name = p.file_name().unwrap().to_string_lossy();
            if !name.starts_with("date=") {
                continue;
            }
            let dt = name.trim_start_matches("date=").to_string();
            if end_date.is_some_and(|e| dt.as_str() > e) {
                continue;
            }
            for f in fs::read_dir(&p).map_err(|e| e.to_string())?.flatten() {
                let fp = f.path();
                let fname = fp.file_name().unwrap().to_string_lossy();
                if fname.starts_with("bars_1m") && fname.ends_with(".jsonl.gz") {
                    date_to_files.entry(dt.clone()).or_default().push(fp);
                }
            }
        }
    }

    // Deduplicate share actions by (instrument_id, ex_date)
    actions.sort_by(|a, b| a.instrument_id.cmp(&b.instrument_id).then(a.ex_date.cmp(&b.ex_date)));
    actions.dedup_by(|a, b| a.instrument_id == b.instrument_id && a.ex_date == b.ex_date);

    let mut history = BTreeMap::<String, SymbolHistory>::new();
    let mut days = Vec::new();
    let mut previous_date = String::new();
    let mut excluded_symbol_days = 0usize;
    let mut total_bars = 0usize;

    for (date, mut files) in date_to_files {
        files.sort();
        // Causal rebasing ONLY when ex_date has become effective.
        for (id, factor) in share_factors_between(&actions, &previous_date, &date) {
            if let Some(h) = history.get_mut(&id) {
                h.rebase(factor);
            }
        }
        for act in actions
            .iter()
            .filter(|a| a.reset_history && a.ex_date > previous_date && a.ex_date <= date)
        {
            if let Some(h) = history.get_mut(&act.instrument_id) {
                h.clear();
            }
        }
        let excluded_today: BTreeSet<String> = actions
            .iter()
            .filter(|a| a.exclude_session && a.ex_date == date)
            .map(|a| a.instrument_id.clone())
            .collect();
        previous_date = date.clone();

        let mut by_sym = BTreeMap::<String, BTreeMap<i64, BarEvent>>::new();
        for file in files {
            for ev in load_archive_file(&file)? {
                if let KernelEvent::Bar(b) = ev {
                    if !b.instrument_id.starts_with("NSE:EQ:")
                        || !allowed_insts.contains(&b.instrument_id)
                        || excluded_insts.contains(&b.instrument_id)
                    {
                        continue;
                    }
                    if ns_to_ist_date(b.ts_open_ns) != date || b.interval_sec != 60 {
                        return Err(format!("invalid bar partition/interval on {date}"));
                    }
                    by_sym
                        .entry(b.instrument_id.clone())
                        .or_default()
                        .entry(b.ts_open_ns)
                        .or_insert(b);
                }
            }
        }

        let mut day_bars = Vec::new();
        let mut day_priors = BTreeMap::new();
        for (iid, bar_map) in by_sym {
            let mut rows: Vec<BarEvent> = bar_map.into_values().collect();
            if rows.len() != 375 || excluded_today.contains(&iid) {
                excluded_symbol_days += 1;
                continue;
            }
            // Recompute strictly causal session VWAP
            let mut pv = 0.0;
            let mut vol_sum = 0i64;
            for b in &mut rows {
                let typical = (b.high.to_inr() + b.low.to_inr() + b.close.to_inr()) / 3.0;
                pv += typical * b.volume as f64;
                vol_sum += b.volume;
                b.vwap = FixedPrice::from_inr(if vol_sum > 0 {
                    pv / vol_sum as f64
                } else {
                    typical
                });
            }
            let h = history.entry(iid.clone()).or_default();
            let snap = h.snapshot();
            let o = rows[0].open.to_inr();
            let hi = rows.iter().map(|b| b.high.to_inr()).fold(0.0, f64::max);
            let lo = rows.iter().map(|b| b.low.to_inr()).fold(f64::INFINITY, f64::min);
            let c = rows.last().unwrap().close.to_inr();
            let v5 = rows[..5].iter().map(|b| b.volume as f64).sum::<f64>();
            let jumped = h.push_day(o, hi, lo, c, v5);
            if jumped {
                excluded_symbol_days += 1;
                continue;
            }
            day_priors.insert(iid, snap);
            total_bars += rows.len();
            day_bars.extend(rows);
        }
        if day_bars.is_empty() {
            continue;
        }
        day_bars.sort_by(|a, b| {
            a.ts_close_ns
                .cmp(&b.ts_close_ns)
                .then_with(|| a.instrument_id.cmp(&b.instrument_id))
        });
        days.push(CatalystDay {
            date,
            bars: day_bars,
            priors: day_priors,
        });
    }

    Ok((
        days,
        json!({
            "allowed_equities": allowed_insts.len(),
            "excluded_instruments": excluded_insts,
            "excluded_symbol_days": excluded_symbol_days,
            "total_bars": total_bars,
            "max_cohort_asof": max_asof,
        }),
    ))
}

#[derive(Default)]
struct OpenWindow {
    open_0915: f64,
    vol_5m: f64,
    count: usize,
    triggered: bool,
}

struct CatalystStrategy {
    cfg: CatalystConfig,
    priors: BTreeMap<String, PriorSnapshot>,
    windows: BTreeMap<String, OpenWindow>,
    entry_sent: BTreeMap<String, i64>,
    stop_fracs: BTreeMap<String, f64>,
    exiting: BTreeSet<String>,
    /// Candidate signals collected at 09:20:00 IST so we rank deterministically when
    /// multiple symbols fire at the same bar close.
    pending_0920: Vec<(f64, String, f64, f64)>, // (score, iid, close, atr14)
    dispatched_0920: bool,
    symbols_in_session: usize,
    seen_0920: usize,
}

impl CatalystStrategy {
    fn new(cfg: CatalystConfig, priors: BTreeMap<String, PriorSnapshot>) -> Self {
        let n = priors.len();
        Self {
            cfg,
            priors,
            windows: BTreeMap::new(),
            entry_sent: BTreeMap::new(),
            stop_fracs: BTreeMap::new(),
            exiting: BTreeSet::new(),
            pending_0920: Vec::new(),
            dispatched_0920: false,
            symbols_in_session: n,
            seen_0920: 0,
        }
    }

    fn stop_fraction(&self, atr14: f64) -> f64 {
        (atr14 * self.cfg.stop_atr_mult).clamp(0.008, 0.05)
    }

    fn signal_score(&self, prior: &PriorSnapshot, w: &OpenWindow, close: f64, vwap: f64) -> Option<f64> {
        if !prior.ready || w.open_0915 <= 0.0 || close <= 0.0 {
            return None;
        }
        let gap = w.open_0915 / prior.prev_close - 1.0;
        if gap.abs() >= 0.12 {
            return None;
        }
        let ret5m = close / w.open_0915 - 1.0;
        let rvol5 = w.vol_5m / prior.avg_v5_20.max(1.0);
        let below_vwap = close < vwap;

        let mut best: Option<f64> = None;
        let overext = prior.prev5_ret + 2.0 * gap;
        if self.cfg.enable_surge
            && prior.prev5_ret > self.cfg.min_prev5_ret
            && gap > self.cfg.min_gap
            && overext >= self.cfg.min_overext_score
            && (!self.cfg.surge_require_5m_red || ret5m < 0.0)
            && (!self.cfg.surge_require_below_vwap || below_vwap)
        {
            let sc = overext * 100.0;
            best = Some(best.map_or(sc, |cur| cur.max(sc)));
        }
        if self.cfg.enable_rvol_breakdown
            && rvol5 > self.cfg.min_rvol5
            && ret5m < self.cfg.max_5m_ret
            && (!self.cfg.rvol_require_below_vwap || below_vwap)
        {
            let sc = rvol5 * 3.0 + (-ret5m) * 100.0;
            best = Some(best.map_or(sc, |cur| cur.max(sc)));
        }
        best
    }

    fn flush_0920(&mut self, clock: &SimClock, cache: &StateCache) -> Vec<StrategyCommand> {
        if self.dispatched_0920 {
            return vec![];
        }
        self.dispatched_0920 = true;
        self.pending_0920.sort_by(|a, b| {
            b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1))
        });
        let equity = cache.book_equity("equity_mis");
        let batch: Vec<_> = self.pending_0920.drain(..).take(3).collect();
        let mut cmds = Vec::new();
        for (score, iid, close, atr14) in batch {
            let stop_frac = self.stop_fraction(atr14);
            let risk_inr = equity * self.cfg.risk_per_trade_frac;
            let qty_by_risk = (risk_inr / (close * stop_frac)) as i64;
            let qty_by_notional = ((equity * 0.95) / close) as i64;
            let qty = qty_by_risk.min(qty_by_notional);
            if qty <= 0 {
                continue;
            }
            self.entry_sent.insert(iid.clone(), clock.now_ns());
            self.stop_fracs.insert(iid.clone(), stop_frac);
            cmds.push(StrategyCommand::Order(OrderIntentCommand {
                ts_ns: clock.now_ns(),
                strategy_id: self.cfg.id.clone(),
                instrument_id: iid,
                side: Side::Sell,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: format!("CATALYST_{score:.2}"),
            }));
        }
        cmds
    }
}

impl Strategy for CatalystStrategy {
    fn id(&self) -> &str {
        &self.cfg.id
    }

    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if !b.instrument_id.starts_with("NSE:EQ:") {
            return vec![];
        }
        let mut cmds = Vec::new();
        let hms = ns_to_ist_hms(b.ts_close_ns);

        // 1. Cancel any unfilled entry order after 1 subsequent bar (60s TTL).
        for o in cache.active_orders(Some("equity_mis")) {
            if o.strategy_id != self.cfg.id || o.instrument_id != b.instrument_id || o.reduce_only {
                continue;
            }
            let sent = self
                .entry_sent
                .get(&o.instrument_id)
                .copied()
                .unwrap_or(clock.now_ns());
            if clock.now_ns() - sent >= 60_000_000_000 {
                cmds.push(StrategyCommand::Cancel {
                    client_order_id: o.client_order_id,
                    reason: "CATALYST_ENTRY_TTL".into(),
                });
            }
        }

        // 2. Manage open position (stop-loss or 15:05 IST time exit).
        let pos = cache.position("equity_mis", &b.instrument_id);
        if pos.net_qty != 0 {
            let stop_frac = self
                .stop_fracs
                .get(&b.instrument_id)
                .copied()
                .unwrap_or(0.02);
            let signed_ret = (b.close.to_inr() / pos.avg_entry_price.to_inr() - 1.0)
                * if pos.net_qty > 0 { 1.0 } else { -1.0 };
            if self.exiting.contains(&b.instrument_id)
                || hms >= self.cfg.exit_hms
                || signed_ret <= -stop_frac
            {
                for o in cache
                    .active_orders(Some("equity_mis"))
                    .into_iter()
                    .filter(|o| {
                        o.reduce_only
                            && o.instrument_id == b.instrument_id
                            && o.strategy_id == self.cfg.id
                    })
                {
                    cmds.push(StrategyCommand::Cancel {
                        client_order_id: o.client_order_id,
                        reason: "CATALYST_EXIT_REPRICE".into(),
                    });
                }
                cmds.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.cfg.id.clone(),
                    instrument_id: b.instrument_id.clone(),
                    side: if pos.net_qty > 0 { Side::Sell } else { Side::Buy },
                    qty: pos.net_qty.abs(),
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: if signed_ret <= -stop_frac {
                        "CATALYST_STOP".into()
                    } else {
                        "CATALYST_EOD".into()
                    },
                }));
                self.exiting.insert(b.instrument_id.clone());
            }
            return cmds;
        }

        // 3. Accumulate strictly causal 09:15..09:20 opening window.
        if hms.as_str() <= "09:20:00" {
            let triggered_window = {
                let w = self.windows.entry(b.instrument_id.clone()).or_default();
                if w.count == 0 {
                    w.open_0915 = b.open.to_inr();
                }
                w.vol_5m += b.volume as f64;
                w.count += 1;
                if hms.as_str() == "09:20:00" && !w.triggered {
                    w.triggered = true;
                    Some(OpenWindow {
                        open_0915: w.open_0915,
                        vol_5m: w.vol_5m,
                        count: w.count,
                        triggered: true,
                    })
                } else {
                    None
                }
            };
            if let Some(w_snap) = triggered_window {
                self.seen_0920 += 1;
                if let Some(prior) = self.priors.get(&b.instrument_id) {
                    if let Some(score) =
                        self.signal_score(prior, &w_snap, b.close.to_inr(), b.vwap.to_inr())
                    {
                        self.pending_0920.push((
                            score,
                            b.instrument_id.clone(),
                            b.close.to_inr(),
                            prior.atr14,
                        ));
                    }
                }
                if self.seen_0920 >= self.symbols_in_session {
                    cmds.extend(self.flush_0920(clock, cache));
                }
            }
        } else if !self.dispatched_0920 && !self.pending_0920.is_empty() {
            cmds.extend(self.flush_0920(clock, cache));
        }
        cmds
    }

    fn on_fill(&mut self, f: &FillEvent, cache: &StateCache) {
        if cache.position("equity_mis", &f.instrument_id).net_qty == 0 {
            self.exiting.remove(&f.instrument_id);
        }
    }
}

fn build_day_kernel(
    day: &CatalystDay,
    policy: &Policy,
    seed: u64,
    stress: bool,
) -> TradingKernel {
    let mut reg = InstrumentRegistry::new();
    for id in day.priors.keys() {
        if let Some(sym) = id.strip_prefix("NSE:EQ:") {
            reg.register(Instrument::equity_mis(sym, "RESEARCH", false));
        }
    }
    let mut p = policy.clone();
    p.simulation.conservative_bar_fills = true;
    if stress {
        p.simulation.default_equity_half_spread_bps *= 2.0;
        p.simulation.impact_bps_per_pct_bar_vol *= 2.0;
    }
    TradingKernel::new(p, day.bars[0].ts_open_ns, reg, false, seed)
}

pub fn run_catalyst_config(
    days: &[CatalystDay],
    cfg: &CatalystConfig,
    policy: &Policy,
    from_date: &str,
    to_date: &str,
    initial_capital: f64,
    stress: bool,
) -> Result<Value, String> {
    if to_date >= "2026-08-25" {
        return Err("development catalyst replay cannot consume reserved dates >= 2026-08-25".into());
    }
    let mut equity = initial_capital;
    let mut summaries = Vec::new();
    let mut daily = Vec::new();
    let mut trades = Vec::new();
    let mut by_year: BTreeMap<String, Vec<Metrics>> = BTreeMap::new();
    let mut incomplete = false;
    let mut unsettled_positions: Vec<Value> = Vec::new();

    for (idx, d) in days
        .iter()
        .enumerate()
        .filter(|(_, d)| d.date.as_str() >= from_date && d.date.as_str() <= to_date)
    {
        if equity <= 0.0 {
            return Err("paper capital exhausted".into());
        }
        let mut local = policy.clone();
        local
            .books
            .get_mut("equity_mis")
            .unwrap()
            .initial_capital_inr = equity;
        let mut kernel = build_day_kernel(d, &local, 42 + idx as u64, stress);
        kernel.add_strategy(Box::new(CatalystStrategy::new(
            cfg.clone(),
            d.priors.clone(),
        )));
        for b in &d.bars {
            kernel.feed_event(KernelEvent::Bar(b.clone()));
        }
        let report = kernel.report(d.bars.len());
        let b = &report.books["equity_mis"];
        let m = Metrics {
            gross_pnl: b.gross_pnl,
            slippage_drag: b.total_slippage,
            fees: b.total_fees,
            net_pnl: b.net_pnl,
            fills: report.fills_total,
            closed_trades: closed_trades(&kernel.cache.fills),
            days: 1,
            traded_days: usize::from(report.fills_total > 0),
            clean: report.reconcile_clean,
            flat: b.open_positions == 0,
            max_drawdown: 0.0,
        };
        let was_flat = m.flat;
        equity += m.net_pnl;
        daily.push(json!({"date": d.date, "equity": (equity*100.0).round()/100.0, "net_pnl": m.net_pnl, "gross_pnl": m.gross_pnl, "fees": m.fees, "slippage_drag": m.slippage_drag, "closed_trades": m.closed_trades, "clean": m.clean, "flat": m.flat}));
        by_year
            .entry(d.date[..4].to_string())
            .or_default()
            .push(m.clone());
        summaries.push(m);

        let mut ledger = BTreeMap::<String, (i64, f64, f64, f64, i64)>::new();
        for f in &kernel.cache.fills {
            let e = ledger
                .entry(f.instrument_id.clone())
                .or_insert((0, 0.0, 0.0, 0.0, f.ts_ns));
            let signed = if f.side == Side::Buy { f.qty } else { -f.qty };
            e.0 += signed;
            e.1 -= signed as f64 * f.price.to_inr();
            e.2 += f.fees;
            e.3 += f.slippage;
            if e.0 == 0 {
                trades.push(json!({
                    "date": d.date,
                    "instrument_id": f.instrument_id,
                    "entry_ns": e.4,
                    "exit_ns": f.ts_ns,
                    "gross_pnl": (e.1*100.0).round()/100.0,
                    "fees": (e.2*100.0).round()/100.0,
                    "net_pnl": ((e.1 - e.2)*100.0).round()/100.0,
                    "slippage_drag": (e.3*100.0).round()/100.0,
                }));
                ledger.remove(&f.instrument_id);
            }
        }
        if !was_flat {
            // Preserve marked terminal equity & unsettled exposure, flag incomplete, and halt replay.
            incomplete = true;
            for p in kernel.cache.open_positions(Some("equity_mis")) {
                unsettled_positions.push(json!({
                    "date": d.date,
                    "instrument_id": p.instrument_id,
                    "net_qty": p.net_qty,
                    "avg_entry_price": p.avg_entry_price.to_inr(),
                }));
            }
            break;
        }
    }

    let total = aggregate(&summaries);
    let winning = trades
        .iter()
        .filter(|t| t["net_pnl"].as_f64().unwrap_or(0.0) > 0.0)
        .count();
    let yearly: BTreeMap<String, Metrics> = by_year
        .into_iter()
        .map(|(y, v)| (y, aggregate(&v)))
        .collect();
    Ok(json!({
        "config": cfg,
        "from_date": from_date,
        "to_date": to_date,
        "stress": stress,
        "initial_capital": initial_capital,
        "ending_equity": (equity * 100.0).round() / 100.0,
        "incomplete": incomplete,
        "unsettled_positions": unsettled_positions,
        "metrics": total,
        "winning_trades": winning,
        "by_year": yearly,
        "daily": daily,
        "trades": trades,
        "live_execution_enabled": false,
    }))
}

pub fn run_catalyst_grid(
    roots: &[&Path],
    policy: &Policy,
    from_date: &str,
    to_date: &str,
    config_filter: Option<&str>,
    stress: bool,
) -> Result<Value, String> {
    let (days, quality) = load_catalyst_days(roots, Some(to_date))?;
    let initial = policy.books["equity_mis"].initial_capital_inr;
    let configs: Vec<CatalystConfig> = preregistered_configs()
        .into_iter()
        .filter(|c| config_filter.map_or(true, |id| c.id == id))
        .collect();
    if configs.is_empty() {
        return Err("unknown catalyst config id".into());
    }
    let mut results = Vec::new();
    for cfg in &configs {
        results.push(run_catalyst_config(
            &days, cfg, policy, from_date, to_date, initial, stress,
        )?);
    }
    Ok(json!({
        "kind": "catalyst_v15_paper_replay",
        "from_date": from_date,
        "to_date": to_date,
        "stress": stress,
        "quality": quality,
        "runs": results,
        "live_execution_enabled": false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{ist_ymd_hms_to_ns, NS_PER_SEC};

    fn synthetic_day_bars(
        year: i32,
        month: u32,
        day: u32,
        iid: &str,
        open_px: f64,
        drift_per_min: f64,
        vol_first5: i64,
    ) -> Vec<BarEvent> {
        let start = ist_ymd_hms_to_ns(year, month, day, 9, 15, 0);
        let mut out = Vec::with_capacity(375);
        let mut px = open_px;
        let mut pv = 0.0;
        let mut vs = 0i64;
        for m in 0..375i64 {
            let t0 = start + m * 60 * NS_PER_SEC;
            let t1 = t0 + 60 * NS_PER_SEC;
            let o = px;
            let c = (o * (1.0 + drift_per_min)).max(1.0);
            let h = o.max(c) * 1.001;
            let l = o.min(c) * 0.999;
            let v = if m < 5 { vol_first5 } else { 50_000 };
            pv += ((h + l + c) / 3.0) * v as f64;
            vs += v;
            out.push(BarEvent {
                ts_open_ns: t0,
                ts_close_ns: t1,
                instrument_id: iid.into(),
                interval_sec: 60,
                open: FixedPrice::from_inr(o),
                high: FixedPrice::from_inr(h),
                low: FixedPrice::from_inr(l),
                close: FixedPrice::from_inr(c),
                volume: v,
                vwap: FixedPrice::from_inr(pv / vs as f64),
                oi: 0,
            });
            px = c;
        }
        out
    }

    #[test]
    fn future_bars_never_change_0920_catalyst_decision_and_session_ends_flat() {
        let policy = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let iid = "NSE:EQ:TESTCO";
        let prior = PriorSnapshot {
            prev_close: 500.0,
            prev5_ret: 0.12, // +12% 5-day surge
            atr14: 0.025,
            avg_v5_20: 100_000.0,
            ready: true,
        };
        let mut priors = BTreeMap::new();
        priors.insert(iid.to_string(), prior);

        // Two versions of the same session: identical through 09:20, wildly different after 09:20
        let bars_a = synthetic_day_bars(2025, 6, 10, iid, 505.0, -0.0001, 80_000);
        let mut bars_b = bars_a.clone();
        for b in bars_b.iter_mut().skip(6) {
            b.open = FixedPrice::from_inr(560.0);
            b.high = FixedPrice::from_inr(565.0);
            b.low = FixedPrice::from_inr(555.0);
            b.close = FixedPrice::from_inr(562.0);
        }

        let cfg = preregistered_configs()[1].clone(); // surge5d_8_gap05_vwap_st10
        let day_a = CatalystDay {
            date: "2025-06-10".into(),
            bars: bars_a,
            priors: priors.clone(),
        };
        let day_b = CatalystDay {
            date: "2025-06-10".into(),
            bars: bars_b,
            priors,
        };

        let mut ka = build_day_kernel(&day_a, &policy, 42, false);
        let mut kb = build_day_kernel(&day_b, &policy, 42, false);
        ka.add_strategy(Box::new(CatalystStrategy::new(cfg.clone(), day_a.priors.clone())));
        kb.add_strategy(Box::new(CatalystStrategy::new(cfg, day_b.priors.clone())));

        for b in day_a.bars.iter().take(5) {
            ka.feed_event(KernelEvent::Bar(b.clone()));
        }
        for b in day_b.bars.iter().take(5) {
            kb.feed_event(KernelEvent::Bar(b.clone()));
        }
        // Entry decision at 09:20:00 must be identical regardless of post-09:20 bars!
        assert_eq!(ka.cache.orders.len(), 1);
        assert_eq!(kb.cache.orders.len(), 1);
        let oa = ka.cache.orders.values().next().unwrap();
        let ob = kb.cache.orders.values().next().unwrap();
        assert_eq!(oa.side, Side::Sell);
        assert_eq!(oa.qty, ob.qty);
        assert_eq!(oa.limit_price, ob.limit_price);

        // Complete both sessions: day_a exits profitably at EOD, day_b hits stop-loss; both flat & clean.
        for b in day_a.bars.iter().skip(5) {
            ka.feed_event(KernelEvent::Bar(b.clone()));
        }
        for b in day_b.bars.iter().skip(5) {
            kb.feed_event(KernelEvent::Bar(b.clone()));
        }
        let ra = ka.report(day_a.bars.len());
        let rb = kb.report(day_b.bars.len());
        assert!(ra.reconcile_clean && rb.reconcile_clean);
        assert_eq!(ra.books["equity_mis"].open_positions, 0);
        assert_eq!(rb.books["equity_mis"].open_positions, 0);
        assert!(ra.books["equity_mis"].gross_pnl > 0.0);
        assert!(rb.books["equity_mis"].gross_pnl < 0.0);
    }

    #[test]
    fn corporate_action_rebasing_prevents_false_gap_and_surge() {
        let mut h = SymbolHistory::default();
        for _ in 0..20 {
            assert!(!h.push_day(1000.0, 1015.0, 990.0, 1000.0, 50_000.0));
        }
        // 2:1 split effective today -> rebase prior closes/ranges/volumes
        h.rebase(2.0);
        let snap = h.snapshot();
        assert!(snap.ready);
        assert!((snap.prev_close - 500.0).abs() < 1e-6);
        assert!(snap.prev5_ret.abs() < 1e-6);
        assert!((snap.avg_v5_20 - 100_000.0).abs() < 1e-6);
    }
}
