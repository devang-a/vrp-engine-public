//! Chronological equity research through the same synchronous paper risk/OMS.
use crate::{
    archive::load_archive_file,
    cache::StateCache,
    clock::{ns_to_ist_date, ns_to_ist_hms, SimClock},
    events::{BarEvent, FillEvent, KernelEvent, OrderIntentCommand},
    instruments::{Instrument, InstrumentRegistry, Side},
    kernel::TradingKernel,
    money::FixedPrice,
    orders::OrderType,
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
pub struct Candidate {
    pub id: String,
    pub atr_multiple: f64,
    pub target_r: f64,
    pub index_aligned: bool,
}
pub fn candidates() -> Vec<Candidate> {
    let mut out = vec![
        Candidate {
            id: "cash".into(),
            atr_multiple: 0.0,
            target_r: 0.0,
            index_aligned: false,
        },
        Candidate {
            id: "orb_fixed_control".into(),
            atr_multiple: 0.0,
            target_r: 2.0,
            index_aligned: false,
        },
    ];
    for atr in [0.5, 1.0] {
        for target in [1.5, 2.0] {
            for aligned in [false, true] {
                out.push(Candidate {
                    id: format!("orb_atr{atr}_r{target}_index{aligned}"),
                    atr_multiple: atr,
                    target_r: target,
                    index_aligned: aligned,
                });
            }
        }
    }
    out
}
#[derive(Clone)]
pub(crate) struct Day {
    pub date: String,
    pub bars: Vec<BarEvent>,
    pub atr: BTreeMap<String, f64>,
}
#[derive(Default)]
struct DailyHistory {
    close: f64,
    ranges: VecDeque<f64>,
}
#[derive(Clone, Deserialize)]
pub(crate) struct ShareAction {
    pub instrument_id: String,
    pub ex_date: String,
    pub shares_per_old_share: f64,
    #[serde(default)]
    pub reset_history: bool,
    #[serde(default)]
    pub exclude_session: bool,
}
pub(crate) fn share_actions(root: &Path) -> Result<Vec<ShareAction>, String> {
    let path = root.join("nominal-manifest.json");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let manifest: Value = serde_json::from_slice(&fs::read(path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let actions: Vec<ShareAction> =
        serde_json::from_value(manifest["plan"]["corporate_actions"].clone())
            .map_err(|e| e.to_string())?;
    if actions
        .iter()
        .any(|a| !a.shares_per_old_share.is_finite() || a.shares_per_old_share < 1.0)
    {
        return Err("invalid share-action schedule".into());
    }
    Ok(actions)
}
pub(crate) fn share_factors_between(
    actions: &[ShareAction],
    before: &str,
    date: &str,
) -> BTreeMap<String, f64> {
    let mut factors = BTreeMap::new();
    for action in actions
        .iter()
        .filter(|a| a.ex_date.as_str() > before && a.ex_date.as_str() <= date)
    {
        *factors.entry(action.instrument_id.clone()).or_insert(1.0) *= action.shares_per_old_share;
    }
    factors
}
fn update_history(bars: &[BarEvent], history: &mut BTreeMap<String, DailyHistory>) -> bool {
    let mut groups: BTreeMap<&str, Vec<&BarEvent>> = BTreeMap::new();
    for b in bars {
        groups.entry(&b.instrument_id).or_default().push(b);
    }
    let mut gap = false;
    for (id, rows) in groups {
        let h = history.entry(id.into()).or_default();
        let first = rows[0].open.to_inr();
        if h.close > 0.0 && !(0.75..=1.33).contains(&(first / h.close)) {
            h.ranges.clear();
            h.close = 0.0;
            gap = true;
        }
        let hi = rows.iter().map(|b| b.high.to_inr()).fold(0.0, f64::max);
        let lo = rows
            .iter()
            .map(|b| b.low.to_inr())
            .fold(f64::INFINITY, f64::min);
        let tr = if h.close > 0.0 {
            (hi - lo)
                .max((hi - h.close).abs())
                .max((lo - h.close).abs())
        } else {
            hi - lo
        };
        h.ranges.push_back(tr);
        if h.ranges.len() > 14 {
            h.ranges.pop_front();
        }
        h.close = rows.last().unwrap().close.to_inr();
    }
    gap
}
pub(crate) fn load_days(root: &Path, end_date: Option<&str>) -> Result<(Vec<Day>, Value), String> {
    let actions = share_actions(root)?;
    let cohort: Value =
        serde_json::from_slice(&fs::read(root.join("cohort.json")).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    let asof = cohort["asof"].as_str().ok_or("missing cohort asof")?;
    let mut expected: BTreeSet<String> = cohort["instruments"]
        .as_array()
        .ok_or("missing cohort")?
        .iter()
        .map(|i| i["canonical_id"].as_str().unwrap_or("").to_string())
        .collect();
    let nominal_path = root.join("nominal-manifest.json");
    let excluded_instruments: Value = if nominal_path.exists() {
        let nominal: Value =
            serde_json::from_slice(&fs::read(nominal_path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        nominal["plan"]["excluded_instruments"]
            .as_array()
            .cloned()
            .map(Value::Array)
            .unwrap_or(json!([]))
    } else {
        json!([])
    };
    for exclusion in excluded_instruments.as_array().unwrap() {
        let id = exclusion["instrument_id"]
            .as_str()
            .ok_or("invalid data-quality exclusion")?;
        if !expected.remove(id) {
            return Err("quality exclusion is not in original cohort".into());
        }
    }
    if expected.is_empty() || expected.contains("") {
        return Err("empty equity cohort".into());
    }
    expected.insert("NSE:IDX:NIFTY50".into());
    let mut paths: Vec<_> = fs::read_dir(root)
        .map_err(|e| e.to_string())?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.is_dir()
                && p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("date=")
        })
        .collect();
    paths.sort();
    let mut history = BTreeMap::<String, DailyHistory>::new();
    let mut accepted = Vec::new();
    let mut excluded = Vec::new();
    let mut total_bars = 0usize;
    let mut previous_date = String::new();
    for path in paths {
        let date = path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches("date=")
            .to_string();
        if end_date.is_some_and(|end| date.as_str() > end) {
            continue;
        }
        if date.as_str() <= asof {
            return Err("cohort selection overlaps replay dates".into());
        }
        // Rebase only preceding observations when a published action becomes effective.
        // This avoids both artificial 50% gaps and knowledge of a future action today.
        for (id, factor) in share_factors_between(&actions, &previous_date, &date) {
            if let Some(h) = history.get_mut(&id) {
                h.close /= factor;
                for r in &mut h.ranges {
                    *r /= factor;
                }
            }
        }
        for action in actions
            .iter()
            .filter(|a| a.reset_history && a.ex_date > previous_date && a.ex_date <= date)
        {
            history.remove(&action.instrument_id);
        }
        previous_date = date.clone();
        let mut files: Vec<_> = fs::read_dir(&path)
            .map_err(|e| e.to_string())?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                let n = p.file_name().unwrap().to_string_lossy();
                n.starts_with("bars_1m") && n.ends_with(".jsonl.gz")
            })
            .collect();
        files.sort();
        let mut dedup = BTreeMap::<(i64, String), BarEvent>::new();
        for file in files {
            for e in load_archive_file(&file)? {
                if let KernelEvent::Bar(b) = e {
                    if !expected.contains(&b.instrument_id) {
                        continue;
                    }
                    if ns_to_ist_date(b.ts_open_ns) != date || b.interval_sec != 60 {
                        return Err("invalid research bar partition/interval".into());
                    }
                    let key = (b.ts_open_ns, b.instrument_id.clone());
                    if let Some(old) = dedup.get(&key) {
                        if serde_json::to_value(old).unwrap() != serde_json::to_value(&b).unwrap() {
                            return Err("conflicting archive candles".into());
                        }
                    } else {
                        dedup.insert(key, b);
                    }
                }
            }
        }
        let mut bars: Vec<_> = dedup.into_values().collect();
        let mut counts = BTreeMap::<String, usize>::new();
        let mut pv = BTreeMap::<String, (f64, i64)>::new();
        for b in &mut bars {
            *counts.entry(b.instrument_id.clone()).or_default() += 1;
            let sum = pv.entry(b.instrument_id.clone()).or_default();
            let typical = (b.high.to_inr() + b.low.to_inr() + b.close.to_inr()) / 3.0;
            sum.0 += typical * b.volume as f64;
            sum.1 += b.volume;
            b.vwap = FixedPrice::from_inr(if sum.1 > 0 {
                sum.0 / sum.1 as f64
            } else {
                typical
            });
        }
        let complete = expected.iter().all(|id| counts.get(id) == Some(&375));
        let atr = history
            .iter()
            .filter(|(_, h)| h.ranges.len() == 14 && h.close > 0.0)
            .map(|(id, h)| (id.clone(), h.ranges.iter().sum::<f64>() / 14.0 / h.close))
            .collect();
        let gap = update_history(&bars, &mut history);
        total_bars += bars.len();
        let action_excluded = actions
            .iter()
            .any(|a| a.exclude_session && a.ex_date == date);
        if !complete || gap || action_excluded {
            excluded.push(json!({"date":date,"reason":if action_excluded {"published_special_corporate_action_session"} else if gap {"large_gap_or_corporate_action"} else {"incomplete_regular_session"},"counts":counts}));
            continue;
        }
        bars.sort_by_key(|b| {
            (
                b.ts_close_ns,
                if b.instrument_id == "NSE:IDX:NIFTY50" {
                    0
                } else {
                    1
                },
                b.instrument_id.clone(),
            )
        });
        accepted.push(Day { date, bars, atr });
    }
    Ok((
        accepted,
        json!({"source_bars":total_bars,"expected_instruments":expected,"excluded":excluded,"excluded_instruments":excluded_instruments,
        "cohort":cohort,"vwap":"causal_session_bar_typical_price_volume_proxy","required_minutes_per_instrument":375}),
    ))
}
#[derive(Default)]
struct OrbState {
    high: f64,
    low: f64,
    count: usize,
    attempted: bool,
    entry: f64,
    exiting: bool,
}
struct ResearchOrb {
    config: Candidate,
    atr: BTreeMap<String, f64>,
    state: BTreeMap<String, OrbState>,
    index_open: f64,
    index_last: f64,
    index_ts: i64,
}
impl Strategy for ResearchOrb {
    fn id(&self) -> &str {
        &self.config.id
    }
    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if b.instrument_id == "NSE:IDX:NIFTY50" {
            if self.index_open == 0.0 {
                self.index_open = b.open.to_inr();
            }
            self.index_last = b.close.to_inr();
            self.index_ts = b.ts_close_ns;
            return vec![];
        }
        if !b.instrument_id.starts_with("NSE:EQ:") {
            return vec![];
        }
        let stop_pct = if self.config.atr_multiple == 0.0 {
            0.006
        } else {
            let Some(atr) = self.atr.get(&b.instrument_id) else {
                return vec![];
            };
            (atr * self.config.atr_multiple).clamp(0.003, 0.03)
        };
        let s = self.state.entry(b.instrument_id.clone()).or_default();
        let hms = ns_to_ist_hms(b.ts_close_ns);
        let close = b.close.to_inr();
        if hms.as_str() <= "09:20:00" {
            s.high = s.high.max(b.high.to_inr());
            s.low = if s.low == 0.0 {
                b.low.to_inr()
            } else {
                s.low.min(b.low.to_inr())
            };
            s.count += 1;
            return vec![];
        }
        let pos = cache.position("equity_mis", &b.instrument_id);
        let mut order = None;
        if pos.net_qty != 0 && !s.exiting {
            let entry = if s.entry > 0.0 {
                s.entry
            } else {
                pos.avg_entry_price.to_inr()
            };
            let pnl_direction = (close / entry - 1.0) * if pos.net_qty > 0 { 1.0 } else { -1.0 };
            if pnl_direction <= -stop_pct || pnl_direction >= stop_pct * self.config.target_r {
                s.exiting = true;
                order = Some((
                    if pos.net_qty > 0 {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    pos.net_qty.abs(),
                    true,
                ));
            }
        } else if pos.net_qty == 0 && !s.attempted && s.count == 5 {
            let baseline = self.config.atr_multiple == 0.0;
            let start = if baseline { "09:21:00" } else { "09:30:00" };
            if hms.as_str() < start || hms.as_str() > "14:00:00" {
                return vec![];
            }
            let range = (s.high - s.low) / close;
            if !baseline && !(0.001..=0.02).contains(&range) {
                return vec![];
            }
            let side = if close > s.high && b.close > b.vwap {
                Some(Side::Buy)
            } else if close < s.low && b.close < b.vwap {
                Some(Side::Sell)
            } else {
                None
            };
            if let Some(side) = side {
                if self.config.index_aligned
                    && (self.index_ts != b.ts_close_ns
                        || self.index_open <= 0.0
                        || (side == Side::Buy && self.index_last <= self.index_open)
                        || (side == Side::Sell && self.index_last >= self.index_open))
                {
                    return vec![];
                }
                let risk = cache.book_equity("equity_mis") * 0.005;
                let qty = ((risk / (close * stop_pct).max(0.5)) as i64)
                    .min((cache.book_equity("equity_mis") * 1.5 / close) as i64);
                if qty > 0 {
                    s.attempted = true;
                    order = Some((side, qty, false));
                }
            }
        }
        if let Some((side, qty, reduce_only)) = order {
            vec![StrategyCommand::Order(OrderIntentCommand {
                ts_ns: clock.now_ns(),
                strategy_id: self.config.id.clone(),
                instrument_id: b.instrument_id.clone(),
                side,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "RESEARCH_ORB".into(),
            })]
        } else {
            vec![]
        }
    }
    fn on_fill(&mut self, f: &FillEvent, cache: &StateCache) {
        if let Some(s) = self.state.get_mut(&f.instrument_id) {
            let pos = cache.position("equity_mis", &f.instrument_id);
            s.entry = pos.avg_entry_price.to_inr();
            if pos.net_qty == 0 {
                s.exiting = false;
            }
        }
    }
}
#[derive(Clone, Debug, Serialize, Default)]
pub struct Metrics {
    pub gross_pnl: f64,
    pub slippage_drag: f64,
    pub fees: f64,
    pub net_pnl: f64,
    pub fills: usize,
    pub closed_trades: usize,
    pub days: usize,
    pub traded_days: usize,
    pub clean: bool,
    pub flat: bool,
    pub max_drawdown: f64,
}
pub(crate) fn closed_trades(fills: &[FillEvent]) -> usize {
    let mut positions = BTreeMap::<String, i64>::new();
    let mut count = 0;
    for fill in fills {
        let net = positions.entry(fill.instrument_id.clone()).or_default();
        let previous = *net;
        *net += if fill.side == Side::Buy {
            fill.qty
        } else {
            -fill.qty
        };
        if previous != 0 && *net == 0 {
            count += 1;
        }
    }
    count
}
fn research_gate_passes(combined: &Metrics, hold: &Metrics, stressed: &Metrics) -> bool {
    combined.clean
        && combined.flat
        && combined.net_pnl > 0.0
        && hold.clean
        && hold.flat
        && hold.net_pnl > 0.0
        && stressed.clean
        && stressed.flat
        && stressed.net_pnl > 0.0
        && hold.fills >= 20
}

pub(crate) fn aggregate(rows: &[Metrics]) -> Metrics {
    let mut out = Metrics {
        clean: true,
        flat: true,
        ..Default::default()
    };
    let (mut equity, mut peak) = (0.0f64, 0.0f64);
    for m in rows {
        out.gross_pnl += m.gross_pnl;
        out.slippage_drag += m.slippage_drag;
        out.fees += m.fees;
        out.net_pnl += m.net_pnl;
        out.closed_trades += m.closed_trades;
        out.fills += m.fills;
        out.days += m.days;
        out.traded_days += m.traded_days;
        out.clean &= m.clean;
        out.flat &= m.flat;
        equity += m.net_pnl;
        peak = peak.max(equity);
        out.max_drawdown = out.max_drawdown.max(peak - equity);
    }
    out.gross_pnl = (out.gross_pnl * 100.0).round() / 100.0;
    out.slippage_drag = (out.slippage_drag * 100.0).round() / 100.0;
    out.fees = (out.fees * 100.0).round() / 100.0;
    out.net_pnl = (out.net_pnl * 100.0).round() / 100.0;
    out.max_drawdown = (out.max_drawdown * 100.0).round() / 100.0;
    out
}
fn evaluate(day: &Day, c: &Candidate, policy: &Policy, seed: u64, stress: bool) -> Metrics {
    if c.id == "cash" {
        return Metrics {
            days: 1,
            clean: true,
            flat: true,
            ..Default::default()
        };
    }
    let mut kernel = replay_day(day, c, policy, seed, stress, false);
    let report = kernel.report(day.bars.len());
    let b = &report.books["equity_mis"];
    Metrics {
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
    }
}
fn replay_day(
    day: &Day,
    c: &Candidate,
    policy: &Policy,
    seed: u64,
    stress: bool,
    record_wal: bool,
) -> TradingKernel {
    let mut kernel = make_kernel(day, policy, seed, stress, record_wal);
    kernel.add_strategy(Box::new(ResearchOrb {
        config: c.clone(),
        atr: day.atr.clone(),
        state: BTreeMap::new(),
        index_open: 0.0,
        index_last: 0.0,
        index_ts: 0,
    }));
    for b in &day.bars {
        kernel.feed_event(KernelEvent::Bar(b.clone()));
    }
    kernel
}
pub(crate) fn make_kernel(
    day: &Day,
    policy: &Policy,
    seed: u64,
    stress: bool,
    record_wal: bool,
) -> TradingKernel {
    let mut policy = policy.clone();
    policy.simulation.conservative_bar_fills = true;
    if stress {
        policy.simulation.default_equity_half_spread_bps *= 2.0;
        policy.simulation.impact_bps_per_pct_bar_vol *= 2.0;
    }
    let mut reg = InstrumentRegistry::new();
    for b in &day.bars {
        if b.instrument_id.starts_with("NSE:EQ:") && reg.get(&b.instrument_id).is_none() {
            let mut inst = Instrument::equity_mis(
                b.instrument_id.trim_start_matches("NSE:EQ:"),
                "RESEARCH",
                false,
            );
            inst.canonical_id = b.instrument_id.clone();
            reg.register(inst);
        }
    }
    let kernel = TradingKernel::new(policy, day.bars[0].ts_open_ns, reg, record_wal, seed);
    kernel
}
fn select(matrix: &[Vec<Metrics>], start: usize, end: usize) -> usize {
    let mut best = 0;
    let mut net = 0.0;
    for (i, rows) in matrix.iter().enumerate().skip(1) {
        let m = aggregate(&rows[start..end]);
        if m.clean && m.flat && m.fills >= 20 && m.net_pnl > net {
            best = i;
            net = m.net_pnl;
        }
    }
    best
}
/// Fits each fold on prior sessions only. No candidate sweep is run on the sealed holdout.
pub fn walk_forward(
    root: &Path,
    policy: &Policy,
    train: usize,
    test: usize,
    holdout: usize,
) -> Result<Value, String> {
    if train < 20 || test == 0 || holdout < 20 {
        return Err("train>=20, test>0, holdout>=20 required".into());
    }
    let (days, quality) = load_days(root, Some("2026-08-24"))?;
    // First 14 complete sessions are warmup; ATR values are derived only from prior days.
    let days = &days[14.min(days.len())..];
    if days.len() < train + test + holdout {
        return Err(format!("insufficient complete sessions: {}", days.len()));
    }
    let split = days.len() - holdout;
    let configs = candidates();
    let matrix: Vec<Vec<Metrics>> = configs
        .iter()
        .map(|c| {
            days[..split]
                .iter()
                .enumerate()
                .map(|(i, d)| evaluate(d, c, policy, 42 + i as u64, false))
                .collect()
        })
        .collect();
    let mut folds = Vec::new();
    let mut oos = Vec::new();
    let mut curve = Vec::new();
    for start in (train..split).step_by(test) {
        let end = (start + test).min(split);
        let picked = select(&matrix, start - train, start);
        let metrics = aggregate(&matrix[picked][start..end]);
        for i in start..end {
            oos.push(matrix[picked][i].clone());
            curve.push(json!({"date":days[i].date,"phase":"walk_forward","candidate":configs[picked].id,"metrics":matrix[picked][i]}));
        }
        folds.push(json!({"train_start":days[start-train].date,"train_end":days[start-1].date,
            "test_start":days[start].date,"test_end":days[end-1].date,"chosen":configs[picked],
            "training_metrics":aggregate(&matrix[picked][start-train..start]),"test_metrics":metrics}));
    }
    // Freeze selection using only the final training window before touching holdout.
    let picked = select(&matrix, split - train, split);
    let final_rows: Vec<_> = days[split..]
        .iter()
        .enumerate()
        .map(|(i, d)| evaluate(d, &configs[picked], policy, 42 + (split + i) as u64, false))
        .collect();
    let stress_rows: Vec<_> = days[split..]
        .iter()
        .enumerate()
        .map(|(i, d)| evaluate(d, &configs[picked], policy, 42 + (split + i) as u64, true))
        .collect();
    for (i, m) in final_rows.iter().enumerate() {
        curve.push(json!({"date":days[split+i].date,"phase":"sealed_holdout","candidate":configs[picked].id,"metrics":m}));
    }
    let mut all = oos.clone();
    all.extend(final_rows.clone());
    let combined = aggregate(&all);
    let diagnostics: Vec<_> = configs
        .iter()
        .enumerate()
        .map(|(i, c)| json!({"candidate":c,"development_only":aggregate(&matrix[i])}))
        .collect();
    let hold = aggregate(&final_rows);
    let stressed = aggregate(&stress_rows);
    let holdout_nonflat_dates: Vec<String> = final_rows
        .iter()
        .enumerate()
        .filter(|(_, m)| !m.flat || !m.clean)
        .map(|(i, _)| days[split + i].date.clone())
        .collect();
    let stressed_nonflat_dates: Vec<String> = stress_rows
        .iter()
        .enumerate()
        .filter(|(_, m)| !m.flat || !m.clean)
        .map(|(i, _)| days[split + i].date.clone())
        .collect();
    Ok(
        json!({"schema_version":1,"mode":"paper_research","train_sessions":train,"test_sessions":test,"holdout_sessions":holdout,
        "quality":quality,"usable_sessions":days.len(),"first_date":days[0].date,"last_date":days.last().unwrap().date,
        "candidates_tested":configs.len(),"development_diagnostics":diagnostics,"folds":folds,
        "walk_forward":aggregate(&oos),"frozen_final_candidate":configs[picked],
        "final_training_start":days[split-train].date,"final_training_end":days[split-1].date,
        "holdout_start":days[split].date,"holdout_end":days.last().unwrap().date,"holdout":hold,"holdout_stressed":stressed,
        "holdout_unsettled_dates":holdout_nonflat_dates,"stressed_unsettled_dates":stressed_nonflat_dates,
        "combined_oos":combined,"daily_oos":curve,
        "live_ready":false,"gate_meaning":"further_paper_validation_only",
        "research_gate_passed":research_gate_passes(&combined, &hold, &stressed),
        "limitations":["Current intended 2026 fees applied to every historical day, not historically effective fees",
            "Daily-reset 25000 INR book, no compounding; summed P&L is not compounded portfolio return",
            "Bar-close stop/target signals with next-observed-close protected LIMIT fills; not intrabar stop execution",
            "Historical tick sizes, surveillance and instrument eligibility not reconstructed",
            "One fixed pre-period equity cohort; broker availability and missing-data exclusions limit representativeness",
            "VWAP is an OHLCV approximation, not exchange trade-level VWAP",
            "No model training or Jev API calls; model confidence has not been validated as a trading signal"]}),
    )
}

/// Development-only diagnostics. Never loads bars beyond the supplied cutoff.
pub fn development_audit(root: &Path, policy: &Policy, end_date: &str) -> Result<Value, String> {
    if end_date >= "2026-08-25" {
        return Err("development cutoff must precede consumed holdout".into());
    }
    let (days, quality) = load_days(root, Some(end_date))?;
    let days = &days[14.min(days.len())..];
    let mut summaries = Vec::new();
    let mut cases = Vec::new();
    for c in candidates().iter().skip(1) {
        let mut rows = Vec::new();
        let mut bad = Vec::new();
        for (i, d) in days.iter().enumerate() {
            let m = evaluate(d, c, policy, 42 + i as u64, false);
            if !m.flat {
                if bad.is_empty() {
                    let kernel = replay_day(d, c, policy, 42 + i as u64, false, true);
                    let decisions: Vec<_> = kernel
                        .wal
                        .iter()
                        .filter(|e| !matches!(e.event, KernelEvent::Bar(_) | KernelEvent::Tick(_)))
                        .collect();
                    cases.push(json!({"candidate":c,"date":d.date,"positions":kernel.cache.open_positions(None),
                        "orders":kernel.cache.orders,"events":decisions}));
                }
                bad.push(d.date.clone());
            }
            rows.push(m);
        }
        summaries.push(json!({"candidate":c,"metrics":aggregate(&rows),"nonflat_dates":bad}));
    }
    Ok(
        json!({"kind":"development_only_audit","end_date":end_date,"quality":quality,"candidates":summaries,"first_failure_cases":cases}),
    )
}

fn evaluate_tuned(
    day: &Day,
    c: &crate::tuning::TuningConfig,
    policy: &Policy,
    seed: u64,
    stress: bool,
) -> Metrics {
    let mut kernel = make_kernel(day, policy, seed, stress, false);
    kernel.add_strategy(Box::new(crate::tuning::TunedStrategy::new(
        c.clone(),
        day.atr.clone(),
    )));
    for b in &day.bars {
        kernel.feed_event(KernelEvent::Bar(b.clone()));
    }
    let r = kernel.report(day.bars.len());
    let b = &r.books["equity_mis"];
    Metrics {
        gross_pnl: b.gross_pnl,
        slippage_drag: b.total_slippage,
        fees: b.total_fees,
        net_pnl: b.net_pnl,
        fills: r.fills_total,
        closed_trades: closed_trades(&kernel.cache.fills),
        days: 1,
        traded_days: usize::from(r.fills_total > 0),
        clean: r.reconcile_clean,
        flat: b.open_positions == 0,
        max_drawdown: 0.0,
    }
}
pub fn tune_development(root: &Path, policy: &Policy) -> Result<Value, String> {
    let (days, quality) = load_days(root, Some("2026-08-24"))?;
    let days = &days[14.min(days.len())..];
    let split = days.partition_point(|d| d.date.as_str() < "2026-01-01");
    if split < 120 || days.len() - split < 20 {
        return Err("insufficient development data".into());
    }
    let grid = crate::tuning::grid();
    let mut leaderboard = Vec::new();
    let mut best = None;
    let mut best_net = f64::NEG_INFINITY;
    for (i, c) in grid.iter().enumerate() {
        let rows: Vec<_> = days[..split]
            .iter()
            .enumerate()
            .map(|(j, d)| evaluate_tuned(d, c, policy, 42 + j as u64, false))
            .collect();
        let m = aggregate(&rows);
        if m.clean && m.flat && m.closed_trades >= 50 && m.traded_days >= 50 && m.net_pnl > best_net
        {
            best = Some(i);
            best_net = m.net_pnl;
        }
        leaderboard.push(json!({"candidate":c,"id":c.id(),"training":m}));
    }
    let Some(best) = best else {
        return Err("no clean flat trading candidate".into());
    };
    let c = &grid[best];
    let mut validation = Vec::new();
    let mut stress = Vec::new();
    let mut curve = Vec::new();
    for (i, d) in days[split..].iter().enumerate() {
        let m = evaluate_tuned(d, c, policy, 42 + (split + i) as u64, false);
        stress.push(evaluate_tuned(d, c, policy, 42 + (split + i) as u64, true));
        curve.push(json!({"date":d.date,"metrics":m}));
        validation.push(m);
    }
    let metrics = aggregate(&validation);
    let stressed = aggregate(&stress);
    Ok(
        json!({"kind":"reused_development_data_tuning_not_unseen_test","all_trials":leaderboard,"grid_size":grid.len(),
        "training_start":days[0].date,"training_end":days[split-1].date,"training_sessions":split,
        "validation_start":days[split].date,"validation_end":days.last().unwrap().date,"validation_sessions":validation.len(),
        "chosen_before_validation":c,"id":c.id(),"training_net":best_net,"validation":metrics,"stressed_validation":stressed,
        "daily_validation":curve,"quality":quality,"consumed_holdout_accessed":false,"live_ready":false,
        "paper_candidate_gate":best_net>0.0&&metrics.net_pnl>0.0&&stressed.net_pnl>0.0&&metrics.flat&&metrics.clean,
        "capital":"daily reset 25000 INR, no compounding","selection":"highest training net among clean flat candidates with >=50 closed trades on >=50 training sessions; cash remains deployment benchmark"}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selection_never_looks_at_test_rows_and_rejects_losing_rules() {
        let cash = Metrics {
            days: 1,
            clean: true,
            flat: true,
            ..Default::default()
        };
        let win = Metrics {
            net_pnl: 1.0,
            fills: 1,
            ..cash.clone()
        };
        let mut matrix = vec![vec![cash.clone(); 40], vec![win.clone(); 40]];
        assert_eq!(select(&matrix, 0, 20), 1);
        for m in &mut matrix[1][20..] {
            m.net_pnl = -1000000.0;
            m.clean = false;
        }
        assert_eq!(select(&matrix, 0, 20), 1);
        for m in &mut matrix[1][..20] {
            m.net_pnl = -1.0;
        }
        assert_eq!(select(&matrix, 0, 20), 0);
    }
    #[test]
    fn net_subtracts_fees_once_and_slippage_is_attributed_separately() {
        let m = Metrics {
            gross_pnl: 10.0,
            slippage_drag: 2.0,
            fees: 3.0,
            net_pnl: 7.0,
            days: 1,
            clean: true,
            flat: true,
            ..Default::default()
        };
        let total = aggregate(&[m.clone(), m]);
        assert_eq!(total.net_pnl, 14.0);
        assert_eq!(total.gross_pnl - total.fees, total.net_pnl);
        assert_eq!(total.slippage_drag, 4.0);
    }
    #[test]
    fn missing_security_requires_an_explicit_preserved_quality_exclusion() {
        use std::io::Write;
        let root = std::env::temp_dir().join(format!(
            "daytrader-quality-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let partition = root.join("date=2026-01-02");
        fs::create_dir_all(&partition).unwrap();
        let cohort = json!({"asof":"2025-12-31","instruments":[{"canonical_id":"NSE:EQ:A"},{"canonical_id":"NSE:EQ:B"}]});
        fs::write(
            root.join("cohort.json"),
            serde_json::to_vec(&cohort).unwrap(),
        )
        .unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let start = crate::clock::ist_ymd_hms_to_ns(2026, 1, 2, 9, 15, 0);
        for i in 0..375 {
            for id in ["NSE:EQ:A", "NSE:IDX:NIFTY50"] {
                writeln!(gz,"{}",json!({"event_type":"BarEvent","payload":{"ts_open_ns":start+i*60_000_000_000i64,"ts_close_ns":start+(i+1)*60_000_000_000i64,"instrument_id":id,"interval_sec":60,"open":100.0,"high":100.0,"low":100.0,"close":100.0,"vwap":100.0,"volume":1000}})).unwrap();
            }
        }
        fs::write(
            partition.join("bars_1m-test.jsonl.gz"),
            gz.finish().unwrap(),
        )
        .unwrap();
        assert!(load_days(&root, None).unwrap().0.is_empty());
        let manifest = json!({"plan":{"corporate_actions":[],"excluded_instruments":[{"instrument_id":"NSE:EQ:B","reason":"unresolved_scale"}]}});
        fs::write(
            root.join("nominal-manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let (days, quality) = load_days(&root, None).unwrap();
        assert_eq!(days.len(), 1);
        assert_eq!(
            quality["excluded_instruments"][0]["reason"],
            "unresolved_scale"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(root.join("cohort.json")).unwrap()).unwrap(),
            cohort
        );
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn research_simulator_never_fills_at_an_open_before_eligibility_or_without_volume() {
        use crate::{
            instruments::ProductType,
            orders::{Order, OrderState},
            venue::PaperMatchingEngine,
        };
        let mut policy =
            Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        policy.simulation.conservative_bar_fills = true;
        let mut venue = PaperMatchingEngine::new(policy.simulation, 42);
        let inst = Instrument::equity_mis("TEST", "TEST", false);
        let mut reg = InstrumentRegistry::new();
        reg.register(inst.clone());
        let order = Order {
            reduce_only: false,
            client_order_id: "O1".into(),
            strategy_id: "test".into(),
            book: "equity_mis".into(),
            instrument_id: inst.canonical_id.clone(),
            side: Side::Buy,
            qty: 1,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(200.0),
            trigger_price: None,
            product: ProductType::Mis,
            state: OrderState::Created { ts_ns: 1 },
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
            fills: vec![],
        };
        venue.submit_order(1, order);
        let mut b = BarEvent {
            ts_open_ns: 0,
            ts_close_ns: 60_000_000_000,
            instrument_id: inst.canonical_id,
            interval_sec: 60,
            open: FixedPrice::from_inr(100.0),
            high: FixedPrice::from_inr(120.0),
            low: FixedPrice::from_inr(90.0),
            close: FixedPrice::from_inr(110.0),
            volume: 0,
            vwap: FixedPrice::from_inr(105.0),
            oi: 0,
        };
        assert!(venue.on_bar(&b, &reg).is_empty());
        b.volume = 1000;
        let fills = venue.on_bar(&b, &reg);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].reference_price, b.close);
        assert!(fills[0].price >= b.close);
        assert_eq!(fills[0].ts_ns, b.ts_close_ns);
    }

    #[test]
    fn audit_m12_research_gate_fails_when_stressed_holdout_not_flat_or_unclean() {
        let ok_agg = Metrics {
            days: 20,
            fills: 25,
            gross_pnl: 5000.0,
            slippage_drag: 200.0,
            fees: 300.0,
            net_pnl: 4500.0,
            max_drawdown: 400.0,
            flat: true,
            clean: true,
            ..Default::default()
        };
        assert!(research_gate_passes(&ok_agg, &ok_agg, &ok_agg));
        let mut not_flat = ok_agg.clone();
        not_flat.flat = false;
        assert!(!research_gate_passes(&ok_agg, &ok_agg, &not_flat));
        let mut not_clean = ok_agg.clone();
        not_clean.clean = false;
        assert!(!research_gate_passes(&ok_agg, &ok_agg, &not_clean));
    }
}
