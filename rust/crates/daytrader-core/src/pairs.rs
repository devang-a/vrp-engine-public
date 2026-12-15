//! One beta-hedged bank pair, calibrated strictly on preceding complete sessions.
//! All orders/cancellations use the ordinary single-threaded paper risk/OMS.
use crate::{
    cache::StateCache,
    clock::SimClock,
    events::{BarEvent, FillEvent, KernelEvent, OrderIntentCommand},
    instruments::Side,
    money::FixedPrice,
    orders::OrderType,
    research::{aggregate, closed_trades, load_days, make_kernel, Day, Metrics},
    risk::Policy,
    strategy::{Strategy, StrategyCommand},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{cell::RefCell, collections::VecDeque, path::Path, rc::Rc};
const A: &str = "NSE:EQ:HDFCBANK";
const B: &str = "NSE:EQ:ICICIBANK";
#[derive(Clone)]
struct PairPath {
    a: Vec<f64>,
    b: Vec<f64>,
    open_a: f64,
    open_b: f64,
}
#[derive(Clone, Debug, PartialEq)]
struct Calibration {
    beta: f64,
    mean: Vec<f64>,
    sigma: Vec<f64>,
}
fn calibrate(history: &VecDeque<PairPath>) -> Option<Calibration> {
    if history.len() < 40 {
        return None;
    }
    let (mut sx, mut sy, mut sxx, mut sxy, mut count) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for path in history {
        for i in (9..375).step_by(5) {
            let x = (path.b[i] / path.b[i - 5]).ln();
            let y = (path.a[i] / path.a[i - 5]).ln();
            sx += x;
            sy += y;
            sxx += x * x;
            sxy += x * y;
            count += 1.0;
        }
    }
    let variance = sxx - sx * sx / count;
    let beta = if variance > 1e-12 {
        ((sxy - sx * sy / count) / variance).clamp(0.5, 2.0)
    } else {
        1.0
    };
    let mut mean = vec![0.0; 375];
    let mut sigma = vec![0.001; 375];
    for i in 0..375 {
        let values: Vec<_> = history
            .iter()
            .map(|p| (p.a[i] / p.open_a).ln() - beta * (p.b[i] / p.open_b).ln())
            .collect();
        mean[i] = values.iter().sum::<f64>() / values.len() as f64;
        sigma[i] = (values.iter().map(|v| (v - mean[i]).powi(2)).sum::<f64>()
            / (values.len() - 1) as f64)
            .sqrt()
            .max(0.001);
    }
    Some(Calibration { beta, mean, sigma })
}
fn prior_models(paths: &[Option<PairPath>]) -> Vec<Option<Calibration>> {
    let mut history = VecDeque::new();
    let mut models = Vec::new();
    for path in paths {
        models.push(calibrate(&history));
        if let Some(path) = path {
            history.push_back(path.clone());
            if history.len() > 60 {
                history.pop_front();
            }
        }
    }
    models
}
fn pair_path(day: &Day) -> Option<PairPath> {
    let a: Vec<_> = day.bars.iter().filter(|b| b.instrument_id == A).collect();
    let b: Vec<_> = day.bars.iter().filter(|b| b.instrument_id == B).collect();
    if a.len() != 375 || b.len() != 375 {
        return None;
    }
    Some(PairPath {
        a: a.iter().map(|b| b.close.to_inr()).collect(),
        b: b.iter().map(|b| b.close.to_inr()).collect(),
        open_a: a[0].open.to_inr(),
        open_b: b[0].open.to_inr(),
    })
}
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct PairConfig {
    pub entry_z: f64,
    pub minimum_dislocation_bps: f64,
    pub hold_minutes: i64,
}
#[derive(Default, Clone, Serialize)]
struct Counts {
    attempts: usize,
    paired_entries: usize,
    completed_pairs: usize,
    aborted_entries: usize,
    // Single-attempt daily diagnostics; aggregate counts leave these empty.
    entry_dislocation_bps: Option<f64>,
    entry_sigma_bps: Option<f64>,
    entry_beta: Option<f64>,
    entry_signal_ns: Option<i64>,
    exit_signal_ns: Option<i64>,
    exit_reason: Option<String>,
}
struct BankPair {
    model: Calibration,
    config: PairConfig,
    counts: Rc<RefCell<Counts>>,
    attempted: bool,
    active: bool,
    confirmed: bool,
    aborted: bool,
    closing: bool,
    had_fill: bool,
    entry_ns: i64,
    initial_equity: f64,
    risk: f64,
    qty_a: i64,
    qty_b: i64,
    direction: f64,
    open_a: f64,
    open_b: f64,
    last_pair_ns: i64,
}
impl BankPair {
    fn new(model: Calibration, config: PairConfig, counts: Rc<RefCell<Counts>>) -> Self {
        Self {
            model,
            config,
            counts,
            attempted: false,
            active: false,
            confirmed: false,
            aborted: false,
            closing: false,
            had_fill: false,
            entry_ns: 0,
            initial_equity: 0.0,
            risk: 0.0,
            qty_a: 0,
            qty_b: 0,
            direction: 0.0,
            open_a: 0.0,
            open_b: 0.0,
            last_pair_ns: 0,
        }
    }
    fn order(&self, id: &str, qty: i64, clock: &SimClock, cache: &StateCache, reduce_only: bool) -> StrategyCommand {
        let side = if qty > 0 { Side::Buy } else { Side::Sell };
        let stop_loss_price = if reduce_only {
            None
        } else {
            let mp = cache.mark_price(id).to_inr();
            if mp > 0.0 {
                let stop_pct = 0.018;
                Some(FixedPrice::from_inr(if side == Side::Buy {
                    mp * (1.0 - stop_pct)
                } else {
                    mp * (1.0 + stop_pct)
                }))
            } else {
                None
            }
        };
        StrategyCommand::Order(OrderIntentCommand {
            ts_ns: clock.now_ns(),
            strategy_id: "bank_pair".into(),
            instrument_id: id.into(),
            side,
            qty: qty.abs(),
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price,
            reduce_only,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: if reduce_only {
                "PAIR_EXIT".into()
            } else {
                "PAIR_ENTRY".into()
            },
        })
    }
    fn abort(&mut self) {
        if !self.aborted {
            let mut counts = self.counts.borrow_mut();
            counts.aborted_entries += 1;
            counts.exit_reason = Some("incomplete_pair_entry".into());
            self.aborted = true;
        }
        self.closing = true;
    }
}
impl Strategy for BankPair {
    fn id(&self) -> &str {
        "bank_pair"
    }
    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if b.instrument_id == A && self.open_a == 0.0 {
            self.open_a = b.open.to_inr();
        }
        if b.instrument_id != A && b.instrument_id != B {
            return Vec::new();
        }
        if b.instrument_id == B && self.open_b == 0.0 {
            self.open_b = b.open.to_inr();
        }
        let Some(a) = cache.bars.get(&(A.into(), 60)).and_then(|rows| rows.back()) else {
            return Vec::new();
        };
        let Some(b) = cache.bars.get(&(B.into(), 60)).and_then(|rows| rows.back()) else {
            return Vec::new();
        };
        if a.ts_close_ns != b.ts_close_ns
            || b.ts_close_ns != clock.now_ns()
            || self.last_pair_ns == clock.now_ns()
            || self.open_a <= 0.0
            || self.open_b <= 0.0
        {
            return Vec::new();
        }
        self.last_pair_ns = clock.now_ns();
        let minute = (b.ts_close_ns / 60_000_000_000 + 330).rem_euclid(1440);
        let i = (minute - 556).clamp(0, 374) as usize;
        let displacement = (a.close.to_inr() / self.open_a).ln()
            - self.model.beta * (b.close.to_inr() / self.open_b).ln()
            - self.model.mean[i];
        let pos_a = cache.position("equity_mis", A).net_qty;
        let pos_b = cache.position("equity_mis", B).net_qty;
        let mut out = Vec::new();
        if self.active {
            if !self.confirmed && clock.now_ns() - self.entry_ns >= 60_000_000_000 {
                for o in cache
                    .active_orders(Some("equity_mis"))
                    .into_iter()
                    .filter(|o| o.strategy_id == self.id() && !o.reduce_only)
                {
                    out.push(StrategyCommand::Cancel {
                        client_order_id: o.client_order_id,
                        reason: "PAIR_ENTRY_TTL".into(),
                    });
                }
                if pos_a == self.qty_a && pos_b == self.qty_b {
                    self.confirmed = true;
                    self.counts.borrow_mut().paired_entries += 1;
                } else {
                    self.abort();
                }
            }
            if self.confirmed && !self.closing {
                let reason = if self.direction * displacement >= 0.0 {
                    Some("mean_cross")
                } else if clock.now_ns() - self.entry_ns
                    >= self.config.hold_minutes * 60_000_000_000
                {
                    Some("holding_deadline")
                } else if cache.book_equity("equity_mis") - self.initial_equity <= -self.risk {
                    Some("marked_risk_stop")
                } else {
                    None
                };
                if let Some(reason) = reason {
                    self.closing = true;
                    let mut counts = self.counts.borrow_mut();
                    counts.exit_signal_ns = Some(clock.now_ns());
                    counts.exit_reason = Some(reason.into());
                }
            }
            if self.closing {
                for o in cache
                    .active_orders(Some("equity_mis"))
                    .into_iter()
                    .filter(|o| o.strategy_id == self.id() && o.reduce_only)
                {
                    out.push(StrategyCommand::Cancel {
                        client_order_id: o.client_order_id,
                        reason: "PAIR_EXIT_REPRICE".into(),
                    });
                }
                if pos_a != 0 {
                    out.push(self.order(A, -pos_a, clock, cache, true));
                }
                if pos_b != 0 {
                    out.push(self.order(B, -pos_b, clock, cache, true));
                }
                if pos_a == 0 && pos_b == 0 {
                    self.active = false;
                }
            }
            return out;
        }
        if self.attempted
            || !(585..=840).contains(&minute)
            || minute % 5 != 0
            || pos_a != 0
            || pos_b != 0
        {
            return out;
        }
        if displacement.abs() < self.config.minimum_dislocation_bps / 10000.0
            || displacement.abs() / self.model.sigma[i] < self.config.entry_z
        {
            return out;
        }
        self.initial_equity = cache.book_equity("equity_mis");
        self.risk = self.initial_equity * 0.005;
        let notional =
            (self.risk / (2.0 * self.model.sigma[i])).min(10000.0 / self.model.beta.max(1.0));
        let qa = (notional / a.close.to_inr()) as i64;
        let qb = (qa as f64 * a.close.to_inr() * self.model.beta / b.close.to_inr()) as i64;
        if qa <= 0 || qb <= 0 {
            return out;
        }
        let ratio = qb as f64 * b.close.to_inr() / (qa as f64 * a.close.to_inr());
        if (ratio / self.model.beta - 1.0).abs() > 0.15 {
            return out;
        }
        self.direction = if displacement > 0.0 { -1.0 } else { 1.0 };
        self.qty_a = qa * self.direction as i64;
        self.qty_b = -qb * self.direction as i64;
        self.active = true;
        self.attempted = true;
        self.entry_ns = clock.now_ns();
        {
            let mut counts = self.counts.borrow_mut();
            counts.attempts += 1;
            counts.entry_dislocation_bps = Some(displacement * 10000.0);
            counts.entry_sigma_bps = Some(self.model.sigma[i] * 10000.0);
            counts.entry_beta = Some(self.model.beta);
            counts.entry_signal_ns = Some(clock.now_ns());
        }
        out.push(self.order(A, self.qty_a, clock, cache, false));
        out.push(self.order(B, self.qty_b, clock, cache, false));
        out
    }
    fn on_fill(&mut self, _: &FillEvent, cache: &StateCache) {
        let a = cache.position("equity_mis", A).net_qty;
        let b = cache.position("equity_mis", B).net_qty;
        if a != 0 || b != 0 {
            self.had_fill = true;
        }
        if self.active && self.had_fill && a == 0 && b == 0 {
            if self.confirmed {
                self.counts.borrow_mut().completed_pairs += 1;
            } else {
                self.abort();
            }
            self.active = false;
        }
    }
}
fn evaluate(
    days: &[Day],
    models: &[Option<Calibration>],
    config: &PairConfig,
    policy: &Policy,
    start: &str,
    end: &str,
    stress: bool,
) -> Result<Value, String> {
    let initial = policy.books["equity_mis"].initial_capital_inr;
    let mut equity = initial;
    let mut daily = Vec::new();
    let mut metrics = Vec::new();
    let mut totals = Counts::default();
    let mut calibrated = 0;
    let mut incomplete = false;
    let mut unsettled_positions: Vec<Value> = Vec::new();
    for (i, day) in days
        .iter()
        .enumerate()
        .filter(|(_, d)| d.date.as_str() >= start && d.date.as_str() <= end)
    {
        if equity <= 0.0 {
            return Err("paper equity exhausted".into());
        }
        let mut local = policy.clone();
        local
            .books
            .get_mut("equity_mis")
            .unwrap()
            .initial_capital_inr = equity;
        let mut kernel = make_kernel(day, &local, 42 + i as u64, stress, false);
        let counts = Rc::new(RefCell::new(Counts::default()));
        if let Some(model) = &models[i] {
            calibrated += 1;
            kernel.add_strategy(Box::new(BankPair::new(
                model.clone(),
                config.clone(),
                counts.clone(),
            )));
        }
        for bar in &day.bars {
            kernel.feed_event(KernelEvent::Bar(bar.clone()));
        }
        let report = kernel.report(day.bars.len());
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
        let c = counts.borrow().clone();
        totals.attempts += c.attempts;
        totals.paired_entries += c.paired_entries;
        totals.completed_pairs += c.completed_pairs;
        totals.aborted_entries += c.aborted_entries;
        daily.push(json!({"date":day.date,"equity":equity,"metrics":m,"pair_counts":c,"fills":kernel.cache.fills}));
        metrics.push(m);
        if !was_flat {
            // Preserve marked terminal equity & unsettled exposure, flag incomplete, and halt replay.
            incomplete = true;
            for p in kernel.cache.open_positions(Some("equity_mis")) {
                unsettled_positions.push(json!({
                    "date": day.date,
                    "instrument_id": p.instrument_id,
                    "net_qty": p.net_qty,
                    "avg_entry_price": p.avg_entry_price.to_inr(),
                }));
            }
            break;
        }
    }
    Ok(
        json!({"config":config,"stress":stress,"initial_capital":initial,"ending_equity":equity,"incomplete":incomplete,"unsettled_positions":unsettled_positions,"metrics":aggregate(&metrics),"pair_counts":totals,"calibrated_days":calibrated,"daily":daily}),
    )
}
pub fn research(
    old: &Path,
    new: &Path,
    policy: &Policy,
    selection_path: Option<&Path>,
) -> Result<Value, String> {
    let (mut days, old_quality) = load_days(old, Some("2024-08-09"))?;
    let (more, new_quality) = load_days(new, Some("2026-08-24"))?;
    if days.is_empty()
        || more.is_empty()
        || days.last().map(|d| &d.date) >= more.first().map(|d| &d.date)
    {
        return Err("pair archives overlap or are empty".into());
    }
    days.extend(more);
    let paths: Vec<_> = days.iter().map(pair_path).collect();
    let models = prior_models(&paths);
    let mut candidates = Vec::new();
    let mut best = None;
    let mut best_net = f64::NEG_INFINITY;
    for entry_z in [2.0, 3.0] {
        for minimum_dislocation_bps in [40.0, 80.0] {
            for hold_minutes in [30, 90] {
                let config = PairConfig {
                    entry_z,
                    minimum_dislocation_bps,
                    hold_minutes,
                };
                let result = evaluate(
                    &days,
                    &models,
                    &config,
                    policy,
                    "2023-01-01",
                    "2025-12-31",
                    false,
                )?;
                let m = &result["metrics"];
                let net = m["net_pnl"].as_f64().unwrap();
                if m["clean"] == true
                    && m["flat"] == true
                    && result["pair_counts"]["completed_pairs"].as_u64().unwrap() >= 100
                    && m["traded_days"].as_u64().unwrap() >= 50
                    && net > best_net
                {
                    best = Some(config.clone());
                    best_net = net;
                }
                candidates.push(result);
            }
        }
    }
    let mut out = json!({"kind":"causal_beta_hedged_bank_pair_development","candidates":candidates,"quality":[old_quality,new_quality],"selected":best,"live_approval":false,
        "limits":["Historical OHLCV proxy, no true atomic execution; partial-leg exposure explicitly closed","Same reused development dates, no fresh-date claim","Completed pairs are separate from individual leg round trips","One attempt daily; continuous25000 equity without deposits"]});
    if let Some(path) = selection_path {
        let selected = json!({"config":best,"training_net":if best.is_some(){Some(best_net)}else{None},"selected_using":"2023-01-01..2025-12-31 only"});
        if path.exists() {
            let previous: Value =
                serde_json::from_slice(&std::fs::read(path).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            if previous != selected {
                return Err("sealed pair selection changed".into());
            }
        } else {
            std::fs::write(path, serde_json::to_vec_pretty(&selected).unwrap())
                .map_err(|e| e.to_string())?;
        }
    }
    if let Some(config) = best {
        out["validation"] = evaluate(
            &days,
            &models,
            &config,
            policy,
            "2026-01-01",
            "2026-08-24",
            false,
        )?;
        out["stress"] = evaluate(
            &days,
            &models,
            &config,
            policy,
            "2026-01-01",
            "2026-08-24",
            true,
        )?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn path(day: usize) -> PairPath {
        PairPath {
            a: (0..375)
                .map(|i| 100.0 + (i as f64 * 0.05).sin() * (1.0 + day as f64 * 0.01))
                .collect(),
            b: (0..375).map(|i| 100.0 + (i as f64 * 0.05).sin()).collect(),
            open_a: 100.0,
            open_b: 100.0,
        }
    }
    #[test]
    fn current_and_future_sessions_do_not_change_current_pair_calibration() {
        let mut paths: Vec<_> = (0..65).map(|i| Some(path(i))).collect();
        let before = prior_models(&paths)[50].clone();
        assert!(before.is_some());
        for p in &mut paths[50..] {
            p.as_mut().unwrap().a.iter_mut().for_each(|v| *v *= 3.0);
        }
        assert_eq!(before, prior_models(&paths)[50]);
    }
    fn execution_fixture(partial: bool, reverse: bool) -> (crate::kernel::TradingKernel, Counts) {
        let policy = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let start = crate::clock::ist_ymd_hms_to_ns(2026, 1, 5, 9, 15, 0);
        let mut bars = Vec::new();
        for i in 0..375 {
            for id in if reverse { [B, A] } else { [A, B] } {
                let price: f64 = if id == A && i >= 29 && (partial || i < 31) {
                    101.0
                } else if id == B && partial && i == 30 {
                    102.0
                } else {
                    100.0
                };
                bars.push(BarEvent {
                    ts_open_ns: start + i * 60_000_000_000,
                    ts_close_ns: start + (i + 1) * 60_000_000_000,
                    instrument_id: id.into(),
                    interval_sec: 60,
                    open: FixedPrice::from_inr(100.0),
                    high: FixedPrice::from_inr(price.max(100.0)),
                    low: FixedPrice::from_inr(100.0),
                    close: FixedPrice::from_inr(price),
                    vwap: FixedPrice::from_inr(price),
                    volume: 1_000_000,
                    oi: 0,
                });
            }
        }
        let day = Day {
            date: "2026-01-05".into(),
            bars,
            atr: Default::default(),
        };
        let mut kernel = make_kernel(&day, &policy, 42, false, true);
        let counts = Rc::new(RefCell::new(Counts::default()));
        kernel.add_strategy(Box::new(BankPair::new(
            Calibration {
                beta: 1.0,
                mean: vec![0.0; 375],
                sigma: vec![0.001; 375],
            },
            PairConfig {
                entry_z: 2.0,
                minimum_dislocation_bps: 40.0,
                hold_minutes: 30,
            },
            counts.clone(),
        )));
        for b in &day.bars {
            kernel.feed_event(KernelEvent::Bar(b.clone()));
        }
        let c = counts.borrow().clone();
        (kernel, c)
    }
    #[test]
    fn one_unfilled_leg_is_cancelled_and_filled_exposure_is_closed_without_a_late_hedge() {
        for reverse in [false, true] {
            let (mut kernel, counts) = execution_fixture(true, reverse);
            assert_eq!(counts.attempts, 1);
            assert_eq!(counts.aborted_entries, 1);
            assert_eq!(counts.completed_pairs, 0);
            assert_eq!(counts.exit_reason.as_deref(), Some("incomplete_pair_entry"));
            assert!(kernel.cache.fills.iter().all(|f| f.instrument_id == A));
            assert_eq!(closed_trades(&kernel.cache.fills), 1);
            assert_eq!(kernel.cache.position("equity_mis", A).net_qty, 0);
            assert_eq!(kernel.cache.position("equity_mis", B).net_qty, 0);
            assert!(kernel.cache.active_orders(Some("equity_mis")).is_empty());
            assert!(kernel.report(750).reconcile_clean);
        }
    }
    #[test]
    fn a_completed_pair_is_counted_once_and_both_legs_exit_flat() {
        for reverse in [false, true] {
            let (mut kernel, counts) = execution_fixture(false, reverse);
            assert_eq!(counts.paired_entries, 1);
            assert_eq!(counts.completed_pairs, 1);
            assert_eq!(counts.aborted_entries, 0);
            assert_eq!(counts.exit_reason.as_deref(), Some("mean_cross"));
            assert!(counts.entry_dislocation_bps.unwrap() >= 40.0);
            assert!(counts.exit_signal_ns.unwrap() > counts.entry_signal_ns.unwrap());
            assert_eq!(closed_trades(&kernel.cache.fills), 2);
            assert_eq!(kernel.cache.fills.len(), 4);
            assert_eq!(kernel.cache.position("equity_mis", A).net_qty, 0);
            assert_eq!(kernel.cache.position("equity_mis", B).net_qty, 0);
            assert!(kernel.report(750).reconcile_clean);
        }
    }
}
