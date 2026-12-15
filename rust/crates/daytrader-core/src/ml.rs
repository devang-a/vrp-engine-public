//! Offline causal features and externally scored paper replay. Future prices occur
//! only in explicitly named training labels; predictions remain outside execution.
use crate::{
    cache::StateCache,
    clock::SimClock,
    costs::compute_leg_charges_with_profile,
    events::{BarEvent, FillEvent, KernelEvent, OrderIntentCommand},
    instruments::{Instrument, Side},
    money::{FixedPrice, RoundDir},
    orders::OrderType,
    research::{aggregate, closed_trades, load_days, make_kernel, Metrics},
    risk::Policy,
    strategy::{Strategy, StrategyCommand},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{BufWriter, Write},
    path::Path,
};

pub const FEATURES: &[&str] = &[
    "minute_fraction",
    "weekday_sin",
    "weekday_cos",
    "log_price",
    "atr_fraction",
    "ret_5_atr",
    "ret_15_atr",
    "ret_30_atr",
    "ret_60_atr",
    "from_open_atr",
    "vwap_distance_atr",
    "day_range_atr",
    "range_position",
    "bar_body_range",
    "volume_acceleration",
    "volume_vs_prior_day",
    "index_ret_5_atr",
    "index_ret_15_atr",
    "index_ret_30_atr",
    "index_from_open_atr",
    "index_vwap_atr",
    "relative_ret_15_atr",
    "relative_from_open_atr",
    "prior_day_return_atr",
    "overnight_gap_atr",
    "cross_section_rank",
];
#[derive(Default, Clone)]
struct Prior {
    close: f64,
    volume: i64,
    ret: f64,
}
fn features(
    rows: &[&BarEvent],
    index: &[&BarEvent],
    i: usize,
    atr: f64,
    index_atr: f64,
    prior: &Prior,
    rank: f64,
) -> Vec<f64> {
    let b = rows[i];
    let price = b.close.to_inr();
    let atr = atr.max(0.003);
    let index_atr = index_atr.max(0.003);
    let ret = |bars: &[&BarEvent], lookback: usize, scale: f64| {
        (bars[i].close.to_inr() / bars[i.saturating_sub(lookback)].close.to_inr() - 1.0) / scale
    };
    let own_open = rows[0].open.to_inr();
    let own = (price / own_open - 1.0) / atr;
    let idx = (index[i].close.to_inr() / index[0].open.to_inr() - 1.0) / index_atr;
    let hi = rows[..=i]
        .iter()
        .map(|r| r.high.to_inr())
        .fold(0.0, f64::max);
    let lo = rows[..=i]
        .iter()
        .map(|r| r.low.to_inr())
        .fold(f64::INFINITY, f64::min);
    let recent: i64 = rows[i.saturating_sub(4)..=i].iter().map(|b| b.volume).sum();
    let earlier: i64 = rows[i.saturating_sub(19)..i.saturating_sub(4)]
        .iter()
        .map(|b| b.volume)
        .sum();
    let cum: i64 = rows[..=i].iter().map(|b| b.volume).sum();
    let minute = (b.ts_close_ns / 60_000_000_000 + 330).rem_euclid(1440);
    let weekday =
        ((b.ts_close_ns / 1_000_000_000 + 19800).div_euclid(86400) + 3).rem_euclid(7) as f64;
    let mut x = vec![
        (minute - 555) as f64 / 375.0,
        (weekday * std::f64::consts::TAU / 7.0).sin(),
        (weekday * std::f64::consts::TAU / 7.0).cos(),
        price.ln(),
        atr,
        ret(rows, 5, atr),
        ret(rows, 15, atr),
        ret(rows, 30, atr),
        ret(rows, 60, atr),
        own,
        (price / b.vwap.to_inr() - 1.0) / atr,
        (hi - lo) / price / atr,
        if hi > lo {
            (price - lo) / (hi - lo)
        } else {
            0.5
        },
        (price - b.open.to_inr()) / (b.high.to_inr() - b.low.to_inr()).max(0.01),
        recent as f64 * 3.0 / (earlier.max(1) as f64),
        cum as f64 / prior.volume.max(1) as f64,
        ret(index, 5, index_atr),
        ret(index, 15, index_atr),
        ret(index, 30, index_atr),
        idx,
        (index[i].close.to_inr() / index[i].vwap.to_inr() - 1.0) / index_atr,
        ret(rows, 15, atr) - ret(index, 15, index_atr),
        own - idx,
        prior.ret / atr,
        if prior.close > 0.0 {
            (own_open / prior.close - 1.0) / atr
        } else {
            0.0
        },
        rank,
    ];
    for v in &mut x {
        if !v.is_finite() {
            *v = 0.0;
        }
        *v = v.clamp(-20.0, 20.0);
    }
    x
}
fn stop_fraction(atr: f64) -> f64 {
    (atr * 0.5).clamp(0.003, 0.02)
}
fn quantity(price: f64, atr: f64, equity: f64) -> i64 {
    ((equity * 0.005 / (price * stop_fraction(atr))) as i64)
        .min((equity.min(10000.0) / price) as i64)
        .max(0)
}
/// Counterfactual label estimate: later-close entry/exit, unchanged collars,
/// volume cap and code-derived 2026 fees. Real portfolio replay is authoritative.
fn label(
    rows: &[&BarEvent],
    i: usize,
    horizon: usize,
    side: Side,
    atr: f64,
    policy: &Policy,
) -> f64 {
    if i + 1 >= rows.len() {
        return 0.0;
    }
    let inst = Instrument::equity_mis("LABEL", "LABEL", false);
    let qty = quantity(
        rows[i].close.to_inr(),
        atr,
        policy.books["equity_mis"].initial_capital_inr,
    );
    if qty <= 0 {
        return 0.0;
    }
    let fill_price = |bar: &BarEvent, buy: bool| {
        let imp = ((qty as f64 / bar.volume.max(1) as f64 * 100.0)
            * policy.simulation.impact_bps_per_pct_bar_vol)
            .min(35.0)
            .round() as i64;
        let bps = policy.simulation.default_equity_half_spread_bps.round() as i64 + imp;
        inst.round_to_tick(
            bar.close.scale_bps(if buy { bps } else { -bps }),
            if buy { RoundDir::Up } else { RoundDir::Down },
        )
    };
    let entry = fill_price(rows[i + 1], side == Side::Buy);
    let collar = *policy
        .sebi_and_session
        .market_protection_bps
        .get("EQUITY_MIS")
        .unwrap_or(&50);
    let limit = inst.round_to_tick(
        rows[i]
            .close
            .scale_bps(if side == Side::Buy { collar } else { -collar }),
        if side == Side::Buy {
            RoundDir::Up
        } else {
            RoundDir::Down
        },
    );
    if (side == Side::Buy && entry > limit)
        || (side == Side::Sell && entry < limit)
        || qty > (rows[i + 1].volume as f64 * policy.simulation.max_bar_volume_participation) as i64
    {
        return 0.0;
    }
    let direction = if side == Side::Buy { 1.0 } else { -1.0 };
    let mut exit_index = (i + horizon + 1).min(rows.len() - 1);
    for j in i + 2..exit_index {
        let gain = (rows[j].close.to_inr() / entry.to_inr() - 1.0) * direction;
        if gain <= -stop_fraction(atr) {
            exit_index = j + 1;
            break;
        }
    }
    let exit_side = if side == Side::Buy {
        Side::Sell
    } else {
        Side::Buy
    };
    let exit = fill_price(rows[exit_index], exit_side == Side::Buy);
    let fees = compute_leg_charges_with_profile(
        &inst,
        side,
        qty,
        entry,
        0.0,
        policy.planned_fee_profile,
    )
    .total()
        + compute_leg_charges_with_profile(
            &inst,
            exit_side,
            qty,
            exit,
            0.0,
            policy.planned_fee_profile,
        )
        .total();
    (((exit.to_inr() - entry.to_inr()) * direction * qty as f64 - fees)
        / (entry.to_inr() * qty as f64)
        * 10000.0)
        .clamp(-400.0, 400.0)
}
pub fn export_features(root: &Path, output: &Path, policy: &Policy) -> Result<Value, String> {
    export_features_with_opening(root, output, policy, false)
}
pub fn export_features_with_opening(
    root: &Path,
    output: &Path,
    policy: &Policy,
    opening: bool,
) -> Result<Value, String> {
    let (days, quality) = load_days(root, Some("2026-08-24"))?;
    let file = File::create(output).map_err(|e| e.to_string())?;
    let mut out = BufWriter::new(file);
    let mut prior = BTreeMap::<String, Prior>::new();
    let actions = crate::research::share_actions(root)?;
    let mut previous_date = String::new();
    let mut count = 0;
    for (day_no, day) in days.iter().enumerate() {
        for (id, factor) in
            crate::research::share_factors_between(&actions, &previous_date, &day.date)
        {
            if let Some(p) = prior.get_mut(&id) {
                p.close /= factor;
                p.volume = (p.volume as f64 * factor) as i64;
            }
        }
        for action in actions
            .iter()
            .filter(|a| a.reset_history && a.ex_date > previous_date && a.ex_date <= day.date)
        {
            prior.remove(&action.instrument_id);
        }
        previous_date = day.date.clone();
        let mut grouped = BTreeMap::<String, Vec<&BarEvent>>::new();
        for b in &day.bars {
            grouped.entry(b.instrument_id.clone()).or_default().push(b);
        }
        let index = &grouped["NSE:IDX:NIFTY50"];
        if day_no >= 14 {
            let points: Vec<usize> = if opening {
                vec![4, 9]
                    .into_iter()
                    .chain((14..285).step_by(30))
                    .collect()
            } else {
                (14..285).step_by(30).collect()
            };
            for i in points {
                let mut ranks: Vec<_> = grouped
                    .iter()
                    .filter(|(id, _)| id.starts_with("NSE:EQ:"))
                    .map(|(id, rows)| {
                        (
                            id.clone(),
                            rows[i].close.to_inr() / rows[i.saturating_sub(15)].close.to_inr()
                                - 1.0,
                        )
                    })
                    .collect();
                ranks.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
                for (rank, (id, _)) in ranks.iter().enumerate() {
                    let Some(atr) = day.atr.get(id).copied() else {
                        continue;
                    };
                    let rows = &grouped[id];
                    let x = features(
                        rows,
                        index,
                        i,
                        atr,
                        day.atr.get("NSE:IDX:NIFTY50").copied().unwrap_or(0.01),
                        prior.get(id).unwrap_or(&Prior::default()),
                        rank as f64 / ranks.len().saturating_sub(1).max(1) as f64,
                    );
                    for horizon in [30, 60, 120] {
                        if i + horizon + 1 >= rows.len()
                            || (rows[i].ts_close_ns / 60_000_000_000 + 330).rem_euclid(1440)
                                + horizon as i64
                                > 900
                        {
                            continue;
                        }
                        let row = json!({"date":day.date,"instrument_id":id,"ts_ns":rows[i].ts_close_ns,"horizon":horizon,"atr":atr,"x":x,
                            "long_net_bps":label(rows,i,horizon,Side::Buy,atr,policy),"short_net_bps":label(rows,i,horizon,Side::Sell,atr,policy)});
                        serde_json::to_writer(&mut out, &row).map_err(|e| e.to_string())?;
                        out.write_all(b"\n").map_err(|e| e.to_string())?;
                        count += 1;
                    }
                }
            }
        }
        for (id, rows) in grouped {
            let old = prior.entry(id).or_default();
            let close = rows.last().unwrap().close.to_inr();
            old.ret = if old.close > 0.0 {
                close / old.close - 1.0
            } else {
                0.0
            };
            old.close = close;
            old.volume = rows.iter().map(|r| r.volume).sum();
        }
    }
    out.flush().map_err(|e| e.to_string())?;
    Ok(
        json!({"rows":count,"features":FEATURES,"quality":quality,"opening_points_added":opening,"cutoff":"2026-08-24","labels":"counterfactual_net_bps_estimates_not_portfolio_returns","feature_causality":"current closed bar and preceding observations only"}),
    )
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Forecast {
    pub instrument_id: String,
    pub ts_ns: i64,
    pub side: Side,
    pub score: f64,
    pub horizon: i64,
    pub atr: f64,
}
#[derive(Deserialize)]
pub struct ForecastFile {
    pub from_date: String,
    pub to_date: String,
    pub forecasts: Vec<Forecast>,
    #[serde(default = "six")]
    pub max_entries_per_day: usize,
    #[serde(default)]
    pub initial_capital_inr: Option<f64>,
}
fn six() -> usize {
    6
}
struct Scheduled {
    forecasts: BTreeMap<(i64, String), Forecast>,
    entry_sent: BTreeMap<String, i64>,
    opened: BTreeMap<String, (i64, i64, f64)>,
    exits: BTreeSet<String>,
    entries: usize,
    max_entries: usize,
}
impl Strategy for Scheduled {
    fn id(&self) -> &str {
        "external_cost_model"
    }
    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        let mut commands = Vec::new();
        for o in cache.active_orders(Some("equity_mis")) {
            if o.strategy_id != "external_cost_model" || o.instrument_id != b.instrument_id {
                continue;
            }
            let sent = self
                .entry_sent
                .get(&o.instrument_id)
                .copied()
                .unwrap_or(clock.now_ns());
            // First subsequent bar was allowed to fill. Cancel any stale residual.
            if !o.reduce_only && clock.now_ns() - sent >= 60_000_000_000 {
                commands.push(StrategyCommand::Cancel {
                    client_order_id: o.client_order_id,
                    reason: "FORECAST_ENTRY_TTL".into(),
                });
            }
        }
        let pos = cache.position("equity_mis", &b.instrument_id);
        if pos.net_qty != 0 {
            let (opened, horizon, atr) =
                self.opened
                    .get(&b.instrument_id)
                    .copied()
                    .unwrap_or((clock.now_ns(), 60, 0.01));
            let signed = (b.close.to_inr() / pos.avg_entry_price.to_inr() - 1.0)
                * if pos.net_qty > 0 { 1.0 } else { -1.0 };
            if self.exits.contains(&b.instrument_id)
                || clock.now_ns() - opened >= horizon * 60_000_000_000
                || signed <= -stop_fraction(atr)
            {
                // A stalled regular exit is cancelled and repriced through RiskEngine.
                for o in cache
                    .active_orders(Some("equity_mis"))
                    .into_iter()
                    .filter(|o| {
                        o.reduce_only
                            && o.instrument_id == b.instrument_id
                            && o.strategy_id == "external_cost_model"
                    })
                {
                    commands.push(StrategyCommand::Cancel {
                        client_order_id: o.client_order_id,
                        reason: "FORECAST_EXIT_REPRICE".into(),
                    });
                }
                commands.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.id().into(),
                    instrument_id: b.instrument_id.clone(),
                    side: if pos.net_qty > 0 {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    qty: pos.net_qty.abs(),
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "MODEL_EXIT".into(),
                }));
                self.exits.insert(b.instrument_id.clone());
            }
            return commands;
        }
        if self.entries >= self.max_entries
            || cache
                .active_orders(Some("equity_mis"))
                .iter()
                .any(|o| o.instrument_id == b.instrument_id)
        {
            return commands;
        }
        if let Some(f) = self
            .forecasts
            .get(&(clock.now_ns(), b.instrument_id.clone()))
        {
            let qty = quantity(b.close.to_inr(), f.atr, cache.book_equity("equity_mis"));
            if qty > 0 {
                self.entries += 1;
                self.entry_sent
                    .insert(b.instrument_id.clone(), clock.now_ns());
                self.opened
                    .insert(b.instrument_id.clone(), (clock.now_ns(), f.horizon, f.atr));
                self.exits.remove(&b.instrument_id);
                commands.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: "external_cost_model".into(),
                    instrument_id: b.instrument_id.clone(),
                    side: f.side,
                    qty,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                    reduce_only: false,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: format!("NET_SCORE_{:.2}", f.score),
                }));
            }
        }
        commands
    }
    fn on_fill(&mut self, f: &FillEvent, cache: &StateCache) {
        if cache.position("equity_mis", &f.instrument_id).net_qty == 0 {
            self.opened.remove(&f.instrument_id);
            self.exits.remove(&f.instrument_id);
        }
    }
}
pub fn replay_forecasts(
    root: &Path,
    file: &Path,
    policy: &Policy,
    stress: bool,
) -> Result<Value, String> {
    let plan: ForecastFile =
        serde_json::from_slice(&std::fs::read(file).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    if plan.from_date > plan.to_date
        || plan.max_entries_per_day == 0
        || plan.max_entries_per_day > 6
    {
        return Err("invalid forecast period or entry budget".into());
    }
    if plan.to_date >= "2026-08-25".to_string() {
        return Err("development forecast replay cannot consume reserved dates".into());
    }
    let (days, quality) = load_days(root, Some(&plan.to_date))?;
    let mut summaries = Vec::new();
    let mut curve = Vec::new();
    let mut trades = Vec::new();
    // Research segments can carry the previous segment's ending balance.
    let initial = plan
        .initial_capital_inr
        .unwrap_or(policy.books["equity_mis"].initial_capital_inr);
    if !initial.is_finite() || initial <= 0.0 {
        return Err("invalid initial paper equity".into());
    }
    let mut equity = initial;
    let mut incomplete = false;
    let mut unsettled_positions: Vec<Value> = Vec::new();
    let mut by_day = BTreeMap::<String, Vec<Forecast>>::new();
    for f in plan.forecasts {
        let date = crate::clock::ns_to_ist_date(f.ts_ns);
        if date < plan.from_date || date > plan.to_date {
            return Err("forecast outside declared replay period".into());
        }
        if !f.score.is_finite()
            || f.horizon <= 0
            || f.horizon > 180
            || !f.atr.is_finite()
            || f.atr <= 0.0
        {
            return Err("invalid forecast".into());
        }
        by_day
            .entry(crate::clock::ns_to_ist_date(f.ts_ns))
            .or_default()
            .push(f);
    }
    for (i, d) in days
        .iter()
        .enumerate()
        .filter(|(_, d)| d.date >= plan.from_date)
    {
        if equity <= 0.0 {
            return Err("paper capital exhausted".into());
        }
        let mut selected = BTreeMap::new();
        let mut by_ts = BTreeMap::<i64, Vec<Forecast>>::new();
        for f in by_day.remove(&d.date).unwrap_or_default() {
            by_ts.entry(f.ts_ns).or_default().push(f);
        }
        for (_, mut batch) in by_ts {
            batch.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.instrument_id.cmp(&b.instrument_id))
            });
            for f in batch.into_iter().take(3) {
                selected.insert((f.ts_ns, f.instrument_id.clone()), f);
            }
        }
        let mut local = policy.clone();
        local
            .books
            .get_mut("equity_mis")
            .unwrap()
            .initial_capital_inr = equity;
        let mut kernel = make_kernel(d, &local, 42 + i as u64, stress, false);
        kernel.add_strategy(Box::new(Scheduled {
            forecasts: selected,
            entry_sent: BTreeMap::new(),
            opened: BTreeMap::new(),
            exits: BTreeSet::new(),
            entries: 0,
            max_entries: plan.max_entries_per_day,
        }));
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
        curve.push(json!({"date":d.date,"equity":equity,"metrics":m}));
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
                trades.push(json!({"date":d.date,"instrument_id":f.instrument_id,"entry_ns":e.4,"exit_ns":f.ts_ns,"gross_pnl":e.1,"fees":e.2,"net_pnl":e.1-e.2,"slippage_drag":e.3}));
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
    Ok(
        json!({"kind":"continuous_capital_development_paper_replay","stress":stress,"initial_capital":initial,"ending_equity":equity,
        "incomplete":incomplete,"unsettled_positions":unsettled_positions,
        "metrics":total,"daily":curve,"trades":trades,"winning_trades":winning,"quality":quality,"live_execution_enabled":false,
        "limitations":["OHLCV-derived features and later-close fill proxy, not measured live execution","Historical universe and tick-size/surveillance limitations remain","No extra deposits: equity is carried between sessions"]}),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn history_rebase_uses_only_actions_effective_by_the_current_session() {
        use crate::research::{share_factors_between, ShareAction};
        let actions = vec![ShareAction {
            instrument_id: "T".into(),
            ex_date: "2025-01-02".into(),
            shares_per_old_share: 2.0,
            reset_history: false,
            exclude_session: false,
        }];
        assert!(share_factors_between(&actions, "2024-12-31", "2025-01-01").is_empty());
        assert_eq!(
            share_factors_between(&actions, "2025-01-01", "2025-01-02")["T"],
            2.0
        );
        assert!(share_factors_between(&actions, "2025-01-02", "2025-01-03").is_empty());
        assert_eq!(
            share_factors_between(&actions, "2024-12-31", "2025-01-03")["T"],
            2.0
        ); // Missing ex-date partition.
    }
    #[test]
    fn unfilled_forecast_expires_after_one_bar_instead_of_trading_a_stale_signal() {
        let policy = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let start = crate::clock::ist_ymd_hms_to_ns(2026, 1, 5, 9, 30, 0);
        let bars: Vec<_> = [100.0, 102.0, 100.0]
            .iter()
            .enumerate()
            .map(|(i, price)| BarEvent {
                ts_open_ns: start + i as i64 * 60_000_000_000 - 60_000_000_000,
                ts_close_ns: start + i as i64 * 60_000_000_000,
                instrument_id: "NSE:EQ:T".into(),
                interval_sec: 60,
                open: FixedPrice::from_inr(*price),
                high: FixedPrice::from_inr(*price),
                low: FixedPrice::from_inr(*price),
                close: FixedPrice::from_inr(*price),
                vwap: FixedPrice::from_inr(*price),
                volume: 1_000_000,
                oi: 0,
            })
            .collect();
        let day = crate::research::Day {
            date: "2026-01-05".into(),
            bars,
            atr: BTreeMap::new(),
        };
        let mut kernel = make_kernel(&day, &policy, 42, false, true);
        let forecast = Forecast {
            instrument_id: "NSE:EQ:T".into(),
            ts_ns: start,
            side: Side::Buy,
            score: 20.0,
            horizon: 30,
            atr: 0.01,
        };
        kernel.add_strategy(Box::new(Scheduled {
            forecasts: BTreeMap::from([((start, "NSE:EQ:T".into()), forecast)]),
            entry_sent: BTreeMap::new(),
            opened: BTreeMap::new(),
            exits: BTreeSet::new(),
            entries: 0,
            max_entries: 6,
        }));
        for b in &day.bars {
            kernel.feed_event(KernelEvent::Bar(b.clone()));
        }
        assert!(kernel.cache.fills.is_empty());
        assert!(kernel.cache.active_orders(Some("equity_mis")).is_empty());
        assert_eq!(kernel.cache.orders.len(), 1); // It attempted a real paper order.
        assert!(kernel.report(3).reconcile_clean);
    }
    #[test]
    fn features_ignore_future_bars() {
        let rows: Vec<_> = (0..90)
            .map(|i| BarEvent {
                ts_open_ns: i * 60_000_000_000,
                ts_close_ns: (i + 1) * 60_000_000_000,
                instrument_id: "NSE:EQ:T".into(),
                interval_sec: 60,
                open: FixedPrice::from_inr(100.0),
                high: FixedPrice::from_inr(101.0),
                low: FixedPrice::from_inr(99.0),
                close: FixedPrice::from_inr(100.0),
                volume: 100,
                vwap: FixedPrice::from_inr(100.0),
                oi: 0,
            })
            .collect();
        let refs: Vec<_> = rows.iter().collect();
        let before = features(&refs, &refs, 29, 0.01, 0.01, &Prior::default(), 0.5);
        let mut changed = rows.clone();
        for b in &mut changed[30..] {
            b.close = FixedPrice::from_inr(1000.0);
            b.volume = 999999;
        }
        let after: Vec<_> = changed.iter().collect();
        assert_eq!(
            features(&after, &after, 29, 0.01, 0.01, &Prior::default(), 0.5),
            before
        );
    }
}
