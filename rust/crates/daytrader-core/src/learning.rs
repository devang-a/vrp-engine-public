//! Small rolling ridge predictor, trained strictly on prior complete sessions.
//! All inference here is deterministic numeric code, never an external AI call.
use crate::{
    cache::StateCache,
    clock::{ns_to_ist_hms, SimClock},
    events::{BarEvent, KernelEvent, OrderIntentCommand},
    instruments::Side,
    money::FixedPrice,
    orders::OrderType,
    research::{aggregate, closed_trades, load_days, make_kernel, Day, Metrics},
    risk::Policy,
    strategy::{Strategy, StrategyCommand},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
const N: usize = 18;
#[derive(Clone)]
struct Example {
    id: String,
    x: [f64; N],
    y: f64,
    atr: f64,
}
fn examples(day: &Day, horizon: i64, ids: &[String]) -> Vec<Example> {
    let snapshot: BTreeMap<_, _> = day
        .bars
        .iter()
        .filter(|b| ns_to_ist_hms(b.ts_close_ns) == "09:45:00")
        .map(|b| (b.instrument_id.clone(), b))
        .collect();
    let mut opens = BTreeMap::new();
    let mut ranges = BTreeMap::<String, (f64, f64)>::new();
    for b in &day.bars {
        if ns_to_ist_hms(b.ts_close_ns).as_str() > "09:45:00" {
            break;
        }
        opens
            .entry(b.instrument_id.clone())
            .or_insert(b.open.to_inr());
        let r = ranges
            .entry(b.instrument_id.clone())
            .or_insert((0.0, f64::INFINITY));
        r.0 = r.0.max(b.high.to_inr());
        r.1 = r.1.min(b.low.to_inr());
    }
    let Some(index) = snapshot.get("NSE:IDX:NIFTY50") else {
        return vec![];
    };
    let index_return = index.close.to_inr() / opens["NSE:IDX:NIFTY50"] - 1.0;
    let index_atr = day
        .atr
        .get("NSE:IDX:NIFTY50")
        .copied()
        .unwrap_or(0.01)
        .max(0.003);
    let mut out = Vec::new();
    for (j, id) in ids.iter().enumerate() {
        let (Some(b), Some(atr)) = (snapshot.get(id), day.atr.get(id)) else {
            continue;
        };
        let atr = atr.max(0.003);
        let price = b.close.to_inr();
        let future = day.bars.iter().find(|row| {
            row.instrument_id == *id && row.ts_close_ns == b.ts_close_ns + horizon * 60_000_000_000
        });
        let Some(future) = future else {
            continue;
        };
        let ret = (price / opens[id] - 1.0) / atr;
        let vwap = (price / b.vwap.to_inr() - 1.0) / atr;
        let idx = index_return / index_atr;
        let mut x = [0.0; N];
        x[0] = 1.0;
        x[1] = ret;
        x[2] = vwap;
        x[3] = idx;
        x[4] = ret - idx;
        x[5] = (ranges[id].0 - ranges[id].1) / price / atr;
        x[6] = ret * idx;
        x[7] = vwap * idx;
        if j < 10 {
            x[8 + j] = 1.0;
        }
        for v in &mut x {
            *v = v.clamp(-5.0, 5.0);
        }
        out.push(Example {
            id: id.clone(),
            x,
            y: ((future.close.to_inr() / price - 1.0) / atr).clamp(-4.0, 4.0),
            atr,
        });
    }
    out
}
fn fit(rows: &[&Example], lambda: f64) -> [f64; N] {
    let mut a = [[0.0; N + 1]; N];
    for e in rows {
        for i in 0..N {
            a[i][N] += e.x[i] * e.y;
            for j in 0..N {
                a[i][j] += e.x[i] * e.x[j];
            }
        }
    }
    for i in 0..N {
        a[i][i] += if i == 0 { 1e-6 } else { lambda };
    }
    for i in 0..N {
        let best = (i..N)
            .max_by(|&r, &s| a[r][i].abs().total_cmp(&a[s][i].abs()))
            .unwrap();
        a.swap(i, best);
        if a[i][i].abs() < 1e-12 {
            continue;
        }
        let pivot = a[i][i];
        for j in i..=N {
            a[i][j] /= pivot;
        }
        for r in 0..N {
            if r != i {
                let k = a[r][i];
                for j in i..=N {
                    a[r][j] -= k * a[i][j];
                }
            }
        }
    }
    std::array::from_fn(|i| a[i][N])
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelConfig {
    pub lambda: f64,
    pub minimum_edge_bps: f64,
    pub horizon_minutes: i64,
}
impl ModelConfig {
    fn id(&self) -> String {
        format!(
            "ridge_lambda{}_edge{}_horizon{}",
            self.lambda, self.minimum_edge_bps, self.horizon_minutes
        )
    }
}
struct ModelStrategy {
    signals: BTreeMap<String, (f64, f64)>,
    entered: BTreeSet<String>,
    exiting: BTreeSet<String>,
    horizon: i64,
}
impl Strategy for ModelStrategy {
    fn id(&self) -> &str {
        "rolling_ridge"
    }
    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        let Some((forecast, atr)) = self.signals.get(&b.instrument_id).copied() else {
            return vec![];
        };
        let hms = ns_to_ist_hms(b.ts_close_ns);
        let pos = cache.position("equity_mis", &b.instrument_id);
        let mut intent = None;
        if pos.net_qty != 0 && !self.exiting.contains(&b.instrument_id) {
            let gain = (b.close.to_inr() / pos.avg_entry_price.to_inr() - 1.0)
                * if pos.net_qty > 0 { 1.0 } else { -1.0 };
            let minute = (b.ts_close_ns / 60_000_000_000 + 330).rem_euclid(1440);
            if gain < -atr.clamp(0.005, 0.03) || minute >= 585 + self.horizon {
                self.exiting.insert(b.instrument_id.clone());
                intent = Some((
                    if pos.net_qty > 0 {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    pos.net_qty.abs(),
                    true,
                ));
            }
        } else if hms == "09:45:00" && !self.entered.contains(&b.instrument_id) {
            self.entered.insert(b.instrument_id.clone());
            let equity = cache.book_equity("equity_mis");
            let qty = ((equity * 0.005 / (b.close.to_inr() * atr.clamp(0.005, 0.03))) as i64)
                .min((equity / b.close.to_inr()) as i64);
            if qty > 0 {
                intent = Some((
                    if forecast > 0.0 {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    qty,
                    false,
                ));
            }
        }
        intent
            .map(|(side, qty, reduce_only)| {
                vec![StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: "rolling_ridge".into(),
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
                    tag: "OFFLINE_NUMERIC_MODEL".into(),
                })]
            })
            .unwrap_or_default()
    }
}
fn evaluate(
    day: &Day,
    signals: BTreeMap<String, (f64, f64)>,
    c: &ModelConfig,
    policy: &Policy,
    seed: u64,
    stress: bool,
) -> Metrics {
    let mut kernel = make_kernel(day, policy, seed, stress, false);
    kernel.add_strategy(Box::new(ModelStrategy {
        signals,
        entered: BTreeSet::new(),
        exiting: BTreeSet::new(),
        horizon: c.horizon_minutes,
    }));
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
fn signals(history: &[Vec<Example>], i: usize, c: &ModelConfig) -> BTreeMap<String, (f64, f64)> {
    let rows: Vec<_> = history[i.saturating_sub(120)..i].iter().flatten().collect();
    if rows.len() < 300 {
        return BTreeMap::new();
    }
    let beta = fit(&rows, c.lambda);
    let mut forecasts: Vec<_> = history[i]
        .iter()
        .map(|e| {
            (
                e,
                beta.iter().zip(e.x).map(|(b, x)| b * x).sum::<f64>() * e.atr,
            )
        })
        .filter(|(_, p)| p.abs() * 10000.0 >= c.minimum_edge_bps)
        .collect();
    forecasts.sort_by(|a, b| {
        b.1.abs()
            .total_cmp(&a.1.abs())
            .then_with(|| a.0.id.cmp(&b.0.id))
    });
    forecasts
        .into_iter()
        .take(3)
        .map(|(e, p)| (e.id.clone(), (p, e.atr)))
        .collect()
}
pub fn tune_models(root: &Path, policy: &Policy) -> Result<Value, String> {
    let (days, quality) = load_days(root, Some("2026-08-24"))?;
    let days = &days[14.min(days.len())..];
    if days.is_empty() {
        return Err("insufficient complete sessions after warmup".into());
    }
    let ids: Vec<_> = days[0]
        .bars
        .iter()
        .map(|b| b.instrument_id.clone())
        .filter(|id| id.starts_with("NSE:EQ:"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let split = days.partition_point(|d| d.date.as_str() < "2026-01-01");
    if split == 0 || split >= days.len() {
        return Err(format!(
            "insufficient train/validation sessions around 2026-01-01 split (split={split}, total={})",
            days.len()
        ));
    }
    let mut histories = BTreeMap::new();
    for horizon in [90, 180] {
        histories.insert(
            horizon,
            days.iter()
                .map(|d| examples(d, horizon, &ids))
                .collect::<Vec<_>>(),
        );
    }
    let mut grid = Vec::new();
    for horizon in [90, 180] {
        for lambda in [1.0, 10.0, 100.0] {
            for edge in [10.0, 20.0, 40.0] {
                grid.push(ModelConfig {
                    lambda,
                    minimum_edge_bps: edge,
                    horizon_minutes: horizon,
                });
            }
        }
    }
    let mut leaderboard = Vec::new();
    let mut chosen = None;
    let mut best = f64::NEG_INFINITY;
    for (j, c) in grid.iter().enumerate() {
        let history = &histories[&c.horizon_minutes];
        let rows: Vec<_> = days[..split]
            .iter()
            .enumerate()
            .map(|(i, d)| evaluate(d, signals(history, i, c), c, policy, 42 + i as u64, false))
            .collect();
        let metrics = aggregate(&rows);
        if metrics.clean
            && metrics.flat
            && metrics.closed_trades >= 50
            && metrics.traded_days >= 50
            && metrics.net_pnl > best
        {
            best = metrics.net_pnl;
            chosen = Some(j);
        }
        leaderboard.push(json!({"candidate":c,"id":c.id(),"training":metrics}));
    }
    let Some(chosen) = chosen else {
        return Err("no clean flat model candidate".into());
    };
    let c = &grid[chosen];
    let history = &histories[&c.horizon_minutes];
    let mut rows = Vec::new();
    let mut stressed = Vec::new();
    let mut curve = Vec::new();
    for i in split..days.len() {
        let forecast = signals(history, i, c);
        let m = evaluate(&days[i], forecast.clone(), c, policy, 42 + i as u64, false);
        stressed.push(evaluate(&days[i], forecast, c, policy, 42 + i as u64, true));
        curve.push(json!({"date":days[i].date,"metrics":m}));
        rows.push(m);
    }
    let valid = aggregate(&rows);
    let stress = aggregate(&stressed);
    Ok(
        json!({"kind":"rolling_numeric_model_reused_development_not_unseen","grid_size":grid.len(),"all_trials":leaderboard,
        "chosen_before_validation":c,"id":c.id(),"training_net":best,"training_end":days[split-1].date,"training_sessions":split,
        "validation_start":days[split].date,"validation_end":days.last().unwrap().date,"validation_sessions":rows.len(),
        "validation":valid,"stressed_validation":stress,"daily_validation":curve,"quality":quality,"consumed_holdout_accessed":false,"live_ready":false,
        "paper_candidate_gate":best>0.0&&valid.net_pnl>0.0&&stress.net_pnl>0.0&&valid.flat&&valid.clean,
        "method":"18-parameter ridge. Features observed by 09:45; target +90/+180 min ATR-scaled return. Fit previous <=120 complete sessions only. >=300 prior stock-session examples. Top 3 absolute forecasts above fixed edge threshold. Refit using prior days, never current/future labels.",
        "capital":"daily reset INR25000, no compounding. All variants and earlier failed research count as trials."}),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_and_future_labels_do_not_change_current_prediction() {
        let e = Example {
            id: "A".into(),
            x: std::array::from_fn(|i| if i == 0 { 1.0 } else { 0.0 }),
            y: 0.2,
            atr: 0.01,
        };
        let mut history = vec![vec![e.clone(); 10]; 40];
        let config = ModelConfig {
            lambda: 10.0,
            minimum_edge_bps: 0.0,
            horizon_minutes: 90,
        };
        let before = signals(&history, 35, &config)["A"].0;
        for day in &mut history[35..] {
            for e in day {
                e.y = -999.0;
            }
        }
        assert_eq!(signals(&history, 35, &config)["A"].0, before);
        assert!((before - 0.002).abs() < 1e-6);
    }
}
