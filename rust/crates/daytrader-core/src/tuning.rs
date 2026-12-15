//! Explicit strategy hypotheses for offline development. No model inference or broker orders.
use crate::{
    cache::StateCache,
    clock::{ns_to_ist_hms, SimClock},
    events::{BarEvent, FillEvent, OrderIntentCommand},
    instruments::Side,
    money::FixedPrice,
    orders::OrderType,
    strategy::{Strategy, StrategyCommand},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TuningConfig {
    pub family: String,
    pub threshold_atr: f64,
    pub stop_atr: f64,
    pub hold_minutes: i64,
}
impl TuningConfig {
    pub fn id(&self) -> String {
        format!(
            "{}_entry{}_stop{}_hold{}",
            self.family, self.threshold_atr, self.stop_atr, self.hold_minutes
        )
    }
}
pub fn grid() -> Vec<TuningConfig> {
    let mut out = Vec::new();
    for family in ["vwap_reversion", "failed_breakout", "morning_momentum"] {
        for threshold_atr in [0.1, 0.2, 0.4] {
            for stop_atr in [0.15, 0.3, 0.6] {
                for hold_minutes in [30, 90] {
                    out.push(TuningConfig {
                        family: family.into(),
                        threshold_atr,
                        stop_atr,
                        hold_minutes,
                    });
                }
            }
        }
    }
    out
}
#[derive(Default)]
struct Symbol {
    open: f64,
    high: f64,
    low: f64,
    count: usize,
    last: f64,
    breach: i8,
    attempted: bool,
    exiting: bool,
    entry_ns: i64,
}
pub struct TunedStrategy {
    config: TuningConfig,
    id: String,
    atr: BTreeMap<String, f64>,
    state: BTreeMap<String, Symbol>,
    index_open: f64,
    index_last: f64,
    index_ts: i64,
}
impl TunedStrategy {
    pub fn new(config: TuningConfig, atr: BTreeMap<String, f64>) -> Self {
        Self {
            id: config.id(),
            config,
            atr,
            state: BTreeMap::new(),
            index_open: 0.0,
            index_last: 0.0,
            index_ts: 0,
        }
    }
}
impl Strategy for TunedStrategy {
    fn id(&self) -> &str {
        &self.id
    }
    fn on_bar(
        &mut self,
        b: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        let close = b.close.to_inr();
        if b.instrument_id == "NSE:IDX:NIFTY50" {
            if self.index_open == 0.0 {
                self.index_open = b.open.to_inr();
            }
            self.index_last = close;
            self.index_ts = b.ts_close_ns;
            return vec![];
        }
        let Some(atr) = self.atr.get(&b.instrument_id).copied() else {
            return vec![];
        };
        if !b.instrument_id.starts_with("NSE:EQ:") {
            return vec![];
        }
        let st = self.state.entry(b.instrument_id.clone()).or_default();
        let previous = st.last;
        st.last = close;
        let hms = ns_to_ist_hms(b.ts_close_ns);
        if hms.as_str() <= "09:30:00" {
            if st.open == 0.0 {
                st.open = b.open.to_inr();
            }
            st.high = st.high.max(b.high.to_inr());
            st.low = if st.low == 0.0 {
                b.low.to_inr()
            } else {
                st.low.min(b.low.to_inr())
            };
            st.count += 1;
            return vec![];
        }
        let pos = cache.position("equity_mis", &b.instrument_id);
        let stop = (atr * self.config.stop_atr).clamp(0.003, 0.025);
        let mut command = None;
        if pos.net_qty != 0 && !st.exiting {
            let direction = if pos.net_qty > 0 { 1.0 } else { -1.0 };
            let gain = (close / pos.avg_entry_price.to_inr() - 1.0) * direction;
            let elapsed = (b.ts_close_ns - st.entry_ns) / 60_000_000_000;
            let target = if self.config.family == "failed_breakout" {
                (st.high + st.low) / 2.0
            } else {
                b.vwap.to_inr()
            };
            let revert_target =
                self.config.family != "morning_momentum" && (close - target) * direction >= 0.0;
            if gain <= -stop
                || gain >= 2.0 * stop
                || revert_target
                || elapsed >= self.config.hold_minutes
            {
                st.exiting = true;
                command = Some((
                    if pos.net_qty > 0 {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    pos.net_qty.abs(),
                    true,
                ));
            }
        } else if pos.net_qty == 0 && !st.attempted && st.count == 15 && hms.as_str() <= "14:00:00"
        {
            let threshold = self.config.threshold_atr * atr;
            let index_return = if self.index_open > 0.0 {
                self.index_last / self.index_open - 1.0
            } else {
                0.0
            };
            let current_index = self.index_ts == b.ts_close_ns && self.index_open > 0.0;
            let side = match self.config.family.as_str() {
                "vwap_reversion" if hms.as_str() >= "09:45:00" && current_index => {
                    let index_atr = self.atr.get("NSE:IDX:NIFTY50").copied().unwrap_or(0.0);
                    let deviation = close / b.vwap.to_inr() - 1.0;
                    if index_return.abs() > index_atr * 0.5 {
                        None
                    } else if deviation < -threshold && close > previous {
                        Some(Side::Buy)
                    } else if deviation > threshold && close < previous {
                        Some(Side::Sell)
                    } else {
                        None
                    }
                }
                "failed_breakout" => {
                    if close > st.high * (1.0 + threshold) {
                        st.breach = 1;
                    }
                    if close < st.low * (1.0 - threshold) {
                        st.breach = -1;
                    }
                    if st.breach == 1 && close < st.high && close > (st.high + st.low) / 2.0 {
                        Some(Side::Sell)
                    } else if st.breach == -1 && close > st.low && close < (st.high + st.low) / 2.0
                    {
                        Some(Side::Buy)
                    } else {
                        None
                    }
                }
                "morning_momentum" if hms.as_str() <= "10:00:00" && current_index => {
                    let movement = close / st.open - 1.0;
                    if movement > threshold && close > b.vwap.to_inr() && index_return > 0.0 {
                        Some(Side::Buy)
                    } else if movement < -threshold && close < b.vwap.to_inr() && index_return < 0.0
                    {
                        Some(Side::Sell)
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(side) = side {
                let equity = cache.book_equity("equity_mis");
                let qty = ((equity * 0.005 / (close * stop).max(0.5)) as i64)
                    .min((equity * 1.5 / close) as i64);
                if qty > 0 {
                    st.attempted = true;
                    command = Some((side, qty, false));
                }
            }
        }
        command
            .map(|(side, qty, reduce_only)| {
                vec![StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.id.clone(),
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
                    tag: self.config.family.clone(),
                })]
            })
            .unwrap_or_default()
    }
    fn on_fill(&mut self, f: &FillEvent, cache: &StateCache) {
        if let Some(s) = self.state.get_mut(&f.instrument_id) {
            if cache.position("equity_mis", &f.instrument_id).net_qty == 0 {
                s.exiting = false;
            } else if s.entry_ns == 0 {
                s.entry_ns = f.ts_ns;
            }
        }
    }
}
