//! Strategy trait & reference strategies for NSE Equity MIS and Index F&O.

use crate::cache::StateCache;
use crate::clock::{ns_to_ist_hms, SimClock};
use crate::events::{
    BarEvent, BasketIntentCommand, FillEvent, OptionChainSnapshotEvent, OrderIntentCommand,
    TickEvent,
};
use crate::instruments::Side;
use crate::money::FixedPrice;
use crate::orders::OrderType;
use std::collections::{BTreeMap, HashMap, HashSet};

pub use crate::vrp::{NiftyVrpConfig, NiftyVrpIronCondorStrategy};

#[derive(Debug, Clone)]
pub enum StrategyCommand {
    Order(OrderIntentCommand),
    Basket(BasketIntentCommand),
    Cancel {
        client_order_id: String,
        reason: String,
    },
}

pub trait Strategy {
    fn id(&self) -> &str;
    fn on_tick(
        &mut self,
        _tick: &TickEvent,
        _clock: &SimClock,
        _cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        vec![]
    }
    fn on_bar(
        &mut self,
        _bar: &BarEvent,
        _clock: &SimClock,
        _cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        vec![]
    }
    fn on_option_chain(
        &mut self,
        _snap: &OptionChainSnapshotEvent,
        _clock: &SimClock,
        _cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        vec![]
    }
    fn on_timer(&mut self, _clock: &SimClock, _cache: &StateCache) -> Vec<StrategyCommand> {
        vec![]
    }
    fn on_fill(&mut self, _fill: &FillEvent, _cache: &StateCache) {}
    fn last_skip_reason(&self) -> Option<&str> {
        None
    }
    fn last_exit_reason(&self) -> Option<&str> {
        None
    }
    fn skip_reason_counts(&self) -> Option<&BTreeMap<String, u64>> {
        None
    }
    /// Whether this strategy is permitted to carry fully hedged defined-risk NRML IndexOption
    /// positions overnight across non-expiry sessions (`today < expiry`). Default: strictly `false`.
    fn allows_nrml_overnight_carry(&self) -> bool {
        false
    }
}

#[derive(Debug, Default)]
struct OrbSymbolState {
    or_high: FixedPrice,
    or_low: FixedPrice,
    or_bars: usize,
    traded_today: bool,
    entry_price: FixedPrice,
    exit_submitted: bool,
}

pub struct EquityOrbVwapStrategy {
    id: String,
    universe: HashSet<String>,
    stop_loss_pct: f64,
    take_profit_pct: f64,
    risk_inr_per_trade: f64,
    state: HashMap<String, OrbSymbolState>,
}

impl EquityOrbVwapStrategy {
    pub fn new(instrument_ids: Vec<String>) -> Self {
        let mut state = HashMap::new();
        let mut universe = HashSet::new();
        for iid in instrument_ids {
            state.insert(iid.clone(), OrbSymbolState::default());
            universe.insert(iid);
        }
        Self {
            id: "equity_orb_vwap_v1".into(),
            universe,
            stop_loss_pct: 0.006,
            take_profit_pct: 0.012,
            risk_inr_per_trade: 250.0,
            state,
        }
    }
}

impl Strategy for EquityOrbVwapStrategy {
    fn id(&self) -> &str {
        &self.id
    }

    fn on_bar(
        &mut self,
        bar: &BarEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if !self.universe.contains(&bar.instrument_id) {
            return vec![];
        }
        let st = self.state.get_mut(&bar.instrument_id).unwrap();
        let hms = ns_to_ist_hms(bar.ts_close_ns);

        if hms.as_str() >= "09:15:00" && hms.as_str() <= "09:20:00" {
            if !st.or_high.is_positive() || bar.high > st.or_high {
                st.or_high = bar.high;
            }
            if !st.or_low.is_positive() || bar.low < st.or_low {
                st.or_low = bar.low;
            }
            st.or_bars += 1;
            return vec![];
        }

        let pos = cache.position("equity_mis", &bar.instrument_id);
        if pos.net_qty != 0 && !st.exit_submitted {
            let entry = if st.entry_price.is_positive() {
                st.entry_price.to_inr()
            } else {
                pos.avg_entry_price.to_inr()
            };
            let close = bar.close.to_inr();
            let hit = if pos.net_qty > 0 {
                if close <= entry * (1.0 - self.stop_loss_pct) {
                    Some((Side::Sell, "STOP_LOSS"))
                } else if close >= entry * (1.0 + self.take_profit_pct) {
                    Some((Side::Sell, "TAKE_PROFIT"))
                } else {
                    None
                }
            } else if close >= entry * (1.0 + self.stop_loss_pct) {
                Some((Side::Buy, "STOP_LOSS"))
            } else if close <= entry * (1.0 - self.take_profit_pct) {
                Some((Side::Buy, "TAKE_PROFIT"))
            } else {
                None
            };
            if let Some((side, tag)) = hit {
                st.exit_submitted = true;
                return vec![StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.id.clone(),
                    instrument_id: bar.instrument_id.clone(),
                    side,
                    qty: pos.net_qty.abs(),
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: tag.into(),
                })];
            }
            return vec![];
        }

        if st.traded_today
            || st.or_bars == 0
            || hms.as_str() < "09:21:00"
            || hms.as_str() > "14:30:00"
        {
            return vec![];
        }

        let close_inr = bar.close.to_inr();
        let stop_dist = (close_inr * self.stop_loss_pct).max(0.5);
        let mut qty = ((self.risk_inr_per_trade / stop_dist) as i64).max(1);
        let max_notional = cache.book_equity("equity_mis") * 0.98;
        qty = qty.min(((max_notional / close_inr.max(1.0)) as i64).max(1));

        let side_tag = if bar.close > st.or_high && bar.close > bar.vwap {
            Some((Side::Buy, "ORB_LONG_VWAP"))
        } else if bar.close < st.or_low && bar.close < bar.vwap {
            Some((Side::Sell, "ORB_SHORT_VWAP"))
        } else {
            None
        };

        if let Some((side, tag)) = side_tag {
            st.traded_today = true;
            let sl = match side {
                Side::Buy => FixedPrice::from_inr(close_inr * (1.0 - self.stop_loss_pct)),
                Side::Sell => FixedPrice::from_inr(close_inr * (1.0 + self.stop_loss_pct)),
            };
            return vec![StrategyCommand::Order(OrderIntentCommand {
                ts_ns: clock.now_ns(),
                strategy_id: self.id.clone(),
                instrument_id: bar.instrument_id.clone(),
                side,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(sl),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: tag.into(),
            })];
        }
        vec![]
    }

    fn on_fill(&mut self, fill: &FillEvent, cache: &StateCache) {
        if fill.strategy_id != self.id {
            return;
        }
        if let Some(st) = self.state.get_mut(&fill.instrument_id) {
            if !st.entry_price.is_positive() {
                st.entry_price = fill.price;
            } else if cache.position("equity_mis", &fill.instrument_id).net_qty == 0 {
                st.exit_submitted = false;
            }
        }
    }
}

pub struct IndexFnoVerticalSpreadStrategy {
    id: String,
    underlying: String,
    wing_width_inr: f64,
    lots: i64,
    entry_hms: String,
    exit_hms: String,
    entered: bool,
    exited: bool,
    open_spot: Option<FixedPrice>,
    short_leg_id: Option<String>,
    long_leg_id: Option<String>,
}

impl IndexFnoVerticalSpreadStrategy {
    pub fn new(underlying: &str, wing_width_inr: f64, lots: i64) -> Self {
        Self {
            id: "index_fno_vertical_spread_v1".into(),
            underlying: underlying.to_uppercase(),
            wing_width_inr,
            lots,
            entry_hms: "09:30:00".into(),
            exit_hms: "14:55:00".into(),
            entered: false,
            exited: false,
            open_spot: None,
            short_leg_id: None,
            long_leg_id: None,
        }
    }
}

impl Strategy for IndexFnoVerticalSpreadStrategy {
    fn id(&self) -> &str {
        &self.id
    }

    fn on_option_chain(
        &mut self,
        snap: &OptionChainSnapshotEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if snap.underlying.to_uppercase() != self.underlying || snap.strikes.is_empty() {
            return vec![];
        }
        let hms = ns_to_ist_hms(snap.ts_event_ns);
        if self.open_spot.is_none() && snap.spot_price.is_positive() {
            self.open_spot = Some(snap.spot_price);
        }

        if self.entered && !self.exited && hms >= self.exit_hms {
            self.exited = true;
            let mut legs = Vec::new();
            if let Some(ref sid) = self.short_leg_id {
                let ps = cache.position("index_fno", sid);
                if ps.net_qty < 0 {
                    legs.push(OrderIntentCommand {
                        ts_ns: clock.now_ns(),
                        strategy_id: self.id.clone(),
                        instrument_id: sid.clone(),
                        side: Side::Buy,
                        qty: ps.net_qty.abs(),
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "SPREAD_EXIT_SHORT".into(),
                    });
                }
            }
            if let Some(ref lid) = self.long_leg_id {
                let pl = cache.position("index_fno", lid);
                if pl.net_qty > 0 {
                    legs.push(OrderIntentCommand {
                        ts_ns: clock.now_ns(),
                        strategy_id: self.id.clone(),
                        instrument_id: lid.clone(),
                        side: Side::Sell,
                        qty: pl.net_qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "SPREAD_EXIT_LONG".into(),
                    });
                }
            }
            if legs.is_empty() {
                return vec![];
            }
            return vec![StrategyCommand::Basket(BasketIntentCommand {
                ts_ns: clock.now_ns(),
                strategy_id: self.id.clone(),
                basket_id: format!("SPREAD-EXIT-{}", snap.expiry),
                legs,
                tag: "SPREAD_EXIT_TWO_PHASE".into(),
            })];
        }

        if self.entered || hms < self.entry_hms || hms >= self.exit_hms {
            return vec![];
        }

        let atm = snap
            .strikes
            .iter()
            .min_by_key(|r| (r.strike.0 - snap.spot_price.0).abs())
            .unwrap();
        let bullish = self.open_spot.map(|o| snap.spot_price >= o).unwrap_or(true);
        let wing_scaled = FixedPrice::from_inr(self.wing_width_inr).0;

        let (short_id, long_id) = if bullish {
            let target = atm.strike.0 - wing_scaled;
            let wing = snap
                .strikes
                .iter()
                .min_by_key(|r| (r.strike.0 - target).abs())
                .unwrap();
            (atm.put_id.clone(), wing.put_id.clone())
        } else {
            let target = atm.strike.0 + wing_scaled;
            let wing = snap
                .strikes
                .iter()
                .min_by_key(|r| (r.strike.0 - target).abs())
                .unwrap();
            (atm.call_id.clone(), wing.call_id.clone())
        };

        let (Some(sid), Some(lid)) = (short_id, long_id) else {
            return vec![];
        };
        if sid == lid {
            return vec![];
        }
        let Some(short_inst) = cache.instruments.get(&sid) else {
            return vec![];
        };
        let qty = short_inst.lot_size * self.lots;
        let now = clock.now_ns();
        self.entered = true;
        self.short_leg_id = Some(sid.clone());
        self.long_leg_id = Some(lid.clone());

        let buy_leg = OrderIntentCommand {
            ts_ns: now,
            strategy_id: self.id.clone(),
            instrument_id: lid,
            side: Side::Buy,
            qty,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "SPREAD_HEDGE_BUY".into(),
        };
        let sell_leg = OrderIntentCommand {
            ts_ns: now,
            strategy_id: self.id.clone(),
            instrument_id: sid,
            side: Side::Sell,
            qty,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
            reduce_only: false,
            has_protective_hedge: true,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "SPREAD_CORE_SELL".into(),
        };
        vec![StrategyCommand::Basket(BasketIntentCommand {
            ts_ns: now,
            strategy_id: self.id.clone(),
            basket_id: format!("SPREAD-{}-{}", snap.expiry, atm.strike.to_inr() as i64),
            legs: vec![buy_leg, sell_leg],
            tag: if bullish {
                "BULL_PUT_SPREAD"
            } else {
                "BEAR_CALL_SPREAD"
            }
            .into(),
        })]
    }
}
