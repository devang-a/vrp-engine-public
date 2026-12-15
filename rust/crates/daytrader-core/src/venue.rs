//! Deterministic HRT/Nautilus-style PaperMatchingEngine with spread crossing,
//! latency jitter, volume participation limits, impact slippage, and multi-broker 2026 fees.

use crate::clock::NS_PER_MS;
use crate::costs::{compute_incremental_leg_charges_with_profile, FeeProfile};
use crate::events::{BarEvent, TickEvent};
use crate::instruments::{Instrument, InstrumentRegistry, Segment, Side};
use crate::money::{FixedPrice, RoundDir};
use crate::orders::{Order, OrderType};
use crate::risk::SimulationPolicy;
use std::collections::BTreeMap;

/// Deterministic SplitMix64 PRNG (zero external `rand` crate; bit-exact across platforms).
#[derive(Debug, Clone)]
pub struct DeterministicRng(u64);

impl DeterministicRng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E3779B97F4A7C15))
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    pub fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }

    pub fn range_i64(&mut self, lo: i64, hi: i64) -> i64 {
        if hi <= lo {
            return lo;
        }
        let span = (hi - lo + 1) as u64;
        lo + (self.next_u64() % span) as i64
    }

    /// Deterministic Box-Muller standard normal sample.
    pub fn next_normal(&mut self) -> f64 {
        let u1 = self.next_f64().max(1e-12);
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

#[derive(Debug, Clone)]
struct RestingOrder {
    order: Order,
    broker_order_id: String,
    eligible_ts_ns: i64,
    remaining_qty: i64,
    cumulative_turnover: f64,
    cumulative_brokerage: f64,
    triggered: bool,
}

#[derive(Debug, Clone)]
pub struct SimulatedFill {
    pub fill_id: String,
    pub ts_ns: i64,
    pub client_order_id: String,
    pub broker_order_id: String,
    pub qty: i64,
    pub price: FixedPrice,
    pub fees: f64,
    pub slippage: f64,
    pub reference_price: FixedPrice,
}

pub struct PaperMatchingEngine {
    cfg: SimulationPolicy,
    fee_profile: FeeProfile,
    rng: DeterministicRng,
    broker_seq: u64,
    fill_seq: u64,
    resting: BTreeMap<String, RestingOrder>,
    broker_positions: BTreeMap<String, i64>,
}

impl PaperMatchingEngine {
    pub fn new(cfg: SimulationPolicy, seed: u64) -> Self {
        Self::with_fee_profile(cfg, seed, FeeProfile::Zerodha20)
    }

    pub fn with_fee_profile(
        cfg: SimulationPolicy,
        seed: u64,
        fee_profile: FeeProfile,
    ) -> Self {
        Self {
            cfg,
            fee_profile,
            rng: DeterministicRng::new(seed),
            broker_seq: 0,
            fill_seq: 0,
            resting: BTreeMap::new(),
            broker_positions: BTreeMap::new(),
        }
    }

    pub fn fee_profile(&self) -> FeeProfile {
        self.fee_profile
    }

    pub fn broker_positions(&self) -> BTreeMap<String, i64> {
        self.broker_positions
            .iter()
            .filter(|(_, &q)| q != 0)
            .map(|(k, &v)| (k.clone(), v))
            .collect()
    }

    fn sample_latency_ns(&mut self) -> i64 {
        let jitter_bound = self.cfg.latency_jitter_ms.clamp(0, 60_000);
        let jitter = self.rng.range_i64(-jitter_bound, jitter_bound);
        self.cfg
            .base_latency_ms
            .saturating_add(jitter)
            .max(0)
            .saturating_mul(NS_PER_MS)
    }

    pub fn submit_order(&mut self, now_ns: i64, order: Order) -> String {
        self.broker_seq += 1;
        let broker_id = format!("PAPER-{:06}", self.broker_seq);
        let eligible = now_ns.saturating_add(self.sample_latency_ns());
        let rem = order.remaining_qty();
        let triggered = order.order_type != OrderType::SlLimit;
        self.resting.insert(
            order.client_order_id.clone(),
            RestingOrder {
                order,
                broker_order_id: broker_id.clone(),
                eligible_ts_ns: eligible,
                remaining_qty: rem,
                cumulative_turnover: 0.0,
                cumulative_brokerage: 0.0,
                triggered,
            },
        );
        broker_id
    }

    pub fn cancel_order(&mut self, client_order_id: &str) -> Option<String> {
        self.resting
            .remove(client_order_id)
            .map(|r| r.broker_order_id)
    }

    fn impact_bps(&self, qty: i64, bar_volume: i64) -> i64 {
        if bar_volume <= 0 {
            return 2;
        }
        let pct_vol = (qty as f64 / bar_volume as f64) * 100.0;
        (pct_vol * self.cfg.impact_bps_per_pct_bar_vol)
            .min(35.0)
            .round() as i64
    }

    fn apply_fill(
        &mut self,
        resting: &mut RestingOrder,
        inst: &Instrument,
        fill_qty: i64,
        raw_price: FixedPrice,
        ref_price: FixedPrice,
        ts_ns: i64,
    ) -> Option<SimulatedFill> {
        let fill_qty = if resting.order.reduce_only {
            let position = self
                .broker_positions
                .get(&inst.canonical_id)
                .copied()
                .unwrap_or(0);
            let reducible = match resting.order.side {
                Side::Buy if position < 0 => -position,
                Side::Sell if position > 0 => position,
                _ => 0,
            };
            fill_qty.min(reducible)
        } else {
            fill_qty
        };
        if fill_qty <= 0 {
            return None;
        }
        self.fill_seq += 1;
        let fill_id = format!("PFILL-{:06}", self.fill_seq);
        let exec_price = inst.round_to_tick(
            if raw_price.0 < inst.tick_size.0 {
                inst.tick_size
            } else {
                raw_price
            },
            RoundDir::Nearest,
        );
        let charges = compute_incremental_leg_charges_with_profile(
            inst,
            resting.order.side,
            fill_qty,
            exec_price,
            0.0,
            self.fee_profile,
            resting.cumulative_turnover,
            resting.cumulative_brokerage,
        );
        resting.cumulative_turnover += charges.turnover;
        resting.cumulative_brokerage += charges.brokerage;
        let slippage = match resting.order.side {
            Side::Buy => {
                *self
                    .broker_positions
                    .entry(inst.canonical_id.clone())
                    .or_insert(0) += fill_qty;
                ((exec_price.to_inr() - ref_price.to_inr()).max(0.0)) * (fill_qty as f64)
            }
            Side::Sell => {
                *self
                    .broker_positions
                    .entry(inst.canonical_id.clone())
                    .or_insert(0) -= fill_qty;
                ((ref_price.to_inr() - exec_price.to_inr()).max(0.0)) * (fill_qty as f64)
            }
        };
        resting.remaining_qty -= fill_qty;
        Some(SimulatedFill {
            fill_id,
            ts_ns,
            client_order_id: resting.order.client_order_id.clone(),
            broker_order_id: resting.broker_order_id.clone(),
            qty: fill_qty,
            price: exec_price,
            fees: charges.total(),
            slippage: (slippage * 10_000.0).round() / 10_000.0,
            reference_price: ref_price,
        })
    }

    pub fn on_tick(
        &mut self,
        tick: &TickEvent,
        registry: &InstrumentRegistry,
    ) -> Vec<SimulatedFill> {
        let Some(inst) = registry.get(&tick.instrument_id) else {
            return vec![];
        };
        if !tick.bid.is_positive() || !tick.ask.is_positive() || tick.bid >= tick.ask {
            return vec![];
        }
        let (bid, ask) = (tick.bid, tick.ask);
        let mut bid_remaining = tick.bid_qty.max(0);
        let mut ask_remaining = tick.ask_qty.max(0);

        let mut fills = Vec::new();
        let mut to_remove = Vec::new();
        let cids: Vec<String> = self.resting.keys().cloned().collect();

        for cid in cids {
            let Some(mut resting) = self.resting.remove(&cid) else {
                continue;
            };
            if resting.order.instrument_id != tick.instrument_id
                || tick.ts_event_ns < resting.eligible_ts_ns
            {
                self.resting.insert(cid, resting);
                continue;
            }
            if !resting.triggered {
                let Some(tp) = resting.order.trigger_price.filter(|p| p.is_positive()) else {
                    self.resting.insert(cid, resting);
                    continue;
                };
                let hit = match resting.order.side {
                    Side::Buy => tick.ltp >= tp,
                    Side::Sell => tick.ltp <= tp,
                };
                if hit {
                    resting.triggered = true;
                } else {
                    self.resting.insert(cid, resting);
                    continue;
                }
            }
            let limit = resting.order.limit_price;
            match resting.order.side {
                Side::Buy if ask <= limit => {
                    let lot_capped = (ask_remaining / inst.lot_size) * inst.lot_size;
                    let fq = resting.remaining_qty.min(lot_capped);
                    if fq > 0 {
                        let imp = self.impact_bps(fq, tick.volume.max(fq * 20));
                        let px = ask.scale_bps(imp).min(limit);
                        if let Some(fill) =
                            self.apply_fill(&mut resting, inst, fq, px, tick.ltp, tick.ts_event_ns)
                        {
                            ask_remaining -= fill.qty;
                            fills.push(fill);
                        }
                    }
                }
                Side::Sell if bid >= limit => {
                    let lot_capped = (bid_remaining / inst.lot_size) * inst.lot_size;
                    let fq = resting.remaining_qty.min(lot_capped);
                    if fq > 0 {
                        let imp = self.impact_bps(fq, tick.volume.max(fq * 20));
                        let px = bid.scale_bps(-imp).max(limit);
                        if let Some(fill) =
                            self.apply_fill(&mut resting, inst, fq, px, tick.ltp, tick.ts_event_ns)
                        {
                            bid_remaining -= fill.qty;
                            fills.push(fill);
                        }
                    }
                }
                _ => {}
            }
            if resting.remaining_qty <= 0 {
                to_remove.push(cid);
            } else {
                self.resting.insert(cid, resting);
            }
        }
        let _ = to_remove;
        fills
    }

    pub fn on_bar(&mut self, bar: &BarEvent, registry: &InstrumentRegistry) -> Vec<SimulatedFill> {
        let Some(inst) = registry.get(&bar.instrument_id) else {
            return vec![];
        };
        if bar.volume <= 0 {
            return vec![];
        }
        let half_bps = match inst.segment {
            Segment::EquityMis => self.cfg.default_equity_half_spread_bps.round() as i64,
            _ => self.cfg.default_option_half_spread_bps.round() as i64,
        };
        // Share ONE lot-rounded participation budget across all orders filling on this bar;
        // never fabricate a 1-lot fill when participation rounds down to zero.
        let raw_cap = (bar.volume as f64 * self.cfg.max_bar_volume_participation) as i64;
        let mut bar_cap_remaining = (raw_cap / inst.lot_size) * inst.lot_size;
        if bar_cap_remaining <= 0 {
            return vec![];
        }
        let mut fills = Vec::new();
        let cids: Vec<String> = self.resting.keys().cloned().collect();

        for cid in cids {
            let Some(mut resting) = self.resting.remove(&cid) else {
                continue;
            };
            if resting.order.instrument_id != bar.instrument_id
                || bar.ts_close_ns < resting.eligible_ts_ns
            {
                self.resting.insert(cid, resting);
                continue;
            }
            let eligible_by_open =
                !self.cfg.conservative_bar_fills && resting.eligible_ts_ns <= bar.ts_open_ns;
            if !resting.triggered {
                let Some(tp) = resting.order.trigger_price.filter(|p| p.is_positive()) else {
                    self.resting.insert(cid, resting);
                    continue;
                };
                let hit = if eligible_by_open {
                    match resting.order.side {
                        Side::Buy => bar.high >= tp,
                        Side::Sell => bar.low <= tp,
                    }
                } else {
                    match resting.order.side {
                        Side::Buy => bar.close >= tp,
                        Side::Sell => bar.close <= tp,
                    }
                };
                if hit {
                    resting.triggered = true;
                } else {
                    self.resting.insert(cid, resting);
                    continue;
                }
            }
            let fq = resting.remaining_qty.min(bar_cap_remaining);
            if !eligible_by_open {
                if fq > 0 {
                    let imp = self.impact_bps(fq, bar.volume);
                    let px = inst.round_to_tick(
                        bar.close.scale_bps(match resting.order.side {
                            Side::Buy => half_bps + imp,
                            Side::Sell => -(half_bps + imp),
                        }),
                        match resting.order.side {
                            Side::Buy => RoundDir::Up,
                            Side::Sell => RoundDir::Down,
                        },
                    );
                    let marketable = match resting.order.side {
                        Side::Buy => px <= resting.order.limit_price,
                        Side::Sell => px >= resting.order.limit_price,
                    };
                    if marketable {
                        if let Some(fill) =
                            self.apply_fill(&mut resting, inst, fq, px, bar.close, bar.ts_close_ns)
                        {
                            bar_cap_remaining = (bar_cap_remaining - fill.qty).max(0);
                            fills.push(fill);
                        }
                    }
                }
                if resting.remaining_qty > 0 {
                    self.resting.insert(cid, resting);
                }
                continue;
            }
            if fq > 0 {
                let imp = self.impact_bps(fq, bar.volume);
                let limit = resting.order.limit_price;
                match resting.order.side {
                    Side::Buy if bar.low <= limit => {
                        let px = bar.open.max(bar.low).scale_bps(half_bps + imp);
                        if px <= limit {
                            if let Some(fill) = self.apply_fill(
                                &mut resting,
                                inst,
                                fq,
                                px,
                                bar.open,
                                bar.ts_close_ns,
                            ) {
                                bar_cap_remaining = (bar_cap_remaining - fill.qty).max(0);
                                fills.push(fill);
                            }
                        }
                    }
                    Side::Sell if bar.high >= limit => {
                        let px = bar.open.min(bar.high).scale_bps(-(half_bps + imp));
                        if px >= limit {
                            if let Some(fill) = self.apply_fill(
                                &mut resting,
                                inst,
                                fq,
                                px,
                                bar.open,
                                bar.ts_close_ns,
                            ) {
                                bar_cap_remaining = (bar_cap_remaining - fill.qty).max(0);
                                fills.push(fill);
                            }
                        }
                    }
                    _ => {}
                }
            }
            if resting.remaining_qty > 0 {
                self.resting.insert(cid, resting);
            }
        }
        fills
    }
}
