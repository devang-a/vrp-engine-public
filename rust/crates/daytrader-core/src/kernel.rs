//! Single-threaded deterministic TradingKernel, WAL, and synthetic NSE replay generator.

use crate::cache::{BookSummary, StateCache};
use crate::clock::{ist_ymd_hms_to_ns, SimClock, NS_PER_SEC};
use crate::events::{
    BarEvent, KernelEvent, OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent, WalEntry,
};
use crate::greeks::black76_greeks;
use crate::instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight};
use crate::money::{FixedPrice, RoundDir};
use crate::oms::ExecutionEngine;
use crate::risk::{Policy, PositionReconciler, RiskAction, RiskEngine};
use crate::strategy::{Strategy, StrategyCommand};
use crate::venue::{DeterministicRng, PaperMatchingEngine};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub mode: String,
    pub events_processed: usize,
    pub wal_seq_count: u64,
    pub reconcile_clean: bool,
    pub books: BTreeMap<String, BookSummary>,
    pub orders_total: usize,
    pub fills_total: usize,
    #[serde(default)]
    pub last_skip_reason: Option<String>,
    #[serde(default)]
    pub last_exit_reason: Option<String>,
    #[serde(default)]
    pub skip_reason_counts: BTreeMap<String, u64>,
    #[serde(default)]
    pub risk_rejections: BTreeMap<String, u64>,
    #[serde(default)]
    pub last_risk_rejection: Option<String>,
}

pub struct TradingKernel {
    pub clock: SimClock,
    pub cache: StateCache,
    pub risk: RiskEngine,
    pub venue: PaperMatchingEngine,
    pub oms: ExecutionEngine,
    pub reconciler: PositionReconciler,
    pub wal: Vec<WalEntry>,
    record_wal: bool,
    seq_id: u64,
    strategies: Vec<Box<dyn Strategy>>,
    risk_rejections: BTreeMap<String, u64>,
    last_risk_rejection: Option<String>,
}

impl TradingKernel {
    pub fn new(
        policy: Policy,
        start_ns: i64,
        instruments: InstrumentRegistry,
        record_wal: bool,
        sim_seed: u64,
    ) -> Self {
        let caps: BTreeMap<String, f64> = policy
            .books
            .iter()
            .map(|(k, v)| (k.clone(), v.initial_capital_inr))
            .collect();
        let max_recon = policy.sebi_and_session.max_consecutive_reconcile_mismatches;
        let sim_cfg = policy.simulation.clone();
        let fee_profile = policy.planned_fee_profile;
        Self {
            clock: SimClock::new(start_ns),
            cache: StateCache::new(instruments, caps),
            risk: RiskEngine::new(policy),
            venue: PaperMatchingEngine::with_fee_profile(sim_cfg, sim_seed, fee_profile),
            oms: ExecutionEngine::new(),
            reconciler: PositionReconciler::new(max_recon),
            wal: Vec::new(),
            record_wal,
            seq_id: 0,
            strategies: Vec::new(),
            risk_rejections: BTreeMap::new(),
            last_risk_rejection: None,
        }
    }

    pub fn add_strategy(&mut self, strategy: Box<dyn Strategy>) {
        if strategy.allows_nrml_overnight_carry() {
            self.risk.allow_nrml_overnight_carry = true;
        }
        self.strategies.push(strategy);
    }

    #[inline]
    pub fn seq_id(&self) -> u64 {
        self.seq_id
    }

    fn log_event(&mut self, ev: KernelEvent) {
        self.seq_id += 1;
        if let KernelEvent::RiskDecision {
            approved: false,
            ref reason,
            ..
        } = ev
        {
            let head = reason
                .split(['(', ':'])
                .next()
                .unwrap_or(reason.as_str())
                .trim();
            let code = if head.is_empty() { "UNKNOWN" } else { head }.to_string();
            *self.risk_rejections.entry(code).or_insert(0) += 1;
            self.last_risk_rejection = Some(reason.clone());
        }
        if self.record_wal {
            self.wal.push(WalEntry {
                seq_id: self.seq_id,
                ts_init_ns: self.clock.now_ns(),
                event: ev,
            });
        }
    }

    fn drain_out_events(&mut self, out: Vec<KernelEvent>) {
        for ev in out {
            self.log_event(ev);
        }
    }

    fn execute_risk_actions(&mut self, actions: Vec<RiskAction>) {
        let mut out = Vec::new();
        let now = self.clock.now_ns();
        for act in actions {
            match act {
                RiskAction::KillSwitch { scope, reason } => {
                    self.log_event(KernelEvent::KillSwitchTriggered {
                        ts_ns: now,
                        scope,
                        reason,
                    });
                }
                RiskAction::FlattenAll { book, reason } => {
                    self.log_event(KernelEvent::FlattenAll {
                        ts_ns: now,
                        reason: reason.clone(),
                        book: book.clone(),
                    });
                    self.oms.flatten_all(
                        book.as_deref(),
                        &reason,
                        &self.clock,
                        &mut self.cache,
                        &mut self.risk,
                        &mut self.venue,
                        &mut out,
                    );
                }
            }
        }
        self.drain_out_events(out);
    }

    fn execute_strategy_commands(&mut self, cmds: Vec<StrategyCommand>) {
        let mut out = Vec::new();
        let all_orders = cmds.len() >= 2
            && cmds
                .iter()
                .all(|c| matches!(c, StrategyCommand::Order(_)));
        if all_orders {
            let intents: Vec<crate::events::OrderIntentCommand> = cmds
                .iter()
                .filter_map(|c| match c {
                    StrategyCommand::Order(i) => Some(i.clone()),
                    _ => None,
                })
                .collect();
            if ExecutionEngine::is_paired_opposite_right_option_batch(&intents, &self.cache) {
                for intent in &intents {
                    self.log_event(KernelEvent::OrderIntent(intent.clone()));
                }
                let _ = self.oms.on_paired_order_intents(
                    &intents,
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
                return;
            }
        }
        for cmd in cmds {
            match cmd {
                StrategyCommand::Cancel {
                    client_order_id,
                    reason,
                } => {
                    self.oms.cancel_order(
                        &client_order_id,
                        &reason,
                        &self.clock,
                        &mut self.cache,
                        &mut self.risk,
                        &mut self.venue,
                        &mut out,
                    );
                }
                StrategyCommand::Order(intent) => {
                    self.log_event(KernelEvent::OrderIntent(intent.clone()));
                    self.oms.on_order_intent(
                        &intent,
                        &self.clock,
                        &mut self.cache,
                        &mut self.risk,
                        &mut self.venue,
                        &mut out,
                    );
                }
                StrategyCommand::Basket(basket) => {
                    self.log_event(KernelEvent::BasketIntent(basket.clone()));
                    self.oms.on_basket_intent(
                        &basket,
                        &self.clock,
                        &mut self.cache,
                        &mut self.risk,
                        &mut self.venue,
                        &mut out,
                    );
                }
            }
        }
        self.drain_out_events(out);
    }

    /// Cancel any resting risk-increasing entry orders once `no_new_entries_ist` (15:10 IST) is reached.
    fn cancel_resting_entries_after_cutoff(&mut self) {
        if self.clock.hms_ist() < self.risk.policy.sebi_and_session.no_new_entries_ist {
            return;
        }
        let to_cancel: Vec<String> = self
            .cache
            .active_orders(None)
            .into_iter()
            .filter(|o| !o.reduce_only)
            .map(|o| o.client_order_id)
            .collect();
        if to_cancel.is_empty() {
            return;
        }
        let mut out = Vec::new();
        for cid in to_cancel {
            self.oms.cancel_order(
                &cid,
                "NO_NEW_ENTRIES_CUTOFF_CANCEL",
                &self.clock,
                &mut self.cache,
                &mut self.risk,
                &mut self.venue,
                &mut out,
            );
        }
        self.drain_out_events(out);
    }

    /// Enforce `15:10 IST` resting entry cancellation and `15:12 IST` hard flatten / drawdown checks.
    fn process_session_cutoffs(&mut self) {
        self.cancel_resting_entries_after_cutoff();
        let actions = self
            .risk
            .check_session_and_drawdown(&self.clock, &self.cache);
        self.execute_risk_actions(actions);
    }

    pub fn feed_event(&mut self, event: KernelEvent) {
        let ts = match &event {
            KernelEvent::Tick(t) => Some(t.ts_event_ns),
            KernelEvent::Bar(b) => Some(b.ts_close_ns),
            KernelEvent::OptionChain(c) => Some(c.ts_event_ns),
            KernelEvent::Timer { ts_ns } => Some(*ts_ns),
            _ => None,
        };
        if let Some(t) = ts {
            if t >= self.clock.now_ns() {
                let _ = self.clock.advance_to(t);
            }
        }
        self.log_event(event.clone());

        match event {
            KernelEvent::Timer { .. } => {
                self.process_session_cutoffs();
                let mut out = Vec::new();
                self.oms.retry_uncovered_exits(
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
                let mut cmds = Vec::new();
                for s in &mut self.strategies {
                    cmds.extend(s.on_timer(&self.clock, &self.cache));
                }
                self.execute_strategy_commands(cmds);
            }
            KernelEvent::Tick(tick) => {
                self.cache.on_tick(tick.clone());
                // Enforce 15:10 entry cancellation and 15:12 hard flatten BEFORE matching resting entries.
                self.process_session_cutoffs();

                let mut out = Vec::new();
                let fills = self.oms.on_tick(
                    &tick,
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
                for f in &fills {
                    for s in &mut self.strategies {
                        s.on_fill(f, &self.cache);
                    }
                }
                let actions = self
                    .risk
                    .check_session_and_drawdown(&self.clock, &self.cache);
                self.execute_risk_actions(actions);

                let mut cmds = Vec::new();
                for s in &mut self.strategies {
                    cmds.extend(s.on_tick(&tick, &self.clock, &self.cache));
                }
                self.execute_strategy_commands(cmds);
            }
            KernelEvent::Bar(bar) => {
                self.cache.on_bar(bar.clone());
                // Enforce 15:10 entry cancellation and 15:12 hard flatten BEFORE matching resting entries.
                self.process_session_cutoffs();

                let mut out = Vec::new();
                let fills = self.oms.on_bar(
                    &bar,
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
                for f in &fills {
                    for s in &mut self.strategies {
                        s.on_fill(f, &self.cache);
                    }
                }
                let actions = self
                    .risk
                    .check_session_and_drawdown(&self.clock, &self.cache);
                self.execute_risk_actions(actions);

                let mut cmds = Vec::new();
                for s in &mut self.strategies {
                    cmds.extend(s.on_bar(&bar, &self.clock, &self.cache));
                }
                self.execute_strategy_commands(cmds);
            }
            KernelEvent::OptionChain(snap) => {
                self.cache.on_option_chain(snap.clone());
                self.process_session_cutoffs();

                let mut cmds = Vec::new();
                for s in &mut self.strategies {
                    cmds.extend(s.on_option_chain(&snap, &self.clock, &self.cache));
                }
                self.execute_strategy_commands(cmds);
            }
            KernelEvent::OrderIntent(intent) => {
                let mut out = Vec::new();
                self.oms.on_order_intent(
                    &intent,
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
            }
            KernelEvent::BasketIntent(basket) => {
                let mut out = Vec::new();
                self.oms.on_basket_intent(
                    &basket,
                    &self.clock,
                    &mut self.cache,
                    &mut self.risk,
                    &mut self.venue,
                    &mut out,
                );
                self.drain_out_events(out);
            }
            _ => {}
        }
    }

    pub fn reconcile_now(&mut self) -> bool {
        let broker_pos = self.venue.broker_positions();
        match self.reconciler.reconcile(&self.cache, &broker_pos) {
            Ok(()) => true,
            Err((count, diffs)) => {
                self.log_event(KernelEvent::ReconcileMismatch {
                    ts_ns: self.clock.now_ns(),
                    consecutive_count: count,
                    diffs,
                });
                if count >= self.reconciler.max_consecutive_mismatches {
                    let acts = self.risk.trigger_kill_switch(
                        "GLOBAL",
                        format!("RECONCILIATION_MISMATCH_HALT({count})"),
                    );
                    self.execute_risk_actions(acts);
                }
                false
            }
        }
    }

    pub fn cancel_paper_order(&mut self, id: &str, reason: &str) {
        let mut out = Vec::new();
        self.oms.cancel_order(
            id,
            reason,
            &self.clock,
            &mut self.cache,
            &mut self.risk,
            &mut self.venue,
            &mut out,
        );
        self.drain_out_events(out);
    }

    pub fn halt_paper_session(&mut self, reason: &str) {
        let actions=self.risk.trigger_kill_switch("GLOBAL",reason.into());
        self.execute_risk_actions(actions);
    }

    pub fn report(&mut self, events_processed: usize) -> ReplayReport {
        let clean = self.reconcile_now();
        let mut last_skip_reason = None;
        let mut last_exit_reason = None;
        let mut skip_reason_counts: BTreeMap<String, u64> = BTreeMap::new();
        for s in &self.strategies {
            if let Some(r) = s.last_skip_reason() {
                last_skip_reason = Some(r.to_string());
            }
            if let Some(r) = s.last_exit_reason() {
                last_exit_reason = Some(r.to_string());
            }
            if let Some(counts) = s.skip_reason_counts() {
                for (k, &v) in counts {
                    *skip_reason_counts.entry(k.clone()).or_insert(0) += v;
                }
            }
        }
        ReplayReport {
            mode: self.risk.policy.mode.clone(),
            events_processed,
            wal_seq_count: self.seq_id,
            reconcile_clean: clean,
            books: self.cache.summary(),
            orders_total: self.cache.orders.len(),
            fills_total: self.cache.fills.len(),
            last_skip_reason,
            last_exit_reason,
            skip_reason_counts,
            risk_rejections: self.risk_rejections.clone(),
            last_risk_rejection: self.last_risk_rejection.clone(),
        }
    }
}

/// Deterministic 365-minute synthetic NSE Equity MIS + NIFTY Option Chain session.
pub fn build_synthetic_nse_session(seed: u64) -> (InstrumentRegistry, Vec<KernelEvent>) {
    let mut rng = DeterministicRng::new(seed);
    let mut reg = InstrumentRegistry::new();

    let icici = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
    let bharti = Instrument::equity_mis("BHARTIARTL", "INE397D01024", false);
    reg.register(icici.clone());
    reg.register(bharti.clone());

    let expiry = "2026-11-26";
    let strikes: Vec<f64> = (0..9).map(|i| 25400.0 + 50.0 * (i as f64)).collect();
    for &k in &strikes {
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

    let start_ns = ist_ymd_hms_to_ns(2026, 11, 23, 9, 15, 0);
    let eq_insts = [icici, bharti];
    let mut eq_prices = [1610.0f64, 2125.0f64];
    let eq_drifts = [0.00009f64, -0.00005f64];
    let mut eq_vwap_pv = [0.0f64, 0.0f64];
    let mut eq_vwap_v = [0i64, 0i64];

    let mut spot = 25600.0f64;
    let mut events = Vec::with_capacity(3200);

    for minute in 0..365i64 {
        let t_open = start_ns + minute * 60 * NS_PER_SEC;
        let t_close = t_open + 60 * NS_PER_SEC;

        for idx in 0..2 {
            let inst = &eq_insts[idx];
            let prev = eq_prices[idx];
            let mut shock = eq_drifts[idx] + rng.next_normal() * 0.00085;
            if idx == 0 && (7..=45).contains(&minute) {
                shock += 0.00035;
            }
            let close_px = inst.round_to_tick(
                FixedPrice::from_inr((prev * (1.0 + shock)).max(50.0)),
                RoundDir::Nearest,
            );
            let hi = inst.round_to_tick(
                FixedPrice::from_inr(
                    prev.max(close_px.to_inr()) * (1.0 + (rng.next_normal() * 0.0004).abs()),
                ),
                RoundDir::Up,
            );
            let lo = inst.round_to_tick(
                FixedPrice::from_inr(
                    prev.min(close_px.to_inr()) * (1.0 - (rng.next_normal() * 0.0004).abs()),
                ),
                RoundDir::Down,
            );
            let vol = rng.range_i64(18000, 55000);
            eq_prices[idx] = close_px.to_inr();
            eq_vwap_pv[idx] +=
                ((hi.to_inr() + lo.to_inr() + close_px.to_inr()) / 3.0) * (vol as f64);
            eq_vwap_v[idx] += vol;
            let vwap = FixedPrice::from_inr(eq_vwap_pv[idx] / (eq_vwap_v[idx] as f64));
            let half_sp = inst.round_to_tick(
                FixedPrice::from_inr((close_px.to_inr() * 0.0003).max(0.05)),
                RoundDir::Up,
            );

            events.push(KernelEvent::Tick(TickEvent {
                ts_event_ns: t_close,
                instrument_id: inst.canonical_id.clone(),
                ltp: close_px,
                bid: inst.round_to_tick(
                    FixedPrice((close_px.0 - half_sp.0).max(500)),
                    RoundDir::Down,
                ),
                ask: inst.round_to_tick(FixedPrice(close_px.0 + half_sp.0), RoundDir::Up),
                bid_qty: 500,
                ask_qty: 500,
                volume: eq_vwap_v[idx],
                oi: 0,
                iv: None,
                delta: None,
            }));
            events.push(KernelEvent::Bar(BarEvent {
                ts_open_ns: t_open,
                ts_close_ns: t_close,
                instrument_id: inst.canonical_id.clone(),
                interval_sec: 60,
                open: FixedPrice::from_inr(prev),
                high: hi,
                low: lo,
                close: close_px,
                volume: vol,
                vwap,
                oi: 0,
            }));
        }

        spot = ((spot * (1.0 + 0.00004 + rng.next_normal() * 0.00045)) * 100.0).round() / 100.0;
        if minute % 5 == 0 || matches!(minute, 15 | 340 | 355 | 357 | 358 | 360) {
            let tte = ((3.0 - (minute as f64) / 375.0) / 365.0).max(0.001);
            let mut rows = Vec::with_capacity(strikes.len());
            for &k in &strikes {
                let iv = 0.135 + 0.6 * ((k - spot).abs() / spot);
                let cg = black76_greeks(spot, k, tte, iv, OptionRight::Ce, 0.065);
                let pg = black76_greeks(spot, k, tte, iv, OptionRight::Pe, 0.065);
                let c_id = format!("NFO:OPT:NIFTY:{expiry}:{}:CE", k as i64);
                let p_id = format!("NFO:OPT:NIFTY:{expiry}:{}:PE", k as i64);
                let tick = FixedPrice::from_inr(0.05);
                let c_ltp =
                    FixedPrice::from_inr(cg.price.max(1.0)).round_to_tick(tick, RoundDir::Nearest);
                let p_ltp =
                    FixedPrice::from_inr(pg.price.max(1.0)).round_to_tick(tick, RoundDir::Nearest);
                let c_sp = FixedPrice::from_inr((c_ltp.to_inr() * 0.004).max(0.15))
                    .round_to_tick(tick, RoundDir::Up);
                let p_sp = FixedPrice::from_inr((p_ltp.to_inr() * 0.004).max(0.15))
                    .round_to_tick(tick, RoundDir::Up);

                events.push(KernelEvent::Tick(TickEvent {
                    ts_event_ns: t_close,
                    instrument_id: c_id.clone(),
                    ltp: c_ltp,
                    bid: FixedPrice((c_ltp.0 - c_sp.0).max(500))
                        .round_to_tick(tick, RoundDir::Down),
                    ask: FixedPrice(c_ltp.0 + c_sp.0).round_to_tick(tick, RoundDir::Up),
                    bid_qty: 650,
                    ask_qty: 650,
                    volume: 50000,
                    oi: 1_200_000,
                    iv: Some(cg.iv),
                    delta: Some(cg.delta),
                }));
                events.push(KernelEvent::Tick(TickEvent {
                    ts_event_ns: t_close,
                    instrument_id: p_id.clone(),
                    ltp: p_ltp,
                    bid: FixedPrice((p_ltp.0 - p_sp.0).max(500))
                        .round_to_tick(tick, RoundDir::Down),
                    ask: FixedPrice(p_ltp.0 + p_sp.0).round_to_tick(tick, RoundDir::Up),
                    bid_qty: 650,
                    ask_qty: 650,
                    volume: 50000,
                    oi: 1_200_000,
                    iv: Some(pg.iv),
                    delta: Some(pg.delta),
                }));
                rows.push(OptionStrikeQuote {
                    strike: FixedPrice::from_inr(k),
                    call_id: Some(c_id),
                    put_id: Some(p_id),
                    call_ltp: c_ltp,
                    put_ltp: p_ltp,
                    call_iv: cg.iv,
                    put_iv: pg.iv,
                    call_delta: cg.delta,
                    put_delta: pg.delta,
                });
            }
            events.push(KernelEvent::OptionChain(OptionChainSnapshotEvent {
                ts_event_ns: t_close,
                underlying: "NIFTY".into(),
                expiry: expiry.into(),
                spot_price: FixedPrice::from_inr(spot),
                strikes: rows,
            }));
        }
    }
    (reg, events)
}

#[cfg(test)]
mod cutoff_tests {
    use super::*;
    use crate::events::OrderIntentCommand;
    use crate::instruments::Side;
    use crate::orders::OrderType;

    #[test]
    fn option_chain_only_event_at_1510_cancels_resting_entry_orders() {
        let pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let mut reg = InstrumentRegistry::new();
        let opt = Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25800.0,
            OptionRight::Ce,
            65,
            1755,
            Exchange::Nfo,
        );
        reg.register(opt.clone());
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 15, 9, 55);
        let mut k = TradingKernel::new(pol, t0, reg, false, 42);
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: opt.canonical_id.clone(),
            ltp: FixedPrice::from_inr(20.0),
            bid: FixedPrice::from_inr(19.5),
            ask: FixedPrice::from_inr(20.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 10_000,
            oi: 100_000,
            iv: Some(15.0),
            delta: Some(0.05),
        }));
        // Place resting entry BUY below ask so it rests open
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "s".into(),
            instrument_id: opt.canonical_id.clone(),
            side: Side::Buy,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(20.0),
            trigger_price: None,
            stop_loss_price: None,
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "RESTING_ENTRY".into(),
        }));
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 1);

        // Chain-only event at 15:10:00 IST must cancel resting entry immediately!
        let t_cutoff = ist_ymd_hms_to_ns(2026, 11, 25, 15, 10, 0);
        k.feed_event(KernelEvent::OptionChain(OptionChainSnapshotEvent {
            ts_event_ns: t_cutoff,
            underlying: "NIFTY".into(),
            expiry: "2026-11-26".into(),
            spot_price: FixedPrice::from_inr(25500.0),
            strikes: vec![],
        }));
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 0);
    }

    #[test]
    fn cutoff_1510_cancels_resting_entries_before_matching_rejects_new_entries_and_allows_exits() {
        let pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let mut reg = InstrumentRegistry::new();
        let eq_open = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let eq_rest = Instrument::equity_mis("BHARTIARTL", "INE397D01024", false);
        reg.register(eq_open.clone());
        reg.register(eq_rest.clone());

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 15, 9, 50);
        let mut k = TradingKernel::new(pol, t0, reg, true, 42);
        let feed_eq = |k: &mut TradingKernel, id: &str, ts: i64, bid: f64, ask: f64| {
            k.feed_event(KernelEvent::Tick(TickEvent {
                ts_event_ns: ts,
                instrument_id: id.into(),
                ltp: FixedPrice::from_inr(0.5 * (bid + ask)),
                bid: FixedPrice::from_inr(bid),
                ask: FixedPrice::from_inr(ask),
                bid_qty: 1000,
                ask_qty: 1000,
                volume: 50_000,
                oi: 0,
                iv: None,
                delta: None,
            }));
        };
        feed_eq(&mut k, &eq_open.canonical_id, t0, 100.0, 100.05);
        feed_eq(&mut k, &eq_rest.canonical_id, t0, 200.0, 200.10);

        // 1. Open a +10 position on eq_open and place a resting reduce-only SELL exit above bid.
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "s".into(),
            instrument_id: eq_open.canonical_id.clone(),
            side: Side::Buy,
            qty: 10,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(99.0)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "OPEN_POS".into(),
        }));
        feed_eq(&mut k, &eq_open.canonical_id, t0 + NS_PER_SEC, 100.0, 100.05);
        assert_eq!(k.cache.position("equity_mis", &eq_open.canonical_id).net_qty, 10);

        // Resting reduce-only exit on 5 shares @ ₹101.00 (above bid so it stays resting).
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: eq_open.canonical_id.clone(),
            side: Side::Sell,
            qty: 5,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(101.00),
            trigger_price: None,
            stop_loss_price: None,
            reduce_only: true,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "RESTING_EXIT".into(),
        }));

        // Resting non-reduce-only entry on eq_rest @ ₹199.50 (below ask ₹200.10 so it rests).
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: eq_rest.canonical_id.clone(),
            side: Side::Buy,
            qty: 5,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(199.50),
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(198.0)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "RESTING_ENTRY".into(),
        }));
        assert_eq!(k.cache.active_orders(Some("equity_mis")).len(), 2);

        // 2. At exact 15:10:00 IST, feed a CROSSING tick on eq_rest (ask ₹199.00 <= limit ₹199.50).
        // Cutoff MUST cancel the resting entry BEFORE matching so it NEVER fills, while keeping
        // the resting reduce-only exit untouched!
        let t_cutoff = ist_ymd_hms_to_ns(2026, 11, 25, 15, 10, 0);
        feed_eq(&mut k, &eq_rest.canonical_id, t_cutoff, 198.95, 199.00);
        assert_eq!(
            k.cache.position("equity_mis", &eq_rest.canonical_id).net_qty,
            0,
            "resting entry must be cancelled before matching at 15:10:00 IST"
        );
        let active = k.cache.active_orders(Some("equity_mis"));
        assert_eq!(active.len(), 1);
        assert!(active[0].reduce_only, "only resting reduce-only exit should remain");
        assert_eq!(active[0].instrument_id, eq_open.canonical_id);

        // 3. New non-reduce-only entry at 15:10:00 IST MUST be rejected.
        let new_entry = OrderIntentCommand {
            ts_ns: t_cutoff,
            strategy_id: "s".into(),
            instrument_id: eq_rest.canonical_id.clone(),
            side: Side::Buy,
            qty: 5,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(198.0)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "LATE_ENTRY".into(),
        };
        let v_entry = k.risk.evaluate(&new_entry, &k.clock, &k.cache);
        assert!(!v_entry.approved);
        assert!(
            v_entry.reason.starts_with("AFTER_NO_NEW_ENTRIES_CUTOFF"),
            "unexpected rejection: {}",
            v_entry.reason
        );

        // 4. Risk-reducing exit for the remaining 5 shares at 15:10:00 IST MUST be approved and fill cleanly!
        feed_eq(&mut k, &eq_open.canonical_id, t_cutoff, 101.05, 101.10);
        // That tick also fills the resting 5-share exit @ 101.00; remaining open qty is 5.
        assert_eq!(k.cache.position("equity_mis", &eq_open.canonical_id).net_qty, 5);
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t_cutoff,
            strategy_id: "s".into(),
            instrument_id: eq_open.canonical_id.clone(),
            side: Side::Sell,
            qty: 5,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: None,
            reduce_only: true,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "POST_CUTOFF_EXIT".into(),
        }));
        assert_eq!(k.cache.active_orders(Some("equity_mis")).len(), 1);
        feed_eq(&mut k, &eq_open.canonical_id, t_cutoff + NS_PER_SEC, 101.05, 101.10);
        assert_eq!(k.cache.position("equity_mis", &eq_open.canonical_id).net_qty, 0);
        assert!(k.reconcile_now());
    }

    #[test]
    fn feed_gap_across_1512_timer_initiates_flatten_without_inventing_fills_and_locks_wings() {
        let pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let long_ce = Instrument::index_option("NIFTY", expiry, 25800.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let long_pe = Instrument::index_option("NIFTY", expiry, 25200.0, OptionRight::Pe, 65, 1755, Exchange::Nfo);
        let short_pe = Instrument::index_option("NIFTY", expiry, 25400.0, OptionRight::Pe, 65, 1755, Exchange::Nfo);
        for inst in [&long_ce, &short_ce, &long_pe, &short_pe] {
            reg.register(inst.clone());
        }

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 14, 0, 0);
        let mut k = TradingKernel::new(pol, t0, reg, true, 42);
        let feed_opt = |k: &mut TradingKernel, id: &str, ts: i64, bid: f64, ask: f64, depth: i64, delta: f64| {
            k.feed_event(KernelEvent::Tick(TickEvent {
                ts_event_ns: ts,
                instrument_id: id.into(),
                ltp: FixedPrice::from_inr(0.5 * (bid + ask)),
                bid: FixedPrice::from_inr(bid),
                ask: FixedPrice::from_inr(ask),
                bid_qty: depth,
                ask_qty: depth,
                volume: 50_000,
                oi: 500_000,
                iv: Some(15.0),
                delta: Some(delta),
            }));
        };
        feed_opt(&mut k, &long_ce.canonical_id, t0, 9.8, 10.0, 650, 0.05);
        feed_opt(&mut k, &short_ce.canonical_id, t0, 39.8, 40.0, 650, 0.15);
        feed_opt(&mut k, &long_pe.canonical_id, t0, 9.8, 10.0, 650, -0.05);
        feed_opt(&mut k, &short_pe.canonical_id, t0, 39.8, 40.0, 650, -0.15);

        // Open full 4-leg condor via BUY-wings-first BasketIntent.
        k.feed_event(KernelEvent::BasketIntent(crate::events::BasketIntentCommand {
            ts_ns: t0,
            strategy_id: "condor".into(),
            basket_id: "CONDOR-GAP".into(),
            legs: vec![
                OrderIntentCommand {
                    ts_ns: t0,
                    strategy_id: "condor".into(),
                    instrument_id: long_ce.canonical_id.clone(),
                    side: Side::Buy,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: false,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "L_CE".into(),
                },
                OrderIntentCommand {
                    ts_ns: t0,
                    strategy_id: "condor".into(),
                    instrument_id: long_pe.canonical_id.clone(),
                    side: Side::Buy,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: false,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "L_PE".into(),
                },
                OrderIntentCommand {
                    ts_ns: t0,
                    strategy_id: "condor".into(),
                    instrument_id: short_ce.canonical_id.clone(),
                    side: Side::Sell,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: Some(FixedPrice::from_inr(55.0)),
                    reduce_only: false,
                    has_protective_hedge: true,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "S_CE".into(),
                },
                OrderIntentCommand {
                    ts_ns: t0,
                    strategy_id: "condor".into(),
                    instrument_id: short_pe.canonical_id.clone(),
                    side: Side::Sell,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: Some(FixedPrice::from_inr(55.0)),
                    reduce_only: false,
                    has_protective_hedge: true,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "S_PE".into(),
                },
            ],
            tag: "OPEN_CONDOR".into(),
        }));
        // Fill wings at t0 + 1s, then shorts at t0 + 2s.
        feed_opt(&mut k, &long_ce.canonical_id, t0 + NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        feed_opt(&mut k, &long_pe.canonical_id, t0 + NS_PER_SEC, 9.8, 10.0, 650, -0.05);
        feed_opt(&mut k, &short_ce.canonical_id, t0 + 2 * NS_PER_SEC, 39.8, 40.0, 650, 0.15);
        feed_opt(&mut k, &short_pe.canonical_id, t0 + 2 * NS_PER_SEC, 39.8, 40.0, 650, -0.15);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);
        let fills_before_gap = k.cache.fills.len();
        assert_eq!(fills_before_gap, 4);

        // Complete feed blackout for 72 minutes! At 15:12:00 IST ONLY a Timer arrives.
        let t_flat = ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0);
        k.feed_event(KernelEvent::Timer { ts_ns: t_flat });

        // 1. FlattenAll was initiated cleanly without inventing a single fill.
        assert!(
            k.wal.iter().any(|w| matches!(w.event, KernelEvent::FlattenAll { .. })),
            "Timer at 15:12:00 IST must emit FlattenAll during feed gap"
        );
        assert_eq!(
            k.cache.fills.len(),
            fills_before_gap,
            "Timer flatten during feed gap must NEVER invent fills"
        );

        // 2. Active orders MUST contain ONLY the two emergency-flatten SHORT covers (Side::Buy)
        // and ZERO protective LONG wing sales!
        let active = k.cache.active_orders(Some("index_fno"));
        assert_eq!(active.len(), 2);
        assert!(active.iter().all(|o| o.is_emergency_flatten && o.side == Side::Buy));
        assert!(active.iter().any(|o| o.instrument_id == short_ce.canonical_id));
        assert!(active.iter().any(|o| o.instrument_id == short_pe.canonical_id));
        assert!(
            !active.iter().any(|o| o.instrument_id == long_ce.canonical_id || o.instrument_id == long_pe.canonical_id),
            "protective long wings must remain strictly locked while shorts are open"
        );

        // Second timer 5s later during ongoing feed gap still invents zero fills & zero wing sells.
        k.feed_event(KernelEvent::Timer { ts_ns: t_flat + 5 * NS_PER_SEC });
        assert_eq!(k.cache.fills.len(), fills_before_gap);
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 2);

        // 3. Feed resumes at 15:12:10 with a gapped-up ask on short_ce (₹52.00 > stale 14:00 limit).
        // Chase-reprice must lift the flatten cover order, fill shorts first, and ONLY THEN release wings!
        let t_resume = t_flat + 10 * NS_PER_SEC;
        feed_opt(&mut k, &short_ce.canonical_id, t_resume, 51.5, 52.0, 650, 0.25);
        feed_opt(&mut k, &short_pe.canonical_id, t_resume, 39.5, 40.0, 650, -0.15);
        // short_pe filled immediately, releasing long_pe wing; short_ce was chase-repriced so long_ce is STILL locked!
        assert_eq!(k.cache.position("index_fno", &short_pe.canonical_id).net_qty, 0);
        assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, -65);
        assert!(
            !k.cache
                .active_orders(Some("index_fno"))
                .iter()
                .any(|o| o.instrument_id == long_ce.canonical_id),
            "long_ce wing must stay locked while short_ce is still open!"
        );

        // Next tick fills chase-repriced short_ce -> releases long_ce wing; subsequent wing ticks flatten 100%.
        feed_opt(&mut k, &short_ce.canonical_id, t_resume + NS_PER_SEC, 51.5, 52.0, 650, 0.25);
        assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, 0);
        feed_opt(&mut k, &long_ce.canonical_id, t_resume + 2 * NS_PER_SEC, 14.8, 15.0, 650, 0.08);
        feed_opt(&mut k, &long_pe.canonical_id, t_resume + 2 * NS_PER_SEC, 9.8, 10.0, 650, -0.05);
        assert!(k.cache.open_positions(Some("index_fno")).is_empty());
        assert!(k.cache.active_orders(Some("index_fno")).is_empty());
        assert!(k.reconcile_now());
    }
}
