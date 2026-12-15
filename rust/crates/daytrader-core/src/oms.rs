//! ExecutionEngine (OMS): freeze slicing, algebraic Order states, BUY-before-SELL
//! multi-leg F&O basket coordination, and adaptive emergency-flatten chase/re-pricing.

use crate::cache::StateCache;
use crate::clock::SimClock;
use crate::events::{
    BarEvent, BasketIntentCommand, FillEvent, KernelEvent, OrderIntentCommand, TickEvent,
};
use crate::instruments::{Instrument, OptionRight, Segment, Side};
use crate::money::FixedPrice;
use crate::orders::{Order, OrderState, OrderType};
use crate::risk::RiskEngine;
use crate::venue::{PaperMatchingEngine, SimulatedFill};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
struct PendingBasket {
    buy_leg_order_ids: Vec<String>,
    deferred_sell_legs: Vec<OrderIntentCommand>,
    filled_by_leg: BTreeMap<String, i64>,
    sell_legs_released: bool,
    aborted: bool,
}

#[derive(Debug, Clone)]
struct PendingExitBasket {
    cover_order_ids: Vec<String>,
    deferred_long_exits: Vec<OrderIntentCommand>,
    released: bool,
}

pub struct ExecutionEngine {
    order_seq: u64,
    baskets: BTreeMap<String, PendingBasket>,
    exit_baskets: BTreeMap<String, PendingExitBasket>,
}

impl ExecutionEngine {
    pub fn new() -> Self {
        Self {
            order_seq: 0,
            baskets: BTreeMap::new(),
            exit_baskets: BTreeMap::new(),
        }
    }

    fn option_spread_key(inst: &Instrument) -> Option<(String, String, OptionRight)> {
        if inst.segment != Segment::IndexOption {
            return None;
        }
        Some((
            inst.underlying.clone().unwrap_or_else(|| inst.symbol.clone()),
            inst.expiry.clone().unwrap_or_default(),
            inst.right?,
        ))
    }

    fn has_open_option_short_same_spread(inst: &Instrument, cache: &StateCache) -> bool {
        let Some(target) = Self::option_spread_key(inst) else {
            return false;
        };
        cache.open_positions(Some(inst.book_name())).iter().any(|p| {
            p.net_qty < 0
                && cache
                    .instruments
                    .get(&p.instrument_id)
                    .and_then(Self::option_spread_key)
                    == Some(target.clone())
        })
    }

    fn next_client_id(&mut self) -> String {
        self.order_seq += 1;
        format!("ORD-{:06}", self.order_seq)
    }

    pub fn on_order_intent(
        &mut self,
        intent: &OrderIntentCommand,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Vec<String> {
        let Some(inst) = cache.instruments.get(&intent.instrument_id).cloned() else {
            let cid = self.next_client_id();
            out_events.push(KernelEvent::RiskDecision {
                ts_ns: clock.now_ns(),
                client_order_id: cid,
                instrument_id: intent.instrument_id.clone(),
                approved: false,
                reason: format!("UNKNOWN_INSTRUMENT:{}", intent.instrument_id),
                approved_limit_price: FixedPrice::ZERO,
            });
            return vec![];
        };

        if intent.reduce_only || intent.is_emergency_flatten {
            let reserved: i64 = cache
                .active_orders(Some(inst.book_name()))
                .iter()
                .filter(|o| {
                    o.reduce_only
                        && o.instrument_id == intent.instrument_id
                        && o.side == intent.side
                })
                .map(|o| o.remaining_qty())
                .sum();
            if reserved
                >= cache
                    .position(inst.book_name(), &inst.canonical_id)
                    .net_qty
                    .abs()
            {
                return vec![];
            }
        }

        let slices = match inst.slice_for_freeze(intent.qty) {
            Ok(s) => s,
            Err(e) => {
                let cid = self.next_client_id();
                out_events.push(KernelEvent::RiskDecision {
                    ts_ns: clock.now_ns(),
                    client_order_id: cid,
                    instrument_id: intent.instrument_id.clone(),
                    approved: false,
                    reason: format!("INVALID_QTY_OR_FREEZE:{e}"),
                    approved_limit_price: FixedPrice::ZERO,
                });
                return vec![];
            }
        };

        let mut cids = Vec::new();
        for sqty in slices {
            let mut sub = intent.clone();
            sub.qty = sqty;
            if let Some(cid) = self.submit_single(&sub, clock, cache, risk, venue, out_events) {
                cids.push(cid);
            }
        }
        cids
    }

    /// Atomically submit a paired opposite-right (`CE` + `PE`) same-side option entry batch.
    /// Evaluates `max_net_delta_notional_inr` across the combined paired batch while keeping
    /// every single-order margin, per-trade risk, collar, velocity, and hedge check intact.
    /// If ANY leg/slice fails approval, cancels every already-accepted sibling slice immediately
    /// so no one-sided directional leg is ever left open.
    pub fn on_paired_order_intents(
        &mut self,
        intents: &[OrderIntentCommand],
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> (Vec<String>, bool) {
        if intents.len() < 2 {
            let mut cids = Vec::new();
            let mut all_ok = true;
            for intent in intents {
                let expected = cache
                    .instruments
                    .get(&intent.instrument_id)
                    .and_then(|inst| inst.slice_for_freeze(intent.qty).ok())
                    .map(|s| s.len())
                    .unwrap_or(0);
                let acc = self.on_order_intent(intent, clock, cache, risk, venue, out_events);
                if expected == 0 || acc.len() != expected {
                    all_ok = false;
                }
                cids.extend(acc);
            }
            return (cids, all_ok);
        }

        let is_paired_entry = Self::is_paired_opposite_right_option_batch(intents, cache);
        if !is_paired_entry {
            let mut cids = Vec::new();
            let mut all_ok = true;
            for intent in intents {
                let expected = cache
                    .instruments
                    .get(&intent.instrument_id)
                    .and_then(|inst| inst.slice_for_freeze(intent.qty).ok())
                    .map(|s| s.len())
                    .unwrap_or(0);
                let acc = self.on_order_intent(intent, clock, cache, risk, venue, out_events);
                if expected == 0 || acc.len() != expected {
                    all_ok = false;
                }
                cids.extend(acc);
            }
            return (cids, all_ok);
        }

        let mut all_slices: Vec<OrderIntentCommand> = Vec::new();
        for intent in intents {
            let Some(inst) = cache.instruments.get(&intent.instrument_id).cloned() else {
                let cid = self.next_client_id();
                out_events.push(KernelEvent::RiskDecision {
                    ts_ns: clock.now_ns(),
                    client_order_id: cid,
                    instrument_id: intent.instrument_id.clone(),
                    approved: false,
                    reason: format!("UNKNOWN_INSTRUMENT:{}", intent.instrument_id),
                    approved_limit_price: FixedPrice::ZERO,
                });
                return (Vec::new(), false);
            };
            let slices = match inst.slice_for_freeze(intent.qty) {
                Ok(s) => s,
                Err(e) => {
                    let cid = self.next_client_id();
                    out_events.push(KernelEvent::RiskDecision {
                        ts_ns: clock.now_ns(),
                        client_order_id: cid,
                        instrument_id: intent.instrument_id.clone(),
                        approved: false,
                        reason: format!("INVALID_QTY_OR_FREEZE:{e}"),
                        approved_limit_price: FixedPrice::ZERO,
                    });
                    return (Vec::new(), false);
                }
            };
            for sqty in slices {
                let mut sub = intent.clone();
                sub.qty = sqty;
                all_slices.push(sub);
            }
        }

        let mut accepted_cids: Vec<String> = Vec::new();
        let mut all_ok = true;
        for idx in 0..all_slices.len() {
            let siblings: Vec<&OrderIntentCommand> = all_slices[idx + 1..].iter().collect();
            if let Some(cid) = self.submit_single_with_siblings(
                &all_slices[idx],
                &siblings,
                clock,
                cache,
                risk,
                venue,
                out_events,
            ) {
                accepted_cids.push(cid);
            } else {
                all_ok = false;
                break;
            }
        }

        if !all_ok {
            for cid in &accepted_cids {
                self.cancel_order_raw(
                    cid,
                    "PAIRED_BATCH_SIBLING_REJECTED_ABORT",
                    clock,
                    cache,
                    venue,
                    out_events,
                );
            }
            return (Vec::new(), false);
        }
        (accepted_cids, true)
    }

    pub fn is_paired_opposite_right_option_batch(
        intents: &[OrderIntentCommand],
        cache: &StateCache,
    ) -> bool {
        if intents.len() < 2 {
            return false;
        }
        let first_side = intents[0].side;
        let mut underlying: Option<String> = None;
        let mut has_ce = false;
        let mut has_pe = false;
        for intent in intents {
            if intent.reduce_only || intent.is_emergency_flatten || intent.side != first_side {
                return false;
            }
            let Some(inst) = cache.instruments.get(&intent.instrument_id) else {
                return false;
            };
            if inst.segment != Segment::IndexOption {
                return false;
            }
            let und = inst
                .underlying
                .as_deref()
                .unwrap_or(&inst.symbol)
                .to_uppercase();
            match &underlying {
                None => underlying = Some(und),
                Some(u) if u != &und => return false,
                _ => {}
            }
            match inst.right {
                Some(OptionRight::Ce) => has_ce = true,
                Some(OptionRight::Pe) => has_pe = true,
                None => return false,
            }
        }
        has_ce && has_pe
    }

    fn submit_single(
        &mut self,
        intent: &OrderIntentCommand,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Option<String> {
        self.submit_single_with_siblings(intent, &[], clock, cache, risk, venue, out_events)
    }

    fn submit_single_with_siblings(
        &mut self,
        intent: &OrderIntentCommand,
        paired_siblings: &[&OrderIntentCommand],
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Option<String> {
        let now = clock.now_ns();
        let inst = cache.instruments.get(&intent.instrument_id)?.clone();
        let cid = self.next_client_id();
        let order = Order {
            reduce_only: intent.reduce_only || intent.is_emergency_flatten,
            client_order_id: cid.clone(),
            strategy_id: intent.strategy_id.clone(),
            book: inst.book_name().to_string(),
            instrument_id: inst.canonical_id.clone(),
            side: intent.side,
            qty: intent.qty,
            order_type: intent.order_type,
            limit_price: intent.limit_price,
            trigger_price: intent.trigger_price,
            product: inst.default_product(),
            state: OrderState::Created { ts_ns: now },
            is_emergency_flatten: intent.is_emergency_flatten,
            basket_id: intent.basket_id.clone(),
            tag: intent.tag.clone(),
            fills: Vec::new(),
        };

        let verdict = risk.evaluate_with_paired_siblings(intent, paired_siblings, clock, cache);
        out_events.push(KernelEvent::RiskDecision {
            ts_ns: now,
            client_order_id: cid.clone(),
            instrument_id: inst.canonical_id.clone(),
            approved: verdict.approved,
            reason: verdict.reason.clone(),
            approved_limit_price: verdict.approved_limit_price,
        });

        if !verdict.approved {
            let rej = order
                .on_risk_rejected(now, verdict.reason)
                .expect("valid transition");
            cache.upsert_order(rej);
            return None;
        }

        let approved = order
            .on_risk_approved(now, verdict.approved_limit_price)
            .expect("valid transition");
        let broker_id = venue.submit_order(now, approved.clone());
        let acked = approved
            .on_broker_ack(now, broker_id.clone())
            .expect("valid transition");
        cache.upsert_order(acked);
        out_events.push(KernelEvent::OrderAccepted {
            ts_ns: now,
            client_order_id: cid.clone(),
            broker_order_id: broker_id,
            instrument_id: inst.canonical_id,
            limit_price: verdict.approved_limit_price,
        });
        Some(cid)
    }

    pub fn on_basket_intent(
        &mut self,
        cmd: &BasketIntentCommand,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        if cmd.legs.is_empty() {
            return;
        }

        // Reduce-only Exit Basket: always cover SHORT legs (Side::Buy) strictly BEFORE
        // releasing protective LONG wings (Side::Sell) so no naked short ever exists.
        if cmd.legs.iter().all(|l| l.reduce_only) {
            let cover_legs: Vec<OrderIntentCommand> = cmd
                .legs
                .iter()
                .filter(|l| l.side == Side::Buy)
                .cloned()
                .collect();
            let release_legs: Vec<OrderIntentCommand> = cmd
                .legs
                .iter()
                .filter(|l| l.side == Side::Sell)
                .cloned()
                .collect();
            if cover_legs.is_empty() {
                for leg in &release_legs {
                    self.on_order_intent(leg, clock, cache, risk, venue, out_events);
                }
                return;
            }
            let mut cover_cids = Vec::new();
            for mut leg in cover_legs {
                leg.basket_id = Some(cmd.basket_id.clone());
                cover_cids.extend(self.on_order_intent(&leg, clock, cache, risk, venue, out_events));
            }
            let deferred_releases: Vec<OrderIntentCommand> = release_legs
                .into_iter()
                .map(|mut l| {
                    l.basket_id = Some(cmd.basket_id.clone());
                    l
                })
                .collect();
            if !cover_cids.is_empty() && !deferred_releases.is_empty() {
                self.exit_baskets.insert(
                    cmd.basket_id.clone(),
                    PendingExitBasket {
                        cover_order_ids: cover_cids,
                        deferred_long_exits: deferred_releases,
                        released: false,
                    },
                );
            } else if cover_cids.is_empty() && !deferred_releases.is_empty() {
                // Track in exit_baskets so any risk/rate-limit rejection stays pending for retry
                self.exit_baskets.insert(
                    cmd.basket_id.clone(),
                    PendingExitBasket {
                        cover_order_ids: Vec::new(),
                        deferred_long_exits: deferred_releases,
                        released: false,
                    },
                );
                self.release_ready_exit_baskets(clock, cache, risk, venue, out_events);
            }
            return;
        }

        // Entry Basket: always submit and fill ALL protective BUY wings strictly BEFORE
        // releasing any short SELL legs. If any BUY wing fails acceptance, abort cleanly.
        let buy_legs: Vec<OrderIntentCommand> = cmd
            .legs
            .iter()
            .filter(|l| l.side == Side::Buy)
            .cloned()
            .collect();
        let sell_legs: Vec<OrderIntentCommand> = cmd
            .legs
            .iter()
            .filter(|l| l.side == Side::Sell)
            .cloned()
            .collect();

        if buy_legs.is_empty() {
            for leg in &sell_legs {
                self.on_order_intent(leg, clock, cache, risk, venue, out_events);
            }
            return;
        }

        let tagged_buy_legs: Vec<OrderIntentCommand> = buy_legs
            .into_iter()
            .map(|mut leg| {
                leg.basket_id = Some(cmd.basket_id.clone());
                leg
            })
            .collect();
        let (buy_cids, all_buy_accepted) = self.on_paired_order_intents(
            &tagged_buy_legs,
            clock,
            cache,
            risk,
            venue,
            out_events,
        );

        if !all_buy_accepted {
            // Abort immediately: cancel accepted buy wings and never release short legs.
            for cid in &buy_cids {
                self.cancel_order_raw(
                    cid,
                    "BASKET_BUY_WING_REJECTED_ABORT",
                    clock,
                    cache,
                    venue,
                    out_events,
                );
            }
            self.unwind_basket_legs(None, &buy_cids, clock, cache, risk, venue, out_events);
            return;
        }

        let deferred: Vec<OrderIntentCommand> = sell_legs
            .into_iter()
            .map(|mut l| {
                l.has_protective_hedge = true;
                l.basket_id = Some(cmd.basket_id.clone());
                l
            })
            .collect();
        if !buy_cids.is_empty() && !deferred.is_empty() {
            self.baskets.insert(
                cmd.basket_id.clone(),
                PendingBasket {
                    buy_leg_order_ids: buy_cids,
                    deferred_sell_legs: deferred,
                    filled_by_leg: BTreeMap::new(),
                    sell_legs_released: false,
                    aborted: false,
                },
            );
        }
    }

    fn cancel_order_raw(
        &mut self,
        client_order_id: &str,
        reason: &str,
        clock: &SimClock,
        cache: &mut StateCache,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> bool {
        let Some(order) = cache.orders.get(client_order_id).cloned() else {
            return false;
        };
        if order.is_terminal() {
            return false;
        }
        let now = clock.now_ns();
        let Ok(pending) = order.on_cancel_requested(now) else {
            return false;
        };
        cache.upsert_order(pending.clone());
        if let Some(broker_id) = venue.cancel_order(client_order_id) {
            if let Ok(cancelled) = pending.on_cancelled(now, reason.to_string()) {
                cache.upsert_order(cancelled);
                out_events.push(KernelEvent::OrderCancelled {
                    ts_ns: now,
                    client_order_id: client_order_id.to_string(),
                    broker_order_id: broker_id,
                    instrument_id: order.instrument_id,
                    reason: reason.to_string(),
                });
                return true;
            }
        }
        false
    }

    fn unwind_basket_legs(
        &mut self,
        basket_id: Option<&str>,
        order_ids: &[String],
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        let now = clock.now_ns();
        // Aggregate per-leg filled qty strictly belonging to THIS basket (never unrelated pre-existing inventory).
        let mut leg_meta: BTreeMap<String, (String, String)> = BTreeMap::new();
        let mut fallback_filled: BTreeMap<String, i64> = BTreeMap::new();
        for cid in order_ids {
            if let Some(ord) = cache.orders.get(cid) {
                leg_meta
                    .entry(ord.instrument_id.clone())
                    .or_insert_with(|| (ord.book.clone(), ord.strategy_id.clone()));
                let fqty = ord.filled_qty();
                if fqty > 0 {
                    let signed = if ord.side == Side::Buy { fqty } else { -fqty };
                    *fallback_filled
                        .entry(ord.instrument_id.clone())
                        .or_insert(0) += signed;
                }
            }
        }
        let basket_filled: BTreeMap<String, i64> = if let Some(bid) = basket_id {
            if let Some(b) = self.baskets.get_mut(bid) {
                std::mem::take(&mut b.filled_by_leg)
            } else {
                fallback_filled
            }
        } else {
            fallback_filled
        };

        // Phase 1: cover any basket-filled shorts first; Phase 2: sell any basket-filled long wings once shorts flat.
        let mut long_exits = Vec::new();
        let mut short_covers = Vec::new();
        for (iid, basket_net) in basket_filled {
            if basket_net == 0 {
                continue;
            }
            let Some((book, sid)) = leg_meta.get(&iid).cloned() else {
                continue;
            };
            let pos = cache.position(&book, &iid);
            if basket_net < 0 && pos.net_qty < 0 {
                let qty = basket_net.abs().min(pos.net_qty.abs());
                if qty > 0 {
                    short_covers.push((sid, iid, qty));
                }
            } else if basket_net > 0 && pos.net_qty > 0 {
                let qty = basket_net.min(pos.net_qty);
                if qty > 0 {
                    long_exits.push((sid, iid, qty));
                }
            }
        }
        for (sid, iid, qty) in short_covers {
            self.on_order_intent(
                &OrderIntentCommand {
                    ts_ns: now,
                    strategy_id: sid,
                    instrument_id: iid,
                    side: Side::Buy,
                    qty,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "BASKET_ABORT_COVER_SHORT".into(),
                },
                clock,
                cache,
                risk,
                venue,
                out_events,
            );
        }
        for (sid, iid, qty) in long_exits {
            let blocked = cache
                .instruments
                .get(&iid)
                .map(|inst| Self::has_open_option_short_same_spread(inst, cache))
                .unwrap_or(false);
            if !blocked {
                self.on_order_intent(
                    &OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: sid,
                        instrument_id: iid,
                        side: Side::Sell,
                        qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "BASKET_ABORT_UNWIND_WING".into(),
                    },
                    clock,
                    cache,
                    risk,
                    venue,
                    out_events,
                );
            }
        }
    }

    pub fn cancel_order(
        &mut self,
        client_order_id: &str,
        reason: &str,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        let basket_id = cache
            .orders
            .get(client_order_id)
            .and_then(|o| o.basket_id.clone());
        let cancelled = self.cancel_order_raw(client_order_id, reason, clock, cache, venue, out_events);
        if !cancelled {
            return;
        }
        if let Some(bid) = basket_id {
            let abort_cids = if let Some(b) = self.baskets.get_mut(&bid) {
                if !b.sell_legs_released && !b.aborted {
                    b.aborted = true;
                    b.deferred_sell_legs.clear();
                    Some(b.buy_leg_order_ids.clone())
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(cids) = abort_cids {
                for cid in &cids {
                    if cid != client_order_id {
                        self.cancel_order_raw(
                            cid,
                            "BASKET_ABORT_SIBLING_CANCEL",
                            clock,
                            cache,
                            venue,
                            out_events,
                        );
                    }
                }
                self.unwind_basket_legs(
                    Some(&bid),
                    &cids,
                    clock,
                    cache,
                    risk,
                    venue,
                    out_events,
                );
            }
        }
    }

    pub fn flatten_all(
        &mut self,
        book: Option<&str>,
        reason: &str,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        // Abort all unreleased entry baskets first so deferred short legs can never fire during flatten.
        for b in self.baskets.values_mut() {
            if !b.sell_legs_released {
                b.aborted = true;
                b.deferred_sell_legs.clear();
            }
        }
        let active = cache.active_orders(book);
        for o in active {
            // Preserve already-working emergency flatten exits so concurrent triggers
            // (e.g. hard flatten + drawdown halt) do not cancel their own exits.
            if o.is_emergency_flatten {
                continue;
            }
            self.cancel_order_raw(
                &o.client_order_id,
                &format!("FLATTEN:{reason}"),
                clock,
                cache,
                venue,
                out_events,
            );
        }
        let open_pos = cache.open_positions(book);
        let now = clock.now_ns();
        // Phase 1: submit all non-option exits AND all SHORT option covers (Side::Buy) first.
        // Protective LONG option wings are held until matching short legs are 100% flat.
        let mut deferred_long_options = Vec::new();
        for pos in open_pos {
            let is_long_opt = pos.net_qty > 0
                && cache
                    .instruments
                    .get(&pos.instrument_id)
                    .map(|i| i.segment == Segment::IndexOption)
                    .unwrap_or(false);
            if is_long_opt {
                deferred_long_options.push(pos);
                continue;
            }
            let exit_side = if pos.net_qty > 0 {
                Side::Sell
            } else {
                Side::Buy
            };
            let intent = OrderIntentCommand {
                ts_ns: now,
                strategy_id: "SYSTEM_FLATTEN".into(),
                instrument_id: pos.instrument_id,
                side: exit_side,
                qty: pos.net_qty.abs(),
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: true,
                has_protective_hedge: false,
                is_emergency_flatten: true,
                basket_id: None,
                tag: reason.to_string(),
            };
            self.on_order_intent(&intent, clock, cache, risk, venue, out_events);
        }
        // Phase 2: release LONG option wings ONLY if no open short exists on the same (underlying, expiry, right).
        for pos in deferred_long_options {
            let blocked = cache
                .instruments
                .get(&pos.instrument_id)
                .map(|inst| Self::has_open_option_short_same_spread(inst, cache))
                .unwrap_or(false);
            if blocked {
                continue;
            }
            let intent = OrderIntentCommand {
                ts_ns: now,
                strategy_id: "SYSTEM_FLATTEN".into(),
                instrument_id: pos.instrument_id,
                side: Side::Sell,
                qty: pos.net_qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: true,
                has_protective_hedge: false,
                is_emergency_flatten: true,
                basket_id: None,
                tag: reason.to_string(),
            };
            self.on_order_intent(&intent, clock, cache, risk, venue, out_events);
        }
    }

    /// Adaptive Emergency-Flatten Chase / Re-Pricing:
    /// If an emergency-flatten LIMIT order missed a fast-moving market (e.g. falling option),
    /// cancel and re-submit at a fresh protected marketable limit so exits never rest orphaned.
    pub fn chase_stale_flatten_orders(
        &mut self,
        tick: &TickEvent,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        let now_ns = clock.now_ns();
        let min_age_ns = 100 * crate::clock::NS_PER_MS;
        let stale_flattens: Vec<Order> = cache
            .active_orders(None)
            .into_iter()
            .filter(|o| {
                let ack_ts = match o.state {
                    OrderState::Submitted { ts_ns, .. }
                    | OrderState::PartiallyFilled { ts_ns, .. } => ts_ns,
                    _ => return false,
                };
                o.is_emergency_flatten
                    && o.instrument_id == tick.instrument_id
                    && now_ns - ack_ts >= min_age_ns
                    && match o.side {
                        Side::Sell => tick.bid.is_positive() && tick.bid < o.limit_price,
                        Side::Buy => tick.ask.is_positive() && tick.ask > o.limit_price,
                    }
            })
            .collect();

        for ord in stale_flattens {
            let rem = ord.remaining_qty();
            if rem <= 0 {
                continue;
            }
            self.cancel_order_raw(
                &ord.client_order_id,
                "FLATTEN_CHASE_REPRICE",
                clock,
                cache,
                venue,
                out_events,
            );
            let repriced = OrderIntentCommand {
                ts_ns: clock.now_ns(),
                strategy_id: ord.strategy_id,
                instrument_id: ord.instrument_id,
                side: ord.side,
                qty: rem,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO, // recomputed from fresh LTP/bid/ask
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: true,
                has_protective_hedge: false,
                is_emergency_flatten: true,
                basket_id: None,
                tag: if ord.tag.ends_with(":REPRICED") {
                    ord.tag
                } else {
                    format!("{}:REPRICED", ord.tag)
                },
            };
            self.on_order_intent(&repriced, clock, cache, risk, venue, out_events);
        }
    }

    pub fn process_fills(
        &mut self,
        sim_fills: Vec<SimulatedFill>,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Vec<FillEvent> {
        let mut emitted = Vec::new();
        for sf in sim_fills {
            let Some(order) = cache.orders.get(&sf.client_order_id).cloned() else {
                continue;
            };
            if order.is_terminal() {
                continue;
            }
            let Ok(updated) = order.on_fill(
                sf.ts_ns,
                sf.fill_id.clone(),
                sf.qty,
                sf.price,
                sf.fees,
                sf.slippage,
            ) else {
                continue;
            };
            cache.upsert_order(updated.clone());
            let fe = FillEvent {
                ts_ns: sf.ts_ns,
                fill_id: sf.fill_id,
                client_order_id: updated.client_order_id.clone(),
                broker_order_id: sf.broker_order_id,
                strategy_id: updated.strategy_id.clone(),
                book: updated.book.clone(),
                instrument_id: updated.instrument_id.clone(),
                side: updated.side,
                qty: sf.qty,
                price: sf.price,
                fees: sf.fees,
                slippage: sf.slippage,
                reference_price: sf.reference_price,
            };
            cache.on_fill(fe.clone());
            if let Some(ref bid) = updated.basket_id {
                if let Some(b) = self.baskets.get_mut(bid) {
                    let signed_delta = if updated.side == Side::Buy {
                        sf.qty
                    } else {
                        -sf.qty
                    };
                    *b.filled_by_leg
                        .entry(updated.instrument_id.clone())
                        .or_insert(0) += signed_delta;
                }
            }
            out_events.push(KernelEvent::Fill(fe.clone()));
            emitted.push(fe);
            self.check_basket_release(&updated, clock, cache, risk, venue, out_events);
        }
        for order in cache
            .active_orders(None)
            .into_iter()
            .filter(|o| o.reduce_only)
        {
            let pos = cache.position(&order.book, &order.instrument_id).net_qty;
            if pos == 0
                || (pos > 0 && order.side == Side::Buy)
                || (pos < 0 && order.side == Side::Sell)
            {
                self.cancel_order_raw(
                    &order.client_order_id,
                    "REDUCE_ONLY_NO_REMAINING_POSITION",
                    clock,
                    cache,
                    venue,
                    out_events,
                );
            }
        }
        // If an option short cover completed during a flatten/halt, release deferred wings immediately.
        if emitted.iter().any(|f| {
            f.side == Side::Buy
                && cache
                    .instruments
                    .get(&f.instrument_id)
                    .map(|i| i.segment == Segment::IndexOption)
                    .unwrap_or(false)
        }) {
            self.retry_uncovered_exits(clock, cache, risk, venue, out_events);
        }
        emitted
    }

    fn release_ready_exit_baskets(
        &mut self,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        let ready_ids: Vec<String> = self
            .exit_baskets
            .iter()
            .filter(|(_, eb)| {
                !eb.released
                    && eb.cover_order_ids.iter().all(|cid| {
                        cache
                            .orders
                            .get(cid)
                            .map(|o| matches!(o.state, OrderState::Filled { .. }))
                            .unwrap_or(false)
                    })
            })
            .map(|(bid, _)| bid.clone())
            .collect();

        for bid in ready_ids {
            let Some(deferred) = self
                .exit_baskets
                .get(&bid)
                .map(|eb| eb.deferred_long_exits.clone())
            else {
                continue;
            };
            let mut still_pending = Vec::new();
            for mut leg in deferred {
                let Some(inst) = cache.instruments.get(&leg.instrument_id).cloned() else {
                    continue;
                };
                let open_long = cache
                    .position(inst.book_name(), &inst.canonical_id)
                    .net_qty
                    .max(0);
                let reserved: i64 = cache
                    .active_orders(Some(inst.book_name()))
                    .iter()
                    .filter(|o| {
                        o.reduce_only
                            && o.instrument_id == inst.canonical_id
                            && o.side == Side::Sell
                    })
                    .map(|o| o.remaining_qty())
                    .sum();
                let closable = (open_long - reserved).max(0);
                if closable <= 0 {
                    continue;
                }
                leg.qty = leg.qty.min(closable);
                leg.ts_ns = clock.now_ns();
                if Self::has_open_option_short_same_spread(&inst, cache) {
                    still_pending.push(leg);
                    continue;
                }
                let accepted_cids =
                    self.on_order_intent(&leg, clock, cache, risk, venue, out_events);
                let accepted_qty: i64 = accepted_cids
                    .iter()
                    .filter_map(|c| cache.orders.get(c).map(|o| o.qty))
                    .sum();
                if accepted_qty < leg.qty {
                    leg.qty -= accepted_qty;
                    still_pending.push(leg);
                }
            }
            if let Some(eb) = self.exit_baskets.get_mut(&bid) {
                eb.deferred_long_exits = still_pending;
                eb.released = eb.deferred_long_exits.is_empty();
            }
        }
    }

    fn check_basket_release(
        &mut self,
        filled_order: &Order,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        let Some(ref bid) = filled_order.basket_id else {
            return;
        };

        // 1. Check pending Entry Basket (release SELL short legs only after ALL BUY wings are 100% Filled)
        let entry_release: Option<(Vec<String>, Vec<OrderIntentCommand>)> = {
            if let Some(b) = self.baskets.get_mut(bid) {
                if b.sell_legs_released || b.aborted {
                    None
                } else {
                    let all_filled = b.buy_leg_order_ids.iter().all(|cid| {
                        cache
                            .orders
                            .get(cid)
                            .map(|o| matches!(o.state, OrderState::Filled { .. }))
                            .unwrap_or(false)
                    });
                    if all_filled {
                        b.sell_legs_released = true;
                        Some((b.buy_leg_order_ids.clone(), b.deferred_sell_legs.clone()))
                    } else {
                        None
                    }
                }
            } else {
                None
            }
        };
        if let Some((buy_cids, legs)) = entry_release {
            let (sell_cids, all_sells_accepted) =
                self.on_paired_order_intents(&legs, clock, cache, risk, venue, out_events);
            if !all_sells_accepted {
                // One or more short legs rejected -> cancel accepted short legs and cleanly flatten filled wings!
                for cid in &sell_cids {
                    self.cancel_order_raw(
                        cid,
                        "BASKET_SHORT_REJECTED_ABORT",
                        clock,
                        cache,
                        venue,
                        out_events,
                    );
                }
                let mut all_cids = sell_cids;
                all_cids.extend(buy_cids);
                self.unwind_basket_legs(
                    Some(bid),
                    &all_cids,
                    clock,
                    cache,
                    risk,
                    venue,
                    out_events,
                );
            }
            return;
        }

        // 2. Check pending Exit Basket (release protective BUY-wing sells ONLY after ALL short covers are 100% Filled
        // and keep any rejected/blocked releases pending until actually accepted!)
        self.release_ready_exit_baskets(clock, cache, risk, venue, out_events);
    }

    pub(crate) fn retry_uncovered_exits(
        &mut self,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) {
        self.release_ready_exit_baskets(clock, cache, risk, venue, out_events);
        let mut long_option_positions = Vec::new();
        let today = clock.date_ist();
        for pos in cache.open_positions(None) {
            if clock.hms_ist() < risk.policy.sebi_and_session.hard_flatten_ist
                && !risk.global_halted
                && !risk.halted_books.contains(&pos.book)
            {
                continue;
            }
            if risk.can_carry_position_overnight_nrml(&pos, &today, cache) {
                continue;
            }
            let is_long_opt = pos.net_qty > 0
                && cache
                    .instruments
                    .get(&pos.instrument_id)
                    .map(|i| i.segment == Segment::IndexOption)
                    .unwrap_or(false);
            if is_long_opt {
                long_option_positions.push(pos);
                continue;
            }
            let side = if pos.net_qty > 0 {
                Side::Sell
            } else {
                Side::Buy
            };
            let covered: i64 = cache
                .active_orders(Some(&pos.book))
                .iter()
                .filter(|o| o.reduce_only && o.instrument_id == pos.instrument_id && o.side == side)
                .map(|o| o.remaining_qty())
                .sum();
            let remaining = pos.net_qty.abs() - covered;
            if remaining > 0 {
                self.on_order_intent(
                    &OrderIntentCommand {
                        ts_ns: clock.now_ns(),
                        strategy_id: "SYSTEM_FLATTEN".into(),
                        instrument_id: pos.instrument_id,
                        side,
                        qty: remaining,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: true,
                        basket_id: None,
                        tag: "FLATTEN_RETRY_UNCOVERED".into(),
                    },
                    clock,
                    cache,
                    risk,
                    venue,
                    out_events,
                );
            }
        }
        for pos in long_option_positions {
            let blocked = cache
                .instruments
                .get(&pos.instrument_id)
                .map(|inst| Self::has_open_option_short_same_spread(inst, cache))
                .unwrap_or(false);
            if blocked {
                continue;
            }
            let covered: i64 = cache
                .active_orders(Some(&pos.book))
                .iter()
                .filter(|o| {
                    o.reduce_only && o.instrument_id == pos.instrument_id && o.side == Side::Sell
                })
                .map(|o| o.remaining_qty())
                .sum();
            let remaining = pos.net_qty - covered;
            if remaining > 0 {
                self.on_order_intent(
                    &OrderIntentCommand {
                        ts_ns: clock.now_ns(),
                        strategy_id: "SYSTEM_FLATTEN".into(),
                        instrument_id: pos.instrument_id,
                        side: Side::Sell,
                        qty: remaining,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: true,
                        basket_id: None,
                        tag: "FLATTEN_RETRY_UNCOVERED_WING".into(),
                    },
                    clock,
                    cache,
                    risk,
                    venue,
                    out_events,
                );
            }
        }
    }

    pub fn on_tick(
        &mut self,
        tick: &TickEvent,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Vec<FillEvent> {
        let sim_fills = venue.on_tick(tick, &cache.instruments);
        let emitted = self.process_fills(sim_fills, clock, cache, risk, venue, out_events);
        self.chase_stale_flatten_orders(tick, clock, cache, risk, venue, out_events);
        self.retry_uncovered_exits(clock, cache, risk, venue, out_events);
        emitted
    }

    pub fn on_bar(
        &mut self,
        bar: &BarEvent,
        clock: &SimClock,
        cache: &mut StateCache,
        risk: &mut RiskEngine,
        venue: &mut PaperMatchingEngine,
        out_events: &mut Vec<KernelEvent>,
    ) -> Vec<FillEvent> {
        let sim_fills = venue.on_bar(bar, &cache.instruments);
        let emitted = self.process_fills(sim_fills, clock, cache, risk, venue, out_events);
        // Also chase unfilled emergency-flatten orders on bar-only historical replays
        let synth_tick = TickEvent {
            ts_event_ns: bar.ts_close_ns,
            instrument_id: bar.instrument_id.clone(),
            ltp: bar.close,
            bid: bar.close,
            ask: bar.close,
            bid_qty: 0,
            ask_qty: 0,
            volume: bar.volume,
            oi: bar.oi,
            iv: None,
            delta: None,
        };
        self.chase_stale_flatten_orders(&synth_tick, clock, cache, risk, venue, out_events);
        self.retry_uncovered_exits(clock, cache, risk, venue, out_events);
        emitted
    }
}

#[cfg(test)]
mod basket_safety_tests {
    use super::*;
    use crate::clock::{ist_ymd_hms_to_ns, NS_PER_SEC};
    use crate::instruments::{Exchange, InstrumentRegistry};
    use crate::kernel::TradingKernel;
    use crate::risk::Policy;

    fn policy() -> Policy {
        Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap()
    }

    fn feed_opt_tick(k: &mut TradingKernel, id: &str, ts: i64, bid: f64, ask: f64, depth: i64, delta: f64) {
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
    }

    #[test]
    fn basket_abort_unwinds_only_this_basket_filled_qty_not_preexisting_inventory() {
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let long_ce = Instrument::index_option("NIFTY", expiry, 25800.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let long_pe = Instrument::index_option("NIFTY", expiry, 25200.0, OptionRight::Pe, 65, 1755, Exchange::Nfo);
        let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        for inst in [&long_ce, &long_pe, &short_ce] {
            reg.register(inst.clone());
        }
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(policy(), t0, reg, false, 42);
        feed_opt_tick(&mut k, &long_ce.canonical_id, t0, 9.8, 10.0, 650, 0.05);
        feed_opt_tick(&mut k, &long_pe.canonical_id, t0, 9.8, 10.0, 650, -0.05);
        feed_opt_tick(&mut k, &short_ce.canonical_id, t0, 39.8, 40.0, 650, 0.15);

        // 1. Pre-existing unrelated inventory: +65 of long_ce
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "prior_strategy".into(),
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
            tag: "PREEXISTING".into(),
        }));
        feed_opt_tick(&mut k, &long_ce.canonical_id, t0 + NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 65);

        // 2. Submit a new basket buying +65 long_ce (marketable) and +65 long_pe (resting below ask so unfilled)
        let t1 = t0 + 2 * NS_PER_SEC;
        feed_opt_tick(&mut k, &long_ce.canonical_id, t1, 9.8, 10.0, 650, 0.05);
        feed_opt_tick(&mut k, &long_pe.canonical_id, t1, 9.8, 10.0, 650, -0.05);
        feed_opt_tick(&mut k, &short_ce.canonical_id, t1, 39.8, 40.0, 650, 0.15);
        k.feed_event(KernelEvent::BasketIntent(BasketIntentCommand {
            ts_ns: t1,
            strategy_id: "basket_strat".into(),
            basket_id: "B-PARTIAL".into(),
            legs: vec![
                OrderIntentCommand {
                    ts_ns: t1,
                    strategy_id: "basket_strat".into(),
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
                    tag: "B_CE".into(),
                },
                OrderIntentCommand {
                    ts_ns: t1,
                    strategy_id: "basket_strat".into(),
                    instrument_id: long_pe.canonical_id.clone(),
                    side: Side::Buy,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::from_inr(9.80), // rests unfilled
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: false,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "B_PE".into(),
                },
                OrderIntentCommand {
                    ts_ns: t1,
                    strategy_id: "basket_strat".into(),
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
                    tag: "B_SHORT".into(),
                },
            ],
            tag: "TEST_BASKET".into(),
        }));
        // Fill only long_ce leg of the basket -> total long_ce position is now 130
        feed_opt_tick(&mut k, &long_ce.canonical_id, t1 + NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 130);

        // Cancel the unfilled long_pe leg -> triggers basket abort!
        let pe_cid = k
            .cache
            .active_orders(Some("index_fno"))
            .into_iter()
            .find(|o| o.instrument_id == long_pe.canonical_id)
            .unwrap()
            .client_order_id;
        k.cancel_paper_order(&pe_cid, "TIMEOUT");

        // Let unwind order fill -> must unwind ONLY the 65 filled by B-PARTIAL, keeping pre-existing +65!
        feed_opt_tick(&mut k, &long_ce.canonical_id, t1 + 2 * NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 65);
        assert!(k.reconcile_now());
    }

    #[test]
    fn exit_basket_keeps_wing_release_pending_if_rate_limited_then_retries_cleanly() {
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let long_ce = Instrument::index_option("NIFTY", expiry, 25800.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        reg.register(long_ce.clone());
        reg.register(short_ce.clone());
        let mut pol = policy();
        pol.sebi_and_session.max_orders_per_minute = 100;
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(pol, t0, reg, false, 42);
        feed_opt_tick(&mut k, &long_ce.canonical_id, t0, 9.8, 10.0, 650, 0.05);
        feed_opt_tick(&mut k, &short_ce.canonical_id, t0, 39.8, 40.0, 650, 0.15);

        // Open hedged short spread: buy long_ce (+65), then sell short_ce (-65)
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "s".into(),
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
            tag: "OPEN_WING".into(),
        }));
        feed_opt_tick(&mut k, &long_ce.canonical_id, t0 + NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        feed_opt_tick(&mut k, &short_ce.canonical_id, t0 + NS_PER_SEC, 39.8, 40.0, 650, 0.15);
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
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
            tag: "OPEN_SHORT".into(),
        }));
        feed_opt_tick(&mut k, &short_ce.canonical_id, t0 + 2 * NS_PER_SEC, 39.8, 40.0, 650, 0.15);
        assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, -65);

        // Submit reduce-only exit basket at t_exit
        let t_exit = t0 + 10 * NS_PER_SEC;
        feed_opt_tick(&mut k, &long_ce.canonical_id, t_exit, 9.8, 10.0, 650, 0.05);
        feed_opt_tick(&mut k, &short_ce.canonical_id, t_exit, 39.8, 40.0, 650, 0.15);
        k.feed_event(KernelEvent::BasketIntent(BasketIntentCommand {
            ts_ns: t_exit,
            strategy_id: "s".into(),
            basket_id: "EXIT-1".into(),
            legs: vec![
                OrderIntentCommand {
                    ts_ns: t_exit,
                    strategy_id: "s".into(),
                    instrument_id: short_ce.canonical_id.clone(),
                    side: Side::Buy,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "COVER_SHORT".into(),
                },
                OrderIntentCommand {
                    ts_ns: t_exit,
                    strategy_id: "s".into(),
                    instrument_id: long_ce.canonical_id.clone(),
                    side: Side::Sell,
                    qty: 65,
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: "RELEASE_WING".into(),
                },
            ],
            tag: "EXIT_BASKET".into(),
        }));

        // Exhaust the 8 OPS bucket right before short cover fills so deferred wing release gets rate-limited!
        let t_fill = t_exit + NS_PER_SEC;
        k.clock.advance_to(t_fill).unwrap();
        let dummy_probe = OrderIntentCommand {
            ts_ns: t_fill,
            strategy_id: "s".into(),
            instrument_id: short_ce.canonical_id.clone(),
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
            tag: "PROBE".into(),
        };
        // Saturate 8 OPS with approved risk-reducing checks on long_ce? Use a probe that approves:
        let probe_sell_ok = OrderIntentCommand {
            ts_ns: t_fill,
            strategy_id: "s".into(),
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
            tag: "SATURATE".into(),
        };
        let _ = dummy_probe;
        for _ in 0..8 {
            assert!(k.risk.evaluate(&probe_sell_ok, &k.clock, &k.cache).approved);
        }

        // Now short cover fills while 8 OPS is saturated -> wing release is rate-limited, MUST stay pending!
        feed_opt_tick(&mut k, &short_ce.canonical_id, t_fill, 39.8, 40.0, 650, 0.15);
        assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, 0);
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 65);
        assert!(k.cache.active_orders(Some("index_fno")).is_empty());

        // Advance +2s (OPS window clears) -> retry_uncovered_exits releases the pending wing exit and fills it!
        feed_opt_tick(&mut k, &long_ce.canonical_id, t_fill + 2 * NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 1);
        feed_opt_tick(&mut k, &long_ce.canonical_id, t_fill + 3 * NS_PER_SEC, 9.8, 10.0, 650, 0.05);
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 0);
        assert!(k.reconcile_now());
    }

    #[test]
    fn partial_hedge_and_partial_short_cover_fills_never_expose_naked_short_and_respect_shared_depth() {
        use crate::venue::DeterministicRng;

        let expiry = "2026-11-26";
        let lot = 65i64;
        let assert_all_shorts_covered = |k: &TradingKernel, step: &str| {
            let mut by_spread: BTreeMap<(String, String, &'static str), (i64, i64)> =
                BTreeMap::new();
            for pos in k.cache.open_positions(Some("index_fno")) {
                if let Some(inst) = k.cache.instruments.get(&pos.instrument_id) {
                    if let Some((und, exp, right)) = ExecutionEngine::option_spread_key(inst) {
                        let rtag = match right {
                            OptionRight::Ce => "CE",
                            OptionRight::Pe => "PE",
                        };
                        let e = by_spread.entry((und, exp, rtag)).or_insert((0, 0));
                        if pos.net_qty > 0 {
                            e.0 += pos.net_qty;
                        } else if pos.net_qty < 0 {
                            e.1 += pos.net_qty.abs();
                        }
                    }
                }
            }
            for (key, (long_qty, short_qty)) in by_spread {
                assert!(
                    long_qty >= short_qty,
                    "[{step}] NAKED SHORT VIOLATION on {key:?}: long={long_qty} < short={short_qty}"
                );
            }
        };

        // Run seeded adversarial sequences across 5 deterministic seeds.
        for seed in [7u64, 19, 42, 101, 2026] {
            let mut rng = DeterministicRng::new(seed);
            let mut pol = policy();
            pol.books.get_mut("index_fno").unwrap().initial_capital_inr = 500_000.0;
            pol.books.get_mut("index_fno").unwrap().max_risk_per_trade_pct = 10.0;
            pol.sebi_and_session.max_orders_per_minute = 200;

            let mut reg = InstrumentRegistry::new();
            let long_ce = Instrument::index_option("NIFTY", expiry, 25800.0, OptionRight::Ce, lot, 1755, Exchange::Nfo);
            let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, lot, 1755, Exchange::Nfo);
            reg.register(long_ce.clone());
            reg.register(short_ce.clone());

            let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
            let mut k = TradingKernel::new(pol, t0, reg, false, seed);
            let mut now = t0;
            feed_opt_tick(&mut k, &long_ce.canonical_id, now, 9.8, 10.0, 650, 0.03);
            feed_opt_tick(&mut k, &short_ce.canonical_id, now, 39.8, 40.0, 650, 0.08);

            // 1. Submit 3-lot (195 qty) entry basket + competing direct 2-lot (130 qty) buy on long_ce
            // to stress shared displayed ask_qty depth caps across multiple orders on the same tick!
            let total_wing_lots = 3i64;
            let basket_qty = total_wing_lots * lot;
            k.feed_event(KernelEvent::BasketIntent(BasketIntentCommand {
                ts_ns: now,
                strategy_id: "vrp".into(),
                basket_id: format!("B-{seed}"),
                legs: vec![
                    OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "vrp".into(),
                        instrument_id: long_ce.canonical_id.clone(),
                        side: Side::Buy,
                        qty: basket_qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: None,
                        reduce_only: false,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "WING".into(),
                    },
                    OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "vrp".into(),
                        instrument_id: short_ce.canonical_id.clone(),
                        side: Side::Sell,
                        qty: basket_qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: Some(FixedPrice::from_inr(55.0)),
                        reduce_only: false,
                        has_protective_hedge: true,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "SHORT".into(),
                    },
                ],
                tag: "PARTIAL_ENTRY".into(),
            }));
            // Second competing order on the exact same long_ce contract (2 lots = 130 qty).
            k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
                ts_ns: now,
                strategy_id: "competing".into(),
                instrument_id: long_ce.canonical_id.clone(),
                side: Side::Buy,
                qty: 2 * lot,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "COMPETE_WING".into(),
            }));
            assert_eq!(
                k.cache.active_orders(Some("index_fno")).len(),
                2,
                "seed={seed}: both basket wing and competing wing orders must be accepted"
            );

            // Feed partial, odd-lot-remainder depths (e.g. 80, 150, 45, 95...) until wings fill completely.
            // Assert on EVERY tick: cumulative filled qty <= displayed ask_qty, lot-aligned,
            // and short leg is NOT released while basket wing is still partially filled!
            for _ in 0..100 {
                if k.cache.position("index_fno", &long_ce.canonical_id).net_qty >= basket_qty + 2 * lot {
                    break;
                }
                now += NS_PER_SEC;
                // Keep short_ce quote fresh so basket short release is never rejected as stale.
                feed_opt_tick(&mut k, &short_ce.canonical_id, now, 39.8, 40.0, 0, 0.08);
                let depth = rng.range_i64(20, 180); // intentionally includes sub-lot & non-multiple depths!
                let fills_before = k.cache.fills.len();
                feed_opt_tick(&mut k, &long_ce.canonical_id, now, 9.8, 10.0, depth, 0.03);
                let tick_filled: i64 = k.cache.fills[fills_before..]
                    .iter()
                    .filter(|f| f.instrument_id == long_ce.canonical_id && f.side == Side::Buy)
                    .map(|f| {
                        assert_eq!(f.qty % lot, 0, "option fill must be lot-aligned");
                        f.qty
                    })
                    .sum();
                assert!(
                    tick_filled <= depth,
                    "seed={seed}: cumulative Buy fills {tick_filled} exceeded displayed ask_qty {depth}"
                );
                assert_all_shorts_covered(&k, "partial_wing_entry");

                // While basket wing is still partially filled, direct short exceeding filled long must be rejected!
                let filled_long = k.cache.position("index_fno", &long_ce.canonical_id).net_qty;
                if filled_long < basket_qty {
                    assert!(
                        !k.cache
                            .active_orders(Some("index_fno"))
                            .iter()
                            .any(|o| o.instrument_id == short_ce.canonical_id),
                        "basket short leg must not release while wing is only partially filled"
                    );
                    let probe_excess = OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "probe".into(),
                        instrument_id: short_ce.canonical_id.clone(),
                        side: Side::Sell,
                        qty: filled_long + lot,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: Some(FixedPrice::from_inr(55.0)),
                        reduce_only: false,
                        has_protective_hedge: true,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "PROBE_EXCESS".into(),
                    };
                    let v = k.risk.evaluate(&probe_excess, &k.clock, &k.cache);
                    assert!(
                        !v.approved,
                        "short exceeding filled long ({filled_long}) must be rejected"
                    );
                }
            }
            assert_eq!(
                k.cache.position("index_fno", &long_ce.canonical_id).net_qty,
                basket_qty + 2 * lot,
                "seed={seed}: wings must fill completely"
            );
            assert!(
                k.cache
                    .active_orders(Some("index_fno"))
                    .iter()
                    .any(|o| o.instrument_id == short_ce.canonical_id && o.side == Side::Sell),
                "seed={seed}: basket short leg must be released once wing is 100% filled"
            );

            // 2. Fill short_ce across partial bid depths; verify shared depth cap and full hedge coverage.
            for _ in 0..100 {
                if k.cache.position("index_fno", &short_ce.canonical_id).net_qty <= -basket_qty {
                    break;
                }
                now += NS_PER_SEC;
                let depth = rng.range_i64(25, 160);
                let fills_before = k.cache.fills.len();
                feed_opt_tick(&mut k, &short_ce.canonical_id, now, 39.8, 40.0, depth, 0.08);
                let tick_filled: i64 = k.cache.fills[fills_before..]
                    .iter()
                    .filter(|f| f.instrument_id == short_ce.canonical_id && f.side == Side::Sell)
                    .map(|f| {
                        assert_eq!(f.qty % lot, 0);
                        f.qty
                    })
                    .sum();
                assert!(
                    tick_filled <= depth,
                    "seed={seed}: cumulative Sell fills {tick_filled} exceeded displayed bid_qty {depth}"
                );
                assert_all_shorts_covered(&k, "partial_short_entry");
            }
            assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, -basket_qty);
            assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, basket_qty + 2 * lot);

            // 3. Submit reduce-only exit basket (cover 195 short_ce + sell 195 long_ce).
            // Verify: premature release that would drop long < |short| is ALWAYS blocked,
            // and partial short-cover fills keep the basket wing release locked until short == 0!
            now += NS_PER_SEC;
            feed_opt_tick(&mut k, &long_ce.canonical_id, now, 9.8, 10.0, 650, 0.03);
            feed_opt_tick(&mut k, &short_ce.canonical_id, now, 39.8, 40.0, 650, 0.08);
            k.feed_event(KernelEvent::BasketIntent(BasketIntentCommand {
                ts_ns: now,
                strategy_id: "vrp".into(),
                basket_id: format!("EXIT-{seed}"),
                legs: vec![
                    OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "vrp".into(),
                        instrument_id: short_ce.canonical_id.clone(),
                        side: Side::Buy,
                        qty: basket_qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "COVER_SHORT".into(),
                    },
                    OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "vrp".into(),
                        instrument_id: long_ce.canonical_id.clone(),
                        side: Side::Sell,
                        qty: basket_qty,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "RELEASE_WING".into(),
                    },
                ],
                tag: "PARTIAL_EXIT".into(),
            }));

            // Feed partial ask depths to short_ce to cover in multiple partial fills.
            for _ in 0..100 {
                if k.cache.position("index_fno", &short_ce.canonical_id).net_qty >= 0 {
                    break;
                }
                now += NS_PER_SEC;
                let depth = rng.range_i64(20, 140);
                let fills_before = k.cache.fills.len();
                feed_opt_tick(&mut k, &short_ce.canonical_id, now, 39.8, 40.0, depth, 0.08);
                let tick_filled: i64 = k.cache.fills[fills_before..]
                    .iter()
                    .filter(|f| f.instrument_id == short_ce.canonical_id && f.side == Side::Buy)
                    .map(|f| {
                        assert_eq!(f.qty % lot, 0);
                        f.qty
                    })
                    .sum();
                assert!(
                    tick_filled <= depth,
                    "seed={seed}: short-cover fills {tick_filled} exceeded displayed ask_qty {depth}"
                );
                assert_all_shorts_covered(&k, "partial_short_cover");

                let rem_short = k.cache.position("index_fno", &short_ce.canonical_id).net_qty.abs();
                if rem_short > 0 {
                    // Attempting to sell ALL held long wings while ANY short remains MUST be rejected!
                    let held_long = k.cache.position("index_fno", &long_ce.canonical_id).net_qty;
                    let bad_release = OrderIntentCommand {
                        ts_ns: now,
                        strategy_id: "rogue".into(),
                        instrument_id: long_ce.canonical_id.clone(),
                        side: Side::Sell,
                        qty: held_long,
                        order_type: OrderType::Limit,
                        limit_price: FixedPrice::ZERO,
                        trigger_price: None,
                        stop_loss_price: None,
                        reduce_only: true,
                        has_protective_hedge: false,
                        is_emergency_flatten: false,
                        basket_id: None,
                        tag: "ROGUE_WING_DUMP".into(),
                    };
                    let v = k.risk.evaluate(&bad_release, &k.clock, &k.cache);
                    assert!(!v.approved, "dumping all wings while short={rem_short} must fail");
                    assert_eq!(v.reason, "CANNOT_RELEASE_PROTECTIVE_HEDGE_BEFORE_SHORT_COVERED");
                }
            }

            // Short is now 0 -> basket wing release (195) is active; also submit reduce-only sell for
            // the remaining 130 competing wing lots so TWO active SELL orders compete for shared bid depth!
            assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, 0);
            k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
                ts_ns: now,
                strategy_id: "competing".into(),
                instrument_id: long_ce.canonical_id.clone(),
                side: Side::Sell,
                qty: 2 * lot,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: true,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "CLOSE_COMPETE_WING".into(),
            }));
            assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 2);

            for _ in 0..100 {
                if k.cache.position("index_fno", &long_ce.canonical_id).net_qty <= 0 {
                    break;
                }
                now += NS_PER_SEC;
                let depth = rng.range_i64(30, 170);
                let fills_before = k.cache.fills.len();
                feed_opt_tick(&mut k, &long_ce.canonical_id, now, 9.8, 10.0, depth, 0.03);
                let tick_filled: i64 = k.cache.fills[fills_before..]
                    .iter()
                    .filter(|f| f.instrument_id == long_ce.canonical_id && f.side == Side::Sell)
                    .map(|f| {
                        assert_eq!(f.qty % lot, 0);
                        f.qty
                    })
                    .sum();
                assert!(
                    tick_filled <= depth,
                    "seed={seed}: shared wing-sell fills {tick_filled} exceeded displayed bid_qty {depth}"
                );
                assert_all_shorts_covered(&k, "shared_depth_wing_exit");
            }

            assert!(k.cache.open_positions(Some("index_fno")).is_empty());
            assert!(k.cache.active_orders(Some("index_fno")).is_empty());
            assert!(k.reconcile_now(), "seed={seed}: final reconciliation must be clean");
        }
    }
}
