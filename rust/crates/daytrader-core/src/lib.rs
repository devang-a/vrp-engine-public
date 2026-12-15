//! `daytrader-core` — Compile-time-safe Rust engine for NSE Equity MIS & Index F&O.

pub mod archive;
pub mod broker_wal;
pub mod cache;
pub mod catalyst;
pub mod clock;
pub mod costs;
pub mod events;
pub mod fast_audit;
pub mod greeks;
pub mod instruments;
pub mod journal;
pub mod kernel;
pub mod learning;
pub mod ml;
pub mod money;
pub mod oms;
pub mod orders;
pub mod pairs;
pub mod research;
pub mod risk;
pub mod strategy;
pub mod tuning;
pub mod venue;
pub mod vrp;
pub mod vrp_study;

#[cfg(test)]
mod tests {
    use crate::clock::{ist_ymd_hms_to_ns, NS_PER_MS};
    use crate::costs::{compute_leg_charges, estimate_required_margin};
    use crate::events::{BasketIntentCommand, KernelEvent, OrderIntentCommand, TickEvent};
    use crate::greeks::{black76_greeks, implied_volatility_black76};
    use crate::instruments::{
        Exchange, Instrument, InstrumentRegistry, OptionRight, ProductType, Side,
    };
    use crate::kernel::{build_synthetic_nse_session, TradingKernel};
    use crate::money::{FixedPrice, RoundDir};
    use crate::orders::{Order, OrderState, OrderType};
    use crate::risk::Policy;
    use crate::strategy::{EquityOrbVwapStrategy, IndexFnoVerticalSpreadStrategy};

    fn test_policy() -> Policy {
        let raw = include_str!("../../../../config/policy.json");
        Policy::from_json_str(raw).expect("policy.json should parse")
    }

    #[test]
    fn fixed_point_tick_rounding_and_freeze_slicing() {
        let opt = Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25600.0,
            OptionRight::Ce,
            65,
            1755,
            Exchange::Nfo,
        );
        assert_eq!(
            opt.round_to_tick(FixedPrice::from_inr(123.43), RoundDir::Nearest),
            FixedPrice::from_inr(123.45)
        );
        assert_eq!(
            opt.round_to_tick(FixedPrice::from_inr(123.41), RoundDir::Up),
            FixedPrice::from_inr(123.45)
        );
        assert_eq!(
            opt.round_to_tick(FixedPrice::from_inr(123.44), RoundDir::Down),
            FixedPrice::from_inr(123.40)
        );
        assert_eq!(
            opt.slice_for_freeze(65 * 60).unwrap(),
            vec![1755, 1755, 390]
        );
        assert!(opt.validate_quantity(100).is_err());
    }

    #[test]
    fn exact_2026_zerodha_charges_and_margins() {
        let eq = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let buy_eq = compute_leg_charges(&eq, Side::Buy, 10, FixedPrice::from_inr(1600.0), 0.0);
        let sell_eq = compute_leg_charges(&eq, Side::Sell, 10, FixedPrice::from_inr(1600.0), 0.0);
        assert!((buy_eq.brokerage - 4.8).abs() < 1e-3);
        assert_eq!(buy_eq.stt, 0.0);
        assert!((sell_eq.stt - 4.0).abs() < 1e-3);

        let opt = Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25600.0,
            OptionRight::Ce,
            65,
            1755,
            Exchange::Nfo,
        );
        let sell_opt = compute_leg_charges(&opt, Side::Sell, 65, FixedPrice::from_inr(100.0), 0.0);
        assert_eq!(sell_opt.brokerage, 20.0);
        assert!((sell_opt.stt - 9.75).abs() < 1e-3);

        let fut = Instrument::index_future("NIFTY", "2026-11-26", 65, 1755, Exchange::Nfo);
        let sell_fut =
            compute_leg_charges(&fut, Side::Sell, 65, FixedPrice::from_inr(25600.0), 0.0);
        assert!((sell_fut.stt - 832.0).abs() < 1e-2);

        let buy_m = estimate_required_margin(
            &opt,
            Side::Buy,
            65,
            FixedPrice::from_inr(100.0),
            FixedPrice::from_inr(25600.0),
            1.0,
            true,
            false,
        );
        let naked_m = estimate_required_margin(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            FixedPrice::from_inr(25600.0),
            1.0,
            true,
            false,
        );
        let hedged_m = estimate_required_margin(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            FixedPrice::from_inr(25600.0),
            1.0,
            true,
            true,
        );
        assert_eq!(buy_m, 6500.0);
        assert!(naked_m > hedged_m * 2.5);
    }

    #[test]
    fn black76_greeks_and_iv_solver() {
        let ce = black76_greeks(25600.0, 25600.0, 7.0 / 365.0, 0.15, OptionRight::Ce, 0.065);
        let pe = black76_greeks(25600.0, 25600.0, 7.0 / 365.0, 0.15, OptionRight::Pe, 0.065);
        assert!(((ce.delta - pe.delta) - 1.0).abs() < 0.02);
        let iv = implied_volatility_black76(
            ce.price,
            25600.0,
            25600.0,
            7.0 / 365.0,
            OptionRight::Ce,
            0.065,
        )
        .unwrap();
        assert!((iv - 0.15).abs() < 1e-3);
    }

    #[test]
    fn algebraic_order_state_machine_blocks_illegal_transitions() {
        let o = Order {
            reduce_only: false,
            client_order_id: "ORD-1".into(),
            strategy_id: "t".into(),
            book: "equity_mis".into(),
            instrument_id: "NSE:EQ:ICICIBANK".into(),
            side: Side::Buy,
            qty: 10,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(1600.0),
            trigger_price: None,
            product: ProductType::Mis,
            state: OrderState::Created { ts_ns: 1 },
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
            fills: vec![],
        };
        assert!(o.on_broker_ack(2, "B-1".into()).is_err());
        assert!(o
            .on_fill(2, "F-1".into(), 5, FixedPrice::from_inr(1600.0), 1.0, 0.0)
            .is_err());

        let approved = o.on_risk_approved(2, FixedPrice::from_inr(1605.0)).unwrap();
        let acked = approved.on_broker_ack(3, "B-1".into()).unwrap();
        let part = acked
            .on_fill(4, "F-1".into(), 4, FixedPrice::from_inr(1601.0), 2.0, 0.4)
            .unwrap();
        assert_eq!(part.remaining_qty(), 6);
        assert!(part
            .on_fill(5, "F-2".into(), 7, FixedPrice::from_inr(1602.0), 2.0, 0.4)
            .is_err());

        let filled = part
            .on_fill(5, "F-2".into(), 6, FixedPrice::from_inr(1603.0), 3.0, 0.6)
            .unwrap();
        assert!(filled.is_terminal());
        assert_eq!(filled.avg_fill_price(), FixedPrice::from_inr(1602.2));
        assert!(filled.on_cancel_requested(6).is_err());
    }

    #[test]
    fn sebi_firewall_multileg_and_adaptive_flatten_chase() {
        let mut reg = InstrumentRegistry::new();
        reg.register(Instrument::equity_mis("ICICIBANK", "INE090A01021", false));
        reg.register(Instrument::equity_mis("RISKYASM", "INE999A01011", true));
        reg.register(Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25600.0,
            OptionRight::Pe,
            65,
            1755,
            Exchange::Nfo,
        ));
        reg.register(Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25500.0,
            OptionRight::Pe,
            65,
            1755,
            Exchange::Nfo,
        ));

        let t0 = ist_ymd_hms_to_ns(2026, 11, 23, 10, 0, 0);
        let mut k = TradingKernel::new(test_policy(), t0, reg, true, 42);
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: "NSE:EQ:ICICIBANK".into(),
            ltp: FixedPrice::from_inr(1600.0),
            bid: FixedPrice::from_inr(1599.5),
            ask: FixedPrice::from_inr(1600.5),
            bid_qty: 500,
            ask_qty: 500,
            volume: 10000,
            oi: 0,
            iv: None,
            delta: None,
        }));
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: "NSE:EQ:RISKYASM".into(),
            ltp: FixedPrice::from_inr(200.0),
            bid: FixedPrice::from_inr(199.5),
            ask: FixedPrice::from_inr(200.5),
            bid_qty: 500,
            ask_qty: 500,
            volume: 10000,
            oi: 0,
            iv: None,
            delta: None,
        }));
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            ltp: FixedPrice::from_inr(80.0),
            bid: FixedPrice::from_inr(79.5),
            ask: FixedPrice::from_inr(80.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 50000,
            oi: 100000,
            iv: None,
            delta: Some(-0.15),
        }));
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25600:PE".into(),
            ltp: FixedPrice::from_inr(120.0),
            bid: FixedPrice::from_inr(119.5),
            ask: FixedPrice::from_inr(120.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 50000,
            oi: 100000,
            iv: None,
            delta: Some(-0.25),
        }));

        // ASM blocked
        let v_asm = k.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t0,
                strategy_id: "s".into(),
                instrument_id: "NSE:EQ:RISKYASM".into(),
                side: Side::Buy,
                qty: 5,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            },
            &k.clock,
            &k.cache,
        );
        assert!(!v_asm.approved && v_asm.reason.contains("ASM_ESM"));

        // Multi-leg basket puts BUY hedge before SELL leg
        let buy_leg = OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "sp".into(),
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            side: Side::Buy,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(60.0)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
        };
        let sell_leg = OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "sp".into(),
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25600:PE".into(),
            side: Side::Sell,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(140.0)),
            reduce_only: false,
            has_protective_hedge: true,
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
        };
        k.feed_event(KernelEvent::BasketIntent(BasketIntentCommand {
            ts_ns: t0,
            strategy_id: "sp".into(),
            basket_id: "BSK-1".into(),
            legs: vec![sell_leg, buy_leg],
            tag: "SPREAD".into(),
        }));
        assert_eq!(k.cache.orders.len(), 1);
        assert_eq!(k.cache.orders.values().next().unwrap().side, Side::Buy);

        // Next tick fills BUY hedge & releases SELL leg
        let t1 = t0 + 250 * NS_PER_MS;
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t1,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            ltp: FixedPrice::from_inr(80.0),
            bid: FixedPrice::from_inr(79.5),
            ask: FixedPrice::from_inr(80.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 51000,
            oi: 100000,
            iv: None,
            delta: Some(-0.15),
        }));
        assert_eq!(k.cache.orders.len(), 2);

        // Now crash 25500 PE sharply so daily loss kill switch triggers AND test adaptive flatten chase!
        let t2 = t1 + 500 * NS_PER_MS;
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t2,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            ltp: FixedPrice::from_inr(35.0),
            bid: FixedPrice::from_inr(34.5),
            ask: FixedPrice::from_inr(35.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 55000,
            oi: 100000,
            iv: None,
            delta: None,
        }));
        assert!(k.risk.halted_books.contains("index_fno"));

        // Option gaps down further (below initial flatten collar 34.45 -> 28.0) -> chase re-prices!
        let t3 = t2 + 250 * NS_PER_MS;
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t3,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            ltp: FixedPrice::from_inr(28.0),
            bid: FixedPrice::from_inr(27.8),
            ask: FixedPrice::from_inr(28.2),
            bid_qty: 650,
            ask_qty: 650,
            volume: 56000,
            oi: 100000,
            iv: None,
            delta: None,
        }));
        // Next tick fills the chased flatten immediately!
        let t4 = t3 + 250 * NS_PER_MS;
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t4,
            instrument_id: "NFO:OPT:NIFTY:2026-11-26:25500:PE".into(),
            ltp: FixedPrice::from_inr(27.9),
            bid: FixedPrice::from_inr(27.7),
            ask: FixedPrice::from_inr(28.1),
            bid_qty: 650,
            ask_qty: 650,
            volume: 57000,
            oi: 100000,
            iv: None,
            delta: None,
        }));
        assert_eq!(
            k.cache
                .position("index_fno", "NFO:OPT:NIFTY:2026-11-26:25500:PE")
                .net_qty,
            0
        );
        assert!(k.reconcile_now());
    }

    #[test]
    fn bit_exact_deterministic_full_session_replay() {
        let p = test_policy();
        let (reg1, ev1) = build_synthetic_nse_session(77);
        let (reg2, ev2) = build_synthetic_nse_session(77);
        let start = ist_ymd_hms_to_ns(2026, 11, 23, 9, 15, 0);

        let mut k1 = TradingKernel::new(p.clone(), start, reg1, true, 42);
        let mut k2 = TradingKernel::new(p, start, reg2, true, 42);

        k1.add_strategy(Box::new(EquityOrbVwapStrategy::new(vec![
            "NSE:EQ:ICICIBANK".into(),
            "NSE:EQ:BHARTIARTL".into(),
        ])));
        k1.add_strategy(Box::new(IndexFnoVerticalSpreadStrategy::new(
            "NIFTY", 100.0, 1,
        )));
        k2.add_strategy(Box::new(EquityOrbVwapStrategy::new(vec![
            "NSE:EQ:ICICIBANK".into(),
            "NSE:EQ:BHARTIARTL".into(),
        ])));
        k2.add_strategy(Box::new(IndexFnoVerticalSpreadStrategy::new(
            "NIFTY", 100.0, 1,
        )));

        let n = ev1.len();
        for e in ev1 {
            k1.feed_event(e);
        }
        for e in ev2 {
            k2.feed_event(e);
        }

        let r1 = k1.report(n);
        let r2 = k2.report(n);
        assert!(r1.fills_total > 0);
        assert_eq!(r1, r2);
        assert_eq!(
            serde_json::to_string(&k1.wal).unwrap(),
            serde_json::to_string(&k2.wal).unwrap()
        );
        assert_eq!(k1.cache.open_positions(None).len(), 0);
        assert!(r1.reconcile_clean);
    }

    #[test]
    fn gzip_archive_loader_dedup_and_multiday_replay() {
        use crate::archive::replay_archive_path;
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;

        let tmp = std::env::temp_dir().join("daytrader_rust_archive_test");
        let day_dir = tmp.join("date=2026-11-20");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&day_dir).unwrap();

        let start = ist_ymd_hms_to_ns(2026, 11, 20, 9, 15, 0);
        let mut lines = String::new();
        for m in 0..365i64 {
            let t_open = start + m * 60 * 1_000_000_000;
            let t_close = t_open + 60 * 1_000_000_000;
            let px = 1600.0 + (m as f64) * 0.15;
            let row = serde_json::json!({
                "event_type": "BarEvent",
                "payload": {
                    "ts_open_ns": t_open,
                    "ts_close_ns": t_close,
                    "instrument_id": "NSE:EQ:ICICIBANK",
                    "interval_sec": 60,
                    "open": px,
                    "high": px + 0.5,
                    "low": px - 0.5,
                    "close": px + 0.2,
                    "volume": 25000,
                    "vwap": px - 0.1,
                    "oi": 0
                }
            });
            let s = serde_json::to_string(&row).unwrap();
            lines.push_str(&s);
            lines.push('\n');
            if m == 10 {
                // Intentionally duplicate one line to verify deduplication
                lines.push_str(&s);
                lines.push('\n');
            }
        }
        let gz_path = day_dir.join("bars_1m.jsonl.gz");
        let mut enc = GzEncoder::new(
            std::fs::File::create(&gz_path).unwrap(),
            Compression::default(),
        );
        enc.write_all(lines.as_bytes()).unwrap();
        enc.finish().unwrap();

        let rep = replay_archive_path(&tmp, &test_policy(), 42).unwrap();
        assert_eq!(rep.days_replayed, 1);
        assert_eq!(rep.total_events, 365); // duplicate line removed!
        assert!(rep.total_fills >= 2);
        assert!(rep.all_reconciled_clean);
        assert_eq!(rep.per_day[0].report.books["equity_mis"].open_positions, 0);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}

#[cfg(test)]
mod execution_regressions {
    use crate::{
        clock::{ist_ymd_hms_to_ns, NS_PER_SEC},
        events::{BarEvent, KernelEvent, OrderIntentCommand, TickEvent},
        instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight, Side},
        kernel::TradingKernel,
        money::FixedPrice,
        orders::OrderType,
        risk::Policy,
    };
    fn kernel() -> TradingKernel {
        let mut reg = InstrumentRegistry::new();
        for name in ["A", "B", "C", "D"] {
            reg.register(Instrument::equity_mis(name, "TEST", false));
        }
        TradingKernel::new(
            Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap(),
            ist_ymd_hms_to_ns(2026, 11, 23, 10, 0, 0),
            reg,
            true,
            42,
        )
    }
    fn tick(id: &str, ts: i64) -> TickEvent {
        TickEvent {
            ts_event_ns: ts,
            instrument_id: format!("NSE:EQ:{id}"),
            ltp: FixedPrice::from_inr(100.0),
            bid: FixedPrice::from_inr(99.95),
            ask: FixedPrice::from_inr(100.05),
            bid_qty: 10000,
            ask_qty: 10000,
            volume: 100000,
            oi: 0,
            iv: None,
            delta: None,
        }
    }
    fn intent(id: &str, ts: i64, qty: i64, reduce: bool) -> KernelEvent {
        KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: ts,
            strategy_id: "test".into(),
            instrument_id: format!("NSE:EQ:{id}"),
            side: if reduce { Side::Sell } else { Side::Buy },
            qty,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
            reduce_only: reduce,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
        })
    }
    #[test]
    fn pending_entries_reserve_position_capacity_and_margin() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        for id in ["A", "B", "C", "D"] {
            k.feed_event(KernelEvent::Tick(tick(id, t)));
        }
        for id in ["A", "B", "C", "D"] {
            k.feed_event(intent(id, t, 1, false));
        }
        assert_eq!(k.cache.active_orders(None).len(), 3);
        assert!(k.cache.open_positions(None).is_empty());
        let mut pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        pol.books.get_mut("equity_mis").unwrap().max_leverage = 1.5;
        let mut reg = InstrumentRegistry::new();
        for id in ["A", "B"] {
            reg.register(Instrument::equity_mis(id, &format!("TEST{id}"), false));
        }
        let mut k = TradingKernel::new(
            pol,
            ist_ymd_hms_to_ns(2026, 11, 23, 10, 0, 0),
            reg,
            true,
            42,
        );
        let t = k.clock.now_ns();
        for id in ["A", "B"] {
            k.feed_event(KernelEvent::Tick(tick(id, t)));
        }
        let mk_sized = |id: &str| {
            KernelEvent::OrderIntent(OrderIntentCommand {
                ts_ns: t,
                strategy_id: "test".into(),
                instrument_id: format!("NSE:EQ:{id}"),
                side: Side::Buy,
                qty: 240,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(FixedPrice::from_inr(99.10)),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            })
        };
        k.feed_event(mk_sized("A"));
        k.feed_event(mk_sized("B"));
        assert_eq!(k.cache.active_orders(None).len(), 1);
    }
    #[test]
    fn simultaneous_strategy_exit_and_system_flatten_never_reverse_position() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));
        k.feed_event(intent("A", t, 10, false));
        k.feed_event(KernelEvent::Tick(tick("A", t + NS_PER_SEC)));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 10);
        let close = ist_ymd_hms_to_ns(2026, 11, 23, 15, 12, 0);
        k.feed_event(KernelEvent::Tick(tick("A", close))); // starts protected system flatten
        k.feed_event(intent("A", close, 10, true)); // concurrent strategy exit
        assert_eq!(k.cache.active_orders(None).len(), 1);
        k.feed_event(KernelEvent::Tick(tick("A", close + NS_PER_SEC)));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 0);
        assert!(k.reconcile_now());
    }
    #[test]
    fn forged_reduce_only_order_does_not_open_a_position() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));
        let KernelEvent::OrderIntent(forged) = intent("A", t, 10, true) else {
            unreachable!()
        };
        assert!(!k.risk.evaluate(&forged, &k.clock, &k.cache).approved);
        k.feed_event(intent("A", t, 10, true));
        k.feed_event(KernelEvent::Tick(tick("A", t + NS_PER_SEC)));
        assert!(k.cache.fills.is_empty());
        assert!(k.cache.open_positions(None).is_empty());
    }
    #[test]
    fn throttled_hard_flatten_retries_without_bypassing_velocity_cap() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));
        k.feed_event(intent("A", t, 10, false));
        k.feed_event(KernelEvent::Tick(tick("A", t + NS_PER_SEC)));
        let close = ist_ymd_hms_to_ns(2026, 11, 23, 15, 12, 0);
        k.clock.advance_to(close).unwrap();
        let KernelEvent::OrderIntent(exit) = intent("A", close, 10, true) else {
            unreachable!()
        };
        for _ in 0..8 {
            assert!(k.risk.evaluate(&exit, &k.clock, &k.cache).approved);
        }
        assert!(!k.risk.evaluate(&exit, &k.clock, &k.cache).approved);
        k.feed_event(KernelEvent::Tick(tick("A", close)));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 10);
        k.feed_event(KernelEvent::Tick(tick("A", close + NS_PER_SEC)));
        k.feed_event(KernelEvent::Tick(tick("A", close + 2 * NS_PER_SEC)));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 0);
        assert!(k.reconcile_now());
    }
    #[test]
    fn stale_quote_blocks_new_entries_but_allows_risk_reducing_exits() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));
        k.feed_event(intent("A", t, 10, false));
        k.feed_event(KernelEvent::Tick(tick("A", t + NS_PER_SEC)));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 10);

        // Advance 15 seconds with no fresh quote (> 10s stale_feed_timeout_sec).
        let stale_ts = t + 16 * NS_PER_SEC;
        k.clock.advance_to(stale_ts).unwrap();
        let KernelEvent::OrderIntent(new_entry) = intent("A", stale_ts, 5, false) else {
            unreachable!()
        };
        let v_new = k.risk.evaluate(&new_entry, &k.clock, &k.cache);
        assert!(!v_new.approved);
        assert_eq!(v_new.reason, "STALE_OR_FUTURE_INSTRUMENT_PRICE");

        // Risk-reducing exit is still permitted even when the quote is stale.
        let KernelEvent::OrderIntent(exit) = intent("A", stale_ts, 10, true) else {
            unreachable!()
        };
        let v_exit = k.risk.evaluate(&exit, &k.clock, &k.cache);
        assert!(v_exit.approved);
        assert_eq!(v_exit.reason, "APPROVED_RISK_REDUCING");
    }
    #[test]
    fn zero_depth_and_locked_quotes_never_fill_and_partial_depth_is_capped() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));
        k.feed_event(intent("A", t, 10, false));
        k.feed_event(intent("A", t, 10, false));

        // Zero displayed ask_qty must not fill.
        let mut zero_depth = tick("A", t + NS_PER_SEC);
        zero_depth.ask_qty = 0;
        k.feed_event(KernelEvent::Tick(zero_depth));
        assert!(k.cache.fills.is_empty());

        // Locked quote (bid == ask) must not fill.
        let mut locked = tick("A", t + 2 * NS_PER_SEC);
        locked.bid = FixedPrice::from_inr(100.0);
        locked.ask = FixedPrice::from_inr(100.0);
        k.feed_event(KernelEvent::Tick(locked));
        assert!(k.cache.fills.is_empty());

        // Displayed ask_qty = 12 across two 10-share orders fills only 12 total, not 20.
        let mut partial = tick("A", t + 3 * NS_PER_SEC);
        partial.ask_qty = 12;
        k.feed_event(KernelEvent::Tick(partial));
        assert_eq!(k.cache.position("equity_mis", "NSE:EQ:A").net_qty, 12);
        assert_eq!(k.cache.active_orders(None).len(), 1);
        assert!(k.reconcile_now());
    }

    #[test]
    fn audit_h1_unfilled_tight_wing_never_credits_margin_and_tight_wing_release_blocked() {
        let mut pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        pol.books.get_mut("index_fno").unwrap().initial_capital_inr = 75_000.0;
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let far_wing = Instrument::index_option("NIFTY", expiry, 27000.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let tight_wing = Instrument::index_option("NIFTY", expiry, 25700.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        for inst in [&far_wing, &tight_wing, &short_ce] {
            reg.register(inst.clone());
        }
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(pol, t0, reg, false, 42);
        let feed_opt = |k: &mut TradingKernel, id: &str, ts: i64, px: f64, d: f64| {
            k.feed_event(KernelEvent::Tick(TickEvent {
                ts_event_ns: ts,
                instrument_id: id.into(),
                ltp: FixedPrice::from_inr(px),
                bid: FixedPrice::from_inr((px - 0.05).max(0.05)),
                ask: FixedPrice::from_inr(px + 0.05),
                bid_qty: 650,
                ask_qty: 650,
                volume: 50000,
                oi: 100000,
                iv: Some(15.0),
                delta: Some(d),
            }));
        };
        feed_opt(&mut k, &far_wing.canonical_id, t0, 3.0, 0.01);
        feed_opt(&mut k, &tight_wing.canonical_id, t0, 5.0, 0.05);
        feed_opt(&mut k, &short_ce.canonical_id, t0, 15.0, 0.12);

        // Open filled far wing (27000 CE) first
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "s".into(),
            instrument_id: far_wing.canonical_id.clone(),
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
            tag: "FAR_WING".into(),
        }));
        feed_opt(&mut k, &far_wing.canonical_id, t0 + NS_PER_SEC, 3.0, 0.01);
        assert_eq!(k.cache.position("index_fno", &far_wing.canonical_id).net_qty, 65);

        // Place an UNFILLED resting BUY for the tight wing (25700 CE @ ₹4.90, below ask ₹5.05)
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: tight_wing.canonical_id.clone(),
            side: Side::Buy,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(4.90),
            trigger_price: None,
            stop_loss_price: None,
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "UNFILLED_TIGHT_WING".into(),
        }));
        assert_eq!(k.cache.position("index_fno", &tight_wing.canonical_id).net_qty, 0);

        // Attempting to SELL 25600 CE MUST NOT credit the unfilled tight wing (1400pt wide spread needs > ₹91k > ₹30k!)
        feed_opt(&mut k, &short_ce.canonical_id, t0 + NS_PER_SEC, 15.0, 0.12);
        let short_cmd = OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: short_ce.canonical_id.clone(),
            side: Side::Sell,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(20.0)),
            reduce_only: false,
            has_protective_hedge: true,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "SHORT_CE".into(),
        };
        let v_unfilled = k.risk.evaluate(&short_cmd, &k.clock, &k.cache);
        assert!(!v_unfilled.approved);
        assert!(v_unfilled.reason.starts_with("INSUFFICIENT_MARGIN"), "got {}", v_unfilled.reason);

        // Now fill the tight wing (25700 CE) -> margin drops to 100pt spread (~₹25k <= ₹30k) -> short passes!
        feed_opt(&mut k, &tight_wing.canonical_id, t0 + 2 * NS_PER_SEC, 4.80, 0.05);
        assert_eq!(k.cache.position("index_fno", &tight_wing.canonical_id).net_qty, 65);
        feed_opt(&mut k, &short_ce.canonical_id, t0 + 2 * NS_PER_SEC, 15.0, 0.12);
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t0 + 2 * NS_PER_SEC,
            ..short_cmd
        }));
        feed_opt(&mut k, &short_ce.canonical_id, t0 + 3 * NS_PER_SEC, 15.0, 0.12);
        assert_eq!(k.cache.position("index_fno", &short_ce.canonical_id).net_qty, -65);

        // Releasing the TIGHT wing (25700 CE) while keeping only far wing (27000 CE) widens payoff loss -> BLOCKED!
        let exit_tight = OrderIntentCommand {
            ts_ns: t0 + 3 * NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: tight_wing.canonical_id.clone(),
            side: Side::Sell,
            qty: 65,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::ZERO,
            trigger_price: None,
            stop_loss_price: None,
            reduce_only: true,
            has_protective_hedge: false,
            is_emergency_flatten: true,
            basket_id: None,
            tag: "EXIT_TIGHT_WING".into(),
        };
        let v_release = k.risk.evaluate(&exit_tight, &k.clock, &k.cache);
        assert!(!v_release.approved);
        assert_eq!(v_release.reason, "CANNOT_RELEASE_PROTECTIVE_HEDGE_BEFORE_SHORT_COVERED");
    }

    #[test]
    fn audit_h6_enforces_notional_delta_and_risk_per_trade_caps() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));

        // 1. Single-position notional cap (₹25,000 max on equity_mis): 300 * 100 = ₹30,000 -> blocked
        let v_notional = k.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t,
                strategy_id: "s".into(),
                instrument_id: "NSE:EQ:A".into(),
                side: Side::Buy,
                qty: 300,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(FixedPrice::from_inr(99.5)),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            },
            &k.clock,
            &k.cache,
        );
        assert!(!v_notional.approved);
        assert!(v_notional.reason.starts_with("MAX_SINGLE_POSITION_NOTIONAL_EXCEEDED"));

        // 2. Per-trade risk cap (1% = ₹250 on equity_mis): 200 shares * ₹2 stop = ₹400 > ₹250 -> blocked
        let v_risk = k.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t,
                strategy_id: "s".into(),
                instrument_id: "NSE:EQ:A".into(),
                side: Side::Buy,
                qty: 200,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(FixedPrice::from_inr(98.0)),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            },
            &k.clock,
            &k.cache,
        );
        assert!(!v_risk.approved);
        assert!(v_risk.reason.starts_with("MAX_RISK_PER_TRADE_EXCEEDED"));

        // 3. Index F&O net delta-notional cap (₹3,00,000): 0.50 delta * 65 * 25500 = ₹8.28L -> blocked
        let mut reg = InstrumentRegistry::new();
        let opt = Instrument::index_option("NIFTY", "2026-11-26", 25500.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        reg.register(opt.clone());
        let pol = Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap();
        let mut kf = TradingKernel::new(pol, t, reg, false, 42);
        kf.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t,
            instrument_id: opt.canonical_id.clone(),
            ltp: FixedPrice::from_inr(20.0),
            bid: FixedPrice::from_inr(19.5),
            ask: FixedPrice::from_inr(20.5),
            bid_qty: 650,
            ask_qty: 650,
            volume: 10000,
            oi: 50000,
            iv: Some(15.0),
            delta: Some(0.50),
        }));
        let v_delta = kf.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t,
                strategy_id: "s".into(),
                instrument_id: opt.canonical_id,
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
                tag: String::new(),
            },
            &kf.clock,
            &kf.cache,
        );
        assert!(!v_delta.approved);
        assert!(v_delta.reason.starts_with("MAX_NET_DELTA_NOTIONAL_EXCEEDED"));
    }

    #[test]
    fn audit_m1_m2_m3_sl_limit_bar_matching_and_fresh_bar_fallback() {
        let mut k = kernel();
        let t = k.clock.now_ns();
        k.feed_event(KernelEvent::Tick(tick("A", t)));

        // Medium #1: SL-LIMIT must NOT fill before trigger_price (101.0) is breached
        k.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t,
            strategy_id: "s".into(),
            instrument_id: "NSE:EQ:A".into(),
            side: Side::Buy,
            qty: 10,
            order_type: OrderType::SlLimit,
            limit_price: FixedPrice::from_inr(101.5),
            trigger_price: Some(FixedPrice::from_inr(101.0)),
            stop_loss_price: Some(FixedPrice::from_inr(100.0)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "SL_TEST".into(),
        }));
        assert_eq!(k.cache.active_orders(None).len(), 1);
        // Tick at 100.5 (< trigger 101.0) must NOT fill even though limit is 101.5!
        let mut pre_trig = tick("A", t + NS_PER_SEC);
        pre_trig.ltp = FixedPrice::from_inr(100.5);
        pre_trig.bid = FixedPrice::from_inr(100.45);
        pre_trig.ask = FixedPrice::from_inr(100.55);
        k.feed_event(KernelEvent::Tick(pre_trig));
        assert!(k.cache.fills.is_empty());
        // Tick at 101.1 (>= trigger 101.0) triggers and fills!
        let mut trig = tick("A", t + 2 * NS_PER_SEC);
        trig.ltp = FixedPrice::from_inr(101.1);
        trig.bid = FixedPrice::from_inr(101.05);
        trig.ask = FixedPrice::from_inr(101.15);
        k.feed_event(KernelEvent::Tick(trig));
        assert_eq!(k.cache.fills.len(), 1);

        // Medium #2: Bar matching with tiny volume (5% of 10 = 0 shares) must NOT fill 1-lot floor
        // and mid-bar eligibility must NOT use bar.open.
        let mut k2 = kernel();
        let t_bar_open = ist_ymd_hms_to_ns(2026, 11, 23, 10, 1, 0);
        let t_mid = t_bar_open + 30 * NS_PER_SEC;
        let t_bar_close = t_bar_open + 60 * NS_PER_SEC;
        k2.feed_event(KernelEvent::Tick(tick("A", t_mid)));
        k2.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t_mid,
            strategy_id: "s".into(),
            instrument_id: "NSE:EQ:A".into(),
            side: Side::Buy,
            qty: 10,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(100.5),
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(99.5)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: String::new(),
        }));
        // Bar with tiny volume=10 -> 5% = 0 shares -> zero fill
        k2.feed_event(KernelEvent::Bar(BarEvent {
            ts_open_ns: t_bar_open,
            ts_close_ns: t_bar_close,
            instrument_id: "NSE:EQ:A".into(),
            open: FixedPrice::from_inr(95.0),
            high: FixedPrice::from_inr(102.0),
            low: FixedPrice::from_inr(95.0),
            close: FixedPrice::from_inr(100.0),
            volume: 10,
            vwap: FixedPrice::from_inr(99.0),
            oi: 0,
            interval_sec: 60,
        }));
        assert!(k2.cache.fills.is_empty());

        // Medium #3: Fresh 1m bar allows equity order even when earlier tick quote is stale (>10s)
        let t_fresh_bar_close = t_mid + 30 * NS_PER_SEC;
        let v_fresh_bar = k2.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t_fresh_bar_close,
                strategy_id: "s".into(),
                instrument_id: "NSE:EQ:B".into(),
                side: Side::Buy,
                qty: 5,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            },
            &k2.clock,
            &k2.cache,
        );
        assert!(!v_fresh_bar.approved); // B has no bar yet
        k2.feed_event(KernelEvent::Bar(BarEvent {
            ts_open_ns: t_bar_open,
            ts_close_ns: t_bar_close,
            instrument_id: "NSE:EQ:B".into(),
            open: FixedPrice::from_inr(100.0),
            high: FixedPrice::from_inr(101.0),
            low: FixedPrice::from_inr(99.5),
            close: FixedPrice::from_inr(100.0),
            volume: 5000,
            vwap: FixedPrice::from_inr(100.0),
            oi: 0,
            interval_sec: 60,
        }));
        let v_bar_ok = k2.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t_bar_close,
                strategy_id: "s".into(),
                instrument_id: "NSE:EQ:B".into(),
                side: Side::Buy,
                qty: 5,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: String::new(),
            },
            &k2.clock,
            &k2.cache,
        );
        assert!(v_bar_ok.approved, "fresh bar should satisfy equity freshness: {}", v_bar_ok.reason);
    }

    #[test]
    fn audit_h4_m8_l2_spot_tick_journal_verify_readonly_and_near_expiry_iv() {
        use crate::greeks::implied_volatility_black76;
        use crate::journal::{
            Envelope, MarketMode, PaperInput, PaperSession, Purpose, SessionSpec,
        };

        // Low #2: 1-second ATM option IV matches ~20% without 31.5s clamp distortion
        let t_1s = 1.0 / (365.0 * 86400.0);
        let p_1s = crate::greeks::black76_raw_price(25500.0, 25500.0, t_1s, 0.20, OptionRight::Ce, 0.0);
        let iv_1s = implied_volatility_black76(p_1s, 25500.0, 25500.0, t_1s, OptionRight::Ce, 0.0).unwrap();
        assert!((iv_1s - 0.20).abs() < 1e-3, "expected ~0.20, got {iv_1s}");

        let pol_val: serde_json::Value =
            serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
        let opt = Instrument::index_option("NIFTY", "2026-11-26", 25500.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let spec = SessionSpec {
            version: 1,
            session_id: "spot-idx-test".into(),
            purpose: Purpose::SyntheticTest,
            start_ns: ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0),
            seed: 42,
            engine_sha256: crate::journal::hash_bytes(b"test-engine-v1"),
            model_sha256: crate::journal::hash_bytes(b"test-model-v1"),
            policy: pol_val,
            instruments: vec![opt],
            market_mode: MarketMode::TickQuotes,
            strategy: None,
            allow_multi_day_nrml: false,
        };

        // Medium #8: verify_existing must NOT create a missing DB file
        let missing = std::env::temp_dir().join(format!(
            "daytrader-missing-{}-{}.sqlite",
            std::process::id(),
            ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0)
        ));
        let _ = std::fs::remove_file(&missing);
        assert!(PaperSession::verify_existing(&missing, spec.clone()).is_err());
        assert!(!missing.exists(), "verify_existing must never create missing DB files");

        // High #4: PaperSession in TickQuotes mode admits NSE:IDX:NIFTY50 spot reference tick
        let db = std::env::temp_dir().join(format!(
            "daytrader-spot-idx-{}-{}.sqlite",
            std::process::id(),
            ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0)
        ));
        let _ = std::fs::remove_file(&db);
        let mut sess = PaperSession::open(&db, spec.clone()).unwrap();
        let commit = sess
            .submit(Envelope {
                input_id: "spot-1".into(),
                observed_ns: t0,
                input: PaperInput::Tick(TickEvent {
                    ts_event_ns: t0,
                    instrument_id: "NSE:IDX:NIFTY50".into(),
                    ltp: FixedPrice::from_inr(25500.0),
                    bid: FixedPrice::ZERO,
                    ask: FixedPrice::ZERO,
                    bid_qty: 0,
                    ask_qty: 0,
                    volume: 0,
                    oi: 0,
                    iv: None,
                    delta: None,
                }),
            })
            .unwrap();
        assert!(!commit.duplicate);
        assert!(PaperSession::verify_existing(&db, spec).is_ok());
        let _ = std::fs::remove_file(&db);
    }
}
