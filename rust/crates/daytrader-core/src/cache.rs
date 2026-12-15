//! Indexed in-memory StateCache for books, positions, orders, quotes, bars, and MTM P&L.

use crate::events::{BarEvent, FillEvent, OptionChainSnapshotEvent, TickEvent};
use crate::instruments::{InstrumentRegistry, Side};
use crate::money::FixedPrice;
use crate::orders::Order;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub book: String,
    pub instrument_id: String,
    pub net_qty: i64,
    pub avg_entry_price: FixedPrice,
    pub realized_pnl: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub fills_count: u64,
}

impl Position {
    pub fn new(book: &str, instrument_id: &str) -> Self {
        Self {
            book: book.to_string(),
            instrument_id: instrument_id.to_string(),
            net_qty: 0,
            avg_entry_price: FixedPrice::ZERO,
            realized_pnl: 0.0,
            total_fees: 0.0,
            total_slippage: 0.0,
            fills_count: 0,
        }
    }

    pub fn unrealized_pnl(&self, mark: FixedPrice) -> f64 {
        if self.net_qty == 0 || !mark.is_positive() {
            return 0.0;
        }
        (mark.to_inr() - self.avg_entry_price.to_inr()) * (self.net_qty as f64)
    }

    pub fn apply_fill(
        &mut self,
        side: Side,
        qty: i64,
        price: FixedPrice,
        fees: f64,
        slippage: f64,
    ) -> f64 {
        let signed = if side == Side::Buy { qty } else { -qty };
        let prev = self.net_qty;
        let mut realized_delta = 0.0;

        if prev == 0 {
            self.net_qty = signed;
            self.avg_entry_price = price;
        } else if (prev > 0 && signed > 0) || (prev < 0 && signed < 0) {
            let total_abs = (prev.abs() + signed.abs()) as i128;
            let num = (prev.abs() as i128) * (self.avg_entry_price.0 as i128)
                + (signed.abs() as i128) * (price.0 as i128);
            self.avg_entry_price = FixedPrice((num / total_abs) as i64);
            self.net_qty = prev + signed;
        } else {
            let closing = prev.abs().min(signed.abs()) as f64;
            let dir = if prev > 0 { 1.0 } else { -1.0 };
            realized_delta = (price.to_inr() - self.avg_entry_price.to_inr()) * closing * dir;
            self.realized_pnl += realized_delta;
            let new_qty = prev + signed;
            self.net_qty = new_qty;
            if new_qty == 0 {
                self.avg_entry_price = FixedPrice::ZERO;
            } else if (prev > 0 && new_qty < 0) || (prev < 0 && new_qty > 0) {
                self.avg_entry_price = price;
            }
        }
        self.total_fees += fees;
        self.total_slippage += slippage;
        self.fills_count += 1;
        realized_delta
    }
}

#[derive(Debug, Clone)]
pub struct BookLedger {
    pub name: String,
    pub initial_capital: f64,
    pub realized_gross_pnl: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub peak_equity: f64,
    pub fills_count: u64,
    pub positions: BTreeMap<String, Position>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BookSummary {
    pub initial_capital: f64,
    pub equity: f64,
    pub gross_pnl: f64,
    pub realized_gross_pnl: f64,
    pub unrealized_pnl: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub net_pnl: f64,
    pub net_pnl_pct: f64,
    pub peak_equity: f64,
    pub drawdown_pct: f64,
    pub fills_count: u64,
    pub open_positions: usize,
}

fn r2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn r3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

pub struct StateCache {
    pub instruments: InstrumentRegistry,
    pub books: BTreeMap<String, BookLedger>,
    pub latest_ticks: HashMap<String, TickEvent>,
    pub bars: HashMap<(String, i64), VecDeque<BarEvent>>,
    pub option_chains: HashMap<(String, String), OptionChainSnapshotEvent>,
    pub orders: BTreeMap<String, Order>,
    pub fills: Vec<FillEvent>,
    pub last_market_ts_ns: i64,
    max_bars: usize,
}

impl StateCache {
    pub fn new(instruments: InstrumentRegistry, book_capitals: BTreeMap<String, f64>) -> Self {
        let mut books = BTreeMap::new();
        for (name, cap) in book_capitals {
            books.insert(
                name.clone(),
                BookLedger {
                    name,
                    initial_capital: cap,
                    realized_gross_pnl: 0.0,
                    total_fees: 0.0,
                    total_slippage: 0.0,
                    peak_equity: cap,
                    fills_count: 0,
                    positions: BTreeMap::new(),
                },
            );
        }
        Self {
            instruments,
            books,
            latest_ticks: HashMap::new(),
            bars: HashMap::new(),
            option_chains: HashMap::new(),
            orders: BTreeMap::new(),
            fills: Vec::new(),
            last_market_ts_ns: 0,
            max_bars: 500,
        }
    }

    pub fn on_tick(&mut self, tick: TickEvent) {
        if tick.ts_event_ns > self.last_market_ts_ns {
            self.last_market_ts_ns = tick.ts_event_ns;
        }
        self.latest_ticks.insert(tick.instrument_id.clone(), tick);
        self.refresh_peaks();
    }

    pub fn on_bar(&mut self, bar: BarEvent) {
        if bar.ts_close_ns > self.last_market_ts_ns {
            self.last_market_ts_ns = bar.ts_close_ns;
        }
        let key = (bar.instrument_id.clone(), bar.interval_sec);
        let q = self.bars.entry(key).or_default();
        if q.len() >= self.max_bars {
            q.pop_front();
        }
        q.push_back(bar);
        self.refresh_peaks();
    }

    pub fn on_option_chain(&mut self, snap: OptionChainSnapshotEvent) {
        if snap.ts_event_ns > self.last_market_ts_ns {
            self.last_market_ts_ns = snap.ts_event_ns;
        }
        self.option_chains
            .insert((snap.underlying.to_uppercase(), snap.expiry.clone()), snap);
    }

    pub fn upsert_order(&mut self, order: Order) {
        self.orders.insert(order.client_order_id.clone(), order);
    }

    pub fn active_orders(&self, book: Option<&str>) -> Vec<Order> {
        self.orders
            .values()
            .filter(|o| o.is_active() && book.map(|b| o.book == b).unwrap_or(true))
            .cloned()
            .collect()
    }

    pub fn on_fill(&mut self, fill: FillEvent) {
        if let Some(ledger) = self.books.get_mut(&fill.book) {
            let pos = ledger
                .positions
                .entry(fill.instrument_id.clone())
                .or_insert_with(|| Position::new(&fill.book, &fill.instrument_id));
            let realized = pos.apply_fill(fill.side, fill.qty, fill.price, fill.fees, fill.slippage);
            ledger.realized_gross_pnl += realized;
            ledger.total_fees += fill.fees;
            ledger.total_slippage += fill.slippage;
            ledger.fills_count += 1;
        }
        self.fills.push(fill);
        self.refresh_peaks();
    }

    pub fn mark_price(&self, instrument_id: &str) -> FixedPrice {
        self.mark_with_timestamp(instrument_id).0
    }

    pub fn mark_timestamp_ns(&self, instrument_id: &str) -> i64 {
        self.mark_with_timestamp(instrument_id).1
    }

    pub fn mark_with_timestamp(&self, instrument_id: &str) -> (FixedPrice, i64) {
        let tick = self.latest_ticks.get(instrument_id).filter(|t| t.ltp.is_positive());
        let bar = self.bars.get(&(instrument_id.to_string(), 60))
            .and_then(|q| q.back()).filter(|b| b.close.is_positive());
        match (tick, bar) {
            (Some(t), Some(b)) if b.ts_close_ns > t.ts_event_ns => (b.close,b.ts_close_ns),
            (Some(t), _) => (t.ltp,t.ts_event_ns),
            (_, Some(b)) => (b.close,b.ts_close_ns),
            _ => (FixedPrice::ZERO,0),
        }
    }

    pub fn position(&self, book: &str, instrument_id: &str) -> Position {
        self.books
            .get(book)
            .and_then(|b| b.positions.get(instrument_id))
            .cloned()
            .unwrap_or_else(|| Position::new(book, instrument_id))
    }

    pub fn open_positions(&self, book: Option<&str>) -> Vec<Position> {
        let mut out = Vec::new();
        for (bname, ledger) in &self.books {
            if let Some(target) = book {
                if bname != target {
                    continue;
                }
            }
            for pos in ledger.positions.values() {
                if pos.net_qty != 0 {
                    out.push(pos.clone());
                }
            }
        }
        out
    }

    pub fn book_unrealized_pnl(&self, book: &str) -> f64 {
        let Some(ledger) = self.books.get(book) else {
            return 0.0;
        };
        let mut sum = 0.0;
        for pos in ledger.positions.values() {
            if pos.net_qty != 0 {
                let mp = self.mark_price(&pos.instrument_id);
                if mp.is_positive() {
                    sum += pos.unrealized_pnl(mp);
                }
            }
        }
        sum
    }

    pub fn book_net_pnl(&self, book: &str) -> f64 {
        let Some(ledger) = self.books.get(book) else {
            return 0.0;
        };
        ledger.realized_gross_pnl + self.book_unrealized_pnl(book) - ledger.total_fees
    }

    pub fn book_equity(&self, book: &str) -> f64 {
        let Some(ledger) = self.books.get(book) else {
            return 0.0;
        };
        ledger.initial_capital + self.book_net_pnl(book)
    }

    pub fn book_daily_pnl_pct(&self, book: &str) -> f64 {
        let Some(ledger) = self.books.get(book) else {
            return 0.0;
        };
        if ledger.initial_capital <= 0.0 {
            return 0.0;
        }
        self.book_net_pnl(book) / ledger.initial_capital * 100.0
    }

    pub fn book_drawdown_pct(&self, book: &str) -> f64 {
        let Some(ledger) = self.books.get(book) else {
            return 0.0;
        };
        if ledger.peak_equity <= 0.0 {
            return 0.0;
        }
        let eq = self.book_equity(book);
        ((ledger.peak_equity - eq).max(0.0) / ledger.peak_equity) * 100.0
    }

    fn refresh_peaks(&mut self) {
        let names: Vec<String> = self.books.keys().cloned().collect();
        for name in names {
            let eq = self.book_equity(&name);
            if let Some(ledger) = self.books.get_mut(&name) {
                if eq > ledger.peak_equity {
                    ledger.peak_equity = eq;
                }
            }
        }
    }

    pub fn summary(&self) -> BTreeMap<String, BookSummary> {
        let mut out = BTreeMap::new();
        for (name, ledger) in &self.books {
            let unreal = self.book_unrealized_pnl(name);
            let gross = ledger.realized_gross_pnl + unreal;
            let net = gross - ledger.total_fees;
            out.insert(
                name.clone(),
                BookSummary {
                    initial_capital: ledger.initial_capital,
                    equity: r2(ledger.initial_capital + net),
                    gross_pnl: r2(gross),
                    realized_gross_pnl: r2(ledger.realized_gross_pnl),
                    unrealized_pnl: r2(unreal),
                    total_fees: r2(ledger.total_fees),
                    total_slippage: r2(ledger.total_slippage),
                    net_pnl: r2(net),
                    net_pnl_pct: r3((net / ledger.initial_capital) * 100.0),
                    peak_equity: r2(ledger.peak_equity),
                    drawdown_pct: r3(self.book_drawdown_pct(name)),
                    fills_count: ledger.fills_count,
                    open_positions: self.open_positions(Some(name)).len(),
                },
            );
        }
        out
    }
}
