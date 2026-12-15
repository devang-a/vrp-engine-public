//! Strongly-typed immutable Events and Commands serialized to the deterministic WAL.

use crate::instruments::Side;
use crate::money::FixedPrice;
use crate::orders::OrderType;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickEvent {
    pub ts_event_ns: i64,
    pub instrument_id: String,
    pub ltp: FixedPrice,
    pub bid: FixedPrice,
    pub ask: FixedPrice,
    pub bid_qty: i64,
    pub ask_qty: i64,
    pub volume: i64,
    pub oi: i64,
    pub iv: Option<f64>,
    pub delta: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BarEvent {
    pub ts_open_ns: i64,
    pub ts_close_ns: i64,
    pub instrument_id: String,
    pub interval_sec: i64,
    pub open: FixedPrice,
    pub high: FixedPrice,
    pub low: FixedPrice,
    pub close: FixedPrice,
    pub volume: i64,
    pub vwap: FixedPrice,
    pub oi: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptionStrikeQuote {
    pub strike: FixedPrice,
    pub call_id: Option<String>,
    pub put_id: Option<String>,
    pub call_ltp: FixedPrice,
    pub put_ltp: FixedPrice,
    pub call_iv: f64,
    pub put_iv: f64,
    pub call_delta: f64,
    pub put_delta: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptionChainSnapshotEvent {
    pub ts_event_ns: i64,
    pub underlying: String,
    pub expiry: String,
    pub spot_price: FixedPrice,
    pub strikes: Vec<OptionStrikeQuote>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntentCommand {
    pub ts_ns: i64,
    pub strategy_id: String,
    pub instrument_id: String,
    pub side: Side,
    pub qty: i64,
    pub order_type: OrderType,
    pub limit_price: FixedPrice, // ZERO => RiskEngine computes protected marketable LIMIT
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<FixedPrice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_loss_price: Option<FixedPrice>,
    pub reduce_only: bool,
    pub has_protective_hedge: bool,
    pub is_emergency_flatten: bool,
    pub basket_id: Option<String>,
    pub tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BasketIntentCommand {
    pub ts_ns: i64,
    pub strategy_id: String,
    pub basket_id: String,
    pub legs: Vec<OrderIntentCommand>,
    pub tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FillEvent {
    pub ts_ns: i64,
    pub fill_id: String,
    pub client_order_id: String,
    pub broker_order_id: String,
    pub strategy_id: String,
    pub book: String,
    pub instrument_id: String,
    pub side: Side,
    pub qty: i64,
    pub price: FixedPrice,
    pub fees: f64,
    pub slippage: f64,
    pub reference_price: FixedPrice,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", content = "payload")]
pub enum KernelEvent {
    Timer { ts_ns: i64 },
    Tick(TickEvent),
    Bar(BarEvent),
    OptionChain(OptionChainSnapshotEvent),
    OrderIntent(OrderIntentCommand),
    BasketIntent(BasketIntentCommand),
    RiskDecision {
        ts_ns: i64,
        client_order_id: String,
        instrument_id: String,
        approved: bool,
        reason: String,
        approved_limit_price: FixedPrice,
    },
    OrderAccepted {
        ts_ns: i64,
        client_order_id: String,
        broker_order_id: String,
        instrument_id: String,
        limit_price: FixedPrice,
    },
    OrderCancelled {
        ts_ns: i64,
        client_order_id: String,
        broker_order_id: String,
        instrument_id: String,
        reason: String,
    },
    Fill(FillEvent),
    FlattenAll {
        ts_ns: i64,
        reason: String,
        book: Option<String>,
    },
    KillSwitchTriggered {
        ts_ns: i64,
        scope: String,
        reason: String,
    },
    ReconcileMismatch {
        ts_ns: i64,
        consecutive_count: usize,
        diffs: BTreeMap<String, (i64, i64)>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEntry {
    pub seq_id: u64,
    pub ts_init_ns: i64,
    pub event: KernelEvent,
}
