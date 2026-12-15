//! Durable, single-writer Broker ACK Write-Ahead Log (WAL) for live/dry-run broker execution.
//!
//! Hard safety & durability invariants:
//! - Distinct SQLite `PRAGMA application_id = 0x44415442` ("DATB", separate from paper-session
//!   `0x44415452` "DATR" so automated paper-WAL pruning can never touch a broker execution WAL).
//! - FULL-synchronous WAL (`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;`), exclusive
//!   single-writer advisory lock (`O_NOFOLLOW` + `0o600` on Unix), `PRAGMA user_version = 1`,
//!   and strict SHA-256 hash chain over integer fixed-point JSON (rejecting floats identically
//!   across Rust and Python).
//! - Commit-before-send semantics: `PlaceDispatched` / `ModifyDispatched` / `CancelDispatched`
//!   must be committed BEFORE hitting the broker wire so crashes leave an explicit
//!   `DISPATCHED_UNCERTAIN` order that blocks new entries until reconciled against the broker.
//! - Separate `trade_filled_qty` and `reconciled_filled_qty` watermarks so late-arriving
//!   `BROKER_FILL` rows never double-count fills already observed via `BROKER_ORDER_RECONCILED`.

use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::time::Duration;

pub const BROKER_WAL_APPLICATION_ID: i64 = 0x4441_5442; // "DATB"
pub const BROKER_WAL_USER_VERSION: i64 = 1;

const ALLOWED_RESOLVED_STATUSES: [&str; 5] = [
    "OPEN",
    "PARTIALLY_FILLED",
    "FILLED",
    "CANCELLED",
    "REJECTED",
];

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn reject_floats(v: &Value) -> Result<(), String> {
    match v {
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                Ok(())
            } else {
                Err("Broker WAL payloads must use integer scaled prices, never floats".into())
            }
        }
        Value::Object(o) => {
            for val in o.values() {
                reject_floats(val)?;
            }
            Ok(())
        }
        Value::Array(a) => {
            for item in a {
                reject_floats(item)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn is_sorted(v: &Value) -> bool {
    match v {
        Value::Object(o) => {
            let mut prev: Option<&str> = None;
            for (k, val) in o {
                if let Some(p) = prev {
                    if p > k.as_str() {
                        return false;
                    }
                }
                if !is_sorted(val) {
                    return false;
                }
                prev = Some(k.as_str());
            }
            true
        }
        Value::Array(a) => a.iter().all(is_sorted),
        _ => true,
    }
}

fn sorted_value(v: Value) -> Value {
    if is_sorted(&v) {
        return v;
    }
    match v {
        Value::Object(o) => Value::Object(
            o.into_iter()
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .map(|(k, val)| (k, sorted_value(val)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.into_iter().map(sorted_value).collect()),
        other => other,
    }
}

fn canonical_json<T: Serialize>(v: &T) -> Result<String, String> {
    let val =
        serde_json::to_value(v).map_err(|_| "Non-serializable broker WAL value".to_string())?;
    reject_floats(&val)?;
    serde_json::to_string(&sorted_value(val))
        .map_err(|_| "Failed to serialize canonical broker WAL JSON".to_string())
}

fn sql_err(e: rusqlite::Error) -> String {
    format!("Broker WAL database error: {e}")
}

fn valid_id(s: &str, max_len: usize) -> bool {
    !s.is_empty()
        && s.len() <= max_len
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:/@".contains(&b))
}

fn valid_digest(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn normalize_opt_str(s: &Option<String>) -> Option<String> {
    s.as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string)
}

fn open_lock_file(lock_path: &Path) -> Result<File, String> {
    if let Ok(meta) = std::fs::symlink_metadata(lock_path) {
        if meta.file_type().is_symlink() {
            return Err("Refusing to open symlinked broker WAL lock file".into());
        }
    }
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
        #[cfg(target_os = "macos")]
        opts.custom_flags(0x0100); // O_NOFOLLOW on macOS
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        opts.custom_flags(0x20000); // O_NOFOLLOW on Linux x86_64
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        opts.custom_flags(0x10000); // O_NOFOLLOW on Linux aarch64
    }
    opts.open(lock_path)
        .map_err(|_| "Cannot open broker WAL lock".to_string())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerWalSpec {
    pub version: u32,
    pub session_id: String,
    pub venue: String,
    pub execution_mode: String,
    pub policy_sha256: String,
    pub trade_date: String,
}

impl BrokerWalSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err(format!("Unsupported broker WAL version: {}", self.version));
        }
        if !valid_id(&self.session_id, 128) {
            return Err("Invalid broker WAL session_id".into());
        }
        if self.venue != "kotak_neo_api_v2" {
            return Err(format!("Unsupported broker WAL venue: {}", self.venue));
        }
        if self.execution_mode != "dry_run" && self.execution_mode != "live" {
            return Err(format!(
                "Invalid broker WAL execution_mode: {}",
                self.execution_mode
            ));
        }
        if !valid_digest(&self.policy_sha256) {
            return Err("Invalid broker WAL policy_sha256".into());
        }
        if self.trade_date.len() != 10 || crate::clock::parse_ymd(&self.trade_date).is_none() {
            return Err(format!("Invalid broker WAL trade_date: {}", self.trade_date));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BrokerEventKind {
    PlaceDispatched,
    PlaceDryRunBlocked,
    PlaceAck,
    PlaceRejected,
    PlaceTransportUncertain,
    ModifyDispatched,
    ModifyAck,
    ModifyRejected,
    ModifyTransportUncertain,
    CancelDispatched,
    CancelAck,
    CancelRejected,
    CancelTransportUncertain,
    BrokerOrderReconciled,
    BrokerFill,
    ReconcileSnapshot,
    VenueHalted,
}

impl BrokerEventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PlaceDispatched => "PLACE_DISPATCHED",
            Self::PlaceDryRunBlocked => "PLACE_DRY_RUN_BLOCKED",
            Self::PlaceAck => "PLACE_ACK",
            Self::PlaceRejected => "PLACE_REJECTED",
            Self::PlaceTransportUncertain => "PLACE_TRANSPORT_UNCERTAIN",
            Self::ModifyDispatched => "MODIFY_DISPATCHED",
            Self::ModifyAck => "MODIFY_ACK",
            Self::ModifyRejected => "MODIFY_REJECTED",
            Self::ModifyTransportUncertain => "MODIFY_TRANSPORT_UNCERTAIN",
            Self::CancelDispatched => "CANCEL_DISPATCHED",
            Self::CancelAck => "CANCEL_ACK",
            Self::CancelRejected => "CANCEL_REJECTED",
            Self::CancelTransportUncertain => "CANCEL_TRANSPORT_UNCERTAIN",
            Self::BrokerOrderReconciled => "BROKER_ORDER_RECONCILED",
            Self::BrokerFill => "BROKER_FILL",
            Self::ReconcileSnapshot => "RECONCILE_SNAPSHOT",
            Self::VenueHalted => "VENUE_HALTED",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "PLACE_DISPATCHED" => Ok(Self::PlaceDispatched),
            "PLACE_DRY_RUN_BLOCKED" => Ok(Self::PlaceDryRunBlocked),
            "PLACE_ACK" => Ok(Self::PlaceAck),
            "PLACE_REJECTED" => Ok(Self::PlaceRejected),
            "PLACE_TRANSPORT_UNCERTAIN" => Ok(Self::PlaceTransportUncertain),
            "MODIFY_DISPATCHED" => Ok(Self::ModifyDispatched),
            "MODIFY_ACK" => Ok(Self::ModifyAck),
            "MODIFY_REJECTED" => Ok(Self::ModifyRejected),
            "MODIFY_TRANSPORT_UNCERTAIN" => Ok(Self::ModifyTransportUncertain),
            "CANCEL_DISPATCHED" => Ok(Self::CancelDispatched),
            "CANCEL_ACK" => Ok(Self::CancelAck),
            "CANCEL_REJECTED" => Ok(Self::CancelRejected),
            "CANCEL_TRANSPORT_UNCERTAIN" => Ok(Self::CancelTransportUncertain),
            "BROKER_ORDER_RECONCILED" => Ok(Self::BrokerOrderReconciled),
            "BROKER_FILL" => Ok(Self::BrokerFill),
            "RECONCILE_SNAPSHOT" => Ok(Self::ReconcileSnapshot),
            "VENUE_HALTED" => Ok(Self::VenueHalted),
            other => Err(format!("Unknown broker WAL event kind: {other}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerWalEvent {
    pub event_id: String,
    pub ts_ns: i64,
    pub kind: BrokerEventKind,
    pub client_order_id: String,
    pub broker_order_id: Option<String>,
    pub payload: Value,
}

#[derive(Serialize)]
struct BrokerRowHashInput<'a> {
    broker_order_id: &'a Option<String>,
    client_order_id: &'a str,
    event_id: &'a str,
    kind: &'a str,
    payload: &'a str,
    previous: &'a str,
    seq: u64,
    ts_ns: i64,
}

fn compute_broker_row_hash(
    previous: &str,
    seq: u64,
    event_id: &str,
    ts_ns: i64,
    kind: &str,
    client_order_id: &str,
    broker_order_id: &Option<String>,
    payload_json: &str,
) -> Result<String, String> {
    let serialized = serde_json::to_string(&BrokerRowHashInput {
        broker_order_id,
        client_order_id,
        event_id,
        kind,
        payload: payload_json,
        previous,
        seq,
        ts_ns,
    })
    .map_err(|_| "Failed to serialize broker WAL row hash input".to_string())?;
    Ok(sha256_hex(serialized.as_bytes()))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerOrderSnapshot {
    pub client_order_id: String,
    pub idempotency_tag: String,
    pub broker_order_id: Option<String>,
    pub instrument_id: String,
    pub kotak_segment: String,
    pub kotak_symbol: String,
    pub side: String,
    pub initial_qty: i64,
    pub qty: i64,
    pub filled_qty: i64,
    pub trade_filled_qty: i64,
    pub reconciled_filled_qty: i64,
    pub initial_limit_price_scaled: i64,
    pub limit_price_scaled: i64,
    pub product: String,
    pub reduce_only: bool,
    pub has_protective_hedge: bool,
    pub basket_id: Option<String>,
    pub status: String,
    pub uncertain_op: Option<String>,
    pub last_ts_ns: i64,
    pub last_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerWalSummary {
    pub spec: BrokerWalSpec,
    pub spec_hash: String,
    pub last_seq: u64,
    pub head_hash: String,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub orders_total: usize,
    pub active_orders: usize,
    pub uncertain_orders: Vec<String>,
    pub fills_total: usize,
    pub net_positions: BTreeMap<String, i64>,
    pub orders: BTreeMap<String, BrokerOrderSnapshot>,
}

#[derive(Default)]
struct StateBuilder {
    orders: BTreeMap<String, BrokerOrderSnapshot>,
    uncertain_ops: BTreeMap<String, BTreeSet<String>>,
    seen_trade_ids: BTreeSet<String>,
    fills_total: usize,
    net_positions: BTreeMap<String, i64>,
    halted: bool,
    halt_reason: Option<String>,
}

impl StateBuilder {
    fn sync_uncertain_op(&mut self, client_order_id: &str) {
        if let Some(ord) = self.orders.get_mut(client_order_id) {
            ord.uncertain_op = self
                .uncertain_ops
                .get(client_order_id)
                .and_then(|s| s.iter().next().cloned());
        }
    }

    fn apply_position_delta(&mut self, instrument_id: &str, side: &str, delta: i64) {
        if delta <= 0 {
            return;
        }
        let signed = if side == "BUY" { delta } else { -delta };
        let pos = self
            .net_positions
            .entry(instrument_id.to_string())
            .or_insert(0);
        *pos += signed;
        if *pos == 0 {
            self.net_positions.remove(instrument_id);
        }
    }

    fn apply(
        &mut self,
        ts_ns: i64,
        kind: &BrokerEventKind,
        client_order_id: &str,
        broker_order_id: &Option<String>,
        payload: &Value,
    ) -> Result<(), String> {
        let obj = payload
            .as_object()
            .ok_or_else(|| format!("Broker WAL payload for {kind:?} must be a JSON object"))?;

        let req_str = |k: &str| -> Result<String, String> {
            match obj.get(k) {
                Some(Value::String(s)) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        Err(format!("Broker WAL field '{k}' must be non-empty string"))
                    } else {
                        Ok(trimmed.to_string())
                    }
                }
                _ => Err(format!("Broker WAL field '{k}' must be a string")),
            }
        };
        let opt_str = |k: &str| -> Result<Option<String>, String> {
            match obj.get(k) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(trimmed.to_string()))
                    }
                }
                _ => Err(format!("Broker WAL optional field '{k}' must be a string or null")),
            }
        };
        let req_i64 = |k: &str| -> Result<i64, String> {
            match obj.get(k) {
                Some(Value::Number(n)) => n
                    .as_i64()
                    .ok_or_else(|| format!("Broker WAL field '{k}' must be a 64-bit integer")),
                _ => Err(format!("Broker WAL field '{k}' must be an integer")),
            }
        };
        let opt_i64 = |k: &str| -> Result<Option<i64>, String> {
            match obj.get(k) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Number(n)) => n
                    .as_i64()
                    .map(Some)
                    .ok_or_else(|| format!("Broker WAL field '{k}' must be a 64-bit integer")),
                _ => Err(format!("Broker WAL optional field '{k}' must be an integer or null")),
            }
        };
        let opt_bool = |k: &str| -> Result<bool, String> {
            match obj.get(k) {
                None => Ok(false),
                Some(Value::Bool(b)) => Ok(*b),
                _ => Err(format!("Broker WAL field '{k}' must be a boolean")),
            }
        };

        let clean_bid = normalize_opt_str(broker_order_id);

        match kind {
            BrokerEventKind::PlaceDispatched => {
                if self.orders.contains_key(client_order_id) {
                    return Err(format!(
                        "Duplicate PLACE_DISPATCHED for client_order_id={client_order_id}"
                    ));
                }
                let side = req_str("side")?;
                if side != "BUY" && side != "SELL" {
                    return Err(format!("Invalid PLACE_DISPATCHED side: {side}"));
                }
                let qty = req_i64("qty")?;
                if qty <= 0 {
                    return Err(format!("Invalid PLACE_DISPATCHED qty: {qty}"));
                }
                let limit_px = req_i64("limit_price_scaled")?;
                if limit_px <= 0 {
                    return Err(format!(
                        "Invalid PLACE_DISPATCHED limit_price_scaled: {limit_px}"
                    ));
                }
                let inst_id = req_str("instrument_id")?;
                let idempotency_tag = opt_str("idempotency_tag")?.unwrap_or_default();
                let kotak_segment = opt_str("kotak_segment")?.unwrap_or_default();
                let kotak_symbol = opt_str("kotak_symbol")?.unwrap_or_default();
                let product = opt_str("product")?.unwrap_or_default();
                let reduce_only = opt_bool("reduce_only")?;
                let has_protective_hedge = opt_bool("has_protective_hedge")?;
                let basket_id = opt_str("basket_id")?;

                self.orders.insert(
                    client_order_id.to_string(),
                    BrokerOrderSnapshot {
                        client_order_id: client_order_id.to_string(),
                        idempotency_tag,
                        broker_order_id: clean_bid,
                        instrument_id: inst_id,
                        kotak_segment,
                        kotak_symbol,
                        side,
                        initial_qty: qty,
                        qty,
                        filled_qty: 0,
                        trade_filled_qty: 0,
                        reconciled_filled_qty: 0,
                        initial_limit_price_scaled: limit_px,
                        limit_price_scaled: limit_px,
                        product,
                        reduce_only,
                        has_protective_hedge,
                        basket_id,
                        status: "DISPATCHED_UNCERTAIN".into(),
                        uncertain_op: Some("PLACE".into()),
                        last_ts_ns: ts_ns,
                        last_reason: None,
                    },
                );
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("PLACE".into());
            }
            BrokerEventKind::PlaceDryRunBlocked => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("PLACE_DRY_RUN_BLOCKED without PLACE_DISPATCHED: {client_order_id}")
                })?;
                ord.status = "DRY_RUN_BLOCKED".into();
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops.remove(client_order_id);
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::PlaceAck => {
                let oid = clean_bid
                    .or(opt_str("broker_order_id")?)
                    .ok_or_else(|| format!("PLACE_ACK missing broker_order_id: {client_order_id}"))?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("PLACE_ACK without PLACE_DISPATCHED: {client_order_id}")
                })?;
                ord.broker_order_id = Some(oid);
                ord.status = "OPEN".into();
                ord.last_ts_ns = ts_ns;
                ord.last_reason = None;
                if let Some(ops) = self.uncertain_ops.get_mut(client_order_id) {
                    ops.remove("PLACE");
                }
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::PlaceRejected => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("PLACE_REJECTED without PLACE_DISPATCHED: {client_order_id}")
                })?;
                if clean_bid.is_some() {
                    ord.broker_order_id = clean_bid;
                }
                ord.status = "REJECTED".into();
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops.remove(client_order_id);
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::PlaceTransportUncertain => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("PLACE_TRANSPORT_UNCERTAIN without PLACE_DISPATCHED: {client_order_id}")
                })?;
                ord.status = "DISPATCHED_UNCERTAIN".into();
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("PLACE".into());
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::ModifyDispatched => {
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("MODIFY_DISPATCHED for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("MODIFY".into());
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::ModifyAck => {
                let new_px = opt_i64("new_limit_price_scaled")?.unwrap_or(0);
                let new_qty = opt_i64("new_qty")?.unwrap_or(0);
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("MODIFY_ACK for unknown order: {client_order_id}")
                })?;
                if new_px > 0 {
                    ord.limit_price_scaled = new_px;
                }
                if new_qty > 0 {
                    if new_qty < ord.filled_qty {
                        return Err(format!(
                            "MODIFY_ACK new_qty={new_qty} < filled_qty={}",
                            ord.filled_qty
                        ));
                    }
                    ord.qty = new_qty;
                }
                ord.last_ts_ns = ts_ns;
                if let Some(ops) = self.uncertain_ops.get_mut(client_order_id) {
                    ops.remove("MODIFY");
                }
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::ModifyRejected => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("MODIFY_REJECTED for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                if let Some(ops) = self.uncertain_ops.get_mut(client_order_id) {
                    ops.remove("MODIFY");
                }
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::ModifyTransportUncertain => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("MODIFY_TRANSPORT_UNCERTAIN for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("MODIFY".into());
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::CancelDispatched => {
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("CANCEL_DISPATCHED for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("CANCEL".into());
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::CancelAck => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("CANCEL_ACK for unknown order: {client_order_id}")
                })?;
                ord.status = "CANCELLED".into();
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops.remove(client_order_id);
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::CancelRejected => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("CANCEL_REJECTED for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                if let Some(ops) = self.uncertain_ops.get_mut(client_order_id) {
                    ops.remove("CANCEL");
                }
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::CancelTransportUncertain => {
                let reason = opt_str("reason")?;
                let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                    format!("CANCEL_TRANSPORT_UNCERTAIN for unknown order: {client_order_id}")
                })?;
                ord.last_ts_ns = ts_ns;
                ord.last_reason = reason;
                self.uncertain_ops
                    .entry(client_order_id.to_string())
                    .or_default()
                    .insert("CANCEL".into());
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::BrokerOrderReconciled => {
                let resolved = req_str("resolved_status")?;
                if !ALLOWED_RESOLVED_STATUSES.contains(&resolved.as_str()) {
                    return Err(format!(
                        "BROKER_ORDER_RECONCILED invalid resolved_status={resolved}"
                    ));
                }
                let reported_qty = opt_i64("qty")?;
                let reported_filled = opt_i64("filled_qty")?.unwrap_or(0);
                if reported_filled < 0 {
                    return Err(format!(
                        "BROKER_ORDER_RECONCILED negative filled_qty={reported_filled}"
                    ));
                }
                let reported_px = opt_i64("limit_price_scaled")?.unwrap_or(0);
                let payload_oid = opt_str("broker_order_id")?;
                let reason = opt_str("reason")?;

                let (inst_id, side, delta) = {
                    let ord = self.orders.get_mut(client_order_id).ok_or_else(|| {
                        format!("BROKER_ORDER_RECONCILED for unknown order: {client_order_id}")
                    })?;
                    if let Some(rq) = reported_qty {
                        if rq <= 0 || rq < ord.filled_qty {
                            return Err(format!(
                                "BROKER_ORDER_RECONCILED invalid qty={rq} (filled={})",
                                ord.filled_qty
                            ));
                        }
                        ord.qty = rq;
                    }
                    if reported_filled > ord.qty {
                        return Err(format!(
                            "BROKER_ORDER_RECONCILED overfill on {client_order_id}: {reported_filled} > {}",
                            ord.qty
                        ));
                    }
                    if let Some(oid) = clean_bid.or(payload_oid) {
                        ord.broker_order_id = Some(oid);
                    }
                    let prev_effective = ord.filled_qty;
                    if reported_filled > ord.reconciled_filled_qty {
                        ord.reconciled_filled_qty = reported_filled;
                    }
                    let new_effective = ord.trade_filled_qty.max(ord.reconciled_filled_qty);
                    ord.filled_qty = new_effective;
                    if reported_px > 0 {
                        ord.limit_price_scaled = reported_px;
                    }
                    ord.status = resolved;
                    ord.last_ts_ns = ts_ns;
                    ord.last_reason = reason;
                    (
                        ord.instrument_id.clone(),
                        ord.side.clone(),
                        new_effective - prev_effective,
                    )
                };
                self.apply_position_delta(&inst_id, &side, delta);
                self.uncertain_ops.remove(client_order_id);
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::BrokerFill => {
                let trade_id = req_str("trade_id")?;
                let fill_qty = req_i64("fill_qty")?;
                if fill_qty <= 0 {
                    return Err(format!("BROKER_FILL non-positive fill_qty={fill_qty}"));
                }
                if !self.orders.contains_key(client_order_id) {
                    return Err(format!("BROKER_FILL for unknown order: {client_order_id}"));
                }
                if !self.seen_trade_ids.insert(trade_id) {
                    return Ok(());
                }
                let (inst_id, side, delta, clear_all_uncertain, clear_place) = {
                    let ord = self.orders.get_mut(client_order_id).unwrap();
                    let next_trade_filled = ord.trade_filled_qty.saturating_add(fill_qty);
                    if next_trade_filled > ord.qty {
                        return Err(format!(
                            "BROKER_FILL overfill on {client_order_id}: {} + {} > {}",
                            ord.trade_filled_qty, fill_qty, ord.qty
                        ));
                    }
                    let prev_effective = ord.filled_qty;
                    ord.trade_filled_qty = next_trade_filled;
                    let new_effective = ord.trade_filled_qty.max(ord.reconciled_filled_qty);
                    ord.filled_qty = new_effective;
                    let mut clear_all = false;
                    let mut clear_p = false;
                    if ord.filled_qty == ord.qty {
                        ord.status = "FILLED".into();
                        clear_all = true;
                    } else if ord.status == "OPEN" || ord.status == "DISPATCHED_UNCERTAIN" {
                        ord.status = "PARTIALLY_FILLED".into();
                        clear_p = true;
                    }
                    if clean_bid.is_some() && ord.broker_order_id.is_none() {
                        ord.broker_order_id = clean_bid;
                    }
                    ord.last_ts_ns = ts_ns;
                    (
                        ord.instrument_id.clone(),
                        ord.side.clone(),
                        new_effective - prev_effective,
                        clear_all,
                        clear_p,
                    )
                };
                self.apply_position_delta(&inst_id, &side, delta);
                self.fills_total += 1;
                if clear_all_uncertain {
                    self.uncertain_ops.remove(client_order_id);
                } else if clear_place {
                    if let Some(ops) = self.uncertain_ops.get_mut(client_order_id) {
                        ops.remove("PLACE");
                    }
                }
                self.sync_uncertain_op(client_order_id);
            }
            BrokerEventKind::ReconcileSnapshot => {}
            BrokerEventKind::VenueHalted => {
                self.halted = true;
                self.halt_reason = opt_str("reason")?;
            }
        }
        Ok(())
    }

    fn finish(
        self,
        spec: BrokerWalSpec,
        spec_hash: String,
        last_seq: u64,
        head_hash: String,
    ) -> BrokerWalSummary {
        let uncertain_orders: Vec<String> = self
            .orders
            .values()
            .filter(|o| o.uncertain_op.is_some() || o.status == "DISPATCHED_UNCERTAIN")
            .map(|o| o.client_order_id.clone())
            .collect();
        let active_orders = self
            .orders
            .values()
            .filter(|o| {
                matches!(
                    o.status.as_str(),
                    "OPEN" | "PARTIALLY_FILLED" | "DISPATCHED_UNCERTAIN"
                )
            })
            .count();
        BrokerWalSummary {
            spec,
            spec_hash,
            last_seq,
            head_hash,
            halted: self.halted,
            halt_reason: self.halt_reason,
            orders_total: self.orders.len(),
            active_orders,
            uncertain_orders,
            fills_total: self.fills_total,
            net_positions: self.net_positions,
            orders: self.orders,
        }
    }
}

pub struct BrokerAckJournal {
    connection: Connection,
    _lock: File,
    spec: BrokerWalSpec,
    spec_hash: String,
    seq: u64,
    head: String,
    state: StateBuilder,
    poisoned: bool,
}

impl BrokerAckJournal {
    pub fn open(path: &Path, spec: BrokerWalSpec) -> Result<Self, String> {
        spec.validate()?;
        let lock = open_lock_file(&path.with_extension("lock"))?;
        lock.try_lock()
            .map_err(|_| "Broker WAL lock unavailable; only one writer is allowed")?;

        let mut connection = Connection::open(path).map_err(sql_err)?;
        connection.busy_timeout(Duration::ZERO).map_err(sql_err)?;
        let application: i64 = connection
            .query_row("PRAGMA application_id", [], |r| r.get(0))
            .map_err(sql_err)?;
        let user_version: i64 = connection
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(sql_err)?;
        let tables: i64 = connection
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table'",
                [],
                |r| r.get(0),
            )
            .map_err(sql_err)?;
        if application != BROKER_WAL_APPLICATION_ID && (application != 0 || tables != 0) {
            return Err("Not a broker ACK WAL database".into());
        }
        if tables > 0 && user_version != BROKER_WAL_USER_VERSION {
            return Err(format!(
                "Unsupported broker WAL user_version={user_version} (expected {BROKER_WAL_USER_VERSION})"
            ));
        }
        connection
            .execute_batch(
                "PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;PRAGMA wal_autocheckpoint=1000;",
            )
            .map_err(sql_err)?;
        let integrity: String = connection
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .map_err(sql_err)?;
        if integrity != "ok" {
            return Err("Broker WAL integrity check failed".into());
        }

        let spec_json = canonical_json(&spec)?;
        let spec_hash = sha256_hex(spec_json.as_bytes());
        if tables == 0 {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            tx.execute_batch(&format!(
                "CREATE TABLE broker_run(id INTEGER PRIMARY KEY CHECK(id=1),spec_json TEXT NOT NULL,spec_hash TEXT NOT NULL,last_seq INTEGER NOT NULL,last_hash TEXT NOT NULL) STRICT;
                 CREATE TABLE broker_events(seq INTEGER PRIMARY KEY,event_id TEXT NOT NULL UNIQUE,ts_ns INTEGER NOT NULL,kind TEXT NOT NULL,client_order_id TEXT NOT NULL,broker_order_id TEXT,payload_json TEXT NOT NULL,previous_hash TEXT NOT NULL,row_hash TEXT NOT NULL) STRICT;
                 PRAGMA application_id={BROKER_WAL_APPLICATION_ID};PRAGMA user_version={BROKER_WAL_USER_VERSION};"
            ))
            .map_err(sql_err)?;
            tx.execute(
                "INSERT INTO broker_run VALUES(1,?1,?2,0,?2)",
                params![spec_json, spec_hash],
            )
            .map_err(sql_err)?;
            tx.commit().map_err(sql_err)?;
        }

        let (stored_json, stored_hash, head_seq, head_hash): (String, String, u64, String) =
            connection
                .query_row(
                    "SELECT spec_json,spec_hash,last_seq,last_hash FROM broker_run WHERE id=1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .map_err(sql_err)?;
        if stored_json != spec_json || stored_hash != spec_hash {
            return Err("Broker WAL specification provenance changed".into());
        }

        let mut seq = 0u64;
        let mut head = spec_hash.clone();
        let mut state = StateBuilder::default();
        {
            let mut stmt = connection
                .prepare(
                    "SELECT seq,event_id,ts_ns,kind,client_order_id,broker_order_id,payload_json,previous_hash,row_hash FROM broker_events ORDER BY seq",
                )
                .map_err(sql_err)?;
            let mut rows = stmt.query([]).map_err(sql_err)?;
            while let Some(row) = rows.next().map_err(sql_err)? {
                let n: u64 = row.get(0).map_err(sql_err)?;
                let event_id: String = row.get(1).map_err(sql_err)?;
                let ts_ns: i64 = row.get(2).map_err(sql_err)?;
                let kind_s: String = row.get(3).map_err(sql_err)?;
                let client_order_id: String = row.get(4).map_err(sql_err)?;
                let broker_order_id: Option<String> = row.get(5).map_err(sql_err)?;
                let payload_json: String = row.get(6).map_err(sql_err)?;
                let previous: String = row.get(7).map_err(sql_err)?;
                let hash: String = row.get(8).map_err(sql_err)?;

                let kind = BrokerEventKind::parse(&kind_s)?;
                let expected = compute_broker_row_hash(
                    &head,
                    n,
                    &event_id,
                    ts_ns,
                    &kind_s,
                    &client_order_id,
                    &broker_order_id,
                    &payload_json,
                )?;
                if n != seq + 1 || previous != head || expected != hash {
                    return Err("Broker WAL hash/sequence mismatch".into());
                }
                let payload: Value = serde_json::from_str(&payload_json)
                    .map_err(|_| "Invalid broker WAL payload JSON")?;
                reject_floats(&payload)?;
                state.apply(ts_ns, &kind, &client_order_id, &broker_order_id, &payload)?;
                seq = n;
                head = hash;
            }
        }
        if seq != head_seq || head != head_hash {
            return Err("Broker WAL committed tail is missing or changed".into());
        }

        Ok(Self {
            connection,
            _lock: lock,
            spec,
            spec_hash,
            seq,
            head,
            state,
            poisoned: false,
        })
    }

    pub fn append(&mut self, ev: &BrokerWalEvent) -> Result<(u64, String, bool), String> {
        if self.poisoned {
            return Err("Broker WAL is poisoned after a failed commit; reopen and recover".into());
        }
        if !valid_id(&ev.event_id, 128) || !valid_id(&ev.client_order_id, 128) || ev.ts_ns <= 0 {
            return Err("Invalid broker WAL event identifier or timestamp".into());
        }
        if !ev.payload.is_object() {
            return Err("Broker WAL event payload must be a JSON object".into());
        }
        let kind_s = ev.kind.as_str();
        let clean_bid = normalize_opt_str(&ev.broker_order_id);
        let payload_json = canonical_json(&ev.payload)?;

        let dup: Option<(u64, i64, String, String, Option<String>, String, String)> = self
            .connection
            .query_row(
                "SELECT seq,ts_ns,kind,client_order_id,broker_order_id,payload_json,row_hash FROM broker_events WHERE event_id=?1",
                [&ev.event_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_err)?;
        if let Some((old_seq, old_ts, old_kind, old_cid, old_bid, old_payload, old_hash)) = dup {
            if old_ts != ev.ts_ns
                || old_kind != kind_s
                || old_cid != ev.client_order_id
                || old_bid != clean_bid
                || old_payload != payload_json
            {
                return Err(format!(
                    "Conflicting duplicate broker WAL event_id={}",
                    ev.event_id
                ));
            }
            return Ok((old_seq, old_hash, true));
        }

        let next = self.seq + 1;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_err)?;
        let (db_seq, db_head): (u64, String) = tx
            .query_row("SELECT last_seq,last_hash FROM broker_run WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(sql_err)?;
        if db_seq != self.seq || db_head != self.head {
            self.poisoned = true;
            return Err("Broker WAL modified outside its single writer".into());
        }

        self.poisoned = true;
        self.state.apply(
            ev.ts_ns,
            &ev.kind,
            &ev.client_order_id,
            &clean_bid,
            &ev.payload,
        )?;
        let r_hash = compute_broker_row_hash(
            &self.head,
            next,
            &ev.event_id,
            ev.ts_ns,
            kind_s,
            &ev.client_order_id,
            &clean_bid,
            &payload_json,
        )?;
        tx.execute(
            "INSERT INTO broker_events VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                next,
                ev.event_id,
                ev.ts_ns,
                kind_s,
                ev.client_order_id,
                clean_bid,
                payload_json,
                self.head,
                r_hash
            ],
        )
        .map_err(sql_err)?;
        tx.execute(
            "UPDATE broker_run SET last_seq=?1,last_hash=?2 WHERE id=1",
            params![next, r_hash],
        )
        .map_err(sql_err)?;
        tx.commit().map_err(sql_err)?;
        self.seq = next;
        self.head = r_hash.clone();
        self.poisoned = false;
        Ok((next, r_hash, false))
    }

    pub fn summary(&self) -> Result<BrokerWalSummary, String> {
        if self.poisoned {
            return Err("Uncommitted broker WAL state cannot be reported".into());
        }
        let orders = self.state.orders.clone();
        let uncertain_orders: Vec<String> = orders
            .values()
            .filter(|o| o.uncertain_op.is_some() || o.status == "DISPATCHED_UNCERTAIN")
            .map(|o| o.client_order_id.clone())
            .collect();
        let active_orders = orders
            .values()
            .filter(|o| {
                matches!(
                    o.status.as_str(),
                    "OPEN" | "PARTIALLY_FILLED" | "DISPATCHED_UNCERTAIN"
                )
            })
            .count();
        Ok(BrokerWalSummary {
            spec: self.spec.clone(),
            spec_hash: self.spec_hash.clone(),
            last_seq: self.seq,
            head_hash: self.head.clone(),
            halted: self.state.halted,
            halt_reason: self.state.halt_reason.clone(),
            orders_total: orders.len(),
            active_orders,
            uncertain_orders,
            fills_total: self.state.fills_total,
            net_positions: self.state.net_positions.clone(),
            orders,
        })
    }

    /// Strictly read-only cryptographic verification and state reconstruction of a Broker ACK WAL.
    pub fn verify_existing(path: &Path) -> Result<BrokerWalSummary, String> {
        if !path.is_file() {
            return Err(format!("Broker WAL database does not exist: {}", path.display()));
        }
        let connection =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_err)?;
        connection.busy_timeout(Duration::ZERO).map_err(sql_err)?;
        let application: i64 = connection
            .query_row("PRAGMA application_id", [], |r| r.get(0))
            .map_err(sql_err)?;
        if application != BROKER_WAL_APPLICATION_ID {
            return Err(format!(
                "Not a broker ACK WAL database (application_id={application})"
            ));
        }
        let user_version: i64 = connection
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(sql_err)?;
        if user_version != BROKER_WAL_USER_VERSION {
            return Err(format!(
                "Unsupported broker WAL user_version={user_version} (expected {BROKER_WAL_USER_VERSION})"
            ));
        }
        let integrity: String = connection
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .map_err(sql_err)?;
        if integrity != "ok" {
            return Err("Broker WAL integrity check failed".into());
        }
        let (stored_json, stored_hash, head_seq, head_hash): (String, String, u64, String) =
            connection
                .query_row(
                    "SELECT spec_json,spec_hash,last_seq,last_hash FROM broker_run WHERE id=1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .map_err(sql_err)?;
        let spec: BrokerWalSpec = serde_json::from_str(&stored_json)
            .map_err(|e| format!("Invalid broker WAL spec: {e}"))?;
        spec.validate()?;
        let canonical_spec = canonical_json(&spec)?;
        let computed_spec_hash = sha256_hex(canonical_spec.as_bytes());
        if stored_json != canonical_spec || stored_hash != computed_spec_hash {
            return Err("Broker WAL spec hash mismatch".into());
        }

        let mut seq = 0u64;
        let mut head = computed_spec_hash.clone();
        let mut state = StateBuilder::default();
        {
            let mut stmt = connection
                .prepare(
                    "SELECT seq,event_id,ts_ns,kind,client_order_id,broker_order_id,payload_json,previous_hash,row_hash FROM broker_events ORDER BY seq",
                )
                .map_err(sql_err)?;
            let mut rows = stmt.query([]).map_err(sql_err)?;
            while let Some(row) = rows.next().map_err(sql_err)? {
                let n: u64 = row.get(0).map_err(sql_err)?;
                let event_id: String = row.get(1).map_err(sql_err)?;
                let ts_ns: i64 = row.get(2).map_err(sql_err)?;
                let kind_s: String = row.get(3).map_err(sql_err)?;
                let client_order_id: String = row.get(4).map_err(sql_err)?;
                let broker_order_id: Option<String> = row.get(5).map_err(sql_err)?;
                let payload_json: String = row.get(6).map_err(sql_err)?;
                let previous: String = row.get(7).map_err(sql_err)?;
                let hash: String = row.get(8).map_err(sql_err)?;

                let kind = BrokerEventKind::parse(&kind_s)?;
                let expected = compute_broker_row_hash(
                    &head,
                    n,
                    &event_id,
                    ts_ns,
                    &kind_s,
                    &client_order_id,
                    &broker_order_id,
                    &payload_json,
                )?;
                if n != seq + 1 || previous != head || expected != hash {
                    return Err(format!("Broker WAL hash/sequence mismatch at seq={n}"));
                }
                let payload: Value = serde_json::from_str(&payload_json)
                    .map_err(|_| "Invalid broker WAL payload JSON")?;
                reject_floats(&payload)?;
                state.apply(ts_ns, &kind, &client_order_id, &broker_order_id, &payload)?;
                seq = n;
                head = hash;
            }
        }
        if seq != head_seq || head != head_hash {
            return Err("Broker WAL committed tail mismatch".into());
        }
        Ok(state.finish(spec, computed_spec_hash, seq, head))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_wal(tag: &str) -> PathBuf {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "daytrader_broker_wal_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("broker-ack.sqlite")
    }

    fn sample_spec() -> BrokerWalSpec {
        BrokerWalSpec {
            version: 1,
            session_id: "kotak-dry-2026-12-07".into(),
            venue: "kotak_neo_api_v2".into(),
            execution_mode: "dry_run".into(),
            policy_sha256: sha256_hex(b"policy"),
            trade_date: "2026-12-07".into(),
        }
    }

    #[test]
    fn broker_wal_commit_before_send_uncertain_recovery_fill_and_tamper_detection() {
        let db = temp_wal("recovery");
        let spec = sample_spec();
        let mut wal = BrokerAckJournal::open(&db, spec.clone()).unwrap();
        assert!(BrokerAckJournal::open(&db, spec.clone()).is_err());

        // Floats must be rejected to keep bit-exact Rust/Python parity.
        let bad_float_ev = BrokerWalEvent {
            event_id: "ev-float".into(),
            ts_ns: 1_796_634_000_000_000_000,
            kind: BrokerEventKind::ReconcileSnapshot,
            client_order_id: "SESSION".into(),
            broker_order_id: None,
            payload: serde_json::json!({ "price": 18.55 }),
        };
        assert!(wal.append(&bad_float_ev).is_err());

        let ev_dispatch = BrokerWalEvent {
            event_id: "ev-1".into(),
            ts_ns: 1_796_634_000_000_000_000,
            kind: BrokerEventKind::PlaceDispatched,
            client_order_id: "ORD-000001".into(),
            broker_order_id: None,
            payload: serde_json::json!({
                "basket_id": "V5-2026-12-07",
                "has_protective_hedge": true,
                "idempotency_tag": "DT0123456789ABCDEF",
                "instrument_id": "NFO:OPT:NIFTY:2026-12-08:25150:PE",
                "kotak_segment": "nse_fo",
                "kotak_symbol": "NIFTY26D0825150PE",
                "limit_price_scaled": 185_000,
                "product": "NRML",
                "qty": 130,
                "reduce_only": false,
                "side": "BUY"
            }),
        };
        let (s1, h1, dup1) = wal.append(&ev_dispatch).unwrap();
        assert_eq!(s1, 1);
        assert!(!dup1);

        let (s1_r, h1_r, dup1_r) = wal.append(&ev_dispatch).unwrap();
        assert_eq!((s1_r, h1_r, dup1_r), (1, h1, true));

        assert_eq!(
            wal.summary().unwrap().uncertain_orders,
            vec!["ORD-000001".to_string()]
        );
        drop(wal);

        // Reopen simulates restart after network timeout before ACK.
        let mut resumed = BrokerAckJournal::open(&db, spec).unwrap();
        assert_eq!(
            resumed.summary().unwrap().uncertain_orders,
            vec!["ORD-000001".to_string()]
        );

        // Reconcile sees partial fill of 65 BEFORE /trades catches up.
        resumed
            .append(&BrokerWalEvent {
                event_id: "ev-2".into(),
                ts_ns: 1_796_634_005_000_000_000,
                kind: BrokerEventKind::BrokerOrderReconciled,
                client_order_id: "ORD-000001".into(),
                broker_order_id: Some("261207000123".into()),
                payload: serde_json::json!({
                    "filled_qty": 65,
                    "limit_price_scaled": 185_000,
                    "qty": 130,
                    "reason": "RECONCILED_PARTIAL",
                    "resolved_status": "PARTIALLY_FILLED"
                }),
            })
            .unwrap();
        assert_eq!(
            resumed
                .summary()
                .unwrap()
                .net_positions
                .get("NFO:OPT:NIFTY:2026-12-08:25150:PE"),
            Some(&65)
        );

        // Late-arriving BROKER_FILL for that same first 65 must NOT double-count net_positions!
        resumed
            .append(&BrokerWalEvent {
                event_id: "ev-3".into(),
                ts_ns: 1_796_634_006_000_000_000,
                kind: BrokerEventKind::BrokerFill,
                client_order_id: "ORD-000001".into(),
                broker_order_id: Some("261207000123".into()),
                payload: serde_json::json!({
                    "fill_price_scaled": 184_500,
                    "fill_qty": 65,
                    "trade_id": "TRD-9001"
                }),
            })
            .unwrap();
        let mid = resumed.summary().unwrap();
        assert_eq!(
            mid.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE"),
            Some(&65)
        );
        assert_eq!(mid.orders["ORD-000001"].status, "PARTIALLY_FILLED");

        // Second 65 fill completes 130 cleanly.
        resumed
            .append(&BrokerWalEvent {
                event_id: "ev-4".into(),
                ts_ns: 1_796_634_007_000_000_000,
                kind: BrokerEventKind::BrokerFill,
                client_order_id: "ORD-000001".into(),
                broker_order_id: Some("261207000123".into()),
                payload: serde_json::json!({
                    "fill_price_scaled": 185_000,
                    "fill_qty": 65,
                    "trade_id": "TRD-9002"
                }),
            })
            .unwrap();
        drop(resumed);

        let verified = BrokerAckJournal::verify_existing(&db).unwrap();
        assert!(verified.uncertain_orders.is_empty());
        assert_eq!(verified.fills_total, 2);
        assert_eq!(
            verified.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE"),
            Some(&130)
        );
        assert_eq!(verified.orders["ORD-000001"].status, "FILLED");

        // Tampering with committed payload must fail cryptographic verification.
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE broker_events SET broker_order_id='FORGED' WHERE seq=2",
            [],
        )
        .unwrap();
        drop(conn);
        assert!(BrokerAckJournal::verify_existing(&db).is_err());
    }
}
